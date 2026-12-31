package daemon

import (
	"context"
	"encoding/json"
	"math"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
)

// ==============================
// 导出上下文构成静态基线与追踪器类型（design/0095）
// ==============================

const (
	contextOverheadPerMessage       uint64 = 6
	contextOverheadPerToolCall      uint64 = 12
	contextOverheadPerToolSchema    uint64 = 18
	contextOverheadPerLazyToolStub  uint64 = 3
	contextSubItemTopLimit                 = 8
	defaultBambooBuiltinPromptToken uint64 = 120
)

// ContextStaticBaseline 描述会话级静态上下文基线，在建会、唤醒、原地重建或跨渠道换段时刷新。
type ContextStaticBaseline struct {
	HarnessKind            corev1.HarnessKind                   // 当前执行引擎类型
	ProviderID             string                               // 当前规范逻辑助手 ID
	InstructionContent     string                               // 全局/项目用户指令正文
	RegisteredReposSummary string                               // 已登记项目库摘要
	BambooBuiltinPrompt    string                               // 可选：内生 Bamboo 固有系统人设文本
	SkillsSummary          string                               // 经 SystemPrompt 注入的技能索引摘要
	TotalEnabledSkills     uint32                               // 当前会话启用技能总数（供 skill_index 计数展示）
	PiChannelASkillsPrompt string                               // 可选：Pi 通道 A 原生技能元数据（仅在未与 SkillsSummary 重复时计）
	ToolSchemaLoadMode     corev1.ToolSchemaLoadMode            // 工具 Schema 加载模式（EAGER / LAZY / UNSPECIFIED）
	ExposesMCPTools        bool                                 // 当前会话是否向底层模型暴露托管工具通道（供 TOOLS_AND_MCP 盘点）
	ExposesSkillTools      bool                                 // 当前会话是否向底层模型暴露技能读取工具通道（供通道 B 门控）
	IsTransparent          bool                                 // Bamboo 透明模式为 true（TRANSPARENT_CALIBRATED）
	ToolInventory          []contracts.SessionToolInventoryItem // 经 toolFilter 过滤后的工具清单只读快照
}

// ContextCompositionTracker 为单个 [SessionActor] 维护六大正交一级分类的实时上下文窗口构成账本（design/0095）。
//
// 账本严格归属于 Actor 单线程主循环，采用双层结构：
//   - committedLedger：仅在用户消息入库、回合结算（TurnSettled/Handoff）或冷恢复重建时更新；
//   - inFlightOverlay：在步中 UsageUpdated 到达时从仅含主线程（SubagentID == ""）的 turnAccumulator
//     只读幂等叠加，彻底根治多步工具轮重复累加与外部子代理串账。
type ContextCompositionTracker struct {
	baseline         ContextStaticBaseline
	committed        compositionLedger
	maxSegmentMsgSeq uint64
}

// NewContextCompositionTracker 构造一个以给定静态基线初始化的 [ContextCompositionTracker]。
func NewContextCompositionTracker(baseline ContextStaticBaseline) *ContextCompositionTracker {
	t := &ContextCompositionTracker{}
	t.SetStaticBaseline(baseline)
	return t
}

// SetStaticBaseline 替换当前会话的静态基线（Instruction、Repos、SkillsSummary 与工具清单快照），
// 保留既有动态账本与本压缩周期的 Lazy 工具激活集。
func (t *ContextCompositionTracker) SetStaticBaseline(b ContextStaticBaseline) {
	if t == nil {
		return
	}
	cp := b
	if len(b.ToolInventory) > 0 {
		cp.ToolInventory = append([]contracts.SessionToolInventoryItem(nil), b.ToolInventory...)
	}
	t.baseline = cp
}

// UpdateToolInventory 仅刷新工具清单快照与 Schema 加载模式（如唤醒/重建后补充真实清单）。
func (t *ContextCompositionTracker) UpdateToolInventory(
	loadMode corev1.ToolSchemaLoadMode,
	exposesMCP bool,
	inventory []contracts.SessionToolInventoryItem,
) {
	if t == nil {
		return
	}
	t.baseline.ToolSchemaLoadMode = loadMode
	t.baseline.ExposesMCPTools = exposesMCP
	if len(inventory) > 0 {
		t.baseline.ToolInventory = append([]contracts.SessionToolInventoryItem(nil), inventory...)
	} else {
		t.baseline.ToolInventory = nil
	}
}

// RecordDynamicPreamble 记录随回合前置注入的动态系统前导块（拓扑变更/Computer Use 授权）与通道 B 技能增量。
func (t *ContextCompositionTracker) RecordDynamicPreamble(envPreamble, skillDelta string) {
	if t == nil {
		return
	}
	if s := strings.TrimSpace(envPreamble); s != "" {
		t.committed.envPreambleTokens += estimateTokens(s)
	}
	if s := strings.TrimSpace(skillDelta); s != "" {
		t.committed.skillDeltaTokens += estimateTokens(s)
	}
}

// RecordMessageCommitted 将单条已落库主线消息增量记入 committedLedger。
func (t *ContextCompositionTracker) RecordMessageCommitted(
	msg *contracts.StoredMessage,
	skillSizeLookup func(string) uint64,
) {
	if t == nil || msg == nil {
		return
	}
	if msg.Seq > t.maxSegmentMsgSeq {
		t.maxSegmentMsgSeq = msg.Seq
	}
	t.committed.applyMessage(msg, skillSizeLookup)
}

// MaxSegmentMsgSeq 返回当前活跃段已观测到的最高主线消息序号（无消息时返回 0）。
func (t *ContextCompositionTracker) MaxSegmentMsgSeq() uint64 {
	if t == nil {
		return 0
	}
	return t.maxSegmentMsgSeq
}

// OnCompacted 响应任意三路压缩完成信号：清空动态对话、工具与 Lazy 激活集，保留静态基线并记入新摘要。
func (t *ContextCompositionTracker) OnCompacted(summary string) {
	if t == nil {
		return
	}
	t.committed.reset()
	if s := strings.TrimSpace(summary); s != "" {
		t.committed.compactionSummaryTokens = estimateTokens(s)
	}
}

// RebuildFromMessages 基于 store.ListAllActiveMessages 返回的全量活跃消息冷恢复动态账本（design/0095）。
//
// 严格按 activeSegmentID 隔离跨渠道历史段，并取 sessions.compacted_through_seq 与
// compaction_updated(completed) 事件 seq 的较大者作为双源压缩水位线裁剪已被压掉的历史消息；
// 若当前活跃段无任何存活消息（maxSegSeq == 0），防御性清零压缩水位与摘要，避免空会话残留旧 conv:summary。
func (t *ContextCompositionTracker) RebuildFromMessages(
	msgs []*contracts.StoredMessage,
	activeSegmentID uint64,
	compactedThroughSeq uint64,
	compactionSummary string,
	latestCompactEventSeq uint64,
	latestCompactEventSummary string,
	skillSizeLookup func(string) uint64,
) {
	if t == nil {
		return
	}
	t.committed.reset()
	maxSegSeq := maxActiveMessageSeqInSegment(msgs, activeSegmentID)
	t.maxSegmentMsgSeq = maxSegSeq

	effectiveCompactSeq := compactedThroughSeq
	effectiveSummary := strings.TrimSpace(compactionSummary)
	if latestCompactEventSeq > effectiveCompactSeq {
		effectiveCompactSeq = latestCompactEventSeq
		if s := strings.TrimSpace(latestCompactEventSummary); s != "" {
			effectiveSummary = s
		}
	} else if effectiveSummary == "" && strings.TrimSpace(latestCompactEventSummary) != "" {
		effectiveSummary = strings.TrimSpace(latestCompactEventSummary)
	}
	if maxSegSeq == 0 {
		// 空活跃段绝不残留陈旧压缩摘要。
		effectiveCompactSeq = 0
		effectiveSummary = ""
	}
	if effectiveSummary != "" {
		t.committed.compactionSummaryTokens = estimateTokens(effectiveSummary)
	}

	for _, msg := range msgs {
		if msg == nil {
			continue
		}
		if activeSegmentID > 0 && msg.SegmentID > 0 && msg.SegmentID != activeSegmentID {
			continue
		}
		if effectiveCompactSeq > 0 && msg.Seq > 0 && msg.Seq <= effectiveCompactSeq {
			continue
		}
		t.committed.applyMessage(msg, skillSizeLookup)
	}
}

// BuildSnapshot 生成满足严格数学守恒（∑ t_i == AnchoredTotalTokens）的六大分类构成快照。
//
// 当 acc 非 nil 且存在未落库主线内容时，自动以只读方式叠加 inFlightOverlay，绝不修改 committedLedger。
func (t *ContextCompositionTracker) BuildSnapshot(
	usedTokens uint64,
	thoughtTokens uint64,
	acc *turnAccumulator,
	skillSizeLookup func(string) uint64,
) *contracts.ContextCompositionBreakdown {
	if t == nil {
		return nil
	}
	ledger := &t.committed
	if acc != nil && acc.hasPendingContent() {
		overlay := t.committed.clone()
		overlay.applyAccumulator(acc, skillSizeLookup)
		ledger = &overlay
	}

	catSys := t.buildSystemInstructionsCategory(ledger)
	catSkills := t.buildSkillsCategory(ledger)
	catTools := t.buildToolsAndMCPCategory(ledger)
	catConv := t.buildConversationCategory(ledger)
	catActivity := t.buildToolActivityCategory(ledger, thoughtTokens)

	rawFive := []contracts.ContextCategoryBreakdown{
		catSys,
		catSkills,
		catTools,
		catConv,
		catActivity,
	}
	var rawSum uint64
	for _, c := range rawFive {
		rawSum += c.Tokens
	}

	var (
		mode       corev1.ContextBreakdownMode
		anchored   uint64
		hostTokens uint64
	)

	switch {
	case usedTokens == 0:
		mode = corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_ESTIMATED_ONLY
		anchored = rawSum
		hostTokens = 0
	case rawSum <= usedTokens:
		if t.baseline.IsTransparent {
			mode = corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_TRANSPARENT_CALIBRATED
		} else {
			mode = corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_HYBRID_ANCHORED
		}
		anchored = usedTokens
		hostTokens = usedTokens - rawSum
	default:
		mode = corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_SCALED_TO_TOTAL
		anchored = usedTokens
		hostTokens = 0
		rawWeights := make([]uint64, len(rawFive))
		for i, c := range rawFive {
			rawWeights[i] = c.Tokens
		}
		scaledTotals := scaleValuesLargestRemainder(rawWeights, usedTokens)
		for i := range rawFive {
			rawFive[i].Tokens = scaledTotals[i]
			rawFive[i].SubItems = scaleSubItemsLargestRemainder(rawFive[i].SubItems, scaledTotals[i])
		}
	}

	// 每个一级分类的二级明细按 Tokens DESC, Key ASC 排序并截断至 Top 8 + optional "other"。
	for i := range rawFive {
		rawFive[i].SubItems = finalizeCompositionSubItems(rawFive[i].SubItems)
	}

	catHost := contracts.ContextCategoryBreakdown{
		Category:  corev1.ContextCategory_CONTEXT_CATEGORY_HOST_AND_OTHER,
		Tokens:    hostTokens,
		Estimated: true,
	}

	categories := make([]contracts.ContextCategoryBreakdown, 0, 6)
	categories = append(categories, rawFive...)
	categories = append(categories, catHost)

	return &contracts.ContextCompositionBreakdown{
		Mode:                mode,
		AnchoredTotalTokens: anchored,
		RawEstimatedTokens:  rawSum,
		Categories:          categories,
	}
}

// ==============================
// 私有分类构建与守恒缩放算法
// ==============================

func (t *ContextCompositionTracker) buildSystemInstructionsCategory(ledger *compositionLedger) contracts.ContextCategoryBreakdown {
	var subs []contracts.ContextBreakdownSubItem

	instrTokens := estimateTokens(t.baseline.InstructionContent)
	if t.baseline.IsTransparent {
		if s := strings.TrimSpace(t.baseline.BambooBuiltinPrompt); s != "" {
			instrTokens += estimateTokens(s)
		} else {
			instrTokens += defaultBambooBuiltinPromptToken
		}
	}
	if instrTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:    "sys:instruction",
			Label:  "",
			Kind:   "instruction",
			Tokens: instrTokens,
		})
	}
	if reposTokens := estimateTokens(t.baseline.RegisteredReposSummary); reposTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:    "sys:repos",
			Label:  "",
			Kind:   "repos",
			Tokens: reposTokens,
		})
	}
	if ledger.envPreambleTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:    "sys:env_preamble",
			Label:  "",
			Kind:   "env_preamble",
			Tokens: ledger.envPreambleTokens,
		})
	}

	var total uint64
	for _, s := range subs {
		total += s.Tokens
	}
	return contracts.ContextCategoryBreakdown{
		Category:  corev1.ContextCategory_CONTEXT_CATEGORY_SYSTEM_INSTRUCTIONS,
		Tokens:    total,
		Estimated: true,
		SubItems:  subs,
	}
}

func (t *ContextCompositionTracker) buildSkillsCategory(ledger *compositionLedger) contracts.ContextCategoryBreakdown {
	var subs []contracts.ContextBreakdownSubItem

	indexTokens := estimateTokens(t.baseline.SkillsSummary)
	if indexTokens == 0 && strings.TrimSpace(t.baseline.PiChannelASkillsPrompt) != "" {
		indexTokens = estimateTokens(t.baseline.PiChannelASkillsPrompt)
	}
	if indexTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:       "skill:index",
			Label:     "",
			Kind:      "skill_index",
			Tokens:    indexTokens,
			ItemCount: t.baseline.TotalEnabledSkills,
		})
	}
	if ledger.skillDeltaTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:    "skill:delta",
			Label:  "",
			Kind:   "skill_delta",
			Tokens: ledger.skillDeltaTokens,
		})
	}

	var readCount uint32
	for name, tok := range ledger.skillBodies {
		if tok == 0 {
			continue
		}
		readCount++
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:         "skill:" + name,
			Label:       name, // 语言无关技能专有名词
			Kind:        "skill_body",
			Tokens:      tok,
			ActiveCount: 1,
		})
	}
	if len(subs) > 0 && subs[0].Kind == "skill_index" {
		subs[0].ActiveCount = readCount
	}

	var total uint64
	for _, s := range subs {
		total += s.Tokens
	}
	itemCount := t.baseline.TotalEnabledSkills
	if readCount > itemCount {
		itemCount = readCount
	}
	return contracts.ContextCategoryBreakdown{
		Category:    corev1.ContextCategory_CONTEXT_CATEGORY_SKILLS,
		Tokens:      total,
		Estimated:   true,
		ItemCount:   itemCount,
		ActiveCount: readCount,
		SubItems:    subs,
	}
}

func (t *ContextCompositionTracker) buildToolsAndMCPCategory(ledger *compositionLedger) contracts.ContextCategoryBreakdown {
	if !t.baseline.ExposesMCPTools && len(t.baseline.ToolInventory) == 0 {
		return contracts.ContextCategoryBreakdown{
			Category:     corev1.ContextCategory_CONTEXT_CATEGORY_TOOLS_AND_MCP,
			Tokens:       0,
			Estimated:    true,
			ToolLoadMode: corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED,
		}
	}
	loadMode := t.baseline.ToolSchemaLoadMode
	if loadMode == corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED && len(t.baseline.ToolInventory) > 0 {
		loadMode = corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
	}
	isLazy := loadMode == corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_LAZY

	type sourceGroup struct {
		key         string
		label       string
		kind        string
		tokens      uint64
		itemCount   uint32
		activeCount uint32
	}
	groups := make(map[string]*sourceGroup)
	getGroup := func(key, label, kind string) *sourceGroup {
		g := groups[key]
		if g == nil {
			g = &sourceGroup{key: key, label: label, kind: kind}
			groups[key] = g
		}
		if g.label == "" && label != "" {
			g.label = label
		}
		return g
	}

	var (
		totalTokens uint64
		totalItems  uint32
		totalActive uint32
	)
	for _, item := range t.baseline.ToolInventory {
		name := strings.TrimSpace(item.Name)
		if name == "" {
			continue
		}
		active := !isLazy || item.AlwaysLoaded || ledger.isToolActivated(name)
		var tok uint64
		if active {
			tok = contextOverheadPerToolSchema +
				estimateTokens(name) +
				estimateTokens(item.Description) +
				estimateJSONTokens(item.InputSchemaJSON)
		} else {
			tok = estimateTokens(name) + contextOverheadPerLazyToolStub
		}

		var grp *sourceGroup
		switch strings.ToLower(strings.TrimSpace(item.SourceKind)) {
		case "plugin":
			srcID := strings.TrimSpace(item.SourceID)
			if srcID == "" {
				srcID = "plugin"
			}
			label := strings.TrimSpace(item.DisplayName)
			if label == "" {
				label = srcID
			}
			grp = getGroup("plugin:"+srcID, label, "plugin_tools")
		case "external_mcp":
			srcID := strings.TrimSpace(item.SourceID)
			if srcID == "" {
				srcID = "mcp"
			}
			label := strings.TrimSpace(item.DisplayName)
			if label == "" {
				label = srcID
			}
			grp = getGroup("mcp:"+srcID, label, "external_mcp")
		default:
			grp = getGroup("tools:builtin", "", "builtin_tools")
		}
		grp.tokens += tok
		grp.itemCount++
		totalItems++
		totalTokens += tok
		if active {
			grp.activeCount++
			totalActive++
		}
	}

	subs := make([]contracts.ContextBreakdownSubItem, 0, len(groups))
	for _, g := range groups {
		if g.tokens == 0 {
			continue
		}
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:         g.key,
			Label:       g.label,
			Kind:        g.kind,
			Tokens:      g.tokens,
			ItemCount:   g.itemCount,
			ActiveCount: g.activeCount,
		})
	}

	return contracts.ContextCategoryBreakdown{
		Category:     corev1.ContextCategory_CONTEXT_CATEGORY_TOOLS_AND_MCP,
		Tokens:       totalTokens,
		Estimated:    true,
		ToolLoadMode: loadMode,
		ItemCount:    totalItems,
		ActiveCount:  totalActive,
		SubItems:     subs,
	}
}

func (t *ContextCompositionTracker) buildConversationCategory(ledger *compositionLedger) contracts.ContextCategoryBreakdown {
	var subs []contracts.ContextBreakdownSubItem
	if ledger.convMessageTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:       "conv:messages",
			Label:     "",
			Kind:      "messages",
			Tokens:    ledger.convMessageTokens,
			ItemCount: ledger.convMessageCount,
		})
	}
	if ledger.compactionSummaryTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:    "conv:summary",
			Label:  "",
			Kind:   "summary",
			Tokens: ledger.compactionSummaryTokens,
		})
	}
	var total uint64
	for _, s := range subs {
		total += s.Tokens
	}
	return contracts.ContextCategoryBreakdown{
		Category:  corev1.ContextCategory_CONTEXT_CATEGORY_CONVERSATION,
		Tokens:    total,
		Estimated: true,
		ItemCount: ledger.convMessageCount,
		SubItems:  subs,
	}
}

func (t *ContextCompositionTracker) buildToolActivityCategory(
	ledger *compositionLedger,
	thoughtTokens uint64,
) contracts.ContextCategoryBreakdown {
	var subs []contracts.ContextBreakdownSubItem

	if ledger.toolInputTokens > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:       "tool:input",
			Label:     "",
			Kind:      "tool_input",
			Tokens:    ledger.toolInputTokens,
			ItemCount: ledger.toolCallCount,
		})
	}

	for canonName, stat := range ledger.toolOutputByTool {
		if stat == nil || stat.tokens == 0 {
			continue
		}
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:       "tool_out:" + canonName,
			Label:     canonName, // 语言无关规范工具名
			Kind:      "tool_output",
			Tokens:    stat.tokens,
			ItemCount: stat.count,
		})
	}

	reasoningTok := ledger.reasoningTokens
	if reasoningTok == 0 && thoughtTokens > 0 {
		reasoningTok = thoughtTokens
	}
	if reasoningTok > 0 {
		subs = append(subs, contracts.ContextBreakdownSubItem{
			Key:    "tool:reasoning",
			Label:  "",
			Kind:   "reasoning",
			Tokens: reasoningTok,
		})
	}

	var total uint64
	for _, s := range subs {
		total += s.Tokens
	}
	return contracts.ContextCategoryBreakdown{
		Category:  corev1.ContextCategory_CONTEXT_CATEGORY_TOOL_ACTIVITY,
		Tokens:    total,
		Estimated: true,
		ItemCount: ledger.toolCallCount,
		SubItems:  subs,
	}
}

// ==============================
// 私有动态账本与消息/累积器归因
// ==============================

type toolOutputStat struct {
	tokens uint64
	count  uint32
}

type compositionLedger struct {
	envPreambleTokens       uint64
	skillDeltaTokens        uint64
	skillBodies             map[string]uint64
	convMessageTokens       uint64
	convMessageCount        uint32
	compactionSummaryTokens uint64
	toolInputTokens         uint64
	toolCallCount           uint32
	toolOutputByTool        map[string]*toolOutputStat
	reasoningTokens         uint64
	activatedLazyTools      map[string]struct{}
}

func (l *compositionLedger) reset() {
	l.envPreambleTokens = 0
	l.skillDeltaTokens = 0
	l.skillBodies = nil
	l.convMessageTokens = 0
	l.convMessageCount = 0
	l.compactionSummaryTokens = 0
	l.toolInputTokens = 0
	l.toolCallCount = 0
	l.toolOutputByTool = nil
	l.reasoningTokens = 0
	l.activatedLazyTools = nil
}

func (l *compositionLedger) clone() compositionLedger {
	cp := *l
	if len(l.skillBodies) > 0 {
		cp.skillBodies = make(map[string]uint64, len(l.skillBodies))
		for k, v := range l.skillBodies {
			cp.skillBodies[k] = v
		}
	}
	if len(l.toolOutputByTool) > 0 {
		cp.toolOutputByTool = make(map[string]*toolOutputStat, len(l.toolOutputByTool))
		for k, v := range l.toolOutputByTool {
			if v != nil {
				st := *v
				cp.toolOutputByTool[k] = &st
			}
		}
	}
	if len(l.activatedLazyTools) > 0 {
		cp.activatedLazyTools = make(map[string]struct{}, len(l.activatedLazyTools))
		for k := range l.activatedLazyTools {
			cp.activatedLazyTools[k] = struct{}{}
		}
	}
	return cp
}

func (l *compositionLedger) markToolActivated(rawName, canonName string) {
	if l.activatedLazyTools == nil {
		l.activatedLazyTools = make(map[string]struct{})
	}
	if n := strings.TrimSpace(rawName); n != "" {
		l.activatedLazyTools[n] = struct{}{}
	}
	if c := strings.TrimSpace(canonName); c != "" {
		l.activatedLazyTools[c] = struct{}{}
	}
}

func (l *compositionLedger) isToolActivated(name string) bool {
	if len(l.activatedLazyTools) == 0 {
		return false
	}
	n := strings.TrimSpace(name)
	if _, ok := l.activatedLazyTools[n]; ok {
		return true
	}
	if u := nativetool.Unwrap(n, "{}"); u.CanonicalName != "" {
		if _, ok := l.activatedLazyTools[u.CanonicalName]; ok {
			return true
		}
	}
	return false
}

func (l *compositionLedger) addSkillBody(skillName string, tokens uint64) {
	if tokens == 0 {
		return
	}
	name := strings.TrimSpace(skillName)
	if name == "" {
		name = "skill"
	}
	if l.skillBodies == nil {
		l.skillBodies = make(map[string]uint64)
	}
	l.skillBodies[name] += tokens
}

func (l *compositionLedger) addToolOutput(canonName string, tokens uint64) {
	if tokens == 0 {
		return
	}
	name := strings.TrimSpace(canonName)
	if name == "" {
		name = "tool"
	}
	if l.toolOutputByTool == nil {
		l.toolOutputByTool = make(map[string]*toolOutputStat)
	}
	st := l.toolOutputByTool[name]
	if st == nil {
		st = &toolOutputStat{}
		l.toolOutputByTool[name] = st
	}
	st.tokens += tokens
	st.count++
}

func (l *compositionLedger) applyMessage(msg *contracts.StoredMessage, skillSizeLookup func(string) uint64) {
	if msg == nil {
		return
	}
	hasProse := false
	toolUseByCallID := make(map[string]*corev1.ToolUseContentBlock)
	for _, blk := range msg.Blocks {
		if blk == nil {
			continue
		}
		if tu := blk.GetToolUse(); tu != nil && strings.TrimSpace(tu.GetToolCallId()) != "" {
			toolUseByCallID[strings.TrimSpace(tu.GetToolCallId())] = tu
		}
	}
	for _, blk := range msg.Blocks {
		if l.applyBlock(blk, toolUseByCallID, skillSizeLookup) {
			hasProse = true
		}
	}
	if hasProse {
		l.convMessageTokens += contextOverheadPerMessage
		l.convMessageCount++
	}
}

func (l *compositionLedger) applyAccumulator(acc *turnAccumulator, skillSizeLookup func(string) uint64) {
	if acc == nil {
		return
	}
	hasProse := false
	toolUseByCallID := make(map[string]*corev1.ToolUseContentBlock)
	for _, blk := range acc.blocks {
		if blk == nil {
			continue
		}
		if tu := blk.GetToolUse(); tu != nil && strings.TrimSpace(tu.GetToolCallId()) != "" {
			toolUseByCallID[strings.TrimSpace(tu.GetToolCallId())] = tu
		}
	}
	for _, blk := range acc.blocks {
		if l.applyBlock(blk, toolUseByCallID, skillSizeLookup) {
			hasProse = true
		}
	}
	if acc.thinking.Len() > 0 {
		l.reasoningTokens += estimateTokens(acc.thinking.String())
	}
	if acc.text.Len() > 0 {
		l.convMessageTokens += estimateTokens(acc.text.String())
		hasProse = true
	}
	if hasProse {
		l.convMessageTokens += contextOverheadPerMessage
		l.convMessageCount++
	}
}

// applyBlock 处理单个内容块并返回该块是否属于对话正文（文本或附件）。
func (l *compositionLedger) applyBlock(
	blk *corev1.ContentBlock,
	toolUseByCallID map[string]*corev1.ToolUseContentBlock,
	skillSizeLookup func(string) uint64,
) bool {
	if blk == nil {
		return false
	}
	switch b := blk.Block.(type) {
	case *corev1.ContentBlock_Text:
		if b.Text != nil && b.Text.GetText() != "" {
			l.convMessageTokens += estimateTokens(b.Text.GetText())
			return true
		}
	case *corev1.ContentBlock_Attachment:
		if b.Attachment != nil {
			meta := b.Attachment.GetName() + " " + b.Attachment.GetLocalPath() + " " + b.Attachment.GetMimeType()
			l.convMessageTokens += estimateTokens(meta) + contextOverheadPerMessage
			return true
		}
	case *corev1.ContentBlock_QuickShell:
		if b.QuickShell != nil {
			text := strings.TrimSpace(b.QuickShell.GetCommand() + "\n" + b.QuickShell.GetOutputPreview() + "\n" + b.QuickShell.GetUserNote())
			if text != "" {
				l.convMessageTokens += estimateTokens(text) + contextOverheadPerMessage
				return true
			}
		}
	case *corev1.ContentBlock_Thinking:
		if b.Thinking != nil && b.Thinking.GetThinking() != "" {
			l.reasoningTokens += estimateTokens(b.Thinking.GetThinking())
		}
	case *corev1.ContentBlock_ToolUse:
		tu := b.ToolUse
		if tu == nil {
			return false
		}
		canon, _, isSkillTool := resolveToolCanonicalInfo(tu.GetToolName(), tu.GetInputJson(), tu.GetToolMeta())
		l.markToolActivated(tu.GetToolName(), canon)
		if isSkillTool {
			// 技能工具入参极轻量且归属技能通道，不计入普通 TOOL_ACTIVITY 避免与 SKILLS 混淆。
			return false
		}
		l.toolInputTokens += contextOverheadPerToolCall + estimateTokens(canon) + estimateJSONTokens(tu.GetInputJson())
		l.toolCallCount++
	case *corev1.ContentBlock_ToolResult:
		tr := b.ToolResult
		if tr == nil {
			return false
		}
		var inputJSON string
		var useMeta *corev1.ToolInvocationMeta
		if tu := toolUseByCallID[strings.TrimSpace(tr.GetToolCallId())]; tu != nil {
			inputJSON = tu.GetInputJson()
			useMeta = tu.GetToolMeta()
		}
		meta := tr.GetToolMeta()
		if meta == nil {
			meta = useMeta
		}
		canon, unwrappedArgs, isSkillTool := resolveToolCanonicalInfo(tr.GetToolName(), inputJSON, meta)
		l.markToolActivated(tr.GetToolName(), canon)
		if isSkillTool {
			l.attributeSkillToolResult(canon, unwrappedArgs, tr, meta, skillSizeLookup)
			return false
		}
		outTok := estimateTokens(tr.GetOutput())
		if outTok == 0 {
			outTok = contextOverheadPerToolCall
		}
		l.addToolOutput(canon, outTok)
	}
	return false
}

func (l *compositionLedger) attributeSkillToolResult(
	canon string,
	inputJSON string,
	tr *corev1.ToolResultContentBlock,
	meta *corev1.ToolInvocationMeta,
	skillSizeLookup func(string) uint64,
) {
	var (
		skillName    string
		contentBytes uint64
	)
	if meta != nil {
		if sd := meta.GetSkill(); sd != nil {
			skillName = strings.TrimSpace(sd.GetSkillName())
			contentBytes = sd.GetContentBytes()
		}
	}
	if skillName == "" && canon == "verdor_read_skill" {
		skillName = extractSkillNameFromArgsJSON(inputJSON)
	}

	output := tr.GetOutput()
	var tok uint64
	switch {
	case contentBytes > 0 && uint64(len(output)) < contentBytes:
		// Antigravity ACP 等引擎可能省略工具正文或仅传截断预览，优先消费网关实返字节数（design/0095）。
		tok = estimateUTF8BytesTokens(contentBytes)
	case strings.TrimSpace(output) != "":
		tok = estimateTokens(output)
	case canon == "verdor_read_skill" && !tr.GetIsError() && skillName != "" && skillSizeLookup != nil:
		if fallbackBytes := skillSizeLookup(skillName); fallbackBytes > 0 {
			tok = estimateUTF8BytesTokens(fallbackBytes)
		}
	}
	if tok == 0 {
		return
	}
	if canon == "verdor_read_skill" {
		l.addSkillBody(skillName, tok)
	} else {
		l.skillDeltaTokens += tok
	}
}

func resolveToolCanonicalInfo(
	rawName string,
	inputJSON string,
	meta *corev1.ToolInvocationMeta,
) (canonName string, unwrappedArgs string, isSkillTool bool) {
	if meta != nil {
		if c := strings.TrimSpace(meta.GetCanonicalName()); c != "" {
			canonName = c
		}
	}
	u := nativetool.Unwrap(rawName, inputJSON)
	if canonName == "" {
		canonName = strings.TrimSpace(u.CanonicalName)
	}
	if canonName == "" {
		canonName = strings.TrimSpace(rawName)
	}
	unwrappedArgs = u.UnwrappedArgs
	if unwrappedArgs == "" {
		unwrappedArgs = inputJSON
	}
	if canonName == "verdor_read_skill" || canonName == "verdor_list_skills" {
		isSkillTool = true
	}
	return canonName, unwrappedArgs, isSkillTool
}

func extractSkillNameFromArgsJSON(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return ""
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return ""
	}
	for _, key := range []string{"name", "skill_name", "skillName"} {
		if v, ok := payload[key].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// ==============================
// 私有纯 Go 多语种估算器与守恒分配工具
// ==============================

// estimateTokens 以零第三方依赖启发式估算通用混合语种文本的 Token 占用（CJK ~1.5 chars/tok，ASCII/其余 ~3.8 chars/tok）。
func estimateTokens(text string) uint64 {
	if text == "" {
		return 0
	}
	var cjk, other uint64
	for _, r := range text {
		if isCJKRune(r) {
			cjk++
		} else {
			other++
		}
	}
	est := float64(cjk)/1.5 + float64(other)/3.8
	tok := uint64(math.Ceil(est))
	if tok == 0 {
		return 1
	}
	return tok
}

// estimateJSONTokens 估算 JSON Schema 与结构化入参载荷的 Token 占用（非 CJK 字符按 ~3.2 chars/tok 计）。
func estimateJSONTokens(raw string) uint64 {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return 0
	}
	var cjk, other uint64
	for _, r := range trimmed {
		if isCJKRune(r) {
			cjk++
		} else {
			other++
		}
	}
	est := float64(cjk)/1.5 + float64(other)/3.2
	tok := uint64(math.Ceil(est))
	if tok == 0 {
		return 1
	}
	return tok
}

// estimateUTF8BytesTokens 将原始 UTF-8 字节数保守折算为 Token（约 3.0 bytes/tok，兼顾英文与中文）。
func estimateUTF8BytesTokens(byteCount uint64) uint64 {
	if byteCount == 0 {
		return 0
	}
	tok := (byteCount + 2) / 3
	if tok == 0 {
		return 1
	}
	return tok
}

func isCJKRune(r rune) bool {
	return (r >= 0x4E00 && r <= 0x9FFF) ||
		(r >= 0x3400 && r <= 0x4DBF) ||
		(r >= 0xF900 && r <= 0xFAFF) ||
		(r >= 0x3000 && r <= 0x30FF) ||
		(r >= 0xAC00 && r <= 0xD7AF) ||
		(r >= 0xFF00 && r <= 0xFFEF)
}

// scaleValuesLargestRemainder 使用最大余数法（Hamilton 方法）将 weights 等比例缩放到精确总和 target，
// 严格满足 ∑ out[i] == target，杜绝整数舍入漂移。
func scaleValuesLargestRemainder(weights []uint64, target uint64) []uint64 {
	out := make([]uint64, len(weights))
	if target == 0 || len(weights) == 0 {
		return out
	}
	var sum uint64
	for _, w := range weights {
		sum += w
	}
	if sum == 0 {
		return out
	}

	type remEntry struct {
		idx int
		rem float64
		w   uint64
	}
	rems := make([]remEntry, 0, len(weights))
	var assigned uint64
	for i, w := range weights {
		if w == 0 {
			continue
		}
		exact := (float64(w) * float64(target)) / float64(sum)
		fl := uint64(math.Floor(exact))
		out[i] = fl
		assigned += fl
		rems = append(rems, remEntry{idx: i, rem: exact - float64(fl), w: w})
	}
	sort.Slice(rems, func(i, j int) bool {
		if rems[i].rem != rems[j].rem {
			return rems[i].rem > rems[j].rem
		}
		if rems[i].w != rems[j].w {
			return rems[i].w > rems[j].w
		}
		return rems[i].idx < rems[j].idx
	})
	diff := target - assigned
	for i := 0; i < len(rems) && diff > 0; i++ {
		out[rems[i].idx]++
		diff--
	}
	return out
}

func scaleSubItemsLargestRemainder(subs []contracts.ContextBreakdownSubItem, target uint64) []contracts.ContextBreakdownSubItem {
	if len(subs) == 0 {
		return nil
	}
	weights := make([]uint64, len(subs))
	for i, s := range subs {
		weights[i] = s.Tokens
	}
	scaled := scaleValuesLargestRemainder(weights, target)
	out := make([]contracts.ContextBreakdownSubItem, 0, len(subs))
	for i, s := range subs {
		if scaled[i] == 0 {
			continue
		}
		cp := s
		cp.Tokens = scaled[i]
		out = append(out, cp)
	}
	return out
}

// finalizeCompositionSubItems 对二级明细执行过滤零项、确定性降序排列与 Top 8 + "other" 归并。
// 归并产生的 "other" 项严格保持 Label == ""，交由客户端按 Kind == "other" 走多语言渲染。
func finalizeCompositionSubItems(subs []contracts.ContextBreakdownSubItem) []contracts.ContextBreakdownSubItem {
	if len(subs) == 0 {
		return nil
	}
	nonZero := make([]contracts.ContextBreakdownSubItem, 0, len(subs))
	for _, s := range subs {
		if s.Tokens > 0 {
			nonZero = append(nonZero, s)
		}
	}
	if len(nonZero) == 0 {
		return nil
	}
	sort.Slice(nonZero, func(i, j int) bool {
		if nonZero[i].Tokens != nonZero[j].Tokens {
			return nonZero[i].Tokens > nonZero[j].Tokens
		}
		return nonZero[i].Key < nonZero[j].Key
	})
	if len(nonZero) <= contextSubItemTopLimit {
		return nonZero
	}
	head := append([]contracts.ContextBreakdownSubItem(nil), nonZero[:contextSubItemTopLimit]...)
	var (
		otherTokens uint64
		otherItems  uint32
		otherActive uint32
	)
	for _, s := range nonZero[contextSubItemTopLimit:] {
		otherTokens += s.Tokens
		if s.ItemCount > 0 {
			otherItems += s.ItemCount
		} else {
			otherItems++
		}
		otherActive += s.ActiveCount
	}
	if otherTokens > 0 {
		head = append(head, contracts.ContextBreakdownSubItem{
			Key:         "other",
			Label:       "",
			Kind:        "other",
			Tokens:      otherTokens,
			ItemCount:   otherItems,
			ActiveCount: otherActive,
		})
	}
	return head
}

// ==============================
// 私有存储层上下文水位与压缩事件冷恢复辅助
// ==============================

// queryLatestActiveContextWindowFromStore 按存活主线回合集合查询最近权威上下文窗口快照。
// 优先命中 [contracts.SessionContextWindowRecoveryStore] 索引快路径，并对未实现该扩展的内存测试桩回退扫描；
// 当 minSeqExclusive > 0 时凡 seq <= minSeqExclusive 立即终止，绝不穿透压缩边界读取压缩前的旧虚高水位。
func queryLatestActiveContextWindowFromStore(
	ctx context.Context,
	store contracts.Store,
	sessionID string,
	allowedTurnIDs map[string]struct{},
	preferredTurnID string,
	minSeqExclusive uint64,
) *contracts.ContextWindowSnapshot {
	if store == nil || strings.TrimSpace(sessionID) == "" || len(allowedTurnIDs) == 0 {
		return nil
	}
	preferredTurnID = strings.TrimSpace(preferredTurnID)
	if recStore, ok := store.(contracts.SessionContextWindowRecoveryStore); ok && recStore != nil {
		if cw, err := recStore.FindLatestActiveContextWindow(ctx, sessionID, allowedTurnIDs, preferredTurnID, minSeqExclusive); err == nil {
			return cw
		}
		return nil
	}
	events, err := store.ListEventsAfter(ctx, sessionID, 0, 0)
	if err != nil || len(events) == 0 {
		return nil
	}
	var fallback *contracts.ContextWindowSnapshot
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		if ev == nil {
			continue
		}
		if ev.EventType == "continuation_committed" {
			break
		}
		if minSeqExclusive > 0 && ev.Seq <= minSeqExclusive {
			break
		}
		if ev.EventType != "turn_settled" && ev.EventType != "usage_updated" {
			continue
		}
		frame := storedEventToFrame(ev)
		if frame == nil {
			continue
		}
		tid := strings.TrimSpace(ev.TurnID)
		if tid == "" {
			tid = strings.TrimSpace(frame.GetTurnId())
		}
		var pbCW *corev1.ContextWindowMetrics
		if uu := frame.GetUsageUpdated(); uu != nil {
			pbCW = uu.GetContextWindow()
		} else if ts := frame.GetTurnSettled(); ts != nil {
			pbCW = ts.GetContextWindow()
		}
		if pbCW == nil {
			continue
		}
		if pbCW.GetCompacted() {
			if pbCW.GetUsedTokens() > 0 {
				if fallback != nil {
					return fallback
				}
				return contracts.ContextWindowSnapshotFromProto(pbCW)
			}
			break
		}
		if pbCW.GetUsedTokens() == 0 {
			continue
		}
		if tid == "" {
			continue
		}
		if _, ok := allowedTurnIDs[tid]; !ok {
			continue
		}
		if preferredTurnID == "" || tid == preferredTurnID {
			return contracts.ContextWindowSnapshotFromProto(pbCW)
		}
		if fallback == nil {
			fallback = contracts.ContextWindowSnapshotFromProto(pbCW)
		}
	}
	return fallback
}

// queryLatestCompletedCompactionFromStore 查询当前活跃段内未被后续非 FILES_ONLY 回退越过的最新一条
// status=="completed" 的 compaction_updated 事件序号与摘要。
func queryLatestCompletedCompactionFromStore(
	ctx context.Context,
	store contracts.Store,
	sessionID string,
	maxActiveMsgSeq uint64,
	sessionCompactedThroughSeq uint64,
) (uint64, string) {
	if store == nil || strings.TrimSpace(sessionID) == "" || maxActiveMsgSeq == 0 {
		return 0, ""
	}
	if recStore, ok := store.(contracts.SessionContextWindowRecoveryStore); ok && recStore != nil {
		seq, summary, err := recStore.FindLatestCompletedCompactionEvent(ctx, sessionID, maxActiveMsgSeq, sessionCompactedThroughSeq)
		if err == nil {
			return seq, summary
		}
		return 0, ""
	}
	events, err := store.ListEventsAfter(ctx, sessionID, 0, 0)
	if err != nil || len(events) == 0 {
		return 0, ""
	}
	sawConvRollback := false
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		if ev == nil {
			continue
		}
		if ev.EventType == "continuation_committed" {
			break
		}
		if ev.EventType == "session_rolled_back" {
			frame := storedEventToFrame(ev)
			if frame == nil || frame.GetSessionRolledBack() == nil || frame.GetSessionRolledBack().GetMode() != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
				sawConvRollback = true
			}
			continue
		}
		if ev.EventType != "compaction_updated" {
			continue
		}
		frame := storedEventToFrame(ev)
		if frame == nil {
			continue
		}
		cu := frame.GetCompactionUpdated()
		if cu != nil && strings.EqualFold(strings.TrimSpace(cu.GetStatus()), "completed") {
			if sawConvRollback && (sessionCompactedThroughSeq == 0 || maxActiveMsgSeq < sessionCompactedThroughSeq) {
				break
			}
			return ev.Seq, strings.TrimSpace(cu.GetSummary())
		}
	}
	return 0, ""
}

// maxActiveMessageSeqInSegment 返回活跃主线消息中归属于指定运行段的最大消息序号（空段返回 0）。
func maxActiveMessageSeqInSegment(msgs []*contracts.StoredMessage, activeSegmentID uint64) uint64 {
	var maxSeq uint64
	for _, m := range msgs {
		if m == nil {
			continue
		}
		if activeSegmentID > 0 && m.SegmentID > 0 && m.SegmentID != activeSegmentID {
			continue
		}
		if m.Seq > maxSeq {
			maxSeq = m.Seq
		}
	}
	return maxSeq
}

// collectActiveTurnIDSet 提取活跃主线消息中按段过滤后的存活回合 ID 集合及末个存活回合 ID。
func collectActiveTurnIDSet(
	msgs []*contracts.StoredMessage,
	activeSegmentID uint64,
) (map[string]struct{}, string) {
	allowed := make(map[string]struct{})
	var lastTurnID string
	for _, m := range msgs {
		if m == nil {
			continue
		}
		if activeSegmentID > 0 && m.SegmentID > 0 && m.SegmentID != activeSegmentID {
			continue
		}
		tid := strings.TrimSpace(m.TurnID)
		if tid == "" {
			continue
		}
		allowed[tid] = struct{}{}
		lastTurnID = tid
	}
	return allowed, lastTurnID
}

// defaultToolLoadModeForHarness 根据引擎类型与 MCP 暴露状态返回默认工具 Schema 加载模式。
func defaultToolLoadModeForHarness(kind corev1.HarnessKind, exposesMCP bool) corev1.ToolSchemaLoadMode {
	if !exposesMCP {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED
	}
	if kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_LAZY
	}
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
}
