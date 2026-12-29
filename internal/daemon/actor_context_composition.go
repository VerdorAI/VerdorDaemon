package daemon

import (
	"context"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
)

// ==============================
// 导出 SessionActor 上下文构成镜像查询与冷恢复入口（design/0095）
// ==============================

// SnapshotLastContextWindow 以并发安全的方式返回最近一次校准的上下文窗口快照深拷贝，
// 供 GetSessionSnapshot 等跨协程读路径免阻塞获取，绝不投递 Actor 主循环通道。
func (a *SessionActor) SnapshotLastContextWindow() *contracts.ContextWindowSnapshot {
	if a == nil {
		return nil
	}
	a.metaMu.RLock()
	cp := a.lastContextWindowMirror.Clone()
	a.metaMu.RUnlock()
	return cp
}

// ==============================
// 私有 SessionActor 上下文构成记账、压缩收口与回退重建
// ==============================

func (a *SessionActor) setLastContextWindow(cw *contracts.ContextWindowSnapshot) {
	if a == nil {
		return
	}
	a.lastContextWindow = cw
	a.metaMu.Lock()
	a.lastContextWindowMirror = cw.Clone()
	a.metaMu.Unlock()
}

func (a *SessionActor) ensureContextTrackerLocked() *ContextCompositionTracker {
	if a.contextTracker == nil {
		exposes := a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO ||
			a.harness != nil
		loadMode := defaultToolLoadModeForHarness(a.session.HarnessKind, exposes)
		if invSess, ok := a.harness.(contracts.ContextInventorySession); ok && invSess != nil {
			exposes = invSess.ExposesMCPTools()
			loadMode = invSess.ToolSchemaLoadMode()
		}
		exposesSkills := exposes
		if skillSess, ok := a.harness.(contracts.SkillToolsExposingSession); ok && skillSess != nil {
			exposesSkills = skillSess.ExposesSkillTools()
		}
		var builtinPrompt string
		if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			builtinPrompt = contracts.BambooBuiltinPersonaPrompt
		}
		a.contextTracker = NewContextCompositionTracker(ContextStaticBaseline{
			HarnessKind:         a.session.HarnessKind,
			ProviderID:          contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind),
			InstructionContent:  a.session.Instruction.Content,
			BambooBuiltinPrompt: builtinPrompt,
			ToolSchemaLoadMode:  loadMode,
			ExposesMCPTools:     exposes,
			ExposesSkillTools:   exposesSkills,
			IsTransparent:       a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		})
	}
	return a.contextTracker
}

func (a *SessionActor) noteCommittedMessageSeq(seq uint64) {
	if a == nil || seq == 0 {
		return
	}
	if seq > a.lastCommittedMsgSeq {
		a.lastCommittedMsgSeq = seq
	}
	if a.contextTracker != nil && seq > a.contextTracker.maxSegmentMsgSeq {
		a.contextTracker.maxSegmentMsgSeq = seq
	}
}

func (a *SessionActor) resetCompactedCycleLocked() {
	if a == nil {
		return
	}
	a.compactedCycleActive = false
	a.compactedCycleFromSlash = false
	a.compactedCycleUsageSent = false
}

func (a *SessionActor) exposesSkillToolsLocked() bool {
	if a == nil {
		return false
	}
	if a.harness != nil {
		if skillSess, ok := a.harness.(contracts.SkillToolsExposingSession); ok && skillSess != nil {
			return skillSess.ExposesSkillTools()
		}
		if invSess, ok := a.harness.(contracts.ContextInventorySession); ok && invSess != nil {
			return invSess.ExposesMCPTools()
		}
		return true
	}
	return a.ensureContextTrackerLocked().baseline.ExposesSkillTools
}

func (a *SessionActor) applyStaticBaselineLocked(baseline *ContextStaticBaseline, skillsInjected bool) {
	if a == nil || baseline == nil {
		return
	}
	tracker := a.ensureContextTrackerLocked()
	tracker.SetStaticBaseline(*baseline)
	if skillsInjected {
		a.initialSkillsInjected = true
	}
}

func (a *SessionActor) skillSizeLookup(ctx context.Context) func(string) uint64 {
	if a == nil || a.skills == nil {
		return nil
	}
	skillsReg := a.skills
	sessionID := a.sessionID
	return func(skillName string) uint64 {
		if strings.TrimSpace(skillName) == "" {
			return 0
		}
		res, err := skillsReg.ReadSkill(ctx, sessionID, skillName, "")
		if err != nil || res == nil || res.Content == "" {
			return 0
		}
		return uint64(len(res.Content))
	}
}

func (a *SessionActor) attachContextComposition(
	ctx context.Context,
	cw *contracts.ContextWindowSnapshot,
	includeInFlight bool,
) *contracts.ContextWindowSnapshot {
	if a == nil || cw == nil {
		return cw
	}
	tracker := a.ensureContextTrackerLocked()
	var acc *turnAccumulator
	if includeInFlight {
		acc = &a.acc
	}
	cw.Composition = tracker.BuildSnapshot(cw.UsedTokens, cw.ThoughtTokens, acc, a.skillSizeLookup(ctx))
	return cw
}

func safeReadModelsConfig(ctx context.Context, cfg contracts.ConfigManager) (res *contracts.ModelsConfig) {
	if cfg == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			res = nil
		}
	}()
	m, err := cfg.Models(ctx)
	if err != nil {
		return nil
	}
	return m
}

func (a *SessionActor) buildEstimatedOnlyContextWindow(ctx context.Context) *contracts.ContextWindowSnapshot {
	if a == nil {
		return nil
	}
	cw := &contracts.ContextWindowSnapshot{UsedTokens: 0}
	if scopeProv, modelID := a.resolveContextWindowScopeAndModel(); modelID != "" {
		modelsCfg := safeReadModelsConfig(ctx, a.config)
		accountID := strings.TrimSpace(a.session.AccountID)
		var nativeCtx uint64
		var nativeSrc string
		if a.lookupNativeModelContext != nil {
			nativeCtx, nativeSrc = a.lookupNativeModelContext(scopeProv, accountID, modelID)
		}
		res := modelcatalog.ResolveEffectiveSpec(modelsCfg, a.modelCatalog, modelcatalog.EffectiveSpecInput{
			ScopeProviderID:     scopeProv,
			AccountID:           accountID,
			ModelID:             modelID,
			NativeContextWindow: nativeCtx,
			NativeSource:        nativeSrc,
		})
		if res.Matched && res.ContextWindow > 0 {
			cw.MaxTokens = res.ContextWindow
		}
	}
	return a.attachContextComposition(ctx, cw, false)
}

func (a *SessionActor) recordUserTurnInContextTracker(
	userMsg *contracts.StoredMessage,
	envPreamble string,
	skillDelta string,
) {
	if a == nil {
		return
	}
	a.resetCompactedCycleLocked()
	tracker := a.ensureContextTrackerLocked()
	tracker.RecordDynamicPreamble(envPreamble, skillDelta)
	if userMsg != nil {
		tracker.RecordMessageCommitted(userMsg, nil)
		a.noteCommittedMessageSeq(userMsg.Seq)
	}
}

func (a *SessionActor) recordAssistantCommittedInContextTracker(
	ctx context.Context,
	assistantMsg *contracts.StoredMessage,
) {
	if a == nil || assistantMsg == nil {
		return
	}
	tracker := a.ensureContextTrackerLocked()
	tracker.RecordMessageCommitted(assistantMsg, a.skillSizeLookup(ctx))
	a.noteCommittedMessageSeq(assistantMsg.Seq)
}

// onContextCompacted 统一收口三路压缩完成信号（CompactionUpdated / Compacted=true / SystemNotice），
// 清空动态账本与 Lazy 激活集、保留摘要与静态基线、持久化 sessions 压缩水位、
// 按需触发 Tier C 压缩后极简重锚并更新权威上下文快照（防抹零与防双发，design/0095）。
func (a *SessionActor) onContextCompacted(
	ctx context.Context,
	summary string,
	evCW *contracts.ContextWindowSnapshot,
	nowMs int64,
	turnID string,
	emitUsageFrame bool,
	fromSlash bool,
	fallbackSeq uint64,
) {
	if a == nil {
		return
	}
	tracker := a.ensureContextTrackerLocked()
	trimmedSummary := strings.TrimSpace(summary)
	wasCycleActive := a.compactedCycleActive

	effectiveSummary := trimmedSummary
	if effectiveSummary == "" && wasCycleActive {
		effectiveSummary = strings.TrimSpace(a.session.CompactionSummary)
	}

	evHasNonZero := evCW != nil && evCW.UsedTokens > 0
	var prevUsed uint64
	if a.lastContextWindow != nil {
		prevUsed = a.lastContextWindow.UsedTokens
	}

	skipReminder := false
	if !fromSlash && wasCycleActive && a.compactedCycleFromSlash {
		// 消费同次 /compact 斜杠命令的后续异步 CompactionUpdated 事件：
		// 避免重复触发 Tier C 重锚；若 /compact 路径已广播等价水位，则静默同步新摘要并跳过重复 usage_updated。
		a.compactedCycleFromSlash = false
		skipReminder = true
		if a.compactedCycleUsageSent && (!evHasNonZero || evCW.UsedTokens == prevUsed) {
			if effectiveSummary != "" && effectiveSummary != strings.TrimSpace(a.session.CompactionSummary) {
				a.session.CompactionSummary = effectiveSummary
				tracker.OnCompacted(effectiveSummary)
				if enhStore, ok := a.store.(contracts.SessionPlatformEnhancementStore); ok && enhStore != nil {
					_ = enhStore.UpdateSessionCompaction(ctx, a.sessionID, a.session.CompactedThroughSeq, a.session.CompactionSummary)
				}
				if a.lastContextWindow != nil {
					cw := a.lastContextWindow.Clone()
					a.attachContextComposition(ctx, cw, false)
					a.setLastContextWindow(cw)
				}
			}
			return
		}
	}

	tracker.OnCompacted(effectiveSummary)

	compactedMsgSeq := a.lastCommittedMsgSeq
	if compactedMsgSeq == 0 {
		compactedMsgSeq = fallbackSeq
	}
	if compactedMsgSeq == 0 {
		compactedMsgSeq = a.session.LatestSeq
	}
	if compactedMsgSeq > a.session.CompactedThroughSeq || a.session.CompactedThroughSeq == 0 {
		a.session.CompactedThroughSeq = compactedMsgSeq
	}
	a.session.CompactionSummary = effectiveSummary
	if enhStore, ok := a.store.(contracts.SessionPlatformEnhancementStore); ok && enhStore != nil {
		_ = enhStore.UpdateSessionCompaction(ctx, a.sessionID, a.session.CompactedThroughSeq, a.session.CompactionSummary)
	}

	// 仅对 Tier C 无原生系统提示词通道的 ACP 代理置位单行重锚提醒。
	if !skipReminder {
		if rem, ok := a.harness.(contracts.PostCompactReminderSession); ok && rem != nil {
			rem.MarkCompactedReminder()
		}
	}

	a.compactedCycleActive = true
	if fromSlash {
		a.compactedCycleFromSlash = true
	}

	if evCW == nil && !emitUsageFrame {
		return
	}

	preserveExisting := !evHasNonZero &&
		wasCycleActive &&
		a.lastContextWindow != nil &&
		a.lastContextWindow.Compacted &&
		a.lastContextWindow.UsedTokens > 0

	var cw *contracts.ContextWindowSnapshot
	switch {
	case evHasNonZero:
		cw = a.calibrateContextWindow(ctx, evCW)
		if cw == nil {
			cw = &contracts.ContextWindowSnapshot{}
		}
		cw.Compacted = true
	case preserveExisting:
		// 同一次压缩周期内收到无水位/零水位补充事件：保留前序权威非零水位，仅按新摘要重算构成，严禁抹零。
		cw = a.lastContextWindow.Clone()
		cw.Compacted = true
	case evCW != nil:
		cw = a.calibrateContextWindow(ctx, evCW)
		if cw == nil {
			cw = &contracts.ContextWindowSnapshot{}
		}
		cw.Compacted = true
	default:
		cw = a.buildEstimatedOnlyContextWindow(ctx)
		if cw == nil {
			cw = &contracts.ContextWindowSnapshot{}
		}
		cw.Compacted = true
	}
	if cw.MaxTokens == 0 && a.lastContextWindow != nil {
		cw.MaxTokens = a.lastContextWindow.MaxTokens
	}
	a.attachContextComposition(ctx, cw, false)
	a.setLastContextWindow(cw)

	if !emitUsageFrame {
		return
	}
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	effTurnID := strings.TrimSpace(turnID)
	if effTurnID == "" {
		effTurnID = strings.TrimSpace(a.session.ActiveTurnID)
	}
	if effTurnID == "" {
		effTurnID = strings.TrimSpace(a.lastSettledTurnID)
	}
	usageFrame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          effTurnID,
		Event: &corev1.SessionServerFrame_UsageUpdated{
			UsageUpdated: &corev1.UsageUpdatedEvent{
				SessionTotal:  a.session.Usage.ToProto(),
				ContextWindow: cw.ToProto(),
			},
		},
	}
	_, _ = a.persistAndFanout(ctx, "usage_updated", usageFrame, nil, nil)
	a.compactedCycleUsageSent = true
}

// rebuildContextAfterTimelineMutation 在非 FILES_ONLY 回退或重做结束后重建上下文构成账本，
// 核验是否已回退越过压缩点并同步落盘清零失效摘要，再从存活主线最新轮次恢复权威水位并主动持久化/广播 UsageUpdatedEvent。
func (a *SessionActor) rebuildContextAfterTimelineMutation(ctx context.Context, tsMs int64) {
	if a == nil {
		return
	}
	a.resetCompactedCycleLocked()
	tracker := a.ensureContextTrackerLocked()
	var (
		activeMsgs []*contracts.StoredMessage
		compactSeq uint64
		compactSum string
	)
	if a.store != nil {
		if msgs, err := a.store.ListAllActiveMessages(ctx, a.sessionID); err == nil {
			activeMsgs = msgs
		}
	}
	maxSegMsgSeq := maxActiveMessageSeqInSegment(activeMsgs, a.activeSegmentID)
	a.lastCommittedMsgSeq = maxSegMsgSeq

	// 若回退至无存活消息，或回退后当前段最高存活消息序号小于压缩边界（严格 < 区分「压缩后空新轮」与「回退越过压缩点」），
	// 立即清零压缩锚点与摘要并写库持久化。
	if a.session.UndoCount == 0 || maxSegMsgSeq == 0 ||
		(a.session.CompactedThroughSeq > 0 && maxSegMsgSeq < a.session.CompactedThroughSeq) {
		if a.session.CompactedThroughSeq != 0 || a.session.CompactionSummary != "" {
			a.session.CompactedThroughSeq = 0
			a.session.CompactionSummary = ""
			if enhStore, ok := a.store.(contracts.SessionPlatformEnhancementStore); ok && enhStore != nil {
				_ = enhStore.UpdateSessionCompaction(ctx, a.sessionID, 0, "")
			}
		}
	}
	if a.store != nil && maxSegMsgSeq > 0 {
		compactSeq, compactSum = queryLatestCompletedCompactionFromStore(
			ctx,
			a.store,
			a.sessionID,
			maxSegMsgSeq,
			a.session.CompactedThroughSeq,
		)
	}
	tracker.RebuildFromMessages(
		activeMsgs,
		a.activeSegmentID,
		a.session.CompactedThroughSeq,
		a.session.CompactionSummary,
		compactSeq,
		compactSum,
		a.skillSizeLookup(ctx),
	)

	effectiveCompactBoundary := a.session.CompactedThroughSeq
	if compactSeq > effectiveCompactBoundary {
		effectiveCompactBoundary = compactSeq
	}
	hasEffectiveCompaction := effectiveCompactBoundary > 0 && maxSegMsgSeq > 0

	allowedTurnIDs, lastTurnID := collectActiveTurnIDSet(activeMsgs, a.activeSegmentID)
	var cw *contracts.ContextWindowSnapshot
	if a.session.UndoCount > 0 && len(allowedTurnIDs) > 0 && a.store != nil {
		if found := queryLatestActiveContextWindowFromStore(
			ctx,
			a.store,
			a.sessionID,
			allowedTurnIDs,
			lastTurnID,
			effectiveCompactBoundary,
		); found != nil && found.UsedTokens > 0 {
			cw = a.calibrateContextWindow(ctx, found)
			a.attachContextComposition(ctx, cw, false)
		}
	}
	if cw == nil {
		cw = a.buildEstimatedOnlyContextWindow(ctx)
		if cw != nil && hasEffectiveCompaction {
			cw.Compacted = true
		}
	}
	a.setLastContextWindow(cw)

	if tsMs <= 0 {
		tsMs = time.Now().UnixMilli()
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: tsMs,
		TurnId:          lastTurnID,
		Event: &corev1.SessionServerFrame_UsageUpdated{
			UsageUpdated: &corev1.UsageUpdatedEvent{
				SessionTotal:  a.session.Usage.ToProto(),
				ContextWindow: cw.ToProto(),
			},
		},
	}
	_, _ = a.persistAndFanout(ctx, "usage_updated", frame, nil, nil)
}

// hydrateLatestContextWindowOutsideLoop 严禁在 SessionActor.loop() 内调用（BUG 0108）：
// 仅在 WatchSession 流协程中当内存握手缺少 LatestContextWindow 时单点查 SQLite 或生成 ESTIMATED_ONLY 预估。
func (a *SessionActor) hydrateLatestContextWindowOutsideLoop(ctx context.Context) *corev1.ContextWindowMetrics {
	if a == nil {
		return nil
	}
	if cw := a.SnapshotLastContextWindow(); cw != nil {
		return cw.ToProto()
	}
	if a.onHydrateContextWindow != nil {
		if hydrated := a.onHydrateContextWindow(ctx, a.sessionID); hydrated != nil {
			return hydrated.ToProto()
		}
	}
	return nil
}

// ==============================
// 私有 DaemonCorePool 技能摘要装配、工具盘点与休眠快照水合
// ==============================

// buildSessionSkillsSummaryForOpen 按工具通道门控构造会话级 SystemPrompt 技能摘要（<= 12 KiB）。
// Bamboo 需要挂载 SkillTools，外部引擎需要挂载 MCPBridge；无通道时返回空串防止模型幻觉。
func (p *DaemonCorePool) buildSessionSkillsSummaryForOpen(
	ctx context.Context,
	sessionID string,
	projectID string,
	workspaceRoot string,
	kind corev1.HarnessKind,
	hasMCPBridge bool,
	hasSkillTools bool,
) (string, uint32) {
	if p == nil {
		return "", 0
	}
	if kind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		if !hasSkillTools {
			return "", 0
		}
	} else {
		if !hasMCPBridge {
			return "", 0
		}
	}
	reg := p.SkillRegistry()
	if reg == nil {
		return "", 0
	}
	builder, ok := reg.(contracts.SessionSkillSummaryBuilder)
	if !ok || builder == nil {
		return "", 0
	}
	res, err := builder.BuildSessionSkillsSummary(ctx, sessionID, projectID, workspaceRoot)
	if err != nil || res == nil || strings.TrimSpace(res.PromptText) == "" {
		if res != nil {
			return "", uint32(res.TotalEnabled)
		}
		return "", 0
	}
	return res.PromptText, uint32(res.TotalEnabled)
}

func (p *DaemonCorePool) alignSessionSkillsBaseline(ctx context.Context, sessionID string) {
	if p == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	reg := p.SkillRegistry()
	if reg == nil {
		return
	}
	if builder, ok := reg.(contracts.SessionSkillSummaryBuilder); ok && builder != nil {
		_ = builder.AlignSessionBaseline(ctx, sessionID)
	}
}

func (p *DaemonCorePool) cloneParentSkillOverrides(parentSessionID, childSessionID string) {
	if p == nil || strings.TrimSpace(parentSessionID) == "" || strings.TrimSpace(childSessionID) == "" {
		return
	}
	reg := p.SkillRegistry()
	if reg == nil {
		return
	}
	if builder, ok := reg.(contracts.SessionSkillSummaryBuilder); ok && builder != nil {
		builder.CloneSessionOverrides(parentSessionID, childSessionID)
	}
}

func (p *DaemonCorePool) lookupHarnessOptionValue(
	ctx context.Context,
	sessionID string,
	kind corev1.HarnessKind,
	providerID string,
	launchOpts map[string]string,
	key string,
) string {
	wantKey := strings.ToLower(strings.TrimSpace(key))
	if wantKey == "" {
		return ""
	}
	lookupMap := func(m map[string]string) string {
		for k, v := range m {
			if strings.ToLower(strings.TrimSpace(k)) == wantKey {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					return trimmed
				}
			}
		}
		return ""
	}
	if v := lookupMap(launchOpts); v != "" {
		return v
	}
	if p == nil {
		return ""
	}
	if saved := p.loadSessionLaunchOpts(sessionID); len(saved) > 0 {
		if v := lookupMap(saved); v != "" {
			return v
		}
	}
	if p.config == nil {
		return ""
	}
	settings, err := p.config.Settings(ctx)
	if err != nil || settings == nil || len(settings.Harnesses) == 0 {
		return ""
	}
	candidates := make([]string, 0, 2)
	if pid := contracts.NormalizeProviderID(providerID); pid != "" {
		candidates = append(candidates, pid)
	}
	if k, ok := contracts.HarnessKindSettingsKey(kind); ok {
		candidates = append(candidates, k)
	}
	for _, cand := range candidates {
		if entry, ok := settings.Harnesses[cand]; ok {
			if v := lookupMap(entry.Options); v != "" {
				return v
			}
		}
		for hk, entry := range settings.Harnesses {
			if strings.EqualFold(strings.TrimSpace(hk), cand) {
				if v := lookupMap(entry.Options); v != "" {
					return v
				}
			}
		}
	}
	return ""
}

func (p *DaemonCorePool) isAntigravityStreamJSONProtocol(
	ctx context.Context,
	sessionID string,
	providerID string,
	launchOpts map[string]string,
) bool {
	protoName := p.lookupHarnessOptionValue(
		ctx,
		sessionID,
		corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID,
		launchOpts,
		"protocol",
	)
	return strings.EqualFold(protoName, "stream-json")
}

func (p *DaemonCorePool) isPiBridgeDisabled(
	ctx context.Context,
	sessionID string,
	providerID string,
	launchOpts map[string]string,
) bool {
	if strings.EqualFold(p.lookupHarnessOptionValue(ctx, sessionID, corev1.HarnessKind_HARNESS_KIND_PI, providerID, launchOpts, "disable_bridge"), "true") {
		return true
	}
	return strings.EqualFold(p.lookupHarnessOptionValue(ctx, sessionID, corev1.HarnessKind_HARNESS_KIND_PI, providerID, launchOpts, "disable_bridge_extension"), "true")
}

func (p *DaemonCorePool) buildPiChannelASkillsPrompt(
	ctx context.Context,
	sessionID string,
	projectID string,
	workspaceRoot string,
) (string, uint32) {
	if p == nil {
		return "", 0
	}
	reg := p.SkillRegistry()
	if reg == nil {
		return "", 0
	}
	var enabled []contracts.SkillRecord
	if lister, ok := reg.(contracts.VisibleSessionSkillsLister); ok && lister != nil {
		if visible, err := lister.ListVisibleSessionSkills(ctx, sessionID, projectID, workspaceRoot); err == nil {
			enabled = visible
		}
	} else if records, err := reg.ResolveSessionSkills(ctx, sessionID, projectID, workspaceRoot); err == nil {
		for _, r := range records {
			if r.Enabled {
				enabled = append(enabled, r)
			}
		}
	}
	if len(enabled) == 0 {
		return "", 0
	}
	var b strings.Builder
	b.WriteString("<available_skills>\n")
	for _, r := range enabled {
		b.WriteString("- ")
		b.WriteString(strings.TrimSpace(r.Name))
		if desc := strings.TrimSpace(r.Description); desc != "" {
			b.WriteString(": ")
			b.WriteString(desc)
		}
		b.WriteByte('\n')
	}
	b.WriteString("</available_skills>")
	return b.String(), uint32(len(enabled))
}

// inspectSessionToolInventoryNonBlocking 零阻塞盘点当前会话经 s.toolFilter 过滤后的工具清单快照（design/0095），
// 并同时返回通用的 MCP/工具暴露态（exposesMCP）与技能工具通道暴露态（exposesSkillTools）。
func (p *DaemonCorePool) inspectSessionToolInventoryNonBlocking(
	ctx context.Context,
	sessionID string,
	kind corev1.HarnessKind,
	providerID string,
	launchOpts map[string]string,
	hSess contracts.HarnessSession,
) (corev1.ToolSchemaLoadMode, bool, bool, []contracts.SessionToolInventoryItem) {
	var (
		exposesMCP        bool
		exposesSkillTools bool
		loadMode          corev1.ToolSchemaLoadMode
	)
	if invSess, ok := hSess.(contracts.ContextInventorySession); ok && invSess != nil {
		exposesMCP = invSess.ExposesMCPTools()
		loadMode = invSess.ToolSchemaLoadMode()
		if skillSess, ok := hSess.(contracts.SkillToolsExposingSession); ok && skillSess != nil {
			exposesSkillTools = skillSess.ExposesSkillTools()
		} else if kind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			exposesSkillTools = p.skillToolRouter() != nil
		} else {
			exposesSkillTools = exposesMCP
		}
	} else {
		if kind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			exposesSkillTools = p.skillToolRouter() != nil
			exposesMCP = exposesSkillTools || p.artifactToolRouter() != nil || p.pluginRuntime() != nil
		} else if kind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY &&
			p.isAntigravityStreamJSONProtocol(ctx, sessionID, providerID, launchOpts) {
			exposesMCP = false
			exposesSkillTools = false
		} else {
			exposesMCP = p.MCPBridge() != nil
			exposesSkillTools = exposesMCP
		}
		loadMode = defaultToolLoadModeForHarness(kind, exposesMCP)
	}

	if prov, ok := hSess.(contracts.HarnessToolInventoryProvider); ok && prov != nil {
		items := prov.InspectToolInventory(ctx)
		if len(items) > 0 && loadMode == corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED {
			loadMode = corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
		}
		return loadMode, exposesMCP || len(items) > 0, exposesSkillTools, items
	}
	if !exposesMCP {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED, false, exposesSkillTools, nil
	}
	if bridge := p.MCPBridge(); bridge != nil {
		if inspector, ok := bridge.(contracts.SessionToolInventoryInspector); ok && inspector != nil {
			if items, err := inspector.InspectSessionToolInventory(ctx, sessionID); err == nil {
				return loadMode, true, exposesSkillTools, items
			}
		}
	}
	return loadMode, exposesMCP, exposesSkillTools, nil
}

// buildLightweightDeferredStaticBaseline 为 CreateSession(defer_harness_open=true) 快路径组装零扫盘基础元数据基线，
// 避免建会快路径同步遍历全盘技能目录；完整 ESTIMATED_ONLY 由首次 GetSessionSnapshot / WatchSession / 唤醒按需水合（design/0095）。
func (p *DaemonCorePool) buildLightweightDeferredStaticBaseline(
	ctx context.Context,
	rec contracts.SessionRecord,
	reposSummary string,
	launchOpts map[string]string,
) ContextStaticBaseline {
	effProvider := contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	var (
		exposesMCP        bool
		exposesSkillTools bool
		builtinPrompt     string
	)
	if rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		builtinPrompt = contracts.BambooBuiltinPersonaPrompt
		exposesSkillTools = p != nil && p.skillToolRouter() != nil
		exposesMCP = exposesSkillTools || (p != nil && (p.artifactToolRouter() != nil || p.pluginRuntime() != nil))
	} else if rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY &&
		p != nil && p.isAntigravityStreamJSONProtocol(ctx, rec.SessionID, effProvider, launchOpts) {
		exposesMCP = false
		exposesSkillTools = false
	} else {
		exposesMCP = p != nil && p.MCPBridge() != nil
		exposesSkillTools = exposesMCP
	}
	return ContextStaticBaseline{
		HarnessKind:            rec.HarnessKind,
		ProviderID:             effProvider,
		InstructionContent:     rec.Instruction.Content,
		RegisteredReposSummary: reposSummary,
		BambooBuiltinPrompt:    builtinPrompt,
		ToolSchemaLoadMode:     defaultToolLoadModeForHarness(rec.HarnessKind, exposesMCP),
		ExposesMCPTools:        exposesMCP,
		ExposesSkillTools:      exposesSkillTools,
		IsTransparent:          rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}
}

// buildContextStaticBaselineForSession 组装会话级静态上下文基线，并返回是否已向 SystemPrompt 注入技能摘要。
func (p *DaemonCorePool) buildContextStaticBaselineForSession(
	ctx context.Context,
	rec contracts.SessionRecord,
	reposSummary string,
	skillsSummary string,
	totalEnabled uint32,
	hSess contracts.HarnessSession,
) (ContextStaticBaseline, bool) {
	return p.buildContextStaticBaselineForSessionWithOpts(ctx, rec, reposSummary, skillsSummary, totalEnabled, nil, hSess)
}

func (p *DaemonCorePool) buildContextStaticBaselineForSessionWithOpts(
	ctx context.Context,
	rec contracts.SessionRecord,
	reposSummary string,
	skillsSummary string,
	totalEnabled uint32,
	launchOpts map[string]string,
	hSess contracts.HarnessSession,
) (ContextStaticBaseline, bool) {
	if p == nil {
		return ContextStaticBaseline{}, false
	}
	if reposSummary == "" {
		if pm := p.projectManager(); pm != nil {
			reposSummary, _ = pm.BuildRegisteredReposSummary(ctx)
		}
	}
	effProvider := contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	loadMode, exposesMCP, exposesSkillTools, inventory := p.inspectSessionToolInventoryNonBlocking(
		ctx,
		rec.SessionID,
		rec.HarnessKind,
		effProvider,
		launchOpts,
		hSess,
	)

	if skillsSummary == "" && exposesSkillTools {
		hasMCP := p.MCPBridge() != nil
		hasSkills := p.skillToolRouter() != nil
		skillsSummary, totalEnabled = p.buildSessionSkillsSummaryForOpen(
			ctx,
			rec.SessionID,
			rec.ProjectID,
			rec.WorkspaceRoot,
			rec.HarnessKind,
			hasMCP,
			hasSkills,
		)
	}
	if !exposesSkillTools {
		skillsSummary = ""
		totalEnabled = 0
	}

	var builtinPrompt string
	if rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		builtinPrompt = contracts.BambooBuiltinPersonaPrompt
	}

	var piChannelAPrompt string
	if rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_PI && !exposesMCP && strings.TrimSpace(skillsSummary) == "" {
		piChannelAActive := false
		if chA, ok := hSess.(interface{ UsesChannelASkills() bool }); ok && chA != nil {
			piChannelAActive = chA.UsesChannelASkills()
		} else if p.resolveHarnessIsolationMode(ctx, rec.HarnessKind, effProvider) == contracts.HarnessIsolationModeVerdorManaged {
			piChannelAActive = p.isPiBridgeDisabled(ctx, rec.SessionID, effProvider, launchOpts) || p.MCPBridge() == nil
		}
		if piChannelAActive {
			piChannelAPrompt, totalEnabled = p.buildPiChannelASkillsPrompt(ctx, rec.SessionID, rec.ProjectID, rec.WorkspaceRoot)
		}
	}

	baseline := ContextStaticBaseline{
		HarnessKind:            rec.HarnessKind,
		ProviderID:             effProvider,
		InstructionContent:     rec.Instruction.Content,
		RegisteredReposSummary: reposSummary,
		BambooBuiltinPrompt:    builtinPrompt,
		SkillsSummary:          skillsSummary,
		TotalEnabledSkills:     totalEnabled,
		PiChannelASkillsPrompt: piChannelAPrompt,
		ToolSchemaLoadMode:     loadMode,
		ExposesMCPTools:        exposesMCP,
		ExposesSkillTools:      exposesSkillTools,
		IsTransparent:          rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ToolInventory:          inventory,
	}
	return baseline, strings.TrimSpace(skillsSummary) != ""
}

func (p *DaemonCorePool) skillSizeLookupForSession(ctx context.Context, sessionID string) func(string) uint64 {
	if p == nil {
		return nil
	}
	reg := p.SkillRegistry()
	if reg == nil {
		return nil
	}
	return func(skillName string) uint64 {
		if strings.TrimSpace(skillName) == "" {
			return 0
		}
		res, err := reg.ReadSkill(ctx, sessionID, skillName, "")
		if err != nil || res == nil || res.Content == "" {
			return 0
		}
		return uint64(len(res.Content))
	}
}

// resolveMaxTokensForColdSession 按与 SessionActor.calibrateContextWindow 一致的模型目录规则推导休眠会话上限。
func (p *DaemonCorePool) resolveMaxTokensForColdSession(
	ctx context.Context,
	rec *contracts.SessionRecord,
	runtimeMax uint64,
) uint64 {
	if p == nil || rec == nil {
		return runtimeMax
	}
	modelID := strings.TrimSpace(rec.ModelID)
	if modelID == "" {
		modelID = strings.TrimSpace(extractModelIDFromConfigOptions(rec.ConfigOptions))
	}
	if modelID == "" {
		return runtimeMax
	}
	var scopeProv string
	switch rec.HarnessKind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		scopeProv = strings.TrimSpace(rec.ModelProvider)
		if scopeProv == "" && strings.Contains(modelID, "::") {
			if prov, m, ok := strings.Cut(modelID, "::"); ok && strings.TrimSpace(prov) != "" && strings.TrimSpace(m) != "" {
				scopeProv = strings.TrimSpace(prov)
				modelID = strings.TrimSpace(m)
			}
		}
	default:
		scopeProv = contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
		if rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_PI {
			if subProv := strings.TrimSpace(rec.ModelProvider); subProv != "" && !strings.Contains(modelID, "/") {
				modelID = subProv + "/" + modelID
			}
		}
	}
	modelsCfg := safeReadModelsConfig(ctx, p.config)
	accountID := strings.TrimSpace(rec.AccountID)
	var nativeCtx uint64
	var nativeSrc string
	if p.lookupNativeModelContext != nil {
		nativeCtx, nativeSrc = p.lookupNativeModelContext(scopeProv, accountID, modelID)
	}
	runtimeCtx := runtimeMax
	switch rec.HarnessKind {
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		if !isNativeClaudeModel(modelID, rec.ConfigOptions) {
			runtimeCtx = 0
		}
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		hasNativeCodex := nativeSrc == modelcatalog.MatchSourceNativeCodex && nativeCtx > 0
		if !isNativeCodexModel(modelID) && !hasNativeCodex {
			runtimeCtx = 0
		}
	}
	res := modelcatalog.ResolveEffectiveSpec(modelsCfg, p.modelCatalog, modelcatalog.EffectiveSpecInput{
		ScopeProviderID:      scopeProv,
		AccountID:            accountID,
		ModelID:              modelID,
		NativeContextWindow:  nativeCtx,
		NativeSource:         nativeSrc,
		RuntimeContextWindow: runtimeCtx,
		RuntimeSource:        modelcatalog.MatchSourceRuntime,
	})
	if res.Matched && res.ContextWindow > 0 {
		return res.ContextWindow
	}
	return 0
}

// hydrateColdContextWindow 从 SQLite 活跃主线消息与最新存活回合事件单点补齐权威上下文水位与六类构成（design/0095）。
// 严格遵循压缩边界与跨段/回退隔离：始终以刚重建的 tracker 刷新 Composition 并重校准 MaxTokens；
// 当压缩后尚无非零新轮或会话尚无存活轮次时返回 ESTIMATED_ONLY 静态预估快照（并保留 Compacted 标记）。
func (p *DaemonCorePool) hydrateColdContextWindow(
	ctx context.Context,
	rec *contracts.SessionRecord,
	activeMsgs []*contracts.StoredMessage,
	clampFn func(*corev1.ContextWindowMetrics),
) (*contracts.ContextWindowSnapshot, *ContextCompositionTracker) {
	if p == nil || rec == nil {
		return nil, nil
	}
	baseline, _ := p.buildContextStaticBaselineForSession(ctx, *rec, "", "", 0, nil)
	tracker := NewContextCompositionTracker(baseline)

	if activeMsgs == nil && p.store != nil {
		if msgs, err := p.store.ListAllActiveMessages(ctx, rec.SessionID); err == nil {
			activeMsgs = msgs
		}
	}
	maxSegMsgSeq := maxActiveMessageSeqInSegment(activeMsgs, rec.ActiveSegmentID)
	effSessionCompactSeq := rec.CompactedThroughSeq
	effSessionCompactSum := strings.TrimSpace(rec.CompactionSummary)
	if maxSegMsgSeq == 0 || (effSessionCompactSeq > 0 && maxSegMsgSeq < effSessionCompactSeq) {
		effSessionCompactSeq = 0
		effSessionCompactSum = ""
	}

	var (
		compactSeq uint64
		compactSum string
	)
	if p.store != nil && maxSegMsgSeq > 0 {
		compactSeq, compactSum = queryLatestCompletedCompactionFromStore(
			ctx,
			p.store,
			rec.SessionID,
			maxSegMsgSeq,
			effSessionCompactSeq,
		)
	}
	lookup := p.skillSizeLookupForSession(ctx, rec.SessionID)
	tracker.RebuildFromMessages(
		activeMsgs,
		rec.ActiveSegmentID,
		effSessionCompactSeq,
		effSessionCompactSum,
		compactSeq,
		compactSum,
		lookup,
	)

	effectiveCompactBoundary := effSessionCompactSeq
	if compactSeq > effectiveCompactBoundary {
		effectiveCompactBoundary = compactSeq
	}
	hasEffectiveCompaction := effectiveCompactBoundary > 0 && maxSegMsgSeq > 0

	allowedTurnIDs, lastTurnID := collectActiveTurnIDSet(activeMsgs, rec.ActiveSegmentID)
	var cw *contracts.ContextWindowSnapshot
	if len(allowedTurnIDs) > 0 && p.store != nil {
		if found := queryLatestActiveContextWindowFromStore(
			ctx,
			p.store,
			rec.SessionID,
			allowedTurnIDs,
			lastTurnID,
			effectiveCompactBoundary,
		); found != nil && found.UsedTokens > 0 {
			cw = found.Clone()
			cw.Composition = tracker.BuildSnapshot(cw.UsedTokens, cw.ThoughtTokens, nil, lookup)
			cw.MaxTokens = p.resolveMaxTokensForColdSession(ctx, rec, cw.MaxTokens)
		}
	}
	if cw == nil {
		cw = &contracts.ContextWindowSnapshot{
			UsedTokens:  0,
			MaxTokens:   p.resolveMaxTokensForColdSession(ctx, rec, 0),
			Compacted:   hasEffectiveCompaction,
			Composition: tracker.BuildSnapshot(0, 0, nil, lookup),
		}
	}
	if clampFn != nil {
		pb := cw.ToProto()
		clampFn(pb)
		cw = contracts.ContextWindowSnapshotFromProto(pb)
	}
	return cw, tracker
}

// hydrateContextWindowForSession 供 WatchSession 流协程在 Actor 主循环外单点水合休眠态上下文水位（BUG 0108）。
func (p *DaemonCorePool) hydrateContextWindowForSession(
	ctx context.Context,
	sessionID string,
) *contracts.ContextWindowSnapshot {
	if p == nil || p.store == nil || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil || rec == nil {
		return nil
	}
	cw, _ := p.hydrateColdContextWindow(ctx, rec, nil, nil)
	return cw
}
