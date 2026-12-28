package external

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有 Antigravity 子代理生命周期追踪器
// ==============================

const (
	agySubagentIDPrefix       = "agy-subagent:"
	maxAgySwarmSpawnBatchSize = 32
)

var agySubagentConvIDPattern = regexp.MustCompile(`(?i)(?:conversationId|conversation_id|subagent_id|subagentId|agent_id|agentId)\s*[:=]\s*["'` + "`" + `]?([A-Za-z0-9._:/-]+)["'` + "`" + `]?`)

type agySubagentToolKind string

const (
	agySubagentToolNone    agySubagentToolKind = ""
	agySubagentToolInvoke  agySubagentToolKind = "invoke_subagent"
	agySubagentToolBrowser agySubagentToolKind = "browser_subagent"
	agySubagentToolSwarm   agySubagentToolKind = "swarm"
)

type agySubagentEntry struct {
	SubagentID       string
	ParentToolCallID string
	Kind             agySubagentToolKind
	Title            string
	Description      string
	Model            string
	Async            bool
	WorkerName       string
	ConversationID   string
	Inherited        bool // 标记该异步子代理通过 WAITING_ASYNC 热交接自上一逻辑回合继承（BUG 0195 Q-05）
}

// agySubagentTracker 追踪 Google Antigravity（`agy` ACP 与 `stream-json` 双轨）
// 经工具调用派生的子代理生命周期，补齐 `agy` 未实现原生 ACP `subagent_update`
// 且异步 `invoke_subagent` 在 ~30ms 内返回无输出 `tool_call_update(completed)` 时的实时看板状态。
//
// 所有方法由调用方外部持锁（`acpSession.mu` 或 `antigravityStreamSession.mu`）串行访问，
// 仅返回待发射的规范事件切片，严禁在持锁期间直接执行通道发送。
type agySubagentTracker struct {
	active map[string]*agySubagentEntry // subagentID -> 当前处于运行态的子代理状态
	known  map[string]*agySubagentEntry // subagentID -> 本回合所有未终结的子代理状态（含已静默收敛的热观察条目）
	byTool map[string][]string          // parentToolCallID -> 归属 subagentIDs（保留创建顺序）
	order  []string                     // 全局创建顺序，确保批量收敛与取消顺序确定
}

func (t *agySubagentTracker) resetLocked() {
	t.active = nil
	t.known = nil
	t.byTool = nil
	t.order = nil
}

func (t *agySubagentTracker) entriesForToolLocked(toolCallID string) []agySubagentEntry {
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || len(t.byTool[tcID]) == 0 {
		return nil
	}
	out := make([]agySubagentEntry, 0, len(t.byTool[tcID]))
	for _, subID := range t.byTool[tcID] {
		entry := t.active[subID]
		if entry == nil {
			entry = t.known[subID]
		}
		if entry != nil {
			out = append(out, *entry)
		}
	}
	return out
}

func (t *agySubagentTracker) activeIDsLocked() []string {
	if len(t.order) == 0 {
		return nil
	}
	out := make([]string, 0, len(t.order))
	for _, subID := range t.order {
		if t.active[subID] != nil {
			out = append(out, subID)
		}
	}
	return out
}

// markActiveInheritedLocked 在 WAITING_ASYNC 热交接切入新回合时，将当前仍在后台运行的异步子代理标记为继承态，
// 防止新回合正常完成（TURN_STATUS_COMPLETED）时在无真实完成证据下被误判为 idle/end_turn（BUG 0195 Q-05）。
func (t *agySubagentTracker) markActiveInheritedLocked() {
	if t == nil {
		return
	}
	for _, entry := range t.active {
		if entry != nil && entry.Async {
			entry.Inherited = true
		}
	}
}

// settleDeactivateIDsLocked 返回本次回合结算应执行停表去活的子代理 ID 列表：
// 正常完成时保留仍处于运行态的继承异步子代理继续受 transcript 桥监控，仅停用其余条目；
// 异常中止或失败时停用全部已知条目。
func (t *agySubagentTracker) settleDeactivateIDsLocked(status corev1.TurnStatus) []string {
	if t == nil || len(t.order) == 0 {
		return nil
	}
	if status != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		return t.allKnownIDsLocked()
	}
	out := make([]string, 0, len(t.order))
	for _, subID := range t.order {
		if entry := t.active[subID]; entry != nil && entry.Inherited {
			continue
		}
		if t.active[subID] != nil || t.known[subID] != nil {
			out = append(out, subID)
		}
	}
	return out
}

// allKnownIDsLocked 返回本回合全部已知未终结子代理 ID（包含 running 与已静默收敛处于热观察态的条目），
// 供父回合结算时统一执行最终排空与停表去活。
func (t *agySubagentTracker) allKnownIDsLocked() []string {
	if len(t.order) == 0 {
		return nil
	}
	out := make([]string, 0, len(t.order))
	for _, subID := range t.order {
		if t.active[subID] != nil || t.known[subID] != nil {
			out = append(out, subID)
		}
	}
	return out
}

// markIdleLocked 在子代理 transcript 静默收敛或向父汇报完毕后将其从 active 迁入热观察 idle 态，
// 保留 known 元数据以便后续新步骤或 send_message 复燃时无损恢复，绝不重复发射终态事件。
func (t *agySubagentTracker) markIdleLocked(subagentID, idleReason string, nowMs int64) []contracts.CanonicalEvent {
	subID := strings.TrimSpace(subagentID)
	if subID == "" {
		return nil
	}
	entry := t.active[subID]
	if entry == nil {
		return nil
	}
	delete(t.active, subID)
	if t.known == nil {
		t.known = make(map[string]*agySubagentEntry)
	}
	t.known[subID] = entry
	if strings.TrimSpace(idleReason) == "" {
		idleReason = "completed"
	}
	return []contracts.CanonicalEvent{buildAgySubagentEvent(entry, "idle", idleReason, nowMs)}
}

// markRunningLocked 在处于热观察 idle 态的子代理出现新 transcript 步骤时立刻复燃回 running 态。
func (t *agySubagentTracker) markRunningLocked(subagentID string, nowMs int64) []contracts.CanonicalEvent {
	subID := strings.TrimSpace(subagentID)
	if subID == "" {
		return nil
	}
	if t.active[subID] != nil {
		return nil
	}
	entry := t.known[subID]
	if entry == nil {
		return nil
	}
	if t.active == nil {
		t.active = make(map[string]*agySubagentEntry)
	}
	t.active[subID] = entry
	return []contracts.CanonicalEvent{buildAgySubagentEvent(entry, "running", "", nowMs)}
}

func (t *agySubagentTracker) reactivateEntryLocked(entry agySubagentEntry, nowMs int64) []contracts.CanonicalEvent {
	subID := strings.TrimSpace(entry.SubagentID)
	if subID == "" {
		return nil
	}
	if t.active == nil {
		t.active = make(map[string]*agySubagentEntry)
	}
	if t.known == nil {
		t.known = make(map[string]*agySubagentEntry)
	}
	if t.byTool == nil {
		t.byTool = make(map[string][]string)
	}
	if existing := t.active[subID]; existing != nil {
		return nil
	}
	if prev := t.known[subID]; prev != nil {
		if strings.TrimSpace(entry.Title) != "" {
			prev.Title = entry.Title
		}
		if strings.TrimSpace(entry.Description) != "" {
			prev.Description = entry.Description
		}
		if strings.TrimSpace(entry.ConversationID) != "" && prev.ConversationID == "" {
			prev.ConversationID = entry.ConversationID
		}
		t.active[subID] = prev
		return []contracts.CanonicalEvent{buildAgySubagentEvent(prev, "running", "", nowMs)}
	}
	cp := entry
	t.active[subID] = &cp
	t.known[subID] = &cp
	if cp.ParentToolCallID != "" {
		t.byTool[cp.ParentToolCallID] = appendUniqueString(t.byTool[cp.ParentToolCallID], subID)
	}
	t.order = appendUniqueString(t.order, subID)
	return []contracts.CanonicalEvent{buildAgySubagentEvent(&cp, "running", "", nowMs)}
}

func extractAgySendMessageRecipient(toolName, toolTitle, inputJSON string) string {
	norm := normalizeHeuristicToolName(toolName)
	if norm != "send_message" {
		if cand := extractTitleToolCandidate(toolTitle); cand != "" {
			norm = normalizeHeuristicToolName(cand)
		}
	}
	if norm != "send_message" {
		return ""
	}
	obj := decodeJSONObject(inputJSON)
	if len(obj) == 0 {
		return ""
	}
	return readJSONStringField(obj, "Recipient", "recipient", "conversationId", "conversation_id", "subagentId", "subagent_id")
}

// onToolStartLocked 在工具启动或入参富化时登记运行中的 Antigravity 子代理。
// 若底层会话已激活真实 ACP L1 原生子代理或 L2 嵌套归属，则不生成合成条目避免双卡片。
func (t *agySubagentTracker) onToolStartLocked(
	toolCallID string,
	toolName string,
	toolTitle string,
	inputJSON string,
	nowMs int64,
) []contracts.CanonicalEvent {
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" {
		return nil
	}
	kind, specs := parseAgySubagentStartSpecs(tcID, toolName, toolTitle, inputJSON)
	if kind == agySubagentToolNone || len(specs) == 0 {
		return nil
	}

	if t.active == nil {
		t.active = make(map[string]*agySubagentEntry)
	}
	if t.known == nil {
		t.known = make(map[string]*agySubagentEntry)
	}
	if t.byTool == nil {
		t.byTool = make(map[string][]string)
	}

	var events []contracts.CanonicalEvent
	if existingIDs := t.byTool[tcID]; len(existingIDs) > 0 {
		// 工具此前已登记（例如 content_block_start 尚未携带完整入参），若新入参补齐了标题或说明则原位富化。
		if len(existingIDs) == len(specs) {
			for i, subID := range existingIDs {
				entry := t.active[subID]
				if entry == nil {
					continue
				}
				spec := specs[i]
				changed := false
				if spec.Title != "" && spec.Title != entry.Title {
					entry.Title = spec.Title
					changed = true
				}
				if spec.Description != "" && spec.Description != entry.Description {
					entry.Description = spec.Description
					changed = true
				}
				if spec.Model != "" && spec.Model != entry.Model {
					entry.Model = spec.Model
					changed = true
				}
				if spec.WorkerName != "" && entry.WorkerName == "" {
					entry.WorkerName = spec.WorkerName
				}
				if changed {
					events = append(events, buildAgySubagentEvent(entry, "running", "", nowMs))
				}
			}
			return events
		}
		// 若 swarm 入参从占位升级为多 worker 分片（n > 1 / tasks），仅追加尚未登记的条目。
		for _, spec := range specs {
			if _, exists := t.known[spec.SubagentID]; exists {
				continue
			}
			cp := spec
			t.active[cp.SubagentID] = &cp
			t.known[cp.SubagentID] = &cp
			t.byTool[tcID] = append(t.byTool[tcID], cp.SubagentID)
			t.order = append(t.order, cp.SubagentID)
			events = append(events, buildAgySubagentEvent(&cp, "running", "", nowMs))
		}
		return events
	}

	for _, spec := range specs {
		cp := spec
		t.active[cp.SubagentID] = &cp
		t.known[cp.SubagentID] = &cp
		t.byTool[tcID] = append(t.byTool[tcID], cp.SubagentID)
		t.order = append(t.order, cp.SubagentID)
		events = append(events, buildAgySubagentEvent(&cp, "running", "", nowMs))
	}
	return events
}

// onToolEndLocked 处理子代理工具完成以及 `manage_subagents`/`swarm` 的显式中止动作：
//   - 异步拉起类工具（`invoke_subagent`、`swarm(add)`）成功返回仅代表后台子代理已启动，保持 `running` 等待取消或回合结算；
//   - 失败返回立即收敛为 `failed`；
//   - 同步阻塞类工具（`browser_subagent`）成功返回立即收敛为 `idle`；
//   - `manage_subagents(kill/kill_all)` 与 `swarm(kill)` 成功返回立即将匹配运行中子代理收敛为 `cancelled`。
func (t *agySubagentTracker) onToolEndLocked(
	toolCallID string,
	toolName string,
	toolTitle string,
	inputJSON string,
	output string,
	isError bool,
	nowMs int64,
) []contracts.CanonicalEvent {
	tcID := strings.TrimSpace(toolCallID)
	if tcID != "" && len(t.byTool[tcID]) > 0 {
		subIDs := append([]string(nil), t.byTool[tcID]...)
		if isError {
			var events []contracts.CanonicalEvent
			for _, subID := range subIDs {
				if entry := t.removeLocked(subID); entry != nil {
					events = append(events, buildAgySubagentEvent(entry, "failed", "error", nowMs))
				}
			}
			return events
		}

		convID := extractAgySubagentConversationID(output)
		var events []contracts.CanonicalEvent
		for _, subID := range subIDs {
			entry := t.active[subID]
			if entry == nil {
				continue
			}
			if convID != "" && entry.ConversationID == "" {
				entry.ConversationID = convID
			}
			if !entry.Async {
				t.removeLocked(subID)
				events = append(events, buildAgySubagentEvent(entry, "idle", "end_turn", nowMs))
			}
		}
		return events
	}

	if isError || (len(t.active) == 0 && len(t.known) == 0) {
		return nil
	}

	norm := resolveAgyControlToolName(toolName, toolTitle)
	switch norm {
	case "manage_subagents":
		return t.handleManageSubagentsEndLocked(inputJSON, nowMs)
	case "swarm":
		return t.handleSwarmKillEndLocked(inputJSON, nowMs)
	default:
		return nil
	}
}

// dismissForParentToolCallLocked 在未来 `agy` 版本发送真实 ACP L1 `SessionReference` 时，
// 立即移除同 `parentToolCallID` 的合成条目并发射终态收口，杜绝双卡片残留。
func (t *agySubagentTracker) dismissForParentToolCallLocked(parentToolCallID string, nowMs int64) []contracts.CanonicalEvent {
	tcID := strings.TrimSpace(parentToolCallID)
	if tcID == "" || len(t.byTool[tcID]) == 0 {
		return nil
	}
	subIDs := append([]string(nil), t.byTool[tcID]...)
	var events []contracts.CanonicalEvent
	for _, subID := range subIDs {
		if entry := t.removeLocked(subID); entry != nil {
			events = append(events, buildAgySubagentEvent(entry, "unknown", "superseded", nowMs))
		}
	}
	return events
}

// onTurnSettledLocked 在父回合结算时收敛仍处于运行态的 Antigravity 子代理：
//   - 正常完成（TURN_STATUS_COMPLETED）时，保留经热交接继承且仍处于 active 的异步子代理继续在后台存活，
//     绝不无证据伪造 idle/end_turn，仅收敛本轮新派生子代理并清理其余已静默条目（BUG 0195 Q-05）；
//   - 异常中止/失败（ABORTED / FAILED）时，统一收敛全部活跃子代理并清空追踪表。
func (t *agySubagentTracker) onTurnSettledLocked(status corev1.TurnStatus, nowMs int64) []contracts.CanonicalEvent {
	if status == corev1.TurnStatus_TURN_STATUS_COMPLETED {
		var (
			events      []contracts.CanonicalEvent
			keptOrder   []string
			keptActive  map[string]*agySubagentEntry
			keptKnown   map[string]*agySubagentEntry
			keptByTool  map[string][]string
		)
		for _, subID := range t.order {
			entry := t.active[subID]
			if entry == nil {
				continue
			}
			if entry.Inherited {
				if keptActive == nil {
					keptActive = make(map[string]*agySubagentEntry)
					keptKnown = make(map[string]*agySubagentEntry)
					keptByTool = make(map[string][]string)
				}
				keptActive[subID] = entry
				keptKnown[subID] = entry
				keptOrder = append(keptOrder, subID)
				if entry.ParentToolCallID != "" {
					keptByTool[entry.ParentToolCallID] = appendUniqueString(keptByTool[entry.ParentToolCallID], subID)
				}
				continue
			}
			events = append(events, buildAgySubagentEvent(entry, "idle", "end_turn", nowMs))
		}
		t.active = keptActive
		t.known = keptKnown
		t.byTool = keptByTool
		t.order = keptOrder
		return events
	}

	if len(t.active) == 0 {
		t.resetLocked()
		return nil
	}
	subState := "idle"
	idleReason := "end_turn"
	switch status {
	case corev1.TurnStatus_TURN_STATUS_ABORTED:
		subState = "cancelled"
		idleReason = "cancelled"
	case corev1.TurnStatus_TURN_STATUS_FAILED:
		subState = "failed"
		idleReason = "error"
	}

	var events []contracts.CanonicalEvent
	for _, subID := range t.order {
		entry := t.active[subID]
		if entry == nil {
			continue
		}
		events = append(events, buildAgySubagentEvent(entry, subState, idleReason, nowMs))
	}
	t.resetLocked()
	return events
}

func (t *agySubagentTracker) handleManageSubagentsEndLocked(inputJSON string, nowMs int64) []contracts.CanonicalEvent {
	obj := decodeJSONObject(inputJSON)
	if len(obj) == 0 {
		return nil
	}
	action := strings.ToLower(readJSONStringField(obj, "Action", "action"))
	lookupEntry := func(subID string) *agySubagentEntry {
		if e := t.active[subID]; e != nil {
			return e
		}
		return t.known[subID]
	}
	switch action {
	case "kill_all":
		var toCancel []string
		for _, subID := range t.order {
			if entry := lookupEntry(subID); entry != nil && entry.Kind == agySubagentToolInvoke {
				toCancel = append(toCancel, subID)
			}
		}
		var events []contracts.CanonicalEvent
		for _, subID := range toCancel {
			if entry := t.removeLocked(subID); entry != nil {
				events = append(events, buildAgySubagentEvent(entry, "cancelled", "cancelled", nowMs))
			}
		}
		return events

	case "kill":
		targets := readJSONStringSliceField(obj, "ConversationIds", "conversation_ids", "conversationIds")
		if len(targets) == 0 {
			return nil
		}
		targetSet := make(map[string]struct{}, len(targets))
		for _, raw := range targets {
			if clean := strings.TrimSpace(raw); clean != "" {
				targetSet[clean] = struct{}{}
			}
		}
		var toCancel []string
		for _, subID := range t.order {
			entry := lookupEntry(subID)
			if entry == nil || entry.Kind != agySubagentToolInvoke {
				continue
			}
			if _, ok := targetSet[entry.ConversationID]; ok {
				toCancel = append(toCancel, subID)
				continue
			}
			if _, ok := targetSet[entry.SubagentID]; ok {
				toCancel = append(toCancel, subID)
				continue
			}
			if _, ok := targetSet[entry.ParentToolCallID]; ok {
				toCancel = append(toCancel, subID)
			}
		}
		var events []contracts.CanonicalEvent
		for _, subID := range toCancel {
			if entry := t.removeLocked(subID); entry != nil {
				events = append(events, buildAgySubagentEvent(entry, "cancelled", "cancelled", nowMs))
			}
		}
		return events
	default:
		return nil
	}
}

func (t *agySubagentTracker) handleSwarmKillEndLocked(inputJSON string, nowMs int64) []contracts.CanonicalEvent {
	obj := decodeJSONObject(inputJSON)
	if len(obj) == 0 {
		return nil
	}
	if !strings.EqualFold(readJSONStringField(obj, "action", "Action"), "kill") {
		return nil
	}
	workerName := strings.TrimSpace(readJSONStringField(obj, "name", "Name"))
	if workerName == "" {
		return nil
	}
	var toCancel []string
	for _, subID := range t.order {
		entry := t.active[subID]
		if entry == nil {
			entry = t.known[subID]
		}
		if entry == nil || entry.Kind != agySubagentToolSwarm {
			continue
		}
		if entry.WorkerName == workerName || strings.HasPrefix(entry.WorkerName, workerName+"-") {
			toCancel = append(toCancel, subID)
		}
	}
	var events []contracts.CanonicalEvent
	for _, subID := range toCancel {
		if entry := t.removeLocked(subID); entry != nil {
			events = append(events, buildAgySubagentEvent(entry, "cancelled", "cancelled", nowMs))
		}
	}
	return events
}

func (t *agySubagentTracker) removeLocked(subagentID string) *agySubagentEntry {
	entry := t.active[subagentID]
	if entry == nil {
		entry = t.known[subagentID]
	}
	if entry == nil {
		return nil
	}
	delete(t.active, subagentID)
	delete(t.known, subagentID)
	if ids := t.byTool[entry.ParentToolCallID]; len(ids) > 0 {
		filtered := ids[:0]
		for _, id := range ids {
			if id != subagentID {
				filtered = append(filtered, id)
			}
		}
		if len(filtered) == 0 {
			delete(t.byTool, entry.ParentToolCallID)
		} else {
			t.byTool[entry.ParentToolCallID] = filtered
		}
	}
	for i, id := range t.order {
		if id == subagentID {
			t.order = append(t.order[:i], t.order[i+1:]...)
			break
		}
	}
	return entry
}

func buildAgySubagentEvent(entry *agySubagentEntry, state, idleReason string, nowMs int64) contracts.CanonicalEvent {
	// 仅运行态携带入参请求模型，终态留空由 FillSubagentMetadata 保留 transcript 捕获的权威真实模型，避免反向降级。
	subModel := ""
	if state == "running" {
		subModel = runtimesnapshot.NormalizeSubagentModel(entry.Model)
	}
	return contracts.CanonicalEvent{
		Kind:                contracts.CanonicalEventSubagentUpdated,
		SubagentID:          entry.SubagentID,
		ParentToolCallID:    entry.ParentToolCallID,
		RecognitionTier:     "heuristic",
		SubagentTitle:       entry.Title,
		SubagentDescription: entry.Description,
		SubagentModel:       subModel,
		SubagentState:       state,
		SubagentIdleReason:  idleReason,
		SubagentCanCancel:   false,
		TimestampUnixMs:     nowMs,
	}
}

func resolveAgyControlToolName(toolName, toolTitle string) string {
	if norm := normalizeHeuristicToolName(toolName); norm == "manage_subagents" || norm == "swarm" {
		return norm
	}
	if cand := extractTitleToolCandidate(toolTitle); cand != "" {
		if norm := normalizeHeuristicToolName(cand); norm == "manage_subagents" || norm == "swarm" {
			return norm
		}
	}
	return ""
}

func parseAgySubagentStartSpecs(
	tcID string,
	toolName string,
	toolTitle string,
	inputJSON string,
) (agySubagentToolKind, []agySubagentEntry) {
	norm := normalizeHeuristicToolName(toolName)
	if norm != "invoke_subagent" && norm != "browser_subagent" && norm != "swarm" {
		if cand := extractTitleToolCandidate(toolTitle); cand != "" {
			norm = normalizeHeuristicToolName(cand)
		}
	}

	obj := decodeJSONObject(inputJSON)
	requestedModel := runtimesnapshot.NormalizeSubagentModel(
		readJSONStringField(obj, "Model", "model", "model_id", "modelId"),
	)
	switch norm {
	case "invoke_subagent":
		title := readJSONStringField(obj, "Role", "role", "title", "Title", "name", "Name", "TypeName", "type_name", "subagent_type")
		desc := readJSONStringField(obj, "Prompt", "prompt", "Task", "task", "description", "Description", "instructions")
		return agySubagentToolInvoke, []agySubagentEntry{
			{
				SubagentID:       agySubagentIDPrefix + tcID,
				ParentToolCallID: tcID,
				Kind:             agySubagentToolInvoke,
				Title:            title,
				Description:      desc,
				Model:            requestedModel,
				Async:            true,
			},
		}

	case "browser_subagent":
		title := readJSONStringField(obj, "TaskName", "task_name", "taskName", "Role", "role", "title", "Title", "name", "Name")
		desc := readJSONStringField(obj, "Task", "task", "Prompt", "prompt", "description", "Description")
		return agySubagentToolBrowser, []agySubagentEntry{
			{
				SubagentID:       agySubagentIDPrefix + tcID,
				ParentToolCallID: tcID,
				Kind:             agySubagentToolBrowser,
				Title:            title,
				Description:      desc,
				Model:            requestedModel,
				Async:            false,
			},
		}

	case "swarm":
		if !strings.EqualFold(readJSONStringField(obj, "action", "Action"), "add") {
			return agySubagentToolNone, nil
		}
		baseName := readJSONStringField(obj, "name", "Name")
		brief := readJSONStringField(obj, "brief", "Brief", "prompt", "Prompt", "description", "Description")
		tasks := readJSONStringSliceField(obj, "tasks", "Tasks")
		n := readJSONIntField(obj, "n", "N")

		count := 1
		if len(tasks) > 0 {
			count = len(tasks)
		} else if n > 1 {
			count = n
		}
		if count > maxAgySwarmSpawnBatchSize {
			count = maxAgySwarmSpawnBatchSize
		}

		if count <= 1 {
			workerName := baseName
			if len(tasks) == 1 && baseName != "" {
				workerName = baseName + "-1"
			}
			desc := brief
			if len(tasks) == 1 {
				desc = utility.FirstNonBlank(tasks[0], brief)
			}
			return agySubagentToolSwarm, []agySubagentEntry{
				{
					SubagentID:       agySubagentIDPrefix + tcID,
					ParentToolCallID: tcID,
					Kind:             agySubagentToolSwarm,
					Title:            workerName,
					Description:      desc,
					Model:            requestedModel,
					Async:            true,
					WorkerName:       workerName,
				},
			}
		}

		entries := make([]agySubagentEntry, 0, count)
		for i := 1; i <= count; i++ {
			workerName := fmt.Sprintf("worker-%d", i)
			if baseName != "" {
				workerName = fmt.Sprintf("%s-%d", baseName, i)
			}
			desc := brief
			if i-1 < len(tasks) && strings.TrimSpace(tasks[i-1]) != "" {
				desc = strings.TrimSpace(tasks[i-1])
			}
			entries = append(entries, agySubagentEntry{
				SubagentID:       fmt.Sprintf("%s%s:%d", agySubagentIDPrefix, tcID, i),
				ParentToolCallID: tcID,
				Kind:             agySubagentToolSwarm,
				Title:            workerName,
				Description:      desc,
				Model:            requestedModel,
				Async:            true,
				WorkerName:       workerName,
			})
		}
		return agySubagentToolSwarm, entries

	default:
		return agySubagentToolNone, nil
	}
}

func extractAgySubagentConversationID(output string) string {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return ""
	}
	if obj := decodeJSONObject(trimmed); len(obj) > 0 {
		if id := readJSONStringField(obj,
			"conversationId", "conversation_id",
			"subagentId", "subagent_id",
			"agentId", "agent_id",
			"sessionId", "session_id",
		); id != "" {
			return id
		}
	}
	if match := agySubagentConvIDPattern.FindStringSubmatch(trimmed); len(match) >= 2 {
		return strings.TrimSpace(match[1])
	}
	return ""
}

func decodeJSONObject(raw string) map[string]json.RawMessage {
	trimmed := bytes.TrimSpace([]byte(raw))
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return nil
	}
	return obj
}

func readJSONStringField(obj map[string]json.RawMessage, keys ...string) string {
	if len(obj) == 0 {
		return ""
	}
	for _, key := range keys {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func readJSONStringSliceField(obj map[string]json.RawMessage, keys ...string) []string {
	if len(obj) == 0 {
		return nil
	}
	for _, key := range keys {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var list []string
		if err := json.Unmarshal(raw, &list); err == nil && len(list) > 0 {
			return list
		}
	}
	return nil
}

func readJSONIntField(obj map[string]json.RawMessage, keys ...string) int {
	if len(obj) == 0 {
		return 0
	}
	for _, key := range keys {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var n int
		if err := json.Unmarshal(raw, &n); err == nil && n > 0 {
			return n
		}
	}
	return 0
}
