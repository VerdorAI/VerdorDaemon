package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"sync"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
)

// ==============================
// 外部工具审批统一注册表与真实 ToolCallID 回溯
// ==============================

type pendingExternalApprovalEntry struct {
	approvalID        string
	sessionID         string
	autoApproveOnYOLO bool
	onResolve         func(ctx context.Context, decision contracts.ApprovalDecision) error
	onCancel          func(err error)
}

// externalApprovalRegistry 统一管理经 MCP Bridge 与内置受控工具触发的挂起审批等待器
// （涵盖 request_project_mount、spawn_subsession、plugin__* 与托管外部 MCP 工具），
// 消除多套平行互斥锁、等待表与取消清理样板代码。
type externalApprovalRegistry struct {
	mu      sync.Mutex
	entries map[string]*pendingExternalApprovalEntry
}

func newExternalApprovalRegistry() *externalApprovalRegistry {
	return &externalApprovalRegistry{
		entries: make(map[string]*pendingExternalApprovalEntry),
	}
}

// Register 登记一条默认不随 YOLO 模式自动放行的外部工具挂起审批等待器。
func (r *externalApprovalRegistry) Register(
	approvalID string,
	sessionID string,
	onResolve func(ctx context.Context, decision contracts.ApprovalDecision) error,
	onCancel func(err error),
) {
	r.RegisterWithYOLOPolicy(approvalID, sessionID, false, onResolve, onCancel)
}

// RegisterWithYOLOPolicy 登记外部工具挂起审批等待器，并声明是否允许随切入 YOLO 模式自动放行。
func (r *externalApprovalRegistry) RegisterWithYOLOPolicy(
	approvalID string,
	sessionID string,
	autoApproveOnYOLO bool,
	onResolve func(ctx context.Context, decision contracts.ApprovalDecision) error,
	onCancel func(err error),
) {
	if r == nil || strings.TrimSpace(approvalID) == "" {
		return
	}
	r.mu.Lock()
	if r.entries == nil {
		r.entries = make(map[string]*pendingExternalApprovalEntry)
	}
	r.entries[approvalID] = &pendingExternalApprovalEntry{
		approvalID:        approvalID,
		sessionID:         sessionID,
		autoApproveOnYOLO: autoApproveOnYOLO,
		onResolve:         onResolve,
		onCancel:          onCancel,
	}
	r.mu.Unlock()
}

// ListYOLOAutoApproveIDs 返回指定会话中允许随切入 YOLO 模式自动放行的挂起外部审批 ID 列表。
// 仅包含显式标记 autoApproveOnYOLO=true 的非敏感工具（外部 MCP / 常规插件），绝不含敏感越权审批。
func (r *externalApprovalRegistry) ListYOLOAutoApproveIDs(sessionID string) []string {
	if r == nil || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	r.mu.Lock()
	var ids []string
	for id, entry := range r.entries {
		if entry != nil && entry.sessionID == sessionID && entry.autoApproveOnYOLO {
			ids = append(ids, id)
		}
	}
	r.mu.Unlock()
	return ids
}

// Remove 按 approvalID 移除尚未裁决的外部审批等待器；返回该条目原先是否存在。
func (r *externalApprovalRegistry) Remove(approvalID string) bool {
	if r == nil || strings.TrimSpace(approvalID) == "" {
		return false
	}
	r.mu.Lock()
	_, existed := r.entries[approvalID]
	if existed {
		delete(r.entries, approvalID)
	}
	r.mu.Unlock()
	return existed
}

// Resolve 原子摘除指定 approvalID 的等待器并同步派发用户裁决回调；未命中时返回 (false, nil)。
func (r *externalApprovalRegistry) Resolve(
	ctx context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
) (bool, error) {
	if r == nil || strings.TrimSpace(approvalID) == "" {
		return false, nil
	}
	r.mu.Lock()
	entry, ok := r.entries[approvalID]
	if ok {
		delete(r.entries, approvalID)
	}
	r.mu.Unlock()
	if !ok {
		return false, nil
	}
	if entry.onResolve == nil {
		return true, nil
	}
	return true, entry.onResolve(ctx, decision)
}

// CancelSession 摘除并取消归属于指定 sessionID 的全部挂起外部审批等待器，通知调用方以 err 退出。
func (r *externalApprovalRegistry) CancelSession(sessionID string, err error) {
	if r == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	r.mu.Lock()
	var cancelled []*pendingExternalApprovalEntry
	for id, entry := range r.entries {
		if entry.sessionID == sessionID {
			cancelled = append(cancelled, entry)
			delete(r.entries, id)
		}
	}
	r.mu.Unlock()

	for _, entry := range cancelled {
		if entry.onCancel != nil {
			entry.onCancel(err)
		}
	}
}

// CancelAll 摘除并取消注册表中的全部挂起外部审批等待器（用于池关闭时快速唤醒全部阻塞工具调用）。
func (r *externalApprovalRegistry) CancelAll(err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	cancelled := make([]*pendingExternalApprovalEntry, 0, len(r.entries))
	for id, entry := range r.entries {
		cancelled = append(cancelled, entry)
		delete(r.entries, id)
	}
	r.mu.Unlock()

	for _, entry := range cancelled {
		if entry.onCancel != nil {
			entry.onCancel(err)
		}
	}
}

// isSyntheticExternalToolCallID 判断 ToolCallID 是否为空或由 Daemon 外部审批通道生成的占位伪 ID。
func isSyntheticExternalToolCallID(id string) bool {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return true
	}
	return strings.HasPrefix(trimmed, "tc_mcp_") ||
		strings.HasPrefix(trimmed, "tc_browser_") ||
		strings.HasPrefix(trimmed, "tc_auto_") ||
		strings.HasPrefix(trimmed, "tc_cu_") ||
		strings.HasPrefix(trimmed, "tc_plg_") ||
		strings.HasPrefix(trimmed, "tc_pm_") ||
		strings.HasPrefix(trimmed, "tc_spawn_") ||
		strings.HasPrefix(trimmed, "tc_newsess_") ||
		strings.HasPrefix(trimmed, "tc_ext_")
}

// attachNativeExecutionToApproval 从 ctx 提取当前工具执行的 [contracts.NativeToolExecutionHandle]，
// 将执行现场 ID 写入 ApprovalRecord 并立即报告 WAITING_APPROVAL 阶段跃迁（design/0093 §工作方式.5.2）。
func attachNativeExecutionToApproval(ctx context.Context, rec *contracts.ApprovalRecord) contracts.NativeToolExecutionHandle {
	h := contracts.NativeToolExecutionHandleFromContext(ctx)
	if h == nil {
		return nil
	}
	if rec != nil && strings.TrimSpace(rec.NativeExecutionID) == "" {
		rec.NativeExecutionID = h.ExecutionID()
	}
	h.UpdatePhase(corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL, nil)
	return h
}

// notifyNativeExecutionApprovalOutcome 在内部审批裁决返回后将执行现场阶段更新为 RUNNING（批准）或 DENIED（拒绝）。
func notifyNativeExecutionApprovalOutcome(h contracts.NativeToolExecutionHandle, approved bool) {
	if h == nil {
		return
	}
	if approved {
		h.UpdatePhase(corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING, nil)
	} else {
		h.UpdatePhase(corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED, nil)
	}
}

// reconcileExternalApprovalToolCallID 在 Actor 单协程内将缺失或合成占位 ToolCallID 回溯为
// 当前活跃在途的上游 Harness 真实 ToolCallID，使前端时间线能直接将审批「已授权」标签合入对应工具行。
func (a *SessionActor) reconcileExternalApprovalToolCallID(rec *contracts.ApprovalRecord) {
	if a == nil || rec == nil {
		return
	}
	// 优先级 0（O(1) 精确回溯）：优先依据执行现场 NativeExecutionID 命中双平面归并池，
	// 免疫 displayInputJSON 参数改写与并发同名冲突，并精确恢复子代理归属（design/0093 §工作方式.5.2）。
	if strings.TrimSpace(rec.NativeExecutionID) != "" && a.nativeTools != nil {
		if tcID, subID, subTitle, ok := a.nativeTools.ToolCallSlotForExec(rec.NativeExecutionID); ok && tcID != "" {
			rec.ToolCallID = tcID
			if rec.SubagentID == "" && subID != "" {
				rec.SubagentID = subID
			}
			if rec.SubagentTitle == "" && subTitle != "" {
				rec.SubagentTitle = subTitle
			}
			if a.boundApprovalToolCallIDs == nil {
				a.boundApprovalToolCallIDs = make(map[string]string)
			}
			a.boundApprovalToolCallIDs[rec.ApprovalID] = tcID
			return
		}
	}
	if !isSyntheticExternalToolCallID(rec.ToolCallID) {
		return
	}

	usedToolCallIDs := make(map[string]struct{}, len(a.boundApprovalToolCallIDs))
	for aprID, tcID := range a.boundApprovalToolCallIDs {
		if aprID != rec.ApprovalID && tcID != "" {
			usedToolCallIDs[tcID] = struct{}{}
		}
	}

	var (
		exactMatches   []string
		nameMatches    []string
		genericMCPHits []string
	)
	seenCandidates := make(map[string]struct{})

	for i := len(a.acc.blocks) - 1; i >= 0; i-- {
		tu := a.acc.blocks[i].GetToolUse()
		if tu == nil {
			continue
		}
		tcID := strings.TrimSpace(tu.GetToolCallId())
		if tcID == "" {
			continue
		}
		if _, dup := seenCandidates[tcID]; dup {
			continue
		}
		seenCandidates[tcID] = struct{}{}

		slot := contracts.ToolCallSlotKey("", tcID)
		if _, active := a.activeToolCalls[slot]; !active {
			continue
		}
		if _, busy := usedToolCallIDs[tcID]; busy {
			continue
		}

		tier := matchExternalApprovalToToolUse(rec.ToolName, rec.InputJSON, tu.GetToolName(), tu.GetInputJson())
		switch tier {
		case 3:
			exactMatches = append(exactMatches, tcID)
		case 2:
			nameMatches = append(nameMatches, tcID)
		case 1:
			genericMCPHits = append(genericMCPHits, tcID)
		}
	}

	matchedID := ""
	switch {
	case len(exactMatches) == 1:
		matchedID = exactMatches[0]
	case len(exactMatches) == 0 && len(nameMatches) == 1:
		matchedID = nameMatches[0]
	case len(exactMatches) == 0 && len(nameMatches) == 0 && len(genericMCPHits) == 1:
		matchedID = genericMCPHits[0]
	}

	if matchedID != "" {
		rec.ToolCallID = matchedID
		if a.boundApprovalToolCallIDs == nil {
			a.boundApprovalToolCallIDs = make(map[string]string)
		}
		a.boundApprovalToolCallIDs[rec.ApprovalID] = matchedID
		return
	}

	if strings.TrimSpace(rec.ToolCallID) == "" {
		rec.ToolCallID = "tc_ext_" + uuid.NewString()
	}
}

// matchExternalApprovalToToolUse 评估一条在途 ToolUse 与外部审批请求的关联置信度：
//   - 3：工具名匹配且入参 JSON 语义一致；
//   - 2：工具名明确匹配（含直接调用名与 call_mcp_tool 代理包装名）；
//   - 1：上游为 call_mcp_tool 且尚未展开子工具名（用于单在途调用兜底）；
//   - 0：不匹配。
func matchExternalApprovalToToolUse(approvalToolName, approvalInputJSON, toolUseName, toolUseInputJSON string) int {
	normApproval := normalizeComparableToolName(approvalToolName)
	normToolUse := normalizeComparableToolName(toolUseName)
	if normApproval == "" || normToolUse == "" {
		return 0
	}

	// 1. 直接匹配（例如 request_project_mount、spawn_subsession、plugin__* 或直露 mcp__<server>__<tool>）
	if toolNamesEquivalent(normApproval, normToolUse) {
		if jsonPayloadsEquivalent(approvalInputJSON, toolUseInputJSON) {
			return 3
		}
		return 2
	}

	// 2. 上游为 MCP 桥接代理调用（如 Antigravity 的 call_mcp_tool / use_mcp_tool / mcp_call）
	baseUse := stripToolNamespacePrefix(normToolUse)
	if baseUse == "call_mcp_tool" || baseUse == "use_mcp_tool" || baseUse == "mcp_call" {
		wrappedTool, wrappedServer, wrappedArgs := extractWrappedMCPToolCall(toolUseInputJSON)
		if wrappedTool == "" {
			// 流式工具调用可能尚未回填完整入参，允许在全轮仅唯一活跃 call_mcp_tool 时兜底匹配
			return 1
		}
		candidates := []string{normalizeComparableToolName(wrappedTool)}
		if wrappedServer != "" {
			candidates = append(candidates, normalizeComparableToolName("mcp__"+wrappedServer+"__"+wrappedTool))
		}
		for _, cand := range candidates {
			if toolNamesEquivalent(normApproval, cand) {
				if wrappedArgs != "" && jsonPayloadsEquivalent(approvalInputJSON, wrappedArgs) {
					return 3
				}
				return 2
			}
		}
	}

	return 0
}

func normalizeComparableToolName(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

func stripToolNamespacePrefix(name string) string {
	n := normalizeComparableToolName(name)
	if n == "" {
		return ""
	}
	if u := nativetool.Unwrap(n, "{}"); u.ViaVerdorCoreMCP && u.CanonicalName != "" {
		n = strings.ToLower(strings.TrimSpace(u.CanonicalName))
	}
	// 兼容 default_api:foo / verdor-core:foo / server/foo
	if idx := strings.LastIndexAny(n, ":/"); idx >= 0 && idx+1 < len(n) {
		n = n[idx+1:]
	}
	// 兼容 mcp__verdor-core__foo 或 mcp__<server>__<tool>
	if strings.HasPrefix(n, "mcp__") {
		rest := strings.TrimPrefix(n, "mcp__")
		if sep := strings.Index(rest, "__"); sep >= 0 && sep+2 < len(rest) {
			return rest[sep+2:]
		}
		return rest
	}
	return n
}

func toolNamesEquivalent(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	baseA := stripToolNamespacePrefix(a)
	baseB := stripToolNamespacePrefix(b)
	return baseA != "" && baseA == baseB
}

func extractWrappedMCPToolCall(inputJSON string) (toolName, serverName, argsJSON string) {
	trimmed := strings.TrimSpace(inputJSON)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return "", "", ""
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return "", "", ""
	}
	readStr := func(keys ...string) string {
		for _, k := range keys {
			for rawK, rawV := range obj {
				if strings.EqualFold(rawK, k) {
					var s string
					if json.Unmarshal(rawV, &s) == nil && strings.TrimSpace(s) != "" {
						return strings.TrimSpace(s)
					}
				}
			}
		}
		return ""
	}
	toolName = readStr("ToolName", "tool_name", "toolName", "name")
	serverName = readStr("ServerName", "server_name", "serverName", "server")
	for _, k := range []string{"Arguments", "arguments", "args", "input"} {
		for rawK, rawV := range obj {
			if strings.EqualFold(rawK, k) {
				var asStr string
				if json.Unmarshal(rawV, &asStr) == nil {
					argsJSON = strings.TrimSpace(asStr)
				} else {
					argsJSON = strings.TrimSpace(string(rawV))
				}
				break
			}
		}
		if argsJSON != "" {
			break
		}
	}
	return toolName, serverName, argsJSON
}

func jsonPayloadsEquivalent(a, b string) bool {
	ta := strings.TrimSpace(a)
	tb := strings.TrimSpace(b)
	if ta == "" || tb == "" || !json.Valid([]byte(ta)) || !json.Valid([]byte(tb)) {
		return false
	}
	return nativetool.CanonicalArgsHash(ta) == nativetool.CanonicalArgsHash(tb)
}

// registerAndPublishExternalApproval 统一登记外部工具审批记录并发布跨端通知（有活跃 Actor 走 Actor 串行回溯，否则直接落 Broker + NoticeBus）。
func (p *DaemonCorePool) registerAndPublishExternalApproval(
	ctx context.Context,
	actor *SessionActor,
	rec *contracts.ApprovalRecord,
	notice *corev1.ApprovalPendingNotice,
) error {
	if actor != nil {
		return actor.RegisterExternalApproval(ctx, rec)
	}
	if p.approvals == nil {
		return nil
	}
	if err := p.approvals.Register(ctx, rec); err != nil {
		return err
	}
	if p.noticeBus != nil && notice != nil {
		notice.ToolCallId = rec.ToolCallID
		p.noticeBus.PublishApprovalPending(notice)
	}
	return nil
}
