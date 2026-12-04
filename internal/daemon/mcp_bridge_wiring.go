package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出 Daemon 侧 MCP 工具路由适配器
// ==============================

// DaemonMCPToolAdapter 将 [DaemonCorePool] 托管的内置受控工具（`request_project_mount`）
// 与已授权插件 AI 工具（`plugin__<plugin-id>__<tool-name>`）统一适配为 [contracts.MCPToolRouter]，
// 供 `verdor-mcp-bridge` 聚合网关在已鉴权的真实会话作用域内列举与执行。
//
// 安全边界：
//   - 所有调用严格绑定经网关 Token 查表解析出的 `req.SessionID`，绝不信任模型入参自报；
//   - `request_project_mount` 直接复用既有 [DaemonCorePool.ExecuteProjectMountTool] 审批闭环；
//   - 声明 `RequiresApproval == true` 的插件工具统一经 [ApprovalBroker] 挂起人工审批后再执行。
type DaemonMCPToolAdapter struct {
	pool     *DaemonCorePool
	tagTools contracts.MCPToolRouter // 可选内建会话标签工具路由器（由装配层注入，跨层零反向依赖）
}

var _ contracts.MCPToolProvider = (*DaemonMCPToolAdapter)(nil)
var _ contracts.MCPToolExecutor = (*DaemonMCPToolAdapter)(nil)
var _ contracts.MCPToolRouter = (*DaemonMCPToolAdapter)(nil)

// NewDaemonMCPToolAdapter 创建绑定 pool 的 [DaemonMCPToolAdapter] 实例。
func NewDaemonMCPToolAdapter(pool *DaemonCorePool) *DaemonMCPToolAdapter {
	return &DaemonMCPToolAdapter{pool: pool}
}

// SetTagToolRouter 绑定内建会话标签工具路由器（如 `mcpbridge.TagToolProvider`），
// 使仅接入 [DaemonMCPToolAdapter] 的调用方亦可发现与执行 `verdor_manage_session_tags`。
func (a *DaemonMCPToolAdapter) SetTagToolRouter(router contracts.MCPToolRouter) {
	if a == nil {
		return
	}
	a.tagTools = router
}

// ListTools 列举指定已鉴权 sessionID 可见的内置挂载工具与已授权插件 AI 工具。
func (a *DaemonMCPToolAdapter) ListTools(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	if a == nil || a.pool == nil {
		return nil, nil
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, fmt.Errorf("%w: authenticated session_id is required", contracts.ErrInvalidArgument)
	}

	projectID, workspaceRoot, _, err := a.pool.ResolveSessionSkillContext(ctx, sessionID)
	if err != nil {
		return nil, err
	}

	var defs []contracts.MCPToolDefinition
	if a.pool.projectManager() != nil && projectID != "" {
		listReposSpec := BuiltinListRegisteredReposToolSpec()
		mountSpec := BuiltinProjectMountToolSpec()
		defs = append(defs,
			contracts.MCPToolDefinition{
				Name:             ToolNameListRegisteredRepos,
				Description:      listReposSpec.Description,
				InputSchemaJSON:  listReposSpec.InputSchemaJSON,
				RequiresApproval: false,
				Source:           "builtin",
			},
			contracts.MCPToolDefinition{
				Name:             ToolNameRequestProjectMount,
				Description:      mountSpec.Description,
				InputSchemaJSON:  mountSpec.InputSchemaJSON,
				RequiresApproval: true,
				Source:           "builtin",
			},
		)
	}
	// 暴露单层 SubSession 编排工具定义，由 MCPBridge.SetToolFilter(pool.MCPToolFilter()) 按会话深度裁剪，
	// 同时在 CallTool 入口执行服务端二次深度校验（双重防线）。
	defs = append(defs, BuiltinSubSessionMCPToolDefs()...)

	if a.tagTools != nil {
		if tagDefs, tagErr := a.tagTools.ListTools(ctx, sessionID); tagErr == nil && len(tagDefs) > 0 {
			defs = append(defs, tagDefs...)
		}
	}

	if pluginRT := a.pool.pluginRuntime(); pluginRT != nil {
		pluginTools, listErr := pluginRT.ListAITools(ctx, workspaceRoot)
		if listErr != nil {
			return nil, listErr
		}
		for _, pt := range pluginTools {
			qName := normalizePluginToolQualifiedName(pt)
			if qName == "" {
				continue
			}
			schema := strings.TrimSpace(pt.InputSchemaJSON)
			if schema == "" {
				schema = `{"type":"object","properties":{}}`
			}
			defs = append(defs, contracts.MCPToolDefinition{
				Name:             qName,
				Description:      pt.Description,
				InputSchemaJSON:  schema,
				RequiresApproval: pt.RequiresApproval,
				Source:           "plugin",
			})
		}
	}
	return defs, nil
}

// CallTool 在网关已鉴权的 `req.SessionID` 作用域内执行 `request_project_mount` 或已授权插件工具。
func (a *DaemonMCPToolAdapter) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if a == nil || a.pool == nil {
		return contracts.MCPToolCallResult{IsError: true, Content: "daemon pool unavailable"}, contracts.ErrPreconditionFailed
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		return contracts.MCPToolCallResult{IsError: true, Content: "authenticated session_id is required"}, fmt.Errorf("%w: authenticated session_id is required", contracts.ErrInvalidArgument)
	}
	toolName := strings.TrimSpace(req.ToolName)
	if toolName == "" {
		return contracts.MCPToolCallResult{IsError: true, Content: "tool_name is required"}, fmt.Errorf("%w: tool_name is required", contracts.ErrInvalidArgument)
	}

	if toolName == ToolNameListRegisteredRepos {
		out, err := a.pool.ExecuteListRegisteredReposTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			msg := out
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			return contracts.MCPToolCallResult{Content: msg, IsError: true}, err
		}
		return contracts.MCPToolCallResult{Content: out}, nil
	}

	if toolName == ToolNameRequestProjectMount {
		out, err := a.pool.ExecuteProjectMountTool(ctx, sessionID, "", req.ArgumentsJSON)
		if err != nil {
			msg := out
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			return contracts.MCPToolCallResult{Content: msg, IsError: true}, err
		}
		return contracts.MCPToolCallResult{Content: out}, nil
	}

	switch toolName {
	case ToolNameSpawnSubSession:
		out, err := a.pool.ExecuteSpawnSubSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			msg := out
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			return contracts.MCPToolCallResult{Content: msg, IsError: true}, err
		}
		return contracts.MCPToolCallResult{Content: out}, nil
	case ToolNameListSubSessions:
		out, err := a.pool.ExecuteListSubSessionsTool(ctx, sessionID)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{Content: out}, nil
	case ToolNameMessageSubSession:
		out, err := a.pool.ExecuteMessageSubSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{Content: out}, nil
	case ToolNameCancelSubSession:
		out, err := a.pool.ExecuteCancelSubSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{Content: out}, nil
	case "verdor_manage_session_tags":
		if a.tagTools != nil {
			return a.tagTools.CallTool(ctx, req)
		}
	}

	if strings.HasPrefix(toolName, "plugin__") {
		pluginRT := a.pool.pluginRuntime()
		if pluginRT == nil {
			err := fmt.Errorf("%w: plugin runtime unavailable", contracts.ErrPreconditionFailed)
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		_, workspaceRoot, _, err := a.pool.ResolveSessionSkillContext(ctx, sessionID)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		pluginTools, listErr := pluginRT.ListAITools(ctx, workspaceRoot)
		if listErr != nil {
			return contracts.MCPToolCallResult{Content: listErr.Error(), IsError: true}, listErr
		}
		var matched *contracts.PluginToolSpec
		for i := range pluginTools {
			if normalizePluginToolQualifiedName(pluginTools[i]) == toolName {
				cp := pluginTools[i]
				matched = &cp
				break
			}
		}
		if matched == nil {
			err := fmt.Errorf("%w: plugin tool %q is not authorized or not found", contracts.ErrNotFound, toolName)
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}

		var out string
		if matched.RequiresApproval {
			out, err = a.pool.executePluginToolWithApproval(ctx, sessionID, workspaceRoot, *matched, req.ArgumentsJSON)
		} else {
			out, err = pluginRT.ExecuteAITool(ctx, workspaceRoot, sessionID, toolName, req.ArgumentsJSON)
		}
		if err != nil {
			msg := out
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			return contracts.MCPToolCallResult{Content: msg, IsError: true}, err
		}
		return contracts.MCPToolCallResult{Content: out}, nil
	}

	err := fmt.Errorf("%w: tool %q not handled by daemon adapter", contracts.ErrNotFound, toolName)
	return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
}

// AuthorizeExternalMCPTool 为经 MCP Bridge 触发的托管外部 MCP 工具调用挂起人工审批并阻塞等待裁决。
//
// 安全边界：
//   - 当审批仲裁器缺失或会话 ID 为空时采取 Fail-Closed 策略直接拒绝执行；
//   - 复用 [ApprovalBroker] 与 [ApprovalPendingNotice] 跨端审批闭环；
//   - 当调用方 ctx 取消时，同步在 [ApprovalBroker] 标记该审批已取消并广播 [corev1.ApprovalResolvedNotice]，绝不残留僵尸审批卡。
func (p *DaemonCorePool) AuthorizeExternalMCPTool(
	ctx context.Context,
	req contracts.MCPToolCallRequest,
	def contracts.MCPToolDefinition,
) (bool, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || p.approvals == nil {
		return false, "approval broker unavailable", nil
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		return false, "authenticated session_id is required", nil
	}
	toolName := strings.TrimSpace(req.ToolName)
	if toolName == "" {
		toolName = strings.TrimSpace(def.Name)
	}
	if toolName == "" {
		return false, "tool_name is required", nil
	}

	toolCallID := "tc_mcp_" + uuid.NewString()
	approvalID := "apr_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()
	summary := fmt.Sprintf("Execute external MCP tool %s", toolName)
	if strings.TrimSpace(def.Description) != "" {
		summary = fmt.Sprintf("Execute external MCP tool %s: %s", toolName, strings.TrimSpace(def.Description))
	}

	rec := &contracts.ApprovalRecord{
		ApprovalID:      approvalID,
		SessionID:       sessionID,
		ToolCallID:      toolCallID,
		ToolName:        toolName,
		InputJSON:       req.ArgumentsJSON,
		Reason:          summary,
		SupportsRewrite: false,
		Status:          "pending",
		CreatedUnixMs:   nowMs,
	}

	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		rec.TurnID = actor.ActiveTurnID()
	}

	pending := &pendingExternalMCPApproval{
		approvalID: approvalID,
		sessionID:  sessionID,
		toolName:   toolName,
		resultCh:   make(chan externalMCPApprovalResult, 1),
	}

	p.extMCPApprovalsMu.Lock()
	if p.extMCPApprovals == nil {
		p.extMCPApprovals = make(map[string]*pendingExternalMCPApproval)
	}
	p.extMCPApprovals[approvalID] = pending
	p.extMCPApprovalsMu.Unlock()

	var regErr error
	if actor != nil {
		regErr = actor.RegisterExternalApproval(ctx, rec)
	} else {
		regErr = p.approvals.Register(ctx, rec)
		if regErr == nil && p.noticeBus != nil {
			p.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
				SessionId:  sessionID,
				ApprovalId: approvalID,
				ToolCallId: toolCallID,
				ToolName:   toolName,
				Summary:    summary,
			})
		}
	}
	if regErr != nil {
		p.extMCPApprovalsMu.Lock()
		delete(p.extMCPApprovals, approvalID)
		p.extMCPApprovalsMu.Unlock()
		return false, fmt.Sprintf("register approval failed: %v", regErr), mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		return res.allowed, res.reason, res.err
	case <-ctx.Done():
		p.extMCPApprovalsMu.Lock()
		_, existed := p.extMCPApprovals[approvalID]
		if existed {
			delete(p.extMCPApprovals, approvalID)
		}
		p.extMCPApprovalsMu.Unlock()
		if existed {
			p.abortPendingExternalApproval(sessionID, approvalID, "external mcp tool request canceled")
		}
		return false, "external mcp tool request canceled", mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有插件与外部 MCP 审批闭环与工具名归一化辅助
// ==============================

type pendingPluginToolApproval struct {
	approvalID    string
	sessionID     string
	workspaceRoot string
	spec          contracts.PluginToolSpec
	inputJSON     string
	resultCh      chan pluginToolApprovalResult
}

type pluginToolApprovalResult struct {
	output string
	err    error
}

type pendingExternalMCPApproval struct {
	approvalID string
	sessionID  string
	toolName   string
	resultCh   chan externalMCPApprovalResult
}

type externalMCPApprovalResult struct {
	allowed bool
	reason  string
	err     error
}

// resolveExternalToolApproval 统一分发内置 `request_project_mount`、`spawn_subsession` 越界挂载、需审批插件工具与托管外部 MCP 工具裁决。
func (p *DaemonCorePool) resolveExternalToolApproval(
	ctx context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
) (bool, error) {
	if handled, err := p.resolveProjectMountApproval(ctx, approvalID, decision); handled {
		return true, err
	}
	if handled, err := p.resolveSpawnSubSessionApproval(ctx, approvalID, decision); handled {
		return true, err
	}
	if handled, err := p.resolvePluginToolApproval(ctx, approvalID, decision); handled {
		return true, err
	}
	return p.resolveExternalMCPApproval(ctx, approvalID, decision)
}

func (p *DaemonCorePool) executePluginToolWithApproval(
	ctx context.Context,
	sessionID string,
	workspaceRoot string,
	spec contracts.PluginToolSpec,
	inputJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	qualifiedName := normalizePluginToolQualifiedName(spec)
	toolCallID := "tc_plg_" + uuid.NewString()
	approvalID := "apr_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()
	summary := fmt.Sprintf("Execute plugin tool %s", qualifiedName)
	if strings.TrimSpace(spec.Description) != "" {
		summary = fmt.Sprintf("Execute plugin tool %s: %s", qualifiedName, strings.TrimSpace(spec.Description))
	}

	rec := &contracts.ApprovalRecord{
		ApprovalID:      approvalID,
		SessionID:       sessionID,
		ToolCallID:      toolCallID,
		ToolName:        qualifiedName,
		InputJSON:       inputJSON,
		Reason:          summary,
		SupportsRewrite: false,
		Status:          "pending",
		CreatedUnixMs:   nowMs,
	}

	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		rec.TurnID = actor.ActiveTurnID()
	}

	pending := &pendingPluginToolApproval{
		approvalID:    approvalID,
		sessionID:     sessionID,
		workspaceRoot: workspaceRoot,
		spec:          spec,
		inputJSON:     inputJSON,
		resultCh:      make(chan pluginToolApprovalResult, 1),
	}

	p.pluginApprovalsMu.Lock()
	p.pluginApprovals[approvalID] = pending
	p.pluginApprovalsMu.Unlock()

	if p.approvals == nil {
		return "", status.Error(codes.FailedPrecondition, "approval broker unavailable")
	}

	var regErr error
	if actor != nil {
		regErr = actor.RegisterExternalApproval(ctx, rec)
	} else {
		regErr = p.approvals.Register(ctx, rec)
		if regErr == nil && p.noticeBus != nil {
			p.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
				SessionId:  sessionID,
				ApprovalId: approvalID,
				ToolCallId: toolCallID,
				ToolName:   qualifiedName,
				Summary:    summary,
			})
		}
	}
	if regErr != nil {
		p.pluginApprovalsMu.Lock()
		delete(p.pluginApprovals, approvalID)
		p.pluginApprovalsMu.Unlock()
		return "", mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		return res.output, res.err
	case <-ctx.Done():
		p.pluginApprovalsMu.Lock()
		_, existed := p.pluginApprovals[approvalID]
		if existed {
			delete(p.pluginApprovals, approvalID)
		}
		p.pluginApprovalsMu.Unlock()
		if existed {
			p.abortPendingExternalApproval(sessionID, approvalID, "plugin tool request canceled")
		}
		return "", mapDomainError(ctx.Err())
	}
}

func (p *DaemonCorePool) resolvePluginToolApproval(
	ctx context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
) (bool, error) {
	p.pluginApprovalsMu.Lock()
	pending, ok := p.pluginApprovals[approvalID]
	if ok {
		delete(p.pluginApprovals, approvalID)
	}
	p.pluginApprovalsMu.Unlock()
	if !ok {
		return false, nil
	}

	qualifiedName := normalizePluginToolQualifiedName(pending.spec)
	if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
		decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
		msg := fmt.Sprintf("plugin tool %s denied by user", qualifiedName)
		if strings.TrimSpace(decision.Reason) != "" {
			msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(decision.Reason))
		}
		outBytes, _ := json.Marshal(map[string]any{
			"approved": false,
			"tool":     qualifiedName,
			"message":  msg,
		})
		pending.resultCh <- pluginToolApprovalResult{
			output: string(outBytes),
			err:    status.Error(codes.PermissionDenied, msg),
		}
		return true, nil
	}

	pluginRT := p.pluginRuntime()
	if pluginRT == nil {
		err := status.Error(codes.FailedPrecondition, "plugin runtime unavailable")
		pending.resultCh <- pluginToolApprovalResult{err: err}
		return true, err
	}

	out, execErr := pluginRT.ExecuteAITool(ctx, pending.workspaceRoot, pending.sessionID, qualifiedName, pending.inputJSON)
	if execErr != nil {
		mapped := mapDomainError(execErr)
		pending.resultCh <- pluginToolApprovalResult{output: out, err: mapped}
		return true, mapped
	}
	pending.resultCh <- pluginToolApprovalResult{output: out}
	return true, nil
}

func (p *DaemonCorePool) cancelSessionPluginApprovals(sessionID string) {
	p.pluginApprovalsMu.Lock()
	var cancelled []*pendingPluginToolApproval
	for id, pending := range p.pluginApprovals {
		if pending.sessionID == sessionID {
			cancelled = append(cancelled, pending)
			delete(p.pluginApprovals, id)
		}
	}
	p.pluginApprovalsMu.Unlock()

	for _, pending := range cancelled {
		select {
		case pending.resultCh <- pluginToolApprovalResult{
			err: status.Error(codes.Canceled, "session deleted"),
		}:
		default:
		}
	}
}

func (p *DaemonCorePool) cancelAllPendingPluginApprovals() {
	p.pluginApprovalsMu.Lock()
	cancelled := make([]*pendingPluginToolApproval, 0, len(p.pluginApprovals))
	for id, pending := range p.pluginApprovals {
		cancelled = append(cancelled, pending)
		delete(p.pluginApprovals, id)
	}
	p.pluginApprovalsMu.Unlock()

	for _, pending := range cancelled {
		select {
		case pending.resultCh <- pluginToolApprovalResult{
			err: status.Error(codes.Unavailable, "daemon shutting down"),
		}:
		default:
		}
	}
}

func (p *DaemonCorePool) resolveExternalMCPApproval(
	_ context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
) (bool, error) {
	p.extMCPApprovalsMu.Lock()
	pending, ok := p.extMCPApprovals[approvalID]
	if ok {
		delete(p.extMCPApprovals, approvalID)
	}
	p.extMCPApprovalsMu.Unlock()
	if !ok {
		return false, nil
	}

	if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
		decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
		msg := fmt.Sprintf("external mcp tool %s denied by user", pending.toolName)
		if strings.TrimSpace(decision.Reason) != "" {
			msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(decision.Reason))
		}
		pending.resultCh <- externalMCPApprovalResult{
			allowed: false,
			reason:  msg,
		}
		return true, nil
	}

	pending.resultCh <- externalMCPApprovalResult{allowed: true}
	return true, nil
}

func (p *DaemonCorePool) cancelSessionExternalMCPApprovals(sessionID string) {
	p.extMCPApprovalsMu.Lock()
	var cancelled []*pendingExternalMCPApproval
	for id, pending := range p.extMCPApprovals {
		if pending.sessionID == sessionID {
			cancelled = append(cancelled, pending)
			delete(p.extMCPApprovals, id)
		}
	}
	p.extMCPApprovalsMu.Unlock()

	for _, pending := range cancelled {
		select {
		case pending.resultCh <- externalMCPApprovalResult{
			allowed: false,
			reason:  "session deleted",
			err:     status.Error(codes.Canceled, "session deleted"),
		}:
		default:
		}
	}
}

func (p *DaemonCorePool) cancelAllPendingExternalMCPApprovals() {
	p.extMCPApprovalsMu.Lock()
	cancelled := make([]*pendingExternalMCPApproval, 0, len(p.extMCPApprovals))
	for id, pending := range p.extMCPApprovals {
		cancelled = append(cancelled, pending)
		delete(p.extMCPApprovals, id)
	}
	p.extMCPApprovalsMu.Unlock()

	for _, pending := range cancelled {
		select {
		case pending.resultCh <- externalMCPApprovalResult{
			allowed: false,
			reason:  "daemon shutting down",
			err:     status.Error(codes.Unavailable, "daemon shutting down"),
		}:
		default:
		}
	}
}

// abortPendingExternalApproval 在外部工具审批因断线/ctx 取消中止时，同步将 ApprovalBroker 标记为拒绝
// 并向会话流与全局 NoticeBus 广播 ApprovalResolved，防止前端遗留僵尸审批卡。
func (p *DaemonCorePool) abortPendingExternalApproval(sessionID, approvalID, reason string) {
	if p == nil || approvalID == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	decision := contracts.ApprovalDecision{
		Kind:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
		Reason: reason,
	}
	const canceledBy = "daemon_canceled"

	var resolvedRec *contracts.ApprovalRecord
	if p.approvals != nil {
		rec, alreadyResolved, err := p.approvals.Resolve(cleanupCtx, sessionID, approvalID, decision, canceledBy)
		if err != nil || alreadyResolved {
			return
		}
		resolvedRec = rec
	}

	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()

	if actor != nil {
		if actor.NotifyExternalApprovalResolved(cleanupCtx, resolvedRec, approvalID, decision, canceledBy) == nil {
			return
		}
	}
	if parentID, _, found := p.resolveSessionLineage(cleanupCtx, sessionID); found && parentID != "" {
		toolCallID := ""
		turnID := ""
		if resolvedRec != nil {
			toolCallID = resolvedRec.ToolCallID
			turnID = resolvedRec.TurnID
		}
		p.pushLiveFrameToParent(parentID, &corev1.SessionServerFrame{
			SessionId:       parentID,
			Seq:             0,
			TimestampUnixMs: time.Now().UnixMilli(),
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ApprovalResolved{
				ApprovalResolved: &corev1.ApprovalResolvedEvent{
					ApprovalId:         approvalID,
					ToolCallId:         toolCallID,
					Decision:           decision.Kind,
					Reason:             decision.Reason,
					ResolvedByClientId: canceledBy,
				},
			},
		})
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
			SessionId:          sessionID,
			ApprovalId:         approvalID,
			Decision:           decision.Kind,
			ResolvedByClientId: canceledBy,
		})
	}
}

func normalizePluginToolQualifiedName(spec contracts.PluginToolSpec) string {
	if q := strings.TrimSpace(spec.QualifiedName); q != "" {
		if strings.HasPrefix(q, "plugin__") {
			return q
		}
	}
	pid := strings.TrimSpace(spec.PluginID)
	tname := strings.TrimSpace(spec.ToolName)
	if pid == "" || tname == "" {
		return ""
	}
	return "plugin__" + pid + "__" + tname
}
