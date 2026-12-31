package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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
	pool            *DaemonCorePool
	tagTools        contracts.MCPToolRouter // 可选内建会话标签工具路由器（由装配层注入，跨层零反向依赖）
	repoRenameTools contracts.MCPToolRouter // 可选内建项目改名提案工具路由器（由装配层注入，跨层零反向依赖）
}

var (
	_ contracts.MCPToolProvider       = (*DaemonMCPToolAdapter)(nil)
	_ contracts.MCPToolExecutor       = (*DaemonMCPToolAdapter)(nil)
	_ contracts.MCPToolRouter         = (*DaemonMCPToolAdapter)(nil)
	_ contracts.BuiltinToolEnumerator = (*DaemonMCPToolAdapter)(nil)
)

// AllBuiltinToolDefinitions 静态枚举 DaemonMCPToolAdapter 托管的全部 11 项第一方内置工具定义
// （WorkspaceMount 2 项 + SubSession 8 项 + SessionArchive 1 项），无视会话项目/层级/自动化裁剪（design/0093）。
func (a *DaemonMCPToolAdapter) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	listReposSpec := BuiltinListRegisteredReposToolSpec()
	mountSpec := BuiltinProjectMountToolSpec()
	subDefs := BuiltinSubSessionMCPToolDefs()
	out := make([]contracts.MCPToolDefinition, 0, 3+len(subDefs))
	out = append(out,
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
	out = append(out, subDefs...)
	out = append(out, BuiltinSessionArchiveMCPToolDef())
	return out
}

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

// SetRepoRenameToolRouter 绑定内建跨引擎项目改名提案工具路由器（如 `mcpbridge.RepoRenameToolProvider`），
// 使仅接入 [DaemonMCPToolAdapter] 的调用方亦可发现与执行 `verdor_propose_project_rename`（design/0067 §3.6）。
func (a *DaemonMCPToolAdapter) SetRepoRenameToolRouter(router contracts.MCPToolRouter) {
	if a == nil {
		return
	}
	a.repoRenameTools = router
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

	// 仅向顶层非自动化主会话暴露 AI 受控归档工具 request_session_archive，并与 MCPToolFilter 形成双重防线（design/0042 §6.1）。
	if parentID, depth, found := a.pool.resolveSessionLineage(ctx, sessionID); found && depth == 0 && parentID == "" && !a.pool.IsAutomationOriginatedSession(ctx, sessionID) {
		defs = append(defs, BuiltinSessionArchiveMCPToolDef())
	}

	if a.tagTools != nil {
		if tagDefs, tagErr := a.tagTools.ListTools(ctx, sessionID); tagErr == nil && len(tagDefs) > 0 {
			defs = append(defs, tagDefs...)
		}
	}
	if a.repoRenameTools != nil {
		if renameDefs, renameErr := a.repoRenameTools.ListTools(ctx, sessionID); renameErr == nil && len(renameDefs) > 0 {
			defs = append(defs, renameDefs...)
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
				Name:                 qName,
				Description:          pt.Description,
				InputSchemaJSON:      schema,
				RequiresApproval:     pt.RequiresApproval,
				Source:               "plugin",
				SourceID:             pt.PluginID,
				DisplayName:          pt.PluginDisplayName,
				TimelineDefaultTitle: pt.TimelineDefaultTitle,
				TimelineIcon:         pt.TimelineIcon,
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
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildWorkspaceMountProjection(ToolNameListRegisteredRepos, req.ArgumentsJSON, out),
		}, nil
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
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildWorkspaceMountProjection(ToolNameRequestProjectMount, req.ArgumentsJSON, out),
		}, nil
	}

	if toolName == MCPToolRequestSessionArchive {
		out, err := a.pool.ExecuteSessionArchiveTool(ctx, sessionID, "", req.ArgumentsJSON)
		if err != nil {
			msg := out
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			return contracts.MCPToolCallResult{Content: msg, IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSessionArchiveProjection(req.ArgumentsJSON, out),
		}, nil
	}

	switch toolName {
	case ToolNameListAvailableProviders:
		out, err := a.pool.ExecuteListAvailableProvidersTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "list_providers", req.ArgumentsJSON, out),
		}, nil
	case ToolNameSpawnSubSession:
		out, err := a.pool.ExecuteSpawnSubSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			msg := out
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			return contracts.MCPToolCallResult{Content: msg, IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "spawn", req.ArgumentsJSON, out),
		}, nil
	case ToolNameCreateNewSession:
		out, err := a.pool.ExecuteCreateNewSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			msg := out
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			return contracts.MCPToolCallResult{Content: msg, IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "create_session", req.ArgumentsJSON, out),
		}, nil
	case ToolNameListSubSessions:
		out, err := a.pool.ExecuteListSubSessionsTool(ctx, sessionID)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "list", req.ArgumentsJSON, out),
		}, nil
	case ToolNameReadSubSession:
		out, err := a.pool.ExecuteReadSubSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "read", req.ArgumentsJSON, out),
		}, nil
	case ToolNameWaitSubSessions:
		out, err := a.pool.ExecuteWaitSubSessionsTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "wait", req.ArgumentsJSON, out),
		}, nil
	case ToolNameMessageSubSession:
		out, err := a.pool.ExecuteMessageSubSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "message", req.ArgumentsJSON, out),
		}, nil
	case ToolNameCancelSubSession:
		out, err := a.pool.ExecuteCancelSubSessionTool(ctx, sessionID, req.ArgumentsJSON)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		return contracts.MCPToolCallResult{
			Content:          out,
			NativeProjection: buildSubsessionProjection(toolName, "cancel", req.ArgumentsJSON, out),
		}, nil
	case "verdor_manage_session_tags":
		if a.tagTools != nil {
			return a.tagTools.CallTool(ctx, req)
		}
	case "verdor_propose_project_rename":
		if a.repoRenameTools != nil {
			return a.repoRenameTools.CallTool(ctx, req)
		}
	}

	if strings.HasPrefix(toolName, "plugin__") {
		_, workspaceRoot, _, err := a.pool.ResolveSessionSkillContext(ctx, sessionID)
		if err != nil {
			return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
		}
		execRes, projSpec, userDenied, err := a.pool.executePluginToolWithPolicy(ctx, workspaceRoot, sessionID, toolName, req.ArgumentsJSON)
		if err != nil {
			msg := execRes.Output
			if strings.TrimSpace(msg) == "" {
				msg = err.Error()
			}
			canceled := isPluginToolCanceled(ctx, err)
			return contracts.MCPToolCallResult{
				Content:          msg,
				IsError:          true,
				NativeProjection: buildPluginToolProjection(toolName, projSpec, execRes, true, userDenied, canceled),
			}, err
		}
		return contracts.MCPToolCallResult{
			Content:          execRes.Output,
			NativeProjection: buildPluginToolProjection(toolName, projSpec, execRes, false, false, false),
		}, nil
	}

	err := fmt.Errorf("%w: tool %q not handled by daemon adapter", contracts.ErrNotFound, toolName)
	return contracts.MCPToolCallResult{Content: err.Error(), IsError: true}, err
}

// executePluginToolWithPolicy 是插件 AI 工具的单一权威审批与执行入口（供外部 MCP 网关与内生 Bamboo 共同复用，BUG 0193 · design/0097）：
//   - 先解析工具清单与动态审批评估器（PluginToolApprovalChecker）确定 needsApproval；
//   - 自动提取上游 execution_id 与活跃 SessionActor.ActiveTurnID() 作为 turnID；
//   - 需要审批时：空 sessionID Fail-Closed 拒绝；YOLO 模式记录审计日志后放行；普通模式走 ApprovalBroker 人工审批。
func (p *DaemonCorePool) executePluginToolWithPolicy(
	ctx context.Context,
	workspaceRoot string,
	sessionID string,
	toolName string,
	inputJSON string,
) (contracts.PluginToolExecResult, contracts.PluginToolSpec, bool, error) {
	return p.executePluginToolWithPolicyRich(ctx, contracts.PluginToolExecRequest{
		WorkspaceRoot: workspaceRoot,
		SessionID:     sessionID,
		QualifiedName: toolName,
		InputJSON:     inputJSON,
	})
}

func (p *DaemonCorePool) executePluginToolWithPolicyRich(
	ctx context.Context,
	req contracts.PluginToolExecRequest,
) (contracts.PluginToolExecResult, contracts.PluginToolSpec, bool, error) {
	if p == nil {
		return contracts.PluginToolExecResult{}, contracts.PluginToolSpec{}, false, fmt.Errorf("%w: daemon pool unavailable", contracts.ErrPreconditionFailed)
	}
	pluginRT := p.pluginRuntime()
	if pluginRT == nil {
		return contracts.PluginToolExecResult{}, contracts.PluginToolSpec{}, false, fmt.Errorf("%w: plugin runtime unavailable", contracts.ErrPreconditionFailed)
	}
	toolName := strings.TrimSpace(req.QualifiedName)
	workspaceRoot := req.WorkspaceRoot
	inputJSON := req.InputJSON
	sid := strings.TrimSpace(req.SessionID)

	// MCP Bridge / 外部 Harness 回调链路不携带入站 gRPC x-verdor-locale 元数据；
	// 优先继承目标会话最近一次用户请求的界面语言（其次回落 Broker 配置语言），确保插件工具标题、进度与动作卡正确本地化。
	if explicitClientLocaleFromContext(ctx) == "" && sid != "" {
		p.mu.RLock()
		actor := p.actors[sid]
		p.mu.RUnlock()
		if actor != nil {
			if clientLoc := strings.TrimSpace(actor.lastRecordedClientLocale()); clientLoc != "" {
				ctx = i18n.WithLocale(ctx, clientLoc)
			}
		}
	}

	pluginTools, listErr := pluginRT.ListAITools(ctx, workspaceRoot)
	if listErr != nil {
		return contracts.PluginToolExecResult{}, contracts.PluginToolSpec{}, false, listErr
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
		return contracts.PluginToolExecResult{}, contracts.PluginToolSpec{}, false, fmt.Errorf("%w: plugin tool %q is not authorized or not found", contracts.ErrNotFound, toolName)
	}

	needsApproval := matched.RequiresApproval
	if !needsApproval {
		if checker, ok := pluginRT.(contracts.PluginToolApprovalChecker); ok {
			needsApproval = checker.ToolRequiresApproval(ctx, workspaceRoot, toolName, inputJSON)
		}
	}

	execID := strings.TrimSpace(req.ExecutionID)
	if execID == "" {
		if h := contracts.NativeToolExecutionHandleFromContext(ctx); h != nil {
			execID = strings.TrimSpace(h.ExecutionID())
		}
	}
	turnID := strings.TrimSpace(req.TurnID)
	if turnID == "" {
		if auth, ok := contracts.MCPCallAuthFromContext(ctx); ok && strings.TrimSpace(auth.TurnID) != "" {
			turnID = strings.TrimSpace(auth.TurnID)
		}
	}
	if turnID == "" && sid != "" {
		p.mu.RLock()
		actor := p.actors[sid]
		p.mu.RUnlock()
		if actor != nil {
			turnID = strings.TrimSpace(actor.ActiveTurnID())
		}
	}

	execReq := contracts.PluginToolExecRequest{
		WorkspaceRoot: workspaceRoot,
		SessionID:     sid,
		TurnID:        turnID,
		ExecutionID:   execID,
		QualifiedName: toolName,
		InputJSON:     inputJSON,
	}

	if ctx != nil && ctx.Err() != nil {
		projSpec := *matched
		projSpec.RequiresApproval = needsApproval
		return contracts.PluginToolExecResult{}, projSpec, false, mapDomainError(ctx.Err())
	}

	var (
		res        contracts.PluginToolExecResult
		userDenied bool
		err        error
	)
	if needsApproval {
		if sid == "" {
			return contracts.PluginToolExecResult{}, *matched, false, fmt.Errorf("%w: authenticated session_id is required for approval-gated plugin tool %q", contracts.ErrInvalidArgument, toolName)
		}
		if !p.isSessionYOLOPermissionMode(ctx, sid) {
			effectiveSpec := *matched
			effectiveSpec.RequiresApproval = true
			res, userDenied, err = p.executePluginToolWithApproval(ctx, sid, turnID, execID, workspaceRoot, effectiveSpec, inputJSON)
		} else {
			slog.Info("plugin tool auto-approved in YOLO permission mode",
				"session_id", sid,
				"tool_name", toolName,
			)
			res, err = invokePluginToolRuntime(ctx, pluginRT, execReq)
		}
	} else {
		res, err = invokePluginToolRuntime(ctx, pluginRT, execReq)
	}

	projSpec := *matched
	projSpec.RequiresApproval = needsApproval
	return res, projSpec, userDenied, err
}

func invokePluginToolRuntime(
	ctx context.Context,
	pluginRT contracts.PluginToolRuntime,
	req contracts.PluginToolExecRequest,
) (contracts.PluginToolExecResult, error) {
	if richRT, ok := pluginRT.(contracts.PluginToolRichRuntime); ok {
		return richRT.ExecuteAIToolRich(ctx, req)
	}
	out, err := pluginRT.ExecuteAITool(ctx, req.WorkspaceRoot, req.SessionID, req.QualifiedName, req.InputJSON)
	return contracts.PluginToolExecResult{Output: out}, err
}

// AuthorizeExternalMCPTool 为经 MCP Bridge 触发的托管外部 MCP 工具调用执行权限判定与审批闭环。
//
// 安全边界（BUG 0117 分级策略）：
//   - 当审批仲裁器缺失或会话 ID 为空时采取 Fail-Closed 策略直接拒绝执行；
//   - 当目标会话已处于全自动（YOLO / bypass）权限模式时，外部托管 MCP 工具属于用户已主动挂载的常规工具，
//     记录结构化审计日志后直接放行（敏感越权操作如 `request_project_mount`、越界 `spawn_subsession` 等不走此分支，仍强制人工审批）；
//   - 非 YOLO 模式下复用 [ApprovalBroker] 与 [ApprovalPendingNotice] 挂起人工审批并阻塞等待裁决；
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

	if p.isSessionYOLOPermissionMode(ctx, sessionID) {
		slog.Info("external mcp tool auto-approved in YOLO permission mode",
			"session_id", sessionID,
			"tool_name", toolName,
		)
		return true, "", nil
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
	execHandle := attachNativeExecutionToApproval(ctx, rec)

	pending := &pendingExternalMCPApproval{
		approvalID: approvalID,
		sessionID:  sessionID,
		toolName:   toolName,
		resultCh:   make(chan externalMCPApprovalResult, 1),
	}

	p.externalApprovals.RegisterWithYOLOPolicy(
		approvalID,
		sessionID,
		true,
		func(_ context.Context, decision contracts.ApprovalDecision) error {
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
				return nil
			}
			pending.resultCh <- externalMCPApprovalResult{allowed: true}
			return nil
		},
		func(err error) {
			reason := "session deleted"
			if err != nil {
				reason = err.Error()
			}
			select {
			case pending.resultCh <- externalMCPApprovalResult{
				allowed: false,
				reason:  reason,
				err:     err,
			}:
			default:
			}
		},
	)

	regErr := p.registerAndPublishExternalApproval(ctx, actor, rec, &corev1.ApprovalPendingNotice{
		SessionId:  sessionID,
		ApprovalId: approvalID,
		ToolCallId: toolCallID,
		ToolName:   toolName,
		Summary:    summary,
	})
	if regErr != nil {
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		p.externalApprovals.Remove(approvalID)
		return false, fmt.Sprintf("register approval failed: %v", regErr), mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		notifyNativeExecutionApprovalOutcome(execHandle, res.allowed)
		return res.allowed, res.reason, res.err
	case <-ctx.Done():
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(sessionID, approvalID, "external mcp tool request canceled")
		}
		return false, "external mcp tool request canceled", mapDomainError(ctx.Err())
	}
}

// AuthorizeBrowserTool 为高风险 Browser Use 操作（未授权外域导航、L2 脚本求值、L3 高级调试）执行审批闭环。
//
// 依据 design/0090：
//   - 自动化起源的无人值守会话一律拒绝；
//   - 当会话已处于完全权限（YOLO / bypass）模式时，记录结构化审计日志后直接自动放行；
//   - 非 YOLO 模式下挂起人工审批，且标记 autoApproveOnYOLO=true，支持用户在等待审批中途切换至 YOLO 模式时即时自动放行。
func (p *DaemonCorePool) AuthorizeBrowserTool(
	ctx context.Context,
	sessionID, toolName, summary, argsJSON string,
) (bool, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || p.approvals == nil || p.externalApprovals == nil {
		return false, "browser approval broker unavailable (fail-closed)", nil
	}
	sessionID = strings.TrimSpace(sessionID)
	toolName = strings.TrimSpace(toolName)
	if sessionID == "" || toolName == "" {
		return false, "session_id and tool_name are required", nil
	}
	if p.IsAutomationOriginatedSession(ctx, sessionID) {
		return false, "browser tools are disabled in automation sessions", nil
	}
	if p.isSessionYOLOPermissionMode(ctx, sessionID) {
		slog.Info("browser tool auto-approved in YOLO permission mode",
			"session_id", sessionID,
			"tool_name", toolName,
		)
		return true, "", nil
	}
	if strings.TrimSpace(summary) == "" {
		summary = i18n.T(i18n.LocaleFromContext(ctx), "approval.browser_action", map[string]string{"tool": toolName})
	}

	toolCallID := "tc_browser_" + uuid.NewString()
	approvalID := "apr_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()

	rec := &contracts.ApprovalRecord{
		ApprovalID:      approvalID,
		SessionID:       sessionID,
		ToolCallID:      toolCallID,
		ToolName:        toolName,
		InputJSON:       argsJSON,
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
	execHandle := attachNativeExecutionToApproval(ctx, rec)

	pending := &pendingExternalMCPApproval{
		approvalID: approvalID,
		sessionID:  sessionID,
		toolName:   toolName,
		resultCh:   make(chan externalMCPApprovalResult, 1),
	}

	// autoApproveInYOLO = true：等待审批期间若用户将会话切换至完全权限（YOLO）模式，立即自动放行。
	p.externalApprovals.RegisterWithYOLOPolicy(
		approvalID,
		sessionID,
		true,
		func(_ context.Context, decision contracts.ApprovalDecision) error {
			if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
				decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
				msg := fmt.Sprintf("browser tool %s denied by user", pending.toolName)
				if strings.TrimSpace(decision.Reason) != "" {
					msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(decision.Reason))
				}
				pending.resultCh <- externalMCPApprovalResult{allowed: false, reason: msg}
				return nil
			}
			pending.resultCh <- externalMCPApprovalResult{allowed: true}
			return nil
		},
		func(err error) {
			reason := "session closed"
			if err != nil {
				reason = err.Error()
			}
			select {
			case pending.resultCh <- externalMCPApprovalResult{allowed: false, reason: reason, err: err}:
			default:
			}
		},
	)

	if regErr := p.registerAndPublishExternalApproval(ctx, actor, rec, &corev1.ApprovalPendingNotice{
		SessionId:  sessionID,
		ApprovalId: approvalID,
		ToolCallId: toolCallID,
		ToolName:   toolName,
		Summary:    summary,
	}); regErr != nil {
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		p.externalApprovals.Remove(approvalID)
		return false, fmt.Sprintf("register browser approval failed: %v", regErr), mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		notifyNativeExecutionApprovalOutcome(execHandle, res.allowed)
		return res.allowed, res.reason, res.err
	case <-ctx.Done():
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(sessionID, approvalID, "browser tool request canceled")
		}
		return false, "browser tool request canceled", mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有插件与外部 MCP 审批闭环与工具名归一化辅助
// ==============================

type pendingPluginToolApproval struct {
	approvalID string
	sessionID  string
	spec       contracts.PluginToolSpec
	execHandle contracts.NativeToolExecutionHandle
	resultCh   chan pluginToolApprovalResult
}

type pluginToolApprovalResult struct {
	approved bool
	result   contracts.PluginToolExecResult
	denied   bool
	err      error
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

// IsSessionYOLOPermissionMode 线程安全地判定目标会话当前是否处于全自动（YOLO / bypass）权限模式。
func (p *DaemonCorePool) IsSessionYOLOPermissionMode(ctx context.Context, sessionID string) bool {
	return p.isSessionYOLOPermissionMode(ctx, sessionID)
}

// isSessionYOLOPermissionMode 线程安全地判定目标会话当前是否处于全自动（YOLO / bypass）权限模式。
//
// 优先无阻塞读取活跃 [SessionActor] 的权限模式镜像；若 Actor 尚未常驻内存，则回退读取持久化会话记录中的 ConfigOptions。
// 任意查无会话、存储不可用或模式未显式标记为 YOLO 的场景均 Fail-Closed 返回 false。
func (p *DaemonCorePool) isSessionYOLOPermissionMode(ctx context.Context, sessionID string) bool {
	if p == nil {
		return false
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false
	}

	p.mu.RLock()
	actor := p.actors[sid]
	p.mu.RUnlock()
	if actor != nil {
		return contracts.IsYOLOPermissionMode(actor.PermissionMode())
	}

	if p.store == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rec, err := p.store.GetSession(ctx, sid)
	if err != nil || rec == nil {
		return false
	}
	return contracts.IsYOLOPermissionMode(contracts.ExtractPermissionModeFromConfigOptions(rec.ConfigOptions))
}

// resolveExternalToolApproval 统一分发内置 `request_project_mount`、`spawn_subsession` 越界挂载、需审批插件工具与托管外部 MCP 工具裁决。
func (p *DaemonCorePool) resolveExternalToolApproval(
	ctx context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
) (bool, error) {
	return p.externalApprovals.Resolve(ctx, approvalID, decision)
}

func (p *DaemonCorePool) executePluginToolWithApproval(
	ctx context.Context,
	sessionID string,
	turnID string,
	executionID string,
	workspaceRoot string,
	spec contracts.PluginToolSpec,
	inputJSON string,
) (contracts.PluginToolExecResult, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return contracts.PluginToolExecResult{}, false, mapDomainError(err)
	}
	if p.approvals == nil {
		return contracts.PluginToolExecResult{}, false, status.Error(codes.FailedPrecondition, "approval broker unavailable")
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
		TurnID:          turnID,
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
	if actor != nil && strings.TrimSpace(rec.TurnID) == "" {
		rec.TurnID = actor.ActiveTurnID()
	}
	execHandle := attachNativeExecutionToApproval(ctx, rec)
	if strings.TrimSpace(executionID) == "" && execHandle != nil {
		executionID = strings.TrimSpace(execHandle.ExecutionID())
	}

	pending := &pendingPluginToolApproval{
		approvalID: approvalID,
		sessionID:  sessionID,
		spec:       spec,
		execHandle: execHandle,
		resultCh:   make(chan pluginToolApprovalResult, 1),
	}

	p.externalApprovals.RegisterWithYOLOPolicy(
		approvalID,
		sessionID,
		true,
		func(resolveCtx context.Context, decision contracts.ApprovalDecision) error {
			return p.resolvePluginToolApprovalEntry(resolveCtx, pending, decision)
		},
		func(err error) {
			select {
			case pending.resultCh <- pluginToolApprovalResult{err: err}:
			default:
			}
		},
	)

	regErr := p.registerAndPublishExternalApproval(ctx, actor, rec, &corev1.ApprovalPendingNotice{
		SessionId:  sessionID,
		ApprovalId: approvalID,
		ToolCallId: toolCallID,
		ToolName:   qualifiedName,
		Summary:    summary,
	})
	if regErr != nil {
		if !isPluginToolCanceled(ctx, regErr) {
			notifyNativeExecutionApprovalOutcome(execHandle, false)
		}
		p.externalApprovals.Remove(approvalID)
		return contracts.PluginToolExecResult{}, false, mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		if !res.approved {
			return res.result, res.denied, res.err
		}
		if err := ctx.Err(); err != nil {
			return contracts.PluginToolExecResult{}, false, mapDomainError(err)
		}
		// 用户批准后在原调用协程内先切入 RUNNING，再使用原调用方 ctx（保留取消链与 i18n Locale）
		// 执行插件工具，绝不占用 SessionActor 单线程审批 worker（design/0097）。
		notifyNativeExecutionApprovalOutcome(execHandle, true)
		pluginRT := p.pluginRuntime()
		if pluginRT == nil {
			return contracts.PluginToolExecResult{}, false, status.Error(codes.FailedPrecondition, "plugin runtime unavailable")
		}
		execRes, execErr := invokePluginToolRuntime(ctx, pluginRT, contracts.PluginToolExecRequest{
			WorkspaceRoot: workspaceRoot,
			SessionID:     sessionID,
			TurnID:        strings.TrimSpace(rec.TurnID),
			ExecutionID:   strings.TrimSpace(executionID),
			QualifiedName: qualifiedName,
			InputJSON:     inputJSON,
		})
		return execRes, false, execErr
	case <-ctx.Done():
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(sessionID, approvalID, "plugin tool request canceled")
		}
		return contracts.PluginToolExecResult{}, false, mapDomainError(ctx.Err())
	}
}

func (p *DaemonCorePool) resolvePluginToolApprovalEntry(
	_ context.Context,
	pending *pendingPluginToolApproval,
	decision contracts.ApprovalDecision,
) error {
	qualifiedName := normalizePluginToolQualifiedName(pending.spec)
	if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
		decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
		notifyNativeExecutionApprovalOutcome(pending.execHandle, false)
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
			result: contracts.PluginToolExecResult{Output: string(outBytes)},
			denied: true,
			err:    status.Error(codes.PermissionDenied, msg),
		}
		return nil
	}

	pending.resultCh <- pluginToolApprovalResult{approved: true}
	return nil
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
		toolName := ""
		turnID := ""
		if resolvedRec != nil {
			toolCallID = resolvedRec.ToolCallID
			toolName = resolvedRec.ToolName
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
					ToolName:           toolName,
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

func parseJSONObjectMap(raw string) map[string]any {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return nil
	}
	var m map[string]any
	if json.Unmarshal([]byte(trimmed), &m) != nil {
		return nil
	}
	return m
}

func readMapStr(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func buildWorkspaceMountProjection(canonicalName, argsJSON, outputJSON string) *corev1.ToolInvocationMeta {
	args := parseJSONObjectMap(argsJSON)
	out := parseJSONObjectMap(outputJSON)
	action := readMapStr(args, "action")
	if canonicalName == ToolNameListRegisteredRepos {
		action = "list_repos"
	} else if action == "" {
		action = "request_mount"
	}
	var names []string
	var total uint32
	if repos, ok := out["repos"].([]any); ok {
		total = uint32(len(repos))
		for _, r := range repos {
			if rm, ok := r.(map[string]any); ok {
				if dn := readMapStr(rm, "display_name", "name"); dn != "" {
					names = append(names, dn)
				}
			}
			if len(names) >= 16 {
				break
			}
		}
	}
	if len(names) == 0 {
		if items, ok := args["items"].([]any); ok {
			total = uint32(len(items))
			for _, it := range items {
				if im, ok := it.(map[string]any); ok {
					if dn := readMapStr(im, "display_name", "mount_alias", "repo_id"); dn != "" {
						names = append(names, dn)
					}
				}
				if len(names) >= 16 {
					break
				}
			}
		}
	}
	if len(names) == 0 {
		if dn := readMapStr(out, "display_name", "mount_alias", "remote_url"); dn != "" {
			names = append(names, dn)
		} else if dn := readMapStr(args, "display_name", "mount_alias", "remote_url"); dn != "" {
			names = append(names, dn)
		}
	}
	if total == 0 && len(names) > 0 {
		total = uint32(len(names))
	}
	branchSummary := readMapStr(args, "create_branch", "createBranch", "clone_ref", "cloneRef")
	if branchSummary == "" {
		branchSummary = readMapStr(out, "active_branch", "active_worktree_branch")
	}
	return nativetool.SanitizeAndBoundMeta(&corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: canonicalName,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT,
		NativeAction:  action,
		Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail: &corev1.ToolInvocationMeta_WorkspaceMount{
			WorkspaceMount: &corev1.WorkspaceMountToolDetail{
				Action:           action,
				WorkspaceName:    readMapStr(out, "workspace_name", "workspaceName"),
				RepoDisplayNames: names,
				TotalItemCount:   total,
				BranchSummary:    branchSummary,
			},
		},
	})
}

func buildSessionArchiveProjection(argsJSON, outputJSON string) *corev1.ToolInvocationMeta {
	args := parseJSONObjectMap(argsJSON)
	out := parseJSONObjectMap(outputJSON)
	worktreeAction := readMapStr(out, "worktree_action", "worktreeAction")
	if worktreeAction == "" {
		worktreeAction = readMapStr(args, "worktree_action", "worktreeAction")
	}
	return nativetool.SanitizeAndBoundMeta(&corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: MCPToolRequestSessionArchive,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META,
		NativeAction:  "request_archive",
		Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail: &corev1.ToolInvocationMeta_SessionMeta{
			SessionMeta: &corev1.SessionMetaToolDetail{
				Action:         "request_archive",
				WorktreeAction: worktreeAction,
			},
		},
	})
}

func buildSubsessionProjection(canonicalName, action, argsJSON, outputJSON string) *corev1.ToolInvocationMeta {
	args := parseJSONObjectMap(argsJSON)
	out := parseJSONObjectMap(outputJSON)
	targetID := readMapStr(out, "session_id", "subsession_id", "sub_session_id")
	if targetID == "" {
		targetID = readMapStr(args, "session_id", "subsession_id", "sub_session_id")
	}
	title := readMapStr(out, "title")
	if title == "" {
		title = readMapStr(args, "title", "role", "spawn_purpose")
	}
	providerID := readMapStr(out, "provider_id")
	if providerID == "" {
		providerID = readMapStr(args, "provider_id", "provider")
	}
	modelID := readMapStr(out, "model_id")
	if modelID == "" {
		modelID = readMapStr(args, "model_id", "model")
	}
	iso, _ := args["isolated_worktree"].(bool)
	var itemCount uint32
	for _, k := range []string{"subsessions", "sessions", "providers", "results"} {
		if arr, ok := out[k].([]any); ok {
			itemCount = uint32(len(arr))
			break
		}
	}
	return nativetool.SanitizeAndBoundMeta(&corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
		CanonicalName: canonicalName,
		ServerId:      "verdor",
		NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SUBSESSION,
		NativeAction:  action,
		Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
		Detail: &corev1.ToolInvocationMeta_Subsession{
			Subsession: &corev1.SubsessionToolDetail{
				Action:           action,
				TargetSessionId:  targetID,
				Title:            title,
				ProviderId:       providerID,
				ModelId:          modelID,
				IsolatedWorktree: iso,
				SubsessionState:  readMapStr(out, "state", "subsession_state"),
				HandoverToUser:   action == "create_session",
				ItemCount:        itemCount,
			},
		},
	})
}

func isPluginToolCanceled(ctx context.Context, err error) bool {
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	if err == nil {
		return false
	}
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		status.Code(err) == codes.Canceled ||
		status.Code(err) == codes.DeadlineExceeded
}

func buildPluginToolProjection(
	qualifiedName string,
	spec contracts.PluginToolSpec,
	execRes contracts.PluginToolExecResult,
	failed bool,
	denied bool,
	canceled bool,
) *corev1.ToolInvocationMeta {
	var detail *corev1.PluginToolDetail
	if execRes.TimelineCard != nil {
		if cloned, ok := proto.Clone(execRes.TimelineCard).(*corev1.PluginToolDetail); ok && cloned != nil {
			detail = cloned
		}
	}
	if detail == nil {
		detail = &corev1.PluginToolDetail{}
	}

	pid := strings.TrimSpace(spec.PluginID)
	if pid == "" {
		pid = strings.TrimSpace(detail.PluginId)
	}
	tname := strings.TrimSpace(spec.ToolName)
	if tname == "" {
		tname = strings.TrimSpace(detail.ToolName)
	}
	if pid == "" || tname == "" {
		u := nativetool.Unwrap(qualifiedName, "")
		if pid == "" {
			pid = u.PluginID
		}
		if tname == "" {
			tname = u.PluginToolName
		}
	}
	displayName := strings.TrimSpace(detail.PluginDisplayName)
	if displayName == "" {
		displayName = strings.TrimSpace(spec.PluginDisplayName)
	}
	if displayName == "" {
		displayName = pid
	}

	detail.PluginId = pid
	detail.PluginDisplayName = displayName
	detail.ToolName = tname
	detail.RequiresApproval = spec.RequiresApproval || detail.RequiresApproval
	if strings.TrimSpace(detail.Title) == "" && strings.TrimSpace(spec.TimelineDefaultTitle) != "" {
		detail.Title = strings.TrimSpace(spec.TimelineDefaultTitle)
	}
	if strings.TrimSpace(detail.Icon) == "" && strings.TrimSpace(spec.TimelineIcon) != "" {
		detail.Icon = strings.TrimSpace(spec.TimelineIcon)
	}
	detail.HasLiveProgress = detail.HasLiveProgress || execRes.HasLiveProgress

	phase := corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED
	switch {
	case denied:
		phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED
	case canceled:
		phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED
	case failed:
		// 无论插件是否返回 timeline_card，执行失败或 ok=false 时宿主均强制锁定 FAILED 与 destructive 色阶，杜绝失败伪装成功（design/0097）。
		phase = corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED
		detail.Tone = "destructive"
	}

	return nativetool.SanitizeAndBoundMeta(&corev1.ToolInvocationMeta{
		Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN,
		CanonicalName: qualifiedName,
		ServerId:      pid,
		NativeAction:  tname,
		Phase:         phase,
		Detail: &corev1.ToolInvocationMeta_Plugin{
			Plugin: detail,
		},
	})
}
