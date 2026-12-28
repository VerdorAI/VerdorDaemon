package mcpbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口一致性断言。
var (
	_ contracts.MCPToolProvider       = (*RepoRenameToolProvider)(nil)
	_ contracts.MCPToolExecutor       = (*RepoRenameToolProvider)(nil)
	_ contracts.MCPToolRouter         = (*RepoRenameToolProvider)(nil)
	_ contracts.BuiltinToolEnumerator = (*RepoRenameToolProvider)(nil)
)

// ==============================
// 导出跨引擎项目改名提案 MCP 工具常量、回调与提供者（design/0067 §3.6）
// ==============================

// ToolNameProposeProjectRename 是 `verdor-core` 内建跨引擎项目改名提案工具名称。
const ToolNameProposeProjectRename = "verdor_propose_project_rename"

// RepoRenameAvailabilityFunc 按已鉴权的 sessionID 判定当前会话是否允许发现并调用 `verdor_propose_project_rename`，
// 须同时满足 `project_rename` 开启、顶层主会话且存在活跃挂载项目。
type RepoRenameAvailabilityFunc func(ctx context.Context, sessionID string) bool

// RepoRenameProposeFunc 在已鉴权的 sessionID 作用域内提交一次待人工确认的项目改名提案，
// 仅签发一次性确认卡，绝不直接修改已登记仓库展示名或磁盘路径。
type RepoRenameProposeFunc func(ctx context.Context, sessionID, repoID, suggestedName string) error

// RepoRenameToolProvider 将宿主的项目改名提案处理器适配为 `verdor-core` 内建 MCP 工具 `verdor_propose_project_rename`，
// 使 Bamboo 与所有外部智能体共用同一提案确认链路（design/0067 §3.6）。
//
// 安全边界：
//   - 严格以网关鉴权传入的 `req.SessionID` 作为目标会话，绝不信任模型入参自报；
//   - `ListTools` 与 `ResolveTool` 均动态复核 `isAvailable`，对关闭开关、子会话或无活跃挂载会话完全隐藏且拒绝调用；
//   - `CallTool` 仅触发一次性人工确认卡，所有改名均须用户亲自确认后经 `ApplyRepoName` 生效。
type RepoRenameToolProvider struct {
	isAvailable RepoRenameAvailabilityFunc
	propose     RepoRenameProposeFunc
}

// NewRepoRenameToolProvider 构造跨引擎项目改名提案 MCP 工具提供者与执行器。
// 当 isAvailable 或 propose 为 nil 时返回包裹 [contracts.ErrInvalidArgument] 的错误。
func NewRepoRenameToolProvider(
	isAvailable RepoRenameAvailabilityFunc,
	propose RepoRenameProposeFunc,
) (*RepoRenameToolProvider, error) {
	if isAvailable == nil {
		return nil, fmt.Errorf("%w: availability check callback cannot be nil", contracts.ErrInvalidArgument)
	}
	if propose == nil {
		return nil, fmt.Errorf("%w: propose callback cannot be nil", contracts.ErrInvalidArgument)
	}
	return &RepoRenameToolProvider{
		isAvailable: isAvailable,
		propose:     propose,
	}, nil
}

// ProposeProjectRenameToolDef 返回 `verdor_propose_project_rename` 的统一 MCP 工具定义。
func ProposeProjectRenameToolDef() contracts.MCPToolDefinition {
	return contracts.MCPToolDefinition{
		Name:             ToolNameProposeProjectRename,
		Description:      "当用户明确希望重命名当前会话挂载的项目时，向用户界面提交项目改名确认卡（仅提出建议，等待用户确认后生效，不会直接修改项目名或磁盘目录）。",
		InputSchemaJSON:  proposeProjectRenameInputSchema,
		RequiresApproval: false,
		Source:           "builtin",
	}
}

// AllBuiltinToolDefinitions 返回第一方项目改名提案工具静态全集（无视会话开关与挂载状态）。
func (p *RepoRenameToolProvider) AllBuiltinToolDefinitions() []contracts.MCPToolDefinition {
	return []contracts.MCPToolDefinition{ProposeProjectRenameToolDef()}
}

// ListTools 仅当已鉴权 sessionID 具备可用条件（`project_rename` 开启、顶层主会话且有活跃挂载）时，
// 返回 `verdor_propose_project_rename` 工具定义；否则返回空切片。
func (p *RepoRenameToolProvider) ListTools(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" || p == nil || p.isAvailable == nil || !p.isAvailable(ctx, sid) {
		return nil, nil
	}
	return []contracts.MCPToolDefinition{ProposeProjectRenameToolDef()}, nil
}

// ResolveTool 支持 [Router] 按工具名 O(1) 精确命中 `verdor_propose_project_rename`，
// 并在返回前复核会话可用性，防止绕过 `ListTools` 直接调用。
func (p *RepoRenameToolProvider) ResolveTool(ctx context.Context, sessionID, toolName string) (contracts.MCPToolDefinition, bool, error) {
	if err := ctx.Err(); err != nil {
		return contracts.MCPToolDefinition{}, false, err
	}
	if toolName != ToolNameProposeProjectRename {
		return contracts.MCPToolDefinition{}, false, nil
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" || p == nil || p.isAvailable == nil || !p.isAvailable(ctx, sid) {
		return contracts.MCPToolDefinition{}, false, nil
	}
	return ProposeProjectRenameToolDef(), true, nil
}

// CallTool 在网关已鉴权的 `req.SessionID` 作用域内执行 `verdor_propose_project_rename`，
// 提交待用户人工确认的项目改名提案卡。
func (p *RepoRenameToolProvider) CallTool(ctx context.Context, req contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	if req.ToolName != ToolNameProposeProjectRename {
		return contracts.MCPToolCallResult{}, fmt.Errorf("%w: unsupported repo rename tool %q", contracts.ErrNotFound, req.ToolName)
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if sessionID == "" {
		return contracts.MCPToolCallResult{
			Content: "authenticated session_id is required",
			IsError: true,
		}, nil
	}
	if p == nil || p.propose == nil || p.isAvailable == nil || !p.isAvailable(ctx, sessionID) {
		return contracts.MCPToolCallResult{
			Content: "当前会话未开启『建议项目名称』或不具备活跃挂载项目，无法提交项目改名确认卡。",
			IsError: true,
		}, nil
	}

	var args proposeProjectRenameArgs
	trimmed := strings.TrimSpace(req.ArgumentsJSON)
	if trimmed == "" {
		return contracts.MCPToolCallResult{
			Content: "缺少必要参数 repo_id，请指定当前挂载的项目库 ID。",
			IsError: true,
		}, nil
	}
	if err := json.Unmarshal([]byte(trimmed), &args); err != nil {
		return contracts.MCPToolCallResult{
			Content: fmt.Sprintf("参数 JSON 格式无效：%v", err),
			IsError: true,
		}, nil
	}
	repoID := strings.TrimSpace(args.RepoID)
	if repoID == "" {
		return contracts.MCPToolCallResult{
			Content: "缺少必要参数 repo_id，请指定当前挂载的项目库 ID。",
			IsError: true,
		}, nil
	}

	suggestedName := strings.TrimSpace(args.SuggestedName)
	if err := p.propose(ctx, sessionID, repoID, suggestedName); err != nil {
		return contracts.MCPToolCallResult{
			Content: formatRepoRenameToolError(err),
			IsError: true,
		}, nil
	}

	return contracts.MCPToolCallResult{
		Content: "已向用户界面提交项目改名确认卡，等待用户确认后生效（未直接修改）。",
		NativeProjection: &corev1.ToolInvocationMeta{
			Origin:        corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE,
			CanonicalName: ToolNameProposeProjectRename,
			ServerId:      "verdor",
			NativeDomain:  corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_SESSION_META,
			NativeAction:  "propose_rename",
			Phase:         corev1.NativeToolPhase_NATIVE_TOOL_PHASE_SUCCEEDED,
			Detail: &corev1.ToolInvocationMeta_SessionMeta{
				SessionMeta: &corev1.SessionMetaToolDetail{
					Action:       "propose_rename",
					ProposedName: suggestedName,
				},
			},
		},
	}, nil
}

// ==============================
// 私有入参模型与错误格式化辅助
// ==============================

const proposeProjectRenameInputSchema = `{"type":"object","properties":{"repo_id":{"type":"string","minLength":1,"description":"Target registered repository ID currently mounted in this session's project."},"suggested_name":{"type":"string","maxLength":48,"description":"Optional suggested display name for the project; omit or leave empty to suggest one from repository metadata."}},"required":["repo_id"],"additionalProperties":false}`

type proposeProjectRenameArgs struct {
	RepoID        string `json:"repo_id"`
	SuggestedName string `json:"suggested_name,omitempty"`
}

func formatRepoRenameToolError(err error) string {
	switch {
	case errors.Is(err, contracts.ErrCapabilityDisabled):
		return "未提交改名确认卡：请先在设置中开启『建议项目名称』并选择高阶能力模型。"
	case errors.Is(err, contracts.ErrInvalidArgument):
		return "未提交改名确认卡：建议的项目名称为空、超过 48 字或包含非法字符。"
	case errors.Is(err, contracts.ErrPreconditionFailed):
		return "未提交改名确认卡：仅顶层主会话可对当前活跃挂载项目提出改名建议。"
	default:
		return fmt.Sprintf("未提交改名确认卡：%v", err)
	}
}
