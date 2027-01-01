package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出内置受控挂载工具常量与契约
// ==============================

// ToolNameRequestProjectMount 是面向 AI 暴露的内置受控项目挂载工具名称。
// 该工具强制要求经由 [ApprovalBroker] 进行人工审批，绝不允许静默自动放行。
const ToolNameRequestProjectMount = "request_project_mount"

// ToolNameListRegisteredRepos 是面向 AI 暴露的只读项目库发现工具名称。
// 仅返回已登记仓库的轻量元数据（repo_id、display_name、description、tags 及当前项目挂载标记），
// 严禁泄露宿主机物理路径或任何未挂载仓库文件内容。
const ToolNameListRegisteredRepos = "verdor_list_registered_repos"

// ListRegisteredReposToolRequest 描述 AI 调用 verdor_list_registered_repos 时的可选过滤入参。
type ListRegisteredReposToolRequest struct {
	Query string `json:"query,omitempty"` // 可选关键字过滤（按名称、描述或标签筛选）
}

// ProjectMountBatchItem 描述批量挂载请求中的单条仓库与可选工作树配置。
type ProjectMountBatchItem struct {
	RepoID             string `json:"repo_id"`                        // 必命中已登记项目库 registered_repos（或唯一 display_name）
	MountAlias         string `json:"mount_alias,omitempty"`          // 可选挂载别名（<= 32 字符）
	TargetWorktreePath string `json:"target_worktree_path,omitempty"` // 可选直接挂载已有 Worktree 的路径
	CreateBranch       string `json:"create_branch,omitempty"`        // 可选：新建隔离 Git Worktree 并直接作为并行挂载加入
	BaseRef            string `json:"base_ref,omitempty"`             // 可选：新建 Worktree 的基线引用

	// 以下非白名单路径字段仅用于安全拦截：严禁借子项绕过 registered_repos 白名单。
	ForbiddenPath          string `json:"path,omitempty"`             // 禁用字段：禁止绕过项目库白名单直接传原始路径
	ForbiddenOriginPath    string `json:"origin_root_path,omitempty"` // 禁用字段：禁止绕过项目库白名单直接传原始仓库根路径
	ForbiddenWorkspaceRoot string `json:"workspace_root,omitempty"`   // 禁用字段：禁止绕过项目库白名单直接传工作区根路径
	ForbiddenDirectory     string `json:"directory,omitempty"`        // 禁用字段：禁止绕过项目库白名单直接传裸目录路径
}

// ProjectMountToolRequest 描述 AI 调用 request_project_mount 时提交的结构化 JSON 入参。
type ProjectMountToolRequest struct {
	Action             string                  `json:"action"`                         // "attach" | "attach_temp_clone" | "batch_attach" | "attach_workspace" | "detach" | "batch_detach" | "detach_workspace" | "switch_worktree"
	RepoID             string                  `json:"repo_id,omitempty"`              // attach（或单挂载 detach）目标仓库 ID
	MountID            string                  `json:"mount_id,omitempty"`             // detach / switch_worktree 目标挂载 ID
	MountAlias         string                  `json:"mount_alias,omitempty"`          // 可选挂载别名（<= 32 字符）
	TargetWorktreePath string                  `json:"target_worktree_path,omitempty"` // attach / switch_worktree 已有 Worktree 路径
	CreateBranch       string                  `json:"create_branch,omitempty"`        // attach / batch_attach / attach_workspace / switch_worktree 新建 Worktree 分支名
	BaseRef            string                  `json:"base_ref,omitempty"`             // 新建 Worktree 的基线引用
	ResetToOrigin      bool                    `json:"reset_to_origin,omitempty"`      // switch_worktree 是否回切至主仓 origin_root_path
	RemoteURL          string                  `json:"remote_url,omitempty"`           // attach_temp_clone 远端 Git URL（仅限 https/http/ssh/scp，严禁 file:// 或明文凭据）
	CloneRef           string                  `json:"clone_ref,omitempty"`            // attach_temp_clone 可选分支 / Tag / Commit SHA
	Depth              uint32                  `json:"depth,omitempty"`                // attach_temp_clone 浅克隆深度（0 使用默认 1；full_clone=true 时忽略）
	FullClone          bool                    `json:"full_clone,omitempty"`           // attach_temp_clone 为 true 时执行完整克隆
	Items              []ProjectMountBatchItem `json:"items,omitempty"`                // batch_attach 详细条目列表（支持同仓主目录与多个并行工作树共存）
	RepoIDs            []string                `json:"repo_ids,omitempty"`             // batch_attach / batch_detach 仓库 ID 简写列表
	MountIDs           []string                `json:"mount_ids,omitempty"`            // batch_detach 精确挂载 ID 列表
	WorkspaceID        string                  `json:"workspace_id,omitempty"`         // attach_workspace / detach_workspace 虚拟工作区预设 ID
	WorkspaceName      string                  `json:"workspace_name,omitempty"`       // attach_workspace / detach_workspace 虚拟工作区名称（唯一消歧）
	ClearAll           bool                    `json:"clear_all,omitempty"`            // detach_workspace 为 true 时清空当前虚拟项目全部挂载
	Reason             string                  `json:"reason"`                         // AI 发起本次拓扑变更的原因说明（面向审批卡展示）

	// 以下非白名单路径字段仅用于安全拦截：严禁 AI 通过原始磁盘路径绕过 registered_repos 白名单。
	ForbiddenPath          string `json:"path,omitempty"`             // 禁用字段：禁止绕过项目库白名单直接传原始路径
	ForbiddenOriginPath    string `json:"origin_root_path,omitempty"` // 禁用字段：禁止绕过项目库白名单直接传原始仓库根路径
	ForbiddenWorkspaceRoot string `json:"workspace_root,omitempty"`   // 禁用字段：禁止绕过项目库白名单直接传工作区根路径
	ForbiddenDirectory     string `json:"directory,omitempty"`        // 禁用字段：禁止绕过项目库白名单直接传裸目录路径
}

// ProjectMountToolResult 封装 request_project_mount 审批裁决后的工具返回结果。
type ProjectMountToolResult struct {
	Approved bool   // 用户是否批准执行
	Output   string // 返回给工具调用方的 JSON 文本结果（批准时含最新挂载与原始物理路径）
	Err      error  // 拒绝或执行失败时的错误对象
}

// BuiltinProjectMountToolSpec 返回内置受控工具 request_project_mount 的工具定义（强制 RequiresApproval=true）。
func BuiltinProjectMountToolSpec() contracts.PluginToolSpec {
	return contracts.PluginToolSpec{
		PluginID:         "verdor_builtin",
		ToolName:         ToolNameRequestProjectMount,
		QualifiedName:    ToolNameRequestProjectMount,
		Description:      "Request user approval to attach/batch_attach repositories (including creating parallel Git worktrees alongside main), attach_temp_clone a remote Git URL as a temporary clone directory (top-level sessions only), attach_workspace by saved virtual workspace preset, detach/batch_detach mounts, detach_workspace (preset members or clear_all), or switch_worktree in the current virtual project. Call verdor_list_registered_repos first to discover repo_id, workspace_id, and current mount_id values.",
		RequiresApproval: true,
		InputSchemaJSON:  requestProjectMountSchemaJSON,
	}
}

// BuiltinListRegisteredReposToolSpec 返回只读项目库发现工具 verdor_list_registered_repos 的工具定义（只读元数据，无需审批）。
func BuiltinListRegisteredReposToolSpec() contracts.PluginToolSpec {
	return contracts.PluginToolSpec{
		PluginID:         "verdor_builtin",
		ToolName:         ToolNameListRegisteredRepos,
		QualifiedName:    ToolNameListRegisteredRepos,
		Description:      "List registered repositories, saved virtual workspace presets, and active mounts (with mount_id/worktree metadata) for the current virtual project without exposing host filesystem paths. Use returned repo_id, workspace_id, and mount_id values with request_project_mount.",
		RequiresApproval: false,
		InputSchemaJSON:  listRegisteredReposSchemaJSON,
	}
}

// ExecuteListRegisteredReposTool 实时读取已登记项目库轻量元数据并序列化为 JSON，供 AI 发现合法 repo_id。
//
// 安全边界：
//   - 仅返回 repo_id、display_name、description、tags 及当前项目是否已挂载的布尔状态；
//   - 绝不返回宿主机物理路径（origin_root_path / active_target_path）或任何未挂载仓库文件内容。
func (p *DaemonCorePool) ExecuteListRegisteredReposTool(
	ctx context.Context,
	sessionID string,
	inputJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pm := p.projectManager()
	if pm == nil {
		return "", status.Error(codes.Unimplemented, "project service unavailable")
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return "", status.Error(codes.InvalidArgument, "session_id is required")
	}

	var req ListRegisteredReposToolRequest
	if trimmed := strings.TrimSpace(inputJSON); trimmed != "" && trimmed != "{}" {
		if err := json.Unmarshal([]byte(trimmed), &req); err != nil {
			return "", status.Errorf(codes.InvalidArgument, "invalid %s JSON: %v", ToolNameListRegisteredRepos, err)
		}
	}

	type activeMountMeta struct {
		MountID        string `json:"mount_id"`
		RepoID         string `json:"repo_id,omitempty"`
		MountAlias     string `json:"mount_alias"`
		MountKind      string `json:"mount_kind,omitempty"`
		RemoteURL      string `json:"remote_url,omitempty"`
		IsWorktree     bool   `json:"is_worktree"`
		WorktreeBranch string `json:"worktree_branch,omitempty"`
		Status         string `json:"status"`
	}

	mountedByRepoID := make(map[string]string)
	mountsByRepoID := make(map[string][]activeMountMeta)
	currentMounts := make([]activeMountMeta, 0)
	if sessionRec, _, err := p.resolveSessionMountContext(ctx, sessionID); err == nil && sessionRec != nil && sessionRec.ProjectID != "" {
		if proj, pErr := pm.GetProject(ctx, sessionRec.ProjectID); pErr == nil && proj != nil {
			for _, m := range proj.Mounts {
				if m == nil || m.Status == contracts.MountStatusDetached {
					continue
				}
				meta := activeMountMeta{
					MountID:        m.MountID,
					RepoID:         m.RepoID,
					MountAlias:     m.MountAlias,
					MountKind:      m.NormalizedMountKind(),
					RemoteURL:      m.RemoteURL,
					IsWorktree:     m.IsWorktree,
					WorktreeBranch: m.ActiveWorktreeBranch,
					Status:         m.Status,
				}
				currentMounts = append(currentMounts, meta)
				if m.RepoID != "" {
					if _, exists := mountedByRepoID[m.RepoID]; !exists {
						mountedByRepoID[m.RepoID] = m.MountAlias
					}
					mountsByRepoID[m.RepoID] = append(mountsByRepoID[m.RepoID], meta)
				}
			}
		}
	}

	allRepos, err := pm.ListRegisteredRepos(ctx, "")
	if err != nil {
		return "", mapDomainError(err)
	}
	registeredSet := make(map[string]bool, len(allRepos))
	for _, r := range allRepos {
		if r != nil {
			registeredSet[r.RepoID] = true
		}
	}

	query := strings.TrimSpace(req.Query)
	repos := allRepos
	if query != "" {
		repos, err = pm.ListRegisteredRepos(ctx, query)
		if err != nil {
			return "", mapDomainError(err)
		}
	}
	sorted := make([]*contracts.RegisteredRepoRecord, 0, len(repos))
	for _, r := range repos {
		if r != nil {
			sorted = append(sorted, r)
		}
	}
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].DisplayName != sorted[j].DisplayName {
			return sorted[i].DisplayName < sorted[j].DisplayName
		}
		return sorted[i].RepoID < sorted[j].RepoID
	})

	type repoMetaItem struct {
		RepoID      string            `json:"repo_id"`
		DisplayName string            `json:"display_name"`
		Description string            `json:"description,omitempty"`
		Tags        []string          `json:"tags,omitempty"`
		Mounted     bool              `json:"mounted"`
		MountAlias  string            `json:"mount_alias,omitempty"`
		MountCount  int               `json:"mount_count,omitempty"`
		Mounts      []activeMountMeta `json:"mounts,omitempty"`
	}
	items := make([]repoMetaItem, 0, len(sorted))
	for _, r := range sorted {
		alias, mounted := mountedByRepoID[r.RepoID]
		repoMounts := mountsByRepoID[r.RepoID]
		item := repoMetaItem{
			RepoID:      r.RepoID,
			DisplayName: r.DisplayName,
			Description: strings.TrimSpace(r.Description),
			Mounted:     mounted,
			MountAlias:  alias,
			MountCount:  len(repoMounts),
			Mounts:      repoMounts,
		}
		if len(r.Tags) > 0 {
			item.Tags = append([]string(nil), r.Tags...)
		}
		items = append(items, item)
	}

	type workspacePresetMeta struct {
		WorkspaceID  string   `json:"workspace_id"`
		Name         string   `json:"name"`
		Description  string   `json:"description,omitempty"`
		Revision     uint64   `json:"revision"`
		RepoIDs      []string `json:"repo_ids"`
		MemberCount  int      `json:"member_count"`
		MountedCount int      `json:"mounted_count"`
		MissingCount int      `json:"missing_count"`
		AllMounted   bool     `json:"all_mounted"`
	}
	workspaces := make([]workspacePresetMeta, 0)
	if presetMgr, ok := pm.(contracts.WorkspacePresetManager); ok {
		if presets, wErr := presetMgr.ListWorkspacePresets(ctx); wErr == nil {
			qLower := strings.ToLower(query)
			for _, preset := range presets {
				if preset == nil {
					continue
				}
				if qLower != "" &&
					!strings.Contains(strings.ToLower(preset.Name), qLower) &&
					!strings.Contains(strings.ToLower(preset.Description), qLower) {
					continue
				}
				mountedCnt := 0
				missingCnt := 0
				for _, rid := range preset.RepoIDs {
					if !registeredSet[rid] {
						missingCnt++
						continue
					}
					if _, isMounted := mountedByRepoID[rid]; isMounted {
						mountedCnt++
					}
				}
				workspaces = append(workspaces, workspacePresetMeta{
					WorkspaceID:  preset.WorkspaceID,
					Name:         preset.Name,
					Description:  strings.TrimSpace(preset.Description),
					Revision:     preset.Revision,
					RepoIDs:      append([]string(nil), preset.RepoIDs...),
					MemberCount:  len(preset.RepoIDs),
					MountedCount: mountedCnt,
					MissingCount: missingCnt,
					AllMounted:   len(preset.RepoIDs) > 0 && missingCnt == 0 && mountedCnt == len(preset.RepoIDs),
				})
			}
		}
	}

	payload := struct {
		Repos         []repoMetaItem        `json:"repos"`
		Total         int                   `json:"total"`
		CurrentMounts []activeMountMeta     `json:"current_mounts"`
		Workspaces    []workspacePresetMeta `json:"workspaces"`
	}{
		Repos:         items,
		Total:         len(items),
		CurrentMounts: currentMounts,
		Workspaces:    workspaces,
	}
	outBytes, err := json.Marshal(payload)
	if err != nil {
		return "", status.Errorf(codes.Internal, "marshal registered repos response: %v", err)
	}
	return string(outBytes), nil
}

// SubmitProjectMountApproval 校验 AI 发起的 request_project_mount 入参并生成一条 PendingApproval，
// 广播 ApprovalPendingNotice 后立即返回审批记录与结果接收通道。
//
// 当调用方为 SubSession（parent_session_id != ""）且触发越界挂载时，自动填充
// OriginSessionID、SyncProjectIDs 与 ExpandsParentScope=true，并联动更新子会话状态为 waiting_approval。
//
// 安全边界：
//   - attach 必须提供非空且命中 registered_repos 的 repo_id，并拒绝任何试图携带原始磁盘路径绕过项目库的请求；
//   - 任何越权或伪造 repo_id 会立即返回 codes.PermissionDenied，绝不生成 PendingApproval；
//   - 合法审批请求强制走 PendingApproval 审批闭环，绝不静默执行磁盘投影变更。
func (p *DaemonCorePool) SubmitProjectMountApproval(
	ctx context.Context,
	sessionID string,
	toolCallID string,
	inputJSON string,
) (*contracts.ApprovalRecord, <-chan ProjectMountToolResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pm := p.projectManager()
	if pm == nil {
		return nil, nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, nil, status.Error(codes.InvalidArgument, "session_id is required")
	}

	sessionRec, actor, err := p.resolveSessionMountContext(ctx, sessionID)
	if err != nil {
		return nil, nil, err
	}
	projectID := sessionRec.ProjectID
	if projectID == "" {
		return nil, nil, status.Error(codes.FailedPrecondition, "session is not bound to a virtual project")
	}

	isSubSession := sessionRec.ParentSessionID != "" || sessionRec.SubSessionDepth > 0 || sessionRec.SubSessionDepth >= contracts.MaxSubSessionDepth
	parsed, repo, targetMount, plan, err := validateProjectMountToolPlan(ctx, pm, p.workspace, projectID, isSubSession, inputJSON)
	if err != nil {
		return nil, nil, err
	}

	var (
		parentSessionID        string
		parentProjectID        string
		expandsParentScope     bool
		syncProjectIDs         []string
		resolvedWorktreeBranch string
	)
	if isSubSession {
		parentSessionID = sessionRec.ParentSessionID
		parentRec, pErr := p.getSessionRecord(ctx, parentSessionID)
		if pErr != nil {
			return nil, nil, status.Errorf(codes.FailedPrecondition, "parent session %q no longer exists", parentSessionID)
		}
		parentProjectID = parentRec.ProjectID
		if arbiter := p.ScopeArbiter(); arbiter != nil {
			switch parsed.Action {
			case contracts.MountRevisionActionBatchAttach, contracts.MountRevisionActionAttachWorkspace:
				for _, op := range plan.AttachOps {
					evalDecision, evalErr := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
						ParentSessionID:     parentRec.SessionID,
						ParentProjectID:     parentRec.ProjectID,
						ParentWorkspaceRoot: parentRec.WorkspaceRoot,
						SubSessionID:        sessionID,
						SubProjectID:        projectID,
						Action:              contracts.MountRevisionActionAttach,
						RepoID:              op.Repo.RepoID,
						TargetWorktreePath:  op.TargetWorktreePath,
						CreateBranch:        op.CreateBranch,
						BaseRef:             op.BaseRef,
					})
					if evalErr != nil {
						return nil, nil, mapDomainError(evalErr)
					}
					if evalDecision != nil && evalDecision.Kind == contracts.ScopeDecisionDenied {
						reason := strings.TrimSpace(evalDecision.Reason)
						if reason == "" {
							reason = "mount request denied by scope arbiter"
						}
						return nil, nil, status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)
					}
					if evalDecision != nil && (evalDecision.ExpandsParentScope || evalDecision.Kind == contracts.ScopeDecisionNeedsApproval) {
						expandsParentScope = true
					}
				}
			case contracts.MountRevisionActionBatchDetach, contracts.MountRevisionActionDetachWorkspace:
				for _, m := range plan.DetachMounts {
					evalDecision, evalErr := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
						ParentSessionID:     parentRec.SessionID,
						ParentProjectID:     parentRec.ProjectID,
						ParentWorkspaceRoot: parentRec.WorkspaceRoot,
						SubSessionID:        sessionID,
						SubProjectID:        projectID,
						Action:              contracts.MountRevisionActionDetach,
						MountID:             m.MountID,
					})
					if evalErr != nil {
						return nil, nil, mapDomainError(evalErr)
					}
					if evalDecision != nil && evalDecision.Kind == contracts.ScopeDecisionDenied {
						return nil, nil, status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, strings.TrimSpace(evalDecision.Reason))
					}
				}
			default:
				evalDecision, evalErr := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
					ParentSessionID:     parentRec.SessionID,
					ParentProjectID:     parentRec.ProjectID,
					ParentWorkspaceRoot: parentRec.WorkspaceRoot,
					SubSessionID:        sessionID,
					SubProjectID:        projectID,
					Action:              parsed.Action,
					RepoID:              parsed.RepoID,
					MountID:             parsed.MountID,
					TargetWorktreePath:  parsed.TargetWorktreePath,
					CreateBranch:        parsed.CreateBranch,
					BaseRef:             parsed.BaseRef,
					ResetToOrigin:       parsed.ResetToOrigin,
				})
				if evalErr != nil {
					return nil, nil, mapDomainError(evalErr)
				}
				if evalDecision != nil {
					if evalDecision.Kind == contracts.ScopeDecisionDenied {
						reason := strings.TrimSpace(evalDecision.Reason)
						if reason == "" {
							reason = "mount request denied by scope arbiter"
						}
						return nil, nil, status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)
					}
					expandsParentScope = evalDecision.ExpandsParentScope || evalDecision.Kind == contracts.ScopeDecisionNeedsApproval
					syncProjectIDs = append([]string(nil), evalDecision.SyncProjectIDs...)
					resolvedWorktreeBranch = strings.TrimSpace(evalDecision.ResolvedWorktreeBranch)
				}
			}
		} else if parsed.Action == contracts.MountRevisionActionAttach ||
			parsed.Action == contracts.MountRevisionActionBatchAttach ||
			parsed.Action == contracts.MountRevisionActionAttachWorkspace {
			expandsParentScope = true
		}
		if expandsParentScope && len(syncProjectIDs) == 0 {
			if parentProjectID != "" {
				syncProjectIDs = append(syncProjectIDs, parentProjectID)
			}
			syncProjectIDs = append(syncProjectIDs, projectID)
		}
	}

	return p.registerProjectMountApproval(
		ctx,
		sessionRec,
		actor,
		toolCallID,
		parsed,
		repo,
		targetMount,
		plan,
		isSubSession,
		parentSessionID,
		parentProjectID,
		expandsParentScope,
		syncProjectIDs,
		resolvedWorktreeBranch,
	)
}

func (p *DaemonCorePool) registerProjectMountApproval(
	ctx context.Context,
	sessionRec *contracts.SessionRecord,
	actor *SessionActor,
	toolCallID string,
	parsed ProjectMountToolRequest,
	repo *contracts.RegisteredRepoRecord,
	targetMount *contracts.ProjectMountRecord,
	plan *resolvedProjectMountPlan,
	isSubSession bool,
	parentSessionID string,
	parentProjectID string,
	expandsParentScope bool,
	syncProjectIDs []string,
	resolvedWorktreeBranch string,
) (*contracts.ApprovalRecord, <-chan ProjectMountToolResult, error) {
	sessionID := sessionRec.SessionID
	projectID := sessionRec.ProjectID
	if strings.TrimSpace(toolCallID) == "" {
		toolCallID = "tc_pm_" + uuid.NewString()
	}
	approvalID := "apr_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()

	displayInputJSON := buildMountApprovalDisplayJSONWithPlan(parsed, repo, targetMount, plan)
	summaryReason := buildMountApprovalSummaryWithPlan(parsed, repo, targetMount, plan)
	if expandsParentScope {
		summaryReason += " (approving will sync-attach this repository to both parent and subsession)"
	}

	originSessionID := ""
	if isSubSession {
		originSessionID = sessionID
	}

	rec := &contracts.ApprovalRecord{
		ApprovalID:         approvalID,
		SessionID:          sessionID,
		OriginSessionID:    originSessionID,
		SyncProjectIDs:     append([]string(nil), syncProjectIDs...),
		ExpandsParentScope: expandsParentScope,
		ToolCallID:         toolCallID,
		ToolName:           ToolNameRequestProjectMount,
		InputJSON:          displayInputJSON,
		Reason:             summaryReason,
		SupportsRewrite:    false,
		Status:             "pending",
		CreatedUnixMs:      nowMs,
	}
	if actor != nil {
		rec.TurnID = actor.ActiveTurnID()
	}
	execHandle := attachNativeExecutionToApproval(ctx, rec)

	pending := &pendingProjectMountApproval{
		approvalID:             approvalID,
		sessionID:              sessionID,
		projectID:              projectID,
		isSubSession:           isSubSession,
		parentSessionID:        parentSessionID,
		parentProjectID:        parentProjectID,
		expandsParentScope:     expandsParentScope,
		syncProjectIDs:         append([]string(nil), syncProjectIDs...),
		resolvedWorktreeBranch: resolvedWorktreeBranch,
		subTitle:               sessionRec.Title,
		req:                    parsed,
		repo:                   repo,
		mount:                  targetMount,
		plan:                   plan,
		resultCh:               make(chan ProjectMountToolResult, 1),
	}

	p.externalApprovals.Register(
		approvalID,
		sessionID,
		func(resolveCtx context.Context, decision contracts.ApprovalDecision) error {
			return p.resolveProjectMountApprovalEntry(resolveCtx, pending, decision)
		},
		func(err error) {
			select {
			case pending.resultCh <- ProjectMountToolResult{
				Approved: false,
				Err:      err,
			}:
			default:
			}
		},
	)

	var regErr error
	if actor != nil {
		regErr = actor.RegisterExternalApproval(ctx, rec)
	} else {
		if p.approvals != nil {
			regErr = p.approvals.Register(ctx, rec)
		}
		if regErr == nil {
			if isSubSession && parentSessionID != "" {
				if p.store != nil {
					_ = p.store.UpdateSessionSubSessionState(ctx, sessionID, contracts.SubSessionStateWaitingApproval)
				}
				if p.noticeBus != nil {
					p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
						SessionId:       sessionID,
						ParentSessionId: parentSessionID,
						Action:          "state_changed",
						SubsessionState: contracts.SubSessionStateWaitingApproval,
						Title:           sessionRec.Title,
					})
				}
				pa := rec.ToPendingProto()
				nativetool.HydratePendingApprovalMeta(pa)
				p.pushLiveFrameToParent(parentSessionID, &corev1.SessionServerFrame{
					SessionId:       parentSessionID,
					Seq:             0,
					TimestampUnixMs: rec.CreatedUnixMs,
					TurnId:          rec.TurnID,
					Event: &corev1.SessionServerFrame_ApprovalRequested{
						ApprovalRequested: &corev1.ApprovalRequestedEvent{
							Approval: pa,
						},
					},
				})
			}
			if p.noticeBus != nil {
				p.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
					SessionId:          sessionID,
					ApprovalId:         approvalID,
					ToolCallId:         toolCallID,
					ToolName:           ToolNameRequestProjectMount,
					Summary:            summaryReason,
					OriginSessionId:    originSessionID,
					ParentSessionId:    parentSessionID,
					ExpandsParentScope: expandsParentScope,
				})
			}
		}
	}
	if regErr != nil {
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		p.externalApprovals.Remove(approvalID)
		return nil, nil, mapDomainError(regErr)
	}

	return rec, pending.resultCh, nil
}

// ExecuteProjectMountTool 同步执行内置受控工具 request_project_mount：
//   - 顶层会话：强制经 PendingApproval 审批闭环；
//   - SubSession（配置了 ScopeArbiter）：
//   - ScopeDecisionDenied → 立即返回 PermissionDenied（零审批卡）；
//   - ScopeDecisionAutoAllow → 免审批直通执行并热刷子会话活 ACP allowedPaths 与拓扑通知；
//   - ScopeDecisionNeedsApproval → 挂起 expands_parent_scope=true 审批，双路由至父子会话，
//     允许后执行 Check-at-Resolve + ScopeArbiter.ExecuteSyncExpand 父子同开。
func (p *DaemonCorePool) ExecuteProjectMountTool(
	ctx context.Context,
	sessionID string,
	toolCallID string,
	inputJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	pm := p.projectManager()
	if pm == nil {
		return "", status.Error(codes.Unimplemented, "project service unavailable")
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return "", status.Error(codes.InvalidArgument, "session_id is required")
	}

	sessionRec, actor, err := p.resolveSessionMountContext(ctx, sessionID)
	if err != nil {
		return "", err
	}
	projectID := sessionRec.ProjectID
	if projectID == "" {
		return "", status.Error(codes.FailedPrecondition, "session is not bound to a virtual project")
	}

	// SubSession 接入 ScopeArbiter 三段确定性策略（Denied / AutoAllow / NeedsApproval）。
	if (sessionRec.ParentSessionID != "" || sessionRec.SubSessionDepth > 0 || sessionRec.SubSessionDepth >= contracts.MaxSubSessionDepth) && p.ScopeArbiter() != nil {
		parsed, repo, targetMount, plan, valErr := validateProjectMountToolPlan(ctx, pm, p.workspace, projectID, true, inputJSON)
		if valErr != nil {
			return "", valErr
		}
		if isBatchOrWorkspaceMountAction(parsed.Action) {
			rec, resCh, regErr := p.SubmitProjectMountApproval(ctx, sessionID, toolCallID, inputJSON)
			if regErr != nil {
				return "", regErr
			}
			return p.waitProjectMountApprovalResult(ctx, sessionID, sessionRec.ParentSessionID, sessionRec.Title, true, rec.ApprovalID, resCh)
		}
		parentRec, pErr := p.getSessionRecord(ctx, sessionRec.ParentSessionID)
		if pErr != nil {
			return "", status.Errorf(codes.FailedPrecondition, "parent session %q no longer exists", sessionRec.ParentSessionID)
		}
		arbiter := p.ScopeArbiter()
		decision, evalErr := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
			ParentSessionID:     parentRec.SessionID,
			ParentProjectID:     parentRec.ProjectID,
			ParentWorkspaceRoot: parentRec.WorkspaceRoot,
			SubSessionID:        sessionID,
			SubProjectID:        projectID,
			Action:              parsed.Action,
			RepoID:              parsed.RepoID,
			MountID:             parsed.MountID,
			TargetWorktreePath:  parsed.TargetWorktreePath,
			CreateBranch:        parsed.CreateBranch,
			BaseRef:             parsed.BaseRef,
			ResetToOrigin:       parsed.ResetToOrigin,
		})
		if evalErr != nil {
			return "", mapDomainError(evalErr)
		}
		if decision == nil {
			return "", status.Errorf(codes.PermissionDenied, "%v: scope arbiter returned empty decision", os.ErrPermission)
		}

		switch decision.Kind {
		case contracts.ScopeDecisionDenied:
			reason := strings.TrimSpace(decision.Reason)
			if reason == "" {
				reason = "mount request denied by scope arbiter"
			}
			return "", status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)

		case contracts.ScopeDecisionAutoAllow:
			out, recheckDecision, autoErr := p.executeSubSessionAutoAllowMount(ctx, pm, sessionRec, parentRec, parsed, targetMount, decision)
			if autoErr != nil {
				return "", autoErr
			}
			if recheckDecision != nil && recheckDecision.Kind == contracts.ScopeDecisionNeedsApproval {
				// 并发期间父作用域刚卸载目标仓：无缝升级至越界审批流，严守 Sub ⊆ Parent 不变式。
				syncIDs := append([]string(nil), recheckDecision.SyncProjectIDs...)
				if len(syncIDs) == 0 {
					if parentRec.ProjectID != "" {
						syncIDs = append(syncIDs, parentRec.ProjectID)
					}
					syncIDs = append(syncIDs, projectID)
				}
				rec, resCh, regErr := p.registerProjectMountApproval(
					ctx,
					sessionRec,
					actor,
					toolCallID,
					parsed,
					repo,
					targetMount,
					plan,
					true,
					parentRec.SessionID,
					parentRec.ProjectID,
					true,
					syncIDs,
					strings.TrimSpace(recheckDecision.ResolvedWorktreeBranch),
				)
				if regErr != nil {
					return "", regErr
				}
				return p.waitProjectMountApprovalResult(ctx, sessionID, parentRec.SessionID, sessionRec.Title, true, rec.ApprovalID, resCh)
			}
			return out, nil

		case contracts.ScopeDecisionNeedsApproval:
			syncIDs := append([]string(nil), decision.SyncProjectIDs...)
			if len(syncIDs) == 0 {
				if parentRec.ProjectID != "" {
					syncIDs = append(syncIDs, parentRec.ProjectID)
				}
				syncIDs = append(syncIDs, projectID)
			}
			rec, resCh, regErr := p.registerProjectMountApproval(
				ctx,
				sessionRec,
				actor,
				toolCallID,
				parsed,
				repo,
				targetMount,
				plan,
				true,
				parentRec.SessionID,
				parentRec.ProjectID,
				true,
				syncIDs,
				strings.TrimSpace(decision.ResolvedWorktreeBranch),
			)
			if regErr != nil {
				return "", regErr
			}
			return p.waitProjectMountApprovalResult(ctx, sessionID, parentRec.SessionID, sessionRec.Title, true, rec.ApprovalID, resCh)

		default:
			return "", status.Errorf(codes.PermissionDenied, "%v: unsupported scope decision %q", os.ErrPermission, decision.Kind)
		}
	}

	rec, resCh, err := p.SubmitProjectMountApproval(ctx, sessionID, toolCallID, inputJSON)
	if err != nil {
		return "", err
	}
	isSub := sessionRec.ParentSessionID != "" || sessionRec.SubSessionDepth >= contracts.MaxSubSessionDepth
	return p.waitProjectMountApprovalResult(ctx, sessionID, sessionRec.ParentSessionID, sessionRec.Title, isSub, rec.ApprovalID, resCh)
}

func (p *DaemonCorePool) waitProjectMountApprovalResult(
	ctx context.Context,
	sessionID string,
	parentSessionID string,
	title string,
	isSubSession bool,
	approvalID string,
	resCh <-chan ProjectMountToolResult,
) (string, error) {
	execHandle := contracts.NativeToolExecutionHandleFromContext(ctx)
	select {
	case res := <-resCh:
		notifyNativeExecutionApprovalOutcome(execHandle, res.Approved)
		if res.Err != nil {
			return res.Output, res.Err
		}
		return res.Output, nil
	case <-ctx.Done():
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(sessionID, approvalID, "request_project_mount canceled")
			if isSubSession && parentSessionID != "" {
				p.restoreSubSessionRunningState(sessionID, parentSessionID, title)
			}
		}
		return "", mapDomainError(ctx.Err())
	}
}

func (p *DaemonCorePool) executeSubSessionAutoAllowMount(
	ctx context.Context,
	pm contracts.ProjectManager,
	sessionRec *contracts.SessionRecord,
	parentRec *contracts.SessionRecord,
	parsed ProjectMountToolRequest,
	targetMount *contracts.ProjectMountRecord,
	decision *contracts.ScopeDecision,
) (string, *contracts.ScopeDecision, error) {
	projectID := sessionRec.ProjectID
	sessionID := sessionRec.SessionID
	var (
		details *contracts.ProjectDetails
		mount   *contracts.ProjectMountRecord
		execErr error
	)
	arbiter := p.ScopeArbiter()
	atomicExec, hasAtomicExec := arbiter.(atomicSubSessionScopeExecutor)

	switch parsed.Action {
	case contracts.MountRevisionActionAttach:
		// 遵守 incidents/0002 与父作用域并发一致性：无自定义工作树参数时优先经由 ScopeArbiter.AttachSubSessionMountInScope
		// 在父作用域互斥锁临界区内原子复核并提交子挂载，彻底消除与父卸载竞态导致 Sub ⊄ Parent 的窗口。
		if hasAtomicExec && parsed.CreateBranch == "" && parsed.TargetWorktreePath == "" {
			parentSessionID := ""
			parentProjectID := ""
			parentWSRoot := ""
			if parentRec != nil {
				parentSessionID = parentRec.SessionID
				parentProjectID = parentRec.ProjectID
				parentWSRoot = parentRec.WorkspaceRoot
			}
			var latestDecision *contracts.ScopeDecision
			details, mount, latestDecision, execErr = atomicExec.AttachSubSessionMountInScope(ctx, contracts.SubSessionAttachInScopeRequest{
				ParentSessionID:     parentSessionID,
				ParentProjectID:     parentProjectID,
				ParentWorkspaceRoot: parentWSRoot,
				SubSessionID:        sessionID,
				SubProjectID:        projectID,
				RepoID:              parsed.RepoID,
				MountAlias:          parsed.MountAlias,
			})
			if execErr != nil {
				return "", latestDecision, mapDomainError(execErr)
			}
			if latestDecision != nil && latestDecision.Kind != contracts.ScopeDecisionAutoAllow {
				if latestDecision.Kind == contracts.ScopeDecisionNeedsApproval {
					return "", latestDecision, nil
				}
				reason := strings.TrimSpace(latestDecision.Reason)
				if reason == "" {
					reason = "mount request denied by scope arbiter"
				}
				return "", latestDecision, status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)
			}
			break
		}
		attachIn := contracts.AttachProjectMountInput{
			ProjectID:    projectID,
			RepoID:       parsed.RepoID,
			MountAlias:   parsed.MountAlias,
			WorktreePath: parsed.TargetWorktreePath,
			CreateBranch: parsed.CreateBranch,
			BaseRef:      parsed.BaseRef,
		}
		if attachIn.MountAlias == "" && decision != nil && decision.MountAlias != "" {
			attachIn.MountAlias = decision.MountAlias
		}
		if attachIn.WorktreePath == "" && attachIn.CreateBranch == "" && parentRec != nil && parentRec.ProjectID != "" {
			if pmMount, ok := p.activeMountsByRepo(ctx, pm, parentRec.ProjectID)[parsed.RepoID]; ok && pmMount != nil && pmMount.IsWorktree && pmMount.ActiveTargetPath != "" {
				attachIn.WorktreePath = pmMount.ActiveTargetPath
				attachIn.WorktreeBranch = pmMount.ActiveWorktreeBranch
			}
		}
		details, mount, execErr = pm.AttachProjectMount(ctx, attachIn)

	case contracts.MountRevisionActionSwitchWorktree:
		if active, otherTurnID := p.hasOtherActiveWriteOnProject(projectID, sessionID); active {
			return "", nil, status.Errorf(codes.FailedPrecondition, "another active turn (%s) is writing to project %q", otherTurnID, projectID)
		}
		// 严格区分「回主仓」「切换已有 Worktree」「新建受控隔离 Worktree」三互斥分支。
		var swIn contracts.SwitchMountWorktreeInput
		swIn.ProjectID = projectID
		swIn.MountID = parsed.MountID
		swIn.Force = true
		switch {
		case parsed.ResetToOrigin:
			swIn.ResetToOrigin = true
		case parsed.TargetWorktreePath != "" && parsed.CreateBranch == "":
			swIn.TargetWorktreePath = parsed.TargetWorktreePath
		default:
			createBranch := parsed.CreateBranch
			if decision != nil && strings.TrimSpace(decision.ResolvedWorktreeBranch) != "" {
				createBranch = strings.TrimSpace(decision.ResolvedWorktreeBranch)
			}
			swIn.CreateBranch = createBranch
			swIn.BaseRef = parsed.BaseRef
		}

		if hasAtomicExec {
			parentSessionID := ""
			parentProjectID := ""
			parentWSRoot := ""
			if parentRec != nil {
				parentSessionID = parentRec.SessionID
				parentProjectID = parentRec.ProjectID
				parentWSRoot = parentRec.WorkspaceRoot
			}
			details, mount, execErr = atomicExec.SwitchSubSessionWorktree(ctx, contracts.SubSessionSwitchWorktreeRequest{
				ParentSessionID:     parentSessionID,
				ParentProjectID:     parentProjectID,
				ParentWorkspaceRoot: parentWSRoot,
				SubSessionID:        sessionID,
				SubProjectID:        projectID,
				MountID:             swIn.MountID,
				TargetWorktreePath:  swIn.TargetWorktreePath,
				CreateBranch:        swIn.CreateBranch,
				BaseRef:             swIn.BaseRef,
				ResetToOrigin:       swIn.ResetToOrigin,
				Force:               true,
			})
		} else {
			details, mount, execErr = pm.SwitchMountWorktree(ctx, swIn)
		}

	case contracts.MountRevisionActionDetach:
		// 子会话 detach 仅摘除自身投影，绝不反向影响父会话。
		if active, otherTurnID := p.hasOtherActiveWriteOnProject(projectID, sessionID); active {
			return "", nil, status.Errorf(codes.FailedPrecondition, "another active turn (%s) is writing to project %q", otherTurnID, projectID)
		}
		details, execErr = pm.DetachProjectMount(ctx, projectID, parsed.MountID, true)
		mount = targetMount

	default:
		execErr = status.Errorf(codes.InvalidArgument, "unsupported action %q", parsed.Action)
	}

	if execErr != nil {
		return "", nil, mapDomainError(execErr)
	}

	layoutMode := ""
	if details != nil && details.Project != nil {
		layoutMode = details.Project.LayoutMode
	}
	mountID := parsed.MountID
	mountAlias := ""
	activeTargetPath := ""
	activeWorktreeBranch := ""
	resOriginRootPath := ""
	resActiveTargetPath := ""
	if mount != nil {
		if mount.MountID != "" {
			mountID = mount.MountID
		}
		mountAlias = mount.MountAlias
		detached := parsed.Action == contracts.MountRevisionActionDetach
		if !detached {
			activeTargetPath = mount.ActiveTargetPath
			activeWorktreeBranch = mount.ActiveWorktreeBranch
		}
		resOriginRootPath, resActiveTargetPath = redactMountPathsForTool(mount, detached)
	}

	if p.noticeBus != nil {
		p.noticeBus.PublishProjectTopologyChanged(
			projectID,
			parsed.Action,
			mountID,
			mountAlias,
			activeTargetPath,
			activeWorktreeBranch,
			layoutMode,
		)
	}
	p.NotifyProjectTopologyChanged(
		projectID,
		formatTopologyUpdateMessage(parsed.Action, mountAlias, mountID, activeTargetPath, activeWorktreeBranch, layoutMode),
	)

	resPayload := map[string]any{
		"approved":               true,
		"auto_allowed":           true,
		"action":                 parsed.Action,
		"project_id":             projectID,
		"layout_mode":            layoutMode,
		"mount_id":               mountID,
		"mount_alias":            mountAlias,
		"origin_root_path":       resOriginRootPath,
		"active_target_path":     resActiveTargetPath,
		"active_worktree_branch": activeWorktreeBranch,
	}
	outBytes, _ := json.Marshal(resPayload)
	return string(outBytes), nil, nil
}

// ==============================
// 私有审批裁决闭环与工具运行时包装
// ==============================

const listRegisteredReposSchemaJSON = `{
  "type": "object",
  "properties": {
    "query": { "type": "string", "description": "Optional keyword to filter registered repositories by display_name, description, or tags." }
  },
  "additionalProperties": false
}`

const requestProjectMountSchemaJSON = `{
  "type": "object",
  "required": ["action", "reason"],
  "properties": {
    "action": {
      "type": "string",
      "enum": ["attach", "attach_temp_clone", "batch_attach", "attach_workspace", "detach", "batch_detach", "detach_workspace", "switch_worktree"],
      "description": "Mount operation. Use attach_temp_clone (top-level sessions only) to clone a remote Git URL into a temporary directory; use batch_attach / attach_workspace to mount multiple repos or parallel worktrees at once; use detach / batch_detach / detach_workspace to unmount mounts or clear the virtual workspace."
    },
    "repo_id": { "type": "string", "description": "Registered repository ID (or unique display_name) for single attach or uniquely-mounted detach." },
    "mount_id": { "type": "string", "description": "Target mount ID in the current virtual project (for detach or switch_worktree; discover via verdor_list_registered_repos current_mounts)." },
    "mount_alias": { "type": "string", "description": "Optional mount alias (<= 32 chars)." },
    "target_worktree_path": { "type": "string", "description": "Existing Git worktree path belonging to the registered repo (for attach, batch_attach items, or switch_worktree)." },
    "create_branch": { "type": "string", "description": "New branch name to create an isolated Git worktree and mount it directly alongside any existing main mount (for attach, batch_attach, attach_workspace, or switch_worktree)." },
    "base_ref": { "type": "string", "description": "Optional base ref when creating a new worktree." },
    "reset_to_origin": { "type": "boolean", "description": "Switch mount back to origin_root_path (switch_worktree only)." },
    "remote_url": { "type": "string", "description": "Remote Git repository URL (https://, http://, git://, ssh://, git+ssh://, ssh+git://, or git@host:owner/repo) for attach_temp_clone. Local paths, file://, and embedded credentials are forbidden." },
    "clone_ref": { "type": "string", "description": "Optional branch, tag, or 40-char commit SHA to checkout for attach_temp_clone." },
    "depth": { "type": "integer", "minimum": 0, "description": "Shallow clone depth for attach_temp_clone (0 defaults to 1; ignored when full_clone=true)." },
    "full_clone": { "type": "boolean", "description": "When true, perform a full clone instead of shallow clone for attach_temp_clone." },
    "items": {
      "type": "array",
      "description": "Batch mount items for batch_attach. Supports mounting the main repo and multiple parallel worktrees of the same repo in one virtual project.",
      "items": {
        "type": "object",
        "required": ["repo_id"],
        "properties": {
          "repo_id": { "type": "string" },
          "mount_alias": { "type": "string" },
          "target_worktree_path": { "type": "string" },
          "create_branch": { "type": "string" },
          "base_ref": { "type": "string" }
        },
        "additionalProperties": false
      }
    },
    "repo_ids": {
      "type": "array",
      "items": { "type": "string" },
      "description": "Shorthand list of registered repository IDs for batch_attach (optionally paired with top-level create_branch/base_ref) or batch_detach."
    },
    "mount_ids": {
      "type": "array",
      "items": { "type": "string" },
      "description": "Explicit active mount_id list for batch_detach."
    },
    "workspace_id": { "type": "string", "description": "Saved virtual workspace preset ID for attach_workspace or detach_workspace." },
    "workspace_name": { "type": "string", "description": "Optional saved virtual workspace preset name (disambiguated when unique) for attach_workspace or detach_workspace." },
    "clear_all": { "type": "boolean", "description": "For detach_workspace: set true (without workspace_id/workspace_name) to detach all active mounts from the current virtual project." },
    "reason": { "type": "string", "description": "Clear reason shown to the user on the approval card." }
  },
  "additionalProperties": false
}`

type pendingProjectMountApproval struct {
	approvalID             string
	sessionID              string
	projectID              string
	isSubSession           bool
	parentSessionID        string
	parentProjectID        string
	expandsParentScope     bool
	syncProjectIDs         []string
	resolvedWorktreeBranch string
	subTitle               string
	req                    ProjectMountToolRequest
	repo                   *contracts.RegisteredRepoRecord
	mount                  *contracts.ProjectMountRecord
	plan                   *resolvedProjectMountPlan
	resultCh               chan ProjectMountToolResult
}

func (p *DaemonCorePool) resolveSessionMountContext(ctx context.Context, sessionID string) (*contracts.SessionRecord, *SessionActor, error) {
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()

	rec, err := p.getSessionRecord(ctx, sessionID)
	if err != nil {
		return nil, nil, err
	}
	if actor != nil && rec.ProjectID == "" {
		rec.ProjectID = actor.ProjectID()
	}
	return rec, actor, nil
}

func (p *DaemonCorePool) restoreSubSessionRunningState(sessionID, parentSessionID, title string) {
	if sessionID == "" || parentSessionID == "" {
		return
	}
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		// 仅当子会话仍处于 waiting_approval 时才恢复为 running；若已进入 cancelled/completed/failed 终态绝不覆写。
		if !actor.CompareAndSwapSubSessionState(contracts.SubSessionStateWaitingApproval, contracts.SubSessionStateRunning) {
			return
		}
	} else if p.store != nil {
		rec, err := p.store.GetSession(context.Background(), sessionID)
		if err != nil || rec == nil || rec.SubSessionState != contracts.SubSessionStateWaitingApproval {
			return
		}
	}
	if p.store != nil {
		_ = p.store.UpdateSessionSubSessionState(context.Background(), sessionID, contracts.SubSessionStateRunning)
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
			SessionId:       sessionID,
			ParentSessionId: parentSessionID,
			Action:          "state_changed",
			SubsessionState: contracts.SubSessionStateRunning,
			Title:           title,
		})
	}
}

func findActiveProjectMount(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	mountID string,
) (*contracts.ProjectMountRecord, error) {
	details, err := pm.GetProject(ctx, projectID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if details != nil {
		for _, m := range details.Mounts {
			if m != nil && m.MountID == mountID && m.Status != contracts.MountStatusDetached {
				cp := *m
				return &cp, nil
			}
		}
	}
	return nil, status.Errorf(codes.PermissionDenied, "%v: mount_id %q is not an active mount of project %q", os.ErrPermission, mountID, projectID)
}

func (p *DaemonCorePool) resolveProjectMountApprovalEntry(
	ctx context.Context,
	pending *pendingProjectMountApproval,
	decision contracts.ApprovalDecision,
) error {
	if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
		decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
		msg := "request_project_mount denied by user"
		if strings.TrimSpace(decision.Reason) != "" {
			msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(decision.Reason))
		}
		if pending.isSubSession && pending.parentSessionID != "" {
			p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
		}
		outBytes, _ := json.Marshal(map[string]any{
			"approved": false,
			"action":   pending.req.Action,
			"message":  msg,
		})
		pending.resultCh <- ProjectMountToolResult{
			Approved: false,
			Output:   string(outBytes),
			Err:      status.Error(codes.PermissionDenied, msg),
		}
		return nil
	}

	pm := p.projectManager()
	if pm == nil {
		err := status.Error(codes.Unimplemented, "project service unavailable")
		pending.resultCh <- ProjectMountToolResult{Approved: false, Err: err}
		return err
	}

	// SubSession 越界挂载批准：Check-at-Resolve + ScopeArbiter.ExecuteSyncExpand 原子「先父后子」父子同开。
	if pending.isSubSession && pending.expandsParentScope && pending.req.Action == contracts.MountRevisionActionAttach {
		parentRec, pErr := p.getSessionRecord(ctx, pending.parentSessionID)
		if pErr != nil {
			err := status.Errorf(codes.FailedPrecondition, "parent session %q no longer exists", pending.parentSessionID)
			pending.resultCh <- ProjectMountToolResult{Approved: true, Err: err}
			return err
		}
		// 二次核验目标 repo_id 仍位于项目库白名单内。
		repos, rErr := pm.ListRegisteredRepos(ctx, "")
		if rErr != nil {
			mapped := mapDomainError(rErr)
			pending.resultCh <- ProjectMountToolResult{Approved: true, Err: mapped}
			return mapped
		}
		repoStillRegistered := false
		for _, r := range repos {
			if r != nil && r.RepoID == pending.req.RepoID {
				repoStillRegistered = true
				break
			}
		}
		if !repoStillRegistered {
			err := status.Errorf(codes.PermissionDenied, "%v: repo_id %q is no longer in registered_repos", os.ErrPermission, pending.req.RepoID)
			p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
			pending.resultCh <- ProjectMountToolResult{Approved: true, Err: err}
			return err
		}

		parentProjectID, wrapErr := p.ensureParentVirtualProject(ctx, pm, parentRec, pending.projectID)
		if wrapErr != nil {
			p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
			pending.resultCh <- ProjectMountToolResult{Approved: true, Err: wrapErr}
			return wrapErr
		}

		arbiter := p.ScopeArbiter()
		if arbiter == nil {
			err := status.Error(codes.FailedPrecondition, "scope arbiter unavailable for parent-child sync expand")
			p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
			pending.resultCh <- ProjectMountToolResult{Approved: true, Err: err}
			return err
		}

		syncRes, syncErr := arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
			ParentSessionID: pending.parentSessionID,
			ParentProjectID: parentProjectID,
			SubSessionID:    pending.sessionID,
			SubProjectID:    pending.projectID,
			RepoID:          pending.req.RepoID,
			MountAlias:      pending.req.MountAlias,
			CreateBranch:    pending.resolvedWorktreeBranch,
			BaseRef:         pending.req.BaseRef,
		})
		if syncErr != nil {
			p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
			mapped := mapDomainError(syncErr)
			pending.resultCh <- ProjectMountToolResult{Approved: true, Err: mapped}
			return mapped
		}

		// 成功后双侧热刷活 ACP allowedPaths + QueueTopologyUpdate + Skill 缓存 + 广播拓扑与 scope_expanded 通知。
		p.broadcastSyncExpandTopology(parentProjectID, pending.projectID, syncRes)

		// 仅当子会话仍处于 waiting_approval 时才恢复为 running；若在审批等待期间已被取消/进入终态则绝不改回 running。
		p.mu.RLock()
		subActor := p.actors[pending.sessionID]
		p.mu.RUnlock()
		restoredToRunning := false
		if subActor != nil {
			restoredToRunning = subActor.CompareAndSwapSubSessionState(contracts.SubSessionStateWaitingApproval, contracts.SubSessionStateRunning)
		} else if p.store != nil {
			if sRec, sErr := p.store.GetSession(ctx, pending.sessionID); sErr == nil && sRec != nil && sRec.SubSessionState == contracts.SubSessionStateWaitingApproval {
				restoredToRunning = true
			}
		}
		if restoredToRunning {
			if p.store != nil {
				_ = p.store.UpdateSessionSubSessionState(ctx, pending.sessionID, contracts.SubSessionStateRunning)
			}
			if p.noticeBus != nil {
				p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
					SessionId:       pending.sessionID,
					ParentSessionId: pending.parentSessionID,
					Action:          "scope_expanded",
					SubsessionState: contracts.SubSessionStateRunning,
					Title:           pending.subTitle,
				})
			}
		}

		subLayout := ""
		if syncRes != nil && syncRes.SubDetails != nil && syncRes.SubDetails.Project != nil {
			subLayout = syncRes.SubDetails.Project.LayoutMode
		}
		mountID, mountAlias, activeTargetPath, activeWorktreeBranch := extractMountNotifyFields(syncRes.SubMount)
		originRootPath := ""
		if syncRes != nil && syncRes.SubMount != nil {
			originRootPath = syncRes.SubMount.OriginRootPath
		}
		syncedIDs := []string{parentProjectID, pending.projectID}
		if syncRes != nil && len(syncRes.SyncedProjectIDs) > 0 {
			syncedIDs = syncRes.SyncedProjectIDs
		}

		resPayload := map[string]any{
			"approved":               true,
			"expands_parent_scope":   true,
			"synced_project_ids":     syncedIDs,
			"action":                 pending.req.Action,
			"project_id":             pending.projectID,
			"layout_mode":            subLayout,
			"mount_id":               mountID,
			"mount_alias":            mountAlias,
			"origin_root_path":       originRootPath,
			"active_target_path":     activeTargetPath,
			"active_worktree_branch": activeWorktreeBranch,
		}
		outBytes, _ := json.Marshal(resPayload)
		pending.resultCh <- ProjectMountToolResult{
			Approved: true,
			Output:   string(outBytes),
		}
		return nil
	}

	if isBatchOrWorkspaceMountAction(pending.req.Action) {
		outJSON, batchErr := p.executeApprovedBatchOrWorkspacePlan(ctx, pm, pending)
		if pending.isSubSession && pending.parentSessionID != "" {
			p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
		}
		if batchErr != nil {
			mapped := mapDomainError(batchErr)
			pending.resultCh <- ProjectMountToolResult{Approved: true, Err: mapped}
			return mapped
		}
		pending.resultCh <- ProjectMountToolResult{Approved: true, Output: outJSON}
		return nil
	}

	var (
		details               *contracts.ProjectDetails
		mount                 *contracts.ProjectMountRecord
		execErr               error
		alreadyBroadcast      bool
		tempCloneHeadSHA      string
		tempCloneActiveBranch string
		tempCloneInsecure     bool
	)
	switch pending.req.Action {
	case contracts.MountRevisionActionAttachTempClone:
		if pending.isSubSession {
			execErr = contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonProjectTempCloneSubSessionForbidden,
				"subsessions are not allowed to attach temporary clones",
				nil,
			)
			break
		}
		tcm, ok := pm.(contracts.TempCloneAndWorktreeManager)
		if !ok {
			execErr = status.Error(codes.Unimplemented, "temp clone mount unavailable")
			break
		}
		res, tcErr := tcm.AttachTempCloneMount(ctx, contracts.AttachTempCloneMountInput{
			ProjectID: pending.projectID,
			Spec: contracts.TempCloneSpec{
				RemoteURL:  pending.req.RemoteURL,
				CloneRef:   pending.req.CloneRef,
				Depth:      pending.req.Depth,
				FullClone:  pending.req.FullClone,
				MountAlias: pending.req.MountAlias,
			},
			OnProgress: func(ev contracts.TempCloneProgressEvent) {
				if p.noticeBus != nil {
					p.noticeBus.PublishTempCloneProgress(tempCloneProgressEventToProto(ev))
				}
			},
		})
		if tcErr != nil {
			execErr = tcErr
			break
		}
		if res != nil {
			details = res.Project
			mount = res.Mount
			tempCloneHeadSHA = res.HeadCommitSHA
			tempCloneActiveBranch = res.ActiveBranch
			tempCloneInsecure = res.InsecureTransport
		}
	case contracts.MountRevisionActionAttach:
		// 支持挂入已登记主仓、经归属核验的已有 Worktree 或新建受控隔离 Worktree（可与同仓主目录并存）。
		parentMountID := ""
		if pending.plan != nil && pending.plan.ParentMountID != "" &&
			(pending.req.CreateBranch != "" || pending.req.TargetWorktreePath != "") {
			parentMountID = pending.plan.ParentMountID
		}
		details, mount, execErr = pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
			ProjectID:     pending.projectID,
			RepoID:        pending.req.RepoID,
			MountAlias:    pending.req.MountAlias,
			WorktreePath:  pending.req.TargetWorktreePath,
			CreateBranch:  pending.req.CreateBranch,
			BaseRef:       pending.req.BaseRef,
			ParentMountID: parentMountID,
		})
	case contracts.MountRevisionActionDetach:
		// AI 卸载 temp_clone 前执行 TOCTOU 复检：存在未保存改动或探测失败时严禁静默丢弃，必须由用户在界面决定转正或丢弃。
		if pending.mount != nil && pending.mount.IsTempClone() {
			if guardErr := ensureAITempCloneCleanForDetach(ctx, pm, pending.projectID, pending.mount); guardErr != nil {
				execErr = guardErr
				break
			}
		}
		if !pending.isSubSession {
			// 顶层父会话卸载：经由 DetachProjectMountWithCascade 保护自身与子会话写锁并按「先子后父」级联摘除（永不传 confirmDiscardTempClone=true）。
			var detachedMount *contracts.ProjectMountRecord
			details, detachedMount, _, execErr = p.DetachProjectMountWithCascade(ctx, pending.projectID, pending.req.MountID, pending.sessionID, false)
			if detachedMount != nil {
				mount = detachedMount
			} else {
				mount = pending.mount
			}
			alreadyBroadcast = execErr == nil
			break
		}
		// 仅豁免当前正暂停等待审批结果的发起会话自身，若项目内存在其他活跃写 Turn 仍返回 FAILED_PRECONDITION。
		if active, otherTurnID := p.hasOtherActiveWriteOnProject(pending.projectID, pending.sessionID); active {
			execErr = fmt.Errorf("%w: another active turn (%s) is writing to project %q", contracts.ErrPreconditionFailed, otherTurnID, pending.projectID)
			break
		}
		if tcm, ok := pm.(contracts.TempCloneAndWorktreeManager); ok {
			details, execErr = tcm.DetachProjectMountWithOptions(ctx, pending.projectID, pending.req.MountID, true, false)
		} else {
			details, execErr = pm.DetachProjectMount(ctx, pending.projectID, pending.req.MountID, true)
		}
		mount = pending.mount
	case contracts.MountRevisionActionSwitchWorktree:
		if active, otherTurnID := p.hasOtherActiveWriteOnProject(pending.projectID, pending.sessionID); active {
			execErr = fmt.Errorf("%w: another active turn (%s) is writing to project %q", contracts.ErrPreconditionFailed, otherTurnID, pending.projectID)
			break
		}
		details, mount, execErr = pm.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID:          pending.projectID,
			MountID:            pending.req.MountID,
			TargetWorktreePath: pending.req.TargetWorktreePath,
			CreateBranch:       pending.req.CreateBranch,
			BaseRef:            pending.req.BaseRef,
			ResetToOrigin:      pending.req.ResetToOrigin,
			Force:              true,
		})
	default:
		execErr = status.Errorf(codes.InvalidArgument, "unsupported action %q", pending.req.Action)
	}

	if execErr != nil {
		if pending.isSubSession && pending.parentSessionID != "" {
			p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
		}
		mapped := mapDomainError(execErr)
		pending.resultCh <- ProjectMountToolResult{
			Approved: true,
			Err:      mapped,
		}
		return mapped
	}

	if pending.isSubSession && pending.parentSessionID != "" {
		p.restoreSubSessionRunningState(pending.sessionID, pending.parentSessionID, pending.subTitle)
	}

	layoutMode := ""
	if details != nil && details.Project != nil {
		layoutMode = details.Project.LayoutMode
	}
	mountID := pending.req.MountID
	mountAlias := ""
	mountKind := ""
	remoteURL := ""
	activeTargetPath := ""
	activeWorktreeBranch := ""
	resOriginRootPath := ""
	resActiveTargetPath := ""
	if mount != nil {
		if mount.MountID != "" {
			mountID = mount.MountID
		}
		mountAlias = mount.MountAlias
		mountKind = mount.NormalizedMountKind()
		remoteURL = mount.RemoteURL
		detached := pending.req.Action == contracts.MountRevisionActionDetach
		if !detached {
			activeTargetPath = mount.ActiveTargetPath
			activeWorktreeBranch = mount.ActiveWorktreeBranch
		}
		resOriginRootPath, resActiveTargetPath = redactMountPathsForTool(mount, detached)
	}

	if !alreadyBroadcast {
		isWT := mount != nil && mount.IsWorktree
		if p.noticeBus != nil {
			p.noticeBus.PublishProjectTopologyChangedWithMeta(
				pending.projectID,
				pending.req.Action,
				mountID,
				mountAlias,
				activeTargetPath,
				activeWorktreeBranch,
				layoutMode,
				isWT,
				mountKind,
				remoteURL,
			)
		}
		p.NotifyProjectTopologyChanged(
			pending.projectID,
			formatTopologyUpdateMessage(pending.req.Action, mountAlias, mountID, activeTargetPath, activeWorktreeBranch, layoutMode),
		)
	}

	resPayload := map[string]any{
		"approved":               true,
		"action":                 pending.req.Action,
		"project_id":             pending.projectID,
		"layout_mode":            layoutMode,
		"mount_id":               mountID,
		"mount_alias":            mountAlias,
		"origin_root_path":       resOriginRootPath,
		"active_target_path":     resActiveTargetPath,
		"active_worktree_branch": activeWorktreeBranch,
	}
	if mountKind != "" {
		resPayload["mount_kind"] = mountKind
	}
	if pending.req.Action == contracts.MountRevisionActionAttachTempClone {
		resPayload["remote_url"] = remoteURL
		resPayload["head_commit_sha"] = tempCloneHeadSHA
		resPayload["active_branch"] = tempCloneActiveBranch
		resPayload["insecure_transport"] = tempCloneInsecure
	}
	outBytes, _ := json.Marshal(resPayload)
	pending.resultCh <- ProjectMountToolResult{
		Approved: true,
		Output:   string(outBytes),
	}
	return nil
}

func (p *DaemonCorePool) composeSessionTools(
	ctx context.Context,
	workspaceRoot string,
	pm contracts.ProjectManager,
	subSessionDepth uint32,
) ([]contracts.PluginToolSpec, contracts.PluginToolRuntime) {
	pluginRT := p.pluginRuntime()
	var tools []contracts.PluginToolSpec
	if pluginRT != nil {
		tools, _ = pluginRT.ListAITools(ctx, workspaceRoot)
	}
	if pm != nil {
		tools = append(tools, BuiltinListRegisteredReposToolSpec(), BuiltinProjectMountToolSpec())
	}
	// 仅向 depth == 0 顶层会话注入 SubSession 编排工具；子会话不暴露 spawn_subsession 等编排工具。
	if subSessionDepth == 0 {
		tools = append(tools, BuiltinSubSessionToolSpecs()...)
	}
	if pluginRT == nil && pm == nil && subSessionDepth > 0 {
		return tools, nil
	}
	// 始终通过 projectAwareToolRuntime 包装插件执行链（含子会话），确保 Bamboo 进程内工具调用
	// 与外部 MCP 网关共享同一套静态/动态写操作审批门禁（BUG 0193 P0-1）。
	return tools, &projectAwareToolRuntime{
		pool:            p,
		delegate:        pluginRT,
		hasProjectMgr:   pm != nil,
		subSessionDepth: subSessionDepth,
	}
}

type projectAwareToolRuntime struct {
	pool            *DaemonCorePool
	delegate        contracts.PluginToolRuntime
	hasProjectMgr   bool
	subSessionDepth uint32
}

var (
	_ contracts.PluginToolApprovalChecker = (*projectAwareToolRuntime)(nil)
	_ contracts.PluginToolRichRuntime     = (*projectAwareToolRuntime)(nil)
)

// ToolRequiresApproval 实现 [contracts.PluginToolApprovalChecker]，将审批判定委托给底层插件工具运行时。
func (r *projectAwareToolRuntime) ToolRequiresApproval(ctx context.Context, workspaceRoot, qualifiedName, inputJSON string) bool {
	if r == nil || r.delegate == nil {
		return false
	}
	if checker, ok := r.delegate.(contracts.PluginToolApprovalChecker); ok {
		return checker.ToolRequiresApproval(ctx, workspaceRoot, qualifiedName, inputJSON)
	}
	return false
}

// ListAITools 实现 [contracts.PluginToolRuntime]，聚合插件工具与当前会话可用的虚拟项目/子会话内建工具清单。
func (r *projectAwareToolRuntime) ListAITools(ctx context.Context, workspaceRoot string) ([]contracts.PluginToolSpec, error) {
	var tools []contracts.PluginToolSpec
	if r.delegate != nil {
		var err error
		tools, err = r.delegate.ListAITools(ctx, workspaceRoot)
		if err != nil {
			return nil, err
		}
	}
	if r.hasProjectMgr {
		tools = append(tools, BuiltinListRegisteredReposToolSpec(), BuiltinProjectMountToolSpec())
	}
	if r.subSessionDepth == 0 {
		tools = append(tools, BuiltinSubSessionToolSpecs()...)
	}
	return tools, nil
}

// ExecuteAITool 实现 [contracts.PluginToolRuntime]，分派虚拟项目/子会话内建工具调用或按插件策略执行外置插件工具。
func (r *projectAwareToolRuntime) ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error) {
	switch qualifiedName {
	case ToolNameListRegisteredRepos:
		return r.pool.ExecuteListRegisteredReposTool(ctx, sessionID, inputJSON)
	case ToolNameRequestProjectMount:
		return r.pool.ExecuteProjectMountTool(ctx, sessionID, "", inputJSON)
	case ToolNameSpawnSubSession:
		return r.pool.ExecuteSpawnSubSessionTool(ctx, sessionID, inputJSON)
	case ToolNameListSubSessions:
		return r.pool.ExecuteListSubSessionsTool(ctx, sessionID)
	case ToolNameMessageSubSession:
		return r.pool.ExecuteMessageSubSessionTool(ctx, sessionID, inputJSON)
	case ToolNameCancelSubSession:
		return r.pool.ExecuteCancelSubSessionTool(ctx, sessionID, inputJSON)
	}
	if r.delegate == nil {
		return "", fmt.Errorf("%w: tool %q not found", contracts.ErrNotFound, qualifiedName)
	}
	if strings.HasPrefix(qualifiedName, "plugin__") && r.pool != nil {
		res, _, _, err := r.pool.executePluginToolWithPolicy(ctx, workspaceRoot, sessionID, qualifiedName, inputJSON)
		return res.Output, err
	}
	return r.delegate.ExecuteAITool(ctx, workspaceRoot, sessionID, qualifiedName, inputJSON)
}

// ExecuteAIToolRich 实现 [contracts.PluginToolRichRuntime]，透传 execution_id 并保留强类型时间线动作卡投影（design/0097）。
func (r *projectAwareToolRuntime) ExecuteAIToolRich(ctx context.Context, req contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
	switch req.QualifiedName {
	case ToolNameListRegisteredRepos,
		ToolNameRequestProjectMount,
		ToolNameSpawnSubSession,
		ToolNameListSubSessions,
		ToolNameMessageSubSession,
		ToolNameCancelSubSession:
		out, err := r.ExecuteAITool(ctx, req.WorkspaceRoot, req.SessionID, req.QualifiedName, req.InputJSON)
		return contracts.PluginToolExecResult{Output: out}, err
	}
	if r.delegate == nil {
		return contracts.PluginToolExecResult{}, fmt.Errorf("%w: tool %q not found", contracts.ErrNotFound, req.QualifiedName)
	}
	if strings.HasPrefix(req.QualifiedName, "plugin__") && r.pool != nil {
		res, _, _, err := r.pool.executePluginToolWithPolicyRich(ctx, req)
		return res, err
	}
	if rich, ok := r.delegate.(contracts.PluginToolRichRuntime); ok {
		return rich.ExecuteAIToolRich(ctx, req)
	}
	out, err := r.delegate.ExecuteAITool(ctx, req.WorkspaceRoot, req.SessionID, req.QualifiedName, req.InputJSON)
	return contracts.PluginToolExecResult{Output: out}, err
}
