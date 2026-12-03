package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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

// ProjectMountToolRequest 描述 AI 调用 request_project_mount 时提交的结构化 JSON 入参。
type ProjectMountToolRequest struct {
	Action             string `json:"action"`                         // "attach" | "detach" | "switch_worktree"
	RepoID             string `json:"repo_id,omitempty"`              // attach 时必填，必须命中已登记项目库 registered_repos
	MountID            string `json:"mount_id,omitempty"`             // detach / switch_worktree 时必填
	MountAlias         string `json:"mount_alias,omitempty"`          // 可选挂载别名（<= 32 字符）
	TargetWorktreePath string `json:"target_worktree_path,omitempty"` // switch_worktree 切换至已有 Worktree 的路径
	CreateBranch       string `json:"create_branch,omitempty"`        // switch_worktree 新建 Worktree 的分支名
	BaseRef            string `json:"base_ref,omitempty"`             // switch_worktree 新建 Worktree 的基线引用
	ResetToOrigin      bool   `json:"reset_to_origin,omitempty"`      // switch_worktree 是否回切至主仓 origin_root_path
	Reason             string `json:"reason"`                         // AI 发起本次拓扑变更的原因说明（面向审批卡展示）

	// 以下非白名单路径字段仅用于安全拦截：严禁 AI 通过原始磁盘路径绕过 registered_repos 白名单。
	ForbiddenPath          string `json:"path,omitempty"`
	ForbiddenOriginPath    string `json:"origin_root_path,omitempty"`
	ForbiddenWorkspaceRoot string `json:"workspace_root,omitempty"`
	ForbiddenDirectory     string `json:"directory,omitempty"`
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
		Description:      "Request user approval to attach a registered repository, detach an existing mount, or switch a mounted repository's Git worktree for the current virtual project.",
		RequiresApproval: true,
		InputSchemaJSON:  requestProjectMountSchemaJSON,
	}
}

// SubmitProjectMountApproval 校验 AI 发起的 request_project_mount 入参并强制生成一条 PendingApproval，
// 广播 ApprovalPendingNotice 后立即返回审批记录与结果接收通道。
//
// 安全边界：
//   - attach 必须提供非空且命中 registered_repos 的 repo_id，并拒绝任何试图携带原始磁盘路径绕过项目库的请求；
//   - 任何越权或伪造 repo_id 会立即返回 codes.PermissionDenied，绝不生成 PendingApproval；
//   - 合法请求强制走 PendingApproval 审批闭环，绝不静默执行磁盘投影变更。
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

	projectID, actor, err := p.resolveSessionProjectContext(ctx, sessionID)
	if err != nil {
		return nil, nil, err
	}
	if projectID == "" {
		return nil, nil, status.Error(codes.FailedPrecondition, "session is not bound to a virtual project")
	}

	parsed, repo, targetMount, err := validateProjectMountToolInput(ctx, pm, projectID, inputJSON)
	if err != nil {
		return nil, nil, err
	}

	if strings.TrimSpace(toolCallID) == "" {
		toolCallID = "tc_pm_" + uuid.NewString()
	}
	approvalID := "apr_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()

	displayInputJSON := buildMountApprovalDisplayJSON(parsed, repo, targetMount)
	summaryReason := buildMountApprovalSummary(parsed, repo, targetMount)

	rec := &contracts.ApprovalRecord{
		ApprovalID:      approvalID,
		SessionID:       sessionID,
		ToolCallID:      toolCallID,
		ToolName:        ToolNameRequestProjectMount,
		InputJSON:       displayInputJSON,
		Reason:          summaryReason,
		SupportsRewrite: false,
		Status:          "pending",
		CreatedUnixMs:   nowMs,
	}
	if actor != nil {
		rec.TurnID = actor.ActiveTurnID()
	}

	pending := &pendingProjectMountApproval{
		approvalID: approvalID,
		sessionID:  sessionID,
		projectID:  projectID,
		req:        parsed,
		repo:       repo,
		mount:      targetMount,
		resultCh:   make(chan ProjectMountToolResult, 1),
	}

	p.mountApprovalsMu.Lock()
	p.mountApprovals[approvalID] = pending
	p.mountApprovalsMu.Unlock()

	var regErr error
	if actor != nil {
		regErr = actor.RegisterExternalApproval(ctx, rec)
	} else {
		if p.approvals != nil {
			regErr = p.approvals.Register(ctx, rec)
		}
		if regErr == nil && p.noticeBus != nil {
			p.noticeBus.PublishApprovalPending(&corev1.ApprovalPendingNotice{
				SessionId:  sessionID,
				ApprovalId: approvalID,
				ToolCallId: toolCallID,
				ToolName:   ToolNameRequestProjectMount,
				Summary:    summaryReason,
			})
		}
	}
	if regErr != nil {
		p.mountApprovalsMu.Lock()
		delete(p.mountApprovals, approvalID)
		p.mountApprovalsMu.Unlock()
		return nil, nil, mapDomainError(regErr)
	}

	return rec, pending.resultCh, nil
}

// ExecuteProjectMountTool 同步执行内置受控工具 request_project_mount：
// 先校验入参并生成强制 PendingApproval，再阻塞等待用户裁决或 ctx 取消后返回工具结果。
func (p *DaemonCorePool) ExecuteProjectMountTool(
	ctx context.Context,
	sessionID string,
	toolCallID string,
	inputJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rec, resCh, err := p.SubmitProjectMountApproval(ctx, sessionID, toolCallID, inputJSON)
	if err != nil {
		return "", err
	}

	select {
	case res := <-resCh:
		if res.Err != nil {
			return res.Output, res.Err
		}
		return res.Output, nil
	case <-ctx.Done():
		p.mountApprovalsMu.Lock()
		_, existed := p.mountApprovals[rec.ApprovalID]
		if existed {
			delete(p.mountApprovals, rec.ApprovalID)
		}
		p.mountApprovalsMu.Unlock()
		if existed {
			p.abortPendingExternalApproval(sessionID, rec.ApprovalID, "request_project_mount canceled")
		}
		return "", mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有审批裁决闭环与工具运行时包装
// ==============================

const requestProjectMountSchemaJSON = `{
  "type": "object",
  "required": ["action", "reason"],
  "properties": {
    "action": { "type": "string", "enum": ["attach", "detach", "switch_worktree"] },
    "repo_id": { "type": "string", "description": "Registered repository ID from the project library (required for attach)." },
    "mount_id": { "type": "string", "description": "Target mount ID in the current virtual project (required for detach/switch_worktree)." },
    "mount_alias": { "type": "string", "description": "Optional mount alias (<= 32 chars)." },
    "target_worktree_path": { "type": "string", "description": "Existing Git worktree path for switch_worktree." },
    "create_branch": { "type": "string", "description": "New branch name to create worktree for switch_worktree." },
    "base_ref": { "type": "string", "description": "Optional base ref when creating a new worktree." },
    "reset_to_origin": { "type": "boolean", "description": "Switch mount back to origin_root_path." },
    "reason": { "type": "string", "description": "Clear reason shown to the user on the approval card." }
  },
  "additionalProperties": false
}`

type pendingProjectMountApproval struct {
	approvalID string
	sessionID  string
	projectID  string
	req        ProjectMountToolRequest
	repo       *contracts.RegisteredRepoRecord
	mount      *contracts.ProjectMountRecord
	resultCh   chan ProjectMountToolResult
}

func (p *DaemonCorePool) resolveSessionProjectContext(ctx context.Context, sessionID string) (string, *SessionActor, error) {
	p.mu.RLock()
	actor := p.actors[sessionID]
	opening, isOpening := p.openingSessions[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		return actor.ProjectID(), actor, nil
	}
	if isOpening {
		return opening.projectID, nil, nil
	}
	if p.store == nil {
		return "", nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
	}
	rec, err := p.store.GetSession(ctx, sessionID)
	if err != nil {
		return "", nil, mapDomainError(err)
	}
	return rec.ProjectID, nil, nil
}

func validateProjectMountToolInput(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	inputJSON string,
) (ProjectMountToolRequest, *contracts.RegisteredRepoRecord, *contracts.ProjectMountRecord, error) {
	var req ProjectMountToolRequest
	if err := json.Unmarshal([]byte(inputJSON), &req); err != nil {
		return req, nil, nil, status.Errorf(codes.InvalidArgument, "invalid request_project_mount JSON: %v", err)
	}

	req.Action = strings.ToLower(strings.TrimSpace(req.Action))
	req.RepoID = strings.TrimSpace(req.RepoID)
	req.MountID = strings.TrimSpace(req.MountID)
	req.MountAlias = strings.TrimSpace(req.MountAlias)
	req.TargetWorktreePath = strings.TrimSpace(req.TargetWorktreePath)
	req.CreateBranch = strings.TrimSpace(req.CreateBranch)
	req.BaseRef = strings.TrimSpace(req.BaseRef)
	req.Reason = strings.TrimSpace(req.Reason)

	// 严格阻断 AI 传入未登记磁盘路径企图绕过项目库白名单。
	if strings.TrimSpace(req.ForbiddenPath) != "" ||
		strings.TrimSpace(req.ForbiddenOriginPath) != "" ||
		strings.TrimSpace(req.ForbiddenWorkspaceRoot) != "" ||
		strings.TrimSpace(req.ForbiddenDirectory) != "" {
		return req, nil, nil, status.Errorf(codes.PermissionDenied, "%v: arbitrary unregistered filesystem paths are forbidden; use a registered repo_id", os.ErrPermission)
	}

	switch req.Action {
	case contracts.MountRevisionActionAttach:
		if req.RepoID == "" {
			return req, nil, nil, status.Errorf(codes.PermissionDenied, "%v: repo_id is required and must exist in registered_repos", os.ErrPermission)
		}
		repos, err := pm.ListRegisteredRepos(ctx, "")
		if err != nil {
			return req, nil, nil, mapDomainError(err)
		}
		var matched *contracts.RegisteredRepoRecord
		for _, r := range repos {
			if r != nil && r.RepoID == req.RepoID {
				cp := *r
				matched = &cp
				break
			}
		}
		if matched == nil {
			return req, nil, nil, status.Errorf(codes.PermissionDenied, "%v: repo_id %q is not in registered_repos", os.ErrPermission, req.RepoID)
		}
		return req, matched, nil, nil

	case contracts.MountRevisionActionDetach:
		if req.MountID == "" {
			return req, nil, nil, status.Error(codes.InvalidArgument, "mount_id is required for detach")
		}
		mount, err := findActiveProjectMount(ctx, pm, projectID, req.MountID)
		if err != nil {
			return req, nil, nil, err
		}
		return req, nil, mount, nil

	case contracts.MountRevisionActionSwitchWorktree:
		if req.MountID == "" {
			return req, nil, nil, status.Error(codes.InvalidArgument, "mount_id is required for switch_worktree")
		}
		if !req.ResetToOrigin && req.TargetWorktreePath == "" && req.CreateBranch == "" {
			return req, nil, nil, status.Error(codes.InvalidArgument, "switch_worktree requires target_worktree_path, create_branch, or reset_to_origin=true")
		}
		mount, err := findActiveProjectMount(ctx, pm, projectID, req.MountID)
		if err != nil {
			return req, nil, nil, err
		}
		return req, nil, mount, nil

	default:
		return req, nil, nil, status.Errorf(codes.InvalidArgument, "unsupported request_project_mount action %q", req.Action)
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

func buildMountApprovalDisplayJSON(
	req ProjectMountToolRequest,
	repo *contracts.RegisteredRepoRecord,
	mount *contracts.ProjectMountRecord,
) string {
	payload := map[string]any{
		"action": req.Action,
		"reason": req.Reason,
	}
	if req.RepoID != "" {
		payload["repo_id"] = req.RepoID
	}
	if req.MountID != "" {
		payload["mount_id"] = req.MountID
	}
	if req.MountAlias != "" {
		payload["mount_alias"] = req.MountAlias
	}
	if req.TargetWorktreePath != "" {
		payload["target_worktree_path"] = req.TargetWorktreePath
	}
	if req.CreateBranch != "" {
		payload["create_branch"] = req.CreateBranch
	}
	if req.BaseRef != "" {
		payload["base_ref"] = req.BaseRef
	}
	if req.ResetToOrigin {
		payload["reset_to_origin"] = true
	}
	if repo != nil {
		payload["display_name"] = repo.DisplayName
		payload["origin_root_path"] = repo.OriginRootPath
	}
	if mount != nil {
		payload["mount_alias"] = mount.MountAlias
		payload["origin_root_path"] = mount.OriginRootPath
		payload["active_target_path"] = mount.ActiveTargetPath
		if mount.ActiveWorktreeBranch != "" {
			payload["active_worktree_branch"] = mount.ActiveWorktreeBranch
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func buildMountApprovalSummary(
	req ProjectMountToolRequest,
	repo *contracts.RegisteredRepoRecord,
	mount *contracts.ProjectMountRecord,
) string {
	var base string
	switch req.Action {
	case contracts.MountRevisionActionAttach:
		if repo != nil {
			base = fmt.Sprintf("Attach repository %q (%s)", repo.DisplayName, repo.OriginRootPath)
		} else {
			base = fmt.Sprintf("Attach repository %q", req.RepoID)
		}
	case contracts.MountRevisionActionDetach:
		if mount != nil {
			base = fmt.Sprintf("Detach repository %q (%s)", mount.MountAlias, mount.OriginRootPath)
		} else {
			base = fmt.Sprintf("Detach mount %q", req.MountID)
		}
	case contracts.MountRevisionActionSwitchWorktree:
		label := req.MountID
		if mount != nil && mount.MountAlias != "" {
			label = mount.MountAlias
		}
		switch {
		case req.ResetToOrigin:
			base = fmt.Sprintf("Switch mount %q back to main repository", label)
		case req.CreateBranch != "":
			base = fmt.Sprintf("Switch mount %q to new worktree branch %q", label, req.CreateBranch)
		default:
			base = fmt.Sprintf("Switch mount %q to worktree %q", label, req.TargetWorktreePath)
		}
	default:
		base = fmt.Sprintf("Project mount action %q", req.Action)
	}
	if req.Reason != "" {
		return base + ": " + req.Reason
	}
	return base
}

func (p *DaemonCorePool) resolveProjectMountApproval(
	ctx context.Context,
	approvalID string,
	decision contracts.ApprovalDecision,
) (bool, error) {
	p.mountApprovalsMu.Lock()
	pending, ok := p.mountApprovals[approvalID]
	if ok {
		delete(p.mountApprovals, approvalID)
	}
	p.mountApprovalsMu.Unlock()
	if !ok {
		return false, nil
	}

	if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
		decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
		msg := "request_project_mount denied by user"
		if strings.TrimSpace(decision.Reason) != "" {
			msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(decision.Reason))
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
		return true, nil
	}

	pm := p.projectManager()
	if pm == nil {
		err := status.Error(codes.Unimplemented, "project service unavailable")
		pending.resultCh <- ProjectMountToolResult{Approved: false, Err: err}
		return true, err
	}

	var (
		details *contracts.ProjectDetails
		mount   *contracts.ProjectMountRecord
		execErr error
	)
	switch pending.req.Action {
	case contracts.MountRevisionActionAttach:
		// attach 动作严格只挂载经用户审批确认的已登记仓库主目录，禁止借 TargetWorktreePath 偷换目录。
		details, mount, execErr = pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
			ProjectID:  pending.projectID,
			RepoID:     pending.req.RepoID,
			MountAlias: pending.req.MountAlias,
		})
	case contracts.MountRevisionActionDetach:
		// 仅豁免当前正暂停等待审批结果的发起会话自身，若项目内存在其他活跃写 Turn 仍返回 FAILED_PRECONDITION。
		if active, otherTurnID := p.hasOtherActiveWriteOnProject(pending.projectID, pending.sessionID); active {
			execErr = fmt.Errorf("%w: another active turn (%s) is writing to project %q", contracts.ErrPreconditionFailed, otherTurnID, pending.projectID)
			break
		}
		details, execErr = pm.DetachProjectMount(ctx, pending.projectID, pending.req.MountID, true)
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
		mapped := mapDomainError(execErr)
		pending.resultCh <- ProjectMountToolResult{
			Approved: true,
			Err:      mapped,
		}
		return true, mapped
	}

	layoutMode := ""
	if details != nil && details.Project != nil {
		layoutMode = details.Project.LayoutMode
	}
	mountID := pending.req.MountID
	mountAlias := ""
	originRootPath := ""
	activeTargetPath := ""
	activeWorktreeBranch := ""
	if mount != nil {
		if mount.MountID != "" {
			mountID = mount.MountID
		}
		mountAlias = mount.MountAlias
		originRootPath = mount.OriginRootPath
		if pending.req.Action != contracts.MountRevisionActionDetach {
			activeTargetPath = mount.ActiveTargetPath
			activeWorktreeBranch = mount.ActiveWorktreeBranch
		}
	}

	if p.noticeBus != nil {
		p.noticeBus.PublishProjectTopologyChanged(
			pending.projectID,
			pending.req.Action,
			mountID,
			mountAlias,
			activeTargetPath,
			activeWorktreeBranch,
			layoutMode,
		)
	}
	p.NotifyProjectTopologyChanged(
		pending.projectID,
		formatTopologyUpdateMessage(pending.req.Action, mountAlias, mountID, activeTargetPath, activeWorktreeBranch, layoutMode),
	)

	resPayload := map[string]any{
		"approved":               true,
		"action":                 pending.req.Action,
		"project_id":             pending.projectID,
		"layout_mode":            layoutMode,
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
	return true, nil
}

func (p *DaemonCorePool) cancelSessionMountApprovals(sessionID string) {
	p.mountApprovalsMu.Lock()
	var cancelled []*pendingProjectMountApproval
	for id, pending := range p.mountApprovals {
		if pending.sessionID == sessionID {
			cancelled = append(cancelled, pending)
			delete(p.mountApprovals, id)
		}
	}
	p.mountApprovalsMu.Unlock()

	for _, pending := range cancelled {
		select {
		case pending.resultCh <- ProjectMountToolResult{
			Approved: false,
			Err:      status.Error(codes.Canceled, "session deleted"),
		}:
		default:
		}
	}
}

func (p *DaemonCorePool) cancelAllPendingMountApprovals() {
	p.mountApprovalsMu.Lock()
	cancelled := make([]*pendingProjectMountApproval, 0, len(p.mountApprovals))
	for id, pending := range p.mountApprovals {
		cancelled = append(cancelled, pending)
		delete(p.mountApprovals, id)
	}
	p.mountApprovalsMu.Unlock()

	for _, pending := range cancelled {
		select {
		case pending.resultCh <- ProjectMountToolResult{
			Approved: false,
			Err:      status.Error(codes.Unavailable, "daemon shutting down"),
		}:
		default:
		}
	}
}

func (p *DaemonCorePool) composeSessionTools(
	ctx context.Context,
	workspaceRoot string,
	pm contracts.ProjectManager,
) ([]contracts.PluginToolSpec, contracts.PluginToolRuntime) {
	pluginRT := p.pluginRuntime()
	var tools []contracts.PluginToolSpec
	if pluginRT != nil {
		tools, _ = pluginRT.ListAITools(ctx, workspaceRoot)
	}
	if pm == nil {
		return tools, pluginRT
	}
	tools = append(tools, BuiltinProjectMountToolSpec())
	return tools, &projectAwareToolRuntime{
		pool:     p,
		delegate: pluginRT,
	}
}

type projectAwareToolRuntime struct {
	pool     *DaemonCorePool
	delegate contracts.PluginToolRuntime
}

func (r *projectAwareToolRuntime) ListAITools(ctx context.Context, workspaceRoot string) ([]contracts.PluginToolSpec, error) {
	var tools []contracts.PluginToolSpec
	if r.delegate != nil {
		var err error
		tools, err = r.delegate.ListAITools(ctx, workspaceRoot)
		if err != nil {
			return nil, err
		}
	}
	tools = append(tools, BuiltinProjectMountToolSpec())
	return tools, nil
}

func (r *projectAwareToolRuntime) ExecuteAITool(ctx context.Context, workspaceRoot, sessionID, qualifiedName, inputJSON string) (string, error) {
	if qualifiedName == ToolNameRequestProjectMount {
		return r.pool.ExecuteProjectMountTool(ctx, sessionID, "", inputJSON)
	}
	if r.delegate == nil {
		return "", fmt.Errorf("%w: tool %q not found", contracts.ErrNotFound, qualifiedName)
	}
	return r.delegate.ExecuteAITool(ctx, workspaceRoot, sessionID, qualifiedName, inputJSON)
}
