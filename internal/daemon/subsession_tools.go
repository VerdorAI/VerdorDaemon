package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出单层 SubSession 内置编排工具常量与规格
// ==============================

// 面向顶层会话（subsession_depth == 0）暴露的内置 SubSession 编排工具名称。
// 所有子会话（subsession_depth >= 1）在网关工具过滤与服务端执行层均被双重禁止访问这些工具。
const (
	ToolNameSpawnSubSession   = "spawn_subsession"
	ToolNameListSubSessions   = "list_subsessions"
	ToolNameMessageSubSession = "message_subsession"
	ToolNameCancelSubSession  = "cancel_subsession"
)

// BuiltinSubSessionToolSpecs 返回内置 SubSession 编排工具的插件兼容定义（仅向顶层会话注入）。
func BuiltinSubSessionToolSpecs() []contracts.PluginToolSpec {
	return []contracts.PluginToolSpec{
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameListAvailableProviders,
			QualifiedName:    ToolNameListAvailableProviders,
			Description:      "Discover ready heterogeneous Agent providers (Bamboo model providers and installed authenticated external harnesses) along with their available models and reasoning efforts.",
			RequiresApproval: false,
			InputSchemaJSON:  listAvailableProvidersSchemaJSON,
		},
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameSpawnSubSession,
			QualifiedName:    ToolNameSpawnSubSession,
			Description:      "Spawn a single-layer AI-managed Verdor SubSession (supports heterogeneous cross-provider routing) with an isolated virtual project and start its first turn.",
			RequiresApproval: false,
			InputSchemaJSON:  spawnSubSessionSchemaJSON,
		},
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameCreateNewSession,
			QualifiedName:    ToolNameCreateNewSession,
			Description:      "Create an independent top-level NewSession in the sidebar (background startup without stealing user focus, optionally runs first turn then hands over control to the user).",
			RequiresApproval: false,
			InputSchemaJSON:  createNewSessionSchemaJSON,
		},
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameListSubSessions,
			QualifiedName:    ToolNameListSubSessions,
			Description:      "List all direct SubSessions spawned by the current top-level session, including their provider, control mode, state, mounted repositories, and latest outcome summary.",
			RequiresApproval: false,
			InputSchemaJSON:  listSubSessionsSchemaJSON,
		},
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameReadSubSession,
			QualifiedName:    ToolNameReadSubSession,
			Description:      "Read a direct SubSession's latest full assistant conclusion, trimmed recent messages, control mode, and uncommitted changed files summary.",
			RequiresApproval: false,
			InputSchemaJSON:  readSubSessionSchemaJSON,
		},
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameWaitSubSessions,
			QualifiedName:    ToolNameWaitSubSessions,
			Description:      "Block without polling until any or all target direct SubSessions reach a terminal state, waiting_approval, or user_taken_over.",
			RequiresApproval: false,
			InputSchemaJSON:  waitSubSessionsSchemaJSON,
		},
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameMessageSubSession,
			QualifiedName:    ToolNameMessageSubSession,
			Description:      "Send a follow-up message or new turn prompt to a direct AI-managed SubSession (defers safely if user temporarily took over control).",
			RequiresApproval: false,
			InputSchemaJSON:  messageSubSessionSchemaJSON,
		},
		{
			PluginID:         "verdor_builtin",
			ToolName:         ToolNameCancelSubSession,
			QualifiedName:    ToolNameCancelSubSession,
			Description:      "Cancel a direct AI-managed SubSession's active turn, clear its pending approvals, and mark it cancelled.",
			RequiresApproval: false,
			InputSchemaJSON:  cancelSubSessionSchemaJSON,
		},
	}
}

// BuiltinSubSessionMCPToolDefs 返回经由 verdor-mcp-bridge 暴露的 4 个内置编排工具定义。
func BuiltinSubSessionMCPToolDefs() []contracts.MCPToolDefinition {
	specs := BuiltinSubSessionToolSpecs()
	out := make([]contracts.MCPToolDefinition, 0, len(specs))
	for _, s := range specs {
		out = append(out, contracts.MCPToolDefinition{
			Name:             s.ToolName,
			Description:      s.Description,
			InputSchemaJSON:  s.InputSchemaJSON,
			RequiresApproval: false,
			Source:           "builtin",
		})
	}
	return out
}

// SuppressedEcosystemForSession 返回指定会话在 passthrough 模式下应自动抑制的同生态标识（"claude_code" | "codex"），
// 避免外部 CLI 原生读取自身配置的同时又通过 verdor-mcp-bridge / ProjectSessionSkills 重复加载同一能力（design/0087）。
// 当会话运行于 verdor_managed 模式或无法确定会话引擎时返回空串。
func (p *DaemonCorePool) SuppressedEcosystemForSession(ctx context.Context, sessionID string) string {
	if p == nil {
		return ""
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return ""
	}
	var (
		kind       corev1.HarnessKind
		providerID string
		found      bool
	)
	p.mu.RLock()
	opening, hasOpening := p.openingSessions[sessionID]
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if hasOpening {
		kind = opening.harnessKind
		providerID = opening.providerID
		found = true
	} else if actor != nil {
		kind = actor.HarnessKind()
		providerID = actor.ProviderID()
		found = true
	} else if p.store != nil {
		if rec, err := p.store.GetSession(ctx, sessionID); err == nil && rec != nil {
			kind = rec.HarnessKind
			providerID = rec.ProviderID
			found = true
		}
	}
	if !found {
		return ""
	}
	if p.resolveHarnessIsolationMode(ctx, kind, providerID) != contracts.HarnessIsolationModePassthrough {
		return ""
	}
	normPID := strings.ToLower(strings.TrimSpace(providerID))
	switch {
	case kind == corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE || normPID == "claude-code" || normPID == "claude_code":
		return contracts.OriginEcosystemClaudeCode
	case kind == corev1.HarnessKind_HARNESS_KIND_CODEX || normPID == "codex":
		return contracts.OriginEcosystemCodex
	default:
		return ""
	}
}

// MCPToolFilter 返回面向 `verdor-mcp-bridge` 的会话深度与隔离模式动态工具过滤钩子（依据 design/0017、design/0020 与 design/0087）。
//
// 规则：
//   - 顶层会话（subsession_depth == 0 且 parent_session_id == ""）：完整保留全部托管工具；
//   - 子会话（subsession_depth >= 1 或 parent_session_id != ""）及无法识别的会话（Fail-Closed）：
//     自动过滤隐藏并在 tools/call 阶段拦截 spawn_subsession、message_subsession、cancel_subsession、list_subsessions；
//   - 透传模式（passthrough）：自动抑制与会话引擎同生态的只读外部自动发现 MCP 工具，保留跨生态与 Verdor 托管能力。
func (p *DaemonCorePool) MCPToolFilter() contracts.MCPToolFilterFunc {
	return func(ctx context.Context, sessionID string, tools []contracts.MCPToolDefinition) []contracts.MCPToolDefinition {
		if len(tools) == 0 {
			return tools
		}
		parentID, depth, found := p.resolveSessionLineage(ctx, sessionID)
		isTopLevel := found && depth == 0 && parentID == ""
		isAutoOrigin := p.IsAutomationOriginatedSession(ctx, sessionID)
		suppressedEco := p.SuppressedEcosystemForSession(ctx, sessionID)
		if isTopLevel && !isAutoOrigin && suppressedEco == "" {
			return tools
		}
		filtered := make([]contracts.MCPToolDefinition, 0, len(tools))
		for _, t := range tools {
			if !isTopLevel {
				if isSubSessionOrchestrationTool(t.Name) || isSessionArchiveTool(t.Name) || isComputerToolName(t.Name) || isAutomationWriteOrRunToolName(t.Name) {
					continue
				}
			}
			if isAutoOrigin {
				if isSessionArchiveTool(t.Name) || isComputerToolName(t.Name) || isBrowserToolName(t.Name) || isAutomationWriteOrRunToolName(t.Name) {
					continue
				}
			}
			if suppressedEco != "" && t.ReadonlyExternal && strings.EqualFold(strings.TrimSpace(t.OriginEcosystem), suppressedEco) {
				continue
			}
			filtered = append(filtered, t)
		}
		return filtered
	}
}

// ==============================
// 导出 4 个内置编排工具执行器
// ==============================

type spawnSubSessionToolArgs struct {
	Title            string            `json:"title,omitempty"`
	Prompt           string            `json:"prompt"`
	RepoIDs          []string          `json:"repo_ids,omitempty"`
	IsolatedWorktree bool              `json:"isolated_worktree,omitempty"`
	HarnessKind      string            `json:"harness_kind,omitempty"`
	ProviderID       string            `json:"provider_id,omitempty"`
	ModelProvider    string            `json:"model_provider,omitempty"`
	ModelID          string            `json:"model_id,omitempty"`
	HarnessOptions   map[string]string `json:"harness_options,omitempty"`
	SpawnPurpose     string            `json:"spawn_purpose,omitempty"`
}

type messageSubSessionToolArgs struct {
	SubSessionID string `json:"subsession_id"`
	Message      string `json:"message"`
}

type cancelSubSessionToolArgs struct {
	SubSessionID string `json:"subsession_id"`
	Reason       string `json:"reason,omitempty"`
}

// ExecuteSpawnSubSessionTool 在已鉴权的顶层父会话上下文中派生单个 SubSession 并启动首轮 Turn。
//
// 双重防线与三段策略：
//   - 服务端二次校验调用者 SubSessionDepth == 0（子会话调用直接返回 ErrPreconditionFailed）；
//   - repo_ids 为空时立即创建 0 挂载空沙盒并启动首轮 Turn；
//   - repo_ids 全落父 ActiveRepos 内时默许放行（支持 isolated_worktree=true 默许建隔离 Worktree）；
//   - repo_ids 含未登记路径立即返回 PermissionDenied（零审批卡）；
//   - repo_ids 含超出父范围但已登记在 registered_repos 的仓库时，挂起 expands_parent_scope=true 审批，
//     批准后执行 ScopeArbiter.ExecuteSyncExpand 父子同开再启动子会话首轮 Turn。
func (p *DaemonCorePool) ExecuteSpawnSubSessionTool(
	ctx context.Context,
	callerSessionID string,
	argsJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callerRec, err := p.requireTopLevelCaller(ctx, callerSessionID)
	if err != nil {
		return "", err
	}

	var args spawnSubSessionToolArgs
	if strings.TrimSpace(argsJSON) != "" {
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return "", status.Errorf(codes.InvalidArgument, "invalid spawn_subsession JSON: %v", err)
		}
	}
	args.Title = strings.TrimSpace(args.Title)
	args.Prompt = strings.TrimSpace(args.Prompt)
	args.SpawnPurpose = strings.TrimSpace(args.SpawnPurpose)
	if args.Prompt == "" {
		return "", status.Error(codes.InvalidArgument, "prompt is required for spawn_subsession")
	}
	if args.SpawnPurpose == "" {
		if args.Title != "" {
			args.SpawnPurpose = args.Title
		} else {
			args.SpawnPurpose = singleLineSummary(args.Prompt)
		}
	}

	activeCount, err := p.countActiveChildSessions(ctx, callerRec.SessionID)
	if err != nil {
		return "", mapDomainError(err)
	}
	if int(activeCount) >= p.maxSubSessionsLimit() {
		return "", status.Errorf(
			codes.ResourceExhausted,
			"parent session %q reached maximum concurrent active subsessions limit (%d)",
			callerRec.SessionID,
			p.maxSubSessionsLimit(),
		)
	}

	repoIDs := utility.UniqueTrimmed(args.RepoIDs...)
	pm := p.projectManager()

	// 1. 0 挂载快速路径。
	if len(repoIDs) == 0 || pm == nil {
		return p.finalizeSpawnSubSession(ctx, callerRec, args, nil, nil)
	}

	// 2. 逐项评估每个 repo_id：区分未登记拒绝、父范围内默许、越界需审批三段。
	// 若请求 isolated_worktree=true，预先以受控 verdor/sub-* 预览分支名参与额度评估，提前拦截配额满仓。
	var (
		inScopeRepos    []string
		outOfScopeRepos []string
		branchHints     = make(map[string]string)
	)
	previewBranch := ""
	if args.IsolatedWorktree {
		previewBranch = subSessionWorktreeBranchPrefix + uuid.NewString()[:8]
	}
	for _, repoID := range repoIDs {
		decision, evalErr := p.evaluateRepoAgainstParent(ctx, pm, callerRec, "", "", repoID, previewBranch, "")
		if evalErr != nil {
			return "", evalErr
		}
		switch decision.Kind {
		case contracts.ScopeDecisionDenied:
			reason := strings.TrimSpace(decision.Reason)
			if reason == "" {
				reason = fmt.Sprintf("repo_id %q is not allowed (must exist in registered_repos)", repoID)
			}
			return "", status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)
		case contracts.ScopeDecisionAutoAllow:
			inScopeRepos = append(inScopeRepos, repoID)
			if decision.ResolvedWorktreeBranch != "" {
				branchHints[repoID] = decision.ResolvedWorktreeBranch
			}
		case contracts.ScopeDecisionNeedsApproval:
			outOfScopeRepos = append(outOfScopeRepos, repoID)
			if decision.ResolvedWorktreeBranch != "" {
				branchHints[repoID] = decision.ResolvedWorktreeBranch
			}
		default:
			return "", status.Errorf(codes.PermissionDenied, "%v: unsupported scope decision %q", os.ErrPermission, decision.Kind)
		}
	}

	// 3. 全部在父 ActiveRepos 范围内：免审批直接创建并启动首轮 Turn。
	if len(outOfScopeRepos) == 0 {
		return p.finalizeSpawnSubSession(ctx, callerRec, args, inScopeRepos, branchHints)
	}

	// 4. 含越界仓库：在父会话挂起 expands_parent_scope=true 审批，批准后执行父子同开再启动子会话。
	return p.executeSpawnSubSessionWithApproval(ctx, callerRec, args, inScopeRepos, outOfScopeRepos, branchHints)
}

// ExecuteListSubSessionsTool 列举当前顶层会话派生出的全部直属子会话及其挂载和终态摘要。
func (p *DaemonCorePool) ExecuteListSubSessionsTool(ctx context.Context, callerSessionID string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callerRec, err := p.requireTopLevelCaller(ctx, callerSessionID)
	if err != nil {
		return "", err
	}

	children := p.listDirectChildSessions(ctx, callerRec.SessionID)
	pm := p.projectManager()

	type mountView struct {
		MountID              string `json:"mount_id"`
		RepoID               string `json:"repo_id,omitempty"`
		MountAlias           string `json:"mount_alias"`
		OriginRootPath       string `json:"origin_root_path"`
		ActiveTargetPath     string `json:"active_target_path"`
		ActiveWorktreeBranch string `json:"active_worktree_branch,omitempty"`
		IsWorktree           bool   `json:"is_worktree"`
	}
	type itemView struct {
		SubSessionID        string      `json:"subsession_id"`
		Title               string      `json:"title"`
		State               string      `json:"state"`
		HarnessKind         string      `json:"harness_kind"`
		ProviderID          string      `json:"provider_id"`
		ModelProvider       string      `json:"model_provider,omitempty"`
		ModelID             string      `json:"model_id,omitempty"`
		ControlMode         string      `json:"control_mode"`
		HasUserIntervention bool        `json:"has_user_intervention"`
		SpawnPurpose        string      `json:"spawn_purpose,omitempty"`
		ProjectID           string      `json:"project_id,omitempty"`
		MountedRepos        []mountView `json:"mounted_repos"`
		ResultSummary       string      `json:"result_summary,omitempty"`
		CreatedUnixMs       int64       `json:"created_unix_ms"`
		UpdatedUnixMs       int64       `json:"updated_unix_ms"`
	}

	items := make([]itemView, 0, len(children))
	for _, child := range children {
		if child == nil {
			continue
		}
		mounts := make([]mountView, 0)
		if pm != nil && child.ProjectID != "" {
			if details, derr := pm.GetProject(ctx, child.ProjectID); derr == nil && details != nil {
				for _, m := range details.Mounts {
					if m == nil || m.Status == contracts.MountStatusDetached {
						continue
					}
					mounts = append(mounts, mountView{
						MountID:              m.MountID,
						RepoID:               m.RepoID,
						MountAlias:           m.MountAlias,
						OriginRootPath:       m.OriginRootPath,
						ActiveTargetPath:     m.ActiveTargetPath,
						ActiveWorktreeBranch: m.ActiveWorktreeBranch,
						IsWorktree:           m.IsWorktree,
					})
				}
			}
		}
		state := child.SubSessionState
		if liveState, ok := p.liveActorSubSessionState(child.SessionID); ok && liveState != "" {
			state = liveState
		}
		controlMode := p.liveActorControlMode(ctx, child.SessionID, child)
		summary := p.getSubSessionSummary(child.SessionID)
		hasIntervention := controlMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER || child.TakeoverStartSeq > 0
		items = append(items, itemView{
			SubSessionID:        child.SessionID,
			Title:               child.Title,
			State:               state,
			HarnessKind:         harnessKindToShortName(child.HarnessKind),
			ProviderID:          contracts.ResolveEffectiveProviderID(child.ProviderID, child.HarnessKind),
			ModelProvider:       child.ModelProvider,
			ModelID:             child.ModelID,
			ControlMode:         contracts.SessionControlModeString(controlMode),
			HasUserIntervention: hasIntervention,
			SpawnPurpose:        child.SpawnPurpose,
			ProjectID:           child.ProjectID,
			MountedRepos:        mounts,
			ResultSummary:       summary.Summary,
			CreatedUnixMs:       child.CreatedUnixMs,
			UpdatedUnixMs:       child.UpdatedUnixMs,
		})
	}

	outBytes, err := json.Marshal(map[string]any{
		"parent_session_id": callerRec.SessionID,
		"subsessions":       items,
		"total":             len(items),
	})
	if err != nil {
		return "", err
	}
	return string(outBytes), nil
}

// ExecuteMessageSubSessionTool 向当前顶层会话的指定直属子会话投递新 Turn 或 FollowUp。
func (p *DaemonCorePool) ExecuteMessageSubSessionTool(
	ctx context.Context,
	callerSessionID string,
	argsJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callerRec, err := p.requireTopLevelCaller(ctx, callerSessionID)
	if err != nil {
		return "", err
	}

	var args messageSubSessionToolArgs
	if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid message_subsession JSON: %v", err)
	}
	args.SubSessionID = strings.TrimSpace(args.SubSessionID)
	args.Message = strings.TrimSpace(args.Message)
	if args.SubSessionID == "" || args.Message == "" {
		return "", status.Error(codes.InvalidArgument, "subsession_id and message are required")
	}

	childRec, err := p.requireOwnedSubSession(ctx, callerRec.SessionID, args.SubSessionID)
	if err != nil {
		return "", err
	}

	actor, err := p.getOrRestoreActorWithMode(ctx, childRec.SessionID, restoreDormant)
	if err != nil {
		return "", err
	}

	// 双向防抢话：用户临时接管期间不抛错也不强插消息，返回结构化 deferred_user_taken_over。
	if actor.ControlMode() == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER {
		outBytes, _ := json.Marshal(map[string]any{
			"subsession_id": childRec.SessionID,
			"delivered":     false,
			"status":        "deferred_user_taken_over",
			"control_mode":  "user_taken_over",
			"message":       "user temporarily took over this subsession; wait until user releases control back to AI",
		})
		return string(outBytes), nil
	}

	// 若目标子会话当前处于终态（completed/failed/cancelled），通过 message_subsession 重新激活前
	// 必须与 CreateSession 共用单父并发配额预留表，严防绕过 8 个活跃子会话上限。
	curState := actor.SubSessionState()
	if curState == "" {
		curState = childRec.SubSessionState
	}
	if curState != contracts.SubSessionStateRunning && curState != contracts.SubSessionStateWaitingApproval {
		releaseSlot, slotErr := p.reserveChildSlot(ctx, callerRec.SessionID)
		if slotErr != nil {
			return "", slotErr
		}
		defer releaseSlot()
	}

	internalClient := ClientIdentity{
		Kind:              "parent_mcp",
		ID:                "verdor_parent_mcp:" + callerRec.SessionID,
		InternalParentMCP: true,
	}

	var (
		resp *corev1.SendSessionCommandResponse
		mode string
	)
	if target := actor.ActiveTurnID(); target != "" {
		mode = "follow_up"
		resp, err = p.sendSessionCommandAs(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   childRec.SessionID,
			ClientCmdId: "sub_followup_" + uuid.NewString(),
			Command: &corev1.SendSessionCommandRequest_FollowUp{
				FollowUp: &corev1.FollowUpCommand{Text: args.Message, ExpectedTurnId: target},
			},
		}, internalClient)
	} else {
		mode = "submit_turn"
		resp, err = p.sendSessionCommandAs(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   childRec.SessionID,
			ClientCmdId: "sub_turn_" + uuid.NewString(),
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{
				SubmitTurn: &corev1.SubmitTurnCommand{Prompt: args.Message},
			},
		}, internalClient)
	}
	if err != nil {
		return "", err
	}

	outBytes, _ := json.Marshal(map[string]any{
		"subsession_id": childRec.SessionID,
		"delivered":     true,
		"mode":          mode,
		"turn_id":       resp.GetTurnId(),
		"status":        resp.GetStatus().String(),
		"control_mode":  contracts.SessionControlModeString(actor.ControlMode()),
	})
	return string(outBytes), nil
}

// ExecuteCancelSubSessionTool 校验直属父子归属后中止目标子会话当前 Turn 并将其置为 cancelled。
func (p *DaemonCorePool) ExecuteCancelSubSessionTool(
	ctx context.Context,
	callerSessionID string,
	argsJSON string,
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callerRec, err := p.requireTopLevelCaller(ctx, callerSessionID)
	if err != nil {
		return "", err
	}

	var args cancelSubSessionToolArgs
	if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
		return "", status.Errorf(codes.InvalidArgument, "invalid cancel_subsession JSON: %v", err)
	}
	args.SubSessionID = strings.TrimSpace(args.SubSessionID)
	args.Reason = strings.TrimSpace(args.Reason)
	if args.SubSessionID == "" {
		return "", status.Error(codes.InvalidArgument, "subsession_id is required")
	}

	childRec, err := p.requireOwnedSubSession(ctx, callerRec.SessionID, args.SubSessionID)
	if err != nil {
		return "", err
	}

	// 禁止父 AI 强杀用户正在亲自临时接管操作中的子会话。
	if p.liveActorControlMode(ctx, childRec.SessionID, childRec) == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER {
		return "", status.Errorf(
			codes.FailedPrecondition,
			"subsession %q is currently taken over by the user and cannot be cancelled by parent AI",
			childRec.SessionID,
		)
	}

	reason := args.Reason
	if reason == "" {
		reason = "cancelled by parent session"
	}

	internalClient := ClientIdentity{
		Kind:              "parent_mcp",
		ID:                "verdor_parent_mcp:" + callerRec.SessionID,
		InternalParentMCP: true,
	}

	p.mu.RLock()
	actor := p.actors[childRec.SessionID]
	p.mu.RUnlock()
	if actor != nil {
		if actor.ActiveTurnID() != "" {
			_, _ = p.sendSessionCommandAs(ctx, &corev1.SendSessionCommandRequest{
				SessionId:   childRec.SessionID,
				ClientCmdId: "sub_cancel_" + uuid.NewString(),
				Command: &corev1.SendSessionCommandRequest_Interrupt{
					Interrupt: &corev1.InterruptCommand{Reason: reason},
				},
			}, internalClient)
		}
		_, _ = actor.SyncSubSessionState(ctx, "", contracts.SubSessionStateCancelled)
	}

	// 统一幂等终结该子会话在 SQLite/Broker 与内存等待器中的全部挂起审批，并同步向父子会话清卡。
	p.cancelAllSessionPendingApprovals(ctx, childRec.SessionID, reason)

	if p.store != nil {
		_ = p.store.UpdateSessionSubSessionState(ctx, childRec.SessionID, contracts.SubSessionStateCancelled)
	}
	p.recordSubSessionSummary(childRec.SessionID, contracts.SubSessionStateCancelled, reason)
	p.notifySubSessionWake()

	if p.noticeBus != nil {
		p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
			SessionId:       childRec.SessionID,
			ParentSessionId: callerRec.SessionID,
			Action:          "cancelled",
			SubsessionState: contracts.SubSessionStateCancelled,
			Title:           childRec.Title,
			ControlMode:     p.liveActorControlMode(ctx, childRec.SessionID, childRec),
			HarnessKind:     childRec.HarnessKind,
			ModelId:         childRec.ModelID,
		})
	}

	outBytes, _ := json.Marshal(map[string]any{
		"subsession_id": childRec.SessionID,
		"state":         contracts.SubSessionStateCancelled,
		"cancelled":     true,
		"reason":        reason,
	})
	return string(outBytes), nil
}

// ==============================
// 父会话卸载仓库级联摘除共享入口
// ==============================

// DetachProjectMountWithCascade 从虚拟项目卸载指定挂载；若目标项目绑定有顶层父会话且存在活跃子会话，
// 并且池已配置 [contracts.ScopeArbiter]，则自动执行写锁保护与「先子后父」级联摘除，
// 并分别热刷受影响的父子活 ACP 会话沙盒路径、Skill 缓存与拓扑变更通知。
func (p *DaemonCorePool) DetachProjectMountWithCascade(
	ctx context.Context,
	projectID string,
	mountID string,
	excludeSessionID string,
	force bool,
) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, []string, error) {
	return p.DetachProjectMountWithCascadeOptions(ctx, projectID, mountID, excludeSessionID, force, false)
}

// DetachProjectMountWithCascadeOptions 在 [DaemonCorePool.DetachProjectMountWithCascade] 基础上
// 额外透传独立的临时克隆脏数据确认位（confirmDiscardTempClone），严禁将 force 与丢码确认混用（design/0105 §2.1）。
func (p *DaemonCorePool) DetachProjectMountWithCascadeOptions(
	ctx context.Context,
	projectID string,
	mountID string,
	excludeSessionID string,
	force bool,
	confirmDiscardTempClone bool,
) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, []string, error) {
	pm := p.projectManager()
	if pm == nil {
		return nil, nil, nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	projectID = strings.TrimSpace(projectID)
	mountID = strings.TrimSpace(mountID)
	if projectID == "" || mountID == "" {
		return nil, nil, nil, status.Error(codes.InvalidArgument, "project_id and mount_id are required")
	}

	var targetMount *contracts.ProjectMountRecord
	sameRepoActiveCount := 0
	if prev, err := pm.GetProject(ctx, projectID); err == nil && prev != nil {
		for _, m := range prev.Mounts {
			if m != nil && m.MountID == mountID {
				cp := *m
				targetMount = &cp
				break
			}
		}
		if targetMount != nil {
			targetRepoID := strings.TrimSpace(targetMount.RepoID)
			targetOriginKey := project.NormalizePathKey(targetMount.OriginRootPath)
			for _, m := range prev.Mounts {
				if m == nil || m.Status == contracts.MountStatusDetached {
					continue
				}
				if (targetRepoID != "" && strings.TrimSpace(m.RepoID) == targetRepoID) ||
					(targetOriginKey != "" && project.NormalizePathKey(m.OriginRootPath) == targetOriginKey) {
					sameRepoActiveCount++
				}
			}
		}
	}

	childProjectIDs := p.collectChildProjectIDsForParentProject(ctx, projectID)
	arbiter := p.ScopeArbiter()

	// 解析目标仓库身份：若旧单仓父挂载 RepoID == ""，按规范化 OriginRootPath 从项目库补齐 RepoID，
	// 未命中白名单时退化传 OriginRootPath，确保旧单仓父卸载 100% 触发级联撤权。
	// 若父项目同时挂载了该仓库的多个工作树/主目录（sameRepoActiveCount > 1），卸载单个 mountID 后父项目仍持有该仓库授权，
	// 仅精确摘除目标 mountID，避免误删同仓其他挂载及子会话授权。
	// temp_clone 挂载严格归属顶层会话私有，绝不向子会话继承，因此不走子会话级联撤权路径。
	cascadeRepoKey := ""
	if targetMount != nil && !targetMount.IsTempClone() && sameRepoActiveCount <= 1 {
		cascadeRepoKey = strings.TrimSpace(targetMount.RepoID)
		if cascadeRepoKey == "" && strings.TrimSpace(targetMount.OriginRootPath) != "" {
			if resolvedID := p.resolveRepoIDByOriginPath(ctx, pm, targetMount.OriginRootPath); resolvedID != "" {
				cascadeRepoKey = resolvedID
			} else {
				cascadeRepoKey = strings.TrimSpace(targetMount.OriginRootPath)
			}
		}
	}

	if len(childProjectIDs) > 0 && arbiter != nil && targetMount != nil && cascadeRepoKey != "" {
		// 仅筛选实际挂载了目标仓库的子项目检查活跃写锁，无关的 0 挂载或其他仓子会话运行中不阻拦父卸载。
		affectedChildProjectIDs := p.filterChildProjectsHoldingMount(ctx, pm, childProjectIDs, cascadeRepoKey, targetMount.OriginRootPath)

		// 遵守 incidents/0003：未设 force 时仅豁免 excludeSessionID 自身，若父项目有其他活跃写 Turn 或任一相关子会话正在写入则拒绝。
		if !force {
			if excludeSessionID != "" {
				if active, otherTurnID := p.hasOtherActiveWriteOnProject(projectID, excludeSessionID); active {
					return nil, targetMount, nil, status.Errorf(codes.FailedPrecondition, "another active turn (%s) is writing to parent project %q", otherTurnID, projectID)
				}
			} else {
				if active, turnID, _ := p.HasActiveWriteOnProject(ctx, projectID, mountID); active {
					return nil, targetMount, nil, status.Errorf(codes.FailedPrecondition, "active turn (%s) is writing to parent project %q", turnID, projectID)
				}
			}
			for _, childProjID := range affectedChildProjectIDs {
				if active, turnID, _ := p.HasActiveWriteOnProject(ctx, childProjID, ""); active {
					return nil, targetMount, nil, status.Errorf(codes.FailedPrecondition, "active subsession turn (%s) is writing to child project %q; wait or cancel subsession, or pass force=true", turnID, childProjID)
				}
			}
		}

		// 若 excludeSessionID 非空且上方已经完成精确的排他写锁检查，传 force=true 给底层以防发起会话自身误触全局写锁。
		effectiveForce := force || excludeSessionID != ""
		cascadeRes, err := arbiter.CascadeDetachFromChildren(ctx, projectID, childProjectIDs, cascadeRepoKey, effectiveForce)

		// 即使级联卸载中途失败，只要 cascadeRes 非空，仍须先对所有已实际摘除的父/子项目执行
		// ACP allowedPaths 热刷、Skill 缓存失效与拓扑广播，再向上返回错误。
		var detachedChildren []string
		if cascadeRes != nil {
			detachedChildren = append([]string(nil), cascadeRes.DetachedChildProjectIDs...)
			for _, childProjID := range detachedChildren {
				childLayout := ""
				if cd, derr := pm.GetProject(context.Background(), childProjID); derr == nil && cd != nil && cd.Project != nil {
					childLayout = cd.Project.LayoutMode
				}
				if p.noticeBus != nil {
					p.noticeBus.PublishProjectTopologyChanged(
						childProjID,
						contracts.MountRevisionActionDetach,
						"",
						targetMount.MountAlias,
						"",
						"",
						childLayout,
					)
				}
				p.NotifyProjectTopologyChanged(
					childProjID,
					formatTopologyUpdateMessage(contracts.MountRevisionActionDetach, targetMount.MountAlias, cascadeRepoKey, "", "", childLayout),
				)
			}

			if cascadeRes.ParentDetached || err == nil {
				parentDetails := cascadeRes.ParentDetails
				parentLayout := ""
				if parentDetails != nil && parentDetails.Project != nil {
					parentLayout = parentDetails.Project.LayoutMode
				} else if pd, derr := pm.GetProject(context.Background(), projectID); derr == nil && pd != nil && pd.Project != nil {
					parentDetails = pd
					parentLayout = pd.Project.LayoutMode
				}
				if p.noticeBus != nil {
					p.noticeBus.PublishProjectTopologyChanged(
						projectID,
						contracts.MountRevisionActionDetach,
						mountID,
						targetMount.MountAlias,
						"",
						"",
						parentLayout,
					)
				}
				p.NotifyProjectTopologyChanged(
					projectID,
					formatTopologyUpdateMessage(contracts.MountRevisionActionDetach, targetMount.MountAlias, mountID, "", "", parentLayout),
				)
				if err == nil {
					return parentDetails, targetMount, detachedChildren, nil
				}
			}
		}
		if err != nil {
			var parentDetails *contracts.ProjectDetails
			if cascadeRes != nil {
				parentDetails = cascadeRes.ParentDetails
			}
			return parentDetails, targetMount, detachedChildren, mapDomainError(err)
		}
		return nil, targetMount, detachedChildren, nil
	}

	// 普通单项目卸载（无子会话、未注入 ScopeArbiter 或卸载顶层私有 temp_clone）。
	if !force && excludeSessionID != "" {
		if active, otherTurnID := p.hasOtherActiveWriteOnProject(projectID, excludeSessionID); active {
			return nil, targetMount, nil, status.Errorf(codes.FailedPrecondition, "another active turn (%s) is writing to project %q", otherTurnID, projectID)
		}
	}
	effectiveForce := force || excludeSessionID != ""
	var (
		details *contracts.ProjectDetails
		err     error
	)
	if tcm, ok := pm.(contracts.TempCloneAndWorktreeManager); ok {
		details, err = tcm.DetachProjectMountWithOptions(ctx, projectID, mountID, effectiveForce, confirmDiscardTempClone)
	} else {
		details, err = pm.DetachProjectMount(ctx, projectID, mountID, effectiveForce)
	}
	if err != nil {
		return nil, targetMount, nil, mapDomainError(err)
	}
	layoutMode := ""
	if details != nil && details.Project != nil {
		layoutMode = details.Project.LayoutMode
	}
	mountAlias := ""
	mountKind := ""
	remoteURL := ""
	if targetMount != nil {
		mountAlias = targetMount.MountAlias
		mountKind = targetMount.NormalizedMountKind()
		remoteURL = targetMount.RemoteURL
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishProjectTopologyChangedWithMeta(
			projectID,
			contracts.MountRevisionActionDetach,
			mountID,
			mountAlias,
			"",
			"",
			layoutMode,
			false,
			mountKind,
			remoteURL,
		)
	}
	p.NotifyProjectTopologyChanged(
		projectID,
		formatTopologyUpdateMessage(contracts.MountRevisionActionDetach, mountAlias, mountID, "", "", layoutMode),
	)
	return details, targetMount, nil, nil
}

// ==============================
// 私有派生越界审批、状态流转与谱系辅助
// ==============================

const spawnSubSessionSchemaJSON = `{
  "type": "object",
  "required": ["prompt"],
  "properties": {
    "title": { "type": "string", "description": "Short display title for the spawned SubSession." },
    "prompt": { "type": "string", "description": "Initial task prompt to execute in the SubSession." },
    "repo_ids": { "type": "array", "items": { "type": "string" }, "description": "Optional registered repo IDs to mount (empty means 0-mount sandbox)." },
    "isolated_worktree": { "type": "boolean", "description": "When true, creates an isolated verdor/sub-<id> Git worktree for each mounted repo." },
    "harness_kind": { "type": "string", "description": "Optional harness kind or curated provider_id override (e.g. bamboo, antigravity, pi, claude-code, codex, gemini, cursor, opencode)." },
    "provider_id": { "type": "string", "description": "Optional explicit provider_id override (e.g. gemini, cursor, opencode, custom:<slug>). Inherits parent provider_id when omitted." },
    "model_provider": { "type": "string", "description": "Optional model provider override." },
    "model_id": { "type": "string", "description": "Optional model ID override." },
    "harness_options": { "type": "object", "additionalProperties": { "type": "string" }, "description": "Optional harness-specific launch options." },
    "spawn_purpose": { "type": "string", "description": "Optional concise purpose summary shown in UI." }
  },
  "additionalProperties": false
}`

const listSubSessionsSchemaJSON = `{
  "type": "object",
  "properties": {},
  "additionalProperties": false
}`

const messageSubSessionSchemaJSON = `{
  "type": "object",
  "required": ["subsession_id", "message"],
  "properties": {
    "subsession_id": { "type": "string", "description": "Target direct SubSession ID." },
    "message": { "type": "string", "description": "Message or follow-up prompt to deliver." }
  },
  "additionalProperties": false
}`

const cancelSubSessionSchemaJSON = `{
  "type": "object",
  "required": ["subsession_id"],
  "properties": {
    "subsession_id": { "type": "string", "description": "Target direct SubSession ID to cancel." },
    "reason": { "type": "string", "description": "Optional cancellation reason." }
  },
  "additionalProperties": false
}`

type pendingSpawnSubSessionApproval struct {
	approvalID      string
	parentSessionID string
	parentProjectID string
	args            spawnSubSessionToolArgs
	inScopeRepos    []string
	outOfScopeRepos []string
	branchHints     map[string]string
	resultCh        chan spawnSubSessionApprovalResult
}

type spawnSubSessionApprovalResult struct {
	output string
	err    error
}

func isSubSessionOrchestrationTool(name string) bool {
	switch strings.TrimSpace(name) {
	case ToolNameListAvailableProviders,
		ToolNameSpawnSubSession,
		ToolNameCreateNewSession,
		ToolNameListSubSessions,
		ToolNameReadSubSession,
		ToolNameWaitSubSessions,
		ToolNameMessageSubSession,
		ToolNameCancelSubSession:
		return true
	default:
		return false
	}
}

func (p *DaemonCorePool) requireTopLevelCaller(ctx context.Context, sessionID string) (*contracts.SessionRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "authenticated session_id is required")
	}
	rec, err := p.getSessionRecord(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	if rec.SubSessionDepth >= contracts.MaxSubSessionDepth || strings.TrimSpace(rec.ParentSessionID) != "" {
		return nil, status.Errorf(
			codes.FailedPrecondition,
			"%v: subsession %q is not allowed to invoke subsession orchestration tools (max_subsession_depth=%d)",
			contracts.ErrPreconditionFailed,
			sessionID,
			contracts.MaxSubSessionDepth,
		)
	}
	return rec, nil
}

func (p *DaemonCorePool) requireOwnedSubSession(ctx context.Context, parentSessionID, subSessionID string) (*contracts.SessionRecord, error) {
	childRec, err := p.getSessionRecord(ctx, subSessionID)
	if err != nil {
		return nil, err
	}
	if childRec.ParentSessionID != parentSessionID {
		return nil, status.Errorf(codes.PermissionDenied, "%v: session %q is not a direct subsession of %q", os.ErrPermission, subSessionID, parentSessionID)
	}
	return childRec, nil
}

func (p *DaemonCorePool) buildSubSessionCreateRequest(
	ctx context.Context,
	parentRec *contracts.SessionRecord,
	args spawnSubSessionToolArgs,
	repoIDs []string,
) (*corev1.CreateSessionRequest, error) {
	eng, err := p.resolveSpawnTargetEngine(
		ctx,
		parentRec,
		args.HarnessKind,
		args.ProviderID,
		args.ModelProvider,
		args.ModelID,
		args.HarnessOptions,
	)
	if err != nil {
		return nil, err
	}
	return &corev1.CreateSessionRequest{
		Title:              args.Title,
		HarnessKind:        eng.HarnessKind,
		ProviderId:         eng.ProviderID,
		ModelProvider:      eng.ModelProvider,
		ModelId:            eng.ModelID,
		RepoIds:            repoIDs,
		ParentSessionId:    parentRec.SessionID,
		SpawnPurpose:       args.SpawnPurpose,
		HarnessOptions:     eng.HarnessOptions,
		InitialControlMode: corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED,
	}, nil
}

func (p *DaemonCorePool) finalizeSpawnSubSession(
	ctx context.Context,
	parentRec *contracts.SessionRecord,
	args spawnSubSessionToolArgs,
	inScopeRepos []string,
	branchHints map[string]string,
) (string, error) {
	createReq, reqErr := p.buildSubSessionCreateRequest(ctx, parentRec, args, inScopeRepos)
	if reqErr != nil {
		return "", reqErr
	}
	createResp, err := p.CreateSession(ctx, createReq)
	if err != nil {
		return "", err
	}
	subSummary := createResp.GetSession()
	subID := subSummary.GetSessionId()
	subProjectID := subSummary.GetProjectId()

	if args.IsolatedWorktree && len(inScopeRepos) > 0 && subProjectID != "" {
		if wtErr := p.applyIsolatedWorktreesForSubProject(ctx, parentRec, subID, subProjectID, branchHints); wtErr != nil {
			p.rollbackSpawnedSubSession(ctx, subID, subProjectID, "", nil)
			return "", wtErr
		}
	}

	turnID, turnErr := p.startSubSessionInitialTurnForParent(ctx, parentRec.SessionID, subID, args.Prompt)
	if turnErr != nil {
		// Harness 未挂载（如纯控制面单测）时允许返回已创建的子会话元信息，真实 Harness 启动失败则按逆序原子回滚并透传错误。
		if status.Code(turnErr) != codes.FailedPrecondition || !strings.Contains(turnErr.Error(), "harness session is not initialized") {
			p.rollbackSpawnedSubSession(ctx, subID, subProjectID, "", nil)
			return "", turnErr
		}
	}

	return p.formatSpawnSubSessionOutput(ctx, subSummary, subProjectID, turnID, false, nil)
}

func (p *DaemonCorePool) executeSpawnSubSessionWithApproval(
	ctx context.Context,
	parentRec *contracts.SessionRecord,
	args spawnSubSessionToolArgs,
	inScopeRepos []string,
	outOfScopeRepos []string,
	branchHints map[string]string,
) (string, error) {
	if p.approvals == nil {
		return "", status.Error(codes.FailedPrecondition, "approval broker unavailable")
	}
	approvalID := "apr_" + uuid.NewString()
	toolCallID := "tc_spawn_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()

	syncTargets := []string{}
	if parentRec.ProjectID != "" {
		syncTargets = append(syncTargets, parentRec.ProjectID)
	}

	displayPayload, _ := json.Marshal(map[string]any{
		"tool":                  ToolNameSpawnSubSession,
		"title":                 args.Title,
		"spawn_purpose":         args.SpawnPurpose,
		"in_scope_repo_ids":     inScopeRepos,
		"out_of_scope_repo_ids": outOfScopeRepos,
		"isolated_worktree":     args.IsolatedWorktree,
		"expands_parent_scope":  true,
	})
	summaryReason := fmt.Sprintf(
		"Spawn SubSession %q with out-of-scope repos [%s] (approving will sync-attach to both parent and subsession)",
		args.Title,
		strings.Join(outOfScopeRepos, ", "),
	)

	rec := &contracts.ApprovalRecord{
		ApprovalID:         approvalID,
		SessionID:          parentRec.SessionID,
		OriginSessionID:    parentRec.SessionID,
		SyncProjectIDs:     syncTargets,
		ExpandsParentScope: true,
		ToolCallID:         toolCallID,
		ToolName:           ToolNameSpawnSubSession,
		InputJSON:          string(displayPayload),
		Reason:             summaryReason,
		SupportsRewrite:    false,
		Status:             "pending",
		CreatedUnixMs:      nowMs,
	}

	p.mu.RLock()
	parentActor := p.actors[parentRec.SessionID]
	p.mu.RUnlock()
	if parentActor != nil {
		rec.TurnID = parentActor.ActiveTurnID()
	}
	execHandle := attachNativeExecutionToApproval(ctx, rec)

	pending := &pendingSpawnSubSessionApproval{
		approvalID:      approvalID,
		parentSessionID: parentRec.SessionID,
		parentProjectID: parentRec.ProjectID,
		args:            args,
		inScopeRepos:    inScopeRepos,
		outOfScopeRepos: outOfScopeRepos,
		branchHints:     branchHints,
		resultCh:        make(chan spawnSubSessionApprovalResult, 1),
	}

	p.externalApprovals.Register(
		approvalID,
		parentRec.SessionID,
		func(resolveCtx context.Context, decision contracts.ApprovalDecision) error {
			return p.resolveSpawnSubSessionApprovalEntry(resolveCtx, pending, decision)
		},
		func(err error) {
			select {
			case pending.resultCh <- spawnSubSessionApprovalResult{err: err}:
			default:
			}
		},
	)

	regErr := p.registerAndPublishExternalApproval(ctx, parentActor, rec, &corev1.ApprovalPendingNotice{
		SessionId:          parentRec.SessionID,
		ApprovalId:         approvalID,
		ToolCallId:         toolCallID,
		ToolName:           ToolNameSpawnSubSession,
		Summary:            summaryReason,
		OriginSessionId:    parentRec.SessionID,
		ParentSessionId:    parentRec.SessionID,
		ExpandsParentScope: true,
	})
	if regErr != nil {
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		p.externalApprovals.Remove(approvalID)
		return "", mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		notifyNativeExecutionApprovalOutcome(execHandle, res.err == nil)
		return res.output, res.err
	case <-ctx.Done():
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(parentRec.SessionID, approvalID, "spawn_subsession approval canceled")
		}
		return "", mapDomainError(ctx.Err())
	}
}

func (p *DaemonCorePool) resolveSpawnSubSessionApprovalEntry(
	ctx context.Context,
	pending *pendingSpawnSubSessionApproval,
	decision contracts.ApprovalDecision,
) error {
	if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
		decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
		msg := "spawn_subsession out-of-scope mount denied by user"
		if strings.TrimSpace(decision.Reason) != "" {
			msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(decision.Reason))
		}
		outBytes, _ := json.Marshal(map[string]any{
			"approved": false,
			"message":  msg,
		})
		pending.resultCh <- spawnSubSessionApprovalResult{
			output: string(outBytes),
			err:    status.Error(codes.PermissionDenied, msg),
		}
		return nil
	}

	// Check-at-Resolve：重新验证父会话存活、虚拟项目就绪与并发上限。
	parentRec, err := p.getSessionRecord(ctx, pending.parentSessionID)
	if err != nil {
		mapped := status.Errorf(codes.FailedPrecondition, "parent session %q no longer exists", pending.parentSessionID)
		pending.resultCh <- spawnSubSessionApprovalResult{err: mapped}
		return mapped
	}
	pm := p.projectManager()
	arbiter := p.ScopeArbiter()
	if pm == nil || arbiter == nil {
		mapped := status.Error(codes.FailedPrecondition, "project manager or scope arbiter unavailable for sync expand")
		pending.resultCh <- spawnSubSessionApprovalResult{err: mapped}
		return mapped
	}

	parentProjectID, err := p.ensureParentVirtualProject(ctx, pm, parentRec, "")
	if err != nil {
		pending.resultCh <- spawnSubSessionApprovalResult{err: err}
		return err
	}

	// 先创建仅含父范围内挂载（或 0 挂载）的子会话，拿到独立 subProjectID，再逐项执行原子「先父后子」扩权。
	createReq, reqErr := p.buildSubSessionCreateRequest(ctx, parentRec, pending.args, pending.inScopeRepos)
	if reqErr != nil {
		pending.resultCh <- spawnSubSessionApprovalResult{err: reqErr}
		return reqErr
	}
	createResp, err := p.CreateSession(ctx, createReq)
	if err != nil {
		pending.resultCh <- spawnSubSessionApprovalResult{err: err}
		return err
	}
	subSummary := createResp.GetSession()
	subID := subSummary.GetSessionId()
	subProjectID := subSummary.GetProjectId()

	if pending.args.IsolatedWorktree && len(pending.inScopeRepos) > 0 && subProjectID != "" {
		if wtErr := p.applyIsolatedWorktreesForSubProject(ctx, parentRec, subID, subProjectID, pending.branchHints); wtErr != nil {
			p.rollbackSpawnedSubSession(ctx, subID, subProjectID, "", nil)
			pending.resultCh <- spawnSubSessionApprovalResult{err: wtErr}
			return wtErr
		}
	}

	var (
		syncedProjectIDs      []string
		createdParentMountIDs []string
		pendingBroadcasts     []*contracts.SyncExpandResult
	)
	for _, repoID := range pending.outOfScopeRepos {
		createBranch := ""
		if pending.args.IsolatedWorktree {
			createBranch = resolveSubWorktreeBranch(subID, pending.branchHints[repoID])
		}
		syncRes, syncErr := arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
			ParentSessionID: parentRec.SessionID,
			ParentProjectID: parentProjectID,
			SubSessionID:    subID,
			SubProjectID:    subProjectID,
			RepoID:          repoID,
			CreateBranch:    createBranch,
		})
		if syncErr != nil {
			// 多仓扩权任一仓失败：按逆序原子回滚（删子会话 -> 删专属子项目 -> 仅摘除本次新建父挂载）。
			p.rollbackSpawnedSubSession(ctx, subID, subProjectID, parentProjectID, createdParentMountIDs)
			mapped := mapDomainError(syncErr)
			pending.resultCh <- spawnSubSessionApprovalResult{err: mapped}
			return mapped
		}
		if syncRes != nil && !syncRes.ParentReused && syncRes.ParentMount != nil && syncRes.ParentMount.MountID != "" {
			createdParentMountIDs = append(createdParentMountIDs, syncRes.ParentMount.MountID)
		}
		pendingBroadcasts = append(pendingBroadcasts, syncRes)
		if syncRes != nil && len(syncRes.SyncedProjectIDs) > 0 {
			syncedProjectIDs = syncRes.SyncedProjectIDs
		} else {
			syncedProjectIDs = []string{parentProjectID, subProjectID}
		}
	}

	turnID, turnErr := p.startSubSessionInitialTurnForParent(ctx, parentRec.SessionID, subID, pending.args.Prompt)
	if turnErr != nil && (status.Code(turnErr) != codes.FailedPrecondition || !strings.Contains(turnErr.Error(), "harness session is not initialized")) {
		p.rollbackSpawnedSubSession(ctx, subID, subProjectID, parentProjectID, createdParentMountIDs)
		pending.resultCh <- spawnSubSessionApprovalResult{err: turnErr}
		return turnErr
	}

	// 整批所有仓就绪且首轮 Turn 成功启动后，统一发布最终拓扑与 scope_expanded 通知。
	for _, syncRes := range pendingBroadcasts {
		p.broadcastSyncExpandTopology(parentProjectID, subProjectID, syncRes)
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
			SessionId:       subID,
			ParentSessionId: parentRec.SessionID,
			Action:          "scope_expanded",
			SubsessionState: contracts.SubSessionStateRunning,
			Title:           subSummary.GetTitle(),
			ControlMode:     subSummary.GetControlMode(),
			HarnessKind:     subSummary.GetHarnessKind(),
			ModelId:         subSummary.GetModelId(),
		})
	}

	out, err := p.formatSpawnSubSessionOutput(ctx, subSummary, subProjectID, turnID, true, syncedProjectIDs)
	pending.resultCh <- spawnSubSessionApprovalResult{output: out, err: err}
	return err
}

// rollbackSpawnedSubSession 在多仓 spawn_subsession 任一步骤失败时按逆序原子回滚本次新建资源：
// 1. 删除子会话（同步清理其专属子项目）；2. 兜底清理专属空子项目；3. 按逆序仅摘除本次为父项目新建的挂载。
func (p *DaemonCorePool) rollbackSpawnedSubSession(
	ctx context.Context,
	subSessionID string,
	subProjectID string,
	parentProjectID string,
	createdParentMountIDs []string,
) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	if subSessionID != "" {
		_, _ = p.DeleteSession(cleanupCtx, &corev1.DeleteSessionRequest{SessionId: subSessionID})
	}
	pm := p.projectManager()
	if pm != nil {
		if subProjectID != "" && subProjectID != parentProjectID {
			_, _ = pm.DeleteProject(cleanupCtx, subProjectID, false)
		}
		if parentProjectID != "" {
			for i := len(createdParentMountIDs) - 1; i >= 0; i-- {
				mid := strings.TrimSpace(createdParentMountIDs[i])
				if mid == "" {
					continue
				}
				_, _ = pm.DetachProjectMount(cleanupCtx, parentProjectID, mid, true)
			}
		}
	}
}

func (p *DaemonCorePool) createSubSessionProject(
	ctx context.Context,
	pm contracts.ProjectManager,
	parentRec *contracts.SessionRecord,
	subSessionID string,
	title string,
	repoIDs []string,
) (*contracts.ProjectDetails, error) {
	displayName := strings.TrimSpace(title)
	if displayName == "" {
		displayName = "sub-" + shortSessionSuffix(subSessionID)
	}

	// 始终创建独立的 0 挂载虚拟项目 p/<sub_hash>/（layout_mode = "empty"）。
	details, err := pm.CreateProject(ctx, displayName, nil)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if details == nil || details.Project == nil {
		return nil, status.Error(codes.Internal, "project manager returned nil subsession project")
	}
	subProjectID := details.Project.ProjectID
	if len(repoIDs) == 0 {
		return details, nil
	}

	rollback := func() {
		_, _ = pm.DeleteProject(context.Background(), subProjectID, false)
	}

	parentMountsByRepo := p.activeMountsByRepo(ctx, pm, parentRec.ProjectID)
	arbiter := p.ScopeArbiter()
	atomicExec, hasAtomicExec := arbiter.(atomicSubSessionScopeExecutor)
	for _, repoID := range repoIDs {
		if hasAtomicExec {
			_, _, decision, atomicErr := atomicExec.AttachSubSessionMountInScope(ctx, contracts.SubSessionAttachInScopeRequest{
				ParentSessionID:     parentRec.SessionID,
				ParentProjectID:     parentRec.ProjectID,
				ParentWorkspaceRoot: parentRec.WorkspaceRoot,
				SubSessionID:        subSessionID,
				SubProjectID:        subProjectID,
				RepoID:              repoID,
			})
			if atomicErr != nil {
				rollback()
				return nil, mapDomainError(atomicErr)
			}
			if decision == nil || decision.Kind == contracts.ScopeDecisionDenied {
				rollback()
				reason := ""
				if decision != nil {
					reason = strings.TrimSpace(decision.Reason)
				}
				if reason == "" {
					reason = fmt.Sprintf("repo_id %q is not registered in registered_repos", repoID)
				}
				return nil, status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)
			}
			if decision.Kind == contracts.ScopeDecisionNeedsApproval {
				rollback()
				reason := strings.TrimSpace(decision.Reason)
				if reason == "" {
					reason = fmt.Sprintf("repo_id %q exceeds parent session active scope and requires out-of-scope approval", repoID)
				}
				return nil, status.Errorf(codes.FailedPrecondition, "%s (use spawn_subsession or request_project_mount approval flow)", reason)
			}
			if decision.Kind != contracts.ScopeDecisionAutoAllow {
				rollback()
				return nil, status.Errorf(codes.PermissionDenied, "%v: unsupported scope decision %q", os.ErrPermission, decision.Kind)
			}
			continue
		}

		decision, evalErr := p.evaluateRepoAgainstParent(ctx, pm, parentRec, subSessionID, subProjectID, repoID, "", "")
		if evalErr != nil {
			rollback()
			return nil, evalErr
		}
		switch decision.Kind {
		case contracts.ScopeDecisionDenied:
			rollback()
			reason := strings.TrimSpace(decision.Reason)
			if reason == "" {
				reason = fmt.Sprintf("repo_id %q is not registered in registered_repos", repoID)
			}
			return nil, status.Errorf(codes.PermissionDenied, "%v: %s", os.ErrPermission, reason)
		case contracts.ScopeDecisionNeedsApproval:
			rollback()
			reason := strings.TrimSpace(decision.Reason)
			if reason == "" {
				reason = fmt.Sprintf("repo_id %q exceeds parent session active scope and requires out-of-scope approval", repoID)
			}
			return nil, status.Errorf(codes.FailedPrecondition, "%s (use spawn_subsession or request_project_mount approval flow)", reason)
		case contracts.ScopeDecisionAutoAllow:
			attachIn := contracts.AttachProjectMountInput{
				ProjectID:  subProjectID,
				RepoID:     repoID,
				MountAlias: decision.MountAlias,
			}
			if pmMount, ok := parentMountsByRepo[repoID]; ok && pmMount != nil && pmMount.IsWorktree && pmMount.ActiveTargetPath != "" {
				attachIn.WorktreePath = pmMount.ActiveTargetPath
				attachIn.WorktreeBranch = pmMount.ActiveWorktreeBranch
			}
			if _, _, attachErr := pm.AttachProjectMount(ctx, attachIn); attachErr != nil {
				rollback()
				return nil, mapDomainError(attachErr)
			}
		default:
			rollback()
			return nil, status.Errorf(codes.PermissionDenied, "%v: unsupported scope decision %q", os.ErrPermission, decision.Kind)
		}
	}

	latest, err := pm.GetProject(ctx, subProjectID)
	if err != nil {
		rollback()
		return nil, mapDomainError(err)
	}
	return latest, nil
}

func (p *DaemonCorePool) evaluateRepoAgainstParent(
	ctx context.Context,
	pm contracts.ProjectManager,
	parentRec *contracts.SessionRecord,
	subSessionID string,
	subProjectID string,
	repoID string,
	createBranch string,
	baseRef string,
) (*contracts.ScopeDecision, error) {
	if arbiter := p.ScopeArbiter(); arbiter != nil {
		decision, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
			ParentSessionID:     parentRec.SessionID,
			ParentProjectID:     parentRec.ProjectID,
			ParentWorkspaceRoot: parentRec.WorkspaceRoot,
			SubSessionID:        subSessionID,
			SubProjectID:        subProjectID,
			Action:              contracts.MountRevisionActionAttach,
			RepoID:              repoID,
			CreateBranch:        createBranch,
			BaseRef:             baseRef,
		})
		if err != nil {
			return nil, mapDomainError(err)
		}
		if decision == nil {
			return &contracts.ScopeDecision{Kind: contracts.ScopeDecisionDenied, Reason: "empty scope decision"}, nil
		}
		return decision, nil
	}

	// 未注入 ScopeArbiter 时的保守回退评估：严格验证 registered_repos 与父 ActiveRepos / 存量单仓上限。
	repos, err := pm.ListRegisteredRepos(ctx, "")
	if err != nil {
		return nil, mapDomainError(err)
	}
	var matchedRepo *contracts.RegisteredRepoRecord
	for _, r := range repos {
		if r != nil && r.RepoID == repoID {
			cp := *r
			matchedRepo = &cp
			break
		}
	}
	if matchedRepo == nil {
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: fmt.Sprintf("repo_id %q is not registered in registered_repos", repoID),
			RepoID: repoID,
		}, nil
	}

	if parentRec.ProjectID != "" {
		parentMounts := p.activeMountsByRepo(ctx, pm, parentRec.ProjectID)
		if _, ok := parentMounts[repoID]; ok {
			return &contracts.ScopeDecision{
				Kind:   contracts.ScopeDecisionAutoAllow,
				Reason: "repo is within parent session active mounts",
				RepoID: repoID,
			}, nil
		}
	} else if parentRec.WorkspaceRoot != "" {
		if sameCleanPath(parentRec.WorkspaceRoot, matchedRepo.OriginRootPath) {
			return &contracts.ScopeDecision{
				Kind:   contracts.ScopeDecisionAutoAllow,
				Reason: "repo matches legacy parent session workspace root",
				RepoID: repoID,
			}, nil
		}
	}

	syncIDs := make([]string, 0, 2)
	if parentRec.ProjectID != "" {
		syncIDs = append(syncIDs, parentRec.ProjectID)
	}
	if subProjectID != "" {
		syncIDs = append(syncIDs, subProjectID)
	}
	return &contracts.ScopeDecision{
		Kind:               contracts.ScopeDecisionNeedsApproval,
		Reason:             fmt.Sprintf("repo %q exceeds parent session active mounts", matchedRepo.DisplayName),
		RepoID:             repoID,
		SyncProjectIDs:     syncIDs,
		ExpandsParentScope: true,
	}, nil
}

func (p *DaemonCorePool) ensureParentVirtualProject(
	ctx context.Context,
	pm contracts.ProjectManager,
	parentRec *contracts.SessionRecord,
	excludeSubProjectID string,
) (string, error) {
	excludeSubProjectID = strings.TrimSpace(excludeSubProjectID)
	if parentRec.ProjectID != "" {
		if excludeSubProjectID != "" && parentRec.ProjectID == excludeSubProjectID {
			return "", status.Errorf(codes.FailedPrecondition, "parent project %q must not equal subsession project %q", parentRec.ProjectID, excludeSubProjectID)
		}
		return parentRec.ProjectID, nil
	}
	if strings.TrimSpace(parentRec.WorkspaceRoot) == "" {
		return "", status.Error(codes.FailedPrecondition, "parent session has neither project_id nor workspace_root")
	}
	details, err := pm.EnsureLegacyWorkspaceProject(ctx, parentRec.WorkspaceRoot, parentRec.WorktreePath, parentRec.WorktreeBranch)
	if err != nil {
		return "", mapDomainError(err)
	}
	if details == nil || details.Project == nil {
		return "", status.Error(codes.Internal, "failed to wrap legacy parent session into virtual project")
	}
	candidateID := details.Project.ProjectID
	// 双重防线：校验包装得到的父项目绝不与目标子项目或任何直属子会话的虚拟项目重合，避免误复用子项目。
	if excludeSubProjectID != "" && candidateID == excludeSubProjectID {
		return "", status.Errorf(codes.FailedPrecondition, "legacy parent project resolution collided with subsession project %q", excludeSubProjectID)
	}
	for _, child := range p.listDirectChildSessions(ctx, parentRec.SessionID) {
		if child != nil && child.ProjectID != "" && child.ProjectID == candidateID {
			return "", status.Errorf(codes.FailedPrecondition, "legacy parent project resolution collided with child session %q project %q", child.SessionID, candidateID)
		}
	}

	parentRec.ProjectID = candidateID
	if p.store != nil {
		_ = p.store.UpdateSessionMeta(ctx, parentRec)
	}
	p.mu.RLock()
	parentActor := p.actors[parentRec.SessionID]
	p.mu.RUnlock()
	if parentActor != nil {
		parentActor.SetProjectBinding(details.Project.ProjectID, details.Project.ProjectionDir)
	}
	return details.Project.ProjectID, nil
}

func (p *DaemonCorePool) applyIsolatedWorktreesForSubProject(
	ctx context.Context,
	parentRec *contracts.SessionRecord,
	subSessionID string,
	subProjectID string,
	branchHints map[string]string,
) error {
	pm := p.projectManager()
	if pm == nil {
		return nil
	}
	details, err := pm.GetProject(ctx, subProjectID)
	if err != nil {
		return mapDomainError(err)
	}
	if details == nil {
		return nil
	}
	arbiter := p.ScopeArbiter()
	atomicExec, hasAtomicExec := arbiter.(atomicSubSessionScopeExecutor)
	parentSessionID := ""
	parentProjectID := ""
	parentWSRoot := ""
	if parentRec != nil {
		parentSessionID = parentRec.SessionID
		parentProjectID = parentRec.ProjectID
		parentWSRoot = parentRec.WorkspaceRoot
	}
	for _, m := range details.Mounts {
		if m == nil || m.Status == contracts.MountStatusDetached {
			continue
		}
		branch := resolveSubWorktreeBranch(subSessionID, branchHints[m.RepoID])
		if hasAtomicExec {
			if _, _, swErr := atomicExec.SwitchSubSessionWorktree(ctx, contracts.SubSessionSwitchWorktreeRequest{
				ParentSessionID:     parentSessionID,
				ParentProjectID:     parentProjectID,
				ParentWorkspaceRoot: parentWSRoot,
				SubSessionID:        subSessionID,
				SubProjectID:        subProjectID,
				MountID:             m.MountID,
				CreateBranch:        branch,
				Force:               true,
			}); swErr != nil {
				return mapDomainError(swErr)
			}
			continue
		}
		if arbiter != nil {
			dec, evalErr := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
				ParentSessionID:     parentSessionID,
				ParentProjectID:     parentProjectID,
				ParentWorkspaceRoot: parentWSRoot,
				SubSessionID:        subSessionID,
				SubProjectID:        subProjectID,
				Action:              contracts.MountRevisionActionSwitchWorktree,
				MountID:             m.MountID,
				CreateBranch:        branch,
			})
			if evalErr != nil {
				return mapDomainError(evalErr)
			}
			if dec == nil || dec.Kind != contracts.ScopeDecisionAutoAllow {
				return status.Errorf(codes.PermissionDenied, "%v: isolated worktree creation denied", os.ErrPermission)
			}
			if strings.TrimSpace(dec.ResolvedWorktreeBranch) != "" {
				branch = strings.TrimSpace(dec.ResolvedWorktreeBranch)
			}
		}
		if _, _, swErr := pm.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID:    subProjectID,
			MountID:      m.MountID,
			CreateBranch: branch,
			Force:        true,
		}); swErr != nil {
			return mapDomainError(swErr)
		}
	}
	p.NotifyProjectTopologyChanged(subProjectID, fmt.Sprintf("subsession %s switched mounts to isolated worktrees", shortSessionSuffix(subSessionID)))
	return nil
}

func (p *DaemonCorePool) startSubSessionInitialTurnForParent(ctx context.Context, parentSessionID, subSessionID, prompt string) (string, error) {
	if strings.TrimSpace(prompt) == "" {
		return "", nil
	}
	resp, err := p.sendSessionCommandAs(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   subSessionID,
		ClientCmdId: "sub_init_" + uuid.NewString(),
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt},
		},
	}, ClientIdentity{
		Kind:              "parent_mcp",
		ID:                "verdor_parent_mcp:" + parentSessionID,
		InternalParentMCP: true,
	})
	if err != nil {
		return "", err
	}
	return resp.GetTurnId(), nil
}

func (p *DaemonCorePool) formatSpawnSubSessionOutput(
	ctx context.Context,
	subSummary *corev1.SessionSummary,
	subProjectID string,
	turnID string,
	expandedParent bool,
	syncedProjectIDs []string,
) (string, error) {
	subSessionID := subSummary.GetSessionId()
	title := subSummary.GetTitle()
	mountedRepos := make([]map[string]any, 0)
	if pm := p.projectManager(); pm != nil && subProjectID != "" {
		if details, err := pm.GetProject(ctx, subProjectID); err == nil && details != nil {
			for _, m := range details.Mounts {
				if m == nil || m.Status == contracts.MountStatusDetached {
					continue
				}
				mountedRepos = append(mountedRepos, map[string]any{
					"mount_id":               m.MountID,
					"repo_id":                m.RepoID,
					"mount_alias":            m.MountAlias,
					"active_target_path":     m.ActiveTargetPath,
					"active_worktree_branch": m.ActiveWorktreeBranch,
					"is_worktree":            m.IsWorktree,
				})
			}
		}
	}
	payload := map[string]any{
		"subsession_id":        subSessionID,
		"title":                title,
		"project_id":           subProjectID,
		"harness_kind":         harnessKindToShortName(subSummary.GetHarnessKind()),
		"provider_id":          subSummary.GetProviderId(),
		"model_provider":       subSummary.GetModelProvider(),
		"model_id":             subSummary.GetModelId(),
		"control_mode":         contracts.SessionControlModeString(subSummary.GetControlMode()),
		"state":                contracts.SubSessionStateRunning,
		"turn_id":              turnID,
		"mounted_repos":        mountedRepos,
		"expands_parent_scope": expandedParent,
	}
	if len(syncedProjectIDs) > 0 {
		payload["synced_project_ids"] = syncedProjectIDs
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (p *DaemonCorePool) broadcastSyncExpandTopology(parentProjectID, subProjectID string, syncRes *contracts.SyncExpandResult) {
	if syncRes == nil {
		return
	}
	if parentProjectID != "" {
		parentLayout := ""
		if syncRes.ParentDetails != nil && syncRes.ParentDetails.Project != nil {
			parentLayout = syncRes.ParentDetails.Project.LayoutMode
		}
		mountID, mountAlias, targetPath, branch := extractMountNotifyFields(syncRes.ParentMount)
		if p.noticeBus != nil {
			p.noticeBus.PublishProjectTopologyChanged(
				parentProjectID,
				contracts.MountRevisionActionAttach,
				mountID,
				mountAlias,
				targetPath,
				branch,
				parentLayout,
			)
		}
		p.NotifyProjectTopologyChanged(
			parentProjectID,
			formatTopologyUpdateMessage(contracts.MountRevisionActionAttach, mountAlias, mountID, targetPath, branch, parentLayout),
		)
	}
	if subProjectID != "" {
		subLayout := ""
		if syncRes.SubDetails != nil && syncRes.SubDetails.Project != nil {
			subLayout = syncRes.SubDetails.Project.LayoutMode
		}
		mountID, mountAlias, targetPath, branch := extractMountNotifyFields(syncRes.SubMount)
		if p.noticeBus != nil {
			p.noticeBus.PublishProjectTopologyChanged(
				subProjectID,
				contracts.MountRevisionActionAttach,
				mountID,
				mountAlias,
				targetPath,
				branch,
				subLayout,
			)
		}
		p.NotifyProjectTopologyChanged(
			subProjectID,
			formatTopologyUpdateMessage(contracts.MountRevisionActionAttach, mountAlias, mountID, targetPath, branch, subLayout),
		)
	}
}

func extractMountNotifyFields(m *contracts.ProjectMountRecord) (mountID, mountAlias, targetPath, branch string) {
	if m == nil {
		return "", "", "", ""
	}
	return m.MountID, m.MountAlias, m.ActiveTargetPath, m.ActiveWorktreeBranch
}

func (p *DaemonCorePool) activeMountsByRepo(ctx context.Context, pm contracts.ProjectManager, projectID string) map[string]*contracts.ProjectMountRecord {
	out := make(map[string]*contracts.ProjectMountRecord)
	if pm == nil || projectID == "" {
		return out
	}
	details, err := pm.GetProject(ctx, projectID)
	if err != nil || details == nil {
		return out
	}
	for _, m := range details.Mounts {
		if m != nil && m.Status != contracts.MountStatusDetached && m.RepoID != "" {
			cp := *m
			out[m.RepoID] = &cp
		}
	}
	return out
}

func (p *DaemonCorePool) getSessionRecord(ctx context.Context, sessionID string) (*contracts.SessionRecord, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if p.store != nil {
		rec, err := p.store.GetSession(ctx, sessionID)
		if err == nil && rec != nil {
			return rec, nil
		}
		if err != nil {
			// 若处于建会握手期且尚未落库，尝试从内存 openingSessions 补充，否则映射 NotFound。
			p.mu.RLock()
			opening, isOpening := p.openingSessions[sessionID]
			p.mu.RUnlock()
			if isOpening {
				return &contracts.SessionRecord{
					SessionID:       sessionID,
					ProjectID:       opening.projectID,
					WorkspaceRoot:   opening.workspaceRoot,
					EffectiveCWD:    opening.projectionDir,
					ParentSessionID: opening.parentSessionID,
					SubSessionDepth: opening.subSessionDepth,
				}, nil
			}
			return nil, mapDomainError(err)
		}
	}
	p.mu.RLock()
	actor := p.actors[sessionID]
	opening, isOpening := p.openingSessions[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		if snap, sErr := actor.snapshotSessionRecord(ctx); sErr == nil && snap.rec.SessionID != "" {
			rec := snap.rec
			return &rec, nil
		}
		return &contracts.SessionRecord{
			SessionID:       sessionID,
			ProjectID:       actor.ProjectID(),
			ParentSessionID: actor.ParentSessionID(),
			SubSessionDepth: actor.SubSessionDepth(),
			SubSessionState: actor.SubSessionState(),
			Title:           actor.Title(),
			WorkspaceRoot:   actor.WorkspaceRoot(),
			EffectiveCWD:    actor.currentProjectionDir(),
		}, nil
	}
	if isOpening {
		return &contracts.SessionRecord{
			SessionID:       sessionID,
			ProjectID:       opening.projectID,
			WorkspaceRoot:   opening.workspaceRoot,
			EffectiveCWD:    opening.projectionDir,
			ParentSessionID: opening.parentSessionID,
			SubSessionDepth: opening.subSessionDepth,
		}, nil
	}
	return nil, status.Errorf(codes.NotFound, "session %q not found", sessionID)
}

func (p *DaemonCorePool) resolveSessionLineage(ctx context.Context, sessionID string) (parentSessionID string, depth uint32, found bool) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return "", 0, false
	}
	p.mu.RLock()
	actor := p.actors[sessionID]
	opening, isOpening := p.openingSessions[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		return actor.ParentSessionID(), actor.SubSessionDepth(), true
	}
	if isOpening {
		return opening.parentSessionID, opening.subSessionDepth, true
	}
	if p.store != nil {
		if rec, err := p.store.GetSession(ctx, sessionID); err == nil && rec != nil {
			return rec.ParentSessionID, rec.SubSessionDepth, true
		}
	}
	return "", 0, false
}

func (p *DaemonCorePool) isDirectParentSession(parentID, childID string) bool {
	if parentID == "" || childID == "" || parentID == childID {
		return false
	}
	childParent, _, found := p.resolveSessionLineage(context.Background(), childID)
	return found && childParent == parentID
}

func (p *DaemonCorePool) countActiveChildSessions(ctx context.Context, parentID string) (uint32, error) {
	if p.store != nil {
		return p.store.CountActiveChildSessions(ctx, parentID)
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	var count uint32
	for _, a := range p.actors {
		if a == nil || a.ParentSessionID() != parentID {
			continue
		}
		st := a.SubSessionState()
		if st == contracts.SubSessionStateRunning || st == contracts.SubSessionStateWaitingApproval {
			count++
		}
	}
	return count, nil
}

func (p *DaemonCorePool) listDirectChildSessions(ctx context.Context, parentID string) []*contracts.SessionRecord {
	if p.store != nil {
		if list, err := p.store.ListChildSessions(ctx, parentID); err == nil {
			return list
		}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []*contracts.SessionRecord
	for sid, a := range p.actors {
		if a == nil || a.ParentSessionID() != parentID {
			continue
		}
		out = append(out, &contracts.SessionRecord{
			SessionID:       sid,
			ProjectID:       a.ProjectID(),
			ParentSessionID: parentID,
			SubSessionDepth: a.SubSessionDepth(),
			SubSessionState: a.SubSessionState(),
			Title:           a.Title(),
			WorkspaceRoot:   a.WorkspaceRoot(),
			EffectiveCWD:    a.currentProjectionDir(),
		})
	}
	return out
}

func (p *DaemonCorePool) collectChildProjectIDsForParentProject(ctx context.Context, parentProjectID string) []string {
	if parentProjectID == "" {
		return nil
	}
	parentSessionIDs := make(map[string]struct{})
	if p.store != nil {
		if recs, _, err := p.store.ListSessionsByProject(ctx, parentProjectID, 0, 0); err == nil {
			for _, r := range recs {
				if r != nil && r.SubSessionDepth == 0 && r.ParentSessionID == "" {
					parentSessionIDs[r.SessionID] = struct{}{}
				}
			}
		}
	}
	p.mu.RLock()
	for sid, a := range p.actors {
		if a != nil && a.ProjectID() == parentProjectID && a.SubSessionDepth() == 0 && a.ParentSessionID() == "" {
			parentSessionIDs[sid] = struct{}{}
		}
	}
	p.mu.RUnlock()

	if len(parentSessionIDs) == 0 {
		return nil
	}
	seenChildProj := make(map[string]struct{})
	var childProjectIDs []string
	for parentSID := range parentSessionIDs {
		children := p.listDirectChildSessions(ctx, parentSID)
		for _, child := range children {
			if child == nil || child.ProjectID == "" || child.ProjectID == parentProjectID {
				continue
			}
			if _, ok := seenChildProj[child.ProjectID]; ok {
				continue
			}
			seenChildProj[child.ProjectID] = struct{}{}
			childProjectIDs = append(childProjectIDs, child.ProjectID)
		}
	}
	return childProjectIDs
}

func (p *DaemonCorePool) liveActorSubSessionState(sessionID string) (string, bool) {
	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor == nil {
		return "", false
	}
	return actor.SubSessionState(), true
}

func (p *DaemonCorePool) handleSubSessionStateChanged(
	sessionID string,
	parentSessionID string,
	newState string,
	title string,
	outcomeSummary string,
) {
	if sessionID == "" || parentSessionID == "" {
		return
	}
	if p.store != nil {
		_ = p.store.UpdateSessionSubSessionState(context.Background(), sessionID, newState)
	}
	p.mu.RLock()
	parentActorForPhase := p.actors[parentSessionID]
	p.mu.RUnlock()
	if parentActorForPhase != nil {
		parentActorForPhase.NotifyChildSubSessionState(
			sessionID,
			title,
			newState == contracts.SubSessionStateRunning || newState == contracts.SubSessionStateWaitingApproval,
		)
	}
	if p.noticeBus != nil {
		var (
			ctrlMode    corev1.SessionControlMode
			harnessKind corev1.HarnessKind
			modelID     string
		)
		// 严禁在 SessionActor 主循环回调内调用 p.getSessionRecord（无 store 时会向同一 Actor 的 sessionSnapshotCh 发送请求导致自死锁）。
		p.mu.RLock()
		liveActor := p.actors[sessionID]
		p.mu.RUnlock()
		if liveActor != nil {
			ctrlMode = liveActor.ControlMode()
			harnessKind = liveActor.HarnessKind()
			modelID = liveActor.ModelID()
		} else if p.store != nil {
			if rec, err := p.store.GetSession(context.Background(), sessionID); err == nil && rec != nil {
				ctrlMode = contracts.NormalizeSessionControlMode(rec.ControlMode, rec.SubSessionDepth, rec.ParentSessionID)
				harnessKind = rec.HarnessKind
				modelID = rec.ModelID
			}
		}
		p.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
			SessionId:       sessionID,
			ParentSessionId: parentSessionID,
			Action:          "state_changed",
			SubsessionState: newState,
			Title:           title,
			ControlMode:     ctrlMode,
			HarnessKind:     harnessKind,
			ModelId:         modelID,
		})
	}
	p.notifySubSessionWake()

	isTerminal := newState == contracts.SubSessionStateCompleted ||
		newState == contracts.SubSessionStateFailed ||
		newState == contracts.SubSessionStateCancelled
	if !isTerminal {
		return
	}

	p.recordSubSessionSummary(sessionID, newState, outcomeSummary)

	// 成功通知只携带定位信息；结果摘要由 ListSubSessions 按需返回，避免在父会话中重复存储和回放。
	msg := fmt.Sprintf("SubSession %q (%s) %s", title, sessionID, newState)
	if newState != contracts.SubSessionStateCompleted && strings.TrimSpace(outcomeSummary) != "" {
		msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(outcomeSummary))
	}
	code := "subsession_" + newState
	level := "info"
	if newState == contracts.SubSessionStateFailed {
		level = "warn"
	}
	go func() {
		p.mu.RLock()
		parentActor := p.actors[parentSessionID]
		p.mu.RUnlock()
		if parentActor == nil {
			return
		}
		delivCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parentActor.DeliverSystemNotice(delivCtx, level, code, msg)
	}()
}

func (p *DaemonCorePool) notifyChildApprovalResolved(
	ctx context.Context,
	targetSessionID string,
	rec *contracts.ApprovalRecord,
	approvalID string,
	decision contracts.ApprovalDecision,
	clientID string,
) {
	if targetSessionID == "" {
		return
	}
	p.mu.RLock()
	childActor := p.actors[targetSessionID]
	p.mu.RUnlock()
	if childActor != nil {
		// 父会话代裁决时父流自身已写入 ApprovalResolvedEvent，跳过向父二次回推。
		_ = childActor.notifyExternalApprovalResolvedWithOpts(ctx, rec, approvalID, decision, clientID, true)
		return
	}
	if p.noticeBus != nil {
		p.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
			SessionId:          targetSessionID,
			ApprovalId:         approvalID,
			Decision:           decision.Kind,
			ResolvedByClientId: clientID,
		})
	}
}

func (p *DaemonCorePool) resolveChildHarnessApproval(
	ctx context.Context,
	targetSessionID string,
	approvalID string,
	decision contracts.ApprovalDecision,
) error {
	p.mu.RLock()
	childActor := p.actors[targetSessionID]
	p.mu.RUnlock()
	if childActor == nil {
		return nil
	}
	if err := childActor.ResolveHarnessApproval(ctx, approvalID, decision); err != nil {
		return err
	}
	// 主对话原地代批完最后一条子会话底层 Harness 审批后，立即将子会话状态从 waiting_approval 回弹为 running。
	if childActor.ParentSessionID() != "" && childActor.SubSessionState() == contracts.SubSessionStateWaitingApproval {
		hasMore := false
		if p.approvals != nil {
			if remaining, err := p.approvals.PendingForSession(ctx, targetSessionID); err == nil && len(remaining) > 0 {
				hasMore = true
			}
		}
		if !hasMore && childActor.CompareAndSwapSubSessionState(contracts.SubSessionStateWaitingApproval, contracts.SubSessionStateRunning) {
			p.handleSubSessionStateChanged(targetSessionID, childActor.ParentSessionID(), contracts.SubSessionStateRunning, childActor.Title(), "")
		}
	}
	return nil
}

func (p *DaemonCorePool) recordSubSessionSummary(sessionID, state, summary string) {
	p.subSessionSummariesMu.Lock()
	if p.subSessionSummaries == nil {
		p.subSessionSummaries = make(map[string]subSessionOutcomeSummary)
	}
	p.subSessionSummaries[sessionID] = subSessionOutcomeSummary{
		State:       state,
		Summary:     strings.TrimSpace(summary),
		UpdatedAtMs: currentUnixMs(),
	}
	p.subSessionSummariesMu.Unlock()
}

func (p *DaemonCorePool) getSubSessionSummary(sessionID string) subSessionOutcomeSummary {
	p.subSessionSummariesMu.RLock()
	defer p.subSessionSummariesMu.RUnlock()
	if p.subSessionSummaries == nil {
		return subSessionOutcomeSummary{}
	}
	return p.subSessionSummaries[sessionID]
}

func (p *DaemonCorePool) deleteSubSessionSummary(sessionID string) {
	p.subSessionSummariesMu.Lock()
	delete(p.subSessionSummaries, sessionID)
	p.subSessionSummariesMu.Unlock()
}

func shortSessionSuffix(sessionID string) string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(sessionID), "sess_")
	if len(trimmed) > 8 {
		return trimmed[:8]
	}
	if trimmed == "" {
		return uuid.NewString()[:8]
	}
	return trimmed
}

func resolveSubWorktreeBranch(subSessionID, hint string) string {
	if strings.TrimSpace(hint) != "" {
		return strings.TrimSpace(hint)
	}
	return "verdor/sub-" + shortSessionSuffix(subSessionID)
}

func resolveSubSessionHarnessTarget(rawKind, rawProviderID string, parentRec *contracts.SessionRecord) (corev1.HarnessKind, string) {
	if pid := contracts.NormalizeProviderID(rawProviderID); pid != "" {
		kind := parseHarnessKindString(rawKind)
		if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			kind = contracts.HarnessKindForProviderID(pid)
		}
		return kind, pid
	}
	trimmedKind := strings.TrimSpace(rawKind)
	if trimmedKind != "" {
		kind := parseHarnessKindString(trimmedKind)
		if kind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			return kind, contracts.ResolveEffectiveProviderID("", kind)
		}
		// 支持在 harness_kind 参数中直接传入 25 款精选或 custom:<slug> provider_id。
		pid := contracts.NormalizeProviderID(trimmedKind)
		return contracts.HarnessKindForProviderID(pid), pid
	}
	if parentRec != nil {
		return parentRec.HarnessKind, contracts.ResolveEffectiveProviderID(parentRec.ProviderID, parentRec.HarnessKind)
	}
	return corev1.HarnessKind_HARNESS_KIND_BAMBOO, "bamboo"
}

func parseHarnessKindString(raw string) corev1.HarnessKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "bamboo":
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO
	case "acp":
		return corev1.HarnessKind_HARNESS_KIND_ACP
	case "antigravity":
		return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
	case "pi":
		return corev1.HarnessKind_HARNESS_KIND_PI
	case "claude_code", "claude-code", "claude":
		return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE
	case "codex":
		return corev1.HarnessKind_HARNESS_KIND_CODEX
	default:
		return corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED
	}
}

func sameCleanPath(a, b string) bool {
	ca := filepath.Clean(strings.TrimSpace(a))
	cb := filepath.Clean(strings.TrimSpace(b))
	if ca == cb {
		return true
	}
	ea, errA := filepath.EvalSymlinks(ca)
	eb, errB := filepath.EvalSymlinks(cb)
	if errA == nil && errB == nil && filepath.Clean(ea) == filepath.Clean(eb) {
		return true
	}
	fiA, errA := os.Stat(ca)
	fiB, errB := os.Stat(cb)
	return errA == nil && errB == nil && os.SameFile(fiA, fiB)
}

// atomicSubSessionScopeExecutor 描述 [project.ScopeArbiter] 提供的原子锁保护子挂载与受控 Worktree 切换扩展接口，
// 避免破坏仅实现 [contracts.ScopeArbiter] 基础契约的测试替身。
type atomicSubSessionScopeExecutor interface {
	AttachSubSessionMountInScope(ctx context.Context, req contracts.SubSessionAttachInScopeRequest) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, *contracts.ScopeDecision, error)
	SwitchSubSessionWorktree(ctx context.Context, req contracts.SubSessionSwitchWorktreeRequest) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, error)
}

func (p *DaemonCorePool) resolveRepoIDByOriginPath(ctx context.Context, pm contracts.ProjectManager, originPath string) string {
	originPath = strings.TrimSpace(originPath)
	if originPath == "" || pm == nil {
		return ""
	}
	repos, err := pm.ListRegisteredRepos(ctx, "")
	if err != nil {
		return ""
	}
	for _, r := range repos {
		if r != nil && r.OriginRootPath != "" && sameCleanPath(r.OriginRootPath, originPath) {
			return r.RepoID
		}
	}
	return ""
}

func (p *DaemonCorePool) filterChildProjectsHoldingMount(
	ctx context.Context,
	pm contracts.ProjectManager,
	childProjectIDs []string,
	repoKey string,
	originRootPath string,
) []string {
	if pm == nil || len(childProjectIDs) == 0 {
		return nil
	}
	repoKey = strings.TrimSpace(repoKey)
	originRootPath = strings.TrimSpace(originRootPath)
	matched := make([]string, 0, len(childProjectIDs))
	for _, cid := range childProjectIDs {
		details, err := pm.GetProject(ctx, cid)
		if err != nil || details == nil {
			continue
		}
		holds := false
		for _, m := range details.Mounts {
			if m == nil || m.Status == contracts.MountStatusDetached {
				continue
			}
			if repoKey != "" && strings.TrimSpace(m.RepoID) == repoKey {
				holds = true
				break
			}
			if originRootPath != "" && strings.TrimSpace(m.OriginRootPath) != "" && sameCleanPath(m.OriginRootPath, originRootPath) {
				holds = true
				break
			}
		}
		if holds {
			matched = append(matched, cid)
		}
	}
	return matched
}

// findSubSessionForProject 检查目标 projectID 是否绑定有任意 SubSession（subsession_depth >= 1）。
func (p *DaemonCorePool) findSubSessionForProject(ctx context.Context, projectID string) *contracts.SessionRecord {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil
	}
	if p.store != nil {
		if recs, _, err := p.store.ListSessionsByProject(ctx, projectID, 0, 0); err == nil {
			for _, r := range recs {
				if r != nil && (r.SubSessionDepth >= contracts.MaxSubSessionDepth || strings.TrimSpace(r.ParentSessionID) != "") {
					cp := *r
					return &cp
				}
			}
		}
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	for sid, a := range p.actors {
		if a != nil && a.ProjectID() == projectID && (a.SubSessionDepth() >= contracts.MaxSubSessionDepth || a.ParentSessionID() != "") {
			return &contracts.SessionRecord{
				SessionID:       sid,
				ProjectID:       projectID,
				ParentSessionID: a.ParentSessionID(),
				SubSessionDepth: a.SubSessionDepth(),
				SubSessionState: a.SubSessionState(),
				Title:           a.Title(),
				WorkspaceRoot:   a.WorkspaceRoot(),
				EffectiveCWD:    a.currentProjectionDir(),
			}
		}
	}
	return nil
}

// hasActiveSubSessionsForProject 检查归属目标父项目的顶层父会话名下是否存在活跃子会话（running / waiting_approval）。
func (p *DaemonCorePool) hasActiveSubSessionsForProject(ctx context.Context, projectID string) (bool, string) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return false, ""
	}
	parentSessionIDs := make(map[string]struct{})
	if p.store != nil {
		if recs, _, err := p.store.ListSessionsByProject(ctx, projectID, 0, 0); err == nil {
			for _, r := range recs {
				if r != nil && r.SubSessionDepth == 0 && r.ParentSessionID == "" {
					parentSessionIDs[r.SessionID] = struct{}{}
				}
			}
		}
	}
	p.mu.RLock()
	for sid, a := range p.actors {
		if a != nil && a.ProjectID() == projectID && a.SubSessionDepth() == 0 && a.ParentSessionID() == "" {
			parentSessionIDs[sid] = struct{}{}
		}
	}
	p.mu.RUnlock()

	for parentSID := range parentSessionIDs {
		children := p.listDirectChildSessions(ctx, parentSID)
		for _, child := range children {
			if child == nil {
				continue
			}
			state := child.SubSessionState
			if liveState, ok := p.liveActorSubSessionState(child.SessionID); ok && liveState != "" {
				state = liveState
			}
			if state == contracts.SubSessionStateRunning || state == contracts.SubSessionStateWaitingApproval {
				return true, child.SessionID
			}
		}
	}
	return false, ""
}
