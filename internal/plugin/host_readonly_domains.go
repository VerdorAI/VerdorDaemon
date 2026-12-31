package plugin

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出只读域安全上限与脱敏策略常量
// ==============================

const (
	defaultReadWorkspaceFileBytes = 64 * 1024
	maxReadWorkspaceFileBytes     = 256 * 1024
	defaultWorkspaceDiffBytes     = 64 * 1024
	maxWorkspaceDiffBytes         = 256 * 1024
	defaultDiffContextLines       = 3
	maxDiffContextLines           = 20
	defaultSkillReadBytes         = 64 * 1024
	maxSkillReadBytes             = 128 * 1024
	quotaRefreshCooldown          = 60 * time.Second
)

// SetDomainProviders 注入全部窄领域读写适配接口，供 HostCallbackHub 与 WASM 桥接共享使用。
func (h *HostCallbackHub) SetDomainProviders(p HostDomainProviders) {
	h.mu.Lock()
	h.domains = p
	h.mu.Unlock()
}

func (h *HostCallbackHub) domainProviders() HostDomainProviders {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.domains
}

// ==============================
// 1. host.session_read@v1（6 个只读 RPC）
// ==============================

// GetSessionContext 校验入站令牌后委托 [HostCallbackHub.GetSessionContextForAuth]。
func (h *HostCallbackHub) GetSessionContext(ctx context.Context, req *pluginv1.GetSessionContextRequest) (*pluginv1.GetSessionContextResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSessionContextForAuth(ctx, auth, req)
}

// GetSessionContextForAuth 返回授权会话的脱敏只读元数据上下文（屏蔽物理路径、正文与外部 Session ID）。
func (h *HostCallbackHub) GetSessionContextForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetSessionContextRequest) (*pluginv1.GetSessionContextResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionRead, "session:context") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:context permission (host.session_read@v1)", auth.PluginID))
	}
	sessionID, err := auth.resolveSessionID(req.GetSessionId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().SessionReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session reader unavailable")
	}
	projID := auth.Scope.ProjectID
	sc, err := reader.GetSessionContext(ctx, projID, sessionID)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if projID != "" && sc != nil && sc.GetProjectId() != "" && sc.GetProjectId() != projID {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session belongs to another project")
	}
	return &pluginv1.GetSessionContextResponse{Context: sc}, nil
}

// GetSessionRuntimeState 校验入站令牌后委托 [HostCallbackHub.GetSessionRuntimeStateForAuth]。
func (h *HostCallbackHub) GetSessionRuntimeState(ctx context.Context, req *pluginv1.GetSessionRuntimeStateRequest) (*pluginv1.GetSessionRuntimeStateResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSessionRuntimeStateForAuth(ctx, auth, req)
}

// GetSessionRuntimeStateForAuth 查询授权会话的权威运行态（phase、运行中标志、排队/审批计数）。
func (h *HostCallbackHub) GetSessionRuntimeStateForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetSessionRuntimeStateRequest) (*pluginv1.GetSessionRuntimeStateResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionRead, "session:state") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:state permission (host.session_read@v1)", auth.PluginID))
	}
	sessionID, err := auth.resolveSessionID(req.GetSessionId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().SessionReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session reader unavailable")
	}
	st, err := reader.GetSessionRuntimeState(ctx, auth.Scope.ProjectID, sessionID)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.GetSessionRuntimeStateResponse{State: st}, nil
}

// ListScopedSessions 校验入站令牌后委托 [HostCallbackHub.ListScopedSessionsForAuth]。
func (h *HostCallbackHub) ListScopedSessions(ctx context.Context, req *pluginv1.ListScopedSessionsRequest) (*pluginv1.ListScopedSessionsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListScopedSessionsForAuth(ctx, auth, req)
}

// ListScopedSessionsForAuth 仅列举当前授权项目作用域内的脱敏会话摘要列表。
func (h *HostCallbackHub) ListScopedSessionsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListScopedSessionsRequest) (*pluginv1.ListScopedSessionsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionRead, "session:list") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:list permission (host.session_read@v1)", auth.PluginID))
	}
	reader := h.domainProviders().SessionReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session reader unavailable")
	}
	limit := clampLimit(req.GetLimit(), 30, 100)
	sessions, nextCursor, err := reader.ListScopedSessions(ctx, auth.Scope.ProjectID, req.GetIncludeArchived(), limit, req.GetCursor())
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ListScopedSessionsResponse{
		Sessions:   sessions,
		NextCursor: nextCursor,
	}, nil
}

// GetSessionRecap 校验入站令牌后委托 [HostCallbackHub.GetSessionRecapForAuth]。
func (h *HostCallbackHub) GetSessionRecap(ctx context.Context, req *pluginv1.GetSessionRecapRequest) (*pluginv1.GetSessionRecapResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetSessionRecapForAuth(ctx, auth, req)
}

// GetSessionRecapForAuth 读取授权会话的 Recap 摘要。
func (h *HostCallbackHub) GetSessionRecapForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetSessionRecapRequest) (*pluginv1.GetSessionRecapResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionRead, "session:recap") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:recap permission (host.session_read@v1)", auth.PluginID))
	}
	sessionID, err := auth.resolveSessionID(req.GetSessionId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().SessionReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session reader unavailable")
	}
	recap, found, err := reader.GetSessionRecap(ctx, auth.Scope.ProjectID, sessionID)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.GetSessionRecapResponse{Found: found, Recap: recap}, nil
}

// ListSessionCommands 校验入站令牌后委托 [HostCallbackHub.ListSessionCommandsForAuth]。
func (h *HostCallbackHub) ListSessionCommands(ctx context.Context, req *pluginv1.ListSessionCommandsRequest) (*pluginv1.ListSessionCommandsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListSessionCommandsForAuth(ctx, auth, req)
}

// ListSessionCommandsForAuth 列举授权会话可见的命令清单。
func (h *HostCallbackHub) ListSessionCommandsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListSessionCommandsRequest) (*pluginv1.ListSessionCommandsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionRead, "session:commands") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks session:commands permission (host.session_read@v1)", auth.PluginID))
	}
	sessionID, err := auth.resolveSessionID(req.GetSessionId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().SessionReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session reader unavailable")
	}
	cmds, err := reader.ListSessionCommands(ctx, auth.Scope.ProjectID, sessionID)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ListSessionCommandsResponse{Commands: cmds}, nil
}

// ListSubSessions 校验入站令牌后委托 [HostCallbackHub.ListSubSessionsForAuth]。
func (h *HostCallbackHub) ListSubSessions(ctx context.Context, req *pluginv1.ListSubSessionsRequest) (*pluginv1.ListSubSessionsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListSubSessionsForAuth(ctx, auth, req)
}

// ListSubSessionsForAuth 返回授权父会话下派生的 SubSession 只读状态树（不含 handback 正文）。
func (h *HostCallbackHub) ListSubSessionsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListSubSessionsRequest) (*pluginv1.ListSubSessionsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostSessionRead, "subsession:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks subsession:read permission (host.session_read@v1)", auth.PluginID))
	}
	parentID, err := auth.resolveSessionID(req.GetParentSessionId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().SessionReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session reader unavailable")
	}
	subs, err := reader.ListSubSessions(ctx, auth.Scope.ProjectID, parentID, clampLimit(req.GetLimit(), 50, 100))
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ListSubSessionsResponse{Subsessions: subs}, nil
}

// ==============================
// 2. host.project@v1（1 个只读 RPC）
// ==============================

// GetProjectTopology 校验入站令牌后委托 [HostCallbackHub.GetProjectTopologyForAuth]。
func (h *HostCallbackHub) GetProjectTopology(ctx context.Context, req *pluginv1.GetProjectTopologyRequest) (*pluginv1.GetProjectTopologyResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetProjectTopologyForAuth(ctx, auth, req)
}

// GetProjectTopologyForAuth 返回当前授权虚拟项目的多仓逻辑拓扑（严格剥离宿主机绝对物理路径）。
func (h *HostCallbackHub) GetProjectTopologyForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetProjectTopologyRequest) (*pluginv1.GetProjectTopologyResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostProject, "project:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks project:read permission (host.project@v1)", auth.PluginID))
	}
	projectID, err := auth.resolveProjectID(req.GetProjectId())
	if err != nil {
		return nil, err
	}
	// 欢迎态草稿只读多仓作用域直接投影 DraftMounts，且禁止通过显式 project_id 越权探查已持久化项目（design/0102）。
	if auth.Scope.IsDraftScope {
		if projectID != "" {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "explicit project_id is forbidden in welcome draft scope")
		}
		layoutMode := contracts.ProjectLayoutEmpty
		if len(auth.Scope.DraftMounts) == 1 {
			layoutMode = contracts.ProjectLayoutSingle
		} else if len(auth.Scope.DraftMounts) > 1 {
			layoutMode = contracts.ProjectLayoutMulti
		}
		return &pluginv1.GetProjectTopologyResponse{
			Project: &pluginv1.PluginProjectTopology{
				ProjectId:   "",
				DisplayName: "",
				LayoutMode:  layoutMode,
				Mounts:      cloneDraftMounts(auth.Scope.DraftMounts),
			},
		}, nil
	}
	if projectID == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "project_id is required")
	}
	reader := h.domainProviders().ProjectReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "project reader unavailable")
	}
	topo, err := reader.GetProjectTopology(ctx, projectID)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.GetProjectTopologyResponse{Project: topo}, nil
}

// ==============================
// 3. host.workspace@v1 只读子集（3 个只读 RPC）
// ==============================

// ListWorkspaceDirectory 校验入站令牌后委托 [HostCallbackHub.ListWorkspaceDirectoryForAuth]。
func (h *HostCallbackHub) ListWorkspaceDirectory(ctx context.Context, req *pluginv1.ListWorkspaceDirectoryRequest) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListWorkspaceDirectoryForAuth(ctx, auth, req)
}

// ListWorkspaceDirectoryForAuth 在授权 Mount 内受控列举目录项，自动过滤敏感凭据路径并禁止路径穿越。
func (h *HostCallbackHub) ListWorkspaceDirectoryForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListWorkspaceDirectoryRequest) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWorkspace, "workspace:list") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks workspace:list permission (host.workspace@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	relPath, err := sanitizePluginRelativePath(req.GetRelativePath(), true)
	if err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error())
	}
	if relPath != "" && isBlockedSensitivePath(relPath) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "access to sensitive credential path is blocked")
	}
	reader := h.domainProviders().WorkspaceReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace reader unavailable")
	}
	resp, err := reader.ListWorkspaceDirectory(ctx, auth.Scope.ProjectID, mountID, relPath, clampLimit(req.GetLimit(), 100, 500), req.GetCursor())
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp != nil && len(resp.Entries) > 0 {
		filtered := make([]*pluginv1.PluginWorkspaceEntry, 0, len(resp.Entries))
		for _, ent := range resp.Entries {
			if ent == nil || isBlockedSensitivePath(ent.GetRelativePath()) || isBlockedSensitivePath(ent.GetName()) {
				continue
			}
			filtered = append(filtered, ent)
		}
		resp.Entries = filtered
	}
	return resp, nil
}

// ReadWorkspaceFile 校验入站令牌后委托 [HostCallbackHub.ReadWorkspaceFileForAuth]。
func (h *HostCallbackHub) ReadWorkspaceFile(ctx context.Context, req *pluginv1.ReadWorkspaceFileRequest) (*pluginv1.ReadWorkspaceFileResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ReadWorkspaceFileForAuth(ctx, auth, req)
}

// ReadWorkspaceFileForAuth 限长读取授权 Mount 内的非敏感文件内容，屏蔽 .env/凭据文件并钳制最大读取字节数。
func (h *HostCallbackHub) ReadWorkspaceFileForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReadWorkspaceFileRequest) (*pluginv1.ReadWorkspaceFileResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWorkspace, "workspace:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks workspace:read permission (host.workspace@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	relPath, err := sanitizePluginRelativePath(req.GetRelativePath(), false)
	if err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error())
	}
	if isBlockedSensitivePath(relPath) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "reading sensitive credential files is forbidden")
	}
	reader := h.domainProviders().WorkspaceReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace reader unavailable")
	}
	maxBytes := clampLimit(req.GetMaxBytes(), defaultReadWorkspaceFileBytes, maxReadWorkspaceFileBytes)
	resp, err := reader.ReadWorkspaceFile(ctx, auth.Scope.ProjectID, mountID, relPath, maxBytes, req.GetStartLine(), req.GetEndLine())
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp != nil && len(resp.Content) > int(maxBytes) {
		resp.Content = resp.Content[:maxBytes]
		resp.Truncated = true
	}
	return resp, nil
}

// CompleteWorkspaceMention 校验入站令牌后委托 [HostCallbackHub.CompleteWorkspaceMentionForAuth]。
func (h *HostCallbackHub) CompleteWorkspaceMention(ctx context.Context, req *pluginv1.CompleteWorkspaceMentionRequest) (*pluginv1.CompleteWorkspaceMentionResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.CompleteWorkspaceMentionForAuth(ctx, auth, req)
}

// CompleteWorkspaceMentionForAuth 在授权 Mount 内检索非敏感文件路径 Mention 候选项。
func (h *HostCallbackHub) CompleteWorkspaceMentionForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.CompleteWorkspaceMentionRequest) (*pluginv1.CompleteWorkspaceMentionResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWorkspace, "workspace:mention") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks workspace:mention permission (host.workspace@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().WorkspaceReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace reader unavailable")
	}
	cands, err := reader.CompleteWorkspaceMention(ctx, auth.Scope.ProjectID, mountID, strings.TrimSpace(req.GetQuery()), clampLimit(req.GetLimit(), 20, 50))
	if err != nil {
		return nil, mapDomainErr(err)
	}
	filtered := make([]*pluginv1.PluginWorkspaceMentionCandidate, 0, len(cands))
	for _, c := range cands {
		if c == nil || isBlockedSensitivePath(c.GetRelativePath()) {
			continue
		}
		filtered = append(filtered, c)
	}
	return &pluginv1.CompleteWorkspaceMentionResponse{Candidates: filtered}, nil
}

// ==============================
// 4. host.git@v1 只读子集（3 个只读 RPC）
// ==============================

// GetGitSummary 校验入站令牌后委托 [HostCallbackHub.GetGitSummaryForAuth]。
func (h *HostCallbackHub) GetGitSummary(ctx context.Context, req *pluginv1.GetGitSummaryRequest) (*pluginv1.GetGitSummaryResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetGitSummaryForAuth(ctx, auth, req)
}

// GetGitSummaryForAuth 返回授权 Mount 的权威 Git 状态与未推送提交列表。
func (h *HostCallbackHub) GetGitSummaryForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetGitSummaryRequest) (*pluginv1.GetGitSummaryResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:status") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks git:status permission (host.git@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().GitReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "git reader unavailable")
	}
	summary, err := reader.GetGitSummary(ctx, auth.Scope.ProjectID, mountID)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.GetGitSummaryResponse{Summary: summary}, nil
}

// GetWorkspaceFileDiff 校验入站令牌后委托 [HostCallbackHub.GetWorkspaceFileDiffForAuth]。
func (h *HostCallbackHub) GetWorkspaceFileDiff(ctx context.Context, req *pluginv1.GetWorkspaceFileDiffRequest) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetWorkspaceFileDiffForAuth(ctx, auth, req)
}

// GetWorkspaceFileDiffForAuth 返回授权 Mount 内指定非敏感文件的限长 Unified Diff。
func (h *HostCallbackHub) GetWorkspaceFileDiffForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetWorkspaceFileDiffRequest) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:diff") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks git:diff permission (host.git@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	relPath, err := sanitizePluginRelativePath(req.GetRelativePath(), false)
	if err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error())
	}
	if isBlockedSensitivePath(relPath) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "diff of sensitive credential files is forbidden")
	}
	reader := h.domainProviders().GitReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "git reader unavailable")
	}
	ctxLines := req.GetContextLines()
	if ctxLines == 0 {
		ctxLines = defaultDiffContextLines
	}
	if ctxLines > maxDiffContextLines {
		ctxLines = maxDiffContextLines
	}
	maxBytes := clampLimit(req.GetMaxBytes(), defaultWorkspaceDiffBytes, maxWorkspaceDiffBytes)
	resp, err := reader.GetWorkspaceFileDiff(ctx, auth.Scope.ProjectID, mountID, relPath, req.GetStaged(), ctxLines, maxBytes)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp != nil && len(resp.UnifiedDiff) > int(maxBytes) {
		resp.UnifiedDiff = resp.UnifiedDiff[:maxBytes]
		resp.Truncated = true
	}
	return resp, nil
}

// ListWorktreeTopology 校验入站令牌后委托 [HostCallbackHub.ListWorktreeTopologyForAuth]。
func (h *HostCallbackHub) ListWorktreeTopology(ctx context.Context, req *pluginv1.ListWorktreeTopologyRequest) (*pluginv1.ListWorktreeTopologyResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListWorktreeTopologyForAuth(ctx, auth, req)
}

// ListWorktreeTopologyForAuth 返回授权仓库脱敏后的 Worktree 逻辑别名拓扑（严禁暴露物理路径）。
func (h *HostCallbackHub) ListWorktreeTopologyForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListWorktreeTopologyRequest) (*pluginv1.ListWorktreeTopologyResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:worktrees") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks git:worktrees permission (host.git@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	reader := h.domainProviders().GitReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "git reader unavailable")
	}
	wts, err := reader.ListWorktreeTopology(ctx, auth.Scope.ProjectID, mountID)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ListWorktreeTopologyResponse{
		MountId:   mountID,
		Worktrees: wts,
	}, nil
}

// ==============================
// 5. host.usage@v1（3 个只读/限流刷新 RPC）
// ==============================

// GetUsageSummary 校验入站令牌后委托 [HostCallbackHub.GetUsageSummaryForAuth]。
func (h *HostCallbackHub) GetUsageSummary(ctx context.Context, req *pluginv1.GetUsageSummaryRequest) (*pluginv1.GetUsageSummaryResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetUsageSummaryForAuth(ctx, auth, req)
}

// GetUsageSummaryForAuth 按授权作用域返回原生聚合的 Token 与估算费用汇总（不返回 top_sessions）。
func (h *HostCallbackHub) GetUsageSummaryForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetUsageSummaryRequest) (*pluginv1.GetUsageSummaryResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	scope := req.GetScope()
	if scope == pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_UNSPECIFIED {
		scope = pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_PROJECT
	}
	requiredPerm := "usage:project"
	if scope == pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_GLOBAL {
		requiredPerm = "usage:global"
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUsage, requiredPerm) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks %s permission (host.usage@v1)", auth.PluginID, requiredPerm))
	}
	if scope == pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_PROJECT && strings.TrimSpace(auth.Scope.ProjectID) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "project-scoped usage requires an active project scope")
	}
	reader := h.domainProviders().UsageReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "usage reader unavailable")
	}
	windowDays := req.GetWindowDays()
	if windowDays <= 0 {
		windowDays = 30
	}
	if windowDays > 365 {
		windowDays = 365
	}
	resp, err := reader.GetUsageSummary(ctx, scope, auth.Scope.ProjectID, windowDays)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return resp, nil
}

// GetProviderQuota 校验入站令牌后委托 [HostCallbackHub.GetProviderQuotaForAuth]。
func (h *HostCallbackHub) GetProviderQuota(ctx context.Context, req *pluginv1.GetProviderQuotaRequest) (*pluginv1.GetProviderQuotaResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetProviderQuotaForAuth(ctx, auth, req)
}

// GetProviderQuotaForAuth 返回脱敏后的 Provider 配额窗口（强制剥离 masked_account、diagnostic_code 与 top_sessions）。
func (h *HostCallbackHub) GetProviderQuotaForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetProviderQuotaRequest) (*pluginv1.GetProviderQuotaResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUsage, "quota:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks quota:read permission (host.usage@v1)", auth.PluginID))
	}
	reader := h.domainProviders().UsageReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "usage reader unavailable")
	}
	quotas, err := reader.GetProviderQuota(ctx, strings.TrimSpace(req.GetProviderId()))
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.GetProviderQuotaResponse{Quotas: quotas}, nil
}

// RequestQuotaRefresh 校验入站令牌后委托 [HostCallbackHub.RequestQuotaRefreshForAuth]。
func (h *HostCallbackHub) RequestQuotaRefresh(ctx context.Context, req *pluginv1.RequestQuotaRefreshRequest) (*pluginv1.RequestQuotaRefreshResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.RequestQuotaRefreshForAuth(ctx, auth, req)
}

// RequestQuotaRefreshForAuth 触发受宿主冷却限流保护的配额刷新（每 (plugin, provider) 60s 冷却）。
func (h *HostCallbackHub) RequestQuotaRefreshForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.RequestQuotaRefreshRequest) (*pluginv1.RequestQuotaRefreshResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostUsage, "quota:refresh") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks quota:refresh permission (host.usage@v1)", auth.PluginID))
	}
	providerID := strings.TrimSpace(req.GetProviderId())
	if providerID == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "provider_id is required")
	}
	reader := h.domainProviders().UsageReader
	if reader == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "usage reader unavailable")
	}

	now := time.Now()
	cooldownKey := auth.PluginID + "\x00" + providerID
	h.rateMu.Lock()
	if h.quotaCooldowns == nil {
		h.quotaCooldowns = make(map[string]time.Time)
	}
	if last, ok := h.quotaCooldowns[cooldownKey]; ok {
		nextAllowed := last.Add(quotaRefreshCooldown)
		if now.Before(nextAllowed) {
			retryMs := nextAllowed.Sub(now).Milliseconds()
			if retryMs < 1 {
				retryMs = 1
			}
			h.rateMu.Unlock()
			return nil, pluginErrInfo(&pluginv1.PluginErrorInfo{
				Code:         pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_RATE_LIMITED,
				Message:      fmt.Sprintf("quota refresh for provider %q is in cooldown", providerID),
				RetryAfterMs: retryMs,
			})
		}
	}
	h.quotaCooldowns[cooldownKey] = now
	h.rateMu.Unlock()

	if err := reader.RequestQuotaRefresh(ctx, providerID); err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.RequestQuotaRefreshResponse{
		Accepted:          true,
		NextAllowedUnixMs: now.Add(quotaRefreshCooldown).UnixMilli(),
	}, nil
}

// ==============================
// 6. host.catalog@v1（6 个只读生态目录 RPC）
// ==============================

// GetHostCatalog 校验入站令牌后委托 [HostCallbackHub.GetHostCatalogForAuth]。
func (h *HostCallbackHub) GetHostCatalog(ctx context.Context, req *pluginv1.GetHostCatalogRequest) (*pluginv1.GetHostCatalogResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetHostCatalogForAuth(ctx, auth, req)
}

// GetHostCatalogForAuth 返回宿主能力清单、可用 Harness 与本地缓存 Provider 目录（严禁远端探测）。
func (h *HostCallbackHub) GetHostCatalogForAuth(ctx context.Context, auth *PluginSessionAuth, _ *pluginv1.GetHostCatalogRequest) (*pluginv1.GetHostCatalogResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostCatalog, "catalog:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks catalog:read permission (host.catalog@v1)", auth.PluginID))
	}
	reader := h.domainProviders().CatalogReader
	if reader == nil {
		return &pluginv1.GetHostCatalogResponse{
			HostProtocolVersion: pluginsdk.ProtocolVersion,
			SupportedAbilities:  append([]string(nil), HostSupportedAbilities...),
		}, nil
	}
	resp, err := reader.GetHostCatalog(ctx)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp != nil && len(resp.SupportedAbilities) == 0 {
		resp.SupportedAbilities = append([]string(nil), HostSupportedAbilities...)
	}
	return resp, nil
}

// ResolveModelMetadata 校验入站令牌后委托 [HostCallbackHub.ResolveModelMetadataForAuth]。
func (h *HostCallbackHub) ResolveModelMetadata(ctx context.Context, req *pluginv1.ResolveModelMetadataRequest) (*pluginv1.ResolveModelMetadataResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ResolveModelMetadataForAuth(ctx, auth, req)
}

// ResolveModelMetadataForAuth 仅从宿主本地缓存解析模型元数据，绝不触发远端网络请求。
func (h *HostCallbackHub) ResolveModelMetadataForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ResolveModelMetadataRequest) (*pluginv1.ResolveModelMetadataResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostCatalog, "catalog:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks catalog:read permission (host.catalog@v1)", auth.PluginID))
	}
	if req == nil || strings.TrimSpace(req.GetModelId()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "model_id is required")
	}
	reader := h.domainProviders().CatalogReader
	if reader == nil {
		return &pluginv1.ResolveModelMetadataResponse{Found: false}, nil
	}
	meta, found, err := reader.ResolveModelMetadata(ctx, strings.TrimSpace(req.GetProviderId()), strings.TrimSpace(req.GetModelId()))
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ResolveModelMetadataResponse{Found: found, Metadata: meta}, nil
}

// ListAvailableSkills 校验入站令牌后委托 [HostCallbackHub.ListAvailableSkillsForAuth]。
func (h *HostCallbackHub) ListAvailableSkills(ctx context.Context, req *pluginv1.ListAvailableSkillsRequest) (*pluginv1.ListAvailableSkillsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListAvailableSkillsForAuth(ctx, auth, req)
}

// ListAvailableSkillsForAuth 列举当前会话作用域可见的 Skill 摘要列表。
func (h *HostCallbackHub) ListAvailableSkillsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListAvailableSkillsRequest) (*pluginv1.ListAvailableSkillsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostCatalog, "skills:list") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks skills:list permission (host.catalog@v1)", auth.PluginID))
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID != "" {
		if err := rejectIfDraftScope(auth); err != nil {
			return nil, err
		}
	}
	if auth.Scope.BoundSessionID != "" {
		var scopeErr error
		sessionID, scopeErr = auth.resolveSessionID(sessionID)
		if scopeErr != nil {
			return nil, scopeErr
		}
	}
	reader := h.domainProviders().CatalogReader
	if reader == nil {
		return &pluginv1.ListAvailableSkillsResponse{}, nil
	}
	skills, err := reader.ListAvailableSkills(ctx, auth.Scope.ProjectID, sessionID, strings.TrimSpace(req.GetQuery()), clampLimit(req.GetLimit(), 50, 200))
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ListAvailableSkillsResponse{Skills: skills}, nil
}

// ReadSkillResource 校验入站令牌后委托 [HostCallbackHub.ReadSkillResourceForAuth]。
func (h *HostCallbackHub) ReadSkillResource(ctx context.Context, req *pluginv1.ReadSkillResourceRequest) (*pluginv1.ReadSkillResourceResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ReadSkillResourceForAuth(ctx, auth, req)
}

// ReadSkillResourceForAuth 限长读取当前会话作用域可见 Skill 的正文内容。
func (h *HostCallbackHub) ReadSkillResourceForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReadSkillResourceRequest) (*pluginv1.ReadSkillResourceResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostCatalog, "skills:read") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks skills:read permission (host.catalog@v1)", auth.PluginID))
	}
	if req == nil || strings.TrimSpace(req.GetSkillName()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "skill_name is required")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if sessionID != "" {
		if err := rejectIfDraftScope(auth); err != nil {
			return nil, err
		}
	}
	if auth.Scope.BoundSessionID != "" {
		var scopeErr error
		sessionID, scopeErr = auth.resolveSessionID(sessionID)
		if scopeErr != nil {
			return nil, scopeErr
		}
	}
	reader := h.domainProviders().CatalogReader
	if reader == nil {
		return &pluginv1.ReadSkillResourceResponse{Found: false}, nil
	}
	maxBytes := clampLimit(req.GetMaxBytes(), defaultSkillReadBytes, maxSkillReadBytes)
	resp, err := reader.ReadSkillResource(ctx, auth.Scope.ProjectID, sessionID, strings.TrimSpace(req.GetSkillName()), maxBytes)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp != nil && len(resp.Content) > int(maxBytes) {
		resp.Content = resp.Content[:maxBytes]
		resp.Truncated = true
	}
	return resp, nil
}

// ListMcpCatalog 校验入站令牌后委托 [HostCallbackHub.ListMcpCatalogForAuth]。
func (h *HostCallbackHub) ListMcpCatalog(ctx context.Context, req *pluginv1.ListMcpCatalogRequest) (*pluginv1.ListMcpCatalogResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListMcpCatalogForAuth(ctx, auth, req)
}

// ListMcpCatalogForAuth 返回已剥离启动参数、环境变量与原始错误的 MCP 只读健康与工具名目录。
func (h *HostCallbackHub) ListMcpCatalogForAuth(ctx context.Context, auth *PluginSessionAuth, _ *pluginv1.ListMcpCatalogRequest) (*pluginv1.ListMcpCatalogResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostCatalog, "mcp:catalog") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks mcp:catalog permission (host.catalog@v1)", auth.PluginID))
	}
	reader := h.domainProviders().CatalogReader
	if reader == nil {
		return &pluginv1.ListMcpCatalogResponse{}, nil
	}
	servers, err := reader.ListMcpCatalog(ctx)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ListMcpCatalogResponse{Servers: servers}, nil
}

// ListBackgroundTaskStatus 校验入站令牌后委托 [HostCallbackHub.ListBackgroundTaskStatusForAuth]。
func (h *HostCallbackHub) ListBackgroundTaskStatus(ctx context.Context, req *pluginv1.ListBackgroundTaskStatusRequest) (*pluginv1.ListBackgroundTaskStatusResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListBackgroundTaskStatusForAuth(ctx, auth, req)
}

// ListBackgroundTaskStatusForAuth 返回授权作用域内的后台任务脱敏状态（强制剥离 command 原文、物理路径与 PTY 输出）。
func (h *HostCallbackHub) ListBackgroundTaskStatusForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListBackgroundTaskStatusRequest) (*pluginv1.ListBackgroundTaskStatusResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostCatalog, "background:status") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks background:status permission (host.catalog@v1)", auth.PluginID))
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if auth.Scope.BoundSessionID != "" {
		var scopeErr error
		sessionID, scopeErr = auth.resolveSessionID(sessionID)
		if scopeErr != nil {
			return nil, scopeErr
		}
	}
	reader := h.domainProviders().CatalogReader
	if reader == nil {
		return &pluginv1.ListBackgroundTaskStatusResponse{}, nil
	}
	tasks, err := reader.ListBackgroundTaskStatus(ctx, auth.Scope.ProjectID, sessionID, req.GetIncludeCompleted())
	if err != nil {
		return nil, mapDomainErr(err)
	}
	return &pluginv1.ListBackgroundTaskStatusResponse{Tasks: tasks}, nil
}

// ==============================
// 私有路径净化、敏感凭据过滤与错误映射辅助
// ==============================

func sanitizePluginRelativePath(raw string, allowEmpty bool) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		if allowEmpty {
			return "", nil
		}
		return "", fmt.Errorf("relative_path is required")
	}
	if strings.ContainsRune(trimmed, '\x00') || strings.Contains(trimmed, `\`) {
		return "", fmt.Errorf("invalid relative path %q", raw)
	}
	if strings.HasPrefix(trimmed, "/") {
		return "", fmt.Errorf("absolute path %q is forbidden", raw)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." {
		if allowEmpty {
			return "", nil
		}
		return "", fmt.Errorf("relative_path must target a specific file")
	}
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("path traversal %q is forbidden", raw)
	}
	return cleaned, nil
}

// isBlockedSensitivePath 拦截高风险凭据、密钥、Git 内部目录及宿主认证文件，防止插件经工作区回调外泄机密。
func isBlockedSensitivePath(relPath string) bool {
	cleaned := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(relPath, `\`, "/")))
	if cleaned == "" {
		return false
	}
	segs := strings.Split(cleaned, "/")
	for _, seg := range segs {
		if seg == "" {
			continue
		}
		switch {
		case seg == ".git",
			seg == ".env",
			strings.HasPrefix(seg, ".env."),
			seg == "secrets.json",
			seg == "auth.json",
			seg == "id_rsa",
			seg == "id_ed25519",
			seg == ".npmrc",
			seg == ".netrc",
			seg == "credentials.json",
			seg == ".aws",
			seg == ".ssh",
			strings.HasSuffix(seg, ".pem"),
			strings.HasSuffix(seg, ".key"),
			strings.HasSuffix(seg, ".p12"),
			strings.HasSuffix(seg, ".pfx"):
			return true
		}
	}
	return false
}

func clampLimit(val, defaultVal, maxVal uint32) uint32 {
	if val == 0 {
		return defaultVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

func mapDomainErr(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return pluginsdk.StatusError(pluginsdk.ExtractPluginError(err))
	}
	var ce *contracts.CodedError
	detailJSON := ""
	if errors.As(err, &ce) && ce != nil && ce.Reason != "" {
		detailJSON = fmt.Sprintf(`{"reason":%q}`, ce.Reason)
	}
	makeInfo := func(code pluginv1.PluginErrorCode) error {
		return pluginsdk.StatusError(&pluginv1.PluginErrorInfo{
			Code:       code,
			Message:    err.Error(),
			DetailJson: detailJSON,
		})
	}
	switch {
	case errors.Is(err, contracts.ErrPermissionDenied):
		return makeInfo(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED)
	case errors.Is(err, contracts.ErrNotFound):
		return makeInfo(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND)
	case errors.Is(err, contracts.ErrInvalidArgument):
		return makeInfo(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT)
	case errors.Is(err, contracts.ErrAlreadyExists), errors.Is(err, contracts.ErrDirtyWorktree):
		return makeInfo(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT)
	case errors.Is(err, contracts.ErrPreconditionFailed):
		return makeInfo(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT)
	default:
		info := pluginsdk.ExtractPluginError(err)
		return pluginsdk.StatusError(info)
	}
}
