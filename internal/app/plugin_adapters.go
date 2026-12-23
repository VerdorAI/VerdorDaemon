package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/usage"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 私有插件宿主窄领域适配器装配（plan/0063）
// ==============================

// buildPluginDomainProviders 将 Daemon 内部各子系统封装为窄领域只读/受控写接口，
// 确保 internal/plugin 绝不直接依赖 *daemon.DaemonCorePool 或触碰未脱敏核心响应。
func (r *Runtime) buildPluginDomainProviders(
	projectMgr contracts.ProjectManager,
	usageMgr *usage.QuotaManager,
	modelCatalog *modelcatalog.Catalog,
) plugin.HostDomainProviders {
	adapter := &pluginHostAdapter{
		runtime:      r,
		projectMgr:   projectMgr,
		usageMgr:     usageMgr,
		modelCatalog: modelCatalog,
		watchPaths:   make(map[string][]string),
	}
	var artifactsFacade contracts.ArtifactServiceFacade
	if r.artifactSvc != nil {
		artifactsFacade = r.artifactSvc
	}
	return plugin.HostDomainProviders{
		ScopeResolver:    adapter,
		SessionReader:    adapter,
		ProjectReader:    adapter,
		WorkspaceReader:  adapter,
		GitReader:        adapter,
		UsageReader:      adapter,
		CatalogReader:    adapter,
		SessionDelivery:  adapter,
		WorkspaceWriter:  adapter,
		GitWriter:        adapter,
		WorkspaceWatcher: adapter,
		Artifacts:        artifactsFacade,
	}
}

// appArtifactTypeRegistry 延迟桥接 *Runtime.pluginBroker 到 [contracts.ArtifactTypeRegistry]，
// 破除 artifact.Service（需要读取插件产物类型目录）与 plugin.Broker（需要注入 HostDomainProviders.Artifacts）的构造顺序环。
type appArtifactTypeRegistry struct {
	rt *Runtime
}

var _ contracts.ArtifactTypeRegistry = (*appArtifactTypeRegistry)(nil)

func (a *appArtifactTypeRegistry) broker() *plugin.Broker {
	if a == nil || a.rt == nil {
		return nil
	}
	a.rt.mu.RLock()
	b := a.rt.pluginBroker
	a.rt.mu.RUnlock()
	return b
}

func (a *appArtifactTypeRegistry) ListPluginArtifactTypes(ctx context.Context, workspaceRoot string) []*corev1.ArtifactTypeDescriptor {
	b := a.broker()
	if b == nil {
		return nil
	}
	return b.ListPluginArtifactTypes(ctx, workspaceRoot)
}

func (a *appArtifactTypeRegistry) GetPluginArtifactTypeGuidance(ctx context.Context, typeName, referenceName, workspaceRoot, locale string) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	b := a.broker()
	if b == nil {
		return nil, contracts.ErrNotFound
	}
	return b.GetPluginArtifactTypeGuidance(ctx, typeName, referenceName, workspaceRoot, locale)
}

func (a *appArtifactTypeRegistry) ValidatePluginArtifact(ctx context.Context, pluginID, typeName string, formatVersion uint32, files []contracts.ArtifactTypeFilePreview, locale string) (*contracts.ArtifactTypeValidationResult, error) {
	b := a.broker()
	if b == nil {
		return nil, contracts.ErrNotFound
	}
	return b.ValidatePluginArtifact(ctx, pluginID, typeName, formatVersion, files, locale)
}

func (a *appArtifactTypeRegistry) DiffPluginArtifact(ctx context.Context, pluginID, typeName string, fromFormat, toFormat uint32, fromFiles, toFiles []contracts.ArtifactTypeFilePreview, locale string) ([]*corev1.ArtifactDiffEntry, error) {
	b := a.broker()
	if b == nil {
		return nil, contracts.ErrNotFound
	}
	return b.DiffPluginArtifact(ctx, pluginID, typeName, fromFormat, toFormat, fromFiles, toFiles, locale)
}

func (a *appArtifactTypeRegistry) MigratePluginArtifact(ctx context.Context, pluginID, typeName string, fromFormat, toFormat uint32, files []contracts.ArtifactTypeFilePreview, locale string) (bool, uint32, []*corev1.ArtifactFileInput, error) {
	b := a.broker()
	if b == nil {
		return false, fromFormat, nil, contracts.ErrNotFound
	}
	return b.MigratePluginArtifact(ctx, pluginID, typeName, fromFormat, toFormat, files, locale)
}

func (a *appArtifactTypeRegistry) ExportPluginArtifact(ctx context.Context, pluginID, artifactID string, version uint64, typeName string, formatVersion uint32, exportFormat string, files []contracts.ArtifactTypeFilePreview, locale string) (*contracts.ArtifactTypeExportResult, error) {
	b := a.broker()
	if b == nil {
		return nil, contracts.ErrNotFound
	}
	return b.ExportPluginArtifact(ctx, pluginID, artifactID, version, typeName, formatVersion, exportFormat, files, locale)
}

type pluginHostAdapter struct {
	runtime      *Runtime
	projectMgr   contracts.ProjectManager
	usageMgr     *usage.QuotaManager
	modelCatalog *modelcatalog.Catalog

	watchMu    sync.Mutex
	watchSeq   atomic.Uint64
	watchPaths map[string][]string // subscriptionID -> watched workspace roots
}

// ==============================
// 1. PluginScopeResolver（调用作用域绑定真源）
// ==============================

func (a *pluginHostAdapter) ResolveInvocationScope(ctx context.Context, workspaceRoot, sessionID string) (plugin.InvocationScope, error) {
	scope := plugin.InvocationScope{
		BoundSessionID: strings.TrimSpace(sessionID),
	}
	if a.runtime.corePool != nil && scope.BoundSessionID != "" {
		if snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
			SessionId: scope.BoundSessionID,
		}); err == nil && snap != nil && snap.GetSession() != nil {
			scope.ProjectID = strings.TrimSpace(snap.GetSession().GetProjectId())
			for _, m := range snap.GetSession().GetMountedRepos() {
				if id := strings.TrimSpace(m.GetMountId()); id != "" && !slices.Contains(scope.AllowedMountIDs, id) {
					scope.AllowedMountIDs = append(scope.AllowedMountIDs, id)
				}
			}
		}
	}
	if scope.ProjectID == "" && a.projectMgr != nil && strings.TrimSpace(workspaceRoot) != "" {
		if pid, mount, _, err := a.projectMgr.ResolveAuthorizedMountPath(ctx, workspaceRoot); err == nil && pid != "" {
			scope.ProjectID = pid
			if mount != nil && mount.MountID != "" && !slices.Contains(scope.AllowedMountIDs, mount.MountID) {
				scope.AllowedMountIDs = append(scope.AllowedMountIDs, mount.MountID)
			}
		}
	}
	if scope.ProjectID != "" && a.projectMgr != nil && len(scope.AllowedMountIDs) == 0 {
		if details, err := a.projectMgr.GetProject(ctx, scope.ProjectID); err == nil && details != nil {
			for _, m := range details.Mounts {
				if m != nil && m.Status != "detached" && strings.TrimSpace(m.MountID) != "" {
					scope.AllowedMountIDs = append(scope.AllowedMountIDs, m.MountID)
				}
			}
		}
	}
	return scope, nil
}

// ==============================
// 2. PluginSessionReader（host.session_read@v1 脱敏投影）
// ==============================

func (a *pluginHostAdapter) GetSessionContext(ctx context.Context, projectID, sessionID string) (*pluginv1.PluginSessionContext, error) {
	if a.runtime.corePool == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
	if err != nil {
		return nil, err
	}
	s := snap.GetSession()
	if s == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, "session not found"))
	}
	if projectID != "" && s.GetProjectId() != "" && s.GetProjectId() != projectID {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session outside project scope"))
	}
	tags := make([]string, 0, len(s.GetTags()))
	for _, t := range s.GetTags() {
		if name := strings.TrimSpace(t.GetName()); name != "" {
			tags = append(tags, name)
		}
	}
	return &pluginv1.PluginSessionContext{
		SessionId:       s.GetSessionId(),
		ProjectId:       s.GetProjectId(),
		Title:           s.GetTitle(),
		ProviderId:      s.GetModelProvider(),
		ModelId:         s.GetModelId(),
		Status:          s.GetTurnStatus().String(),
		ControlMode:     s.GetControlMode().String(),
		Archived:        s.GetArchivedUnixMs() > 0,
		Pinned:          s.GetPinned(),
		TurnCount:       s.GetLatestSeq(),
		CreatedUnixMs:   s.GetCreatedUnixMs(),
		UpdatedUnixMs:   s.GetUpdatedUnixMs(),
		Tags:            tags,
		ParentSessionId: s.GetParentSessionId(),
		SubsessionDepth: s.GetSubsessionDepth(),
	}, nil
}

func (a *pluginHostAdapter) GetSessionRuntimeState(ctx context.Context, projectID, sessionID string) (*pluginv1.PluginSessionRuntimeState, error) {
	if a.runtime.corePool == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
	if err != nil {
		return nil, err
	}
	s := snap.GetSession()
	if s == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, "session not found"))
	}
	if projectID != "" && s.GetProjectId() != "" && s.GetProjectId() != projectID {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session outside project scope"))
	}
	rs := snap.GetRuntimeState()
	isRunning := s.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_RUNNING
	activeTurn := s.GetActiveTurnId()
	phase := s.GetTurnStatus().String()
	var queued uint32
	if rs != nil {
		if rs.GetActiveTurnId() != "" {
			activeTurn = rs.GetActiveTurnId()
		}
		if rs.GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_UNSPECIFIED {
			phase = rs.GetTurnStatus().String()
			isRunning = rs.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_RUNNING
		}
		if q := rs.GetQueue(); q != nil {
			queued = uint32(len(q.GetSteering()) + len(q.GetFollowUp()))
		}
	}
	steerCap := "NONE"
	if caps := s.GetHarnessCapabilities(); caps != nil {
		steerCap = caps.GetSteerCapability().String()
	}
	return &pluginv1.PluginSessionRuntimeState{
		SessionId:           s.GetSessionId(),
		Phase:               phase,
		IsRunning:           isRunning,
		ActiveTurnId:        activeTurn,
		PendingApprovalCount: uint32(len(snap.GetPendingApprovals())),
		QueuedDeliveryCount: queued,
		ControlMode:         s.GetControlMode().String(),
		SteerCapability:     steerCap,
		UpdatedUnixMs:       s.GetUpdatedUnixMs(),
	}, nil
}

func (a *pluginHostAdapter) ListScopedSessions(ctx context.Context, projectID string, includeArchived bool, limit uint32, cursor string) ([]*pluginv1.PluginSessionSummary, string, error) {
	if a.runtime.corePool == nil {
		return nil, "", pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	offset, err := parsePluginPageCursor(cursor)
	if err != nil {
		return nil, "", pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error()))
	}
	archiveFilter := corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_EXCLUDE
	if includeArchived {
		archiveFilter = corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE
	}
	resp, err := a.runtime.corePool.ListSessions(ctx, &corev1.ListSessionsRequest{
		ProjectId:     projectID,
		ArchiveFilter: archiveFilter,
		Limit:         0,
	})
	if err != nil {
		return nil, "", err
	}
	all := make([]*pluginv1.PluginSessionSummary, 0, len(resp.GetSessions()))
	for _, s := range resp.GetSessions() {
		if s == nil {
			continue
		}
		if projectID != "" && s.GetProjectId() != projectID {
			continue
		}
		all = append(all, &pluginv1.PluginSessionSummary{
			SessionId:       s.GetSessionId(),
			ProjectId:       s.GetProjectId(),
			Title:           s.GetTitle(),
			Status:          s.GetTurnStatus().String(),
			IsRunning:       s.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_RUNNING,
			Archived:        s.GetArchivedUnixMs() > 0,
			Pinned:          s.GetPinned(),
			UpdatedUnixMs:   s.GetUpdatedUnixMs(),
			ParentSessionId: s.GetParentSessionId(),
		})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].UpdatedUnixMs != all[j].UpdatedUnixMs {
			return all[i].UpdatedUnixMs > all[j].UpdatedUnixMs
		}
		return all[i].SessionId < all[j].SessionId
	})
	if offset >= len(all) {
		return nil, "", nil
	}
	end := len(all)
	nextCursor := ""
	if limit > 0 && offset+int(limit) < end {
		end = offset + int(limit)
		nextCursor = formatPluginPageCursor(end)
	}
	return all[offset:end], nextCursor, nil
}

func (a *pluginHostAdapter) GetSessionRecap(ctx context.Context, projectID, sessionID string) (*pluginv1.PluginSessionRecap, bool, error) {
	if a.runtime.corePool == nil {
		return nil, false, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
	if err != nil {
		return nil, false, err
	}
	if projectID != "" && snap.GetSession().GetProjectId() != "" && snap.GetSession().GetProjectId() != projectID {
		return nil, false, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session outside project scope"))
	}
	recap := snap.GetRecap()
	if recap == nil {
		return nil, false, nil
	}
	highlights := make([]string, 0, len(recap.GetDone())+len(recap.GetNext())+len(recap.GetBlockers()))
	highlights = append(highlights, recap.GetDone()...)
	highlights = append(highlights, recap.GetNext()...)
	highlights = append(highlights, recap.GetBlockers()...)
	summary := strings.Join(recap.GetDone(), "; ")
	if summary == "" && len(highlights) > 0 {
		summary = highlights[0]
	}
	return &pluginv1.PluginSessionRecap{
		SessionId:        sessionID,
		Summary:          summary,
		Highlights:       highlights,
		CoveredTurnCount: recap.GetThroughSeq(),
		GeneratedUnixMs:  recap.GetGeneratedUnixMs(),
	}, true, nil
}

func (a *pluginHostAdapter) ListSessionCommands(ctx context.Context, projectID, sessionID string) ([]*pluginv1.PluginVisibleCommand, error) {
	if a.runtime.corePool == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	if projectID != "" {
		if snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID}); err == nil && snap != nil {
			if sp := snap.GetSession().GetProjectId(); sp != "" && sp != projectID {
				return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session outside project scope"))
			}
		}
	}
	cmds, err := a.runtime.corePool.ListCommandsForSession(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	out := make([]*pluginv1.PluginVisibleCommand, 0, len(cmds))
	for _, c := range cmds {
		if c == nil {
			continue
		}
		out = append(out, &pluginv1.PluginVisibleCommand{
			Name:        c.GetName(),
			Description: c.GetDescription(),
			Category:    c.GetSource(),
			Source:      c.GetSource(),
		})
	}
	return out, nil
}

func (a *pluginHostAdapter) ListSubSessions(ctx context.Context, projectID, parentSessionID string, limit uint32) ([]*pluginv1.PluginSubSessionSummary, error) {
	if a.runtime.corePool == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	resp, err := a.runtime.corePool.ListSessions(ctx, &corev1.ListSessionsRequest{
		ProjectId:          projectID,
		ParentSessionId:    parentSessionID,
		IncludeSubsessions: true,
		ArchiveFilter:      corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_INCLUDE,
		Limit:              limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]*pluginv1.PluginSubSessionSummary, 0)
	for _, s := range resp.GetSessions() {
		if s == nil || s.GetParentSessionId() != parentSessionID {
			continue
		}
		out = append(out, &pluginv1.PluginSubSessionSummary{
			SessionId:       s.GetSessionId(),
			ParentSessionId: s.GetParentSessionId(),
			Depth:           s.GetSubsessionDepth(),
			State:           s.GetSubsessionState(),
			ProviderId:      s.GetModelProvider(),
			SpawnPurpose:    s.GetSpawnPurpose(),
			CreatedUnixMs:   s.GetCreatedUnixMs(),
			UpdatedUnixMs:   s.GetUpdatedUnixMs(),
		})
	}
	return out, nil
}

// ==============================
// 3. PluginProjectReader（host.project@v1 虚拟别名脱敏）
// ==============================

func (a *pluginHostAdapter) GetProjectTopology(ctx context.Context, projectID string) (*pluginv1.PluginProjectTopology, error) {
	if a.projectMgr == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "project manager unavailable"))
	}
	details, err := a.projectMgr.GetProject(ctx, projectID)
	if err != nil {
		return nil, err
	}
	if details == nil || details.Project == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, "project not found"))
	}
	mounts := make([]*pluginv1.PluginProjectMount, 0, len(details.Mounts))
	for _, m := range details.Mounts {
		if m == nil {
			continue
		}
		mounts = append(mounts, &pluginv1.PluginProjectMount{
			MountId:      m.MountID,
			MountAlias:   m.MountAlias,
			Status:       m.Status,
			IsWorktree:   m.IsWorktree,
			ActiveBranch: m.ActiveWorktreeBranch,
			SortOrder:    uint32(m.SortOrder),
		})
	}
	return &pluginv1.PluginProjectTopology{
		ProjectId:   details.Project.ProjectID,
		DisplayName: details.Project.DisplayName,
		LayoutMode:  details.Project.LayoutMode,
		Mounts:      mounts,
	}, nil
}

// ==============================
// 4. PluginWorkspaceReader / Writer & PluginGitReader / Writer
// ==============================

func (a *pluginHostAdapter) resolveMountTarget(ctx context.Context, projectID, mountID string) (targetPath, mountAlias string, isWorktree bool, err error) {
	if a.projectMgr == nil {
		return "", "", false, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "project manager unavailable"))
	}
	if projectID != "" {
		details, pErr := a.projectMgr.GetProject(ctx, projectID)
		if pErr != nil {
			return "", "", false, pErr
		}
		for _, m := range details.Mounts {
			if m != nil && m.MountID == mountID && m.Status != "detached" {
				return m.ActiveTargetPath, m.MountAlias, m.IsWorktree, nil
			}
		}
		return "", "", false, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "mount not attached to authorized project"))
	}
	if a.runtime.deps.Store != nil {
		m, mErr := a.runtime.deps.Store.GetProjectMount(ctx, mountID)
		if mErr != nil {
			return "", "", false, mErr
		}
		if m != nil && m.Status != "detached" {
			return m.ActiveTargetPath, m.MountAlias, m.IsWorktree, nil
		}
	}
	return "", "", false, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, "mount not found"))
}

func (a *pluginHostAdapter) ListWorkspaceDirectory(ctx context.Context, projectID, mountID, relativePath string, limit uint32, cursor string) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	offset, err := parsePluginPageCursor(cursor)
	if err != nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error()))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	resp, err := a.runtime.deps.Workspace.ListDirectory(ctx, targetRoot, relativePath, false)
	if err != nil {
		return nil, err
	}
	all := make([]*pluginv1.PluginWorkspaceEntry, 0, len(resp.GetEntries()))
	for _, ent := range resp.GetEntries() {
		if ent == nil {
			continue
		}
		all = append(all, &pluginv1.PluginWorkspaceEntry{
			Name:         ent.GetName(),
			RelativePath: ent.GetPath(),
			IsDir:        ent.GetIsDir(),
			SizeBytes:    int64(ent.GetSizeBytes()),
			ModUnixMs:    ent.GetModTimeUnixMs(),
		})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].IsDir != all[j].IsDir {
			return all[i].IsDir
		}
		return all[i].Name < all[j].Name
	})
	if offset >= len(all) {
		return &pluginv1.ListWorkspaceDirectoryResponse{
			MountId:      mountID,
			RelativePath: relativePath,
			Entries:      nil,
			Truncated:    resp.GetTruncated(),
		}, nil
	}
	end := len(all)
	nextCursor := ""
	truncated := resp.GetTruncated()
	if limit > 0 && offset+int(limit) < end {
		end = offset + int(limit)
		nextCursor = formatPluginPageCursor(end)
		truncated = true
	}
	return &pluginv1.ListWorkspaceDirectoryResponse{
		MountId:      mountID,
		RelativePath: relativePath,
		Entries:      all[offset:end],
		NextCursor:   nextCursor,
		Truncated:    truncated,
	}, nil
}

func (a *pluginHostAdapter) ReadWorkspaceFile(ctx context.Context, projectID, mountID, relativePath string, maxBytes, startLine, endLine uint32) (*pluginv1.ReadWorkspaceFileResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	resp, err := a.runtime.deps.Workspace.ReadWorkspaceFile(ctx, targetRoot, relativePath, 0, maxBytes, false)
	if err != nil {
		return nil, err
	}
	content := resp.GetTextContent()
	lines := strings.Split(content, "\n")
	totalLines := uint32(len(lines))
	truncated := resp.GetTruncated()
	if !resp.GetIsBinary() && (startLine > 0 || endLine > 0) {
		sIdx := 0
		if startLine > 1 {
			sIdx = int(startLine - 1)
		}
		eIdx := len(lines)
		if endLine > 0 && int(endLine) < eIdx {
			eIdx = int(endLine)
			truncated = true
		}
		if sIdx > len(lines) {
			sIdx = len(lines)
		}
		if eIdx < sIdx {
			eIdx = sIdx
		}
		content = strings.Join(lines[sIdx:eIdx], "\n")
	}
	return &pluginv1.ReadWorkspaceFileResponse{
		MountId:      mountID,
		RelativePath: relativePath,
		Content:      content,
		Sha256:       resp.GetSha256(),
		SizeBytes:    int64(resp.GetTotalBytes()),
		TotalLines:   totalLines,
		Truncated:    truncated,
		IsBinary:     resp.GetIsBinary(),
	}, nil
}

func (a *pluginHostAdapter) CompleteWorkspaceMention(ctx context.Context, projectID, mountID, query string, limit uint32) ([]*pluginv1.PluginWorkspaceMentionCandidate, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, alias, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	cands, err := a.runtime.deps.Workspace.CompleteMention(ctx, targetRoot, query, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*pluginv1.PluginWorkspaceMentionCandidate, 0, len(cands))
	for _, c := range cands {
		if c == nil {
			continue
		}
		out = append(out, &pluginv1.PluginWorkspaceMentionCandidate{
			MountId:      mountID,
			MountAlias:   alias,
			RelativePath: c.GetPath(),
			IsDir:        strings.EqualFold(c.GetKind(), "dir"),
		})
	}
	return out, nil
}

func (a *pluginHostAdapter) ApplyWorkspaceEdit(ctx context.Context, projectID, mountID, relativePath, newContent, expectedSHA256 string, createNew bool) (string, int64, error) {
	if a.runtime.deps.Workspace == nil {
		return "", 0, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return "", 0, err
	}
	// 硬红线 R19：永久禁止 force_overwrite，严格走 expected_sha256 乐观锁与物理写互斥。
	resp, err := a.runtime.deps.Workspace.WriteWorkspaceFile(ctx, targetRoot, relativePath, newContent, expectedSHA256, contracts.WriteWorkspaceFileOptions{
		CreateIfMissing: createNew,
		ForceOverwrite:  false,
	})
	if err != nil {
		return "", 0, err
	}
	if resp.GetConflict() {
		return "", 0, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT, "file changed on disk (expected_sha256 conflict)"))
	}
	return resp.GetSha256(), int64(resp.GetTotalBytes()), nil
}

func (a *pluginHostAdapter) GetGitSummary(ctx context.Context, projectID, mountID string) (*pluginv1.PluginGitSummary, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, alias, isWorktree, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	st, err := a.runtime.deps.Workspace.GitStatus(ctx, targetRoot)
	if err != nil {
		return nil, err
	}
	files := make([]*pluginv1.PluginGitChangedFile, 0, len(st.GetChanges()))
	for _, ch := range st.GetChanges() {
		if ch == nil {
			continue
		}
		files = append(files, &pluginv1.PluginGitChangedFile{
			RelativePath: ch.GetPath(),
			Status:       ch.GetStatus(),
			Staged:       ch.GetStaged(),
			Additions:    ch.GetAdditions(),
			Deletions:    ch.GetDeletions(),
		})
	}
	unpushed := make([]*pluginv1.PluginGitUnpushedCommit, 0, len(st.GetUnpushedCommits()))
	for _, c := range st.GetUnpushedCommits() {
		if c == nil {
			continue
		}
		unpushed = append(unpushed, &pluginv1.PluginGitUnpushedCommit{
			ShortSha: c.GetShortHash(),
			Subject:  c.GetSummary(),
		})
	}
	ahead := uint32(0)
	if st.GetAhead() > 0 {
		ahead = uint32(st.GetAhead())
	}
	behind := uint32(0)
	if st.GetBehind() > 0 {
		behind = uint32(st.GetBehind())
	}
	remoteHost, remoteSlug := project.DetectGitRemoteIdentity(targetRoot)
	return &pluginv1.PluginGitSummary{
		MountId:         mountID,
		MountAlias:      alias,
		IsGitRepo:       st.GetIsGitRepo(),
		Branch:          st.GetBranch(),
		HeadSha:         st.GetHeadCommit(),
		Ahead:           ahead,
		Behind:          behind,
		Clean:           !st.GetDirty(),
		IsWorktree:      isWorktree,
		ChangedFiles:    files,
		UnpushedCommits: unpushed,
		RemoteHost:      remoteHost,
		RemoteSlug:      remoteSlug,
	}, nil
}

func (a *pluginHostAdapter) GetWorkspaceFileDiff(ctx context.Context, projectID, mountID, relativePath string, staged bool, contextLines, maxBytes uint32) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	diffResp, err := a.runtime.deps.Workspace.GetFileDiff(ctx, targetRoot, relativePath, staged, contextLines, maxBytes)
	if err != nil {
		return nil, err
	}
	return &pluginv1.GetWorkspaceFileDiffResponse{
		MountId:      mountID,
		RelativePath: relativePath,
		UnifiedDiff:  diffResp.GetUnifiedDiff(),
		Additions:    diffResp.GetAdditions(),
		Deletions:    diffResp.GetDeletions(),
		Truncated:    diffResp.GetTruncated(),
		IsBinary:     diffResp.GetIsBinary(),
	}, nil
}

func (a *pluginHostAdapter) ListWorktreeTopology(ctx context.Context, projectID, mountID string) ([]*pluginv1.PluginWorktreeEntry, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, alias, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	cleanTarget := filepath.Clean(targetRoot)
	wts, err := a.runtime.deps.Workspace.ListWorktrees(ctx, targetRoot)
	if err != nil {
		return nil, err
	}
	out := make([]*pluginv1.PluginWorktreeEntry, 0, len(wts))
	for i, wt := range wts {
		if wt == nil {
			continue
		}
		// 严格脱敏物理绝对路径，仅输出逻辑别名。
		wtAlias := fmt.Sprintf("%s#wt-%d", alias, i+1)
		if wt.GetIsMain() {
			wtAlias = alias + "#main"
		} else if br := strings.TrimSpace(wt.GetBranch()); br != "" {
			wtAlias = fmt.Sprintf("%s#%s", alias, strings.ReplaceAll(br, "/", "-"))
		}
		isCurrent := filepath.Clean(wt.GetPath()) == cleanTarget
		out = append(out, &pluginv1.PluginWorktreeEntry{
			WorktreeAlias: wtAlias,
			Branch:        wt.GetBranch(),
			HeadSha:       wt.GetHeadCommit(),
			IsMain:        wt.GetIsMain(),
			IsCurrent:     isCurrent,
			IsWorktree:    !wt.GetIsMain(),
			Locked:        false,
		})
	}
	return out, nil
}

func (a *pluginHostAdapter) ExecuteGitOperation(ctx context.Context, projectID, mountID string, req *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, alias, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	switch req.GetKind() {
	case pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_STAGE:
		if _, err := a.runtime.deps.Workspace.StageWorkspaceFiles(ctx, targetRoot, req.GetRelativePaths(), false); err != nil {
			return nil, err
		}
		return &pluginv1.RequestGitOperationResponse{
			Executed: true,
			Summary:  fmt.Sprintf("staged %d file(s) in %s", len(req.GetRelativePaths()), alias),
		}, nil
	case pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT:
		if _, err := a.runtime.deps.Workspace.StageWorkspaceFiles(ctx, targetRoot, req.GetRelativePaths(), false); err != nil {
			return nil, err
		}
		sha, _, err := a.runtime.deps.Workspace.CommitWorkspaceChanges(ctx, targetRoot, req.GetCommitMessage(), false)
		if err != nil {
			return nil, err
		}
		return &pluginv1.RequestGitOperationResponse{
			Executed:  true,
			CommitSha: sha,
			Summary:   fmt.Sprintf("committed %d file(s) in %s", len(req.GetRelativePaths()), alias),
		}, nil
	case pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_WORKTREE_CREATE:
		wt, err := a.runtime.deps.Workspace.CreateWorktree(ctx, targetRoot, req.GetBranchName(), req.GetBaseRef(), "")
		if err != nil {
			return nil, err
		}
		wtAlias := fmt.Sprintf("%s#%s", alias, strings.ReplaceAll(strings.TrimSpace(wt.GetBranch()), "/", "-"))
		return &pluginv1.RequestGitOperationResponse{
			Executed:      true,
			WorktreeAlias: wtAlias,
			Summary:       fmt.Sprintf("created worktree %s", wtAlias),
		}, nil
	default:
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "unsupported git operation kind"))
	}
}

// ==============================
// 5. PluginUsageReader（host.usage@v1 强剥离账号、诊断码与 top_sessions）
// ==============================

func (a *pluginHostAdapter) GetUsageSummary(ctx context.Context, scope pluginv1.PluginUsageScope, projectID string, windowDays int64) (*pluginv1.GetUsageSummaryResponse, error) {
	if a.usageMgr == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "usage manager unavailable"))
	}
	rng := corev1.UsageTimeRange_USAGE_TIME_RANGE_30D
	if windowDays <= 7 {
		rng = corev1.UsageTimeRange_USAGE_TIME_RANGE_7D
	} else if windowDays > 30 {
		rng = corev1.UsageTimeRange_USAGE_TIME_RANGE_ALL
	}
	overview, err := a.usageMgr.GetOverview(ctx, &corev1.GetUsageOverviewRequest{Range: rng})
	if err != nil {
		return nil, err
	}
	resp := &pluginv1.GetUsageSummaryResponse{
		Scope:          scope,
		ProjectId:      projectID,
		ComputedUnixMs: time.Now().UnixMilli(),
	}
	if scope == pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_PROJECT {
		for _, row := range overview.GetTopProjects() {
			if row != nil && row.GetProjectId() == projectID {
				u := row.GetUsage()
				resp.TotalInputTokens = u.GetInputTokens()
				resp.TotalOutputTokens = u.GetOutputTokens()
				resp.TotalCacheReadTokens = u.GetCacheReadTokens()
				resp.TotalTokens = u.GetInputTokens() + u.GetOutputTokens() + u.GetCacheReadTokens()
				resp.TotalRequests = uint64(row.GetTurnCount())
				resp.EstimatedCostUsd = u.GetCostUsd()
				break
			}
		}
		return resp, nil
	}
	if sum := overview.GetLocalSummary(); sum != nil && sum.GetTotal() != nil {
		u := sum.GetTotal()
		resp.TotalInputTokens = u.GetInputTokens()
		resp.TotalOutputTokens = u.GetOutputTokens()
		resp.TotalCacheReadTokens = u.GetCacheReadTokens()
		resp.TotalTokens = u.GetInputTokens() + u.GetOutputTokens() + u.GetCacheReadTokens()
		resp.TotalRequests = uint64(sum.GetTotalTurns())
		resp.EstimatedCostUsd = u.GetCostUsd()
	}
	for _, p := range overview.GetProviders() {
		if p == nil || p.GetRangeLocalUsage() == nil {
			continue
		}
		u := p.GetRangeLocalUsage()
		resp.ByProvider = append(resp.ByProvider, &pluginv1.PluginProviderUsageBucket{
			ProviderId:       p.GetProviderId(),
			InputTokens:      u.GetInputTokens(),
			OutputTokens:     u.GetOutputTokens(),
			CacheReadTokens:  u.GetCacheReadTokens(),
			TotalTokens:      u.GetInputTokens() + u.GetOutputTokens() + u.GetCacheReadTokens(),
			RequestCount:     uint64(p.GetRangeTurnCount()),
			EstimatedCostUsd: u.GetCostUsd(),
		})
	}
	return resp, nil
}

func (a *pluginHostAdapter) GetProviderQuota(ctx context.Context, providerID string) ([]*pluginv1.PluginProviderQuota, error) {
	if a.usageMgr == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "usage manager unavailable"))
	}
	overview, err := a.usageMgr.GetOverview(ctx, &corev1.GetUsageOverviewRequest{Range: corev1.UsageTimeRange_USAGE_TIME_RANGE_7D})
	if err != nil {
		return nil, err
	}
	out := make([]*pluginv1.PluginProviderQuota, 0, len(overview.GetProviders()))
	for _, p := range overview.GetProviders() {
		if p == nil {
			continue
		}
		if providerID != "" && p.GetProviderId() != providerID {
			continue
		}
		windows := make([]*pluginv1.PluginQuotaWindow, 0, len(p.GetWindows()))
		for _, w := range p.GetWindows() {
			if w == nil {
				continue
			}
			windows = append(windows, &pluginv1.PluginQuotaWindow{
				WindowId:      w.GetWindowId(),
				Label:         w.GetLabel(),
				UsedRatio:     w.GetUsedPercent() / 100.0,
				ResetsUnixMs:  w.GetResetsAtUnixMs(),
			})
		}
		// 严守红线：强制剥离 masked_account、diagnostic_code 与 top_sessions。
		out = append(out, &pluginv1.PluginProviderQuota{
			ProviderId:      p.GetProviderId(),
			Status:          p.GetFetchStatus().String(),
			Windows:         windows,
			RefreshedUnixMs: p.GetFetchedAtUnixMs(),
		})
	}
	return out, nil
}

func (a *pluginHostAdapter) RequestQuotaRefresh(ctx context.Context, providerID string) error {
	if a.usageMgr == nil {
		return pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "usage manager unavailable"))
	}
	_, err := a.usageMgr.Refresh(ctx, &corev1.RefreshProviderQuotaRequest{
		ProviderId: providerID,
		Force:      false,
	})
	return err
}

// ==============================
// 6. PluginCatalogReader（host.catalog@v1 纯缓存 & 强脱敏）
// ==============================

func (a *pluginHostAdapter) GetHostCatalog(ctx context.Context) (*pluginv1.GetHostCatalogResponse, error) {
	resp := &pluginv1.GetHostCatalogResponse{
		HostVersion:         a.runtime.deps.DaemonVersion,
		HostProtocolVersion: pluginsdk.ProtocolVersion,
		SupportedAbilities:  append([]string(nil), plugin.HostSupportedAbilities...),
	}
	if a.runtime.deps.Harnesses != nil {
		if harnesses, hErr := a.runtime.deps.Harnesses.ListHarnesses(ctx, false); hErr == nil {
			for _, h := range harnesses {
				if h == nil {
					continue
				}
				supportsSteer := h.GetCapabilities() != nil &&
					h.GetCapabilities().GetSteerCapability() == corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
				resp.Harnesses = append(resp.Harnesses, &pluginv1.PluginHarnessInfo{
					HarnessId:           h.GetId(),
					DisplayName:         h.GetDisplayName(),
					Kind:                h.GetKind().String(),
					Available:           h.GetAvailable(),
					SupportsNativeSteer: supportsSteer,
				})
			}
		}
	}
	if a.runtime.deps.Config != nil {
		if modelsCfg, err := a.runtime.deps.Config.Models(ctx); err == nil && modelsCfg != nil {
			for pid, prov := range modelsCfg.Providers {
				models := make([]string, 0, len(prov.Models))
				for _, m := range prov.Models {
					if m.ID != "" {
						models = append(models, m.ID)
					}
				}
				resp.Providers = append(resp.Providers, &pluginv1.PluginProviderCatalogEntry{
					ProviderId:     pid,
					DisplayName:    pid,
					Configured:     true,
					CachedModelIds: models,
				})
			}
		}
	}
	return resp, nil
}

func (a *pluginHostAdapter) ResolveModelMetadata(_ context.Context, providerID, modelID string) (*pluginv1.PluginModelMetadata, bool, error) {
	if a.modelCatalog == nil {
		return nil, false, nil
	}
	match, ok := a.modelCatalog.Lookup(providerID, modelID)
	if !ok || match == nil {
		return nil, false, nil
	}
	supportsVision := slices.Contains(match.Model.InputModalities, "image")
	effectiveCtx := modelcatalog.ClampContextWindowForProvider(
		providerID,
		modelID,
		match.MatchedProvider,
		match.Model.ContextWindow,
	)
	return &pluginv1.PluginModelMetadata{
		ProviderId:        match.MatchedProvider,
		ModelId:           match.Model.ID,
		DisplayName:       match.Model.Name,
		ContextWindow:     effectiveCtx,
		MaxOutputTokens:   match.Model.MaxTokens,
		SupportsVision:    supportsVision,
		SupportsTools:     match.Model.ToolCall,
		SupportsReasoning: match.Model.Reasoning,
	}, true, nil
}

func (a *pluginHostAdapter) ListAvailableSkills(ctx context.Context, projectID, sessionID, query string, limit uint32) ([]*pluginv1.PluginSkillSummary, error) {
	if a.runtime.skills == nil {
		return nil, nil
	}
	var records []contracts.SkillRecord
	var err error
	if sessionID != "" {
		records, err = a.runtime.skills.ResolveSessionSkills(ctx, sessionID, projectID, "")
	} else {
		records, err = a.runtime.skills.Discover(ctx, "", projectID)
	}
	if err != nil {
		return nil, err
	}
	q := strings.ToLower(strings.TrimSpace(query))
	out := make([]*pluginv1.PluginSkillSummary, 0, len(records))
	for _, rec := range records {
		if q != "" && !strings.Contains(strings.ToLower(rec.Name), q) && !strings.Contains(strings.ToLower(rec.Description), q) {
			continue
		}
		sourceID := rec.SourcePluginID
		if sourceID == "" {
			sourceID = rec.SourceRepoID
		}
		out = append(out, &pluginv1.PluginSkillSummary{
			Name:        rec.Name,
			Description: rec.Description,
			Scope:       rec.Scope,
			SourceId:    sourceID,
		})
		if limit > 0 && uint32(len(out)) >= limit {
			break
		}
	}
	return out, nil
}

func (a *pluginHostAdapter) ReadSkillResource(ctx context.Context, projectID, sessionID, skillName string, maxBytes uint32) (*pluginv1.ReadSkillResourceResponse, error) {
	if a.runtime.skills == nil {
		return &pluginv1.ReadSkillResourceResponse{Found: false}, nil
	}
	var (
		res *contracts.SkillReadResult
		err error
	)
	if reader, ok := a.runtime.skills.(interface {
		ReadDiscoveredSkill(ctx context.Context, workspaceRoot, projectID, sessionID, name, scope, resourcePath string) (*contracts.SkillReadResult, contracts.SkillRecord, error)
	}); ok {
		res, _, err = reader.ReadDiscoveredSkill(ctx, "", projectID, sessionID, skillName, "", "SKILL.md")
	} else {
		res, err = a.runtime.skills.ReadSkill(ctx, sessionID, skillName, "SKILL.md")
	}
	if err != nil || res == nil {
		return &pluginv1.ReadSkillResourceResponse{Found: false}, nil
	}
	content := res.Content
	truncated := res.Truncated
	if maxBytes > 0 && len(content) > int(maxBytes) {
		content = content[:maxBytes]
		truncated = true
	}
	return &pluginv1.ReadSkillResourceResponse{
		Found:     true,
		SkillName: res.Name,
		Content:   content,
		Truncated: truncated,
	}, nil
}

func (a *pluginHostAdapter) ListMcpCatalog(ctx context.Context) ([]*pluginv1.PluginMcpServerSummary, error) {
	a.runtime.mu.RLock()
	extPool := a.runtime.externalMCPPool
	a.runtime.mu.RUnlock()
	if extPool == nil {
		return nil, nil
	}
	snaps := extPool.RuntimeSnapshots(ctx)
	out := make([]*pluginv1.PluginMcpServerSummary, 0, len(snaps))
	for _, s := range snaps {
		toolNames := make([]string, 0, len(s.Tools))
		for _, t := range s.Tools {
			if t.Name != "" {
				toolNames = append(toolNames, t.Name)
			}
		}
		// 严守红线：绝不暴露 target/command/args/env/raw LastError。
		out = append(out, &pluginv1.PluginMcpServerSummary{
			Name:         s.Name,
			OriginKind:   "managed",
			HealthStatus: s.Status,
			Enabled:      s.Status != "disabled",
			ToolNames:    toolNames,
		})
	}
	return out, nil
}

func (a *pluginHostAdapter) ListBackgroundTaskStatus(ctx context.Context, _, sessionID string, includeCompleted bool) ([]*pluginv1.PluginBackgroundTaskStatus, error) {
	if a.runtime.background == nil {
		return nil, nil
	}
	resp, err := a.runtime.background.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
		SessionId: sessionID,
	})
	if err != nil {
		return nil, err
	}
	out := make([]*pluginv1.PluginBackgroundTaskStatus, 0, len(resp.GetTasks()))
	for _, t := range resp.GetTasks() {
		if t == nil {
			continue
		}
		isDone := t.GetStatus() == corev1.TaskStatus_TASK_STATUS_EXITED || t.GetStatus() == corev1.TaskStatus_TASK_STATUS_KILLED
		if !includeCompleted && isDone {
			continue
		}
		// 严守红线：强制剥离 command 原文、workspace_root 物理路径与 PTY 输出。
		finished := int64(0)
		if isDone {
			finished = t.GetUpdatedUnixMs()
		}
		out = append(out, &pluginv1.PluginBackgroundTaskStatus{
			TaskId:         t.GetTaskId(),
			SessionId:      t.GetSessionId(),
			Label:          t.GetTitle(),
			Status:         t.GetStatus().String(),
			ExitCode:       t.GetExitCode(),
			StartedUnixMs:  t.GetCreatedUnixMs(),
			FinishedUnixMs: finished,
		})
	}
	return out, nil
}

// ==============================
// 7. PluginSessionDeliveryBackend（Wave 2 受控 AUTO / ENQUEUE 投递）
// ==============================

func (a *pluginHostAdapter) DeliverSessionTurn(
	ctx context.Context,
	pluginID, projectID, sessionID, prompt string,
	mentions []string,
	intent pluginv1.PluginDeliveryIntent,
	idempotencyKey string,
) (*pluginv1.DeliverSessionTurnResponse, error) {
	if a.runtime.corePool == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	if projectID != "" {
		if snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID}); err == nil && snap != nil {
			if sp := snap.GetSession().GetProjectId(); sp != "" && sp != projectID {
				return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session outside project scope"))
			}
		}
	}
	// 严守红线 R12：仅开放 AUTO 与 ENQUEUE，禁止 SEND_NOW / REPLY，禁止模型/附件覆写。
	coreIntent := corev1.DeliveryIntent_DELIVERY_INTENT_AUTO
	if intent == pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_ENQUEUE {
		coreIntent = corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE
	}
	cmdID := fmt.Sprintf("plugin:%s:%s", pluginID, idempotencyKey)
	resp, err := a.runtime.corePool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: cmdID,
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: coreIntent,
				Content: &corev1.SubmitTurnCommand{
					Prompt:   prompt,
					Mentions: mentions,
				},
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return &pluginv1.DeliverSessionTurnResponse{
		Ok:           resp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_REJECTED,
		DeliveryId:   resp.GetDeliveryId(),
		TurnId:       resp.GetTurnId(),
		Status:       resp.GetStatus().String(),
		Deduplicated: resp.GetStatus() == corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
	}, nil
}

func (a *pluginHostAdapter) GetDeliveryResult(ctx context.Context, pluginID, projectID, sessionID, deliveryID, idempotencyKey string) (*pluginv1.GetDeliveryResultResponse, error) {
	if a.runtime.corePool == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	if projectID != "" {
		if snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID}); err == nil && snap != nil {
			if sp := snap.GetSession().GetProjectId(); sp != "" && sp != projectID {
				return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session outside project scope"))
			}
		}
	}
	cmdID := ""
	if strings.TrimSpace(idempotencyKey) != "" {
		cmdID = fmt.Sprintf("plugin:%s:%s", pluginID, strings.TrimSpace(idempotencyKey))
	}
	res, err := a.runtime.corePool.GetSessionCommandResult(ctx, &corev1.GetSessionCommandResultRequest{
		SessionId:   sessionID,
		ClientCmdId: cmdID,
	})
	if err != nil {
		return nil, err
	}
	if !res.GetFound() {
		return &pluginv1.GetDeliveryResultResponse{Found: false}, nil
	}
	// 强隔离：仅允许查询本插件自有投递记录。
	prefix := fmt.Sprintf("plugin:%s:", pluginID)
	if !strings.HasPrefix(res.GetClientCmdId(), prefix) {
		return &pluginv1.GetDeliveryResultResponse{Found: false}, nil
	}
	return &pluginv1.GetDeliveryResultResponse{
		Found:          true,
		DeliveryId:     res.GetDeliveryId(),
		IdempotencyKey: strings.TrimPrefix(res.GetClientCmdId(), prefix),
		TurnId:         res.GetTurnId(),
		Status:         res.GetOperationState().String(),
		FailureReason:  res.GetMessage(),
	}, nil
}

func (a *pluginHostAdapter) GetDeliveryQueue(ctx context.Context, _, projectID, sessionID string) (*pluginv1.GetDeliveryQueueResponse, error) {
	if a.runtime.corePool == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "session pool unavailable"))
	}
	snap, err := a.runtime.corePool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
	if err != nil {
		return nil, err
	}
	if projectID != "" && snap.GetSession().GetProjectId() != "" && snap.GetSession().GetProjectId() != projectID {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "session outside project scope"))
	}
	var total uint32
	if q := snap.GetDeliveryQueue(); q != nil {
		total = uint32(len(q.GetSteering()) + len(q.GetFollowUp()))
	}
	return &pluginv1.GetDeliveryQueueResponse{
		TotalQueued:      total,
		OtherQueuedCount: total,
	}, nil
}

// ==============================
// 8. PluginWorkspaceWatcherBridge（复用 WatchWorkspaceDirsWithSubscription）
// ==============================

type scopedWorkspaceWatcher interface {
	WatchWorkspaceDirsWithSubscription(
		ctx context.Context,
		workspaceRoot string,
		relativeDirs []string,
		includeGitDir bool,
		clientInstanceID string,
		subscriptionID string,
		revision uint64,
	) (*corev1.WatchWorkspaceDirsResponse, error)
}

func (a *pluginHostAdapter) RegisterPluginWorkspaceWatch(ctx context.Context, subscriptionID, projectID string, mountIDs []string) error {
	sw, ok := a.runtime.deps.Workspace.(scopedWorkspaceWatcher)
	if !ok || sw == nil {
		return nil
	}
	rev := a.watchSeq.Add(1)
	var watched []string
	var errs []error
	for _, mid := range mountIDs {
		root, _, _, err := a.resolveMountTarget(ctx, projectID, mid)
		if err != nil {
			errs = append(errs, fmt.Errorf("resolve mount %q: %w", mid, err))
			continue
		}
		if strings.TrimSpace(root) == "" {
			continue
		}
		if _, wErr := sw.WatchWorkspaceDirsWithSubscription(ctx, root, []string{"."}, true, "plugin-runtime", subscriptionID, rev); wErr != nil {
			errs = append(errs, fmt.Errorf("watch mount %q: %w", mid, wErr))
			continue
		}
		watched = append(watched, root)
	}
	a.watchMu.Lock()
	if len(watched) > 0 {
		a.watchPaths[subscriptionID] = watched
	} else {
		delete(a.watchPaths, subscriptionID)
	}
	a.watchMu.Unlock()
	if len(watched) == 0 && len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func (a *pluginHostAdapter) UnregisterPluginWorkspaceWatch(ctx context.Context, subscriptionID string) error {
	sw, ok := a.runtime.deps.Workspace.(scopedWorkspaceWatcher)
	if !ok || sw == nil {
		return nil
	}
	a.watchMu.Lock()
	roots := append([]string(nil), a.watchPaths[subscriptionID]...)
	a.watchMu.Unlock()

	rev := a.watchSeq.Add(1)
	var remaining []string
	var errs []error
	for _, root := range roots {
		if _, err := sw.WatchWorkspaceDirsWithSubscription(ctx, root, nil, false, "plugin-runtime", subscriptionID, rev); err != nil {
			remaining = append(remaining, root)
			errs = append(errs, err)
		}
	}
	a.watchMu.Lock()
	if len(remaining) == 0 {
		delete(a.watchPaths, subscriptionID)
	} else {
		a.watchPaths[subscriptionID] = remaining
	}
	a.watchMu.Unlock()
	return errors.Join(errs...)
}

func parsePluginPageCursor(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, nil
	}
	const prefix = "offset:"
	if !strings.HasPrefix(trimmed, prefix) {
		return 0, fmt.Errorf("invalid pagination cursor %q", raw)
	}
	n, err := strconv.Atoi(strings.TrimPrefix(trimmed, prefix))
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid pagination cursor %q", raw)
	}
	return n, nil
}

func formatPluginPageCursor(offset int) string {
	return fmt.Sprintf("offset:%d", offset)
}

// bridgeNoticeFrameToPluginEvents 将守护进程内部 NoticeFrame 严格脱敏投影为插件可订阅的 PluginEventEnvelope，
// 强制剥离宿主机绝对物理路径、原始命令参数、Thinking 与账号信息。
func bridgeNoticeFrameToPluginEvents(router *plugin.PluginEventRouter, frame *corev1.NoticeFrame) {
	if router == nil || frame == nil {
		return
	}
	nowMs := frame.GetTimestampUnixMs()
	publish := func(domain, evType, projectID, sessionID, mountID string, payload map[string]any) {
		raw, _ := json.Marshal(payload)
		router.Publish(&pluginv1.PluginEventEnvelope{
			Domain:         domain,
			EventType:      evType,
			ProjectId:      projectID,
			SessionId:      sessionID,
			MountId:        mountID,
			OccurredUnixMs: nowMs,
			PayloadJson:    string(raw),
		})
	}

	switch p := frame.GetPayload().(type) {
	case *corev1.NoticeFrame_SessionChanged:
		sc := p.SessionChanged
		publish("events:session", "SessionChanged", "", sc.GetSessionId(), "", map[string]any{
			"action":      sc.GetAction(),
			"turn_status": sc.GetTurnStatus().String(),
		})
		publish("events:runtime", "RuntimeStateChanged", "", sc.GetSessionId(), "", map[string]any{
			"action":      sc.GetAction(),
			"turn_status": sc.GetTurnStatus().String(),
			"is_running":  sc.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_RUNNING,
		})
		if sc.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_COMPLETED ||
			sc.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_ABORTED ||
			sc.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_FAILED {
			publish("events:turn", "TurnSettled", "", sc.GetSessionId(), "", map[string]any{
				"turn_status": sc.GetTurnStatus().String(),
			})
		}
	case *corev1.NoticeFrame_WorkspaceFsChanged:
		wc := p.WorkspaceFsChanged
		publish("events:workspace", "WorkspaceChanged", "", "", "", map[string]any{
			"changed_dir_count": len(wc.GetChangedDirs()),
			"git_changed":       wc.GetGitChanged(),
		})
	case *corev1.NoticeFrame_ProjectTopologyChanged:
		pt := p.ProjectTopologyChanged
		publish("events:project", "ProjectTopologyChanged", pt.GetProjectId(), "", pt.GetMountId(), map[string]any{
			"action":      pt.GetAction(),
			"mount_alias": pt.GetMountAlias(),
			"layout_mode": pt.GetLayoutMode(),
			"is_worktree": pt.GetIsWorktree(),
		})
	case *corev1.NoticeFrame_SubSessionChanged:
		ss := p.SubSessionChanged
		publish("events:subsession", "SubSessionChanged", "", ss.GetParentSessionId(), "", map[string]any{
			"subsession_id": ss.GetSessionId(),
			"action":        ss.GetAction(),
			"state":         ss.GetSubsessionState(),
		})
	case *corev1.NoticeFrame_QuotaThreshold:
		qt := p.QuotaThreshold
		publish("events:quota", "QuotaThreshold", "", "", "", map[string]any{
			"provider_id":  qt.GetProviderId(),
			"window_id":    qt.GetWindowId(),
			"used_percent": qt.GetUsedPercent(),
			"level":        qt.GetLevel(),
		})
	case *corev1.NoticeFrame_ConfigChanged:
		cc := p.ConfigChanged
		publish("events:catalog", "ConfigChanged", "", "", "", map[string]any{
			"scope":    cc.GetScope(),
			"revision": cc.GetRevision(),
		})
	case *corev1.NoticeFrame_HarnessCatalogChanged:
		hc := p.HarnessCatalogChanged
		publish("events:catalog", "HarnessCatalogChanged", "", "", "", map[string]any{
			"provider_id": hc.GetProviderId(),
			"action":      hc.GetAction(),
		})
	case *corev1.NoticeFrame_BackgroundTask:
		bt := p.BackgroundTask
		publish("events:background", "BackgroundTaskChanged", "", bt.GetSessionId(), "", map[string]any{
			"task_id": bt.GetTaskId(),
			"status":  bt.GetStatus().String(),
			"label":   bt.GetTitle(),
		})
	case *corev1.NoticeFrame_ApprovalPending:
		ap := p.ApprovalPending
		publish("events:approval", "ApprovalPending", "", ap.GetSessionId(), "", map[string]any{
			"pending":          true,
			"interaction_kind": ap.GetInteractionKind(),
		})
	case *corev1.NoticeFrame_ApprovalResolved:
		ar := p.ApprovalResolved
		publish("events:approval", "ApprovalResolved", "", ar.GetSessionId(), "", map[string]any{
			"pending": false,
		})
	}
}

var _ = daemon.NewPluginServerFull
