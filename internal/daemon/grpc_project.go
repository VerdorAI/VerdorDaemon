package daemon

import (
	"context"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ corev1.ProjectServiceServer = (*ProjectServer)(nil)

// ==============================
// 导出虚拟项目与项目库 gRPC 服务
// ==============================

// ProjectServer 将 [contracts.ProjectManager] 暴露为 [corev1.ProjectServiceServer]，
// 并在挂载拓扑、Worktree 热切或项目删除成功后联动 [NoticeBus] 与 [DaemonCorePool]。
type ProjectServer struct {
	corev1.UnimplementedProjectServiceServer

	pm        contracts.ProjectManager // 虚拟项目与项目库核心管理器；为 nil 时全部 RPC 返回 Unimplemented
	noticeBus *NoticeBus               // 全局通知总线，用于广播 ProjectTopologyChangedNotice
	pool      *DaemonCorePool          // 会话总控池，用于刷新会话缓存并排队下一轮拓扑声明
}

// NewProjectServer 构造绑定项目管理、通知总线与会话池的 [ProjectServer] 实例。
func NewProjectServer(pm contracts.ProjectManager, noticeBus *NoticeBus, pool *DaemonCorePool) *ProjectServer {
	return &ProjectServer{
		pm:        pm,
		noticeBus: noticeBus,
		pool:      pool,
	}
}

// RegisterRepo 校验并向项目库白名单登记本地项目根目录。
func (s *ProjectServer) RegisterRepo(ctx context.Context, req *corev1.RegisterRepoRequest) (*corev1.RegisterRepoResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	rec, err := s.pm.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: req.GetOriginRootPath(),
		DisplayName:    req.GetDisplayName(),
		Description:    req.GetDescription(),
		Tags:           append([]string(nil), req.GetTags()...),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.RegisterRepoResponse{Repo: rec.ToProto()}, nil
}

// ListRegisteredRepos 按可选关键字过滤列举全部已登记项目库条目。
func (s *ProjectServer) ListRegisteredRepos(ctx context.Context, req *corev1.ListRegisteredReposRequest) (*corev1.ListRegisteredReposResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	query := ""
	if req != nil {
		query = req.GetQuery()
	}
	recs, err := s.pm.ListRegisteredRepos(ctx, query)
	if err != nil {
		return nil, mapDomainError(err)
	}
	repos := make([]*corev1.RegisteredRepo, 0, len(recs))
	for _, r := range recs {
		if r != nil {
			repos = append(repos, r.ToProto())
		}
	}
	return &corev1.ListRegisteredReposResponse{Repos: repos}, nil
}

// UpdateRegisteredRepo 更新已登记项目库的展示名称、路径、简介或标签列表。
func (s *ProjectServer) UpdateRegisteredRepo(ctx context.Context, req *corev1.UpdateRegisteredRepoRequest) (*corev1.UpdateRegisteredRepoResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	rec, err := s.pm.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{
		RepoID:         req.GetRepoId(),
		DisplayName:    req.GetDisplayName(),
		OriginRootPath: req.GetOriginRootPath(),
		Description:    req.GetDescription(),
		Tags:           append([]string(nil), req.GetTags()...),
		UpdateTags:     req.GetUpdateTags(),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.UpdateRegisteredRepoResponse{Repo: rec.ToProto()}, nil
}

// UnregisterRepo 从项目库白名单移除指定条目（不影响既有虚拟项目挂载历史）。
func (s *ProjectServer) UnregisterRepo(ctx context.Context, req *corev1.UnregisterRepoRequest) (*corev1.UnregisterRepoResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	removed, err := s.pm.UnregisterRepo(ctx, req.GetRepoId())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.UnregisterRepoResponse{Removed: removed}, nil
}

// CreateProject 创建新的虚拟项目空间（允许 initial_repo_ids 为空以建立 0 挂载空沙盒）。
func (s *ProjectServer) CreateProject(ctx context.Context, req *corev1.CreateProjectRequest) (*corev1.CreateProjectResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	details, err := s.pm.CreateProject(ctx, req.GetDisplayName(), append([]string(nil), req.GetInitialRepoIds()...))
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.CreateProjectResponse{Project: details.ToProto()}, nil
}

// ListProjects 分页列举虚拟项目空间及其活跃挂载摘要。
func (s *ProjectServer) ListProjects(ctx context.Context, req *corev1.ListProjectsRequest) (*corev1.ListProjectsResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	var includeArchived bool
	var limit, offset uint32
	if req != nil {
		includeArchived = req.GetIncludeArchived()
		limit = req.GetLimit()
		offset = req.GetOffset()
	}
	list, total, err := s.pm.ListProjects(ctx, includeArchived, limit, offset)
	if err != nil {
		return nil, mapDomainError(err)
	}
	out := make([]*corev1.ProjectSummary, 0, len(list))
	for _, d := range list {
		if d != nil {
			out = append(out, d.ToProto())
		}
	}
	return &corev1.ListProjectsResponse{
		Projects: out,
		Total:    total,
	}, nil
}

// GetProject 返回指定虚拟项目的完整元数据与挂载列表。
func (s *ProjectServer) GetProject(ctx context.Context, req *corev1.GetProjectRequest) (*corev1.GetProjectResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "project_id is required")
	}
	details, err := s.pm.GetProject(ctx, strings.TrimSpace(req.GetProjectId()))
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.GetProjectResponse{Project: details.ToProto()}, nil
}

// DeleteProject 归档或删除指定虚拟项目，并在成功后广播拓扑变更通知与同步活跃会话。
func (s *ProjectServer) DeleteProject(ctx context.Context, req *corev1.DeleteProjectRequest) (*corev1.DeleteProjectResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "project_id is required")
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	deleted, err := s.pm.DeleteProject(ctx, projectID, req.GetArchiveOnly())
	if err != nil {
		return nil, mapDomainError(err)
	}
	if deleted {
		if s.noticeBus != nil {
			s.noticeBus.PublishProjectTopologyChanged(projectID, "deleted", "", "", "", "", "")
		}
		if s.pool != nil {
			summary := fmt.Sprintf("project %q was deleted", projectID)
			if req.GetArchiveOnly() {
				summary = fmt.Sprintf("project %q was archived", projectID)
			}
			s.pool.NotifyProjectTopologyChanged(projectID, summary)
		}
	}
	return &corev1.DeleteProjectResponse{Deleted: deleted}, nil
}

// AttachProjectMount 向虚拟项目动态挂载已登记仓库，并在成功后广播通知与排队会话拓扑声明。
func (s *ProjectServer) AttachProjectMount(ctx context.Context, req *corev1.AttachProjectMountRequest) (*corev1.AttachProjectMountResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	details, mount, err := s.pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:      strings.TrimSpace(req.GetProjectId()),
		RepoID:         strings.TrimSpace(req.GetRepoId()),
		MountAlias:     strings.TrimSpace(req.GetMountAlias()),
		WorktreePath:   strings.TrimSpace(req.GetWorktreePath()),
		WorktreeBranch: strings.TrimSpace(req.GetWorktreeBranch()),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	s.broadcastTopologyChange(contracts.MountRevisionActionAttach, details, mount, "")
	return &corev1.AttachProjectMountResponse{
		Project: details.ToProto(),
		Mount:   mount.ToProto(),
	}, nil
}

// DetachProjectMount 从虚拟项目安全卸载指定挂载，并在成功后广播通知与排队会话拓扑声明。
func (s *ProjectServer) DetachProjectMount(ctx context.Context, req *corev1.DetachProjectMountRequest) (*corev1.DetachProjectMountResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	mountID := strings.TrimSpace(req.GetMountId())

	// 卸载前预查被摘除挂载的别名，以便通知载荷与 Turn 声明保留人类可读标识。
	var detachedMount *contracts.ProjectMountRecord
	if prev, err := s.pm.GetProject(ctx, projectID); err == nil && prev != nil {
		for _, m := range prev.Mounts {
			if m != nil && m.MountID == mountID {
				cp := *m
				detachedMount = &cp
				break
			}
		}
	}

	details, err := s.pm.DetachProjectMount(ctx, projectID, mountID, req.GetForce())
	if err != nil {
		return nil, mapDomainError(err)
	}
	s.broadcastTopologyChange(contracts.MountRevisionActionDetach, details, detachedMount, mountID)
	return &corev1.DetachProjectMountResponse{
		Project: details.ToProto(),
	}, nil
}

// SwitchMountWorktree 原子热切已挂载仓库的 Worktree（或回切主仓），并在成功后广播通知与排队会话拓扑声明。
func (s *ProjectServer) SwitchMountWorktree(ctx context.Context, req *corev1.SwitchMountWorktreeRequest) (*corev1.SwitchMountWorktreeResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	details, mount, err := s.pm.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:          strings.TrimSpace(req.GetProjectId()),
		MountID:            strings.TrimSpace(req.GetMountId()),
		TargetWorktreePath: strings.TrimSpace(req.GetTargetWorktreePath()),
		CreateBranch:       strings.TrimSpace(req.GetCreateBranch()),
		BaseRef:            strings.TrimSpace(req.GetBaseRef()),
		ResetToOrigin:      req.GetResetToOrigin(),
		Force:              req.GetForce(),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	s.broadcastTopologyChange(contracts.MountRevisionActionSwitchWorktree, details, mount, "")
	return &corev1.SwitchMountWorktreeResponse{
		Project: details.ToProto(),
		Mount:   mount.ToProto(),
	}, nil
}

// TranslateProjectPaths 批量执行虚拟投影路径与真实物理路径之间的双向转义。
func (s *ProjectServer) TranslateProjectPaths(ctx context.Context, req *corev1.TranslateProjectPathsRequest) (*corev1.TranslateProjectPathsResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "project_id is required")
	}
	results, err := s.pm.TranslateProjectPaths(
		ctx,
		strings.TrimSpace(req.GetProjectId()),
		req.GetDirection(),
		req.GetPaths(),
		req.GetAtUnixMs(),
	)
	if err != nil {
		return nil, mapDomainError(err)
	}
	entries := make([]*corev1.TranslatedPathEntry, 0, len(results))
	for _, r := range results {
		entries = append(entries, r.ToProto())
	}
	return &corev1.TranslateProjectPathsResponse{Entries: entries}, nil
}

// ==============================
// 私有拓扑广播与声明构造辅助
// ==============================

func (s *ProjectServer) broadcastTopologyChange(
	action string,
	details *contracts.ProjectDetails,
	mount *contracts.ProjectMountRecord,
	fallbackMountID string,
) {
	projectID := ""
	layoutMode := ""
	if details != nil && details.Project != nil {
		projectID = details.Project.ProjectID
		layoutMode = details.Project.LayoutMode
	}
	mountID := fallbackMountID
	mountAlias := ""
	activeTargetPath := ""
	activeWorktreeBranch := ""
	if mount != nil {
		if mount.MountID != "" {
			mountID = mount.MountID
		}
		mountAlias = mount.MountAlias
		if action != contracts.MountRevisionActionDetach {
			activeTargetPath = mount.ActiveTargetPath
			activeWorktreeBranch = mount.ActiveWorktreeBranch
		}
	}
	if s.noticeBus != nil && projectID != "" {
		s.noticeBus.PublishProjectTopologyChanged(
			projectID,
			action,
			mountID,
			mountAlias,
			activeTargetPath,
			activeWorktreeBranch,
			layoutMode,
		)
	}
	if s.pool != nil && projectID != "" {
		s.pool.NotifyProjectTopologyChanged(projectID, formatTopologyUpdateMessage(action, mountAlias, mountID, activeTargetPath, activeWorktreeBranch, layoutMode))
	}
}

func formatTopologyUpdateMessage(action, mountAlias, mountID, activeTargetPath, activeWorktreeBranch, layoutMode string) string {
	label := mountAlias
	if label == "" {
		label = mountID
	}
	switch action {
	case contracts.MountRevisionActionAttach:
		if activeWorktreeBranch != "" {
			return fmt.Sprintf("mount %q attached (branch %q, target %q, layout=%s)", label, activeWorktreeBranch, activeTargetPath, layoutMode)
		}
		return fmt.Sprintf("mount %q attached (target %q, layout=%s)", label, activeTargetPath, layoutMode)
	case contracts.MountRevisionActionDetach:
		return fmt.Sprintf("mount %q detached (layout=%s)", label, layoutMode)
	case contracts.MountRevisionActionSwitchWorktree:
		if activeWorktreeBranch != "" {
			return fmt.Sprintf("mount %q switched to worktree branch %q (target %q)", label, activeWorktreeBranch, activeTargetPath)
		}
		return fmt.Sprintf("mount %q switched target to %q", label, activeTargetPath)
	default:
		return fmt.Sprintf("project topology updated (%s: %q)", action, label)
	}
}
