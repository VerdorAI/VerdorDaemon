package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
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
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
	}
	rec, err := s.pm.RegisterRepo(ctx, contracts.RegisterRepoInput{
		GenerateDescription: req.GetGenerateDescription(),
		OriginRootPath:      req.GetOriginRootPath(),
		DisplayName:         req.GetDisplayName(),
		Description:         req.GetDescription(),
		Tags:                append([]string(nil), req.GetTags()...),
		TagIDs:              append([]string(nil), req.GetTagIds()...),
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	if s.noticeBus != nil && rec != nil {
		s.noticeBus.PublishRepoLibraryChanged(rec.RepoID, "registered")
		if len(rec.TagRefs) > 0 {
			s.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				Action: "tag_definitions_changed",
			})
		}
	}
	return &corev1.RegisterRepoResponse{Repo: rec.ToProto(), DescriptionPending: rec.DescriptionPending}, nil
}

// InspectRegisteredRepo 实时探测单项目的 .git 元数据、路径可达性、规则文件与项目自带技能，并按需刷新 GitHub 图标缓存。
func (s *ProjectServer) InspectRegisteredRepo(
	ctx context.Context,
	req *corev1.InspectRegisteredRepoRequest,
) (*corev1.InspectRegisteredRepoResponse, error) {
	inspector, ok := s.pm.(contracts.RepoInspector)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "project inspection unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetRepoId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "repo_id is required", nil).
			WithViolations(contracts.NewFieldViolation("repo_id", contracts.ReasonInvalidArgument, nil)))
	}
	res, err := inspector.InspectRegisteredRepo(ctx, strings.TrimSpace(req.GetRepoId()), req.GetRefreshIcon())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	ruleFiles := make([]*corev1.RepoContextFile, 0, len(res.RuleFiles))
	for _, f := range res.RuleFiles {
		ruleFiles = append(ruleFiles, &corev1.RepoContextFile{
			Name:      f.Name,
			Path:      f.Path,
			SizeBytes: f.SizeBytes,
		})
	}
	return &corev1.InspectRegisteredRepoResponse{
		Repo:          res.Repo.ToProto(),
		PathExists:    res.PathExists,
		RuleFiles:     ruleFiles,
		ProjectSkills: append([]string(nil), res.ProjectSkills...),
	}, nil
}

// SuggestRepoName 仅返回候选及依据版本，不写项目库。
func (s *ProjectServer) SuggestRepoName(ctx context.Context, req *corev1.SuggestRepoNameRequest) (*corev1.SuggestRepoNameResponse, error) {
	pm, ok := s.pm.(contracts.RepoNaming)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "project naming unavailable")
	}
	name, rev, err := pm.SuggestRepoName(ctx, req.GetRepoId())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.SuggestRepoNameResponse{SuggestedName: name, Revision: rev}, nil
}

// SuggestRepoDescription 按需读取已登记项目的脱敏 README 或清单元数据并返回单行简介建议与依据版本，不直接写项目库（design/0067 §3.7）。
func (s *ProjectServer) SuggestRepoDescription(ctx context.Context, req *corev1.SuggestRepoDescriptionRequest) (*corev1.SuggestRepoDescriptionResponse, error) {
	pm, ok := s.pm.(contracts.RepoDescriptionSuggester)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "project description suggestion unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetRepoId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "repo_id is required", nil).
			WithViolations(contracts.NewFieldViolation("repo_id", contracts.ReasonInvalidArgument, nil)))
	}
	desc, rev, err := pm.SuggestRepoDescription(ctx, strings.TrimSpace(req.GetRepoId()))
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.SuggestRepoDescriptionResponse{
		SuggestedDescription: desc,
		Revision:             rev,
	}, nil
}

// ApplyRepoName 仅接受项目库用户确认；会话提案不得降级走普通确认。
func (s *ProjectServer) ApplyRepoName(ctx context.Context, req *corev1.ApplyRepoNameRequest) (*corev1.ApplyRepoNameResponse, error) {
	if req.GetProposalId() != "" {
		if err := s.pool.consumeRenameProposal(ctx, req); err != nil {
			return nil, rpcerr.ToStatus(ctx, err)
		}
	}
	pm, ok := s.pm.(contracts.RepoNaming)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "project naming unavailable")
	}
	rec, err := pm.ApplyRepoName(ctx, req.GetRepoId(), req.GetExpectedRevision(), req.GetDisplayName())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	if s.noticeBus != nil && rec != nil {
		s.noticeBus.PublishRepoLibraryChanged(rec.RepoID, "renamed")
	}
	return &corev1.ApplyRepoNameResponse{Repo: rec.ToProto()}, nil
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
	}
	rec, err := s.pm.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{
		ExpectedRevision: req.GetExpectedRevision(),
		RepoID:           req.GetRepoId(),
		DisplayName:      req.GetDisplayName(),
		OriginRootPath:   req.GetOriginRootPath(),
		Description:      req.GetDescription(),
		Tags:             append([]string(nil), req.GetTags()...),
		UpdateTags:       req.GetUpdateTags(),
		TagIDs:           append([]string(nil), req.GetTagIds()...),
		UpdateTagIDs:     req.GetUpdateTagIds(),
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	if s.noticeBus != nil && rec != nil {
		s.noticeBus.PublishRepoLibraryChanged(rec.RepoID, "updated")
		if req.GetUpdateTagIds() || req.GetUpdateTags() {
			s.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				Action: "tag_definitions_changed",
			})
		}
	}
	return &corev1.UpdateRegisteredRepoResponse{Repo: rec.ToProto()}, nil
}

// BatchUpdateRepoTags 批量为已登记项目追加或移除全局标签绑定，并广播项目库与全局标签变更通知（design/0082）。
func (s *ProjectServer) BatchUpdateRepoTags(ctx context.Context, req *corev1.BatchUpdateRepoTagsRequest) (*corev1.BatchUpdateRepoTagsResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
	}
	res, err := s.pm.BatchUpdateRepoTags(ctx, req.GetRepoIds(), req.GetAddTagIds(), req.GetRemoveTagIds())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	if s.noticeBus != nil && res.UpdatedCount > 0 {
		repoID := ""
		if len(res.UpdatedRepoIDs) == 1 {
			repoID = res.UpdatedRepoIDs[0]
		}
		s.noticeBus.PublishRepoLibraryChanged(repoID, "updated")
		s.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			Action: "tag_definitions_changed",
		})
	}
	return &corev1.BatchUpdateRepoTagsResponse{
		UpdatedCount:      res.UpdatedCount,
		SkippedLimitCount: res.SkippedLimitCount,
	}, nil
}

// UnregisterRepo 从项目库白名单移除指定条目（不影响既有虚拟项目挂载历史）。
func (s *ProjectServer) UnregisterRepo(ctx context.Context, req *corev1.UnregisterRepoRequest) (*corev1.UnregisterRepoResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
	}
	removed, err := s.pm.UnregisterRepo(ctx, req.GetRepoId())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	if removed && s.noticeBus != nil {
		s.noticeBus.PublishRepoLibraryChanged(req.GetRepoId(), "unregistered")
	}
	return &corev1.UnregisterRepoResponse{Removed: removed}, nil
}

// CreateProject 创建新的虚拟项目空间（允许 initial_repo_ids 与 initial_mounts 均为空以建立 0 挂载空沙盒）。
// 当请求包含结构化 initial_mounts 时委托给 [contracts.TempCloneAndWorktreeManager.CreateProjectWithMounts] 执行。
func (s *ProjectServer) CreateProject(ctx context.Context, req *corev1.CreateProjectRequest) (*corev1.CreateProjectResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
	}
	var (
		details *contracts.ProjectDetails
		err     error
	)
	if len(req.GetInitialMounts()) > 0 {
		tcm, ok := s.pm.(contracts.TempCloneAndWorktreeManager)
		if !ok {
			return nil, status.Error(codes.Unimplemented, "temp_clone and structured initial mounts unavailable")
		}
		onProgress := func(ev contracts.TempCloneProgressEvent) {
			if s.noticeBus != nil {
				s.noticeBus.PublishTempCloneProgress(tempCloneProgressEventToProto(ev))
			}
		}
		details, err = tcm.CreateProjectWithMounts(
			ctx,
			req.GetDisplayName(),
			append([]string(nil), req.GetInitialRepoIds()...),
			protoProjectMountSpecsToContracts(req.GetInitialMounts()),
			onProgress,
		)
	} else {
		details, err = s.pm.CreateProject(ctx, req.GetDisplayName(), append([]string(nil), req.GetInitialRepoIds()...))
	}
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	if s.pool != nil {
		s.pool.SyncWorktreeDiscovery(ctx)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "project_id is required", nil).
			WithViolations(contracts.NewFieldViolation("project_id", contracts.ReasonInvalidArgument, nil)))
	}
	details, err := s.pm.GetProject(ctx, strings.TrimSpace(req.GetProjectId()))
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.GetProjectResponse{Project: details.ToProto()}, nil
}

// DeleteProject 归档或删除指定虚拟项目，并在成功后广播拓扑变更通知与同步活跃会话。
func (s *ProjectServer) DeleteProject(ctx context.Context, req *corev1.DeleteProjectRequest) (*corev1.DeleteProjectResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "project_id is required", nil).
			WithViolations(contracts.NewFieldViolation("project_id", contracts.ReasonInvalidArgument, nil)))
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	// 非仅归档删除须对全部绑定会话持有 archiveGate 独占门禁，防止与归档/解档或转正并发竞态。
	if !req.GetArchiveOnly() && s.pool != nil {
		boundSessionIDs := s.pool.listSessionIDsForProject(ctx, projectID)
		releaseGates := make([]func(), 0, len(boundSessionIDs))
		for _, sid := range boundSessionIDs {
			leave, gateErr := s.pool.archiveGate.enter(sid, true)
			if gateErr != nil {
				for i := len(releaseGates) - 1; i >= 0; i-- {
					releaseGates[i]()
				}
				return nil, gateErr
			}
			releaseGates = append(releaseGates, leave)
		}
		defer func() {
			for i := len(releaseGates) - 1; i >= 0; i-- {
				releaseGates[i]()
			}
		}()
	}
	// 若存在归属该父项目的顶层父会话名下的活跃子会话，严禁直接删除或归档父项目，防止留下孤儿授权。
	if s.pool != nil {
		if hasActive, childSID := s.pool.hasActiveSubSessionsForProject(ctx, projectID); hasActive {
			return nil, status.Errorf(
				codes.FailedPrecondition,
				"project %q has active subsession %q under its parent session; cancel or delete active subsessions before deleting/archiving project",
				projectID,
				childSID,
			)
		}
	}
	deleted, err := s.pm.DeleteProject(ctx, projectID, req.GetArchiveOnly())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	if deleted {
		if s.noticeBus != nil {
			action := "deleted"
			if req.GetArchiveOnly() {
				action = "archived"
			}
			s.noticeBus.PublishProjectTopologyChanged(projectID, action, "", "", "", "", "")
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

// UnarchiveProject 仅恢复项目及其挂载投影，不改变项目内任何会话的归档状态。
func (s *ProjectServer) UnarchiveProject(ctx context.Context, req *corev1.UnarchiveProjectRequest) (*corev1.UnarchiveProjectResponse, error) {
	id := strings.TrimSpace(req.GetProjectId())
	if id == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "project_id is required", nil).
			WithViolations(contracts.NewFieldViolation("project_id", contracts.ReasonInvalidArgument, nil)))
	}
	pm, ok := s.pm.(contracts.ProjectProjectionManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "project restore unavailable")
	}
	if err := pm.RestoreProjectProjection(ctx, id, nil); err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	details, err := s.pm.GetProject(ctx, id)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	s.broadcastTopologyChange("unarchived", details, nil, "")
	return &corev1.UnarchiveProjectResponse{Project: details.ToProto()}, nil
}

// AttachProjectMount 向虚拟项目动态挂载已登记仓库，并在成功后广播通知与排队会话拓扑声明。
func (s *ProjectServer) AttachProjectMount(ctx context.Context, req *corev1.AttachProjectMountRequest) (*corev1.AttachProjectMountResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	repoID := strings.TrimSpace(req.GetRepoId())
	mountAlias := strings.TrimSpace(req.GetMountAlias())
	wtPath := strings.TrimSpace(req.GetWorktreePath())
	wtBranch := strings.TrimSpace(req.GetWorktreeBranch())
	createBranch := strings.TrimSpace(req.GetCreateBranch())
	baseRef := strings.TrimSpace(req.GetBaseRef())
	autoAttach := req.GetAutoAttachNewWorktrees()
	parentMountID := strings.TrimSpace(req.GetParentMountId())

	// 若目标 project_id 属于某 SubSession（subsession_depth >= 1），绝不允许绕过 ScopeArbiter 直接挂载：
	// 未登记拒签；父范围内原子挂载；越界显式用户 RPC 调用走 ExecuteSyncExpand「先父后子」同步开启并双侧刷新，
	// 严守 ActiveRepos(Sub) ⊆ ActiveRepos(Parent) 不变式。
	if s.pool != nil {
		if subRec := s.pool.findSubSessionForProject(ctx, projectID); subRec != nil {
			if createBranch != "" || baseRef != "" || autoAttach || parentMountID != "" {
				return nil, status.Error(
					codes.FailedPrecondition,
					"subsession AttachProjectMount does not support create_branch, base_ref, auto_attach_new_worktrees, or parent_mount_id",
				)
			}
			return s.attachSubSessionProjectMount(ctx, subRec, projectID, repoID, mountAlias, wtPath, wtBranch)
		}
	}

	details, mount, err := s.pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:              projectID,
		RepoID:                 repoID,
		MountAlias:             mountAlias,
		WorktreePath:           wtPath,
		WorktreeBranch:         wtBranch,
		CreateBranch:           createBranch,
		BaseRef:                baseRef,
		AutoAttachNewWorktrees: autoAttach,
		ParentMountID:          parentMountID,
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	s.broadcastTopologyChange(contracts.MountRevisionActionAttach, details, mount, "")
	return &corev1.AttachProjectMountResponse{
		Project: details.ToProto(),
		Mount:   mount.ToProto(),
	}, nil
}

func (s *ProjectServer) attachSubSessionProjectMount(
	ctx context.Context,
	subRec *contracts.SessionRecord,
	subProjectID string,
	repoID string,
	mountAlias string,
	wtPath string,
	wtBranch string,
) (*corev1.AttachProjectMountResponse, error) {
	parentRec, pErr := s.pool.getSessionRecord(ctx, subRec.ParentSessionID)
	if pErr != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "parent session %q for subsession project %q no longer exists", subRec.ParentSessionID, subProjectID)
	}
	arbiter := s.pool.ScopeArbiter()
	if arbiter == nil {
		return nil, status.Error(codes.FailedPrecondition, "scope arbiter unavailable for subsession mount")
	}

	decision, evalErr := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentSessionID:     parentRec.SessionID,
		ParentProjectID:     parentRec.ProjectID,
		ParentWorkspaceRoot: parentRec.WorkspaceRoot,
		SubSessionID:        subRec.SessionID,
		SubProjectID:        subProjectID,
		Action:              contracts.MountRevisionActionAttach,
		RepoID:              repoID,
	})
	if evalErr != nil {
		return nil, rpcerr.ToStatus(ctx, evalErr)
	}
	if decision == nil || decision.Kind == contracts.ScopeDecisionDenied {
		reason := "subsession mount denied by scope arbiter"
		if decision != nil && strings.TrimSpace(decision.Reason) != "" {
			reason = strings.TrimSpace(decision.Reason)
		}
		return nil, status.Error(codes.PermissionDenied, reason)
	}

	if decision.Kind == contracts.ScopeDecisionAutoAllow {
		if atomicExec, ok := arbiter.(atomicSubSessionScopeExecutor); ok {
			details, mount, latestDecision, attachErr := atomicExec.AttachSubSessionMountInScope(ctx, contracts.SubSessionAttachInScopeRequest{
				ParentSessionID:     parentRec.SessionID,
				ParentProjectID:     parentRec.ProjectID,
				ParentWorkspaceRoot: parentRec.WorkspaceRoot,
				SubSessionID:        subRec.SessionID,
				SubProjectID:        subProjectID,
				RepoID:              repoID,
				MountAlias:          mountAlias,
				WorktreePath:        wtPath,
				WorktreeBranch:      wtBranch,
			})
			if attachErr != nil {
				return nil, rpcerr.ToStatus(ctx, attachErr)
			}
			if latestDecision == nil || latestDecision.Kind == contracts.ScopeDecisionAutoAllow {
				s.broadcastTopologyChange(contracts.MountRevisionActionAttach, details, mount, "")
				return &corev1.AttachProjectMountResponse{
					Project: details.ToProto(),
					Mount:   mount.ToProto(),
				}, nil
			}
			if latestDecision.Kind == contracts.ScopeDecisionDenied {
				return nil, status.Error(codes.PermissionDenied, strings.TrimSpace(latestDecision.Reason))
			}
			// 并发期间父卸载导致降级为 NeedsApproval：继续走下方显式用户 RPC 的「先父后子」同步开启。
			decision = latestDecision
		} else {
			details, mount, attachErr := s.pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
				ProjectID:      subProjectID,
				RepoID:         repoID,
				MountAlias:     mountAlias,
				WorktreePath:   wtPath,
				WorktreeBranch: wtBranch,
			})
			if attachErr != nil {
				return nil, rpcerr.ToStatus(ctx, attachErr)
			}
			s.broadcastTopologyChange(contracts.MountRevisionActionAttach, details, mount, "")
			return &corev1.AttachProjectMountResponse{
				Project: details.ToProto(),
				Mount:   mount.ToProto(),
			}, nil
		}
	}

	if decision.Kind != contracts.ScopeDecisionNeedsApproval {
		return nil, status.Errorf(codes.PermissionDenied, "unsupported scope decision %q", decision.Kind)
	}

	// 越界显式用户 RPC：走 ExecuteSyncExpand 保证「先父后子」同步开启并双侧刷新 ACP / Skill / 拓扑。
	parentProjectID, wrapErr := s.pool.ensureParentVirtualProject(ctx, s.pm, parentRec, subProjectID)
	if wrapErr != nil {
		return nil, wrapErr
	}
	syncRes, syncErr := arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
		ParentSessionID: parentRec.SessionID,
		ParentProjectID: parentProjectID,
		SubSessionID:    subRec.SessionID,
		SubProjectID:    subProjectID,
		RepoID:          repoID,
		MountAlias:      mountAlias,
		WorktreePath:    wtPath,
		WorktreeBranch:  wtBranch,
	})
	if syncErr != nil {
		return nil, rpcerr.ToStatus(ctx, syncErr)
	}
	s.pool.broadcastSyncExpandTopology(parentProjectID, subProjectID, syncRes)
	return &corev1.AttachProjectMountResponse{
		Project: syncRes.SubDetails.ToProto(),
		Mount:   syncRes.SubMount.ToProto(),
	}, nil
}

// DetachProjectMount 从虚拟项目安全卸载指定挂载；若目标项目绑定有顶层父会话且存在关联子会话，
// 自动经由 [DaemonCorePool.DetachProjectMountWithCascade] 执行写锁检查与「先子后父」级联摘除，
// 并分别热刷受影响的父子活 ACP 会话与拓扑变更通知。
func (s *ProjectServer) DetachProjectMount(ctx context.Context, req *corev1.DetachProjectMountRequest) (*corev1.DetachProjectMountResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	mountID := strings.TrimSpace(req.GetMountId())

	if s.pool != nil {
		details, _, _, err := s.pool.DetachProjectMountWithCascadeOptions(ctx, projectID, mountID, "", req.GetForce(), req.GetConfirmDiscardTempClone())
		if err != nil {
			return nil, rpcerr.ToStatus(ctx, err)
		}
		return &corev1.DetachProjectMountResponse{
			Project: details.ToProto(),
		}, nil
	}

	// 无 pool 注入时的降级路径：卸载前预查别名以便广播保留人类可读标识。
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

	var (
		details *contracts.ProjectDetails
		err     error
	)
	if tcm, ok := s.pm.(contracts.TempCloneAndWorktreeManager); ok {
		details, err = tcm.DetachProjectMountWithOptions(ctx, projectID, mountID, req.GetForce(), req.GetConfirmDiscardTempClone())
	} else {
		details, err = s.pm.DetachProjectMount(ctx, projectID, mountID, req.GetForce())
	}
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is required", nil))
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "project_id is required", nil).
			WithViolations(contracts.NewFieldViolation("project_id", contracts.ReasonInvalidArgument, nil)))
	}
	results, err := s.pm.TranslateProjectPaths(
		ctx,
		strings.TrimSpace(req.GetProjectId()),
		req.GetDirection(),
		req.GetPaths(),
		req.GetAtUnixMs(),
	)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	entries := make([]*corev1.TranslatedPathEntry, 0, len(results))
	for _, r := range results {
		entries = append(entries, r.ToProto())
	}
	return &corev1.TranslateProjectPathsResponse{Entries: entries}, nil
}

// AttachTempCloneMount 向虚拟项目以无软链实体目录形式克隆并挂载远端 Git 仓库，
// 实时将克隆进度转发至全局 [NoticeBus]，完成后广播拓扑变更并刷新受影响会话（design/0105 §2.1）。
func (s *ProjectServer) AttachTempCloneMount(ctx context.Context, req *corev1.AttachTempCloneMountRequest) (*corev1.AttachTempCloneMountResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	tcm, ok := s.pm.(contracts.TempCloneAndWorktreeManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "temp_clone mount unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" || req.GetSpec() == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"project_id and spec are required",
			nil,
		))
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	if s.pool != nil && s.pool.findSubSessionForProject(ctx, projectID) != nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonProjectTempCloneSubSessionForbidden,
			"temp_clone mounts are private to top-level sessions and forbidden in subsessions",
			nil,
		))
	}

	res, err := tcm.AttachTempCloneMount(ctx, contracts.AttachTempCloneMountInput{
		ProjectID:         projectID,
		Spec:              protoTempCloneSpecToContracts(req.GetSpec()),
		ClientOperationID: strings.TrimSpace(req.GetClientOperationId()),
		OnProgress: func(ev contracts.TempCloneProgressEvent) {
			if s.noticeBus != nil {
				s.noticeBus.PublishTempCloneProgress(tempCloneProgressEventToProto(ev))
			}
		},
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	s.broadcastTopologyChange(contracts.MountRevisionActionAttachTempClone, res.Project, res.Mount, "")
	return &corev1.AttachTempCloneMountResponse{
		Project:           res.Project.ToProto(),
		Mount:             res.Mount.ToProto(),
		HeadCommitSha:     res.HeadCommitSHA,
		ActiveBranch:      res.ActiveBranch,
		InsecureTransport: res.InsecureTransport,
	}, nil
}

// InspectTempCloneMount 对指定虚拟项目内的 temp_clone 挂载执行三合一 Fail-Closed 未保存改动预检（design/0105 §2.1）。
func (s *ProjectServer) InspectTempCloneMount(ctx context.Context, req *corev1.InspectTempCloneMountRequest) (*corev1.InspectTempCloneMountResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	tcm, ok := s.pm.(contracts.TempCloneAndWorktreeManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "temp_clone inspection unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" || strings.TrimSpace(req.GetMountId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"project_id and mount_id are required",
			nil,
		))
	}
	res, err := tcm.InspectTempCloneMount(ctx, strings.TrimSpace(req.GetProjectId()), strings.TrimSpace(req.GetMountId()))
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return res.ToProto(), nil
}

// PromoteTempCloneMount 在 archiveGate 并发保护下将 temp_clone 一键转正入项目库并原位换链，
// 成功后迁移全部受影响会话的编辑差异追踪根路径、广播拓扑与项目库变更并刷新监听表（design/0105 §2.1）。
func (s *ProjectServer) PromoteTempCloneMount(ctx context.Context, req *corev1.PromoteTempCloneMountRequest) (*corev1.PromoteTempCloneMountResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	tcm, ok := s.pm.(contracts.TempCloneAndWorktreeManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "temp_clone promote unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" || strings.TrimSpace(req.GetMountId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"project_id and mount_id are required",
			nil,
		))
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	mountID := strings.TrimSpace(req.GetMountId())

	var (
		boundSessionIDs []string
		releaseGates    []func()
	)
	if s.pool != nil {
		boundSessionIDs = s.pool.listSessionIDsForProject(ctx, projectID)
		for _, sid := range boundSessionIDs {
			leave, gateErr := s.pool.archiveGate.enter(sid, true)
			if gateErr != nil {
				for i := len(releaseGates) - 1; i >= 0; i-- {
					releaseGates[i]()
				}
				return nil, gateErr
			}
			releaseGates = append(releaseGates, leave)
		}
		defer func() {
			for i := len(releaseGates) - 1; i >= 0; i-- {
				releaseGates[i]()
			}
		}()
	}

	res, err := tcm.PromoteTempCloneMount(ctx, contracts.PromoteTempCloneInput{
		ProjectID:      projectID,
		MountID:        mountID,
		TargetRootPath: strings.TrimSpace(req.GetTargetRootPath()),
		DisplayName:    req.GetDisplayName(),
		Description:    req.GetDescription(),
		TagIDs:         append([]string(nil), req.GetTagIds()...),
		Force:          req.GetForce(),
	})
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}

	// 须在 NotifyProjectTopologyChanged 之前以有界 WithoutCancel 上下文完成 SessionEditDiff 根路径迁移与监听刷新，
	// 避免客户端断连导致差异根漏迁或 reconcileEditDiffOnProjectTopologyChanged 误判旧实体路径已卸载（design/0105 §2.1）。
	postCtx, postCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer postCancel()
	if s.pool != nil && s.pool.editDiff != nil &&
		strings.TrimSpace(res.OldNormalizedTargetPath) != "" &&
		res.Repo != nil && strings.TrimSpace(res.Repo.OriginRootPath) != "" {
		for _, sid := range boundSessionIDs {
			if mErr := s.pool.editDiff.MigrateSessionRepoRoot(postCtx, sid, res.OldNormalizedTargetPath, res.Repo.OriginRootPath); mErr != nil {
				slog.Warn("promote temp_clone: migrate session edit diff repo root failed",
					"project_id", projectID,
					"session_id", sid,
					"error", mErr,
				)
			}
		}
	}

	s.broadcastTopologyChange(contracts.MountRevisionActionPromoteTempClone, res.Project, res.Mount, mountID)
	if s.noticeBus != nil && res.Repo != nil {
		s.noticeBus.PublishRepoLibraryChanged(res.Repo.RepoID, "registered")
		if len(res.Repo.TagRefs) > 0 {
			s.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				Action: "tag_definitions_changed",
			})
		}
	}

	return &corev1.PromoteTempCloneMountResponse{
		Repo:    res.Repo.ToProto(),
		Project: res.Project.ToProto(),
		Mount:   res.Mount.ToProto(),
	}, nil
}

// UpdateProjectMountOptions 更新已挂载主项目的自动挂入后续新建 Worktree 选项并刷新监听表与拓扑通知（design/0105 §3.2）。
func (s *ProjectServer) UpdateProjectMountOptions(ctx context.Context, req *corev1.UpdateProjectMountOptionsRequest) (*corev1.UpdateProjectMountOptionsResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	tcm, ok := s.pm.(contracts.TempCloneAndWorktreeManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "update project mount options unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" || strings.TrimSpace(req.GetMountId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"project_id and mount_id are required",
			nil,
		))
	}
	projectID := strings.TrimSpace(req.GetProjectId())
	mountID := strings.TrimSpace(req.GetMountId())
	details, mount, err := tcm.UpdateProjectMountOptions(ctx, projectID, mountID, req.GetAutoAttachNewWorktrees())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	s.broadcastTopologyChange("update_mount_options", details, mount, mountID)
	return &corev1.UpdateProjectMountOptionsResponse{
		Project: details.ToProto(),
		Mount:   mount.ToProto(),
	}, nil
}

// DiscoverProjectWorktrees 轻量扫描虚拟项目内已挂载 Git 主项目关联的全部候选 Worktree 列表（design/0105 §3.2）。
func (s *ProjectServer) DiscoverProjectWorktrees(ctx context.Context, req *corev1.DiscoverProjectWorktreesRequest) (*corev1.DiscoverProjectWorktreesResponse, error) {
	if s.pm == nil {
		return nil, status.Error(codes.Unimplemented, "project service unavailable")
	}
	tcm, ok := s.pm.(contracts.TempCloneAndWorktreeManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "worktree discovery unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetProjectId()) == "" {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"project_id is required",
			nil,
		).WithViolations(contracts.NewFieldViolation("project_id", contracts.ReasonInvalidArgument, nil)))
	}
	candidates, err := tcm.DiscoverProjectWorktrees(ctx, strings.TrimSpace(req.GetProjectId()))
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	out := make([]*corev1.DiscoveredWorktreeItem, 0, len(candidates))
	for _, c := range candidates {
		out = append(out, c.ToProto())
	}
	return &corev1.DiscoverProjectWorktreesResponse{Candidates: out}, nil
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
	projectID, summary := s.publishTopologyChange(action, details, mount, fallbackMountID)
	if s.pool != nil && projectID != "" {
		s.pool.NotifyProjectTopologyChanged(projectID, summary)
	}
}

// publishTopologyChange 只分发单项兼容事件，批量操作在全部事件发出后统一刷新会话。
func (s *ProjectServer) publishTopologyChange(action string, details *contracts.ProjectDetails, mount *contracts.ProjectMountRecord, fallbackMountID string) (string, string) {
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
	isWorktree := false
	mountKind := ""
	remoteURL := ""
	if mount != nil {
		if mount.MountID != "" {
			mountID = mount.MountID
		}
		mountAlias = mount.MountAlias
		mountKind = mount.NormalizedMountKind()
		remoteURL = mount.RemoteURL
		if action != contracts.MountRevisionActionDetach {
			activeTargetPath = mount.ActiveTargetPath
			activeWorktreeBranch = mount.ActiveWorktreeBranch
			isWorktree = mount.IsWorktree
		}
	}
	if s.noticeBus != nil && projectID != "" {
		s.noticeBus.PublishProjectTopologyChangedWithMeta(
			projectID,
			action,
			mountID,
			mountAlias,
			activeTargetPath,
			activeWorktreeBranch,
			layoutMode,
			isWorktree,
			mountKind,
			remoteURL,
		)
	}
	return projectID, formatTopologyUpdateMessage(action, mountAlias, mountID, activeTargetPath, activeWorktreeBranch, layoutMode)
}

func formatTopologyUpdateMessage(action, mountAlias, mountID, activeTargetPath, activeWorktreeBranch, layoutMode string) string {
	label := mountAlias
	if label == "" {
		label = mountID
	}
	switch action {
	case "unarchived":
		return fmt.Sprintf("project was unarchived (layout=%s)", layoutMode)
	case contracts.MountRevisionActionAttach:
		if activeWorktreeBranch != "" {
			return fmt.Sprintf("mount %q attached (branch %q, target %q, layout=%s)", label, activeWorktreeBranch, activeTargetPath, layoutMode)
		}
		return fmt.Sprintf("mount %q attached (target %q, layout=%s)", label, activeTargetPath, layoutMode)
	case contracts.MountRevisionActionAttachTempClone:
		if activeWorktreeBranch != "" {
			return fmt.Sprintf("temp_clone mount %q attached (branch %q, layout=%s)", label, activeWorktreeBranch, layoutMode)
		}
		return fmt.Sprintf("temp_clone mount %q attached (layout=%s)", label, layoutMode)
	case contracts.MountRevisionActionPromoteTempClone:
		return fmt.Sprintf("temp_clone mount %q promoted to registered repo (target %q, layout=%s)", label, activeTargetPath, layoutMode)
	case contracts.MountRevisionActionAutoAttachWorktree:
		if activeWorktreeBranch != "" {
			return fmt.Sprintf("worktree mount %q auto-attached (branch %q, target %q, layout=%s)", label, activeWorktreeBranch, activeTargetPath, layoutMode)
		}
		return fmt.Sprintf("worktree mount %q auto-attached (target %q, layout=%s)", label, activeTargetPath, layoutMode)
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

func protoTempCloneSpecToContracts(spec *corev1.TempCloneSpec) contracts.TempCloneSpec {
	if spec == nil {
		return contracts.TempCloneSpec{}
	}
	return contracts.TempCloneSpec{
		RemoteURL:  strings.TrimSpace(spec.GetRemoteUrl()),
		CloneRef:   strings.TrimSpace(spec.GetCloneRef()),
		Depth:      spec.GetDepth(),
		FullClone:  spec.GetFullClone(),
		MountAlias: strings.TrimSpace(spec.GetMountAlias()),
	}
}

func protoProjectMountSpecsToContracts(specs []*corev1.ProjectMountSpec) []contracts.ProjectMountSpec {
	if len(specs) == 0 {
		return nil
	}
	out := make([]contracts.ProjectMountSpec, 0, len(specs))
	for _, spec := range specs {
		if spec == nil {
			continue
		}
		item := contracts.ProjectMountSpec{
			RepoID:                 strings.TrimSpace(spec.GetRepoId()),
			MountAlias:             strings.TrimSpace(spec.GetMountAlias()),
			WorktreePath:           strings.TrimSpace(spec.GetWorktreePath()),
			WorktreeBranch:         strings.TrimSpace(spec.GetWorktreeBranch()),
			CreateBranch:           strings.TrimSpace(spec.GetCreateBranch()),
			BaseRef:                strings.TrimSpace(spec.GetBaseRef()),
			AutoAttachNewWorktrees: spec.GetAutoAttachNewWorktrees(),
		}
		if tc := spec.GetTempClone(); tc != nil {
			converted := protoTempCloneSpecToContracts(tc)
			item.TempClone = &converted
		}
		out = append(out, item)
	}
	return out
}

func tempCloneProgressEventToProto(ev contracts.TempCloneProgressEvent) *corev1.TempCloneProgressNotice {
	return &corev1.TempCloneProgressNotice{
		ProjectId:         ev.ProjectID,
		ClientOperationId: ev.ClientOperationID,
		RemoteUrl:         ev.RemoteURL,
		MountAlias:        ev.MountAlias,
		Stage:             ev.Stage,
		Percent:           ev.Percent,
		Detail:            ev.Detail,
		ErrorReason:       ev.ErrorReason,
	}
}
