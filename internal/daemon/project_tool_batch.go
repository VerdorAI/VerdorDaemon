package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 私有批量与工作区挂载计划模型
// ==============================

const maxBatchProjectMountItems = 32

type resolvedAttachOp struct {
	Repo               *contracts.RegisteredRepoRecord
	MountAlias         string
	TargetWorktreePath string
	CreateBranch       string
	BaseRef            string
	ParentMountID      string
	ParentMountAlias   string
	ParentRepoMounted  bool
}

type resolvedProjectMountPlan struct {
	AttachOps         []resolvedAttachOp
	DetachMounts      []*contracts.ProjectMountRecord
	SkippedRepoIDs    []string
	WorkspaceID       string
	WorkspaceName     string
	WorkspaceRev      uint64
	ClearAll          bool
	TempCloneURL      *contracts.ValidatedRemoteGitURL
	ParentMountID     string
	ParentMountAlias  string
	ParentRepoMounted bool
}

func isBatchOrWorkspaceMountAction(action string) bool {
	switch action {
	case contracts.MountRevisionActionBatchAttach,
		contracts.MountRevisionActionAttachWorkspace,
		contracts.MountRevisionActionBatchDetach,
		contracts.MountRevisionActionDetachWorkspace:
		return true
	default:
		return false
	}
}

func hasForbiddenPathFields(pathVal, originPath, wsRoot, dir string) bool {
	return strings.TrimSpace(pathVal) != "" ||
		strings.TrimSpace(originPath) != "" ||
		strings.TrimSpace(wsRoot) != "" ||
		strings.TrimSpace(dir) != ""
}

func lookupRegisteredRepoByIDOrUniqueName(
	repos []*contracts.RegisteredRepoRecord,
	rawRef string,
) (*contracts.RegisteredRepoRecord, error) {
	ref := strings.TrimSpace(rawRef)
	if ref == "" {
		return nil, status.Errorf(
			codes.PermissionDenied,
			"%v: repo_id is required and must exist in registered_repos; call %s to discover available repo_id values",
			os.ErrPermission,
			ToolNameListRegisteredRepos,
		)
	}
	if len(repos) == 0 {
		return nil, status.Errorf(
			codes.PermissionDenied,
			"%v: repo_id %q is not in registered_repos (project library is currently empty; ask the user to register a repository first)",
			os.ErrPermission,
			ref,
		)
	}
	var nameMatches []*contracts.RegisteredRepoRecord
	for _, r := range repos {
		if r == nil {
			continue
		}
		if r.RepoID == ref {
			cp := *r
			return &cp, nil
		}
		if strings.EqualFold(strings.TrimSpace(r.DisplayName), ref) {
			cp := *r
			nameMatches = append(nameMatches, &cp)
		}
	}
	if len(nameMatches) == 1 {
		return nameMatches[0], nil
	}
	if len(nameMatches) > 1 {
		ids := make([]string, 0, len(nameMatches))
		for _, m := range nameMatches {
			ids = append(ids, m.RepoID)
		}
		sort.Strings(ids)
		return nil, status.Errorf(
			codes.PermissionDenied,
			"%v: repo_id %q is not in registered_repos and matches multiple repositories by display_name (%s); call %s and specify an exact repo_id",
			os.ErrPermission,
			ref,
			strings.Join(ids, ", "),
			ToolNameListRegisteredRepos,
		)
	}
	return nil, status.Errorf(
		codes.PermissionDenied,
		"%v: repo_id %q is not in registered_repos; call %s to list available registered repositories",
		os.ErrPermission,
		ref,
		ToolNameListRegisteredRepos,
	)
}

func lookupWorkspacePresetByIDOrUniqueName(
	ctx context.Context,
	pm contracts.ProjectManager,
	workspaceID string,
	workspaceName string,
) (*contracts.WorkspacePresetRecord, error) {
	presetMgr, ok := pm.(contracts.WorkspacePresetManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "workspace presets unavailable")
	}
	presets, err := presetMgr.ListWorkspacePresets(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	id := strings.TrimSpace(workspaceID)
	name := strings.TrimSpace(workspaceName)
	if id == "" && name == "" {
		return nil, status.Errorf(
			codes.InvalidArgument,
			"workspace_id or workspace_name is required; call %s to list saved virtual workspaces",
			ToolNameListRegisteredRepos,
		)
	}
	if id != "" {
		for _, p := range presets {
			if p != nil && p.WorkspaceID == id {
				cp := *p
				cp.RepoIDs = append([]string(nil), p.RepoIDs...)
				return &cp, nil
			}
		}
		// 兼容 AI 误把工作区名称填入 workspace_id，仅唯一命中时消歧。
		if name == "" {
			name = id
		}
	}
	var matches []*contracts.WorkspacePresetRecord
	for _, p := range presets {
		if p != nil && strings.EqualFold(strings.TrimSpace(p.Name), name) {
			cp := *p
			cp.RepoIDs = append([]string(nil), p.RepoIDs...)
			matches = append(matches, &cp)
		}
	}
	if len(matches) == 1 {
		return matches[0], nil
	}
	if len(matches) > 1 {
		ids := make([]string, 0, len(matches))
		for _, m := range matches {
			ids = append(ids, m.WorkspaceID)
		}
		sort.Strings(ids)
		return nil, status.Errorf(
			codes.InvalidArgument,
			"workspace %q matches multiple presets (%s); specify an exact workspace_id",
			name,
			strings.Join(ids, ", "),
		)
	}
	return nil, status.Errorf(
		codes.NotFound,
		"virtual workspace %q not found; call %s to list saved virtual workspaces",
		firstNonEmpty(id, name),
		ToolNameListRegisteredRepos,
	)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func activeProjectMounts(ctx context.Context, pm contracts.ProjectManager, projectID string) ([]*contracts.ProjectMountRecord, error) {
	details, err := pm.GetProject(ctx, projectID)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if details == nil {
		return nil, nil
	}
	out := make([]*contracts.ProjectMountRecord, 0, len(details.Mounts))
	for _, m := range details.Mounts {
		if m != nil && m.Status != contracts.MountStatusDetached {
			cp := *m
			out = append(out, &cp)
		}
	}
	return out, nil
}

func mountBelongsToRepo(m *contracts.ProjectMountRecord, repo *contracts.RegisteredRepoRecord) bool {
	if m == nil || repo == nil {
		return false
	}
	if m.RepoID != "" && m.RepoID == repo.RepoID {
		return true
	}
	repoKey := project.NormalizePathKey(repo.OriginRootPath)
	return repoKey != "" && project.NormalizePathKey(m.OriginRootPath) == repoKey
}

// findMountedParentForRepo 在当前虚拟项目活跃挂载中查找目标仓库已挂载的主仓挂载（优先非 Worktree 主挂载），
// 用于 AI 在已挂载主项目上新建 Worktree 时回填 parent_mount_id 并在审批卡高亮标注（design/0105 §2.6）。
func findMountedParentForRepo(
	mounts []*contracts.ProjectMountRecord,
	repo *contracts.RegisteredRepoRecord,
) *contracts.ProjectMountRecord {
	if repo == nil {
		return nil
	}
	var fallback *contracts.ProjectMountRecord
	for _, m := range mounts {
		if m == nil || m.Status == contracts.MountStatusDetached || m.IsTempClone() {
			continue
		}
		if !mountBelongsToRepo(m, repo) {
			continue
		}
		if !m.IsWorktree {
			return m
		}
		if fallback == nil {
			fallback = m
		}
	}
	return fallback
}

// ensureAITempCloneCleanForDetach 在 AI 发起卸载 temp_clone 挂载前执行 Fail-Closed 未保存改动校验（design/0105 §2.6）：
// 若存在脏文件、未推送提交、stash 或探测失败，立即拒绝 AI 卸载并提示必须由用户在界面决定转正或丢弃。
func ensureAITempCloneCleanForDetach(
	ctx context.Context,
	pm contracts.ProjectManager,
	projectID string,
	m *contracts.ProjectMountRecord,
) error {
	if m == nil || !m.IsTempClone() {
		return nil
	}
	tcm, ok := pm.(contracts.TempCloneAndWorktreeManager)
	if !ok {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneDirty,
			fmt.Sprintf("temporary clone %q cannot be verified for AI detach; ask the user to promote or discard it in the UI", m.MountAlias),
			map[string]string{"mount_id": m.MountID, "mount_alias": m.MountAlias},
		))
	}
	res, err := tcm.InspectTempCloneMount(ctx, projectID, m.MountID)
	if err != nil {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneDirty,
			fmt.Sprintf("temporary clone %q inspection failed; AI cannot discard it — ask the user to promote or discard it in the UI", m.MountAlias),
			map[string]string{"mount_id": m.MountID, "mount_alias": m.MountAlias},
		))
	}
	if res == nil || res.InspectFailed || res.HasUnsavedChanges {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneDirty,
			fmt.Sprintf("temporary clone %q has unsaved changes; AI cannot discard it — ask the user to promote or discard it in the UI", m.MountAlias),
			map[string]string{"mount_id": m.MountID, "mount_alias": m.MountAlias},
		))
	}
	return nil
}

// validateProjectMountToolPlan 解析并全量预检 request_project_mount 的单/批量/工作区/临时克隆请求，
// 在生成任何 PendingApproval 之前拦截非法路径、未登记仓库、不安全远端地址、子会话临时克隆、重复分支、空工作区、脏临时克隆卸载与越界挂载 ID。
func validateProjectMountToolPlan(
	ctx context.Context,
	pm contracts.ProjectManager,
	ws contracts.WorkspaceManager,
	projectID string,
	isSubSession bool,
	inputJSON string,
) (ProjectMountToolRequest, *contracts.RegisteredRepoRecord, *contracts.ProjectMountRecord, *resolvedProjectMountPlan, error) {
	var req ProjectMountToolRequest
	if err := json.Unmarshal([]byte(inputJSON), &req); err != nil {
		return req, nil, nil, nil, status.Errorf(codes.InvalidArgument, "invalid request_project_mount JSON: %v", err)
	}

	req.Action = strings.ToLower(strings.TrimSpace(req.Action))
	req.RepoID = strings.TrimSpace(req.RepoID)
	req.MountID = strings.TrimSpace(req.MountID)
	req.MountAlias = strings.TrimSpace(req.MountAlias)
	req.TargetWorktreePath = strings.TrimSpace(req.TargetWorktreePath)
	req.CreateBranch = strings.TrimSpace(req.CreateBranch)
	req.BaseRef = strings.TrimSpace(req.BaseRef)
	req.RemoteURL = strings.TrimSpace(req.RemoteURL)
	req.CloneRef = strings.TrimSpace(req.CloneRef)
	req.WorkspaceID = strings.TrimSpace(req.WorkspaceID)
	req.WorkspaceName = strings.TrimSpace(req.WorkspaceName)
	req.Reason = strings.TrimSpace(req.Reason)

	if hasForbiddenPathFields(req.ForbiddenPath, req.ForbiddenOriginPath, req.ForbiddenWorkspaceRoot, req.ForbiddenDirectory) {
		return req, nil, nil, nil, status.Errorf(
			codes.PermissionDenied,
			"%v: arbitrary unregistered filesystem paths are forbidden; use a registered repo_id",
			os.ErrPermission,
		)
	}
	for i := range req.Items {
		it := &req.Items[i]
		if hasForbiddenPathFields(it.ForbiddenPath, it.ForbiddenOriginPath, it.ForbiddenWorkspaceRoot, it.ForbiddenDirectory) {
			return req, nil, nil, nil, status.Errorf(
				codes.PermissionDenied,
				"%v: items[%d] contains forbidden arbitrary filesystem path; use a registered repo_id",
				os.ErrPermission,
				i,
			)
		}
		it.RepoID = strings.TrimSpace(it.RepoID)
		it.MountAlias = strings.TrimSpace(it.MountAlias)
		it.TargetWorktreePath = strings.TrimSpace(it.TargetWorktreePath)
		it.CreateBranch = strings.TrimSpace(it.CreateBranch)
		it.BaseRef = strings.TrimSpace(it.BaseRef)
	}

	plan := &resolvedProjectMountPlan{}

	switch req.Action {
	case contracts.MountRevisionActionAttachTempClone:
		if isSubSession {
			return req, nil, nil, nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonProjectTempCloneSubSessionForbidden,
				"subsessions are not allowed to attach temporary clones",
				nil,
			))
		}
		var (
			validated *contracts.ValidatedRemoteGitURL
			vErr      error
		)
		if wsOps, ok := ws.(contracts.TempCloneWorkspaceOps); ok && wsOps != nil {
			validated, vErr = wsOps.ValidateRemoteGitURL(req.RemoteURL)
		} else {
			validated, vErr = workspace.ValidateRemoteGitURL(req.RemoteURL)
		}
		if vErr != nil {
			return req, nil, nil, nil, rpcerr.ToStatus(ctx, vErr)
		}
		req.RemoteURL = validated.NormalizedURL
		if req.MountAlias == "" {
			req.MountAlias = validated.DefaultAlias
		}
		plan.TempCloneURL = validated
		return req, nil, nil, plan, nil

	case contracts.MountRevisionActionAttach:
		if req.CreateBranch != "" && req.TargetWorktreePath != "" {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "attach cannot specify both create_branch and target_worktree_path")
		}
		repos, err := pm.ListRegisteredRepos(ctx, "")
		if err != nil {
			return req, nil, nil, nil, mapDomainError(err)
		}
		matched, err := lookupRegisteredRepoByIDOrUniqueName(repos, req.RepoID)
		if err != nil {
			return req, nil, nil, nil, err
		}
		req.RepoID = matched.RepoID
		op := resolvedAttachOp{
			Repo:               matched,
			MountAlias:         req.MountAlias,
			TargetWorktreePath: req.TargetWorktreePath,
			CreateBranch:       req.CreateBranch,
			BaseRef:            req.BaseRef,
		}
		if existingMounts, mErr := activeProjectMounts(ctx, pm, projectID); mErr == nil {
			if parentMount := findMountedParentForRepo(existingMounts, matched); parentMount != nil {
				op.ParentMountID = parentMount.MountID
				op.ParentMountAlias = parentMount.MountAlias
				op.ParentRepoMounted = true
				plan.ParentMountID = parentMount.MountID
				plan.ParentMountAlias = parentMount.MountAlias
				plan.ParentRepoMounted = true
			}
		}
		plan.AttachOps = []resolvedAttachOp{op}
		return req, matched, nil, plan, nil

	case contracts.MountRevisionActionBatchAttach:
		rawItems := make([]ProjectMountBatchItem, 0, len(req.Items)+len(req.RepoIDs))
		rawItems = append(rawItems, req.Items...)
		for _, rawID := range req.RepoIDs {
			trimmed := strings.TrimSpace(rawID)
			if trimmed == "" {
				continue
			}
			rawItems = append(rawItems, ProjectMountBatchItem{
				RepoID:             trimmed,
				TargetWorktreePath: req.TargetWorktreePath,
				CreateBranch:       req.CreateBranch,
				BaseRef:            req.BaseRef,
			})
		}
		if len(rawItems) == 0 {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "batch_attach requires non-empty items or repo_ids")
		}
		if len(rawItems) > maxBatchProjectMountItems {
			return req, nil, nil, nil, status.Errorf(codes.InvalidArgument, "batch_attach exceeds max items limit (%d)", maxBatchProjectMountItems)
		}

		repos, err := pm.ListRegisteredRepos(ctx, "")
		if err != nil {
			return req, nil, nil, nil, mapDomainError(err)
		}
		existingMounts, err := activeProjectMounts(ctx, pm, projectID)
		if err != nil {
			return req, nil, nil, nil, err
		}

		existingOriginRepo := make(map[string]bool)
		existingTargetKey := make(map[string]bool)
		for _, m := range existingMounts {
			if m.RepoID != "" && !m.IsWorktree {
				existingOriginRepo[m.RepoID] = true
			}
			if key := project.NormalizePathKey(m.ActiveTargetPath); key != "" {
				existingTargetKey[key] = true
			}
		}

		seenOriginInBatch := make(map[string]bool)
		seenBranchInBatch := make(map[string]bool)
		seenWTPathInBatch := make(map[string]bool)
		skippedSet := make(map[string]bool)

		for idx, item := range rawItems {
			if item.CreateBranch != "" && item.TargetWorktreePath != "" {
				return req, nil, nil, nil, status.Errorf(
					codes.InvalidArgument,
					"items[%d] cannot specify both create_branch and target_worktree_path",
					idx,
				)
			}
			repo, rErr := lookupRegisteredRepoByIDOrUniqueName(repos, item.RepoID)
			if rErr != nil {
				return req, nil, nil, nil, rErr
			}

			switch {
			case item.CreateBranch != "":
				// 同一仓库允许并列创建多个不同分支工作树并与 main 主目录共存，仅拦截批内同仓同分支重复。
				branchKey := repo.RepoID + "::" + strings.ToLower(item.CreateBranch)
				if seenBranchInBatch[branchKey] {
					return req, nil, nil, nil, status.Errorf(
						codes.InvalidArgument,
						"duplicate create_branch %q for repo %q in batch_attach",
						item.CreateBranch,
						repo.DisplayName,
					)
				}
				seenBranchInBatch[branchKey] = true
				op := resolvedAttachOp{
					Repo:         repo,
					MountAlias:   item.MountAlias,
					CreateBranch: item.CreateBranch,
					BaseRef:      item.BaseRef,
				}
				if parentMount := findMountedParentForRepo(existingMounts, repo); parentMount != nil {
					op.ParentMountID = parentMount.MountID
					op.ParentMountAlias = parentMount.MountAlias
					op.ParentRepoMounted = true
				}
				plan.AttachOps = append(plan.AttachOps, op)

			case item.TargetWorktreePath != "":
				wtKey := repo.RepoID + "::" + project.NormalizePathKey(item.TargetWorktreePath)
				if existingTargetKey[project.NormalizePathKey(item.TargetWorktreePath)] || seenWTPathInBatch[wtKey] {
					if !skippedSet[repo.RepoID] {
						skippedSet[repo.RepoID] = true
						plan.SkippedRepoIDs = append(plan.SkippedRepoIDs, repo.RepoID)
					}
					continue
				}
				seenWTPathInBatch[wtKey] = true
				op := resolvedAttachOp{
					Repo:               repo,
					MountAlias:         item.MountAlias,
					TargetWorktreePath: item.TargetWorktreePath,
				}
				if parentMount := findMountedParentForRepo(existingMounts, repo); parentMount != nil {
					op.ParentMountID = parentMount.MountID
					op.ParentMountAlias = parentMount.MountAlias
					op.ParentRepoMounted = true
				}
				plan.AttachOps = append(plan.AttachOps, op)

			default:
				// 主目录挂载：若当前虚拟项目已存在该仓主目录活跃挂载或批内重复，则幂等跳过。
				if existingOriginRepo[repo.RepoID] || seenOriginInBatch[repo.RepoID] {
					if !skippedSet[repo.RepoID] {
						skippedSet[repo.RepoID] = true
						plan.SkippedRepoIDs = append(plan.SkippedRepoIDs, repo.RepoID)
					}
					continue
				}
				seenOriginInBatch[repo.RepoID] = true
				plan.AttachOps = append(plan.AttachOps, resolvedAttachOp{
					Repo:       repo,
					MountAlias: item.MountAlias,
				})
			}
		}

		if len(plan.AttachOps) == 0 {
			return req, nil, nil, nil, status.Error(
				codes.FailedPrecondition,
				"all requested repositories are already mounted in this virtual project (pass create_branch to add parallel git worktree mounts)",
			)
		}
		return req, plan.AttachOps[0].Repo, nil, plan, nil

	case contracts.MountRevisionActionAttachWorkspace:
		if req.TargetWorktreePath != "" {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "attach_workspace does not accept target_worktree_path; use create_branch for parallel worktree creation")
		}
		preset, err := lookupWorkspacePresetByIDOrUniqueName(ctx, pm, req.WorkspaceID, req.WorkspaceName)
		if err != nil {
			return req, nil, nil, nil, err
		}
		if len(preset.RepoIDs) == 0 {
			return req, nil, nil, nil, status.Errorf(codes.FailedPrecondition, "virtual workspace %q has no repositories", preset.Name)
		}
		if len(preset.RepoIDs) > maxBatchProjectMountItems {
			return req, nil, nil, nil, status.Errorf(codes.InvalidArgument, "virtual workspace %q exceeds max batch mount limit (%d)", preset.Name, maxBatchProjectMountItems)
		}
		repos, err := pm.ListRegisteredRepos(ctx, "")
		if err != nil {
			return req, nil, nil, nil, mapDomainError(err)
		}
		repoByID := make(map[string]*contracts.RegisteredRepoRecord, len(repos))
		for _, r := range repos {
			if r != nil {
				cp := *r
				repoByID[r.RepoID] = &cp
			}
		}
		existingMounts, err := activeProjectMounts(ctx, pm, projectID)
		if err != nil {
			return req, nil, nil, nil, err
		}

		plan.WorkspaceID = preset.WorkspaceID
		plan.WorkspaceName = preset.Name
		plan.WorkspaceRev = preset.Revision
		req.WorkspaceID = preset.WorkspaceID
		req.WorkspaceName = preset.Name

		for _, repoID := range preset.RepoIDs {
			repo, ok := repoByID[repoID]
			if !ok {
				return req, nil, nil, nil, status.Errorf(
					codes.FailedPrecondition,
					"virtual workspace %q contains unregistered repository %q; repair the workspace preset first",
					preset.Name,
					repoID,
				)
			}
			if req.CreateBranch != "" {
				// 显式指定 create_branch 时，为工作区全部成员并行创建分支工作树（可与已有 main 主目录共存）。
				op := resolvedAttachOp{
					Repo:         repo,
					CreateBranch: req.CreateBranch,
					BaseRef:      req.BaseRef,
				}
				if parentMount := findMountedParentForRepo(existingMounts, repo); parentMount != nil {
					op.ParentMountID = parentMount.MountID
					op.ParentMountAlias = parentMount.MountAlias
					op.ParentRepoMounted = true
				}
				plan.AttachOps = append(plan.AttachOps, op)
				continue
			}
			alreadyMounted := false
			for _, m := range existingMounts {
				if mountBelongsToRepo(m, repo) {
					alreadyMounted = true
					break
				}
			}
			if alreadyMounted {
				plan.SkippedRepoIDs = append(plan.SkippedRepoIDs, repo.RepoID)
				continue
			}
			plan.AttachOps = append(plan.AttachOps, resolvedAttachOp{Repo: repo})
		}
		if len(plan.AttachOps) == 0 {
			return req, nil, nil, nil, status.Errorf(
				codes.FailedPrecondition,
				"all repositories in virtual workspace %q are already mounted in this project (pass create_branch to add parallel worktree mounts)",
				preset.Name,
			)
		}
		return req, plan.AttachOps[0].Repo, nil, plan, nil

	case contracts.MountRevisionActionDetach:
		if req.MountID != "" {
			mount, err := findActiveProjectMount(ctx, pm, projectID, req.MountID)
			if err != nil {
				return req, nil, nil, nil, err
			}
			if mount.IsTempClone() {
				if guardErr := ensureAITempCloneCleanForDetach(ctx, pm, projectID, mount); guardErr != nil {
					return req, nil, nil, nil, guardErr
				}
			}
			plan.DetachMounts = []*contracts.ProjectMountRecord{mount}
			return req, nil, mount, plan, nil
		}
		if req.RepoID == "" {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "mount_id (or repo_id when uniquely mounted) is required for detach")
		}
		repos, err := pm.ListRegisteredRepos(ctx, "")
		if err != nil {
			return req, nil, nil, nil, mapDomainError(err)
		}
		repo, err := lookupRegisteredRepoByIDOrUniqueName(repos, req.RepoID)
		if err != nil {
			return req, nil, nil, nil, err
		}
		existingMounts, err := activeProjectMounts(ctx, pm, projectID)
		if err != nil {
			return req, nil, nil, nil, err
		}
		var matches []*contracts.ProjectMountRecord
		for _, m := range existingMounts {
			if mountBelongsToRepo(m, repo) {
				matches = append(matches, m)
			}
		}
		if len(matches) == 0 {
			return req, nil, nil, nil, status.Errorf(codes.PermissionDenied, "%v: repo %q has no active mount in project %q", os.ErrPermission, repo.DisplayName, projectID)
		}
		if len(matches) > 1 {
			labels := make([]string, 0, len(matches))
			for _, m := range matches {
				labels = append(labels, fmt.Sprintf("%s (mount_id=%s)", m.MountAlias, m.MountID))
			}
			return req, nil, nil, nil, status.Errorf(
				codes.InvalidArgument,
				"repo %q has %d active mounts (%s); specify exact mount_id or use action=\"batch_detach\" with repo_ids",
				repo.DisplayName,
				len(matches),
				strings.Join(labels, ", "),
			)
		}
		req.MountID = matches[0].MountID
		plan.DetachMounts = []*contracts.ProjectMountRecord{matches[0]}
		return req, nil, matches[0], plan, nil

	case contracts.MountRevisionActionBatchDetach:
		if len(req.MountIDs) == 0 && len(req.RepoIDs) == 0 {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "batch_detach requires non-empty mount_ids or repo_ids")
		}
		existingMounts, err := activeProjectMounts(ctx, pm, projectID)
		if err != nil {
			return req, nil, nil, nil, err
		}
		byMountID := make(map[string]*contracts.ProjectMountRecord, len(existingMounts))
		for _, m := range existingMounts {
			byMountID[m.MountID] = m
		}
		seenMount := make(map[string]bool)
		addMount := func(m *contracts.ProjectMountRecord) {
			if m == nil || seenMount[m.MountID] {
				return
			}
			seenMount[m.MountID] = true
			plan.DetachMounts = append(plan.DetachMounts, m)
		}

		for _, rawMID := range req.MountIDs {
			mid := strings.TrimSpace(rawMID)
			if mid == "" {
				continue
			}
			m, ok := byMountID[mid]
			if !ok {
				return req, nil, nil, nil, status.Errorf(codes.PermissionDenied, "%v: mount_id %q is not an active mount of project %q", os.ErrPermission, mid, projectID)
			}
			addMount(m)
		}
		if len(req.RepoIDs) > 0 {
			repos, rErr := pm.ListRegisteredRepos(ctx, "")
			if rErr != nil {
				return req, nil, nil, nil, mapDomainError(rErr)
			}
			for _, rawRID := range req.RepoIDs {
				rid := strings.TrimSpace(rawRID)
				if rid == "" {
					continue
				}
				repo, lErr := lookupRegisteredRepoByIDOrUniqueName(repos, rid)
				if lErr != nil {
					return req, nil, nil, nil, lErr
				}
				found := false
				for _, m := range existingMounts {
					if mountBelongsToRepo(m, repo) {
						addMount(m)
						found = true
					}
				}
				if !found {
					return req, nil, nil, nil, status.Errorf(codes.FailedPrecondition, "repository %q is not currently mounted in this virtual project", repo.DisplayName)
				}
			}
		}
		if len(plan.DetachMounts) == 0 {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "batch_detach resolved no active mounts")
		}
		if len(plan.DetachMounts) > maxBatchProjectMountItems {
			return req, nil, nil, nil, status.Errorf(codes.InvalidArgument, "batch_detach exceeds max items limit (%d)", maxBatchProjectMountItems)
		}
		for _, m := range plan.DetachMounts {
			if m != nil && m.IsTempClone() {
				if guardErr := ensureAITempCloneCleanForDetach(ctx, pm, projectID, m); guardErr != nil {
					return req, nil, nil, nil, guardErr
				}
			}
		}
		return req, nil, plan.DetachMounts[0], plan, nil

	case contracts.MountRevisionActionDetachWorkspace:
		existingMounts, err := activeProjectMounts(ctx, pm, projectID)
		if err != nil {
			return req, nil, nil, nil, err
		}
		if req.ClearAll && req.WorkspaceID == "" && req.WorkspaceName == "" {
			if len(existingMounts) == 0 {
				return req, nil, nil, nil, status.Error(codes.FailedPrecondition, "current virtual project has no active mounts to detach")
			}
			for _, m := range existingMounts {
				if m != nil && m.IsTempClone() {
					if guardErr := ensureAITempCloneCleanForDetach(ctx, pm, projectID, m); guardErr != nil {
						return req, nil, nil, nil, guardErr
					}
				}
			}
			plan.ClearAll = true
			plan.DetachMounts = existingMounts
			return req, nil, existingMounts[0], plan, nil
		}
		if req.WorkspaceID == "" && req.WorkspaceName == "" {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "detach_workspace requires workspace_id / workspace_name or clear_all=true")
		}
		preset, err := lookupWorkspacePresetByIDOrUniqueName(ctx, pm, req.WorkspaceID, req.WorkspaceName)
		if err != nil {
			return req, nil, nil, nil, err
		}
		plan.WorkspaceID = preset.WorkspaceID
		plan.WorkspaceName = preset.Name
		plan.WorkspaceRev = preset.Revision
		req.WorkspaceID = preset.WorkspaceID
		req.WorkspaceName = preset.Name

		repos, err := pm.ListRegisteredRepos(ctx, "")
		if err != nil {
			return req, nil, nil, nil, mapDomainError(err)
		}
		repoByID := make(map[string]*contracts.RegisteredRepoRecord, len(repos))
		for _, r := range repos {
			if r != nil {
				cp := *r
				repoByID[r.RepoID] = &cp
			}
		}
		seenMount := make(map[string]bool)
		for _, repoID := range preset.RepoIDs {
			repo := repoByID[repoID]
			for _, m := range existingMounts {
				if seenMount[m.MountID] {
					continue
				}
				matched := (m.RepoID != "" && m.RepoID == repoID) || (repo != nil && mountBelongsToRepo(m, repo))
				if matched {
					seenMount[m.MountID] = true
					plan.DetachMounts = append(plan.DetachMounts, m)
				}
			}
		}
		if len(plan.DetachMounts) == 0 {
			return req, nil, nil, nil, status.Errorf(
				codes.FailedPrecondition,
				"none of the repositories from virtual workspace %q are currently mounted in this project",
				preset.Name,
			)
		}
		return req, nil, plan.DetachMounts[0], plan, nil

	case contracts.MountRevisionActionSwitchWorktree:
		if req.MountID == "" {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "mount_id is required for switch_worktree")
		}
		modeCount := 0
		if req.ResetToOrigin {
			modeCount++
		}
		if req.TargetWorktreePath != "" {
			modeCount++
		}
		if req.CreateBranch != "" {
			modeCount++
		}
		if modeCount == 0 {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "switch_worktree requires target_worktree_path, create_branch, or reset_to_origin=true")
		}
		if modeCount > 1 {
			return req, nil, nil, nil, status.Error(codes.InvalidArgument, "switch_worktree target_worktree_path, create_branch, and reset_to_origin are mutually exclusive")
		}
		mount, err := findActiveProjectMount(ctx, pm, projectID, req.MountID)
		if err != nil {
			return req, nil, nil, nil, err
		}
		return req, nil, mount, plan, nil

	default:
		return req, nil, nil, nil, status.Errorf(codes.InvalidArgument, "unsupported request_project_mount action %q", req.Action)
	}
}

func buildMountApprovalDisplayJSONWithPlan(
	req ProjectMountToolRequest,
	repo *contracts.RegisteredRepoRecord,
	mount *contracts.ProjectMountRecord,
	plan *resolvedProjectMountPlan,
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
	if req.RemoteURL != "" {
		payload["remote_url"] = req.RemoteURL
	}
	if req.CloneRef != "" {
		payload["clone_ref"] = req.CloneRef
	}
	if req.Depth > 0 {
		payload["depth"] = req.Depth
	}
	if req.FullClone {
		payload["full_clone"] = true
	}
	if repo != nil {
		payload["display_name"] = repo.DisplayName
		payload["origin_root_path"] = repo.OriginRootPath
	}
	if mount != nil {
		payload["mount_alias"] = mount.MountAlias
		payload["mount_kind"] = mount.NormalizedMountKind()
		if mount.RemoteURL != "" {
			payload["remote_url"] = mount.RemoteURL
		}
		originPath, activePath := redactMountPathsForTool(mount, false)
		payload["origin_root_path"] = originPath
		payload["active_target_path"] = activePath
		if mount.ActiveWorktreeBranch != "" {
			payload["active_worktree_branch"] = mount.ActiveWorktreeBranch
		}
	}
	if plan != nil {
		if plan.TempCloneURL != nil {
			payload["remote_url"] = plan.TempCloneURL.NormalizedURL
			payload["remote_host"] = plan.TempCloneURL.Host
			payload["remote_scheme"] = plan.TempCloneURL.Scheme
			payload["insecure_transport"] = plan.TempCloneURL.InsecureTransport
		}
		if plan.ParentRepoMounted {
			payload["parent_repo_mounted"] = true
			if plan.ParentMountID != "" {
				payload["parent_mount_id"] = plan.ParentMountID
			}
			if plan.ParentMountAlias != "" {
				payload["parent_mount_alias"] = plan.ParentMountAlias
			}
		}
		if plan.WorkspaceID != "" {
			payload["workspace_id"] = plan.WorkspaceID
		}
		if plan.WorkspaceName != "" {
			payload["workspace_name"] = plan.WorkspaceName
		}
		if plan.ClearAll {
			payload["clear_all"] = true
		}
		if len(plan.SkippedRepoIDs) > 0 {
			payload["skipped_existing_count"] = len(plan.SkippedRepoIDs)
		}
		if len(plan.AttachOps) > 0 {
			items := make([]map[string]any, 0, len(plan.AttachOps))
			for _, op := range plan.AttachOps {
				entry := map[string]any{
					"repo_id":          op.Repo.RepoID,
					"display_name":     op.Repo.DisplayName,
					"origin_root_path": op.Repo.OriginRootPath,
				}
				if op.MountAlias != "" {
					entry["mount_alias"] = op.MountAlias
				}
				if op.CreateBranch != "" {
					entry["create_branch"] = op.CreateBranch
				}
				if op.BaseRef != "" {
					entry["base_ref"] = op.BaseRef
				}
				if op.TargetWorktreePath != "" {
					entry["target_worktree_path"] = op.TargetWorktreePath
				}
				if op.ParentRepoMounted {
					entry["parent_repo_mounted"] = true
					if op.ParentMountID != "" {
						entry["parent_mount_id"] = op.ParentMountID
					}
					if op.ParentMountAlias != "" {
						entry["parent_mount_alias"] = op.ParentMountAlias
					}
				}
				items = append(items, entry)
			}
			payload["items"] = items
		} else if len(plan.DetachMounts) > 0 {
			items := make([]map[string]any, 0, len(plan.DetachMounts))
			for _, m := range plan.DetachMounts {
				originPath, activePath := redactMountPathsForTool(m, false)
				entry := map[string]any{
					"mount_id":           m.MountID,
					"repo_id":            m.RepoID,
					"display_name":       m.MountAlias,
					"mount_alias":        m.MountAlias,
					"mount_kind":         m.NormalizedMountKind(),
					"origin_root_path":   originPath,
					"active_target_path": activePath,
					"is_worktree":        m.IsWorktree,
				}
				if m.RemoteURL != "" {
					entry["remote_url"] = m.RemoteURL
				}
				if m.ActiveWorktreeBranch != "" {
					entry["active_worktree_branch"] = m.ActiveWorktreeBranch
				}
				items = append(items, entry)
			}
			payload["items"] = items
		}
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func buildMountApprovalSummaryWithPlan(
	req ProjectMountToolRequest,
	repo *contracts.RegisteredRepoRecord,
	mount *contracts.ProjectMountRecord,
	plan *resolvedProjectMountPlan,
) string {
	var base string
	switch req.Action {
	case contracts.MountRevisionActionAttachTempClone:
		urlLabel := req.RemoteURL
		if plan != nil && plan.TempCloneURL != nil && plan.TempCloneURL.NormalizedURL != "" {
			urlLabel = plan.TempCloneURL.NormalizedURL
		}
		base = fmt.Sprintf("Clone remote repository %q into temporary directory", urlLabel)
		if plan != nil && plan.TempCloneURL != nil && plan.TempCloneURL.InsecureTransport {
			base += " [insecure plaintext HTTP]"
		}
	case contracts.MountRevisionActionAttach:
		label := req.RepoID
		if repo != nil {
			label = fmt.Sprintf("%q (%s)", repo.DisplayName, repo.OriginRootPath)
		}
		switch {
		case req.CreateBranch != "":
			if plan != nil && plan.ParentRepoMounted {
				base = fmt.Sprintf("Create worktree branch %q from mounted main project %s", req.CreateBranch, label)
			} else {
				base = fmt.Sprintf("Create worktree branch %q and attach repository %s", req.CreateBranch, label)
			}
		case req.TargetWorktreePath != "":
			base = fmt.Sprintf("Attach worktree %q of repository %s", req.TargetWorktreePath, label)
		default:
			base = fmt.Sprintf("Attach repository %s", label)
		}
	case contracts.MountRevisionActionBatchAttach:
		count := 0
		wtCount := 0
		if plan != nil {
			count = len(plan.AttachOps)
			for _, op := range plan.AttachOps {
				if op.CreateBranch != "" {
					wtCount++
				}
			}
		}
		if wtCount > 0 {
			base = fmt.Sprintf("Batch create %d worktree(s) and attach %d mount(s)", wtCount, count)
		} else {
			base = fmt.Sprintf("Batch attach %d repositories", count)
		}
	case contracts.MountRevisionActionAttachWorkspace:
		wsName := req.WorkspaceName
		count := 0
		if plan != nil {
			wsName = firstNonEmpty(plan.WorkspaceName, wsName, plan.WorkspaceID)
			count = len(plan.AttachOps)
		}
		if req.CreateBranch != "" {
			base = fmt.Sprintf("Attach virtual workspace %q (%d repo(s)) on new worktree branch %q", wsName, count, req.CreateBranch)
		} else {
			base = fmt.Sprintf("Attach virtual workspace %q (%d repo(s))", wsName, count)
		}
	case contracts.MountRevisionActionDetach:
		if mount != nil {
			if mount.IsTempClone() {
				if remote := strings.TrimSpace(mount.RemoteURL); remote != "" {
					base = fmt.Sprintf("Detach repository %q (%s)", mount.MountAlias, remote)
				} else {
					base = fmt.Sprintf("Detach repository %q", mount.MountAlias)
				}
			} else {
				base = fmt.Sprintf("Detach repository %q (%s)", mount.MountAlias, mount.OriginRootPath)
			}
		} else {
			base = fmt.Sprintf("Detach mount %q", req.MountID)
		}
	case contracts.MountRevisionActionBatchDetach:
		count := 0
		if plan != nil {
			count = len(plan.DetachMounts)
		}
		base = fmt.Sprintf("Batch detach %d mount(s)", count)
	case contracts.MountRevisionActionDetachWorkspace:
		count := 0
		if plan != nil {
			count = len(plan.DetachMounts)
		}
		if plan != nil && plan.ClearAll {
			base = fmt.Sprintf("Detach all %d mount(s) from current virtual workspace", count)
		} else {
			wsName := req.WorkspaceName
			if plan != nil {
				wsName = firstNonEmpty(plan.WorkspaceName, wsName, plan.WorkspaceID)
			}
			base = fmt.Sprintf("Detach virtual workspace %q (%d mount(s))", wsName, count)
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

type mountedEntryOutcome struct {
	Mount             *contracts.ProjectMountRecord
	CreatedWorktreeAt string
	OriginRootPath    string
}

// redactMountPathsForTool 在目标挂载为 temp_clone 时，将面向审批载荷与 AI 工具输出的路径统一脱敏为 mount_alias，
// 绝不泄露 ~/.verdor/daemon/p/<hash>/ 内部实体目录路径（design/0105 §2.1）。
func redactMountPathsForTool(m *contracts.ProjectMountRecord, detached bool) (originPath, activePath string) {
	if m == nil {
		return "", ""
	}
	if m.IsTempClone() {
		originPath = m.MountAlias
		if !detached {
			activePath = m.MountAlias
		}
		return originPath, activePath
	}
	originPath = m.OriginRootPath
	if !detached {
		activePath = m.ActiveTargetPath
	}
	return originPath, activePath
}

func mountRecordToToolPayload(m *contracts.ProjectMountRecord, detached bool) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	originPath, activePath := redactMountPathsForTool(m, detached)
	activeBranch := m.ActiveWorktreeBranch
	if detached {
		activeBranch = ""
	}
	payload := map[string]any{
		"mount_id":               m.MountID,
		"repo_id":                m.RepoID,
		"mount_alias":            m.MountAlias,
		"origin_root_path":       originPath,
		"active_target_path":     activePath,
		"active_worktree_branch": activeBranch,
		"is_worktree":            m.IsWorktree,
	}
	if kind := m.NormalizedMountKind(); kind != "" {
		payload["mount_kind"] = kind
	}
	if m.IsTempClone() && strings.TrimSpace(m.RemoteURL) != "" {
		payload["remote_url"] = m.RemoteURL
	}
	return payload
}

// executeApprovedBatchOrWorkspacePlan 执行已批准的 batch_attach / attach_workspace / batch_detach / detach_workspace 计划，
// 保证批量挂入中途失败时逆序回滚本批已建挂载与新建 Worktree，并合并触发单次 NotifyProjectTopologyChanged。
func (p *DaemonCorePool) executeApprovedBatchOrWorkspacePlan(
	ctx context.Context,
	pm contracts.ProjectManager,
	pending *pendingProjectMountApproval,
) (string, error) {
	plan := pending.plan
	if plan == nil {
		return "", status.Error(codes.InvalidArgument, "missing resolved batch mount plan")
	}

	switch pending.req.Action {
	case contracts.MountRevisionActionBatchAttach, contracts.MountRevisionActionAttachWorkspace:
		return p.executeBatchAttachOps(ctx, pm, pending, plan)
	case contracts.MountRevisionActionBatchDetach, contracts.MountRevisionActionDetachWorkspace:
		return p.executeBatchDetachOps(ctx, pm, pending, plan)
	default:
		return "", status.Errorf(codes.InvalidArgument, "unsupported batch action %q", pending.req.Action)
	}
}

func (p *DaemonCorePool) executeBatchAttachOps(
	ctx context.Context,
	pm contracts.ProjectManager,
	pending *pendingProjectMountApproval,
	plan *resolvedProjectMountPlan,
) (string, error) {
	// 批前再核验一次所有目标 repo 均仍在 registered_repos（Check-at-Resolve）。
	repos, err := pm.ListRegisteredRepos(ctx, "")
	if err != nil {
		return "", mapDomainError(err)
	}
	registeredSet := make(map[string]bool, len(repos))
	for _, r := range repos {
		if r != nil {
			registeredSet[r.RepoID] = true
		}
	}
	for _, op := range plan.AttachOps {
		if !registeredSet[op.Repo.RepoID] {
			return "", status.Errorf(codes.PermissionDenied, "%v: repo_id %q is no longer in registered_repos", os.ErrPermission, op.Repo.RepoID)
		}
	}

	// SubSession 批量挂载走 ScopeArbiter 同步父子扩权（或父范围内原子挂载）。
	if pending.isSubSession && p.ScopeArbiter() != nil {
		return p.executeSubSessionBatchAttach(ctx, pm, pending, plan)
	}

	attached := make([]mountedEntryOutcome, 0, len(plan.AttachOps))
	var latestDetails *contracts.ProjectDetails

	rollbackAttached := func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
		defer cancel()
		for i := len(attached) - 1; i >= 0; i-- {
			entry := attached[i]
			if entry.Mount != nil && entry.Mount.MountID != "" {
				_, _ = pm.DetachProjectMount(cleanupCtx, pending.projectID, entry.Mount.MountID, true)
			}
			if entry.CreatedWorktreeAt != "" && entry.OriginRootPath != "" && p.workspace != nil {
				_ = p.workspace.RemoveWorktree(cleanupCtx, entry.OriginRootPath, entry.CreatedWorktreeAt, true)
			}
		}
	}

	for _, op := range plan.AttachOps {
		parentMountID := ""
		if op.CreateBranch != "" || op.TargetWorktreePath != "" {
			parentMountID = op.ParentMountID
		}
		details, mount, attachErr := pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
			ProjectID:     pending.projectID,
			RepoID:        op.Repo.RepoID,
			MountAlias:    op.MountAlias,
			WorktreePath:  op.TargetWorktreePath,
			CreateBranch:  op.CreateBranch,
			BaseRef:       op.BaseRef,
			ParentMountID: parentMountID,
		})
		if attachErr != nil {
			rollbackAttached()
			return "", mapDomainError(attachErr)
		}
		latestDetails = details
		createdWT := ""
		if op.CreateBranch != "" && mount != nil && mount.IsWorktree {
			createdWT = mount.ActiveTargetPath
		}
		attached = append(attached, mountedEntryOutcome{
			Mount:             mount,
			CreatedWorktreeAt: createdWT,
			OriginRootPath:    op.Repo.OriginRootPath,
		})
	}

	layoutMode := ""
	if latestDetails != nil && latestDetails.Project != nil {
		layoutMode = latestDetails.Project.LayoutMode
	}

	summaries := make([]string, 0, len(attached))
	outMounts := make([]map[string]any, 0, len(attached))
	for _, entry := range attached {
		m := entry.Mount
		if m == nil {
			continue
		}
		if p.noticeBus != nil {
			p.noticeBus.PublishProjectTopologyChanged(
				pending.projectID,
				contracts.MountRevisionActionAttach,
				m.MountID,
				m.MountAlias,
				m.ActiveTargetPath,
				m.ActiveWorktreeBranch,
				layoutMode,
			)
		}
		summaries = append(summaries, formatTopologyUpdateMessage(
			contracts.MountRevisionActionAttach,
			m.MountAlias,
			m.MountID,
			m.ActiveTargetPath,
			m.ActiveWorktreeBranch,
			layoutMode,
		))
		outMounts = append(outMounts, mountRecordToToolPayload(m, false))
	}
	if len(summaries) > 0 {
		p.NotifyProjectTopologyChanged(pending.projectID, strings.Join(summaries, "\n- "))
	}

	resPayload := map[string]any{
		"approved":    true,
		"action":      pending.req.Action,
		"project_id":  pending.projectID,
		"layout_mode": layoutMode,
		"mounts":      outMounts,
		"added_count": len(outMounts),
	}
	if plan.WorkspaceID != "" {
		resPayload["workspace_id"] = plan.WorkspaceID
		resPayload["workspace_name"] = plan.WorkspaceName
	}
	if len(plan.SkippedRepoIDs) > 0 {
		resPayload["skipped_existing_repo_ids"] = plan.SkippedRepoIDs
	}
	outBytes, _ := json.Marshal(resPayload)
	return string(outBytes), nil
}

func (p *DaemonCorePool) executeSubSessionBatchAttach(
	ctx context.Context,
	pm contracts.ProjectManager,
	pending *pendingProjectMountApproval,
	plan *resolvedProjectMountPlan,
) (string, error) {
	parentRec, pErr := p.getSessionRecord(ctx, pending.parentSessionID)
	if pErr != nil {
		return "", status.Errorf(codes.FailedPrecondition, "parent session %q no longer exists", pending.parentSessionID)
	}
	parentProjectID, wrapErr := p.ensureParentVirtualProject(ctx, pm, parentRec, pending.projectID)
	if wrapErr != nil {
		return "", wrapErr
	}
	arbiter := p.ScopeArbiter()

	outMounts := make([]map[string]any, 0, len(plan.AttachOps))
	var latestLayout string
	for _, op := range plan.AttachOps {
		syncRes, syncErr := arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
			ParentSessionID: pending.parentSessionID,
			ParentProjectID: parentProjectID,
			SubSessionID:    pending.sessionID,
			SubProjectID:    pending.projectID,
			RepoID:          op.Repo.RepoID,
			MountAlias:      op.MountAlias,
			CreateBranch:    op.CreateBranch,
			BaseRef:         op.BaseRef,
		})
		if syncErr != nil {
			return "", mapDomainError(syncErr)
		}
		p.broadcastSyncExpandTopology(parentProjectID, pending.projectID, syncRes)
		if syncRes != nil && syncRes.SubDetails != nil && syncRes.SubDetails.Project != nil {
			latestLayout = syncRes.SubDetails.Project.LayoutMode
		}
		if syncRes != nil && syncRes.SubMount != nil {
			outMounts = append(outMounts, mountRecordToToolPayload(syncRes.SubMount, false))
		}
	}

	resPayload := map[string]any{
		"approved":             true,
		"expands_parent_scope": pending.expandsParentScope,
		"synced_project_ids":   []string{parentProjectID, pending.projectID},
		"action":               pending.req.Action,
		"project_id":           pending.projectID,
		"layout_mode":          latestLayout,
		"mounts":               outMounts,
		"added_count":          len(outMounts),
	}
	if plan.WorkspaceID != "" {
		resPayload["workspace_id"] = plan.WorkspaceID
		resPayload["workspace_name"] = plan.WorkspaceName
	}
	if len(plan.SkippedRepoIDs) > 0 {
		resPayload["skipped_existing_repo_ids"] = plan.SkippedRepoIDs
	}
	outBytes, _ := json.Marshal(resPayload)
	return string(outBytes), nil
}

func (p *DaemonCorePool) executeBatchDetachOps(
	ctx context.Context,
	pm contracts.ProjectManager,
	pending *pendingProjectMountApproval,
	plan *resolvedProjectMountPlan,
) (string, error) {
	// 全量前置活跃写锁检查，杜绝卸到一半撞锁产生部分卸载。
	if active, otherTurnID := p.hasOtherActiveWriteOnProject(pending.projectID, pending.sessionID); active {
		return "", status.Errorf(codes.FailedPrecondition, "another active turn (%s) is writing to project %q", otherTurnID, pending.projectID)
	}
	if !pending.isSubSession {
		childProjectIDs := p.collectChildProjectIDsForParentProject(ctx, pending.projectID)
		if len(childProjectIDs) > 0 {
			existingMounts, _ := activeProjectMounts(ctx, pm, pending.projectID)
			detachIDSet := make(map[string]bool, len(plan.DetachMounts))
			for _, m := range plan.DetachMounts {
				detachIDSet[m.MountID] = true
			}
			// 仅当某仓库在本次批量卸载后不再有任何残留活跃挂载时，才需核验持有该仓的子会话写锁。
			remainingByRepo := make(map[string]int)
			for _, m := range existingMounts {
				if detachIDSet[m.MountID] {
					continue
				}
				key := firstNonEmpty(m.RepoID, project.NormalizePathKey(m.OriginRootPath))
				if key != "" {
					remainingByRepo[key]++
				}
			}
			checkedChild := make(map[string]bool)
			for _, m := range plan.DetachMounts {
				key := firstNonEmpty(m.RepoID, project.NormalizePathKey(m.OriginRootPath))
				if remainingByRepo[key] > 0 {
					continue
				}
				affected := p.filterChildProjectsHoldingMount(ctx, pm, childProjectIDs, key, m.OriginRootPath)
				for _, childProjID := range affected {
					if checkedChild[childProjID] {
						continue
					}
					checkedChild[childProjID] = true
					if active, turnID, _ := p.HasActiveWriteOnProject(ctx, childProjID, ""); active {
						return "", status.Errorf(
							codes.FailedPrecondition,
							"active subsession turn (%s) is writing to child project %q; wait or cancel subsession before detaching",
							turnID,
							childProjID,
						)
					}
				}
			}
		}
	}

	detachedPayloads := make([]map[string]any, 0, len(plan.DetachMounts))
	summaries := make([]string, 0, len(plan.DetachMounts))
	var latestLayout string

	// AI 批量卸载 temp_clone 前执行 TOCTOU 复检，绝不自动覆盖未保存改动。
	for _, target := range plan.DetachMounts {
		if target != nil && target.IsTempClone() {
			if guardErr := ensureAITempCloneCleanForDetach(ctx, pm, pending.projectID, target); guardErr != nil {
				return "", guardErr
			}
		}
	}

	for _, target := range plan.DetachMounts {
		if target == nil {
			continue
		}
		if !pending.isSubSession {
			details, detachedMount, _, detachErr := p.DetachProjectMountWithCascade(ctx, pending.projectID, target.MountID, pending.sessionID, false)
			if detachErr != nil {
				return "", mapDomainError(detachErr)
			}
			if details != nil && details.Project != nil {
				latestLayout = details.Project.LayoutMode
			}
			if detachedMount == nil {
				detachedMount = target
			}
			detachedPayloads = append(detachedPayloads, mountRecordToToolPayload(detachedMount, true))
			continue
		}

		var (
			details   *contracts.ProjectDetails
			detachErr error
		)
		if tcm, ok := pm.(contracts.TempCloneAndWorktreeManager); ok {
			details, detachErr = tcm.DetachProjectMountWithOptions(ctx, pending.projectID, target.MountID, true, false)
		} else {
			details, detachErr = pm.DetachProjectMount(ctx, pending.projectID, target.MountID, true)
		}
		if detachErr != nil {
			return "", mapDomainError(detachErr)
		}
		if details != nil && details.Project != nil {
			latestLayout = details.Project.LayoutMode
		}
		if p.noticeBus != nil {
			p.noticeBus.PublishProjectTopologyChangedWithMeta(
				pending.projectID,
				contracts.MountRevisionActionDetach,
				target.MountID,
				target.MountAlias,
				"",
				"",
				latestLayout,
				target.IsWorktree,
				target.NormalizedMountKind(),
				target.RemoteURL,
			)
		}
		summaries = append(summaries, formatTopologyUpdateMessage(
			contracts.MountRevisionActionDetach,
			target.MountAlias,
			target.MountID,
			"",
			"",
			latestLayout,
		))
		detachedPayloads = append(detachedPayloads, mountRecordToToolPayload(target, true))
	}

	if len(summaries) > 0 {
		p.NotifyProjectTopologyChanged(pending.projectID, strings.Join(summaries, "\n- "))
	}

	resPayload := map[string]any{
		"approved":        true,
		"action":          pending.req.Action,
		"project_id":      pending.projectID,
		"layout_mode":     latestLayout,
		"detached_mounts": detachedPayloads,
		"detached_count":  len(detachedPayloads),
	}
	if plan.WorkspaceID != "" {
		resPayload["workspace_id"] = plan.WorkspaceID
		resPayload["workspace_name"] = plan.WorkspaceName
	}
	if plan.ClearAll {
		resPayload["clear_all"] = true
	}
	outBytes, _ := json.Marshal(resPayload)
	return string(outBytes), nil
}
