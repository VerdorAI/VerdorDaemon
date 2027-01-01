package project

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出契约断言与回调注入方法（design/0105）
// ==============================

const (
	tempCloneStagingPrefix = ".clone-tmp-"
	promoteBackupPrefix    = ".promote-bak-"
	promoteStagingPrefix   = ".verdor-promote-"
)

// 编译期扩展契约一致性断言。
var _ contracts.TempCloneAndWorktreeManager = (*Manager)(nil)

// SetMountHandleReleaseHook 注入在锁外释放目录监听、差异追踪、会话后台任务与 Harness 句柄的屏障回调，
// 供卸载、归档清理及一键转正实体临时克隆目录前调用（design/0105 §2.1）。
func (m *Manager) SetMountHandleReleaseHook(hook contracts.MountHandleReleaseHook) {
	m.tempCloneHookMu.Lock()
	m.handleReleaseHook = hook
	m.tempCloneHookMu.Unlock()
}

// SetWorktreeInFlightSuppressor 注入在 Daemon 自身创建 Worktree 期间抑制外部监听自触发的配对回调（design/0105 §3.2）。
func (m *Manager) SetWorktreeInFlightSuppressor(suppressor contracts.WorktreeInFlightSuppressor) {
	m.tempCloneHookMu.Lock()
	m.worktreeSuppressor = suppressor
	m.tempCloneHookMu.Unlock()
}

// ==============================
// 导出结构化初始建项与动态 Worktree 管理方法（design/0105）
// ==============================

// CreateProjectWithMounts 创建虚拟项目并按结构化 initialMounts 与向后兼容的 initialRepoIDs
// 依次挂入主仓、已有 Worktree、原子新建分支 Worktree 及远端临时克隆（design/0105 §3.1）。
//
// 所有重 I/O（远端克隆与 CreateWorktree）均在 topoMu 锁外执行；若任一挂载失败，
// 仅逆序回滚本轮新建的临时克隆与由 CreateBranch 实际新建的受管工作树，严禁删除用户传入的既有 WorktreePath。
func (m *Manager) CreateProjectWithMounts(
	ctx context.Context,
	displayName string,
	initialRepoIDs []string,
	initialMounts []contracts.ProjectMountSpec,
	onProgress func(contracts.TempCloneProgressEvent),
) (*contracts.ProjectDetails, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	// 1. 预校验 initialMounts 与 initialRepoIDs，按向后兼容规则合并去重。
	type preparedSpec struct {
		spec       contracts.ProjectMountSpec
		repo       *contracts.RegisteredRepoRecord
		originPath string
		tempSpec   *contracts.TempCloneSpec
	}

	coveredRepoIDs := make(map[string]struct{}, len(initialMounts))
	for _, spec := range initialMounts {
		if rid := strings.TrimSpace(spec.RepoID); rid != "" {
			coveredRepoIDs[rid] = struct{}{}
		}
	}

	mergedSpecs := make([]contracts.ProjectMountSpec, 0, len(initialRepoIDs)+len(initialMounts))
	seenLegacyRepoIDs := make(map[string]struct{}, len(initialRepoIDs))
	for _, rawID := range initialRepoIDs {
		rid := strings.TrimSpace(rawID)
		if rid == "" {
			return nil, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				"initial_repo_ids contains empty repo_id",
				nil,
			).WithViolations(contracts.NewFieldViolation("initial_repo_ids", contracts.ReasonInvalidArgument, nil))
		}
		if _, covered := coveredRepoIDs[rid]; covered {
			continue
		}
		if _, dup := seenLegacyRepoIDs[rid]; dup {
			continue
		}
		seenLegacyRepoIDs[rid] = struct{}{}
		mergedSpecs = append(mergedSpecs, contracts.ProjectMountSpec{RepoID: rid})
	}
	mergedSpecs = append(mergedSpecs, initialMounts...)

	prepared := make([]preparedSpec, 0, len(mergedSpecs))
	for i, spec := range mergedSpecs {
		repoID := strings.TrimSpace(spec.RepoID)
		hasRepo := repoID != ""
		hasTempClone := spec.TempClone != nil
		if hasRepo == hasTempClone {
			return nil, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				fmt.Sprintf("initial_mounts[%d]: exactly one of repo_id or temp_clone must be set", i),
				nil,
			).WithViolations(contracts.NewFieldViolation("initial_mounts", contracts.ReasonInvalidArgument, nil))
		}

		if hasRepo {
			wtPath := strings.TrimSpace(spec.WorktreePath)
			createBranch := strings.TrimSpace(spec.CreateBranch)
			if wtPath != "" && createBranch != "" {
				return nil, fmt.Errorf("%w: worktree_path and create_branch are mutually exclusive", contracts.ErrInvalidArgument)
			}
			if createBranch != "" && m.ws == nil {
				return nil, fmt.Errorf("%w: workspace manager is required to create a new worktree", contracts.ErrPreconditionFailed)
			}

			repo, err := m.store.GetRegisteredRepo(ctx, repoID)
			if err != nil {
				if errors.Is(err, contracts.ErrNotFound) {
					return nil, contracts.WrapCodedError(
						contracts.ErrNotFound,
						contracts.ReasonProjectRepoNotFound,
						err,
						fmt.Sprintf("registered repo %q not found", repoID),
						map[string]string{"repo_name": repoID},
					).WithViolations(contracts.NewFieldViolation("initial_mounts", contracts.ReasonProjectRepoNotFound, map[string]string{"repo_name": repoID}))
				}
				return nil, err
			}
			originPath, _, valErr := m.validateManagedRepoPath(repo.OriginRootPath)
			if valErr != nil {
				return nil, valErr
			}
			if wtPath != "" {
				validatedWT, normWT, wtErr := m.validateManagedRepoPath(wtPath)
				if wtErr != nil {
					return nil, wtErr
				}
				if err := m.verifyWorktreeBelongsToOrigin(ctx, originPath, validatedWT, normWT); err != nil {
					return nil, err
				}
			}
			prepared = append(prepared, preparedSpec{
				spec:       spec,
				repo:       repo,
				originPath: originPath,
			})
			continue
		}

		// 模式 B：远端临时克隆静态预检。
		wsOps, ok := m.ws.(contracts.TempCloneWorkspaceOps)
		if !ok {
			return nil, contracts.NewCodedError(
				contracts.ErrUnsupported,
				contracts.ReasonUnsupported,
				"workspace manager does not support temp_clone operations",
				nil,
			)
		}
		if _, err := wsOps.ValidateRemoteGitURL(spec.TempClone.RemoteURL); err != nil {
			return nil, wrapInvalidTempCloneURLErr(err)
		}
		tc := *spec.TempClone
		if outerAlias := strings.TrimSpace(spec.MountAlias); outerAlias != "" {
			tc.MountAlias = outerAlias
		}
		prepared = append(prepared, preparedSpec{
			spec:     spec,
			tempSpec: &tc,
		})
	}

	// 2. 短持 topoMu 创建空虚拟项目投影目录。
	m.topoMu.Lock()
	if err := m.ensureProjectsRootDir(); err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	proj, err := m.createEmptyProjectLocked(ctx, strings.TrimSpace(displayName))
	m.topoMu.Unlock()
	if err != nil {
		return nil, err
	}

	type createdWorktreeEntry struct {
		originPath   string
		worktreePath string
	}
	var (
		createdMounts    []*contracts.ProjectMountRecord
		createdWorktrees []createdWorktreeEntry
		mainMountByRepo  = make(map[string]string)
	)

	// 回滚闭包：仅清理本轮新建临时克隆与 CreateBranch 新建工作树，绝不触碰用户既有 WorktreePath。
	rollbackAll := func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()

		m.topoMu.Lock()
		allowedTemp := make(map[string]struct{})
		for i := len(createdMounts) - 1; i >= 0; i-- {
			mt := createdMounts[i]
			if mt != nil && mt.IsTempClone() {
				allowedTemp[mt.MountAlias] = struct{}{}
				_ = removeTempCloneDirSafe(m.paths.ProjectsDir, proj, mt)
			}
		}
		_ = m.cleanupProjectionDirSafe(proj.ProjectionDir, allowedTemp)
		_ = m.store.DeleteProject(cleanupCtx, proj.ProjectID)
		m.topoMu.Unlock()

		if m.ws != nil {
			for i := len(createdWorktrees) - 1; i >= 0; i-- {
				cw := createdWorktrees[i]
				_ = m.ws.RemoveWorktree(cleanupCtx, cw.originPath, cw.worktreePath, true)
			}
		}
	}

	// 3. 逐项在 topoMu 锁外执行克隆/建树，短持 topoMu 上架挂入。
	for _, item := range prepared {
		if item.tempSpec != nil {
			res, cloneErr := m.AttachTempCloneMount(ctx, contracts.AttachTempCloneMountInput{
				ProjectID:  proj.ProjectID,
				Spec:       *item.tempSpec,
				OnProgress: onProgress,
			})
			if cloneErr != nil {
				rollbackAll()
				return nil, cloneErr
			}
			createdMounts = append(createdMounts, res.Mount)
			continue
		}

		wtPath := strings.TrimSpace(item.spec.WorktreePath)
		wtBranch := strings.TrimSpace(item.spec.WorktreeBranch)
		createBranch := strings.TrimSpace(item.spec.CreateBranch)

		var (
			releaseSuppress func(string)
			createdWTPath   string
		)
		if createBranch != "" {
			releaseSuppress = m.suppressWorktreeDiscovery(detectGitCommonDir(ctx, item.originPath))
			wtInfo, wtErr := m.ws.CreateWorktree(ctx, item.originPath, createBranch, strings.TrimSpace(item.spec.BaseRef), "")
			if wtErr != nil {
				releaseSuppress("")
				rollbackAll()
				return nil, wtErr
			}
			if wtInfo == nil || strings.TrimSpace(wtInfo.GetPath()) == "" {
				releaseSuppress("")
				rollbackAll()
				return nil, fmt.Errorf("%w: created worktree returned empty path", contracts.ErrPreconditionFailed)
			}
			wtPath = strings.TrimSpace(wtInfo.GetPath())
			createdWTPath = wtPath
			wtBranch = strings.TrimSpace(wtInfo.GetBranch())
			if wtBranch == "" {
				wtBranch = createBranch
			}
			createdWorktrees = append(createdWorktrees, createdWorktreeEntry{
				originPath:   item.originPath,
				worktreePath: wtPath,
			})
		}

		parentMountID := ""
		if wtPath != "" {
			parentMountID = mainMountByRepo[item.repo.RepoID]
		}

		m.topoMu.Lock()
		mount, attachErr := m.attachMountWithOptionsLocked(
			ctx,
			proj,
			item.repo,
			strings.TrimSpace(item.spec.MountAlias),
			wtPath,
			wtBranch,
			false,
			attachMountOptions{
				ParentMountID:          parentMountID,
				AutoAttachNewWorktrees: item.spec.AutoAttachNewWorktrees,
			},
		)
		m.topoMu.Unlock()
		if attachErr != nil {
			rollbackAll()
			if releaseSuppress != nil {
				releaseSuppress("")
			}
			return nil, attachErr
		}
		if releaseSuppress != nil {
			releaseSuppress(createdWTPath)
		}
		createdMounts = append(createdMounts, mount)
		if !mount.IsWorktree && mount.RepoID != "" {
			if _, exists := mainMountByRepo[mount.RepoID]; !exists {
				mainMountByRepo[mount.RepoID] = mount.MountID
			}
		}
	}

	m.topoMu.Lock()
	mounts, listErr := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if listErr == nil {
		listErr = m.syncProjectLayoutAndSnapshotLocked(ctx, proj, mounts)
	}
	m.topoMu.Unlock()
	if listErr != nil {
		rollbackAll()
		return nil, listErr
	}

	return &contracts.ProjectDetails{
		Project: proj,
		Mounts:  mounts,
	}, nil
}

// AttachTempCloneMount 在 topoMu 锁外安全克隆远端 Git 仓库至 p/<hash>/.clone-tmp-<uuid>，
// 克隆完成后短持 topoMu 分配最终挂载别名、原子改名上架并落库（design/0105 §2.1）。
func (m *Manager) AttachTempCloneMount(ctx context.Context, req contracts.AttachTempCloneMountInput) (*contracts.AttachTempCloneMountResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID := strings.TrimSpace(req.ProjectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}

	wsOps, ok := m.ws.(contracts.TempCloneWorkspaceOps)
	if !ok {
		return nil, contracts.NewCodedError(
			contracts.ErrUnsupported,
			contracts.ReasonUnsupported,
			"workspace manager does not support temp_clone operations",
			nil,
		)
	}

	validated, err := wsOps.ValidateRemoteGitURL(req.Spec.RemoteURL)
	if err != nil {
		return nil, wrapInvalidTempCloneURLErr(err)
	}
	if validated == nil || strings.TrimSpace(validated.NormalizedURL) == "" {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectTempCloneInvalidURL,
			"validated remote git URL is empty",
			nil,
		)
	}

	fallbackAlias := strings.TrimSpace(validated.DefaultAlias)
	if fallbackAlias == "" {
		fallbackAlias = fallbackAliasFromRemoteURL(validated.NormalizedURL)
	}
	aliasHint := normalizeMountAlias(req.Spec.MountAlias, fallbackAlias, nil)

	emitProgress := func(stage string, percent uint32, detail, errReason, alias string) {
		if req.OnProgress == nil {
			return
		}
		if alias == "" {
			alias = aliasHint
		}
		req.OnProgress(contracts.TempCloneProgressEvent{
			ProjectID:         projectID,
			ClientOperationID: strings.TrimSpace(req.ClientOperationID),
			RemoteURL:         validated.NormalizedURL,
			MountAlias:        alias,
			Stage:             stage,
			Percent:           percent,
			Detail:            detail,
			ErrorReason:       errReason,
		})
	}
	emitProgress("validating", 0, "validating remote repository", "", aliasHint)

	// Phase 1：短持 topoMu 校验项目未删除/未归档并登记在途暂存克隆目录。
	m.topoMu.Lock()
	if err := m.checkProjectNotDeleting(projectID); err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	if proj.ArchivedUnixMs != 0 {
		m.topoMu.Unlock()
		return nil, fmt.Errorf("%w: restore the archived project before attaching mounts", contracts.ErrPreconditionFailed)
	}
	if err := m.ensureProjectsRootDir(); err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	if err := ensurePrivateProjectionDir(proj.ProjectionDir); err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	tmpDir := filepath.Join(proj.ProjectionDir, tempCloneStagingPrefix+m.newID())
	unregisterTmp := m.registerInFlightTempDir(tmpDir)
	m.topoMu.Unlock()

	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = removeTempCloneDirPlatform(tmpDir)
		}
		unregisterTmp()
	}()

	// Phase 2：topoMu 锁外执行重 I/O 远端 Git 克隆。
	cloneRes, cloneErr := wsOps.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: validated.NormalizedURL,
		CloneRef:  strings.TrimSpace(req.Spec.CloneRef),
		Depth:     req.Spec.Depth,
		FullClone: req.Spec.FullClone,
		TargetDir: tmpDir,
		OnProgress: func(stage string, percent uint32, detail string) {
			emitProgress(stage, percent, detail, "", aliasHint)
		},
	})
	if cloneErr != nil {
		stage := "failed"
		if errors.Is(cloneErr, context.Canceled) {
			stage = "canceled"
		}
		wrapped := wrapTempCloneFailureErr(cloneErr)
		emitProgress(stage, 0, wrapped.Error(), extractErrorReasonString(wrapped), aliasHint)
		return nil, wrapped
	}
	if cloneRes == nil {
		cloneRes = &contracts.CloneRemoteRepoResult{
			NormalizedURL:     validated.NormalizedURL,
			InsecureTransport: validated.InsecureTransport,
		}
	}

	// Phase 3：短持 topoMu 复核项目未删除/未归档、分配最终别名、上架目录并写入数据库与诊断快照。
	m.topoMu.Lock()
	if err := m.checkProjectNotDeleting(projectID); err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	proj, err = m.store.GetProject(ctx, projectID)
	if err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	if proj.ArchivedUnixMs != 0 {
		m.topoMu.Unlock()
		return nil, fmt.Errorf("%w: project %q was archived during temp clone", contracts.ErrPreconditionFailed, projectID)
	}
	existingMounts, err := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	usedAliases := make(map[string]struct{}, len(existingMounts))
	var maxSortOrder int32 = -1
	for _, em := range existingMounts {
		if em == nil {
			continue
		}
		usedAliases[strings.ToLower(em.MountAlias)] = struct{}{}
		if em.SortOrder > maxSortOrder {
			maxSortOrder = em.SortOrder
		}
	}

	const maxAliasAttempts = 256
	var (
		alias     string
		finalDir  string
		allocated bool
	)
	for attempt := 0; attempt < maxAliasAttempts; attempt++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			m.topoMu.Unlock()
			return nil, ctxErr
		}
		candidate := normalizeMountAlias(req.Spec.MountAlias, fallbackAlias, usedAliases)
		candidateDir := filepath.Join(proj.ProjectionDir, candidate)
		_, statErr := m.lstatPath(candidateDir)
		if errors.Is(statErr, os.ErrNotExist) {
			alias = candidate
			finalDir = candidateDir
			allocated = true
			break
		}
		if statErr != nil {
			m.topoMu.Unlock()
			return nil, contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneFailed,
				statErr,
				fmt.Sprintf("inspect candidate temp_clone directory %q failed", candidate),
				nil,
			)
		}
		usedAliases[strings.ToLower(candidate)] = struct{}{}
	}
	if !allocated {
		m.topoMu.Unlock()
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			fmt.Sprintf("unable to allocate unique mount alias for %q after %d attempts", fallbackAlias, maxAliasAttempts),
			nil,
		)
	}

	if err := os.Rename(tmpDir, finalDir); err != nil {
		m.topoMu.Unlock()
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneFailed,
			err,
			fmt.Sprintf("publish temp_clone directory %q failed", alias),
			nil,
		)
	}
	cleanupTmp = false

	rollbackFinalDir := true
	defer func() {
		if rollbackFinalDir {
			_ = removeTempCloneDirPlatform(finalDir)
		}
	}()

	remoteURL := strings.TrimSpace(cloneRes.NormalizedURL)
	if remoteURL == "" {
		remoteURL = validated.NormalizedURL
	}
	insecureTransport := cloneRes.InsecureTransport || validated.InsecureTransport
	gitCommonDir := resolvePostRenameGitCommonDir(ctx, tmpDir, finalDir, cloneRes.GitCommonDir)
	nowMs := m.now().UnixMilli()
	mountID := m.newID()
	mountRec := &contracts.ProjectMountRecord{
		MountID:              mountID,
		ProjectID:            proj.ProjectID,
		RepoID:               "",
		MountAlias:           alias,
		OriginRootPath:       finalDir,
		ActiveTargetPath:     finalDir,
		ActiveWorktreeBranch: strings.TrimSpace(cloneRes.ActiveBranch),
		GitCommonDir:         gitCommonDir,
		IsWorktree:           false,
		SortOrder:            maxSortOrder + 1,
		Status:               contracts.MountStatusActive,
		AttachedUnixMs:       nowMs,
		DetachedUnixMs:       0,
		MountKind:            contracts.MountKindTempClone,
		RemoteURL:            remoteURL,
		CloneRef:             strings.TrimSpace(req.Spec.CloneRef),
		CloneDepth:           cloneRes.CloneDepth,
	}
	attachRev := &contracts.ProjectMountRevisionRecord{
		RevisionID:          m.newID(),
		ProjectID:           proj.ProjectID,
		MountID:             mountID,
		MountAlias:          alias,
		TargetPath:          finalDir,
		WorktreeBranch:      mountRec.ActiveWorktreeBranch,
		Action:              contracts.MountRevisionActionAttachTempClone,
		EffectiveFromUnixMs: nowMs,
		EffectiveToUnixMs:   0,
	}
	if err := m.store.CreateProjectMount(ctx, mountRec, attachRev); err != nil {
		m.topoMu.Unlock()
		return nil, err
	}

	mounts, err := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if err != nil {
		m.rollbackAttachedMountLocked(ctx, proj, mountRec)
		rollbackFinalDir = false
		m.topoMu.Unlock()
		return nil, err
	}
	if err := m.syncProjectLayoutAndSnapshotLocked(ctx, proj, mounts); err != nil {
		m.rollbackAttachedMountLocked(ctx, proj, mountRec)
		rollbackFinalDir = false
		m.topoMu.Unlock()
		return nil, err
	}

	rollbackFinalDir = false
	m.topoMu.Unlock()

	emitProgress("ready", 100, "temp clone ready", "", alias)

	return &contracts.AttachTempCloneMountResult{
		Project: &contracts.ProjectDetails{
			Project: proj,
			Mounts:  mounts,
		},
		Mount:             mountRec,
		HeadCommitSHA:     strings.TrimSpace(cloneRes.HeadCommitSHA),
		ActiveBranch:      strings.TrimSpace(cloneRes.ActiveBranch),
		InsecureTransport: insecureTransport,
	}, nil
}

// InspectTempCloneMount 对指定虚拟项目内的 temp_clone 挂载执行三合一 Fail-Closed 未保存改动预检（design/0105 §2.1）。
func (m *Manager) InspectTempCloneMount(ctx context.Context, projectID, mountID string) (*contracts.TempCloneInspectResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	mountID = strings.TrimSpace(mountID)
	if projectID == "" || mountID == "" {
		return nil, fmt.Errorf("%w: project_id and mount_id are required", contracts.ErrInvalidArgument)
	}

	wsOps, ok := m.ws.(contracts.TempCloneWorkspaceOps)
	if !ok {
		return nil, contracts.NewCodedError(
			contracts.ErrUnsupported,
			contracts.ReasonUnsupported,
			"workspace manager does not support temp_clone inspection",
			nil,
		)
	}

	mount, err := m.store.GetProjectMount(ctx, mountID)
	if err != nil {
		return nil, err
	}
	if mount.ProjectID != projectID {
		return nil, fmt.Errorf("%w: mount %q does not belong to project %q", contracts.ErrNotFound, mountID, projectID)
	}
	if mount.Status == contracts.MountStatusDetached {
		return nil, fmt.Errorf("%w: mount %q is already detached", contracts.ErrPreconditionFailed, mountID)
	}
	if !mount.IsTempClone() {
		return nil, fmt.Errorf("%w: mount %q is not a temp_clone mount", contracts.ErrPreconditionFailed, mountID)
	}

	res, err := wsOps.InspectTempClone(ctx, mount.ActiveTargetPath)
	if err != nil {
		return nil, err
	}
	return normalizeTempCloneInspectResult(mount, res), nil
}

// PromoteTempCloneMount 将实体 temp_clone 挂载一键转正入项目库（registered_repos），
// 并在原别名处无损替换为标准软链/Junction（design/0105 §2.1 跨盘原位换链五步法）。
func (m *Manager) PromoteTempCloneMount(ctx context.Context, req contracts.PromoteTempCloneInput) (*contracts.PromoteTempCloneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID := strings.TrimSpace(req.ProjectID)
	mountID := strings.TrimSpace(req.MountID)
	if projectID == "" || mountID == "" {
		return nil, fmt.Errorf("%w: project_id and mount_id are required", contracts.ErrInvalidArgument)
	}

	promoStore, ok := m.store.(contracts.TempCloneProjectStore)
	if !ok {
		return nil, contracts.NewCodedError(
			contracts.ErrUnsupported,
			contracts.ReasonUnsupported,
			"store does not support atomic temp_clone promotion",
			nil,
		)
	}

	destPath, destNormKey, existedEmptyDir, err := m.validateNewManagedRepoTarget(req.TargetRootPath)
	if err != nil {
		return nil, err
	}

	if !validRepoDescription(req.Description) {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"invalid description",
			nil,
		).WithViolations(contracts.NewFieldViolation("description", contracts.ReasonInvalidArgument, nil))
	}

	tagIDs := utility.UniqueTrimmed(req.TagIDs...)
	if len(tagIDs) > contracts.MaxRepoTags {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			fmt.Sprintf("repo cannot have more than %d tags", contracts.MaxRepoTags),
			nil,
		).WithViolations(contracts.NewFieldViolation("tag_ids", contracts.ReasonInvalidArgument, nil))
	}
	tagNames := make([]string, 0, len(tagIDs))
	for _, tid := range tagIDs {
		def, tErr := m.store.GetTagDefinition(ctx, tid)
		if tErr != nil {
			return nil, tErr
		}
		tagNames = append(tagNames, def.Name)
	}

	// 预检目标路径键未在项目库重复登记。
	if existingRepo, dupErr := m.store.GetRegisteredRepoByNormalizedKey(ctx, destNormKey); dupErr == nil && existingRepo != nil {
		repoName := repoDisplayLabel(existingRepo)
		meta := map[string]string{"repo_name": repoName}
		return nil, contracts.NewCodedError(
			contracts.ErrAlreadyExists,
			contracts.ReasonProjectRepoAlreadyExists,
			fmt.Sprintf("target path %q is already registered in project library", destPath),
			meta,
		).WithViolations(contracts.NewFieldViolation("target_root_path", contracts.ReasonProjectRepoAlreadyExists, meta))
	} else if dupErr != nil && !errors.Is(dupErr, contracts.ErrNotFound) {
		return nil, dupErr
	}

	// 锁外写锁检查（与 Detach/Switch 一致）。
	if err := m.checkProjectNotDeleting(projectID); err != nil {
		return nil, err
	}
	if !req.Force {
		if err := m.enforceNoActiveWrite(ctx, projectID, mountID); err != nil {
			return nil, err
		}
	}

	// 短持 topoMu 预检源挂载状态并记录保留原始大小写的真实物理路径 oldTarget（供 Windows MigrateSessionRepoRoot）。
	m.topoMu.Lock()
	proj, mount, srcPath, err := m.validateActiveTempCloneLocked(ctx, projectID, mountID)
	if err != nil {
		m.topoMu.Unlock()
		return nil, err
	}
	bakPath := filepath.Join(proj.ProjectionDir, promoteBackupPrefix+mount.MountAlias)
	if m.isInFlightTempDir(bakPath) {
		m.topoMu.Unlock()
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneBusy,
			fmt.Sprintf("temp_clone mount %q is already being promoted", mount.MountAlias),
			nil,
		)
	}
	oldTarget := filepath.Clean(mount.ActiveTargetPath)
	if realOld, rErr := filepath.EvalSymlinks(oldTarget); rErr == nil && realOld != "" {
		oldTarget = filepath.Clean(realOld)
	}
	mountAlias := mount.MountAlias
	m.topoMu.Unlock()

	displayName := strings.TrimSpace(req.DisplayName)
	if displayName == "" {
		if req.DisplayName != "" {
			return nil, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonProjectDisplayNameRequired,
				"display_name is required",
				nil,
			).WithViolations(contracts.NewFieldViolation("display_name", contracts.ReasonProjectDisplayNameRequired, nil))
		}
		displayName = fallbackRepoDisplayName(destPath)
	}
	if !validManualRepoText(displayName, 48) {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			"invalid display_name",
			nil,
		).WithViolations(contracts.NewFieldViolation("display_name", contracts.ReasonInvalidArgument, nil))
	}

	// Step 1（锁外）：执行句柄释放屏障，确保目录监听与 Harness 句柄全部释放。
	if err := m.invokeHandleReleaseHook(ctx, projectID, mountID, srcPath); err != nil {
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			err,
			fmt.Sprintf("release handles before promoting %q failed", mountAlias),
			nil,
		)
	}

	// 尝试同盘快速路径（未开启测试跨盘模拟时）：短持 topoMu 直接 os.Rename(srcPath, destPath)，
	// 若命中 EXDEV 则释放 topoMu 后退回跨盘锁外暂存复制五步法。
	crossDevice := m.simulateCrossDevicePromote
	if !crossDevice {
		m.topoMu.Lock()
		proj, mount, srcPath, err = m.validateActiveTempCloneLocked(ctx, projectID, mountID)
		if err != nil {
			m.topoMu.Unlock()
			return nil, err
		}
		if err := preparePromoteDestLocked(destPath, existedEmptyDir); err != nil {
			m.topoMu.Unlock()
			return nil, err
		}
		renameErr := os.Rename(srcPath, destPath)
		if renameErr == nil {
			res, commitErr := m.finishPromoteLocked(
				ctx,
				promoStore,
				proj,
				mount,
				srcPath,
				destPath,
				destNormKey,
				displayName,
				strings.TrimSpace(req.Description),
				tagIDs,
				tagNames,
				oldTarget,
				"",
				existedEmptyDir,
			)
			m.topoMu.Unlock()
			if commitErr != nil {
				return nil, commitErr
			}
			m.afterPromoteSuccess(res.Repo)
			return res, nil
		}
		restoreEmptyDestIfNeeded(destPath, existedEmptyDir)
		m.topoMu.Unlock()

		if !isCrossDeviceRenameError(renameErr) {
			return nil, contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectPromoteFailed,
				renameErr,
				fmt.Sprintf("move temp_clone %q to %q failed", mountAlias, destPath),
				nil,
			)
		}
		crossDevice = true
	}

	// Step 2（锁外跨盘搬迁预备）：复制前采集源目录指纹 preFP，再复制到目标父目录暂存目录并校验文件数与总字节数一致。
	preFP, _, preFPErr := fingerprintDirNoFollow(srcPath)
	if preFPErr != nil {
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			preFPErr,
			fmt.Sprintf("fingerprint source %q before cross-device copy failed", mountAlias),
			nil,
		)
	}
	stagingDir := filepath.Join(filepath.Dir(destPath), promoteStagingPrefix+m.newID())
	srcStats, copyErr := copyDirNoFollowSymlinks(srcPath, stagingDir)
	if copyErr != nil {
		_ = removeTempCloneDirPlatform(stagingDir)
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			copyErr,
			fmt.Sprintf("cross-device copy for %q failed", mountAlias),
			nil,
		)
	}
	dstStats, statErr := measureDirNoFollow(stagingDir)
	if statErr != nil || dstStats != srcStats {
		_ = removeTempCloneDirPlatform(stagingDir)
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			statErr,
			fmt.Sprintf("cross-device integrity check mismatch for %q (src=%+v dst=%+v)", mountAlias, srcStats, dstStats),
			nil,
		)
	}
	if m.onAfterCrossDeviceCopy != nil {
		m.onAfterCrossDeviceCopy(srcPath)
	}

	// Step 3（短持 topoMu 复核源目录指纹 + 原位换链 + 单事务提交）：
	// 复核 postFP == preFP -> 暂存目录原子上架 destPath -> 源目录改名 .promote-bak-<alias> 腾空原别名 -> 原位建软链 -> 单事务落库。
	m.topoMu.Lock()
	proj, mount, srcPath, err = m.validateActiveTempCloneLocked(ctx, projectID, mountID)
	if err != nil {
		m.topoMu.Unlock()
		_ = removeTempCloneDirPlatform(stagingDir)
		return nil, err
	}
	bakPath = filepath.Join(proj.ProjectionDir, promoteBackupPrefix+mount.MountAlias)
	if m.isInFlightTempDir(bakPath) {
		m.topoMu.Unlock()
		_ = removeTempCloneDirPlatform(stagingDir)
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneBusy,
			fmt.Sprintf("temp_clone mount %q is already being promoted", mount.MountAlias),
			nil,
		)
	}
	unregisterBak := m.registerInFlightTempDir(bakPath)

	postFP, _, postFPErr := fingerprintDirNoFollow(srcPath)
	if postFPErr != nil || postFP != preFP {
		unregisterBak()
		m.topoMu.Unlock()
		_ = removeTempCloneDirPlatform(stagingDir)
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			postFPErr,
			fmt.Sprintf("source directory %q changed during cross-device promote copy", mountAlias),
			nil,
		)
	}

	if err := preparePromoteDestLocked(destPath, existedEmptyDir); err != nil {
		unregisterBak()
		m.topoMu.Unlock()
		_ = removeTempCloneDirPlatform(stagingDir)
		return nil, err
	}
	if err := os.Rename(stagingDir, destPath); err != nil {
		restoreEmptyDestIfNeeded(destPath, existedEmptyDir)
		unregisterBak()
		m.topoMu.Unlock()
		_ = removeTempCloneDirPlatform(stagingDir)
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			err,
			fmt.Sprintf("finalize staging directory at %q failed", destPath),
			nil,
		)
	}

	if err := os.Rename(srcPath, bakPath); err != nil {
		_ = removeTempCloneDirPlatform(destPath)
		restoreEmptyDestIfNeeded(destPath, existedEmptyDir)
		unregisterBak()
		m.topoMu.Unlock()
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			err,
			fmt.Sprintf("backup source directory %q before link swap failed", srcPath),
			nil,
		)
	}

	res, commitErr := m.finishPromoteLocked(
		ctx,
		promoStore,
		proj,
		mount,
		srcPath,
		destPath,
		destNormKey,
		displayName,
		strings.TrimSpace(req.Description),
		tagIDs,
		tagNames,
		oldTarget,
		bakPath,
		existedEmptyDir,
	)
	m.topoMu.Unlock()

	if commitErr != nil {
		unregisterBak()
		return nil, commitErr
	}

	// Step 4（锁外）：单事务提交成功后安全删除 .promote-bak-<alias> 并广播项目库变更。
	_ = removeTempCloneDirPlatform(bakPath)
	unregisterBak()
	m.afterPromoteSuccess(res.Repo)
	return res, nil
}

// DetachProjectMountWithOptions 在严格解耦活跃 Turn 写锁覆盖（force）与临时克隆未保存改动确认（confirmDiscardTempClone）
// 后安全卸载挂载（design/0105 §2.1）。
//
// 即使传入 force=true，对 temp_clone 挂载也绝不跳过三合一 Fail-Closed 未保存改动检测；
// 仅当 confirmDiscardTempClone=true 或两次复检均证明干净时才删除实体目录。
func (m *Manager) DetachProjectMountWithOptions(
	ctx context.Context,
	projectID string,
	mountID string,
	force bool,
	confirmDiscardTempClone bool,
) (*contracts.ProjectDetails, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	mountID = strings.TrimSpace(mountID)
	if projectID == "" || mountID == "" {
		return nil, fmt.Errorf("%w: project_id and mount_id are required", contracts.ErrInvalidArgument)
	}

	if !force {
		if err := m.enforceNoActiveWrite(ctx, projectID, mountID); err != nil {
			return nil, err
		}
	}

	// 先探测挂载形态：普通 repo_link 走原单层摘链路径，temp_clone 走锁外预检 + 句柄释放 + 复检 + 五重守卫清理路径。
	mountProbe, err := m.store.GetProjectMount(ctx, mountID)
	if err != nil {
		return nil, err
	}
	if mountProbe.ProjectID != projectID {
		return nil, fmt.Errorf("%w: mount %q does not belong to project %q", contracts.ErrNotFound, mountID, projectID)
	}
	if mountProbe.Status == contracts.MountStatusDetached {
		return nil, fmt.Errorf("%w: mount %q is already detached", contracts.ErrPreconditionFailed, mountID)
	}

	if mountProbe.IsTempClone() {
		projProbe, pErr := m.store.GetProject(ctx, projectID)
		if pErr != nil {
			return nil, pErr
		}
		if projProbe.ArchivedUnixMs != 0 {
			return nil, fmt.Errorf("%w: restore the archived project before detaching mounts", contracts.ErrPreconditionFailed)
		}

		_, expectedFP, prepErr := m.prepareTempCloneRemovalWithFingerprintLockFree(ctx, projectID, mountProbe, confirmDiscardTempClone)
		if prepErr != nil {
			return nil, prepErr
		}
		details, _, finErr := m.finalizeTempCloneDetach(ctx, projectID, mountID, expectedFP, confirmDiscardTempClone, true)
		return details, finErr
	}

	m.topoMu.Lock()
	defer m.topoMu.Unlock()

	if err := m.checkProjectNotDeleting(projectID); err != nil {
		return nil, err
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		return nil, err
	}
	if proj.ArchivedUnixMs != 0 {
		return nil, fmt.Errorf("%w: restore the archived project before detaching mounts", contracts.ErrPreconditionFailed)
	}
	mount, err := m.store.GetProjectMount(ctx, mountID)
	if err != nil {
		return nil, err
	}
	if mount.ProjectID != proj.ProjectID {
		return nil, fmt.Errorf("%w: mount %q does not belong to project %q", contracts.ErrNotFound, mountID, projectID)
	}
	if mount.Status == contracts.MountStatusDetached {
		return nil, fmt.Errorf("%w: mount %q is already detached", contracts.ErrPreconditionFailed, mountID)
	}
	if mount.IsTempClone() {
		return nil, newTempCloneDirtyErr(mount.MountAlias, nil)
	}

	linkPath := filepath.Join(proj.ProjectionDir, mount.MountAlias)
	if err := removeMountLinkSafe(linkPath); err != nil {
		return nil, err
	}

	nowMs := m.now().UnixMilli()
	detachRev := &contracts.ProjectMountRevisionRecord{
		RevisionID:          m.newID(),
		ProjectID:           proj.ProjectID,
		MountID:             mount.MountID,
		MountAlias:          mount.MountAlias,
		TargetPath:          mount.ActiveTargetPath,
		WorktreeBranch:      mount.ActiveWorktreeBranch,
		Action:              contracts.MountRevisionActionDetach,
		EffectiveFromUnixMs: nowMs,
		EffectiveToUnixMs:   nowMs,
	}
	if err := m.store.DetachProjectMount(ctx, mount.MountID, nowMs, detachRev); err != nil {
		return nil, err
	}

	mounts, err := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if err != nil {
		return nil, err
	}
	if err := m.syncProjectLayoutAndSnapshotLocked(ctx, proj, mounts); err != nil {
		return nil, err
	}

	return &contracts.ProjectDetails{
		Project: proj,
		Mounts:  mounts,
	}, nil
}

// PrepareTempCloneRemovalForArchive 在会话归档或删会事务提交前，于 topoMu 锁外无损执行句柄释放屏障、
// 二次脏检（防 TOCTOU）与目录树指纹采集，绝不提前删除磁盘目录。
func (m *Manager) PrepareTempCloneRemovalForArchive(
	ctx context.Context,
	projectID string,
	mountID string,
	confirmDiscard bool,
) (*contracts.TempCloneInspectResult, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	mountID = strings.TrimSpace(mountID)
	if projectID == "" || mountID == "" {
		return nil, "", fmt.Errorf("%w: project_id and mount_id are required", contracts.ErrInvalidArgument)
	}
	if err := m.checkProjectNotDeleting(projectID); err != nil {
		return nil, "", err
	}

	if _, err := m.store.GetProject(ctx, projectID); err != nil {
		return nil, "", err
	}
	mountProbe, err := m.store.GetProjectMount(ctx, mountID)
	if err != nil {
		return nil, "", err
	}
	if mountProbe.ProjectID != projectID {
		return nil, "", fmt.Errorf("%w: mount %q does not belong to project %q", contracts.ErrNotFound, mountID, projectID)
	}
	if mountProbe.Status == contracts.MountStatusDetached {
		return nil, "", fmt.Errorf("%w: mount %q is already detached", contracts.ErrPreconditionFailed, mountID)
	}
	if !mountProbe.IsTempClone() {
		return nil, "", fmt.Errorf("%w: mount %q is not a temp_clone mount", contracts.ErrPreconditionFailed, mountID)
	}

	return m.prepareTempCloneRemovalWithFingerprintLockFree(ctx, projectID, mountProbe, confirmDiscard)
}

// FinalizeTempCloneRemovalForArchive 在归档或删会事务提交成功后，短持 topoMu 复核挂载与目录指纹、
// 同目录 O(1) 原子改名隔离 .clone-tmp-trash-*、以 5s WithoutCancel 执行 DB DetachProjectMount（失败无损改回原位），
// 提交后释放 topoMu 并在锁外递归删除磁盘目录。
func (m *Manager) FinalizeTempCloneRemovalForArchive(
	ctx context.Context,
	projectID string,
	mountID string,
	expectedFingerprint string,
	confirmDiscard bool,
) (*contracts.TempCloneInspectResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	mountID = strings.TrimSpace(mountID)
	if projectID == "" || mountID == "" {
		return nil, fmt.Errorf("%w: project_id and mount_id are required", contracts.ErrInvalidArgument)
	}
	_, meta, err := m.finalizeTempCloneDetach(ctx, projectID, mountID, strings.TrimSpace(expectedFingerprint), confirmDiscard, false)
	return meta, err
}

// RemoveTempCloneForArchive 在会话归档或顶层会话删除流程中复用「准备指纹 → 原子改名隔离 → DB 提交（失败原位回滚）→ 锁外递归删盘」统一流水线。
func (m *Manager) RemoveTempCloneForArchive(
	ctx context.Context,
	projectID string,
	mountID string,
	confirmDiscard bool,
) (*contracts.TempCloneInspectResult, error) {
	inspected, fp, err := m.PrepareTempCloneRemovalForArchive(ctx, projectID, mountID, confirmDiscard)
	if err != nil {
		return inspected, err
	}
	if _, err := m.FinalizeTempCloneRemovalForArchive(ctx, projectID, mountID, fp, confirmDiscard); err != nil {
		return inspected, err
	}
	return inspected, nil
}

// UpdateProjectMountOptions 更新指定已挂载主项目的自动挂入后续新建 Worktree 选项开关（design/0105 §3.2）。
func (m *Manager) UpdateProjectMountOptions(
	ctx context.Context,
	projectID string,
	mountID string,
	autoAttachNewWorktrees bool,
) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	mountID = strings.TrimSpace(mountID)
	if projectID == "" || mountID == "" {
		return nil, nil, fmt.Errorf("%w: project_id and mount_id are required", contracts.ErrInvalidArgument)
	}

	tcStore, ok := m.store.(contracts.TempCloneProjectStore)
	if !ok {
		return nil, nil, contracts.NewCodedError(
			contracts.ErrUnsupported,
			contracts.ReasonUnsupported,
			"store does not support updating project mount options",
			nil,
		)
	}

	m.topoMu.Lock()
	defer m.topoMu.Unlock()

	if err := m.checkProjectNotDeleting(projectID); err != nil {
		return nil, nil, err
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		return nil, nil, err
	}
	if proj.ArchivedUnixMs != 0 {
		return nil, nil, fmt.Errorf("%w: restore the archived project before updating mount options", contracts.ErrPreconditionFailed)
	}
	mount, err := m.store.GetProjectMount(ctx, mountID)
	if err != nil {
		return nil, nil, err
	}
	if mount.ProjectID != proj.ProjectID {
		return nil, nil, fmt.Errorf("%w: mount %q does not belong to project %q", contracts.ErrNotFound, mountID, projectID)
	}
	if mount.Status == contracts.MountStatusDetached {
		return nil, nil, fmt.Errorf("%w: mount %q is already detached", contracts.ErrPreconditionFailed, mountID)
	}
	if mount.IsTempClone() && autoAttachNewWorktrees {
		return nil, nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneSwitchForbidden,
			fmt.Sprintf("temp_clone mount %q does not support auto-attaching worktrees", mount.MountAlias),
			map[string]string{"mount_alias": mount.MountAlias},
		)
	}

	if err := tcStore.UpdateProjectMountOptions(ctx, proj.ProjectID, mount.MountID, autoAttachNewWorktrees); err != nil {
		return nil, nil, err
	}

	updatedMount, err := m.store.GetProjectMount(ctx, mount.MountID)
	if err != nil {
		return nil, nil, err
	}
	mounts, err := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if err != nil {
		return nil, nil, err
	}
	if err := m.writeProjectSnapshotLocked(proj, mounts); err != nil {
		return nil, nil, err
	}

	return &contracts.ProjectDetails{
		Project: proj,
		Mounts:  mounts,
	}, updatedMount, nil
}

// DiscoverProjectWorktrees 轻量扫描指定虚拟项目内已挂载 Git 主项目关联的全部候选 Worktree，
// 自动跳过 bare、prunable 与 locked 条目以及位于 ~/.verdor/ 内的非法自环路径，并比对当前已挂载路径标注 AlreadyMounted（design/0105 §3.2）。
func (m *Manager) DiscoverProjectWorktrees(ctx context.Context, projectID string) ([]contracts.DiscoveredWorktree, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}

	wsOps, ok := m.ws.(contracts.TempCloneWorkspaceOps)
	if !ok {
		return nil, contracts.NewCodedError(
			contracts.ErrUnsupported,
			contracts.ReasonUnsupported,
			"workspace manager does not support lightweight worktree discovery",
			nil,
		)
	}

	if _, err := m.store.GetProject(ctx, projectID); err != nil {
		return nil, err
	}
	mounts, err := m.store.ListProjectMounts(ctx, projectID, false)
	if err != nil {
		return nil, err
	}

	// 建立当前项目所有活跃挂载目标路径集合（支持规范键与 SameFile 双重比对）。
	mountedKeys := make(map[string]struct{}, len(mounts))
	mountedPaths := make([]string, 0, len(mounts))
	for _, mt := range mounts {
		if mt == nil || mt.Status == contracts.MountStatusDetached {
			continue
		}
		if key := NormalizePathKey(mt.ActiveTargetPath); key != "" {
			mountedKeys[key] = struct{}{}
		}
		mountedPaths = append(mountedPaths, mt.ActiveTargetPath)
	}

	// 按规范化 origin_root_path 去重主仓，优先选取非 worktree 挂载作为 ParentMountID。
	type repoScanGroup struct {
		originKey   string
		parentMount *contracts.ProjectMountRecord
	}
	groupIndex := make(map[string]int)
	var groups []repoScanGroup
	for _, mt := range mounts {
		if mt == nil || mt.Status == contracts.MountStatusDetached || mt.IsTempClone() {
			continue
		}
		originKey := NormalizePathKey(mt.OriginRootPath)
		if originKey == "" {
			continue
		}
		if idx, exists := groupIndex[originKey]; exists {
			if groups[idx].parentMount.IsWorktree && !mt.IsWorktree {
				groups[idx].parentMount = mt
			}
			continue
		}
		groupIndex[originKey] = len(groups)
		groups = append(groups, repoScanGroup{
			originKey:   originKey,
			parentMount: mt,
		})
	}

	seenCandidateKeys := make(map[string]struct{})
	var candidates []contracts.DiscoveredWorktree

	for _, grp := range groups {
		pm := grp.parentMount
		entries, listErr := wsOps.ListWorktreesPorcelainLight(ctx, pm.OriginRootPath)
		if listErr != nil {
			continue
		}

		repoDisplayName := fallbackRepoDisplayName(pm.OriginRootPath)
		if strings.TrimSpace(pm.RepoID) != "" {
			if reg, regErr := m.store.GetRegisteredRepo(ctx, pm.RepoID); regErr == nil && reg != nil {
				if name := strings.TrimSpace(reg.DisplayName); name != "" {
					repoDisplayName = name
				}
			}
		}

		for _, entry := range entries {
			if entry.Bare || entry.Prunable || entry.Locked {
				continue
			}
			rawPath := strings.TrimSpace(entry.Path)
			if rawPath == "" {
				continue
			}
			wtPath := filepath.Clean(StripWindowsExtendedPrefix(rawPath))
			wtKey := NormalizePathKey(wtPath)
			if wtKey == "" || wtKey == grp.originKey {
				continue
			}
			if sameExistingFile(wtPath, pm.OriginRootPath) {
				continue
			}
			if m.rejectSelfLoopPath(wtPath, wtKey) != nil {
				continue
			}
			if _, dup := seenCandidateKeys[wtKey]; dup {
				continue
			}
			seenCandidateKeys[wtKey] = struct{}{}

			_, alreadyMounted := mountedKeys[wtKey]
			if !alreadyMounted {
				for _, mp := range mountedPaths {
					if sameExistingFile(wtPath, mp) {
						alreadyMounted = true
						break
					}
				}
			}

			candidates = append(candidates, contracts.DiscoveredWorktree{
				RepoID:          pm.RepoID,
				ParentMountID:   pm.MountID,
				RepoDisplayName: repoDisplayName,
				WorktreePath:    wtPath,
				Branch:          strings.TrimPrefix(strings.TrimSpace(entry.Branch), "refs/heads/"),
				HeadCommit:      strings.TrimSpace(entry.HeadCommit),
				AlreadyMounted:  alreadyMounted,
			})
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].RepoDisplayName != candidates[j].RepoDisplayName {
			return candidates[i].RepoDisplayName < candidates[j].RepoDisplayName
		}
		if candidates[i].Branch != candidates[j].Branch {
			return candidates[i].Branch < candidates[j].Branch
		}
		return candidates[i].WorktreePath < candidates[j].WorktreePath
	})
	return candidates, nil
}

// AutoAttachDiscoveredWorktree 在父挂载开启 auto_attach_new_worktrees 时，幂等、安全地将新发现且归属该主仓的
// Worktree 原子挂入当前虚拟项目，并记录 [contracts.MountRevisionActionAutoAttachWorktree] 修订（design/0105 §3.2）。
func (m *Manager) AutoAttachDiscoveredWorktree(
	ctx context.Context,
	projectID string,
	parentMountID string,
	worktreePath string,
	branch string,
) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	projectID = strings.TrimSpace(projectID)
	parentMountID = strings.TrimSpace(parentMountID)
	worktreePath = strings.TrimSpace(worktreePath)
	branch = strings.TrimPrefix(strings.TrimSpace(branch), "refs/heads/")
	if projectID == "" || parentMountID == "" || worktreePath == "" {
		return nil, nil, fmt.Errorf("%w: project_id, parent_mount_id and worktree_path are required", contracts.ErrInvalidArgument)
	}

	validatedWT, normWT, valErr := m.validateManagedRepoPath(worktreePath)
	if valErr != nil {
		return nil, nil, valErr
	}

	m.topoMu.Lock()
	defer m.topoMu.Unlock()

	if err := m.checkProjectNotDeleting(projectID); err != nil {
		return nil, nil, err
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		return nil, nil, err
	}
	if proj.ArchivedUnixMs != 0 {
		return nil, nil, fmt.Errorf("%w: restore the archived project before auto-attaching worktrees", contracts.ErrPreconditionFailed)
	}

	parentMount, err := m.store.GetProjectMount(ctx, parentMountID)
	if err != nil {
		return nil, nil, err
	}
	if parentMount.ProjectID != proj.ProjectID {
		return nil, nil, fmt.Errorf("%w: parent mount %q does not belong to project %q", contracts.ErrNotFound, parentMountID, projectID)
	}
	if parentMount.Status == contracts.MountStatusDetached {
		return nil, nil, fmt.Errorf("%w: parent mount %q is already detached", contracts.ErrPreconditionFailed, parentMountID)
	}
	if parentMount.IsTempClone() {
		return nil, nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectTempCloneSwitchForbidden,
			fmt.Sprintf("temp_clone mount %q cannot auto-attach worktrees", parentMount.MountAlias),
			map[string]string{"mount_alias": parentMount.MountAlias},
		)
	}
	if !parentMount.AutoAttachNewWorktrees {
		return nil, nil, fmt.Errorf("%w: parent mount %q has auto_attach_new_worktrees disabled", contracts.ErrPreconditionFailed, parentMountID)
	}

	existingMounts, err := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if err != nil {
		return nil, nil, err
	}
	for _, em := range existingMounts {
		if em == nil || em.Status == contracts.MountStatusDetached {
			continue
		}
		if NormalizePathKey(em.ActiveTargetPath) == normWT || sameExistingFile(em.ActiveTargetPath, validatedWT) {
			return &contracts.ProjectDetails{
				Project: proj,
				Mounts:  existingMounts,
			}, em, nil
		}
	}

	originPath, originKey, err := m.validateManagedRepoPath(parentMount.OriginRootPath)
	if err != nil {
		return nil, nil, err
	}
	if normWT == originKey || sameExistingFile(validatedWT, originPath) {
		return nil, nil, fmt.Errorf("%w: target path %q is the main repository root, not a linked worktree", contracts.ErrPreconditionFailed, validatedWT)
	}
	if err := m.verifyWorktreeBelongsToOrigin(ctx, originPath, validatedWT, normWT); err != nil {
		return nil, nil, err
	}
	top, ok := runGitShort(ctx, validatedWT, "rev-parse", "--show-toplevel")
	if !ok || (NormalizePathKey(top) != normWT && !sameExistingFile(top, validatedWT)) {
		return nil, nil, fmt.Errorf("%w: path %q is not a git worktree root", contracts.ErrPreconditionFailed, validatedWT)
	}

	var (
		repo             *contracts.RegisteredRepoRecord
		allowEmptyRepoID bool
	)
	if strings.TrimSpace(parentMount.RepoID) != "" {
		repo, err = m.store.GetRegisteredRepo(ctx, parentMount.RepoID)
		if err != nil {
			return nil, nil, err
		}
	} else {
		allowEmptyRepoID = true
		repo = &contracts.RegisteredRepoRecord{
			DisplayName:    parentMount.MountAlias,
			OriginRootPath: originPath,
		}
	}

	mount, err := m.attachMountWithOptionsLocked(
		ctx,
		proj,
		repo,
		"",
		validatedWT,
		branch,
		allowEmptyRepoID,
		attachMountOptions{
			ParentMountID:  parentMount.MountID,
			RevisionAction: contracts.MountRevisionActionAutoAttachWorktree,
		},
	)
	if err != nil {
		return nil, nil, err
	}

	mounts, err := m.store.ListProjectMounts(ctx, proj.ProjectID, false)
	if err != nil {
		m.rollbackAttachedMountLocked(ctx, proj, mount)
		return nil, nil, err
	}
	if err := m.syncProjectLayoutAndSnapshotLocked(ctx, proj, mounts); err != nil {
		m.rollbackAttachedMountLocked(ctx, proj, mount)
		return nil, nil, err
	}

	return &contracts.ProjectDetails{
		Project: proj,
		Mounts:  mounts,
	}, mount, nil
}

// ==============================
// 私有实体临时克隆五重安全删除守卫、转正换链与幂等自愈辅助
// ==============================

// validateTempCloneRemovalGuards 执行实体临时克隆五重删除守卫的前 3 步静态与文件系统安全核验：
//  1. mountRec 必须为 temp_clone 且 RepoID 为空、别名合法非保留；
//  2. proj.ProjectHash 与 computeProjectHash(ProjectID) 一致，投影目录非软链/重解析点，挂载路径严格落于 projectsRoot 子树并等于 ActiveTargetPath；
//  3. os.Lstat 与平台 Reparse Point 校验确认目标为真实目录而非软链；若目标目录已不存在则返回 (mountPath, false, nil)。
func validateTempCloneRemovalGuards(projectsRoot string, proj *contracts.ProjectRecord, mountRec *contracts.ProjectMountRecord) (mountPath string, exists bool, err error) {
	// 守卫 1：校验挂载形态为纯 temp_clone 且不含项目库 RepoID。
	if mountRec == nil || !mountRec.IsTempClone() || strings.TrimSpace(mountRec.RepoID) != "" {
		return "", false, fmt.Errorf("%w: refusal to remove non-temp_clone mount via removeTempCloneDirSafe", contracts.ErrPreconditionFailed)
	}
	alias := mountRec.MountAlias
	if alias == "" || !filepath.IsLocal(alias) || filepath.Base(alias) != alias || alias == "." || isReservedProjectionEntry(alias) {
		return "", false, fmt.Errorf("%w: invalid temp_clone mount alias %q", contracts.ErrPreconditionFailed, alias)
	}

	// 守卫 2：校验项目短哈希、投影目录边界及 ActiveTargetPath 严格一致。
	if proj == nil || strings.TrimSpace(proj.ProjectID) == "" || proj.ProjectHash != computeProjectHash(proj.ProjectID) {
		return "", false, fmt.Errorf("%w: invalid project metadata for temp_clone removal", contracts.ErrPreconditionFailed)
	}
	rootTrimmed := strings.TrimSpace(projectsRoot)
	if rootTrimmed == "" || !filepath.IsAbs(StripWindowsExtendedPrefix(rootTrimmed)) {
		return "", false, fmt.Errorf("%w: invalid projectsRoot for temp_clone removal", contracts.ErrPreconditionFailed)
	}
	expectedProjDir := filepath.Join(rootTrimmed, proj.ProjectHash)
	if NormalizePathKey(proj.ProjectionDir) != NormalizePathKey(expectedProjDir) {
		return "", false, fmt.Errorf("%w: projection dir mismatch for temp_clone removal", contracts.ErrPreconditionFailed)
	}

	// 确认投影父目录本身也是真实目录而非软链/重解析点。
	if projReparse, rpErr := isReparsePoint(proj.ProjectionDir); rpErr != nil || projReparse {
		return "", false, fmt.Errorf("%w: projection dir %q is a symlink or reparse point", contracts.ErrPreconditionFailed, proj.ProjectionDir)
	}

	mountPath = filepath.Join(proj.ProjectionDir, alias)
	rootKey := NormalizePathKey(rootTrimmed)
	mountKey := NormalizePathKey(mountPath)
	if !isPathEqualOrInside(mountKey, rootKey) || mountKey == rootKey {
		return "", false, fmt.Errorf("%w: temp_clone path %q escapes projectsRoot", contracts.ErrPreconditionFailed, mountPath)
	}
	if strings.TrimSpace(mountRec.ActiveTargetPath) == "" || NormalizePathKey(mountRec.ActiveTargetPath) != mountKey {
		return "", false, fmt.Errorf("%w: temp_clone active_target_path mismatch", contracts.ErrPreconditionFailed)
	}

	// 守卫 3：os.Lstat 与平台 Reparse Point 校验确认目标为真实目录而非软链。
	reparse, rpErr := isReparsePoint(mountPath)
	if rpErr != nil {
		return "", false, fmt.Errorf("inspect reparse point %q before temp_clone removal: %w", mountPath, rpErr)
	}
	if reparse {
		return "", false, fmt.Errorf("%w: refusal to remove symlink/reparse point %q as temp_clone", contracts.ErrPreconditionFailed, mountPath)
	}
	info, statErr := os.Lstat(mountPath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return mountPath, false, nil
		}
		return "", false, fmt.Errorf("lstat temp_clone dir %q: %w", mountPath, statErr)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", false, fmt.Errorf("%w: refusal to remove symlink %q as temp_clone", contracts.ErrPreconditionFailed, mountPath)
	}
	if !info.IsDir() {
		return "", false, fmt.Errorf("%w: refusal to remove non-directory %q as temp_clone", contracts.ErrPreconditionFailed, mountPath)
	}
	return mountPath, true, nil
}

// removeTempCloneDirSafe 在严格通过全部五重守卫校验后才删除实体临时克隆目录：
//  1. mountRec 必须为 temp_clone 且 RepoID 为空、别名合法非保留；
//  2. proj.ProjectHash 与 computeProjectHash(ProjectID) 一致，且挂载路径严格落于 projectsRoot 子树并等于 ActiveTargetPath；
//  3. os.Lstat 确认目标为真实目录且非符号链接（Windows 另确认非 Reparse Point）；
//  4. 使用平台安全无追随递归删除（绝不追随内部软链，Windows 清只读位并指数退避）；
//  5. 与普通软链原语 removeMountLinkSafe 彻底物理隔离。
func removeTempCloneDirSafe(projectsRoot string, proj *contracts.ProjectRecord, mountRec *contracts.ProjectMountRecord) error {
	mountPath, exists, err := validateTempCloneRemovalGuards(projectsRoot, proj, mountRec)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	// 守卫 4：调用跨平台无追随安全递归删除。
	return removeTempCloneDirPlatform(mountPath)
}

func (m *Manager) validateNewManagedRepoTarget(rawPath string) (string, string, bool, error) {
	makeInvalid := func(msg string, cause error) error {
		return contracts.WrapCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectPromoteTargetInvalid,
			cause,
			msg,
			nil,
		).WithViolations(contracts.NewFieldViolation("target_root_path", contracts.ReasonProjectPromoteTargetInvalid, nil))
	}

	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return "", "", false, makeInvalid("target_root_path is required", nil)
	}
	if strings.ContainsRune(trimmed, 0) {
		return "", "", false, makeInvalid("target_root_path contains NUL byte", nil)
	}
	stripped := StripWindowsExtendedPrefix(trimmed)
	if !filepath.IsAbs(stripped) {
		return "", "", false, makeInvalid("target_root_path must be an absolute path", nil)
	}

	displayPath := filepath.Clean(stripped)
	parent := filepath.Dir(displayPath)
	if parent == displayPath {
		return "", "", false, makeInvalid("target_root_path cannot be a filesystem root", nil)
	}

	parentReparse, rpErr := isReparsePoint(parent)
	if rpErr != nil {
		return "", "", false, makeInvalid("cannot inspect parent directory", rpErr)
	}
	if parentReparse {
		return "", "", false, makeInvalid("parent directory of target_root_path cannot be a symlink or reparse point", nil)
	}
	pInfo, pErr := os.Lstat(parent)
	if pErr != nil {
		return "", "", false, makeInvalid("parent directory of target_root_path does not exist", pErr)
	}
	if pInfo.Mode()&os.ModeSymlink != 0 || !pInfo.IsDir() {
		return "", "", false, makeInvalid("parent directory of target_root_path must be a real directory", nil)
	}

	existedEmptyDir := false
	targetReparse, tRPErr := isReparsePoint(displayPath)
	if tRPErr != nil {
		return "", "", false, makeInvalid("cannot inspect target_root_path", tRPErr)
	}
	if targetReparse {
		return "", "", false, makeInvalid("target_root_path cannot be a symlink or reparse point", nil)
	}
	tInfo, tErr := os.Lstat(displayPath)
	if tErr == nil {
		if tInfo.Mode()&os.ModeSymlink != 0 || !tInfo.IsDir() {
			return "", "", false, makeInvalid("target_root_path already exists and is not an empty directory", nil)
		}
		entries, readErr := os.ReadDir(displayPath)
		if readErr != nil || len(entries) > 0 {
			return "", "", false, makeInvalid("target_root_path already exists and is not empty", readErr)
		}
		existedEmptyDir = true
	} else if !errors.Is(tErr, os.ErrNotExist) {
		return "", "", false, makeInvalid("cannot stat target_root_path", tErr)
	}

	normKey := NormalizePathKey(displayPath)
	if err := m.rejectSelfLoopPath(displayPath, normKey); err != nil {
		return "", "", false, makeInvalid("target_root_path conflicts with protected verdor runtime directory", err)
	}
	return displayPath, normKey, existedEmptyDir, nil
}

func (m *Manager) validateActiveTempCloneLocked(
	ctx context.Context,
	projectID string,
	mountID string,
) (*contracts.ProjectRecord, *contracts.ProjectMountRecord, string, error) {
	if err := m.checkProjectNotDeleting(projectID); err != nil {
		return nil, nil, "", err
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		return nil, nil, "", err
	}
	if proj.ArchivedUnixMs != 0 {
		return nil, nil, "", fmt.Errorf("%w: restore the archived project before promoting mounts", contracts.ErrPreconditionFailed)
	}
	mount, err := m.store.GetProjectMount(ctx, mountID)
	if err != nil {
		return nil, nil, "", err
	}
	if mount.ProjectID != proj.ProjectID {
		return nil, nil, "", fmt.Errorf("%w: mount %q does not belong to project %q", contracts.ErrNotFound, mountID, projectID)
	}
	if mount.Status == contracts.MountStatusDetached {
		return nil, nil, "", fmt.Errorf("%w: mount %q is already detached", contracts.ErrPreconditionFailed, mountID)
	}
	if !mount.IsTempClone() || strings.TrimSpace(mount.RepoID) != "" {
		return nil, nil, "", fmt.Errorf("%w: mount %q is not an active temp_clone", contracts.ErrPreconditionFailed, mountID)
	}
	srcPath := filepath.Join(proj.ProjectionDir, mount.MountAlias)
	if NormalizePathKey(srcPath) != NormalizePathKey(mount.ActiveTargetPath) {
		return nil, nil, "", fmt.Errorf("%w: temp_clone mount %q target path mismatch", contracts.ErrPreconditionFailed, mountID)
	}
	reparse, rpErr := isReparsePoint(srcPath)
	if rpErr != nil || reparse {
		return nil, nil, "", fmt.Errorf("%w: temp_clone source %q is not a real directory", contracts.ErrPreconditionFailed, srcPath)
	}
	info, statErr := os.Lstat(srcPath)
	if statErr != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return nil, nil, "", fmt.Errorf("%w: temp_clone source %q is missing or not a directory", contracts.ErrPreconditionFailed, srcPath)
	}
	return proj, mount, srcPath, nil
}

func (m *Manager) finishPromoteLocked(
	ctx context.Context,
	promoStore contracts.TempCloneProjectStore,
	proj *contracts.ProjectRecord,
	mount *contracts.ProjectMountRecord,
	linkPath string,
	destPath string,
	destNormKey string,
	displayName string,
	description string,
	tagIDs []string,
	tagNames []string,
	oldNorm string,
	bakPath string,
	existedEmptyDir bool,
) (*contracts.PromoteTempCloneResult, error) {
	rollbackSwap := func(linkCreated bool) {
		if linkCreated {
			_ = removeMountLinkSafe(linkPath)
		}
		if bakPath != "" {
			_ = os.Rename(bakPath, linkPath)
			_ = removeTempCloneDirPlatform(destPath)
		} else {
			_ = os.Rename(destPath, linkPath)
		}
		restoreEmptyDestIfNeeded(destPath, existedEmptyDir)
	}

	if err := createMountLink(linkPath, destPath); err != nil {
		rollbackSwap(false)
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			err,
			fmt.Sprintf("create replacement mount link for %q failed", mount.MountAlias),
			nil,
		)
	}

	nowMs := m.now().UnixMilli()
	gitCommonDir := detectGitCommonDir(ctx, destPath)
	gitMeta := m.detectRepoGitMeta(destPath)
	repoRec := &contracts.RegisteredRepoRecord{
		Revision:          1,
		RepoID:            m.newID(),
		DisplayName:       displayName,
		OriginRootPath:    destPath,
		NormalizedPathKey: destNormKey,
		Description:       description,
		Tags:              tagNames,
		CreatedUnixMs:     nowMs,
		UpdatedUnixMs:     nowMs,
		GitMeta:           gitMeta,
	}
	promoteRev := &contracts.ProjectMountRevisionRecord{
		RevisionID:          m.newID(),
		ProjectID:           proj.ProjectID,
		MountID:             mount.MountID,
		MountAlias:          mount.MountAlias,
		TargetPath:          destPath,
		WorktreeBranch:      "",
		Action:              contracts.MountRevisionActionPromoteTempClone,
		EffectiveFromUnixMs: nowMs,
		EffectiveToUnixMs:   0,
	}

	if err := promoStore.PromoteTempCloneMountTx(
		ctx,
		repoRec,
		tagIDs,
		mount.MountID,
		destPath,
		destPath,
		gitCommonDir,
		nowMs,
		nowMs,
		promoteRev,
	); err != nil {
		rollbackSwap(true)
		if errors.Is(err, contracts.ErrAlreadyExists) {
			meta := map[string]string{"repo_name": displayName}
			return nil, contracts.WrapCodedError(
				contracts.ErrAlreadyExists,
				contracts.ReasonProjectRepoAlreadyExists,
				err,
				fmt.Sprintf("project %q is already registered", displayName),
				meta,
			)
		}
		return nil, contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			err,
			fmt.Sprintf("commit promoted temp_clone %q failed", mount.MountAlias),
			nil,
		)
	}

	// PromoteTempCloneMountTx 返回 nil 即为不可回退提交点：后续读回与快照写入使用有界非取消上下文，
	// 任一收尾步骤失败仅记告警而不向调用方误报失败，确保外层必删 bakPath、必广播、必迁 editDiff。
	postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelPost()

	fallbackMount := *mount
	fallbackMount.RepoID = repoRec.RepoID
	fallbackMount.MountKind = contracts.MountKindRepoLink
	fallbackMount.OriginRootPath = destPath
	fallbackMount.ActiveTargetPath = destPath
	fallbackMount.ActiveWorktreeBranch = ""
	fallbackMount.GitCommonDir = gitCommonDir
	fallbackMount.IsWorktree = false
	fallbackMount.Status = contracts.MountStatusActive
	fallbackMount.RemoteURL = ""
	fallbackMount.CloneRef = ""
	fallbackMount.CloneDepth = 0

	updatedMount, getErr := m.store.GetProjectMount(postCtx, mount.MountID)
	if getErr != nil {
		slog.Warn("get promoted mount after tx commit failed; using in-memory copy",
			"project_id", proj.ProjectID, "mount_id", mount.MountID, "error", getErr)
		updatedMount = &fallbackMount
	}

	mounts, listErr := m.store.ListProjectMounts(postCtx, proj.ProjectID, false)
	if listErr != nil {
		slog.Warn("list project mounts after promote tx commit failed",
			"project_id", proj.ProjectID, "mount_id", mount.MountID, "error", listErr)
		mounts = []*contracts.ProjectMountRecord{updatedMount}
	} else if syncErr := m.syncProjectLayoutAndSnapshotLocked(postCtx, proj, mounts); syncErr != nil {
		slog.Warn("sync project layout/snapshot after promote tx commit failed",
			"project_id", proj.ProjectID, "mount_id", mount.MountID, "error", syncErr)
	}

	return &contracts.PromoteTempCloneResult{
		Repo: repoRec,
		Project: &contracts.ProjectDetails{
			Project: proj,
			Mounts:  mounts,
		},
		Mount:                   updatedMount,
		OldNormalizedTargetPath: oldNorm,
	}, nil
}

func (m *Manager) afterPromoteSuccess(repo *contracts.RegisteredRepoRecord) {
	if repo == nil {
		return
	}
	if repo.GitMeta != nil && repo.GitMeta.HostKind == "github" && repo.GitMeta.RemoteOwner != "" {
		m.triggerAsyncGitHubIconFetch(repo.RepoID, repo.GitMeta.RemoteOwner)
	}
	m.notifyRepoLibraryChanged(repo.RepoID, "registered")
}

func preparePromoteDestLocked(destPath string, existedEmptyDir bool) error {
	if !existedEmptyDir {
		if _, err := os.Lstat(destPath); err == nil {
			return contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonProjectPromoteTargetInvalid,
				fmt.Sprintf("target_root_path %q appeared concurrently", destPath),
				nil,
			)
		}
		return nil
	}
	entries, err := os.ReadDir(destPath)
	if err != nil || len(entries) > 0 {
		return contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonProjectPromoteTargetInvalid,
			fmt.Sprintf("target_root_path %q is no longer empty", destPath),
			nil,
		)
	}
	if err := os.Remove(destPath); err != nil {
		return contracts.WrapCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonProjectPromoteFailed,
			err,
			fmt.Sprintf("prepare empty destination %q failed", destPath),
			nil,
		)
	}
	return nil
}

func restoreEmptyDestIfNeeded(destPath string, existedEmptyDir bool) {
	if !existedEmptyDir {
		return
	}
	if _, err := os.Lstat(destPath); errors.Is(err, os.ErrNotExist) {
		_ = os.Mkdir(destPath, 0o700)
	}
}

// prepareTempCloneRemovalWithFingerprintLockFree 在 topoMu 锁外执行句柄释放与二次复检后，
// 采得不追随软链的目录指纹；仅在 confirmDiscard=true 且目录已缺失/不可读时允许空指纹放行。
func (m *Manager) prepareTempCloneRemovalWithFingerprintLockFree(
	ctx context.Context,
	projectID string,
	mount *contracts.ProjectMountRecord,
	confirmDiscard bool,
) (*contracts.TempCloneInspectResult, string, error) {
	inspected, err := m.prepareTempCloneRemovalLockFree(ctx, projectID, mount, confirmDiscard)
	if err != nil {
		return inspected, "", err
	}
	fp, _, fpErr := fingerprintDirNoFollow(mount.ActiveTargetPath)
	if fpErr != nil {
		if !confirmDiscard {
			return inspected, "", newTempCloneDirtyErr(mount.MountAlias, fpErr)
		}
		return inspected, "", nil
	}
	return inspected, fp, nil
}

// finalizeTempCloneDetach 执行 temp_clone 卸载/归档收尾统一流水线：
// 持 topoMu 复核挂载与目录指纹 -> 同目录 O(1) 原子改名隔离 .clone-tmp-trash-* ->
// 5s WithoutCancel 执行 DB DetachProjectMount（失败无损改回原位）-> 刷快照降级告警 -> 解锁后物理递归删盘。
func (m *Manager) finalizeTempCloneDetach(
	ctx context.Context,
	projectID string,
	mountID string,
	expectedFingerprint string,
	confirmDiscard bool,
	requireUnarchived bool,
) (*contracts.ProjectDetails, *contracts.TempCloneInspectResult, error) {
	m.topoMu.Lock()
	topoLocked := true
	defer func() {
		if topoLocked {
			m.topoMu.Unlock()
		}
	}()

	if err := m.checkProjectNotDeleting(projectID); err != nil {
		return nil, nil, err
	}
	proj, err := m.store.GetProject(ctx, projectID)
	if err != nil {
		return nil, nil, err
	}
	if requireUnarchived && proj.ArchivedUnixMs != 0 {
		return nil, nil, fmt.Errorf("%w: restore the archived project before detaching mounts", contracts.ErrPreconditionFailed)
	}
	mount, err := m.store.GetProjectMount(ctx, mountID)
	if err != nil {
		return nil, nil, err
	}
	if mount.ProjectID != proj.ProjectID {
		return nil, nil, fmt.Errorf("%w: mount %q does not belong to project %q", contracts.ErrNotFound, mountID, projectID)
	}
	if mount.Status == contracts.MountStatusDetached {
		return nil, nil, fmt.Errorf("%w: mount %q is already detached", contracts.ErrPreconditionFailed, mountID)
	}
	if !mount.IsTempClone() {
		return nil, nil, fmt.Errorf("%w: mount %q is not a temp_clone mount", contracts.ErrPreconditionFailed, mountID)
	}

	mountPath, exists, guardErr := validateTempCloneRemovalGuards(m.paths.ProjectsDir, proj, mount)
	if guardErr != nil {
		return nil, nil, guardErr
	}

	if expectedFingerprint != "" && !confirmDiscard {
		if !exists {
			return nil, nil, newTempCloneDirtyErr(mount.MountAlias, os.ErrNotExist)
		}
		curFP, _, fpErr := fingerprintDirNoFollow(mountPath)
		if fpErr != nil || curFP != expectedFingerprint {
			return nil, nil, newTempCloneDirtyErr(mount.MountAlias, fpErr)
		}
	}

	var (
		trashPath       string
		unregisterTrash func()
	)
	if exists {
		trashPath = filepath.Join(proj.ProjectionDir, tempCloneStagingPrefix+"trash-"+m.newID())
		unregisterTrash = m.registerInFlightTempDir(trashPath)
		if renErr := os.Rename(mountPath, trashPath); renErr != nil {
			unregisterTrash()
			return nil, nil, contracts.WrapCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonProjectTempCloneBusy,
				renErr,
				fmt.Sprintf("isolate temp_clone directory %q before detach failed", mount.MountAlias),
				map[string]string{"mount_alias": mount.MountAlias},
			)
		}
	}

	dbCtx, cancelDB := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelDB()

	nowMs := m.now().UnixMilli()
	detachRev := &contracts.ProjectMountRevisionRecord{
		RevisionID:          m.newID(),
		ProjectID:           proj.ProjectID,
		MountID:             mount.MountID,
		MountAlias:          mount.MountAlias,
		TargetPath:          mount.ActiveTargetPath,
		WorktreeBranch:      mount.ActiveWorktreeBranch,
		Action:              contracts.MountRevisionActionDetach,
		EffectiveFromUnixMs: nowMs,
		EffectiveToUnixMs:   nowMs,
	}
	if err := m.store.DetachProjectMount(dbCtx, mount.MountID, nowMs, detachRev); err != nil {
		if trashPath != "" {
			_ = os.Rename(trashPath, mountPath)
			unregisterTrash()
		}
		return nil, nil, err
	}

	mounts, listErr := m.store.ListProjectMounts(dbCtx, proj.ProjectID, false)
	if listErr != nil {
		slog.Warn("list project mounts after temp_clone detach failed",
			"project_id", proj.ProjectID, "mount_id", mount.MountID, "error", listErr)
	} else if syncErr := m.syncProjectLayoutAndSnapshotLocked(dbCtx, proj, mounts); syncErr != nil {
		slog.Warn("sync project layout/snapshot after temp_clone detach failed",
			"project_id", proj.ProjectID, "mount_id", mount.MountID, "error", syncErr)
	}

	m.topoMu.Unlock()
	topoLocked = false

	if trashPath != "" {
		if rmErr := removeTempCloneDirPlatform(trashPath); rmErr != nil {
			slog.Warn("remove trashed temp_clone directory outside lock failed",
				"project_id", proj.ProjectID, "mount_id", mount.MountID, "trash_path", trashPath, "error", rmErr)
		}
		unregisterTrash()
	}

	meta := &contracts.TempCloneInspectResult{
		MountID:      mount.MountID,
		RemoteURL:    mount.RemoteURL,
		ActiveBranch: mount.ActiveWorktreeBranch,
	}
	return &contracts.ProjectDetails{
		Project: proj,
		Mounts:  mounts,
	}, meta, nil
}

// prepareTempCloneRemovalLockFree 在 topoMu 锁外执行「一次预检 -> 句柄释放屏障 -> 二次复检（防 TOCTOU）」标准流程。
func (m *Manager) prepareTempCloneRemovalLockFree(
	ctx context.Context,
	projectID string,
	mount *contracts.ProjectMountRecord,
	confirmDiscard bool,
) (*contracts.TempCloneInspectResult, error) {
	wsOps, hasWSOps := m.ws.(contracts.TempCloneWorkspaceOps)

	inspectOnce := func() (*contracts.TempCloneInspectResult, error) {
		if !hasWSOps {
			return &contracts.TempCloneInspectResult{
				MountID:           mount.MountID,
				RemoteURL:         mount.RemoteURL,
				InspectFailed:     true,
				HasUnsavedChanges: true,
			}, nil
		}
		res, err := wsOps.InspectTempClone(ctx, mount.ActiveTargetPath)
		if err != nil {
			return &contracts.TempCloneInspectResult{
				MountID:           mount.MountID,
				RemoteURL:         mount.RemoteURL,
				InspectFailed:     true,
				HasUnsavedChanges: true,
			}, err
		}
		return normalizeTempCloneInspectResult(mount, res), nil
	}

	first, firstErr := inspectOnce()
	if !confirmDiscard && isTempCloneDirty(first, firstErr) {
		return first, newTempCloneDirtyErr(mount.MountAlias, firstErr)
	}

	if err := m.invokeHandleReleaseHook(ctx, projectID, mount.MountID, mount.ActiveTargetPath); err != nil {
		return first, err
	}

	second, secondErr := inspectOnce()
	if !confirmDiscard && isTempCloneDirty(second, secondErr) {
		return second, newTempCloneDirtyErr(mount.MountAlias, secondErr)
	}
	return second, nil
}

// hasRecoverablePromoteBackup 快速探测投影目录内是否存在不在进行中登记表的 .promote-bak-* 崩溃残留。
func (m *Manager) hasRecoverablePromoteBackup(projectionDir string) bool {
	if strings.TrimSpace(projectionDir) == "" {
		return false
	}
	entries, err := os.ReadDir(projectionDir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, promoteBackupPrefix) {
			continue
		}
		if !m.isInFlightTempDir(filepath.Join(projectionDir, name)) {
			return true
		}
	}
	return false
}

// recoverPromoteBackupsLocked 实现 design/0105 §2.1 Step 5 的幂等崩溃自愈：
// 若 DB 对应挂载仍为 temp_clone 且原别名缺失（或留有未提交软链），自动将 .promote-bak-<alias> 还原至原位；
// 若 DB 已升格为 repo_link 且原别名软链健康，则安全清理残留的 .promote-bak-<alias>。
func (m *Manager) recoverPromoteBackupsLocked(_ context.Context, proj *contracts.ProjectRecord, mounts []*contracts.ProjectMountRecord) {
	if proj == nil || strings.TrimSpace(proj.ProjectionDir) == "" || proj.ProjectHash != computeProjectHash(proj.ProjectID) {
		return
	}
	if !isPathEqualOrInside(NormalizePathKey(proj.ProjectionDir), NormalizePathKey(m.paths.ProjectsDir)) {
		return
	}
	entries, err := os.ReadDir(proj.ProjectionDir)
	if err != nil {
		return
	}

	byAlias := make(map[string]*contracts.ProjectMountRecord, len(mounts))
	byLower := make(map[string]*contracts.ProjectMountRecord, len(mounts))
	for _, mt := range mounts {
		if mt == nil || mt.Status == contracts.MountStatusDetached {
			continue
		}
		byAlias[mt.MountAlias] = mt
		byLower[strings.ToLower(mt.MountAlias)] = mt
	}

	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, promoteBackupPrefix) {
			continue
		}
		bakPath := filepath.Join(proj.ProjectionDir, name)
		if m.isInFlightTempDir(bakPath) {
			continue
		}
		if reparse, rpErr := isReparsePoint(bakPath); rpErr != nil || reparse {
			continue
		}
		alias := strings.TrimPrefix(name, promoteBackupPrefix)
		if alias == "" || !filepath.IsLocal(alias) || filepath.Base(alias) != alias || isReservedProjectionEntry(alias) {
			continue
		}
		mt := byAlias[alias]
		if mt == nil && runtime.GOOS == "windows" {
			mt = byLower[strings.ToLower(alias)]
		}
		if mt == nil {
			continue
		}

		origPath := filepath.Join(proj.ProjectionDir, mt.MountAlias)
		if mt.IsTempClone() {
			if _, lErr := os.Lstat(origPath); errors.Is(lErr, os.ErrNotExist) {
				_ = os.Rename(bakPath, origPath)
			} else if isLink, _ := isMountLink(origPath); isLink {
				if removeMountLinkSafe(origPath) == nil {
					_ = os.Rename(bakPath, origPath)
				}
			}
			continue
		}

		if isLink, _ := isMountLink(origPath); isLink {
			if targetInfo, sErr := os.Stat(origPath); sErr == nil && targetInfo.IsDir() {
				_ = removeTempCloneDirPlatform(bakPath)
			}
		}
	}
}

type dirCopyStats struct {
	files    int64
	bytes    int64
	symlinks int64
}

// copyDirNoFollowSymlinks 以不追随内部符号链接的方式复制实体目录树并返回源文件数、总字节数与软链计数。
func copyDirNoFollowSymlinks(srcDir, dstDir string) (dirCopyStats, error) {
	var stats dirCopyStats
	info, err := os.Lstat(srcDir)
	if err != nil {
		return stats, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return stats, fmt.Errorf("%w: copy source %q must be a real directory", contracts.ErrPreconditionFailed, srcDir)
	}
	if err := os.MkdirAll(dstDir, 0o700); err != nil {
		return stats, err
	}
	if err := copyDirRecursive(srcDir, dstDir, &stats); err != nil {
		return stats, err
	}
	return stats, nil
}

func copyDirRecursive(srcCur, dstCur string, stats *dirCopyStats) error {
	entries, err := os.ReadDir(srcCur)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		srcChild := filepath.Join(srcCur, entry.Name())
		dstChild := filepath.Join(dstCur, entry.Name())

		linfo, err := os.Lstat(srcChild)
		if err != nil {
			return err
		}
		if linfo.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(srcChild)
			if err != nil {
				return err
			}
			if err := os.Symlink(target, dstChild); err != nil {
				return err
			}
			stats.symlinks++
			continue
		}
		if linfo.IsDir() {
			perm := linfo.Mode().Perm() | 0o700
			if err := os.Mkdir(dstChild, perm); err != nil {
				return err
			}
			if err := copyDirRecursive(srcChild, dstChild, stats); err != nil {
				return err
			}
			continue
		}
		if !linfo.Mode().IsRegular() {
			return fmt.Errorf("%w: unsupported non-regular file %q in temp_clone", contracts.ErrPreconditionFailed, srcChild)
		}
		n, err := copyRegularFile(srcChild, dstChild, linfo.Mode().Perm())
		if err != nil {
			return err
		}
		stats.files++
		stats.bytes += n
	}
	return nil
}

func copyRegularFile(srcPath, dstPath string, perm os.FileMode) (int64, error) {
	in, err := os.Open(srcPath)
	if err != nil {
		return 0, err
	}
	defer func() { _ = in.Close() }()

	writePerm := perm | 0o600
	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, writePerm)
	if err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		return n, copyErr
	}
	if closeErr != nil {
		return n, closeErr
	}
	return n, nil
}

func measureDirNoFollow(root string) (dirCopyStats, error) {
	var stats dirCopyStats
	var walk func(cur string) error
	walk = func(cur string) error {
		entries, err := os.ReadDir(cur)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			child := filepath.Join(cur, entry.Name())
			linfo, err := os.Lstat(child)
			if err != nil {
				return err
			}
			if linfo.Mode()&os.ModeSymlink != 0 {
				stats.symlinks++
				continue
			}
			if linfo.IsDir() {
				if err := walk(child); err != nil {
					return err
				}
				continue
			}
			if linfo.Mode().IsRegular() {
				stats.files++
				stats.bytes += linfo.Size()
			}
		}
		return nil
	}
	if err := walk(root); err != nil {
		return stats, err
	}
	return stats, nil
}

type dirFingerprintEntry struct {
	relPath       string
	mode          os.FileMode
	size          int64
	modTimeNano   int64
	symlinkTarget string
}

// fingerprintDirNoFollow 以只读且绝不追随符号链接的方式遍历 root，
// 按相对路径字典序将全部条目的 relPath、mode、size、ModTime().UnixNano() 与 symlinkTarget 喂入 sha256，
// 返回十六进制目录指纹与统计信息，用于跨盘转正与删除/归档期间检测源目录并发改动（含同长度覆写）。
func fingerprintDirNoFollow(root string) (string, dirCopyStats, error) {
	var stats dirCopyStats
	if reparse, rpErr := isReparsePoint(root); rpErr != nil {
		return "", stats, rpErr
	} else if reparse {
		return "", stats, fmt.Errorf("%w: fingerprint root %q is a symlink or reparse point", contracts.ErrPreconditionFailed, root)
	}
	rootInfo, err := os.Lstat(root)
	if err != nil {
		return "", stats, err
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return "", stats, fmt.Errorf("%w: fingerprint root %q must be a real directory", contracts.ErrPreconditionFailed, root)
	}

	var entries []dirFingerprintEntry
	var walk func(cur, relPrefix string) error
	walk = func(cur, relPrefix string) error {
		dirEntries, readErr := os.ReadDir(cur)
		if readErr != nil {
			return readErr
		}
		for _, de := range dirEntries {
			name := de.Name()
			child := filepath.Join(cur, name)
			rel := name
			if relPrefix != "" {
				rel = relPrefix + "/" + name
			}

			reparse, rpErr := isReparsePoint(child)
			if rpErr != nil {
				return rpErr
			}
			linfo, lErr := os.Lstat(child)
			if lErr != nil {
				return lErr
			}
			if reparse || linfo.Mode()&os.ModeSymlink != 0 {
				target, rErr := os.Readlink(child)
				if rErr != nil {
					return rErr
				}
				entries = append(entries, dirFingerprintEntry{
					relPath:       rel,
					mode:          linfo.Mode(),
					size:          0,
					modTimeNano:   linfo.ModTime().UnixNano(),
					symlinkTarget: target,
				})
				stats.symlinks++
				continue
			}
			if linfo.IsDir() {
				entries = append(entries, dirFingerprintEntry{
					relPath:     rel,
					mode:        linfo.Mode(),
					size:        0,
					modTimeNano: linfo.ModTime().UnixNano(),
				})
				if err := walk(child, rel); err != nil {
					return err
				}
				continue
			}
			sz := linfo.Size()
			entries = append(entries, dirFingerprintEntry{
				relPath:     rel,
				mode:        linfo.Mode(),
				size:        sz,
				modTimeNano: linfo.ModTime().UnixNano(),
			})
			if linfo.Mode().IsRegular() {
				stats.files++
				stats.bytes += sz
			}
		}
		return nil
	}

	if err := walk(root, ""); err != nil {
		return "", stats, err
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].relPath < entries[j].relPath
	})

	h := sha256.New()
	for _, e := range entries {
		_, _ = fmt.Fprintf(h, "%s\x00%d\x00%d\x00%d\x00%s\n",
			e.relPath, uint32(e.mode), e.size, e.modTimeNano, e.symlinkTarget)
	}
	return hex.EncodeToString(h.Sum(nil)), stats, nil
}

func (m *Manager) lstatPath(p string) (os.FileInfo, error) {
	if m.lstatFn != nil {
		return m.lstatFn(p)
	}
	return os.Lstat(p)
}

func (m *Manager) beginDeletingProject(projectID string) (func(), error) {
	m.inFlightTempMu.Lock()
	if m.deletingProjects == nil {
		m.deletingProjects = make(map[string]struct{})
	}
	if _, exists := m.deletingProjects[projectID]; exists {
		m.inFlightTempMu.Unlock()
		return nil, fmt.Errorf("%w: project %q is already being deleted", contracts.ErrPreconditionFailed, projectID)
	}
	m.deletingProjects[projectID] = struct{}{}
	m.inFlightTempMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			m.inFlightTempMu.Lock()
			delete(m.deletingProjects, projectID)
			m.inFlightTempMu.Unlock()
		})
	}, nil
}

func (m *Manager) checkProjectNotDeleting(projectID string) error {
	if projectID == "" {
		return nil
	}
	m.inFlightTempMu.Lock()
	_, deleting := m.deletingProjects[projectID]
	m.inFlightTempMu.Unlock()
	if deleting {
		return fmt.Errorf("%w: project %q is being deleted", contracts.ErrPreconditionFailed, projectID)
	}
	return nil
}

func (m *Manager) registerInFlightTempDir(dir string) func() {
	key := NormalizePathKey(dir)
	m.inFlightTempMu.Lock()
	if m.inFlightTempDirs == nil {
		m.inFlightTempDirs = make(map[string]struct{})
	}
	m.inFlightTempDirs[key] = struct{}{}
	m.inFlightTempMu.Unlock()

	return func() {
		m.inFlightTempMu.Lock()
		delete(m.inFlightTempDirs, key)
		m.inFlightTempMu.Unlock()
	}
}

func (m *Manager) isInFlightTempDir(dir string) bool {
	key := NormalizePathKey(dir)
	m.inFlightTempMu.Lock()
	_, ok := m.inFlightTempDirs[key]
	m.inFlightTempMu.Unlock()
	return ok
}

func (m *Manager) invokeHandleReleaseHook(ctx context.Context, projectID, mountID, targetPath string) error {
	m.tempCloneHookMu.RLock()
	hook := m.handleReleaseHook
	m.tempCloneHookMu.RUnlock()
	if hook != nil {
		return hook(ctx, projectID, mountID, targetPath)
	}
	if wsOps, ok := m.ws.(contracts.TempCloneWorkspaceOps); ok {
		if err := wsOps.ForceUnwatchRoot(targetPath); err != nil && !errors.Is(err, contracts.ErrUnsupported) {
			return err
		}
	}
	return nil
}

func (m *Manager) suppressWorktreeDiscovery(gitCommonDir string) func(createdWorktreePath string) {
	dir := strings.TrimSpace(gitCommonDir)
	if dir == "" {
		return func(string) {}
	}
	m.tempCloneHookMu.RLock()
	suppressor := m.worktreeSuppressor
	m.tempCloneHookMu.RUnlock()
	if suppressor == nil {
		return func(string) {}
	}
	release := suppressor(dir)
	if release == nil {
		return func(string) {}
	}
	return release
}

func (m *Manager) notifyRepoLibraryChanged(repoID, action string) {
	m.notifierMu.RLock()
	publish := m.publishRepoLibraryChanged
	m.notifierMu.RUnlock()
	if publish != nil {
		publish(repoID, action)
	}
}

func normalizeTempCloneInspectResult(mount *contracts.ProjectMountRecord, res *contracts.TempCloneInspectResult) *contracts.TempCloneInspectResult {
	if res == nil {
		return &contracts.TempCloneInspectResult{
			MountID:           mount.MountID,
			RemoteURL:         mount.RemoteURL,
			InspectFailed:     true,
			HasUnsavedChanges: true,
		}
	}
	cloned := *res
	cloned.MountID = mount.MountID
	cloned.RemoteURL = mount.RemoteURL
	if cloned.DirtyFileCount > 0 || cloned.UnpushedCommitCount > 0 || cloned.StashCount > 0 || cloned.InspectFailed {
		cloned.HasUnsavedChanges = true
	}
	return &cloned
}

func isTempCloneDirty(res *contracts.TempCloneInspectResult, err error) bool {
	if err != nil || res == nil {
		return true
	}
	return res.HasUnsavedChanges || res.InspectFailed || res.DirtyFileCount > 0 || res.UnpushedCommitCount > 0 || res.StashCount > 0
}

func newTempCloneDirtyErr(mountAlias string, cause error) error {
	meta := map[string]string{"mount_alias": mountAlias}
	msg := fmt.Sprintf("temp_clone mount %q has unsaved changes or failed inspection; promote or explicitly confirm discard", mountAlias)
	if cause != nil {
		return contracts.WrapCodedError(contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneDirty, cause, msg, meta)
	}
	return contracts.NewCodedError(contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneDirty, msg, meta)
}

func wrapInvalidTempCloneURLErr(err error) error {
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce.Reason != "" {
		return err
	}
	return contracts.WrapCodedError(
		contracts.ErrInvalidArgument,
		contracts.ReasonProjectTempCloneInvalidURL,
		err,
		"invalid remote git URL for temp_clone",
		nil,
	)
}

func wrapTempCloneFailureErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce.Reason != "" {
		return err
	}
	return contracts.WrapCodedError(
		contracts.ErrPreconditionFailed,
		contracts.ReasonProjectTempCloneFailed,
		err,
		fmt.Sprintf("temp_clone failed: %v", err),
		nil,
	)
}

func extractErrorReasonString(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) {
		return string(contracts.ReasonCanceled)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return string(contracts.ReasonDeadlineExceeded)
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) && ce.Reason != "" {
		return string(ce.Reason)
	}
	return string(contracts.ReasonProjectTempCloneFailed)
}

func fallbackAliasFromRemoteURL(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	trimmed = strings.TrimRight(trimmed, "/")
	if idx := strings.LastIndexAny(trimmed, "/:"); idx >= 0 && idx+1 < len(trimmed) {
		trimmed = trimmed[idx+1:]
	}
	trimmed = strings.TrimSuffix(trimmed, ".git")
	if trimmed == "" {
		return "repo"
	}
	return trimmed
}

func resolvePostRenameGitCommonDir(ctx context.Context, tmpDir, finalDir, reportedCommonDir string) string {
	if detected := detectGitCommonDir(ctx, finalDir); detected != "" {
		return detected
	}
	reported := strings.TrimSpace(reportedCommonDir)
	if reported != "" {
		tmpKey := NormalizePathKey(tmpDir)
		repKey := NormalizePathKey(reported)
		if rel, ok := matchNormalizedPrefix(repKey, tmpKey); ok {
			if rel == "" {
				return finalDir
			}
			return filepath.Join(finalDir, filepath.FromSlash(rel))
		}
		return filepath.Clean(reported)
	}
	dotGit := filepath.Join(finalDir, ".git")
	if info, err := os.Stat(dotGit); err == nil && info.IsDir() {
		return dotGit
	}
	return ""
}

func sameExistingFile(a, b string) bool {
	if strings.TrimSpace(a) == "" || strings.TrimSpace(b) == "" {
		return false
	}
	ia, ea := os.Stat(a)
	if ea != nil {
		return false
	}
	ib, eb := os.Stat(b)
	if eb != nil {
		return false
	}
	return os.SameFile(ia, ib)
}
