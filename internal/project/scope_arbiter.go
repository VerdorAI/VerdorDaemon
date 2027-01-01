package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出常量、哨兵错误与选项类型
// ==============================

const (
	// DefaultMaxSubWorktreesPerRepo 是单个已登记仓库允许子会话新建隔离 Worktree 的默认软上限。
	DefaultMaxSubWorktreesPerRepo = 8

	// SubSessionWorktreeBranchPrefix 是子会话自动创建的受控隔离 Worktree 分支名前缀。
	SubSessionWorktreeBranchPrefix = "verdor/sub-"
)

// ErrResourceExhausted 表示目标仓库的子会话隔离 Worktree 数量已达配置的软上限。
// 返回的错误同时实现 GRPCStatus()，在 gRPC 边界自动映射为 [codes.ResourceExhausted]。
var ErrResourceExhausted = errors.New("resource exhausted")

// ScopeArbiterOption 用于配置 [ScopeArbiter] 的并发软上限与外部写锁检查回调。
type ScopeArbiterOption func(*ScopeArbiter)

// WithMaxSubWorktreesPerRepo 配置单个已登记仓库允许创建的 verdor/sub-* 隔离 Worktree 软上限。
// 仅当 n > 0 时生效，否则保留默认值 [DefaultMaxSubWorktreesPerRepo]。
func WithMaxSubWorktreesPerRepo(n int) ScopeArbiterOption {
	return func(a *ScopeArbiter) {
		if n > 0 {
			a.maxSubWorktreesPerRepo = n
		}
	}
}

// WithWriteLockChecker 注入活跃写入锁校验回调，供 [ScopeArbiter.CascadeDetachFromChildren]
// 在 force=false 时校验父项目与全部相关子项目是否存在活跃写锁，避免本包反向依赖 internal/daemon。
// 当目标项目/仓库存在活跃写入锁时，回调应返回非 nil 错误。
func WithWriteLockChecker(fn func(ctx context.Context, projectID, repoID string) error) ScopeArbiterOption {
	return func(a *ScopeArbiter) {
		a.writeLockChecker = fn
	}
}

// withBeforeSubAttachHook 为包内测试钩子，用于在 ExecuteSyncExpand 完成父挂载后、执行子挂载前
// 确定性注入故障以验证父挂载补偿回滚。
func withBeforeSubAttachHook(fn func(ctx context.Context, req contracts.SyncExpandRequest, parentMount *contracts.ProjectMountRecord) error) ScopeArbiterOption {
	return func(a *ScopeArbiter) {
		a.onBeforeSubAttach = fn
	}
}

// ==============================
// 导出 ScopeArbiter 实现与核心裁决方法
// ==============================

// ScopeArbiter 实现 [contracts.ScopeArbiter] 契约，负责 SubSession 虚拟项目作用域裁决、
// 父范围内子集与隔离 Worktree 默许放行、「先父后子」原子同步扩权（含失败补偿回滚）
// 以及父卸载时的「先子后父」级联摘除。
//
// 该类型可安全被多个 goroutine 并发调用。
type ScopeArbiter struct {
	mgr                    *Manager
	store                  contracts.Store
	maxSubWorktreesPerRepo int
	writeLockChecker       func(ctx context.Context, projectID, repoID string) error
	onBeforeSubAttach      func(ctx context.Context, req contracts.SyncExpandRequest, parentMount *contracts.ProjectMountRecord) error

	// 严格保持固定锁序：parentScopeLock(parentProjectID) -> repoWorktreeLock(repoKey) -> mgr.topoMu
	// BUG 0113：使用 1 容量 channel 信号量替代裸 sync.Mutex，支持等待方响应 ctx.Done() 立即退出。
	parentLocksMu sync.Mutex
	parentLocks   map[string]chan struct{}

	repoWTLocksMu sync.Mutex
	repoWTLocks   map[string]chan struct{}
}

// 编译期契约一致性断言。
var _ contracts.ScopeArbiter = (*ScopeArbiter)(nil)

// NewScopeArbiter 创建 [ScopeArbiter] 实例。
// mgr 提供虚拟项目底层挂载、热切 Worktree 与路径防线能力；store 提供项目库白名单与挂载元数据读取；
// 若 store 为 nil 且 mgr 非 nil，自动回退复用 mgr 持有的持久化仓储。
func NewScopeArbiter(mgr *Manager, store contracts.Store, opts ...ScopeArbiterOption) *ScopeArbiter {
	if store == nil && mgr != nil {
		store = mgr.store
	}
	a := &ScopeArbiter{
		mgr:                    mgr,
		store:                  store,
		maxSubWorktreesPerRepo: DefaultMaxSubWorktreesPerRepo,
		parentLocks:            make(map[string]chan struct{}),
		repoWTLocks:            make(map[string]chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a
}

func acquireCtxSem(ctx context.Context, sem chan struct{}) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	select {
	case sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() { <-sem })
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (a *ScopeArbiter) lockParentScope(ctx context.Context, parentProjectID string) (func(), error) {
	key := strings.TrimSpace(parentProjectID)
	if key == "" {
		key = "__legacy_parent__"
	}
	a.parentLocksMu.Lock()
	if a.parentLocks == nil {
		a.parentLocks = make(map[string]chan struct{})
	}
	sem, ok := a.parentLocks[key]
	if !ok {
		sem = make(chan struct{}, 1)
		a.parentLocks[key] = sem
	}
	a.parentLocksMu.Unlock()

	return acquireCtxSem(ctx, sem)
}

func (a *ScopeArbiter) lockRepoWorktree(ctx context.Context, repoKey string) (func(), error) {
	key := strings.TrimSpace(repoKey)
	if key == "" {
		key = "__default_repo__"
	}
	a.repoWTLocksMu.Lock()
	if a.repoWTLocks == nil {
		a.repoWTLocks = make(map[string]chan struct{})
	}
	sem, ok := a.repoWTLocks[key]
	if !ok {
		sem = make(chan struct{}, 1)
		a.repoWTLocks[key] = sem
	}
	a.repoWTLocksMu.Unlock()

	return acquireCtxSem(ctx, sem)
}

// EvaluateSubSessionMount 依据项目库白名单（registered_repos）与父会话当前活跃挂载集合（ActiveRepos），
// 对子会话发起的 attach、switch_worktree 或 detach 请求作出确定性作用域裁决。
//
// 裁决规则：
//   - detach：校验目标挂载归属子项目后直接返回 [contracts.ScopeDecisionAutoAllow]，绝不反向影响父会话；
//   - attach：强校验 repo_id 位于 registered_repos 且物理目录存在（否则返 Denied + os.ErrPermission）；
//     命中父 ActiveRepos 返回 AutoAllow（若附带隔离 Worktree 请求则校验分支名与单仓软上限）；
//     未命中父 ActiveRepos 返回 NeedsApproval 并携带 SyncProjectIDs=[parent, sub] 与 ExpandsParentScope=true；
//   - switch_worktree：强校验目标归属、registered_repos 白名单与父 ActiveRepos 覆盖关系，
//     自动收敛受控分支名 verdor/sub-<short_id> 并核验单仓子 Worktree 数量软上限（超限返 [ErrResourceExhausted]）。
func (a *ScopeArbiter) EvaluateSubSessionMount(ctx context.Context, req contracts.SubSessionMountEvalRequest) (*contracts.ScopeDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := a.ensureReady(); err != nil {
		return nil, err
	}

	action := strings.ToLower(strings.TrimSpace(req.Action))
	switch action {
	case contracts.MountRevisionActionDetach:
		return a.evaluateDetach(ctx, req)
	case contracts.MountRevisionActionAttach:
		return a.evaluateAttach(ctx, req)
	case contracts.MountRevisionActionSwitchWorktree:
		return a.evaluateSwitchWorktree(ctx, req)
	case contracts.MountRevisionActionAttachTempClone, contracts.MountRevisionActionPromoteTempClone:
		reason := "temp_clone mounts are private to top-level sessions and forbidden in subsessions"
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: reason,
		}, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonProjectTempCloneSubSessionForbidden,
			reason,
			nil,
		)
	default:
		reason := fmt.Sprintf("unsupported mount action %q", req.Action)
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: reason,
		}, fmt.Errorf("%w: %s", contracts.ErrInvalidArgument, reason)
	}
}

// ExecuteSyncExpand 在单次原子编排中按「先父后子」顺序同步将已登记仓库挂载到父虚拟项目与子虚拟项目。
//
// 关键保障：
//   - Check-at-Resolve：执行前复核 repo_id 仍在 registered_repos 且物理目录合法、父子虚拟项目均存在；
//   - 幂等复用：若审批等待期间父项目或子项目已挂载目标仓库，自动复用既有活跃挂载，不报 ErrAlreadyExists；
//   - 失败补偿回滚：若子项目挂载（或随后的隔离 Worktree 创建）失败，且本次操作为父项目新建了挂载，
//     立即调用 DetachProjectMount(..., force=true) 补偿摘除父项目新建软链与挂载记录，杜绝半残状态。
func (a *ScopeArbiter) ExecuteSyncExpand(ctx context.Context, req contracts.SyncExpandRequest) (*contracts.SyncExpandResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := a.ensureReady(); err != nil {
		return nil, err
	}

	parentProjectID := strings.TrimSpace(req.ParentProjectID)
	subProjectID := strings.TrimSpace(req.SubProjectID)
	repoID := strings.TrimSpace(req.RepoID)
	mountAlias := strings.TrimSpace(req.MountAlias)
	worktreePath := strings.TrimSpace(req.WorktreePath)
	worktreeBranch := strings.TrimSpace(req.WorktreeBranch)
	createBranch := strings.TrimSpace(req.CreateBranch)
	baseRef := strings.TrimSpace(req.BaseRef)

	if subProjectID == "" || repoID == "" {
		return nil, fmt.Errorf("%w: sub_project_id and repo_id are required", contracts.ErrInvalidArgument)
	}
	if parentProjectID != "" && parentProjectID == subProjectID {
		return nil, fmt.Errorf("%w: parent_project_id and sub_project_id must differ", contracts.ErrInvalidArgument)
	}
	if worktreePath != "" && createBranch != "" {
		return nil, fmt.Errorf("%w: worktree_path and create_branch are mutually exclusive", contracts.ErrInvalidArgument)
	}
	if createBranch != "" {
		if err := validateSubWorktreeBranch(createBranch); err != nil {
			return nil, err
		}
	}

	unlockParent, lockErr := a.lockParentScope(ctx, parentProjectID)
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlockParent()

	// Check-at-Resolve：校验目标 repo 仍在白名单内且物理目录可达。
	repo, originPath, originNormKey, err := a.verifyRegisteredRepoAvailable(ctx, repoID)
	if err != nil {
		return nil, err
	}

	// 校验子虚拟项目与（若提供）父虚拟项目均仍存活。
	if _, err := a.store.GetProject(ctx, subProjectID); err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, fmt.Errorf("%w: subsession project %q does not exist: %w", contracts.ErrPreconditionFailed, subProjectID, err)
		}
		return nil, err
	}
	if parentProjectID != "" {
		if _, err := a.store.GetProject(ctx, parentProjectID); err != nil {
			if errors.Is(err, contracts.ErrNotFound) {
				return nil, fmt.Errorf("%w: parent project %q does not exist: %w", contracts.ErrPreconditionFailed, parentProjectID, err)
			}
			return nil, err
		}
	}

	// 1. 先父：检查父项目是否已存在该仓库活跃挂载，未挂载则新建并记录待补偿 ID。
	var (
		parentDetails        *contracts.ProjectDetails
		parentMount          *contracts.ProjectMountRecord
		parentReused         bool
		createdParentMountID string
	)
	if parentProjectID != "" {
		parentMounts, err := a.store.ListProjectMounts(ctx, parentProjectID, false)
		if err != nil {
			return nil, err
		}
		if existing := findActiveRepoMount(parentMounts, repo.RepoID, originNormKey, originPath); existing != nil {
			parentMount = existing
			parentReused = true
			parentDetails, err = a.mgr.GetProject(ctx, parentProjectID)
			if err != nil {
				return nil, err
			}
		} else {
			pDetails, pMount, attachErr := a.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
				ProjectID:  parentProjectID,
				RepoID:     repo.RepoID,
				MountAlias: mountAlias,
			})
			if attachErr != nil {
				// 兜底核验父挂载未因后半段失败而残留落盘。
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				if remMounts, listErr := a.store.ListProjectMounts(cleanupCtx, parentProjectID, false); listErr == nil {
					if leaked := findActiveRepoMount(remMounts, repo.RepoID, originNormKey, originPath); leaked != nil {
						_, _ = a.mgr.DetachProjectMount(cleanupCtx, parentProjectID, leaked.MountID, true)
					}
				}
				cancel()
				return nil, attachErr
			}
			parentDetails = pDetails
			parentMount = pMount
			createdParentMountID = pMount.MountID
		}
	}

	var (
		subDetails        *contracts.ProjectDetails
		subMount          *contracts.ProjectMountRecord
		createdSubMountID string
		hadSubMountBefore bool
	)

	// rollbackAll 使用独立有时限上下文（不随原请求取消中断）按「先子后父」严格逆序补偿：
	// 仅在确认本次新建子挂载已完全撤销后，才补偿摘除本次新建父挂载，绝不留下「只剩子挂载」违背 Sub ⊆ Parent。
	rollbackAll := func(cause error) error {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()

		subToDetach := createdSubMountID
		if subToDetach == "" && !hadSubMountBefore {
			if curSubMounts, listErr := a.store.ListProjectMounts(cleanupCtx, subProjectID, false); listErr == nil {
				if leaked := findActiveRepoMount(curSubMounts, repo.RepoID, originNormKey, originPath); leaked != nil {
					subToDetach = leaked.MountID
				}
			} else {
				return fmt.Errorf("%w (rollback verify sub mounts failed: %v)", cause, listErr)
			}
		}
		if subToDetach != "" {
			if _, subRbErr := a.mgr.DetachProjectMount(cleanupCtx, subProjectID, subToDetach, true); subRbErr != nil && !errors.Is(subRbErr, contracts.ErrNotFound) && !isAlreadyDetachedErr(subRbErr) {
				// 子挂载尚未撤销，保留父挂载以守住 Sub ⊆ Parent 不变式。
				return fmt.Errorf("%w (rollback sub mount %q failed; parent mount preserved to keep Sub<=Parent: %v)", cause, subToDetach, subRbErr)
			}
		}

		if createdParentMountID != "" {
			if _, rbErr := a.mgr.DetachProjectMount(cleanupCtx, parentProjectID, createdParentMountID, true); rbErr != nil && !errors.Is(rbErr, contracts.ErrNotFound) && !isAlreadyDetachedErr(rbErr) {
				return fmt.Errorf("%w (rollback parent mount %q failed: %v)", cause, createdParentMountID, rbErr)
			}
		}
		return cause
	}

	// 可选测试钩子：用于单测确定性触发「父成功、子失败」补偿回滚分支。
	if a.onBeforeSubAttach != nil {
		if hookErr := a.onBeforeSubAttach(ctx, req, parentMount); hookErr != nil {
			return nil, rollbackAll(hookErr)
		}
	}

	// 2. 后子：幂等检查子项目挂载，未挂载时执行挂载；若失败立即补偿摘除子与父新建挂载。
	subMounts, err := a.store.ListProjectMounts(ctx, subProjectID, false)
	if err != nil {
		return nil, rollbackAll(err)
	}

	if existingSub := findActiveRepoMount(subMounts, repo.RepoID, originNormKey, originPath); existingSub != nil {
		hadSubMountBefore = true
		subMount = existingSub
		subDetails, err = a.mgr.GetProject(ctx, subProjectID)
		if err != nil {
			return nil, rollbackAll(err)
		}
	} else {
		attachIn := contracts.AttachProjectMountInput{
			ProjectID:      subProjectID,
			RepoID:         repo.RepoID,
			MountAlias:     mountAlias,
			WorktreePath:   worktreePath,
			WorktreeBranch: worktreeBranch,
		}
		// 若调用方未显式指定 Worktree 且未要求为子会话新建独立分支，但父项目当前指向该仓某个 Worktree，则默认继承父活跃目标路径。
		if createBranch == "" && attachIn.WorktreePath == "" && parentMount != nil && parentMount.IsWorktree && strings.TrimSpace(parentMount.ActiveTargetPath) != "" {
			attachIn.WorktreePath = parentMount.ActiveTargetPath
			attachIn.WorktreeBranch = parentMount.ActiveWorktreeBranch
		}
		sDetails, sMount, attachErr := a.mgr.AttachProjectMount(ctx, attachIn)
		if attachErr != nil {
			return nil, rollbackAll(attachErr)
		}
		subDetails = sDetails
		subMount = sMount
		createdSubMountID = sMount.MountID
	}

	// 若同时要求为子会话创建独立隔离 Worktree，在按仓锁内原子核验单仓上限并执行热切；失败时父子一并补偿回滚。
	if createBranch != "" {
		unlockWT, wtLockErr := a.lockRepoWorktree(ctx, repo.RepoID)
		if wtLockErr != nil {
			return nil, rollbackAll(wtLockErr)
		}
		if err := a.enforceSubWorktreeLimit(ctx, repo, originPath, originNormKey, subMount, createBranch); err != nil {
			unlockWT()
			return nil, rollbackAll(err)
		}
		switchedDetails, switchedMount, swErr := a.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID:    subProjectID,
			MountID:      subMount.MountID,
			CreateBranch: createBranch,
			BaseRef:      baseRef,
			Force:        true,
		})
		unlockWT()
		if swErr != nil {
			return nil, rollbackAll(swErr)
		}
		subDetails = switchedDetails
		subMount = switchedMount
	}

	syncedIDs := buildSyncProjectIDs(parentProjectID, subProjectID)
	return &contracts.SyncExpandResult{
		ParentDetails:    parentDetails,
		ParentMount:      parentMount,
		ParentReused:     parentReused,
		SubDetails:       subDetails,
		SubMount:         subMount,
		SyncedProjectIDs: syncedIDs,
	}, nil
}

// AttachSubSessionMountInScope 在同一父作用域互斥锁临界区内原子复核「目标仓库仍在父活跃范围」并提交子挂载，
// 彻底消除与 [ScopeArbiter.CascadeDetachFromChildren] 并发竞争导致 Sub ⊄ Parent 的窗口。
//
// 当父范围在并发期间已收窄（不再包含目标仓）或目标仓未登记时，不执行挂载并返回最新 [contracts.ScopeDecision]。
func (a *ScopeArbiter) AttachSubSessionMountInScope(
	ctx context.Context,
	req contracts.SubSessionAttachInScopeRequest,
) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, *contracts.ScopeDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := a.ensureReady(); err != nil {
		return nil, nil, nil, err
	}

	parentProjectID := strings.TrimSpace(req.ParentProjectID)
	subProjectID := strings.TrimSpace(req.SubProjectID)
	repoID := strings.TrimSpace(req.RepoID)
	if subProjectID == "" || repoID == "" {
		return nil, nil, nil, fmt.Errorf("%w: sub_project_id and repo_id are required", contracts.ErrInvalidArgument)
	}
	if parentProjectID != "" && parentProjectID == subProjectID {
		return nil, nil, nil, fmt.Errorf("%w: parent_project_id and sub_project_id must differ", contracts.ErrInvalidArgument)
	}

	unlockParent, lockErr := a.lockParentScope(ctx, parentProjectID)
	if lockErr != nil {
		return nil, nil, nil, lockErr
	}
	defer unlockParent()

	decision, evalErr := a.evaluateAttach(ctx, contracts.SubSessionMountEvalRequest{
		ParentSessionID:     req.ParentSessionID,
		ParentProjectID:     parentProjectID,
		ParentWorkspaceRoot: req.ParentWorkspaceRoot,
		SubSessionID:        req.SubSessionID,
		SubProjectID:        subProjectID,
		Action:              contracts.MountRevisionActionAttach,
		RepoID:              repoID,
	})
	if evalErr != nil {
		return nil, nil, decision, evalErr
	}
	if decision == nil || decision.Kind != contracts.ScopeDecisionAutoAllow {
		return nil, nil, decision, nil
	}

	attachIn := contracts.AttachProjectMountInput{
		ProjectID:      subProjectID,
		RepoID:         decision.RepoID,
		MountAlias:     strings.TrimSpace(req.MountAlias),
		WorktreePath:   strings.TrimSpace(req.WorktreePath),
		WorktreeBranch: strings.TrimSpace(req.WorktreeBranch),
	}
	if attachIn.MountAlias == "" {
		attachIn.MountAlias = decision.MountAlias
	}
	if attachIn.WorktreePath == "" && parentProjectID != "" {
		if parentMounts, err := a.store.ListProjectMounts(ctx, parentProjectID, false); err == nil {
			var originPath, originNormKey string
			if repo, rErr := a.store.GetRegisteredRepo(ctx, decision.RepoID); rErr == nil && repo != nil {
				originPath = repo.OriginRootPath
				originNormKey = normalizeRepoOriginKey(repo)
			}
			if pmMount := findActiveRepoMount(parentMounts, decision.RepoID, originNormKey, originPath); pmMount != nil && pmMount.IsWorktree && strings.TrimSpace(pmMount.ActiveTargetPath) != "" {
				attachIn.WorktreePath = pmMount.ActiveTargetPath
				attachIn.WorktreeBranch = pmMount.ActiveWorktreeBranch
			}
		}
	}

	details, mount, attachErr := a.mgr.AttachProjectMount(ctx, attachIn)
	if attachErr != nil {
		return nil, nil, decision, attachErr
	}
	return details, mount, decision, nil
}

// SwitchSubSessionWorktree 在父作用域锁与单仓 Worktree 配额锁保护下原子执行子会话 Worktree 切换：
// 严格区分「回主仓」「切换已有 Worktree」「新建受控 verdor/sub-* 隔离 Worktree」三互斥分支，
// 并保证新建分支走统一的按仓加锁单仓 Worktree 配额校验与受控路径生成。
func (a *ScopeArbiter) SwitchSubSessionWorktree(
	ctx context.Context,
	req contracts.SubSessionSwitchWorktreeRequest,
) (*contracts.ProjectDetails, *contracts.ProjectMountRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := a.ensureReady(); err != nil {
		return nil, nil, err
	}

	parentProjectID := strings.TrimSpace(req.ParentProjectID)
	subProjectID := strings.TrimSpace(req.SubProjectID)
	mountID := strings.TrimSpace(req.MountID)
	if subProjectID == "" || mountID == "" {
		return nil, nil, fmt.Errorf("%w: sub_project_id and mount_id are required", contracts.ErrInvalidArgument)
	}

	unlockParent, lockErr := a.lockParentScope(ctx, parentProjectID)
	if lockErr != nil {
		return nil, nil, lockErr
	}
	defer unlockParent()

	evalReq := contracts.SubSessionMountEvalRequest{
		ParentSessionID:     req.ParentSessionID,
		ParentProjectID:     parentProjectID,
		ParentWorkspaceRoot: req.ParentWorkspaceRoot,
		SubSessionID:        req.SubSessionID,
		SubProjectID:        subProjectID,
		Action:              contracts.MountRevisionActionSwitchWorktree,
		MountID:             mountID,
		TargetWorktreePath:  strings.TrimSpace(req.TargetWorktreePath),
		CreateBranch:        strings.TrimSpace(req.CreateBranch),
		BaseRef:             strings.TrimSpace(req.BaseRef),
		ResetToOrigin:       req.ResetToOrigin,
	}

	// 1. 回主仓或切换已有 Worktree：在父作用域锁内完成归属与范围核验后直接切换，不占用新建分支配额。
	if evalReq.ResetToOrigin {
		decision, err := a.evaluateSwitchWorktree(ctx, evalReq)
		if err != nil {
			return nil, nil, err
		}
		if decision == nil || decision.Kind != contracts.ScopeDecisionAutoAllow {
			return nil, nil, fmt.Errorf("%w: switch_worktree denied", os.ErrPermission)
		}
		return a.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID:     subProjectID,
			MountID:       mountID,
			ResetToOrigin: true,
			Force:         req.Force,
		})
	}
	if evalReq.TargetWorktreePath != "" && evalReq.CreateBranch == "" {
		decision, err := a.evaluateSwitchWorktree(ctx, evalReq)
		if err != nil {
			return nil, nil, err
		}
		if decision == nil || decision.Kind != contracts.ScopeDecisionAutoAllow {
			return nil, nil, fmt.Errorf("%w: switch_worktree denied", os.ErrPermission)
		}
		return a.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID:          subProjectID,
			MountID:            mountID,
			TargetWorktreePath: evalReq.TargetWorktreePath,
			Force:              req.Force,
		})
	}

	// 2. 新建隔离 Worktree：先解析目标挂载对应 repoID，获取按仓 Worktree 配额锁，在锁内原子复核并创建。
	mount, err := a.store.GetProjectMount(ctx, mountID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, nil, fmt.Errorf("%w: mount %q does not belong to subsession project %q", os.ErrPermission, mountID, subProjectID)
		}
		return nil, nil, err
	}
	if mount.IsTempClone() {
		return nil, nil, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonProjectTempCloneSubSessionForbidden,
			fmt.Sprintf("temp_clone mount %q is forbidden in subsessions", mount.MountAlias),
			map[string]string{"mount_alias": mount.MountAlias},
		)
	}
	repoKey := strings.TrimSpace(mount.RepoID)
	if repoKey == "" && strings.TrimSpace(mount.OriginRootPath) != "" {
		if reg, regErr := a.store.GetRegisteredRepoByNormalizedKey(ctx, NormalizePathKey(mount.OriginRootPath)); regErr == nil && reg != nil {
			repoKey = reg.RepoID
		} else {
			repoKey = NormalizePathKey(mount.OriginRootPath)
		}
	}

	unlockWT, wtLockErr := a.lockRepoWorktree(ctx, repoKey)
	if wtLockErr != nil {
		return nil, nil, wtLockErr
	}
	defer unlockWT()

	decision, err := a.evaluateSwitchWorktree(ctx, evalReq)
	if err != nil {
		return nil, nil, err
	}
	if decision == nil || decision.Kind != contracts.ScopeDecisionAutoAllow || strings.TrimSpace(decision.ResolvedWorktreeBranch) == "" {
		return nil, nil, fmt.Errorf("%w: switch_worktree denied", os.ErrPermission)
	}

	return a.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:    subProjectID,
		MountID:      mountID,
		CreateBranch: decision.ResolvedWorktreeBranch,
		BaseRef:      evalReq.BaseRef,
		Force:        req.Force,
	})
}

// CascadeDetachFromChildren 在卸载父虚拟项目的目标仓库前校验父与全部持有该仓库的子项目活跃写锁，
// 随后按「先子后父」顺序安全单层摘除挂载，守住 ActiveRepos(Sub) ⊆ ActiveRepos(Parent) 不变式。
//
// 当 force 为 false 时，只要父项目或任意持有该仓库的子项目存在活跃写锁，立即返回包裹
// [contracts.ErrPreconditionFailed] 的错误，且父子项目磁盘投影与数据库均零改动。
func (a *ScopeArbiter) CascadeDetachFromChildren(
	ctx context.Context,
	parentProjectID string,
	childProjectIDs []string,
	repoID string,
	force bool,
) (*contracts.CascadeDetachResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := a.ensureReady(); err != nil {
		return nil, err
	}

	parentProjectID = strings.TrimSpace(parentProjectID)
	repoID = strings.TrimSpace(repoID)
	if parentProjectID == "" || repoID == "" {
		return nil, fmt.Errorf("%w: parent_project_id and repo_id are required", contracts.ErrInvalidArgument)
	}

	unlockParent, lockErr := a.lockParentScope(ctx, parentProjectID)
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlockParent()

	// 确认父项目存在。
	if _, err := a.store.GetProject(ctx, parentProjectID); err != nil {
		return nil, err
	}

	// 尽力解析目标 repo 的物理路径键：支持传入已登记 repoID、已注销 repoID 或旧单仓挂载的 OriginRootPath。
	var repoOriginPath, repoNormKey string
	effectiveRepoID := repoID
	if repo, err := a.store.GetRegisteredRepo(ctx, repoID); err == nil && repo != nil {
		repoOriginPath = repo.OriginRootPath
		repoNormKey = normalizeRepoOriginKey(repo)
	} else if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return nil, err
	} else if filepath.IsAbs(StripWindowsExtendedPrefix(repoID)) {
		repoOriginPath = filepath.Clean(StripWindowsExtendedPrefix(repoID))
		repoNormKey = NormalizePathKey(repoOriginPath)
		if reg, regErr := a.store.GetRegisteredRepoByNormalizedKey(ctx, repoNormKey); regErr == nil && reg != nil {
			effectiveRepoID = reg.RepoID
			repoOriginPath = reg.OriginRootPath
			repoNormKey = normalizeRepoOriginKey(reg)
		}
	}

	parentMounts, err := a.store.ListProjectMounts(ctx, parentProjectID, false)
	if err != nil {
		return nil, err
	}
	parentTargets := filterMountsByRepo(parentMounts, effectiveRepoID, repoNormKey, repoOriginPath)
	// 从已命中的父挂载反补规范化路径键与 repoID，确保旧单仓挂载（RepoID == ""）也能 100% 级联匹配子挂载。
	for _, pt := range parentTargets {
		if pt == nil {
			continue
		}
		if repoOriginPath == "" && strings.TrimSpace(pt.OriginRootPath) != "" {
			repoOriginPath = strings.TrimSpace(pt.OriginRootPath)
		}
		if repoNormKey == "" && strings.TrimSpace(pt.OriginRootPath) != "" {
			repoNormKey = NormalizePathKey(pt.OriginRootPath)
		}
		if effectiveRepoID == repoID && strings.TrimSpace(pt.RepoID) != "" {
			effectiveRepoID = strings.TrimSpace(pt.RepoID)
		}
	}

	// 清洗去重 childProjectIDs，并筛选实际持有目标仓库挂载的子项目。
	type childDetachTarget struct {
		projectID string
		mounts    []*contracts.ProjectMountRecord
	}
	cleanChildIDs := slices.DeleteFunc(utility.UniqueTrimmed(childProjectIDs...), func(id string) bool {
		return id == parentProjectID
	})
	childTargets := make([]childDetachTarget, 0, len(cleanChildIDs))
	for _, cid := range cleanChildIDs {
		mounts, listErr := a.store.ListProjectMounts(ctx, cid, false)
		if listErr != nil {
			if errors.Is(listErr, contracts.ErrNotFound) {
				continue
			}
			return nil, listErr
		}
		matched := filterMountsByRepo(mounts, effectiveRepoID, repoNormKey, repoOriginPath)
		if len(matched) == 0 {
			continue
		}
		childTargets = append(childTargets, childDetachTarget{
			projectID: cid,
			mounts:    matched,
		})
	}

	// 1. force=false 时全量预检父及全部持有目标仓库的子项目活跃写锁，绝不产生部分卸载。
	if !force {
		if a.writeLockChecker != nil {
			if lockErr := a.writeLockChecker(ctx, parentProjectID, effectiveRepoID); lockErr != nil {
				return nil, wrapPreconditionErr(lockErr, fmt.Sprintf("parent project %q has active write lock on repo %q", parentProjectID, effectiveRepoID))
			}
			for _, ct := range childTargets {
				if lockErr := a.writeLockChecker(ctx, ct.projectID, effectiveRepoID); lockErr != nil {
					return nil, wrapPreconditionErr(lockErr, fmt.Sprintf("child project %q has active write lock on repo %q", ct.projectID, effectiveRepoID))
				}
			}
		}
		for _, mt := range parentTargets {
			if err := a.mgr.enforceNoActiveWrite(ctx, parentProjectID, mt.MountID); err != nil {
				return nil, err
			}
		}
		for _, ct := range childTargets {
			for _, mt := range ct.mounts {
				if err := a.mgr.enforceNoActiveWrite(ctx, ct.projectID, mt.MountID); err != nil {
					return nil, err
				}
			}
		}
	}

	// 2. 先子：逐一单层摘除子项目对目标仓库的挂载；中途失败时仍返回已实际摘除的结果供调用方刷新 ACP/Skill/拓扑。
	result := &contracts.CascadeDetachResult{
		DetachedChildProjectIDs: make([]string, 0, len(childTargets)),
	}
	for _, ct := range childTargets {
		detachedAny := false
		for _, mt := range ct.mounts {
			if _, detachErr := a.mgr.DetachProjectMount(ctx, ct.projectID, mt.MountID, true); detachErr != nil {
				if errors.Is(detachErr, contracts.ErrNotFound) || isAlreadyDetachedErr(detachErr) {
					continue
				}
				if detachedAny {
					result.DetachedChildProjectIDs = append(result.DetachedChildProjectIDs, ct.projectID)
				}
				return result, detachErr
			}
			detachedAny = true
		}
		if detachedAny {
			result.DetachedChildProjectIDs = append(result.DetachedChildProjectIDs, ct.projectID)
		}
	}

	// 3. 后父：摘除父项目对目标仓库的挂载（若父已无该挂载则幂等返回最新详情）。
	for _, mt := range parentTargets {
		details, detachErr := a.mgr.DetachProjectMount(ctx, parentProjectID, mt.MountID, true)
		if detachErr != nil {
			if errors.Is(detachErr, contracts.ErrNotFound) || isAlreadyDetachedErr(detachErr) {
				continue
			}
			return result, detachErr
		}
		result.ParentDetails = details
		result.ParentDetached = true
	}
	if result.ParentDetails == nil {
		details, getErr := a.mgr.GetProject(ctx, parentProjectID)
		if getErr != nil {
			return result, getErr
		}
		result.ParentDetails = details
	}

	return result, nil
}

// ==============================
// 私有评估分支、父范围计算与 Worktree 软上限校验
// ==============================

type parentActiveScope struct {
	repoIDs     map[string]*contracts.ProjectMountRecord
	normKeys    map[string]*contracts.ProjectMountRecord
	originPaths []string
}

type resourceExhaustedError struct {
	msg string // 资源配额耗尽的诊断描述文本
}

// Error 返回资源配额耗尽的错误消息。
func (e *resourceExhaustedError) Error() string {
	return e.msg
}

// Unwrap 暴露 [ErrResourceExhausted] 哨兵错误以支持 [errors.Is] 判定。
func (e *resourceExhaustedError) Unwrap() error {
	return ErrResourceExhausted
}

// GRPCStatus 将配额耗尽错误映射为标准 [codes.ResourceExhausted] gRPC 状态。
func (e *resourceExhaustedError) GRPCStatus() *status.Status {
	return status.New(codes.ResourceExhausted, e.msg)
}

func newResourceExhaustedError(format string, args ...any) error {
	return &resourceExhaustedError{
		msg: fmt.Sprintf(format, args...),
	}
}

func (a *ScopeArbiter) ensureReady() error {
	if a == nil || a.mgr == nil || a.store == nil {
		return fmt.Errorf("%w: scope arbiter requires non-nil project manager and store", contracts.ErrPreconditionFailed)
	}
	return nil
}

func (a *ScopeArbiter) evaluateDetach(ctx context.Context, req contracts.SubSessionMountEvalRequest) (*contracts.ScopeDecision, error) {
	subProjectID := strings.TrimSpace(req.SubProjectID)
	mountID := strings.TrimSpace(req.MountID)
	if subProjectID == "" || mountID == "" {
		reason := "sub_project_id and mount_id are required for detach"
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: reason,
		}, fmt.Errorf("%w: %s", contracts.ErrInvalidArgument, reason)
	}

	mount, err := a.store.GetProjectMount(ctx, mountID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			reason := fmt.Sprintf("mount %q does not belong to subsession project %q", mountID, subProjectID)
			return &contracts.ScopeDecision{
				Kind:   contracts.ScopeDecisionDenied,
				Reason: reason,
			}, fmt.Errorf("%w: %s", os.ErrPermission, reason)
		}
		return nil, err
	}
	if mount.ProjectID != subProjectID {
		reason := fmt.Sprintf("mount %q does not belong to subsession project %q", mountID, subProjectID)
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: reason,
		}, fmt.Errorf("%w: %s", os.ErrPermission, reason)
	}
	if mount.Status == contracts.MountStatusDetached {
		reason := fmt.Sprintf("mount %q is already detached", mountID)
		return &contracts.ScopeDecision{
			Kind:       contracts.ScopeDecisionDenied,
			Reason:     reason,
			RepoID:     mount.RepoID,
			MountAlias: mount.MountAlias,
		}, fmt.Errorf("%w: %s", contracts.ErrPreconditionFailed, reason)
	}

	return &contracts.ScopeDecision{
		Kind:               contracts.ScopeDecisionAutoAllow,
		Reason:             "subsession detaching its own mount shrinks scope without affecting parent",
		RepoID:             mount.RepoID,
		MountAlias:         mount.MountAlias,
		ExpandsParentScope: false,
	}, nil
}

func (a *ScopeArbiter) evaluateAttach(ctx context.Context, req contracts.SubSessionMountEvalRequest) (*contracts.ScopeDecision, error) {
	if mountID := strings.TrimSpace(req.MountID); mountID != "" {
		if mt, mErr := a.store.GetProjectMount(ctx, mountID); mErr == nil && mt != nil && mt.IsTempClone() {
			reason := fmt.Sprintf("temp_clone mount %q cannot be inherited or attached in subsessions", mt.MountAlias)
			return &contracts.ScopeDecision{
				Kind:       contracts.ScopeDecisionDenied,
				Reason:     reason,
				MountAlias: mt.MountAlias,
			}, contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonProjectTempCloneSubSessionForbidden,
				reason,
				map[string]string{"mount_alias": mt.MountAlias},
			)
		}
	}

	repoID := strings.TrimSpace(req.RepoID)
	repo, originPath, originNormKey, err := a.verifyRegisteredRepoAvailable(ctx, repoID)
	if err != nil {
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: err.Error(),
			RepoID: repoID,
		}, err
	}

	parentScope, err := a.loadParentActiveScope(ctx, req.ParentProjectID, req.ParentWorkspaceRoot)
	if err != nil {
		return nil, err
	}

	matchedParentMount, inParentScope := parentScope.matchRepo(repo.RepoID, originNormKey, originPath)
	mountAlias := suggestedMountAlias(matchedParentMount, repo, originPath)

	createBranch := strings.TrimSpace(req.CreateBranch)
	resolvedBranch := ""
	if createBranch != "" {
		if err := validateSubWorktreeBranch(createBranch); err != nil {
			return &contracts.ScopeDecision{
				Kind:       contracts.ScopeDecisionDenied,
				Reason:     err.Error(),
				RepoID:     repo.RepoID,
				MountAlias: mountAlias,
			}, err
		}
		resolvedBranch = createBranch
	}

	if inParentScope {
		if resolvedBranch != "" {
			if err := a.enforceSubWorktreeLimit(ctx, repo, originPath, originNormKey, nil, resolvedBranch); err != nil {
				return &contracts.ScopeDecision{
					Kind:                   contracts.ScopeDecisionDenied,
					Reason:                 err.Error(),
					RepoID:                 repo.RepoID,
					MountAlias:             mountAlias,
					ResolvedWorktreeBranch: resolvedBranch,
				}, err
			}
		}
		return &contracts.ScopeDecision{
			Kind:                   contracts.ScopeDecisionAutoAllow,
			Reason:                 fmt.Sprintf("repo %q is within parent active scope; auto-allowed for subsession", repo.DisplayName),
			RepoID:                 repo.RepoID,
			MountAlias:             mountAlias,
			ExpandsParentScope:     false,
			ResolvedWorktreeBranch: resolvedBranch,
		}, nil
	}

	syncIDs := buildSyncProjectIDs(req.ParentProjectID, req.SubProjectID)
	return &contracts.ScopeDecision{
		Kind:                   contracts.ScopeDecisionNeedsApproval,
		Reason:                 fmt.Sprintf("repo %q (%s) is outside parent active scope; approval will expand both parent and subsession", repo.DisplayName, repo.RepoID),
		RepoID:                 repo.RepoID,
		MountAlias:             mountAlias,
		SyncProjectIDs:         syncIDs,
		ExpandsParentScope:     true,
		ResolvedWorktreeBranch: resolvedBranch,
	}, nil
}

func (a *ScopeArbiter) evaluateSwitchWorktree(ctx context.Context, req contracts.SubSessionMountEvalRequest) (*contracts.ScopeDecision, error) {
	subProjectID := strings.TrimSpace(req.SubProjectID)
	mountID := strings.TrimSpace(req.MountID)
	repoID := strings.TrimSpace(req.RepoID)

	var subMount *contracts.ProjectMountRecord
	if mountID != "" {
		if subProjectID == "" {
			reason := "sub_project_id is required when mount_id is specified"
			return &contracts.ScopeDecision{
				Kind:   contracts.ScopeDecisionDenied,
				Reason: reason,
			}, fmt.Errorf("%w: %s", contracts.ErrInvalidArgument, reason)
		}
		mount, err := a.store.GetProjectMount(ctx, mountID)
		if err != nil {
			if errors.Is(err, contracts.ErrNotFound) {
				reason := fmt.Sprintf("mount %q does not belong to subsession project %q", mountID, subProjectID)
				return &contracts.ScopeDecision{
					Kind:   contracts.ScopeDecisionDenied,
					Reason: reason,
				}, fmt.Errorf("%w: %s", os.ErrPermission, reason)
			}
			return nil, err
		}
		if mount.ProjectID != subProjectID {
			reason := fmt.Sprintf("mount %q does not belong to subsession project %q", mountID, subProjectID)
			return &contracts.ScopeDecision{
				Kind:   contracts.ScopeDecisionDenied,
				Reason: reason,
			}, fmt.Errorf("%w: %s", os.ErrPermission, reason)
		}
		if mount.Status == contracts.MountStatusDetached {
			reason := fmt.Sprintf("mount %q is already detached", mountID)
			return &contracts.ScopeDecision{
				Kind:       contracts.ScopeDecisionDenied,
				Reason:     reason,
				RepoID:     mount.RepoID,
				MountAlias: mount.MountAlias,
			}, fmt.Errorf("%w: %s", contracts.ErrPreconditionFailed, reason)
		}
		if mount.IsTempClone() {
			reason := fmt.Sprintf("temp_clone mount %q is forbidden in subsessions", mount.MountAlias)
			return &contracts.ScopeDecision{
				Kind:       contracts.ScopeDecisionDenied,
				Reason:     reason,
				MountAlias: mount.MountAlias,
			}, contracts.NewCodedError(
				contracts.ErrPermissionDenied,
				contracts.ReasonProjectTempCloneSubSessionForbidden,
				reason,
				map[string]string{"mount_alias": mount.MountAlias},
			)
		}
		// 严防借次级字段偷换目标仓库（incidents/0002）。
		if repoID != "" && mount.RepoID != "" && repoID != mount.RepoID {
			reason := fmt.Sprintf("repo_id %q does not match mount %q repo_id %q", repoID, mountID, mount.RepoID)
			return &contracts.ScopeDecision{
				Kind:       contracts.ScopeDecisionDenied,
				Reason:     reason,
				RepoID:     repoID,
				MountAlias: mount.MountAlias,
			}, fmt.Errorf("%w: %s", os.ErrPermission, reason)
		}
		subMount = mount
		if repoID == "" {
			repoID = strings.TrimSpace(mount.RepoID)
			if repoID == "" && strings.TrimSpace(mount.OriginRootPath) != "" {
				if reg, regErr := a.store.GetRegisteredRepoByNormalizedKey(ctx, NormalizePathKey(mount.OriginRootPath)); regErr == nil && reg != nil {
					repoID = reg.RepoID
				}
			}
		}
	}

	// 白名单与物理目录存在硬校验。
	repo, originPath, originNormKey, err := a.verifyRegisteredRepoAvailable(ctx, repoID)
	if err != nil {
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: err.Error(),
			RepoID: repoID,
		}, err
	}

	// 复用 incidents/0002 防线：核验子挂载当前路径确实归属该已登记仓库，防止借次级路径偷换目标仓。
	if subMount != nil {
		if strings.TrimSpace(subMount.OriginRootPath) != "" {
			if err := a.mgr.verifyWorktreeBelongsToOrigin(ctx, originPath, subMount.OriginRootPath, NormalizePathKey(subMount.OriginRootPath)); err != nil {
				return &contracts.ScopeDecision{
					Kind:       contracts.ScopeDecisionDenied,
					Reason:     err.Error(),
					RepoID:     repo.RepoID,
					MountAlias: subMount.MountAlias,
				}, err
			}
		}
		if strings.TrimSpace(subMount.ActiveTargetPath) != "" {
			if err := a.mgr.verifyWorktreeBelongsToOrigin(ctx, originPath, subMount.ActiveTargetPath, NormalizePathKey(subMount.ActiveTargetPath)); err != nil {
				return &contracts.ScopeDecision{
					Kind:       contracts.ScopeDecisionDenied,
					Reason:     err.Error(),
					RepoID:     repo.RepoID,
					MountAlias: subMount.MountAlias,
				}, err
			}
		}
	}

	parentScope, err := a.loadParentActiveScope(ctx, req.ParentProjectID, req.ParentWorkspaceRoot)
	if err != nil {
		return nil, err
	}

	matchedParentMount, inParentScope := parentScope.matchRepo(repo.RepoID, originNormKey, originPath)
	mountAlias := suggestedMountAlias(matchedParentMount, repo, originPath)
	if subMount != nil && strings.TrimSpace(subMount.MountAlias) != "" {
		mountAlias = subMount.MountAlias
	}

	// switch_worktree 严禁对父未挂载的仓库直接放行或走越界审批，须先通过 attach 扩权。
	if !inParentScope {
		reason := fmt.Sprintf("repo %q (%s) is not in parent active scope; attach it with approval before switching worktree", repo.DisplayName, repo.RepoID)
		return &contracts.ScopeDecision{
			Kind:       contracts.ScopeDecisionDenied,
			Reason:     reason,
			RepoID:     repo.RepoID,
			MountAlias: mountAlias,
		}, fmt.Errorf("%w: %s", os.ErrPermission, reason)
	}

	// 严格区分三种互斥切换动作：「回主仓」「切换已有 Worktree」「新建受控 verdor/sub-* 隔离 Worktree」。
	resetToOrigin := req.ResetToOrigin
	targetWT := strings.TrimSpace(req.TargetWorktreePath)
	createBranch := strings.TrimSpace(req.CreateBranch)

	modeCount := 0
	if resetToOrigin {
		modeCount++
	}
	if targetWT != "" {
		modeCount++
	}
	if createBranch != "" {
		modeCount++
	}
	if modeCount > 1 {
		reason := "reset_to_origin, target_worktree_path and create_branch are mutually exclusive"
		return &contracts.ScopeDecision{
			Kind:       contracts.ScopeDecisionDenied,
			Reason:     reason,
			RepoID:     repo.RepoID,
			MountAlias: mountAlias,
		}, fmt.Errorf("%w: %s", contracts.ErrInvalidArgument, reason)
	}

	// 分支 1：回切原始主仓 origin_root_path（绝不生成新建分支名）。
	if resetToOrigin {
		return &contracts.ScopeDecision{
			Kind:                   contracts.ScopeDecisionAutoAllow,
			Reason:                 fmt.Sprintf("resetting mount %q back to origin repository %q is auto-allowed", mountAlias, repo.DisplayName),
			RepoID:                 repo.RepoID,
			MountAlias:             mountAlias,
			ExpandsParentScope:     false,
			ResolvedWorktreeBranch: "",
		}, nil
	}

	// 分支 2：切换至已有 Worktree（先校验路径合法且归属主仓，绝不自动生成 ResolvedWorktreeBranch）。
	if targetWT != "" {
		validatedWT, normWT, valErr := a.mgr.validateManagedRepoPath(targetWT)
		if valErr != nil {
			return &contracts.ScopeDecision{
				Kind:       contracts.ScopeDecisionDenied,
				Reason:     valErr.Error(),
				RepoID:     repo.RepoID,
				MountAlias: mountAlias,
			}, valErr
		}
		if err := a.mgr.verifyWorktreeBelongsToOrigin(ctx, originPath, validatedWT, normWT); err != nil {
			return &contracts.ScopeDecision{
				Kind:       contracts.ScopeDecisionDenied,
				Reason:     err.Error(),
				RepoID:     repo.RepoID,
				MountAlias: mountAlias,
			}, err
		}
		return &contracts.ScopeDecision{
			Kind:                   contracts.ScopeDecisionAutoAllow,
			Reason:                 fmt.Sprintf("switching mount %q to existing worktree %q on parent-authorized repo %q is auto-allowed", mountAlias, validatedWT, repo.DisplayName),
			RepoID:                 repo.RepoID,
			MountAlias:             mountAlias,
			ExpandsParentScope:     false,
			ResolvedWorktreeBranch: "",
		}, nil
	}

	// 分支 3：新建受控隔离 Worktree（强制 verdor/sub-* 分支规范并核验单仓软上限）。
	resolvedBranch, err := resolveSubWorktreeBranch(req.SubSessionID, req.SubProjectID, createBranch)
	if err != nil {
		return &contracts.ScopeDecision{
			Kind:       contracts.ScopeDecisionDenied,
			Reason:     err.Error(),
			RepoID:     repo.RepoID,
			MountAlias: mountAlias,
		}, err
	}

	if err := a.enforceSubWorktreeLimit(ctx, repo, originPath, originNormKey, subMount, resolvedBranch); err != nil {
		return &contracts.ScopeDecision{
			Kind:                   contracts.ScopeDecisionDenied,
			Reason:                 err.Error(),
			RepoID:                 repo.RepoID,
			MountAlias:             mountAlias,
			ResolvedWorktreeBranch: resolvedBranch,
		}, err
	}

	return &contracts.ScopeDecision{
		Kind:                   contracts.ScopeDecisionAutoAllow,
		Reason:                 fmt.Sprintf("isolated worktree %q on parent-authorized repo %q is auto-allowed", resolvedBranch, repo.DisplayName),
		RepoID:                 repo.RepoID,
		MountAlias:             mountAlias,
		ExpandsParentScope:     false,
		ResolvedWorktreeBranch: resolvedBranch,
	}, nil
}

func (a *ScopeArbiter) verifyRegisteredRepoAvailable(ctx context.Context, repoID string) (*contracts.RegisteredRepoRecord, string, string, error) {
	repoID = strings.TrimSpace(repoID)
	if repoID == "" {
		return nil, "", "", fmt.Errorf("%w: repo_id is required and must be registered in registered_repos", os.ErrPermission)
	}
	repo, err := a.store.GetRegisteredRepo(ctx, repoID)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			return nil, "", "", fmt.Errorf("%w: repo_id %q is not in registered_repos", os.ErrPermission, repoID)
		}
		return nil, "", "", err
	}
	originPath, originNormKey, valErr := a.mgr.validateManagedRepoPath(repo.OriginRootPath)
	if valErr != nil {
		return nil, "", "", fmt.Errorf("%w: registered repo %q directory unavailable: %w", os.ErrPermission, repo.RepoID, valErr)
	}
	return repo, originPath, originNormKey, nil
}

func (a *ScopeArbiter) loadParentActiveScope(ctx context.Context, parentProjectID, parentWorkspaceRoot string) (*parentActiveScope, error) {
	scope := &parentActiveScope{
		repoIDs:  make(map[string]*contracts.ProjectMountRecord),
		normKeys: make(map[string]*contracts.ProjectMountRecord),
	}

	parentProjectID = strings.TrimSpace(parentProjectID)
	parentWorkspaceRoot = strings.TrimSpace(parentWorkspaceRoot)

	if parentProjectID != "" {
		mounts, err := a.store.ListProjectMounts(ctx, parentProjectID, false)
		if err != nil {
			return nil, err
		}
		for _, m := range mounts {
			if m == nil || m.Status != contracts.MountStatusActive {
				continue
			}
			// temp_clone 首期严格归属顶层会话私有，绝不纳入 SubSession 可继承父范围（design/0105）。
			if m.IsTempClone() {
				continue
			}
			if id := strings.TrimSpace(m.RepoID); id != "" {
				scope.repoIDs[id] = m
			}
			if origin := strings.TrimSpace(m.OriginRootPath); origin != "" {
				if key := NormalizePathKey(origin); key != "" {
					scope.normKeys[key] = m
				}
				scope.originPaths = append(scope.originPaths, origin)
			}
		}
		return scope, nil
	}

	// 存量单仓父会话兼容：ParentProjectID 为空时将 ParentWorkspaceRoot 视作父会话唯一活跃授权仓库，
	// 但严格排除位于项目投影目录（p/<hash>/）内的实体 temp_clone 路径。
	if parentWorkspaceRoot != "" {
		normKey := NormalizePathKey(parentWorkspaceRoot)
		if normKey != "" {
			if projRootKey := NormalizePathKey(a.mgr.paths.ProjectsDir); projRootKey != "" && isPathEqualOrInside(normKey, projRootKey) {
				return scope, nil
			}
			scope.normKeys[normKey] = nil
			scope.originPaths = append(scope.originPaths, parentWorkspaceRoot)
			if reg, err := a.store.GetRegisteredRepoByNormalizedKey(ctx, normKey); err == nil && reg != nil {
				scope.repoIDs[reg.RepoID] = nil
			} else if err != nil && !errors.Is(err, contracts.ErrNotFound) {
				return nil, err
			}
		}
	}
	return scope, nil
}

func (s *parentActiveScope) matchRepo(repoID, originNormKey, originPath string) (*contracts.ProjectMountRecord, bool) {
	if s == nil {
		return nil, false
	}
	if repoID != "" {
		if m, ok := s.repoIDs[repoID]; ok {
			return m, true
		}
	}
	if originNormKey != "" {
		if m, ok := s.normKeys[originNormKey]; ok {
			return m, true
		}
	}
	if originPath != "" {
		if candInfo, err := os.Stat(originPath); err == nil {
			for _, p := range s.originPaths {
				if pInfo, pErr := os.Stat(p); pErr == nil && os.SameFile(candInfo, pInfo) {
					return s.normKeys[NormalizePathKey(p)], true
				}
			}
		}
	}
	return nil, false
}

func (a *ScopeArbiter) enforceSubWorktreeLimit(
	ctx context.Context,
	repo *contracts.RegisteredRepoRecord,
	originPath, originNormKey string,
	currentSubMount *contracts.ProjectMountRecord,
	targetBranch string,
) error {
	// 幂等重入：子挂载当前已处于目标隔离分支时不触发额外额度消耗。
	if currentSubMount != nil && currentSubMount.IsWorktree && currentSubMount.ActiveWorktreeBranch == targetBranch {
		return nil
	}

	existingBranches, err := a.collectSubWorktreeBranches(ctx, repo, originPath, originNormKey)
	if err != nil {
		return err
	}
	if len(existingBranches) >= a.maxSubWorktreesPerRepo {
		return newResourceExhaustedError(
			"repo %q (%s) reached subsession worktree limit (%d/%d)",
			repo.DisplayName, repo.RepoID, len(existingBranches), a.maxSubWorktreesPerRepo,
		)
	}
	return nil
}

// collectSubWorktreeBranches 融合 WorkspaceManager、真实 Git porcelain 列表与 SQLite 活跃挂载，
// 按分支名去重统计目标仓库当前持有的 verdor/sub-* 隔离 Worktree 集合。
func (a *ScopeArbiter) collectSubWorktreeBranches(
	ctx context.Context,
	repo *contracts.RegisteredRepoRecord,
	originPath, originNormKey string,
) (map[string]struct{}, error) {
	branches := make(map[string]struct{})
	addBranch := func(raw string) {
		b := strings.TrimSpace(raw)
		b = strings.TrimPrefix(b, "refs/heads/")
		if strings.HasPrefix(b, SubSessionWorktreeBranchPrefix) {
			branches[b] = struct{}{}
		}
	}

	// 来源 1：WorkspaceManager（如已注入）。
	if a.mgr.ws != nil {
		if wts, err := a.mgr.ws.ListWorktrees(ctx, originPath); err == nil {
			for _, wt := range wts {
				if wt != nil {
					addBranch(wt.GetBranch())
				}
			}
		}
	}

	// 来源 2：直接查询真实 Git worktree 列表，兜底未实现 ListWorktrees 的测试/轻量环境。
	if out, ok := runGitShort(ctx, originPath, "worktree", "list", "--porcelain"); ok && out != "" {
		for _, line := range strings.Split(out, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "branch ") {
				addBranch(strings.TrimPrefix(line, "branch "))
			}
		}
	}

	// 来源 3：SQLite 中属于该仓库且处于活跃态的 verdor/sub-* Worktree 挂载记录。
	activeMounts, err := a.store.ListActiveProjectMounts(ctx)
	if err != nil {
		return nil, err
	}
	for _, m := range activeMounts {
		if m == nil || m.Status == contracts.MountStatusDetached || !m.IsWorktree {
			continue
		}
		if !mountMatchesRepo(m, repo.RepoID, originNormKey, originPath) {
			continue
		}
		addBranch(m.ActiveWorktreeBranch)
	}

	return branches, nil
}

// ==============================
// 私有分支名规范化、匹配与错误辅助函数
// ==============================

func resolveSubWorktreeBranch(subSessionID, subProjectID, requestedBranch string) (string, error) {
	if trimmed := strings.TrimSpace(requestedBranch); trimmed != "" {
		if err := validateSubWorktreeBranch(trimmed); err != nil {
			return "", err
		}
		return trimmed, nil
	}

	shortID := extractSafeShortID(subSessionID)
	if shortID == "" {
		shortID = extractSafeShortID(subProjectID)
	}
	if shortID == "" {
		shortID = "session"
	}

	branch := SubSessionWorktreeBranchPrefix + shortID
	if err := validateSubWorktreeBranch(branch); err != nil {
		return "", err
	}
	return branch, nil
}

// validateSubWorktreeBranch 强制校验子会话隔离 Worktree 分支名同时满足合法 Git ref 格式
// 与受控前缀 verdor/sub-* 规范。
func validateSubWorktreeBranch(branch string) error {
	if err := validateGitBranchName(branch); err != nil {
		return err
	}
	if !strings.HasPrefix(branch, SubSessionWorktreeBranchPrefix) || len(branch) <= len(SubSessionWorktreeBranchPrefix) {
		return fmt.Errorf("%w: subsession worktree branch %q must start with %q", contracts.ErrInvalidArgument, branch, SubSessionWorktreeBranchPrefix)
	}
	return nil
}

func extractSafeShortID(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	for _, prefix := range []string{"subsession_", "subsession-", "sess_", "sess-", "sub_", "sub-", "proj_", "proj-"} {
		if strings.HasPrefix(s, prefix) {
			rest := strings.TrimPrefix(s, prefix)
			if rest != "" {
				s = rest
				break
			}
		}
	}

	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			if b.Len() >= 8 {
				break
			}
		}
	}
	return b.String()
}

// validateGitBranchName 依据 git check-ref-format 核心规则校验分支名安全性，
// 防止控制字符、路径穿越段（..）、标志位注入（前导 -）及非法符号混入 Git 命令参数。
func validateGitBranchName(branch string) error {
	if branch == "" || len(branch) > 128 {
		return fmt.Errorf("%w: git branch name %q must be 1..128 bytes", contracts.ErrInvalidArgument, branch)
	}
	if strings.HasPrefix(branch, "-") || strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") || strings.HasSuffix(branch, ".") || strings.HasSuffix(branch, ".lock") {
		return fmt.Errorf("%w: git branch name %q has invalid prefix or suffix", contracts.ErrInvalidArgument, branch)
	}
	if strings.Contains(branch, "..") || strings.Contains(branch, "//") || strings.Contains(branch, "@{") || branch == "@" {
		return fmt.Errorf("%w: git branch name %q contains forbidden sequence", contracts.ErrInvalidArgument, branch)
	}
	for _, r := range branch {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("%w: git branch name %q contains whitespace or control character", contracts.ErrInvalidArgument, branch)
		}
		switch r {
		case '~', '^', ':', '?', '*', '[', '\\':
			return fmt.Errorf("%w: git branch name %q contains forbidden character %q", contracts.ErrInvalidArgument, branch, r)
		}
	}
	for _, seg := range strings.Split(branch, "/") {
		if seg == "" || strings.HasPrefix(seg, ".") || strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, ".lock") {
			return fmt.Errorf("%w: git branch name %q contains invalid path segment %q", contracts.ErrInvalidArgument, branch, seg)
		}
	}
	return nil
}

func suggestedMountAlias(parentMount *contracts.ProjectMountRecord, repo *contracts.RegisteredRepoRecord, originPath string) string {
	if parentMount != nil && strings.TrimSpace(parentMount.MountAlias) != "" {
		return parentMount.MountAlias
	}
	if repo != nil && strings.TrimSpace(repo.DisplayName) != "" {
		return repo.DisplayName
	}
	return fallbackRepoDisplayName(originPath)
}

func buildSyncProjectIDs(parentProjectID, subProjectID string) []string {
	return utility.UniqueTrimmed(parentProjectID, subProjectID)
}

func normalizeRepoOriginKey(repo *contracts.RegisteredRepoRecord) string {
	if repo == nil {
		return ""
	}
	if key := NormalizePathKey(repo.OriginRootPath); key != "" {
		return key
	}
	return strings.TrimSpace(repo.NormalizedPathKey)
}

func findActiveRepoMount(mounts []*contracts.ProjectMountRecord, repoID, originNormKey, originPath string) *contracts.ProjectMountRecord {
	for _, m := range mounts {
		if m == nil || m.Status != contracts.MountStatusActive {
			continue
		}
		if mountMatchesRepo(m, repoID, originNormKey, originPath) {
			return m
		}
	}
	return nil
}

func filterMountsByRepo(mounts []*contracts.ProjectMountRecord, repoID, originNormKey, originPath string) []*contracts.ProjectMountRecord {
	var matched []*contracts.ProjectMountRecord
	for _, m := range mounts {
		if m == nil || m.Status == contracts.MountStatusDetached {
			continue
		}
		if mountMatchesRepo(m, repoID, originNormKey, originPath) {
			matched = append(matched, m)
		}
	}
	return matched
}

func mountMatchesRepo(m *contracts.ProjectMountRecord, repoID, originNormKey, originPath string) bool {
	if m == nil || m.IsTempClone() {
		return false
	}
	if repoID != "" && strings.TrimSpace(m.RepoID) == repoID {
		return true
	}
	if originNormKey != "" && strings.TrimSpace(m.OriginRootPath) != "" {
		if NormalizePathKey(m.OriginRootPath) == originNormKey {
			return true
		}
	}
	if originPath != "" && strings.TrimSpace(m.OriginRootPath) != "" {
		if mInfo, mErr := os.Stat(filepath.Clean(m.OriginRootPath)); mErr == nil {
			if oInfo, oErr := os.Stat(filepath.Clean(originPath)); oErr == nil && os.SameFile(mInfo, oInfo) {
				return true
			}
		}
	}
	return false
}

func wrapPreconditionErr(err error, contextMsg string) error {
	if errors.Is(err, contracts.ErrPreconditionFailed) {
		return fmt.Errorf("%s: %w", contextMsg, err)
	}
	return fmt.Errorf("%w: %s: %w", contracts.ErrPreconditionFailed, contextMsg, err)
}

func isAlreadyDetachedErr(err error) bool {
	return errors.Is(err, contracts.ErrPreconditionFailed) && strings.Contains(strings.ToLower(err.Error()), "already detached")
}
