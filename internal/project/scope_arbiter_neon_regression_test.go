package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestScopeArbiter_SwitchWorktreeThreeWayMutuallyExclusive 验证 P0-2：
//   - 切换已有 Worktree（TargetWorktreePath 非空且未传 CreateBranch）绝不自动生成 ResolvedWorktreeBranch、
//     先走 verifyWorktreeBelongsToOrigin 核验归属，且绝不误走创建分支；
//   - 新建隔离 Worktree（CreateBranch）强制 verdor/sub-* 规范并拒绝与 TargetWorktreePath 混传；
//   - 回主仓（ResetToOrigin=true）明确走回切分支且绝不生成分支名。
func TestScopeArbiter_SwitchWorktreeThreeWayMutuallyExclusive(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store, WithMaxSubWorktreesPerRepo(2))

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoA"), "a.txt", "repo-a\n")
	outsideDir := initTestGitRepo(t, filepath.Join(env.reposBase, "OutsideRepo"), "o.txt", "outside\n")

	// 为 RepoA 创建一个真实的已有 Worktree。
	existingWT := filepath.Join(env.reposBase, "RepoA-existing-wt")
	cmd := exec.Command("git", "-C", repoA, "worktree", "add", "-b", "feat/existing-wt", existingWT)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git worktree add failed: %v\n%s", err, string(out))
	}

	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "RepoA"})
	if err != nil {
		t.Fatal(err)
	}
	parentProj, err := env.mgr.CreateProject(ctx, "Parent", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "Sub", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subMountID := subProj.Mounts[0].MountID

	// 1. 切换已有合法 Worktree：AutoAllow 且 ResolvedWorktreeBranch 必须为空，且不走 CreateWorktree。
	decExisting, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID:    parentProj.Project.ProjectID,
		SubSessionID:       "sess_sub_existing",
		SubProjectID:       subProj.Project.ProjectID,
		Action:             contracts.MountRevisionActionSwitchWorktree,
		MountID:            subMountID,
		TargetWorktreePath: existingWT,
	})
	if err != nil || decExisting == nil || decExisting.Kind != contracts.ScopeDecisionAutoAllow {
		t.Fatalf("EvaluateSubSessionMount(existing wt) = (%+v, %v), want AutoAllow", decExisting, err)
	}
	if decExisting.ResolvedWorktreeBranch != "" {
		t.Fatalf("existing worktree switch must not synthesize ResolvedWorktreeBranch, got %q", decExisting.ResolvedWorktreeBranch)
	}

	// 实际执行切换已有 Worktree，验证目标切往 existingWT 而非新建分支。
	_, switchedMount, err := arbiter.SwitchSubSessionWorktree(ctx, contracts.SubSessionSwitchWorktreeRequest{
		ParentProjectID:    parentProj.Project.ProjectID,
		SubSessionID:       "sess_sub_existing",
		SubProjectID:       subProj.Project.ProjectID,
		MountID:            subMountID,
		TargetWorktreePath: existingWT,
		Force:              true,
	})
	if err != nil {
		t.Fatalf("SwitchSubSessionWorktree(existing) failed: %v", err)
	}
	if NormalizePathKey(switchedMount.ActiveTargetPath) != NormalizePathKey(existingWT) || switchedMount.ActiveWorktreeBranch != "feat/existing-wt" {
		t.Fatalf("expected switched to existing wt %q (feat/existing-wt), got target=%q branch=%q", existingWT, switchedMount.ActiveTargetPath, switchedMount.ActiveWorktreeBranch)
	}

	// 2. 传入不属于该仓的外部目录作为 TargetWorktreePath：verifyWorktreeBelongsToOrigin 必须拒绝。
	decForeign, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID:    parentProj.Project.ProjectID,
		SubSessionID:       "sess_sub_existing",
		SubProjectID:       subProj.Project.ProjectID,
		Action:             contracts.MountRevisionActionSwitchWorktree,
		MountID:            subMountID,
		TargetWorktreePath: outsideDir,
	})
	if !errors.Is(err, os.ErrPermission) || decForeign == nil || decForeign.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("EvaluateSubSessionMount(foreign dir) = (%+v, %v), want Denied + os.ErrPermission", decForeign, err)
	}

	// 3. 互斥参数校验：同时传 CreateBranch 与 TargetWorktreePath 必须返回 ErrInvalidArgument。
	if _, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID:    parentProj.Project.ProjectID,
		SubSessionID:       "sess_sub_existing",
		SubProjectID:       subProj.Project.ProjectID,
		Action:             contracts.MountRevisionActionSwitchWorktree,
		MountID:            subMountID,
		TargetWorktreePath: existingWT,
		CreateBranch:       "verdor/sub-conflict",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for mutually exclusive CreateBranch+TargetWorktreePath, got %v", err)
	}

	// 4. 非 verdor/sub-* 分支名在子会话新建 Worktree 时必须拒绝。
	if _, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_sub_existing",
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionSwitchWorktree,
		MountID:         subMountID,
		CreateBranch:    "feat/not-sub-prefix",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for non verdor/sub-* branch, got %v", err)
	}

	// 5. 回主仓（ResetToOrigin=true）：AutoAllow 且 ResolvedWorktreeBranch 必须为空，切换后回到原仓。
	decReset, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_sub_existing",
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionSwitchWorktree,
		MountID:         subMountID,
		ResetToOrigin:   true,
	})
	if err != nil || decReset == nil || decReset.Kind != contracts.ScopeDecisionAutoAllow || decReset.ResolvedWorktreeBranch != "" {
		t.Fatalf("EvaluateSubSessionMount(reset) = (%+v, %v), want AutoAllow with empty branch", decReset, err)
	}
	_, resetMount, err := arbiter.SwitchSubSessionWorktree(ctx, contracts.SubSessionSwitchWorktreeRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_sub_existing",
		SubProjectID:    subProj.Project.ProjectID,
		MountID:         subMountID,
		ResetToOrigin:   true,
		Force:           true,
	})
	if err != nil || resetMount.IsWorktree || NormalizePathKey(resetMount.ActiveTargetPath) != NormalizePathKey(repoA) {
		t.Fatalf("SwitchSubSessionWorktree(reset) = (%+v, %v), want origin repo", resetMount, err)
	}
}

// TestScopeArbiter_ConcurrentAttachAndCascadeDetach_PreservesSubsetInvariant 验证 P0-4：
// 同一父作用域下并发执行父级联卸载与免审批子挂载（AttachSubSessionMountInScope），
// 绝不出现「父已卸载但子仍持有」破坏 ActiveRepos(Sub) ⊆ ActiveRepos(Parent) 的状态。
func TestScopeArbiter_ConcurrentAttachAndCascadeDetach_PreservesSubsetInvariant(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "RaceRepoA"), "a.txt", "a\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "RaceRepoA"})
	if err != nil {
		t.Fatal(err)
	}

	for iter := 0; iter < 15; iter++ {
		parentProj, err := env.mgr.CreateProject(ctx, fmt.Sprintf("Parent-%d", iter), []string{regA.RepoID})
		if err != nil {
			t.Fatal(err)
		}
		subProj, err := env.mgr.CreateProject(ctx, fmt.Sprintf("Sub-%d", iter), nil)
		if err != nil {
			t.Fatal(err)
		}

		startCh := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			<-startCh
			_, _, _, _ = arbiter.AttachSubSessionMountInScope(ctx, contracts.SubSessionAttachInScopeRequest{
				ParentProjectID: parentProj.Project.ProjectID,
				SubSessionID:    fmt.Sprintf("sess_sub_%d", iter),
				SubProjectID:    subProj.Project.ProjectID,
				RepoID:          regA.RepoID,
			})
		}()

		go func() {
			defer wg.Done()
			<-startCh
			_, _ = arbiter.CascadeDetachFromChildren(ctx, parentProj.Project.ProjectID, []string{subProj.Project.ProjectID}, regA.RepoID, true)
		}()

		close(startCh)
		wg.Wait()

		pDetails, err := env.mgr.GetProject(ctx, parentProj.Project.ProjectID)
		if err != nil {
			t.Fatal(err)
		}
		sDetails, err := env.mgr.GetProject(ctx, subProj.Project.ProjectID)
		if err != nil {
			t.Fatal(err)
		}
		parentHasA := len(pDetails.Mounts) > 0
		subHasA := len(sDetails.Mounts) > 0
		if subHasA && !parentHasA {
			t.Fatalf("iter %d violated Sub ⊆ Parent invariant: parentMounts=%d subMounts=%d", iter, len(pDetails.Mounts), len(sDetails.Mounts))
		}
	}
}

// TestScopeArbiter_ExecuteSyncExpand_RollbackWithCanceledContext 验证 P0-5：
// 即使请求 ctx 在子挂载失败时已被取消，ExecuteSyncExpand 仍通过独立有时限上下文完整回滚新建的父挂载。
func TestScopeArbiter_ExecuteSyncExpand_RollbackWithCanceledContext(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	reqCtx, cancelReq := context.WithCancel(ctx)
	arbiter := NewScopeArbiter(env.mgr, env.store, withBeforeSubAttachHook(func(_ context.Context, _ contracts.SyncExpandRequest, _ *contracts.ProjectMountRecord) error {
		// 模拟父挂载成功瞬间请求 ctx 被取消且子挂载失败。
		cancelReq()
		return errors.New("injected sub attach failure after cancel")
	}))

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "RbRepoA"), "a.txt", "a\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "RbRepoA"})
	if err != nil {
		t.Fatal(err)
	}
	parentProj, err := env.mgr.CreateProject(ctx, "ParentEmpty", nil)
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "SubEmpty", nil)
	if err != nil {
		t.Fatal(err)
	}

	_, err = arbiter.ExecuteSyncExpand(reqCtx, contracts.SyncExpandRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		RepoID:          regA.RepoID,
	})
	if err == nil {
		t.Fatalf("expected ExecuteSyncExpand error")
	}

	pDetails, err := env.mgr.GetProject(ctx, parentProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pDetails.Mounts) != 0 {
		t.Fatalf("parent newly attached mount must be rolled back even when request ctx was canceled, got %+v", pDetails.Mounts)
	}
}

// TestScopeArbiter_CascadeDetach_LegacyEmptyRepoIDAndUnregisterGuard 验证 P0-7 与 P0-8：
//   - 旧单仓父挂载（RepoID == ""）通过传入 OriginRootPath 也能 100% 级联摘除持有同一仓的子挂载；
//   - UnregisterRepo 在存在未归档项目活跃挂载时返回 ErrPreconditionFailed，摘除后成功。
func TestScopeArbiter_CascadeDetach_LegacyEmptyRepoIDAndUnregisterGuard(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store)

	repoDir := initTestGitRepo(t, filepath.Join(env.reposBase, "LegacyRepo"), "l.txt", "legacy\n")

	// 1. 先以未登记目录包装成旧单仓父项目（mount.RepoID == ""）。
	legacyParent, err := env.mgr.EnsureLegacyWorkspaceProject(ctx, repoDir, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(legacyParent.Mounts) != 1 || legacyParent.Mounts[0].RepoID != "" {
		t.Fatalf("expected legacy parent mount with empty RepoID, got %+v", legacyParent.Mounts)
	}

	// 2. 随后登记该仓，并建一个子项目挂载同一仓库。
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "LegacyRepo"})
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "SubHoldingLegacyRepo", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}

	// 3. P0-8：仍有未归档项目活跃挂载该仓时，UnregisterRepo 必须返回 ErrPreconditionFailed。
	if removed, err := env.mgr.UnregisterRepo(ctx, reg.RepoID); !errors.Is(err, contracts.ErrPreconditionFailed) || removed {
		t.Fatalf("UnregisterRepo with active mounts = (%v, %v), want (false, ErrPreconditionFailed)", removed, err)
	}

	// 4. P0-7：旧单仓父挂载卸载（通过 OriginRootPath 触发级联）必须先摘子再摘父。
	res, err := arbiter.CascadeDetachFromChildren(ctx, legacyParent.Project.ProjectID, []string{subProj.Project.ProjectID}, repoDir, true)
	if err != nil {
		t.Fatalf("CascadeDetachFromChildren(legacy origin path) failed: %v", err)
	}
	if !res.ParentDetached || len(res.DetachedChildProjectIDs) != 1 || res.DetachedChildProjectIDs[0] != subProj.Project.ProjectID {
		t.Fatalf("unexpected cascade result for legacy repo: %+v", res)
	}
	subAfter, err := env.mgr.GetProject(ctx, subProj.Project.ProjectID)
	if err != nil || len(subAfter.Mounts) != 0 {
		t.Fatalf("expected child mount detached, got (%+v, %v)", subAfter, err)
	}

	// 5. 全部活跃挂载摘除后，UnregisterRepo 放行成功。
	if removed, err := env.mgr.UnregisterRepo(ctx, reg.RepoID); err != nil || !removed {
		t.Fatalf("UnregisterRepo after detaching all mounts = (%v, %v), want (true, nil)", removed, err)
	}
}

// TestManager_EnsureLegacyWorkspaceProject_ExcludesSubSessionProjects 验证 P0-9：
// 当已存在绑定给 SubSession（subsession_depth > 0）的单挂载虚拟项目时，
// EnsureLegacyWorkspaceProject 绝不误复用该子项目，而是为父会话新建独立项目。
func TestManager_EnsureLegacyWorkspaceProject_ExcludesSubSessionProjects(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoDir := initTestGitRepo(t, filepath.Join(env.reposBase, "SharedLegacyRepo"), "s.txt", "shared\n")
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "SharedLegacyRepo"})
	if err != nil {
		t.Fatal(err)
	}

	// 创建单挂载子项目并绑定到 depth=1 子会话。
	subProj, err := env.mgr.CreateProject(ctx, "SubSingleProj", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	if err := env.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sess_legacy_top",
		Title:           "LegacyTop",
		WorkspaceRoot:   repoDir,
		EffectiveCWD:    repoDir,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs:   now,
		UpdatedUnixMs:   now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sess_child_1",
		ProjectID:       subProj.Project.ProjectID,
		ParentSessionID: "sess_legacy_top",
		SubSessionDepth: 1,
		SubSessionState: contracts.SubSessionStateRunning,
		Title:           "Child1",
		WorkspaceRoot:   repoDir,
		EffectiveCWD:    subProj.Project.ProjectionDir,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs:   now + 1,
		UpdatedUnixMs:   now + 1,
	}); err != nil {
		t.Fatal(err)
	}

	wrappedParent, err := env.mgr.EnsureLegacyWorkspaceProject(ctx, repoDir, "", "")
	if err != nil {
		t.Fatalf("EnsureLegacyWorkspaceProject failed: %v", err)
	}
	if wrappedParent.Project.ProjectID == subProj.Project.ProjectID {
		t.Fatalf("EnsureLegacyWorkspaceProject must NOT reuse subsession project %q", subProj.Project.ProjectID)
	}
}

// TestScopeArbiter_ConcurrentSwitchSubSessionWorktree_EnforcesPerRepoLimit 验证 P1-3：
// 并发请求新建 verdor/sub-* 隔离 Worktree 时，按仓锁严格守住单仓 Worktree 数量上限。
func TestScopeArbiter_ConcurrentSwitchSubSessionWorktree_EnforcesPerRepoLimit(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	const limit = 2
	arbiter := NewScopeArbiter(env.mgr, env.store, WithMaxSubWorktreesPerRepo(limit))

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "LimitRepoA"), "a.txt", "limit\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "LimitRepoA"})
	if err != nil {
		t.Fatal(err)
	}
	parentProj, err := env.mgr.CreateProject(ctx, "ParentLimit", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}

	const workers = 5
	subProjects := make([]*contracts.ProjectDetails, workers)
	for i := 0; i < workers; i++ {
		sp, err := env.mgr.CreateProject(ctx, fmt.Sprintf("SubLimit-%d", i), []string{regA.RepoID})
		if err != nil {
			t.Fatal(err)
		}
		subProjects[i] = sp
	}

	startCh := make(chan struct{})
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		succeeded int
		exhausted int
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			_, _, swErr := arbiter.SwitchSubSessionWorktree(ctx, contracts.SubSessionSwitchWorktreeRequest{
				ParentProjectID: parentProj.Project.ProjectID,
				SubSessionID:    fmt.Sprintf("sess_wt_%d", idx),
				SubProjectID:    subProjects[idx].Project.ProjectID,
				MountID:         subProjects[idx].Mounts[0].MountID,
				CreateBranch:    fmt.Sprintf("verdor/sub-conc%d", idx),
				Force:           true,
			})
			mu.Lock()
			defer mu.Unlock()
			if swErr == nil {
				succeeded++
			} else if errors.Is(swErr, ErrResourceExhausted) || status.Code(swErr) == codes.ResourceExhausted {
				exhausted++
			} else {
				t.Errorf("worker %d unexpected error: %v", idx, swErr)
			}
		}(i)
	}
	close(startCh)
	wg.Wait()

	if succeeded != limit || exhausted != workers-limit {
		t.Fatalf("concurrent SwitchSubSessionWorktree: succeeded=%d exhausted=%d, want succeeded=%d exhausted=%d", succeeded, exhausted, limit, workers-limit)
	}
}
