package project

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 作用域裁决：0 挂载、白名单硬红线、父范围默许与存量单仓兼容
// ==============================

// TestScopeArbiter_EmptySubProjectAndWhitelistGuard 验证 0 挂载子项目与未登记/伪造路径越权：
// 未命中 registered_repos 白名单或物理目录缺失时一律返回 ScopeDecisionDenied 并包裹 os.ErrPermission，
// 绝不生成越界审批决策。
func TestScopeArbiter_EmptySubProjectAndWhitelistGuard(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoA"), "a.txt", "repo-a\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoA,
		DisplayName:    "RepoA",
	})
	if err != nil {
		t.Fatalf("RegisterRepo(repoA) failed: %v", err)
	}

	parentProj, err := env.mgr.CreateProject(ctx, "Parent", []string{regA.RepoID})
	if err != nil {
		t.Fatalf("CreateProject(parent) failed: %v", err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "Sub-Empty", nil)
	if err != nil {
		t.Fatalf("CreateProject(sub) failed: %v", err)
	}
	if subProj.Project.LayoutMode != contracts.ProjectLayoutEmpty || len(subProj.Mounts) != 0 {
		t.Fatalf("expected 0-mount empty subproject, got layout=%q mounts=%d", subProj.Project.LayoutMode, len(subProj.Mounts))
	}

	// 1. 伪造/未登记 repo_id：必须 Denied + os.ErrPermission。
	dec, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentSessionID: "sess_parent_1",
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_sub_1",
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionAttach,
		RepoID:          "repo_unregistered_forged",
	})
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("EvaluateSubSessionMount(unregistered) err = %v, want os.ErrPermission", err)
	}
	if dec == nil || dec.Kind != contracts.ScopeDecisionDenied || dec.ExpandsParentScope {
		t.Fatalf("unexpected decision for unregistered repo: %+v", dec)
	}

	// 2. 空 repo_id：同样 Denied + os.ErrPermission。
	dec, err = arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionAttach,
		RepoID:          "",
	})
	if !errors.Is(err, os.ErrPermission) || dec == nil || dec.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("EvaluateSubSessionMount(empty repo_id) = (%+v, %v), want Denied + os.ErrPermission", dec, err)
	}

	// 3. 已登记但物理目录事后被移除：同样 Denied + os.ErrPermission。
	vanishedDir := filepath.Join(env.reposBase, "VanishedRepo")
	if err := os.MkdirAll(vanishedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	regVanished, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: vanishedDir,
		DisplayName:    "Vanished",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(vanishedDir); err != nil {
		t.Fatal(err)
	}
	dec, err = arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionAttach,
		RepoID:          regVanished.RepoID,
	})
	if !errors.Is(err, os.ErrPermission) || dec == nil || dec.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("EvaluateSubSessionMount(missing physical dir) = (%+v, %v), want Denied + os.ErrPermission", dec, err)
	}
}

// TestScopeArbiter_ParentScopeAutoAllowAndOutOfScopeApproval 验证父 ActiveRepos 范围内 attach 默许直通，
// 以及已登记但未在父挂载的仓库返回 ScopeDecisionNeedsApproval（携带 SyncProjectIDs 与 ExpandsParentScope=true）。
func TestScopeArbiter_ParentScopeAutoAllowAndOutOfScopeApproval(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoA"), "a.txt", "a\n")
	repoB := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoB"), "b.txt", "b\n")
	repoC := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoC"), "c.txt", "c\n")

	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "RepoA"})
	if err != nil {
		t.Fatal(err)
	}
	regB, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoB, DisplayName: "RepoB"})
	if err != nil {
		t.Fatal(err)
	}
	regC, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoC, DisplayName: "RepoC"})
	if err != nil {
		t.Fatal(err)
	}

	parentProj, err := env.mgr.CreateProject(ctx, "Parent-AB", []string{regA.RepoID, regB.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "Sub-0", nil)
	if err != nil {
		t.Fatal(err)
	}

	// 1. RepoA 位于父 ActiveRepos 内 -> ScopeDecisionAutoAllow。
	decA, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentSessionID: "sess_parent",
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_sub_alpha123",
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionAttach,
		RepoID:          regA.RepoID,
	})
	if err != nil {
		t.Fatalf("EvaluateSubSessionMount(RepoA) err = %v", err)
	}
	if decA.Kind != contracts.ScopeDecisionAutoAllow || decA.RepoID != regA.RepoID || decA.MountAlias != "RepoA" || decA.ExpandsParentScope {
		t.Fatalf("unexpected AutoAllow decision: %+v", decA)
	}

	// 2. RepoC 已登记但不在父 ActiveRepos 内 -> ScopeDecisionNeedsApproval + SyncProjectIDs=[parent, sub]。
	decC, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentSessionID: "sess_parent",
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_sub_alpha123",
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionAttach,
		RepoID:          regC.RepoID,
	})
	if err != nil {
		t.Fatalf("EvaluateSubSessionMount(RepoC) err = %v", err)
	}
	wantSyncIDs := []string{parentProj.Project.ProjectID, subProj.Project.ProjectID}
	if decC.Kind != contracts.ScopeDecisionNeedsApproval ||
		!decC.ExpandsParentScope ||
		decC.RepoID != regC.RepoID ||
		decC.MountAlias != "RepoC" ||
		!reflect.DeepEqual(decC.SyncProjectIDs, wantSyncIDs) {
		t.Fatalf("unexpected NeedsApproval decision: %+v, want syncIDs=%v", decC, wantSyncIDs)
	}

	// 3. 若父挂载处于 missing 状态，不算父 ActiveRepos -> 仍须走 NeedsApproval。
	if err := env.store.UpdateProjectMountStatus(ctx, parentProj.Mounts[1].MountID, contracts.MountStatusMissing); err != nil {
		t.Fatal(err)
	}
	decB, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionAttach,
		RepoID:          regB.RepoID,
	})
	if err != nil {
		t.Fatalf("EvaluateSubSessionMount(missing parent mount) err = %v", err)
	}
	if decB.Kind != contracts.ScopeDecisionNeedsApproval || !decB.ExpandsParentScope {
		t.Fatalf("missing parent mount must NOT auto-allow, got %+v", decB)
	}
}

// TestScopeArbiter_LegacySingleRepoParentCompat 验证存量单仓父会话（ParentProjectID=="" + ParentWorkspaceRoot）
// 范围内默许放行，越界仓库走 NeedsApproval 且过滤空 ParentProjectID。
func TestScopeArbiter_LegacySingleRepoParentCompat(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store)

	repoLegacy := initTestGitRepo(t, filepath.Join(env.reposBase, "LegacyRepo"), "main.go", "package main\n")
	repoOther := initTestGitRepo(t, filepath.Join(env.reposBase, "OtherRepo"), "other.go", "package other\n")

	regLegacy, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoLegacy, DisplayName: "LegacyRepo"})
	if err != nil {
		t.Fatal(err)
	}
	regOther, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoOther, DisplayName: "OtherRepo"})
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "Sub-Legacy", nil)
	if err != nil {
		t.Fatal(err)
	}

	// 1. 命中存量父单仓 -> AutoAllow。
	decIn, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentSessionID:     "sess_legacy_parent",
		ParentProjectID:     "",
		ParentWorkspaceRoot: repoLegacy,
		SubSessionID:        "sess_sub_legacy1",
		SubProjectID:        subProj.Project.ProjectID,
		Action:              contracts.MountRevisionActionAttach,
		RepoID:              regLegacy.RepoID,
	})
	if err != nil {
		t.Fatalf("EvaluateSubSessionMount(legacy in-scope) err = %v", err)
	}
	if decIn.Kind != contracts.ScopeDecisionAutoAllow || decIn.RepoID != regLegacy.RepoID || decIn.ExpandsParentScope {
		t.Fatalf("unexpected legacy AutoAllow decision: %+v", decIn)
	}

	// 2. 越界已登记仓库 -> NeedsApproval，SyncProjectIDs 仅保留非空的 subProjectID。
	decOut, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentSessionID:     "sess_legacy_parent",
		ParentProjectID:     "",
		ParentWorkspaceRoot: repoLegacy,
		SubSessionID:        "sess_sub_legacy1",
		SubProjectID:        subProj.Project.ProjectID,
		Action:              contracts.MountRevisionActionAttach,
		RepoID:              regOther.RepoID,
	})
	if err != nil {
		t.Fatalf("EvaluateSubSessionMount(legacy out-of-scope) err = %v", err)
	}
	wantSync := []string{subProj.Project.ProjectID}
	if decOut.Kind != contracts.ScopeDecisionNeedsApproval || !decOut.ExpandsParentScope || !reflect.DeepEqual(decOut.SyncProjectIDs, wantSync) {
		t.Fatalf("unexpected legacy NeedsApproval decision: %+v, want sync=%v", decOut, wantSync)
	}
}

// ==============================
// 隔离 Worktree 默许、单仓软上限与防偷换测试
// ==============================

// TestScopeArbiter_SwitchWorktreeAutoAllowAndLimit 验证已授权仓库的 switch_worktree 自动收敛受控分支名
// verdor/sub-<short_id> 并默许放行；达到单仓软上限时返回 ErrResourceExhausted（gRPC ResourceExhausted）；
// 对父未挂载仓或次级 repo_id 偷换严格拒绝。
func TestScopeArbiter_SwitchWorktreeAutoAllowAndLimit(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store, WithMaxSubWorktreesPerRepo(2))

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoWT"), "wt.txt", "base\n")
	repoB := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoOutside"), "b.txt", "b\n")

	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "RepoWT"})
	if err != nil {
		t.Fatal(err)
	}
	regB, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoB, DisplayName: "RepoOutside"})
	if err != nil {
		t.Fatal(err)
	}

	parentProj, err := env.mgr.CreateProject(ctx, "ParentWT", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subProj1, err := env.mgr.CreateProject(ctx, "SubWT-1", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subProj2, err := env.mgr.CreateProject(ctx, "SubWT-2", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subProj3, err := env.mgr.CreateProject(ctx, "SubWT-3", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}

	// 1. CreateBranch 为空时，自动生成受控分支名 verdor/sub-<short_id> 并默许放行。
	dec1, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_a1b2c3d4e5f6",
		SubProjectID:    subProj1.Project.ProjectID,
		Action:          contracts.MountRevisionActionSwitchWorktree,
		MountID:         subProj1.Mounts[0].MountID,
	})
	if err != nil {
		t.Fatalf("EvaluateSubSessionMount(switch_worktree #1) err = %v", err)
	}
	if dec1.Kind != contracts.ScopeDecisionAutoAllow || dec1.ResolvedWorktreeBranch != "verdor/sub-a1b2c3d4" || dec1.RepoID != regA.RepoID {
		t.Fatalf("unexpected switch_worktree #1 decision: %+v", dec1)
	}

	// 真实创建第 1 个与第 2 个隔离 Worktree，填满软上限 2。
	if _, _, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:    subProj1.Project.ProjectID,
		MountID:      subProj1.Mounts[0].MountID,
		CreateBranch: dec1.ResolvedWorktreeBranch,
	}); err != nil {
		t.Fatalf("SwitchMountWorktree #1 failed: %v", err)
	}
	if _, _, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:    subProj2.Project.ProjectID,
		MountID:      subProj2.Mounts[0].MountID,
		CreateBranch: "verdor/sub-22222222",
	}); err != nil {
		t.Fatalf("SwitchMountWorktree #2 failed: %v", err)
	}

	// 2. 第 3 个子会话申请新隔离 Worktree -> 超过软上限 2，必须返回 ErrResourceExhausted 与 gRPC ResourceExhausted。
	dec3, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_33333333ffff",
		SubProjectID:    subProj3.Project.ProjectID,
		Action:          contracts.MountRevisionActionSwitchWorktree,
		MountID:         subProj3.Mounts[0].MountID,
	})
	if !errors.Is(err, ErrResourceExhausted) {
		t.Fatalf("EvaluateSubSessionMount(over limit) err = %v, want ErrResourceExhausted", err)
	}
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("status.Code(err) = %v, want ResourceExhausted", status.Code(err))
	}
	if dec3 == nil || dec3.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("expected ScopeDecisionDenied on over limit, got %+v", dec3)
	}

	// 3. 非法 Git 分支名拦截。
	if decBad, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_bad",
		SubProjectID:    subProj3.Project.ProjectID,
		Action:          contracts.MountRevisionActionSwitchWorktree,
		MountID:         subProj3.Mounts[0].MountID,
		CreateBranch:    "../evil-branch",
	}); !errors.Is(err, contracts.ErrInvalidArgument) || decBad == nil || decBad.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("invalid branch = (%+v, %v), want Denied + ErrInvalidArgument", decBad, err)
	}

	// 4. 对父未挂载的仓库执行 switch_worktree -> 必须拒绝（要求先 attach 走越界审批）。
	if decOut, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_out",
		SubProjectID:    subProj3.Project.ProjectID,
		Action:          contracts.MountRevisionActionSwitchWorktree,
		RepoID:          regB.RepoID,
	}); !errors.Is(err, os.ErrPermission) || decOut == nil || decOut.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("switch_worktree on parent-unmounted repo = (%+v, %v), want Denied + os.ErrPermission", decOut, err)
	}

	// 5. incidents/0002 防偷换：传入属于 RepoA 的 mount_id 但附带 RepoB 的 repo_id -> 必须拒绝。
	if decSpoof, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_spoof",
		SubProjectID:    subProj3.Project.ProjectID,
		Action:          contracts.MountRevisionActionSwitchWorktree,
		MountID:         subProj3.Mounts[0].MountID,
		RepoID:          regB.RepoID,
	}); !errors.Is(err, os.ErrPermission) || decSpoof == nil || decSpoof.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("switch_worktree repo spoof = (%+v, %v), want Denied + os.ErrPermission", decSpoof, err)
	}
}

// ==============================
// 原子父子同开（ExecuteSyncExpand）与失败补偿回滚测试
// ==============================

// TestScopeArbiter_ExecuteSyncExpand_SuccessIdempotentAndRollback 覆盖：
//   - 正常「先父后子」父子同开；
//   - 审批等待期间父已挂载时的幂等复用（ParentReused=true，不报 ErrAlreadyExists）；
//   - 子挂载失败时触发父挂载补偿回滚，验证父项目投影目录与活跃数据库挂载零残留。
func TestScopeArbiter_ExecuteSyncExpand_SuccessIdempotentAndRollback(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "SyncRepoA"), "a.txt", "repo-a\n")
	repoB := initTestGitRepo(t, filepath.Join(env.reposBase, "SyncRepoB"), "b.txt", "repo-b\n")
	repoC := initTestGitRepo(t, filepath.Join(env.reposBase, "SyncRepoC"), "c.txt", "repo-c\n")

	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "SyncRepoA"})
	if err != nil {
		t.Fatal(err)
	}
	regB, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoB, DisplayName: "SyncRepoB"})
	if err != nil {
		t.Fatal(err)
	}
	regC, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoC, DisplayName: "SyncRepoC"})
	if err != nil {
		t.Fatal(err)
	}

	parentProj, err := env.mgr.CreateProject(ctx, "ParentSync", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "SubSync", nil)
	if err != nil {
		t.Fatal(err)
	}

	arbiter := NewScopeArbiter(env.mgr, env.store)

	// 1. 正常父子同开 RepoB。
	res1, err := arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
		ParentSessionID: "sess_p",
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_s",
		SubProjectID:    subProj.Project.ProjectID,
		RepoID:          regB.RepoID,
	})
	if err != nil {
		t.Fatalf("ExecuteSyncExpand(RepoB) failed: %v", err)
	}
	if res1.ParentReused {
		t.Fatalf("expected ParentReused=false on fresh parent mount")
	}
	if res1.ParentMount == nil || res1.SubMount == nil {
		t.Fatalf("expected both ParentMount and SubMount populated: %+v", res1)
	}
	if res1.ParentDetails.Project.LayoutMode != contracts.ProjectLayoutMulti || res1.SubDetails.Project.LayoutMode != contracts.ProjectLayoutSingle {
		t.Fatalf("unexpected layouts after sync expand: parent=%q sub=%q", res1.ParentDetails.Project.LayoutMode, res1.SubDetails.Project.LayoutMode)
	}
	wantSynced := []string{parentProj.Project.ProjectID, subProj.Project.ProjectID}
	if !reflect.DeepEqual(res1.SyncedProjectIDs, wantSynced) {
		t.Fatalf("SyncedProjectIDs = %v, want %v", res1.SyncedProjectIDs, wantSynced)
	}
	assertFileContains(t, filepath.Join(parentProj.Project.ProjectionDir, res1.ParentMount.MountAlias, "b.txt"), "repo-b")
	assertFileContains(t, filepath.Join(subProj.Project.ProjectionDir, res1.SubMount.MountAlias, "b.txt"), "repo-b")

	// 2. 父已挂载 RepoA，执行同步扩权应幂等跳过父挂载仅补挂子项目，不报 AlreadyExists。
	res2, err := arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
		ParentSessionID: "sess_p",
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_s",
		SubProjectID:    subProj.Project.ProjectID,
		RepoID:          regA.RepoID,
	})
	if err != nil {
		t.Fatalf("ExecuteSyncExpand(RepoA idempotent parent) failed: %v", err)
	}
	if !res2.ParentReused {
		t.Fatalf("expected ParentReused=true when parent already mounted RepoA")
	}
	if res2.ParentMount.MountID != parentProj.Mounts[0].MountID {
		t.Fatalf("expected reused parent mount ID %q, got %q", parentProj.Mounts[0].MountID, res2.ParentMount.MountID)
	}
	if len(res2.ParentDetails.Mounts) != 2 || len(res2.SubDetails.Mounts) != 2 {
		t.Fatalf("expected parent=2 sub=2 mounts, got parent=%d sub=%d", len(res2.ParentDetails.Mounts), len(res2.SubDetails.Mounts))
	}

	// 3. 确定性注入子挂载前故障，验证父挂载 RepoC 立即补偿回滚（父投影目录与活跃挂载零残留）。
	injectedErr := errors.New("simulated subsession attach disk failure")
	var observedParentLinkDuringHook bool
	var createdParentAlias string
	rollbackArbiter := NewScopeArbiter(
		env.mgr,
		env.store,
		withBeforeSubAttachHook(func(_ context.Context, _ contracts.SyncExpandRequest, pMount *contracts.ProjectMountRecord) error {
			if pMount != nil {
				createdParentAlias = pMount.MountAlias
				if _, lErr := os.Lstat(filepath.Join(parentProj.Project.ProjectionDir, pMount.MountAlias)); lErr == nil {
					observedParentLinkDuringHook = true
				}
			}
			return injectedErr
		}),
	)

	_, err = rollbackArbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
		ParentSessionID: "sess_p",
		ParentProjectID: parentProj.Project.ProjectID,
		SubSessionID:    "sess_s",
		SubProjectID:    subProj.Project.ProjectID,
		RepoID:          regC.RepoID,
	})
	if !errors.Is(err, injectedErr) {
		t.Fatalf("ExecuteSyncExpand(rollback) err = %v, want %v", err, injectedErr)
	}
	if !observedParentLinkDuringHook || createdParentAlias == "" {
		t.Fatalf("expected parent mount to be created before sub attach hook fired")
	}

	// 验证父投影目录中 RepoC 软链已被补偿摘除（零残留）。
	if _, statErr := os.Lstat(filepath.Join(parentProj.Project.ProjectionDir, createdParentAlias)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected parent rollback to remove link %q, statErr=%v", createdParentAlias, statErr)
	}
	// 验证 DB 中父子项目的活跃挂载均不含 RepoC。
	parentAfter, err := env.mgr.GetProject(ctx, parentProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(parentAfter.Mounts) != 2 {
		t.Fatalf("parent active mounts after rollback = %d, want 2 (no RepoC residue)", len(parentAfter.Mounts))
	}
	for _, m := range parentAfter.Mounts {
		if m.RepoID == regC.RepoID {
			t.Fatalf("found unrolled-back RepoC mount in parent DB: %+v", m)
		}
	}
	subAfter, err := env.mgr.GetProject(ctx, subProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(subAfter.Mounts) != 2 {
		t.Fatalf("sub active mounts after rollback = %d, want 2", len(subAfter.Mounts))
	}
	// 验证原仓 RepoC 完好无损。
	assertFileContains(t, filepath.Join(repoC, "c.txt"), "repo-c")
}

// TestScopeArbiter_ExecuteSyncExpand_WithWorktreeRollback 验证在父子同开并附带 CreateBranch 时，
// 若隔离 Worktree 切换因超限失败，同时补偿摘除本次新建的子挂载与父挂载，确保双方零残留。
func TestScopeArbiter_ExecuteSyncExpand_WithWorktreeRollback(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoD := initTestGitRepo(t, filepath.Join(env.reposBase, "SyncWTRepo"), "d.txt", "repo-d\n")
	regD, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoD, DisplayName: "SyncWTRepo"})
	if err != nil {
		t.Fatal(err)
	}

	// 先占满单仓软上限 1。
	otherProj, err := env.mgr.CreateProject(ctx, "OtherSub", []string{regD.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:    otherProj.Project.ProjectID,
		MountID:      otherProj.Mounts[0].MountID,
		CreateBranch: "verdor/sub-existing1",
	}); err != nil {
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

	arbiter := NewScopeArbiter(env.mgr, env.store, WithMaxSubWorktreesPerRepo(1))
	_, err = arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		RepoID:          regD.RepoID,
		CreateBranch:    "verdor/sub-second2",
	})
	if !errors.Is(err, ErrResourceExhausted) {
		t.Fatalf("ExecuteSyncExpand(worktree over limit) err = %v, want ErrResourceExhausted", err)
	}

	// 验证父子双方均完全回滚至 empty 0 挂载状态。
	pAfter, err := env.mgr.GetProject(ctx, parentProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	sAfter, err := env.mgr.GetProject(ctx, subProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if pAfter.Project.LayoutMode != contracts.ProjectLayoutEmpty || len(pAfter.Mounts) != 0 {
		t.Fatalf("expected parent rolled back to empty, got layout=%q mounts=%d", pAfter.Project.LayoutMode, len(pAfter.Mounts))
	}
	if sAfter.Project.LayoutMode != contracts.ProjectLayoutEmpty || len(sAfter.Mounts) != 0 {
		t.Fatalf("expected sub rolled back to empty, got layout=%q mounts=%d", sAfter.Project.LayoutMode, len(sAfter.Mounts))
	}
}

// ==============================
// 级联卸载（先子后父 + 写锁防撕裂）与子会话独立卸载测试
// ==============================

// TestScopeArbiter_CascadeDetachWriteLockAndOrder 验证：
//   - force=false 时若任一持有该仓库的子项目存在活跃写锁，直接返回 ErrPreconditionFailed 且父子零变动；
//   - 解锁（空闲）或 force=true 时严格按「先子后父」顺序级联摘除目标仓库挂载，其他挂载与原仓文件完好无损。
func TestScopeArbiter_CascadeDetachWriteLockAndOrder(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	// 使用单调递增毫秒时钟以便精确断言「先子后父」卸载顺序。
	var clockTick atomic.Int64
	clockTick.Store(1700000000000)
	env.mgr.now = func() time.Time {
		return time.UnixMilli(clockTick.Add(100))
	}

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "CascadeA"), "a.txt", "cascade-a\n")
	repoB := initTestGitRepo(t, filepath.Join(env.reposBase, "CascadeB"), "b.txt", "cascade-b\n")

	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "CascadeA"})
	if err != nil {
		t.Fatal(err)
	}
	regB, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoB, DisplayName: "CascadeB"})
	if err != nil {
		t.Fatal(err)
	}

	parentProj, err := env.mgr.CreateProject(ctx, "ParentCascade", []string{regA.RepoID, regB.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	child1, err := env.mgr.CreateProject(ctx, "Child-1-AB", []string{regA.RepoID, regB.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	child2, err := env.mgr.CreateProject(ctx, "Child-2-A", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	child3, err := env.mgr.CreateProject(ctx, "Child-3-BOnly", []string{regB.RepoID})
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu             sync.Mutex
		lockedProjects = map[string]bool{child2.Project.ProjectID: true}
	)
	arbiter := NewScopeArbiter(
		env.mgr,
		env.store,
		WithWriteLockChecker(func(_ context.Context, projectID, repoID string) error {
			mu.Lock()
			defer mu.Unlock()
			if lockedProjects[projectID] && repoID == regA.RepoID {
				return fmt.Errorf("active turn writing %s", projectID)
			}
			return nil
		}),
	)

	children := []string{child1.Project.ProjectID, child2.Project.ProjectID, child3.Project.ProjectID}

	// 1. force=false 遇 child2 活跃写锁 -> 返回 ErrPreconditionFailed，且父与 child1/child2 均零变动！
	if _, err := arbiter.CascadeDetachFromChildren(ctx, parentProj.Project.ProjectID, children, regA.RepoID, false); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("CascadeDetachFromChildren(child locked) err = %v, want ErrPreconditionFailed", err)
	}
	for _, pid := range []string{parentProj.Project.ProjectID, child1.Project.ProjectID, child2.Project.ProjectID} {
		d, gErr := env.mgr.GetProject(ctx, pid)
		if gErr != nil {
			t.Fatal(gErr)
		}
		if findActiveRepoMount(d.Mounts, regA.RepoID, NormalizePathKey(repoA), repoA) == nil {
			t.Fatalf("project %q lost RepoA mount despite write lock rejection!", pid)
		}
	}

	// 2. 释放 child2 写锁后，force=false 正常按「先子后父」级联摘除 RepoA。
	mu.Lock()
	lockedProjects[child2.Project.ProjectID] = false
	mu.Unlock()

	res, err := arbiter.CascadeDetachFromChildren(ctx, parentProj.Project.ProjectID, children, regA.RepoID, false)
	if err != nil {
		t.Fatalf("CascadeDetachFromChildren(idle) failed: %v", err)
	}
	wantDetached := []string{child1.Project.ProjectID, child2.Project.ProjectID}
	if !reflect.DeepEqual(res.DetachedChildProjectIDs, wantDetached) {
		t.Fatalf("DetachedChildProjectIDs = %v, want %v", res.DetachedChildProjectIDs, wantDetached)
	}
	if res.ParentDetails.Project.LayoutMode != contracts.ProjectLayoutSingle || len(res.ParentDetails.Mounts) != 1 || res.ParentDetails.Mounts[0].RepoID != regB.RepoID {
		t.Fatalf("parent after cascade detach unexpected: %+v", res.ParentDetails)
	}

	// 校验子项目挂载状态：child1 仅剩 RepoB，child2 变为 empty，child3 不受影响仍保留 RepoB。
	c1After, err := env.mgr.GetProject(ctx, child1.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(c1After.Mounts) != 1 || c1After.Mounts[0].RepoID != regB.RepoID {
		t.Fatalf("child1 after cascade detach unexpected mounts: %+v", c1After.Mounts)
	}
	c2After, err := env.mgr.GetProject(ctx, child2.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if c2After.Project.LayoutMode != contracts.ProjectLayoutEmpty || len(c2After.Mounts) != 0 {
		t.Fatalf("child2 after cascade detach expected empty, got layout=%q mounts=%d", c2After.Project.LayoutMode, len(c2After.Mounts))
	}
	c3After, err := env.mgr.GetProject(ctx, child3.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(c3After.Mounts) != 1 || c3After.Mounts[0].RepoID != regB.RepoID {
		t.Fatalf("child3 should remain untouched with RepoB, got %+v", c3After.Mounts)
	}

	// 校验「先子后父」时间戳顺序：child1 & child2 的 RepoA detached_unix_ms 严格早于 parent。
	c1MountA, err := env.store.GetProjectMount(ctx, child1.Mounts[0].MountID)
	if err != nil {
		t.Fatal(err)
	}
	c2MountA, err := env.store.GetProjectMount(ctx, child2.Mounts[0].MountID)
	if err != nil {
		t.Fatal(err)
	}
	pMountA, err := env.store.GetProjectMount(ctx, parentProj.Mounts[0].MountID)
	if err != nil {
		t.Fatal(err)
	}
	if c1MountA.DetachedUnixMs == 0 || c2MountA.DetachedUnixMs == 0 || pMountA.DetachedUnixMs == 0 {
		t.Fatalf("expected non-zero detached timestamps: c1=%d c2=%d parent=%d", c1MountA.DetachedUnixMs, c2MountA.DetachedUnixMs, pMountA.DetachedUnixMs)
	}
	if !(c1MountA.DetachedUnixMs < c2MountA.DetachedUnixMs && c2MountA.DetachedUnixMs < pMountA.DetachedUnixMs) {
		t.Fatalf("expected child-before-parent detach order, got c1=%d c2=%d parent=%d", c1MountA.DetachedUnixMs, c2MountA.DetachedUnixMs, pMountA.DetachedUnixMs)
	}

	// 3. force=true 强制覆盖活跃写锁，级联摘除 RepoB。
	mu.Lock()
	lockedProjects[child1.Project.ProjectID] = true
	mu.Unlock()
	arbiterB := NewScopeArbiter(
		env.mgr,
		env.store,
		WithWriteLockChecker(func(_ context.Context, projectID, repoID string) error {
			if projectID == child1.Project.ProjectID && repoID == regB.RepoID {
				return errors.New("busy writing RepoB")
			}
			return nil
		}),
	)
	resB, err := arbiterB.CascadeDetachFromChildren(ctx, parentProj.Project.ProjectID, children, regB.RepoID, true)
	if err != nil {
		t.Fatalf("CascadeDetachFromChildren(force=true) failed: %v", err)
	}
	wantDetachedB := []string{child1.Project.ProjectID, child3.Project.ProjectID}
	if !reflect.DeepEqual(resB.DetachedChildProjectIDs, wantDetachedB) {
		t.Fatalf("DetachedChildProjectIDs(RepoB) = %v, want %v", resB.DetachedChildProjectIDs, wantDetachedB)
	}
	if resB.ParentDetails.Project.LayoutMode != contracts.ProjectLayoutEmpty || len(resB.ParentDetails.Mounts) != 0 {
		t.Fatalf("parent after force detach RepoB expected empty, got %+v", resB.ParentDetails)
	}

	// 验证原仓文件 100% 完好无损。
	assertFileContains(t, filepath.Join(repoA, "a.txt"), "cascade-a")
	assertFileContains(t, filepath.Join(repoB, "b.txt"), "cascade-b")
}

// TestScopeArbiter_SubSessionDetachAutoAllowDoesNotAffectParent 验证子会话卸载自身挂载直接返回 AutoAllow，
// 执行摘除后绝不反向卸载父会话，且子会话无权评估卸载父项目或其他项目的挂载。
func TestScopeArbiter_SubSessionDetachAutoAllowDoesNotAffectParent(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "DetachSoloA"), "a.txt", "solo-a\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "DetachSoloA"})
	if err != nil {
		t.Fatal(err)
	}

	parentProj, err := env.mgr.CreateProject(ctx, "ParentSolo", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "SubSolo", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}

	// 1. 子会话卸载自身挂载 -> AutoAllow 且 ExpandsParentScope=false。
	dec, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionDetach,
		MountID:         subProj.Mounts[0].MountID,
	})
	if err != nil {
		t.Fatalf("EvaluateSubSessionMount(sub detach) err = %v", err)
	}
	if dec.Kind != contracts.ScopeDecisionAutoAllow || dec.ExpandsParentScope || dec.RepoID != regA.RepoID {
		t.Fatalf("unexpected sub detach decision: %+v", dec)
	}

	// 执行子卸载并确认父项目挂载丝毫不受影响。
	if _, err := env.mgr.DetachProjectMount(ctx, subProj.Project.ProjectID, subProj.Mounts[0].MountID, false); err != nil {
		t.Fatalf("DetachProjectMount(sub) failed: %v", err)
	}
	pAfter, err := env.mgr.GetProject(ctx, parentProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pAfter.Mounts) != 1 || pAfter.Mounts[0].Status != contracts.MountStatusActive {
		t.Fatalf("parent mount must remain active after sub detach, got %+v", pAfter.Mounts)
	}
	assertFileContains(t, filepath.Join(parentProj.Project.ProjectionDir, pAfter.Mounts[0].MountAlias, "a.txt"), "solo-a")

	// 2. 子会话企图传父项目的 mount_id 执行 detach -> 严禁越权，返回 Denied + os.ErrPermission。
	decCross, err := arbiter.EvaluateSubSessionMount(ctx, contracts.SubSessionMountEvalRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		Action:          contracts.MountRevisionActionDetach,
		MountID:         parentProj.Mounts[0].MountID,
	})
	if !errors.Is(err, os.ErrPermission) || decCross == nil || decCross.Kind != contracts.ScopeDecisionDenied {
		t.Fatalf("cross-project detach = (%+v, %v), want Denied + os.ErrPermission", decCross, err)
	}
}

// TestScopeArbiter_ConcurrentSyncExpandIdempotency 验证多 goroutine 并发执行同一越界仓库的
// ExecuteSyncExpand 时不发生数据竞态且最终父子各自仅有一条幂等活跃挂载。
func TestScopeArbiter_ConcurrentSyncExpandIdempotency(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	arbiter := NewScopeArbiter(env.mgr, env.store)

	repoR := initTestGitRepo(t, filepath.Join(env.reposBase, "RaceRepo"), "r.txt", "race\n")
	regR, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoR, DisplayName: "RaceRepo"})
	if err != nil {
		t.Fatal(err)
	}
	parentProj, err := env.mgr.CreateProject(ctx, "ParentRace", nil)
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "SubRace", nil)
	if err != nil {
		t.Fatal(err)
	}

	const workers = 4
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, execErr := arbiter.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
				ParentProjectID: parentProj.Project.ProjectID,
				SubProjectID:    subProj.Project.ProjectID,
				RepoID:          regR.RepoID,
			})
			errs <- execErr
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent ExecuteSyncExpand failed: %v", err)
		}
	}

	pAfter, err := env.mgr.GetProject(ctx, parentProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	sAfter, err := env.mgr.GetProject(ctx, subProj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pAfter.Mounts) != 1 || len(sAfter.Mounts) != 1 {
		t.Fatalf("expected exactly 1 mount on parent & sub after concurrent idempotent sync, got parent=%d sub=%d", len(pAfter.Mounts), len(sAfter.Mounts))
	}
}
