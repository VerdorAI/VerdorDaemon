package daemon

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

// ==============================
// WorktreeDiscoveryBridge 双态派发与句柄释放屏障测试（design/0105 §2.1 & §3.2）
// ==============================

// TestWorktreeDiscoveryBridge_DualStateDispatch 验证零启发式双态派发：
// 默认关闭 auto_attach_new_worktrees 的项目仅收到 WorktreeDiscoveredNotice(auto_attached=false) 且绝不自动挂入；
// 显式开启 auto_attach_new_worktrees 的项目自动原子挂入并广播 ProjectTopologyChangedNotice(auto_attach_worktree) 与 WorktreeDiscoveredNotice(auto_attached=true)。
func TestWorktreeDiscoveryBridge_DualStateDispatch(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	st, err := storage.Open(filepath.Join(root, "bridge.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := &archiveTestConfig{dir: root}
	ws := workspace.NewManager(workspace.WithDaemonDir(root))
	pm := project.NewManager(st, cfg.Paths(), ws)
	bus := NewNoticeBus("epoch-bridge", time.Hour)
	defer bus.Close()

	var (
		mu         sync.Mutex
		discovered []*corev1.WorktreeDiscoveredNotice
		topologies []*corev1.ProjectTopologyChangedNotice
	)
	bus.SetPublishHook(func(frame *corev1.NoticeFrame) {
		mu.Lock()
		defer mu.Unlock()
		if n := frame.GetWorktreeDiscovered(); n != nil {
			discovered = append(discovered, n)
		}
		if n := frame.GetProjectTopologyChanged(); n != nil {
			topologies = append(topologies, n)
		}
	})

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Config:    cfg,
		Projects:  pm,
		Workspace: ws,
		NoticeBus: bus,
	})
	defer pool.Close(context.Background())

	bridge, err := NewWorktreeDiscoveryBridge(pool)
	if err != nil {
		t.Fatalf("NewWorktreeDiscoveryBridge: %v", err)
	}
	pool.SetWorktreeDiscoveryBridge(bridge)
	pm.SetWorktreeInFlightSuppressor(bridge.SuppressGitCommonDir)
	defer bridge.Close()

	userDir := t.TempDir()
	repoDir := initBridgeTestRepo(t, filepath.Join(userDir, "repos", "alpha"))
	repo, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "alpha"})
	if err != nil {
		t.Fatal(err)
	}

	projOff, err := pm.CreateProject(ctx, "OffProj", []string{repo.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	projOn, err := pm.CreateProject(ctx, "OnProj", []string{repo.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := pm.UpdateProjectMountOptions(ctx, projOn.Project.ProjectID, projOn.Mounts[0].MountID, true); err != nil {
		t.Fatalf("enable auto_attach_new_worktrees: %v", err)
	}

	// 为两个项目各绑定一个活跃会话，验证发现通知携带正确的 session_ids。
	for _, s := range []*contracts.SessionRecord{
		{SessionID: "sess-off", Title: "Off", ProjectID: projOff.Project.ProjectID, UpdatedUnixMs: 100},
		{SessionID: "sess-on", Title: "On", ProjectID: projOn.Project.ProjectID, UpdatedUnixMs: 101},
	} {
		if err := st.CreateSession(ctx, s); err != nil {
			t.Fatal(err)
		}
	}

	if err := bridge.Sync(ctx); err != nil {
		t.Fatalf("bridge.Sync: %v", err)
	}
	if got := bridge.EstimatedGoroutineCount(); got != 1 {
		t.Fatalf("EstimatedGoroutineCount = %d, want 1", got)
	}

	// 外部通过 git worktree add 新建一个位于仓库外侧的工作树。
	extWT := filepath.Join(userDir, "external-wts", "feat-watch")
	runBridgeTestGit(t, repoDir, "worktree", "add", "-b", "feat/watch", extWT, "main")
	if resolved, rErr := filepath.EvalSymlinks(extWT); rErr == nil {
		extWT = resolved
	}

	// 等待异步 fsnotify 发现与双态派发收口。
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		gotOff, gotOn := false, false
		for _, n := range discovered {
			if n.GetProjectId() == projOff.Project.ProjectID && !n.GetAutoAttached() {
				gotOff = true
			}
			if n.GetProjectId() == projOn.Project.ProjectID && n.GetAutoAttached() {
				gotOn = true
			}
		}
		mu.Unlock()
		if gotOff && gotOn {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}

	// 校验关闭开关的项目绝不自动挂入，且收到 auto_attached=false 通知。
	offLatest, err := pm.GetProject(ctx, projOff.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(offLatest.Mounts) != 1 {
		t.Fatalf("projOff auto-attached unexpectedly: mounts=%d, want 1", len(offLatest.Mounts))
	}

	// 校验开启开关的项目已自动挂入，且 ParentMountID 正确回指主挂载。
	onLatest, err := pm.GetProject(ctx, projOn.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if len(onLatest.Mounts) != 2 {
		t.Fatalf("projOn mounts=%d, want 2 after auto-attach", len(onLatest.Mounts))
	}
	foundAutoWT := false
	for _, m := range onLatest.Mounts {
		if m.IsWorktree && sameCleanPath(m.ActiveTargetPath, extWT) {
			foundAutoWT = true
			if m.ParentMountID != projOn.Mounts[0].MountID {
				t.Fatalf("auto-attached mount parent_mount_id=%q, want %q", m.ParentMountID, projOn.Mounts[0].MountID)
			}
		}
	}
	if !foundAutoWT {
		t.Fatalf("expected auto-attached worktree %q in projOn mounts", extWT)
	}

	mu.Lock()
	var offNotice, onNotice *corev1.WorktreeDiscoveredNotice
	var autoTopo bool
	for _, n := range discovered {
		if n.GetProjectId() == projOff.Project.ProjectID && !n.GetAutoAttached() {
			offNotice = n
		}
		if n.GetProjectId() == projOn.Project.ProjectID && n.GetAutoAttached() {
			onNotice = n
		}
	}
	for _, n := range topologies {
		if n.GetProjectId() == projOn.Project.ProjectID && n.GetAction() == contracts.MountRevisionActionAutoAttachWorktree {
			autoTopo = true
		}
	}
	mu.Unlock()

	if offNotice == nil || len(offNotice.GetSessionIds()) != 1 || offNotice.GetSessionIds()[0] != "sess-off" {
		t.Fatalf("unexpected offNotice: %+v", offNotice)
	}
	if onNotice == nil || !autoTopo {
		t.Fatalf("expected onNotice (%+v) and auto_attach_worktree topology notice (%v)", onNotice, autoTopo)
	}
}

// TestWorktreeDiscoveryBridge_ReconcileAfterTurnAndSuppress 验证回合后零 fork 对账与在途抑制器。
func TestWorktreeDiscoveryBridge_ReconcileAfterTurnAndSuppress(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	st, err := storage.Open(filepath.Join(root, "reconcile.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := &archiveTestConfig{dir: root}
	ws := workspace.NewManager(workspace.WithDaemonDir(root))
	pm := project.NewManager(st, cfg.Paths(), ws)
	bus := NewNoticeBus("epoch-reconcile", time.Hour)
	defer bus.Close()

	var (
		mu         sync.Mutex
		discovered []*corev1.WorktreeDiscoveredNotice
	)
	bus.SetPublishHook(func(frame *corev1.NoticeFrame) {
		if n := frame.GetWorktreeDiscovered(); n != nil {
			mu.Lock()
			discovered = append(discovered, n)
			mu.Unlock()
		}
	})

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Config:    cfg,
		Projects:  pm,
		Workspace: ws,
		NoticeBus: bus,
	})
	defer pool.Close(context.Background())

	bridge, err := NewWorktreeDiscoveryBridge(pool)
	if err != nil {
		t.Fatal(err)
	}
	pool.SetWorktreeDiscoveryBridge(bridge)
	defer bridge.Close()

	userDir := t.TempDir()
	repoDir := initBridgeTestRepo(t, filepath.Join(userDir, "repos", "beta"))
	repo, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "beta"})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := pm.CreateProject(ctx, "BetaProj", []string{repo.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	if err := bridge.Sync(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. 抑制期间新建 Worktree：fsnotify 与快照刷新均正确抑制自触发，不产生误报通知。
	release := bridge.SuppressGitCommonDir(proj.Mounts[0].GitCommonDir)
	suppressedWT := filepath.Join(userDir, "ext-reconcile", "feat-suppressed")
	runBridgeTestGit(t, repoDir, "worktree", "add", "-b", "feat/suppressed", suppressedWT, "main")
	time.Sleep(200 * time.Millisecond)
	release()
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	suppressedCount := len(discovered)
	mu.Unlock()
	if suppressedCount != 0 {
		t.Fatalf("expected SuppressGitCommonDir to suppress self-trigger notices, got %d", suppressedCount)
	}

	// 2. 新建一个未抑制的外部 Worktree 并立即触发 Turn 结束零 fork 对账（无需等待 fsnotify 退避即可通过目录项快照感知）。
	extWT := filepath.Join(userDir, "ext-reconcile", "feat-turn")
	runBridgeTestGit(t, repoDir, "worktree", "add", "-b", "feat/turn", extWT, "main")

	bridge.ReconcileProjectAfterTurn(ctx, proj.Project.ProjectID)

	mu.Lock()
	var foundTurnWT bool
	count := len(discovered)
	for _, n := range discovered {
		if n.GetItem().GetBranch() == "feat/turn" && !n.GetAutoAttached() {
			foundTurnWT = true
		}
	}
	mu.Unlock()
	if count == 0 || !foundTurnWT {
		t.Fatalf("expected ReconcileProjectAfterTurn to publish WorktreeDiscoveredNotice for feat/turn, got count=%d", count)
	}

	// 3. 目录项未再变化时二次对账应零 fork 短路且不重复推送通知。
	bridge.ReconcileProjectAfterTurn(ctx, proj.Project.ProjectID)
	mu.Lock()
	afterSecond := len(discovered)
	mu.Unlock()
	if afterSecond != count {
		t.Fatalf("expected idempotent reconcile without duplicate notices: first=%d second=%d", count, afterSecond)
	}
}

// TestReleaseProjectMountHandles_FiveStepBarrier 验证卸载/转正前的句柄释放屏障依次清理
// ForceUnwatchRoot、SessionEditDiff.UnwatchRepo、活跃 SessionActor 底层 Harness 与独立 temp_clone 隔离桶。
func TestReleaseProjectMountHandles_FiveStepBarrier(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	st, err := storage.Open(filepath.Join(root, "barrier.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := &archiveTestConfig{dir: root}
	realWS := workspace.NewManager(workspace.WithDaemonDir(root))
	trackWS := &trackingForceUnwatchWorkspace{
		WorkspaceManager:      realWS,
		TempCloneWorkspaceOps: realWS,
	}
	pm := project.NewManager(st, cfg.Paths(), trackWS)
	harnesses := &trackingBucketHarnessProvider{}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Config:    cfg,
		Projects:  pm,
		Workspace: trackWS,
		Harnesses: harnesses,
	})
	defer pool.Close(context.Background())

	proj, err := pm.CreateProject(ctx, "BarrierProj", nil)
	if err != nil {
		t.Fatal(err)
	}
	targetDir := initBridgeTestRepo(t, filepath.Join(proj.Project.ProjectionDir, "tmp-repo"))

	// 创建活跃会话并打开底层 Harness。
	resp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId:   proj.Project.ProjectID,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "BarrierSession",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessID := resp.GetSession().GetSessionId()

	// 向 SessionEditDiffTracker 登记目标仓库监听，验证 UnwatchRepo 彻底摘除。
	normTarget := normalizeRepoKeyFast(targetDir)
	pool.editDiff.mu.Lock()
	pool.editDiff.watchedRepos[normTarget] = &watchedActiveRepo{repoRoot: normTarget}
	pool.editDiff.activeRepoSet[normTarget] = struct{}{}
	pool.editDiff.mu.Unlock()

	if err := pool.ReleaseProjectMountHandles(ctx, proj.Project.ProjectID, "mt-1", targetDir); err != nil {
		t.Fatalf("ReleaseProjectMountHandles: %v", err)
	}

	unwatched := trackWS.unwatchedTargets()
	if len(unwatched) != 1 || unwatched[0] != targetDir {
		t.Fatalf("ForceUnwatchRoot targets = %v, want [%s]", unwatched, targetDir)
	}
	pool.editDiff.mu.Lock()
	_, stillWatched := pool.editDiff.watchedRepos[normTarget]
	pool.editDiff.mu.Unlock()
	if stillWatched {
		t.Fatalf("expected editDiff.UnwatchRepo to clear %q from watchedRepos", normTarget)
	}
	if harnesses.closeHarnessCnt.Load() < 1 {
		t.Fatalf("expected active SessionActor harness to be closed for mount release, count=%d", harnesses.closeHarnessCnt.Load())
	}
	// 会话本体必须保留未删。
	if _, err := st.GetSession(ctx, sessID); err != nil {
		t.Fatalf("expected session record preserved after mount handle release: %v", err)
	}
	buckets := harnesses.recordedClosedBuckets()
	if len(buckets) != 1 || buckets[0] != proj.Project.ProjectID {
		t.Fatalf("ForceCloseIsolatedTempCloneBucket calls = %v, want [%s]", buckets, proj.Project.ProjectID)
	}
}
