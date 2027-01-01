package daemon

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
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

	// 1. 抑制期间新建 Worktree：传入新建路径 release(suppressedWT)，fsnotify 与快照刷新均正确抑制自触发，不产生误报通知。
	release := bridge.SuppressGitCommonDir(proj.Mounts[0].GitCommonDir)
	suppressedWT := filepath.Join(userDir, "ext-reconcile", "feat-suppressed")
	runBridgeTestGit(t, repoDir, "worktree", "add", "-b", "feat/suppressed", suppressedWT, "main")
	time.Sleep(200 * time.Millisecond)
	release(suppressedWT)
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	suppressedCount := len(discovered)
	mu.Unlock()
	if suppressedCount != 0 {
		t.Fatalf("expected SuppressGitCommonDir to suppress self-trigger notices, got %d", suppressedCount)
	}

	// 2. 新建一个未抑制的外部 Worktree 并立即触发 Turn 结束零 fork 增量对账。
	extWT := filepath.Join(userDir, "ext-reconcile", "feat-turn")
	runBridgeTestGit(t, repoDir, "worktree", "add", "-b", "feat/turn", extWT, "main")

	bridge.ReconcileProjectAfterTurn(ctx, proj.Project.ProjectID)

	var (
		foundTurnWT bool
		count       int
	)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		count = len(discovered)
		for _, n := range discovered {
			if n.GetItem().GetBranch() == "feat/turn" && !n.GetAutoAttached() {
				foundTurnWT = true
			}
		}
		mu.Unlock()
		if foundTurnWT {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if count == 0 || !foundTurnWT {
		t.Fatalf("expected ReconcileProjectAfterTurn to publish WorktreeDiscoveredNotice for feat/turn, got count=%d", count)
	}

	// 3. 目录项未再变化时二次对账应零 fork 短路且不重复推送通知。
	bridge.ReconcileProjectAfterTurn(ctx, proj.Project.ProjectID)
	time.Sleep(120 * time.Millisecond)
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

// TestReleaseProjectMountHandles_BackgroundStopFailureAndActiveTurnProtection 验证 Q-01b 与 Daemon NEW-02a：
// 1. 存在命中 targetPath 且无法在 Step 4 后收口的活跃后台任务时，ReleaseProjectMountHandles 返回错误阻断转正/卸载；
// 2. 当项目下仍有正在执行回合且 HasLiveHarness()==true 的 SessionActor 时，不调用 ForceCloseIsolatedTempCloneBucket 避免自杀。
func TestReleaseProjectMountHandles_BackgroundStopFailureAndActiveTurnProtection(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	st, err := storage.Open(filepath.Join(root, "barrier-guard.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	cfg := &archiveTestConfig{dir: root}
	ws := workspace.NewManager(workspace.WithDaemonDir(root))
	pm := project.NewManager(st, cfg.Paths(), ws)
	harnesses := &trackingBucketHarnessProvider{}

	logStore, err := background.NewTaskLogStore(background.TaskLogStoreOptions{BaseDir: filepath.Join(root, "bg-logs")})
	if err != nil {
		t.Fatal(err)
	}
	bgMgr := background.NewBackgroundManager(background.ManagerConfig{DaemonEpoch: "ep-barrier"})
	bgMgr.SetRuntimeDeps(background.RuntimeDeps{
		Repo:        st,
		LogStore:    logStore,
		DaemonEpoch: "ep-barrier",
	})
	defer bgMgr.KillAll()

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:      st,
		Config:     cfg,
		Projects:   pm,
		Workspace:  ws,
		Background: bgMgr,
		Harnesses:  harnesses,
	})
	defer pool.Close(context.Background())

	proj, err := pm.CreateProject(ctx, "BarrierGuardProj", nil)
	if err != nil {
		t.Fatal(err)
	}
	targetDir := initBridgeTestRepo(t, filepath.Join(proj.Project.ProjectionDir, "tmp-guard"))

	resp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId:   proj.Project.ProjectID,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "BarrierGuardSession",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessID := resp.GetSession().GetSessionId()

	// 1. 登记一条支持直停（Claude Code 原生 stop_task）但停止失败的活跃后台任务：
	//    Step 3 调用 KillTask 失败须记入 errs，阻断转正/卸载（Q-01b）。
	nowMs := time.Now().UnixMilli()
	if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:         "obs-stop-fail-1",
		SessionId:      sessID,
		Scope:          corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:          "claude external bg task",
		SourceEngine:   "claude_code",
		ExternalTaskId: "ext-bg-fail-1",
		WorkingDir:     targetDir,
		WorkspaceRoot:  targetDir,
		Command:        "sleep 999",
		CreatedUnixMs:  nowMs,
	}); err != nil {
		t.Fatalf("RecordObservedTask claude running: %v", err)
	}
	if err := pool.ReleaseProjectMountHandles(ctx, proj.Project.ProjectID, "mt-guard", targetDir); err == nil {
		t.Fatal("expected error when KillTask fails on directly-stoppable background task")
	}
	if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:         "obs-stop-fail-1",
		SessionId:      sessID,
		Scope:          corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:         corev1.TaskStatus_TASK_STATUS_EXITED,
		Title:          "claude external bg task",
		SourceEngine:   "claude_code",
		ExternalTaskId: "ext-bg-fail-1",
		WorkingDir:     targetDir,
		WorkspaceRoot:  targetDir,
		Command:        "sleep 999",
		CreatedUnixMs:  nowMs,
		FinishedUnixMs: nowMs + 10,
	}); err != nil {
		t.Fatalf("RecordObservedTask claude exited: %v", err)
	}

	// 2. 开启一次进行中回合（HasLiveHarness()==true），并登记不可直停活跃任务：
	//    - Step 4 跳过在途回合，Step 4.5 复查须发现残留活跃任务并返回 ErrPreconditionFailed；
	//    - 同时因 actor.HasLiveHarness()==true，绝不调用 ForceCloseIsolatedTempCloneBucket 避免自杀。
	harnesses.mu.Lock()
	harnesses.closedBuckets = nil
	harnesses.mu.Unlock()

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "cmd-in-flight",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "detach clean temp clone mid-turn"},
		},
	}); err != nil {
		t.Fatalf("SendSessionCommand SubmitTurn: %v", err)
	}
	actor := pool.liveActor(sessID)
	if actor == nil {
		t.Fatal("expected live actor for session")
	}
	turnDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(turnDeadline) && (actor.ActiveTurnID() == "" || !actor.HasLiveHarness()) {
		time.Sleep(15 * time.Millisecond)
	}
	activeTurnID := actor.ActiveTurnID()
	if activeTurnID == "" || !actor.HasLiveHarness() {
		t.Fatalf("expected active turn & live harness, turn=%q live=%v", activeTurnID, actor.HasLiveHarness())
	}

	if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:        "obs-nonstop-1",
		SessionId:     sessID,
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:         "codex non-directly-stoppable bg task",
		SourceEngine:  "codex",
		WorkingDir:    targetDir,
		WorkspaceRoot: targetDir,
		Command:       "sleep 999",
		CreatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("RecordObservedTask codex running: %v", err)
	}
	if err := pool.ReleaseProjectMountHandles(ctx, proj.Project.ProjectID, "mt-guard", targetDir); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when active non-stoppable background task survives Step 4, got %v", err)
	}
	if buckets := harnesses.recordedClosedBuckets(); len(buckets) != 0 {
		t.Fatalf("must NOT force-close isolated bucket while actor has live harness, got %v", buckets)
	}

	// 将不可直停任务置为已退出，验证在途回合无活跃后台任务时 ReleaseProjectMountHandles 返回 nil 且仍不强杀自身隔离桶。
	if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:         "obs-nonstop-1",
		SessionId:      sessID,
		Scope:          corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:         corev1.TaskStatus_TASK_STATUS_EXITED,
		Title:          "codex non-directly-stoppable bg task",
		SourceEngine:   "codex",
		WorkingDir:     targetDir,
		WorkspaceRoot:  targetDir,
		Command:        "sleep 999",
		CreatedUnixMs:  nowMs,
		FinishedUnixMs: nowMs + 20,
	}); err != nil {
		t.Fatalf("RecordObservedTask codex exited: %v", err)
	}

	if err := pool.ReleaseProjectMountHandles(ctx, proj.Project.ProjectID, "mt-guard", targetDir); err != nil {
		t.Fatalf("ReleaseProjectMountHandles during active turn: %v", err)
	}
	if !actor.HasLiveHarness() {
		t.Fatal("expected active turn harness to remain live during mid-turn mount release")
	}
	if buckets := harnesses.recordedClosedBuckets(); len(buckets) != 0 {
		t.Fatalf("must NOT force-close isolated temp_clone bucket while actor has live harness, got %v", buckets)
	}

	// 回合结束后再次调用 ReleaseProjectMountHandles，应顺利关闭底层句柄并精确收口隔离桶。
	harnesses.mu.Lock()
	h := harnesses.lastOpenedHandle
	harnesses.mu.Unlock()
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     activeTurnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	settleDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(settleDeadline) && actor.ActiveTurnID() != "" {
		time.Sleep(15 * time.Millisecond)
	}
	if err := pool.ReleaseProjectMountHandles(ctx, proj.Project.ProjectID, "mt-guard", targetDir); err != nil {
		t.Fatalf("ReleaseProjectMountHandles after turn settled: %v", err)
	}
	if actor.HasLiveHarness() {
		t.Fatal("expected idle harness closed after mount handle release")
	}
	if buckets := harnesses.recordedClosedBuckets(); len(buckets) != 1 || buckets[0] != proj.Project.ProjectID {
		t.Fatalf("expected isolated temp_clone bucket closed once idle, got %v", buckets)
	}
}
