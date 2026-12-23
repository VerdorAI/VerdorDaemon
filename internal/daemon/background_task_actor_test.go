//go:build unix

package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func openTestBgManagerAndStore(t *testing.T, epoch string) (*storage.SQLiteStore, *background.BackgroundManager, string) {
	t.Helper()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	logDir := filepath.Join(dir, "host")
	logStore, err := background.NewTaskLogStore(background.TaskLogStoreOptions{BaseDir: logDir})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}

	bgMgr := background.NewBackgroundManager(background.ManagerConfig{DaemonEpoch: epoch})
	bgMgr.SetRuntimeDeps(background.RuntimeDeps{
		Repo:        store,
		LogStore:    logStore,
		DaemonEpoch: epoch,
	})
	t.Cleanup(func() { _ = bgMgr.KillAll() })
	return store, bgMgr, logDir
}

func waitBgCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestSessionActorBackgroundTaskCrossTurnOrderAndNoEventsPollution(t *testing.T) {
	ctx := context.Background()
	store, bgMgr, _ := openTestBgManagerAndStore(t, "ep-cross")

	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_bg_cross",
		Title:         "Cross Turn BG",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
		ActiveTurnID:  "turn-2",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_CODEX, &corev1.HarnessCapabilities{
		SupportsStreaming:     true,
		SupportsSessionResume: true,
	})
	actor := NewSessionActor(SessionActorConfig{
		Session:         rec,
		Harness:         h,
		Store:           store,
		BackgroundSink:  bgMgr,
		InitialMCPToken: "tok_secret_cross_999",
		DaemonEpoch:     "ep-cross",
	})
	t.Cleanup(func() { _ = actor.Close(context.Background()) })

	// 附着实时 WatchSession 订阅流。
	watchCtx, cancelWatch := context.WithCancel(withClient(ctx, "desktop", "cli-cross"))
	defer cancelWatch()
	stream := newFakeSessionStream(watchCtx, false)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- actor.WatchSession(0, stream)
	}()

	// 读取初始 WatchAttached 帧。
	select {
	case f := <-stream.recvCh:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached first, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}

	// 1. 发射归属旧回合 TurnID="turn-1" 的后台任务三联事件（当前 ActiveTurnID="turn-2"），
	// 绝不可被 L130 迟到回合守卫丢弃，且须按 Updated -> LogChunk -> Event 保序送达并脱敏 MCP 令牌。
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventBackgroundTaskUpdated,
		TurnID:          "turn-1",
		TimestampUnixMs: nowMs + 10,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:       "ext_bg_1",
			Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:        "Dev Server",
			Command:      "pnpm dev",
			SourceEngine: "codex",
			// 伪造写权限，服务端必须权威剥夺。
			Capabilities: &corev1.TaskCapabilities{CanWriteInput: true, CanResizeViewport: true, CanStopDirectly: true},
		},
	}
	h.events <- contracts.CanonicalEvent{
		Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
		TurnID:                 "turn-1",
		BackgroundTaskID:       "ext_bg_1",
		BackgroundTaskLogChunk: []byte("booting with tok_secret_cross_999\n"),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventBackgroundTaskEvent,
		TurnID:           "turn-1",
		BackgroundTaskID: "ext_bg_1",
		BackgroundTaskEvent: &corev1.TaskTimelineEvent{
			EventId:         "tev_cross_1",
			Kind:            "started",
			Summary:         "server started",
			TimestampUnixMs: nowMs + 20,
		},
	}

	// 2. 验证实时流收到 seq=0 的 BackgroundTaskUpdated 帧，且能力位经权威校准。
	select {
	case f := <-stream.recvCh:
		if f.GetSeq() != 0 {
			t.Fatalf("expected live BackgroundTaskUpdated frame seq=0, got %d", f.GetSeq())
		}
		bt := f.GetBackgroundTaskUpdated()
		if bt == nil || bt.GetTaskId() != "ext_bg_1" || bt.GetSessionId() != "sess_bg_cross" {
			t.Fatalf("unexpected BackgroundTaskUpdated payload: %+v", f)
		}
		if bt.GetWorkspaceRoot() != rec.WorkspaceRoot {
			t.Fatalf("expected WorkspaceRoot backfilled to %q, got %q", rec.WorkspaceRoot, bt.GetWorkspaceRoot())
		}
		caps := bt.GetCapabilities()
		if caps.GetCanWriteInput() || caps.GetCanResizeViewport() || caps.GetCanStopDirectly() || !caps.GetCanRequestAgentStop() {
			t.Fatalf("unexpected calibrated capabilities: %+v", caps)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for BackgroundTaskUpdated frame")
	}

	// 3. 验证保序异步队列已将 Updated + LogChunk + Event 全部顺序落盘且 MCP 令牌已脱敏。
	waitBgCondition(t, 2*time.Second, "bg task log and timeline persisted", func() bool {
		hist, err := bgMgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{TaskId: "ext_bg_1"})
		if err != nil {
			return false
		}
		return strings.Contains(string(hist.GetLogChunk()), "booting with") && len(hist.GetEvents()) == 1
	})
	hist, err := bgMgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{TaskId: "ext_bg_1"})
	if err != nil {
		t.Fatalf("GetBackgroundTaskHistory: %v", err)
	}
	if strings.Contains(string(hist.GetLogChunk()), "tok_secret_cross_999") || !strings.Contains(string(hist.GetLogChunk()), "[REDACTED]") {
		t.Fatalf("expected session MCP secret redacted in log, got %q", string(hist.GetLogChunk()))
	}

	// 4. 验证 SQLite events 表零污染（LatestSeq 仍为 0，ListEventsAfter 为空）。
	storedEvents, err := store.ListEventsAfter(ctx, "sess_bg_cross", 0, 100)
	if err != nil {
		t.Fatalf("ListEventsAfter: %v", err)
	}
	if len(storedEvents) != 0 {
		t.Fatalf("background task updates must NOT write to SQLite events table, got %d events", len(storedEvents))
	}

	cancelWatch()
	<-watchDone
}

func TestSessionActorHibernateProtectionForceLRUAndSessionDetached(t *testing.T) {
	ctx := context.Background()
	store, bgMgr, _ := openTestBgManagerAndStore(t, "ep-hib")

	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_bg_hib",
		Title:         "Hibernate Guard",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h1 := newLazyTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, "ext-hib-1", nil, false)
	actor := NewSessionActor(SessionActorConfig{
		Session:        rec,
		Harness:        h1,
		Store:          store,
		BackgroundSink: bgMgr,
		DaemonEpoch:    "ep-hib",
	})
	t.Cleanup(func() { _ = actor.Close(context.Background()) })

	watchCtx, cancelWatch := context.WithCancel(withClient(ctx, "desktop", "cli-hib"))
	defer cancelWatch()
	stream := newFakeSessionStream(watchCtx, false)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- actor.WatchSession(0, stream)
	}()
	select {
	case <-stream.recvCh: // WatchAttached
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}

	// 发射运行中的外部异步任务。
	h1.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:       "ext_hib_1",
			Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:        "Long Watcher",
			SourceEngine: "claude-code",
		},
	}
	select {
	case f := <-stream.recvCh:
		if f.GetBackgroundTaskUpdated().GetTaskId() != "ext_hib_1" {
			t.Fatalf("expected ext_hib_1 update, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ext_hib_1 update")
	}
	waitBgCondition(t, 2*time.Second, "ext_hib_1 live count", func() bool {
		return bgMgr.CountLiveExternalTasks("sess_bg_hib") == 1
	})

	// 将最近活跃时间回拨到远过去，确保 idleTTL 已到期。
	actor.lastActivityUnixMs.Store(time.Now().Add(-10 * time.Minute).UnixMilli())

	// 1. 常规 idleTTL 休眠（forceLRU=false）必须被活跃外部任务阻止！
	if actor.HibernateIfIdle(ctx, time.Second, false) {
		t.Fatal("expected HibernateIfIdle(forceLRU=false) rejected while live external task exists")
	}
	if !actor.HasLiveHarness() {
		t.Fatal("harness must remain live after rejected idle hibernation")
	}

	// 1.5 验证存在活跃外部任务时，即使无句柄/无订阅者，tryMarkEvicting 也必须拒绝冷驱逐！
	actorEvict := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:     "sess_bg_evict_guard",
			Title:         "Evict Guard",
			WorkspaceRoot: t.TempDir(),
			EffectiveCWD:  t.TempDir(),
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			CreatedUnixMs: nowMs,
			UpdatedUnixMs: nowMs,
		},
		Store:          store,
		BackgroundSink: bgMgr,
		DaemonEpoch:    "ep-hib",
	})
	t.Cleanup(func() { _ = actorEvict.Close(context.Background()) })
	if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "ext_evict_1",
		SessionId:    "sess_bg_evict_guard",
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:        "Live External Preventing Evict",
		SourceEngine: "claude-code",
	}); err != nil {
		t.Fatalf("RecordObservedTask evict guard: %v", err)
	}
	actorEvict.lastActivityUnixMs.Store(time.Now().Add(-10 * time.Minute).UnixMilli())
	if actorEvict.tryMarkEvicting(ctx, time.Second) {
		t.Fatal("expected tryMarkEvicting rejected while live external task exists")
	}

	// 2. 压力 LRU 淘汰（forceLRU=true）必须放行，并触发 ReconcileSessionHarnessClosed 将任务收敛为 UNKNOWN(harness_closed) 且推送 seq=0 更新帧！
	if !actor.HibernateIfIdle(ctx, time.Second, true) {
		t.Fatal("expected HibernateIfIdle(forceLRU=true) to succeed")
	}
	if actor.HasLiveHarness() {
		t.Fatal("harness must be detached after forceLRU hibernation")
	}

	// 验证订阅流收到收敛后的 UNKNOWN(harness_closed) 推送帧。
	select {
	case f := <-stream.recvCh:
		bt := f.GetBackgroundTaskUpdated()
		if f.GetSeq() != 0 || bt == nil || bt.GetTaskId() != "ext_hib_1" ||
			bt.GetStatus() != corev1.TaskStatus_TASK_STATUS_UNKNOWN ||
			bt.GetStatusReason() != "harness_closed" ||
			bt.GetCapabilities().GetCanRequestAgentStop() {
			t.Fatalf("unexpected forceLRU reconciled frame: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconciled BackgroundTaskUpdated after forceLRU")
	}
	if got := bgMgr.CountLiveExternalTasks("sess_bg_hib"); got != 0 {
		t.Fatalf("expected 0 live external tasks after forceLRU reconcile, got %d", got)
	}

	// 3. 测试 handleSessionDetached 边界：重新挂载句柄与新外部任务后发送 SessionDetached。
	h2 := newLazyTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, "ext-hib-2", nil, true)
	actor2 := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:     "sess_bg_detach",
			Title:         "Detach Test",
			WorkspaceRoot: t.TempDir(),
			EffectiveCWD:  t.TempDir(),
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			CreatedUnixMs: nowMs,
			UpdatedUnixMs: nowMs,
		},
		Harness:        h2,
		Store:          store,
		BackgroundSink: bgMgr,
		DaemonEpoch:    "ep-hib",
	})
	t.Cleanup(func() { _ = actor2.Close(context.Background()) })

	watchCtx2, cancelWatch2 := context.WithCancel(withClient(ctx, "desktop", "cli-detach"))
	defer cancelWatch2()
	stream2 := newFakeSessionStream(watchCtx2, false)
	watchDone2 := make(chan error, 1)
	go func() {
		watchDone2 <- actor2.WatchSession(0, stream2)
	}()
	select {
	case <-stream2.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchAttached 2")
	}

	h2.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:       "ext_detach_1",
			Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:        "Detached Task",
			SourceEngine: "claude-code",
		},
	}
	select {
	case <-stream2.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ext_detach_1 running frame")
	}

	h2.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionDetached}

	select {
	case f := <-stream2.recvCh:
		bt := f.GetBackgroundTaskUpdated()
		if f.GetSeq() != 0 || bt == nil || bt.GetTaskId() != "ext_detach_1" ||
			bt.GetStatus() != corev1.TaskStatus_TASK_STATUS_UNKNOWN ||
			bt.GetStatusReason() != "harness_closed" {
			t.Fatalf("unexpected detached reconciled frame: %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconciled BackgroundTaskUpdated after SessionDetached")
	}
	waitBgCondition(t, 2*time.Second, "actor2 harness detached", func() bool {
		return !actor2.HasLiveHarness() && bgMgr.CountLiveExternalTasks("sess_bg_detach") == 0
	})

	cancelWatch()
	<-watchDone
	cancelWatch2()
	<-watchDone2
}

func TestWatchAttachedAndSnapshotHydrateSessionTasksWithReadOnlyCalibration(t *testing.T) {
	ctx := context.Background()
	store, bgMgr, _ := openTestBgManagerAndStore(t, "ep-hyd")

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:          store,
		Background:     bgMgr,
		BackgroundSink: bgMgr,
		DaemonEpoch:    "ep-hyd",
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	nowMs := time.Now().UnixMilli()
	ws := t.TempDir()

	// 构造三类会话：正常可写、已归档只读、AI_MANAGED 托管只读。
	cases := []struct {
		sid            string
		archivedUnixMs int64
		controlMode    corev1.SessionControlMode
		wantCanStop    bool
	}{
		{"sess_hyd_writable", 0, corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD, true},
		{"sess_hyd_archived", nowMs, corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD, false},
		{"sess_hyd_aimanaged", 0, corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED, false},
	}

	for _, tc := range cases {
		rec := &contracts.SessionRecord{
			SessionID:      tc.sid,
			Title:          tc.sid,
			WorkspaceRoot:  ws,
			EffectiveCWD:   ws,
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:     "codex",
			ControlMode:    tc.controlMode,
			ArchivedUnixMs: tc.archivedUnixMs,
			CreatedUnixMs:  nowMs,
			UpdatedUnixMs:  nowMs,
		}
		if err := store.CreateSession(ctx, rec); err != nil {
			t.Fatalf("CreateSession(%s): %v", tc.sid, err)
		}
		if tc.archivedUnixMs != 0 {
			if err := store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{{
				SessionId:       tc.sid,
				ArchivedUnixMs:  tc.archivedUnixMs,
				ArchiveReason:   "manual",
				FrozenTitle:     tc.sid,
				FrozenLatestSeq: 0,
			}}); err != nil {
				t.Fatalf("ArchiveSessions(%s): %v", tc.sid, err)
			}
		}

		// 写入一条活跃外部异步任务到 BackgroundManager。
		if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
			TaskId:       "task_" + tc.sid,
			SessionId:    tc.sid,
			Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:        "Async Task " + tc.sid,
			SourceEngine: "codex",
		}); err != nil {
			t.Fatalf("RecordObservedTask(%s): %v", tc.sid, err)
		}

		// 1. 校验 GetSessionSnapshotResponse.session_tasks 水合与能力位校准。
		snapResp, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: tc.sid})
		if err != nil {
			t.Fatalf("GetSessionSnapshot(%s): %v", tc.sid, err)
		}
		if len(snapResp.GetSessionTasks()) != 1 {
			t.Fatalf("%s: expected 1 session_task in snapshot, got %d", tc.sid, len(snapResp.GetSessionTasks()))
		}
		snapTask := snapResp.GetSessionTasks()[0]
		if snapTask.GetTaskId() != "task_"+tc.sid ||
			snapTask.GetCapabilities().GetCanRequestAgentStop() != tc.wantCanStop ||
			snapTask.GetCapabilities().GetCanWriteInput() ||
			snapTask.GetCapabilities().GetCanResizeViewport() ||
			snapTask.GetCapabilities().GetCanStopDirectly() {
			t.Fatalf("%s: unexpected snapshot task caps=%+v wantCanStop=%v", tc.sid, snapTask.GetCapabilities(), tc.wantCanStop)
		}

		// 2. 校验 WatchAttachedEvent.session_tasks（loop() 外水合）与能力位校准。
		watchCtx, cancel := context.WithCancel(withClient(ctx, "desktop", "cli-"+tc.sid))
		stream := newFakeSessionStream(watchCtx, false)
		done := make(chan error, 1)
		go func() {
			done <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: tc.sid}, stream)
		}()
		select {
		case f := <-stream.recvCh:
			wa := f.GetWatchAttached()
			if wa == nil || len(wa.GetSessionTasks()) != 1 {
				t.Fatalf("%s: expected 1 session_task in WatchAttached, got %+v", tc.sid, wa)
			}
			wt := wa.GetSessionTasks()[0]
			if wt.GetTaskId() != "task_"+tc.sid || wt.GetCapabilities().GetCanRequestAgentStop() != tc.wantCanStop {
				t.Fatalf("%s: unexpected WatchAttached task caps=%+v wantCanStop=%v", tc.sid, wt.GetCapabilities(), tc.wantCanStop)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: timed out waiting for WatchAttached", tc.sid)
		}
		cancel()
		<-done
	}
}

type bgRollbackHarnessProvider struct {
	sess *mockRollbackHarnessSession
}

func (p *bgRollbackHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:         corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Id:           "bamboo",
		Available:    true,
		Capabilities: p.sess.Capabilities(),
	}}, nil
}

func (p *bgRollbackHarnessProvider) OpenSession(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return &mockRollbackHarnessWrapper{mockRollbackHarnessSession: p.sess}, nil
}

func TestDeleteSessionCascadesTasksAndLogsWhileRollbackPreservesHistory(t *testing.T) {
	ctx := context.Background()
	store, bgMgr, logDir := openTestBgManagerAndStore(t, "ep-delrb")

	ws := t.TempDir()
	hProv := &bgRollbackHarnessProvider{
		sess: newMockRollbackHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-rb-bg-1"),
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:           store,
		Workspace:       &mockWorkspace{},
		Harnesses:       hProv,
		RollbackFactory: harness.NewRollbackCoordinatorFactory(),
		Background:      bgMgr,
		BackgroundSink:  bgMgr,
		DaemonEpoch:     "ep-delrb",
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:         "Rollback & Delete BG",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := createResp.GetSession().GetSessionId()

	// 提交一轮对话并等待结算，使会话具备可回退轮次。
	if _, err := pool.SendSessionCommand(withClient(ctx, "desktop", "cli-1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd_turn_1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run build"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	waitBgCondition(t, 2*time.Second, "turn settled", func() bool {
		rec, err := store.GetSession(ctx, sid)
		return err == nil && rec.ActiveTurnID == "" && rec.TurnStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED
	})

	// 写入一条历史后台任务及磁盘日志。
	if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "hist_rb_1",
		SessionId:    sid,
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:        "Build Step",
		SourceEngine: "codex",
	}); err != nil {
		t.Fatalf("RecordObservedTask: %v", err)
	}
	if err := bgMgr.AppendObservedLog(ctx, sid, "hist_rb_1", []byte("build artifact log\n")); err != nil {
		t.Fatalf("AppendObservedLog: %v", err)
	}
	if _, err := bgMgr.RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:       "hist_rb_1",
		SessionId:    sid,
		Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:       corev1.TaskStatus_TASK_STATUS_EXITED,
		ExitCode:     0,
		HasExitCode:  true,
		StatusReason: "done",
	}); err != nil {
		t.Fatalf("RecordObservedTask exit: %v", err)
	}

	sessionLogDir := filepath.Join(logDir, "task-logs", sid)
	if _, err := os.Stat(filepath.Join(sessionLogDir, "hist_rb_1.log")); err != nil {
		t.Fatalf("expected persisted log file before rollback: %v", err)
	}

	// 1. 执行 RollbackSession：必须完整保留后台任务元数据与只读历史日志文件！
	if _, err := pool.RollbackSession(withClient(ctx, "desktop", "cli-1"), &corev1.RollbackSessionRequest{
		SessionId: sid,
		Steps:     1,
		Mode:      corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	}); err != nil {
		t.Fatalf("RollbackSession: %v", err)
	}
	histAfterRB, err := bgMgr.GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{TaskId: "hist_rb_1"})
	if err != nil || !strings.Contains(string(histAfterRB.GetLogChunk()), "build artifact log") {
		t.Fatalf("RollbackSession must preserve background task history, got resp=%+v err=%v", histAfterRB, err)
	}

	// 2. 执行 DeleteSession：必须级联清除 SQLite 记录与 task-logs/<session_id>/ 目录！
	delResp, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sid})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteSession: resp=%+v err=%v", delResp, err)
	}
	if _, _, err := store.GetBackgroundTask(ctx, "hist_rb_1"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected SQLite background task deleted on DeleteSession, got err=%v", err)
	}
	if _, err := os.Stat(sessionLogDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected session log dir %q removed on DeleteSession, got err=%v", sessionLogDir, err)
	}
}

type stoppableMockHarnessSession struct {
	*mockHarnessSession
	stopCalls chan string
}

func (s *stoppableMockHarnessSession) StopBackgroundTask(_ context.Context, externalTaskID string) error {
	s.stopCalls <- externalTaskID
	return nil
}

func TestSessionActorDirectStopAndToolCallCompletedNonErrorConvergence(t *testing.T) {
	ctx := context.Background()
	store, bgMgr, _ := openTestBgManagerAndStore(t, "ep-user-stop")

	nowMs := time.Now().UnixMilli()
	ws := t.TempDir()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_user_stop_1",
		Title:         "Direct Stop Convergence",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		ActiveTurnID:  "turn-stop-1",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	sh := &stoppableMockHarnessSession{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, &corev1.HarnessCapabilities{
			SupportsStreaming:     true,
			SupportsSessionResume: true,
		}),
		stopCalls: make(chan string, 4),
	}
	actor := NewSessionActor(SessionActorConfig{
		Session:        rec,
		Harness:        sh,
		Store:          store,
		BackgroundSink: bgMgr,
		DaemonEpoch:    "ep-user-stop",
	})
	t.Cleanup(func() { _ = actor.Close(context.Background()) })

	// 注入与 app.go 一致的直停与用户手动终止通知桥接。
	bgMgr.SetRuntimeDeps(background.RuntimeDeps{
		Repo:            store,
		ExternalStopper: func(ctx context.Context, _ string, _ string, extID string) error {
			return actor.StopExternalBackgroundTask(ctx, extID)
		},
		OnUserStopped: func(ctx context.Context, ev contracts.TaskUserStoppedEvent) {
			actor.NotifyUserStoppedBackgroundTask(ctx, ev)
		},
		DaemonEpoch: "ep-user-stop",
	})

	watchCtx, cancelWatch := context.WithCancel(withClient(ctx, "desktop", "cli-stop"))
	defer cancelWatch()
	stream := newFakeSessionStream(watchCtx, false)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- actor.WatchSession(0, stream)
	}()

	select {
	case f := <-stream.recvCh:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached first, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}

	// 1. 发射工具开始 + Claude 后台任务运行中。
	sh.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          "turn-stop-1",
		ToolCallID:      "tc-bg-1",
		ToolName:        "Bash",
		InputJSON:       `{"command":"npm run dev"}`,
		TimestampUnixMs: nowMs + 10,
	}
	sh.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventBackgroundTaskUpdated,
		TurnID:          "turn-stop-1",
		TimestampUnixMs: nowMs + 20,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:         "ext_claude_bg_1",
			Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:          "npm run dev",
			SourceEngine:   "claude-code",
			ExternalTaskId: "bg_999",
			ToolCallId:     "tc-bg-1",
		},
	}

	waitBgCondition(t, 2*time.Second, "observed claude task recorded", func() bool {
		resp, err := bgMgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
			SessionId:         "sess_user_stop_1",
			IncludeHistorical: true,
		})
		return err == nil && len(resp.GetTasks()) == 1 && resp.GetTasks()[0].GetCapabilities().GetCanStopDirectly()
	})

	// 2. 前端发起直停 KillTask -> 穿透到 Harness.StopBackgroundTask("bg_999") 并直推 seq=0 stopped_by_user。
	ctrlResp, err := bgMgr.ControlBackground(ctx, &corev1.ControlBackgroundRequest{
		TaskId: "ext_claude_bg_1",
		Action: &corev1.ControlBackgroundRequest_KillTask{KillTask: &corev1.KillTaskAction{}},
	})
	if err != nil || !ctrlResp.GetOk() {
		t.Fatalf("ControlBackground KillTask: resp=%+v err=%v", ctrlResp, err)
	}
	select {
	case gotExt := <-sh.stopCalls:
		if gotExt != "bg_999" {
			t.Fatalf("expected StopBackgroundTask(bg_999), got %q", gotExt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for StopBackgroundTask call")
	}

	// 3. 紧随其后上游吐出带 IsError=true 的 ToolCallCompleted：Actor 必须权威改写为 IsError=false，
	// 且绝不自动伪造 TurnSettled。
	sh.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallCompleted,
		TurnID:          "turn-stop-1",
		ToolCallID:      "tc-bg-1",
		ToolName:        "Bash",
		Output:          "terminated",
		IsError:         true,
		TimestampUnixMs: nowMs + 50,
	}

	var (
		sawStoppedFrame   bool
		sawToolCompleted  bool
		toolCompletedErr  bool
		sawTurnSettled    bool
	)
	deadline := time.After(2 * time.Second)
	for !(sawStoppedFrame && sawToolCompleted) {
		select {
		case f := <-stream.recvCh:
			if bt := f.GetBackgroundTaskUpdated(); bt != nil && bt.GetTaskId() == "ext_claude_bg_1" && bt.GetStatusReason() == "stopped_by_user" {
				if f.GetSeq() != 0 {
					t.Fatalf("expected stopped_by_user live frame seq=0, got %d", f.GetSeq())
				}
				sawStoppedFrame = true
			}
			if tc := f.GetToolCallCompleted(); tc != nil && tc.GetToolCallId() == "tc-bg-1" {
				sawToolCompleted = true
				toolCompletedErr = tc.GetIsError()
			}
			if f.GetTurnSettled() != nil {
				sawTurnSettled = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for live frames (sawStopped=%v sawToolCompleted=%v)", sawStoppedFrame, sawToolCompleted)
		}
	}
	if toolCompletedErr {
		t.Fatal("expected ToolCallCompleted.IsError forced to false for user-stopped toolCallID")
	}
	if sawTurnSettled {
		t.Fatal("direct stop must NOT auto-fake TurnSettled")
	}

	cancelWatch()
	<-watchDone
}
