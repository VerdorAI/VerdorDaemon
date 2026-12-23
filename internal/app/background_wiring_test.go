//go:build unix

package app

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
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestRuntimeHostLockStartupReconcileEphemeralIsolationAndBackgroundWiring(t *testing.T) {
	ctx := context.Background()

	// macOS UDS 路径长度严格 <100 字节，使用 /tmp 下短临时目录。
	tmpDir, err := os.MkdirTemp("/tmp", "zbg-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	cfgMgr := newStubConfigManager(t, tmpDir)
	cfgMgr.settings.Direct = nil
	if err := os.MkdirAll(cfgMgr.paths.HostDir, 0o700); err != nil {
		t.Fatalf("MkdirAll HostDir: %v", err)
	}
	if err := os.MkdirAll(cfgMgr.paths.StateDir, 0o700); err != nil {
		t.Fatalf("MkdirAll StateDir: %v", err)
	}

	store, err := storage.Open(filepath.Join(tmpDir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// 预置两条来自上代 epoch_old 的活跃任务（托管 PTY + 外部异步命令）。
	if err := store.UpsertBackgroundTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:        "stale_pty_1",
		SessionId:     "sess_stale",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:         "Stale PTY",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}, "", "epoch_old"); err != nil {
		t.Fatalf("UpsertBackgroundTask stale_pty_1: %v", err)
	}
	if err := store.UpsertBackgroundTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:        "stale_ext_1",
		SessionId:     "sess_stale",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:         "Stale External",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}, "", "epoch_old"); err != nil {
		t.Fatalf("UpsertBackgroundTask stale_ext_1: %v", err)
	}

	// 1. --ephemeral 模式共享同一 SQLite 库时，绝不可触发 ReconcileStaleTasksOnStartup 误改常驻库活跃任务！
	ephSock := filepath.Join(tmpDir, "e.sock")
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	ephRT, err := NewRuntime(RuntimeDeps{
		Config:                   cfgMgr,
		Store:                    store,
		Harnesses:                &stubHarnessProvider{},
		DaemonEpoch:              "epoch_ephemeral",
		Ephemeral:                true,
		SocketPath:               ephSock,
		ParentWatchReader:        pr,
		DisableParentPIDWatch:    true,
		DisableModelCatalogFetch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime ephemeral: %v", err)
	}
	ephCtx, ephCancel := context.WithCancel(ctx)
	ephErrCh := make(chan error, 1)
	go func() { ephErrCh <- ephRT.Run(ephCtx) }()
	select {
	case <-ephRT.Ready():
	case runErr := <-ephErrCh:
		t.Fatalf("ephemeral runtime exited early: %v", runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ephemeral runtime ready")
	}

	ptyAfterEph, _, err := store.GetBackgroundTask(ctx, "stale_pty_1")
	if err != nil || ptyAfterEph.GetStatus() != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("ephemeral mode must NOT reconcile stale_pty_1, got status=%v err=%v", ptyAfterEph.GetStatus(), err)
	}
	extAfterEph, _, err := store.GetBackgroundTask(ctx, "stale_ext_1")
	if err != nil || extAfterEph.GetStatus() != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("ephemeral mode must NOT reconcile stale_ext_1, got status=%v err=%v", extAfterEph.GetStatus(), err)
	}

	// 验证 --ephemeral 写入日志走独立临时目录，绝不污染常驻 HostDir/task-logs。
	if _, err := ephRT.Background().RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:    "eph_obs_1",
		SessionId: "sess_eph",
		Category:  corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:    corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:     "Ephemeral Task",
	}); err != nil {
		t.Fatalf("ephemeral RecordObservedTask: %v", err)
	}
	_ = ephRT.Background().AppendObservedLog(ctx, "sess_eph", "eph_obs_1", []byte("eph log\n"))
	if _, err := os.Stat(filepath.Join(cfgMgr.paths.HostDir, "task-logs", "sess_eph")); !os.IsNotExist(err) {
		t.Fatalf("ephemeral task logs must NOT be written into persistent HostDir, got err=%v", err)
	}

	ephCancel()
	_ = pw.Close()
	_ = pr.Close()
	select {
	case <-ephErrCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ephemeral runtime shutdown")
	}

	// 2. 常驻模式（获取排他 HostLock 后）：
	//    模拟 cli_commands.go:94 预建不含 NoticePublisher 的 BackgroundManager，
	//    验证 ReconcileStaleTasksOnStartup 生效且 SetRuntimeDeps 完整装配了 NoticePublisher / Repo / LogStore / AutoProjector！
	preBuiltBG := background.NewBackgroundManager(background.ManagerConfig{
		DaemonEpoch: "epoch_persistent",
	})
	harnesses, err := NewDefaultHarnessProvider(cfgMgr, nil, preBuiltBG)
	if err != nil {
		t.Fatalf("NewDefaultHarnessProvider: %v", err)
	}
	if reg, ok := harnesses.(*harness.Registry); !ok || reg.Deps().ManagedTerminal == nil || reg.Deps().AuthTerminal == nil {
		t.Fatalf("expected NewDefaultHarnessProvider to inject both AuthTerminal and ManagedTerminal")
	}

	// 同时验证 bg == nil 时不会产生 typed-nil 接口陷阱。
	nilBgHarnesses, err := NewDefaultHarnessProvider(cfgMgr, nil, nil)
	if err != nil {
		t.Fatalf("NewDefaultHarnessProvider(nil bg): %v", err)
	}
	if reg, ok := nilBgHarnesses.(*harness.Registry); !ok || reg.Deps().ManagedTerminal != nil || reg.Deps().AuthTerminal != nil {
		t.Fatalf("expected nil interfaces when bg==nil (no typed-nil trap), got auth=%v managed=%v", reg.Deps().AuthTerminal, reg.Deps().ManagedTerminal)
	}

	rt, err := NewRuntime(RuntimeDeps{
		Config:                   cfgMgr,
		Store:                    store,
		Harnesses:                harnesses,
		Background:               preBuiltBG,
		DaemonEpoch:              "epoch_persistent",
		DisableModelCatalogFetch: true,
	})
	if err != nil {
		t.Fatalf("NewRuntime persistent: %v", err)
	}

	runCtx, runCancel := context.WithCancel(ctx)
	runErrCh := make(chan error, 1)
	go func() { runErrCh <- rt.Run(runCtx) }()
	select {
	case <-rt.Ready():
	case runErr := <-runErrCh:
		t.Fatalf("persistent runtime exited early: %v", runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for persistent runtime ready")
	}
	defer func() {
		runCancel()
		select {
		case <-runErrCh:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for persistent runtime shutdown")
		}
	}()

	// 2a. 验证持锁重启收敛：托管 PTY -> EXITED，外部异步命令 -> UNKNOWN，均为 daemon_restarted。
	ptyAfterStart, _, err := store.GetBackgroundTask(ctx, "stale_pty_1")
	if err != nil || ptyAfterStart.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED || ptyAfterStart.GetStatusReason() != "daemon_restarted" {
		t.Fatalf("expected stale_pty_1 reconciled to EXITED(daemon_restarted), got %+v err=%v", ptyAfterStart, err)
	}
	extAfterStart, _, err := store.GetBackgroundTask(ctx, "stale_ext_1")
	if err != nil || extAfterStart.GetStatus() != corev1.TaskStatus_TASK_STATUS_UNKNOWN || extAfterStart.GetStatusReason() != "daemon_restarted" {
		t.Fatalf("expected stale_ext_1 reconciled to UNKNOWN(daemon_restarted), got %+v err=%v", extAfterStart, err)
	}

	// 2b. 验证预建 bg 已获注入 NoticePublisher：通过真实 UDS WatchNotices 流断言收到 BackgroundTaskNotice。
	conn, err := grpc.NewClient(
		"unix://"+rt.SocketPath(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	watchCtx, watchCancel := context.WithTimeout(ctx, 5*time.Second)
	defer watchCancel()
	noticeStream, err := corev1.NewNoticeServiceClient(conn).WatchNotices(watchCtx, &corev1.WatchNoticesRequest{})
	if err != nil {
		t.Fatalf("WatchNotices: %v", err)
	}
	noticeCh := make(chan *corev1.NoticeFrame, 16)
	go func() {
		for {
			f, recvErr := noticeStream.Recv()
			if recvErr != nil {
				return
			}
			noticeCh <- f
		}
	}()
	// 等待服务端 WatchNotices 首帧心跳，确保订阅者已注册完成后再触发 RecordObservedTask（零时序竞态）。
	select {
	case <-noticeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial WatchNotices heartbeat")
	}

	if _, err := rt.Background().RecordObservedTask(ctx, &corev1.BackgroundTaskSummary{
		TaskId:    "wired_obs_1",
		SessionId: "sess_wired",
		Category:  corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:    corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:     "Wired Task",
	}); err != nil {
		t.Fatalf("RecordObservedTask wired: %v", err)
	}

	gotNotice := false
	noticeDeadline := time.After(2 * time.Second)
	for !gotNotice {
		select {
		case frame := <-noticeCh:
			if bn := frame.GetBackgroundTask(); bn != nil && bn.GetTaskId() == "wired_obs_1" {
				gotNotice = true
			}
		case <-noticeDeadline:
			t.Fatal("expected BackgroundTaskNotice published to NoticeBus from pre-built BackgroundManager")
		}
	}

	// 2c. 验证 Repo 与 HostDir/task-logs TaskLogStore 已装配并落盘。
	if err := rt.Background().AppendObservedLog(ctx, "sess_wired", "wired_obs_1", []byte("persisted line\n")); err != nil {
		t.Fatalf("AppendObservedLog wired: %v", err)
	}
	histResp, err := rt.Background().GetBackgroundTaskHistory(ctx, &corev1.GetBackgroundTaskHistoryRequest{TaskId: "wired_obs_1"})
	if err != nil || !strings.Contains(string(histResp.GetLogChunk()), "persisted line") {
		t.Fatalf("expected GetBackgroundTaskHistory to return persisted log, got resp=%+v err=%v", histResp, err)
	}
	expectedLogFile := filepath.Join(cfgMgr.paths.HostDir, "task-logs", "sess_wired", "wired_obs_1.log")
	if _, err := os.Stat(expectedLogFile); err != nil {
		t.Fatalf("expected task log file at %q, got err=%v", expectedLogFile, err)
	}

	// 2d. 验证 AutoProjector 已装配：创建关联自动化计划后 ListSessionTasks(..., true, true) 包含投影项。
	autoResp, err := rt.AutomationService().CreateAutomation(
		contracts.WithAutomationCreatorSessionID(ctx, "sess_wired"),
		&corev1.CreateAutomationRequest{
			Input: &corev1.AutomationScheduleInput{
				Title:           "Wired Auto",
				Enabled:         true,
				TriggerKind:     corev1.AutomationTriggerKind_AUTOMATION_TRIGGER_KIND_MANUAL,
				SessionMode:     corev1.AutomationSessionMode_AUTOMATION_SESSION_MODE_NEW_SESSION,
				InstructionText: "ping",
			},
		},
	)
	if err != nil {
		t.Fatalf("CreateAutomation wired: %v", err)
	}
	autoTaskID := "auto_" + autoResp.GetSchedule().GetScheduleId()
	sessionTasks, err := rt.Background().ListSessionTasks(ctx, "sess_wired", true, true)
	if err != nil {
		t.Fatalf("ListSessionTasks: %v", err)
	}
	foundAuto := false
	for _, st := range sessionTasks {
		if st.GetTaskId() == autoTaskID {
			foundAuto = true
		}
	}
	if !foundAuto {
		t.Fatalf("expected automation projection %q in ListSessionTasks, got %+v", autoTaskID, sessionTasks)
	}

	// 2e. 验证 LinkManagedTerminalToolCall 同步写入真实 SQLite 且拒绝跨会话调用。
	rt.Background().SetPromoteDelayForTests(10 * time.Second)
	acpTermID, err := rt.Background().StartManagedCommand(ctx, contracts.ManagedCommandSpec{
		SessionID:     "sess_wired",
		WorkspaceRoot: tmpDir,
		CWD:           tmpDir,
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 30"},
		SourceEngine:  "acp",
		Title:         "Wired ACP Terminal",
	})
	if err != nil {
		t.Fatalf("StartManagedCommand wired: %v", err)
	}
	defer func() { _ = rt.Background().ReleaseManagedCommand(ctx, "sess_wired", acpTermID) }()

	if err := rt.Background().PromoteManagedTerminal("sess_wired", acpTermID); err != nil {
		t.Fatalf("PromoteManagedTerminal wired: %v", err)
	}
	if err := rt.Background().LinkManagedTerminalToolCall("sess_other", acpTermID, "tc_bad"); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected ErrPermissionDenied on cross-session LinkManagedTerminalToolCall, got %v", err)
	}
	if err := rt.Background().LinkManagedTerminalToolCall("sess_wired", acpTermID, "tc_sqlite_99"); err != nil {
		t.Fatalf("LinkManagedTerminalToolCall wired: %v", err)
	}
	sqliteRec, _, err := store.GetBackgroundTask(ctx, acpTermID)
	if err != nil || sqliteRec.GetToolCallId() != "tc_sqlite_99" {
		t.Fatalf("expected SQLite tool_call_id=tc_sqlite_99, got rec=%+v err=%v", sqliteRec, err)
	}
}
