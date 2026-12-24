//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
)

type turnEndArchiveGuardEnv struct {
	ctx          context.Context
	pool         *DaemonCorePool
	store        contracts.Store
	prov         *mockHarnessProvider
	sid          string
	turnID       string
	stream       *fakeSessionStream
	archiveCalls atomic.Int32
}

func startScheduledTurnEndArchiveEnv(
	t *testing.T,
	customStore contracts.Store,
	archiveFn func(context.Context, *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error),
) *turnEndArchiveGuardEnv {
	t.Helper()
	ctx := context.Background()
	pool, st, prov, adapter := setupArchiveMCPTestPool(t, customStore)

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), Title: "GuardSession"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	env := &turnEndArchiveGuardEnv{ctx: ctx, pool: pool, store: st, prov: prov, sid: sid}
	cleanupHook := pool.setTurnEndArchiveHookForTest(func(aCtx context.Context, req *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error) {
		env.archiveCalls.Add(1)
		if archiveFn != nil {
			return archiveFn(aCtx, req)
		}
		return &corev1.ArchiveSessionResponse{}, nil
	})
	t.Cleanup(cleanupHook)

	wCtx, wCancel := context.WithCancel(withClient(ctx, "desktop", "guard-watcher"))
	t.Cleanup(wCancel)
	env.stream = newFakeSessionStream(wCtx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, env.stream) }()
	waitDaemonFrame(t, env.stream.recvCh, func(f *corev1.SessionServerFrame) bool { return f.GetWatchAttached() != nil }, "WatchAttached")

	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "guard-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "work and archive"}},
	})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	env.turnID = ack.GetTurnId()

	done := make(chan error, 1)
	go func() {
		_, callErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: sid, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"本轮即将结束，申请归档"}`,
		})
		done <- callErr
	}()
	aprID := waitForPendingApproval(t, pool, sid, MCPToolRequestSessionArchive)
	resolveApprovalCmd(t, ctx, pool, sid, "allow-guard", aprID, corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW, "")
	if err := <-done; err != nil {
		t.Fatalf("approved request_session_archive error: %v", err)
	}
	waitDaemonFrame(t, env.stream.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetRuntimeStateChanged().GetRuntimeState().GetTurnEndArchivePending()
	}, "RuntimeStateChanged(pending=true)")
	return env
}

func waitSystemNoticeByCode(t *testing.T, ch <-chan *corev1.SessionServerFrame, wantCode string) *corev1.SystemNoticeEvent {
	t.Helper()
	return waitDaemonFrame(t, ch, func(frame *corev1.SessionServerFrame) bool {
		sn := frame.GetSystemNotice()
		return sn != nil && sn.GetCode() == wantCode
	}, "SystemNotice("+wantCode+")").GetSystemNotice()
}

// TestTurnEndArchiveGuardE1TurnNotCompleted 验证 E1：本轮 FAILED / ABORTED 或用户 Interrupt 时取消自动归档。
func TestTurnEndArchiveGuardE1TurnNotCompleted(t *testing.T) {
	cases := []struct {
		name    string
		trigger func(t *testing.T, env *turnEndArchiveGuardEnv)
	}{
		{"failed_status", func(_ *testing.T, env *turnEndArchiveGuardEnv) {
			env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_FAILED, ErrorMessage: "timeout"}
		}},
		{"aborted_status", func(_ *testing.T, env *turnEndArchiveGuardEnv) {
			env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_ABORTED}
		}},
		{"user_interrupt", func(t *testing.T, env *turnEndArchiveGuardEnv) {
			if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
				SessionId: env.sid, ClientCmdId: "int-e1",
				Command: &corev1.SendSessionCommandRequest_Interrupt{Interrupt: &corev1.InterruptCommand{Reason: "stop"}},
			}); err != nil {
				t.Fatalf("Interrupt: %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := startScheduledTurnEndArchiveEnv(t, nil, nil)
			tc.trigger(t, env)
			waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_aborted_turn")
			time.Sleep(40 * time.Millisecond)
			if env.archiveCalls.Load() != 0 || env.pool.actors[env.sid].SnapshotRuntimeState().GetTurnEndArchivePending() {
				t.Fatalf("E1 must abort archive and clear pending, calls=%d", env.archiveCalls.Load())
			}
		})
	}
}

// TestTurnEndArchiveGuardE2WaitingDecisionAndPendingApproval 验证 E2：ask_question 等待决策或残留审批时取消归档。
func TestTurnEndArchiveGuardE2WaitingDecisionAndPendingApproval(t *testing.T) {
	t.Run("waiting_decision_ask_question", func(t *testing.T) {
		env := startScheduledTurnEndArchiveEnv(t, nil, nil)
		env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallStarted, TurnID: env.turnID, ToolCallID: "tc-ask", ToolName: "ask_question", InputJSON: `{"q":"next?"}`}
		env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallCompleted, TurnID: env.turnID, ToolCallID: "tc-ask", ToolName: "ask_question", Output: "waiting"}
		env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
		waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_aborted_waiting")
		time.Sleep(40 * time.Millisecond)
		if env.archiveCalls.Load() != 0 {
			t.Fatalf("E2(waitingDecision) must not archive")
		}
	})

	t.Run("pending_approval_remains", func(t *testing.T) {
		env := startScheduledTurnEndArchiveEnv(t, nil, nil)
		env.prov.last.events <- contracts.CanonicalEvent{
			Kind: contracts.CanonicalEventApprovalRequested, TurnID: env.turnID,
			ApprovalID: "apr-e2", ToolCallID: "tc-sh", ToolName: "bash", ApprovalReason: "run",
		}
		waitForPendingApproval(t, env.pool, env.sid, "bash")
		env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
		waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_aborted_waiting")
		time.Sleep(40 * time.Millisecond)
		if env.archiveCalls.Load() != 0 {
			t.Fatalf("E2(pending approval) must not archive")
		}
	})
}

// TestTurnEndArchiveGuardE3QueuedMessage 验证 E3：存在持久化待发排队消息时取消归档并优先投递新消息。
func TestTurnEndArchiveGuardE3QueuedMessage(t *testing.T) {
	sqlStore, err := storage.Open(filepath.Join(t.TempDir(), "e3_queue.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = sqlStore.Close() })

	env := startScheduledTurnEndArchiveEnv(t, sqlStore, nil)
	if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
		SessionId: env.sid, ClientCmdId: "followup-e3",
		Command: &corev1.SendSessionCommandRequest_FollowUp{FollowUp: &corev1.FollowUpCommand{Text: "check one more thing"}},
	}); err != nil {
		t.Fatalf("FollowUp: %v", err)
	}

	env.prov.last.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_aborted_queue")
	// 验证排队消息优先被正常投递启动新一轮。
	waitDaemonFrame(t, env.stream.recvCh, func(f *corev1.SessionServerFrame) bool {
		ut := f.GetUserTurnCommitted()
		return ut != nil && ut.GetPrompt() == "check one more thing"
	}, "UserTurnCommitted(queued follow-up)")
	time.Sleep(40 * time.Millisecond)
	if env.archiveCalls.Load() != 0 {
		t.Fatalf("E3(queued message) must not archive")
	}
}

// TestTurnEndArchiveGuardE4CancelAndModeSwitch 验证 E4：CancelPendingArchiveCommand（含无预约幂等）与 pendingModeSwitch。
func TestTurnEndArchiveGuardE4CancelAndModeSwitch(t *testing.T) {
	t.Run("cancel_pending_archive_command", func(t *testing.T) {
		env := startScheduledTurnEndArchiveEnv(t, nil, nil)
		ack, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
			SessionId: env.sid, ClientCmdId: "cancel-1",
			Command: &corev1.SendSessionCommandRequest_CancelPendingArchive{CancelPendingArchive: &corev1.CancelPendingArchiveCommand{}},
		})
		if err != nil || ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
			t.Fatalf("CancelPendingArchive: ack=%+v err=%v", ack, err)
		}
		waitDaemonFrame(t, env.stream.recvCh, func(f *corev1.SessionServerFrame) bool {
			rs := f.GetRuntimeStateChanged().GetRuntimeState()
			return rs != nil && !rs.GetTurnEndArchivePending()
		}, "RuntimeStateChanged(pending=false)")
		if sn := waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_cancelled"); sn.GetLevel() != "info" {
			t.Fatalf("expected info cancel notice, got %q", sn.GetLevel())
		}

		// 无预约时重复取消必须幂等 ACCEPTED。
		ack2, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
			SessionId: env.sid, ClientCmdId: "cancel-2",
			Command: &corev1.SendSessionCommandRequest_CancelPendingArchive{CancelPendingArchive: &corev1.CancelPendingArchiveCommand{}},
		})
		if err != nil || ack2.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
			t.Fatalf("idempotent CancelPendingArchive: ack=%+v err=%v", ack2, err)
		}
		env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
		time.Sleep(50 * time.Millisecond)
		if env.archiveCalls.Load() != 0 {
			t.Fatalf("canceled archive must not execute")
		}
	})

	t.Run("pending_mode_switch", func(t *testing.T) {
		env := startScheduledTurnEndArchiveEnv(t, nil, nil)
		env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallStarted, TurnID: env.turnID, ToolCallID: "tc-busy", ToolName: "read_file", InputJSON: `{"path":"a.go"}`}
		waitDaemonFrame(t, env.stream.recvCh, func(f *corev1.SessionServerFrame) bool {
			return f.GetToolCallStarted().GetToolCallId() == "tc-busy"
		}, "ToolCallStarted")

		if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
			SessionId: env.sid, ClientCmdId: "mode-e4",
			Command: &corev1.SendSessionCommandRequest_SetConfigOption{
				SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: contracts.DefaultPermissionModeOptionID, Value: contracts.DefaultYOLOModeValue},
			},
		}); err != nil {
			t.Fatalf("SetConfigOption: %v", err)
		}
		waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_cancelled")
		env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
		time.Sleep(40 * time.Millisecond)
		if env.archiveCalls.Load() != 0 {
			t.Fatalf("E4(mode switch) must not archive")
		}
	})
}

// TestTurnEndArchiveGuardE5ActiveChildSubSession 验证 E5：存在活跃直属子会话时取消归档。
func TestTurnEndArchiveGuardE5ActiveChildSubSession(t *testing.T) {
	env := startScheduledTurnEndArchiveEnv(t, nil, nil)
	now := time.Now().UnixMilli()
	if err := env.store.CreateSession(env.ctx, &contracts.SessionRecord{
		SessionID: "sub-e5", ParentSessionID: env.sid, SubSessionDepth: 1, SubSessionState: contracts.SubSessionStateRunning,
		Title: "ActiveSub", WorkspaceRoot: t.TempDir(), EffectiveCWD: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: now, UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("seed active child: %v", err)
	}
	env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_aborted_subsession")
	time.Sleep(40 * time.Millisecond)
	if env.archiveCalls.Load() != 0 {
		t.Fatalf("E5(active child) must not archive")
	}
}

// TestTurnEndArchiveGuardE6WorktreeDriftOnExecute 验证 E6：执行期工作树异常时绝不强删，保持活跃并下发 warning 通知。
func TestTurnEndArchiveGuardE6WorktreeDriftOnExecute(t *testing.T) {
	var seenForce atomic.Bool
	env := startScheduledTurnEndArchiveEnv(t, nil, func(_ context.Context, req *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error) {
		if req.GetForce() || req.GetConfirmDiscardUntrackedOrUnsnapshotable() ||
			req.GetWorktreeAction() == corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT {
			seenForce.Store(true)
		}
		return nil, errorWithReason(
			codes.FailedPrecondition,
			string(contracts.ReasonArchiveSnapshotPatchTooLarge),
			"worktree patch exceeded 16 MiB",
			map[string]string{"mount_alias": "VerdorDesktop"},
		)
	})
	env.prov.last.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: env.turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}

	sn := waitSystemNoticeByCode(t, env.stream.recvCh, "turn_end_archive_aborted_worktree")
	if sn.GetLevel() != "warning" || sn.GetParams()["reason"] != string(contracts.ReasonArchiveSnapshotPatchTooLarge) {
		t.Fatalf("unexpected E6 notice: level=%q params=%+v", sn.GetLevel(), sn.GetParams())
	}
	if seenForce.Load() || env.archiveCalls.Load() != 1 {
		t.Fatalf("E6 must attempt once without force, seenForce=%v calls=%d", seenForce.Load(), env.archiveCalls.Load())
	}
	if rec, err := env.store.GetSession(env.ctx, env.sid); err != nil || rec.ArchivedUnixMs != 0 {
		t.Fatalf("E6 must keep session active, rec=%+v err=%v", rec, err)
	}
}

// TestTurnEndArchiveGuardE7ActorRestartDropsMemoryReservation 验证 E7：重建 Actor 后内存态预约自动失效。
func TestTurnEndArchiveGuardE7ActorRestartDropsMemoryReservation(t *testing.T) {
	env := startScheduledTurnEndArchiveEnv(t, nil, nil)
	if !env.pool.actors[env.sid].SnapshotRuntimeState().GetTurnEndArchivePending() {
		t.Fatalf("expected turn_end_archive_pending=true before restart")
	}
	env.pool.mu.Lock()
	oldActor := env.pool.actors[env.sid]
	delete(env.pool.actors, env.sid)
	env.pool.mu.Unlock()
	if err := oldActor.Close(env.ctx); err != nil {
		t.Fatalf("close old actor: %v", err)
	}
	reloaded, err := env.pool.getOrRestoreActorWithMode(env.ctx, env.sid, restoreDormant)
	if err != nil {
		t.Fatalf("restore actor: %v", err)
	}
	if reloaded.SnapshotRuntimeState().GetTurnEndArchivePending() {
		t.Fatalf("E7: restarted actor must not keep turn_end_archive_pending")
	}
	if _, _, _, ok := reloaded.PendingTurnEndArchive(); ok {
		t.Fatalf("E7: restarted actor PendingTurnEndArchive must be false")
	}
}

// TestTurnEndArchiveRealSQLiteEndToEndNoDeadlock 验证无测试钩子下，真实 ArchiveSession 在异步协程中关闭 Actor 并落盘归档零死锁。
func TestTurnEndArchiveRealSQLiteEndToEndNoDeadlock(t *testing.T) {
	ctx := context.Background()
	sqlStore, err := storage.Open(filepath.Join(t.TempDir(), "archive_mcp_e2e.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = sqlStore.Close() })

	pool, _, prov, adapter := setupArchiveMCPTestPool(t, sqlStore)
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), Title: "RealSQLiteArchive"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	tAck, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "sql-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "done"}},
	})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	doneCh := make(chan error, 1)
	go func() {
		_, e := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: sid, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"e2e done"}`,
		})
		doneCh <- e
	}()
	aprID := waitForPendingApproval(t, pool, sid, MCPToolRequestSessionArchive)
	resolveApprovalCmd(t, ctx, pool, sid, "allow-sql", aprID, corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW, "")
	if err := <-doneCh; err != nil {
		t.Fatalf("CallTool allow: %v", err)
	}
	prov.last.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventTurnSettled, TurnID: tAck.GetTurnId(), TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if rec, gErr := sqlStore.GetSession(ctx, sid); gErr == nil && rec.ArchivedUnixMs != 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected session %s to be archived in real SQLite after turn completed", sid)
}
