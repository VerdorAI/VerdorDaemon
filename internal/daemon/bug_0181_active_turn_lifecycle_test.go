package daemon_test

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
)

func TestBug0181_StartupReconcilesActiveTurnsSubSessionsApprovalsAndSkipsArchivedAndEphemeral(t *testing.T) {
	store := openBugTestSQLiteStore(t)
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	ws := t.TempDir()

	// 预置：1) 活跃顶层会话 2) 活跃子会话（running + 悬挂审批）3) 已归档但脏残留 active_turn_id 的会话。
	for _, rec := range []*contracts.SessionRecord{
		{
			SessionID:     "sess_bug0181_parent",
			Title:         "parent",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID:    "antigravity",
			ActiveTurnID:  "turn_stale_parent",
			TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
			LatestSeq:     10,
			CreatedUnixMs: nowMs,
			UpdatedUnixMs: nowMs,
		},
		{
			SessionID:       "sess_bug0181_child",
			ParentSessionID: "sess_bug0181_parent",
			SubSessionDepth: 1,
			SubSessionState: contracts.SubSessionStateRunning,
			Title:           "child",
			WorkspaceRoot:   ws,
			EffectiveCWD:    ws,
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID:      "antigravity",
			ActiveTurnID:    "turn_stale_child",
			TurnStatus:      corev1.TurnStatus_TURN_STATUS_RUNNING,
			LatestSeq:       4,
			CreatedUnixMs:   nowMs,
			UpdatedUnixMs:   nowMs,
		},
		{
			SessionID:      "sess_bug0181_archived",
			Title:          "archived-dirty",
			WorkspaceRoot:  ws,
			EffectiveCWD:   ws,
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID:     "antigravity",
			ActiveTurnID:   "turn_archived_dirty",
			TurnStatus:     corev1.TurnStatus_TURN_STATUS_RUNNING,
			LatestSeq:      7,
			ArchivedUnixMs: nowMs - 1000,
			CreatedUnixMs:  nowMs - 2000,
			UpdatedUnixMs:  nowMs - 1000,
		},
	} {
		if err := store.CreateSession(ctx, rec); err != nil {
			t.Fatalf("CreateSession(%s): %v", rec.SessionID, err)
		}
	}
	// 真实归档 sess_bug0181_archived（CreateSession 默认写 archived_unix_ms=0），确保其 FrozenLatestSeq 不可被推高。
	if err := store.ArchiveSessions(ctx, []*corev1.SessionArchiveSnapshot{
		{
			SessionId:       "sess_bug0181_archived",
			ArchivedUnixMs:  nowMs - 1000,
			FrozenLatestSeq: 7,
		},
	}); err != nil {
		t.Fatalf("ArchiveSessions: %v", err)
	}
	if err := store.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID:    "appr_bug0181_pending",
		SessionID:     "sess_bug0181_child",
		TurnID:        "turn_stale_child",
		ToolName:      "run_command",
		InputJSON:     `{}`,
		Status:        "pending",
		CreatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("RecordApproval: %v", err)
	}

	// 1. --ephemeral 共享库边车节点（SkipStartupRecovery=true）绝不能篡改常驻活回合。
	ephemeralPool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:               store,
		HeartbeatInterval:   time.Hour,
		SkipStartupRecovery: true,
	})
	parentBefore, err := store.GetSession(ctx, "sess_bug0181_parent")
	if err != nil {
		t.Fatalf("GetSession parent after ephemeral start: %v", err)
	}
	if parentBefore.ActiveTurnID != "turn_stale_parent" || parentBefore.TurnStatus != corev1.TurnStatus_TURN_STATUS_RUNNING {
		t.Fatalf("ephemeral pool with SkipStartupRecovery unlawfully mutated active turn: %+v", parentBefore)
	}
	_ = ephemeralPool.Close(ctx)

	// 2. 持有排他锁的常驻 Daemon 启动后，立即全量收敛未归档活跃轮、子会话状态与悬挂审批。
	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:             store,
		HeartbeatInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	for _, sid := range []string{"sess_bug0181_parent", "sess_bug0181_child"} {
		snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
		if err != nil {
			t.Fatalf("GetSessionSnapshot(%s): %v", sid, err)
		}
		if snap.GetSession().GetActiveTurnId() != "" {
			t.Fatalf("session %s still has active_turn_id=%q after startup", sid, snap.GetSession().GetActiveTurnId())
		}
		if snap.GetSession().GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_FAILED {
			t.Fatalf("session %s turn_status=%v, want FAILED", sid, snap.GetSession().GetTurnStatus())
		}
		events, err := store.ListEventsAfter(ctx, sid, 0, 0)
		if err != nil {
			t.Fatalf("ListEventsAfter(%s): %v", sid, err)
		}
		if len(events) != 1 || events[0].EventType != "turn_settled" {
			t.Fatalf("session %s expected 1 turn_settled event, got %d", sid, len(events))
		}
		if gotMsg := events[0].Frame.GetTurnSettled().GetErrorMessage(); gotMsg != "daemon_restarted_interrupted" {
			t.Fatalf("session %s settled error_message=%q, want daemon_restarted_interrupted", sid, gotMsg)
		}
	}

	// 验证子会话状态已从 running 收敛为 failed，且悬挂审批已清零。
	childAfter, err := store.GetSession(ctx, "sess_bug0181_child")
	if err != nil {
		t.Fatalf("GetSession child: %v", err)
	}
	if childAfter.SubSessionState != contracts.SubSessionStateFailed {
		t.Fatalf("expected child subsession_state=failed, got %q", childAfter.SubSessionState)
	}
	pendingAppr, err := store.ListPendingApprovals(ctx, "sess_bug0181_child")
	if err != nil || len(pendingAppr) != 0 {
		t.Fatalf("expected pending approvals cleared on startup recovery, got %d err=%v", len(pendingAppr), err)
	}

	// 验证已归档会话严禁被启动收敛追加事件或推高 latest_seq。
	archAfter, err := store.GetSession(ctx, "sess_bug0181_archived")
	if err != nil {
		t.Fatalf("GetSession archived: %v", err)
	}
	if archAfter.LatestSeq != 7 {
		t.Fatalf("archived session latest_seq must not be mutated, got %d want 7", archAfter.LatestSeq)
	}

	// 后续 WatchSession 不重复追加第二条 turn_settled。
	wCtx, wCancel := context.WithCancel(ctx)
	wsStream := &cancelableWatchSessionStream{ctx: wCtx, attached: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: "sess_bug0181_parent"}, wsStream)
	}()
	<-wsStream.attached
	wCancel()
	<-done

	events, err := store.ListEventsAfter(ctx, "sess_bug0181_parent", 0, 0)
	if err != nil || len(events) != 1 {
		t.Fatalf("WatchSession must not append duplicate turn_settled, got %d err=%v", len(events), err)
	}
}

func TestBug0181_GracefulPoolClosePersistsPartialAssistantAndSettlesRunningTurn(t *testing.T) {
	store := openBugTestSQLiteStore(t)
	ctx := context.Background()
	ws := t.TempDir()

	blockCh := make(chan struct{})
	h := newBlockingStubHarness(blockCh)
	mgr := &singleHarnessManager{sess: h}

	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:             store,
		Harnesses:         mgr,
		HeartbeatInterval: time.Hour,
	})

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:         "shutdown-settle",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-running-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run long task"},
		},
	})
	if err != nil {
		t.Fatalf("SendSessionCommand: %v", err)
	}

	// 推送半截流式助手回复，确保优雅关闭前 Actor 累积器已吸收内容。
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          ack.GetTurnId(),
		TextDelta:       "partial answer before shutdown",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		evs, _ := store.ListEventsAfter(ctx, sid, 0, 0)
		foundDelta := false
		for _, ev := range evs {
			if ev.EventType == "text_delta" {
				foundDelta = true
				break
			}
		}
		if foundDelta {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// 优雅关闭池后，库内应清空 active_turn_id、固化半截助手消息，并落盘 daemon_shutdown_interrupted。
	close(blockCh)
	if err := pool.Close(ctx); err != nil {
		t.Fatalf("pool.Close: %v", err)
	}

	after, err := store.GetSession(ctx, sid)
	if err != nil {
		t.Fatalf("GetSession after Close: %v", err)
	}
	if after.ActiveTurnID != "" {
		t.Fatalf("expected empty ActiveTurnID after graceful Close, got %q", after.ActiveTurnID)
	}
	if after.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TurnStatus FAILED after graceful Close, got %v", after.TurnStatus)
	}

	// 验证半截助手消息已被 a.acc.finalize 固化到 messages 表，重启后不会被吞掉！
	snapData, err := store.GetSnapshotData(ctx, sid, 50)
	if err != nil {
		t.Fatalf("GetSnapshotData: %v", err)
	}
	foundAssistant := false
	for _, m := range snapData.Messages {
		if m.Role == corev1.MessageRole_MESSAGE_ROLE_ASSISTANT && m.TurnID == ack.GetTurnId() {
			for _, blk := range m.Blocks {
				if blk.GetText().GetText() == "partial answer before shutdown" {
					foundAssistant = true
				}
			}
		}
	}
	if !foundAssistant {
		t.Fatalf("expected partial assistant message persisted on graceful Close, messages=%d", len(snapData.Messages))
	}

	events, err := store.ListEventsAfter(ctx, sid, 0, 0)
	if err != nil {
		t.Fatalf("ListEventsAfter: %v", err)
	}
	var foundShutdown bool
	for _, ev := range events {
		if ev.EventType == "turn_settled" && ev.Frame.GetTurnSettled().GetErrorMessage() == "daemon_shutdown_interrupted" {
			foundShutdown = true
		}
	}
	if !foundShutdown {
		t.Fatalf("expected turn_settled(daemon_shutdown_interrupted) after graceful Close")
	}
}

type blockingStubHarness struct {
	events chan contracts.CanonicalEvent
	done   chan struct{}
}

func newBlockingStubHarness(done chan struct{}) *blockingStubHarness {
	return &blockingStubHarness{
		events: make(chan contracts.CanonicalEvent, 8),
		done:   done,
	}
}

func (b *blockingStubHarness) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_BAMBOO
}
func (b *blockingStubHarness) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true}
}
func (b *blockingStubHarness) ExternalSessionID() string { return "" }
func (b *blockingStubHarness) Events() <-chan contracts.CanonicalEvent {
	return b.events
}
func (b *blockingStubHarness) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: input.TurnID}, nil
}
func (b *blockingStubHarness) Steer(context.Context, string) error    { return contracts.ErrUnsupported }
func (b *blockingStubHarness) FollowUp(context.Context, string) error { return contracts.ErrUnsupported }
func (b *blockingStubHarness) Interrupt(context.Context, string, string) error {
	return nil
}
func (b *blockingStubHarness) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error {
	return nil
}
func (b *blockingStubHarness) Close(context.Context) error {
	return nil
}

type singleHarnessManager struct {
	sess contracts.HarnessSession
}

func (m *singleHarnessManager) ListHarnesses(context.Context, bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}
func (m *singleHarnessManager) OpenSession(context.Context, contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return m.sess, nil
}
