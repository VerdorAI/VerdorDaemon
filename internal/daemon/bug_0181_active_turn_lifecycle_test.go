package daemon_test

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
)

func TestBug0181_StartupReconcilesStaleActiveTurnsImmediately(t *testing.T) {
	store := openBugTestSQLiteStore(t)
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	ws := t.TempDir()

	// 预置一条顶层会话与一条子会话，均模拟上次强杀遗留的 RUNNING + 非空 ActiveTurnID。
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
	} {
		if err := store.CreateSession(ctx, rec); err != nil {
			t.Fatalf("CreateSession(%s): %v", rec.SessionID, err)
		}
	}

	// 新建 DaemonCorePool 后，未触发任何 WatchSession 即应已完成收敛。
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
			t.Fatalf("session %s expected exactly 1 turn_settled event, got %d", sid, len(events))
		}
		if gotMsg := events[0].Frame.GetTurnSettled().GetErrorMessage(); gotMsg != "daemon_restarted_interrupted" {
			t.Fatalf("session %s settled error_message=%q, want daemon_restarted_interrupted", sid, gotMsg)
		}
	}

	// 后续再触发 WatchSession 懒恢复 Actor，不应重复追加第二条 turn_settled。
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
	if err != nil {
		t.Fatalf("ListEventsAfter after WatchSession: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("WatchSession must not append duplicate turn_settled, got %d events", len(events))
	}
}

func TestBug0181_GracefulPoolCloseSettlesRunningTurn(t *testing.T) {
	store := openBugTestSQLiteStore(t)
	ctx := context.Background()
	ws := t.TempDir()

	// 通过真实 Actor + 可阻塞假 Harness 启动一条运行中的回合。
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

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-running-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run long task"},
		},
	}); err != nil {
		t.Fatalf("SendSessionCommand: %v", err)
	}

	// 确认提交后库内确实处于 RUNNING。
	before, err := store.GetSession(ctx, sid)
	if err != nil {
		t.Fatalf("GetSession before Close: %v", err)
	}
	if before.ActiveTurnID == "" || before.TurnStatus != corev1.TurnStatus_TURN_STATUS_RUNNING {
		t.Fatalf("expected active running turn before Close, got active=%q status=%v", before.ActiveTurnID, before.TurnStatus)
	}

	// 优雅关闭池后，库内应立即结算清空 active_turn_id，并落盘 daemon_shutdown_interrupted。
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
