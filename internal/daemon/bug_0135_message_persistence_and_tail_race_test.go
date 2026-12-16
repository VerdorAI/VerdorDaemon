//go:build unix

package daemon

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBug0135_TailMillisecondStaleExpectedTurnIdFallsThroughForEnqueueAndAuto(t *testing.T) {
	a, h, _ := deliveryFixture(t, false)

	// 1. 先跑完一轮并立即结算回到空闲态。
	ack1, err := sendDeliverTurn(t, a, "cmd-turn-1", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "turn-1", nil)
	if err != nil {
		t.Fatalf("turn-1 failed: %v", err)
	}
	<-h.started
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          ack1.GetTurnId(),
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && a.ActiveTurnID() != "" {
		time.Sleep(10 * time.Millisecond)
	}
	if a.ActiveTurnID() != "" {
		t.Fatalf("expected actor idle after turn-1 settled, still active=%s", a.ActiveTurnID())
	}

	// 2. 模拟前端尾毫秒仍携带刚结算轮次 expected_turn_id 发送 ENQUEUE：必须顺延按空闲直发成功，绝不误拒单。
	staleTurnID := ack1.GetTurnId()
	ack2, err := sendDeliverTurn(t, a, "cmd-enqueue-tail", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "tail-enqueue", &staleTurnID)
	if err != nil {
		t.Fatalf("expected ENQUEUE with stale expected_turn_id on idle session to succeed, got %v", err)
	}
	if ack2.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED {
		t.Fatalf("expected STARTED disposition, got %+v", ack2)
	}
	if got := <-h.started; got.Prompt != "tail-enqueue" {
		t.Fatalf("unexpected started prompt: %+v", got)
	}

	// 3. 当另一轮（turn-2）正在运行时，携带过期的 turn-1 expected_turn_id 发 INSERT 仍须严格 CAS 拒绝。
	if _, err := sendDeliverTurn(t, a, "cmd-insert-wrong-turn", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "wrong-target", &staleTurnID); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for INSERT with wrong active turn, got %v", err)
	}
}

func TestBug0135_PersistedCommittedTurnReconcilesAndDeduplicatesAfterActorRestart(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0135_reconcile.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0135-reconcile",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h1 := &deliveryHarness{
		mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true}),
		started:            make(chan contracts.TurnInput, 4),
		inserted:           make(chan string, 4),
	}
	a1 := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h1})
	ack, err := a1.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-persist-direct-1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: "persisted direct prompt"},
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("initial DeliverTurn failed: %v", err)
	}
	<-h1.started
	_ = a1.Close(ctx)

	// 1. 模拟冷会话（Actor 已驱逐/重启）：pool.GetSessionCommandResult 必须能从 SQLite events 表对账命中。
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, DaemonEpoch: "epoch-0135"})
	t.Cleanup(func() { _ = pool.Close(ctx) })
	coldRes, err := pool.GetSessionCommandResult(ctx, &corev1.GetSessionCommandResultRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-persist-direct-1",
	})
	if err != nil {
		t.Fatalf("cold GetSessionCommandResult failed: %v", err)
	}
	if !coldRes.GetFound() || coldRes.GetTurnId() != ack.GetTurnId() || coldRes.GetSeq() != ack.GetSeq() {
		t.Fatalf("expected persisted turn receipt after restart, got %+v (want turn=%s seq=%d)", coldRes, ack.GetTurnId(), ack.GetSeq())
	}

	// 2. 重建热态 Actor（空内存 idemp），以同一 client_cmd_id 重试 DeliverTurn 必须返回 DUPLICATE 且绝不双发。
	reloaded, err := store.GetSession(ctx, rec.SessionID)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	h2 := &deliveryHarness{
		mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true}),
		started:            make(chan contracts.TurnInput, 4),
		inserted:           make(chan string, 4),
	}
	a2 := NewSessionActor(SessionActorConfig{Session: reloaded, Store: store, Harness: h2})
	t.Cleanup(func() { _ = a2.Close(ctx) })

	dupAck, err := a2.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-persist-direct-1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: "persisted direct prompt"},
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("duplicate DeliverTurn after restart failed: %v", err)
	}
	if dupAck.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE || dupAck.GetTurnId() != ack.GetTurnId() {
		t.Fatalf("expected DUPLICATE with original turn_id=%s, got %+v", ack.GetTurnId(), dupAck)
	}
	select {
	case unexpected := <-h2.started:
		t.Fatalf("duplicate command must not start a second turn, got %+v", unexpected)
	default:
	}
}

type startTurnFailHarness struct {
	*mockHarnessSession
}

func (h *startTurnFailHarness) StartTurn(_ context.Context, _ contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{}, errors.New("provider upstream unavailable")
}

func TestBug0135_StartTurnFailurePersistsMessageAndMarksIdempFailedWithTurnId(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0135_startfail.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0135-fail",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := &startTurnFailHarness{
		mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}),
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(ctx) })

	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-start-fail-1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: "must stay in db"},
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"}); err == nil {
		t.Fatal("expected error when StartTurn fails")
	}

	// 1. 消息已先行落库，绝不凭空被吞。
	snap, err := store.GetSnapshotDataWindow(ctx, rec.SessionID, 10, 10)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow: %v", err)
	}
	if len(snap.Messages) != 1 {
		t.Fatalf("expected 1 persisted user message despite StartTurn failure, got %d", len(snap.Messages))
	}

	// 2. GetCommandResult 准确反馈已落库 turnId + seq 与 FAILED 状态。
	res, err := a.GetCommandResult(ctx, "cmd-start-fail-1")
	if err != nil {
		t.Fatalf("GetCommandResult: %v", err)
	}
	if !res.GetFound() || res.GetTurnId() == "" || res.GetSeq() == 0 || res.GetOperationState() != corev1.CommandOperationState_COMMAND_OPERATION_STATE_FAILED {
		t.Fatalf("unexpected GetCommandResult after StartTurn failure: %+v", res)
	}
}
