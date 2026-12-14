//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func sendDeliverTurn(t *testing.T, a *SessionActor, cmdID string, intent corev1.DeliveryIntent, prompt string, expectedTurnID *string) (*corev1.SendSessionCommandResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: cmdID,
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content:        &corev1.SubmitTurnCommand{Prompt: prompt},
				Intent:         intent,
				ExpectedTurnId: expectedTurnID,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
}

func TestBug0106DeliverTurnAutoInsertAndNoImplicitInterrupt(t *testing.T) {
	a, h, _ := deliveryFixture(t, false)

	// 1. 空闲态 AUTO 直发，无需 expected_turn_id
	ack1, err := sendDeliverTurn(t, a, "cmd-auto-1", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "first", nil)
	if err != nil {
		t.Fatalf("auto idle failed: %v", err)
	}
	if ack1.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED || ack1.GetClientCmdId() != "cmd-auto-1" {
		t.Fatalf("unexpected ack1: %+v", ack1)
	}
	if got := <-h.started; got.Prompt != "first" {
		t.Fatalf("unexpected started prompt: %+v", got)
	}

	// 2. 运行态 AUTO 无需 expected_turn_id，由 Daemon 权威排队
	ack2, err := sendDeliverTurn(t, a, "cmd-auto-2", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "queued-auto", nil)
	if err != nil {
		t.Fatalf("auto running failed: %v", err)
	}
	if ack2.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED || ack2.GetDeliveryId() != "cmd-auto-2" {
		t.Fatalf("unexpected ack2: %+v", ack2)
	}

	// 3. 运行态 INSERT 无需 expected_turn_id，走原生 Steer
	ack3, err := sendDeliverTurn(t, a, "cmd-insert-1", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "steer-now", nil)
	if err != nil {
		t.Fatalf("insert running failed: %v", err)
	}
	if ack3.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING {
		t.Fatalf("unexpected ack3: %+v", ack3)
	}
	select {
	case in := <-h.inserted:
		if in != ack1.GetTurnId()+":steer-now" {
			t.Fatalf("unexpected steer payload: %s", in)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for native steer")
	}

	// 4. 重复同 client_cmd_id 重试返回 DUPLICATE 且不重复执行
	dup, err := sendDeliverTurn(t, a, "cmd-auto-2", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "queued-auto", nil)
	if err != nil {
		t.Fatalf("duplicate retry failed: %v", err)
	}
	if dup.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE || dup.GetSeq() != ack2.GetSeq() {
		t.Fatalf("unexpected dup ack: %+v", dup)
	}

	// 5. GetCommandResult 查到权威结果
	res, err := a.GetCommandResult(context.Background(), "cmd-auto-2")
	if err != nil || !res.GetFound() || res.GetDeliveryId() != "cmd-auto-2" {
		t.Fatalf("GetCommandResult failed: res=%+v err=%v", res, err)
	}
}

func TestBug0106InsertNeverImplicitlyInterruptsWhenUnsupported(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "no-steer.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := &deliveryHarness{
		mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: false}),
		started:            make(chan contracts.TurnInput, 4),
		inserted:           make(chan string, 4),
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(context.Background()) })

	if _, err := sendDeliverTurn(t, a, "cmd-1", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "running-turn", nil); err != nil {
		t.Fatal(err)
	}
	<-h.started

	if _, err := sendDeliverTurn(t, a, "cmd-insert-unsupported", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "try-insert", nil); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented when steer unsupported, got: %v", err)
	}
	if h.interrupts.Load() != 0 {
		t.Fatalf("INSERT must never implicitly interrupt, got %d interrupts", h.interrupts.Load())
	}
}

func TestBug0106SendNowAndManageDeliveryActions(t *testing.T) {
	a, h, _ := deliveryFixture(t, false)
	if _, err := sendDeliverTurn(t, a, "cmd-1", corev1.DeliveryIntent_DELIVERY_INTENT_AUTO, "first", nil); err != nil {
		t.Fatal(err)
	}
	<-h.started

	// 排队两条消息 q1, q2
	q1, err := sendDeliverTurn(t, a, "q1", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "msg-q1", nil)
	if err != nil {
		t.Fatal(err)
	}
	q2, err := sendDeliverTurn(t, a, "q2", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "msg-q2", nil)
	if err != nil {
		t.Fatal(err)
	}

	// CAS 版本错配被拒
	wrongRev := q1.GetStateRevision()
	ctx := context.Background()
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "m-wrong-rev",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{
				PromoteDeliveryId:     "q2",
				ExpectedQueueRevision: &wrongRev,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected revision mismatch FailedPrecondition, got: %v", err)
	}

	// 正确 CAS 置顶 q2
	curRev := q2.GetStateRevision()
	promResp, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "m-promote",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{
				PromoteDeliveryId:     "q2",
				ExpectedQueueRevision: &curRev,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("promote failed: %v", err)
	}

	// pause_queue
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "m-pause",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{PauseQueue: true},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"}); err != nil {
		t.Fatalf("pause_queue failed: %v", err)
	}

	// reorder_delivery_ids 恢复为 [q1, q2]
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "m-reorder",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{ReorderDeliveryIds: []string{"q1", "q2"}},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"}); err != nil {
		t.Fatalf("reorder failed: %v", err)
	}

	// dispatch_now_delivery_id 立刻发送 q2：服务端中断当前轮并直接启动 q2
	dispResp, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "m-dispatch-now",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{DispatchNowDeliveryId: "q2"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("dispatch_now failed: %v", err)
	}
	if dispResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED {
		t.Fatalf("unexpected dispatch_now disposition: %+v (prev rev=%d)", dispResp, promResp.GetStateRevision())
	}
	if h.interrupts.Load() != 1 {
		t.Fatalf("expected 1 interrupt for dispatch_now, got %d", h.interrupts.Load())
	}
	if got := <-h.started; got.Prompt != "msg-q2" {
		t.Fatalf("expected msg-q2 started immediately, got %+v", got)
	}

	// SEND_NOW 直接发新消息：中断 msg-q2 并立即启动 urgent
	urgentResp, err := sendDeliverTurn(t, a, "cmd-urgent", corev1.DeliveryIntent_DELIVERY_INTENT_SEND_NOW, "urgent-now", nil)
	if err != nil {
		t.Fatalf("SEND_NOW failed: %v", err)
	}
	if urgentResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED {
		t.Fatalf("unexpected SEND_NOW ack: %+v", urgentResp)
	}
	if h.interrupts.Load() != 2 {
		t.Fatalf("expected 2 interrupts after SEND_NOW, got %d", h.interrupts.Load())
	}
	if got := <-h.started; got.Prompt != "urgent-now" {
		t.Fatalf("expected urgent-now started immediately, got %+v", got)
	}
}
