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

func sendInsertNowFromQueue(
	t *testing.T,
	a *SessionActor,
	cmdID string,
	deliveryID string,
) (*corev1.SendSessionCommandResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	return a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: cmdID,
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{
				InsertNowDeliveryId: deliveryID,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
}

func TestBug0138DirectInsertAndQueueOrderWithoutInterrupt(t *testing.T) {
	a, h, store := deliveryFixture(t, true)
	if !a.capabilities().GetSupportsSteer() || a.capabilities().GetSteerCapability() != corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER {
		t.Fatalf("native steer harness must expose NATIVE_STEER and SupportsSteer=true: %+v", a.capabilities())
	}

	// 1. 启动任务 A。
	startAck := submitDelivery(t, a, "start", "cmd-a", "task-A", "")
	turnA := startAck.GetTurnId()
	first := <-h.started
	if first.Prompt != "task-A" {
		t.Fatalf("unexpected first prompt: %+v", first)
	}

	// 2. 排队 C，再直接同轮插入 B。
	enqAck, err := sendDeliverTurn(t, a, "cmd-c", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "task-C", nil)
	if err != nil || enqAck.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED {
		t.Fatalf("enqueue C failed: ack=%+v err=%v", enqAck, err)
	}
	insAck, err := sendDeliverTurn(t, a, "cmd-b", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "supplement-B", &turnA)
	if err != nil || insAck.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING {
		t.Fatalf("insert B failed: ack=%+v err=%v", insAck, err)
	}

	// 3. B 必须在 A 结束前被原生同轮消费一次，且零 Interrupt、零另起新轮。
	select {
	case got := <-h.inserted:
		if got != turnA+":supplement-B" {
			t.Fatalf("unexpected inserted text: %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("B was not consumed in-turn before A settled")
	}

	// 重复回执（相同 client_cmd_id）返回 DUPLICATE 且绝不二次消费。
	dupAck, err := sendDeliverTurn(t, a, "cmd-b", corev1.DeliveryIntent_DELIVERY_INTENT_INSERT, "supplement-B", &turnA)
	if err != nil || dupAck.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE {
		t.Fatalf("expected DUPLICATE on retry, got ack=%+v err=%v", dupAck, err)
	}

	// 工具完成与文本增量期间，C 绝不能抢跑，且零 Interrupt。
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallStarted, TurnID: turnA, ToolCallID: "t1", ToolName: "read"}
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallCompleted, TurnID: turnA, ToolCallID: "t1", ToolName: "read"}
	time.Sleep(40 * time.Millisecond)
	if h.interrupts.Load() != 0 || len(h.started) != 0 || len(h.inserted) != 0 {
		t.Fatalf("expected zero interrupts and no early C start: interrupts=%d started=%d extraInserted=%d",
			h.interrupts.Load(), len(h.started), len(h.inserted))
	}

	// 4. 仅当 A 正常结束后，C 才作为下一轮发送一次。
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: turnA, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	select {
	case next := <-h.started:
		if next.Prompt != "task-C" || next.TurnID == turnA {
			t.Fatalf("unexpected follow-up C turn: %+v", next)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("queued C was not dispatched after A completed")
	}

	if h.interrupts.Load() != 0 {
		t.Fatalf("expected zero interrupts across full A/B/C flow, got %d", h.interrupts.Load())
	}

	// 验证落盘事件中不存在 user_requested 中断，且存在 B 的 steer_committed。
	snap, err := store.GetSnapshotDataWindow(t.Context(), "s", 20, 80)
	if err != nil {
		t.Fatal(err)
	}
	var steerCommitted int
	for _, ev := range snap.RecentEvents {
		if sc := ev.Frame.GetSteerCommitted(); sc != nil && sc.GetText() == "supplement-B" {
			steerCommitted++
		}
		if ts := ev.Frame.GetTurnSettled(); ts != nil && ts.GetStatus() == corev1.TurnStatus_TURN_STATUS_ABORTED {
			t.Fatalf("unexpected aborted turn event: %+v", ts)
		}
	}
	if steerCommitted != 1 {
		t.Fatalf("expected exactly 1 steer_committed for B, got %d", steerCommitted)
	}
}

func TestBug0138QueuedMessageInsertNowWithoutInterrupt(t *testing.T) {
	a, h, store := deliveryFixture(t, true)
	turnA := submitDelivery(t, a, "start", "cmd-a", "task-A", "").GetTurnId()
	<-h.started

	// 先把 B 和 C 依次排队。
	if _, err := sendDeliverTurn(t, a, "cmd-b", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "queued-B", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := sendDeliverTurn(t, a, "cmd-c", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "queued-C", nil); err != nil {
		t.Fatal(err)
	}

	// 将已排队的 B 转为不中断的「插入当前轮」。
	insResp, err := sendInsertNowFromQueue(t, a, "mgr-insert-b", "cmd-b")
	if err != nil {
		t.Fatalf("insert_now_delivery_id failed: %v", err)
	}
	if insResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING || insResp.GetTurnId() != turnA {
		t.Fatalf("unexpected insert_now response: %+v", insResp)
	}

	// 幂等重试同一管理命令 ID 必须返回 DUPLICATE 且不重复触发 SteerTurn。
	dupResp, err := sendInsertNowFromQueue(t, a, "mgr-insert-b", "cmd-b")
	if err != nil || dupResp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE {
		t.Fatalf("expected duplicate ack for insert_now retry, got resp=%+v err=%v", dupResp, err)
	}

	select {
	case got := <-h.inserted:
		if got != turnA+":queued-B" {
			t.Fatalf("unexpected inserted queued message: %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("queued B was not consumed in-turn after insert_now")
	}

	if h.interrupts.Load() != 0 || len(h.started) != 0 {
		t.Fatalf("queue-to-insert must not interrupt or start new turn: interrupts=%d started=%d", h.interrupts.Load(), len(h.started))
	}

	// 等待 steer 结果落盘后，确认队列仅剩 C，且 A 结束后只发 C。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := store.ListDeliveries(t.Context(), "s")
		if err == nil && len(rows) == 1 && rows[0].ClientCmdID == "cmd-c" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: turnA, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
	select {
	case next := <-h.started:
		if next.Prompt != "queued-C" {
			t.Fatalf("expected remaining queued C, got %+v", next)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("remaining queued C did not start after A completed")
	}
	if h.interrupts.Load() != 0 {
		t.Fatalf("expected 0 interrupts, got %d", h.interrupts.Load())
	}
}

func TestBug0138InsertGuardsPreserveQueueAndNeverInterrupt(t *testing.T) {
	t.Run("unsupported harness preserves queued item", func(t *testing.T) {
		a, h, store, _ := boundaryFixture(t)
		_, err := sendInsertNowFromQueue(t, a, "mgr-unsup", "c")
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("expected Unimplemented, got %v", err)
		}
		if len(h.stops) != 0 || h.interrupts.Load() != 0 {
			t.Fatalf("unexpected stop or interrupt: stops=%d interrupts=%d", len(h.stops), h.interrupts.Load())
		}
		rows, err := store.ListDeliveries(t.Context(), "s")
		if err != nil || len(rows) != 1 || rows[0].ClientCmdID != "c" || rows[0].State != "pending" {
			t.Fatalf("queued item must remain pending untouched: rows=%+v err=%v", rows, err)
		}
	})

	t.Run("attachment or model override rejected without losing message", func(t *testing.T) {
		a, h, store := deliveryFixture(t, true)
		turnA := submitDelivery(t, a, "start", "cmd-a", "task-A", "").GetTurnId()
		<-h.started

		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		// 1) 直接插入带模型覆盖应被拒绝且不落队。
		_, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   "s",
			ClientCmdId: "ins-model",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent: corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
					Content: &corev1.SubmitTurnCommand{
						Prompt:        "switch-model-insert",
						ModelProvider: "openai",
						ModelId:       "gpt-5",
					},
					ExpectedTurnId: &turnA,
				},
			},
		}, ClientIdentity{Kind: "desktop", ID: "desk"})
		if status.Code(err) != codes.Unimplemented {
			t.Fatalf("expected Unimplemented for model override insert, got %v", err)
		}

		// 2) 排队一条带模型覆盖的消息，随后尝试队列转同轮插入应被拒绝且保留原排队项。
		_, err = a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   "s",
			ClientCmdId: "enq-model",
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent: corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE,
					Content: &corev1.SubmitTurnCommand{
						Prompt:        "queued-with-model",
						ModelProvider: "openai",
						ModelId:       "gpt-5",
					},
				},
			},
		}, ClientIdentity{Kind: "desktop", ID: "desk"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sendInsertNowFromQueue(t, a, "mgr-model", "enq-model"); status.Code(err) != codes.Unimplemented {
			t.Fatalf("expected Unimplemented for queued rich item insert_now, got %v", err)
		}
		rows, err := store.ListDeliveries(t.Context(), "s")
		if err != nil || len(rows) != 1 || rows[0].ClientCmdID != "enq-model" || rows[0].State != "pending" {
			t.Fatalf("rich queued item must stay pending: rows=%+v err=%v", rows, err)
		}
	})

	t.Run("pending approval defers insert_now without bypassing approval or interrupting", func(t *testing.T) {
		a, h, store := deliveryFixture(t, true)
		turnA := submitDelivery(t, a, "start", "cmd-a", "task-A", "").GetTurnId()
		<-h.started
		if _, err := sendDeliverTurn(t, a, "cmd-q", corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE, "queued-during-approval", nil); err != nil {
			t.Fatal(err)
		}
		h.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventApprovalRequested,
			TurnID:     turnA,
			ApprovalID: "apr-0138",
			ToolName:   "bash",
		}
		// 等待 approval_requested 落盘进入 Actor 状态（避免直接并发读 Actor 内部字段触发 race）。
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			evs, listErr := store.ListEventsAfter(t.Context(), "s", 0, 50)
			if listErr == nil {
				found := false
				for _, ev := range evs {
					if ev.EventType == "approval_requested" {
						found = true
						break
					}
				}
				if found {
					break
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		resp, err := sendInsertNowFromQueue(t, a, "mgr-apr-final", "cmd-q")
		if err != nil {
			t.Fatalf("expected deferred insert_now acceptance during approval, got %v", err)
		}
		if resp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL {
			t.Fatalf("expected WAITING_APPROVAL disposition during pending approval, got %+v", resp)
		}
		// 审批未决期间绝不能提前发往驱动、绕过审批或触发中断。
		time.Sleep(30 * time.Millisecond)
		if h.interrupts.Load() != 0 || len(h.inserted) != 0 {
			t.Fatalf("must not interrupt or dispatch steer before approval resolves: interrupts=%d inserted=%d", h.interrupts.Load(), len(h.inserted))
		}
		rows, err := store.ListDeliveries(t.Context(), "s")
		if err != nil || len(rows) != 1 || rows[0].ClientCmdID != "cmd-q" || rows[0].State != "pending" {
			t.Fatalf("deferred insert item must remain pending during approval: rows=%+v err=%v", rows, err)
		}
	})

	t.Run("idle session without active turn rejects insert_now cleanly", func(t *testing.T) {
		store, err := storage.Open(filepath.Join(t.TempDir(), "idle.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX}
		if err = store.CreateSession(t.Context(), rec); err != nil {
			t.Fatal(err)
		}
		h := &deliveryHarness{
			mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true}),
			started:            make(chan contracts.TurnInput, 8),
			inserted:           make(chan string, 8),
		}
		a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
		t.Cleanup(func() { _ = a.Close(context.Background()) })

		if _, err := sendInsertNowFromQueue(t, a, "mgr-idle", "nonexistent"); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("expected FailedPrecondition when idle, got %v", err)
		}
	})
}
