package daemon

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// deferAfterApprovalSteerHarness 模拟 Antigravity ACP 契约：权限未决期间拒绝 SteerTurnWithID，
// 仅在 ResolveApproval 写回底层之后受理同轮插入并在整轮完成时上报 CanonicalEventSteerConsumed。
type deferAfterApprovalSteerHarness struct {
	*mockHarnessSession

	mu               sync.Mutex
	approvalPending  bool
	order            []string
	steeredDelivery  string
	approvalResolved chan struct{}
	steerCalled      chan struct{}
	finishTurn       chan struct{}
}

var (
	_ contracts.HarnessSession            = (*deferAfterApprovalSteerHarness)(nil)
	_ delivery.TurnSteererWithID          = (*deferAfterApprovalSteerHarness)(nil)
	_ delivery.SteerConsumptionReporter   = (*deferAfterApprovalSteerHarness)(nil)
	_ delivery.SteerAfterApprovalResolver = (*deferAfterApprovalSteerHarness)(nil)
)

func newDeferAfterApprovalSteerHarness() *deferAfterApprovalSteerHarness {
	return &deferAfterApprovalSteerHarness{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &corev1.HarnessCapabilities{
			SupportsSteer:        true,
			SteerCapability:      corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER,
			SupportsStreaming:    true,
			SupportsToolApproval: true,
		}),
		approvalResolved: make(chan struct{}),
		steerCalled:      make(chan struct{}),
		finishTurn:       make(chan struct{}),
	}
}

func (*deferAfterApprovalSteerHarness) ReportsSteerConsumption() bool          { return true }
func (*deferAfterApprovalSteerHarness) DefersSteerUntilApprovalResolved() bool { return true }

func (h *deferAfterApprovalSteerHarness) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	h.mu.Lock()
	h.approvalPending = true
	h.mu.Unlock()
	go func() {
		h.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventToolCallStarted,
			TurnID:     input.TurnID,
			ToolCallID: "call-1",
			ToolName:   "run_command",
		}
		h.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventApprovalRequested,
			TurnID:     input.TurnID,
			ApprovalID: "apr-agy-1",
			ToolCallID: "call-1",
			ToolName:   "run_command",
		}
		<-h.approvalResolved
		<-h.steerCalled
		<-h.finishTurn
		h.mu.Lock()
		deliveryID := h.steeredDelivery
		h.mu.Unlock()
		if deliveryID != "" {
			h.events <- contracts.CanonicalEvent{
				Kind:   contracts.CanonicalEventSteerConsumed,
				TurnID: input.TurnID,
				ItemID: deliveryID,
			}
		}
		h.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnID:     input.TurnID,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		}
	}()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: "ext-agy"}, nil
}

func (h *deferAfterApprovalSteerHarness) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	h.mu.Lock()
	h.approvalPending = false
	h.order = append(h.order, "resolve_approval")
	h.mu.Unlock()
	close(h.approvalResolved)
	return nil
}

func (h *deferAfterApprovalSteerHarness) Steer(ctx context.Context, text string) error {
	return h.SteerTurn(ctx, "", text)
}

func (h *deferAfterApprovalSteerHarness) SteerTurn(ctx context.Context, turnID, text string) error {
	return h.SteerTurnWithID(ctx, turnID, "", text)
}

func (h *deferAfterApprovalSteerHarness) SteerTurnWithID(_ context.Context, _, deliveryID, _ string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.approvalPending {
		h.order = append(h.order, "steer_rejected_while_pending")
		return errors.New("the running prompt is waiting for a permission or question answer")
	}
	h.order = append(h.order, "steer_after_approval")
	h.steeredDelivery = deliveryID
	select {
	case <-h.steerCalled:
	default:
		close(h.steerCalled)
	}
	return nil
}

func TestSessionActor_DefersSteerUntilApprovalResolvedForAntigravity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store, err := storage.Open(filepath.Join(t.TempDir(), "agy-approval-steer.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	h := newDeferAfterApprovalSteerHarness()
	rec := &contracts.SessionRecord{
		SessionID:     "sess-agy-apr",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}
	actor := NewSessionActor(SessionActorConfig{
		Session:   rec,
		Store:     store,
		Approvals: NewApprovalBroker(store),
		Harness:   h,
	})
	t.Cleanup(func() { _ = actor.Close(context.Background()) })

	client := ClientIdentity{ID: "c1"}
	submitResp, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-A",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run command"},
		},
	}, client)
	if err != nil {
		t.Fatalf("submit turn failed: %v", err)
	}
	turnID := submitResp.GetTurnId()

	waitStoredEvent := func(kind string) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			evs, err := store.ListEventsAfter(ctx, rec.SessionID, 0, 200)
			if err == nil {
				for _, ev := range evs {
					if ev.EventType == kind {
						return
					}
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for stored event kind=%q", kind)
	}
	waitStoredEvent("approval_requested")

	// 审批未决期间提交同轮插入：应暂存到 steerDeferred，不提前调用驱动。
	deliverResp, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-B",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content:        &corev1.SubmitTurnCommand{Prompt: "after command add summary"},
				Intent:         corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
				ExpectedTurnId: &turnID,
			},
		},
	}, client)
	if err != nil {
		t.Fatalf("deliver insert during approval failed: %v", err)
	}
	if deliverResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL {
		t.Fatalf("expected WAITING_APPROVAL disposition, got %v", deliverResp.GetDisposition())
	}

	// 批准工具调用：Antigravity 驱动必须先执行 ResolveApproval，随后才刷出 SteerTurnWithID。
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-approve",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: "apr-agy-1",
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}, client); err != nil {
		t.Fatalf("resolve approval failed: %v", err)
	}

	select {
	case <-h.steerCalled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for post-approval steer flush")
	}

	h.mu.Lock()
	order := append([]string(nil), h.order...)
	h.mu.Unlock()
	if len(order) != 2 || order[0] != "resolve_approval" || order[1] != "steer_after_approval" {
		t.Fatalf("expected [resolve_approval steer_after_approval], got %v", order)
	}

	close(h.finishTurn)
	waitStoredEvent("steer_committed")
	waitStoredEvent("turn_settled")
}
