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

// boundaryHarness 模拟仅支持分段停止续跑（BoundaryStopper）的非原生引擎。
// 按 BUG 0138 约束：该类引擎不得冒充 SupportsSteer=true，也不得受理同轮插入并触发 StopAtBoundary。
type boundaryHarness struct {
	*deliveryHarness
	stops   chan string
	stopErr error
}

func (h *boundaryHarness) StopAtBoundary(_ context.Context, id string) error {
	h.stops <- id
	return h.stopErr
}

// cooperativeBoundaryHarness 模拟仅支持退出当前循环再另起一段（BoundaryGate，如 Bamboo）的非原生引擎。
type cooperativeBoundaryHarness struct {
	*deliveryHarness
	armed chan bool
}

func (h *cooperativeBoundaryHarness) SetBoundarySteer(_ string, pending bool) {
	select {
	case h.armed <- pending:
	default:
	}
}

func boundaryFixture(t *testing.T) (*SessionActor, *boundaryHarness, *storage.SQLiteStore, string) {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "boundary.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := &boundaryHarness{
		deliveryHarness: &deliveryHarness{
			mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}),
			started:            make(chan contracts.TurnInput, 8),
			inserted:           make(chan string, 8),
		},
		stops: make(chan string, 4),
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	if a.capabilities().GetSupportsSteer() || a.capabilities().GetSteerCapability() != corev1.SteerCapability_STEER_CAPABILITY_SEGMENT_RESUME {
		t.Fatalf("segment-resume harness must not advertise SupportsSteer=true: caps=%+v", a.capabilities())
	}
	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	submitDelivery(t, a, "follow", "c", "C", turn)
	return a, h, store, turn
}

func (h *boundaryHarness) end(id string, state corev1.TurnStatus) {
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: id, TurnStatus: state}
}
func (h *boundaryHarness) tool(id, name string, kind contracts.CanonicalEventKind) {
	h.events <- contracts.CanonicalEvent{Kind: kind, TurnID: id, ToolCallID: name, ToolName: "read"}
}
func (h *boundaryHarness) next(t *testing.T) contracts.TurnInput {
	t.Helper()
	select {
	case in := <-h.started:
		return in
	case <-time.After(3 * time.Second):
		t.Fatal("missing continuation")
		return contracts.TurnInput{}
	}
}

func TestBoundaryStopperRejectsInsertWithoutStoppingOrInterrupting(t *testing.T) {
	a, h, _, turn := boundaryFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	// 同轮插入必须被明确拒绝，严禁调用 StopAtBoundary 或 Interrupt，也不得把 B 静默转入排队。
	_, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "insert-b",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
				Content: &corev1.SubmitTurnCommand{
					Prompt: "B",
				},
				ExpectedTurnId: &turn,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented for segment-resume insert, got %v", err)
	}

	// 工具完成期间绝不能触发 StopAtBoundary，也不得抢跑发送排队消息 C。
	h.tool(turn, "read-1", contracts.CanonicalEventToolCallStarted)
	h.tool(turn, "read-1", contracts.CanonicalEventToolCallCompleted)
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: turn, TextDelta: "still-working"}
	time.Sleep(40 * time.Millisecond)
	if len(h.stops) != 0 || h.interrupts.Load() != 0 || len(h.started) != 0 {
		t.Fatalf("unexpected stop/interrupt/early-start: stops=%d interrupts=%d started=%d", len(h.stops), h.interrupts.Load(), len(h.started))
	}

	// 只有整轮正常结束后，排队消息 C 才被发送一次；被拒绝的 B 绝不会出现在下一轮。
	h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED)
	follow := h.next(t)
	if follow.Prompt != "C" || follow.TurnID == turn || len(h.started) != 0 {
		t.Fatalf("unexpected follow-up turn: %+v", follow)
	}
}

func TestCooperativeBoundaryRejectsInsertWithoutImpersonatingNativeSteer(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "coop.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := &cooperativeBoundaryHarness{
		deliveryHarness: &deliveryHarness{
			mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}),
			started:            make(chan contracts.TurnInput, 8),
			inserted:           make(chan string, 8),
		},
		armed: make(chan bool, 4),
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(context.Background()) })

	caps := a.capabilities()
	if caps.GetSupportsSteer() || caps.GetSteerCapability() != corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY {
		t.Fatalf("cooperative-boundary harness must not advertise SupportsSteer=true: caps=%+v", caps)
	}

	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, err = a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "insert-b",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:         corev1.DeliveryIntent_DELIVERY_INTENT_INSERT,
				Content:        &corev1.SubmitTurnCommand{Prompt: "B"},
				ExpectedTurnId: &turn,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented for cooperative-boundary insert, got %v", err)
	}
	if len(h.armed) != 0 || h.interrupts.Load() != 0 {
		t.Fatalf("expected no boundary arm or interrupt, armed=%d interrupts=%d", len(h.armed), h.interrupts.Load())
	}
}
