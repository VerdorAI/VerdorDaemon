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

func manageOne(t *testing.T, a *SessionActor, client, cmd, ack, withdraw string) (*corev1.SendSessionCommandResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	return a.SendCommand(ctx, &corev1.SendSessionCommandRequest{SessionId: "s", ClientCmdId: cmd, Command: &corev1.SendSessionCommandRequest_ManageDelivery{ManageDelivery: &corev1.ManageDeliveryCommand{AcknowledgeDeliveryId: ack, WithdrawDeliveryId: withdraw}}}, ClientIdentity{Kind: "desktop", ID: client})
}

func TestDeliveryWithdrawByID(t *testing.T) {
	a, h, store, turn := boundaryFixture(t)
	submitDelivery(t, a, "follow", "c2", "C", turn)
	if _, err := manageOne(t, a, "other", "bad", "c", "b"); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	if _, err := manageOne(t, a, "other", "bad2", "c", ""); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	for _, id := range []string{"c", "b"} {
		ack, err := manageOne(t, a, "other", "take-"+id, "", id)
		if err != nil || len(ack.ClearedSteering)+len(ack.ClearedFollowUp) != 1 {
			t.Fatal(ack, err)
		}
		dup, err := manageOne(t, a, "other", "take-"+id, "", id)
		if err != nil || dup.Seq != ack.Seq || dup.Status != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE {
			t.Fatal(dup, err)
		}
		if _, err := manageOne(t, a, "alice", "take-"+id, "", id); status.Code(err) != codes.AlreadyExists {
			t.Fatal(err)
		}
		if _, err := manageOne(t, a, "alice", "again-"+id, "", id); status.Code(err) != codes.FailedPrecondition {
			t.Fatal(err)
		}
	}
	rows, err := store.ListDeliveries(t.Context(), "s")
	if err != nil || len(rows) != 1 || rows[0].ClientCmdID != "c2" {
		t.Fatal(rows, err)
	}
	h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED)
	if next := h.next(t); next.Prompt != "C" {
		t.Fatal(next)
	}
	if _, err := manageOne(t, a, "other", "late", "", "c2"); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
}

func TestDeliveryConcurrentWithdraw(t *testing.T) {
	a, h, store := deliveryFixture(t, false)
	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	submitDelivery(t, a, "follow", "pending", "keep exactly once", turn)
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, client := range []string{"phone", "desktop"} {
		go func() {
			<-start
			res, err := manageOne(t, a, client, "take-"+client, "", "pending")
			if err == nil && (len(res.ClearedFollowUp) != 1 || res.ClearedFollowUp[0] != "keep exactly once") {
				err = errors.New("missing withdrawn text")
			}
			results <- err
		}()
	}
	close(start)
	var wins, conflicts int
	for range 2 {
		err := <-results
		switch status.Code(err) {
		case codes.OK:
			wins++
		case codes.FailedPrecondition:
			conflicts++
		default:
			t.Fatal(err)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("wins=%d conflicts=%d", wins, conflicts)
	}
	row, err := store.GetDelivery(t.Context(), "s", "pending")
	if err != nil || row == nil || row.State != "cleared" {
		t.Fatal(row, err)
	}
}

func TestDeliveryRecoveryRequiresExplicitAcknowledgement(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(filepath.Join(t.TempDir(), "recovery.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir()}
	if err = store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}
	event := func() *contracts.StoredEvent {
		return &contracts.StoredEvent{SessionID: "s", EventType: "queue_updated", Frame: &corev1.SessionServerFrame{SessionId: "s", Event: &corev1.SessionServerFrame_QueueUpdated{QueueUpdated: &corev1.QueueUpdatedEvent{}}}}
	}
	for _, id := range []string{"lost", "denied", "unsent"} {
		state := "dispatching"
		if id == "unsent" {
			state = "pending"
		}
		_, err = store.AppendDeliveryTx(ctx, contracts.DeliveryRecord{SessionID: "s", ClientCmdID: id, Intent: "follow_up", State: state, Text: id}, event())
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err = store.UpdateDeliveriesTx(ctx, "s", []string{"denied"}, "rejected", event()); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = store.RecoverInterruptedDeliveries(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rec, err = store.GetSession(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store})
	defer a.Close(context.Background())
	pool := &DaemonCorePool{}
	snap, err := store.GetSnapshotDataWindow(ctx, "s", 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	q := pool.deliverySnapshot(snap)
	if !q.IssuesComplete || !q.Paused || len(q.Issues) != 2 || q.Issues[0].State != "unknown" || q.Issues[0].Text != "lost" || q.Issues[1].State != "rejected" || len(q.FollowUpIds) != 1 || q.FollowUpIds[0] != "unsent" {
		t.Fatal(q)
	}
	if _, err = manageOne(t, a, "desk", "x", "", "lost"); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	if _, err = manageOne(t, a, "desk", "y", "lost", ""); err != nil {
		t.Fatal(err)
	}
	if _, err = manageOne(t, a, "desk", "z", "", "unsent"); err != nil {
		t.Fatal(err)
	}
	rows, err := store.ListDeliveries(ctx, "s")
	if err != nil || len(rows) != 1 || rows[0].ClientCmdID != "denied" {
		t.Fatal(rows, err)
	}
}

type checkedBoundaryHarness struct {
	*boundaryHarness
	prepare func() error
}

func (h *checkedBoundaryHarness) PrepareTurn(context.Context, string, string) (contracts.PreparedTurn, error) {
	if h.prepare != nil {
		if err := h.prepare(); err != nil {
			return contracts.PreparedTurn{}, err
		}
	}
	return contracts.PreparedTurn{Start: h.StartTurn}, nil
}
func (h *checkedBoundaryHarness) ConfigOptions() []*corev1.SessionConfigOption { return nil }
func (h *checkedBoundaryHarness) SetConfigOption(_ context.Context, id, value string, _ bool, _ bool) ([]*corev1.SessionConfigOption, error) {
	return []*corev1.SessionConfigOption{{Id: id, Category: "mode", CurrentValue: value}}, nil
}

func TestDeliveryGuardDuringHandoff(t *testing.T) {
	for _, kind := range []string{"model-unavailable", "topology-changed", "hot-mode-switch"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			store, err := storage.Open(filepath.Join(t.TempDir(), "test.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}
			if err = store.CreateSession(ctx, rec); err != nil {
				t.Fatal(err)
			}
			h := &checkedBoundaryHarness{boundaryHarness: &boundaryHarness{deliveryHarness: &deliveryHarness{mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}), started: make(chan contracts.TurnInput, 8)}}}
			a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
			defer a.Close(context.Background())
			turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
			<-h.started
			submitDelivery(t, a, "steer", "b", "B", turn)
			submitDelivery(t, a, "follow", "c", "C", turn)
			switch kind {
			case "model-unavailable":
				h.prepare = func() error { return errors.New("model removed") }
			case "topology-changed":
				h.prepare = func() error { a.SyncProjectState("new", &contracts.ProjectDetails{}); return nil }
			case "hot-mode-switch":
				_, err = a.SendCommand(ctx, &corev1.SendSessionCommandRequest{SessionId: "s", ClientCmdId: "mode", Command: &corev1.SendSessionCommandRequest_SetConfigOption{SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "mode", Value: "yolo"}}}, ClientIdentity{})
				if err != nil {
					t.Fatal(err)
				}
			}
			h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED)
			deadline := time.Now().Add(3 * time.Second)
			for a.ActiveTurnID() != "" && len(h.started) == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if !a.delivery.paused.Load() || len(h.started) > 0 || a.ActiveTurnID() != "" {
				t.Fatal("unsafe continuation or no terminal")
			}
			clear := submitDelivery(t, a, "clear", "take", "", "")
			if len(clear.ClearedSteering) != 1 || len(clear.ClearedFollowUp) != 1 {
				t.Fatal(clear)
			}
		})
	}
}
