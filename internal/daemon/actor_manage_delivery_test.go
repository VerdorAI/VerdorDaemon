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
	submitDelivery(t, a, "follow", "b", "B", turn)
	submitDelivery(t, a, "follow", "c2", "C2", turn)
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
	if next := h.next(t); next.Prompt != "C2" {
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
			submitDelivery(t, a, "follow", "b", "B", turn)
			submitDelivery(t, a, "follow", "c", "C", turn)
			switch kind {
			case "model-unavailable":
				h.prepare = func() error { return errors.New("model removed") }
			case "topology-changed":
				a.SyncProjectState("new", &contracts.ProjectDetails{})
			case "hot-mode-switch":
				_, err = a.SendCommand(ctx, &corev1.SendSessionCommandRequest{SessionId: "s", ClientCmdId: "mode", Command: &corev1.SendSessionCommandRequest_SetConfigOption{SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "mode", Value: "yolo"}}}, ClientIdentity{})
				if err != nil {
					t.Fatal(err)
				}
			}
			h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED)
			deadline := time.Now().Add(3 * time.Second)
			for (a.ActiveTurnID() != "" || !a.delivery.paused.Load()) && len(h.started) == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if !a.delivery.paused.Load() || len(h.started) > 0 || a.ActiveTurnID() != "" {
				t.Fatal("unsafe continuation or no terminal")
			}
			clear := submitDelivery(t, a, "clear", "take", "", "")
			if len(clear.ClearedFollowUp) != 2 {
				t.Fatal(clear)
			}
		})
	}
}

func TestDeliveryFollowUpInsertKeepsEngineOrder(t *testing.T) {
	a, h, store := deliveryFixture(t, false)
	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	h.events <- contracts.CanonicalEvent{
		TurnID:         turn,
		Kind:           contracts.CanonicalEventQueueUpdated,
		QueuedFollowUp: []string{"engine-q"},
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, err := store.GetSnapshotDataWindow(t.Context(), "s", 10, 20)
		if err == nil && len(snap.RecentEvents) > 0 {
			last := snap.RecentEvents[len(snap.RecentEvents)-1]
			if q := last.Frame.GetQueueUpdated(); q != nil && len(q.GetFollowUp()) == 1 && q.GetFollowUp()[0] == "engine-q" {
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
	submitDelivery(t, a, "follow", "c", "host-q", turn)
	snap, err := store.GetSnapshotDataWindow(t.Context(), "s", 10, 20)
	if err != nil || len(snap.RecentEvents) == 0 {
		t.Fatal(snap, err)
	}
	q := snap.RecentEvents[len(snap.RecentEvents)-1].Frame.GetQueueUpdated()
	if q == nil || len(q.GetFollowUpIds()) != 1 || q.GetFollowUpIds()[0] != "c" ||
		len(q.GetFollowUp()) != 2 || q.GetFollowUp()[0] != "host-q" || q.GetFollowUp()[1] != "engine-q" {
		t.Fatalf("FollowUp and FollowUpIds misaligned: %+v", q)
	}
}

type workspaceSyncDeliveryHarness struct {
	*boundaryHarness
}

func (h *workspaceSyncDeliveryHarness) NeedsWorkspaceReopen([]string) bool { return true }

func TestDeliveryPausedDuringPendingWorkspaceSync(t *testing.T) {
	ctx := t.Context()
	store, err := storage.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP}
	if err = store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}
	h := &workspaceSyncDeliveryHarness{
		boundaryHarness: &boundaryHarness{
			deliveryHarness: &deliveryHarness{
				mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}),
				started:            make(chan contracts.TurnInput, 8),
			},
		},
	}
	a := NewSessionActor(SessionActorConfig{
		Session: rec,
		Store:   store,
		Harness: h,
	})
	defer a.Close(context.Background())

	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	submitDelivery(t, a, "follow", "c", "C", turn)

	// 模拟挂载撤权瞬间：进入 800ms 防抖窗口，此时 pendingWorkspaceSync != nil 且尚未重开 Harness。
	a.QueueTopologyUpdate("detached repo", &contracts.ProjectDetails{
		Project: &contracts.ProjectRecord{ProjectID: "p1"},
	})
	h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED)

	deadline := time.Now().Add(3 * time.Second)
	for (a.ActiveTurnID() != "" || !a.delivery.paused.Load()) && len(h.started) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !a.delivery.paused.Load() || len(h.started) > 0 || a.ActiveTurnID() != "" {
		t.Fatalf("follow-up must pause during pending workspace sync: paused=%v started=%d active=%q",
			a.delivery.paused.Load(), len(h.started), a.ActiveTurnID())
	}
}

type stubDeliveryRollbackCoordinator struct{}

func (stubDeliveryRollbackCoordinator) SetStrategy(contracts.RollbackStrategy) {}
func (stubDeliveryRollbackCoordinator) SetWorkspace(contracts.WorkspaceScope, contracts.WorkspaceCheckpointer) {
}
func (stubDeliveryRollbackCoordinator) SetMaxCheckpoints(int)              {}
func (stubDeliveryRollbackCoordinator) SetHeavyPreForkMaxCheckpoints(int)  {}
func (stubDeliveryRollbackCoordinator) ScheduleIdlePreFork(context.Context, string) {}
func (stubDeliveryRollbackCoordinator) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{SupportsConversation: true}
}
func (stubDeliveryRollbackCoordinator) NeedsHarnessForRollback(corev1.RollbackMode) bool {
	return false
}
func (stubDeliveryRollbackCoordinator) NeedsHarnessForRedo(context.Context, uint32) bool {
	return false
}
func (stubDeliveryRollbackCoordinator) PrepareTurn(context.Context, int, string, uint64) error {
	return nil
}
func (stubDeliveryRollbackCoordinator) FinalizeTurn(context.Context, string) error { return nil }
func (stubDeliveryRollbackCoordinator) ListCheckpoints(context.Context, bool) (*corev1.ListTurnCheckpointsResponse, error) {
	return &corev1.ListTurnCheckpointsResponse{}, nil
}
func (stubDeliveryRollbackCoordinator) ListCheckpointsWithOptions(context.Context, contracts.ListCheckpointsOptions) (*corev1.ListTurnCheckpointsResponse, error) {
	return &corev1.ListTurnCheckpointsResponse{}, nil
}
func (stubDeliveryRollbackCoordinator) GetCheckpointDetail(context.Context, *corev1.GetTurnCheckpointDetailRequest) (*corev1.GetTurnCheckpointDetailResponse, error) {
	return &corev1.GetTurnCheckpointDetailResponse{}, nil
}
func (stubDeliveryRollbackCoordinator) GetCheckpointDiff(context.Context, *corev1.GetTurnCheckpointDiffRequest) (*corev1.GetTurnCheckpointDiffResponse, error) {
	return &corev1.GetTurnCheckpointDiffResponse{}, nil
}
func (stubDeliveryRollbackCoordinator) Rollback(context.Context, string, uint32, corev1.RollbackMode, bool) (*contracts.RollbackOutcome, error) {
	return &contracts.RollbackOutcome{Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY, EventSeq: 1}, nil
}
func (stubDeliveryRollbackCoordinator) Redo(context.Context, uint32) (*contracts.RedoOutcome, error) {
	return &contracts.RedoOutcome{LastMode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY, EventSeq: 2}, nil
}

type stubDeliveryRollbackFactory struct{}

func (stubDeliveryRollbackFactory) NewCoordinator(string, corev1.HarnessKind, contracts.RollbackStrategy, contracts.Store, int, func()) contracts.SessionRollbackCoordinator {
	return stubDeliveryRollbackCoordinator{}
}
func (stubDeliveryRollbackFactory) CollectAllPurges(context.Context, contracts.RollbackStore, *contracts.SessionRecord, contracts.RollbackStrategy) ([]contracts.PendingExternalPurge, error) {
	return nil, nil
}
func (stubDeliveryRollbackFactory) PruneWorkspaceCheckpoints(context.Context, contracts.RollbackStore, *contracts.SessionRecord, contracts.WorkspaceCheckpointer) {
}

func TestDeliveryPausedAfterRollback(t *testing.T) {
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
	h := &deliveryHarness{
		mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}),
		started:            make(chan contracts.TurnInput, 8),
	}
	a := NewSessionActor(SessionActorConfig{
		Session:         rec,
		Store:           store,
		Harness:         h,
		RollbackFactory: stubDeliveryRollbackFactory{},
	})
	defer a.Close(context.Background())

	// 制造一条尚未暂停的待发 FollowUp（先入队，再通过未触发续跑的路径保持空闲待回退）。
	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	submitDelivery(t, a, "follow", "c", "C", turn)
	h.events <- contracts.CanonicalEvent{TurnID: turn, Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_FAILED, ErrorMessage: "boom"}
	deadline := time.Now().Add(3 * time.Second)
	for a.ActiveTurnID() != "" && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// 手动模拟未暂停状态下的回退调用，验证 Rollback 自身必定调用 pauseDeliveries 冻结旧队列。
	a.delivery.paused.Store(false)
	if _, err := a.RollbackSession(ctx, &corev1.RollbackSessionRequest{SessionId: "s", Steps: 1, Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY}); err != nil {
		t.Fatal(err)
	}
	if !a.delivery.paused.Load() {
		t.Fatal("rollback must freeze pending deliveries")
	}
}
