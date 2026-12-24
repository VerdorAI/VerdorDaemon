package daemon

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type spyRollbackCoordinator struct {
	stubDeliveryRollbackCoordinator
	setStrategyCalls atomic.Int32
	lastStrategy     atomic.Value
}

type boxedStrategy struct {
	s contracts.RollbackStrategy
}

func (c *spyRollbackCoordinator) SetStrategy(strategy contracts.RollbackStrategy) {
	c.setStrategyCalls.Add(1)
	c.lastStrategy.Store(boxedStrategy{s: strategy})
}

type spyRollbackFactory struct {
	coord contracts.SessionRollbackCoordinator
}

func (f *spyRollbackFactory) NewCoordinator(
	string,
	corev1.HarnessKind,
	contracts.RollbackStrategy,
	contracts.Store,
	int,
	func(),
) contracts.SessionRollbackCoordinator {
	return f.coord
}

func (f *spyRollbackFactory) CollectAllPurges(
	context.Context,
	contracts.RollbackStore,
	*contracts.SessionRecord,
	contracts.RollbackStrategy,
) ([]contracts.PendingExternalPurge, error) {
	return nil, nil
}

func (f *spyRollbackFactory) PruneWorkspaceCheckpoints(
	context.Context,
	contracts.RollbackStore,
	*contracts.SessionRecord,
	contracts.WorkspaceCheckpointer,
) {
}

type dummyHibernateHarness struct {
	events chan contracts.CanonicalEvent
}

func (h *dummyHibernateHarness) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
}
func (h *dummyHibernateHarness) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsSessionResume: true}
}
func (h *dummyHibernateHarness) ExternalSessionID() string { return "ext-hib-1" }
func (h *dummyHibernateHarness) Events() <-chan contracts.CanonicalEvent {
	return h.events
}
func (h *dummyHibernateHarness) StartTurn(context.Context, contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: "t1", ExternalSessionID: "ext-hib-1"}, nil
}
func (h *dummyHibernateHarness) Steer(context.Context, string) error    { return contracts.ErrUnsupported }
func (h *dummyHibernateHarness) FollowUp(context.Context, string) error { return contracts.ErrUnsupported }
func (h *dummyHibernateHarness) Interrupt(context.Context, string, string) error {
	return nil
}
func (h *dummyHibernateHarness) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error {
	return nil
}
func (h *dummyHibernateHarness) Close(context.Context) error { return nil }

func (h *dummyHibernateHarness) RollbackStrategy() contracts.RollbackStrategy {
	return dummyRollbackStrategy{}
}

type dummyRollbackStrategy struct{}

func (dummyRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{SupportsConversation: true, RequiresPreTurnCapture: true}
}
func (dummyRollbackStrategy) BeforeTurn(context.Context, int, string) (*contracts.TurnRollbackAnchor, error) {
	return nil, nil
}
func (dummyRollbackStrategy) Rollback(context.Context, bool, contracts.TurnRollbackAnchor, []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	return nil, nil
}
func (dummyRollbackStrategy) Redo(context.Context, contracts.RollbackRedoToken, []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	return nil, nil
}
func (dummyRollbackStrategy) BuildPurgeTargets([]contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	return nil
}

func TestHibernateIfIdle_ClearsRollbackStrategyReference(t *testing.T) {
	spy := &spyRollbackCoordinator{}
	h := &dummyHibernateHarness{events: make(chan contracts.CanonicalEvent, 4)}
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-hib-rb",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID:  "antigravity",
		},
		Harness:         h,
		RollbackFactory: &spyRollbackFactory{coord: spy},
	})
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = actor.Close(ctx)
	}()

	actor.syncRollbackCoordinator(h)
	if got, ok := spy.lastStrategy.Load().(boxedStrategy); !ok || got.s == nil {
		t.Fatalf("expected non-nil rollback strategy before hibernation")
	}

	hibernated := actor.HibernateIfIdle(context.Background(), 0, true)
	if !hibernated {
		t.Fatalf("expected HibernateIfIdle(forceLRU=true) to succeed")
	}

	got, ok := spy.lastStrategy.Load().(boxedStrategy)
	if !ok || got.s != nil {
		t.Fatalf("expected rollback coordinator strategy to be cleared to nil on hibernation, got %#v", got.s)
	}
}
