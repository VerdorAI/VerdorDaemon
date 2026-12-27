package daemon

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type proxyTestHarness struct {
	kind       corev1.HarnessKind
	events     chan contracts.CanonicalEvent
	closeCount atomic.Int32
}

func (h *proxyTestHarness) Kind() corev1.HarnessKind { return h.kind }
func (h *proxyTestHarness) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsSessionResume: true}
}
func (h *proxyTestHarness) ExternalSessionID() string                { return "ext-proxy-1" }
func (h *proxyTestHarness) Events() <-chan contracts.CanonicalEvent  { return h.events }
func (h *proxyTestHarness) StartTurn(_ context.Context, _ contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: "turn-active-1", ExternalSessionID: "ext-proxy-1"}, nil
}
func (h *proxyTestHarness) Steer(context.Context, string) error    { return contracts.ErrUnsupported }
func (h *proxyTestHarness) FollowUp(context.Context, string) error { return contracts.ErrUnsupported }
func (h *proxyTestHarness) Interrupt(context.Context, string, string) error {
	return nil
}
func (h *proxyTestHarness) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error {
	return nil
}
func (h *proxyTestHarness) Close(context.Context) error {
	h.closeCount.Add(1)
	return nil
}

type spyInvalidatableProvider struct {
	invalidateAllCalls atomic.Int32
	evictCalls         atomic.Int32
}

func (p *spyInvalidatableProvider) ListHarnesses(context.Context, bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}
func (p *spyInvalidatableProvider) OpenSession(context.Context, contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return nil, contracts.ErrUnsupported
}
func (p *spyInvalidatableProvider) InvalidateAll() {
	p.invalidateAllCalls.Add(1)
}
func (p *spyInvalidatableProvider) LivePooledProcessCount() int { return 0 }
func (p *spyInvalidatableProvider) EvictIdlePooledProcesses(context.Context, time.Duration, int) int {
	p.evictCalls.Add(1)
	return 0
}
func (p *spyInvalidatableProvider) Close(context.Context) error { return nil }

func TestDaemonCorePool_OnNetworkProxyChanged_HibernatesIdleAndDefersActiveTurn(t *testing.T) {
	ctx := context.Background()
	prov := &spyInvalidatableProvider{}
	pool := NewDaemonCorePool(CorePoolConfig{
		Harnesses: prov,
	})
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = pool.Close(cctx)
	}()

	idleExt := &proxyTestHarness{
		kind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		events: make(chan contracts.CanonicalEvent, 8),
	}
	idleActor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-proxy-idle-claude",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			ProviderID:  "claude-code",
		},
		Harness: idleExt,
	})

	activeExt := &proxyTestHarness{
		kind:   corev1.HarnessKind_HARNESS_KIND_PI,
		events: make(chan contracts.CanonicalEvent, 8),
	}
	activeActor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-proxy-active-pi",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI,
			ProviderID:  "pi",
		},
		Harness: activeExt,
	})

	bambooH := &proxyTestHarness{
		kind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		events: make(chan contracts.CanonicalEvent, 8),
	}
	bambooActor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-proxy-bamboo",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			ProviderID:  "bamboo",
		},
		Harness: bambooH,
	})

	pool.mu.Lock()
	pool.actors[idleActor.sessionID] = idleActor
	pool.actors[activeActor.sessionID] = activeActor
	pool.actors[bambooActor.sessionID] = bambooActor
	pool.mu.Unlock()

	// 让 activeActor 启动一个真实进行中的回合，验证代理切换绝不强杀正在生成的回复。
	ack, err := activeActor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   activeActor.sessionID,
		ClientCmdId: "cmd-active-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"},
		},
	}, ClientIdentity{})
	if err != nil {
		t.Fatalf("SubmitTurn failed: %v", err)
	}
	activeTurnID := ack.GetTurnId()
	if activeTurnID == "" {
		t.Fatal("expected non-empty active turn ID from SubmitTurn")
	}

	pool.OnNetworkProxyChanged(ctx)

	if prov.invalidateAllCalls.Load() != 1 {
		t.Fatalf("expected InvalidateAll called once, got %d", prov.invalidateAllCalls.Load())
	}
	if prov.evictCalls.Load() != 1 {
		t.Fatalf("expected EvictIdlePooledProcesses called once, got %d", prov.evictCalls.Load())
	}
	if idleActor.HasLiveHarness() {
		t.Fatal("expected idle external harness actor to hibernate immediately on proxy change")
	}
	if !bambooActor.HasLiveHarness() {
		t.Fatal("expected Bamboo actor to remain live (uses DynamicTransport without restart)")
	}
	if !activeActor.HasLiveHarness() || !activeActor.hibernateAfterTurn.Load() {
		t.Fatalf("expected active turn actor to stay live with hibernateAfterTurn=true, live=%v flag=%v",
			activeActor.HasLiveHarness(), activeActor.hibernateAfterTurn.Load())
	}

	// 回合自然结束后，activeActor 必须自动休眠释放旧代理进程。
	activeExt.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     activeTurnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !activeActor.HasLiveHarness() && !activeActor.hibernateAfterTurn.Load() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if activeActor.HasLiveHarness() {
		t.Fatal("expected active external actor to hibernate automatically after turn settled")
	}
	if activeActor.hibernateAfterTurn.Load() {
		t.Fatal("expected hibernateAfterTurn flag cleared after hibernation")
	}
}

func TestDaemonCorePool_OnNetworkProxyChanged_WakingRaceAndFreshWakeNoDoubleHibernate(t *testing.T) {
	ctx := context.Background()
	prov := &spyInvalidatableProvider{}
	pool := NewDaemonCorePool(CorePoolConfig{Harnesses: prov})
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = pool.Close(cctx)
	}()

	wakeStarted := make(chan struct{})
	releaseWake := make(chan struct{})
	var wakeCount atomic.Int32
	var firstHarness, secondHarness *proxyTestHarness

	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-proxy-waking-race",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			ProviderID:  "claude-code",
		},
		OnEnsureHarness: func(_ context.Context, _ contracts.SessionRecord) (contracts.HarnessSession, string, error) {
			n := wakeCount.Add(1)
			h := &proxyTestHarness{
				kind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
				events: make(chan contracts.CanonicalEvent, 8),
			}
			if n == 1 {
				firstHarness = h
				close(wakeStarted)
				<-releaseWake
			} else {
				secondHarness = h
			}
			return h, "", nil
		},
	})

	pool.mu.Lock()
	pool.actors[actor.sessionID] = actor
	pool.mu.Unlock()

	// 1. 触发首次懒唤醒，在 onEnsureHarness 阻塞期间（h==nil && waking==true）触发 OnNetworkProxyChanged。
	wakeDone := make(chan error, 1)
	go func() {
		wakeDone <- actor.EnsureHarness(ctx)
	}()
	<-wakeStarted

	pool.OnNetworkProxyChanged(ctx)
	if !actor.hibernateAfterTurn.Load() {
		t.Fatal("expected OnNetworkProxyChanged during waking to mark hibernateAfterTurn=true")
	}

	close(releaseWake)
	if err := <-wakeDone; err != nil {
		t.Fatalf("first EnsureHarness failed: %v", err)
	}
	if !actor.HasLiveHarness() || !actor.hibernateAfterTurn.Load() {
		t.Fatalf("expected stale-proxy woken handle to retain hibernateAfterTurn=true, live=%v flag=%v",
			actor.HasLiveHarness(), actor.hibernateAfterTurn.Load())
	}

	// 提交并结算首轮后，旧代理下刚拉起的句柄必须自动休眠。
	ack1, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   actor.sessionID,
		ClientCmdId: "cmd-wake-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "turn1"},
		},
	}, ClientIdentity{})
	if err != nil {
		t.Fatalf("SubmitTurn 1 failed: %v", err)
	}
	firstHarness.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     ack1.GetTurnId(),
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !actor.HasLiveHarness() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if actor.HasLiveHarness() {
		t.Fatal("expected stale woken harness to auto-hibernate after turn settled")
	}

	// 2. 模拟最新代理变更之后重新拉起新进程（即便期间曾残留 hibernateAfterTurn=true），
	// 新句柄在最新 proxyRefreshSeq 下挂载后必须清零 hibernateAfterTurn，绝不误触发二次休眠。
	actor.hibernateAfterTurn.Store(true)
	if err := actor.EnsureHarness(ctx); err != nil {
		t.Fatalf("second EnsureHarness failed: %v", err)
	}
	if actor.hibernateAfterTurn.Load() {
		t.Fatal("expected fresh handle woken after latest proxy change to clear hibernateAfterTurn")
	}
	ack2, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   actor.sessionID,
		ClientCmdId: "cmd-wake-turn-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "turn2"},
		},
	}, ClientIdentity{})
	if err != nil {
		t.Fatalf("SubmitTurn 2 failed: %v", err)
	}
	secondHarness.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     ack2.GetTurnId(),
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	time.Sleep(80 * time.Millisecond)
	if !actor.HasLiveHarness() {
		t.Fatal("freshly reopened harness must NOT spuriously double-hibernate after turn settled")
	}
}
