package external_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
)

type stubAdaptedDriver struct {
	kind             corev1.HarnessKind
	liveProcs        int32
	invalidatedCount int32
	closedCount      int32
}

func (d *stubAdaptedDriver) Kind() corev1.HarnessKind { return d.kind }

func (d *stubAdaptedDriver) Probe(_ context.Context, _ *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{
		Kind:         d.kind,
		Id:           "acp",
		DisplayName:  "Stub Driver",
		Available:    true,
		Protocol:     "legacy-proto",
		Capabilities: &corev1.HarnessCapabilities{SupportsStreaming: true},
	}
}

func (d *stubAdaptedDriver) Open(_ context.Context, opts contracts.OpenSessionOptions, _ *contracts.HarnessConfigEntry, _ harness.DriverDeps) (contracts.HarnessSession, error) {
	return &stubAdaptedSession{kind: opts.HarnessKind, extID: "adapted-" + opts.SessionID}, nil
}

func (d *stubAdaptedDriver) Warmup(_ context.Context, _ *contracts.HarnessConfigEntry, _ map[string]string, _ harness.DriverDeps) (*contracts.WarmupResult, error) {
	return &contracts.WarmupResult{HarnessKind: d.kind, Ready: true}, nil
}

func (d *stubAdaptedDriver) InvalidatePool() { atomic.AddInt32(&d.invalidatedCount, 1) }

func (d *stubAdaptedDriver) ClosePool(_ context.Context) error {
	atomic.AddInt32(&d.closedCount, 1)
	atomic.StoreInt32(&d.liveProcs, 0)
	return nil
}

func (d *stubAdaptedDriver) LivePooledProcessCount() int { return int(atomic.LoadInt32(&d.liveProcs)) }

func (d *stubAdaptedDriver) EvictIdlePooledProcesses(_ context.Context, _ time.Duration, forceCount int) int {
	if forceCount > 0 && atomic.LoadInt32(&d.liveProcs) > 0 {
		atomic.AddInt32(&d.liveProcs, -1)
		return 1
	}
	return 0
}

type stubAdaptedSession struct {
	kind  corev1.HarnessKind
	extID string
}

func (s *stubAdaptedSession) Kind() corev1.HarnessKind                      { return s.kind }
func (s *stubAdaptedSession) Capabilities() *corev1.HarnessCapabilities     { return &corev1.HarnessCapabilities{} }
func (s *stubAdaptedSession) ExternalSessionID() string                     { return s.extID }
func (s *stubAdaptedSession) StartTurn(context.Context, contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{ExternalSessionID: s.extID}, nil
}
func (s *stubAdaptedSession) Steer(context.Context, string) error                       { return contracts.ErrUnsupported }
func (s *stubAdaptedSession) FollowUp(context.Context, string) error                    { return contracts.ErrUnsupported }
func (s *stubAdaptedSession) Interrupt(context.Context, string, string) error           { return nil }
func (s *stubAdaptedSession) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error {
	return contracts.ErrUnsupported
}
func (s *stubAdaptedSession) Events() <-chan contracts.CanonicalEvent                   { return nil }
func (s *stubAdaptedSession) Close(context.Context) error                               { return nil }
func (s *stubAdaptedSession) DeleteRemoteSession(context.Context) error                 { return nil }

func TestDriverAsStrategy_DelegatesProbeOpenWarmupAndPool(t *testing.T) {
	ctx := context.Background()
	if external.DriverAsStrategy("acp", nil) != nil {
		t.Fatal("expected nil strategy when wrapping nil driver")
	}

	rawDrv := &stubAdaptedDriver{kind: corev1.HarnessKind_HARNESS_KIND_ACP, liveProcs: 2}
	strat := external.DriverAsStrategy("ACP", rawDrv)
	if strat.Name() != "acp" {
		t.Fatalf("expected normalized name acp, got %q", strat.Name())
	}

	sd := harness.NewStrategyDriver(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, "acp", nil, strat)
	info := sd.Probe(ctx, nil)
	if info == nil || !info.Available || info.Protocol != "acp" {
		t.Fatalf("expected adapted probe with protocol=acp, got %+v", info)
	}

	sess, err := sd.Open(ctx, contracts.OpenSessionOptions{
		SessionID:   "s1",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	}, nil, harness.DriverDeps{})
	if err != nil {
		t.Fatalf("Open via DriverAsStrategy failed: %v", err)
	}
	// 验证 plan/0037 新增的可选接口 RemoteDeletableSession 同样 100% 零损耗透传。
	if _, ok := sess.(contracts.RemoteDeletableSession); !ok {
		t.Fatal("expected RemoteDeletableSession optional interface preserved through DriverAsStrategy")
	}

	wRes, err := sd.Warmup(ctx, nil, nil, harness.DriverDeps{})
	if err != nil || !wRes.Ready {
		t.Fatalf("expected Warmup delegated cleanly, got %+v err=%v", wRes, err)
	}

	if sd.LivePooledProcessCount() != 2 {
		t.Fatalf("expected 2 live procs, got %d", sd.LivePooledProcessCount())
	}
	if evicted := sd.EvictIdlePooledProcesses(ctx, 0, 1); evicted != 1 {
		t.Fatalf("expected 1 evicted proc, got %d", evicted)
	}
	sd.InvalidatePool()
	if err := sd.ClosePool(ctx); err != nil {
		t.Fatalf("ClosePool failed: %v", err)
	}
	if atomic.LoadInt32(&rawDrv.invalidatedCount) != 1 || atomic.LoadInt32(&rawDrv.closedCount) != 1 || sd.LivePooledProcessCount() != 0 {
		t.Fatalf("unexpected pool lifecycle delegation counts: inv=%d close=%d live=%d",
			rawDrv.invalidatedCount, rawDrv.closedCount, sd.LivePooledProcessCount())
	}
}
