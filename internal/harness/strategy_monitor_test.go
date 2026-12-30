package harness

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type stubInspectableStrategy struct {
	name  string
	snaps []contracts.PooledHarnessSnapshot
}

func (s *stubInspectableStrategy) Name() string { return s.name }
func (s *stubInspectableStrategy) Probe(_ context.Context, _ *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	return &corev1.HarnessInfo{Available: true}
}
func (s *stubInspectableStrategy) Open(_ context.Context, _ contracts.OpenSessionOptions, _ *contracts.HarnessConfigEntry, _ DriverDeps) (contracts.HarnessSession, error) {
	return nil, contracts.ErrUnsupported
}
func (s *stubInspectableStrategy) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	return append([]contracts.PooledHarnessSnapshot(nil), s.snaps...)
}

func TestStrategyDriverAndRegistryForwardSnapshotLiveHarnessPools(t *testing.T) {
	stratA := &stubInspectableStrategy{
		name: "app-server",
		snaps: []contracts.PooledHarnessSnapshot{
			{InstanceID: "codex-pool:101", ProviderID: "codex", PID: 101},
		},
	}
	stratB := &stubInspectableStrategy{
		name: "acp",
		snaps: []contracts.PooledHarnessSnapshot{
			{InstanceID: "acp-pool:codex:202", ProviderID: "codex", PID: 202},
		},
	}

	drv := NewStrategyDriver(corev1.HarnessKind_HARNESS_KIND_CODEX, "app-server", nil, stratA, stratB)
	got := drv.SnapshotLiveHarnessPools()
	if len(got) != 2 {
		t.Fatalf("StrategyDriver forwarded %d pools, want 2: %+v", len(got), got)
	}
	// strategyKeys 按字典序排序：acp 在前，app-server 在后。
	if got[0].InstanceID != "acp-pool:codex:202" || got[1].InstanceID != "codex-pool:101" {
		t.Fatalf("unexpected deterministic order: %+v", got)
	}

	reg := NewRegistry(DriverDeps{}, drv)
	regSnaps := reg.SnapshotLiveHarnessPools()
	if len(regSnaps) != 2 {
		t.Fatalf("Registry aggregated %d pools, want 2: %+v", len(regSnaps), regSnaps)
	}
}
