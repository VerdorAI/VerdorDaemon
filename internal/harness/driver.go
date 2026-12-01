// Package harness provides the unified multi-harness driver contract and registry
// for ZephyrDaemon (Phase 1 external drivers: ACP, Antigravity, Pi).
package harness

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

// DriverDeps injects shared runtime infrastructure into every harness driver.
type DriverDeps struct {
	Config     contracts.ConfigManager
	Supervisor *supervisor.ProcessSupervisor
}

// Driver is implemented by each concrete harness adapter (ACP, Antigravity, Pi, etc.)
// and registered into Registry.
type Driver interface {
	Kind() corev1.HarnessKind
	Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo
	Open(ctx context.Context, opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry, deps DriverDeps) (contracts.HarnessSession, error)
}
