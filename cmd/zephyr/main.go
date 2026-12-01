// Command zephyr is the unified ZephyrDaemon single binary supporting
// persistent daemon mode, ephemeral Electron sidecar mode, one-shot runs,
// and local control diagnostics.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/app"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/config"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness/external"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/storage"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/workspace"
)

const daemonVersion = "0.1.0-phase1"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	factory := app.DependencyFactory{
		DaemonVersion: daemonVersion,
		NewConfig: func(homeDir string) (contracts.ConfigManager, error) {
			var opts []config.Option
			if homeDir != "" {
				opts = append(opts, config.WithHomeDir(homeDir))
			}
			return config.NewManager(opts...)
		},
		OpenStore: func(paths contracts.Paths) (contracts.Store, error) {
			return storage.Open(paths.DatabaseFile)
		},
		NewWorkspace: func() (contracts.WorkspaceManager, error) {
			return workspace.NewManager(), nil
		},
		NewHarnesses: func(cfg contracts.ConfigManager, sup *supervisor.ProcessSupervisor, bg *background.BackgroundManager) (contracts.HarnessProvider, error) {
			return defaultHarnessProvider(cfg, sup, bg)
		},
		Stdout: os.Stdout,
		Stderr: os.Stderr,
		Stdin:  os.Stdin,
	}

	if err := app.RunCLI(ctx, os.Args[1:], factory); err != nil {
		fmt.Fprintf(os.Stderr, "zephyr: %v\n", err)
		os.Exit(1)
	}
}

// defaultHarnessProvider wires the Phase 1 external harness drivers (ACP, Antigravity, Pi).
func defaultHarnessProvider(cfg contracts.ConfigManager, sup *supervisor.ProcessSupervisor, _ *background.BackgroundManager) (contracts.HarnessProvider, error) {
	return harness.NewRegistry(
		harness.DriverDeps{
			Config:     cfg,
			Supervisor: sup,
		},
		external.NewACPDriver(),
		external.NewAntigravityDriver(),
		external.NewPiDriver(),
	), nil
}
