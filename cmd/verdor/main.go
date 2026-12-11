package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/VerdorAI/VerdorDaemon/internal/app"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bamboo"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

// ==============================
// 私有版本常量、入口函数与驱动装配
// ==============================

var daemonVersion = "0.1.0-phase1" // 首期二进制发布版本号（支持构建期 -ldflags -X 注入）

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
		fmt.Fprintf(os.Stderr, "verdor: %v\n", err)
		os.Exit(1)
	}
}

// defaultHarnessProvider 装配内生 Bamboo 驱动、原生专用外部驱动（Antigravity、Pi）
// 以及 24 款精选原生 ACP Provider（含用户自定义 custom:<slug> 驱动），并预挂认证与托管安装协调器。
// Claude Code 与 Codex 严禁进入统一 ACP 池。
func defaultHarnessProvider(cfg contracts.ConfigManager, sup *supervisor.ProcessSupervisor, bg *background.BackgroundManager) (contracts.HarnessProvider, error) {
	daemonDir := ""
	if cfg != nil {
		daemonDir = cfg.Paths().DaemonDir
	}
	reg := harness.NewRegistry(
		harness.DriverDeps{
			Config:       cfg,
			Supervisor:   sup,
			AuthTerminal: bg,
		},
		bamboo.NewDriver(cfg),
		external.NewAntigravityDriverWithDir(daemonDir),
		external.NewPiDriver(),
	)
	external.RegisterCuratedACPDrivers(reg, cfg)
	reg.SetAuthProvider(external.NewACPAuthCoordinator(external.ACPAuthCoordinatorOptions{
		Registry:     reg,
		Config:       cfg,
		Supervisor:   sup,
		AuthTerminal: bg,
	}))
	reg.SetInstallerProvider(external.NewACPManagedInstaller(external.ACPManagedInstallerOptions{
		Registry:  reg,
		Config:    cfg,
		DaemonDir: daemonDir,
	}))
	return reg, nil
}
