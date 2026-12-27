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
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

// ==============================
// 私有版本常量、入口函数与驱动装配
// ==============================

var daemonVersion = "0.1.0-phase1" // 首期二进制发布版本号（支持构建期 -ldflags -X 注入）

func main() {
	netproxy.CaptureInitialProxyEnv()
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
		NewConfigWithVerdorHome: func(homeDir, verdorHome string) (contracts.ConfigManager, error) {
			var opts []config.Option
			if homeDir != "" {
				opts = append(opts, config.WithHomeDir(homeDir))
			}
			if verdorHome != "" {
				opts = append(opts, config.WithVerdorHome(verdorHome))
			}
			return config.NewManager(opts...)
		},
		OpenStore: func(paths contracts.Paths) (contracts.Store, error) {
			return storage.Open(paths.DatabaseFile)
		},
		NewWorkspace: func() (contracts.WorkspaceManager, error) {
			return workspace.NewManager(), nil
		},
		NewWorkspaceWithPaths: func(paths contracts.Paths) (contracts.WorkspaceManager, error) {
			return workspace.NewManager(
				workspace.WithDaemonDir(paths.DaemonDir),
				workspace.WithHomeDir(paths.HomeDir),
			), nil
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

// defaultHarnessProvider 委托 [app.NewDefaultHarnessProvider] 装配全套原生与精选 ACP 驱动；
// Claude Code 与 Codex 经各自原生策略驱动独立接入，严禁进入统一 ACP 池。
func defaultHarnessProvider(cfg contracts.ConfigManager, sup *supervisor.ProcessSupervisor, bg *background.BackgroundManager) (contracts.HarnessProvider, error) {
	return app.NewDefaultHarnessProvider(cfg, sup, bg)
}
