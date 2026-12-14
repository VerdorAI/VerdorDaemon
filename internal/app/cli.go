package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 导出 CLI 工厂与命令分发入口
// ==============================

// DependencyFactory 为 CLI 子命令分发提供配置、存储、工作区、Harness 与标准流依赖注入，
// 使 `cmd/verdor` 入口与具体基础设施构造函数解耦并支持测试替身替换。
type DependencyFactory struct {
	DaemonVersion           string                                                                                                                                    // 对外展示及握手通告的守护进程版本号；为空时回退为 `"0.1.0-dev"`
	NewConfig               func(homeDir string) (contracts.ConfigManager, error)                                                                                     // 根据覆盖主目录构造配置管理器（向后兼容旧注入方）
	NewConfigWithVerdorHome func(homeDir, verdorHome string) (contracts.ConfigManager, error)                                                                         // 支持同时传入 --home 与 --verdor-home 构造配置管理器
	OpenStore               func(paths contracts.Paths) (contracts.Store, error)                                                                                      // 打开持久化 SQLite 存储（daemon 与离线 ctl doctor 可选使用）
	NewWorkspace            func() (contracts.WorkspaceManager, error)                                                                                                // 构造工作区管理器（向后兼容旧注入方）
	NewWorkspaceWithPaths   func(paths contracts.Paths) (contracts.WorkspaceManager, error)                                                                           // 按生效路径布局构造工作区管理器（绑定隔离 DaemonDir 与真实 HomeDir）
	NewHarnesses            func(cfg contracts.ConfigManager, sup *supervisor.ProcessSupervisor, bg *background.BackgroundManager) (contracts.HarnessProvider, error) // 构造 Harness 驱动提供者（once 必填，daemon 与离线 ctl harnesses 可选）

	Stdout io.Writer // 标准输出流；为 nil 时回退为 os.Stdout
	Stderr io.Writer // 标准错误流；为 nil 时回退为 os.Stderr
	Stdin  io.Reader // 标准输入流；为 nil 时回退为 os.Stdin
}

// RunCLI 分发 VerdorDaemon 单二进制的各运行模式与辅助子命令：
//   - `verdor daemon [--foreground] [--ephemeral] [--socket <path>] [--home <dir>] [--verdor-home <dir>] [--wait-lock-ms <ms>]`
//   - `verdor once "<prompt>" [--harness <kind>] [--workspace <dir>] [--home <dir>] [--verdor-home <dir>] [--model <provider/id>]`
//   - `verdor identity [--home <dir>] [--verdor-home <dir>] [--socket <path>] [--json]`
//   - `verdor ctl <status|stop|restart|doctor|harnesses|identity> [--home <dir>] [--verdor-home <dir>] [--socket <path>] [--force] [--json]`
//   - `verdor mcp-bridge [--session <id>]`
//   - `verdor update [--check] [--channel stable|beta|nightly] [--home <dir>] [--verdor-home <dir>] [--restart] [--force] [--base-url <url>] [--json]`
//   - `verdor version` 与 `verdor help`
//
// 当 args 为空或命中 help 标志时输出用法并返回 nil；未知子命令向错误流输出用法并返回错误。
func RunCLI(ctx context.Context, args []string, factory DependencyFactory) error {
	if len(args) == 0 {
		printUsage(factory.stdout())
		return nil
	}
	switch args[0] {
	case "daemon":
		return runDaemonCmd(ctx, args[1:], factory)
	case "once":
		return runOnceCmd(ctx, args[1:], factory)
	case "identity":
		return runIdentityCmd(ctx, args[1:], factory)
	case "ctl":
		return runCtlCmd(ctx, args[1:], factory)
	case "mcp-bridge":
		return runMCPBridgeCmd(ctx, args[1:], factory)
	case "update":
		return runUpdateCmd(ctx, args[1:], factory)
	case "version", "--version", "-v":
		ver := factory.DaemonVersion
		if ver == "" {
			ver = "0.1.0-dev"
		}
		_, _ = fmt.Fprintf(factory.stdout(), "verdor %s\n", ver)
		return nil
	case "help", "--help", "-h":
		printUsage(factory.stdout())
		return nil
	default:
		printUsage(factory.stderr())
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

// ==============================
// 私有流回退、用法与输出格式化辅助
// ==============================

func (f *DependencyFactory) stdout() io.Writer {
	if f.Stdout != nil {
		return f.Stdout
	}
	return os.Stdout
}

func (f *DependencyFactory) stderr() io.Writer {
	if f.Stderr != nil {
		return f.Stderr
	}
	return os.Stderr
}

func (f *DependencyFactory) stdin() io.Reader {
	if f.Stdin != nil {
		return f.Stdin
	}
	return os.Stdin
}

func (f *DependencyFactory) hasConfigFactory() bool {
	return f.NewConfigWithVerdorHome != nil || f.NewConfig != nil
}

func (f *DependencyFactory) openConfig(homeDir, verdorHome string) (contracts.ConfigManager, error) {
	if f.NewConfigWithVerdorHome != nil {
		return f.NewConfigWithVerdorHome(homeDir, verdorHome)
	}
	if strings.TrimSpace(verdorHome) != "" {
		return nil, fmt.Errorf("cli: NewConfigWithVerdorHome factory is required when --verdor-home is set")
	}
	if f.NewConfig != nil {
		return f.NewConfig(homeDir)
	}
	return nil, fmt.Errorf("cli: NewConfig factory is required")
}

func (f *DependencyFactory) openWorkspace(paths contracts.Paths) (contracts.WorkspaceManager, error) {
	if f.NewWorkspaceWithPaths != nil {
		return f.NewWorkspaceWithPaths(paths)
	}
	if f.NewWorkspace != nil {
		return f.NewWorkspace()
	}
	return nil, nil
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, `VerdorDaemon (verdor) - Autonomous Multi-Harness Agent Daemon

Usage:
  verdor daemon [--foreground] [--ephemeral] [--socket <path>] [--home <dir>] [--verdor-home <dir>] [--wait-lock-ms <ms>]
  verdor once "<prompt>" [--harness <kind>] [--workspace <dir>] [--model <provider/id>] [--home <dir>] [--verdor-home <dir>]
  verdor identity [--home <dir>] [--verdor-home <dir>] [--socket <path>] [--json]
  verdor ctl <status|stop|restart|doctor|harnesses|identity> [--home <dir>] [--verdor-home <dir>] [--socket <path>] [--force] [--json]
  verdor mcp-bridge [--session <id>]
  verdor update [--check] [--channel stable|beta|nightly] [--home <dir>] [--verdor-home <dir>] [--restart] [--force] [--base-url <url>] [--json]
  verdor version`)
}

func renderHarnesses(w io.Writer, list []*corev1.HarnessInfo, asJSON bool) error {
	if asJSON {
		return writeJSON(w, list)
	}
	for _, h := range list {
		state := "unavailable"
		if h.GetAvailable() {
			state = "available"
		}
		_, _ = fmt.Fprintf(w, "- %-14s %-12s version=%-10s %s\n", h.GetId(), state, h.GetVersion(), h.GetUnavailableReason())
	}
	return nil
}

func renderDiagnostics(w io.Writer, d *corev1.GetDiagnosticsResponse, asJSON bool) error {
	if asJSON {
		return writeJSON(w, d)
	}
	_, _ = fmt.Fprintf(w, "daemon_dir: %s\nsocket_path: %s\ndatabase_ok: %v\ninstruction: %s (%s)\n",
		d.GetDaemonDir(), d.GetSocketPath(), d.GetDatabaseOk(), d.GetInstructionSource().String(), d.GetInstructionPath())
	for _, c := range d.GetChecks() {
		_, _ = fmt.Fprintf(w, "  [%s] %s: %s\n", c.GetStatus(), c.GetName(), c.GetMessage())
	}
	return nil
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func parseHarnessKind(raw string) corev1.HarnessKind {
	kind, _ := parseHarnessTarget(raw)
	return kind
}

// parseHarnessTarget 将 `--harness` 参数解析为 (HarnessKind, providerID)。
// 除内置原生引擎外，支持传入任意 24 款精选 ACP provider_id 或 `custom:<slug>`，不再静默回退到 Bamboo。
func parseHarnessTarget(raw string) (corev1.HarnessKind, string) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "", "bamboo":
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO, "bamboo"
	case "acp":
		return corev1.HarnessKind_HARNESS_KIND_ACP, "acp"
	case "antigravity", "agy":
		return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, "antigravity"
	case "pi":
		return corev1.HarnessKind_HARNESS_KIND_PI, "pi"
	case "claude", "claude_code", "claude-code":
		return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, "claude-code"
	case "codex":
		return corev1.HarnessKind_HARNESS_KIND_CODEX, "codex"
	default:
		pid := contracts.NormalizeProviderID(trimmed)
		return contracts.HarnessKindForProviderID(pid), pid
	}
}
