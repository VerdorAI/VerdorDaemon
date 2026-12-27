package external

import (
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestApplyRegistryNetworkProxy_WiresStrategyWrappedAndCustomDrivers(t *testing.T) {
	proxyMgr := newManualProxyMgrForTest(t, "127.0.0.1", 7890, true, true)

	claudeDrv := NewClaudeCodeDriver()
	codexDrv := NewCodexDriver()
	customDrv := NewCustomACPProfileDriver("my-bot", contracts.CustomACPProviderSpec{
		DisplayName: "My Bot",
		Command:     "echo",
		Enabled:     true,
	}, t.TempDir())
	agyDrv := NewAntigravityDriver()
	piDrv := NewPiDriver()

	claudeStrategy := harness.NewStrategyDriver(
		corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		"stream-json",
		nil,
		claudeDrv,
	)
	codexStrategy := harness.NewStrategyDriver(
		corev1.HarnessKind_HARNESS_KIND_CODEX,
		"app-server",
		nil,
		codexDrv,
	)

	reg := harness.NewRegistry(
		harness.DriverDeps{},
		claudeStrategy,
		codexStrategy,
		customDrv,
		agyDrv,
		piDrv,
	)

	// 验证 ForEachDriver 覆盖全部已注册驱动（含 StrategyDriver 与 custom:<slug>）。
	var visited int
	reg.ForEachDriver(func(d harness.Driver) {
		if d != nil {
			visited++
		}
	})
	if visited != 5 {
		t.Fatalf("expected ForEachDriver to visit 5 drivers, got %d", visited)
	}

	// 验证 ApplyRegistryNetworkProxy 一次性覆盖全部已注册驱动，含 StrategyDriver 包装的 Claude Code / Codex 与 custom:my-bot。
	ApplyRegistryNetworkProxy(reg, proxyMgr)

	if claudeDrv.networkProxy() != proxyMgr {
		t.Fatal("expected StrategyDriver-wrapped ClaudeCodeDriver to receive proxyMgr")
	}
	if claudeDrv.quotaClient() == nil {
		t.Fatal("expected ClaudeCodeDriver quota HTTP client wired via SetNetworkProxy")
	}
	if codexDrv.networkProxy() != proxyMgr {
		t.Fatal("expected StrategyDriver-wrapped CodexDriver to receive proxyMgr")
	}
	if customDrv.networkProxy() != proxyMgr {
		t.Fatal("expected startup custom:my-bot driver to receive proxyMgr")
	}
	if agyDrv.networkProxy() != proxyMgr || piDrv.networkProxy() != proxyMgr {
		t.Fatal("expected AntigravityDriver and PiDriver to receive proxyMgr")
	}

	// 验证传 nil 时全量清空（nil-safe）。
	ApplyRegistryNetworkProxy(reg, nil)
	if claudeDrv.networkProxy() != nil || codexDrv.networkProxy() != nil || customDrv.networkProxy() != nil {
		t.Fatal("expected ApplyRegistryNetworkProxy(reg, nil) to clear proxyMgr on all drivers")
	}
}
