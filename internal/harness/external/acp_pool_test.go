package external_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
)

// ==============================
// 私有辅助：池化配置与事件采集工具
// ==============================

type poolTestConfigManager struct {
	contracts.ConfigManager
	settings *contracts.SettingsConfig
}

func (c *poolTestConfigManager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	if c.settings == nil {
		return &contracts.SettingsConfig{}, nil
	}
	return c.settings, nil
}

func runSimplePromptAndCollectText(t *testing.T, sess contracts.HarnessSession, turnID, prompt string) string {
	t.Helper()
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: turnID,
		Prompt: prompt,
	}); err != nil {
		t.Fatalf("StartTurn(%s): %v", prompt, err)
	}
	settled, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("prompt %q settled with status=%v err=%q", prompt, settled.TurnStatus, settled.ErrorMessage)
	}
	var sb strings.Builder
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTextDelta {
			sb.WriteString(ev.TextDelta)
		}
	}
	return sb.String()
}

func startTestMCPBridge(t *testing.T) *mcpbridge.Server {
	t.Helper()
	srv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{
		Router:      mcpbridge.NewRouter(),
		ShimCommand: "/usr/bin/env",
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start mcpbridge: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close(context.Background()) })
	return srv
}

// ==============================
// 1. 同桶并发多路复用、沙箱跨会话绝对隔离与独立审批互不阻塞
// ==============================

func TestACPMuxPoolSameBucketConcurrencyAndSandboxIsolation(t *testing.T) {
	ctx := context.Background()
	mockBin := createMockWrapperScript(t, "acp")
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	wsA := t.TempDir()
	wsB := t.TempDir()
	fileA := filepath.Join(wsA, "secret-a.txt")
	fileB := filepath.Join(wsB, "secret-b.txt")
	if err := os.WriteFile(fileA, []byte("ALPHA_PAYLOAD"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("BETA_PAYLOAD"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options: map[string]string{
			"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
		},
	}
	deps := harness.DriverDeps{Supervisor: sup}

	// 并发打开同一桶下的 wsA 与 wsB 两个会话，必须合并为单次冷启动、严格只起 1 个子进程！
	var (
		wg         sync.WaitGroup
		sessA, sessB contracts.HarnessSession
		errA, errB error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		sessA, errA = drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-mux-a",
			WorkspaceRoot: wsA,
			EffectiveCWD:  wsA,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, deps)
	}()
	go func() {
		defer wg.Done()
		sessB, errB = drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-mux-b",
			WorkspaceRoot: wsB,
			EffectiveCWD:  wsB,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, deps)
	}()
	wg.Wait()
	if errA != nil || errB != nil {
		t.Fatalf("concurrent Open failed: errA=%v errB=%v", errA, errB)
	}
	defer func() {
		_ = sessA.Close(context.Background())
		_ = sessB.Close(context.Background())
	}()

	if drv.LivePooledProcessCount() != 1 {
		t.Fatalf("expected exactly 1 shared ACP process, got %d", drv.LivePooledProcessCount())
	}
	metaA := sessA.(contracts.PoolMetadataSession).PoolMetadata()
	metaB := sessB.(contracts.PoolMetadataSession).PoolMetadata()
	if !metaA.Pooled || !metaB.Pooled || metaA.ProcessKey != metaB.ProcessKey || metaA.BucketKey != metaB.BucketKey {
		t.Fatalf("expected both sessions pooled on same process: A=%+v B=%+v", metaA, metaB)
	}
	if sessA.ExternalSessionID() == sessB.ExternalSessionID() {
		t.Fatalf("expected distinct external session IDs on shared connection, both=%q", sessA.ExternalSessionID())
	}

	// 验证同进程 PID 一致。
	pidOutA := runSimplePromptAndCollectText(t, sessA, "turn-pid-a", "echo_pid")
	pidOutB := runSimplePromptAndCollectText(t, sessB, "turn-pid-b", "echo_pid")
	pidA, _, _ := strings.Cut(pidOutA, "|")
	pidB, _, _ := strings.Cut(pidOutB, "|")
	if pidA == "" || pidA != pidB {
		t.Fatalf("expected identical OS PID for same bucket: A=%q B=%q", pidOutA, pidOutB)
	}

	// 验证沙箱严格按 SessionId 隔离：wsA 读自己成功、读 wsB 必须被拒；wsB 读自己成功、读 wsA 必须被拒。
	if out := runSimplePromptAndCollectText(t, sessA, "turn-ra-own", "read_file:"+fileA); out != "READ:ALPHA_PAYLOAD" {
		t.Fatalf("expected sessA to read own file, got %q", out)
	}
	if out := runSimplePromptAndCollectText(t, sessA, "turn-ra-cross", "read_file:"+fileB); !strings.HasPrefix(out, "DENIED:") {
		t.Fatalf("SECURITY VIOLATION: sessA read wsB file: %q", out)
	}
	if out := runSimplePromptAndCollectText(t, sessB, "turn-rb-own", "read_file:"+fileB); out != "READ:BETA_PAYLOAD" {
		t.Fatalf("expected sessB to read own file, got %q", out)
	}
	if out := runSimplePromptAndCollectText(t, sessB, "turn-rb-cross", "read_file:"+fileA); !strings.HasPrefix(out, "DENIED:") {
		t.Fatalf("SECURITY VIOLATION: sessB read wsA file: %q", out)
	}

	// 验证并发 RequestPermission 互不阻塞、路由精准隔离（A 挂起等待审批期间先放行 B，随后拒绝 A）。
	if _, err := sessA.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-perm-a", Prompt: "approval_probe:A"}); err != nil {
		t.Fatal(err)
	}
	if _, err := sessB.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-perm-b", Prompt: "approval_probe:B"}); err != nil {
		t.Fatal(err)
	}
	aprA, _ := waitForEvent(t, sessA.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested
	})
	aprB, _ := waitForEvent(t, sessB.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested
	})

	// 在 A 仍然阻塞待审批时，先放行 B 并确认 B 立即完成。
	if err := sessB.ResolveApproval(ctx, aprB.ApprovalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}); err != nil {
		t.Fatalf("ResolveApproval B: %v", err)
	}
	_, evsB := waitForEvent(t, sessB.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	gotB := ""
	for _, ev := range evsB {
		gotB += ev.TextDelta
	}
	if gotB != "APPROVED:B" {
		t.Fatalf("expected B approved while A pending, got %q", gotB)
	}

	// 再拒绝 A，确认路由精准送到 A。
	if err := sessA.ResolveApproval(ctx, aprA.ApprovalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
	}); err != nil {
		t.Fatalf("ResolveApproval A: %v", err)
	}
	_, evsA := waitForEvent(t, sessA.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	gotA := ""
	for _, ev := range evsA {
		gotA += ev.TextDelta
	}
	if gotA != "REJECTED:A" {
		t.Fatalf("expected A rejected independently, got %q", gotA)
	}

	// 验证共享池 WorkspaceSyncableSession.NeedsWorkspaceReopen 检测。
	syncA, ok := sessA.(contracts.WorkspaceSyncableSession)
	if !ok {
		t.Fatal("expected pooled acpSession to implement WorkspaceSyncableSession")
	}
	if !syncA.NeedsWorkspaceReopen([]string{wsA, wsB}) {
		t.Fatal("expected NeedsWorkspaceReopen=true when additional directories change")
	}

	// 关闭 sessA 不影响 sessB，且共享进程保持存活。
	pgid := sessA.(pgidProvider).PGID()
	if err := sessA.Close(ctx); err != nil {
		t.Fatalf("close sessA: %v", err)
	}
	if drv.LivePooledProcessCount() != 1 {
		t.Fatalf("expected shared process still alive after closing sessA, got %d", drv.LivePooledProcessCount())
	}
	if out := runSimplePromptAndCollectText(t, sessB, "turn-b-after-a-close", "echo_pid"); !strings.HasPrefix(out, pidB+"|") {
		t.Fatalf("expected sessB still running on same shared process, got %q", out)
	}

	// 关闭 sessB 后空桶被 EvictIdlePooledProcesses 回收，OS 进程组消亡。
	if err := sessB.Close(ctx); err != nil {
		t.Fatalf("close sessB: %v", err)
	}
	evicted := drv.EvictIdlePooledProcesses(ctx, 0, 1)
	if evicted != 1 || drv.LivePooledProcessCount() != 0 {
		t.Fatalf("expected 1 evicted idle bucket and 0 live processes, got evicted=%d live=%d", evicted, drv.LivePooledProcessCount())
	}
	assertProcessGroupGone(t, pgid)
}

// ==============================
// 2. 跨隔离桶物理隔离（YOLO / Env / --process-per-session / 关闭开关）
// ==============================

func TestACPMuxPoolCrossBucketPhysicalIsolation(t *testing.T) {
	ctx := context.Background()
	mockBin := createMockWrapperScript(t, "acp")
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	ws := t.TempDir()
	baseCfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options: map[string]string{
			"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
		},
	}
	deps := harness.DriverDeps{Supervisor: sup}

	// 普通权限 vs YOLO 权限必须落入不同桶、独立进程。
	sNormal, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-iso-normal",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, baseCfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sNormal.Close(context.Background()) }()

	sYOLO, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:      "sess-iso-yolo",
		WorkspaceRoot:  ws,
		EffectiveCWD:   ws,
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		HarnessOptions: map[string]string{"dangerously_skip_permissions": "true"},
	}, baseCfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sYOLO.Close(context.Background()) }()

	// 不同 Env 变量同样必须分配独立桶。
	sEnv, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:      "sess-iso-env",
		WorkspaceRoot:  ws,
		EffectiveCWD:   ws,
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		HarnessOptions: map[string]string{"env.CUSTOM_TENANT": "tenant-2"},
	}, baseCfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sEnv.Close(context.Background()) }()

	if drv.LivePooledProcessCount() != 3 {
		t.Fatalf("expected 3 physically isolated bucket processes (normal/YOLO/env), got %d", drv.LivePooledProcessCount())
	}
	pidNormal, _, _ := strings.Cut(runSimplePromptAndCollectText(t, sNormal, "p1", "echo_pid"), "|")
	pidYOLO, _, _ := strings.Cut(runSimplePromptAndCollectText(t, sYOLO, "p2", "echo_pid"), "|")
	pidEnv, _, _ := strings.Cut(runSimplePromptAndCollectText(t, sEnv, "p3", "echo_pid"), "|")
	if pidNormal == pidYOLO || pidNormal == pidEnv || pidYOLO == pidEnv {
		t.Fatalf("expected 3 distinct PIDs across isolation buckets, got normal=%s yolo=%s env=%s", pidNormal, pidYOLO, pidEnv)
	}

	// 显式 --process-per-session 或禁用 acp_multiplexing_enabled 必须走 1:1 独占进程且不计入共享池。
	sDedFlag, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:      "sess-ded-flag",
		WorkspaceRoot:  ws,
		EffectiveCWD:   ws,
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		HarnessOptions: map[string]string{"process_per_session": "true"},
	}, baseCfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	if sDedFlag.(contracts.PoolMetadataSession).PoolMetadata().Pooled {
		t.Fatal("expected process_per_session=true to bypass mux pool")
	}
	dedPGID := sDedFlag.(pgidProvider).PGID()
	_ = sDedFlag.Close(ctx)
	assertProcessGroupGone(t, dedPGID)

	disabled := false
	disabledDeps := harness.DriverDeps{
		Supervisor: sup,
		Config: &poolTestConfigManager{
			settings: &contracts.SettingsConfig{
				HarnessPool: &contracts.HarnessPoolConfig{
					ACPMultiplexingEnabled: &disabled,
				},
			},
		},
	}
	sDedCfg, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-ded-cfg",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, baseCfg, disabledDeps)
	if err != nil {
		t.Fatal(err)
	}
	if sDedCfg.(contracts.PoolMetadataSession).PoolMetadata().Pooled {
		t.Fatal("expected acp_multiplexing_enabled=false to bypass mux pool")
	}
	dedCfgPGID := sDedCfg.(pgidProvider).PGID()
	_ = sDedCfg.Close(ctx)
	assertProcessGroupGone(t, dedCfgPGID)
}

// ==============================
// 3. 通用 ACP HTTP MCP 实测回连探针（声明 / 隐式阳性缓存 / 不支持阴性回退 stdio 独占）
// ==============================

func TestACPMuxPoolUniversalHTTPMCPProbeAndFallbackGate(t *testing.T) {
	ctx := context.Background()
	bridge := startTestMCPBridge(t)
	sup := newTestSupervisor(t)
	ws := t.TempDir()

	// 子用例 A：未声明 mcpCapabilities.http，但对端真实通过 HTTP 回连 mcpbridge -> 阳性缓存并入池复用！
	t.Run("ImplicitHTTPMCPProbeConfirmedAndPooled", func(t *testing.T) {
		mockBin := createMockWrapperScript(t, "acp")
		drv := external.NewACPDriver()
		t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

		cfg := &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: mockBin,
			Options: map[string]string{
				// 明确不设 VERDOR_MOCK_ACP_MCP_HTTP=1（模拟 agy 等不声明 http 能力位图的代理），
				// 但开启真实 HTTP initialize 回连验证通用探针！
				"env.VERDOR_MOCK_ACP_IMPLICIT_HTTP_CALLBACK": "1",
			},
		}
		deps := harness.DriverDeps{Supervisor: sup}

		spec1, err := bridge.IssueSession("sess-implicit-1")
		if err != nil {
			t.Fatal(err)
		}
		defer bridge.RevokeSession("sess-implicit-1")

		s1, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-implicit-1",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			MCPBridge:     &spec1,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open implicit HTTP MCP #1 failed: %v", err)
		}
		defer func() { _ = s1.Close(context.Background()) }()

		if !spec1.HasSeenToken() {
			t.Fatal("expected mcpbridge to have observed HTTP MCP callback for token 1")
		}
		if !s1.(contracts.PoolMetadataSession).PoolMetadata().Pooled || drv.LivePooledProcessCount() != 1 {
			t.Fatalf("expected implicit HTTP MCP agent to be admitted into mux pool (live=%d)", drv.LivePooledProcessCount())
		}

		// 第 2 个会话命中阳性缓存并复用同一个进程，各自携带独立 Bearer Token。
		spec2, err := bridge.IssueSession("sess-implicit-2")
		if err != nil {
			t.Fatal(err)
		}
		defer bridge.RevokeSession("sess-implicit-2")

		s2, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-implicit-2",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			MCPBridge:     &spec2,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open implicit HTTP MCP #2 failed: %v", err)
		}
		defer func() { _ = s2.Close(context.Background()) }()

		if drv.LivePooledProcessCount() != 1 {
			t.Fatalf("expected 2nd implicit HTTP MCP session to reuse same bucket process, got %d", drv.LivePooledProcessCount())
		}
		rawMCP2 := runSimplePromptAndCollectText(t, s2, "turn-mcp-2", "echo_mcp_servers")
		var srvs2 []acp.McpServer
		if err := json.Unmarshal([]byte(rawMCP2), &srvs2); err != nil || len(srvs2) != 1 || srvs2[0].Http == nil {
			t.Fatalf("expected 2nd session to receive HTTP MCP server, got %q (err=%v)", rawMCP2, err)
		}
	})

	// 子用例 B：未声明 mcpCapabilities.http 且不回连 HTTP -> 阴性缓存 + 销毁探测连接 + 无缝降级 stdio shim 1:1 独占（绝不入池！）。
	t.Run("NoHTTPMCPProbeNegativeFallbackToDedicatedStdio", func(t *testing.T) {
		mockBin := createMockWrapperScript(t, "acp")
		drv := external.NewACPDriver()
		t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

		cfg := &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: mockBin,
			// 既不声明 Http，也不回连 HTTP MCP。
		}
		deps := harness.DriverDeps{Supervisor: sup}

		spec1, err := bridge.IssueSession("sess-fallback-1")
		if err != nil {
			t.Fatal(err)
		}
		defer bridge.RevokeSession("sess-fallback-1")

		s1, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-fallback-1",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			MCPBridge:     &spec1,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open fallback stdio #1 failed: %v", err)
		}
		if s1.(contracts.PoolMetadataSession).PoolMetadata().Pooled {
			t.Fatal("SECURITY REDLINE VIOLATION: stdio MCP session must NEVER enter shared mux pool")
		}
		if drv.LivePooledProcessCount() != 0 {
			t.Fatalf("expected 0 pooled processes after negative HTTP probe, got %d", drv.LivePooledProcessCount())
		}

		// 核验实际注入的是 stdio shim 而非丢工具。
		rawMCP1 := runSimplePromptAndCollectText(t, s1, "turn-fb-1", "echo_mcp_servers")
		var srvs1 []acp.McpServer
		if err := json.Unmarshal([]byte(rawMCP1), &srvs1); err != nil || len(srvs1) != 1 || srvs1[0].Stdio == nil {
			t.Fatalf("expected fallback session to receive stdio shim MCP server, got %q (err=%v)", rawMCP1, err)
		}

		// 关闭独占会话即刻彻底回收子进程组。
		pgid1 := s1.(pgidProvider).PGID()
		_ = s1.Close(ctx)
		assertProcessGroupGone(t, pgid1)

		// 第 2 次打开命中阴性缓存，直接快速走 1:1 独占 stdio（不再额外等待 350ms 探针超时）。
		spec2, err := bridge.IssueSession("sess-fallback-2")
		if err != nil {
			t.Fatal(err)
		}
		defer bridge.RevokeSession("sess-fallback-2")

		start := time.Now()
		s2, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-fallback-2",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			MCPBridge:     &spec2,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open fallback stdio #2 failed: %v", err)
		}
		_ = start
		if s2.(contracts.PoolMetadataSession).PoolMetadata().Pooled || drv.LivePooledProcessCount() != 0 {
			t.Fatal("expected cached negative probe to remain dedicated 1:1")
		}
		pgid2 := s2.(pgidProvider).PGID()
		_ = s2.Close(ctx)
		assertProcessGroupGone(t, pgid2)
	})
}

// ==============================
// 4. 共享进程崩溃分离收敛 + Warmup 借道复用 + InvalidateKind 平滑排空
// ==============================

func TestACPMuxPoolCrashSplitWarmupReuseAndInvalidate(t *testing.T) {
	ctx := context.Background()
	mockBin := createMockWrapperScript(t, "acp")
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()
	reg := harness.NewRegistry(harness.DriverDeps{Supervisor: sup}, drv)
	t.Cleanup(func() { _ = reg.Close(context.Background()) })

	ws := t.TempDir()
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options: map[string]string{
			"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
		},
	}
	deps := harness.DriverDeps{Supervisor: sup}

	// 1. 首次 Warmup 建立洁净热槽连接（LivePooledProcessCount == 1）。
	w1, err := drv.Warmup(ctx, cfg, nil, deps)
	if err != nil || !w1.Ready || len(w1.ConfigOptions) == 0 {
		t.Fatalf("initial Warmup failed: res=%+v err=%v", w1, err)
	}
	if reg.LivePooledProcessCount() != 1 {
		t.Fatalf("expected Warmup to retain 1 warm bucket process, got %d", reg.LivePooledProcessCount())
	}

	// 2. 紧接着建 2 个同桶真实会话，直接复用热槽，依然仅 1 个进程！
	sRun, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-crash-run",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sRun.Close(context.Background()) }()

	sIdle, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-crash-idle",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sIdle.Close(context.Background()) }()

	if reg.LivePooledProcessCount() != 1 {
		t.Fatalf("expected Warmup + 2 sessions to share 1 OS process, got %d", reg.LivePooledProcessCount())
	}

	// 3. 活会话存在期间再次 Warmup 借道活连接，零新增进程且毫秒级返回。
	wStart := time.Now()
	w2, err := drv.Warmup(ctx, cfg, nil, deps)
	if err != nil || !w2.Ready || len(w2.ConfigOptions) == 0 {
		t.Fatalf("reuse Warmup failed: res=%+v err=%v", w2, err)
	}
	if reg.LivePooledProcessCount() != 1 {
		t.Fatalf("expected reuse Warmup to add 0 processes, got %d", reg.LivePooledProcessCount())
	}
	if elapsed := time.Since(wStart); elapsed > 2*time.Second {
		t.Fatalf("expected reuse Warmup to be fast, took %v", elapsed)
	}

	// 4. 共享进程意外强杀崩溃：运行中会话结算 FAILED，空闲会话静默发出 CanonicalEventSessionDetached 且不刷错误！
	if _, err := sRun.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-boom", Prompt: "block_until_cancel"}); err != nil {
		t.Fatal(err)
	}
	waitForEvent(t, sRun.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "working..."
	})

	sharedPGID := sRun.(pgidProvider).PGID()
	if err := syscall.Kill(-sharedPGID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL shared process group: %v", err)
	}

	settledRun, _ := waitForEvent(t, sRun.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settledRun.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected running session settled FAILED after shared crash, got %v", settledRun.TurnStatus)
	}

	// 空闲会话必须收到 CanonicalEventSessionDetached 且不收到任何 error SystemNotice，随后 events 关闭。
	sawDetached := false
	drainDeadline := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-sIdle.Events():
			if !ok {
				goto idleDone
			}
			if ev.Kind == contracts.CanonicalEventSessionDetached {
				sawDetached = true
			}
			if ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeLevel == "error" {
				t.Fatalf("idle pooled session must not emit error SystemNotice on shared crash: %+v", ev)
			}
		case <-drainDeadline:
			t.Fatal("timed out waiting for idle session events channel close after shared crash")
		}
	}
idleDone:
	if !sawDetached {
		t.Fatal("expected idle pooled session to emit CanonicalEventSessionDetached on shared crash")
	}

	// 故障连接须已从池摘除，重开立即起新健康进程。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && reg.LivePooledProcessCount() != 0 {
		time.Sleep(15 * time.Millisecond)
	}
	if reg.LivePooledProcessCount() != 0 {
		t.Fatalf("expected crashed bucket removed from pool, still live=%d", reg.LivePooledProcessCount())
	}

	// 5. InvalidateKind 停接旧桶但不强杀存量活跃会话；新会话走新桶，旧会话关闭后旧桶自动排空销毁。
	sOld, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-old-bucket",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	oldPGID := sOld.(pgidProvider).PGID()
	oldPID, _, _ := strings.Cut(runSimplePromptAndCollectText(t, sOld, "old-1", "echo_pid"), "|")

	reg.InvalidateKind(corev1.HarnessKind_HARNESS_KIND_ACP)

	// 旧会话仍可继续完成对话不被暴力掐断。
	if out := runSimplePromptAndCollectText(t, sOld, "old-2", "echo_pid"); !strings.HasPrefix(out, oldPID+"|") {
		t.Fatalf("expected existing session to remain alive after InvalidateKind, got %q", out)
	}

	// 新会话必须分配全新进程。
	sNew, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-new-bucket",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sNew.Close(context.Background()) }()
	newPID, _, _ := strings.Cut(runSimplePromptAndCollectText(t, sNew, "new-1", "echo_pid"), "|")
	if newPID == oldPID {
		t.Fatalf("expected new session after InvalidateKind to run in new process, both=%s", newPID)
	}

	// 关闭旧会话后，draining 的旧桶自动异步排空并终止原 OS 进程组。
	_ = sOld.Close(ctx)
	assertProcessGroupGone(t, oldPGID)
}

// ==============================
// 5. Wave 3.3 终检安全与并发回归：Worktree 隔离、悬空软链拦截、未验证热槽拒复用、重复 ID 零误发与静态 add_dir 指纹
// ==============================

func TestACPMuxPoolAuditRegressions(t *testing.T) {
	ctx := context.Background()
	mockBin := createMockWrapperScript(t, "acp")
	sup := newTestSupervisor(t)

	// 5.1 P0-1 & P0-3：虚拟项目 Worktree != OriginRootPath 时绝不泄漏主仓目录，且悬空符号链接写入必被拒绝。
	t.Run("virtual_project_worktree_excludes_origin_and_blocks_dangling_symlink", func(t *testing.T) {
		drv := external.NewACPDriver()
		t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

		originDir := t.TempDir()
		worktreeDir := t.TempDir()
		projDir := t.TempDir()
		outsideDir := t.TempDir()

		originSecret := filepath.Join(originDir, "origin-only.txt")
		wtFile := filepath.Join(worktreeDir, "wt-ok.txt")
		if err := os.WriteFile(originSecret, []byte("ORIGIN_SECRET"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(wtFile, []byte("WT_OK"), 0o600); err != nil {
			t.Fatal(err)
		}
		outsideTarget := filepath.Join(outsideDir, "escaped.txt")
		danglingLink := filepath.Join(worktreeDir, "dangling.txt")
		if err := os.Symlink(outsideTarget, danglingLink); err != nil {
			t.Fatal(err)
		}

		cfg := &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: mockBin,
			Options: map[string]string{
				"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
			},
		}
		sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:           "sess-wt-iso",
			ProjectID:           "proj-wt-1",
			WorkspaceRoot:       originDir,
			EffectiveCWD:        projDir,
			SandboxAllowedPaths: []string{worktreeDir},
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, harness.DriverDeps{Supervisor: sup})
		if err != nil {
			t.Fatalf("Open pooled worktree session: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if out := runSimplePromptAndCollectText(t, sess, "t-wt-ok", "read_file:"+wtFile); out != "READ:WT_OK" {
			t.Fatalf("expected reading active worktree file to succeed, got %q", out)
		}
		if out := runSimplePromptAndCollectText(t, sess, "t-origin-deny", "read_file:"+originSecret); !strings.HasPrefix(out, "DENIED:") {
			t.Fatalf("SECURITY VIOLATION (P0-1): worktree session read unmounted origin repo: %q", out)
		}
		if out := runSimplePromptAndCollectText(t, sess, "t-dangling-deny", "write_file:"+danglingLink+"|pwned"); !strings.HasPrefix(out, "DENIED:") {
			t.Fatalf("SECURITY VIOLATION (P0-3): write through dangling symlink was allowed: %q", out)
		}
		if _, statErr := os.Stat(outsideTarget); !os.IsNotExist(statErr) {
			t.Fatalf("SECURITY VIOLATION (P0-3): outside target file was created via dangling symlink: err=%v", statErr)
		}
	})

	// 5.2 P1-8：Warmup 留存的未验证 HTTP 连接绝不能被无 Bridge 的普通建会直接复用进共享池。
	t.Run("unverified_warm_slot_rejected_for_bridgeless_open", func(t *testing.T) {
		drv := external.NewACPDriver()
		t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

		ws := t.TempDir()
		cfg := &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: mockBin,
			// 未设置 VERDOR_MOCK_ACP_MCP_HTTP=1 -> Initialize 返回 Http=false
		}
		deps := harness.DriverDeps{Supervisor: sup}

		if wRes, err := drv.Warmup(ctx, cfg, nil, deps); err != nil || !wRes.Ready {
			t.Fatalf("Warmup failed: res=%+v err=%v", wRes, err)
		}
		if drv.LivePooledProcessCount() != 1 {
			t.Fatalf("expected 1 unverified warm slot after Warmup, got %d", drv.LivePooledProcessCount())
		}

		// 不带 MCPBridge 的普通建会绝不可复用未验证热槽，须走独占进程。
		s1, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-nobridge-1",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open bridgeless session: %v", err)
		}
		defer func() { _ = s1.Close(context.Background()) }()
		if s1.(contracts.PoolMetadataSession).PoolMetadata().Pooled {
			t.Fatal("SECURITY VIOLATION (P1-8): bridgeless open reused unverified warm slot without HTTP MCP verification")
		}
	})

	// 5.3 P1-9 & P2-7 & P1-7：重复 ExternalSessionID 拒发 RPC 改走独占；静态 add_dir 不致误重开；ClosePool 后阻断所有建会。
	t.Run("duplicate_ext_id_static_add_dir_and_close_gate", func(t *testing.T) {
		drv := external.NewACPDriver()
		ws := t.TempDir()
		staticDir := t.TempDir()
		mountDir1 := t.TempDir()
		mountDir2 := t.TempDir()

		cfg := &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: mockBin,
			Options: map[string]string{
				"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
				"add_dir":                      staticDir,
			},
		}
		deps := harness.DriverDeps{Supervisor: sup}

		s1, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:           "sess-dup-1",
			ProjectID:           "proj-dup",
			WorkspaceRoot:       ws,
			EffectiveCWD:        ws,
			SandboxAllowedPaths: []string{mountDir1},
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open s1: %v", err)
		}
		defer func() { _ = s1.Close(context.Background()) }()

		// P2-7：传入相同的挂载集合（不含静态 add_dir），NeedsWorkspaceReopen 必须返回 false；增删挂载才返回 true。
		sync1 := s1.(contracts.WorkspaceSyncableSession)
		if sync1.NeedsWorkspaceReopen([]string{mountDir1}) {
			t.Fatal("regression (P2-7): unchanged mount set triggered false-positive NeedsWorkspaceReopen with static add_dir")
		}
		if !sync1.NeedsWorkspaceReopen([]string{mountDir1, mountDir2}) {
			t.Fatal("expected NeedsWorkspaceReopen=true when dynamic mount set changes")
		}

		// P1-9：用同一 ExternalSessionID 在同桶打开第二个会话时，不污染 s1 且安全分流至独占进程。
		s2, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:           "sess-dup-2",
			ProjectID:           "proj-dup",
			WorkspaceRoot:       ws,
			EffectiveCWD:        ws,
			ExternalSessionID:   s1.ExternalSessionID(),
			SandboxAllowedPaths: []string{mountDir1},
			HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open duplicate external ID s2: %v", err)
		}
		defer func() { _ = s2.Close(context.Background()) }()
		if s2.(contracts.PoolMetadataSession).PoolMetadata().Pooled {
			t.Fatal("expected duplicate ExternalSessionID on occupied shared conn to redirect to dedicated process")
		}
		// 确认 s1 完好无损。
		if out := runSimplePromptAndCollectText(t, s1, "t-s1-intact", "echo_pid"); !strings.Contains(out, "PID=") {
			t.Fatalf("expected s1 to remain intact after duplicate-ID collision, got %q", out)
		}

		// P1-7：关闭连接池后，即便 stdio-only 回退分支也必须拒绝启动。
		if err := drv.ClosePool(ctx); err != nil {
			t.Fatalf("ClosePool: %v", err)
		}
		if _, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-after-close",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			MCPBridge: &contracts.MCPBridgeSpec{
				ShimCommand: "/usr/bin/env",
			},
		}, cfg, deps); err == nil {
			t.Fatal("regression (P1-7): Open succeeded after ClosePool on stdio-only fallback path")
		}
	})
}

func TestACPMuxPoolFDHealthReclaimAndForceClose(t *testing.T) {
	ctx := context.Background()
	mockBin := createMockWrapperScript(t, "acp")
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	ws := t.TempDir()
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options: map[string]string{
			"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
		},
	}
	deps := harness.DriverDeps{Supervisor: sup}

	openPooled := func(id string) contracts.HarnessSession {
		sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     id,
			ProjectID:     "proj-fd-reclaim",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open(%s): %v", id, err)
		}
		return sess
	}

	s1 := openPooled("sess-fd-1")
	m1 := s1.(contracts.PoolMetadataSession).PoolMetadata()
	if !m1.Pooled || m1.OSPID <= 0 || m1.ProcessKey == "" {
		t.Fatalf("expected pooled session with valid OSPID/ProcessKey, got %+v", m1)
	}

	// 触发极低软 FD 水位（1）：s1 仍活跃时应标为 Drained 但不可 Evicted，且后续新开同桶会话切到新进程。
	statuses := drv.InspectAndReclaimPooledFDs(ctx, 1)
	if len(statuses) != 1 || statuses[0].ProcessKey != m1.ProcessKey || !statuses[0].Drained || statuses[0].Evicted || statuses[0].FDCount <= 0 {
		t.Fatalf("expected drained non-evicted status for %s, got %+v", m1.ProcessKey, statuses)
	}

	s2 := openPooled("sess-fd-2")
	defer func() { _ = s2.Close(context.Background()) }()
	m2 := s2.(contracts.PoolMetadataSession).PoolMetadata()
	if m2.ProcessKey == m1.ProcessKey {
		t.Fatalf("expected new session to spin up fresh process instead of drained %s", m1.ProcessKey)
	}

	// 关闭 s1 后，draining 进程应立即被接管收尾并最终从 LivePooledProcessCount 中清除。
	if err := s1.Close(ctx); err != nil {
		t.Fatalf("Close(s1): %v", err)
	}
	statuses = drv.InspectAndReclaimPooledFDs(ctx, 1)
	for _, st := range statuses {
		if st.ProcessKey == m1.ProcessKey && !st.Evicted {
			t.Fatalf("expected emptied drained %s to be evicted/closing, got %+v", m1.ProcessKey, st)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && drv.LivePooledProcessCount() != 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if cnt := drv.LivePooledProcessCount(); cnt != 1 {
		t.Fatalf("expected LivePooledProcessCount=1 after closing drained s1, got %d", cnt)
	}

	// 强制熔断关闭 s2 所在共享进程后，LivePooledProcessCount 应降为 0。
	if !drv.ForceClosePooledProcess(ctx, m2.ProcessKey) {
		t.Fatalf("expected ForceClosePooledProcess(%s) to return true", m2.ProcessKey)
	}
	if cnt := drv.LivePooledProcessCount(); cnt != 0 {
		t.Fatalf("expected LivePooledProcessCount=0 after force close, got %d", cnt)
	}
}

func TestAntigravityPoolIsolatesCrossProjectAndSharesSameProject(t *testing.T) {
	ctx := context.Background()
	mockBin := createMockWrapperScript(t, "acp")
	sup := newTestSupervisor(t)
	drv := external.NewAntigravityDriverWithDir(t.TempDir())
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	wsA := t.TempDir()
	wsB := t.TempDir()
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options: map[string]string{
			"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
		},
	}
	deps := harness.DriverDeps{Supervisor: sup}

	openAgy := func(id, projectID, ws string) contracts.HarnessSession {
		sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     id,
			ProjectID:     projectID,
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID:    "antigravity",
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open(%s): %v", id, err)
		}
		return sess
	}

	// 同项目下的主会话与子会话共享同一底层 agy 进程。
	s1 := openAgy("agy-p1-main", "proj-alpha", wsA)
	defer func() { _ = s1.Close(context.Background()) }()
	s2 := openAgy("agy-p1-sub", "proj-alpha", wsA)
	defer func() { _ = s2.Close(context.Background()) }()

	m1 := s1.(contracts.PoolMetadataSession).PoolMetadata()
	m2 := s2.(contracts.PoolMetadataSession).PoolMetadata()
	if !m1.Pooled || !m2.Pooled || m1.ProcessKey == "" || m1.ProcessKey != m2.ProcessKey {
		t.Fatalf("expected same-project sessions to share pooled agy process, got m1=%+v m2=%+v", m1, m2)
	}
	if cnt := drv.LivePooledProcessCount(); cnt != 1 {
		t.Fatalf("expected 1 live pooled agy process for proj-alpha, got %d", cnt)
	}

	// 跨项目会话必须物理隔离到独立 agy 进程，避免全局 Active Workspaces 跨项目串扰。
	s3 := openAgy("agy-p2-main", "proj-beta", wsB)
	defer func() { _ = s3.Close(context.Background()) }()
	m3 := s3.(contracts.PoolMetadataSession).PoolMetadata()
	if !m3.Pooled || m3.ProcessKey == "" || m3.ProcessKey == m1.ProcessKey {
		t.Fatalf("expected cross-project session to use isolated agy process, got m1=%+v m3=%+v", m1, m3)
	}
	if cnt := drv.LivePooledProcessCount(); cnt != 2 {
		t.Fatalf("expected 2 live pooled agy processes across 2 projects, got %d", cnt)
	}

	// Antigravity Warmup 应走短生命周期 1:1 探测并立即回收，不留下孤儿热桶。
	wRes, err := drv.Warmup(ctx, cfg, nil, deps)
	if err != nil || wRes == nil || !wRes.Ready {
		t.Fatalf("expected Antigravity Warmup Ready, got (%+v, %v)", wRes, err)
	}
	if cnt := drv.LivePooledProcessCount(); cnt != 2 {
		t.Fatalf("expected Antigravity Warmup to leave no orphan pooled bucket (want 2, got %d)", cnt)
	}
}
