package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestCodexPool_BucketIsolatesByMCPBridgeTokenHash(t *testing.T) {
	bin := writeMockCodexBinary(t)
	k1 := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c1", &contracts.MCPBridgeSpec{
		ServerName:  "verdor",
		EndpointURL: "http://127.0.0.1:9999/mcp",
		Token:       "token-alpha",
	}, "workspace-write", []string{"app-server", "--stdio"}, nil)
	k2 := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c1", &contracts.MCPBridgeSpec{
		ServerName:  "verdor",
		EndpointURL: "http://127.0.0.1:9999/mcp",
		Token:       "token-beta",
	}, "workspace-write", []string{"app-server", "--stdio"}, nil)
	kNone1 := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c1", nil, "workspace-write", []string{"app-server", "--stdio"}, nil)
	kNone2 := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c1", nil, "workspace-write", []string{"app-server", "--stdio"}, nil)

	if k1.Hash() == k2.Hash() {
		t.Fatal("sessions with distinct MCPBridge tokens must never share the same codexBucketKey hash")
	}
	if kNone1.Hash() != kNone2.Hash() {
		t.Fatal("sessions without MCPBridge in same profile/sandbox must share the same codexBucketKey hash")
	}
}

func TestCodexPool_MultiplexesThreadsWithoutMCPAndIsolatesWithMCP(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	workDir := t.TempDir()
	mockBin := writeMockCodexBinary(t)

	if err := os.MkdirAll(filepath.Join(homeDir, ".codex"), 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, ".codex", "auth.json"), []byte(`{"auth_mode":"chatgpt"}`), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}

	drv := NewCodexDriver()
	defer func() { _ = drv.ClosePool(context.Background()) }()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:       true,
		BinaryPath:    mockBin,
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}
	deps, _ := newPiTestDeps(t)
	deps.Config = &piTestConfigManager{
		paths: contracts.Paths{HomeDir: homeDir, StateDir: stateDir, DaemonDir: stateDir},
	}

	// 无 MCPBridge 的两条会话应复用同一个 app-server OS 进程。
	s1, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:    "c-s1",
		EffectiveCWD: workDir,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open s1: %v", err)
	}
	s2, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:    "c-s2",
		EffectiveCWD: workDir,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open s2: %v", err)
	}
	if drv.LivePooledProcessCount() != 1 {
		t.Fatalf("expected 1 pooled codex process for 2 non-MCP threads, got %d", drv.LivePooledProcessCount())
	}

	// 各自携带独立 MCPBridge Token 的两条会话必须分桶启动独立进程（防止 VERDOR_MCP_TOKEN 串号）。
	s3, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:    "c-s3",
		EffectiveCWD: workDir,
		MCPBridge:    &contracts.MCPBridgeSpec{ServerName: "verdor", EndpointURL: "http://127.0.0.1:18888/mcp", Token: "tok-3"},
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open s3: %v", err)
	}
	s4, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:    "c-s4",
		EffectiveCWD: workDir,
		MCPBridge:    &contracts.MCPBridgeSpec{ServerName: "verdor", EndpointURL: "http://127.0.0.1:18888/mcp", Token: "tok-4"},
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open s4: %v", err)
	}
	if drv.LivePooledProcessCount() != 3 {
		t.Fatalf("expected 3 pooled codex processes (1 shared + 2 distinct MCP tokens), got %d", drv.LivePooledProcessCount())
	}

	_ = s1.Close(context.Background())
	_ = s2.Close(context.Background())
	_ = s3.Close(context.Background())
	_ = s4.Close(context.Background())

	evicted := drv.EvictIdlePooledProcesses(context.Background(), 0, 10)
	if evicted != 3 || drv.LivePooledProcessCount() != 0 {
		t.Fatalf("expected all 3 idle codex processes evicted, evicted=%d live=%d", evicted, drv.LivePooledProcessCount())
	}
	_ = harness.PoolStatsDriver(drv)
	_ = json.RawMessage(nil)
}
