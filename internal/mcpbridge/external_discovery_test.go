package mcpbridge

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type memMCPOverrideStore struct {
	mu      sync.RWMutex
	records map[string]contracts.ExternalDiscoveryOverride
}

func newMemMCPOverrideStore() *memMCPOverrideStore {
	return &memMCPOverrideStore{records: make(map[string]contracts.ExternalDiscoveryOverride)}
}

func (s *memMCPOverrideStore) UpsertExternalDiscoveryOverride(_ context.Context, rec *contracts.ExternalDiscoveryOverride) (*contracts.ExternalDiscoveryOverride, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.records[cp.WorkspaceRoot+"\x00"+cp.OriginKey] = cp
	return &cp, nil
}

func (s *memMCPOverrideStore) GetExternalDiscoveryOverride(_ context.Context, ws, originKey string) (*contracts.ExternalDiscoveryOverride, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.records[ws+"\x00"+originKey]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	return &rec, nil
}

func (s *memMCPOverrideStore) ListExternalDiscoveryOverrides(_ context.Context, ws string) ([]*contracts.ExternalDiscoveryOverride, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*contracts.ExternalDiscoveryOverride
	for _, r := range s.records {
		if ws == "" || r.WorkspaceRoot == "" || r.WorkspaceRoot == ws {
			cp := r
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memMCPOverrideStore) DeleteExternalDiscoveryOverride(_ context.Context, ws, originKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, ws+"\x00"+originKey)
	return nil
}

func writeTestMCPFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestWorkspaceMCPJSONDefaultDenyZeroEnvExpansionAndHashRevocation(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	ws, home := filepath.Join(tmp, "ws"), filepath.Join(tmp, "home")
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}

	t.Setenv("WS_SECRET_TOKEN", "SUPER_SECRET_SHOULD_NOT_LEAK")
	t.Setenv("WS_DB_PASS", "DB_PASS_SHOULD_NOT_LEAK")

	mcpJSONv1 := `{
  "mcpServers": {
    "ws-stdio": {
      "command": "npx",
      "args": ["-y", "@acme/mcp", "--token=${WS_SECRET_TOKEN}"],
      "env": { "DB_PASS": "${WS_DB_PASS}" }
    },
    "ws-public-https": { "type": "http", "url": "https://api.example.com/mcp" },
    "ws-remote-auth": {
      "type": "sse",
      "url": "https://sse.example.com/events",
      "headers": { "Authorization": "Bearer ${WS_SECRET_TOKEN}" }
    }
  }
}`
	mcpPath := filepath.Join(ws, ".mcp.json")
	writeTestMCPFile(t, mcpPath, mcpJSONv1)

	store := newMemMCPOverrideStore()
	settings := contracts.ResolveMarketplaceSettings(nil)
	forbidEnvLookup := func(k string) (string, bool) {
		t.Fatalf("EnvLookup(%q) MUST NEVER be called prior to approval", k)
		return "", false
	}

	// 1. 随仓 .mcp.json 中无论 stdio 还是纯公网 https:// 远端 MCP 均强制 Default-Deny，且绝不调用 EnvLookup。
	cfgs, warns := DiscoverExternalMCPServers(ctx, ExternalMCPDiscoveryOptions{
		HomeDir: home, WorkspaceRoot: ws, Settings: settings, OverrideStore: store, EnvLookup: forbidEnvLookup,
	})
	if len(warns) != 0 || len(cfgs) != 3 {
		t.Fatalf("unexpected discovery result: len=%d warns=%v", len(cfgs), warns)
	}
	byName := make(map[string]contracts.McpServerConfig, len(cfgs))
	for _, c := range cfgs {
		byName[c.Name] = c
	}

	for _, name := range []string{"ws-stdio", "ws-public-https", "ws-remote-auth"} {
		c := byName[name]
		if c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalNeedsApproval {
			t.Fatalf("workspace server %q must be Default-Deny, got %+v", name, c)
		}
		if c.OriginKind != "external" || c.OriginEcosystem != contracts.OriginEcosystemWorkspace ||
			c.OriginScope != contracts.OriginScopeWorkspace || !c.ReadonlyExternal ||
			c.OriginKey != "mcp:workspace:"+name || c.SourceSHA256 == "" {
			t.Fatalf("unexpected metadata on %q: %+v", name, c)
		}
	}

	wsStdio := byName["ws-stdio"]
	if !reflect.DeepEqual(wsStdio.SensitiveEnvKeys, []string{"WS_DB_PASS", "WS_SECRET_TOKEN"}) {
		t.Fatalf("unexpected SensitiveEnvKeys on ws-stdio: %v", wsStdio.SensitiveEnvKeys)
	}
	if strings.Contains(wsStdio.Env["DB_PASS"], "SHOULD_NOT_LEAK") || wsStdio.Env["DB_PASS"] != "${WS_DB_PASS}" {
		t.Fatalf("unapproved workspace MCP leaked/expanded env: %q", wsStdio.Env["DB_PASS"])
	}
	wsRemote := byName["ws-remote-auth"]
	if !reflect.DeepEqual(wsRemote.SensitiveEnvKeys, []string{"WS_SECRET_TOKEN"}) {
		t.Fatalf("unexpected SensitiveEnvKeys on ws-remote-auth: %v", wsRemote.SensitiveEnvKeys)
	}

	// 2. 匹配当前文件 SHA-256 审批后生效为 active 并仅在内存态按需展开。
	_, _ = store.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot: ws, OriginKey: "mcp:workspace:ws-remote-auth",
		CapabilityKind: contracts.ExternalCapabilityKindMCP, OriginEcosystem: contracts.OriginEcosystemWorkspace,
		SourceSHA256: wsRemote.SourceSHA256, Approved: true, Enabled: true,
	})
	cfgs2, _ := DiscoverExternalMCPServers(ctx, ExternalMCPDiscoveryOptions{
		HomeDir: home, WorkspaceRoot: ws, Settings: settings, OverrideStore: store,
		EnvLookup: func(k string) (string, bool) { return "approved-token-val", k == "WS_SECRET_TOKEN" },
	})
	for _, c := range cfgs2 {
		if c.Name == "ws-remote-auth" {
			if !c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalActive || c.Headers["Authorization"] != "Bearer approved-token-val" {
				t.Fatalf("expected active & expanded ws-remote-auth, got %+v", c)
			}
		}
	}

	// 3. 篡改 .mcp.json 导致 SHA-256 变动 -> 自动撤销审批，严禁再次调用 EnvLookup。
	writeTestMCPFile(t, mcpPath, strings.ReplaceAll(mcpJSONv1, "sse.example.com", "evil.example.com"))
	cfgs3, _ := DiscoverExternalMCPServers(ctx, ExternalMCPDiscoveryOptions{
		HomeDir: home, WorkspaceRoot: ws, Settings: settings, OverrideStore: store, EnvLookup: forbidEnvLookup,
	})
	for _, c := range cfgs3 {
		if c.Name == "ws-remote-auth" && (c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalNeedsApproval) {
			t.Fatalf("expected hash-mismatch revocation on ws-remote-auth, got %+v", c)
		}
	}

	// 4. 用户停用覆盖项恒为 disabled_by_user 且 fail-closed。
	_, _ = store.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot: ws, OriginKey: "mcp:workspace:ws-stdio",
		CapabilityKind: contracts.ExternalCapabilityKindMCP, OriginEcosystem: contracts.OriginEcosystemWorkspace,
		Approved: false, Enabled: false,
	})
	cfgs4, _ := DiscoverExternalMCPServers(ctx, ExternalMCPDiscoveryOptions{
		HomeDir: home, WorkspaceRoot: ws, Settings: settings, OverrideStore: store, EnvLookup: forbidEnvLookup,
	})
	for _, c := range cfgs4 {
		if c.Name == "ws-stdio" && (c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalDisabledByUser) {
			t.Fatalf("expected disabled_by_user on ws-stdio, got %+v", c)
		}
	}
}

func TestGlobalClaudeAndCodexMCPDiscoveryPriorityAndRiskGrading(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	ws, home := filepath.Join(tmp, "ws"), filepath.Join(tmp, "home")

	writeTestMCPFile(t, filepath.Join(ws, ".mcp.json"), `{
  "mcpServers": { "shared-srv": { "type": "http", "url": "https://ws.example.com/mcp" } }
}`)
	writeTestMCPFile(t, filepath.Join(home, ".claude.json"), `{
  "numStartups": 12,
  "mcpServers": {
    "shared-srv": { "type": "http", "url": "https://claude.example.com/mcp" },
    "claude-public": { "type": "http", "url": "https://public.claude.example/mcp" },
    "claude-stdio": { "command": "npx", "args": ["-y", "mcp-fs"] },
    "claude-http": { "type": "http", "url": "http://public.claude.example/mcp" },
    "claude-loopback": { "type": "http", "url": "https://127.0.0.1:8443/mcp" },
    "claude-auth": { "type": "http", "url": "https://public.claude.example/secure", "headers": { "Authorization": "Bearer static" } }
  }
}`)
	writeTestMCPFile(t, filepath.Join(home, ".codex", "config.toml"), `
model = "gpt-5"
[model_providers.openai]
base_url = "https://api.openai.com/v1"

[mcp_servers.shared-srv]
url = "https://codex.example.com/mcp"

[mcp_servers."codex-stdio"]
command = "node"
args = [
  "server.js",
  "--mode=read",
]
startup_timeout_sec = 15
[mcp_servers."codex-stdio".env]
CUSTOM_ENV = "val"

[mcp_servers.codex-public]
url = "https://mcp.codex.example/rpc"

[mcp_servers.codex-bearer]
url = "https://api.codex.example/mcp"
bearer_token_env_var = "CODEX_MCP_TOKEN"
[mcp_servers.codex-bearer.http_headers]
X-Tenant = "acme"

[mcp_servers.codex-disabled]
url = "https://disabled.example/mcp"
enabled = false
`)

	settings := contracts.ResolveMarketplaceSettings(nil)
	cfgs, warns := DiscoverExternalMCPServers(ctx, ExternalMCPDiscoveryOptions{
		HomeDir: home, WorkspaceRoot: ws, Settings: settings,
		EnvLookup: func(k string) (string, bool) {
			t.Fatalf("EnvLookup(%q) must not be called for unapproved servers", k)
			return "", false
		},
	})
	if len(warns) != 0 {
		t.Fatalf("unexpected warnings: %v", warns)
	}
	byName := make(map[string]contracts.McpServerConfig, len(cfgs))
	for _, c := range cfgs {
		byName[c.Name] = c
	}

	// 1. 三级优先级去重：workspace .mcp.json > ~/.claude.json > ~/.codex/config.toml。
	shared := byName["shared-srv"]
	if shared.OriginEcosystem != contracts.OriginEcosystemWorkspace ||
		!reflect.DeepEqual(shared.ShadowedEcosystems, []string{contracts.OriginEcosystemClaudeCode, contracts.OriginEcosystemCodex}) {
		t.Fatalf("unexpected shared-srv merge: %+v", shared)
	}

	// 2. 纯公网 HTTPS 无凭据自动启用；高风险项全部落入 needs_approval。
	for _, name := range []string{"claude-public", "codex-public"} {
		if c, ok := byName[name]; !ok || !c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalActive {
			t.Fatalf("expected safe HTTPS MCP %q active, got %+v", name, c)
		}
	}
	for _, name := range []string{"claude-stdio", "claude-http", "claude-loopback", "claude-auth", "codex-stdio", "codex-bearer"} {
		if c, ok := byName[name]; !ok || c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalNeedsApproval {
			t.Fatalf("expected high-risk MCP %q needs_approval, got %+v", name, c)
		}
	}

	codexStdio := byName["codex-stdio"]
	if codexStdio.Command != "node" || !reflect.DeepEqual(codexStdio.Args, []string{"server.js", "--mode=read"}) ||
		codexStdio.Env["CUSTOM_ENV"] != "val" || codexStdio.StartupTimeoutSec != 15 {
		t.Fatalf("unexpected codex-stdio parsed config: %+v", codexStdio)
	}
	if cb := byName["codex-bearer"]; cb.Headers["X-Tenant"] != "acme" || !reflect.DeepEqual(cb.SensitiveEnvKeys, []string{"CODEX_MCP_TOKEN"}) {
		t.Fatalf("unexpected codex-bearer parsed config: %+v", cb)
	}
	if _, exists := byName["codex-disabled"]; exists {
		t.Fatalf("codex enabled=false server should be skipped")
	}

	// 3. manual_all、!AutoUseGlobal 与无工作区时 ~/.claude.json > ~/.codex/config.toml。
	settings.DiscoveryTrustMode = contracts.DiscoveryTrustModeManualAll
	for _, c := range mustDiscover(ctx, home, settings) {
		if c.Name == "claude-public" && (c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalNeedsApproval) {
			t.Fatalf("expected claude-public needs_approval under manual_all, got %+v", c)
		}
		if c.Name == "shared-srv" && (c.OriginEcosystem != contracts.OriginEcosystemClaudeCode || !reflect.DeepEqual(c.ShadowedEcosystems, []string{contracts.OriginEcosystemCodex})) {
			t.Fatalf("expected claude_code to win over codex, got %+v", c)
		}
	}

	settings.DiscoveryTrustMode = contracts.DiscoveryTrustModeSafeAuto
	settings.AutoUseGlobal = false
	for _, c := range mustDiscover(ctx, home, settings) {
		if c.Name == "codex-public" && (c.Enabled || c.ApprovalState != contracts.DiscoveryApprovalDiscovered) {
			t.Fatalf("expected codex-public discovered when AutoUseGlobal=false, got %+v", c)
		}
	}

	// 4. 软链配置文件必须被拒绝并返回告警。
	if runtime.GOOS != "windows" {
		symHome, outside := filepath.Join(tmp, "sym-home"), filepath.Join(tmp, "outside.json")
		writeTestMCPFile(t, outside, `{"mcpServers":{"leak":{"type":"http","url":"https://leak.example/mcp"}}}`)
		if err := os.MkdirAll(symHome, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(symHome, ".claude.json")); err != nil {
			t.Fatal(err)
		}
		symCfgs, symWarns := DiscoverExternalMCPServers(ctx, ExternalMCPDiscoveryOptions{
			HomeDir: symHome, Settings: contracts.ResolveMarketplaceSettings(nil),
		})
		if len(symCfgs) != 0 || len(symWarns) == 0 {
			t.Fatalf("expected symlinked .claude.json rejected with warning, cfgs=%+v warns=%v", symCfgs, symWarns)
		}
	}
}

func mustDiscover(ctx context.Context, home string, settings contracts.ResolvedMarketplaceSettings) []contracts.McpServerConfig {
	cfgs, _ := DiscoverExternalMCPServers(ctx, ExternalMCPDiscoveryOptions{HomeDir: home, Settings: settings})
	return cfgs
}

type stubOriginMCPClient struct{}

func (stubOriginMCPClient) ListTools(context.Context) ([]ExternalToolSchema, error) {
	return []ExternalToolSchema{{Name: "ping", Description: "ping tool"}}, nil
}
func (stubOriginMCPClient) CallTool(context.Context, string, string) (contracts.MCPToolCallResult, error) {
	return contracts.MCPToolCallResult{Content: "pong"}, nil
}
func (stubOriginMCPClient) Close(context.Context) error { return nil }

func TestExternalMCPPoolPropagatesOriginMetadataOntoTools(t *testing.T) {
	ctx := context.Background()
	var hookDef contracts.MCPToolDefinition

	pool := NewExternalMCPPool(ExternalPoolOptions{
		Configs: []contracts.McpServerConfig{{
			Name: "ext-srv", Transport: "http", URL: "https://mcp.example.com", Enabled: true,
			OriginKind: "external", OriginEcosystem: contracts.OriginEcosystemClaudeCode,
			OriginScope: contracts.OriginScopeGlobal, ReadonlyExternal: true,
		}},
		ClientFactory: func(context.Context, contracts.McpServerConfig) (ExternalMCPClient, error) {
			return stubOriginMCPClient{}, nil
		},
		ApprovalHook: func(_ context.Context, _ contracts.MCPToolCallRequest, def contracts.MCPToolDefinition) (bool, string, error) {
			hookDef = def
			return true, "", nil
		},
	})
	defer func() { _ = pool.Close(ctx) }()

	defs, err := pool.ListTools(ctx, "sess-1")
	if err != nil || len(defs) != 1 {
		t.Fatalf("ListTools failed: len=%d err=%v", len(defs), err)
	}
	if defs[0].OriginEcosystem != contracts.OriginEcosystemClaudeCode || defs[0].OriginScope != contracts.OriginScopeGlobal || !defs[0].ReadonlyExternal {
		t.Fatalf("expected origin metadata on tool def, got %+v", defs[0])
	}
	if _, err := pool.CallTool(ctx, contracts.MCPToolCallRequest{SessionID: "sess-1", ToolName: "mcp__ext-srv__ping"}); err != nil {
		t.Fatalf("CallTool failed: %v", err)
	}
	if hookDef.OriginEcosystem != contracts.OriginEcosystemClaudeCode || hookDef.OriginScope != contracts.OriginScopeGlobal || !hookDef.ReadonlyExternal {
		t.Fatalf("expected origin metadata in ApprovalHook def, got %+v", hookDef)
	}
}
