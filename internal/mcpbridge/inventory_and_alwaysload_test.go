package mcpbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
)

type stubFuncToolProvider struct {
	listFn func(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error)
}

func (s stubFuncToolProvider) ListTools(ctx context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
	return s.listFn(ctx, sessionID)
}

func (s stubFuncToolProvider) CallTool(_ context.Context, _ contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	return contracts.MCPToolCallResult{Content: "{}"}, nil
}

type stubSlowExternalClient struct {
	delay time.Duration
	tools []ExternalToolSchema
}

func (c *stubSlowExternalClient) ListTools(ctx context.Context) ([]ExternalToolSchema, error) {
	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.tools, nil
}

func (c *stubSlowExternalClient) CallTool(_ context.Context, _ string, _ string) (contracts.MCPToolCallResult, error) {
	return contracts.MCPToolCallResult{Content: "ok"}, nil
}

func (c *stubSlowExternalClient) Close(_ context.Context) error { return nil }

func createTempSkill(t *testing.T, baseDir, name, desc, body string) {
	t.Helper()
	dir := filepath.Join(baseDir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", name, err)
	}
	raw := "---\nname: " + name + "\ndescription: " + desc + "\n---\n\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte(raw), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}
}

func TestToolsListAlwaysLoadMetaOnlyOnSkillTools(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	reg := skills.NewRegistry(skills.Options{DaemonDir: tmp})

	router := NewRouter()
	skillProv, err := NewSkillToolProvider(reg, nil)
	if err != nil {
		t.Fatalf("NewSkillToolProvider: %v", err)
	}
	if err := router.RegisterProvider(ToolProviderEntry{Name: "skills", Provider: skillProv, Executor: skillProv}); err != nil {
		t.Fatalf("RegisterProvider skills: %v", err)
	}
	if err := router.RegisterTool(contracts.MCPToolDefinition{
		Name:        "verdor_custom_tool",
		Description: "custom builtin",
		Source:      "builtin",
	}, func(_ context.Context, _ contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{Content: "ok"}, nil
	}); err != nil {
		t.Fatalf("RegisterTool: %v", err)
	}
	if err := router.RegisterTool(contracts.MCPToolDefinition{
		Name:        "plugin__verdor-github__gh",
		Description: "github proxy",
		Source:      "plugin",
		SourceID:    "verdor-github",
		DisplayName: "GitHub",
	}, func(_ context.Context, _ contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{Content: "ok"}, nil
	}); err != nil {
		t.Fatalf("RegisterTool plugin: %v", err)
	}

	srv, err := NewServer(ServerOptions{Router: router})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	spec, err := srv.IssueSession("sess_meta")
	if err != nil {
		t.Fatalf("IssueSession: %v", err)
	}

	body := []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, spec.EndpointURL, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+spec.Token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http Do: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var rpcResp struct {
		Result struct {
			Tools []struct {
				Name string         `json:"name"`
				Meta map[string]any `json:"_meta"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpcResp); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	if len(rpcResp.Result.Tools) != 4 {
		t.Fatalf("want 4 tools, got %d", len(rpcResp.Result.Tools))
	}
	for _, item := range rpcResp.Result.Tools {
		wantAlways := item.Name == ToolNameListSkills || item.Name == ToolNameReadSkill
		gotAlways, _ := item.Meta["antigravity/alwaysLoad"].(bool)
		if wantAlways && !gotAlways {
			t.Fatalf("tool %q missing _meta['antigravity/alwaysLoad']=true, meta=%v", item.Name, item.Meta)
		}
		if !wantAlways && len(item.Meta) != 0 {
			t.Fatalf("non-skill tool %q must not carry _meta, got %v", item.Name, item.Meta)
		}
	}
}

func TestInspectSessionToolInventoryFilterAuthAndZeroBlock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	reg := skills.NewRegistry(skills.Options{DaemonDir: tmp})

	extPool := NewExternalMCPPool(ExternalPoolOptions{
		Configs: []contracts.McpServerConfig{
			{
				Name:             "fast",
				Transport:        "stdio",
				Command:          "fast-cmd",
				Enabled:          true,
				OriginEcosystem:  contracts.OriginEcosystemClaudeCode,
				ReadonlyExternal: true,
			},
			{
				Name:      "slow",
				Transport: "stdio",
				Command:   "slow-cmd",
				Enabled:   true,
			},
		},
		ClientFactory: func(_ context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, error) {
			if cfg.Name == "fast" {
				return &stubSlowExternalClient{
					tools: []ExternalToolSchema{{Name: "ping", Description: "fast ping", InputSchemaJSON: `{"type":"object"}`}},
				}, nil
			}
			// 慢外部 MCP：若触发同步连接则耗时 3 秒，零阻塞路径绝不允许触发。
			return &stubSlowExternalClient{
				delay: 3 * time.Second,
				tools: []ExternalToolSchema{{Name: "hang", Description: "slow"}},
			}, nil
		},
		ListTimeout: 4 * time.Second,
	})
	defer func() { _ = extPool.Close(context.Background()) }()

	// 仅预热 fast 服务器，让 slow 保持未连接态。
	if _, ok, err := extPool.ResolveTool(ctx, "sess_top", "mcp__fast__ping"); err != nil || !ok {
		t.Fatalf("pre-warm fast server failed: ok=%v err=%v", ok, err)
	}

	router := NewRouter()
	skillProv, _ := NewSkillToolProvider(reg, nil)
	_ = router.RegisterProvider(ToolProviderEntry{Name: "skills", Provider: skillProv, Executor: skillProv})
	_ = router.RegisterProvider(ToolProviderEntry{
		Name:   "computer",
		Prefix: ComputerToolPrefix,
		Provider: stubFuncToolProvider{
			listFn: func(c context.Context, sessionID string) ([]contracts.MCPToolDefinition, error) {
				auth, ok := contracts.MCPCallAuthFromContext(c)
				if !ok || auth.Scope != contracts.MCPTokenScopeSession || auth.SessionID != sessionID {
					return nil, nil
				}
				return []contracts.MCPToolDefinition{{
					Name:        "verdor_computer_status",
					Description: "status",
					Source:      "builtin",
				}}, nil
			},
		},
		Executor: stubFuncToolProvider{},
	})
	_ = router.RegisterTool(contracts.MCPToolDefinition{
		Name:        "plugin__verdor-github__gh",
		Description: "gh proxy",
		Source:      "plugin",
		SourceID:    "verdor-github",
		DisplayName: "GitHub",
	}, func(_ context.Context, _ contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
		return contracts.MCPToolCallResult{Content: "ok"}, nil
	})
	_ = router.RegisterProvider(ToolProviderEntry{
		Name:     "external_mcp",
		Prefix:   ExternalMCPToolPrefix,
		Provider: extPool,
		Executor: extPool,
	})

	srv, err := NewServer(ServerOptions{
		Router: router,
		ToolFilter: func(_ context.Context, sessionID string, tools []contracts.MCPToolDefinition) []contracts.MCPToolDefinition {
			if sessionID != "sess_sub_pt" {
				return tools
			}
			out := make([]contracts.MCPToolDefinition, 0, len(tools))
			for _, item := range tools {
				if strings.HasPrefix(item.Name, ComputerToolPrefix) {
					continue
				}
				if item.ReadonlyExternal && item.OriginEcosystem == contracts.OriginEcosystemClaudeCode {
					continue
				}
				out = append(out, item)
			}
			return out
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	start := time.Now()
	topItems, err := srv.InspectSessionToolInventory(ctx, "sess_top")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("InspectSessionToolInventory(top): %v", err)
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("InspectSessionToolInventory blocked on slow external MCP (%v)", elapsed)
	}

	byName := make(map[string]contracts.SessionToolInventoryItem, len(topItems))
	for _, it := range topItems {
		byName[it.Name] = it
	}
	if !byName[ToolNameListSkills].AlwaysLoaded || !byName[ToolNameReadSkill].AlwaysLoaded {
		t.Fatalf("skill tools must have AlwaysLoaded=true: %+v", byName)
	}
	if _, ok := byName["verdor_computer_status"]; !ok {
		t.Fatalf("expected verdor_computer_status visible with session auth context")
	}
	if gh, ok := byName["plugin__verdor-github__gh"]; !ok || gh.SourceKind != "plugin" || gh.SourceID != "verdor-github" || gh.DisplayName != "GitHub" {
		t.Fatalf("unexpected plugin tool inventory item: %+v", gh)
	}
	if ext, ok := byName["mcp__fast__ping"]; !ok || ext.SourceKind != "external_mcp" || ext.SourceID != "fast" || ext.DisplayName != "fast" {
		t.Fatalf("unexpected external mcp tool inventory item: %+v", ext)
	}
	if _, slowPresent := byName["mcp__slow__hang"]; slowPresent {
		t.Fatalf("unconnected slow server must not appear in cached snapshot")
	}

	subItems, err := srv.InspectSessionToolInventory(ctx, "sess_sub_pt")
	if err != nil {
		t.Fatalf("InspectSessionToolInventory(sub): %v", err)
	}
	for _, it := range subItems {
		if it.Name == "verdor_computer_status" || it.Name == "mcp__fast__ping" {
			t.Fatalf("toolFilter did not prune %q for subsession/passthrough", it.Name)
		}
	}
}

func TestSkillToolProviderSuppressedEcoAndContentBytes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")
	createTempSkill(t, filepath.Join(daemonDir, "skills"), "verdor-guide", "Verdor guide", strings.Repeat("A", 512))
	createTempSkill(t, filepath.Join(homeDir, ".claude", "skills"), "claude-only", "Claude ext", "CLAUDE_BODY")

	reg := skills.NewRegistry(skills.Options{DaemonDir: daemonDir, HomeDir: homeDir})
	reg.SetSessionSuppressedEcosystemProvider(func(_ context.Context, sid string) string {
		if sid == "sess_pt" {
			return contracts.OriginEcosystemClaudeCode
		}
		return ""
	})

	prov, err := NewSkillToolProvider(reg, nil)
	if err != nil {
		t.Fatalf("NewSkillToolProvider: %v", err)
	}

	listRes, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_pt",
		ToolName:      ToolNameListSkills,
		ArgumentsJSON: "{}",
	})
	if err != nil || listRes.IsError {
		t.Fatalf("list skills failed: res=%+v err=%v", listRes, err)
	}
	if strings.Contains(listRes.Content, "claude-only") || !strings.Contains(listRes.Content, "verdor-guide") {
		t.Fatalf("list skills did not honor passthrough suppression: %s", listRes.Content)
	}
	if listRes.NativeProjection.GetSkill().GetContentBytes() != uint64(len(listRes.Content)) || listRes.NativeProjection.GetSkill().GetContentBytes() == 0 {
		t.Fatalf("list skills ContentBytes mismatch: got %d want %d", listRes.NativeProjection.GetSkill().GetContentBytes(), len(listRes.Content))
	}

	readRes, err := prov.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     "sess_pt",
		ToolName:      ToolNameReadSkill,
		ArgumentsJSON: `{"name":"verdor-guide"}`,
	})
	if err != nil || readRes.IsError {
		t.Fatalf("read skill failed: res=%+v err=%v", readRes, err)
	}
	if readRes.NativeProjection.GetSkill().GetContentBytes() != uint64(len(readRes.Content)) || readRes.NativeProjection.GetSkill().GetContentBytes() < 512 {
		t.Fatalf("read skill ContentBytes mismatch: got %d want %d", readRes.NativeProjection.GetSkill().GetContentBytes(), len(readRes.Content))
	}
}
