package mcpbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

func mcpBoolPtr(v bool) *bool { return &v }

func mcpEnvLookup(env []string, key string) (string, bool) {
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if ok && k == key {
			return v, true
		}
	}
	return "", false
}

func newMCPManualProxyMgr(t *testing.T, host string, port uint16) *netproxy.Manager {
	t.Helper()
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     host,
			Port:     port,
		},
		BypassPrivateRanges: mcpBoolPtr(false),
		ApplyToHarnesses:    mcpBoolPtr(false),
		ApplyToTerminal:     mcpBoolPtr(false), // ScopeApp/ProfileApp 独立于 harness/terminal 开关
	}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func mcpClearAmbientProxyEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"HTTP_PROXY", "http_proxy",
		"HTTPS_PROXY", "https_proxy",
		"ALL_PROXY", "all_proxy",
		"NO_PROXY", "no_proxy",
		"NODE_USE_ENV_PROXY",
	} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("unset %s: %v", key, err)
		}
	}
}

func TestStdioMCPClientEmptyCfgEnvStillReceivesScopeAppProxyAndLoopback(t *testing.T) {
	mcpClearAmbientProxyEnv(t)
	t.Setenv("HTTP_PROXY", "http://ambient-old:1111")

	proxyMgr := newMCPManualProxyMgr(t, "127.0.0.1", 7890)

	// 1. cfg.Env 为空时仍必须经 ApplyProcessEnv(ScopeApp) + FinalizeChildEnv 注入代理与回环 NO_PROXY。
	envEmpty := buildStdioMCPEnv(proxyMgr, nil)
	if got, _ := mcpEnvLookup(envEmpty, "HTTP_PROXY"); got != "http://127.0.0.1:7890" {
		t.Fatalf("empty cfg.Env HTTP_PROXY = %q, want http://127.0.0.1:7890", got)
	}
	if got, _ := mcpEnvLookup(envEmpty, "NODE_USE_ENV_PROXY"); got != "1" {
		t.Fatalf("empty cfg.Env NODE_USE_ENV_PROXY = %q, want 1", got)
	}
	noProxy, _ := mcpEnvLookup(envEmpty, "NO_PROXY")
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
		if !strings.Contains(noProxy, want) {
			t.Fatalf("empty cfg.Env NO_PROXY %q missing loopback %q", noProxy, want)
		}
	}

	// 2. cfg.Env 仅覆盖大写 HTTPS_PROXY 与自定义 NO_PROXY 时，消除大小写遮蔽且保留回环。
	envOverride := buildStdioMCPEnv(proxyMgr, map[string]string{
		"HTTPS_PROXY": "http://127.0.0.1:9555",
		"NO_PROXY":    "mcp.internal",
	})
	if got, _ := mcpEnvLookup(envOverride, "HTTPS_PROXY"); got != "http://127.0.0.1:9555" {
		t.Fatalf("override HTTPS_PROXY = %q, want http://127.0.0.1:9555", got)
	}
	if runtime.GOOS != "windows" {
		if got, _ := mcpEnvLookup(envOverride, "https_proxy"); got != "http://127.0.0.1:9555" {
			t.Fatalf("override https_proxy = %q, want http://127.0.0.1:9555", got)
		}
	}
	ovNoProxy, _ := mcpEnvLookup(envOverride, "NO_PROXY")
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]", "mcp.internal"} {
		if !strings.Contains(ovNoProxy, want) {
			t.Fatalf("override NO_PROXY %q missing %q", ovNoProxy, want)
		}
	}

	// 3. 真实 stdio 子进程（cfg.Env == nil）验证通过工具返回读取到的代理环境变量。
	if runtime.GOOS == "windows" {
		return
	}
	scriptPath := filepath.Join(t.TempDir(), "echo-mcp.sh")
	script := `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{}}}\n'
      ;;
    *'"method":"tools/call"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"HP=%s|NP=%s"}]}}\n' "$HTTP_PROXY" "$NO_PROXY"
      ;;
  esac
done
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock stdio mcp script: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := NewStdioMCPClientWithProxy(ctx, contracts.McpServerConfig{
		Name:      "envprobe",
		Transport: "stdio",
		Command:   scriptPath,
		Enabled:   true,
		Env:       nil, // 显式留空，验证已移除 len(cfg.Env)>0 跳过分支
	}, proxyMgr)
	if err != nil {
		t.Fatalf("NewStdioMCPClientWithProxy failed: %v", err)
	}
	defer func() { _ = client.Close(context.Background()) }()

	res, err := client.CallTool(ctx, "probe", "{}")
	if err != nil {
		t.Fatalf("CallTool failed: %v", err)
	}
	if !strings.Contains(res.Content, "HP=http://127.0.0.1:7890|") || !strings.Contains(res.Content, "127.0.0.1") || !strings.Contains(res.Content, "localhost") {
		t.Fatalf("stdio child with empty cfg.Env missing proxy env: %q", res.Content)
	}
}

func TestHTTPMCPClientUsesProfileAppProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2024-11-05","capabilities":{}}}`))
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":2,"result":{"tools":[{"name":"ping","description":"ok","inputSchema":{"type":"object"}}]}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer proxySrv.Close()

	u, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	portNum, _ := strconv.Atoi(u.Port())
	proxyMgr := newMCPManualProxyMgr(t, u.Hostname(), uint16(portNum))

	pool := NewExternalMCPPool(ExternalPoolOptions{
		Configs: []contracts.McpServerConfig{
			{
				Name:      "remote-http",
				Transport: "http",
				URL:       "http://mcp-upstream.example.test/mcp",
				Enabled:   true,
			},
		},
	})
	pool.SetNetworkProxy(proxyMgr)
	defer func() { _ = pool.Close(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	defs, err := pool.ListTools(ctx, "")
	if err != nil {
		t.Fatalf("ListTools via proxy failed: %v", err)
	}
	if len(defs) != 1 || defs[0].Name != "mcp__remote-http__ping" {
		t.Fatalf("unexpected tools via proxy: %+v", defs)
	}
	if proxyHits.Load() < 2 {
		t.Fatalf("expected HTTP MCP initialize + tools/list to route through ProfileApp proxy, hits=%d", proxyHits.Load())
	}
}

type fakeRefreshableMCPClient struct {
	id         int
	closed     atomic.Bool
	closeCount atomic.Int32
	blockCall  chan struct{}
	inCall     chan struct{}
}

func (f *fakeRefreshableMCPClient) ListTools(context.Context) ([]ExternalToolSchema, error) {
	return []ExternalToolSchema{{Name: "echo", Description: "echo", InputSchemaJSON: `{"type":"object"}`}}, nil
}

func (f *fakeRefreshableMCPClient) CallTool(_ context.Context, _ string, _ string) (contracts.MCPToolCallResult, error) {
	if f.inCall != nil {
		close(f.inCall)
	}
	if f.blockCall != nil {
		<-f.blockCall
	}
	return contracts.MCPToolCallResult{Content: strconv.Itoa(f.id)}, nil
}

func (f *fakeRefreshableMCPClient) Close(context.Context) error {
	f.closed.Store(true)
	f.closeCount.Add(1)
	return nil
}

func TestExternalMCPPool_OnNetworkProxyChangedEvictsIdleAndRetiresInFlight(t *testing.T) {
	var (
		mu      sync.Mutex
		seq     int
		created []*fakeRefreshableMCPClient
		block1  = make(chan struct{})
		inCall1 = make(chan struct{})
	)
	factory := func(_ context.Context, cfg contracts.McpServerConfig) (ExternalMCPClient, error) {
		mu.Lock()
		seq++
		id := seq
		c := &fakeRefreshableMCPClient{id: id}
		if cfg.Name == "busy-stdio" && id == 2 {
			c.blockCall = block1
			c.inCall = inCall1
		}
		created = append(created, c)
		mu.Unlock()
		return c, nil
	}

	pool := NewExternalMCPPool(ExternalPoolOptions{
		ClientFactory: factory,
		Configs: []contracts.McpServerConfig{
			{Name: "idle-stdio", Transport: "stdio", Command: "mock", Enabled: true},
			{Name: "busy-stdio", Transport: "stdio", Command: "mock", Enabled: true},
		},
	})
	defer func() { _ = pool.Close(context.Background()) }()

	ctx := context.Background()

	// 1. 预热 idle-stdio 使其处于空闲复用态。
	if _, err := pool.CallTool(ctx, contracts.MCPToolCallRequest{ToolName: "mcp__idle-stdio__echo"}); err != nil {
		t.Fatalf("idle-stdio first call failed: %v", err)
	}

	// 2. 在后台发起一个阻塞中的 busy-stdio 工具调用（inFlight == 1）。
	busyDone := make(chan contracts.MCPToolCallResult, 1)
	go func() {
		res, _ := pool.CallTool(ctx, contracts.MCPToolCallRequest{ToolName: "mcp__busy-stdio__echo"})
		busyDone <- res
	}()
	<-inCall1

	if got := pool.ActiveClientCount(); got != 2 {
		t.Fatalf("expected 2 active clients before proxy change, got %d", got)
	}

	// 3. 触发 OnNetworkProxyChanged：
	//    - idle-stdio 立即关闭淘汰；
	//    - busy-stdio 从池摘除但不断开在途调用，标记 retireOnIdle。
	if err := pool.OnNetworkProxyChanged(ctx); err != nil {
		t.Fatalf("OnNetworkProxyChanged failed: %v", err)
	}
	if got := pool.ActiveClientCount(); got != 0 {
		t.Fatalf("expected 0 active clients after proxy change, got %d", got)
	}

	mu.Lock()
	idleClient := created[0]
	busyClient := created[1]
	mu.Unlock()

	if !idleClient.closed.Load() {
		t.Fatalf("expected idle stdio client to be closed immediately on proxy change")
	}
	if busyClient.closed.Load() {
		t.Fatalf("in-flight stdio client must not be closed mid-call")
	}

	// 4. 代理变更后的新调用立即拉起新客户端实例（id == 3），不复用旧客户端。
	resAfter, err := pool.CallTool(ctx, contracts.MCPToolCallRequest{ToolName: "mcp__idle-stdio__echo"})
	if err != nil {
		t.Fatalf("idle-stdio post-change call failed: %v", err)
	}
	if resAfter.Content != "3" {
		t.Fatalf("expected fresh client id 3 after proxy change, got %q", resAfter.Content)
	}

	// 5. 放行在途调用，旧 busy-stdio 客户端必须在调用收尾时被自动关闭回收（零进程泄漏）。
	close(block1)
	busyRes := <-busyDone
	if busyRes.Content != "2" {
		t.Fatalf("expected in-flight call to complete on client 2, got %q", busyRes.Content)
	}
	if !busyClient.closed.Load() || busyClient.closeCount.Load() != 1 {
		t.Fatalf("expected retired in-flight client to close once on completion, closed=%v count=%d",
			busyClient.closed.Load(), busyClient.closeCount.Load())
	}
}
