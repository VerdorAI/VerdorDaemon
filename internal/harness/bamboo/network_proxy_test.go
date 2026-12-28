package bamboo

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

type stubProxyTestComputerAuth struct {
	token string
	auth  contracts.MCPCallAuthContext
}

func (s stubProxyTestComputerAuth) AuthenticateContext(token string) (contracts.MCPCallAuthContext, bool) {
	if token == s.token {
		return s.auth, true
	}
	return contracts.MCPCallAuthContext{}, false
}

type stubProxyTestComputerRouter struct {
	hits *atomic.Int32
}

func (r stubProxyTestComputerRouter) ListTools(context.Context, string) ([]contracts.MCPToolDefinition, error) {
	return nil, nil
}

func (r stubProxyTestComputerRouter) CallTool(context.Context, contracts.MCPToolCallRequest) (contracts.MCPToolCallResult, error) {
	r.hits.Add(1)
	return contracts.MCPToolCallResult{Content: `{"ok":true}`}, nil
}

func TestBuildComputerTurnTools_ImmuneToProxyEnv(t *testing.T) {
	var proxyHits atomic.Int32
	evilProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyHits.Add(1)
		http.Error(w, "hijacked", http.StatusBadGateway)
	}))
	defer evilProxy.Close()

	var localHits atomic.Int32

	t.Setenv("HTTP_PROXY", evilProxy.URL)
	t.Setenv("http_proxy", evilProxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	authCtx := contracts.MCPCallAuthContext{
		SessionID: "sess-proxy-cu",
		Scope:     contracts.MCPTokenScopeComputerTurn,
		TurnID:    "turn-proxy-cu",
	}
	tools := buildComputerTurnTools(contracts.OpenSessionOptions{
		SessionID:         authCtx.SessionID,
		ComputerTools:     stubProxyTestComputerRouter{hits: &localHits},
		ComputerTokenAuth: stubProxyTestComputerAuth{token: "turn-tok", auth: authCtx},
	}, &contracts.ComputerTurnCredential{
		Token: "turn-tok",
	}, nil)
	if len(tools) == 0 {
		t.Fatal("expected computer turn tools")
	}
	bt, ok := tools[0].(*computerBridgeTool)
	if !ok {
		t.Fatalf("unexpected tool type %T", tools[0])
	}

	res, err := bt.Execute(context.Background(), nil)
	if err != nil || res.IsError {
		t.Fatalf("expected in-process computer tool call to succeed without proxy, res=%+v err=%v", res, err)
	}
	if localHits.Load() != 1 || proxyHits.Load() != 0 {
		t.Fatalf("expected 1 in-process hit and 0 proxy hits, got local=%d proxy=%d", localHits.Load(), proxyHits.Load())
	}
}

func TestDriver_SetNetworkProxyNilSafeAndPropagates(t *testing.T) {
	d := NewDriver(nil)
	if d.currentProxyClient() != nil {
		t.Fatal("expected nil proxy client by default")
	}

	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = mgr.Close() }()

	d.SetNetworkProxy(mgr)
	if d.currentProxyClient() == nil {
		t.Fatal("expected non-nil proxy client after SetNetworkProxy")
	}

	sess := newBambooSession(nil, nil, contracts.OpenSessionOptions{}, "p", "m", "medium", "ask")
	sess.proxyClientFn = d.currentProxyClient
	sess.proxyMgrFn = d.currentNetworkProxy
	if sess.proxyClientFn() == nil {
		t.Fatal("expected session proxyClientFn to resolve driver's proxy client")
	}

	d.SetNetworkProxy(nil)
	if d.currentProxyClient() != nil || sess.proxyClientFn() != nil {
		t.Fatal("expected proxy client cleared after SetNetworkProxy(nil)")
	}
}
