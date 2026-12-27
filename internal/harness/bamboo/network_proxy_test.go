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

func TestBuildComputerTurnTools_ImmuneToProxyEnv(t *testing.T) {
	var proxyHits atomic.Int32
	evilProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyHits.Add(1)
		http.Error(w, "hijacked", http.StatusBadGateway)
	}))
	defer evilProxy.Close()

	var localHits atomic.Int32
	computerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"ok\":true}"}]}}`))
	}))
	defer computerSrv.Close()

	t.Setenv("HTTP_PROXY", evilProxy.URL)
	t.Setenv("http_proxy", evilProxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	tools := buildComputerTurnTools(&contracts.ComputerTurnCredential{
		EndpointURL: computerSrv.URL,
		Token:       "turn-tok",
	})
	if len(tools) == 0 {
		t.Fatal("expected computer turn tools")
	}
	bt, ok := tools[0].(*computerBridgeTool)
	if !ok {
		t.Fatalf("unexpected tool type %T", tools[0])
	}
	tr, ok := bt.httpClient.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil {
		t.Fatalf("expected computer turn tool Transport.Proxy == nil, got %T", bt.httpClient.Transport)
	}

	res, err := bt.Execute(context.Background(), nil)
	if err != nil || res.IsError {
		t.Fatalf("expected loopback computer tool call to succeed without proxy, res=%+v err=%v", res, err)
	}
	if localHits.Load() != 1 || proxyHits.Load() != 0 {
		t.Fatalf("expected 1 local hit and 0 proxy hits, got local=%d proxy=%d", localHits.Load(), proxyHits.Load())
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
