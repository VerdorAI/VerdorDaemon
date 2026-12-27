package modelcatalog

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

func TestCatalog_SetNetworkProxyRoutesRefresh(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"openai":{"models":{"gpt-test":{"id":"gpt-test","name":"GPT Test","limit":{"context":128000,"output":4096}}}}}`))
	}))
	defer proxySrv.Close()

	u, _ := url.Parse(proxySrv.URL)
	port, _ := strconv.Atoi(u.Port())
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(port),
		},
	}, nil)
	defer func() { _ = mgr.Close() }()

	cat := New(Options{
		EndpointURL:      "http://models.example.com/api.json",
		DisableAutoFetch: true,
	})
	defer cat.Close()
	cat.SetNetworkProxy(mgr)

	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("Catalog.Refresh via proxy failed: %v", err)
	}
	if proxyHits.Load() != 1 {
		t.Fatalf("expected 1 proxy hit, got %d", proxyHits.Load())
	}
	m, ok := cat.Lookup("openai", "gpt-test")
	if !ok || m.Model.ContextWindow != 128000 {
		t.Fatalf("expected catalog entry from proxied refresh, ok=%v match=%+v", ok, m)
	}

	// nil 重置安全不 panic。
	cat.SetNetworkProxy(nil)
}
