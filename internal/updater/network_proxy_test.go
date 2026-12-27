package updater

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

func TestUpdater_NetworkProxyOptionAndDefaultSetter(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"app":"daemon","channel":"stable","has_update":false,"latest_version":"1.0.0"}`))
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

	// 验证 DownloadHTTPClient 经本地 127.0.0.1 代理实际转发外部请求。
	if cli := DownloadHTTPClient(nil); cli != nil {
		t.Fatal("expected nil DownloadHTTPClient for nil manager")
	}
	dlCli := DownloadHTTPClient(mgr)
	if dlCli == nil || dlCli.Transport == nil {
		t.Fatal("expected non-nil DownloadHTTPClient for manager")
	}
	proxyResp, err := dlCli.Get("http://cdn.verdor.example.com/probe")
	if err != nil {
		t.Fatalf("DownloadHTTPClient request via proxy failed: %v", err)
	}
	_ = proxyResp.Body.Close()
	if proxyHits.Load() != 1 {
		t.Fatalf("expected 1 proxied hit via DownloadHTTPClient, got %d", proxyHits.Load())
	}

	// 验证 CheckUpdate 使用 Options.WithNetworkProxy 能正常工作（loopback 自动绕过直连）。
	opts := Options{
		BaseURL:        proxySrv.URL,
		CurrentVersion: "1.0.0",
	}.WithNetworkProxy(mgr)
	resp, err := CheckUpdate(context.Background(), opts)
	if err != nil || resp.LatestVersion != "1.0.0" {
		t.Fatalf("CheckUpdate with NetworkProxy failed: resp=%+v err=%v", resp, err)
	}
	if proxyHits.Load() != 2 {
		t.Fatalf("expected 2 total hits, got %d", proxyHits.Load())
	}

	// 验证 SetNetworkProxy 默认注入与 nil 清理。
	SetNetworkProxy(mgr)
	t.Cleanup(func() { SetNetworkProxy(nil) })
	if tr := cachedUpdaterCheckTransport(currentDefaultUpdaterProxy()); tr == nil {
		t.Fatal("expected cached updater check transport after SetNetworkProxy")
	}
	SetNetworkProxy(nil)
	if tr := cachedUpdaterCheckTransport(currentDefaultUpdaterProxy()); tr != nil {
		t.Fatal("expected nil updater check transport after SetNetworkProxy(nil)")
	}
}
