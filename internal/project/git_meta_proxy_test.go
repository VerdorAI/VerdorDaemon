package project

import (
	"bytes"
	"context"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

func TestManager_SetNetworkProxyRoutesGitHubIconFetch(t *testing.T) {
	var pngBuf bytes.Buffer
	_ = png.Encode(&pngBuf, image.NewRGBA(image.Rect(0, 0, 8, 8)))
	pngData := pngBuf.Bytes()

	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngData)
	}))
	defer proxySrv.Close()

	u, _ := url.Parse(proxySrv.URL)
	port, _ := strconv.Atoi(u.Port())
	mgrProxy := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(port),
		},
	}, nil)
	defer func() { _ = mgrProxy.Close() }()

	pm, _ := newTestProjectManagerForGitMeta(t, WithGitHubIconBaseURL("http://github-icon.example.com"), WithNetworkProxy(mgrProxy))
	if pm.networkProxyTransport() == nil {
		t.Fatal("expected non-nil network proxy transport after WithNetworkProxy")
	}

	dataURL, ok := fetchAndCacheGitHubIconWithTransport(
		context.Background(),
		"http://github-icon.example.com",
		pm.repoIconCacheDir(),
		"repo_proxy_test",
		"verdorai",
		pm.networkProxyTransport(),
	)
	if !ok || dataURL == "" || proxyHits.Load() != 1 {
		t.Fatalf("expected proxied github icon fetch to succeed, ok=%v hits=%d", ok, proxyHits.Load())
	}

	pm.SetNetworkProxy(nil)
	if pm.networkProxyTransport() != nil {
		t.Fatal("expected nil transport after SetNetworkProxy(nil)")
	}
}
