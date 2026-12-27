package preview

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

func newLocalManualProxyManager(t *testing.T, proxySrv *httptest.Server) *netproxy.Manager {
	t.Helper()
	u, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("parse proxy port: %v", err)
	}
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(port),
		},
	}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func TestPreview_LocalLoopbackProxyAllowsPublicBlocksPrivateAndSplitHorizon(t *testing.T) {
	var proxyHits atomic.Int32
	pngBytes := encodeTestPNG(t, 400, 200)

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		switch r.URL.Path {
		case "/article":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<html><head><title>Proxied Public Article</title><meta property="og:image" content="http://public.example.com/banner.png"></head><body>ok</body></html>`))
		case "/banner.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer proxySrv.Close()

	mgr := newLocalManualProxyManager(t, proxySrv)
	res := &stubResolver{
		records: map[string][]netip.Addr{
			"public.example.com": {netip.MustParseAddr("93.184.216.34")},
			"split.example.com":  {netip.MustParseAddr("10.0.0.8")},
		},
	}

	web := NewWebPreviewService(withWebNetHooks(res, nil))
	svc := NewService(WithWebPreviewService(web))
	svc.SetNetworkProxy(mgr)

	// 1. 经 127.0.0.1 代理访问公网网页与图片：绝不误杀代理自身，网页与主图均正常返回。
	resp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "http://public.example.com/article",
	})
	if err != nil {
		t.Fatalf("PreviewLink failed: %v", err)
	}
	if !resp.GetOk() || resp.GetCard().GetTitle() != "Proxied Public Article" {
		t.Fatalf("expected proxied public preview ok, got %+v", resp)
	}
	if resp.GetCard().GetMediaDataUrl() == "" {
		t.Fatalf("expected proxied og:image to be fetched via local proxy")
	}
	hitsAfterPublic := proxyHits.Load()
	if hitsAfterPublic < 2 {
		t.Fatalf("expected html + image requests through local proxy, got %d hits", hitsAfterPublic)
	}

	// 2. 私网/元数据/本机保留域在发出前直接拦截，绝不触达代理。
	for _, blockedURL := range []string{
		"http://127.0.0.1:8080/secret",
		"http://169.254.169.254/latest/meta-data",
		"http://printer.local/status",
	} {
		badResp, badErr := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{Url: blockedURL})
		if badErr != nil || badResp.GetOk() {
			t.Fatalf("expected %q blocked, got resp=%+v err=%v", blockedURL, badResp, badErr)
		}
	}

	// 3. Split-Horizon 内网解析域名必须在连接代理前被拦截，且保留 preview.ErrBlockedIP 哨兵语义。
	splitResp, splitErr := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "http://split.example.com/internal",
	})
	if splitErr != nil || splitResp.GetOk() {
		t.Fatalf("expected split-horizon domain blocked, got resp=%+v err=%v", splitResp, splitErr)
	}
	if proxyHits.Load() != hitsAfterPublic {
		t.Fatalf("blocked/split-horizon requests must never reach proxy, hits=%d want=%d", proxyHits.Load(), hitsAfterPublic)
	}

	// 4. 直接验证底层 newSafeHTTPClient 对 Split-Horizon 保持 preview.ErrBlockedIP 哨兵兼容。
	safeCli := newSafeHTTPClient(safeClientConfig{
		timeout:      defaultWebTimeout,
		maxRedirects: maxWebRedirects,
		proxyMgr:     mgr,
		resolver:     res,
	})
	if _, err := safeCli.Get("http://split.example.com/internal"); !errors.Is(err, ErrBlockedIP) {
		t.Fatalf("expected errors.Is(err, preview.ErrBlockedIP) for split-horizon target, got %v", err)
	}
}

func TestPreview_IsBlockedIPStripsIPv6ZoneID(t *testing.T) {
	for _, raw := range []string{"fe80::1%en0", "64:ff9b::1%en0", "::1%lo0", "2001:db8::1%eth0"} {
		if !IsBlockedIP(netip.MustParseAddr(raw)) {
			t.Fatalf("expected preview.IsBlockedIP(%q) == true", raw)
		}
	}
}
