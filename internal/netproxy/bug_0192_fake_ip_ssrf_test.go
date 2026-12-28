package netproxy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestSSRFProtectedRoundTripper_ProxiedAllowsFakeIPBlocksRealPrivate(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("via-proxy:" + r.URL.Host))
	}))
	defer proxySrv.Close()

	pURL, _ := url.Parse(proxySrv.URL)
	pPort, _ := strconv.Atoi(pURL.Port())

	mgr := NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(pPort),
		},
	}, nil)
	defer func() { _ = mgr.Close() }()

	rt := NewSSRFProtectedRoundTripper(mgr, ProfileApp, SSRFTransportOptions{
		Timeout: 3 * time.Second,
		Resolver: staticResolver{
			"api.github.com":       []netip.Addr{netip.MustParseAddr("198.18.0.123")},
			"dualstack.github.com": []netip.Addr{netip.MustParseAddr("198.18.0.123"), netip.MustParseAddr("fc00::123")},
			"singbox.github.com":   []netip.Addr{netip.MustParseAddr("198.18.0.124"), netip.MustParseAddr("fdfe:dcba:9876::42")},
			"ula.example.com":      []netip.Addr{netip.MustParseAddr("fd12:3456:789a::1")},
			"mixed.github.com":     []netip.Addr{netip.MustParseAddr("198.18.0.123"), netip.MustParseAddr("10.0.0.8")},
			"v4mapped.example.com": []netip.Addr{netip.MustParseAddr("::ffff:10.0.0.8")},
			"meta.example.com":     []netip.Addr{netip.MustParseAddr("169.254.169.254")},
		},
	})
	client := &http.Client{Transport: rt}

	// 1. 代理路径下本地 DNS 返回 198.18.0.123（Clash/Mihomo/Surge TUN Fake-IP）必须放行至上游代理。
	resp, err := client.Get("http://api.github.com/repos/VerdorAI/VerdorDaemon/pulls")
	if err != nil {
		t.Fatalf("expected Fake-IP public domain via proxy to succeed, got err=%v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if proxyHits.Load() != 1 || string(body) != "via-proxy:api.github.com" {
		t.Fatalf("unexpected proxied Fake-IP response: hits=%d body=%q", proxyHits.Load(), string(body))
	}

	// 1b. 代理路径下开启 IPv6 Fake-IP（Clash fc00::/18 与 Sing-box fdfe:dcba:9876::/64）也必须放行，真实 ULA 仍阻断。
	for _, targetURL := range []string{"http://dualstack.github.com/ok", "http://singbox.github.com/ok"} {
		r, gErr := client.Get(targetURL)
		if gErr != nil {
			t.Fatalf("expected dual-stack Fake-IPv6 %s via proxy to succeed, got %v", targetURL, gErr)
		}
		_ = r.Body.Close()
	}
	if _, err := client.Get("http://ula.example.com/private"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected real ULA IPv6 to stay blocked, got %v", err)
	}
	if _, err := client.Get("http://v4mapped.example.com/private"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected IPv4-mapped private IP to stay blocked, got %v", err)
	}

	// 2. Fake-IP 与真实私网地址混排时必须阻断。
	if _, err := client.Get("http://mixed.github.com/internal"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected ErrSSRFBlockedIP for mixed Fake-IP + private IP, got %v", err)
	}

	// 3. 云元数据地址必须继续阻断。
	if _, err := client.Get("http://meta.example.com/latest/meta-data/"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected ErrSSRFBlockedIP for link-local metadata IP, got %v", err)
	}

	// 4. 直接传 Fake-IP 字面量 URL 仍须被 URL 校验拦截。
	if _, err := client.Get("http://198.18.0.123/test"); !errors.Is(err, ErrSSRFIPLiteralNotAllowed) {
		t.Fatalf("expected ErrSSRFIPLiteralNotAllowed for raw Fake-IP literal URL, got %v", err)
	}
}

func TestSSRFProtectedRoundTripper_DirectTUNAllowsPureFakeIPBlocksMixedAndLiteral(t *testing.T) {
	// 模拟无系统代理、纯 TUN + Fake-IP 环境：DialRaw 将拨向 Fake-IP 198.18.0.123 的连接路由至测试桩。
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("via-tun-fake-ip"))
	}))
	defer targetSrv.Close()

	var dialedAddr atomic.Value
	rt := NewSSRFProtectedRoundTripper(nil, ProfileApp, SSRFTransportOptions{
		Timeout: 3 * time.Second,
		Resolver: staticResolver{
			"api.github.com":    []netip.Addr{netip.MustParseAddr("198.18.0.123")},
			"mixed.example.com": []netip.Addr{netip.MustParseAddr("198.18.0.123"), netip.MustParseAddr("93.184.216.34")},
			"evil.example.cn":   []netip.Addr{netip.MustParseAddr("127.0.0.1")},
		},
		DialRaw: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialedAddr.Store(addr)
			var d net.Dialer
			return d.DialContext(ctx, network, targetSrv.Listener.Addr().String())
		},
	})
	client := &http.Client{Transport: rt}

	// 1. 合法公网域名全部解析为 198.18.0.123 时允许通过 TUN 拨号。
	resp, err := client.Get("http://api.github.com/zen")
	if err != nil {
		t.Fatalf("expected pure TUN Fake-IP direct dial to succeed, got err=%v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "via-tun-fake-ip" || dialedAddr.Load() != "198.18.0.123:80" {
		t.Fatalf("unexpected direct TUN response: body=%q dialed=%v", string(body), dialedAddr.Load())
	}

	// 2. 混合公网 + Fake-IP 的异常 DNS 结果必须拒绝。
	if _, err := client.Get("http://mixed.example.com/test"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected ErrSSRFBlockedIP for mixed Fake-IP + public IP, got %v", err)
	}

	// 3. 回环地址仍严格拦截。
	if _, err := client.Get("http://evil.example.cn/admin"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected ErrSSRFBlockedIP for loopback target, got %v", err)
	}

	// 4. 校验辅助函数原语义：IsFakeIP 精准命中 198.18.0.0/15，IsBlockedIP 保持原有封禁契约。
	fakeAddr := netip.MustParseAddr("198.18.0.123")
	if !IsFakeIP(fakeAddr) || !IsBlockedIP(fakeAddr) {
		t.Fatalf("expected 198.18.0.123 to match both IsFakeIP and IsBlockedIP")
	}
	if !IsFakeIP(netip.MustParseAddr("::ffff:198.18.0.123")) {
		t.Fatalf("expected IPv4-mapped Fake-IP to match IsFakeIP")
	}
	if IsFakeIP(netip.MustParseAddr("10.0.0.1")) || IsFakeIP(netip.MustParseAddr("8.8.8.8")) {
		t.Fatalf("unexpected IsFakeIP match on non-198.18/15 address")
	}
}

func TestSSRFProtectedRoundTripper_DirectTUNDualStackLocalInterfaceAndURLErrorSanitize(t *testing.T) {
	origListLocal := listLocalInterfaceAddrs
	listLocalInterfaceAddrs = func() []netip.Addr {
		return []netip.Addr{
			netip.MustParseAddr("198.18.0.1"),
			netip.MustParseAddr("198.18.0.99"),
		}
	}
	t.Cleanup(func() { listLocalInterfaceAddrs = origListLocal })

	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("dual-stack-ok"))
	}))
	defer targetSrv.Close()

	rt := NewSSRFProtectedRoundTripper(nil, ProfileApp, SSRFTransportOptions{
		Timeout: 3 * time.Second,
		Resolver: staticResolver{
			"dual.example.com":        []netip.Addr{netip.MustParseAddr("198.18.0.123"), netip.MustParseAddr("2606:4700::1111")},
			"utun-gw.example.com":     []netip.Addr{netip.MustParseAddr("198.18.0.1")},
			"utun-local.example.com":  []netip.Addr{netip.MustParseAddr("198.18.0.99")},
			"samefamily.example.com":  []netip.Addr{netip.MustParseAddr("fc00::123"), netip.MustParseAddr("2606:4700::1111")},
		},
		DialRaw: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, targetSrv.Listener.Addr().String())
		},
	})
	client := &http.Client{Transport: rt}

	// 1. 跨协议族（IPv4 Fake-IP + IPv6 真实公网 AAAA）必须放行，不误杀双栈公网站点。
	resp, err := client.Get("http://dual.example.com/ok")
	if err != nil {
		t.Fatalf("expected dual-stack v4-fake + v6-public to succeed, got %v", err)
	}
	_ = resp.Body.Close()

	// 2. 宿主机 utun 网关 198.18.0.1 与任意本机绑定网卡 IP（198.18.0.99）必须阻断，防止打穿 0.0.0.0 服务。
	if _, err := client.Get("http://utun-gw.example.com/clash-api"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected 198.18.0.1 reserved gateway to be blocked, got %v", err)
	}
	if _, err := client.Get("http://utun-local.example.com/local-svc"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected host interface IP 198.18.0.99 to be blocked, got %v", err)
	}

	// 3. 同一 IPv6 协议族内混杂 Fake-IPv6 与公网 IPv6 必须阻断。
	if _, err := client.Get("http://samefamily.example.com/mixed"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected mixed same-family v6 fake + public to be blocked, got %v", err)
	}

	// 4. SanitizeURLError 必须剥离任意未登记键名 Query（如 code、X-Amz-Signature）与 Userinfo。
	uErr := &url.Error{
		Op:  "Get",
		URL: "https://user:pass@api.github.com/callback?code=oauth_code_999&X-Amz-Signature=sig_abc#frag",
		Err: ErrSSRFBlockedIP,
	}
	sanitized := SanitizeURLError(uErr)
	if sanitized == "" ||
		containsAny(sanitized, "oauth_code_999", "sig_abc", "user:pass", "#frag") ||
		!containsAll(sanitized, "https://api.github.com/callback", ErrSSRFBlockedIP.Error()) {
		t.Fatalf("unexpected SanitizeURLError output: %q", sanitized)
	}
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if len(sub) > 0 && indexString(s, sub) >= 0 {
			return true
		}
	}
	return false
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if indexString(s, sub) < 0 {
			return false
		}
	}
	return true
}

func indexString(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
