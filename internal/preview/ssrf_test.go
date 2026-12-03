package preview

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
)

func TestValidatePreviewableWebURL(t *testing.T) {
	allowed := []string{
		"https://example.com",
		"https://example.com/docs/getting-started?q=1#top",
		"https://example.com:443/path",
		"http://example.com:80/path",
		"https://sub.domain.co.uk/article",
		"https://verdor.dev/",
	}
	for _, raw := range allowed {
		if !IsPreviewableWebURL(raw) {
			t.Errorf("expected allowed URL %q, got rejected", raw)
		}
	}

	blocked := []struct {
		name string
		url  string
	}{
		{"empty", ""},
		{"too_long", "https://example.com/" + strings.Repeat("a", MaxPreviewURLLength)},
		{"file_scheme", "file:///etc/passwd"},
		{"ftp_scheme", "ftp://example.com/file"},
		{"javascript_scheme", "javascript:alert(1)"},
		{"userinfo_user_pass", "http://user:pass@example.com/"},
		{"userinfo_user_only", "https://alice@example.com/"},
		{"userinfo_empty", "https://@example.com/"},
		{"non_default_http_port", "http://example.com:8080/"},
		{"non_default_https_port", "https://example.com:8443/"},
		{"swapped_http_443", "http://example.com:443/"},
		{"swapped_https_80", "https://example.com:80/"},
		{"loopback_ipv4", "http://127.0.0.1:8080/"},
		{"loopback_ipv4_default_port", "http://127.0.0.1/"},
		{"metadata_ipv4", "http://169.254.169.254/latest/meta-data"},
		{"private_ipv4", "http://10.0.0.1/admin"},
		{"ipv6_loopback", "http://[::1]/"},
		{"ipv4_mapped_ipv6", "http://[::ffff:127.0.0.1]/"},
		{"localhost", "http://localhost/"},
		{"sub_localhost", "http://api.localhost/"},
		{"mdns_local", "http://printer.local/"},
		{"internal_suffix", "https://service.internal/"},
		{"lan_suffix", "http://router.lan/"},
		{"bare_tld", "https://com/"},
		{"bare_icann_suffix", "https://co.uk/"},
		{"single_label", "http://intranet/"},
		{"crlf_injection", "https://example.com/\r\nX-Injected: 1"},
	}
	for _, tc := range blocked {
		if IsPreviewableWebURL(tc.url) {
			t.Errorf("case %s: expected URL %q to be rejected, but it passed", tc.name, tc.url)
		}
	}
}

func TestIsBlockedIP(t *testing.T) {
	blocked := []string{
		"127.0.0.1",
		"127.255.255.254",
		"10.0.0.1",
		"172.16.0.1",
		"192.168.1.10",
		"169.254.169.254",
		"0.0.0.0",
		"100.64.0.1",
		"100.127.255.254",
		"224.0.0.1",
		"240.0.0.1",
		"255.255.255.255",
		"::1",
		"::",
		"fe80::1",
		"fc00::1",
		"fd12:3456::1",
		"ff02::1",
		"::ffff:127.0.0.1",
		"::ffff:10.0.0.5",
		"::ffff:169.254.169.254",
		"::ffff:100.64.0.1",
	}
	for _, s := range blocked {
		addr := netip.MustParseAddr(s)
		if !IsBlockedIP(addr) {
			t.Errorf("expected IP %s to be blocked", s)
		}
	}
	if !IsBlockedIP(netip.Addr{}) {
		t.Error("expected invalid Addr to be blocked")
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"2606:2800:220:1:248:1893:25c8:1946",
	}
	for _, s := range allowed {
		addr := netip.MustParseAddr(s)
		if IsBlockedIP(addr) {
			t.Errorf("expected public IP %s to be allowed", s)
		}
	}
}

func TestSSRFZeroTCPDialAndRedirectBlocking(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redir-loopback":
			http.Redirect(w, r, "http://127.0.0.1/secret", http.StatusFound)
		case "/redir-local":
			http.Redirect(w, r, "http://printer.local/status", http.StatusFound)
		case "/redir-userinfo":
			http.Redirect(w, r, "http://user:pass@stub.example.com/ok", http.StatusFound)
		case "/hop1":
			http.Redirect(w, r, "/hop2", http.StatusFound)
		case "/hop2":
			http.Redirect(w, r, "/hop3", http.StatusFound)
		case "/hop3":
			http.Redirect(w, r, "/final", http.StatusFound)
		case "/hop0":
			http.Redirect(w, r, "/hop1", http.StatusFound)
		case "/final":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<html><head><title>Final Hop Page</title></head><body>ok</body></html>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	res, dial, dialCount := newTestPublicRouter(srv, "stub.example.com")
	web := NewWebPreviewService(withWebNetHooks(res, dial))

	// 1. 被前置拦截的 URL 必须产生零次 TCP 拨号。
	for _, bad := range []string{
		"http://127.0.0.1:8080",
		"http://user:pass@example.com",
		"http://169.254.169.254/latest/meta-data",
		"http://printer.local",
	} {
		resp := web.Preview(context.Background(), bad)
		if resp.GetOk() {
			t.Fatalf("expected %q to fail SSRF guard", bad)
		}
	}
	if dialCount.Load() != 0 {
		t.Fatalf("expected 0 dials for pre-blocked URLs, got %d", dialCount.Load())
	}

	// 2. 公网测试站重定向至 127.0.0.1 / printer.local / userinfo 必须被拦截。
	for _, path := range []string{"/redir-loopback", "/redir-local", "/redir-userinfo"} {
		resp := web.Preview(context.Background(), "http://stub.example.com"+path)
		if resp.GetOk() {
			t.Fatalf("expected redirect from %s to be blocked", path)
		}
	}

	// 3. 最多允许 3 跳重定向，第 4 跳起拒绝。
	okResp := web.Preview(context.Background(), "http://stub.example.com/hop1")
	if !okResp.GetOk() || okResp.GetCard().GetTitle() != "Final Hop Page" {
		t.Fatalf("expected 3-hop redirect to succeed, got %+v", okResp)
	}
	failResp := web.Preview(context.Background(), "http://stub.example.com/hop0")
	if failResp.GetOk() {
		t.Fatalf("expected 4-hop redirect to fail, got %+v", failResp)
	}
}

func TestSSRFDNSRebindingBlocked(t *testing.T) {
	var dialed atomic.Int32
	res := &stubResolver{
		records: map[string][]netip.Addr{
			"rebind-loopback.example.com": {netip.MustParseAddr("127.0.0.1")},
			"rebind-mixed.example.com":    {netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("169.254.169.254")},
			"rebind-v6map.example.com":    {netip.MustParseAddr("::ffff:10.0.0.1")},
		},
	}
	dial := func(_ context.Context, _, _ string) (net.Conn, error) {
		dialed.Add(1)
		return nil, errors.New("dial should never be invoked")
	}

	web := NewWebPreviewService(withWebNetHooks(res, dial))
	for _, host := range []string{"rebind-loopback.example.com", "rebind-mixed.example.com", "rebind-v6map.example.com"} {
		resp := web.Preview(context.Background(), "http://"+host+"/")
		if resp.GetOk() {
			t.Fatalf("expected DNS rebinding host %s to fail", host)
		}
	}
	if dialed.Load() != 0 {
		t.Fatalf("expected 0 raw dial calls on DNS rebinding, got %d", dialed.Load())
	}
}
