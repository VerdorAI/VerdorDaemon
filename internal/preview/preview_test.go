package preview

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

type stubResolver struct {
	mu      sync.Mutex
	records map[string][]netip.Addr
}

func (r *stubResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ips, ok := r.records[strings.ToLower(host)]; ok {
		return append([]netip.Addr(nil), ips...), nil
	}
	return nil, fmt.Errorf("no dns record for %s", host)
}

// newTestPublicRouter builds DNS + dial hooks that keep ALL production SSRF URL/IP/redirect checks active
// while routing validated public stub domains (resolved to 93.184.216.34) to a local httptest.Server.
func newTestPublicRouter(srv *httptest.Server, publicHosts ...string) (*stubResolver, dialFunc, *atomic.Int32) {
	records := make(map[string][]netip.Addr, len(publicHosts))
	pubIP := netip.MustParseAddr("93.184.216.34")
	for _, h := range publicHosts {
		records[strings.ToLower(h)] = []netip.Addr{pubIP}
	}
	res := &stubResolver{records: records}
	targetAddr := srv.Listener.Addr().String()
	var dialCount atomic.Int32
	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		dialCount.Add(1)
		var d net.Dialer
		return d.DialContext(ctx, network, targetAddr)
	}
	return res, dial, &dialCount
}

func encodeTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 0x3b, G: 0x82, B: 0xf6, A: 0xff})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return buf.Bytes()
}

func encodeTestJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 0x10, G: 0xb9, B: 0x81, A: 0xff})
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 85}); err != nil {
		t.Fatalf("jpeg.Encode: %v", err)
	}
	return buf.Bytes()
}

func buildWebPVP8(w, h uint16) []byte {
	buf := make([]byte, 30)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8 ")
	binary.LittleEndian.PutUint32(buf[16:20], 10)
	buf[23], buf[24], buf[25] = 0x9d, 0x01, 0x2a
	binary.LittleEndian.PutUint16(buf[26:28], w&0x3fff)
	binary.LittleEndian.PutUint16(buf[28:30], h&0x3fff)
	return buf
}

func buildWebPVP8L(w, h uint32) []byte {
	buf := make([]byte, 25)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8L")
	binary.LittleEndian.PutUint32(buf[16:20], 5)
	buf[20] = 0x2f
	packed := ((w - 1) & 0x3fff) | (((h - 1) & 0x3fff) << 14)
	binary.LittleEndian.PutUint32(buf[21:25], packed)
	return buf
}

func buildWebPVP8X(w, h uint32) []byte {
	buf := make([]byte, 30)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8X")
	binary.LittleEndian.PutUint32(buf[16:20], 10)
	wMinus1 := w - 1
	hMinus1 := h - 1
	buf[24] = byte(wMinus1)
	buf[25] = byte(wMinus1 >> 8)
	buf[26] = byte(wMinus1 >> 16)
	buf[27] = byte(hMinus1)
	buf[28] = byte(hMinus1 >> 8)
	buf[29] = byte(hMinus1 >> 16)
	return buf
}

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

	// 1. Blocked URLs must perform zero TCP dials.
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

	// 2. Public stub redirecting to 127.0.0.1 / printer.local / userinfo must be rejected.
	for _, path := range []string{"/redir-loopback", "/redir-local", "/redir-userinfo"} {
		resp := web.Preview(context.Background(), "http://stub.example.com"+path)
		if resp.GetOk() {
			t.Fatalf("expected redirect from %s to be blocked", path)
		}
	}

	// 3. 3 redirects succeed, 4 redirects fail.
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

func TestCardImageProxyFormatsSecurityAndCache(t *testing.T) {
	pngBytes := encodeTestPNG(t, 640, 360)
	jpgBytes := encodeTestJPEG(t, 200, 150)
	webpVP8 := buildWebPVP8(400, 300)
	webpVP8L := buildWebPVP8L(320, 240)
	webpVP8X := buildWebPVP8X(512, 256)
	webpTooWide := buildWebPVP8X(5000, 100)
	oversizePNG := append(append([]byte(nil), pngBytes...), make([]byte, maxImageBytes+10)...)

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/ok.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		case "/ok.jpg":
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(jpgBytes)
		case "/vp8.webp":
			w.Header().Set("Content-Type", "image/webp")
			_, _ = w.Write(webpVP8)
		case "/vp8l.webp":
			w.Header().Set("Content-Type", "image/webp")
			_, _ = w.Write(webpVP8L)
		case "/vp8x.webp":
			w.Header().Set("Content-Type", "image/webp")
			_, _ = w.Write(webpVP8X)
		case "/fake-svg.png":
			// Malicious SVG masquerading as PNG via both filename and Content-Type.
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write([]byte(`<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`))
		case "/gif.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write([]byte("GIF89a\x01\x00\x01\x00\x00\x00\x00;"))
		case "/too-large.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(oversizePNG)
		case "/too-wide.webp":
			w.Header().Set("Content-Type", "image/webp")
			_, _ = w.Write(webpTooWide)
		case "/r1":
			http.Redirect(w, r, "/r2", http.StatusFound)
		case "/r2":
			http.Redirect(w, r, "/ok.png", http.StatusFound)
		case "/r0":
			http.Redirect(w, r, "/r1", http.StatusFound)
		case "/r-internal":
			http.Redirect(w, r, "http://127.0.0.1/ok.png", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	res, dial, _ := newTestPublicRouter(srv, "img.example.com")
	proxy := NewCardImageProxy(withImageNetHooks(res, dial), withImageClock(clock))

	// Valid PNG, JPEG, and WebP variants.
	tests := []struct {
		path   string
		prefix string
		w, h   uint32
	}{
		{"/ok.png", "data:image/png;base64,", 640, 360},
		{"/ok.jpg", "data:image/jpeg;base64,", 200, 150},
		{"/vp8.webp", "data:image/webp;base64,", 400, 300},
		{"/vp8l.webp", "data:image/webp;base64,", 320, 240},
		{"/vp8x.webp", "data:image/webp;base64,", 512, 256},
	}
	for _, tc := range tests {
		img, err := proxy.Fetch(context.Background(), "http://img.example.com"+tc.path)
		if err != nil {
			t.Fatalf("Fetch(%s): unexpected err: %v", tc.path, err)
		}
		if !strings.HasPrefix(img.DataURL, tc.prefix) {
			t.Errorf("Fetch(%s): unexpected data URL prefix: %q", tc.path, img.DataURL[:min(len(img.DataURL), 32)])
		}
		if img.Width != tc.w || img.Height != tc.h {
			t.Errorf("Fetch(%s): expected %dx%d, got %dx%d", tc.path, tc.w, tc.h, img.Width, img.Height)
		}
	}

	// Cache hit on /ok.png (15m TTL).
	before := hits.Load()
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/ok.png"); err != nil {
		t.Fatalf("cached Fetch: %v", err)
	}
	if hits.Load() != before {
		t.Fatalf("expected cache hit without HTTP call, hits before=%d after=%d", before, hits.Load())
	}
	mu.Lock()
	now = now.Add(16 * time.Minute)
	mu.Unlock()
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/ok.png"); err != nil {
		t.Fatalf("post-expiry Fetch: %v", err)
	}
	if hits.Load() != before+1 {
		t.Fatalf("expected HTTP refetch after 15m TTL expiry")
	}

	// Rejected payloads: spoofed SVG, GIF, >512 KiB, >4096px.
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/fake-svg.png"); !errors.Is(err, ErrUnsupportedImageType) {
		t.Fatalf("expected ErrUnsupportedImageType for spoofed SVG, got %v", err)
	}
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/gif.png"); !errors.Is(err, ErrUnsupportedImageType) {
		t.Fatalf("expected ErrUnsupportedImageType for GIF, got %v", err)
	}
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/too-large.png"); !errors.Is(err, ErrImageTooLarge) {
		t.Fatalf("expected ErrImageTooLarge for >512KiB payload, got %v", err)
	}
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/too-wide.webp"); !errors.Is(err, ErrInvalidImageBounds) {
		t.Fatalf("expected ErrInvalidImageBounds for >4096px image, got %v", err)
	}

	// Redirect limit (2 allowed, 3 rejected, internal redirect rejected).
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/r1"); err != nil {
		t.Fatalf("expected 2-hop image redirect to succeed, got %v", err)
	}
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/r0"); err == nil {
		t.Fatal("expected 3-hop image redirect to be rejected")
	}
	if _, err := proxy.Fetch(context.Background(), "http://img.example.com/r-internal"); err == nil {
		t.Fatal("expected internal image redirect to be rejected")
	}
}

func TestWebPreviewServiceTemplatesCompressionJunkAndCaching(t *testing.T) {
	wideBanner := encodeTestPNG(t, 640, 360)  // >= 320 and aspect 1.78 >= 1.45 -> MEDIA_BANNER
	squareThumb := encodeTestPNG(t, 200, 200) // < 320 / aspect 1.0 -> MEDIA_ROW
	iconPNG := encodeTestPNG(t, 32, 32)

	var pageHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/banner":
			pageHits.Add(1)
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Content-Encoding", "gzip")
			gz := gzip.NewWriter(w)
			_, _ = gz.Write([]byte(`<!doctype html><html><head>
				<meta property="og:title" content="Verdor Banner Article">
				<meta property="og:description" content="A concise summary for banner preview.">
				<meta property="og:site_name" content="Verdor Blog">
				<meta property="og:image" content="/assets/banner.png">
				<link rel="icon" type="image/png" href="/assets/icon.png">
			</head><body><meta property="og:title" content="Ignored Body Title"></body></html>`))
			_ = gz.Close()

		case "/row":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Content-Encoding", "deflate")
			zw := zlib.NewWriter(w)
			_, _ = zw.Write([]byte(`<html><head>
				<title>Compact Row Item</title>
				<meta name="description" content="Small thumbnail item.">
				<meta name="twitter:image" content="/assets/square.png">
			</head><body>ok</body></html>`))
			_ = zw.Close()

		case "/raw-deflate":
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Content-Encoding", "deflate")
			fw, _ := flate.NewWriter(w, flate.DefaultCompression)
			_, _ = fw.Write([]byte(`<html><head><title>Raw Deflate Page</title></head><body></body></html>`))
			_ = fw.Close()

		case "/degrade-svg":
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte(`<html><head>
				<meta property="og:title" content="Graceful Text Fallback">
				<meta property="og:description" content="Image is SVG and must be stripped safely.">
				<meta property="og:image" content="/assets/evil.svg">
			</head><body></body></html>`))

		case "/junk":
			pageHits.Add(1)
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte(`<html><head><title>Just a moment...</title></head><body>Checking...</body></html>`))

		case "/assets/banner.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(wideBanner)
		case "/assets/square.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(squareThumb)
		case "/assets/icon.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(iconPNG)
		case "/assets/evil.svg":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write([]byte(`<svg><script>alert(1)</script></svg>`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	res, dial, _ := newTestPublicRouter(srv, "blog.example.com")
	web := NewWebPreviewService(withWebNetHooks(res, dial), withWebClock(clock))

	// 1. Gzip + wide image -> MEDIA_BANNER + icon.
	bannerResp := web.Preview(context.Background(), "http://blog.example.com/banner#section-1")
	if !bannerResp.GetOk() || bannerResp.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_WEB_OG {
		t.Fatalf("expected banner preview ok, got %+v", bannerResp)
	}
	card := bannerResp.GetCard()
	if card.GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER {
		t.Fatalf("expected MEDIA_BANNER, got %v", card.GetTemplate())
	}
	if card.GetTitle() != "Verdor Banner Article" || card.GetLabel() != "Verdor Blog" {
		t.Fatalf("unexpected metadata: %+v", card)
	}
	if !strings.HasPrefix(card.GetMediaDataUrl(), "data:image/png;base64,") || card.GetMediaWidth() != 640 || card.GetMediaHeight() != 360 {
		t.Fatalf("unexpected banner media: w=%d h=%d", card.GetMediaWidth(), card.GetMediaHeight())
	}
	if !strings.HasPrefix(card.GetFooterIconDataUrl(), "data:image/png;base64,") {
		t.Fatalf("expected proxied favicon data URL")
	}

	// Fragment deduplication & 30m cache hit.
	hitsAfterFirst := pageHits.Load()
	cachedResp := web.Preview(context.Background(), "http://blog.example.com/banner#section-2")
	if !cachedResp.GetOk() || pageHits.Load() != hitsAfterFirst {
		t.Fatalf("expected fragment-normalized cache hit; hits=%d", pageHits.Load())
	}

	// 2. Deflate + square image -> MEDIA_ROW.
	rowResp := web.Preview(context.Background(), "http://blog.example.com/row")
	if !rowResp.GetOk() || rowResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW {
		t.Fatalf("expected MEDIA_ROW, got %+v", rowResp)
	}

	// 3. Raw deflate fallback.
	rawDeflateResp := web.Preview(context.Background(), "http://blog.example.com/raw-deflate")
	if !rawDeflateResp.GetOk() || rawDeflateResp.GetCard().GetTitle() != "Raw Deflate Page" {
		t.Fatalf("expected raw deflate page ok, got %+v", rawDeflateResp)
	}

	// 4. SVG image safely stripped -> SUMMARY fallback.
	degradeResp := web.Preview(context.Background(), "http://blog.example.com/degrade-svg")
	if !degradeResp.GetOk() {
		t.Fatalf("expected graceful fallback ok, got %+v", degradeResp)
	}
	if degradeResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY || degradeResp.GetCard().GetMediaDataUrl() != "" {
		t.Fatalf("expected stripped image and SUMMARY template, got %+v", degradeResp.GetCard())
	}

	// 5. Junk anti-bot page -> ok=false + 5m negative cache.
	junkHitsBefore := pageHits.Load()
	junkResp := web.Preview(context.Background(), "http://blog.example.com/junk")
	if junkResp.GetOk() {
		t.Fatalf("expected junk page to fail, got %+v", junkResp)
	}
	if pageHits.Load() != junkHitsBefore+1 {
		t.Fatalf("expected 1 upstream hit for junk page")
	}
	// Cached failure within 5m.
	junkResp2 := web.Preview(context.Background(), "http://blog.example.com/junk")
	if junkResp2.GetOk() || pageHits.Load() != junkHitsBefore+1 {
		t.Fatalf("expected negative cache hit within 5m")
	}
	mu.Lock()
	now = now.Add(6 * time.Minute)
	mu.Unlock()
	_ = web.Preview(context.Background(), "http://blog.example.com/junk")
	if pageHits.Load() != junkHitsBefore+2 {
		t.Fatalf("expected negative cache expiry after 6m")
	}
}

func TestWebPreviewConcurrencyLimit(t *testing.T) {
	var (
		active    atomic.Int32
		maxActive atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(40 * time.Millisecond)
		active.Add(-1)
		w.Header().Set("Content-Type", "text/html")
		_, _ = fmt.Fprintf(w, "<html><head><title>Page %s</title></head></html>", r.URL.Path)
	}))
	defer srv.Close()

	res, dial, _ := newTestPublicRouter(srv, "conc.example.com")
	web := NewWebPreviewService(withWebNetHooks(res, dial))

	const total = 10
	var wg sync.WaitGroup
	wg.Add(total)
	for i := 0; i < total; i++ {
		i := i
		go func() {
			defer wg.Done()
			resp := web.Preview(context.Background(), fmt.Sprintf("http://conc.example.com/p/%d", i))
			if !resp.GetOk() {
				t.Errorf("request %d failed: %s", i, resp.GetFailureReason())
			}
		}()
	}
	wg.Wait()

	if maxActive.Load() > defaultMaxConcurrency {
		t.Fatalf("concurrency limit exceeded: maxActive=%d > %d", maxActive.Load(), defaultMaxConcurrency)
	}
}

func TestBuiltinProviderAndPluginHook(t *testing.T) {
	// 1. Offline built-in GitHub PR/Issue and internal verdor:// & zephyr:// references.
	svc := NewService(WithBuiltinWebEnrichment(false))

	prResp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://github.com/verdor-dev/verdor/pull/142",
	})
	if err != nil || !prResp.GetOk() || prResp.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN {
		t.Fatalf("unexpected GitHub PR resp: %+v err=%v", prResp, err)
	}
	if prResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE ||
		prResp.GetCard().GetLabel() != "verdor-dev/verdor" ||
		prResp.GetCard().GetEnd() != "#142" ||
		len(prResp.GetCard().GetBadges()) == 0 ||
		prResp.GetCard().GetBadges()[0].GetText() != "Pull Request" {
		t.Fatalf("unexpected GitHub PR card: %+v", prResp.GetCard())
	}

	issueResp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://github.com/verdor-dev/verdor/issues/77",
	})
	if err != nil || !issueResp.GetOk() || issueResp.GetCard().GetBadges()[0].GetText() != "Issue" {
		t.Fatalf("unexpected GitHub Issue resp: %+v err=%v", issueResp, err)
	}

	for _, raw := range []string{
		"verdor://session/sess-0123456789abcdef",
		"verdor://artifact/art-99",
		"zephyr://session/s-1",
		"zephyr://artifact/a-2",
	} {
		r, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{Url: raw})
		if err != nil || !r.GetOk() || r.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN {
			t.Fatalf("expected internal ref %q ok, got %+v err=%v", raw, r, err)
		}
	}

	// 2. GitHub PR enrichment via stubbed WebPreviewService.
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte(`<html><head>
			<meta property="og:title" content="Add hover card preview service · Pull Request #142 · verdor-dev/verdor">
			<meta property="og:description" content="Implements SSRF-guarded link previews.">
		</head></html>`))
	}))
	defer ghSrv.Close()
	ghRes, ghDial, _ := newTestPublicRouter(ghSrv, "github.com")
	enrichedSvc := NewService(WithWebPreviewService(NewWebPreviewService(withWebNetHooks(ghRes, ghDial))))
	enrichedPR, err := enrichedSvc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "http://github.com/verdor-dev/verdor/pull/142",
	})
	if err != nil || !enrichedPR.GetOk() {
		t.Fatalf("expected enriched PR ok, got %+v err=%v", enrichedPR, err)
	}
	// Note: BuiltinProvider canonicalizes to https://github.com/...; TLS handshake to plain HTTP httptest fails
	// and proves graceful fallback keeps the structured card intact even when enrichment fails.
	if enrichedPR.GetCard().GetLabel() != "verdor-dev/verdor" || enrichedPR.GetCard().GetEnd() != "#142" {
		t.Fatalf("expected graceful fallback PR card, got %+v", enrichedPR.GetCard())
	}

	// 3. Plugin resolver precedence, 3s timeout enforcement, and sanitization.
	pluginMock := &stubPluginResolver{
		fn: func(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error) {
			if strings.Contains(req.GetUrl(), "linear.app") {
				return &corev1.PreviewLinkResponse{
					Ok:       true,
					PluginId: "com.verdor.linear",
					Card: &corev1.LinkCard{
						Template:     corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER,
						Title:        "ENG-42 Fix hover card anchor",
						MediaDataUrl: "data:image/svg+xml;base64,PHN2Zz48L3N2Zz4=", // Must be stripped!
					},
				}, true, nil
			}
			if strings.Contains(req.GetUrl(), "slow-plugin.example.com") {
				<-ctx.Done()
				return &corev1.PreviewLinkResponse{PluginId: "com.verdor.slow"}, true, ctx.Err()
			}
			return nil, false, nil
		},
	}

	svcWithPlugin := NewService(WithPluginResolver(pluginMock), WithBuiltinWebEnrichment(false))
	svcWithPlugin.pluginTimeout = 80 * time.Millisecond

	pResp, err := svcWithPlugin.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://linear.app/verdor/issue/ENG-42",
	})
	if err != nil || !pResp.GetOk() || pResp.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN {
		t.Fatalf("unexpected plugin resp: %+v err=%v", pResp, err)
	}
	if pResp.GetCard().GetMediaDataUrl() != "" || pResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY {
		t.Fatalf("expected plugin SVG data URL stripped and downgraded to SUMMARY, got %+v", pResp.GetCard())
	}

	slowResp, err := svcWithPlugin.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://slow-plugin.example.com/item",
	})
	if err != nil || slowResp.GetOk() || slowResp.GetPluginId() != "com.verdor.slow" {
		t.Fatalf("expected timed-out plugin failure response, got %+v err=%v", slowResp, err)
	}
}

type stubPluginResolver struct {
	fn func(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error)
}

func (s *stubPluginResolver) ResolveLinkCard(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error) {
	return s.fn(ctx, req)
}

func TestSanitizeLinkCardUTF8TruncationAndCaps(t *testing.T) {
	// Use multi-byte Chinese runes to verify truncation never slices mid-rune.
	cn := func(n int) string { return strings.Repeat("幽", n) }

	resp := &corev1.PreviewLinkResponse{
		Ok:            true,
		FailureReason: cn(350),
		Card: &corev1.LinkCard{
			Template:          corev1.LinkCardTemplate(999), // unknown -> SUMMARY
			Label:             cn(80),
			End:               cn(60),
			Title:             cn(260),
			Subtitle:          cn(360),
			Body:              cn(450),
			FooterText:        cn(120),
			MediaDataUrl:      "https://evil.example.com/tracker.png", // non data: URL must be stripped
			FooterIconDataUrl: "data:image/svg+xml;base64,PHN2Zz4=",   // SVG must be stripped
			Badges: []*corev1.LinkCardBadge{
				{Text: "b1"}, {Text: "b2"}, {Text: "b3"}, {Text: "b4"}, {Text: "b5"},
			},
			Fields: []*corev1.LinkCardField{
				{Label: "f1", Value: "v1"},
				{Label: "f2", Value: "v2"},
				{Label: "f3", Value: "v3"},
				{Label: "f4", Value: "v4"},
				{Label: "f5", Value: "v5"},
			},
		},
	}

	SanitizeResponse(resp)

	card := resp.GetCard()
	if card.GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY {
		t.Fatalf("expected unknown template fallback to SUMMARY, got %v", card.GetTemplate())
	}

	checks := []struct {
		name string
		val  string
		max  int
	}{
		{"label", card.GetLabel(), 60},
		{"end", card.GetEnd(), 40},
		{"title", card.GetTitle(), 200},
		{"subtitle", card.GetSubtitle(), 300},
		{"body", card.GetBody(), 400},
		{"footer_text", card.GetFooterText(), 80},
		{"failure_reason", resp.GetFailureReason(), 300},
	}
	for _, c := range checks {
		if !utf8.ValidString(c.val) {
			t.Errorf("%s is not valid UTF-8 after truncation", c.name)
		}
		if got := utf8.RuneCountInString(c.val); got != c.max {
			t.Errorf("%s rune count = %d, want %d", c.name, got, c.max)
		}
	}
	if len(card.GetBadges()) != 4 || len(card.GetFields()) != 4 {
		t.Fatalf("expected badges=4 fields=4, got %d / %d", len(card.GetBadges()), len(card.GetFields()))
	}
	if card.GetMediaDataUrl() != "" || card.GetFooterIconDataUrl() != "" {
		t.Fatalf("expected unsafe media/icon URLs to be stripped")
	}
}

func TestParseHTMLHeadRelativeAndJunkTitles(t *testing.T) {
	base, _ := url.Parse("https://docs.example.com/guide/intro.html")
	raw := []byte(`<!doctype html>
<html>
<head>
  <title>Fallback HTML Title</title>
  <meta name="twitter:title" content="Twitter Title">
  <meta property="og:title" content="  OG   Primary   Title ">
  <meta name="description" content="Meta description">
  <meta property="og:image" content="../img/cover.png">
  <link rel="icon" href="/favicon.ico">
  <link rel="icon" type="image/png" href="/icon-32.png">
  <link rel="canonical" href="/guide/canonical">
</head>
<body>
  <title>Body Title Must Be Ignored</title>
</body>
</html>`)

	meta := ParseHTMLHead(raw, base)
	if meta.Title != "OG Primary Title" {
		t.Fatalf("unexpected title: %q", meta.Title)
	}
	if meta.Description != "Meta description" {
		t.Fatalf("unexpected description: %q", meta.Description)
	}
	if meta.ImageURL != "https://docs.example.com/img/cover.png" {
		t.Fatalf("unexpected resolved image URL: %q", meta.ImageURL)
	}
	if meta.CanonicalURL != "https://docs.example.com/guide/canonical" {
		t.Fatalf("unexpected canonical URL: %q", meta.CanonicalURL)
	}
	if len(meta.IconURLs) == 0 || meta.IconURLs[0] != "https://docs.example.com/icon-32.png" {
		t.Fatalf("expected PNG icon prioritized first, got %v", meta.IconURLs)
	}

	for _, junk := range []string{
		"Just a moment...",
		"Attention Required! | Cloudflare",
		"403 Forbidden",
		"404 Not Found",
		"Verify you are human",
		"Access Denied",
		"Please Enable JavaScript and Cookies",
	} {
		if !IsJunkPageTitle(junk) {
			t.Errorf("expected %q to be classified as junk title", junk)
		}
	}
	if IsJunkPageTitle("Verdor Architecture Overview") {
		t.Error("expected normal title not to be classified as junk")
	}
}
