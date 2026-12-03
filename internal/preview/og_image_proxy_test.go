package preview

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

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
			// 伪装成 PNG 文件名和 Content-Type 的恶意 SVG 负载。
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

	// 验证合法 PNG、JPEG 与 WebP 变体解码与编码输出。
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

	// 验证 /ok.png 命中 15 分钟 TTL 缓存及过期后重新抓取。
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

	// 验证恶意与超限图片拒绝：伪装 SVG、GIF、>512 KiB、>4096px。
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

	// 验证图片重定向限制：允许 2 跳、拒绝 3 跳及内网重定向。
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
