package preview

import (
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestWebPreviewServiceTemplatesCompressionJunkAndCaching(t *testing.T) {
	wideBanner := encodeTestPNG(t, 640, 360)  // 宽度 >= 320 且宽高比 1.78 >= 1.45 -> MEDIA_BANNER
	squareThumb := encodeTestPNG(t, 200, 200) // 宽度 < 320 / 宽高比 1.0 -> MEDIA_ROW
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

	// 1. gzip 压缩响应 + 宽幅主图 -> MEDIA_BANNER + 站点图标。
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

	// 验证剥离 fragment 后的缓存去重与 30 分钟命中。
	hitsAfterFirst := pageHits.Load()
	cachedResp := web.Preview(context.Background(), "http://blog.example.com/banner#section-2")
	if !cachedResp.GetOk() || pageHits.Load() != hitsAfterFirst {
		t.Fatalf("expected fragment-normalized cache hit; hits=%d", pageHits.Load())
	}

	// 2. zlib deflate + 方形缩略图 -> MEDIA_ROW。
	rowResp := web.Preview(context.Background(), "http://blog.example.com/row")
	if !rowResp.GetOk() || rowResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW {
		t.Fatalf("expected MEDIA_ROW, got %+v", rowResp)
	}

	// 3. 原始 raw flate 解压回退。
	rawDeflateResp := web.Preview(context.Background(), "http://blog.example.com/raw-deflate")
	if !rawDeflateResp.GetOk() || rawDeflateResp.GetCard().GetTitle() != "Raw Deflate Page" {
		t.Fatalf("expected raw deflate page ok, got %+v", rawDeflateResp)
	}

	// 4. 恶意 SVG 图片被安全剥离并降级为 SUMMARY 模板。
	degradeResp := web.Preview(context.Background(), "http://blog.example.com/degrade-svg")
	if !degradeResp.GetOk() {
		t.Fatalf("expected graceful fallback ok, got %+v", degradeResp)
	}
	if degradeResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY || degradeResp.GetCard().GetMediaDataUrl() != "" {
		t.Fatalf("expected stripped image and SUMMARY template, got %+v", degradeResp.GetCard())
	}

	// 5. 反爬虫占位标题返回失败并写入 5 分钟负缓存。
	junkHitsBefore := pageHits.Load()
	junkResp := web.Preview(context.Background(), "http://blog.example.com/junk")
	if junkResp.GetOk() {
		t.Fatalf("expected junk page to fail, got %+v", junkResp)
	}
	if pageHits.Load() != junkHitsBefore+1 {
		t.Fatalf("expected 1 upstream hit for junk page")
	}
	// 5 分钟内命中负缓存。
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
	// 1. 离线内置 GitHub PR/Issue 与内部 verdor:// 引用解析。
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
	} {
		r, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{Url: raw})
		if err != nil || !r.GetOk() || r.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN {
			t.Fatalf("expected internal ref %q ok, got %+v err=%v", raw, r, err)
		}
	}

	// 2. 通过模拟 WebPreviewService 触发 GitHub PR 补充，并验证失败时保留回退卡片。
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
	// BuiltinProvider 会将地址规范化为 https://github.com/...；针对明文 HTTP 测试桩的 TLS 握手会失败，
	// 从而验证网页补充失败时仍能保留完整的内置结构化卡片。
	if enrichedPR.GetCard().GetLabel() != "verdor-dev/verdor" || enrichedPR.GetCard().GetEnd() != "#142" {
		t.Fatalf("expected graceful fallback PR card, got %+v", enrichedPR.GetCard())
	}

	// 3. 插件解析优先级、超时控制与结果安全清洗。
	pluginMock := &stubPluginResolver{
		fn: func(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error) {
			if strings.Contains(req.GetUrl(), "linear.app") {
				return &corev1.PreviewLinkResponse{
					Ok:       true,
					PluginId: "com.verdor.linear",
					Card: &corev1.LinkCard{
						Template:     corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER,
						Title:        "ENG-42 Fix hover card anchor",
						MediaDataUrl: "data:image/svg+xml;base64,PHN2Zz48L3N2Zz4=", // 必须被剥离。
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

func TestSanitizeLinkCardUTF8TruncationAndCaps(t *testing.T) {
	// 使用多字节中文字符验证按 rune 截断绝不会在 UTF-8 字符中间切分。
	cn := func(n int) string { return strings.Repeat("幽", n) }

	resp := &corev1.PreviewLinkResponse{
		Ok:            true,
		FailureReason: cn(350),
		Card: &corev1.LinkCard{
			Template:          corev1.LinkCardTemplate(999), // 未知模板应回退为 SUMMARY
			Label:             cn(80),
			End:               cn(60),
			Title:             cn(260),
			Subtitle:          cn(360),
			Body:              cn(450),
			FooterText:        cn(120),
			MediaDataUrl:      "https://evil.example.com/tracker.png", // 非 data: URL 必须剥离
			FooterIconDataUrl: "data:image/svg+xml;base64,PHN2Zz4=",   // SVG 必须剥离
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

func TestAllowWebPreviewSwitchAndAuthorDiffStats(t *testing.T) {
	avatarPNG := encodeTestPNG(t, 64, 64)
	var webHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webHits.Add(1)
		switch r.URL.Path {
		case "/avatar.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(avatarPNG)
		default:
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte(`<html><head><title>Public Web Article</title></head></html>`))
		}
	}))
	defer srv.Close()

	res, dial, _ := newTestPublicRouter(srv, "public.example.com")
	web := NewWebPreviewService(withWebNetHooks(res, dial))

	pluginMock := &stubPluginResolver{
		fn: func(_ context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error) {
			if strings.Contains(req.GetUrl(), "linear.app") {
				return &corev1.PreviewLinkResponse{
					Ok:       true,
					PluginId: "com.verdor.linear",
					Card: &corev1.LinkCard{
						Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY,
						Title:    "Plugin Card",
					},
				}, true, nil
			}
			return nil, false, nil
		},
	}

	var enrichCalled atomic.Int32
	builtin := NewBuiltinProvider(func(_ context.Context, _ string) (*corev1.LinkCard, bool) {
		enrichCalled.Add(1)
		return &corev1.LinkCard{
			Title: "Fix preview switch",
			Author: &corev1.LinkCardAuthor{
				Name:          strings.Repeat("作", 80),
				AvatarDataUrl: "http://public.example.com/avatar.png",
			},
			DiffStats: &corev1.LinkCardDiffStats{
				Additions: 128,
				Deletions: 17,
			},
		}, true
	})
	builtin.SetImageProxy(web.imageProxy)

	svc := NewService(
		WithPluginResolver(pluginMock),
		WithBuiltinProvider(builtin),
		WithWebPreviewService(web),
	)

	// 1. AllowWebPreview = false 时跳过公网 Web OG 抓取与公网 http(s) 插件调用（杜绝联网插件出网），但离线内置实体与内部 verdor:// 插件正常放行。
	disabled := false
	webDisabledResp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url:             "http://public.example.com/article",
		AllowWebPreview: &disabled,
	})
	if err != nil || webDisabledResp.GetOk() || !strings.Contains(webDisabledResp.GetFailureReason(), "disabled") {
		t.Fatalf("expected disabled web preview failure, got %+v err=%v", webDisabledResp, err)
	}
	if webHits.Load() != 0 {
		t.Fatalf("expected zero HTTP requests when AllowWebPreview=false, got %d", webHits.Load())
	}

	httpPluginBlocked, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url:             "https://linear.app/verdor/issue/ENG-1",
		AllowWebPreview: &disabled,
	})
	if err != nil || httpPluginBlocked.GetOk() || !strings.Contains(httpPluginBlocked.GetFailureReason(), "disabled") {
		t.Fatalf("expected http plugin blocked when AllowWebPreview=false, got %+v err=%v", httpPluginBlocked, err)
	}

	// 验证伪造非位图 base64 头像数据会被 isAllowedImageDataURL 严格剥离（M04）。
	if isAllowedImageDataURL("data:image/png;base64,bm90LWEtcG5n") {
		t.Fatalf("expected non-PNG payload disguised as data:image/png to be rejected")
	}
	if !isAllowedImageDataURL("data:image/png;base64," + base64.StdEncoding.EncodeToString(avatarPNG)) {
		t.Fatalf("expected valid PNG data URL to be accepted")
	}

	offlinePR, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url:             "https://github.com/verdor-dev/verdor/pull/88",
		AllowWebPreview: &disabled,
	})
	if err != nil || !offlinePR.GetOk() || offlinePR.GetSource() != corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN || enrichCalled.Load() != 0 {
		t.Fatalf("expected offline builtin PR card without web enrich when AllowWebPreview=false, got %+v enrich=%d err=%v", offlinePR, enrichCalled.Load(), err)
	}

	// 2. AllowWebPreview 未传（nil）默认视为 true，启用公网 OG 抓取与 Builtin Author 头像转码 + DiffStats 透传。
	webDefaultResp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "http://public.example.com/article",
	})
	if err != nil || !webDefaultResp.GetOk() || webDefaultResp.GetCard().GetTitle() != "Public Web Article" {
		t.Fatalf("expected default nil AllowWebPreview to fetch web OG, got %+v err=%v", webDefaultResp, err)
	}

	enrichedPR, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://github.com/verdor-dev/verdor/pull/88",
	})
	if err != nil || !enrichedPR.GetOk() {
		t.Fatalf("expected enriched PR ok, got %+v err=%v", enrichedPR, err)
	}
	author := enrichedPR.GetCard().GetAuthor()
	if author == nil || utf8.RuneCountInString(author.GetName()) != 60 {
		t.Fatalf("expected author name truncated to 60 runes, got %+v", author)
	}
	if !strings.HasPrefix(author.GetAvatarDataUrl(), "data:image/png;base64,") {
		t.Fatalf("expected proxied PNG data URL for author avatar, got %q", author.GetAvatarDataUrl())
	}
	if stats := enrichedPR.GetCard().GetDiffStats(); stats == nil || stats.GetAdditions() != 128 || stats.GetDeletions() != 17 {
		t.Fatalf("expected diff stats 128/17, got %+v", stats)
	}
}

func TestCustomCanvasSanitizationAndDegradation(t *testing.T) {
	// 1. 合法双轨 custom-canvas 经插件解析透传并钳制高度/摘要长度。
	pluginMock := &stubPluginResolver{
		fn: func(_ context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error) {
			switch {
			case strings.Contains(req.GetUrl(), "/valid"):
				return &corev1.PreviewLinkResponse{
					Ok:       true,
					PluginId: "com.verdor.graph",
					Card: &corev1.LinkCard{
						Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS,
						Title:    "Dependency Graph",
						CanvasSlot: &corev1.LinkCardCanvasSlot{
							SduiViewJson:    `  {"root":{"kind":"text","text":"ok"}}  `,
							IframePath:      "ui/graph.html",
							FallbackSummary: strings.Repeat("图", 450),
							MaxHeightPx:     999,
						},
					},
				}, true, nil
			case strings.Contains(req.GetUrl(), "/degrade"):
				return &corev1.PreviewLinkResponse{
					Ok:       true,
					PluginId: "com.verdor.graph",
					Card: &corev1.LinkCard{
						Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS,
						Title:    "Unsafe Graph",
						CanvasSlot: &corev1.LinkCardCanvasSlot{
							SduiViewJson:    `{"oversized":"` + strings.Repeat("a", maxCanvasSduiJSONBytes+10) + `"}`,
							IframePath:      "../../etc/passwd",
							FallbackSummary: "",
							MaxHeightPx:     0,
						},
					},
				}, true, nil
			default:
				return nil, false, nil
			}
		},
	}

	svc := NewService(WithPluginResolver(pluginMock), WithBuiltinWebEnrichment(false))

	validResp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://plugin.example.com/valid",
	})
	if err != nil || !validResp.GetOk() {
		t.Fatalf("expected valid custom-canvas ok, got %+v err=%v", validResp, err)
	}
	validCard := validResp.GetCard()
	if validCard.GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS {
		t.Fatalf("expected CUSTOM_CANVAS preserved, got %v", validCard.GetTemplate())
	}
	slot := validCard.GetCanvasSlot()
	if slot == nil || slot.GetMaxHeightPx() != 420 || slot.GetIframePath() != "ui/graph.html" || slot.GetSduiViewJson() != `{"root":{"kind":"text","text":"ok"}}` {
		t.Fatalf("unexpected sanitized canvas slot: %+v", slot)
	}
	if utf8.RuneCountInString(slot.GetFallbackSummary()) != 400 {
		t.Fatalf("expected fallback summary truncated to 400 runes, got %d", utf8.RuneCountInString(slot.GetFallbackSummary()))
	}

	degradeResp, err := svc.PreviewLink(context.Background(), &corev1.PreviewLinkRequest{
		Url: "https://plugin.example.com/degrade",
	})
	if err != nil || !degradeResp.GetOk() {
		t.Fatalf("expected degraded custom-canvas ok, got %+v err=%v", degradeResp, err)
	}
	if degradeResp.GetCard().GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY || degradeResp.GetCard().GetCanvasSlot() != nil {
		t.Fatalf("expected empty/unsafe canvas_slot cleared and template degraded to SUMMARY, got %+v", degradeResp.GetCard())
	}

	// 2. 逐一验证各类非法 IframePath、非 JSON 对象 SduiViewJson、高度默认/下限及 Author 非法 SVG 头像清洗。
	badPaths := []string{
		"../secret.html",
		"ui/%2e%2e/secret.html",
		`ui\graph.html`,
		"/abs/path.html",
		"javascript:alert(1)",
		"https://evil.example/a.html",
		"ui/bad\x00.html",
	}
	for _, bad := range badPaths {
		card := &corev1.LinkCard{
			Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS,
			Author: &corev1.LinkCardAuthor{
				Name:          " ",
				AvatarDataUrl: "data:image/svg+xml;base64,PHN2Zy8+",
			},
			CanvasSlot: &corev1.LinkCardCanvasSlot{
				SduiViewJson:    `"not-object-or-array"`,
				IframePath:      bad,
				FallbackSummary: "keep fallback",
				MaxHeightPx:     0,
			},
		}
		SanitizeLinkCard(card)
		if card.GetAuthor() != nil {
			t.Fatalf("expected empty/unsafe author stripped, got %+v", card.GetAuthor())
		}
		if card.GetCanvasSlot().GetIframePath() != "" {
			t.Fatalf("expected unsafe iframePath %q cleared, got %q", bad, card.GetCanvasSlot().GetIframePath())
		}
		if card.GetCanvasSlot().GetSduiViewJson() != "" {
			t.Fatalf("expected primitive JSON string cleared, got %q", card.GetCanvasSlot().GetSduiViewJson())
		}
		if card.GetCanvasSlot().GetMaxHeightPx() != 280 {
			t.Fatalf("expected MaxHeightPx=0 to default to 280, got %d", card.GetCanvasSlot().GetMaxHeightPx())
		}
		if card.GetTemplate() != corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS {
			t.Fatalf("expected fallbackSummary to keep CUSTOM_CANVAS, got %v", card.GetTemplate())
		}
	}

	minCard := &corev1.LinkCard{
		Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS,
		CanvasSlot: &corev1.LinkCardCanvasSlot{
			SduiViewJson: `[{"kind":"text"}]`,
			MaxHeightPx:  10,
		},
	}
	SanitizeLinkCard(minCard)
	if minCard.GetCanvasSlot().GetMaxHeightPx() != 120 {
		t.Fatalf("expected MaxHeightPx clamped to 120, got %d", minCard.GetCanvasSlot().GetMaxHeightPx())
	}
}
