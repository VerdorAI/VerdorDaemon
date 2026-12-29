package github

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// 1x1 合法 PNG 最小字节序列（含真实 PNG 魔数，可通过 http.DetectContentType 与魔数校验）。
var validTinyPNG = []byte{
	0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A,
	0x00, 0x00, 0x00, 0x0D, 'I', 'H', 'D', 'R',
	0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
	0x08, 0x06, 0x00, 0x00, 0x00, 0x1F, 0x15, 0xC4, 0x89,
	0x00, 0x00, 0x00, 0x0A, 'I', 'D', 'A', 'T',
	0x78, 0x9C, 0x63, 0x00, 0x01, 0x00, 0x00, 0x05, 0x00, 0x01,
	0x0D, 0x0A, 0x2D, 0xB4,
	0x00, 0x00, 0x00, 0x00, 'I', 'E', 'N', 'D', 0xAE, 0x42, 0x60, 0x82,
}

var validTinyGIF = []byte("GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff!\xf9\x04\x01\x00\x00\x00\x00,\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02D\x01\x00;")
var validTinySVG = []byte(`<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`)

func TestAvatarProxySecurityFormatSizeAndCredentials(t *testing.T) {
	// 1. URL 白名单与 ?s=64 规整。
	norm, ok := normalizeGitHubAvatarURL("https://avatars.githubusercontent.com/u/12345?v=4&s=400&foo=bar")
	if !ok || norm != "https://avatars.githubusercontent.com/u/12345?s=64&v=4" {
		t.Fatalf("unexpected normalized avatar url: ok=%v norm=%q", ok, norm)
	}
	for _, bad := range []string{
		"http://avatars.githubusercontent.com/u/1",
		"https://evil.example.com/u/1",
		"https://avatars.githubusercontent.com:8443/u/1",
		"https://user:pass@avatars.githubusercontent.com/u/1",
		"https://avatars.githubusercontent.com/../secret",
	} {
		if _, ok := normalizeGitHubAvatarURL(bad); ok {
			t.Fatalf("expected unsafe avatar url %q to be rejected", bad)
		}
	}

	// 2. 格式白名单：仅 png/jpeg/webp 放行，SVG/GIF/非 image MIME/畸形头/超 64KiB/伪造头全部拒绝。
	validTinyJPEG := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, 0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0xFF, 0xD9}
	validTinyWebP := []byte{'R', 'I', 'F', 'F', 0x1A, 0x00, 0x00, 0x00, 'W', 'E', 'B', 'P', 'V', 'P', '8', ' ', 0x0E, 0x00, 0x00, 0x00, 0x30, 0x01, 0x00, 0x9D, 0x01, 0x2A, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00}
	if mimeT, ok := detectSafeAvatarMIME(validTinyPNG, "image/png"); !ok || mimeT != "image/png" {
		t.Fatalf("expected valid PNG accepted, got mime=%q ok=%v", mimeT, ok)
	}
	if mimeT, ok := detectSafeAvatarMIME(validTinyJPEG, "image/jpeg"); !ok || mimeT != "image/jpeg" {
		t.Fatalf("expected valid JPEG accepted, got mime=%q ok=%v", mimeT, ok)
	}
	if mimeT, ok := detectSafeAvatarMIME(validTinyWebP, "image/webp"); !ok || mimeT != "image/webp" {
		t.Fatalf("expected valid WebP accepted, got mime=%q ok=%v", mimeT, ok)
	}
	oversized := append(append([]byte(nil), validTinyPNG...), bytes.Repeat([]byte{0x00}, avatarMaxImageBytes)...)
	for _, tc := range []struct {
		name string
		raw  []byte
		ct   string
	}{
		{"svg", validTinySVG, "image/svg+xml"},
		{"svg_spoofed_png", validTinySVG, "image/png"},
		{"gif", validTinyGIF, "image/gif"},
		{"html_header_with_png_bytes", validTinyPNG, "text/html; charset=utf-8"},
		{"js_header_with_png_bytes", validTinyPNG, "application/javascript"},
		{"malformed_content_type", validTinyPNG, "image/png; bad==="},
		{"oversized_64k", oversized, "image/png"},
	} {
		if _, ok := detectSafeAvatarMIME(tc.raw, tc.ct); ok {
			t.Fatalf("case %s should be rejected", tc.name)
		}
	}

	// 3. 发往 avatars.githubusercontent.com 绝不可携带 Authorization / Cookie / Proxy-Authorization。
	p := NewPlugin()
	var sawAuthHeader atomic.Bool
	mock := &mockHostClient{
		token: "ghp_secret_must_never_leak",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			for k := range req.GetHeaders() {
				lk := strings.ToLower(k)
				if lk == "authorization" || lk == "cookie" || lk == "proxy-authorization" {
					sawAuthHeader.Store(true)
				}
			}
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusOK,
				Headers:    map[string]string{"Content-Type": "image/png"},
				Body:       validTinyPNG,
			}
		},
	}
	hc := pluginsdk.NewHostClient(mock, "")
	dataURL, ok := p.fetchAvatarDataURL(context.Background(), hc, "https://avatars.githubusercontent.com/u/77?v=4")
	if !ok || !strings.HasPrefix(dataURL, "data:image/png;base64,") {
		t.Fatalf("expected valid data URL, got ok=%v url=%q", ok, dataURL)
	}
	if sawAuthHeader.Load() {
		t.Fatalf("avatar fetch MUST NOT transmit Authorization/Cookie/Proxy-Authorization headers")
	}
}

func TestAvatarInFlightDedupResponseMapLinkCardAndAccountSelf(t *testing.T) {
	p := NewPlugin()
	var avatarFetches atomic.Int32
	mock := &mockHostClient{
		token:      "ghp_tok_avatar",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		accountMeta: &pluginv1.PluginAuthAccountMeta{
			Provider:     "github",
			Host:         "github.com",
			AccountLogin: "konata",
			AuthMethod:   "gh_cli",
		},
		settings: make(map[string]string),
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.Contains(u, "avatars.githubusercontent.com/u/42"):
				avatarFetches.Add(1)
				time.Sleep(15 * time.Millisecond)
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Content-Type": "image/png"},
					Body:       validTinyPNG,
				}
			case strings.Contains(u, "avatars.githubusercontent.com/u/999"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			case strings.HasSuffix(u, "/user"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"login":"konata","avatar_url":"https://avatars.githubusercontent.com/u/42?v=4"}`),
				}
			case strings.Contains(u, "/issues/12/comments"):
				// 构造 30 条同一作者评论，验证响应内 avatarMap 去重且不影响业务 ETag。
				comments := make([]map[string]any, 30)
				for i := range comments {
					comments[i] = map[string]any{
						"id":   i + 1,
						"body": "hi",
						"user": map[string]any{"login": "konata", "avatar_url": "https://avatars.githubusercontent.com/u/42?v=4"},
					}
				}
				raw, _ := json.Marshal(comments)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"c12"`}, Body: raw}
			case strings.Contains(u, "/issues/12"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"ETag": `"i12"`},
					Body:       []byte(`{"number":12,"title":"Avatar Issue","state":"open","user":{"login":"konata","avatar_url":"https://avatars.githubusercontent.com/u/42?v=4"}}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithCallHostClient(context.Background(), hc)

	// 1. 首次拉取 Issue 切片（头像冷缓存，0 阻塞且不触发头像网络拉取）。
	coldResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#12:discussion"})
	if err != nil || coldResp.GetErrorMessage() != "" {
		t.Fatalf("cold issue slice failed: %+v err=%v", coldResp, err)
	}
	if avatarFetches.Load() != 0 {
		t.Fatalf("main slice MUST NOT block to fetch cold avatars, got %d fetches", avatarFetches.Load())
	}

	// 2. 30 个并发 fetch 同一头像 URL -> 仅发生 1 次实际 HttpFetch（in-flight 去重）。
	var wg sync.WaitGroup
	for range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, ok := p.fetchAvatarDataURL(ctx, hc, "https://avatars.githubusercontent.com/u/42?v=4")
			if !ok || !strings.HasPrefix(d, "data:image/png;base64,") {
				t.Errorf("concurrent avatar fetch failed: ok=%v", ok)
			}
		}()
	}
	wg.Wait()
	if avatarFetches.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream fetch for 30 concurrent same-URL calls, got %d", avatarFetches.Load())
	}

	// 3. 缓存热后再次查询同一切片：业务 ETag 与冷缓存一致（头像缓存不扰动业务 ETag），且单次响应 avatarMap 仅存 1 份。
	p.invalidateHTTPCache()
	hotResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#12:discussion"})
	if err != nil || hotResp.GetErrorMessage() != "" {
		t.Fatalf("hot issue slice failed: %+v err=%v", hotResp, err)
	}
	if hotResp.GetEtag() != coldResp.GetEtag() {
		t.Fatalf("avatarMap warming must NOT alter business slice ETag: cold=%s hot=%s", coldResp.GetEtag(), hotResp.GetEtag())
	}
	var hotParsed struct {
		AvatarMap map[string]string `json:"avatarMap"`
	}
	if err := json.Unmarshal([]byte(hotResp.GetPayloadJson()), &hotParsed); err != nil {
		t.Fatalf("unmarshal hot slice: %v", err)
	}
	if len(hotParsed.AvatarMap) != 1 {
		t.Fatalf("expected deduplicated 1-entry avatarMap for 30 comments by same author, got %d", len(hotParsed.AvatarMap))
	}

	// 4. avatars:resolve 部分失败不赋予 1 小时前端长缓存（StaleAfterMs == 0），且 account:self 可为 gh_cli 补全账号头像并持久化。
	resPartial, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "avatars:resolve",
		ParamsJson: `{"urls":["https://avatars.githubusercontent.com/u/42?v=4","https://avatars.githubusercontent.com/u/999?v=4","account:self"]}`,
	})
	if err != nil || resPartial.GetErrorMessage() != "" {
		t.Fatalf("avatars:resolve failed: %+v err=%v", resPartial, err)
	}
	if resPartial.GetStaleAfterMs() != 0 {
		t.Fatalf("partial-failure avatars:resolve must not cache for 1h, got staleAfterMs=%d", resPartial.GetStaleAfterMs())
	}
	var resolved struct {
		Avatars map[string]string `json:"avatars"`
	}
	_ = json.Unmarshal([]byte(resPartial.GetPayloadJson()), &resolved)
	if !strings.HasPrefix(resolved.Avatars["account:self"], "data:image/png;base64,") {
		t.Fatalf("expected account:self resolved via /user fallback, got %+v", resolved.Avatars)
	}
	mock.mu.Lock()
	storedAvatar := mock.settings["account_avatar:github.com:konata"]
	mock.mu.Unlock()
	if storedAvatar == "" {
		t.Fatalf("expected small account avatar persisted to host.storage@v1")
	}

	// 5. LinkCard 自动注入安全 AvatarDataUrl。
	cardResp, err := p.Server().ResolveLinkCard(ctx, &pluginv1.ResolveLinkCardRequest{
		Url: "https://github.com/VerdorAI/VerdorDaemon/issues/12",
	})
	if err != nil || !cardResp.GetMatched() || cardResp.GetCard().GetAuthor().GetAvatarDataUrl() == "" {
		t.Fatalf("expected LinkCard author avatarDataUrl populated, got %+v err=%v", cardResp, err)
	}
}
