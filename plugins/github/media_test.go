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

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestMediaImageValidationAndURLRewrite(t *testing.T) {
	t.Parallel()

	// 1. 允许 png / jpeg / webp / gif / avif 及无脚本静态 svg+xml
	tinyJPEG := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, 0xFF, 0xD9}
	tinyWebP := []byte{'R', 'I', 'F', 'F', 0x14, 0x00, 0x00, 0x00, 'W', 'E', 'B', 'P', 'V', 'P', '8', 'L', 0x00, 0x00, 0x00, 0x00}
	validAVIF := []byte{0x00, 0x00, 0x00, 0x1C, 'f', 't', 'y', 'p', 'a', 'v', 'i', 'f', 0x00, 0x00, 0x00, 0x00}
	safeSVG := []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="80" height="20"><rect width="80" height="20" fill="#4c1"/></svg>`)
	for _, tc := range []struct {
		name string
		raw  []byte
		ct   string
		want string
	}{
		{"png", validTinyPNG, "image/png", "image/png"},
		{"jpeg", tinyJPEG, "image/jpeg", "image/jpeg"},
		{"webp", tinyWebP, "image/webp", "image/webp"},
		{"gif", validTinyGIF, "image/gif", "image/gif"},
		{"avif", validAVIF, "image/avif", "image/avif"},
		{"safe_svg", safeSVG, "image/svg+xml; charset=utf-8", "image/svg+xml"},
	} {
		got, ok := detectSafeMediaImageMIME(tc.raw, tc.ct)
		if !ok || got != tc.want {
			t.Fatalf("%s: detectSafeMediaImageMIME = (%q, %v), want (%q, true)", tc.name, got, ok, tc.want)
		}
	}

	// 2. 拒绝 HTML 登录报错页、含脚本/事件处理器/foreignObject 的恶意 SVG、超 4MiB 载荷
	badSVGScript := []byte(`<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>`)
	badSVGEvent := []byte(`<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"></svg>`)
	badSVGForeign := []byte(`<svg xmlns="http://www.w3.org/2000/svg"><foreignObject><div>x</div></foreignObject></svg>`)
	htmlLogin := []byte(`<!DOCTYPE html><html><body>Sign in to GitHub</body></html>`)
	oversized := append(append([]byte(nil), validTinyPNG...), bytes.Repeat([]byte{0x00}, mediaMaxImageBytes)...)

	for _, tc := range []struct {
		name string
		raw  []byte
		ct   string
	}{
		{"svg_script", badSVGScript, "image/svg+xml"},
		{"svg_event", badSVGEvent, "image/svg+xml"},
		{"svg_foreign_object", badSVGForeign, "image/svg+xml"},
		{"html_login_page", htmlLogin, "text/html"},
		{"oversized_4m", oversized, "image/png"},
	} {
		if got, ok := detectSafeMediaImageMIME(tc.raw, tc.ct); ok {
			t.Fatalf("%s: expected rejection, got (%q, true)", tc.name, got)
		}
	}
}

func TestMediaBodyHTMLIndexingAndImagesResolve(t *testing.T) {
	t.Parallel()

	const (
		privateAssetURL  = "https://github.com/user-attachments/assets/51f57613-7218-4b78-b6a5-3c1a2e4f0e1a"
		signedPrivateURL = "https://private-user-images.githubusercontent.com/42/999-51f57613-7218-4b78-b6a5-3c1a2e4f0e1a.png?jwt=eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9&sig=ok"
		externalBadgeURL = "https://img.shields.io/badge/build-passing-brightgreen"
		camoBadgeURL     = "https://camo.githubusercontent.com/abc123def456/6874747073"
		blobRepoImgURL   = "https://github.com/VerdorAI/VerdorDesktop/blob/main/docs/shot%201.png?raw=true"
		rawRepoImgURL    = "https://raw.githubusercontent.com/VerdorAI/VerdorDesktop/main/docs/shot%201.png"
	)

	var (
		privateFetches atomic.Int32
		leakedAuth     atomic.Bool
		rawSawAuth     atomic.Bool
	)
	safeSVG := []byte(`<svg xmlns="http://www.w3.org/2000/svg" width="80" height="20"><rect width="80" height="20"/></svg>`)

	mock := &mockHostClient{
		token: "gho_private_repo_token",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			hasAuth := strings.TrimSpace(req.GetHeaders()["Authorization"]) != ""
			switch {
			case u == signedPrivateURL:
				privateFetches.Add(1)
				if hasAuth {
					leakedAuth.Store(true)
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Content-Type": "image/png"},
					Body:       validTinyPNG,
				}
			case u == camoBadgeURL:
				if hasAuth {
					leakedAuth.Store(true)
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Content-Type": "image/svg+xml"},
					Body:       safeSVG,
				}
			case u == rawRepoImgURL:
				if hasAuth {
					rawSawAuth.Store(true)
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Content-Type": "image/gif"},
					Body:       validTinyGIF,
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := context.Background()

	// 1. 模拟 GitHub API 返回的 bodyHTML：同时包含私有仓签名图（&amp; HTML 实体）与 Camo 代理的外链徽章。
	rawBody := "![shot](" + privateAssetURL + ")\n![badge](" + externalBadgeURL + ")"
	bodyHTML := `<p><img src="https://private-user-images.githubusercontent.com/42/999-51f57613-7218-4b78-b6a5-3c1a2e4f0e1a.png?jwt=eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9&amp;sig=ok" alt="shot"></p>` +
		`<p><img src="` + camoBadgeURL + `" data-canonical-src="` + externalBadgeURL + `" alt="badge"></p>`
	p.indexBodyHTML(rawBody, bodyHTML)

	// 2. 并发单飞请求同一私有附件 URL：仅发起 1 次上游拉取，且绝不向 private-user-images 泄露 Authorization。
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
				DataKey:    "images:resolve",
				ParamsJson: `{"url":"` + privateAssetURL + `"}`,
			})
			if err != nil {
				t.Errorf("QueryData images:resolve private err: %v", err)
				return
			}
			var out struct {
				OK       bool   `json:"ok"`
				DataURL  string `json:"dataUrl"`
				MimeType string `json:"mimeType"`
			}
			if err := json.Unmarshal([]byte(res.GetPayloadJson()), &out); err != nil {
				t.Errorf("unmarshal private result: %v", err)
				return
			}
			if !out.OK || !strings.HasPrefix(out.DataURL, "data:image/png;base64,") || out.MimeType != "image/png" {
				t.Errorf("unexpected private image payload: %+v", out)
			}
		}()
	}
	wg.Wait()
	if privateFetches.Load() != 1 {
		t.Fatalf("expected singleflight 1 upstream fetch for 8 concurrent calls, got %d", privateFetches.Load())
	}

	// 3. 外部第三方徽章 URL 通过 bodyHTML 的 data-canonical-src -> camo.githubusercontent.com 解析成功（零第三方域名权限放宽）。
	badgeResp, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
		DataKey:    "images:resolve",
		ParamsJson: `{"url":"` + externalBadgeURL + `"}`,
	})
	if err != nil {
		t.Fatalf("QueryData images:resolve camo badge err: %v", err)
	}
	var badgeOut struct {
		OK       bool   `json:"ok"`
		DataURL  string `json:"dataUrl"`
		MimeType string `json:"mimeType"`
	}
	if err := json.Unmarshal([]byte(badgeResp.GetPayloadJson()), &badgeOut); err != nil {
		t.Fatalf("unmarshal camo badge result: %v", err)
	}
	if !badgeOut.OK || !strings.HasPrefix(badgeOut.DataURL, "data:image/svg+xml;base64,") {
		t.Fatalf("expected safe svg data url via camo, got %+v", badgeOut)
	}

	// 4. github.com/<owner>/<repo>/blob/<ref>/<path>?raw=true 自动规整为 raw.githubusercontent.com 并携带 Token（支持私有仓）。
	blobResp, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
		DataKey:    "images:resolve",
		ParamsJson: `{"url":"` + blobRepoImgURL + `"}`,
	})
	if err != nil {
		t.Fatalf("QueryData images:resolve blob err: %v", err)
	}
	var blobOut struct {
		OK      bool   `json:"ok"`
		DataURL string `json:"dataUrl"`
	}
	if err := json.Unmarshal([]byte(blobResp.GetPayloadJson()), &blobOut); err != nil {
		t.Fatalf("unmarshal blob result: %v", err)
	}
	if !blobOut.OK || !strings.HasPrefix(blobOut.DataURL, "data:image/gif;base64,") {
		t.Fatalf("expected gif data url from raw.githubusercontent.com, got %+v", blobOut)
	}
	if !rawSawAuth.Load() {
		t.Fatalf("expected Authorization header on raw.githubusercontent.com for private repo support")
	}
	if leakedAuth.Load() {
		t.Fatalf("MUST NOT transmit Authorization header to private-user-images/camo CDN")
	}

	// 5. 未被 Camo 索引的任意未知外部域名直接拒绝且不发网络请求。
	unknownResp, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
		DataKey:    "images:resolve",
		ParamsJson: `{"url":"https://evil.example.com/tracker.png"}`,
	})
	if err != nil {
		t.Fatalf("QueryData images:resolve unknown host err: %v", err)
	}
	if unknownResp.GetStaleAfterMs() != 0 {
		t.Fatalf("expected failed resolution StaleAfterMs=0, got %d", unknownResp.GetStaleAfterMs())
	}
}
