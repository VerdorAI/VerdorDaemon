package preview

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
)

type stubCookieProvider struct {
	allow   atomic.Bool
	cookies []*http.Cookie
}

func (s *stubCookieProvider) AllowInternalCookies(_ context.Context) bool {
	return s.allow.Load()
}

func (s *stubCookieProvider) ExactHostCookies(_ context.Context, _ *url.URL) ([]*http.Cookie, error) {
	if !s.allow.Load() {
		return nil, nil
	}
	return s.cookies, nil
}

func TestWebPreviewInternalCookieGateRedirectStripAndCacheIsolation(t *testing.T) {
	var redirectTargetSawCookie atomic.Bool
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Cookie") != "" || r.Header.Get("Authorization") != "" {
			redirectTargetSawCookie.Store(true)
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<html><head><title>Redirected Page</title></head><body>ok</body></html>`))
	}))
	defer redirectTarget.Close()

	var originHits atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		switch r.URL.Path {
		case "/private":
			c, err := r.Cookie("verdor_sid")
			if err != nil || c.Value != "secret-session" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<html><head><title>Private Dashboard</title><meta property="og:description" content="Internal Docs"></head></html>`))
		case "/jump":
			http.Redirect(w, r, redirectTarget.URL+"/dest", http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer origin.Close()

	provider := &stubCookieProvider{
		cookies: []*http.Cookie{{Name: "verdor_sid", Value: "secret-session"}},
	}
	svc := NewWebPreviewService(
		WithAllowPrivateForTest(),
		WithInternalCookieProvider(provider),
	)

	// 1. 默认关闭开关：不得携带 Cookie，私有页返回失败。
	provider.allow.Store(false)
	respAnon := svc.Preview(context.Background(), origin.URL+"/private")
	if respAnon.GetOk() {
		t.Fatalf("expected private page preview to fail when allow_internal_cookies=false")
	}

	// 2. 开启开关：使用独立 auth: 缓存桶，精确域名 Cookie 生效并返回私有摘要。
	provider.allow.Store(true)
	respAuth := svc.Preview(context.Background(), origin.URL+"/private")
	if !respAuth.GetOk() || respAuth.GetCard().GetTitle() != "Private Dashboard" {
		t.Fatalf("expected authenticated preview to succeed, got %+v", respAuth)
	}

	// 3. 关闭开关 + 失效鉴权缓存后，绝不能从缓存泄漏私有页面标题。
	provider.allow.Store(false)
	svc.InvalidateAuthCache()
	respAfterDisable := svc.Preview(context.Background(), origin.URL+"/private")
	if respAfterDisable.GetOk() {
		t.Fatalf("expected preview to stop returning cached private content after disabling switch, got %+v", respAfterDisable)
	}

	// 4. 开启开关触发重定向：CheckRedirect 必须强行剥离 Cookie，跳转目标绝不可收到任何 Cookie。
	provider.allow.Store(true)
	respJump := svc.Preview(context.Background(), origin.URL+"/jump")
	if !respJump.GetOk() {
		t.Fatalf("expected redirect preview to succeed, got %+v", respJump)
	}
	if redirectTargetSawCookie.Load() {
		t.Fatalf("SECURITY VIOLATION: Cookie leaked across HTTP redirect hop!")
	}
}
