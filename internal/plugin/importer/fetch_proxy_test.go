package importer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestResolveSourceWithOptions_CustomHTTPClientAndGitEnv(t *testing.T) {
	// 1. MARKETPLACE_URL 必须透传 FetchOptions.HTTPClient。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Proxy-Probe") != "importer-ok" {
			http.Error(w, "missing custom client header", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"name":"demo-mkt","plugins":[{"name":"hello","description":"hi","source":"./plugins/hello"}]}`))
	}))
	defer srv.Close()

	var httpHits atomic.Int32
	customClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			httpHits.Add(1)
			cloned := req.Clone(req.Context())
			cloned.Header.Set("X-Proxy-Probe", "importer-ok")
			return http.DefaultTransport.RoundTrip(cloned)
		}),
	}

	resolved, err := ResolveSourceWithOptions(
		context.Background(),
		corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_MARKETPLACE_URL,
		srv.URL+"/marketplace.json",
		"",
		t.TempDir(),
		FetchOptions{HTTPClient: customClient},
	)
	if err != nil {
		t.Fatalf("ResolveSourceWithOptions(MARKETPLACE_URL) failed: %v", err)
	}
	if resolved.Cleanup != nil {
		defer resolved.Cleanup()
	}
	if httpHits.Load() != 1 || resolved.MarketplaceName != "demo-mkt" || resolved.Catalog == nil || len(resolved.Catalog.Entries) != 1 {
		t.Fatalf("unexpected marketplace resolve result: hits=%d resolved=%+v", httpHits.Load(), resolved)
	}

	// 2. GIT_REPO 浅克隆必须向 git 子进程透传 FetchOptions.GitEnv（以本地伪 HTTP 代理观测 git-upload-pack 探针）。
	var gitProxyHits atomic.Int32
	var seenGitURL atomic.Value
	gitProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gitProxyHits.Add(1)
		seenGitURL.Store(r.URL.String())
		http.Error(w, "proxy-observed", http.StatusBadGateway)
	}))
	defer gitProxy.Close()

	gitEnv := append(os.Environ(),
		"HTTP_PROXY="+gitProxy.URL,
		"http_proxy="+gitProxy.URL,
		"NO_PROXY=localhost,127.0.0.1",
		"no_proxy=localhost,127.0.0.1",
	)
	_, err = ResolveSourceWithOptions(
		context.Background(),
		corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_GIT_REPO,
		"http://git-proxy-test.example.com/demo/repo.git",
		"",
		t.TempDir(),
		FetchOptions{GitEnv: gitEnv},
	)
	if err == nil {
		t.Fatal("expected git clone against 502 mock proxy to fail")
	}
	if gitProxyHits.Load() == 0 {
		t.Fatalf("expected git clone to route through FetchOptions.GitEnv proxy, got 0 hits (err=%v)", err)
	}
	if got, _ := seenGitURL.Load().(string); !strings.Contains(got, "git-proxy-test.example.com") {
		t.Fatalf("expected mock proxy to receive target git url, got %q", got)
	}
}
