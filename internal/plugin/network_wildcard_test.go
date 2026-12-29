package plugin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestValidateAndMatchNetworkWildcardPermissions(t *testing.T) {
	t.Parallel()

	validPerms := []string{
		"network:api.github.com",
		"network:*.actions.githubusercontent.com",
		"network:*.blob.core.windows.net",
		"network:*.sub-1.example.co.uk",
	}
	for _, perm := range validPerms {
		if err := ValidateNetworkPermission(perm); err != nil {
			t.Fatalf("expected valid network permission %q, got err=%v", perm, err)
		}
	}

	invalidPerms := []string{
		"network:",
		"network:*",
		"network:*.",
		"network:*.com",
		"network:*.localhost",
		"network:a.*.example.com",
		"network:*.127.0.0.1",
		"network:*.-bad.example.com",
		"network:*.example.com/path",
		"network:*.example.com:443",
		"network:*.123.456",
	}
	for _, perm := range invalidPerms {
		if err := ValidateNetworkPermission(perm); err == nil {
			t.Fatalf("expected invalid network permission %q to fail validation", perm)
		}
	}

	matchCases := []struct {
		perm string
		host string
		want bool
	}{
		{"network:*.actions.githubusercontent.com", "pipelinesghubeus26.actions.githubusercontent.com", true},
		{"network:*.actions.githubusercontent.com", "a.b.actions.githubusercontent.com", true},
		{"network:*.actions.githubusercontent.com", "PIPELINES1.ACTIONS.GITHUBUSERCONTENT.COM.", true},
		// 严禁匹配裸后缀本身或伪造后缀
		{"network:*.actions.githubusercontent.com", "actions.githubusercontent.com", false},
		{"network:*.actions.githubusercontent.com", "evilactions.githubusercontent.com", false},
		{"network:*.actions.githubusercontent.com", "actions.githubusercontent.com.evil.org", false},
		// 精确匹配依然有效
		{"network:api.github.com", "api.github.com", true},
		{"network:api.github.com", "sub.api.github.com", false},
	}
	for _, tc := range matchCases {
		got := MatchNetworkHostPermission(tc.perm, tc.host)
		if got != tc.want {
			t.Fatalf("MatchNetworkHostPermission(%q, %q) = %v, want %v", tc.perm, tc.host, got, tc.want)
		}
	}
}

func TestHttpFetchWildcardSubdomainRedirectAllowsActionsLogAndBlocksEvil(t *testing.T) {
	t.Parallel()

	var (
		mu              sync.Mutex
		leakedAuth      string
		evilRedirectHit atomic.Int32
	)
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Host {
		case "api.github.com":
			switch r.URL.Path {
			case "/repos/org/repo/actions/jobs/42/logs":
				w.Header().Set("Location", "http://pipelinesghubeus26.actions.githubusercontent.com/dl/job-42.txt?sig=ok")
				w.WriteHeader(http.StatusFound)
			case "/repos/org/repo/actions/jobs/99/logs":
				w.Header().Set("Location", "http://evilactions.githubusercontent.com/steal")
				w.WriteHeader(http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		case "pipelinesghubeus26.actions.githubusercontent.com":
			mu.Lock()
			leakedAuth = r.Header.Get("Authorization")
			mu.Unlock()
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("2026-04-19T10:00:00Z ##[group]Run tests\nPASS\n##[endgroup]\n"))
		case "evilactions.githubusercontent.com":
			evilRedirectHit.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("should-never-reach"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer proxySrv.Close()

	mgr := newTestManualProxyMgr(t, proxySrv, nil)
	resolver := staticPluginResolver{
		"api.github.com":                                   {netip.MustParseAddr("140.82.121.6")},
		"pipelinesghubeus26.actions.githubusercontent.com": {netip.MustParseAddr("13.107.42.16")},
		"evilactions.githubusercontent.com":                {netip.MustParseAddr("93.184.216.34")},
	}
	hub := NewHostCallbackHub(nil, nil, WithCallbackSSRFResolverForTest(resolver))
	hub.SetNetworkProxy(mgr)

	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-github-wildcard-test",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostHTTP}},
		Permissions: []string{
			"network:api.github.com",
			"network:*.actions.githubusercontent.com",
		},
	}
	if err := ValidateManifest(manifest, true); err != nil {
		t.Fatalf("ValidateManifest wildcard failed: %v", err)
	}
	auth := &PluginSessionAuth{
		PluginID:           manifest.ID,
		DataDir:            t.TempDir(),
		Manifest:           manifest,
		GrantedPermissions: manifest.Permissions,
	}

	// 1. 允许 302 跳转至匹配 `*.actions.githubusercontent.com` 的分片日志存储域名，并剥离 Authorization。
	resp, err := hub.HttpFetchForAuth(context.Background(), auth, &pluginv1.HttpFetchRequest{
		Url: "http://api.github.com/repos/org/repo/actions/jobs/42/logs",
		Headers: map[string]string{
			"Authorization": "Bearer secret-gh-token",
		},
	})
	if err != nil {
		t.Fatalf("expected wildcard redirect allowed, got err=%v", err)
	}
	if resp.GetStatusCode() != http.StatusOK || string(resp.GetBody()) == "" {
		t.Fatalf("expected 200 log body, got code=%d body=%q", resp.GetStatusCode(), string(resp.GetBody()))
	}
	mu.Lock()
	gotAuth := leakedAuth
	mu.Unlock()
	if gotAuth != "" {
		t.Fatalf("cross-origin wildcard redirect leaked Authorization header: %q", gotAuth)
	}

	// 2. 伪造同后缀但不含点边界的域名 `evilactions.githubusercontent.com` 必须拦截，目标零触达。
	_, err = hub.HttpFetchForAuth(context.Background(), auth, &pluginv1.HttpFetchRequest{
		Url: "http://api.github.com/repos/org/repo/actions/jobs/99/logs",
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for spoofed suffix redirect, got %v", err)
	}
	if evilRedirectHit.Load() != 0 {
		t.Fatalf("spoofed suffix host must receive 0 requests, got %d", evilRedirectHit.Load())
	}
}
