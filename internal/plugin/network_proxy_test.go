package plugin

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type staticPluginResolver map[string][]netip.Addr

func (r staticPluginResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if ips, ok := r[strings.ToLower(host)]; ok {
		return ips, nil
	}
	return nil, errors.New("nxdomain")
}

func newTestManualProxyMgr(t *testing.T, proxySrv *httptest.Server, auth *contracts.ProxyAuthConfig) *netproxy.Manager {
	t.Helper()
	u, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("parse proxy port: %v", err)
	}
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(port),
		},
	}, auth)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func TestHostHTTP_LocalProxySuccessSplitHorizonAndPreRedirectGuards(t *testing.T) {
	var (
		mu             sync.Mutex
		seenHosts      []string
		seenEvilHits   atomic.Int32
		seenBAuthHdr   string
		seenBCookieHdr string
		seenBProxyHdr  string
	)
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := strings.ToLower(r.URL.Hostname())
		mu.Lock()
		seenHosts = append(seenHosts, host+r.URL.Path)
		mu.Unlock()

		switch host {
		case "api.example.com":
			switch r.URL.Path {
			case "/ok":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("proxied-api-ok"))
			case "/redir-evil":
				http.Redirect(w, r, "http://evil.example.com/steal", http.StatusFound)
			case "/redir-allowed":
				http.Redirect(w, r, "http://other.example.com/landing", http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		case "evil.example.com":
			seenEvilHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("should-never-be-reached"))
		case "other.example.com":
			mu.Lock()
			seenBAuthHdr = r.Header.Get("Authorization")
			seenBCookieHdr = r.Header.Get("Cookie")
			seenBProxyHdr = r.Header.Get("Proxy-Authorization")
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("landed-on-other"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer proxySrv.Close()

	mgr := newTestManualProxyMgr(t, proxySrv, nil)
	res := staticPluginResolver{
		"api.example.com":   {netip.MustParseAddr("93.184.216.34")},
		"other.example.com": {netip.MustParseAddr("93.184.216.35")},
		"evil.example.com":  {netip.MustParseAddr("93.184.216.36")},
		"split.example.com": {netip.MustParseAddr("10.0.0.9")},
	}

	hub := NewHostCallbackHub(nil, nil, WithCallbackSSRFResolverForTest(res))
	hub.SetNetworkProxy(mgr)

	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "net-plugin",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostHTTP}},
		Permissions:   []string{"network:api.example.com", "network:other.example.com", "network:split.example.com"},
	}
	auth := &PluginSessionAuth{
		PluginID:           manifest.ID,
		DataDir:            t.TempDir(),
		Manifest:           manifest,
		GrantedPermissions: []string{"network:api.example.com", "network:other.example.com", "network:split.example.com"},
	}
	ctx := context.Background()

	// 1. 走本地 127.0.0.1 代理请求已授权公网域名必须成功（不再被旧版 DialContext 误杀）。
	resp, err := hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{
		Url: "http://api.example.com/ok",
	})
	if err != nil || resp.GetStatusCode() != 200 || string(resp.GetBody()) != "proxied-api-ok" {
		t.Fatalf("expected proxied host.http ok, got resp=%+v err=%v", resp, err)
	}

	// 2. P0-5 关键防线：重定向至未授权域名必须在 CheckRedirect 发出请求之前阻断，目标域零触达。
	_, err = hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{
		Url: "http://api.example.com/redir-evil",
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied on unauthorized redirect host, got %v", err)
	}
	if seenEvilHits.Load() != 0 {
		t.Fatalf("unauthorized redirect target must receive 0 requests, got %d", seenEvilHits.Load())
	}

	// 3. 跨源重定向至已授权另一域名时放行，但必须剥离 Authorization、Cookie 与 Proxy-Authorization。
	redirResp, err := hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{
		Url: "http://api.example.com/redir-allowed",
		Headers: map[string]string{
			"Authorization":       "Bearer top-secret",
			"Cookie":              "sid=abc",
			"Proxy-Authorization": "Basic leak",
		},
	})
	if err != nil || redirResp.GetStatusCode() != 200 || string(redirResp.GetBody()) != "landed-on-other" {
		t.Fatalf("expected authorized cross-origin redirect ok, got resp=%+v err=%v", redirResp, err)
	}
	mu.Lock()
	leakedAuth, leakedCookie, leakedProxy := seenBAuthHdr, seenBCookieHdr, seenBProxyHdr
	mu.Unlock()
	if leakedAuth != "" || leakedCookie != "" || leakedProxy != "" {
		t.Fatalf("cross-origin redirect leaked sensitive headers: auth=%q cookie=%q proxy=%q", leakedAuth, leakedCookie, leakedProxy)
	}

	// 4. Split-Horizon 内网解析域名即使在网络白名单中，也必须被双路径 SSRF 拦截。
	splitResp, splitErr := hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{
		Url: "http://split.example.com/secret",
	})
	if splitErr == nil && splitResp.GetStatusCode() != 0 {
		t.Fatalf("expected split-horizon request blocked, got resp=%+v", splitResp)
	}
	if splitErr == nil && !strings.Contains(splitResp.GetErrorMessage(), "blocked") {
		t.Fatalf("expected blocked ip error message, got %+v", splitResp)
	}
}

func TestGrpcPluginChildEnv_NetworkPermissionGateAndBridgeIsolation(t *testing.T) {
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer proxySrv.Close()

	u, _ := url.Parse(proxySrv.URL)
	port, _ := strconv.Atoi(u.Port())
	endpointKey := "unified|http://127.0.0.1:" + strconv.Itoa(port)
	mgr := newTestManualProxyMgr(t, proxySrv, &contracts.ProxyAuthConfig{
		EndpointKey: endpointKey,
		Username:    "corp-user",
		Password:    "super-secret-upstream-pw",
	})

	baseEnv := []string{
		"PATH=/usr/bin",
		"HTTP_PROXY=http://host-leak.local:8888",
		"https_proxy=http://host-leak.local:8888",
		"ALL_PROXY=socks5://host-leak.local:1080",
	}

	// 1. 零网络权限插件（即使 manifest 声明但未授权，或完全无 network:*）严禁收到代理或桥接凭据。
	noNetAuth := &PluginSessionAuth{
		PluginID: "offline-plugin",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "offline-plugin",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/p"},
			Permissions:   []string{"storage:own", "network:api.example.com"},
		},
		GrantedPermissions: []string{"storage:own"},
	}
	noNetEnv := envSliceToMap(buildGrpcPluginChildEnv(baseEnv, noNetAuth, mgr))
	for _, k := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		if v, ok := noNetEnv[k]; ok {
			t.Fatalf("non-network plugin must not receive %s (got %q)", k, v)
		}
	}
	if !strings.Contains(noNetEnv["NO_PROXY"], "127.0.0.1") || !strings.Contains(noNetEnv["NO_PROXY"], "localhost") {
		t.Fatalf("expected locked loopback NO_PROXY for non-network plugin, got %q", noNetEnv["NO_PROXY"])
	}
	if mgr.LocalBridgeActive() {
		t.Fatal("non-network plugin must not spin up LocalProxyBridge")
	}

	// 2. 授予 network:api.example.com 权限的插件按 ScopeApp 获发桥接地址，且绝不泄露上游明文密码。
	netAuth := &PluginSessionAuth{
		PluginID: "net-plugin",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "net-plugin",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/p"},
			Permissions:   []string{"network:api.example.com"},
		},
		GrantedPermissions: []string{"network:api.example.com"},
	}
	netEnv := envSliceToMap(buildGrpcPluginChildEnv(baseEnv, netAuth, mgr))
	httpProxy := netEnv["HTTP_PROXY"]
	if httpProxy == "" || !strings.Contains(httpProxy, "127.0.0.1:") || !strings.Contains(httpProxy, "vprx:") {
		t.Fatalf("expected LocalProxyBridge URL for network-authorized plugin, got %q", httpProxy)
	}
	if strings.Contains(httpProxy, "super-secret-upstream-pw") {
		t.Fatal("plugin child env must never contain raw upstream proxy password")
	}
	if !mgr.LocalBridgeActive() {
		t.Fatal("expected LocalProxyBridge active for auth proxy + network-authorized plugin")
	}
}

func TestBroker_SetNetworkProxyPropagatesToAllSurfaces(t *testing.T) {
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = mgr.Close() }()

	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
	})
	defer func() { _ = broker.Close() }()

	broker.SetNetworkProxy(mgr)
	if broker.currentNetworkProxy() != mgr {
		t.Fatal("expected broker proxyMgr updated")
	}
	if broker.GrpcSupervisor().currentNetworkProxy() != mgr {
		t.Fatal("expected GrpcSupervisor proxyMgr propagated")
	}
	opts := broker.importerFetchOptions()
	if opts.HTTPClient == nil || len(opts.GitEnv) == 0 {
		t.Fatalf("expected importerFetchOptions populated, got %+v", opts)
	}
	if svc := broker.marketService(); svc == nil {
		t.Fatal("expected marketService initialized")
	}

	broker.SetNetworkProxy(nil)
	if broker.currentNetworkProxy() != nil || broker.GrpcSupervisor().currentNetworkProxy() != nil {
		t.Fatal("expected SetNetworkProxy(nil) to clear proxy propagation")
	}
}

func envSliceToMap(env []string) map[string]string {
	out := make(map[string]string, len(env))
	for _, entry := range env {
		if k, v, ok := strings.Cut(entry, "="); ok {
			out[k] = v
		}
	}
	return out
}
