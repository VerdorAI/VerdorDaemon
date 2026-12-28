package external

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

func boolPtr(v bool) *bool { return &v }

func newManualProxyMgrForTest(t *testing.T, host string, port uint16, applyHarnesses, applyTerminal bool) *netproxy.Manager {
	t.Helper()
	mgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     host,
			Port:     port,
		},
		BypassPrivateRanges: boolPtr(false),
		ApplyToHarnesses:    boolPtr(applyHarnesses),
		ApplyToTerminal:     boolPtr(applyTerminal),
	}, nil)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func envLookupExact(env []string, key string) (string, bool) {
	for _, kv := range env {
		k, v, ok := strings.Cut(kv, "=")
		if ok && k == key {
			return v, true
		}
	}
	return "", false
}

func clearAmbientProxyEnvForTest(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"HTTP_PROXY", "http_proxy",
		"HTTPS_PROXY", "https_proxy",
		"ALL_PROXY", "all_proxy",
		"NO_PROXY", "no_proxy",
		"NODE_USE_ENV_PROXY",
	} {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("unset %s: %v", key, err)
		}
	}
}

func assertLoopbackInNoProxy(t *testing.T, noProxy string) {
	t.Helper()
	for _, want := range []string{"localhost", "127.0.0.1", "::1", "[::1]"} {
		if !strings.Contains(noProxy, want) {
			t.Fatalf("NO_PROXY %q missing locked loopback entry %q", noProxy, want)
		}
	}
}

func TestExternalHarnessEnvLayering_CaseShadowingAndLoopbackProtection(t *testing.T) {
	clearAmbientProxyEnvForTest(t)
	t.Setenv("HTTP_PROXY", "http://ambient-host:1111")
	t.Setenv("https_proxy", "http://ambient-host:1111")
	t.Setenv("NO_PROXY", "ambient.local")

	proxyMgr := newManualProxyMgrForTest(t, "127.0.0.1", 7890, true, true)
	cfg := &contracts.HarnessConfigEntry{
		Enabled: true,
		Options: map[string]string{
			"env.HTTPS_PROXY": "http://127.0.0.1:8888", // 仅覆写大写
			"env.NO_PROXY":    "corp.internal",         // 试图覆盖回环 NO_PROXY
			"env.CUSTOM_OPT":  "from-cfg",
		},
	}
	opts := map[string]string{
		"env.CUSTOM_OPT": "from-opts",
	}
	acct := &contracts.ResolvedHarnessAccount{
		ProviderID: "codex",
		AccountID:  "acct_1",
		Env: map[string]string{
			"https_proxy": "http://127.0.0.1:9999", // 账号层以小写覆写大写配置
			"ACCT_TOKEN":  "acct-val",
		},
	}

	fakeBin := makeFakeExecutable(t, t.TempDir(), "codex")
	env := buildCodexProcessEnvWithProxy(proxyMgr, fakeBin, nil, acct, cfg, opts, nil)

	// 1. HTTP_PROXY 继承全局代理（未被上层覆盖）。
	if got, _ := envLookupExact(env, "HTTP_PROXY"); got != "http://127.0.0.1:7890" {
		t.Fatalf("HTTP_PROXY = %q, want http://127.0.0.1:7890", got)
	}
	// 2. HTTPS_PROXY 必须由最高优先级 account.Env 对齐大小写双键（非 Windows）或单大写键（Windows）。
	if got, _ := envLookupExact(env, "HTTPS_PROXY"); got != "http://127.0.0.1:9999" {
		t.Fatalf("HTTPS_PROXY = %q, want http://127.0.0.1:9999", got)
	}
	if runtime.GOOS != "windows" {
		if got, _ := envLookupExact(env, "https_proxy"); got != "http://127.0.0.1:9999" {
			t.Fatalf("https_proxy = %q, want http://127.0.0.1:9999 (case shadowing not fixed)", got)
		}
	} else {
		if _, exists := envLookupExact(env, "https_proxy"); exists {
			t.Fatalf("windows env must not retain lowercase https_proxy")
		}
	}
	// 3. NO_PROXY 必须保留用户条目同时无条件锁回环地址保护 verdor-mcp-bridge。
	noProxy, ok := envLookupExact(env, "NO_PROXY")
	if !ok {
		t.Fatalf("expected NO_PROXY to be set")
	}
	assertLoopbackInNoProxy(t, noProxy)
	if !strings.Contains(noProxy, "corp.internal") {
		t.Fatalf("NO_PROXY %q dropped user entry corp.internal", noProxy)
	}
	if got, _ := envLookupExact(env, "CUSTOM_OPT"); got != "from-opts" {
		t.Fatalf("CUSTOM_OPT = %q, want from-opts", got)
	}
	if got, _ := envLookupExact(env, "ACCT_TOKEN"); got != "acct-val" {
		t.Fatalf("ACCT_TOKEN = %q, want acct-val", got)
	}

	// 4. 仅 harness.Options 覆写大写 HTTPS_PROXY（无 account 覆写）时，同样不得被全局小写 https_proxy 遮蔽。
	envNoAcct := buildClaudeProcessEnvWithProxy(proxyMgr, fakeBin, nil, nil, cfg, nil, nil)
	if got, _ := envLookupExact(envNoAcct, "HTTPS_PROXY"); got != "http://127.0.0.1:8888" {
		t.Fatalf("claude HTTPS_PROXY = %q, want http://127.0.0.1:8888", got)
	}
	if runtime.GOOS != "windows" {
		if got, _ := envLookupExact(envNoAcct, "https_proxy"); got != "http://127.0.0.1:8888" {
			t.Fatalf("claude https_proxy = %q, want http://127.0.0.1:8888", got)
		}
	}

	// 5. Pi 驱动环境变量同样遵循分层与回环保护。
	piEnv, err := buildPiEnvWithProxy(proxyMgr, t.TempDir(), fakeBin, contracts.OpenSessionOptions{
		HarnessOptions: map[string]string{"env.NO_PROXY": "pi.internal"},
	}, cfg, nil, "default", false)
	if err != nil {
		t.Fatalf("buildPiEnvWithProxy failed: %v", err)
	}
	if got, _ := envLookupExact(piEnv, "HTTPS_PROXY"); got != "http://127.0.0.1:8888" {
		t.Fatalf("pi HTTPS_PROXY = %q, want http://127.0.0.1:8888", got)
	}
	piNoProxy, _ := envLookupExact(piEnv, "NO_PROXY")
	assertLoopbackInNoProxy(t, piNoProxy)
	if !strings.Contains(piNoProxy, "pi.internal") {
		t.Fatalf("pi NO_PROXY = %q, want pi.internal", piNoProxy)
	}
}

func TestExternalHarnessDirectAndDisabledHarnessScopeStripsAmbientProxy(t *testing.T) {
	clearAmbientProxyEnvForTest(t)
	t.Setenv("HTTP_PROXY", "http://ambient-leak:3128")
	t.Setenv("https_proxy", "http://ambient-leak:3128")

	directMgr := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = directMgr.Close() }()

	envDirect := buildProcessEnvWithProxy(directMgr, nil, nil)
	if _, exists := envLookupExact(envDirect, "HTTP_PROXY"); exists {
		t.Fatalf("direct mode leaked HTTP_PROXY")
	}
	if _, exists := envLookupExact(envDirect, "https_proxy"); exists {
		t.Fatalf("direct mode leaked https_proxy")
	}
	if noProxy, _ := envLookupExact(envDirect, "NO_PROXY"); noProxy != "" {
		assertLoopbackInNoProxy(t, noProxy)
	}

	// apply_to_harnesses=false 时外部引擎同样剥离宿主代理。
	harnessOffMgr := newManualProxyMgrForTest(t, "127.0.0.1", 7890, false, true)
	envOff := buildProcessEnvWithProxy(harnessOffMgr, nil, nil)
	if _, exists := envLookupExact(envOff, "HTTPS_PROXY"); exists {
		t.Fatalf("apply_to_harnesses=false leaked HTTPS_PROXY")
	}
	if _, exists := envLookupExact(envOff, "https_proxy"); exists {
		t.Fatalf("apply_to_harnesses=false leaked https_proxy")
	}

	// nil manager 完全空安全。
	envNil := buildProcessEnvWithProxy(nil, nil, nil)
	if got, _ := envLookupExact(envNil, "HTTP_PROXY"); got != "http://ambient-leak:3128" {
		t.Fatalf("nil proxy manager should preserve host env, got HTTP_PROXY=%q", got)
	}
	if got, _ := envLookupExact(envNil, "HTTPS_PROXY"); got != "http://ambient-leak:3128" {
		t.Fatalf("nil proxy manager should preserve host env, got HTTPS_PROXY=%q", got)
	}
}

func TestCodexBucketKeyEnvHashDistinguishesProxyEnv(t *testing.T) {
	clearAmbientProxyEnvForTest(t)
	bin := makeFakeExecutable(t, t.TempDir(), "codex")
	mgrA := newManualProxyMgrForTest(t, "127.0.0.1", 7890, true, true)
	mgrB := newManualProxyMgrForTest(t, "127.0.0.1", 7891, true, true)
	mgrDirect := netproxy.NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = mgrDirect.Close() }()

	envA := buildCodexProcessEnvWithProxy(mgrA, bin, nil, nil, nil, nil, nil)
	envB := buildCodexProcessEnvWithProxy(mgrB, bin, nil, nil, nil, nil, nil)
	envDirect := buildCodexProcessEnvWithProxy(mgrDirect, bin, nil, nil, nil, nil, nil)

	kA1 := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c", nil, "workspace-write", []string{"app-server", "--stdio"}, envA)
	kA2 := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c", nil, "workspace-write", []string{"app-server", "--stdio"}, envA)
	kB := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c", nil, "workspace-write", []string{"app-server", "--stdio"}, envB)
	kDirect := buildCodexBucketKey("default", bin, "verdor_managed", "/tmp/c", nil, "workspace-write", []string{"app-server", "--stdio"}, envDirect)

	if kA1.EnvHash == "" || kA1.EnvHash != kA2.EnvHash || kA1.Hash() != kA2.Hash() {
		t.Fatalf("identical proxy env should yield deterministic EnvHash and Hash")
	}
	if kA1.EnvHash == kB.EnvHash || kA1.Hash() == kB.Hash() {
		t.Fatalf("different proxy endpoints must produce distinct CodexBucketKey.EnvHash and Hash")
	}
	if kA1.EnvHash == kDirect.EnvHash || kA1.Hash() == kDirect.Hash() {
		t.Fatalf("manual vs direct proxy must produce distinct CodexBucketKey.EnvHash and Hash")
	}
}

func TestClaudeQuotaAndACPInstallerUseProfileHarnessProxy(t *testing.T) {
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		switch {
		case strings.Contains(r.URL.String(), "claude-usage"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"five_hour":{"utilization":25.0,"resets_at":"2026-12-31T00:00:00Z"}}`))
		case strings.Contains(r.URL.String(), "registry.json"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(acpRegistryDocument{
				Version: "1",
				Agents: []acpRegistryAgent{
					{ID: "gemini", Version: "1.2.3"},
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer proxySrv.Close()

	u, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	portNum, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatalf("parse proxy port: %v", err)
	}
	proxyMgr := newManualProxyMgrForTest(t, u.Hostname(), uint16(portNum), true, true)

	// 1. 验证 ClaudeCodeDriver.ProbeAccountQuota 走 ProfileHarness 代理。
	prevURL := claudeOAuthUsageURL
	prevKeychain := claudeKeychainReader
	claudeOAuthUsageURL = "http://claude-usage.example.test/api/oauth/usage"
	claudeKeychainReader = func(context.Context) ([]byte, error) { return nil, os.ErrNotExist }
	t.Cleanup(func() {
		claudeOAuthUsageURL = prevURL
		claudeKeychainReader = prevKeychain
	})

	claudeDrv := NewClaudeCodeDriver()
	claudeDrv.SetNetworkProxy(proxyMgr)
	acctDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(acctDir, ".credentials.json"), []byte(`{"claudeAiOauth":{"accessToken":"tok-test","subscriptionType":"pro"}}`), 0o600); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	snap, err := claudeDrv.ProbeAccountQuota(context.Background(), nil, &contracts.ResolvedHarnessAccount{
		ProviderID:  "claude-code",
		AccountID:   "acct_proxy",
		IsolatedDir: acctDir,
	}, harness.DriverDeps{})
	if err != nil {
		t.Fatalf("ProbeAccountQuota failed: %v", err)
	}
	if snap.GetFetchStatus() != corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK {
		t.Fatalf("expected QUOTA_FETCH_STATUS_OK via proxy, got %v (%s)", snap.GetFetchStatus(), snap.GetDiagnosticCode())
	}
	if proxyHits.Load() < 1 {
		t.Fatalf("expected ClaudeCodeDriver quota probe to route via ProfileHarness proxy")
	}

	// 2. 验证 ACPManagedInstaller.SetNetworkProxy 走 ProfileHarness 代理获取 Registry。
	beforeInstallerHits := proxyHits.Load()
	installer := NewACPManagedInstaller(ACPManagedInstallerOptions{
		DaemonDir:                t.TempDir(),
		RegistryURL:              "http://acp-cdn.example.test/registry.json",
		AllowInsecureHTTPForTest: true,
	})
	installer.SetNetworkProxy(proxyMgr)
	doc, err := installer.loadRegistryDoc(context.Background(), true)
	if err != nil {
		t.Fatalf("loadRegistryDoc via proxy failed: %v", err)
	}
	if entry, ok := doc.findByID("gemini"); !ok || entry.Version != "1.2.3" {
		t.Fatalf("unexpected registry entry via proxy: ok=%v entry=%+v", ok, entry)
	}
	if proxyHits.Load() <= beforeInstallerHits {
		t.Fatalf("expected ACPManagedInstaller to route registry request via ProfileHarness proxy")
	}

	// 3. 验证 ApplyRegistryNetworkProxy 与各驱动/协调器 nil-safe 注入。
	reg := harness.NewRegistry(harness.DriverDeps{}, NewAntigravityDriver(), NewPiDriver(), NewACPDriver())
	RegisterCuratedACPDriversWithProxy(reg, nil, proxyMgr)
	ApplyRegistryNetworkProxy(reg, proxyMgr)
	if agy, ok := reg.DriverByProviderID("antigravity"); !ok || agy.(*AntigravityDriver).networkProxy() != proxyMgr {
		t.Fatalf("ApplyRegistryNetworkProxy did not wire AntigravityDriver")
	}
	if pi, ok := reg.DriverByProviderID("pi"); !ok || pi.(*PiDriver).networkProxy() != proxyMgr {
		t.Fatalf("ApplyRegistryNetworkProxy did not wire PiDriver")
	}
	if gem, ok := reg.DriverByProviderID("gemini"); !ok || gem.(*ACPProfileDriver).networkProxy() != proxyMgr {
		t.Fatalf("RegisterCuratedACPDriversWithProxy did not wire ACPProfileDriver")
	}

	authCoord := NewACPAuthCoordinator(ACPAuthCoordinatorOptions{Registry: reg, NetworkProxy: proxyMgr})
	if authCoord.networkProxy() != proxyMgr {
		t.Fatalf("NewACPAuthCoordinator did not retain NetworkProxy")
	}
	authCoord.SetNetworkProxy(nil)
	if authCoord.networkProxy() != nil {
		t.Fatalf("SetNetworkProxy(nil) did not clear NetworkProxy")
	}
}
