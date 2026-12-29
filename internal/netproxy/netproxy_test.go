package netproxy

import (
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBypassMatcher_LoopbackPrivateWildcardAndCIDR(t *testing.T) {
	m := NewBypassMatcher(true, []string{"*.corp.internal", "198.51.100.0/24", "api.partner.example"})

	for _, mustBypass := range []string{
		"localhost",
		"localhost:8080",
		"127.0.0.1",
		"127.0.0.99:9000",
		"[::1]:443",
		"10.1.2.3:80",
		"192.168.1.50",
		"100.64.12.34:7000",
		"git.corp.internal:443",
		"198.51.100.42:8443",
		"api.partner.example:443",
		"sub.api.partner.example:443",
	} {
		if !m.ShouldBypass(mustBypass) {
			t.Errorf("expected %q to bypass proxy", mustBypass)
		}
	}

	for _, mustProxy := range []string{
		"api.github.com:443",
		"verdor.dev:443",
		"8.8.8.8:443",
	} {
		if m.ShouldBypass(mustProxy) {
			t.Errorf("expected %q NOT to bypass proxy", mustProxy)
		}
	}

	// 关闭私网直连时：回环依然锁定直连，但私网段不再绕过。
	noPriv := NewBypassMatcher(false, nil)
	if !noPriv.ShouldBypass("127.0.0.1:11434") || !noPriv.ShouldBypass("localhost") || !noPriv.ShouldBypass("[::1]:80") {
		t.Fatal("loopback entries must always bypass even when bypassPrivate=false")
	}
	if noPriv.ShouldBypass("192.168.1.10:80") {
		t.Fatal("expected private IP not to bypass when bypassPrivate=false")
	}

	// NO_PROXY 必须将 "*.corp.internal" 规范化为 ".corp.internal" 并以锁定回环打头。
	noProxy := m.NoProxyValue()
	if !strings.HasPrefix(noProxy, "localhost,127.0.0.1,::1,[::1]") {
		t.Fatalf("expected locked loopback prefix in NO_PROXY, got %q", noProxy)
	}
	if !strings.Contains(noProxy, ".corp.internal") || strings.Contains(noProxy, "*.corp.internal") {
		t.Fatalf("expected wildcard normalized to .corp.internal, got %q", noProxy)
	}
}

func TestValidateBypassList_RejectsInvalidAndOverLimit(t *testing.T) {
	if _, err := ValidateBypassList([]string{"http://bad.example"}); err == nil {
		t.Fatal("expected scheme in bypass rule to be rejected")
	}
	if _, err := ValidateBypassList([]string{"user@bad.example"}); err == nil {
		t.Fatal("expected userinfo in bypass rule to be rejected")
	}
	tooMany := make([]string, contracts.MaxProxyBypassEntries+1)
	for i := range tooMany {
		tooMany[i] = "host.example"
	}
	if _, err := ValidateBypassList(tooMany); err == nil {
		t.Fatal("expected >128 bypass entries to be rejected")
	}
}

func TestSystemProxyParsers_MacOSWindowsAndInitialEnv(t *testing.T) {
	scutilSample := `<dictionary> {
  ExceptionsList : <array> {
    0 : *.local
    1 : 169.254/16
    2 : corp.internal
  }
  HTTPEnable : 1
  HTTPPort : 7890
  HTTPProxy : 127.0.0.1
  HTTPSEnable : 1
  HTTPSPort : 7890
  HTTPSProxy : 127.0.0.1
  ProxyAutoConfigEnable : 1
  ProxyAutoConfigURLString : http://user:secret@pac.corp.local/proxy.pac
  SOCKSEnable : 1
  SOCKSPort : 7891
  SOCKSProxy : 127.0.0.1
}`
	mac := ParseScutilProxyOutput(scutilSample)
	if !mac.Active || mac.Source != "macos_scutil" {
		t.Fatalf("unexpected macOS scutil result: %+v", mac)
	}
	if mac.HTTP.RedactedURL() != "http://127.0.0.1:7890" || mac.SOCKS5.RedactedURL() != "socks5://127.0.0.1:7891" {
		t.Fatalf("unexpected endpoints: http=%v socks=%v", mac.HTTP, mac.SOCKS5)
	}
	if !mac.PACDetected || strings.Contains(mac.PACURLRedacted, "secret") {
		t.Fatalf("expected PAC detected and redacted, got pac=%v url=%q", mac.PACDetected, mac.PACURLRedacted)
	}

	win := ParseWindowsProxyValues(1, "http=127.0.0.1:8080;https=127.0.0.1:8443;socks=127.0.0.1:1080", "*.corp.local;<local>", "")
	if !win.Active || win.Source != "windows_registry" {
		t.Fatalf("unexpected windows registry result: %+v", win)
	}
	if win.HTTP.RedactedURL() != "http://127.0.0.1:8080" || win.HTTPS.RedactedURL() != "http://127.0.0.1:8443" || win.SOCKS5.RedactedURL() != "socks5://127.0.0.1:1080" {
		t.Fatalf("unexpected win endpoints: %+v", win)
	}

	envSnap := DetectFromInitialEnv(InitialEnvSnapshot{
		HTTPSProxy: "http://10.0.0.2:3128",
		AllProxy:   "socks5://10.0.0.2:1080",
		NoProxy:    "*.internal,10.0.0.0/8",
	}, time.Now())
	if !envSnap.Active || envSnap.Source != "env" || envSnap.HTTPS.RedactedURL() != "http://10.0.0.2:3128" || envSnap.SOCKS5.RedactedURL() != "socks5://10.0.0.2:1080" {
		t.Fatalf("unexpected env snap: %+v", envSnap)
	}
}

func TestFinalizeChildEnv_CaseShadowingLoopbackAndWindows(t *testing.T) {
	// 场景：底层有小写 https_proxy=http://old:1，上层单引擎覆写大写 HTTPS_PROXY=http://new:2，且用户覆写 NO_PROXY 漏了 127.0.0.1。
	in := []string{
		"PATH=/usr/bin",
		"HTTP_PROXY=http://old:1",
		"http_proxy=http://old:1",
		"HTTPS_PROXY=http://old:1",
		"https_proxy=http://old:1",
		"NO_PROXY=localhost,127.0.0.1",
		"HTTPS_PROXY=http://new:2",
		"NO_PROXY=*.custom.internal",
	}

	unixOut := envToMap(finalizeChildEnvForOS(in, false))
	if unixOut["HTTPS_PROXY"] != "http://new:2" || unixOut["https_proxy"] != "http://new:2" {
		t.Fatalf("expected Unix case pair aligned to http://new:2, got upper=%q lower=%q", unixOut["HTTPS_PROXY"], unixOut["https_proxy"])
	}
	if !strings.Contains(unixOut["NO_PROXY"], "127.0.0.1") || !strings.Contains(unixOut["NO_PROXY"], "localhost") || !strings.Contains(unixOut["NO_PROXY"], ".custom.internal") {
		t.Fatalf("expected loopback union and wildcard normalization in NO_PROXY, got %q", unixOut["NO_PROXY"])
	}
	if unixOut["no_proxy"] != unixOut["NO_PROXY"] {
		t.Fatalf("expected no_proxy aligned with NO_PROXY, got %q vs %q", unixOut["no_proxy"], unixOut["NO_PROXY"])
	}

	// Windows：禁止出现重复小写代理键。
	winOut := finalizeChildEnvForOS(in, true)
	for _, entry := range winOut {
		k, _, _ := strings.Cut(entry, "=")
		if k == "http_proxy" || k == "https_proxy" || k == "all_proxy" || k == "no_proxy" {
			t.Fatalf("Windows env must not contain duplicate lowercase proxy key %q", k)
		}
	}
}

func TestApplyProcessEnv_DirectModeStripsInheritedProxy(t *testing.T) {
	snap := ResolveConfigSnapshot(1, &contracts.NetworkProxyConfig{Mode: contracts.ProxyModeDirect}, nil, DetectedSystemProxy{})
	base := []string{
		"PATH=/usr/bin",
		"HTTP_PROXY=http://corp-proxy:8080",
		"https_proxy=http://corp-proxy:8080",
		"ALL_PROXY=socks5://corp-proxy:1080",
	}
	got := envToMap(applyProcessEnvForSnapshot(base, snap, ScopeHarness, nil))
	for _, k := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		if _, exists := got[k]; exists {
			t.Fatalf("direct mode must strip %s, got %q", k, got[k])
		}
	}
	if !strings.Contains(got["NO_PROXY"], "127.0.0.1") {
		t.Fatalf("expected loopback NO_PROXY retained in direct mode, got %q", got["NO_PROXY"])
	}
}

func TestValidatePublicWebURLAllowsPSLPrivatePublicHostsAndBlocksIntranet(t *testing.T) {
	t.Parallel()

	allowed := []string{
		"https://avatars.githubusercontent.com/u/1?v=4",
		"https://pipelinesghubeus26.actions.githubusercontent.com/dl/log.txt",
		"https://productionresultssa12.blob.core.windows.net/logs/1",
		"https://docs.pages.dev/index.html",
		"https://api.github.com/repos/VerdorAI/VerdorDaemon",
	}
	for _, raw := range allowed {
		if _, err := ValidatePublicWebURL(raw, true); err != nil {
			t.Fatalf("ValidatePublicWebURL(%q) unexpectedly failed: %v", raw, err)
		}
	}

	blocked := []string{
		"https://service.internal/secret",
		"https://printer.local/admin",
		"https://api.corp/data",
		"https://svc.default.cluster/metrics",
		"http://127.0.0.1:8080/health",
	}
	for _, raw := range blocked {
		if _, err := ValidatePublicWebURL(raw, true); err == nil {
			t.Fatalf("ValidatePublicWebURL(%q) must be rejected", raw)
		}
	}
}

func envToMap(env []string) map[string]string {
	m := make(map[string]string, len(env))
	for _, e := range env {
		if k, v, ok := strings.Cut(e, "="); ok {
			m[k] = v
		}
	}
	return m
}
