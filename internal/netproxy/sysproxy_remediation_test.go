package netproxy

import (
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestSystemMode_PreservesInitialEnvAuthInMemoryAndRedactsProto(t *testing.T) {
	var seenProxyAuth atomic.Value
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenProxyAuth.Store(r.Header.Get("Proxy-Authorization"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("env-auth-ok"))
	}))
	defer proxySrv.Close()

	pu, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	portNum, _ := strconv.Atoi(pu.Port())

	detected := DetectFromInitialEnv(InitialEnvSnapshot{
		HTTPProxy:  "http://corpuser:CorpEnvSecret!@" + pu.Host,
		HTTPSProxy: "http://corpuser:CorpEnvSecret!@" + pu.Host,
		NoProxy:    "*.corp.local",
	}, time.Now())

	if !detected.Active || detected.Source != "env" {
		t.Fatalf("expected active env detection, got %+v", detected)
	}
	if detected.HTTP == nil || detected.HTTP.Port != uint16(portNum) {
		t.Fatalf("unexpected detected HTTP endpoint: %+v", detected.HTTP)
	}

	// Proto 摘要严禁出现任何凭据明文。
	protoSnap := detected.ToProto()
	if strings.Contains(protoSnap.String(), "CorpEnvSecret!") || strings.Contains(protoSnap.String(), "corpuser") {
		t.Fatalf("DetectedSystemProxy.ToProto leaked env credentials: %s", protoSnap.String())
	}

	// system 模式解析快照必须透传内存态凭据，并自动激活 LocalProxyBridge 需求。
	snap := ResolveConfigSnapshot(1, &contracts.NetworkProxyConfig{
		Mode:                contracts.ProxyModeSystem,
		BypassPrivateRanges: boolPtrNP(false),
	}, nil, detected)
	if !snap.HasAuth || snap.Username != "corpuser" || snap.Password != "CorpEnvSecret!" {
		t.Fatalf("expected system mode to preserve env auth in memory, got hasAuth=%v user=%q", snap.HasAuth, snap.Username)
	}
	if !snap.NeedsLocalBridge() {
		t.Fatal("expected authenticated env proxy in system mode to require LocalProxyBridge")
	}

	// DynamicTransport 经 system 模式发出请求必须携带 Proxy-Authorization。
	mgr := &Manager{}
	mgr.snapshot.Store(snap)
	cli := mgr.HTTPClient(ProfileApp, 3*time.Second)
	resp, err := cli.Get("http://public.example.test/hello")
	if err != nil {
		t.Fatalf("GET via authenticated env system proxy failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "env-auth-ok" {
		t.Fatalf("unexpected body %q", string(body))
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("corpuser:CorpEnvSecret!"))
	if got, _ := seenProxyAuth.Load().(string); got != wantAuth {
		t.Fatalf("expected Proxy-Authorization %q, got %q", wantAuth, got)
	}
}

func TestIPv6ZoneID_BlockedBySSRFAndMatchedByBypass(t *testing.T) {
	// Go netip.Prefix.Contains 对带 Zone ID 的 IPv6 返回 false，必须统一 WithZone("") 剥离后匹配。
	for _, raw := range []string{
		"fe80::1%en0",
		"64:ff9b::1%en0",
		"64:ff9b:1::1%eth0",
		"::1%lo0",
		"2001:db8::42%en0",
	} {
		addr := netip.MustParseAddr(raw)
		if !IsBlockedIP(addr) {
			t.Fatalf("expected IsBlockedIP(%q) == true", raw)
		}
	}

	mPriv := NewBypassMatcher(true, nil)
	for _, host := range []string{
		"fe80::1%en0",
		"[fe80::1%en0]:443",
		"[::1%lo0]:8080",
	} {
		if !mPriv.ShouldBypass(host) {
			t.Fatalf("expected BypassMatcher(private=true) to bypass %q", host)
		}
	}

	mCIDR := NewBypassMatcher(false, []string{"64:ff9b::/96", "fe80::1%en0"})
	if !mCIDR.ShouldBypass("[64:ff9b::1%en0]:443") {
		t.Fatal("expected zoned IPv6 address to match CIDR prefix in BypassMatcher")
	}
	if !mCIDR.ShouldBypass("fe80::1") {
		t.Fatal("expected normalized zoned IPv6 exact entry to match bare IPv6")
	}
}

func TestLinuxSystemProxyParsers_GSettingsIgnoreHostsAndKDESpacePort(t *testing.T) {
	// 1. GNOME GVariant ignore-hosts 数组解析。
	hosts := ParseGSettingsIgnoreHosts(`['localhost', '127.0.0.0/8', '::1', '*.corp.internal', '192.168.0.0/16']`)
	wantHosts := []string{"localhost", "127.0.0.0/8", "::1", ".corp.internal", "192.168.0.0/16"}
	if len(hosts) != len(wantHosts) {
		t.Fatalf("ParseGSettingsIgnoreHosts len=%d want=%d (%v)", len(hosts), len(wantHosts), hosts)
	}
	for i := range wantHosts {
		if hosts[i] != wantHosts[i] {
			t.Fatalf("ignore-hosts[%d] = %q, want %q", i, hosts[i], wantHosts[i])
		}
	}
	if empty := ParseGSettingsIgnoreHosts("@as []"); len(empty) != 0 {
		t.Fatalf("expected @as [] parsed as empty, got %v", empty)
	}

	// 2. KDE kioslaverc 空格端口格式（IPv4/域名/裸 IPv6）与 NoProxyFor。
	kdeManual := `
[Other Section]
httpProxy=http://should-ignore:9999

[Proxy Settings][$i]
ProxyType=1
httpProxy=http://127.0.0.1 7890
httpsProxy=http://proxy.corp.local 8443
socksProxy=socks://::1 1080
NoProxyFor=localhost,*.corp.internal;10.0.0.0/8
ReversedException=false
`
	snap := ParseKDEProxyConfig(kdeManual)
	if !snap.Active || snap.Source != "linux_kde" {
		t.Fatalf("expected active linux_kde snapshot, got %+v", snap)
	}
	if snap.HTTP.RedactedURL() != "http://127.0.0.1:7890" {
		t.Fatalf("KDE httpProxy = %q, want http://127.0.0.1:7890", snap.HTTP.RedactedURL())
	}
	if snap.HTTPS.RedactedURL() != "http://proxy.corp.local:8443" {
		t.Fatalf("KDE httpsProxy = %q, want http://proxy.corp.local:8443", snap.HTTPS.RedactedURL())
	}
	if snap.SOCKS5.RedactedURL() != "socks5://[::1]:1080" {
		t.Fatalf("KDE socksProxy = %q, want socks5://[::1]:1080", snap.SOCKS5.RedactedURL())
	}
	joinedBypass := strings.Join(snap.BypassEntries, ",")
	if joinedBypass != "localhost,.corp.internal,10.0.0.0/8" {
		t.Fatalf("KDE NoProxyFor = %q, want localhost,.corp.internal,10.0.0.0/8", joinedBypass)
	}

	// 3. ReversedException=true 时不将 NoProxyFor 误当作绕过名单。
	kdeReversed := `
[Proxy Settings]
ProxyType=1
httpProxy=http://127.0.0.1 7890
NoProxyFor=only-proxied.example.com
ReversedException=true
`
	revSnap := ParseKDEProxyConfig(kdeReversed)
	if !revSnap.Active || len(revSnap.BypassEntries) != 0 {
		t.Fatalf("expected ReversedException=true to omit BypassEntries, got %+v", revSnap)
	}
}

func boolPtrNP(v bool) *bool { return &v }
