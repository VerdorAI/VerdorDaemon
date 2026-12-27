package config

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func assertProxyAuthReenterRequired(t *testing.T, err error, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected PROXY_AUTH_REENTER_REQUIRED error, got nil", label)
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.InvalidArgument {
		t.Fatalf("%s: expected InvalidArgument status, got %v", label, err)
	}
	for _, d := range st.Details() {
		if ei, ok := d.(*errdetails.ErrorInfo); ok && ei.GetReason() == string(contracts.ReasonProxyAuthReenterRequired) {
			return
		}
	}
	t.Fatalf("%s: expected ErrorInfo reason PROXY_AUTH_REENTER_REQUIRED, got %v", label, st.Details())
}

func TestNetworkProxy_NonManualRebindCrossHostAndGhostDeadlockBlocked(t *testing.T) {
	ctx := contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)
	tmp := t.TempDir()
	mgr, err := NewManager(WithHomeDir(tmp))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	pm := netproxy.NewManager(ctx, nil, nil)
	defer func() { _ = pm.Close() }()
	h := NewConfigServiceHandler(mgr, nil)
	h.SetNetworkProxyManager(pm)

	// 1. 初始保存 manual(corp, secret)。
	if _, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeManual),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "corp.example.com",
				Port:     7890,
			},
			Username: strPtr("alice"),
			Password: strPtr("corp-secret-pwd"),
		},
	}); err != nil {
		t.Fatalf("initial manual proxy save failed: %v", err)
	}

	// 2. 复现跨主机窃密链：在 system 模式下篡改 unified 为 evil 并携带 username -> 必须拦截！
	_, err = h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeSystem),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "evil.example.com",
				Port:     7890,
			},
			Username: strPtr("alice"),
		},
	})
	assertProxyAuthReenterRequired(t, err, "system mode host rebind with username")

	// 3. 在 direct 模式下篡改 unified 为 evil（不带 username，防 UI 幽灵死锁） -> 必须拦截！
	_, err = h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeDirect),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "evil.example.com",
				Port:     7890,
			},
		},
	})
	assertProxyAuthReenterRequired(t, err, "direct mode host change without username")

	// 4. 在 system 模式下清空 unified 端点而不 clear_auth -> 必须拦截，杜绝孤儿凭据！
	_, err = h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode:    strPtr(contracts.ProxyModeSystem),
			Unified: &corev1.ProxyEndpoint{Protocol: contracts.ProxyProtocolHTTP, Host: "", Port: 0},
		},
	})
	assertProxyAuthReenterRequired(t, err, "system mode clear unified without clear_auth")

	// 5. 在 system 模式下切到 use_per_protocol=true 且三路端点全空（endpointKey==""） -> 必须拦截！
	_, err = h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode:           strPtr(contracts.ProxyModeSystem),
			UsePerProtocol: npBoolPtr(true),
		},
	})
	assertProxyAuthReenterRequired(t, err, "system mode empty per-protocol without clear_auth")

	// 校验 auth.json 与 settings.json 均未被污染。
	authCfg, err := mgr.Auth(ctx)
	if err != nil || authCfg.Proxy == nil || authCfg.Proxy.EndpointKey != "unified|http://corp.example.com:7890" {
		t.Fatalf("auth.json must stay bound to corp endpoint, got %+v err=%v", authCfg.Proxy, err)
	}
	settingsCfg, err := mgr.Settings(ctx)
	if err != nil || settingsCfg.NetworkProxy == nil || settingsCfg.NetworkProxy.Unified.Host != "corp.example.com" {
		t.Fatalf("settings.json must remain untouched on rejected patches, got %+v err=%v", settingsCfg.NetworkProxy, err)
	}

	// 6. 仅切换 mode=system 而不改端点 -> 允许保存并完整保留原端点绑定与密码。
	respSys, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeSystem),
		},
	})
	if err != nil {
		t.Fatalf("mode-only switch to system failed: %v", err)
	}
	if !respSys.GetSummary().GetNetworkProxy().GetAuthConfigured() {
		t.Fatal("expected auth_configured=true preserved when switching to system without endpoint change")
	}
}

func TestNetworkProxy_LegacyEmptyEndpointKeyLockedAndSolidified(t *testing.T) {
	ctx := contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)
	tmp := t.TempDir()
	mgr, err := NewManager(WithHomeDir(tmp))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	pm := netproxy.NewManager(ctx, nil, nil)
	defer func() { _ = pm.Close() }()
	h := NewConfigServiceHandler(mgr, nil)
	h.SetNetworkProxyManager(pm)

	// 手工构造旧版空 endpoint_key 的 auth.json 与对应 settings.json。
	settingsBytes, _ := json.Marshal(contracts.SettingsConfig{
		NetworkProxy: &contracts.NetworkProxyConfig{
			Mode: contracts.ProxyModeManual,
			Unified: &contracts.ProxyEndpointConfig{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "corp.example.com",
				Port:     7890,
			},
		},
	})
	if err := os.WriteFile(mgr.Paths().SettingsFile, settingsBytes, 0o600); err != nil {
		t.Fatalf("write settings.json: %v", err)
	}
	authBytes, _ := json.Marshal(contracts.AuthConfig{
		Proxy: &contracts.ProxyAuthConfig{
			EndpointKey: "",
			Username:    "legacy-user",
			Password:    "legacy-secret",
		},
	})
	if err := os.WriteFile(mgr.Paths().AuthFile, authBytes, 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}

	// 1. 运行期快照与摘要绝不信任空 endpoint_key 的未绑定凭据。
	stCfg, _ := mgr.Settings(ctx)
	auCfg, _ := mgr.Auth(ctx)
	snap := netproxy.ResolveConfigSnapshot(1, stCfg.NetworkProxy, auCfg.Proxy, netproxy.DetectedSystemProxy{})
	if snap.HasAuth {
		t.Fatal("ResolveConfigSnapshot must refuse legacy auth with empty endpoint_key")
	}
	if sum := pm.Summary(stCfg.NetworkProxy, auCfg.Proxy); sum.GetAuthConfigured() {
		t.Fatal("Summary must report auth_configured=false for unbound empty endpoint_key")
	}

	// 2. 尝试改端点（无论 manual 或 system 模式） -> 必须以 oldEndpointKey 锁定并拦截！
	_, err = h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeManual),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "evil.example.com",
				Port:     7890,
			},
		},
	})
	assertProxyAuthReenterRequired(t, err, "legacy empty endpoint_key + endpoint change")

	// 3. 不改端点保存其他开关 -> 允许保存并自动将旧空 endpoint_key 固化为 corp 端点签名键。
	resp, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			BypassPrivateRanges: npBoolPtr(false),
		},
	})
	if err != nil {
		t.Fatalf("non-endpoint update with legacy empty endpoint_key failed: %v", err)
	}
	auAfter, err := mgr.Auth(ctx)
	if err != nil || auAfter.Proxy == nil || auAfter.Proxy.EndpointKey != "unified|http://corp.example.com:7890" {
		t.Fatalf("expected legacy empty endpoint_key solidified on save, got %+v err=%v", auAfter.Proxy, err)
	}
	if !resp.GetSummary().GetNetworkProxy().GetAuthConfigured() {
		t.Fatal("expected auth_configured=true after solidifying endpoint_key")
	}
}

func TestBuildProxyEndpointKey_IPv6BracketsAndEmptyPerProtocol(t *testing.T) {
	perEmpty := &contracts.NetworkProxyConfig{
		UsePerProtocol: npBoolPtr(true),
	}
	if got := contracts.BuildProxyEndpointKey(perEmpty); got != "" {
		t.Fatalf("expected empty endpoint key for empty per-protocol config, got %q", got)
	}

	v6Bracket := &contracts.NetworkProxyConfig{
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "[2001:DB8::1]",
			Port:     8080,
		},
	}
	v6Bare := &contracts.NetworkProxyConfig{
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "2001:db8::1",
			Port:     8080,
		},
	}
	k1 := contracts.BuildProxyEndpointKey(v6Bracket)
	k2 := contracts.BuildProxyEndpointKey(v6Bare)
	if k1 != "unified|http://2001:db8::1:8080" || k1 != k2 {
		t.Fatalf("IPv6 bracket stripping mismatch: bracket=%q bare=%q", k1, k2)
	}
}
