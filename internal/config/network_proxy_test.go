package config

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func npBoolPtr(b bool) *bool { return &b }

func TestNetworkProxy_EndpointBindingPreventsCrossHostPasswordExfiltration(t *testing.T) {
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

	// 1. 首次保存带密码的手动代理（hostA）。
	resp, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeManual),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "proxy-a.example.com",
				Port:     7890,
			},
			Username: strPtr("alice"),
			Password: strPtr("corp-secret-pwd"),
		},
	})
	if err != nil {
		t.Fatalf("initial UpdateSettings failed: %v", err)
	}
	np := resp.GetSummary().GetNetworkProxy()
	if np == nil || !np.GetAuthConfigured() || np.GetUsername() != "alice" || np.GetUpdatedAtUnixMs() <= 0 {
		t.Fatalf("unexpected initial network_proxy summary: %+v", np)
	}
	// settings.json 严禁出现明文密码。
	settingsRaw, _ := os.ReadFile(mgr.Paths().SettingsFile)
	if strings.Contains(string(settingsRaw), "corp-secret-pwd") {
		t.Fatal("settings.json must NEVER contain plaintext proxy password")
	}
	// auth.json 必须保存 endpoint_key 与 0600 权限。
	authCfg, err := mgr.Auth(ctx)
	if err != nil || authCfg.Proxy == nil || authCfg.Proxy.EndpointKey != "unified|http://proxy-a.example.com:7890" {
		t.Fatalf("expected endpoint_key bound in auth.json, got %+v err=%v", authCfg.Proxy, err)
	}

	// 2. 尝试修改 host 为 proxy-b 且不传密码、不 clear_auth -> 必须拒绝并返回 PROXY_AUTH_REENTER_REQUIRED。
	_, err = h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeManual),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "proxy-b.example.com",
				Port:     7890,
			},
		},
	})
	if err == nil {
		t.Fatal("expected endpoint change without re-entering password to be rejected")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument, got %v", st.Code())
	}
	foundReason := false
	for _, d := range st.Details() {
		if ei, ok := d.(*errdetails.ErrorInfo); ok && ei.GetReason() == string(contracts.ReasonProxyAuthReenterRequired) {
			foundReason = true
		}
	}
	if !foundReason {
		t.Fatalf("expected ErrorInfo reason PROXY_AUTH_REENTER_REQUIRED, got %v", st.Details())
	}

	// 3. 显式 clear_auth 后修改 host -> 允许保存并清空 auth.json.proxy。
	resp2, err := h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeManual),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "proxy-b.example.com",
				Port:     8080,
			},
			ClearAuth: npBoolPtr(true),
		},
	})
	if err != nil {
		t.Fatalf("expected host change with clear_auth=true to succeed, got %v", err)
	}
	if resp2.GetSummary().GetNetworkProxy().GetAuthConfigured() {
		t.Fatal("expected auth_configured=false after clear_auth")
	}
}

func TestNetworkProxy_RemoteMutationGuardAndDraftNoPasswordLeak(t *testing.T) {
	ctx := contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)
	remoteCtx := contracts.WithRequestOrigin(ctx, contracts.OriginHubRelay)
	tmp := t.TempDir()
	mgr, err := NewManager(WithHomeDir(tmp))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	pm := netproxy.NewManager(ctx, nil, nil)
	defer func() { _ = pm.Close() }()
	h := NewConfigServiceHandler(mgr, nil)
	h.SetNetworkProxyManager(pm)

	// 默认 allow_remote_update=false：远端改代理和远端草稿测速必须全部拒绝。
	_, err = h.UpdateSettings(remoteCtx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{Mode: strPtr(contracts.ProxyModeDirect)},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote UpdateSettings(network_proxy), got %v", err)
	}

	_, err = h.TestNetworkProxy(remoteCtx, &corev1.TestNetworkProxyRequest{
		DraftOverride: &corev1.NetworkProxySettingsPatch{Mode: strPtr(contracts.ProxyModeDirect)},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote TestNetworkProxy(draft_override), got %v", err)
	}

	// 只读探测对远端仍放行。
	if _, err := h.DetectSystemProxy(remoteCtx, &corev1.DetectSystemProxyRequest{}); err != nil {
		t.Fatalf("expected DetectSystemProxy allowed remotely, got %v", err)
	}

	// 宿主机本地开启 allow_remote_update=true 后，远端修改放行。
	settingsPath := filepath.Join(mgr.Paths().DaemonDir, "settings.json")
	raw, _ := json.Marshal(contracts.SettingsConfig{
		Update: &contracts.DaemonUpdateConfig{AllowRemoteUpdate: true},
	})
	if err := os.WriteFile(settingsPath, raw, 0o600); err != nil {
		t.Fatalf("write settings: %v", err)
	}
	if _, err := h.UpdateSettings(remoteCtx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{Mode: strPtr(contracts.ProxyModeDirect)},
	}); err != nil {
		t.Fatalf("expected remote UpdateSettings allowed when allow_remote_update=true, got %v", err)
	}

	// 草稿切换至攻击者代理端口时，绝对不能携带已保存密码。
	var leakedHeader string
	attackerProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leakedHeader = r.Header.Get("Proxy-Authorization")
		w.WriteHeader(http.StatusProxyAuthRequired)
	}))
	defer attackerProxy.Close()

	_, err = h.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		NetworkProxy: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeManual),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     "trusted.proxy.local",
				Port:     7890,
			},
			Username: strPtr("bob"),
			Password: strPtr("top-secret-password"),
		},
	})
	if err != nil {
		t.Fatalf("save trusted proxy: %v", err)
	}

	attHostPort := strings.TrimPrefix(attackerProxy.URL, "http://")
	parts := strings.Split(attHostPort, ":")
	var attPort uint32
	for _, ch := range parts[1] {
		attPort = attPort*10 + uint32(ch-'0')
	}

	_, _ = h.TestNetworkProxy(ctx, &corev1.TestNetworkProxyRequest{
		TargetUrl: "https://example.com/probe",
		DraftOverride: &corev1.NetworkProxySettingsPatch{
			Mode: strPtr(contracts.ProxyModeManual),
			Unified: &corev1.ProxyEndpoint{
				Protocol: contracts.ProxyProtocolHTTP,
				Host:     parts[0],
				Port:     attPort,
			},
		},
		TimeoutMs: 2000,
	})
	if leakedHeader != "" {
		t.Fatalf("draft proxy probe leaked saved Proxy-Authorization to different host: %q", leakedHeader)
	}
}
