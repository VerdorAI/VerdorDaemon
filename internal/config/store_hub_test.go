package config

import (
	"context"
	"os"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubMultiHubRuntimeHook struct {
	states map[string]HubRelayRuntimeState
}

func (s *stubMultiHubRuntimeHook) ReloadHubRelay(_ context.Context) error { return nil }

func (s *stubMultiHubRuntimeHook) HubRelayState() (string, string) {
	return "stopped", ""
}

func (s *stubMultiHubRuntimeHook) HubRelayStates() map[string]HubRelayRuntimeState {
	return s.states
}

func TestConfigureHubRelayAndStatusRedaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tmpHome := t.TempDir()
	mgr, err := NewManager(WithHomeDir(tmpHome))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	handler := NewConfigServiceHandler(mgr, nil)

	// 1. 非法非回环 http 端点必须被拒绝。
	if _, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: "http://evil.example.com",
		RelayToken:  "vhub_secret_1234567890",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for non-loopback http://, got %v", err)
	}

	// 2. 写入有效 https:// 端点与 vhub_ 令牌后，settings.json / auth.json 0600 落盘且状态严格脱敏。
	secretToken := "vhub_1234567890abcdef_super_secret"
	resp, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: "https://verdor-hub.x-lf.com/",
		RelayToken:  secretToken,
	})
	if err != nil {
		t.Fatalf("SetHubRelayConfig failed: %v", err)
	}
	st := resp.GetStatus()
	if !st.GetConfigured() || st.GetHubEndpoint() != "https://verdor-hub.x-lf.com" {
		t.Fatalf("unexpected relay status: %+v", st)
	}
	if strings.Contains(st.GetTokenPrefix(), "super_secret") || !strings.HasPrefix(st.GetTokenPrefix(), "vhub_") {
		t.Fatalf("token prefix must be redacted and retain prefix, got %q", st.GetTokenPrefix())
	}

	info, statErr := os.Stat(mgr.Paths().AuthFile)
	if statErr != nil {
		t.Fatalf("stat auth.json: %v", statErr)
	}
	if runtime.GOOS != "windows" {
		if mode := info.Mode().Perm(); mode != 0o600 {
			t.Fatalf("auth.json perm expected 0600, got %#o", mode)
		}
	}

	// 3. --ephemeral 临时边车严禁绑定持久化中继。
	ephHandler := NewConfigServiceHandler(mgr, nil).WithHubRelayHook(nil, true)
	if _, err := ephHandler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: "https://verdor-hub.x-lf.com",
		RelayToken:  secretToken,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition in ephemeral mode, got %v", err)
	}

	// 4. clear=true 原子清空 hub.endpoint 与 relay.node_credential。
	cleared, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		Clear: true,
	})
	if err != nil {
		t.Fatalf("SetHubRelayConfig clear failed: %v", err)
	}
	if cleared.GetStatus().GetConfigured() || cleared.GetStatus().GetHubEndpoint() != "" || cleared.GetStatus().GetTokenPrefix() != "" || len(cleared.GetStatus().GetHubs()) != 0 {
		t.Fatalf("expected cleared hub relay status, got %+v", cleared.GetStatus())
	}
}

func TestMultiHubMigrationMutationAndStatusAggregation(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	tmpHome := t.TempDir()
	mgr, err := NewManager(WithHomeDir(tmpHome))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	paths := mgr.Paths()

	// 1. 预置旧单 Hub settings.json (hub) + auth.json (relay.node_credential)，验证平滑读取。
	legacySettings := `{"hub": {"endpoint": "https://Hub-A.example.com/"}}`
	legacyAuth := `{"relay": {"node_credential": "vhub_legacy_a_12345678"}}`
	if err := os.WriteFile(paths.SettingsFile, []byte(legacySettings), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths.AuthFile, []byte(legacyAuth), 0o600); err != nil {
		t.Fatal(err)
	}

	sCfg, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings: %v", err)
	}
	aCfg, err := mgr.Auth(ctx)
	if err != nil {
		t.Fatalf("Auth: %v", err)
	}
	resolved := ResolveConfiguredHubRelays(sCfg, aCfg)
	if len(resolved) != 1 || resolved[0].Endpoint != "https://hub-a.example.com" || resolved[0].Credential != "vhub_legacy_a_12345678" || !resolved[0].Configured {
		t.Fatalf("unexpected legacy resolved relays: %+v", resolved)
	}

	hook := &stubMultiHubRuntimeHook{
		states: map[string]HubRelayRuntimeState{
			"https://hub-a.example.com": {State: "revoked", LastReason: "token_revoked"},
			"https://hub-b.example.com": {State: "connected", LastReason: "conn_gen=2"},
		},
	}
	handler := NewConfigServiceHandler(mgr, nil).WithHubRelayHook(hook, false)

	// 2. 新增第二个 Hub B：不得丢失旧 Hub A 及其凭据！
	respB, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: "https://hub-b.example.com/",
		RelayToken:  "vhub_hub_b_abcdef1234",
	})
	if err != nil {
		t.Fatalf("add hub-b failed: %v", err)
	}
	st := respB.GetStatus()
	if len(st.GetHubs()) != 2 {
		t.Fatalf("expected 2 hubs after adding hub-b, got %+v", st.GetHubs())
	}
	if st.GetHubs()[0].GetHubEndpoint() != "https://hub-a.example.com" || st.GetHubs()[0].GetTokenPrefix() != "vhub_legacy_a…" {
		t.Fatalf("legacy hub-a lost or corrupted: %+v", st.GetHubs()[0])
	}
	if st.GetHubs()[1].GetHubEndpoint() != "https://hub-b.example.com" || st.GetHubs()[1].GetTokenPrefix() != "vhub_hub_b_ab…" {
		t.Fatalf("hub-b mismatch: %+v", st.GetHubs()[1])
	}
	// 验证顶层聚合优先级（connected > revoked），代表 Hub 应选 hub-b。
	if !st.GetConfigured() || st.GetHubEndpoint() != "https://hub-b.example.com" || st.GetState() != "connected" {
		t.Fatalf("unexpected top-level aggregated status: %+v", st)
	}

	// 验证 ConfigSummary 也正确聚合首个端点与认证状态。
	summary, err := mgr.ConfigSummary(ctx)
	if err != nil {
		t.Fatalf("ConfigSummary: %v", err)
	}
	if summary.GetHubEndpoint() != "https://hub-a.example.com" || !summary.GetHubAuthConfigured() {
		t.Fatalf("unexpected ConfigSummary hub fields: %+v", summary)
	}

	// 3. 同 URL 原位覆盖凭据：保留顺序且不影响 hub-b。
	respOverwrite, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: "https://hub-a.example.com",
		RelayToken:  "vhub_new_a_99998888",
	})
	if err != nil {
		t.Fatalf("overwrite hub-a failed: %v", err)
	}
	if len(respOverwrite.GetStatus().GetHubs()) != 2 ||
		respOverwrite.GetStatus().GetHubs()[0].GetHubEndpoint() != "https://hub-a.example.com" ||
		respOverwrite.GetStatus().GetHubs()[0].GetTokenPrefix() != "vhub_new_a_99…" {
		t.Fatalf("in-place overwrite failed: %+v", respOverwrite.GetStatus().GetHubs())
	}

	// 4. 跨 URL replace_hub_endpoint 原子替换：将 hub-a 替换为 hub-c。
	hook.states["https://hub-c.example.com"] = HubRelayRuntimeState{State: "connecting", LastReason: "dialing"}
	respReplace, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint:        "https://hub-c.example.com",
		RelayToken:         "vhub_hub_c_77776666",
		ReplaceHubEndpoint: "https://hub-a.example.com/",
	})
	if err != nil {
		t.Fatalf("replace_hub_endpoint failed: %v", err)
	}
	hubs := respReplace.GetStatus().GetHubs()
	if len(hubs) != 2 || hubs[0].GetHubEndpoint() != "https://hub-c.example.com" || hubs[1].GetHubEndpoint() != "https://hub-b.example.com" {
		t.Fatalf("unexpected hubs after replace: %+v", hubs)
	}
	// 验证兼容字段同步指向新首节点 hub-c。
	sCfgAfterReplace, _ := mgr.Settings(ctx)
	aCfgAfterReplace, _ := mgr.Auth(ctx)
	if sCfgAfterReplace.Hub == nil || sCfgAfterReplace.Hub.Endpoint != "https://hub-c.example.com" {
		t.Fatalf("legacy settings.hub not synced to hub-c: %+v", sCfgAfterReplace.Hub)
	}
	if aCfgAfterReplace.Relay == nil || aCfgAfterReplace.Relay.NodeCredential != "vhub_hub_c_77776666" {
		t.Fatalf("legacy auth.relay.node_credential not synced to hub-c: %+v", aCfgAfterReplace.Relay)
	}
	if _, stillHasOld := aCfgAfterReplace.Relay.Nodes["https://hub-a.example.com"]; stillHasOld {
		t.Fatal("old hub-a credential should be removed on replace")
	}

	// 5. 指定 hub_endpoint 单点 clear：仅解绑 hub-c，完整保留 hub-b。
	respSingleClear, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		HubEndpoint: "https://hub-c.example.com/",
		Clear:       true,
	})
	if err != nil {
		t.Fatalf("single clear hub-c failed: %v", err)
	}
	if len(respSingleClear.GetStatus().GetHubs()) != 1 || respSingleClear.GetStatus().GetHubs()[0].GetHubEndpoint() != "https://hub-b.example.com" {
		t.Fatalf("expected only hub-b remaining, got %+v", respSingleClear.GetStatus().GetHubs())
	}

	// 6. ephemeral 模式 GetHubRelayStatus 为所有已配置 Hub 返回 stopped / ephemeral_mode。
	ephHandler := NewConfigServiceHandler(mgr, nil).WithHubRelayHook(hook, true)
	ephStatus, err := ephHandler.GetHubRelayStatus(ctx, &corev1.GetHubRelayStatusRequest{})
	if err != nil {
		t.Fatalf("ephemeral GetHubRelayStatus failed: %v", err)
	}
	if len(ephStatus.GetHubs()) != 1 || ephStatus.GetHubs()[0].GetState() != "stopped" || ephStatus.GetHubs()[0].GetLastReason() != "ephemeral_mode" {
		t.Fatalf("unexpected ephemeral status: %+v", ephStatus)
	}

	// 7. 空 hub_endpoint 全量 clear。
	respClearAll, err := handler.SetHubRelayConfig(ctx, &corev1.SetHubRelayConfigRequest{
		Clear: true,
	})
	if err != nil {
		t.Fatalf("clear all failed: %v", err)
	}
	if respClearAll.GetStatus().GetConfigured() || len(respClearAll.GetStatus().GetHubs()) != 0 {
		t.Fatalf("expected empty hubs after clear all, got %+v", respClearAll.GetStatus())
	}
}

func TestResolveConfiguredHubRelaysIgnoresOrphanNodesAndMatchesUnnormalizedKeys(t *testing.T) {
	t.Parallel()

	settings := &contracts.SettingsConfig{
		Hubs: []contracts.HubConfig{
			{Endpoint: "https://Hub-One.Example.com/"},
		},
	}
	auth := &contracts.AuthConfig{
		Relay: &contracts.RelayAuthConfig{
			Nodes: map[string]string{
				"https://hub-one.example.com/":   "vhub_one_secret_1234",
				"https://orphan-hub.example.com": "vhub_orphan_should_not_appear",
			},
		},
	}

	resolved := ResolveConfiguredHubRelays(settings, auth)
	if len(resolved) != 1 {
		t.Fatalf("expected 1 resolved relay (orphan ignored), got %+v", resolved)
	}
	if resolved[0].Endpoint != "https://hub-one.example.com" || resolved[0].Credential != "vhub_one_secret_1234" {
		t.Fatalf("unexpected resolved relay: %+v", resolved[0])
	}
}
