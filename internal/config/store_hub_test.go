package config

import (
	"context"
	"os"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("auth.json perm expected 0600, got %#o", mode)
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
	if cleared.GetStatus().GetConfigured() || cleared.GetStatus().GetHubEndpoint() != "" || cleared.GetStatus().GetTokenPrefix() != "" {
		t.Fatalf("expected cleared hub relay status, got %+v", cleared.GetStatus())
	}
}
