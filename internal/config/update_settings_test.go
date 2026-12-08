package config

import (
	"context"
	"errors"
	"os"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSettingsUpdateConfigValidationAndDefaults(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	ctx := context.Background()

	// 默认值：未配置 update 分区时 channel="stable"、allow_remote_update=false。
	summary, err := mgr.ConfigSummary(ctx)
	if err != nil {
		t.Fatalf("ConfigSummary default: %v", err)
	}
	if summary.GetUpdateChannel() != "stable" {
		t.Fatalf("expected default update_channel=stable, got %q", summary.GetUpdateChannel())
	}
	if summary.GetAllowRemoteUpdate() {
		t.Fatal("expected default allow_remote_update=false")
	}

	// 兼容 preview / rc 归一为 beta，且支持 nightly。
	for _, tc := range []struct {
		input string
		want  string
	}{
		{"preview", "beta"},
		{"RC", "beta"},
		{"beta", "beta"},
		{"nightly", "nightly"},
		{"", "stable"},
	} {
		in := tc.input
		cfg, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{UpdateChannel: &in})
		if err != nil {
			t.Fatalf("UpdateSettings(%q): %v", tc.input, err)
		}
		if cfg.Update == nil || cfg.Update.Channel != tc.want {
			t.Fatalf("UpdateSettings(%q): got %+v, want channel=%q", tc.input, cfg.Update, tc.want)
		}
		if cfg.Update.AllowRemoteUpdate {
			t.Fatalf("UpdateSettings(%q) unexpectedly enabled allow_remote_update", tc.input)
		}
	}

	// 非法频道拒绝写入。
	bad := "canary"
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{UpdateChannel: &bad}); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for bad channel, got %v", err)
	}

	// 拒绝 settings.json 中的 camelCase 键名（allowRemoteUpdate）。
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"update":{"allowRemoteUpdate":true}}`), 0o600); err != nil {
		t.Fatalf("write camelCase settings: %v", err)
	}
	if _, err := mgr.Settings(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase update key, got %v", err)
	}

	// 合法宿主机手动开启 allow_remote_update=true 与 preview 频道读入归一。
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"update":{"channel":"preview","allow_remote_update":true}}`), 0o600); err != nil {
		t.Fatalf("write valid settings: %v", err)
	}
	loaded, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("Settings valid: %v", err)
	}
	if loaded.Update == nil || loaded.Update.Channel != "beta" || !loaded.Update.AllowRemoteUpdate {
		t.Fatalf("unexpected loaded update config: %+v", loaded.Update)
	}
	summary, err = mgr.ConfigSummary(ctx)
	if err != nil {
		t.Fatalf("ConfigSummary after host edit: %v", err)
	}
	if summary.GetUpdateChannel() != "beta" || !summary.GetAllowRemoteUpdate() {
		t.Fatalf("unexpected summary: channel=%q allow_remote=%v", summary.GetUpdateChannel(), summary.GetAllowRemoteUpdate())
	}
}

func TestConfigServiceUpdateSettingsRemoteChannelGuard(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	handler := NewConfigServiceHandler(mgr, nil)

	// 1. 本机 UDS 允许修改 update_channel（含 preview -> beta 归一）。
	localCtx := contracts.WithRequestOrigin(context.Background(), contracts.OriginLocalUDS)
	chPreview := "preview"
	resp, err := handler.UpdateSettings(localCtx, &corev1.UpdateSettingsRequest{
		UpdateChannel: &chPreview,
	})
	if err != nil {
		t.Fatalf("local UDS UpdateSettings failed: %v", err)
	}
	if resp.GetSummary().GetUpdateChannel() != "beta" || resp.GetSummary().GetAllowRemoteUpdate() {
		t.Fatalf("unexpected local summary: channel=%q allow_remote=%v",
			resp.GetSummary().GetUpdateChannel(), resp.GetSummary().GetAllowRemoteUpdate())
	}

	// 2. 远端 Direct TLS 与 Hub Relay 在 allow_remote_update=false 时拒绝修改 update_channel。
	chNightly := "nightly"
	for _, origin := range []contracts.RequestOrigin{contracts.OriginDirectTLS, contracts.OriginHubRelay} {
		remoteCtx := contracts.WithRequestOrigin(context.Background(), origin)
		_, err := handler.UpdateSettings(remoteCtx, &corev1.UpdateSettingsRequest{
			UpdateChannel: &chNightly,
		})
		st, ok := status.FromError(err)
		if !ok || st.Code() != codes.PermissionDenied {
			t.Fatalf("origin=%s expected PermissionDenied, got err=%v", origin, err)
		}
	}

	// 3. 远端修改非更新频道字段（如 default_thinking_level）仍正常放行。
	remoteCtx := contracts.WithRequestOrigin(context.Background(), contracts.OriginHubRelay)
	thinking := "high"
	resp, err = handler.UpdateSettings(remoteCtx, &corev1.UpdateSettingsRequest{
		DefaultThinkingLevel: &thinking,
	})
	if err != nil {
		t.Fatalf("remote non-update UpdateSettings failed: %v", err)
	}
	if resp.GetSummary().GetDefaultThinkingLevel() != "high" || resp.GetSummary().GetUpdateChannel() != "beta" {
		t.Fatalf("unexpected remote non-update summary: thinking=%q channel=%q",
			resp.GetSummary().GetDefaultThinkingLevel(), resp.GetSummary().GetUpdateChannel())
	}

	// 4. 宿主机在 settings.json 显式开启 allow_remote_update=true 后，远端允许修改 update_channel 且保留开关状态。
	if err := os.WriteFile(mgr.Paths().SettingsFile, []byte(`{"update":{"channel":"stable","allow_remote_update":true}}`), 0o600); err != nil {
		t.Fatalf("write allow_remote_update=true: %v", err)
	}
	resp, err = handler.UpdateSettings(remoteCtx, &corev1.UpdateSettingsRequest{
		UpdateChannel: &chNightly,
	})
	if err != nil {
		t.Fatalf("remote UpdateSettings with allow_remote_update=true failed: %v", err)
	}
	if resp.GetSummary().GetUpdateChannel() != "nightly" || !resp.GetSummary().GetAllowRemoteUpdate() {
		t.Fatalf("unexpected summary after remote update: channel=%q allow_remote=%v",
			resp.GetSummary().GetUpdateChannel(), resp.GetSummary().GetAllowRemoteUpdate())
	}
}
