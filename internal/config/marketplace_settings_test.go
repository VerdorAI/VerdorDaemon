package config

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMarketplaceSettingsRoundTripAndOfficialToggle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	mgr, err := NewManager(WithHomeDir(tmp), WithHostname("test-host"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	handler := NewConfigServiceHandler(mgr, nil)

	// 1. 默认摘要应全部开启，信任模式为 safe_auto，内置官方市场开启。
	sum, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary: %v", err)
	}
	mp := sum.GetMarketplace()
	if mp == nil || !mp.GetPluginsEnabled() || !mp.GetAutoUseGlobal() || mp.GetDiscoveryTrustMode() != contracts.DiscoveryTrustModeSafeAuto || !mp.GetBuiltinMarketEnabled() {
		t.Fatalf("unexpected default marketplace summary: %+v", mp)
	}
	sources, err := mgr.ListMarketSources(ctx)
	if err != nil || len(sources) != 1 || sources[0].ID != OfficialMarketSourceID {
		t.Fatalf("expected official source by default, got %+v err=%v", sources, err)
	}

	// 2. 局部关闭官方市场与 Codex 生态，不影响其他开关（防 incidents/0008 零值覆写）。
	hookFired := 0
	scopeFired := ""
	handler.AddMarketplaceSettingsHook(func(context.Context) { hookFired++ })
	handler.SetConfigChangedScopeHook(func(scope string, _ uint64) { scopeFired = scope })

	f := false
	modeManual := contracts.DiscoveryTrustModeManualAll
	upd, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		Marketplace: &corev1.MarketplaceSettingsPatch{
			BuiltinMarketEnabled: &f,
			DiscoveryTrustMode:   &modeManual,
			CodexEcosystem:       &corev1.EcosystemDiscoveryFlagsPatch{Enabled: &f},
		},
	})
	if err != nil {
		t.Fatalf("UpdateSettings marketplace: %v", err)
	}
	if hookFired != 1 || scopeFired != "marketplace" {
		t.Fatalf("expected marketplace hook=1 scope=marketplace, got hook=%d scope=%q", hookFired, scopeFired)
	}
	gotMP := upd.GetSummary().GetMarketplace()
	if gotMP.GetBuiltinMarketEnabled() || gotMP.GetDiscoveryTrustMode() != contracts.DiscoveryTrustModeManualAll {
		t.Fatalf("unexpected updated marketplace: %+v", gotMP)
	}
	if !gotMP.GetAutoUseGlobal() || !gotMP.GetPluginsEnabled() || !gotMP.GetClaudeEcosystem().GetEnabled() || gotMP.GetCodexEcosystem().GetEnabled() {
		t.Fatalf("partial patch overwrote untouched switches: %+v", gotMP)
	}

	// 3. 关闭内置官方市场后 ListMarketSources 不再硬编码注入 official 源。
	sourcesAfter, err := mgr.ListMarketSources(ctx)
	if err != nil {
		t.Fatalf("ListMarketSources after disable: %v", err)
	}
	if len(sourcesAfter) != 0 {
		t.Fatalf("expected 0 sources when builtin official disabled, got %+v", sourcesAfter)
	}
}

func TestCustomDiscoveryDirValidationAndRemoteGuard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	customOK := filepath.Join(homeDir, "team-skills")
	sshDir := filepath.Join(homeDir, ".ssh")
	symlinkDir := filepath.Join(homeDir, "link-skills")
	regularFile := filepath.Join(homeDir, "not-a-dir.txt")
	for _, d := range []string{customOK, filepath.Join(customOK, "nested"), sshDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	if err := os.WriteFile(regularFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := os.Symlink(customOK, symlinkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	mgr, err := NewManager(WithHomeDir(homeDir), WithHostname("test-host"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	handler := NewConfigServiceHandler(mgr, nil)

	// 正常目录应通过并写回规范化路径。
	upd, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		Marketplace: &corev1.MarketplaceSettingsPatch{
			CustomDiscoveryDirs: &corev1.CustomDiscoveryDirs{Dirs: []string{customOK}},
		},
	})
	if err != nil {
		t.Fatalf("valid custom dir failed: %v", err)
	}
	if got := upd.GetSummary().GetMarketplace().GetCustomDiscoveryDirs(); len(got) != 1 {
		t.Fatalf("expected 1 custom dir, got %v", got)
	}

	// 显式空数组应清空列表。
	updClear, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		Marketplace: &corev1.MarketplaceSettingsPatch{
			CustomDiscoveryDirs: &corev1.CustomDiscoveryDirs{Dirs: nil},
		},
	})
	if err != nil || len(updClear.GetSummary().GetMarketplace().GetCustomDiscoveryDirs()) != 0 {
		t.Fatalf("clear custom dirs failed: err=%v dirs=%v", err, updClear.GetSummary().GetMarketplace().GetCustomDiscoveryDirs())
	}

	// 安全黑名单与边界用例应全部拦截。
	badCases := []struct {
		name string
		dir  string
	}{
		{"relative", "relative/path"},
		{"dotdot", filepath.Join(homeDir, "..", "escape")},
		{"root", "/"},
		{"home", homeDir},
		{"tilde", "~"},
		{"etc", "/etc"},
		{"ssh", sshDir},
		{"verdor_root", mgr.Paths().RootDir},
		{"symlink", symlinkDir},
		{"symlink_parent", filepath.Join(symlinkDir, "nested")},
		{"regular_file", regularFile},
		{"missing", filepath.Join(homeDir, "does-not-exist")},
	}
	for _, tc := range badCases {
		_, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
			Marketplace: &corev1.MarketplaceSettingsPatch{
				CustomDiscoveryDirs: &corev1.CustomDiscoveryDirs{Dirs: []string{tc.dir}},
			},
		})
		if err == nil {
			t.Fatalf("case %s (%q): expected error, got nil", tc.name, tc.dir)
		}
	}

	// 远端连接在 allow_remote_update=false 时禁止修改 custom_discovery_dirs。
	remoteCtx := contracts.WithRequestOrigin(ctx, contracts.OriginHubRelay)
	_, err = handler.UpdateSettings(remoteCtx, &corev1.UpdateSettingsRequest{
		Marketplace: &corev1.MarketplaceSettingsPatch{
			CustomDiscoveryDirs: &corev1.CustomDiscoveryDirs{Dirs: []string{customOK}},
		},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote custom_discovery_dirs mutation, got %v", err)
	}
}
