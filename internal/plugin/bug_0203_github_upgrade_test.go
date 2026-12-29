package plugin

import (
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	githubplugin "github.com/VerdorAI/VerdorDaemon/plugins/github"
)

// TestBug0203BuiltinGitHubUpgradeNeverTriggersPermissionReview 验证 BUG 0203 P0-1：
// 存量已启用 `verdor-github` 升级增量声明非敏感权限 `network:avatars.githubusercontent.com` 时，
// 无论用户历史上未曾拒绝还是显式拒绝过该权限，均绝不触发 `RequiresPermissionReview` 阻断原界面。
func TestBug0203BuiltinGitHubUpgradeNeverTriggersPermissionReview(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	rawManifest := githubplugin.ManifestRaw()
	var currentManifest Manifest
	if err := json.Unmarshal(rawManifest, &currentManifest); err != nil {
		t.Fatalf("unmarshal verdor-github manifest: %v", err)
	}
	if err := ValidateManifest(&currentManifest, true); err != nil {
		t.Fatalf("ValidateManifest(verdor-github): %v", err)
	}
	for _, expectedNonSensitive := range []string{
		"network:avatars.githubusercontent.com",
		"network:*.actions.githubusercontent.com",
		"network:*.blob.core.windows.net",
	} {
		if !slices.Contains(currentManifest.Permissions, expectedNonSensitive) {
			t.Fatalf("verdor-github manifest must declare %s", expectedNonSensitive)
		}
		if IsSensitivePermission(expectedNonSensitive) {
			t.Fatalf("%s must be classified as non-sensitive", expectedNonSensitive)
		}
	}
	if slices.Contains(currentManifest.Permissions, "events:turn") {
		t.Fatalf("verdor-github manifest must NOT declare sensitive events:turn")
	}

	preUpgradePerms := make([]string, 0, len(currentManifest.Permissions))
	for _, perm := range currentManifest.Permissions {
		if perm == "network:avatars.githubusercontent.com" ||
			perm == "network:*.actions.githubusercontent.com" ||
			perm == "network:*.blob.core.windows.net" {
			continue
		}
		preUpgradePerms = append(preUpgradePerms, perm)
	}

	runCase := func(name string, explicitlyDeniedAvatar bool, wantAvatarGranted bool) {
		t.Helper()
		store, err := storage.Open(filepath.Join(t.TempDir(), "state.db"))
		if err != nil {
			t.Fatalf("%s: storage.Open: %v", name, err)
		}
		defer func() { _ = store.Close() }()

		srv := pluginsdk.NewServer(pluginsdk.ServeConfig{
			PluginID: currentManifest.ID,
			Version:  currentManifest.Version,
		})

		// 1. 构造升级前存量已启用授权记录：
		//    - never_denied：旧版 manifest 不含 network:avatars.githubusercontent.com；
		//    - explicitly_denied：旧版或某次审阅中用户显式取消勾选了 network:avatars.githubusercontent.com。
		bOld := NewBroker(BrokerConfig{Store: store, PluginDataDir: t.TempDir()})
		oldManifest := currentManifest
		oldManifest.Version = "0.2.0-pre-0203"
		if !explicitlyDeniedAvatar {
			oldManifest.Permissions = preUpgradePerms
		}
		if err := bOld.RegisterBuiltin(BuiltinPluginEntry{Manifest: &oldManifest, Server: srv}); err != nil {
			t.Fatalf("%s: RegisterBuiltin old: %v", name, err)
		}
		listOld, err := bOld.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
		if err != nil || len(listOld.GetPlugins()) != 1 {
			t.Fatalf("%s: ListPlugins old: %+v err=%v", name, listOld, err)
		}
		if _, err := bOld.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
			PluginId:           oldManifest.ID,
			ManifestHash:       listOld.GetPlugins()[0].GetManifestHash(),
			Trusted:            true,
			Enabled:            true,
			GrantedPermissions: preUpgradePerms,
			EnabledOverrideOp:  corev1.PluginEnabledOverrideOp_PLUGIN_ENABLED_OVERRIDE_OP_SET_EXPLICIT,
		}); err != nil {
			t.Fatalf("%s: SetPluginTrust old: %v", name, err)
		}
		_ = bOld.Close()

		// 2. 重启 Daemon 并注册最新真实 verdor-github manifest（含 network:avatars.githubusercontent.com）。
		bNew := NewBroker(BrokerConfig{Store: store, PluginDataDir: t.TempDir()})
		defer func() { _ = bNew.Close() }()
		if err := bNew.RegisterBuiltin(BuiltinPluginEntry{
			Manifest:    &currentManifest,
			ManifestRaw: rawManifest,
			Server:      srv,
		}); err != nil {
			t.Fatalf("%s: RegisterBuiltin current: %v", name, err)
		}
		listNew, err := bNew.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
		if err != nil || len(listNew.GetPlugins()) != 1 {
			t.Fatalf("%s: ListPlugins current: %+v err=%v", name, listNew, err)
		}
		info := listNew.GetPlugins()[0]
		if !info.GetEnabled() || !info.GetTrusted() {
			t.Fatalf("%s: expected plugin enabled & trusted, got %+v", name, info)
		}
		if info.GetRequiresPermissionReview() {
			t.Fatalf("%s: upgrading non-sensitive avatar permission MUST NOT trigger RequiresPermissionReview (pending=%v)",
				name, info.GetPendingSensitivePermissions())
		}
		gotAvatar := slices.Contains(info.GetGrantedPermissions(), "network:avatars.githubusercontent.com")
		if gotAvatar != wantAvatarGranted {
			t.Fatalf("%s: avatar permission granted=%v, want %v", name, gotAvatar, wantAvatarGranted)
		}
	}

	runCase("never_denied_auto_grants", false, true)
	runCase("explicitly_denied_preserves_denial", true, false)
}
