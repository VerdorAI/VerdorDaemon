package plugin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	pluginv1 "github.com/zephyr-agentic/ZephyrDaemon/gen/verdor/plugin/v1"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/storage"
	"github.com/zephyr-agentic/ZephyrDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestManifestValidationAndReservedPrefixes(t *testing.T) {
	valid := &Manifest{
		SchemaVersion: 1,
		ID:            "linear-workbench",
		DisplayName:   "Linear",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/plugin"},
		Abilities:     AbilitiesConfig{Provides: []string{pluginsdk.AbilityUIRightSide, pluginsdk.AbilityUISDUI}},
		RightSide: &RightSideConfig{
			Register: true,
			Sheet:    &RightSideSheetConfig{Enabled: true, Policy: "sheet-on-select", DefaultWidthRatio: 1.0},
		},
	}
	if err := ValidateManifest(valid, false); err != nil {
		t.Fatalf("expected valid manifest, got error: %v", err)
	}
	if got := valid.RightSide.Sheet.DefaultWidthRatio; got != MaxSheetWidthRatio {
		t.Fatalf("expected ratio clamped to %v, got %v", MaxSheetWidthRatio, got)
	}

	// 第三方外部插件禁止使用官方保留前缀。
	reserved := *valid
	reserved.ID = "verdor-browser"
	if err := ValidateManifest(&reserved, false); err == nil {
		t.Fatal("expected reserved prefix verdor-* to be rejected for external plugin")
	}
	if err := ValidateManifest(&reserved, true); err != nil {
		t.Fatalf("expected reserved prefix allowed for builtin, got: %v", err)
	}

	// URL 模式匹配校验。
	if !MatchURLPattern("https://linear.app/{workspace}/issue/{issueId}", "https://linear.app/verdor/issue/VER-42") {
		t.Fatal("expected Linear URL pattern to match")
	}
	if MatchURLPattern("https://linear.app/{workspace}/issue/{issueId}", "https://github.com/verdor/issue/VER-42") {
		t.Fatal("expected mismatched host not to match")
	}
}

func TestReadSandboxedAssetTraversalSymlinkSizeAndETag(t *testing.T) {
	dir := t.TempDir()
	uiDir := filepath.Join(dir, "ui")
	if err := os.MkdirAll(filepath.Join(uiDir, "assets"), 0o700); err != nil {
		t.Fatal(err)
	}
	indexHTML := []byte("<html><body>hello plugin</body></html>")
	if err := os.WriteFile(filepath.Join(uiDir, "index.html"), indexHTML, 0o600); err != nil {
		t.Fatal(err)
	}

	// 位于 ui/ 目录外的机密文件，路径穿越与符号链接绝不可读取。
	secretFile := filepath.Join(dir, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("TOP_SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secretFile, filepath.Join(uiDir, "escape.txt")); err != nil {
		t.Fatal(err)
	}

	// 1. 合法读取与 ETag 生成。
	resp, err := ReadSandboxedAsset(dir, "abc123hash", "index.html", "")
	if err != nil {
		t.Fatalf("ReadSandboxedAsset index.html failed: %v", err)
	}
	if resp.NotModified || string(resp.Content) != string(indexHTML) || resp.Etag != `"abc123hash"` {
		t.Fatalf("unexpected asset response: %+v", resp)
	}

	// 2. ETag 命中时返回 not_modified 且不回传正文。
	cached, err := ReadSandboxedAsset(dir, "abc123hash", "index.html", `"abc123hash"`)
	if err != nil {
		t.Fatalf("ETag hit read failed: %v", err)
	}
	if !cached.NotModified || len(cached.Content) != 0 {
		t.Fatalf("expected not_modified=true and empty content, got %+v", cached)
	}

	// 3. 拦截 ../ 路径穿越。
	if _, err := ReadSandboxedAsset(dir, "abc123hash", "../secret.txt", ""); err == nil {
		t.Fatal("expected ../ traversal to be blocked")
	}

	// 4. 拦截符号链接逃逸。
	if _, err := ReadSandboxedAsset(dir, "abc123hash", "escape.txt", ""); err == nil {
		t.Fatal("expected symlink escape to be blocked")
	}

	// 5. 拦截超过 5 MiB 上限的静态资源文件。
	big := make([]byte, MaxPluginAssetBytes+1)
	if err := os.WriteFile(filepath.Join(uiDir, "big.bin"), big, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadSandboxedAsset(dir, "abc123hash", "big.bin", ""); err == nil {
		t.Fatal("expected >5 MiB file to be blocked")
	}
}

func TestHostCallbackPermissionsSSRFAndSecretIsolation(t *testing.T) {
	notices := &spyNoticePublisher{}
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "secrets.json"), []byte(`{"api_key":"sk-plugin-123","other_key":"nope"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "demo-sec",
		DisplayName:   "Demo Security",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIRightSide},
			Uses:     []string{pluginsdk.AbilityHostHTTP, pluginsdk.AbilityHostSecret, pluginsdk.AbilityHostUiEffect},
		},
		Permissions: []string{"network:example.com", "secret:api_key"},
		RightSide: &RightSideConfig{
			Register: true,
			Sheet:    &RightSideSheetConfig{Enabled: false, Policy: "locked-compact"},
		},
	}
	auth := &PluginSessionAuth{
		PluginID:           manifest.ID,
		DataDir:            dataDir,
		Manifest:           manifest,
		GrantedPermissions: []string{"network:example.com", "secret:api_key"},
	}

	hub := NewHostCallbackHub(notices, nil)
	ctx := context.Background()

	// 1. 已授权密钥放行与未声明密钥拒绝。
	secResp, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "api_key"})
	if err != nil || !secResp.Found || secResp.Value != "sk-plugin-123" {
		t.Fatalf("expected allowed secret api_key, got resp=%+v err=%v", secResp, err)
	}
	if _, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "other_key"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for undeclared secret:other_key, got %v", err)
	}

	// 2. SSRF 防护拦截回环/IP 字面量。
	if _, err := hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{Url: "http://127.0.0.1:8080/admin"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected SSRF block on 127.0.0.1, got %v", err)
	}

	// 3. 拦截未声明的外部域名。
	if _, err := hub.HttpFetchForAuth(ctx, auth, &pluginv1.HttpFetchRequest{Url: "https://evil.org/steal"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for undeclared domain evil.org, got %v", err)
	}

	// 4. EmitUiEffect 拦截未授权的 open_tab（缺 ui:open_tab）与 locked-compact 下的 open_sheet。
	if _, err := hub.EmitUiEffectForAuth(ctx, auth, &pluginv1.EmitUiEffectRequest{OpenTab: true}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for open_tab without ui:open_tab, got %v", err)
	}
	if _, err := hub.EmitUiEffectForAuth(ctx, auth, &pluginv1.EmitUiEffectRequest{OpenSheet: true}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for open_sheet on locked-compact plugin, got %v", err)
	}
	if _, err := hub.EmitUiEffectForAuth(ctx, auth, &pluginv1.EmitUiEffectRequest{RefreshView: true}); err != nil {
		t.Fatalf("expected refresh_view allowed, got %v", err)
	}
	if len(notices.effects) != 1 {
		t.Fatalf("expected 1 emitted ui effect, got %d", len(notices.effects))
	}

	// 5. 启用 WithCallbackAllowPrivateForTest 后允许访问本地 httptest 服务。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied-ok"))
	}))
	defer srv.Close()

	testHub := NewHostCallbackHub(notices, nil, WithCallbackAllowPrivateForTest())
	testAuth := *auth
	testAuth.Manifest = &Manifest{
		SchemaVersion: 1,
		ID:            "demo-sec",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostHTTP}},
		Permissions:   []string{"network:127.0.0.1"},
	}
	testAuth.GrantedPermissions = []string{"network:127.0.0.1"}
	httpResp, err := testHub.HttpFetchForAuth(ctx, &testAuth, &pluginv1.HttpFetchRequest{Url: srv.URL})
	if err != nil || httpResp.StatusCode != 200 || string(httpResp.Body) != "proxied-ok" {
		t.Fatalf("expected proxied fetch ok, got resp=%+v err=%v", httpResp, err)
	}
}

func TestWorkspacePluginUntrustedAndHashAutoRevoke(t *testing.T) {
	store, err := storage.Open(":memory:")
	if err != nil {
		t.Fatalf("open memory sqlite: %v", err)
	}
	defer store.Close()

	wsRoot := t.TempDir()
	pluginDir := filepath.Join(wsRoot, ".verdor", "plugins", "repo-helper")
	if err := os.MkdirAll(filepath.Join(pluginDir, "ui"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pluginDir, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginDir, "ui", "index.html"), []byte("<h1>repo</h1>"), 0o600); err != nil {
		t.Fatal(err)
	}
	wasmPath := filepath.Join(pluginDir, "wasm", "plugin.wasm")
	if err := os.WriteFile(wasmPath, []byte("dummy-wasm-v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	manifestBytes := []byte(`{
		"schemaVersion": 1,
		"id": "repo-helper",
		"displayName": "Repo Helper",
		"version": "0.1.0",
		"runtime": { "kind": "wasm", "entrypoint": "./wasm/plugin.wasm" },
		"abilities": { "provides": ["ui.iframe@v1"] },
		"permissions": ["workspace:read"]
	}`)
	if err := os.WriteFile(filepath.Join(pluginDir, "manifest.json"), manifestBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	notices := &spyNoticePublisher{}
	broker := NewBroker(BrokerConfig{
		Store:         store,
		Notices:       notices,
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
	})
	defer broker.Close()

	ctx := context.Background()

	// 1. 默认未信任状态下拒绝读取 ui/ 资源。
	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{WorkspaceRoot: wsRoot, IncludeDisabled: true})
	if err != nil || len(listResp.Plugins) != 1 {
		t.Fatalf("expected 1 workspace plugin, got resp=%+v err=%v", listResp, err)
	}
	pInfo := listResp.Plugins[0]
	if pInfo.Trusted || pInfo.State != corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_UNTRUSTED {
		t.Fatalf("expected untrusted workspace plugin, got %+v", pInfo)
	}
	if _, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{
		PluginId:      "repo-helper",
		WorkspaceRoot: wsRoot,
		AssetPath:     "index.html",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected untrusted workspace asset read blocked, got %v", err)
	}

	// 2. 批准对应哈希后允许读取资源。
	trustResp, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "repo-helper",
		WorkspaceRoot:      wsRoot,
		ManifestHash:       pInfo.ManifestHash,
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: []string{"workspace:read"},
	})
	if err != nil || !trustResp.Plugin.Trusted || !trustResp.Plugin.Enabled {
		t.Fatalf("SetPluginTrust failed: resp=%+v err=%v", trustResp, err)
	}
	assetResp, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{
		PluginId:      "repo-helper",
		WorkspaceRoot: wsRoot,
		AssetPath:     "index.html",
	})
	if err != nil || string(assetResp.Content) != "<h1>repo</h1>" {
		t.Fatalf("expected trusted asset read ok, got resp=%+v err=%v", assetResp, err)
	}

	// 3. 篡改入口文件内容后，信任状态立即被自动撤销。
	if err := os.WriteFile(wasmPath, []byte("dummy-wasm-v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := broker.ReadPluginAsset(ctx, &corev1.ReadPluginAssetRequest{
		PluginId:      "repo-helper",
		WorkspaceRoot: wsRoot,
		AssetPath:     "index.html",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected hash mutation to auto-revoke trust, got %v", err)
	}
}
