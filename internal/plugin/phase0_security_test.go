package plugin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestPhase0SensitivePermissionDefaultDenyAndUpgradeReview(t *testing.T) {
	store, err := storage.Open(":memory:")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer store.Close()

	globalDir := t.TempDir()
	pluginDir := filepath.Join(globalDir, "scope-plugin")
	if err := os.MkdirAll(filepath.Join(pluginDir, "wasm"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pluginDir, "wasm", "plugin.wasm"), []byte("v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	manifestV1 := `{
		"schemaVersion": 1,
		"id": "scope-plugin",
		"displayName": "Scope Plugin",
		"version": "1.0.0",
		"runtime": { "kind": "wasm", "entrypoint": "./wasm/plugin.wasm" },
		"abilities": { "uses": ["host.storage@v1", "host.workspace@v1", "host.git@v1"] },
		"permissions": ["storage:own", "workspace:read", "git:status"]
	}`
	if err := os.WriteFile(filepath.Join(pluginDir, "manifest.json"), []byte(manifestV1), 0o600); err != nil {
		t.Fatal(err)
	}

	broker := NewBroker(BrokerConfig{
		Store:            store,
		GlobalPluginDirs: []string{globalDir},
		PluginDataDir:    t.TempDir(),
		SocketDir:        t.TempDir(),
	})
	defer broker.Close()

	ctx := context.Background()

	// 1. 全局插件无 grant 记录：仅放行非敏感 storage:own，敏感权限 workspace:read / git:status 默认拒绝。
	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(listResp.Plugins) != 1 {
		t.Fatalf("ListPlugins failed: %+v err=%v", listResp, err)
	}
	info := listResp.Plugins[0]
	if !info.RequiresPermissionReview || len(info.PendingSensitivePermissions) != 2 {
		t.Fatalf("expected 2 pending sensitive permissions, got %+v", info)
	}
	if len(info.GrantedPermissions) != 1 || info.GrantedPermissions[0] != "storage:own" {
		t.Fatalf("expected only non-sensitive storage:own granted by default, got %v", info.GrantedPermissions)
	}

	// 2. 彻底废止空 GrantedPermissions 静默全授：传空列表时已授权限为 0。
	emptyTrust, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "scope-plugin",
		ManifestHash:       info.ManifestHash,
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: nil,
	})
	if err != nil {
		t.Fatalf("SetPluginTrust(empty) failed: %v", err)
	}
	if len(emptyTrust.Plugin.GrantedPermissions) != 0 {
		t.Fatalf("empty granted_permissions must not auto-grant manifest permissions, got %v", emptyTrust.Plugin.GrantedPermissions)
	}

	// 3. 显式批准 storage:own + workspace:read 后生效；随后插件升级新增 git:diff 敏感权限，必须进入重审而非静默放行。
	rev1, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "scope-plugin",
		ManifestHash:       info.ManifestHash,
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: []string{"storage:own", "workspace:read"},
	})
	if err != nil || rev1.Plugin.GrantRevision == 0 {
		t.Fatalf("SetPluginTrust failed: %+v err=%v", rev1, err)
	}

	manifestV2 := `{
		"schemaVersion": 1,
		"id": "scope-plugin",
		"displayName": "Scope Plugin",
		"version": "2.0.0",
		"runtime": { "kind": "wasm", "entrypoint": "./wasm/plugin.wasm" },
		"abilities": { "uses": ["host.storage@v1", "host.workspace@v1", "host.git@v1"] },
		"permissions": ["storage:own", "workspace:read", "git:diff"]
	}`
	if err := os.WriteFile(filepath.Join(pluginDir, "manifest.json"), []byte(manifestV2), 0o600); err != nil {
		t.Fatal(err)
	}
	upgraded, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(upgraded.Plugins) != 1 {
		t.Fatalf("ListPlugins after upgrade failed: %+v err=%v", upgraded, err)
	}
	up := upgraded.Plugins[0]
	if !up.RequiresPermissionReview || len(up.PendingSensitivePermissions) != 1 || up.PendingSensitivePermissions[0] != "git:diff" {
		t.Fatalf("expected upgraded sensitive perm git:diff pending review, got %+v", up)
	}
}

func TestPhase0GrantRevisionInstantRevocationAndScopeGuard(t *testing.T) {
	ctx := context.Background()
	gm := NewGrantManager(nil)
	approvals := NewPluginActionApprovalBroker(nil)
	hub := NewHostCallbackHub(nil, nil)
	hub.SetActionApprovalBroker(approvals)
	hub.SetGrantRevisionChecker(func(ws, pid string) uint64 {
		return gm.CurrentRevision(ctx, ws, pid)
	})
	gm.SetOnGrantChanged(func(ws, pid string, _ uint64) {
		hub.RevokePluginTokens(ws, pid)
		approvals.RevokeByPlugin(pid)
	})

	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "rev-plugin",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostStorage, pluginsdk.AbilityHostSession}},
		Permissions:   []string{"storage:own", "session:send"},
	}
	auth := &PluginSessionAuth{
		PluginID:           manifest.ID,
		DataDir:            t.TempDir(),
		Manifest:           manifest,
		GrantedPermissions: []string{"storage:own", "session:send"},
		Scope: InvocationScope{
			ProjectID:       "proj-a",
			BoundSessionID:  "sess-a",
			AllowedMountIDs: []string{"mount-1"},
			GrantRevision:   1,
		},
	}

	// 1. InvocationScope 越权拦截：伪造跨会话 session_id 必须返回 SCOPE_MISMATCH。
	if _, err := hub.SendSessionPromptForAuth(ctx, auth, &pluginv1.SendSessionPromptRequest{
		SessionId: "sess-evil",
		Prompt:    "hijack",
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH for forged session_id, got %v", err)
	}

	// 2. 创建一条关联 grant_revision=1 的宿主动作审批单并签发回调令牌。
	tok, err := hub.IssueToken(auth)
	if err != nil || tok == "" {
		t.Fatalf("IssueToken failed: %v", err)
	}
	app, err := approvals.Create(CreatePluginApprovalRequest{
		PluginID:      "rev-plugin",
		ActionKind:    PluginActionKindWorkspaceEdit,
		TargetSummary: "repo/a.go",
		ContentSHA256: "sha-abc",
		GrantRevision: 1,
	})
	if err != nil {
		t.Fatalf("Create approval failed: %v", err)
	}

	// 3. 触发 grant_revision 递增（模拟用户撤权）后，活跃令牌、*ForAuth 与未决审批单均瞬时失效。
	if err := gm.Delete(ctx, "", "rev-plugin"); err != nil {
		t.Fatalf("grant delete failed: %v", err)
	}
	if gm.CurrentRevision(ctx, "", "rev-plugin") < 1 {
		t.Fatalf("expected revision incremented after delete")
	}
	// 再次 Upsert 令修订号超过 1。
	if err := gm.Delete(ctx, "", "rev-plugin"); err != nil {
		t.Fatalf("second delete failed: %v", err)
	}
	if _, err := hub.SetSettingForAuth(ctx, auth, &pluginv1.SetSettingRequest{
		Key:       "k1",
		ValueJson: `"v1"`,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected instant PERMISSION_DENIED after grant_revision advance, got %v", err)
	}
	if pending := approvals.ListPending("", "rev-plugin"); len(pending) != 0 {
		t.Fatalf("expected pending approvals revoked immediately, got %+v", pending)
	}
	if _, err := approvals.Resolve(app.GetApprovalId(), true, ""); err == nil {
		t.Fatal("expected resolving revoked approval to fail")
	}
}

func TestPhase0HostStorageCASQuotaSymlinkAndLogs(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	manifest := &Manifest{
		SchemaVersion: 1,
		ID:            "kv-plugin",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostStorage}},
		Permissions:   []string{"storage:own"},
	}
	auth := &PluginSessionAuth{
		PluginID:           manifest.ID,
		DataDir:            dataDir,
		Manifest:           manifest,
		GrantedPermissions: []string{"storage:own"},
	}

	hub := NewHostCallbackHub(nil, nil)

	// 1. Set / Get / List 与 CAS 递增。
	set1, err := hub.SetSettingForAuth(ctx, auth, &pluginv1.SetSettingRequest{
		Key:       "sync.cursor",
		ValueJson: `{"page":1}`,
	})
	if err != nil || !set1.Ok || set1.Revision != 1 {
		t.Fatalf("first SetSetting failed: %+v err=%v", set1, err)
	}
	got1, err := hub.GetSettingForAuth(ctx, auth, &pluginv1.GetSettingRequest{Key: "sync.cursor"})
	if err != nil || !got1.Found || got1.ValueJson != `{"page":1}` {
		t.Fatalf("GetSetting failed: %+v err=%v", got1, err)
	}

	// CAS 冲突必须返回 CONFLICT。
	if _, err := hub.SetSettingForAuth(ctx, auth, &pluginv1.SetSettingRequest{
		Key:              "sync.cursor",
		ValueJson:        `{"page":2}`,
		ExpectedRevision: 99,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT {
		t.Fatalf("expected CONFLICT on wrong expected_revision, got %v", err)
	}

	// 正确 CAS 更新至 revision=2。
	set2, err := hub.SetSettingForAuth(ctx, auth, &pluginv1.SetSettingRequest{
		Key:              "sync.cursor",
		ValueJson:        `{"page":2}`,
		ExpectedRevision: 1,
	})
	if err != nil || set2.Revision != 2 {
		t.Fatalf("expected revision=2, got %+v err=%v", set2, err)
	}

	// 2. 单键配额超限必须返回 QUOTA_EXCEEDED。
	oversized := `"` + strings.Repeat("a", MaxPluginSettingValueBytes) + `"`
	if _, err := hub.SetSettingForAuth(ctx, auth, &pluginv1.SetSettingRequest{
		Key:       "too.big",
		ValueJson: oversized,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED {
		t.Fatalf("expected QUOTA_EXCEEDED for oversized setting, got %v", err)
	}

	// 3. List & Delete CAS。
	listed, err := hub.ListSettingsForAuth(ctx, auth, &pluginv1.ListSettingsRequest{Prefix: "sync."})
	if err != nil || len(listed.Entries) != 1 || listed.Entries[0].Revision != 2 || listed.TotalKeys != 1 {
		t.Fatalf("ListSettings unexpected: %+v err=%v", listed, err)
	}
	delResp, err := hub.DeleteSettingForAuth(ctx, auth, &pluginv1.DeleteSettingRequest{
		Key:              "sync.cursor",
		ExpectedRevision: 2,
	})
	if err != nil || !delResp.Deleted {
		t.Fatalf("DeleteSetting failed: %+v err=%v", delResp, err)
	}

	// 4. 拒绝写入符号链接 settings.json。
	outside := filepath.Join(t.TempDir(), "escape.json")
	_ = os.WriteFile(outside, []byte(`{}`), 0o600)
	_ = os.Remove(filepath.Join(dataDir, "settings.json"))
	if err := os.Symlink(outside, filepath.Join(dataDir, "settings.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := hub.SetSettingForAuth(ctx, auth, &pluginv1.SetSettingRequest{
		Key:       "escape",
		ValueJson: `"bad"`,
	}); err == nil {
		t.Fatal("expected symlink settings.json write to be rejected")
	}

	// 5. EmitPluginLog 结构化日志归档。
	logResp, err := hub.EmitPluginLogForAuth(ctx, auth, &pluginv1.EmitPluginLogRequest{
		Level:   pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
		Message: "cache warmed",
		Fields:  map[string]string{"items": "3"},
	})
	if err != nil || !logResp.Ok {
		t.Fatalf("EmitPluginLog failed: %+v err=%v", logResp, err)
	}
	logs := hub.RecentPluginLogs("kv-plugin", 10)
	if len(logs) != 1 || logs[0].Level != "warn" || logs[0].Fields["items"] != "3" {
		t.Fatalf("unexpected recent logs: %+v", logs)
	}

	// 6. ValidateManifest 拒绝 events:* 通配符权限。
	badManifest := &Manifest{
		SchemaVersion: 1,
		ID:            "bad-events",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostEvents}},
		Permissions:   []string{"events:*"},
	}
	if err := ValidateManifest(badManifest, false); err == nil {
		t.Fatal("expected events:* wildcard permission to be rejected")
	}
}

func TestPhase0ActionApprovalOneShotAndHashBinding(t *testing.T) {
	broker := NewPluginActionApprovalBroker(nil)
	info, err := broker.Create(CreatePluginApprovalRequest{
		PluginID:      "editor-plugin",
		ActionKind:    PluginActionKindWorkspaceEdit,
		TargetSummary: "repo/main.go",
		PreviewDiff:   "+hello",
		ContentSHA256: "hash-v1",
		GrantRevision: 2,
	})
	if err != nil {
		t.Fatalf("Create approval failed: %v", err)
	}
	// 未批准前不可消费。
	if _, err := broker.ConsumeApproved(info.ApprovalId, "editor-plugin", PluginActionKindWorkspaceEdit, "hash-v1", 2); err == nil {
		t.Fatal("expected unapproved action consumption to fail")
	}
	// 批准后，篡改哈希或伪造其他插件均失败。
	if _, err := broker.Resolve(info.ApprovalId, true, "ok"); err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if _, err := broker.ConsumeApproved(info.ApprovalId, "other-plugin", PluginActionKindWorkspaceEdit, "hash-v1", 2); err == nil {
		t.Fatal("expected cross-plugin approval consumption to fail")
	}
	if _, err := broker.ConsumeApproved(info.ApprovalId, "editor-plugin", PluginActionKindWorkspaceEdit, "hash-tampered", 2); err == nil {
		t.Fatal("expected tampered hash consumption to fail")
	}
	// 正常一次性消费成功，二次重放必须失败。
	if _, err := broker.ConsumeApproved(info.ApprovalId, "editor-plugin", PluginActionKindWorkspaceEdit, "hash-v1", 2); err != nil {
		t.Fatalf("expected valid approval consumption to succeed, got %v", err)
	}
	if _, err := broker.ConsumeApproved(info.ApprovalId, "editor-plugin", PluginActionKindWorkspaceEdit, "hash-v1", 2); err == nil {
		t.Fatal("expected replay consumption of already-used approval to fail")
	}
}
