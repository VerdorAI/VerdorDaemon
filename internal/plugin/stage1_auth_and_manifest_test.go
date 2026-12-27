package plugin

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// Stage 1.1 清单能力目录、蓝图解析与双向转换测试
// ==============================

func TestManifestV2BlueprintPermissionsAndConversions(t *testing.T) {
	if KnownOpenAbilities[pluginsdk.AbilityHostAuth] != "uses" {
		t.Fatalf("expected %s registered as 'uses', got %q", pluginsdk.AbilityHostAuth, KnownOpenAbilities[pluginsdk.AbilityHostAuth])
	}
	if !slices.Contains(HostSupportedAbilities, pluginsdk.AbilityHostAuth) {
		t.Fatalf("expected %s in HostSupportedAbilities", pluginsdk.AbilityHostAuth)
	}

	// 验证新增敏感权限统一归口 Default-Deny，且既有非敏感权限不受误伤。
	for _, sensitive := range []string{"auth:account", "git:history", "ui:navigate"} {
		if !IsSensitivePermission(sensitive) {
			t.Fatalf("expected %q to be classified as sensitive (Default-Deny)", sensitive)
		}
	}
	for _, standard := range []string{"network:api.github.com", "secret:github_token", "storage:own", "ui:open_tab"} {
		if IsSensitivePermission(standard) {
			t.Fatalf("expected %q to remain non-sensitive standard permission", standard)
		}
	}

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "github-v2-demo",
		DisplayName:   "GitHub Workbench",
		Version:       "0.2.0",
		Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./plugin.wasm"},
		Abilities: AbilitiesConfig{
			Provides: []string{pluginsdk.AbilityUIRightSide, pluginsdk.AbilityUISDUI, pluginsdk.AbilityLinkCard, pluginsdk.AbilityBoardStatus},
			Uses:     []string{pluginsdk.AbilityHostAuth, pluginsdk.AbilityHostGit, pluginsdk.AbilityHostUiEffect},
		},
		Permissions: []string{"secret:github_token", "auth:account", "git:history", "ui:navigate"},
		Links: []LinkRuleConfig{{
			ID:                 "pr",
			Patterns:           []string{"https://github.com/{owner}/{repo}/pull/{number}"},
			Icon:               "GitPullRequest",
			OpenViewIDTemplate: "pr-{{owner}}/{{repo}}#{{number}}",
			OpenSheet:          true,
		}},
		RightSide: &RightSideConfig{
			Register:   true,
			ChromeMode: "edge",
			KeepAlive:  true,
			Sheet:      &RightSideSheetConfig{Enabled: true, Policy: "sheet-on-select", DefaultWidthRatio: 0.72},
			Views: []ManifestRegisteredView{
				{ViewID: "main", Slot: "", Title: "GitHub", SkeletonKind: "compact_list", StaleAfterMs: 30000},
				{
					ViewID:                     "pr-*",
					Slot:                       "sheet",
					SkeletonKind:               "code_review",
					StaleAfterMs:               30000,
					OptimisticTitleTemplate:    "#{{number}} {{title}}",
					OptimisticSubtitleTemplate: "{{head}} -> {{base}}",
				},
			},
		},
	}
	if err := ValidateManifest(m, false); err != nil {
		t.Fatalf("ValidateManifest v2 failed: %v", err)
	}
	if m.RightSide.Views[0].Slot != "compact" {
		t.Fatalf("expected empty view slot normalized to compact, got %q", m.RightSide.Views[0].Slot)
	}

	// 非法 chromeMode、超 16 项 views 与超 256 字节乐观模板均必须被拒绝。
	badChrome := *m
	rsBadChrome := *m.RightSide
	rsBadChrome.ChromeMode = "floating"
	badChrome.RightSide = &rsBadChrome
	if err := ValidateManifest(&badChrome, false); err == nil {
		t.Fatal("expected invalid rightSide.chromeMode to fail validation")
	}

	tooManyViews := *m
	rsTooMany := *m.RightSide
	rsTooMany.Views = make([]ManifestRegisteredView, MaxRegisteredViews+1)
	for i := range rsTooMany.Views {
		rsTooMany.Views[i] = ManifestRegisteredView{ViewID: "v"}
	}
	tooManyViews.RightSide = &rsTooMany
	if err := ValidateManifest(&tooManyViews, false); err == nil {
		t.Fatal("expected >16 rightSide.views to fail validation")
	}

	tooLongTpl := *m
	rsLongTpl := *m.RightSide
	rsLongTpl.Views = []ManifestRegisteredView{{
		ViewID:                  "pr-*",
		OptimisticTitleTemplate: strings.Repeat("x", MaxOptimisticTemplateBytes+1),
	}}
	tooLongTpl.RightSide = &rsLongTpl
	if err := ValidateManifest(&tooLongTpl, false); err == nil {
		t.Fatal("expected >256B optimisticTitleTemplate to fail validation")
	}

	// 核验 Broker toPluginInfo 与 convert.go 全量新增 Protobuf 字段双向映射。
	broker := NewBroker(BrokerConfig{PluginDataDir: t.TempDir()})
	defer broker.Close()
	dp := &discoveredPlugin{
		manifest:     m,
		manifestHash: "hash-v2",
		source:       "global",
		trust:        broker.grants.Evaluate(context.Background(), "global", "", m, "hash-v2", nil),
	}
	// 无显式授权的全局插件必须将 auth:account、git:history、ui:navigate 列入 PendingSensitivePermissions。
	if len(dp.trust.PendingSensitivePermissions) != 3 || slices.Contains(dp.trust.GrantedPermissions, "auth:account") {
		t.Fatalf("expected 3 pending sensitive permissions under Default-Deny, got trust=%+v", dp.trust)
	}

	info := broker.toPluginInfo(context.Background(), dp, true)
	if !info.GetSupportsBoardTracking() {
		t.Fatal("expected SupportsBoardTracking=true when board.status@v1 is provided")
	}
	if info.GetRightSide().GetChromeMode() != "edge" || !info.GetRightSide().GetKeepAlive() || len(info.GetRightSide().GetRegisteredViews()) != 2 {
		t.Fatalf("unexpected PluginRightSideInfo mapping: %+v", info.GetRightSide())
	}
	if len(info.GetLinks()) != 1 || info.GetLinks()[0].GetOpenViewIdTemplate() != "pr-{{owner}}/{{repo}}#{{number}}" || !info.GetLinks()[0].GetOpenSheet() {
		t.Fatalf("unexpected PluginLinkRuleInfo mapping: %+v", info.GetLinks())
	}

	pDoc := &pluginv1.ViewDocument{
		ViewId:           "pr-251",
		ChromeMode:       "edge",
		StaleAfterMs:     15000,
		RevalidatingHint: true,
		Root: &pluginv1.ViewNode{
			Id:                  "tree-1",
			Kind:                "file_tree",
			ClientOnly:          true,
			LinkTargetId:        "diff-1",
			OptimisticSheetJson: `{"viewIdTemplate":"pr-{{number}}"}`,
			DataKey:             "pr:251:files",
		},
	}
	cDoc := pluginViewDocToCore(pDoc)
	roundDoc := coreViewDocToPlugin(cDoc)
	if roundDoc.GetChromeMode() != "edge" || roundDoc.GetStaleAfterMs() != 15000 || !roundDoc.GetRevalidatingHint() ||
		!roundDoc.GetRoot().GetClientOnly() || roundDoc.GetRoot().GetLinkTargetId() != "diff-1" || roundDoc.GetRoot().GetDataKey() != "pr:251:files" {
		t.Fatalf("ViewDocument/ViewNode roundtrip lost v2 fields: %+v", roundDoc)
	}

	pCard := &pluginv1.LinkCard{Template: "reference", Title: "PR #251", OpenViewId: "pr-251", OpenSheet: true}
	roundCard := coreLinkCardToPlugin(pluginLinkCardToCore(pCard))
	if roundCard.GetOpenViewId() != "pr-251" || !roundCard.GetOpenSheet() {
		t.Fatalf("LinkCard roundtrip lost OpenViewId/OpenSheet: %+v", roundCard)
	}

	pBoard := &pluginv1.BoardStatusItem{
		Id: "pr-251", Label: "#251", Lifecycle: "active", TrackSource: "manual",
		CanonicalUrl: "https://github.com/o/r/pull/251", OpenViewId: "pr-251", OpenSheet: true, Removable: true, Icon: "GitPullRequest", UpdatedUnixMs: 1700000999,
	}
	cBoard := pluginBoardStatusItemToCore("github-v2-demo", "GitHub Workbench", pBoard, true)
	roundBoard := coreBoardStatusItemToPlugin(cBoard)
	if cBoard.GetPluginDisplayName() != "GitHub Workbench" || roundBoard.GetTrackSource() != "manual" || !roundBoard.GetOpenSheet() || !roundBoard.GetRemovable() {
		t.Fatalf("BoardStatusItem roundtrip mismatch: core=%+v plugin=%+v", cBoard, roundBoard)
	}
}

// ==============================
// Stage 1.2 host.auth@v1 权限、0600 落盘、脱敏与凭据联动测试
// ==============================

func TestHostAuthLifecyclePermissionsRedactionAndSymlinkGuard(t *testing.T) {
	ctx := context.Background()
	notices := &spyNoticePublisher{}
	dataRoot := t.TempDir()

	broker := NewBroker(BrokerConfig{
		PluginDataDir: dataRoot,
		Notices:       notices,
	})
	defer broker.Close()

	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-auth-test",
		DisplayName:   "Auth Test",
		Version:       "0.2.0",
		Runtime:       RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin:       testBuiltinDefaultEnabled(),
		Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostAuth, pluginsdk.AbilityHostSecret}},
		Permissions:   []string{"auth:account", "secret:github_token"},
	}
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest: m,
		Server:   pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, Version: m.Version}),
	}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}

	pluginDataDir := filepath.Join(dataRoot, m.ID)
	hub := broker.CallbackHub()

	// 1. 缺 auth:account 或缺 secret:<key> 或 GrantRevision 过期时一律拒绝（PERMISSION_DENIED）。
	noAuthPerm := &PluginSessionAuth{
		PluginID:           m.ID,
		DataDir:            pluginDataDir,
		Manifest:           m,
		GrantedPermissions: []string{"secret:github_token"},
		Scope:              InvocationScope{GrantRevision: 1},
	}
	if _, err := hub.GetAuthAccountForAuth(ctx, noAuthPerm, &pluginv1.GetAuthAccountRequest{SecretKey: "github_token"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED without auth:account, got %v", err)
	}

	fullAuth := &PluginSessionAuth{
		PluginID:           m.ID,
		DataDir:            pluginDataDir,
		Manifest:           m,
		GrantedPermissions: []string{"auth:account", "secret:github_token"},
		Scope:              InvocationScope{GrantRevision: 1},
	}
	if _, err := hub.GetAuthAccountForAuth(ctx, fullAuth, &pluginv1.GetAuthAccountRequest{SecretKey: "other_token"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected PERMISSION_DENIED for undeclared secret:other_token, got %v", err)
	}

	// 2. 旧版仅存在 secrets.json 无 auth_accounts.json 时，自动兜底返回 Configured=true + AuthMethod="pat"。
	if err := SavePluginSecrets(pluginDataDir, map[string]string{"github_token": "ghp_legacy_secret_value"}); err != nil {
		t.Fatalf("SavePluginSecrets: %v", err)
	}
	fallbackResp, err := hub.GetAuthAccountForAuth(ctx, fullAuth, &pluginv1.GetAuthAccountRequest{SecretKey: "github_token"})
	if err != nil || !fallbackResp.GetConfigured() || fallbackResp.GetAccount().GetAuthMethod() != "pat" || fallbackResp.GetAccount().GetUpdatedUnixMs() <= 0 {
		t.Fatalf("expected pat fallback metadata, got resp=%+v err=%v", fallbackResp, err)
	}

	// 3. SaveAuthAccountForAuth：0600 落盘、绝不泄露明文令牌、自动补时间戳并触发状态变更通知。
	const sensitiveToken = "gho_device_flow_super_secret_998877"
	saveResp, err := hub.SaveAuthAccountForAuth(ctx, fullAuth, &pluginv1.SaveAuthAccountRequest{
		SecretKey:   "github_token",
		SecretValue: sensitiveToken,
		Account: &pluginv1.PluginAuthAccountMeta{
			Provider:     "github",
			Host:         "github.com",
			AccountLogin: "xiaolfeng",
			DisplayName:  sensitiveToken, // 故意塞入与密钥等值的脏数据，验证宿主自动擦除防泄漏
			AuthMethod:   "oauth_device",
			Scopes:       []string{"repo", "read:org"},
		},
	})
	if err != nil || !saveResp.GetOk() || saveResp.GetAccount().GetUpdatedUnixMs() <= 0 {
		t.Fatalf("SaveAuthAccountForAuth failed: resp=%+v err=%v", saveResp, err)
	}

	accPath := filepath.Join(pluginDataDir, authAccountsFileName)
	st, err := os.Lstat(accPath)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("expected auth_accounts.json mode 0600, got info=%+v err=%v", st, err)
	}
	rawAccountsBytes, err := os.ReadFile(accPath)
	if err != nil {
		t.Fatalf("read auth_accounts.json: %v", err)
	}
	if strings.Contains(string(rawAccountsBytes), sensitiveToken) {
		t.Fatalf("CRITICAL: plaintext token leaked into auth_accounts.json: %s", string(rawAccountsBytes))
	}

	// 4. Broker.GetPluginSecretStatus 同步透出 AuthMethod / AccountLogin / AccountHost（零明文）。
	statusResp, err := broker.GetPluginSecretStatus(ctx, &corev1.GetPluginSecretStatusRequest{PluginId: m.ID})
	if err != nil || len(statusResp.GetKeys()) != 1 {
		t.Fatalf("GetPluginSecretStatus failed: %+v err=%v", statusResp, err)
	}
	ks := statusResp.GetKeys()[0]
	if !ks.GetConfigured() || ks.GetAuthMethod() != "oauth_device" || ks.GetAccountLogin() != "xiaolfeng" || ks.GetAccountHost() != "github.com" {
		t.Fatalf("unexpected PluginSecretKeyStatus: %+v", ks)
	}

	// 5. 市场页手动通过 SetPluginSecrets 覆写 PAT 时，必须自动重置为 AuthMethod="pat" 并清空旧 OAuth 登录名。
	setPatResp, err := broker.SetPluginSecrets(ctx, &corev1.SetPluginSecretsRequest{
		PluginId:  m.ID,
		SetValues: map[string]string{"github_token": "ghp_manual_override_token"},
	})
	if err != nil || setPatResp.GetKeys()[0].GetAuthMethod() != "pat" || setPatResp.GetKeys()[0].GetAccountLogin() != "" {
		t.Fatalf("expected manual PAT to reset auth_method=pat and clear account_login, got %+v err=%v", setPatResp, err)
	}

	// 6. ClearAuthAccountForAuth 原子清空双文件并发送状态通知；GrantRevision 递增后旧会话立即失效。
	if _, err := hub.ClearAuthAccountForAuth(ctx, fullAuth, &pluginv1.ClearAuthAccountRequest{SecretKey: "github_token"}); err != nil {
		t.Fatalf("ClearAuthAccountForAuth failed: %v", err)
	}
	afterClear, err := hub.GetAuthAccountForAuth(ctx, fullAuth, &pluginv1.GetAuthAccountRequest{SecretKey: "github_token"})
	if err != nil || afterClear.GetConfigured() {
		t.Fatalf("expected Configured=false after ClearAuthAccount, got %+v err=%v", afterClear, err)
	}
	notices.mu.Lock()
	stateNoticeCount := len(notices.states)
	notices.mu.Unlock()
	if stateNoticeCount < 2 {
		t.Fatalf("expected >=2 PluginStateChangedNotice events from Save/Clear, got %d", stateNoticeCount)
	}

	// 递增 GrantRevision（1 -> 2）后，持有旧修订号 (rev=1) 的上下文立即被拒。
	for range 2 {
		if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
			PluginId:           m.ID,
			Trusted:            true,
			Enabled:            true,
			GrantedPermissions: []string{"auth:account", "secret:github_token"},
		}); err != nil {
			t.Fatalf("SetPluginTrust: %v", err)
		}
	}
	if _, err := hub.GetAuthAccountForAuth(ctx, fullAuth, &pluginv1.GetAuthAccountRequest{SecretKey: "github_token"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected stale GrantRevision token to be rejected, got %v", err)
	}

	// 7. 符号链接防御：将 auth_accounts.json 替换为软链后，读/写均必须报错且绝不污染软链目标。
	victimFile := filepath.Join(t.TempDir(), "victim.json")
	if err := os.WriteFile(victimFile, []byte("DO_NOT_TOUCH"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(accPath)
	if err := os.Symlink(victimFile, accPath); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadPluginAuthAccounts(pluginDataDir); err == nil {
		t.Fatal("expected LoadPluginAuthAccounts to reject symlink")
	}
	if err := SavePluginAuthAccounts(pluginDataDir, map[string]*pluginv1.PluginAuthAccountMeta{
		"github_token": {AuthMethod: "pat"},
	}); err == nil {
		t.Fatal("expected SavePluginAuthAccounts to reject symlink")
	}
	victimBytes, _ := os.ReadFile(victimFile)
	if string(victimBytes) != "DO_NOT_TOUCH" {
		t.Fatalf("symlink target was modified: %q", string(victimBytes))
	}
}
