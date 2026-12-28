package plugin

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type stubGHCLIAuthProvider struct {
	snap GHCLIAuthSnapshot
}

func (s *stubGHCLIAuthProvider) Resolve(_ context.Context, ghHost string) GHCLIAuthSnapshot {
	cp := cloneGHCLISnapshot(s.snap)
	if cp.Host == "" {
		cp.Host = normalizeGHCLIHost(ghHost)
	}
	return cp
}

func (s *stubGHCLIAuthProvider) Invalidate() {}

func TestParseGHHostsYAMLAndStatusOutput(t *testing.T) {
	legacy := `
github.com:
    user: legacy_user
    oauth_token: gho_legacy_123
    git_protocol: https
ghe.corp.example:
    user: corp_user
    oauth_token: gho_corp_999
`
	gotLegacy := parseGHHostsYAML(legacy, "github.com")
	if gotLegacy.User != "legacy_user" || gotLegacy.OAuthToken != "gho_legacy_123" {
		t.Fatalf("unexpected legacy hosts.yml parse: %+v", gotLegacy)
	}
	gotGHE := parseGHHostsYAML(legacy, "https://ghe.corp.example")
	if gotGHE.User != "corp_user" || gotGHE.OAuthToken != "gho_corp_999" {
		t.Fatalf("unexpected GHE hosts.yml parse: %+v", gotGHE)
	}

	modern := `
github.com:
    git_protocol: https
    users:
        xiaolfeng:
            oauth_token: gho_modern_456
    user: xiaolfeng
`
	gotModern := parseGHHostsYAML(modern, "github.com")
	if gotModern.User != "xiaolfeng" || gotModern.OAuthToken != "gho_modern_456" {
		t.Fatalf("unexpected modern hosts.yml parse: %+v", gotModern)
	}

	statusOut := `github.com
  ✓ Logged in to github.com account xiaolfeng (keyring)
  - Active account: true
  - Token scopes: 'gist', 'read:org', 'repo', 'workflow'
`
	login, scopes := parseGHAuthStatusOutput(statusOut)
	if login != "xiaolfeng" || len(scopes) != 4 || scopes[2] != "repo" {
		t.Fatalf("unexpected gh auth status parse: login=%q scopes=%v", login, scopes)
	}

	// 多账号场景（P1-3）：活跃用户 xiaolfeng 令牌在 Keychain（hosts.yml 中为空），严禁抓取非活跃用户 work_user 的明文 token。
	multiAccount := `
github.com: # default github host
    git_protocol: https # prefer https
    users: # multiple accounts
        work_user:
            oauth_token: gho_work_secret # inline comment
        xiaolfeng: {}
    user: xiaolfeng # active switched account
`
	gotMulti := parseGHHostsYAML(multiAccount, "github.com")
	if gotMulti.User != "xiaolfeng" || gotMulti.OAuthToken != "" {
		t.Fatalf("expected active Keychain user without cross-account token leak, got %+v", gotMulti)
	}

	// 行尾注释剥离时必须保留单双引号内字面 `#`。
	commented := `
github.com: # comment
    user: "xiao#lfeng" # trailing
    oauth_token: "gho_tok#with_hash" # secret comment
`
	gotCommented := parseGHHostsYAML(commented, "github.com")
	if gotCommented.User != "xiao#lfeng" || gotCommented.OAuthToken != "gho_tok#with_hash" {
		t.Fatalf("unexpected inline comment parse: %+v", gotCommented)
	}
}

func TestReadGHHostsYMLEntryRejectsSymlinkAndPermSymmetryAndLogRedact(t *testing.T) {
	// 1. 拒绝符号链接 hosts.yml 与符号链接父目录。
	tmp := t.TempDir()
	realDir := filepath.Join(tmp, "real")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("mkdir realDir: %v", err)
	}
	realFile := filepath.Join(realDir, "hosts.yml")
	if err := os.WriteFile(realFile, []byte("github.com:\n  user: alice\n  oauth_token: gho_secret\n"), 0o600); err != nil {
		t.Fatalf("write realFile: %v", err)
	}
	if ent := readGHHostsYMLEntry(realFile, "github.com"); ent.User != "alice" || ent.OAuthToken != "gho_secret" {
		t.Fatalf("expected valid regular hosts.yml to load, got %+v", ent)
	}
	linkFile := filepath.Join(tmp, "hosts_link.yml")
	if err := os.Symlink(realFile, linkFile); err == nil {
		if ent := readGHHostsYMLEntry(linkFile, "github.com"); ent.OAuthToken != "" {
			t.Fatalf("expected symlink hosts.yml to be rejected, got %+v", ent)
		}
	}
	linkDir := filepath.Join(tmp, "gh_link_dir")
	if err := os.Symlink(realDir, linkDir); err == nil {
		if ent := readGHHostsYMLEntry(filepath.Join(linkDir, "hosts.yml"), "github.com"); ent.OAuthToken != "" {
			t.Fatalf("expected symlink parent dir to be rejected, got %+v", ent)
		}
	}

	// 2. 权限对称性（P2-2）：未授予 storage:own 但持有 auth:account + secret:github_token 时，断开后仍可重新启用本机 gh。
	ctx := context.Background()
	dataDir := t.TempDir()
	ghStub := &stubGHCLIAuthProvider{
		snap: GHCLIAuthSnapshot{Available: true, Host: "github.com", Login: "xiaolfeng", Token: "gho_sym_token"},
	}
	hub := NewHostCallbackHub(nil, nil, WithCallbackGHCLIAuth(ghStub))
	rawManifest := []byte(`{
		"schemaVersion": 1,
		"id": "verdor-github",
		"displayName": "GitHub",
		"version": "0.2.0",
		"runtime": {"kind": "builtin"},
		"abilities": {"uses": ["host.secret@v1", "host.auth@v1", "host.storage@v1"]},
		"permissions": ["secret:github_token", "auth:account", "storage:own"]
	}`)
	var manifest Manifest
	_ = json.Unmarshal(rawManifest, &manifest)
	authNoStorage := &PluginSessionAuth{
		PluginID:           "verdor-github",
		DataDir:            dataDir,
		Manifest:           &manifest,
		GrantedPermissions: []string{"secret:github_token", "auth:account"},
	}
	if _, err := hub.ClearAuthAccountForAuth(ctx, authNoStorage, &pluginv1.ClearAuthAccountRequest{SecretKey: "github_token"}); err != nil {
		t.Fatalf("ClearAuthAccountForAuth without storage:own failed: %v", err)
	}
	if _, err := hub.SetSettingForAuth(ctx, authNoStorage, &pluginv1.SetSettingRequest{Key: ghCLIDisabledSettingKey, ValueJson: "false"}); err != nil {
		t.Fatalf("re-enabling gh_cli_disabled without storage:own should succeed via auth:account symmetry, got %v", err)
	}
	secResp, err := hub.GetSecretForAuth(ctx, authNoStorage, &pluginv1.GetSecretRequest{Key: "github_token"})
	if err != nil || !secResp.GetFound() || secResp.GetValue() != "gho_sym_token" {
		t.Fatalf("expected gh token restored after re-enable without storage:own, got resp=%+v err=%v", secResp, err)
	}

	// 3. EmitPluginLogForAuth 必须脱敏日志消息与字段中的敏感令牌（P2-3）。
	if _, err := hub.EmitPluginLogForAuth(ctx, authNoStorage, &pluginv1.EmitPluginLogRequest{
		Level:   pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
		Message: "failed with Authorization: Bearer ghp_1234567890abcdefghijklmnop1234567890",
		Fields:  map[string]string{"url": "https://api.github.com/user?access_token=secret_tok_999"},
	}); err != nil {
		t.Fatalf("EmitPluginLogForAuth failed: %v", err)
	}
	logs := hub.RecentPluginLogs("verdor-github", 5)
	if len(logs) == 0 || strings.Contains(logs[0].Message, "ghp_1234567890") || strings.Contains(logs[0].Fields["url"], "secret_tok_999") {
		t.Fatalf("expected EmitPluginLogForAuth to redact secrets, got %+v", logs)
	}
}

func TestHostAuth_GHCLIAutoReuseDisconnectOptOutAndPATOverride(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	ghStub := &stubGHCLIAuthProvider{
		snap: GHCLIAuthSnapshot{
			Available: true,
			Host:      "github.com",
			Login:     "xiaolfeng",
			Token:     "gho_from_local_gh_cli",
			Scopes:    []string{"repo", "read:user"},
		},
	}

	hub := NewHostCallbackHub(nil, nil, WithCallbackGHCLIAuth(ghStub))
	rawManifest := []byte(`{
		"schemaVersion": 1,
		"id": "verdor-github",
		"displayName": "GitHub",
		"version": "0.2.0",
		"runtime": {"kind": "builtin"},
		"abilities": {"uses": ["host.secret@v1", "host.auth@v1", "host.storage@v1"]},
		"permissions": ["secret:github_token", "auth:account", "storage:own"]
	}`)
	var manifest Manifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		t.Fatalf("unmarshal test manifest: %v", err)
	}
	auth := &PluginSessionAuth{
		PluginID:           "verdor-github",
		DataDir:            dataDir,
		Manifest:           &manifest,
		GrantedPermissions: []string{"secret:github_token", "auth:account", "storage:own"},
	}

	// 1. 隔离 secrets.json 为空时自动读取本机已登录 gh 凭据与脱敏账号信息。
	secResp, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "github_token"})
	if err != nil || !secResp.GetFound() || secResp.GetValue() != "gho_from_local_gh_cli" {
		t.Fatalf("expected auto-reused gh CLI token, got resp=%+v err=%v", secResp, err)
	}
	accResp, err := hub.GetAuthAccountForAuth(ctx, auth, &pluginv1.GetAuthAccountRequest{SecretKey: "github_token"})
	if err != nil || !accResp.GetConfigured() || accResp.GetAccount().GetAuthMethod() != "gh_cli" || accResp.GetAccount().GetAccountLogin() != "xiaolfeng" {
		t.Fatalf("expected gh_cli account metadata, got resp=%+v err=%v", accResp, err)
	}

	// 2. 用户断开连接后持久化禁用本机 gh 自动反弹，同时通过 gh_cli_available 告知界面仍可一键重连。
	if _, err := hub.ClearAuthAccountForAuth(ctx, auth, &pluginv1.ClearAuthAccountRequest{SecretKey: "github_token"}); err != nil {
		t.Fatalf("ClearAuthAccountForAuth failed: %v", err)
	}
	secAfterClear, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "github_token"})
	if err != nil || secAfterClear.GetFound() {
		t.Fatalf("expected secret not found after disconnect opt-out, got resp=%+v err=%v", secAfterClear, err)
	}
	accAfterClear, err := hub.GetAuthAccountForAuth(ctx, auth, &pluginv1.GetAuthAccountRequest{SecretKey: "github_token"})
	if err != nil || accAfterClear.GetConfigured() || accAfterClear.GetAccount().GetAuthMethod() != "gh_cli_available" {
		t.Fatalf("expected configured=false with gh_cli_available hint, got resp=%+v err=%v", accAfterClear, err)
	}

	// 3. 重新启用本机 gh 后立即可读；保存手动 PAT 后 PAT 优先于本机 gh。
	if _, err := hub.SetSettingForAuth(ctx, auth, &pluginv1.SetSettingRequest{Key: ghCLIDisabledSettingKey, ValueJson: "false"}); err != nil {
		t.Fatalf("re-enable gh cli failed: %v", err)
	}
	secReenabled, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "github_token"})
	if err != nil || !secReenabled.GetFound() || secReenabled.GetValue() != "gho_from_local_gh_cli" {
		t.Fatalf("expected gh CLI token after re-enable, got resp=%+v err=%v", secReenabled, err)
	}
	if _, err := hub.SaveAuthAccountForAuth(ctx, auth, &pluginv1.SaveAuthAccountRequest{
		SecretKey:   "github_token",
		SecretValue: "ghp_manual_override_token",
		Account:     &pluginv1.PluginAuthAccountMeta{Provider: "github", Host: "github.com", AccountLogin: "manual_user", AuthMethod: "pat"},
	}); err != nil {
		t.Fatalf("SaveAuthAccountForAuth failed: %v", err)
	}
	secPAT, err := hub.GetSecretForAuth(ctx, auth, &pluginv1.GetSecretRequest{Key: "github_token"})
	if err != nil || secPAT.GetValue() != "ghp_manual_override_token" {
		t.Fatalf("expected manual PAT to override gh CLI, got resp=%+v err=%v", secPAT, err)
	}

	// 4. 验证 Broker.GetPluginSecretStatus 与市场页一致透出本机 gh 连接状态。
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		GHCLIAuth:     ghStub,
	})
	defer func() { _ = broker.Close() }()
	var parsed Manifest
	_ = json.Unmarshal(rawManifest, &parsed)
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    &parsed,
		ManifestRaw: rawManifest,
		Server:      pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: "verdor-github"}),
	}); err != nil {
		t.Fatalf("RegisterBuiltin failed: %v", err)
	}
	stResp, err := broker.GetPluginSecretStatus(ctx, &corev1.GetPluginSecretStatusRequest{PluginId: "verdor-github"})
	if err != nil || len(stResp.GetKeys()) != 1 {
		t.Fatalf("GetPluginSecretStatus failed: resp=%+v err=%v", stResp, err)
	}
	ks := stResp.GetKeys()[0]
	if !ks.GetConfigured() || ks.GetAuthMethod() != "gh_cli" || ks.GetAccountLogin() != "xiaolfeng" {
		t.Fatalf("expected market secret status to reflect gh_cli @xiaolfeng, got %+v", ks)
	}
}
