package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出插件认证账号脱敏元信息持久化（host.auth@v1）
// ==============================

const authAccountsFileName = "auth_accounts.json"

type pluginAuthAccountsFile struct {
	SchemaVersion int                              `json:"schema_version"`
	Accounts      map[string]pluginAuthAccountJSON `json:"accounts"`
}

// pluginAuthAccountJSON 仅承载脱敏后的账号展示元信息，物理结构上零明文密钥字段（spec/0005 §4.4 · design/0078 v2）。
type pluginAuthAccountJSON struct {
	Provider      string   `json:"provider,omitempty"`
	Host          string   `json:"host,omitempty"`
	AccountLogin  string   `json:"account_login,omitempty"`
	DisplayName   string   `json:"display_name,omitempty"`
	AuthMethod    string   `json:"auth_method,omitempty"`
	Scopes        []string `json:"scopes,omitempty"`
	UpdatedUnixMs int64    `json:"updated_unix_ms,omitempty"`
	ExpiresUnixMs int64    `json:"expires_unix_ms,omitempty"`
}

// SavePluginAuthAccounts 将按 secret_key 索引的脱敏账号元信息以 0600 权限原子写入 `<pluginDataDir>/auth_accounts.json`。
//
// 严格执行私有目录 0700 校验与 os.Lstat 常规文件检查，拒绝一切符号链接；该文件绝不包含任何明文访问令牌。
func SavePluginAuthAccounts(pluginDataDir string, accounts map[string]*pluginv1.PluginAuthAccountMeta) error {
	dir := strings.TrimSpace(pluginDataDir)
	if dir == "" {
		return errors.New("plugin data directory is empty")
	}
	if err := ensurePrivateRealDir(dir); err != nil {
		return err
	}

	target := filepath.Join(dir, authAccountsFileName)
	if st, err := os.Lstat(target); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
			return fmt.Errorf("auth accounts file %q must be a regular file (symlinks forbidden)", target)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat auth accounts file %q: %w", target, err)
	}

	clean := make(map[string]pluginAuthAccountJSON, len(accounts))
	for k, meta := range accounts {
		key := strings.TrimSpace(k)
		if key == "" || meta == nil {
			continue
		}
		clean[key] = authMetaToJSON(meta)
	}

	payload, err := json.MarshalIndent(pluginAuthAccountsFile{
		SchemaVersion: 1,
		Accounts:      clean,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal plugin auth accounts: %w", err)
	}
	payload = append(payload, '\n')

	tmp, err := os.CreateTemp(dir, ".auth-accounts-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp auth accounts file: %w", err)
	}
	tmpName := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpName)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp auth accounts file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp auth accounts file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp auth accounts file: %w", err)
	}
	if err := os.Rename(tmpName, target); err != nil {
		return fmt.Errorf("rename temp auth accounts file: %w", err)
	}
	cleanupTmp = false
	return nil
}

// LoadPluginAuthAccounts 读取 `<pluginDataDir>/auth_accounts.json` 中的脱敏账号元信息映射；文件不存在时返回空映射。
// 严格通过 os.Lstat 拒绝符号链接与非常规文件，并同时兼容带 schema_version 的信封格式与扁平键值格式。
func LoadPluginAuthAccounts(pluginDataDir string) (map[string]*pluginv1.PluginAuthAccountMeta, error) {
	dir := strings.TrimSpace(pluginDataDir)
	if dir == "" {
		return map[string]*pluginv1.PluginAuthAccountMeta{}, nil
	}
	target := filepath.Join(dir, authAccountsFileName)
	info, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]*pluginv1.PluginAuthAccountMeta{}, nil
		}
		return nil, fmt.Errorf("stat auth accounts file %q: %w", target, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("auth accounts file %q must be a regular file (symlinks forbidden)", target)
	}

	raw, err := os.ReadFile(target)
	if err != nil {
		return nil, fmt.Errorf("read auth accounts file %q: %w", target, err)
	}
	return parsePluginAuthAccountsPayload(raw)
}

// ==============================
// 导出 host.auth@v1 宿主回调处理器（3 个全 Unary RPC）
// ==============================

// GetAuthAccount 校验入站令牌后委托 [HostCallbackHub.GetAuthAccountForAuth]。
func (h *HostCallbackHub) GetAuthAccount(ctx context.Context, req *pluginv1.GetAuthAccountRequest) (*pluginv1.GetAuthAccountResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetAuthAccountForAuth(ctx, auth, req)
}

// GetAuthAccountForAuth 查询插件声明的 `secret:<secret_key>` 是否已配置凭据及其脱敏账号元信息（永不回传明文令牌）。
//
// 强制校验 `host.auth@v1`、`auth:account`、`secret:<secret_key>` 授权及活跃 `GrantRevision`；
// 当 `secrets.json` 已存在非空凭据但 `auth_accounts.json` 无对应记录时，返回 `{AuthMethod: "pat", UpdatedUnixMs: modMs}` 兜底。
func (h *HostCallbackHub) GetAuthAccountForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetAuthAccountRequest) (*pluginv1.GetAuthAccountResponse, error) {
	secretKey, err := h.validateHostAuthAccess(auth, req.GetSecretKey())
	if err != nil {
		return nil, err
	}
	dataDir := strings.TrimSpace(auth.DataDir)
	if dataDir != "" {
		h.authMu.Lock()
		secrets, modMs, secErr := LoadPluginSecretsWithMeta(dataDir)
		var accounts map[string]*pluginv1.PluginAuthAccountMeta
		var accErr error
		if secErr == nil {
			accounts, accErr = LoadPluginAuthAccounts(dataDir)
		}
		h.authMu.Unlock()

		if secErr != nil {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("read plugin secrets: %v", secErr))
		}
		if accErr != nil {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("read plugin auth accounts: %v", accErr))
		}

		if val, ok := secrets[secretKey]; ok && strings.TrimSpace(val) != "" {
			meta := cloneSanitizedAuthMeta(accounts[secretKey])
			if meta == nil {
				meta = &pluginv1.PluginAuthAccountMeta{
					AuthMethod:    "pat",
					UpdatedUnixMs: modMs,
				}
			} else {
				if meta.AuthMethod == "" {
					meta.AuthMethod = "pat"
				}
				if meta.UpdatedUnixMs <= 0 {
					meta.UpdatedUnixMs = modMs
				}
			}
			return &pluginv1.GetAuthAccountResponse{
				Configured: true,
				Account:    meta,
			}, nil
		}
	}

	if snap, disabled := h.resolveGHCLIAuthForPlugin(ctx, auth, secretKey); snap.Available && strings.TrimSpace(snap.Token) != "" {
		if !disabled {
			return &pluginv1.GetAuthAccountResponse{
				Configured: true,
				Account:    ghCLISnapshotToAccountMeta(snap, "gh_cli"),
			}, nil
		}
		return &pluginv1.GetAuthAccountResponse{
			Configured: false,
			Account:    ghCLISnapshotToAccountMeta(snap, "gh_cli_available"),
		}, nil
	}
	return &pluginv1.GetAuthAccountResponse{Configured: false}, nil
}

// SaveAuthAccount 校验入站令牌后委托 [HostCallbackHub.SaveAuthAccountForAuth]。
func (h *HostCallbackHub) SaveAuthAccount(ctx context.Context, req *pluginv1.SaveAuthAccountRequest) (*pluginv1.SaveAuthAccountResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.SaveAuthAccountForAuth(ctx, auth, req)
}

// SaveAuthAccountForAuth 校验 `host.auth@v1`、`auth:account` 与 `secret:<secret_key>` 授权后，
// 先将访问令牌原子写入 `0600` `secrets.json`，再将脱敏账号元信息原子写入 `0600` `auth_accounts.json`，
// 并广播插件状态变更通知供前端即时刷新（全程绝不在日志或元信息中保存明文令牌）。
func (h *HostCallbackHub) SaveAuthAccountForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.SaveAuthAccountRequest) (*pluginv1.SaveAuthAccountResponse, error) {
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "save auth account request is required")
	}
	secretKey, err := h.validateHostAuthAccess(auth, req.GetSecretKey())
	if err != nil {
		return nil, err
	}
	secretTrimmed := strings.TrimSpace(req.GetSecretValue())
	if secretTrimmed == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "secret_value is required")
	}
	dataDir := strings.TrimSpace(auth.DataDir)
	if dataDir == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "plugin data directory unavailable")
	}

	meta := cloneSanitizedAuthMeta(req.GetAccount())
	if meta == nil {
		meta = &pluginv1.PluginAuthAccountMeta{}
	}
	// 防御性脱敏：严禁插件将明文令牌误塞入展示登录名或昵称字段导致外泄。
	if meta.AccountLogin == req.GetSecretValue() || meta.AccountLogin == secretTrimmed {
		meta.AccountLogin = ""
	}
	if meta.DisplayName == req.GetSecretValue() || meta.DisplayName == secretTrimmed {
		meta.DisplayName = ""
	}
	if meta.UpdatedUnixMs <= 0 {
		meta.UpdatedUnixMs = time.Now().UnixMilli()
	}

	h.authMu.Lock()
	secrets, err := LoadPluginSecrets(dataDir)
	if err != nil {
		h.authMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("load plugin secrets: %v", err))
	}
	if secrets == nil {
		secrets = make(map[string]string)
	}
	secrets[secretKey] = req.GetSecretValue()
	if err := SavePluginSecrets(dataDir, secrets); err != nil {
		h.authMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("save plugin secrets: %v", err))
	}

	accounts, err := LoadPluginAuthAccounts(dataDir)
	if err != nil {
		h.authMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("load plugin auth accounts: %v", err))
	}
	if accounts == nil {
		accounts = make(map[string]*pluginv1.PluginAuthAccountMeta)
	}
	accounts[secretKey] = meta
	if err := SavePluginAuthAccounts(dataDir, accounts); err != nil {
		h.authMu.Unlock()
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("save plugin auth accounts: %v", err))
	}
	h.authMu.Unlock()

	h.notifyAuthChanged(auth, secretKey)
	h.emitStateChanged(auth, "auth_account_updated")
	return &pluginv1.SaveAuthAccountResponse{
		Ok:      true,
		Account: cloneSanitizedAuthMeta(meta),
	}, nil
}

// ClearAuthAccount 校验入站令牌后委托 [HostCallbackHub.ClearAuthAccountForAuth]。
func (h *HostCallbackHub) ClearAuthAccount(ctx context.Context, req *pluginv1.ClearAuthAccountRequest) (*pluginv1.ClearAuthAccountResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ClearAuthAccountForAuth(ctx, auth, req)
}

// ClearAuthAccountForAuth 校验 `host.auth@v1`、`auth:account` 与 `secret:<secret_key>` 授权后，
// 从 `secrets.json` 与 `auth_accounts.json` 原子移除对应键并广播状态变更通知。
func (h *HostCallbackHub) ClearAuthAccountForAuth(_ context.Context, auth *PluginSessionAuth, req *pluginv1.ClearAuthAccountRequest) (*pluginv1.ClearAuthAccountResponse, error) {
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "clear auth account request is required")
	}
	secretKey, err := h.validateHostAuthAccess(auth, req.GetSecretKey())
	if err != nil {
		return nil, err
	}
	dataDir := strings.TrimSpace(auth.DataDir)
	if dataDir != "" {
		h.authMu.Lock()
		secrets, secErr := LoadPluginSecrets(dataDir)
		if secErr != nil {
			h.authMu.Unlock()
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("load plugin secrets: %v", secErr))
		}
		if len(secrets) > 0 {
			delete(secrets, secretKey)
			if err := SavePluginSecrets(dataDir, secrets); err != nil {
				h.authMu.Unlock()
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("save plugin secrets: %v", err))
			}
		} else if st, statErr := os.Lstat(filepath.Join(dataDir, secretsFileName)); statErr == nil && (st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular()) {
			h.authMu.Unlock()
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, "secrets file must be a regular non-symlink file")
		}

		accounts, accErr := LoadPluginAuthAccounts(dataDir)
		if accErr != nil {
			h.authMu.Unlock()
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("load plugin auth accounts: %v", accErr))
		}
		if len(accounts) > 0 {
			delete(accounts, secretKey)
		}
		// 对 verdor-github/github_token 在同一把 authMu 锁内原子写入 gh_cli_disabled 标记，消除跨锁竞态窗口。
		if auth.PluginID == ghCLIPluginID && secretKey == ghCLISecretKey && h.ghCLIAuth != nil {
			if accounts == nil {
				accounts = make(map[string]*pluginv1.PluginAuthAccountMeta)
			}
			accounts[secretKey] = &pluginv1.PluginAuthAccountMeta{
				AuthMethod:    ghCLIDisabledAuthMethodMark,
				UpdatedUnixMs: time.Now().UnixMilli(),
			}
		}
		if len(accounts) > 0 {
			if err := SavePluginAuthAccounts(dataDir, accounts); err != nil {
				h.authMu.Unlock()
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("save plugin auth accounts: %v", err))
			}
		} else if _, statErr := os.Lstat(filepath.Join(dataDir, authAccountsFileName)); statErr == nil {
			if err := SavePluginAuthAccounts(dataDir, accounts); err != nil {
				h.authMu.Unlock()
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, fmt.Sprintf("save plugin auth accounts: %v", err))
			}
		}
		h.authMu.Unlock()
		if auth.PluginID == ghCLIPluginID && secretKey == ghCLISecretKey && h.ghCLIAuth != nil {
			h.setGHCLIDisabledSetting(dataDir, true)
			h.invalidateGHCLIAuthCache()
		}
	}

	h.notifyAuthChanged(auth, secretKey)
	h.emitStateChanged(auth, "auth_account_cleared")
	return &pluginv1.ClearAuthAccountResponse{Ok: true}, nil
}

// ==============================
// 私有权限校验、状态广播与元信息序列化辅助
// ==============================

func (h *HostCallbackHub) validateHostAuthAccess(auth *PluginSessionAuth, rawSecretKey string) (string, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return "", err
	}
	if !auth.Manifest.HasUsedAbility(pluginsdk.AbilityHostAuth) {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q did not declare %s", auth.PluginID, pluginsdk.AbilityHostAuth))
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostAuth, "auth:account") {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks auth:account permission (%s)", auth.PluginID, pluginsdk.AbilityHostAuth))
	}
	secretKey := strings.TrimSpace(rawSecretKey)
	if secretKey == "" {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "secret_key is required")
	}
	secretPerm := "secret:" + secretKey
	if !auth.Manifest.HasPermission(secretPerm) || !slices.Contains(auth.GrantedPermissions, secretPerm) {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks permission %q (%s)", auth.PluginID, secretPerm, pluginsdk.AbilityHostAuth))
	}
	return secretKey, nil
}

func (h *HostCallbackHub) emitStateChanged(auth *PluginSessionAuth, reason string) {
	if h == nil || h.notices == nil || auth == nil {
		return
	}
	h.notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
		PluginId:      auth.PluginID,
		WorkspaceRoot: auth.WorkspaceRoot,
		State:         corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_READY,
		Trusted:       true,
		Enabled:       true,
		Reason:        reason,
		GrantRevision: auth.Scope.GrantRevision,
		Severity:      "info",
	})
}

func parsePluginAuthAccountsPayload(raw []byte) (map[string]*pluginv1.PluginAuthAccountMeta, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return map[string]*pluginv1.PluginAuthAccountMeta{}, nil
	}

	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		return nil, err
	}
	if _, hasVer := probe["schema_version"]; hasVer {
		if _, hasAccounts := probe["accounts"]; hasAccounts {
			var env pluginAuthAccountsFile
			if err := json.Unmarshal(raw, &env); err != nil {
				return nil, err
			}
			return authJSONMapToProto(env.Accounts), nil
		}
	}

	var flat map[string]pluginAuthAccountJSON
	if err := json.Unmarshal(raw, &flat); err != nil {
		return nil, err
	}
	return authJSONMapToProto(flat), nil
}

func authMetaToJSON(meta *pluginv1.PluginAuthAccountMeta) pluginAuthAccountJSON {
	if meta == nil {
		return pluginAuthAccountJSON{}
	}
	var scopes []string
	for _, s := range meta.GetScopes() {
		if trimmed := strings.TrimSpace(s); trimmed != "" && !slices.Contains(scopes, trimmed) {
			scopes = append(scopes, trimmed)
		}
	}
	return pluginAuthAccountJSON{
		Provider:      strings.TrimSpace(meta.GetProvider()),
		Host:          strings.TrimSpace(meta.GetHost()),
		AccountLogin:  strings.TrimSpace(meta.GetAccountLogin()),
		DisplayName:   strings.TrimSpace(meta.GetDisplayName()),
		AuthMethod:    strings.TrimSpace(meta.GetAuthMethod()),
		Scopes:        scopes,
		UpdatedUnixMs: meta.GetUpdatedUnixMs(),
		ExpiresUnixMs: meta.GetExpiresUnixMs(),
	}
}

func authJSONToMeta(item pluginAuthAccountJSON) *pluginv1.PluginAuthAccountMeta {
	return &pluginv1.PluginAuthAccountMeta{
		Provider:      strings.TrimSpace(item.Provider),
		Host:          strings.TrimSpace(item.Host),
		AccountLogin:  strings.TrimSpace(item.AccountLogin),
		DisplayName:   strings.TrimSpace(item.DisplayName),
		AuthMethod:    strings.TrimSpace(item.AuthMethod),
		Scopes:        append([]string(nil), item.Scopes...),
		UpdatedUnixMs: item.UpdatedUnixMs,
		ExpiresUnixMs: item.ExpiresUnixMs,
	}
}

func authJSONMapToProto(in map[string]pluginAuthAccountJSON) map[string]*pluginv1.PluginAuthAccountMeta {
	out := make(map[string]*pluginv1.PluginAuthAccountMeta, len(in))
	for k, v := range in {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		out[key] = authJSONToMeta(v)
	}
	return out
}

func cloneSanitizedAuthMeta(meta *pluginv1.PluginAuthAccountMeta) *pluginv1.PluginAuthAccountMeta {
	if meta == nil {
		return nil
	}
	return authJSONToMeta(authMetaToJSON(meta))
}
