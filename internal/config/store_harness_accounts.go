package config

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出外部智能体多账号配置与托管迁移方法（design/0068）
// ==============================

const (
	harnessAccountsRootDirName = "harness-accounts"
	maxHarnessAccountLabelLen  = 64
)

var _ contracts.HarnessAccountConfigManager = (*Manager)(nil)

// SupportedMultiAccountSupport 返回给定逻辑助手是否支持第一批官方隔离多账号能力（design/0068）。
// macOS 上的 Google Antigravity CLI（`agy`）将 OAuth 令牌固定存于系统默认 Keychain（`login.keychain-db`），
// 无视 `--gemini-dir` 与 `GEMINI_DIR`，因此 darwin 下诚实返回 UNSUPPORTED 以防跨账号静默串号。
func SupportedMultiAccountSupport(providerID string) corev1.HarnessMultiAccountSupport {
	switch contracts.NormalizeProviderID(providerID) {
	case "codex", "claude-code", "pi":
		return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_NATIVE_ISOLATED_DIR
	case "antigravity":
		if runtime.GOOS == "darwin" {
			return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_UNSUPPORTED
		}
		return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_NATIVE_ISOLATED_DIR
	default:
		return corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_UNSUPPORTED
	}
}

// HarnessAccountDir 返回指定受管非默认账号的 0700 独立隔离目录绝对路径。
// 若 providerID 非法或 accountID 为 default/非法，返回错误。
func HarnessAccountDir(stateDir, providerID, accountID string) (string, error) {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return "", fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return "", err
	}
	aid := contracts.NormalizeAccountID(accountID)
	if err := contracts.ValidateManagedAccountID(aid); err != nil {
		return "", err
	}
	base := strings.TrimSpace(stateDir)
	if base == "" {
		return "", fmt.Errorf("%w: state dir is empty", contracts.ErrConfigInvalid)
	}
	return filepath.Join(base, harnessAccountsRootDirName, pid, aid), nil
}

// RemoveHarnessAccountDir 在核验路径归属与非符号链接后，安全清理指定受管非默认账号的独立隔离目录。
func RemoveHarnessAccountDir(stateDir, providerID, accountID string) error {
	target, err := HarnessAccountDir(stateDir, providerID, accountID)
	if err != nil {
		return err
	}
	root := filepath.Join(strings.TrimSpace(stateDir), harnessAccountsRootDirName)
	provDir := filepath.Join(root, contracts.NormalizeProviderID(providerID))
	for _, p := range []string{root, provDir, target} {
		info, lerr := os.Lstat(p)
		if errors.Is(lerr, os.ErrNotExist) {
			if p == target {
				return nil
			}
			return nil
		}
		if lerr != nil {
			return fmt.Errorf("lstat %s: %w", p, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: refusing to follow symlink %s", contracts.ErrConfigInvalid, p)
		}
	}
	return removeSubtreeNoFollow(target)
}

// ListHarnessAccounts 返回指定引擎的默认账号 ID 与规范账号列表（始终包含首位 "default" 宿主账号）。
func (m *Manager) ListHarnessAccounts(_ context.Context, providerID string) (string, []contracts.HarnessAccountConfig, error) {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return "", nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return "", nil, err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return "", nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return "", nil, err
	}
	entry := lookupHarnessEntry(cfg, pid)
	defaultID, accounts := normalizeHarnessAccounts(entry)
	return defaultID, accounts, nil
}

// CreateHarnessAccount 为支持多账号的外部引擎生成新 acct_* 账号、创建 0700 独立隔离目录并原子持久化。
func (m *Manager) CreateHarnessAccount(_ context.Context, spec contracts.CreateHarnessAccountSpec) (*contracts.HarnessAccountConfig, []string, string, error) {
	pid := contracts.NormalizeProviderID(spec.ProviderID)
	if pid == "" {
		return nil, nil, "", fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return nil, nil, "", err
	}
	if SupportedMultiAccountSupport(pid) != corev1.HarnessMultiAccountSupport_HARNESS_MULTI_ACCOUNT_SUPPORT_NATIVE_ISOLATED_DIR {
		if pid == "antigravity" && runtime.GOOS == "darwin" {
			return nil, nil, "", fmt.Errorf("%w: 当前 macOS 上的 Google Antigravity CLI 将登录凭据统一保存在系统钥匙串，暂不支持在同一系统用户下添加多个独立账号", contracts.ErrUnsupported)
		}
		return nil, nil, "", fmt.Errorf("%w: provider %q does not support managed multi-account isolation", contracts.ErrUnsupported, pid)
	}

	label := strings.TrimSpace(spec.Label)
	if label == "" {
		return nil, nil, "", fmt.Errorf("%w: account label is required", contracts.ErrInvalidArgument)
	}
	if utf8.RuneCountInString(label) > maxHarnessAccountLabelLen {
		return nil, nil, "", fmt.Errorf("%w: account label exceeds %d characters", contracts.ErrInvalidArgument, maxHarnessAccountLabelLen)
	}

	kind := strings.ToLower(strings.TrimSpace(spec.Kind))
	authMode := strings.ToLower(strings.TrimSpace(spec.AuthMode))
	if kind == "" {
		if len(spec.Env) > 0 || authMode == contracts.HarnessAccountAuthModeEnvProfile {
			kind = contracts.HarnessAccountKindEnvProfile
		} else {
			kind = contracts.HarnessAccountKindManagedIsolated
		}
	}
	if kind != contracts.HarnessAccountKindManagedIsolated && kind != contracts.HarnessAccountKindEnvProfile {
		return nil, nil, "", fmt.Errorf("%w: invalid managed account kind %q", contracts.ErrInvalidArgument, spec.Kind)
	}
	if authMode == "" {
		if kind == contracts.HarnessAccountKindEnvProfile {
			authMode = contracts.HarnessAccountAuthModeEnvProfile
		} else {
			authMode = contracts.HarnessAccountAuthModeOAuth
		}
	}
	if authMode != contracts.HarnessAccountAuthModeOAuth && authMode != contracts.HarnessAccountAuthModeEnvProfile {
		return nil, nil, "", fmt.Errorf("%w: invalid account auth_mode %q", contracts.ErrInvalidArgument, spec.AuthMode)
	}

	cleanedEnv := sanitizeAccountEnvMap(spec.Env)
	if len(cleanedEnv) > 0 {
		if err := validateHarnessAccountAuthRecord(pid, "new", contracts.HarnessAccountAuthConfig{Env: cleanedEnv}); err != nil {
			return nil, nil, "", err
		}
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, nil, "", err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, nil, "", err
	}
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}
	entry, existed := lookupHarnessEntryWithFound(cfg, pid)
	if !existed {
		entry.Enabled = true
	}

	existingIDs := make(map[string]struct{}, len(entry.Accounts)+1)
	existingIDs[contracts.DefaultHarnessAccountID] = struct{}{}
	for _, a := range entry.Accounts {
		existingIDs[contracts.NormalizeAccountID(a.AccountID)] = struct{}{}
	}
	accountID, err := generateUniqueAccountID(existingIDs)
	if err != nil {
		return nil, nil, "", err
	}

	isolatedDir, err := m.ensureAccountIsolationDir(pid, accountID, spec.CopyModelsTemplate)
	if err != nil {
		return nil, nil, "", err
	}

	nowMs := m.now().UnixMilli()
	acct := contracts.HarnessAccountConfig{
		AccountID:     accountID,
		Label:         label,
		Kind:          kind,
		AuthMode:      authMode,
		Enabled:       true,
		CreatedUnixMs: nowMs,
	}

	// 持久化非密配置前确保 auth.json 写入成功（若有 env），避免出现悬空半写态。
	var (
		envKeys  []string
		authHint string
	)
	if len(cleanedEnv) > 0 {
		authCfg, rawTop, aerr := m.readAuthUnlocked()
		if aerr != nil {
			_ = RemoveHarnessAccountDir(m.paths.StateDir, pid, accountID)
			return nil, nil, "", aerr
		}
		if authCfg.HarnessAccounts == nil {
			authCfg.HarnessAccounts = make(map[string]map[string]contracts.HarnessAccountAuthConfig)
		}
		if authCfg.HarnessAccounts[pid] == nil {
			authCfg.HarnessAccounts[pid] = make(map[string]contracts.HarnessAccountAuthConfig)
		}
		authCfg.HarnessAccounts[pid][accountID] = contracts.HarnessAccountAuthConfig{Env: cleanedEnv}
		if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
			_ = RemoveHarnessAccountDir(m.paths.StateDir, pid, accountID)
			return nil, nil, "", err
		}
		envKeys, authHint = summarizeAccountEnv(cleanedEnv)
	}

	entry.Accounts = append(entry.Accounts, acct)
	if spec.SetAsDefault {
		entry.DefaultAccountID = accountID
	} else if strings.TrimSpace(entry.DefaultAccountID) == "" {
		entry.DefaultAccountID = contracts.DefaultHarnessAccountID
	}
	storeHarnessEntry(cfg, pid, entry)
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		_ = RemoveHarnessAccountDir(m.paths.StateDir, pid, accountID)
		_ = isolatedDir
		return nil, nil, "", err
	}

	cloned := cloneHarnessAccountConfig(acct)
	return &cloned, envKeys, authHint, nil
}

// UpdateHarnessAccount 增量修改指定账号的别名、启用开关或 auth.json 环境变量凭据。
func (m *Manager) UpdateHarnessAccount(_ context.Context, spec contracts.UpdateHarnessAccountSpec) (*contracts.HarnessAccountConfig, []string, string, error) {
	pid := contracts.NormalizeProviderID(spec.ProviderID)
	if pid == "" {
		return nil, nil, "", fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return nil, nil, "", err
	}
	aid := contracts.NormalizeAccountID(spec.AccountID)
	if aid != contracts.DefaultHarnessAccountID {
		if err := contracts.ValidateManagedAccountID(aid); err != nil {
			return nil, nil, "", err
		}
	}
	if spec.Label != nil {
		trimmed := strings.TrimSpace(*spec.Label)
		if trimmed == "" {
			return nil, nil, "", fmt.Errorf("%w: account label cannot be empty", contracts.ErrInvalidArgument)
		}
		if utf8.RuneCountInString(trimmed) > maxHarnessAccountLabelLen {
			return nil, nil, "", fmt.Errorf("%w: account label exceeds %d characters", contracts.ErrInvalidArgument, maxHarnessAccountLabelLen)
		}
	}
	if aid == contracts.DefaultHarnessAccountID && spec.Enabled != nil && !*spec.Enabled {
		return nil, nil, "", fmt.Errorf("%w: host default account cannot be disabled", contracts.ErrPreconditionFailed)
	}
	if aid == contracts.DefaultHarnessAccountID && (len(spec.Env) > 0 || len(spec.UnsetEnvKeys) > 0) {
		return nil, nil, "", fmt.Errorf("%w: host default account does not store env_profile secrets", contracts.ErrPreconditionFailed)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, nil, "", err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, nil, "", err
	}
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}
	entry, existed := lookupHarnessEntryWithFound(cfg, pid)
	if !existed {
		entry.Enabled = true
	}

	idx := -1
	for i := range entry.Accounts {
		if contracts.NormalizeAccountID(entry.Accounts[i].AccountID) == aid {
			idx = i
			break
		}
	}
	if idx < 0 {
		if aid != contracts.DefaultHarnessAccountID {
			return nil, nil, "", fmt.Errorf("%w: harness account %s/%s not found", contracts.ErrNotFound, pid, aid)
		}
		// 首次修改默认账号别名时，将规范 default 条目落盘保留自定义展示名。
		entry.Accounts = append([]contracts.HarnessAccountConfig{defaultHostAccountConfig()}, entry.Accounts...)
		idx = 0
	}

	target := entry.Accounts[idx]
	if spec.Label != nil {
		target.Label = strings.TrimSpace(*spec.Label)
	}
	if spec.Enabled != nil {
		target.Enabled = *spec.Enabled
	}
	entry.Accounts[idx] = target

	if !target.Enabled && contracts.NormalizeAccountID(entry.DefaultAccountID) == aid {
		entry.DefaultAccountID = contracts.DefaultHarnessAccountID
	}

	var (
		envKeys  []string
		authHint string
	)
	authCfg, rawTop, aerr := m.readAuthUnlocked()
	if aerr != nil {
		return nil, nil, "", aerr
	}
	if len(spec.Env) > 0 || len(spec.UnsetEnvKeys) > 0 {
		var existingEnv map[string]string
		if acctMap := authCfg.HarnessAccounts[pid]; acctMap != nil {
			existingEnv = acctMap[aid].Env
		}
		merged := mergeStringMapWithUnset(existingEnv, sanitizeAccountEnvMap(spec.Env), spec.UnsetEnvKeys)
		if len(merged) > 0 {
			if err := validateHarnessAccountAuthRecord(pid, aid, contracts.HarnessAccountAuthConfig{Env: merged}); err != nil {
				return nil, nil, "", err
			}
			if authCfg.HarnessAccounts == nil {
				authCfg.HarnessAccounts = make(map[string]map[string]contracts.HarnessAccountAuthConfig)
			}
			if authCfg.HarnessAccounts[pid] == nil {
				authCfg.HarnessAccounts[pid] = make(map[string]contracts.HarnessAccountAuthConfig)
			}
			authCfg.HarnessAccounts[pid][aid] = contracts.HarnessAccountAuthConfig{Env: merged}
		} else if authCfg.HarnessAccounts[pid] != nil {
			delete(authCfg.HarnessAccounts[pid], aid)
			if len(authCfg.HarnessAccounts[pid]) == 0 {
				delete(authCfg.HarnessAccounts, pid)
			}
		}
		if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
			return nil, nil, "", err
		}
		envKeys, authHint = summarizeAccountEnv(merged)
	} else if acctMap := authCfg.HarnessAccounts[pid]; acctMap != nil {
		envKeys, authHint = summarizeAccountEnv(acctMap[aid].Env)
	}

	storeHarnessEntry(cfg, pid, entry)
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, nil, "", err
	}

	cloned := cloneHarnessAccountConfig(target)
	return &cloned, envKeys, authHint, nil
}

// DeleteHarnessAccount 移除非默认受管账号配置及 auth.json 凭据，若其曾为默认账号则自动回落 "default"。
func (m *Manager) DeleteHarnessAccount(_ context.Context, providerID, accountID string) (bool, string, string, error) {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return false, "", "", fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return false, "", "", err
	}
	aid := contracts.NormalizeAccountID(accountID)
	if aid == contracts.DefaultHarnessAccountID {
		return false, "", "", fmt.Errorf("%w: host default account cannot be deleted", contracts.ErrPreconditionFailed)
	}
	if err := contracts.ValidateManagedAccountID(aid); err != nil {
		return false, "", "", err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return false, "", "", err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return false, "", "", err
	}
	entry := lookupHarnessEntry(cfg, pid)
	foundIdx := -1
	for i := range entry.Accounts {
		if contracts.NormalizeAccountID(entry.Accounts[i].AccountID) == aid {
			foundIdx = i
			break
		}
	}

	isolatedDir, _ := HarnessAccountDir(m.paths.StateDir, pid, aid)
	if foundIdx < 0 {
		return false, contracts.NormalizeAccountID(entry.DefaultAccountID), isolatedDir, nil
	}

	entry.Accounts = append(entry.Accounts[:foundIdx], entry.Accounts[foundIdx+1:]...)
	if len(entry.Accounts) == 0 {
		entry.Accounts = nil
	}
	if contracts.NormalizeAccountID(entry.DefaultAccountID) == aid {
		entry.DefaultAccountID = contracts.DefaultHarnessAccountID
	}
	fallbackDefault := contracts.NormalizeAccountID(entry.DefaultAccountID)

	// 同步清理 auth.json 中的对应凭据分区。
	authCfg, rawTop, aerr := m.readAuthUnlocked()
	if aerr != nil {
		return false, "", "", aerr
	}
	if acctMap := authCfg.HarnessAccounts[pid]; acctMap != nil {
		if _, hasSecret := acctMap[aid]; hasSecret {
			delete(acctMap, aid)
			if len(acctMap) == 0 {
				delete(authCfg.HarnessAccounts, pid)
			}
			if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
				return false, "", "", err
			}
		}
	}

	storeHarnessEntry(cfg, pid, entry)
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return false, "", "", err
	}
	return true, fallbackDefault, isolatedDir, nil
}

// SetDefaultHarnessAccount 将指定账号设为该引擎的默认建会账号。
func (m *Manager) SetDefaultHarnessAccount(_ context.Context, providerID, accountID string) (string, error) {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return "", fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return "", err
	}
	aid := contracts.NormalizeAccountID(accountID)
	if aid != contracts.DefaultHarnessAccountID {
		if err := contracts.ValidateManagedAccountID(aid); err != nil {
			return "", err
		}
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return "", err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return "", err
	}
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}
	entry, existed := lookupHarnessEntryWithFound(cfg, pid)
	if !existed {
		entry.Enabled = true
	}

	if aid != contracts.DefaultHarnessAccountID {
		var found *contracts.HarnessAccountConfig
		for i := range entry.Accounts {
			if contracts.NormalizeAccountID(entry.Accounts[i].AccountID) == aid {
				found = &entry.Accounts[i]
				break
			}
		}
		if found == nil {
			return "", fmt.Errorf("%w: harness account %s/%s not found", contracts.ErrNotFound, pid, aid)
		}
		if !found.Enabled {
			return "", fmt.Errorf("%w: disabled harness account %s/%s cannot be set as default", contracts.ErrPreconditionFailed, pid, aid)
		}
	}

	entry.DefaultAccountID = aid
	storeHarnessEntry(cfg, pid, entry)
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return "", err
	}
	return aid, nil
}

// ResolveHarnessAccountRuntime 解析指定 (providerID, accountID) 的隔离目录与展开后的内存环境变量。
func (m *Manager) ResolveHarnessAccountRuntime(_ context.Context, providerID, accountID string) (*contracts.ResolvedHarnessAccount, error) {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return nil, err
	}
	aid := contracts.NormalizeAccountID(accountID)
	if aid != contracts.DefaultHarnessAccountID {
		if err := contracts.ValidateManagedAccountID(aid); err != nil {
			return nil, err
		}
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	entry := lookupHarnessEntry(cfg, pid)

	if aid == contracts.DefaultHarnessAccountID {
		label := contracts.DefaultHarnessAccountLabel
		for _, a := range entry.Accounts {
			if contracts.NormalizeAccountID(a.AccountID) == contracts.DefaultHarnessAccountID && strings.TrimSpace(a.Label) != "" {
				label = strings.TrimSpace(a.Label)
				break
			}
		}
		return &contracts.ResolvedHarnessAccount{
			ProviderID: pid,
			AccountID:  contracts.DefaultHarnessAccountID,
			Label:      label,
			Kind:       contracts.HarnessAccountKindHostDefault,
			AuthMode:   contracts.HarnessAccountAuthModeOAuth,
		}, nil
	}

	var matched *contracts.HarnessAccountConfig
	for i := range entry.Accounts {
		if contracts.NormalizeAccountID(entry.Accounts[i].AccountID) == aid {
			cp := entry.Accounts[i]
			matched = &cp
			break
		}
	}
	if matched == nil {
		return nil, fmt.Errorf("%w: harness account %s/%s not found", contracts.ErrNotFound, pid, aid)
	}
	if !matched.Enabled {
		return nil, fmt.Errorf("%w: harness account %s/%s is disabled", contracts.ErrPreconditionFailed, pid, aid)
	}

	isolatedDir, err := m.ensureAccountIsolationDir(pid, aid, false)
	if err != nil {
		return nil, err
	}

	authCfg, _, err := m.readAuthUnlocked()
	if err != nil {
		return nil, err
	}
	var resolvedEnv map[string]string
	if acctMap := authCfg.HarnessAccounts[pid]; acctMap != nil {
		if rec, ok := acctMap[aid]; ok && len(rec.Env) > 0 {
			resolvedEnv = make(map[string]string, len(rec.Env))
			for k, rawVal := range rec.Env {
				val, rerr := resolveCredentialValue(rawVal)
				if rerr != nil {
					return nil, fmt.Errorf("%w: harness_accounts.%s.%s env %q: %v", contracts.ErrConfigInvalid, pid, aid, k, rerr)
				}
				resolvedEnv[k] = val
			}
		}
	}

	authMode := matched.AuthMode
	if authMode == "" {
		if matched.Kind == contracts.HarnessAccountKindEnvProfile {
			authMode = contracts.HarnessAccountAuthModeEnvProfile
		} else {
			authMode = contracts.HarnessAccountAuthModeOAuth
		}
	}

	return &contracts.ResolvedHarnessAccount{
		ProviderID:  pid,
		AccountID:   aid,
		Label:       matched.Label,
		Kind:        matched.Kind,
		AuthMode:    authMode,
		IsolatedDir: isolatedDir,
		Env:         resolvedEnv,
	}, nil
}

// UpdateHarnessAccountObservedIdentity 回写登录或配额探针观测到的只读脱敏身份与订阅套餐标签。
func (m *Manager) UpdateHarnessAccountObservedIdentity(_ context.Context, providerID, accountID, maskedIdentity, planLabel string) error {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return nil
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return err
	}
	aid := contracts.NormalizeAccountID(accountID)
	if aid != contracts.DefaultHarnessAccountID {
		if err := contracts.ValidateManagedAccountID(aid); err != nil {
			return err
		}
	}

	trimmedIdentity := strings.TrimSpace(maskedIdentity)
	trimmedPlan := strings.TrimSpace(planLabel)

	unlock, err := m.lockConfig()
	if err != nil {
		return err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return err
	}
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}
	entry, existed := lookupHarnessEntryWithFound(cfg, pid)
	if !existed {
		if trimmedIdentity == "" && trimmedPlan == "" {
			return nil
		}
		entry.Enabled = true
	}

	idx := -1
	for i := range entry.Accounts {
		if contracts.NormalizeAccountID(entry.Accounts[i].AccountID) == aid {
			idx = i
			break
		}
	}
	if idx < 0 {
		if aid != contracts.DefaultHarnessAccountID {
			return nil
		}
		if trimmedIdentity == "" && trimmedPlan == "" {
			return nil
		}
		entry.Accounts = append([]contracts.HarnessAccountConfig{defaultHostAccountConfig()}, entry.Accounts...)
		idx = 0
	}

	changed := false
	if trimmedIdentity != "" && entry.Accounts[idx].MaskedIdentity != trimmedIdentity {
		entry.Accounts[idx].MaskedIdentity = trimmedIdentity
		changed = true
	}
	if trimmedPlan != "" && entry.Accounts[idx].PlanLabel != trimmedPlan {
		entry.Accounts[idx].PlanLabel = trimmedPlan
		changed = true
	}
	nowMs := m.now().UnixMilli()
	if changed || entry.Accounts[idx].LastUsedUnixMs == 0 {
		entry.Accounts[idx].LastUsedUnixMs = nowMs
		changed = true
	}
	if !changed {
		return nil
	}
	storeHarnessEntry(cfg, pid, entry)
	return m.writeSettingsUnlocked(cfg)
}

// HarnessAccountAuthSummary 返回指定账号在 auth.json 中配置的脱敏 env_keys 与掩码提示。
func (m *Manager) HarnessAccountAuthSummary(_ context.Context, providerID, accountID string) ([]string, string, bool, error) {
	pid := contracts.NormalizeProviderID(providerID)
	aid := contracts.NormalizeAccountID(accountID)
	if pid == "" {
		return nil, "", false, nil
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, "", false, err
	}
	defer unlock()

	authCfg, _, err := m.readAuthUnlocked()
	if err != nil {
		return nil, "", false, err
	}
	acctMap := authCfg.HarnessAccounts[pid]
	if acctMap == nil {
		return nil, "", false, nil
	}
	rec, ok := acctMap[aid]
	if !ok || len(rec.Env) == 0 {
		return nil, "", false, nil
	}
	keys, hint := summarizeAccountEnv(rec.Env)
	return keys, hint, len(keys) > 0, nil
}

// MigrateManagedHarnessConfigToSystem 在卸载托管版切换至本机版时保留引擎核心配置并清除托管运行偏好。
func (m *Manager) MigrateManagedHarnessConfigToSystem(_ context.Context, providerID, managedDir string) ([]string, error) {
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := ValidateProviderIDKey(pid); err != nil {
		return nil, err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	entry, existed := lookupHarnessEntryWithFound(cfg, pid)
	if !existed {
		return []string{"enabled"}, nil
	}

	migrated := []string{"enabled"}
	if strings.TrimSpace(entry.IsolationMode) != "" {
		migrated = append(migrated, "isolation_mode")
	}
	if strings.TrimSpace(entry.DefaultPermissionMode) != "" {
		migrated = append(migrated, "default_permission_mode")
	}
	if len(entry.Accounts) > 0 || strings.TrimSpace(entry.DefaultAccountID) != "" {
		migrated = append(migrated, "accounts")
	}

	mutated := false
	// 1. 清除托管优先选项 prefer_source=managed 与按需托管拉起 launch_mode（npx/uvx），保留其余引擎专属 options。
	if len(entry.Options) > 0 {
		if strings.EqualFold(strings.TrimSpace(entry.Options["prefer_source"]), "managed") {
			delete(entry.Options, "prefer_source")
			mutated = true
		}
		if lm := strings.ToLower(strings.TrimSpace(entry.Options["launch_mode"])); lm == "npx" || lm == "uvx" || lm == "on_demand" {
			delete(entry.Options, "launch_mode")
			mutated = true
		}
		if len(entry.Options) == 0 {
			entry.Options = nil
		} else {
			migrated = append(migrated, "options")
		}
	}

	// 2. 若 binary_path 指向被删除的托管目录内部，则清空以回落探测本机程序。
	if bp := strings.TrimSpace(entry.BinaryPath); bp != "" && strings.TrimSpace(managedDir) != "" {
		cleanManaged := filepath.Clean(managedDir)
		cleanBP := filepath.Clean(bp)
		if cleanBP == cleanManaged || strings.HasPrefix(cleanBP, cleanManaged+string(filepath.Separator)) {
			entry.BinaryPath = ""
			mutated = true
		} else {
			migrated = append(migrated, "binary_path")
		}
	}

	if mutated {
		storeHarnessEntry(cfg, pid, entry)
		if err := m.writeSettingsUnlocked(cfg); err != nil {
			return nil, err
		}
	}
	return migrated, nil
}

// ==============================
// 私有账号规范化、隔离目录与无符号链接清理助手
// ==============================

func defaultHostAccountConfig() contracts.HarnessAccountConfig {
	return contracts.HarnessAccountConfig{
		AccountID: contracts.DefaultHarnessAccountID,
		Label:     contracts.DefaultHarnessAccountLabel,
		Kind:      contracts.HarnessAccountKindHostDefault,
		AuthMode:  contracts.HarnessAccountAuthModeOAuth,
		Enabled:   true,
	}
}

func lookupHarnessEntry(cfg *contracts.SettingsConfig, pid string) contracts.HarnessConfigEntry {
	entry, _ := lookupHarnessEntryWithFound(cfg, pid)
	return entry
}

func lookupHarnessEntryWithFound(cfg *contracts.SettingsConfig, pid string) (contracts.HarnessConfigEntry, bool) {
	if cfg == nil || len(cfg.Harnesses) == 0 {
		return contracts.HarnessConfigEntry{}, false
	}
	if entry, ok := cfg.Harnesses[pid]; ok {
		return entry, true
	}
	if pid == "claude-code" {
		if legacy, ok := cfg.Harnesses["claude_code"]; ok {
			return legacy, true
		}
	}
	return contracts.HarnessConfigEntry{}, false
}

func storeHarnessEntry(cfg *contracts.SettingsConfig, pid string, entry contracts.HarnessConfigEntry) {
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}
	cfg.Harnesses[pid] = entry
	if pid == "claude-code" {
		delete(cfg.Harnesses, "claude_code")
	}
}

func normalizeHarnessAccounts(entry contracts.HarnessConfigEntry) (string, []contracts.HarnessAccountConfig) {
	defaultAcct := defaultHostAccountConfig()
	managed := make([]contracts.HarnessAccountConfig, 0, len(entry.Accounts))
	seen := map[string]struct{}{contracts.DefaultHarnessAccountID: {}}

	for _, raw := range entry.Accounts {
		aid := contracts.NormalizeAccountID(raw.AccountID)
		if aid == contracts.DefaultHarnessAccountID {
			if strings.TrimSpace(raw.Label) != "" {
				defaultAcct.Label = strings.TrimSpace(raw.Label)
			}
			defaultAcct.MaskedIdentity = strings.TrimSpace(raw.MaskedIdentity)
			defaultAcct.PlanLabel = strings.TrimSpace(raw.PlanLabel)
			defaultAcct.CreatedUnixMs = raw.CreatedUnixMs
			defaultAcct.LastUsedUnixMs = raw.LastUsedUnixMs
			if len(raw.Options) > 0 {
				defaultAcct.Options = maps.Clone(raw.Options)
			}
			continue
		}
		if _, dup := seen[aid]; dup {
			continue
		}
		if contracts.ValidateManagedAccountID(aid) != nil {
			continue
		}
		seen[aid] = struct{}{}
		cloned := cloneHarnessAccountConfig(raw)
		cloned.AccountID = aid
		if strings.TrimSpace(cloned.Label) == "" {
			cloned.Label = aid
		}
		if cloned.Kind == "" {
			cloned.Kind = contracts.HarnessAccountKindManagedIsolated
		}
		if cloned.AuthMode == "" {
			if cloned.Kind == contracts.HarnessAccountKindEnvProfile {
				cloned.AuthMode = contracts.HarnessAccountAuthModeEnvProfile
			} else {
				cloned.AuthMode = contracts.HarnessAccountAuthModeOAuth
			}
		}
		managed = append(managed, cloned)
	}

	out := make([]contracts.HarnessAccountConfig, 0, 1+len(managed))
	out = append(out, defaultAcct)
	out = append(out, managed...)

	defaultID := contracts.NormalizeAccountID(entry.DefaultAccountID)
	validDefault := false
	for _, a := range out {
		if a.AccountID == defaultID && a.Enabled {
			validDefault = true
			break
		}
	}
	if !validDefault {
		defaultID = contracts.DefaultHarnessAccountID
	}
	return defaultID, out
}

func countEffectiveHarnessAccounts(accounts []contracts.HarnessAccountConfig) uint32 {
	seen := map[string]struct{}{contracts.DefaultHarnessAccountID: {}}
	for _, a := range accounts {
		aid := contracts.NormalizeAccountID(a.AccountID)
		if aid == contracts.DefaultHarnessAccountID {
			continue
		}
		if contracts.ValidateManagedAccountID(aid) == nil {
			seen[aid] = struct{}{}
		}
	}
	return uint32(len(seen))
}

func cloneHarnessAccountConfig(in contracts.HarnessAccountConfig) contracts.HarnessAccountConfig {
	out := in
	if len(in.Options) > 0 {
		out.Options = maps.Clone(in.Options)
	}
	return out
}

func sanitizeAccountEnvMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		out[trimmedKey] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func summarizeAccountEnv(env map[string]string) ([]string, string) {
	if len(env) == 0 {
		return nil, ""
	}
	keys := slices.Sorted(maps.Keys(env))
	hint := ""
	// 优先挑选 API Key / Token 相关变量生成脱敏提示，否则取首个键。
	for _, k := range keys {
		upper := strings.ToUpper(k)
		if strings.Contains(upper, "KEY") || strings.Contains(upper, "TOKEN") || strings.Contains(upper, "SECRET") {
			hint = FormatAPIKeyHint(env[k])
			break
		}
	}
	if hint == "" && len(keys) > 0 {
		hint = FormatAPIKeyHint(env[keys[0]])
	}
	return keys, hint
}

func generateUniqueAccountID(existing map[string]struct{}) (string, error) {
	for range 16 {
		var buf [4]byte
		if _, err := io.ReadFull(rand.Reader, buf[:]); err != nil {
			return "", fmt.Errorf("generate account id: %w", err)
		}
		candidate := "acct_" + hex.EncodeToString(buf[:])
		if _, dup := existing[candidate]; !dup {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("failed to allocate unique harness account id")
}

func (m *Manager) ensureAccountIsolationDir(providerID, accountID string, copyPiModels bool) (string, error) {
	rootDir := filepath.Join(m.paths.StateDir, harnessAccountsRootDirName)
	provDir := filepath.Join(rootDir, providerID)
	targetDir, err := HarnessAccountDir(m.paths.StateDir, providerID, accountID)
	if err != nil {
		return "", err
	}
	for _, d := range []string{rootDir, provDir, targetDir} {
		if err := ensurePrivateDir(d); err != nil {
			return "", err
		}
	}
	if providerID == "antigravity" {
		if err := ensurePrivateDir(filepath.Join(targetDir, ".gemini")); err != nil {
			return "", err
		}
	}
	if providerID == "pi" && copyPiModels && strings.TrimSpace(m.paths.HomeDir) != "" {
		srcModels := filepath.Join(m.paths.HomeDir, ".pi", "agent", "models.json")
		dstModels := filepath.Join(targetDir, "models.json")
		if _, dstErr := os.Lstat(dstModels); errors.Is(dstErr, os.ErrNotExist) {
			if info, srcErr := os.Lstat(srcModels); srcErr == nil && info.Mode().IsRegular() {
				if data, readErr := os.ReadFile(srcModels); readErr == nil && len(data) > 0 {
					_ = WriteFileAtomically(dstModels, data, sensitiveFilePerm)
				}
			}
		}
	}
	return targetDir, nil
}

// removeSubtreeNoFollow 自底向上递归删除目录树，遇到符号链接仅 unlink 链接本身，绝不跟随跨出受管根目录。
func removeSubtreeNoFollow(root string) error {
	info, err := os.Lstat(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("lstat %s: %w", root, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return os.Remove(root)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return fmt.Errorf("read dir %s: %w", root, err)
	}
	for _, ent := range entries {
		child := filepath.Join(root, ent.Name())
		if err := removeSubtreeNoFollow(child); err != nil {
			return err
		}
	}
	return os.Remove(root)
}
