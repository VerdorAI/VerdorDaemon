package config

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
)

var _ contracts.DirectClientTokenStore = (*Manager)(nil)

const directClientTokenTouchThrottle = time.Hour

// ==============================
// 导出凭据读写与运行时解析方法
// ==============================

// Auth 读取并校验 ~/.verdor/daemon/auth.json。
// 强制检查文件权限（无组/其他访问位）、禁止符号链接并校验 snake_case 键名，
// 文件尚不存在时返回空分区映射。
func (m *Manager) Auth(_ context.Context) (*contracts.AuthConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, _, err := m.readAuthUnlocked()
	return cfg, err
}

// ResolveModelAuth 按 design/0002 优先级解析 providerID 对应的模型认证凭据：
//
//  1. auth.json 中 models_provider[providerID]；
//  2. models.json 中 providers[providerID].api_key。
//
// 本方法绝不会回退使用 relay 或 direct 分区凭据，严禁 "!command" 命令执行格式，
// 对 "${ENV_VAR}" 执行严格展开（环境变量未设置或为空时返回 [contracts.ErrConfigInvalid]），
// 并拒绝已过期的 OAuth 访问令牌（返回 [contracts.ErrPreconditionFailed]）。
// providerID 为空返回 [contracts.ErrInvalidArgument]，均未配置时返回 [contracts.ErrPreconditionFailed]。
func (m *Manager) ResolveModelAuth(_ context.Context, providerID string) (*contracts.ModelProviderAuthConfig, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	authCfg, _, err := m.readAuthUnlocked()
	if err != nil {
		return nil, err
	}

	if rec, ok := authCfg.ModelsProvider[providerID]; ok {
		resolved, rerr := m.resolveProviderAuthRecord(providerID, rec)
		if rerr != nil {
			return nil, rerr
		}
		return resolved, nil
	}

	modelsCfg, _, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}
	if prov, ok := modelsCfg.Providers[providerID]; ok && strings.TrimSpace(prov.APIKey) != "" {
		resolvedKey, rerr := resolveCredentialValue(prov.APIKey)
		if rerr != nil {
			return nil, fmt.Errorf("%w: provider %q models.json api_key: %v", contracts.ErrConfigInvalid, providerID, rerr)
		}
		return &contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  resolvedKey,
		}, nil
	}

	return nil, fmt.Errorf("%w: no model credentials configured for provider %q", contracts.ErrPreconditionFailed, providerID)
}

// SetProviderAuth 仅更新 auth.json 中 models_provider[providerID] 分区条目，
// 完整保留 relay、direct、其他提供商及顶层未知字段，并原样落盘环境变量占位符 "${ENV_VAR}"。
func (m *Manager) SetProviderAuth(_ context.Context, providerID string, auth contracts.ModelProviderAuthConfig) error {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	if err := validateProviderAuthRecord(providerID, auth); err != nil {
		return err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return err
	}
	if authCfg.ModelsProvider == nil {
		authCfg.ModelsProvider = make(map[string]contracts.ModelProviderAuthConfig)
	}
	authCfg.ModelsProvider[providerID] = auth
	return m.writeAuthUnlocked(authCfg, rawTop)
}

// DeleteProviderAuth 仅从 auth.json 的 models_provider 分区删除 providerID 对应条目，
// 保留 relay、direct 及所有其他提供商记录不变；返回值表示该条目前是否实际存在并被移除。
func (m *Manager) DeleteProviderAuth(_ context.Context, providerID string) (bool, error) {
	providerID = strings.TrimSpace(providerID)
	if providerID == "" {
		return false, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return false, err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return false, err
	}
	if _, exists := authCfg.ModelsProvider[providerID]; !exists {
		return false, nil
	}
	delete(authCfg.ModelsProvider, providerID)
	if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
		return false, err
	}
	return true, nil
}

// UpsertDirectClientToken 按 client_id 单槽覆盖写入或续期一条直连客户端令牌哈希记录并原子落盘至 auth.json（0600）。
// 严格拒绝明文 vdir_ 令牌入盘，要求 TokenHashSHA256 为标准 64 位小写十六进制 SHA-256 摘要。
func (m *Manager) UpsertDirectClientToken(_ context.Context, rec contracts.DirectClientTokenRecord) (contracts.DirectClientTokenRecord, error) {
	rec.ClientID = strings.TrimSpace(rec.ClientID)
	if rec.ClientID == "" {
		return contracts.DirectClientTokenRecord{}, fmt.Errorf("%w: client_id is required", contracts.ErrInvalidArgument)
	}
	rec.TokenHashSHA256 = strings.ToLower(strings.TrimSpace(rec.TokenHashSHA256))
	if !isLowerHex64(rec.TokenHashSHA256) || strings.HasPrefix(rec.TokenHashSHA256, contracts.DirectClientTokenPrefix) {
		return contracts.DirectClientTokenRecord{}, fmt.Errorf("%w: token_hash_sha256 must be a 64-char lowercase hex SHA-256 digest", contracts.ErrInvalidArgument)
	}
	rec.CredentialID = strings.TrimSpace(rec.CredentialID)
	if rec.CredentialID == "" {
		rec.CredentialID = "dcred_" + uuid.NewString()
	}
	rec.DeviceName = strings.TrimSpace(rec.DeviceName)
	rec.ClientKind = strings.TrimSpace(rec.ClientKind)
	rec.TokenPrefix = strings.TrimSpace(rec.TokenPrefix)
	rec.OriginKind = strings.TrimSpace(rec.OriginKind)
	if rec.OriginKind == "" {
		rec.OriginKind = contracts.DirectTokenOriginLocalUDS
	}
	nowMs := m.now().UnixMilli()
	if rec.CreatedUnixMs <= 0 {
		rec.CreatedUnixMs = nowMs
	}
	if rec.ExpiresUnixMs <= 0 {
		rec.ExpiresUnixMs = nowMs + int64(contracts.DirectClientTokenSlidingTTL/time.Millisecond)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return contracts.DirectClientTokenRecord{}, err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return contracts.DirectClientTokenRecord{}, err
	}
	if authCfg.Direct == nil {
		authCfg.Direct = &contracts.DirectAuthConfig{}
	}

	replaced := false
	for i := range authCfg.Direct.ClientTokens {
		existing := authCfg.Direct.ClientTokens[i]
		if existing.ClientID == rec.ClientID {
			if existing.CredentialID == rec.CredentialID && existing.CreatedUnixMs > 0 {
				rec.CreatedUnixMs = existing.CreatedUnixMs
			}
			authCfg.Direct.ClientTokens[i] = rec
			replaced = true
			break
		}
	}
	if !replaced {
		authCfg.Direct.ClientTokens = append(authCfg.Direct.ClientTokens, rec)
	}

	if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
		return contracts.DirectClientTokenRecord{}, err
	}
	return rec, nil
}

// ListDirectClientTokens 返回 auth.json 中全部已登记的客户端直连凭据哈希记录副本。
func (m *Manager) ListDirectClientTokens(_ context.Context) ([]contracts.DirectClientTokenRecord, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	authCfg, _, err := m.readAuthUnlocked()
	if err != nil {
		return nil, err
	}
	if authCfg.Direct == nil || len(authCfg.Direct.ClientTokens) == 0 {
		return nil, nil
	}
	out := make([]contracts.DirectClientTokenRecord, len(authCfg.Direct.ClientTokens))
	copy(out, authCfg.Direct.ClientTokens)
	return out, nil
}

// RevokeDirectClientToken 按 credential_id 从 auth.json 中原子移除对应客户端直连凭据。
func (m *Manager) RevokeDirectClientToken(_ context.Context, credentialID string) (bool, error) {
	credentialID = strings.TrimSpace(credentialID)
	if credentialID == "" {
		return false, fmt.Errorf("%w: credential_id is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return false, err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return false, err
	}
	if authCfg.Direct == nil || len(authCfg.Direct.ClientTokens) == 0 {
		return false, nil
	}
	next := make([]contracts.DirectClientTokenRecord, 0, len(authCfg.Direct.ClientTokens))
	removed := false
	for _, rec := range authCfg.Direct.ClientTokens {
		if rec.CredentialID == credentialID {
			removed = true
			continue
		}
		next = append(next, rec)
	}
	if !removed {
		return false, nil
	}
	authCfg.Direct.ClientTokens = next
	if len(authCfg.Direct.ClientTokens) == 0 && strings.TrimSpace(authCfg.Direct.BearerToken) == "" {
		authCfg.Direct = nil
	}
	if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
		return false, err
	}
	return true, nil
}

// RevokeDirectClientTokensByOrigin 批量移除指定签发来源（如 "hub_relay"）的全部直连客户端凭据并原子落盘。
func (m *Manager) RevokeDirectClientTokensByOrigin(_ context.Context, originKind string) (int, error) {
	originKind = strings.TrimSpace(originKind)
	if originKind == "" {
		return 0, fmt.Errorf("%w: origin_kind is required", contracts.ErrInvalidArgument)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return 0, err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return 0, err
	}
	if authCfg.Direct == nil || len(authCfg.Direct.ClientTokens) == 0 {
		return 0, nil
	}
	next := make([]contracts.DirectClientTokenRecord, 0, len(authCfg.Direct.ClientTokens))
	removedCount := 0
	for _, rec := range authCfg.Direct.ClientTokens {
		if strings.EqualFold(strings.TrimSpace(rec.OriginKind), originKind) {
			removedCount++
			continue
		}
		next = append(next, rec)
	}
	if removedCount == 0 {
		return 0, nil
	}
	authCfg.Direct.ClientTokens = next
	if len(authCfg.Direct.ClientTokens) == 0 && strings.TrimSpace(authCfg.Direct.BearerToken) == "" {
		authCfg.Direct = nil
	}
	if err := m.writeAuthUnlocked(authCfg, rawTop); err != nil {
		return 0, err
	}
	return removedCount, nil
}

// MatchDirectClientToken 以常量时间比对明文 vdir_ 令牌的 SHA-256 哈希，校检 30 天滑动 TTL，
// 并按 1 小时节流窗口刷新 last_used_unix_ms 与 expires_unix_ms。
func (m *Manager) MatchDirectClientToken(_ context.Context, rawToken string) (*contracts.DirectClientTokenRecord, error) {
	token := strings.TrimSpace(rawToken)
	if token == "" || !strings.HasPrefix(token, contracts.DirectClientTokenPrefix) {
		return nil, nil
	}
	gotHash := utility.SHA256Hex([]byte(token))

	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	authCfg, rawTop, err := m.readAuthUnlocked()
	if err != nil {
		return nil, err
	}
	if authCfg.Direct == nil || len(authCfg.Direct.ClientTokens) == 0 {
		return nil, nil
	}

	matchedIdx := -1
	for i := range authCfg.Direct.ClientTokens {
		stored := strings.ToLower(strings.TrimSpace(authCfg.Direct.ClientTokens[i].TokenHashSHA256))
		if len(stored) == len(gotHash) && subtle.ConstantTimeCompare([]byte(gotHash), []byte(stored)) == 1 {
			matchedIdx = i
		}
	}
	if matchedIdx < 0 {
		return nil, nil
	}

	rec := authCfg.Direct.ClientTokens[matchedIdx]
	nowMs := m.now().UnixMilli()
	if rec.ExpiresUnixMs > 0 && nowMs >= rec.ExpiresUnixMs {
		return nil, contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonDirectCredentialExpired,
			"direct client credential has expired",
			nil,
		)
	}

	throttleMs := int64(directClientTokenTouchThrottle / time.Millisecond)
	if rec.LastUsedUnixMs == 0 || nowMs-rec.LastUsedUnixMs >= throttleMs {
		rec.LastUsedUnixMs = nowMs
		rec.ExpiresUnixMs = nowMs + int64(contracts.DirectClientTokenSlidingTTL/time.Millisecond)
		authCfg.Direct.ClientTokens[matchedIdx] = rec
		_ = m.writeAuthUnlocked(authCfg, rawTop)
	}

	out := rec
	return &out, nil
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// FormatAuthHint 为给定凭据记录生成严格脱敏的界面识别提示位（绝不泄露完整明文）。
func FormatAuthHint(rec contracts.ModelProviderAuthConfig) string {
	switch rec.Type {
	case "api_key":
		return FormatAPIKeyHint(rec.Key)
	case "oauth":
		if strings.TrimSpace(rec.Access) == "" {
			return ""
		}
		return "OAuth"
	default:
		return ""
	}
}

var pureEnvVarExprRegex = regexp.MustCompile(`^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$`)

// FormatAPIKeyHint 按 design/0030 掩码规则生成 API 密钥脱敏提示：
//   - 纯 `${ENV_VAR}` 占位符原样返回，便于用户识别引用的环境变量名；
//   - 长度 >= 12 的密钥保留前 3 字符与末 4 字符，中间以固定 4 枚掩码点 `••••` 遮蔽；
//   - 长度 < 12 的短密钥统一返回 `••••`，避免泄露前缀或尾号。
func FormatAPIKeyHint(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if pureEnvVarExprRegex.MatchString(trimmed) {
		return trimmed
	}
	runes := []rune(trimmed)
	if len(runes) < 12 {
		return "••••"
	}
	prefix := string(runes[:3])
	suffix := string(runes[len(runes)-4:])
	return prefix + "••••" + suffix
}

// ==============================
// 私有凭据文件读写、校验与环境变量展开
// ==============================

var envVarExprRegex = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func (m *Manager) readAuthUnlocked() (*contracts.AuthConfig, map[string]json.RawMessage, error) {
	if err := ValidateSensitiveFile(m.paths.AuthFile); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &contracts.AuthConfig{
				ModelsProvider:  make(map[string]contracts.ModelProviderAuthConfig),
				HarnessAccounts: make(map[string]map[string]contracts.HarnessAccountAuthConfig),
			}, make(map[string]json.RawMessage), nil
		}
		return nil, nil, err
	}

	data, err := os.ReadFile(m.paths.AuthFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read auth.json: %w", err)
	}

	var rawAny map[string]any
	if err := json.Unmarshal(data, &rawAny); err != nil {
		return nil, nil, fmt.Errorf("%w: parse auth.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateAuthRawJSON(rawAny); err != nil {
		return nil, nil, err
	}

	var rawTop map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawTop); err != nil {
		return nil, nil, fmt.Errorf("%w: parse auth.json envelope: %v", contracts.ErrConfigInvalid, err)
	}

	var cfg contracts.AuthConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, nil, fmt.Errorf("%w: decode auth.json: %v", contracts.ErrConfigInvalid, err)
	}
	if cfg.ModelsProvider == nil {
		cfg.ModelsProvider = make(map[string]contracts.ModelProviderAuthConfig)
	}
	if cfg.HarnessAccounts == nil {
		cfg.HarnessAccounts = make(map[string]map[string]contracts.HarnessAccountAuthConfig)
	}
	for pid, rec := range cfg.ModelsProvider {
		if err := validateProviderAuthRecord(pid, rec); err != nil {
			return nil, nil, err
		}
	}
	for pid, acctMap := range cfg.HarnessAccounts {
		for aid, rec := range acctMap {
			if err := validateHarnessAccountAuthRecord(pid, aid, rec); err != nil {
				return nil, nil, err
			}
		}
	}
	if cfg.Proxy != nil {
		if strings.HasPrefix(strings.TrimSpace(cfg.Proxy.Password), "!") {
			return nil, nil, fmt.Errorf("%w: proxy shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid)
		}
	}
	return &cfg, rawTop, nil
}

func (m *Manager) writeAuthUnlocked(cfg *contracts.AuthConfig, rawTop map[string]json.RawMessage) error {
	m.assistanceRevision.Add(1)
	envelope := make(map[string]any, len(rawTop)+5)
	for k, v := range rawTop {
		if k == "relay" || k == "direct" || k == "proxy" || k == "models_provider" || k == "harness_accounts" {
			continue
		}
		var decoded any
		if err := json.Unmarshal(v, &decoded); err == nil {
			envelope[k] = decoded
		}
	}
	if cfg.Relay != nil {
		envelope["relay"] = cfg.Relay
	}
	if cfg.Direct != nil {
		envelope["direct"] = cfg.Direct
	}
	if cfg.Proxy != nil {
		envelope["proxy"] = cfg.Proxy
	}
	if len(cfg.ModelsProvider) > 0 {
		envelope["models_provider"] = cfg.ModelsProvider
	}
	if len(cfg.HarnessAccounts) > 0 {
		nonEmpty := make(map[string]map[string]contracts.HarnessAccountAuthConfig, len(cfg.HarnessAccounts))
		for pid, acctMap := range cfg.HarnessAccounts {
			if len(acctMap) > 0 {
				nonEmpty[pid] = acctMap
			}
		}
		if len(nonEmpty) > 0 {
			envelope["harness_accounts"] = nonEmpty
		}
	}

	raw, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal auth.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(m.paths.AuthFile, raw, sensitiveFilePerm)
}

func validateProviderAuthRecord(providerID string, rec contracts.ModelProviderAuthConfig) error {
	switch rec.Type {
	case "api_key":
		if strings.TrimSpace(rec.Key) == "" {
			return fmt.Errorf("%w: provider %q api_key auth requires non-empty key", contracts.ErrConfigInvalid, providerID)
		}
		if strings.HasPrefix(strings.TrimSpace(rec.Key), "!") {
			return fmt.Errorf("%w: provider %q shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid, providerID)
		}
	case "oauth":
		if strings.TrimSpace(rec.Access) == "" {
			return fmt.Errorf("%w: provider %q oauth auth requires non-empty access token", contracts.ErrConfigInvalid, providerID)
		}
		if strings.HasPrefix(strings.TrimSpace(rec.Access), "!") || strings.HasPrefix(strings.TrimSpace(rec.Refresh), "!") {
			return fmt.Errorf("%w: provider %q shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid, providerID)
		}
		if rec.Expires < 0 {
			return fmt.Errorf("%w: provider %q oauth expires must be non-negative unix ms", contracts.ErrConfigInvalid, providerID)
		}
	default:
		return fmt.Errorf("%w: provider %q unsupported auth type %q (expected api_key or oauth)", contracts.ErrConfigInvalid, providerID, rec.Type)
	}
	return nil
}

func validateHarnessAccountAuthRecord(providerID, accountID string, rec contracts.HarnessAccountAuthConfig) error {
	for k, v := range rec.Env {
		key := strings.TrimSpace(k)
		if key == "" {
			return fmt.Errorf("%w: harness_accounts.%s.%s contains empty env key", contracts.ErrConfigInvalid, providerID, accountID)
		}
		if strings.ContainsAny(key, "=\x00\r\n") {
			return fmt.Errorf("%w: harness_accounts.%s.%s env key %q contains illegal characters", contracts.ErrConfigInvalid, providerID, accountID, key)
		}
		if strings.HasPrefix(strings.TrimSpace(v), "!") {
			return fmt.Errorf("%w: harness_accounts.%s.%s env %q shell command credentials (!command) are forbidden", contracts.ErrConfigInvalid, providerID, accountID, key)
		}
	}
	return nil
}

func resolveCredentialValue(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("credential value is empty")
	}
	if strings.HasPrefix(trimmed, "!") {
		return "", fmt.Errorf("shell command credentials (!command) are forbidden")
	}

	var resolveErr error
	expanded := envVarExprRegex.ReplaceAllStringFunc(raw, func(match string) string {
		if resolveErr != nil {
			return match
		}
		sub := envVarExprRegex.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		envName := sub[1]
		val, ok := os.LookupEnv(envName)
		if !ok || strings.TrimSpace(val) == "" {
			resolveErr = fmt.Errorf("referenced environment variable %q is not set or empty", envName)
			return match
		}
		return val
	})
	if resolveErr != nil {
		return "", resolveErr
	}
	if strings.HasPrefix(strings.TrimSpace(expanded), "!") {
		return "", fmt.Errorf("resolved credential must not start with !command")
	}
	return expanded, nil
}

func (m *Manager) resolveProviderAuthRecord(providerID string, rec contracts.ModelProviderAuthConfig) (*contracts.ModelProviderAuthConfig, error) {
	if err := validateProviderAuthRecord(providerID, rec); err != nil {
		return nil, err
	}
	out := rec
	switch rec.Type {
	case "api_key":
		k, err := resolveCredentialValue(rec.Key)
		if err != nil {
			return nil, fmt.Errorf("%w: provider %q api_key: %v", contracts.ErrConfigInvalid, providerID, err)
		}
		out.Key = k
	case "oauth":
		if rec.Expires > 0 && m.now().UnixMilli() >= rec.Expires {
			return nil, fmt.Errorf("%w: provider %q oauth token expired at %d", contracts.ErrPreconditionFailed, providerID, rec.Expires)
		}
		a, err := resolveCredentialValue(rec.Access)
		if err != nil {
			return nil, fmt.Errorf("%w: provider %q oauth access: %v", contracts.ErrConfigInvalid, providerID, err)
		}
		out.Access = a
		if strings.TrimSpace(rec.Refresh) != "" {
			r, err := resolveCredentialValue(rec.Refresh)
			if err != nil {
				return nil, fmt.Errorf("%w: provider %q oauth refresh: %v", contracts.ErrConfigInvalid, providerID, err)
			}
			out.Refresh = r
		}
	}
	return &out, nil
}
