package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

var (
	providerIDKeyPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9:_-]{0,63}$`)
	customACPSlugPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)
)

// ValidateProviderIDKey 校验 settings.json harnesses 映射中的 provider_id 键名是否合法。
func ValidateProviderIDKey(raw string) error {
	key := strings.TrimSpace(raw)
	if !providerIDKeyPattern.MatchString(key) {
		return fmt.Errorf("%w: invalid provider_id %q (expected lowercase ^[a-z0-9][a-z0-9:_-]{0,63}$)", contracts.ErrInvalidArgument, raw)
	}
	return nil
}

// ValidateCustomACPSlug 校验用户自定义外部 ACP 代理的小写短标识 slug 是否合法。
func ValidateCustomACPSlug(raw string) error {
	slug := strings.TrimSpace(raw)
	if !customACPSlugPattern.MatchString(slug) {
		return fmt.Errorf("%w: invalid custom ACP slug %q (expected lowercase ^[a-z0-9][a-z0-9_-]{0,47}$)", contracts.ErrInvalidArgument, raw)
	}
	return nil
}

// CustomACPSpecToSummary 将 settings.json 中持久化的自定义 ACP 代理规格转换为脱敏后的线协议摘要（严禁回传 env 明文值）。
func CustomACPSpecToSummary(slug string, spec contracts.CustomACPProviderSpec) *corev1.CustomAcpProviderSummary {
	envKeys := make([]string, 0, len(spec.Env))
	for k := range spec.Env {
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)
	return &corev1.CustomAcpProviderSummary{
		ProviderId:        "custom:" + slug,
		Slug:              slug,
		DisplayName:       spec.DisplayName,
		Command:           spec.Command,
		Args:              append([]string(nil), spec.Args...),
		EnvKeys:           envKeys,
		AllowMultiplexing: spec.AllowMultiplexing,
		Enabled:           spec.Enabled,
	}
}

// ==============================
// 导出设置与执行引擎配置读写方法
// ==============================

// Settings 读取并校验 ~/.verdor/daemon/settings.json；文件不存在时返回空结构体。
// 若文件为符号链接、存在 camelCase 键名或配置结构违反约束，则返回 [contracts.ErrConfigInvalid]。
func (m *Manager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return m.readSettingsUnlocked()
}

// UpdateSettings 对 settings.json 应用 patch 中非 nil 字段的选择性修改并原子写回磁盘。
// 若传入的 SocketPath 非空，同步校验其长度是否满足 [MaxSocketPathBytes] 预算；
// 若更新后存在 DefaultModel 但缺少 DefaultProvider，则返回 [contracts.ErrConfigInvalid]。
func (m *Manager) UpdateSettings(_ context.Context, patch contracts.SettingsPatch) (*contracts.SettingsConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}

	if patch.DefaultProvider != nil {
		cfg.DefaultProvider = strings.TrimSpace(*patch.DefaultProvider)
	}
	if patch.DefaultModel != nil {
		cfg.DefaultModel = strings.TrimSpace(*patch.DefaultModel)
	}
	if patch.DefaultThinkingLevel != nil {
		cfg.DefaultThinkingLevel = strings.TrimSpace(*patch.DefaultThinkingLevel)
	}
	if patch.SocketPath != nil {
		sp := strings.TrimSpace(*patch.SocketPath)
		if sp != "" {
			if err := ValidateSocketPath(sp); err != nil {
				return nil, err
			}
			sp = filepath.Clean(sp)
		}
		cfg.SocketPath = sp
	}
	if patch.DirectListenAddr != nil || patch.DirectEnabled != nil {
		if cfg.Direct == nil {
			cfg.Direct = &contracts.DirectConfig{}
		}
		if patch.DirectListenAddr != nil {
			cfg.Direct.ListenAddr = strings.TrimSpace(*patch.DirectListenAddr)
		}
		if patch.DirectEnabled != nil {
			cfg.Direct.Enabled = *patch.DirectEnabled
		}
	}
	if patch.HubEndpoint != nil {
		if cfg.Hub == nil {
			cfg.Hub = &contracts.HubConfig{}
		}
		cfg.Hub.Endpoint = strings.TrimSpace(*patch.HubEndpoint)
	}
	if patch.BambooCapabilities != nil {
		bc := &contracts.BambooCapabilitiesConfig{
			Enabled:       patch.BambooCapabilities.Enabled,
			ProviderID:    strings.TrimSpace(patch.BambooCapabilities.ProviderID),
			ModelID:       strings.TrimSpace(patch.BambooCapabilities.ModelID),
			ThinkingLevel: strings.TrimSpace(patch.BambooCapabilities.ThinkingLevel),
		}
		if len(patch.BambooCapabilities.Features) > 0 {
			bc.Features = make(map[string]bool, len(patch.BambooCapabilities.Features))
			for k, v := range patch.BambooCapabilities.Features {
				trimmedKey := strings.TrimSpace(k)
				if trimmedKey != "" {
					bc.Features[trimmedKey] = v
				}
			}
		}
		cfg.BambooCapabilities = bc
	}
	if patch.UpdateChannel != nil {
		ch, chErr := contracts.NormalizeUpdateChannel(*patch.UpdateChannel)
		if chErr != nil {
			return nil, chErr
		}
		if cfg.Update == nil {
			cfg.Update = &contracts.DaemonUpdateConfig{}
		}
		cfg.Update.Channel = ch
	}
	if patch.MergeSteering != nil {
		cfg.MergeSteering = *patch.MergeSteering
	}
	if patch.MergeFollowUp != nil {
		cfg.MergeFollowUp = *patch.MergeFollowUp
	}
	if patch.MaxRollbackCheckpoints != nil {
		v := int(*patch.MaxRollbackCheckpoints)
		if v > contracts.MaxRollbackCheckpointsLimit {
			return nil, fmt.Errorf("%w: rollback.max_checkpoints must be between 0 and %d (got %d)", contracts.ErrConfigInvalid, contracts.MaxRollbackCheckpointsLimit, v)
		}
		if cfg.Rollback == nil {
			cfg.Rollback = &contracts.RollbackConfig{}
		}
		cfg.Rollback.MaxCheckpoints = &v
	}
	if patch.AllowBrowserInternalCookies != nil {
		if cfg.Browser == nil {
			cfg.Browser = &contracts.BrowserConfig{}
		}
		v := *patch.AllowBrowserInternalCookies
		cfg.Browser.AllowInternalCookies = &v
	}

	if err := validateSettingsStruct(cfg); err != nil {
		return nil, err
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

// UpdateHarnessConfig 更新 settings.json 中指定执行引擎 kind 的配置条目并原子写回。
// 当 kind 未受支持时返回 [contracts.ErrInvalidArgument]；patch.Options 非 nil 时会深拷贝替换原有映射。
// UpdateHarnessConfig 按执行引擎类型局部更新 settings.json 中 harnesses.<kind> 配置并原子写回。
func (m *Manager) UpdateHarnessConfig(ctx context.Context, kind corev1.HarnessKind, patch contracts.HarnessConfigPatch) (*contracts.HarnessConfigEntry, error) {
	_, entry, err := m.UpdateHarnessConfigByProvider(ctx, "", kind, patch)
	return entry, err
}

// UpdateHarnessConfigByProvider 按 provider_id 优先（为空回退 kind）局部更新 settings.json 中 harnesses 条目，
// 自动归一化历史 "claude_code" 键为 "claude-code"，并在首次创建条目且未显式传 Enabled 时默认继承 Enabled=true（incidents/0008）。
func (m *Manager) UpdateHarnessConfigByProvider(_ context.Context, providerID string, kind corev1.HarnessKind, patch contracts.HarnessConfigPatch) (string, *contracts.HarnessConfigEntry, error) {
	resolvedID := contracts.ResolveEffectiveProviderID(providerID, kind)
	if resolvedID == "" {
		return "", nil, fmt.Errorf("%w: unsupported harness provider %q / kind %v", contracts.ErrInvalidArgument, providerID, kind)
	}
	if err := ValidateProviderIDKey(resolvedID); err != nil {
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
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}

	entry, existed := cfg.Harnesses[resolvedID]
	if !existed && resolvedID == "claude-code" {
		if legacy, ok := cfg.Harnesses["claude_code"]; ok {
			entry = legacy
			existed = true
		}
	}
	if !existed && patch.Enabled == nil {
		entry.Enabled = true
	}
	if patch.Enabled != nil {
		entry.Enabled = *patch.Enabled
	}
	if patch.BinaryPath != nil {
		entry.BinaryPath = strings.TrimSpace(*patch.BinaryPath)
	}
	if patch.DefaultPermissionMode != nil {
		entry.DefaultPermissionMode = strings.TrimSpace(*patch.DefaultPermissionMode)
	}
	if patch.InjectVerdorAPI != nil {
		entry.InjectVerdorAPI = *patch.InjectVerdorAPI
	}
	if patch.IsolationMode != nil {
		entry.IsolationMode = contracts.NormalizeHarnessIsolationMode(*patch.IsolationMode)
	}
	if patch.Options != nil {
		copied := make(map[string]string, len(patch.Options))
		for k, v := range patch.Options {
			copied[k] = v
		}
		entry.Options = copied
	}

	cfg.Harnesses[resolvedID] = entry
	if resolvedID == "claude-code" {
		delete(cfg.Harnesses, "claude_code")
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return "", nil, err
	}
	return resolvedID, &entry, nil
}

// UpsertCustomACPProvider 新增或增量更新 settings.json 中的 custom_acp_providers.<slug> 规格并返回脱敏摘要。
func (m *Manager) UpsertCustomACPProvider(_ context.Context, req contracts.CustomACPProviderUpsert) (*corev1.CustomAcpProviderSummary, error) {
	slug := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(req.Slug), "custom:")))
	if err := ValidateCustomACPSlug(slug); err != nil {
		return nil, err
	}
	cmd := strings.TrimSpace(req.Command)
	if cmd == "" {
		return nil, fmt.Errorf("%w: custom ACP command is required", contracts.ErrInvalidArgument)
	}
	displayName := strings.TrimSpace(req.DisplayName)
	if displayName == "" {
		displayName = slug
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
	if cfg.CustomACPProviders == nil {
		cfg.CustomACPProviders = make(map[string]contracts.CustomACPProviderSpec)
	}
	if cfg.Harnesses == nil {
		cfg.Harnesses = make(map[string]contracts.HarnessConfigEntry)
	}

	existing := cfg.CustomACPProviders[slug]
	mergedEnv := make(map[string]string, len(existing.Env)+len(req.Env))
	for k, v := range existing.Env {
		mergedEnv[k] = v
	}
	for _, k := range req.UnsetEnvKeys {
		delete(mergedEnv, strings.TrimSpace(k))
	}
	for k, v := range req.Env {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		mergedEnv[trimmedKey] = v
	}
	if len(mergedEnv) == 0 {
		mergedEnv = nil
	}

	args := make([]string, 0, len(req.Args))
	for _, a := range req.Args {
		if t := strings.TrimSpace(a); t != "" {
			args = append(args, t)
		}
	}

	spec := contracts.CustomACPProviderSpec{
		DisplayName:       displayName,
		Command:           cmd,
		Args:              args,
		Env:               mergedEnv,
		AllowMultiplexing: req.AllowMultiplexing,
		Enabled:           req.Enabled,
	}
	cfg.CustomACPProviders[slug] = spec

	providerID := "custom:" + slug
	hEntry := cfg.Harnesses[providerID]
	hEntry.Enabled = req.Enabled
	cfg.Harnesses[providerID] = hEntry

	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	return CustomACPSpecToSummary(slug, spec), nil
}

// DeleteCustomACPProvider 移除 settings.json 中指定的自定义 ACP 代理声明及关联 harnesses 条目。
func (m *Manager) DeleteCustomACPProvider(_ context.Context, rawProviderID string) (bool, string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(rawProviderID))
	slug := strings.TrimPrefix(trimmed, "custom:")
	if err := ValidateCustomACPSlug(slug); err != nil {
		return false, "", err
	}
	providerID := "custom:" + slug

	unlock, err := m.lockConfig()
	if err != nil {
		return false, "", err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return false, "", err
	}
	_, exists := cfg.CustomACPProviders[slug]
	_, hExists := cfg.Harnesses[providerID]
	if !exists && !hExists {
		return false, providerID, nil
	}
	delete(cfg.CustomACPProviders, slug)
	delete(cfg.Harnesses, providerID)
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return false, "", err
	}
	return true, providerID, nil
}

// ListMcpServers 读取 settings.json 并返回已配置的全部 MCP 服务器条目切片副本。
func (m *Manager) ListMcpServers(_ context.Context) ([]contracts.McpServerConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	out := make([]contracts.McpServerConfig, len(cfg.McpServers))
	copy(out, cfg.McpServers)
	return out, nil
}

// HarnessKindKey 返回执行引擎枚举在 settings.json 中使用的规范 snake_case 键名。
// 若枚举值不受支持，第二个返回值为 false。
func HarnessKindKey(kind corev1.HarnessKind) (string, bool) {
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "bamboo", true
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		return "acp", true
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "antigravity", true
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "pi", true
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "claude_code", true
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "codex", true
	default:
		return "", false
	}
}

// ParseHarnessKind 将 settings.json 中的引擎键名（忽略两端空白与大小写）映射回 [corev1.HarnessKind]。
// 未知键名返回 HARNESS_KIND_UNSPECIFIED 与 false。
func ParseHarnessKind(key string) (corev1.HarnessKind, bool) {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "bamboo":
		return corev1.HarnessKind_HARNESS_KIND_BAMBOO, true
	case "acp":
		return corev1.HarnessKind_HARNESS_KIND_ACP, true
	case "antigravity":
		return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, true
	case "pi":
		return corev1.HarnessKind_HARNESS_KIND_PI, true
	case "claude_code", "claude-code":
		return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, true
	case "codex":
		return corev1.HarnessKind_HARNESS_KIND_CODEX, true
	default:
		return corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED, false
	}
}

// ResolveHarnessPoolConfig 将可选的 [contracts.HarnessPoolConfig] 归一化为带默认阈值的只读运行配置。
// 当旧版 settings.json 缺失 harness_pool 字段（cfg 为 nil）时，全部字段按安全默认值生效。
func ResolveHarnessPoolConfig(cfg *contracts.HarnessPoolConfig) contracts.ResolvedHarnessPoolConfig {
	return contracts.ResolveHarnessPoolConfig(cfg)
}

// ==============================
// 私有设置文件读写与结构校验助手
// ==============================

func (m *Manager) readSettingsUnlocked() (*contracts.SettingsConfig, error) {
	if err := ValidateManagedFileNoSymlink(m.paths.SettingsFile); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(m.paths.SettingsFile)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &contracts.SettingsConfig{}, nil
		}
		return nil, fmt.Errorf("read settings.json: %w", err)
	}

	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("%w: parse settings.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateSettingsRawJSON(raw); err != nil {
		return nil, err
	}

	var cfg contracts.SettingsConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("%w: decode settings.json: %v", contracts.ErrConfigInvalid, err)
	}
	if err := validateSettingsStruct(&cfg); err != nil {
		return nil, err
	}
	if cfg.Update != nil && strings.TrimSpace(cfg.Update.Channel) != "" {
		if ch, chErr := contracts.NormalizeUpdateChannel(cfg.Update.Channel); chErr == nil {
			cfg.Update.Channel = ch
		}
	}
	if len(cfg.Harnesses) > 0 {
		if legacy, ok := cfg.Harnesses["claude_code"]; ok {
			if _, exists := cfg.Harnesses["claude-code"]; !exists {
				cfg.Harnesses["claude-code"] = legacy
			}
		}
	}
	return &cfg, nil
}

func (m *Manager) writeSettingsUnlocked(cfg *contracts.SettingsConfig) error {
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal settings.json: %w", err)
	}
	raw = append(raw, '\n')
	return WriteFileAtomically(m.paths.SettingsFile, raw, sensitiveFilePerm)
}

func validateSettingsStruct(cfg *contracts.SettingsConfig) error {
	if cfg == nil {
		return nil
	}
	if cfg.DefaultModel != "" && cfg.DefaultProvider == "" {
		return fmt.Errorf("%w: default_model requires default_provider", contracts.ErrConfigInvalid)
	}
	if cfg.BambooCapabilities != nil && cfg.BambooCapabilities.ModelID != "" && cfg.BambooCapabilities.ProviderID == "" {
		return fmt.Errorf("%w: bamboo_capabilities.model_id requires bamboo_capabilities.provider_id", contracts.ErrConfigInvalid)
	}
	if strings.TrimSpace(cfg.SocketPath) != "" {
		if err := ValidateSocketPath(cfg.SocketPath); err != nil {
			return err
		}
	}
	if err := contracts.ValidateHarnessPoolConfig(cfg.HarnessPool); err != nil {
		return err
	}
	if err := contracts.ValidateDaemonUpdateConfig(cfg.Update); err != nil {
		return err
	}
	if err := contracts.ValidateRollbackConfig(cfg.Rollback); err != nil {
		return err
	}
	return nil
}
