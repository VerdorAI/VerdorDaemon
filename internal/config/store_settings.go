package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

// 内置官方扩展市场源常量（design/0037）。
const (
	OfficialMarketSourceID   = "official"
	OfficialMarketSourceName = "Verdor 官方市场"
	OfficialMarketSourceKind = "http_api"
	OfficialMarketSourceURL  = "https://plugins.verdor.dev"

	maxMcpServerNameLength = 128
)

var (
	_ contracts.McpConfigManager    = (*Manager)(nil)
	_ contracts.MarketSourceManager = (*Manager)(nil)

	providerIDKeyPattern  = regexp.MustCompile(`^[a-z0-9][a-z0-9:_-]{0,63}$`)
	customACPSlugPattern  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)
	marketSourceIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
)

// ValidateMcpServerName 校验外部 MCP 服务器名称是否合法（与 mcpbridge.ValidateServerID 保持一致，阻断双下划线与路径字符）。
func ValidateMcpServerName(raw string) error {
	name := strings.TrimSpace(raw)
	if name == "" {
		return fmt.Errorf("%w: mcp server name is required", contracts.ErrInvalidArgument)
	}
	if len(name) > maxMcpServerNameLength {
		return fmt.Errorf("%w: mcp server name %q exceeds max length %d", contracts.ErrInvalidArgument, name, maxMcpServerNameLength)
	}
	if strings.Contains(name, "__") {
		return fmt.Errorf("%w: mcp server name %q cannot contain '__'", contracts.ErrInvalidArgument, name)
	}
	for _, r := range name {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '/' || r == '\\' {
			return fmt.Errorf("%w: mcp server name %q contains invalid character", contracts.ErrInvalidArgument, name)
		}
	}
	return nil
}

// ValidateMarketSourceID 校验扩展市场源唯一标识是否合法（小写字母、数字、下划线或连字符，长度 1..64）。
func ValidateMarketSourceID(raw string) error {
	id := strings.TrimSpace(raw)
	if !marketSourceIDPattern.MatchString(id) {
		return fmt.Errorf("%w: invalid market source id %q (expected lowercase ^[a-z0-9][a-z0-9_-]{0,63}$)", contracts.ErrInvalidArgument, raw)
	}
	return nil
}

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

	if patch.Locale != nil {
		prevLocale := contracts.ResolveSettingsLocale(cfg.Locale)
		cfg.Locale = contracts.NormalizeSettingsLocale(*patch.Locale)
		if contracts.ResolveSettingsLocale(cfg.Locale) != prevLocale {
			m.assistanceRevision.Add(1)
		}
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
	if patch.DirectListenAddr != nil ||
		patch.DirectEnabled != nil ||
		patch.DirectAutoEnabled != nil ||
		patch.DirectAllowPublicWAN != nil ||
		patch.DirectAdvertiseEndpointsToHub != nil ||
		patch.DirectLANBeaconEnabled != nil ||
		patch.DirectAdvertiseAddrs != nil {
		if cfg.Direct == nil {
			cfg.Direct = &contracts.DirectConfig{}
		}
		if patch.DirectListenAddr != nil {
			cfg.Direct.ListenAddr = strings.TrimSpace(*patch.DirectListenAddr)
		}
		if patch.DirectEnabled != nil {
			cfg.Direct.Enabled = *patch.DirectEnabled
		}
		if patch.DirectAutoEnabled != nil {
			v := *patch.DirectAutoEnabled
			cfg.Direct.AutoEnabled = &v
		}
		if patch.DirectAllowPublicWAN != nil {
			v := *patch.DirectAllowPublicWAN
			cfg.Direct.AllowPublicWAN = &v
		}
		if patch.DirectAdvertiseEndpointsToHub != nil {
			v := *patch.DirectAdvertiseEndpointsToHub
			cfg.Direct.AdvertiseEndpointsToHub = &v
		}
		if patch.DirectLANBeaconEnabled != nil {
			v := *patch.DirectLANBeaconEnabled
			cfg.Direct.LANBeaconEnabled = &v
		}
		if patch.DirectAdvertiseAddrs != nil {
			cleaned, vErr := ValidateDirectAdvertiseAddrs(*patch.DirectAdvertiseAddrs)
			if vErr != nil {
				return nil, vErr
			}
			cfg.Direct.AdvertiseAddrs = cleaned
		}
	}
	if patch.HubEndpoint != nil {
		if cfg.Hub == nil {
			cfg.Hub = &contracts.HubConfig{}
		}
		cfg.Hub.Endpoint = strings.TrimSpace(*patch.HubEndpoint)
	}
	if patch.BambooCapabilities != nil {
		outputLocale := ""
		if cfg.BambooCapabilities != nil {
			outputLocale = cfg.BambooCapabilities.OutputLocale
		}
		if strings.TrimSpace(patch.BambooCapabilities.OutputLocale) != "" {
			outputLocale = contracts.NormalizeOutputLocale(patch.BambooCapabilities.OutputLocale)
		}
		bc := &contracts.BambooCapabilitiesConfig{
			Enabled:       patch.BambooCapabilities.Enabled,
			ProviderID:    strings.TrimSpace(patch.BambooCapabilities.ProviderID),
			ModelID:       strings.TrimSpace(patch.BambooCapabilities.ModelID),
			ThinkingLevel: strings.TrimSpace(patch.BambooCapabilities.ThinkingLevel),
			OutputLocale:  outputLocale,
		}
		if cfg.BambooCapabilities != nil {
			bc.Features = maps.Clone(cfg.BambooCapabilities.Features)
		}
		if len(patch.BambooCapabilities.Features) > 0 {
			if bc.Features == nil {
				bc.Features = make(map[string]bool, len(patch.BambooCapabilities.Features))
			}
			for k, v := range patch.BambooCapabilities.Features {
				trimmedKey := strings.TrimSpace(k)
				if trimmedKey != "" {
					bc.Features[trimmedKey] = v
				}
			}
		}
		cfg.BambooCapabilities = bc
	}
	if patch.BambooCapabilities != nil {
		m.assistanceRevision.Add(1)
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
	if patch.AutoArchiveIdleDays != nil {
		cfg.AutoArchiveIdleDays = *patch.AutoArchiveIdleDays
	}
	if patch.ArchivedWorktreeMaxCount != nil {
		cfg.ArchivedWorktreeMaxCount = *patch.ArchivedWorktreeMaxCount
	}
	if patch.ArchivedWorktreeTTLDays != nil {
		cfg.ArchivedWorktreeTTLDays = *patch.ArchivedWorktreeTTLDays
	}
	if patch.ArchiveSnapshotRetentionDays != nil {
		if err := contracts.ValidateArchiveSnapshotRetentionDays(patch.ArchiveSnapshotRetentionDays); err != nil {
			return nil, err
		}
		v := *patch.ArchiveSnapshotRetentionDays
		cfg.ArchiveSnapshotRetentionDays = &v
	}
	if patch.MaxRollbackCheckpoints != nil {
		v := int(*patch.MaxRollbackCheckpoints)
		if v > contracts.MaxRollbackCheckpointsLimit {
			meta := map[string]string{
				"limit":  strconv.Itoa(contracts.MaxRollbackCheckpointsLimit),
				"actual": strconv.Itoa(v),
			}
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigRollbackLimitOutOfRange,
				fmt.Sprintf("rollback.max_checkpoints must be between 0 and %d (got %d)", contracts.MaxRollbackCheckpointsLimit, v),
				meta,
			).WithViolations(contracts.NewFieldViolation("max_rollback_checkpoints", contracts.ReasonConfigRollbackLimitOutOfRange, meta))
		}
		if cfg.Rollback == nil {
			cfg.Rollback = &contracts.RollbackConfig{}
		}
		cfg.Rollback.MaxCheckpoints = &v
	}
	if patch.AllowBrowserInternalCookies != nil ||
		patch.BrowserUseEnabled != nil ||
		patch.EnableFullCDPAccess != nil ||
		patch.BrowserUseAllowedDomains != nil {
		if cfg.Browser == nil {
			cfg.Browser = &contracts.BrowserConfig{}
		}
		if patch.AllowBrowserInternalCookies != nil {
			v := *patch.AllowBrowserInternalCookies
			cfg.Browser.AllowInternalCookies = &v
		}
		if patch.BrowserUseEnabled != nil {
			v := *patch.BrowserUseEnabled
			cfg.Browser.BrowserUseEnabled = &v
		}
		if patch.EnableFullCDPAccess != nil {
			v := *patch.EnableFullCDPAccess
			cfg.Browser.EnableFullCDPAccess = &v
		}
		if patch.BrowserUseAllowedDomains != nil {
			cleaned := make([]string, 0, len(*patch.BrowserUseAllowedDomains))
			seen := make(map[string]struct{}, len(*patch.BrowserUseAllowedDomains))
			for _, raw := range *patch.BrowserUseAllowedDomains {
				host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(raw), "."))
				if host == "" {
					continue
				}
				if _, dup := seen[host]; dup {
					continue
				}
				seen[host] = struct{}{}
				cleaned = append(cleaned, host)
			}
			cfg.Browser.BrowserUseAllowedDomain = &cleaned
		}
	}
	if patch.ComputerUse != nil {
		if cfg.ComputerUse == nil {
			cfg.ComputerUse = &contracts.ComputerUseConfig{}
		}
		if patch.ComputerUse.Enabled != nil {
			v := *patch.ComputerUse.Enabled
			cfg.ComputerUse.Enabled = &v
		}
		if patch.ComputerUse.ImagesEnabled != nil {
			v := *patch.ComputerUse.ImagesEnabled
			cfg.ComputerUse.ImagesEnabled = &v
		}
		if patch.ComputerUse.AllowedApps != nil {
			cleaned := make([]string, 0, len(*patch.ComputerUse.AllowedApps))
			seen := make(map[string]struct{}, len(*patch.ComputerUse.AllowedApps))
			for _, raw := range *patch.ComputerUse.AllowedApps {
				appID := contracts.NormalizeComputerAppID(raw)
				if appID == "" {
					continue
				}
				if _, dup := seen[appID]; dup {
					continue
				}
				seen[appID] = struct{}{}
				cleaned = append(cleaned, appID)
			}
			cfg.ComputerUse.AllowedApps = &cleaned
		}
	}
	if patch.AutomationEnabled != nil ||
		patch.AutomationWebhookEnabled != nil ||
		patch.AutomationWebhookListenAddr != nil ||
		patch.AutomationMaxConcurrentRuns != nil {
		if cfg.Automation == nil {
			cfg.Automation = &contracts.AutomationConfig{}
		}
		if patch.AutomationEnabled != nil {
			v := *patch.AutomationEnabled
			cfg.Automation.Enabled = &v
		}
		if patch.AutomationWebhookEnabled != nil {
			v := *patch.AutomationWebhookEnabled
			cfg.Automation.WebhookEnabled = &v
		}
		if patch.AutomationWebhookListenAddr != nil {
			cfg.Automation.WebhookListenAddr = strings.TrimSpace(*patch.AutomationWebhookListenAddr)
		}
		if patch.AutomationMaxConcurrentRuns != nil {
			v := int(*patch.AutomationMaxConcurrentRuns)
			if v < 1 || v > contracts.MaxAutomationConcurrentRunsLimit {
				meta := map[string]string{
					"limit":  strconv.Itoa(contracts.MaxAutomationConcurrentRunsLimit),
					"actual": strconv.Itoa(v),
				}
				return nil, contracts.NewCodedError(
					contracts.ErrConfigInvalid,
					contracts.ReasonConfigAutomationLimitOutOfRange,
					fmt.Sprintf("automation.max_concurrent_runs must be between 1 and %d (got %d)", contracts.MaxAutomationConcurrentRunsLimit, v),
					meta,
				).WithViolations(contracts.NewFieldViolation("automation_max_concurrent_runs", contracts.ReasonConfigAutomationLimitOutOfRange, meta))
			}
			cfg.Automation.MaxConcurrentRuns = &v
		}
	}
	if patch.Marketplace != nil {
		mp := patch.Marketplace
		if cfg.Plugins == nil {
			cfg.Plugins = &contracts.PluginsConfig{}
		}
		if mp.PluginsEnabled != nil {
			v := *mp.PluginsEnabled
			cfg.Plugins.Enabled = &v
		}
		if mp.AutoUseGlobal != nil {
			v := *mp.AutoUseGlobal
			cfg.Plugins.AutoUseGlobal = &v
		}
		if mp.DiscoveryTrustMode != nil {
			cfg.Plugins.DiscoveryTrustMode = contracts.NormalizeDiscoveryTrustMode(*mp.DiscoveryTrustMode)
		}
		if mp.AutoDiscoverWorkspace != nil {
			v := *mp.AutoDiscoverWorkspace
			cfg.Plugins.AutoDiscoverWorkspace = &v
		}
		if mp.BuiltinMarketEnabled != nil {
			v := *mp.BuiltinMarketEnabled
			cfg.Plugins.BuiltinMarketEnabled = &v
		}
		if mp.AutoLocalMarkets != nil {
			v := *mp.AutoLocalMarkets
			cfg.Plugins.AutoLocalMarkets = &v
		}
		if mp.LocalMarketProviders != nil {
			if cfg.Plugins.LocalMarketProviders == nil {
				cfg.Plugins.LocalMarketProviders = &contracts.LocalMarketProvidersConfig{}
			}
			if mp.LocalMarketProviders.ClaudeCode != nil {
				v := *mp.LocalMarketProviders.ClaudeCode
				cfg.Plugins.LocalMarketProviders.ClaudeCode = &v
			}
			if mp.LocalMarketProviders.Codex != nil {
				v := *mp.LocalMarketProviders.Codex
				cfg.Plugins.LocalMarketProviders.Codex = &v
			}
		}
		if mp.AutoCheckUpdates != nil {
			v := *mp.AutoCheckUpdates
			cfg.Plugins.AutoCheckUpdates = &v
		}
		if mp.AgentsEcosystem != nil || mp.ClaudeEcosystem != nil || mp.CodexEcosystem != nil {
			if cfg.Plugins.Ecosystems == nil {
				cfg.Plugins.Ecosystems = &contracts.EcosystemDiscoveryConfig{}
			}
			mergeEcoFlags := func(dst **contracts.EcosystemCapabilityFlags, src *contracts.EcosystemCapabilityFlags) {
				if src == nil {
					return
				}
				if *dst == nil {
					*dst = &contracts.EcosystemCapabilityFlags{}
				}
				if src.Enabled != nil {
					v := *src.Enabled
					(*dst).Enabled = &v
				}
				if src.Skills != nil {
					v := *src.Skills
					(*dst).Skills = &v
				}
				if src.Plugins != nil {
					v := *src.Plugins
					(*dst).Plugins = &v
				}
				if src.Mcp != nil {
					v := *src.Mcp
					(*dst).Mcp = &v
				}
			}
			mergeEcoFlags(&cfg.Plugins.Ecosystems.Agents, mp.AgentsEcosystem)
			mergeEcoFlags(&cfg.Plugins.Ecosystems.ClaudeCode, mp.ClaudeEcosystem)
			mergeEcoFlags(&cfg.Plugins.Ecosystems.Codex, mp.CodexEcosystem)
		}
		if mp.CustomDiscoveryDirs != nil {
			cleanedDirs, vErr := ValidateCustomDiscoveryDirs(*mp.CustomDiscoveryDirs, m.paths.HomeDir, m.paths.RootDir)
			if vErr != nil {
				return nil, vErr
			}
			cfg.Plugins.CustomDiscoveryDirs = &cleanedDirs
		}
	}

	var proxyAuthToWrite *contracts.AuthConfig
	var proxyAuthRawTop map[string]json.RawMessage
	if patch.NetworkProxy != nil {
		authCfg, rawTop, aErr := m.readAuthUnlocked()
		if aErr != nil {
			return nil, aErr
		}
		authDirty, pErr := m.applyNetworkProxyPatchUnlocked(cfg, authCfg, patch.NetworkProxy)
		if pErr != nil {
			return nil, pErr
		}
		if authDirty {
			proxyAuthToWrite = authCfg
			proxyAuthRawTop = rawTop
		}
	}

	if err := validateSettingsStruct(cfg); err != nil {
		return nil, err
	}
	if proxyAuthToWrite != nil {
		if err := m.writeAuthUnlocked(proxyAuthToWrite, proxyAuthRawTop); err != nil {
			return nil, err
		}
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (m *Manager) applyNetworkProxyPatchUnlocked(
	cfg *contracts.SettingsConfig,
	authCfg *contracts.AuthConfig,
	patch *contracts.NetworkProxyPatch,
) (bool, error) {
	if cfg.NetworkProxy == nil {
		cfg.NetworkProxy = &contracts.NetworkProxyConfig{}
	}
	oldEndpointKey := contracts.BuildProxyEndpointKey(cfg.NetworkProxy)

	if patch.Mode != nil {
		cfg.NetworkProxy.Mode = *patch.Mode
	}
	if patch.UsePerProtocol != nil {
		v := *patch.UsePerProtocol
		cfg.NetworkProxy.UsePerProtocol = &v
	}
	applyEndpoint := func(dst **contracts.ProxyEndpointConfig, src *contracts.ProxyEndpointConfig) {
		if src == nil {
			return
		}
		if strings.TrimSpace(src.Host) == "" && src.Port == 0 {
			*dst = nil
			return
		}
		cp := *src
		*dst = &cp
	}
	applyEndpoint(&cfg.NetworkProxy.Unified, patch.Unified)
	applyEndpoint(&cfg.NetworkProxy.HTTP, patch.HTTP)
	applyEndpoint(&cfg.NetworkProxy.HTTPS, patch.HTTPS)
	applyEndpoint(&cfg.NetworkProxy.SOCKS5, patch.SOCKS5)

	if patch.BypassPrivateRanges != nil {
		v := *patch.BypassPrivateRanges
		cfg.NetworkProxy.BypassPrivateRanges = &v
	}
	if patch.BypassList != nil {
		cp := append([]string(nil), (*patch.BypassList)...)
		cfg.NetworkProxy.BypassList = &cp
	}
	if patch.ApplyToHarnesses != nil {
		v := *patch.ApplyToHarnesses
		cfg.NetworkProxy.ApplyToHarnesses = &v
	}
	if patch.ApplyToTerminal != nil {
		v := *patch.ApplyToTerminal
		cfg.NetworkProxy.ApplyToTerminal = &v
	}

	if err := ValidateNetworkProxyConfig(cfg.NetworkProxy); err != nil {
		return false, err
	}

	newEndpointKey := contracts.BuildProxyEndpointKey(cfg.NetworkProxy)
	hasExistingAuth := authCfg != nil && authCfg.Proxy != nil && strings.TrimSpace(authCfg.Proxy.Password) != ""
	existingKey := ""
	legacyEmptyEndpointKey := false
	if hasExistingAuth {
		existingKey = strings.TrimSpace(authCfg.Proxy.EndpointKey)
		if existingKey == "" && oldEndpointKey != "" {
			existingKey = oldEndpointKey
			legacyEmptyEndpointKey = true
		}
	}

	authDirty := false
	clearAuth := patch.ClearAuth != nil && *patch.ClearAuth
	newPassword := ""
	hasNewPassword := false
	if patch.Password != nil && strings.TrimSpace(*patch.Password) != "" {
		newPassword = *patch.Password
		if strings.HasPrefix(strings.TrimSpace(newPassword), "!") {
			return false, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigInvalid,
				"proxy password cannot use shell command credentials (!command)",
				nil,
			)
		}
		hasNewPassword = true
	}

	switch {
	case clearAuth:
		if authCfg.Proxy != nil {
			authCfg.Proxy = nil
			authDirty = true
		}
	case hasNewPassword:
		user := ""
		if patch.Username != nil {
			user = strings.TrimSpace(*patch.Username)
		} else if authCfg.Proxy != nil {
			user = strings.TrimSpace(authCfg.Proxy.Username)
		}
		authCfg.Proxy = &contracts.ProxyAuthConfig{
			EndpointKey: newEndpointKey,
			Username:    user,
			Password:    newPassword,
		}
		authDirty = true
	default:
		// 无论当前处于 system/direct/manual 何种模式，只要存在已保存密码且端点签名键发生变化，
		// 在未显式重输密码且未 clear_auth 时一律拒绝，彻底封堵非 manual 静默重绑跨主机窃密与 UI 幽灵死锁。
		if hasExistingAuth && existingKey != newEndpointKey {
			return false, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonProxyAuthReenterRequired,
				"proxy protocol, host, or port changed; re-enter password or clear authentication",
				nil,
			).WithViolations(contracts.NewFieldViolation("network_proxy.password", contracts.ReasonProxyAuthReenterRequired, nil))
		}
		if hasExistingAuth {
			if legacyEmptyEndpointKey && existingKey != "" {
				authCfg.Proxy.EndpointKey = existingKey
				authDirty = true
			}
			if patch.Username != nil {
				nextUser := strings.TrimSpace(*patch.Username)
				if authCfg.Proxy.Username != nextUser {
					authCfg.Proxy.Username = nextUser
					authDirty = true
				}
			}
		}
	}

	cfg.NetworkProxy.UpdatedAtUnixMs = m.now().UnixMilli()
	return authDirty, nil
}

func buildStaticNetworkProxySummary(settings *contracts.NetworkProxyConfig, auth *contracts.ProxyAuthConfig) *corev1.NetworkProxySettingsSummary {
	var mgr *netproxy.Manager
	return mgr.Summary(settings, auth)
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

// ListMcpServers 读取 settings.json 并返回已配置的全部 MCP 服务器条目深拷贝切片。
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
	for i, s := range cfg.McpServers {
		out[i] = cloneMcpServerConfig(s)
	}
	return out, nil
}

// UpsertMcpServer 新增或局部更新 settings.json 中的手工 MCP 服务器配置并原子写回磁盘。
// 支持 env / headers 的增量合并与 unset_*_keys 显式删除，并在更新既有条目时保留 tool_approval_overrides。
func (m *Manager) UpsertMcpServer(_ context.Context, req contracts.McpServerUpsert) (*contracts.McpServerConfig, error) {
	name := strings.TrimSpace(req.Name)
	if err := ValidateMcpServerName(name); err != nil {
		return nil, err
	}
	transport := strings.ToLower(strings.TrimSpace(req.Transport))
	if transport == "" && strings.TrimSpace(req.Command) != "" {
		transport = "stdio"
	}
	switch transport {
	case "stdio":
		if strings.TrimSpace(req.Command) == "" {
			return nil, fmt.Errorf("%w: stdio mcp server %q requires non-empty command", contracts.ErrInvalidArgument, name)
		}
	case "http", "sse":
		if err := validateHTTPOrHTTPSURL(req.URL, transport+" mcp server url"); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("%w: unsupported mcp transport %q (expected stdio|http|sse)", contracts.ErrInvalidArgument, req.Transport)
	}
	if req.StartupTimeoutSec < 0 {
		return nil, fmt.Errorf("%w: startup_timeout_sec cannot be negative", contracts.ErrInvalidArgument)
	}
	if req.ToolTimeoutSec < 0 {
		return nil, fmt.Errorf("%w: tool_timeout_sec cannot be negative", contracts.ErrInvalidArgument)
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

	existingIdx := -1
	var existing contracts.McpServerConfig
	for i, s := range cfg.McpServers {
		if strings.TrimSpace(s.Name) == name {
			existingIdx = i
			existing = s
			break
		}
	}

	mergedEnv := mergeStringMapWithUnset(existing.Env, req.Env, req.UnsetEnvKeys)
	mergedHeaders := mergeStringMapWithUnset(existing.Headers, req.Headers, req.UnsetHeaderKeys)

	var overrides map[string]string
	if len(existing.ToolApprovalOverrides) > 0 {
		overrides = make(map[string]string, len(existing.ToolApprovalOverrides))
		for k, v := range existing.ToolApprovalOverrides {
			overrides[k] = v
		}
	}

	entry := contracts.McpServerConfig{
		Name:                  name,
		Transport:             transport,
		Headers:               mergedHeaders,
		Env:                   mergedEnv,
		StartupTimeoutSec:     req.StartupTimeoutSec,
		ToolTimeoutSec:        req.ToolTimeoutSec,
		ToolApprovalOverrides: overrides,
		Enabled:               req.Enabled,
	}
	if transport == "stdio" {
		entry.Command = strings.TrimSpace(req.Command)
		if len(req.Args) > 0 {
			entry.Args = append([]string(nil), req.Args...)
		}
		entry.Cwd = strings.TrimSpace(req.Cwd)
	} else {
		entry.URL = strings.TrimSpace(req.URL)
	}

	if existingIdx >= 0 {
		cfg.McpServers[existingIdx] = entry
	} else {
		cfg.McpServers = append(cfg.McpServers, entry)
	}

	if err := validateSettingsStruct(cfg); err != nil {
		return nil, err
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	cloned := cloneMcpServerConfig(entry)
	return &cloned, nil
}

// DeleteMcpServer 移除 settings.json 中指定名称的手工 MCP 服务器条目并原子写回。
func (m *Manager) DeleteMcpServer(_ context.Context, rawName string) (bool, error) {
	name := strings.TrimSpace(rawName)
	if err := ValidateMcpServerName(name); err != nil {
		return false, err
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return false, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return false, err
	}

	foundIdx := -1
	for i, s := range cfg.McpServers {
		if strings.TrimSpace(s.Name) == name {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		return false, nil
	}

	cfg.McpServers = append(cfg.McpServers[:foundIdx], cfg.McpServers[foundIdx+1:]...)
	if len(cfg.McpServers) == 0 {
		cfg.McpServers = nil
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return false, err
	}
	return true, nil
}

// SetMcpServerEnabled 切换 settings.json 中指定手工 MCP 服务器的启用状态并原子写回磁盘。
func (m *Manager) SetMcpServerEnabled(_ context.Context, rawName string, enabled bool) (*contracts.McpServerConfig, error) {
	name := strings.TrimSpace(rawName)
	if err := ValidateMcpServerName(name); err != nil {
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

	for i, s := range cfg.McpServers {
		if strings.TrimSpace(s.Name) == name {
			cfg.McpServers[i].Enabled = enabled
			if err := m.writeSettingsUnlocked(cfg); err != nil {
				return nil, err
			}
			cloned := cloneMcpServerConfig(cfg.McpServers[i])
			return &cloned, nil
		}
	}
	return nil, fmt.Errorf("%w: mcp server %q not found in settings", contracts.ErrNotFound, name)
}

// ListMarketSources 返回已订阅的全部扩展市场源列表，并始终确保内置官方源（id="official"）位于首位。
// 若用户在 settings.json 中显式覆写了官方源的 enabled 状态，保留用户配置；官方源的 URL、kind 与 builtin 属性不可篡改。
func (m *Manager) ListMarketSources(_ context.Context) ([]contracts.MarketSourceConfig, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}

	resolvedMarket := contracts.ResolveMarketplaceSettings(cfg.Plugins)
	official := defaultOfficialMarketSource()
	custom := make([]contracts.MarketSourceConfig, 0, len(cfg.MarketSources))
	seen := map[string]struct{}{OfficialMarketSourceID: {}}

	for _, s := range cfg.MarketSources {
		id := strings.ToLower(strings.TrimSpace(s.ID))
		if id == "" {
			continue
		}
		if id == OfficialMarketSourceID {
			official.Enabled = s.Enabled
			if name := strings.TrimSpace(s.Name); name != "" {
				official.Name = name
			}
			if len(s.PinnedPubkeys) > 0 {
				official.PinnedPubkeys = cloneTrimmedSlice(s.PinnedPubkeys)
			}
			official.AuthSecretRef = strings.TrimSpace(s.AuthSecretRef)
			if scope := strings.TrimSpace(s.Scope); scope != "" {
				official.Scope = contracts.NormalizeMarketSourceScope(scope)
			}
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		entry := cloneMarketSourceConfig(s)
		entry.ID = id
		entry.Builtin = false
		entry.Scope = contracts.NormalizeMarketSourceScope(entry.Scope)
		if strings.TrimSpace(entry.Name) == "" {
			entry.Name = id
		}
		custom = append(custom, entry)
	}

	out := make([]contracts.MarketSourceConfig, 0, 1+len(custom))
	if resolvedMarket.BuiltinMarketEnabled {
		out = append(out, official)
	}
	out = append(out, custom...)
	return out, nil
}

// UpsertMarketSource 新增或更新 settings.json 中 market_sources[] 的指定市场源配置并原子写回。
// 校验源 ID 与 URL（仅允许 http/https），且严禁修改内置官方源的 URL 或 kind。
func (m *Manager) UpsertMarketSource(_ context.Context, src contracts.MarketSourceConfig) (*contracts.MarketSourceConfig, error) {
	id := strings.ToLower(strings.TrimSpace(src.ID))
	if err := ValidateMarketSourceID(id); err != nil {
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

	existingIdx := -1
	var existing contracts.MarketSourceConfig
	for i, s := range cfg.MarketSources {
		if strings.ToLower(strings.TrimSpace(s.ID)) == id {
			existingIdx = i
			existing = s
			break
		}
	}

	rawKind := strings.ToLower(strings.TrimSpace(src.Kind))
	rawURL := strings.TrimSpace(src.URL)
	rawName := strings.TrimSpace(src.Name)

	var updated contracts.MarketSourceConfig
	if id == OfficialMarketSourceID || (existingIdx >= 0 && existing.Builtin) {
		if rawURL != "" && rawURL != OfficialMarketSourceURL {
			return nil, fmt.Errorf("%w: builtin market source %q url cannot be modified", contracts.ErrPreconditionFailed, id)
		}
		if rawKind != "" && rawKind != OfficialMarketSourceKind {
			return nil, fmt.Errorf("%w: builtin market source %q kind cannot be modified", contracts.ErrPreconditionFailed, id)
		}
		name := rawName
		if name == "" {
			if existingName := strings.TrimSpace(existing.Name); existingName != "" {
				name = existingName
			} else {
				name = OfficialMarketSourceName
			}
		}
		pinned := cloneTrimmedSlice(src.PinnedPubkeys)
		if len(pinned) == 0 && len(existing.PinnedPubkeys) > 0 && src.PinnedPubkeys == nil {
			pinned = cloneTrimmedSlice(existing.PinnedPubkeys)
		}
		scope := strings.TrimSpace(src.Scope)
		if scope == "" {
			scope = strings.TrimSpace(existing.Scope)
		}
		scope = contracts.NormalizeMarketSourceScope(scope)
		updated = contracts.MarketSourceConfig{
			ID:            OfficialMarketSourceID,
			Name:          name,
			Kind:          OfficialMarketSourceKind,
			URL:           OfficialMarketSourceURL,
			Enabled:       src.Enabled,
			Builtin:       true,
			PinnedPubkeys: pinned,
			AuthSecretRef: strings.TrimSpace(src.AuthSecretRef),
			Scope:         scope,
		}
		if existingIdx >= 0 {
			cfg.MarketSources[existingIdx] = updated
		} else {
			cfg.MarketSources = append([]contracts.MarketSourceConfig{updated}, cfg.MarketSources...)
		}
	} else {
		switch rawKind {
		case "http_api", "static_index", "agent_marketplace_url":
			if err := validateHTTPOrHTTPSURL(rawURL, "market source url"); err != nil {
				return nil, err
			}
		case "agent_marketplace_git":
			normGitURL, gErr := normalizeAndValidateGitMarketURL(rawURL)
			if gErr != nil {
				return nil, gErr
			}
			rawURL = normGitURL
		case "agent_marketplace_local":
			if rawURL == "" || !filepath.IsAbs(rawURL) || strings.ContainsRune(rawURL, '\x00') {
				return nil, fmt.Errorf("%w: agent_marketplace_local requires an absolute local path (got %q)", contracts.ErrInvalidArgument, src.URL)
			}
			rawURL = filepath.Clean(rawURL)
		default:
			return nil, fmt.Errorf("%w: invalid market source kind %q (expected http_api|static_index|agent_marketplace_git|agent_marketplace_url|agent_marketplace_local)", contracts.ErrInvalidArgument, src.Kind)
		}
		name := rawName
		if name == "" {
			name = id
		}
		scope := strings.TrimSpace(src.Scope)
		if scope == "" && existingIdx >= 0 {
			scope = strings.TrimSpace(existing.Scope)
		}
		if scope == "" && strings.HasPrefix(rawKind, "agent_marketplace_") {
			scope = contracts.MarketSourceScopeAgentPlugin
		}
		scope = contracts.NormalizeMarketSourceScope(scope)
		updated = contracts.MarketSourceConfig{
			ID:            id,
			Name:          name,
			Kind:          rawKind,
			URL:           rawURL,
			Enabled:       src.Enabled,
			Builtin:       false,
			Ecosystem:     strings.TrimSpace(src.Ecosystem),
			PinnedPubkeys: cloneTrimmedSlice(src.PinnedPubkeys),
			AuthSecretRef: strings.TrimSpace(src.AuthSecretRef),
			Scope:         scope,
		}
		if existingIdx >= 0 {
			cfg.MarketSources[existingIdx] = updated
		} else {
			cfg.MarketSources = append(cfg.MarketSources, updated)
		}
	}

	if err := validateSettingsStruct(cfg); err != nil {
		return nil, err
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return nil, err
	}
	cloned := cloneMarketSourceConfig(updated)
	return &cloned, nil
}

// RemoveMarketSource 移除 settings.json 中指定的自定义市场源；严禁删除 builtin=true 的官方源。
func (m *Manager) RemoveMarketSource(_ context.Context, rawID string) (bool, error) {
	id := strings.ToLower(strings.TrimSpace(rawID))
	if err := ValidateMarketSourceID(id); err != nil {
		return false, err
	}
	if id == OfficialMarketSourceID {
		return false, fmt.Errorf("%w: builtin market source %q cannot be removed", contracts.ErrPreconditionFailed, id)
	}

	unlock, err := m.lockConfig()
	if err != nil {
		return false, err
	}
	defer unlock()

	cfg, err := m.readSettingsUnlocked()
	if err != nil {
		return false, err
	}

	foundIdx := -1
	for i, s := range cfg.MarketSources {
		if strings.ToLower(strings.TrimSpace(s.ID)) == id {
			if s.Builtin {
				return false, fmt.Errorf("%w: builtin market source %q cannot be removed", contracts.ErrPreconditionFailed, id)
			}
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		return false, nil
	}

	cfg.MarketSources = append(cfg.MarketSources[:foundIdx], cfg.MarketSources[foundIdx+1:]...)
	if len(cfg.MarketSources) == 0 {
		cfg.MarketSources = nil
	}
	if err := m.writeSettingsUnlocked(cfg); err != nil {
		return false, err
	}
	return true, nil
}

// HarnessKindKey 返回执行引擎枚举在 settings.json 中使用的规范 snake_case 键名。
// 若枚举值不受支持，第二个返回值为 false。
func HarnessKindKey(kind corev1.HarnessKind) (string, bool) {
	return contracts.HarnessKindSettingsKey(kind)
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
	if strings.TrimSpace(cfg.Locale) != "" {
		cfg.Locale = contracts.NormalizeSettingsLocale(cfg.Locale)
	}
	if cfg.BambooCapabilities != nil && strings.TrimSpace(cfg.BambooCapabilities.OutputLocale) != "" {
		cfg.BambooCapabilities.OutputLocale = contracts.NormalizeOutputLocale(cfg.BambooCapabilities.OutputLocale)
	}
	m.localeCache.Store(contracts.ResolveSettingsLocale(cfg.Locale))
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
	if err := WriteFileAtomically(m.paths.SettingsFile, raw, sensitiveFilePerm); err != nil {
		return err
	}
	if cfg != nil {
		m.localeCache.Store(contracts.ResolveSettingsLocale(cfg.Locale))
	}
	return nil
}

func validateSettingsStruct(cfg *contracts.SettingsConfig) error {
	if cfg == nil {
		return nil
	}
	if cfg.DefaultModel != "" && cfg.DefaultProvider == "" {
		return contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonConfigDefaultModelMissingProvider,
			"default_model requires default_provider",
			nil,
		).WithViolations(contracts.NewFieldViolation("default_provider", contracts.ReasonConfigDefaultModelMissingProvider, nil))
	}
	if cfg.BambooCapabilities != nil && cfg.BambooCapabilities.ModelID != "" && cfg.BambooCapabilities.ProviderID == "" {
		return contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonConfigDefaultModelMissingProvider,
			"bamboo_capabilities.model_id requires bamboo_capabilities.provider_id",
			nil,
		).WithViolations(contracts.NewFieldViolation("bamboo_capabilities.provider_id", contracts.ReasonConfigDefaultModelMissingProvider, nil))
	}
	if strings.TrimSpace(cfg.SocketPath) != "" {
		if err := ValidateSocketPath(cfg.SocketPath); err != nil {
			return err
		}
	}
	if cfg.Direct != nil && len(cfg.Direct.AdvertiseAddrs) > 0 {
		cleaned, err := ValidateDirectAdvertiseAddrs(cfg.Direct.AdvertiseAddrs)
		if err != nil {
			return err
		}
		cfg.Direct.AdvertiseAddrs = cleaned
	}
	if err := contracts.ValidateHarnessPoolConfig(cfg.HarnessPool); err != nil {
		return err
	}
	if err := contracts.ValidateDaemonUpdateConfig(cfg.Update); err != nil {
		return err
	}
	switch cfg.AutoArchiveIdleDays {
	case 0, 7, 14, 30:
	default:
		return contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonConfigInvalid,
			"auto_archive_idle_days must be 0, 7, 14 or 30",
			nil,
		).WithViolations(contracts.NewFieldViolation("auto_archive_idle_days", contracts.ReasonConfigInvalid, nil))
	}
	if err := contracts.ValidateArchiveSnapshotRetentionDays(cfg.ArchiveSnapshotRetentionDays); err != nil {
		return err
	}
	if err := contracts.ValidateRollbackConfig(cfg.Rollback); err != nil {
		return err
	}
	if err := ValidateNetworkProxyConfig(cfg.NetworkProxy); err != nil {
		return err
	}
	if cfg.Automation != nil && cfg.Automation.MaxConcurrentRuns != nil {
		v := *cfg.Automation.MaxConcurrentRuns
		if v < 1 || v > contracts.MaxAutomationConcurrentRunsLimit {
			meta := map[string]string{
				"limit":  strconv.Itoa(contracts.MaxAutomationConcurrentRunsLimit),
				"actual": strconv.Itoa(v),
			}
			return contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigAutomationLimitOutOfRange,
				fmt.Sprintf("automation.max_concurrent_runs must be between 1 and %d (got %d)", contracts.MaxAutomationConcurrentRunsLimit, v),
				meta,
			).WithViolations(contracts.NewFieldViolation("automation_max_concurrent_runs", contracts.ReasonConfigAutomationLimitOutOfRange, meta))
		}
	}
	return nil
}

func defaultOfficialMarketSource() contracts.MarketSourceConfig {
	return contracts.MarketSourceConfig{
		ID:      OfficialMarketSourceID,
		Name:    OfficialMarketSourceName,
		Kind:    OfficialMarketSourceKind,
		URL:     OfficialMarketSourceURL,
		Enabled: true,
		Builtin: true,
		Scope:   contracts.MarketSourceScopeHybrid,
	}
}

func validateHTTPOrHTTPSURL(raw, fieldName string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("%w: %s is required", contracts.ErrInvalidArgument, fieldName)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("%w: invalid %s %q: %v", contracts.ErrInvalidArgument, fieldName, raw, err)
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	if (scheme != "http" && scheme != "https") || strings.TrimSpace(parsed.Host) == "" {
		return fmt.Errorf("%w: %s must be an http or https URL with non-empty host (got %q)", contracts.ErrInvalidArgument, fieldName, raw)
	}
	return nil
}

func normalizeAndValidateGitMarketURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "-") || strings.ContainsAny(trimmed, " \t\r\n\x00") {
		return "", fmt.Errorf("%w: invalid git marketplace url %q", contracts.ErrInvalidArgument, raw)
	}
	// 支持 github:owner/repo 或 owner/repo 简写，自动展开为标准 https://github.com/owner/repo.git。
	if strings.HasPrefix(strings.ToLower(trimmed), "github:") {
		repo := strings.TrimPrefix(trimmed[7:], "/")
		if !strings.Contains(repo, "/") || strings.Contains(repo, "..") {
			return "", fmt.Errorf("%w: invalid github repo shorthand %q", contracts.ErrInvalidArgument, raw)
		}
		if !strings.HasSuffix(repo, ".git") {
			repo += ".git"
		}
		return "https://github.com/" + repo, nil
	}
	if !strings.Contains(trimmed, "://") && !strings.HasPrefix(trimmed, "git@") {
		parts := strings.Split(trimmed, "/")
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" && !strings.Contains(trimmed, "..") {
			repo := strings.TrimSuffix(parts[1], ".git") + ".git"
			return "https://github.com/" + parts[0] + "/" + repo, nil
		}
		return "", fmt.Errorf("%w: git marketplace url must be https://, ssh://, git@ or owner/repo (got %q)", contracts.ErrInvalidArgument, raw)
	}
	if strings.HasPrefix(trimmed, "git@") {
		if !strings.Contains(trimmed, ":") {
			return "", fmt.Errorf("%w: invalid scp-style git url %q", contracts.ErrInvalidArgument, raw)
		}
		return trimmed, nil
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: invalid git marketplace url %q: %v", contracts.ErrInvalidArgument, raw, err)
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	if (scheme != "http" && scheme != "https" && scheme != "ssh") || strings.TrimSpace(parsed.Host) == "" {
		return "", fmt.Errorf("%w: unsupported git marketplace url scheme %q", contracts.ErrInvalidArgument, parsed.Scheme)
	}
	return trimmed, nil
}

func mergeStringMapWithUnset(existing, patch map[string]string, unsetKeys []string) map[string]string {
	merged := make(map[string]string, len(existing)+len(patch))
	for k, v := range existing {
		merged[k] = v
	}
	for _, k := range unsetKeys {
		delete(merged, strings.TrimSpace(k))
	}
	for k, v := range patch {
		trimmedKey := strings.TrimSpace(k)
		if trimmedKey == "" {
			continue
		}
		merged[trimmedKey] = v
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func cloneTrimmedSlice(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func cloneMcpServerConfig(cfg contracts.McpServerConfig) contracts.McpServerConfig {
	cloned := cfg
	if len(cfg.Args) > 0 {
		cloned.Args = append([]string(nil), cfg.Args...)
	}
	if len(cfg.Headers) > 0 {
		cloned.Headers = make(map[string]string, len(cfg.Headers))
		for k, v := range cfg.Headers {
			cloned.Headers[k] = v
		}
	}
	if len(cfg.Env) > 0 {
		cloned.Env = make(map[string]string, len(cfg.Env))
		for k, v := range cfg.Env {
			cloned.Env[k] = v
		}
	}
	if len(cfg.ToolApprovalOverrides) > 0 {
		cloned.ToolApprovalOverrides = make(map[string]string, len(cfg.ToolApprovalOverrides))
		for k, v := range cfg.ToolApprovalOverrides {
			cloned.ToolApprovalOverrides[k] = v
		}
	}
	return cloned
}

func cloneMarketSourceConfig(src contracts.MarketSourceConfig) contracts.MarketSourceConfig {
	cloned := src
	if len(src.PinnedPubkeys) > 0 {
		cloned.PinnedPubkeys = append([]string(nil), src.PinnedPubkeys...)
	}
	return cloned
}
