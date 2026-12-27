package config

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出配置管理器、构造函数与汇总诊断方法
// ==============================

// Manager 管理 ~/.verdor/daemon/ 下的本地配置文件、宿主机身份、直连 TLS 证书与全局指令解析，
// 实现 [contracts.ConfigManager] 契约并通过进程内互斥锁与跨进程 flock 保障并发读写安全。
type Manager struct {
	paths              contracts.Paths  // 构造时解析并冻结的全局与宿主机路径布局
	hostname           string           // 探测或注入覆盖的宿主机主机名
	machineFingerprint string           // 机器标识的完整 SHA-256 指纹
	extraTLSSANs       []string         // 附加到直连自签名 TLS 证书的额外 SAN 列表
	now                func() time.Time // 可注入的当前时钟源函数

	assistanceRevision atomic.Uint64
	localeCache        atomic.Value // 缓存最近一次读写的规范化顶层 locale（string），供拦截器无锁读取
	configMu           sync.Mutex   // 进程内互斥锁，与跨进程 .config.lock flock 配合串行化配置访问
}

// AssistanceRevision 用于识别同一节点上授权撤销后恢复的旧任务。
func (m *Manager) AssistanceRevision() uint64 { return m.assistanceRevision.Load() }

// CurrentLocale 返回当前内存缓存的节点顶层语言偏好（"" | "system" | "zh-CN" | "en-US"）。
// 供传输层语言协商拦截器无锁读取，避免在 RPC 热路径上持有文件锁或触发磁盘 I/O。
func (m *Manager) CurrentLocale() string {
	if m == nil {
		return ""
	}
	if v, ok := m.localeCache.Load().(string); ok {
		return v
	}
	return ""
}

// NewManager 解析配置目录布局，按 0700 权限初始化 ~/.verdor/daemon/ 与宿主机目录
// （刻意不创建 AGENTS.md 或 ~/.verdor/desktop/），并返回就绪的 [Manager] 实例。
func NewManager(opts ...Option) (*Manager, error) {
	cfg := applyOptions(opts)
	paths, hostname, fp, err := resolvePathsWithMeta(cfg)
	if err != nil {
		return nil, err
	}
	if err := EnsureLayout(paths); err != nil {
		return nil, err
	}
	mgr := &Manager{
		paths:              paths,
		hostname:           hostname,
		machineFingerprint: fp,
		extraTLSSANs:       append([]string(nil), cfg.extraTLSSANs...),
		now:                cfg.now,
	}
	if s, readErr := mgr.readSettingsUnlocked(); readErr == nil && s != nil {
		mgr.localeCache.Store(contracts.ResolveSettingsLocale(s.Locale))
	} else {
		mgr.localeCache.Store(contracts.SettingsLocaleSystem)
	}
	return mgr, nil
}

// Paths 返回管理器在初始化阶段解析完成的不可变路径布局副本。
func (m *Manager) Paths() contracts.Paths {
	return m.paths
}

// Identity 在配置锁保护下加载或原子生成 daemon/hosts/<hosthash>/identity.json。
func (m *Manager) Identity(_ context.Context) (*contracts.HostIdentity, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return LoadOrCreateIdentity(m.paths, m.hostname, m.machineFingerprint, m.now())
}

// DirectTLSConfig 在配置锁保护下加载或生成自签名 ECDSA P-256、TLS 1.3 直连服务端配置束。
func (m *Manager) DirectTLSConfig(_ context.Context) (*contracts.DirectTLSBundle, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return EnsureDirectTLS(m.paths, m.hostname, m.extraTLSSANs, m.now())
}

// ResolveInstruction 按固定优先级解析用户级全局指令文件快照。
func (m *Manager) ResolveInstruction(_ context.Context) (*contracts.InstructionSnapshot, error) {
	return ResolveGlobalInstruction(m.paths)
}

// ConfigSummary 返回严格脱敏的全局配置摘要，其中绝不包含明文密钥、访问令牌或全局指令正文。
func (m *Manager) ConfigSummary(_ context.Context) (*corev1.GetConfigSummaryResponse, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	return m.buildConfigSummaryUnlocked()
}

// Diagnostics 执行配置文件校验、Unix 域套接字字节预算检查、默认模型引用一致性检查、
// 全局指令解析检查与可选的 SQLite 存储完整性检查，且绝不暴露敏感凭据或指令正文。
func (m *Manager) Diagnostics(ctx context.Context, store contracts.Store) (*corev1.GetDiagnosticsResponse, error) {
	unlock, err := m.lockConfig()
	if err != nil {
		return nil, err
	}
	defer unlock()

	resp := &corev1.GetDiagnosticsResponse{
		DaemonDir:    m.paths.DaemonDir,
		SocketPath:   m.paths.DefaultSocketPath,
		DatabasePath: m.paths.DatabaseFile,
	}

	// 1. 检查 settings.json。
	settingsCfg, settingsErr := m.readSettingsUnlocked()
	if settingsErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "settings",
			Status:  "error",
			Message: settingsErr.Error(),
		})
	} else {
		if strings.TrimSpace(settingsCfg.SocketPath) != "" {
			resp.SocketPath = filepath.Clean(settingsCfg.SocketPath)
		}
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "settings",
			Status:  "ok",
			Message: "settings.json valid",
		})
	}

	// 2. 检查 UDS 路径长度预算。
	if sockErr := ValidateSocketPath(resp.SocketPath); sockErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "socket_path",
			Status:  "error",
			Message: sockErr.Error(),
		})
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "socket_path",
			Status:  "ok",
			Message: fmt.Sprintf("socket path within %d-byte limit (%d bytes)", MaxSocketPathBytes, len(resp.SocketPath)),
		})
	}

	// 3. 检查 models.json。
	modelsCfg, _, modelsErr := m.readModelsUnlocked()
	if modelsErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "models",
			Status:  "error",
			Message: modelsErr.Error(),
		})
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "models",
			Status:  "ok",
			Message: fmt.Sprintf("%d model provider(s) configured", len(modelsCfg.Providers)),
		})
	}

	// 4. 检查 auth.json（严格脱敏）。
	authCfg, _, authErr := m.readAuthUnlocked()
	if authErr != nil {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "auth",
			Status:  "error",
			Message: authErr.Error(),
		})
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "auth",
			Status:  "ok",
			Message: fmt.Sprintf("auth.json valid (%d model provider auth entries)", len(authCfg.ModelsProvider)),
		})
	}

	// 5. 检查默认模型引用一致性。
	if settingsErr == nil && modelsErr == nil && (settingsCfg.DefaultProvider != "" || settingsCfg.DefaultModel != "") {
		if err := validateDefaultModelReference(settingsCfg, modelsCfg); err != nil {
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "default_model",
				Status:  "warn",
				Message: err.Error(),
			})
		} else {
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "default_model",
				Status:  "ok",
				Message: fmt.Sprintf("default model %s/%s resolved", settingsCfg.DefaultProvider, settingsCfg.DefaultModel),
			})
		}
	}

	// 6. 检查全局指令解析（绝不包含文件正文）。
	snap, instErr := ResolveGlobalInstruction(m.paths)
	if instErr != nil {
		resp.InstructionSource = corev1.InstructionSource_INSTRUCTION_SOURCE_UNSPECIFIED
		resp.InstructionError = instErr.Error()
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "global_instruction",
			Status:  "error",
			Message: instErr.Error(),
		})
	} else {
		resp.InstructionSource = snap.Source
		resp.InstructionPath = snap.Path
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "global_instruction",
			Status:  "ok",
			Message: fmt.Sprintf("source=%s byte_size=%d", snap.Source.String(), snap.ByteSize),
		})
	}

	// 7. 检查 SQLite 存储完整性。
	if store != nil {
		if dbErr := store.IntegrityCheck(ctx); dbErr != nil {
			resp.DatabaseOk = false
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "database",
				Status:  "error",
				Message: dbErr.Error(),
			})
		} else {
			resp.DatabaseOk = true
			resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
				Name:    "database",
				Status:  "ok",
				Message: "sqlite integrity_check ok",
			})
		}
	} else {
		resp.Checks = append(resp.Checks, &corev1.DiagnosticCheck{
			Name:    "database",
			Status:  "warn",
			Message: "store not attached",
		})
	}

	return resp, nil
}

// ==============================
// 私有接口断言、配置锁与摘要构建助手
// ==============================

var _ contracts.ConfigManager = (*Manager)(nil)

func (m *Manager) buildConfigSummaryUnlocked() (*corev1.GetConfigSummaryResponse, error) {
	settingsCfg, err := m.readSettingsUnlocked()
	if err != nil {
		return nil, err
	}
	modelsCfg, _, err := m.readModelsUnlocked()
	if err != nil {
		return nil, err
	}
	authCfg, _, err := m.readAuthUnlocked()
	if err != nil {
		return nil, err
	}

	socketPath := m.paths.DefaultSocketPath
	if strings.TrimSpace(settingsCfg.SocketPath) != "" {
		socketPath = filepath.Clean(settingsCfg.SocketPath)
	}

	updateChannel, allowRemoteUpdate := contracts.ResolveUpdateConfig(settingsCfg.Update)
	maxRollbackCheckpoints := uint32(contracts.ResolveMaxRollbackCheckpoints(settingsCfg.Rollback, nil))
	allowBrowserCookies := contracts.ResolveAllowBrowserInternalCookies(settingsCfg.Browser)
	browserUseEnabled := contracts.ResolveBrowserUseEnabled(settingsCfg.Browser)
	enableFullCDP := contracts.ResolveEnableFullCDPAccess(settingsCfg.Browser)
	allowedDomains := contracts.ResolveBrowserUseAllowedDomains(settingsCfg.Browser)
	computerUseEnabled := contracts.ResolveComputerUseEnabled(settingsCfg.ComputerUse)
	computerUseImagesEnabled := contracts.ResolveComputerUseImagesEnabled(settingsCfg.ComputerUse)
	computerUseAllowedApps := contracts.ResolveComputerUseAllowedApps(settingsCfg.ComputerUse)
	automationEnabled, automationWebhookEnabled, automationWebhookListenAddr, automationMaxConcurrent := contracts.ResolveAutomationConfig(settingsCfg.Automation)
	automationMaxConcurrentU32 := uint32(automationMaxConcurrent)
	resp := &corev1.GetConfigSummaryResponse{
		BambooAssistanceSupported:   true,
		SupportedPlatformCapabilities: []string{
			"auto_title",
			"session_recap",
			"next_action_suggestions",
			"auto_tag",
			"context_summary",
			"commit_assist",
			"project_rename",
			"project_description",
		},
		DefaultProvider:             settingsCfg.DefaultProvider,
		DefaultModel:                settingsCfg.DefaultModel,
		DefaultThinkingLevel:        settingsCfg.DefaultThinkingLevel,
		Locale:                      contracts.ResolveSettingsLocale(settingsCfg.Locale),
		SocketPath:                  socketPath,
		UpdateChannel:               updateChannel,
		AllowRemoteUpdate:           allowRemoteUpdate,
		MergeSteering:               settingsCfg.MergeSteering,
		MergeFollowUp:               settingsCfg.MergeFollowUp,
		ArchiveSupported:             true,
		ArchivePreviewSupported:      true,
		AutoArchiveIdleDays:          settingsCfg.AutoArchiveIdleDays,
		ArchivedWorktreeMaxCount:     settingsCfg.ArchivedWorktreeMaxCount,
		ArchivedWorktreeTtlDays:      settingsCfg.ArchivedWorktreeTTLDays,
		ArchiveSnapshotRetentionDays: contracts.ResolveArchiveSnapshotRetentionDays(settingsCfg.ArchiveSnapshotRetentionDays),
		MaxRollbackCheckpoints:      maxRollbackCheckpoints,
		AllowBrowserInternalCookies: allowBrowserCookies,
		BrowserUseEnabled:           &browserUseEnabled,
		EnableFullCdpAccess:         &enableFullCDP,
		BrowserUseAllowedDomains:    &corev1.BrowserAllowedDomains{Hosts: allowedDomains},
		ComputerUseEnabled:          &computerUseEnabled,
		ComputerUseImagesEnabled:    &computerUseImagesEnabled,
		ComputerUseAllowedApps:      &corev1.ComputerAllowedApps{AppIds: computerUseAllowedApps},
		AutomationEnabled:           &automationEnabled,
		AutomationWebhookEnabled:    &automationWebhookEnabled,
		AutomationWebhookListenAddr: &automationWebhookListenAddr,
		AutomationMaxConcurrentRuns: &automationMaxConcurrentU32,
		Marketplace:                 contracts.ResolveMarketplaceSettings(settingsCfg.Plugins).ToProto(nil),
		NetworkProxy:                buildStaticNetworkProxySummary(settingsCfg.NetworkProxy, authCfg.Proxy),
	}

	resp.DirectAutoEnabled = settingsCfg.Direct.DirectAutoEnabled()
	resp.DirectAllowPublicWan = settingsCfg.Direct.DirectAllowPublicWAN()
	resp.DirectAdvertiseEndpointsToHub = settingsCfg.Direct.DirectAdvertiseEndpointsToHub()
	resp.DirectLanBeaconEnabled = settingsCfg.Direct.DirectLANBeaconEnabled()
	if settingsCfg.Direct != nil {
		resp.DirectEnabled = settingsCfg.Direct.Enabled
		resp.DirectListenAddr = settingsCfg.Direct.ListenAddr
		if len(settingsCfg.Direct.AdvertiseAddrs) > 0 {
			resp.DirectAdvertiseAddrs = append([]string(nil), settingsCfg.Direct.AdvertiseAddrs...)
		}
	}
	if certFP, fpErr := ReadDirectCertSHA256(m.paths); fpErr == nil {
		resp.DirectCertSha256 = certFP
	}
	if authCfg.Direct != nil {
		if strings.TrimSpace(authCfg.Direct.BearerToken) != "" {
			resp.DirectAuthConfigured = true
		} else {
			nowMs := m.now().UnixMilli()
			for _, rec := range authCfg.Direct.ClientTokens {
				if rec.ExpiresUnixMs == 0 || nowMs < rec.ExpiresUnixMs {
					resp.DirectAuthConfigured = true
					break
				}
			}
		}
	}

	relays := ResolveConfiguredHubRelays(settingsCfg, authCfg)
	if len(relays) > 0 {
		resp.HubEndpoint = relays[0].Endpoint
		for _, r := range relays {
			if r.Configured {
				resp.HubAuthConfigured = true
				break
			}
		}
	}
	if !resp.HubAuthConfigured && authCfg != nil && authCfg.Relay != nil {
		if strings.TrimSpace(authCfg.Relay.NodeCredential) != "" {
			resp.HubAuthConfigured = true
		} else {
			for _, v := range authCfg.Relay.Nodes {
				if strings.TrimSpace(v) != "" {
					resp.HubAuthConfigured = true
					break
				}
			}
		}
	}

	// 按提供商 ID 排序生成脱敏后的提供商摘要列表。
	providerIDs := slices.Sorted(maps.Keys(modelsCfg.Providers))

	for _, pid := range providerIDs {
		prov := modelsCfg.Providers[pid]
		resp.Providers = append(resp.Providers, buildProviderSummary(pid, prov, authCfg))
	}

	// 按 provider_id 归一化并确定性排序生成全部引擎配置摘要列表（不丢弃新增 ACP provider_id）。
	normalizedHarnesses := make(map[string]contracts.HarnessConfigEntry, len(settingsCfg.Harnesses))
	for rawName, entry := range settingsCfg.Harnesses {
		pid := contracts.NormalizeProviderID(rawName)
		if pid == "" {
			continue
		}
		// 若同时存在旧 "claude_code" 与规范 "claude-code"，以规范键优先。
		if rawName == "claude_code" {
			if _, exists := normalizedHarnesses["claude-code"]; exists {
				continue
			}
		}
		normalizedHarnesses[pid] = entry
	}
	harnessIDs := slices.Sorted(maps.Keys(normalizedHarnesses))
	for _, pid := range harnessIDs {
		entry := normalizedHarnesses[pid]
		kind := contracts.HarnessKindForProviderID(pid)
		resp.Harnesses = append(resp.Harnesses, harnessEntryToProto(pid, kind, entry))
	}

	// 按 slug 排序输出严格脱敏后的自定义外部 ACP 代理摘要（仅返回 env_keys）。
	if len(settingsCfg.CustomACPProviders) > 0 {
		slugs := slices.Sorted(maps.Keys(settingsCfg.CustomACPProviders))
		resp.CustomAcpProviders = make([]*corev1.CustomAcpProviderSummary, 0, len(slugs))
		for _, slug := range slugs {
			resp.CustomAcpProviders = append(resp.CustomAcpProviders, CustomACPSpecToSummary(slug, settingsCfg.CustomACPProviders[slug]))
		}
	}

	if snap, snapErr := ResolveGlobalInstruction(m.paths); snapErr == nil && snap != nil {
		resp.GlobalInstruction = snap.Meta()
	}

	if settingsCfg.BambooCapabilities != nil {
		bc := &corev1.BambooCapabilitiesConfig{
			Enabled:       settingsCfg.BambooCapabilities.Enabled,
			ProviderId:    settingsCfg.BambooCapabilities.ProviderID,
			ModelId:       settingsCfg.BambooCapabilities.ModelID,
			ThinkingLevel: settingsCfg.BambooCapabilities.ThinkingLevel,
			OutputLocale:  contracts.ResolveOutputLocale(settingsCfg.BambooCapabilities.OutputLocale),
		}
		if len(settingsCfg.BambooCapabilities.Features) > 0 {
			bc.Features = make(map[string]bool, len(settingsCfg.BambooCapabilities.Features))
			for k, v := range settingsCfg.BambooCapabilities.Features {
				bc.Features[k] = v
			}
		}
		resp.BambooCapabilities = bc
	}

	return resp, nil
}

// lockConfig 先获取进程内互斥锁 configMu，再对 daemon/.config.lock 加阻塞排他 flock(2)。
func (m *Manager) lockConfig() (func(), error) {
	m.configMu.Lock()
	lockPath := filepath.Join(m.paths.DaemonDir, ".config.lock")
	if err := ensurePrivateDir(m.paths.DaemonDir); err != nil {
		m.configMu.Unlock()
		return nil, err
	}
	if err := ValidateManagedFileNoSymlink(lockPath); err != nil {
		m.configMu.Unlock()
		return nil, err
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, sensitiveFilePerm)
	if err != nil {
		m.configMu.Unlock()
		return nil, fmt.Errorf("open config lock %s: %w", lockPath, err)
	}
	if err := lockFileExclusive(f, lockPath); err != nil {
		_ = f.Close()
		m.configMu.Unlock()
		return nil, err
	}
	return func() {
		_ = unlockFile(f)
		_ = f.Close()
		m.configMu.Unlock()
	}, nil
}

func buildProviderSummary(providerID string, prov contracts.ModelProviderConfig, authCfg *contracts.AuthConfig) *corev1.ModelProviderSummary {
	summary := &corev1.ModelProviderSummary{
		ProviderId:   providerID,
		DisplayName:  prov.DisplayName,
		PresetId:     prov.PresetID,
		AuthOptional: prov.AuthOptional,
		BaseUrl:      prov.BaseURL,
		Api:          prov.API,
		Models:       make([]*corev1.ModelDefinition, 0, len(prov.Models)),
	}

	summary.CustomHeaderKeys = slices.Sorted(maps.Keys(prov.Headers))

	if authCfg != nil {
		if rec, ok := authCfg.ModelsProvider[providerID]; ok {
			summary.AuthConfigured = true
			summary.AuthType = rec.Type
			summary.AuthExpiresUnixMs = rec.Expires
			summary.AuthHint = FormatAuthHint(rec)
		}
	}
	if !summary.AuthConfigured && strings.TrimSpace(prov.APIKey) != "" {
		summary.AuthConfigured = true
		summary.AuthType = "api_key"
		summary.AuthHint = FormatAPIKeyHint(prov.APIKey)
	}

	for _, mdl := range prov.Models {
		def := &corev1.ModelDefinition{
			Id:                  mdl.ID,
			Name:                mdl.Name,
			Reasoning:           mdl.Reasoning,
			Input:               append([]string(nil), mdl.Input...),
			ContextWindow:       mdl.ContextWindow,
			MaxTokens:           mdl.MaxTokens,
			Api:                 mdl.API,
			BaseUrl:             mdl.BaseURL,
			CatalogRef:          mdl.CatalogRef,
			CachedContextWindow: mdl.CachedContextWindow,
		}
		if mdl.Cost != nil {
			def.Cost = &corev1.ModelCostConfig{
				Input:      mdl.Cost.Input,
				Output:     mdl.Cost.Output,
				CacheRead:  mdl.Cost.CacheRead,
				CacheWrite: mdl.Cost.CacheWrite,
			}
		}
		summary.Models = append(summary.Models, def)
	}
	return summary
}

func harnessEntryToProto(providerID string, kind corev1.HarnessKind, entry contracts.HarnessConfigEntry) *corev1.HarnessConfigSummary {
	var opts map[string]string
	if len(entry.Options) > 0 {
		opts = make(map[string]string, len(entry.Options))
		for k, v := range entry.Options {
			opts[k] = v
		}
	}
	if strings.TrimSpace(providerID) == "" {
		providerID = contracts.ProviderIDForHarnessKind(kind)
	}
	accountCount := countEffectiveHarnessAccounts(entry.Accounts)
	return &corev1.HarnessConfigSummary{
		Kind:                  kind,
		ProviderId:            providerID,
		Enabled:               entry.Enabled,
		BinaryPath:            entry.BinaryPath,
		DefaultPermissionMode: entry.DefaultPermissionMode,
		InjectVerdorApi:       entry.InjectVerdorAPI,
		Options:               opts,
		IsolationMode:         contracts.HarnessIsolationModeToProto(entry.IsolationMode),
		DefaultAccountId:      contracts.NormalizeAccountID(entry.DefaultAccountID),
		AccountCount:          accountCount,
	}
}
