package bamboo

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
)

// ==============================
// 导出 BambooDriver 构造器与驱动契约实现
// ==============================

// Driver 实现 [harness.Driver] 与 [harness.WarmupDriver]，管理幽篁内生 Bamboo 智能体会话。
type Driver struct {
	cfgMgr         contracts.ConfigManager  // 可选配置管理器，供 Probe 实时检查已就绪服务商与凭据
	clientBuilder  platformai.ClientBuilder // 模型客户端工厂，默认使用 platformai.BuildBambooClient
	platformRunner *platformai.Runner       // 可选共享平台高阶能力执行器（供 /compact 记录统一调用台账）
	historyStore   contracts.Store          // 可选会话持久化仓储（用于冷恢复注入压缩摘要与后续历史消息）
	modelCatalog   *modelcatalog.Catalog    // 可选模型目录缓存，用于统一解析推荐上下文窗口上限（design/0069）

	proxyMu     sync.RWMutex
	proxyMgr    *netproxy.Manager
	proxyClient *http.Client
}

// NewDriver 创建由 cfgMgr 驱动的内置 [Driver] 实例。
func NewDriver(cfgMgr contracts.ConfigManager) *Driver {
	return &Driver{
		cfgMgr:        cfgMgr,
		clientBuilder: platformai.BuildBambooClient,
	}
}

// WithClientBuilder 替换底层模型客户端工厂（用于离线确定性单元测试）。
func (d *Driver) WithClientBuilder(fn platformai.ClientBuilder) *Driver {
	if fn != nil {
		d.clientBuilder = fn
	}
	return d
}

// WithPlatformRunner 注入共享的平台高阶能力执行器，使 `/compact` 调用自动归入全局诊断台账（design/0067 §3.5）。
func (d *Driver) WithPlatformRunner(r *platformai.Runner) *Driver {
	if r != nil {
		d.platformRunner = r
	}
	return d
}

// WithHistoryStore 注入只读会话历史存储，使冷启动恢复 Bamboo 会话时自动加载持久化历史与压缩摘要锚点（design/0067 §3.5）。
func (d *Driver) WithHistoryStore(store contracts.Store) *Driver {
	if store != nil {
		d.historyStore = store
	}
	return d
}

// WithModelCatalog 注入模型目录缓存，使 Bamboo 会话用量上报、上下文压缩与跨渠道接续统一经 [modelcatalog.ResolveEffectiveSpec] 获取权威上下文上限（design/0069）。
func (d *Driver) WithModelCatalog(cat *modelcatalog.Catalog) *Driver {
	if cat != nil {
		d.modelCatalog = cat
	}
	return d
}

// SetNetworkProxy 注入或更新全链路网络代理中枢（ProfileHarness），使全部 Bamboo 推理回合按最新代理配置实时热切换（design/0089 §4.1）。
func (d *Driver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	var cli *http.Client
	if mgr != nil {
		cli = mgr.HTTPClient(netproxy.ProfileHarness, 0)
	}
	d.proxyMu.Lock()
	d.proxyMgr = mgr
	d.proxyClient = cli
	d.proxyMu.Unlock()
}

// WithNetworkProxy 以链式调用注入全链路网络代理中枢。
func (d *Driver) WithNetworkProxy(mgr *netproxy.Manager) *Driver {
	d.SetNetworkProxy(mgr)
	return d
}

func (d *Driver) currentProxyClient() *http.Client {
	if d == nil {
		return nil
	}
	d.proxyMu.RLock()
	cli := d.proxyClient
	d.proxyMu.RUnlock()
	return cli
}

func (d *Driver) currentNetworkProxy() *netproxy.Manager {
	if d == nil {
		return nil
	}
	d.proxyMu.RLock()
	mgr := d.proxyMgr
	d.proxyMu.RUnlock()
	return mgr
}

// Kind 返回 [corev1.HarnessKind_HARNESS_KIND_BAMBOO]。
func (d *Driver) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_BAMBOO
}

// ProviderID 返回 Bamboo 的全局唯一逻辑助手标识。
func (d *Driver) ProviderID() string { return "bamboo" }

// Capabilities 返回当前 Bamboo 驱动的有效能力声明。
// 仅当通过 [Driver.WithHistoryStore] 注入了持久化存储时才声明 SupportsSessionResume=true，
// 防止纯内存（无持久化）装配下空闲 TTL 休眠销毁 MemoryStore 后唤醒失忆（BUG 0202）。
func (d *Driver) Capabilities() *corev1.HarnessCapabilities {
	return bambooCapabilities(d != nil && d.historyStore != nil)
}

// Probe 实时检查宿主机是否已配置至少一个可用模型服务商（存在模型且已配置有效凭据或为免鉴权本地端点）。
func (d *Driver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	info := &corev1.HarnessInfo{
		Kind:            corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Id:              "bamboo",
		DisplayName:     "Bamboo",
		Version:         "builtin",
		Protocol:        "native",
		Group:           corev1.HarnessGroup_HARNESS_GROUP_NATIVE,
		Tier:            corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED,
		IconKey:         "bamboo",
		InstallState:    corev1.HarnessInstallState_HARNESS_INSTALL_STATE_SYSTEM_INSTALLED,
		InstalledSource: "builtin",
		Capabilities:    d.Capabilities(),
	}

	loc := i18n.LocaleFromContext(ctx)
	if cfg != nil && !cfg.Enabled {
		info.Available = false
		info.UnavailableReason = i18n.T(loc, "bamboo.disabled", nil)
		return info
	}

	if d.cfgMgr == nil {
		info.Available = false
		info.UnavailableReason = i18n.T(loc, "bamboo.config_not_ready", nil)
		return info
	}

	readyProviders, err := collectReadyProviders(ctx, d.cfgMgr)
	if err != nil {
		info.Available = false
		info.UnavailableReason = i18n.T(loc, "bamboo.read_config_failed", map[string]string{"error": err.Error()})
		return info
	}
	if len(readyProviders) == 0 {
		info.Available = false
		info.UnavailableReason = i18n.T(loc, "bamboo.no_provider_settings", nil)
		return info
	}

	info.Available = true
	return info
}

// Warmup 零子进程开销地从当前脱敏配置摘要构建 Bamboo 的实时动态配置项（模型、思考深度与执行权限模式）。
func (d *Driver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	_ map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	loc := i18n.LocaleFromContext(ctx)
	if cfg != nil && !cfg.Enabled {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			Ready:        false,
			ErrorMessage: i18n.T(loc, "bamboo.disabled", nil),
		}, nil
	}

	mgr := d.resolveConfigManager(deps)
	if mgr == nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			Ready:        false,
			ErrorMessage: i18n.T(loc, "bamboo.config_not_ready", nil),
		}, nil
	}

	summary, err := mgr.ConfigSummary(ctx)
	if err != nil {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			Ready:        false,
			ErrorMessage: err.Error(),
		}, nil
	}

	opts := buildConfigOptionsFromSummary(loc, summary, summary.GetDefaultProvider(), summary.GetDefaultModel(), "", defaultPermissionMode(cfg))
	if len(opts) == 0 {
		return &contracts.WarmupResult{
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			Ready:        false,
			AuthRequired: true,
			ErrorMessage: i18n.T(loc, "bamboo.no_provider_short", nil),
		}, nil
	}

	return &contracts.WarmupResult{
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Ready:         true,
		ConfigOptions: opts,
	}, nil
}

// Open 创建绑定到指定会话作用域的 [BambooSession] 实例。
func (d *Driver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	mgr := d.resolveConfigManager(deps)
	if mgr == nil {
		return nil, fmt.Errorf("%w: config manager is required for bamboo harness", contracts.ErrPreconditionFailed)
	}

	// 既有绑定失效时仍允许打开会话并重新选择，启动推理前再严格校验。
	provider, model := strings.TrimSpace(opts.ModelProvider), strings.TrimSpace(opts.ModelID)
	settingsCfg, settingsErr := mgr.Settings(ctx)
	if !opts.Restoring {
		if provider == "" && model == "" {
			if settingsErr != nil {
				return nil, settingsErr
			}
			if settingsCfg != nil {
				provider, model = settingsCfg.DefaultProvider, settingsCfg.DefaultModel
			}
		}
		target, err := resolveTarget(ctx, mgr, provider, model)
		if err != nil {
			return nil, err
		}
		provider, model = target.ProviderID, target.ModelID
	}

	thinkingLevel := "medium"
	if settingsErr == nil && settingsCfg != nil {
		if tl := normalizeThoughtLevel(settingsCfg.DefaultThinkingLevel); tl != "" {
			thinkingLevel = tl
		}
	}
	rawThought := strings.TrimSpace(opts.HarnessOptions["thought_level"])
	if rawThought == "" {
		rawThought = strings.TrimSpace(opts.HarnessOptions["effort"])
	}
	if rawThought != "" {
		if tl := normalizeThoughtLevel(rawThought); tl != "" {
			thinkingLevel = tl
		}
	}

	permMode := defaultPermissionMode(cfg)
	if rawMode, ok := contracts.ExtractPermissionModeFromHarnessOptions(opts.HarnessOptions); ok {
		permMode = normalizePermMode(rawMode)
	}

	sess := newBambooSession(
		mgr,
		d.clientBuilder,
		opts,
		provider,
		model,
		thinkingLevel,
		permMode,
	)
	sess.platformRunner = d.platformRunner
	sess.modelCatalog = d.modelCatalog
	sess.proxyClientFn = d.currentProxyClient
	sess.proxyMgrFn = d.currentNetworkProxy
	sess.supportsSessionResume = d.historyStore != nil
	sess.locale = i18n.LocaleFromContext(ctx)
	if opts.Restoring || strings.TrimSpace(opts.HarnessOptions[HarnessOptionCompactionSummary]) != "" {
		d.hydrateRestoredHistory(ctx, sess, opts)
	}
	return sess, nil
}

// ==============================
// 私有能力位图、就绪探测与动态配置项构建辅助
// ==============================

var (
	_ harness.Driver       = (*Driver)(nil)
	_ harness.WarmupDriver = (*Driver)(nil)
)

func (d *Driver) resolveConfigManager(deps harness.DriverDeps) contracts.ConfigManager {
	if deps.Config != nil {
		return deps.Config
	}
	return d.cfgMgr
}

func resolveEffectiveModelSpec(
	ctx context.Context,
	cfgMgr contracts.ConfigManager,
	cat *modelcatalog.Catalog,
	providerID, modelID string,
) modelcatalog.EffectiveSpecResult {
	if ctx == nil || ctx.Err() != nil {
		ctx = context.Background()
	}
	var modelsCfg *contracts.ModelsConfig
	if cfgMgr != nil {
		if cfg, err := cfgMgr.Models(ctx); err == nil {
			modelsCfg = cfg
		}
	}
	return modelcatalog.ResolveEffectiveSpec(modelsCfg, cat, modelcatalog.EffectiveSpecInput{
		ScopeProviderID: strings.TrimSpace(providerID),
		ModelID:         strings.TrimSpace(modelID),
	})
}

func (d *Driver) hydrateRestoredHistory(ctx context.Context, sess *BambooSession, opts contracts.OpenSessionOptions) {
	if sess == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	sessionID := strings.TrimSpace(opts.SessionID)
	if opts.Restoring && d.historyStore != nil && sessionID != "" {
		if rec, err := d.historyStore.GetSession(ctx, sessionID); err == nil && rec != nil {
			messages := loadSessionHistoryForRestore(ctx, d.historyStore, sessionID, rec.CompactedThroughSeq)
			// 排除尚未送达引擎的当前活跃待发轮（乐观落库后异步唤醒场景），避免 StartTurn 重复拼入同一条用户消息。
			if activeTurnID := strings.TrimSpace(rec.ActiveTurnID); activeTurnID != "" && len(messages) > 0 {
				filtered := make([]*contracts.StoredMessage, 0, len(messages))
				for _, m := range messages {
					if m != nil && strings.TrimSpace(m.TurnID) == activeTurnID {
						continue
					}
					filtered = append(filtered, m)
				}
				messages = filtered
			}
			if strings.TrimSpace(rec.CompactionSummary) != "" && rec.CompactedThroughSeq > 0 {
				_ = sess.RestoreHistoryWithCompaction(ctx, messages, rec.CompactedThroughSeq, rec.CompactionSummary)
				return
			}
			if len(messages) > 0 {
				_ = sess.ReplaceHistoryMessages(ctx, messages)
				return
			}
		}
	}

	if opts.HarnessOptions == nil {
		return
	}
	summary := strings.TrimSpace(opts.HarnessOptions[HarnessOptionCompactionSummary])
	if summary == "" {
		return
	}
	var compactedSeq uint64
	if rawSeq := strings.TrimSpace(opts.HarnessOptions[HarnessOptionCompactedThroughSeq]); rawSeq != "" {
		if parsed, err := strconv.ParseUint(rawSeq, 10, 64); err == nil {
			compactedSeq = parsed
		}
	}
	_ = sess.RestoreHistoryWithCompaction(ctx, nil, compactedSeq, summary)
}

func bambooCapabilities(supportsSessionResume bool) *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		// 插入和追问由宿主排队，不是驱动原生的同轮投递能力。
		SupportsSteer:                     false,
		SupportsFollowUp:                  false,
		SupportsQueueControl:              true,
		SupportsApprovalRewrite:           false,
		SupportsCheckpointUndo:            false,
		UsesCoreModelCatalog:              true,
		SupportsSessionResume:             supportsSessionResume,
		SupportsStreaming:                 true,
		SupportsToolApproval:              true,
		SupportsSkillIsolation:            true,
		SupportsMcpOverride:               true,
		SupportsConversationRollback:      true,
		SupportsCrossProviderContinuation: true,
		SupportsNativeModelSwitch:         true,
		PromptImageCapability:             corev1.PromptImageCapability_PROMPT_IMAGE_CAPABILITY_SUPPORTED,
	}
}

func collectReadyProviders(ctx context.Context, mgr contracts.ConfigManager) ([]*corev1.ModelProviderSummary, error) {
	summary, err := mgr.ConfigSummary(ctx)
	if err != nil {
		return nil, err
	}
	if summary == nil {
		return nil, nil
	}
	ready := make([]*corev1.ModelProviderSummary, 0, len(summary.GetProviders()))
	for _, p := range summary.GetProviders() {
		if p == nil || len(p.GetModels()) == 0 {
			continue
		}
		if !p.GetAuthConfigured() && !p.GetAuthOptional() {
			continue
		}
		ready = append(ready, p)
	}
	return ready, nil
}

func buildConfigOptionsFromSummary(
	locale string,
	summary *corev1.GetConfigSummaryResponse,
	selectedProvider string,
	selectedModel string,
	selectedThought string,
	selectedPermMode string,
) []*corev1.SessionConfigOption {
	if summary == nil {
		return nil
	}

	modelChoices := make([]*corev1.SessionConfigChoice, 0)
	for _, prov := range summary.GetProviders() {
		if prov == nil || len(prov.GetModels()) == 0 {
			continue
		}
		if !prov.GetAuthConfigured() && !prov.GetAuthOptional() {
			continue
		}
		groupName := strings.TrimSpace(prov.GetDisplayName())
		if groupName == "" {
			groupName = prov.GetProviderId()
		}
		for _, mdl := range prov.GetModels() {
			if mdl == nil || strings.TrimSpace(mdl.GetId()) == "" {
				continue
			}
			label := strings.TrimSpace(mdl.GetName())
			if label == "" {
				label = mdl.GetId()
			}
			modelChoices = append(modelChoices, &corev1.SessionConfigChoice{
				Value:       prov.GetProviderId() + "::" + mdl.GetId(),
				Label:       label,
				Description: groupName,
				Group:       groupName,
			})
		}
	}
	if len(modelChoices) == 0 {
		return nil
	}

	curModelVal := ""
	if strings.TrimSpace(selectedProvider) != "" && strings.TrimSpace(selectedModel) != "" {
		curModelVal = strings.TrimSpace(selectedProvider) + "::" + strings.TrimSpace(selectedModel)
	}

	thoughtVal := normalizeThoughtLevel(selectedThought)
	if thoughtVal == "" {
		thoughtVal = normalizeThoughtLevel(summary.GetDefaultThinkingLevel())
	}
	if thoughtVal == "" {
		thoughtVal = "medium"
	}

	permVal := normalizePermMode(selectedPermMode)

	loc := i18n.ResolveLocale(locale)
	return []*corev1.SessionConfigOption{
		{
			Id:           "model",
			Name:         i18n.T(loc, "config_options.main_model", nil),
			Category:     "model",
			Kind:         "select",
			CurrentValue: curModelVal,
			Choices:      modelChoices,
		},
		{
			Id:           "thought_level",
			Name:         i18n.T(loc, "config_options.thought_level", nil),
			Category:     "thought_level",
			Kind:         "select",
			CurrentValue: thoughtVal,
			Choices: []*corev1.SessionConfigChoice{
				{Value: "off", Label: i18n.T(loc, "config_options.bamboo_thought_off", nil)},
				{Value: "low", Label: i18n.T(loc, "config_options.bamboo_thought_low", nil)},
				{Value: "medium", Label: i18n.T(loc, "config_options.bamboo_thought_medium", nil)},
				{Value: "high", Label: i18n.T(loc, "config_options.bamboo_thought_high", nil)},
			},
		},
		{
			Id:           "mode",
			Name:         i18n.T(loc, "config_options.exec_permission_mode", nil),
			Category:     "mode",
			Kind:         "select",
			CurrentValue: permVal,
			Choices: []*corev1.SessionConfigChoice{
				{Value: "ask", Label: i18n.T(loc, "config_options.bamboo_mode_ask", nil)},
				{Value: "plan", Label: i18n.T(loc, "config_options.bamboo_mode_plan", nil)},
				{Value: "accept-edits", Label: i18n.T(loc, "config_options.bamboo_mode_accept_edits", nil)},
				{Value: "yolo", Label: i18n.T(loc, "config_options.bamboo_mode_yolo", nil)},
			},
		},
	}
}

func normalizeThoughtLevel(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "off", "none":
		return "off"
	case "low":
		return "low"
	case "medium", "auto":
		return "medium"
	case "high":
		return "high"
	default:
		return ""
	}
}

func defaultPermissionMode(cfg *contracts.HarnessConfigEntry) string {
	if cfg != nil && strings.TrimSpace(cfg.DefaultPermissionMode) != "" {
		return normalizePermMode(cfg.DefaultPermissionMode)
	}
	return "accept-edits"
}

func normalizePermMode(raw string) string {
	if contracts.IsYOLOPermissionMode(raw) {
		return "yolo"
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "ask", "default":
		return "ask"
	case "plan":
		return "plan"
	default:
		return "accept-edits"
	}
}
