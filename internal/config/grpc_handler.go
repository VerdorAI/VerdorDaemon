package config

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出类型、构造函数与 RPC 处理器方法
// ==============================

// ProviderConnectionTester 定义测试已配置模型提供商端点连通性的回调签名。
// 测试函数应探测 provider 与可选 modelID 在使用 auth 凭据时的可达性，并返回人类可读的探测结果消息。
type ProviderConnectionTester func(ctx context.Context, provider contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, modelID string) (string, error)

// HubRelayRuntimeHook 定义配置层与运行时热重载 VerdorHub 连接器的桥接契约。
type HubRelayRuntimeHook interface {
	// ReloadHubRelay 在 settings.json / auth.json 变更后动态启停或重连 HubConnector。
	ReloadHubRelay(ctx context.Context) error
	// HubRelayState 返回当前运行时 HubConnector 的活跃连接状态与最近原因描述。
	HubRelayState() (state, lastReason string)
}

// HubRelayRuntimeState 描述单个 VerdorHub 连接器的运行时连接状态与最近原因摘要。
type HubRelayRuntimeState struct {
	State      string // 运行时连接状态（connecting/connected/disconnected/revoked/stopped）
	LastReason string // 最近一次状态变更或断开原因
}

// HubRelayMultiRuntimeHook 是支持返回多 VerdorHub 运行时状态明细的可选扩展接口。
type HubRelayMultiRuntimeHook interface {
	HubRelayRuntimeHook
	// HubRelayStates 返回按规范化 hub_endpoint 索引的各连接器运行状态快照。
	HubRelayStates() map[string]HubRelayRuntimeState
}

// BrowserSettingsHook 定义配置层与共享 Cookie Store 之间的开关变更通知契约。
type BrowserSettingsHook interface {
	// OnBrowserSettingsChanged 在浏览器 Cookie 共享开关变更后通知下游清理或失效缓存。
	OnBrowserSettingsChanged(ctx context.Context)
}

// ComputerSettingsHook 定义配置层与 Computer Use 仲裁中枢之间的开关变更通知契约。
type ComputerSettingsHook interface {
	// OnComputerSettingsChanged 在本机桌面控制总开关或截图开关变更后通知下游立即执行收紧或吊销。
	OnComputerSettingsChanged(ctx context.Context)
}

// AutomationSettingsHook 定义配置层与自动化调度器/独立 Webhook 监听器之间的配置变更通知契约。
type AutomationSettingsHook interface {
	// OnAutomationSettingsChanged 在节点级自动化开关、并发上限或 Webhook 监听设置变更后通知下游热生效。
	OnAutomationSettingsChanged(ctx context.Context)
}

// PlatformAIHook 定义配置层与平台内置高阶能力运行时之间的试测与诊断状态桥接契约（design/0067 · design/0092）。
type PlatformAIHook interface {
	// TestCapabilityModel 使用显式覆盖或已保存的高阶能力模型发起一次最小真实探测并返回结构化试测结果。
	TestCapabilityModel(ctx context.Context, overrideProviderID, overrideModelID string) *corev1.TestCapabilityModelResponse
	// CapabilityStatus 返回当前平台高阶能力的权威就绪态、活跃路由信息与近期脱敏调用台账。
	CapabilityStatus(ctx context.Context) *corev1.GetPlatformAICapabilityStatusResponse
}

// PluginMcpEntry 描述由已启用插件托管并暴露给 MCP 网关的外部 MCP 服务器条目及其归属插件标识。
type PluginMcpEntry struct {
	Config   contracts.McpServerConfig // 插件声明的外部 MCP 服务器配置
	PluginID string                    // 来源插件唯一标识
}

// ConfigServiceHandler 实现 verdor.core.v1.ConfigServiceServer gRPC 服务端接口，
// 将配置查询、局部修改、凭据写入、模型列表拉取、连通性探测与诊断映射到底层 [contracts.ConfigManager]。
type ConfigServiceHandler struct {
	corev1.UnimplementedConfigServiceServer // 嵌入 gRPC 未实现桩以保持向前协议兼容

	manager                 contracts.ConfigManager                                        // 负责配置读写、锁定与诊断的底层管理器
	store                   contracts.Store                                                // 可选 SQLite 存储句柄，供 GetDiagnostics 检查库完整性
	tester                  ProviderConnectionTester                                       // 模型提供商连通性探测回调，默认走协议感知真实鉴权探测
	modelCatalog            *modelcatalog.Catalog                                          // 可选 models.dev 模型元信息目录缓存
	unmatchedRing           *unmatchedModelRing                                            // 并发安全的有界未识别模型环形观察集（容量 128，design/0069）
	ephemeral               bool                                                           // 是否运行在 --ephemeral 临时边车模式（禁止绑定持久化中继）
	hubHook                 HubRelayRuntimeHook                                            // 可选运行时 HubConnector 热重载与状态查询桥接
	browserHooks            []BrowserSettingsHook                                          // 可选浏览器设置变更广播回调列表（支持 Cookie Store 与 Browser Bridge 共同订阅）
	computerHooks           []ComputerSettingsHook                                         // 可选 Computer Use 设置变更广播回调列表
	automationHooks         []AutomationSettingsHook                                       // 可选自动化调度与 Webhook 设置变更广播回调列表
	directSettingsHook      func(ctx context.Context)                                      // 可选直连配置变更后热重载回调（触发 DirectTLSController.Reload）
	directEffectiveAddrFn   func() string                                                  // 可选直连监听器当前实际绑定地址只读查询回调（零反向依赖 internal/app）
	marketplaceHooks        []func(ctx context.Context)                                    // 可选应用市场设置变更后热刷新与重扫广播回调（design/0087）
	marketplaceMetricsFn    func(ctx context.Context) *corev1.MarketplaceLiveMetrics       // 可选实时能力汇总指标只读查询回调（design/0087）
	proxyManager            *netproxy.Manager                                              // 可选全链路网络代理中枢（design/0089）
	proxyHooks              []func(ctx context.Context)                                    // 可选网络代理变更后热刷新广播回调（Pool / Hub / MCP）
	onConfigChangedScopeFn  func(scope string, revision uint64)                            // 可选细粒度配置变更作用域广播回调（如 "marketplace" / "network_proxy"）
	platformAIHook          PlatformAIHook                                                 // 可选平台高阶能力试测与脱敏调用诊断钩子（design/0067）
	pluginLogsFn            PluginLogsProvider                                             // 可选插件近期结构化日志只读提供者（design/0077）
	runtimeMeta             RuntimeLogMetadata                                             // 当前守护进程版本与启动代际元数据（design/0077）
	onConfigMutated         func()                                                         // 可选写后钩子（在释放配置锁后回调，如失效 Bamboo 探测缓存）
	onHarnessConfigMutated  func(corev1.HarnessKind)                                       // 可选引擎配置写后钩子（兼容按 HarnessKind 通知）
	onProviderConfigMutated func(string)                                                   // 可选按 provider_id 精准通知 Registry 失效缓存与旧连接桶
	onCustomACPChanged      func(providerID string, spec *contracts.CustomACPProviderSpec) // 可选自定义 ACP 增删热注册/热卸载回调（spec 为 nil 表示删除）

	onAccountMutated             func(providerID, accountID string)                                                            // 可选账号配置变更/删除后的精准失效与通知回调（design/0068）
	activeAccountTurnChecker     func(ctx context.Context, providerID, accountID string) (int, error)                          // 可选查询该账号正在运行的活跃会话回合数，拦截删除/停用
	accountHistorySessionCounter func(ctx context.Context, providerID, accountID string) (uint32, error)                       // 可选查询该账号关联的历史会话数（仅作确认提示，不阻断删除）
	liveAccountCatalogProvider   func(ctx context.Context, providerID string) (string, []*corev1.HarnessAccountSummary, error) // 可选融合实时认证态与默认账号标记的账号列表查询钩子

	mcpHooksMu     sync.RWMutex
	mcpRuntimeFn   func(context.Context) []contracts.McpServerRuntimeSnapshot
	mcpReconnectFn func(context.Context, string) (contracts.McpServerRuntimeSnapshot, error)
	pluginMCPFn    func(context.Context) []PluginMcpEntry
	externalMCPFn  func(context.Context) []contracts.McpServerConfig
	mcpRefreshFn   func(context.Context)

	settingsRevision atomic.Uint64 // UpdateSettings 单调写修订号（BUG 0112）
}

// WithHubRelayHook 挂载运行时 VerdorHub 连接器热重载与状态查询接口。
func (h *ConfigServiceHandler) WithHubRelayHook(hook HubRelayRuntimeHook, ephemeral bool) *ConfigServiceHandler {
	h.hubHook = hook
	h.ephemeral = ephemeral
	return h
}

// WithPlatformAIHook 挂载平台内置高阶能力试测与脱敏活动诊断钩子。
func (h *ConfigServiceHandler) WithPlatformAIHook(hook PlatformAIHook) *ConfigServiceHandler {
	h.platformAIHook = hook
	return h
}

// TestCapabilityModel 对所选或已保存的高阶能力模型发起一次最小真实 Complete 探测，验证端到端参数与凭据兼容性。
func (h *ConfigServiceHandler) TestCapabilityModel(ctx context.Context, req *corev1.TestCapabilityModelRequest) (*corev1.TestCapabilityModelResponse, error) {
	if h.platformAIHook == nil {
		return nil, status.Error(codes.FailedPrecondition, "platform ai capability runner unavailable")
	}
	var pid, mid string
	if req != nil {
		pid = strings.TrimSpace(req.GetProviderId())
		mid = strings.TrimSpace(req.GetModelId())
	}
	return h.platformAIHook.TestCapabilityModel(ctx, pid, mid), nil
}

// GetPlatformAICapabilityStatus 返回当前平台高阶能力就绪状态及最近 20 条脱敏调用记录。
func (h *ConfigServiceHandler) GetPlatformAICapabilityStatus(ctx context.Context, _ *corev1.GetPlatformAICapabilityStatusRequest) (*corev1.GetPlatformAICapabilityStatusResponse, error) {
	if h.platformAIHook == nil {
		return &corev1.GetPlatformAICapabilityStatusResponse{}, nil
	}
	return h.platformAIHook.CapabilityStatus(ctx), nil
}

// WithBrowserSettingsHook 挂载浏览器设置变更回调（多播追加，不覆写已有监听者）。
func (h *ConfigServiceHandler) WithBrowserSettingsHook(hook BrowserSettingsHook) *ConfigServiceHandler {
	h.AddBrowserSettingsHook(hook)
	return h
}

// SetBrowserSettingsHook 在装配阶段挂载浏览器设置变更回调（保留兼容性，内部委托 AddBrowserSettingsHook 避免覆写既有监听者）。
func (h *ConfigServiceHandler) SetBrowserSettingsHook(hook BrowserSettingsHook) {
	h.AddBrowserSettingsHook(hook)
}

// AddBrowserSettingsHook 追加一个浏览器设置变更监听者（同时通知 Cookie Store 与 Browser Use 控制枢纽）。
func (h *ConfigServiceHandler) AddBrowserSettingsHook(hook BrowserSettingsHook) {
	if h == nil || hook == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.browserHooks = append(h.browserHooks, hook)
	h.mcpHooksMu.Unlock()
}

// WithComputerSettingsHook 挂载 Computer Use 设置变更回调（多播追加，不覆写已有监听者）。
func (h *ConfigServiceHandler) WithComputerSettingsHook(hook ComputerSettingsHook) *ConfigServiceHandler {
	h.AddComputerSettingsHook(hook)
	return h
}

// SetComputerSettingsHook 在装配阶段挂载 Computer Use 设置变更回调（内部委托多播追加）。
func (h *ConfigServiceHandler) SetComputerSettingsHook(hook ComputerSettingsHook) {
	h.AddComputerSettingsHook(hook)
}

// AddComputerSettingsHook 追加一个 Computer Use 设置变更监听者。
func (h *ConfigServiceHandler) AddComputerSettingsHook(hook ComputerSettingsHook) {
	if h == nil || hook == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.computerHooks = append(h.computerHooks, hook)
	h.mcpHooksMu.Unlock()
}

// SetAutomationSettingsHook 在装配阶段挂载自动化设置变更回调（内部委托多播追加）。
func (h *ConfigServiceHandler) SetAutomationSettingsHook(hook AutomationSettingsHook) {
	h.AddAutomationSettingsHook(hook)
}

// AddAutomationSettingsHook 追加一个自动化设置变更监听者。
func (h *ConfigServiceHandler) AddAutomationSettingsHook(hook AutomationSettingsHook) {
	if h == nil || hook == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.automationHooks = append(h.automationHooks, hook)
	h.mcpHooksMu.Unlock()
}

// WithDirectSettingsHook 注册在直连相关设置（或 Hub 绑定态）变更后零重启热重载直连控制器的回调并返回自身。
func (h *ConfigServiceHandler) WithDirectSettingsHook(fn func(ctx context.Context)) *ConfigServiceHandler {
	h.SetDirectSettingsHook(fn)
	return h
}

// SetDirectSettingsHook 设置在直连相关设置（或 Hub 绑定态）变更后触发的热重载回调。
func (h *ConfigServiceHandler) SetDirectSettingsHook(fn func(ctx context.Context)) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.directSettingsHook = fn
	h.mcpHooksMu.Unlock()
}

// WithDirectEffectiveListenAddrProvider 注册查询当前直连监听实际绑定地址的只读回调并返回自身。
func (h *ConfigServiceHandler) WithDirectEffectiveListenAddrProvider(fn func() string) *ConfigServiceHandler {
	h.SetDirectEffectiveListenAddrProvider(fn)
	return h
}

// SetDirectEffectiveListenAddrProvider 设置查询当前直连监听实际绑定地址的只读回调。
func (h *ConfigServiceHandler) SetDirectEffectiveListenAddrProvider(fn func() string) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.directEffectiveAddrFn = fn
	h.mcpHooksMu.Unlock()
}

func (h *ConfigServiceHandler) invokeDirectSettingsHook(ctx context.Context) {
	if h == nil {
		return
	}
	h.mcpHooksMu.RLock()
	fn := h.directSettingsHook
	h.mcpHooksMu.RUnlock()
	if fn != nil {
		fn(ctx)
	}
}

func (h *ConfigServiceHandler) enrichDirectRuntimeSummary(summary *corev1.GetConfigSummaryResponse) {
	if h == nil || summary == nil {
		return
	}
	h.mcpHooksMu.RLock()
	fn := h.directEffectiveAddrFn
	h.mcpHooksMu.RUnlock()
	if fn != nil {
		summary.DirectEffectiveListenAddr = strings.TrimSpace(fn())
	}
}

// AddMarketplaceSettingsHook 追加应用市场与全局发现设置变更后的热刷新回调（design/0087）。
func (h *ConfigServiceHandler) AddMarketplaceSettingsHook(fn func(ctx context.Context)) {
	if h == nil || fn == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.marketplaceHooks = append(h.marketplaceHooks, fn)
	h.mcpHooksMu.Unlock()
}

// SetMarketplaceMetricsProvider 注册实时能力汇总指标只读查询回调，供 GetConfigSummary 与 UpdateSettings 填充 live_metrics（design/0087）。
func (h *ConfigServiceHandler) SetMarketplaceMetricsProvider(fn func(ctx context.Context) *corev1.MarketplaceLiveMetrics) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.marketplaceMetricsFn = fn
	h.mcpHooksMu.Unlock()
}

// SetConfigChangedScopeHook 注册按作用域广播 ConfigChangedNotice 的回调（design/0087）。
func (h *ConfigServiceHandler) SetConfigChangedScopeHook(fn func(scope string, revision uint64)) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.onConfigChangedScopeFn = fn
	h.mcpHooksMu.Unlock()
}

// SetExternalMCPProvider 挂载外部标准目录只读自动发现 MCP 服务器提供钩子（design/0087）。
func (h *ConfigServiceHandler) SetExternalMCPProvider(fn func(context.Context) []contracts.McpServerConfig) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.externalMCPFn = fn
	h.mcpHooksMu.Unlock()
}

func (h *ConfigServiceHandler) enrichMarketplaceSummary(ctx context.Context, summary *corev1.GetConfigSummaryResponse) {
	if h == nil || summary == nil || summary.Marketplace == nil {
		return
	}
	h.mcpHooksMu.RLock()
	fn := h.marketplaceMetricsFn
	h.mcpHooksMu.RUnlock()
	if fn != nil {
		if metrics := fn(ctx); metrics != nil {
			summary.Marketplace.LiveMetrics = metrics
		}
	}
}

func (h *ConfigServiceHandler) invokeMarketplaceHooks(ctx context.Context, rev uint64) {
	if h == nil {
		return
	}
	h.mcpHooksMu.RLock()
	hooks := make([]func(context.Context), len(h.marketplaceHooks))
	copy(hooks, h.marketplaceHooks)
	scopeFn := h.onConfigChangedScopeFn
	h.mcpHooksMu.RUnlock()
	for _, hook := range hooks {
		if hook != nil {
			hook(ctx)
		}
	}
	if scopeFn != nil {
		scopeFn("marketplace", rev)
	}
}

// SetNetworkProxyManager 挂载全链路网络代理中枢，用于摘要富化、实时探测与写后热重载（design/0089）。
func (h *ConfigServiceHandler) SetNetworkProxyManager(mgr *netproxy.Manager) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.proxyManager = mgr
	h.mcpHooksMu.Unlock()
}

// AddNetworkProxyHook 追加网络代理配置变更后的异步广播回调（如 DaemonCorePool、HubRelayController、ExternalMCPPool）。
func (h *ConfigServiceHandler) AddNetworkProxyHook(fn func(ctx context.Context)) {
	if h == nil || fn == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.proxyHooks = append(h.proxyHooks, fn)
	h.mcpHooksMu.Unlock()
}

func (h *ConfigServiceHandler) enrichNetworkProxySummary(ctx context.Context, summary *corev1.GetConfigSummaryResponse) {
	if h == nil || summary == nil {
		return
	}
	h.mcpHooksMu.RLock()
	mgr := h.proxyManager
	h.mcpHooksMu.RUnlock()
	if mgr == nil {
		return
	}
	settingsCfg, _ := h.manager.Settings(ctx)
	authCfg, _ := h.manager.Auth(ctx)
	var npCfg *contracts.NetworkProxyConfig
	var npAuth *contracts.ProxyAuthConfig
	if settingsCfg != nil {
		npCfg = settingsCfg.NetworkProxy
	}
	if authCfg != nil {
		npAuth = authCfg.Proxy
	}
	summary.NetworkProxy = mgr.Summary(npCfg, npAuth)
}

func (h *ConfigServiceHandler) invokeNetworkProxyHooks(ctx context.Context, rev uint64) {
	if h == nil {
		return
	}
	h.mcpHooksMu.RLock()
	mgr := h.proxyManager
	hooks := make([]func(context.Context), len(h.proxyHooks))
	copy(hooks, h.proxyHooks)
	scopeFn := h.onConfigChangedScopeFn
	h.mcpHooksMu.RUnlock()

	if mgr != nil {
		settingsCfg, _ := h.manager.Settings(ctx)
		authCfg, _ := h.manager.Auth(ctx)
		var npCfg *contracts.NetworkProxyConfig
		var npAuth *contracts.ProxyAuthConfig
		if settingsCfg != nil {
			npCfg = settingsCfg.NetworkProxy
		}
		if authCfg != nil {
			npAuth = authCfg.Proxy
		}
		mgr.Reload(ctx, npCfg, npAuth)
	}
	for _, hook := range hooks {
		if hook != nil {
			hook(ctx)
		}
	}
	if scopeFn != nil {
		scopeFn("network_proxy", rev)
	}
}

// SetMCPRuntimeProvider 挂载外部 MCP 实时运行态快照查询钩子（通常桥接 ExternalMCPPool.RuntimeSnapshots）。
func (h *ConfigServiceHandler) SetMCPRuntimeProvider(fn func(context.Context) []contracts.McpServerRuntimeSnapshot) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.mcpRuntimeFn = fn
	h.mcpHooksMu.Unlock()
}

// SetMCPReconnectHandler 挂载外部 MCP 单服务重连探测钩子（通常桥接 ExternalMCPPool.ReconnectServer）。
func (h *ConfigServiceHandler) SetMCPReconnectHandler(fn func(context.Context, string) (contracts.McpServerRuntimeSnapshot, error)) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.mcpReconnectFn = fn
	h.mcpHooksMu.Unlock()
}

// SetPluginMCPProvider 挂载插件托管外部 MCP 服务器列表提供钩子（通常桥接 Broker.ListEnabledMcpServers）。
func (h *ConfigServiceHandler) SetPluginMCPProvider(fn func(context.Context) []PluginMcpEntry) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.pluginMCPFn = fn
	h.mcpHooksMu.Unlock()
}

// SetMCPRefreshCallback 挂载 settings.json MCP 配置变更后的即时热刷新回调（通常触发 ExternalMCPPool.RefreshConfigs）。
func (h *ConfigServiceHandler) SetMCPRefreshCallback(fn func(context.Context)) {
	if h == nil {
		return
	}
	h.mcpHooksMu.Lock()
	h.mcpRefreshFn = fn
	h.mcpHooksMu.Unlock()
}

// NewConfigServiceHandler 创建由 manager 与可选 store 驱动的 [ConfigServiceHandler] 实例。
func NewConfigServiceHandler(manager contracts.ConfigManager, store contracts.Store) *ConfigServiceHandler {
	return &ConfigServiceHandler{
		manager:       manager,
		store:         store,
		tester:        defaultProviderConnectionTester,
		unmatchedRing: newUnmatchedModelRing(defaultUnmatchedRingCapacity),
	}
}

// WithModelCatalog 挂载远端模型元信息目录缓存实例并返回自身以支持链式调用。
func (h *ConfigServiceHandler) WithModelCatalog(cat *modelcatalog.Catalog) *ConfigServiceHandler {
	h.modelCatalog = cat
	return h
}

// SetModelCatalog 挂载远端模型元信息目录缓存实例（兼容 app.go 的接口注入约定）。
func (h *ConfigServiceHandler) SetModelCatalog(cat *modelcatalog.Catalog) {
	if h != nil {
		h.modelCatalog = cat
	}
}

// WithOnConfigMutated 注册在任意模型、凭据或引擎设置写操作完成后的异步无锁回调钩子。
func (h *ConfigServiceHandler) WithOnConfigMutated(fn func()) *ConfigServiceHandler {
	h.onConfigMutated = fn
	return h
}

// WithOnHarnessConfigMutated 注册在指定执行引擎配置写操作完成后的回调钩子，
// 用于在切换隔离模式、二进制路径或引擎选项后立即触发对应引擎探测缓存与共享连接池旧桶失效。
func (h *ConfigServiceHandler) WithOnHarnessConfigMutated(fn func(corev1.HarnessKind)) *ConfigServiceHandler {
	h.onHarnessConfigMutated = fn
	return h
}

// WithOnProviderConfigMutated 注册按 provider_id 触发的引擎配置写后失效回调钩子。
func (h *ConfigServiceHandler) WithOnProviderConfigMutated(fn func(string)) *ConfigServiceHandler {
	h.onProviderConfigMutated = fn
	return h
}

// WithOnCustomACPChanged 注册自定义外部 ACP 代理增改或删除后的热注册/热卸载回调钩子。
func (h *ConfigServiceHandler) WithOnCustomACPChanged(fn func(providerID string, spec *contracts.CustomACPProviderSpec)) *ConfigServiceHandler {
	h.onCustomACPChanged = fn
	return h
}

// WithConnectionTester 替换 [ConfigServiceHandler.TestProviderConnection] 所使用的连通性探测函数；
// 若传入 nil 则保持当前探测函数不变，并返回自身以支持链式调用。
func (h *ConfigServiceHandler) WithConnectionTester(fn ProviderConnectionTester) *ConfigServiceHandler {
	if fn != nil {
		h.tester = fn
	}
	return h
}

// GetConfigSummary 返回严格脱敏的全局配置摘要（不含明文密钥及全局指令正文）。
func (h *ConfigServiceHandler) GetConfigSummary(ctx context.Context, _ *corev1.GetConfigSummaryRequest) (*corev1.GetConfigSummaryResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	summary, err := h.manager.ConfigSummary(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
	}
	modelsCfg, _ := h.manager.Models(ctx)
	h.modelCatalog.EnrichConfigSummaryWithModels(summary, modelsCfg)
	h.enrichDirectRuntimeSummary(summary)
	h.enrichMarketplaceSummary(ctx, summary)
	h.enrichNetworkProxySummary(ctx, summary)
	return summary, nil
}

// UpdateSettings 对 settings.json 应用请求中的非空指针字段并原子持久化，随后返回最新配置摘要。
func (h *ConfigServiceHandler) UpdateSettings(ctx context.Context, req *corev1.UpdateSettingsRequest) (*corev1.UpdateSettingsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is nil", nil))
	}

	patch := contracts.SettingsPatch{
		Locale:                        req.Locale,
		MergeSteering:                 req.MergeSteering,
		MergeFollowUp:                 req.MergeFollowUp,
		DefaultProvider:               req.DefaultProvider,
		DefaultModel:                  req.DefaultModel,
		DefaultThinkingLevel:          req.DefaultThinkingLevel,
		DirectListenAddr:              req.DirectListenAddr,
		DirectEnabled:                 req.DirectEnabled,
		DirectAutoEnabled:             req.DirectAutoEnabled,
		DirectAllowPublicWAN:          req.DirectAllowPublicWan,
		DirectAdvertiseEndpointsToHub: req.DirectAdvertiseEndpointsToHub,
		DirectLANBeaconEnabled:        req.DirectLanBeaconEnabled,
		HubEndpoint:                   req.HubEndpoint,
		SocketPath:                    req.SocketPath,
	}
	directMutated := req.DirectListenAddr != nil ||
		req.DirectEnabled != nil ||
		req.DirectAutoEnabled != nil ||
		req.DirectAllowPublicWan != nil ||
		req.DirectAdvertiseEndpointsToHub != nil ||
		req.DirectLanBeaconEnabled != nil
	if req.DirectAdvertiseAddrs != nil {
		addrs := make([]string, len(req.DirectAdvertiseAddrs.GetAddrs()))
		copy(addrs, req.DirectAdvertiseAddrs.GetAddrs())
		patch.DirectAdvertiseAddrs = &addrs
		directMutated = true
	}
	if req.GetBambooCapabilities() != nil {
		bcReq := req.GetBambooCapabilities()
		bc := &contracts.BambooCapabilitiesConfig{
			Enabled:       bcReq.GetEnabled(),
			ProviderID:    strings.TrimSpace(bcReq.GetProviderId()),
			ModelID:       strings.TrimSpace(bcReq.GetModelId()),
			ThinkingLevel: strings.TrimSpace(bcReq.GetThinkingLevel()),
			OutputLocale:  strings.TrimSpace(bcReq.GetOutputLocale()),
		}
		if len(bcReq.GetFeatures()) > 0 {
			bc.Features = make(map[string]bool, len(bcReq.GetFeatures()))
			for k, v := range bcReq.GetFeatures() {
				bc.Features[k] = v
			}
		}
		patch.BambooCapabilities = bc
	}

	if req.UpdateChannel != nil {
		if contracts.IsRemoteOrigin(ctx) {
			currentSettings, sErr := h.manager.Settings(ctx)
			if sErr != nil {
				return nil, mapConfigErrorCtx(ctx, sErr)
			}
			_, allowRemote := contracts.ResolveUpdateConfig(currentSettings.Update)
			if !allowRemote {
				return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
					contracts.ErrRemoteForbidden,
					contracts.ReasonConfigRemoteUpdateForbidden,
					"remote update channel modification is disabled by host settings",
					nil,
				).WithViolations(contracts.NewFieldViolation("update_channel", contracts.ReasonConfigRemoteUpdateForbidden, nil)))
			}
		}
		patch.UpdateChannel = req.UpdateChannel
	}
	if req.MaxRollbackCheckpoints != nil {
		if *req.MaxRollbackCheckpoints > contracts.MaxRollbackCheckpointsLimit {
			meta := map[string]string{
				"limit":  strconv.Itoa(contracts.MaxRollbackCheckpointsLimit),
				"actual": strconv.FormatUint(uint64(*req.MaxRollbackCheckpoints), 10),
			}
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigRollbackLimitOutOfRange,
				fmt.Sprintf("max_rollback_checkpoints must be between 0 and %d", contracts.MaxRollbackCheckpointsLimit),
				meta,
			).WithViolations(contracts.NewFieldViolation("max_rollback_checkpoints", contracts.ReasonConfigRollbackLimitOutOfRange, meta)))
		}
		patch.MaxRollbackCheckpoints = req.MaxRollbackCheckpoints
	}
	patch.AutoArchiveIdleDays = req.AutoArchiveIdleDays
	patch.ArchivedWorktreeMaxCount = req.ArchivedWorktreeMaxCount
	patch.ArchivedWorktreeTTLDays = req.ArchivedWorktreeTtlDays
	if req.ArchiveSnapshotRetentionDays != nil {
		if err := contracts.ValidateArchiveSnapshotRetentionDays(req.ArchiveSnapshotRetentionDays); err != nil {
			return nil, mapConfigErrorCtx(ctx, err)
		}
		patch.ArchiveSnapshotRetentionDays = req.ArchiveSnapshotRetentionDays
	}
	browserMutated := false
	if req.AllowBrowserInternalCookies != nil {
		patch.AllowBrowserInternalCookies = req.AllowBrowserInternalCookies
		browserMutated = true
	}
	if req.BrowserUseEnabled != nil {
		patch.BrowserUseEnabled = req.BrowserUseEnabled
		browserMutated = true
	}
	if req.EnableFullCdpAccess != nil {
		patch.EnableFullCDPAccess = req.EnableFullCdpAccess
		browserMutated = true
	}
	if req.BrowserUseAllowedDomains != nil {
		hosts := make([]string, len(req.BrowserUseAllowedDomains.GetHosts()))
		copy(hosts, req.BrowserUseAllowedDomains.GetHosts())
		patch.BrowserUseAllowedDomains = &hosts
		browserMutated = true
	}
	computerMutated := false
	if req.ComputerUseEnabled != nil || req.ComputerUseImagesEnabled != nil || req.ComputerUseAllowedApps != nil {
		cuPatch := &contracts.ComputerUseConfig{
			Enabled:       req.ComputerUseEnabled,
			ImagesEnabled: req.ComputerUseImagesEnabled,
		}
		if req.ComputerUseAllowedApps != nil {
			ids := make([]string, len(req.ComputerUseAllowedApps.GetAppIds()))
			copy(ids, req.ComputerUseAllowedApps.GetAppIds())
			cuPatch.AllowedApps = &ids
		}
		patch.ComputerUse = cuPatch
		computerMutated = true
	}
	automationMutated := false
	if req.AutomationEnabled != nil {
		patch.AutomationEnabled = req.AutomationEnabled
		automationMutated = true
	}
	if req.AutomationWebhookEnabled != nil {
		patch.AutomationWebhookEnabled = req.AutomationWebhookEnabled
		automationMutated = true
	}
	if req.AutomationWebhookListenAddr != nil {
		patch.AutomationWebhookListenAddr = req.AutomationWebhookListenAddr
		automationMutated = true
	}
	if req.AutomationMaxConcurrentRuns != nil {
		if *req.AutomationMaxConcurrentRuns < 1 || *req.AutomationMaxConcurrentRuns > contracts.MaxAutomationConcurrentRunsLimit {
			meta := map[string]string{
				"limit":  strconv.Itoa(contracts.MaxAutomationConcurrentRunsLimit),
				"actual": strconv.FormatUint(uint64(*req.AutomationMaxConcurrentRuns), 10),
			}
			return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonConfigAutomationLimitOutOfRange,
				fmt.Sprintf("automation_max_concurrent_runs must be between 1 and %d", contracts.MaxAutomationConcurrentRunsLimit),
				meta,
			).WithViolations(contracts.NewFieldViolation("automation_max_concurrent_runs", contracts.ReasonConfigAutomationLimitOutOfRange, meta)))
		}
		patch.AutomationMaxConcurrentRuns = req.AutomationMaxConcurrentRuns
		automationMutated = true
	}

	marketplaceMutated := false
	if mp := req.GetMarketplace(); mp != nil {
		if mp.GetCustomDiscoveryDirs() != nil {
			if err := h.checkRemoteHostMutationAllowed(ctx, "remote custom discovery directory modification is disabled by host settings"); err != nil {
				return nil, err
			}
		}
		mpPatch := &contracts.MarketplaceSettingsPatch{
			PluginsEnabled:        mp.PluginsEnabled,
			AutoUseGlobal:         mp.AutoUseGlobal,
			DiscoveryTrustMode:    mp.DiscoveryTrustMode,
			AutoDiscoverWorkspace: mp.AutoDiscoverWorkspace,
			BuiltinMarketEnabled:  mp.BuiltinMarketEnabled,
			AutoLocalMarkets:      mp.AutoLocalMarkets,
			AutoCheckUpdates:      mp.AutoCheckUpdates,
		}
		if lmp := mp.GetLocalMarketProviders(); lmp != nil {
			mpPatch.LocalMarketProviders = &contracts.LocalMarketProvidersConfig{
				ClaudeCode: lmp.ClaudeCode,
				Codex:      lmp.Codex,
			}
		}
		toEcoPatch := func(src *corev1.EcosystemDiscoveryFlagsPatch) *contracts.EcosystemCapabilityFlags {
			if src == nil {
				return nil
			}
			return &contracts.EcosystemCapabilityFlags{
				Enabled: src.Enabled,
				Skills:  src.Skills,
				Plugins: src.Plugins,
				Mcp:     src.Mcp,
			}
		}
		mpPatch.AgentsEcosystem = toEcoPatch(mp.GetAgentsEcosystem())
		mpPatch.ClaudeEcosystem = toEcoPatch(mp.GetClaudeEcosystem())
		mpPatch.CodexEcosystem = toEcoPatch(mp.GetCodexEcosystem())
		if mp.GetCustomDiscoveryDirs() != nil {
			dirs := make([]string, len(mp.GetCustomDiscoveryDirs().GetDirs()))
			copy(dirs, mp.GetCustomDiscoveryDirs().GetDirs())
			mpPatch.CustomDiscoveryDirs = &dirs
		}
		patch.Marketplace = mpPatch
		marketplaceMutated = true
	}

	networkProxyMutated := false
	if np := req.GetNetworkProxy(); np != nil {
		if err := h.checkRemoteHostMutationAllowed(ctx, "remote network proxy modification is disabled by host settings"); err != nil {
			return nil, err
		}
		patch.NetworkProxy = protoToNetworkProxyPatch(np)
		networkProxyMutated = true
	}

	if _, err := h.manager.UpdateSettings(ctx, patch); err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	rev := h.settingsRevision.Add(1)
	h.notifyConfigMutated()
	if browserMutated {
		h.mcpHooksMu.RLock()
		hooks := append([]BrowserSettingsHook(nil), h.browserHooks...)
		h.mcpHooksMu.RUnlock()
		for _, hook := range hooks {
			if hook != nil {
				hook.OnBrowserSettingsChanged(ctx)
			}
		}
	}
	if computerMutated {
		h.mcpHooksMu.RLock()
		hooks := append([]ComputerSettingsHook(nil), h.computerHooks...)
		h.mcpHooksMu.RUnlock()
		for _, hook := range hooks {
			if hook != nil {
				hook.OnComputerSettingsChanged(ctx)
			}
		}
	}
	if automationMutated {
		h.mcpHooksMu.RLock()
		hooks := append([]AutomationSettingsHook(nil), h.automationHooks...)
		h.mcpHooksMu.RUnlock()
		for _, hook := range hooks {
			if hook != nil {
				hook.OnAutomationSettingsChanged(ctx)
			}
		}
	}
	if directMutated {
		h.invokeDirectSettingsHook(ctx)
	}
	if marketplaceMutated {
		h.invokeMarketplaceHooks(ctx, rev)
	}
	if networkProxyMutated {
		h.invokeNetworkProxyHooks(ctx, rev)
	}

	// BUG 0112：解耦写 ACK 与读模型刷新——写盘成功即权威生效，后续 ConfigSummary 构造失败绝不反转写入结果。
	summary, err := h.manager.ConfigSummary(ctx)
	if err != nil {
		return &corev1.UpdateSettingsResponse{
			Applied:        true,
			Revision:       rev,
			SummaryWarning: err.Error(),
		}, nil
	}
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
	}
	modelsCfg, _ := h.manager.Models(ctx)
	h.modelCatalog.EnrichConfigSummaryWithModels(summary, modelsCfg)
	h.enrichDirectRuntimeSummary(summary)
	h.enrichMarketplaceSummary(ctx, summary)
	h.enrichNetworkProxySummary(ctx, summary)
	return &corev1.UpdateSettingsResponse{
		Summary:  summary,
		Applied:  true,
		Revision: rev,
	}, nil
}

// DetectSystemProxy 探测宿主机当前操作系统代理设置（必要时强制刷新缓存），供设置页即时反馈。
func (h *ConfigServiceHandler) DetectSystemProxy(ctx context.Context, req *corev1.DetectSystemProxyRequest) (*corev1.DetectSystemProxyResponse, error) {
	force := req != nil && req.GetForceRefresh()
	h.mcpHooksMu.RLock()
	mgr := h.proxyManager
	h.mcpHooksMu.RUnlock()
	if mgr != nil {
		detected := mgr.DetectSystemProxy(ctx, force)
		return &corev1.DetectSystemProxyResponse{Detected: detected.ToProto()}, nil
	}
	det := netproxy.NewSystemProxyDetector().Detect(ctx, force)
	return &corev1.DetectSystemProxyResponse{Detected: det.ToProto()}, nil
}

// TestNetworkProxy 使用当前已保存代理或临时草稿对公网目标执行带 SSRF 防护的连通性测试（design/0089）。
func (h *ConfigServiceHandler) TestNetworkProxy(ctx context.Context, req *corev1.TestNetworkProxyRequest) (*corev1.TestNetworkProxyResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		req = &corev1.TestNetworkProxyRequest{}
	}
	if req.GetDraftOverride() != nil {
		if err := h.checkRemoteHostMutationAllowed(ctx, "remote draft proxy probe is disabled by host settings"); err != nil {
			return nil, err
		}
	}

	settingsCfg, err := h.manager.Settings(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	authCfg, err := h.manager.Auth(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}

	candidateCfg := cloneNetworkProxyConfig(settingsCfg.NetworkProxy)
	var candidateAuth *contracts.ProxyAuthConfig
	savedEndpointKey := contracts.BuildProxyEndpointKey(candidateCfg)
	if authCfg != nil && authCfg.Proxy != nil {
		cp := *authCfg.Proxy
		candidateAuth = &cp
	}

	if draft := req.GetDraftOverride(); draft != nil {
		patch := protoToNetworkProxyPatch(draft)
		applyDraftNetworkProxy(candidateCfg, patch)
		if err := ValidateNetworkProxyConfig(candidateCfg); err != nil {
			return nil, mapConfigErrorCtx(ctx, err)
		}
		draftKey := contracts.BuildProxyEndpointKey(candidateCfg)
		clearAuth := patch.ClearAuth != nil && *patch.ClearAuth
		hasNewPwd := patch.Password != nil && strings.TrimSpace(*patch.Password) != ""
		switch {
		case clearAuth:
			candidateAuth = nil
		case hasNewPwd:
			if strings.HasPrefix(strings.TrimSpace(*patch.Password), "!") {
				return nil, mapConfigErrorCtx(ctx, contracts.NewCodedError(contracts.ErrConfigInvalid, contracts.ReasonConfigInvalid, "proxy password cannot use !command", nil))
			}
			user := ""
			if patch.Username != nil {
				user = strings.TrimSpace(*patch.Username)
			} else if candidateAuth != nil {
				user = strings.TrimSpace(candidateAuth.Username)
			}
			candidateAuth = &contracts.ProxyAuthConfig{
				EndpointKey: draftKey,
				Username:    user,
				Password:    *patch.Password,
			}
		default:
			// P0-4 防跨主机窃密：草稿变更代理协议/主机/端口时严禁复用既有密码。
			savedKey := savedEndpointKey
			if candidateAuth != nil && strings.TrimSpace(candidateAuth.EndpointKey) != "" {
				savedKey = strings.TrimSpace(candidateAuth.EndpointKey)
			}
			if draftKey == "" || savedKey == "" || draftKey != savedKey {
				candidateAuth = nil
			} else if candidateAuth != nil && patch.Username != nil {
				candidateAuth.Username = strings.TrimSpace(*patch.Username)
			}
		}
	}

	h.mcpHooksMu.RLock()
	mgr := h.proxyManager
	h.mcpHooksMu.RUnlock()
	var detected netproxy.DetectedSystemProxy
	if mgr != nil {
		detected = mgr.DetectSystemProxy(ctx, false)
	} else {
		detected = netproxy.NewSystemProxyDetector().Detect(ctx, false)
	}

	snap := netproxy.ResolveConfigSnapshot(0, candidateCfg, candidateAuth, detected)
	return netproxy.Probe(ctx, snap, req.GetTargetUrl(), req.GetTimeoutMs(), netproxy.ProbeOptions{}), nil
}

func protoToNetworkProxyPatch(np *corev1.NetworkProxySettingsPatch) *contracts.NetworkProxyPatch {
	if np == nil {
		return nil
	}
	toEP := func(src *corev1.ProxyEndpoint) *contracts.ProxyEndpointConfig {
		if src == nil {
			return nil
		}
		port := uint16(0)
		if src.GetPort() <= 65535 {
			port = uint16(src.GetPort())
		}
		return &contracts.ProxyEndpointConfig{
			Protocol: src.GetProtocol(),
			Host:     src.GetHost(),
			Port:     port,
		}
	}
	out := &contracts.NetworkProxyPatch{
		Mode:                np.Mode,
		UsePerProtocol:      np.UsePerProtocol,
		Unified:             toEP(np.GetUnified()),
		HTTP:                toEP(np.GetHttp()),
		HTTPS:               toEP(np.GetHttps()),
		SOCKS5:              toEP(np.GetSocks5()),
		Username:            np.Username,
		Password:            np.Password,
		ClearAuth:           np.ClearAuth,
		BypassPrivateRanges: np.BypassPrivateRanges,
		ApplyToHarnesses:    np.ApplyToHarnesses,
		ApplyToTerminal:     np.ApplyToTerminal,
	}
	if np.GetBypassList() != nil {
		entries := append([]string(nil), np.GetBypassList().GetEntries()...)
		out.BypassList = &entries
	}
	return out
}

func cloneNetworkProxyConfig(src *contracts.NetworkProxyConfig) *contracts.NetworkProxyConfig {
	if src == nil {
		return &contracts.NetworkProxyConfig{}
	}
	cp := *src
	cloneBool := func(b *bool) *bool {
		if b == nil {
			return nil
		}
		v := *b
		return &v
	}
	cloneEP := func(ep *contracts.ProxyEndpointConfig) *contracts.ProxyEndpointConfig {
		if ep == nil {
			return nil
		}
		v := *ep
		return &v
	}
	cp.UsePerProtocol = cloneBool(src.UsePerProtocol)
	cp.Unified = cloneEP(src.Unified)
	cp.HTTP = cloneEP(src.HTTP)
	cp.HTTPS = cloneEP(src.HTTPS)
	cp.SOCKS5 = cloneEP(src.SOCKS5)
	cp.BypassPrivateRanges = cloneBool(src.BypassPrivateRanges)
	cp.ApplyToHarnesses = cloneBool(src.ApplyToHarnesses)
	cp.ApplyToTerminal = cloneBool(src.ApplyToTerminal)
	if src.BypassList != nil {
		entries := append([]string(nil), (*src.BypassList)...)
		cp.BypassList = &entries
	}
	return &cp
}

func applyDraftNetworkProxy(dst *contracts.NetworkProxyConfig, patch *contracts.NetworkProxyPatch) {
	if dst == nil || patch == nil {
		return
	}
	if patch.Mode != nil {
		dst.Mode = *patch.Mode
	}
	if patch.UsePerProtocol != nil {
		v := *patch.UsePerProtocol
		dst.UsePerProtocol = &v
	}
	applyEP := func(target **contracts.ProxyEndpointConfig, src *contracts.ProxyEndpointConfig) {
		if src == nil {
			return
		}
		if strings.TrimSpace(src.Host) == "" && src.Port == 0 {
			*target = nil
			return
		}
		v := *src
		*target = &v
	}
	applyEP(&dst.Unified, patch.Unified)
	applyEP(&dst.HTTP, patch.HTTP)
	applyEP(&dst.HTTPS, patch.HTTPS)
	applyEP(&dst.SOCKS5, patch.SOCKS5)
	if patch.BypassPrivateRanges != nil {
		v := *patch.BypassPrivateRanges
		dst.BypassPrivateRanges = &v
	}
	if patch.BypassList != nil {
		entries := append([]string(nil), (*patch.BypassList)...)
		dst.BypassList = &entries
	}
	if patch.ApplyToHarnesses != nil {
		v := *patch.ApplyToHarnesses
		dst.ApplyToHarnesses = &v
	}
	if patch.ApplyToTerminal != nil {
		v := *patch.ApplyToTerminal
		dst.ApplyToTerminal = &v
	}
}

// UpsertModelProvider 新增或替换 models.json 中的指定提供商配置，并返回脱敏后的提供商摘要。
func (h *ConfigServiceHandler) UpsertModelProvider(ctx context.Context, req *corev1.UpsertModelProviderRequest) (*corev1.UpsertModelProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	providerID := strings.TrimSpace(req.GetProviderId())
	cfg := contracts.ModelProviderConfig{
		DisplayName:  strings.TrimSpace(req.GetDisplayName()),
		PresetID:     strings.TrimSpace(req.GetPresetId()),
		AuthOptional: req.GetAuthOptional(),
		BaseURL:      strings.TrimSpace(req.GetBaseUrl()),
		API:          NormalizeProviderAPI(req.GetApi()),
	}
	if len(req.GetHeaders()) > 0 {
		cfg.Headers = make(map[string]string, len(req.GetHeaders()))
		for k, v := range req.GetHeaders() {
			cfg.Headers[k] = v
		}
	}
	for _, mdl := range req.GetModels() {
		ctxWindow := mdl.GetContextWindow()
		switch strings.ToLower(strings.TrimSpace(mdl.GetMatchSource())) {
		case modelcatalog.MatchSourceCatalogAuto,
			modelcatalog.MatchSourceCatalogRef,
			modelcatalog.MatchSourceCatalogRefCached:
			// 防富化值误固化为 explicit：目录富化来源一律落盘 ContextWindow=0（design/0069）。
			ctxWindow = 0
		}
		catalogRef := strings.TrimSpace(mdl.GetCatalogRef())
		cachedCtx := mdl.GetCachedContextWindow()
		if catalogRef != "" && cachedCtx == 0 && h.modelCatalog != nil {
			if match, ok := h.modelCatalog.LookupByRef(catalogRef); ok && match.Model.ContextWindow > 0 {
				cachedCtx = match.Model.ContextWindow
			}
		}
		entry := contracts.ModelEntryConfig{
			ID:                  strings.TrimSpace(mdl.GetId()),
			Name:                strings.TrimSpace(mdl.GetName()),
			Reasoning:           mdl.GetReasoning(),
			Input:               append([]string(nil), mdl.GetInput()...),
			ContextWindow:       ctxWindow,
			MaxTokens:           mdl.GetMaxTokens(),
			API:                 strings.TrimSpace(mdl.GetApi()),
			BaseURL:             strings.TrimSpace(mdl.GetBaseUrl()),
			CatalogRef:          catalogRef,
			CachedContextWindow: cachedCtx,
		}
		if mdl.GetCost() != nil {
			entry.Cost = &contracts.ModelCostEntry{
				Input:      mdl.GetCost().GetInput(),
				Output:     mdl.GetCost().GetOutput(),
				CacheRead:  mdl.GetCost().GetCacheRead(),
				CacheWrite: mdl.GetCost().GetCacheWrite(),
			}
		}
		cfg.Models = append(cfg.Models, entry)
	}

	updated, err := h.manager.UpsertModelProvider(ctx, providerID, cfg)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	// BUG 0115：仅在 provider 配置校验并落盘成功后才原子写入内联 API Key，彻底杜绝配置失败遗留孤儿凭据。
	if inlineKey := strings.TrimSpace(req.GetInlineApiKey().GetApiKey()); inlineKey != "" {
		if authErr := h.manager.SetProviderAuth(ctx, providerID, contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  inlineKey,
		}); authErr != nil {
			return nil, mapConfigErrorCtx(ctx, authErr)
		}
	}
	h.notifyConfigMutated()

	authCfg, err := h.manager.Auth(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	summary := buildProviderSummary(providerID, *updated, authCfg)
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
	}
	modelsCfg, _ := h.manager.Models(ctx)
	h.modelCatalog.EnrichConfigSummaryWithModels(&corev1.GetConfigSummaryResponse{
		Providers: []*corev1.ModelProviderSummary{summary},
	}, modelsCfg)
	return &corev1.UpsertModelProviderResponse{Provider: summary}, nil
}

// DeleteModelProvider 删除指定模型提供商，按需清理对应认证记录，并清空命中该提供商的悬空默认指针。
func (h *ConfigServiceHandler) DeleteModelProvider(ctx context.Context, req *corev1.DeleteModelProviderRequest) (*corev1.DeleteModelProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	res, err := h.manager.DeleteModelProvider(ctx, req.GetProviderId(), req.GetDeleteAuth())
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()
	return &corev1.DeleteModelProviderResponse{
		Deleted:                 res.Deleted,
		AuthDeleted:             res.AuthDeleted,
		ClearedDefaultChatModel: res.ClearedDefaultChatModel,
		ClearedCapabilityModel:  res.ClearedCapabilityModel,
	}, nil
}

// SetProviderAuth 写入或更新 auth.json 中 models_provider 分区的指定提供商 API Key 或 OAuth 凭据。
func (h *ConfigServiceHandler) SetProviderAuth(ctx context.Context, req *corev1.SetProviderAuthRequest) (*corev1.SetProviderAuthResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	providerID := strings.TrimSpace(req.GetProviderId())
	var authRec contracts.ModelProviderAuthConfig
	switch a := req.GetAuth().(type) {
	case *corev1.SetProviderAuthRequest_ApiKey:
		if a.ApiKey == nil {
			return nil, status.Error(codes.InvalidArgument, "api_key payload is nil")
		}
		authRec = contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  a.ApiKey.GetApiKey(),
		}
	case *corev1.SetProviderAuthRequest_Oauth:
		if a.Oauth == nil {
			return nil, status.Error(codes.InvalidArgument, "oauth payload is nil")
		}
		var extra map[string]string
		if len(a.Oauth.GetExtra()) > 0 {
			extra = make(map[string]string, len(a.Oauth.GetExtra()))
			for k, v := range a.Oauth.GetExtra() {
				extra[k] = v
			}
		}
		authRec = contracts.ModelProviderAuthConfig{
			Type:    "oauth",
			Access:  a.Oauth.GetAccessToken(),
			Refresh: a.Oauth.GetRefreshToken(),
			Expires: a.Oauth.GetExpiresUnixMs(),
			Extra:   extra,
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "auth payload (api_key or oauth) is required")
	}

	if err := h.manager.SetProviderAuth(ctx, providerID, authRec); err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()
	return &corev1.SetProviderAuthResponse{
		ProviderId:        providerID,
		AuthConfigured:    true,
		AuthType:          authRec.Type,
		AuthExpiresUnixMs: authRec.Expires,
		AuthHint:          FormatAuthHint(authRec),
	}, nil
}

// DeleteProviderAuth 从 auth.json 的 models_provider 分区移除指定提供商认证记录，并返回是否存在并已删除。
func (h *ConfigServiceHandler) DeleteProviderAuth(ctx context.Context, req *corev1.DeleteProviderAuthRequest) (*corev1.DeleteProviderAuthResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	deleted, err := h.manager.DeleteProviderAuth(ctx, req.GetProviderId())
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()
	return &corev1.DeleteProviderAuthResponse{Deleted: deleted}, nil
}

// TestProviderConnection 校验目标提供商或草稿配置的连通性与凭据可用性。
// 支持已保存服务商（传 provider_id）与保存前草稿试测（传 base_url / api / ephemeral_api_key），
// 临时密钥仅在本次内存请求中使用，绝不落盘、绝不记录日志。
func (h *ConfigServiceHandler) TestProviderConnection(ctx context.Context, req *corev1.TestProviderConnectionRequest) (*corev1.TestProviderConnectionResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is nil", nil))
	}

	prov, authRec, modelID, resolveErr := h.resolveProviderTargetForProbe(
		ctx,
		req.GetProviderId(),
		req.GetModelId(),
		req.GetBaseUrl(),
		req.GetApi(),
		req.GetHeaders(),
		req.GetEphemeralApiKey(),
		req.GetAuthOptional(),
	)
	if resolveErr != nil {
		if _, isStatus := status.FromError(resolveErr); isStatus {
			return nil, resolveErr
		}
		return &corev1.TestProviderConnectionResponse{
			Ok:      false,
			Message: "credentials unavailable: " + redactError(resolveErr, extractSecretToken(authRec)),
		}, nil
	}

	start := time.Now()
	msg, testErr := h.tester(ctx, prov, authRec, modelID)
	latency := time.Since(start).Milliseconds()
	if testErr != nil {
		return &corev1.TestProviderConnectionResponse{
			Ok:        false,
			LatencyMs: latency,
			Message:   redactError(testErr, extractSecretToken(authRec)),
		}, nil
	}
	return &corev1.TestProviderConnectionResponse{
		Ok:        true,
		LatencyMs: latency,
		Message:   msg,
	}, nil
}

// FetchProviderModels 按协议方言向上游端点拉取可用模型列表，并结合本地 models.dev 缓存补全模型元信息。
// 支持已保存服务商与保存前草稿试拉取（ephemeral_api_key 绝不落盘）。
func (h *ConfigServiceHandler) FetchProviderModels(ctx context.Context, req *corev1.FetchProviderModelsRequest) (*corev1.FetchProviderModelsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is nil", nil))
	}

	prov, authRec, _, resolveErr := h.resolveProviderTargetForProbe(
		ctx,
		req.GetProviderId(),
		"",
		req.GetBaseUrl(),
		req.GetApi(),
		req.GetHeaders(),
		req.GetEphemeralApiKey(),
		req.GetAuthOptional(),
	)
	if resolveErr != nil {
		if _, isStatus := status.FromError(resolveErr); isStatus {
			return nil, resolveErr
		}
		return &corev1.FetchProviderModelsResponse{
			Ok:                   false,
			SupportsModelListing: true,
			Message:              "credentials unavailable: " + redactError(resolveErr, extractSecretToken(authRec)),
		}, nil
	}

	res, err := FetchProviderModelsFromUpstream(ctx, req.GetProviderId(), prov, authRec, h.modelCatalog)
	if err != nil {
		return &corev1.FetchProviderModelsResponse{
			Ok:                   false,
			SupportsModelListing: true,
			Message:              redactError(err, extractSecretToken(authRec)),
		}, nil
	}
	return &corev1.FetchProviderModelsResponse{
		Ok:                   res.OK,
		SupportsModelListing: res.SupportsModelListing,
		Message:              res.Message,
		Models:               res.Models,
	}, nil
}

// ListProviderPresets 返回守护进程权威维护的预置模型服务商模板清单。
func (h *ConfigServiceHandler) ListProviderPresets(_ context.Context, _ *corev1.ListProviderPresetsRequest) (*corev1.ListProviderPresetsResponse, error) {
	return &corev1.ListProviderPresetsResponse{
		Presets: DefaultProviderPresets(),
	}, nil
}

// ListMcpServers 聚合列举 settings.json 手工配置与插件托管的全部外部 MCP 服务器，
// 并按 ExternalMCPPool 实时运行态快照回填真实连通态、状态机、工具列表与错误摘要（绝不回显敏感 env/header 明文）。
func (h *ConfigServiceHandler) ListMcpServers(ctx context.Context, _ *corev1.ListMcpServersRequest) (*corev1.ListMcpServersResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	servers, err := h.manager.ListMcpServers(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}

	runtimeFn, _, pluginFn, _ := h.snapshotMCPHooks()
	snapByName := make(map[string]contracts.McpServerRuntimeSnapshot)
	if runtimeFn != nil {
		for _, snap := range runtimeFn(ctx) {
			name := strings.TrimSpace(snap.Name)
			if name != "" {
				snapByName[name] = snap
			}
		}
	}

	var pluginEntries []PluginMcpEntry
	if pluginFn != nil {
		pluginEntries = pluginFn(ctx)
	}
	h.mcpHooksMu.RLock()
	extMCPFn := h.externalMCPFn
	h.mcpHooksMu.RUnlock()
	var externalEntries []contracts.McpServerConfig
	if extMCPFn != nil {
		externalEntries = extMCPFn(ctx)
	}

	resp := &corev1.ListMcpServersResponse{
		Servers: make([]*corev1.McpServerSummary, 0, len(servers)+len(pluginEntries)+len(externalEntries)),
	}
	seenIdx := make(map[string]int, len(servers)+len(pluginEntries)+len(externalEntries))

	appendShadowed := func(idx int, eco string) {
		eco = strings.TrimSpace(eco)
		if eco == "" || idx < 0 || idx >= len(resp.Servers) {
			return
		}
		for _, existing := range resp.Servers[idx].ShadowedEcosystems {
			if existing == eco {
				return
			}
		}
		resp.Servers[idx].ShadowedEcosystems = append(resp.Servers[idx].ShadowedEcosystems, eco)
	}

	for _, s := range servers {
		name := strings.TrimSpace(s.Name)
		if name == "" {
			continue
		}
		if _, dup := seenIdx[name]; dup {
			continue
		}
		s.Name = name
		if s.OriginEcosystem == "" {
			s.OriginEcosystem = contracts.OriginEcosystemVerdor
		}
		if s.OriginScope == "" {
			s.OriginScope = contracts.OriginScopeGlobal
		}
		var snapPtr *contracts.McpServerRuntimeSnapshot
		if snap, ok := snapByName[name]; ok {
			cp := snap
			snapPtr = &cp
		}
		seenIdx[name] = len(resp.Servers)
		resp.Servers = append(resp.Servers, buildMcpServerSummary(s, "settings", "", snapPtr))
	}

	for _, entry := range pluginEntries {
		name := strings.TrimSpace(entry.Config.Name)
		if name == "" {
			continue
		}
		if idx, dup := seenIdx[name]; dup {
			appendShadowed(idx, entry.Config.OriginEcosystem)
			continue
		}
		cfg := entry.Config
		cfg.Name = name
		var snapPtr *contracts.McpServerRuntimeSnapshot
		if snap, ok := snapByName[name]; ok {
			cp := snap
			snapPtr = &cp
		}
		seenIdx[name] = len(resp.Servers)
		resp.Servers = append(resp.Servers, buildMcpServerSummary(cfg, "plugin", strings.TrimSpace(entry.PluginID), snapPtr))
	}

	for _, ext := range externalEntries {
		name := strings.TrimSpace(ext.Name)
		if name == "" {
			continue
		}
		if idx, dup := seenIdx[name]; dup {
			appendShadowed(idx, ext.OriginEcosystem)
			continue
		}
		ext.Name = name
		var snapPtr *contracts.McpServerRuntimeSnapshot
		if snap, ok := snapByName[name]; ok {
			cp := snap
			snapPtr = &cp
		}
		seenIdx[name] = len(resp.Servers)
		resp.Servers = append(resp.Servers, buildMcpServerSummary(ext, "external", "", snapPtr))
	}

	return resp, nil
}

// UpsertMcpServer 新增或局部更新 settings.json 中的手工外部 MCP 服务器配置（远端调用受 allow_remote_update 守卫）。
// 严禁覆盖与插件托管同名的 MCP 条目；写盘成功后即时触发运行池热刷新并返回脱敏后的服务器摘要。
func (h *ConfigServiceHandler) UpsertMcpServer(ctx context.Context, req *corev1.UpsertMcpServerRequest) (*corev1.UpsertMcpServerResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is nil", nil))
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote MCP server configuration mutation is disabled by host settings"); err != nil {
		return nil, err
	}
	mcpMgr, ok := h.manager.(contracts.McpConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "mcp server configuration management is not supported")
	}
	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "mcp server name is required")
	}
	if pluginID, isPlugin := h.findPluginMcpServer(ctx, name); isPlugin {
		return nil, status.Errorf(codes.AlreadyExists, "mcp server %q is managed by plugin %q and cannot be overwritten in settings", name, pluginID)
	}

	updated, err := mcpMgr.UpsertMcpServer(ctx, contracts.McpServerUpsert{
		Name:              name,
		Transport:         req.GetTransport(),
		Command:           req.GetCommand(),
		Args:              req.GetArgs(),
		Cwd:               req.GetCwd(),
		URL:               req.GetUrl(),
		Headers:           req.GetHeaders(),
		Env:               req.GetEnv(),
		UnsetEnvKeys:      req.GetUnsetEnvKeys(),
		UnsetHeaderKeys:   req.GetUnsetHeaderKeys(),
		StartupTimeoutSec: int(req.GetStartupTimeoutSec()),
		ToolTimeoutSec:    int(req.GetToolTimeoutSec()),
		Enabled:           req.GetEnabled(),
	})
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()
	h.notifyMCPRefresh(ctx)

	snapPtr := h.lookupMCPRuntimeSnapshot(ctx, updated.Name)
	return &corev1.UpsertMcpServerResponse{
		Server: buildMcpServerSummary(*updated, "settings", "", snapPtr),
	}, nil
}

// DeleteMcpServer 从 settings.json 移除指定手工外部 MCP 服务器（远端调用受 allow_remote_update 守卫）。
// 严禁直接删除插件托管的 MCP 条目；删除成功后即时触发运行池热刷新。
func (h *ConfigServiceHandler) DeleteMcpServer(ctx context.Context, req *corev1.DeleteMcpServerRequest) (*corev1.DeleteMcpServerResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetName()) == "" {
		return nil, status.Error(codes.InvalidArgument, "mcp server name is required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote MCP server deletion is disabled by host settings"); err != nil {
		return nil, err
	}
	mcpMgr, ok := h.manager.(contracts.McpConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "mcp server configuration management is not supported")
	}
	name := strings.TrimSpace(req.GetName())
	if pluginID, isPlugin := h.findPluginMcpServer(ctx, name); isPlugin {
		return nil, status.Errorf(codes.FailedPrecondition, "mcp server %q is managed by plugin %q; disable or uninstall the plugin instead", name, pluginID)
	}

	deleted, err := mcpMgr.DeleteMcpServer(ctx, name)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	if deleted {
		h.notifyConfigMutated()
		h.notifyMCPRefresh(ctx)
	}
	return &corev1.DeleteMcpServerResponse{
		Deleted: deleted,
		Name:    name,
	}, nil
}

// SetMcpServerEnabled 切换 settings.json 中指定手工外部 MCP 服务器的启用状态并触发运行池热刷新。
func (h *ConfigServiceHandler) SetMcpServerEnabled(ctx context.Context, req *corev1.SetMcpServerEnabledRequest) (*corev1.SetMcpServerEnabledResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetName()) == "" {
		return nil, status.Error(codes.InvalidArgument, "mcp server name is required")
	}
	mcpMgr, ok := h.manager.(contracts.McpConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "mcp server configuration management is not supported")
	}
	name := strings.TrimSpace(req.GetName())
	updated, err := mcpMgr.SetMcpServerEnabled(ctx, name, req.GetEnabled())
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			if pluginID, isPlugin := h.findPluginMcpServer(ctx, name); isPlugin {
				return nil, status.Errorf(codes.FailedPrecondition, "mcp server %q is managed by plugin %q; toggle the plugin instead", name, pluginID)
			}
		}
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()
	h.notifyMCPRefresh(ctx)

	snapPtr := h.lookupMCPRuntimeSnapshot(ctx, updated.Name)
	return &corev1.SetMcpServerEnabledResponse{
		Server: buildMcpServerSummary(*updated, "settings", "", snapPtr),
	}, nil
}

// ReconnectMcpServer 触发外部 MCP 复用池关闭指定服务的旧连接、重新探测其工具列表并返回最新运行态摘要。
func (h *ConfigServiceHandler) ReconnectMcpServer(ctx context.Context, req *corev1.ReconnectMcpServerRequest) (*corev1.ReconnectMcpServerResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetName()) == "" {
		return nil, status.Error(codes.InvalidArgument, "mcp server name is required")
	}
	name := strings.TrimSpace(req.GetName())
	_, reconnectFn, pluginFn, _ := h.snapshotMCPHooks()
	if reconnectFn == nil {
		return nil, status.Error(codes.Unimplemented, "mcp server reconnect handler not configured")
	}

	snap, err := reconnectFn(ctx, name)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	if strings.TrimSpace(snap.Name) == "" {
		snap.Name = name
	}

	if servers, listErr := h.manager.ListMcpServers(ctx); listErr == nil {
		for _, s := range servers {
			if strings.TrimSpace(s.Name) == name {
				s.Name = name
				return &corev1.ReconnectMcpServerResponse{
					Server: buildMcpServerSummary(s, "settings", "", &snap),
				}, nil
			}
		}
	}
	if pluginFn != nil {
		for _, entry := range pluginFn(ctx) {
			if strings.TrimSpace(entry.Config.Name) == name {
				cfg := entry.Config
				cfg.Name = name
				return &corev1.ReconnectMcpServerResponse{
					Server: buildMcpServerSummary(cfg, "plugin", strings.TrimSpace(entry.PluginID), &snap),
				}, nil
			}
		}
	}

	fallbackCfg := contracts.McpServerConfig{
		Name:    name,
		Enabled: strings.ToLower(strings.TrimSpace(snap.Status)) != "disabled",
	}
	return &corev1.ReconnectMcpServerResponse{
		Server: buildMcpServerSummary(fallbackCfg, "settings", "", &snap),
	}, nil
}

// UpdateHarnessConfig 更新 settings.json 中指定执行引擎的配置条目并返回更新后的摘要。
func (h *ConfigServiceHandler) UpdateHarnessConfig(ctx context.Context, req *corev1.UpdateHarnessConfigRequest) (*corev1.UpdateHarnessConfigResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is nil", nil))
	}
	rawProviderID := strings.TrimSpace(req.GetProviderId())
	if rawProviderID == "" && req.GetKind() == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "provider_id or harness kind is required")
	}

	// P0 安全守卫：远端通道在 allow_remote_update=false 时严禁篡改宿主机可执行路径或进程启动选项。
	if req.BinaryPath != nil || contracts.FindDisallowedRemoteHarnessOptionKey(req.GetOptions()) != "" {
		if err := h.checkRemoteHostMutationAllowed(ctx, "remote harness execution config mutation is disabled by host settings"); err != nil {
			return nil, err
		}
	}

	patch := contracts.HarnessConfigPatch{
		Enabled:               req.Enabled,
		BinaryPath:            req.BinaryPath,
		DefaultPermissionMode: req.DefaultPermissionMode,
		InjectVerdorAPI:       req.InjectVerdorApi,
		Options:               req.GetOptions(),
	}
	if req.IsolationMode != nil {
		if mode, ok := contracts.HarnessIsolationModeFromProto(*req.IsolationMode); ok {
			patch.IsolationMode = &mode
		}
	}

	var (
		resolvedID string
		updated    *contracts.HarnessConfigEntry
		err        error
	)
	if pm, ok := h.manager.(contracts.ProviderConfigManager); ok {
		resolvedID, updated, err = pm.UpdateHarnessConfigByProvider(ctx, rawProviderID, req.GetKind(), patch)
	} else {
		resolvedID = contracts.ResolveEffectiveProviderID(rawProviderID, req.GetKind())
		updated, err = h.manager.UpdateHarnessConfig(ctx, req.GetKind(), patch)
	}
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}

	effectiveKind := req.GetKind()
	if effectiveKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		effectiveKind = contracts.HarnessKindForProviderID(resolvedID)
	}
	h.notifyConfigMutated()
	h.notifyHarnessConfigMutated(effectiveKind)
	h.notifyProviderConfigMutated(resolvedID)
	return &corev1.UpdateHarnessConfigResponse{
		Harness: harnessEntryToProto(resolvedID, effectiveKind, *updated),
	}, nil
}

// UpsertCustomAcpProvider 新增或增量更新用户自定义的具名外部 ACP 代理声明（远程调用受 allow_remote_update 守卫）。
func (h *ConfigServiceHandler) UpsertCustomAcpProvider(ctx context.Context, req *corev1.UpsertCustomAcpProviderRequest) (*corev1.UpsertCustomAcpProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is nil", nil))
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote custom ACP provider registration is disabled by host settings"); err != nil {
		return nil, err
	}
	pm, ok := h.manager.(contracts.ProviderConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "custom ACP provider management is not supported")
	}
	summary, err := pm.UpsertCustomACPProvider(ctx, contracts.CustomACPProviderUpsert{
		Slug:              req.GetSlug(),
		DisplayName:       req.GetDisplayName(),
		Command:           req.GetCommand(),
		Args:              req.GetArgs(),
		Env:               req.GetEnv(),
		UnsetEnvKeys:      req.GetUnsetEnvKeys(),
		AllowMultiplexing: req.GetAllowMultiplexing(),
		Enabled:           req.GetEnabled(),
	})
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()
	if h.onCustomACPChanged != nil {
		if settingsCfg, sErr := h.manager.Settings(ctx); sErr == nil && settingsCfg != nil {
			if spec, found := settingsCfg.CustomACPProviders[summary.GetSlug()]; found {
				cp := spec
				h.onCustomACPChanged(summary.GetProviderId(), &cp)
			}
		}
	}
	h.notifyProviderConfigMutated(summary.GetProviderId())
	return &corev1.UpsertCustomAcpProviderResponse{Provider: summary}, nil
}

// DeleteCustomAcpProvider 移除指定的用户自定义外部 ACP 代理（远程调用受 allow_remote_update 守卫）。
func (h *ConfigServiceHandler) DeleteCustomAcpProvider(ctx context.Context, req *corev1.DeleteCustomAcpProviderRequest) (*corev1.DeleteCustomAcpProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote custom ACP provider deletion is disabled by host settings"); err != nil {
		return nil, err
	}
	pm, ok := h.manager.(contracts.ProviderConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "custom ACP provider management is not supported")
	}
	deleted, resolvedID, err := pm.DeleteCustomACPProvider(ctx, req.GetProviderId())
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	if deleted {
		h.notifyConfigMutated()
		if h.onCustomACPChanged != nil {
			h.onCustomACPChanged(resolvedID, nil)
		}
		h.notifyProviderConfigMutated(resolvedID)
	}
	return &corev1.DeleteCustomAcpProviderResponse{Deleted: deleted}, nil
}

// GetIdentity 返回当前宿主机的持久化守护进程标识、X25519 公钥信息与既有直连 TLS 证书指纹。
func (h *ConfigServiceHandler) GetIdentity(ctx context.Context, _ *corev1.GetIdentityRequest) (*corev1.GetIdentityResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	id, err := h.manager.Identity(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	certFP, _ := ReadDirectCertSHA256(h.manager.Paths())
	if certFP == "" {
		if tlsBundle, tlsErr := h.manager.DirectTLSConfig(ctx); tlsErr == nil && tlsBundle != nil {
			certFP = tlsBundle.CertSHA256
		}
	}
	return &corev1.GetIdentityResponse{
		DaemonId:                   id.DaemonID,
		HostHash:                   id.HostHash,
		Hostname:                   id.Hostname,
		StaticPublicKeyHex:         id.StaticPublicKeyHex,
		StaticPublicKeyFingerprint: id.StaticPublicKeyFingerprint,
		DirectCertSha256:           certFP,
	}, nil
}

// GetDiagnostics 委托底层配置管理器运行配置、套接字预算、全局指令与数据库完整性检查。
func (h *ConfigServiceHandler) GetDiagnostics(ctx context.Context, _ *corev1.GetDiagnosticsRequest) (*corev1.GetDiagnosticsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	diag, err := h.manager.Diagnostics(ctx, h.store)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	return diag, nil
}

// ResolveModelMetadata 结合本地 models.json、原生配置与远端目录缓存批量解析模型元信息，
// 并将未命中查询记录到进程内环形未命中观察集（design/0069）。
func (h *ConfigServiceHandler) ResolveModelMetadata(ctx context.Context, req *corev1.ResolveModelMetadataRequest) (*corev1.ResolveModelMetadataResponse, error) {
	var modelsCfg *contracts.ModelsConfig
	if h.manager != nil {
		if cfg, err := h.manager.Models(ctx); err == nil {
			modelsCfg = cfg
		}
	}
	if h.modelCatalog != nil {
		if req != nil && req.GetRefreshCatalog() {
			_ = h.modelCatalog.Refresh(ctx)
		} else {
			h.modelCatalog.EnsureFreshAsync(ctx)
		}
	}
	var queries []*corev1.ModelMetadataQuery
	if req != nil {
		queries = req.GetQueries()
	}
	return modelcatalog.ResolveQueriesWithHooks(
		modelsCfg,
		h.modelCatalog,
		queries,
		h.LookupNativeModelContext,
		h.RecordUnmatchedModel,
	), nil
}

// SearchModelCatalog 在本地缓存的 models.dev 索引中按关键词检索标准模型，并针对 hint_model_id 返回置顶推荐候选（design/0069）。
func (h *ConfigServiceHandler) SearchModelCatalog(ctx context.Context, req *corev1.SearchModelCatalogRequest) (*corev1.SearchModelCatalogResponse, error) {
	if h.modelCatalog == nil {
		return &corev1.SearchModelCatalogResponse{
			Recommended: []*corev1.ModelCatalogCandidate{},
			Items:       []*corev1.ModelCatalogCandidate{},
		}, nil
	}
	h.modelCatalog.EnsureFreshAsync(ctx)
	var query, hintProv, hintModel string
	var limit int
	if req != nil {
		query = req.GetQuery()
		hintProv = req.GetHintProviderId()
		hintModel = req.GetHintModelId()
		limit = int(req.GetLimit())
	}
	return h.modelCatalog.Search(query, hintProv, hintModel, limit), nil
}

// ListModelRegistryOverview 全源只读聚合 Bamboo、Codex、Claude Code、Pi、近期会话与环形观测集的未识别模型，
// 并返回已登记的 model_catalog_bindings 及目录就绪状态（design/0069）。
func (h *ConfigServiceHandler) ListModelRegistryOverview(ctx context.Context, _ *corev1.ListModelRegistryOverviewRequest) (*corev1.ListModelRegistryOverviewResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
	}
	resp, err := collectModelRegistryOverview(ctx, h.manager, h.store, h.modelCatalog, h.unmatchedRing)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	return resp, nil
}

// UpsertModelCatalogBinding 新增或更新 models.json 顶层 model_catalog_bindings 条目（design/0069）。
// 当绑定了 catalog_ref 且本地目录命中时自动写入只读离线快照（cached_context_window / cached_max_tokens / cached_display_name），
// 落盘后广播配置变更通知。
func (h *ConfigServiceHandler) UpsertModelCatalogBinding(ctx context.Context, req *corev1.UpsertModelCatalogBindingRequest) (*corev1.UpsertModelCatalogBindingResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || req.GetBinding() == nil {
		return nil, status.Error(codes.InvalidArgument, "binding is required")
	}
	bindingMgr, ok := h.manager.(contracts.ModelCatalogBindingManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "model catalog binding manager not supported")
	}

	in := req.GetBinding()
	rec := contracts.ModelCatalogBinding{
		BindingID:           strings.TrimSpace(in.GetBindingId()),
		ScopeProviderID:     normalizeBindingScopeProviderID(in.GetScopeProviderId()),
		AccountID:           normalizeBindingAccountID(in.GetAccountId()),
		ModelID:             strings.TrimSpace(in.GetModelId()),
		DisplayName:         strings.TrimSpace(in.GetDisplayName()),
		CatalogRef:          strings.TrimSpace(in.GetCatalogRef()),
		ContextWindow:       in.GetContextWindow(),
		CachedContextWindow: in.GetCachedContextWindow(),
		CachedMaxTokens:     in.GetCachedMaxTokens(),
		CachedDisplayName:   strings.TrimSpace(in.GetCachedDisplayName()),
	}
	if rec.ModelID == "" {
		return nil, status.Error(codes.InvalidArgument, "model_id is required")
	}

	if rec.CatalogRef != "" {
		if h.modelCatalog != nil {
			if match, found := h.modelCatalog.LookupByRef(rec.CatalogRef); found {
				if match.Model.ContextWindow > 0 {
					rec.CachedContextWindow = match.Model.ContextWindow
				}
				if match.Model.MaxTokens > 0 {
					rec.CachedMaxTokens = match.Model.MaxTokens
				}
				if name := strings.TrimSpace(match.Model.Name); name != "" {
					rec.CachedDisplayName = name
				} else if id := strings.TrimSpace(match.Model.ID); id != "" {
					rec.CachedDisplayName = id
				}
			}
		}
		// 离线更新同一 catalog_ref 且未传快照时，尝试继承既有落盘快照，避免意外清零离线兜底值。
		if rec.CachedContextWindow == 0 {
			if existingCfg, merr := h.manager.Models(ctx); merr == nil && existingCfg != nil {
				for _, prev := range existingCfg.ModelCatalogBindings {
					sameID := rec.BindingID != "" && strings.TrimSpace(prev.BindingID) == rec.BindingID
					if (sameID || sameBindingTuple(prev, rec)) && strings.EqualFold(strings.TrimSpace(prev.CatalogRef), rec.CatalogRef) {
						rec.CachedContextWindow = prev.CachedContextWindow
						if rec.CachedMaxTokens == 0 {
							rec.CachedMaxTokens = prev.CachedMaxTokens
						}
						if rec.CachedDisplayName == "" {
							rec.CachedDisplayName = prev.CachedDisplayName
						}
						break
					}
				}
			}
		}
	} else {
		rec.CachedContextWindow = 0
		rec.CachedMaxTokens = 0
		rec.CachedDisplayName = ""
	}

	saved, err := bindingMgr.UpsertModelCatalogBinding(ctx, rec)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()

	modelsCfg, _ := h.manager.Models(ctx)
	return &corev1.UpsertModelCatalogBindingResponse{
		Binding: modelCatalogBindingToProto(*saved, modelsCfg, h.modelCatalog, h.LookupNativeModelContext),
	}, nil
}

// DeleteModelCatalogBinding 按 binding_id 移除一条模型目录映射或显式上下文登记，并在实际删除后广播配置变更通知（design/0069）。
func (h *ConfigServiceHandler) DeleteModelCatalogBinding(ctx context.Context, req *corev1.DeleteModelCatalogBindingRequest) (*corev1.DeleteModelCatalogBindingResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetBindingId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "binding_id is required")
	}
	bindingMgr, ok := h.manager.(contracts.ModelCatalogBindingManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "model catalog binding manager not supported")
	}

	deleted, err := bindingMgr.DeleteModelCatalogBinding(ctx, req.GetBindingId())
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	if deleted {
		h.notifyConfigMutated()
	}
	return &corev1.DeleteModelCatalogBindingResponse{Deleted: deleted}, nil
}

// ==============================
// 私有接口断言、草稿目标解析、脱敏与 gRPC 错误映射
// ==============================

var _ corev1.ConfigServiceServer = (*ConfigServiceHandler)(nil)

func (h *ConfigServiceHandler) notifyConfigMutated() {
	if h != nil && h.onConfigMutated != nil {
		h.onConfigMutated()
	}
}

func (h *ConfigServiceHandler) notifyHarnessConfigMutated(kind corev1.HarnessKind) {
	if h != nil && h.onHarnessConfigMutated != nil && kind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		h.onHarnessConfigMutated(kind)
	}
}

func (h *ConfigServiceHandler) notifyProviderConfigMutated(providerID string) {
	if h != nil && h.onProviderConfigMutated != nil && strings.TrimSpace(providerID) != "" {
		h.onProviderConfigMutated(strings.TrimSpace(providerID))
	}
}

func (h *ConfigServiceHandler) snapshotMCPHooks() (
	runtimeFn func(context.Context) []contracts.McpServerRuntimeSnapshot,
	reconnectFn func(context.Context, string) (contracts.McpServerRuntimeSnapshot, error),
	pluginFn func(context.Context) []PluginMcpEntry,
	refreshFn func(context.Context),
) {
	if h == nil {
		return nil, nil, nil, nil
	}
	h.mcpHooksMu.RLock()
	runtimeFn = h.mcpRuntimeFn
	reconnectFn = h.mcpReconnectFn
	pluginFn = h.pluginMCPFn
	refreshFn = h.mcpRefreshFn
	h.mcpHooksMu.RUnlock()
	return runtimeFn, reconnectFn, pluginFn, refreshFn
}

func (h *ConfigServiceHandler) notifyMCPRefresh(ctx context.Context) {
	_, _, _, refreshFn := h.snapshotMCPHooks()
	if refreshFn != nil {
		refreshFn(ctx)
	}
}

func (h *ConfigServiceHandler) findPluginMcpServer(ctx context.Context, name string) (string, bool) {
	_, _, pluginFn, _ := h.snapshotMCPHooks()
	if pluginFn == nil {
		return "", false
	}
	for _, entry := range pluginFn(ctx) {
		if strings.TrimSpace(entry.Config.Name) == name {
			return strings.TrimSpace(entry.PluginID), true
		}
	}
	return "", false
}

func (h *ConfigServiceHandler) lookupMCPRuntimeSnapshot(ctx context.Context, name string) *contracts.McpServerRuntimeSnapshot {
	runtimeFn, _, _, _ := h.snapshotMCPHooks()
	if runtimeFn == nil {
		return nil
	}
	for _, snap := range runtimeFn(ctx) {
		if strings.TrimSpace(snap.Name) == name {
			cp := snap
			return &cp
		}
	}
	return nil
}

func sanitizeMcpTarget(rawURL, rawCommand string) string {
	uStr := strings.TrimSpace(rawURL)
	if uStr == "" {
		return strings.TrimSpace(rawCommand)
	}
	parsed, err := url.Parse(uStr)
	if err != nil || parsed == nil {
		return uStr
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.Fragment = ""
	return parsed.String()
}

func buildMcpServerSummary(
	cfg contracts.McpServerConfig,
	originKind string,
	sourcePluginID string,
	snap *contracts.McpServerRuntimeSnapshot,
) *corev1.McpServerSummary {
	target := sanitizeMcpTarget(cfg.URL, cfg.Command)
	summary := &corev1.McpServerSummary{
		Name:             cfg.Name,
		Transport:        cfg.Transport,
		Target:           target,
		Enabled:          cfg.Enabled,
		OriginKind:       originKind,
		SourcePluginId:   sourcePluginID,
		OriginEcosystem:  strings.TrimSpace(cfg.OriginEcosystem),
		OriginScope:      strings.TrimSpace(cfg.OriginScope),
		ReadonlyExternal: cfg.ReadonlyExternal,
		ApprovalState:    strings.TrimSpace(cfg.ApprovalState),
		OriginKey:        strings.TrimSpace(cfg.OriginKey),
		SourceSha256:     strings.TrimSpace(cfg.SourceSHA256),
	}
	if len(cfg.ShadowedEcosystems) > 0 {
		summary.ShadowedEcosystems = append([]string(nil), cfg.ShadowedEcosystems...)
	}
	if !cfg.Enabled {
		summary.Connected = false
		summary.Status = "disabled"
		return summary
	}
	if snap == nil {
		summary.Connected = false
		summary.Status = "disconnected"
		return summary
	}

	summary.Connected = snap.Connected
	summary.LastError = snap.LastError
	st := strings.TrimSpace(snap.Status)
	if st == "" {
		switch {
		case snap.Connected:
			st = "connected"
		case snap.LastError != "":
			st = "error"
		default:
			st = "disconnected"
		}
	}
	summary.Status = st
	if len(snap.Tools) > 0 {
		summary.Tools = make([]*corev1.McpToolSummary, 0, len(snap.Tools))
		for _, tool := range snap.Tools {
			summary.Tools = append(summary.Tools, &corev1.McpToolSummary{
				Name:        tool.Name,
				Description: tool.Description,
			})
		}
	}
	summary.ToolCount = snap.ToolCount
	if summary.ToolCount == 0 && len(summary.Tools) > 0 {
		summary.ToolCount = uint32(len(summary.Tools))
	}
	return summary
}

func (h *ConfigServiceHandler) checkRemoteHostMutationAllowed(ctx context.Context, msg string) error {
	if !contracts.IsRemoteOrigin(ctx) {
		return nil
	}
	currentSettings, err := h.manager.Settings(ctx)
	if err != nil {
		return mapConfigErrorCtx(ctx, err)
	}
	_, allowRemote := contracts.ResolveUpdateConfig(currentSettings.Update)
	if !allowRemote {
		return rpcerr.ToStatus(ctx, contracts.NewCodedError(
			contracts.ErrRemoteForbidden,
			contracts.ReasonConfigRemoteUpdateForbidden,
			msg,
			nil,
		))
	}
	return nil
}

func (h *ConfigServiceHandler) resolveProviderTargetForProbe(
	ctx context.Context,
	rawProviderID string,
	rawModelID string,
	rawBaseURL string,
	rawAPI string,
	reqHeaders map[string]string,
	ephemeralAPIKey string,
	authOptional bool,
) (contracts.ModelProviderConfig, *contracts.ModelProviderAuthConfig, string, error) {
	providerID := strings.TrimSpace(rawProviderID)
	modelID := strings.TrimSpace(rawModelID)
	hasDraftOverride := strings.TrimSpace(rawBaseURL) != "" ||
		strings.TrimSpace(rawAPI) != "" ||
		strings.TrimSpace(ephemeralAPIKey) != "" ||
		len(reqHeaders) > 0 ||
		authOptional

	if providerID == "" && !hasDraftOverride {
		return contracts.ModelProviderConfig{}, nil, "", status.Error(codes.InvalidArgument, "provider_id or draft base_url/api is required")
	}

	var prov contracts.ModelProviderConfig
	loadedSaved := false
	if providerID != "" {
		modelsCfg, err := h.manager.Models(ctx)
		if err != nil {
			return contracts.ModelProviderConfig{}, nil, "", mapConfigError(err)
		}
		if saved, ok := modelsCfg.Providers[providerID]; ok {
			prov = saved
			loadedSaved = true
		} else if !hasDraftOverride {
			return contracts.ModelProviderConfig{}, nil, "", status.Errorf(codes.NotFound, "provider %q not configured", providerID)
		}
	}

	if loadedSaved && modelID != "" && !hasDraftOverride {
		found := false
		for _, mdl := range prov.Models {
			if mdl.ID == modelID {
				found = true
				break
			}
		}
		if !found {
			return contracts.ModelProviderConfig{}, nil, "", status.Errorf(codes.NotFound, "model %q not found under provider %q", modelID, providerID)
		}
	}

	if strings.TrimSpace(rawBaseURL) != "" {
		prov.BaseURL = strings.TrimSpace(rawBaseURL)
	}
	if strings.TrimSpace(rawAPI) != "" {
		prov.API = NormalizeProviderAPI(rawAPI)
	} else {
		prov.API = NormalizeProviderAPI(prov.API)
	}
	if authOptional {
		prov.AuthOptional = true
	}
	if len(reqHeaders) > 0 {
		merged := make(map[string]string, len(prov.Headers)+len(reqHeaders))
		for k, v := range prov.Headers {
			merged[k] = v
		}
		for k, v := range reqHeaders {
			merged[k] = v
		}
		prov.Headers = merged
	}

	if strings.TrimSpace(ephemeralAPIKey) != "" {
		resolvedKey, err := resolveCredentialValue(ephemeralAPIKey)
		if err != nil {
			return prov, nil, modelID, fmt.Errorf("%w: %v", contracts.ErrConfigInvalid, err)
		}
		return prov, &contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  resolvedKey,
		}, modelID, nil
	}

	if providerID != "" {
		authRec, authErr := h.manager.ResolveModelAuth(ctx, providerID)
		if authErr == nil {
			return prov, authRec, modelID, nil
		}
		if prov.AuthOptional {
			return prov, nil, modelID, nil
		}
		return prov, nil, modelID, authErr
	}

	if prov.AuthOptional {
		return prov, nil, modelID, nil
	}
	return prov, nil, modelID, fmt.Errorf("%w: missing api key for draft provider", contracts.ErrPreconditionFailed)
}

func redactError(err error, secret string) string {
	if err == nil {
		return ""
	}
	return sanitizeSecretString(err.Error(), secret)
}

func mapConfigError(err error) error {
	return rpcerr.ToStatusWithoutLocale(err)
}

func mapConfigErrorCtx(ctx context.Context, err error) error {
	return rpcerr.ToStatus(ctx, err)
}

// SetHubRelayConfig 写入、替换或清空 VerdorHub 中继端点与长期 vhub_ 节点凭据，并即时热启/重载/停止对应 HubConnector。
func (h *ConfigServiceHandler) SetHubRelayConfig(ctx context.Context, req *corev1.SetHubRelayConfigRequest) (*corev1.SetHubRelayConfigResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, rpcerr.ToStatus(ctx, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "request is nil", nil))
	}
	if h.ephemeral {
		return nil, status.Error(codes.FailedPrecondition, "ephemeral daemon cannot bind persistent VerdorHub relay")
	}
	configurator, ok := h.manager.(contracts.HubRelayConfigurator)
	if !ok || configurator == nil {
		return nil, status.Error(codes.Unimplemented, "hub relay configurator not supported")
	}

	mut := contracts.HubRelayConfigMutation{
		HubEndpoint:        req.GetHubEndpoint(),
		RelayToken:         req.GetRelayToken(),
		Clear:              req.GetClear(),
		ReplaceHubEndpoint: req.GetReplaceHubEndpoint(),
	}
	if err := configurator.ConfigureHubRelayMutation(ctx, mut); err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	h.notifyConfigMutated()

	if h.hubHook != nil {
		if err := h.hubHook.ReloadHubRelay(ctx); err != nil {
			return nil, status.Errorf(codes.Internal, "reload hub relay: %v", err)
		}
	}
	h.invokeDirectSettingsHook(ctx)

	st, err := h.GetHubRelayStatus(ctx, &corev1.GetHubRelayStatusRequest{})
	if err != nil {
		return nil, err
	}
	return &corev1.SetHubRelayConfigResponse{Status: st}, nil
}

// GetHubRelayStatus 返回当前守护进程的 VerdorHub 接入摘要、多 Hub 运行明细与脱敏凭据前缀（绝不泄露完整密钥）。
func (h *ConfigServiceHandler) GetHubRelayStatus(ctx context.Context, _ *corev1.GetHubRelayStatusRequest) (*corev1.GetHubRelayStatusResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	settingsCfg, err := h.manager.Settings(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}
	authCfg, err := h.manager.Auth(ctx)
	if err != nil {
		return nil, mapConfigErrorCtx(ctx, err)
	}

	relays := ResolveConfiguredHubRelays(settingsCfg, authCfg)
	if len(relays) == 0 {
		lastReason := ""
		if h.ephemeral {
			lastReason = "ephemeral_mode"
		}
		return &corev1.GetHubRelayStatusResponse{
			Configured: false,
			State:      "stopped",
			LastReason: lastReason,
		}, nil
	}

	var (
		multiStates    map[string]HubRelayRuntimeState
		hasMultiStates bool
		legacyState    string
		legacyReason   string
	)
	if !h.ephemeral && h.hubHook != nil {
		if multiHook, ok := h.hubHook.(HubRelayMultiRuntimeHook); ok {
			multiStates = multiHook.HubRelayStates()
			hasMultiStates = true
		} else {
			legacyState, legacyReason = h.hubHook.HubRelayState()
		}
	}

	hubStatuses := make([]*corev1.HubRelayEndpointStatus, 0, len(relays))
	anyConfigured := false
	for _, r := range relays {
		if r.Configured {
			anyConfigured = true
		}
		var st, reason string
		switch {
		case h.ephemeral:
			st = "stopped"
			reason = "ephemeral_mode"
		case hasMultiStates:
			if rs, ok := multiStates[r.Endpoint]; ok {
				st = rs.State
				reason = rs.LastReason
			} else if r.Configured {
				st = "disconnected"
			} else {
				st = "stopped"
			}
		case h.hubHook != nil:
			st = legacyState
			reason = legacyReason
		case r.Configured:
			st = "disconnected"
		default:
			st = "stopped"
		}
		if st == "" {
			st = "stopped"
		}
		hubStatuses = append(hubStatuses, &corev1.HubRelayEndpointStatus{
			HubEndpoint: r.Endpoint,
			Configured:  r.Configured,
			State:       st,
			LastReason:  reason,
			TokenPrefix: r.TokenPrefix,
		})
	}

	rep := selectRepresentativeHubStatus(hubStatuses)
	return &corev1.GetHubRelayStatusResponse{
		Configured:  anyConfigured,
		HubEndpoint: rep.GetHubEndpoint(),
		State:       rep.GetState(),
		LastReason:  rep.GetLastReason(),
		TokenPrefix: rep.GetTokenPrefix(),
		Hubs:        hubStatuses,
	}, nil
}

func selectRepresentativeHubStatus(hubs []*corev1.HubRelayEndpointStatus) *corev1.HubRelayEndpointStatus {
	if len(hubs) == 0 {
		return nil
	}
	best := hubs[0]
	bestPri := hubRelayStatePriority(best.GetState())
	for _, cur := range hubs[1:] {
		if pri := hubRelayStatePriority(cur.GetState()); pri > bestPri {
			best = cur
			bestPri = pri
		}
	}
	return best
}

func hubRelayStatePriority(state string) int {
	switch state {
	case "connected":
		return 5
	case "connecting":
		return 4
	case "disconnected":
		return 3
	case "revoked":
		return 2
	case "stopped":
		return 1
	default:
		return 0
	}
}
