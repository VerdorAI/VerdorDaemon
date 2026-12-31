package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"strings"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin/market"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

var (
	_ preview.PluginLinkCardResolver            = (*Broker)(nil)
	_ contracts.PluginToolRuntime               = (*Broker)(nil)
	_ contracts.PluginToolRichRuntime           = (*Broker)(nil)
	_ contracts.ExternalProcessSnapshotProvider = (*Broker)(nil)
	_ contracts.SubsystemGoroutineCounter       = (*Broker)(nil)
)

// ==============================
// 导出插件注册配置与中央调度经纪人
// ==============================

// BuiltinPluginEntry 注册直接运行在守护进程内部的官方内置 `verdor-*` 插件。
// 外部插件目录严禁使用保留前缀，仅能通过 [Broker.RegisterBuiltin] 通道注册；
// 发布阶段与默认启用态统一以 Manifest.Builtin（来自 manifest.json）为单一真源（design/0088）。
type BuiltinPluginEntry struct {
	Manifest     *Manifest                                                 // 内置插件清单（校验时允许官方保留前缀与 runtime.kind="builtin"）
	ManifestRaw  []byte                                                    // 可选：嵌入式 manifest.json 原始字节（为空时自动 JSON 序列化 Manifest 回填）
	Server       pluginv1.VerdorPluginServiceServer                        // 进程内实现的插件服务实例
	UIDir        string                                                    // 可选的磁盘 ui/ 资源目录路径（用于 ui.iframe@v1）
	AssetsFS     fs.FS                                                     // 可选的单二进制嵌入式只读资产文件系统（优先于 UIDir）
	OnActivate   func(ctx context.Context, host *pluginsdk.HostClient) error // 可选：内置插件启用或权限刷新后触发的激活钩子
	OnDeactivate func(ctx context.Context) error                           // 可选：内置插件停用、撤权或 Daemon 退出时触发的清理钩子
}

// BrokerConfig 配置中央插件经纪人 [Broker] 的依赖组件、扫描目录与底层运行时参数。
type BrokerConfig struct {
	ConfigManager    contracts.ConfigManager // 用于读取全局配置、MCP 服务器及默认插件路径的管理器
	Store            contracts.Store         // 用于持久化哈希锁定授权记录的存储接口（可为 nil）
	Notices          NoticePublisher         // 插件状态变更、UI 副作用与补丁通知发布器
	PromptSink       SessionPromptSink       // 处理 host.session@v1 提示词投递的会话池入口
	GlobalPluginDirs []string                // 覆盖默认的全局插件扫描目录列表（主要用于测试）
	PluginDataDir    string                  // 覆盖插件隔离数据根目录（默认取 paths 配置或系统临时目录）
	SocketDir        string                  // 本地 UDS 套接字目录（默认回退至 StateDir 或系统临时目录）
	HomeDir          string                  // 宿主机用户主目录（用于扫描 ~/.claude 与 ~/.codex 外部缓存）
	StagingDir       string                  // 外部插件拉取暂存目录（默认取 StateDir/plugin-import-staging）
	HostVersion      string                  // 握手时通告给外部插件的宿主版本标识
	McpInvoker       McpToolInvoker          // 可选的外部 MCP JSON-RPC 工具调用器
	GrpcConfig       GrpcSupervisorConfig    // 外部 gRPC 插件子进程监督器配置覆盖项
	CallbackOptions      []HostCallbackOption          // 透传至 HostCallbackHub 的定制选项列表
	OnPluginsChanged     func()                        // 可选回调：插件安装、更新、卸载或信任变更后刷新宿主 Skill/MCP 缓存
	MarketSources        contracts.MarketSourceManager // 可选：市场源持久化管理器（为空时自动尝试从 ConfigManager 断言获取或退化为内存表）
	MarketHTTPClient     *http.Client                  // 可选：市场目录与更新接口 HTTP 客户端（便于测试注入）
	MarketDownloadClient *http.Client                  // 可选：市场包体下载 HTTP 客户端（便于测试注入）
	NetworkProxy         *netproxy.Manager             // 可选：全链路网络代理中枢（下发至回调、gRPC 监督器、市场与导入器）
	GHCLIAuth             GHCLIAuthProvider                     // 可选：宿主机已登录 gh CLI 凭据只读探测器（仅限内置 verdor-github 使用，BUG 0193）
	Domains               HostDomainProviders                   // 可选：由 internal/app 装配的窄领域读写与事件监听适配接口
	ToolProgressPublisher contracts.PluginToolProgressPublisher // 可选：纯内存插件工具实时进度广播器（CallbackBus，design/0097）
	ToolCallSlotResolver  contracts.ToolCallSlotResolver        // 可选：无阻塞 tool_call_id 只读回查回调（design/0097）
}

// Broker 是 VerdorDaemon 的中央插件注册表、信任守卫与多运行时能力调度器，
// 同时实现 [contracts.PluginToolRuntime] 与 [preview.PluginLinkCardResolver]。
type Broker struct {
	cfg         BrokerConfig                // 构造时注入的经纪人配置快照
	grants      *GrantManager               // 基于哈希锁定与 Default-Deny 的授权管理器
	approvals   *PluginActionApprovalBroker // 独立于 YOLO 模式的宿主动作审批屏障
	eventRouter *PluginEventRouter          // host.events@v1 统一事件路由器（含每插件邮箱与防循环）
	callback    *HostCallbackHub            // 向外部插件暴露受控宿主能力的回调中心
	grpcSup     *GrpcSupervisor             // 管理外部 go-grpc-plugins 子进程的监督器
	wasmRT      *WasmRuntime                // 执行零信任 WASM 插件的进程内沙盒运行时
	mcpAdapt    *McpAdapter                 // 映射并调度受管 MCP 服务器的适配器

	proxyMu           sync.RWMutex      // 保护动态注入的 proxyMgr 与导入 HTTP 客户端
	proxyMgr          *netproxy.Manager // 可选全链路网络代理中枢
	proxyImportClient *http.Client      // 复用的外部插件导入 ProfileApp 动态 HTTP 客户端

	mu                 sync.RWMutex                   // 保护内置插件注册表 builtins 与激活集 activeBuiltins 的读写锁
	builtinLifecycleMu sync.Mutex                     // 串行化内置插件 OnActivate/OnDeactivate 生命周期收敛（绝不持 b.mu 调用钩子）
	builtinSkillsMu    sync.Mutex                     // 串行化内置插件嵌入式 skills/ 物化至私有缓存目录，防并发竞争写盘
	builtins           map[string]*BuiltinPluginEntry // 按 pluginID 索引的官方内置插件表
	activeBuiltins     map[string]bool                // 已触发 OnActivate 的内置插件 ID 集合
	secretsMu          sync.Mutex                     // 串行化 SetPluginSecrets 读改写临界区，防止并发丢失更新

	activationCacheMu sync.Mutex                        // 保护插件动态激活态指纹缓存 activationCache（design/0102）
	activationCache   map[string]cachedActivationResult // 按 (pluginID, grantRev, manifestHash, 上下文指纹) 索引的动态激活结果缓存

	marketMu  sync.Mutex      // 保护懒初始化的多源市场引擎 marketSvc
	marketSvc *market.Service // 多源扩展市场引擎实例（按需初始化）

	extMu                       sync.RWMutex
	marketplaceSettingsProvider func(context.Context) contracts.ResolvedMarketplaceSettings
	overrideStore               contracts.ExternalDiscoveryOverrideStore
	memOverrides                *memoryExternalOverrideStore
	homeDirOverride             string
	rescanAggregator            func(ctx context.Context, workspaceRoot string, refreshRemote bool) (*corev1.MarketplaceLiveMetrics, []string)
	onExternalDecisionChanged   func(ctx context.Context)
	externalHashVerifier        func(ctx context.Context, workspaceRoot, capabilityKind, originKey string) (string, bool, error)
}

// NewBroker 构造就绪的插件 [Broker]，装配授权管理器、回调中心、WASM 运行时、
// MCP 适配器与带熔断通知钩子的 gRPC 子进程监督器。
//
// 调用方在守护进程退出前应调用 [Broker.Close] 停止所有受管子进程、WASM 实例与本地回调监听器。
func NewBroker(cfg BrokerConfig) *Broker {
	grants := NewGrantManager(cfg.Store)
	approvals := NewPluginActionApprovalBroker(cfg.Notices)
	cbOpts := append([]HostCallbackOption(nil), cfg.CallbackOptions...)
	if cfg.GHCLIAuth != nil {
		cbOpts = append(cbOpts, WithCallbackGHCLIAuth(cfg.GHCLIAuth))
	}
	if cfg.ToolProgressPublisher != nil {
		cbOpts = append(cbOpts, WithCallbackToolProgressPublisher(cfg.ToolProgressPublisher))
	}
	if cfg.ToolCallSlotResolver != nil {
		cbOpts = append(cbOpts, WithCallbackToolCallSlotResolver(cfg.ToolCallSlotResolver))
	}
	callback := NewHostCallbackHub(cfg.Notices, cfg.PromptSink, cbOpts...)
	callback.SetActionApprovalBroker(approvals)
	callback.SetDomainProviders(cfg.Domains)
	callback.SetGrantRevisionChecker(func(workspaceRoot, pluginID string) uint64 {
		return grants.CurrentRevision(context.Background(), workspaceRoot, pluginID)
	})

	grpcCfg := cfg.GrpcConfig
	if grpcCfg.HostVersion == "" {
		grpcCfg.HostVersion = cfg.HostVersion
	}
	if grpcCfg.SocketDir == "" {
		grpcCfg.SocketDir = cfg.SocketDir
	}
	if grpcCfg.SocketDir == "" && cfg.ConfigManager != nil {
		grpcCfg.SocketDir = cfg.ConfigManager.Paths().StateDir
	}

	var initialOverrideStore contracts.ExternalDiscoveryOverrideStore
	if cfg.Store != nil {
		if osStore, ok := cfg.Store.(contracts.ExternalDiscoveryOverrideStore); ok {
			initialOverrideStore = osStore
		}
	}

	b := &Broker{
		cfg:             cfg,
		grants:          grants,
		approvals:       approvals,
		callback:        callback,
		wasmRT:          NewWasmRuntime(callback),
		mcpAdapt:        NewMcpAdapter(cfg.ConfigManager, cfg.McpInvoker),
		builtins:        make(map[string]*BuiltinPluginEntry),
		activeBuiltins:  make(map[string]bool),
		activationCache: make(map[string]cachedActivationResult),
		overrideStore:   initialOverrideStore,
		memOverrides:    newMemoryExternalOverrideStore(),
	}

	b.eventRouter = NewPluginEventRouter(b.dispatchPluginEvent)
	b.eventRouter.SetWorkspaceWatcher(cfg.Domains.WorkspaceWatcher)
	callback.SetEventRouter(b.eventRouter)
	callback.SetOnStorageChanged(func(auth *PluginSessionAuth, _ string) {
		if auth == nil {
			return
		}
		b.InvalidateActivationCache(auth.PluginID)
		if b.cfg.Notices != nil && auth.Manifest != nil && auth.Manifest.RightSide != nil && auth.Manifest.RightSide.Activation != nil {
			act := auth.Manifest.RightSide.Activation
			if act.UsesRequiredSettings() || act.DynamicCheck {
				b.cfg.Notices.PublishPluginUiEffect(&corev1.PluginUiEffectNotice{
					PluginId:          auth.PluginID,
					WorkspaceRoot:     auth.WorkspaceRoot,
					RefreshActivation: true,
				})
			}
		}
	})
	callback.SetOnAuthChanged(func(auth *PluginSessionAuth, _ string) {
		if auth == nil {
			return
		}
		b.InvalidateActivationCache(auth.PluginID)
		if b.cfg.Notices != nil && auth.Manifest != nil && auth.Manifest.RightSide != nil && auth.Manifest.RightSide.Activation != nil {
			act := auth.Manifest.RightSide.Activation
			if act.UsesRequiredSecrets() || act.DynamicCheck {
				b.cfg.Notices.PublishPluginUiEffect(&corev1.PluginUiEffectNotice{
					PluginId:          auth.PluginID,
					WorkspaceRoot:     auth.WorkspaceRoot,
					RefreshActivation: true,
				})
			}
		}
	})
	callback.SetOnRefreshActivation(func(pluginID string) {
		b.InvalidateActivationCache(pluginID)
	})

	grants.SetOnGrantChanged(func(workspaceRoot, pluginID string, _ uint64) {
		b.revokePluginRuntime(workspaceRoot, pluginID)
	})

	origTrip := grpcCfg.OnCircuitTrip
	grpcCfg.OnCircuitTrip = func(pluginID, workspaceRoot, reason string) {
		if cfg.Notices != nil {
			cfg.Notices.PublishPluginStateChanged(&corev1.PluginStateChangedNotice{
				PluginId:      pluginID,
				WorkspaceRoot: workspaceRoot,
				State:         corev1.PluginLifecycleState_PLUGIN_LIFECYCLE_STATE_DISABLED,
				Trusted:       true,
				Enabled:       false,
				Reason:        reason,
				Severity:      "error",
				ErrorReason:   string(contracts.ReasonPluginDisabled),
				ErrorMetadata: redact.SanitizeErrorMetadata(map[string]string{
					"plugin_id": pluginID,
					"detail":    reason,
				}),
			})
		}
		if origTrip != nil {
			origTrip(pluginID, workspaceRoot, reason)
		}
	}
	b.grpcSup = NewGrpcSupervisor(callback, grpcCfg)
	if cfg.NetworkProxy != nil {
		b.SetNetworkProxy(cfg.NetworkProxy)
	}
	return b
}

// SetNetworkProxy 注入或更新插件经纪人使用的全链路网络代理中枢，
// 同步传播至 host.http@v1 回调中心、外部 gRPC 插件监督器、多源扩展市场引擎与外部插件导入器（design/0089 §4.1）。
func (b *Broker) SetNetworkProxy(mgr *netproxy.Manager) {
	if b == nil {
		return
	}
	var importCli *http.Client
	if mgr != nil {
		importCli = mgr.HTTPClient(netproxy.ProfileApp, 0)
	}
	b.proxyMu.Lock()
	b.proxyMgr = mgr
	b.proxyImportClient = importCli
	b.proxyMu.Unlock()

	if b.callback != nil {
		b.callback.SetNetworkProxy(mgr)
	}
	if b.grpcSup != nil {
		b.grpcSup.SetNetworkProxy(mgr)
	}
	b.marketMu.Lock()
	svc := b.marketSvc
	b.marketMu.Unlock()
	if svc != nil {
		svc.SetNetworkProxy(mgr)
	}
}

func (b *Broker) currentNetworkProxy() *netproxy.Manager {
	if b == nil {
		return nil
	}
	b.proxyMu.RLock()
	mgr := b.proxyMgr
	b.proxyMu.RUnlock()
	return mgr
}

// ==============================
// 导出应用市场策略、外部覆写与重扫装配钩子（design/0087）
// ==============================

// SetMarketplaceSettingsProvider 注入解析权威应用市场设置的回调，并同步更新已初始化的市场引擎。
func (b *Broker) SetMarketplaceSettingsProvider(fn func(context.Context) contracts.ResolvedMarketplaceSettings) {
	b.extMu.Lock()
	b.marketplaceSettingsProvider = fn
	b.extMu.Unlock()

	b.marketMu.Lock()
	svc := b.marketSvc
	b.marketMu.Unlock()
	if svc != nil {
		svc.SetMarketplaceSettingsProvider(b.ResolveMarketplaceSettings)
	}
}

// SetExternalOverrideStore 注入 SQLite v36 外部发现决策覆写存储，并同步更新已初始化的市场引擎。
func (b *Broker) SetExternalOverrideStore(store contracts.ExternalDiscoveryOverrideStore) {
	b.extMu.Lock()
	b.overrideStore = store
	b.extMu.Unlock()

	b.marketMu.Lock()
	svc := b.marketSvc
	b.marketMu.Unlock()
	if svc != nil {
		svc.SetExternalOverrideStore(b.effectiveOverrideStore())
	}
}

// SetHomeDir 覆盖用于只读外部发现与本机市场扫描的用户主目录（主要用于测试）。
func (b *Broker) SetHomeDir(homeDir string) {
	cleaned := strings.TrimSpace(homeDir)
	b.extMu.Lock()
	b.homeDirOverride = cleaned
	b.extMu.Unlock()

	b.marketMu.Lock()
	svc := b.marketSvc
	b.marketMu.Unlock()
	if svc != nil {
		svc.SetHomeDir(b.resolveExternalDiscoveryHomeDir())
	}
}

// SetRescanAggregator 注册由应用层（Stage 1D）提供的全量实时指标重扫聚合函数。
func (b *Broker) SetRescanAggregator(fn func(ctx context.Context, workspaceRoot string, refreshRemote bool) (*corev1.MarketplaceLiveMetrics, []string)) {
	b.extMu.Lock()
	b.rescanAggregator = fn
	b.extMu.Unlock()
}

// SetOnExternalDecisionChanged 注册外部发现决策变更后的应用层联动刷新回调（用于刷新 Skill/MCP 与广播 ConfigChangedNotice）。
func (b *Broker) SetOnExternalDecisionChanged(fn func(ctx context.Context)) {
	b.extMu.Lock()
	b.onExternalDecisionChanged = fn
	b.extMu.Unlock()
}

// SetExternalHashVerifier 注册外部非插件能力（MCP / Skill）的实时源指纹核验钩子，供 SetExternalCapabilityDecision 防 TOCTOU 校验。
func (b *Broker) SetExternalHashVerifier(fn func(ctx context.Context, workspaceRoot, capabilityKind, originKey string) (string, bool, error)) {
	b.extMu.Lock()
	b.externalHashVerifier = fn
	b.extMu.Unlock()
}

// ResolveMarketplaceSettings 解析当前生效的应用市场设置快照（优先消费注入 provider，其次读取 ConfigManager，兜底返回全量默认策略）。
func (b *Broker) ResolveMarketplaceSettings(ctx context.Context) contracts.ResolvedMarketplaceSettings {
	b.extMu.RLock()
	fn := b.marketplaceSettingsProvider
	b.extMu.RUnlock()
	if fn != nil {
		return fn(ctx)
	}
	if b.cfg.ConfigManager != nil {
		if settings, err := b.cfg.ConfigManager.Settings(ctx); err == nil && settings != nil {
			return contracts.ResolveMarketplaceSettings(settings.Plugins)
		}
	}
	return contracts.ResolveMarketplaceSettings(nil)
}

func (b *Broker) effectiveOverrideStore() contracts.ExternalDiscoveryOverrideStore {
	b.extMu.RLock()
	store := b.overrideStore
	mem := b.memOverrides
	b.extMu.RUnlock()
	if store != nil {
		return store
	}
	return mem
}

func (b *Broker) resolveExternalDiscoveryHomeDir() string {
	b.extMu.RLock()
	override := b.homeDirOverride
	b.extMu.RUnlock()
	if override != "" {
		return override
	}
	if h := strings.TrimSpace(b.cfg.HomeDir); h != "" {
		return h
	}
	if b.cfg.ConfigManager != nil {
		if h := strings.TrimSpace(b.cfg.ConfigManager.Paths().HomeDir); h != "" {
			return h
		}
		h, _ := os.UserHomeDir()
		return h
	}
	return ""
}

// CallbackHub 返回底层 [HostCallbackHub] 实例，便于测试与外部装配排查。
func (b *Broker) CallbackHub() *HostCallbackHub {
	return b.callback
}

// GrpcSupervisor 返回底层 [GrpcSupervisor] 实例，用于运行态诊断与测试检查熔断状态。
func (b *Broker) GrpcSupervisor() *GrpcSupervisor {
	return b.grpcSup
}

// GrantManager 返回底层 [GrantManager] 实例，便于测试与外部装配核查授权修订号。
func (b *Broker) GrantManager() *GrantManager {
	return b.grants
}

// ActionApprovals 返回宿主独立的 [PluginActionApprovalBroker] 实例。
func (b *Broker) ActionApprovals() *PluginActionApprovalBroker {
	return b.approvals
}

// EventRouter 返回底层 [PluginEventRouter] 实例，供宿主通知总线桥接脱敏插件事件。
func (b *Broker) EventRouter() *PluginEventRouter {
	return b.eventRouter
}

func (b *Broker) revokePluginRuntime(workspaceRoot, pluginID string) {
	b.InvalidateActivationCache(pluginID)
	if b.eventRouter != nil {
		b.eventRouter.RevokePlugin(workspaceRoot, pluginID)
	}
	if b.callback != nil {
		b.callback.RevokePluginTokens(workspaceRoot, pluginID)
	}
	if b.wasmRT != nil {
		b.wasmRT.EvictPlugin(pluginID)
	}
	if b.approvals != nil {
		b.approvals.RevokeByPlugin(pluginID)
	}
}

func (b *Broker) withBuiltinHost(ctx context.Context, auth *PluginSessionAuth) context.Context {
	ctx = pluginsdk.WithLocale(ctx, i18n.LocaleFromContext(ctx))
	hc := newInProcessHostClient(b.callback, auth)
	if hc == nil {
		return ctx
	}
	return pluginsdk.WithCallHostClient(ctx, hc)
}

func (b *Broker) activateBuiltinLocked(ctx context.Context, dp *discoveredPlugin) {
	if dp == nil || dp.builtinEntry == nil || dp.builtinEntry.OnActivate == nil {
		return
	}
	auth := dp.sessionAuth()
	hc := newInProcessHostClient(b.callback, auth)
	callCtx := b.withBuiltinHost(ctx, auth)
	if err := dp.builtinEntry.OnActivate(callCtx, hc); err == nil {
		b.mu.Lock()
		b.activeBuiltins[dp.manifest.ID] = true
		b.mu.Unlock()
	}
}

func (b *Broker) deactivateBuiltinLocked(ctx context.Context, pluginID string) {
	b.mu.Lock()
	entry := b.builtins[pluginID]
	wasActive := b.activeBuiltins[pluginID]
	delete(b.activeBuiltins, pluginID)
	b.mu.Unlock()
	if wasActive && entry != nil && entry.OnDeactivate != nil {
		_ = entry.OnDeactivate(ctx)
	}
}

// reactivateBuiltin 在串行生命周期锁下先停用目标内置插件旧内存态，再按最新授权与全局开关门禁按需重新激活。
func (b *Broker) reactivateBuiltin(ctx context.Context, dp *discoveredPlugin, pluginsEnabled bool) {
	if dp == nil || dp.manifest == nil || dp.source != "builtin" {
		return
	}
	b.builtinLifecycleMu.Lock()
	defer b.builtinLifecycleMu.Unlock()
	b.deactivateBuiltinLocked(ctx, dp.manifest.ID)
	if pluginsEnabled && b.requireExecutable(dp) == nil {
		b.activateBuiltinLocked(ctx, dp)
	}
}

// SyncBuiltinLifecycles 按当前最新全局总开关（plugins.enabled）、disabled_plugins 与授权评估结果，
// 幂等收敛所有已注册内置插件的 OnActivate / OnDeactivate 生命周期（design/0088）。
func (b *Broker) SyncBuiltinLifecycles(ctx context.Context) {
	b.builtinLifecycleMu.Lock()
	defer b.builtinLifecycleMu.Unlock()

	pluginsEnabled, all := b.discover(ctx, "")
	if !pluginsEnabled {
		b.mu.RLock()
		activeIDs := make([]string, 0, len(b.activeBuiltins))
		for id := range b.activeBuiltins {
			activeIDs = append(activeIDs, id)
		}
		b.mu.RUnlock()
		for _, id := range activeIDs {
			b.deactivateBuiltinLocked(ctx, id)
		}
		return
	}

	for _, dp := range all {
		if dp == nil || dp.source != "builtin" || dp.builtinEntry == nil {
			continue
		}
		b.mu.RLock()
		isActive := b.activeBuiltins[dp.manifest.ID]
		b.mu.RUnlock()

		executable := b.requireExecutable(dp) == nil
		switch {
		case executable && !isActive:
			b.activateBuiltinLocked(ctx, dp)
		case !executable && isActive:
			b.deactivateBuiltinLocked(ctx, dp.manifest.ID)
		}
	}
}

// ActivateEnabledBuiltins 在守护进程完成所有内置插件注册后，为当前处于信任且启用态的内置插件触发 OnActivate 钩子。
func (b *Broker) ActivateEnabledBuiltins(ctx context.Context) {
	b.SyncBuiltinLifecycles(ctx)
}

func (b *Broker) dispatchPluginEvent(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
	if auth == nil || auth.Manifest == nil {
		return nil, errors.New("plugin auth is nil")
	}
	dp, err := b.findPlugin(ctx, auth.WorkspaceRoot, auth.PluginID)
	if err != nil {
		return nil, err
	}
	if err := b.requireExecutable(dp); err != nil {
		return nil, err
	}
	if dp.builtinServer != nil {
		// 将事件携带的 ProjectId / SessionId 绑定到本次回调作用域，保证 OnEvent 内回调并发隔离。
		evAuth := auth
		if len(req.GetEvents()) > 0 {
			first := req.GetEvents()[0]
			if first.GetProjectId() != "" || first.GetSessionId() != "" {
				evAuth = b.resolveAuthWithHint(ctx, dp, auth.WorkspaceRoot, first.GetProjectId(), first.GetSessionId())
			}
		}
		return dp.builtinServer.OnEvent(b.withBuiltinHost(ctx, evAuth), req)
	}
	switch dp.manifest.Runtime.Kind {
	case "grpc":
		client, _, err := b.grpcSup.EnsureClient(ctx, auth, dp.entrypoint)
		if err != nil {
			return nil, err
		}
		return client.OnEvent(withOutgoingPluginLocale(ctx, i18n.LocaleFromContext(ctx)), req)
	case "wasm":
		if err := b.wasmRT.Precompile(context.Background(), dp.entrypoint); err != nil {
			return nil, err
		}
		var resp pluginv1.OnEventResponse
		if err := b.wasmRT.Invoke(ctx, auth, dp.entrypoint, wasmFnOnEvent, req, &resp); err != nil {
			return nil, err
		}
		return &resp, nil
	default:
		return &pluginv1.OnEventResponse{Ok: true}, nil
	}
}

// RegisterBuiltin 注册官方内部插件（允许使用 `verdor-*` 等保留前缀），在清单校验通过后加入内置通道。
// 当未显式传入 ManifestRaw 时自动 JSON 序列化 entry.Manifest 回填，确保清单哈希精确覆盖 Builtin 声明与权限变更。
func (b *Broker) RegisterBuiltin(entry BuiltinPluginEntry) error {
	if entry.Manifest == nil || entry.Server == nil {
		return errors.New("builtin plugin requires manifest and server")
	}
	if err := ValidateManifest(entry.Manifest, true); err != nil {
		return err
	}
	cp := entry
	if len(cp.ManifestRaw) == 0 {
		if raw, err := json.Marshal(cp.Manifest); err == nil {
			cp.ManifestRaw = raw
		}
	} else {
		cp.ManifestRaw = append([]byte(nil), entry.ManifestRaw...)
	}
	b.mu.Lock()
	b.builtins[cp.Manifest.ID] = &cp
	b.mu.Unlock()
	return nil
}

// SnapshotExternalProcesses 实现 [contracts.ExternalProcessSnapshotProvider]，
// 导出全部存活外部 gRPC 插件子进程的只读 PID 列表（design/0101）。
func (b *Broker) SnapshotExternalProcesses() []contracts.ExternalManagedProcessInfo {
	if b == nil || b.grpcSup == nil {
		return nil
	}
	return b.grpcSup.SnapshotExternalProcesses()
}

// EstimatedGoroutineCount 实现 [contracts.SubsystemGoroutineCounter]，
// 估算插件子系统当前持有的活跃协程数：每个存活 gRPC 插件 3 协程（stderr + stdout + watchExit），
// 叠加监督器回收循环、事件路由器邮箱派发协程与回调中心服务协程（design/0101）。
func (b *Broker) EstimatedGoroutineCount() uint32 {
	if b == nil {
		return 0
	}
	var count uint32
	if b.grpcSup != nil {
		count++ // reapIdleLoop
		if n := b.grpcSup.LiveProcessCount(); n > 0 {
			count += uint32(n) * 3
		}
	}
	if b.eventRouter != nil {
		if n := b.eventRouter.ActiveMailboxCount(); n > 0 {
			count += uint32(n)
		}
	}
	if b.callback != nil && b.callback.IsRunning() {
		count++
	}
	return count
}

// Close 幂等关闭所有运行中的内置插件钩子、外部 gRPC 插件子进程、WASM 编译/实例缓存以及本地回调中心，
// 并聚合返回过程中产生的全部错误。
func (b *Broker) Close() error {
	var errs []error

	b.builtinLifecycleMu.Lock()
	b.mu.RLock()
	activeIDs := make([]string, 0, len(b.activeBuiltins))
	for id := range b.activeBuiltins {
		activeIDs = append(activeIDs, id)
	}
	b.mu.RUnlock()
	for _, id := range activeIDs {
		b.deactivateBuiltinLocked(context.Background(), id)
	}
	b.builtinLifecycleMu.Unlock()

	if b.eventRouter != nil {
		if err := b.eventRouter.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if b.grpcSup != nil {
		if err := b.grpcSup.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if b.wasmRT != nil {
		if err := b.wasmRT.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if b.callback != nil {
		if err := b.callback.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
