package harness

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

// ==============================
// 导出策略契约、选择器与多策略路由驱动
// ==============================

// TransportStrategy 抽象同一执行引擎薄封装内部的一种具体通信或协议引入策略
// （如 "acp"、"rpc"、"stream-json"、"http-sse" 或 "plain-text"）。
//
// 实现方只需聚焦单一协议的探测与会话建连逻辑，并可按需同时实现 [WarmupStrategy]、
// [PoolInvalidatableDriver]、[PoolStatsDriver]、[ProviderIDDriver]、[CatalogOrderDriver] 与
// [CatalogMetadataStrategy]，由 [StrategyDriver] 统一向 [Registry] 透传。
type TransportStrategy interface {
	// Name 返回当前策略的规范小写标识（如 "acp"、"rpc"），用于配置路由与 HarnessInfo.Protocol 上报。
	Name() string

	// Probe 探测当前策略在宿主机与配置下的可用性、版本及真实能力位图。
	Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo

	// Open 按当前策略启动或复用底层运行时并返回可用的 [contracts.HarnessSession]。
	Open(ctx context.Context, opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry, deps DriverDeps) (contracts.HarnessSession, error)
}

// CatalogMetadata 描述执行引擎策略在精选目录中的展示元信息，
// 供 [StrategyDriver.Probe] 在配置禁用或未知策略降级分支补齐前端目录卡片所需字段。
type CatalogMetadata struct {
	DisplayName string                    // 面向用户的可读展示名称（如 "Claude Code"、"Codex"）
	Group       corev1.HarnessGroup       // 目录分组（原生 / 国际 / 国内 / 开源 / 自定义）
	Tier        corev1.HarnessCatalogTier // 目录推荐层级（featured / curated）
	IconKey     string                    // 图标资源键名（如 "claude-code"、"codex"）
	InstallHint string                    // 未安装时的官方安装引导命令
	HomepageURL string                    // 引擎官方主页或文档地址
}

// CatalogMetadataStrategy 为策略提供可选的目录展示元信息声明接口。
type CatalogMetadataStrategy interface {
	// CatalogMetadata 返回该策略所属执行引擎的稳定目录展示元数据。
	CatalogMetadata() CatalogMetadata
}

// WarmupStrategy 为支持建会前无副作用探测动态配置项的 [TransportStrategy] 提供可选扩展接口。
type WarmupStrategy interface {
	// Warmup 在隔离环境中轻量探测当前策略可用的模型、思考深度与运行模式配置项。
	Warmup(ctx context.Context, cfg *contracts.HarnessConfigEntry, opts map[string]string, deps DriverDeps) (*contracts.WarmupResult, error)
}

// StrategySelector 根据会话级选项、全局引擎配置与默认策略名，确定本次应路由的目标协议策略标识。
type StrategySelector func(opts map[string]string, cfg *contracts.HarnessConfigEntry, defaultStrategy string) string

// DefaultProtocolSelector 按确定性优先级解析目标协议策略标识：
// 会话级 `opts["protocol"]` → `opts["transport"]` → 全局配置 `cfg.Options["protocol"]` → `cfg.Options["transport"]` → `defaultStrategy`。
// 返回值已执行去空白与小写归一化。
func DefaultProtocolSelector(opts map[string]string, cfg *contracts.HarnessConfigEntry, defaultStrategy string) string {
	candidates := []string{
		opts["protocol"],
		opts["transport"],
	}
	if cfg != nil {
		candidates = append(candidates,
			cfg.Options["protocol"],
			cfg.Options["transport"],
		)
	}
	candidates = append(candidates, defaultStrategy)

	for _, c := range candidates {
		if norm := normalizeStrategyName(c); norm != "" {
			return norm
		}
	}
	return ""
}

// StrategyDriver 将多个 [TransportStrategy] 组合为单一标准 [Driver]，
// 在守护进程内部按显式配置或会话选项路由至不同协议引入策略，而无需上层感知底层协议差异。
//
// 本驱动完整实现 [WarmupDriver]、[PoolInvalidatableDriver] 与 [PoolStatsDriver]：
//   - [StrategyDriver.Open] 直接原样返回底层策略创建的 [contracts.HarnessSession]，不引入破坏类型断言的二次包装层；
//   - 连接池失效、空置淘汰与优雅停机均跨内部全部池化子策略广播执行，防止运行期切换协议后遗留孤儿池进程；
//   - 当指定未知策略或目标策略不可用时显式报错，绝不静默降级至默认策略或其他引擎。
type StrategyDriver struct {
	kind            corev1.HarnessKind           // 对外声明的唯一执行引擎枚举标识
	defaultStrategy string                       // 未显式配置协议时的默认策略名
	selector        StrategySelector             // 策略选择函数（默认 DefaultProtocolSelector）
	strategies      map[string]TransportStrategy // 按规范小写策略名索引的已挂载策略表
	strategyKeys    []string                     // 按字典序排序的策略名切片，确保遍历与诊断输出确定性
}

// NewStrategyDriver 构造绑定到指定 kind 的多策略路由驱动 [StrategyDriver]。
//
// 传入的 nil 策略或空名称策略会被安全忽略；同名策略后者覆盖前者。
// 若 selector 为 nil，默认使用 [DefaultProtocolSelector]；若 defaultStrategy 为空且存在已注册策略，
// 将选取按字典序排列的首个策略名作为缺省策略。
func NewStrategyDriver(
	kind corev1.HarnessKind,
	defaultStrategy string,
	selector StrategySelector,
	strategies ...TransportStrategy,
) *StrategyDriver {
	if selector == nil {
		selector = DefaultProtocolSelector
	}
	table := make(map[string]TransportStrategy, len(strategies))
	for _, strat := range strategies {
		if strat == nil {
			continue
		}
		key := normalizeStrategyName(strat.Name())
		if key == "" {
			continue
		}
		table[key] = strat
	}
	keys := make([]string, 0, len(table))
	for k := range table {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	defKey := normalizeStrategyName(defaultStrategy)
	if defKey == "" && len(keys) > 0 {
		defKey = keys[0]
	}

	return &StrategyDriver{
		kind:            kind,
		defaultStrategy: defKey,
		selector:        selector,
		strategies:      table,
		strategyKeys:    keys,
	}
}

// Kind 返回当前多策略驱动负责管理的 [corev1.HarnessKind]。
func (d *StrategyDriver) Kind() corev1.HarnessKind {
	if d == nil {
		return corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED
	}
	return d.kind
}

// ProviderID 实现 [ProviderIDDriver]，优先委派默认或已注册的 [ProviderIDDriver] 子策略，
// 未实现时回退至 [contracts.ProviderIDForHarnessKind](d.kind)，确保对外绝不泄漏 "claude_code" 等内部键名。
func (d *StrategyDriver) ProviderID() string {
	if d == nil {
		return ""
	}
	if defStrat := d.strategies[d.defaultStrategy]; defStrat != nil {
		if pidDrv, ok := defStrat.(ProviderIDDriver); ok {
			if pid := contracts.NormalizeProviderID(pidDrv.ProviderID()); pid != "" {
				return pid
			}
		}
	}
	for _, key := range d.strategyKeys {
		if pidDrv, ok := d.strategies[key].(ProviderIDDriver); ok {
			if pid := contracts.NormalizeProviderID(pidDrv.ProviderID()); pid != "" {
				return pid
			}
		}
	}
	return contracts.ProviderIDForHarnessKind(d.kind)
}

// CatalogOrder 实现 [CatalogOrderDriver]，优先委派默认或已注册的 [CatalogOrderDriver] 子策略；
// 若无子策略声明顺位，则返回基于引擎枚举的确定性低优先级顺位以免抢占显式置顶目录项。
func (d *StrategyDriver) CatalogOrder() int {
	if d == nil {
		return 0
	}
	if defStrat := d.strategies[d.defaultStrategy]; defStrat != nil {
		if ord, ok := defStrat.(CatalogOrderDriver); ok {
			return ord.CatalogOrder()
		}
	}
	for _, key := range d.strategyKeys {
		if ord, ok := d.strategies[key].(CatalogOrderDriver); ok {
			return ord.CatalogOrder()
		}
	}
	return 1000 + int(d.kind)*10
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，将外部会话销毁请求路由至
// 当前驱动内部实现清理能力的具体策略适配器执行；若无策略实现则返回 nil 保证幂等。
func (d *StrategyDriver) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	if d == nil {
		return nil
	}
	for _, key := range d.strategyKeys {
		strat := d.strategies[key]
		if purger, ok := strat.(contracts.HarnessStoragePurger); ok {
			if err := purger.PurgeExternalSession(ctx, target); err != nil {
				return err
			}
			return nil
		}
	}
	return contracts.ErrUnsupported
}

// ProbeQuota 实现 [QuotaProbeDriver]，优先委派当前生效策略（或默认/首个实现 [QuotaProbeDriver] 的子策略）
// 读取上游订阅剩余额度（design/0056 §三.3、design/0066）；当所有子策略均未实现时返回 [contracts.ErrQuotaUnsupported]。
func (d *StrategyDriver) ProbeQuota(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	deps DriverDeps,
) (*corev1.ProviderQuotaSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if d == nil {
		return nil, contracts.ErrQuotaUnsupported
	}
	selectedKey := d.selectKey(nil, cfg)
	if strat := d.strategies[selectedKey]; strat != nil {
		if prober, ok := strat.(QuotaProbeDriver); ok {
			return prober.ProbeQuota(ctx, cfg, deps)
		}
	}
	if defStrat := d.strategies[d.defaultStrategy]; defStrat != nil {
		if prober, ok := defStrat.(QuotaProbeDriver); ok {
			return prober.ProbeQuota(ctx, cfg, deps)
		}
	}
	for _, key := range d.strategyKeys {
		if prober, ok := d.strategies[key].(QuotaProbeDriver); ok {
			return prober.ProbeQuota(ctx, cfg, deps)
		}
	}
	return nil, contracts.ErrQuotaUnsupported
}

// StrategyNames 返回当前驱动内部已注册的全部策略名称副本（按字典序升序排列）。
func (d *StrategyDriver) StrategyNames() []string {
	if d == nil || len(d.strategyKeys) == 0 {
		return nil
	}
	return append([]string(nil), d.strategyKeys...)
}

// SetNetworkProxy 向内部所有实现动态代理注入的子策略广播守护进程统一网络代理管理器（design/0089）。
func (d *StrategyDriver) SetNetworkProxy(mgr *netproxy.Manager) {
	if d == nil {
		return
	}
	for _, key := range d.strategyKeys {
		if cfgable, ok := d.strategies[key].(interface{ SetNetworkProxy(*netproxy.Manager) }); ok {
			cfgable.SetNetworkProxy(mgr)
		}
	}
}

// Probe 按全局配置 cfg 选出当前生效策略并委派探测，诚实上报协议名、可用性与真实能力位图。
// 当配置的策略名未注册或驱动在配置中显式禁用时，直接返回 `Available = false` 及明确诊断原因，
// 并保持规范 `Id`（由 [ProviderIDDriver] / [contracts.ProviderIDForHarnessKind] 解析）与目录元数据完整。
func (d *StrategyDriver) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	if d == nil {
		return nil
	}
	canonicalID := d.canonicalID()
	selectedKey := d.selectKey(nil, cfg)
	strat, ok := d.strategies[selectedKey]
	if !ok {
		info := &corev1.HarnessInfo{
			Kind:              d.kind,
			Id:                canonicalID,
			Protocol:          selectedKey,
			Available:         false,
			UnavailableReason: d.unknownStrategyReason(selectedKey),
			Capabilities:      &corev1.HarnessCapabilities{},
		}
		d.applyCatalogMetadata(info, d.strategies[d.defaultStrategy], canonicalID)
		return info
	}

	if cfg != nil && !cfg.Enabled {
		info := &corev1.HarnessInfo{
			Kind:              d.kind,
			Id:                canonicalID,
			Protocol:          normalizeStrategyName(strat.Name()),
			Available:         false,
			InstallState:      corev1.HarnessInstallState_HARNESS_INSTALL_STATE_DISABLED,
			UnavailableReason: "disabled in daemon settings",
			Capabilities:      &corev1.HarnessCapabilities{},
		}
		d.applyCatalogMetadata(info, strat, canonicalID)
		return info
	}

	info := cloneHarnessInfo(strat.Probe(ctx, cfg))
	if info == nil {
		info = &corev1.HarnessInfo{
			Kind:              d.kind,
			Id:                canonicalID,
			Available:         false,
			UnavailableReason: fmt.Sprintf("strategy %q returned empty probe result", selectedKey),
			Capabilities:      &corev1.HarnessCapabilities{},
		}
	}
	if info.Kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		info.Kind = d.kind
	}
	if strings.TrimSpace(info.Id) == "" {
		info.Id = canonicalID
	}
	if strings.TrimSpace(info.Protocol) == "" {
		info.Protocol = normalizeStrategyName(strat.Name())
	}
	if info.Capabilities == nil {
		info.Capabilities = &corev1.HarnessCapabilities{}
	}
	d.applyCatalogMetadata(info, strat, canonicalID)
	return info
}

// Open 按会话选项 opts 与全局配置 cfg 精确路由至目标 [TransportStrategy] 并打开会话。
//
// 当会话级 `opts.HarnessOptions` 覆盖了不同于全局配置的策略时，会在打开前额外核验目标策略的可用性；
// 未知策略返回包裹 [contracts.ErrInvalidArgument] 的错误，禁用或不可用返回包裹 [contracts.ErrPreconditionFailed] 的错误，
// 绝不静默降级至其他策略。打开成功后直接原样返回子策略的 [contracts.HarnessSession]，保留其全部可选能力接口。
func (d *StrategyDriver) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps DriverDeps,
) (contracts.HarnessSession, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if d == nil {
		return nil, fmt.Errorf("%w: strategy driver is nil", contracts.ErrPreconditionFailed)
	}
	if cfg != nil && !cfg.Enabled {
		return nil, fmt.Errorf("%w: harness %s is disabled in daemon settings", contracts.ErrPreconditionFailed, d.canonicalID())
	}

	activeKey := d.selectKey(opts.HarnessOptions, cfg)
	strat, ok := d.strategies[activeKey]
	if !ok {
		return nil, fmt.Errorf("%w: %s", contracts.ErrInvalidArgument, d.unknownStrategyReason(activeKey))
	}

	// 若会话级选项覆盖了非全局默认策略，Registry 前置探活的是 cfg 默认策略，
	// 因此此处对目标策略执行显式可用性核验，防止目标策略缺失时冒进启动或暗中回退。
	cfgKey := d.selectKey(nil, cfg)
	if activeKey != cfgKey {
		pInfo := strat.Probe(ctx, cfg)
		if pInfo == nil || !pInfo.Available {
			reason := "strategy reported unavailable"
			if pInfo != nil && strings.TrimSpace(pInfo.UnavailableReason) != "" {
				reason = strings.TrimSpace(pInfo.UnavailableReason)
			}
			return nil, fmt.Errorf("%w: protocol strategy %q is unavailable: %s", contracts.ErrPreconditionFailed, activeKey, reason)
		}
	}

	return strat.Open(ctx, opts, cfg, deps)
}

// Warmup 按 opts 与 cfg 选出目标策略并在其实现 [WarmupStrategy] 时执行无副作用建会前预热探测。
// 若目标策略未注册、配置禁用或覆盖策略不可用，返回 `Ready: false` 与明确诊断消息；
// 若目标策略可用但未实现 [WarmupStrategy]，返回 `Ready: true` 且空配置项列表。
func (d *StrategyDriver) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps DriverDeps,
) (*contracts.WarmupResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if d == nil {
		return &contracts.WarmupResult{
			Ready:        false,
			ErrorMessage: "strategy driver is nil",
		}, nil
	}
	if cfg != nil && !cfg.Enabled {
		return &contracts.WarmupResult{
			HarnessKind:  d.kind,
			ProviderID:   d.canonicalID(),
			Ready:        false,
			ErrorMessage: fmt.Sprintf("harness %s is disabled in daemon settings", d.canonicalID()),
		}, nil
	}

	activeKey := d.selectKey(opts, cfg)
	strat, ok := d.strategies[activeKey]
	if !ok {
		return &contracts.WarmupResult{
			HarnessKind:  d.kind,
			Ready:        false,
			ErrorMessage: d.unknownStrategyReason(activeKey),
		}, nil
	}

	cfgKey := d.selectKey(nil, cfg)
	if activeKey != cfgKey {
		pInfo := strat.Probe(ctx, cfg)
		if pInfo == nil || !pInfo.Available {
			reason := "strategy reported unavailable"
			if pInfo != nil && strings.TrimSpace(pInfo.UnavailableReason) != "" {
				reason = strings.TrimSpace(pInfo.UnavailableReason)
			}
			return &contracts.WarmupResult{
				HarnessKind:  d.kind,
				Ready:        false,
				ErrorMessage: fmt.Sprintf("protocol strategy %q is unavailable: %s", activeKey, reason),
			}, nil
		}
	}

	ws, supportsWarmup := strat.(WarmupStrategy)
	if !supportsWarmup {
		return &contracts.WarmupResult{
			HarnessKind: d.kind,
			Ready:       true,
		}, nil
	}
	res, err := ws.Warmup(ctx, cfg, opts, deps)
	if err != nil {
		return nil, err
	}
	if res == nil {
		return &contracts.WarmupResult{
			HarnessKind: d.kind,
			Ready:       true,
		}, nil
	}
	if res.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		res.HarnessKind = d.kind
	}
	return res, nil
}

// InvalidatePool 按确定性顺序向内部全部实现了 [PoolInvalidatableDriver] 的子策略广播池失效指令，
// 确保即使在运行期切换了默认协议，旧协议策略的连接池也能及时标记 draining 并排空。
func (d *StrategyDriver) InvalidatePool() {
	if d == nil {
		return
	}
	for _, key := range d.strategyKeys {
		if inv, ok := d.strategies[key].(PoolInvalidatableDriver); ok {
			inv.InvalidatePool()
		}
	}
}

// ClosePool 按确定性顺序优雅关闭内部全部池化子策略的连接池并汇总全部错误。
func (d *StrategyDriver) ClosePool(ctx context.Context) error {
	if d == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	for _, key := range d.strategyKeys {
		if inv, ok := d.strategies[key].(PoolInvalidatableDriver); ok {
			if err := inv.ClosePool(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// LivePooledProcessCount 汇总内部全部实现了 [PoolStatsDriver] 的子策略当前存活的外部 OS 进程总数。
func (d *StrategyDriver) LivePooledProcessCount() int {
	if d == nil {
		return 0
	}
	total := 0
	for _, key := range d.strategyKeys {
		if stats, ok := d.strategies[key].(PoolStatsDriver); ok {
			total += stats.LivePooledProcessCount()
		}
	}
	return total
}

// EvictIdlePooledProcesses 跨内部全部池化子策略回收空置超过 idleTTL 的进程，
// 并在 forceCount > 0 时按策略名字典序额外强制回收至多 forceCount 个空桶进程。
func (d *StrategyDriver) EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	if d == nil {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	totalEvicted := 0
	if idleTTL > 0 {
		for _, key := range d.strategyKeys {
			if stats, ok := d.strategies[key].(PoolStatsDriver); ok {
				totalEvicted += stats.EvictIdlePooledProcesses(ctx, idleTTL, 0)
			}
		}
	}
	remaining := forceCount
	if remaining > 0 {
		for _, key := range d.strategyKeys {
			if remaining <= 0 {
				break
			}
			if stats, ok := d.strategies[key].(PoolStatsDriver); ok {
				evicted := stats.EvictIdlePooledProcesses(ctx, 0, remaining)
				totalEvicted += evicted
				remaining -= evicted
			}
		}
	}
	return totalEvicted
}

// InspectAndReclaimPooledFDs 跨内部实现了 [PoolHealthDriver] 的池化子策略巡检外部进程 FD 水位。
func (d *StrategyDriver) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	if d == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var out []contracts.PooledProcessFDStatus
	for _, key := range d.strategyKeys {
		if health, ok := d.strategies[key].(PoolHealthDriver); ok {
			out = append(out, health.InspectAndReclaimPooledFDs(ctx, softMaxFDs)...)
		}
	}
	return out
}

// ForceClosePooledProcess 跨内部实现了 [PoolHealthDriver] 的池化子策略强制终止失控进程。
func (d *StrategyDriver) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	if d == nil || strings.TrimSpace(processKey) == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for _, key := range d.strategyKeys {
		if health, ok := d.strategies[key].(PoolHealthDriver); ok {
			if health.ForceClosePooledProcess(ctx, processKey) {
				return true
			}
		}
	}
	return false
}

// ForceCloseIsolatedTempCloneBucket 实现 [contracts.TempCloneBucketCloser]，
// 按确定性顺序向内部所有实现该接口的子策略转发独立 temp_clone 隔离桶强关请求并汇总错误（design/0105）。
func (d *StrategyDriver) ForceCloseIsolatedTempCloneBucket(ctx context.Context, projectID string) error {
	if d == nil || strings.TrimSpace(projectID) == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var errs []error
	for _, key := range d.strategyKeys {
		if closer, ok := d.strategies[key].(contracts.TempCloneBucketCloser); ok {
			if err := closer.ForceCloseIsolatedTempCloneBucket(ctx, projectID); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// SnapshotLiveHarnessPools 实现 [contracts.HarnessRuntimeSnapshotProvider]，
// 按确定性顺序汇总内部全部池化子策略当前存活的复用连接快照（design/0101）。
func (d *StrategyDriver) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	if d == nil {
		return nil
	}
	var out []contracts.PooledHarnessSnapshot
	for _, key := range d.strategyKeys {
		if prov, ok := d.strategies[key].(contracts.HarnessRuntimeSnapshotProvider); ok {
			out = append(out, prov.SnapshotLiveHarnessPools()...)
		}
	}
	return out
}

// ==============================
// 私有接口断言与策略名归一化辅助
// ==============================

var (
	_ Driver                                   = (*StrategyDriver)(nil)
	_ ProviderIDDriver                         = (*StrategyDriver)(nil)
	_ CatalogOrderDriver                       = (*StrategyDriver)(nil)
	_ WarmupDriver                             = (*StrategyDriver)(nil)
	_ PoolInvalidatableDriver                  = (*StrategyDriver)(nil)
	_ PoolStatsDriver                          = (*StrategyDriver)(nil)
	_ PoolHealthDriver                         = (*StrategyDriver)(nil)
	_ QuotaProbeDriver                         = (*StrategyDriver)(nil)
	_ contracts.HarnessRuntimeSnapshotProvider = (*StrategyDriver)(nil)
	_ contracts.TempCloneBucketCloser          = (*StrategyDriver)(nil)
)

func (d *StrategyDriver) canonicalID() string {
	if pid := d.ProviderID(); pid != "" {
		return pid
	}
	return harnessDisplayKey(d.kind)
}

func (d *StrategyDriver) applyCatalogMetadata(info *corev1.HarnessInfo, strat TransportStrategy, canonicalID string) {
	if info == nil {
		return
	}
	var meta CatalogMetadata
	if strat != nil {
		if metaStrat, ok := strat.(CatalogMetadataStrategy); ok {
			meta = metaStrat.CatalogMetadata()
		}
	}
	if meta.DisplayName == "" {
		switch d.kind {
		case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
			meta.DisplayName = "Claude Code"
		case corev1.HarnessKind_HARNESS_KIND_CODEX:
			meta.DisplayName = "Codex"
		case corev1.HarnessKind_HARNESS_KIND_PI:
			meta.DisplayName = "Pi Coding Agent"
		case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
			meta.DisplayName = "Antigravity"
		case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
			meta.DisplayName = "Bamboo"
		}
	}
	if meta.Group == corev1.HarnessGroup_HARNESS_GROUP_UNSPECIFIED {
		switch d.kind {
		case corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			corev1.HarnessKind_HARNESS_KIND_PI,
			corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			corev1.HarnessKind_HARNESS_KIND_CODEX:
			meta.Group = corev1.HarnessGroup_HARNESS_GROUP_NATIVE
		}
	}
	if meta.Tier == corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_UNSPECIFIED {
		switch d.kind {
		case corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			corev1.HarnessKind_HARNESS_KIND_PI,
			corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			corev1.HarnessKind_HARNESS_KIND_CODEX,
			corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
			meta.Tier = corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED
		}
	}
	if meta.IconKey == "" {
		meta.IconKey = canonicalID
	}

	if strings.TrimSpace(info.DisplayName) == "" {
		if meta.DisplayName != "" {
			info.DisplayName = meta.DisplayName
		} else {
			info.DisplayName = canonicalID
		}
	}
	if info.Group == corev1.HarnessGroup_HARNESS_GROUP_UNSPECIFIED && meta.Group != corev1.HarnessGroup_HARNESS_GROUP_UNSPECIFIED {
		info.Group = meta.Group
	}
	if info.Tier == corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_UNSPECIFIED && meta.Tier != corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_UNSPECIFIED {
		info.Tier = meta.Tier
	}
	if strings.TrimSpace(info.IconKey) == "" && strings.TrimSpace(meta.IconKey) != "" {
		info.IconKey = strings.TrimSpace(meta.IconKey)
	}
	if strings.TrimSpace(info.InstallHint) == "" && strings.TrimSpace(meta.InstallHint) != "" {
		info.InstallHint = strings.TrimSpace(meta.InstallHint)
	}
	if strings.TrimSpace(info.HomepageUrl) == "" && strings.TrimSpace(meta.HomepageURL) != "" {
		info.HomepageUrl = strings.TrimSpace(meta.HomepageURL)
	}
}

func (d *StrategyDriver) selectKey(opts map[string]string, cfg *contracts.HarnessConfigEntry) string {
	sel := d.selector
	if sel == nil {
		sel = DefaultProtocolSelector
	}
	return normalizeStrategyName(sel(opts, cfg, d.defaultStrategy))
}

func (d *StrategyDriver) unknownStrategyReason(selectedKey string) string {
	id := d.canonicalID()
	if len(d.strategyKeys) == 0 {
		return fmt.Sprintf("no transport strategies registered for harness %s", id)
	}
	if selectedKey == "" {
		return fmt.Sprintf("no protocol strategy selected for harness %s (supported: %s)", id, strings.Join(d.strategyKeys, ", "))
	}
	return fmt.Sprintf("unsupported protocol strategy %q for harness %s (supported: %s)", selectedKey, id, strings.Join(d.strategyKeys, ", "))
}

func normalizeStrategyName(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}
