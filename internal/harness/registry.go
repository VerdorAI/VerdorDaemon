package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出注册表、构造器与调度方法
// ==============================

// Registry 管理已注册的 Harness [Driver] 适配器，结合配置指纹缓存探测结果，
// 合并守护进程 `settings.json` 中的引擎配置，并严格按指定引擎类型打开 [contracts.HarnessSession]。
type Registry struct {
	deps DriverDeps // 构造时冻结并传递给各驱动的共享运行期依赖

	mu             sync.RWMutex                       // 保护 drivers、probeCache、warmupCache 与 warmupInFlight 的读写锁
	drivers        map[corev1.HarnessKind]Driver      // 按引擎类型索引的已注册驱动表
	probeCache     map[corev1.HarnessKind]cachedProbe // 按引擎类型缓存的最新探测快照与配置指纹
	warmupCache    map[string]cachedWarmup            // 按引擎与配置指纹索引的短期预热配置项缓存
	warmupInFlight map[string]*warmupCall             // 正在进行中的预热探测单飞合并表
}

// NewRegistry 使用共享的 [DriverDeps] 与可选初始驱动列表创建 [Registry] 实例。
// 初始列表中的 nil 驱动或未指定类型（HARNESS_KIND_UNSPECIFIED）驱动会被安全忽略；
// 若传入重复的引擎类型，后者会覆盖前者并刷新对应缓存槽位。
func NewRegistry(deps DriverDeps, drivers ...Driver) *Registry {
	r := &Registry{
		deps:           deps,
		drivers:        make(map[corev1.HarnessKind]Driver, len(drivers)),
		probeCache:     make(map[corev1.HarnessKind]cachedProbe, len(drivers)),
		warmupCache:    make(map[string]cachedWarmup),
		warmupInFlight: make(map[string]*warmupCall),
	}
	for _, d := range drivers {
		r.Register(d)
	}
	return r
}

// Register 注册或替换与 `d.Kind()` 对应的执行引擎驱动，并立即清除该类型的探测缓存与预热缓存。
// 若替换了既有驱动且旧驱动实现了 [PoolInvalidatableDriver]，会在解锁后联动使其旧连接池失效。
// 当 d 为 nil 或 `d.Kind()` 为 HARNESS_KIND_UNSPECIFIED 时，本方法直接返回不产生副作用。
// 本方法可与 [Registry.ListHarnesses]、[Registry.WarmupHarness] 及 [Registry.OpenSession] 并发调用。
func (r *Registry) Register(d Driver) {
	if d == nil {
		return
	}
	kind := d.Kind()
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return
	}
	r.mu.Lock()
	prev := r.drivers[kind]
	r.drivers[kind] = d
	delete(r.probeCache, kind)
	kindPrefix := fmt.Sprintf("%d|", int32(kind))
	for k := range r.warmupCache {
		if strings.HasPrefix(k, kindPrefix) {
			delete(r.warmupCache, k)
		}
	}
	r.mu.Unlock()

	if prev != nil && prev != d {
		if inv, ok := prev.(PoolInvalidatableDriver); ok {
			inv.InvalidatePool()
		}
	}
}

// InvalidateKind 主动清除指定执行引擎类型的探测缓存与预热缓存，
// 若对应驱动实现了 [PoolInvalidatableDriver]，同步触发旧连接池失效（标记 draining，不强杀活跃会话），
// 供配置、隔离模式或模型凭据变更后即时生效而无需重启守护进程。
func (r *Registry) InvalidateKind(kind corev1.HarnessKind) {
	if r == nil || kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return
	}
	r.mu.Lock()
	drv := r.drivers[kind]
	delete(r.probeCache, kind)
	kindPrefix := fmt.Sprintf("%d|", int32(kind))
	for k := range r.warmupCache {
		if strings.HasPrefix(k, kindPrefix) {
			delete(r.warmupCache, k)
		}
	}
	r.mu.Unlock()

	if inv, ok := drv.(PoolInvalidatableDriver); ok {
		inv.InvalidatePool()
	}
}

// LivePooledProcessCount 汇总所有已注册且实现 [PoolStatsDriver] 的驱动当前存活的共享池外部 OS 进程总数。
func (r *Registry) LivePooledProcessCount() int {
	if r == nil {
		return 0
	}
	drivers := r.snapshotDriversSorted()
	total := 0
	for _, drv := range drivers {
		if statsDrv, ok := drv.(PoolStatsDriver); ok {
			total += statsDrv.LivePooledProcessCount()
		}
	}
	return total
}

// EvictIdlePooledProcesses 跨所有已注册驱动回收空置超过 idleTTL 的共享池外部进程；
// 当 forceCount > 0 时，先完成全量超时回收，再按确定性顺序额外强制回收至多 forceCount 个已无活跃逻辑会话的空桶进程。
// 返回本次实际终止回收的外部进程总数。
func (r *Registry) EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	if r == nil {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	drivers := r.snapshotDriversSorted()
	totalEvicted := 0
	if idleTTL > 0 {
		for _, drv := range drivers {
			if statsDrv, ok := drv.(PoolStatsDriver); ok {
				totalEvicted += statsDrv.EvictIdlePooledProcesses(ctx, idleTTL, 0)
			}
		}
	}
	remainingForce := forceCount
	if remainingForce > 0 {
		for _, drv := range drivers {
			if remainingForce <= 0 {
				break
			}
			if statsDrv, ok := drv.(PoolStatsDriver); ok {
				evicted := statsDrv.EvictIdlePooledProcesses(ctx, 0, remainingForce)
				totalEvicted += evicted
				remainingForce -= evicted
			}
		}
	}
	return totalEvicted
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，将外部会话或快照销毁目标路由至对应
// [corev1.HarnessKind] 的已注册驱动执行；若驱动未实现清理能力则返回 nil 保证发件箱幂等收敛。
func (r *Registry) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	if r == nil || target.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil
	}
	r.mu.RLock()
	drv := r.drivers[target.HarnessKind]
	r.mu.RUnlock()
	if drv == nil {
		return nil
	}
	if purger, ok := drv.(contracts.HarnessStoragePurger); ok {
		return purger.PurgeExternalSession(ctx, target)
	}
	return nil
}

// Close 优雅关闭所有已注册驱动内部维护的共享连接池并终止其受管外部子进程。
// 本方法支持安全重复调用，用于守护进程优雅停机或测试清理阶段杜绝子进程残留。
func (r *Registry) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	drivers := r.snapshotDriversSorted()
	var errs []error
	for _, drv := range drivers {
		if inv, ok := drv.(PoolInvalidatableDriver); ok {
			if err := inv.ClosePool(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// ListHarnesses 并发探测所有已注册驱动，并返回按 [corev1.HarnessKind] 数值升序排列的确定性信息列表。
// 当 `forceProbe` 为 false 时，若关联的 `settings.json` 引擎配置指纹未变化则直接返回深拷贝缓存；
// 当 `forceProbe` 为 true 或配置发生变更时，忽略缓存重新调用各驱动的 [Driver.Probe]。
// 若 ctx 已取消或加载全局配置失败，立即返回对应错误。
func (r *Registry) ListHarnesses(ctx context.Context, forceProbe bool) ([]*corev1.HarnessInfo, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}

	r.mu.RLock()
	kinds := make([]corev1.HarnessKind, 0, len(r.drivers))
	drivers := make([]Driver, 0, len(r.drivers))
	for k := range r.drivers {
		kinds = append(kinds, k)
	}
	sort.Slice(kinds, func(i, j int) bool { return kinds[i] < kinds[j] })
	for _, k := range kinds {
		drivers = append(drivers, r.drivers[k])
	}
	r.mu.RUnlock()

	results := make([]*corev1.HarnessInfo, len(drivers))
	var wg sync.WaitGroup
	for i, d := range drivers {
		wg.Add(1)
		go func(idx int, drv Driver) {
			defer wg.Done()
			cfgEntry := lookupHarnessConfig(settingsMap, drv.Kind())
			results[idx] = r.probeDriver(ctx, drv, cfgEntry, forceProbe)
		}(i, d)
	}
	wg.Wait()

	return results, nil
}

// OpenSession 严格按照 `opts.HarnessKind` 精确打开对应的 [contracts.HarnessSession]。
// 若请求类型未指定、驱动未注册、在 `settings.json` 中被显式禁用或探测后仍不可用，
// 将直接返回包裹 [contracts.ErrPreconditionFailed] 的错误，绝不静默降级或切换至其他可用引擎。
// 若探测缓存显示不可用，会在报错前强制重探一次，以确保新安装的工具可立即被发现。
func (r *Registry) OpenSession(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if opts.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, fmt.Errorf("%w: harness kind must be specified", contracts.ErrPreconditionFailed)
	}

	r.mu.RLock()
	drv, ok := r.drivers[opts.HarnessKind]
	r.mu.RUnlock()
	if !ok || drv == nil {
		return nil, fmt.Errorf("%w: harness %s is not registered", contracts.ErrPreconditionFailed, harnessDisplayKey(opts.HarnessKind))
	}

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}
	cfgEntry := lookupHarnessConfig(settingsMap, opts.HarnessKind)
	if cfgEntry != nil && !cfgEntry.Enabled {
		return nil, fmt.Errorf("%w: harness %s is disabled in daemon settings", contracts.ErrPreconditionFailed, harnessDisplayKey(opts.HarnessKind))
	}

	// 开启前先执行可用性探测，以清晰拒绝缺失二进制或未就绪的引擎而避免静默降级；
	// 若缓存结论为不可用，强制执行一次实时重探以立即感知新安装的可执行文件。
	info := r.probeDriver(ctx, drv, cfgEntry, false)
	if info == nil || !info.Available {
		info = r.probeDriver(ctx, drv, cfgEntry, true)
	}
	if info == nil || !info.Available {
		reason := "driver reported unavailable"
		if info != nil && strings.TrimSpace(info.UnavailableReason) != "" {
			reason = strings.TrimSpace(info.UnavailableReason)
		}
		return nil, fmt.Errorf("%w: harness %s is unavailable: %s", contracts.ErrPreconditionFailed, harnessDisplayKey(opts.HarnessKind), reason)
	}

	sess, err := drv.Open(ctx, opts, cloneHarnessConfig(cfgEntry), r.deps)
	if err != nil {
		return nil, fmt.Errorf("open harness %s: %w", harnessDisplayKey(opts.HarnessKind), err)
	}
	return sess, nil
}

// ==============================
// 导出引擎键名映射工具
// ==============================

// HarnessKindKey 返回 `kind` 在 `settings.json` 的 `harnesses` 映射中使用的规范 `snake_case` 键名。
// 对于未指定或未知的枚举值，返回空字符串与 false。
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

// ==============================
// 私有契约断言、探测缓存与深拷贝辅助
// ==============================

// 编译期确认 Registry 完整实现 contracts.HarnessProvider、contracts.HarnessWarmupProvider 与 contracts.HarnessPoolController 接口。
var (
	_ contracts.HarnessProvider       = (*Registry)(nil)
	_ contracts.HarnessWarmupProvider = (*Registry)(nil)
	_ contracts.HarnessPoolController = (*Registry)(nil)
)

func (r *Registry) snapshotDriversSorted() []Driver {
	r.mu.RLock()
	kinds := make([]corev1.HarnessKind, 0, len(r.drivers))
	for k := range r.drivers {
		kinds = append(kinds, k)
	}
	sort.Slice(kinds, func(i, j int) bool { return kinds[i] < kinds[j] })
	drivers := make([]Driver, 0, len(kinds))
	for _, k := range kinds {
		if drv := r.drivers[k]; drv != nil {
			drivers = append(drivers, drv)
		}
	}
	r.mu.RUnlock()
	return drivers
}

const defaultWarmupCacheTTL = 5 * time.Minute

type cachedProbe struct {
	configFingerprint string              // 生成该缓存结果时对应的配置条目指纹
	info              *corev1.HarnessInfo // 已归一化的探测快照深拷贝
}

type cachedWarmup struct {
	result    *contracts.WarmupResult // 深拷贝预热结果
	expiresAt time.Time               // 缓存过期时间
}

type warmupCall struct {
	done   chan struct{}
	result *contracts.WarmupResult
	err    error
}

// WarmupHarness 对指定引擎触发并发单飞、无副作用的建会前预热探测，获取实时模型列表、Effort 与模式配置项。
//
// 当 forceRefresh 为 false 且相同引擎与配置指纹存在未过期的成功缓存时直接返回深拷贝；
// 多个并发请求命中同一键时会合并为单次底层探测，避免重复拉起子进程。
func (r *Registry) WarmupHarness(
	ctx context.Context,
	kind corev1.HarnessKind,
	opts map[string]string,
	forceRefresh bool,
) (*contracts.WarmupResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, fmt.Errorf("%w: harness kind must be specified", contracts.ErrInvalidArgument)
	}

	r.mu.RLock()
	drv, ok := r.drivers[kind]
	r.mu.RUnlock()
	if !ok || drv == nil {
		return &contracts.WarmupResult{
			HarnessKind:  kind,
			Ready:        false,
			ErrorMessage: fmt.Sprintf("harness %s is not registered", harnessDisplayKey(kind)),
		}, nil
	}

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}
	cfgEntry := lookupHarnessConfig(settingsMap, kind)
	if cfgEntry != nil && !cfgEntry.Enabled {
		return &contracts.WarmupResult{
			HarnessKind:  kind,
			Ready:        false,
			ErrorMessage: fmt.Sprintf("harness %s is disabled in daemon settings", harnessDisplayKey(kind)),
		}, nil
	}

	info := r.probeDriver(ctx, drv, cfgEntry, false)
	if info == nil || !info.Available {
		info = r.probeDriver(ctx, drv, cfgEntry, true)
	}
	if info == nil || !info.Available {
		reason := "harness binary or runtime is unavailable"
		if info != nil && strings.TrimSpace(info.UnavailableReason) != "" {
			reason = strings.TrimSpace(info.UnavailableReason)
		}
		return &contracts.WarmupResult{
			HarnessKind:  kind,
			Ready:        false,
			ErrorMessage: reason,
		}, nil
	}

	warmupDrv, supportsWarmup := drv.(WarmupDriver)
	if !supportsWarmup {
		return &contracts.WarmupResult{
			HarnessKind: kind,
			Ready:       true,
		}, nil
	}

	cacheKey := buildWarmupCacheKey(kind, cfgEntry, opts)
	now := time.Now()

	r.mu.Lock()
	if !forceRefresh {
		if cached, exists := r.warmupCache[cacheKey]; exists && cached.result != nil && now.Before(cached.expiresAt) {
			cp := cloneWarmupResult(cached.result)
			cp.FromCache = true
			r.mu.Unlock()
			return cp, nil
		}
	}
	if inflight, exists := r.warmupInFlight[cacheKey]; exists {
		r.mu.Unlock()
		select {
		case <-inflight.done:
			if inflight.err != nil {
				return nil, inflight.err
			}
			cp := cloneWarmupResult(inflight.result)
			cp.FromCache = true
			return cp, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	call := &warmupCall{done: make(chan struct{})}
	r.warmupInFlight[cacheKey] = call
	r.mu.Unlock()

	var clonedOpts map[string]string
	if len(opts) > 0 {
		clonedOpts = make(map[string]string, len(opts))
		for k, v := range opts {
			clonedOpts[k] = v
		}
	}

	// 使用独立背景超时执行底层单飞预热，避免首个调用方提前取消导致所有并发合并调用方一并失败。
	runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	go func() {
		defer cancel()
		res, runErr := warmupDrv.Warmup(runCtx, cloneHarnessConfig(cfgEntry), clonedOpts, r.deps)
		if runErr == nil && res == nil {
			res = &contracts.WarmupResult{
				HarnessKind: kind,
				Ready:       true,
			}
		}
		if res != nil && res.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			res.HarnessKind = kind
		}

		r.mu.Lock()
		call.result = cloneWarmupResult(res)
		call.err = runErr
		delete(r.warmupInFlight, cacheKey)
		if runErr == nil && res != nil && res.Ready && !res.AuthRequired && len(res.ConfigOptions) > 0 {
			r.warmupCache[cacheKey] = cachedWarmup{
				result:    cloneWarmupResult(res),
				expiresAt: time.Now().Add(defaultWarmupCacheTTL),
			}
		}
		close(call.done)
		r.mu.Unlock()
	}()

	select {
	case <-call.done:
		if call.err != nil {
			return nil, call.err
		}
		return cloneWarmupResult(call.result), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func buildWarmupCacheKey(kind corev1.HarnessKind, cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	optsJSON := ""
	if len(opts) > 0 {
		if b, err := json.Marshal(opts); err == nil {
			optsJSON = string(b)
		}
	}
	return fmt.Sprintf("%d|%s|%s", int32(kind), fingerprintHarnessConfig(cfg), optsJSON)
}

func cloneWarmupResult(res *contracts.WarmupResult) *contracts.WarmupResult {
	if res == nil {
		return nil
	}
	return &contracts.WarmupResult{
		HarnessKind:   res.HarnessKind,
		Ready:         res.Ready,
		AuthRequired:  res.AuthRequired,
		ErrorMessage:  res.ErrorMessage,
		ConfigOptions: contracts.CloneSessionConfigOptions(res.ConfigOptions),
		FromCache:     res.FromCache,
	}
}

func (r *Registry) probeDriver(ctx context.Context, drv Driver, cfgEntry *contracts.HarnessConfigEntry, forceProbe bool) *corev1.HarnessInfo {
	kind := drv.Kind()
	fp := fingerprintHarnessConfig(cfgEntry)

	if !forceProbe {
		r.mu.RLock()
		cached, ok := r.probeCache[kind]
		r.mu.RUnlock()
		if ok && cached.configFingerprint == fp && cached.info != nil {
			return cloneHarnessInfo(cached.info)
		}
	}

	info := drv.Probe(ctx, cloneHarnessConfig(cfgEntry))
	if info == nil {
		info = &corev1.HarnessInfo{
			Kind:              kind,
			Id:                harnessDisplayKey(kind),
			DisplayName:       harnessDisplayKey(kind),
			Available:         false,
			UnavailableReason: "driver returned empty probe result",
		}
	}
	if info.Kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		info.Kind = kind
	}
	if info.Id == "" {
		info.Id = harnessDisplayKey(kind)
	}
	if info.Capabilities == nil {
		info.Capabilities = &corev1.HarnessCapabilities{}
	}

	// 在注册表层强制执行显式配置禁用策略，防止单个驱动在 settings.json 禁用时误报可用。
	if cfgEntry != nil && !cfgEntry.Enabled {
		info.Available = false
		if strings.TrimSpace(info.UnavailableReason) == "" {
			info.UnavailableReason = "disabled in daemon settings"
		}
	}
	if !info.Available && strings.TrimSpace(info.UnavailableReason) == "" {
		info.UnavailableReason = "harness binary or runtime is unavailable"
	}

	r.mu.Lock()
	r.probeCache[kind] = cachedProbe{
		configFingerprint: fp,
		info:              cloneHarnessInfo(info),
	}
	r.mu.Unlock()

	return cloneHarnessInfo(info)
}

func (r *Registry) loadHarnessConfigs(ctx context.Context) (map[string]contracts.HarnessConfigEntry, error) {
	if r.deps.Config == nil {
		return nil, nil
	}
	settings, err := r.deps.Config.Settings(ctx)
	if err != nil {
		return nil, fmt.Errorf("harness registry: load settings: %w", err)
	}
	if settings == nil || len(settings.Harnesses) == 0 {
		return nil, nil
	}
	return settings.Harnesses, nil
}

func harnessDisplayKey(kind corev1.HarnessKind) string {
	if key, ok := HarnessKindKey(kind); ok {
		return key
	}
	return kind.String()
}

func lookupHarnessConfig(m map[string]contracts.HarnessConfigEntry, kind corev1.HarnessKind) *contracts.HarnessConfigEntry {
	if len(m) == 0 {
		return nil
	}
	key, ok := HarnessKindKey(kind)
	if !ok {
		return nil
	}
	if entry, exists := m[key]; exists {
		return cloneHarnessConfig(&entry)
	}
	for rawKey, entry := range m {
		if strings.EqualFold(strings.TrimSpace(rawKey), key) {
			return cloneHarnessConfig(&entry)
		}
	}
	return nil
}

func cloneHarnessConfig(entry *contracts.HarnessConfigEntry) *contracts.HarnessConfigEntry {
	if entry == nil {
		return nil
	}
	cp := *entry
	if len(entry.Options) > 0 {
		cp.Options = make(map[string]string, len(entry.Options))
		for k, v := range entry.Options {
			cp.Options[k] = v
		}
	}
	return &cp
}

func cloneHarnessInfo(info *corev1.HarnessInfo) *corev1.HarnessInfo {
	if info == nil {
		return nil
	}
	return proto.Clone(info).(*corev1.HarnessInfo)
}

func fingerprintHarnessConfig(entry *contracts.HarnessConfigEntry) string {
	if entry == nil {
		return "<nil>"
	}
	b, err := json.Marshal(entry)
	if err != nil {
		return fmt.Sprintf("%v|%s|%s|%v", entry.Enabled, entry.BinaryPath, entry.DefaultPermissionMode, entry.InjectVerdorAPI)
	}
	return string(b)
}
