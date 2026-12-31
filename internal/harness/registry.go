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
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 导出注册表、构造器与调度方法
// ==============================

const maxConcurrentProbeWorkers = 6 // 强制探测时的有界并发上限，防止 25+ 外部子进程并发风暴

// Registry 管理已注册的 Harness [Driver] 适配器，以全局唯一 `provider_id` 为主键（兼容存量 HarnessKind 路由），
// 结合配置指纹缓存探测结果，合并守护进程 `settings.json` 中的引擎配置，并严格按目标引擎打开 [contracts.HarnessSession]。
type Registry struct {
	deps DriverDeps // 构造时冻结并传递给各驱动的共享运行期依赖

	mu             sync.RWMutex                       // 保护 drivers、probeCache、warmupCache、warmupInFlight、authProvider 与 installer
	drivers        map[string]Driver                  // 按规范 provider_id 索引的已注册驱动表
	probeCache     map[string]cachedProbe             // 按 provider_id 缓存的最新探测快照与配置指纹
	warmupCache    map[string]cachedWarmup            // 按 provider_id 与配置指纹索引的短期预热配置项缓存
	warmupInFlight map[string]*warmupCall             // 正在进行中的预热探测单飞合并表
	authProvider   contracts.HarnessAuthProvider      // 可选：ACP 流式认证与登出协调器
	installer      contracts.HarnessInstallerProvider // 可选：Local-First 托管下载与隔离安装协调器
}

// NewRegistry 使用共享的 [DriverDeps] 与可选初始驱动列表创建 [Registry] 实例。
func NewRegistry(deps DriverDeps, drivers ...Driver) *Registry {
	r := &Registry{
		deps:           deps,
		drivers:        make(map[string]Driver, len(drivers)),
		probeCache:     make(map[string]cachedProbe, len(drivers)),
		warmupCache:    make(map[string]cachedWarmup),
		warmupInFlight: make(map[string]*warmupCall),
	}
	for _, d := range drivers {
		r.Register(d)
	}
	return r
}

// Deps 返回注册表当前持有的共享依赖快照（供装配与认证/安装协调器读取）。
func (r *Registry) Deps() DriverDeps {
	if r == nil {
		return DriverDeps{}
	}
	r.mu.RLock()
	deps := r.deps
	r.mu.RUnlock()
	return deps
}

// SetAuthTerminalRunner 在装配阶段注入 [contracts.AuthTerminalRunner]（严守 ARCHITECTURE.md 依赖方向）。
func (r *Registry) SetAuthTerminalRunner(runner contracts.AuthTerminalRunner) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.deps.AuthTerminal = runner
	r.mu.Unlock()
}

// SetManagedTerminalRunner 在装配阶段注入 [contracts.ManagedTerminalRunner]（严守 ARCHITECTURE.md 依赖方向）。
func (r *Registry) SetManagedTerminalRunner(runner contracts.ManagedTerminalRunner) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.deps.ManagedTerminal = runner
	r.mu.Unlock()
}

// SetAuthProvider 挂载 ACP 流式认证与登出协调器。
func (r *Registry) SetAuthProvider(p contracts.HarnessAuthProvider) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.authProvider = p
	r.mu.Unlock()
}

// SetInstallerProvider 挂载 Local-First 托管下载与隔离安装协调器。
func (r *Registry) SetInstallerProvider(p contracts.HarnessInstallerProvider) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.installer = p
	r.mu.Unlock()
}

// DriverByProviderID 按规范 provider_id 查找已注册驱动。
func (r *Registry) DriverByProviderID(providerID string) (Driver, bool) {
	if r == nil {
		return nil, false
	}
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return nil, false
	}
	r.mu.RLock()
	drv, ok := r.drivers[pid]
	r.mu.RUnlock()
	return drv, ok
}

// ForEachDriver 在读锁外按确定性顺序遍历当前已注册的全部驱动快照。
func (r *Registry) ForEachDriver(fn func(Driver)) {
	if r == nil || fn == nil {
		return
	}
	for _, drv := range r.snapshotDriversSorted() {
		if drv != nil {
			fn(drv)
		}
	}
}

// Register 注册或替换与驱动 provider_id 对应的执行引擎驱动，并立即清除该标识的探测与预热缓存。
func (r *Registry) Register(d Driver) {
	if r == nil || d == nil {
		return
	}
	pid := resolveDriverProviderID(d)
	if pid == "" {
		return
	}
	r.mu.Lock()
	prev := r.drivers[pid]
	r.drivers[pid] = d
	delete(r.probeCache, pid)
	r.clearWarmupCacheLocked(pid)
	r.mu.Unlock()

	if prev != nil && prev != d {
		if inv, ok := prev.(PoolInvalidatableDriver); ok {
			inv.InvalidatePool()
		}
	}
}

// Unregister 移除指定 provider_id 对应的驱动（供删除自定义外部 ACP 代理时热卸载），
// 清除缓存并触发旧连接池 draining（绝不强杀正在运行的活跃会话）。
func (r *Registry) Unregister(providerID string) {
	if r == nil {
		return
	}
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return
	}
	r.mu.Lock()
	prev := r.drivers[pid]
	delete(r.drivers, pid)
	delete(r.probeCache, pid)
	r.clearWarmupCacheLocked(pid)
	r.mu.Unlock()

	if prev != nil {
		if inv, ok := prev.(PoolInvalidatableDriver); ok {
			inv.InvalidatePool()
		}
	}
}

// InvalidateProvider 清除指定 provider_id 的探测与预热缓存，并标记其旧连接池为 draining。
func (r *Registry) InvalidateProvider(providerID string) {
	if r == nil {
		return
	}
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return
	}
	r.mu.Lock()
	drv := r.drivers[pid]
	delete(r.probeCache, pid)
	r.clearWarmupCacheLocked(pid)
	r.mu.Unlock()

	if inv, ok := drv.(PoolInvalidatableDriver); ok {
		inv.InvalidatePool()
	}
}

// InvalidateAccount 仅精准清除指定 (providerID, accountID) 的预热缓存与对应复用池桶，
// 并失效该引擎探测缓存以刷新账号列表摘要，绝不波及同引擎其他账号的活跃连接（design/0068）。
func (r *Registry) InvalidateAccount(providerID, accountID string) {
	if r == nil {
		return
	}
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return
	}
	aid := contracts.NormalizeAccountID(accountID)
	r.mu.Lock()
	drv := r.drivers[pid]
	delete(r.probeCache, pid)
	r.clearWarmupCacheForAccountLocked(pid, aid)
	r.mu.Unlock()

	if inv, ok := drv.(AccountPoolInvalidatableDriver); ok {
		inv.InvalidateAccountPool(aid)
	} else if inv, ok := drv.(PoolInvalidatableDriver); ok {
		inv.InvalidatePool()
	}
}

// InvalidateKind 兼容旧调用方：失效所有归属指定 HarnessKind 枚举的驱动缓存与旧连接桶。
func (r *Registry) InvalidateKind(kind corev1.HarnessKind) {
	if r == nil || kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return
	}
	r.mu.Lock()
	var matched []Driver
	for pid, drv := range r.drivers {
		if drv != nil && drv.Kind() == kind {
			delete(r.probeCache, pid)
			r.clearWarmupCacheLocked(pid)
			matched = append(matched, drv)
		}
	}
	r.mu.Unlock()

	for _, drv := range matched {
		if inv, ok := drv.(PoolInvalidatableDriver); ok {
			inv.InvalidatePool()
		}
	}
}

// InvalidateAll 清除所有已注册驱动的探测与预热缓存，并标记全部共享连接池为 draining（供网络代理切换热更新使用，design/0089）。
func (r *Registry) InvalidateAll() {
	if r == nil {
		return
	}
	r.mu.Lock()
	matched := make([]Driver, 0, len(r.drivers))
	for _, drv := range r.drivers {
		if drv != nil {
			matched = append(matched, drv)
		}
	}
	clear(r.probeCache)
	clear(r.warmupCache)
	r.mu.Unlock()

	for _, drv := range matched {
		if inv, ok := drv.(PoolInvalidatableDriver); ok {
			inv.InvalidatePool()
		}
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

// EvictIdlePooledProcesses 跨所有已注册驱动回收空置超过 idleTTL 的共享池外部进程。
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

var (
	_ contracts.HarnessPoolHealthGovernor      = (*Registry)(nil)
	_ contracts.HarnessRuntimeSnapshotProvider = (*Registry)(nil)
	_ contracts.TempCloneBucketCloser          = (*Registry)(nil)
)

// SnapshotLiveHarnessPools 实现 [contracts.HarnessRuntimeSnapshotProvider]，
// 锁外遍历全部已注册驱动并聚合导出当前存活的池化外部智能体连接只读快照（design/0101）。
func (r *Registry) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	if r == nil {
		return nil
	}
	drivers := r.snapshotDriversSorted()
	var out []contracts.PooledHarnessSnapshot
	for _, drv := range drivers {
		if prov, ok := drv.(contracts.HarnessRuntimeSnapshotProvider); ok {
			out = append(out, prov.SnapshotLiveHarnessPools()...)
		}
	}
	return out
}

// InspectAndReclaimPooledFDs 巡检所有实现 [PoolHealthDriver] 的外部共享进程文件描述符水位，
// 触发超标连接退场与空置进程即时回收，并汇总仍存活的高水位进程快照。
func (r *Registry) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	drivers := r.snapshotDriversSorted()
	var out []contracts.PooledProcessFDStatus
	for _, drv := range drivers {
		if healthDrv, ok := drv.(PoolHealthDriver); ok {
			out = append(out, healthDrv.InspectAndReclaimPooledFDs(ctx, softMaxFDs)...)
		}
	}
	return out
}

// ForceClosePooledProcess 跨已注册驱动按 processKey 定位并强制关闭失控的共享池子进程。
func (r *Registry) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	if r == nil || strings.TrimSpace(processKey) == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	drivers := r.snapshotDriversSorted()
	for _, drv := range drivers {
		if healthDrv, ok := drv.(PoolHealthDriver); ok {
			if healthDrv.ForceClosePooledProcess(ctx, processKey) {
				return true
			}
		}
	}
	return false
}

// ForceCloseIsolatedTempCloneBucket 实现 [contracts.TempCloneBucketCloser]，
// 锁外按确定性顺序向全部已注册且实现该接口的驱动转发独立 temp_clone 隔离桶强关请求并汇总错误（design/0105）。
func (r *Registry) ForceCloseIsolatedTempCloneBucket(ctx context.Context, projectID string) error {
	if r == nil || strings.TrimSpace(projectID) == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	drivers := r.snapshotDriversSorted()
	var errs []error
	for _, drv := range drivers {
		if closer, ok := drv.(contracts.TempCloneBucketCloser); ok {
			if err := closer.ForceCloseIsolatedTempCloneBucket(ctx, projectID); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// InspectProcessFDCount 返回指定外部子进程 PID 当前实际持有的打开文件描述符数量。
func (r *Registry) InspectProcessFDCount(pid int) (int, bool) {
	return supervisor.ProcessOpenFDCount(pid)
}

// ProcessOpenFileSoftLimit 返回当前宿主进程生效的 RLIMIT_NOFILE 软上限。
func (r *Registry) ProcessOpenFileSoftLimit() (uint64, bool) {
	return supervisor.ProcessOpenFileSoftLimit()
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，优先按 target.ProviderID（为空回退 HarnessKind）
// 将外部会话或快照销毁目标路由至对应驱动执行。
func (r *Registry) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	if r == nil {
		return fmt.Errorf("purge registry unavailable")
	}
	drv, pid := r.resolvePurgeDriver(target)
	if drv == nil {
		return fmt.Errorf("purge provider %q unavailable", pid)
	}
	if purger, ok := drv.(contracts.HarnessStoragePurger); ok {
		return purger.PurgeExternalSession(ctx, target)
	}
	return contracts.ErrUnsupported
}

// fallbackSinglePurgeItemTimeout 为 Registry.PurgeExternalSessionsBatch 回退至非批量驱动逐条执行时的单条超时上限（P1-4.1），
// 防止单个挂死连接耗尽整个 45s 批次预算并饿死同批次其余驱动（如 Antigravity 批量清理）。
var fallbackSinglePurgeItemTimeout = defaultPurgeTaskTimeout

// PurgeExternalSessionsBatch 实现 [contracts.HarnessStorageBatchPurger]，按驱动分组路由批量销毁任务；
// 未实现批量接口的驱动自动平滑回退至带独立单条超时边界的逐条 [contracts.HarnessStoragePurger.PurgeExternalSession]。
func (r *Registry) PurgeExternalSessionsBatch(
	ctx context.Context,
	targets []contracts.HarnessStoragePurgeTarget,
) map[int]error {
	result := make(map[int]error)
	if len(targets) == 0 {
		return result
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil {
		for i := range targets {
			result[i] = fmt.Errorf("purge registry unavailable")
		}
		return result
	}

	type groupedTargets struct {
		drv     Driver
		indices []int
		items   []contracts.HarnessStoragePurgeTarget
	}
	byDriver := make(map[string]*groupedTargets)
	order := make([]string, 0)
	for i, target := range targets {
		drv, pid := r.resolvePurgeDriver(target)
		if drv == nil {
			result[i] = fmt.Errorf("purge provider %q unavailable", pid)
			continue
		}
		key := fmt.Sprintf("%s|%d", pid, int32(drv.Kind()))
		g := byDriver[key]
		if g == nil {
			g = &groupedTargets{drv: drv}
			byDriver[key] = g
			order = append(order, key)
		}
		g.indices = append(g.indices, i)
		g.items = append(g.items, target)
	}

	itemTimeout := fallbackSinglePurgeItemTimeout
	if itemTimeout <= 0 {
		itemTimeout = defaultPurgeTaskTimeout
	}

	for _, key := range order {
		g := byDriver[key]
		if ctx.Err() != nil {
			for _, origIdx := range g.indices {
				result[origIdx] = ctx.Err()
			}
			continue
		}
		if batchPurger, ok := g.drv.(contracts.HarnessStorageBatchPurger); ok {
			subErrs := batchPurger.PurgeExternalSessionsBatch(ctx, g.items)
			for localIdx, err := range subErrs {
				if err != nil && localIdx >= 0 && localIdx < len(g.indices) {
					result[g.indices[localIdx]] = err
				}
			}
			continue
		}
		purger, ok := g.drv.(contracts.HarnessStoragePurger)
		if !ok {
			for _, origIdx := range g.indices {
				result[origIdx] = contracts.ErrUnsupported
			}
			continue
		}
		for localIdx, item := range g.items {
			if ctx.Err() != nil {
				result[g.indices[localIdx]] = ctx.Err()
				continue
			}
			itemCtx, cancel := context.WithTimeout(ctx, itemTimeout)
			err := purger.PurgeExternalSession(itemCtx, item)
			cancel()
			if err != nil {
				result[g.indices[localIdx]] = err
			}
		}
	}
	return result
}

func (r *Registry) resolvePurgeDriver(target contracts.HarnessStoragePurgeTarget) (Driver, string) {
	pid := contracts.ResolveEffectiveProviderID(target.ProviderID, target.HarnessKind)
	var drv Driver
	r.mu.RLock()
	if pid != "" {
		drv = r.drivers[pid]
	}
	if pid == "" && target.HarnessKind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		for _, cand := range r.drivers {
			if cand != nil && cand.Kind() == target.HarnessKind {
				drv = cand
				break
			}
		}
	}
	r.mu.RUnlock()
	return drv, pid
}

// Close 优雅关闭所有已注册驱动内部维护的共享连接池并终止其受管外部子进程。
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

// ListHarnesses 并发探测所有已注册驱动，返回包含精选目录全部条目的确定性排序列表。
func (r *Registry) ListHarnesses(ctx context.Context, forceProbe bool) ([]*corev1.HarnessInfo, error) {
	return r.ListHarnessesWithOptions(ctx, forceProbe, false)
}

// ListHarnessesWithOptions 以有界并发（上限 6）探测已注册驱动，并按 excludeUnavailableCatalog 决定是否过滤未安装目录项。
func (r *Registry) ListHarnessesWithOptions(ctx context.Context, forceProbe bool, excludeUnavailableCatalog bool) ([]*corev1.HarnessInfo, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}

	drivers := r.snapshotDriversSorted()
	rawResults := make([]*corev1.HarnessInfo, len(drivers))

	sem := make(chan struct{}, maxConcurrentProbeWorkers)
	var wg sync.WaitGroup
	for i, d := range drivers {
		wg.Add(1)
		go func(idx int, drv Driver) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			pid := resolveDriverProviderID(drv)
			cfgEntry := lookupHarnessConfigByProvider(settingsMap, pid, drv.Kind())
			rawResults[idx] = r.probeDriver(ctx, drv, pid, cfgEntry, forceProbe)
		}(i, d)
	}
	wg.Wait()

	out := make([]*corev1.HarnessInfo, 0, len(rawResults))
	for _, info := range rawResults {
		if info == nil {
			continue
		}
		if excludeUnavailableCatalog && !info.Available && info.AuthState != corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED {
			continue
		}
		out = append(out, info)
	}
	sortHarnessInfoList(out, drivers)
	return out, nil
}

// OpenSession 严格按照 opts.ProviderID（为空回退 opts.HarnessKind）精确打开对应 [contracts.HarnessSession]，绝不静默降级。
func (r *Registry) OpenSession(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	pid := contracts.ResolveEffectiveProviderID(opts.ProviderID, opts.HarnessKind)
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id or harness kind must be specified", contracts.ErrPreconditionFailed)
	}
	opts.ProviderID = pid
	if opts.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		opts.HarnessKind = contracts.HarnessKindForProviderID(pid)
	}

	drv, ok := r.resolveDriver(pid, opts.HarnessKind)
	if !ok || drv == nil {
		return nil, fmt.Errorf("%w: harness %s is not registered", contracts.ErrPreconditionFailed, pid)
	}
	actualPID := resolveDriverProviderID(drv)
	opts.ProviderID = actualPID
	opts.HarnessKind = drv.Kind()

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}
	cfgEntry := lookupHarnessConfigByProvider(settingsMap, actualPID, drv.Kind())
	if cfgEntry != nil && !cfgEntry.Enabled {
		return nil, fmt.Errorf("%w: harness %s is disabled in daemon settings", contracts.ErrPreconditionFailed, actualPID)
	}

	info := r.probeDriver(ctx, drv, actualPID, cfgEntry, false)
	if info == nil || !info.Available {
		info = r.probeDriver(ctx, drv, actualPID, cfgEntry, true)
	}
	if info == nil || !info.Available {
		reason := "driver reported unavailable"
		if info != nil && strings.TrimSpace(info.UnavailableReason) != "" {
			reason = strings.TrimSpace(info.UnavailableReason)
		}
		return nil, fmt.Errorf("%w: harness %s is unavailable: %s", contracts.ErrPreconditionFailed, actualPID, reason)
	}

	// 解析目标账号运行时上下文（design/0068）：若未显式指定 account_id，自动回落该引擎的默认建会账号。
	deps := r.Deps()
	resolvedAccountID := strings.TrimSpace(opts.AccountID)
	if acctMgr, ok := deps.Config.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
		if resolvedAccountID == "" {
			if defID, _, defErr := acctMgr.ListHarnessAccounts(ctx, actualPID); defErr == nil {
				resolvedAccountID = defID
			}
		}
		resolvedAccountID = contracts.NormalizeAccountID(resolvedAccountID)
		opts.AccountID = resolvedAccountID
		if opts.AccountRuntime == nil {
			runtimeAcct, rerr := acctMgr.ResolveHarnessAccountRuntime(ctx, actualPID, resolvedAccountID)
			if rerr != nil {
				return nil, fmt.Errorf("resolve harness account %s/%s: %w", actualPID, resolvedAccountID, rerr)
			}
			opts.AccountRuntime = runtimeAcct
		}
	} else {
		opts.AccountID = contracts.NormalizeAccountID(resolvedAccountID)
	}

	sess, err := drv.Open(ctx, opts, cloneHarnessConfig(cfgEntry), deps)
	if err != nil {
		return nil, fmt.Errorf("open harness %s: %w", actualPID, err)
	}
	// 建会握手可能观测到最新的能力位（如 ACP promptCapabilities.image），仅失效元数据探测缓存，不动热池（BUG 0206）。
	r.mu.Lock()
	delete(r.probeCache, actualPID)
	r.mu.Unlock()
	// 休眠唤醒或模式重启恢复会话时，将已持久化的权威计划基线统一预热至驱动内部追踪器（design/0075）。
	if opts.Restoring && len(opts.InitialPlans) > 0 {
		if syncable, ok := sess.(contracts.PlanSyncableSession); ok && syncable != nil {
			syncable.SyncPlansState(opts.InitialPlans)
		}
	}
	return sess, nil
}

// ProbeQuota 按规范 provider_id 路由至实现 [QuotaProbeDriver] 的驱动执行只读订阅配额探测（design/0056 §三.3）。
// 当驱动未注册或未实现 [QuotaProbeDriver] 时返回 [contracts.ErrQuotaUnsupported]。
func (r *Registry) ProbeQuota(ctx context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error) {
	return r.ProbeAccountQuota(ctx, providerID, contracts.DefaultHarnessAccountID)
}

// ProbeAccountQuota 按 (provider_id, account_id) 路由至支持多账号配额探测的驱动执行只读订阅配额探测（design/0068）。
func (r *Registry) ProbeAccountQuota(ctx context.Context, providerID, accountID string) (*corev1.ProviderQuotaSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if r == nil {
		return nil, contracts.ErrQuotaUnsupported
	}
	pid := contracts.NormalizeProviderID(providerID)
	if pid == "" {
		return nil, contracts.ErrQuotaUnsupported
	}
	drv, ok := r.resolveDriver(pid, corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED)
	if !ok || drv == nil {
		return nil, contracts.ErrQuotaUnsupported
	}
	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}
	actualPID := resolveDriverProviderID(drv)
	cfgEntry := lookupHarnessConfigByProvider(settingsMap, actualPID, drv.Kind())
	deps := r.Deps()
	normAccountID := contracts.NormalizeAccountID(accountID)

	var (
		resolvedAcct *contracts.ResolvedHarnessAccount
		defaultAcct  = contracts.DefaultHarnessAccountID
	)
	if acctMgr, ok := deps.Config.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
		if defID, _, defErr := acctMgr.ListHarnessAccounts(ctx, actualPID); defErr == nil {
			defaultAcct = contracts.NormalizeAccountID(defID)
		}
		if rt, rerr := acctMgr.ResolveHarnessAccountRuntime(ctx, actualPID, normAccountID); rerr == nil {
			resolvedAcct = rt
		} else if normAccountID != contracts.DefaultHarnessAccountID {
			return nil, rerr
		}
	}
	if resolvedAcct == nil {
		resolvedAcct = &contracts.ResolvedHarnessAccount{
			ProviderID: actualPID,
			AccountID:  normAccountID,
			Label:      contracts.DefaultHarnessAccountLabel,
			Kind:       contracts.HarnessAccountKindHostDefault,
			AuthMode:   contracts.HarnessAccountAuthModeOAuth,
		}
	}

	var snap *corev1.ProviderQuotaSnapshot
	if aqpd, ok := drv.(AccountQuotaProbeDriver); ok {
		snap, err = aqpd.ProbeAccountQuota(ctx, cloneHarnessConfig(cfgEntry), resolvedAcct, deps)
	} else if qpd, ok := drv.(QuotaProbeDriver); ok {
		if normAccountID != contracts.DefaultHarnessAccountID {
			return nil, contracts.ErrQuotaUnsupported
		}
		snap, err = qpd.ProbeQuota(ctx, cloneHarnessConfig(cfgEntry), deps)
	} else {
		return nil, contracts.ErrQuotaUnsupported
	}
	if err != nil {
		return nil, err
	}
	if snap != nil {
		if strings.TrimSpace(snap.ProviderId) == "" {
			snap.ProviderId = actualPID
		}
		if snap.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			snap.HarnessKind = drv.Kind()
		}
		snap.AccountId = normAccountID
		if strings.TrimSpace(snap.AccountLabel) == "" {
			snap.AccountLabel = resolvedAcct.Label
		}
		snap.IsDefaultAccount = normAccountID == defaultAcct
	}
	return snap, nil
}

// StartHarnessAuth 委托已挂载的流式认证协调器执行指定 provider_id 的 ACP 认证流程。
func (r *Registry) StartHarnessAuth(ctx context.Context, providerID, methodID string, emit func(*corev1.StartHarnessAuthResponse) error) error {
	if r == nil {
		return contracts.ErrUnsupported
	}
	r.mu.RLock()
	ap := r.authProvider
	r.mu.RUnlock()
	if ap == nil {
		return fmt.Errorf("%w: harness auth coordinator is not configured", contracts.ErrUnsupported)
	}
	return ap.StartHarnessAuth(ctx, providerID, methodID, emit)
}

// StartHarnessAccountAuth 委托支持多账号隔离的认证协调器在目标账号下流式执行登录认证（design/0068）。
func (r *Registry) StartHarnessAccountAuth(ctx context.Context, providerID, accountID, methodID string, emit func(*corev1.StartHarnessAuthResponse) error) error {
	if r == nil {
		return contracts.ErrUnsupported
	}
	r.mu.RLock()
	ap := r.authProvider
	r.mu.RUnlock()
	if ap == nil {
		return fmt.Errorf("%w: harness auth coordinator is not configured", contracts.ErrUnsupported)
	}
	if aap, ok := ap.(contracts.HarnessAccountAuthProvider); ok {
		return aap.StartHarnessAccountAuth(ctx, providerID, accountID, methodID, emit)
	}
	return ap.StartHarnessAuth(ctx, providerID, methodID, emit)
}

// LogoutHarness 委托已挂载的认证协调器执行标准 logout 并排空该 provider_id 连接池。
func (r *Registry) LogoutHarness(ctx context.Context, providerID string) (*corev1.LogoutHarnessResponse, error) {
	return r.LogoutHarnessAccount(ctx, providerID, contracts.DefaultHarnessAccountID)
}

// LogoutHarnessAccount 委托支持多账号隔离的认证协调器退出目标账号登录态并精准驱逐该账号缓存（design/0068）。
func (r *Registry) LogoutHarnessAccount(ctx context.Context, providerID, accountID string) (*corev1.LogoutHarnessResponse, error) {
	if r == nil {
		return nil, contracts.ErrUnsupported
	}
	r.mu.RLock()
	ap := r.authProvider
	r.mu.RUnlock()
	if ap == nil {
		return nil, fmt.Errorf("%w: harness auth coordinator is not configured", contracts.ErrUnsupported)
	}
	if aap, ok := ap.(contracts.HarnessAccountAuthProvider); ok {
		return aap.LogoutHarnessAccount(ctx, providerID, accountID)
	}
	return ap.LogoutHarness(ctx, providerID)
}

// InstallHarness 委托已挂载的托管安装器流式下载并隔离安装指定 provider_id。
func (r *Registry) InstallHarness(ctx context.Context, req *corev1.InstallHarnessRequest, emit func(*corev1.InstallHarnessResponse) error) error {
	if r == nil {
		return contracts.ErrUnsupported
	}
	r.mu.RLock()
	inst := r.installer
	r.mu.RUnlock()
	if inst == nil {
		return fmt.Errorf("%w: harness managed installer is not configured", contracts.ErrUnsupported)
	}
	return inst.InstallHarness(ctx, req, emit)
}

// UninstallHarness 委托已挂载的托管安装器安全卸载指定 provider_id 的受管副本。
func (r *Registry) UninstallHarness(ctx context.Context, providerID string) (*corev1.UninstallHarnessResponse, error) {
	return r.UninstallHarnessWithOptions(ctx, &corev1.UninstallHarnessRequest{ProviderId: providerID})
}

// UninstallHarnessWithOptions 委托支持配置迁移至本机版的托管安装器执行卸载或一键迁移（design/0068）。
func (r *Registry) UninstallHarnessWithOptions(ctx context.Context, req *corev1.UninstallHarnessRequest) (*corev1.UninstallHarnessResponse, error) {
	if r == nil {
		return nil, contracts.ErrUnsupported
	}
	r.mu.RLock()
	inst := r.installer
	r.mu.RUnlock()
	if inst == nil {
		return nil, fmt.Errorf("%w: harness managed installer is not configured", contracts.ErrUnsupported)
	}
	if mig, ok := inst.(contracts.HarnessMigrationInstallerProvider); ok {
		return mig.UninstallHarnessWithOptions(ctx, req)
	}
	return inst.UninstallHarness(ctx, req.GetProviderId())
}

// CheckHarnessCatalogUpdates 委托已挂载的托管安装器刷新/查询 25 款精选最新版本号。
func (r *Registry) CheckHarnessCatalogUpdates(ctx context.Context, forceRefresh bool) (*corev1.CheckHarnessCatalogUpdatesResponse, error) {
	if r == nil {
		return nil, contracts.ErrUnsupported
	}
	r.mu.RLock()
	inst := r.installer
	r.mu.RUnlock()
	if inst == nil {
		return nil, fmt.Errorf("%w: harness managed installer is not configured", contracts.ErrUnsupported)
	}
	return inst.CheckHarnessCatalogUpdates(ctx, forceRefresh)
}

// ==============================
// 导出引擎键名映射工具
// ==============================

// HarnessKindKey 返回 `kind` 在 `settings.json` 中使用的规范键名（保留以向后兼容既有调用方）。
func HarnessKindKey(kind corev1.HarnessKind) (string, bool) {
	return contracts.HarnessKindSettingsKey(kind)
}

func harnessDisplayKey(kind corev1.HarnessKind) string {
	if key, ok := HarnessKindKey(kind); ok {
		return key
	}
	return strings.ToLower(strings.TrimPrefix(kind.String(), "HARNESS_KIND_"))
}

// ==============================
// 私有契约断言、预热、探测缓存与深拷贝辅助
// ==============================

var (
	_ contracts.HarnessProvider                   = (*Registry)(nil)
	_ contracts.HarnessProviderByID               = (*Registry)(nil)
	_ contracts.HarnessAccountProviderByID        = (*Registry)(nil)
	_ contracts.HarnessWarmupProvider             = (*Registry)(nil)
	_ contracts.HarnessPoolController             = (*Registry)(nil)
	_ contracts.HarnessAuthProvider               = (*Registry)(nil)
	_ contracts.HarnessAccountAuthProvider        = (*Registry)(nil)
	_ contracts.HarnessInstallerProvider          = (*Registry)(nil)
	_ contracts.HarnessMigrationInstallerProvider = (*Registry)(nil)
)

func resolveDriverProviderID(d Driver) string {
	if d == nil {
		return ""
	}
	if pidDrv, ok := d.(ProviderIDDriver); ok {
		if pid := contracts.NormalizeProviderID(pidDrv.ProviderID()); pid != "" {
			return pid
		}
	}
	if d.Kind() == corev1.HarnessKind_HARNESS_KIND_ACP {
		return "acp"
	}
	return contracts.ProviderIDForHarnessKind(d.Kind())
}

func (r *Registry) resolveDriver(providerID string, kind corev1.HarnessKind) (Driver, bool) {
	pid := contracts.NormalizeProviderID(providerID)
	r.mu.RLock()
	defer r.mu.RUnlock()
	if pid != "" {
		if drv, ok := r.drivers[pid]; ok && drv != nil {
			return drv, true
		}
		// 仅兼容历史裸 "acp" / "custom:legacy-acp" 双向映射；
		// 其余显式具名 provider_id 未注册时严禁静默回退到其他驱动（P1-9）。
		if pid == "custom:legacy-acp" {
			if drv, ok := r.drivers["acp"]; ok && drv != nil {
				return drv, true
			}
		}
		return nil, false
	}
	if kind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		if fallbackPID := contracts.ProviderIDForHarnessKind(kind); fallbackPID != "" {
			if drv, ok := r.drivers[fallbackPID]; ok && drv != nil {
				return drv, true
			}
		}
		if kind == corev1.HarnessKind_HARNESS_KIND_ACP {
			if drv, ok := r.drivers["acp"]; ok && drv != nil {
				return drv, true
			}
		}
	}
	return nil, false
}

func (r *Registry) clearWarmupCacheLocked(pid string) {
	prefix := pid + "|"
	for k := range r.warmupCache {
		if strings.HasPrefix(k, prefix) {
			delete(r.warmupCache, k)
		}
	}
}

func (r *Registry) clearWarmupCacheForAccountLocked(pid, aid string) {
	prefix := pid + "|" + contracts.NormalizeAccountID(aid) + "|"
	for k := range r.warmupCache {
		if strings.HasPrefix(k, prefix) {
			delete(r.warmupCache, k)
		}
	}
}

func (r *Registry) snapshotDriversSorted() []Driver {
	r.mu.RLock()
	pids := make([]string, 0, len(r.drivers))
	for pid := range r.drivers {
		pids = append(pids, pid)
	}
	sort.Strings(pids)
	drivers := make([]Driver, 0, len(pids))
	for _, pid := range pids {
		if drv := r.drivers[pid]; drv != nil {
			drivers = append(drivers, drv)
		}
	}
	r.mu.RUnlock()
	return drivers
}

func sortHarnessInfoList(list []*corev1.HarnessInfo, drivers []Driver) {
	orderMap := make(map[string]int, len(drivers))
	for _, drv := range drivers {
		pid := resolveDriverProviderID(drv)
		if ord, ok := drv.(CatalogOrderDriver); ok {
			orderMap[pid] = ord.CatalogOrder()
		}
	}
	sort.SliceStable(list, func(i, j int) bool {
		a, b := list[i], list[j]
		ga, gb := groupSortRank(a.GetGroup(), a.GetKind()), groupSortRank(b.GetGroup(), b.GetKind())
		if ga != gb {
			return ga < gb
		}
		ta, tb := tierSortRank(a.GetTier()), tierSortRank(b.GetTier())
		if ta != tb {
			return ta < tb
		}
		oa, hasA := orderMap[a.GetId()]
		ob, hasB := orderMap[b.GetId()]
		if hasA && hasB && oa != ob {
			return oa < ob
		}
		if a.GetKind() != b.GetKind() {
			return a.GetKind() < b.GetKind()
		}
		return a.GetId() < b.GetId()
	})
}

func groupSortRank(g corev1.HarnessGroup, kind corev1.HarnessKind) int {
	switch g {
	case corev1.HarnessGroup_HARNESS_GROUP_NATIVE:
		return 1
	case corev1.HarnessGroup_HARNESS_GROUP_INTERNATIONAL:
		return 2
	case corev1.HarnessGroup_HARNESS_GROUP_DOMESTIC:
		return 3
	case corev1.HarnessGroup_HARNESS_GROUP_OPEN_SOURCE:
		return 4
	case corev1.HarnessGroup_HARNESS_GROUP_CUSTOM:
		return 5
	default:
		if kind == corev1.HarnessKind_HARNESS_KIND_BAMBOO ||
			kind == corev1.HarnessKind_HARNESS_KIND_PI ||
			kind == corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE ||
			kind == corev1.HarnessKind_HARNESS_KIND_CODEX {
			return 1
		}
		return 6
	}
}

func tierSortRank(t corev1.HarnessCatalogTier) int {
	switch t {
	case corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_FEATURED:
		return 1
	case corev1.HarnessCatalogTier_HARNESS_CATALOG_TIER_CURATED:
		return 2
	default:
		return 3
	}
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

// WarmupHarness 兼容既有 HarnessWarmupProvider 接口，委托至 [Registry.WarmupHarnessByProvider]。
func (r *Registry) WarmupHarness(
	ctx context.Context,
	kind corev1.HarnessKind,
	opts map[string]string,
	forceRefresh bool,
) (*contracts.WarmupResult, error) {
	return r.WarmupHarnessByProvider(ctx, "", kind, opts, forceRefresh)
}

// WarmupHarnessByProvider 按 provider_id 优先（为空回退 kind）触发并发单飞、无副作用建会前预热探测。
func (r *Registry) WarmupHarnessByProvider(
	ctx context.Context,
	providerID string,
	kind corev1.HarnessKind,
	opts map[string]string,
	forceRefresh bool,
) (*contracts.WarmupResult, error) {
	return r.WarmupHarnessAccount(ctx, providerID, "", kind, opts, forceRefresh)
}

// WarmupHarnessAccount 按 (provider_id, account_id) 维度触发并发单飞、无副作用建会前预热探测（design/0068）。
func (r *Registry) WarmupHarnessAccount(
	ctx context.Context,
	providerID string,
	accountID string,
	kind corev1.HarnessKind,
	opts map[string]string,
	forceRefresh bool,
) (*contracts.WarmupResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	pid := contracts.ResolveEffectiveProviderID(providerID, kind)
	if pid == "" {
		return nil, fmt.Errorf("%w: provider_id or harness kind must be specified", contracts.ErrInvalidArgument)
	}
	if kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		kind = contracts.HarnessKindForProviderID(pid)
	}

	drv, ok := r.resolveDriver(pid, kind)
	if !ok || drv == nil {
		return &contracts.WarmupResult{
			HarnessKind:  kind,
			ProviderID:   pid,
			AccountID:    contracts.NormalizeAccountID(accountID),
			Ready:        false,
			ErrorMessage: fmt.Sprintf("harness %s is not registered", pid),
		}, nil
	}
	actualPID := resolveDriverProviderID(drv)
	actualKind := drv.Kind()

	settingsMap, err := r.loadHarnessConfigs(ctx)
	if err != nil {
		return nil, err
	}
	cfgEntry := lookupHarnessConfigByProvider(settingsMap, actualPID, actualKind)
	if cfgEntry != nil && !cfgEntry.Enabled {
		return &contracts.WarmupResult{
			HarnessKind:  actualKind,
			ProviderID:   actualPID,
			AccountID:    contracts.NormalizeAccountID(accountID),
			Ready:        false,
			ErrorMessage: fmt.Sprintf("harness %s is disabled in daemon settings", actualPID),
		}, nil
	}

	info := r.probeDriver(ctx, drv, actualPID, cfgEntry, false)
	if info == nil || !info.Available {
		info = r.probeDriver(ctx, drv, actualPID, cfgEntry, true)
	}
	if info == nil || !info.Available {
		reason := "harness binary or runtime is unavailable"
		if info != nil && strings.TrimSpace(info.UnavailableReason) != "" {
			reason = strings.TrimSpace(info.UnavailableReason)
		}
		return &contracts.WarmupResult{
			HarnessKind:  actualKind,
			ProviderID:   actualPID,
			AccountID:    contracts.NormalizeAccountID(accountID),
			Ready:        false,
			ErrorMessage: reason,
		}, nil
	}

	deps := r.Deps()
	resolvedAccountID := strings.TrimSpace(accountID)
	var resolvedAcct *contracts.ResolvedHarnessAccount
	if acctMgr, ok := deps.Config.(contracts.HarnessAccountConfigManager); ok && acctMgr != nil {
		if resolvedAccountID == "" {
			if defID, _, defErr := acctMgr.ListHarnessAccounts(ctx, actualPID); defErr == nil {
				resolvedAccountID = defID
			}
		}
		resolvedAccountID = contracts.NormalizeAccountID(resolvedAccountID)
		rt, rerr := acctMgr.ResolveHarnessAccountRuntime(ctx, actualPID, resolvedAccountID)
		if rerr != nil {
			return &contracts.WarmupResult{
				HarnessKind:  actualKind,
				ProviderID:   actualPID,
				AccountID:    resolvedAccountID,
				Ready:        false,
				ErrorMessage: rerr.Error(),
			}, nil
		}
		resolvedAcct = rt
	} else {
		resolvedAccountID = contracts.NormalizeAccountID(resolvedAccountID)
	}

	acctWarmupDrv, supportsAcctWarmup := drv.(AccountWarmupDriver)
	warmupDrv, supportsWarmup := drv.(WarmupDriver)
	if !supportsAcctWarmup && !supportsWarmup {
		return &contracts.WarmupResult{
			HarnessKind: actualKind,
			ProviderID:  actualPID,
			AccountID:   resolvedAccountID,
			Ready:       true,
		}, nil
	}

	isDynamicCoreCatalog := actualKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO
	cacheKey := buildWarmupCacheKey(actualPID, resolvedAccountID, cfgEntry, opts)
	now := time.Now()

	r.mu.Lock()
	if !forceRefresh && !isDynamicCoreCatalog {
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

	runCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	go func() {
		defer cancel()
		var (
			res    *contracts.WarmupResult
			runErr error
		)
		if supportsAcctWarmup {
			res, runErr = acctWarmupDrv.WarmupAccount(runCtx, cloneHarnessConfig(cfgEntry), clonedOpts, resolvedAcct, deps)
		} else {
			res, runErr = warmupDrv.Warmup(runCtx, cloneHarnessConfig(cfgEntry), clonedOpts, deps)
		}
		if runErr == nil && res == nil {
			res = &contracts.WarmupResult{
				HarnessKind: actualKind,
				ProviderID:  actualPID,
				AccountID:   resolvedAccountID,
				Ready:       true,
			}
		}
		if res != nil {
			if res.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
				res.HarnessKind = actualKind
			}
			if strings.TrimSpace(res.ProviderID) == "" {
				res.ProviderID = actualPID
			}
			res.AccountID = resolvedAccountID
		}

		r.mu.Lock()
		call.result = cloneWarmupResult(res)
		call.err = runErr
		delete(r.warmupInFlight, cacheKey)
		// 预热握手可能回写认证态与运行时能力位（如 promptCapabilities.image），仅失效探测缓存，绝不驱逐连接池（BUG 0206）。
		delete(r.probeCache, actualPID)
		if !isDynamicCoreCatalog && runErr == nil && res != nil && res.Ready && !res.AuthRequired && len(res.ConfigOptions) > 0 {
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

func buildWarmupCacheKey(providerID, accountID string, cfg *contracts.HarnessConfigEntry, opts map[string]string) string {
	optsJSON := ""
	if len(opts) > 0 {
		if b, err := json.Marshal(opts); err == nil {
			optsJSON = string(b)
		}
	}
	return fmt.Sprintf("%s|%s|%s|%s", providerID, contracts.NormalizeAccountID(accountID), fingerprintHarnessConfig(cfg), optsJSON)
}

func cloneWarmupResult(res *contracts.WarmupResult) *contracts.WarmupResult {
	if res == nil {
		return nil
	}
	var methods []*corev1.HarnessAuthMethod
	if len(res.AuthMethods) > 0 {
		methods = make([]*corev1.HarnessAuthMethod, 0, len(res.AuthMethods))
		for _, m := range res.AuthMethods {
			if m != nil {
				methods = append(methods, proto.Clone(m).(*corev1.HarnessAuthMethod))
			}
		}
	}
	var caps *corev1.HarnessCapabilities
	if res.Capabilities != nil {
		caps = proto.Clone(res.Capabilities).(*corev1.HarnessCapabilities)
	}
	return &contracts.WarmupResult{
		HarnessKind:   res.HarnessKind,
		ProviderID:    res.ProviderID,
		AccountID:     res.AccountID,
		Ready:         res.Ready,
		AuthRequired:  res.AuthRequired,
		ErrorMessage:  res.ErrorMessage,
		ConfigOptions: contracts.CloneSessionConfigOptions(res.ConfigOptions),
		AuthMethods:   methods,
		Capabilities:  caps,
		FromCache:     res.FromCache,
	}
}

func (r *Registry) probeDriver(ctx context.Context, drv Driver, pid string, cfgEntry *contracts.HarnessConfigEntry, forceProbe bool) *corev1.HarnessInfo {
	kind := drv.Kind()
	fp := fingerprintHarnessConfig(cfgEntry)

	if !forceProbe && kind != corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		r.mu.RLock()
		cached, ok := r.probeCache[pid]
		r.mu.RUnlock()
		if ok && cached.configFingerprint == fp && cached.info != nil {
			return cloneHarnessInfo(cached.info)
		}
	}

	info := drv.Probe(ctx, cloneHarnessConfig(cfgEntry))
	if info == nil {
		info = &corev1.HarnessInfo{
			Kind:              kind,
			Id:                pid,
			DisplayName:       pid,
			Available:         false,
			UnavailableReason: "driver returned empty probe result",
		}
	}
	if info.Kind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		info.Kind = kind
	}
	if info.Id == "" {
		info.Id = pid
	}
	if info.Capabilities == nil {
		info.Capabilities = &corev1.HarnessCapabilities{}
	}

	// 在注册表层强制执行显式配置禁用策略。
	if cfgEntry != nil && !cfgEntry.Enabled {
		info.Available = false
		info.InstallState = corev1.HarnessInstallState_HARNESS_INSTALL_STATE_DISABLED
		if strings.TrimSpace(info.UnavailableReason) == "" {
			info.UnavailableReason = "disabled in daemon settings"
		}
	}
	if !info.Available && strings.TrimSpace(info.UnavailableReason) == "" {
		info.UnavailableReason = "harness binary or runtime is unavailable"
	}

	r.enrichHarnessInfoAccounts(ctx, pid, info)

	r.mu.Lock()
	r.probeCache[pid] = cachedProbe{
		configFingerprint: fp,
		info:              cloneHarnessInfo(info),
	}
	r.mu.Unlock()

	return cloneHarnessInfo(info)
}

func (r *Registry) loadHarnessConfigs(ctx context.Context) (map[string]contracts.HarnessConfigEntry, error) {
	deps := r.Deps()
	if deps.Config == nil {
		return nil, nil
	}
	settings, err := deps.Config.Settings(ctx)
	if err != nil {
		return nil, fmt.Errorf("harness registry: load settings: %w", err)
	}
	if settings == nil || len(settings.Harnesses) == 0 {
		return nil, nil
	}
	return settings.Harnesses, nil
}

func lookupHarnessConfigByProvider(m map[string]contracts.HarnessConfigEntry, providerID string, kind corev1.HarnessKind) *contracts.HarnessConfigEntry {
	if len(m) == 0 {
		return nil
	}
	pid := contracts.NormalizeProviderID(providerID)
	if pid != "" {
		if entry, exists := m[pid]; exists {
			return cloneHarnessConfig(&entry)
		}
		if pid == "claude-code" {
			if entry, exists := m["claude_code"]; exists {
				return cloneHarnessConfig(&entry)
			}
		}
		if pid == "custom:legacy-acp" {
			if entry, exists := m["acp"]; exists {
				return cloneHarnessConfig(&entry)
			}
		}
		for rawKey, entry := range m {
			if contracts.NormalizeProviderID(rawKey) == pid {
				return cloneHarnessConfig(&entry)
			}
		}
	}
	// 仅对非精选通用 ACP 的原生枚举大类回退枚举键查找。
	if kind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED && kind != corev1.HarnessKind_HARNESS_KIND_ACP {
		if key, ok := HarnessKindKey(kind); ok {
			if entry, exists := m[key]; exists {
				return cloneHarnessConfig(&entry)
			}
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
