package external

import (
	"context"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// ==============================
// 导出驱动至策略无侵入桥接适配器
// ==============================

// DriverAsStrategy 将任意既有 [harness.Driver]（及其可选实现的 [harness.WarmupDriver]、
// [harness.PoolInvalidatableDriver] 与 [harness.PoolStatsDriver]）无侵入适配为
// 指定协议标识 protocolName 的 [harness.TransportStrategy]。
//
// 当 drv 为 nil 时返回 nil；若 protocolName 为空，则尝试回退至 drv.Kind() 的规范键名。
// 适配器在 Open 时原样返回底层驱动创建的 [contracts.HarnessSession]，绝不遮蔽其任何可选扩展接口。
func DriverAsStrategy(protocolName string, drv harness.Driver) harness.TransportStrategy {
	if drv == nil {
		return nil
	}
	name := strings.ToLower(strings.TrimSpace(protocolName))
	if name == "" {
		if key, ok := harness.HarnessKindKey(drv.Kind()); ok {
			name = key
		} else {
			name = strings.ToLower(strings.TrimSpace(drv.Kind().String()))
		}
	}
	return &driverStrategyAdapter{
		name: name,
		drv:  drv,
	}
}

// ==============================
// 私有适配器结构与接口透传实现
// ==============================

type driverStrategyAdapter struct {
	name string         // 规范化后的协议策略标识
	drv  harness.Driver // 被桥接的底层执行引擎驱动实例
}

var (
	_ harness.TransportStrategy                = (*driverStrategyAdapter)(nil)
	_ harness.WarmupStrategy                   = (*driverStrategyAdapter)(nil)
	_ harness.ProviderIDDriver                 = (*driverStrategyAdapter)(nil)
	_ harness.CatalogMetadataStrategy          = (*driverStrategyAdapter)(nil)
	_ harness.PoolInvalidatableDriver          = (*driverStrategyAdapter)(nil)
	_ harness.PoolStatsDriver                  = (*driverStrategyAdapter)(nil)
	_ harness.PoolHealthDriver                 = (*driverStrategyAdapter)(nil)
	_ contracts.HarnessStoragePurger           = (*driverStrategyAdapter)(nil)
	_ contracts.HarnessRuntimeSnapshotProvider = (*driverStrategyAdapter)(nil)
)

// ProviderID 透传底层驱动的逻辑助手标识（若底层实现 [harness.ProviderIDDriver]）。
func (a *driverStrategyAdapter) ProviderID() string {
	if pidDrv, ok := a.drv.(harness.ProviderIDDriver); ok {
		if pid := contracts.NormalizeProviderID(pidDrv.ProviderID()); pid != "" {
			return pid
		}
	}
	return contracts.ProviderIDForHarnessKind(a.drv.Kind())
}

// CatalogOrder 透传底层驱动的目录顺位（若底层实现 [harness.CatalogOrderDriver]）。
func (a *driverStrategyAdapter) CatalogOrder() int {
	if ord, ok := a.drv.(harness.CatalogOrderDriver); ok {
		return ord.CatalogOrder()
	}
	return 1000 + int(a.drv.Kind())*10
}

// CatalogMetadata 透传底层驱动声明的目录展示元信息（若底层实现 [harness.CatalogMetadataStrategy]）。
func (a *driverStrategyAdapter) CatalogMetadata() harness.CatalogMetadata {
	if metaDrv, ok := a.drv.(harness.CatalogMetadataStrategy); ok {
		return metaDrv.CatalogMetadata()
	}
	return harness.CatalogMetadata{}
}

// PurgeExternalSession 透传外部存储清理请求至底层驱动（若实现 [contracts.HarnessStoragePurger]）。
func (a *driverStrategyAdapter) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	if purger, ok := a.drv.(contracts.HarnessStoragePurger); ok {
		return purger.PurgeExternalSession(ctx, target)
	}
	return contracts.ErrUnsupported
}

// Name 实现 [harness.TransportStrategy]，返回当前传输策略的协议标识名称。
func (a *driverStrategyAdapter) Name() string {
	return a.name
}

// Probe 实现 [harness.TransportStrategy]，调用底层驱动探测并按策略名补全协议字段。
func (a *driverStrategyAdapter) Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo {
	raw := a.drv.Probe(ctx, cfg)
	if raw == nil {
		return nil
	}
	cloned := proto.Clone(raw).(*corev1.HarnessInfo)
	if a.name != "" {
		cloned.Protocol = a.name
	}
	return cloned
}

// Open 实现 [harness.TransportStrategy]，委托底层驱动打开具体执行引擎会话。
func (a *driverStrategyAdapter) Open(
	ctx context.Context,
	opts contracts.OpenSessionOptions,
	cfg *contracts.HarnessConfigEntry,
	deps harness.DriverDeps,
) (contracts.HarnessSession, error) {
	return a.drv.Open(ctx, opts, cfg, deps)
}

// Warmup 实现 [harness.WarmupStrategy]，若底层驱动支持预热则透传执行，否则返回默认就绪结果。
func (a *driverStrategyAdapter) Warmup(
	ctx context.Context,
	cfg *contracts.HarnessConfigEntry,
	opts map[string]string,
	deps harness.DriverDeps,
) (*contracts.WarmupResult, error) {
	if ws, ok := a.drv.(harness.WarmupDriver); ok {
		return ws.Warmup(ctx, cfg, opts, deps)
	}
	return &contracts.WarmupResult{
		HarnessKind: a.drv.Kind(),
		Ready:       true,
	}, nil
}

// InvalidatePool 透传连接池失效请求至实现 [harness.PoolInvalidatableDriver] 的底层驱动。
func (a *driverStrategyAdapter) InvalidatePool() {
	if inv, ok := a.drv.(harness.PoolInvalidatableDriver); ok {
		inv.InvalidatePool()
	}
}

// ClosePool 透传连接池关闭请求至实现 [harness.PoolInvalidatableDriver] 的底层驱动。
func (a *driverStrategyAdapter) ClosePool(ctx context.Context) error {
	if inv, ok := a.drv.(harness.PoolInvalidatableDriver); ok {
		return inv.ClosePool(ctx)
	}
	return nil
}

// LivePooledProcessCount 透传复用进程统计查询至实现 [harness.PoolStatsDriver] 的底层驱动。
func (a *driverStrategyAdapter) LivePooledProcessCount() int {
	if stats, ok := a.drv.(harness.PoolStatsDriver); ok {
		return stats.LivePooledProcessCount()
	}
	return 0
}

// EvictIdlePooledProcesses 透传空闲复用进程淘汰请求至实现 [harness.PoolStatsDriver] 的底层驱动。
func (a *driverStrategyAdapter) EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int {
	if stats, ok := a.drv.(harness.PoolStatsDriver); ok {
		return stats.EvictIdlePooledProcesses(ctx, idleTTL, forceCount)
	}
	return 0
}

// InspectAndReclaimPooledFDs 透传池进程 FD 巡检回收请求至实现 [harness.PoolHealthDriver] 的底层驱动。
func (a *driverStrategyAdapter) InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	if health, ok := a.drv.(harness.PoolHealthDriver); ok {
		return health.InspectAndReclaimPooledFDs(ctx, softMaxFDs)
	}
	return nil
}

// ForceClosePooledProcess 透传池进程强关请求至实现 [harness.PoolHealthDriver] 的底层驱动。
func (a *driverStrategyAdapter) ForceClosePooledProcess(ctx context.Context, processKey string) bool {
	if health, ok := a.drv.(harness.PoolHealthDriver); ok {
		return health.ForceClosePooledProcess(ctx, processKey)
	}
	return false
}

// SnapshotLiveHarnessPools 透传池连接只读快照查询至实现 [contracts.HarnessRuntimeSnapshotProvider] 的底层驱动（design/0101）。
func (a *driverStrategyAdapter) SnapshotLiveHarnessPools() []contracts.PooledHarnessSnapshot {
	if prov, ok := a.drv.(contracts.HarnessRuntimeSnapshotProvider); ok {
		return prov.SnapshotLiveHarnessPools()
	}
	return nil
}
