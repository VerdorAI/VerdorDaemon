package harness

import (
	"context"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 导出依赖注入与驱动契约接口
// ==============================

// DriverDeps 向所有执行引擎驱动注入共享的宿主机运行时基础设施。
type DriverDeps struct {
	Config          contracts.ConfigManager         // 全局配置管理器；为 nil 时驱动与注册表按默认空配置处理
	Supervisor      *supervisor.ProcessSupervisor   // 受管子进程监管器，负责进程组隔离与清理；为 nil 时由具体外部驱动按需回退至纯内存监管器
	AuthTerminal    contracts.AuthTerminalRunner    // 可选交互认证终端运行器（由 internal/background 实现、经 contracts 反转注入）
	ManagedTerminal contracts.ManagedTerminalRunner // 可选 ACP 客户端只读终端代管器（由 internal/background 实现、经 contracts 反转注入）
}

// ProviderIDDriver 为具备独立逻辑助手标识（design/0046）的 [Driver] 提供可选扩展接口。
// 未实现该接口的存量驱动或测试替身将由 [Registry] 自动按 [contracts.ProviderIDForHarnessKind] 映射默认标识。
type ProviderIDDriver interface {
	// ProviderID 返回全局唯一的规范逻辑助手标识（如 "gemini"、"kimi-code"、"antigravity"、"custom:my-agent"）。
	ProviderID() string
}

// CatalogOrderDriver 为精选目录驱动提供可选稳定展示顺位，供 [Registry.ListHarnesses] 确定性排序。
type CatalogOrderDriver interface {
	// CatalogOrder 返回该驱动在同分组/同层级内的确定性顺位（越小越靠前）。
	CatalogOrder() int
}

// Driver 是具体执行引擎适配器（如 ACP、Antigravity、Pi）必须实现的统一契约，
// 并通过 [NewRegistry] 或 [Registry.Register] 挂载至 [Registry]。
type Driver interface {
	// Kind 返回当前驱动负责管理的唯一执行引擎枚举标识；不应返回 HARNESS_KIND_UNSPECIFIED。
	Kind() corev1.HarnessKind

	// Probe 探测当前宿主机环境下该执行引擎的二进制、版本、协议与运行能力快照。
	// 当 cfg 为 nil 时视为使用默认启用配置；探测不得因环境缺失而触发其他引擎的静默回退。
	Probe(ctx context.Context, cfg *contracts.HarnessConfigEntry) *corev1.HarnessInfo

	// Open 根据会话选项、引擎配置与共享依赖启动底层运行时并建立可用的 [contracts.HarnessSession]。
	// 传入的 cfg 为注册表深拷贝副本（可能为 nil）；返回后的会话资源生命周期由调用方通过 Close 负责收敛。
	Open(ctx context.Context, opts contracts.OpenSessionOptions, cfg *contracts.HarnessConfigEntry, deps DriverDeps) (contracts.HarnessSession, error)
}

// WarmupDriver 为支持建会前无副作用探测模型列表、Effort（思考深度）与运行模式选项的 [Driver] 提供可选扩展接口。
type WarmupDriver interface {
	// Warmup 在隔离临时目录内轻量探测该引擎的实时动态配置项，随后立即回收所有临时子进程与磁盘残留。
	Warmup(ctx context.Context, cfg *contracts.HarnessConfigEntry, opts map[string]string, deps DriverDeps) (*contracts.WarmupResult, error)
}

// AccountWarmupDriver 为支持按隔离账号维度建会前预热的 [Driver] 提供可选扩展接口（design/0068）。
type AccountWarmupDriver interface {
	// WarmupAccount 在目标账号隔离配置下轻量探测实时模型与配置项。
	WarmupAccount(ctx context.Context, cfg *contracts.HarnessConfigEntry, opts map[string]string, account *contracts.ResolvedHarnessAccount, deps DriverDeps) (*contracts.WarmupResult, error)
}

// AccountPoolInvalidatableDriver 为支持按单个账号精准驱逐连接桶的 [Driver] 提供可选扩展接口（design/0068）。
type AccountPoolInvalidatableDriver interface {
	// InvalidateAccountPool 仅将归属 accountID 的连接桶标记为 draining 并回收空置连接，绝不波及同引擎其他账号。
	InvalidateAccountPool(accountID string)
}

// AccountQuotaProbeDriver 为支持按 (provider_id, account_id) 独立探测订阅配额的 [Driver] 提供可选扩展接口（design/0068）。
type AccountQuotaProbeDriver interface {
	// ProbeAccountQuota 在目标账号隔离凭据上下文中只读探测订阅配额。
	ProbeAccountQuota(ctx context.Context, cfg *contracts.HarnessConfigEntry, account *contracts.ResolvedHarnessAccount, deps DriverDeps) (*corev1.ProviderQuotaSnapshot, error)
}

// PoolInvalidatableDriver 为内部维护共享连接池（如 ACP 按桶复用池）的 [Driver]
// 提供可选的池失效与停机优雅清理扩展接口，供 [Registry.InvalidateKind] 与 [Registry.Close] 联动调度。
type PoolInvalidatableDriver interface {
	// InvalidatePool 将当前连接池内所有存量连接标记为 draining，停止向旧桶接纳新会话并回收当下已空置的连接，
	// 绝不强杀正在运行中的活跃逻辑会话。
	InvalidatePool()

	// ClosePool 优雅关闭连接池内的全部连接并终止受管外部子进程。
	ClosePool(ctx context.Context) error
}

// PoolStatsDriver 为内部维护共享连接池的 [Driver] 提供存活进程统计与空置回收扩展接口，
// 供 [Registry] 聚合实现 [contracts.HarnessPoolController]。
type PoolStatsDriver interface {
	// LivePooledProcessCount 返回当前驱动共享连接池中存活的外部 OS 进程总数。
	LivePooledProcessCount() int

	// EvictIdlePooledProcesses 回收所有空置超过 idleTTL 的共享池进程；
	// 当 forceCount > 0 时按最久空置优先额外回收至多 forceCount 个已无活跃逻辑会话的空桶进程，
	// 返回本次实际终止回收的外部进程数量。
	EvictIdlePooledProcesses(ctx context.Context, idleTTL time.Duration, forceCount int) int
}

// PoolHealthDriver 为内部维护共享连接池的 [Driver] 提供按文件描述符水位排空与紧急强杀扩展接口，
// 供 [Registry] 聚合实现 [contracts.HarnessPoolHealthGovernor]。
type PoolHealthDriver interface {
	// InspectAndReclaimPooledFDs 巡检共享池外部进程 FD 水位，标记超标连接为 draining 并回收空置连接。
	InspectAndReclaimPooledFDs(ctx context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus

	// ForceClosePooledProcess 强制关闭指定 processKey 对应的失控共享池子进程。
	ForceClosePooledProcess(ctx context.Context, processKey string) bool
}

// QuotaProbeDriver 为支持读取上游订阅限额的外部引擎 [Driver] 提供可选能力接口（design/0056 §三.3）。
// 未实现该接口的驱动自动由 UsageQuotaManager 归入本地消耗统计路径，不强迫实现空方法。
type QuotaProbeDriver interface {
	// ProbeQuota 使用本机已登录凭据或热连接读取该智能体当前订阅配额（只读、零 Token 消耗）。
	// 实现方严禁在返回的 ProviderQuotaSnapshot 或 error 中包含明文凭据、Authorization 头或完整 Cookie。
	ProbeQuota(ctx context.Context, cfg *contracts.HarnessConfigEntry, deps DriverDeps) (*corev1.ProviderQuotaSnapshot, error)
}

// ContinuationDriver 为参与跨渠道对话接续的执行引擎 [Driver] 提供可选能力接口（design/0050 §2.5）。
// 未实现该接口的驱动默认仅支持模型选择器只读预览，禁止作为跨渠道接续目标启用。
type ContinuationDriver interface {
	// ResolveContinuationTarget 解析并校验本次接续目标的实际接收方、稳定无凭据命名空间键与上下文窗口预算。
	ResolveContinuationTarget(
		ctx context.Context,
		spec contracts.ContinuationTargetSpec,
		cfg *contracts.HarnessConfigEntry,
		deps DriverDeps,
	) (*contracts.ResolvedContinuationTarget, error)

	// ReconcileContinuationTurn 在首轮投递状态未知（断线/崩溃恢复）时查询目标是否已接纳指定 operationID。
	// 不支持远端查询的驱动返回 [contracts.ErrUnsupported]，由上层进入人工核对隔离态。
	ReconcileContinuationTurn(
		ctx context.Context,
		target contracts.ContinuationReconcileTarget,
		cfg *contracts.HarnessConfigEntry,
		deps DriverDeps,
	) (contracts.ContinuationReconcileOutcome, error)
}
