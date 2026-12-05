package harness

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 导出依赖注入与驱动契约接口
// ==============================

// DriverDeps 向所有执行引擎驱动注入共享的宿主机运行时基础设施。
type DriverDeps struct {
	Config     contracts.ConfigManager       // 全局配置管理器；为 nil 时驱动与注册表按默认空配置处理
	Supervisor *supervisor.ProcessSupervisor // 受管子进程监管器，负责进程组隔离与清理；为 nil 时由具体外部驱动按需回退至纯内存监管器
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
