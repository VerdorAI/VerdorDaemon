package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 开放接口：原生任务管理器只读运行时监控契约（design/0101）
// ==============================

// RuntimeMonitor 定义 Verdor 内部原生任务管理器的只读运行时快照与按需流订阅契约。
//
// 该接口由 internal/monitor.Sampler 实现并经 internal/app 注入 internal/daemon.NodeServerConfig，
// 使 internal/daemon 严格保持单向依赖 internal/contracts，严禁直接导入 internal/monitor 或 internal/supervisor。
// 所有方法均严守物理只读语义，绝不提供终止进程、关闭协程或强停智能体操作。
type RuntimeMonitor interface {
	// GetSnapshot 返回当前节点的一次完整只读运行时观测快照。
	GetSnapshot(ctx context.Context, includeChildProcesses bool) (*corev1.RuntimeMonitorSnapshot, error)
	// Subscribe 按请求的采样周期订阅实时只读快照流，返回容量有界（drop-oldest）的快照通道与幂等取消函数。
	// 当最后一个订阅者取消或 ctx 结束时，底层采样循环立即收敛退出实现零后台能耗。
	Subscribe(ctx context.Context, intervalMs uint32, includeChildProcesses bool) (<-chan *corev1.RuntimeMonitorSnapshot, func(), error)
	// SampleLocalClientProcesses 仅面向本机 UDS/Named Pipe 调用方，严格限定在 callerPID 及其子孙进程树内
	// 执行只读原生内存与归一化 CPU% 采样（Windows PrivateWorkingSet / macOS phys_footprint / Linux RSS）。
	SampleLocalClientProcesses(ctx context.Context, callerPID int, pids []int) (*corev1.SampleLocalClientProcessesResponse, error)
}

// PooledHarnessSnapshot 描述一条存活中的池化外部智能体进程连接（如 acpMuxPool / codexMuxPool）的只读快照。
//
// 仅承载驱动层权威持有的连接与进程元数据，会话标题、模型与审批状态由 internal/monitor
// 锁外与 [SessionPoolRuntimeStats] 进行两源无锁 Join 补全，避免驱动层与 daemon 层耦合。
type PooledHarnessSnapshot struct {
	InstanceID            string                         // 进程池连接稳定标识（如 "codex-pool:1" / "acp-pool:antigravity:2"）
	HarnessKind           corev1.HarnessKind             // 底层引擎类型
	ProviderID            string                         // 规范供应方标识（如 "codex" / "antigravity" / "custom:foo"）
	DisplayName           string                         // 面向用户的只读引擎显示名
	AccountLabel          string                         // 脱敏账号标识（如 "本机默认" / "工作号"）
	Lifecycle             corev1.HarnessRuntimeLifecycle // ACTIVE / IDLE / DRAINING
	PID                   int                            // 池根进程 PID
	PGID                  int                            // 池根进程组 PGID
	SoftMaxFDs            int32                          // 进程池软 FD 阈值（0 表示未配置）
	BucketScopeLabel      string                         // 脱敏隔离桶摘要（经 redact 清洗，严禁含密钥）
	StartedUnixMs         int64                          // 进程启动 Unix 毫秒时间戳
	IdleSinceUnixMs       int64                          // 进入空闲待休眠状态的 Unix 毫秒时间戳（活跃时为 0）
	CumulativeSessions    uint32                         // 该池进程累计承接过的会话总数
	BoundSessionIDs       []string                       // 当前绑定在该池连接上的 Verdor 会话 ID 列表
	IsEphemeralPlatform   bool                           // true 时标识 design/0092 Purpose="ephemeral" 平台高阶能力专桶
	EphemeralActiveCount  uint32                         // 平台临时专桶当前正在执行的无存储槽任务数
	EstimatedGoroutines   uint32                         // 该池连接估算持有的常驻 I/O 协程数（0 时由采样器按默认值补齐）
}

// HarnessRuntimeSnapshotProvider 由 internal/harness.Registry 与支持按桶复用池的驱动实现，
// 用于在锁外导出当前存活的池化智能体连接快照。
//
// 注意：internal/harness.StrategyDriver 必须显式实现并转发本接口，确保被包裹的 CodexDriver /
// ClaudeCodeDriver 等多策略驱动不被外层包装吞没。
type HarnessRuntimeSnapshotProvider interface {
	// SnapshotLiveHarnessPools 拷贝并返回当前全部存活池化连接的轻量只读快照（绝不在锁内执行系统调用）。
	SnapshotLiveHarnessPools() []PooledHarnessSnapshot
}

// RuntimeProcessInspector 由持有独占外部子进程的 [HarnessSession]（如 Claude Code、Pi、独占 ACP、
// Antigravity 流会话）可选实现，用于在锁外安全暴露其受管子进程 PID 与 PGID。
type RuntimeProcessInspector interface {
	// RuntimeProcessInfo 返回当前独占会话绑定的外部子进程 PID 与 PGID；无独立子进程时 ok 为 false。
	RuntimeProcessInfo() (pid int, pgid int, ok bool)
}

// ActiveSessionRuntimeInfo 描述一个驻留于内存中的活跃 SessionActor 只读运行元数据。
type ActiveSessionRuntimeInfo struct {
	SessionID         string             // 会话唯一 ID
	Title             string             // 脱敏会话标题
	ProjectLabel      string             // 脱敏项目显示名（仅末级目录/别名，不暴露敏感路径）
	HarnessKind       corev1.HarnessKind // 当前活跃段所属引擎类型
	ProviderID        string             // 规范供应方标识
	DisplayName       string             // 引擎可读展示名
	AccountLabel      string             // 脱敏账号标签
	ModelID           string             // 当前活跃模型 ID
	TurnState         string             // "running" | "waiting_approval" | "idle" | "error"
	IsSubSession      bool               // 是否为派生子会话
	ParentSessionID   string             // 父会话 ID（顶层会话为空）
	Archived          bool               // 是否已归档（用于精确区分未归档顶层活跃计数）
	LastActiveUnixMs  int64              // 最近活跃 Unix 毫秒时间戳
	StartedUnixMs     int64              // Actor 创建或独占进程启动时间戳
	ExclusivePID      int                // 独占外部引擎子进程 PID（池化或内生 Bamboo 时为 0）
	ExclusivePGID     int                // 独占外部引擎子进程 PGID（池化或内生 Bamboo 时为 0）
	WatchStreamCount  uint32             // 当前附着在该 Actor 上的 WatchSession 订阅流数
	HasActiveTurn     bool               // 是否正在运行回合
	HasActiveDelivery bool               // 是否有后台投递/队列协程
}

// SessionPoolRuntimeStats 汇总 DaemonCorePool 内存中的活跃会话、流订阅与休眠顶层会话统计。
type SessionPoolRuntimeStats struct {
	ActiveActors               []ActiveSessionRuntimeInfo // 全部内存活跃 SessionActor 只读拷贝
	ActiveTurnCount            uint32                     // 当前运行中回合总数
	WatchStreamCount           uint32                     // 全部活跃会话事件订阅流总数
	DormantTopLevelSessions    uint32                     // 未归档顶层休眠会话数（已钳位 >= 0 防 uint32 下溢）
	EstimatedSessionGoroutines uint32                     // 会话域估算活跃协程数
}

// SessionPoolRuntimeInspector 由 internal/daemon.DaemonCorePool 实现，
// 为 internal/monitor.Sampler 提供无锁外溢的活跃 Actor 与休眠对话基数。
type SessionPoolRuntimeInspector interface {
	// SnapshotRuntimePoolStats 返回当前 DaemonCorePool 的只读会话运行态统计。
	SnapshotRuntimePoolStats(ctx context.Context) SessionPoolRuntimeStats
}

// ExternalManagedProcessInfo 描述未经 ProcessSupervisor 托管（如 GrpcSupervisor 外部插件与
// stdioMCPClient 外部 MCP）但由 VerdorDaemon 直接拉起的子进程只读摘要。
type ExternalManagedProcessInfo struct {
	PID           int                           // 子进程 PID
	PGID          int                           // 子进程 PGID（若与 Daemon 同组，采样器将按 PPID 递归防双计）
	Category      corev1.ManagedProcessCategory // PLUGIN 或 EXTERNAL_MCP
	Label         string                        // 脱敏可读名称（如插件名或 MCP 服务名）
	ProviderID    string                        // 插件 ID 或 MCP 名称
	StartedUnixMs int64                         // 启动 Unix 毫秒时间戳
	StateLabel    string                        // "运行中" 等简洁状态标签
}

// ExternalProcessSnapshotProvider 由 internal/plugin.Broker 与 internal/mcpbridge.ExternalMCPPool 实现，
// 补齐未走 ProcessSupervisor 的外部插件与托管外部 stdio MCP 进程信息。
type ExternalProcessSnapshotProvider interface {
	// SnapshotExternalProcesses 返回当前存活的受管外部子进程只读快照列表。
	SnapshotExternalProcesses() []ExternalManagedProcessInfo
}

// SubsystemGoroutineCounter 由 background、plugin、mcpbridge、automation 等子系统实现，
// 提供 O(1) 无阻塞、零 STW 的运行域活跃协程数估算。
type SubsystemGoroutineCounter interface {
	// EstimatedGoroutineCount 返回当前子系统持有的估算活跃协程数。
	EstimatedGoroutineCount() uint32
}

// UnarchivedTopLevelSessionCounter 是 [Store] 的可选轻量扩展接口，用于只读统计未归档顶层会话总数，
// 供任务管理器核算休眠对话基数并避免全表扫描与 SubSession 引起的无符号下溢（design/0101）。
type UnarchivedTopLevelSessionCounter interface {
	// CountUnarchivedTopLevelSessions 返回 archived_unix_ms = 0 且为顶层会话（非派生子会话）的记录总数。
	CountUnarchivedTopLevelSessions(ctx context.Context) (uint32, error)
}
