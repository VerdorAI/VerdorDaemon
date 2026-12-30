// Package monitor 提供 Verdor 内部原生任务管理器的纯 Go 零 CGO 只读运行时观测与进程树采样引擎。
//
// 本包承接 design/0101 与 spec/0010，在严守 `CGO_ENABLED=0` 基线且不引入任何未评审第三方监控库的前提下，
// 通过标准库与已登记的 `golang.org/x/sys` 采集宿主机 CPU/内存摘要、Go 协程六大运行域无冻结分布、
// 两源正交汇合的智能体进程与会话映射关系，以及受管与非 Supervisor 子进程树资源账本。
//
// # 核心类型与调用路径
//
// [NewSampler] 接收 [SamplerConfig] 并构造实现 [contracts.RuntimeMonitor] 的 [*Sampler]，
// 由唯一装配枢纽 `internal/app` 注入至 `internal/daemon.NodeServerConfig`。
// `internal/daemon` 仅依赖纯契约包 `internal/contracts`，绝不直接导入本包或 `internal/supervisor`。
//
//   - 单次观测：调用 [Sampler.GetSnapshot] 同步执行一帧全链路只读采样并返回 [*corev1.RuntimeMonitorSnapshot]；
//   - 持续观测：调用 [Sampler.Subscribe] 接入按需共享采样循环，返回容量为 2 的 drop-oldest 通道与幂等取消函数。
//
// # 物理只读与零后台能耗保证
//
// 本包所有导出接口与内部探针均严守物理只读语义，绝不提供任何终止进程、关闭协程、强停 Harness 或触发 GC 的能力。
// 当活跃订阅者数为 0 时，[Sampler] 彻底停止共享采样循环（0 定时器、0 后台协程、0 系统调用）；
// 当最后一个订阅者取消或上下文结束时，采样循环立即收敛退出。
//
// # 防双计与跨平台零 CGO 采集约束
//
//   - PGID 隔离护栏：仅当受管根进程满足 `pgid > 0 && pgid != daemonPID && pgid != daemonPGID` 时，
//     才按进程组聚合整组子孙进程；与 Daemon 共享 PGID 的外部插件（GrpcSupervisor）与外部 stdio MCP
//     子进程强制改按 PPID 递归归集，配合每帧全局 `seenPID` 集合彻底杜绝跨实体重复累加；
//   - 统一整机 CPU% 归一化口径：所有平台均按 `deltaCPU / (deltaWall * logicalCores) * 100` 计算并钳位至 `[0, 100]`，
//     与 Windows 任务管理器及 Electron `app.getAppMetrics()` 保持同一整机逻辑核心时间占比基准，避免跨源混加产生 N 倍错位；
//   - 零 STW Go 运行时采样：通过 Go 标准库 `runtime/metrics.Read` 读取堆/栈/GC 周期与停顿直方图，替代会触发 STW 的 `runtime.ReadMemStats`；
//   - macOS（darwin）：经 `unix.SysctlUint64("hw.tbfrequency")`、`SYS_PROC_INFO(PROC_PIDTASKALLINFO)` 与
//     `SYS_PROC_INFO(PROC_INFO_CALL_PIDRUSAGE=9, RUSAGE_INFO_V4)` 采集与活动监视器一致的 `ri_phys_footprint`（回退 RSS），
//     并单帧一次 `kern.proc.all` 构建 PPID/PGID 双索引且过滤 `SZOMB` 僵尸；
//   - Linux（linux）：解析 `/proc/self/auxv` 的 `AT_CLKTCK`、`/proc/stat` `btime`（计算 `StartedUnixMs`）、
//     `/sys/devices/system/cpu/online`、cgroup v2 `memory.max` 与 `/proc/<pid>/stat`（过滤 `Z`/`X` 僵尸），
//     子进程遍历 `/proc/<pid>/task/*/children` 并在部分失败时自动合并回退全表 PPID；
//   - Windows（windows）：经 `GetActiveProcessorCount(ALL_PROCESSOR_GROUPS)` 跨越 >64 核 Processor Groups，
//     优先采集 `PROCESS_MEMORY_COUNTERS_EX2.PrivateWorkingSetSize`（回退 `NtQueryInformationProcess(ProcessVmCounters)` 的
//     `VM_COUNTERS_EX2.PrivateWorkingSetSize` 及 `WorkingSetSize`）对齐任务管理器专用工作集，辅以 `GetProcessHandleCount`、
//     [supervisor.ProcessSupervisor.GroupProcessIDsWithStatus] 与带 `CreationTime` 防 PID 复用校验的 `CreateToolhelp32Snapshot`；
//   - 本机客户端进程树只读采样（`SampleLocalClientProcesses`）：严格限定 `OriginLocalUDS` 与内核核验对端进程树内，
//     为桌面端 Electron 与原生助手提供与宿主机完全一致的原生内存与归一化 CPU% 指标。
//
// # 并发与安全边界
//
// [Sampler] 的所有导出方法均可安全并发调用。两源 Join 在完全无锁外溢的前提下执行，绝不在持有子系统锁期间
// 触发任何操作系统采样调用；展示标题、项目名与隔离桶标签在输出前统一经 `internal/redact` 脱敏，
// 进程列表与智能体列表分别施加 256 / 128 条有界截断并在发生裁剪时标记 `truncated = true`。
package monitor
