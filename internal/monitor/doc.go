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
//   - macOS（darwin）：经 `unix.SysctlUint64("hw.tbfrequency")` 与 `SYS_PROC_INFO(PROC_PIDTASKALLINFO)`、
//     `kern.proc.pgrp` 纯 Go 零 CGO 采集，绝不调用需要 CGO 的 `mach_timebase_info`；
//   - Linux（linux）：解析 `/proc/self/auxv` 的 `AT_CLKTCK` 与 `/proc/<pid>/stat`（先以 `LastIndexByte(')')`
//     定位进程名尾括号再切分字段），子进程优先递归读取 `/proc/<pid>/task/<pid>/children`；
//   - Windows（windows）：经 `golang.org/x/sys/windows` 与 [supervisor.ProcessSupervisor.GroupProcessIDs]
//     结合单次 `CreateToolhelp32Snapshot` 完成 Job Object 与非 Job 子树采样。
//
// # 并发与安全边界
//
// [Sampler] 的所有导出方法均可安全并发调用。两源 Join 在完全无锁外溢的前提下执行，绝不在持有子系统锁期间
// 触发任何操作系统采样调用；展示标题、项目名与隔离桶标签在输出前统一经 `internal/redact` 脱敏，
// 进程列表与智能体列表分别施加 256 / 128 条有界截断并在发生裁剪时标记 `truncated = true`。
package monitor
