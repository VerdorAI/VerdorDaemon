// Package bgtrack 为多执行引擎异步后台命令、定时调度与外部只读日志采集提供纯内存薄封装状态机。
//
// 本包承接 design/0081 与 research/0045，沿用 design/0039 的薄封装归约范式，
// 负责将 Antigravity、Claude Code、Codex、Pi 与通用 ACP 驱动在运行期观测到的后台长耗时命令、
// 守护进程、监听任务、延时等待与定时调度统一归约为 [corev1.BackgroundTaskSummary] 规范摘要、
// 只读日志分片与 [corev1.TaskTimelineEvent] 结构化时间线事件。
//
// # 核心类型与调用路径
//
// [NewTracker] 按 [TrackerOptions] 为单个执行引擎会话创建并发安全的 [Tracker] 实例。
// 驱动层可直接将事件发射器的回调注入 [TrackerOptions.OnTaskUpdated]、[TrackerOptions.OnLogChunk]
// 与 [TrackerOptions.OnTimelineEvent]：
//
//   - 普通同步命令经 [Tracker.StartPendingCommand] 进入待晋升态，由按需单次定时器驱动 10 秒晋升；
//   - 显式异步、守护进程、监听或定时任务通过 [Tracker.StartPendingCommand]（Immediate=true）或
//     [Tracker.UpsertImmediate] 以 0 延迟立即建档并广播；
//   - 增量字节流、周期快照与智能体交互轨迹分别通过 [Tracker.AppendOutput]、
//     [Tracker.AppendDeduplicatedLogSnapshot] 与 [Tracker.AppendAgentInputMarker] 汇入只读日志；
//   - 外部日志文件（如 Claude output_file 或 Pi fullOutputPath）通过 [Tracker.TailExternalLogFile]
//     经 [SafeFileTailer] 安全增量读取并归档；
//   - 命令或计划结束时调用 [Tracker.FinishCommand]，会话关闭时调用 [Tracker.Close] 释放全部挂起定时器。
//
// # 10 秒晋升与首段预缓冲
//
// 为避免短耗时常规命令（含 Codex unifiedExec 短命令、偶发命中本地 URL 文本或大输出溢出至外部文件的短命令）
// 刷爆实况看板与持久化存储，[Tracker.StartPendingCommand] 默认不立即发事件，
// 而在内存内为该命令维护默认 [DefaultPrePromoteBufferBytes]（64 KiB）的有界首段输出缓冲
// 与有界预晋升时间线事件缓冲，并通过可注入的 [Clock.AfterFunc] 挂接单次定时器
// （默认 [DefaultPromoteAfter] 即 10 秒，可经 [ParsePromoteAfter] 解析 `bgtrack_promote_after_ms`
// 并钳位至 [MinPromoteAfter] 到 [MaxPromoteAfter]）。空闲态零常驻 goroutine：
//
//   - 若命令在阈值内结束，[Tracker.FinishCommand] 立即停止定时器并销毁内存槽，产生零事件与零噪音；
//   - 输出中经 [DetectLocalURL] 识别到本地监听地址或外部日志文件增量读取均仅记录元数据与首段缓冲，
//     绝不提前突破 10 秒晋升门禁；
//   - 若阈值到期仍未结束（即便期间无任何输出），或由显式后台/守护路径触发 [Tracker.PromoteNow]，
//     状态机将原子晋升该任务，先发出任务摘要更新，紧接着补发全部已暂存首段日志与时间线事件，
//     确保前 10 秒关键信息零丢失。
//
// 单元测试可注入并发安全的 [FakeClock]，通过 [FakeClock.Advance] 同步确定性推进时间，无需真实等待。
//
// # 来源分层去重与子代理隔离
//
// 本包以 [SourceTier] 定义三级权威优先级：[SourceACPManaged] > [SourceProtocolNative] > [SourceToolObserved]。
// 同一工具调用被 ACP 客户端终端代管后，通过 [Tracker.MarkACPManaged] 注册高水位占位，
// 自动压制低优先级工具旁路防止看板双影；已由协议原生事件接管的槽位亦拒绝被低优先级旁路覆盖核心状态，
// 仅合并非空补充字段（如 ToolCallId、DetectedLocalUrl）。
//
// 依据 design/0038 与 design/0081 的职责分流红线，[IsSubagentToolName] 与 [IsSubagentTaskType]
// 严格识别各类子代理委派工具与子代理任务类型，确保子代理只归口「智能体」视图而绝不混入后台任务列表。
//
// # 外部日志安全采集边界
//
// [SafeFileTailer] 对全部授权根目录（默认合并系统临时目录及存在的 `/tmp`）先执行 `filepath.EvalSymlinks`
// 规范化，原生兼容 macOS `/tmp -> /private/tmp` 与 `/var -> /private/var` 软链布局；
// 读取目标路径时仅对祖先根前缀做受控规范映射并拒绝相对路径、NUL 字节与 `..` 路径穿越，
// 随后借助 Go 1.26 `os.OpenRoot` 在内核级 `openat` 边界内逐段 `Lstat` 校验并二次确认 `IsRegular`，
// 彻底阻断根内符号链接逃逸、目录、命名管道（FIFO）、设备文件与 Unix 套接字；
// 支持外部日志实时轮询采尾、O(1) 大小探测（供子代理温态复燃判定）与收窄后的 Claude 非凭据子目录白名单；
// 文件被外部引擎提前删除时平滑返回无错，文件被截断重建时自动从偏移 0 重读；
// 槽位合并或被 ACP 代管接管时自动补发终态帧，避免遗留伪活跃态阻塞会话休眠。
//
// # 并发、能力红线与依赖边界
//
// [Tracker] 与 [FakeClock] 全部导出方法均并发安全，且所有外部回调严格在释放内部互斥锁后触发，
// 杜绝重入与锁序死锁。本包产出的全部外部任务摘要一律强制执行最小权限只读边界
// （`CanWriteInput=false`、`CanResizeViewport=false`）；
// 仅具备协议原生单任务直停能力的活跃 Claude Code 后台命令（已绑定非空 `ExternalTaskId`）
// 开放 `CanStopDirectly=true`（不中断对话直发 `stop_task`），其余活跃外部任务置
// `CanRequestAgentStop=true`，终态四项能力位全部归零。
//
// 依据 spec/0002 与 VerdorDaemon 分层架构红线，本包仅依赖 Go 标准库、
// `gen/verdor/core/v1` 与 `internal/contracts`，严禁引入 `internal/background`、
// `internal/daemon`、`internal/storage`、`internal/automation` 或任何新增第三方依赖。
package bgtrack
