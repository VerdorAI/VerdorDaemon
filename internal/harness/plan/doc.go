// Package plan 为多执行引擎的任务与步骤进度提供纯 Go 零第三方依赖薄封装状态机与协议适配器。
//
// 本包承接 design/0075 与 research/0044，
// 沿用 design/0039 与 design/0054 的「Daemon 极薄核心包 + 分 Harness 专用策略」范式，
// 负责将 Claude Code、Codex、Antigravity、Pi Coding Agent、通用 ACP 与内生 Bamboo
// 在运行期上报的异构任务与步骤进度统一归约为规范五态快照，
// 再经事件发射器交由 SessionActor 持久化并向多端推送单一权威视图。
//
// # 五态步骤模型与双形态隔离
//
// [EntryStatus] 定义规范五态枚举：[StatusPending]、[StatusInProgress]、[StatusCompleted]、
// [StatusSkipped] 与 [StatusFailed]，
// 通过 [NormalizeStatus] 兼容各引擎的异构别名（如 Codex 的 camelCase inProgress 与 Antigravity 的 done）。
//
// [PlanKind] 将结构化执行步骤清单（[KindChecklist]）与自由文本规划提案正文（[KindMarkdown]）严格分槽隔离，
// 避免 Codex PlanThreadItem 或 ACP Markdown 提案污染进度条清单视图。
//
// # 权威源优先级与回合高水位
//
// [SourceTier] 定义四档单调权威优先级，数值越高越权威：
//
//   - [SourceProtocolNative]（40）：原生协议通知或内生权威工具（如 ACP plan/plan_update、
//     Codex turn/plan/updated、Bamboo 内置 update_steps）；
//   - [SourceBridgeExtension]（30）：由幽篁桥接扩展托管注入的工具（如 Pi verdor_bridge.mjs）；
//   - [SourceToolStructured]（20）：从工具入参或返回载荷提取的结构化步骤（如 update_steps、
//     TodoWrite、TaskCreate/TaskUpdate、todo.ts）；
//   - [SourceWidgetHeuristic]（10）：从扩展文本 Widget 启发式解析的复选框进度（如 Pi setWidget）。
//
// [Tracker] 按 `(SubagentID, PlanID)` 槽位维护当前回合已见最高来源优先级，
// 同一槽位在当前回合收到更高优先级更新后，后续更低优先级更新自动静默忽略，
// 彻底消除协议通知与工具调用双发导致的列表闪烁或状态倒退；
// 每次新回合经 [Tracker.BeginTurn] 重置高水位，避免跨轮切换策略后锁死。
//
// # 核心类型与调用路径
//
// 各执行引擎会话在运行期持有轻量 [Tracker]（Claude Code 与 pi-tasks 额外挂载 [ClaudeTaskTracker]）：
//
//   - 回合开始时调用 [Tracker.BeginTurn] 绑定回合标识并重置回合高水位；
//   - 驱动按自身协议选用 [ClaudeTaskTracker]、[NormalizeCodexPlan]、[NormalizeCodexMarkdownPlan]、
//     [ParseToolPlan] 或 [ParsePiWidget] 提取规范化 [Snapshot]；
//   - 将快照交给 [Tracker.ApplyReplace] 或 [Tracker.ApplyRemove] 归约去重，
//     仅当返回值 changed 为 true 时通过 [Snapshot.ToContract] 转为 [contracts.PlanSnapshot] 对外发射；
//   - 会话休眠唤醒、原位回退（Rollback）或重做（Redo）后，
//     调用 [Tracker.SyncFromProto] 与 [ClaudeTaskTracker.Seed] 以持久化的 [corev1.SessionPlanSnapshot] 列表重灌状态基线。
//
// # 容量硬上限、显式清空与等价防抖
//
// [Tracker.ApplyReplace] 在落槽前强制执行统一容量与字符护栏：
// 单会话最多保留 [MaxPlansPerSession]（16）个活跃槽位（超限时优先淘汰最旧的非默认槽位），
// 单计划最多保留 [MaxEntriesPerPlan]（100）条步骤，
// 并对标题、说明、详情与 Markdown 正文按 UTF-8 字符数执行安全截断（[MaxTitleRunes]、
// [MaxExplanationRunes]、[MaxDescriptionRunes]、[MaxMarkdownRunes]）。
//
// 遵循 M06 显式清空语义，[KindChecklist] 收到空步骤数组或显式 Removed 标记时等价触发槽位移除，
// 并输出 Removed=true 快照（若槽位原本不存在则静默跳过避免无意义空转）。
// 对同一槽位内容完全等价（忽略时间戳与修订号）的重复更新直接防抖跳过，不产生多余事件。
//
// # 并发安全与依赖边界
//
// [Tracker] 与 [ClaudeTaskTracker] 全部导出方法均并发安全，
// 内部不启动任何后台 goroutine，不持有外部 I/O 资源，所有入参与返回值均为独立深拷贝。
//
// 依据 spec/0002 与 VerdorDaemon 架构分层约束，本包仅依赖 Go 标准库、
// `internal/contracts` 与 `gen/verdor/core/v1`，严禁引入任何外部第三方依赖或上层守护进程包。
package plan
