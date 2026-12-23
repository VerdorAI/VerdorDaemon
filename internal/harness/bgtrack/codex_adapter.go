package bgtrack

import (
	"fmt"
	"strings"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出 OpenAI Codex 后台任务与延时适配器
// ==============================

// CodexAdapter 将 OpenAI Codex 原生 `app-server` v2 协议中的 `commandExecution`
// （含 `processId` 与 `source` 聚类）、`outputDelta`、`terminalInteraction` 与 `sleep`
// 延时项归约至 [Tracker]（design/0081 & research/0045）。
//
// 核心归约语义：
//
//   - 凡 `source` 为 `unifiedExecStartup` / `unifiedExecInteraction` 或归属同一持久 `processId`
//     的连续命令交互均聚类至同一主键 `codex:proc:<processId>`，绝不产生重复卡片；
//   - 所有命令执行（包括 `unifiedExecStartup` / `unifiedExecInteraction`、`source="agent"` 与 `"userShell"`）
//     统一受 10 秒按需晋升门禁约束，未满 10 秒结束的命令按短执行静默回收，绝不因 Codex 默认走 unifiedExec 而刷屏；
//   - `unifiedExec` 槽位收到 `item/completed` 时若 `exitCode == nil` 且 `status` 非 `"failed"` / `"declined"`，
//     说明底层持久 PTY 进程仍在后台运行，必须保持存活（未晋升则继续等待 10 秒计时器到期后晋升，
//     已晋升则保持 [corev1.TaskStatus_TASK_STATUS_RUNNING]）；仅当收到非空 `exitCode` 或失败/拒绝终态时才收敛为终态；
//   - `sleep` 延时项以 0 延迟映射为 [corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER]。
type CodexAdapter struct {
	tracker *Tracker

	mu               sync.Mutex
	itemToSlot       map[string]string // itemId -> 聚类槽位主键（codex:proc:<processId> 或 itemId）
	unifiedExecSlots map[string]bool   // slotKey -> 是否归属 unifiedExec 持久进程聚类槽
	itemEmittedTail  map[string]string // itemId -> 已通过 outputDelta 写入的近期文本窗口（用于与 aggregatedOutput 去重）
}

// NewCodexAdapter 创建绑定至 tracker 的 [CodexAdapter] 实例。
// 允许 tracker 为 nil，此时所有方法均为空操作。
func NewCodexAdapter(tracker *Tracker) *CodexAdapter {
	return &CodexAdapter{
		tracker:          tracker,
		itemToSlot:       make(map[string]string),
		unifiedExecSlots: make(map[string]bool),
		itemEmittedTail:  make(map[string]string),
	}
}

// OnCommandStarted 消费 Codex `item/started(type="commandExecution")` 通知。
//
// 无论 `source` 为 `unifiedExecStartup` / `unifiedExecInteraction` 还是普通 `agent` / `userShell`，
// 均按 `codex:proc:<processId>`（或回退 `itemID`）聚类并统一进入 10 秒按需晋升门禁；
// 对已有槽位的后续交互会自动复用原槽并绑定 `itemID` 别名，保留首次启动命令与原始晋升计时。
func (a *CodexAdapter) OnCommandStarted(itemID, processID, source, command, _ string) {
	if a == nil || a.tracker == nil {
		return
	}
	iid := strings.TrimSpace(itemID)
	pid := strings.TrimSpace(processID)
	src := strings.TrimSpace(source)
	cmd := strings.TrimSpace(command)

	slotKey := codexSlotKey(iid, pid)
	if slotKey == "" {
		return
	}

	isUnifiedSource := isCodexUnifiedExecSource(src)

	a.mu.Lock()
	if iid != "" {
		a.itemToSlot[iid] = slotKey
		delete(a.itemEmittedTail, iid)
	}
	isUnified := isUnifiedSource || a.unifiedExecSlots[slotKey]
	if isUnified {
		a.unifiedExecSlots[slotKey] = true
	}
	a.mu.Unlock()

	kind := codexCommandKind(src)
	if isUnified {
		kind = "unified_exec"
	}

	a.tracker.StartPendingCommand(CommandStartSpec{
		Key:            slotKey,
		ExternalTaskID: firstNonEmpty(pid, iid),
		ToolCallID:     iid,
		Title:          cmd,
		Kind:           kind,
		Command:        cmd,
		SourceEngine:   codexSourceEngine,
		SourceTier:     SourceProtocolNative,
		Immediate:      false,
	})
}

// OnCommandOutputDelta 消费 Codex `item/commandExecution/outputDelta` 实时输出增量通知。
func (a *CodexAdapter) OnCommandOutputDelta(itemID, processID, delta string) {
	if a == nil || a.tracker == nil || delta == "" {
		return
	}
	iid := strings.TrimSpace(itemID)
	pid := strings.TrimSpace(processID)

	slotKey := a.resolveSlotKey(iid, pid)
	if slotKey == "" {
		return
	}

	if iid != "" {
		a.mu.Lock()
		a.itemEmittedTail[iid] = retainTailString(a.itemEmittedTail[iid]+delta, snapshotHistoryCapBytes)
		a.mu.Unlock()
	}
	a.tracker.AppendOutput(slotKey, []byte(delta))
}

// OnTerminalInteraction 消费 Codex `item/commandExecution/terminalInteraction` 通知。
// 始终遵循 10 秒晋升门禁而不提前晋升：若对应 `processId` 槽位尚未建立则先进入待晋升态，
// 已建立则复用原槽并绑定 `itemId` 别名；随后向只读日志写入 `[智能体输入] <stdin>` 分隔记录
// 并追加 `"interaction"` 时间线事件（未满 10 秒时暂存于预晋升缓冲，满 10 秒后原子补发）。
func (a *CodexAdapter) OnTerminalInteraction(itemID, processID, stdin string) {
	if a == nil || a.tracker == nil {
		return
	}
	iid := strings.TrimSpace(itemID)
	pid := strings.TrimSpace(processID)

	slotKey := a.resolveSlotKey(iid, pid)
	if slotKey == "" {
		return
	}

	a.mu.Lock()
	if iid != "" {
		a.itemToSlot[iid] = slotKey
	}
	a.unifiedExecSlots[slotKey] = true
	a.mu.Unlock()

	// 确保槽位存在且绑定 itemId 别名，但不破坏既有命令标题或绕过 10s 晋升门禁。
	a.tracker.StartPendingCommand(CommandStartSpec{
		Key:            slotKey,
		ExternalTaskID: firstNonEmpty(pid, iid),
		ToolCallID:     iid,
		Kind:           "unified_exec",
		SourceEngine:   codexSourceEngine,
		SourceTier:     SourceProtocolNative,
		Immediate:      false,
	})

	if stdin != "" {
		a.tracker.AppendAgentInputMarker(slotKey, stdin)
		display := strings.TrimRight(stdin, "\r\n")
		if display == "" {
			display = "<Enter>"
		}
		a.tracker.AppendTimelineEvent(slotKey, &corev1.TaskTimelineEvent{
			Kind:    "interaction",
			Summary: "[智能体输入] " + display,
			Detail:  stdin,
		})
	}
}

// OnCommandCompleted 消费 Codex `item/completed(type="commandExecution")` 通知。
//
// 严格执行 design/0081 精确终态判据与 10 秒短执行过滤：
//   - 若槽位归属 `unifiedExec` 且 `exitCode == nil` 且 `status` 不为 `"failed"` / `"declined"`，
//     说明底层持久进程仍在后台存活：补写尚未输出过的尾部日志（未满 10s 暂存缓冲、已晋升实时直发），
//     保留槽位继续运行（不提前结束亦不提前晋升）；
//   - 当 `exitCode != nil` 或 `status` 为 `"failed"` / `"declined"` 时，交由 [Tracker.FinishCommand] 收敛
//     （未满 10s 自动静默回收零噪音；已晋升则收敛终态：`"failed"` -> `FAILED`，`"declined"` -> `CANCELLED`，
//     其余 -> `EXITED` 并附带真实 `exitCode`）。
func (a *CodexAdapter) OnCommandCompleted(itemID, processID, source, status string, exitCode *int32, aggregatedOutput string) {
	if a == nil || a.tracker == nil {
		return
	}
	iid := strings.TrimSpace(itemID)
	pid := strings.TrimSpace(processID)
	src := strings.TrimSpace(source)
	normStatus := strings.ToLower(strings.TrimSpace(status))

	slotKey := a.resolveSlotKey(iid, pid)
	if slotKey == "" {
		return
	}

	a.mu.Lock()
	isUnified := isCodexUnifiedExecSource(src) || a.unifiedExecSlots[slotKey]
	if isUnified {
		a.unifiedExecSlots[slotKey] = true
	}
	emitted := a.itemEmittedTail[iid]
	delete(a.itemEmittedTail, iid)
	a.mu.Unlock()

	stillRunningUnified := isUnified && exitCode == nil && normStatus != "failed" && normStatus != "declined"
	_, promoted := a.tracker.GetTask(slotKey)
	if aggregatedOutput != "" && (promoted || stillRunningUnified) {
		if tail := computeSnapshotDelta(emitted, aggregatedOutput); tail != "" {
			a.tracker.AppendOutput(slotKey, []byte(tail))
		}
	}

	// unifiedExec 持久进程仍在后台存活：仅在 exitCode 非空或明确失败/拒绝时才结束任务。
	if stillRunningUnified {
		return
	}

	finalStatus := mapCodexCommandFinalStatus(normStatus)
	reason := firstNonEmpty(normStatus, "completed")
	a.tracker.FinishCommand(slotKey, finalStatus, exitCode, reason, true)

	a.mu.Lock()
	delete(a.unifiedExecSlots, slotKey)
	a.mu.Unlock()
}

// OnSleepStarted 消费 Codex `item/started(type="sleep")` 延时等待项，以 0 延迟创建
// [corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER] 任务并记录 `"scheduled"` 时间线事件。
func (a *CodexAdapter) OnSleepStarted(itemID string, durationMs int64) {
	if a == nil || a.tracker == nil {
		return
	}
	iid := strings.TrimSpace(itemID)
	if iid == "" {
		return
	}
	if durationMs < 0 {
		durationMs = 0
	}

	expr := formatSleepDurationExpr(durationMs)
	nowMs := a.tracker.clock.NowUnixMs()
	nextFire := nowMs + durationMs

	a.tracker.UpsertImmediate(ImmediateTaskSpec{
		Key:            iid,
		ExternalTaskID: iid,
		ToolCallID:     iid,
		Category:       corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
		Status:         corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		Title:          "等待 " + expr,
		Kind:           "sleep",
		Command:        "sleep " + expr,
		ScheduleMeta: &corev1.TaskScheduleMeta{
			Kind:           "sleep",
			Expression:     expr,
			Recurring:      false,
			Durable:        false,
			NextFireUnixMs: nextFire,
			MaxIterations:  1,
		},
		SourceEngine: codexSourceEngine,
		SourceTier:   SourceProtocolNative,
	})
	a.tracker.AppendTimelineEvent(iid, &corev1.TaskTimelineEvent{
		Kind:    "scheduled",
		Summary: "延时等待 " + expr,
	})
}

// OnSleepCompleted 消费 Codex `item/completed(type="sleep")` 通知，收敛为终态并追加完成时间线事件。
func (a *CodexAdapter) OnSleepCompleted(itemID, status string) {
	if a == nil || a.tracker == nil {
		return
	}
	iid := strings.TrimSpace(itemID)
	if iid == "" {
		return
	}

	normStatus := strings.ToLower(strings.TrimSpace(status))
	var (
		finalStatus corev1.TaskStatus
		evKind      string
		evSummary   string
	)
	switch normStatus {
	case "failed", "error":
		finalStatus = corev1.TaskStatus_TASK_STATUS_FAILED
		evKind = "failed"
		evSummary = "延时等待失败"
	case "declined", "cancelled", "canceled", "interrupted", "aborted":
		finalStatus = corev1.TaskStatus_TASK_STATUS_CANCELLED
		evKind = "cancelled"
		evSummary = "延时等待已取消"
	default:
		finalStatus = corev1.TaskStatus_TASK_STATUS_EXITED
		evKind = "completed"
		evSummary = "延时等待已完成"
	}

	a.tracker.AppendTimelineEvent(iid, &corev1.TaskTimelineEvent{
		Kind:    evKind,
		Summary: evSummary,
		Detail:  firstNonEmpty(normStatus, "completed"),
	})
	a.tracker.FinishCommand(iid, finalStatus, nil, firstNonEmpty(normStatus, "completed"), true)
}

// ==============================
// 私有槽位聚类、状态映射与时长格式化辅助
// ==============================

const (
	codexSourceEngine  = "codex"
	codexProcKeyPrefix = "codex:proc:"
)

func codexSlotKey(itemID, processID string) string {
	if processID != "" {
		return codexProcKeyPrefix + processID
	}
	return itemID
}

func (a *CodexAdapter) resolveSlotKey(itemID, processID string) string {
	if processID != "" {
		return codexProcKeyPrefix + processID
	}
	if itemID != "" {
		a.mu.Lock()
		mapped := a.itemToSlot[itemID]
		a.mu.Unlock()
		if mapped != "" {
			return mapped
		}
		return itemID
	}
	return ""
}

func isCodexUnifiedExecSource(source string) bool {
	return strings.EqualFold(source, "unifiedExecStartup") ||
		strings.EqualFold(source, "unifiedExecInteraction")
}

func codexCommandKind(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "usershell":
		return "user_shell"
	case "agent":
		return "agent_command"
	default:
		return "external_command"
	}
}

func mapCodexCommandFinalStatus(normStatus string) corev1.TaskStatus {
	switch normStatus {
	case "failed":
		return corev1.TaskStatus_TASK_STATUS_FAILED
	case "declined":
		return corev1.TaskStatus_TASK_STATUS_CANCELLED
	default:
		return corev1.TaskStatus_TASK_STATUS_EXITED
	}
}

func formatSleepDurationExpr(durationMs int64) string {
	if durationMs >= 1000 && durationMs%1000 == 0 {
		return fmt.Sprintf("%ds", durationMs/1000)
	}
	return fmt.Sprintf("%dms", durationMs)
}
