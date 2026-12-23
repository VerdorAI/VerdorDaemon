package bgtrack

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出 Antigravity 后台任务适配器
// ==============================

// AgyAdapter 将 Antigravity（`agy` ACP 与 `stream-json` 双轨）的工具生命周期事件归约至 [Tracker]（design/0081）。
//
// 负责识别并串联三类后台与调度原语：
//   - `run_command`：`IsDaemon=true` 0 延迟晋升、同步命令沿用 3 秒晋升门禁、输出转入后台时提取真实 `TaskId` 并保持 `RUNNING`；
//   - `manage_task`：`status` 后缀去重追加日志与终态自动收敛、`send_input` 记录只读 `[智能体输入]` 轨迹、`kill` 收敛 `CANCELLED`、`list` 对账缺失活跃命令；
//   - `schedule`：一次性延时计时器（`DurationSeconds`）与周期调度（`CronExpression`）归入 `STRUCTURED_TIMELINE` 与时间线事件流。
//
// 全部导出方法并发安全且对 nil 接收器宽容，并在调用底层 [Tracker] 前释放内部互斥锁。
type AgyAdapter struct {
	tracker *Tracker // 底层会话级后台任务状态机

	mu             sync.Mutex                        // 保护在途工具调用元数据、一次性定时到期计时器与防重表
	closed         bool                              // 标记适配器是否已关闭，关闭后拒绝新挂定时器
	calls          map[string]*agyToolCallState      // toolCallID -> 工具入参归因状态
	scheduleTimers map[string]*agyScheduleTimerEntry // canonical taskID -> 挂起的一次性定时到期计时器
	firedOnce      map[string]struct{}               // 已触发并收敛的一次性定时器 canonical taskID 集合（幂等防重）
}

// NewAgyAdapter 创建包装 tracker 的 [AgyAdapter] 实例，并自动向 tracker 注册关闭联动钩子以零泄漏回收定时器。
func NewAgyAdapter(tracker *Tracker) *AgyAdapter {
	a := &AgyAdapter{
		tracker:        tracker,
		calls:          make(map[string]*agyToolCallState),
		scheduleTimers: make(map[string]*agyScheduleTimerEntry),
		firedOnce:      make(map[string]struct{}),
	}
	if tracker != nil {
		tracker.registerCloseHook(a.Close)
	}
	return a
}

// Close 幂等地停止并清理适配器持有的全部一次性定时到期计时器，确保会话关闭后零泄漏、零误触发。
func (a *AgyAdapter) Close() {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.closed = true
	timers := make([]*agyScheduleTimerEntry, 0, len(a.scheduleTimers))
	for _, entry := range a.scheduleTimers {
		if entry != nil {
			timers = append(timers, entry)
		}
	}
	clear(a.scheduleTimers)
	clear(a.calls)
	a.mu.Unlock()

	for _, entry := range timers {
		entry.stop()
	}
}

// OnToolStart 在工具调用开始或补齐参数时调用，按规范化工具名路由至 `run_command` / `manage_task` / `schedule`。
// 凡命中 [IsSubagentToolName] 的子代理工具一律严格忽略，杜绝子代理混入后台任务列表。
func (a *AgyAdapter) OnToolStart(toolCallID, toolName, inputJSON, subagentID string) {
	if a == nil || a.tracker == nil {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || IsSubagentToolName(toolName) {
		return
	}
	norm := normalizeToolName(toolName)
	subID := strings.TrimSpace(subagentID)

	switch norm {
	case "run_command":
		a.handleRunCommandStart(tcID, inputJSON, subID)
	case "manage_task":
		a.handleManageTaskStart(tcID, inputJSON, subID)
	case "schedule":
		a.handleScheduleStart(tcID, inputJSON, subID)
	}
}

// OnToolDelta 消费工具执行期间的流式输出增量；若归属 `run_command` 追踪槽，追加至对应任务只读日志缓冲。
func (a *AgyAdapter) OnToolDelta(toolCallID, toolName, outputDelta string, _ bool) {
	if a == nil || a.tracker == nil || outputDelta == "" {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || IsSubagentToolName(toolName) {
		return
	}

	isRunCmd := false
	a.mu.Lock()
	if st := a.calls[tcID]; st != nil && st.kind == agyToolKindRunCommand {
		st.hasDelta = true
		isRunCmd = true
	}
	a.mu.Unlock()

	if !isRunCmd && normalizeToolName(toolName) != "run_command" {
		return
	}
	a.tracker.AppendOutput(tcID, []byte(outputDelta))
}

// OnToolEnd 在工具调用结束时收敛对应状态：识别 `run_command` 是否转入后台、对账 `manage_task` 结果或确认 `schedule` 创建。
func (a *AgyAdapter) OnToolEnd(toolCallID, toolName, output string, isError bool) {
	if a == nil || a.tracker == nil {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || IsSubagentToolName(toolName) {
		return
	}

	a.mu.Lock()
	st := a.calls[tcID]
	delete(a.calls, tcID)
	a.mu.Unlock()

	kind := ""
	if st != nil {
		kind = st.kind
	} else {
		switch normalizeToolName(toolName) {
		case "run_command":
			kind = agyToolKindRunCommand
		case "manage_task":
			kind = agyToolKindManageTask
		case "schedule":
			kind = agyToolKindSchedule
		}
	}

	switch kind {
	case agyToolKindRunCommand:
		a.handleRunCommandEnd(tcID, st, output, isError)
	case agyToolKindManageTask:
		a.handleManageTaskEnd(st, output, isError)
	case agyToolKindSchedule:
		a.handleScheduleEnd(tcID, st, output, isError)
	}
}

// OnScheduleFired 在定时到期或通知/唤醒文本匹配到某个已登记定时/延时任务触发时幂等调用，
// 停止对应挂起到期计时器、递增任务 `ScheduleMeta.FireCount`、按一次性/上限规则收敛状态并追加 `"fired"` 结构化时间线事件。
func (a *AgyAdapter) OnScheduleFired(taskID, summary, detail string) {
	if a == nil || a.tracker == nil {
		return
	}
	key := strings.TrimSpace(taskID)
	if key == "" {
		return
	}
	snap, ok := a.tracker.GetTask(key)
	if !ok || snap == nil || !IsActiveStatus(snap.Status) {
		return
	}

	meta := cloneScheduleMeta(snap.ScheduleMeta)
	if meta == nil {
		meta = &corev1.TaskScheduleMeta{Kind: "schedule"}
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	pendingTimer := a.scheduleTimers[snap.TaskId]
	delete(a.scheduleTimers, snap.TaskId)
	if !meta.Recurring {
		if _, alreadyFired := a.firedOnce[snap.TaskId]; alreadyFired {
			a.mu.Unlock()
			if pendingTimer != nil {
				pendingTimer.stop()
			}
			return
		}
		a.firedOnce[snap.TaskId] = struct{}{}
	}
	a.mu.Unlock()

	if pendingTimer != nil {
		pendingTimer.stop()
	}

	meta.FireCount++

	nextStatus := snap.Status
	reason := snap.StatusReason
	if !meta.Recurring {
		meta.NextFireUnixMs = 0
		nextStatus = corev1.TaskStatus_TASK_STATUS_EXITED
		reason = "timer_fired"
	} else if meta.MaxIterations > 0 && meta.FireCount >= meta.MaxIterations {
		meta.NextFireUnixMs = 0
		nextStatus = corev1.TaskStatus_TASK_STATUS_EXITED
		reason = "max_iterations_reached"
	}

	a.tracker.UpsertImmediate(ImmediateTaskSpec{
		Key:            key,
		TaskID:         snap.TaskId,
		ExternalTaskID: snap.ExternalTaskId,
		ToolCallID:     snap.ToolCallId,
		SubagentID:     snap.SubagentId,
		Category:       corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
		Status:         nextStatus,
		StatusReason:   reason,
		Title:          snap.Title,
		Kind:           snap.Kind,
		Command:        snap.Command,
		ScheduleMeta:   meta,
		SourceEngine:   snap.SourceEngine,
		SourceTier:     SourceProtocolNative,
	})

	evSummary := strings.TrimSpace(summary)
	if evSummary == "" {
		evSummary = "定时任务已触发"
	}
	a.tracker.AppendTimelineEvent(key, &corev1.TaskTimelineEvent{
		Kind:    "fired",
		Summary: evSummary,
		Detail:  strings.TrimSpace(detail),
	})
}

// OnScheduleNotificationText 检查通知或唤醒文本中是否包含已登记活跃定时/延时任务的唤醒标识，
// 命中时幂等调用 [AgyAdapter.OnScheduleFired] 收敛状态并写入 `"fired"` 时间线事件。
func (a *AgyAdapter) OnScheduleNotificationText(text string) bool {
	if a == nil || a.tracker == nil {
		return false
	}
	clean := strings.TrimSpace(StripANSI(text))
	if clean == "" {
		return false
	}
	active := a.tracker.activeScheduleSnapshots()
	if len(active) == 0 {
		return false
	}

	lower := strings.ToLower(clean)
	hasWakeCue := hasScheduleWakeCue(lower, clean)
	if !hasWakeCue {
		return false
	}

	detail := truncateRunes(collapseWhitespace(clean), maxTaskTitleRunes)
	matched := false
	for _, snap := range active {
		if snap == nil {
			continue
		}
		hit := false
		for _, idCand := range []string{snap.ExternalTaskId, snap.TaskId} {
			if idCand != "" && strings.Contains(clean, idCand) {
				hit = true
				break
			}
		}
		if !hit && hasStrongScheduleWakeHeader(lower, clean) {
			if extracted := extractAgyScheduleID(clean); extracted != "" &&
				(extracted == snap.ExternalTaskId || extracted == snap.TaskId || extracted == snap.ToolCallId) {
				hit = true
			} else if prompt := strings.TrimSpace(snap.GetScheduleMeta().GetPromptSummary()); utf8.RuneCountInString(prompt) >= 4 && strings.Contains(clean, prompt) {
				hit = true
			}
		}
		if hit {
			a.OnScheduleFired(firstNonEmpty(snap.ExternalTaskId, snap.TaskId), "定时唤醒已触发", detail)
			matched = true
		}
	}
	return matched
}

// ==============================
// 私有工具分类处理与协议输出解析
// ==============================

const (
	agyToolKindRunCommand = "run_command"
	agyToolKindManageTask = "manage_task"
	agyToolKindSchedule   = "schedule"
)

type agyToolCallState struct {
	kind             string // run_command | manage_task | schedule
	subagentID       string // 可选子代理标识
	command          string // run_command 原始命令行
	isDaemon         bool   // run_command / schedule 是否声明为常驻守护
	hasDelta         bool   // run_command 是否已接收过流式增量
	action           string // manage_task 动作（status/send_input/kill/list）
	targetTaskID     string // manage_task 操作目标 TaskId
	input            string // manage_task send_input 载荷
	sentInputMarker  bool   // 避免参数延迟补齐时重复写入 [智能体输入]
	scheduleCreated  bool   // 避免参数延迟补齐时重复记录 scheduled 时间线事件
	scheduleKind     string // cron | once_timer
	scheduleExpr     string // cron 表达式或时长标记
	scheduleDuration int64  // 一次性计时器秒数
}

func (a *AgyAdapter) handleRunCommandStart(tcID, inputJSON, subID string) {
	fields := decodeNormalizedJSONMap(inputJSON)
	cmd := strings.TrimSpace(jsonMapString(fields, "commandline", "command", "cmd"))
	isDaemon := jsonMapBool(fields, "isdaemon")
	summary := strings.TrimSpace(jsonMapString(fields, "toolsummary", "summary", "title", "description"))

	a.mu.Lock()
	st := a.calls[tcID]
	if st == nil {
		st = &agyToolCallState{kind: agyToolKindRunCommand, subagentID: subID}
		a.calls[tcID] = st
	}
	if cmd != "" {
		st.command = cmd
	}
	if isDaemon {
		st.isDaemon = true
	}
	effectiveDaemon := st.isDaemon
	effectiveCmd := st.command
	a.mu.Unlock()

	kind := "command"
	if effectiveDaemon {
		kind = "daemon"
	}
	a.tracker.StartPendingCommand(CommandStartSpec{
		ToolCallID: tcID,
		SubagentID: subID,
		Title:      summary,
		Kind:       kind,
		Command:    effectiveCmd,
		SourceTier: SourceToolObserved,
		Immediate:  effectiveDaemon,
	})
}

func (a *AgyAdapter) handleRunCommandEnd(tcID string, st *agyToolCallState, output string, isError bool) {
	isDaemon := st != nil && st.isDaemon
	parsed := parseAgyRunCommandOutput(output, isDaemon, isError)

	if parsed.backgrounded {
		if parsed.taskID != "" {
			a.tracker.BindExternalID(tcID, parsed.taskID)
		}
		a.tracker.PromoteNow(tcID)
		targetKey := firstNonEmpty(parsed.taskID, tcID)
		if parsed.initialLog != "" {
			a.tracker.AppendDeduplicatedLogSnapshot(targetKey, parsed.initialLog)
		}
		return
	}

	// 普通同步结束：若已晋升（如超过 3s 或之前已检测到端口），先补齐未落入的最终输出快照，再收敛终态；
	// 若未晋升，直接调用 FinishCommand 停止 3s 定时器并静默销毁，零噪音。
	if output != "" {
		if _, promoted := a.tracker.GetTask(tcID); promoted {
			logBody := parsed.initialLog
			if logBody == "" {
				logBody = output
			}
			a.tracker.AppendDeduplicatedLogSnapshot(tcID, logBody)
		}
	}

	finalStatus := corev1.TaskStatus_TASK_STATUS_EXITED
	reason := "completed"
	if isError {
		finalStatus = corev1.TaskStatus_TASK_STATUS_FAILED
		reason = "tool_error"
	} else if parsed.exitCode != nil && *parsed.exitCode != 0 {
		reason = "exit_nonzero"
	}
	a.tracker.FinishCommand(tcID, finalStatus, parsed.exitCode, reason, true)
}

func (a *AgyAdapter) handleManageTaskStart(tcID, inputJSON, subID string) {
	fields := decodeNormalizedJSONMap(inputJSON)
	action := strings.ToLower(strings.TrimSpace(jsonMapString(fields, "action")))
	targetTaskID := strings.TrimSpace(jsonMapString(fields, "taskid", "id"))
	input := jsonMapString(fields, "input")

	var shouldMarkInput bool
	a.mu.Lock()
	st := a.calls[tcID]
	if st == nil {
		st = &agyToolCallState{kind: agyToolKindManageTask, subagentID: subID}
		a.calls[tcID] = st
	}
	if action != "" {
		st.action = action
	}
	if targetTaskID != "" {
		st.targetTaskID = targetTaskID
	}
	if input != "" {
		st.input = input
	}
	if st.action == "send_input" && st.targetTaskID != "" && st.input != "" && !st.sentInputMarker {
		st.sentInputMarker = true
		shouldMarkInput = true
		targetTaskID = st.targetTaskID
		input = st.input
	}
	a.mu.Unlock()

	if shouldMarkInput {
		a.tracker.AppendAgentInputMarker(targetTaskID, input)
	}
}

func (a *AgyAdapter) handleManageTaskEnd(st *agyToolCallState, output string, isError bool) {
	if st == nil {
		return
	}
	switch st.action {
	case "status":
		targetID := st.targetTaskID
		if targetID == "" {
			targetID = extractAgyTaskID(output)
		}
		if targetID == "" {
			return
		}
		logText := extractManageTaskLogPayload(output)
		if logText != "" {
			a.tracker.AppendDeduplicatedLogSnapshot(targetID, logText)
		}
		if termStatus, exitCode, reason, ended := parseAgyTaskTerminalStatus(output); ended {
			a.tracker.FinishCommand(targetID, termStatus, exitCode, reason, true)
		}

	case "send_input":
		if st.targetTaskID != "" && !st.sentInputMarker && st.input != "" {
			a.tracker.AppendAgentInputMarker(st.targetTaskID, st.input)
		}

	case "kill":
		targetID := st.targetTaskID
		if targetID == "" {
			targetID = extractAgyTaskID(output)
		}
		if targetID == "" || isError {
			return
		}
		a.cancelOnceScheduleTimer(targetID)
		a.tracker.FinishCommand(targetID, corev1.TaskStatus_TASK_STATUS_CANCELLED, nil, "killed_by_agent", true)
		a.tracker.AppendTimelineEvent(targetID, &corev1.TaskTimelineEvent{
			Kind:    "cancelled",
			Summary: "智能体已终止任务",
			Detail:  strings.TrimSpace(StripANSI(output)),
		})

	case "list":
		if isError {
			return
		}
		if activeIDs, ok := parseAgyActiveTaskIDList(output); ok {
			a.tracker.ReconcileMissingByCategory(
				corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
				activeIDs,
				corev1.TaskStatus_TASK_STATUS_EXITED,
				"missing_from_task_list",
			)
		}
	}
}

func (a *AgyAdapter) handleScheduleStart(tcID, inputJSON, subID string) {
	fields := decodeNormalizedJSONMap(inputJSON)
	cronExpr := strings.TrimSpace(jsonMapString(fields, "cronexpression", "cron"))
	durationSec := jsonMapInt64(fields, "durationseconds", "duration")
	promptText := strings.TrimSpace(jsonMapString(fields, "prompt", "message"))
	maxIter := jsonMapInt64(fields, "maxiterations")
	exactTiming := jsonMapBool(fields, "exacttiming")
	isDaemon := jsonMapBool(fields, "isdaemon")
	timerCond := strings.TrimSpace(jsonMapString(fields, "timercondition"))

	if cronExpr == "" && durationSec <= 0 && promptText == "" {
		a.mu.Lock()
		if a.calls[tcID] == nil {
			a.calls[tcID] = &agyToolCallState{kind: agyToolKindSchedule, subagentID: subID}
		}
		a.mu.Unlock()
		return
	}

	scheduleKind := "once_timer"
	expression := ""
	recurring := false
	var nextFireUnixMs int64
	if cronExpr != "" {
		scheduleKind = "cron"
		expression = cronExpr
		recurring = true
	} else {
		if durationSec > 0 {
			expression = fmt.Sprintf("%ds", durationSec)
			nextFireUnixMs = a.tracker.Clock().NowUnixMs() + durationSec*1000
		} else {
			expression = "once"
		}
	}

	promptSummary := truncateRunes(collapseWhitespace(StripANSI(promptText)), maxTaskTitleRunes)
	title := firstNonEmpty(promptSummary, expression, "schedule")
	var maxIterU32 uint32
	if maxIter > 0 {
		maxIterU32 = uint32(maxIter)
	}
	meta := &corev1.TaskScheduleMeta{
		Kind:           scheduleKind,
		Expression:     expression,
		PromptSummary:  promptSummary,
		Recurring:      recurring,
		Durable:        isDaemon,
		NextFireUnixMs: nextFireUnixMs,
		MaxIterations:  maxIterU32,
	}

	shouldEmitScheduledEvent := false
	a.mu.Lock()
	st := a.calls[tcID]
	if st == nil {
		st = &agyToolCallState{kind: agyToolKindSchedule, subagentID: subID}
		a.calls[tcID] = st
	}
	st.isDaemon = isDaemon
	st.scheduleKind = scheduleKind
	st.scheduleExpr = expression
	st.scheduleDuration = durationSec
	if !st.scheduleCreated {
		st.scheduleCreated = true
		shouldEmitScheduledEvent = true
	}
	a.mu.Unlock()

	taskID := a.tracker.UpsertImmediate(ImmediateTaskSpec{
		ToolCallID:   tcID,
		SubagentID:   subID,
		Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		LogFormat:    corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
		Status:       corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		Title:        title,
		Kind:         scheduleKind,
		Command:      expression,
		ScheduleMeta: meta,
		SourceTier:   SourceToolObserved,
	})

	if taskID != "" {
		if !recurring && durationSec > 0 {
			a.armOnceScheduleTimer(taskID, time.Duration(durationSec)*time.Second)
		} else {
			a.cancelOnceScheduleTimerByID(taskID)
		}
	}

	if shouldEmitScheduledEvent {
		a.tracker.AppendTimelineEvent(tcID, &corev1.TaskTimelineEvent{
			Kind:    "scheduled",
			Summary: buildAgyScheduledSummary(scheduleKind, expression),
			Detail:  buildAgyScheduledDetail(promptSummary, timerCond, exactTiming, isDaemon, maxIter),
		})
	}
}

func (a *AgyAdapter) handleScheduleEnd(tcID string, _ *agyToolCallState, output string, isError bool) {
	var prevTaskID string
	if snap, ok := a.tracker.GetTask(tcID); ok && snap != nil {
		prevTaskID = snap.TaskId
	}

	extractedID := extractAgyScheduleID(output)
	if extractedID != "" {
		a.tracker.BindExternalID(tcID, extractedID)
	}
	targetKey := firstNonEmpty(extractedID, tcID)

	if prevTaskID != "" {
		if snap, ok := a.tracker.GetTask(targetKey); ok && snap != nil && snap.TaskId != "" && snap.TaskId != prevTaskID {
			a.rekeyOnceScheduleTimer(prevTaskID, snap.TaskId)
		}
	}

	if isError {
		a.cancelOnceScheduleTimer(targetKey)
		a.tracker.AppendTimelineEvent(targetKey, &corev1.TaskTimelineEvent{
			Kind:    "failed",
			Summary: "定时任务创建失败",
			Detail:  strings.TrimSpace(StripANSI(output)),
		})
		a.tracker.FinishCommand(targetKey, corev1.TaskStatus_TASK_STATUS_FAILED, nil, "schedule_create_failed", true)
		return
	}

	detail := strings.TrimSpace(StripANSI(output))
	if detail == "" && extractedID != "" {
		detail = "task_id=" + extractedID
	}
	a.tracker.AppendTimelineEvent(targetKey, &corev1.TaskTimelineEvent{
		Kind:    "confirmed",
		Summary: "定时任务已登记生效",
		Detail:  detail,
	})
}

type agyScheduleTimerEntry struct {
	mu    sync.Mutex
	timer Timer
}

func (e *agyScheduleTimerEntry) setTimer(t Timer) {
	e.mu.Lock()
	e.timer = t
	e.mu.Unlock()
}

func (e *agyScheduleTimerEntry) stop() {
	if e == nil {
		return
	}
	e.mu.Lock()
	t := e.timer
	e.timer = nil
	e.mu.Unlock()
	if t != nil {
		t.Stop()
	}
}

func (a *AgyAdapter) armOnceScheduleTimer(taskID string, delay time.Duration) {
	if a == nil || a.tracker == nil || taskID == "" || delay <= 0 {
		return
	}
	entry := &agyScheduleTimerEntry{}
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	old := a.scheduleTimers[taskID]
	a.scheduleTimers[taskID] = entry
	delete(a.firedOnce, taskID)
	a.mu.Unlock()

	if old != nil {
		old.stop()
	}

	timer := a.tracker.Clock().AfterFunc(delay, func() {
		a.onOnceScheduleTimerFired(taskID, entry)
	})

	a.mu.Lock()
	if a.closed || a.scheduleTimers[taskID] != entry {
		a.mu.Unlock()
		timer.Stop()
		return
	}
	entry.setTimer(timer)
	a.mu.Unlock()
}

func (a *AgyAdapter) onOnceScheduleTimerFired(taskID string, entry *agyScheduleTimerEntry) {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.closed || a.scheduleTimers[taskID] != entry {
		a.mu.Unlock()
		return
	}
	delete(a.scheduleTimers, taskID)
	a.mu.Unlock()

	a.OnScheduleFired(taskID, "timer elapsed", "")
}

func (a *AgyAdapter) cancelOnceScheduleTimer(key string) {
	if a == nil {
		return
	}
	trimmed := strings.TrimSpace(key)
	if trimmed == "" {
		return
	}
	canonicalID := trimmed
	if a.tracker != nil {
		if snap, ok := a.tracker.GetTask(trimmed); ok && snap != nil && snap.TaskId != "" {
			canonicalID = snap.TaskId
		}
	}
	a.cancelOnceScheduleTimerByID(canonicalID)
	if canonicalID != trimmed {
		a.cancelOnceScheduleTimerByID(trimmed)
	}
}

func (a *AgyAdapter) cancelOnceScheduleTimerByID(taskID string) {
	if a == nil || taskID == "" {
		return
	}
	a.mu.Lock()
	entry := a.scheduleTimers[taskID]
	delete(a.scheduleTimers, taskID)
	a.mu.Unlock()
	if entry != nil {
		entry.stop()
	}
}

func (a *AgyAdapter) rekeyOnceScheduleTimer(oldTaskID, newTaskID string) {
	if a == nil || oldTaskID == "" || newTaskID == "" || oldTaskID == newTaskID {
		return
	}
	a.mu.Lock()
	entry := a.scheduleTimers[oldTaskID]
	if entry == nil {
		a.mu.Unlock()
		return
	}
	delete(a.scheduleTimers, oldTaskID)
	prev := a.scheduleTimers[newTaskID]
	a.scheduleTimers[newTaskID] = entry
	a.mu.Unlock()
	if prev != nil {
		prev.stop()
	}
}

func hasScheduleWakeCue(lower, raw string) bool {
	for _, kw := range []string{
		"fired", "triggered", "elapsed", "reminder", "wakeup", "wake up",
		"timer", "schedule", "cron",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	for _, zh := range []string{"定时", "触发", "提醒", "到期", "唤醒"} {
		if strings.Contains(raw, zh) {
			return true
		}
	}
	return false
}

func hasStrongScheduleWakeHeader(lower, raw string) bool {
	for _, kw := range []string{
		"timer fired", "timer elapsed", "timer triggered",
		"schedule fired", "schedule triggered", "scheduled task",
		"cron fired", "cron triggered",
		"[timer", "[schedule", "[cron",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	for _, zh := range []string{"定时任务触发", "定时任务已触发", "定时器到期", "定时唤醒", "延时提醒"} {
		if strings.Contains(raw, zh) {
			return true
		}
	}
	return false
}

// ==============================
// 私有 JSON 参数提取与文本解析辅助
// ==============================

type parsedAgyRunResult struct {
	backgrounded bool
	taskID       string
	exitCode     *int32
	initialLog   string
}

var (
	agyTaskIDPattern     = regexp.MustCompile(`(?i)\b(?:task[\s_-]*id|background[\s_-]*task(?:\s+id)?)\s*[:=]\s*["']?([A-Za-z0-9_./:@-]+)["']?`)
	agyScheduleIDPattern = regexp.MustCompile(`(?i)\b(?:schedule[\s_-]*id|timer[\s_-]*id|task[\s_-]*id|id)\s*[:=]\s*["']?([A-Za-z0-9_./:@-]+)["']?`)
	agyExitCodePattern   = regexp.MustCompile(`(?i)(?:exited?\s+with\s+(?:exit\s+)?(?:code|status)\s*[:=]?\s*(-?\d+)|exit[\s_-]*code\s*[:=]\s*(-?\d+)|return[\s_-]*code\s*[:=]\s*(-?\d+))`)
	agyStatusFieldRE     = regexp.MustCompile(`(?i)\b(?:status|state)\s*[:=]\s*["']?([a-zA-Z_-]+)["']?`)
	agyListLineTaskRE    = regexp.MustCompile(`(?m)^\s*(?:[-*•]\s*)?(?:(?:task[\s_-]*id|id)\s*[:=]\s*)?([A-Za-z0-9_.:-]+(?:/[A-Za-z0-9_.:-]+)?)`)
)

func parseAgyRunCommandOutput(output string, isDaemon, isError bool) parsedAgyRunResult {
	var res parsedAgyRunResult
	clean := StripANSI(output)

	// 1. 优先尝试结构化 JSON 响应解析。
	if fields := decodeNormalizedJSONMap(clean); len(fields) > 0 {
		res.taskID = cleanParsedToken(jsonMapString(fields, "taskid", "backgroundtaskid", "id"))
		res.initialLog = jsonMapString(fields, "output", "logs", "stdout", "initialoutput")
		if code, ok := jsonMapOptionalInt32(fields, "exitcode", "returncode"); ok {
			res.exitCode = &code
		}
		status := strings.ToLower(strings.TrimSpace(jsonMapString(fields, "status", "state")))
		bgFlag := jsonMapBool(fields, "background", "backgrounded", "running", "isrunning", "async")
		if !isError && res.exitCode == nil {
			if bgFlag || status == "running" || status == "background" || status == "started" || (res.taskID != "" && !isTerminalStatusWord(status)) || (isDaemon && !isTerminalStatusWord(status)) {
				res.backgrounded = true
			}
		}
		return res
	}

	// 2. 非结构化文本提取 TaskId、退出码与后台运行特征。
	res.taskID = extractAgyTaskID(clean)
	res.exitCode = extractExitCode(clean)
	res.initialLog = output

	lower := strings.ToLower(clean)
	explicitlyExited := res.exitCode != nil ||
		strings.Contains(lower, "command exited") ||
		strings.Contains(lower, "process exited") ||
		strings.Contains(lower, "exited with")
	hasBgPhrase := strings.Contains(lower, "background task") ||
		strings.Contains(lower, "in the background") ||
		strings.Contains(lower, "in background") ||
		strings.Contains(lower, "moved to background") ||
		strings.Contains(lower, "still running") ||
		strings.Contains(lower, "running asynchronously") ||
		strings.Contains(lower, "backgrounded")

	if !isError && !explicitlyExited {
		if res.taskID != "" || hasBgPhrase || isDaemon {
			res.backgrounded = true
		}
	}
	return res
}

func extractAgyTaskID(raw string) string {
	clean := StripANSI(raw)
	if fields := decodeNormalizedJSONMap(clean); len(fields) > 0 {
		if id := cleanParsedToken(jsonMapString(fields, "taskid", "backgroundtaskid")); id != "" {
			return id
		}
	}
	if m := agyTaskIDPattern.FindStringSubmatch(clean); len(m) >= 2 {
		return cleanParsedToken(m[1])
	}
	return ""
}

func extractAgyScheduleID(raw string) string {
	clean := StripANSI(raw)
	if fields := decodeNormalizedJSONMap(clean); len(fields) > 0 {
		if id := cleanParsedToken(jsonMapString(fields, "taskid", "scheduleid", "timerid", "id")); id != "" {
			return id
		}
	}
	if m := agyScheduleIDPattern.FindStringSubmatch(clean); len(m) >= 2 {
		return cleanParsedToken(m[1])
	}
	return ""
}

func extractExitCode(raw string) *int32 {
	m := agyExitCodePattern.FindStringSubmatch(raw)
	if len(m) < 2 {
		return nil
	}
	for i := 1; i < len(m); i++ {
		if m[i] == "" {
			continue
		}
		if v, err := strconv.ParseInt(m[i], 10, 32); err == nil {
			code := int32(v)
			return &code
		}
	}
	return nil
}

func extractManageTaskLogPayload(output string) string {
	if fields := decodeNormalizedJSONMap(output); len(fields) > 0 {
		if logText := jsonMapString(fields, "output", "logs", "recentoutput", "stdout", "log"); logText != "" {
			return logText
		}
	}
	return output
}

func parseAgyTaskTerminalStatus(output string) (corev1.TaskStatus, *int32, string, bool) {
	clean := StripANSI(output)
	if fields := decodeNormalizedJSONMap(clean); len(fields) > 0 {
		var codePtr *int32
		if code, ok := jsonMapOptionalInt32(fields, "exitcode", "returncode"); ok {
			codePtr = &code
		}
		status := strings.ToLower(strings.TrimSpace(jsonMapString(fields, "status", "state")))
		if status == "running" || status == "active" || status == "scheduled" || status == "pending" {
			return corev1.TaskStatus_TASK_STATUS_UNSPECIFIED, nil, "", false
		}
		if mapped, reason, ok := mapTerminalStatusWord(status); ok {
			return mapped, codePtr, reason, true
		}
		if codePtr != nil {
			return corev1.TaskStatus_TASK_STATUS_EXITED, codePtr, "exited", true
		}
		return corev1.TaskStatus_TASK_STATUS_UNSPECIFIED, nil, "", false
	}

	codePtr := extractExitCode(clean)
	if m := agyStatusFieldRE.FindStringSubmatch(clean); len(m) >= 2 {
		word := strings.ToLower(strings.TrimSpace(m[1]))
		if word == "running" || word == "active" || word == "scheduled" || word == "pending" {
			return corev1.TaskStatus_TASK_STATUS_UNSPECIFIED, nil, "", false
		}
		if mapped, reason, ok := mapTerminalStatusWord(word); ok {
			return mapped, codePtr, reason, true
		}
	}
	if codePtr != nil {
		return corev1.TaskStatus_TASK_STATUS_EXITED, codePtr, "exited", true
	}

	lower := strings.ToLower(clean)
	switch {
	case strings.Contains(lower, "was killed") || strings.Contains(lower, "terminated by signal"):
		return corev1.TaskStatus_TASK_STATUS_KILLED, nil, "killed", true
	case strings.Contains(lower, "has been cancelled") || strings.Contains(lower, "has been canceled"):
		return corev1.TaskStatus_TASK_STATUS_CANCELLED, nil, "cancelled", true
	case strings.Contains(lower, "task failed") || strings.Contains(lower, "process failed"):
		return corev1.TaskStatus_TASK_STATUS_FAILED, nil, "failed", true
	case strings.Contains(lower, "task completed") || strings.Contains(lower, "process finished") || strings.Contains(lower, "has exited"):
		return corev1.TaskStatus_TASK_STATUS_EXITED, nil, "completed", true
	default:
		return corev1.TaskStatus_TASK_STATUS_UNSPECIFIED, nil, "", false
	}
}

func parseAgyActiveTaskIDList(output string) (map[string]struct{}, bool) {
	clean := strings.TrimSpace(StripANSI(output))
	if clean == "" {
		return nil, false
	}

	// 1. 尝试 JSON 数组或对象（{"tasks":[...]} / ["task-1", ...]）。
	if strings.HasPrefix(clean, "[") {
		var rawItems []json.RawMessage
		if err := json.Unmarshal([]byte(clean), &rawItems); err == nil {
			active := make(map[string]struct{}, len(rawItems))
			for _, item := range rawItems {
				var s string
				if json.Unmarshal(item, &s) == nil {
					if id := cleanParsedToken(s); id != "" {
						active[id] = struct{}{}
					}
					continue
				}
				if fields := decodeNormalizedJSONMap(string(item)); len(fields) > 0 {
					status := strings.ToLower(strings.TrimSpace(jsonMapString(fields, "status", "state")))
					if isTerminalStatusWord(status) {
						continue
					}
					if id := cleanParsedToken(jsonMapString(fields, "taskid", "id")); id != "" {
						active[id] = struct{}{}
					}
				}
			}
			return active, true
		}
	}
	if fields := decodeNormalizedJSONMap(clean); len(fields) > 0 {
		if tasksRaw, ok := fields["tasks"]; ok {
			return parseAgyActiveTaskIDList(string(tasksRaw))
		}
	}

	// 2. 明确无活跃任务文本。
	lower := strings.ToLower(clean)
	if strings.Contains(lower, "no running tasks") ||
		strings.Contains(lower, "no active tasks") ||
		strings.Contains(lower, "no background tasks") ||
		lower == "none" ||
		lower == "empty" {
		return map[string]struct{}{}, true
	}

	// 3. 逐行解析 TaskId 或列表条目。
	active := make(map[string]struct{})
	for _, line := range strings.Split(clean, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		lowerLine := strings.ToLower(trimmed)
		if strings.HasPrefix(lowerLine, "running tasks") ||
			strings.HasPrefix(lowerLine, "active tasks") ||
			strings.HasPrefix(lowerLine, "task id") ||
			strings.HasPrefix(lowerLine, "taskid") && strings.Contains(lowerLine, "status") {
			continue
		}
		if strings.Contains(lowerLine, "(exited") ||
			strings.Contains(lowerLine, "(completed") ||
			strings.Contains(lowerLine, "(failed") ||
			strings.Contains(lowerLine, "(killed") ||
			strings.Contains(lowerLine, "(cancelled") ||
			strings.Contains(lowerLine, "[exited") ||
			strings.Contains(lowerLine, "[completed") ||
			strings.Contains(lowerLine, "[failed") ||
			strings.Contains(lowerLine, "[killed") ||
			strings.Contains(lowerLine, "[cancelled") {
			continue
		}
		if id := extractAgyTaskID(trimmed); id != "" {
			active[id] = struct{}{}
			continue
		}
		if m := agyListLineTaskRE.FindStringSubmatch(trimmed); len(m) >= 2 {
			candidate := cleanParsedToken(m[1])
			if looksLikeTaskIdentifier(candidate) {
				active[candidate] = struct{}{}
			}
		}
	}
	if len(active) > 0 {
		return active, true
	}
	return nil, false
}

func looksLikeTaskIdentifier(s string) bool {
	if len(s) < 3 {
		return false
	}
	if strings.ContainsAny(s, "/-_:") {
		return true
	}
	hasLetter := false
	hasDigit := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
			hasLetter = true
		} else if c >= '0' && c <= '9' {
			hasDigit = true
		}
	}
	return hasLetter && hasDigit
}

func mapTerminalStatusWord(word string) (corev1.TaskStatus, string, bool) {
	switch strings.ToLower(strings.TrimSpace(word)) {
	case "completed", "exited", "done", "finished", "succeeded", "success":
		return corev1.TaskStatus_TASK_STATUS_EXITED, "completed", true
	case "failed", "error", "errored":
		return corev1.TaskStatus_TASK_STATUS_FAILED, "failed", true
	case "killed", "terminated":
		return corev1.TaskStatus_TASK_STATUS_KILLED, "killed", true
	case "cancelled", "canceled", "stopped":
		return corev1.TaskStatus_TASK_STATUS_CANCELLED, "cancelled", true
	default:
		return corev1.TaskStatus_TASK_STATUS_UNSPECIFIED, "", false
	}
}

func isTerminalStatusWord(word string) bool {
	_, _, ok := mapTerminalStatusWord(word)
	return ok
}

func cleanParsedToken(raw string) string {
	return strings.Trim(strings.TrimSpace(raw), ".,;:'\"()[]{}")
}

func buildAgyScheduledSummary(kind, expression string) string {
	if kind == "cron" {
		return fmt.Sprintf("已创建周期定时任务（%s）", expression)
	}
	return fmt.Sprintf("已创建一次性延时任务（%s）", expression)
}

func buildAgyScheduledDetail(promptSummary, timerCond string, exactTiming, isDaemon bool, maxIter int64) string {
	var parts []string
	if promptSummary != "" {
		parts = append(parts, promptSummary)
	}
	if timerCond != "" && !strings.EqualFold(timerCond, "never") {
		parts = append(parts, "condition="+timerCond)
	}
	if exactTiming {
		parts = append(parts, "exact_timing=true")
	}
	if isDaemon {
		parts = append(parts, "durable=true")
	}
	if maxIter > 0 {
		parts = append(parts, fmt.Sprintf("max_iterations=%d", maxIter))
	}
	return strings.Join(parts, " · ")
}

func decodeNormalizedJSONMap(raw string) map[string]json.RawMessage {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil || len(obj) == 0 {
		return nil
	}
	norm := make(map[string]json.RawMessage, len(obj))
	for k, v := range obj {
		nk := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(k), "_", ""))
		if nk != "" {
			norm[nk] = v
		}
	}
	return norm
}

func jsonMapString(m map[string]json.RawMessage, keys ...string) string {
	for _, k := range keys {
		raw, ok := m[k]
		if !ok {
			continue
		}
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return s
		}
	}
	return ""
}

func jsonMapBool(m map[string]json.RawMessage, keys ...string) bool {
	for _, k := range keys {
		raw, ok := m[k]
		if !ok {
			continue
		}
		var b bool
		if json.Unmarshal(raw, &b) == nil {
			return b
		}
		var s string
		if json.Unmarshal(raw, &s) == nil {
			switch strings.ToLower(strings.TrimSpace(s)) {
			case "true", "1", "yes", "on":
				return true
			case "false", "0", "no", "off":
				return false
			}
		}
	}
	return false
}

func jsonMapInt64(m map[string]json.RawMessage, keys ...string) int64 {
	for _, k := range keys {
		raw, ok := m[k]
		if !ok {
			continue
		}
		var n int64
		if json.Unmarshal(raw, &n) == nil {
			return n
		}
		var f float64
		if json.Unmarshal(raw, &f) == nil {
			return int64(f)
		}
		var s string
		if json.Unmarshal(raw, &s) == nil {
			if parsed, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil {
				return parsed
			}
		}
	}
	return 0
}

func jsonMapOptionalInt32(m map[string]json.RawMessage, keys ...string) (int32, bool) {
	for _, k := range keys {
		raw, ok := m[k]
		if !ok {
			continue
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" || trimmed == "null" {
			continue
		}
		var n int32
		if json.Unmarshal(raw, &n) == nil {
			return n, true
		}
		var f float64
		if json.Unmarshal(raw, &f) == nil {
			return int32(f), true
		}
		var s string
		if json.Unmarshal(raw, &s) == nil {
			if parsed, err := strconv.ParseInt(strings.TrimSpace(s), 10, 32); err == nil {
				return int32(parsed), true
			}
		}
	}
	return 0, false
}
