package bgtrack

import (
	"encoding/json"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出 Pi 后台任务与扩展状态槽适配器
// ==============================

// PiAdapter 将 Pi Coding Agent（`--mode rpc`）的智能体终端工具生命周期
// （`tool_execution_start` / `tool_execution_update` / `tool_execution_end`）
// 与扩展状态槽（`verdor-bg-task`）归约至 [Tracker]（design/0081 & research/0045）。
//
// 严格以 `toolCallId` 归并智能体发起的 `bash`/`powershell`/`shell` 执行，
// 绝不混入对应用户 `!cmd`、采用独立 `env.ID` 键空间的 `bash_execution_update`；
// 普通命令遵循 10 秒按需晋升门禁，未满 10 秒结束的短命令即使返回 `details.fullOutputPath`
// 亦按短执行静默丢弃；仅在已晋升（运行满 10 秒）后才经 [Tracker.TailExternalLogFile]
// 安全归档完整外部日志文件。
type PiAdapter struct {
	tracker *Tracker
}

// NewPiAdapter 创建绑定至 tracker 的 [PiAdapter] 实例。
// 允许 tracker 为 nil，此时所有方法均为空操作。
func NewPiAdapter(tracker *Tracker) *PiAdapter {
	return &PiAdapter{tracker: tracker}
}

// OnToolExecutionStart 消费 Pi `tool_execution_start` 事件。
// 仅追踪非子代理的终端命令工具（`bash`、`powershell`、`shell`），以 `toolCallID`
// 为唯一主键进入 10 秒按需晋升门禁。
func (a *PiAdapter) OnToolExecutionStart(toolCallID, toolName string, argsRaw json.RawMessage) {
	if a == nil || a.tracker == nil {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || IsSubagentToolName(toolName) {
		return
	}
	normTool := normalizePiTerminalTool(toolName)
	if normTool == "" {
		return
	}

	var args struct {
		Command string `json:"command"`
		Cmd     string `json:"cmd"`
	}
	_ = json.Unmarshal(argsRaw, &args)
	cmd := firstNonEmpty(args.Command, args.Cmd)

	a.tracker.StartPendingCommand(CommandStartSpec{
		Key:            tcID,
		ExternalTaskID: tcID,
		ToolCallID:     tcID,
		Title:          cmd,
		Kind:           normTool,
		Command:        cmd,
		SourceEngine:   piSourceEngine,
		SourceTier:     SourceToolObserved,
		Immediate:      false,
	})
}

// OnToolExecutionUpdate 消费 Pi `tool_execution_update` 携带的累计局部输出快照（`partialResult`），
// 通过 [Tracker.AppendDeduplicatedLogSnapshot] 执行后缀-前缀去重后增量追加日志。
func (a *PiAdapter) OnToolExecutionUpdate(toolCallID, toolName, partialText string) {
	if a == nil || a.tracker == nil || partialText == "" {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || IsSubagentToolName(toolName) || normalizePiTerminalTool(toolName) == "" {
		return
	}
	a.tracker.AppendDeduplicatedLogSnapshot(tcID, partialText)
}

// OnToolExecutionDelta 消费 Pi `tool_execution_update` 携带的显式纯增量 `delta` 字段。
func (a *PiAdapter) OnToolExecutionDelta(toolCallID, toolName, delta string) {
	if a == nil || a.tracker == nil || delta == "" {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || IsSubagentToolName(toolName) || normalizePiTerminalTool(toolName) == "" {
		return
	}
	a.tracker.AppendOutput(tcID, []byte(delta))
}

// OnToolExecutionEnd 消费 Pi `tool_execution_end` 事件。
//
// 仅当任务已通过 10 秒晋升门禁时，才经 [Tracker.TailExternalLogFile] 在白名单根守卫下安全归档
// `details.fullOutputPath` 指向的全量日志（或补齐结果尾部）并收敛终态；
// 若命令未满 10 秒晋升门禁，则即使存在 `fullOutputPath` 亦不读取外部文件，直接静默销毁槽位。
func (a *PiAdapter) OnToolExecutionEnd(toolCallID, toolName, resultText string, detailsRaw json.RawMessage, isError bool) {
	if a == nil || a.tracker == nil {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	if tcID == "" || IsSubagentToolName(toolName) || normalizePiTerminalTool(toolName) == "" {
		return
	}

	fullOutputPath, exitCode := parsePiToolDetails(detailsRaw)
	if _, promoted := a.tracker.GetTask(tcID); promoted {
		if fullOutputPath != "" {
			n, err := a.tracker.TailExternalLogFile(tcID, fullOutputPath)
			if err == nil && n == 0 && resultText != "" {
				a.tracker.AppendDeduplicatedLogSnapshot(tcID, resultText)
			}
		} else if resultText != "" {
			a.tracker.AppendDeduplicatedLogSnapshot(tcID, resultText)
		}
	}

	finalStatus := corev1.TaskStatus_TASK_STATUS_EXITED
	reason := "completed"
	if isError {
		finalStatus = corev1.TaskStatus_TASK_STATUS_FAILED
		reason = "error"
	}
	a.tracker.FinishCommand(tcID, finalStatus, exitCode, reason, true)
}

// OnExtensionBgTaskStatus 消费 Pi `extension_ui_request(method="setStatus", statusKey="verdor-bg-task")`
// 上报的结构化扩展后台或定时任务状态 JSON（支持 `{id, title, command, status, category, output, schedule}`）。
func (a *PiAdapter) OnExtensionBgTaskStatus(rawJSON string) {
	if a == nil || a.tracker == nil {
		return
	}
	trimmed := strings.TrimSpace(rawJSON)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return
	}

	var payload piExtensionBgTaskPayload
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return
	}
	extID := firstNonEmpty(payload.ID, payload.TaskID)
	if extID == "" {
		return
	}

	category := resolvePiExtCategory(payload.Category, payload.Schedule != nil)
	logFormat := corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM
	if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
		logFormat = corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE
	}
	status := resolvePiExtStatus(payload.Status, category)

	var schedMeta *corev1.TaskScheduleMeta
	if payload.Schedule != nil {
		schedMeta = payload.Schedule.toProto()
	}

	kind := strings.TrimSpace(payload.Kind)
	if kind == "" {
		if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			kind = "schedule"
		} else {
			kind = "extension_task"
		}
	}

	outFile := firstNonEmpty(payload.OutputFile, payload.OutputFileSnake)
	spec := ImmediateTaskSpec{
		Key:            extID,
		ExternalTaskID: extID,
		Category:       category,
		LogFormat:      logFormat,
		Status:         status,
		StatusReason:   strings.TrimSpace(payload.Reason),
		Title:          strings.TrimSpace(payload.Title),
		Kind:           kind,
		Command:        strings.TrimSpace(payload.Command),
		ScheduleMeta:   schedMeta,
		ExitCode:       payload.ExitCode,
		SourceEngine:   piSourceEngine,
		SourceTier:     SourceProtocolNative,
	}

	// 终态上报时须确保任务槽位处于活跃态并先排空日志与时间线，再广播终态收敛，
	// 避免 RecordObservedTask 提前关闭 logWriter 并断开实时流导致末段日志丢失。
	if !IsActiveStatus(status) && (payload.Output != "" || outFile != "") {
		if existing, ok := a.tracker.GetTask(extID); !ok || existing == nil {
			activeSpec := spec
			activeSpec.Status = corev1.TaskStatus_TASK_STATUS_RUNNING
			if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
				activeSpec.Status = corev1.TaskStatus_TASK_STATUS_SCHEDULED
			}
			activeSpec.ExitCode = nil
			a.tracker.UpsertImmediate(activeSpec)
		}
		if payload.Output != "" {
			if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
				a.tracker.AppendTimelineEvent(extID, &corev1.TaskTimelineEvent{
					Kind:    firstNonEmpty(strings.ToLower(strings.TrimSpace(payload.Status)), "update"),
					Summary: payload.Output,
				})
			} else {
				a.tracker.AppendDeduplicatedLogSnapshot(extID, payload.Output)
			}
		}
		if outFile != "" {
			_, _ = a.tracker.TailExternalLogFile(extID, outFile)
		}
		a.tracker.UpsertImmediate(spec)
		return
	}

	a.tracker.UpsertImmediate(spec)

	if payload.Output != "" {
		if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			a.tracker.AppendTimelineEvent(extID, &corev1.TaskTimelineEvent{
				Kind:    firstNonEmpty(strings.ToLower(strings.TrimSpace(payload.Status)), "update"),
				Summary: payload.Output,
			})
		} else {
			a.tracker.AppendDeduplicatedLogSnapshot(extID, payload.Output)
		}
	}
	if outFile != "" {
		if IsActiveStatus(status) {
			_, _ = a.tracker.WatchExternalLogFile(extID, outFile)
		} else {
			_, _ = a.tracker.TailExternalLogFile(extID, outFile)
		}
	}
}

// ==============================
// 私有 Pi 工具识别与载荷解析辅助
// ==============================

const piSourceEngine = "pi"

type piExtensionBgTaskPayload struct {
	ID              string                   `json:"id"`
	TaskID          string                   `json:"taskId"`
	Title           string                   `json:"title"`
	Command         string                   `json:"command"`
	Status          string                   `json:"status"`
	Category        string                   `json:"category"`
	Kind            string                   `json:"kind"`
	Output          string                   `json:"output"`
	OutputFile      string                   `json:"outputFile"`
	OutputFileSnake string                   `json:"output_file"`
	ExitCode        *int32                   `json:"exitCode"`
	Reason          string                   `json:"reason"`
	Schedule        *piExtensionScheduleSpec `json:"schedule"`
}

type piExtensionScheduleSpec struct {
	Kind           string `json:"kind"`
	Expression     string `json:"expression"`
	Cron           string `json:"cron"`
	Timezone       string `json:"timezone"`
	PromptSummary  string `json:"promptSummary"`
	Prompt         string `json:"prompt"`
	Recurring      *bool  `json:"recurring"`
	Durable        bool   `json:"durable"`
	NextFireUnixMs int64  `json:"nextFireUnixMs"`
	FireCount      uint32 `json:"fireCount"`
	MaxIterations  uint32 `json:"maxIterations"`
}

func (s *piExtensionScheduleSpec) toProto() *corev1.TaskScheduleMeta {
	if s == nil {
		return nil
	}
	expr := firstNonEmpty(s.Expression, s.Cron)
	kind := strings.TrimSpace(s.Kind)
	if kind == "" {
		if s.Cron != "" {
			kind = "cron"
		} else {
			kind = "once_timer"
		}
	}
	recurring := false
	if s.Recurring != nil {
		recurring = *s.Recurring
	} else if kind == "cron" {
		recurring = true
	}
	return &corev1.TaskScheduleMeta{
		Kind:           kind,
		Expression:     expr,
		Timezone:       strings.TrimSpace(s.Timezone),
		PromptSummary:  firstNonEmpty(s.PromptSummary, s.Prompt),
		Recurring:      recurring,
		Durable:        s.Durable,
		NextFireUnixMs: s.NextFireUnixMs,
		FireCount:      s.FireCount,
		MaxIterations:  s.MaxIterations,
	}
}

func normalizePiTerminalTool(name string) string {
	switch normalizeToolName(name) {
	case "bash":
		return "bash"
	case "powershell":
		return "powershell"
	case "shell":
		return "shell"
	default:
		return ""
	}
}

func parsePiToolDetails(raw json.RawMessage) (fullOutputPath string, exitCode *int32) {
	trimmed := strings.TrimSpace(string(raw))
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return "", nil
	}
	var flat struct {
		FullOutputPath  string          `json:"fullOutputPath"`
		FullOutputSnake string          `json:"full_output_path"`
		ExitCode        *int32          `json:"exitCode"`
		ExitCodeSnake   *int32          `json:"exit_code"`
		Details         json.RawMessage `json:"details"`
	}
	if err := json.Unmarshal([]byte(trimmed), &flat); err != nil {
		return "", nil
	}
	fullOutputPath = firstNonEmpty(flat.FullOutputPath, flat.FullOutputSnake)
	if flat.ExitCode != nil {
		exitCode = flat.ExitCode
	} else if flat.ExitCodeSnake != nil {
		exitCode = flat.ExitCodeSnake
	}
	if (fullOutputPath == "" || exitCode == nil) && len(flat.Details) > 0 {
		nestedPath, nestedCode := parsePiToolDetails(flat.Details)
		if fullOutputPath == "" {
			fullOutputPath = nestedPath
		}
		if exitCode == nil {
			exitCode = nestedCode
		}
	}
	return fullOutputPath, exitCode
}

func resolvePiExtCategory(raw string, hasSchedule bool) corev1.TaskCategory {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "schedule", "timer", "cron", "schedule_or_timer", "task_category_schedule_or_timer":
		return corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER
	case "command", "async_command", "external_async_command", "task_category_external_async_command":
		return corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND
	default:
		if hasSchedule {
			return corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER
		}
		return corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND
	}
}

func resolvePiExtStatus(raw string, category corev1.TaskCategory) corev1.TaskStatus {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "running", "in_progress", "started":
		return corev1.TaskStatus_TASK_STATUS_RUNNING
	case "scheduled", "waiting", "pending":
		return corev1.TaskStatus_TASK_STATUS_SCHEDULED
	case "completed", "exited", "done", "succeeded":
		return corev1.TaskStatus_TASK_STATUS_EXITED
	case "failed", "error":
		return corev1.TaskStatus_TASK_STATUS_FAILED
	case "killed", "stopped":
		return corev1.TaskStatus_TASK_STATUS_KILLED
	case "cancelled", "canceled":
		return corev1.TaskStatus_TASK_STATUS_CANCELLED
	case "unknown":
		return corev1.TaskStatus_TASK_STATUS_UNKNOWN
	default:
		if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			return corev1.TaskStatus_TASK_STATUS_SCHEDULED
		}
		return corev1.TaskStatus_TASK_STATUS_RUNNING
	}
}
