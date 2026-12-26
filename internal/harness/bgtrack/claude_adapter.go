package bgtrack

import (
	"encoding/json"
	"regexp"
	"strings"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出 Claude Code 后台任务与定时适配器
// ==============================

// ClaudeAdapter 将 Claude Code 原生 `stream-json` 协议中的后台任务系统帧
// （`system/task_started|task_progress|task_notification`）与工具调用/结构化回执
// （`Bash(run_in_background)`、`Monitor`、`TaskStop`、`CronCreate`/`CronDelete`/`CronList`
// 及 `user` 帧顶层 `tool_use_result`）归约至 [Tracker]（design/0081 & research/0045）。
//
// 本适配器并发安全，严格执行子代理隔离红线：凡 [IsSubagentTaskType] 或 [IsSubagentToolName]
// 命中的子代理事件与工具调用一律静默忽略，绝不污染实况看板「终端」分组。
type ClaudeAdapter struct {
	tracker *Tracker

	mu                sync.Mutex
	subagentTaskIDs   map[string]struct{}         // 已识别为子代理的 task_id 集合，拦截后续无 task_type 的进度/结束帧
	taskOutputFiles   map[string]string           // task_id 或 tool_use_id -> 最近关联的 output_file 路径
	toolSubagents     map[string]string           // tool_use_id -> 发起该后台工具的父子代理 ID（如 "claude-task:<parentTU>"）
	bashCommands      map[string]string           // Bash tool_use_id -> 原始命令行文本
	bashRunInBg       map[string]bool             // Bash tool_use_id -> 是否显式请求 run_in_background=true
	monitorTools      map[string]claudeMonitorReq // Monitor tool_use_id -> 监听参数摘要
	stopTargets       map[string]string           // TaskStop tool_use_id -> 目标 task_id / shell_id
	cronCreateInputs  map[string]claudeCronReq    // CronCreate tool_use_id -> 原始定时参数
	cronDeleteTargets map[string]string           // CronDelete tool_use_id -> 目标 cron id
}

// NewClaudeAdapter 创建绑定至 tracker 的 [ClaudeAdapter] 实例。
// 允许 tracker 为 nil，此时所有回调方法均为空操作。
func NewClaudeAdapter(tracker *Tracker) *ClaudeAdapter {
	return &ClaudeAdapter{
		tracker:           tracker,
		subagentTaskIDs:   make(map[string]struct{}),
		taskOutputFiles:   make(map[string]string),
		toolSubagents:     make(map[string]string),
		bashCommands:      make(map[string]string),
		bashRunInBg:       make(map[string]bool),
		monitorTools:      make(map[string]claudeMonitorReq),
		stopTargets:       make(map[string]string),
		cronCreateInputs:  make(map[string]claudeCronReq),
		cronDeleteTargets: make(map[string]string),
	}
}

// OnSystemTaskStarted 消费 Claude `system/task_started` 帧（design/0081）。
//
// 若 taskType 命中 [IsSubagentTaskType]（如 `local_agent`、`remote_agent`、`in_process_teammate`），
// 立即登记隔离并忽略；否则以 [SourceProtocolNative] 0 延迟建档或合并已有 `tool_use_id` 槽位，
// 并在 outputFile 非空时立即执行一次受白名单约束的增量日志采集。
func (a *ClaudeAdapter) OnSystemTaskStarted(taskID, toolUseID, taskType, description, outputFile string) {
	if a == nil || a.tracker == nil {
		return
	}
	tid := strings.TrimSpace(taskID)
	tuid := strings.TrimSpace(toolUseID)
	ttype := strings.TrimSpace(taskType)
	desc := strings.TrimSpace(description)
	outFile := strings.TrimSpace(outputFile)

	if IsSubagentTaskType(ttype) {
		if tid != "" {
			a.mu.Lock()
			a.subagentTaskIDs[tid] = struct{}{}
			a.mu.Unlock()
		}
		return
	}

	key := firstNonEmpty(tid, tuid)
	if key == "" {
		return
	}

	var cmd string
	var subID string
	var isMonitor bool
	a.mu.Lock()
	if tuid != "" {
		cmd = a.bashCommands[tuid]
		subID = a.toolSubagents[tuid]
		if mon, ok := a.monitorTools[tuid]; ok {
			isMonitor = true
			if cmd == "" {
				cmd = mon.command
			}
			if desc == "" {
				desc = mon.description
			}
		}
	}
	if outFile != "" {
		if tid != "" {
			a.taskOutputFiles[tid] = outFile
		}
		if tuid != "" {
			a.taskOutputFiles[tuid] = outFile
		}
	}
	a.mu.Unlock()

	if tuid != "" && tid != "" {
		a.tracker.BindExternalID(tuid, tid)
	}

	kind := resolveClaudeSystemTaskKind(ttype, isMonitor)
	a.tracker.UpsertImmediate(ImmediateTaskSpec{
		Key:            key,
		ExternalTaskID: tid,
		ToolCallID:     tuid,
		SubagentID:     subID,
		Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM,
		Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
		Title:          desc,
		Kind:           kind,
		Command:        cmd,
		SourceEngine:   claudeSourceEngine,
		SourceTier:     SourceProtocolNative,
	})

	if outFile != "" {
		_, _ = a.tracker.WatchExternalLogFile(key, outFile)
	}
}

// OnSystemTaskProgress 消费 Claude `system/task_progress` 帧。
// 自动跳过已识别子代理任务；对已收录后台任务持续增量采集 outputFile 日志并追加可选进度时间线事件。
func (a *ClaudeAdapter) OnSystemTaskProgress(taskID, description, summary, outputFile string) {
	if a == nil || a.tracker == nil {
		return
	}
	tid := strings.TrimSpace(taskID)
	if tid == "" {
		return
	}
	desc := strings.TrimSpace(description)
	sum := strings.TrimSpace(summary)
	outFile := strings.TrimSpace(outputFile)

	a.mu.Lock()
	if _, isSub := a.subagentTaskIDs[tid]; isSub {
		a.mu.Unlock()
		return
	}
	if outFile != "" {
		a.taskOutputFiles[tid] = outFile
	} else {
		outFile = a.taskOutputFiles[tid]
	}
	a.mu.Unlock()

	if _, exists := a.tracker.GetTask(tid); !exists {
		return
	}
	if outFile != "" {
		_, _ = a.tracker.WatchExternalLogFile(tid, outFile)
	}
	if sum != "" {
		a.tracker.AppendTimelineEvent(tid, &corev1.TaskTimelineEvent{
			Kind:    "progress",
			Summary: sum,
			Detail:  desc,
		})
	}
}

// OnSystemTaskNotification 消费 Claude `system/task_notification` 终态通知帧。
//
// 严格忽略子代理类型通知；对后台命令任务在收敛终态前执行最后一次 [Tracker.TailExternalLogFile]
// 全量日志归档，随后按协议状态映射收敛终态并记录摘要时间线事件。
func (a *ClaudeAdapter) OnSystemTaskNotification(taskID, taskType, status, summary, outputFile string, exitCode *int32) {
	if a == nil || a.tracker == nil {
		return
	}
	tid := strings.TrimSpace(taskID)
	ttype := strings.TrimSpace(taskType)
	sum := strings.TrimSpace(summary)
	outFile := strings.TrimSpace(outputFile)

	a.mu.Lock()
	_, knownSubagent := a.subagentTaskIDs[tid]
	if IsSubagentTaskType(ttype) || knownSubagent {
		delete(a.subagentTaskIDs, tid)
		delete(a.taskOutputFiles, tid)
		a.mu.Unlock()
		return
	}
	if outFile == "" {
		outFile = a.taskOutputFiles[tid]
	}
	delete(a.taskOutputFiles, tid)
	a.mu.Unlock()

	if tid == "" {
		return
	}

	_, exists := a.tracker.GetTask(tid)
	if !exists {
		// 若此前错过了 task_started 且协议显式携带了非子代理 task_type，仍补建槽位以归档完整日志与终态。
		if ttype == "" {
			return
		}
		a.tracker.UpsertImmediate(ImmediateTaskSpec{
			Key:            tid,
			ExternalTaskID: tid,
			Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM,
			Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:          sum,
			Kind:           resolveClaudeSystemTaskKind(ttype, false),
			SourceEngine:   claudeSourceEngine,
			SourceTier:     SourceProtocolNative,
		})
	}

	if outFile != "" {
		_, _ = a.tracker.TailExternalLogFile(tid, outFile)
	}

	finalStatus := mapClaudeTaskStatus(status, exitCode)
	reason := strings.ToLower(strings.TrimSpace(status))
	if reason == "" {
		reason = "completed"
	}
	if sum != "" {
		a.tracker.AppendTimelineEvent(tid, &corev1.TaskTimelineEvent{
			Kind:    claudeNotificationEventKind(finalStatus),
			Summary: sum,
			Detail:  reason,
		})
	}
	a.tracker.FinishCommand(tid, finalStatus, exitCode, reason, true)
}

// OnToolUse 消费 Claude `assistant` 帧中的顶层 `tool_use` 块，追踪 `Bash`、`Monitor`、`TaskStop`、
// `CronCreate`、`CronDelete` 与 `CronList` 调用，并跳过全部子代理工具。
func (a *ClaudeAdapter) OnToolUse(toolUseID, toolName string, inputJSON json.RawMessage) {
	a.OnToolUseWithSubagent(toolUseID, toolName, inputJSON, "")
}

// OnToolUseWithSubagent 消费 Claude `assistant` 帧中的 `tool_use` 块并透传可选父子代理标识 subagentID，
// 使子代理内部启动的后台 `Bash`、`Monitor` 与定时任务均能准确归因 `SubagentId`（同时继续严格屏蔽子代理派生工具自身）。
func (a *ClaudeAdapter) OnToolUseWithSubagent(toolUseID, toolName string, inputJSON json.RawMessage, subagentID string) {
	if a == nil || a.tracker == nil {
		return
	}
	tuid := strings.TrimSpace(toolUseID)
	if tuid == "" || IsSubagentToolName(toolName) {
		return
	}
	subID := strings.TrimSpace(subagentID)

	switch normalizeClaudeToolName(toolName) {
	case "bash":
		var in claudeBashInput
		_ = json.Unmarshal(inputJSON, &in)
		cmd := strings.TrimSpace(in.Command)
		desc := strings.TrimSpace(in.Description)

		a.mu.Lock()
		a.bashCommands[tuid] = cmd
		a.bashRunInBg[tuid] = in.RunInBackground
		if subID != "" {
			a.toolSubagents[tuid] = subID
		}
		a.mu.Unlock()

		kind := "external_command"
		if in.RunInBackground {
			kind = "local_bash"
		}
		a.tracker.StartPendingCommand(CommandStartSpec{
			Key:          tuid,
			ToolCallID:   tuid,
			SubagentID:   subID,
			Title:        firstNonEmpty(desc, cmd),
			Kind:         kind,
			Command:      cmd,
			SourceEngine: claudeSourceEngine,
			SourceTier:   SourceToolObserved,
			Immediate:    in.RunInBackground,
		})

	case "monitor":
		req := parseClaudeMonitorInput(inputJSON)
		a.mu.Lock()
		a.monitorTools[tuid] = req
		if subID != "" {
			a.toolSubagents[tuid] = subID
		}
		a.mu.Unlock()

		a.tracker.UpsertImmediate(ImmediateTaskSpec{
			Key:          tuid,
			ToolCallID:   tuid,
			SubagentID:   subID,
			Category:     corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			LogFormat:    corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM,
			Status:       corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:        firstNonEmpty(req.description, req.command, "Monitor"),
			Kind:         "monitor",
			Command:      req.command,
			SourceEngine: claudeSourceEngine,
			SourceTier:   SourceToolObserved,
		})

	case "taskstop":
		var in struct {
			TaskID  string `json:"task_id"`
			ShellID string `json:"shell_id"`
			ID      string `json:"id"`
		}
		_ = json.Unmarshal(inputJSON, &in)
		if target := firstNonEmpty(in.TaskID, in.ShellID, in.ID); target != "" {
			a.mu.Lock()
			a.stopTargets[tuid] = target
			a.mu.Unlock()
		}

	case "croncreate":
		req := parseClaudeCronCreateInput(inputJSON)
		req.subagentID = subID
		a.mu.Lock()
		a.cronCreateInputs[tuid] = req
		a.mu.Unlock()

	case "crondelete":
		var in struct {
			ID     string `json:"id"`
			JobID  string `json:"job_id"`
			TaskID string `json:"task_id"`
			CronID string `json:"cron_id"`
		}
		_ = json.Unmarshal(inputJSON, &in)
		if target := firstNonEmpty(in.ID, in.JobID, in.TaskID, in.CronID); target != "" {
			a.mu.Lock()
			a.cronDeleteTargets[tuid] = target
			a.mu.Unlock()
		}

	case "cronlist":
		// 等待 OnToolResult 携带最新活跃列表进行对账。
	}
}

// OnToolResult 消费 Claude `user` 帧中的 `tool_result` 块及顶层结构化 `tool_use_result` 载荷（design/0081）。
//
// 支持识别：
//   - `Bash`：若显式由 `run_in_background` 启动或携带 `backgroundTaskId`/后台状态，绑定外部 ID、
//     增量采集外部日志并保持 `RUNNING`；普通同步短命令（即便因大输出溢出至 `outputFile`）
//     统一按 `FinishCommand` 处理（未满 10s 静默销毁，满 10s 再归档外部日志并收敛）；
//   - `Monitor`：绑定返回任务 ID，非错且非终态时保持运行；
//   - `TaskStop`：收敛目标后台任务为 `TASK_STATUS_CANCELLED`；
//   - `CronCreate`：优先从 `rawToolUseResult` 提取 8 位 `id` 与调度元数据，建档为 `TASK_STATUS_SCHEDULED` 并记录时间线事件；
//   - `CronDelete`：将目标定时任务收敛为 `TASK_STATUS_CANCELLED` 并写取消事件；
//   - `CronList`：将返回活跃列表与现有 `SCHEDULE_OR_TIMER` 任务对账，自动收敛已消失计划。
func (a *ClaudeAdapter) OnToolResult(toolUseID, toolName, outputText string, isError bool, rawToolUseResult json.RawMessage) {
	if a == nil || a.tracker == nil {
		return
	}
	tuid := strings.TrimSpace(toolUseID)
	if tuid == "" || IsSubagentToolName(toolName) {
		return
	}

	norm := normalizeClaudeToolName(toolName)
	if norm == "" {
		norm = a.inferToolNameByID(tuid)
	}

	switch norm {
	case "bash":
		a.handleBashToolResult(tuid, outputText, isError, rawToolUseResult)
	case "monitor":
		a.handleMonitorToolResult(tuid, outputText, isError, rawToolUseResult)
	case "taskstop":
		a.handleTaskStopResult(tuid, isError, rawToolUseResult)
	case "croncreate":
		a.handleCronCreateResult(tuid, outputText, isError, rawToolUseResult)
	case "crondelete":
		a.handleCronDeleteResult(tuid, isError, rawToolUseResult)
	case "cronlist":
		a.handleCronListResult(outputText, isError, rawToolUseResult)
	}
}

// ==============================
// 私有协议解析与各工具回执归约实现
// ==============================

const claudeSourceEngine = "claude-code"

var (
	claudeCronIDTextPattern   = regexp.MustCompile(`(?i)\b(?:cron|job|task|schedule)?\s*id\s*[:=#]\s*([a-z0-9_-]{4,32})\b`)
	claudeBgTaskIDTextPattern = regexp.MustCompile(`(?i)\b(?:background[\s_-]*task(?:[\s_-]*id)?|task[\s_-]*id|shell[\s_-]*id|monitor[\s_-]*id|id)\s*[:=#]\s*["'\x60]?([A-Za-z0-9][A-Za-z0-9_.:-]{1,63})["'\x60]?`)
)

type claudeBashInput struct {
	Command         string `json:"command"`
	Description     string `json:"description"`
	RunInBackground bool   `json:"run_in_background"`
}

type claudeMonitorReq struct {
	command     string
	description string
}

type claudeCronReq struct {
	cron        string
	prompt      string
	description string
	timezone    string
	recurring   bool
	durable     bool
	subagentID  string
}

type claudeBashResultMeta struct {
	BackgroundTaskID string `json:"backgroundTaskId"`
	BackgroundSnake  string `json:"background_task_id"`
	TaskID           string `json:"task_id"`
	TaskIDCamel      string `json:"taskId"`
	ShellID          string `json:"shell_id"`
	ShellIDCamel     string `json:"shellId"`
	OutputFile       string `json:"outputFile"`
	OutputFileSnake  string `json:"output_file"`
	Status           string `json:"status"`
	Stdout           string `json:"stdout"`
	Stderr           string `json:"stderr"`
	ExitCode         *int32 `json:"exitCode"`
	ExitCodeSnake    *int32 `json:"exit_code"`
	IsAsync          bool   `json:"isAsync"`
	Backgrounded     bool   `json:"backgrounded"`
}

func (m *claudeBashResultMeta) taskID() string {
	return firstNonEmpty(m.BackgroundTaskID, m.BackgroundSnake, m.TaskID, m.TaskIDCamel, m.ShellID, m.ShellIDCamel)
}

func (m *claudeBashResultMeta) outputFile() string {
	return firstNonEmpty(m.OutputFile, m.OutputFileSnake)
}

func (m *claudeBashResultMeta) exitCode() *int32 {
	if m.ExitCode != nil {
		return m.ExitCode
	}
	return m.ExitCodeSnake
}

type claudeCronItemMeta struct {
	ID              string `json:"id"`
	JobID           string `json:"job_id"`
	CronID          string `json:"cron_id"`
	Cron            string `json:"cron"`
	Schedule        string `json:"schedule"`
	HumanSchedule   string `json:"humanSchedule"`
	HumanScheduleSn string `json:"human_schedule"`
	Prompt          string `json:"prompt"`
	Timezone        string `json:"timezone"`
	Recurring       *bool  `json:"recurring"`
	Durable         *bool  `json:"durable"`
	NextFireUnixMs  int64  `json:"nextFireUnixMs"`
	NextFireSnake   int64  `json:"next_fire_unix_ms"`
}

func (m *claudeCronItemMeta) effectiveID() string {
	return firstNonEmpty(m.ID, m.JobID, m.CronID)
}

func (m *claudeCronItemMeta) effectiveExpr() string {
	return firstNonEmpty(m.Cron, m.Schedule)
}

func (m *claudeCronItemMeta) effectiveHumanSchedule() string {
	return firstNonEmpty(m.HumanSchedule, m.HumanScheduleSn)
}

func (m *claudeCronItemMeta) effectiveNextFireMs() int64 {
	if m.NextFireUnixMs > 0 {
		return m.NextFireUnixMs
	}
	return m.NextFireSnake
}

func (a *ClaudeAdapter) inferToolNameByID(tuid string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.bashCommands[tuid]; ok {
		return "bash"
	}
	if _, ok := a.monitorTools[tuid]; ok {
		return "monitor"
	}
	if _, ok := a.stopTargets[tuid]; ok {
		return "taskstop"
	}
	if _, ok := a.cronCreateInputs[tuid]; ok {
		return "croncreate"
	}
	if _, ok := a.cronDeleteTargets[tuid]; ok {
		return "crondelete"
	}
	return ""
}

func (a *ClaudeAdapter) handleBashToolResult(tuid, outputText string, isError bool, rawToolUseResult json.RawMessage) {
	a.mu.Lock()
	wasBg := a.bashRunInBg[tuid]
	delete(a.bashRunInBg, tuid)
	delete(a.bashCommands, tuid)
	delete(a.toolSubagents, tuid)
	savedOutFile := a.taskOutputFiles[tuid]
	a.mu.Unlock()

	var meta claudeBashResultMeta
	hasMeta := parseJSONObject(rawToolUseResult, &meta)
	bgTaskID := ""
	outFile := savedOutFile
	resStatus := ""
	var exitCode *int32
	if hasMeta {
		bgTaskID = meta.taskID()
		if f := meta.outputFile(); f != "" {
			outFile = f
		}
		resStatus = strings.ToLower(strings.TrimSpace(meta.Status))
		exitCode = meta.exitCode()
	} else if wasBg && strings.TrimSpace(outputText) != "" {
		// 缺失顶层结构化 tool_use_result 时，从纯文本回执兜底提取后台任务 ID 并绑定别名，防止双槽分裂。
		bgTaskID = extractClaudeBgTaskIDFromText(outputText)
	}

	isBackground := wasBg || bgTaskID != "" ||
		(hasMeta && (meta.IsAsync || meta.Backgrounded || resStatus == "running" || resStatus == "background" || resStatus == "async_launched"))

	key := tuid
	if bgTaskID != "" {
		a.tracker.BindExternalID(tuid, bgTaskID)
		key = bgTaskID
	}

	if isBackground {
		if outFile != "" {
			a.mu.Lock()
			a.taskOutputFiles[key] = outFile
			a.mu.Unlock()
		}
		if !isError && !isClaudeTerminalStatus(resStatus) {
			a.tracker.PromoteNow(key)
			tailed := 0
			if outFile != "" {
				tailed, _ = a.tracker.WatchExternalLogFile(key, outFile)
			}
			if tailed == 0 {
				initial := firstNonEmpty(combineStdoutStderr(meta.Stdout, meta.Stderr), outputText)
				if initial != "" && bgTaskID == "" {
					// 仅当无独立外部日志文件输出且未重复时补充初始日志片段。
					a.tracker.AppendDeduplicatedLogSnapshot(key, initial)
				}
			}
			return
		}
		if outFile != "" {
			_, _ = a.tracker.TailExternalLogFile(key, outFile)
		}
		a.mu.Lock()
		delete(a.taskOutputFiles, tuid)
		delete(a.taskOutputFiles, key)
		a.mu.Unlock()
		finalStatus := corev1.TaskStatus_TASK_STATUS_FAILED
		if !isError && resStatus != "" {
			finalStatus = mapClaudeTaskStatus(resStatus, exitCode)
		} else if !isError {
			finalStatus = corev1.TaskStatus_TASK_STATUS_EXITED
		}
		reason := firstNonEmpty(resStatus, statusReasonFromError(isError))
		a.tracker.FinishCommand(key, finalStatus, exitCode, reason, true)
		return
	}

	a.mu.Lock()
	delete(a.taskOutputFiles, tuid)
	a.mu.Unlock()

	// 普通同步 Bash 命令：仅在已满 10s 晋升门禁时补全外部日志文件或最终输出并收敛，否则静默销毁。
	if _, promoted := a.tracker.GetTask(key); promoted {
		tailed := 0
		if outFile != "" {
			tailed, _ = a.tracker.TailExternalLogFile(key, outFile)
		}
		if tailed == 0 {
			finalOut := firstNonEmpty(combineStdoutStderr(meta.Stdout, meta.Stderr), outputText)
			if finalOut != "" {
				a.tracker.AppendDeduplicatedLogSnapshot(key, finalOut)
			}
		}
	}
	finalStatus := corev1.TaskStatus_TASK_STATUS_EXITED
	if isError {
		finalStatus = corev1.TaskStatus_TASK_STATUS_FAILED
	}
	a.tracker.FinishCommand(key, finalStatus, exitCode, statusReasonFromError(isError), true)
}

func (a *ClaudeAdapter) handleMonitorToolResult(tuid, outputText string, isError bool, rawToolUseResult json.RawMessage) {
	a.mu.Lock()
	delete(a.monitorTools, tuid)
	delete(a.toolSubagents, tuid)
	a.mu.Unlock()

	var meta struct {
		ID               string `json:"id"`
		MonitorID        string `json:"monitor_id"`
		TaskID           string `json:"task_id"`
		TaskIDCamel      string `json:"taskId"`
		BackgroundTaskID string `json:"backgroundTaskId"`
		OutputFile       string `json:"outputFile"`
		OutputFileSnake  string `json:"output_file"`
		Status           string `json:"status"`
	}
	hasMeta := parseJSONObject(rawToolUseResult, &meta)
	key := tuid
	retID := ""
	if hasMeta {
		retID = firstNonEmpty(meta.TaskID, meta.TaskIDCamel, meta.BackgroundTaskID, meta.MonitorID, meta.ID)
	} else if strings.TrimSpace(outputText) != "" {
		retID = extractClaudeBgTaskIDFromText(outputText)
	}
	if retID != "" {
		a.tracker.BindExternalID(tuid, retID)
		key = retID
	}
	resStatus := strings.ToLower(strings.TrimSpace(meta.Status))
	monitorEnded := isError || isClaudeTerminalStatus(resStatus)
	if hasMeta {
		if outFile := firstNonEmpty(meta.OutputFile, meta.OutputFileSnake); outFile != "" {
			a.mu.Lock()
			a.taskOutputFiles[key] = outFile
			a.mu.Unlock()
			if monitorEnded {
				_, _ = a.tracker.TailExternalLogFile(key, outFile)
			} else {
				_, _ = a.tracker.WatchExternalLogFile(key, outFile)
			}
		}
	}

	if monitorEnded {
		finalStatus := corev1.TaskStatus_TASK_STATUS_FAILED
		if !isError {
			finalStatus = mapClaudeTaskStatus(resStatus, nil)
		}
		a.tracker.FinishCommand(key, finalStatus, nil, firstNonEmpty(resStatus, statusReasonFromError(isError)), true)
		return
	}
	if strings.TrimSpace(outputText) != "" {
		a.tracker.AppendDeduplicatedLogSnapshot(key, outputText)
	}
}

func (a *ClaudeAdapter) handleTaskStopResult(tuid string, isError bool, rawToolUseResult json.RawMessage) {
	a.mu.Lock()
	targetID := a.stopTargets[tuid]
	delete(a.stopTargets, tuid)
	a.mu.Unlock()

	if targetID == "" {
		var meta struct {
			TaskID  string `json:"task_id"`
			TaskCam string `json:"taskId"`
			ShellID string `json:"shell_id"`
			ID      string `json:"id"`
		}
		if parseJSONObject(rawToolUseResult, &meta) {
			targetID = firstNonEmpty(meta.TaskID, meta.TaskCam, meta.ShellID, meta.ID)
		}
	}
	if isError || targetID == "" {
		return
	}

	a.mu.Lock()
	outFile := a.taskOutputFiles[targetID]
	delete(a.taskOutputFiles, targetID)
	a.mu.Unlock()

	if outFile != "" {
		_, _ = a.tracker.TailExternalLogFile(targetID, outFile)
	}
	a.tracker.AppendTimelineEvent(targetID, &corev1.TaskTimelineEvent{
		Kind:    "cancelled",
		Summary: "任务已通过 TaskStop 停止",
	})
	a.tracker.FinishCommand(targetID, corev1.TaskStatus_TASK_STATUS_CANCELLED, nil, "task_stopped", true)
}

func (a *ClaudeAdapter) handleCronCreateResult(tuid, outputText string, isError bool, rawToolUseResult json.RawMessage) {
	a.mu.Lock()
	req := a.cronCreateInputs[tuid]
	delete(a.cronCreateInputs, tuid)
	a.mu.Unlock()

	if isError {
		return
	}

	var meta claudeCronItemMeta
	_ = parseJSONObject(rawToolUseResult, &meta)
	if meta.effectiveID() == "" && strings.HasPrefix(strings.TrimSpace(outputText), "{") {
		_ = json.Unmarshal([]byte(outputText), &meta)
	}

	cronID := meta.effectiveID()
	if cronID == "" {
		cronID = extractCronIDFromText(outputText)
	}
	if cronID == "" {
		cronID = tuid
	}

	expr := firstNonEmpty(meta.effectiveExpr(), req.cron)
	human := meta.effectiveHumanSchedule()
	promptSummary := firstNonEmpty(meta.Prompt, req.prompt)
	tz := firstNonEmpty(meta.Timezone, req.timezone)
	recurring := req.recurring
	if meta.Recurring != nil {
		recurring = *meta.Recurring
	}
	durable := req.durable
	if meta.Durable != nil {
		durable = *meta.Durable
	}
	title := firstNonEmpty(req.description, human, firstLine(promptSummary), expr, "Cron "+cronID)

	a.tracker.UpsertImmediate(ImmediateTaskSpec{
		Key:            cronID,
		ExternalTaskID: cronID,
		ToolCallID:     tuid,
		SubagentID:     req.subagentID,
		Category:       corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
		Status:         corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		Title:          title,
		Kind:           "cron",
		Command:        firstNonEmpty(expr, promptSummary),
		ScheduleMeta: &corev1.TaskScheduleMeta{
			Kind:           "cron",
			Expression:     expr,
			Timezone:       tz,
			PromptSummary:  promptSummary,
			Recurring:      recurring,
			Durable:        durable,
			NextFireUnixMs: meta.effectiveNextFireMs(),
		},
		SourceEngine: claudeSourceEngine,
		SourceTier:   SourceProtocolNative,
	})
	a.tracker.AppendTimelineEvent(cronID, &corev1.TaskTimelineEvent{
		Kind:    "scheduled",
		Summary: firstNonEmpty(human, expr, "定时任务已创建"),
		Detail:  promptSummary,
	})
}

func (a *ClaudeAdapter) handleCronDeleteResult(tuid string, isError bool, rawToolUseResult json.RawMessage) {
	a.mu.Lock()
	targetID := a.cronDeleteTargets[tuid]
	delete(a.cronDeleteTargets, tuid)
	a.mu.Unlock()

	if targetID == "" {
		var meta struct {
			ID        string `json:"id"`
			JobID     string `json:"job_id"`
			DeletedID string `json:"deletedId"`
			TaskID    string `json:"task_id"`
		}
		if parseJSONObject(rawToolUseResult, &meta) {
			targetID = firstNonEmpty(meta.ID, meta.JobID, meta.DeletedID, meta.TaskID)
		}
	}
	if isError || targetID == "" {
		return
	}

	a.tracker.AppendTimelineEvent(targetID, &corev1.TaskTimelineEvent{
		Kind:    "cancelled",
		Summary: "定时任务已删除",
	})
	a.tracker.FinishCommand(targetID, corev1.TaskStatus_TASK_STATUS_CANCELLED, nil, "cron_deleted", true)
}

func (a *ClaudeAdapter) handleCronListResult(outputText string, isError bool, rawToolUseResult json.RawMessage) {
	if isError {
		return
	}
	items, ok := parseClaudeCronList(rawToolUseResult)
	if !ok && strings.TrimSpace(outputText) != "" {
		items, ok = parseClaudeCronList(json.RawMessage(outputText))
	}
	if !ok {
		return
	}

	activeIDs := make(map[string]struct{}, len(items))
	for _, item := range items {
		cid := item.effectiveID()
		if cid == "" {
			continue
		}
		activeIDs[cid] = struct{}{}
		if _, exists := a.tracker.GetTask(cid); !exists {
			expr := item.effectiveExpr()
			human := item.effectiveHumanSchedule()
			recurring := true
			if item.Recurring != nil {
				recurring = *item.Recurring
			}
			durable := false
			if item.Durable != nil {
				durable = *item.Durable
			}
			a.tracker.UpsertImmediate(ImmediateTaskSpec{
				Key:            cid,
				ExternalTaskID: cid,
				Category:       corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
				LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
				Status:         corev1.TaskStatus_TASK_STATUS_SCHEDULED,
				Title:          firstNonEmpty(human, firstLine(item.Prompt), expr, "Cron "+cid),
				Kind:           "cron",
				Command:        firstNonEmpty(expr, item.Prompt),
				ScheduleMeta: &corev1.TaskScheduleMeta{
					Kind:           "cron",
					Expression:     expr,
					Timezone:       strings.TrimSpace(item.Timezone),
					PromptSummary:  strings.TrimSpace(item.Prompt),
					Recurring:      recurring,
					Durable:        durable,
					NextFireUnixMs: item.effectiveNextFireMs(),
				},
				SourceEngine: claudeSourceEngine,
				SourceTier:   SourceProtocolNative,
			})
		}
	}

	a.tracker.ReconcileMissingByCategory(
		corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		activeIDs,
		corev1.TaskStatus_TASK_STATUS_CANCELLED,
		"cron_list_reconciled",
	)
}

func normalizeClaudeToolName(raw string) string {
	switch normalizeToolName(raw) {
	case "bash":
		return "bash"
	case "monitor":
		return "monitor"
	case "taskstop", "task_stop", "killshell", "kill_shell":
		return "taskstop"
	case "croncreate", "cron_create":
		return "croncreate"
	case "crondelete", "cron_delete":
		return "crondelete"
	case "cronlist", "cron_list":
		return "cronlist"
	default:
		return ""
	}
}

func resolveClaudeSystemTaskKind(taskType string, isMonitor bool) string {
	if isMonitor {
		return "monitor"
	}
	norm := strings.ToLower(strings.TrimSpace(taskType))
	if norm == "" {
		return "external_command"
	}
	return norm
}

func mapClaudeTaskStatus(status string, exitCode *int32) corev1.TaskStatus {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "completed", "done", "succeeded", "exited":
		return corev1.TaskStatus_TASK_STATUS_EXITED
	case "failed", "error":
		return corev1.TaskStatus_TASK_STATUS_FAILED
	case "stopped", "killed", "terminated":
		return corev1.TaskStatus_TASK_STATUS_KILLED
	case "cancelled", "canceled":
		return corev1.TaskStatus_TASK_STATUS_CANCELLED
	default:
		if exitCode != nil && *exitCode != 0 {
			return corev1.TaskStatus_TASK_STATUS_FAILED
		}
		return corev1.TaskStatus_TASK_STATUS_EXITED
	}
}

func isClaudeTerminalStatus(normStatus string) bool {
	switch normStatus {
	case "completed", "done", "succeeded", "exited", "failed", "error", "stopped", "killed", "terminated", "cancelled", "canceled":
		return true
	default:
		return false
	}
}

func claudeNotificationEventKind(status corev1.TaskStatus) string {
	switch status {
	case corev1.TaskStatus_TASK_STATUS_FAILED:
		return "failed"
	case corev1.TaskStatus_TASK_STATUS_KILLED, corev1.TaskStatus_TASK_STATUS_CANCELLED:
		return "cancelled"
	default:
		return "completed"
	}
}

func parseClaudeMonitorInput(raw json.RawMessage) claudeMonitorReq {
	var in struct {
		Command     string          `json:"command"`
		Description string          `json:"description"`
		URL         string          `json:"url"`
		WS          json.RawMessage `json:"ws"`
	}
	_ = json.Unmarshal(raw, &in)
	wsURL := ""
	if trimmed := strings.TrimSpace(string(in.WS)); trimmed != "" && trimmed != "null" {
		if strings.HasPrefix(trimmed, "\"") {
			_ = json.Unmarshal(in.WS, &wsURL)
		} else if strings.HasPrefix(trimmed, "{") {
			var wsObj struct {
				URL string `json:"url"`
			}
			if json.Unmarshal(in.WS, &wsObj) == nil {
				wsURL = wsObj.URL
			}
		}
	}
	return claudeMonitorReq{
		command:     firstNonEmpty(in.Command, wsURL, in.URL),
		description: strings.TrimSpace(in.Description),
	}
}

func parseClaudeCronCreateInput(raw json.RawMessage) claudeCronReq {
	var in struct {
		Cron        string `json:"cron"`
		Schedule    string `json:"schedule"`
		Prompt      string `json:"prompt"`
		Description string `json:"description"`
		Timezone    string `json:"timezone"`
		Recurring   *bool  `json:"recurring"`
		Durable     bool   `json:"durable"`
	}
	_ = json.Unmarshal(raw, &in)
	recurring := true
	if in.Recurring != nil {
		recurring = *in.Recurring
	}
	return claudeCronReq{
		cron:        firstNonEmpty(in.Cron, in.Schedule),
		prompt:      strings.TrimSpace(in.Prompt),
		description: strings.TrimSpace(in.Description),
		timezone:    strings.TrimSpace(in.Timezone),
		recurring:   recurring,
		durable:     in.Durable,
	}
}

func parseClaudeCronList(raw json.RawMessage) ([]claudeCronItemMeta, bool) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, false
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []claudeCronItemMeta
		if err := json.Unmarshal([]byte(trimmed), &list); err == nil {
			return list, true
		}
		return nil, false
	}
	if strings.HasPrefix(trimmed, "{") {
		var wrap struct {
			Jobs      json.RawMessage `json:"jobs"`
			Tasks     json.RawMessage `json:"tasks"`
			Items     json.RawMessage `json:"items"`
			Crons     json.RawMessage `json:"crons"`
			Schedules json.RawMessage `json:"schedules"`
		}
		if err := json.Unmarshal([]byte(trimmed), &wrap); err != nil {
			return nil, false
		}
		for _, cand := range []json.RawMessage{wrap.Jobs, wrap.Tasks, wrap.Items, wrap.Crons, wrap.Schedules} {
			c := strings.TrimSpace(string(cand))
			if strings.HasPrefix(c, "[") {
				var list []claudeCronItemMeta
				if err := json.Unmarshal([]byte(c), &list); err == nil {
					return list, true
				}
			}
		}
	}
	return nil, false
}

func parseJSONObject(raw json.RawMessage, dst any) bool {
	trimmed := strings.TrimSpace(string(raw))
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return false
	}
	return json.Unmarshal([]byte(trimmed), dst) == nil
}

func extractCronIDFromText(text string) string {
	m := claudeCronIDTextPattern.FindStringSubmatch(text)
	if len(m) >= 2 {
		return strings.TrimSpace(m[1])
	}
	return ""
}

func extractClaudeBgTaskIDFromText(text string) string {
	clean := StripANSI(text)
	trimmed := strings.TrimSpace(clean)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "{") {
		var meta claudeBashResultMeta
		if parseJSONObject(json.RawMessage(trimmed), &meta) {
			if id := meta.taskID(); id != "" {
				return id
			}
		}
	}
	if m := claudeBgTaskIDTextPattern.FindStringSubmatch(clean); len(m) >= 2 {
		return cleanParsedToken(m[1])
	}
	return ""
}

func combineStdoutStderr(stdout, stderr string) string {
	if stdout != "" && stderr != "" {
		if strings.HasSuffix(stdout, "\n") {
			return stdout + stderr
		}
		return stdout + "\n" + stderr
	}
	if stdout != "" {
		return stdout
	}
	return stderr
}

func statusReasonFromError(isError bool) string {
	if isError {
		return "error"
	}
	return "completed"
}
