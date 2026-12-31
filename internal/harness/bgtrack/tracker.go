package bgtrack

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出常量、分层枚举与规格定义
// ==============================

const (
	// DefaultPromoteAfter 定义普通同步命令及 Codex unifiedExec 命令默认的 10 秒晋升阈值（design/0081）。
	DefaultPromoteAfter = 10 * time.Second

	// MinPromoteAfter 定义允许配置的最小晋升阈值（1 秒，design/0081）。
	MinPromoteAfter = 1 * time.Second

	// MaxPromoteAfter 定义允许配置的最大晋升阈值（30 秒，design/0081）。
	MaxPromoteAfter = 30 * time.Second

	// DefaultPrePromoteBufferBytes 定义晋升前单任务首段输出有界缓冲默认上限（64 KiB，design/0081）。
	DefaultPrePromoteBufferBytes = 64 << 10

	// DefaultMaxExternalTailBytes 定义通过 [Tracker.TailExternalLogFile] 归档单个外部日志文件的累计字节上限（4 MiB，design/0081）。
	DefaultMaxExternalTailBytes int64 = 4 << 20

	// DefaultExternalLogPollInterval 定义运行中后台任务关联外部日志文件的默认实时轮询间隔（250ms）。
	DefaultExternalLogPollInterval = 250 * time.Millisecond

	// PromoteAfterOptionKey 定义引擎扩展选项中配置晋升阈值的毫秒键名（design/0081）。
	PromoteAfterOptionKey = "bgtrack_promote_after_ms"
)

// SourceTier 表示后台任务观测来源的权威优先级，数值越高越具主导权（design/0081）。
// 高优先级源接管同一槽位后，低优先级旁路自动让位，杜绝看板双影。
type SourceTier int

const (
	// SourceToolObserved 表示通过通用工具调用旁路（如 Bash/run_command）观测到的来源。
	SourceToolObserved SourceTier = 10

	// SourceProtocolNative 表示外部引擎原生协议事件（如 Claude system/task_*、Codex commandExecution）来源。
	SourceProtocolNative SourceTier = 20

	// SourceACPManaged 表示由宿主代管的 ACP terminal/* 客户端终端最高权威来源。
	SourceACPManaged SourceTier = 30
)

// TrackerOptions 定义创建 [Tracker] 所需的会话上下文、晋升预算、安全路径白名单与输出回调。
type TrackerOptions struct {
	SessionID             string                                            // 归属会话 ID
	WorkspaceRoot         string                                            // 归属工作区根目录绝对路径
	SourceEngine          string                                            // 默认来源引擎标识（如 "antigravity"、"claude-code"、"codex"、"pi"、"acp"）
	PromoteAfter          time.Duration                                     // 普通命令晋升等待时长；<=0 采用默认 10s，否则钳位至 [1s, 30s]
	PrePromoteBufferBytes   int                                               // 晋升前单任务首段输出有界缓冲上限；<=0 采用默认 64 KiB
	MaxExternalTailBytes    int64                                             // 单任务外部日志增量归档总上限；<=0 采用默认 4 MiB
	ExternalLogPollInterval time.Duration                                     // 运行中外部日志文件实时增量轮询间隔；<=0 采用默认 250ms
	Clock                   Clock                                             // 时钟与单次定时器实现；nil 时默认使用 [RealClock]
	AllowedLogRoots       []string                                          // 允许 [Tracker.TailExternalLogFile] 访问的根目录白名单
	OnTaskUpdated         func(task *corev1.BackgroundTaskSummary)          // 任务晋升或摘要变更回调（严格在释放锁后调用）
	OnLogChunk            func(taskID string, chunk []byte)                 // 已晋升任务只读日志增量回调（严格在释放锁后调用）
	OnTimelineEvent       func(taskID string, ev *corev1.TaskTimelineEvent) // 已晋升任务结构化时间线事件回调（严格在释放锁后调用）
}

// CommandStartSpec 描述一条待追踪外部命令的启动规格，供 [Tracker.StartPendingCommand] 使用。
type CommandStartSpec struct {
	Key            string     // 可选稳定关联键；为空时依次回退至 ExternalTaskID、ToolCallID 或内部自增序号
	ExternalTaskID string     // 外部引擎分配的任务或进程标识（如 Antigravity TaskId、Codex processId）
	ToolCallID     string     // 关联工具调用 ID
	SubagentID     string     // 可选关联子代理 ID
	Title          string     // 面向用户的任务标题；为空时按命令行首行自动归一化生成
	Kind           string     // 细分类型标签（如 "command"、"daemon"、"monitor"）；为空时默认 "external_command"
	Command        string     // 启动命令行文本
	SourceEngine   string     // 可选覆盖来源引擎标识；为空时采用 [TrackerOptions.SourceEngine]
	SourceTier     SourceTier // 来源权威优先级；零值默认 [SourceToolObserved]
	Immediate      bool       // 为 true 时跳过 10s 门禁并立即晋升广播（仅适用于显式后台/守护，如 IsDaemon/run_in_background/Monitor）
	InitialOutput  []byte     // 可选初始输出字节（含本地 URL 时仅记录元数据与缓冲，不提前晋升）
}

// ImmediateTaskSpec 描述一条已确认的异步后台命令或定时/周期/等待任务规格，供 [Tracker.UpsertImmediate] 使用。
type ImmediateTaskSpec struct {
	Key              string                   // 可选稳定关联键；为空时依次回退至 ExternalTaskID、ToolCallID 或内部自增序号
	TaskID           string                   // 可选显式任务 ID；为空时由来源引擎与关联键确定性生成
	ExternalTaskID   string                   // 外部引擎分配的任务或定时计划 ID
	ToolCallID       string                   // 关联工具调用 ID
	SubagentID       string                   // 可选关联子代理 ID
	Category         corev1.TaskCategory      // 任务分类；未指定时有 ScheduleMeta 默认 SCHEDULE_OR_TIMER，否则 EXTERNAL_ASYNC_COMMAND
	LogFormat        corev1.TaskLogFormat     // 日志呈现格式；未指定时按 Category 自动推断
	Status           corev1.TaskStatus        // 任务状态；未指定时定时任务默认 SCHEDULED，其余默认 RUNNING
	StatusReason     string                   // 可选状态变更机器可读原因码
	Title            string                   // 展示标题
	Kind             string                   // 细分类型标签（如 "external_command"、"schedule"、"cron"、"sleep"）
	Command          string                   // 命令行或调度动作摘要
	DetectedLocalURL string                   // 可选已探测到的本地服务 URL
	ScheduleMeta     *corev1.TaskScheduleMeta // 可选定时/周期/延时任务元数据
	ExitCode         *int32                   // 可选进程退出码；非 nil 时同步置 HasExitCode=true
	SourceEngine     string                   // 可选覆盖来源引擎标识；为空时采用 [TrackerOptions.SourceEngine]
	SourceTier       SourceTier               // 来源权威优先级；零值默认 [SourceProtocolNative]
}

// ParsePromoteAfter 从引擎扩展选项映射 opts 中解析 `bgtrack_promote_after_ms` 毫秒阈值（design/0081）。
// 当键缺失、解析失败或值非正时返回 [DefaultPromoteAfter]（10s）；有效正值统一钳位至 [MinPromoteAfter] 到 [MaxPromoteAfter]。
func ParsePromoteAfter(opts map[string]string) time.Duration {
	if len(opts) == 0 {
		return DefaultPromoteAfter
	}
	raw := strings.TrimSpace(opts[PromoteAfterOptionKey])
	if raw == "" {
		return DefaultPromoteAfter
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms <= 0 {
		return DefaultPromoteAfter
	}
	return clampPromoteAfter(time.Duration(ms) * time.Millisecond)
}

// MakeTaskID 根据来源引擎与外部键生成稳定、确定性且适合作为日志文件名（仅含 `[a-z0-9_-]`）的任务 ID。
func MakeTaskID(sourceEngine, externalKey string) string {
	return makeScopedTaskID("", sourceEngine, externalKey)
}

// IsSubagentToolName 判断工具名是否属于子代理委派类工具（大小写不敏感，兼容命名空间前缀，design/0038 & design/0081）。
// 命中 `Agent`、`Task`、`invoke_subagent`、`spawn_agent`、`spawn_subsession`、`create_subagent` 等子代理工具时返回 true，
// 以阻止子代理被误收录至后台任务列表。
func IsSubagentToolName(name string) bool {
	candidate := normalizeToolName(name)
	switch candidate {
	case "agent",
		"task",
		"invoke_subagent",
		"browser_subagent",
		"spawn_agent",
		"spawn_subagent",
		"spawn_subsession",
		"create_subagent",
		"create_subsession",
		"create_sub_session",
		"subagent",
		"sub_agent",
		"codebase_investigator":
		return true
	default:
		return false
	}
}

// IsSubagentTaskType 判断协议上报的任务类型是否属于子代理生命周期类型（大小写不敏感，design/0081）。
// 命中 `local_agent`、`remote_agent`、`in_process_teammate`、`subagent` 等变体时返回 true。
func IsSubagentTaskType(taskType string) bool {
	switch strings.ToLower(strings.TrimSpace(taskType)) {
	case "local_agent",
		"remote_agent",
		"in_process_teammate",
		"subagent",
		"sub_agent",
		"agent",
		"teammate":
		return true
	default:
		return false
	}
}

// ==============================
// 导出核心状态机 Tracker
// ==============================

type trackerDispatchItem struct {
	summary        *corev1.BackgroundTaskSummary
	logTaskID      string
	logChunk       []byte
	eventTaskID    string
	timelineEvent  *corev1.TaskTimelineEvent
	timelineEvents []*corev1.TaskTimelineEvent
}

// Tracker 维护单个执行引擎会话内外部异步后台命令与定时调度任务的并发安全归约状态机（design/0081）。
//
// 空闲态不驻留任何后台 goroutine，仅在存在待晋升同步命令时按需通过 [Clock.AfterFunc] 挂接单次定时器；
// 所有外部回调均在锁内按提交顺序入队、在锁外由单排空者保序投递，既杜绝锁内回调死锁，又彻底消除跨协程乱序倒挂。
type Tracker struct {
	sessionID               string
	workspaceRoot           string
	sourceEngine            string
	promoteAfter            time.Duration
	prePromoteBufferBytes   int
	maxExternalTailBytes    int64
	externalLogPollInterval time.Duration
	clock                   Clock
	tailer                  *SafeFileTailer
	onTaskUpdated           func(*corev1.BackgroundTaskSummary)
	onLogChunk              func(taskID string, chunk []byte)
	onTimelineEvent         func(taskID string, ev *corev1.TaskTimelineEvent)

	mu                sync.Mutex            // 保护下方全部状态表、保序投递队列与运行期字段
	closed            bool                  // 标记 Tracker 是否已调用 Close
	nextAutoSeq       uint64                // 缺省键自增序号
	slots             map[string]*taskSlot  // taskID -> 任务槽位
	keyIndex          map[string]*taskSlot  // 任意别名（taskID/key/toolCallID/externalTaskID）-> 任务槽位
	closeHooks        []func()              // Close 时在锁外按逆序触发的联动清理钩子
	pollStopCh        chan struct{}         // 非 nil 表示外部日志实时轮询协程正在运行
	pollDoneCh        chan struct{}         // 轮询协程退出后关闭，供 Close 确定性回收
	pendingDispatches []trackerDispatchItem // 与 mu 状态提交严格一致的 FIFO 外部回调队列
	dispatching       bool                  // 标记当前是否已有调用协程正在锁外串行排空 pendingDispatches
}

// NewTracker 按 opts 创建并发安全的 [Tracker] 实例。
func NewTracker(opts TrackerOptions) *Tracker {
	clk := opts.Clock
	if clk == nil {
		clk = RealClock{}
	}
	preBuf := opts.PrePromoteBufferBytes
	if preBuf <= 0 {
		preBuf = DefaultPrePromoteBufferBytes
	}
	maxTail := opts.MaxExternalTailBytes
	if maxTail <= 0 {
		maxTail = DefaultMaxExternalTailBytes
	}
	pollInterval := opts.ExternalLogPollInterval
	if pollInterval <= 0 {
		pollInterval = DefaultExternalLogPollInterval
	}
	engine := normalizeEngine(opts.SourceEngine)
	return &Tracker{
		sessionID:               strings.TrimSpace(opts.SessionID),
		workspaceRoot:           strings.TrimSpace(opts.WorkspaceRoot),
		sourceEngine:            engine,
		promoteAfter:            clampPromoteAfter(opts.PromoteAfter),
		prePromoteBufferBytes:   preBuf,
		maxExternalTailBytes:    maxTail,
		externalLogPollInterval: pollInterval,
		clock:                   clk,
		tailer:                  NewSafeFileTailer(opts.AllowedLogRoots),
		onTaskUpdated:           opts.OnTaskUpdated,
		onLogChunk:              opts.OnLogChunk,
		onTimelineEvent:         opts.OnTimelineEvent,
		slots:                   make(map[string]*taskSlot),
		keyIndex:                make(map[string]*taskSlot),
	}
}

// MakeTaskID 在当前会话作用域内根据来源引擎与外部键生成稳定确定性的任务 ID。
// 当 sourceEngine 为空时自动沿用 [TrackerOptions.SourceEngine]；纳入会话 ID 参与哈希以防跨会话主键冲突。
func (t *Tracker) MakeTaskID(sourceEngine, externalKey string) string {
	if t == nil {
		return MakeTaskID(sourceEngine, externalKey)
	}
	eng := normalizeEngine(sourceEngine)
	if eng == "" {
		eng = t.sourceEngine
	}
	return makeScopedTaskID(t.sessionID, eng, externalKey)
}

// StartPendingCommand 登记一条外部命令并启动按需 10 秒晋升门禁，返回稳定任务 ID。
//
// 仅当 `req.Immediate == true`（显式后台/守护进程）时跳过等待立即 0 延迟晋升并触发任务摘要与首段日志回调；
// 若 `req.InitialOutput` 中探测到本地服务 URL，仅记录 `DetectedLocalUrl` 元数据并暂存缓冲而不提前晋升。
// 若对应键已被更高 [SourceTier]（如 [SourceACPManaged]）接管，则不产生重复任务或定时器。
func (t *Tracker) StartPendingCommand(req CommandStartSpec) string {
	if t == nil {
		return ""
	}
	tier := req.SourceTier
	if tier == 0 {
		tier = SourceToolObserved
	}
	engine := normalizeEngine(req.SourceEngine)
	if engine == "" {
		engine = t.sourceEngine
	}
	key := strings.TrimSpace(req.Key)
	externalID := strings.TrimSpace(req.ExternalTaskID)
	toolCallID := strings.TrimSpace(req.ToolCallID)
	subagentID := strings.TrimSpace(req.SubagentID)

	var (
		emitSummary *corev1.BackgroundTaskSummary
		emitLogID   string
		emitLog     []byte
		emitEvents  []*corev1.TaskTimelineEvent
		taskID      string
	)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return ""
	}

	existing := t.findSlotLocked(key, toolCallID, externalID)
	if existing != nil {
		t.indexAliasLocked(existing, key)
		t.indexAliasLocked(existing, toolCallID)
		t.indexAliasLocked(existing, externalID)
		taskID = existing.taskID

		if existing.managedExternally || existing.tier > tier {
			// 高优先级源（如 ACP 托管或协议原生）已接管该槽位：仅在非外部托管槽位合并补充字段。
			if !existing.managedExternally {
				changed := mergeSupplementalCommandLocked(existing, req, t.clock.NowUnixMs())
				if changed && existing.promoted {
					emitSummary = cloneSummary(existing.summary)
				}
			}
			t.enqueueDispatchLocked(emitSummary, "", nil, "", nil, nil)
			t.mu.Unlock()
			t.drainDispatches()
			return taskID
		}

		// 同级或更高优先级重入已有槽位。
		existing.tier = tier
		applyCommandSpecLocked(existing, req, engine, t.clock.NowUnixMs())
		urlUpdated := false
		if len(req.InitialOutput) > 0 {
			detected := t.detectURLWithCarryLocked(existing, req.InitialOutput)
			if detected != "" && existing.summary.DetectedLocalUrl == "" {
				existing.summary.DetectedLocalUrl = detected
				urlUpdated = true
			}
		}
		if req.Immediate {
			emitSummary, emitLogID, emitLog, emitEvents = t.promoteSlotLocked(existing, req.InitialOutput)
		} else if existing.promoted {
			if len(req.InitialOutput) > 0 {
				emitLogID = existing.taskID
				emitLog = bytes.Clone(req.InitialOutput)
				existing.summary.LogSizeBytes += uint64(len(emitLog))
			}
			if urlUpdated {
				emitSummary = cloneSummary(existing.summary)
			}
		} else if len(req.InitialOutput) > 0 {
			appendPrePromoteBufferLocked(existing, req.InitialOutput, t.prePromoteBufferBytes)
		}
		t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, emitLogID, nil, emitEvents)
		t.mu.Unlock()
		t.drainDispatches()
		return taskID
	}

	canonicalKey := firstNonEmpty(key, externalID, toolCallID)
	if canonicalKey == "" {
		t.nextAutoSeq++
		canonicalKey = fmt.Sprintf("cmd-%d", t.nextAutoSeq)
	}
	taskID = makeScopedTaskID(t.sessionID, engine, canonicalKey)
	now := t.clock.NowUnixMs()

	kind := strings.TrimSpace(req.Kind)
	if kind == "" {
		kind = "external_command"
	}
	command := strings.TrimSpace(req.Command)
	title := normalizeTaskTitle(req.Title, command, externalID, kind)

	slot := &taskSlot{
		taskID: taskID,
		tier:   tier,
		summary: &corev1.BackgroundTaskSummary{
			TaskId:         taskID,
			SessionId:      t.sessionID,
			WorkspaceRoot:  t.workspaceRoot,
			Scope:          corev1.TaskScope_TASK_SCOPE_SESSION,
			Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
			Title:          title,
			Kind:           kind,
			Command:        command,
			CreatedUnixMs:  now,
			UpdatedUnixMs:  now,
			Category:       corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			LogFormat:      corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM,
			Capabilities:   buildExternalCapabilities(corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND, corev1.TaskStatus_TASK_STATUS_RUNNING, engine, externalID),
			SourceEngine:   engine,
			ExternalTaskId: externalID,
			ToolCallId:     toolCallID,
			SubagentId:     subagentID,
		},
		tailOffsets: make(map[string]int64),
	}
	t.slots[taskID] = slot
	t.indexAliasLocked(slot, taskID)
	t.indexAliasLocked(slot, key)
	t.indexAliasLocked(slot, toolCallID)
	t.indexAliasLocked(slot, externalID)

	if len(req.InitialOutput) > 0 {
		if detectedURL := t.detectURLWithCarryLocked(slot, req.InitialOutput); detectedURL != "" {
			slot.summary.DetectedLocalUrl = detectedURL
		}
	}

	if req.Immediate {
		emitSummary, emitLogID, emitLog, emitEvents = t.promoteSlotLocked(slot, req.InitialOutput)
	} else {
		if len(req.InitialOutput) > 0 {
			appendPrePromoteBufferLocked(slot, req.InitialOutput, t.prePromoteBufferBytes)
		}
		var timerRef Timer
		timerRef = t.clock.AfterFunc(t.promoteAfter, func() {
			t.onPromoteTimerFired(slot, timerRef)
		})
		slot.promoteTimer = timerRef
	}

	t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, emitLogID, nil, emitEvents)
	t.mu.Unlock()
	t.drainDispatches()
	return taskID
}

// UpsertImmediate 以 0 延迟创建或更新已确认的外部后台命令或定时/周期/等待任务，返回任务 ID。
//
// 严格遵循 [SourceTier] 高水位守卫：若槽位已由更高 [SourceTier] 接管，则保留权威状态与核心标识，
// 仅合并非空补充字段（如 ToolCallId、DetectedLocalUrl）；若槽位归属 [SourceACPManaged] 占位，则完全静默。
func (t *Tracker) UpsertImmediate(spec ImmediateTaskSpec) string {
	if t == nil {
		return ""
	}
	tier := spec.SourceTier
	if tier == 0 {
		tier = SourceProtocolNative
	}
	engine := normalizeEngine(spec.SourceEngine)
	if engine == "" {
		engine = t.sourceEngine
	}
	key := strings.TrimSpace(spec.Key)
	explicitTaskID := strings.TrimSpace(spec.TaskID)
	externalID := strings.TrimSpace(spec.ExternalTaskID)
	toolCallID := strings.TrimSpace(spec.ToolCallID)
	subagentID := strings.TrimSpace(spec.SubagentID)

	var (
		emitSummary *corev1.BackgroundTaskSummary
		emitLogID   string
		emitLog     []byte
		emitEvents  []*corev1.TaskTimelineEvent
		taskID      string
	)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return ""
	}

	existing := t.findSlotLocked(explicitTaskID, key, externalID, toolCallID)
	if existing != nil {
		t.indexAliasLocked(existing, explicitTaskID)
		t.indexAliasLocked(existing, key)
		t.indexAliasLocked(existing, externalID)
		t.indexAliasLocked(existing, toolCallID)
		taskID = existing.taskID

		if existing.managedExternally {
			t.mu.Unlock()
			return taskID
		}

		now := t.clock.NowUnixMs()
		if existing.tier > tier {
			// 高水位守卫：拒绝低优先级旁路覆盖权威状态与核心字段，仅合并缺失补充信息。
			changed := mergeSupplementalImmediateLocked(existing, spec, now)
			if changed && existing.promoted {
				emitSummary = cloneSummary(existing.summary)
			}
			t.enqueueDispatchLocked(emitSummary, "", nil, "", nil, nil)
			t.mu.Unlock()
			t.drainDispatches()
			return taskID
		}

		existing.tier = tier
		applyImmediateSpecLocked(existing, spec, engine, now)
		if !existing.promoted {
			emitSummary, emitLogID, emitLog, emitEvents = t.promoteSlotLocked(existing, nil)
		} else {
			if existing.promoteTimer != nil {
				existing.promoteTimer.Stop()
				existing.promoteTimer = nil
			}
			emitSummary = cloneSummary(existing.summary)
		}
		t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, emitLogID, nil, emitEvents)
		t.mu.Unlock()
		t.drainDispatches()
		return taskID
	}

	canonicalKey := firstNonEmpty(key, externalID, toolCallID)
	if explicitTaskID != "" {
		taskID = explicitTaskID
	} else {
		if canonicalKey == "" {
			t.nextAutoSeq++
			canonicalKey = fmt.Sprintf("task-%d", t.nextAutoSeq)
		}
		taskID = makeScopedTaskID(t.sessionID, engine, canonicalKey)
	}

	now := t.clock.NowUnixMs()
	category := resolveCategory(spec.Category, spec.ScheduleMeta)
	logFormat := resolveLogFormat(spec.LogFormat, category)
	status := resolveStatus(spec.Status, category)
	kind := strings.TrimSpace(spec.Kind)
	if kind == "" {
		if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			kind = "schedule"
		} else {
			kind = "external_command"
		}
	}
	command := strings.TrimSpace(spec.Command)
	title := normalizeTaskTitle(spec.Title, command, externalID, kind)
	detectedURL := normalizeDetectedURLInput(spec.DetectedLocalURL)

	summary := &corev1.BackgroundTaskSummary{
		TaskId:           taskID,
		SessionId:        t.sessionID,
		WorkspaceRoot:    t.workspaceRoot,
		Scope:            corev1.TaskScope_TASK_SCOPE_SESSION,
		Status:           status,
		Title:            title,
		Kind:             kind,
		Command:          command,
		CreatedUnixMs:    now,
		UpdatedUnixMs:    now,
		Category:         category,
		LogFormat:        logFormat,
		Capabilities:     buildExternalCapabilities(category, status, engine, externalID),
		SourceEngine:     engine,
		ExternalTaskId:   externalID,
		ToolCallId:       toolCallID,
		SubagentId:       subagentID,
		DetectedLocalUrl: detectedURL,
		ScheduleMeta:     cloneScheduleMeta(spec.ScheduleMeta),
		StatusReason:     strings.TrimSpace(spec.StatusReason),
	}
	if spec.ExitCode != nil {
		summary.ExitCode = *spec.ExitCode
		summary.HasExitCode = true
	}
	finished := !IsActiveStatus(status)
	if finished {
		summary.FinishedUnixMs = now
	}

	slot := &taskSlot{
		taskID:      taskID,
		tier:        tier,
		promoted:    true,
		finished:    finished,
		summary:     summary,
		tailOffsets: make(map[string]int64),
	}
	t.slots[taskID] = slot
	t.indexAliasLocked(slot, taskID)
	t.indexAliasLocked(slot, key)
	t.indexAliasLocked(slot, externalID)
	t.indexAliasLocked(slot, toolCallID)

	emitSummary = cloneSummary(summary)
	t.enqueueDispatchLocked(emitSummary, "", nil, "", nil, nil)
	t.mu.Unlock()
	t.drainDispatches()
	return taskID
}

// AppendOutput 向 key 对应的后台任务追加原始只读日志字节增量。
//
// 若任务尚未晋升，字节暂存于单任务 64 KiB 有界首段缓冲，探测到本地监听 URL 时仅记录
// `DetectedLocalUrl` 元数据供后续满 10 秒晋升时携带，绝不提前绕过晋升门禁；
// 若任务已晋升，则同步更新本地 URL 并在释放锁后触发 [TrackerOptions.OnLogChunk]。
func (t *Tracker) AppendOutput(key string, chunk []byte) {
	t.appendOutput(key, chunk, true)
}

func (t *Tracker) appendOutput(key string, chunk []byte, recordSnapshot bool) {
	if t == nil || len(chunk) == 0 {
		return
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return
	}

	var (
		emitSummary *corev1.BackgroundTaskSummary
		emitLogID   string
		emitLog     []byte
	)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally {
		t.mu.Unlock()
		return
	}

	if recordSnapshot {
		slot.lastSnapshot = retainTailString(slot.lastSnapshot+string(chunk), snapshotHistoryCapBytes)
	}

	detected := t.detectURLWithCarryLocked(slot, chunk)
	if !slot.promoted {
		if detected != "" && slot.summary.DetectedLocalUrl == "" {
			slot.summary.DetectedLocalUrl = detected
		}
		appendPrePromoteBufferLocked(slot, chunk, t.prePromoteBufferBytes)
		t.mu.Unlock()
		return
	}

	out := bytes.Clone(chunk)
	slot.summary.LogSizeBytes += uint64(len(out))
	if detected != "" && slot.summary.DetectedLocalUrl != detected {
		slot.summary.DetectedLocalUrl = detected
		slot.summary.UpdatedUnixMs = t.clock.NowUnixMs()
		emitSummary = cloneSummary(slot.summary)
	}
	emitLogID = slot.taskID
	emitLog = out
	t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, "", nil, nil)
	t.mu.Unlock()

	t.drainDispatches()
}

// AppendDeduplicatedLogSnapshot 对周期快照类工具返回的完整或近期日志窗口执行后缀-前缀重叠去重，
// 仅将新增尾部增量追加至对应任务日志流（供 Antigravity manage_task(status) 等工具复用）。
func (t *Tracker) AppendDeduplicatedLogSnapshot(key string, fullOrRecent string) {
	if t == nil || fullOrRecent == "" {
		return
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally {
		t.mu.Unlock()
		return
	}
	delta := computeSnapshotDelta(slot.lastSnapshot, fullOrRecent)
	if delta == "" {
		t.mu.Unlock()
		return
	}
	slot.lastSnapshot = retainTailString(slot.lastSnapshot+delta, snapshotHistoryCapBytes)
	t.mu.Unlock()

	t.appendOutput(trimmedKey, []byte(delta), false)
}

// AppendAgentInputMarker 向对应任务的只读日志流追加可读分隔记录（`\r\n[智能体输入] <input>\r\n`），
// 供 Antigravity manage_task(send_input) 与 Codex terminalInteraction 记录智能体交互轨迹。
func (t *Tracker) AppendAgentInputMarker(key string, input string) {
	if t == nil || input == "" {
		return
	}
	display := strings.TrimRight(input, "\r\n")
	if display == "" {
		display = "<Enter>"
	}
	marker := "\r\n[智能体输入] " + display + "\r\n"
	// 交互轨迹标记不写入 lastSnapshot，避免破坏后续外部日志快照的后缀重叠去重。
	t.appendOutput(key, []byte(marker), false)
}

// AppendTimelineEvent 为任务记录一条结构化时间线事件，自动补齐 EventId 与 TimestampUnixMs。
//
// 若任务已晋升，则在释放锁后立即触发 [TrackerOptions.OnTimelineEvent]；
// 若任务尚未晋升，则在内存有界队列中暂存，待满足 10 秒晋升后按序补发（若未满阈值即结束则随槽位静默丢弃）；
// 若任务未找到或被外部代管则静默忽略。
func (t *Tracker) AppendTimelineEvent(key string, ev *corev1.TaskTimelineEvent) {
	if t == nil || ev == nil {
		return
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally {
		t.mu.Unlock()
		return
	}
	cloned := cloneTimelineEvent(ev)
	if strings.TrimSpace(cloned.EventId) == "" {
		slot.nextEventSeq++
		cloned.EventId = fmt.Sprintf("ev_%s_%d", slot.taskID, slot.nextEventSeq)
	}
	if cloned.TimestampUnixMs == 0 {
		cloned.TimestampUnixMs = t.clock.NowUnixMs()
	}
	if !slot.promoted {
		appendPrePromoteEventLocked(slot, cloned)
		t.mu.Unlock()
		return
	}
	taskID := slot.taskID
	t.enqueueDispatchLocked(nil, "", nil, taskID, cloned, nil)
	t.mu.Unlock()

	t.drainDispatches()
}

// FinishCommand 将 key 对应任务收敛为终态。
//
// 若任务尚未晋升，立即停止晋升定时器并彻底销毁内存槽位（零事件、零噪音）；
// 若任务已晋升，则停止定时器、写入终态与退出码、清空全部能力位并广播任务更新。
// 当 keepIfPromoted 为 false 时，在生成终态快照后立即回收内存槽位。
func (t *Tracker) FinishCommand(key string, status corev1.TaskStatus, exitCode *int32, reason string, keepIfPromoted bool) {
	if t == nil {
		return
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return
	}

	var (
		emitSummary   *corev1.BackgroundTaskSummary
		drainTaskID   string
		drainLogFiles []string
	)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally {
		t.mu.Unlock()
		return
	}
	if slot.promoted && !slot.finished && len(slot.watchedLogFiles) > 0 {
		drainTaskID = slot.taskID
		drainLogFiles = make([]string, 0, len(slot.watchedLogFiles))
		for path := range slot.watchedLogFiles {
			drainLogFiles = append(drainLogFiles, path)
		}
		clear(slot.watchedLogFiles)
	}
	t.mu.Unlock()

	// 若该已晋升任务挂载了实时轮询的外部日志文件，终态广播前先在锁外执行一次最终增量排空。
	for _, path := range drainLogFiles {
		_, _ = t.TailExternalLogFile(drainTaskID, path)
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	slot = t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally {
		t.mu.Unlock()
		return
	}
	if slot.promoteTimer != nil {
		slot.promoteTimer.Stop()
		slot.promoteTimer = nil
	}
	clear(slot.watchedLogFiles)
	if !slot.promoted {
		t.deleteSlotLocked(slot)
		t.mu.Unlock()
		return
	}

	finalStatus := status
	if finalStatus == corev1.TaskStatus_TASK_STATUS_UNSPECIFIED || IsActiveStatus(finalStatus) {
		finalStatus = corev1.TaskStatus_TASK_STATUS_EXITED
	}
	now := t.clock.NowUnixMs()
	slot.finished = true
	slot.summary.Status = finalStatus
	slot.summary.StatusReason = strings.TrimSpace(reason)
	slot.summary.UpdatedUnixMs = now
	slot.summary.FinishedUnixMs = now
	slot.summary.Capabilities = buildExternalCapabilities(slot.summary.Category, finalStatus, slot.summary.SourceEngine, slot.summary.ExternalTaskId)
	if exitCode != nil {
		slot.summary.ExitCode = *exitCode
		slot.summary.HasExitCode = true
	}
	emitSummary = cloneSummary(slot.summary)

	if !keepIfPromoted {
		t.deleteSlotLocked(slot)
	}
	t.enqueueDispatchLocked(emitSummary, "", nil, "", nil, nil)
	t.mu.Unlock()

	t.drainDispatches()
}

// PromoteNow 显式立即晋升 key 对应的待晋升槽位，并刷出其已暂存的首段日志。
// 若该槽位已晋升、已完成、不存在或受 ACP 外部代管则返回 false。
func (t *Tracker) PromoteNow(key string) bool {
	if t == nil {
		return false
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return false
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally || slot.finished || slot.promoted {
		t.mu.Unlock()
		return false
	}
	emitSummary, emitLogID, emitLog, emitEvents := t.promoteSlotLocked(slot, nil)
	t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, emitLogID, nil, emitEvents)
	t.mu.Unlock()

	t.drainDispatches()
	return true
}

// BindExternalID 为 existingKey 定位到的任务槽绑定外部标识 externalID 别名。
//
// 绑定后调用方可使用 existingKey 或 externalID 任意键继续追加日志、记录事件或结束任务；
// 若 externalID 此前已存在更高优先级槽位，则自动将低优先级槽位合入高优先级槽位以防双影。
// 当槽位已晋升且 ExternalTaskId 发生变化时，同步广播最新任务摘要。
func (t *Tracker) BindExternalID(existingKey, externalID string) bool {
	if t == nil {
		return false
	}
	srcKey := strings.TrimSpace(existingKey)
	extID := strings.TrimSpace(externalID)
	if srcKey == "" || extID == "" {
		return false
	}

	var (
		supersededSummary *corev1.BackgroundTaskSummary
		emitSummary       *corev1.BackgroundTaskSummary
		emitLogID         string
		emitLog           []byte
		emitEventID       string
		emitEvents        []*corev1.TaskTimelineEvent
	)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	srcSlot := t.keyIndex[srcKey]
	if srcSlot == nil {
		t.mu.Unlock()
		return false
	}

	if dstSlot := t.keyIndex[extID]; dstSlot != nil && dstSlot != srcSlot {
		// 两个别名已指向不同槽位：按高水位保留权威槽位并迁移别名与未发缓冲。
		keeper, dropped := dstSlot, srcSlot
		if srcSlot.tier > dstSlot.tier || (srcSlot.tier == dstSlot.tier && srcSlot.promoted && !dstSlot.promoted) {
			keeper, dropped = srcSlot, dstSlot
		}
		if dropped.promoteTimer != nil {
			dropped.promoteTimer.Stop()
			dropped.promoteTimer = nil
		}
		if dropped.promoted && !dropped.finished && !dropped.managedExternally && dropped.summary != nil {
			now := t.clock.NowUnixMs()
			dropped.finished = true
			supersededSummary = cloneSummary(dropped.summary)
			supersededSummary.Status = corev1.TaskStatus_TASK_STATUS_CANCELLED
			supersededSummary.StatusReason = "superseded_by_native_task"
			supersededSummary.UpdatedUnixMs = now
			supersededSummary.FinishedUnixMs = now
			supersededSummary.Capabilities = buildExternalCapabilities(
				supersededSummary.Category,
				corev1.TaskStatus_TASK_STATUS_CANCELLED,
				supersededSummary.SourceEngine,
				supersededSummary.ExternalTaskId,
			)
		}
		if !keeper.managedExternally {
			if keeper.summary.ToolCallId == "" && dropped.summary != nil && dropped.summary.ToolCallId != "" {
				keeper.summary.ToolCallId = dropped.summary.ToolCallId
			}
			if keeper.summary.ExternalTaskId == "" {
				keeper.summary.ExternalTaskId = extID
			}
			keeper.summary.Capabilities = buildExternalCapabilities(
				keeper.summary.Category,
				keeper.summary.Status,
				keeper.summary.SourceEngine,
				keeper.summary.ExternalTaskId,
			)
			if keeper.summary.DetectedLocalUrl == "" && dropped.summary != nil && dropped.summary.DetectedLocalUrl != "" {
				keeper.summary.DetectedLocalUrl = dropped.summary.DetectedLocalUrl
			}
			if keeper.summary.Command == "" && dropped.summary != nil && dropped.summary.Command != "" {
				keeper.summary.Command = dropped.summary.Command
			}
			if len(dropped.preBuf) > 0 {
				if keeper.promoted {
					emitLogID = keeper.taskID
					emitLog = bytes.Clone(dropped.preBuf)
					keeper.summary.LogSizeBytes += uint64(len(emitLog))
				} else {
					appendPrePromoteBufferLocked(keeper, dropped.preBuf, t.prePromoteBufferBytes)
				}
			}
			if len(dropped.preEvents) > 0 {
				if keeper.promoted {
					emitEventID = keeper.taskID
					emitEvents = append(emitEvents, dropped.preEvents...)
				} else {
					for _, pev := range dropped.preEvents {
						appendPrePromoteEventLocked(keeper, pev)
					}
				}
				dropped.preEvents = nil
			}
			if keeper.promoted {
				keeper.summary.UpdatedUnixMs = t.clock.NowUnixMs()
				emitSummary = cloneSummary(keeper.summary)
			}
			for f, off := range dropped.tailOffsets {
				if keeper.tailOffsets == nil {
					keeper.tailOffsets = make(map[string]int64)
				}
				if off > keeper.tailOffsets[f] {
					keeper.tailOffsets[f] = off
				}
			}
			for f := range dropped.watchedLogFiles {
				if keeper.watchedLogFiles == nil {
					keeper.watchedLogFiles = make(map[string]struct{})
				}
				keeper.watchedLogFiles[f] = struct{}{}
			}
			if len(keeper.watchedLogFiles) > 0 && !keeper.finished {
				t.ensureLogPollerLocked()
			}
		}
		clear(dropped.watchedLogFiles)
		t.repointAliasesLocked(dropped, keeper)
		t.indexAliasLocked(keeper, srcKey)
		t.indexAliasLocked(keeper, extID)
		delete(t.slots, dropped.taskID)
		if supersededSummary != nil {
			t.enqueueDispatchLocked(supersededSummary, "", nil, "", nil, nil)
		}
		t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, emitEventID, nil, emitEvents)
		t.mu.Unlock()
		t.drainDispatches()
		return true
	}

	t.indexAliasLocked(srcSlot, extID)
	if !srcSlot.managedExternally && srcSlot.summary != nil && srcSlot.summary.ExternalTaskId != extID {
		srcSlot.summary.ExternalTaskId = extID
		srcSlot.summary.Capabilities = buildExternalCapabilities(
			srcSlot.summary.Category,
			srcSlot.summary.Status,
			srcSlot.summary.SourceEngine,
			srcSlot.summary.ExternalTaskId,
		)
		if srcSlot.promoted {
			srcSlot.summary.UpdatedUnixMs = t.clock.NowUnixMs()
			emitSummary = cloneSummary(srcSlot.summary)
		}
	}
	t.enqueueDispatchLocked(emitSummary, "", nil, "", nil, nil)
	t.mu.Unlock()

	t.drainDispatches()
	return true
}

// TailExternalLogFile 通过内部 [SafeFileTailer] 从授权目录内的外部常规日志文件增量读取数据并注入对应任务。
//
// 每次调用在单任务总封顶预算（默认 4 MiB）内按 512 KiB 步长读取新增字节，读取期间不持有状态锁；
// 若任务尚未晋升，读取到的字节仅暂存至预晋升缓冲并记录本地 URL，绝不提前绕过 10 秒晋升门禁；
// 若任务已晋升，则实时派发至 [TrackerOptions.OnLogChunk]。
// 文件不存在或被提前删除时平滑返回 `(0, nil)`；违反路径安全规则时返回包装了 [ErrUnsafeLogPath] 的错误。
func (t *Tracker) TailExternalLogFile(key, filePath string) (int, error) {
	if t == nil {
		return 0, nil
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return 0, nil
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return 0, nil
	}
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally || slot.finished {
		t.mu.Unlock()
		return 0, nil
	}
	offset := slot.tailOffsets[filePath]
	remaining := t.maxExternalTailBytes - slot.totalTailedBytes
	t.mu.Unlock()

	if remaining <= 0 {
		return 0, nil
	}

	totalAppended := 0
	for remaining > 0 {
		step := DefaultSafeTailMaxBytes
		if remaining < step {
			step = remaining
		}
		reqOffset := offset
		data, nextOffset, exists, err := t.tailer.ReadDelta(filePath, reqOffset, step)
		if err != nil {
			return totalAppended, err
		}
		if !exists {
			return totalAppended, nil
		}

		var (
			emitSummary *corev1.BackgroundTaskSummary
			emitLogID   string
			emitLog     []byte
			continueNow bool
		)

		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return totalAppended, nil
		}
		currSlot := t.keyIndex[trimmedKey]
		if currSlot == nil || currSlot.managedExternally || currSlot.finished {
			t.mu.Unlock()
			return totalAppended, nil
		}

		effectiveData := data
		committed := currSlot.tailOffsets[filePath]
		if committed > reqOffset {
			// 并发排空或另一轮询调用已在锁外窗口推进偏移，按已提交水位裁剪对齐，杜绝双发乱序与偏移倒退。
			if nextOffset <= committed {
				t.mu.Unlock()
				return totalAppended, nil
			}
			readStart := nextOffset - int64(len(data))
			if readStart < 0 {
				readStart = 0
			}
			if committed > readStart {
				trim := int(committed - readStart)
				if trim >= len(data) {
					currSlot.tailOffsets[filePath] = nextOffset
					t.mu.Unlock()
					return totalAppended, nil
				}
				effectiveData = data[trim:]
			}
		}

		currSlot.tailOffsets[filePath] = nextOffset
		offset = nextOffset
		if len(effectiveData) == 0 {
			t.mu.Unlock()
			return totalAppended, nil
		}

		currSlot.totalTailedBytes += int64(len(effectiveData))
		remaining = t.maxExternalTailBytes - currSlot.totalTailedBytes
		if remaining <= 0 && int64(len(data)) == step {
			currSlot.summary.LogTruncated = true
		}

		detected := t.detectURLWithCarryLocked(currSlot, effectiveData)
		urlChanged := detected != "" && currSlot.summary.DetectedLocalUrl != detected
		if urlChanged {
			currSlot.summary.DetectedLocalUrl = detected
		}
		// 同步更新快照去重窗口，避免后续 manage_task(status) 或完成回执重复输出已实时流式采集过的日志。
		currSlot.lastSnapshot = retainTailString(currSlot.lastSnapshot+string(effectiveData), snapshotHistoryCapBytes)

		if !currSlot.promoted {
			appendPrePromoteBufferLocked(currSlot, effectiveData, t.prePromoteBufferBytes)
		} else {
			emitLogID = currSlot.taskID
			emitLog = bytes.Clone(effectiveData)
			currSlot.summary.LogSizeBytes += uint64(len(emitLog))
			if urlChanged {
				currSlot.summary.UpdatedUnixMs = t.clock.NowUnixMs()
				emitSummary = cloneSummary(currSlot.summary)
			}
		}
		totalAppended += len(effectiveData)
		continueNow = int64(len(data)) == step && remaining > 0
		t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, "", nil, nil)
		t.mu.Unlock()

		t.drainDispatches()
		if !continueNow {
			break
		}
	}

	return totalAppended, nil
}

// HasExternalLogSource 报告 key 对应的任务槽位是否已关联外部实时日志文件源（处于轮询监听中或已有偏移记录），
// 供适配器在权威文件日志接管后避免回退灌入截断状态摘要或工具包装信封。
func (t *Tracker) HasExternalLogSource(key string) bool {
	if t == nil {
		return false
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally {
		return false
	}
	return len(slot.watchedLogFiles) > 0 || len(slot.tailOffsets) > 0
}

// WatchExternalLogFile 立即执行一次受白名单守卫的 [Tracker.TailExternalLogFile] 读取，
// 并将 filePath 注册到对应活跃任务的实时轮询表（按 [TrackerOptions.ExternalLogPollInterval]
// 周期增量读取新增字节并实时推流，直至任务结束、路径被安全守卫拒绝或 [Tracker.Close]）。
func (t *Tracker) WatchExternalLogFile(key, filePath string) (int, error) {
	if t == nil {
		return 0, nil
	}
	trimmedKey := strings.TrimSpace(key)
	trimmedPath := strings.TrimSpace(filePath)
	if trimmedKey == "" || trimmedPath == "" {
		return 0, nil
	}

	n, err := t.TailExternalLogFile(trimmedKey, trimmedPath)
	if errors.Is(err, ErrUnsafeLogPath) {
		return n, err
	}

	t.mu.Lock()
	if !t.closed {
		if slot := t.keyIndex[trimmedKey]; slot != nil && !slot.managedExternally && !slot.finished &&
			(slot.summary == nil || IsActiveStatus(slot.summary.Status)) {
			if slot.watchedLogFiles == nil {
				slot.watchedLogFiles = make(map[string]struct{})
			}
			slot.watchedLogFiles[trimmedPath] = struct{}{}
			t.ensureLogPollerLocked()
		}
	}
	t.mu.Unlock()
	return n, err
}

// MarkACPManaged 为指定 toolCallID 与 terminalTaskID 注册 [SourceACPManaged] 最高优先级占位，
// 防止同一工具调用被低优先级工具旁路重复建档产生看板双影（design/0081）。
// 若此前已存在同 toolCallID 的待晋升槽位，将立即停止其晋升定时器并静默压制。
func (t *Tracker) MarkACPManaged(toolCallID, terminalTaskID string) {
	if t == nil {
		return
	}
	tcID := strings.TrimSpace(toolCallID)
	termID := strings.TrimSpace(terminalTaskID)
	if tcID == "" && termID == "" {
		return
	}

	var supersededSummary *corev1.BackgroundTaskSummary

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}

	existing := t.findSlotLocked(tcID, termID)
	if existing != nil {
		if existing.promoteTimer != nil {
			existing.promoteTimer.Stop()
			existing.promoteTimer = nil
		}
		if existing.promoted && !existing.finished && !existing.managedExternally && existing.summary != nil {
			now := t.clock.NowUnixMs()
			existing.finished = true
			existing.summary.Status = corev1.TaskStatus_TASK_STATUS_CANCELLED
			existing.summary.StatusReason = "superseded_by_acp_terminal"
			existing.summary.UpdatedUnixMs = now
			existing.summary.FinishedUnixMs = now
			existing.summary.Capabilities = buildExternalCapabilities(
				existing.summary.Category,
				corev1.TaskStatus_TASK_STATUS_CANCELLED,
				existing.summary.SourceEngine,
				existing.summary.ExternalTaskId,
			)
			supersededSummary = cloneSummary(existing.summary)
		}
		existing.tier = SourceACPManaged
		existing.managedExternally = true
		existing.preBuf = nil
		existing.preEvents = nil
		clear(existing.watchedLogFiles)
		t.indexAliasLocked(existing, tcID)
		t.indexAliasLocked(existing, termID)
		if supersededSummary != nil {
			t.enqueueDispatchLocked(supersededSummary, "", nil, "", nil, nil)
		}
		t.mu.Unlock()
		t.drainDispatches()
		return
	}

	id := firstNonEmpty(termID, tcID)
	slot := &taskSlot{
		taskID:            id,
		tier:              SourceACPManaged,
		managedExternally: true,
		tailOffsets:       make(map[string]int64),
	}
	t.slots[id] = slot
	t.indexAliasLocked(slot, tcID)
	t.indexAliasLocked(slot, termID)
	t.mu.Unlock()
}

// ReconcileMissingExternalTasks 将当前仍处活跃态但外部 ID 未出现在 activeExternalIDs 中的任务收敛至 finalStatus，
// 返回本次实际收敛的任务数（供 Antigravity manage_task(list) 等列表对账场景复用）。
func (t *Tracker) ReconcileMissingExternalTasks(activeExternalIDs map[string]struct{}, finalStatus corev1.TaskStatus, reason string) int {
	return t.ReconcileMissingByCategory(corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED, activeExternalIDs, finalStatus, reason)
}

// ReconcileMissingByCategory 按指定任务分类对活跃外部任务执行缺失对账收敛；
// 当 category 为 [corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED] 时覆盖全部非外部代管活跃任务。
func (t *Tracker) ReconcileMissingByCategory(category corev1.TaskCategory, activeExternalIDs map[string]struct{}, finalStatus corev1.TaskStatus, reason string) int {
	if t == nil {
		return 0
	}
	targetStatus := finalStatus
	if targetStatus == corev1.TaskStatus_TASK_STATUS_UNSPECIFIED || IsActiveStatus(targetStatus) {
		targetStatus = corev1.TaskStatus_TASK_STATUS_EXITED
	}
	trimmedReason := strings.TrimSpace(reason)

	var (
		drainTargets []watchedLogTarget
		updates      []*corev1.BackgroundTaskSummary
	)

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return 0
	}
	for _, slot := range t.slots {
		if slot.managedExternally || !slot.promoted || slot.finished || slot.summary == nil {
			continue
		}
		if !IsActiveStatus(slot.summary.Status) {
			continue
		}
		if category != corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED && slot.summary.Category != category {
			continue
		}
		extID := strings.TrimSpace(slot.summary.ExternalTaskId)
		if extID == "" {
			continue
		}
		if _, alive := activeExternalIDs[extID]; alive {
			continue
		}
		for path := range slot.watchedLogFiles {
			drainTargets = append(drainTargets, watchedLogTarget{taskID: slot.taskID, filePath: path})
		}
	}
	t.mu.Unlock()

	// 收敛终态前在锁外先排空缺失任务的最后一段日志文件增量，避免遗漏退出前最后 0–250ms 的输出。
	for _, target := range drainTargets {
		_, _ = t.TailExternalLogFile(target.taskID, target.filePath)
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return 0
	}
	now := t.clock.NowUnixMs()
	for _, slot := range t.slots {
		if slot.managedExternally || !slot.promoted || slot.finished || slot.summary == nil {
			continue
		}
		if !IsActiveStatus(slot.summary.Status) {
			continue
		}
		if category != corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED && slot.summary.Category != category {
			continue
		}
		extID := strings.TrimSpace(slot.summary.ExternalTaskId)
		if extID == "" {
			continue
		}
		if _, alive := activeExternalIDs[extID]; alive {
			continue
		}
		if slot.promoteTimer != nil {
			slot.promoteTimer.Stop()
			slot.promoteTimer = nil
		}
		slot.finished = true
		clear(slot.watchedLogFiles)
		slot.summary.Status = targetStatus
		slot.summary.StatusReason = trimmedReason
		slot.summary.UpdatedUnixMs = now
		slot.summary.FinishedUnixMs = now
		slot.summary.Capabilities = buildExternalCapabilities(slot.summary.Category, targetStatus, slot.summary.SourceEngine, slot.summary.ExternalTaskId)
		updates = append(updates, cloneSummary(slot.summary))
	}
	for _, snap := range updates {
		t.enqueueDispatchLocked(snap, "", nil, "", nil, nil)
	}
	t.mu.Unlock()

	t.drainDispatches()
	return len(updates)
}

// Clock 返回状态机使用的只读时钟与单次定时器实现（nil 接收器回退 [RealClock]）。
func (t *Tracker) Clock() Clock {
	if t == nil || t.clock == nil {
		return RealClock{}
	}
	return t.clock
}

// HasActiveTasks 报告当前状态机内是否存在至少一条已晋升且仍处于活跃态（RUNNING 或 SCHEDULED）的非外部代管任务。
func (t *Tracker) HasActiveTasks() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	for _, slot := range t.slots {
		if slot == nil || slot.managedExternally || !slot.promoted || slot.finished || slot.summary == nil {
			continue
		}
		if IsActiveStatus(slot.summary.Status) {
			return true
		}
	}
	return false
}

// GetTask 返回 key 对应已晋升任务摘要的深拷贝；未找到、未晋升或受外部代管时返回 `(nil, false)`。
func (t *Tracker) GetTask(key string) (*corev1.BackgroundTaskSummary, bool) {
	if t == nil {
		return nil, false
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return nil, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	slot := t.keyIndex[trimmedKey]
	if slot == nil || slot.managedExternally || !slot.promoted || slot.summary == nil {
		return nil, false
	}
	return cloneSummary(slot.summary), true
}

// Close 幂等地停止所有挂起晋升定时器、清理内存状态并触发已注册的联动关闭钩子，保证零 goroutine 与定时器泄漏。
func (t *Tracker) Close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	for _, slot := range t.slots {
		if slot.promoteTimer != nil {
			slot.promoteTimer.Stop()
			slot.promoteTimer = nil
		}
		slot.preBuf = nil
		slot.preEvents = nil
		clear(slot.watchedLogFiles)
	}
	clear(t.slots)
	clear(t.keyIndex)
	hooks := t.closeHooks
	t.closeHooks = nil
	pollStop := t.pollStopCh
	pollDone := t.pollDoneCh
	t.pollStopCh = nil
	t.pollDoneCh = nil
	t.mu.Unlock()

	if pollStop != nil {
		close(pollStop)
		if pollDone != nil {
			<-pollDone
		}
	}

	for i := len(hooks) - 1; i >= 0; i-- {
		hooks[i]()
	}
}

func (t *Tracker) registerCloseHook(fn func()) {
	if t == nil || fn == nil {
		return
	}
	t.mu.Lock()
	closed := t.closed
	if !closed {
		t.closeHooks = append(t.closeHooks, fn)
	}
	t.mu.Unlock()
	if closed {
		fn()
	}
}

func (t *Tracker) activeScheduleSnapshots() []*corev1.BackgroundTaskSummary {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	var out []*corev1.BackgroundTaskSummary
	for _, slot := range t.slots {
		if slot == nil || slot.managedExternally || !slot.promoted || slot.finished || slot.summary == nil {
			continue
		}
		if slot.summary.Category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER && IsActiveStatus(slot.summary.Status) {
			out = append(out, cloneSummary(slot.summary))
		}
	}
	return out
}

func (t *Tracker) activeExternalCommandSnapshots() []*corev1.BackgroundTaskSummary {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	var out []*corev1.BackgroundTaskSummary
	for _, slot := range t.slots {
		if slot == nil || slot.managedExternally || !slot.promoted || slot.finished || slot.summary == nil {
			continue
		}
		if slot.summary.Category == corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND && IsActiveStatus(slot.summary.Status) {
			out = append(out, cloneSummary(slot.summary))
		}
	}
	return out
}

// IsActiveStatus 判断给定任务状态是否处于运行或待触发的活跃生命周期（RUNNING 或 SCHEDULED）。
func IsActiveStatus(status corev1.TaskStatus) bool {
	return status == corev1.TaskStatus_TASK_STATUS_RUNNING ||
		status == corev1.TaskStatus_TASK_STATUS_SCHEDULED
}

// ==============================
// 私有槽位结构、定时器回调与内部辅助实现
// ==============================

const (
	urlCarryCapBytes        = 256
	snapshotHistoryCapBytes = 64 << 10
	maxTaskTitleRunes       = 120
	maxPrePromoteEvents     = 64
)

type taskSlot struct {
	taskID            string                        // 规范化稳定任务 ID
	tier              SourceTier                    // 当前槽位权威优先级
	managedExternally bool                          // 为 true 表示由 ACP 客户端终端直接托管，本状态机仅占位防双影
	promoted          bool                          // 是否已晋升并对外广播
	finished          bool                          // 是否已进入终态
	promoteTimer      Timer                         // 挂起的按需 10 秒晋升定时器句柄
	preBuf            []byte                        // 晋升前有界首段日志缓冲（默认 <= 64 KiB）
	preEvents         []*corev1.TaskTimelineEvent   // 晋升前有界时间线事件缓冲（<= 64 条）
	urlCarry          string                        // 跨分片本地 URL 探测尾部窗口（<= 256 B）
	lastSnapshot      string                        // 最近一次快照去重窗口（<= 64 KiB）
	tailOffsets       map[string]int64              // 外部日志文件路径 -> 已读取字节偏移
	watchedLogFiles   map[string]struct{}           // 运行中持续实时轮询的外部日志文件路径集合
	totalTailedBytes  int64                         // 该任务累计从外部日志文件归档的总字节数
	nextEventSeq      uint64                        // 结构化时间线事件自增序号
	summary           *corev1.BackgroundTaskSummary // 当前任务规范摘要
}

type watchedLogTarget struct {
	taskID   string
	filePath string
}

func (t *Tracker) ensureLogPollerLocked() {
	if t.closed || t.pollStopCh != nil {
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	t.pollStopCh = stopCh
	t.pollDoneCh = doneCh
	interval := t.externalLogPollInterval
	if interval <= 0 {
		interval = DefaultExternalLogPollInterval
	}
	go t.runExternalLogPoller(interval, stopCh, doneCh)
}

func (t *Tracker) hasWatchedLogTargetsLocked() bool {
	for _, slot := range t.slots {
		if slot == nil || slot.managedExternally || slot.finished || len(slot.watchedLogFiles) == 0 {
			continue
		}
		if slot.summary != nil && !IsActiveStatus(slot.summary.Status) {
			continue
		}
		return true
	}
	return false
}

func (t *Tracker) snapshotWatchedLogTargets() []watchedLogTarget {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	var targets []watchedLogTarget
	for _, slot := range t.slots {
		if slot == nil || slot.managedExternally || slot.finished || len(slot.watchedLogFiles) == 0 {
			continue
		}
		if slot.summary != nil && !IsActiveStatus(slot.summary.Status) {
			continue
		}
		for filePath := range slot.watchedLogFiles {
			targets = append(targets, watchedLogTarget{
				taskID:   slot.taskID,
				filePath: filePath,
			})
		}
	}
	return targets
}

func (t *Tracker) unwatchExternalLogFile(taskID, filePath string) {
	t.mu.Lock()
	if slot := t.slots[taskID]; slot != nil {
		delete(slot.watchedLogFiles, filePath)
	}
	t.mu.Unlock()
}

func (t *Tracker) runExternalLogPoller(interval time.Duration, stopCh <-chan struct{}, doneCh chan struct{}) {
	defer close(doneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			targets := t.snapshotWatchedLogTargets()
			if len(targets) == 0 {
				t.mu.Lock()
				if t.pollStopCh == stopCh && !t.hasWatchedLogTargetsLocked() {
					t.pollStopCh = nil
					t.pollDoneCh = nil
					t.mu.Unlock()
					return
				}
				t.mu.Unlock()
				continue
			}
			for _, target := range targets {
				select {
				case <-stopCh:
					return
				default:
				}
				if _, err := t.TailExternalLogFile(target.taskID, target.filePath); errors.Is(err, ErrUnsafeLogPath) {
					t.unwatchExternalLogFile(target.taskID, target.filePath)
				}
			}
		}
	}
}

func (t *Tracker) onPromoteTimerFired(slot *taskSlot, timerRef Timer) {
	var (
		emitSummary *corev1.BackgroundTaskSummary
		emitLogID   string
		emitLog     []byte
		emitEvents  []*corev1.TaskTimelineEvent
	)

	t.mu.Lock()
	if t.closed || slot == nil || slot.managedExternally || slot.promoted || slot.finished {
		t.mu.Unlock()
		return
	}
	if slot.promoteTimer != timerRef {
		t.mu.Unlock()
		return
	}
	slot.promoteTimer = nil
	emitSummary, emitLogID, emitLog, emitEvents = t.promoteSlotLocked(slot, nil)
	t.enqueueDispatchLocked(emitSummary, emitLogID, emitLog, emitLogID, nil, emitEvents)
	t.mu.Unlock()

	t.drainDispatches()
}

func (t *Tracker) promoteSlotLocked(slot *taskSlot, extraChunk []byte) (*corev1.BackgroundTaskSummary, string, []byte, []*corev1.TaskTimelineEvent) {
	if slot.promoteTimer != nil {
		slot.promoteTimer.Stop()
		slot.promoteTimer = nil
	}
	if len(extraChunk) > 0 {
		if slot.promoted {
			out := bytes.Clone(extraChunk)
			slot.summary.LogSizeBytes += uint64(len(out))
			slot.summary.UpdatedUnixMs = t.clock.NowUnixMs()
			return cloneSummary(slot.summary), slot.taskID, out, nil
		}
		appendPrePromoteBufferLocked(slot, extraChunk, t.prePromoteBufferBytes)
	}
	slot.promoted = true
	now := t.clock.NowUnixMs()
	slot.summary.UpdatedUnixMs = now
	slot.summary.Capabilities = buildExternalCapabilities(
		slot.summary.Category,
		slot.summary.Status,
		slot.summary.SourceEngine,
		slot.summary.ExternalTaskId,
	)

	var buffered []byte
	if len(slot.preBuf) > 0 {
		buffered = bytes.Clone(slot.preBuf)
		slot.preBuf = nil
		slot.summary.LogSizeBytes += uint64(len(buffered))
	}
	var bufferedEvents []*corev1.TaskTimelineEvent
	if len(slot.preEvents) > 0 {
		bufferedEvents = slot.preEvents
		slot.preEvents = nil
	}
	return cloneSummary(slot.summary), slot.taskID, buffered, bufferedEvents
}

func (t *Tracker) enqueueDispatchLocked(
	summary *corev1.BackgroundTaskSummary,
	logTaskID string,
	logChunk []byte,
	eventTaskID string,
	timelineEvent *corev1.TaskTimelineEvent,
	timelineEvents []*corev1.TaskTimelineEvent,
) {
	if t.closed {
		return
	}
	if summary == nil && (logTaskID == "" || len(logChunk) == 0) &&
		(eventTaskID == "" || (timelineEvent == nil && len(timelineEvents) == 0)) {
		return
	}
	t.pendingDispatches = append(t.pendingDispatches, trackerDispatchItem{
		summary:        summary,
		logTaskID:      logTaskID,
		logChunk:       logChunk,
		eventTaskID:    eventTaskID,
		timelineEvent:  timelineEvent,
		timelineEvents: timelineEvents,
	})
}

func (t *Tracker) drainDispatches() {
	t.mu.Lock()
	if t.dispatching {
		t.mu.Unlock()
		return
	}
	t.dispatching = true
	locked := true
	defer func() {
		if !locked {
			t.mu.Lock()
		}
		t.dispatching = false
		t.mu.Unlock()
	}()
	for len(t.pendingDispatches) > 0 {
		item := t.pendingDispatches[0]
		t.pendingDispatches[0] = trackerDispatchItem{}
		t.pendingDispatches = t.pendingDispatches[1:]
		if len(t.pendingDispatches) == 0 {
			t.pendingDispatches = nil
		}
		t.mu.Unlock()
		locked = false

		t.dispatch(item.summary, item.logTaskID, item.logChunk, item.eventTaskID, item.timelineEvent)
		t.dispatchEvents(item.eventTaskID, item.timelineEvents)

		t.mu.Lock()
		locked = true
	}
}

func (t *Tracker) dispatch(
	summary *corev1.BackgroundTaskSummary,
	logTaskID string,
	logChunk []byte,
	eventTaskID string,
	timelineEvent *corev1.TaskTimelineEvent,
) {
	if summary != nil && t.onTaskUpdated != nil {
		t.onTaskUpdated(summary)
	}
	if logTaskID != "" && len(logChunk) > 0 && t.onLogChunk != nil {
		t.onLogChunk(logTaskID, logChunk)
	}
	if eventTaskID != "" && timelineEvent != nil && t.onTimelineEvent != nil {
		t.onTimelineEvent(eventTaskID, timelineEvent)
	}
}

func (t *Tracker) dispatchEvents(taskID string, events []*corev1.TaskTimelineEvent) {
	if taskID == "" || len(events) == 0 || t.onTimelineEvent == nil {
		return
	}
	for _, ev := range events {
		if ev != nil {
			t.onTimelineEvent(taskID, ev)
		}
	}
}

func appendPrePromoteEventLocked(slot *taskSlot, ev *corev1.TaskTimelineEvent) {
	if slot == nil || ev == nil {
		return
	}
	if len(slot.preEvents) >= maxPrePromoteEvents {
		copy(slot.preEvents, slot.preEvents[1:])
		slot.preEvents[len(slot.preEvents)-1] = ev
		return
	}
	slot.preEvents = append(slot.preEvents, ev)
}

func (t *Tracker) findSlotLocked(keys ...string) *taskSlot {
	for _, k := range keys {
		trimmed := strings.TrimSpace(k)
		if trimmed == "" {
			continue
		}
		if slot := t.keyIndex[trimmed]; slot != nil {
			return slot
		}
	}
	return nil
}

func (t *Tracker) indexAliasLocked(slot *taskSlot, alias string) {
	trimmed := strings.TrimSpace(alias)
	if trimmed == "" || slot == nil {
		return
	}
	t.keyIndex[trimmed] = slot
}

func (t *Tracker) deleteSlotLocked(slot *taskSlot) {
	if slot == nil {
		return
	}
	delete(t.slots, slot.taskID)
	for k, v := range t.keyIndex {
		if v == slot {
			delete(t.keyIndex, k)
		}
	}
	slot.preBuf = nil
	slot.preEvents = nil
	clear(slot.watchedLogFiles)
}

func (t *Tracker) repointAliasesLocked(from, to *taskSlot) {
	for k, v := range t.keyIndex {
		if v == from {
			t.keyIndex[k] = to
		}
	}
}

func (t *Tracker) detectURLWithCarryLocked(slot *taskSlot, chunk []byte) string {
	cleanChunk := StripANSI(string(chunk))
	combined := slot.urlCarry + cleanChunk
	slot.urlCarry = retainTailString(combined, urlCarryCapBytes)
	if url := DetectLocalURL(cleanChunk); url != "" {
		return url
	}
	if slot.urlCarry != cleanChunk {
		return DetectLocalURL(combined)
	}
	return ""
}

func appendPrePromoteBufferLocked(slot *taskSlot, chunk []byte, limit int) {
	if len(chunk) == 0 || limit <= 0 {
		return
	}
	if len(chunk) >= limit {
		tail := trimLeadingUTF8Continuation(chunk[len(chunk)-limit:])
		slot.preBuf = append(slot.preBuf[:0], tail...)
		slot.summary.LogTruncated = true
		return
	}
	if len(slot.preBuf)+len(chunk) <= limit {
		slot.preBuf = append(slot.preBuf, chunk...)
		return
	}
	combined := make([]byte, 0, len(slot.preBuf)+len(chunk))
	combined = append(combined, slot.preBuf...)
	combined = append(combined, chunk...)
	tail := trimLeadingUTF8Continuation(combined[len(combined)-limit:])
	slot.preBuf = append(slot.preBuf[:0], tail...)
	slot.summary.LogTruncated = true
}

func trimLeadingUTF8Continuation(b []byte) []byte {
	i := 0
	for i < len(b) && i < utf8.UTFMax && !utf8.RuneStart(b[i]) {
		i++
	}
	return b[i:]
}

func mergeSupplementalCommandLocked(slot *taskSlot, req CommandStartSpec, now int64) bool {
	if slot.summary == nil {
		return false
	}
	changed := false
	if slot.summary.ToolCallId == "" && strings.TrimSpace(req.ToolCallID) != "" {
		slot.summary.ToolCallId = strings.TrimSpace(req.ToolCallID)
		changed = true
	}
	if slot.summary.ExternalTaskId == "" && strings.TrimSpace(req.ExternalTaskID) != "" {
		slot.summary.ExternalTaskId = strings.TrimSpace(req.ExternalTaskID)
		changed = true
	}
	if slot.summary.SubagentId == "" && strings.TrimSpace(req.SubagentID) != "" {
		slot.summary.SubagentId = strings.TrimSpace(req.SubagentID)
		changed = true
	}
	if slot.summary.Command == "" && strings.TrimSpace(req.Command) != "" {
		slot.summary.Command = strings.TrimSpace(req.Command)
		changed = true
	}
	if slot.summary.Title == "" && strings.TrimSpace(req.Title) != "" {
		slot.summary.Title = normalizeTaskTitle(req.Title, req.Command, req.ExternalTaskID, req.Kind)
		changed = true
	}
	if len(req.InitialOutput) > 0 && slot.summary.DetectedLocalUrl == "" {
		if url := DetectLocalURL(string(req.InitialOutput)); url != "" {
			slot.summary.DetectedLocalUrl = url
			changed = true
		}
	}
	if changed {
		slot.summary.Capabilities = buildExternalCapabilities(
			slot.summary.Category,
			slot.summary.Status,
			slot.summary.SourceEngine,
			slot.summary.ExternalTaskId,
		)
		slot.summary.UpdatedUnixMs = now
	}
	return changed
}

func applyCommandSpecLocked(slot *taskSlot, req CommandStartSpec, engine string, now int64) {
	if slot.summary == nil {
		return
	}
	if engine != "" {
		slot.summary.SourceEngine = engine
	}
	if v := strings.TrimSpace(req.ExternalTaskID); v != "" {
		slot.summary.ExternalTaskId = v
	}
	if v := strings.TrimSpace(req.ToolCallID); v != "" {
		slot.summary.ToolCallId = v
	}
	if v := strings.TrimSpace(req.SubagentID); v != "" {
		slot.summary.SubagentId = v
	}
	if v := strings.TrimSpace(req.Command); v != "" {
		slot.summary.Command = v
	}
	if v := strings.TrimSpace(req.Kind); v != "" {
		slot.summary.Kind = v
	}
	if v := strings.TrimSpace(req.Title); v != "" {
		slot.summary.Title = normalizeTaskTitle(v, slot.summary.Command, slot.summary.ExternalTaskId, slot.summary.Kind)
	}
	slot.summary.Capabilities = buildExternalCapabilities(
		slot.summary.Category,
		slot.summary.Status,
		slot.summary.SourceEngine,
		slot.summary.ExternalTaskId,
	)
	slot.summary.UpdatedUnixMs = now
}

func mergeSupplementalImmediateLocked(slot *taskSlot, spec ImmediateTaskSpec, now int64) bool {
	if slot.summary == nil {
		return false
	}
	changed := false
	if slot.summary.ToolCallId == "" && strings.TrimSpace(spec.ToolCallID) != "" {
		slot.summary.ToolCallId = strings.TrimSpace(spec.ToolCallID)
		changed = true
	}
	if slot.summary.ExternalTaskId == "" && strings.TrimSpace(spec.ExternalTaskID) != "" {
		slot.summary.ExternalTaskId = strings.TrimSpace(spec.ExternalTaskID)
		changed = true
	}
	if slot.summary.SubagentId == "" && strings.TrimSpace(spec.SubagentID) != "" {
		slot.summary.SubagentId = strings.TrimSpace(spec.SubagentID)
		changed = true
	}
	if slot.summary.Command == "" && strings.TrimSpace(spec.Command) != "" {
		slot.summary.Command = strings.TrimSpace(spec.Command)
		changed = true
	}
	if slot.summary.Title == "" && strings.TrimSpace(spec.Title) != "" {
		slot.summary.Title = normalizeTaskTitle(spec.Title, spec.Command, spec.ExternalTaskID, spec.Kind)
		changed = true
	}
	if url := normalizeDetectedURLInput(spec.DetectedLocalURL); url != "" && slot.summary.DetectedLocalUrl == "" {
		slot.summary.DetectedLocalUrl = url
		changed = true
	}
	if slot.summary.ScheduleMeta == nil && spec.ScheduleMeta != nil {
		slot.summary.ScheduleMeta = cloneScheduleMeta(spec.ScheduleMeta)
		changed = true
	}
	if changed {
		slot.summary.Capabilities = buildExternalCapabilities(
			slot.summary.Category,
			slot.summary.Status,
			slot.summary.SourceEngine,
			slot.summary.ExternalTaskId,
		)
		slot.summary.UpdatedUnixMs = now
	}
	return changed
}

func applyImmediateSpecLocked(slot *taskSlot, spec ImmediateTaskSpec, engine string, now int64) {
	if slot.summary == nil {
		return
	}
	if engine != "" {
		slot.summary.SourceEngine = engine
	}
	if v := strings.TrimSpace(spec.ExternalTaskID); v != "" {
		slot.summary.ExternalTaskId = v
	}
	if v := strings.TrimSpace(spec.ToolCallID); v != "" {
		slot.summary.ToolCallId = v
	}
	if v := strings.TrimSpace(spec.SubagentID); v != "" {
		slot.summary.SubagentId = v
	}
	if spec.Category != corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED {
		slot.summary.Category = spec.Category
	} else if spec.ScheduleMeta != nil && slot.summary.Category == corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED {
		slot.summary.Category = corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER
	}
	if spec.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_UNSPECIFIED {
		slot.summary.LogFormat = spec.LogFormat
	} else if slot.summary.LogFormat == corev1.TaskLogFormat_TASK_LOG_FORMAT_UNSPECIFIED {
		slot.summary.LogFormat = resolveLogFormat(corev1.TaskLogFormat_TASK_LOG_FORMAT_UNSPECIFIED, slot.summary.Category)
	}
	if spec.Status != corev1.TaskStatus_TASK_STATUS_UNSPECIFIED {
		slot.summary.Status = spec.Status
	}
	if v := strings.TrimSpace(spec.StatusReason); v != "" {
		slot.summary.StatusReason = v
	}
	if v := strings.TrimSpace(spec.Kind); v != "" {
		slot.summary.Kind = v
	}
	if v := strings.TrimSpace(spec.Command); v != "" {
		slot.summary.Command = v
	}
	if v := strings.TrimSpace(spec.Title); v != "" {
		slot.summary.Title = normalizeTaskTitle(v, slot.summary.Command, slot.summary.ExternalTaskId, slot.summary.Kind)
	}
	if url := normalizeDetectedURLInput(spec.DetectedLocalURL); url != "" {
		slot.summary.DetectedLocalUrl = url
	}
	if spec.ScheduleMeta != nil {
		slot.summary.ScheduleMeta = cloneScheduleMeta(spec.ScheduleMeta)
	}
	if spec.ExitCode != nil {
		slot.summary.ExitCode = *spec.ExitCode
		slot.summary.HasExitCode = true
	}
	slot.summary.Scope = corev1.TaskScope_TASK_SCOPE_SESSION
	slot.summary.Capabilities = buildExternalCapabilities(
		slot.summary.Category,
		slot.summary.Status,
		slot.summary.SourceEngine,
		slot.summary.ExternalTaskId,
	)
	slot.summary.UpdatedUnixMs = now
	if !IsActiveStatus(slot.summary.Status) {
		slot.finished = true
		clear(slot.watchedLogFiles)
		if slot.summary.FinishedUnixMs == 0 {
			slot.summary.FinishedUnixMs = now
		}
	} else {
		slot.finished = false
		slot.summary.FinishedUnixMs = 0
	}
}

func supportsProtocolNativeDirectStop(category corev1.TaskCategory, sourceEngine, externalTaskID string) bool {
	if category != corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND {
		return false
	}
	if strings.TrimSpace(externalTaskID) == "" {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(sourceEngine)) {
	case "claude-code", "claude_code", "claude":
		return true
	default:
		return false
	}
}

func buildExternalCapabilities(
	category corev1.TaskCategory,
	status corev1.TaskStatus,
	sourceEngine string,
	externalTaskID string,
) *corev1.TaskCapabilities {
	if !IsActiveStatus(status) {
		return &corev1.TaskCapabilities{}
	}
	if status == corev1.TaskStatus_TASK_STATUS_RUNNING && supportsProtocolNativeDirectStop(category, sourceEngine, externalTaskID) {
		return &corev1.TaskCapabilities{
			CanWriteInput:       false,
			CanResizeViewport:   false,
			CanStopDirectly:     true,
			CanRequestAgentStop: false,
		}
	}
	return &corev1.TaskCapabilities{
		CanWriteInput:       false,
		CanResizeViewport:   false,
		CanStopDirectly:     false,
		CanRequestAgentStop: true,
	}
}

func resolveCategory(cat corev1.TaskCategory, scheduleMeta *corev1.TaskScheduleMeta) corev1.TaskCategory {
	if cat != corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED {
		return cat
	}
	if scheduleMeta != nil {
		return corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER
	}
	return corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND
}

func resolveLogFormat(format corev1.TaskLogFormat, cat corev1.TaskCategory) corev1.TaskLogFormat {
	if format != corev1.TaskLogFormat_TASK_LOG_FORMAT_UNSPECIFIED {
		return format
	}
	if cat == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
		return corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE
	}
	return corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM
}

func resolveStatus(status corev1.TaskStatus, cat corev1.TaskCategory) corev1.TaskStatus {
	if status != corev1.TaskStatus_TASK_STATUS_UNSPECIFIED {
		return status
	}
	if cat == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
		return corev1.TaskStatus_TASK_STATUS_SCHEDULED
	}
	return corev1.TaskStatus_TASK_STATUS_RUNNING
}

func clampPromoteAfter(d time.Duration) time.Duration {
	if d <= 0 {
		return DefaultPromoteAfter
	}
	if d < MinPromoteAfter {
		return MinPromoteAfter
	}
	if d > MaxPromoteAfter {
		return MaxPromoteAfter
	}
	return d
}

func normalizeEngine(raw string) string {
	return contracts.NormalizeProviderID(raw)
}

func makeScopedTaskID(sessionID, sourceEngine, externalKey string) string {
	eng := sanitizeIDSegment(normalizeEngine(sourceEngine), 16)
	if eng == "" {
		eng = "ext"
	}
	h := sha256.New()
	_, _ = h.Write([]byte(strings.TrimSpace(sessionID)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(eng))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(externalKey)))
	digest := hex.EncodeToString(h.Sum(nil))[:16]
	return fmt.Sprintf("ext_%s_%s", eng, digest)
}

func sanitizeIDSegment(raw string, maxLen int) string {
	var b strings.Builder
	prevSep := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			prevSep = false
		} else if c >= 'A' && c <= 'Z' {
			b.WriteByte(c + ('a' - 'A'))
			prevSep = false
		} else if (c == '-' || c == '_') && b.Len() > 0 && !prevSep {
			b.WriteByte('-')
			prevSep = true
		}
		if b.Len() >= maxLen {
			break
		}
	}
	return strings.TrimRight(b.String(), "-_")
}

func normalizeToolName(raw string) string {
	candidate := strings.ToLower(strings.TrimSpace(raw))
	if candidate == "" {
		return ""
	}
	if idx := strings.LastIndex(candidate, "__"); idx >= 0 && idx+2 < len(candidate) {
		candidate = candidate[idx+2:]
	}
	if idx := strings.LastIndexAny(candidate, ".:/"); idx >= 0 && idx+1 < len(candidate) {
		candidate = candidate[idx+1:]
	}
	return strings.TrimSpace(candidate)
}

func normalizeTaskTitle(title, command, externalID, kind string) string {
	for _, candidate := range []string{title, firstLine(command), externalID, kind} {
		cleaned := collapseWhitespace(StripANSI(candidate))
		if cleaned != "" {
			return truncateRunes(cleaned, maxTaskTitleRunes)
		}
	}
	return "background task"
}

func normalizeDetectedURLInput(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if detected := DetectLocalURL(trimmed); detected != "" {
		return detected
	}
	return ""
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if idx := strings.IndexAny(s, "\r\n"); idx >= 0 {
		return s[:idx]
	}
	return s
}

func collapseWhitespace(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for idx := range s {
		if count == maxRunes {
			return s[:idx]
		}
		count++
	}
	return s
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func retainTailString(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	tail := s[len(s)-maxBytes:]
	i := 0
	for i < len(tail) && i < utf8.UTFMax && !utf8.RuneStart(tail[i]) {
		i++
	}
	return tail[i:]
}

// computeSnapshotDelta 通过 KMP 线性时间寻找 prev 后缀与 curr 前缀的最大重叠长度，
// 仅返回 curr 中尚未出现过的新增尾部内容，避免周期快照反复写入重复日志。
func computeSnapshotDelta(prev, curr string) string {
	if curr == "" {
		return ""
	}
	if prev == "" {
		return curr
	}
	if curr == prev || strings.HasSuffix(prev, curr) {
		return ""
	}
	if strings.HasPrefix(curr, prev) {
		return curr[len(prev):]
	}
	// 当累计流式日志超过 64 KiB 滑动窗口且终态回传了完整大快照时，直接按尾部窗口定位增量起点，防止 KMP 退化为全量重放。
	if len(prev) >= snapshotHistoryCapBytes-utf8.UTFMax && len(curr) > len(prev) {
		if idx := strings.LastIndex(curr, prev); idx >= 0 {
			return curr[idx+len(prev):]
		}
	}

	// 计算 curr 的 KMP 前缀函数 pi，然后用 prev（至多取尾部 len(curr) 字节）做一次线性扫描。
	m := len(curr)
	pi := make([]int, m)
	for i := 1; i < m; i++ {
		j := pi[i-1]
		for j > 0 && curr[i] != curr[j] {
			j = pi[j-1]
		}
		if curr[i] == curr[j] {
			j++
		}
		pi[i] = j
	}

	start := 0
	if len(prev) > m {
		start = len(prev) - m
	}
	j := 0
	for i := start; i < len(prev); i++ {
		for j > 0 && prev[i] != curr[j] {
			j = pi[j-1]
		}
		if prev[i] == curr[j] {
			j++
		}
		if j == m {
			if i == len(prev)-1 {
				return ""
			}
			j = pi[j-1]
		}
	}
	return curr[j:]
}

func cloneSummary(in *corev1.BackgroundTaskSummary) *corev1.BackgroundTaskSummary {
	if in == nil {
		return nil
	}
	out := &corev1.BackgroundTaskSummary{
		TaskId:                in.TaskId,
		SessionId:             in.SessionId,
		WorkspaceRoot:         in.WorkspaceRoot,
		Scope:                 in.Scope,
		Status:                in.Status,
		Title:                 in.Title,
		Kind:                  in.Kind,
		Command:               in.Command,
		Cols:                  in.Cols,
		Rows:                  in.Rows,
		ExitCode:              in.ExitCode,
		ViewportOwnerClientId: in.ViewportOwnerClientId,
		CreatedUnixMs:         in.CreatedUnixMs,
		UpdatedUnixMs:         in.UpdatedUnixMs,
		Category:              in.Category,
		LogFormat:             in.LogFormat,
		SourceEngine:          in.SourceEngine,
		ExternalTaskId:        in.ExternalTaskId,
		ToolCallId:            in.ToolCallId,
		SubagentId:            in.SubagentId,
		DetectedLocalUrl:      in.DetectedLocalUrl,
		HasExitCode:           in.HasExitCode,
		LogTruncated:          in.LogTruncated,
		LogSizeBytes:          in.LogSizeBytes,
		FinishedUnixMs:        in.FinishedUnixMs,
		StatusReason:          in.StatusReason,
	}
	if in.Capabilities != nil {
		out.Capabilities = &corev1.TaskCapabilities{
			CanWriteInput:       in.Capabilities.CanWriteInput,
			CanResizeViewport:   in.Capabilities.CanResizeViewport,
			CanStopDirectly:     in.Capabilities.CanStopDirectly,
			CanRequestAgentStop: in.Capabilities.CanRequestAgentStop,
		}
	}
	if in.ScheduleMeta != nil {
		out.ScheduleMeta = cloneScheduleMeta(in.ScheduleMeta)
	}
	return out
}

func cloneScheduleMeta(in *corev1.TaskScheduleMeta) *corev1.TaskScheduleMeta {
	if in == nil {
		return nil
	}
	return &corev1.TaskScheduleMeta{
		Kind:           in.Kind,
		Expression:     in.Expression,
		Timezone:       in.Timezone,
		PromptSummary:  in.PromptSummary,
		Recurring:      in.Recurring,
		Durable:        in.Durable,
		NextFireUnixMs: in.NextFireUnixMs,
		FireCount:      in.FireCount,
		MaxIterations:  in.MaxIterations,
		AutomationId:   in.AutomationId,
	}
}

func cloneTimelineEvent(in *corev1.TaskTimelineEvent) *corev1.TaskTimelineEvent {
	if in == nil {
		return nil
	}
	return &corev1.TaskTimelineEvent{
		EventId:         in.EventId,
		Kind:            in.Kind,
		Summary:         in.Summary,
		Detail:          in.Detail,
		LinkedSessionId: in.LinkedSessionId,
		TimestampUnixMs: in.TimestampUnixMs,
	}
}
