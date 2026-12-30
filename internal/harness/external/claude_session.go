package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 私有 Claude Code 会话与双向控制流多路复用实现
// ==============================

var (
	_ contracts.HarnessSession          = (*claudeSession)(nil)
	_ contracts.ConfigOptionsSession    = (*claudeSession)(nil)
	_ contracts.SlashCommandsSession    = (*claudeSession)(nil)
	_ contracts.ForkableSession         = (*claudeSession)(nil)
	_ contracts.RollbackCapableSession  = (*claudeSession)(nil)
	_ contracts.PoolMetadataSession     = (*claudeSession)(nil)
	_ contracts.BackgroundTaskStopper   = (*claudeSession)(nil)
	_ contracts.PlanSyncableSession     = (*claudeSession)(nil)
	_ contracts.ContextInventorySession = (*claudeSession)(nil)
	_ contracts.RuntimeProcessInspector = (*claudeSession)(nil)
)

type claudePendingApproval struct {
	ApprovalID   string
	ControlReqID string
	ToolCallID   string
	ToolName     string
	RawInputJSON string
	Suggestions  []json.RawMessage
	TurnCancelCh chan struct{}
}

type claudeSession struct {
	supervisor  *supervisor.ProcessSupervisor
	launchCfg   claudeLaunchConfig
	emitter     *harness.EventEmitter
	bgTracker   *bgtrack.Tracker
	bgAdapter   *bgtrack.ClaudeAdapter
	planTracker *plan.Tracker
	claudeTasks *plan.ClaudeTaskTracker

	writeMu sync.Mutex

	ctrlMu          sync.Mutex
	ctrlSeq         atomic.Uint64
	pendingControls map[string]chan claudeControlRespEnvelope

	stateMu           sync.Mutex
	proc              *supervisor.ManagedProcess
	stdin             *os.File
	stdout            *os.File
	stderr            *os.File
	stderrTail        *tailBuffer
	appendPromptFile  string
	closing           bool
	closed            bool
	externalSessionID string
	currentModel      string
	currentThought    string
	currentMode       string
	initResult        *claudeInitializeResult
	configOptions     []*corev1.SessionConfigOption
	slashCommands     []*corev1.SlashCommandInfo
	activeTurnID      string
	turnCancelCh      chan struct{}
	turnDoneCh        chan struct{}
	interruptedTurn   bool
	boundary          streamBoundary
	boundaryRequestID string // 仅匹配本轮 interrupt 的控制回执。
	lastUserUUID      string
	lastAssistantUUID string
	turnUserUUID      string
	lastMainStepUsage *contracts.UsageTotals // 本轮主线程（parentTU == ""）最新单步推理用量，供构造准确上下文水位（design/0095）
	toolNames         map[string]string
	toolStartTimes    map[string]time.Time
	toolArgTracker    *harness.ToolArgStreamTracker
	asyncSubagents    map[string]string // 后台异步子代理 agentId/task_id -> 规范 SubagentID（"claude-task:<toolUseID>"）
	subagentModels    map[string]string // 子代理规范 SubagentID -> 最近已上报的权威模型标识（防重复广播与短别名降级）
	pendingApprovals  map[string]claudePendingApproval
	redoStack         []contracts.RollbackRedoToken
	procDoneCh        chan struct{}

	rollbackStrat *claudeRollbackStrategy
	closeOnce     sync.Once
}

func newClaudeSession(sup *supervisor.ProcessSupervisor, cfg claudeLaunchConfig) *claudeSession {
	s := &claudeSession{
		supervisor:        sup,
		launchCfg:         cfg,
		emitter:           harness.NewEventEmitter(defaultEventBufSize),
		pendingControls:   make(map[string]chan claudeControlRespEnvelope),
		externalSessionID: strings.TrimSpace(cfg.ExternalSessionID),
		currentModel:      strings.TrimSpace(cfg.InitialModel),
		currentThought:    strings.TrimSpace(cfg.InitialThought),
		currentMode:       mapClaudeModeToVerdor(mapVerdorModeToClaude(cfg.InitialMode)),
		toolNames:         make(map[string]string),
		toolStartTimes:    make(map[string]time.Time),
		toolArgTracker:    harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{}),
		asyncSubagents:    make(map[string]string),
		subagentModels:    make(map[string]string),
		pendingApprovals:  make(map[string]claudePendingApproval),
		planTracker:       plan.NewTracker(),
		claudeTasks:       plan.NewClaudeTaskTracker(),
	}
	if s.externalSessionID != "" {
		s.emitter.SetExternalSessionID(s.externalSessionID)
	}
	wsRoot := strings.TrimSpace(cfg.WorkspaceRoot)
	if wsRoot == "" {
		wsRoot = strings.TrimSpace(cfg.EffectiveCWD)
	}
	s.bgTracker = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       cfg.SessionID,
		WorkspaceRoot:   wsRoot,
		SourceEngine:    "claude-code",
		PromoteAfter:    bgtrack.ParsePromoteAfter(cfg.Opts),
		AllowedLogRoots: buildClaudeAllowedLogRoots(cfg),
		OnTaskUpdated:   s.emitter.EmitBackgroundTaskUpdated,
		OnLogChunk:      s.emitter.EmitBackgroundTaskLogChunk,
		OnTimelineEvent: s.emitter.EmitBackgroundTaskEvent,
	})
	s.bgAdapter = bgtrack.NewClaudeAdapter(s.bgTracker)
	s.rollbackStrat = &claudeRollbackStrategy{sess: s}
	return s
}

// Kind 实现 [contracts.HarnessSession]，返回 Claude Code 引擎枚举类型。
func (s *claudeSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE
}

// Capabilities 实现 [contracts.HarnessSession]，返回结合当前隔离档案动态计算的 Claude Code 能力位图。
func (s *claudeSession) Capabilities() *corev1.HarnessCapabilities {
	skillIso := s.launchCfg.IsoProfile != nil && s.launchCfg.IsoProfile.SupportsSkillIsolation
	mcpOv := s.launchCfg.IsoProfile != nil && s.launchCfg.IsoProfile.SupportsMCPOverride
	return claudeCapabilities(skillIso, mcpOv)
}

// StopBackgroundTask 实现 [contracts.BackgroundTaskStopper]，通过 Claude Code 原生双向 stream-json
// `control_request{subtype:"stop_task", task_id}` 精准终止单个后台任务，绝不中断当前对话轮次。
func (s *claudeSession) StopBackgroundTask(ctx context.Context, externalTaskID string) error {
	if s == nil {
		return fmt.Errorf("%w: claude session is nil", contracts.ErrPreconditionFailed)
	}
	tid := strings.TrimSpace(externalTaskID)
	if tid == "" {
		return fmt.Errorf("%w: external_task_id is required", contracts.ErrInvalidArgument)
	}
	if s.isClosed() {
		return fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctrlCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := s.sendControlRequest(ctrlCtx, map[string]any{
		"subtype": "stop_task",
		"task_id": tid,
	}); err != nil {
		return fmt.Errorf("claude stop_task %q: %w", tid, err)
	}
	return nil
}

// ExternalSessionID 实现 [contracts.HarnessSession]，返回当前绑定的 Claude 外部会话标识。
func (s *claudeSession) ExternalSessionID() string {
	return s.emitter.ExternalSessionID()
}

// Events 实现 [contracts.HarnessSession]，返回只读规范事件流通道。
func (s *claudeSession) Events() <-chan contracts.CanonicalEvent {
	return s.emitter.Events()
}

// SyncPlansState 实现 [contracts.PlanSyncableSession]，在休眠唤醒恢复或原位 Rollback/Redo 后
// 重置并重灌计划归约状态机，同时提取主会话及子代理默认清单条目预热增量任务基线（design/0075）。
func (s *claudeSession) SyncPlansState(plans []*corev1.SessionPlanSnapshot) {
	if s == nil {
		return
	}
	tracker, tasks := s.ensurePlanTrackers()
	tracker.SyncFromProto(plans)
	tasks.Reset()
	if snap, ok := tracker.Snapshot("", plan.DefaultPlanID); ok && snap.Kind == plan.KindChecklist && len(snap.Entries) > 0 {
		tasks.Seed("", snap.Entries)
	}
	for _, snap := range tracker.Snapshots() {
		if snap.SubagentID != "" && snap.PlanID == plan.DefaultPlanID && snap.Kind == plan.KindChecklist && len(snap.Entries) > 0 {
			tasks.Seed(snap.SubagentID, snap.Entries)
		}
	}
}

// RollbackStrategy 实现 [contracts.RollbackCapableSession]，返回 Claude Code 原生无损回退策略。
func (s *claudeSession) RollbackStrategy() contracts.RollbackStrategy {
	return s.rollbackStrat
}

// ExposesMCPTools 实现 [contracts.ContextInventorySession]，报告当前 Claude 会话是否已挂载 verdor-core MCP 通道。
func (s *claudeSession) ExposesMCPTools() bool {
	return s != nil && s.launchCfg.MCPBridge != nil
}

// ToolSchemaLoadMode 实现 [contracts.ContextInventorySession]，按配置与 MCP 通道申报 Claude 工具加载形态。
func (s *claudeSession) ToolSchemaLoadMode() corev1.ToolSchemaLoadMode {
	if !s.ExposesMCPTools() {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED
	}
	if isTruthyOption(optionValue(s.launchCfg.Opts, "lazy_mcp")) ||
		isTruthyOption(configOption(s.launchCfg.Cfg, "lazy_mcp")) ||
		isTruthyOption(optionValue(s.launchCfg.Opts, "env.ENABLE_TOOL_SEARCH")) ||
		isTruthyOption(configOption(s.launchCfg.Cfg, "env.ENABLE_TOOL_SEARCH")) {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_LAZY
	}
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
}

// PoolMetadata 实现 [contracts.PoolMetadataSession]，返回独占子进程的 OS PID 与进程键元数据。
func (s *claudeSession) PoolMetadata() contracts.HarnessPoolMetadata {
	s.stateMu.Lock()
	proc := s.proc
	s.stateMu.Unlock()
	pid := 0
	key := ""
	if proc != nil {
		pid = proc.Record.PID
		if pid > 0 {
			key = fmt.Sprintf("pid:%d", pid)
		}
	}
	return contracts.HarnessPoolMetadata{
		Pooled:       false,
		ProcessKey:   key,
		ExternalProc: true,
		OSPID:        pid,
	}
}

// RuntimeProcessInfo 实现 [contracts.RuntimeProcessInspector]，无阻塞返回独占 Claude Code 子进程的 PID 与 PGID（design/0101）。
func (s *claudeSession) RuntimeProcessInfo() (int, int, bool) {
	if s == nil {
		return 0, 0, false
	}
	s.stateMu.Lock()
	closed := s.closed || s.closing
	proc := s.proc
	s.stateMu.Unlock()
	if closed || proc == nil || proc.Record.PID <= 0 {
		return 0, 0, false
	}
	return proc.Record.PID, proc.Record.PGID, true
}

// ConfigOptions 实现 [contracts.ConfigOptionsSession]，返回当前 Claude 会话动态配置项的深拷贝。
func (s *claudeSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.stateMu.Lock()
	opts := contracts.CloneSessionConfigOptions(s.configOptions)
	s.stateMu.Unlock()
	return opts
}

// SetConfigOption 实现 [contracts.ConfigOptionsSession]，通过控制帧或会话态更新模型、思考深度或权限模式。
func (s *claudeSession) SetConfigOption(
	ctx context.Context,
	optionID string,
	value string,
	_ bool,
	_ bool,
) ([]*corev1.SessionConfigOption, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() {
		return nil, fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
	}

	optID := strings.ToLower(strings.TrimSpace(optionID))
	val := strings.TrimSpace(value)

	switch optID {
	case "model":
		if val == "" {
			return nil, fmt.Errorf("%w: model value is required", contracts.ErrInvalidArgument)
		}
		if _, err := s.sendControlRequest(ctx, map[string]any{
			"subtype": "set_model",
			"model":   val,
		}); err != nil {
			if s.isClosed() {
				return nil, fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
			}
			if ctx != nil && ctx.Err() != nil {
				return nil, fmt.Errorf("claude set_model: %w", err)
			}
			if isInvalidConfigParamError(err) {
				return nil, fmt.Errorf("%w: claude set_model: %v", contracts.ErrInvalidArgument, err)
			}
			return nil, fmt.Errorf("%w: claude set_model: %v", contracts.ErrModelSwitchRequiresRestart, err)
		}
		s.stateMu.Lock()
		s.currentModel = val
		s.configOptions = buildClaudeConfigOptionsWithConfigured(s.initResult, s.launchCfg.ConfiguredModels, s.launchCfg.ConfiguredDefaultModel, s.currentModel, s.currentThought, s.currentMode)
		out := contracts.CloneSessionConfigOptions(s.configOptions)
		s.stateMu.Unlock()
		return out, nil

	case "mode", "permission_mode", "permission-mode":
		mapped := mapVerdorModeToClaude(val)
		if mapped == "" {
			return nil, fmt.Errorf("%w: invalid claude permission mode %q", contracts.ErrInvalidArgument, value)
		}
		if _, err := s.sendControlRequest(ctx, map[string]any{
			"subtype": "set_permission_mode",
			"mode":    mapped,
		}); err != nil {
			return nil, fmt.Errorf("claude set_permission_mode: %w", err)
		}
		verdorMode := mapClaudeModeToVerdor(mapped)
		s.stateMu.Lock()
		s.currentMode = verdorMode
		s.configOptions = buildClaudeConfigOptionsWithConfigured(s.initResult, s.launchCfg.ConfiguredModels, s.launchCfg.ConfiguredDefaultModel, s.currentModel, s.currentThought, s.currentMode)
		out := contracts.CloneSessionConfigOptions(s.configOptions)
		s.stateMu.Unlock()
		return out, nil

	case "thought_level", "effort", "thinking", "reasoning_effort":
		level, tokens, ok := mapThoughtLevelToClaudeBudget(val)
		if !ok {
			return nil, fmt.Errorf("%w: invalid thought_level %q", contracts.ErrInvalidArgument, value)
		}
		// 依据 research/0032 实测结果：Claude Code 控制信道支持 set_max_thinking_tokens（set_effort 不支持）；
		// 若运行期热切超时或被底层拒单，降级返回 ErrEffortSwitchRequiresRestart 交由 SessionActor 走工具安全边界重启续跑。
		if _, err := s.sendControlRequest(ctx, map[string]any{
			"subtype":             "set_max_thinking_tokens",
			"max_thinking_tokens": tokens,
		}); err != nil {
			if s.isClosed() {
				return nil, fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
			}
			if ctx != nil && ctx.Err() != nil {
				return nil, fmt.Errorf("claude set_max_thinking_tokens: %w", err)
			}
			if isInvalidConfigParamError(err) {
				return nil, fmt.Errorf("%w: claude set_max_thinking_tokens: %v", contracts.ErrInvalidArgument, err)
			}
			return nil, fmt.Errorf("%w: claude set_max_thinking_tokens: %v", contracts.ErrEffortSwitchRequiresRestart, err)
		}
		s.stateMu.Lock()
		s.currentThought = level
		s.configOptions = buildClaudeConfigOptionsWithConfigured(s.initResult, s.launchCfg.ConfiguredModels, s.launchCfg.ConfiguredDefaultModel, s.currentModel, s.currentThought, s.currentMode)
		out := contracts.CloneSessionConfigOptions(s.configOptions)
		s.stateMu.Unlock()
		return out, nil

	default:
		return nil, fmt.Errorf("%w: unsupported config option %q", contracts.ErrInvalidArgument, optionID)
	}
}

// ListSlashCommands 实现 [contracts.SlashCommandsSession]，返回握手阶段发现的可用斜杠命令副本列表。
func (s *claudeSession) ListSlashCommands(_ context.Context) ([]*corev1.SlashCommandInfo, error) {
	s.stateMu.Lock()
	cmds := make([]*corev1.SlashCommandInfo, 0, len(s.slashCommands))
	for _, c := range s.slashCommands {
		if c != nil {
			cmds = append(cmds, &corev1.SlashCommandInfo{
				Name:              c.Name,
				Description:       c.Description,
				Usage:             c.Usage,
				Available:         c.Available,
				UnavailableReason: c.UnavailableReason,
				Source:            c.Source,
			})
		}
	}
	s.stateMu.Unlock()
	return cmds, nil
}

// ExecuteSlashCommand 实现 [contracts.SlashCommandsSession]，规范化斜杠前缀并作为新回合提交执行。
func (s *claudeSession) ExecuteSlashCommand(ctx context.Context, rawInput string) (bool, string, error) {
	trimmed := strings.TrimSpace(rawInput)
	if trimmed == "" {
		return false, "", fmt.Errorf("%w: empty slash command", contracts.ErrInvalidArgument)
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	if _, err := s.StartTurn(ctx, contracts.TurnInput{Prompt: trimmed}); err != nil {
		return false, "", err
	}
	return false, "", nil
}

// StartTurn 实现 [contracts.HarnessSession]，编码用户输入帧并写入 Claude 双向 stream-json 通道。
func (s *claudeSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(input.Prompt) == "" && len(input.Attachments) == 0 && len(input.Mentions) == 0 {
		return contracts.TurnHandle{}, fmt.Errorf("%w: prompt or attachments is required", contracts.ErrInvalidArgument)
	}
	if s.isClosed() {
		return contracts.TurnHandle{}, fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
	}

	if m := strings.TrimSpace(input.ModelID); m != "" {
		s.stateMu.Lock()
		changed := !strings.EqualFold(m, s.currentModel)
		s.stateMu.Unlock()
		if changed {
			if _, err := s.SetConfigOption(ctx, "model", m, false, false); err != nil {
				return contracts.TurnHandle{}, err
			}
		}
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	userFrame, err := encodeClaudeUserFrame(input)
	if err != nil {
		return contracts.TurnHandle{}, err
	}

	s.stateMu.Lock()
	if s.activeTurnID != "" {
		s.stateMu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: another turn is already active", contracts.ErrPreconditionFailed)
	}
	if s.boundary.unsafe {
		s.stateMu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: claude boundary stop unconfirmed", contracts.ErrPreconditionFailed)
	}
	s.activeTurnID = turnID
	s.turnCancelCh = make(chan struct{})
	s.turnDoneCh = make(chan struct{})
	s.interruptedTurn = false
	s.boundary = streamBoundary{}
	s.boundaryRequestID = ""
	s.turnUserUUID = ""
	s.lastMainStepUsage = nil
	clear(s.toolNames)
	clear(s.toolStartTimes)
	if s.toolArgTracker != nil {
		s.toolArgTracker.Reset()
	}
	s.stateMu.Unlock()

	s.emitter.BeginTurn(turnID)
	tracker, _ := s.ensurePlanTrackers()
	tracker.BeginTurn(turnID)

	if err := s.writeFrame(userFrame); err != nil {
		s.finishActiveTurn(turnID)
		s.emitter.EmitSettled(corev1.TurnStatus_TURN_STATUS_FAILED, err.Error())
		return contracts.TurnHandle{}, fmt.Errorf("claude start turn: %w", err)
	}

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: s.ExternalSessionID(),
	}, nil
}

// Steer 实现 [contracts.HarnessSession]，Claude stream-json 暂不支持同轮插入，返回 [contracts.ErrUnsupported]。
func (s *claudeSession) Steer(_ context.Context, _ string) error {
	return fmt.Errorf("%w: claude stream-json does not support mid-turn steer", contracts.ErrUnsupported)
}

// FollowUp 实现 [contracts.HarnessSession]，Claude 追问统一由宿主排队，返回 [contracts.ErrUnsupported]。
func (s *claudeSession) FollowUp(_ context.Context, _ string) error {
	return fmt.Errorf("%w: claude stream-json does not support native follow-up queue", contracts.ErrUnsupported)
}

// StopAtBoundary 仅向当前轮发送一次 interrupt，不取消审批、等待回执或终止进程。
// 返回 nil 只表示控制帧已写入；调用方必须等真实 result 结算后才能续发。
func (s *claudeSession) StopAtBoundary(ctx context.Context, turnID string) error {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if turnID != "" && s.boundary.passedID == turnID {
		return delivery.ErrBoundaryPassed
	}
	if turnID == "" || s.activeTurnID != turnID || s.interruptedTurn || s.boundary.attempted || s.boundary.returned ||
		s.closed || s.closing || s.stdin == nil || len(s.pendingApprovals) != 0 || len(s.toolStartTimes) != 0 {
		return fmt.Errorf("%w: claude turn not available for boundary stop", contracts.ErrPreconditionFailed)
	}
	s.boundaryRequestID = fmt.Sprintf("req-%d", s.ctrlSeq.Add(1))
	frame, err := json.Marshal(claudeOutboundControlRequest{
		Type:      "control_request",
		RequestID: s.boundaryRequestID,
		Request:   map[string]string{"subtype": "interrupt"},
	})
	if err != nil {
		return err
	}
	if !s.writeMu.TryLock() {
		return fmt.Errorf("%w: claude writer busy", contracts.ErrPreconditionFailed)
	}
	defer s.writeMu.Unlock()
	err = writeBoundaryInterrupt(ctx, s.stdin, append(frame, '\n'), &s.boundary.attempted)
	done := s.turnDoneCh
	s.boundary.watch(err, func() {
		s.stateMu.Lock()
		if s.turnDoneCh != done || s.activeTurnID != turnID || s.boundary.returned || s.closing {
			s.stateMu.Unlock()
			return
		}
		s.boundary.unsafe = true
		s.finishActiveTurnLocked(turnID)
		s.stateMu.Unlock()
		s.emitter.EmitSettled(corev1.TurnStatus_TURN_STATUS_FAILED, "claude boundary stop timed out")
	})
	return err
}

// 两种 stream-json 都没有目标轮字段。调用方持有写锁和轮次锁，限时写入，
// 不遗留可能晚于下一条 user 帧执行的异步写任务。
func writeBoundaryInterrupt(ctx context.Context, stdin *os.File, frame []byte, attempted *bool) error {
	deadline := time.Now().Add(50 * time.Millisecond)
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
	}
	if err := stdin.SetWriteDeadline(deadline); err != nil {
		return fmt.Errorf("set boundary interrupt deadline: %w", err)
	}
	defer stdin.SetWriteDeadline(time.Time{})
	*attempted = true
	if _, err := stdin.Write(frame); err != nil {
		return fmt.Errorf("write boundary interrupt: %w", err)
	}
	return nil
}

// IsUnusable 报告当前 Claude 会话是否已进入边界不安全或关闭态，需由 Actor 安全换代重建（BUG 0098）。
func (s *claudeSession) IsUnusable() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.closed || s.boundary.unsafe
}

// Interrupt 实现 [contracts.HarnessSession]，发送 interrupt 控制帧并异步挂起宽限超时强杀兜底。
func (s *claudeSession) Interrupt(ctx context.Context, turnID string, _ string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.stateMu.Lock()
	activeTurn := s.activeTurnID
	if activeTurn == "" || (turnID != "" && turnID != activeTurn) || s.boundary.returned {
		s.stateMu.Unlock()
		return nil
	}
	boundaryAttempted := s.boundary.attempted
	doneCh := s.turnDoneCh
	cancelCh := s.turnCancelCh
	procDoneCh := s.procDoneCh
	s.interruptedTurn = true
	s.stateMu.Unlock()

	if cancelCh != nil {
		select {
		case <-cancelCh:
		default:
			close(cancelCh)
		}
	}

	// BUG 0098: 即使处于 StopAtBoundary 等待期间，用户 Interrupt 也不再静默 return nil；
	// 同时将宽限超时与兜底强杀移入异步协程，严禁在 Actor 主循环内同步阻塞 3 秒。
	if !boundaryAttempted {
		ctrlCtx, cancelCtrl := context.WithTimeout(ctx, 2*time.Second)
		_, _ = s.sendControlRequest(ctrlCtx, map[string]any{"subtype": "interrupt"})
		cancelCtrl()
	}

	go func() {
		waitTimer := time.NewTimer(claudeInterruptWaitTimeout)
		defer waitTimer.Stop()
		if doneCh != nil {
			select {
			case <-doneCh:
				return
			case <-procDoneCh:
				return
			case <-waitTimer.C:
			}
		}

		// 宽限超时后安全终止子进程组并标为不可复用，待 Actor 自动换代重建。
		s.stateMu.Lock()
		if s.activeTurnID != activeTurn || s.closing {
			s.stateMu.Unlock()
			return
		}
		s.boundary.unsafe = true
		proc := s.proc
		s.stateMu.Unlock()
		if proc != nil {
			_ = proc.Kill()
		}
		s.finishActiveTurn(activeTurn)
		s.emitter.EmitSettled(corev1.TurnStatus_TURN_STATUS_ABORTED, "interrupted by user")
	}()

	return nil
}

// ResolveApproval 实现 [contracts.HarnessSession]，将人工审批裁决封装为 control_response 写回 Claude。
func (s *claudeSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	trimmedID := strings.TrimSpace(approvalID)
	s.stateMu.Lock()
	pending, exists := s.pendingApprovals[trimmedID]
	if exists {
		delete(s.pendingApprovals, trimmedID)
	}
	s.stateMu.Unlock()
	if !exists {
		return fmt.Errorf("%w: claude approval %q not found", contracts.ErrNotFound, approvalID)
	}

	var respBody map[string]any
	switch decision.Kind {
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS:
		updatedInput, err := parseClaudeApprovalInputObject(decision.UpdatedInputJSON, pending.RawInputJSON)
		if err != nil {
			return err
		}
		respBody = map[string]any{
			"behavior":     "allow",
			"updatedInput": updatedInput,
		}
		if decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS && len(pending.Suggestions) > 0 {
			respBody["updatedPermissions"] = pending.Suggestions
		}
	default:
		reason := strings.TrimSpace(decision.Reason)
		if reason == "" {
			reason = "Denied by user"
		}
		respBody = map[string]any{
			"behavior": "deny",
			"message":  reason,
		}
	}

	return s.writeFrame(claudeOutboundControlResponse{
		Type: "control_response",
		Response: claudeOutboundControlRespInner{
			Subtype:   "success",
			RequestID: pending.ControlReqID,
			Response:  respBody,
		},
	})
}

// Close 实现 [contracts.HarnessSession]，幂等关闭标准输入、回收后台观测与隔离进程树并收敛事件流。
func (s *claudeSession) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closing = true
		s.closed = true
		clear(s.toolNames)
		clear(s.toolStartTimes)
		cancelCh := s.turnCancelCh
		s.stateMu.Unlock()

		if cancelCh != nil {
			select {
			case <-cancelCh:
			default:
				close(cancelCh)
			}
		}

		s.stopCurrentProcess(ctx)

		s.stateMu.Lock()
		promptFile := s.appendPromptFile
		s.appendPromptFile = ""
		s.stateMu.Unlock()
		if promptFile != "" {
			_ = os.Remove(promptFile)
		}
		if s.bgTracker != nil {
			s.bgTracker.Close()
		}
		s.emitter.Close()
	})
	return nil
}

// ==============================
// 私有进程启停、控制多路复用与事件归一化循环
// ==============================

func (s *claudeSession) isClosed() bool {
	s.stateMu.Lock()
	closed := s.closed
	s.stateMu.Unlock()
	return closed
}

func (s *claudeSession) startAndInitialize(ctx context.Context, skipInitialThought bool) error {
	if err := s.spawnProcess(); err != nil {
		return err
	}

	initReq := map[string]any{"subtype": "initialize"}
	if !s.launchCfg.WarmupNoPersist && s.launchCfg.IsoProbe.SupportsPromptSuggestions {
		initReq["promptSuggestions"] = true
	}
	initRespRaw, err := s.sendControlRequest(ctx, initReq)
	if err != nil {
		return fmt.Errorf("claude open initialize: %w", err)
	}
	var initRes claudeInitializeResult
	if len(initRespRaw) > 0 {
		if uErr := json.Unmarshal(initRespRaw, &initRes); uErr != nil {
			return fmt.Errorf("decode claude initialize response: %w", uErr)
		}
	}

	if !hasClaudeInitAuth(&initRes, s.launchCfg.IsoProfile, s.launchCfg.Cfg, s.launchCfg.Opts) &&
		!hasClaudeAccountEnvCredentials(s.launchCfg.Account) {
		return &contracts.AuthRequiredError{
			ProviderID:   "claude-code",
			ProviderName: "Claude Code",
			Reason:       claudeAuthRequiredHint(),
		}
	}

	s.stateMu.Lock()
	s.initResult = &initRes
	if s.currentModel == "" && strings.TrimSpace(s.launchCfg.ConfiguredDefaultModel) != "" {
		s.currentModel = strings.TrimSpace(s.launchCfg.ConfiguredDefaultModel)
	}
	if s.currentModel == "" && len(initRes.Models) > 0 {
		s.currentModel = strings.TrimSpace(initRes.Models[0].Value)
	}
	if s.currentMode == "" && strings.TrimSpace(initRes.CurrentPermissionMode) != "" {
		s.currentMode = mapClaudeModeToVerdor(initRes.CurrentPermissionMode)
	}
	s.configOptions = buildClaudeConfigOptionsWithConfigured(&initRes, s.launchCfg.ConfiguredModels, s.launchCfg.ConfiguredDefaultModel, s.currentModel, s.currentThought, s.currentMode)
	s.slashCommands = buildClaudeSlashCommands(&initRes)
	s.stateMu.Unlock()

	if !skipInitialThought {
		if level, tokens, ok := mapThoughtLevelToClaudeBudget(s.currentThought); ok && s.currentThought != "" && s.currentThought != "medium" {
			if _, tErr := s.sendControlRequest(ctx, map[string]any{
				"subtype":             "set_max_thinking_tokens",
				"max_thinking_tokens": tokens,
			}); tErr == nil {
				s.stateMu.Lock()
				s.currentThought = level
				s.configOptions = buildClaudeConfigOptionsWithConfigured(&initRes, s.launchCfg.ConfiguredModels, s.launchCfg.ConfiguredDefaultModel, s.currentModel, s.currentThought, s.currentMode)
				s.stateMu.Unlock()
			}
		}
	}
	return nil
}

func (s *claudeSession) spawnProcess() error {
	args := buildClaudeStreamArgs(s.launchCfg)

	var promptFile string
	if sp := strings.TrimSpace(s.launchCfg.AppendSystemPrompt); sp != "" {
		useFile := len(sp) > 4096 || (runtime.GOOS == "windows" && strings.HasSuffix(strings.ToLower(s.launchCfg.BinaryPath), ".cmd"))
		if useFile && (s.launchCfg.IsoProbe.SupportsAppendSystemPromptFil || !s.launchCfg.IsoProbe.Probed) {
			f, fErr := os.CreateTemp("", "verdor-claude-sysprompt-*.txt")
			if fErr == nil {
				_ = f.Chmod(0o600)
				if _, wErr := f.WriteString(sp); wErr == nil {
					_ = f.Close()
					promptFile = f.Name()
					args = append(args, "--append-system-prompt-file", promptFile)
				} else {
					_ = f.Close()
					_ = os.Remove(f.Name())
				}
			}
		} else if s.launchCfg.IsoProbe.SupportsAppendSystemPrompt || !s.launchCfg.IsoProbe.Probed {
			args = append(args, "--append-system-prompt", sp)
		}
	}

	env := buildClaudeProcessEnvWithProxy(s.launchCfg.ProxyMgr, s.launchCfg.BinaryPath, s.launchCfg.IsoProfile, s.launchCfg.Account, s.launchCfg.Cfg, s.launchCfg.Opts, s.launchCfg.MCPBridge)

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		if promptFile != "" {
			_ = os.Remove(promptFile)
		}
		return fmt.Errorf("claude spawn create stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		if promptFile != "" {
			_ = os.Remove(promptFile)
		}
		return fmt.Errorf("claude spawn create stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		if promptFile != "" {
			_ = os.Remove(promptFile)
		}
		return fmt.Errorf("claude spawn create stderr pipe: %w", err)
	}

	cmdPath, wrappedArgs := wrapWindowsCmdIfNeeded(s.launchCfg.BinaryPath, args)
	mp, err := s.supervisor.StartCommand(nil, supervisor.ProcessSpec{
		Name:      cmdPath,
		Args:      wrappedArgs,
		Dir:       s.launchCfg.EffectiveCWD,
		Env:       env,
		Stdin:     stdinR,
		Stdout:    stdoutW,
		Stderr:    stderrW,
		Scope:     "harness",
		SessionID: s.launchCfg.SessionID,
		Label:     "claude-stream-json",
		WithTTY:   false,
	})
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()
	if err != nil {
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stderrR.Close()
		if promptFile != "" {
			_ = os.Remove(promptFile)
		}
		return fmt.Errorf("claude spawn start process: %w", err)
	}

	tail := newTailBuffer(defaultStderrTailBytes)
	procDone := make(chan struct{})

	s.stateMu.Lock()
	oldPromptFile := s.appendPromptFile
	s.proc = mp
	s.stdin = stdinW
	s.stdout = stdoutR
	s.stderr = stderrR
	s.stderrTail = tail
	s.appendPromptFile = promptFile
	s.procDoneCh = procDone
	s.stateMu.Unlock()
	if oldPromptFile != "" {
		_ = os.Remove(oldPromptFile)
	}

	go s.runProcessLoops(mp, stdoutR, stderrR, tail, procDone)
	return nil
}

func (s *claudeSession) runProcessLoops(
	mp *supervisor.ManagedProcess,
	stdoutR *os.File,
	stderrR *os.File,
	tail *tailBuffer,
	procDone chan struct{},
) {
	defer close(procDone)

	var ioWG sync.WaitGroup
	ioWG.Add(2)

	go func() {
		defer ioWG.Done()
		buf := make([]byte, 4096)
		for {
			n, err := stderrR.Read(buf)
			if n > 0 {
				_, _ = tail.Write(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()

	var readErr error
	go func() {
		defer ioWG.Done()
		readErr = harness.ReadLineFrames(
			context.Background(),
			stdoutR,
			harness.DefaultMaxFrameBytes,
			s.emitter,
			harness.JSONLineNormalizerFunc(func(line []byte, _ *harness.EventEmitter) error {
				s.handleInboundLine(line)
				return nil
			}),
		)
	}()

	waitErr := mp.Wait()
	ioWG.Wait()

	s.wakeAllControlWaitersOnExit(waitErr, readErr, tail.String())

	s.stateMu.Lock()
	activeTurn := s.activeTurnID
	closing := s.closing
	interrupted := s.interruptedTurn && !s.boundary.attempted
	restarting := s.proc != mp
	if !restarting {
		if activeTurn != "" && s.boundary.attempted {
			s.boundary.timer.Stop()
			s.boundary.unsafe = true
		}
		s.activeTurnID = ""
		if s.turnDoneCh != nil {
			select {
			case <-s.turnDoneCh:
			default:
				close(s.turnDoneCh)
			}
		}
	}
	s.stateMu.Unlock()

	if !restarting && !closing && activeTurn != "" {
		if interrupted {
			s.emitter.EmitSettled(corev1.TurnStatus_TURN_STATUS_ABORTED, "interrupted")
		} else {
			errMsg := buildClaudeUnexpectedExitMessage(waitErr, readErr, tail.String())
			s.emitter.EmitSettled(corev1.TurnStatus_TURN_STATUS_FAILED, errMsg)
		}
	}
}

func (s *claudeSession) stopCurrentProcess(ctx context.Context) {
	s.stateMu.Lock()
	proc := s.proc
	stdin := s.stdin
	stdout := s.stdout
	stderr := s.stderr
	procDone := s.procDoneCh
	s.stdin = nil
	s.stdout = nil
	s.stderr = nil
	s.stateMu.Unlock()

	if stdin != nil {
		s.writeMu.Lock()
		_ = stdin.Close()
		s.writeMu.Unlock()
	}

	if procDone != nil {
		waitCtx, cancel := context.WithTimeout(ctx, claudeGracefulCloseTimeout)
		select {
		case <-procDone:
			cancel()
		case <-waitCtx.Done():
			cancel()
			if proc != nil {
				_ = proc.Kill()
			}
			if stdout != nil {
				_ = stdout.Close()
			}
			if stderr != nil {
				_ = stderr.Close()
			}
			<-procDone
		}
	}
	if stdout != nil {
		_ = stdout.Close()
	}
	if stderr != nil {
		_ = stderr.Close()
	}
}

func (s *claudeSession) restartWithExternalSession(ctx context.Context, extSessionID string, resumeExisting bool) error {
	if s.isClosed() {
		return fmt.Errorf("%w: claude session is closed", contracts.ErrPreconditionFailed)
	}
	s.stopCurrentProcess(ctx)

	s.stateMu.Lock()
	s.launchCfg.ExternalSessionID = strings.TrimSpace(extSessionID)
	s.launchCfg.ResumeExisting = resumeExisting
	s.launchCfg.InitialModel = s.currentModel
	s.launchCfg.InitialMode = s.currentMode
	s.launchCfg.InitialThought = s.currentThought
	s.externalSessionID = strings.TrimSpace(extSessionID)
	s.stateMu.Unlock()

	if extSessionID != "" {
		s.emitter.SetExternalSessionID(extSessionID)
	}
	return s.startAndInitialize(ctx, false)
}

func (s *claudeSession) writeFrame(payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.stateMu.Lock()
	stdin := s.stdin
	s.stateMu.Unlock()
	if stdin == nil {
		return errors.New("claude stdin is closed")
	}
	_, err = stdin.Write(raw)
	return err
}

func (s *claudeSession) sendControlRequest(ctx context.Context, request any) (json.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	reqID := fmt.Sprintf("req-%d", s.ctrlSeq.Add(1))
	ch := make(chan claudeControlRespEnvelope, 1)

	s.ctrlMu.Lock()
	s.pendingControls[reqID] = ch
	s.ctrlMu.Unlock()

	defer func() {
		s.ctrlMu.Lock()
		delete(s.pendingControls, reqID)
		s.ctrlMu.Unlock()
	}()

	err := s.writeFrame(claudeOutboundControlRequest{
		Type:      "control_request",
		RequestID: reqID,
		Request:   request,
	})
	if err != nil {
		return nil, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return nil, errors.New("claude control channel closed")
		}
		if resp.Subtype != "success" {
			msg := strings.TrimSpace(resp.Error)
			if msg == "" {
				msg = "claude control_request failed"
			}
			return nil, errors.New(msg)
		}
		return resp.Response, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *claudeSession) wakeAllControlWaitersOnExit(waitErr, readErr error, stderrTail string) {
	errMsg := buildClaudeUnexpectedExitMessage(waitErr, readErr, stderrTail)
	s.ctrlMu.Lock()
	for id, ch := range s.pendingControls {
		select {
		case ch <- claudeControlRespEnvelope{
			Subtype:   "error",
			RequestID: id,
			Error:     errMsg,
		}:
		default:
		}
		delete(s.pendingControls, id)
	}
	s.ctrlMu.Unlock()
}

func (s *claudeSession) handleInboundLine(line []byte) {
	var frame claudeInboundFrame
	if err := json.Unmarshal(line, &frame); err != nil {
		return
	}

	switch frame.Type {
	case "control_response":
		if frame.Response != nil {
			if frame.Response.Subtype != "success" || frame.Response.Error != "" {
				s.stateMu.Lock()
				if s.boundary.attempted && !s.boundary.returned && frame.Response.RequestID == s.boundaryRequestID {
					s.boundary.unsafe = true
				}
				s.stateMu.Unlock()
			}
			s.ctrlMu.Lock()
			ch := s.pendingControls[frame.Response.RequestID]
			s.ctrlMu.Unlock()
			if ch != nil {
				select {
				case ch <- *frame.Response:
				default:
				}
			}
		}

	case "control_request":
		s.handleControlRequest(frame)

	case "system":
		s.handleSystemFrame(frame)

	case "stream_event":
		s.handleStreamEventFrame(frame)

	case "assistant":
		s.handleAssistantFrame(frame)

	case "user":
		s.handleUserFrame(frame)

	case "result":
		s.handleResultFrame(frame)

	case "rate_limit_event":
		s.handleRateLimitEventFrame(line)

	case "prompt_suggestion":
		s.handlePromptSuggestionFrame(frame)
	}
}

func (s *claudeSession) handlePromptSuggestionFrame(frame claudeInboundFrame) {
	// 仅接收顶层主会话的输入预测，忽略子任务或跨会话串扰帧。
	if strings.TrimSpace(frame.ParentToolUseID) != "" {
		return
	}
	if sid := strings.TrimSpace(frame.SessionID); sid != "" {
		if current := s.ExternalSessionID(); current != "" && sid != current {
			return
		}
	}
	suggestion := strings.TrimSpace(frame.Suggestion)
	if suggestion == "" {
		suggestion = strings.TrimSpace(frame.Result)
	}
	s.emitter.Emit(contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: suggestion,
		TimestampUnixMs:  time.Now().UnixMilli(),
	})
}

func (s *claudeSession) handleRateLimitEventFrame(line []byte) {
	snap := parseClaudeRateLimitEvent(line)
	if snap == nil {
		return
	}
	s.stateMu.Lock()
	var email string
	if s.initResult != nil && s.initResult.Account != nil {
		email = s.initResult.Account.Email
	}
	s.stateMu.Unlock()
	if email != "" {
		if snap.AccountIdentityHash == "" {
			snap.AccountIdentityHash = contracts.ComputeQuotaAccountIdentityHash("claude-code", email)
		}
		if snap.MaskedAccount == "" {
			snap.MaskedAccount = maskQuotaAccountIdentity(email)
		}
	}
	s.emitter.Emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventQuotaObserved,
		QuotaObserved:   snap,
		TimestampUnixMs: time.Now().UnixMilli(),
	})
}

func (s *claudeSession) handleSystemFrame(frame claudeInboundFrame) {
	if frame.Subtype == "session_title_changed" {
		// 标题帧不参与会话换绑，忽略子任务和旧会话的迟到通知。
		sid := strings.TrimSpace(frame.SessionID)
		if current := s.ExternalSessionID(); frame.ParentToolUseID != "" || (current != "" && sid != current) {
			return
		}
		if title := strings.TrimSpace(frame.Title); title != "" {
			s.emitter.Emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: title})
		}
		return
	}
	if sid := strings.TrimSpace(frame.SessionID); sid != "" {
		s.stateMu.Lock()
		s.externalSessionID = sid
		s.stateMu.Unlock()
		s.emitter.SetExternalSessionID(sid)
	}
	if frame.Subtype == "compact_boundary" {
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventCompactionUpdated,
			CompactionID:     strings.TrimSpace(frame.UUID),
			CompactionStatus: "completed",
			ContextWindow: &contracts.ContextWindowSnapshot{
				Compacted: true,
			},
		})
		return
	}
	if isClaudeSubagentTaskType(frame.TaskType) || s.isKnownAsyncSubagentTaskID(frame.TaskID) {
		s.handleClaudeSubagentSystemFrame(frame)
		return
	}
	if s.bgAdapter != nil {
		switch frame.Subtype {
		case "task_started":
			s.bgAdapter.OnSystemTaskStarted(frame.TaskID, frame.ToolUseID, frame.TaskType, frame.Description, frame.OutputFile)
		case "task_progress":
			s.bgAdapter.OnSystemTaskProgress(frame.TaskID, frame.Description, frame.Summary, frame.OutputFile)
		case "task_notification":
			s.bgAdapter.OnSystemTaskNotification(frame.TaskID, frame.TaskType, frame.Status, frame.Summary, frame.OutputFile, frame.ExitCode)
		}
	}
}

func isClaudeSubagentTaskType(taskType string) bool {
	switch strings.ToLower(strings.TrimSpace(taskType)) {
	case "local_agent", "remote_agent", "in_process_teammate":
		return true
	default:
		return false
	}
}

func (s *claudeSession) isKnownAsyncSubagentTaskID(taskID string) bool {
	clean := strings.TrimSpace(taskID)
	if clean == "" {
		return false
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	_, ok := s.asyncSubagents[clean]
	return ok
}

func (s *claudeSession) resolveClaudeAsyncSubagentID(taskID, toolUseID string) string {
	cleanTaskID := strings.TrimSpace(taskID)
	cleanToolUseID := strings.TrimSpace(toolUseID)
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.asyncSubagents == nil {
		s.asyncSubagents = make(map[string]string)
	}
	if cleanTaskID != "" {
		if existing := s.asyncSubagents[cleanTaskID]; existing != "" {
			return existing
		}
	}
	if cleanToolUseID != "" {
		subID := "claude-task:" + cleanToolUseID
		if cleanTaskID != "" {
			s.asyncSubagents[cleanTaskID] = subID
		}
		return subID
	}
	if cleanTaskID != "" {
		subID := "claude-agent:" + cleanTaskID
		s.asyncSubagents[cleanTaskID] = subID
		return subID
	}
	return ""
}

func (s *claudeSession) handleClaudeSubagentSystemFrame(frame claudeInboundFrame) {
	subID := s.resolveClaudeAsyncSubagentID(frame.TaskID, frame.ToolUseID)
	if subID == "" {
		return
	}
	parentTCID := strings.TrimSpace(frame.ToolUseID)
	if parentTCID == "" && strings.HasPrefix(subID, "claude-task:") {
		parentTCID = strings.TrimPrefix(subID, "claude-task:")
	}
	switch frame.Subtype {
	case "task_started", "task_progress":
		summary := strings.TrimSpace(frame.Summary)
		subModel, _ := s.recordSubagentModelIfChanged(subID, frame.Model)
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:                contracts.CanonicalEventSubagentUpdated,
			SubagentID:          subID,
			ParentToolCallID:    parentTCID,
			RecognitionTier:     "meta_transcript",
			SubagentTitle:       strings.TrimSpace(frame.Description),
			SubagentDescription: summary,
			SubagentModel:       subModel,
			SubagentState:       "running",
		})
		if frame.Subtype == "task_progress" && summary != "" {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventSubagentMessage,
				ItemID:           "claude-progress-" + subID,
				SenderSubagentID: subID,
				TextDelta:        summary,
				IsMessageChunk:   false,
			})
		}
	case "task_notification":
		summary := strings.TrimSpace(frame.Summary)
		state := "idle"
		idleReason := "end_turn"
		switch strings.ToLower(strings.TrimSpace(frame.Status)) {
		case "failed", "error":
			state = "failed"
			idleReason = "error"
		case "stopped", "cancelled", "canceled", "killed":
			state = "cancelled"
			idleReason = "cancelled"
		}
		if cleanTaskID := strings.TrimSpace(frame.TaskID); cleanTaskID != "" {
			s.stateMu.Lock()
			delete(s.asyncSubagents, cleanTaskID)
			s.stateMu.Unlock()
		}
		if summary != "" {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventSubagentMessage,
				ItemID:           "claude-notif-" + subID,
				SenderSubagentID: subID,
				TextDelta:        summary,
				IsMessageChunk:   false,
			})
		}
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:                contracts.CanonicalEventSubagentUpdated,
			SubagentID:          subID,
			ParentToolCallID:    parentTCID,
			RecognitionTier:     "meta_transcript",
			SubagentTitle:       strings.TrimSpace(frame.Description),
			SubagentDescription: summary,
			SubagentState:       state,
			SubagentIdleReason:  idleReason,
		})
	}
}

func (s *claudeSession) ensureToolArgTrackerLocked() *harness.ToolArgStreamTracker {
	if s.toolArgTracker == nil {
		s.toolArgTracker = harness.NewToolArgStreamTracker(harness.ToolArgStreamTrackerOptions{})
	}
	return s.toolArgTracker
}

func (s *claudeSession) ensurePlanTrackers() (*plan.Tracker, *plan.ClaudeTaskTracker) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.planTracker == nil {
		s.planTracker = plan.NewTracker()
	}
	if s.claudeTasks == nil {
		s.claudeTasks = plan.NewClaudeTaskTracker()
	}
	return s.planTracker, s.claudeTasks
}

func (s *claudeSession) applyClaudePlanEntries(emit harness.ScopedEmitter, subagentID string, entries []plan.Entry) {
	tracker, _ := s.ensurePlanTrackers()
	snap := plan.Snapshot{
		PlanID:        plan.DefaultPlanID,
		SubagentID:    subagentID,
		Kind:          plan.KindChecklist,
		Entries:       entries,
		TurnID:        s.emitter.CurrentTurnID(),
		Source:        plan.SourceToolStructured,
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	if applied, ok := tracker.ApplyReplace(snap); ok {
		emit.EmitPlanUpdated(applied.ToContract())
	}
}

func (s *claudeSession) handleStreamEventFrame(frame claudeInboundFrame) {
	if frame.Event == nil {
		return
	}
	parentTU := strings.TrimSpace(frame.ParentToolUseID)
	emit := s.scopedEmitterForParentTool(parentTU)
	subID := ""
	if parentTU != "" {
		subID = "claude-task:" + parentTU
	}
	streamKey := fmt.Sprintf("%s:%d", parentTU, frame.Event.Index)

	switch frame.Event.Type {
	case "message_start":
		if parentTU != "" && frame.Event.Message != nil {
			if model, changed := s.recordSubagentModelIfChanged(subID, frame.Event.Message.Model); changed {
				s.emitter.Emit(contracts.CanonicalEvent{
					Kind:             contracts.CanonicalEventSubagentUpdated,
					SubagentID:       subID,
					ParentToolCallID: parentTU,
					RecognitionTier:  "meta_transcript",
					SubagentModel:    model,
					SubagentState:    "running",
				})
			}
		}
		return

	case "content_block_start":
		blk := frame.Event.ContentBlock
		if blk == nil || blk.Type != "tool_use" || strings.TrimSpace(blk.ID) == "" {
			return
		}
		isSpawner := parentTU == "" && isClaudeSubagentSpawnerTool(blk.Name)
		s.stateMu.Lock()
		turnID := s.activeTurnID
		events := s.ensureToolArgTrackerLocked().Start(streamKey, blk.ID, blk.Name, turnID, subID, parentTU)
		s.stateMu.Unlock()
		for _, ev := range events {
			if (subID != "" || isSpawner) && ev.RecognitionTier == "" {
				ev.RecognitionTier = "meta_transcript"
			}
			s.emitter.Emit(ev)
		}
		if isSpawner {
			// 在流式工具块刚打开时即宣告运行中子代理，避免模型生成长 Prompt 期间看板空白直到终态才出现。
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventSubagentUpdated,
				SubagentID:       "claude-task:" + blk.ID,
				ParentToolCallID: blk.ID,
				RecognitionTier:  "meta_transcript",
				SubagentTitle:    strings.TrimSpace(blk.Name),
				SubagentState:    "running",
			})
		}
		return

	case "content_block_stop":
		s.stateMu.Lock()
		var events []contracts.CanonicalEvent
		if s.toolArgTracker != nil {
			events = s.toolArgTracker.StopEvents(streamKey)
		}
		s.stateMu.Unlock()
		for _, ev := range events {
			if subID != "" && ev.RecognitionTier == "" {
				ev.RecognitionTier = "meta_transcript"
			}
			s.emitter.Emit(ev)
		}
		return
	}

	if frame.Event.Delta == nil {
		return
	}
	switch frame.Event.Delta.Type {
	case "text_delta":
		emit.EmitText("", frame.Event.Delta.Text)
	case "thinking_delta":
		emit.EmitThinking("", frame.Event.Delta.Thinking)
	case "input_json_delta":
		if frame.Event.Delta.PartialJSON == "" {
			return
		}
		s.stateMu.Lock()
		events := s.ensureToolArgTrackerLocked().AppendDelta(streamKey, frame.Event.Delta.PartialJSON)
		s.stateMu.Unlock()
		for _, ev := range events {
			if subID != "" && ev.RecognitionTier == "" {
				ev.RecognitionTier = "meta_transcript"
			}
			s.emitter.Emit(ev)
		}
	}
}

func (s *claudeSession) handleAssistantFrame(frame claudeInboundFrame) {
	parentTU := strings.TrimSpace(frame.ParentToolUseID)
	if parentTU == "" && strings.TrimSpace(frame.UUID) != "" {
		s.stateMu.Lock()
		s.lastAssistantUUID = strings.TrimSpace(frame.UUID)
		s.stateMu.Unlock()
	}
	if frame.Message == nil {
		return
	}
	// 仅在主线程（parentTU == ""）捕获最新单步 Message.Usage，避免轮末 result.usage 多步及子代理累计和虚高上下文水位（design/0095）。
	if parentTU == "" && frame.Message.Usage != nil {
		stepU := contracts.UsageTotals{
			InputTokens:      frame.Message.Usage.InputTokens,
			OutputTokens:     frame.Message.Usage.OutputTokens,
			CacheReadTokens:  frame.Message.Usage.CacheReadInputTokens,
			CacheWriteTokens: frame.Message.Usage.CacheCreationInputTokens,
		}
		if stepU.InputTokens+stepU.OutputTokens+stepU.CacheReadTokens+stepU.CacheWriteTokens > 0 {
			s.stateMu.Lock()
			uCopy := stepU
			s.lastMainStepUsage = &uCopy
			s.stateMu.Unlock()
		}
	}
	if parentTU != "" {
		subID := "claude-task:" + parentTU
		if model, changed := s.recordSubagentModelIfChanged(subID, frame.Message.Model); changed {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventSubagentUpdated,
				SubagentID:       subID,
				ParentToolCallID: parentTU,
				RecognitionTier:  "meta_transcript",
				SubagentModel:    model,
				SubagentState:    "running",
			})
		}
	}
	emit := s.scopedEmitterForParentTool(parentTU)
	msgID := strings.TrimSpace(frame.Message.ID)
	for _, block := range frame.Message.Content {
		switch block.Type {
		case "thinking":
			emit.EmitFinalThinkingIfEmpty(msgID, block.Thinking)
		case "text":
			emit.EmitFinalTextIfEmpty(msgID, block.Text)
		case "tool_use":
			inJSON := rawJSONToString(block.Input)
			if inJSON == "" {
				inJSON = "{}"
			}
			s.stateMu.Lock()
			if s.toolNames == nil {
				s.toolNames = make(map[string]string)
			}
			if s.toolStartTimes == nil {
				s.toolStartTimes = make(map[string]time.Time)
			}
			s.toolNames[block.ID] = block.Name
			tracker := s.ensureToolArgTrackerLocked()
			if ts, ok := tracker.ConsumeStartTime(block.ID); ok {
				s.toolStartTimes[block.ID] = ts
			} else if _, exists := s.toolStartTimes[block.ID]; !exists {
				s.toolStartTimes[block.ID] = time.Now()
			}
			tracker.MarkStarted(block.ID)
			s.stateMu.Unlock()
			emit.EmitToolStart(block.ID, block.Name, inJSON)

			subID := ""
			if parentTU != "" {
				subID = "claude-task:" + parentTU
			}
			if s.bgAdapter != nil {
				s.bgAdapter.OnToolUseWithSubagent(block.ID, block.Name, block.Input, subID)
			}

			// 仅在完整 assistant tool_use 块消费计划任务工具（绝不消费 input_json_delta 半截 JSON，design/0075）。
			_, tasks := s.ensurePlanTrackers()
			if entries, changed, recognized := tasks.HandleToolStart(subID, block.ID, block.Name, block.Input); recognized && changed {
				s.applyClaudePlanEntries(emit, subID, entries)
			}

			if parentTU == "" && isClaudeSubagentSpawnerTool(block.Name) {
				subID := "claude-task:" + block.ID
				requestedModel := extractClaudeSubagentModel(block.Input)
				subModel, _ := s.recordSubagentModelIfChanged(subID, requestedModel)
				s.emitter.Emit(contracts.CanonicalEvent{
					Kind:             contracts.CanonicalEventSubagentUpdated,
					SubagentID:       subID,
					ParentToolCallID: block.ID,
					RecognitionTier:  "meta_transcript",
					SubagentTitle:    extractClaudeSubagentTitle(block.Input, block.Name),
					SubagentModel:    subModel,
					SubagentState:    "running",
				})
			}
		}
	}
}

func (s *claudeSession) handleUserFrame(frame claudeInboundFrame) {
	parentTU := strings.TrimSpace(frame.ParentToolUseID)
	if parentTU == "" && strings.TrimSpace(frame.UUID) != "" {
		s.stateMu.Lock()
		if s.turnUserUUID == "" {
			s.turnUserUUID = strings.TrimSpace(frame.UUID)
		}
		s.lastUserUUID = strings.TrimSpace(frame.UUID)
		s.stateMu.Unlock()
	}
	if frame.Message == nil {
		return
	}
	if parentTU != "" {
		subID := "claude-task:" + parentTU
		if model, changed := s.recordSubagentModelIfChanged(subID, frame.Message.Model); changed {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventSubagentUpdated,
				SubagentID:       subID,
				ParentToolCallID: parentTU,
				RecognitionTier:  "meta_transcript",
				SubagentModel:    model,
				SubagentState:    "running",
			})
		}
	}
	emit := s.scopedEmitterForParentTool(parentTU)
	for _, block := range frame.Message.Content {
		if block.Type != "tool_result" {
			continue
		}
		s.stateMu.Lock()
		toolName := s.toolNames[block.ToolUseID]
		startedAt := s.toolStartTimes[block.ToolUseID]
		delete(s.toolNames, block.ToolUseID)
		delete(s.toolStartTimes, block.ToolUseID)
		s.stateMu.Unlock()

		var durMs int64
		if !startedAt.IsZero() {
			durMs = time.Since(startedAt).Milliseconds()
		}
		outStr := extractClaudeToolResultText(block.Content)
		emit.EmitToolEnd(block.ToolUseID, toolName, outStr, block.IsError, durMs)

		if s.bgAdapter != nil {
			s.bgAdapter.OnToolResult(block.ToolUseID, toolName, outStr, block.IsError, frame.ToolUseResult)
		}

		subID := ""
		if parentTU != "" {
			subID = "claude-task:" + parentTU
		}
		_, tasks := s.ensurePlanTrackers()
		if entries, changed, recognized := tasks.HandleToolResult(subID, block.ToolUseID, toolName, frame.ToolUseResult, outStr, block.IsError); recognized && changed {
			s.applyClaudePlanEntries(emit, subID, entries)
		}

		if parentTU == "" && isClaudeSubagentSpawnerTool(toolName) {
			subID := "claude-task:" + block.ToolUseID
			if !block.IsError {
				if isAsync, asyncAgentID := parseClaudeAsyncSubagentResult(frame.ToolUseResult, outStr); isAsync {
					if asyncAgentID != "" {
						s.stateMu.Lock()
						if s.asyncSubagents == nil {
							s.asyncSubagents = make(map[string]string)
						}
						s.asyncSubagents[asyncAgentID] = subID
						s.stateMu.Unlock()
					}
					// 后台异步子代理（run_in_background）此时仅完成拉起，保持 running 等待 system/task_notification 收口。
					s.emitter.Emit(contracts.CanonicalEvent{
						Kind:             contracts.CanonicalEventSubagentUpdated,
						SubagentID:       subID,
						ParentToolCallID: block.ToolUseID,
						RecognitionTier:  "meta_transcript",
						SubagentState:    "running",
					})
					continue
				}
			}
			idleReason := "end_turn"
			if block.IsError {
				idleReason = "error"
			}
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:               contracts.CanonicalEventSubagentUpdated,
				SubagentID:         subID,
				ParentToolCallID:   block.ToolUseID,
				RecognitionTier:    "meta_transcript",
				SubagentState:      "idle",
				SubagentIdleReason: idleReason,
			})
		}
	}
}

func (s *claudeSession) handleResultFrame(frame claudeInboundFrame) {
	s.stateMu.Lock()
	activeTurn := s.activeTurnID
	if activeTurn == "" || s.boundary.returned {
		s.stateMu.Unlock()
		return
	}
	interrupted := s.interruptedTurn
	failed := frame.IsError || len(frame.Errors) != 0 || strings.HasPrefix(frame.Subtype, "error")
	s.boundary.result(activeTurn, !interrupted && !failed && frame.Subtype == "success")
	if s.boundary.attempted {
		failed = failed || s.boundary.unsafe || (frame.Subtype != "success" && frame.Subtype != "interrupted")
	}
	stepUsage := s.lastMainStepUsage
	s.lastMainStepUsage = nil
	s.stateMu.Unlock()
	if sid := strings.TrimSpace(frame.SessionID); sid != "" {
		s.stateMu.Lock()
		s.externalSessionID = sid
		s.stateMu.Unlock()
		s.emitter.SetExternalSessionID(sid)
	}

	var usageTotals *contracts.UsageTotals
	var cwSnap *contracts.ContextWindowSnapshot
	if frame.Usage != nil || frame.TotalCostUSD > 0 {
		u := contracts.UsageTotals{
			CostUSD: frame.TotalCostUSD,
		}
		if frame.Usage != nil {
			u.InputTokens = frame.Usage.InputTokens
			u.OutputTokens = frame.Usage.OutputTokens
			u.CacheReadTokens = frame.Usage.CacheReadInputTokens
			u.CacheWriteTokens = frame.Usage.CacheCreationInputTokens
		}
		usageTotals = &u
	}
	// 上下文窗口水位优先取主线程最新单步 Message.Usage，避免多步工具轮累计和造成 5-10 倍虚高；
	// 仅在全程未观测到主线程单步用量时回退整轮 frame.Usage（design/0095）。
	if stepUsage != nil {
		cwSnap = contracts.SingleStepContextWindow(*stepUsage)
	} else if usageTotals != nil {
		cwSnap = contracts.SingleStepContextWindow(*usageTotals)
	}
	if len(frame.ModelUsage) > 0 {
		var maxWindow uint64
		for _, mu := range frame.ModelUsage {
			if mu.ContextWindow > maxWindow {
				maxWindow = mu.ContextWindow
			}
		}
		if maxWindow > 0 {
			if cwSnap == nil {
				cwSnap = &contracts.ContextWindowSnapshot{}
			}
			cwSnap.MaxTokens = maxWindow
		}
	}
	if usageTotals != nil || cwSnap != nil {
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventUsageUpdated,
			Usage:         usageTotals,
			ContextWindow: cwSnap,
		})
	}

	s.finishActiveTurn(activeTurn)

	status := corev1.TurnStatus_TURN_STATUS_COMPLETED
	errMsg := ""
	if interrupted || (!failed && frame.Subtype == "interrupted") {
		status = corev1.TurnStatus_TURN_STATUS_ABORTED
	} else if failed {
		status = corev1.TurnStatus_TURN_STATUS_FAILED
		if len(frame.Errors) > 0 {
			errMsg = strings.Join(frame.Errors, "; ")
		} else {
			errMsg = strings.TrimSpace(frame.Result)
		}
		if errMsg == "" {
			errMsg = "claude execution failed"
		}
	}
	s.emitter.EmitSettled(status, errMsg)
}

func (s *claudeSession) handleControlRequest(frame claudeInboundFrame) {
	if frame.Request == nil {
		return
	}
	switch frame.Request.Subtype {
	case "can_use_tool":
		rawInput := rawJSONToString(frame.Request.Input)
		if rawInput == "" {
			rawInput = "{}"
		}

		s.stateMu.Lock()
		turnCancel := s.turnCancelCh
		currentMode := s.currentMode
		s.stateMu.Unlock()

		// 单点权威审批原则（design/0093 §工作方式.5.1）：
		// 非 plan 模式下对 verdor-core 托管工具单次自动放行（不写 updatedPermissions），审批收口至执行现场领域专卡；
		// plan 模式下按 NativeToolCatalog.ReadOnly 精确放行只读内置工具、拦截写操作。
		unwrapped := nativetool.Unwrap(frame.Request.ToolName, rawInput)
		if unwrapped.ViaVerdorCoreMCP {
			var respBody map[string]any
			if strings.EqualFold(strings.TrimSpace(currentMode), "plan") {
				if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE && nativetool.IsReadOnlyBuiltin(unwrapped.CanonicalName) {
					updatedInput, _ := parseClaudeApprovalInputObject("", rawInput)
					if updatedInput == nil {
						updatedInput = map[string]any{}
					}
					respBody = map[string]any{
						"behavior":     "allow",
						"updatedInput": updatedInput,
					}
				} else {
					respBody = map[string]any{
						"behavior": "deny",
						"message":  "write or managed tool is blocked in plan mode",
					}
				}
			} else {
				updatedInput, _ := parseClaudeApprovalInputObject("", rawInput)
				if updatedInput == nil {
					updatedInput = map[string]any{}
				}
				respBody = map[string]any{
					"behavior":     "allow",
					"updatedInput": updatedInput,
				}
			}
			_ = s.writeFrame(claudeOutboundControlResponse{
				Type: "control_response",
				Response: claudeOutboundControlRespInner{
					Subtype:   "success",
					RequestID: frame.RequestID,
					Response:  respBody,
				},
			})
			return
		}

		approvalID := "appr_" + uuid.NewString()

		s.stateMu.Lock()
		s.pendingApprovals[approvalID] = claudePendingApproval{
			ApprovalID:   approvalID,
			ControlReqID: frame.RequestID,
			ToolCallID:   frame.Request.ToolUseID,
			ToolName:     frame.Request.ToolName,
			RawInputJSON: rawInput,
			Suggestions:  frame.Request.PermissionSuggestions,
			TurnCancelCh: turnCancel,
		}
		s.stateMu.Unlock()

		ev := contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventApprovalRequested,
			ApprovalID:      approvalID,
			ToolCallID:      frame.Request.ToolUseID,
			ToolName:        frame.Request.ToolName,
			InputJSON:       rawInput,
			ApprovalReason:  strings.TrimSpace(frame.Request.DecisionReason),
			SupportsRewrite: true,
		}
		if isClaudeAskUserQuestionTool(frame.Request.ToolName) {
			kind, options := extractClaudeAskQuestionMeta(frame.Request.Input)
			ev.InteractionKind = kind
			ev.InteractionOptions = options
		}
		s.emitter.Emit(ev)

	case "hook_callback":
		// 未注册宿主 Hook 时安全放行空响应，避免阻塞子进程控制流（design/0048 §二.4.3）。
		_ = s.writeFrame(claudeOutboundControlResponse{
			Type: "control_response",
			Response: claudeOutboundControlRespInner{
				Subtype:   "success",
				RequestID: frame.RequestID,
				Response:  map[string]any{},
			},
		})
	}
}

func (s *claudeSession) scopedEmitterForParentTool(parentToolUseID string) harness.ScopedEmitter {
	if parentToolUseID == "" {
		return s.emitter.WithScope("")
	}
	subID := "claude-task:" + parentToolUseID
	return s.emitter.WithScope(subID, func(ev *contracts.CanonicalEvent) {
		ev.SubagentID = subID
		ev.ParentToolCallID = parentToolUseID
		ev.RecognitionTier = "meta_transcript"
	})
}

func (s *claudeSession) finishActiveTurn(turnID string) {
	s.stateMu.Lock()
	s.finishActiveTurnLocked(turnID)
	s.stateMu.Unlock()
}

func (s *claudeSession) finishActiveTurnLocked(turnID string) {
	if s.activeTurnID == turnID || turnID == "" {
		s.activeTurnID = ""
		if s.turnDoneCh != nil {
			select {
			case <-s.turnDoneCh:
			default:
				close(s.turnDoneCh)
			}
		}
	}
}

func parseClaudeApprovalInputObject(updatedRaw, origRaw string) (map[string]any, error) {
	candidate := strings.TrimSpace(updatedRaw)
	if candidate != "" {
		if err := contracts.ValidateJSONObject(candidate); err != nil {
			return nil, err
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(candidate), &obj); err != nil || obj == nil {
			return nil, fmt.Errorf("%w: updatedInput must be a JSON object", contracts.ErrInvalidArgument)
		}
		return obj, nil
	}
	if orig := strings.TrimSpace(origRaw); orig != "" {
		var obj map[string]any
		if err := json.Unmarshal([]byte(orig), &obj); err == nil && obj != nil {
			return obj, nil
		}
	}
	return map[string]any{}, nil
}

func isClaudeAskUserQuestionTool(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return lower == "askuserquestion" || lower == "ask_user_question" || lower == "ask_question" || strings.Contains(lower, "askuserquestion")
}

func extractClaudeAskQuestionMeta(raw json.RawMessage) (kind string, options []string) {
	var parsed struct {
		Questions []struct {
			Options []json.RawMessage `json:"options"`
		} `json:"questions"`
	}
	if json.Unmarshal(raw, &parsed) != nil || len(parsed.Questions) == 0 {
		return "input", nil
	}
	for _, opt := range parsed.Questions[0].Options {
		var s string
		if json.Unmarshal(opt, &s) == nil && strings.TrimSpace(s) != "" {
			options = append(options, strings.TrimSpace(s))
			continue
		}
		var obj struct {
			Label string `json:"label"`
		}
		if json.Unmarshal(opt, &obj) == nil && strings.TrimSpace(obj.Label) != "" {
			options = append(options, strings.TrimSpace(obj.Label))
		}
	}
	if len(options) > 0 {
		return "select", options
	}
	return "input", nil
}

func isClaudeSubagentSpawnerTool(name string) bool {
	switch strings.TrimSpace(name) {
	case "Task", "Agent":
		return true
	default:
		return false
	}
}

func (s *claudeSession) recordSubagentModelIfChanged(subID, rawModel string) (string, bool) {
	cleanID := strings.TrimSpace(subID)
	normalized := runtimesnapshot.NormalizeSubagentModel(rawModel)
	if cleanID == "" || normalized == "" {
		return "", false
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.subagentModels == nil {
		s.subagentModels = make(map[string]string)
	}
	prev := s.subagentModels[cleanID]
	selected := runtimesnapshot.SelectAuthoritativeSubagentModel(prev, normalized)
	if selected == "" || selected == prev {
		return "", false
	}
	s.subagentModels[cleanID] = selected
	return selected, true
}

func extractClaudeSubagentModel(raw json.RawMessage) string {
	obj := decodeJSONObject(string(raw))
	if len(obj) == 0 {
		return ""
	}
	return runtimesnapshot.NormalizeSubagentModel(
		readJSONStringField(obj, "model", "Model", "model_id", "modelId"),
	)
}

func extractClaudeSubagentTitle(raw json.RawMessage, fallback string) string {
	var obj struct {
		Description string `json:"description"`
		Subagent    string `json:"subagent_type"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		if t := strings.TrimSpace(obj.Description); t != "" {
			return t
		}
		if t := strings.TrimSpace(obj.Subagent); t != "" {
			return t
		}
	}
	return fallback
}

func parseClaudeAsyncSubagentResult(rawResult json.RawMessage, outputText string) (bool, string) {
	var parsed struct {
		IsAsync bool   `json:"isAsync"`
		Status  string `json:"status"`
		AgentID string `json:"agentId"`
		TaskID  string `json:"taskId"`
	}
	for _, candidate := range [][]byte{rawResult, []byte(strings.TrimSpace(outputText))} {
		if len(candidate) == 0 || candidate[0] != '{' {
			continue
		}
		if json.Unmarshal(candidate, &parsed) != nil {
			continue
		}
		statusLower := strings.ToLower(strings.TrimSpace(parsed.Status))
		if parsed.IsAsync || statusLower == "async_launched" || statusLower == "running" {
			agentID := strings.TrimSpace(parsed.AgentID)
			if agentID == "" {
				agentID = strings.TrimSpace(parsed.TaskID)
			}
			return true, agentID
		}
	}
	return false, ""
}

func extractClaudeToolResultText(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return ""
	}
	var str string
	if json.Unmarshal(raw, &str) == nil {
		return str
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &blocks) == nil && len(blocks) > 0 {
		parts := make([]string, 0, len(blocks))
		for _, b := range blocks {
			if strings.TrimSpace(b.Text) != "" {
				parts = append(parts, b.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return trimmed
}

func buildClaudeUnexpectedExitMessage(waitErr, readErr error, stderrTail string) string {
	parts := make([]string, 0, 3)
	if waitErr != nil {
		parts = append(parts, waitErr.Error())
	} else if readErr != nil && !errors.Is(readErr, io.EOF) {
		parts = append(parts, readErr.Error())
	} else {
		parts = append(parts, "claude process exited before emitting result")
	}
	if tail := strings.TrimSpace(stderrTail); tail != "" {
		parts = append(parts, "stderr: "+tail)
	}
	return strings.Join(parts, "; ")
}

func buildClaudePurgeLaunchProfileJSON(cfg claudeLaunchConfig) string {
	prof := struct {
		EffectiveCWD  string `json:"effective_cwd,omitempty"`
		WorkspaceRoot string `json:"workspace_root,omitempty"`
		HomeDir       string `json:"home_dir,omitempty"`
		IsolationMode string `json:"isolation_mode,omitempty"`
	}{
		EffectiveCWD:  strings.TrimSpace(cfg.EffectiveCWD),
		WorkspaceRoot: strings.TrimSpace(cfg.WorkspaceRoot),
		HomeDir:       strings.TrimSpace(cfg.HomeDir),
		IsolationMode: strings.TrimSpace(cfg.IsoMode),
	}
	raw, err := json.Marshal(prof)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func extractClaudeSessionEntryMetadata(line []byte) (uuidVal, role, text string, isUser bool) {
	var rec struct {
		Type    string `json:"type"`
		UUID    string `json:"uuid"`
		Message struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"message"`
	}
	if json.Unmarshal(line, &rec) != nil {
		return "", "", "", false
	}
	uuidVal = strings.TrimSpace(rec.UUID)
	role = strings.TrimSpace(rec.Message.Role)
	if role == "" {
		role = strings.TrimSpace(rec.Type)
	}
	isUser = strings.EqualFold(role, "user") || strings.EqualFold(rec.Type, "user")
	text = extractClaudeToolResultText(rec.Message.Content)
	return uuidVal, role, text, isUser
}

func buildClaudeAllowedLogRoots(cfg claudeLaunchConfig) []string {
	seen := make(map[string]struct{})
	var roots []string
	addRoot := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" || !filepath.IsAbs(p) {
			return
		}
		clean := filepath.Clean(p)
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		roots = append(roots, clean)
	}
	// 严格收窄至 Claude 配置根下的非凭据日志/任务子目录（projects / tasks / logs / todos），
	// 绝不放行直接存放 `.credentials.json` / `.claude.json` / `settings.json` 的父级目录。
	addClaudeLogSubdirs := func(claudeRoot string) {
		base := strings.TrimSpace(claudeRoot)
		if base == "" || !filepath.IsAbs(base) {
			return
		}
		for _, sub := range []string{"projects", "tasks", "logs", "todos"} {
			addRoot(filepath.Join(base, sub))
		}
	}

	addRoot(cfg.WorkspaceRoot)
	addRoot(cfg.EffectiveCWD)
	for _, d := range cfg.AddDirs {
		addRoot(d)
	}
	if cfg.Account != nil && strings.TrimSpace(cfg.Account.IsolatedDir) != "" {
		iso := strings.TrimSpace(cfg.Account.IsolatedDir)
		addClaudeLogSubdirs(iso)
		addClaudeLogSubdirs(filepath.Join(iso, ".claude"))
	}
	if cfg.IsoProfile != nil {
		addClaudeLogSubdirs(cfg.IsoProfile.ProfileDir)
		addClaudeLogSubdirs(cfg.IsoProfile.ClaudeConfigDir)
	}
	homeDir := strings.TrimSpace(cfg.HomeDir)
	if homeDir == "" {
		homeDir, _ = os.UserHomeDir()
	}
	if homeDir != "" {
		addClaudeLogSubdirs(filepath.Join(homeDir, ".claude"))
	}
	return roots
}
