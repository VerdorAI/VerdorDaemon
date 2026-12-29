package external

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/runtimesnapshot"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 私有 Codex app-server 会话控制与事件归一化（design/0049）
// ==============================

var (
	_ contracts.HarnessSession           = (*codexSession)(nil)
	_ contracts.ConfigOptionsSession     = (*codexSession)(nil)
	_ contracts.CompactableSession       = (*codexSession)(nil)
	_ contracts.ForkableSession          = (*codexSession)(nil)
	_ contracts.RollbackCapableSession   = (*codexSession)(nil)
	_ contracts.RemoteDeletableSession   = (*codexSession)(nil)
	_ contracts.WorkspaceSyncableSession = (*codexSession)(nil)
	_ contracts.PoolMetadataSession      = (*codexSession)(nil)
	_ contracts.PlanSyncableSession      = (*codexSession)(nil)
	_ contracts.ContextInventorySession  = (*codexSession)(nil)
	_ delivery.TurnSteererWithID         = (*codexSession)(nil)
	_ delivery.SteerConsumptionReporter  = (*codexSession)(nil)
)

type codexSessionConfig struct {
	SessionID       string
	EffectiveCWD    string
	DevInstructions string
	WritableRoots   []string
	Conn            *codexMuxConn
	BucketHash      string
	ThreadID        string
	Models          []codexModelItem
	NativeConfig    *config.CodexNativeModelConfig
	CurrentModel    string
	CurrentProvider string
	CurrentEffort   string
	CurrentMode     string
	SkillIsolation  bool
	MCPOverride     bool
	HasMCPBridge    bool
	PromoteAfter    time.Duration
	BGClock         bgtrack.Clock
}

type codexPendingServerReq struct {
	ApprovalID  string
	RPCID       json.RawMessage
	Method      string
	Permissions json.RawMessage
	Questions   []codexUserInputQuestion
}

type codexPendingSteer struct {
	turnID     string
	deliveryID string
	text       string
}

type codexSession struct {
	sessionID       string
	effectiveCWD    string
	devInstructions string
	conn            *codexMuxConn
	bucketHash      string
	skillIsolation  bool
	mcpOverride     bool
	hasMCPBridge    bool
	emitter         *harness.EventEmitter
	bgTracker       *bgtrack.Tracker
	bgAdapter       *bgtrack.CodexAdapter
	planTracker     *plan.Tracker

	stateMu             sync.Mutex
	closed              bool
	threadID            string
	models              []codexModelItem
	nativeConfig        *config.CodexNativeModelConfig
	currentModel        string
	currentProvider     string
	currentEffort       string
	currentMode         string
	writableRoots       []string
	configOptions       []*corev1.SessionConfigOption
	activeTurnID        string
	serverTurnID        string
	lastServerTurnID    string
	lastHostTurnID      string
	serverTurnToHost    map[string]string
	interruptedTurn     bool
	pendingSteers       []codexPendingSteer
	lastCompletedTurnID string
	lastTotalUsage      codexTokenBreakdown
	hasLastTotalUsage   bool
	toolNames           map[string]string
	toolStartTimes      map[string]time.Time
	planMarkdownBufs    map[string]*strings.Builder // 按 ToolCallSlotKey(subID, itemID) 缓冲实验性 item/plan/delta 正文（design/0075）
	collabSubagentIDs   map[string]string           // collabAgentToolCall item.ID -> 稳定的规范 SubagentID，防止 started/completed 双 ID 分裂
	collabSubagentSeen  map[string]struct{}         // 已宣告过初始标题的 Codex 子代理集合，防止后续 wait/send_input 覆写原标题
	collabThreadToSubID map[string]string           // Codex 子代理 threadId -> 规范 SubagentID，用于精准隔离路由子线程流式事件
	pendingApprovals    map[string]codexPendingServerReq
	compactWaitCh       chan struct{}

	rollbackStrat *codexRollbackStrategy
	closeOnce     sync.Once
}

func newCodexSession(cfg codexSessionConfig) *codexSession {
	s := &codexSession{
		sessionID:        cfg.SessionID,
		effectiveCWD:     cfg.EffectiveCWD,
		devInstructions:  cfg.DevInstructions,
		conn:             cfg.Conn,
		bucketHash:       cfg.BucketHash,
		skillIsolation:   cfg.SkillIsolation,
		mcpOverride:      cfg.MCPOverride,
		hasMCPBridge:     cfg.HasMCPBridge,
		emitter:          harness.NewEventEmitter(defaultEventBufSize),
		threadID:         strings.TrimSpace(cfg.ThreadID),
		models:           append([]codexModelItem(nil), cfg.Models...),
		nativeConfig:     cfg.NativeConfig,
		currentModel:     strings.TrimSpace(cfg.CurrentModel),
		currentProvider:  strings.TrimSpace(cfg.CurrentProvider),
		currentEffort:    strings.TrimSpace(cfg.CurrentEffort),
		currentMode:      strings.TrimSpace(cfg.CurrentMode),
		writableRoots:    append([]string(nil), cfg.WritableRoots...),
		toolNames:        make(map[string]string),
		toolStartTimes:   make(map[string]time.Time),
		planMarkdownBufs: make(map[string]*strings.Builder),
		pendingApprovals: make(map[string]codexPendingServerReq),
		serverTurnToHost: make(map[string]string),
		planTracker:      plan.NewTracker(),
	}
	s.configOptions = buildCodexConfigOptionsWithNative(s.models, s.nativeConfig, s.currentModel, s.currentEffort, s.currentMode)
	s.emitter.SetExternalSessionID(s.threadID)
	s.bgTracker = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       cfg.SessionID,
		WorkspaceRoot:   cfg.EffectiveCWD,
		SourceEngine:    "codex",
		PromoteAfter:    cfg.PromoteAfter,
		Clock:           cfg.BGClock,
		OnTaskUpdated:   s.emitter.EmitBackgroundTaskUpdated,
		OnLogChunk:      s.emitter.EmitBackgroundTaskLogChunk,
		OnTimelineEvent: s.emitter.EmitBackgroundTaskEvent,
	})
	s.bgAdapter = bgtrack.NewCodexAdapter(s.bgTracker)
	s.rollbackStrat = &codexRollbackStrategy{sess: s}
	return s
}

// Kind 实现 [contracts.HarnessSession]，返回 Codex 引擎枚举类型。
func (s *codexSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_CODEX
}

// Capabilities 实现 [contracts.HarnessSession]，返回当前 Codex 会话能力位图。
func (s *codexSession) Capabilities() *corev1.HarnessCapabilities {
	return codexCapabilities(s.skillIsolation, s.mcpOverride)
}

// ExternalSessionID 实现 [contracts.HarnessSession]，返回当前绑定的 Codex 远端线程 ID。
func (s *codexSession) ExternalSessionID() string {
	return s.emitter.ExternalSessionID()
}

// Events 实现 [contracts.HarnessSession]，返回只读规范事件流通道。
func (s *codexSession) Events() <-chan contracts.CanonicalEvent {
	return s.emitter.Events()
}

// SyncPlansState 实现 [contracts.PlanSyncableSession]，在休眠唤醒恢复或原位 Rollback/Redo 后
// 重置 Markdown 提案增量缓冲并以持久化权威快照重灌计划状态机（design/0075）。
func (s *codexSession) SyncPlansState(plans []*corev1.SessionPlanSnapshot) {
	if s == nil {
		return
	}
	s.stateMu.Lock()
	clear(s.planMarkdownBufs)
	s.stateMu.Unlock()
	s.ensurePlanTracker().SyncFromProto(plans)
}

// RollbackStrategy 实现 [contracts.RollbackCapableSession]，返回 Codex 原生线程分叉回退策略。
func (s *codexSession) RollbackStrategy() contracts.RollbackStrategy {
	return s.rollbackStrat
}

// PoolMetadata 实现 [contracts.PoolMetadataSession]，返回共享复用池桶哈希与底层进程 PID 元数据。
func (s *codexSession) PoolMetadata() contracts.HarnessPoolMetadata {
	pid := s.conn.pid()
	key := ""
	if pid > 0 {
		key = fmt.Sprintf("pid:%d", pid)
	}
	return contracts.HarnessPoolMetadata{
		Pooled:       true,
		BucketKey:    s.bucketHash,
		ProcessKey:   key,
		ExternalProc: true,
		OSPID:        pid,
	}
}

// UpdateSandboxAllowedPaths 动态刷新后续回合下发给 Codex 的可写根目录集合。
func (s *codexSession) UpdateSandboxAllowedPaths(paths []string) {
	updated := mergeAllowedDirs([]string{s.effectiveCWD}, paths)
	s.stateMu.Lock()
	s.writableRoots = updated
	s.stateMu.Unlock()
}

// NeedsWorkspaceReopen 报告工作区挂载变更后是否需要重启底层会话进程；Codex 每轮下发 writableRoots，固定返回 false。
func (s *codexSession) NeedsWorkspaceReopen(_ []string) bool {
	// Codex 通过每轮 turn/start 的 sandboxPolicy.writableRoots 动态刷新目录视野，无需重启池进程。
	return false
}

// DeleteRemoteSession 调用 Codex `thread/delete` 销毁当前绑定的远端线程（不存在时视为幂等成功）。
func (s *codexSession) DeleteRemoteSession(ctx context.Context) error {
	tid := strings.TrimSpace(s.ExternalSessionID())
	if tid == "" || s.conn == nil || s.conn.isClosed() {
		return nil
	}
	_, err := s.conn.call(ctx, "thread/delete", codexThreadIDParams{ThreadID: tid})
	if err != nil && isCodexThreadNotFoundError(err) {
		return nil
	}
	return err
}

// ConfigOptions 实现 [contracts.ConfigOptionsSession]，返回当前 Codex 会话动态配置项副本。
func (s *codexSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.stateMu.Lock()
	out := contracts.CloneSessionConfigOptions(s.configOptions)
	s.stateMu.Unlock()
	return out
}

// SetConfigOption 实现 [contracts.ConfigOptionsSession]，更新模型、推理深度或审批策略并在需要时重绑线程。
func (s *codexSession) SetConfigOption(
	ctx context.Context,
	optionID string,
	value string,
	_ bool,
	_ bool,
) ([]*corev1.SessionConfigOption, error) {
	if s.isClosed() {
		return nil, fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}
	optID := strings.ToLower(strings.TrimSpace(optionID))
	val := strings.TrimSpace(value)

	var (
		needProviderResume bool
		resumeThreadID     string
		resumeProvider     string
		resumeModel        string
		resumeApproval     string
		resumeSandbox      string
		prevModel          string
		prevProvider       string
		prevEffort         string
		prevOpts           []*corev1.SessionConfigOption
	)

	s.stateMu.Lock()
	switch optID {
	case "model":
		if val == "" {
			s.stateMu.Unlock()
			return nil, fmt.Errorf("%w: model value is required", contracts.ErrInvalidArgument)
		}
		prevModel = s.currentModel
		prevProvider = s.currentProvider
		prevEffort = s.currentEffort
		prevOpts = contracts.CloneSessionConfigOptions(s.configOptions)
		// 同步解析目标模型关联的第三方 modelProvider，并在跨提供商切换时通过 thread/resume 对齐线程提供商（BUG 0160）；
		// 若当前回合正在运行且发生跨提供商切换，因无法在活跃轮内执行 thread/resume，先回绝热切并交由 Actor 走安全边界重启。
		if s.nativeConfig != nil {
			nextProvider := s.nativeConfig.ResolveModelProvider(val)
			if nextProvider != "" && !strings.EqualFold(nextProvider, s.currentProvider) {
				if s.activeTurnID != "" {
					s.stateMu.Unlock()
					return nil, fmt.Errorf("%w: codex cross-provider model switch requires restart while turn is active", contracts.ErrModelSwitchRequiresRestart)
				}
				s.currentProvider = nextProvider
				if s.threadID != "" && s.conn != nil && !s.conn.isClosed() {
					needProviderResume = true
					resumeThreadID = s.threadID
					resumeProvider = nextProvider
					resumeModel = val
					_, resumeApproval, resumeSandbox, _ = mapVerdorModeToCodex(s.currentMode, s.writableRoots)
				}
			}
		}
		s.currentModel = val
		// 切换模型后，若当前思考档位不在新模型支持清单中则对齐到默认档位。
		for idx := range s.models {
			if strings.EqualFold(s.models[idx].Model, val) || strings.EqualFold(s.models[idx].ID, val) {
				if len(s.models[idx].SupportedReasoningEffort) > 0 {
					matched := false
					for _, ef := range s.models[idx].SupportedReasoningEffort {
						if strings.EqualFold(ef.ReasoningEffort, s.currentEffort) {
							matched = true
							break
						}
					}
					if !matched && s.models[idx].DefaultReasoningEffort != "" {
						s.currentEffort = s.models[idx].DefaultReasoningEffort
					}
				}
				break
			}
		}
	case "thought_level", "effort", "thinking", "reasoning_effort":
		norm := normalizeCodexThoughtLevel(val)
		if norm == "" {
			s.stateMu.Unlock()
			return nil, fmt.Errorf("%w: invalid codex thought_level %q", contracts.ErrInvalidArgument, value)
		}
		s.currentEffort = norm
	case "mode", "permission_mode", "permission-mode":
		if !isValidCodexMode(val) {
			s.stateMu.Unlock()
			return nil, fmt.Errorf("%w: invalid codex permission mode %q", contracts.ErrInvalidArgument, value)
		}
		normMode, _, _, _ := mapVerdorModeToCodex(val, s.writableRoots)
		s.currentMode = normMode
	default:
		s.stateMu.Unlock()
		return nil, fmt.Errorf("%w: unsupported config option %q", contracts.ErrInvalidArgument, optionID)
	}

	s.configOptions = buildCodexConfigOptionsWithNative(s.models, s.nativeConfig, s.currentModel, s.currentEffort, s.currentMode)
	cloned := contracts.CloneSessionConfigOptions(s.configOptions)
	s.stateMu.Unlock()

	if needProviderResume {
		rCtx := ctx
		if rCtx == nil {
			rCtx = context.Background()
		}
		resumeCtx, cancel := context.WithTimeout(rCtx, 5*time.Second)
		_, resumeErr := s.conn.call(resumeCtx, "thread/resume", codexThreadResumeParams{
			ThreadID:              resumeThreadID,
			CWD:                   s.effectiveCWD,
			Model:                 resumeModel,
			ModelProvider:         resumeProvider,
			ApprovalPolicy:        resumeApproval,
			Sandbox:               resumeSandbox,
			DeveloperInstructions: s.devInstructions,
			ExcludeTurns:          true,
		})
		cancel()
		if resumeErr != nil {
			s.stateMu.Lock()
			s.currentModel = prevModel
			s.currentProvider = prevProvider
			s.currentEffort = prevEffort
			s.configOptions = prevOpts
			s.stateMu.Unlock()
			if ctx != nil && ctx.Err() != nil {
				return nil, fmt.Errorf("codex thread/resume: %w", resumeErr)
			}
			return nil, fmt.Errorf("%w: codex thread/resume: %v", contracts.ErrModelSwitchRequiresRestart, resumeErr)
		}
	}

	return cloned, nil
}

// Compact 实现 [contracts.CompactableSession]，发起 `thread/compact/start` 并等待上下文压缩完成。
func (s *codexSession) Compact(ctx context.Context, _ string) (*contracts.ContextWindowSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() || s.conn == nil || s.conn.isClosed() {
		return nil, fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}
	tid := strings.TrimSpace(s.ExternalSessionID())

	waitCh := make(chan struct{})
	s.stateMu.Lock()
	s.compactWaitCh = waitCh
	s.stateMu.Unlock()
	defer func() {
		s.stateMu.Lock()
		if s.compactWaitCh == waitCh {
			s.compactWaitCh = nil
		}
		s.stateMu.Unlock()
	}()

	if _, err := s.conn.call(ctx, "thread/compact/start", codexThreadIDParams{ThreadID: tid}); err != nil {
		return nil, fmt.Errorf("codex thread/compact/start: %w", err)
	}

	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case <-waitCh:
	case <-timer.C:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &contracts.ContextWindowSnapshot{Compacted: true}, nil
}

// StartTurn 实现 [contracts.HarnessSession]，向复用连接发起 `turn/start` 并记录宿主与远端回合映射。
func (s *codexSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(input.Prompt) == "" && len(input.Attachments) == 0 && len(input.Mentions) == 0 {
		return contracts.TurnHandle{}, fmt.Errorf("%w: prompt or attachments is required", contracts.ErrInvalidArgument)
	}
	if s.isClosed() || s.conn == nil || s.conn.isClosed() {
		return contracts.TurnHandle{}, fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}

	encodedInputs, err := encodeCodexTurnInputs(input)
	if err != nil {
		return contracts.TurnHandle{}, err
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	s.stateMu.Lock()
	if s.activeTurnID != "" {
		s.stateMu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: another turn is already active", contracts.ErrPreconditionFailed)
	}
	threadID := s.threadID
	model := s.currentModel
	if strings.TrimSpace(input.ModelID) != "" {
		model = strings.TrimSpace(input.ModelID)
	}
	effort := s.currentEffort
	roots := append([]string(nil), s.writableRoots...)
	_, approvalPolicy, _, sandboxPolicy := mapVerdorModeToCodex(s.currentMode, roots)
	s.activeTurnID = turnID
	s.serverTurnID = ""
	s.interruptedTurn = false
	s.pendingSteers = nil
	clear(s.toolNames)
	clear(s.toolStartTimes)
	clear(s.planMarkdownBufs)
	s.stateMu.Unlock()

	s.emitter.BeginTurn(turnID)
	s.ensurePlanTracker().BeginTurn(turnID)

	rawResp, err := s.conn.call(ctx, "turn/start", codexTurnStartParams{
		ThreadID:       threadID,
		Input:          encodedInputs,
		Model:          model,
		Effort:         effort,
		CWD:            s.effectiveCWD,
		ApprovalPolicy: approvalPolicy,
		SandboxPolicy:  sandboxPolicy,
	})
	if err != nil {
		s.stateMu.Lock()
		if s.activeTurnID != turnID {
			s.stateMu.Unlock()
			return contracts.TurnHandle{}, fmt.Errorf("codex turn/start: %w", err)
		}
		s.activeTurnID = ""
		s.serverTurnID = ""
		s.stateMu.Unlock()
		s.emitter.EmitSettled(corev1.TurnStatus_TURN_STATUS_FAILED, err.Error())
		return contracts.TurnHandle{}, fmt.Errorf("codex turn/start: %w", err)
	}

	var startResp codexTurnStartResponse
	if len(rawResp) > 0 && json.Unmarshal(rawResp, &startResp) == nil {
		if srvTurn := strings.TrimSpace(startResp.Turn.ID); srvTurn != "" {
			s.stateMu.Lock()
			if s.activeTurnID == turnID {
				s.serverTurnID = srvTurn
				s.lastServerTurnID = srvTurn
				s.lastHostTurnID = turnID
				if s.serverTurnToHost == nil {
					s.serverTurnToHost = make(map[string]string)
				}
				s.serverTurnToHost[srvTurn] = turnID
			}
			s.stateMu.Unlock()
		}
	}

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: threadID,
	}, nil
}

// ReportsSteerConsumption 表明 Codex 会在小轮边界实际纳入插入消息时发射 userMessage 项，
// 宿主据此区分 RPC ACK 与模型真实消费（BUG 0147）。
func (*codexSession) ReportsSteerConsumption() bool { return true }

// Steer 实现 [contracts.HarnessSession]，读取当前活跃回合标识并委托 [codexSession.SteerTurn] 发送同轮插话。
func (s *codexSession) Steer(ctx context.Context, text string) error {
	s.stateMu.Lock()
	turnID := s.activeTurnID
	s.stateMu.Unlock()
	return s.SteerTurn(ctx, turnID, text)
}

// SteerTurn 在同一临界区核对宿主轮并获取远端轮，后续竞态交给 expectedTurnId 拒绝。
func (s *codexSession) SteerTurn(ctx context.Context, turnID, text string) error {
	return s.SteerTurnWithID(ctx, turnID, "", text)
}

// SteerTurnWithID 透传 clientUserMessageId 以在 item/completed(userMessage) 精准关联小轮消费证据（BUG 0147）。
func (s *codexSession) SteerTurnWithID(ctx context.Context, turnID, deliveryID, text string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return fmt.Errorf("%w: steer text is required", contracts.ErrInvalidArgument)
	}
	if s.isClosed() || s.conn == nil || s.conn.isClosed() {
		return fmt.Errorf("%w: codex session is closed", contracts.ErrPreconditionFailed)
	}

	entry := codexPendingSteer{
		turnID:     turnID,
		deliveryID: strings.TrimSpace(deliveryID),
		text:       trimmed,
	}

	s.stateMu.Lock()
	tid := s.threadID
	expectedTurn := strings.TrimSpace(s.serverTurnID)
	valid := turnID != "" && turnID == s.activeTurnID && expectedTurn != "" && tid != "" && !s.interruptedTurn
	if valid {
		s.pendingSteers = append(s.pendingSteers, entry)
	}
	s.stateMu.Unlock()

	if !valid {
		return fmt.Errorf("%w: no active codex turn to steer", contracts.ErrPreconditionFailed)
	}

	_, err := s.conn.call(ctx, "turn/steer", codexTurnSteerParams{
		ThreadID:            tid,
		ExpectedTurnID:      expectedTurn,
		ClientUserMessageID: entry.deliveryID,
		Input: []any{
			map[string]any{"type": "text", "text": trimmed},
		},
	})
	if err != nil {
		s.removePendingSteer(entry)
		return fmt.Errorf("codex turn/steer: %w", err)
	}
	return nil
}

func (s *codexSession) removePendingSteer(target codexPendingSteer) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	for i := len(s.pendingSteers) - 1; i >= 0; i-- {
		cur := s.pendingSteers[i]
		if cur.turnID == target.turnID && cur.deliveryID == target.deliveryID && cur.text == target.text {
			s.pendingSteers = append(s.pendingSteers[:i], s.pendingSteers[i+1:]...)
			return
		}
	}
}

// FollowUp 实现 [contracts.HarnessSession]，Codex 追问统一由宿主排队，本方法返回 [contracts.ErrUnsupported]。
func (s *codexSession) FollowUp(_ context.Context, _ string) error {
	return fmt.Errorf("%w: codex app-server does not expose native follow-up queue", contracts.ErrUnsupported)
}

// Interrupt 实现 [contracts.HarnessSession]，向当前远端回合发送 `turn/interrupt` 中断请求。
func (s *codexSession) Interrupt(ctx context.Context, _ string, _ string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.isClosed() || s.conn == nil || s.conn.isClosed() {
		return nil
	}
	s.stateMu.Lock()
	s.interruptedTurn = true
	s.pendingSteers = nil
	tid := s.threadID
	srvTurn := strings.TrimSpace(s.serverTurnID)
	if srvTurn == "" {
		srvTurn = strings.TrimSpace(s.activeTurnID)
	}
	s.stateMu.Unlock()
	if srvTurn == "" {
		return nil
	}
	_, err := s.conn.call(ctx, "turn/interrupt", codexTurnInterruptParams{
		ThreadID: tid,
		TurnID:   srvTurn,
	})
	return err
}

// ResolveApproval 实现 [contracts.HarnessSession]，将宿主审批裁决或问答回复回传给 Codex app-server。
func (s *codexSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	trimmedID := strings.TrimSpace(approvalID)
	s.stateMu.Lock()
	pending, exists := s.pendingApprovals[trimmedID]
	if exists {
		delete(s.pendingApprovals, trimmedID)
	}
	s.stateMu.Unlock()
	if !exists {
		return fmt.Errorf("%w: codex approval %q not found", contracts.ErrNotFound, approvalID)
	}
	if s.conn == nil || s.conn.isClosed() {
		return fmt.Errorf("%w: codex connection is closed", contracts.ErrPreconditionFailed)
	}

	allow := decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW ||
		decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS
	forSession := decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS

	switch pending.Method {
	case "item/commandExecution/requestApproval", "item/fileChange/requestApproval":
		decStr := "decline"
		if allow {
			if forSession {
				decStr = "acceptForSession"
			} else {
				decStr = "accept"
			}
		}
		return s.conn.sendServerResponse(pending.RPCID, map[string]any{"decision": decStr}, nil)

	case "item/permissions/requestApproval":
		// 严格遵守 v2/PermissionsRequestApprovalResponse.json：permissions 字段必传（拒绝时传 {}）。
		if !allow {
			return s.conn.sendServerResponse(pending.RPCID, codexPermissionsApprovalResp{
				Permissions: json.RawMessage(`{}`),
			}, nil)
		}
		perms := pending.Permissions
		if len(perms) == 0 {
			perms = json.RawMessage(`{}`)
		}
		scope := "turn"
		if forSession {
			scope = "session"
		}
		return s.conn.sendServerResponse(pending.RPCID, codexPermissionsApprovalResp{
			Permissions: perms,
			Scope:       scope,
		}, nil)

	case "item/tool/requestUserInput":
		answers := buildCodexUserInputAnswers(pending.Questions, decision)
		return s.conn.sendServerResponse(pending.RPCID, codexRequestUserInputResp{Answers: answers}, nil)

	default:
		return fmt.Errorf("%w: unsupported codex approval method %q", contracts.ErrUnsupported, pending.Method)
	}
}

// Close 实现 [contracts.HarnessSession]，幂等解绑复用连接上的线程路由、关闭后台观测并收敛事件流。
func (s *codexSession) Close(_ context.Context) error {
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closed = true
		clear(s.planMarkdownBufs)
		tid := s.threadID
		s.stateMu.Unlock()

		if s.conn != nil {
			s.conn.detachThread(tid, s)
		}
		if s.bgTracker != nil {
			s.bgTracker.Close()
		}
		s.emitter.Close()
	})
	return nil
}

// ==============================
// 私有通知分发、ServerRequest 审批与状态辅助
// ==============================

func (s *codexSession) isClosed() bool {
	s.stateMu.Lock()
	c := s.closed
	s.stateMu.Unlock()
	return c
}

func (s *codexSession) rebindThreadID(newThreadID string) {
	trimmed := strings.TrimSpace(newThreadID)
	if trimmed == "" {
		return
	}
	s.stateMu.Lock()
	oldID := s.threadID
	s.threadID = trimmed
	s.stateMu.Unlock()

	if s.conn != nil {
		if oldID != "" && oldID != trimmed {
			s.conn.detachThread(oldID, s)
		}
		s.conn.attachThread(trimmed, s)
	}
	s.emitter.SetExternalSessionID(trimmed)
}

func (s *codexSession) handleMuxConnBroken(errMsg string) {
	s.stateMu.Lock()
	activeTurn := s.activeTurnID
	s.activeTurnID = ""
	s.serverTurnID = ""
	s.interruptedTurn = false
	s.pendingSteers = nil
	closed := s.closed
	s.stateMu.Unlock()

	if closed {
		return
	}
	if activeTurn != "" {
		s.emitter.EmitSettled(corev1.TurnStatus_TURN_STATUS_FAILED, errMsg)
		return
	}
	s.emitter.Emit(contracts.CanonicalEvent{
		Kind:         contracts.CanonicalEventSessionDetached,
		ErrorMessage: errMsg,
	})
}

func (s *codexSession) handleServerRequest(rawID json.RawMessage, method string, rawParams json.RawMessage) {
	approvalID := "appr_" + uuid.NewString()
	reqRecord := codexPendingServerReq{
		ApprovalID: approvalID,
		RPCID:      rawID,
		Method:     method,
	}

	var (
		ev          contracts.CanonicalEvent
		reqThreadID string
	)
	switch method {
	case "item/commandExecution/requestApproval":
		var p codexCommandApprovalParams
		_ = json.Unmarshal(rawParams, &p)
		reqThreadID = p.ThreadID
		inBytes, _ := json.Marshal(map[string]any{
			"command": p.Command,
			"cwd":     p.CWD,
		})
		ev = contracts.CanonicalEvent{
			Kind:           contracts.CanonicalEventApprovalRequested,
			ApprovalID:     approvalID,
			ToolCallID:     p.ItemID,
			ToolName:       "bash",
			InputJSON:      string(inBytes),
			ApprovalReason: strings.TrimSpace(p.Reason),
		}

	case "item/fileChange/requestApproval":
		var p codexFileChangeApprovalParams
		_ = json.Unmarshal(rawParams, &p)
		reqThreadID = p.ThreadID
		inBytes, _ := json.Marshal(map[string]any{
			"grantRoot": p.GrantRoot,
		})
		ev = contracts.CanonicalEvent{
			Kind:           contracts.CanonicalEventApprovalRequested,
			ApprovalID:     approvalID,
			ToolCallID:     p.ItemID,
			ToolName:       "file_change",
			InputJSON:      string(inBytes),
			ApprovalReason: strings.TrimSpace(p.Reason),
		}

	case "item/permissions/requestApproval":
		var p codexPermissionsApprovalParams
		_ = json.Unmarshal(rawParams, &p)
		reqThreadID = p.ThreadID
		reqRecord.Permissions = p.Permissions
		inBytes, _ := json.Marshal(map[string]any{
			"permissions": p.Permissions,
		})
		ev = contracts.CanonicalEvent{
			Kind:           contracts.CanonicalEventApprovalRequested,
			ApprovalID:     approvalID,
			ToolCallID:     p.ItemID,
			ToolName:       "permissions",
			InputJSON:      string(inBytes),
			ApprovalReason: strings.TrimSpace(p.Reason),
		}

	case "item/tool/requestUserInput":
		var p codexRequestUserInputParams
		_ = json.Unmarshal(rawParams, &p)
		reqThreadID = p.ThreadID
		reqRecord.Questions = p.Questions
		// 统一复用 AskUserQuestion 工具名与结构化载荷，使 VerdorDesktop AskUserQuestionCard 直接渲染。
		inBytes, _ := json.Marshal(map[string]any{
			"questions": p.Questions,
		})
		kind := "input"
		var opts []string
		if len(p.Questions) > 0 && len(p.Questions[0].Options) > 0 {
			kind = "select"
			for _, o := range p.Questions[0].Options {
				if strings.TrimSpace(o.Label) != "" {
					opts = append(opts, strings.TrimSpace(o.Label))
				}
			}
		}
		ev = contracts.CanonicalEvent{
			Kind:               contracts.CanonicalEventApprovalRequested,
			ApprovalID:         approvalID,
			ToolCallID:         p.ItemID,
			ToolName:           "AskUserQuestion",
			InputJSON:          string(inBytes),
			SupportsRewrite:    true,
			InteractionKind:    kind,
			InteractionOptions: opts,
		}

	default:
		_ = s.conn.sendServerResponse(rawID, nil, &codexRPCError{
			Code:    -32601,
			Message: "unsupported codex server request method: " + method,
		})
		return
	}

	if _, subID := s.scopedEmitterForThread(reqThreadID); subID != "" {
		ev.SubagentID = subID
	}

	s.stateMu.Lock()
	s.pendingApprovals[approvalID] = reqRecord
	s.stateMu.Unlock()

	s.emitter.Emit(ev)
}

func (s *codexSession) handleServerNotification(method string, rawParams json.RawMessage) {
	switch method {
	case "thread/name/updated":
		var p struct {
			ThreadID   string `json:"threadId"`
			ThreadName string `json:"threadName"`
		}
		if json.Unmarshal(rawParams, &p) != nil || p.ThreadID == "" || p.ThreadID != s.ExternalSessionID() {
			return
		}
		if title := strings.TrimSpace(p.ThreadName); title != "" {
			s.emitter.Emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionInfoUpdated, SessionTitle: title})
		}

	case "thread/prediction/updated":
		var p codexThreadPredictionNotification
		if json.Unmarshal(rawParams, &p) != nil {
			return
		}
		if tid := strings.TrimSpace(p.ThreadID); tid != "" {
			if current := s.ExternalSessionID(); current != "" && tid != current {
				return
			}
		}
		sourceTurnID := strings.TrimSpace(p.SourceTurnID)
		s.stateMu.Lock()
		currentSrvTurn := s.serverTurnID
		activeHostTurn := s.activeTurnID
		lastSrvTurn := s.lastServerTurnID
		lastHostTurn := s.lastHostTurnID
		mappedHostTurn := ""
		if sourceTurnID != "" {
			mappedHostTurn = s.serverTurnToHost[sourceTurnID]
		}
		s.stateMu.Unlock()
		if sourceTurnID != "" {
			if currentSrvTurn != "" && sourceTurnID != currentSrvTurn {
				return
			}
			if currentSrvTurn == "" && lastSrvTurn != "" && sourceTurnID != lastSrvTurn {
				return
			}
		}
		evTurnID := mappedHostTurn
		if evTurnID == "" {
			if activeHostTurn != "" {
				evTurnID = activeHostTurn
			} else {
				evTurnID = lastHostTurn
			}
		}
		suggestion := ""
		if strings.EqualFold(strings.TrimSpace(p.Result.Type), "completed") && p.Result.Text != nil {
			suggestion = strings.TrimSpace(*p.Result.Text)
		}
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
			TurnID:           evTurnID,
			PromptSuggestion: suggestion,
			TimestampUnixMs:  time.Now().UnixMilli(),
		})

	case "turn/started":
		var p codexTurnNotification
		if json.Unmarshal(rawParams, &p) == nil && strings.TrimSpace(p.Turn.ID) != "" {
			srvTurn := strings.TrimSpace(p.Turn.ID)
			childTID := strings.TrimSpace(p.ThreadID)
			childSubID := ""
			s.stateMu.Lock()
			if childTID != "" && childTID != s.threadID {
				childSubID = s.collabThreadToSubID[childTID]
			} else if s.activeTurnID != "" && s.serverTurnID == "" && (childTID == "" || childTID == s.threadID) {
				s.serverTurnID = srvTurn
				s.lastServerTurnID = srvTurn
				s.lastHostTurnID = s.activeTurnID
				if s.serverTurnToHost == nil {
					s.serverTurnToHost = make(map[string]string)
				}
				s.serverTurnToHost[srvTurn] = s.activeTurnID
			}
			s.stateMu.Unlock()
			if childSubID != "" {
				s.emitter.Emit(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventSubagentUpdated,
					SubagentID:      childSubID,
					RecognitionTier: "acp_native",
					SubagentState:   "running",
				})
			}
		}

	case "item/agentMessage/delta":
		var p codexDeltaNotification
		if json.Unmarshal(rawParams, &p) == nil {
			emit, _ := s.scopedEmitterForThread(p.ThreadID)
			emit.EmitText(p.ItemID, p.Delta)
		}

	case "item/reasoning/summaryTextDelta", "item/reasoning/textDelta":
		var p codexDeltaNotification
		if json.Unmarshal(rawParams, &p) == nil {
			emit, _ := s.scopedEmitterForThread(p.ThreadID)
			emit.EmitThinking(p.ItemID, p.Delta)
		}

	case "item/commandExecution/outputDelta":
		var p codexDeltaNotification
		if json.Unmarshal(rawParams, &p) == nil {
			emit, subID := s.scopedEmitterForThread(p.ThreadID)
			s.stateMu.Lock()
			toolName := s.toolNames[contracts.ToolCallSlotKey(subID, p.ItemID)]
			if toolName == "" && subID == "" {
				toolName = s.toolNames[p.ItemID]
			}
			s.stateMu.Unlock()
			if toolName == "" {
				toolName = "bash"
			}
			emit.EmitToolDelta(p.ItemID, toolName, p.Delta, false)
			if subID == "" && s.bgAdapter != nil {
				s.bgAdapter.OnCommandOutputDelta(p.ItemID, p.ProcessID, p.Delta)
			}
		}

	case "item/commandExecution/terminalInteraction":
		var p codexTerminalInteractionParams
		if json.Unmarshal(rawParams, &p) == nil && s.bgAdapter != nil {
			if _, subID := s.scopedEmitterForThread(p.ThreadID); subID == "" {
				s.bgAdapter.OnTerminalInteraction(p.ItemID, p.ProcessID, p.Stdin)
			}
		}

	case "thread/started":
		var p codexThreadEnvelope
		if json.Unmarshal(rawParams, &p) == nil {
			childTID := strings.TrimSpace(p.Thread.ID)
			if childTID != "" {
				s.stateMu.Lock()
				parentTID := strings.TrimSpace(s.threadID)
				subID := ""
				if childTID != parentTID {
					subID = s.collabThreadToSubID[childTID]
				}
				nativeCfg := s.nativeConfig
				s.stateMu.Unlock()
				if subID != "" {
					modelID := runtimesnapshot.NormalizeSubagentModel(utility.FirstNonBlank(p.Thread.Model, p.Model))
					modelProvider := strings.TrimSpace(utility.FirstNonBlank(p.Thread.ModelProvider, p.ModelProvider))
					if modelID != "" && modelProvider == "" && nativeCfg != nil {
						modelProvider = strings.TrimSpace(nativeCfg.ResolveModelProvider(modelID))
					}
					if modelID != "" {
						s.emitter.Emit(contracts.CanonicalEvent{
							Kind:                  contracts.CanonicalEventSubagentUpdated,
							SubagentID:            subID,
							RecognitionTier:       "acp_native",
							SubagentModel:         modelID,
							SubagentModelProvider: modelProvider,
							SubagentState:         "running",
						})
					}
				}
			}
		}

	case "turn/plan/updated":
		var p codexTurnPlanUpdatedNotif
		if json.Unmarshal(rawParams, &p) == nil {
			s.handleTurnPlanUpdated(p)
		}

	case "item/plan/delta":
		var p codexPlanDeltaNotif
		if json.Unmarshal(rawParams, &p) == nil {
			s.handlePlanDelta(p)
		}

	case "item/started":
		var p codexItemNotification
		if json.Unmarshal(rawParams, &p) == nil {
			s.handleItemStartedForThreadTurn(p.ThreadID, p.TurnID, p.Item)
		}

	case "item/completed":
		var p codexItemNotification
		if json.Unmarshal(rawParams, &p) == nil {
			s.handleItemCompletedForThreadTurn(p.ThreadID, p.TurnID, p.Item)
		}

	case "thread/tokenUsage/updated":
		var p codexThreadTokenUsageNotif
		if json.Unmarshal(rawParams, &p) == nil {
			s.handleTokenUsageUpdated(p)
		}

	case "account/rateLimits/updated":
		if snap := parseCodexRateLimitsSnapshot(rawParams, "", "live_stream"); snap != nil {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventQuotaObserved,
				QuotaObserved:   snap,
				TimestampUnixMs: time.Now().UnixMilli(),
			})
		}

	case "thread/compacted":
		s.stateMu.Lock()
		ch := s.compactWaitCh
		s.compactWaitCh = nil
		s.stateMu.Unlock()
		if ch != nil {
			close(ch)
		}

	case "turn/completed":
		var p codexTurnNotification
		if json.Unmarshal(rawParams, &p) == nil {
			s.handleTurnCompleted(p)
		}
	}
}

func (s *codexSession) registerCollabThreadsLocked(subID string, receiverThreads []string, agentsStates map[string]codexCollabSt, agentThreadID string, overwrite bool) {
	if subID == "" {
		return
	}
	if s.collabThreadToSubID == nil {
		s.collabThreadToSubID = make(map[string]string)
	}
	parentTID := strings.TrimSpace(s.threadID)
	bind := func(raw string) {
		clean := strings.TrimSpace(raw)
		if clean == "" || clean == parentTID {
			return
		}
		if overwrite || s.collabThreadToSubID[clean] == "" {
			s.collabThreadToSubID[clean] = subID
		}
		if !s.closed && s.conn != nil {
			s.conn.attachChildThread(clean, s)
		}
	}
	for _, tid := range receiverThreads {
		bind(tid)
	}
	for tid := range agentsStates {
		bind(tid)
	}
	bind(agentThreadID)
}

func collectCollabThreadIDs(item codexItemEntry, parentTID string) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(raw string) {
		clean := strings.TrimSpace(raw)
		if clean == "" || clean == parentTID {
			return
		}
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	for _, tid := range item.ReceiverThreads {
		add(tid)
	}
	if len(item.AgentsStates) > 0 {
		keys := make([]string, 0, len(item.AgentsStates))
		for tid := range item.AgentsStates {
			keys = append(keys, tid)
		}
		sort.Strings(keys)
		for _, tid := range keys {
			add(tid)
		}
	}
	add(item.AgentThreadID)
	return out
}

func (s *codexSession) scopedEmitterForThread(threadID string) (harness.ScopedEmitter, string) {
	cleanTID := strings.TrimSpace(threadID)
	if cleanTID == "" {
		return s.emitter.WithScope(""), ""
	}
	s.stateMu.Lock()
	parentTID := strings.TrimSpace(s.threadID)
	subID := ""
	if cleanTID != parentTID && len(s.collabThreadToSubID) > 0 {
		subID = s.collabThreadToSubID[cleanTID]
	}
	s.stateMu.Unlock()
	if subID == "" {
		return s.emitter.WithScope(""), ""
	}
	return s.emitter.WithSubagent(subID), subID
}

func (s *codexSession) handleItemStarted(item codexItemEntry) {
	s.handleItemStartedForThread("", item)
}

func (s *codexSession) handleItemStartedForThread(threadID string, item codexItemEntry) {
	s.handleItemStartedForThreadTurn(threadID, "", item)
}

func (s *codexSession) handleItemStartedForThreadTurn(threadID, serverTurnID string, item codexItemEntry) {
	emit, subID := s.scopedEmitterForThread(threadID)
	hostTurnID := s.resolveHostTurnID(serverTurnID)
	switch item.Type {
	case "commandExecution":
		inBytes, _ := json.Marshal(map[string]any{"command": item.Command, "cwd": item.CWD})
		s.recordToolStartScoped(subID, item.ID, "bash", string(inBytes))
		if subID == "" && s.bgAdapter != nil {
			s.bgAdapter.OnCommandStarted(item.ID, item.ProcessID, item.Source, item.Command, item.CWD)
		}
	case "sleep":
		if subID == "" && s.bgAdapter != nil {
			var durMs int64
			if item.DurationMs != nil {
				durMs = *item.DurationMs
			}
			s.bgAdapter.OnSleepStarted(item.ID, durMs)
		}
	case "fileChange":
		inBytes, _ := json.Marshal(map[string]any{"changes": item.Changes})
		s.recordToolStartScoped(subID, item.ID, "file_change", string(inBytes))
	case "mcpToolCall":
		toolName := item.Tool
		if strings.TrimSpace(item.Server) != "" {
			toolName = item.Server + "/" + item.Tool
		}
		inJSON := rawJSONToString(item.Arguments)
		if inJSON == "" {
			inJSON = "{}"
		}
		s.recordToolStartScoped(subID, item.ID, toolName, inJSON)
		s.tryApplyCodexToolPlan(emit, subID, hostTurnID, toolName, item.Arguments, nil)
	case "dynamicToolCall":
		inJSON := rawJSONToString(item.Arguments)
		if inJSON == "" {
			inJSON = "{}"
		}
		s.recordToolStartScoped(subID, item.ID, item.Tool, inJSON)
		s.tryApplyCodexToolPlan(emit, subID, hostTurnID, item.Tool, item.Arguments, nil)
	case "webSearch":
		inBytes, _ := json.Marshal(map[string]any{"query": item.Query})
		s.recordToolStartScoped(subID, item.ID, "web_search", string(inBytes))
	case "collabAgentToolCall":
		normTool := strings.ToLower(strings.TrimSpace(item.Tool))
		isControl := isCodexCollabControlTool(item.Tool)
		modelID, modelProvider := s.extractCodexSubagentModel(item)
		s.stateMu.Lock()
		if s.collabSubagentIDs == nil {
			s.collabSubagentIDs = make(map[string]string)
		}
		if s.collabSubagentSeen == nil {
			s.collabSubagentSeen = make(map[string]struct{})
		}
		if s.collabThreadToSubID == nil {
			s.collabThreadToSubID = make(map[string]string)
		}
		parentTID := strings.TrimSpace(s.threadID)
		targetThreads := collectCollabThreadIDs(item, parentTID)

		if isControl {
			type controlEmit struct {
				subID       string
				alreadySeen bool
			}
			var toEmit []controlEmit
			for _, tid := range targetThreads {
				resolved := s.collabThreadToSubID[tid]
				if resolved == "" {
					resolved = "codex-thread:" + tid
					s.collabThreadToSubID[tid] = resolved
				}
				if !s.closed && s.conn != nil {
					s.conn.attachChildThread(tid, s)
				}
				_, alreadySeen := s.collabSubagentSeen[resolved]
				if normTool == "send_input" || normTool == "resume_agent" {
					s.collabSubagentSeen[resolved] = struct{}{}
					toEmit = append(toEmit, controlEmit{subID: resolved, alreadySeen: alreadySeen})
				}
			}
			if len(targetThreads) == 1 {
				s.collabSubagentIDs[item.ID] = s.collabThreadToSubID[targetThreads[0]]
			}
			s.stateMu.Unlock()
			// wait / close_agent 在 item/started 阶段绝不新建重复卡、不覆写原标题、不把已终态子代理闪回 running（BUG 0195）。
			if normTool == "wait" || normTool == "close_agent" {
				return
			}
			for _, target := range toEmit {
				subTitle := utility.FirstNonBlank(item.Tool, "Codex Subagent")
				if target.alreadySeen {
					subTitle = ""
				}
				s.emitter.Emit(contracts.CanonicalEvent{
					Kind:                  contracts.CanonicalEventSubagentUpdated,
					SubagentID:            target.subID,
					ParentToolCallID:      item.ID,
					RecognitionTier:       "acp_native",
					SubagentTitle:         subTitle,
					SubagentDescription:   strings.TrimSpace(item.Prompt),
					SubagentModel:         modelID,
					SubagentModelProvider: modelProvider,
					SubagentState:         "running",
				})
			}
			return
		}

		subID := "codex-collab:" + item.ID
		if len(targetThreads) > 0 {
			if existing := s.collabThreadToSubID[targetThreads[0]]; existing != "" {
				subID = existing
			} else {
				subID = "codex-thread:" + targetThreads[0]
			}
		}
		s.collabSubagentSeen[subID] = struct{}{}
		s.collabSubagentIDs[item.ID] = subID
		s.registerCollabThreadsLocked(subID, item.ReceiverThreads, item.AgentsStates, item.AgentThreadID, false)
		s.stateMu.Unlock()
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:                  contracts.CanonicalEventSubagentUpdated,
			SubagentID:            subID,
			ParentToolCallID:      item.ID,
			RecognitionTier:       "acp_native",
			SubagentTitle:         utility.FirstNonBlank(item.Tool, "Codex Subagent"),
			SubagentDescription:   strings.TrimSpace(item.Prompt),
			SubagentModel:         modelID,
			SubagentModelProvider: modelProvider,
			SubagentState:         "running",
		})
	case "subAgentActivity":
		subID := "codex-thread:" + utility.FirstNonBlank(item.AgentThreadID, item.ID)
		s.stateMu.Lock()
		if tid := strings.TrimSpace(item.AgentThreadID); tid != "" {
			if existing := s.collabThreadToSubID[tid]; existing != "" {
				subID = existing
			}
		}
		s.registerCollabThreadsLocked(subID, nil, nil, item.AgentThreadID, false)
		s.stateMu.Unlock()
		modelID, modelProvider := s.extractCodexSubagentModel(item)
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:                  contracts.CanonicalEventSubagentUpdated,
			SubagentID:            subID,
			RecognitionTier:       "acp_native",
			SubagentTitle:         utility.FirstNonBlank(item.AgentPath, item.Kind, "Subagent"),
			SubagentModel:         modelID,
			SubagentModelProvider: modelProvider,
			SubagentState:         "running",
		})
		if detail := utility.FirstNonBlank(strings.TrimSpace(item.Text), strings.TrimSpace(item.Prompt)); detail != "" {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventSubagentMessage,
				ItemID:           "codex-activity-" + item.ID,
				SenderSubagentID: subID,
				TextDelta:        detail,
				IsMessageChunk:   false,
			})
		}
	case "contextCompaction":
		if subID == "" {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventCompactionUpdated,
				CompactionID:     item.ID,
				CompactionStatus: "in_progress",
			})
		}
	}
}

func (s *codexSession) handleItemCompleted(item codexItemEntry) {
	s.handleItemCompletedForThread("", item)
}

func (s *codexSession) handleItemCompletedForThread(threadID string, item codexItemEntry) {
	s.handleItemCompletedForThreadTurn(threadID, "", item)
}

func (s *codexSession) handleItemCompletedForThreadTurn(threadID, serverTurnID string, item codexItemEntry) {
	emit, subID := s.scopedEmitterForThread(threadID)
	hostTurnID := s.resolveHostTurnID(serverTurnID)
	switch item.Type {
	case "plan":
		s.handlePlanItemCompleted(emit, subID, hostTurnID, item)
	case "userMessage":
		if subID == "" {
			s.handleSteerUserMessageCompleted(item)
		}
	case "agentMessage":
		if strings.TrimSpace(item.Text) != "" {
			emit.EmitFinalTextIfEmpty(item.ID, item.Text)
		}
	case "commandExecution":
		isErr := item.Status == "failed" || (item.ExitCode != nil && *item.ExitCode != 0)
		s.recordToolEndScoped(subID, item.ID, "bash", item.AggregatedOut, isErr, item.DurationMs)
		if subID == "" && s.bgAdapter != nil {
			var exitCode *int32
			if item.ExitCode != nil {
				ec := int32(*item.ExitCode)
				exitCode = &ec
			}
			s.bgAdapter.OnCommandCompleted(item.ID, item.ProcessID, item.Source, item.Status, exitCode, item.AggregatedOut)
		}
	case "sleep":
		if subID == "" && s.bgAdapter != nil {
			s.bgAdapter.OnSleepCompleted(item.ID, item.Status)
		}
	case "fileChange":
		isErr := item.Status == "failed" || item.Status == "declined"
		outBytes, _ := json.Marshal(item.Changes)
		s.recordToolEndScoped(subID, item.ID, "file_change", string(outBytes), isErr, nil)
	case "mcpToolCall":
		toolName := item.Tool
		if strings.TrimSpace(item.Server) != "" {
			toolName = item.Server + "/" + item.Tool
		}
		isErr := item.Status == "failed" || len(item.Error) > 0
		outStr := rawJSONToString(item.Result)
		if isErr && len(item.Error) > 0 {
			outStr = rawJSONToString(item.Error)
		}
		s.recordToolEndScoped(subID, item.ID, toolName, outStr, isErr, item.DurationMs)
		if !isErr {
			s.tryApplyCodexToolPlan(emit, subID, hostTurnID, toolName, item.Arguments, item.Result)
		}
	case "dynamicToolCall":
		isErr := item.Status == "failed" || (item.Success != nil && !*item.Success)
		s.recordToolEndScoped(subID, item.ID, item.Tool, rawJSONToString(item.ContentItems), isErr, item.DurationMs)
		if !isErr {
			s.tryApplyCodexToolPlan(emit, subID, hostTurnID, item.Tool, item.Arguments, item.ContentItems)
		}
	case "webSearch":
		s.recordToolEndScoped(subID, item.ID, "web_search", item.Query, false, nil)
	case "collabAgentToolCall":
		normTool := strings.ToLower(strings.TrimSpace(item.Tool))
		isControl := isCodexCollabControlTool(item.Tool)
		modelID, modelProvider := s.extractCodexSubagentModel(item)
		s.stateMu.Lock()
		mappedSubID := s.collabSubagentIDs[item.ID]
		delete(s.collabSubagentIDs, item.ID)
		parentTID := strings.TrimSpace(s.threadID)
		targetThreads := collectCollabThreadIDs(item, parentTID)
		if isControl && len(targetThreads) > 0 {
			if s.collabThreadToSubID == nil {
				s.collabThreadToSubID = make(map[string]string)
			}
			type threadTarget struct {
				tid   string
				subID string
			}
			targets := make([]threadTarget, 0, len(targetThreads))
			for _, tid := range targetThreads {
				resolved := s.collabThreadToSubID[tid]
				if resolved == "" {
					if len(targetThreads) == 1 && mappedSubID != "" {
						resolved = mappedSubID
					} else {
						resolved = "codex-thread:" + tid
					}
					s.collabThreadToSubID[tid] = resolved
				}
				if !s.closed && s.conn != nil {
					s.conn.attachChildThread(tid, s)
				}
				targets = append(targets, threadTarget{tid: tid, subID: resolved})
			}
			s.stateMu.Unlock()

			itemStatus := strings.ToLower(strings.TrimSpace(item.Status))
			for _, tgt := range targets {
				st, hasSt := item.AgentsStates[tgt.tid]
				if hasSt {
					if msg := strings.TrimSpace(st.Message); msg != "" {
						s.emitter.Emit(contracts.CanonicalEvent{
							Kind:             contracts.CanonicalEventSubagentMessage,
							ItemID:           "codex-collab-msg-" + item.ID + "-" + tgt.tid,
							SenderSubagentID: tgt.subID,
							TextDelta:        msg,
							IsMessageChunk:   false,
						})
					}
				}
				var (
					subState   string
					idleReason string
				)
				switch {
				case normTool == "close_agent" && itemStatus != "failed" && itemStatus != "declined":
					subState, idleReason = "cancelled", "cancelled"
				case hasSt && strings.TrimSpace(st.Status) != "":
					subState, idleReason = resolveCodexSingleAgentState(st.Status)
				case normTool == "wait" && itemStatus != "failed" && itemStatus != "declined" && itemStatus != "cancelled" && itemStatus != "canceled":
					// wait 返回但该子线程无状态更新（例如仅超时返回）时，绝不把运行中子代理误结为 idle。
					continue
				default:
					subState, idleReason = resolveCodexCollabCompletedState(item)
				}
				s.emitter.Emit(contracts.CanonicalEvent{
					Kind:                  contracts.CanonicalEventSubagentUpdated,
					SubagentID:            tgt.subID,
					ParentToolCallID:      item.ID,
					RecognitionTier:       "acp_native",
					SubagentModel:         modelID,
					SubagentModelProvider: modelProvider,
					SubagentState:         subState,
					SubagentIdleReason:    idleReason,
				})
			}
			return
		}

		collabSubID := mappedSubID
		if collabSubID == "" {
			collabSubID = "codex-collab:" + item.ID
			if len(targetThreads) > 0 {
				if existing := s.collabThreadToSubID[targetThreads[0]]; existing != "" {
					collabSubID = existing
				} else {
					collabSubID = "codex-thread:" + targetThreads[0]
				}
			}
		}
		if s.collabSubagentSeen == nil {
			s.collabSubagentSeen = make(map[string]struct{})
		}
		s.collabSubagentSeen[collabSubID] = struct{}{}
		s.registerCollabThreadsLocked(collabSubID, item.ReceiverThreads, item.AgentsStates, item.AgentThreadID, false)
		s.stateMu.Unlock()
		if len(item.AgentsStates) > 0 {
			keys := make([]string, 0, len(item.AgentsStates))
			for tid := range item.AgentsStates {
				keys = append(keys, tid)
			}
			sort.Strings(keys)
			for _, tid := range keys {
				if msg := strings.TrimSpace(item.AgentsStates[tid].Message); msg != "" {
					s.emitter.Emit(contracts.CanonicalEvent{
						Kind:             contracts.CanonicalEventSubagentMessage,
						ItemID:           "codex-collab-msg-" + item.ID + "-" + tid,
						SenderSubagentID: collabSubID,
						TextDelta:        msg,
						IsMessageChunk:   false,
					})
				}
			}
		}
		subState, idleReason := resolveCodexCollabCompletedState(item)
		s.emitter.Emit(contracts.CanonicalEvent{
			Kind:                  contracts.CanonicalEventSubagentUpdated,
			SubagentID:            collabSubID,
			ParentToolCallID:      item.ID,
			RecognitionTier:       "acp_native",
			SubagentModel:         modelID,
			SubagentModelProvider: modelProvider,
			SubagentState:         subState,
			SubagentIdleReason:    idleReason,
		})
	case "contextCompaction":
		if subID == "" {
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:             contracts.CanonicalEventCompactionUpdated,
				CompactionID:     item.ID,
				CompactionStatus: "completed",
				ContextWindow: &contracts.ContextWindowSnapshot{
					Compacted: true,
				},
			})
		}
	}
}

func (s *codexSession) extractCodexSubagentModel(item codexItemEntry) (string, string) {
	rawModel := strings.TrimSpace(item.Model)
	if rawModel == "" && len(item.Arguments) > 0 {
		if obj := decodeJSONObject(string(item.Arguments)); len(obj) > 0 {
			rawModel = readJSONStringField(obj, "model", "Model", "model_id", "modelId")
		}
	}
	modelID := runtimesnapshot.NormalizeSubagentModel(rawModel)
	if modelID == "" {
		return "", ""
	}
	s.stateMu.Lock()
	nativeCfg := s.nativeConfig
	s.stateMu.Unlock()
	provider := ""
	if nativeCfg != nil {
		provider = strings.TrimSpace(nativeCfg.ResolveModelProvider(modelID))
	}
	return modelID, provider
}

func resolveCodexSingleAgentState(rawStatus string) (state string, idleReason string) {
	agentStatus := strings.ToLower(strings.TrimSpace(rawStatus))
	switch agentStatus {
	case "running", "pending_init", "in_progress":
		return "running", ""
	case "errored", "failed", "declined":
		return "failed", agentStatus
	case "cancelled", "canceled", "closed", "interrupted":
		return "cancelled", agentStatus
	default:
		return "idle", utility.FirstNonBlank(rawStatus, "completed")
	}
}

func resolveCodexCollabCompletedState(item codexItemEntry) (state string, idleReason string) {
	itemStatus := strings.ToLower(strings.TrimSpace(item.Status))
	if itemStatus == "failed" || itemStatus == "declined" {
		return "failed", itemStatus
	}
	if itemStatus == "cancelled" || itemStatus == "canceled" {
		return "cancelled", "cancelled"
	}
	for _, st := range item.AgentsStates {
		agentStatus := strings.ToLower(strings.TrimSpace(st.Status))
		if agentStatus == "running" || agentStatus == "pending_init" || agentStatus == "in_progress" {
			return "running", ""
		}
		if agentStatus == "errored" || agentStatus == "failed" {
			return "failed", agentStatus
		}
	}
	return "idle", utility.FirstNonBlank(item.Status, "completed")
}

func (s *codexSession) recordToolStart(id, name, inputJSON string) {
	s.recordToolStartScoped("", id, name, inputJSON)
}

func (s *codexSession) recordToolStartScoped(subID, id, name, inputJSON string) {
	slot := contracts.ToolCallSlotKey(subID, id)
	s.stateMu.Lock()
	if s.toolNames == nil {
		s.toolNames = make(map[string]string)
	}
	if s.toolStartTimes == nil {
		s.toolStartTimes = make(map[string]time.Time)
	}
	s.toolNames[slot] = name
	if subID == "" {
		s.toolNames[id] = name
	}
	s.toolStartTimes[slot] = time.Now()
	s.stateMu.Unlock()
	if subID != "" {
		s.emitter.WithSubagent(subID).EmitToolStart(id, name, inputJSON)
		return
	}
	s.emitter.EmitToolStart(id, name, inputJSON)
}

func (s *codexSession) recordToolEnd(id, fallbackName, output string, isErr bool, durPtr *int64) {
	s.recordToolEndScoped("", id, fallbackName, output, isErr, durPtr)
}

func (s *codexSession) recordToolEndScoped(subID, id, fallbackName, output string, isErr bool, durPtr *int64) {
	slot := contracts.ToolCallSlotKey(subID, id)
	s.stateMu.Lock()
	name := s.toolNames[slot]
	startedAt := s.toolStartTimes[slot]
	if name == "" && subID == "" {
		name = s.toolNames[id]
	}
	if startedAt.IsZero() && subID == "" {
		startedAt = s.toolStartTimes[id]
	}
	delete(s.toolNames, slot)
	delete(s.toolStartTimes, slot)
	if subID == "" {
		delete(s.toolNames, id)
		delete(s.toolStartTimes, id)
	}
	s.stateMu.Unlock()
	if name == "" {
		name = fallbackName
	}
	var durMs int64
	if durPtr != nil && *durPtr > 0 {
		durMs = *durPtr
	} else if !startedAt.IsZero() {
		durMs = time.Since(startedAt).Milliseconds()
	}
	if subID != "" {
		s.emitter.WithSubagent(subID).EmitToolEnd(id, name, output, isErr, durMs)
		return
	}
	s.emitter.EmitToolEnd(id, name, output, isErr, durMs)
}

func (s *codexSession) handleTokenUsageUpdated(p codexThreadTokenUsageNotif) {
	reqTID := strings.TrimSpace(p.ThreadID)
	last := p.TokenUsage.Last
	total := p.TokenUsage.Total

	s.stateMu.Lock()
	if reqTID != "" && reqTID != s.threadID {
		s.stateMu.Unlock()
		return
	}
	var delta contracts.UsageTotals
	if !s.hasLastTotalUsage {
		delta = breakdownToUsageTotals(total)
	} else {
		delta = diffBreakdownToUsageTotals(total, s.lastTotalUsage)
	}
	s.lastTotalUsage = total
	s.hasLastTotalUsage = true
	s.stateMu.Unlock()

	var cw *contracts.ContextWindowSnapshot
	// OpenAI Responses API / codex-rs 的 inputTokens 已包含 cachedInputTokens；
	// 当满足包含式不变式时锚定 last.TotalTokens 并剥离非缓存输入，防止 90% 缓存命中场景下上下文虚高近一倍（design/0095）。
	if isCodexInclusiveBreakdown(last) {
		cw = &contracts.ContextWindowSnapshot{
			UsedTokens:       last.TotalTokens,
			InputTokens:      last.InputTokens - last.CachedInputTokens,
			OutputTokens:     last.OutputTokens,
			ThoughtTokens:    last.ReasoningOutputTokens,
			CacheReadTokens:  last.CachedInputTokens,
			CacheWriteTokens: last.CacheWriteInputTokens,
		}
	} else {
		cw = &contracts.ContextWindowSnapshot{
			UsedTokens:       last.InputTokens + last.OutputTokens + last.CachedInputTokens + last.CacheWriteInputTokens,
			InputTokens:      last.InputTokens,
			OutputTokens:     last.OutputTokens,
			ThoughtTokens:    last.ReasoningOutputTokens,
			CacheReadTokens:  last.CachedInputTokens,
			CacheWriteTokens: last.CacheWriteInputTokens,
		}
		if cw.UsedTokens == 0 && last.TotalTokens > 0 {
			cw.UsedTokens = last.TotalTokens
		}
	}
	if p.TokenUsage.ModelContextWindow != nil {
		cw.MaxTokens = *p.TokenUsage.ModelContextWindow
	}

	s.emitter.Emit(contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventUsageUpdated,
		Usage:         &delta,
		ContextWindow: cw,
	})
}

func isCodexCollabControlTool(tool string) bool {
	switch strings.ToLower(strings.TrimSpace(tool)) {
	case "wait", "wait_agent", "send_input", "close_agent", "resume_agent":
		return true
	default:
		return false
	}
}

func (s *codexSession) handleTurnCompleted(p codexTurnNotification) {
	turnID := strings.TrimSpace(p.Turn.ID)
	childTID := strings.TrimSpace(p.ThreadID)
	s.stateMu.Lock()
	if childTID != "" && childTID != s.threadID {
		childSubID := s.collabThreadToSubID[childTID]
		s.stateMu.Unlock()
		if childSubID != "" {
			subState := "idle"
			idleReason := "completed"
			switch strings.ToLower(strings.TrimSpace(p.Turn.Status)) {
			case "interrupted", "cancelled", "canceled":
				subState = "cancelled"
				idleReason = "cancelled"
			case "failed", "error":
				subState = "failed"
				idleReason = "error"
			}
			s.emitter.Emit(contracts.CanonicalEvent{
				Kind:               contracts.CanonicalEventSubagentUpdated,
				SubagentID:         childSubID,
				RecognitionTier:    "acp_native",
				SubagentState:      subState,
				SubagentIdleReason: idleReason,
			})
		}
		return
	}
	if s.activeTurnID == "" || turnID == "" ||
		(s.serverTurnID != "" && s.serverTurnID != turnID) || (s.serverTurnID == "" && turnID == s.lastCompletedTurnID) {
		s.stateMu.Unlock()
		return
	}
	prevHostTurn := s.activeTurnID
	s.activeTurnID = ""
	s.serverTurnID = ""
	s.interruptedTurn = false
	s.pendingSteers = nil
	if turnID != "" {
		s.lastServerTurnID = turnID
		s.lastHostTurnID = prevHostTurn
		if s.serverTurnToHost == nil {
			s.serverTurnToHost = make(map[string]string)
		}
		s.serverTurnToHost[turnID] = prevHostTurn
		if p.Turn.Status != "failed" {
			s.lastCompletedTurnID = turnID
		}
	}
	s.stateMu.Unlock()

	status := corev1.TurnStatus_TURN_STATUS_COMPLETED
	errMsg := ""
	switch strings.ToLower(strings.TrimSpace(p.Turn.Status)) {
	case "interrupted":
		status = corev1.TurnStatus_TURN_STATUS_ABORTED
	case "failed":
		status = corev1.TurnStatus_TURN_STATUS_FAILED
		if p.Turn.Error != nil {
			errMsg = utility.FirstNonBlank(p.Turn.Error.Message, p.Turn.Error.AdditionalDetails)
		}
		if errMsg == "" {
			errMsg = "codex turn failed"
		}
	}
	s.emitter.EmitSettled(status, errMsg)
}

func (s *codexSession) handleSteerUserMessageCompleted(item codexItemEntry) {
	clientID := strings.TrimSpace(item.ClientID)
	msgText := strings.TrimSpace(extractCodexUserMessageText(item))

	s.stateMu.Lock()
	if s.interruptedTurn || s.activeTurnID == "" || len(s.pendingSteers) == 0 {
		s.stateMu.Unlock()
		return
	}
	matchIdx := -1
	if clientID != "" {
		for i, p := range s.pendingSteers {
			if p.deliveryID != "" && p.deliveryID == clientID {
				matchIdx = i
				break
			}
		}
	}
	if matchIdx < 0 && msgText != "" {
		for i, p := range s.pendingSteers {
			if p.text == msgText {
				matchIdx = i
				break
			}
		}
	}
	if matchIdx < 0 {
		s.stateMu.Unlock()
		return
	}
	matched := s.pendingSteers[matchIdx]
	s.pendingSteers = append(s.pendingSteers[:matchIdx], s.pendingSteers[matchIdx+1:]...)
	activeTurn := s.activeTurnID
	s.stateMu.Unlock()

	text := matched.text
	if text == "" {
		text = msgText
	}
	s.emitter.Emit(contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventSteerConsumed,
		TurnID:    activeTurn,
		ItemID:    matched.deliveryID,
		TextDelta: text,
	})
}

func (s *codexSession) ensurePlanTracker() *plan.Tracker {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.planTracker == nil {
		s.planTracker = plan.NewTracker()
	}
	return s.planTracker
}

func (s *codexSession) resolveHostTurnID(serverTurnID string) string {
	srvTurn := strings.TrimSpace(serverTurnID)
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if srvTurn != "" {
		if mapped := s.serverTurnToHost[srvTurn]; mapped != "" {
			return mapped
		}
	}
	if s.activeTurnID != "" {
		return s.activeTurnID
	}
	if s.lastHostTurnID != "" {
		return s.lastHostTurnID
	}
	return srvTurn
}

func (s *codexSession) handleTurnPlanUpdated(p codexTurnPlanUpdatedNotif) {
	if p.Plan == nil {
		return
	}
	emit, subID := s.scopedEmitterForThread(p.ThreadID)
	turnID := s.resolveHostTurnID(p.TurnID)
	steps := make([]plan.CodexPlanStep, len(p.Plan))
	for i, st := range p.Plan {
		steps[i] = plan.CodexPlanStep{
			Step:   st.Step,
			Status: st.Status,
		}
	}
	snap := plan.NormalizeCodexPlan(subID, turnID, p.Explanation, steps, time.Now().UnixMilli())
	if applied, ok := s.ensurePlanTracker().ApplyReplace(snap); ok {
		emit.EmitPlanUpdated(applied.ToContract())
	}
}

func (s *codexSession) handlePlanDelta(p codexPlanDeltaNotif) {
	itemID := strings.TrimSpace(p.ItemID)
	if itemID == "" || p.Delta == "" {
		return
	}
	emit, subID := s.scopedEmitterForThread(p.ThreadID)
	slot := contracts.ToolCallSlotKey(subID, itemID)

	s.stateMu.Lock()
	if s.planMarkdownBufs == nil {
		s.planMarkdownBufs = make(map[string]*strings.Builder)
	}
	buf := s.planMarkdownBufs[slot]
	if buf == nil {
		buf = &strings.Builder{}
		s.planMarkdownBufs[slot] = buf
	}
	const maxBufBytes = plan.MaxMarkdownRunes * 4
	if buf.Len() < maxBufBytes {
		buf.WriteString(p.Delta)
	}
	accumulated := buf.String()
	s.stateMu.Unlock()

	snap := plan.NormalizeCodexMarkdownPlan(subID, s.resolveHostTurnID(p.TurnID), itemID, "", accumulated, time.Now().UnixMilli())
	if applied, ok := s.ensurePlanTracker().ApplyReplace(snap); ok {
		emit.EmitPlanUpdated(applied.ToContract())
	}
}

func (s *codexSession) handlePlanItemCompleted(emit harness.ScopedEmitter, subID, hostTurnID string, item codexItemEntry) {
	itemID := strings.TrimSpace(item.ID)
	if itemID == "" {
		return
	}
	slot := contracts.ToolCallSlotKey(subID, itemID)
	md := extractCodexPlanMarkdown(item)

	s.stateMu.Lock()
	if buf := s.planMarkdownBufs[slot]; buf != nil {
		if md == "" {
			md = buf.String()
		}
		delete(s.planMarkdownBufs, slot)
	}
	s.stateMu.Unlock()

	if strings.TrimSpace(md) == "" {
		return
	}
	snap := plan.NormalizeCodexMarkdownPlan(subID, hostTurnID, itemID, strings.TrimSpace(item.Title), md, time.Now().UnixMilli())
	if applied, ok := s.ensurePlanTracker().ApplyReplace(snap); ok {
		emit.EmitPlanUpdated(applied.ToContract())
	}
}

func (s *codexSession) tryApplyCodexToolPlan(emit harness.ScopedEmitter, subID, turnID, toolName string, rawInput, rawOutput []byte) {
	snap, ok := plan.ParseToolPlan(subID, turnID, toolName, unwrapJSONRawObject(rawInput), unwrapJSONRawObject(rawOutput), time.Now().UnixMilli())
	if !ok {
		return
	}
	if applied, changed := s.ensurePlanTracker().ApplyReplace(snap); changed {
		emit.EmitPlanUpdated(applied.ToContract())
	}
}

func extractCodexPlanMarkdown(item codexItemEntry) string {
	if item.Text != "" {
		return item.Text
	}
	if len(item.Content) > 0 {
		var s string
		if json.Unmarshal(item.Content, &s) == nil && s != "" {
			return s
		}
		if joined := extractCodexUserMessageText(item); joined != "" {
			return joined
		}
	}
	return ""
}

func unwrapJSONRawObject(raw []byte) []byte {
	trimmed := strings.TrimSpace(string(raw))
	if len(trimmed) < 2 {
		return raw
	}
	if trimmed[0] == '"' {
		var unquoted string
		if json.Unmarshal([]byte(trimmed), &unquoted) == nil {
			return []byte(unquoted)
		}
	}
	return raw
}

func extractCodexUserMessageText(item codexItemEntry) string {
	if len(item.Content) > 0 {
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if json.Unmarshal(item.Content, &parts) == nil && len(parts) > 0 {
			var texts []string
			for _, p := range parts {
				if t := strings.TrimSpace(p.Text); t != "" {
					texts = append(texts, t)
				}
			}
			if len(texts) > 0 {
				return strings.Join(texts, "\n")
			}
		}
	}
	return strings.TrimSpace(item.Text)
}

// ExposesMCPTools 实现 [contracts.ContextInventorySession]，报告当前 Codex 会话是否已挂载 verdor-core MCP 通道。
func (s *codexSession) ExposesMCPTools() bool {
	return s != nil && s.hasMCPBridge
}

// ToolSchemaLoadMode 实现 [contracts.ContextInventorySession]，Codex 默认采用 EAGER 全量 Schema 注入。
func (s *codexSession) ToolSchemaLoadMode() corev1.ToolSchemaLoadMode {
	if !s.ExposesMCPTools() {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED
	}
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
}

func isCodexInclusiveBreakdown(b codexTokenBreakdown) bool {
	return b.TotalTokens > 0 &&
		b.CachedInputTokens <= b.InputTokens &&
		b.InputTokens+b.OutputTokens == b.TotalTokens
}

func breakdownToUsageTotals(b codexTokenBreakdown) contracts.UsageTotals {
	inputTokens := b.InputTokens
	if isCodexInclusiveBreakdown(b) {
		inputTokens = b.InputTokens - b.CachedInputTokens
	}
	return contracts.UsageTotals{
		InputTokens:      inputTokens,
		OutputTokens:     b.OutputTokens,
		CacheReadTokens:  b.CachedInputTokens,
		CacheWriteTokens: b.CacheWriteInputTokens,
		ThoughtTokens:    b.ReasoningOutputTokens,
	}
}

func diffBreakdownToUsageTotals(cur, prev codexTokenBreakdown) contracts.UsageTotals {
	sub := func(a, b uint64) uint64 {
		if a > b {
			return a - b
		}
		return 0
	}
	c := breakdownToUsageTotals(cur)
	p := breakdownToUsageTotals(prev)
	return contracts.UsageTotals{
		InputTokens:      sub(c.InputTokens, p.InputTokens),
		OutputTokens:     sub(c.OutputTokens, p.OutputTokens),
		CacheReadTokens:  sub(c.CacheReadTokens, p.CacheReadTokens),
		CacheWriteTokens: sub(c.CacheWriteTokens, p.CacheWriteTokens),
		ThoughtTokens:    sub(c.ThoughtTokens, p.ThoughtTokens),
	}
}

func buildCodexUserInputAnswers(questions []codexUserInputQuestion, decision contracts.ApprovalDecision) map[string]codexUserInputAnswer {
	out := make(map[string]codexUserInputAnswer, len(questions))
	var parsedAnswers map[string]string
	if trimmed := strings.TrimSpace(decision.UpdatedInputJSON); trimmed != "" {
		var payload struct {
			Answers map[string]any `json:"answers"`
		}
		if json.Unmarshal([]byte(trimmed), &payload) == nil && len(payload.Answers) > 0 {
			parsedAnswers = make(map[string]string, len(payload.Answers))
			for k, v := range payload.Answers {
				switch val := v.(type) {
				case string:
					parsedAnswers[k] = val
				case []any:
					parts := make([]string, 0, len(val))
					for _, elem := range val {
						if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
							parts = append(parts, strings.TrimSpace(s))
						}
					}
					parsedAnswers[k] = strings.Join(parts, ", ")
				}
			}
		}
	}

	for _, q := range questions {
		var ansList []string
		if parsedAnswers != nil {
			trimmedQuestion := strings.TrimSpace(q.Question)
			if rawAns, ok := parsedAnswers[q.ID]; ok && strings.TrimSpace(rawAns) != "" {
				ansList = []string{strings.TrimSpace(rawAns)}
			} else if rawAns, ok := parsedAnswers[q.Question]; ok && strings.TrimSpace(rawAns) != "" {
				ansList = []string{strings.TrimSpace(rawAns)}
			} else if trimmedQuestion != "" && trimmedQuestion != q.Question {
				if rawAns, ok := parsedAnswers[trimmedQuestion]; ok && strings.TrimSpace(rawAns) != "" {
					ansList = []string{strings.TrimSpace(rawAns)}
				}
			}
		}
		if len(ansList) == 0 && strings.TrimSpace(decision.SelectedValue) != "" {
			ansList = []string{strings.TrimSpace(decision.SelectedValue)}
		}
		out[q.ID] = codexUserInputAnswer{Answers: ansList}
	}
	return out
}
