package bamboo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	bambooagent "github.com/bamboo-services/bamboo-agent/agent"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"github.com/google/uuid"
)

// ==============================
// 导出 BambooSession 实现
// ==============================

// BambooSession 实现 [contracts.HarnessSession] 与 [contracts.ConfigOptionsSession]，
// 将进程内 `bamboo-agent` 流式 ReAct 循环桥接为 VerdorDaemon 规范化事件流。
type BambooSession struct {
	cfgMgr        contracts.ConfigManager
	clientBuilder platformai.ClientBuilder
	opts          contracts.OpenSessionOptions
	sessionStore  *bambooagent.MemoryStore
	storeKey      string

	events chan contracts.CanonicalEvent

	mu               sync.Mutex
	providerID       string
	modelID          string
	thoughtLevel     string
	permMode         string
	activeTurnID     string
	activeCancel     context.CancelFunc
	steerQueue       []string
	followUpQueue    []string
	pendingApprovals map[string]chan contracts.ApprovalDecision
	closed           bool
	wg               sync.WaitGroup
}

func newBambooSession(
	cfgMgr contracts.ConfigManager,
	clientBuilder platformai.ClientBuilder,
	opts contracts.OpenSessionOptions,
	providerID string,
	modelID string,
	thoughtLevel string,
	permMode string,
) *BambooSession {
	storeKey := strings.TrimSpace(opts.SessionID)
	if storeKey == "" {
		storeKey = "bamboo_" + uuid.NewString()
	}
	if clientBuilder == nil {
		clientBuilder = platformai.BuildBambooClient
	}
	return &BambooSession{
		cfgMgr:           cfgMgr,
		clientBuilder:    clientBuilder,
		opts:             opts,
		sessionStore:     bambooagent.NewMemoryStore(),
		storeKey:         storeKey,
		events:           make(chan contracts.CanonicalEvent, 256),
		providerID:       providerID,
		modelID:          modelID,
		thoughtLevel:     thoughtLevel,
		permMode:         permMode,
		pendingApprovals: make(map[string]chan contracts.ApprovalDecision),
	}
}

func (s *BambooSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_BAMBOO
}

func (s *BambooSession) Capabilities() *corev1.HarnessCapabilities {
	return bambooCapabilities()
}

func (s *BambooSession) ExternalSessionID() string {
	return s.storeKey
}

func (s *BambooSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

// ConfigOptions 返回当前会话实时动态配置项列表（模型、思考深度、执行权限模式）。
func (s *BambooSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.mu.Lock()
	prov, mdl, thought, perm := s.providerID, s.modelID, s.thoughtLevel, s.permMode
	s.mu.Unlock()

	if s.cfgMgr == nil {
		return nil
	}
	summary, err := s.cfgMgr.ConfigSummary(context.Background())
	if err != nil {
		return nil
	}
	return buildConfigOptionsFromSummary(summary, prov, mdl, thought, perm)
}

// SetConfigOption 热切当前 Bamboo 会话的模型、思考深度或执行权限模式，无需重启会话。
func (s *BambooSession) SetConfigOption(ctx context.Context, optionID, value string, _ bool, _ bool) ([]*corev1.SessionConfigOption, error) {
	optID := strings.TrimSpace(optionID)
	val := strings.TrimSpace(value)

	s.mu.Lock()
	switch optID {
	case "model":
		if parts := strings.SplitN(val, "::", 2); len(parts) == 2 && strings.TrimSpace(parts[0]) != "" && strings.TrimSpace(parts[1]) != "" {
			s.providerID = strings.TrimSpace(parts[0])
			s.modelID = strings.TrimSpace(parts[1])
		} else if val != "" {
			s.modelID = val
		} else {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: invalid model value %q", contracts.ErrInvalidArgument, value)
		}
	case "thought_level":
		tl := normalizeThoughtLevel(val)
		if tl == "" {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: invalid thought_level %q", contracts.ErrInvalidArgument, value)
		}
		s.thoughtLevel = tl
	case "mode":
		s.permMode = normalizePermMode(val)
	default:
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: unsupported bamboo config option %q", contracts.ErrInvalidArgument, optionID)
	}
	s.mu.Unlock()

	updated := s.ConfigOptions()
	s.emitEvent(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventConfigOptionsUpdated,
		ConfigOptions:   contracts.CloneSessionConfigOptions(updated),
		TimestampUnixMs: time.Now().UnixMilli(),
	})
	return updated, nil
}

// StartTurn 启动一个新的 Bamboo 流式推理回合；实际执行在后台协程异步推流。
func (s *BambooSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: bamboo session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurnID != "" {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: another turn %q is already running", contracts.ErrPreconditionFailed, s.activeTurnID)
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	providerID := strings.TrimSpace(input.ModelProvider)
	modelID := strings.TrimSpace(input.ModelID)
	if providerID == "" && modelID != "" {
		if left, right, ok := strings.Cut(modelID, "::"); ok && strings.TrimSpace(left) != "" && strings.TrimSpace(right) != "" {
			providerID = strings.TrimSpace(left)
			modelID = strings.TrimSpace(right)
		}
	}
	if providerID == "" {
		providerID = s.providerID
	}
	if modelID == "" {
		modelID = s.modelID
	}
	// 如果单轮显式切换了模型，同步更新会话当前绑定模型。
	if providerID != "" && modelID != "" {
		s.providerID = providerID
		s.modelID = modelID
	}
	thoughtLevel := s.thoughtLevel
	permMode := s.permMode

	// 取出积压的 steer 引导语拼接至本轮提示词。
	var pendingSteer []string
	if len(s.steerQueue) > 0 {
		pendingSteer = append(pendingSteer, s.steerQueue...)
		s.steerQueue = nil
	}

	turnCtx, cancel := context.WithCancel(context.Background())
	s.activeTurnID = turnID
	s.activeCancel = cancel
	s.wg.Add(1)
	s.mu.Unlock()

	target, err := platformai.ResolveModelTarget(ctx, s.cfgMgr, providerID, modelID)
	if err != nil {
		s.clearActiveTurn(turnID, cancel)
		s.wg.Done()
		return contracts.TurnHandle{}, fmt.Errorf("%w: %v", contracts.ErrPreconditionFailed, err)
	}

	client, err := s.clientBuilder(*target)
	if err != nil {
		s.clearActiveTurn(turnID, cancel)
		s.wg.Done()
		return contracts.TurnHandle{}, err
	}

	promptText := buildTurnPrompt(input, pendingSteer)

	go s.runTurnLoop(turnCtx, cancel, turnID, target, client, promptText, thoughtLevel, permMode)

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: s.storeKey,
	}, nil
}

// Steer 注入引导指令，在下一轮或队列消费时优先作用于会话方向。
func (s *BambooSession) Steer(_ context.Context, text string) error {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return fmt.Errorf("%w: steer text is empty", contracts.ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("%w: bamboo session is closed", contracts.ErrPreconditionFailed)
	}
	s.steerQueue = append(s.steerQueue, trimmed)
	return nil
}

// FollowUp 将追问文本加入待执行队列，当前回合结算后自动续跑。
func (s *BambooSession) FollowUp(_ context.Context, text string) error {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return fmt.Errorf("%w: follow_up text is empty", contracts.ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("%w: bamboo session is closed", contracts.ErrPreconditionFailed)
	}
	s.followUpQueue = append(s.followUpQueue, trimmed)
	return nil
}

// Interrupt 立即中止正在运行的 Bamboo 回合并解除所有挂起审批阻塞。
func (s *BambooSession) Interrupt(_ context.Context, turnID string, _ string) error {
	s.mu.Lock()
	cancel := s.activeCancel
	if turnID != "" && s.activeTurnID != "" && s.activeTurnID != turnID {
		s.mu.Unlock()
		return nil
	}
	approvals := s.drainPendingApprovalsLocked()
	s.mu.Unlock()

	for _, ch := range approvals {
		select {
		case ch <- contracts.ApprovalDecision{Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY, Reason: "turn interrupted"}:
		default:
		}
	}
	if cancel != nil {
		cancel()
	}
	return nil
}

// ResolveApproval 向挂起的 bamboo-agent PermissionHandler 回传人工审批裁决结果。
func (s *BambooSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	s.mu.Lock()
	ch, ok := s.pendingApprovals[approvalID]
	if ok {
		delete(s.pendingApprovals, approvalID)
	}
	s.mu.Unlock()

	if !ok {
		return fmt.Errorf("%w: approval %q not pending", contracts.ErrNotFound, approvalID)
	}
	select {
	case ch <- decision:
	default:
	}
	return nil
}

// Close 幂等取消活跃回合、等待后台流协程退出并关闭规范事件流通道。
func (s *BambooSession) Close(_ context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	cancel := s.activeCancel
	approvals := s.drainPendingApprovalsLocked()
	s.mu.Unlock()

	for _, ch := range approvals {
		select {
		case ch <- contracts.ApprovalDecision{Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY, Reason: "session closed"}:
		default:
		}
	}
	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
	close(s.events)
	return nil
}

// ==============================
// 私有流式回合执行与审批映射
// ==============================

func (s *BambooSession) runTurnLoop(
	turnCtx context.Context,
	cancel context.CancelFunc,
	turnID string,
	target *platformai.ResolvedModelTarget,
	client bamboo.BambooClient,
	promptText string,
	thoughtLevel string,
	permMode string,
) {
	defer func() {
		s.clearActiveTurn(turnID, cancel)
		s.wg.Done()
	}()

	agentOpts := []bambooagent.Option{
		bambooagent.WithSystemPrompt(buildSystemPrompt(s.opts)),
		bambooagent.WithSessionStore(s.sessionStore),
		bambooagent.WithSessionID(s.storeKey),
		bambooagent.WithPermissionMode(mapPermissionMode(permMode)),
		bambooagent.WithPermissionHandler(s.makePermissionHandler(turnID, permMode)),
	}
	if target.Model != nil && target.Model.MaxTokens > 0 {
		agentOpts = append(agentOpts, bambooagent.WithMaxTokens(int64(target.Model.MaxTokens)))
	}
	if eff := mapThinkingEffort(thoughtLevel); eff != "" {
		agentOpts = append(agentOpts, bambooagent.WithThinkingConfig(eff))
	}
	if tools := buildSessionTools(s.opts); len(tools) > 0 {
		agentOpts = append(agentOpts, bambooagent.WithTools(tools...))
	}

	ag := bambooagent.NewAgentWithOptions(client, agentOpts...)
	// 若内存存储已有上一轮会话历史，自动恢复续接上下文。
	_ = ag.ResumeSession(turnCtx, s.storeKey)

	evCh, err := ag.Stream(turnCtx, promptText)
	if err != nil {
		status := corev1.TurnStatus_TURN_STATUS_FAILED
		if errors.Is(err, context.Canceled) || turnCtx.Err() != nil {
			status = corev1.TurnStatus_TURN_STATUS_ABORTED
		}
		s.emitEvent(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          turnID,
			TurnStatus:      status,
			ErrorMessage:    err.Error(),
			TimestampUnixMs: time.Now().UnixMilli(),
		})
		return
	}

	itemID := "msg_" + uuid.NewString()
	settled := false
	finalStatus := corev1.TurnStatus_TURN_STATUS_COMPLETED
	var finalErr string

	for ev := range evCh {
		nowMs := time.Now().UnixMilli()
		switch ev.Type {
		case bambooagent.AgentEventText:
			if ev.Content != "" {
				s.emitEvent(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventTextDelta,
					TurnID:          turnID,
					ItemID:          itemID,
					TextDelta:       ev.Content,
					TimestampUnixMs: nowMs,
				})
			}
		case bambooagent.AgentEventThinking:
			thinking := ev.Thinking
			if thinking == "" {
				thinking = ev.Content
			}
			if thinking != "" {
				s.emitEvent(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventThinkingDelta,
					TurnID:          turnID,
					ItemID:          itemID,
					ThinkingDelta:   thinking,
					TimestampUnixMs: nowMs,
				})
			}
		case bambooagent.AgentEventToolCall:
			if ev.ToolCall != nil {
				s.emitEvent(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventToolCallStarted,
					TurnID:          turnID,
					ToolCallID:      ev.ToolCall.ID,
					ToolName:        ev.ToolCall.Name,
					InputJSON:       string(ev.ToolCall.Input),
					TimestampUnixMs: nowMs,
				})
			}
		case bambooagent.AgentEventToolResult:
			if ev.ToolCall != nil {
				s.emitEvent(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventToolCallCompleted,
					TurnID:          turnID,
					ToolCallID:      ev.ToolCall.ID,
					ToolName:        ev.ToolCall.Name,
					Output:          ev.ToolCall.Result,
					IsError:         ev.ToolCall.IsError,
					TimestampUnixMs: nowMs,
				})
			}
		case bambooagent.AgentEventUsage:
			if ev.Usage != nil {
				usage := buildUsageTotals(ev.Usage, target.Model)
				cw := contracts.SingleStepContextWindow(*usage)
				if cw != nil && target.Model != nil && target.Model.ContextWindow > 0 {
					cw.MaxTokens = target.Model.ContextWindow
				}
				s.emitEvent(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventUsageUpdated,
					TurnID:          turnID,
					Usage:           usage,
					ContextWindow:   cw,
					TimestampUnixMs: nowMs,
				})
			}
		case bambooagent.AgentEventError:
			if ev.Error != nil {
				finalErr = ev.Error.Error()
			}
			if turnCtx.Err() != nil || errors.Is(ev.Error, context.Canceled) {
				finalStatus = corev1.TurnStatus_TURN_STATUS_ABORTED
			} else {
				finalStatus = corev1.TurnStatus_TURN_STATUS_FAILED
			}
		case bambooagent.AgentEventComplete:
			settled = true
		}
	}

	if turnCtx.Err() != nil && finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED {
		finalStatus = corev1.TurnStatus_TURN_STATUS_ABORTED
	}
	if !settled && finalErr != "" && finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED {
		finalStatus = corev1.TurnStatus_TURN_STATUS_FAILED
	}

	if finalStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED {
		_ = ag.SaveSession(context.Background())
	}

	s.emitEvent(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          turnID,
		TurnStatus:      finalStatus,
		ErrorMessage:    finalErr,
		TimestampUnixMs: time.Now().UnixMilli(),
	})
}

func (s *BambooSession) makePermissionHandler(turnID, permMode string) bambooagent.PermissionHandler {
	return func(ctx context.Context, toolName string, input json.RawMessage) (bambooagent.PermissionResult, error) {
		if permMode == "yolo" {
			return bambooagent.PermissionResult{Behavior: bambooagent.PermissionAllow, Reason: "yolo mode"}, nil
		}
		if permMode == "accept-edits" && (toolName == "list_workspace_dir" || toolName == "read_workspace_file") {
			return bambooagent.PermissionResult{Behavior: bambooagent.PermissionAllow, Reason: "read-only workspace tool"}, nil
		}

		approvalID := "apr_" + uuid.NewString()
		ch := make(chan contracts.ApprovalDecision, 1)

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return bambooagent.PermissionResult{Behavior: bambooagent.PermissionDeny, Reason: "session closed"}, nil
		}
		s.pendingApprovals[approvalID] = ch
		s.mu.Unlock()

		s.emitEvent(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventApprovalRequested,
			TurnID:          turnID,
			ApprovalID:      approvalID,
			ToolName:        toolName,
			InputJSON:       string(input),
			ApprovalReason:  fmt.Sprintf("Bamboo 请求调用工具 %s", toolName),
			TimestampUnixMs: time.Now().UnixMilli(),
		})

		select {
		case dec := <-ch:
			if dec.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW ||
				dec.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
				return bambooagent.PermissionResult{Behavior: bambooagent.PermissionAllow, Reason: dec.Reason}, nil
			}
			reason := strings.TrimSpace(dec.Reason)
			if reason == "" {
				reason = "denied by user"
			}
			return bambooagent.PermissionResult{Behavior: bambooagent.PermissionDeny, Reason: reason}, nil
		case <-ctx.Done():
			s.mu.Lock()
			delete(s.pendingApprovals, approvalID)
			s.mu.Unlock()
			return bambooagent.PermissionResult{Behavior: bambooagent.PermissionDeny, Reason: "turn cancelled"}, ctx.Err()
		}
	}
}

func (s *BambooSession) emitEvent(ev contracts.CanonicalEvent) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	s.events <- ev
}

func (s *BambooSession) clearActiveTurn(turnID string, cancel context.CancelFunc) {
	if cancel != nil {
		cancel()
	}
	s.mu.Lock()
	if s.activeTurnID == turnID {
		s.activeTurnID = ""
		s.activeCancel = nil
	}
	s.mu.Unlock()
}

func (s *BambooSession) drainPendingApprovalsLocked() []chan contracts.ApprovalDecision {
	if len(s.pendingApprovals) == 0 {
		return nil
	}
	out := make([]chan contracts.ApprovalDecision, 0, len(s.pendingApprovals))
	for id, ch := range s.pendingApprovals {
		out = append(out, ch)
		delete(s.pendingApprovals, id)
	}
	return out
}

func buildSystemPrompt(opts contracts.OpenSessionOptions) string {
	var parts []string
	parts = append(parts, "你是幽篁（Verdor）内置的 Bamboo 智能助手，能够协助用户完成问答、代码分析、架构设计与工程开发任务。")
	if strings.TrimSpace(opts.Instruction.Content) != "" {
		parts = append(parts, strings.TrimSpace(opts.Instruction.Content))
	}
	if strings.TrimSpace(opts.RegisteredReposSummary) != "" {
		parts = append(parts, strings.TrimSpace(opts.RegisteredReposSummary))
	}
	return strings.Join(parts, "\n\n")
}

func buildTurnPrompt(input contracts.TurnInput, steerItems []string) string {
	var parts []string
	if len(steerItems) > 0 {
		parts = append(parts, "[补充引导]\n"+strings.Join(steerItems, "\n"))
	}
	if len(input.Mentions) > 0 {
		parts = append(parts, "[关联文件引用]\n"+strings.Join(input.Mentions, "\n"))
	}
	if len(input.Attachments) > 0 {
		var attLines []string
		for _, att := range input.Attachments {
			if strings.TrimSpace(att.LocalPath) != "" {
				attLines = append(attLines, fmt.Sprintf("- %s (%s): %s", att.Name, att.MimeType, att.LocalPath))
			} else {
				attLines = append(attLines, fmt.Sprintf("- %s (%s, %d bytes)", att.Name, att.MimeType, att.SizeBytes))
			}
		}
		parts = append(parts, "[附带文件]\n"+strings.Join(attLines, "\n"))
	}
	if strings.TrimSpace(input.Prompt) != "" {
		parts = append(parts, input.Prompt)
	}
	return strings.Join(parts, "\n\n")
}

func mapPermissionMode(mode string) bambooagent.PermissionMode {
	switch normalizePermMode(mode) {
	case "yolo":
		return bambooagent.PermissionModeBypass
	case "plan":
		return bambooagent.PermissionModePlan
	default:
		return bambooagent.PermissionModeDefault
	}
}

func mapThinkingEffort(level string) string {
	switch normalizeThoughtLevel(level) {
	case "off":
		return "none"
	case "low":
		return "low"
	case "medium":
		return "medium"
	case "high":
		return "high"
	default:
		return ""
	}
}

func buildUsageTotals(u *bamboo.Usage, mdl *contracts.ModelEntryConfig) *contracts.UsageTotals {
	inTok := clampUint64(u.InputTokens)
	outTok := clampUint64(u.OutputTokens)
	cacheRead := clampUint64(u.CacheReadInputTokens)
	cacheWrite := clampUint64(u.CacheCreationInputTokens)
	var cost float64
	if mdl != nil && mdl.Cost != nil {
		cost = (float64(inTok)*mdl.Cost.Input +
			float64(outTok)*mdl.Cost.Output +
			float64(cacheRead)*mdl.Cost.CacheRead +
			float64(cacheWrite)*mdl.Cost.CacheWrite) / 1_000_000.0
	}
	return &contracts.UsageTotals{
		InputTokens:      inTok,
		OutputTokens:     outTok,
		CacheReadTokens:  cacheRead,
		CacheWriteTokens: cacheWrite,
		CostUSD:          cost,
	}
}

func clampUint64(v int64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

var (
	_ contracts.HarnessSession       = (*BambooSession)(nil)
	_ contracts.ConfigOptionsSession = (*BambooSession)(nil)
)
