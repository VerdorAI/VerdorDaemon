package bamboo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	bambooagent "github.com/bamboo-services/bamboo-agent/agent"
	"github.com/bamboo-services/bamboo-messages/bamboo"
	"github.com/google/uuid"
)

// ==============================
// 导出 BambooSession 实现
// ==============================

// BambooSession 实现 [contracts.HarnessSession]、[contracts.ConfigOptionsSession]、
// [contracts.CompactableSession]、[contracts.PlanSyncableSession]、
// [contracts.ContextInventorySession] 与 [contracts.HarnessToolInventoryProvider]（依据 design/0067 §3.5、design/0075、design/0095），
// 将进程内 `bamboo-agent` 流式 ReAct 循环桥接为 VerdorDaemon 规范化事件流。
type BambooSession struct {
	cfgMgr                contracts.ConfigManager
	clientBuilder         platformai.ClientBuilder
	platformRunner        *platformai.Runner
	modelCatalog          *modelcatalog.Catalog
	proxyClientFn         func() *http.Client
	proxyMgrFn            func() *netproxy.Manager
	supportsSessionResume bool
	opts                  contracts.OpenSessionOptions
	sessionStore          *bambooagent.MemoryStore
	storeKey              string
	planTracker           *plan.Tracker

	events chan contracts.CanonicalEvent

	mu                sync.Mutex
	locale            string
	providerID        string
	modelID           string
	thoughtLevel      string
	permMode          string
	activeTurnID      string
	activeCancel      context.CancelFunc
	compacting        bool
	compactionSummary string
	lastTurnInventory []contracts.SessionToolInventoryItem // 当轮真实装配工具清单快照（含动态 ComputerTurnTools，design/0095）
	boundary          atomic.Pointer[boundarySteerHook]
	pendingApprovals  map[string]chan contracts.ApprovalDecision
	closed            bool
	wg                sync.WaitGroup
}

// BuiltinPersonaPrompt 是内生 Bamboo 智能助手固有的系统人设提示词（design/0095）。
const BuiltinPersonaPrompt = contracts.BambooBuiltinPersonaPrompt

var (
	_ contracts.ContextInventorySession      = (*BambooSession)(nil)
	_ contracts.SkillToolsExposingSession    = (*BambooSession)(nil)
	_ contracts.HarnessToolInventoryProvider = (*BambooSession)(nil)
)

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
	sess := &BambooSession{
		cfgMgr:           cfgMgr,
		clientBuilder:    clientBuilder,
		opts:             opts,
		sessionStore:     bambooagent.NewMemoryStore(),
		storeKey:         storeKey,
		planTracker:      plan.NewTracker(),
		events:           make(chan contracts.CanonicalEvent, 256),
		providerID:       providerID,
		modelID:          modelID,
		thoughtLevel:     thoughtLevel,
		permMode:         permMode,
		pendingApprovals: make(map[string]chan contracts.ApprovalDecision),
	}
	if opts.Restoring && len(opts.InitialPlans) > 0 {
		sess.SyncPlansState(opts.InitialPlans)
	}
	return sess
}

// Kind 实现 [contracts.HarnessSession]，返回内生引擎类型 HARNESS_KIND_BAMBOO。
func (s *BambooSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_BAMBOO
}

// Capabilities 实现 [contracts.HarnessSession]，返回当前 Bamboo 会话的能力位图。
func (s *BambooSession) Capabilities() *corev1.HarnessCapabilities {
	return bambooCapabilities(s != nil && s.supportsSessionResume)
}

// ExternalSessionID 实现 [contracts.HarnessSession]，返回进程内 MemoryStore 的会话键。
func (s *BambooSession) ExternalSessionID() string {
	return s.storeKey
}

// Events 实现 [contracts.HarnessSession]，返回只读规范事件通道。
func (s *BambooSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

// ExposesMCPTools 实现 [contracts.ContextInventorySession]，内生 Bamboo 以本地进程内桥接方式直接装配技能与领域工具。
func (s *BambooSession) ExposesMCPTools() bool {
	return s != nil && (s.opts.SkillTools != nil || s.opts.ArtifactTools != nil || s.opts.BrowserTools != nil || s.opts.QuickShellTools != nil || s.opts.PluginToolRouter != nil || len(s.opts.PluginTools) > 0)
}

// ExposesSkillTools 实现 [contracts.SkillToolsExposingSession]，仅当实际装配了 SkillTools 时返回 true，
// 避免仅装配 ArtifactTools/BrowserTools/PluginTools 的无技能通道 Bamboo 会话被误放行通道 B 技能提示（design/0095）。
func (s *BambooSession) ExposesSkillTools() bool {
	return s != nil && s.opts.SkillTools != nil
}

// ToolSchemaLoadMode 实现 [contracts.ContextInventorySession]，Bamboo 每轮将全部装配工具以 EAGER 形态发送给模型（design/0095）。
func (s *BambooSession) ToolSchemaLoadMode() corev1.ToolSchemaLoadMode {
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
}

// InspectToolInventory 实现 [contracts.HarnessToolInventoryProvider]，返回当前会话真实装配给模型的只读工具清单快照
// （含当轮是否附带 ComputerTurnTools），供上下文窗口构成计量器精确计算 TOOLS_AND_MCP（design/0095）。
func (s *BambooSession) InspectToolInventory(_ context.Context) []contracts.SessionToolInventoryItem {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	snap := append([]contracts.SessionToolInventoryItem(nil), s.lastTurnInventory...)
	s.mu.Unlock()
	if len(snap) > 0 {
		return snap
	}
	return bambooToolsToInventory(buildSessionToolsWithTracker(s.opts, nil, nil))
}

// ConfigOptions 返回当前会话实时动态配置项列表（模型、思考深度、执行权限模式）。
func (s *BambooSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.mu.Lock()
	loc, prov, mdl, thought, perm := s.locale, s.providerID, s.modelID, s.thoughtLevel, s.permMode
	s.mu.Unlock()

	if s.cfgMgr == nil {
		return nil
	}
	summary, err := s.cfgMgr.ConfigSummary(context.Background())
	if err != nil {
		return nil
	}
	return buildConfigOptionsFromSummary(loc, summary, prov, mdl, thought, perm)
}

// SetConfigOption 热切当前 Bamboo 会话的模型、思考深度或执行权限模式，无需重启会话。
func (s *BambooSession) SetConfigOption(ctx context.Context, optionID, value string, _ bool, _ bool) ([]*corev1.SessionConfigOption, error) {
	optID := strings.TrimSpace(optionID)
	val := strings.TrimSpace(value)

	var selected *platformai.ResolvedModelTarget
	if optID == "model" {
		target, err := resolveTarget(ctx, s.cfgMgr, "", val)
		if err != nil {
			return nil, err
		}
		selected = target
	}
	s.mu.Lock()
	switch optID {
	case "model":
		s.providerID, s.modelID = selected.ProviderID, selected.ModelID
	case "thought_level", "effort", "thinking", "reasoning_effort":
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
	prepared, err := s.PrepareTurn(ctx, input.ModelProvider, input.ModelID)
	if err != nil {
		return contracts.TurnHandle{}, err
	}
	return prepared.Start(ctx, input)
}

// PrepareTurn 冻结本轮目标，显式覆盖不会改变下一轮的会话绑定。
func (s *BambooSession) PrepareTurn(ctx context.Context, provider, model string) (contracts.PreparedTurn, error) {
	if strings.TrimSpace(provider) == "" && strings.TrimSpace(model) == "" {
		s.mu.Lock()
		provider, model = s.providerID, s.modelID
		s.mu.Unlock()
	}
	target, err := resolveTarget(ctx, s.cfgMgr, provider, model)
	if err != nil {
		return contracts.PreparedTurn{}, err
	}
	return contracts.PreparedTurn{
		ModelProvider: target.ProviderID,
		ModelID:       target.ModelID,
		Start: func(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
			input.ModelProvider, input.ModelID = target.ProviderID, target.ModelID
			return s.startTurn(ctx, input, target)
		},
	}, nil
}

func (s *BambooSession) startTurn(ctx context.Context, input contracts.TurnInput, target *platformai.ResolvedModelTarget) (contracts.TurnHandle, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: bamboo session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurnID != "" {
		activeID := s.activeTurnID
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: another turn %q is already running", contracts.ErrPreconditionFailed, activeID)
	}
	if s.compacting {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: bamboo session is compacting context", contracts.ErrPreconditionFailed)
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	thoughtLevel := s.thoughtLevel
	permMode := s.permMode

	turnCtx, cancel := context.WithCancel(context.Background())
	s.activeTurnID = turnID
	s.activeCancel = cancel
	s.boundary.Store(&boundarySteerHook{turnID: turnID})
	s.wg.Add(1)
	s.mu.Unlock()

	s.ensurePlanTracker().BeginTurn(turnID)

	targetCopy := *target
	if targetCopy.HTTPClient == nil && s.proxyClientFn != nil {
		targetCopy.HTTPClient = s.proxyClientFn()
	}
	client, err := s.clientBuilder(targetCopy)
	if err != nil {
		s.clearActiveTurn(turnID, cancel)
		s.wg.Done()
		return contracts.TurnHandle{}, err
	}

	promptText := buildTurnPrompt(input)

	go s.runTurnLoop(turnCtx, cancel, turnID, target, client, promptText, thoughtLevel, permMode, input.ComputerTurnAuth)

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: s.storeKey,
	}, nil
}

// UsesHostTurnQueue 让 Actor 在出队时通过正式提交创建回合及请求模型快照。
func (*BambooSession) UsesHostTurnQueue() bool { return true }

// SetBoundarySteer 无锁标记或撤回当前轮的边界停止请求，不等待模型、工具或审批。
// 每次启动都分配独立标记，旧轮迟到的写入不会污染续发轮。消息由宿主持有。
func (s *BambooSession) SetBoundarySteer(turnID string, pending bool) {
	if h := s.boundary.Load(); h != nil && h.turnID == turnID {
		h.pending.Store(pending)
	}
}

// Steer 明确拒绝同轮插队，不中断当前工作，也不把指令带到下一整轮。
// bamboo-agent v0.0.2 的 HookPreIteration 不提供会话写入口，循环仅处理拒绝动作；
// 在 Chat 层改写请求副本也不能将用户消息写回循环历史（design/0054 §2.2）。
func (s *BambooSession) Steer(context.Context, string) error {
	return fmt.Errorf("%w: bamboo cannot insert user messages into the running turn", contracts.ErrUnsupported)
}

// FollowUp 不在驱动内排队；由主会话在正常结算后通过 [BambooSession.StartTurn] 提交。
func (s *BambooSession) FollowUp(context.Context, string) error {
	return fmt.Errorf("%w: bamboo follow-up must be queued by the host session", contracts.ErrUnsupported)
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

type boundarySteerHook struct {
	turnID  string
	pending atomic.Bool
}

// Event 实现 [bambooagent.Hook]，绑定至每次 ReAct 迭代开始前的 HookPreIteration 钩子点。
func (*boundarySteerHook) Event() bambooagent.HookEvent {
	return bambooagent.HookPreIteration
}

// Execute 实现 [bambooagent.Hook]，在存在待处理边界插队且非首轮迭代时返回 Deny 让出 ReAct 循环。
func (h *boundarySteerHook) Execute(_ context.Context, step bambooagent.HookContext) (*bambooagent.HookResult, error) {
	// 首次请求必须执行。后续迭代开始前，上游已将上一小轮的全部工具结果写入历史。
	// Deny 只让 ReAct 循环正常退出，不取消上下文或触碰正在执行的工具。
	if step.Iteration > 0 && h.pending.Load() {
		return &bambooagent.HookResult{Action: bambooagent.HookActionDeny}, nil
	}
	return nil, nil
}

func (s *BambooSession) runTurnLoop(
	turnCtx context.Context,
	cancel context.CancelFunc,
	turnID string,
	target *platformai.ResolvedModelTarget,
	client bamboo.BambooClient,
	promptText string,
	thoughtLevel string,
	permMode string,
	computerAuth *contracts.ComputerTurnCredential,
) {
	defer s.wg.Done()

	// 先释放活跃轮再通知宿主；事件一旦可见，宿主就可能同步启动下一轮。
	settle := func(status corev1.TurnStatus, message string) {
		s.clearActiveTurn(turnID, cancel)
		s.emitEvent(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          turnID,
			TurnStatus:      status,
			ErrorMessage:    message,
			TimestampUnixMs: time.Now().UnixMilli(),
		})
	}

	// Agent 每次 Chat 都显式传递 Model，不能只设置客户端默认值。
	// WithConfig 整体替换配置，必须先于权限、会话存储等增量选项应用。
	cfg := bambooagent.DefaultConfig()
	cfg.Model = target.ModelID
	agentOpts := []bambooagent.Option{
		bambooagent.WithConfig(cfg),
		bambooagent.WithSystemPrompt(buildSystemPrompt(s.opts)),
		bambooagent.WithSessionStore(s.sessionStore),
		bambooagent.WithHooks(s.boundary.Load()),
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
	toolOpts := s.opts
	if toolOpts.ProposeRepoRename != nil && !s.resolvePlatformRunner().IsFeatureEnabled(turnCtx, platformai.FeatureProjectRename) {
		toolOpts.ProposeRepoRename = nil
	}
	tracker := newToolTrackingBambooClient(client, func(toolCallID, toolName, fullInputJSON string) {
		s.emitEvent(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			TurnID:          turnID,
			ToolCallID:      toolCallID,
			ToolName:        toolName,
			InputJSON:       fullInputJSON,
			TimestampUnixMs: time.Now().UnixMilli(),
		})
	})
	tools := buildSessionToolsWithTracker(toolOpts, tracker, func(snap plan.Snapshot) {
		s.applyPlanUpdate(turnID, snap)
	})
	if cuTools := buildComputerTurnTools(toolOpts, computerAuth, tracker); len(cuTools) > 0 {
		tools = append(tools, cuTools...)
	}
	s.mu.Lock()
	s.lastTurnInventory = bambooToolsToInventory(tools)
	s.mu.Unlock()
	if len(tools) > 0 {
		agentOpts = append(agentOpts, bambooagent.WithTools(tools...))
	}

	ag := bambooagent.NewAgentWithOptions(tracker, agentOpts...)
	// 首轮允许没有历史，其他恢复错误不能静默退化成无上下文的新任务。
	if err := ag.ResumeSession(turnCtx, s.storeKey); err != nil && !errors.Is(err, bambooagent.ErrSessionNotFound) {
		settle(corev1.TurnStatus_TURN_STATUS_FAILED, err.Error())
		return
	}

	evCh, err := ag.Stream(turnCtx, promptText)
	if err != nil {
		status := corev1.TurnStatus_TURN_STATUS_FAILED
		if errors.Is(err, context.Canceled) || turnCtx.Err() != nil {
			status = corev1.TurnStatus_TURN_STATUS_ABORTED
		}
		settle(status, err.Error())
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
				inputJSON := string(ev.ToolCall.Input)
				if strings.TrimSpace(inputJSON) == "" && tracker.ConsumeEnrichedDuplicate(ev.ToolCall.ID) {
					continue
				}
				s.emitEvent(contracts.CanonicalEvent{
					Kind:            contracts.CanonicalEventToolCallStarted,
					TurnID:          turnID,
					ToolCallID:      ev.ToolCall.ID,
					ToolName:        ev.ToolCall.Name,
					InputJSON:       inputJSON,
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
				if cw != nil {
					if maxTokens := s.resolveCurrentModelContextWindow(turnCtx, target.ProviderID, target.ModelID); maxTokens > 0 {
						cw.MaxTokens = maxTokens
					} else if target.Model != nil && target.Model.ContextWindow > 0 {
						cw.MaxTokens = target.Model.ContextWindow
					}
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
		// 边界退出也走正常保存路径，确保宿主收到 COMPLETED 时已可直接续发。
		if err := ag.SaveSession(context.Background()); err != nil {
			settle(corev1.TurnStatus_TURN_STATUS_FAILED, err.Error())
			return
		}
	}

	settle(finalStatus, finalErr)
}

func (s *BambooSession) makePermissionHandler(turnID, permMode string) bambooagent.PermissionHandler {
	return func(ctx context.Context, toolName string, input json.RawMessage) (bambooagent.PermissionResult, error) {
		if toolName == updateStepsToolName {
			return bambooagent.PermissionResult{Behavior: bambooagent.PermissionAllow, Reason: "builtin plan progress tool"}, nil
		}
		unwrapped := nativetool.Unwrap(toolName, string(input))
		if normalizePermMode(permMode) == "plan" {
			if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_NATIVE {
				if nativetool.IsReadOnlyBuiltin(unwrapped.CanonicalName) {
					return bambooagent.PermissionResult{Behavior: bambooagent.PermissionAllow, Reason: "read-only builtin tool allowed in plan mode"}, nil
				}
				return bambooagent.PermissionResult{Behavior: bambooagent.PermissionDeny, Reason: "write builtin tool blocked in plan mode"}, nil
			}
			if unwrapped.Origin == corev1.ToolOrigin_TOOL_ORIGIN_VERDOR_PLUGIN {
				if s.isReadOnlyPluginToolCall(ctx, toolName, string(input)) {
					return bambooagent.PermissionResult{Behavior: bambooagent.PermissionAllow, Reason: "read-only plugin tool allowed in plan mode"}, nil
				}
				return bambooagent.PermissionResult{Behavior: bambooagent.PermissionDeny, Reason: "write plugin tool blocked in plan mode"}, nil
			}
			if unwrapped.ViaVerdorCoreMCP {
				return bambooagent.PermissionResult{Behavior: bambooagent.PermissionDeny, Reason: "managed tool blocked in plan mode"}, nil
			}
		} else if unwrapped.ViaVerdorCoreMCP {
			// 单点权威审批原则（design/0093 §5.1）：非 plan 模式下对 verdor-core 托管工具单次放行，
			// 由执行现场领域专卡统一承担人工审批，消除双重弹窗。
			return bambooagent.PermissionResult{Behavior: bambooagent.PermissionAllow, Reason: "single-point approval delegated to verdor-core"}, nil
		}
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

		s.mu.Lock()
		loc := s.locale
		s.mu.Unlock()
		if cached, ok := i18n.CachedLocaleFromContext(ctx); ok {
			loc = cached
		} else if hdr, ok := i18n.HeaderLocaleFromContext(ctx); ok {
			loc = hdr
		}
		s.emitEvent(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventApprovalRequested,
			TurnID:          turnID,
			ApprovalID:      approvalID,
			ToolName:        toolName,
			InputJSON:       string(input),
			ApprovalReason:  i18n.T(loc, "approval.bamboo_tool", map[string]string{"tool": toolName}),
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

func (s *BambooSession) isReadOnlyPluginToolCall(ctx context.Context, toolName, inputJSON string) bool {
	if s == nil {
		return false
	}
	want := strings.TrimSpace(toolName)
	if want == "" {
		return false
	}
	var matched *contracts.PluginToolSpec
	for i := range s.opts.PluginTools {
		spec := s.opts.PluginTools[i]
		name := strings.TrimSpace(spec.QualifiedName)
		if name == "" {
			name = strings.TrimSpace(spec.ToolName)
		}
		if name == want {
			cp := spec
			matched = &cp
			break
		}
	}
	if matched == nil {
		return false
	}
	if matched.RequiresApproval {
		return false
	}
	if checker, ok := s.opts.PluginRuntime.(contracts.PluginToolApprovalChecker); ok {
		return !checker.ToolRequiresApproval(ctx, s.opts.WorkspaceRoot, want, inputJSON)
	}
	return true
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
		s.boundary.Store(nil)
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
	parts = append(parts, BuiltinPersonaPrompt)
	if strings.TrimSpace(opts.Instruction.Content) != "" {
		parts = append(parts, strings.TrimSpace(opts.Instruction.Content))
	}
	if strings.TrimSpace(opts.RegisteredReposSummary) != "" {
		parts = append(parts, strings.TrimSpace(opts.RegisteredReposSummary))
	}
	// 工具通道门控（design/0095）：仅当真实挂载了 SkillTools 时拼入 SkillsSummary，杜绝无工具会话的幻觉。
	if opts.SkillTools != nil && strings.TrimSpace(opts.SkillsSummary) != "" {
		parts = append(parts, strings.TrimSpace(opts.SkillsSummary))
	}
	return strings.Join(parts, "\n\n")
}

func buildTurnPrompt(input contracts.TurnInput) string {
	var parts []string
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
	inTok := uint64(max(u.InputTokens, 0))
	outTok := uint64(max(u.OutputTokens, 0))
	cacheRead := uint64(max(u.CacheReadInputTokens, 0))
	cacheWrite := uint64(max(u.CacheCreationInputTokens, 0))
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

// SyncPlansState 以当前活跃主线权威计划快照列表重置并重灌 Bamboo 内部计划追踪状态（design/0075）。
func (s *BambooSession) SyncPlansState(plans []*corev1.SessionPlanSnapshot) {
	if s == nil {
		return
	}
	s.ensurePlanTracker().SyncFromProto(plans)
}

func (s *BambooSession) ensurePlanTracker() *plan.Tracker {
	s.mu.Lock()
	if s.planTracker == nil {
		s.planTracker = plan.NewTracker()
	}
	pt := s.planTracker
	s.mu.Unlock()
	return pt
}

func (s *BambooSession) applyPlanUpdate(turnID string, snap plan.Snapshot) {
	if s == nil {
		return
	}
	snap.TurnID = strings.TrimSpace(turnID)
	snap.Source = plan.SourceProtocolNative
	if snap.UpdatedUnixMs == 0 {
		snap.UpdatedUnixMs = time.Now().UnixMilli()
	}
	out, changed := s.ensurePlanTracker().ApplyReplace(snap)
	if !changed {
		return
	}
	contractSnap := out.ToContract()
	if contractSnap == nil {
		return
	}
	s.emitEvent(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventPlanUpdated,
		TurnID:          contractSnap.TurnID,
		SubagentID:      contractSnap.SubagentID,
		Plan:            contractSnap,
		TimestampUnixMs: contractSnap.UpdatedUnixMs,
	})
}

// ==============================
// 私有流装饰器：捕获完整工具入参与真 L0 ToolCallID（design/0093 §工作方式.7）
// ==============================

type trackedPendingToolCall struct {
	id        string
	deltaHash string
	fullHash  string
}

type activeToolUseAcc struct {
	id           string
	name         string
	initialInput string
	deltaBuf     strings.Builder
}

// toolTrackingBambooClient 轻量装饰底层 [bamboo.BambooClient]，在不改动第三方 `bamboo-agent` 源码的前提下：
//   - 在 `EventContentBlockStart` / `DeltaInputJSON` / `EventContentBlockStop` 捕获完整 `(ID, Name, fullInputJSON)`；
//   - 压入按 `(canonicalName, CanonicalArgsHash)` 索引的并发安全 FIFO 队列，供 `nativeBridgeTool` / `computerBridgeTool` 原子弹出真 L0 `ToolCallID`；
//   - 于 `EventContentBlockStop` 补发携带完整 `InputJSON` 的富化 `CanonicalEventToolCallStarted` 事件。
type toolTrackingBambooClient struct {
	inner           bamboo.BambooClient
	onEnrichedStart func(toolCallID, toolName, fullInputJSON string)

	mu            sync.Mutex
	pendingByName map[string][]trackedPendingToolCall
	enrichedIDs   map[string]struct{}
}

func newToolTrackingBambooClient(
	inner bamboo.BambooClient,
	onEnrichedStart func(toolCallID, toolName, fullInputJSON string),
) *toolTrackingBambooClient {
	return &toolTrackingBambooClient{
		inner:           inner,
		onEnrichedStart: onEnrichedStart,
		pendingByName:   make(map[string][]trackedPendingToolCall),
		enrichedIDs:     make(map[string]struct{}),
	}
}

// Chat 实现 [bamboo.BambooClient]，包装底层流式事件以截取完整的 tool_use 块与真实 L0 ToolCallID。
func (c *toolTrackingBambooClient) Chat(
	ctx context.Context,
	messages []bamboo.BambooMessage,
	system string,
	cfg *bamboo.RequestConfig,
) (<-chan bamboo.StreamEvent, error) {
	rawCh, err := c.inner.Chat(ctx, messages, system, cfg)
	if err != nil {
		return nil, err
	}
	out := make(chan bamboo.StreamEvent, 16)
	go func() {
		defer close(out)
		var current *activeToolUseAcc
		for ev := range rawCh {
			switch ev.Type {
			case bamboo.EventContentBlockStart:
				if id, name, initInput, ok := extractToolUseStart(ev.ContentBlock); ok {
					current = &activeToolUseAcc{
						id:           id,
						name:         name,
						initialInput: initInput,
					}
				}
			case bamboo.EventContentBlockDelta:
				if current != nil {
					if partial, ok := extractInputJSONDelta(ev.Delta); ok {
						current.deltaBuf.WriteString(partial)
					}
				}
			case bamboo.EventContentBlockStop:
				if current != nil {
					deltaInput := strings.TrimSpace(current.deltaBuf.String())
					displayInput := deltaInput
					if displayInput == "" {
						displayInput = current.initialInput
					}
					if displayInput == "" {
						displayInput = "{}"
					}
					c.recordCompletedBlock(current.id, current.name, deltaInput, displayInput)
					current = nil
				}
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// Complete 实现 [bamboo.BambooClient]，直接透传非流式补全请求至底层客户端。
func (c *toolTrackingBambooClient) Complete(
	ctx context.Context,
	messages []bamboo.BambooMessage,
	system string,
	cfg *bamboo.RequestConfig,
) (*bamboo.Response, error) {
	return c.inner.Complete(ctx, messages, system, cfg)
}

func (c *toolTrackingBambooClient) recordCompletedBlock(id, name, deltaInput, displayInput string) {
	id = strings.TrimSpace(id)
	name = strings.TrimSpace(name)
	if id == "" || name == "" {
		return
	}
	canonical := canonicalBambooToolName(name, displayInput)
	entry := trackedPendingToolCall{
		id:        id,
		deltaHash: nativetool.CanonicalArgsHash(deltaInput),
		fullHash:  nativetool.CanonicalArgsHash(displayInput),
	}
	c.mu.Lock()
	c.pendingByName[canonical] = append(c.pendingByName[canonical], entry)
	if c.onEnrichedStart != nil {
		c.enrichedIDs[id] = struct{}{}
	}
	cb := c.onEnrichedStart
	c.mu.Unlock()

	if cb != nil {
		cb(id, name, displayInput)
	}
}

// PopToolCallID 按规范工具名与参数规范化哈希从 FIFO 队列原子弹出对应的真 L0 ToolCallID。
func (c *toolTrackingBambooClient) PopToolCallID(toolName, rawArgsJSON string) string {
	if c == nil {
		return ""
	}
	canonical := canonicalBambooToolName(toolName, rawArgsJSON)
	wantHash := nativetool.CanonicalArgsHash(rawArgsJSON)

	c.mu.Lock()
	defer c.mu.Unlock()

	queue := c.pendingByName[canonical]
	if len(queue) == 0 {
		return ""
	}
	for i, item := range queue {
		if item.deltaHash == wantHash || item.fullHash == wantHash {
			c.pendingByName[canonical] = append(queue[:i], queue[i+1:]...)
			return item.id
		}
	}
	// 仅当同名工具当前仅剩 1 条在途记录时允许弱回退弹出，避免并发批次错绑。
	if len(queue) == 1 {
		id := queue[0].id
		delete(c.pendingByName, canonical)
		return id
	}
	return ""
}

// ConsumeEnrichedDuplicate 判断该 toolCallID 是否已通过 BlockStop 发送过完整参数富化帧，
// 用于屏蔽滞后抵达的空参 AgentEventToolCall 重复下发。
func (c *toolTrackingBambooClient) ConsumeEnrichedDuplicate(toolCallID string) bool {
	if c == nil || strings.TrimSpace(toolCallID) == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.enrichedIDs[toolCallID]; ok {
		delete(c.enrichedIDs, toolCallID)
		return true
	}
	return false
}

func canonicalBambooToolName(toolName, rawArgsJSON string) string {
	u := nativetool.Unwrap(toolName, rawArgsJSON)
	if strings.TrimSpace(u.CanonicalName) != "" {
		return strings.ToLower(strings.TrimSpace(u.CanonicalName))
	}
	return strings.ToLower(strings.TrimSpace(toolName))
}

func extractToolUseStart(cb bamboo.ContentBlock) (id, name, initialInput string, ok bool) {
	switch b := cb.(type) {
	case *bamboo.ToolUseBlock:
		if b == nil {
			return "", "", "", false
		}
		return b.ID, b.Name, strings.TrimSpace(string(b.Input)), true
	case bamboo.ToolUseBlock:
		return b.ID, b.Name, strings.TrimSpace(string(b.Input)), true
	default:
		return "", "", "", false
	}
}

func extractInputJSONDelta(delta any) (string, bool) {
	switch d := delta.(type) {
	case *bamboo.StreamDelta:
		if d != nil && d.Type == bamboo.DeltaInputJSON {
			return d.PartialJSON, true
		}
	case bamboo.StreamDelta:
		if d.Type == bamboo.DeltaInputJSON {
			return d.PartialJSON, true
		}
	}
	return "", false
}

var (
	_ contracts.HarnessSession       = (*BambooSession)(nil)
	_ contracts.ConfigOptionsSession = (*BambooSession)(nil)
	_ contracts.CompactableSession   = (*BambooSession)(nil)
	_ contracts.PlanSyncableSession  = (*BambooSession)(nil)
	_ bamboo.BambooClient            = (*toolTrackingBambooClient)(nil)
)
