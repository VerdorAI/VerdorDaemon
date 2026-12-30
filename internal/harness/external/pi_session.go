package external

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 私有 Pi 会话状态结构与控制方法
// ==============================

var (
	_ contracts.HarnessSession          = (*piSession)(nil)
	_ contracts.CompactableSession      = (*piSession)(nil)
	_ contracts.PlanSyncableSession     = (*piSession)(nil)
	_ contracts.ContextInventorySession = (*piSession)(nil)
	_ contracts.RuntimeProcessInspector = (*piSession)(nil)
	_ delivery.TurnSteererWithID        = (*piSession)(nil)
	_ delivery.SteerConsumptionReporter = (*piSession)(nil)
)

type piPendingSteer struct {
	turnID     string
	deliveryID string
	text       string
}

type piPendingApproval struct {
	ID               string   // 交互 UI 请求原始 ID，响应时原样回填
	Method           string   // 交互方法类型（confirm、select、input、editor 或桥接审批 input）
	InteractionKind  string   // 结构化交互语义类型（approval、confirm、select、input、editor）
	Options          []string // select 对话框提供的候选项列表
	Placeholder      string   // input/editor 对话框占位提示文本
	Prefill          string   // input/editor 对话框预设文本
	IsBridgeApproval bool     // 是否为 verdor_bridge 发起的工具拦截审批请求（需回写 JSON 回执）
	SupportsRewrite  bool     // 该审批请求是否允许通过 UpdatedInputJSON 原地改写工具参数
}

type piSession struct {
	supervisor *supervisor.ProcessSupervisor // 负责按进程组回收整棵子进程树的监管器
	proc       *supervisor.ManagedProcess    // 受管 `pi` 子进程句柄
	pgid       int                           // 子进程所在的独立操作系统进程组 ID

	stdin  *os.File // 写入 JSONL 命令与 UI 响应的标准输入管道
	stdout *os.File // 读取 JSONL 事件与响应的标准输出管道
	stderr *os.File // 读取子进程诊断输出的标准错误管道

	writeMu     sync.Mutex // 串行化写入 stdin 并保护 stdinClosed 标记
	stdinClosed bool       // 标识标准输入管道是否已关闭

	stderrTail *tailBuffer // 记录最近 stderr 输出的环形诊断缓冲

	eventsMu     sync.RWMutex                  // 保护 eventsClosed 与事件发送路径的并发读写锁
	eventsClosed bool                          // 标识 events 输出通道是否已关闭
	events       chan contracts.CanonicalEvent // 向上层输出规范化事件流的主通道
	stopEmitCh   chan struct{}                 // 关闭事件前广播中止阻塞发送的通道
	stopEmitOnce sync.Once                     // 确保 stopEmitCh 仅关闭一次

	cmdMu       sync.Mutex                    // 保护 pendingCmds 映射的互斥锁
	cmdSeq      atomic.Uint64                 // 递增生成 RPC 请求关联 ID 的原子计数器
	pendingCmds map[string]chan piRPCResponse // 等待响应的在途 RPC 命令路由表

	steerMu                 sync.Mutex                    // 串行化策略同步与 steer，不占用 Actor
	steerMerge              atomic.Bool                   // 宿主策略，零值逐条
	stateMu                 sync.Mutex                    // 保护会话运行态、用量累计与审批表
	locale                  string                        // 会话请求语言偏好（缺省回落默认语言）
	externalSessionID       string                        // Pi 返回的外部会话 ID 或会话文件路径
	sessionFile             string                        // Pi 外部会话持久化 JSONL 文件路径
	modelProvider           string                        // 当前激活的模型提供商 ID
	modelID                 string                        // 当前激活的模型 ID
	contextWindowMax        uint64                        // 当前模型上下文窗口上限（Tokens）
	thinkingLevel           string                        // 当前激活思考深度（off..max）
	availableThinkingLevels []string                      // 当前模型真实支持的思考深度档位列表
	modelThinkingLevels     map[string][]string           // 已探测的按模型粒度思考深度缓存（key 为小写 provider/modelID）
	configReady             bool                          // 初始模型与思考档位探测完成后，才允许推送配置快照
	availableModels         []piModelEntry                // 当前会话可用模型目录快照
	steeringMode            string                        // 当前引导排队策略（one-at-a-time / all）
	followUpMode            string                        // 当前追问排队策略（one-at-a-time / all）
	autoCompactionEnabled   bool                          // 是否开启自动上下文压缩
	permissionMode          string                        // 当前有效权限模式（plan / default / accept-edits / yolo）
	bridgeAttempted         bool                          // 是否尝试注入 verdor_bridge 扩展
	bridgeReady             bool                          // verdor_bridge 扩展是否已回传就绪状态
	bridgeMCPRegistered     bool                          // verdor_bridge 是否成功注册 Verdor MCP Server
	bridgeHasSetActiveTools bool                          // verdor_bridge 是否支持运行中切换活跃工具集
	bridgeError             string                        // 桥接扩展启动期报告的错误摘要
	bridgeReadyOnce         sync.Once                     // 确保 bridgeReadyCh 仅关闭一次
	bridgeReadyCh           chan struct{}                 // 等待 verdor-bridge-ready 握手的通知通道
	rewindWaiter            chan piBridgeRewindResult     // 等待 /verdor-rewind 扩展回执的单飞通道（受 stateMu 保护）
	isoMode                 string                        // 会话生效的隔离模式（verdor_managed / passthrough）
	supportsSkillIsolation  bool                          // 本次会话是否启用了项目/托管 Skill 隔离
	hasFallbackMCP          bool                          // 是否生成了降级态 mcp.json 配置
	exposesMCPTools         bool                          // 当前会话是否真实挂载了 verdor-core MCP 工具通道（design/0095）
	registeredReposSummary  string                        // 温和注入首轮提示的轻量项目库摘要
	summaryInjected         bool                          // 标记项目库摘要是否已随首轮提示注入
	systemPromptInjected    bool                          // 是否已在进程启动期通过 --append-system-prompt 注入上下文
	appendSystemPromptFile  string                        // 启动期创建的临时系统提示文件（Close 时清理）
	activeTurnID            string                        // 当前运行中回合 ID；空闲时为空
	turnSettled             bool                          // 标识当前回合是否已向事件流发送过终态结算
	forkInspecting          bool                          // 标识正在执行内部 Fork 分叉检查（暂缓覆写源会话 externalID/sessionFile）
	abortRequested          bool                          // 标识当前回合曾显式触发过中断请求
	sawAborted              bool                          // 标识事件流中是否收到过中止信号
	lastError               string                        // 记录当前回合收集到的最近错误消息
	closing                 bool                          // 标识会话是否处于主动 Close 收尾流程
	pendingMsgUsage         *contracts.UsageTotals        // 暂存尚未由 message_end/turn_end 确认的消息增量用量
	turnUsage               contracts.UsageTotals         // 当前回合累计的 Token 与费用汇总
	hasTurnUsage            bool                          // 标识 turnUsage 是否记录过有效用量数据
	pendingApprovals        map[string]piPendingApproval  // 等待调用方 ResolveApproval 的交互 UI 请求表
	toolStartTimes          map[string]time.Time          // 记录各工具调用启动时间以补齐执行耗时
	toolPartialOutput       map[string]string             // 追踪无 delta 仅推全量局部输出的工具上次前缀
	streamTextByIdx         map[int]string                // 追踪缺失/补偿文本块的累计前缀（防重叠重复发射）
	streamThinkingByIdx     map[int]string                // 追踪思考块的累计前缀
	toolArgTracker          *harness.ToolArgStreamTracker // 统一工具参数流式追踪器（占位、路径补全与长编辑进度节流）
	queuedSteering          []string                      // 最近一次 queue_update 返回的待投递 steer 列表
	queuedFollowUp          []string                      // 最近一次 queue_update 返回的待投递 followUp 列表
	pendingSteers           []piPendingSteer              // 已发往 Pi 且尚未收到小轮边界 user 消息消费确认的插入记录（BUG 0147）
	cachedCommands          []*corev1.SlashCommandInfo    // 最近一次 get_commands 拉取并过滤后的命令缓存
	bgPromoteAfter          time.Duration                 // 普通同步命令晋升阈值（解析自 bgtrack_promote_after_ms）
	bgClock                 bgtrack.Clock                 // 可选时钟注入（仅单测使用；生产为 nil 回退 RealClock）
	bgTracker               *bgtrack.Tracker              // 外部长耗时终端与扩展后台任务追踪状态机（按需懒初始化，Close 时释放）
	bgAdapter               *bgtrack.PiAdapter            // Pi 工具与 verdor-bg-task 状态槽适配器
	planTracker             *plan.Tracker                 // 多引擎步骤进度薄封装状态机（按需懒初始化，design/0075）
	claudeTasks             *plan.ClaudeTaskTracker       // 兼容 pi-tasks 增量 TaskCreate/TaskUpdate/TaskList 的归约器（design/0075）

	exitMu      sync.Mutex    // 保护 exitErr 写入与读取的互斥锁
	exitErr     error         // mp.Wait() 返回的子进程退出状态错误
	cmdWaitDone chan struct{} // mp.Wait() 完成时关闭的同步通道
	doneCh      chan struct{} // waitLoop 完全收敛并关闭事件通道后关闭的信号通道
	closeOnce   sync.Once     // 确保 Close 幂等执行一次
}

func (s *piSession) processGroupID() int {
	return s.pgid
}

// RuntimeProcessInfo 实现 [contracts.RuntimeProcessInspector]，返回独占 Pi 子进程的 PID 与 PGID（design/0101）。
func (s *piSession) RuntimeProcessInfo() (int, int, bool) {
	if s == nil || s.proc == nil || s.proc.Record.PID <= 0 {
		return 0, 0, false
	}
	s.stateMu.Lock()
	closing := s.closing
	s.stateMu.Unlock()
	if closing {
		return 0, 0, false
	}
	if s.cmdWaitDone != nil {
		select {
		case <-s.cmdWaitDone:
			return 0, 0, false
		default:
		}
	}
	pgid := s.pgid
	if pgid <= 0 {
		pgid = s.proc.Record.PGID
	}
	return s.proc.Record.PID, pgid, true
}

// Kind 实现 [contracts.HarnessSession]，返回 Pi 引擎枚举类型。
func (s *piSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_PI
}

// Capabilities 实现 [contracts.HarnessSession]，按当前运行态扩展与隔离就绪状态返回能力位图。
func (s *piSession) Capabilities() *corev1.HarnessCapabilities {
	s.stateMu.Lock()
	caps := piCapabilitiesForRuntime(s.supportsSkillIsolation, s.bridgeMCPRegistered || s.hasFallbackMCP, s.bridgeReady)
	s.stateMu.Unlock()
	return caps
}

// ExternalSessionID 实现 [contracts.HarnessSession]，线程安全地返回当前 Pi 会话标识。
func (s *piSession) ExternalSessionID() string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.externalSessionID
}

// Events 实现 [contracts.HarnessSession]，返回只读规范事件流通道。
func (s *piSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

// ExposesMCPTools 实现 [contracts.ContextInventorySession]，报告当前 Pi 会话是否真实挂载了 verdor-core MCP 工具通道。
func (s *piSession) ExposesMCPTools() bool {
	if s == nil {
		return false
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.exposesMCPTools || s.bridgeMCPRegistered || s.hasFallbackMCP
}

// ToolSchemaLoadMode 实现 [contracts.ContextInventorySession]，Pi 默认以 EAGER 形态加载桥接工具 Schema。
func (s *piSession) ToolSchemaLoadMode() corev1.ToolSchemaLoadMode {
	if !s.ExposesMCPTools() {
		return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED
	}
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_EAGER
}

// UsesChannelASkills 报告当前 Pi 会话是否启用了 verdor_managed 隔离模式下的 `--skill` 通道 A 原生技能加载（design/0095）。
func (s *piSession) UsesChannelASkills() bool {
	if s == nil {
		return false
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.supportsSkillIsolation
}

// SyncPlansState 实现 [contracts.PlanSyncableSession]，在休眠唤醒恢复或原位 Rollback/Redo 后
// 重置并重灌计划状态机，同时将主会话默认步骤清单条目预热至 [plan.ClaudeTaskTracker] 基线（design/0075）。
func (s *piSession) SyncPlansState(plans []*corev1.SessionPlanSnapshot) {
	if s == nil {
		return
	}
	tracker, tasks := s.ensurePlanTrackers()
	tracker.SyncFromProto(plans)
	tasks.Reset()
	if snap, ok := tracker.Snapshot("", plan.DefaultPlanID); ok && snap.Kind == plan.KindChecklist && len(snap.Entries) > 0 {
		tasks.Seed("", snap.Entries)
	}
}

// StartTurn 实现 [contracts.HarnessSession]，按需同步模型后向 Pi RPC 进程提交新一轮 Prompt。
func (s *piSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(input.Prompt) == "" && len(input.Attachments) == 0 {
		return contracts.TurnHandle{}, fmt.Errorf("%w: prompt or attachments is required", contracts.ErrInvalidArgument)
	}
	if s.isDone() {
		return contracts.TurnHandle{}, errors.New("pi session is closed")
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	// 仅当请求显式指定且与会话当前模型不同步时才下发 set_model 指令。
	targetProvider, targetModelID := s.resolveTargetModel(input.ModelProvider, input.ModelID)
	s.stateMu.Lock()
	needModelSwitch := targetProvider != "" && targetModelID != "" &&
		(!strings.EqualFold(targetProvider, s.modelProvider) || !strings.EqualFold(targetModelID, s.modelID))
	s.stateMu.Unlock()

	if needModelSwitch {
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:     "set_model",
			Provider: targetProvider,
			ModelID:  targetModelID,
		})
		if err != nil {
			return contracts.TurnHandle{}, fmt.Errorf("pi set_model: %w", err)
		}
		if !resp.Success {
			return contracts.TurnHandle{}, fmt.Errorf("pi set_model rejected: %s", resp.Error)
		}
		s.applySelectedModelResponse(resp.Data, targetProvider, targetModelID)
	}

	s.stateMu.Lock()
	if s.activeTurnID != "" {
		s.stateMu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: another turn is already active", contracts.ErrPreconditionFailed)
	}
	s.activeTurnID = turnID
	s.turnSettled = false
	s.abortRequested = false
	s.sawAborted = false
	s.lastError = ""
	s.pendingMsgUsage = nil
	var reposSummary string
	if s.registeredReposSummary != "" && !s.summaryInjected && !s.systemPromptInjected {
		reposSummary = s.registeredReposSummary
		s.summaryInjected = true
	}
	s.turnUsage = contracts.UsageTotals{}
	s.hasTurnUsage = false
	s.resetTurnStreamStateLocked()
	s.stateMu.Unlock()

	tracker, _ := s.ensurePlanTrackers()
	tracker.BeginTurn(turnID)

	msg := formatPiTurnMessage(input)
	if reposSummary != "" {
		msg = reposSummary + "\n\n" + msg
	}
	images := extractPiTurnImages(input)
	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "prompt",
		Message: msg,
		Images:  images,
	})
	if err != nil {
		s.stateMu.Lock()
		if s.activeTurnID == turnID {
			s.turnSettled = true
			s.activeTurnID = ""
		}
		s.stateMu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("pi prompt: %w", err)
	}
	if !resp.Success {
		errMsg := resp.Error
		if errMsg == "" {
			errMsg = "prompt rejected by pi"
		}
		s.stateMu.Lock()
		if s.activeTurnID == turnID {
			s.turnSettled = true
			s.activeTurnID = ""
		}
		s.stateMu.Unlock()
		return contracts.TurnHandle{}, errors.New(errMsg)
	}

	var promptData struct {
		Disposition string `json:"disposition"`
	}
	if len(resp.Data) > 0 {
		_ = json.Unmarshal(resp.Data, &promptData)
	}
	if promptData.Disposition == "handled" {
		// 扩展命令或输入处理器已同步消费该提示词，后续不会再发出 agent_settled，直接在此完成结算。
		s.settleTurn(turnID, corev1.TurnStatus_TURN_STATUS_COMPLETED, "")
	}

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: s.ExternalSessionID(),
	}, nil
}

// ReportsSteerConsumption 表明 Pi 会在当前小轮全部工具完成后、下一次模型调用前
// 发射 role="user" 的 message_end 作为插入消费边界证据（BUG 0147）。
func (*piSession) ReportsSteerConsumption() bool { return true }

// SetSteerMerge 只记录宿主策略，下一条引导发送前再同步给 Pi。
func (s *piSession) SetSteerMerge(merge bool) {
	s.steerMerge.Store(merge)
}

// Steer 实现 [contracts.HarnessSession]，读取当前活跃回合 ID 并委托 [piSession.SteerTurn] 发送同轮引导。
func (s *piSession) Steer(ctx context.Context, text string) error {
	return s.SteerTurn(ctx, s.currentTurnID(), text)
}

// SteerTurn 仅对指定宿主轮下发引导。Pi RPC 没有独立的远端轮 ID。
func (s *piSession) SteerTurn(ctx context.Context, turnID, text string) error {
	return s.SteerTurnWithID(ctx, turnID, "", text)
}

// SteerTurnWithID 在发往 Pi 前登记投递标识，以便在 message_end(role=user) 精确关联小轮边界消费（BUG 0147）。
func (s *piSession) SteerTurnWithID(ctx context.Context, turnID, deliveryID, text string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return fmt.Errorf("%w: steer text is required", contracts.ErrInvalidArgument)
	}
	if turnID == "" {
		return fmt.Errorf("%w: no active pi turn to steer", contracts.ErrPreconditionFailed)
	}
	s.steerMu.Lock()
	defer s.steerMu.Unlock()
	mode := "one-at-a-time"
	if s.steerMerge.Load() {
		mode = "all"
	}
	s.stateMu.Lock()
	needSync := s.steeringMode != mode
	s.stateMu.Unlock()
	if needSync {
		resp, err := s.sendTurnCommand(ctx, turnID, piRPCRequest{Type: "set_steering_mode", Mode: mode})
		if err != nil {
			return fmt.Errorf("pi set_steering_mode: %w", err)
		}
		if !resp.Success {
			return fmt.Errorf("pi set_steering_mode rejected: %s", resp.Error)
		}
		s.stateMu.Lock()
		s.steeringMode = mode
		s.stateMu.Unlock()
	}

	entry := piPendingSteer{
		turnID:     turnID,
		deliveryID: strings.TrimSpace(deliveryID),
		text:       text,
	}
	s.stateMu.Lock()
	if s.activeTurnID != turnID || s.turnSettled || s.closing || s.abortRequested {
		s.stateMu.Unlock()
		return fmt.Errorf("%w: pi turn no longer active", contracts.ErrPreconditionFailed)
	}
	s.pendingSteers = append(s.pendingSteers, entry)
	s.stateMu.Unlock()

	resp, err := s.sendTurnCommand(ctx, turnID, piRPCRequest{
		Type:    "steer",
		Message: text,
	})
	if err != nil {
		s.removePendingSteer(entry)
		return fmt.Errorf("pi steer: %w", err)
	}
	if !resp.Success {
		s.removePendingSteer(entry)
		return fmt.Errorf("pi steer rejected: %s", resp.Error)
	}
	disp, err := parsePiQueueDisposition("steer", resp.Data)
	if err != nil {
		s.removePendingSteer(entry)
		return err
	}
	if disp == "handled" {
		// 扩展已同步处理该输入，不再进入后续小轮队列；立即弹出并报告消费完成。
		if s.removePendingSteer(entry) {
			s.emit(contracts.CanonicalEvent{
				Kind:      contracts.CanonicalEventSteerConsumed,
				TurnID:    turnID,
				ItemID:    entry.deliveryID,
				TextDelta: entry.text,
			})
		}
	}
	return nil
}

func (s *piSession) removePendingSteer(target piPendingSteer) bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	for i := len(s.pendingSteers) - 1; i >= 0; i-- {
		cur := s.pendingSteers[i]
		if cur.turnID == target.turnID && cur.deliveryID == target.deliveryID && cur.text == target.text {
			s.pendingSteers = append(s.pendingSteers[:i], s.pendingSteers[i+1:]...)
			return true
		}
	}
	return false
}

func parsePiQueueDisposition(command string, data json.RawMessage) (string, error) {
	var result struct {
		Disposition string `json:"disposition"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return "", fmt.Errorf("pi %s disposition: %w", command, err)
	}
	switch result.Disposition {
	case "handled", "queued": // 扩展已处理或仅入队；均不代表整轮结算。
		return result.Disposition, nil
	default:
		return "", fmt.Errorf("pi %s: unexpected disposition %q", command, result.Disposition)
	}
}

func checkPiQueueDisposition(command string, data json.RawMessage) error {
	_, err := parsePiQueueDisposition(command, data)
	return err
}

// FollowUp 实现 [contracts.HarnessSession]，向 Pi RPC 进程提交 follow_up 指令并校验队列处置状态。
func (s *piSession) FollowUp(ctx context.Context, text string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(text) == "" {
		return fmt.Errorf("%w: follow_up text is required", contracts.ErrInvalidArgument)
	}
	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "follow_up",
		Message: text,
	})
	if err != nil {
		return fmt.Errorf("pi follow_up: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi follow_up rejected: %s", resp.Error)
	}
	return checkPiQueueDisposition("follow_up", resp.Data)
}

// Interrupt 实现 [contracts.HarnessSession]，向 Pi RPC 进程发送 abort 中断当前活跃回合。
func (s *piSession) Interrupt(ctx context.Context, _ string, _ string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.stateMu.Lock()
	s.abortRequested = true
	s.pendingSteers = nil
	s.stateMu.Unlock()

	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type: "abort",
	})
	if err != nil {
		return fmt.Errorf("pi abort: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi abort rejected: %s", resp.Error)
	}
	return nil
}

// Compact 调用 Pi 原生 `compact` RPC 指令压缩当前上下文窗口，并返回压缩校准后的水位快照。
func (s *piSession) Compact(ctx context.Context, instructions string) (*contracts.ContextWindowSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:               "compact",
		CustomInstructions: strings.TrimSpace(instructions),
	})
	if err != nil {
		return nil, fmt.Errorf("pi compact: %w", err)
	}
	if !resp.Success {
		return nil, fmt.Errorf("pi compact rejected: %s", resp.Error)
	}
	afterTokens := extractPiCompactionAfterTokens(resp.Data)
	maxTokens := s.currentContextWindowMax()
	return &contracts.ContextWindowSnapshot{
		UsedTokens: afterTokens,
		MaxTokens:  maxTokens,
		Compacted:  true,
	}, nil
}

// ResolveApproval 实现 [contracts.HarnessSession]，将宿主审批裁决及可选参数改写回传至 Pi 扩展交互。
func (s *piSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	if strings.TrimSpace(approvalID) == "" {
		return fmt.Errorf("%w: approval_id is required", contracts.ErrInvalidArgument)
	}

	s.stateMu.Lock()
	pending, ok := s.pendingApprovals[approvalID]
	s.stateMu.Unlock()
	if !ok {
		return fmt.Errorf("%w: unknown pi approval %q", contracts.ErrNotFound, approvalID)
	}

	updatedRaw := strings.TrimSpace(decision.UpdatedInputJSON)
	if updatedRaw != "" {
		if !pending.IsBridgeApproval || !pending.SupportsRewrite {
			return fmt.Errorf("%w: pi does not support approval input rewrite for %s prompt", contracts.ErrUnsupported, pending.Method)
		}
		if err := contracts.ValidateJSONObject(updatedRaw); err != nil {
			return err
		}
	}

	s.stateMu.Lock()
	pending, ok = s.pendingApprovals[approvalID]
	if ok {
		delete(s.pendingApprovals, approvalID)
	}
	s.stateMu.Unlock()
	if !ok {
		return fmt.Errorf("%w: unknown pi approval %q", contracts.ErrNotFound, approvalID)
	}

	allowAlways := decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS
	allow := allowAlways || decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW

	reply := piExtensionUIResponse{
		Type: "extension_ui_response",
		ID:   pending.ID,
	}

	if pending.IsBridgeApproval {
		receipt := piBridgeApprovalReceipt{
			Decision: "deny",
			Reason:   strings.TrimSpace(decision.Reason),
		}
		if allowAlways {
			receipt.Decision = "allow_always"
		} else if allow {
			receipt.Decision = "allow"
		}
		if allow && updatedRaw != "" {
			receipt.UpdatedInput = json.RawMessage(updatedRaw)
		}
		encoded, err := json.Marshal(receipt)
		if err != nil {
			return fmt.Errorf("marshal pi bridge approval receipt: %w", err)
		}
		reply.Value = string(encoded)
	} else {
		switch pending.Method {
		case "confirm":
			reply.Confirmed = &allow
		case "select":
			if allow {
				val := strings.TrimSpace(decision.SelectedValue)
				if val == "" {
					val = strings.TrimSpace(decision.Reason)
				}
				if val == "" {
					val = pickPiAllowOption(pending.Options)
				}
				reply.Value = val
			} else {
				reply.Cancelled = true
			}
		case "input", "editor":
			if allow {
				val := strings.TrimSpace(decision.SelectedValue)
				if val == "" {
					val = strings.TrimSpace(decision.Reason)
				}
				if val == "" {
					val = pending.Prefill
				}
				reply.Value = val
			} else {
				reply.Cancelled = true
			}
		default:
			if allow {
				reply.Confirmed = &allow
			} else {
				reply.Cancelled = true
			}
		}
	}

	if err := s.writeJSONLine(reply); err != nil {
		return fmt.Errorf("pi extension_ui_response: %w", err)
	}
	return nil
}

func pickPiAllowOption(options []string) string {
	for _, opt := range options {
		low := strings.ToLower(strings.TrimSpace(opt))
		if strings.Contains(low, "allow") || strings.Contains(low, "yes") ||
			strings.Contains(low, "approve") || strings.Contains(low, "confirm") ||
			strings.Contains(low, "ok") {
			return opt
		}
	}
	if len(options) > 0 {
		return options[0]
	}
	return "Allow"
}

// Close 先关闭标准输入以引导 Pi 优雅退出，在短暂宽限后通过清理整个隔离进程组（-pgid）
// 彻底回收主进程及其可能派生的全部孙进程，确保零进程泄漏。
func (s *piSession) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	var closeErr error
	var promptFile string
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closing = true
		promptFile = s.appendSystemPromptFile
		s.appendSystemPromptFile = ""
		tracker := s.bgTracker
		s.stateMu.Unlock()
		if tracker != nil {
			tracker.Close()
		}
		s.signalBridgeReady()

		// 关闭 stdin 触发 Pi 的有序关机逻辑。
		s.writeMu.Lock()
		if !s.stdinClosed && s.stdin != nil {
			s.stdinClosed = true
			_ = s.stdin.Close()
		}
		s.writeMu.Unlock()

		// 短暂等待主进程自然退出后再清扫整棵进程组树。
		grace := piGracefulCloseTimeout
		if dl, ok := ctx.Deadline(); ok {
			if rem := time.Until(dl); rem > 0 && rem < grace {
				grace = rem
			}
		}
		timer := time.NewTimer(grace)
		select {
		case <-s.cmdWaitDone:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()

		// 即使主进程已退出，也始终清扫整个进程组 (-pgid)，确保工具派生的孙进程无一残留。
		if s.supervisor != nil && s.pgid > 0 {
			if err := s.supervisor.KillGroup(s.pgid); err != nil {
				closeErr = err
			}
		} else if s.proc != nil {
			if err := s.proc.Kill(); err != nil {
				closeErr = err
			}
		}

		// 确保后台流读取协程与 waitLoop 彻底退出并关闭事件通道。
		select {
		case <-s.doneCh:
		case <-ctx.Done():
			_ = s.stdout.Close()
			_ = s.stderr.Close()
			<-s.doneCh
		}
	})

	if promptFile != "" {
		_ = os.Remove(promptFile)
	}
	return closeErr
}

func (s *piSession) isDone() bool {
	select {
	case <-s.doneCh:
		return true
	default:
		return false
	}
}

func (s *piSession) isBridgeReady() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.bridgeReady
}

func (s *piSession) currentContextWindowMax() uint64 {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.contextWindowMax
}

func (s *piSession) signalBridgeReady() {
	s.bridgeReadyOnce.Do(func() {
		if s.bridgeReadyCh != nil {
			close(s.bridgeReadyCh)
		}
	})
}

func (s *piSession) resetTurnStreamStateLocked() {
	clear(s.streamTextByIdx)
	clear(s.streamThinkingByIdx)
	s.pendingSteers = nil
	if s.toolArgTracker != nil {
		s.toolArgTracker.Reset()
	}
}

func (s *piSession) ensureBgAdapter() *bgtrack.PiAdapter {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.closing {
		return nil
	}
	if s.bgAdapter != nil {
		return s.bgAdapter
	}
	if s.bgTracker == nil {
		sessionID, workspaceRoot, allowedRoots := s.collectPiBgTrackContextLocked()
		s.bgTracker = bgtrack.NewTracker(bgtrack.TrackerOptions{
			SessionID:       sessionID,
			WorkspaceRoot:   workspaceRoot,
			SourceEngine:    "pi",
			PromoteAfter:    s.bgPromoteAfter,
			Clock:           s.bgClock,
			AllowedLogRoots: allowedRoots,
			OnTaskUpdated:   s.emitBackgroundTaskUpdated,
			OnLogChunk:      s.emitBackgroundTaskLogChunk,
			OnTimelineEvent: s.emitBackgroundTaskEvent,
		})
	}
	s.bgAdapter = bgtrack.NewPiAdapter(s.bgTracker)
	return s.bgAdapter
}

func (s *piSession) collectPiBgTrackContextLocked() (sessionID, workspaceRoot string, allowedRoots []string) {
	seen := make(map[string]struct{})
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
		allowedRoots = append(allowedRoots, clean)
	}

	addRoot(os.TempDir())
	if s.proc != nil {
		sessionID = strings.TrimSpace(s.proc.Record.SessionID)
		if s.proc.Cmd != nil {
			workspaceRoot = strings.TrimSpace(s.proc.Cmd.Dir)
			addRoot(workspaceRoot)
			for _, kv := range s.proc.Cmd.Env {
				key, val, ok := strings.Cut(kv, "=")
				if !ok {
					continue
				}
				switch key {
				case "VERDOR_SANDBOX_ALLOWED_PATHS":
					for _, seg := range filepath.SplitList(val) {
						addRoot(seg)
					}
				case "PI_CODING_AGENT_DIR":
					addRoot(val)
				}
			}
		}
	}
	return sessionID, workspaceRoot, allowedRoots
}

func (s *piSession) emitBackgroundTaskUpdated(task *corev1.BackgroundTaskSummary) {
	if task == nil {
		return
	}
	cloned, ok := proto.Clone(task).(*corev1.BackgroundTaskSummary)
	if !ok || cloned == nil {
		return
	}
	s.emit(contracts.CanonicalEvent{
		Kind:           contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: cloned,
	})
}

func (s *piSession) emitBackgroundTaskLogChunk(taskID string, chunk []byte) {
	trimmedID := strings.TrimSpace(taskID)
	if trimmedID == "" || len(chunk) == 0 {
		return
	}
	s.emit(contracts.CanonicalEvent{
		Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
		BackgroundTaskID:       trimmedID,
		BackgroundTaskLogChunk: bytes.Clone(chunk),
	})
}

func (s *piSession) emitBackgroundTaskEvent(taskID string, ev *corev1.TaskTimelineEvent) {
	trimmedID := strings.TrimSpace(taskID)
	if trimmedID == "" || ev == nil {
		return
	}
	cloned, ok := proto.Clone(ev).(*corev1.TaskTimelineEvent)
	if !ok || cloned == nil {
		return
	}
	s.emit(contracts.CanonicalEvent{
		Kind:                contracts.CanonicalEventBackgroundTaskEvent,
		BackgroundTaskID:    trimmedID,
		BackgroundTaskEvent: cloned,
	})
}

func (s *piSession) ensurePlanTrackers() (*plan.Tracker, *plan.ClaudeTaskTracker) {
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

func (s *piSession) emitPlanUpdated(snap *contracts.PlanSnapshot) {
	if snap == nil {
		return
	}
	cloned := snap.Clone()
	turnID := cloned.TurnID
	if turnID == "" {
		turnID = s.currentTurnID()
		cloned.TurnID = turnID
	}
	s.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventPlanUpdated,
		TurnID:          turnID,
		SubagentID:      cloned.SubagentID,
		Plan:            cloned,
		TimestampUnixMs: cloned.UpdatedUnixMs,
	})
}
