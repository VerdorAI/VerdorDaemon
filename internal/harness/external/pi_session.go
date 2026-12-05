package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 私有 Pi 会话状态结构与控制方法
// ==============================

var (
	_ contracts.HarnessSession     = (*piSession)(nil)
	_ contracts.CompactableSession = (*piSession)(nil)
)

type piPendingApproval struct {
	ID      string   // 交互 UI 请求原始 ID，响应时原样回填
	Method  string   // 交互方法类型（confirm、select、input、editor）
	Options []string // select 对话框提供的候选项列表
	Prefill string   // input/editor 对话框预设文本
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

	stderrTail *piTailBuffer // 记录最近 stderr 输出的环形诊断缓冲

	eventsMu     sync.RWMutex                  // 保护 eventsClosed 与事件发送路径的并发读写锁
	eventsClosed bool                          // 标识 events 输出通道是否已关闭
	events       chan contracts.CanonicalEvent // 向上层输出规范化事件流的主通道
	stopEmitCh   chan struct{}                 // 关闭事件前广播中止阻塞发送的通道
	stopEmitOnce sync.Once                     // 确保 stopEmitCh 仅关闭一次

	cmdMu       sync.Mutex                    // 保护 pendingCmds 映射的互斥锁
	cmdSeq      atomic.Uint64                 // 递增生成 RPC 请求关联 ID 的原子计数器
	pendingCmds map[string]chan piRPCResponse // 等待响应的在途 RPC 命令路由表

	stateMu                sync.Mutex                   // 保护会话运行态、用量累计、审批表与定时器的互斥锁
	externalSessionID      string                       // Pi 返回的外部会话 ID 或会话文件路径
	modelProvider          string                       // 当前激活的模型提供商 ID
	modelID                string                       // 当前激活的模型 ID
	registeredReposSummary string                       // 温和注入首轮提示的轻量项目库摘要
	summaryInjected        bool                         // 标记项目库摘要是否已随首轮提示注入
	activeTurnID           string                       // 当前运行中回合 ID；空闲时为空
	turnSettled       bool                         // 标识当前回合是否已向事件流发送过终态结算
	abortRequested    bool                         // 标识当前回合曾显式触发过中断请求
	sawAborted        bool                         // 标识事件流中是否收到过中止信号
	lastError         string                       // 记录当前回合收集到的最近错误消息
	closing           bool                         // 标识会话是否处于主动 Close 收尾流程
	pendingMsgUsage   *contracts.UsageTotals       // 暂存尚未由 message_end/turn_end 确认的消息增量用量
	turnUsage         contracts.UsageTotals        // 当前回合累计的 Token 与费用汇总
	hasTurnUsage      bool                         // 标识 turnUsage 是否记录过有效用量数据
	agentEndTimer     *time.Timer                  // 兼容旧版 Pi 缺少 agent_settled 时的兜底结算定时器
	pendingApprovals  map[string]piPendingApproval // 等待调用方 ResolveApproval 的交互 UI 请求表
	toolStartTimes    map[string]time.Time         // 记录各工具调用启动时间以补齐执行耗时
	toolPartialOutput map[string]string            // 追踪无 delta 仅推全量局部输出的工具上次前缀

	exitMu      sync.Mutex    // 保护 exitErr 写入与读取的互斥锁
	exitErr     error         // mp.Wait() 返回的子进程退出状态错误
	cmdWaitDone chan struct{} // mp.Wait() 完成时关闭的同步通道
	doneCh      chan struct{} // waitLoop 完全收敛并关闭事件通道后关闭的信号通道
	closeOnce   sync.Once     // 确保 Close 幂等执行一次
}

func (s *piSession) processGroupID() int {
	return s.pgid
}

func (s *piSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_PI
}

func (s *piSession) Capabilities() *corev1.HarnessCapabilities {
	return piCapabilities()
}

func (s *piSession) ExternalSessionID() string {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.externalSessionID
}

func (s *piSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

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
	s.stateMu.Lock()
	needModelSwitch := input.ModelProvider != "" && input.ModelID != "" &&
		(input.ModelProvider != s.modelProvider || input.ModelID != s.modelID)
	s.stateMu.Unlock()

	if needModelSwitch {
		resp, err := s.sendCommand(ctx, piRPCRequest{
			Type:     "set_model",
			Provider: input.ModelProvider,
			ModelID:  input.ModelID,
		})
		if err != nil {
			return contracts.TurnHandle{}, fmt.Errorf("pi set_model: %w", err)
		}
		if !resp.Success {
			return contracts.TurnHandle{}, fmt.Errorf("pi set_model rejected: %s", resp.Error)
		}
		s.stateMu.Lock()
		s.modelProvider = input.ModelProvider
		s.modelID = input.ModelID
		s.stateMu.Unlock()
	}

	s.stateMu.Lock()
	if s.agentEndTimer != nil {
		s.agentEndTimer.Stop()
		s.agentEndTimer = nil
	}
	s.activeTurnID = turnID
	s.turnSettled = false
	s.abortRequested = false
	s.sawAborted = false
	s.lastError = ""
	s.pendingMsgUsage = nil
	var reposSummary string
	if s.registeredReposSummary != "" && !s.summaryInjected {
		reposSummary = s.registeredReposSummary
		s.summaryInjected = true
	}
	s.turnUsage = contracts.UsageTotals{}
	s.hasTurnUsage = false
	s.stateMu.Unlock()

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

func (s *piSession) Steer(ctx context.Context, text string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(text) == "" {
		return fmt.Errorf("%w: steer text is required", contracts.ErrInvalidArgument)
	}
	resp, err := s.sendCommand(ctx, piRPCRequest{
		Type:    "steer",
		Message: text,
	})
	if err != nil {
		return fmt.Errorf("pi steer: %w", err)
	}
	if !resp.Success {
		return fmt.Errorf("pi steer rejected: %s", resp.Error)
	}
	return nil
}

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
	return nil
}

func (s *piSession) Interrupt(ctx context.Context, _ string, _ string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.stateMu.Lock()
	s.abortRequested = true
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
	return &contracts.ContextWindowSnapshot{
		UsedTokens: afterTokens,
		Compacted:  true,
	}, nil
}

func (s *piSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	if strings.TrimSpace(approvalID) == "" {
		return fmt.Errorf("%w: approval_id is required", contracts.ErrInvalidArgument)
	}
	if decision.UpdatedInputJSON != "" {
		return fmt.Errorf("%w: pi does not support approval input rewrite", contracts.ErrUnsupported)
	}

	s.stateMu.Lock()
	pending, ok := s.pendingApprovals[approvalID]
	if ok {
		delete(s.pendingApprovals, approvalID)
	}
	s.stateMu.Unlock()
	if !ok {
		return fmt.Errorf("%w: unknown pi approval %q", contracts.ErrNotFound, approvalID)
	}

	allow := decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW ||
		decision.Kind == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS

	reply := piExtensionUIResponse{
		Type: "extension_ui_response",
		ID:   pending.ID,
	}

	switch pending.Method {
	case "confirm":
		reply.Confirmed = &allow
	case "select":
		if allow {
			reply.Value = pickPiAllowOption(pending.Options)
		} else {
			reply.Cancelled = true
		}
	case "input", "editor":
		if allow {
			val := strings.TrimSpace(decision.Reason)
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
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closing = true
		if s.agentEndTimer != nil {
			s.agentEndTimer.Stop()
			s.agentEndTimer = nil
		}
		s.stateMu.Unlock()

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
