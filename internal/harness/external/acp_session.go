package external

import (
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

// ==============================
// 私有契约断言与会话状态结构
// ==============================

var (
	_ contracts.HarnessSession       = (*acpSession)(nil)
	_ contracts.ConfigOptionsSession = (*acpSession)(nil)
)

type trackedToolCall struct {
	Name      string    // 工具显示名或内部工具标识
	InputJSON string    // 已上报的工具入参 JSON（含由 Locations 补齐的路径信息）
	StartedAt time.Time // 工具调用开始时间，用于补齐完成耗时
}

type pendingApproval struct {
	ch       chan contracts.ApprovalDecision // 接收用户审批裁决的带缓冲通道
	cancelCh chan struct{}                   // 会话关闭或回合中断时解除等待的取消通道
}

type acpSession struct {
	kind              corev1.HarnessKind          // 所属执行引擎类型（ACP 或复用的 Antigravity）
	workspaceRoot     string                      // 规范化后的工作区沙箱根目录绝对路径
	effectiveCWD      string                      // 子进程运行目录绝对路径（虚拟项目下固定为 p/<hash>/）
	allowedPaths      []string                    // 文件读写沙盒放行根路径集合（含 effectiveCWD、活跃挂载目标与 GitCommonDir）
	externalSessionID string                      // 代理侧返回的会话 ID（受 mu 保护）
	caps                   *corev1.HarnessCapabilities // 协议握手后确认的能力位图
	supportsClose          bool                        // 代理是否在能力协商中声明支持 session/close
	autoApprovePermissions bool                        // 启动时是否开启 YOLO 全自动免审批模式
	restartOnModeSwitch    bool                        // 切入/切出 YOLO 或不可热切权限模式时是否要求通过安全边界重启同会话生效

	proc      *supervisor.ManagedProcess // 受监管的子进程组句柄
	stdinW    *os.File                   // 写入子进程标准输入的管道文件句柄
	stdoutR   *os.File                   // 读取子进程标准输出的管道文件句柄
	stderrBuf *tailBuffer                // 采集子进程标准错误输出的尾部环形缓冲
	conn      *acp.ClientSideConnection  // 基于 stdio 的 ACP 客户端双向连接

	events chan contracts.CanonicalEvent // 向上层输出规范化事件的通道

	mu                  sync.Mutex                       // 保护活跃回合、工具追踪、审批表、配置项快照、上下文水位、待注入系统提示与关闭状态标记
	activeTurn          *activeTurnState                 // 当前正在执行的活跃回合状态；空闲时为 nil
	lastContextWindow   *contracts.ContextWindowSnapshot // 最近一次由代理上报的真实上下文窗口占用快照
	pendingSystemPrompt string                           // 代理不支持 SessionCapabilities.SystemPrompt 时，留待首轮前导注入的系统指令
	configOptions    []*corev1.SessionConfigOption // 会话握手及运行中最新水合的动态配置项列表
	availableModes   []acp.SessionMode             // 握手阶段 ACP 返回的可用模式集合
	currentMode      string                        // 当前 ACP 会话模式标识
	toolCalls        map[string]*trackedToolCall   // 按工具调用 ID 追踪中的工具元数据
	pendingApprovals map[string]*pendingApproval // 等待用户裁决的阻塞权限请求映射表
	closing          bool                        // 标记 Close 已被调用并进入收尾阶段
	closed           bool                        // 标记会话已完全关闭且不再接受发送事件
	exitErr          error                       // 子进程 Wait 返回的退出错误
	exited           bool                        // 标记子进程已退出

	closedCh     chan struct{} // Close 启动时立即关闭的全局停机广播通道
	eventsClosed chan struct{} // events 通道关闭后同步解除阻塞发送的信号通道
	procWaitDone chan struct{} // 进程退出且 proc.Wait() 完成后关闭的通道
	watchDone    chan struct{} // watchProcess 协程完全退出后关闭的通道
	closeOnce    sync.Once     // 确保 Close 幂等执行一次的同步原语
}

// ==============================
// 私有会话生命周期与回合调度方法
// ==============================

func (s *acpSession) Kind() corev1.HarnessKind {
	return s.kind
}

func (s *acpSession) Capabilities() *corev1.HarnessCapabilities {
	if s.caps == nil {
		return &corev1.HarnessCapabilities{}
	}
	return proto.Clone(s.caps).(*corev1.HarnessCapabilities)
}

func (s *acpSession) ExternalSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.externalSessionID
}

func (s *acpSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.mu.Lock()
	defer s.mu.Unlock()
	return contracts.CloneSessionConfigOptions(s.configOptions)
}

func (s *acpSession) hasAvailableMode(mode string) bool {
	trimmed := strings.TrimSpace(mode)
	if trimmed == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.availableModes {
		if strings.EqualFold(string(m.Id), trimmed) {
			return true
		}
	}
	return false
}

func (s *acpSession) setConfigOptions(raw []acp.SessionConfigOption) []*corev1.SessionConfigOption {
	converted := acpConfigOptionsToProto(raw)
	s.mu.Lock()
	// 仅在代理原样提供了 mode 配置项时补充 YOLO 候选值（不改变 configOptions 长度）；
	// 或在代理未提供 mode 配置项但处于 YOLO 启动态时保留当前权限状态。
	hasModeOpt := false
	for _, opt := range converted {
		if opt != nil && contracts.IsPermissionModeOption(opt, opt.GetId()) {
			hasModeOpt = true
			break
		}
	}
	if hasModeOpt {
		preferred := ""
		if s.autoApprovePermissions {
			preferred = contracts.DefaultYOLOModeValue
		}
		converted = contracts.EnsureYOLOPermissionModeOption(converted, preferred)
	}
	s.configOptions = converted
	cloned := contracts.CloneSessionConfigOptions(s.configOptions)
	s.mu.Unlock()
	return cloned
}

// applyCurrentModeUpdate 在收到 ACP CurrentModeUpdate 推送时静默同步本地模式快照与 configOptions，
// 不向外发射裸英文 system_notice 日志，仅当权限配置项当前值实质变更时返回更新后的配置列表。
func (s *acpSession) applyCurrentModeUpdate(rawModeID string) ([]*corev1.SessionConfigOption, bool) {
	trimmed := strings.TrimSpace(rawModeID)
	if trimmed == "" {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.currentMode = trimmed
	if s.autoApprovePermissions {
		return nil, false
	}
	changed := false
	for _, opt := range s.configOptions {
		if opt == nil || !contracts.IsPermissionModeOption(opt, opt.GetId()) {
			continue
		}
		if opt.GetCurrentValue() != trimmed && (len(opt.GetChoices()) == 0 || hasConfigChoiceValue(opt.GetChoices(), trimmed)) {
			opt.CurrentValue = trimmed
			changed = true
		}
	}
	if !changed {
		return nil, false
	}
	return contracts.CloneSessionConfigOptions(s.configOptions), true
}

func (s *acpSession) SetConfigOption(ctx context.Context, optionID, value string, boolVal, isBool bool) ([]*corev1.SessionConfigOption, error) {
	trimmedID := strings.TrimSpace(optionID)
	if trimmedID == "" {
		return nil, fmt.Errorf("%w: config option_id is required", contracts.ErrInvalidArgument)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.closing || s.closed || s.exited || s.conn == nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	extID := s.externalSessionID
	var matched *corev1.SessionConfigOption
	for _, opt := range s.configOptions {
		if opt != nil && opt.GetId() == trimmedID {
			matched = opt
			break
		}
	}

	isModeOpt := contracts.IsPermissionModeOption(matched, trimmedID)
	if isModeOpt && !isBool {
		trimmedVal := strings.TrimSpace(value)
		if trimmedVal == "" {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: config option value is required for %q", contracts.ErrInvalidArgument, trimmedID)
		}
		targetYOLO := contracts.IsYOLOPermissionMode(trimmedVal)
		currentlyYOLO := s.autoApprovePermissions
		// 切入或切出 YOLO，或者代理未原生声明该权限项/选项时，交由 SessionActor 走安全边界重启同会话生效。
		if (s.restartOnModeSwitch && (targetYOLO || currentlyYOLO)) || matched == nil ||
			(len(matched.GetChoices()) > 0 && !hasConfigChoiceValue(matched.GetChoices(), trimmedVal)) {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: mode %q requires session restart", contracts.ErrModeSwitchRequiresRestart, trimmedVal)
		}
	}

	if len(s.configOptions) > 0 && matched == nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: config option %q not found in session", contracts.ErrNotFound, trimmedID)
	}

	var req acp.SetSessionConfigOptionRequest
	if matched != nil && matched.GetKind() == "boolean" {
		targetBool := boolVal
		if !isBool {
			parsed, err := parseStrictBool(value)
			if err != nil {
				s.mu.Unlock()
				return nil, fmt.Errorf("%w: invalid boolean value %q for option %q", contracts.ErrInvalidArgument, value, trimmedID)
			}
			targetBool = parsed
		}
		req.Boolean = &acp.SetSessionConfigOptionBoolean{
			Type:      "boolean",
			SessionId: acp.SessionId(extID),
			ConfigId:  acp.SessionConfigId(trimmedID),
			Value:     targetBool,
		}
	} else if isBool && matched == nil {
		req.Boolean = &acp.SetSessionConfigOptionBoolean{
			Type:      "boolean",
			SessionId: acp.SessionId(extID),
			ConfigId:  acp.SessionConfigId(trimmedID),
			Value:     boolVal,
		}
	} else {
		trimmedVal := strings.TrimSpace(value)
		if trimmedVal == "" {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: config option value is required for %q", contracts.ErrInvalidArgument, trimmedID)
		}
		if matched != nil && len(matched.GetChoices()) > 0 && !hasConfigChoiceValue(matched.GetChoices(), trimmedVal) {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: value %q is not valid for config option %q", contracts.ErrInvalidArgument, trimmedVal, trimmedID)
		}
		req.ValueId = &acp.SetSessionConfigOptionValueId{
			SessionId: acp.SessionId(extID),
			ConfigId:  acp.SessionConfigId(trimmedID),
			Value:     acp.SessionConfigValueId(trimmedVal),
		}
	}
	s.mu.Unlock()

	resp, err := s.conn.SetSessionConfigOption(ctx, req)
	if err != nil {
		if isModeOpt {
			return nil, fmt.Errorf("%w: acp session/set_config_option(%s): %v", contracts.ErrModeSwitchRequiresRestart, trimmedID, err)
		}
		return nil, fmt.Errorf("acp session/set_config_option(%s): %w", trimmedID, err)
	}

	if len(resp.ConfigOptions) > 0 {
		return s.setConfigOptions(resp.ConfigOptions), nil
	}

	// 部分兼容代理（或测试替身）可能返回空的 configOptions，此时原地更新对应选项快照。
	s.mu.Lock()
	for _, opt := range s.configOptions {
		if opt == nil || opt.GetId() != trimmedID {
			continue
		}
		if req.Boolean != nil {
			opt.CurrentBool = req.Boolean.Value
		} else if req.ValueId != nil {
			opt.CurrentValue = string(req.ValueId.Value)
		}
	}
	cloned := contracts.CloneSessionConfigOptions(s.configOptions)
	s.mu.Unlock()
	return cloned, nil
}

// PGID 返回隔离的操作系统进程组 ID，供测试验证与运行时诊断使用。
func (s *acpSession) PGID() int {
	if s.proc == nil {
		return 0
	}
	return s.proc.Record.PGID
}

func (s *acpSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

func (s *acpSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if ctx != nil && ctx.Err() != nil {
		return contracts.TurnHandle{}, ctx.Err()
	}

	turnID := strings.TrimSpace(input.TurnID)
	if turnID == "" {
		turnID = "turn_" + uuid.NewString()
	}

	s.mu.Lock()
	if s.closing || s.closed || s.exited {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurn != nil {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: turn %s is already active", contracts.ErrPreconditionFailed, s.activeTurn.id)
	}
	extID := s.externalSessionID
	turnCtx, turnCancel := context.WithCancel(context.Background())
	turn := &activeTurnState{
		id:       turnID,
		cancel:   turnCancel,
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	s.activeTurn = turn
	fallbackSysPrompt := s.pendingSystemPrompt
	s.pendingSystemPrompt = ""
	s.mu.Unlock()

	blocks := buildACPPromptBlocks(input)
	if fallbackSysPrompt != "" {
		preamble := acp.TextBlock("<system_instructions>\n" + fallbackSysPrompt + "\n</system_instructions>")
		blocks = append([]acp.ContentBlock{preamble}, blocks...)
	}

	go s.runTurn(turnCtx, turn, acp.SessionId(extID), blocks)

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: extID,
	}, nil
}

func (s *acpSession) runTurn(
	turnCtx context.Context,
	turn *activeTurnState,
	sessionID acp.SessionId,
	blocks []acp.ContentBlock,
) {
	defer close(turn.done)
	defer turn.cancel()
	defer func() {
		s.mu.Lock()
		if s.activeTurn == turn {
			s.activeTurn = nil
		}
		s.mu.Unlock()
	}()

	resp, err := s.conn.Prompt(turnCtx, acp.PromptRequest{
		SessionId: sessionID,
		Prompt:    blocks,
	})

	var (
		usage  *contracts.UsageTotals
		ctxWin *contracts.ContextWindowSnapshot
	)
	s.mu.Lock()
	sawRealtimeCW := turn.sawContextWindowUpdate
	toolSteps := turn.toolCallCount
	lastCW := s.lastContextWindow.Clone()
	s.mu.Unlock()

	if resp.Usage != nil {
		usage = acpUsageToTotals(resp.Usage)
		ctxWin = deriveACPContextWindow(usage, lastCW, sawRealtimeCW, toolSteps)
		if ctxWin != nil {
			s.mu.Lock()
			s.lastContextWindow = ctxWin.Clone()
			s.mu.Unlock()
		}
		s.emit(contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventUsageUpdated,
			TurnID:          turn.id,
			Usage:           usage,
			ContextWindow:   ctxWin,
			TimestampUnixMs: time.Now().UnixMilli(),
		})
	} else if lastCW != nil {
		ctxWin = lastCW
	}

	s.mu.Lock()
	interrupted := turn.interrupted
	exited := s.exited
	exitErr := s.exitErr
	s.mu.Unlock()

	status := corev1.TurnStatus_TURN_STATUS_COMPLETED
	errMsg := ""

	switch {
	case err != nil:
		if interrupted {
			status = corev1.TurnStatus_TURN_STATUS_ABORTED
		} else {
			status = corev1.TurnStatus_TURN_STATUS_FAILED
			// 若对端断开连接，短暂等待 mp.Wait() 完成，确保 exec.Cmd 将子进程 stderr 完全刷入 stderrBuf 并记录退出错误。
			select {
			case <-s.conn.Done():
				select {
				case <-s.procWaitDone:
				case <-time.After(500 * time.Millisecond):
				}
			default:
			}
			s.mu.Lock()
			exited = s.exited
			exitErr = s.exitErr
			s.mu.Unlock()

			errMsg = err.Error()
			if exitErr != nil {
				errMsg = fmt.Sprintf("%s (exit: %v)", errMsg, exitErr)
			}
			if tail := strings.TrimSpace(s.stderrBuf.String()); tail != "" {
				errMsg = fmt.Sprintf("%s; stderr: %s", errMsg, tail)
			} else if exited && exitErr == nil {
				errMsg = fmt.Sprintf("%s (process exited)", errMsg)
			}
		}
	case resp.StopReason == acp.StopReasonCancelled || interrupted:
		status = corev1.TurnStatus_TURN_STATUS_ABORTED
	}

	s.settleTurn(turn, status, errMsg, usage, ctxWin)
}

func (s *acpSession) settleTurn(turn *activeTurnState, status corev1.TurnStatus, errMsg string, usage *contracts.UsageTotals, ctxWin *contracts.ContextWindowSnapshot) {
	if turn == nil {
		return
	}
	turn.settledOnce.Do(func() {
		s.emit(contracts.CanonicalEvent{
			Kind:              contracts.CanonicalEventTurnSettled,
			TurnID:            turn.id,
			TurnStatus:        status,
			ErrorMessage:      errMsg,
			Usage:             usage,
			ContextWindow:     ctxWin,
			ExternalSessionID: s.ExternalSessionID(),
			TimestampUnixMs:   time.Now().UnixMilli(),
		})
	})
}

func (s *acpSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

func (s *acpSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

func (s *acpSession) Interrupt(ctx context.Context, turnID string, _ string) error {
	s.mu.Lock()
	turn := s.activeTurn
	extID := s.externalSessionID
	if turn == nil {
		s.mu.Unlock()
		return nil
	}
	if turnID != "" && turn.id != turnID {
		s.mu.Unlock()
		return nil
	}
	if !turn.interrupted {
		turn.interrupted = true
		close(turn.cancelCh)
	}
	s.mu.Unlock()

	// 按 ACP 协议约定，取消回合时立即向所有待裁决的权限请求返回 cancelled。
	s.cancelAllPendingApprovals()

	if ctx == nil {
		ctx = context.Background()
	}
	cancelErr := s.conn.Cancel(ctx, acp.CancelNotification{
		SessionId: acp.SessionId(extID),
	})

	// 兜底超时保护：若 ACP 代理未在宽限窗口内响应 session/cancel，主动取消在途 Prompt 上下文以确保回合以 ABORTED 收敛。
	go func() {
		timer := time.NewTimer(defaultACPInterruptWait)
		defer timer.Stop()
		select {
		case <-turn.done:
		case <-s.closedCh:
		case <-timer.C:
			turn.cancel()
		}
	}()

	return cancelErr
}

func (s *acpSession) ResolveApproval(_ context.Context, approvalID string, decision contracts.ApprovalDecision) error {
	s.mu.Lock()
	pending, ok := s.pendingApprovals[approvalID]
	if ok {
		delete(s.pendingApprovals, approvalID)
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: approval %q not pending", contracts.ErrNotFound, approvalID)
	}
	select {
	case pending.ch <- decision:
	default:
	}
	return nil
}

func (s *acpSession) Close(ctx context.Context) error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		extID := s.externalSessionID
		turn := s.activeTurn
		if turn != nil && !turn.interrupted {
			turn.interrupted = true
			close(turn.cancelCh)
		}
		s.mu.Unlock()

		close(s.closedCh)
		s.cancelAllPendingApprovals()

		// 若代理声明支持 session/close，关闭前尽力发送一次短超时优雅关闭通知。
		if s.supportsClose && extID != "" && s.conn != nil {
			rpcCtx, cancel := context.WithTimeout(context.Background(), defaultACPCloseRPCWait)
			_, _ = s.conn.CloseSession(rpcCtx, acp.CloseSessionRequest{
				SessionId: acp.SessionId(extID),
			})
			cancel()
		}

		if s.stdinW != nil {
			_ = s.stdinW.Close()
		}

		if s.proc != nil {
			if err := s.proc.Kill(); err != nil {
				closeErr = err
			}
		}

		if s.stdoutR != nil {
			_ = s.stdoutR.Close()
		}

		if ctx == nil {
			ctx = context.Background()
		}
		select {
		case <-s.watchDone:
		case <-ctx.Done():
			if closeErr == nil {
				closeErr = ctx.Err()
			}
		case <-time.After(5 * time.Second):
		}
	})
	return closeErr
}

func (s *acpSession) watchProcess() {
	defer close(s.watchDone)

	var waitErr error
	if s.proc != nil {
		waitErr = s.proc.Wait()
	}

	s.mu.Lock()
	s.exited = true
	s.exitErr = waitErr
	closing := s.closing
	turn := s.activeTurn
	s.mu.Unlock()
	close(s.procWaitDone)

	s.cancelAllPendingApprovals()

	if !closing {
		tail := strings.TrimSpace(s.stderrBuf.String())
		exitDesc := "process exited unexpectedly"
		if waitErr != nil {
			exitDesc = fmt.Sprintf("process exited with error: %v", waitErr)
		}
		if tail != "" {
			exitDesc = fmt.Sprintf("%s; stderr: %s", exitDesc, tail)
		}

		if turn != nil {
			if turn.interrupted {
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil, nil)
			} else {
				s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, exitDesc, nil, nil)
			}
		} else if waitErr != nil {
			s.emit(contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventSystemNotice,
				NoticeLevel:     "error",
				NoticeCode:      "process_exited",
				NoticeMessage:   exitDesc,
				TimestampUnixMs: time.Now().UnixMilli(),
			})
		}
	}

	if turn != nil {
		turn.cancel()
		select {
		case <-turn.done:
		case <-time.After(2 * time.Second):
		}
	}

	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	close(s.eventsClosed)
	close(s.events)
}

func (s *acpSession) cancelAllPendingApprovals() {
	s.mu.Lock()
	pending := s.pendingApprovals
	s.pendingApprovals = make(map[string]*pendingApproval)
	s.mu.Unlock()

	for _, p := range pending {
		select {
		case <-p.cancelCh:
		default:
			close(p.cancelCh)
		}
	}
}

func (s *acpSession) emit(ev contracts.CanonicalEvent) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if ev.TurnID == "" && s.activeTurn != nil {
		ev.TurnID = s.activeTurn.id
	}
	if ev.ExternalSessionID == "" {
		ev.ExternalSessionID = s.externalSessionID
	}
	if ev.TimestampUnixMs == 0 {
		ev.TimestampUnixMs = time.Now().UnixMilli()
	}
	s.mu.Unlock()

	select {
	case s.events <- ev:
	case <-s.eventsClosed:
	}
}

func (s *acpSession) currentTurnCancelCh() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeTurn != nil {
		return s.activeTurn.cancelCh
	}
	return nil
}

// deriveACPContextWindow 结合实时 UsageUpdate 水位与轮末 resp.Usage 构造单步上下文窗口快照。
// 当本轮已收到实时 UsageUpdate 时，保留其权威 UsedTokens/MaxTokens，同时补齐输入/输出/思考/缓存命中四维明细；
// 若多步工具调用导致 resp.Usage 累计值高于实时水位，则按实时水位等比缩放分项以消除重复计数。
func deriveACPContextWindow(
	usage *contracts.UsageTotals,
	lastCW *contracts.ContextWindowSnapshot,
	sawRealtimeCW bool,
	toolSteps int,
) *contracts.ContextWindowSnapshot {
	if usage == nil {
		return lastCW.Clone()
	}
	if sawRealtimeCW && lastCW != nil {
		ctxWin := lastCW.Clone()
		if usage.ThoughtTokens > 0 {
			ctxWin.ThoughtTokens = usage.ThoughtTokens
		}
		rawSum := usage.InputTokens + usage.OutputTokens + usage.CacheReadTokens + usage.CacheWriteTokens
		if rawSum > 0 {
			switch {
			case toolSteps == 0 || (ctxWin.UsedTokens > 0 && rawSum <= ctxWin.UsedTokens):
				ctxWin.InputTokens = usage.InputTokens
				ctxWin.OutputTokens = usage.OutputTokens
				ctxWin.CacheReadTokens = usage.CacheReadTokens
				ctxWin.CacheWriteTokens = usage.CacheWriteTokens
				if toolSteps == 0 && ctxWin.UsedTokens == 0 && !ctxWin.Compacted {
					ctxWin.UsedTokens = clampContextTokens(rawSum, ctxWin.MaxTokens)
				}
			case ctxWin.UsedTokens > 0 && rawSum > ctxWin.UsedTokens:
				scale := float64(ctxWin.UsedTokens) / float64(rawSum)
				ctxWin.InputTokens = uint64(math.Round(float64(usage.InputTokens) * scale))
				ctxWin.OutputTokens = uint64(math.Round(float64(usage.OutputTokens) * scale))
				ctxWin.CacheReadTokens = uint64(math.Round(float64(usage.CacheReadTokens) * scale))
				ctxWin.CacheWriteTokens = uint64(math.Round(float64(usage.CacheWriteTokens) * scale))
			case !ctxWin.Compacted:
				steps := uint64(toolSteps + 1)
				ctxWin.InputTokens = usage.InputTokens / steps
				ctxWin.OutputTokens = usage.OutputTokens / steps
				ctxWin.CacheReadTokens = usage.CacheReadTokens / steps
				ctxWin.CacheWriteTokens = usage.CacheWriteTokens / steps
				estUsed := ctxWin.InputTokens + ctxWin.OutputTokens + ctxWin.CacheReadTokens + ctxWin.CacheWriteTokens
				ctxWin.UsedTokens = clampContextTokens(estUsed, ctxWin.MaxTokens)
			}
		}
		return ctxWin
	}
	if toolSteps == 0 {
		ctxWin := contracts.SingleStepContextWindow(*usage)
		if lastCW != nil && lastCW.MaxTokens > 0 {
			ctxWin.MaxTokens = lastCW.MaxTokens
		}
		return ctxWin
	}
	steps := uint64(toolSteps + 1)
	estCacheRead := usage.CacheReadTokens / steps
	estInput := usage.InputTokens / steps
	estOutput := usage.OutputTokens / steps
	estCacheWrite := usage.CacheWriteTokens / steps
	estUsed := estInput + estOutput + estCacheRead + estCacheWrite
	var maxTokens uint64
	if lastCW != nil && lastCW.MaxTokens > 0 {
		maxTokens = lastCW.MaxTokens
		estUsed = clampContextTokens(estUsed, maxTokens)
	}
	return &contracts.ContextWindowSnapshot{
		UsedTokens:       estUsed,
		MaxTokens:        maxTokens,
		InputTokens:      estInput,
		OutputTokens:     estOutput,
		ThoughtTokens:    usage.ThoughtTokens,
		CacheReadTokens:  estCacheRead,
		CacheWriteTokens: estCacheWrite,
	}
}

func clampContextTokens(used, maxTokens uint64) uint64 {
	if maxTokens > 0 && used > maxTokens {
		return maxTokens
	}
	return used
}
