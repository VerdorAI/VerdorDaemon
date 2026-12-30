package external

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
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
// 私有 Antigravity stream-json 会话状态机
// ==============================

var (
	_ contracts.HarnessSession          = (*antigravityStreamSession)(nil)
	_ contracts.RollbackCapableSession  = (*antigravityStreamSession)(nil)
	_ contracts.PlanSyncableSession     = (*antigravityStreamSession)(nil)
	_ contracts.ContextInventorySession = (*antigravityStreamSession)(nil)
	_ contracts.RuntimeProcessInspector = (*antigravityStreamSession)(nil)
)

type antigravityStreamSession struct {
	sessionID           string                      // 守护进程受管会话 ID
	workspaceRoot       string                      // 会话工作区根目录绝对路径
	effectiveCWD        string                      // 子进程运行目录绝对路径
	allowedLogRoots     []string                    // 允许后台任务实时日志轮询器安全读取的外部日志根目录白名单
	externalSessionID   string                      // 外部对话 ID（由启动参数或协议帧更新）
	pendingSystemPrompt string                      // 温和注入首轮上下文的系统指令与项目库摘要（不含 SkillsSummary，design/0095）
	summaryInjected     bool                        // 标记系统指令与项目库摘要是否已注入（恢复会话时预置 true 防重注）
	caps                   *corev1.HarnessCapabilities // stream-json 模式能力位图
	bgTracker              *bgtrack.Tracker            // 后台异步命令与定时调度归约状态机
	agyAdapter             *bgtrack.AgyAdapter         // Antigravity 工具调用后台任务适配器
	planTracker            *plan.Tracker               // 多槽位执行计划归约状态机（design/0075）

	proc      *supervisor.ManagedProcess // 受管 `agy` 子进程组句柄
	stdinW    *os.File                   // 写入 NDJSON 请求的标准输入管道
	stdoutR   *os.File                   // 读取 NDJSON 响应与事件的标准输出管道
	stderrBuf *tailBuffer                // 采集 stderr 诊断日志的有界尾部缓冲区

	events chan contracts.CanonicalEvent // 规范化事件输出通道

	mu                      sync.Mutex // 保护 activeTurn、externalSessionID、上下文水位与关闭状态标记
	stdinMu                 sync.Mutex // 串行化写入 stdinW 的互斥锁
	boundary                streamBoundary
	activeTurn              *activeTurnState                 // 当前活跃交互回合；空闲时为 nil
	lastContextWindow       *contracts.ContextWindowSnapshot // 最近单步真实上下文窗口占用快照
	metaSubagents           map[string]struct{}              // 已宣告过的 stream-json L2 虚拟子代理 ID（"meta:<parentToolUseId>"）集合
	metaSubagentModels      map[string]string                // stream-json L2 虚拟子代理最近一次已上报的权威模型（用于按 subID 去重）
	agySubagents            *agySubagentTracker              // stream-json 模式下 Antigravity 子代理实时生命周期追踪器（受 mu 保护）
	agySubagentBridge       *agySubagentTranscriptBridge     // stream-json 模式下 Antigravity 子代理 transcript 实时采集桥
	agySubagentPollInterval time.Duration                    // 可选：测试覆盖子代理 transcript 轮询间隔；<=0 采用默认值 250ms
	toolArgTracker          *harness.ToolArgStreamTracker    // 工具参数流式追踪器（首字节占位、路径补全与长编辑进度节流）
	toolStartTimes          map[string]time.Time             // 工具调用真实起始时间表（保留自参数流首个分片开始的耗时）
	toolCallNames           map[string]string                // 工具调用 ID 到工具名的映射表（供省略 tool_name 的 tool_result 归因）
	toolCallInputs          map[string]string                // 工具调用 ID 到原始入参 JSON 的映射表（供 manage_subagents/swarm 收尾归因）
	toolCallOutputs         map[string]string                // 工具调用 ID 最近已见累积输出（用于将 tool_call_update/tool_output 累积帧求差转为增量）
	closing                 bool                             // 标记会话正在执行 Close
	closed                  bool                             // 标记会话已停止并关闭事件发送
	exited                  bool                             // 标记底层子进程已结束运行
	exitErr                 error                            // 子进程 Wait 返回的退出状态错误

	closedCh     chan struct{} // Close 启动时广播关闭的通知通道
	eventsClosed chan struct{} // events 通道关闭后解除阻塞发送的信号通道
	readDone     chan struct{} // readLoop 完全排干标准输出后关闭的通道
	watchDone    chan struct{} // watchProcess 收敛并关闭事件流后的完成通道
	closeOnce    sync.Once     // 确保 Close 仅执行一次
}

// Kind 实现 [contracts.HarnessSession]，返回 Antigravity 引擎枚举类型。
func (s *antigravityStreamSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY
}

// RollbackStrategy 对无原生回退/分叉能力的 stream-json 协议诚实返回不支持策略。
func (s *antigravityStreamSession) RollbackStrategy() contracts.RollbackStrategy {
	return harness.UnsupportedRollbackStrategy{}
}

// ExposesMCPTools 实现 [contracts.ContextInventorySession]，stream-json 模式不挂载 MCP 通道。
func (s *antigravityStreamSession) ExposesMCPTools() bool {
	return false
}

// ToolSchemaLoadMode 实现 [contracts.ContextInventorySession]，无 MCP 工具通道返回 UNSPECIFIED。
func (s *antigravityStreamSession) ToolSchemaLoadMode() corev1.ToolSchemaLoadMode {
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_UNSPECIFIED
}

// Capabilities 实现 [contracts.HarnessSession]，返回当前 Antigravity stream-json 会话的能力位图副本。
func (s *antigravityStreamSession) Capabilities() *corev1.HarnessCapabilities {
	if s.caps == nil {
		return &corev1.HarnessCapabilities{}
	}
	return proto.Clone(s.caps).(*corev1.HarnessCapabilities)
}

// ExternalSessionID 实现 [contracts.HarnessSession]，返回对端 Antigravity 外部会话标识。
func (s *antigravityStreamSession) ExternalSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.externalSessionID
}

// PGID 返回隔离的操作系统进程组 ID，供测试与诊断检查。
func (s *antigravityStreamSession) PGID() int {
	if s.proc == nil {
		return 0
	}
	return s.proc.Record.PGID
}

// RuntimeProcessInfo 实现 [contracts.RuntimeProcessInspector]，返回独占 Antigravity stream-json 子进程的 PID 与 PGID（design/0101）。
func (s *antigravityStreamSession) RuntimeProcessInfo() (int, int, bool) {
	if s == nil || s.proc == nil || s.proc.Record.PID <= 0 {
		return 0, 0, false
	}
	s.mu.Lock()
	dead := s.closed || s.closing || s.exited
	s.mu.Unlock()
	if dead {
		return 0, 0, false
	}
	return s.proc.Record.PID, s.proc.Record.PGID, true
}

// Events 实现 [contracts.HarnessSession]，返回只读规范事件流通道。
func (s *antigravityStreamSession) Events() <-chan contracts.CanonicalEvent {
	return s.events
}

// StartTurn 实现 [contracts.HarnessSession]，向 Antigravity stream-json 子进程写入新一轮用户消息帧。
func (s *antigravityStreamSession) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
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
		return contracts.TurnHandle{}, fmt.Errorf("%w: antigravity stream-json session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurn != nil {
		activeID := s.activeTurn.id
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: turn %s is already active", contracts.ErrPreconditionFailed, activeID)
	}
	extID := s.externalSessionID
	turn := &activeTurnState{
		id:       turnID,
		cancel:   func() {},
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	var sysPrompt string
	if s.pendingSystemPrompt != "" && !s.summaryInjected {
		sysPrompt = s.pendingSystemPrompt
		s.summaryInjected = true
	}
	if s.boundary.unsafe {
		s.mu.Unlock()
		return contracts.TurnHandle{}, fmt.Errorf("%w: antigravity boundary stop unconfirmed", contracts.ErrPreconditionFailed)
	}
	s.activeTurn = turn
	s.boundary = streamBoundary{}
	if s.toolArgTracker != nil {
		s.toolArgTracker.Reset()
	}
	clear(s.toolStartTimes)
	s.mu.Unlock()

	s.ensurePlanTracker().BeginTurn(turnID)

	promptText := input.Prompt
	if strings.TrimSpace(promptText) == "" && len(input.Attachments) > 0 {
		promptText = "请结合附带的图片或文件协助处理。"
	}
	if sysPrompt != "" {
		promptText = "<system_instructions>\n" + sysPrompt + "\n</system_instructions>\n\n" + promptText
	}
	if len(input.Mentions) > 0 {
		promptText = promptText + "\n\nReferenced files:\n" + strings.Join(input.Mentions, "\n")
	}
	var attachedPaths []string
	for _, att := range input.Attachments {
		if att.Kind != corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE && strings.TrimSpace(att.LocalPath) != "" {
			attachedPaths = append(attachedPaths, strings.TrimSpace(att.LocalPath))
		}
	}
	if len(attachedPaths) > 0 {
		promptText = promptText + "\n\nAttached files:\n" + strings.Join(attachedPaths, "\n")
	}

	contentBlocks := []map[string]any{
		{
			"type": "text",
			"text": promptText,
		},
	}
	for _, att := range input.Attachments {
		if att.Kind == corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE && len(att.Data) > 0 {
			mime := strings.TrimSpace(att.MimeType)
			if mime == "" {
				mime = "image/png"
			}
			contentBlocks = append(contentBlocks, map[string]any{
				"type": "image",
				"source": map[string]any{
					"type":       "base64",
					"media_type": mime,
					"data":       base64.StdEncoding.EncodeToString(att.Data),
				},
			})
		}
	}

	payload := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": contentBlocks,
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		s.clearTurn(turn)
		return contracts.TurnHandle{}, fmt.Errorf("marshal stream-json user turn: %w", err)
	}
	raw = append(raw, '\n')

	s.stdinMu.Lock()
	_, writeErr := s.stdinW.Write(raw)
	s.stdinMu.Unlock()
	if writeErr != nil {
		s.clearTurn(turn)
		return contracts.TurnHandle{}, fmt.Errorf("write stream-json user turn: %w", writeErr)
	}

	return contracts.TurnHandle{
		TurnID:            turnID,
		ExternalSessionID: extID,
	}, nil
}

func (s *antigravityStreamSession) clearTurn(turn *activeTurnState) {
	if turn == nil {
		return
	}
	s.mu.Lock()
	if s.activeTurn == turn {
		s.activeTurn = nil
		if s.toolArgTracker != nil {
			s.toolArgTracker.Reset()
		}
		clear(s.toolStartTimes)
	}
	s.mu.Unlock()
	select {
	case <-turn.done:
	default:
		close(turn.done)
	}
}

// Steer 实现 [contracts.HarnessSession]，stream-json 模式不支持同轮插入，返回 [contracts.ErrUnsupported]。
func (s *antigravityStreamSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

// FollowUp 实现 [contracts.HarnessSession]，stream-json 模式追问由宿主排队，返回 [contracts.ErrUnsupported]。
func (s *antigravityStreamSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}

// ResolveApproval 实现 [contracts.HarnessSession]，stream-json 模式不支持实时审批桥接，返回 [contracts.ErrUnsupported]。
func (s *antigravityStreamSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return contracts.ErrUnsupported
}

// StopAtBoundary 仅尝试 stream-json interrupt，不发送进程信号，也不设置 interrupted。
// 对端可能忽略控制帧；只有真实 result 才能确认终态，超时不得重发或启动下一轮。
func (s *antigravityStreamSession) StopAtBoundary(ctx context.Context, turnID string) error {
	if !s.stdinMu.TryLock() {
		return fmt.Errorf("%w: antigravity writer busy", contracts.ErrPreconditionFailed)
	}
	defer s.stdinMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	turn := s.activeTurn
	if turnID != "" && s.boundary.passedID == turnID {
		return delivery.ErrBoundaryPassed
	}
	if turnID == "" || turn == nil || turn.id != turnID || turn.isInterrupted() || s.boundary.attempted || s.boundary.returned ||
		s.closed || s.closing || s.exited || s.stdinW == nil {
		return fmt.Errorf("%w: antigravity turn not available for boundary stop", contracts.ErrPreconditionFailed)
	}
	reqID := fmt.Sprintf("agy-ctrl-%d", time.Now().UnixNano())
	ctrl := []byte(fmt.Sprintf(`{"type":"control_request","request_id":%q,"subtype":"interrupt","request":{"subtype":"interrupt"}}`+"\n", reqID))
	err := writeBoundaryInterrupt(ctx, s.stdinW, ctrl, &s.boundary.attempted)
	s.boundary.watch(err, func() {
		s.mu.Lock()
		if s.activeTurn != turn || s.boundary.returned || s.closing {
			s.mu.Unlock()
			return
		}
		s.boundary.unsafe = true
		s.mu.Unlock()
		s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, "antigravity boundary stop timed out", nil)
	})
	return err
}

// IsUnusable 报告当前 Antigravity stream-json 会话是否已退出或边界失步不可复用（BUG 0098）。
func (s *antigravityStreamSession) IsUnusable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed || s.exited || s.boundary.unsafe
}

// Interrupt 实现 [contracts.HarnessSession]，发送 stream-json 中断控制帧、进程组中断信号并挂起超时兜底。
func (s *antigravityStreamSession) Interrupt(_ context.Context, turnID string, _ string) error {
	s.mu.Lock()
	turn := s.activeTurn
	if turn == nil || (turnID != "" && turn.id != turnID) || s.boundary.returned {
		s.mu.Unlock()
		return nil
	}
	boundaryAttempted := s.boundary.attempted
	if turn.markInterrupted() {
		close(turn.cancelCh)
	}
	pgid := 0
	if s.proc != nil {
		pgid = s.proc.Record.PGID
	}
	s.mu.Unlock()

	// BUG 0098: 补齐 control_request 的 request_id；即便处于 StopAtBoundary 等待期，
	// 用户 Interrupt 也必须发送进程组信号并挂起宽限兜底，避免静默 return nil 形成死锁。
	if !boundaryAttempted {
		reqID := fmt.Sprintf("agy-ctrl-%d", time.Now().UnixNano())
		ctrl := []byte(fmt.Sprintf(`{"type":"control_request","request_id":%q,"subtype":"interrupt","request":{"subtype":"interrupt"}}`+"\n", reqID))
		s.stdinMu.Lock()
		_, _ = s.stdinW.Write(ctrl)
		s.stdinMu.Unlock()
	}

	interruptProcessGroup(pgid)

	go func() {
		timer := time.NewTimer(defaultStreamJSONInterruptLag)
		defer timer.Stop()
		select {
		case <-turn.done:
		case <-s.closedCh:
		case <-timer.C:
			s.mu.Lock()
			s.boundary.unsafe = true
			s.mu.Unlock()
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil)
			if s.proc != nil {
				_ = s.proc.Kill()
			}
		}
	}()

	return nil
}

// Close 实现 [contracts.HarnessSession]，幂等关闭子进程标准输入、清理后台观测器并终止隔离进程树。
func (s *antigravityStreamSession) Close(ctx context.Context) error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		if s.activeTurn != nil && s.activeTurn.markInterrupted() {
			close(s.activeTurn.cancelCh)
		}
		s.mu.Unlock()

		close(s.closedCh)
		s.closeBGTracker()
		s.closeAgySubagentBridge()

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

func (s *antigravityStreamSession) readLoop() {
	defer close(s.readDone)

	reader := bufio.NewReaderSize(s.stdoutR, defaultStreamJSONReaderBuf)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				s.handleNDJSONLine(trimmed)
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, os.ErrClosed) {
				s.mu.Lock()
				closing := s.closing
				s.mu.Unlock()
				if !closing {
					s.emit(contracts.CanonicalEvent{
						Kind:            contracts.CanonicalEventSystemNotice,
						NoticeLevel:     "error",
						NoticeCode:      "stream_json_read_error",
						NoticeMessage:   fmt.Sprintf("stream-json read error: %v", err),
						TimestampUnixMs: time.Now().UnixMilli(),
					})
				}
			}
			return
		}
	}
}

func (s *antigravityStreamSession) watchProcess() {
	defer close(s.watchDone)

	var waitErr error
	if s.proc != nil {
		waitErr = s.proc.Wait()
	}

	// 确保标准输出阅读协程完全排空缓冲区中的 NDJSON 帧后再对退出进行终态结算。
	<-s.readDone

	s.mu.Lock()
	s.exited = true
	s.exitErr = waitErr
	closing := s.closing
	turn := s.activeTurn
	interrupted := turn.isInterrupted() && !s.boundary.attempted
	s.mu.Unlock()

	if !closing && turn != nil {
		if interrupted {
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil)
		} else {
			tail := strings.TrimSpace(s.stderrBuf.String())
			msg := "antigravity stream-json process exited unexpectedly"
			if waitErr != nil {
				msg = fmt.Sprintf("antigravity stream-json exited with error: %v", waitErr)
			}
			if tail != "" {
				msg = fmt.Sprintf("%s; stderr: %s", msg, tail)
			}
			s.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_FAILED, msg, nil)
		}
	}

	s.closeBGTracker()
	s.closeAgySubagentBridge()

	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	close(s.eventsClosed)
	close(s.events)
}

func (s *antigravityStreamSession) settleTurn(turn *activeTurnState, status corev1.TurnStatus, errMsg string, usage *contracts.UsageTotals) {
	if turn == nil {
		return
	}
	turn.settledOnce.Do(func() {
		s.drainAndDeactivateActiveAgySubagents()
		s.mu.Lock()
		ctxWin := s.lastContextWindow.Clone()
		if s.activeTurn == turn && s.boundary.attempted {
			s.boundary.timer.Stop()
			if !s.boundary.returned || s.boundary.unsafe {
				s.boundary.unsafe = true
				status = corev1.TurnStatus_TURN_STATUS_FAILED
				if errMsg == "" {
					errMsg = "antigravity boundary stop unconfirmed"
				}
			}
		}
		var agySubSettleEvents []contracts.CanonicalEvent
		if s.agySubagents != nil {
			agySubSettleEvents = s.agySubagents.onTurnSettledLocked(status, time.Now().UnixMilli())
		}
		var leftoverMetaIDs []string
		for metaID := range s.metaSubagents {
			leftoverMetaIDs = append(leftoverMetaIDs, metaID)
		}
		if len(leftoverMetaIDs) > 0 {
			s.metaSubagents = make(map[string]struct{})
		}
		s.mu.Unlock()
		for _, subEv := range agySubSettleEvents {
			subEv.TurnID = turn.id
			s.emit(subEv)
		}
		if len(leftoverMetaIDs) > 0 {
			metaState := "idle"
			metaReason := "end_turn"
			switch status {
			case corev1.TurnStatus_TURN_STATUS_ABORTED:
				metaState = "cancelled"
				metaReason = "cancelled"
			case corev1.TurnStatus_TURN_STATUS_FAILED:
				metaState = "failed"
				metaReason = "error"
			}
			settleNowMs := time.Now().UnixMilli()
			for _, metaID := range leftoverMetaIDs {
				s.emit(contracts.CanonicalEvent{
					Kind:               contracts.CanonicalEventSubagentUpdated,
					TurnID:             turn.id,
					SubagentID:         metaID,
					ParentToolCallID:   strings.TrimPrefix(metaID, "meta:"),
					RecognitionTier:    "meta_transcript",
					SubagentState:      metaState,
					SubagentIdleReason: metaReason,
					SubagentCanCancel:  false,
					TimestampUnixMs:    settleNowMs,
				})
			}
		}
		// 先释放驱动槽位，再允许 Actor 在整轮终态后启动追问。
		s.clearTurn(turn)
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

func (s *antigravityStreamSession) emit(ev contracts.CanonicalEvent) {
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
	case <-s.closedCh:
	}
}

func (s *antigravityStreamSession) updateExternalSessionID(id string) {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return
	}
	s.mu.Lock()
	s.externalSessionID = trimmed
	s.mu.Unlock()
}

func (s *antigravityStreamSession) ensurePlanTracker() *plan.Tracker {
	s.mu.Lock()
	if s.planTracker == nil {
		s.planTracker = plan.NewTracker()
	}
	pt := s.planTracker
	s.mu.Unlock()
	return pt
}

func (s *antigravityStreamSession) currentTurnID() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeTurn != nil {
		return s.activeTurn.id
	}
	return ""
}

// SyncPlansState 以当前活跃主线权威计划快照列表重置并重灌 Antigravity stream-json 会话的计划追踪器（design/0075）。
func (s *antigravityStreamSession) SyncPlansState(plans []*corev1.SessionPlanSnapshot) {
	if s == nil {
		return
	}
	s.ensurePlanTracker().SyncFromProto(plans)
}

func (s *antigravityStreamSession) observePlanTool(subagentID, toolName string, rawInput, rawOutput []byte, nowMs int64) {
	if s == nil || !plan.IsPlanToolName(toolName) {
		return
	}
	snap, ok := plan.ParseToolPlan(subagentID, s.currentTurnID(), toolName, rawInput, rawOutput, nowMs)
	if !ok {
		return
	}
	out, changed := s.ensurePlanTracker().ApplyReplace(snap)
	if !changed {
		return
	}
	contractSnap := out.ToContract()
	if contractSnap == nil {
		return
	}
	if contractSnap.TurnID == "" {
		contractSnap.TurnID = s.currentTurnID()
	}
	s.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventPlanUpdated,
		TurnID:          contractSnap.TurnID,
		SubagentID:      contractSnap.SubagentID,
		Plan:            contractSnap,
		TimestampUnixMs: contractSnap.UpdatedUnixMs,
	})
}

func (s *antigravityStreamSession) initBGTracker(promoteAfter time.Duration, clock bgtrack.Clock) {
	if s == nil {
		return
	}
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       s.sessionID,
		WorkspaceRoot:   s.workspaceRoot,
		SourceEngine:    "antigravity",
		PromoteAfter:    promoteAfter,
		Clock:           clock,
		AllowedLogRoots: s.allowedLogRoots,
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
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
		},
		OnLogChunk: func(taskID string, chunk []byte) {
			trimmedID := strings.TrimSpace(taskID)
			if trimmedID == "" || len(chunk) == 0 {
				return
			}
			s.emit(contracts.CanonicalEvent{
				Kind:                   contracts.CanonicalEventBackgroundTaskLogChunk,
				BackgroundTaskID:       trimmedID,
				BackgroundTaskLogChunk: bytes.Clone(chunk),
			})
		},
		OnTimelineEvent: func(taskID string, ev *corev1.TaskTimelineEvent) {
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
		},
	})
	s.bgTracker = tr
	s.agyAdapter = bgtrack.NewAgyAdapter(tr)
}

func (s *antigravityStreamSession) closeBGTracker() {
	if s == nil {
		return
	}
	if s.agyAdapter != nil {
		s.agyAdapter.Close()
	}
	if s.bgTracker != nil {
		s.bgTracker.Close()
	}
}

func (s *antigravityStreamSession) rememberToolCall(toolCallID, toolName, inputJSON string) {
	tcID := strings.TrimSpace(toolCallID)
	name := strings.TrimSpace(toolName)
	if s == nil || tcID == "" {
		return
	}
	s.mu.Lock()
	if name != "" {
		if s.toolCallNames == nil {
			s.toolCallNames = make(map[string]string)
		}
		s.toolCallNames[tcID] = name
	}
	if strings.TrimSpace(inputJSON) != "" {
		if s.toolCallInputs == nil {
			s.toolCallInputs = make(map[string]string)
		}
		s.toolCallInputs[tcID] = inputJSON
	}
	s.mu.Unlock()
}

func (s *antigravityStreamSession) peekToolCallMeta(toolCallID string) (string, string) {
	tcID := strings.TrimSpace(toolCallID)
	if s == nil || tcID == "" {
		return "", ""
	}
	s.mu.Lock()
	name := s.toolCallNames[tcID]
	inputJSON := s.toolCallInputs[tcID]
	s.mu.Unlock()
	return name, inputJSON
}

func (s *antigravityStreamSession) diffCumulativeToolOutput(toolCallID, full string) string {
	tcID := strings.TrimSpace(toolCallID)
	if s == nil || tcID == "" || full == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.toolCallOutputs == nil {
		s.toolCallOutputs = make(map[string]string)
	}
	prev := s.toolCallOutputs[tcID]
	if prev != "" {
		if full == prev {
			return ""
		}
		if strings.HasPrefix(full, prev) {
			s.toolCallOutputs[tcID] = full
			return full[len(prev):]
		}
	}
	s.toolCallOutputs[tcID] = full
	return full
}

func (s *antigravityStreamSession) consumeToolCallMeta(toolCallID string) (string, string) {
	tcID := strings.TrimSpace(toolCallID)
	if s == nil || tcID == "" {
		return "", ""
	}
	s.mu.Lock()
	name := s.toolCallNames[tcID]
	inputJSON := s.toolCallInputs[tcID]
	delete(s.toolCallNames, tcID)
	delete(s.toolCallInputs, tcID)
	delete(s.toolCallOutputs, tcID)
	s.mu.Unlock()
	return name, inputJSON
}

func (s *antigravityStreamSession) ensureAgySubagentBridgeLocked() *agySubagentTranscriptBridge {
	if s.agySubagentBridge == nil && !s.closing && !s.closed {
		bridge := newAgySubagentTranscriptBridge(
			effectiveAgyAllowedLogRoots(s.allowedLogRoots, s.workspaceRoot, s.effectiveCWD),
			s.ExternalSessionID,
			s.emit,
			s.agySubagentPollInterval,
		)
		bridge.SetStateChangeCallback(s.handleAgySubagentWatchStateChanged)
		s.agySubagentBridge = bridge
	}
	return s.agySubagentBridge
}

// handleAgySubagentWatchStateChanged 承接 stream-json 子代理 transcript 采集桥的单实例运行态收敛回调。
func (s *antigravityStreamSession) handleAgySubagentWatchStateChanged(subID, newState, idleReason string, nowMs int64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closing || s.closed || s.agySubagents == nil {
		s.mu.Unlock()
		return
	}
	var events []contracts.CanonicalEvent
	switch newState {
	case "idle":
		events = s.agySubagents.markIdleLocked(subID, idleReason, nowMs)
	case "running":
		events = s.agySubagents.markRunningLocked(subID, nowMs)
	}
	s.mu.Unlock()
	for _, ev := range events {
		s.emit(ev)
	}
}

func (s *antigravityStreamSession) observeAgySubagentToolStart(tcID, toolName, inputJSON, subID string, nowMs int64) {
	if s == nil || subID != "" {
		return
	}
	s.mu.Lock()
	if s.agySubagents == nil {
		s.agySubagents = &agySubagentTracker{}
	}
	events := s.agySubagents.onToolStartLocked(tcID, toolName, "", inputJSON, nowMs)
	registered := s.agySubagents.entriesForToolLocked(tcID)
	var bridge *agySubagentTranscriptBridge
	if len(registered) > 0 {
		bridge = s.ensureAgySubagentBridgeLocked()
	} else {
		bridge = s.agySubagentBridge
	}
	s.mu.Unlock()

	if bridge != nil && len(registered) > 0 {
		bridge.RegisterEntries(registered, nowMs)
	}
	if recipient := extractAgySendMessageRecipient(toolName, "", inputJSON); recipient != "" && bridge != nil {
		if entry, reactivated := bridge.ReactivateByConversationID(recipient); entry != nil && reactivated {
			s.mu.Lock()
			if s.agySubagents == nil {
				s.agySubagents = &agySubagentTracker{}
			}
			events = append(events, s.agySubagents.reactivateEntryLocked(*entry, nowMs)...)
			s.mu.Unlock()
		}
	}
	for _, ev := range events {
		s.emit(ev)
	}
}

func (s *antigravityStreamSession) observeAgySubagentToolEnd(tcID, toolName, inputJSON, output string, isError bool, subID string, nowMs int64) {
	if s == nil || subID != "" {
		return
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	var toolEntries []agySubagentEntry
	if s.agySubagents != nil {
		toolEntries = s.agySubagents.entriesForToolLocked(tcID)
	}
	s.mu.Unlock()

	if bridge != nil && len(toolEntries) > 0 && !isError && strings.TrimSpace(output) != "" {
		bridge.BindFromToolOutput(tcID, output)
	}

	s.mu.Lock()
	if s.agySubagents == nil {
		s.mu.Unlock()
		return
	}
	events := s.agySubagents.onToolEndLocked(tcID, toolName, "", inputJSON, output, isError, nowMs)
	bridge = s.agySubagentBridge
	s.mu.Unlock()

	if bridge != nil && len(events) > 0 {
		var terminalIDs []string
		for _, ev := range events {
			if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID != "" &&
				(ev.SubagentState == "idle" || ev.SubagentState == "cancelled" || ev.SubagentState == "failed") {
				terminalIDs = appendUniqueString(terminalIDs, ev.SubagentID)
			}
		}
		if len(terminalIDs) > 0 {
			bridge.DrainAndDeactivate(terminalIDs)
		}
	}
	for _, ev := range events {
		s.emit(ev)
	}
}

func (s *antigravityStreamSession) observeAgySubagentNotificationText(text string) {
	if s == nil || strings.TrimSpace(text) == "" {
		return
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	s.mu.Unlock()
	if bridge != nil {
		bridge.ObserveParentNotificationText(text)
	}
}

func (s *antigravityStreamSession) drainAndDeactivateActiveAgySubagents() {
	if s == nil {
		return
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	var knownIDs []string
	if s.agySubagents != nil {
		knownIDs = s.agySubagents.allKnownIDsLocked()
	}
	s.mu.Unlock()
	if bridge != nil && len(knownIDs) > 0 {
		bridge.DrainAndDeactivate(knownIDs)
	}
}

func (s *antigravityStreamSession) closeAgySubagentBridge() {
	if s == nil {
		return
	}
	s.mu.Lock()
	bridge := s.agySubagentBridge
	s.mu.Unlock()
	if bridge != nil {
		bridge.Close()
	}
}
