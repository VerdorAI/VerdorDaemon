package daemon

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxApprovalDecisionContextRunes = 200
	maxTakeoverHandbackSummaryRunes = 600
)

// ==============================
// 导出控制权与引擎元数据镜像读取方法（design/0044）
// ==============================

// ControlMode 线程安全地返回该会话当前的控制权状态镜像。
func (a *SessionActor) ControlMode() corev1.SessionControlMode {
	a.metaMu.RLock()
	mode := a.controlModeMirror
	a.metaMu.RUnlock()
	return contracts.NormalizeSessionControlMode(mode, a.subSessionDepth, a.parentSessionID)
}

// HarnessKind 线程安全地返回该会话当前绑定的执行引擎类型镜像。
func (a *SessionActor) HarnessKind() corev1.HarnessKind {
	a.metaMu.RLock()
	k := a.harnessKindMirror
	a.metaMu.RUnlock()
	return k
}

// ModelID 线程安全地返回该会话当前模型 ID 镜像。
func (a *SessionActor) ModelID() string {
	a.metaMu.RLock()
	m := a.modelIDMirror
	a.metaMu.RUnlock()
	return m
}

// ==============================
// 私有控制权准入校验、接管归还与摘要提炼
// ==============================

func (a *SessionActor) setControlModeMirror(mode corev1.SessionControlMode) {
	a.metaMu.Lock()
	a.controlModeMirror = mode
	a.metaMu.Unlock()
}

// currentControlMode 仅在 Actor 主循环内调用，返回规范化后的当前控制权枚举。
func (a *SessionActor) currentControlMode() corev1.SessionControlMode {
	return contracts.NormalizeSessionControlMode(a.session.ControlMode, a.subSessionDepth, a.parentSessionID)
}

// attentionHostSessionID 返回当前应承载本会话审批与注意力汇聚的宿主主会话 ID。
//   - SubSession：恒返回 parent_session_id；
//   - 首轮 AI_MANAGED 期的派生 NewSession：返回 spawned_by_session_id；
//   - 常规独立会话（含已交接为 USER_STANDARD 的 NewSession）：返回空字符串。
func (a *SessionActor) attentionHostSessionID() string {
	if a.parentSessionID != "" {
		return a.parentSessionID
	}
	if strings.TrimSpace(a.session.SpawnedBySessionID) != "" &&
		a.currentControlMode() == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return strings.TrimSpace(a.session.SpawnedBySessionID)
	}
	return ""
}

// checkControlModeAdmission 在 SessionActor 命令入口执行控制权硬门禁：
// AI_MANAGED 态下阻断一切外部客户端交互式发言与改向命令，但放行：
//   - 进程内授信父 AI MCP 指令（client.InternalParentMCP == true）；
//   - 审批裁决（ResolveApproval，批权限绝不触发接管）；
//   - 紧急中止（Interrupt）与子代理中止（CancelSubagent）；
//   - 控制权流转命令（TakeoverSession / ReleaseSessionControl）。
func (a *SessionActor) checkControlModeAdmission(req *corev1.SendSessionCommandRequest, client ClientIdentity) error {
	if req == nil || client.InternalParentMCP {
		return nil
	}
	if a.currentControlMode() != corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return nil
	}
	switch req.Command.(type) {
	case *corev1.SendSessionCommandRequest_ResolveApproval,
		*corev1.SendSessionCommandRequest_Interrupt,
		*corev1.SendSessionCommandRequest_CancelSubagent,
		*corev1.SendSessionCommandRequest_TakeoverSession,
		*corev1.SendSessionCommandRequest_ReleaseSessionControl:
		return nil
	default:
		return status.Error(codes.FailedPrecondition, "session is AI-managed; take over control before sending interactive input")
	}
}

// checkControlModeMutationAdmission 拦截外部客户端对处于 AI_MANAGED 态会话的回退/重做变更请求。
func (a *SessionActor) checkControlModeMutationAdmission() error {
	if a.currentControlMode() == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return status.Error(codes.FailedPrecondition, "session is AI-managed; take over control before modifying conversation history")
	}
	return nil
}

func (a *SessionActor) handleTakeoverSession(
	ctx context.Context,
	cmdID string,
	client ClientIdentity,
	cmd *corev1.TakeoverSessionCommand,
) (*corev1.SendSessionCommandResponse, error) {
	prevMode := a.currentControlMode()
	if prevMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD {
		return nil, status.Error(codes.FailedPrecondition, "standard user-owned session does not require takeover")
	}
	if prevMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER {
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:     a.session.LatestSeq,
			turnID:  a.session.ActiveTurnID,
			message: "session already taken over",
		})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     a.session.LatestSeq,
			TurnId:  a.session.ActiveTurnID,
			Message: "session already taken over",
		}, nil
	}

	if cmd != nil && cmd.GetInterruptActiveTurn() && a.session.ActiveTurnID != "" {
		reason := strings.TrimSpace(cmd.GetReason())
		if reason == "" {
			reason = "interrupted by user takeover"
		}
		if _, err := a.handleInterrupt(ctx, cmdID+":interrupt", client, &corev1.InterruptCommand{
			TurnId: a.session.ActiveTurnID,
			Reason: reason,
		}); err != nil {
			return nil, err
		}
	}

	nowMs := time.Now().UnixMilli()
	nextMode := corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_TAKEN_OVER
	startSeq := a.session.LatestSeq
	a.session.ControlMode = nextMode
	a.session.ControlUpdatedUnixMs = nowMs
	a.session.TakeoverStartSeq = startSeq
	a.setControlModeMirror(nextMode)

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_ControlChanged{
			ControlChanged: &corev1.SessionControlChangedEvent{
				PreviousMode:      prevMode,
				CurrentMode:       nextMode,
				ChangedByClientId: client.ID,
			},
		},
	}
	statusUpd := &contracts.SessionStatusUpdate{
		ControlMode:          &nextMode,
		ControlUpdatedUnixMs: &nowMs,
		TakeoverStartSeq:     &startSeq,
		UpdatedUnixMs:        nowMs,
	}
	seq, err := a.persistAndFanout(ctx, "control_changed", frame, nil, statusUpd)
	if err != nil {
		return nil, mapDomainError(err)
	}

	if a.noticeBus != nil && a.parentSessionID != "" {
		a.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
			SessionId:       a.sessionID,
			ParentSessionId: a.parentSessionID,
			Action:          "taken_over",
			SubsessionState: a.SubSessionState(),
			Title:           a.session.Title,
			ControlMode:     nextMode,
			HarnessKind:     a.session.HarnessKind,
			ModelId:         a.session.ModelID,
		})
	}
	if a.onControlModeChanged != nil {
		a.onControlModeChanged(a.sessionID, a.parentSessionID, nextMode, "")
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  a.session.ActiveTurnID,
		message: "session control taken over",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: "session control taken over",
	}, nil
}

func (a *SessionActor) handleReleaseSessionControl(
	ctx context.Context,
	cmdID string,
	client ClientIdentity,
	cmd *corev1.ReleaseSessionControlCommand,
) (*corev1.SendSessionCommandResponse, error) {
	prevMode := a.currentControlMode()
	if prevMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD {
		return nil, status.Error(codes.FailedPrecondition, "standard user-owned session cannot be released to AI control")
	}
	if prevMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:     a.session.LatestSeq,
			turnID:  a.session.ActiveTurnID,
			message: "session already AI-managed",
		})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     a.session.LatestSeq,
			TurnId:  a.session.ActiveTurnID,
			Message: "session already AI-managed",
		}, nil
	}

	if a.session.ActiveTurnID != "" {
		if cmd == nil || !cmd.GetInterruptIfRunning() {
			return nil, status.Error(codes.FailedPrecondition, "active turn is running; stop the reply or pass interrupt_if_running=true before releasing control")
		}
		if _, err := a.handleInterrupt(ctx, cmdID+":interrupt", client, &corev1.InterruptCommand{
			TurnId: a.session.ActiveTurnID,
			Reason: "interrupted to release session control back to AI",
		}); err != nil {
			return nil, err
		}
	}

	takeoverStart := a.session.TakeoverStartSeq
	handbackNote := ""
	if cmd != nil {
		handbackNote = strings.TrimSpace(cmd.GetHandbackNote())
	}
	handbackSummary := a.buildTakeoverHandbackSummary(ctx, takeoverStart, handbackNote)

	nowMs := time.Now().UnixMilli()
	nextMode := corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED
	zeroSeq := uint64(0)
	a.session.ControlMode = nextMode
	a.session.ControlUpdatedUnixMs = nowMs
	a.session.TakeoverStartSeq = 0
	a.setControlModeMirror(nextMode)

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_ControlChanged{
			ControlChanged: &corev1.SessionControlChangedEvent{
				PreviousMode:      prevMode,
				CurrentMode:       nextMode,
				ChangedByClientId: client.ID,
				HandbackSummary:   handbackSummary,
			},
		},
	}
	statusUpd := &contracts.SessionStatusUpdate{
		ControlMode:          &nextMode,
		ControlUpdatedUnixMs: &nowMs,
		TakeoverStartSeq:     &zeroSeq,
		UpdatedUnixMs:        nowMs,
	}
	seq, err := a.persistAndFanout(ctx, "control_changed", frame, nil, statusUpd)
	if err != nil {
		return nil, mapDomainError(err)
	}

	hostID := a.attentionHostSessionID()
	if handbackSummary != "" && hostID != "" && a.store != nil {
		_ = a.store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
			SessionID:     hostID,
			Category:      contracts.ContextDeltaCategorySubSession,
			Op:            contracts.ContextDeltaOpAdd,
			TargetKey:     a.sessionID,
			DisplayLabel:  handbackSummary,
			CreatedUnixMs: nowMs,
		})
	}

	if a.noticeBus != nil && a.parentSessionID != "" {
		a.noticeBus.PublishSubSessionChanged(&corev1.SubSessionChangedNotice{
			SessionId:       a.sessionID,
			ParentSessionId: a.parentSessionID,
			Action:          "control_released",
			SubsessionState: a.SubSessionState(),
			Title:           a.session.Title,
			ControlMode:     nextMode,
			HarnessKind:     a.session.HarnessKind,
			ModelId:         a.session.ModelID,
		})
	}
	if a.onControlModeChanged != nil {
		a.onControlModeChanged(a.sessionID, hostID, nextMode, handbackSummary)
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  a.session.ActiveTurnID,
		message: "session control released to AI",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: "session control released to AI",
	}, nil
}

// autoHandoverNewSessionIfNeeded 在独立顶层 NewSession（handover_to_user=true）完成首轮结算后，
// 自动原子转交为 USER_STANDARD，彻底解绑源主会话的注意力代理。
func (a *SessionActor) autoHandoverNewSessionIfNeeded(ctx context.Context, nowMs int64) {
	if a.parentSessionID != "" || !a.session.HandoverToUser {
		return
	}
	prevMode := a.currentControlMode()
	if prevMode != corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return
	}
	nextMode := corev1.SessionControlMode_SESSION_CONTROL_MODE_USER_STANDARD
	handoverDone := false
	a.session.ControlMode = nextMode
	a.session.ControlUpdatedUnixMs = nowMs
	a.session.HandoverToUser = false
	a.setControlModeMirror(nextMode)

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		Event: &corev1.SessionServerFrame_ControlChanged{
			ControlChanged: &corev1.SessionControlChangedEvent{
				PreviousMode:      prevMode,
				CurrentMode:       nextMode,
				ChangedByClientId: "verdor_system_handover",
			},
		},
	}
	statusUpd := &contracts.SessionStatusUpdate{
		ControlMode:          &nextMode,
		ControlUpdatedUnixMs: &nowMs,
		HandoverToUser:       &handoverDone,
		UpdatedUnixMs:        nowMs,
	}
	_, _ = a.persistAndFanout(ctx, "control_changed", frame, nil, statusUpd)
	if a.onControlModeChanged != nil {
		a.onControlModeChanged(a.sessionID, a.session.SpawnedBySessionID, nextMode, "")
	}
}

// buildTakeoverHandbackSummary 扫描 (takeoverStartSeq, latestSeq] 区间内的人工介入对话增量并压缩为 <= 600 字摘要。
// 若无新增对话且无备注，则返回空字符串以避免向父会话写入无意义噪音 ContextDelta。
func (a *SessionActor) buildTakeoverHandbackSummary(ctx context.Context, takeoverStartSeq uint64, handbackNote string) string {
	var (
		userTurns     int
		lastUserText  string
		lastReplyText string
	)
	if a.store != nil {
		if page, err := a.store.ListSessionMessages(ctx, a.sessionID, 0, 50); err == nil && page != nil {
			for _, m := range page.Messages {
				if m == nil || m.Seq <= takeoverStartSeq {
					continue
				}
				txt := extractPlainTextFromBlocks(m.Blocks)
				if txt == "" {
					continue
				}
				switch m.Role {
				case corev1.MessageRole_MESSAGE_ROLE_USER:
					userTurns++
					lastUserText = txt
				case corev1.MessageRole_MESSAGE_ROLE_ASSISTANT:
					lastReplyText = txt
				}
			}
		}
	}
	if userTurns == 0 && lastReplyText == "" && handbackNote == "" {
		return ""
	}
	title := strings.TrimSpace(a.session.Title)
	if title == "" {
		title = a.sessionID
	}
	parts := make([]string, 0, 4)
	if userTurns > 0 {
		parts = append(parts, fmt.Sprintf("子任务「%s」人工临时介入 %d 轮并已归还自动推进", title, userTurns))
	} else {
		parts = append(parts, fmt.Sprintf("子任务「%s」人工已归还自动推进", title))
	}
	if handbackNote != "" {
		parts = append(parts, "补充说明："+truncateRunes(collapseInlineWhitespace(handbackNote), 120))
	}
	if lastUserText != "" {
		parts = append(parts, "人工最后指令："+truncateRunes(collapseInlineWhitespace(lastUserText), 140))
	}
	if lastReplyText != "" {
		parts = append(parts, "最新结论："+truncateRunes(collapseInlineWhitespace(lastReplyText), 240))
	}
	return truncateRunes(strings.Join(parts, "；"), maxTakeoverHandbackSummaryRunes)
}

// extractApprovalDecisionContext 提取当前回合最近一段非空助手段落作为跨会话审批的自包含决策上下文（<= 200 rune）；
// 若当前回合尚未产生助手正文，则回退至 SpawnPurpose。
func (a *SessionActor) extractApprovalDecisionContext(ctx context.Context, nowMs int64) string {
	candidate := strings.TrimSpace(a.acc.text.String())
	if candidate == "" {
		for i := len(a.acc.blocks) - 1; i >= 0; i-- {
			if tb := a.acc.blocks[i].GetText(); tb != nil && strings.TrimSpace(tb.GetText()) != "" {
				candidate = strings.TrimSpace(tb.GetText())
				break
			}
		}
	}
	if candidate != "" {
		candidate = extractLastCleanParagraph(candidate)
	}
	if candidate == "" {
		candidate = strings.TrimSpace(a.session.SpawnPurpose)
	}
	if candidate == "" {
		return ""
	}
	if a.projects != nil && a.session.ProjectID != "" {
		candidate = translateFreeTextVirtualPaths(ctx, a.projects, a.session.ProjectID, a.currentProjectionDir(), candidate, nowMs)
	}
	return truncateRunes(collapseInlineWhitespace(candidate), maxApprovalDecisionContextRunes)
}

// reboundWaitingApprovalToRunningIfClear 检查子会话在一条审批裁决后是否已无剩余 pending 审批，
// 若仍处于 waiting_approval 且无挂起项，则立即回弹为 running 并同步通知父会话与等待器。
func (a *SessionActor) reboundWaitingApprovalToRunningIfClear(ctx context.Context) {
	if a.parentSessionID == "" {
		return
	}
	if a.SubSessionState() != contracts.SubSessionStateWaitingApproval {
		return
	}
	if a.approvals != nil {
		if remaining, err := a.approvals.PendingForSession(ctx, a.sessionID); err == nil && len(remaining) > 0 {
			return
		}
	}
	if a.CompareAndSwapSubSessionState(contracts.SubSessionStateWaitingApproval, contracts.SubSessionStateRunning) {
		a.session.SubSessionState = contracts.SubSessionStateRunning
		if a.onSubSessionStateChanged != nil {
			a.onSubSessionStateChanged(a.sessionID, a.parentSessionID, contracts.SubSessionStateRunning, a.session.Title, "")
		}
	}
}

func extractPlainTextFromBlocks(blocks []*corev1.ContentBlock) string {
	if len(blocks) == 0 {
		return ""
	}
	var b strings.Builder
	for _, blk := range blocks {
		if tb := blk.GetText(); tb != nil {
			t := strings.TrimSpace(tb.GetText())
			if t == "" {
				continue
			}
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(t)
		}
	}
	return strings.TrimSpace(b.String())
}

func extractLastCleanParagraph(raw string) string {
	// 去除三反引号代码块围栏内容，保留面向决策的自然语言段落。
	lines := strings.Split(raw, "\n")
	inFence := false
	var paragraphs []string
	var cur []string
	flush := func() {
		if len(cur) > 0 {
			p := strings.TrimSpace(strings.Join(cur, " "))
			if p != "" {
				paragraphs = append(paragraphs, p)
			}
			cur = nil
		}
	}
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") {
			inFence = !inFence
			flush()
			continue
		}
		if inFence {
			continue
		}
		if trimmed == "" {
			flush()
			continue
		}
		cur = append(cur, trimmed)
	}
	flush()
	if len(paragraphs) == 0 {
		return ""
	}
	return paragraphs[len(paragraphs)-1]
}

func collapseInlineWhitespace(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	if maxRunes <= 1 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-1]) + "…"
}
