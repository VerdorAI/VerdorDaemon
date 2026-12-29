package daemon

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有前景异步等待态（WAITING_ASYNC）无损热交接直发（BUG 0195）
// ==============================

const defaultAsyncHandoffPersistTimeout = 20 * time.Second

// pendingAsyncTurnHandoff 承载一次在途前景异步热交接的完整待落盘上下文，
// 供同步返回路径与超时后后台延迟收敛路径共用同一套单事务 ACID 提交逻辑（Q-01 / Q-02）。
type pendingAsyncTurnHandoff struct {
	handoffID             string
	cmdID                 string
	client                ClientIdentity
	oldTurnID             string
	newTurnID             string
	msgID                 string
	effectiveUserPrompt   string
	mentions              []string
	storedAttachments     []*corev1.AttachmentContentBlock
	modelProvider         string
	modelID               string
	consumedDeltaIDs      []string
	topoUpdateCount       int
	envPreamble           string
	skillDelta            string
	commitSkills          func()
	preWorkspaceSnap      *contracts.WorkspaceTurnSnapshot
}

// asyncHandoffCompletion 承载调用方等待窗口到期后、底层驱动最终产出的热交接收敛事件。
type asyncHandoffCompletion struct {
	handoffID string
	result    contracts.TurnHandoffResult
	err       error
}

// canHandoffAsyncWaitTurn 判断当前会话是否处于可安全立即热交接的前景异步等待态：
// 主对话已完成阶段性回复且无同步工具/待决审批/决策等待/切模重建/在途队列/未决热交接，
// 仅因底层协议挂起等待后台 SubAgent 或定时任务唤醒而维持 ActiveTurnID。
func (a *SessionActor) canHandoffAsyncWaitTurn() bool {
	if a.foregroundPhase != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC {
		return false
	}
	if a.session.ActiveTurnID == "" || a.session.TurnStatus != corev1.TurnStatus_TURN_STATUS_RUNNING {
		return false
	}
	if a.harness == nil || a.reopeningHarness || a.waking.Load() || a.pendingWakeTurn != nil || a.pendingAsyncHandoff != nil {
		return false
	}
	if a.pendingModeSwitch != nil || a.pendingWorkspaceSync != nil {
		return false
	}
	if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() || a.hasMainActiveToolCalls() {
		return false
	}
	if a.delivery.hasActiveSteer() || a.delivery.hasPending() || len(a.delivery.steerDeferred) > 0 {
		return false
	}
	return true
}

// canHandoffAsyncWaitTurnForCommand 在全局状态准入之外额外校验单次命令的模型覆写约束（Q-16）：
// 若调用方显式请求切换到与当前活跃 ACP 会话不同的模型，拒绝热交接并交由正常排队边界切模，
// 严禁底层仍沿用旧模型却向 session_turn_segments 写入虚假模型快照。
func (a *SessionActor) canHandoffAsyncWaitTurnForCommand(cmd *corev1.SubmitTurnCommand) bool {
	if cmd == nil || !a.canHandoffAsyncWaitTurn() {
		return false
	}
	reqProv := strings.TrimSpace(cmd.GetModelProvider())
	reqModel := strings.TrimSpace(cmd.GetModelId())
	if reqProv == "" && reqModel == "" {
		return true
	}
	curProv, curModel := normalizeSessionModelPair(a.session.HarnessKind, a.session.ModelProvider, a.session.ModelID)
	nextProv, nextModel := normalizeSessionModelPair(a.session.HarnessKind, reqProv, reqModel)
	if nextProv == "" {
		nextProv = curProv
	}
	if nextModel == "" {
		nextModel = curModel
	}
	nextProv, nextModel = normalizeSessionModelPair(a.session.HarnessKind, nextProv, nextModel)
	if reqModel != "" && !strings.EqualFold(nextModel, curModel) {
		return false
	}
	if reqProv != "" && curProv != "" && !strings.EqualFold(nextProv, curProv) {
		return false
	}
	return true
}

// canNativeSteerDuringAsyncWait 判断当前会话在 WAITING_ASYNC 态是否可安全走 Tier 2 原生无中断 Steer。
func (a *SessionActor) canNativeSteerDuringAsyncWait(cmd *corev1.SubmitTurnCommand) bool {
	if cmd == nil || !a.canHandoffAsyncWaitTurn() {
		return false
	}
	if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
		return false
	}
	if len(cmd.GetAttachments()) > 0 ||
		strings.TrimSpace(cmd.GetModelProvider()) != "" ||
		strings.TrimSpace(cmd.GetModelId()) != "" {
		return false
	}
	return classifySteerCapability(a.harness) == corev1.SteerCapability_STEER_CAPABILITY_NATIVE_STEER
}

// acceptAsyncWaitNativeSteer 在 WAITING_ASYNC 下向支持原生 Steer 的引擎立即送达新消息。
func (a *SessionActor) acceptAsyncWaitNativeSteer(
	ctx context.Context,
	cmdID string,
	client ClientIdentity,
	cmd *corev1.SubmitTurnCommand,
) (*corev1.SendSessionCommandResponse, error) {
	return a.acceptDeliveryWithParams(ctx, cmdID, client, deliveryAcceptParams{
		intent:        delivery.Steer,
		text:          cmd.GetPrompt(),
		targetTurnID:  a.session.ActiveTurnID,
		mentions:      append([]string(nil), cmd.GetMentions()...),
		modelProvider: strings.TrimSpace(cmd.GetModelProvider()),
		modelID:       strings.TrimSpace(cmd.GetModelId()),
		attachments:   cmd.GetAttachments(),
	})
}

func (a *SessionActor) isInheritedExternalSubagent(subID string) bool {
	if len(a.inheritedExternalSubagents) == 0 {
		return false
	}
	_, ok := a.inheritedExternalSubagents[strings.TrimSpace(subID)]
	return ok
}

// migrateAsyncWaitersAcrossHandoff 将归属旧回合且仍在后台存活的外部子代理与异步任务
// 无损继承至新热交接回合，防止新回合结束后被旧归属过滤掉或误将存活子代理洗为 unknown。
func (a *SessionActor) migrateAsyncWaitersAcrossHandoff(oldTurnID, newTurnID string) {
	if newTurnID == "" {
		return
	}
	if a.externalSubagentOriginTurns != nil {
		if a.inheritedExternalSubagents == nil {
			a.inheritedExternalSubagents = make(map[string]struct{})
		}
		for subID, snap := range a.externalSubagents {
			if snap == nil || !isSubagentActiveState(snap.GetState()) {
				continue
			}
			origin := a.externalSubagentOriginTurns[subID]
			if origin == "" || origin == oldTurnID {
				a.externalSubagentOriginTurns[subID] = newTurnID
			}
			a.inheritedExternalSubagents[subID] = struct{}{}
		}
	}
	if a.observedTasks != nil {
		for tid, tr := range a.observedTasks {
			if tr.originTurnID == "" || tr.originTurnID == oldTurnID {
				tr.originTurnID = newTurnID
				a.observedTasks[tid] = tr
			}
		}
	}
}

// actorPersistContext 构造绑定到 Actor 停止信号与上限超时的独立持久化上下文，
// 确保底层引擎完成热交接后绝不因客户端 gRPC 连接中断而中止关键写库事务（Q-02）。
func (a *SessionActor) actorPersistContext() (context.Context, context.CancelFunc) {
	base, cancel := context.WithTimeout(context.Background(), defaultAsyncHandoffPersistTimeout)
	stopCh := a.stopCh
	if stopCh == nil {
		return base, cancel
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-stopCh:
			cancel()
		case <-done:
		}
	}()
	return base, func() {
		close(done)
		cancel()
	}
}

// handleAsyncWaitTurnHandoff 在前景异步等待态（WAITING_ASYNC）下，直接把用户新消息热交接为全新逻辑回合：
//  1. 校验模型一致性并在发送前预采集干净的工作区文件基线快照（Q-06 / Q-16）；
//  2. 向底层驱动发起无损热交接；若在途超时则转交后台收敛通道而非丢弃孤儿 Prompt（Q-01）；
//  3. 通过单事务 ACID `CommitHandoffTurnTx` 原子落盘旧轮结算、新轮提交、运行段与精准增量消费（Q-02 / Q-15）；
//  4. 事务提交成功后再整体推进 Actor 内存态、按序扇出帧并触发自动化回调（Q-14）。
func (a *SessionActor) handleAsyncWaitTurnHandoff(
	ctx context.Context,
	cmdID string,
	client ClientIdentity,
	cmd *corev1.SubmitTurnCommand,
	handoffer contracts.AsyncWaitTurnHandoffer,
) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil || (strings.TrimSpace(cmd.GetPrompt()) == "" && len(cmd.GetAttachments()) == 0 && len(cmd.GetMentions()) == 0) {
		return nil, status.Error(codes.InvalidArgument, "prompt or attachments is required")
	}
	if handoffer == nil || !a.canHandoffAsyncWaitTurnForCommand(cmd) {
		return nil, status.Error(codes.FailedPrecondition, "async wait turn handoff is unavailable")
	}

	oldTurnID := a.session.ActiveTurnID
	if !handoffer.CanHandoffAsyncWaitTurn(oldTurnID) {
		return nil, status.Error(codes.FailedPrecondition, "harness cannot handoff active async wait turn")
	}

	modelProvider, modelID := normalizeSessionModelPair(a.session.HarnessKind, cmd.GetModelProvider(), cmd.GetModelId())
	if modelProvider == "" {
		modelProvider = a.session.ModelProvider
	}
	if modelID == "" {
		modelID = a.session.ModelID
	}
	modelProvider, modelID = normalizeSessionModelPair(a.session.HarnessKind, modelProvider, modelID)

	turnAttachments, storedAttachmentBlocks, attErr := prepareTurnAttachments(
		ctx,
		a.sessionID,
		a.session.ProjectID,
		a.projects,
		cmd.GetAttachments(),
	)
	if attErr != nil {
		return nil, attErr
	}

	newTurnID := "turn_" + uuid.NewString()
	msgID := "msg_" + uuid.NewString()

	var (
		consumedDeltaIDs    []string
		effectiveUserPrompt = cmd.GetPrompt()
	)
	if a.store != nil {
		if deltas, derr := a.store.ListPendingContextDeltas(ctx, a.sessionID); derr == nil && len(deltas) > 0 {
			if prefix := FormatContextDeltaPrefix(deltas); prefix != "" {
				consumedDeltaIDs = make([]string, 0, len(deltas))
				for _, d := range deltas {
					if d != nil && strings.TrimSpace(d.DeltaID) != "" {
						consumedDeltaIDs = append(consumedDeltaIDs, strings.TrimSpace(d.DeltaID))
					}
				}
				if strings.TrimSpace(effectiveUserPrompt) != "" {
					effectiveUserPrompt = prefix + "\n\n" + effectiveUserPrompt
				} else {
					effectiveUserPrompt = prefix
				}
			}
		}
	}

	topoUpdates := a.peekTopologyUpdates()
	skillNotice, commitSkills := a.prepareTurnSkillPreamble(ctx)
	harnessPrompt := effectiveUserPrompt
	var (
		preambles   []string
		envPreamble string
	)
	if len(topoUpdates) > 0 {
		var b strings.Builder
		b.WriteString("[Project Topology Update]\n")
		for _, upd := range topoUpdates {
			b.WriteString("- ")
			b.WriteString(upd)
			b.WriteByte('\n')
		}
		envPreamble = strings.TrimSpace(b.String())
		preambles = append(preambles, envPreamble)
	}
	if skillNotice != "" {
		preambles = append(preambles, skillNotice)
	}
	if len(preambles) > 0 {
		harnessPrompt = strings.Join(preambles, "\n\n") + "\n\n" + harnessPrompt
	}

	mentions := append([]string(nil), cmd.GetMentions()...)
	if a.projects != nil && a.session.ProjectID != "" && len(mentions) > 0 {
		for i, m := range mentions {
			if tr, trErr := a.projects.TranslateRealToVirtual(ctx, a.session.ProjectID, m); trErr == nil && tr.Matched && tr.TranslatedPath != "" {
				mentions[i] = tr.TranslatedPath
			}
		}
	}

	// 在向底层驱动发送新 Prompt 之前提前采集干净的工作区文件检查点，防止新回合抢先修改磁盘文件（Q-06）。
	preWorkspaceSnap := a.capturePreHandoffWorkspaceSnapshot(ctx, newTurnID)

	pending := &pendingAsyncTurnHandoff{
		handoffID:           uuid.NewString(),
		cmdID:               cmdID,
		client:              client,
		oldTurnID:           oldTurnID,
		newTurnID:           newTurnID,
		msgID:               msgID,
		effectiveUserPrompt: effectiveUserPrompt,
		mentions:            append([]string(nil), cmd.GetMentions()...),
		storedAttachments:   storedAttachmentBlocks,
		modelProvider:       modelProvider,
		modelID:             modelID,
		consumedDeltaIDs:    consumedDeltaIDs,
		topoUpdateCount:     len(topoUpdates),
		envPreamble:         envPreamble,
		skillDelta:          skillNotice,
		commitSkills:        commitSkills,
		preWorkspaceSnap:    preWorkspaceSnap,
	}

	turnInput := contracts.TurnInput{
		TurnID:        newTurnID,
		Prompt:        harnessPrompt,
		Mentions:      mentions,
		Attachments:   turnAttachments,
		ModelProvider: modelProvider,
		ModelID:       modelID,
	}

	// 1. 先与底层驱动完成无损热交接；若对端在交接前拒收，旧回合与 WAITING_ASYNC 保持丝毫无损。
	handoffCtx, handoffCancel := withBoundedTimeout(ctx, defaultControlRPCTimeout)
	handoffRes, err := handoffer.HandoffAsyncWaitTurn(handoffCtx, oldTurnID, turnInput)
	handoffCancel()
	if err != nil {
		var inFlight *contracts.AsyncWaitHandoffInFlightError
		if errors.As(err, &inFlight) && inFlight != nil && inFlight.WaitCh != nil {
			// Prompt 2 已在途但调用方等待窗口先到期：交由 Actor 单线程主循环后台异步收敛，绝不分裂状态（Q-01）。
			a.pendingAsyncHandoff = pending
			a.idemp.Put(cmdID, cmdAckRecord{
				seq:            a.session.LatestSeq,
				turnID:         newTurnID,
				message:        "async wait turn handoff still in flight",
				disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_UNSPECIFIED,
				operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_UNKNOWN,
				stateRevision:  a.delivery.queueRevision,
			})
			handoffID := pending.handoffID
			waitCh := inFlight.WaitCh
			stopCh := a.stopCh
			doneCh := a.asyncHandoffDoneCh
			go func() {
				select {
				case ev := <-waitCh:
					select {
					case doneCh <- asyncHandoffCompletion{handoffID: handoffID, result: ev.Result, err: ev.Err}:
					case <-stopCh:
					}
				case <-stopCh:
				}
			}()
			cause := inFlight.Cause
			if cause == nil {
				cause = context.DeadlineExceeded
			}
			return nil, mapDomainError(cause)
		}
		a.discardPreHandoffWorkspaceSnapshot(preWorkspaceSnap)
		return nil, mapDomainError(err)
	}

	return a.commitAsyncWaitTurnHandoff(pending, handoffRes)
}

// handleLateAsyncHandoffCompletion 在 Actor 主循环中收敛超时后在途热交接的最终回执（Q-01）。
func (a *SessionActor) handleLateAsyncHandoffCompletion(done asyncHandoffCompletion) {
	pending := a.pendingAsyncHandoff
	if pending == nil || pending.handoffID != done.handoffID {
		return
	}
	a.pendingAsyncHandoff = nil

	if done.err != nil {
		a.discardPreHandoffWorkspaceSnapshot(pending.preWorkspaceSnap)
		a.idemp.Put(pending.cmdID, cmdAckRecord{
			seq:            a.session.LatestSeq,
			turnID:         "",
			message:        done.err.Error(),
			disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_UNSPECIFIED,
			operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_REJECTED,
			stateRevision:  a.delivery.queueRevision,
		})
		slog.Warn("late async wait turn handoff failed; old turn preserved",
			"session_id", a.sessionID,
			"old_turn_id", pending.oldTurnID,
			"new_turn_id", pending.newTurnID,
			"error", sanitizeLogError(done.err),
		)
		return
	}

	if _, err := a.commitAsyncWaitTurnHandoff(pending, done.result); err != nil {
		slog.Error("late async wait turn handoff atomic commit failed",
			"session_id", a.sessionID,
			"old_turn_id", pending.oldTurnID,
			"new_turn_id", pending.newTurnID,
			"error", sanitizeLogError(err),
		)
	}
}

// commitAsyncWaitTurnHandoff 通过单事务 ACID 持久化一次性完成旧轮结算与新轮落盘，
// 仅在持久化成功后整体推进 Actor 内存态与多端事件扇出（Q-02 / Q-06 / Q-14 / Q-15）。
func (a *SessionActor) commitAsyncWaitTurnHandoff(
	pending *pendingAsyncTurnHandoff,
	handoffRes contracts.TurnHandoffResult,
) (*corev1.SendSessionCommandResponse, error) {
	persistCtx, persistCancel := a.actorPersistContext()
	defer persistCancel()

	oldTurnID := pending.oldTurnID
	newTurnID := pending.newTurnID
	nowMs := time.Now().UnixMilli()
	if a.session.UpdatedUnixMs > nowMs {
		nowMs = a.session.UpdatedUnixMs
	}

	// 1. 构造旧回合结算事件与助手收尾消息（此处仅读取不改写 Actor 不可逆状态）。
	var (
		turnUsageProto *corev1.UsageMetrics
		settledDelta   *contracts.UsageTotals
	)
	if handoffRes.PrevTurnUsage != nil {
		turnUsageProto = handoffRes.PrevTurnUsage.ToProto()
		if !a.turnUsageEmitted {
			settledDelta = handoffRes.PrevTurnUsage
		}
	}
	calibratedCW := a.lastContextWindow.Clone()
	if handoffRes.PrevContextWindow != nil {
		calibratedCW = a.calibrateContextWindow(persistCtx, handoffRes.PrevContextWindow)
	}
	if calibratedCW != nil {
		a.attachContextComposition(persistCtx, calibratedCW, true)
	}
	var ctxWinProto *corev1.ContextWindowMetrics
	if calibratedCW != nil {
		ctxWinProto = calibratedCW.ToProto()
	}

	finalStatus := corev1.TurnStatus_TURN_STATUS_COMPLETED
	emptyTurn := ""
	undoCount := a.session.UndoCount
	settleStatusUpd := &contracts.SessionStatusUpdate{
		ActiveTurnID:  &emptyTurn,
		TurnStatus:    &finalStatus,
		UndoCount:     &undoCount,
		UsageDelta:    settledDelta,
		UpdatedUnixMs: nowMs,
	}
	extSessionID := a.session.ExternalSessionID
	if handoffRes.Handle.ExternalSessionID != "" {
		extSessionID = handoffRes.Handle.ExternalSessionID
	}
	if extSessionID != "" {
		extIDCopy := extSessionID
		settleStatusUpd.ExternalSessionID = &extIDCopy
	}

	a.emitSyntheticNativeToolFallbacks(persistCtx, oldTurnID, nowMs)
	// 不提前清空 a.acc，先拷贝生成旧轮助手收尾消息；事务落盘成功后再清空。
	assistantMsg := a.acc.snapshot(a.sessionID, a.session.LatestSeq+1, nowMs)
	settleFrame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          oldTurnID,
		Event: &corev1.SessionServerFrame_TurnSettled{
			TurnSettled: &corev1.TurnSettledEvent{
				Status:        finalStatus,
				TurnUsage:     turnUsageProto,
				UndoCount:     a.session.UndoCount,
				ContextWindow: ctxWinProto,
			},
		},
	}

	// 2. 构造新回合 user_turn_committed 事件、用户消息与运行段记录。
	commitFrame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          newTurnID,
		Event: &corev1.SessionServerFrame_UserTurnCommitted{
			UserTurnCommitted: &corev1.UserTurnCommittedEvent{
				MessageId:   pending.msgID,
				ClientCmdId: pending.cmdID,
				ClientId:    pending.client.ID,
				Prompt:      pending.effectiveUserPrompt,
				Mentions:    pending.mentions,
				Attachments: pending.storedAttachments,
			},
		},
	}

	userBlocks := make([]*corev1.ContentBlock, 0, 1+len(pending.storedAttachments))
	if pending.effectiveUserPrompt != "" || len(pending.storedAttachments) == 0 {
		userBlocks = append(userBlocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Text{
				Text: &corev1.TextContentBlock{Text: pending.effectiveUserPrompt},
			},
		})
	}
	for _, attBlock := range pending.storedAttachments {
		userBlocks = append(userBlocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Attachment{
				Attachment: attBlock,
			},
		})
	}
	userMsg := &contracts.StoredMessage{
		MessageID:     pending.msgID,
		SessionID:     a.sessionID,
		TurnID:        newTurnID,
		Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks:        userBlocks,
		CreatedUnixMs: nowMs,
	}
	var turnSegment *contracts.TurnSegmentRecord
	if a.activeSegmentID > 0 {
		effectiveProvider := contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
		userMsg.SegmentID = a.activeSegmentID
		userMsg.SegmentProviderID = effectiveProvider
		userMsg.SegmentHarnessKind = a.session.HarnessKind
		turnSegment = &contracts.TurnSegmentRecord{
			SessionID:     a.sessionID,
			TurnID:        newTurnID,
			SegmentID:     a.activeSegmentID,
			ProviderID:    effectiveProvider,
			AccountID:     contracts.NormalizeAccountID(a.session.AccountID),
			HarnessKind:   a.session.HarnessKind,
			ModelProvider: pending.modelProvider,
			ModelID:       pending.modelID,
			CreatedUnixMs: nowMs,
		}
	}

	// 3. 单事务 ACID 持久化：旧轮结算 + 新轮提交 + Segment 登记 + 精确上下文增量消费。
	var (
		settleSeq uint64
		commitSeq uint64
	)
	if a.store != nil {
		settlePayload, _ := proto.Marshal(settleFrame)
		commitPayload, _ := proto.Marshal(commitFrame)
		settleStoredEv := &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          oldTurnID,
			EventType:       "turn_settled",
			TimestampUnixMs: nowMs,
			Frame:           settleFrame,
			PayloadBytes:    settlePayload,
		}
		commitStoredEv := &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          newTurnID,
			EventType:       "user_turn_committed",
			TimestampUnixMs: nowMs,
			Frame:           commitFrame,
			PayloadBytes:    commitPayload,
		}
		if hs, ok := a.store.(contracts.HandoffTurnStore); ok && hs != nil {
			res, txErr := hs.CommitHandoffTurnTx(persistCtx, contracts.CommitHandoffTurnParams{
				SessionID:          a.sessionID,
				SettleEvent:        settleStoredEv,
				SettleMessage:      assistantMsg,
				SettleStatusUpdate: settleStatusUpd,
				CommitTurn: contracts.CommitTurnParams{
					SessionID:       a.sessionID,
					TurnID:          newTurnID,
					ClientCmdID:     pending.cmdID,
					ClientID:        pending.client.ID,
					Message:         userMsg,
					Event:           commitStoredEv,
					TimestampUnixMs: nowMs,
				},
				TurnSegment:             turnSegment,
				ConsumedContextDeltaIDs: pending.consumedDeltaIDs,
			})
			if txErr != nil {
				a.discardPreHandoffWorkspaceSnapshot(pending.preWorkspaceSnap)
				return nil, mapDomainError(txErr)
			}
			settleSeq = res.SettleSeq
			commitSeq = res.CommitSeq
		} else {
			var err error
			settleSeq, err = a.store.AppendEventTx(persistCtx, a.sessionID, settleStoredEv, assistantMsg, settleStatusUpd)
			if err != nil {
				a.discardPreHandoffWorkspaceSnapshot(pending.preWorkspaceSnap)
				return nil, mapDomainError(err)
			}
			commitSeq, err = a.store.CommitTurnTx(persistCtx, contracts.CommitTurnParams{
				SessionID:       a.sessionID,
				TurnID:          newTurnID,
				ClientCmdID:     pending.cmdID,
				ClientID:        pending.client.ID,
				Message:         userMsg,
				Event:           commitStoredEv,
				TimestampUnixMs: nowMs,
			})
			if err != nil {
				a.discardPreHandoffWorkspaceSnapshot(pending.preWorkspaceSnap)
				return nil, mapDomainError(err)
			}
			if turnSegment != nil {
				if cs, ok := a.store.(contracts.ContinuationStore); ok && cs != nil {
					if segErr := cs.RecordTurnSegment(persistCtx, *turnSegment); segErr != nil {
						a.discardPreHandoffWorkspaceSnapshot(pending.preWorkspaceSnap)
						return nil, mapDomainError(segErr)
					}
				}
			}
			if len(pending.consumedDeltaIDs) > 0 {
				if sel, ok := a.store.(interface {
					ConsumeContextDeltasByIDs(context.Context, string, string, []string) error
				}); ok {
					_ = sel.ConsumeContextDeltasByIDs(persistCtx, a.sessionID, newTurnID, pending.consumedDeltaIDs)
				} else {
					_ = a.store.ConsumeContextDeltas(persistCtx, a.sessionID, newTurnID)
				}
			}
		}
	} else {
		settleSeq = a.session.LatestSeq + 1
		commitSeq = settleSeq + 1
	}

	// 4. 数据库已 100% 原子落盘：现在一次性推进 Actor 内存状态、回退检查点、事件扇出与回调。
	settleFrame.Seq = settleSeq
	commitFrame.Seq = commitSeq

	if settledDelta != nil {
		a.session.Usage.InputTokens += settledDelta.InputTokens
		a.session.Usage.OutputTokens += settledDelta.OutputTokens
		a.session.Usage.CacheReadTokens += settledDelta.CacheReadTokens
		a.session.Usage.CacheWriteTokens += settledDelta.CacheWriteTokens
		a.session.Usage.ThoughtTokens += settledDelta.ThoughtTokens
		a.session.Usage.CostUSD += settledDelta.CostUSD
	}
	a.setLastContextWindow(calibratedCW)
	if assistantMsg != nil {
		assistantMsg.Seq = settleSeq
		a.recordAssistantCommittedInContextTracker(persistCtx, assistantMsg)
	}
	userMsg.Seq = commitSeq
	a.recordUserTurnInContextTracker(userMsg, pending.envPreamble, pending.skillDelta)
	if extSessionID != "" {
		a.session.ExternalSessionID = extSessionID
	}

	handoffEditDiff := a.finalizeRollbackAfterTurn(persistCtx, oldTurnID, false)
	a.stagePendingRedoStackBeforeCommit(persistCtx)
	a.lastSettledTurnID = oldTurnID
	a.endComputerTurn(persistCtx, oldTurnID, "turn_handoff_"+newTurnID)
	a.standbyBrowserTurn(persistCtx, "turn_handoff_"+newTurnID)
	a.releaseArtifactTurnLocks(oldTurnID, "turn_handoff_"+newTurnID)
	if a.nativeTools != nil {
		a.nativeTools.Reset()
	}
	if len(a.activeTurnAskQuestionToolIDs) > 0 {
		if a.priorAskQuestionToolIDs == nil {
			a.priorAskQuestionToolIDs = make(map[string]struct{}, len(a.activeTurnAskQuestionToolIDs))
		}
		for id := range a.activeTurnAskQuestionToolIDs {
			a.priorAskQuestionToolIDs[id] = struct{}{}
		}
	}

	// 保留所有活跃外部子代理与后台异步任务，并将旧回合归属与继承标记无损迁移至新回合。
	a.migrateAsyncWaitersAcrossHandoff(oldTurnID, newTurnID)
	a.syncExternalSubagentsMirror()

	// 推进至新回合运行态，复用热交接前预采集的干净工作区文件基线快照（Q-06）。
	a.session.LatestSeq = commitSeq
	a.prepareRollbackForHandoffTurn(persistCtx, newTurnID, commitSeq, pending.preWorkspaceSnap)
	a.session.ActiveTurnID = newTurnID
	a.setActiveTurnID(newTurnID)
	a.session.TurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	a.session.UpdatedUnixMs = nowMs
	a.acc.reset(newTurnID)
	a.turnUsageEmitted = false
	a.activeToolCalls = make(map[string]struct{})
	a.beginEditDiffTurnTracking(persistCtx, nowMs)
	a.toolStartUnixMs = make(map[string]int64)
	a.toolStartSeq = 0
	a.mainToolStartOrder = nil
	a.waitingDecisionToolStartSeq = 0
	a.boundApprovalToolCallIDs = make(map[string]string)
	a.harnessApprovalIDs = make(map[string]struct{})
	a.resetTurnForegroundTracking(nowMs, true)
	if a.collectTurnBlockingAsyncWaiters(nowMs) != nil {
		a.turnDispatchedAsyncWaiter = true
	}
	a.activeTurnAskQuestionToolIDs = make(map[string]struct{})
	a.activeTurnPrevWaitingForDecision = false
	a.activeTurnPrevWaitingDecisionTurnID = ""
	a.waitingForDecision = false
	a.waitingDecisionTurnID = ""
	a.promptSuggestion = ""
	a.promptSuggestionTurnID = ""
	if a.pendingArchive != nil && a.pendingArchive.turnID != newTurnID {
		a.setPendingArchiveLocked(nil)
		a.emitTurnEndArchiveNoticeLocked(persistCtx, newTurnID, "info", "turn_end_archive_aborted_queue", nil)
	}
	a.consumeTopologyUpdates(pending.topoUpdateCount)
	if pending.commitSkills != nil {
		pending.commitSkills()
	}

	// 按严格单调 seq 先扇出旧回合 turn_settled，再扇出新回合 user_turn_committed。
	a.recordAndFanout(settleFrame)
	a.recordAndFanout(commitFrame)
	a.publishRuntimeStateChanged()
	a.idemp.Put(pending.cmdID, cmdAckRecord{
		seq:            commitSeq,
		turnID:         newTurnID,
		message:        "turn accepted",
		disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
		operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
		stateRevision:  a.delivery.queueRevision,
	})

	if a.noticeBus != nil {
		a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:       a.sessionID,
			Action:          "turn_started",
			Title:           a.session.Title,
			TurnStatus:      a.session.TurnStatus,
			LatestSeq:       commitSeq,
			ForegroundPhase: a.foregroundPhase,
			EditDiff:        handoffEditDiff,
		})
	}
	if a.onAutomationTurnSettled != nil && oldTurnID != "" {
		cb := a.onAutomationTurnSettled
		sid := a.sessionID
		tid := oldTurnID
		go cb(context.Background(), sid, tid, finalStatus, "")
	}
	if a.parentSessionID != "" && a.SubSessionState() != contracts.SubSessionStateRunning {
		a.session.SubSessionState = contracts.SubSessionStateRunning
		a.SetSubSessionState(contracts.SubSessionStateRunning)
		if a.onSubSessionStateChanged != nil {
			a.onSubSessionStateChanged(a.sessionID, a.parentSessionID, contracts.SubSessionStateRunning, a.session.Title, "")
		}
	}

	a.delivery.boundary.segment = ""
	a.delivery.boundary.stopping = ""
	a.delivery.boundary.provider, a.delivery.boundary.model = pending.modelProvider, pending.modelID
	a.drainingTurnID = ""

	return &corev1.SendSessionCommandResponse{
		Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:            commitSeq,
		TurnId:         newTurnID,
		Message:        "turn accepted",
		Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
		OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
		StateRevision:  a.delivery.queueRevision,
		ClientCmdId:    pending.cmdID,
	}, nil
}
