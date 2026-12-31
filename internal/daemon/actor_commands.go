package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有客户端控制指令路由与处理器
// ==============================

func isSegmentGuardedWriteCommand(req *corev1.SendSessionCommandRequest) bool {
	if req == nil {
		return false
	}
	switch req.Command.(type) {
	case *corev1.SendSessionCommandRequest_SubmitTurn,
		*corev1.SendSessionCommandRequest_DeliverTurn,
		*corev1.SendSessionCommandRequest_Steer,
		*corev1.SendSessionCommandRequest_FollowUp,
		*corev1.SendSessionCommandRequest_SetConfigOption,
		*corev1.SendSessionCommandRequest_SlashCommand,
		*corev1.SendSessionCommandRequest_RunQuickShell,
		*corev1.SendSessionCommandRequest_ContinueQuickShell:
		return true
	default:
		return false
	}
}

func (a *SessionActor) checkContinuationCommandAdmission(req *corev1.SendSessionCommandRequest) error {
	if a.continuationReadOnly {
		return status.Error(codes.FailedPrecondition, "session continuation state requires read-only reconciliation")
	}
	if a.continuationOp != nil {
		switch req.Command.(type) {
		case *corev1.SendSessionCommandRequest_SubmitTurn,
			*corev1.SendSessionCommandRequest_DeliverTurn,
			*corev1.SendSessionCommandRequest_Steer,
			*corev1.SendSessionCommandRequest_FollowUp,
			*corev1.SendSessionCommandRequest_SetConfigOption,
			*corev1.SendSessionCommandRequest_SlashCommand,
			*corev1.SendSessionCommandRequest_ClearQueue,
			*corev1.SendSessionCommandRequest_ManageDelivery,
			*corev1.SendSessionCommandRequest_RunQuickShell,
			*corev1.SendSessionCommandRequest_ContinueQuickShell:
			if a.continuationOp.reconcileRequired {
				return status.Errorf(codes.FailedPrecondition, "%s: continuation delivery outcome is pending reconciliation", corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_RECONCILE_PENDING.String())
			}
			return status.Errorf(codes.FailedPrecondition, "%s: continuation switch is in progress", corev1.ContinuationErrorCode_CONTINUATION_ERROR_CODE_SESSION_BUSY.String())
		}
	}
	expectedSeg := req.GetExpectedSegmentId()
	if expectedSeg > 0 && a.activeSegmentID > 0 && expectedSeg != a.activeSegmentID {
		return status.Errorf(codes.FailedPrecondition, "expected_segment_id %d does not match active segment %d", expectedSeg, a.activeSegmentID)
	}
	if expectedSeg == 0 && a.segmentCount > 1 && isSegmentGuardedWriteCommand(req) {
		return status.Error(codes.FailedPrecondition, "session has switched channels; client must provide expected_segment_id")
	}
	return nil
}

func (a *SessionActor) handleCommand(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	if a.evicting {
		return nil, errActorEvicting
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if err := a.checkContinuationCommandAdmission(req); err != nil {
		return nil, err
	}
	if err := a.checkControlModeAdmission(req, client); err != nil {
		return nil, err
	}
	a.touchActivity()
	cmdID := req.GetClientCmdId()

	// 投递按持久化的身份和原文判重；不能直接套用仅按命令 ID 命中的普通缓存。
	switch req.Command.(type) {
	case *corev1.SendSessionCommandRequest_DeliverTurn:
		return a.handleDeliverTurn(ctx, req, client)
	case *corev1.SendSessionCommandRequest_ManageDelivery:
		if strings.TrimSpace(cmdID) == "" {
			return nil, status.Error(codes.InvalidArgument, "client_cmd_id is required for delivery management")
		}
		return a.manageDelivery(ctx, cmdID, client, req.GetManageDelivery())
	case *corev1.SendSessionCommandRequest_Steer, *corev1.SendSessionCommandRequest_FollowUp:
		if strings.TrimSpace(cmdID) == "" {
			return nil, status.Error(codes.InvalidArgument, "client_cmd_id is required for delivery")
		}
		if a.delivery.store != nil || !a.usesHostTurnQueue() {
			return a.acceptDelivery(ctx, req, client)
		}
	}

	// 1. 幂等校验（检查最近 1024 条 client_cmd_id 环形表）。
	// 受控 Computer Use 轮次严禁走“重复命令返回旧回合”路径，必须显式校验唯一性与空闲态。
	if computerTurnSubmissionFromContext(ctx) != nil {
		if strings.TrimSpace(cmdID) == "" {
			return nil, status.Error(codes.InvalidArgument, "client_cmd_id is required for computer turn")
		}
		if _, dup := a.idemp.Get(cmdID); dup {
			return nil, status.Error(codes.AlreadyExists, "duplicate computer turn command id")
		}
		if a.session.ActiveTurnID != "" {
			return nil, mapDomainError(contracts.ErrComputerBusy)
		}
	}
	if prev, dup := a.idemp.Get(cmdID); dup {
		if prev.manageID != "" {
			return nil, status.Error(codes.AlreadyExists, "command id used for delivery management")
		}
		return &corev1.SendSessionCommandResponse{
			Status:             corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
			Seq:                prev.seq,
			TurnId:             prev.turnID,
			Message:            prev.message,
			ResolvedByClientId: prev.resolvedByClientID,
			ClearedSteering:    append([]string(nil), prev.clearedSteering...),
			ClearedFollowUp:    append([]string(nil), prev.clearedFollowUp...),
			OperationId:        prev.operationID,
			DeliveryId:         prev.deliveryID,
			Disposition:        prev.disposition,
			OperationState:     prev.operationState,
			StateRevision:      prev.stateRevision,
			ClientCmdId:         cmdID,
			ApprovalExecution:   cloneApprovalExecution(prev.approvalExecution),
			RestoredAttachments: cloneTurnAttachments(prev.restoredAttachments),
		}, nil
	}

	switch cmd := req.Command.(type) {
	case *corev1.SendSessionCommandRequest_SubmitTurn:
		if a.canHandoffAsyncWaitTurn() {
			if a.canHandoffAsyncWaitTurnForCommand(cmd.SubmitTurn) {
				if handoffer, ok := a.harness.(contracts.AsyncWaitTurnHandoffer); ok && handoffer.CanHandoffAsyncWaitTurn(a.session.ActiveTurnID) {
					a.recordClientLocale(ctx)
					return a.handleAsyncWaitTurnHandoff(ctx, cmdID, client, cmd.SubmitTurn, handoffer)
				}
			}
			if a.canNativeSteerDuringAsyncWait(cmd.SubmitTurn) {
				a.recordClientLocale(ctx)
				return a.acceptAsyncWaitNativeSteer(ctx, cmdID, client, cmd.SubmitTurn)
			}
		}
		if a.pendingWakeTurn != nil || (a.session.ActiveTurnID != "" && (a.delivery.store != nil || len(a.delivery.steering) > 0)) {
			return nil, errorWithReason(codes.FailedPrecondition, "SESSION_RUNNING", "turn already running; use steer or follow_up")
		}
		return a.handleSubmitTurn(ctx, cmdID, client, cmd.SubmitTurn)
	case *corev1.SendSessionCommandRequest_Steer, *corev1.SendSessionCommandRequest_FollowUp:
		// 仅无持久化投递的宿主队列走这里，使用上方普通命令幂等缓存。
		text, target := req.GetFollowUp().GetText(), req.GetFollowUp().GetExpectedTurnId()
		_, priority := cmd.(*corev1.SendSessionCommandRequest_Steer)
		if priority {
			text, target = req.GetSteer().GetText(), req.GetSteer().GetExpectedTurnId()
		}
		if strings.TrimSpace(text) == "" {
			return nil, errorWithReason(codes.InvalidArgument, "INVALID_ARGUMENT", "delivery text is required")
		}
		if target != "" && target != a.session.ActiveTurnID {
			return nil, errorWithReason(codes.FailedPrecondition, "TURN_CHANGED", "delivery target is no longer active")
		}
		a.recordClientLocale(ctx)
		return a.enqueueTurn(ctx, queuedTurn{commandID: cmdID, client: client, text: text, priority: priority})
	case *corev1.SendSessionCommandRequest_ClearQueue:
		return a.handleClearQueue(ctx, cmdID, cmd.ClearQueue)
	case *corev1.SendSessionCommandRequest_Interrupt:
		return a.handleInterrupt(ctx, cmdID, client, cmd.Interrupt)
	case *corev1.SendSessionCommandRequest_ResolveApproval:
		return a.handleResolveApproval(ctx, cmdID, client, cmd.ResolveApproval)
	case *corev1.SendSessionCommandRequest_SlashCommand:
		return a.handleSlashCommand(ctx, cmdID, client, cmd.SlashCommand)
	case *corev1.SendSessionCommandRequest_SetConfigOption:
		return a.handleSetConfigOption(ctx, cmdID, cmd.SetConfigOption)
	case *corev1.SendSessionCommandRequest_CancelSubagent:
		return a.handleCancelSubagent(ctx, cmdID, cmd.CancelSubagent)
	case *corev1.SendSessionCommandRequest_TakeoverSession:
		return a.handleTakeoverSession(ctx, cmdID, client, cmd.TakeoverSession)
	case *corev1.SendSessionCommandRequest_ReleaseSessionControl:
		return a.handleReleaseSessionControl(ctx, cmdID, client, cmd.ReleaseSessionControl)
	case *corev1.SendSessionCommandRequest_CancelPendingArchive:
		return a.handleCancelPendingArchive(ctx, cmdID, cmd.CancelPendingArchive)
	case *corev1.SendSessionCommandRequest_RunQuickShell:
		return a.handleRunQuickShell(ctx, cmdID, client, cmd.RunQuickShell)
	case *corev1.SendSessionCommandRequest_ContinueQuickShell:
		return a.handleContinueQuickShell(ctx, cmdID, client, cmd.ContinueQuickShell)
	default:
		return nil, status.Error(codes.InvalidArgument, "command payload is required")
	}
}

func (a *SessionActor) handleCancelPendingArchive(ctx context.Context, cmdID string, _ *corev1.CancelPendingArchiveCommand) (*corev1.SendSessionCommandResponse, error) {
	hadPending := a.pendingArchive != nil
	if hadPending {
		a.clearPendingArchiveLocked(true, ctx, "info", "turn_end_archive_cancelled", nil)
	} else {
		a.publishRuntimeStateChanged()
	}
	msg := "pending turn-end archive cancelled"
	if !hadPending {
		msg = "no pending turn-end archive"
	}
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     a.session.LatestSeq,
		turnID:  a.session.ActiveTurnID,
		message: msg,
	})
	return &corev1.SendSessionCommandResponse{
		Status:      corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:         a.session.LatestSeq,
		TurnId:      a.session.ActiveTurnID,
		Message:     msg,
		ClientCmdId: cmdID,
	}, nil
}

func (a *SessionActor) handleCancelSubagent(ctx context.Context, cmdID string, cmd *corev1.CancelSubagentCommand) (*corev1.SendSessionCommandResponse, error) {
	subID := strings.TrimSpace(cmd.GetSubagentId())
	if subID == "" {
		return nil, status.Error(codes.InvalidArgument, "subagent_id is required")
	}
	if a.harness == nil {
		return nil, status.Error(codes.FailedPrecondition, "session harness is not active")
	}
	ctrl, ok := a.harness.(contracts.SubagentControllableSession)
	if !ok || ctrl == nil {
		return nil, status.Error(codes.Unimplemented, "harness does not support cancelling subagents")
	}
	cancelCtx, cancelTimeout := withBoundedTimeout(ctx, defaultControlRPCTimeout)
	defer cancelTimeout()
	if err := ctrl.CancelSubagent(cancelCtx, subID); err != nil {
		return nil, mapDomainError(err)
	}
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     a.session.LatestSeq,
		turnID:  a.session.ActiveTurnID,
		message: "subagent cancelled",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     a.session.LatestSeq,
		TurnId:  a.session.ActiveTurnID,
		Message: "subagent cancelled",
	}, nil
}

type pendingWakeTurn struct {
	turnID                  string
	cmdID                   string
	seq                     uint64
	turnInput               contracts.TurnInput
	modelProvider           string
	modelID                 string
	hasPendingContextDeltas bool
	commitSkills            func()
	prevWaitingForDecision  bool
	deliveryIDs             []string
	cancel                  context.CancelFunc
}

type wakeTurnDispatchResult struct {
	turnID  string
	cmdID   string
	seq     uint64
	wakeErr error
}

func (a *SessionActor) startAsyncWakeForPendingTurn(pending *pendingWakeTurn) {
	if pending == nil {
		return
	}
	wakeCtx, wakeCancel := a.contextWithStopNoTimeout()
	pending.cancel = wakeCancel
	turnID := pending.turnID
	cmdID := pending.cmdID
	seq := pending.seq
	go func() {
		err := a.EnsureHarness(wakeCtx)
		select {
		case a.wakeDispatchCh <- wakeTurnDispatchResult{
			turnID:  turnID,
			cmdID:   cmdID,
			seq:     seq,
			wakeErr: err,
		}:
		case <-a.doneCh:
		}
	}()
}

func (a *SessionActor) handleWakeTurnDispatchResult(res wakeTurnDispatchResult) {
	pending := a.pendingWakeTurn
	if pending == nil || pending.turnID != res.turnID || a.session.ActiveTurnID != res.turnID {
		return
	}
	a.pendingWakeTurn = nil
	if pending.cancel != nil {
		pending.cancel()
	}

	failPendingTurn := func(err error) {
		errMsg := "harness session is not initialized"
		if err != nil {
			errMsg = err.Error()
		}
		a.idemp.Put(pending.cmdID, cmdAckRecord{
			seq:            pending.seq,
			turnID:         pending.turnID,
			message:        errMsg,
			disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
			operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_FAILED,
			stateRevision:  a.delivery.queueRevision,
		})
		a.publishRuntimeStateChanged()
		a.handleHarnessEvent(contracts.CanonicalEvent{
			Kind:                       contracts.CanonicalEventTurnSettled,
			TurnID:                     pending.turnID,
			TurnStatus:                 corev1.TurnStatus_TURN_STATUS_FAILED,
			ErrorMessage:               errMsg,
			PreserveWaitingForDecision: pending.prevWaitingForDecision,
			TimestampUnixMs:            time.Now().UnixMilli(),
		})
	}

	if res.wakeErr != nil || a.harness == nil {
		failPendingTurn(res.wakeErr)
		return
	}

	// 唤醒完成，广播权威运行态从 WAKING 切至 ACTIVE。
	a.publishRuntimeStateChanged()

	ctx, cancel := a.contextWithStop(defaultControlRPCTimeout)
	defer cancel()

	turnInput := pending.turnInput
	modelProvider := pending.modelProvider
	modelID := pending.modelID
	startTurn := a.harness.StartTurn
	if preparer, ok := a.harness.(contracts.TurnPreparer); ok {
		if modelProvider == "" && modelID == "" {
			modelProvider, modelID = a.session.ModelProvider, a.session.ModelID
		}
		prepared, err := preparer.PrepareTurn(ctx, modelProvider, modelID)
		if err != nil {
			failPendingTurn(err)
			return
		}
		modelProvider, modelID, startTurn = prepared.ModelProvider, prepared.ModelID, prepared.Start
		turnInput.ModelProvider = modelProvider
		turnInput.ModelID = modelID
	} else {
		if modelProvider == "" {
			modelProvider = a.session.ModelProvider
		}
		if modelID == "" {
			modelID = a.session.ModelID
		}
		modelProvider, modelID = normalizeSessionModelPair(a.session.HarnessKind, modelProvider, modelID)
		turnInput.ModelProvider = modelProvider
		turnInput.ModelID = modelID
	}

	a.delivery.boundary.provider, a.delivery.boundary.model = modelProvider, modelID

	var (
		handle contracts.TurnHandle
		err    error
	)
	if len(pending.deliveryIDs) > 0 && !a.deliveryScopeCurrent() {
		err = fmt.Errorf("%w: delivery scope changed before start", contracts.ErrPreconditionFailed)
	} else {
		handle, err = startTurn(ctx, turnInput)
		if err != nil && errors.Is(err, contracts.ErrPreconditionFailed) && a.drainingTurnID != "" {
			for range 8 {
				select {
				case <-ctx.Done():
					err = ctx.Err()
				case <-time.After(50 * time.Millisecond):
					retryCtx, retryCancel := a.contextWithStop(defaultControlRPCTimeout)
					handle, err = startTurn(retryCtx, turnInput)
					retryCancel()
				}
				if err == nil || !errors.Is(err, contracts.ErrPreconditionFailed) {
					break
				}
			}
		}
		if err == nil {
			a.drainingTurnID = ""
		}
	}
	if err != nil {
		failPendingTurn(err)
		return
	}

	if pending.hasPendingContextDeltas && a.store != nil {
		_ = a.store.ConsumeContextDeltas(ctx, a.sessionID, pending.turnID)
	}
	if pending.commitSkills != nil {
		pending.commitSkills()
	}
	if handle.ExternalSessionID != "" {
		a.session.ExternalSessionID = handle.ExternalSessionID
	}
}

func (a *SessionActor) handleSubmitTurn(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.SubmitTurnCommand, deliveryIDs ...string) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil || (strings.TrimSpace(cmd.GetPrompt()) == "" && len(cmd.GetAttachments()) == 0) {
		return nil, status.Error(codes.InvalidArgument, "prompt or attachments is required")
	}
	a.recordClientLocale(ctx)
	deferWakeAfterCommit := false
	if a.harness == nil {
		if a.onEnsureHarness == nil {
			return nil, status.Error(codes.FailedPrecondition, "harness session is not initialized")
		}
		// 受控 Computer Use 回合或带附件的非阻塞 ask_question 预检回复（BUG 0159）保持同步唤醒后再提交；
		// 常规对话发消息直接先落库并立即向前端返回 ACCEPTED，再在后台异步单飞激活 Harness 后继续派发。
		if computerTurnSubmissionFromContext(ctx) != nil || (a.waitingForDecision && len(cmd.GetAttachments()) > 0) {
			return nil, errHarnessDormant
		}
		deferWakeAfterCommit = true
	}

	// BUG 0098: 若底层 Harness 因边界停止超时/强杀进入不可复用态（IsUnusable），
	// 自动安全关闭并换代重建新一代干净实例，杜绝整条会话永久报废。
	if a.harness != nil && isHarnessUnusable(a.harness) && a.onReopenHarness != nil {
		a.pauseDeliveries()
		if _, reopenErr := a.reopenHarnessInPlace(ctx, ""); reopenErr != nil {
			return nil, mapDomainError(reopenErr)
		}
	}

	computerSub := computerTurnSubmissionFromContext(ctx)
	if computerSub != nil {
		if a.parentSessionID != "" || a.subSessionDepth > 0 || a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			return nil, mapDomainError(contracts.ErrComputerCallerUnauthorized)
		}
		if a.session.ActiveTurnID != "" || a.drainingTurnID != "" || len(a.activeToolCalls) > 0 || a.hasPendingApprovalsInLoop() || a.pendingModeSwitch != nil || a.pendingWorkspaceSync != nil {
			return nil, mapDomainError(contracts.ErrComputerBusy)
		}
	}

	if a.pendingWakeTurn != nil || (a.usesHostTurnQueue() && a.session.ActiveTurnID != "") {
		return nil, status.Error(codes.FailedPrecondition, "another turn is running; enqueue the message instead")
	}
	modelProvider, modelID := normalizeSessionModelPair(a.session.HarnessKind, cmd.GetModelProvider(), cmd.GetModelId())
	var startTurn func(context.Context, contracts.TurnInput) (contracts.TurnHandle, error)
	var requested *corev1.RequestedModel
	if a.harness != nil {
		startTurn = a.harness.StartTurn
		if preparer, ok := a.harness.(contracts.TurnPreparer); ok {
			if modelProvider == "" && modelID == "" {
				modelProvider, modelID = a.session.ModelProvider, a.session.ModelID
			}
			prepared, err := preparer.PrepareTurn(ctx, modelProvider, modelID)
			if err != nil {
				return nil, mapDomainError(err)
			}
			modelProvider, modelID, startTurn = prepared.ModelProvider, prepared.ModelID, prepared.Start
			requested = &corev1.RequestedModel{ModelProvider: modelProvider, ModelId: modelID}
		} else {
			if modelProvider == "" {
				modelProvider = a.session.ModelProvider
			}
			if modelID == "" {
				modelID = a.session.ModelID
			}
			modelProvider, modelID = normalizeSessionModelPair(a.session.HarnessKind, modelProvider, modelID)
		}
	} else {
		if modelProvider == "" {
			modelProvider = a.session.ModelProvider
		}
		if modelID == "" {
			modelID = a.session.ModelID
		}
		modelProvider, modelID = normalizeSessionModelPair(a.session.HarnessKind, modelProvider, modelID)
		if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO && (modelProvider != "" || modelID != "") {
			requested = &corev1.RequestedModel{ModelProvider: modelProvider, ModelId: modelID}
		}
	}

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

	nowMs := time.Now().UnixMilli()
	turnID := "turn_" + uuid.NewString()
	msgID := "msg_" + uuid.NewString()

	var (
		computerCred      *contracts.ComputerTurnCredential
		computerAllocated bool
	)
	if computerSub != nil {
		if computerSub.onTurnAllocated == nil {
			return nil, mapDomainError(contracts.ErrComputerUnavailable)
		}
		var allocErr error
		computerCred, allocErr = computerSub.onTurnAllocated(ctx, turnID, a.session.HarnessKind.String())
		if allocErr != nil {
			return nil, mapDomainError(allocErr)
		}
		computerAllocated = true
		a.activeComputerTurnID = turnID
		a.computerToolCalls = make(map[string]string)
		a.nonComputerToolCalls = make(map[string]bool)
	} else if a.parentSessionID == "" && a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO && a.onIssueAutonomousComputerTurn != nil {
		// 自主选窗模式下，顶层 Bamboo 常规回合在总开关开启时自动获取逐轮隔离凭据（严禁子会话继承）。
		if cred, ok := a.onIssueAutonomousComputerTurn(ctx, a.sessionID, turnID); ok && cred != nil {
			computerCred = cred
		}
	}

	// 查询待随本轮用户发言注入的未消费上下文变更（仅拼接到用户消息前，严禁修改 System Prompt 以保护 Prompt Cache）。
	var (
		hasPendingContextDeltas bool
		effectiveUserPrompt     = cmd.GetPrompt()
	)
	if a.store != nil {
		if deltas, derr := a.store.ListPendingContextDeltas(ctx, a.sessionID); derr == nil && len(deltas) > 0 {
			if prefix := FormatContextDeltaPrefix(deltas); prefix != "" {
				hasPendingContextDeltas = true
				if strings.TrimSpace(effectiveUserPrompt) != "" {
					effectiveUserPrompt = prefix + "\n\n" + effectiveUserPrompt
				} else {
					effectiveUserPrompt = prefix
				}
			}
		}
	}

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_UserTurnCommitted{
			UserTurnCommitted: &corev1.UserTurnCommittedEvent{
				MessageId:         msgID,
				ClientCmdId:       cmdID,
				ClientId:          client.ID,
				Prompt:            effectiveUserPrompt,
				Mentions:          cmd.GetMentions(),
				SourceDeliveryIds: deliveryIDs,
				RequestedModel:    requested,
				Attachments:       storedAttachmentBlocks,
			},
		},
	}

	userBlocks := make([]*corev1.ContentBlock, 0, 1+len(storedAttachmentBlocks))
	if effectiveUserPrompt != "" || len(storedAttachmentBlocks) == 0 {
		userBlocks = append(userBlocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Text{
				Text: &corev1.TextContentBlock{Text: effectiveUserPrompt},
			},
		})
	}
	for _, attBlock := range storedAttachmentBlocks {
		userBlocks = append(userBlocks, &corev1.ContentBlock{
			Block: &corev1.ContentBlock_Attachment{
				Attachment: attBlock,
			},
		})
	}

	userMsg := &contracts.StoredMessage{
		MessageID:      msgID,
		SessionID:      a.sessionID,
		TurnID:         turnID,
		Role:           corev1.MessageRole_MESSAGE_ROLE_USER,
		RequestedModel: requested,
		Blocks:         userBlocks,
		CreatedUnixMs:  nowMs,
	}
	if a.activeSegmentID > 0 {
		userMsg.SegmentID = a.activeSegmentID
		userMsg.SegmentProviderID = contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind)
		userMsg.SegmentHarnessKind = a.session.HarnessKind
	}

	// 提前捕获当前是否处于非阻塞 ask_question 决策等待态（BUG 0159）：
	// 若引擎支持提问回复预检（如 ACP）且本轮携带媒体/文件附件，先通过 StartTurn 预检/两段解封，
	// 确认上游接纳后再写入 SQLite 与清零 waitingForDecision，杜绝零输出拒单造成幽灵落库。
	prevWaitingForDecision := a.waitingForDecision
	prevWaitingDecisionTurnID := a.waitingDecisionTurnID
	usePreflightBeforeCommit := !deferWakeAfterCommit && prevWaitingForDecision && len(turnAttachments) > 0 && preflightsDecisionReply(a.harness)

	topoUpdates := a.peekTopologyUpdates()
	isInitialTurnBeforeCommit := a.session.UndoCount == 0 && a.lastCommittedMsgSeq == 0 && strings.TrimSpace(a.session.ExternalSessionID) == ""
	var (
		skillNotice  string
		commitSkills func()
	)
	// design/0095: defer_harness_open 延迟建会的首轮交由后台 ensureSessionHarness 一次性按最新技能状态
	// 生成 SystemPrompt.SkillsSummary 并 AlignSessionBaseline，跳过此处首轮通道 B 彻底杜绝双重注入。
	if !(deferWakeAfterCommit && isInitialTurnBeforeCommit) {
		skillNotice, commitSkills = a.prepareTurnSkillPreamble(ctx)
	}
	harnessPrompt := effectiveUserPrompt
	var (
		preambles    []string
		envPreambles []string
	)
	if len(topoUpdates) > 0 {
		var b strings.Builder
		b.WriteString("[Project Topology Update]\n")
		for _, upd := range topoUpdates {
			b.WriteString("- ")
			b.WriteString(upd)
			b.WriteByte('\n')
		}
		topoStr := strings.TrimSpace(b.String())
		preambles = append(preambles, topoStr)
		envPreambles = append(envPreambles, topoStr)
	}
	if skillNotice != "" {
		preambles = append(preambles, skillNotice)
	}
	if shellRefBlock := a.expandQuickShellReferencesForHarness(ctx, effectiveUserPrompt); shellRefBlock != "" {
		preambles = append(preambles, shellRefBlock)
		envPreambles = append(envPreambles, shellRefBlock)
	}
	if computerAllocated {
		compPreamble := "[Computer Use Authorized Turn]\nThis turn is bound to a single authorized desktop window. Use verdor_computer_* MCP tools rather than shell automation such as osascript. Call verdor_computer_observe first (pass {\"image\": true} when visual inspection is needed or when accessibility nodes are empty). Use verdor_computer_act with semantic ref actions (press/set_value) when nodes exist, or universal window-normalized actions (click/scroll with ratio_x, ratio_y in [0,1], type with value and optional ratio_x/ratio_y, or key) for any custom-rendered app. Call verdor_computer_release when done."
		preambles = append(preambles, compPreamble)
		envPreambles = append(envPreambles, compPreamble)
	} else {
		a.resetComputerTurnState()
	}
	envPreambleStr := strings.Join(envPreambles, "\n\n")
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

	turnInput := contracts.TurnInput{
		TurnID:             turnID,
		Prompt:             harnessPrompt,
		Mentions:           mentions,
		Attachments:        turnAttachments,
		ModelProvider:      modelProvider,
		ModelID:            modelID,
		WaitingForDecision: prevWaitingForDecision,
		ComputerTurnAuth:   computerCred,
	}

	// 模型预检和上下文准备可能耗时；出队事务前再次核对该批受理时的权限范围。
	if len(deliveryIDs) > 0 && !a.deliveryScopeCurrent() {
		if computerAllocated {
			a.endComputerTurn(ctx, turnID, "delivery_scope_changed")
		}
		return nil, status.Error(codes.FailedPrecondition, "queued delivery context changed")
	}

	var (
		handle contracts.TurnHandle
		err    error
	)
	if usePreflightBeforeCommit {
		startCtx, startCancel := withBoundedTimeout(ctx, defaultControlRPCTimeout)
		handle, err = startTurn(startCtx, turnInput)
		startCancel()
		if err != nil {
			if computerAllocated {
				a.endComputerTurn(ctx, turnID, "preflight_rejected")
			}
			// 预检拒单：零落库、零清稿、原样保持 waitingForDecision 并广播权威运行态。
			a.publishRuntimeStateChanged()
			var ce *contracts.CodedError
			if !errors.As(err, &ce) && isPendingQuestionRejectionErrorMessage(err.Error()) {
				return nil, mapDomainError(contracts.WrapCodedError(
					contracts.ErrPreconditionFailed,
					contracts.ReasonSessionPendingQuestionTextOnly,
					err,
					err.Error(),
					nil,
				))
			}
			return nil, mapDomainError(err)
		}
		a.drainingTurnID = ""
	}

	// 若存在未消费的挂起回退分支，在 CommitTurnTx 原子清零 SQLite redo_stack_json 前先暂存快照供后续异步销毁（BUG 0124）。
	a.stagePendingRedoStackBeforeCommit(ctx)
	var seq uint64
	if a.store != nil {
		payloadBytes, _ := proto.Marshal(frame)
		var commitErr error
		seq, commitErr = a.store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			DeliveryIDs: deliveryIDs,
			SessionID:   a.sessionID,
			TurnID:      turnID,
			ClientCmdID: cmdID,
			ClientID:    client.ID,
			Message:     userMsg,
			Event: &contracts.StoredEvent{
				SessionID:       a.sessionID,
				TurnID:          turnID,
				EventType:       "user_turn_committed",
				TimestampUnixMs: nowMs,
				Frame:           frame,
				PayloadBytes:    payloadBytes,
			},
			TimestampUnixMs: nowMs,
		})
		if commitErr != nil {
			if usePreflightBeforeCommit && a.harness != nil {
				intCtx, intCancel := withBoundedTimeout(context.Background(), defaultInterruptRPCTimeout)
				_ = a.harness.Interrupt(intCtx, turnID, "commit_turn_failed")
				intCancel()
			}
			if computerAllocated {
				a.endComputerTurn(ctx, turnID, "commit_turn_failed")
			}
			return nil, mapDomainError(commitErr)
		}
		if a.activeSegmentID > 0 {
			if cs, ok := a.store.(contracts.ContinuationStore); ok && cs != nil {
				if segErr := cs.RecordTurnSegment(ctx, contracts.TurnSegmentRecord{
					SessionID:     a.sessionID,
					TurnID:        turnID,
					SegmentID:     a.activeSegmentID,
					ProviderID:    contracts.ResolveEffectiveProviderID(a.session.ProviderID, a.session.HarnessKind),
					AccountID:     contracts.NormalizeAccountID(a.session.AccountID),
					HarnessKind:   a.session.HarnessKind,
					ModelProvider: modelProvider,
					ModelID:       modelID,
					CreatedUnixMs: nowMs,
				}); segErr != nil {
					if usePreflightBeforeCommit && a.harness != nil {
						intCtx, intCancel := withBoundedTimeout(context.Background(), defaultInterruptRPCTimeout)
						_ = a.harness.Interrupt(intCtx, turnID, "record_segment_failed")
						intCancel()
					}
					if computerAllocated {
						a.endComputerTurn(ctx, turnID, "record_segment_failed")
					}
					return nil, mapDomainError(segErr)
				}
			}
		}
	} else {
		seq = a.session.LatestSeq + 1
	}

	if len(deliveryIDs) > 0 {
		a.delivery.pending = a.delivery.pending[len(deliveryIDs):]
	}
	frame.Seq = seq
	currentTitle := a.Title()
	isInitialTurn := a.session.LatestSeq == 0 || a.session.TurnStatus == corev1.TurnStatus_TURN_STATUS_UNSPECIFIED
	titleIsPreview := !a.IsUserRenamed() && (a.session.TitleIsPreview || (isInitialTurn && matchesFirstPromptPreview(currentTitle, cmd)))
	if isInitialTurn && a.parentSessionID == "" && titleIsPreview {
		a.firstPromptTitle = currentTitle
	}
	a.session.LatestSeq = seq
	// 在向底层引擎提交新回合前执行薄封装回退预打点（Turn 1 免备份短路、<= 50 滑动窗口裁剪、覆盖旧 redoStack）。
	a.prepareRollbackBeforeTurn(ctx, turnID, seq)
	a.session.ActiveTurnID = turnID
	a.setActiveTurnID(turnID)
	a.session.TurnStatus = corev1.TurnStatus_TURN_STATUS_RUNNING
	a.session.UpdatedUnixMs = nowMs
	a.acc.reset(turnID)
	a.turnUsageEmitted = false
	a.activeToolCalls = make(map[string]struct{})
	a.beginEditDiffTurnTracking(ctx, nowMs)
	a.toolStartSeq = 0
	a.mainToolStartOrder = nil
	a.waitingDecisionToolStartSeq = 0
	a.boundApprovalToolCallIDs = make(map[string]string)
	a.harnessApprovalIDs = make(map[string]struct{})
	a.resetTurnForegroundTracking(nowMs, true)
	if len(a.activeTurnAskQuestionToolIDs) > 0 {
		if a.priorAskQuestionToolIDs == nil {
			a.priorAskQuestionToolIDs = make(map[string]struct{}, len(a.activeTurnAskQuestionToolIDs))
		}
		for id := range a.activeTurnAskQuestionToolIDs {
			a.priorAskQuestionToolIDs[id] = struct{}{}
		}
	}
	a.activeTurnAskQuestionToolIDs = make(map[string]struct{})
	a.activeTurnPrevWaitingForDecision = prevWaitingForDecision
	a.activeTurnPrevWaitingDecisionTurnID = prevWaitingDecisionTurnID
	// 新用户回合（包括问答决策回复或手动打字答复）启动后暂时解除决策等待态；
	// 若上游因未决提问拒单结算失败，将在 TurnSettled 自动恢复并广播（BUG 0159）。
	a.waitingForDecision = false
	a.waitingDecisionTurnID = ""
	clearedPromptSuggestion := a.promptSuggestion != "" || a.promptSuggestionTurnID != ""
	a.promptSuggestion = ""
	a.promptSuggestionTurnID = ""
	clearedStalePendingArchive := false
	if a.pendingArchive != nil && a.pendingArchive.turnID != turnID {
		a.setPendingArchiveLocked(nil)
		clearedStalePendingArchive = true
	}
	a.consumeTopologyUpdates(len(topoUpdates))
	userMsg.Seq = seq
	a.recordUserTurnInContextTracker(userMsg, envPreambleStr, skillNotice)

	a.recordAndFanout(frame)
	if prevWaitingForDecision || clearedStalePendingArchive || clearedPromptSuggestion {
		a.publishRuntimeStateChanged()
	} else {
		a.buildRuntimeStateLocked()
	}
	if clearedStalePendingArchive {
		a.emitTurnEndArchiveNoticeLocked(ctx, turnID, "info", "turn_end_archive_aborted_queue", nil)
	}
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:            seq,
		turnID:         turnID,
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
			LatestSeq:       seq,
			ForegroundPhase: a.foregroundPhase,
		})
	}
	if !a.firstUserPromptFired && a.parentSessionID == "" && strings.TrimSpace(cmd.GetPrompt()) != "" {
		a.firstUserPromptFired = true
		if a.onFirstUserPrompt != nil {
			reqLocale, _ := cachedOrHeaderLocale(ctx)
			if reqLocale == "" {
				reqLocale = a.lastRecordedClientLocale()
			}
			a.onFirstUserPrompt(a.sessionID, currentTitle, strings.TrimSpace(cmd.GetPrompt()), titleIsPreview, reqLocale)
		}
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
	a.delivery.boundary.provider, a.delivery.boundary.model = modelProvider, modelID
	// 休眠/延迟激活态：已完成落库与实时扇出，立即挂载异步唤醒派发并返回 ACCEPTED，
	// 让前端毫秒级落位 Timeline 并在已发送轮次下方展示唤醒等待态，激活完成后自动继续派发。
	if deferWakeAfterCommit {
		pending := &pendingWakeTurn{
			turnID:                  turnID,
			cmdID:                   cmdID,
			seq:                     seq,
			turnInput:               turnInput,
			modelProvider:           modelProvider,
			modelID:                 modelID,
			hasPendingContextDeltas: hasPendingContextDeltas,
			commitSkills:            commitSkills,
			prevWaitingForDecision:  prevWaitingForDecision,
			deliveryIDs:             append([]string(nil), deliveryIDs...),
		}
		a.pendingWakeTurn = pending
		a.publishRuntimeStateChanged()
		a.startAsyncWakeForPendingTurn(pending)
		return &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:            seq,
			TurnId:         turnID,
			Message:        "turn accepted",
			Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
			OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
			StateRevision:  a.delivery.queueRevision,
			ClientCmdId:    cmdID,
		}, nil
	}
	// 非预检路径：在落库后再启动底层回合（保持 BUG 0135 既有语义）。
	if !usePreflightBeforeCommit {
		// 校验与提交之间可能有外部工作区更新；预打点/技能同步期间再次变化也不能送进驱动。
		if len(deliveryIDs) > 0 && !a.deliveryScopeCurrent() {
			err = fmt.Errorf("%w: delivery scope changed before start", contracts.ErrPreconditionFailed)
		} else {
			startCtx, startCancel := withBoundedTimeout(ctx, defaultControlRPCTimeout)
			handle, err = startTurn(startCtx, turnInput)
			startCancel()
			// BUG 0098: 若上轮刚被 Interrupt 处于底层驱动毫秒级排空窗口，短窗等待并重试一次，
			// 杜绝「停止当前任务并发送」触发的 turn is already active 误报失败。
			if err != nil && errors.Is(err, contracts.ErrPreconditionFailed) && a.drainingTurnID != "" {
				for range 8 {
					select {
					case <-ctx.Done():
						err = ctx.Err()
					case <-time.After(50 * time.Millisecond):
						retryCtx, retryCancel := withBoundedTimeout(ctx, defaultControlRPCTimeout)
						handle, err = startTurn(retryCtx, turnInput)
						retryCancel()
					}
					if err == nil || !errors.Is(err, contracts.ErrPreconditionFailed) {
						break
					}
				}
			}
			if err == nil {
				a.drainingTurnID = ""
			}
		}
		if err != nil {
			// 立即记录失败结算帧，防止前端持续停留在 RUNNING 状态；不消费待注入上下文变更，留待重试继续携带。
			// 同步将幂等记录标记为 FAILED（保留已落库 seq 与 turnID），供客户端 GetSessionCommandResult 准确识别消息已入库（BUG 0135）。
			a.idemp.Put(cmdID, cmdAckRecord{
				seq:            seq,
				turnID:         turnID,
				message:        err.Error(),
				disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
				operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_FAILED,
				stateRevision:  a.delivery.queueRevision,
			})
			a.handleHarnessEvent(contracts.CanonicalEvent{
				Kind:                       contracts.CanonicalEventTurnSettled,
				TurnID:                     turnID,
				TurnStatus:                 corev1.TurnStatus_TURN_STATUS_FAILED,
				ErrorMessage:               err.Error(),
				PreserveWaitingForDecision: prevWaitingForDecision,
				TimestampUnixMs:            time.Now().UnixMilli(),
			})
			return nil, mapDomainError(err)
		}
	}
	if hasPendingContextDeltas && a.store != nil {
		_ = a.store.ConsumeContextDeltas(ctx, a.sessionID, turnID)
	}
	if commitSkills != nil {
		commitSkills()
	}
	if handle.ExternalSessionID != "" {
		a.session.ExternalSessionID = handle.ExternalSessionID
	}

	return &corev1.SendSessionCommandResponse{
		Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:            seq,
		TurnId:         turnID,
		Message:        "turn accepted",
		Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
		OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
		StateRevision:  a.delivery.queueRevision,
		ClientCmdId:    cmdID,
	}, nil
}

func (a *SessionActor) handleInterrupt(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.InterruptCommand) (*corev1.SendSessionCommandResponse, error) {
	turnID := a.session.ActiveTurnID
	reason := ""
	if cmd != nil {
		if cmd.GetTurnId() != "" {
			turnID = cmd.GetTurnId()
		}
		reason = cmd.GetReason()
	}

	if turnID != a.session.ActiveTurnID {
		return nil, errorWithReason(codes.FailedPrecondition, "TURN_CHANGED", "interrupt target changed")
	}
	if a.pendingWakeTurn != nil && (turnID == "" || a.pendingWakeTurn.turnID == turnID) {
		if a.pendingWakeTurn.cancel != nil {
			a.pendingWakeTurn.cancel()
		}
		a.pendingWakeTurn = nil
	}
	a.pauseDeliveries()
	a.endComputerTurn(ctx, turnID, "turn_interrupted")
	a.standbyBrowserTurn(ctx, "turn_interrupted")
	a.releaseArtifactTurnLocks(turnID, "turn_interrupted")
	driverTurn := a.driverTurnID(turnID)
	// BUG 0098 / BUG 0108: 为底层驱动 Interrupt 注入硬超时（2s）；超时即强拆挂起句柄并清理排空门控，
	// 确保紧急停止永远不会冻结 SessionActor.loop()，并立即收敛悬挂的原生 SteerTurn。
	var interruptErr error
	if a.harness != nil && driverTurn != "" {
		a.drainingTurnID = driverTurn
		intCtx, intCancel := withBoundedTimeout(ctx, defaultInterruptRPCTimeout)
		interruptErr = a.harness.Interrupt(intCtx, driverTurn, reason)
		timedOut := errors.Is(interruptErr, context.DeadlineExceeded) || errors.Is(intCtx.Err(), context.DeadlineExceeded)
		intCancel()
		if timedOut {
			oldHarness := a.harness
			oldToken := a.activeMCPToken
			a.harnessGen++
			a.setHarness(nil)
			a.activeMCPToken = ""
			a.drainingTurnID = ""
			a.closeHarnessAsync(oldHarness, oldToken)
			interruptErr = nil
		}
	}
	a.convergePendingSteerOnInterrupt(ctx, strings.TrimSpace(reason))
	nowMs := time.Now().UnixMilli()
	abortedStatus := corev1.TurnStatus_TURN_STATUS_ABORTED
	emptyTurn := ""
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_TurnAborted{
			TurnAborted: &corev1.TurnAbortedEvent{
				ClientCmdId: cmdID,
				ClientId:    client.ID,
				Reason:      reason,
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "turn_aborted", frame, nil, &contracts.SessionStatusUpdate{
		ActiveTurnID:  &emptyTurn,
		TurnStatus:    &abortedStatus,
		UpdatedUnixMs: nowMs,
	})
	if err != nil {
		return nil, mapDomainError(err)
	}

	// 用户停止撤销本次内部接管。即使驱动还在收尾，也应允许取回未发的消息。
	a.delivery.boundary.stopping = ""
	a.waitingForDecision = false
	a.waitingDecisionTurnID = ""
	a.promptSuggestion = ""
	a.promptSuggestionTurnID = ""
	a.session.ActiveTurnID = ""
	a.setActiveTurnID("")
	a.session.TurnStatus = abortedStatus
	a.harnessApprovalIDs = make(map[string]struct{})
	a.pendingExternalApprovalIDs = make(map[string]struct{})
	a.resetTurnForegroundTracking(nowMs, false)
	hadPendingArchive := a.pendingArchive != nil
	if hadPendingArchive {
		a.setPendingArchiveLocked(nil)
	}
	a.publishRuntimeStateChanged()
	if hadPendingArchive {
		a.emitTurnEndArchiveNoticeLocked(ctx, turnID, "warning", "turn_end_archive_aborted_turn", nil)
	}
	if a.noticeBus != nil {
		// BUG 0112：中断后立即向全局 NoticeBus 广播 turn_aborted，使未订阅该会话的侧栏与其他端实时脱离 RUNNING。
		a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:          a.sessionID,
			Action:             "turn_aborted",
			Title:              a.session.Title,
			TurnStatus:         abortedStatus,
			LatestSeq:          seq,
			SpawnedBySessionId: a.session.ParentSessionID,
			ForegroundPhase:    a.foregroundPhase,
		})
	}
	cancelReason := strings.TrimSpace(reason)
	if cancelReason == "" {
		cancelReason = "turn interrupted"
	}
	// 顶层与子会话中断均统一收敛 SQLite/Broker 中已无人等待的挂起审批与 Elicitation，杜绝僵尸 pending 卡。
	a.cancelPendingApprovalsInLoop(ctx, cancelReason)
	if a.onInterruptCleanupApprovals != nil {
		a.onInterruptCleanupApprovals(a.sessionID, cancelReason)
	}
	if a.parentSessionID != "" {
		a.session.SubSessionState = contracts.SubSessionStateCancelled
		a.SetSubSessionState(contracts.SubSessionStateCancelled)
		if a.onSubSessionStateChanged != nil {
			a.onSubSessionStateChanged(a.sessionID, a.parentSessionID, contracts.SubSessionStateCancelled, a.session.Title, strings.TrimSpace(reason))
		}
	}
	if interruptErr != nil {
		return nil, mapDomainError(interruptErr)
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  turnID,
		message: "turn interrupted",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  turnID,
		Message: "turn interrupted",
	}, nil
}

func (a *SessionActor) handleClearQueue(ctx context.Context, cmdID string, cmd *corev1.ClearQueueCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil {
		return nil, status.Error(codes.InvalidArgument, "clear_queue is required")
	}
	var seq uint64
	var clearedSteer, clearedFollow []string
	var restoredAttachments []*corev1.TurnAttachment
	var err error
	if a.delivery.store == nil && a.usesHostTurnQueue() {
		clearedSteer, clearedFollow = queueTexts(a.queuedTurns)
		seq, err = a.publishTurnQueue(ctx, nil)
		if err != nil {
			return nil, mapDomainError(err)
		}
	} else {
		seq, clearedSteer, clearedFollow, restoredAttachments, err = a.clearDeliveries(ctx)
		if err != nil {
			return nil, err
		}
	}
	a.queuedTurns = nil
	a.queuedTurnCount.Store(0)

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:                 seq,
		turnID:              a.session.ActiveTurnID,
		message:             "queue cleared",
		clearedSteering:     append([]string(nil), clearedSteer...),
		clearedFollowUp:     append([]string(nil), clearedFollow...),
		restoredAttachments: cloneTurnAttachments(restoredAttachments),
	})
	return &corev1.SendSessionCommandResponse{
		Status:              corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:                 seq,
		TurnId:              a.session.ActiveTurnID,
		Message:             "queue cleared",
		ClearedSteering:     clearedSteer,
		ClearedFollowUp:     clearedFollow,
		RestoredAttachments: restoredAttachments,
	}, nil
}

func (a *SessionActor) cancelPendingApprovalsInLoop(ctx context.Context, reason string) {
	if a.approvals == nil {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	pendingList, err := a.approvals.PendingForSession(cleanupCtx, a.sessionID)
	if err != nil || len(pendingList) == 0 {
		return
	}

	const canceledBy = "daemon_cancelled"
	decision := contracts.ApprovalDecision{
		Kind:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
		Reason: reason,
	}
	nowMs := time.Now().UnixMilli()
	for _, item := range pendingList {
		if item == nil || item.ApprovalID == "" {
			continue
		}
		resolvedRec, alreadyResolved, rErr := a.approvals.Resolve(cleanupCtx, a.sessionID, item.ApprovalID, decision, canceledBy)
		if rErr != nil || alreadyResolved {
			continue
		}
		delete(a.harnessApprovalIDs, item.ApprovalID)
		delete(a.pendingExternalApprovalIDs, item.ApprovalID)
		toolCallID := item.ToolCallID
		turnID := item.TurnID
		if resolvedRec != nil {
			if resolvedRec.ToolCallID != "" {
				toolCallID = resolvedRec.ToolCallID
			}
			if resolvedRec.TurnID != "" {
				turnID = resolvedRec.TurnID
			}
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ApprovalResolved{
				ApprovalResolved: &corev1.ApprovalResolvedEvent{
					ApprovalId:         item.ApprovalID,
					ToolCallId:         toolCallID,
					Decision:           decision.Kind,
					Reason:             decision.Reason,
					ResolvedByClientId: canceledBy,
				},
			},
		}
		_, _ = a.persistAndFanout(cleanupCtx, "approval_resolved", frame, nil, nil)
		if a.parentSessionID != "" && a.onSubSessionApprovalResolved != nil {
			a.onSubSessionApprovalResolved(a.parentSessionID, &corev1.SessionServerFrame{
				SessionId:       a.parentSessionID,
				Seq:             0,
				TimestampUnixMs: nowMs,
				TurnId:          turnID,
				Event: &corev1.SessionServerFrame_ApprovalResolved{
					ApprovalResolved: &corev1.ApprovalResolvedEvent{
						ApprovalId:         item.ApprovalID,
						ToolCallId:         toolCallID,
						Decision:           decision.Kind,
						Reason:             decision.Reason,
						ResolvedByClientId: canceledBy,
					},
				},
			})
		}
		if a.noticeBus != nil {
			a.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
				SessionId:          a.sessionID,
				ApprovalId:         item.ApprovalID,
				Decision:           decision.Kind,
				ResolvedByClientId: canceledBy,
			})
		}
	}
}

func (a *SessionActor) handleResolveApproval(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.ResolveApprovalCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil || cmd.GetApprovalId() == "" {
		return nil, status.Error(codes.InvalidArgument, "approval_id is required")
	}
	if cmd.GetDecision() == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "decision is required")
	}
	// 放行单条支持改写的审批（如 ACP Elicitation Form），由 ApprovalBroker 按单条 ApprovalRecord.SupportsRewrite 精确校验。
	if updated := strings.TrimSpace(cmd.GetUpdatedInputJson()); updated != "" {
		if err := contracts.ValidateJSONObject(updated); err != nil {
			return nil, mapDomainError(err)
		}
	}
	if a.approvals == nil {
		return nil, status.Error(codes.FailedPrecondition, "approval broker unavailable")
	}

	// 服务端硬安全门禁（design/0093 §工作方式.5.3）：
	// 对 COMPUTER / SESSION_META(request_archive) / WORKSPACE_MOUNT / AUTOMATION 高危域审批，
	// 硬拒绝 ALLOW_ALWAYS 与非空 UpdatedInputJson 参数改写，不单依赖前端按钮隐藏。
	var pendingProto *corev1.PendingApproval
	if rec := a.approvals.PeekPending(ctx, a.sessionID, cmd.GetApprovalId()); rec != nil {
		pendingProto = rec.ToPendingProto()
	} else if a.onListPendingApprovals != nil {
		for _, cand := range a.onListPendingApprovals(ctx, a.sessionID) {
			if cand != nil && cand.GetApprovalId() == cmd.GetApprovalId() {
				pendingProto = cand
				break
			}
		}
	}
	if pendingProto != nil {
		nativetool.HydratePendingApprovalMeta(pendingProto)
		if nativetool.IsStrictDisallowAlwaysDomain(pendingProto.GetToolMeta()) {
			if cmd.GetDecision() == corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
				return nil, status.Error(codes.InvalidArgument, "ALLOW_ALWAYS is forbidden for high-risk native tool domain")
			}
			if strings.TrimSpace(cmd.GetUpdatedInputJson()) != "" {
				return nil, status.Error(codes.InvalidArgument, "updated_input_json rewrite is forbidden for high-risk native tool domain")
			}
		}
	}

	decision := contracts.ApprovalDecision{
		Kind:             cmd.GetDecision(),
		UpdatedInputJSON: cmd.GetUpdatedInputJson(),
		Reason:           cmd.GetReason(),
		SelectedValue:    cmd.GetSelectedValue(),
	}
	resolvedRec, alreadyResolved, err := a.approvals.Resolve(ctx, a.sessionID, cmd.GetApprovalId(), decision, client.ID)
	if err != nil {
		return nil, mapDomainError(err)
	}

	if alreadyResolved {
		winner := ""
		if resolvedRec != nil {
			winner = resolvedRec.ResolvedByClientID
		}
		existingExec := cloneApprovalExecution(a.approvalExecutions[cmd.GetApprovalId()])
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:                a.session.LatestSeq,
			turnID:             a.session.ActiveTurnID,
			message:            "approval already resolved",
			resolvedByClientID: winner,
			approvalExecution:  cloneApprovalExecution(existingExec),
		})
		return &corev1.SendSessionCommandResponse{
			Status:             corev1.CommandAckStatus_COMMAND_ACK_STATUS_ALREADY_RESOLVED,
			Seq:                a.session.LatestSeq,
			TurnId:             a.session.ActiveTurnID,
			Message:            "approval already resolved",
			ResolvedByClientId: winner,
			ClientCmdId:        cmdID,
			ApprovalExecution:  existingExec,
		}, nil
	}

	delete(a.boundApprovalToolCallIDs, cmd.GetApprovalId())
	delete(a.harnessApprovalIDs, cmd.GetApprovalId())
	delete(a.pendingExternalApprovalIDs, cmd.GetApprovalId())
	nowMs := time.Now().UnixMilli()
	toolCallID := ""
	toolName := ""
	turnID := a.session.ActiveTurnID
	if resolvedRec != nil {
		toolCallID = resolvedRec.ToolCallID
		toolName = resolvedRec.ToolName
		if resolvedRec.TurnID != "" {
			turnID = resolvedRec.TurnID
		}
		// 若用户审批改写了入参，动态重索引对应槽位的 L1 哈希，保证后续执行现场事件无损归并。
		if strings.TrimSpace(cmd.GetUpdatedInputJson()) != "" && toolCallID != "" && a.nativeTools != nil {
			slotKey := contracts.ToolCallSlotKey(resolvedRec.SubagentID, toolCallID)
			if meta, bound := a.nativeTools.OnApprovalUpdatedInput(slotKey, cmd.GetUpdatedInputJson()); bound && meta != nil && resolvedRec.SubagentID == "" {
				a.syncAccBlockToolMeta(toolCallID, meta)
			}
		}
	}

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_ApprovalResolved{
			ApprovalResolved: &corev1.ApprovalResolvedEvent{
				ApprovalId:         cmd.GetApprovalId(),
				ToolCallId:         toolCallID,
				Decision:           cmd.GetDecision(),
				UpdatedInputJson:   cmd.GetUpdatedInputJson(),
				Reason:             cmd.GetReason(),
				ResolvedByClientId: client.ID,
				ToolName:           toolName,
			},
		},
	}

	seq, err := a.persistAndFanout(ctx, "approval_resolved", frame, nil, nil)
	if err != nil {
		return nil, mapDomainError(err)
	}
	a.evaluateForegroundPhaseLocked(nowMs, true)

	hostID := a.attentionHostSessionID()
	if hostID != "" && a.onSubSessionApprovalResolved != nil {
		a.onSubSessionApprovalResolved(hostID, &corev1.SessionServerFrame{
			SessionId:       hostID,
			Seq:             0,
			TimestampUnixMs: nowMs,
			TurnId:          turnID,
			Event: &corev1.SessionServerFrame_ApprovalResolved{
				ApprovalResolved: &corev1.ApprovalResolvedEvent{
					ApprovalId:         cmd.GetApprovalId(),
					ToolCallId:         toolCallID,
					Decision:           cmd.GetDecision(),
					UpdatedInputJson:   cmd.GetUpdatedInputJson(),
					Reason:             cmd.GetReason(),
					ResolvedByClientId: client.ID,
					ToolName:           toolName,
				},
			},
		})
	}
	if a.noticeBus != nil {
		a.noticeBus.PublishApprovalResolved(&corev1.ApprovalResolvedNotice{
			SessionId:          a.sessionID,
			ApprovalId:         cmd.GetApprovalId(),
			Decision:           cmd.GetDecision(),
			ResolvedByClientId: client.ID,
		})
	}

	targetSessionID := a.sessionID
	if resolvedRec != nil && resolvedRec.SessionID != "" {
		targetSessionID = resolvedRec.SessionID
	}

	// 阻塞式提问审批（如 Claude Code AskUserQuestion / Codex request_user_input）完成裁决时，
	// 立即将该 toolCallID 迁入历史已决集合并清零本会话决策等待态，避免阻塞同轮 Steer 插队或结算后永久残留「需处理」。
	if targetSessionID == a.sessionID {
		cleanToolCallID := strings.TrimSpace(toolCallID)
		_, wasActiveQuestion := a.activeTurnAskQuestionToolIDs[cleanToolCallID]
		if isAskQuestionToolName(toolName) || wasActiveQuestion {
			if cleanToolCallID != "" {
				delete(a.activeTurnAskQuestionToolIDs, cleanToolCallID)
				if a.priorAskQuestionToolIDs == nil {
					a.priorAskQuestionToolIDs = make(map[string]struct{}, 1)
				}
				a.priorAskQuestionToolIDs[cleanToolCallID] = struct{}{}
			}
			if a.waitingForDecision && !a.hasPendingApprovalsInLoop() {
				a.waitingForDecision = false
				a.waitingDecisionTurnID = ""
				a.waitingDecisionToolStartSeq = 0
				a.publishRuntimeStateChanged()
				if a.noticeBus != nil {
					a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
						SessionId:          a.sessionID,
						Action:             "updated",
						Title:              a.Title(),
						TurnStatus:         a.session.TurnStatus,
						LatestSeq:          seq,
						WaitingForDecision: false,
					})
				}
			}
		}
	}

	// BUG 0107：审批裁决与副作用执行解耦，Actor 内仅完成归属/First-Decision-Wins 落库与任务登记，
	// 立即返回毫秒级 ACK，真实插件/子会话/挂载/Harness 副作用由受控 Worker 异步执行并回投 ApprovalExecutionChangedEvent。
	opID := strings.TrimSpace(cmdID)
	if opID == "" {
		opID = "aprexec_" + uuid.NewString()
	}
	needsSideEffect := (targetSessionID != a.sessionID && (a.onResolveChildApproval != nil || a.onResolveChildHarnessApproval != nil)) ||
		a.onResolveMountApproval != nil ||
		(targetSessionID == a.sessionID && a.harness != nil)

	execState := corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_PENDING
	opState := corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING
	if !needsSideEffect {
		execState = corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_NOT_REQUIRED
		opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED
	}
	execProto := &corev1.ApprovalExecution{
		ApprovalId:    cmd.GetApprovalId(),
		OperationId:   opID,
		State:         execState,
		Revision:      1,
		UpdatedUnixMs: nowMs,
		ToolCallId:    toolCallID,
		ToolName:      toolName,
	}
	a.recordApprovalExecution(execProto)

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:                seq,
		turnID:             turnID,
		message:            "approval resolved",
		resolvedByClientID: client.ID,
		operationID:        opID,
		operationState:     opState,
		stateRevision:      execProto.GetRevision(),
		approvalExecution:  cloneApprovalExecution(execProto),
	})

	if needsSideEffect {
		a.startApprovalExecWorker()
		var resolvedRecCopy *contracts.ApprovalRecord
		if resolvedRec != nil {
			cp := *resolvedRec
			resolvedRecCopy = &cp
		}
		var targetHarness contracts.HarnessSession
		var waitBeforeHarnessResolve <-chan struct{}
		if targetSessionID == a.sessionID {
			targetHarness = a.harness
			// BUG 0147 / design/0054 §2.3:
			//   - Codex/Pi 等支持审批未决前入队的驱动，先将审批期暂存的同轮插入送入驱动，再放行 ResolveApproval，
			//     消除审批解除后的微秒级小轮边界竞态；
			//   - Antigravity ACP 等在权限/提问卡未应答前会拒收并发 Prompt 的驱动（SteerAfterApprovalResolver），
			//     保留 steerDeferred 待审批副作用执行完毕后由 handleApprovalExecUpdate -> resumeDeliveriesAfterGateClear 刷出。
			deferUntilApprovalResolved := defersSteerUntilApprovalResolved(targetHarness)
			if !deferUntilApprovalResolved && !a.hasPendingApprovalsInLoop() && !a.isWaitingForDecision() && a.session.ActiveTurnID != "" && len(a.delivery.steerDeferred) > 0 && !a.delivery.paused.Load() {
				waitBeforeHarnessResolve = a.flushDeferredSteersBeforeApprovalResolve(ctx)
			}
		}
		task := approvalExecTask{
			approvalID:                    cmd.GetApprovalId(),
			operationID:                   opID,
			cmdID:                         cmdID,
			turnID:                        turnID,
			toolCallID:                    toolCallID,
			toolName:                      toolName,
			targetSessionID:               targetSessionID,
			clientID:                      client.ID,
			decision:                      decision,
			resolvedRec:                   resolvedRecCopy,
			harness:                       targetHarness,
			waitBeforeHarnessResolve:      waitBeforeHarnessResolve,
			onResolveChildApproval:        a.onResolveChildApproval,
			onResolveMountApproval:        a.onResolveMountApproval,
			onResolveChildHarnessApproval: a.onResolveChildHarnessApproval,
		}
		select {
		case a.approvalExecTaskCh <- task:
		default:
			go a.executeApprovalSideEffect(context.Background(), task)
		}
	} else {
		if targetSessionID == a.sessionID {
			a.reboundWaitingApprovalToRunningIfClear(ctx)
		}
		a.resumeDeliveriesAfterGateClear(ctx)
	}

	return &corev1.SendSessionCommandResponse{
		Status:             corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:                seq,
		TurnId:             turnID,
		Message:            "approval resolved",
		ResolvedByClientId: client.ID,
		OperationId:        opID,
		OperationState:     opState,
		StateRevision:      execProto.GetRevision(),
		ClientCmdId:        cmdID,
		ApprovalExecution:  cloneApprovalExecution(execProto),
	}, nil
}

// RefreshConfigOptions 触发活跃会话从底层 [contracts.ConfigOptionsSession] 重新读取动态配置项，
// 若模型清单或配置项发生实质变化则持久化并向所有活跃订阅者广播 `config_options_updated`。
func (a *SessionActor) RefreshConfigOptions(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	req := refreshConfigOptionsReq{
		ctx:    ctx,
		respCh: respCh,
	}
	select {
	case a.refreshConfigCh <- req:
	case <-a.doneCh:
		return nil
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return nil
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

func (a *SessionActor) handleRefreshConfigOptions(ctx context.Context) error {
	if a.evicting {
		return nil
	}
	cfgSess, ok := a.harness.(contracts.ConfigOptionsSession)
	if !ok || cfgSess == nil {
		return nil
	}
	fresh := cfgSess.ConfigOptions()
	if len(fresh) == 0 {
		return nil
	}
	fresh = preservePermissionModeOptionIfOmitted(a.session.ConfigOptions, fresh)
	_, _, err := a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, fresh, "")
	if err != nil {
		return mapDomainError(err)
	}
	return nil
}

func (a *SessionActor) handleSetConfigOption(ctx context.Context, cmdID string, cmd *corev1.SetSessionConfigOptionCommand) (*corev1.SendSessionCommandResponse, error) {
	if cmd == nil || strings.TrimSpace(cmd.GetOptionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "option_id is required")
	}
	var matchedOpt *corev1.SessionConfigOption
	for _, opt := range a.session.ConfigOptions {
		if opt != nil && opt.GetId() == strings.TrimSpace(cmd.GetOptionId()) {
			matchedOpt = opt
			break
		}
	}
	isModeOpt := !cmd.GetIsBool() && contracts.IsPermissionModeOption(matchedOpt, cmd.GetOptionId())
	isModelOpt := !cmd.GetIsBool() && contracts.IsModelOption(matchedOpt, cmd.GetOptionId())
	isEffortOpt := !cmd.GetIsBool() && contracts.IsEffortOption(matchedOpt, cmd.GetOptionId())

	if a.harness == nil {
		// BUG 0108: 休眠态切换权限模式与思考深度直接持久化新配置，严禁先冷启动旧进程再杀掉重启；
		// 若当前正处于后台异步重启中（reopeningHarness），同步拉起新一代异步重启以覆盖旧目标并保留续跑意图。
		if isModeOpt {
			targetValue := strings.TrimSpace(cmd.GetValue())
			if targetValue == "" {
				return nil, status.Error(codes.InvalidArgument, "permission mode value is required")
			}
			prevOpts, prevProv, prevModel := a.captureRollbackConfigSnapshot()
			if targetValue != contracts.ExtractPermissionModeFromConfigOptions(a.session.ConfigOptions) {
				a.pauseDeliveries()
			}
			updatedOpts := contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, targetValue)
			seq, _, err := a.persistConfigOptionsIfChanged(ctx, "", updatedOpts, "")
			if err != nil {
				return nil, mapDomainError(err)
			}
			msg := "permission mode updated while dormant"
			if a.reopeningHarness && a.onReopenHarness != nil {
				spec := reopenHarnessSpec{
					kind:              reopenKindModeIdle,
					targetMode:        targetValue,
					isYOLO:            contracts.IsYOLOPermissionMode(targetValue),
					prevConfigOptions: prevOpts,
					prevModelProvider: prevProv,
					prevModelID:       prevModel,
				}
				if a.activeReopenSpec != nil {
					spec.modelOptionID = a.activeReopenSpec.modelOptionID
					spec.targetModel = a.activeReopenSpec.targetModel
					spec.effortOptionID = a.activeReopenSpec.effortOptionID
					spec.targetEffort = a.activeReopenSpec.targetEffort
					if len(a.activeReopenSpec.prevConfigOptions) > 0 {
						spec.prevConfigOptions = a.activeReopenSpec.prevConfigOptions
						spec.prevModelProvider = a.activeReopenSpec.prevModelProvider
						spec.prevModelID = a.activeReopenSpec.prevModelID
					}
					if a.activeReopenSpec.needsContinueTurn {
						spec.kind = reopenKindModeCutover
						spec.needsContinueTurn = true
						spec.resumePrompt = a.activeReopenSpec.resumePrompt
						spec.resumeClientID = a.activeReopenSpec.resumeClientID
						spec.resumeCmdPrefix = a.activeReopenSpec.resumeCmdPrefix
					}
				}
				a.startAsyncReopen(spec)
				msg = "permission mode switch rescheduled"
			}
			a.idemp.Put(cmdID, cmdAckRecord{
				seq:     seq,
				turnID:  "",
				message: msg,
			})
			return &corev1.SendSessionCommandResponse{
				Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
				Seq:     seq,
				TurnId:  "",
				Message: msg,
			}, nil
		}
		if isEffortOpt {
			targetValue := strings.TrimSpace(cmd.GetValue())
			allowEmpty := matchedOpt != nil && contracts.HasExplicitEmptyChoice(matchedOpt.GetChoices())
			if targetValue == "" && !allowEmpty {
				return nil, status.Error(codes.InvalidArgument, "effort value is required")
			}
			if matchedOpt != nil && len(matchedOpt.GetChoices()) > 0 {
				canonical, ok := contracts.EffortChoiceMatches(matchedOpt.GetChoices(), targetValue)
				if !ok {
					return nil, status.Errorf(codes.InvalidArgument, "effort value %q is not valid for option %q", targetValue, cmd.GetOptionId())
				}
				targetValue = canonical
			}
			optID := strings.TrimSpace(cmd.GetOptionId())
			prevOpts, prevProv, prevModel := a.captureRollbackConfigSnapshot()
			updatedOpts := contracts.EnsureEffortOption(a.session.ConfigOptions, optID, targetValue)
			seq, _, err := a.persistConfigOptionsIfChanged(ctx, "", updatedOpts, "")
			if err != nil {
				return nil, mapDomainError(err)
			}
			msg := "effort updated while dormant"
			if a.reopeningHarness && a.onReopenHarness != nil {
				spec := reopenHarnessSpec{
					kind:              reopenKindEffortIdle,
					effortOptionID:    optID,
					targetEffort:      targetValue,
					prevConfigOptions: prevOpts,
					prevModelProvider: prevProv,
					prevModelID:       prevModel,
				}
				if a.activeReopenSpec != nil {
					spec.targetMode = a.activeReopenSpec.targetMode
					spec.isYOLO = a.activeReopenSpec.isYOLO
					spec.modelOptionID = a.activeReopenSpec.modelOptionID
					spec.targetModel = a.activeReopenSpec.targetModel
					if len(a.activeReopenSpec.prevConfigOptions) > 0 {
						spec.prevConfigOptions = a.activeReopenSpec.prevConfigOptions
						spec.prevModelProvider = a.activeReopenSpec.prevModelProvider
						spec.prevModelID = a.activeReopenSpec.prevModelID
					}
					if a.activeReopenSpec.needsContinueTurn {
						switch {
						case spec.targetMode != "":
							spec.kind = reopenKindModeCutover
						case spec.targetModel != "":
							spec.kind = reopenKindModelCutover
						default:
							spec.kind = reopenKindEffortCutover
						}
						spec.needsContinueTurn = true
						spec.resumePrompt = a.activeReopenSpec.resumePrompt
						spec.resumeClientID = a.activeReopenSpec.resumeClientID
						spec.resumeCmdPrefix = a.activeReopenSpec.resumeCmdPrefix
					} else if spec.targetMode != "" {
						spec.kind = reopenKindModeIdle
					} else if spec.targetModel != "" {
						spec.kind = reopenKindModelIdle
					}
				}
				a.startAsyncReopen(spec)
				msg = "effort switch rescheduled"
			}
			a.idemp.Put(cmdID, cmdAckRecord{
				seq:     seq,
				turnID:  "",
				message: msg,
			})
			return &corev1.SendSessionCommandResponse{
				Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
				Seq:     seq,
				TurnId:  "",
				Message: msg,
			}, nil
		}
		if isModelOpt && a.reopeningHarness && a.onReopenHarness != nil {
			targetValue := strings.TrimSpace(cmd.GetValue())
			if targetValue == "" {
				return nil, status.Error(codes.InvalidArgument, "model value is required")
			}
			if matchedOpt != nil && len(matchedOpt.GetChoices()) > 0 {
				canonical, ok := contracts.ModelChoiceMatches(matchedOpt.GetChoices(), targetValue)
				if !ok {
					return nil, status.Errorf(codes.InvalidArgument, "model value %q is not valid for option %q", targetValue, cmd.GetOptionId())
				}
				targetValue = canonical
			}
			optID := strings.TrimSpace(cmd.GetOptionId())
			prevOpts, prevProv, prevModel := a.captureRollbackConfigSnapshot()
			updatedOpts := contracts.EnsureModelOption(a.session.ConfigOptions, optID, targetValue)
			seq, _, err := a.persistConfigOptionsIfChanged(ctx, "", updatedOpts, "")
			if err != nil {
				return nil, mapDomainError(err)
			}
			spec := reopenHarnessSpec{
				kind:              reopenKindModelIdle,
				modelOptionID:     optID,
				targetModel:       targetValue,
				prevConfigOptions: prevOpts,
				prevModelProvider: prevProv,
				prevModelID:       prevModel,
			}
			if a.activeReopenSpec != nil {
				spec.targetMode = a.activeReopenSpec.targetMode
				spec.isYOLO = a.activeReopenSpec.isYOLO
				spec.effortOptionID = a.activeReopenSpec.effortOptionID
				spec.targetEffort = a.activeReopenSpec.targetEffort
				if len(a.activeReopenSpec.prevConfigOptions) > 0 {
					spec.prevConfigOptions = a.activeReopenSpec.prevConfigOptions
					spec.prevModelProvider = a.activeReopenSpec.prevModelProvider
					spec.prevModelID = a.activeReopenSpec.prevModelID
				}
				if a.activeReopenSpec.needsContinueTurn {
					if spec.targetMode != "" {
						spec.kind = reopenKindModeCutover
					} else {
						spec.kind = reopenKindModelCutover
					}
					spec.needsContinueTurn = true
					spec.resumePrompt = a.activeReopenSpec.resumePrompt
					spec.resumeClientID = a.activeReopenSpec.resumeClientID
					spec.resumeCmdPrefix = a.activeReopenSpec.resumeCmdPrefix
				} else if spec.targetMode != "" {
					spec.kind = reopenKindModeIdle
				}
			}
			a.startAsyncReopen(spec)
			msg := "model switch rescheduled"
			a.idemp.Put(cmdID, cmdAckRecord{
				seq:     seq,
				turnID:  "",
				message: msg,
			})
			return &corev1.SendSessionCommandResponse{
				Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
				Seq:     seq,
				TurnId:  "",
				Message: msg,
			}, nil
		}
		if a.onEnsureHarness != nil {
			return nil, errHarnessDormant
		}
		return nil, status.Error(codes.FailedPrecondition, "harness session is not initialized")
	}

	if isModeOpt && (a.delivery.hasActiveSteer() || len(a.delivery.steerDeferred) > 0 || a.delivery.boundary.stopping != "") {
		return nil, status.Error(codes.FailedPrecondition, "delivery handoff in progress; retry the permission change after release")
	}
	cfgSess, ok := a.harness.(contracts.ConfigOptionsSession)
	if !ok {
		if isModeOpt && a.onReopenHarness != nil {
			resp, switchErr := a.handlePermissionModeSwitch(ctx, cmdID, cmd.GetOptionId(), cmd.GetValue())
			if switchErr == nil && a.pendingArchive != nil {
				a.clearPendingArchiveLocked(true, ctx, "info", "turn_end_archive_cancelled", nil)
			}
			return resp, switchErr
		}
		if isModelOpt && a.onReopenHarness != nil {
			resp, switchErr := a.handleModelSwitch(ctx, cmdID, cmd.GetOptionId(), cmd.GetValue(), matchedOpt)
			if switchErr == nil && a.pendingArchive != nil {
				a.clearPendingArchiveLocked(true, ctx, "info", "turn_end_archive_cancelled", nil)
			}
			return resp, switchErr
		}
		if isEffortOpt && a.onReopenHarness != nil {
			resp, switchErr := a.handleEffortSwitch(ctx, cmdID, cmd.GetOptionId(), cmd.GetValue(), matchedOpt)
			if switchErr == nil && a.pendingArchive != nil {
				a.clearPendingArchiveLocked(true, ctx, "info", "turn_end_archive_cancelled", nil)
			}
			return resp, switchErr
		}
		return nil, status.Errorf(codes.Unimplemented, "harness %s does not support runtime config options", a.session.HarnessKind.String())
	}

	cfgTimeout := defaultControlRPCTimeout
	if (isEffortOpt || isModelOpt) && a.session.ActiveTurnID != "" {
		// 热切优先：回合进行中切模型或思考深度优先尝试原生热切，但用短超时防止阻塞在 prompt 的代理拖死主循环，
		// 超时或拒单后平滑降级至工具安全边界重启续跑。
		cfgTimeout = defaultMidTurnEffortHotSwitchTimeout
	}
	cfgCtx, cfgCancel := withBoundedTimeout(ctx, cfgTimeout)
	updated, err := cfgSess.SetConfigOption(cfgCtx, cmd.GetOptionId(), cmd.GetValue(), cmd.GetBoolValue(), cmd.GetIsBool())
	cfgCancel()
	if err != nil {
		if errors.Is(err, contracts.ErrModeSwitchRequiresRestart) && isModeOpt && a.onReopenHarness != nil {
			resp, switchErr := a.handlePermissionModeSwitch(ctx, cmdID, cmd.GetOptionId(), cmd.GetValue())
			if switchErr == nil && a.pendingArchive != nil {
				a.clearPendingArchiveLocked(true, ctx, "info", "turn_end_archive_cancelled", nil)
			}
			return resp, switchErr
		}
		modelNeedsFallback := isModelOpt && a.onReopenHarness != nil && ctx.Err() == nil &&
			(errors.Is(err, contracts.ErrModelSwitchRequiresRestart) ||
				(a.session.ActiveTurnID != "" && errors.Is(err, context.DeadlineExceeded)))
		if modelNeedsFallback {
			resp, switchErr := a.handleModelSwitch(ctx, cmdID, cmd.GetOptionId(), cmd.GetValue(), matchedOpt)
			if switchErr == nil && a.pendingArchive != nil {
				a.clearPendingArchiveLocked(true, ctx, "info", "turn_end_archive_cancelled", nil)
			}
			return resp, switchErr
		}
		effortNeedsFallback := isEffortOpt && a.onReopenHarness != nil && ctx.Err() == nil &&
			(errors.Is(err, contracts.ErrEffortSwitchRequiresRestart) ||
				(a.session.ActiveTurnID != "" && errors.Is(err, context.DeadlineExceeded)))
		if effortNeedsFallback {
			resp, switchErr := a.handleEffortSwitch(ctx, cmdID, cmd.GetOptionId(), cmd.GetValue(), matchedOpt)
			if switchErr == nil && a.pendingArchive != nil {
				a.clearPendingArchiveLocked(true, ctx, "info", "turn_end_archive_cancelled", nil)
			}
			return resp, switchErr
		}
		return nil, mapDomainError(err)
	}

	if isModeOpt && strings.TrimSpace(cmd.GetValue()) != contracts.ExtractPermissionModeFromConfigOptions(a.session.ConfigOptions) {
		a.pauseDeliveries()
	}
	if !isModeOpt {
		updated = preservePermissionModeOptionIfOmitted(a.session.ConfigOptions, updated)
	}
	seq, _, err := a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, updated, "")
	if err != nil {
		return nil, mapDomainError(err)
	}
	if isModeOpt && contracts.IsYOLOPermissionMode(cmd.GetValue()) {
		a.autoApprovePendingHarnessApprovalsForYOLO(ctx)
	}

	a.idemp.Put(cmdID, cmdAckRecord{
		seq:     seq,
		turnID:  a.session.ActiveTurnID,
		message: "config option updated",
	})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: "config option updated",
	}, nil
}

func configOptionsEqual(a, b []*corev1.SessionConfigOption) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// preservePermissionModeOptionIfOmitted 在底层驱动下发不含权限模式项的配置快照时
//（如 Grok 等原生无 mode 项的 ACP 引擎），保留会话已持久化的权威权限模式选项
//（同时覆盖 yolo 与显式降级后的 default，防静默洗空或触发休眠唤醒回退，BUG 0205）。
func preservePermissionModeOptionIfOmitted(
	prev []*corev1.SessionConfigOption,
	next []*corev1.SessionConfigOption,
) []*corev1.SessionConfigOption {
	if contracts.ExtractPermissionModeFromConfigOptions(next) != "" {
		return next
	}
	var prevModeOpt *corev1.SessionConfigOption
	for _, opt := range prev {
		if opt != nil && contracts.IsPermissionModeOption(opt, opt.GetId()) && strings.TrimSpace(opt.GetCurrentValue()) != "" {
			prevModeOpt = opt
			break
		}
	}
	if prevModeOpt == nil {
		return next
	}
	merged := contracts.CloneSessionConfigOptions(next)
	merged = append(merged, proto.Clone(prevModeOpt).(*corev1.SessionConfigOption))
	return merged
}

// persistConfigOptionsIfChanged 仅在配置项快照实质变化时才持久化并广播 config_options_updated，
// 防止主动命令返回与 Harness 异步 ConfigOptionUpdate 推送或原地重启连续产出重复帧。
func (a *SessionActor) persistConfigOptionsIfChanged(
	ctx context.Context,
	turnID string,
	next []*corev1.SessionConfigOption,
	extSessionID string,
) (uint64, bool, error) {
	cloned := contracts.CloneSessionConfigOptions(next)
	if configOptionsEqual(a.session.ConfigOptions, cloned) {
		return a.session.LatestSeq, false, nil
	}
	nowMs := time.Now().UnixMilli()
	// 同时覆盖驱动原生热切、订阅更新与重建路径，不将旧授权带入下一批。
	if contracts.ExtractPermissionModeFromConfigOptions(cloned) != contracts.ExtractPermissionModeFromConfigOptions(a.session.ConfigOptions) {
		a.pauseDeliveries()
	}
	a.session.ConfigOptions = cloned
	a.setPermissionModeMirror(cloned)
	statusUpd := &contracts.SessionStatusUpdate{
		ConfigOptions: &cloned,
		UpdatedUnixMs: nowMs,
	}
	if strings.TrimSpace(extSessionID) != "" {
		extID := strings.TrimSpace(extSessionID)
		statusUpd.ExternalSessionID = &extID
	}
	prevModelProvider := a.session.ModelProvider
	prevModelID := a.session.ModelID
	if modelVal := extractModelIDFromConfigOptions(cloned); modelVal != "" {
		if p, m, ok := contracts.SplitCompositeModelOptionValue(modelVal); ok {
			provider, modelID := normalizeSessionModelPair(a.session.HarnessKind, p, m)
			a.session.ModelProvider = provider
			a.session.ModelID = modelID
			a.setModelIDMirror(modelID)
			statusUpd.ModelProvider = &provider
			statusUpd.ModelID = &modelID
		} else if p, m, ok := strings.Cut(modelVal, "/"); a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_PI && ok && strings.TrimSpace(p) != "" && strings.TrimSpace(m) != "" {
			// 仅 Pi 采用 provider/modelID 复合选择值；Codex / Claude Code 等外部引擎允许含 `/` 的第三方模型 ID 原样保留（design/0069）。
			provider, modelID := normalizeSessionModelPair(a.session.HarnessKind, p, m)
			a.session.ModelProvider = provider
			a.session.ModelID = modelID
			a.setModelIDMirror(modelID)
			statusUpd.ModelProvider = &provider
			statusUpd.ModelID = &modelID
		} else {
			if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_CODEX && !strings.EqualFold(strings.TrimSpace(a.session.ModelID), modelVal) && a.session.ModelProvider != "" {
				// Codex 切换到不带 provider:: 前缀的新模型时清空陈旧 ModelProvider，由重启或唤醒时按 nativeConfig 重新解析。
				emptyProv := ""
				a.session.ModelProvider = ""
				statusUpd.ModelProvider = &emptyProv
			}
			a.session.ModelID = modelVal
			a.setModelIDMirror(modelVal)
			statusUpd.ModelID = &modelVal
		}
	}
	modelChanged := a.session.ModelProvider != prevModelProvider || a.session.ModelID != prevModelID
	if modelChanged && a.session.ActiveTurnID == "" && a.lastContextWindow != nil {
		// 空闲态切换模型后顺手按新模型目录/配置重校准 MaxTokens，避免残留旧模型上限（design/0095）。
		recalInput := a.lastContextWindow.Clone()
		if strings.TrimSpace(prevModelID) != "" {
			recalInput.MaxTokens = 0
		}
		a.setLastContextWindow(a.calibrateContextWindow(ctx, recalInput))
	}

	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          turnID,
		Event: &corev1.SessionServerFrame_ConfigOptionsUpdated{
			ConfigOptionsUpdated: &corev1.ConfigOptionsUpdatedEvent{
				ConfigOptions: contracts.CloneSessionConfigOptions(cloned),
			},
		},
	}
	seq, err := a.persistAndFanout(ctx, "config_options_updated", frame, nil, statusUpd)
	if err != nil {
		return 0, false, err
	}
	return seq, true, nil
}

func extractModelIDFromConfigOptions(opts []*corev1.SessionConfigOption) string {
	return contracts.ExtractModelFromConfigOptions(opts)
}

// ==============================
// 私有通道 B Turn 增量 Skill 索引构造
// ==============================

// prepareTurnSkillPreamble 在发送 Turn 给底层 Harness 前构造极简 Skill 增量索引（Progressive Disclosure），
// 并返回仅在 StartTurn 成功后才提交差集基线的 commit 回调，避免启动失败丢失通知。
func (a *SessionActor) prepareTurnSkillPreamble(ctx context.Context) (string, func()) {
	if a.skills == nil {
		return "", nil
	}
	// 无技能读取工具通道的驱动（如 agy stream-json、无 SkillTools 的 Bamboo、无 MCP ACP 及休眠态对应会话）
	// 严禁推送通道 B 技能提示，防模型幻觉（design/0095）。
	if !a.exposesSkillToolsLocked() {
		return "", nil
	}
	type deltaPeeker interface {
		PeekSessionDelta(ctx context.Context, sessionID string) (*contracts.SessionSkillDelta, error)
	}
	if peeker, ok := a.skills.(deltaPeeker); ok {
		delta, err := peeker.PeekSessionDelta(ctx, a.sessionID)
		if err == nil && delta.HasChanges() {
			return formatSkillDeltaPreamble(delta), func() {
				_, _ = a.skills.ConsumeSessionDelta(ctx, a.sessionID)
				a.initialSkillsInjected = true
			}
		}
	} else {
		delta, err := a.skills.ConsumeSessionDelta(ctx, a.sessionID)
		if err == nil && delta.HasChanges() {
			a.initialSkillsInjected = true
			return formatSkillDeltaPreamble(delta), nil
		}
	}
	if !a.initialSkillsInjected {
		if a.session.ProjectID == "" {
			var enabled []contracts.SkillRecord
			if lister, ok := a.skills.(contracts.VisibleSessionSkillsLister); ok && lister != nil {
				if visible, verr := lister.ListVisibleSessionSkills(ctx, a.sessionID, "", a.session.WorkspaceRoot); verr == nil {
					enabled = visible
				}
			} else if records, rerr := a.skills.ResolveSessionSkills(ctx, a.sessionID, "", a.session.WorkspaceRoot); rerr == nil {
				for _, r := range records {
					if r.Enabled {
						enabled = append(enabled, r)
					}
				}
			}
			if len(enabled) > 0 {
				return formatInitialSkillsPreamble(enabled), func() {
					a.initialSkillsInjected = true
				}
			}
		}
		return "", func() {
			a.initialSkillsInjected = true
		}
	}
	return "", nil
}

func formatSkillDeltaPreamble(delta *contracts.SessionSkillDelta) string {
	if !delta.HasChanges() {
		return ""
	}
	var b strings.Builder
	b.WriteString("[Verdor Skills Updated]\n")
	shown := 0
	overflow := false
	for _, s := range delta.Added {
		if shown >= contracts.MaxSkillDeltaEntries {
			overflow = true
			break
		}
		b.WriteString("+ ")
		b.WriteString(strings.TrimSpace(s.Name))
		if desc := singleLineSummary(s.Description); desc != "" {
			b.WriteString(" — ")
			b.WriteString(desc)
		}
		b.WriteByte('\n')
		shown++
	}
	for _, name := range delta.Removed {
		if shown >= contracts.MaxSkillDeltaEntries {
			overflow = true
			break
		}
		trimmed := strings.TrimSpace(name)
		if trimmed == "" {
			continue
		}
		b.WriteString("- ")
		b.WriteString(trimmed)
		b.WriteString(" (disabled)\n")
		shown++
	}
	if overflow {
		total := delta.TotalEnabled
		if total <= 0 {
			total = len(delta.Added)
		}
		b.WriteString(fmt.Sprintf("... (total %d enabled skills; call verdor_list_skills() to browse all)\n", total))
	}
	b.WriteString("Call verdor_read_skill(name) when needed.")
	return strings.TrimSpace(b.String())
}

func formatInitialSkillsPreamble(enabled []contracts.SkillRecord) string {
	if len(enabled) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("[Verdor Skills Available]\n")
	limit := len(enabled)
	if limit > contracts.MaxSkillDeltaEntries {
		limit = contracts.MaxSkillDeltaEntries
	}
	for i := 0; i < limit; i++ {
		s := enabled[i]
		b.WriteString("- ")
		b.WriteString(strings.TrimSpace(s.Name))
		if desc := singleLineSummary(s.Description); desc != "" {
			b.WriteString(" — ")
			b.WriteString(desc)
		}
		b.WriteByte('\n')
	}
	if len(enabled) > contracts.MaxSkillDeltaEntries {
		b.WriteString(fmt.Sprintf("... (total %d enabled skills; call verdor_list_skills() to browse all)\n", len(enabled)))
	}
	b.WriteString("Call verdor_read_skill(name) when needed.")
	return strings.TrimSpace(b.String())
}

func singleLineSummary(s string) string {
	cleaned := strings.Join(strings.Fields(s), " ")
	const maxDescRunes = 160
	runes := []rune(cleaned)
	if len(runes) > maxDescRunes {
		return string(runes[:maxDescRunes-3]) + "..."
	}
	return cleaned
}
