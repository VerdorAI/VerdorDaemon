package daemon

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 私有投递意图路由与幂等结果查询（BUG 0106）
// ==============================

type cmdResultQueryReq struct {
	ctx    context.Context
	cmdID  string
	respCh chan cmdResultQueryResp
}

type cmdResultQueryResp struct {
	resp *corev1.GetSessionCommandResultResponse
	err  error
}

func deliveryRecordStatusToProto(r *contracts.DeliveryRecord) (corev1.DeliveryDisposition, corev1.CommandOperationState) {
	if r == nil {
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_UNSPECIFIED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_UNSPECIFIED
	}
	switch r.State {
	case "pending":
		if r.Intent == string(delivery.Steer) {
			return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_BOUNDARY, corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING
		}
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING
	case "dispatching":
		if r.Intent == string(delivery.Steer) {
			return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING, corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
		}
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
	case "accepted":
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED
	case "rejected":
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_UNSPECIFIED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_REJECTED
	case "unknown":
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_UNSPECIFIED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_UNKNOWN
	case "withdrawn", "cleared", "acknowledged":
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_UNSPECIFIED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED
	default:
		return corev1.DeliveryDisposition_DELIVERY_DISPOSITION_UNSPECIFIED, corev1.CommandOperationState_COMMAND_OPERATION_STATE_UNSPECIFIED
	}
}

// GetCommandResult 通过 Actor 串行邮箱查询指定 client_cmd_id 的权威命令受理与执行状态。
func (a *SessionActor) GetCommandResult(ctx context.Context, cmdID string) (*corev1.GetSessionCommandResultResponse, error) {
	respCh := make(chan cmdResultQueryResp, 1)
	req := cmdResultQueryReq{ctx: ctx, cmdID: cmdID, respCh: respCh}
	select {
	case a.cmdResultCh <- req:
	case <-a.doneCh:
		if a.isEvicting() {
			return nil, errActorEvicting
		}
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}
	select {
	case res := <-respCh:
		return res.resp, res.err
	case <-a.doneCh:
		if a.isEvicting() {
			return nil, errActorEvicting
		}
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}
}

func (a *SessionActor) handleGetCommandResult(ctx context.Context, cmdID string) (*corev1.GetSessionCommandResultResponse, error) {
	id := strings.TrimSpace(cmdID)
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "client_cmd_id is required")
	}
	if prev, ok := a.idemp.Get(id); ok {
		opState := prev.operationState
		if opState == corev1.CommandOperationState_COMMAND_OPERATION_STATE_UNSPECIFIED {
			opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED
		}
		return &corev1.GetSessionCommandResultResponse{
			Found:             true,
			Status:            corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:               prev.seq,
			TurnId:            prev.turnID,
			Message:           prev.message,
			OperationId:       prev.operationID,
			DeliveryId:        prev.deliveryID,
			Disposition:       prev.disposition,
			OperationState:    opState,
			StateRevision:     prev.stateRevision,
			ClientCmdId:       id,
			ApprovalExecution: cloneApprovalExecution(prev.approvalExecution),
		}, nil
	}
	if a.delivery.store != nil {
		rec, err := a.delivery.store.GetDelivery(ctx, a.sessionID, id)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if rec != nil {
			disp, opState := deliveryRecordStatusToProto(rec)
			return &corev1.GetSessionCommandResultResponse{
				Found:          true,
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
				Seq:            rec.Seq,
				TurnId:         rec.TargetTurnID,
				Message:        rec.State,
				DeliveryId:     rec.ClientCmdID,
				Disposition:    disp,
				OperationState: opState,
				StateRevision:  a.delivery.queueRevision,
				ClientCmdId:    id,
			}, nil
		}
	}
	// 重启或 Actor 重建后内存幂等表已空，兜底回溯已落盘的 user_turn_committed 事件防止对账漏判（BUG 0135）。
	if lookup, ok := a.store.(contracts.CommittedTurnLookupStore); ok && lookup != nil {
		receipt, err := lookup.FindCommittedTurnByClientCmdID(ctx, a.sessionID, id)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if receipt != nil {
			opState := corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED
			if a.session.ActiveTurnID != "" && a.session.ActiveTurnID == receipt.TurnID {
				opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
			}
			return &corev1.GetSessionCommandResultResponse{
				Found:          true,
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
				Seq:            receipt.Seq,
				TurnId:         receipt.TurnID,
				Message:        "turn accepted",
				Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
				OperationState: opState,
				StateRevision:  a.delivery.queueRevision,
				ClientCmdId:    id,
			}, nil
		}
	}
	return &corev1.GetSessionCommandResultResponse{
		Found:       false,
		ClientCmdId: id,
	}, nil
}

// handleDeliverTurn 作为多端统一的用户投递意图入口，由 Daemon 依据执行时真实会话状态与能力权威裁决：
//   - AUTO：空闲直发、运行中持久排队；
//   - ENQUEUE：空闲无门控可直发，否则持久排队；
//   - INSERT：运行中优先原生/边界插队（严禁默许升级为硬中断）；
//   - SEND_NOW：明确立即执行，运行中由 Daemon 原子编排中断 → 排空 → 续发；
//   - REPLY：决策回复，空闲直发、运行中队首高优且禁止合并。
func (a *SessionActor) handleDeliverTurn(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	cmdID := strings.TrimSpace(req.GetClientCmdId())
	if cmdID == "" {
		return nil, status.Error(codes.InvalidArgument, "client_cmd_id is required for deliver_turn")
	}
	cmd := req.GetDeliverTurn()
	if cmd == nil || cmd.GetContent() == nil {
		return nil, status.Error(codes.InvalidArgument, "deliver_turn content is required")
	}
	content := cmd.GetContent()
	if strings.TrimSpace(content.GetPrompt()) == "" && len(content.GetAttachments()) == 0 && len(content.GetMentions()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "delivery prompt or attachments are required")
	}
	a.recordClientLocale(ctx)

	intent := cmd.GetIntent()
	if intent == corev1.DeliveryIntent_DELIVERY_INTENT_UNSPECIFIED {
		intent = corev1.DeliveryIntent_DELIVERY_INTENT_AUTO
	}

	// 1. 优先命中内存幂等表或持久投递表，确保弱网同 ID 重试稳定返回原始处置结果。
	if prev, dup := a.idemp.Get(cmdID); dup {
		if prev.manageID != "" {
			return nil, status.Error(codes.AlreadyExists, "command id used for delivery management")
		}
		return &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
			Seq:            prev.seq,
			TurnId:         prev.turnID,
			Message:        prev.message,
			OperationId:    prev.operationID,
			DeliveryId:     prev.deliveryID,
			Disposition:    prev.disposition,
			OperationState: prev.operationState,
			StateRevision:  prev.stateRevision,
			ClientCmdId:    cmdID,
		}, nil
	}
	if a.delivery.store != nil {
		if old, err := a.delivery.store.GetDelivery(ctx, a.sessionID, cmdID); err != nil {
			return nil, mapDomainError(err)
		} else if old != nil {
			if old.ClientID != client.ID || old.ClientKind != client.Kind || old.Text != content.GetPrompt() {
				return nil, status.Error(codes.AlreadyExists, "delivery command id already used")
			}
			disp, opState := deliveryRecordStatusToProto(old)
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            old.Seq,
				TurnId:         old.TargetTurnID,
				Message:        old.State,
				DeliveryId:     old.ClientCmdID,
				Disposition:    disp,
				OperationState: opState,
				StateRevision:  a.delivery.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
	}
	// 兜底查询已落盘的 user_turn_committed，保障重启或 Actor 驱逐后相同 client_cmd_id 重试稳定返回 DUPLICATE（BUG 0135）。
	if lookup, ok := a.store.(contracts.CommittedTurnLookupStore); ok && lookup != nil {
		if receipt, err := lookup.FindCommittedTurnByClientCmdID(ctx, a.sessionID, cmdID); err != nil {
			return nil, mapDomainError(err)
		} else if receipt != nil {
			opState := corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED
			if a.session.ActiveTurnID != "" && a.session.ActiveTurnID == receipt.TurnID {
				opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
			}
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            receipt.Seq,
				TurnId:         receipt.TurnID,
				Message:        "turn accepted",
				Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
				OperationState: opState,
				StateRevision:  a.delivery.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
	}

	// 2. 仅当调用方显式要求 CAS 且语义绑定特定运行轮（INSERT / SEND_NOW）或已切入其他不同活跃轮时拒绝；
	// 对 AUTO / ENQUEUE / REPLY 若原目标轮恰好在同毫秒结算回到空闲态，自动顺延按空闲态直发/正常排队，杜绝尾毫秒误拒单（BUG 0135）。
	expectedTurnID := ""
	if cmd.ExpectedTurnId != nil {
		expectedTurnID = strings.TrimSpace(cmd.GetExpectedTurnId())
		if expectedTurnID != "" && expectedTurnID != a.session.ActiveTurnID {
			strictTargetMatch := intent == corev1.DeliveryIntent_DELIVERY_INTENT_INSERT ||
				intent == corev1.DeliveryIntent_DELIVERY_INTENT_SEND_NOW
			if strictTargetMatch || a.session.ActiveTurnID != "" {
				return nil, status.Error(codes.FailedPrecondition, "delivery target is no longer active")
			}
			expectedTurnID = ""
		}
	}

	isRunning := a.session.ActiveTurnID != "" || a.delivery.hasActiveSteer()
	hasGate := a.hasPendingApprovalsInLoop() || a.isWaitingForDecision()

	// 休眠/延迟激活态下，常规发送（AUTO / ENQUEUE / REPLY / SEND_NOW / 非运行中 INSERT）无需阻塞等待外部引擎唤醒：
	// 直接由下方路由执行即时落库 + 后台异步单飞唤醒，或写入 SQLite 持久队列。
	if a.harness == nil {
		if a.onEnsureHarness == nil {
			if intent == corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE &&
				a.delivery.store != nil &&
				(hasGate || a.delivery.hasPending()) {
				return a.acceptDeliveryWithParams(ctx, cmdID, client, deliveryAcceptParams{
					intent:          delivery.FollowUp,
					text:            content.GetPrompt(),
					targetTurnID:    expectedTurnID,
					mentions:        append([]string(nil), content.GetMentions()...),
					modelProvider:   strings.TrimSpace(content.GetModelProvider()),
					modelID:         strings.TrimSpace(content.GetModelId()),
					attachments:     content.GetAttachments(),
					isDecisionReply: content.GetIsDecisionReply(),
				})
			}
			return nil, status.Error(codes.FailedPrecondition, "harness session is not initialized")
		}
		// 仅运行中同轮 INSERT（需探测驱动 Steer 能力）或带附件的非阻塞问答预检回退同步唤醒。
		if intent == corev1.DeliveryIntent_DELIVERY_INTENT_INSERT && isRunning {
			return nil, errHarnessDormant
		}
	}

	switch intent {
	case corev1.DeliveryIntent_DELIVERY_INTENT_REPLY:
		replyCmd := &corev1.SubmitTurnCommand{
			Prompt:          content.GetPrompt(),
			Mentions:        append([]string(nil), content.GetMentions()...),
			ModelProvider:   content.GetModelProvider(),
			ModelId:         content.GetModelId(),
			Attachments:     content.GetAttachments(),
			IsDecisionReply: true,
		}
		if !isRunning {
			return a.handleSubmitTurn(ctx, cmdID, client, replyCmd)
		}
		if a.canHandoffAsyncWaitTurn() {
			if a.canHandoffAsyncWaitTurnForCommand(replyCmd) {
				if handoffer, ok := a.harness.(contracts.AsyncWaitTurnHandoffer); ok && handoffer.CanHandoffAsyncWaitTurn(a.session.ActiveTurnID) {
					return a.handleAsyncWaitTurnHandoff(ctx, cmdID, client, replyCmd, handoffer)
				}
			}
			if a.canNativeSteerDuringAsyncWait(replyCmd) {
				return a.acceptAsyncWaitNativeSteer(ctx, cmdID, client, replyCmd)
			}
		}
		return a.acceptDeliveryWithParams(ctx, cmdID, client, deliveryAcceptParams{
			intent:          delivery.FollowUp,
			text:            replyCmd.GetPrompt(),
			targetTurnID:    expectedTurnID,
			mentions:        replyCmd.GetMentions(),
			modelProvider:   strings.TrimSpace(replyCmd.GetModelProvider()),
			modelID:         strings.TrimSpace(replyCmd.GetModelId()),
			attachments:     replyCmd.GetAttachments(),
			isDecisionReply: true,
			headPriority:    true,
		})

	case corev1.DeliveryIntent_DELIVERY_INTENT_AUTO:
		if !isRunning {
			return a.handleSubmitTurn(ctx, cmdID, client, content)
		}
		// 前景异步等待态（WAITING_ASYNC）下主对话已收束，用户发送的新消息允许直接乐观直发：
		// 1) 优先通过驱动无损热交接（如 Antigravity ACP 同会话重入 Prompt）立即结算旧轮并开启全新逻辑回合；
		// 2) 其次对支持原生无中断 Steer 的驱动（如 Codex / Pi，无富载荷阻拦时）立即送达引擎，避免落入排队干等；
		// 3) 仅不支持热交接且无原生 Steer 的驱动安全回退至持久排队，绝不丢消息或误杀后台任务。
		if a.canHandoffAsyncWaitTurn() {
			if a.canHandoffAsyncWaitTurnForCommand(content) {
				if handoffer, ok := a.harness.(contracts.AsyncWaitTurnHandoffer); ok && handoffer.CanHandoffAsyncWaitTurn(a.session.ActiveTurnID) {
					return a.handleAsyncWaitTurnHandoff(ctx, cmdID, client, content, handoffer)
				}
			}
			if a.canNativeSteerDuringAsyncWait(content) {
				return a.acceptAsyncWaitNativeSteer(ctx, cmdID, client, content)
			}
		}
		return a.acceptDeliveryWithParams(ctx, cmdID, client, deliveryAcceptParams{
			intent:          delivery.FollowUp,
			text:            content.GetPrompt(),
			targetTurnID:    expectedTurnID,
			mentions:        append([]string(nil), content.GetMentions()...),
			modelProvider:   strings.TrimSpace(content.GetModelProvider()),
			modelID:         strings.TrimSpace(content.GetModelId()),
			attachments:     content.GetAttachments(),
			isDecisionReply: content.GetIsDecisionReply(),
		})

	case corev1.DeliveryIntent_DELIVERY_INTENT_ENQUEUE:
		if !isRunning && !hasGate && !a.delivery.hasPending() {
			return a.handleSubmitTurn(ctx, cmdID, client, content)
		}
		return a.acceptDeliveryWithParams(ctx, cmdID, client, deliveryAcceptParams{
			intent:          delivery.FollowUp,
			text:            content.GetPrompt(),
			targetTurnID:    expectedTurnID,
			mentions:        append([]string(nil), content.GetMentions()...),
			modelProvider:   strings.TrimSpace(content.GetModelProvider()),
			modelID:         strings.TrimSpace(content.GetModelId()),
			attachments:     content.GetAttachments(),
			isDecisionReply: content.GetIsDecisionReply(),
		})

	case corev1.DeliveryIntent_DELIVERY_INTENT_INSERT:
		if !isRunning {
			return a.handleSubmitTurn(ctx, cmdID, client, content)
		}
		// INSERT 严禁默许升级为硬中断；由 acceptDeliveryWithParams 校验原生/边界插队能力。
		return a.acceptDeliveryWithParams(ctx, cmdID, client, deliveryAcceptParams{
			intent:        delivery.Steer,
			text:          content.GetPrompt(),
			targetTurnID:  expectedTurnID,
			mentions:      append([]string(nil), content.GetMentions()...),
			modelProvider: strings.TrimSpace(content.GetModelProvider()),
			modelID:       strings.TrimSpace(content.GetModelId()),
			attachments:   content.GetAttachments(),
		})

	case corev1.DeliveryIntent_DELIVERY_INTENT_SEND_NOW:
		if hasGate {
			return nil, status.Error(codes.FailedPrecondition, "session is awaiting approval or user decision")
		}
		if !isRunning {
			return a.handleSubmitTurn(ctx, cmdID, client, content)
		}
		if len(a.delivery.steering) > 0 {
			return nil, status.Error(codes.FailedPrecondition, "steer still in flight")
		}
		// 先持久化至队首，避免中断完成后进程崩盘丢消息。
		enqResp, err := a.acceptDeliveryWithParams(ctx, cmdID, client, deliveryAcceptParams{
			intent:           delivery.FollowUp,
			text:             content.GetPrompt(),
			targetTurnID:     expectedTurnID,
			mentions:         append([]string(nil), content.GetMentions()...),
			modelProvider:    strings.TrimSpace(content.GetModelProvider()),
			modelID:          strings.TrimSpace(content.GetModelId()),
			attachments:      content.GetAttachments(),
			isDecisionReply:  content.GetIsDecisionReply(),
			headPriority:     true,
			allowWhilePaused: true,
		})
		if err != nil {
			return nil, err
		}
		return a.orchestrateSendNowForHead(ctx, cmdID, client, enqResp.GetDeliveryId())

	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported delivery intent")
	}
}

// orchestrateSendNowForHead 由 Daemon 原子编排“中断当前轮 → 排空 → 立即续发队首目标项”，
// 彻底取代客户端 sendNowTargetIdRef 与运行态下降沿触发逻辑（BUG 0106）。
func (a *SessionActor) orchestrateSendNowForHead(ctx context.Context, cmdID string, client ClientIdentity, targetDeliveryID string) (*corev1.SendSessionCommandResponse, error) {
	d := &a.delivery
	d.sendNowTargetID = targetDeliveryID

	// 1. 如当前仍有活跃轮次，先在服务端权威中断。
	if a.session.ActiveTurnID != "" {
		activeTurn := a.session.ActiveTurnID
		_, intErr := a.handleInterrupt(ctx, "sendnow_int_"+uuid.NewString(), client, &corev1.InterruptCommand{
			TurnId: activeTurn,
			Reason: "user_send_now",
		})
		if intErr != nil {
			// 中断本身出错时保留持久化队首，提示用户可手动恢复。
			d.sendNowTargetID = ""
			return nil, intErr
		}
	}

	// 2. 解除中断引发的队列暂停，确保队首目标项可立即出队。
	d.pausedByGate = false
	d.paused.Store(false)
	d.generation = a.harnessGen
	d.topology = a.deliveryTopology()

	// 3. 尝试立即出队并启动新轮（handleSubmitTurn 内置 drainingTurnID 短窗排空重试）。
	resp, err := a.dispatchPendingDeliveryByID(ctx, targetDeliveryID)
	if err != nil {
		// 若底层驱动尚未排空，保留 sendNowTargetID 等待迟到 TurnSettled 排空后自动续发。
		if a.drainingTurnID != "" && len(d.pending) > 0 && d.pending[0].ClientCmdID == targetDeliveryID {
			a.publishQueue(ctx)
			ack := &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
				Seq:            a.session.LatestSeq,
				Message:        "interrupting for immediate dispatch",
				DeliveryId:     targetDeliveryID,
				Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_INTERRUPTING,
				OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING,
				StateRevision:  d.queueRevision,
				ClientCmdId:    cmdID,
			}
			a.idemp.Put(cmdID, cmdAckRecord{
				seq:            ack.Seq,
				turnID:         ack.TurnId,
				message:        ack.Message,
				deliveryID:     targetDeliveryID,
				disposition:    ack.Disposition,
				operationState: ack.OperationState,
				stateRevision:  d.queueRevision,
			})
			return ack, nil
		}
		d.sendNowTargetID = ""
		a.pauseDeliveries()
		return nil, err
	}

	d.sendNowTargetID = ""
	a.publishQueue(ctx)
	ack := &corev1.SendSessionCommandResponse{
		Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:            resp.GetSeq(),
		TurnId:         resp.GetTurnId(),
		Message:        "dispatched immediately",
		DeliveryId:     targetDeliveryID,
		Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED,
		OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING,
		StateRevision:  d.queueRevision,
		ClientCmdId:    cmdID,
	}
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:            ack.Seq,
		turnID:         ack.TurnId,
		message:        ack.Message,
		deliveryID:     targetDeliveryID,
		disposition:    ack.Disposition,
		operationState: ack.OperationState,
		stateRevision:  d.queueRevision,
	})
	return ack, nil
}

// dispatchPendingDeliveryByID 精确出队当前位于 d.pending[0] 的指定目标项并启动新轮。
func (a *SessionActor) dispatchPendingDeliveryByID(ctx context.Context, targetID string) (*corev1.SendSessionCommandResponse, error) {
	d := &a.delivery
	if len(d.pending) == 0 || d.pending[0].ClientCmdID != targetID {
		return nil, status.Error(codes.FailedPrecondition, "target delivery is no longer queued")
	}
	item := d.pending[0]
	client := ClientIdentity{ID: item.ClientID, Kind: item.ClientKind}
	return a.handleSubmitTurn(ctx, "sendnow_"+uuid.NewString(), client, &corev1.SubmitTurnCommand{
		Prompt:          item.Text,
		Mentions:        append([]string(nil), item.Mentions...),
		ModelProvider:   item.ModelProvider,
		ModelId:         item.ModelID,
		Attachments:     item.Attachments,
		IsDecisionReply: item.IsDecisionReply,
	}, item.ClientCmdID)
}

// maybeResumeDeferredSendNow 在旧轮排空事件到达后自动续发等待中的 SEND_NOW 目标项。
func (a *SessionActor) maybeResumeDeferredSendNow(ctx context.Context) {
	d := &a.delivery
	targetID := strings.TrimSpace(d.sendNowTargetID)
	if targetID == "" || a.session.ActiveTurnID != "" || a.harness == nil {
		return
	}
	if len(d.pending) == 0 || d.pending[0].ClientCmdID != targetID {
		d.sendNowTargetID = ""
		return
	}
	d.sendNowTargetID = ""
	if _, err := a.dispatchPendingDeliveryByID(ctx, targetID); err != nil {
		a.pauseDeliveries()
	}
	a.publishQueue(ctx)
}
