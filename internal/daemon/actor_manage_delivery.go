package daemon

import (
	"context"
	"slices"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func deliveryIssue(r contracts.DeliveryRecord) *corev1.DeliveryIssue {
	return &corev1.DeliveryIssue{DeliveryId: r.ClientCmdID, Text: r.Text, State: r.State}
}

func cloneTurnAttachments(in []*corev1.TurnAttachment) []*corev1.TurnAttachment {
	if len(in) == 0 {
		return nil
	}
	out := make([]*corev1.TurnAttachment, 0, len(in))
	for _, att := range in {
		if att == nil {
			continue
		}
		out = append(out, &corev1.TurnAttachment{
			Name:          att.GetName(),
			MimeType:      att.GetMimeType(),
			Kind:          att.GetKind(),
			Data:          slices.Clone(att.GetData()),
			LocalPath:     att.GetLocalPath(),
			SizeBytes:     att.GetSizeBytes(),
			ThumbnailData: slices.Clone(att.GetThumbnailData()),
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// manageDelivery 只操作当前会话中匹配 ID 的一条记录或队列权威控制，绝不调用引擎的 clear_queue。
// 排队撤回、置顶、重排、暂停/恢复与立即发送由同一 Actor 串行裁决；持久化失败不改变内存。
func (a *SessionActor) manageDelivery(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.ManageDeliveryCommand) (*corev1.SendSessionCommandResponse, error) {
	d := &a.delivery
	if d.store == nil {
		return nil, status.Error(codes.Unimplemented, "durable delivery is unavailable")
	}
	if d.restoreErr != nil {
		return nil, mapDomainError(d.restoreErr)
	}
	ackID := strings.TrimSpace(cmd.GetAcknowledgeDeliveryId())
	withdrawID := strings.TrimSpace(cmd.GetWithdrawDeliveryId())
	resumeQueue := cmd.GetResumeQueue()
	promoteID := strings.TrimSpace(cmd.GetPromoteDeliveryId())
	dispatchNowID := strings.TrimSpace(cmd.GetDispatchNowDeliveryId())
	insertNowID := strings.TrimSpace(cmd.GetInsertNowDeliveryId())
	pauseQueue := cmd.GetPauseQueue()
	reorderIDs := cmd.GetReorderDeliveryIds()

	actionCount := 0
	if ackID != "" {
		actionCount++
	}
	if withdrawID != "" {
		actionCount++
	}
	if resumeQueue {
		actionCount++
	}
	if promoteID != "" {
		actionCount++
	}
	if dispatchNowID != "" {
		actionCount++
	}
	if insertNowID != "" {
		actionCount++
	}
	if pauseQueue {
		actionCount++
	}
	if len(reorderIDs) > 0 {
		actionCount++
	}
	if actionCount != 1 || len(cmdID) > 256 || len(ackID+withdrawID+promoteID+dispatchNowID+insertNowID) > 512 {
		return nil, status.Error(codes.InvalidArgument, "specify exactly one delivery action: acknowledge, withdraw, resume_queue, pause_queue, promote, dispatch_now, insert_now, or reorder")
	}

	// 可选 CAS 队列版本校验（BUG 0106）
	if cmd.ExpectedQueueRevision != nil && cmd.GetExpectedQueueRevision() != d.queueRevision {
		return nil, status.Errorf(codes.FailedPrecondition, "queue revision mismatch: expected %d, actual %d", cmd.GetExpectedQueueRevision(), d.queueRevision)
	}

	// 1. 恢复暂停队列
	if resumeQueue {
		if prev, dup := a.idemp.Get(cmdID); dup {
			if prev.message != "resumed" || prev.manageClient != client {
				return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
			}
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            prev.seq,
				TurnId:         prev.turnID,
				Message:        "resumed",
				OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
				StateRevision:  d.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
		if a.harness == nil {
			if a.onEnsureHarness != nil {
				return nil, errHarnessDormant
			}
			return nil, status.Error(codes.FailedPrecondition, "harness is unavailable")
		}
		if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
			return nil, status.Error(codes.FailedPrecondition, "resolve pending approvals or questions before resuming queue")
		}
		d.pausedByGate = false
		d.paused.Store(false)
		d.generation = a.harnessGen
		d.topology = a.deliveryTopology()
		d.queueRevision++
		q := d.snapshot()
		q.Paused = false
		q.DeliveryState = "resumed"
		seq, err := a.persistAndFanout(ctx, "queue_updated", a.queueFrame(q), nil, nil)
		if err != nil {
			return nil, mapDomainError(err)
		}
		if a.session.ActiveTurnID != "" {
			if len(d.boundary.items) > 0 {
				a.armBoundaryGate(true)
				if len(a.activeToolCalls) == 0 {
					a.requestBoundaryStop(ctx)
				}
			}
		} else if len(d.pending) > 0 {
			a.onDeliveryBoundary(true)
		}
		resp := &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:            seq,
			TurnId:         a.session.ActiveTurnID,
			Message:        "resumed",
			OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
			StateRevision:  d.queueRevision,
			ClientCmdId:    cmdID,
		}
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:            seq,
			turnID:         resp.TurnId,
			message:        "resumed",
			manageClient:   client,
			operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
			stateRevision:  d.queueRevision,
		})
		return resp, nil
	}

	// 2. 暂停队列
	if pauseQueue {
		if prev, dup := a.idemp.Get(cmdID); dup {
			if prev.message != "paused" || prev.manageClient != client {
				return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
			}
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            prev.seq,
				TurnId:         prev.turnID,
				Message:        "paused",
				OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
				StateRevision:  d.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
		d.pausedByGate = false
		d.paused.Store(true)
		d.sendNowTargetID = ""
		a.armBoundaryGate(false)
		d.queueRevision++
		q := d.snapshot()
		q.Paused = true
		q.DeliveryState = "paused"
		seq, err := a.persistAndFanout(ctx, "queue_updated", a.queueFrame(q), nil, nil)
		if err != nil {
			return nil, mapDomainError(err)
		}
		resp := &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:            seq,
			TurnId:         a.session.ActiveTurnID,
			Message:        "paused",
			OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
			StateRevision:  d.queueRevision,
			ClientCmdId:    cmdID,
		}
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:            seq,
			turnID:         resp.TurnId,
			message:        "paused",
			manageClient:   client,
			operationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
			stateRevision:  d.queueRevision,
		})
		return resp, nil
	}

	// 3. 置顶指定排队项（promote_delivery_id）
	if promoteID != "" {
		if prev, dup := a.idemp.Get(cmdID); dup {
			if prev.manageID != promoteID || prev.message != "promoted" || prev.manageClient != client {
				return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
			}
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            prev.seq,
				TurnId:         prev.turnID,
				Message:        "promoted",
				DeliveryId:     promoteID,
				OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
				StateRevision:  d.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
		idx := slices.IndexFunc(d.pending, func(r contracts.DeliveryRecord) bool { return r.ClientCmdID == promoteID })
		if idx < 0 {
			return nil, status.Error(codes.FailedPrecondition, "delivery already started or no longer pending")
		}
		if idx > 0 {
			picked := d.pending[idx]
			d.pending = slices.Delete(d.pending, idx, idx+1)
			d.pending = slices.Insert(d.pending, 0, picked)
		}
		d.queueRevision++
		q := d.snapshot()
		q.DeliveryId = promoteID
		q.DeliveryState = "promoted"
		seq, err := a.persistAndFanout(ctx, "queue_updated", a.queueFrame(q), nil, nil)
		if err != nil {
			return nil, mapDomainError(err)
		}
		resp := &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:            seq,
			TurnId:         a.session.ActiveTurnID,
			Message:        "promoted",
			DeliveryId:     promoteID,
			Disposition:    corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED,
			OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
			StateRevision:  d.queueRevision,
			ClientCmdId:    cmdID,
		}
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:            seq,
			turnID:         resp.TurnId,
			message:        "promoted",
			manageID:       promoteID,
			manageClient:   client,
			deliveryID:     promoteID,
			disposition:    resp.Disposition,
			operationState: resp.OperationState,
			stateRevision:  d.queueRevision,
		})
		return resp, nil
	}

	// 4. 权威重排待发队列（reorder_delivery_ids）
	if len(reorderIDs) > 0 {
		if prev, dup := a.idemp.Get(cmdID); dup {
			if prev.message != "reordered" || prev.manageClient != client {
				return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
			}
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            prev.seq,
				TurnId:         prev.turnID,
				Message:        "reordered",
				OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
				StateRevision:  d.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
		if len(reorderIDs) != len(d.pending) {
			return nil, status.Error(codes.FailedPrecondition, "reorder_delivery_ids must match all currently pending follow-up deliveries")
		}
		byID := make(map[string]contracts.DeliveryRecord, len(d.pending))
		for _, r := range d.pending {
			byID[r.ClientCmdID] = r
		}
		reordered := make([]contracts.DeliveryRecord, 0, len(reorderIDs))
		seen := make(map[string]struct{}, len(reorderIDs))
		for _, rawID := range reorderIDs {
			rid := strings.TrimSpace(rawID)
			if _, dup := seen[rid]; dup {
				return nil, status.Error(codes.InvalidArgument, "duplicate delivery id in reorder_delivery_ids")
			}
			rec, ok := byID[rid]
			if !ok {
				return nil, status.Error(codes.FailedPrecondition, "reorder_delivery_ids contains unknown or already dispatched delivery")
			}
			seen[rid] = struct{}{}
			reordered = append(reordered, rec)
		}
		d.pending = reordered
		d.queueRevision++
		q := d.snapshot()
		q.DeliveryState = "reordered"
		seq, err := a.persistAndFanout(ctx, "queue_updated", a.queueFrame(q), nil, nil)
		if err != nil {
			return nil, mapDomainError(err)
		}
		resp := &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:            seq,
			TurnId:         a.session.ActiveTurnID,
			Message:        "reordered",
			OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
			StateRevision:  d.queueRevision,
			ClientCmdId:    cmdID,
		}
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:            seq,
			turnID:         resp.TurnId,
			message:        "reordered",
			manageClient:   client,
			operationState: resp.OperationState,
			stateRevision:  d.queueRevision,
		})
		return resp, nil
	}

	// 5. 服务端权威「立刻发送」指定排队项（dispatch_now_delivery_id）
	if dispatchNowID != "" {
		if prev, dup := a.idemp.Get(cmdID); dup {
			if prev.manageID != dispatchNowID || prev.manageClient != client {
				return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
			}
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            prev.seq,
				TurnId:         prev.turnID,
				Message:        prev.message,
				DeliveryId:     dispatchNowID,
				Disposition:    prev.disposition,
				OperationState: prev.operationState,
				StateRevision:  d.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
		if a.harness == nil {
			if a.onEnsureHarness != nil {
				return nil, errHarnessDormant
			}
			return nil, status.Error(codes.FailedPrecondition, "harness is unavailable")
		}
		if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
			return nil, status.Error(codes.FailedPrecondition, "resolve pending approvals or questions before dispatching")
		}
		if len(d.steering) > 0 {
			return nil, status.Error(codes.FailedPrecondition, "steer still in flight")
		}
		// 从 pending 或 boundary.items 中找到目标项并提至 d.pending[0]
		if idx := slices.IndexFunc(d.pending, func(r contracts.DeliveryRecord) bool { return r.ClientCmdID == dispatchNowID }); idx >= 0 {
			if idx > 0 {
				picked := d.pending[idx]
				d.pending = slices.Delete(d.pending, idx, idx+1)
				d.pending = slices.Insert(d.pending, 0, picked)
			}
		} else if bIdx := slices.IndexFunc(d.boundary.items, func(r contracts.DeliveryRecord) bool { return r.ClientCmdID == dispatchNowID }); bIdx >= 0 {
			if d.boundary.stopping != "" {
				return nil, status.Error(codes.FailedPrecondition, "steer handoff already started")
			}
			picked := d.boundary.items[bIdx]
			d.boundary.items = slices.Delete(d.boundary.items, bIdx, bIdx+1)
			if len(d.boundary.items) == 0 {
				a.armBoundaryGate(false)
			}
			d.pending = slices.Insert(d.pending, 0, picked)
		} else {
			return nil, status.Error(codes.FailedPrecondition, "delivery already started or no longer pending")
		}
		resp, err := a.orchestrateSendNowForHead(ctx, cmdID, client, dispatchNowID)
		if err != nil {
			return nil, err
		}
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:            resp.GetSeq(),
			turnID:         resp.GetTurnId(),
			message:        resp.GetMessage(),
			manageID:       dispatchNowID,
			manageClient:   client,
			deliveryID:     dispatchNowID,
			disposition:    resp.GetDisposition(),
			operationState: resp.GetOperationState(),
			stateRevision:  d.queueRevision,
		})
		return resp, nil
	}

	// 5.5 服务端权威「插入当前轮」指定排队项（insert_now_delivery_id，BUG 0138）。
	// 严格不中断当前任务、不触发 Interrupt / Cancel / 停段重发；不支持或状态不满足时保留原队列项不变。
	if insertNowID != "" {
		if prev, dup := a.idemp.Get(cmdID); dup {
			if prev.manageID != insertNowID || (prev.message != "steering" && prev.message != "waiting_approval" && prev.message != "waiting_boundary") || prev.manageClient != client {
				return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
			}
			return &corev1.SendSessionCommandResponse{
				Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:            prev.seq,
				TurnId:         prev.turnID,
				Message:        prev.message,
				DeliveryId:     insertNowID,
				Disposition:    prev.disposition,
				OperationState: prev.operationState,
				StateRevision:  d.queueRevision,
				ClientCmdId:    cmdID,
			}, nil
		}
		if a.harness == nil {
			if a.onEnsureHarness != nil {
				return nil, errHarnessDormant
			}
			return nil, status.Error(codes.FailedPrecondition, "harness is unavailable")
		}
		if a.session.ActiveTurnID == "" {
			return nil, status.Error(codes.FailedPrecondition, "no active turn to insert into")
		}
		if !delivery.SupportsNonInterruptingSteer(a.harness) {
			return nil, status.Error(codes.Unimplemented, "当前引擎暂不支持运行中插入当前轮，消息保留在排队中")
		}
		if a.isWaitingForDecision() {
			return nil, status.Error(codes.FailedPrecondition, "session is awaiting user decision")
		}
		if !a.deliveryScopeAllowsInsert() {
			return nil, status.Error(codes.FailedPrecondition, "delivery unavailable; recover paused messages first")
		}
		idx := slices.IndexFunc(d.pending, func(r contracts.DeliveryRecord) bool { return r.ClientCmdID == insertNowID })
		if idx < 0 {
			return nil, status.Error(codes.FailedPrecondition, "delivery already started or no longer pending")
		}
		picked := d.pending[idx]
		tier := classifySteerCapability(a.harness)
		isCoopBoundary := tier == corev1.SteerCapability_STEER_CAPABILITY_COOPERATIVE_BOUNDARY
		if !isCoopBoundary && (len(picked.Attachments) > 0 || picked.ModelProvider != "" || picked.ModelID != "") {
			return nil, status.Error(codes.Unimplemented, "带附件或切换模型的消息暂不支持原生插入当前轮，消息保留在排队中")
		}
		deferForApproval := a.hasPendingApprovalsInLoop()
		displayText := deliveryDisplayText(picked)
		q := d.snapshot()
		q.FollowUp = slices.Delete(q.FollowUp, idx, idx+1)
		q.FollowUpIds = slices.Delete(q.FollowUpIds, idx, idx+1)
		if isCoopBoundary || deferForApproval {
			q.Steering = slices.Insert(q.Steering, len(q.SteeringIds), displayText)
			q.SteeringIds = append(q.SteeringIds, picked.ClientCmdID)
			q.DeliveryState = "pending"
		} else {
			q.Steering = append(q.Steering, displayText)
			q.DeliveryState = "dispatching"
		}
		if len(q.SteeringIds)+len(q.FollowUpIds) == 0 {
			q.Paused = false
		}
		q.DeliveryId = insertNowID
		var (
			seq uint64
			err error
		)
		if isCoopBoundary || deferForApproval {
			// 协作边界或审批未决期间仅由 FollowUp 转为待插队，数据库记录保持 pending，仅落盘队列投影事件（BUG 0147）。
			nextRev := d.queueRevision + 1
			q.QueueRevision = nextRev
			seq, err = a.persistAndFanout(ctx, "queue_updated", a.queueFrame(q), nil, nil)
			if err != nil {
				return nil, mapDomainError(err)
			}
			d.queueRevision = nextRev
		} else {
			seq, err = a.commitDelivery(ctx, q, nil, insertNowID)
			if err != nil {
				return nil, err
			}
		}
		d.pending = slices.Delete(d.pending, idx, idx+1)
		if d.sendNowTargetID == insertNowID {
			d.sendNowTargetID = ""
		}
		d.paused.Store(q.Paused)
		picked.Intent = string(delivery.Steer)
		picked.TargetTurnID = a.session.ActiveTurnID
		picked.Seq = seq
		var (
			msgLabel string
			disp     corev1.DeliveryDisposition
			opState  corev1.CommandOperationState
		)
		if isCoopBoundary {
			picked.State = "pending"
			d.boundary.items = append(d.boundary.items, picked)
			if !deferForApproval && !d.paused.Load() {
				a.armBoundaryGate(true)
			}
			if deferForApproval {
				msgLabel = "waiting_approval"
				disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL
			} else {
				msgLabel = "waiting_boundary"
				disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_BOUNDARY
			}
			opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING
		} else if deferForApproval {
			picked.State = "pending"
			d.steerDeferred = append(d.steerDeferred, picked)
			msgLabel = "waiting_approval"
			disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_WAITING_APPROVAL
			opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_PENDING
		} else {
			picked.State = "dispatching"
			d.steering = append(d.steering, picked)
			if len(d.steering) == 1 {
				a.startSteer(nil)
			}
			msgLabel = "steering"
			disp = corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STEERING
			opState = corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING
		}
		resp := &corev1.SendSessionCommandResponse{
			Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:            seq,
			TurnId:         picked.TargetTurnID,
			Message:        msgLabel,
			DeliveryId:     insertNowID,
			Disposition:    disp,
			OperationState: opState,
			StateRevision:  d.queueRevision,
			ClientCmdId:    cmdID,
		}
		a.idemp.Put(cmdID, cmdAckRecord{
			seq:            seq,
			turnID:         resp.TurnId,
			message:        msgLabel,
			manageID:       insertNowID,
			manageClient:   client,
			deliveryID:     insertNowID,
			disposition:    resp.Disposition,
			operationState: resp.OperationState,
			stateRevision:  d.queueRevision,
		})
		return resp, nil
	}

	// 6. 已有动作：撤回或确认问题条目
	id, state := withdrawID, "withdrawn"
	if ackID != "" {
		id, state = ackID, "acknowledged"
	}
	if prev, dup := a.idemp.Get(cmdID); dup {
		if prev.manageID != id || prev.message != state || prev.manageClient != client {
			return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
		}
		return &corev1.SendSessionCommandResponse{
			Status:              corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
			Seq:                 prev.seq,
			TurnId:              prev.turnID,
			Message:             state,
			ClearedSteering:     slices.Clone(prev.clearedSteering),
			ClearedFollowUp:     slices.Clone(prev.clearedFollowUp),
			DeliveryId:          id,
			OperationState:      corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
			StateRevision:       d.queueRevision,
			ClientCmdId:         cmdID,
			RestoredAttachments: cloneTurnAttachments(prev.restoredAttachments),
		}, nil
	}
	if old, err := d.store.GetDelivery(ctx, a.sessionID, cmdID); err != nil {
		return nil, mapDomainError(err)
	} else if old != nil {
		return nil, status.Error(codes.AlreadyExists, "delivery command id already used")
	}
	q := d.snapshot()
	q.DeliveryId, q.DeliveryState = id, state
	resp := &corev1.SendSessionCommandResponse{
		Status:         corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Message:        state,
		TurnId:         a.session.ActiveTurnID,
		DeliveryId:     id,
		OperationState: corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
		ClientCmdId:    cmdID,
	}
	matches := func(r contracts.DeliveryRecord) bool { return r.ClientCmdID == id }
	var source *[]contracts.DeliveryRecord
	var idx int
	switch {
	case ackID != "":
		source = &d.issues
		idx = slices.IndexFunc(d.issues, matches)
		if idx < 0 {
			return nil, status.Error(codes.FailedPrecondition, "delivery is not awaiting review")
		}
		q.Issues = slices.Delete(q.Issues, idx, idx+1)
	case slices.ContainsFunc(d.boundary.items, matches):
		if d.boundary.stopping != "" {
			return nil, status.Error(codes.FailedPrecondition, "steer handoff already started")
		}
		source = &d.boundary.items
		idx = slices.IndexFunc(*source, matches)
		resp.ClearedSteering = []string{(*source)[idx].Text}
		resp.RestoredAttachments = cloneTurnAttachments((*source)[idx].Attachments)
		q.Steering = slices.Delete(q.Steering, idx, idx+1)
		q.SteeringIds = slices.Delete(q.SteeringIds, idx, idx+1)
	case slices.ContainsFunc(d.steerDeferred, matches):
		source = &d.steerDeferred
		idx = slices.IndexFunc(*source, matches)
		resp.ClearedSteering = []string{(*source)[idx].Text}
		resp.RestoredAttachments = cloneTurnAttachments((*source)[idx].Attachments)
		snapIdx := len(d.boundary.items) + idx
		q.Steering = slices.Delete(q.Steering, snapIdx, snapIdx+1)
		q.SteeringIds = slices.Delete(q.SteeringIds, snapIdx, snapIdx+1)
	default:
		source = &d.pending
		idx = slices.IndexFunc(*source, matches)
		if idx < 0 {
			return nil, status.Error(codes.FailedPrecondition, "delivery already started or no longer pending")
		}
		resp.ClearedFollowUp = []string{(*source)[idx].Text}
		resp.RestoredAttachments = cloneTurnAttachments((*source)[idx].Attachments)
		q.FollowUp = slices.Delete(q.FollowUp, idx, idx+1)
		q.FollowUpIds = slices.Delete(q.FollowUpIds, idx, idx+1)
	}
	if len(q.SteeringIds)+len(q.FollowUpIds) == 0 {
		q.Paused = false
	}
	seq, err := a.commitDelivery(ctx, q, nil, id)
	if err != nil {
		return nil, err
	}
	*source = slices.Delete(*source, idx, idx+1)
	if d.sendNowTargetID == id {
		d.sendNowTargetID = ""
	}
	d.paused.Store(q.Paused)
	if source == &d.boundary.items && len(*source) == 0 {
		a.armBoundaryGate(false)
	}
	resp.Seq = seq
	resp.StateRevision = d.queueRevision
	a.idemp.Put(cmdID, cmdAckRecord{
		seq:                 seq,
		turnID:              resp.TurnId,
		message:             state,
		manageID:            id,
		manageClient:        client,
		clearedSteering:     slices.Clone(resp.ClearedSteering),
		clearedFollowUp:     slices.Clone(resp.ClearedFollowUp),
		restoredAttachments: cloneTurnAttachments(resp.RestoredAttachments),
		deliveryID:          id,
		operationState:      corev1.CommandOperationState_COMMAND_OPERATION_STATE_COMPLETED,
		stateRevision:       d.queueRevision,
	})
	return resp, nil
}
