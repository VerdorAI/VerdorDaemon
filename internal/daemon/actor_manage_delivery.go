package daemon

import (
	"context"
	"slices"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func deliveryIssue(r contracts.DeliveryRecord) *corev1.DeliveryIssue {
	return &corev1.DeliveryIssue{DeliveryId: r.ClientCmdID, Text: r.Text, State: r.State}
}

// manageDelivery 只操作当前会话中匹配 ID 的一条记录，绝不调用引擎的 clear_queue。
// 排队撤回与领取批次由同一 Actor 串行裁决，SQLite 再校验前态；持久化失败不改变内存。
func (a *SessionActor) manageDelivery(ctx context.Context, cmdID string, client ClientIdentity, cmd *corev1.ManageDeliveryCommand) (*corev1.SendSessionCommandResponse, error) {
	d := &a.delivery
	if d.store == nil {
		return nil, status.Error(codes.Unimplemented, "durable delivery is unavailable")
	}
	if d.restoreErr != nil {
		return nil, mapDomainError(d.restoreErr)
	}
	ackID, withdrawID, resumeQueue := cmd.GetAcknowledgeDeliveryId(), cmd.GetWithdrawDeliveryId(), cmd.GetResumeQueue()
	actionCount := 0
	if strings.TrimSpace(ackID) != "" {
		actionCount++
	}
	if strings.TrimSpace(withdrawID) != "" {
		actionCount++
	}
	if resumeQueue {
		actionCount++
	}
	if actionCount != 1 || len(cmdID) > 256 || len(ackID+withdrawID) > 256 {
		return nil, status.Error(codes.InvalidArgument, "specify exactly one delivery action: acknowledge, withdraw, or resume_queue")
	}
	if resumeQueue {
		if prev, dup := a.idemp.Get(cmdID); dup {
			if prev.message != "resumed" || prev.manageClient != client {
				return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
			}
			return &corev1.SendSessionCommandResponse{
				Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE,
				Seq:     prev.seq,
				TurnId:  prev.turnID,
				Message: "resumed",
			}, nil
		}
		if a.harness == nil {
			return nil, status.Error(codes.FailedPrecondition, "harness is unavailable")
		}
		if a.hasPendingApprovalsInLoop() || a.isWaitingForDecision() {
			return nil, status.Error(codes.FailedPrecondition, "resolve pending approvals or questions before resuming queue")
		}
		d.pausedByGate = false
		d.paused.Store(false)
		d.generation = a.harnessGen
		d.topology = a.deliveryTopology()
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
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     seq,
			TurnId:  a.session.ActiveTurnID,
			Message: "resumed",
		}
		a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: resp.TurnId, message: "resumed", manageClient: client})
		return resp, nil
	}
	id, state := withdrawID, "withdrawn"
	if ackID != "" {
		id, state = ackID, "acknowledged"
	}
	if prev, dup := a.idemp.Get(cmdID); dup {
		if prev.manageID != id || prev.message != state || prev.manageClient != client {
			return nil, status.Error(codes.AlreadyExists, "delivery management command id already used")
		}
		return &corev1.SendSessionCommandResponse{Status: corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE, Seq: prev.seq, TurnId: prev.turnID, Message: state, ClearedSteering: slices.Clone(prev.clearedSteering), ClearedFollowUp: slices.Clone(prev.clearedFollowUp)}, nil
	}
	if old, err := d.store.GetDelivery(ctx, a.sessionID, cmdID); err != nil {
		return nil, mapDomainError(err)
	} else if old != nil {
		return nil, status.Error(codes.AlreadyExists, "delivery command id already used")
	}
	q := d.snapshot()
	q.DeliveryId, q.DeliveryState = id, state
	resp := &corev1.SendSessionCommandResponse{Status: corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED, Message: state, TurnId: a.session.ActiveTurnID}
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
		q.Steering = slices.Delete(q.Steering, idx, idx+1)
		q.SteeringIds = slices.Delete(q.SteeringIds, idx, idx+1)
	default:
		source = &d.pending
		idx = slices.IndexFunc(*source, matches)
		if idx < 0 {
			return nil, status.Error(codes.FailedPrecondition, "delivery already started or no longer pending")
		}
		resp.ClearedFollowUp = []string{(*source)[idx].Text}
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
	d.paused.Store(q.Paused)
	if source == &d.boundary.items && len(*source) == 0 {
		a.armBoundaryGate(false)
	}
	resp.Seq = seq
	a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: resp.TurnId, message: state, manageID: id, manageClient: client, clearedSteering: slices.Clone(resp.ClearedSteering), clearedFollowUp: slices.Clone(resp.ClearedFollowUp)})
	return resp, nil
}
