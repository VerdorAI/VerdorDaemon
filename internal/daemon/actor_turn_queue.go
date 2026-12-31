package daemon

import (
	"context"
	"slices"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// queuedTurn 保留原命令身份。入队不是提交，出队时才解析当时的模型并创建消息。
type queuedTurn struct {
	commandID          string
	client             ClientIdentity
	text               string
	priority           bool
	quickShellTaskID   string
	quickShellUserNote string
	modelProvider      string
	modelID            string
}

func (a *SessionActor) usesHostTurnQueue() bool {
	h, ok := a.harness.(interface{ UsesHostTurnQueue() bool })
	return ok && h.UsesHostTurnQueue()
}

func queueTexts(items []queuedTurn) (steering, followUp []string) {
	for _, item := range items {
		if item.priority {
			steering = append(steering, item.text)
		} else {
			followUp = append(followUp, item.text)
		}
	}
	return steering, followUp
}

func (a *SessionActor) publishTurnQueue(ctx context.Context, items []queuedTurn) (uint64, error) {
	steering, followUp := queueTexts(items)
	return a.persistAndFanout(ctx, "queue_updated", &corev1.SessionServerFrame{
		SessionId: a.sessionID, TimestampUnixMs: time.Now().UnixMilli(), TurnId: a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_QueueUpdated{QueueUpdated: &corev1.QueueUpdatedEvent{Steering: steering, FollowUp: followUp}},
	}, nil, nil)
}

func (a *SessionActor) enqueueTurn(ctx context.Context, item queuedTurn) (*corev1.SendSessionCommandResponse, error) {
	if a.session.ActiveTurnID == "" && len(a.queuedTurns) == 0 {
		return a.handleSubmitTurn(ctx, item.commandID, item.client, &corev1.SubmitTurnCommand{Prompt: item.text})
	}
	// QueueUpdated 是全量快照；限制队列规模，避免重复序列化无界正文。
	if len(a.queuedTurns) >= 64 {
		return nil, status.Error(codes.ResourceExhausted, "turn queue is full")
	}
	index := len(a.queuedTurns)
	if item.priority {
		index = 0
		for index < len(a.queuedTurns) && a.queuedTurns[index].priority {
			index++
		}
	}
	next := slices.Insert(slices.Clone(a.queuedTurns), index, item)
	seq, err := a.publishTurnQueue(ctx, next)
	if err != nil {
		return nil, mapDomainError(err)
	}
	a.queuedTurns = next
	a.queuedTurnCount.Store(int32(len(next)))
	a.idemp.Put(item.commandID, cmdAckRecord{seq: seq, message: "queued"})
	return &corev1.SendSessionCommandResponse{Status: corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED, Seq: seq, Message: "queued"}, nil
}

// dispatchQueuedTurn 在 Actor 内串行运行。校验失败保留原文供取回；已正式提交的失败轮不重复发送。
func (a *SessionActor) dispatchQueuedTurn(ctx context.Context) {
	if len(a.queuedTurns) == 0 || a.session.ActiveTurnID != "" || !a.usesHostTurnQueue() {
		return
	}
	item := a.queuedTurns[0]
	var err error
	if strings.TrimSpace(item.quickShellTaskID) != "" {
		_, err = a.dispatchQueuedQuickShellContinuation(ctx, contracts.DeliveryRecord{
			ClientCmdID:        item.commandID,
			ClientID:           item.client.ID,
			ClientKind:         item.client.Kind,
			Text:               item.text,
			ModelProvider:      item.modelProvider,
			ModelID:            item.modelID,
			QuickShellTaskID:   item.quickShellTaskID,
			QuickShellUserNote: item.quickShellUserNote,
		})
	} else {
		_, err = a.handleSubmitTurn(ctx, item.commandID, item.client, &corev1.SubmitTurnCommand{Prompt: item.text})
	}
	ack, _ := a.idemp.Get(item.commandID)
	if err != nil && ack.turnID == "" {
		a.emitModeSwitchNotice(ctx, "error", "queued_turn_rejected", "待发消息未能提交，请取回后重新发送。")
		return
	}
	a.queuedTurns = slices.Delete(a.queuedTurns, 0, 1)
	a.queuedTurnCount.Store(int32(len(a.queuedTurns)))
	if _, err := a.publishTurnQueue(ctx, a.queuedTurns); err != nil {
		a.emitModeSwitchNotice(ctx, "error", "queue_refresh_failed", "消息已提交，但待发列表刷新失败，请核对后再发送。")
	}
}
