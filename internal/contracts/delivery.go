package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// DeliveryRecord 保存运行中消息的原始命令、受理顺序、完整用户载荷与当前投递结果。
type DeliveryRecord struct {
	SessionID       string
	ClientCmdID     string
	ClientID        string
	ClientKind      string
	Intent          string
	TargetTurnID    string // 原始目标回合
	Text            string
	State           string
	TurnID          string // started 时绑定的后继回合
	Seq             uint64 // 首次受理事件序号，状态变化时不更新
	Mentions        []string
	ModelProvider   string
	ModelID         string
	Attachments     []*corev1.TurnAttachment
	IsDecisionReply bool
}

// DeliveryStore 是会话存储可选的运行中消息投递能力。
type DeliveryStore interface {
	// GetDelivery 按会话与命令 ID 查询任意状态的记录；不存在时返回 nil, nil。
	GetDelivery(ctx context.Context, sessionID, cmdID string) (*DeliveryRecord, error)
	// ListDeliveries 按受理顺序返回 pending、dispatching、unknown 和 rejected 记录。
	ListDeliveries(ctx context.Context, sessionID string) ([]DeliveryRecord, error)
	// AppendDeliveryTx 同事务写入首次受理记录与事件；相同命令重试返回原序号。
	AppendDeliveryTx(ctx context.Context, record DeliveryRecord, event *StoredEvent) (uint64, error)
	// UpdateDeliveriesTx 按前态领取、撤回、清除或确认投递结果；事件必传，确认不代表已消费。
	UpdateDeliveriesTx(ctx context.Context, sessionID string, ids []string, state string, event *StoredEvent) (uint64, error)
}
