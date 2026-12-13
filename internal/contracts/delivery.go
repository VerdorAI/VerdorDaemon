package contracts

import "context"

// DeliveryRecord 保存运行中消息的原始命令、受理顺序与当前投递结果。
type DeliveryRecord struct {
	SessionID    string
	ClientCmdID  string
	ClientID     string
	ClientKind   string
	Intent       string
	TargetTurnID string // 原始目标回合
	Text         string
	State        string
	TurnID       string // started 时绑定的后继回合
	Seq          uint64 // 首次受理事件序号，状态变化时不更新
}

// DeliveryStore 是会话存储可选的运行中消息投递能力。
type DeliveryStore interface {
	// GetDelivery 按会话与命令 ID 查询任意状态的记录；不存在时返回 nil, nil。
	GetDelivery(ctx context.Context, sessionID, cmdID string) (*DeliveryRecord, error)
	// ListDeliveries 按受理顺序返回 pending、dispatching 和 unknown 记录。
	ListDeliveries(ctx context.Context, sessionID string) ([]DeliveryRecord, error)
	// AppendDeliveryTx 同事务写入首次受理记录与事件；相同命令重试返回原序号。
	AppendDeliveryTx(ctx context.Context, record DeliveryRecord, event *StoredEvent) (uint64, error)
	// UpdateDeliveriesTx 清除 pending、领取待插队批次（pending → dispatching）或记录在途结果；事件必传。
	UpdateDeliveriesTx(ctx context.Context, sessionID string, ids []string, state string, event *StoredEvent) (uint64, error)
}
