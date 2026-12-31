package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// DeliveryRecord 保存运行中消息的原始命令、受理顺序、完整用户载荷与当前投递结果（design/0054）。
type DeliveryRecord struct {
	SessionID       string                   // 所属会话唯一标识
	ClientCmdID     string                   // 客户端幂等命令 ID
	ClientID        string                   // 发起投递的客户端实例标识
	ClientKind      string                   // 发起客户端类型（desktop/web/cli/mobile）
	Intent          string                   // 投递意图（steer 插队或 follow_up 排队）
	TargetTurnID    string                   // 原始目标运行回合 ID
	Text            string                   // 用户输入的提示正文
	State           string                   // 当前投递状态（pending/dispatching/accepted/rejected/unknown/cleared）
	TurnID          string                   // started 时绑定的后继回合 ID
	Seq             uint64                   // 首次受理事件序号，状态变化时不更新
	Mentions        []string                 // 本条消息携带的 @mention 引用路径列表
	ModelProvider   string                   // 可选覆盖的模型供应商标识
	ModelID         string                   // 可选覆盖的模型 ID
	Attachments        []*corev1.TurnAttachment // 本条排队消息携带的富附件列表
	IsDecisionReply    bool                     // 标识该消息是否为对交互决策/提问的快速回复
	QuickShellTaskID   string                   // 可选：排队等待接续的快捷终端任务 ID（仅存短摘要于 Text，出队动态展开摘录，design/0104）
	QuickShellUserNote string                   // 可选：快捷终端接续时附带的用户说明文本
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

// CommittedTurnReceipt 表示已落盘 `user_turn_committed` 事件的权威命令回执（BUG 0135）。
type CommittedTurnReceipt struct {
	SessionID   string // 所属会话 ID
	TurnID      string // 已提交回合唯一标识
	Seq         uint64 // 落盘事件的单调递增序号
	ClientCmdID string // 对应的客户端幂等命令 ID
	ClientID    string // 发起提交的客户端实例 ID
	MessageID   string // 落盘生成的用户消息 ID
	Prompt      string // 原始用户提示文本
}

// CommittedTurnLookupStore 是会话存储可选的已提交回合幂等回溯能力，
// 用于在守护进程重启或 Actor 驱逐后仍能按 client_cmd_id 权威对账直发回合。
type CommittedTurnLookupStore interface {
	// FindCommittedTurnByClientCmdID 按会话与命令 ID 回溯已落盘的 user_turn_committed 记录；未命中返回 nil, nil。
	FindCommittedTurnByClientCmdID(ctx context.Context, sessionID, clientCmdID string) (*CommittedTurnReceipt, error)
}
