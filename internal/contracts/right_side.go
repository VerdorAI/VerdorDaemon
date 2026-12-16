package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出常量与领域模型
// ==============================

// CurrentRightSideSchemaVersion 表示会话 Right Side 状态载荷的当前 Schema 版本号（design/0063）。
const CurrentRightSideSchemaVersion uint32 = 1

// MaxRightSideStateBytes 限制单个会话 Right Side state_json 载荷的最大 UTF-8 字节数（256 KiB）。
const MaxRightSideStateBytes = 256 * 1024

// SessionRightSideRecord 表示持久化在 Daemon SQLite 中的单会话 Right Side 协作面板状态记录（design/0063）。
type SessionRightSideRecord struct {
	SessionID         string // 所属会话 ID
	SchemaVersion     uint32 // 状态载荷结构版本号（当前为 1）
	Revision          uint64 // 单调递增的乐观并发版本号
	StateJSON         string // 版本化的 JSON 对象状态载荷
	UpdatedByClientID string // 最近一次写入该状态的客户端 ID
	UpdatedUnixMs     int64  // 最近一次更新的毫秒级 Unix 时间戳
}

// ToProto 将领域 Right Side 记录转换为 gRPC 传输结构；当接收者为 nil 时返回 nil。
func (r *SessionRightSideRecord) ToProto() *corev1.SessionRightSideState {
	if r == nil {
		return nil
	}
	return &corev1.SessionRightSideState{
		SessionId:         r.SessionID,
		SchemaVersion:     r.SchemaVersion,
		Revision:          r.Revision,
		StateJson:         r.StateJSON,
		UpdatedByClientId: r.UpdatedByClientID,
		UpdatedUnixMs:     r.UpdatedUnixMs,
	}
}

// UpsertSessionRightSideInput 封装写入或更新会话 Right Side 状态时的输入参数。
type UpsertSessionRightSideInput struct {
	SessionID        string // 目标会话 ID（必填）
	SchemaVersion    uint32 // 状态 Schema 版本；为 0 时默认使用 [CurrentRightSideSchemaVersion]
	ExpectedRevision uint64 // 可选乐观并发基线：0 表示无条件覆盖，>0 时仅在匹配或领先时写入
	StateJSON        string // 合法的 JSON 对象状态载荷（UTF-8 <= 256 KiB）
	ClientID         string // 发起本次更新的客户端标识（用于多端通知回声过滤）
	UpdatedUnixMs    int64  // 可选写入时间戳；小于等于 0 时使用当前时间
}

// UpsertSessionRightSideResult 封装一次 Right Side 状态写入结果。
type UpsertSessionRightSideResult struct {
	State    *SessionRightSideRecord // 最新保存的记录；发生冲突时为服务端当前权威状态
	Conflict bool                    // 为 true 表示客户端 expected_revision 落后于服务端当前版本且未覆写
}

// ==============================
// 导出仓储接口
// ==============================

// SessionRightSideStore 是会话存储可选的 Right Side 协作面板持久化能力（design/0063）。
type SessionRightSideStore interface {
	// GetSessionRightSide 按会话 ID 读取持久化 Right Side 状态；不存在时返回 nil, nil。
	GetSessionRightSide(ctx context.Context, sessionID string) (*SessionRightSideRecord, error)
	// UpsertSessionRightSide 在乐观并发校验与安全门禁下持久化会话 Right Side 状态。
	UpsertSessionRightSide(ctx context.Context, input UpsertSessionRightSideInput) (*UpsertSessionRightSideResult, error)
	// DeleteSessionRightSide 幂等删除指定会话的 Right Side 状态，不存在时视为成功。
	DeleteSessionRightSide(ctx context.Context, sessionID string) error
}
