package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 升级自动存储自愈清理只读与事务契约（BUG 0197）
// ==============================

// StorageReconcileSession 描述升级自愈扫描所需的最小会话元数据（绝不读取任何消息正文或密钥）。
type StorageReconcileSession struct {
	SessionID         string             // 会话唯一标识
	ProviderID        string             // 逻辑助手标识（如 antigravity）
	HarnessKind       corev1.HarnessKind // 执行引擎类型
	AccountID         string             // 归属账号标识（default 或 acct_*）
	ExternalSessionID string             // 外部会话本体标识
	RedoStackJSON     string             // 持久化重做栈 JSON（防误删可重做句柄）
	ArchivedUnixMs    int64              // 归档时间戳（>0 表示已归档）
	UpdatedUnixMs     int64              // 最近活跃时间戳
}

// StorageReconcileCheckpoint 描述升级自愈扫描所需的最小回合检查点元数据。
type StorageReconcileCheckpoint struct {
	SessionID             string // 所属会话 ID
	TurnID                string // 关联回合 ID
	TurnSeq               uint64 // 回合序号
	PreTurnExternalID     string // 回合前预分叉外部会话 ID
	PreTurnExternalPath   string // 回合前外部文件路径
	WorkspaceSnapshotJSON string // 工作区 Git 快照 JSON（用于判断是否保留 active 状态）
	Status                string // active | superseded | purged
	CreatedUnixMs         int64  // 创建时间戳
}

// AntigravityParentLink 记录 conversation_summaries.db 中子代理与父会话的归属关系，
// 供升级自愈扫描保护活跃会话名下的 SubAgent 子轨迹不被误判为孤儿（BUG 0197）。
type AntigravityParentLink struct {
	ConversationID string // Antigravity 内部子会话或轨迹标识
	ParentID       string // 关联的父对话 ID
	SpawnerID      string // 发起派生该子轨迹的调用者会话 ID
}

// StorageReconcileStore 定义升级后无感自动清理 Antigravity 存量垃圾所需的持久化接口。
type StorageReconcileStore interface {
	// ListStorageReconcileSessions 返回全库轻量会话元数据，供构建「六不删」保护白名单。
	ListStorageReconcileSessions(ctx context.Context) ([]StorageReconcileSession, error)
	// ListStorageReconcileSegmentIDs 返回 session_segments 中全部非空外部会话 ID 集合。
	ListStorageReconcileSegmentIDs(ctx context.Context) ([]string, error)
	// ListStorageReconcileCheckpoints 返回全库含非空 pre_turn_external_id 的回合检查点。
	ListStorageReconcileCheckpoints(ctx context.Context) ([]StorageReconcileCheckpoint, error)
	// ReadAntigravityParentLinks 以只读模式读取指定 conversation_summaries.db 中的父子会话关系（不存在或旧库缺列时返回空）。
	ReadAntigravityParentLinks(ctx context.Context, summariesDBPath string) ([]AntigravityParentLink, error)
	// ClearTurnCheckpointsExternalOnlyTx 清空指定会话若干检查点的外部预分叉句柄并原子入队销毁发件箱。
	ClearTurnCheckpointsExternalOnlyTx(ctx context.Context, sessionID string, turnIDs []string, purges []PendingExternalPurge) error
	// EnqueueExternalPurges 幂等批量写入外部存储销毁发件箱。
	EnqueueExternalPurges(ctx context.Context, purges []PendingExternalPurge) error
}
