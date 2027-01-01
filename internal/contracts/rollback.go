package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 对话回退策略与锚点纯契约（design/0040）
// ==============================

// 检查点表状态常量，对应 SQLite session_turn_checkpoints.status 列约束。
const (
	TurnCheckpointStatusActive     = "active"     // 当前线性主线上的有效回退检查点
	TurnCheckpointStatusSuperseded = "superseded" // 已被回退挂起、等待 /redo 或被新回合覆盖清理的检查点
	TurnCheckpointStatusPurged     = "purged"     // 对应外部快照已排入销毁发件箱或被窗口裁剪淘汰的检查点
)

// RollbackStrategyCapabilities 描述具体执行引擎回退策略及宿主文件检查点合成后的运行时能力特征。
type RollbackStrategyCapabilities struct {
	SupportsConversation   bool // 当前会话协议是否支持 100% 零上下文丢失的原位对话回退
	SupportsFiles          bool // 当前会话工作区是否支持宿主零污染文件检查点还原与重做（design/0043）
	RequiresPreTurnCapture bool // 是否需要在每轮 StartTurn 前预打外部对话快照（如 ACP 预分叉为 true，Bamboo/Pi 为 false）
}

// TurnRollbackAnchor 记录某一用户回合开始前的回退定位锚点（持久化于 session_turn_checkpoints 表）。
type TurnRollbackAnchor struct {
	SessionID             string // 所属受管会话 ID
	TurnID                string // 关联的守护进程回合 ID
	TurnSeq               uint64 // 该回合提交时的起始事件 seq
	ExternalEntryID       string // 树游标型引擎（如 Pi）对应的回合前外部节点 ID
	PreTurnExternalID     string // 预分叉型引擎（如 Antigravity / ACP）在该轮前克隆休眠的快照 sessionId
	PreTurnExternalPath   string // 文件型分叉副本（如 Pi 无扩展兜底 fork）的规范化本地路径，供安全校验销毁
	WorkspaceSnapshotJSON string // Phase 2 预留：回合前工作区 Git 快照元数据 JSON
	Status                string // 锚点生命周期状态（active | superseded | purged）
	CreatedUnixMs         int64  // 锚点创建时的 Unix 毫秒时间戳
}

// RollbackRedoToken 保存单步回退后供零损 /redo 恢复的不透明状态凭证。
type RollbackRedoToken struct {
	PreviousExternalSessionID string `json:"previous_external_session_id,omitempty"` // 回退前活跃的外部会话 ID（供 ACP / Antigravity / Pi 兜底态秒切回）
	NativeTreeLeafID          string `json:"native_tree_leaf_id,omitempty"`          // 回退前所处的原生会话树叶子节点 ID（供 Pi navigateTree 秒切回）
	WorkingCopyExternalID     string `json:"working_copy_external_id,omitempty"`     // 回退时新派生的临时工作副本 ID（若触发 Redo 未被使用则直接送入 GC）
	WorkingCopyExternalPath   string `json:"working_copy_external_path,omitempty"`   // 文件型引擎回退时新派生的临时副本本地路径
	PreRollbackWorkspaceJSON  string `json:"pre_rollback_workspace_json,omitempty"`  // 回退前拍下的实时磁盘快照 JSON，供 /redo 字节级还原文件（design/0043）
}

// RollbackRedoEntry 表示持久化于 sessions.redo_stack_json 中的单次可重做回退帧。
// 与 sessions.redo_count 在同一 SQLite 事务中原子读写，保证跨 Daemon 重启/休眠零损 /redo 及冷态删除零泄漏。
type RollbackRedoEntry struct {
	Mode              corev1.RollbackMode  `json:"mode,omitempty"`                // 本步回退的执行模式；缺省兼容旧数据按 CONVERSATION_ONLY 处理
	RollbackEventSeq  uint64               `json:"rollback_event_seq"`            // 触发该次软归档的 SessionRolledBackEvent seq（与 messages.superseded_by_seq 对应）
	TargetTurnID      string               `json:"target_turn_id,omitempty"`      // 本步回退定位的目标回合 ID
	RolledBackTurnIDs []string             `json:"rolled_back_turn_ids"`          // 该次被软归档的回合 ID 列表（FILES_ONLY 时为空）
	Token             RollbackRedoToken    `json:"token"`                         // Provider 策略与宿主文件检查点用于原生秒切回的不透明凭证
	PreviousUndoCount uint32               `json:"previous_undo_count,omitempty"` // 回退前的 undo_count 快照
	SupersededAnchors []TurnRollbackAnchor `json:"superseded_anchors,omitempty"`  // 供冷态删除会话时连根提取外部快照句柄的冗余备份
}

// RollbackApplyResult 封装 Provider 策略完成一次 Rollback 或 Redo 后的会话绑定与回收结果。
type RollbackApplyResult struct {
	UpdatedExternalSessionID string               // 非空时由 SessionActor 同步更新持久化 ExternalSessionID
	RedoToken                RollbackRedoToken    // 仅 Rollback 返回，写入持久化 redoStack
	DiscardedAnchors         []TurnRollbackAnchor // 需排入 pending_external_purges 异步销毁的临时废弃句柄
}

// RollbackStrategy 由各 Provider 在内部独立实现，供 [harness.RollbackCoordinator] 薄封装统一调度；
// 废弃快照的物理清理统一转换为 [HarnessStoragePurgeTarget] 交由驱动级 [HarnessStoragePurger] 与持久化发件箱执行。
type RollbackStrategy interface {
	// Capabilities 返回当前会话协议的零损回退能力与是否需要回合前预打点。
	Capabilities() RollbackStrategyCapabilities

	// BeforeTurn 在用户新一轮 SubmitTurn 前执行按需预打点或捕获树游标；
	// 返回 nil 锚点表示该轮无需持久化额外外部快照（如 Turn 1 免备份短路或 Bamboo）。
	BeforeTurn(ctx context.Context, turnIndex int, turnID string) (*TurnRollbackAnchor, error)

	// Rollback 将底层执行引擎原位无损回退到指定 anchor 对应的历史状态。
	// isFirstTurn 为 true 表示回退到空会话起点（撤回第 1 轮）；keptMessages 为回退后应保留的完整主线消息。
	Rollback(ctx context.Context, isFirstTurn bool, anchor TurnRollbackAnchor, keptMessages []*StoredMessage) (*RollbackApplyResult, error)

	// Redo 将底层执行引擎原位无损恢复到回退前由 token 标识的状态；restoredMessages 为恢复后的完整主线消息。
	Redo(ctx context.Context, token RollbackRedoToken, restoredMessages []*StoredMessage) (*RollbackApplyResult, error)

	// BuildPurgeTargets 将一组废弃的检查点锚点转换为可供驱动级 [HarnessStoragePurger] 异步销毁的脱敏目标列表。
	BuildPurgeTargets(anchors []TurnRollbackAnchor) []HarnessStoragePurgeTarget
}

// RollbackCapableSession 为内部挂载了 [RollbackStrategy] 的 [HarnessSession] 提供单一薄透传接口，
// 确保 [harness.StrategyDriver] 零包装直接透传。
type RollbackCapableSession interface {
	// RollbackStrategy 返回绑定到当前引擎会话的回退策略实现；不支持时可返回 nil。
	RollbackStrategy() RollbackStrategy
}

// IdlePreForkStrategy 为需要回合前整库预分叉的重型引擎提供空闲期后台异步预热与未消费快照回收能力（BUG 0197）。
// 仅在上一轮结算后后台异步执行，避免同步阻塞用户下一次发消息主链路。
type IdlePreForkStrategy interface {
	// OnTurnSettled 在上一轮结算后的空闲期异步预分叉下一轮所需快照（严禁同步阻塞调用方）。
	OnTurnSettled(ctx context.Context, turnID string)
	// DiscardStagedSnapshot 丢弃尚未被下一轮消费的空闲期预热快照，返回需要入队销毁的外部目标。
	DiscardStagedSnapshot() []HarnessStoragePurgeTarget
}

// OrphanPurgeNotifier 允许底层重型预分叉策略在超时迟到响应或关闭丢弃未消费预热快照时，
// 将孤儿外部句柄安全入队持久化销毁发件箱（BUG 0197）。
type OrphanPurgeNotifier interface {
	// SetOrphanPurgeHandler 注册接收孤儿外部快照销毁目标的回调函数。
	SetOrphanPurgeHandler(fn func(targets []HarnessStoragePurgeTarget))
}

// HeavyPreForkBudgetAwareStrategy 为需要回合前整库预分叉的重型引擎提供自定义预分叉上限与真实活跃快照 ID 同步接口，
// 便于双轨配额解耦与精确核算当前会话已存快照磁盘总字节（BUG 0197）。
type HeavyPreForkBudgetAwareStrategy interface {
	// SetMaxPreForkCheckpoints 设置重型引擎预分叉检查点的独立保留窗口上限。
	SetMaxPreForkCheckpoints(limit int)
	// SetActivePreForkIDs 同步当前会话仍有效的预分叉外部快照 ID 列表以精确核算磁盘占用。
	SetActivePreForkIDs(ids []string)
}

// ==============================
// 外部 Harness 存储异步销毁契约（与 design/0042 统一共用）
// ==============================

// HarnessStoragePurgeTarget 描述一条需要由外部引擎驱动异步清理的外部会话或本地副本定位信息。
// LaunchProfileJSON 严禁包含任何明文密钥、Token 或 Cookie。
type HarnessStoragePurgeTarget struct {
	OriginSessionID     string             // 关联的 Verdor 受管会话 ID
	HarnessKind         corev1.HarnessKind // 目标外部执行引擎类型
	ProviderID          string             // 目标外部执行引擎逻辑标识（design/0046）
	ExternalSessionID   string             // 外部引擎会话 ID（如 ACP / Antigravity sessionId）
	ExternalSessionPath string             // 外部文件副本规范路径（如 Pi 无扩展兜底分叉生成的 .jsonl 路径）
	LaunchProfileJSON   string             // 脱敏隔离环境描述（隔离模式、二进制路径、会话隔离目录等）
}

// HarnessStoragePurger 由具备外部存储清理能力的 [HarnessProvider] / 驱动实现，
// 供回退检查点淘汰、新回合覆盖排空以及会话删除（design/0042）共用同一套持久化发件箱与安全销毁路径。
type HarnessStoragePurger interface {
	// PurgeExternalSession 物理销毁单条外部会话记录或副本文件；目标已不存在时须返回 nil 保证幂等。
	PurgeExternalSession(ctx context.Context, target HarnessStoragePurgeTarget) error
}

// HarnessStorageBatchPurger 为支持同隔离域批量物理销毁的外部驱动提供可选扩展接口（BUG 0197）。
// 返回值中缺失或为 nil 的索引表示成功，非 nil 错误仅作用于对应索引目标，互不连坐。
type HarnessStorageBatchPurger interface {
	// PurgeExternalSessionsBatch 按隔离域合并批量销毁多条外部会话记录，并返回逐条失败映射。
	PurgeExternalSessionsBatch(ctx context.Context, targets []HarnessStoragePurgeTarget) map[int]error
}

// ActiveTurnCounter 提供 O(1) 活跃回合计数查询，避免回合前打点全表反序列化 Protobuf 消息块（BUG 0197）。
type ActiveTurnCounter interface {
	// CountActiveTurns 返回指定会话当前未软归档主线上的活跃回合总数。
	CountActiveTurns(ctx context.Context, sessionID string) (int, error)
}

// ActiveUserTurnHeader 是 ListTurnCheckpoints 所需的轻量用户轮次头信息，避免全表读取与反序列化 blocks_proto BLOB（BUG 0199）。
type ActiveUserTurnHeader struct {
	TurnID   string // 活跃主线回合 ID
	FirstSeq uint64 // 该回合首条活跃消息的事件 seq
}

// ActiveUserTurnHeaderLister 提供轻量活跃用户轮次头列表查询，供 ListCheckpoints 跳过全量消息 BLOB 反序列化（BUG 0199）。
type ActiveUserTurnHeaderLister interface {
	// ListActiveUserTurnHeaders 按序号升序返回会话当前主线所有活跃用户回合的轻量头列表。
	ListActiveUserTurnHeaders(ctx context.Context, sessionID string) ([]ActiveUserTurnHeader, error)
}

// PendingExternalPurge 映射 SQLite pending_external_purges 持久化销毁发件箱表的一行记录。
type PendingExternalPurge struct {
	PurgeID             string             // 全局唯一销毁任务 ID
	OriginSessionID     string             // 原始受管会话 ID
	ProviderID          string             // 目标外部执行引擎逻辑标识（design/0046）
	HarnessKind         corev1.HarnessKind // 目标外部引擎类型
	NamespaceKey        string             // 外部句柄所属稳定命名空间键（design/0050，防同号跨渠道误删）
	DedupKey            string             // 确定性发件箱去重键（namespace_key + handle）
	ExternalSessionID   string             // 待销毁外部会话 ID
	ExternalSessionPath string             // 待销毁外部文件路径
	LaunchProfileJSON   string             // 脱敏环境描述 JSON
	AttemptCount        int                // 已重试次数
	NextRetryUnixMs     int64              // 下次允许重试的 Unix 毫秒时间戳
	LastError           string             // 最近一次失败诊断信息
	CreatedUnixMs       int64              // 入队 Unix 毫秒时间戳
}

// ==============================
// 回退与发件箱存储事务契约
// ==============================

// CommitRollbackParams 封装一次原位回退在 SQLite 单写事务中原子提交的全部变更。
type CommitRollbackParams struct {
	SessionID            string                 // 目标会话 ID
	FilesOnly            bool                   // 为 true 时仅推进回退事件与 redoStack，不软归档任何对话消息或检查点（design/0043 FILES_ONLY）
	RolledBackTurnIDs    []string               // 本次软归档的所有回合 ID（按时间正序；FilesOnly 为 true 时可为空）
	Event                *StoredEvent           // 待追加的 SessionRolledBackEvent（Frame.Seq 由存储事务自动分配回填）
	NewExternalSessionID *string                // 非 nil 时同步覆写 sessions.external_session_id
	ExpectedSegmentID    uint64                 // 非 0 且会话已建段时，仅当当前活跃段匹配才允许更新外部句柄（design/0050）
	NewUndoCount         uint32                 // 回退后剩余可回退轮数
	NewRedoCount         uint32                 // 回退后当前可重做步数
	RedoStackJSON        string                 // 更新后的持久化 redoStack JSON
	Purges               []PendingExternalPurge // 随回退事务原子入队的临时废弃外部句柄销毁任务
	TimestampUnixMs      int64                  // 统一时间戳（0 时取当前毫秒）
}

// CommitRedoParams 封装一次原位重做在 SQLite 单写事务中原子提交的全部变更。
type CommitRedoParams struct {
	SessionID            string                 // 目标会话 ID
	RollbackEventSeq     uint64                 // 对应被恢复消息的 superseded_by_seq 水位
	RestoredTurnIDs      []string               // 本次恢复回 active 状态的回合 ID 列表
	Event                *StoredEvent           // 待追加的 SessionRedoneEvent（Frame.Seq 由存储事务自动分配回填）
	NewExternalSessionID *string                // 非 nil 时同步覆写 sessions.external_session_id
	ExpectedSegmentID    uint64                 // 非 0 且会话已建段时，仅当当前活跃段匹配才允许更新外部句柄（design/0050）
	NewUndoCount         uint32                 // 重做后最新可回退轮数
	NewRedoCount         uint32                 // 重做后剩余可重做步数
	RedoStackJSON        string                 // 弹栈后的持久化 redoStack JSON
	Purges               []PendingExternalPurge // 随重做事务原子入队的临时工作副本销毁任务
	TimestampUnixMs      int64                  // 统一时间戳（0 时取当前毫秒）
}

// RollbackStore 定义回退检查点持久化、软归档/恢复事务与外部快照销毁发件箱仓储契约。
type RollbackStore interface {
	// SaveTurnCheckpoint 幂等写入或更新单条回合前检查点锚点。
	SaveTurnCheckpoint(ctx context.Context, anchor TurnRollbackAnchor) error

	// ListTurnCheckpoints 按 turn_seq 升序返回指定会话的检查点列表；status 非空时仅筛选对应状态。
	ListTurnCheckpoints(ctx context.Context, sessionID, status string) ([]TurnRollbackAnchor, error)

	// ListAllActiveMessages 按 seq 升序返回指定会话当前主线（superseded_by_seq = 0）的全部消息。
	ListAllActiveMessages(ctx context.Context, sessionID string) ([]*StoredMessage, error)

	// ListSupersededMessages 按 seq 升序返回由指定 rollbackEventSeq 软归档的全部消息。
	ListSupersededMessages(ctx context.Context, sessionID string, rollbackEventSeq uint64) ([]*StoredMessage, error)

	// CommitRollbackTx 在单个写事务内原子完成消息软归档、检查点挂起、会话元数据/redoStack 更新、事件追加与可选发件箱入队。
	CommitRollbackTx(ctx context.Context, params CommitRollbackParams) (uint64, error)

	// CommitRedoTx 在单个写事务内原子完成软归档消息恢复、检查点复原、会话元数据/redoStack 更新、事件追加与可选发件箱入队。
	CommitRedoTx(ctx context.Context, params CommitRedoParams) (uint64, error)

	// MarkTurnCheckpointsPurgedTx 在单个写事务内将指定回合检查点置为 purged、可选清空 redoStack 并原子入队外部销毁发件箱。
	MarkTurnCheckpointsPurgedTx(ctx context.Context, sessionID string, turnIDs []string, clearRedoStack bool, purges []PendingExternalPurge) error

	// EnqueueExternalPurges 在单个写事务内幂等批量写入外部 Harness 存储销毁发件箱任务。
	EnqueueExternalPurges(ctx context.Context, purges []PendingExternalPurge) error

	// ListDueExternalPurges 按 next_retry_unix_ms 升序查询当前到期可执行的销毁发件箱任务。
	ListDueExternalPurges(ctx context.Context, nowUnixMs int64, limit int) ([]PendingExternalPurge, error)

	// CompleteExternalPurge 删除已成功执行或确认目标不存在的销毁发件箱任务。
	CompleteExternalPurge(ctx context.Context, purgeID string) error

	// RescheduleExternalPurge 更新销毁失败任务的尝试次数、下次重试时间与错误摘要。
	RescheduleExternalPurge(ctx context.Context, purgeID string, attemptCount int, nextRetryUnixMs int64, lastError string) error
}

// ==============================
// 跨层解耦薄封装协调器与发件箱运行器契约（ARCHITECTURE.md 单向依赖不变量）
// ==============================

// RollbackOutcome 封装一次成功原位回退后返回给上层（SessionActor / gRPC / Slash）的聚合结果。
type RollbackOutcome struct {
	Mode                corev1.RollbackMode              // 实际生效的回退模式
	EventSeq            uint64                           // 本次追加的 SessionRolledBackEvent 单调递增 seq
	EventFrame          *corev1.SessionServerFrame       // 已分配 seq 的广播事件帧
	TargetTurnID        string                           // Inclusive 回退起点回合 ID
	RolledBackTurnIDs   []string                         // 本次软归档的全部回合 ID（FILES_ONLY 时为空）
	UpdatedExternalID   string                           // 若底层引擎切换了外部会话 ID，则返回新值
	UndoCount           uint32                           // 回退后剩余可回退轮数
	RedoCount           uint32                           // 回退后当前可重做步数
	RestoredPrompt      string                           // 被撤回最早一轮的用户输入文本（FILES_ONLY 时为空）
	RestoredMentions    []string                         // 被撤回最早一轮的 @提及路径列表
	RestoredAttachments []*corev1.AttachmentContentBlock // 被撤回最早一轮的附件元信息
	RestoredFilesCount  uint32                           // 本次实际还原/增删对齐的工作区文件总数
	SkippedLargeFiles   []string                         // 因超出 2 MiB 护栏保留原状的未追踪大文件相对路径列表
	EnqueuedPurgeCount  int                              // 本次随事务原子入队的外部快照销毁任务数
}

// RedoOutcome 封装一次成功原位重做后返回给上层的聚合结果。
type RedoOutcome struct {
	LastMode           corev1.RollbackMode          // 最后一步重做对应的原回退模式
	EventSeq           uint64                       // 本次最后一条追加的 SessionRedoneEvent seq
	EventFrames        []*corev1.SessionServerFrame // 本次重做产生的广播事件帧列表（按 seq 升序）
	RedoneTurns        uint32                       // 本次实际恢复的对话轮次总数
	RestoredFilesCount uint32                       // 本次重做实际恢复的工作区文件总数
	UpdatedExternalID  string                       // 若底层引擎切换了外部会话 ID，则返回最新值
	UndoCount          uint32                       // 重做后最新可回退轮数
	RedoCount          uint32                       // 重做后剩余可重做步数
	EnqueuedPurgeCount int                          // 本次随事务原子入队的废弃临时副本销毁任务数
}

// ==============================
// 宿主统一工作区文件检查点契约（design/0043）
// ==============================

// MountCheckpointKind 标识挂载点快照底层使用的 Git 对象库形态。
type MountCheckpointKind string

// 工作区文件检查点的两类底层对象库形态。
const (
	MountCheckpointGitCommon  MountCheckpointKind = "git_common"  // 复用用户仓库或 Worktree 的共享 git_common_dir
	MountCheckpointShadowBare MountCheckpointKind = "shadow_bare" // 非 Git 普通目录使用的宿主私有裸库
)

// MountTreeSnapshot 描述单个工作区或虚拟项目挂载点在某一时刻的完整双树快照元数据。
type MountTreeSnapshot struct {
	MountKey                string              `json:"mount_key"`                             // 单仓为 "primary"，虚拟项目为 project_mounts.mount_id
	MountAlias              string              `json:"mount_alias,omitempty"`                 // 虚拟项目子目录可读别名
	Kind                    MountCheckpointKind `json:"kind"`                                  // "git_common" | "shadow_bare"
	TargetPath              string              `json:"target_path"`                           // 快照捕获时的挂载工作树绝对路径
	GitDir                  string              `json:"git_dir,omitempty"`                     // 当前工作树专属 git_dir（用于还原暂存区 index）
	GitCommonDir            string              `json:"git_common_dir"`                        // Git 对象库与隐藏保护 Ref 所在目录
	IsWorktree              bool                `json:"is_worktree,omitempty"`                 // 是否为幽篁受管独占 Git Worktree
	HeadCommit              string              `json:"head_commit,omitempty"`                 // 捕获时的 HEAD SHA（空仓或 shadow_bare 为空）
	SymbolicBranch          string              `json:"symbolic_branch,omitempty"`             // 捕获时的符号分支引用（如 refs/heads/...）
	IndexTreeSHA            string              `json:"index_tree_sha,omitempty"`              // 真实暂存区树 SHA
	WorktreeTreeSHA         string              `json:"worktree_tree_sha"`                     // 含未提交与 <=2MiB 未追踪常规文件的工作树 SHA
	PostTurnWorktreeTreeSHA string              `json:"post_turn_worktree_tree_sha,omitempty"` // 本轮结束结算时的工作树 SHA（用于外部手改偏移检测）
	PinnedRef               string              `json:"pinned_ref"`                            // refs/verdor/checkpoints/<sid>/<tid>/<mkey>
	TurnFilesChanged        uint32              `json:"turn_files_changed,omitempty"`          // 本轮内产生的变更文件数
	TurnAdditions           uint32                `json:"turn_additions,omitempty"`              // 本轮新增行数
	TurnDeletions           uint32                `json:"turn_deletions,omitempty"`              // 本轮删除行数
	SkippedLargeFiles       []string              `json:"skipped_large_files,omitempty"`         // 因单文件 >2MiB 跳过入库的未追踪大文件相对路径
	TurnChanges             []TurnMountFileChange `json:"-"`                                     // 瞬态本轮双树逐文件变更明细（不落入 workspace_snapshot_json，design/0098）
}

// WorkspaceTurnSnapshot 聚合单轮关联的全部挂载点快照（序列化于 session_turn_checkpoints.workspace_snapshot_json）。
type WorkspaceTurnSnapshot struct {
	Version      int                 `json:"version"`                 // 快照结构版本号，当前固定为 1
	CapturedAtMs int64               `json:"captured_at_ms"`          // 回合前捕获毫秒时间戳
	SettledAtMs  int64               `json:"settled_at_ms,omitempty"` // 回合结算统计毫秒时间戳
	Mounts       []MountTreeSnapshot `json:"mounts"`                  // 活跃挂载点双树快照列表
}

// WorkspaceScope 描述会话当前绑定的文件系统作用域（单工作区或虚拟项目多挂载集合）。
type WorkspaceScope struct {
	SessionID     string // 受管会话 ID
	ProjectID     string // 关联虚拟项目 ID（单工作区为空）
	WorkspaceRoot string // 主工作区根目录绝对路径
	EffectiveCWD  string // 有效工作目录绝对路径
	IsWorktree    bool   // 单工作区模式下是否为受管隔离 Worktree
}

// CheckpointDiffOptions 描述计算历史检查点相对当前实时工作区差异的过滤与截断参数。
type CheckpointDiffOptions struct {
	IncludeFileList bool   // 是否返回逐文件增删统计清单
	IncludePatch    bool   // 是否生成 Unified Diff 补丁文本
	MountKey        string // 可选挂载过滤键（留空表示全部或首个匹配挂载）
	RelativePath    string // 可选单文件相对路径（非空时同时提取 old/new 文本供双栏预览）
	ContextLines    uint32 // Unified Diff 上下文行数（0 时默认 3）
	MaxBytes        uint32 // 补丁与原文返回上限字节数（0 时默认 256 KiB）
}

// CheckpointDiffResult 封装历史检查点相对当前磁盘工作区的变更汇总与补丁结果。
type CheckpointDiffResult struct {
	FilesChanged uint32                         // 累计受影响文件总数
	Additions    uint32                         // 累计新增行数
	Deletions    uint32                         // 累计删除行数
	Files        []*corev1.CheckpointFileChange // 逐文件变更清单
	UnifiedDiff  string                         // 统一差异补丁文本
	Truncated    bool                           // 补丁或文本是否因超出 MaxBytes 被截断
	IsBinary     bool                           // 单文件模式下是否包含二进制变更
	OldContent   string                         // 单文件模式下检查点时刻的原始文本
	NewContent   string                         // 单文件模式下当前磁盘的最新文本
}

// WorkspaceCheckpointer 由 `internal/workspace.CheckpointManager` 实现并经 `internal/app` 注入
// `harness.RollbackCoordinator`，严格保持 `harness`、`daemon` 与 `workspace` 之间的单向契约隔离。
type WorkspaceCheckpointer interface {
	// SupportsWorkspace 探测目标会话作用域是否具备安全建立文件检查点的条件（非宽泛系统根且非超限非 Git 目录）。
	SupportsWorkspace(ctx context.Context, scope WorkspaceScope) bool

	// CaptureTurnStart 在每轮（含第 1 轮）启动前捕获全挂载点工作树与暂存区双树快照。
	CaptureTurnStart(ctx context.Context, scope WorkspaceScope, turnID string) (*WorkspaceTurnSnapshot, error)

	// FinalizeTurnEnd 在回合结束结算时计算并补填 PostTurnWorktreeTreeSHA 与本轮文件增删统计。
	FinalizeTurnEnd(ctx context.Context, scope WorkspaceScope, preSnap *WorkspaceTurnSnapshot) (*WorkspaceTurnSnapshot, error)

	// DetectExternalDrift 比对当前实时磁盘状态与最近活跃轮次的 PostTurnWorktreeTreeSHA，返回外部手改文件路径列表。
	DetectExternalDrift(ctx context.Context, scope WorkspaceScope, latestSnap *WorkspaceTurnSnapshot) ([]string, error)

	// CaptureRedoSnapshot 在执行文件回退前将当前实时磁盘态拍为 Redo 保护快照（钉扎于 redo-<redoKey> 引用）。
	CaptureRedoSnapshot(ctx context.Context, scope WorkspaceScope, redoKey string) (*WorkspaceTurnSnapshot, error)

	// RestoreSnapshot 按目标快照原子还原各挂载点工作树文件、可执行权限与暂存区，返回实际变更还原的文件总数。
	RestoreSnapshot(ctx context.Context, scope WorkspaceScope, snap *WorkspaceTurnSnapshot) (restoredFiles uint32, err error)

	// DiffToCurrent 计算指定历史快照相对当前工作区的累计文件变更统计或单文件/全量 Unified Diff。
	DiffToCurrent(ctx context.Context, scope WorkspaceScope, snap *WorkspaceTurnSnapshot, opts CheckpointDiffOptions) (*CheckpointDiffResult, error)

	// PruneSessionRefs 批量删除已淘汰回合或整个会话的隐藏 refs/verdor/checkpoints/<sid>/* 及私有 shadow_bare 库。
	PruneSessionRefs(ctx context.Context, sessionID string, snaps []*WorkspaceTurnSnapshot, deleteAll bool) error
}

// ListCheckpointsOptions 控制 ListCheckpointsWithOptions 的返回粒度（design/0043）。
type ListCheckpointsOptions struct {
	IncludeFileList bool // 是否包含每轮累计受影响的文件明细清单
	SummaryOnly     bool // 为 true 时仅读 SQLite 返回轮次概览与持久化本轮统计，跳过全量工作区 Git diff 与外部漂移扫描
}

// SessionRollbackCoordinator 定义由 `internal/harness` 实现、经 `internal/app` 注入给
// `internal/daemon.SessionActor` 的回退薄封装协调器最小接口，保持 `daemon` 与 `harness` 零直接包耦合。
type SessionRollbackCoordinator interface {
	// SetStrategy 绑定或更新当前会话底层引擎的对话回退策略。
	SetStrategy(strategy RollbackStrategy)
	// SetWorkspace 绑定会话工作区作用域与宿主统一文件检查点管理器。
	SetWorkspace(scope WorkspaceScope, checkpointer WorkspaceCheckpointer)
	// SetMaxCheckpoints 更新常规检查点窗口保留轮数上限。
	SetMaxCheckpoints(limit int)
	// SetHeavyPreForkMaxCheckpoints 更新重型预分叉引擎的独立检查点窗口上限。
	SetHeavyPreForkMaxCheckpoints(limit int)
	// Capabilities 返回当前会话对话与工作区文件的综合回退能力。
	Capabilities() RollbackStrategyCapabilities
	// NeedsHarnessForRollback 判定按 mode 执行回退前是否必须唤醒底层执行引擎会话。
	NeedsHarnessForRollback(mode corev1.RollbackMode) bool
	// NeedsHarnessForRedo 判定执行 steps 步重做前是否必须唤醒底层执行引擎会话。
	NeedsHarnessForRedo(ctx context.Context, steps uint32) bool
	// PrepareTurn 在新一轮执行前完成对话预打点与工作区双树快照捕获并落盘检查点。
	PrepareTurn(ctx context.Context, turnIndex int, turnID string, turnSeq uint64) error
	// FinalizeTurn 在回合结算时回填回合后工作区树快照与变更统计。
	FinalizeTurn(ctx context.Context, turnID string) error
	// ScheduleIdlePreFork 触发重型预分叉策略在空闲期后台预热下一轮快照。
	ScheduleIdlePreFork(ctx context.Context, turnID string)
	// Rollback 按目标回合、步数与模式执行原位对话与/或工作区文件回退。
	Rollback(ctx context.Context, targetTurnID string, steps uint32, mode corev1.RollbackMode, force bool) (*RollbackOutcome, error)
	// Redo 按步数弹出持久化 redoStack 恢复对话历史与/或工作区文件。
	Redo(ctx context.Context, steps uint32) (*RedoOutcome, error)
	// ListCheckpoints 列出当前会话可用的历史回退检查点列表及可选变更文件清单。
	ListCheckpoints(ctx context.Context, includeFileList bool) (*corev1.ListTurnCheckpointsResponse, error)
	// ListCheckpointsWithOptions 按指定粒度列出当前会话可用的历史回退检查点（支持 SummaryOnly 零 git 子进程轻量列表）。
	ListCheckpointsWithOptions(ctx context.Context, opts ListCheckpointsOptions) (*corev1.ListTurnCheckpointsResponse, error)
	// GetCheckpointDetail 按需计算单个指定轮次检查点的累计变更统计、文件明细清单与外部手改漂移状态。
	GetCheckpointDetail(ctx context.Context, req *corev1.GetTurnCheckpointDetailRequest) (*corev1.GetTurnCheckpointDetailResponse, error)
	// GetCheckpointDiff 计算指定检查点相对当前磁盘工作区的差异统计与 Unified Diff。
	GetCheckpointDiff(ctx context.Context, req *corev1.GetTurnCheckpointDiffRequest) (*corev1.GetTurnCheckpointDiffResponse, error)
}

// PreCapturedTurnRollbackCoordinator 是 [SessionRollbackCoordinator] 的可选扩展接口，
// 支持在热交接等场景下将工作区文件检查点提前至新 Prompt 发送前采集，
// 交接成功后直接复用已采集快照落盘，交接前被拒收则无痕清理临时引用。
type PreCapturedTurnRollbackCoordinator interface {
	// CapturePreTurnWorkspaceSnapshot 在热交接发包前提前捕获工作区双树快照。
	CapturePreTurnWorkspaceSnapshot(ctx context.Context, turnID string) (*WorkspaceTurnSnapshot, error)
	// DiscardPreTurnWorkspaceSnapshot 清理交接失败或被拒收时未落盘的预采集工作区快照引用。
	DiscardPreTurnWorkspaceSnapshot(ctx context.Context, snap *WorkspaceTurnSnapshot)
	// PrepareTurnWithWorkspaceSnapshot 复用预采集的工作区快照落盘本轮检查点，并按需跳过重复对话预分叉。
	PrepareTurnWithWorkspaceSnapshot(ctx context.Context, turnIndex int, turnID string, turnSeq uint64, preSnap *WorkspaceTurnSnapshot, skipConvPreFork bool) error
}

// RollbackCoordinatorFactory 由 `internal/harness` 实现并由 `internal/app` 装配进 `DaemonCorePool`，
// 负责为单个会话创建 [SessionRollbackCoordinator] 以及在删会话前收集全态外部快照销毁目标。
type RollbackCoordinatorFactory interface {
	// NewCoordinator 为单个受管会话构造回退协调器实例。
	NewCoordinator(
		sessionID string,
		harnessKind corev1.HarnessKind,
		strategy RollbackStrategy,
		store Store,
		maxCheckpoints int,
		onPurgeQueued func(),
	) SessionRollbackCoordinator
	// CollectAllPurges 汇集指定会话活跃检查点与 redoStack 中的全部待销毁外部存储目标。
	CollectAllPurges(
		ctx context.Context,
		store RollbackStore,
		rec *SessionRecord,
		strategy RollbackStrategy,
	) ([]PendingExternalPurge, error)
	// PruneWorkspaceCheckpoints 清理指定会话关联的全部隐藏 Git 检查点引用与私有裸库。
	PruneWorkspaceCheckpoints(
		ctx context.Context,
		store RollbackStore,
		rec *SessionRecord,
		checkpointer WorkspaceCheckpointer,
	)
}

// ExternalPurgeRunner 定义消费 `pending_external_purges` 发件箱的后台无锁清理器生命周期接口。
type ExternalPurgeRunner interface {
	// Start 在给定生命周期上下文下启动后台外部存储销毁轮询协程。
	Start(ctx context.Context)
	// Notify 非阻塞唤醒后台清理器立即处理新入队的销毁任务。
	Notify()
	// Stop 优雅停止后台销毁协程并等待在途清理收口。
	Stop()
}

// HarnessKindSettingsKey 返回执行引擎枚举在 settings.json 中对应的规范 snake_case 键名。
func HarnessKindSettingsKey(kind corev1.HarnessKind) (string, bool) {
	switch kind {
	case corev1.HarnessKind_HARNESS_KIND_BAMBOO:
		return "bamboo", true
	case corev1.HarnessKind_HARNESS_KIND_ACP:
		return "acp", true
	case corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY:
		return "antigravity", true
	case corev1.HarnessKind_HARNESS_KIND_PI:
		return "pi", true
	case corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE:
		return "claude_code", true
	case corev1.HarnessKind_HARNESS_KIND_CODEX:
		return "codex", true
	default:
		return "", false
	}
}
