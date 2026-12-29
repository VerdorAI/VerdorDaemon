package contracts

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 会话级已编辑内容差异追踪契约（design/0098）
// ==============================

// SessionEditedFileStatus 标识会话追踪文件在 session_edited_files 表中的核销生命周期状态。
type SessionEditedFileStatus string

// 会话追踪文件生命周期状态取值，对应 SQLite session_edited_files.status CHECK 约束（spec/0006）。
const (
	SessionEditedFileStatusActive  SessionEditedFileStatus = "active"  // 活跃待核销，参与会话 +N -M 净增量汇总
	SessionEditedFileStatusSettled SessionEditedFileStatus = "settled" // 已随提交、撤销或移树收口，不再参与外部变更校验
)

// SessionEditedBaseSource 标识首次编辑前基线 Blob 的捕获来源优先级（design/0098 §5.1）。
type SessionEditedBaseSource string

// 基线 Blob 捕获来源枚举取值，对应 SQLite session_edited_files.base_source CHECK 约束（spec/0006）。
const (
	SessionEditedBaseSourcePreTurn      SessionEditedBaseSource = "pre_turn"      // 源自回合前工作区双树检查点
	SessionEditedBaseSourcePreTool      SessionEditedBaseSource = "pre_tool"      // 源自写工具启动前内存预采样字节
	SessionEditedBaseSourceHeadFallback SessionEditedBaseSource = "head_fallback" // 降级回退至首次编辑时刻的 HEAD Blob
)

// MaxActiveEditedFilesPerSessionRepo 是单会话单 Git 仓库允许同时保留的活跃追踪文件硬上限（design/0098 §8）。
const MaxActiveEditedFilesPerSessionRepo = 500

// SessionEditedFileRecord 映射 SQLite session_edited_files 表的一条会话文件编辑轨迹记录（design/0098 §4.1）。
type SessionEditedFileRecord struct {
	SessionID           string                  // 所属受管会话 ID
	RepoRoot            string                  // 规范化物理 Git 工作树根目录绝对路径
	RelPath             string                  // 相对 RepoRoot 的 POSIX 斜杠路径
	MountKey            string                  // 关联挂载键（单仓为 "primary"，虚拟项目为 mount_id）
	Status              SessionEditedFileStatus // 当前核销生命周期状态（active | settled）
	BaseSource          SessionEditedBaseSource // 首次编辑前基线捕获来源
	BaseHeadSHA         string                  // 首次变为 active 时的仓库 HEAD 提交 SHA（Unborn HEAD 为空）
	BaseHeadBlobSHA     string                  // 首次变为 active 时 HEAD:<rel_path> 的 Blob SHA（新建或 Unborn HEAD 为空）
	BaseBlobSHA         string                  // 本会话首次编辑该文件之前瞬间的精确 Git Blob SHA-1（新建为空）
	BasePinnedRef       string                  // 仅预脏松散基线指向的 refs/verdor/edit-bases/* 隐藏保护引用
	LastEditedBlobSHA   string                  // 最近一次本会话写入观测到的文件 Blob SHA-1
	LastVerifiedBlobSHA string                  // 最近一次完成行级差异统计时的磁盘原始字节 Blob SHA-1
	LastAdditions       uint32                  // 最近一次核销确认的净新增行数
	LastDeletions       uint32                  // 最近一次核销确认的净删除行数
	IsBinary            bool                    // 标识该文件是否按二进制、超大文件、软链或子模块跳过行差计数
	FirstEditedUnixMs   int64                   // 当前活跃周期内首次编辑时间戳（毫秒）
	LastEditedUnixMs    int64                   // 最近一次编辑时间戳（毫秒）
	LastTurnID          string                  // 最近一次触碰该文件的回合 ID
	SettledUnixMs       int64                   // 核销收口时间戳（毫秒），活跃态为 0
}

// SessionEditDiffTotals 表示单个会话聚合后的未提交编辑差异统计快照。
type SessionEditDiffTotals struct {
	Additions     uint32 // 全部活跃追踪文件聚合净新增行数
	Deletions     uint32 // 全部活跃追踪文件聚合净删除行数
	FilesChanged  uint32 // 全部活跃追踪文件总数（含纯二进制变更）
	UpdatedUnixMs int64  // 最近一次成功回写汇总的 Unix 毫秒时间戳（核销归零后保留非零戳）
}

// ToProto 将 SessionEditDiffTotals 投影为线协议 [*corev1.SessionEditDiffSummary]。
// 当四项字段全为 0（从未进入编辑追踪）时返回 nil；核销归零态保留非零 UpdatedUnixMs。
func (t SessionEditDiffTotals) ToProto() *corev1.SessionEditDiffSummary {
	if t.Additions == 0 && t.Deletions == 0 && t.FilesChanged == 0 && t.UpdatedUnixMs == 0 {
		return nil
	}
	return &corev1.SessionEditDiffSummary{
		Additions:     t.Additions,
		Deletions:     t.Deletions,
		FilesChanged:  t.FilesChanged,
		UpdatedUnixMs: t.UpdatedUnixMs,
	}
}

// SessionEditedFileUpsert 封装单条会话写文件事件写入或重激活 session_edited_files 所需的输入字段。
type SessionEditedFileUpsert struct {
	SessionID         string                  // 所属受管会话 ID
	RepoRoot          string                  // 规范化物理 Git 工作树根目录
	RelPath           string                  // 相对 RepoRoot 的 POSIX 路径
	MountKey          string                  // 关联挂载键
	BaseSource        SessionEditedBaseSource // 基线捕获来源（缺省回退 pre_turn）
	BaseHeadSHA       string                  // 当前 HEAD 提交 SHA
	BaseHeadBlobSHA   string                  // 当前 HEAD:<rel_path> 的 Blob SHA
	BaseBlobSHA       string                  // 首次编辑前精确基线 Blob SHA
	BasePinnedRef     string                  // 可选隐藏保护引用名
	LastEditedBlobSHA string                  // 本次写入后观测到的 Blob SHA
	LastTurnID        string                  // 触发写入的回合 ID
	EditedUnixMs      int64                   // 编辑发生毫秒时间戳（0 时取当前时间）
}

// SessionEditedFileReconcilePatch 封装单条活跃文件经核销计算后写回 SQLite 的变更补丁。
type SessionEditedFileReconcilePatch struct {
	SessionID                string                  // 所属受管会话 ID
	RepoRoot                 string                  // 所属规范化 Git 根目录
	RelPath                  string                  // 相对路径
	Status                   SessionEditedFileStatus // 核销后状态（active 或 settled）
	LastVerifiedBlobSHA      string                  // 最新已校验的磁盘原始字节 Blob SHA-1
	LastAdditions            uint32                  // 核销后的净新增行数（settled 强制归 0）
	LastDeletions            uint32                  // 核销后的净删除行数（settled 强制归 0）
	IsBinary                 bool                    // 是否为二进制、超限文件或软链/子模块
	ExpectedLastEditedUnixMs int64                   // 非 0 时要求库内 last_edited_unix_ms 不大于此值，防止陈旧并发核销覆盖更新写入
}

// TurnMountFileChange 描述回合双树对比（git diff-tree --raw -r -M -z --no-abbrev）产出的单文件瞬态变更明细。
type TurnMountFileChange struct {
	MountKey    string // 挂载键（单仓为 "primary"，虚拟项目为 mount_id）
	RepoRoot    string // 挂载对应的规范化物理 Git 根目录
	Status      string // Git 状态字母（"A" / "M" / "D" / "R" / "C" / "T"）
	RelPath     string // 目标相对路径（重命名时为新路径）
	OldPath     string // 仅重命名或复制时非空，记录变更前旧路径
	OldMode     string // 变更前 Git 文件模式（如 "100644" / "120000" / "000000"）
	NewMode     string // 变更后 Git 文件模式
	PreBlobSHA  string // 回合前树对象中的精确 Blob SHA（全零归一化为空串）
	PostBlobSHA string // 回合后树对象中的精确 Blob SHA（全零归一化为空串）
}

// TurnChangesRollbackCoordinator 是 [SessionRollbackCoordinator] 的可选扩展接口，
// 允许在回合结算时零额外进程同时取回各 Git 挂载的双树逐文件变更明细（design/0098 §5.1）。
type TurnChangesRollbackCoordinator interface {
	// FinalizeTurnWithChanges 在回合结算时回填回合后快照统计，并返回各 Git 挂载的逐文件变更明细。
	FinalizeTurnWithChanges(ctx context.Context, turnID string) ([]TurnMountFileChange, error)
}

// SessionEditDiffStore 是 [Store] 的独立可选扩展接口（不嵌入 Store 以保持测试替身与包装器兼容），
// 提供 session_edited_files 明细与 sessions.edit_diff_* 聚合列的原子持久化能力（design/0098 §4）。
type SessionEditDiffStore interface {
	// UpsertSessionEditedFiles 在单事务内批量登记或重激活编辑轨迹：
	// 已处于 active 的记录严格保留原基线字段；处于 settled 的记录重激活并锁定新基线；
	// 同时按 last_edited_unix_ms 升序淘汰超过 [MaxActiveEditedFilesPerSessionRepo] 的最旧活跃记录。
	UpsertSessionEditedFiles(ctx context.Context, items []SessionEditedFileUpsert) error

	// ListActiveEditedFilesByRepo 返回指定物理仓库下全部处于 active 状态的会话文件追踪记录。
	ListActiveEditedFilesByRepo(ctx context.Context, repoRoot string) ([]SessionEditedFileRecord, error)

	// ListActiveEditedFilesBySession 返回指定会话跨全部仓库的 active 文件追踪记录。
	ListActiveEditedFilesBySession(ctx context.Context, sessionID string) ([]SessionEditedFileRecord, error)

	// ListEditedFileReposBySession 返回指定会话曾记录过的全部去重物理仓库根目录（含已收口记录，供删除时清理隐藏引用）。
	ListEditedFileReposBySession(ctx context.Context, sessionID string) ([]string, error)

	// ListReposWithActiveEditedFiles 返回当前存在至少一条 active 追踪记录的全部去重物理仓库根目录。
	ListReposWithActiveEditedFiles(ctx context.Context) ([]string, error)

	// ApplySessionEditedFileReconcile 在单事务内批量应用单个会话在单个仓库的核销补丁并原子重算 sessions.edit_diff_*，
	// 返回更新前后的会话总计、该仓库跨全会话剩余 active 文件数以及汇总是否发生变化。
	ApplySessionEditedFileReconcile(
		ctx context.Context,
		sessionID string,
		repoRoot string,
		patches []SessionEditedFileReconcilePatch,
		updatedUnixMs int64,
	) (oldTotals, newTotals SessionEditDiffTotals, remainingActiveInRepo int, changed bool, err error)

	// MigrateEditedFileRename 在单事务内处理文件重命名：若 oldPath 当前为 active，
	// 则将其原基线无缝迁移至 newPath 并将 oldPath 置为 settled；否则按 fallbackUpsert 登记 newPath。
	MigrateEditedFileRename(
		ctx context.Context,
		sessionID string,
		repoRoot string,
		oldPath string,
		newPath string,
		fallbackUpsert SessionEditedFileUpsert,
	) error

	// MigrateSessionEditedFilesRepoRoot 在解档恢复 Worktree 至新物理目录时，
	// 单事务将指定会话在 oldRepoRoot 下的全部追踪记录迁移至 newRepoRoot。
	MigrateSessionEditedFilesRepoRoot(ctx context.Context, sessionID, oldRepoRoot, newRepoRoot string) error

	// SettleSessionEditedFilesByRepo 在移树回收、直挂主分支或卸载挂载时，
	// 单事务将指定会话在 repoRoot 下的活跃记录全部置为 settled 并原子重算 sessions.edit_diff_*。
	SettleSessionEditedFilesByRepo(
		ctx context.Context,
		sessionID string,
		repoRoot string,
		settledUnixMs int64,
	) (oldTotals, newTotals SessionEditDiffTotals, remainingActiveInRepo int, changed bool, err error)

	// UpdateSessionEditedFilesPinnedRef 批量更新指定会话在指定仓库下预脏活跃记录的 base_pinned_ref。
	UpdateSessionEditedFilesPinnedRef(ctx context.Context, sessionID, repoRoot, pinnedRef string) error
}
