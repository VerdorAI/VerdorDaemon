package contracts

import (
	"context"
	"io"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 产物子系统能力常量与领域记录（design/0071）
// ==============================

// CapabilityArtifactsV1 用于 HandshakeResponse.capabilities 声明守护进程支持产物与统一评论契约。
const CapabilityArtifactsV1 = "artifacts.v1"

// 产物与统一评论核心体量与安全红线常量（对齐 design/0071 §2.3 与 §3.1）。
const (
	ArtifactInlineMaxBytes        = 1 * 1024 * 1024              // MCP 单文件内联上限：1 MiB
	ArtifactMCPPayloadMaxBytes    = 3584 * 1024                  // 单次 MCP JSON-RPC 产物载荷上限：3.5 MiB（守住 4 MiB 网关红线）
	ArtifactDiskFileMaxBytes      = 20 * 1024 * 1024             // 单文件工作区导入/分片上传上限：20 MiB
	ArtifactVersionMaxTotalBytes  = 64 * 1024 * 1024             // 单版本总字节上限：64 MiB
	ArtifactVersionMaxFiles       = 256                          // 单版本最大文件数
	ArtifactMaxPathChars          = 512                          // 相对路径最大字符长度
	ArtifactDefaultPullChunkBytes = 256 * 1024                   // 默认分块拉取大小：256 KiB
	ArtifactMaxUploadChunkBytes   = 1 * 1024 * 1024              // 单次分片上传/插件分页读上限：1 MiB
	ArtifactDefaultRetentionMs    = int64(30) * 24 * 3600 * 1000 // 已软删除产物的默认回收保留期：30 天
	ArtifactMaxThreadsPerTarget   = 1000                         // 单个目标对象允许挂载的最大评论线程数
	ArtifactMaxEntriesPerThread   = 200                          // 单条评论线程允许追加的最大评论条数
	ArtifactMaxCommentBodyChars   = 4000                         // 单条评论正文的最大字符长度
	ArtifactMaxWritesPerMinute    = 60                           // 单会话每分钟产物写操作速率限制上限
	ArtifactReservedPrefix        = "_verdor"                    // 产物虚拟路径保留前缀（禁止用户文件占用）
)

// ArtifactRecord 表示 SQLite artifacts 主表的持久化领域记录。
type ArtifactRecord struct {
	ArtifactID         string // 产物全局唯一标识
	ProjectID          string // 关联的虚拟项目或作用域标识
	CreatorSessionID   string // 首次创建该产物的来源会话 ID
	LatestSessionID    string // 最近一次修订该产物的会话 ID
	Title              string // 面向用户展示的产物标题
	TypeName           string // 产物类型名称（内置 document/web 或插件注册类型）
	ProviderPluginID   string // 注册该自定义类型的插件 ID（内置类型为空）
	HeadVersion        uint64 // 当前最新版本号（从 1 单调递增）
	SeenVersion        uint64 // 用户已查阅的最新版本号（用于未读角标判定）
	LinkedMountID      string // 可选关联的工作区挂载 ID（双向同步文件时非空）
	LinkedRelativePath string // 可选关联的工作区相对文件路径
	CreatedUnixMs      int64  // 创建时间的 Unix 毫秒时间戳
	UpdatedUnixMs      int64  // 最近更新时间的 Unix 毫秒时间戳
	DeletedUnixMs      int64  // 软删除时间的 Unix 毫秒时间戳（0 表示未删除）
}

// ArtifactVersionRecord 表示 SQLite artifact_versions 不可变版本记录。
type ArtifactVersionRecord struct {
	ArtifactID      string // 所属产物唯一标识
	Version         uint64 // 单调递增的不可变版本号
	TypeName        string // 该版本归属的产物类型名
	FormatVersion   uint32 // 产物内部格式架构版本号（用于跨版迁移）
	AuthorSessionID string // 产出该版本的会话 ID
	Note            string // 本次版本修订说明
	FileCount       uint32 // 该版本包含的逻辑文件总数
	TotalBytes      uint64 // 该版本全部文件的累计字节大小
	CreatedUnixMs   int64  // 版本落盘时的 Unix 毫秒时间戳
}

// ArtifactVersionFileRecord 表示版本文件清单与 CAS SHA-256 映射记录。
type ArtifactVersionFileRecord struct {
	ArtifactID string // 所属产物唯一标识
	Version    uint64 // 所属不可变版本号
	Path       string // 版本内规范化相对路径（POSIX 斜杠）
	BlobSHA256 string // 对应 CAS 对象的小写 64 位十六进制 SHA-256 摘要
	SizeBytes  uint64 // 该文件的原始字节大小
	MimeType   string // 文件 MIME 类型标识
}

// ArtifactBlobRecord 表示 SQLite artifact_blobs 登记的 CAS 对象元数据。
type ArtifactBlobRecord struct {
	SHA256             string // CAS 对象内容的小写 SHA-256 摘要主键
	SizeBytes          uint64 // 物理 Blob 字节大小
	CreatedUnixMs      int64  // 首次入库的 Unix 毫秒时间戳
	LastVerifiedUnixMs int64  // 最近一次完整性校验通过的 Unix 毫秒时间戳
}

// ArtifactListFilter 描述产物列表筛选与分页条件。
type ArtifactListFilter struct {
	ProjectID      string // 按所属项目 ID 筛选（空表示不限）
	SessionID      string // 按关联会话 ID 筛选（严守单会话隔离场景）
	TypeName       string // 按产物类型名筛选（空表示全部类型）
	IncludeDeleted bool   // 是否包含已软删除的产物记录
	OnlyDeleted    bool   // 是否仅查询回收站中的已软删除产物
	Query          string // 标题或标识模糊搜索关键字
	PageSize       int    // 单页返回最大条数
	Cursor         string // 不透明分页游标
}

// CommentThreadRecord 表示 SQLite comment_threads 统一评论线程记录。
type CommentThreadRecord struct {
	ThreadID         string                     // 评论线程全局唯一标识
	TargetKind       corev1.CommentTargetKind   // 挂载目标类别（产物、文件等）
	TargetID         string                     // 挂载目标唯一标识（如 artifact_id）
	CreatorSessionID string                     // 发起该线程的会话 ID
	AnchorJSON       string                     // 目标定位锚点 JSON（路径、行号或选区范围）
	Status           corev1.CommentThreadStatus // 线程状态（开启/已解决）
	SentSessionID    string                     // 最近一次批送给 AI 的目标会话 ID
	SentUnixMs       int64                      // 批送给 AI 的 Unix 毫秒时间戳（0 表示未发送）
	CreatedUnixMs    int64                      // 线程创建时间的 Unix 毫秒时间戳
	UpdatedUnixMs    int64                      // 线程最近更新时间的 Unix 毫秒时间戳
	ResolvedUnixMs   int64                      // 线程解决时间的 Unix 毫秒时间戳（0 表示未解决）
	Entries          []CommentEntryRecord       // 线程下按 seq 升序排列的评论明细列表
}

// CommentEntryRecord 表示 SQLite comment_entries 单条评论记录。
type CommentEntryRecord struct {
	CommentID       string                   // 单条评论全局唯一标识
	ThreadID        string                   // 所属评论线程 ID
	Seq             uint32                   // 线程内严格递增的评论序号
	AuthorKind      corev1.CommentAuthorKind // 评论作者类别（用户或智能体）
	AuthorSessionID string                   // 发表该评论时的关联会话 ID
	Body            string                   // 评论正文内容（不超过 ArtifactMaxCommentBodyChars）
	SentUnixMs      int64                    // 该条评论随批送发往 AI 的时间（0 表示未发送草稿）
	CreatedUnixMs   int64                    // 评论创建时间的 Unix 毫秒时间戳
}

// CommentListFilter 描述统一评论线程查询筛选条件。
type CommentListFilter struct {
	TargetKind       corev1.CommentTargetKind // 必填目标类别
	TargetID         string                   // 目标实体 ID（可空用于按会话查草稿）
	CreatorSessionID string                   // 按创建会话 ID 过滤
	IncludeResolved  bool                     // 是否包含已解决线程
	OnlyUnsent       bool                     // 是否仅返回尚未发送给智能体的待发评论线程
}

// ==============================
// 反转仓储、存储、上下文与插件协作接口
// ==============================

// ArtifactRepository 定义由 internal/storage 实现的产物元数据持久化契约。
type ArtifactRepository interface {
	// ListArtifacts 按筛选与游标分页条件列出产物记录并返回下一页游标。
	ListArtifacts(ctx context.Context, filter ArtifactListFilter) ([]ArtifactRecord, string, error)
	// GetArtifact 按 artifactID 查询产物主记录；includeDeleted 为 false 时跳过软删除项。
	GetArtifact(ctx context.Context, artifactID string, includeDeleted bool) (*ArtifactRecord, error)
	// CreateArtifactTx 在单事务内原子写入产物主记录、初始版本、文件清单、Blob 索引与会话关联。
	CreateArtifactTx(ctx context.Context, art ArtifactRecord, ver ArtifactVersionRecord, files []ArtifactVersionFileRecord, blobs []ArtifactBlobRecord, linkSessionID string) error
	// AppendArtifactVersionTx 基于乐观锁 baseVersion 原子追加新版本，版本冲突时返回 conflict=true 与最新版本号。
	AppendArtifactVersionTx(ctx context.Context, artifactID string, baseVersion uint64, updatedTitle string, updatedLatestSession string, ver ArtifactVersionRecord, files []ArtifactVersionFileRecord, blobs []ArtifactBlobRecord, linkSessionID string) (conflict bool, latestVersion uint64, err error)
	// ListArtifactVersions 分页列出指定产物的历史版本摘要。
	ListArtifactVersions(ctx context.Context, artifactID string, pageSize int, cursor string) ([]ArtifactVersionRecord, string, error)
	// GetArtifactVersion 读取指定产物某一版本的元数据与完整文件清单。
	GetArtifactVersion(ctx context.Context, artifactID string, version uint64) (*ArtifactVersionRecord, []ArtifactVersionFileRecord, error)
	// TouchArtifactSessionLink 幂等建立或刷新会话与产物的关联时间戳。
	TouchArtifactSessionLink(ctx context.Context, sessionID, artifactID string, touchedUnixMs int64) error
	// CopySessionArtifactLinks 将来源会话的产物关联集合复制到目标会话（供对话分叉/接续复用）。
	CopySessionArtifactLinks(ctx context.Context, fromSessionID, toSessionID string, nowUnixMs int64) error
	// RenameArtifact 更新产物标题与修改时间戳。
	RenameArtifact(ctx context.Context, artifactID, title string, updatedUnixMs int64) (*ArtifactRecord, error)
	// SoftDeleteArtifact 将产物标记为软删除并记录删除时间戳。
	SoftDeleteArtifact(ctx context.Context, artifactID string, deletedUnixMs int64) (*ArtifactRecord, error)
	// RestoreDeletedArtifact 将回收站中的软删除产物恢复为可见状态。
	RestoreDeletedArtifact(ctx context.Context, artifactID string, updatedUnixMs int64) (*ArtifactRecord, error)
	// EraseArtifact 永久删除产物元数据及其关联版本，返回是否实际删除了记录。
	EraseArtifact(ctx context.Context, artifactID string) (bool, error)
	// ListExpiredDeletedArtifacts 列出早于 cutoffUnixMs 的已过期软删除产物 ID 供后台清理。
	ListExpiredDeletedArtifacts(ctx context.Context, cutoffUnixMs int64, limit int) ([]string, error)
	// ListUnreferencedBlobs 列出已不被任何版本引用的孤儿 CAS Blob 记录供垃圾回收。
	ListUnreferencedBlobs(ctx context.Context, limit int) ([]ArtifactBlobRecord, error)
	// DeleteBlobRecord 删除指定的 CAS Blob 索引记录。
	DeleteBlobRecord(ctx context.Context, sha256 string) error
	// MarkArtifactSeen 单调推进产物的已读版本号并返回更新后的 seen_version。
	MarkArtifactSeen(ctx context.Context, artifactID string, version uint64, updatedUnixMs int64) (uint64, error)
	// CountArtifactComments 统计指定产物当前的未解决评论线程数与待发评论数。
	CountArtifactComments(ctx context.Context, artifactID string) (openCount uint32, unsentCount uint32, err error)
}

// CommentRepository 定义由 internal/storage 实现的统一评论线程持久化契约。
type CommentRepository interface {
	// ListCommentThreads 按筛选条件查询评论线程及其全部回复明细。
	ListCommentThreads(ctx context.Context, filter CommentListFilter) ([]CommentThreadRecord, error)
	// GetCommentThread 按 threadID 读取单个评论线程及其完整条目列表。
	GetCommentThread(ctx context.Context, threadID string) (*CommentThreadRecord, error)
	// CreateCommentThread 在单事务内新建评论线程并写入首条评论。
	CreateCommentThread(ctx context.Context, thread CommentThreadRecord, firstEntry CommentEntryRecord) (*CommentThreadRecord, error)
	// AppendCommentEntry 向指定线程追加一条新评论并返回更新后的线程与新条目。
	AppendCommentEntry(ctx context.Context, threadID string, entry CommentEntryRecord) (*CommentThreadRecord, *CommentEntryRecord, error)
	// SetCommentThreadResolved 切换评论线程的解决状态并更新时间戳。
	SetCommentThreadResolved(ctx context.Context, threadID string, resolved bool, nowUnixMs int64) (*CommentThreadRecord, error)
	// UpdateCommentThreadAnchor 更新评论线程绑定的位置锚点 JSON。
	UpdateCommentThreadAnchor(ctx context.Context, threadID, anchorJSON string, updatedUnixMs int64) error
	// DeleteCommentThread 删除整个评论线程及其明细，返回是否命中删除。
	DeleteCommentThread(ctx context.Context, threadID string) (bool, error)
	// DeleteUnsentComment 删除单条尚未发往 AI 的草稿评论；若为线程唯一条目则连带删除线程。
	DeleteUnsentComment(ctx context.Context, commentID string) (deleted bool, threadDeleted bool, threadID string, targetKind corev1.CommentTargetKind, targetID string, err error)
	// MarkCommentsSent 批量将指定线程下的未发送评论标记为已发送并返回受影响条数。
	MarkCommentsSent(ctx context.Context, threadIDs []string, sessionID string, sentUnixMs int64) (uint32, error)
}

// ArtifactBlobStore 定义独立 SHA-256 CAS 物理文件存储契约。
type ArtifactBlobStore interface {
	// PutBytes 将内存字节写入内容寻址存储并返回其 SHA-256 摘要与字节大小。
	PutBytes(ctx context.Context, data []byte) (sha256 string, sizeBytes uint64, err error)
	// PutReader 流式读取并写入内容寻址存储，超过 maxBytes 上限时拒绝并清理临时文件。
	PutReader(ctx context.Context, r io.Reader, maxBytes int64) (sha256 string, sizeBytes uint64, err error)
	// HasBlob 检查指定 SHA-256 对应的物理 Blob 是否存在并返回其字节大小。
	HasBlob(ctx context.Context, sha256 string) (bool, uint64, error)
	// OpenBlob 以只读流方式打开指定 SHA-256 的物理 Blob 并返回其总字节数。
	OpenBlob(ctx context.Context, sha256 string) (io.ReadCloser, uint64, error)
	// ReadBlobSlice 按偏移与上限读取指定 Blob 的单个字节切片（供分块同步与插件分页读复用）。
	ReadBlobSlice(ctx context.Context, sha256 string, offset uint64, maxBytes int) (chunk []byte, totalBytes uint64, eof bool, err error)
	// DeleteBlob 删除指定 SHA-256 对应的物理文件并返回释放的字节数。
	DeleteBlob(ctx context.Context, sha256 string) (uint64, error)
}

// ArtifactTypeFilePreview 为插件校验/Diff/迁移/导出提供的单文件摘要与可选小文本预览。
type ArtifactTypeFilePreview struct {
	Path          string // 产物内相对文件路径
	BlobSHA256    string // 对应 CAS Blob 的 SHA-256 摘要
	SizeBytes     uint64 // 文件原始字节大小
	MimeType      string // 文件 MIME 类型
	InlinePreview []byte // 可选的小文本内联预览字节片段
}

// ArtifactTypeValidationResult 表示自定义产物类型校验结果。
type ArtifactTypeValidationResult struct {
	Valid  bool     // 产物内容是否符合自定义类型规范
	Issues []string // 校验未通过时的可读问题描述列表
}

// ArtifactTypeExportResult 表示自定义产物类型导出转换结果（大文件仅传 CAS SHA-256）。
type ArtifactTypeExportResult struct {
	BlobSHA256        string // 导出结果写入 CAS 后的 SHA-256 摘要
	MimeType          string // 导出结果的 MIME 类型
	SuggestedFilename string // 建议客户端下载保存的文件名
	SizeBytes         uint64 // 导出文件的字节大小
}

// ArtifactTypeRegistry 定义由 internal/plugin 实现的开放插件产物类型目录与回调代理契约。
type ArtifactTypeRegistry interface {
	// ListPluginArtifactTypes 列出当前工作区授权范围内由已启用插件声明的自定义产物类型描述符。
	ListPluginArtifactTypes(ctx context.Context, workspaceRoot string) []*corev1.ArtifactTypeDescriptor
	// GetPluginArtifactTypeGuidance 查询指定插件产物类型的写作指南或参考文档内容。
	GetPluginArtifactTypeGuidance(ctx context.Context, typeName, referenceName, workspaceRoot, locale string) (*corev1.GetArtifactTypeGuidanceResponse, error)
	// ValidatePluginArtifact 调用对应插件校验产物文件集合是否满足类型契约。
	ValidatePluginArtifact(ctx context.Context, pluginID, typeName string, formatVersion uint32, files []ArtifactTypeFilePreview, locale string) (*ArtifactTypeValidationResult, error)
	// DiffPluginArtifact 调用对应插件计算两个产物版本之间的语义差异条目。
	DiffPluginArtifact(ctx context.Context, pluginID, typeName string, fromFormat, toFormat uint32, fromFiles, toFiles []ArtifactTypeFilePreview, locale string) ([]*corev1.ArtifactDiffEntry, error)
	// MigratePluginArtifact 调用对应插件将旧格式版本的产物迁移至目标格式版本。
	MigratePluginArtifact(ctx context.Context, pluginID, typeName string, fromFormat, toFormat uint32, files []ArtifactTypeFilePreview, locale string) (migrated bool, newFormat uint32, outFiles []*corev1.ArtifactFileInput, err error)
	// ExportPluginArtifact 调用对应插件将指定产物版本转换为目标导出格式。
	ExportPluginArtifact(ctx context.Context, pluginID, artifactID string, version uint64, typeName string, formatVersion uint32, exportFormat string, files []ArtifactTypeFilePreview, locale string) (*ArtifactTypeExportResult, error)
}

// ArtifactMountInfo 描述授权会话当前可访问的单个工作区挂载点。
type ArtifactMountInfo struct {
	MountID          string // 虚拟项目挂载点唯一标识
	RepoID           string // 对应的已登记项目库 repo_id
	MountAlias       string // 虚拟投影目录内的挂载别名
	ActiveTargetPath string // 当前激活的物理根目录或 Worktree 路径
}

// ArtifactSessionContext 描述实时解析出的会话作用域、授权工作区挂载与当前活跃回合。
type ArtifactSessionContext struct {
	SessionID        string              // 目标会话唯一标识
	ProjectID        string              // 关联虚拟项目 ID（单仓会话可为空）
	WorkspaceRoot    string              // 会话有效工作区根路径
	ActiveTurnID     string              // 当前运行中回合 ID（空闲时为空）
	AuthorizedMounts []ArtifactMountInfo // 该会话当前被授权访问的活跃挂载列表
}

// SessionContextResolver 由守护进程核心池实现，供 MCP / Bamboo 工具按会话实时解析权威上下文。
type SessionContextResolver interface {
	// ResolveArtifactSessionContext 按 sessionID 实时解析所属项目、活跃回合与授权挂载清单。
	ResolveArtifactSessionContext(ctx context.Context, sessionID string) (*ArtifactSessionContext, error)
}

// ArtifactNoticePublisher 用于向全局 NoticeService 推送轻量产物变更通知。
type ArtifactNoticePublisher func(*corev1.ArtifactChangedNotice)

// ArtifactTurnLockObserver 供 SessionActor 在全部 7 处回合终止路径统一释放 Turn 级局部占用锁。
type ArtifactTurnLockObserver interface {
	// ReleaseTurnLocks 释放指定会话与回合持有的全部产物写入局部锁。
	ReleaseTurnLocks(sessionID, turnID, reason string)
}

type artifactCallbackTargetIDKey struct{}

// WithArtifactCallbackTargetID 将当前单产物回调（Validate/Diff/Migrate/Export）对应的目标产物 ID
// 注入上下文，供插件经纪人向调用作用域填入 TargetArtifactID。
func WithArtifactCallbackTargetID(ctx context.Context, artifactID string) context.Context {
	if ctx == nil || artifactID == "" {
		return ctx
	}
	return context.WithValue(ctx, artifactCallbackTargetIDKey{}, artifactID)
}

// ArtifactCallbackTargetIDFromContext 从上下文读取可选的单产物回调目标产物 ID。
func ArtifactCallbackTargetIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(artifactCallbackTargetIDKey{}).(string)
	return id
}

// ArtifactServiceFacade 定义供 gRPC 处理器、MCP/Bamboo 工具与插件 host.artifact@v1 复用的统一领域门面。
type ArtifactServiceFacade interface {
	ArtifactTurnLockObserver
	// ListArtifacts 按项目、会话或类型筛选条件分页列出产物摘要。
	ListArtifacts(ctx context.Context, req *corev1.ListArtifactsRequest) (*corev1.ListArtifactsResponse, error)
	// GetArtifact 读取单个产物的完整元信息与最新版本视图。
	GetArtifact(ctx context.Context, req *corev1.GetArtifactRequest) (*corev1.GetArtifactResponse, error)
	// ListArtifactVersions 分页列出指定产物的版本历史列表。
	ListArtifactVersions(ctx context.Context, req *corev1.ListArtifactVersionsRequest) (*corev1.ListArtifactVersionsResponse, error)
	// GetArtifactVersion 读取指定版本的文件清单及可选内联内容。
	GetArtifactVersion(ctx context.Context, req *corev1.GetArtifactVersionRequest) (*corev1.GetArtifactVersionResponse, error)
	// GetArtifactDiff 计算指定产物两个版本之间的文件与内容差异。
	GetArtifactDiff(ctx context.Context, req *corev1.GetArtifactDiffRequest) (*corev1.GetArtifactDiffResponse, error)
	// UploadArtifactBlobChunk 接收分片上传的二进制块并在末片校验后入库 CAS。
	UploadArtifactBlobChunk(ctx context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error)
	// AbortArtifactBlobUpload 中止未完成的分片上传并清理临时暂存文件。
	AbortArtifactBlobUpload(ctx context.Context, req *corev1.AbortArtifactBlobUploadRequest) (*corev1.AbortArtifactBlobUploadResponse, error)
	// ReadArtifactBlobSlice 按偏移分页读取指定 CAS Blob 的原始字节片段。
	ReadArtifactBlobSlice(ctx context.Context, sha256 string, offset uint64, maxBytes int) (chunk []byte, totalBytes uint64, eof bool, err error)
	// CreateArtifact 创建新产物并落盘其第 1 版文件快照。
	CreateArtifact(ctx context.Context, req *corev1.CreateArtifactRequest) (*corev1.CreateArtifactResponse, error)
	// UpdateArtifact 在校验乐观锁版本后为既有产物追加新版本。
	UpdateArtifact(ctx context.Context, req *corev1.UpdateArtifactRequest) (*corev1.UpdateArtifactResponse, error)
	// RestoreArtifactVersion 基于历史某版本内容生成一个新的头部版本实现无损回滚。
	RestoreArtifactVersion(ctx context.Context, req *corev1.RestoreArtifactVersionRequest) (*corev1.RestoreArtifactVersionResponse, error)
	// RenameArtifact 重命名指定产物标题。
	RenameArtifact(ctx context.Context, req *corev1.RenameArtifactRequest) (*corev1.RenameArtifactResponse, error)
	// DeleteArtifact 软删除指定产物至回收站。
	DeleteArtifact(ctx context.Context, req *corev1.DeleteArtifactRequest) (*corev1.DeleteArtifactResponse, error)
	// RestoreDeletedArtifact 从回收站恢复已软删除的产物。
	RestoreDeletedArtifact(ctx context.Context, req *corev1.RestoreDeletedArtifactRequest) (*corev1.RestoreDeletedArtifactResponse, error)
	// EraseArtifact 彻底擦除指定产物元数据并触发孤儿 Blob 清理。
	EraseArtifact(ctx context.Context, req *corev1.EraseArtifactRequest) (*corev1.EraseArtifactResponse, error)
	// PurgeExpiredArtifacts 清理超过保留期的回收站产物与未引用 Blob。
	PurgeExpiredArtifacts(ctx context.Context, req *corev1.PurgeExpiredArtifactsRequest) (*corev1.PurgeExpiredArtifactsResponse, error)
	// MarkArtifactSeen 标记用户已阅指定产物版本号。
	MarkArtifactSeen(ctx context.Context, req *corev1.MarkArtifactSeenRequest) (*corev1.MarkArtifactSeenResponse, error)
	// SubscribeArtifactEvents 订阅匹配过滤条件的产物实时变更与流式写入进度事件。
	SubscribeArtifactEvents(filter *corev1.WatchArtifactEventsRequest) (ch <-chan *corev1.WatchArtifactEventsResponse, unsubscribe func())
	// EmitWritingProgress 广播产物正在流式生成的呼吸进度事件。
	EmitWritingProgress(ev *corev1.ArtifactWritingEvent)
	// AcquireTurnLock 为指定会话与回合登记产物写入局部占用锁。
	AcquireTurnLock(artifactID, sessionID, turnID string, pieces []string)
	// ListCommentThreads 查询目标对象下的评论线程列表。
	ListCommentThreads(ctx context.Context, req *corev1.ListCommentThreadsRequest) (*corev1.ListCommentThreadsResponse, error)
	// CreateCommentThread 在目标锚点创建新的统一评论线程。
	CreateCommentThread(ctx context.Context, req *corev1.CreateCommentThreadRequest) (*corev1.CreateCommentThreadResponse, error)
	// ReplyCommentThread 向既有评论线程追加一条回复。
	ReplyCommentThread(ctx context.Context, req *corev1.ReplyCommentThreadRequest) (*corev1.ReplyCommentThreadResponse, error)
	// SetCommentThreadResolved 标记评论线程为已解决或重新打开。
	SetCommentThreadResolved(ctx context.Context, req *corev1.SetCommentThreadResolvedRequest) (*corev1.SetCommentThreadResolvedResponse, error)
	// DeleteCommentThread 删除指定评论线程。
	DeleteCommentThread(ctx context.Context, req *corev1.DeleteCommentThreadRequest) (*corev1.DeleteCommentThreadResponse, error)
	// DeleteUnsentComment 删除单条未发送的草稿评论。
	DeleteUnsentComment(ctx context.Context, req *corev1.DeleteUnsentCommentRequest) (*corev1.DeleteUnsentCommentResponse, error)
	// MarkCommentsSent 批量标记评论线程已发送至目标对话回合。
	MarkCommentsSent(ctx context.Context, req *corev1.MarkCommentsSentRequest) (*corev1.MarkCommentsSentResponse, error)
	// ListArtifactTypes 汇总内置类型与已授权插件注册的自定义产物类型列表。
	ListArtifactTypes(ctx context.Context, req *corev1.ListArtifactTypesRequest) (*corev1.ListArtifactTypesResponse, error)
	// GetArtifactTypeGuidance 读取指定产物类型的结构化写作指引与参考文档。
	GetArtifactTypeGuidance(ctx context.Context, req *corev1.GetArtifactTypeGuidanceRequest) (*corev1.GetArtifactTypeGuidanceResponse, error)
	// GetArtifactFileText 读取产物指定版本中某个相对路径文件的完整原始字节。
	GetArtifactFileText(ctx context.Context, artifactID string, version uint64, relPath string) ([]byte, error)
	// ImportWorkspaceSource 在授权工作区边界内将本地源文件安全导入 CAS 并返回摘要与 MIME 类型。
	ImportWorkspaceSource(ctx context.Context, sessionID, sourceMountID, sourceRelPath string) (sha256 string, sizeBytes uint64, mimeType string, err error)
}
