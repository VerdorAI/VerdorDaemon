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
	ArtifactInlineMaxBytes        = 1 * 1024 * 1024  // MCP 单文件内联上限：1 MiB
	ArtifactMCPPayloadMaxBytes    = 3584 * 1024      // 单次 MCP JSON-RPC 产物载荷上限：3.5 MiB（守住 4 MiB 网关红线）
	ArtifactDiskFileMaxBytes      = 20 * 1024 * 1024 // 单文件工作区导入/分片上传上限：20 MiB
	ArtifactVersionMaxTotalBytes  = 64 * 1024 * 1024 // 单版本总字节上限：64 MiB
	ArtifactVersionMaxFiles       = 256              // 单版本最大文件数
	ArtifactMaxPathChars          = 512              // 相对路径最大字符长度
	ArtifactDefaultPullChunkBytes = 256 * 1024       // 默认分块拉取大小：256 KiB
	ArtifactMaxUploadChunkBytes   = 1 * 1024 * 1024  // 单次分片上传/插件分页读上限：1 MiB
	ArtifactDefaultRetentionMs    = int64(30) * 24 * 3600 * 1000
	ArtifactMaxThreadsPerTarget   = 1000
	ArtifactMaxEntriesPerThread   = 200
	ArtifactMaxCommentBodyChars   = 4000
	ArtifactMaxWritesPerMinute    = 60
	ArtifactReservedPrefix        = "_verdor"
)

// ArtifactRecord 表示 SQLite artifacts 主表的持久化领域记录。
type ArtifactRecord struct {
	ArtifactID         string
	ProjectID          string
	CreatorSessionID   string
	LatestSessionID    string
	Title              string
	TypeName           string
	ProviderPluginID   string
	HeadVersion        uint64
	SeenVersion        uint64
	LinkedMountID      string
	LinkedRelativePath string
	CreatedUnixMs      int64
	UpdatedUnixMs      int64
	DeletedUnixMs      int64
}

// ArtifactVersionRecord 表示 SQLite artifact_versions 不可变版本记录。
type ArtifactVersionRecord struct {
	ArtifactID      string
	Version         uint64
	TypeName        string
	FormatVersion   uint32
	AuthorSessionID string
	Note            string
	FileCount       uint32
	TotalBytes      uint64
	CreatedUnixMs   int64
}

// ArtifactVersionFileRecord 表示版本文件清单与 CAS SHA-256 映射记录。
type ArtifactVersionFileRecord struct {
	ArtifactID string
	Version    uint64
	Path       string
	BlobSHA256 string
	SizeBytes  uint64
	MimeType   string
}

// ArtifactBlobRecord 表示 SQLite artifact_blobs 登记的 CAS 对象元数据。
type ArtifactBlobRecord struct {
	SHA256             string
	SizeBytes          uint64
	CreatedUnixMs      int64
	LastVerifiedUnixMs int64
}

// ArtifactListFilter 描述产物列表筛选与分页条件。
type ArtifactListFilter struct {
	ProjectID      string
	SessionID      string
	TypeName       string
	IncludeDeleted bool
	OnlyDeleted    bool
	Query          string
	PageSize       int
	Cursor         string
}

// CommentThreadRecord 表示 SQLite comment_threads 统一评论线程记录。
type CommentThreadRecord struct {
	ThreadID         string
	TargetKind       corev1.CommentTargetKind
	TargetID         string
	CreatorSessionID string
	AnchorJSON       string
	Status           corev1.CommentThreadStatus
	SentSessionID    string
	SentUnixMs       int64
	CreatedUnixMs    int64
	UpdatedUnixMs    int64
	ResolvedUnixMs   int64
	Entries          []CommentEntryRecord
}

// CommentEntryRecord 表示 SQLite comment_entries 单条评论记录。
type CommentEntryRecord struct {
	CommentID       string
	ThreadID        string
	Seq             uint32
	AuthorKind      corev1.CommentAuthorKind
	AuthorSessionID string
	Body            string
	SentUnixMs      int64
	CreatedUnixMs   int64
}

// CommentListFilter 描述统一评论线程查询筛选条件。
type CommentListFilter struct {
	TargetKind       corev1.CommentTargetKind
	TargetID         string
	CreatorSessionID string
	IncludeResolved  bool
	OnlyUnsent       bool
}

// ==============================
// 反转仓储、存储、上下文与插件协作接口
// ==============================

// ArtifactRepository 定义由 internal/storage 实现的产物元数据持久化契约。
type ArtifactRepository interface {
	ListArtifacts(ctx context.Context, filter ArtifactListFilter) ([]ArtifactRecord, string, error)
	GetArtifact(ctx context.Context, artifactID string, includeDeleted bool) (*ArtifactRecord, error)
	CreateArtifactTx(ctx context.Context, art ArtifactRecord, ver ArtifactVersionRecord, files []ArtifactVersionFileRecord, blobs []ArtifactBlobRecord, linkSessionID string) error
	AppendArtifactVersionTx(ctx context.Context, artifactID string, baseVersion uint64, updatedTitle string, updatedLatestSession string, ver ArtifactVersionRecord, files []ArtifactVersionFileRecord, blobs []ArtifactBlobRecord, linkSessionID string) (conflict bool, latestVersion uint64, err error)
	ListArtifactVersions(ctx context.Context, artifactID string, pageSize int, cursor string) ([]ArtifactVersionRecord, string, error)
	GetArtifactVersion(ctx context.Context, artifactID string, version uint64) (*ArtifactVersionRecord, []ArtifactVersionFileRecord, error)
	TouchArtifactSessionLink(ctx context.Context, sessionID, artifactID string, touchedUnixMs int64) error
	CopySessionArtifactLinks(ctx context.Context, fromSessionID, toSessionID string, nowUnixMs int64) error
	RenameArtifact(ctx context.Context, artifactID, title string, updatedUnixMs int64) (*ArtifactRecord, error)
	SoftDeleteArtifact(ctx context.Context, artifactID string, deletedUnixMs int64) (*ArtifactRecord, error)
	RestoreDeletedArtifact(ctx context.Context, artifactID string, updatedUnixMs int64) (*ArtifactRecord, error)
	EraseArtifact(ctx context.Context, artifactID string) (bool, error)
	ListExpiredDeletedArtifacts(ctx context.Context, cutoffUnixMs int64, limit int) ([]string, error)
	ListUnreferencedBlobs(ctx context.Context, limit int) ([]ArtifactBlobRecord, error)
	DeleteBlobRecord(ctx context.Context, sha256 string) error
	MarkArtifactSeen(ctx context.Context, artifactID string, version uint64, updatedUnixMs int64) (uint64, error)
	CountArtifactComments(ctx context.Context, artifactID string) (openCount uint32, unsentCount uint32, err error)
}

// CommentRepository 定义由 internal/storage 实现的统一评论线程持久化契约。
type CommentRepository interface {
	ListCommentThreads(ctx context.Context, filter CommentListFilter) ([]CommentThreadRecord, error)
	GetCommentThread(ctx context.Context, threadID string) (*CommentThreadRecord, error)
	CreateCommentThread(ctx context.Context, thread CommentThreadRecord, firstEntry CommentEntryRecord) (*CommentThreadRecord, error)
	AppendCommentEntry(ctx context.Context, threadID string, entry CommentEntryRecord) (*CommentThreadRecord, *CommentEntryRecord, error)
	SetCommentThreadResolved(ctx context.Context, threadID string, resolved bool, nowUnixMs int64) (*CommentThreadRecord, error)
	UpdateCommentThreadAnchor(ctx context.Context, threadID, anchorJSON string, updatedUnixMs int64) error
	DeleteCommentThread(ctx context.Context, threadID string) (bool, error)
	DeleteUnsentComment(ctx context.Context, commentID string) (deleted bool, threadDeleted bool, threadID string, targetKind corev1.CommentTargetKind, targetID string, err error)
	MarkCommentsSent(ctx context.Context, threadIDs []string, sessionID string, sentUnixMs int64) (uint32, error)
}

// ArtifactBlobStore 定义独立 SHA-256 CAS 物理文件存储契约。
type ArtifactBlobStore interface {
	PutBytes(ctx context.Context, data []byte) (sha256 string, sizeBytes uint64, err error)
	PutReader(ctx context.Context, r io.Reader, maxBytes int64) (sha256 string, sizeBytes uint64, err error)
	HasBlob(ctx context.Context, sha256 string) (bool, uint64, error)
	OpenBlob(ctx context.Context, sha256 string) (io.ReadCloser, uint64, error)
	ReadBlobSlice(ctx context.Context, sha256 string, offset uint64, maxBytes int) (chunk []byte, totalBytes uint64, eof bool, err error)
	DeleteBlob(ctx context.Context, sha256 string) (uint64, error)
}

// ArtifactTypeFilePreview 为插件校验/Diff/迁移/导出提供的单文件摘要与可选小文本预览。
type ArtifactTypeFilePreview struct {
	Path          string
	BlobSHA256    string
	SizeBytes     uint64
	MimeType      string
	InlinePreview []byte
}

// ArtifactTypeValidationResult 表示自定义产物类型校验结果。
type ArtifactTypeValidationResult struct {
	Valid  bool
	Issues []string
}

// ArtifactTypeExportResult 表示自定义产物类型导出转换结果（大文件仅传 CAS SHA-256）。
type ArtifactTypeExportResult struct {
	BlobSHA256        string
	MimeType          string
	SuggestedFilename string
	SizeBytes         uint64
}

// ArtifactTypeRegistry 定义由 internal/plugin 实现的开放插件产物类型目录与回调代理契约。
type ArtifactTypeRegistry interface {
	ListPluginArtifactTypes(ctx context.Context, workspaceRoot string) []*corev1.ArtifactTypeDescriptor
	GetPluginArtifactTypeGuidance(ctx context.Context, typeName, referenceName, workspaceRoot, locale string) (*corev1.GetArtifactTypeGuidanceResponse, error)
	ValidatePluginArtifact(ctx context.Context, pluginID, typeName string, formatVersion uint32, files []ArtifactTypeFilePreview, locale string) (*ArtifactTypeValidationResult, error)
	DiffPluginArtifact(ctx context.Context, pluginID, typeName string, fromFormat, toFormat uint32, fromFiles, toFiles []ArtifactTypeFilePreview, locale string) ([]*corev1.ArtifactDiffEntry, error)
	MigratePluginArtifact(ctx context.Context, pluginID, typeName string, fromFormat, toFormat uint32, files []ArtifactTypeFilePreview, locale string) (migrated bool, newFormat uint32, outFiles []*corev1.ArtifactFileInput, err error)
	ExportPluginArtifact(ctx context.Context, pluginID, artifactID string, version uint64, typeName string, formatVersion uint32, exportFormat string, files []ArtifactTypeFilePreview, locale string) (*ArtifactTypeExportResult, error)
}

// ArtifactMountInfo 描述授权会话当前可访问的单个工作区挂载点。
type ArtifactMountInfo struct {
	MountID          string
	RepoID           string
	MountAlias       string
	ActiveTargetPath string
}

// ArtifactSessionContext 描述实时解析出的会话作用域、授权工作区挂载与当前活跃回合。
type ArtifactSessionContext struct {
	SessionID        string
	ProjectID        string
	WorkspaceRoot    string
	ActiveTurnID     string
	AuthorizedMounts []ArtifactMountInfo
}

// SessionContextResolver 由守护进程核心池实现，供 MCP / Bamboo 工具按会话实时解析权威上下文。
type SessionContextResolver interface {
	ResolveArtifactSessionContext(ctx context.Context, sessionID string) (*ArtifactSessionContext, error)
}

// ArtifactNoticePublisher 用于向全局 NoticeService 推送轻量产物变更通知。
type ArtifactNoticePublisher func(*corev1.ArtifactChangedNotice)

// ArtifactTurnLockObserver 供 SessionActor 在全部 7 处回合终止路径统一释放 Turn 级局部占用锁。
type ArtifactTurnLockObserver interface {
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
	ListArtifacts(ctx context.Context, req *corev1.ListArtifactsRequest) (*corev1.ListArtifactsResponse, error)
	GetArtifact(ctx context.Context, req *corev1.GetArtifactRequest) (*corev1.GetArtifactResponse, error)
	ListArtifactVersions(ctx context.Context, req *corev1.ListArtifactVersionsRequest) (*corev1.ListArtifactVersionsResponse, error)
	GetArtifactVersion(ctx context.Context, req *corev1.GetArtifactVersionRequest) (*corev1.GetArtifactVersionResponse, error)
	GetArtifactDiff(ctx context.Context, req *corev1.GetArtifactDiffRequest) (*corev1.GetArtifactDiffResponse, error)
	UploadArtifactBlobChunk(ctx context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error)
	AbortArtifactBlobUpload(ctx context.Context, req *corev1.AbortArtifactBlobUploadRequest) (*corev1.AbortArtifactBlobUploadResponse, error)
	ReadArtifactBlobSlice(ctx context.Context, sha256 string, offset uint64, maxBytes int) (chunk []byte, totalBytes uint64, eof bool, err error)
	CreateArtifact(ctx context.Context, req *corev1.CreateArtifactRequest) (*corev1.CreateArtifactResponse, error)
	UpdateArtifact(ctx context.Context, req *corev1.UpdateArtifactRequest) (*corev1.UpdateArtifactResponse, error)
	RestoreArtifactVersion(ctx context.Context, req *corev1.RestoreArtifactVersionRequest) (*corev1.RestoreArtifactVersionResponse, error)
	RenameArtifact(ctx context.Context, req *corev1.RenameArtifactRequest) (*corev1.RenameArtifactResponse, error)
	DeleteArtifact(ctx context.Context, req *corev1.DeleteArtifactRequest) (*corev1.DeleteArtifactResponse, error)
	RestoreDeletedArtifact(ctx context.Context, req *corev1.RestoreDeletedArtifactRequest) (*corev1.RestoreDeletedArtifactResponse, error)
	EraseArtifact(ctx context.Context, req *corev1.EraseArtifactRequest) (*corev1.EraseArtifactResponse, error)
	PurgeExpiredArtifacts(ctx context.Context, req *corev1.PurgeExpiredArtifactsRequest) (*corev1.PurgeExpiredArtifactsResponse, error)
	MarkArtifactSeen(ctx context.Context, req *corev1.MarkArtifactSeenRequest) (*corev1.MarkArtifactSeenResponse, error)
	SubscribeArtifactEvents(filter *corev1.WatchArtifactEventsRequest) (ch <-chan *corev1.WatchArtifactEventsResponse, unsubscribe func())
	EmitWritingProgress(ev *corev1.ArtifactWritingEvent)
	AcquireTurnLock(artifactID, sessionID, turnID string, pieces []string)
	ListCommentThreads(ctx context.Context, req *corev1.ListCommentThreadsRequest) (*corev1.ListCommentThreadsResponse, error)
	CreateCommentThread(ctx context.Context, req *corev1.CreateCommentThreadRequest) (*corev1.CreateCommentThreadResponse, error)
	ReplyCommentThread(ctx context.Context, req *corev1.ReplyCommentThreadRequest) (*corev1.ReplyCommentThreadResponse, error)
	SetCommentThreadResolved(ctx context.Context, req *corev1.SetCommentThreadResolvedRequest) (*corev1.SetCommentThreadResolvedResponse, error)
	DeleteCommentThread(ctx context.Context, req *corev1.DeleteCommentThreadRequest) (*corev1.DeleteCommentThreadResponse, error)
	DeleteUnsentComment(ctx context.Context, req *corev1.DeleteUnsentCommentRequest) (*corev1.DeleteUnsentCommentResponse, error)
	MarkCommentsSent(ctx context.Context, req *corev1.MarkCommentsSentRequest) (*corev1.MarkCommentsSentResponse, error)
	ListArtifactTypes(ctx context.Context, req *corev1.ListArtifactTypesRequest) (*corev1.ListArtifactTypesResponse, error)
	GetArtifactTypeGuidance(ctx context.Context, req *corev1.GetArtifactTypeGuidanceRequest) (*corev1.GetArtifactTypeGuidanceResponse, error)
	GetArtifactFileText(ctx context.Context, artifactID string, version uint64, relPath string) ([]byte, error)
	ImportWorkspaceSource(ctx context.Context, sessionID, sourceMountID, sourceRelPath string) (sha256 string, sizeBytes uint64, mimeType string, err error)
}
