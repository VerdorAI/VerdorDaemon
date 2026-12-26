package artifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// 编译期接口契约断言：确保 Service 完整实现 contracts.ArtifactServiceFacade。
var _ contracts.ArtifactServiceFacade = (*Service)(nil)

// ==============================
// 导出配置、回调类型与服务构造函数
// ==============================

// DefaultWritingThrottle 是流式落笔进度事件的默认最小广播间隔（design/0071 §2.2）。
const DefaultWritingThrottle = 80 * time.Millisecond

// WorkspaceFileSyncer 定义 document 产物关联工作区 .md 文件时的可选双向同步写回回调。
// 实现方必须核验 mountID 确属当前 (projectID, sessionID) 授权挂载，且以 ForceOverwrite=false 原子写回；
// 当 expectedSHA256 与工作区文件当前摘要不匹配时，回调应返回包装了 [contracts.ErrWorkspaceExternalDrift]
// 或 [contracts.ErrPreconditionFailed] 的错误以触发版本冲突保护。
type WorkspaceFileSyncer func(ctx context.Context, projectID, sessionID, mountID, relativePath, expectedSHA256 string, content []byte) (newSHA256 string, err error)

// Config 描述构建产物子系统领域服务 [Service] 所需的依赖与运行参数。
type Config struct {
	DaemonID          string
	ArtifactRepo      contracts.ArtifactRepository
	CommentRepo       contracts.CommentRepository
	BlobStore         contracts.ArtifactBlobStore // 若为 nil 且 ArtifactsDir 非空，则自动创建 CASStore
	ArtifactsDir      string
	TypeRegistry      contracts.ArtifactTypeRegistry
	SessionResolver   contracts.SessionContextResolver
	NoticePublisher   contracts.ArtifactNoticePublisher
	WorkspaceSyncer   WorkspaceFileSyncer
	Clock             func() time.Time
	HoldTTL           time.Duration
	UploadTTL         time.Duration
	WritingThrottle   time.Duration
	DiffCacheCapacity int
}

// Service 实现产物子系统与统一评论线程的完整领域编排（[contracts.ArtifactServiceFacade]）。
type Service struct {
	daemonID        string
	artifactRepo    contracts.ArtifactRepository
	commentRepo     contracts.CommentRepository
	blobs           contracts.ArtifactBlobStore
	cas             *CASStore // 供分片上传原子落盘使用
	typeRegistry    contracts.ArtifactTypeRegistry
	sessionResolver contracts.SessionContextResolver
	noticePublisher contracts.ArtifactNoticePublisher
	workspaceSyncer WorkspaceFileSyncer
	now             func() time.Time

	uploads         *uploadManager
	locks           *turnLockManager
	diffCache       *diffLRUCache
	writingThrottle time.Duration

	eventSeq atomic.Uint64

	subsMu sync.RWMutex
	nextID uint64
	subs   map[uint64]*artifactEventSub

	throttleMu  sync.Mutex
	lastWriting map[writingThrottleKey]time.Time

	artWriteMu sync.Mutex
	artLocks   map[string]*artifactWriteLock

	projectCacheMu   sync.RWMutex
	artifactProjects map[string]string
}

type artifactWriteLock struct {
	mu   sync.Mutex
	refs int
}

type artifactEventSub struct {
	filter *corev1.WatchArtifactEventsRequest
	ch     chan *corev1.WatchArtifactEventsResponse
}

type writingThrottleKey struct {
	artifactID string
	callID     string
}

type artifactEventMeta struct {
	projectID  string
	sessionID  string
	sessionIDs map[string]struct{}
	artifactID string
}

func (m artifactEventMeta) matchesSession(want string) bool {
	target := strings.TrimSpace(want)
	if target == "" {
		return true
	}
	if strings.TrimSpace(m.sessionID) == target {
		return true
	}
	if len(m.sessionIDs) > 0 {
		_, ok := m.sessionIDs[target]
		return ok
	}
	return false
}

// 可选仓储扩展接口，用于分片上传、孤儿清理、关联会话查询与评论草稿删除归因的精细原子操作。
type artifactBlobRecorder interface {
	RecordArtifactBlob(ctx context.Context, blob contracts.ArtifactBlobRecord) error
}

type unreferencedBlobDeleter interface {
	DeleteUnreferencedBlobRecord(ctx context.Context, sha256 string) (bool, error)
}

type artifactSessionLinksLister interface {
	ListArtifactLinkedSessions(ctx context.Context, artifactID string) ([]string, error)
}

type unsentCommentWithThreadDeleter interface {
	DeleteUnsentCommentWithThread(ctx context.Context, commentID string) (bool, bool, *contracts.CommentThreadRecord, error)
}

// NewService 根据 cfg 构造并初始化产物领域服务。
func NewService(cfg Config) (*Service, error) {
	if cfg.ArtifactRepo == nil || cfg.CommentRepo == nil {
		return nil, fmt.Errorf("%w: artifact_repo and comment_repo are required", contracts.ErrInvalidArgument)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	blobStore := cfg.BlobStore
	var cas *CASStore
	if blobStore == nil {
		if strings.TrimSpace(cfg.ArtifactsDir) == "" {
			return nil, fmt.Errorf("%w: either blob_store or artifacts_dir is required", contracts.ErrInvalidArgument)
		}
		created, err := NewCASStore(cfg.ArtifactsDir)
		if err != nil {
			return nil, err
		}
		blobStore = created
		cas = created
	} else if typed, ok := blobStore.(*CASStore); ok {
		cas = typed
	}

	throttle := cfg.WritingThrottle
	if throttle <= 0 {
		throttle = DefaultWritingThrottle
	}

	return &Service{
		daemonID:        strings.TrimSpace(cfg.DaemonID),
		artifactRepo:    cfg.ArtifactRepo,
		commentRepo:     cfg.CommentRepo,
		blobs:           blobStore,
		cas:             cas,
		typeRegistry:    cfg.TypeRegistry,
		sessionResolver: cfg.SessionResolver,
		noticePublisher: cfg.NoticePublisher,
		workspaceSyncer: cfg.WorkspaceSyncer,
		now:             clock,
		uploads:         newUploadManager(cas, cfg.UploadTTL, clock),
		locks:           newTurnLockManager(cfg.HoldTTL, clock),
		diffCache:       newDiffLRUCache(cfg.DiffCacheCapacity),
		writingThrottle:  throttle,
		subs:             make(map[uint64]*artifactEventSub),
		lastWriting:      make(map[writingThrottleKey]time.Time),
		artLocks:         make(map[string]*artifactWriteLock),
		artifactProjects: make(map[string]string),
	}, nil
}

// ==============================
// 列表、详情、版本历史与真实内容 Diff
// ==============================

// ListArtifacts 按项目、会话、类型、回收站态与搜索词分页查询产物摘要列表。
func (s *Service) ListArtifacts(ctx context.Context, req *corev1.ListArtifactsRequest) (*corev1.ListArtifactsResponse, error) {
	if req == nil {
		req = &corev1.ListArtifactsRequest{}
	}
	recs, nextCursor, err := s.artifactRepo.ListArtifacts(ctx, contracts.ArtifactListFilter{
		ProjectID:      req.GetProjectId(),
		SessionID:      req.GetSessionId(),
		TypeName:       req.GetTypeName(),
		IncludeDeleted: req.GetIncludeDeleted(),
		OnlyDeleted:    req.GetOnlyDeleted(),
		Query:          req.GetQuery(),
		PageSize:       int(req.GetPageSize()),
		Cursor:         req.GetCursor(),
	})
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	summaries := make([]*corev1.ArtifactSummary, 0, len(recs))
	for _, r := range recs {
		summaries = append(summaries, s.buildArtifactSummary(ctx, r))
	}
	return &corev1.ListArtifactsResponse{
		Artifacts:  summaries,
		NextCursor: nextCursor,
	}, nil
}

// GetArtifact 获取产物详情、最新版本元信息与文件清单。
func (s *Service) GetArtifact(ctx context.Context, req *corev1.GetArtifactRequest) (*corev1.GetArtifactResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	art, err := s.artifactRepo.GetArtifact(ctx, req.GetArtifactId(), req.GetIncludeDeleted())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	s.rememberArtifactProject(art.ArtifactID, art.ProjectID)

	var (
		verMeta   *corev1.ArtifactVersionSummary
		headFiles []*corev1.ArtifactVersionFile
	)
	if art.HeadVersion > 0 {
		vRec, fRecs, vErr := s.artifactRepo.GetArtifactVersion(ctx, art.ArtifactID, art.HeadVersion)
		if vErr != nil {
			return nil, s.mapArtifactError(ctx, vErr)
		}
		verMeta = toProtoVersionSummary(*vRec)
		headFiles = toProtoVersionFiles(fRecs)
	}

	return &corev1.GetArtifactResponse{
		Artifact:        s.buildArtifactSummary(ctx, *art),
		HeadVersionMeta: verMeta,
		HeadFiles:       headFiles,
	}, nil
}

// ListArtifactVersions 分页查询产物的不可变版本历史。
func (s *Service) ListArtifactVersions(ctx context.Context, req *corev1.ListArtifactVersionsRequest) (*corev1.ListArtifactVersionsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	recs, nextCursor, err := s.artifactRepo.ListArtifactVersions(ctx, req.GetArtifactId(), int(req.GetPageSize()), req.GetCursor())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	out := make([]*corev1.ArtifactVersionSummary, 0, len(recs))
	for _, r := range recs {
		out = append(out, toProtoVersionSummary(r))
	}
	return &corev1.ListArtifactVersionsResponse{
		Versions:   out,
		NextCursor: nextCursor,
	}, nil
}

// GetArtifactVersion 获取指定版本的元信息与文件清单（不含大对象正文）。
func (s *Service) GetArtifactVersion(ctx context.Context, req *corev1.GetArtifactVersionRequest) (*corev1.GetArtifactVersionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	vRec, fRecs, err := s.artifactRepo.GetArtifactVersion(ctx, req.GetArtifactId(), req.GetVersion())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	return &corev1.GetArtifactVersionResponse{
		VersionMeta: toProtoVersionSummary(*vRec),
		Files:       toProtoVersionFiles(fRecs),
	}, nil
}

// GetArtifactDiff 计算两不可变版本间的不可伪造真实内容差异并缓存至 200 对 LRU。
func (s *Service) GetArtifactDiff(ctx context.Context, req *corev1.GetArtifactDiffRequest) (*corev1.GetArtifactDiffResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	artID := strings.TrimSpace(req.GetArtifactId())
	art, err := s.artifactRepo.GetArtifact(ctx, artID, true)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	s.rememberArtifactProject(art.ArtifactID, art.ProjectID)

	toVer := req.GetToVersion()
	if toVer == 0 {
		toVer = art.HeadVersion
	}
	fromVer := req.GetFromVersion()

	if fromVer == toVer {
		return &corev1.GetArtifactDiffResponse{
			ArtifactId:  artID,
			FromVersion: fromVer,
			ToVersion:   toVer,
		}, nil
	}

	cacheKey := diffCacheKey{artifactID: artID, fromVersion: fromVer, toVersion: toVer}
	if cached, ok := s.diffCache.Get(cacheKey); ok {
		return cached, nil
	}

	var (
		fromMeta  *contracts.ArtifactVersionRecord
		fromFiles []contracts.ArtifactVersionFileRecord
	)
	if fromVer > 0 {
		var fErr error
		fromMeta, fromFiles, fErr = s.artifactRepo.GetArtifactVersion(ctx, artID, fromVer)
		if fErr != nil {
			return nil, s.mapArtifactError(ctx, fErr)
		}
	}
	toMeta, toFiles, err := s.artifactRepo.GetArtifactVersion(ctx, artID, toVer)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}

	entries, changedPaths := s.computeAuthoritativeDiff(ctx, art, fromMeta, toMeta, fromFiles, toFiles)
	resp := &corev1.GetArtifactDiffResponse{
		ArtifactId:   artID,
		FromVersion:  fromVer,
		ToVersion:    toVer,
		Entries:      entries,
		ChangedPaths: changedPaths,
	}
	s.diffCache.Put(cacheKey, resp)
	return resp, nil
}

// ==============================
// 分片上传、CAS 分片读与工作区安全导入
// ==============================

// UploadArtifactBlobChunk 执行双栖幂等分片上传，末片校验哈希原子落盘后同步登记 artifact_blobs。
func (s *Service) UploadArtifactBlobChunk(ctx context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error) {
	resp, err := s.uploads.UploadChunk(ctx, req)
	if err != nil {
		return nil, s.mapError(ctx, err)
	}
	if resp.GetFinalized() {
		s.recordBlobBestEffort(ctx, resp.GetBlobSha256(), resp.GetSizeBytes())
	}
	return resp, nil
}

// AbortArtifactBlobUpload 显式取消未完成的分片上传并清理临时文件。
func (s *Service) AbortArtifactBlobUpload(ctx context.Context, req *corev1.AbortArtifactBlobUploadRequest) (*corev1.AbortArtifactBlobUploadResponse, error) {
	if req == nil || strings.TrimSpace(req.GetUploadId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "upload_id is required", nil)
	}
	aborted := s.uploads.Abort(req.GetUploadId())
	return &corev1.AbortArtifactBlobUploadResponse{Aborted: aborted}, nil
}

// ReadArtifactBlobSlice 分片读取 CAS 对象字节，单块严格限制 <= 1 MiB。
func (s *Service) ReadArtifactBlobSlice(ctx context.Context, sha256 string, offset uint64, maxBytes int) ([]byte, uint64, bool, error) {
	chunk, total, eof, err := s.blobs.ReadBlobSlice(ctx, sha256, offset, maxBytes)
	if err != nil {
		return nil, 0, false, s.mapArtifactError(ctx, err)
	}
	return chunk, total, eof, nil
}

// GetArtifactFileText 读取指定产物版本内某个相对路径文件的完整字节内容。
func (s *Service) GetArtifactFileText(ctx context.Context, artifactID string, version uint64, relPath string) ([]byte, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	cleanPath, err := ValidateRelativePath(relPath)
	if err != nil {
		return nil, s.mapError(ctx, err)
	}
	_, files, err := s.artifactRepo.GetArtifactVersion(ctx, artID, version)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	for _, f := range files {
		if f.Path == cleanPath {
			data, rErr := s.readBlobAll(ctx, f.BlobSHA256)
			if rErr != nil {
				return nil, s.mapArtifactError(ctx, rErr)
			}
			return data, nil
		}
	}
	return nil, s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonArtifactNotFound, fmt.Sprintf("file %q not found in artifact %q", cleanPath, artID), nil)
}

// ImportWorkspaceSource 经 SessionContextResolver 与 os.OpenRoot 将授权工作区内的常规文件安全导入 CAS。
func (s *Service) ImportWorkspaceSource(ctx context.Context, sessionID, sourceMountID, sourceRelPath string) (string, uint64, string, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return "", 0, "", s.codedStatus(ctx, contracts.ErrPermissionDenied, contracts.ReasonPermissionDenied, "session_id is required for workspace import", nil)
	}
	cleanRel, err := ValidateRelativePath(sourceRelPath)
	if err != nil {
		return "", 0, "", s.mapError(ctx, err)
	}
	if s.sessionResolver == nil {
		return "", 0, "", s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonPreconditionFailed, "session context resolver is unavailable", nil)
	}

	sessCtx, err := s.sessionResolver.ResolveArtifactSessionContext(ctx, sid)
	if err != nil || sessCtx == nil {
		if err != nil {
			return "", 0, "", s.mapError(ctx, err)
		}
		return "", 0, "", s.codedStatus(ctx, contracts.ErrPermissionDenied, contracts.ReasonPermissionDenied, "unable to resolve authorized workspace mounts", nil)
	}

	rootDir, adjustedRel, err := resolveAuthorizedMountRoot(sessCtx, sourceMountID, cleanRel)
	if err != nil {
		return "", 0, "", s.mapError(ctx, err)
	}
	cleanRel, err = ValidateRelativePath(adjustedRel)
	if err != nil {
		return "", 0, "", s.mapError(ctx, err)
	}

	// 校验工作区根目录本身不是符号链接，并通过 os.OpenRoot 封死全部路径穿越与软链逃逸。
	rootInfo, err := os.Lstat(rootDir)
	if err != nil {
		return "", 0, "", s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonArtifactNotFound, "authorized workspace root not found", nil)
	}
	if isSymlinkOrReparsePoint(rootDir, rootInfo) || !rootInfo.IsDir() {
		return "", 0, "", s.codedStatus(ctx, contracts.ErrPermissionDenied, contracts.ReasonArtifactInvalidPath, "authorized workspace root must be a real directory", nil)
	}

	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return "", 0, "", s.mapError(ctx, err)
	}
	defer func() { _ = root.Close() }()

	// 逐级检查路径组件，杜绝目录或末级文件为符号链接。
	segs := strings.Split(cleanRel, "/")
	for i := 1; i <= len(segs); i++ {
		sub := strings.Join(segs[:i], "/")
		info, stErr := root.Lstat(sub)
		if stErr != nil {
			if errors.Is(stErr, os.ErrNotExist) {
				return "", 0, "", s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonArtifactNotFound, fmt.Sprintf("workspace source %q not found", cleanRel), map[string]string{"relative_path": cleanRel})
			}
			return "", 0, "", s.mapError(ctx, stErr)
		}
		if isSymlinkOrReparsePoint(filepath.Join(rootDir, filepath.FromSlash(sub)), info) {
			return "", 0, "", s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonArtifactInvalidPath, fmt.Sprintf("symlinks are forbidden in workspace import path %q", cleanRel), map[string]string{"relative_path": cleanRel})
		}
		if i == len(segs) {
			if !info.Mode().IsRegular() {
				return "", 0, "", s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonArtifactInvalidPath, fmt.Sprintf("workspace source %q must be a regular file", cleanRel), map[string]string{"relative_path": cleanRel})
			}
			if info.Size() > contracts.ArtifactDiskFileMaxBytes {
				return "", 0, "", s.mapError(ctx, sizeLimitError(
					fmt.Sprintf("workspace source %q size %d exceeds %d bytes", cleanRel, info.Size(), contracts.ArtifactDiskFileMaxBytes),
					contracts.ArtifactDiskFileMaxBytes,
					int(info.Size()),
				))
			}
		}
	}

	f, err := root.Open(cleanRel)
	if err != nil {
		return "", 0, "", s.mapArtifactError(ctx, err)
	}
	defer func() { _ = f.Close() }()

	// 预读前 512 字节用于 MIME 探测后再重置偏移完整流式写入 CAS。
	sniffBuf := make([]byte, 512)
	sniffN, _ := io.ReadFull(f, sniffBuf)
	sniffBuf = sniffBuf[:sniffN]
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", 0, "", s.mapError(ctx, err)
	}

	shaHex, sizeBytes, err := s.blobs.PutReader(ctx, f, contracts.ArtifactDiskFileMaxBytes)
	if err != nil {
		return "", 0, "", s.mapError(ctx, err)
	}
	s.recordBlobBestEffort(ctx, shaHex, sizeBytes)

	mimeType := detectArtifactMimeType(cleanRel, sniffBuf)
	return shaHex, sizeBytes, mimeType, nil
}

// ==============================
// 产物创建、乐观锁更新、恢复与回收站生命周期
// ==============================

// CreateArtifact 创建新产物并写入首个不可变版本 v1。
func (s *Service) CreateArtifact(ctx context.Context, req *corev1.CreateArtifactRequest) (*corev1.CreateArtifactResponse, error) {
	if req == nil {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "create artifact request is required", nil)
	}
	title := strings.TrimSpace(req.GetTitle())
	typeName := strings.TrimSpace(req.GetTypeName())
	if title == "" || typeName == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "title and type_name are required", nil)
	}

	projectID := strings.TrimSpace(req.GetProjectId())
	sessionID := strings.TrimSpace(req.GetSessionId())
	workspaceRoot := ""
	if sessionID != "" && s.sessionResolver != nil {
		if sc, rErr := s.sessionResolver.ResolveArtifactSessionContext(ctx, sessionID); rErr == nil && sc != nil {
			if projectID == "" {
				projectID = strings.TrimSpace(sc.ProjectID)
			}
			workspaceRoot = strings.TrimSpace(sc.WorkspaceRoot)
		}
	}

	typeDesc, err := s.resolveAvailableType(ctx, typeName, workspaceRoot)
	if err != nil {
		return nil, err
	}

	resolvedFiles, err := s.materializeFileInputs(ctx, sessionID, req.GetFiles())
	if err != nil {
		return nil, err
	}
	if err := s.validateFilesForType(ctx, typeDesc, resolvedFiles); err != nil {
		return nil, err
	}

	linkedMount := strings.TrimSpace(req.GetLinkedMountId())
	linkedRel := strings.TrimSpace(req.GetLinkedRelativePath())
	if linkedRel != "" {
		cleanLinked, pErr := validateLinkedMarkdownPath(linkedRel)
		if pErr != nil {
			return nil, s.mapError(ctx, pErr)
		}
		linkedRel = cleanLinked
	}

	// 若创建时绑定了工作区 .md 文件且提供写回回调，同步落盘工作区文件。
	if typeName == TypeDocument && linkedMount != "" && linkedRel != "" && s.workspaceSyncer != nil {
		if docBytes, ok := findResolvedFileContent(resolvedFiles, "document.md"); ok {
			if _, syncErr := s.workspaceSyncer(ctx, projectID, sessionID, linkedMount, linkedRel, "", docBytes); syncErr != nil {
				return nil, s.mapWorkspaceSyncError(ctx, syncErr)
			}
		}
	}

	nowMs := s.now().UnixMilli()
	artID := NewArtifactID()
	artRec := contracts.ArtifactRecord{
		ArtifactID:         artID,
		ProjectID:          projectID,
		CreatorSessionID:   sessionID,
		LatestSessionID:    sessionID,
		Title:              title,
		TypeName:           typeDesc.TypeName,
		ProviderPluginID:   typeDesc.ProviderPluginId,
		HeadVersion:        1,
		SeenVersion:        0,
		LinkedMountID:      linkedMount,
		LinkedRelativePath: linkedRel,
		CreatedUnixMs:      nowMs,
		UpdatedUnixMs:      nowMs,
	}
	verRec, fileRecs, blobRecs := buildVersionRecords(artID, 1, typeDesc.TypeName, typeDesc.FormatVersion, sessionID, req.GetNote(), nowMs, resolvedFiles)

	if err := s.artifactRepo.CreateArtifactTx(ctx, artRec, verRec, fileRecs, blobRecs, sessionID); err != nil {
		return nil, s.mapError(ctx, err)
	}
	s.rememberArtifactProject(artID, projectID)

	summary := s.buildArtifactSummary(ctx, artRec)
	s.publishVersionChanged(summary, "created")

	return &corev1.CreateArtifactResponse{
		Artifact:    summary,
		VersionMeta: toProtoVersionSummary(verRec),
		Files:       toProtoVersionFiles(fileRecs),
	}, nil
}

// UpdateArtifact 在细粒度写锁、Turn 锁检查与 base_version 乐观锁保护下生成新不可变版本，并自动重锚产物评论。
func (s *Service) UpdateArtifact(ctx context.Context, req *corev1.UpdateArtifactRequest) (*corev1.UpdateArtifactResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	artID := strings.TrimSpace(req.GetArtifactId())
	sessionID := strings.TrimSpace(req.GetSessionId())

	unlockWrite := s.lockArtifactWrite(artID)
	defer unlockWrite()

	art, err := s.artifactRepo.GetArtifact(ctx, artID, false)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	s.rememberArtifactProject(art.ArtifactID, art.ProjectID)

	// 1. 校验 Turn 级局部占用锁（拒用户直编与其他会话覆盖，放行持锁会话自身）。
	if hold, blocked, expired := s.locks.CheckBlocked(artID, sessionID); true {
		s.broadcastExpiredHolds(expired)
		if blocked {
			return nil, s.codedStatus(
				ctx,
				contracts.ErrPreconditionFailed,
				contracts.ReasonArtifactHeldByTurn,
				fmt.Sprintf("artifact %q is currently held by session %q turn %q", artID, hold.GetSessionId(), hold.GetTurnId()),
				map[string]string{"session_id": hold.GetSessionId()},
			)
		}
	}

	// 2. 乐观锁快速冲突检测：base_version 落后时直接返回 conflict=true 与真实 changed_paths（绝不提前污染工作区磁盘）。
	if req.GetBaseVersion() != art.HeadVersion {
		return s.buildConflictUpdateResponse(ctx, art, req.GetBaseVersion(), art.HeadVersion)
	}

	baseMeta, baseFiles, err := s.artifactRepo.GetArtifactVersion(ctx, artID, req.GetBaseVersion())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}

	workspaceRoot := ""
	if sessionID != "" && s.sessionResolver != nil {
		if sc, rErr := s.sessionResolver.ResolveArtifactSessionContext(ctx, sessionID); rErr == nil && sc != nil {
			workspaceRoot = strings.TrimSpace(sc.WorkspaceRoot)
		}
	}
	typeDesc, err := s.resolveTypeForUpdate(ctx, art, baseMeta, workspaceRoot)
	if err != nil {
		return nil, err
	}

	resolvedFiles, err := s.assembleUpdatedFiles(ctx, sessionID, req, baseFiles)
	if err != nil {
		return nil, err
	}
	if err := s.validateFilesForType(contracts.WithArtifactCallbackTargetID(ctx, artID), typeDesc, resolvedFiles); err != nil {
		return nil, err
	}

	// 校验已绑定工作区路径必须是合法相对 .md / .markdown 路径。
	linkedRel := strings.TrimSpace(art.LinkedRelativePath)
	if linkedRel != "" {
		cleanLinked, pErr := validateLinkedMarkdownPath(linkedRel)
		if pErr != nil {
			return nil, s.mapError(ctx, pErr)
		}
		linkedRel = cleanLinked
	}

	// 若绑定了工作区文件且存在 WorkspaceSyncer，在细粒度产物写锁保护下复核 head_version == base_version 后执行双乐观锁串行写回。
	if art.TypeName == TypeDocument && art.LinkedMountID != "" && linkedRel != "" && s.workspaceSyncer != nil {
		freshBeforeSync, gErr := s.artifactRepo.GetArtifact(ctx, artID, false)
		if gErr != nil {
			return nil, s.mapArtifactError(ctx, gErr)
		}
		if freshBeforeSync.HeadVersion != req.GetBaseVersion() {
			return s.buildConflictUpdateResponse(ctx, freshBeforeSync, req.GetBaseVersion(), freshBeforeSync.HeadVersion)
		}
		if docBytes, ok := findResolvedFileContent(resolvedFiles, "document.md"); ok {
			if _, syncErr := s.workspaceSyncer(ctx, art.ProjectID, sessionID, art.LinkedMountID, linkedRel, req.GetLinkedExpectedSha256(), docBytes); syncErr != nil {
				return nil, s.mapWorkspaceSyncError(ctx, syncErr)
			}
		}
	}

	nowMs := s.now().UnixMilli()
	nextVersion := req.GetBaseVersion() + 1
	verRec, fileRecs, blobRecs := buildVersionRecords(artID, nextVersion, typeDesc.TypeName, typeDesc.FormatVersion, sessionID, req.GetNote(), nowMs, resolvedFiles)

	conflict, latestVer, err := s.artifactRepo.AppendArtifactVersionTx(
		ctx,
		artID,
		req.GetBaseVersion(),
		strings.TrimSpace(req.GetTitle()),
		sessionID,
		verRec,
		fileRecs,
		blobRecs,
		sessionID,
	)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	if conflict {
		freshArt, gErr := s.artifactRepo.GetArtifact(ctx, artID, false)
		if gErr != nil {
			return nil, s.mapArtifactError(ctx, gErr)
		}
		return s.buildConflictUpdateResponse(ctx, freshArt, req.GetBaseVersion(), latestVer)
	}

	updatedArt, err := s.artifactRepo.GetArtifact(ctx, artID, false)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}

	// 跨版本自动重锚评论线程（匹配失败保留并置 missing=true）。
	s.reanchorArtifactComments(ctx, updatedArt, nextVersion, resolvedFiles, nowMs)

	summary := s.buildArtifactSummary(ctx, *updatedArt)
	s.publishVersionChanged(summary, "updated")

	return &corev1.UpdateArtifactResponse{
		Artifact:      summary,
		VersionMeta:   toProtoVersionSummary(verRec),
		Files:         toProtoVersionFiles(fileRecs),
		Conflict:      false,
		LatestVersion: nextVersion,
	}, nil
}

// RestoreArtifactVersion 通过复用旧版本文件哈希追加新不可变版本，不破坏历史快照。
func (s *Service) RestoreArtifactVersion(ctx context.Context, req *corev1.RestoreArtifactVersionRequest) (*corev1.RestoreArtifactVersionResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" || req.GetTargetVersion() == 0 {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id and target_version are required", nil)
	}
	artID := strings.TrimSpace(req.GetArtifactId())
	sessionID := strings.TrimSpace(req.GetSessionId())

	unlockWrite := s.lockArtifactWrite(artID)
	defer unlockWrite()

	art, err := s.artifactRepo.GetArtifact(ctx, artID, false)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	if hold, blocked, expired := s.locks.CheckBlocked(artID, sessionID); true {
		s.broadcastExpiredHolds(expired)
		if blocked {
			return nil, s.codedStatus(
				ctx,
				contracts.ErrPreconditionFailed,
				contracts.ReasonArtifactHeldByTurn,
				fmt.Sprintf("artifact %q is currently held by session %q turn %q", artID, hold.GetSessionId(), hold.GetTurnId()),
				map[string]string{"session_id": hold.GetSessionId()},
			)
		}
	}

	baseVer := req.GetBaseVersion()
	if baseVer == 0 {
		baseVer = art.HeadVersion
	}
	if baseVer != art.HeadVersion {
		return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactVersionConflict, fmt.Sprintf("artifact %q version conflict: base=%d latest=%d", artID, baseVer, art.HeadVersion), nil)
	}

	targetMeta, targetFiles, err := s.artifactRepo.GetArtifactVersion(ctx, artID, req.GetTargetVersion())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}

	linkedRel := strings.TrimSpace(art.LinkedRelativePath)
	if linkedRel != "" {
		cleanLinked, pErr := validateLinkedMarkdownPath(linkedRel)
		if pErr != nil {
			return nil, s.mapError(ctx, pErr)
		}
		linkedRel = cleanLinked
	}
	// 若绑定了工作区 .md 文件且配置了 WorkspaceSyncer，同 UpdateArtifact 一样在写锁下复核版本并回写磁盘文件。
	if art.TypeName == TypeDocument && art.LinkedMountID != "" && linkedRel != "" && s.workspaceSyncer != nil {
		freshBeforeSync, gErr := s.artifactRepo.GetArtifact(ctx, artID, false)
		if gErr != nil {
			return nil, s.mapArtifactError(ctx, gErr)
		}
		if freshBeforeSync.HeadVersion != baseVer {
			return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactVersionConflict, fmt.Sprintf("artifact %q version conflict: base=%d latest=%d", artID, baseVer, freshBeforeSync.HeadVersion), nil)
		}
		for _, f := range targetFiles {
			if f.Path == "document.md" {
				docBytes, rErr := s.readBlobAll(ctx, f.BlobSHA256)
				if rErr != nil {
					return nil, s.mapArtifactError(ctx, rErr)
				}
				if _, syncErr := s.workspaceSyncer(ctx, art.ProjectID, sessionID, art.LinkedMountID, linkedRel, "", docBytes); syncErr != nil {
					return nil, s.mapWorkspaceSyncError(ctx, syncErr)
				}
				break
			}
		}
	}

	nowMs := s.now().UnixMilli()
	nextVer := baseVer + 1
	note := strings.TrimSpace(req.GetNote())
	if note == "" {
		note = fmt.Sprintf("Restored from v%d", req.GetTargetVersion())
	}

	verRec := contracts.ArtifactVersionRecord{
		ArtifactID:      artID,
		Version:         nextVer,
		TypeName:        targetMeta.TypeName,
		FormatVersion:   targetMeta.FormatVersion,
		AuthorSessionID: sessionID,
		Note:            note,
		FileCount:       uint32(len(targetFiles)),
		TotalBytes:      targetMeta.TotalBytes,
		CreatedUnixMs:   nowMs,
	}
	clonedFiles := make([]contracts.ArtifactVersionFileRecord, 0, len(targetFiles))
	blobs := make([]contracts.ArtifactBlobRecord, 0, len(targetFiles))
	for _, f := range targetFiles {
		clonedFiles = append(clonedFiles, contracts.ArtifactVersionFileRecord{
			ArtifactID: artID,
			Version:    nextVer,
			Path:       f.Path,
			BlobSHA256: f.BlobSHA256,
			SizeBytes:  f.SizeBytes,
			MimeType:   f.MimeType,
		})
		blobs = append(blobs, contracts.ArtifactBlobRecord{
			SHA256:             f.BlobSHA256,
			SizeBytes:          f.SizeBytes,
			CreatedUnixMs:      nowMs,
			LastVerifiedUnixMs: nowMs,
		})
	}

	conflict, latestVer, err := s.artifactRepo.AppendArtifactVersionTx(ctx, artID, baseVer, "", sessionID, verRec, clonedFiles, blobs, sessionID)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	if conflict {
		return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactVersionConflict, fmt.Sprintf("artifact %q version conflict: base=%d latest=%d", artID, baseVer, latestVer), nil)
	}

	updatedArt, err := s.artifactRepo.GetArtifact(ctx, artID, false)
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}

	resolved := s.loadResolvedFilesForReanchor(ctx, clonedFiles)
	s.reanchorArtifactComments(ctx, updatedArt, nextVer, resolved, nowMs)

	summary := s.buildArtifactSummary(ctx, *updatedArt)
	s.publishVersionChanged(summary, "restored")

	return &corev1.RestoreArtifactVersionResponse{
		Artifact:    summary,
		VersionMeta: toProtoVersionSummary(verRec),
		Files:       toProtoVersionFiles(clonedFiles),
	}, nil
}

// RenameArtifact 修改产物标题并广播事件。
func (s *Service) RenameArtifact(ctx context.Context, req *corev1.RenameArtifactRequest) (*corev1.RenameArtifactResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" || strings.TrimSpace(req.GetTitle()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id and title are required", nil)
	}
	rec, err := s.artifactRepo.RenameArtifact(ctx, req.GetArtifactId(), req.GetTitle(), s.now().UnixMilli())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	summary := s.buildArtifactSummary(ctx, *rec)
	s.publishVersionChanged(summary, "renamed")
	return &corev1.RenameArtifactResponse{Artifact: summary}, nil
}

// DeleteArtifact 将产物移入 30 天回收站（软删除）。
func (s *Service) DeleteArtifact(ctx context.Context, req *corev1.DeleteArtifactRequest) (*corev1.DeleteArtifactResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	rec, err := s.artifactRepo.SoftDeleteArtifact(ctx, req.GetArtifactId(), s.now().UnixMilli())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	summary := s.buildArtifactSummary(ctx, *rec)
	s.publishVersionChanged(summary, "deleted")
	return &corev1.DeleteArtifactResponse{Artifact: summary}, nil
}

// RestoreDeletedArtifact 从回收站还原已软删除产物。
func (s *Service) RestoreDeletedArtifact(ctx context.Context, req *corev1.RestoreDeletedArtifactRequest) (*corev1.RestoreDeletedArtifactResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	rec, err := s.artifactRepo.RestoreDeletedArtifact(ctx, req.GetArtifactId(), s.now().UnixMilli())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	summary := s.buildArtifactSummary(ctx, *rec)
	s.publishVersionChanged(summary, "undeleted")
	return &corev1.RestoreDeletedArtifactResponse{Artifact: summary}, nil
}

// EraseArtifact 彻底硬抹除产物元数据、版本、多态评论（触发器级联）并回收无引用孤儿 CAS 对象。
func (s *Service) EraseArtifact(ctx context.Context, req *corev1.EraseArtifactRequest) (*corev1.EraseArtifactResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	artID := strings.TrimSpace(req.GetArtifactId())
	existing, _ := s.artifactRepo.GetArtifact(ctx, artID, true)

	erased, err := s.artifactRepo.EraseArtifact(ctx, artID)
	if err != nil {
		return nil, s.mapError(ctx, err)
	}
	if !erased {
		return &corev1.EraseArtifactResponse{Erased: false}, nil
	}

	s.diffCache.InvalidateArtifact(artID)
	if releasedHold := s.locks.ReleaseArtifact(artID); releasedHold != nil {
		s.broadcastHoldChanged(releasedHold, false)
	}
	s.forgetArtifactProject(artID)

	purgedBlobs, _ := s.collectUnreferencedBlobs(ctx, 1000)

	summary := &corev1.ArtifactSummary{ArtifactId: artID, DaemonId: s.daemonID}
	if existing != nil {
		summary.ProjectId = existing.ProjectID
		summary.CreatorSessionId = existing.CreatorSessionID
		summary.LatestSessionId = existing.LatestSessionID
		summary.Title = existing.Title
		summary.TypeName = existing.TypeName
		summary.HeadVersion = existing.HeadVersion
		summary.SeenVersion = existing.SeenVersion
	}
	s.publishVersionChanged(summary, "erased")

	return &corev1.EraseArtifactResponse{
		Erased:      true,
		PurgedBlobs: purgedBlobs,
	}, nil
}

// PurgeExpiredArtifacts 清理超过保留期（默认 30 天）的软删产物并执行无引用孤儿 blob 物理 GC。
func (s *Service) PurgeExpiredArtifacts(ctx context.Context, req *corev1.PurgeExpiredArtifactsRequest) (*corev1.PurgeExpiredArtifactsResponse, error) {
	retentionMs := contracts.ArtifactDefaultRetentionMs
	if req != nil && req.GetRetentionMs() > 0 {
		retentionMs = req.GetRetentionMs()
	}
	cutoff := s.now().UnixMilli() - retentionMs

	var purgedArtifacts uint64
	for {
		ids, err := s.artifactRepo.ListExpiredDeletedArtifacts(ctx, cutoff, 500)
		if err != nil {
			return nil, s.mapError(ctx, err)
		}
		if len(ids) == 0 {
			break
		}
		for _, id := range ids {
			erased, eErr := s.artifactRepo.EraseArtifact(ctx, id)
			if eErr != nil {
				return nil, s.mapError(ctx, eErr)
			}
			if erased {
				purgedArtifacts++
				s.diffCache.InvalidateArtifact(id)
				if released := s.locks.ReleaseArtifact(id); released != nil {
					s.broadcastHoldChanged(released, false)
				}
				s.forgetArtifactProject(id)
			}
		}
		if len(ids) < 500 {
			break
		}
	}

	purgedBlobs, reclaimedBytes := s.collectUnreferencedBlobs(ctx, 1000)
	// 顺带回收过期的未完成上传临时文件。
	s.uploads.PurgeExpired()

	return &corev1.PurgeExpiredArtifactsResponse{
		PurgedArtifacts: purgedArtifacts,
		PurgedBlobs:     purgedBlobs,
		ReclaimedBytes:  reclaimedBytes,
	}, nil
}

// ==============================
// 已读水位、实时事件订阅、80ms 节流与 Turn 锁接口
// ==============================

// MarkArtifactSeen 单调推进已读版本水位 MAX(seen_version, version) 并广播已读同步事件。
func (s *Service) MarkArtifactSeen(ctx context.Context, req *corev1.MarkArtifactSeenRequest) (*corev1.MarkArtifactSeenResponse, error) {
	if req == nil || strings.TrimSpace(req.GetArtifactId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "artifact_id is required", nil)
	}
	artID := strings.TrimSpace(req.GetArtifactId())
	seenVer, err := s.artifactRepo.MarkArtifactSeen(ctx, artID, req.GetVersion(), s.now().UnixMilli())
	if err != nil {
		return nil, s.mapArtifactError(ctx, err)
	}
	if art, gErr := s.artifactRepo.GetArtifact(ctx, artID, true); gErr == nil {
		summary := s.buildArtifactSummary(ctx, *art)
		s.publishVersionChanged(summary, "seen")
	}
	return &corev1.MarkArtifactSeenResponse{
		ArtifactId:  artID,
		SeenVersion: seenVer,
	}, nil
}

// SubscribeArtifactEvents 注册实时事件订阅流并返回取消函数。
func (s *Service) SubscribeArtifactEvents(filter *corev1.WatchArtifactEventsRequest) (<-chan *corev1.WatchArtifactEventsResponse, func()) {
	var filterCopy *corev1.WatchArtifactEventsRequest
	if filter != nil {
		filterCopy, _ = proto.Clone(filter).(*corev1.WatchArtifactEventsRequest)
	}

	sub := &artifactEventSub{
		filter: filterCopy,
		ch:     make(chan *corev1.WatchArtifactEventsResponse, 64),
	}

	s.subsMu.Lock()
	s.nextID++
	id := s.nextID
	s.subs[id] = sub
	s.subsMu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			s.subsMu.Lock()
			delete(s.subs, id)
			s.subsMu.Unlock()
		})
	}
	return sub.ch, unsub
}

// EmitWritingProgress 以 80ms 最小节流间隔推送 Agent 流式落笔进度，并在活跃回合下续期 Turn 锁心跳。
func (s *Service) EmitWritingProgress(ev *corev1.ArtifactWritingEvent) {
	if ev == nil || strings.TrimSpace(ev.GetArtifactId()) == "" {
		return
	}
	now := s.now()
	cloned, _ := proto.Clone(ev).(*corev1.ArtifactWritingEvent)
	if cloned.TimestampUnixMs <= 0 {
		cloned.TimestampUnixMs = now.UnixMilli()
	}

	key := writingThrottleKey{
		artifactID: strings.TrimSpace(cloned.GetArtifactId()),
		callID:     strings.TrimSpace(cloned.GetCallId()),
	}

	s.throttleMu.Lock()
	if !cloned.GetLive() {
		delete(s.lastWriting, key)
		s.throttleMu.Unlock()
	} else {
		if last, ok := s.lastWriting[key]; ok && now.Sub(last) < s.writingThrottle {
			s.throttleMu.Unlock()
			return
		}
		s.lastWriting[key] = now
		s.throttleMu.Unlock()
		// 活跃写入期间自动续期 Turn 锁心跳。
		s.locks.Heartbeat(cloned.GetArtifactId(), cloned.GetSessionId(), cloned.GetTurnId())
	}

	artID := strings.TrimSpace(cloned.GetArtifactId())
	meta := artifactEventMeta{
		projectID:  s.resolveArtifactProjectID(artID),
		sessionID:  strings.TrimSpace(cloned.GetSessionId()),
		sessionIDs: s.collectArtifactSessionIDs(context.Background(), artID, nil, cloned.GetSessionId()),
		artifactID: artID,
	}
	s.broadcastEvent(meta, &corev1.WatchArtifactEventsResponse{
		EventSeq:        s.eventSeq.Add(1),
		TimestampUnixMs: cloned.TimestampUnixMs,
		Event: &corev1.WatchArtifactEventsResponse_Writing{
			Writing: cloned,
		},
	})
}

// AcquireTurnLock 登记或续期 Turn 级局部占用锁并广播锁定状态变更。
func (s *Service) AcquireTurnLock(artifactID, sessionID, turnID string, pieces []string) {
	projID := s.resolveArtifactProjectID(artifactID)
	hold, expired := s.locks.Acquire(artifactID, projID, sessionID, turnID, pieces)
	s.broadcastExpiredHolds(expired)
	if hold != nil {
		s.broadcastHoldChanged(hold, true)
	}
}

// ReleaseTurnLocks 释放匹配回合/会话的全部 Turn 级局部占用锁并广播释放事件。
func (s *Service) ReleaseTurnLocks(sessionID, turnID, _ string) {
	released := s.locks.Release(sessionID, turnID)
	s.broadcastExpiredHolds(released)
}

// ==============================
// 统一评论线程领域门面（ARTIFACT 与 WORKSPACE_FILE）
// ==============================

// GetCommentThread 按 threadID 单键查询持久化评论线程及其完整条目列表。
func (s *Service) GetCommentThread(ctx context.Context, threadID string) (*corev1.CommentThread, error) {
	tid := strings.TrimSpace(threadID)
	if tid == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "thread_id is required", nil)
	}
	rec, err := s.commentRepo.GetCommentThread(ctx, tid)
	if err != nil {
		return nil, s.mapCommentError(ctx, err)
	}
	return toProtoCommentThread(*rec), nil
}

// ListCommentThreads 查询符合条件的持久化评论线程列表。
func (s *Service) ListCommentThreads(ctx context.Context, req *corev1.ListCommentThreadsRequest) (*corev1.ListCommentThreadsResponse, error) {
	if req == nil {
		req = &corev1.ListCommentThreadsRequest{}
	}
	recs, err := s.commentRepo.ListCommentThreads(ctx, contracts.CommentListFilter{
		TargetKind:       req.GetTargetKind(),
		TargetID:         req.GetTargetId(),
		CreatorSessionID: req.GetCreatorSessionId(),
		IncludeResolved:  req.GetIncludeResolved(),
		OnlyUnsent:       req.GetOnlyUnsent(),
	})
	if err != nil {
		return nil, s.mapError(ctx, err)
	}
	threads := make([]*corev1.CommentThread, 0, len(recs))
	for _, r := range recs {
		threads = append(threads, toProtoCommentThread(r))
	}
	return &corev1.ListCommentThreadsResponse{Threads: threads}, nil
}

// CreateCommentThread 创建一条持久化评论线程（永不受 Turn held 锁阻塞）。
func (s *Service) CreateCommentThread(ctx context.Context, req *corev1.CreateCommentThreadRequest) (*corev1.CreateCommentThreadResponse, error) {
	if req == nil {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "create comment thread request is required", nil)
	}
	targetKind := req.GetTargetKind()
	targetID := strings.TrimSpace(req.GetTargetId())
	body := strings.TrimSpace(req.GetBody())
	if targetKind == corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED || targetID == "" || body == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "target_kind, target_id and body are required", nil)
	}
	if utf8.RuneCountInString(req.GetBody()) > contracts.ArtifactMaxCommentBodyChars {
		return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonCommentLimitExceeded, "comment body exceeds 4000 characters", nil)
	}

	var linkedArt *contracts.ArtifactRecord
	if targetKind == corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT {
		art, err := s.artifactRepo.GetArtifact(ctx, targetID, false)
		if err != nil {
			return nil, s.mapArtifactError(ctx, err)
		}
		linkedArt = art
	}

	anchor := req.GetAnchor()
	if anchor == nil {
		anchor = &corev1.CommentAnchor{}
	} else {
		anchor, _ = proto.Clone(anchor).(*corev1.CommentAnchor)
	}
	if targetKind == corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT {
		if strings.TrimSpace(anchor.ArtifactId) == "" {
			anchor.ArtifactId = targetID
		}
		if anchor.Version == 0 && linkedArt != nil {
			anchor.Version = linkedArt.HeadVersion
		}
	}

	anchorJSON, err := marshalCommentAnchor(anchor)
	if err != nil {
		return nil, s.mapError(ctx, err)
	}

	nowMs := s.now().UnixMilli()
	threadID := NewThreadID()
	creatorSID := strings.TrimSpace(req.GetCreatorSessionId())

	created, err := s.commentRepo.CreateCommentThread(ctx, contracts.CommentThreadRecord{
		ThreadID:         threadID,
		TargetKind:       targetKind,
		TargetID:         targetID,
		CreatorSessionID: creatorSID,
		AnchorJSON:       anchorJSON,
		Status:           corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN,
		CreatedUnixMs:    nowMs,
		UpdatedUnixMs:    nowMs,
	}, contracts.CommentEntryRecord{
		CommentID:       NewCommentID(),
		ThreadID:        threadID,
		Seq:             1,
		AuthorKind:      corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER,
		AuthorSessionID: creatorSID,
		Body:            req.GetBody(),
		CreatedUnixMs:   nowMs,
	})
	if err != nil {
		return nil, s.mapCommentError(ctx, err)
	}

	pbThread := toProtoCommentThread(*created)
	s.publishCommentChanged(ctx, linkedArt, pbThread, "created", "")
	return &corev1.CreateCommentThreadResponse{Thread: pbThread}, nil
}

// ReplyCommentThread 向既有评论线程追加一条回复消息。
func (s *Service) ReplyCommentThread(ctx context.Context, req *corev1.ReplyCommentThreadRequest) (*corev1.ReplyCommentThreadResponse, error) {
	if req == nil || strings.TrimSpace(req.GetThreadId()) == "" || strings.TrimSpace(req.GetBody()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "thread_id and body are required", nil)
	}
	if utf8.RuneCountInString(req.GetBody()) > contracts.ArtifactMaxCommentBodyChars {
		return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonCommentLimitExceeded, "comment body exceeds 4000 characters", nil)
	}

	authorKind := req.GetAuthorKind()
	if authorKind == corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_UNSPECIFIED {
		authorKind = corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER
	}
	nowMs := s.now().UnixMilli()

	updated, entry, err := s.commentRepo.AppendCommentEntry(ctx, req.GetThreadId(), contracts.CommentEntryRecord{
		CommentID:       NewCommentID(),
		AuthorKind:      authorKind,
		AuthorSessionID: strings.TrimSpace(req.GetAuthorSessionId()),
		Body:            req.GetBody(),
		CreatedUnixMs:   nowMs,
	})
	if err != nil {
		return nil, s.mapCommentError(ctx, err)
	}

	pbThread := toProtoCommentThread(*updated)
	pbEntry := toProtoCommentEntry(*entry)
	s.publishCommentChanged(ctx, nil, pbThread, "replied", "")
	return &corev1.ReplyCommentThreadResponse{
		Thread: pbThread,
		Entry:  pbEntry,
	}, nil
}

// SetCommentThreadResolved 标记评论线程为已解决或重新打开。
func (s *Service) SetCommentThreadResolved(ctx context.Context, req *corev1.SetCommentThreadResolvedRequest) (*corev1.SetCommentThreadResolvedResponse, error) {
	if req == nil || strings.TrimSpace(req.GetThreadId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "thread_id is required", nil)
	}
	updated, err := s.commentRepo.SetCommentThreadResolved(ctx, req.GetThreadId(), req.GetResolved(), s.now().UnixMilli())
	if err != nil {
		return nil, s.mapCommentError(ctx, err)
	}
	pbThread := toProtoCommentThread(*updated)
	action := "reopened"
	if req.GetResolved() {
		action = "resolved"
	}
	s.publishCommentChanged(ctx, nil, pbThread, action, "")
	return &corev1.SetCommentThreadResolvedResponse{Thread: pbThread}, nil
}

// DeleteCommentThread 删除整条评论线程。
func (s *Service) DeleteCommentThread(ctx context.Context, req *corev1.DeleteCommentThreadRequest) (*corev1.DeleteCommentThreadResponse, error) {
	if req == nil || strings.TrimSpace(req.GetThreadId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "thread_id is required", nil)
	}
	existing, _ := s.commentRepo.GetCommentThread(ctx, req.GetThreadId())
	deleted, err := s.commentRepo.DeleteCommentThread(ctx, req.GetThreadId())
	if err != nil {
		return nil, s.mapCommentError(ctx, err)
	}
	if deleted && existing != nil {
		s.publishCommentChanged(ctx, nil, toProtoCommentThread(*existing), "deleted", existing.ThreadID)
	}
	return &corev1.DeleteCommentThreadResponse{Deleted: deleted}, nil
}

// DeleteUnsentComment 删除单条未发送草稿评论，若线程清空则级联移除线程。
func (s *Service) DeleteUnsentComment(ctx context.Context, req *corev1.DeleteUnsentCommentRequest) (*corev1.DeleteUnsentCommentResponse, error) {
	if req == nil || strings.TrimSpace(req.GetCommentId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "comment_id is required", nil)
	}
	cid := strings.TrimSpace(req.GetCommentId())

	var (
		deleted       bool
		threadDeleted bool
		threadID      string
		targetKind    corev1.CommentTargetKind
		targetID      string
		creatorSID    string
		sentSID       string
		err           error
	)
	if ext, ok := s.commentRepo.(unsentCommentWithThreadDeleter); ok {
		var thRec *contracts.CommentThreadRecord
		deleted, threadDeleted, thRec, err = ext.DeleteUnsentCommentWithThread(ctx, cid)
		if thRec != nil {
			threadID = thRec.ThreadID
			targetKind = thRec.TargetKind
			targetID = thRec.TargetID
			creatorSID = thRec.CreatorSessionID
			sentSID = thRec.SentSessionID
		}
	} else {
		if threads, lErr := s.commentRepo.ListCommentThreads(ctx, contracts.CommentListFilter{IncludeResolved: true, OnlyUnsent: true}); lErr == nil {
			for _, th := range threads {
				for _, e := range th.Entries {
					if e.CommentID == cid {
						creatorSID = th.CreatorSessionID
						sentSID = th.SentSessionID
						break
					}
				}
				if creatorSID != "" {
					break
				}
			}
		}
		deleted, threadDeleted, threadID, targetKind, targetID, err = s.commentRepo.DeleteUnsentComment(ctx, cid)
	}
	if err != nil {
		return nil, s.mapCommentError(ctx, err)
	}
	if deleted {
		if threadDeleted {
			s.publishCommentChanged(ctx, nil, &corev1.CommentThread{
				ThreadId:         threadID,
				TargetKind:       targetKind,
				TargetId:         targetID,
				CreatorSessionId: creatorSID,
				SentSessionId:    sentSID,
			}, "deleted", threadID)
		} else if remaining, gErr := s.commentRepo.GetCommentThread(ctx, threadID); gErr == nil {
			s.publishCommentChanged(ctx, nil, toProtoCommentThread(*remaining), "deleted", "")
		}
	}
	return &corev1.DeleteUnsentCommentResponse{
		Deleted:       deleted,
		ThreadDeleted: threadDeleted,
	}, nil
}

// MarkCommentsSent 在回合正式提交成功后将指定草稿评论线程批量标记为已发送。
func (s *Service) MarkCommentsSent(ctx context.Context, req *corev1.MarkCommentsSentRequest) (*corev1.MarkCommentsSentResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "session_id is required", nil)
	}
	sentMs := s.now().UnixMilli()
	marked, err := s.commentRepo.MarkCommentsSent(ctx, req.GetThreadIds(), req.GetSessionId(), sentMs)
	if err != nil {
		return nil, s.mapCommentError(ctx, err)
	}
	if marked > 0 {
		for _, tid := range req.GetThreadIds() {
			if rec, gErr := s.commentRepo.GetCommentThread(ctx, tid); gErr == nil {
				s.publishCommentChanged(ctx, nil, toProtoCommentThread(*rec), "sent", "")
			}
		}
	}
	return &corev1.MarkCommentsSentResponse{
		MarkedThreads: marked,
		SentUnixMs:    sentMs,
	}, nil
}

// ==============================
// 内置与开放插件产物类型目录
// ==============================

// ListArtifactTypes 返回内核内置类型与当前已启用插件类型的合并目录。
func (s *Service) ListArtifactTypes(ctx context.Context, req *corev1.ListArtifactTypesRequest) (*corev1.ListArtifactTypesResponse, error) {
	locale := i18n.LocaleFromContext(ctx)
	wsRoot := ""
	if req != nil {
		wsRoot = strings.TrimSpace(req.GetWorkspaceRoot())
	}

	types := BuiltinTypeDescriptors(locale)
	if s.typeRegistry != nil {
		seen := map[string]struct{}{
			TypeDocument: {},
			TypeWeb:      {},
		}
		for _, pt := range s.typeRegistry.ListPluginArtifactTypes(ctx, wsRoot) {
			if pt == nil {
				continue
			}
			tn := strings.TrimSpace(pt.GetTypeName())
			if tn == "" || isReservedArtifactTypeName(tn) {
				continue
			}
			if _, dup := seen[tn]; dup {
				continue
			}
			seen[tn] = struct{}{}
			types = append(types, pt)
		}
	}
	return &corev1.ListArtifactTypesResponse{Types: types}, nil
}

// GetArtifactTypeGuidance 按需返回内置或插件产物类型的渐进披露写作规范与参考页。
func (s *Service) GetArtifactTypeGuidance(ctx context.Context, req *corev1.GetArtifactTypeGuidanceRequest) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	if req == nil || strings.TrimSpace(req.GetTypeName()) == "" {
		return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "type_name is required", nil)
	}
	locale := i18n.LocaleFromContext(ctx)
	typeName := strings.TrimSpace(req.GetTypeName())
	if resp, ok := GetBuiltinTypeGuidance(typeName, req.GetReferenceName(), locale); ok {
		return resp, nil
	}
	if s.typeRegistry != nil {
		resp, err := s.typeRegistry.GetPluginArtifactTypeGuidance(ctx, typeName, req.GetReferenceName(), req.GetWorkspaceRoot(), locale)
		if err == nil && resp != nil {
			return resp, nil
		}
		if err != nil {
			return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactTypeUnavailable, err.Error(), nil)
		}
	}
	return nil, s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonArtifactTypeUnavailable, fmt.Sprintf("artifact type %q is unavailable", typeName), nil)
}

// ==============================
// 私有核心编排、Diff/重锚/事件广播与错误映射
// ==============================

func (s *Service) resolveAvailableType(ctx context.Context, typeName, workspaceRoot string) (*corev1.ArtifactTypeDescriptor, error) {
	locale := i18n.LocaleFromContext(ctx)
	for _, b := range BuiltinTypeDescriptors(locale) {
		if b.TypeName == typeName {
			return b, nil
		}
	}
	if s.typeRegistry != nil {
		for _, pt := range s.typeRegistry.ListPluginArtifactTypes(ctx, workspaceRoot) {
			if pt != nil && pt.TypeName == typeName && pt.Available {
				return pt, nil
			}
		}
	}
	return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactTypeUnavailable, fmt.Sprintf("artifact type %q is unavailable", typeName), nil)
}

func (s *Service) resolveTypeForUpdate(ctx context.Context, art *contracts.ArtifactRecord, baseMeta *contracts.ArtifactVersionRecord, workspaceRoot string) (*corev1.ArtifactTypeDescriptor, error) {
	if IsBuiltinType(art.TypeName) {
		return s.resolveAvailableType(ctx, art.TypeName, workspaceRoot)
	}
	if s.typeRegistry != nil {
		for _, pt := range s.typeRegistry.ListPluginArtifactTypes(ctx, workspaceRoot) {
			if pt != nil && pt.TypeName == art.TypeName && pt.Available {
				return pt, nil
			}
		}
	}
	// 插件停用时禁止盲写损坏自定义格式，返回 ARTIFACT_TYPE_UNAVAILABLE（历史只读预览不受影响）。
	return nil, s.codedStatus(
		ctx,
		contracts.ErrPreconditionFailed,
		contracts.ReasonArtifactTypeUnavailable,
		fmt.Sprintf("plugin %q for artifact type %q (format v%d) is unavailable", art.ProviderPluginID, art.TypeName, baseMeta.FormatVersion),
		map[string]string{"plugin_id": art.ProviderPluginID},
	)
}

func (s *Service) materializeFileInputs(ctx context.Context, sessionID string, inputs []*corev1.ArtifactFileInput) ([]ResolvedArtifactFile, error) {
	out := make([]ResolvedArtifactFile, 0, len(inputs))
	for _, in := range inputs {
		if in == nil {
			continue
		}
		cleanPath, err := ValidateRelativePath(in.GetPath())
		if err != nil {
			return nil, s.mapError(ctx, err)
		}

		hasBlob := strings.TrimSpace(in.GetBlobSha256()) != ""
		hasSource := strings.TrimSpace(in.GetSourceRelativePath()) != ""
		hasInline := len(in.GetInlineContent()) > 0 || (!hasBlob && !hasSource)

		count := 0
		if hasInline {
			count++
		}
		if hasBlob {
			count++
		}
		if hasSource {
			count++
		}
		if count != 1 {
			return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, fmt.Sprintf("file %q must specify exactly one of inline_content, blob_sha256, or source_relative_path", cleanPath), map[string]string{"relative_path": cleanPath})
		}

		var rf ResolvedArtifactFile
		rf.Path = cleanPath

		switch {
		case hasInline:
			data := in.GetInlineContent()
			if len(data) > contracts.ArtifactDiskFileMaxBytes {
				return nil, s.mapError(ctx, sizeLimitError(fmt.Sprintf("file %q inline content exceeds 20 MiB", cleanPath), contracts.ArtifactDiskFileMaxBytes, len(data)))
			}
			shaHex, sizeBytes, putErr := s.blobs.PutBytes(ctx, data)
			if putErr != nil {
				return nil, s.mapError(ctx, putErr)
			}
			rf.BlobSHA256 = shaHex
			rf.SizeBytes = sizeBytes
			rf.Content = append([]byte(nil), data...)
			rf.MimeType = strings.TrimSpace(in.GetMimeType())
			if rf.MimeType == "" {
				rf.MimeType = detectArtifactMimeType(cleanPath, data)
			}

		case hasBlob:
			normSHA, ok := NormalizeSHA256Hex(in.GetBlobSha256())
			if !ok {
				return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonArtifactBlobChecksumMismatch, "invalid blob_sha256", map[string]string{"relative_path": cleanPath})
			}
			exists, sizeBytes, hasErr := s.blobs.HasBlob(ctx, normSHA)
			if hasErr != nil {
				return nil, s.mapError(ctx, hasErr)
			}
			if !exists {
				return nil, s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonArtifactNotFound, fmt.Sprintf("referenced blob %s not found in CAS", normSHA), map[string]string{"relative_path": cleanPath})
			}
			rf.BlobSHA256 = normSHA
			rf.SizeBytes = sizeBytes
			rf.MimeType = strings.TrimSpace(in.GetMimeType())
			if rf.MimeType == "" {
				rf.MimeType = detectArtifactMimeType(cleanPath, nil)
			}

		case hasSource:
			shaHex, sizeBytes, mimeType, impErr := s.ImportWorkspaceSource(ctx, sessionID, in.GetSourceMountId(), in.GetSourceRelativePath())
			if impErr != nil {
				return nil, impErr
			}
			rf.BlobSHA256 = shaHex
			rf.SizeBytes = sizeBytes
			rf.MimeType = strings.TrimSpace(in.GetMimeType())
			if rf.MimeType == "" {
				rf.MimeType = mimeType
			}
		}

		out = append(out, rf)
	}
	return out, nil
}

func (s *Service) assembleUpdatedFiles(
	ctx context.Context,
	sessionID string,
	req *corev1.UpdateArtifactRequest,
	baseFiles []contracts.ArtifactVersionFileRecord,
) ([]ResolvedArtifactFile, error) {
	fileMap := make(map[string]ResolvedArtifactFile, len(baseFiles)+len(req.GetFiles()))

	if !req.GetReplaceAllFiles() {
		for _, bf := range baseFiles {
			fileMap[bf.Path] = ResolvedArtifactFile{
				Path:       bf.Path,
				BlobSHA256: bf.BlobSHA256,
				SizeBytes:  bf.SizeBytes,
				MimeType:   bf.MimeType,
			}
		}
		for _, delRaw := range req.GetDeletePaths() {
			cleanDel, err := ValidateRelativePath(delRaw)
			if err != nil {
				return nil, s.mapError(ctx, err)
			}
			delete(fileMap, cleanDel)
		}
	}

	incoming, err := s.materializeFileInputs(ctx, sessionID, req.GetFiles())
	if err != nil {
		return nil, err
	}
	for _, f := range incoming {
		fileMap[f.Path] = f
	}

	// 应用顺序文本补丁（edits）。
	for _, edit := range req.GetEdits() {
		if edit == nil {
			continue
		}
		cleanPath, err := ValidateRelativePath(edit.GetPath())
		if err != nil {
			return nil, s.mapError(ctx, err)
		}
		if edit.GetOldText() == "" {
			return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "edit old_text cannot be empty", map[string]string{"relative_path": cleanPath})
		}
		rf, ok := fileMap[cleanPath]
		if !ok {
			return nil, s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonArtifactNotFound, fmt.Sprintf("edit target %q not found in base version", cleanPath), map[string]string{"relative_path": cleanPath})
		}
		if rf.Content == nil {
			raw, rErr := s.readBlobAll(ctx, rf.BlobSHA256)
			if rErr != nil {
				return nil, s.mapArtifactError(ctx, rErr)
			}
			rf.Content = raw
		}
		if !utf8.Valid(rf.Content) {
			return nil, s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, fmt.Sprintf("edit target %q is not valid UTF-8", cleanPath), map[string]string{"relative_path": cleanPath})
		}

		src := string(rf.Content)
		matches := strings.Count(src, edit.GetOldText())
		if matches == 0 {
			return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonPreconditionFailed, fmt.Sprintf("edit old_text not found in %q", cleanPath), map[string]string{"relative_path": cleanPath})
		}
		if !edit.GetReplaceAll() && matches > 1 {
			return nil, s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonPreconditionFailed, fmt.Sprintf("edit old_text matched %d times in %q; set replace_all or provide more context", matches, cleanPath), map[string]string{"relative_path": cleanPath})
		}

		var nextText string
		if edit.GetReplaceAll() {
			nextText = strings.ReplaceAll(src, edit.GetOldText(), edit.GetNewText())
		} else {
			nextText = strings.Replace(src, edit.GetOldText(), edit.GetNewText(), 1)
		}
		nextBytes := []byte(nextText)
		if len(nextBytes) > contracts.ArtifactDiskFileMaxBytes {
			return nil, s.mapError(ctx, sizeLimitError(fmt.Sprintf("edited file %q exceeds 20 MiB", cleanPath), contracts.ArtifactDiskFileMaxBytes, len(nextBytes)))
		}
		shaHex, sizeBytes, putErr := s.blobs.PutBytes(ctx, nextBytes)
		if putErr != nil {
			return nil, s.mapError(ctx, putErr)
		}
		rf.BlobSHA256 = shaHex
		rf.SizeBytes = sizeBytes
		rf.Content = nextBytes
		fileMap[cleanPath] = rf
	}

	out := make([]ResolvedArtifactFile, 0, len(fileMap))
	for _, rf := range fileMap {
		out = append(out, rf)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

func (s *Service) validateFilesForType(ctx context.Context, desc *corev1.ArtifactTypeDescriptor, files []ResolvedArtifactFile) error {
	manifest := make([]FileManifestEntry, 0, len(files))
	for _, f := range files {
		manifest = append(manifest, FileManifestEntry{
			Path:      f.Path,
			SizeBytes: f.SizeBytes,
		})
	}
	if err := ValidateVersionManifest(manifest); err != nil {
		return s.mapError(ctx, err)
	}

	switch desc.TypeName {
	case TypeDocument:
		// 装载 document.md 与图片头部/内容以便校验魔数与安全规则。
		for i := range files {
			if files[i].Content == nil {
				if files[i].Path == "document.md" {
					data, err := s.readBlobAll(ctx, files[i].BlobSHA256)
					if err != nil {
						return s.mapArtifactError(ctx, err)
					}
					files[i].Content = data
				} else if strings.HasPrefix(files[i].Path, "images/") {
					head, _, _, err := s.blobs.ReadBlobSlice(ctx, files[i].BlobSHA256, 0, 16)
					if err != nil {
						return s.mapArtifactError(ctx, err)
					}
					files[i].Content = head
				}
			}
		}
		if err := ValidateDocumentFiles(files); err != nil {
			return s.mapError(ctx, err)
		}
		return nil

	case TypeWeb:
		for i := range files {
			if files[i].Path == "index.html" && files[i].Content == nil {
				data, err := s.readBlobAll(ctx, files[i].BlobSHA256)
				if err != nil {
					return s.mapArtifactError(ctx, err)
				}
				files[i].Content = data
			}
		}
		if err := ValidateWebFiles(files); err != nil {
			return s.mapError(ctx, err)
		}
		return nil

	default:
		if s.typeRegistry == nil || strings.TrimSpace(desc.ProviderPluginId) == "" {
			return s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactTypeUnavailable, fmt.Sprintf("plugin provider for artifact type %q is unavailable", desc.TypeName), nil)
		}
		previews := s.buildTypePreviewsFromResolved(ctx, files)
		res, err := s.typeRegistry.ValidatePluginArtifact(ctx, desc.ProviderPluginId, desc.TypeName, desc.FormatVersion, previews, i18n.LocaleFromContext(ctx))
		if err != nil {
			return s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactTypeUnavailable, err.Error(), map[string]string{"plugin_id": desc.ProviderPluginId})
		}
		if res != nil && !res.Valid {
			msg := "plugin artifact validation failed"
			if len(res.Issues) > 0 {
				msg = strings.Join(res.Issues, "; ")
			}
			return s.codedStatus(ctx, contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, msg, map[string]string{"plugin_id": desc.ProviderPluginId})
		}
		return nil
	}
}

func (s *Service) computeAuthoritativeDiff(
	ctx context.Context,
	art *contracts.ArtifactRecord,
	fromMeta, toMeta *contracts.ArtifactVersionRecord,
	fromFiles, toFiles []contracts.ArtifactVersionFileRecord,
) ([]*corev1.ArtifactDiffEntry, []string) {
	fileEntries, changedPaths := ComputeFileHashDiff(fromFiles, toFiles)

	// 1. 自定义插件类型优先回调 DiffPluginArtifact，缺失或报错自动回退文件级 SHA-256 Diff。
	if !IsBuiltinType(art.TypeName) && art.ProviderPluginID != "" && s.typeRegistry != nil {
		fromFmt := uint32(0)
		if fromMeta != nil {
			fromFmt = fromMeta.FormatVersion
		}
		toFmt := uint32(0)
		if toMeta != nil {
			toFmt = toMeta.FormatVersion
		}
		fromPreviews := s.buildTypePreviewsFromRecords(ctx, fromFiles)
		toPreviews := s.buildTypePreviewsFromRecords(ctx, toFiles)
		diffCtx := contracts.WithArtifactCallbackTargetID(ctx, art.ArtifactID)
		if pluginEntries, err := s.typeRegistry.DiffPluginArtifact(diffCtx, art.ProviderPluginID, art.TypeName, fromFmt, toFmt, fromPreviews, toPreviews, i18n.LocaleFromContext(ctx)); err == nil && pluginEntries != nil {
			return pluginEntries, collectChangedPathsFromEntries(pluginEntries, changedPaths)
		}
		return fileEntries, changedPaths
	}

	// 2. 内置 document 类型对 document.md 计算真实段落块级 Diff，其余图片资源保留文件级哈希 Diff。
	if art.TypeName == TypeDocument {
		var (
			fromDoc, toDoc contracts.ArtifactVersionFileRecord
			hasFrom, hasTo bool
		)
		for _, f := range fromFiles {
			if f.Path == "document.md" {
				fromDoc, hasFrom = f, true
			}
		}
		for _, f := range toFiles {
			if f.Path == "document.md" {
				toDoc, hasTo = f, true
			}
		}

		if (hasFrom || hasTo) && (!hasFrom || !hasTo || fromDoc.BlobSHA256 != toDoc.BlobSHA256) {
			var fromText, toText string
			if hasFrom {
				if raw, err := s.readBlobAll(ctx, fromDoc.BlobSHA256); err == nil {
					fromText = string(raw)
				}
			}
			if hasTo {
				if raw, err := s.readBlobAll(ctx, toDoc.BlobSHA256); err == nil {
					toText = string(raw)
				}
			}
			docEntries := ComputeDocumentDiff(fromText, toText)
			// 合并非 document.md 的文件级差异（如 images/*）。
			combined := make([]*corev1.ArtifactDiffEntry, 0, len(docEntries)+len(fileEntries))
			combined = append(combined, docEntries...)
			for _, fe := range fileEntries {
				if fe.Path != "document.md" {
					combined = append(combined, fe)
				}
			}
			return combined, changedPaths
		}
	}

	// 3. web 及其他文件级 Diff。
	return fileEntries, changedPaths
}

func (s *Service) buildConflictUpdateResponse(ctx context.Context, art *contracts.ArtifactRecord, baseVer, latestVer uint64) (*corev1.UpdateArtifactResponse, error) {
	var changedPaths []string
	if diffResp, err := s.GetArtifactDiff(ctx, &corev1.GetArtifactDiffRequest{
		ArtifactId:  art.ArtifactID,
		FromVersion: baseVer,
		ToVersion:   latestVer,
	}); err == nil && diffResp != nil {
		changedPaths = diffResp.GetChangedPaths()
	}
	return &corev1.UpdateArtifactResponse{
		Artifact:      s.buildArtifactSummary(ctx, *art),
		Conflict:      true,
		LatestVersion: latestVer,
		ChangedPaths:  changedPaths,
	}, nil
}

func (s *Service) reanchorArtifactComments(
	ctx context.Context,
	art *contracts.ArtifactRecord,
	newVersion uint64,
	files []ResolvedArtifactFile,
	nowMs int64,
) {
	threads, err := s.commentRepo.ListCommentThreads(ctx, contracts.CommentListFilter{
		TargetKind:      corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetID:        art.ArtifactID,
		IncludeResolved: true,
	})
	if err != nil || len(threads) == 0 {
		return
	}

	// 按需装载文本文件内容用于精确块/引用重锚。
	contentMap := make(map[string][]byte, len(files))
	for _, f := range files {
		if f.Content != nil {
			contentMap[f.Path] = f.Content
			continue
		}
		if isTextReanchorCandidate(f.Path, f.MimeType) && f.SizeBytes <= 4*1024*1024 {
			if raw, rErr := s.readBlobAll(ctx, f.BlobSHA256); rErr == nil {
				contentMap[f.Path] = raw
			} else {
				contentMap[f.Path] = nil
			}
		} else {
			contentMap[f.Path] = nil
		}
	}

	for _, th := range threads {
		anchor := unmarshalCommentAnchor(th.AnchorJSON)
		updatedAnchor, changed := ReanchorCommentAnchor(anchor, newVersion, contentMap)
		if !changed || updatedAnchor == nil {
			continue
		}
		encoded, mErr := marshalCommentAnchor(updatedAnchor)
		if mErr != nil {
			continue
		}
		if uErr := s.commentRepo.UpdateCommentThreadAnchor(ctx, th.ThreadID, encoded, nowMs); uErr == nil {
			th.AnchorJSON = encoded
			th.UpdatedUnixMs = nowMs
			s.publishCommentChanged(ctx, art, toProtoCommentThread(th), "reanchored", "")
		}
	}
}

func (s *Service) loadResolvedFilesForReanchor(ctx context.Context, files []contracts.ArtifactVersionFileRecord) []ResolvedArtifactFile {
	out := make([]ResolvedArtifactFile, 0, len(files))
	for _, f := range files {
		rf := ResolvedArtifactFile{
			Path:       f.Path,
			BlobSHA256: f.BlobSHA256,
			SizeBytes:  f.SizeBytes,
			MimeType:   f.MimeType,
		}
		if isTextReanchorCandidate(f.Path, f.MimeType) && f.SizeBytes <= 4*1024*1024 {
			if raw, err := s.readBlobAll(ctx, f.BlobSHA256); err == nil {
				rf.Content = raw
			}
		}
		out = append(out, rf)
	}
	return out
}

func (s *Service) collectUnreferencedBlobs(ctx context.Context, batchLimit int) (uint64, uint64) {
	var (
		purged    uint64
		reclaimed uint64
	)
	for {
		orphans, err := s.artifactRepo.ListUnreferencedBlobs(ctx, batchLimit)
		if err != nil || len(orphans) == 0 {
			break
		}
		progressed := false
		for _, b := range orphans {
			// 先原子确认无引用并移除数据库登记，避免并发新版本刚好复用该 blob 被误删物理文件。
			deletedDB := false
			if atomicDel, ok := s.artifactRepo.(unreferencedBlobDeleter); ok {
				okDel, dErr := atomicDel.DeleteUnreferencedBlobRecord(ctx, b.SHA256)
				if dErr == nil && okDel {
					deletedDB = true
				}
			} else if dErr := s.artifactRepo.DeleteBlobRecord(ctx, b.SHA256); dErr == nil {
				deletedDB = true
			}
			if !deletedDB {
				continue
			}
			progressed = true
			purged++
			if freed, fErr := s.blobs.DeleteBlob(ctx, b.SHA256); fErr == nil {
				if freed > 0 {
					reclaimed += freed
				} else {
					reclaimed += b.SizeBytes
				}
			}
		}
		if !progressed || len(orphans) < batchLimit {
			break
		}
	}
	return purged, reclaimed
}

func (s *Service) recordBlobBestEffort(ctx context.Context, shaHex string, sizeBytes uint64) {
	if recorder, ok := s.artifactRepo.(artifactBlobRecorder); ok {
		nowMs := s.now().UnixMilli()
		_ = recorder.RecordArtifactBlob(ctx, contracts.ArtifactBlobRecord{
			SHA256:             shaHex,
			SizeBytes:          sizeBytes,
			CreatedUnixMs:      nowMs,
			LastVerifiedUnixMs: nowMs,
		})
	}
}

func (s *Service) readBlobAll(ctx context.Context, shaHex string) ([]byte, error) {
	rc, _, err := s.blobs.OpenBlob(ctx, shaHex)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	limited := io.LimitReader(rc, contracts.ArtifactDiskFileMaxBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if len(data) > contracts.ArtifactDiskFileMaxBytes {
		return nil, sizeLimitError("blob exceeds 20 MiB", contracts.ArtifactDiskFileMaxBytes, len(data))
	}
	return data, nil
}

func (s *Service) buildTypePreviewsFromResolved(ctx context.Context, files []ResolvedArtifactFile) []contracts.ArtifactTypeFilePreview {
	out := make([]contracts.ArtifactTypeFilePreview, 0, len(files))
	for _, f := range files {
		var preview []byte
		if len(f.Content) > 0 && len(f.Content) <= 64*1024 {
			preview = f.Content
		} else if f.SizeBytes <= 64*1024 && f.Content == nil {
			if raw, err := s.readBlobAll(ctx, f.BlobSHA256); err == nil {
				preview = raw
			}
		}
		out = append(out, contracts.ArtifactTypeFilePreview{
			Path:          f.Path,
			BlobSHA256:    f.BlobSHA256,
			SizeBytes:     f.SizeBytes,
			MimeType:      f.MimeType,
			InlinePreview: preview,
		})
	}
	return out
}

func (s *Service) buildTypePreviewsFromRecords(ctx context.Context, files []contracts.ArtifactVersionFileRecord) []contracts.ArtifactTypeFilePreview {
	out := make([]contracts.ArtifactTypeFilePreview, 0, len(files))
	for _, f := range files {
		var preview []byte
		if f.SizeBytes <= 64*1024 {
			if raw, err := s.readBlobAll(ctx, f.BlobSHA256); err == nil {
				preview = raw
			}
		}
		out = append(out, contracts.ArtifactTypeFilePreview{
			Path:          f.Path,
			BlobSHA256:    f.BlobSHA256,
			SizeBytes:     f.SizeBytes,
			MimeType:      f.MimeType,
			InlinePreview: preview,
		})
	}
	return out
}

func (s *Service) buildArtifactSummary(ctx context.Context, r contracts.ArtifactRecord) *corev1.ArtifactSummary {
	openCnt, unsentCnt, _ := s.artifactRepo.CountArtifactComments(ctx, r.ArtifactID)
	hold, expired := s.locks.GetActive(r.ArtifactID)
	s.broadcastExpiredHolds(expired)

	return &corev1.ArtifactSummary{
		ArtifactId:         r.ArtifactID,
		DaemonId:           s.daemonID,
		ProjectId:          r.ProjectID,
		CreatorSessionId:   r.CreatorSessionID,
		LatestSessionId:    r.LatestSessionID,
		Title:              r.Title,
		TypeName:           r.TypeName,
		ProviderPluginId:   r.ProviderPluginID,
		HeadVersion:        r.HeadVersion,
		SeenVersion:        r.SeenVersion,
		LinkedMountId:      r.LinkedMountID,
		LinkedRelativePath: r.LinkedRelativePath,
		CreatedUnixMs:      r.CreatedUnixMs,
		UpdatedUnixMs:      r.UpdatedUnixMs,
		DeletedUnixMs:      r.DeletedUnixMs,
		OpenCommentCount:   openCnt,
		UnsentCommentCount: unsentCnt,
		ActiveHold:         hold,
	}
}

func (s *Service) collectArtifactSessionIDs(ctx context.Context, artifactID string, knownArt *contracts.ArtifactRecord, explicit ...string) map[string]struct{} {
	set := make(map[string]struct{}, len(explicit)+4)
	add := func(raw string) {
		if sid := strings.TrimSpace(raw); sid != "" {
			set[sid] = struct{}{}
		}
	}
	for _, sid := range explicit {
		add(sid)
	}
	artID := strings.TrimSpace(artifactID)
	if knownArt != nil {
		add(knownArt.CreatorSessionID)
		add(knownArt.LatestSessionID)
	} else if artID != "" && s.artifactRepo != nil {
		if art, err := s.artifactRepo.GetArtifact(ctx, artID, true); err == nil && art != nil {
			add(art.CreatorSessionID)
			add(art.LatestSessionID)
		}
	}
	if artID != "" {
		if lister, ok := s.artifactRepo.(artifactSessionLinksLister); ok {
			if linked, err := lister.ListArtifactLinkedSessions(ctx, artID); err == nil {
				for _, sid := range linked {
					add(sid)
				}
			}
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

func (s *Service) publishVersionChanged(summary *corev1.ArtifactSummary, action string) {
	if summary == nil {
		return
	}
	nowMs := s.now().UnixMilli()
	primarySID := strings.TrimSpace(summary.GetLatestSessionId())
	if primarySID == "" {
		primarySID = strings.TrimSpace(summary.GetCreatorSessionId())
	}
	artStub := &contracts.ArtifactRecord{
		ArtifactID:       summary.GetArtifactId(),
		CreatorSessionID: summary.GetCreatorSessionId(),
		LatestSessionID:  summary.GetLatestSessionId(),
	}
	meta := artifactEventMeta{
		projectID:  summary.GetProjectId(),
		sessionID:  primarySID,
		sessionIDs: s.collectArtifactSessionIDs(context.Background(), summary.GetArtifactId(), artStub, primarySID),
		artifactID: summary.GetArtifactId(),
	}
	s.broadcastEvent(meta, &corev1.WatchArtifactEventsResponse{
		EventSeq:        s.eventSeq.Add(1),
		TimestampUnixMs: nowMs,
		Event: &corev1.WatchArtifactEventsResponse_VersionChanged{
			VersionChanged: &corev1.ArtifactVersionChangedEvent{
				Artifact: summary,
				Action:   action,
			},
		},
	})
	if s.noticePublisher != nil {
		sid := summary.GetLatestSessionId()
		if sid == "" {
			sid = summary.GetCreatorSessionId()
		}
		s.noticePublisher(&corev1.ArtifactChangedNotice{
			ArtifactId:  summary.GetArtifactId(),
			ProjectId:   summary.GetProjectId(),
			SessionId:   sid,
			Action:      action,
			TypeName:    summary.GetTypeName(),
			Title:       summary.GetTitle(),
			HeadVersion: summary.GetHeadVersion(),
			SeenVersion: summary.GetSeenVersion(),
		})
	}
}

func (s *Service) broadcastHoldChanged(snap *holdSnapshot, held bool) {
	if snap == nil || snap.state == nil {
		return
	}
	hold := snap.state
	projID := strings.TrimSpace(snap.projectID)
	if projID == "" {
		projID = s.resolveArtifactProjectID(hold.GetArtifactId())
	}
	nowMs := s.now().UnixMilli()
	meta := artifactEventMeta{
		projectID:  projID,
		sessionID:  hold.GetSessionId(),
		sessionIDs: s.collectArtifactSessionIDs(context.Background(), hold.GetArtifactId(), nil, hold.GetSessionId()),
		artifactID: hold.GetArtifactId(),
	}
	s.broadcastEvent(meta, &corev1.WatchArtifactEventsResponse{
		EventSeq:        s.eventSeq.Add(1),
		TimestampUnixMs: nowMs,
		Event: &corev1.WatchArtifactEventsResponse_HoldChanged{
			HoldChanged: &corev1.ArtifactHoldChangedEvent{
				ArtifactId: hold.GetArtifactId(),
				Held:       held,
				Hold:       hold,
			},
		},
	})
}

func (s *Service) broadcastExpiredHolds(expired []*holdSnapshot) {
	for _, h := range expired {
		s.broadcastHoldChanged(h, false)
	}
}

func (s *Service) lockArtifactWrite(artifactID string) func() {
	artID := strings.TrimSpace(artifactID)
	s.artWriteMu.Lock()
	if s.artLocks == nil {
		s.artLocks = make(map[string]*artifactWriteLock)
	}
	entry := s.artLocks[artID]
	if entry == nil {
		entry = &artifactWriteLock{}
		s.artLocks[artID] = entry
	}
	entry.refs++
	s.artWriteMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.artWriteMu.Lock()
		entry.refs--
		if entry.refs == 0 && s.artLocks[artID] == entry {
			delete(s.artLocks, artID)
		}
		s.artWriteMu.Unlock()
	}
}

func (s *Service) rememberArtifactProject(artifactID, projectID string) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return
	}
	s.projectCacheMu.Lock()
	if s.artifactProjects == nil {
		s.artifactProjects = make(map[string]string)
	}
	if len(s.artifactProjects) > 4096 {
		s.artifactProjects = make(map[string]string)
	}
	s.artifactProjects[artID] = strings.TrimSpace(projectID)
	s.projectCacheMu.Unlock()
}

func (s *Service) forgetArtifactProject(artifactID string) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return
	}
	s.projectCacheMu.Lock()
	delete(s.artifactProjects, artID)
	s.projectCacheMu.Unlock()
}

func (s *Service) resolveArtifactProjectID(artifactID string) string {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return ""
	}
	s.projectCacheMu.RLock()
	if pid, ok := s.artifactProjects[artID]; ok {
		s.projectCacheMu.RUnlock()
		return pid
	}
	s.projectCacheMu.RUnlock()

	if s.artifactRepo == nil {
		return ""
	}
	art, err := s.artifactRepo.GetArtifact(context.Background(), artID, true)
	if err != nil || art == nil {
		return ""
	}
	pid := strings.TrimSpace(art.ProjectID)
	s.rememberArtifactProject(artID, pid)
	return pid
}

func (s *Service) publishCommentChanged(
	ctx context.Context,
	art *contracts.ArtifactRecord,
	thread *corev1.CommentThread,
	action string,
	deletedThreadID string,
) {
	if thread == nil {
		return
	}
	var artID, projectID string
	if thread.GetTargetKind() == corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT {
		artID = thread.GetTargetId()
		if art == nil && artID != "" {
			art, _ = s.artifactRepo.GetArtifact(ctx, artID, true)
		}
		if art != nil {
			projectID = art.ProjectID
		}
	}

	nowMs := s.now().UnixMilli()
	primarySID := strings.TrimSpace(thread.GetCreatorSessionId())
	if primarySID == "" {
		primarySID = strings.TrimSpace(thread.GetSentSessionId())
	}
	meta := artifactEventMeta{
		projectID:  projectID,
		sessionID:  primarySID,
		sessionIDs: s.collectArtifactSessionIDs(ctx, artID, art, thread.GetCreatorSessionId(), thread.GetSentSessionId()),
		artifactID: artID,
	}
	var threadPayload *corev1.CommentThread
	if deletedThreadID == "" {
		threadPayload = thread
	}
	s.broadcastEvent(meta, &corev1.WatchArtifactEventsResponse{
		EventSeq:        s.eventSeq.Add(1),
		TimestampUnixMs: nowMs,
		Event: &corev1.WatchArtifactEventsResponse_CommentChanged{
			CommentChanged: &corev1.CommentThreadChangedEvent{
				TargetKind:      thread.GetTargetKind(),
				TargetId:        thread.GetTargetId(),
				Action:          action,
				Thread:          threadPayload,
				DeletedThreadId: deletedThreadID,
			},
		},
	})

	if s.noticePublisher != nil && art != nil {
		sid := art.LatestSessionID
		if sid == "" {
			sid = art.CreatorSessionID
		}
		s.noticePublisher(&corev1.ArtifactChangedNotice{
			ArtifactId:  art.ArtifactID,
			ProjectId:   art.ProjectID,
			SessionId:   sid,
			Action:      "comment_changed",
			TypeName:    art.TypeName,
			Title:       art.Title,
			HeadVersion: art.HeadVersion,
			SeenVersion: art.SeenVersion,
		})
	}
}

func (s *Service) broadcastEvent(meta artifactEventMeta, ev *corev1.WatchArtifactEventsResponse) {
	s.subsMu.RLock()
	defer s.subsMu.RUnlock()

	for _, sub := range s.subs {
		if !matchesEventFilter(sub.filter, meta, ev) {
			continue
		}
		select {
		case sub.ch <- ev:
		default:
			// 非阻塞广播保护核心路径不被慢消费者阻塞。
		}
	}
}

func matchesEventFilter(filter *corev1.WatchArtifactEventsRequest, meta artifactEventMeta, ev *corev1.WatchArtifactEventsResponse) bool {
	if filter == nil {
		return true
	}
	if aid := strings.TrimSpace(filter.GetArtifactId()); aid != "" && meta.artifactID != aid {
		return false
	}
	if pid := strings.TrimSpace(filter.GetProjectId()); pid != "" && meta.projectID != pid {
		// 工作区 Markdown 文件实时评论事件无单一 projectID，不得被带 project_id 的订阅者误杀（P0-6）。
		cc := ev.GetCommentChanged()
		if cc == nil || cc.GetTargetKind() != corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE || meta.projectID != "" {
			return false
		}
	}
	if sid := strings.TrimSpace(filter.GetSessionId()); sid != "" && !meta.matchesSession(sid) {
		return false
	}
	return true
}

func (s *Service) codedStatus(ctx context.Context, sentinel error, reason contracts.ErrorReason, fallback string, meta map[string]string) error {
	return rpcerr.ToStatus(ctx, contracts.NewCodedError(sentinel, reason, fallback, meta))
}

func (s *Service) mapError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	return rpcerr.ToStatus(ctx, err)
}

func (s *Service) mapArtifactError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) {
		return rpcerr.ToStatus(ctx, err)
	}
	if errors.Is(err, contracts.ErrNotFound) {
		return s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonArtifactNotFound, err.Error(), nil)
	}
	return rpcerr.ToStatus(ctx, err)
}

func (s *Service) mapCommentError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var ce *contracts.CodedError
	if errors.As(err, &ce) {
		return rpcerr.ToStatus(ctx, err)
	}
	if errors.Is(err, contracts.ErrNotFound) {
		return s.codedStatus(ctx, contracts.ErrNotFound, contracts.ReasonCommentThreadNotFound, err.Error(), nil)
	}
	return rpcerr.ToStatus(ctx, err)
}

func (s *Service) mapWorkspaceSyncError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, contracts.ErrWorkspaceExternalDrift) || errors.Is(err, contracts.ErrPreconditionFailed) {
		return s.codedStatus(ctx, contracts.ErrPreconditionFailed, contracts.ReasonArtifactVersionConflict, err.Error(), nil)
	}
	return rpcerr.ToStatus(ctx, err)
}

// ==============================
// 私有数据转换与辅助函数
// ==============================

func buildVersionRecords(
	artID string,
	version uint64,
	typeName string,
	formatVersion uint32,
	authorSessionID string,
	note string,
	nowMs int64,
	files []ResolvedArtifactFile,
) (contracts.ArtifactVersionRecord, []contracts.ArtifactVersionFileRecord, []contracts.ArtifactBlobRecord) {
	sorted := append([]ResolvedArtifactFile(nil), files...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Path < sorted[j].Path })

	fileRecs := make([]contracts.ArtifactVersionFileRecord, 0, len(sorted))
	blobSeen := make(map[string]struct{}, len(sorted))
	blobRecs := make([]contracts.ArtifactBlobRecord, 0, len(sorted))
	var totalBytes uint64

	for _, f := range sorted {
		totalBytes += f.SizeBytes
		fileRecs = append(fileRecs, contracts.ArtifactVersionFileRecord{
			ArtifactID: artID,
			Version:    version,
			Path:       f.Path,
			BlobSHA256: f.BlobSHA256,
			SizeBytes:  f.SizeBytes,
			MimeType:   f.MimeType,
		})
		if _, dup := blobSeen[f.BlobSHA256]; !dup {
			blobSeen[f.BlobSHA256] = struct{}{}
			blobRecs = append(blobRecs, contracts.ArtifactBlobRecord{
				SHA256:             f.BlobSHA256,
				SizeBytes:          f.SizeBytes,
				CreatedUnixMs:      nowMs,
				LastVerifiedUnixMs: nowMs,
			})
		}
	}

	verRec := contracts.ArtifactVersionRecord{
		ArtifactID:      artID,
		Version:         version,
		TypeName:        typeName,
		FormatVersion:   formatVersion,
		AuthorSessionID: authorSessionID,
		Note:            note,
		FileCount:       uint32(len(fileRecs)),
		TotalBytes:      totalBytes,
		CreatedUnixMs:   nowMs,
	}
	return verRec, fileRecs, blobRecs
}

func toProtoVersionSummary(r contracts.ArtifactVersionRecord) *corev1.ArtifactVersionSummary {
	return &corev1.ArtifactVersionSummary{
		ArtifactId:      r.ArtifactID,
		Version:         r.Version,
		TypeName:        r.TypeName,
		FormatVersion:   r.FormatVersion,
		AuthorSessionId: r.AuthorSessionID,
		Note:            r.Note,
		FileCount:       r.FileCount,
		TotalBytes:      r.TotalBytes,
		CreatedUnixMs:   r.CreatedUnixMs,
	}
}

func toProtoVersionFiles(recs []contracts.ArtifactVersionFileRecord) []*corev1.ArtifactVersionFile {
	out := make([]*corev1.ArtifactVersionFile, 0, len(recs))
	for _, f := range recs {
		out = append(out, &corev1.ArtifactVersionFile{
			Path:       f.Path,
			BlobSha256: f.BlobSHA256,
			SizeBytes:  f.SizeBytes,
			MimeType:   f.MimeType,
		})
	}
	return out
}

func toProtoCommentEntry(e contracts.CommentEntryRecord) *corev1.CommentEntry {
	return &corev1.CommentEntry{
		CommentId:       e.CommentID,
		ThreadId:        e.ThreadID,
		Seq:             e.Seq,
		AuthorKind:      e.AuthorKind,
		AuthorSessionId: e.AuthorSessionID,
		Body:            e.Body,
		SentUnixMs:      e.SentUnixMs,
		CreatedUnixMs:   e.CreatedUnixMs,
	}
}

func toProtoCommentThread(r contracts.CommentThreadRecord) *corev1.CommentThread {
	entries := make([]*corev1.CommentEntry, 0, len(r.Entries))
	for _, e := range r.Entries {
		entries = append(entries, toProtoCommentEntry(e))
	}
	return &corev1.CommentThread{
		ThreadId:         r.ThreadID,
		TargetKind:       r.TargetKind,
		TargetId:         r.TargetID,
		CreatorSessionId: r.CreatorSessionID,
		Anchor:           unmarshalCommentAnchor(r.AnchorJSON),
		Status:           r.Status,
		SentSessionId:    r.SentSessionID,
		SentUnixMs:       r.SentUnixMs,
		CreatedUnixMs:    r.CreatedUnixMs,
		UpdatedUnixMs:    r.UpdatedUnixMs,
		ResolvedUnixMs:   r.ResolvedUnixMs,
		Entries:          entries,
	}
}

func marshalCommentAnchor(anchor *corev1.CommentAnchor) (string, error) {
	if anchor == nil {
		return "{}", nil
	}
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(anchor)
	if err != nil {
		return "", fmt.Errorf("marshal comment anchor: %w", err)
	}
	return string(raw), nil
}

func unmarshalCommentAnchor(raw string) *corev1.CommentAnchor {
	anchor := &corev1.CommentAnchor{}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return anchor
	}
	_ = protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal([]byte(trimmed), anchor)
	return anchor
}

// validateLinkedMarkdownPath 校验关联工作区文件路径为合法相对路径且小写扩展名为 .md 或 .markdown。
func validateLinkedMarkdownPath(raw string) (string, error) {
	cleanRel, err := ValidateRelativePath(raw)
	if err != nil {
		return "", err
	}
	ext := strings.ToLower(path.Ext(cleanRel))
	if ext != ".md" && ext != ".markdown" {
		return "", invalidPathError(cleanRel, fmt.Sprintf("linked_relative_path %q must have a .md or .markdown extension", cleanRel))
	}
	return cleanRel, nil
}

// resolveAuthorizedMountRoot 解析工作区导入的目标根目录与调整后的相对路径（P0-8）：
//   - 若指定 sourceMountID，精确匹配 MountID 或 MountAlias 返回其 ActiveTargetPath；
//   - 若未指定 sourceMountID 且存在多个授权挂载：先检查 sourceRelPath 首段是否唯一命中某授权挂载别名/ID
//     （唯一命中则取其 ActiveTargetPath 并剥离首段）；否则仅当单挂载时取唯一挂载，多挂载绝不回落 WorkspaceRoot；
//   - 仅当无授权挂载时使用 sessCtx.WorkspaceRoot。
func resolveAuthorizedMountRoot(sessCtx *contracts.ArtifactSessionContext, sourceMountID, sourceRelPath string) (string, string, error) {
	want := strings.TrimSpace(sourceMountID)
	rel := strings.TrimSpace(sourceRelPath)

	if want != "" {
		for _, m := range sessCtx.AuthorizedMounts {
			if m.MountID == want || m.MountAlias == want {
				if root := strings.TrimSpace(m.ActiveTargetPath); root != "" {
					return root, rel, nil
				}
			}
		}
		return "", "", contracts.NewCodedError(
			contracts.ErrPermissionDenied,
			contracts.ReasonPermissionDenied,
			fmt.Sprintf("mount %q is not authorized for session %q", want, sessCtx.SessionID),
			map[string]string{"mount_alias": want},
		)
	}

	if len(sessCtx.AuthorizedMounts) > 0 {
		if firstSeg, rest, hasSlash := strings.Cut(rel, "/"); hasSlash && firstSeg != "" && rest != "" {
			var matched []contracts.ArtifactMountInfo
			for _, m := range sessCtx.AuthorizedMounts {
				if strings.TrimSpace(m.ActiveTargetPath) == "" {
					continue
				}
				if m.MountAlias == firstSeg || m.MountID == firstSeg {
					matched = append(matched, m)
				}
			}
			if len(matched) == 1 {
				return strings.TrimSpace(matched[0].ActiveTargetPath), rest, nil
			}
		}
		if len(sessCtx.AuthorizedMounts) == 1 {
			if root := strings.TrimSpace(sessCtx.AuthorizedMounts[0].ActiveTargetPath); root != "" {
				return root, rel, nil
			}
		}
		return "", "", contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonArtifactInvalidPath,
			"source_mount_id is required when session has multiple authorized mounts",
			map[string]string{"relative_path": rel},
		)
	}

	if root := strings.TrimSpace(sessCtx.WorkspaceRoot); root != "" {
		return root, rel, nil
	}
	return "", "", contracts.NewCodedError(
		contracts.ErrPermissionDenied,
		contracts.ReasonPermissionDenied,
		"source_mount_id is required when session has no default workspace root",
		nil,
	)
}

func detectArtifactMimeType(relPath string, sample []byte) string {
	ext := strings.ToLower(path.Ext(relPath))
	switch ext {
	case ".md", ".markdown":
		return "text/markdown; charset=utf-8"
	case ".html", ".htm":
		return "text/html; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".js", ".mjs":
		return "application/javascript; charset=utf-8"
	case ".json":
		return "application/json; charset=utf-8"
	case ".svg":
		return "image/svg+xml"
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".gif":
		return "image/gif"
	case ".webp":
		return "image/webp"
	case ".txt":
		return "text/plain; charset=utf-8"
	}
	if mt := mime.TypeByExtension(ext); mt != "" {
		return mt
	}
	if len(sample) > 0 {
		return http.DetectContentType(sample)
	}
	return "application/octet-stream"
}

func isTextReanchorCandidate(relPath, mimeType string) bool {
	ext := strings.ToLower(path.Ext(relPath))
	switch ext {
	case ".md", ".markdown", ".html", ".htm", ".txt", ".json", ".css", ".js", ".svg", ".xml":
		return true
	}
	return strings.HasPrefix(strings.ToLower(mimeType), "text/")
}

func findResolvedFileContent(files []ResolvedArtifactFile, targetPath string) ([]byte, bool) {
	for _, f := range files {
		if f.Path == targetPath {
			return f.Content, true
		}
	}
	return nil, false
}

func collectChangedPathsFromEntries(entries []*corev1.ArtifactDiffEntry, fallback []string) []string {
	if len(entries) == 0 {
		return fallback
	}
	seen := make(map[string]struct{}, len(entries))
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if e == nil || strings.TrimSpace(e.Path) == "" {
			continue
		}
		if _, dup := seen[e.Path]; dup {
			continue
		}
		seen[e.Path] = struct{}{}
		out = append(out, e.Path)
	}
	sort.Strings(out)
	return out
}

func isReservedArtifactTypeName(typeName string) bool {
	lower := strings.ToLower(strings.TrimSpace(typeName))
	for _, prefix := range []string{"verdor-", "core-", "builtin-", "system-"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}
