package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// ==============================
// 测试夹具（假时钟、插件类型桩与会话上下文桩）
// ==============================

type fakeClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{cur: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cur = c.cur.Add(d)
}

type stubTypeRegistry struct {
	types      []*corev1.ArtifactTypeDescriptor
	guidance   map[string]*corev1.GetArtifactTypeGuidanceResponse
	validateFn func(pluginID, typeName string, files []contracts.ArtifactTypeFilePreview) (*contracts.ArtifactTypeValidationResult, error)
	diffFn     func(pluginID, typeName string, fromFiles, toFiles []contracts.ArtifactTypeFilePreview) ([]*corev1.ArtifactDiffEntry, error)
}

func (r *stubTypeRegistry) ListPluginArtifactTypes(_ context.Context, _ string) []*corev1.ArtifactTypeDescriptor {
	return r.types
}

func (r *stubTypeRegistry) GetPluginArtifactTypeGuidance(_ context.Context, typeName, _, _, _ string) (*corev1.GetArtifactTypeGuidanceResponse, error) {
	if g, ok := r.guidance[typeName]; ok {
		return g, nil
	}
	return nil, contracts.ErrNotFound
}

func (r *stubTypeRegistry) ValidatePluginArtifact(_ context.Context, pluginID, typeName string, _ uint32, files []contracts.ArtifactTypeFilePreview, _ string) (*contracts.ArtifactTypeValidationResult, error) {
	if r.validateFn != nil {
		return r.validateFn(pluginID, typeName, files)
	}
	return &contracts.ArtifactTypeValidationResult{Valid: true}, nil
}

func (r *stubTypeRegistry) DiffPluginArtifact(_ context.Context, pluginID, typeName string, _, _ uint32, fromFiles, toFiles []contracts.ArtifactTypeFilePreview, _ string) ([]*corev1.ArtifactDiffEntry, error) {
	if r.diffFn != nil {
		return r.diffFn(pluginID, typeName, fromFiles, toFiles)
	}
	return nil, errors.New("plugin diff unavailable")
}

func (r *stubTypeRegistry) MigratePluginArtifact(_ context.Context, _, _ string, _, _ uint32, _ []contracts.ArtifactTypeFilePreview, _ string) (bool, uint32, []*corev1.ArtifactFileInput, error) {
	return false, 0, nil, nil
}

func (r *stubTypeRegistry) ExportPluginArtifact(_ context.Context, _, _ string, _ uint64, _ string, _ uint32, _ string, _ []contracts.ArtifactTypeFilePreview, _ string) (*contracts.ArtifactTypeExportResult, error) {
	return nil, contracts.ErrUnsupported
}

type stubSessionResolver struct {
	contexts map[string]*contracts.ArtifactSessionContext
}

func (r *stubSessionResolver) ResolveArtifactSessionContext(_ context.Context, sessionID string) (*contracts.ArtifactSessionContext, error) {
	if sc, ok := r.contexts[sessionID]; ok {
		return sc, nil
	}
	return nil, contracts.ErrNotFound
}

func newTestArtifactService(t *testing.T, opts ...func(*Config)) (*Service, *storage.SQLiteStore, *fakeClock, string) {
	t.Helper()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "database.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	artifactsDir := filepath.Join(tmp, "artifacts")
	clk := newFakeClock(time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC))
	cfg := Config{
		DaemonID:     "daemon_test_1",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: artifactsDir,
		Clock:        clk.Now,
	}
	for _, fn := range opts {
		fn(&cfg)
	}
	svc, err := NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc, store, clk, artifactsDir
}

func assertErrorReason(t *testing.T, err error, want contracts.ErrorReason) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with reason %q, got nil", want)
	}
	got, _ := rpcerr.ExtractErrorReason(err)
	if got != want {
		t.Fatalf("expected error reason %q, got %q (err=%v)", want, got, err)
	}
}

// ==============================
// 1. ULID 生成器与路径体量红线单测
// ==============================

func TestIDGeneratorFormatAndMonotonicity(t *testing.T) {
	gen := &monotonicULIDGenerator{}
	fixed := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

	prev := ""
	for i := 0; i < 64; i++ {
		id := gen.Next(fixed)
		if len(id) != 26 {
			t.Fatalf("expected 26-char ULID, got %q (len=%d)", id, len(id))
		}
		if prev != "" && id <= prev {
			t.Fatalf("expected strictly monotonic ULID in same ms: prev=%q cur=%q", prev, id)
		}
		prev = id
	}

	for _, tc := range []struct {
		id     string
		prefix string
	}{
		{NewArtifactID(), "art_"},
		{NewThreadID(), "thr_"},
		{NewCommentID(), "cmt_"},
		{NewUploadID(), "upl_"},
	} {
		if !strings.HasPrefix(tc.id, tc.prefix) || len(tc.id) != len(tc.prefix)+26 {
			t.Fatalf("unexpected prefixed ID %q for prefix %q", tc.id, tc.prefix)
		}
	}
}

func TestPathGuardSecurityAndLimits(t *testing.T) {
	badPaths := []string{
		"",
		"/etc/passwd",
		"docs/",
		"docs//a.md",
		"./document.md",
		"../secret.md",
		"docs/../secret.md",
		`docs\a.md`,
		"a:b.md",
		"a*b.md",
		"a?b.md",
		`a"b.md`,
		"a<b.md",
		"a>b.md",
		"a|b.md",
		"docs/bad\x00.md",
		"docs/bad\n.md",
		"docs/trailing.",
		"docs/trailing ",
		"_verdor/meta.json",
		"sub/_VERDOR_internal.md",
		strings.Repeat("a", contracts.ArtifactMaxPathChars+1),
		string([]byte{0xFF, 0xFE}),
	}
	for _, p := range badPaths {
		if _, err := ValidateRelativePath(p); err == nil {
			t.Errorf("expected ValidateRelativePath(%q) to fail", p)
		} else {
			assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)
		}
	}

	// NFC 与大小写重名冲突检测（含拉丁 NFD/NFC、ASCII 大小写与韩文 Hangul NFD/NFC）。
	if err := ValidateVersionManifest([]FileManifestEntry{
		{Path: "caf\u00e9.md", SizeBytes: 10},
		{Path: "cafe\u0301.md", SizeBytes: 10},
	}); err == nil {
		t.Fatalf("expected NFC conflict between café.md and cafe\\u0301.md")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)
	}

	if err := ValidateVersionManifest([]FileManifestEntry{
		{Path: "Docs/Readme.md", SizeBytes: 10},
		{Path: "docs/readme.md", SizeBytes: 10},
	}); err == nil {
		t.Fatalf("expected case-fold conflict")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)
	}

	// 韩文 Hangul Jamo NFD ("\u1112\u1161\u11ab.md") vs NFC ("한.md" = \uD55C)。
	if err := ValidateVersionManifest([]FileManifestEntry{
		{Path: "\uD55C.md", SizeBytes: 10},
		{Path: "\u1112\u1161\u11AB.md", SizeBytes: 10},
	}); err == nil {
		t.Fatalf("expected Hangul NFC conflict")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)
	}

	// 文件与目录前缀冲突。
	if err := ValidateVersionManifest([]FileManifestEntry{
		{Path: "docs", SizeBytes: 10},
		{Path: "docs/a.md", SizeBytes: 10},
	}); err == nil {
		t.Fatalf("expected file/dir prefix conflict")
	}

	// 体量红线：单文件 > 20 MiB、总计 > 64 MiB、文件数 > 256。
	if err := ValidateVersionManifest([]FileManifestEntry{
		{Path: "big.bin", SizeBytes: contracts.ArtifactDiskFileMaxBytes + 1},
	}); err == nil {
		t.Fatalf("expected single file > 20 MiB error")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactSizeLimitExceeded)
	}

	if err := ValidateVersionManifest([]FileManifestEntry{
		{Path: "a.bin", SizeBytes: 20 * 1024 * 1024},
		{Path: "b.bin", SizeBytes: 20 * 1024 * 1024},
		{Path: "c.bin", SizeBytes: 20 * 1024 * 1024},
		{Path: "d.bin", SizeBytes: 5 * 1024 * 1024},
	}); err == nil {
		t.Fatalf("expected total size > 64 MiB error")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactSizeLimitExceeded)
	}

	tooMany := make([]FileManifestEntry, contracts.ArtifactVersionMaxFiles+1)
	for i := range tooMany {
		tooMany[i] = FileManifestEntry{Path: fmt.Sprintf("f%03d.txt", i), SizeBytes: 1}
	}
	if err := ValidateVersionManifest(tooMany); err == nil {
		t.Fatalf("expected > 256 files error")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactSizeLimitExceeded)
	}
}

// ==============================
// 2. CAS 权限、去重、符号链接拒止与 1 MiB 切片限流
// ==============================

func TestCASStorePermissionsDedupSymlinkRejectAndSliceLimit(t *testing.T) {
	ctx := context.Background()
	artDir := filepath.Join(t.TempDir(), "artifacts")
	cas, err := NewCASStore(artDir)
	if err != nil {
		t.Fatalf("NewCASStore: %v", err)
	}

	payload := bytes.Repeat([]byte("verdor-cas-block-"), 1024)
	sha1, sz1, err := cas.PutBytes(ctx, payload)
	if err != nil {
		t.Fatalf("PutBytes 1: %v", err)
	}
	sha2, sz2, err := cas.PutBytes(ctx, payload)
	if err != nil || sha1 != sha2 || sz1 != sz2 || sz1 != uint64(len(payload)) {
		t.Fatalf("CAS dedup mismatch: (%s,%d) vs (%s,%d) err=%v", sha1, sz1, sha2, sz2, err)
	}

	blobPath := filepath.Join(artDir, "blobs", sha1[:2], sha1)
	if runtime.GOOS != "windows" {
		dirInfo, err := os.Stat(filepath.Join(artDir, "blobs", sha1[:2]))
		if err != nil || dirInfo.Mode().Perm() != 0o700 {
			t.Fatalf("expected shard dir perm 0700, got %o err=%v", dirInfo.Mode().Perm(), err)
		}
		fileInfo, err := os.Stat(blobPath)
		if err != nil || fileInfo.Mode().Perm() != 0o600 {
			t.Fatalf("expected blob file perm 0600, got %o err=%v", fileInfo.Mode().Perm(), err)
		}
	}

	// ReadBlobSlice 严控单块 <= 1 MiB。
	if _, _, _, err := cas.ReadBlobSlice(ctx, sha1, 0, contracts.ArtifactMaxUploadChunkBytes+1); err == nil {
		t.Fatalf("expected ReadBlobSlice > 1 MiB to fail")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactSizeLimitExceeded)
	}

	// 分块拼接校验。
	var rebuilt []byte
	var off uint64
	for {
		chunk, total, eof, err := cas.ReadBlobSlice(ctx, sha1, off, 4096)
		if err != nil {
			t.Fatalf("ReadBlobSlice@%d: %v", off, err)
		}
		if total != uint64(len(payload)) {
			t.Fatalf("unexpected total=%d", total)
		}
		rebuilt = append(rebuilt, chunk...)
		off += uint64(len(chunk))
		if eof {
			break
		}
	}
	if !bytes.Equal(rebuilt, payload) {
		t.Fatalf("rebuilt CAS payload mismatch")
	}

	// 符号链接攻击拦截：将物理对象替换为指向外部敏感文件的 symlink，读取与删除一律拒绝。
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	if err := os.Remove(blobPath); err != nil {
		t.Fatalf("remove real blob: %v", err)
	}
	if err := os.Symlink(outside, blobPath); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	if _, _, err := cas.HasBlob(ctx, sha1); err == nil {
		t.Fatalf("HasBlob must reject symlinked blob")
	}
	if _, _, err := cas.OpenBlob(ctx, sha1); err == nil {
		t.Fatalf("OpenBlob must reject symlinked blob")
	}
	if _, err := cas.DeleteBlob(ctx, sha1); err == nil {
		t.Fatalf("DeleteBlob must reject symlinked blob")
	}
}

// ==============================
// 3. 幂等分片上传状态机、校验和失配与 TTL 回收
// ==============================

func TestUploadArtifactBlobChunkIdempotencyChecksumAbortAndTTL(t *testing.T) {
	ctx := context.Background()
	svc, store, clk, artDir := newTestArtifactService(t, func(c *Config) {
		c.UploadTTL = 10 * time.Minute
	})

	data := bytes.Repeat([]byte("chunk-data-0123456789"), 2000)
	sumBytes := sha256.Sum256(data)
	wantSHA := hex.EncodeToString(sumBytes[:])
	part1 := data[:len(data)/2]
	part2 := data[len(data)/2:]

	// 首片分配 upload_id。
	r1, err := svc.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{
		Offset:         0,
		Chunk:          part1,
		TotalBytes:     uint64(len(data)),
		ExpectedSha256: wantSHA,
	})
	if err != nil || r1.GetUploadId() == "" || r1.GetFinalized() || r1.GetReceivedBytes() != uint64(len(part1)) {
		t.Fatalf("chunk 1 failed: resp=%+v err=%v", r1, err)
	}

	// 同偏移完全一致重放必须幂等放行。
	r1Dup, err := svc.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{
		UploadId: r1.GetUploadId(),
		Offset:   0,
		Chunk:    part1,
	})
	if err != nil || r1Dup.GetReceivedBytes() != uint64(len(part1)) {
		t.Fatalf("idempotent replay failed: resp=%+v err=%v", r1Dup, err)
	}

	// 末片落盘 CAS 并同步登记 artifact_blobs。
	r2, err := svc.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{
		UploadId: r1.GetUploadId(),
		Offset:   uint64(len(part1)),
		Chunk:    part2,
		IsFinal:  true,
	})
	if err != nil || !r2.GetFinalized() || r2.GetBlobSha256() != wantSHA || r2.GetSizeBytes() != uint64(len(data)) {
		t.Fatalf("final chunk failed: resp=%+v err=%v", r2, err)
	}
	// 验证已登记至 SQLite artifact_blobs（尚未被版本引用，因此在 ListUnreferencedBlobs 可见）。
	blobs, err := store.ListUnreferencedBlobs(ctx, 10)
	if err != nil || len(blobs) != 1 || blobs[0].SHA256 != wantSHA {
		t.Fatalf("expected uploaded blob recorded in artifact_blobs, got %+v err=%v", blobs, err)
	}

	// 错误校验和必须拒绝并清理临时文件。
	_, err = svc.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{
		Offset:         0,
		Chunk:          []byte("corrupted"),
		ExpectedSha256: strings.Repeat("f", 64),
		IsFinal:        true,
	})
	assertErrorReason(t, err, contracts.ReasonArtifactBlobChecksumMismatch)

	// 单块 > 1 MiB 立即拒止。
	_, err = svc.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{
		Offset: 0,
		Chunk:  make([]byte, contracts.ArtifactMaxUploadChunkBytes+1),
	})
	assertErrorReason(t, err, contracts.ReasonArtifactSizeLimitExceeded)

	// Abort 与过期 TTL 清理。
	rAbort, err := svc.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{Offset: 0, Chunk: []byte("abc")})
	if err != nil {
		t.Fatalf("start abort upload: %v", err)
	}
	abResp, err := svc.AbortArtifactBlobUpload(ctx, &corev1.AbortArtifactBlobUploadRequest{UploadId: rAbort.GetUploadId()})
	if err != nil || !abResp.GetAborted() {
		t.Fatalf("AbortArtifactBlobUpload failed: %+v err=%v", abResp, err)
	}

	rExpire, err := svc.UploadArtifactBlobChunk(ctx, &corev1.UploadArtifactBlobChunkRequest{Offset: 0, Chunk: []byte("stale")})
	if err != nil {
		t.Fatalf("start stale upload: %v", err)
	}
	tmpStale := filepath.Join(artDir, "tmp", ".upl-"+rExpire.GetUploadId())
	if _, err := os.Stat(tmpStale); err != nil {
		t.Fatalf("expected stale tmp file to exist: %v", err)
	}
	clk.Advance(11 * time.Minute)
	if purged := svc.uploads.PurgeExpired(); purged == 0 {
		t.Fatalf("expected expired upload purged")
	}
	if _, err := os.Stat(tmpStale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected stale tmp file removed after TTL, got err=%v", err)
	}
}

// ==============================
// 4. 内置 document / web 安全校验与渐进披露
// ==============================

func TestBuiltinTypesSafetyValidationAndGuidance(t *testing.T) {
	ctx := context.Background()
	svc, _, _, _ := newTestArtifactService(t)

	// 合法 PNG 魔数 + 代码块内允许示例 script 与 https 链接。
	validPNG := append(append([]byte{}, pngMagic...), []byte{0, 0, 0, 13}...)
	docMD := "# 架构说明\n\n示例代码允许包含危险演示：\n```html\n<script>alert(1)</script>\n![demo](https://example.com/demo.png)\n```\n\n本地安全图：![架构图](images/arch.png)\n"
	created, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId: "proj_1",
		SessionId: "sess_1",
		Title:     "设计说明",
		TypeName:  TypeDocument,
		Files: []*corev1.ArtifactFileInput{
			{Path: "document.md", InlineContent: []byte(docMD)},
			{Path: "images/arch.png", InlineContent: validPNG},
		},
	})
	if err != nil || created.GetArtifact().GetHeadVersion() != 1 {
		t.Fatalf("CreateArtifact valid document failed: %+v err=%v", created, err)
	}

	// 拒绝外链图片、裸 <script>、javascript: 与魔数不匹配的假 PNG。
	badDocs := []struct {
		name  string
		files []*corev1.ArtifactFileInput
	}{
		{
			name: "external_md_image",
			files: []*corev1.ArtifactFileInput{
				{Path: "document.md", InlineContent: []byte("# hi\n![evil](https://attacker.test/x.png)")},
			},
		},
		{
			name: "raw_script",
			files: []*corev1.ArtifactFileInput{
				{Path: "document.md", InlineContent: []byte("# hi\n<script>fetch('x')</script>")},
			},
		},
		{
			name: "javascript_uri",
			files: []*corev1.ArtifactFileInput{
				{Path: "document.md", InlineContent: []byte("[click](javascript:alert(1))")},
			},
		},
		{
			name: "fake_png_magic",
			files: []*corev1.ArtifactFileInput{
				{Path: "document.md", InlineContent: []byte("# ok")},
				{Path: "images/fake.png", InlineContent: []byte("not-a-png-header")},
			},
		},
		{
			name: "disallowed_extra_file",
			files: []*corev1.ArtifactFileInput{
				{Path: "document.md", InlineContent: []byte("# ok")},
				{Path: "app.js", InlineContent: []byte("console.log(1)")},
			},
		},
	}
	for _, tc := range badDocs {
		if _, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
			Title:    tc.name,
			TypeName: TypeDocument,
			Files:    tc.files,
		}); err == nil {
			t.Errorf("document case %q should have been rejected", tc.name)
		}
	}

	// web 必须包含合法 UTF-8 index.html。
	if _, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		Title:    "缺入口网页",
		TypeName: TypeWeb,
		Files:    []*corev1.ArtifactFileInput{{Path: "main.js", InlineContent: []byte("1+1")}},
	}); err == nil {
		t.Fatalf("web artifact missing index.html must fail")
	}
	if _, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		Title:    "非法编码网页",
		TypeName: TypeWeb,
		Files:    []*corev1.ArtifactFileInput{{Path: "index.html", InlineContent: []byte{0xFF, 0xFE, 0x00}}},
	}); err == nil {
		t.Fatalf("web artifact with invalid UTF-8 index.html must fail")
	}

	// 渐进披露目录与写作规范。
	typesResp, err := svc.ListArtifactTypes(ctx, &corev1.ListArtifactTypesRequest{})
	if err != nil || len(typesResp.GetTypes()) != 2 {
		t.Fatalf("expected 2 builtin types, got %+v err=%v", typesResp, err)
	}
	guide, err := svc.GetArtifactTypeGuidance(ctx, &corev1.GetArtifactTypeGuidanceRequest{
		TypeName:      TypeDocument,
		ReferenceName: "media-safety",
	})
	if err != nil || guide.GetGuidanceMarkdown() == "" || guide.GetReferenceMarkdown() == "" {
		t.Fatalf("unexpected builtin guidance: %+v err=%v", guide, err)
	}
	_, err = svc.GetArtifactTypeGuidance(ctx, &corev1.GetArtifactTypeGuidanceRequest{TypeName: "unknown-type"})
	assertErrorReason(t, err, contracts.ReasonArtifactTypeUnavailable)
}

// ==============================
// 5. 不可伪造真实内容 Diff、LRU 缓存与插件回退
// ==============================

func TestAuthoritativeDiffLRUCacheAndPluginFallback(t *testing.T) {
	ctx := context.Background()
	pluginDiffCalls := 0
	failPluginDiff := false

	reg := &stubTypeRegistry{
		types: []*corev1.ArtifactTypeDescriptor{
			{
				TypeName:         "diagram",
				DisplayName:      "流程图",
				FormatVersion:    1,
				EntryFile:        "diagram.mmd",
				ProviderPluginId: "demo-diagram",
				ViewerKind:       "sdui",
				Available:        true,
			},
		},
		diffFn: func(_, _ string, _, _ []contracts.ArtifactTypeFilePreview) ([]*corev1.ArtifactDiffEntry, error) {
			pluginDiffCalls++
			if failPluginDiff {
				return nil, errors.New("plugin crashed")
			}
			return []*corev1.ArtifactDiffEntry{
				{
					Path:          "diagram.mmd",
					ChangeKind:    corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_MODIFIED,
					SectionLabel:  "nodes",
					BeforeExcerpt: "A --> B",
					AfterExcerpt:  "A --> C",
				},
			}, nil
		},
	}

	svc, _, _, _ := newTestArtifactService(t, func(c *Config) {
		c.TypeRegistry = reg
		c.DiffCacheCapacity = 2
	})

	// 1. document 块级真实 Diff。
	v1Doc := "# 背景\n\n旧第一段内容。\n\n## 目标\n\n保留段落。\n\n将被删除的段落。\n"
	v2Doc := "# 背景\n\n新第一段内容（已修改）。\n\n## 目标\n\n保留段落。\n\n新增结尾段落。\n"

	created, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		Title:    "需求规格",
		TypeName: TypeDocument,
		Files:    []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte(v1Doc)}},
	})
	if err != nil {
		t.Fatalf("create doc: %v", err)
	}
	artID := created.GetArtifact().GetArtifactId()

	if _, err := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:      artID,
		BaseVersion:     1,
		ReplaceAllFiles: true,
		Files:           []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte(v2Doc)}},
	}); err != nil {
		t.Fatalf("update doc v2: %v", err)
	}

	diffResp, err := svc.GetArtifactDiff(ctx, &corev1.GetArtifactDiffRequest{
		ArtifactId:  artID,
		FromVersion: 1,
		ToVersion:   2,
	})
	if err != nil || len(diffResp.GetEntries()) < 2 {
		t.Fatalf("expected structured markdown diff entries, got %+v err=%v", diffResp, err)
	}
	var hasModified bool
	for _, e := range diffResp.GetEntries() {
		if e.GetChangeKind() == corev1.ArtifactDiffChangeKind_ARTIFACT_DIFF_CHANGE_KIND_MODIFIED &&
			e.GetSectionLabel() == "背景" &&
			strings.Contains(e.GetAfterExcerpt(), "新第一段内容") {
			hasModified = true
		}
	}
	if !hasModified {
		t.Fatalf("expected MODIFIED block entry under section '背景', got %+v", diffResp.GetEntries())
	}

	// 2. 自定义插件类型优先回调插件 Diff，命中 LRU 缓存时不再重复调插件；插件崩溃时退回文件级 hash Diff。
	diag, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		Title:    "架构图",
		TypeName: "diagram",
		Files:    []*corev1.ArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("graph LR; A-->B")}},
	})
	if err != nil {
		t.Fatalf("create diagram: %v", err)
	}
	if _, err := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:      diag.GetArtifact().GetArtifactId(),
		BaseVersion:     1,
		ReplaceAllFiles: true,
		Files:           []*corev1.ArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("graph LR; A-->C")}},
	}); err != nil {
		t.Fatalf("update diagram v2: %v", err)
	}

	d1, err := svc.GetArtifactDiff(ctx, &corev1.GetArtifactDiffRequest{ArtifactId: diag.GetArtifact().GetArtifactId(), FromVersion: 1, ToVersion: 2})
	if err != nil || pluginDiffCalls != 1 || d1.GetEntries()[0].GetSectionLabel() != "nodes" {
		t.Fatalf("expected plugin diff on first call, calls=%d resp=%+v err=%v", pluginDiffCalls, d1, err)
	}
	// 第二次请求命中 LRU 缓存，不再次回调插件。
	if _, err := svc.GetArtifactDiff(ctx, &corev1.GetArtifactDiffRequest{ArtifactId: diag.GetArtifact().GetArtifactId(), FromVersion: 1, ToVersion: 2}); err != nil || pluginDiffCalls != 1 {
		t.Fatalf("expected LRU cache hit without re-invoking plugin, calls=%d err=%v", pluginDiffCalls, err)
	}

	// 再更新到 v3 并让插件 Diff 报错，验证平滑退回文件级 SHA-256 Diff。
	failPluginDiff = true
	if _, err := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:      diag.GetArtifact().GetArtifactId(),
		BaseVersion:     2,
		ReplaceAllFiles: true,
		Files:           []*corev1.ArtifactFileInput{{Path: "diagram.mmd", InlineContent: []byte("graph LR; A-->D")}},
	}); err != nil {
		t.Fatalf("update diagram v3: %v", err)
	}
	dFallback, err := svc.GetArtifactDiff(ctx, &corev1.GetArtifactDiffRequest{ArtifactId: diag.GetArtifact().GetArtifactId(), FromVersion: 2, ToVersion: 3})
	if err != nil || len(dFallback.GetEntries()) != 1 || dFallback.GetEntries()[0].GetFromSha256() == "" || dFallback.GetEntries()[0].GetToSha256() == "" {
		t.Fatalf("expected fallback file hash diff on plugin failure, got %+v err=%v", dFallback, err)
	}
}

// ==============================
// 6. Turn 占用锁（拒直编/不拒评论/5分钟 TTL 过期）、乐观锁、edits 与重锚
// ==============================

func TestTurnHoldLockTTLReanchorEditsConflictAndWritingThrottle(t *testing.T) {
	ctx := context.Background()
	var (
		mu      sync.Mutex
		notices []*corev1.ArtifactChangedNotice
	)
	var syncedContent []byte
	failSyncConflict := false

	svc, _, clk, _ := newTestArtifactService(t, func(c *Config) {
		c.NoticePublisher = func(n *corev1.ArtifactChangedNotice) {
			mu.Lock()
			notices = append(notices, n)
			mu.Unlock()
		}
		c.WorkspaceSyncer = func(_ context.Context, _, _, _, _, _ string, content []byte) (string, error) {
			if failSyncConflict {
				return "", contracts.ErrWorkspaceExternalDrift
			}
			syncedContent = append([]byte(nil), content...)
			return "synced_sha", nil
		}
	})

	eventsCh, unsub := svc.SubscribeArtifactEvents(&corev1.WatchArtifactEventsRequest{})
	defer unsub()

	para1 := "核心设计段落：采用内容寻址不可变版本库。"
	para2 := "补充说明段落：包含关键引用片段 ALPHA-99。"
	para3 := "待删除段落：将在后续版本移除。"
	v1MD := "# 总览\n\n" + para1 + "\n\n" + para2 + "\n\n" + para3 + "\n"

	created, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		ProjectId:          "proj_1",
		SessionId:          "sess_agent",
		Title:              "产品文档",
		TypeName:           TypeDocument,
		LinkedMountId:      "mount_1",
		LinkedRelativePath: "docs/product.md",
		Files:              []*corev1.ArtifactFileInput{{Path: "document.md", InlineContent: []byte(v1MD)}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact: %v", err)
	}
	artID := created.GetArtifact().GetArtifactId()
	if !bytes.Equal(syncedContent, []byte(v1MD)) {
		t.Fatalf("expected linked workspace file synced on create")
	}

	// 建立 3 条评论分别测试：1) block_text_hash 重锚；2) quote_text 重锚；3) 段落被删置 missing=true 不丢弃。
	thHash, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         artID,
		CreatorSessionId: "sess_agent",
		Anchor: &corev1.CommentAnchor{
			Path:          "document.md",
			Version:       1,
			BlockIndex:    1,
			BlockTextHash: ComputeBlockTextHash(para1),
			QuoteText:     para1,
		},
		Body: "按 hash 跟踪移动的段落",
	})
	if err != nil {
		t.Fatalf("create thHash: %v", err)
	}
	thQuote, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         artID,
		CreatorSessionId: "sess_agent",
		Anchor: &corev1.CommentAnchor{
			Path:          "document.md",
			Version:       1,
			BlockIndex:    2,
			BlockTextHash: ComputeBlockTextHash(para2),
			QuoteText:     "ALPHA-99",
		},
		Body: "按 quote_text 回退重锚",
	})
	if err != nil {
		t.Fatalf("create thQuote: %v", err)
	}
	thMissing, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         artID,
		CreatorSessionId: "sess_agent",
		Anchor: &corev1.CommentAnchor{
			Path:          "document.md",
			Version:       1,
			BlockIndex:    3,
			BlockTextHash: ComputeBlockTextHash(para3),
			QuoteText:     "待删除段落",
		},
		Body: "段落删除后必须保留且标 missing",
	})
	if err != nil {
		t.Fatalf("create thMissing: %v", err)
	}

	// 1. 挂 Turn 锁：拒用户直编（session_id=""）与其他会话写入，但阅读与评论完全放行！
	svc.AcquireTurnLock(artID, "sess_agent", "turn_1", []string{"section:1"})

	_, err = svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 1,
		SessionId:   "", // 用户直编
		Edits:       []*corev1.ArtifactTextEdit{{Path: "document.md", OldText: "总览", NewText: "改写"}},
	})
	assertErrorReason(t, err, contracts.ReasonArtifactHeldByTurn)

	// 锁期间阅读与新增评论必须成功。
	if _, err := svc.GetArtifact(ctx, &corev1.GetArtifactRequest{ArtifactId: artID}); err != nil {
		t.Fatalf("GetArtifact must not be blocked by turn hold: %v", err)
	}
	if _, err := svc.CreateCommentThread(ctx, &corev1.CreateCommentThreadRequest{
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:         artID,
		CreatorSessionId: "sess_agent",
		Body:             "锁期间仍可自由评论",
	}); err != nil {
		t.Fatalf("CreateCommentThread must not be blocked by turn hold: %v", err)
	}

	// 2. 持锁会话自身 via edits 更新 v2：前置新增段落、微调 para2 保留 ALPHA-99、删掉 para3。
	upd, err := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 1,
		SessionId:   "sess_agent",
		Edits: []*corev1.ArtifactTextEdit{
			{Path: "document.md", OldText: "# 总览\n\n", NewText: "# 总览\n\n新增前置引言段落。\n\n"},
			{Path: "document.md", OldText: para2, NewText: "改写后的说明：仍保留关键引用片段 ALPHA-99 以便重锚。"},
			{Path: "document.md", OldText: "\n\n" + para3, NewText: ""},
		},
	})
	if err != nil || upd.GetConflict() || upd.GetArtifact().GetHeadVersion() != 2 {
		t.Fatalf("agent update with edits failed: resp=%+v err=%v", upd, err)
	}

	// 验证三条评论的重锚结果。
	threadsResp, err := svc.ListCommentThreads(ctx, &corev1.ListCommentThreadsRequest{
		TargetKind:      corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetId:        artID,
		IncludeResolved: true,
	})
	if err != nil {
		t.Fatalf("ListCommentThreads: %v", err)
	}
	byID := map[string]*corev1.CommentThread{}
	for _, th := range threadsResp.GetThreads() {
		byID[th.GetThreadId()] = th
	}
	if got := byID[thHash.GetThread().GetThreadId()].GetAnchor(); got.GetMissing() || got.GetBlockIndex() != 2 || got.GetVersion() != 2 {
		t.Fatalf("expected thHash reanchored to block 2 v2, got %+v", got)
	}
	if got := byID[thQuote.GetThread().GetThreadId()].GetAnchor(); got.GetMissing() || got.GetBlockIndex() != 3 || got.GetVersion() != 2 {
		t.Fatalf("expected thQuote reanchored to block 3 v2, got %+v", got)
	}
	if got := byID[thMissing.GetThread().GetThreadId()].GetAnchor(); !got.GetMissing() || got.GetVersion() != 2 {
		t.Fatalf("expected thMissing preserved with missing=true, got %+v", got)
	}

	// 3. 假时钟推进 5 分钟无心跳 -> Turn 锁惰性自动过期，用户直编恢复放行！
	clk.Advance(DefaultHoldTTL + time.Second)
	// 先故意用过期 base_version=1 触发乐观锁冲突并校验 changed_paths。
	conflictResp, err := svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 1,
		SessionId:   "",
		Edits:       []*corev1.ArtifactTextEdit{{Path: "document.md", OldText: "总览", NewText: "新总览"}},
	})
	if err != nil || !conflictResp.GetConflict() || conflictResp.GetLatestVersion() != 2 || len(conflictResp.GetChangedPaths()) != 1 || conflictResp.GetChangedPaths()[0] != "document.md" {
		t.Fatalf("expected optimistic conflict with changed_paths=[document.md], got resp=%+v err=%v", conflictResp, err)
	}

	// 外部工作区漂移冲突保护。
	failSyncConflict = true
	_, err = svc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:           artID,
		BaseVersion:          2,
		SessionId:            "",
		LinkedExpectedSha256: "stale_sha",
		Edits:                []*corev1.ArtifactTextEdit{{Path: "document.md", OldText: "总览", NewText: "用户修改"}},
	})
	assertErrorReason(t, err, contracts.ReasonArtifactVersionConflict)
	failSyncConflict = false

	// 4. RestoreArtifactVersion：base_version 冲突返回 ReasonArtifactVersionConflict，正确恢复生成 v3。
	_, err = svc.RestoreArtifactVersion(ctx, &corev1.RestoreArtifactVersionRequest{
		ArtifactId:    artID,
		TargetVersion: 1,
		BaseVersion:   1,
	})
	assertErrorReason(t, err, contracts.ReasonArtifactVersionConflict)

	restored, err := svc.RestoreArtifactVersion(ctx, &corev1.RestoreArtifactVersionRequest{
		ArtifactId:    artID,
		TargetVersion: 1,
		BaseVersion:   2,
	})
	if err != nil || restored.GetArtifact().GetHeadVersion() != 3 {
		t.Fatalf("RestoreArtifactVersion failed: %+v err=%v", restored, err)
	}

	// 5. 流式落笔 80ms 节流验证。
	// 先清空队列中历史事件。
drainLoop:
	for {
		select {
		case <-eventsCh:
		default:
			break drainLoop
		}
	}

	svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{ArtifactId: artID, SessionId: "sess_agent", CallId: "call_1", Path: "document.md", Place: "§1", Live: true})
	clk.Advance(30 * time.Millisecond)
	svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{ArtifactId: artID, SessionId: "sess_agent", CallId: "call_1", Path: "document.md", Place: "§2", Live: true}) // 被节流
	clk.Advance(60 * time.Millisecond)
	svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{ArtifactId: artID, SessionId: "sess_agent", CallId: "call_1", Path: "document.md", Place: "§3", Live: true}) // 满 90ms 放行
	svc.EmitWritingProgress(&corev1.ArtifactWritingEvent{ArtifactId: artID, SessionId: "sess_agent", CallId: "call_1", Path: "document.md", Place: "§3", Live: false}) // 结束信号立放

	var writingPlaces []string
collectWriting:
	for {
		select {
		case ev := <-eventsCh:
			if w := ev.GetWriting(); w != nil {
				writingPlaces = append(writingPlaces, fmt.Sprintf("%s:%v", w.GetPlace(), w.GetLive()))
			}
		default:
			break collectWriting
		}
	}
	wantPlaces := []string{"§1:true", "§3:true", "§3:false"}
	if strings.Join(writingPlaces, ",") != strings.Join(wantPlaces, ",") {
		t.Fatalf("expected 80ms throttled writing events %v, got %v", wantPlaces, writingPlaces)
	}

	// 确认 NoticePublisher 已收到变更通知。
	mu.Lock()
	noticeCnt := len(notices)
	mu.Unlock()
	if noticeCnt == 0 {
		t.Fatalf("expected NoticePublisher to receive artifact notices")
	}
}

// ==============================
// 7. ImportWorkspaceSource 安全边界与 30 天回收 GC
// ==============================

func TestImportWorkspaceSourceSecurityAndPurgeExpiredArtifactsGC(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()
	outsideDir := t.TempDir()

	realFile := filepath.Join(wsDir, "notes", "report.md")
	if err := os.MkdirAll(filepath.Dir(realFile), 0o755); err != nil {
		t.Fatalf("mkdir notes: %v", err)
	}
	if err := os.WriteFile(realFile, []byte("# 季度报告\n\n来自工作区导入。\n"), 0o600); err != nil {
		t.Fatalf("write report.md: %v", err)
	}
	secretFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}
	symlinkInside := filepath.Join(wsDir, "notes", "escape.md")
	if err := os.Symlink(secretFile, symlinkInside); err != nil {
		t.Fatalf("symlink escape.md: %v", err)
	}

	resolver := &stubSessionResolver{
		contexts: map[string]*contracts.ArtifactSessionContext{
			"sess_imp": {
				SessionID:     "sess_imp",
				ProjectID:     "proj_imp",
				WorkspaceRoot: wsDir,
				AuthorizedMounts: []contracts.ArtifactMountInfo{
					{MountID: "mnt_main", MountAlias: "main", ActiveTargetPath: wsDir},
				},
			},
		},
	}

	svc, _, clk, artDir := newTestArtifactService(t, func(c *Config) {
		c.SessionResolver = resolver
	})

	// 合法文件导入成功并可直接创建 document 产物。
	created, err := svc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId: "sess_imp",
		Title:     "导入报告",
		TypeName:  TypeDocument,
		Files: []*corev1.ArtifactFileInput{
			{Path: "document.md", SourceMountId: "mnt_main", SourceRelativePath: "notes/report.md"},
		},
	})
	if err != nil {
		t.Fatalf("CreateArtifact from workspace source: %v", err)
	}
	importedSHA := created.GetFiles()[0].GetBlobSha256()

	// 拒绝符号链接文件、穿越路径与未授权 mount。
	if _, _, _, err := svc.ImportWorkspaceSource(ctx, "sess_imp", "mnt_main", "notes/escape.md"); err == nil {
		t.Fatalf("ImportWorkspaceSource must reject symlinked file")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)
	}
	if _, _, _, err := svc.ImportWorkspaceSource(ctx, "sess_imp", "mnt_main", "../outside/secret.txt"); err == nil {
		t.Fatalf("ImportWorkspaceSource must reject path traversal")
	} else {
		assertErrorReason(t, err, contracts.ReasonArtifactInvalidPath)
	}
	if _, _, _, err := svc.ImportWorkspaceSource(ctx, "sess_imp", "mnt_unauthorized", "notes/report.md"); err == nil {
		t.Fatalf("ImportWorkspaceSource must reject unauthorized mount")
	} else {
		assertErrorReason(t, err, contracts.ReasonPermissionDenied)
	}

	// 软删并在 31 天后执行 PurgeExpiredArtifacts：清理过期产物与孤儿物理 blob。
	if _, err := svc.DeleteArtifact(ctx, &corev1.DeleteArtifactRequest{ArtifactId: created.GetArtifact().GetArtifactId()}); err != nil {
		t.Fatalf("DeleteArtifact: %v", err)
	}
	// 尚未满 30 天不应被清理。
	clk.Advance(10 * 24 * time.Hour)
	earlyPurge, err := svc.PurgeExpiredArtifacts(ctx, &corev1.PurgeExpiredArtifactsRequest{})
	if err != nil || earlyPurge.GetPurgedArtifacts() != 0 {
		t.Fatalf("expected 0 purged before 30d retention, got %+v err=%v", earlyPurge, err)
	}

	// 再前进 21 天（总计 31 天），产物与孤儿 blob 物理文件应彻底回收。
	clk.Advance(21 * 24 * time.Hour)
	finalPurge, err := svc.PurgeExpiredArtifacts(ctx, &corev1.PurgeExpiredArtifactsRequest{})
	if err != nil || finalPurge.GetPurgedArtifacts() != 1 || finalPurge.GetPurgedBlobs() != 1 || finalPurge.GetReclaimedBytes() == 0 {
		t.Fatalf("expected 1 artifact & 1 blob purged after 31d, got %+v err=%v", finalPurge, err)
	}
	blobDiskPath := filepath.Join(artDir, "blobs", importedSHA[:2], importedSHA)
	if _, err := os.Stat(blobDiskPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan blob disk file removed, got err=%v", err)
	}
}
