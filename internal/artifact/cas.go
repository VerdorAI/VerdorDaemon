package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口契约断言：确保 CASStore 完整实现 contracts.ArtifactBlobStore。
var _ contracts.ArtifactBlobStore = (*CASStore)(nil)

// ==============================
// 独立 SHA-256 CAS 物理文件存储（design/0071 §2.2）
// ==============================

// CASStore 将产物不可变对象按 SHA-256 内容寻址存放于 <artifactsDir>/blobs/<sha256[0:2]>/<sha256>。
//
// 全链路遵循最小权限与防逃逸约束：目录强制 0700、文件强制 0600，经 os.OpenRoot 与 Lstat 拒绝全部符号链接，
// 写入采用同文件系统临时文件 + fsync + 原子 rename。
type CASStore struct {
	rootDir  string // <artifactsDir> 绝对路径
	blobsDir string // <artifactsDir>/blobs
	tmpDir   string // <artifactsDir>/tmp
}

// NewCASStore 初始化或打开位于 artifactsDir 的独立 SHA-256 CAS 目录。
func NewCASStore(artifactsDir string) (*CASStore, error) {
	trimmed := strings.TrimSpace(artifactsDir)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: artifacts_dir is required", contracts.ErrInvalidArgument)
	}
	absRoot, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("resolve artifacts dir %q: %w", trimmed, err)
	}

	if err := ensureSecureDir(absRoot); err != nil {
		return nil, err
	}
	blobsDir := filepath.Join(absRoot, "blobs")
	if err := ensureSecureDir(blobsDir); err != nil {
		return nil, err
	}
	tmpDir := filepath.Join(absRoot, "tmp")
	if err := ensureSecureDir(tmpDir); err != nil {
		return nil, err
	}

	return &CASStore{
		rootDir:  absRoot,
		blobsDir: blobsDir,
		tmpDir:   tmpDir,
	}, nil
}

// RootDir 返回 CAS 根目录路径（<artifactsDir>）。
func (s *CASStore) RootDir() string {
	return s.rootDir
}

// BlobsDir 返回对象存放目录（<artifactsDir>/blobs）。
func (s *CASStore) BlobsDir() string {
	return s.blobsDir
}

// TempDir 返回与 blobs 位于同一文件系统的暂存目录（<artifactsDir>/tmp）。
func (s *CASStore) TempDir() string {
	return s.tmpDir
}

// PutBytes 将内存字节切片写入 CAS，返回小写 64 位 SHA-256 与字节大小。
func (s *CASStore) PutBytes(ctx context.Context, data []byte) (string, uint64, error) {
	if len(data) > contracts.ArtifactDiskFileMaxBytes {
		return "", 0, sizeLimitError(
			fmt.Sprintf("blob size %d exceeds %d bytes", len(data), contracts.ArtifactDiskFileMaxBytes),
			contracts.ArtifactDiskFileMaxBytes,
			len(data),
		)
	}
	return s.PutReader(ctx, bytes.NewReader(data), contracts.ArtifactDiskFileMaxBytes)
}

// PutReader 从流式读取器写入 CAS，受 maxBytes 严格保护（<= 0 时默认 20 MiB），
// 写入同文件系统临时文件、fsync 并原子重命名至目标路径；相同内容天然去重。
func (s *CASStore) PutReader(ctx context.Context, r io.Reader, maxBytes int64) (string, uint64, error) {
	if r == nil {
		return "", 0, fmt.Errorf("%w: reader is required", contracts.ErrInvalidArgument)
	}
	limit := maxBytes
	if limit <= 0 || limit > contracts.ArtifactDiskFileMaxBytes {
		limit = contracts.ArtifactDiskFileMaxBytes
	}

	if err := ensureSecureDir(s.tmpDir); err != nil {
		return "", 0, err
	}
	tmpPath := filepath.Join(s.tmpDir, ".put-"+NewUploadID())
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, casFilePerm)
	if err != nil {
		return "", 0, fmt.Errorf("create cas temp file: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	hasher := sha256.New()
	var written int64
	buf := make([]byte, 32*1024)
	for {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}
		n, readErr := r.Read(buf)
		if n > 0 {
			written += int64(n)
			if written > limit {
				return "", 0, sizeLimitError(
					fmt.Sprintf("blob exceeds size limit %d bytes", limit),
					int(limit),
					int(written),
				)
			}
			if _, wErr := f.Write(buf[:n]); wErr != nil {
				return "", 0, fmt.Errorf("write cas temp file: %w", wErr)
			}
			_, _ = hasher.Write(buf[:n])
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return "", 0, fmt.Errorf("read blob stream: %w", readErr)
		}
	}

	if err := f.Sync(); err != nil {
		return "", 0, fmt.Errorf("fsync cas temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", 0, fmt.Errorf("close cas temp file: %w", err)
	}
	hardenArtifactFile(tmpPath)

	sum := hex.EncodeToString(hasher.Sum(nil))
	if err := s.CommitTempFile(ctx, tmpPath, sum, uint64(written)); err != nil {
		return "", 0, err
	}
	cleanup = false
	return sum, uint64(written), nil
}

// CommitTempFile 将位于同一文件系统（已计算校验和）的临时文件原子落盘至 <blobs>/<sha[:2]>/<sha>。
// 调用成功后临时文件将被移走或去重清理；调用失败时保留临时文件由调用方清理。
func (s *CASStore) CommitTempFile(ctx context.Context, tmpPath, shaHex string, expectedSize uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	normSHA, ok := NormalizeSHA256Hex(shaHex)
	if !ok {
		return fmt.Errorf("%w: invalid sha256 hex %q", contracts.ErrInvalidArgument, shaHex)
	}

	info, err := os.Lstat(tmpPath)
	if err != nil {
		return fmt.Errorf("stat temp file for commit: %w", err)
	}
	if isSymlinkOrReparsePoint(tmpPath, info) || !info.Mode().IsRegular() {
		return fmt.Errorf("%w: temp blob path must be a regular non-symlink file", contracts.ErrConfigInvalid)
	}
	hardenArtifactFile(tmpPath)

	if err := s.ensureBlobsDirSafe(); err != nil {
		return err
	}
	shardDir := filepath.Join(s.blobsDir, normSHA[:2])
	if err := ensureSecureDir(shardDir); err != nil {
		return err
	}

	finalPath := filepath.Join(shardDir, normSHA)
	if existing, stErr := os.Lstat(finalPath); stErr == nil {
		if isSymlinkOrReparsePoint(finalPath, existing) || !existing.Mode().IsRegular() {
			return fmt.Errorf("%w: target cas entry %s is not a regular file", contracts.ErrConfigInvalid, normSHA)
		}
		if uint64(existing.Size()) == expectedSize {
			// 已存在完全一致的不可变对象，直接去重并移除临时文件。
			hardenArtifactFile(finalPath)
			_ = os.Remove(tmpPath)
			return nil
		}
		// 磁盘文件尺寸异常则覆盖替换以自愈。
	} else if !errors.Is(stErr, os.ErrNotExist) {
		return fmt.Errorf("stat target cas blob %s: %w", normSHA, stErr)
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("atomic rename cas blob %s: %w", normSHA, err)
	}
	hardenArtifactFile(finalPath)
	return nil
}

// HasBlob 检查指定 SHA-256 对象是否存在于 CAS，且严格拒绝符号链接与非常规文件。
func (s *CASStore) HasBlob(ctx context.Context, shaHex string) (bool, uint64, error) {
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	normSHA, ok := NormalizeSHA256Hex(shaHex)
	if !ok {
		return false, 0, fmt.Errorf("%w: invalid sha256 hex", contracts.ErrInvalidArgument)
	}

	root, err := s.openBlobsRoot()
	if err != nil {
		return false, 0, err
	}
	defer func() { _ = root.Close() }()

	rel, err := s.verifyShardAndBlobRel(root, normSHA)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, 0, nil
		}
		return false, 0, err
	}
	info, err := root.Lstat(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, 0, nil
		}
		return false, 0, fmt.Errorf("lstat cas blob %s: %w", normSHA, err)
	}
	if isSymlinkOrReparsePoint(filepath.Join(s.blobsDir, filepath.FromSlash(rel)), info) || !info.Mode().IsRegular() {
		return false, 0, fmt.Errorf("%w: cas blob %s must not be a symlink", contracts.ErrConfigInvalid, normSHA)
	}
	return true, uint64(info.Size()), nil
}

// OpenBlob 通过 os.OpenRoot 打开指定 SHA-256 对象进行只读流式读取，拒绝一切符号链接。
func (s *CASStore) OpenBlob(ctx context.Context, shaHex string) (io.ReadCloser, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	normSHA, ok := NormalizeSHA256Hex(shaHex)
	if !ok {
		return nil, 0, fmt.Errorf("%w: invalid sha256 hex", contracts.ErrInvalidArgument)
	}

	root, err := s.openBlobsRoot()
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = root.Close() }()

	rel, err := s.verifyShardAndBlobRel(root, normSHA)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, contracts.ErrNotFound
		}
		return nil, 0, err
	}
	info, err := root.Lstat(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, contracts.ErrNotFound
		}
		return nil, 0, fmt.Errorf("lstat cas blob %s: %w", normSHA, err)
	}
	if isSymlinkOrReparsePoint(filepath.Join(s.blobsDir, filepath.FromSlash(rel)), info) || !info.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("%w: cas blob %s must not be a symlink", contracts.ErrConfigInvalid, normSHA)
	}

	f, err := root.Open(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, contracts.ErrNotFound
		}
		return nil, 0, fmt.Errorf("open cas blob %s: %w", normSHA, err)
	}
	return f, uint64(info.Size()), nil
}

// ReadBlobSlice 按 offset 与 maxBytes 分片读取 CAS 对象内容，严格限制单块 <= 1 MiB（1,048,576 字节）。
func (s *CASStore) ReadBlobSlice(ctx context.Context, shaHex string, offset uint64, maxBytes int) ([]byte, uint64, bool, error) {
	if maxBytes <= 0 {
		maxBytes = contracts.ArtifactDefaultPullChunkBytes
	}
	if maxBytes > contracts.ArtifactMaxUploadChunkBytes {
		return nil, 0, false, sizeLimitError(
			fmt.Sprintf("blob read slice %d exceeds maximum %d bytes", maxBytes, contracts.ArtifactMaxUploadChunkBytes),
			contracts.ArtifactMaxUploadChunkBytes,
			maxBytes,
		)
	}

	rc, totalBytes, err := s.OpenBlob(ctx, shaHex)
	if err != nil {
		return nil, 0, false, err
	}
	defer func() { _ = rc.Close() }()

	if offset >= totalBytes {
		return nil, totalBytes, true, nil
	}

	f, ok := rc.(*os.File)
	if !ok {
		return nil, 0, false, fmt.Errorf("unexpected cas reader type")
	}

	remain := totalBytes - offset
	toRead := uint64(maxBytes)
	if remain < toRead {
		toRead = remain
	}
	buf := make([]byte, toRead)
	n, readErr := f.ReadAt(buf, int64(offset))
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return nil, 0, false, fmt.Errorf("read cas blob slice %s@%d: %w", shaHex, offset, readErr)
	}
	buf = buf[:n]
	eof := offset+uint64(n) >= totalBytes
	return buf, totalBytes, eof, nil
}

// DeleteBlob 安全删除指定 SHA-256 的物理 CAS 文件并返回回收字节数；不存在时幂等返回 (0, nil)。
func (s *CASStore) DeleteBlob(ctx context.Context, shaHex string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	normSHA, ok := NormalizeSHA256Hex(shaHex)
	if !ok {
		return 0, fmt.Errorf("%w: invalid sha256 hex", contracts.ErrInvalidArgument)
	}

	root, err := s.openBlobsRoot()
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()

	rel, err := s.verifyShardAndBlobRel(root, normSHA)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	info, err := root.Lstat(rel)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("lstat cas blob %s for delete: %w", normSHA, err)
	}
	if isSymlinkOrReparsePoint(filepath.Join(s.blobsDir, filepath.FromSlash(rel)), info) || !info.Mode().IsRegular() {
		return 0, fmt.Errorf("%w: refusing to delete symlinked cas blob %s", contracts.ErrConfigInvalid, normSHA)
	}

	size := uint64(info.Size())
	if err := root.Remove(rel); err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, fmt.Errorf("remove cas blob %s: %w", normSHA, err)
	}
	return size, nil
}

// ==============================
// 私有目录安全检查与 os.OpenRoot 辅助
// ==============================

func ensureSecureDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(dir, casDirPerm); mkErr != nil {
				return fmt.Errorf("create secure dir %s: %w", dir, mkErr)
			}
			hardenArtifactDir(dir)
			return nil
		}
		return fmt.Errorf("lstat dir %s: %w", dir, err)
	}
	if isSymlinkOrReparsePoint(dir, info) {
		return fmt.Errorf("%w: directory %s must not be a symlink", contracts.ErrConfigInvalid, dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: path %s is not a directory", contracts.ErrConfigInvalid, dir)
	}
	hardenArtifactDir(dir)
	return nil
}

func (s *CASStore) ensureBlobsDirSafe() error {
	for _, dir := range []string{s.rootDir, s.blobsDir} {
		info, err := os.Lstat(dir)
		if err != nil {
			return fmt.Errorf("lstat cas dir %s: %w", dir, err)
		}
		if isSymlinkOrReparsePoint(dir, info) || !info.IsDir() {
			return fmt.Errorf("%w: cas dir %s must be a real non-symlink directory", contracts.ErrConfigInvalid, dir)
		}
	}
	return nil
}

func (s *CASStore) openBlobsRoot() (*os.Root, error) {
	if err := s.ensureBlobsDirSafe(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(s.blobsDir)
	if err != nil {
		return nil, fmt.Errorf("open cas root %s: %w", s.blobsDir, err)
	}
	return root, nil
}

func (s *CASStore) verifyShardAndBlobRel(root *os.Root, normSHA string) (string, error) {
	shard := normSHA[:2]
	shardInfo, err := root.Lstat(shard)
	if err != nil {
		return "", err
	}
	if isSymlinkOrReparsePoint(filepath.Join(s.blobsDir, shard), shardInfo) || !shardInfo.IsDir() {
		return "", fmt.Errorf("%w: cas shard %s must be a real non-symlink directory", contracts.ErrConfigInvalid, shard)
	}
	return path.Join(shard, normSHA), nil
}
