package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 幂等分片上传状态机（design/0071 §2.3 & §3.2）
// ==============================

const (
	defaultUploadSessionTTL     = 30 * time.Minute // 未完成分片上传的默认过期清理窗口
	defaultFinalizedReplayGrace = 5 * time.Minute  // 已完成上传的末片幂等重放保留窗口
)

type uploadState struct {
	uploadID       string
	tmpPath        string
	hasher         hash.Hash
	received       uint64
	totalBytes     uint64
	expectedSHA256 string
	lastUpdated    time.Time
	finalized      bool
	finalSHA256    string
	finalSize      uint64
}

type uploadManager struct {
	mu       sync.Mutex
	cas      *CASStore
	ttl      time.Duration
	now      func() time.Time
	sessions map[string]*uploadState
}

func newUploadManager(cas *CASStore, ttl time.Duration, clock func() time.Time) *uploadManager {
	if ttl <= 0 {
		ttl = defaultUploadSessionTTL
	}
	if clock == nil {
		clock = time.Now
	}
	return &uploadManager{
		cas:      cas,
		ttl:      ttl,
		now:      clock,
		sessions: make(map[string]*uploadState),
	}
}

// UploadChunk 处理单次幂等分片上传：
//   - 单块 <= 1 MiB，总大小 <= 20 MiB；
//   - 首片 upload_id 为空时要求 offset == 0 并分配新 upload_id；
//   - 后续分片严格校验顺序偏移（已接收区间若字节完全一致则幂等放行，乱序跳跃丢弃临时文件并报错）；
//   - 末片（is_final=true）核验 total_bytes 与 expected_sha256 后原子提交入 CAS。
func (m *uploadManager) UploadChunk(ctx context.Context, req *corev1.UploadArtifactBlobChunkRequest) (*corev1.UploadArtifactBlobChunkResponse, error) {
	if req == nil {
		return nil, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonInvalidArgument, "upload request is required", nil)
	}
	if m.cas == nil {
		return nil, contracts.NewCodedError(contracts.ErrPreconditionFailed, contracts.ReasonPreconditionFailed, "artifact blob store is unavailable", nil)
	}
	if len(req.Chunk) > contracts.ArtifactMaxUploadChunkBytes {
		return nil, sizeLimitError(
			fmt.Sprintf("upload chunk size %d exceeds %d bytes", len(req.Chunk), contracts.ArtifactMaxUploadChunkBytes),
			contracts.ArtifactMaxUploadChunkBytes,
			len(req.Chunk),
		)
	}
	if req.TotalBytes > contracts.ArtifactDiskFileMaxBytes {
		return nil, sizeLimitError(
			fmt.Sprintf("declared total_bytes %d exceeds %d bytes", req.TotalBytes, contracts.ArtifactDiskFileMaxBytes),
			contracts.ArtifactDiskFileMaxBytes,
			int(req.TotalBytes),
		)
	}
	expectedSHA := strings.ToLower(strings.TrimSpace(req.ExpectedSha256))
	if expectedSHA != "" && !IsValidSHA256Hex(expectedSHA) {
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonArtifactBlobChecksumMismatch,
			"expected_sha256 must be a valid 64-char lowercase hex string",
			nil,
		)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now()
	m.purgeExpiredLocked(now)

	uploadID := strings.TrimSpace(req.UploadId)
	var st *uploadState

	if uploadID == "" {
		if req.Offset != 0 {
			return nil, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				"first upload chunk must start at offset 0",
				nil,
			)
		}
		if err := ensureSecureDir(m.cas.TempDir()); err != nil {
			return nil, err
		}
		uploadID = NewUploadID()
		tmpPath := filepath.Join(m.cas.TempDir(), ".upl-"+uploadID)
		f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, casFilePerm)
		if err != nil {
			return nil, fmt.Errorf("create upload temp file: %w", err)
		}
		_ = f.Close()
		hardenArtifactFile(tmpPath)

		st = &uploadState{
			uploadID:       uploadID,
			tmpPath:        tmpPath,
			hasher:         sha256.New(),
			totalBytes:     req.TotalBytes,
			expectedSHA256: expectedSHA,
			lastUpdated:    now,
		}
		m.sessions[uploadID] = st
	} else {
		var ok bool
		st, ok = m.sessions[uploadID]
		if !ok {
			return nil, contracts.NewCodedError(
				contracts.ErrNotFound,
				contracts.ReasonArtifactNotFound,
				fmt.Sprintf("upload session %q not found or expired", uploadID),
				nil,
			)
		}

		// 若该会话已完成落盘，仅允许幂等重放相同终态请求。
		if st.finalized {
			if req.IsFinal && req.Offset+uint64(len(req.Chunk)) == st.finalSize {
				if expectedSHA == "" || expectedSHA == st.finalSHA256 {
					st.lastUpdated = now
					return &corev1.UploadArtifactBlobChunkResponse{
						UploadId:      st.uploadID,
						ReceivedBytes: st.finalSize,
						Finalized:     true,
						BlobSha256:    st.finalSHA256,
						SizeBytes:     st.finalSize,
					}, nil
				}
			}
			return nil, contracts.NewCodedError(
				contracts.ErrPreconditionFailed,
				contracts.ReasonPreconditionFailed,
				fmt.Sprintf("upload session %q is already finalized", uploadID),
				nil,
			)
		}

		// 补充更新可选声明的总大小与期望哈希（若此前已声明且冲突则放弃上传）。
		if req.TotalBytes > 0 {
			if st.totalBytes > 0 && st.totalBytes != req.TotalBytes {
				m.discardSessionLocked(uploadID)
				return nil, contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonInvalidArgument,
					"conflicting total_bytes across upload chunks",
					nil,
				)
			}
			st.totalBytes = req.TotalBytes
		}
		if expectedSHA != "" {
			if st.expectedSHA256 != "" && st.expectedSHA256 != expectedSHA {
				m.discardSessionLocked(uploadID)
				return nil, contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonArtifactBlobChecksumMismatch,
					"conflicting expected_sha256 across upload chunks",
					nil,
				)
			}
			st.expectedSHA256 = expectedSHA
		}

		// 处理幂等重放或乱序偏移。
		if req.Offset < st.received {
			end := req.Offset + uint64(len(req.Chunk))
			if end > st.received {
				m.discardSessionLocked(uploadID)
				return nil, contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonInvalidArgument,
					"overlapping partial upload chunk offset is not allowed",
					nil,
				)
			}
			matched, err := verifyTempSliceEqual(st.tmpPath, req.Offset, req.Chunk)
			if err != nil || !matched {
				m.discardSessionLocked(uploadID)
				return nil, contracts.NewCodedError(
					contracts.ErrInvalidArgument,
					contracts.ReasonArtifactBlobChecksumMismatch,
					"replayed upload chunk bytes do not match previously received data",
					nil,
				)
			}
			st.lastUpdated = now
			if !req.IsFinal {
				return &corev1.UploadArtifactBlobChunkResponse{
					UploadId:      st.uploadID,
					ReceivedBytes: st.received,
					Finalized:     false,
				}, nil
			}
			// 若末片重放恰好覆盖尾部，允许进入终结校验逻辑。
		} else if req.Offset > st.received {
			m.discardSessionLocked(uploadID)
			return nil, contracts.NewCodedError(
				contracts.ErrInvalidArgument,
				contracts.ReasonInvalidArgument,
				fmt.Sprintf("out-of-order upload offset %d, expected %d", req.Offset, st.received),
				nil,
			)
		}
	}

	// 追加新分片字节。
	if req.Offset == st.received && len(req.Chunk) > 0 {
		nextSize := st.received + uint64(len(req.Chunk))
		if nextSize > contracts.ArtifactDiskFileMaxBytes {
			m.discardSessionLocked(uploadID)
			return nil, sizeLimitError(
				fmt.Sprintf("upload size %d exceeds %d bytes", nextSize, contracts.ArtifactDiskFileMaxBytes),
				contracts.ArtifactDiskFileMaxBytes,
				int(nextSize),
			)
		}
		if st.totalBytes > 0 && nextSize > st.totalBytes {
			m.discardSessionLocked(uploadID)
			return nil, sizeLimitError(
				fmt.Sprintf("upload size %d exceeds declared total_bytes %d", nextSize, st.totalBytes),
				int(st.totalBytes),
				int(nextSize),
			)
		}

		f, err := os.OpenFile(st.tmpPath, os.O_WRONLY|os.O_APPEND, casFilePerm)
		if err != nil {
			m.discardSessionLocked(uploadID)
			return nil, fmt.Errorf("open upload temp file: %w", err)
		}
		if _, wErr := f.Write(req.Chunk); wErr != nil {
			_ = f.Close()
			m.discardSessionLocked(uploadID)
			return nil, fmt.Errorf("append upload chunk: %w", wErr)
		}
		if err := f.Close(); err != nil {
			m.discardSessionLocked(uploadID)
			return nil, fmt.Errorf("close upload temp file: %w", err)
		}
		_, _ = st.hasher.Write(req.Chunk)
		st.received = nextSize
	}
	st.lastUpdated = now

	if !req.IsFinal {
		return &corev1.UploadArtifactBlobChunkResponse{
			UploadId:      st.uploadID,
			ReceivedBytes: st.received,
			Finalized:     false,
		}, nil
	}

	// 末片校验总大小与 SHA-256，校验失败立即丢弃临时文件。
	if st.totalBytes > 0 && st.received != st.totalBytes {
		m.discardSessionLocked(uploadID)
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonInvalidArgument,
			fmt.Sprintf("final upload size %d does not match declared total_bytes %d", st.received, st.totalBytes),
			nil,
		)
	}
	actualSHA := hex.EncodeToString(st.hasher.Sum(nil))
	if st.expectedSHA256 != "" && st.expectedSHA256 != actualSHA {
		m.discardSessionLocked(uploadID)
		return nil, contracts.NewCodedError(
			contracts.ErrInvalidArgument,
			contracts.ReasonArtifactBlobChecksumMismatch,
			fmt.Sprintf("blob sha256 mismatch: expected %s, got %s", st.expectedSHA256, actualSHA),
			nil,
		)
	}

	// 落盘前执行 fsync 确保崩溃后零半截文件。
	if err := syncFile(st.tmpPath); err != nil {
		m.discardSessionLocked(uploadID)
		return nil, fmt.Errorf("fsync upload temp file: %w", err)
	}
	if err := m.cas.CommitTempFile(ctx, st.tmpPath, actualSHA, st.received); err != nil {
		m.discardSessionLocked(uploadID)
		return nil, err
	}

	st.tmpPath = ""
	st.finalized = true
	st.finalSHA256 = actualSHA
	st.finalSize = st.received
	st.lastUpdated = now

	return &corev1.UploadArtifactBlobChunkResponse{
		UploadId:      st.uploadID,
		ReceivedBytes: st.finalSize,
		Finalized:     true,
		BlobSha256:    st.finalSHA256,
		SizeBytes:     st.finalSize,
	}, nil
}

// Abort 显式取消未完成的分片上传并清理临时文件。
func (m *uploadManager) Abort(uploadID string) bool {
	id := strings.TrimSpace(uploadID)
	if id == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	st, ok := m.sessions[id]
	if !ok {
		return false
	}
	if st.finalized {
		delete(m.sessions, id)
		return false
	}
	m.discardSessionLocked(id)
	return true
}

// PurgeExpired 清理全部超过 TTL 的未完成上传会话与磁盘临时文件，返回清理数量。
func (m *uploadManager) PurgeExpired() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.purgeExpiredLocked(m.now())
}

func (m *uploadManager) purgeExpiredLocked(now time.Time) int {
	removed := 0
	for id, st := range m.sessions {
		limit := m.ttl
		if st.finalized {
			limit = defaultFinalizedReplayGrace
		}
		if now.Sub(st.lastUpdated) >= limit {
			if !st.finalized && st.tmpPath != "" {
				_ = os.Remove(st.tmpPath)
			}
			delete(m.sessions, id)
			removed++
		}
	}
	return removed
}

func (m *uploadManager) discardSessionLocked(uploadID string) {
	if st, ok := m.sessions[uploadID]; ok {
		if st.tmpPath != "" {
			_ = os.Remove(st.tmpPath)
		}
		delete(m.sessions, uploadID)
	}
}

func verifyTempSliceEqual(tmpPath string, offset uint64, chunk []byte) (bool, error) {
	if len(chunk) == 0 {
		return true, nil
	}
	f, err := os.Open(tmpPath)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()

	existing := make([]byte, len(chunk))
	n, err := f.ReadAt(existing, int64(offset))
	if err != nil && !errors.Is(err, os.ErrClosed) {
		return false, err
	}
	if n != len(chunk) {
		return false, nil
	}
	return bytes.Equal(existing, chunk), nil
}

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, casFilePerm)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
