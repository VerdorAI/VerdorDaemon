package background

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
)

// ==============================
// 有界滚存日志库常量、配置与导出类型（design/0081 §5）
// ==============================

const (
	DefaultMaxTaskLogBytes    uint64 = 4 << 20   // 单任务日志文件硬上限（4 MiB）
	DefaultRetainTaskLogBytes uint64 = 3 << 20   // 单任务超限滚动截断后保留的尾部字节数（3 MiB）
	DefaultSessionLogQuota    uint64 = 24 << 20  // 单会话累计日志文件配额（24 MiB）
	DefaultGlobalLogQuota     uint64 = 256 << 20 // 全节点总日志文件配额（256 MiB）
	DefaultHistoryTailBytes   uint64 = 256 << 10 // 历史日志默认尾部读取窗口（256 KiB）
	MaxHistoryReadBytes       uint64 = 1 << 20   // 单次历史日志读取窗口硬上限（1 MiB）

	logDirPerm  os.FileMode = 0o700 // 日志目录严格私有权限
	logFilePerm os.FileMode = 0o600 // 日志文件严格私有权限

	maxSecretHoldBytes = 4 << 10 // 流式脱敏器单次跨块挂起敏感令牌缓冲上限（4 KiB）
	maxPEMHoldBytes    = 8 << 10 // 流式脱敏器未闭合 PEM 私钥块挂起上限（8 KiB）
)

// TaskLogStoreOptions 定义构造 [TaskLogStore] 的根目录、容量配额与淘汰回调。
type TaskLogStoreOptions struct {
	BaseDir           string                       // 日志根目录（内部使用 task-logs/... 子布局，支持 --ephemeral 临时目录）
	MaxTaskBytes      uint64                       // 单任务文件上限；<=0 使用 [DefaultMaxTaskLogBytes]
	RetainTaskBytes   uint64                       // 超限尾部保留字节数；<=0 使用 [DefaultRetainTaskLogBytes]
	SessionQuotaBytes uint64                       // 单会话日志配额；<=0 使用 [DefaultSessionLogQuota]
	GlobalQuotaBytes  uint64                       // 全节点日志配额；<=0 使用 [DefaultGlobalLogQuota]
	IsTaskActive      func(taskID string) bool     // 可选回调：判断任务是否仍处于活跃态，避免 LRU 淘汰活跃任务日志
	OnLogEvicted      func(taskID, relPath string) // 可选回调：淘汰终态日志文件后通知外部更新 status_reason="log_evicted"
}

// LogAppendResult 描述单次 [TaskLogStore.Append] 写入后的累计偏移量、磁盘大小与截断状态。
type LogAppendResult struct {
	TotalOffset    uint64 // 自任务创建以来的累计写入总字节数
	EarliestOffset uint64 // 当前磁盘文件首字节对应的逻辑累计偏移量
	DiskSize       uint64 // 当前磁盘文件实际大小（字节）
	Truncated      bool   // 是否发生过尾部滚动截断
}

// TaskLogStore 管理后台任务的受控有界滚存日志文件，提供经 os.OpenRoot 强守卫的追加、
// UTF-8 边界安全尾部滚动截断、按偏移分段只读读取与会话/全局 LRU 配额淘汰。
type TaskLogStore struct {
	baseDir           string
	maxTaskBytes      uint64
	retainTaskBytes   uint64
	sessionQuotaBytes uint64
	globalQuotaBytes  uint64

	cbMu         sync.RWMutex
	isTaskActive func(taskID string) bool
	onLogEvicted func(taskID, relPath string)

	mu            sync.Mutex // 串行化单库配额账本、文件滚存截断与 LRU 淘汰
	taskState     map[string]*taskLogMeta
	fileSizes     map[string]int64
	sessionBytes  map[string]int64
	globalBytes   int64
}

type taskLogMeta struct {
	totalOffset    uint64
	earliestOffset uint64
	truncated      bool
}

// NewTaskLogStore 校验并初始化位于 opts.BaseDir 的有界滚存日志库。
//
// 若 BaseDir 为符号链接或非常规目录将直接拒绝；新建目录强制收敛为 0700 权限。
func NewTaskLogStore(opts TaskLogStoreOptions) (*TaskLogStore, error) {
	baseDir := strings.TrimSpace(opts.BaseDir)
	if baseDir == "" {
		return nil, fmt.Errorf("%w: task log base directory is required", contracts.ErrInvalidArgument)
	}
	if err := ensureSafeBaseDir(baseDir); err != nil {
		return nil, err
	}

	maxTask := opts.MaxTaskBytes
	if maxTask == 0 {
		maxTask = DefaultMaxTaskLogBytes
	}
	retainTask := opts.RetainTaskBytes
	if retainTask == 0 {
		retainTask = DefaultRetainTaskLogBytes
	}
	if retainTask >= maxTask {
		retainTask = max(1, (maxTask*3)/4)
	}
	sessionQuota := opts.SessionQuotaBytes
	if sessionQuota == 0 {
		sessionQuota = DefaultSessionLogQuota
	}
	globalQuota := opts.GlobalQuotaBytes
	if globalQuota == 0 {
		globalQuota = DefaultGlobalLogQuota
	}

	s := &TaskLogStore{
		baseDir:           baseDir,
		maxTaskBytes:      maxTask,
		retainTaskBytes:   retainTask,
		sessionQuotaBytes: sessionQuota,
		globalQuotaBytes:  globalQuota,
		isTaskActive:      opts.IsTaskActive,
		onLogEvicted:      opts.OnLogEvicted,
		taskState:         make(map[string]*taskLogMeta),
		fileSizes:         make(map[string]int64),
		sessionBytes:      make(map[string]int64),
	}
	if err := s.scanExistingSizes(); err != nil {
		return nil, err
	}
	return s, nil
}

// SetCallbacks 注册或补充活跃任务判定与日志淘汰通知回调（仅在未显式设置或需要覆盖时使用）。
func (s *TaskLogStore) SetCallbacks(isTaskActive func(taskID string) bool, onLogEvicted func(taskID, relPath string)) {
	if s == nil {
		return
	}
	s.cbMu.Lock()
	if isTaskActive != nil {
		s.isTaskActive = isTaskActive
	}
	if onLogEvicted != nil {
		s.onLogEvicted = onLogEvicted
	}
	s.cbMu.Unlock()
}

// RelPathForTask 按约定布局生成任务的相对日志路径：
//   - 会话任务：task-logs/<session_id>/<task_id>.log
//   - 工作区任务（session_id == ""）：task-logs/_workspace/<sha256(workspaceRoot)[:16]>/<task_id>.log（空工作区用 _global）
func RelPathForTask(sessionID, workspaceRoot, taskID string) (string, error) {
	tid := strings.TrimSpace(taskID)
	if !isSafePathSegment(tid) {
		return "", fmt.Errorf("%w: invalid task_id %q for log path", contracts.ErrInvalidArgument, taskID)
	}
	sid := strings.TrimSpace(sessionID)
	if sid != "" {
		if !isSafePathSegment(sid) {
			return "", fmt.Errorf("%w: invalid session_id %q for log path", contracts.ErrInvalidArgument, sessionID)
		}
		return path.Join("task-logs", sid, tid+".log"), nil
	}
	ws := strings.TrimSpace(workspaceRoot)
	bucket := "_global"
	if ws != "" {
		sum := sha256.Sum256([]byte(filepath.Clean(ws)))
		bucket = hex.EncodeToString(sum[:])[:16]
	}
	return path.Join("task-logs", "_workspace", bucket, tid+".log"), nil
}

// Append 将已完成脱敏的字节切片追加写入 relPath 对应的滚存文件。
//
// 单任务文件体积超过上限时，在 UTF-8 字符边界安全截取末尾保留窗口并原子替换；
// 写入完成后若触发会话或全节点配额，将按 LRU 自动淘汰最早终态任务日志文件。
func (s *TaskLogStore) Append(relPath string, data []byte) (LogAppendResult, error) {
	if s == nil {
		return LogAppendResult{}, fmt.Errorf("%w: task log store is nil", contracts.ErrInvalidArgument)
	}
	cleanRel, err := validateLogRelPath(relPath)
	if err != nil {
		return LogAppendResult{}, err
	}
	if len(data) == 0 {
		s.mu.Lock()
		defer s.mu.Unlock()
		st := s.taskState[cleanRel]
		var res LogAppendResult
		if st != nil {
			res.TotalOffset = st.totalOffset
			res.EarliestOffset = st.earliestOffset
			res.Truncated = st.truncated
		}
		if sz := s.fileSizes[cleanRel]; sz > 0 {
			res.DiskSize = uint64(sz)
			if res.TotalOffset < res.DiskSize {
				res.TotalOffset = res.DiskSize
			}
		}
		return res, nil
	}

	s.mu.Lock()
	var evicted []evictedLogItem
	var res LogAppendResult
	err = s.withRoot(func(root *os.Root) error {
		if err := ensureRelParentDirs(root, path.Dir(cleanRel)); err != nil {
			return err
		}
		if err := rejectSymlinkTarget(root, cleanRel); err != nil {
			return err
		}

		f, err := root.OpenFile(cleanRel, os.O_CREATE|os.O_RDWR|os.O_APPEND, logFilePerm)
		if err != nil {
			return fmt.Errorf("open task log %q: %w", cleanRel, err)
		}
		if info, stErr := f.Stat(); stErr != nil {
			_ = f.Close()
			return fmt.Errorf("stat task log %q: %w", cleanRel, stErr)
		} else if !info.Mode().IsRegular() {
			_ = f.Close()
			return fmt.Errorf("%w: task log %q is not a regular file", contracts.ErrConfigInvalid, cleanRel)
		}
		_ = f.Chmod(logFilePerm)

		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			return fmt.Errorf("append task log %q: %w", cleanRel, err)
		}
		info, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return fmt.Errorf("stat appended task log %q: %w", cleanRel, err)
		}
		diskSize := uint64(info.Size())
		_ = f.Close()

		meta := s.taskState[cleanRel]
		if meta == nil {
			prevSize := uint64(0)
			if diskSize >= uint64(len(data)) {
				prevSize = diskSize - uint64(len(data))
			}
			meta = &taskLogMeta{
				totalOffset: prevSize,
			}
			s.taskState[cleanRel] = meta
		}
		meta.totalOffset += uint64(len(data))

		if diskSize > s.maxTaskBytes {
			retainedSize, truncErr := s.rollTruncateFileLocked(root, cleanRel, diskSize)
			if truncErr != nil {
				return truncErr
			}
			diskSize = retainedSize
			meta.truncated = true
			if meta.totalOffset >= diskSize {
				meta.earliestOffset = meta.totalOffset - diskSize
			} else {
				meta.earliestOffset = 0
			}
		} else if meta.totalOffset >= diskSize {
			meta.earliestOffset = meta.totalOffset - diskSize
		}

		s.recordFileSizeLocked(cleanRel, int64(diskSize))
		evicted = s.enforceQuotasLocked(root, extractTaskIDFromRelPath(cleanRel))

		res = LogAppendResult{
			TotalOffset:    meta.totalOffset,
			EarliestOffset: meta.earliestOffset,
			DiskSize:       diskSize,
			Truncated:      meta.truncated,
		}
		return nil
	})
	s.mu.Unlock()

	s.notifyEvicted(evicted)
	return res, err
}

// ReadRange 从 relPath 对应的滚存日志文件中按偏移窗口只读读取字节切片。
//
// 支持三种读取模式，且返回切片起止偏移量严格对齐有效 UTF-8 字符边界：
//   - beforeOffset > 0：向上翻页加载 beforeOffset 之前的更早日志；
//   - afterOffset > 0：向后增量续读 afterOffset 之后的日志；
//   - 两者均为 0：读取文件末尾 tailBytes（默认 256 KiB，硬上限 1 MiB）。
//
// 传入的 totalOffset 与 earliestOffset 可来自 SQLite 持久化元数据，重启后与磁盘实际长度共同无损还原逻辑偏移。
func (s *TaskLogStore) ReadRange(
	relPath string,
	totalOffset uint64,
	earliestOffset uint64,
	tailBytes uint64,
	beforeOffset uint64,
	afterOffset uint64,
) (chunk []byte, startOffset, endOffset, earliestAvail uint64, hasMoreBefore bool, err error) {
	if s == nil {
		return nil, 0, 0, 0, false, fmt.Errorf("%w: task log store is nil", contracts.ErrInvalidArgument)
	}
	cleanRel, vErr := validateLogRelPath(relPath)
	if vErr != nil {
		return nil, 0, 0, 0, false, vErr
	}

	// 读取期间持锁，避免与同路径尾部滚动 Rename 竞争。
	s.mu.Lock()
	defer s.mu.Unlock()

	if meta := s.taskState[cleanRel]; meta != nil {
		if meta.totalOffset > totalOffset {
			totalOffset = meta.totalOffset
		}
		if earliestOffset == 0 && meta.earliestOffset > 0 {
			earliestOffset = meta.earliestOffset
		}
	}

	err = s.withRoot(func(root *os.Root) error {
		if lErr := rejectSymlinkParentsAndTarget(root, cleanRel); lErr != nil {
			return lErr
		}
		f, oErr := root.Open(cleanRel)
		if oErr != nil {
			return oErr
		}
		defer func() { _ = f.Close() }()

		info, stErr := f.Stat()
		if stErr != nil {
			return fmt.Errorf("stat task log %q: %w", cleanRel, stErr)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: task log %q is not a regular file", contracts.ErrConfigInvalid, cleanRel)
		}

		diskSize := uint64(info.Size())
		if earliestOffset > 0 && totalOffset < earliestOffset+diskSize {
			totalOffset = earliestOffset + diskSize
		}
		if totalOffset < diskSize {
			totalOffset = diskSize
		}
		earliestAvail = totalOffset - diskSize
		if diskSize == 0 {
			startOffset = totalOffset
			endOffset = totalOffset
			hasMoreBefore = false
			return nil
		}

		window := normalizeHistoryWindow(tailBytes)

		var reqStart, reqEnd uint64
		switch {
		case beforeOffset > 0:
			reqEnd = min(beforeOffset, totalOffset)
			if reqEnd <= earliestAvail {
				startOffset = earliestAvail
				endOffset = earliestAvail
				hasMoreBefore = false
				return nil
			}
			if reqEnd-earliestAvail > window {
				reqStart = reqEnd - window
			} else {
				reqStart = earliestAvail
			}
		case afterOffset > 0:
			reqStart = max(afterOffset, earliestAvail)
			if reqStart >= totalOffset {
				startOffset = totalOffset
				endOffset = totalOffset
				hasMoreBefore = reqStart > earliestAvail
				return nil
			}
			reqEnd = min(reqStart+window, totalOffset)
		default:
			reqEnd = totalOffset
			if totalOffset-earliestAvail > window {
				reqStart = totalOffset - window
			} else {
				reqStart = earliestAvail
			}
		}

		readLen := reqEnd - reqStart
		raw := make([]byte, readLen)
		filePos := int64(reqStart - earliestAvail)
		n, rErr := f.ReadAt(raw, filePos)
		if rErr != nil && !errors.Is(rErr, io.EOF) {
			return fmt.Errorf("read task log %q: %w", cleanRel, rErr)
		}
		raw = raw[:n]
		reqEnd = reqStart + uint64(n)

		leadSkip := 0
		if reqStart > earliestAvail && len(raw) > 0 {
			leadSkip = advanceUTF8BoundaryStart(raw)
			if leadSkip >= len(raw) {
				leadSkip = 0
			}
		}
		trimmed := raw[leadSkip:]

		trailTrim := 0
		if reqEnd < totalOffset && len(trimmed) > 0 {
			t := trailingIncompleteUTF8Len(trimmed)
			if t > 0 && t < len(trimmed) {
				trailTrim = t
			}
		}
		trimmed = trimmed[:len(trimmed)-trailTrim]

		chunk = append([]byte(nil), trimmed...)
		startOffset = reqStart + uint64(leadSkip)
		endOffset = reqEnd - uint64(trailTrim)
		hasMoreBefore = startOffset > earliestAvail
		return nil
	})
	return chunk, startOffset, endOffset, earliestAvail, hasMoreBefore, err
}

// TranscriptRelPath 将任务原始日志相对路径（.log）确定性映射为配对洁净文本相对路径（.txt）。
func TranscriptRelPath(logRelPath string) (string, error) {
	cleanRel, err := validateLogRelPath(logRelPath)
	if err != nil {
		return "", err
	}
	if strings.HasSuffix(cleanRel, ".txt") {
		return cleanRel, nil
	}
	if strings.HasSuffix(cleanRel, ".log") {
		return strings.TrimSuffix(cleanRel, ".log") + ".txt", nil
	}
	return cleanRel + ".txt", nil
}

// AppendTranscript 将流式增量清洗器产出的纯 UTF-8 文本片段追加写入配对 .txt 溯源文件。
//
// 文件受 0700/0600 权限与 os.OpenRoot 禁软链保护，并严格计入单会话与全节点磁盘配额；
// 当文件大小达到 maxBytes 硬上限（<=0 使用 DefaultMaxTaskLogBytes）时保留头部并停止继续增长，
// 避免 10 MiB 进度条或巨型日志触发头部丢失。
func (s *TaskLogStore) AppendTranscript(transcriptRelPath string, data []byte, maxBytes uint64) (diskSize uint64, capped bool, err error) {
	if s == nil {
		return 0, false, fmt.Errorf("%w: task log store is nil", contracts.ErrInvalidArgument)
	}
	cleanRel, err := validateLogRelPath(transcriptRelPath)
	if err != nil {
		return 0, false, err
	}
	if maxBytes == 0 {
		maxBytes = s.maxTaskBytes
	}

	s.mu.Lock()
	var evicted []evictedLogItem
	err = s.withRoot(func(root *os.Root) error {
		if err := ensureRelParentDirs(root, path.Dir(cleanRel)); err != nil {
			return err
		}
		if err := rejectSymlinkTarget(root, cleanRel); err != nil {
			return err
		}
		f, err := root.OpenFile(cleanRel, os.O_CREATE|os.O_RDWR|os.O_APPEND, logFilePerm)
		if err != nil {
			return fmt.Errorf("open task transcript %q: %w", cleanRel, err)
		}
		info, stErr := f.Stat()
		if stErr != nil {
			_ = f.Close()
			return fmt.Errorf("stat task transcript %q: %w", cleanRel, stErr)
		}
		if !info.Mode().IsRegular() {
			_ = f.Close()
			return fmt.Errorf("%w: task transcript %q is not a regular file", contracts.ErrConfigInvalid, cleanRel)
		}
		_ = f.Chmod(logFilePerm)

		curSize := uint64(info.Size())
		if len(data) == 0 {
			diskSize = curSize
			capped = curSize >= maxBytes
			_ = f.Close()
			s.recordFileSizeLocked(cleanRel, int64(diskSize))
			return nil
		}

		writeChunk := data
		if curSize >= maxBytes {
			capped = true
			writeChunk = nil
		} else if curSize+uint64(len(writeChunk)) > maxBytes {
			avail := int(maxBytes - curSize)
			writeChunk = trimToValidUTF8Prefix(writeChunk, avail)
			capped = true
		}

		if len(writeChunk) > 0 {
			if _, wErr := f.Write(writeChunk); wErr != nil {
				_ = f.Close()
				return fmt.Errorf("append task transcript %q: %w", cleanRel, wErr)
			}
			curSize += uint64(len(writeChunk))
		}
		_ = f.Close()

		diskSize = curSize
		s.recordFileSizeLocked(cleanRel, int64(diskSize))
		evicted = s.enforceQuotasLocked(root, extractTaskIDFromRelPath(cleanRel))
		return nil
	})
	s.mu.Unlock()

	s.notifyEvicted(evicted)
	return diskSize, capped, err
}

// ReadTranscriptFile 在 0700/0600 与禁软链保护下读取指定配对 .txt 溯源文件的完整字节。
func (s *TaskLogStore) ReadTranscriptFile(transcriptRelPath string) ([]byte, error) {
	if s == nil {
		return nil, fmt.Errorf("%w: task log store is nil", contracts.ErrInvalidArgument)
	}
	cleanRel, err := validateLogRelPath(transcriptRelPath)
	if err != nil {
		return nil, err
	}
	var out []byte
	s.mu.Lock()
	err = s.withRoot(func(root *os.Root) error {
		if lErr := rejectSymlinkParentsAndTarget(root, cleanRel); lErr != nil {
			return lErr
		}
		f, oErr := root.Open(cleanRel)
		if oErr != nil {
			return oErr
		}
		defer func() { _ = f.Close() }()
		info, stErr := f.Stat()
		if stErr != nil {
			return fmt.Errorf("stat task transcript %q: %w", cleanRel, stErr)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: task transcript %q is not a regular file", contracts.ErrConfigInvalid, cleanRel)
		}
		raw, rErr := io.ReadAll(io.LimitReader(f, int64(s.maxTaskBytes)+1))
		if rErr != nil {
			return fmt.Errorf("read task transcript %q: %w", cleanRel, rErr)
		}
		out = raw
		return nil
	})
	s.mu.Unlock()
	return out, err
}

// ReadRawLogFile 在禁软链保护下读取指定原始 .log 文件（供缺失 .txt 时的存量即时清洗回退）。
func (s *TaskLogStore) ReadRawLogFile(logRelPath string) ([]byte, error) {
	return s.ReadTranscriptFile(logRelPath)
}

// TranscriptExists 检查配对 .txt 溯源文件是否存在于磁盘并返回其字节数。
func (s *TaskLogStore) TranscriptExists(transcriptRelPath string) (bool, int64, error) {
	if s == nil {
		return false, 0, fmt.Errorf("%w: task log store is nil", contracts.ErrInvalidArgument)
	}
	cleanRel, err := validateLogRelPath(transcriptRelPath)
	if err != nil {
		return false, 0, err
	}
	var (
		exists bool
		size   int64
	)
	s.mu.Lock()
	err = s.withRoot(func(root *os.Root) error {
		if lErr := rejectSymlinkParentsAndTarget(root, cleanRel); lErr != nil {
			if errors.Is(lErr, os.ErrNotExist) {
				return nil
			}
			return lErr
		}
		info, stErr := root.Lstat(cleanRel)
		if stErr != nil {
			if errors.Is(stErr, os.ErrNotExist) {
				return nil
			}
			return stErr
		}
		exists = true
		size = info.Size()
		return nil
	})
	s.mu.Unlock()
	return exists, size, err
}

// BaseDir 返回日志库受控根目录绝对路径（供单命令 PTY 超长临时脚本复用私有 tmp 子目录）。
func (s *TaskLogStore) BaseDir() string {
	if s == nil {
		return ""
	}
	return s.baseDir
}

// DeleteLog 安全删除单条任务的滚存日志文件及配对 .txt 溯源文件（不存在时视为幂等成功）。
func (s *TaskLogStore) DeleteLog(relPath string) error {
	if s == nil || strings.TrimSpace(relPath) == "" {
		return nil
	}
	cleanRel, err := validateLogRelPath(relPath)
	if err != nil {
		return err
	}
	targets := pairedTaskFilePaths(cleanRel)

	s.mu.Lock()
	defer s.mu.Unlock()

	err = s.withRoot(func(root *os.Root) error {
		for _, target := range targets {
			info, lErr := root.Lstat(target)
			if errors.Is(lErr, os.ErrNotExist) {
				continue
			}
			if lErr != nil {
				return lErr
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("%w: refuse to follow symlink log %q", contracts.ErrConfigInvalid, target)
			}
			if rErr := root.Remove(target); rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
				return rErr
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, target := range targets {
		s.removeFileSizeLocked(target)
		delete(s.taskState, target)
	}
	return nil
}

// DeleteSessionDir 删除归属 sessionID 的整个会话日志子目录 task-logs/<session_id>（不存在时视为幂等成功）。
func (s *TaskLogStore) DeleteSessionDir(sessionID string) error {
	if s == nil {
		return nil
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil
	}
	if !isSafePathSegment(sid) || sid == "_workspace" {
		return fmt.Errorf("%w: invalid session_id %q for log directory delete", contracts.ErrInvalidArgument, sessionID)
	}
	dirRel := path.Join("task-logs", sid)

	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.withRoot(func(root *os.Root) error {
		info, lErr := root.Lstat(dirRel)
		if errors.Is(lErr, os.ErrNotExist) {
			return nil
		}
		if lErr != nil {
			return lErr
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: refuse to delete symlink session log dir %q", contracts.ErrConfigInvalid, dirRel)
		}
		return root.RemoveAll(dirRel)
	})
	if err != nil {
		return err
	}

	prefix := dirRel + "/"
	for p := range s.fileSizes {
		if strings.HasPrefix(p, prefix) {
			s.removeFileSizeLocked(p)
			delete(s.taskState, p)
		}
	}
	delete(s.sessionBytes, sid)
	return nil
}

// ==============================
// 流式 UTF-8 边界安全脱敏器（StreamSanitizer）
// ==============================

// StreamSanitizer 为单个任务维护有状态的流式字节脱敏器。
//
// 每次调用 [StreamSanitizer.Write] 均按以下确定性管道处理：
//  1. 拼合前次未闭合的 UTF-8 多字节残片与跨块敏感令牌滑窗；
//  2. 仅保留末尾未闭合 UTF-8 字节（最多 3 字节）与可能跨块的敏感前缀/值尾部（常规交互提示符零延迟直出）；
//  3. 依次执行：会话级 MCP 精确令牌掩码 -> [redact.SanitizeSecretsWithoutEmail]（保留邮箱）-> 注入的 [contracts.LogTextSanitizer]。
//
// 返回的字节切片可直接同步写入内存 [ByteRingBuffer] 与磁盘 [TaskLogStore]，确保两者累计 offset 1:1 严格对齐。
type StreamSanitizer struct {
	sessionID    string
	secretLookup func(sessionID string) []string
	textHook     contracts.LogTextSanitizer

	mu          sync.Mutex
	held        []byte // 跨块暂存的敏感前缀/值或未闭合 UTF-8 残片
	redactingKV bool   // 当单条超长敏感值超过 hold 上限时，持续吞并后续非分隔字符直到值结束
}

// NewStreamSanitizer 为指定会话构造独立的流式脱敏器实例。
func NewStreamSanitizer(sessionID string, secretLookup func(sessionID string) []string, textHook contracts.LogTextSanitizer) *StreamSanitizer {
	return &StreamSanitizer{
		sessionID:    strings.TrimSpace(sessionID),
		secretLookup: secretLookup,
		textHook:     textHook,
	}
}

// Write 接收原始字节分片并返回可立即安全落盘与广播的脱敏 UTF-8 字节切片。
func (s *StreamSanitizer) Write(chunk []byte) []byte {
	if s == nil || len(chunk) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// 若前一块处于超长敏感值吞并模式，先消费完剩余值字符直至分隔符出现。
	if s.redactingKV {
		idx := indexSecretValueDelimiter(chunk)
		if idx < 0 {
			return nil
		}
		s.redactingKV = false
		chunk = chunk[idx:]
		if len(chunk) == 0 {
			return nil
		}
	}

	var buf []byte
	if len(s.held) > 0 {
		buf = make([]byte, len(s.held)+len(chunk))
		copy(buf, s.held)
		copy(buf[len(s.held):], chunk)
		s.held = nil
	} else {
		buf = chunk
	}

	// 1. 分离尾部未闭合的多字节 UTF-8 残片（最多 3 字节）。
	incompleteUTF8 := trailingIncompleteUTF8Len(buf)
	validBytes := buf[:len(buf)-incompleteUTF8]
	utf8Tail := buf[len(buf)-incompleteUTF8:]

	if len(validBytes) == 0 {
		s.held = append([]byte(nil), utf8Tail...)
		return nil
	}

	validStr := string(validBytes)
	secrets := s.currentSecrets()

	// 2. 判断末尾是否包含可能跨块拆分的敏感键名/令牌前缀/进行中敏感值/未闭合 PEM 块。
	holdChars, overflowSecretVal := computeSecretHoldSuffix(validStr, secrets)
	if overflowSecretVal {
		// 单个敏感值超过最大挂起上限：立即脱敏已收部分并进入吞并态，防止后续块泄漏尾部。
		sanitized := s.sanitizeText(validStr, secrets)
		s.redactingKV = true
		if len(utf8Tail) > 0 {
			s.held = append([]byte(nil), utf8Tail...)
		}
		return []byte(sanitized)
	}

	emitStr := validStr[:len(validStr)-holdChars]
	holdStr := validStr[len(validStr)-holdChars:]

	if len(holdStr) > 0 || len(utf8Tail) > 0 {
		nextHeld := make([]byte, len(holdStr)+len(utf8Tail))
		copy(nextHeld, holdStr)
		copy(nextHeld[len(holdStr):], utf8Tail)
		s.held = nextHeld
	}

	if emitStr == "" {
		return nil
	}
	return []byte(s.sanitizeText(emitStr, secrets))
}

// Flush 强制脱敏并吐出当前挂起的全部尾部字节（用于任务退出或流终止收尾）。
func (s *StreamSanitizer) Flush() []byte {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	s.redactingKV = false
	if len(s.held) == 0 {
		return nil
	}
	rem := s.held
	s.held = nil
	secrets := s.currentSecrets()
	return []byte(s.sanitizeText(string(rem), secrets))
}

func (s *StreamSanitizer) currentSecrets() []string {
	if s.secretLookup == nil || s.sessionID == "" {
		return nil
	}
	raw := s.secretLookup(s.sessionID)
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, tok := range raw {
		if trimmed := strings.TrimSpace(tok); len(trimmed) >= 4 {
			out = append(out, trimmed)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return len(out[i]) > len(out[j])
	})
	return out
}

func (s *StreamSanitizer) sanitizeText(text string, secrets []string) string {
	out := text
	// 1. 精确掩码当前会话注册的 MCP Bearer Token 等精确密钥。
	for _, tok := range secrets {
		if strings.Contains(out, tok) {
			out = strings.ReplaceAll(out, tok, redact.Placeholder)
		}
	}
	// 2. 终端专用敏感凭据脱敏（覆盖 VERDOR_MCP_TOKEN/Bearer/sk- 等，且绝不误伤邮箱地址）。
	out, _ = redact.SanitizeSecretsWithoutEmail(out)
	// 3. 注入的虚拟路径翻译与附加脱敏钩子。
	if s.textHook != nil {
		out = s.textHook(s.sessionID, out)
	}
	return out
}

// ==============================
// 私有存储安全校验、配额淘汰与跨块敏感前缀检测
// ==============================

type evictedLogItem struct {
	taskID  string
	relPath string
}

var (
	// 敏感键名/请求头/令牌前缀小写表（用于检测跨 chunk 拆分的键名前缀或进行中的敏感值）。
	secretKeywordPrefixes = []string{
		"verdor_mcp_token",
		"mcp_token",
		"access_token",
		"refresh_token",
		"id_token",
		"api_key",
		"apikey",
		"client_secret",
		"session_token",
		"oauth_token",
		"password",
		"passwd",
		"secret",
		"webhook_secret",
		"pairing_code",
		"pairingcode",
		"auth_code",
		"authcode",
		"code_verifier",
		"codeverifier",
		"ticket",
		"private_key",
		"x-verdor-token",
		"x-api-key",
		"authorization",
		"proxy-authorization",
		"set-cookie",
		"cookie",
		"bearer",
		"basic",
		"vhub",
		"sk-",
		"ghp_",
		"gho_",
		"ghu_",
		"ghs_",
		"ghr_",
		"github_pat_",
		"ya29.",
		"aiza",
		"akia",
		"eyj",
		"-----begin",
	}

	// 检测末行尾部正在进行的敏感表达式（如 VERDOR_MCP_TOKEN=xxx / Authorization: Bearer xxx / sk-xxx）。
	// 依据 design/0104 P0-06：键值对与认证头的值段必须至少包含 1 个非空白字符（'+' 而非 '*'），
	// 严禁把无换行的交互提示符（如 "Password: "、"Secret: "）挂起导致交互式 PTY 白屏死锁。
	reTrailingActiveSecret = regexp.MustCompile(
		`(?i)(?:\b(?:Authorization|Proxy-Authorization|x-api-key|x-verdor-token|(?:Set-)?Cookie)\s*:\s*[^\s\r\n][^\r\n]*|` +
			`\b(?:Bearer|Basic)\s+[^\s"',;)\]}]+|` +
			`\b(?:access_token|refresh_token|id_token|api_key|apikey|client_secret|session_token|oauth_token|verdor_mcp_token|mcp_token|password|passwd|secret|webhook_secret|pairing_code|pairingCode|auth_code|authCode|code_verifier|codeVerifier|ticket|private_key|x-verdor-token)"?\s*[:=]\s*"?[^\s"',;&}\]]+|` +
			`[?&](?:token|access_token|api_key|apikey|key|auth|secret)=[^&\s"'<>#)\]}]+|` +
			`\b(?:vhub[a-z]?_|sk-|gh[opusr]_|github_pat_|ya29\.|AIza|AKIA|eyJ)[A-Za-z0-9._-]*)$`,
	)
)

// computeSecretHoldSuffix 计算 validStr 末尾需要暂存至下一块拼合的字节数。
// 返回 (holdBytes, overflowSecretVal)；普通不含潜在敏感前缀的流式文本返回 (0, false) 以保证零延迟透出。
func computeSecretHoldSuffix(validStr string, sessionSecrets []string) (int, bool) {
	if validStr == "" {
		return 0, false
	}

	// 1. 检测未闭合 PEM 私钥块（跨多行）。
	if beginIdx := strings.LastIndex(validStr, "-----BEGIN "); beginIdx >= 0 {
		tail := validStr[beginIdx:]
		if !strings.Contains(tail, "-----END ") {
			if len(tail) <= maxPEMHoldBytes {
				return len(tail), false
			}
		}
	}

	// 2. 以 \n 或 \r 结尾的完整行直接放行，不再挂起。
	lastByte := validStr[len(validStr)-1]
	if lastByte == '\n' || lastByte == '\r' {
		return 0, false
	}

	lineStart := strings.LastIndexAny(validStr, "\r\n") + 1
	lastLine := validStr[lineStart:]
	hold := 0

	// 3. 检测精确会话密钥的尾部部分前缀匹配（如密钥为 "tok_secret_1"，末行以 "tok_sec" 结尾）。
	for _, secret := range sessionSecrets {
		maxCheck := min(len(secret)-1, len(lastLine))
		for k := maxCheck; k >= 1; k-- {
			if strings.HasSuffix(lastLine, secret[:k]) {
				if k > hold {
					hold = k
				}
				break
			}
		}
	}

	// 4. 检测正在流式输出的敏感键值/请求头/前缀令牌（如 VERDOR_MCP_TOKEN=abc 或 Bearer sk-ant-）。
	if loc := reTrailingActiveSecret.FindStringIndex(lastLine); loc != nil {
		matchLen := len(lastLine) - loc[0]
		if matchLen > maxSecretHoldBytes {
			return 0, true
		}
		if matchLen > hold {
			hold = matchLen
		}
	}

	// 5. 检测末尾词素是否本身是某个敏感键名/令牌前缀的未闭合前缀（如 "VERDOR_MCP_"、"Authoriz"、"sk"）。
	tokStart := len(lastLine)
	for tokStart > 0 {
		b := lastLine[tokStart-1]
		if b == ' ' || b == '\t' || b == '"' || b == '\'' || b == ',' || b == ';' || b == '(' || b == ')' || b == '[' || b == ']' || b == '{' || b == '}' || b == '&' || b == '?' {
			break
		}
		tokStart--
	}
	if tokStart < len(lastLine) {
		tailTok := strings.ToLower(lastLine[tokStart:])
		// 仅对长度 >= 2 且不超过上限的词素执行前缀匹配，避免单字符常态挂起交互提示符。
		if len(tailTok) >= 2 && len(tailTok) <= 32 {
			for _, kw := range secretKeywordPrefixes {
				if strings.HasPrefix(kw, tailTok) {
					if len(tailTok) > hold {
						hold = len(tailTok)
					}
					break
				}
			}
		}
	}

	// 确保切片位置恰好落在有效 UTF-8 边界上。
	if hold > len(validStr) {
		hold = len(validStr)
	}
	for hold > 0 && hold < len(validStr) && !utf8.RuneStart(validStr[len(validStr)-hold]) {
		hold++
	}
	return hold, false
}

func indexSecretValueDelimiter(b []byte) int {
	return bytes.IndexAny(b, " \t\r\n\"',;&)}]")
}

func ensureSafeBaseDir(baseDir string) error {
	info, err := os.Lstat(baseDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(baseDir, logDirPerm); mkErr != nil {
				return fmt.Errorf("create task log base dir %q: %w", baseDir, mkErr)
			}
			_ = os.Chmod(baseDir, logDirPerm)
			return nil
		}
		return fmt.Errorf("stat task log base dir %q: %w", baseDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: task log base dir %q must not be a symlink", contracts.ErrConfigInvalid, baseDir)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: task log base dir %q is not a directory", contracts.ErrConfigInvalid, baseDir)
	}
	if info.Mode().Perm()&0o077 != 0 {
		_ = os.Chmod(baseDir, logDirPerm)
	}
	return nil
}

func (s *TaskLogStore) withRoot(fn func(root *os.Root) error) error {
	if err := ensureSafeBaseDir(s.baseDir); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.baseDir)
	if err != nil {
		return fmt.Errorf("open task log root %q: %w", s.baseDir, err)
	}
	defer func() { _ = root.Close() }()
	return fn(root)
}

func isSafePathSegment(seg string) bool {
	if seg == "" || seg == "." || seg == ".." {
		return false
	}
	if strings.ContainsAny(seg, `/\`+"\x00") {
		return false
	}
	return true
}

func validateLogRelPath(relPath string) (string, error) {
	trimmed := strings.TrimSpace(relPath)
	if trimmed == "" {
		return "", fmt.Errorf("%w: log relative path is required", contracts.ErrInvalidArgument)
	}
	if filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, `\`) || strings.Contains(trimmed, `\`) || strings.ContainsRune(trimmed, '\x00') {
		return "", fmt.Errorf("%w: unsafe log relative path %q", contracts.ErrInvalidArgument, relPath)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || !strings.HasPrefix(cleaned, "task-logs/") {
		return "", fmt.Errorf("%w: log path %q escapes task-logs root", contracts.ErrInvalidArgument, relPath)
	}
	for _, part := range strings.Split(cleaned, "/") {
		if !isSafePathSegment(part) {
			return "", fmt.Errorf("%w: invalid segment in log path %q", contracts.ErrInvalidArgument, relPath)
		}
	}
	return cleaned, nil
}

func ensureRelParentDirs(root *os.Root, dirRel string) error {
	parts := strings.Split(dirRel, "/")
	cur := ""
	for _, p := range parts {
		if cur == "" {
			cur = p
		} else {
			cur = cur + "/" + p
		}
		info, err := root.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := root.Mkdir(cur, logDirPerm); mkErr != nil {
				return fmt.Errorf("mkdir %q: %w", cur, mkErr)
			}
			_ = root.Chmod(cur, logDirPerm)
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat dir %q: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: log parent directory %q must not be a symlink", contracts.ErrConfigInvalid, cur)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: log parent path %q is not a directory", contracts.ErrConfigInvalid, cur)
		}
	}
	return nil
}

func rejectSymlinkTarget(root *os.Root, relPath string) error {
	info, err := root.Lstat(relPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("lstat %q: %w", relPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: task log %q must not be a symlink", contracts.ErrConfigInvalid, relPath)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: task log %q must be a regular file", contracts.ErrConfigInvalid, relPath)
	}
	return nil
}

func rejectSymlinkParentsAndTarget(root *os.Root, relPath string) error {
	parts := strings.Split(path.Dir(relPath), "/")
	cur := ""
	for _, p := range parts {
		if cur == "" {
			cur = p
		} else {
			cur = cur + "/" + p
		}
		info, err := root.Lstat(cur)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: log parent directory %q must not be a symlink", contracts.ErrConfigInvalid, cur)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: log parent path %q is not a directory", contracts.ErrConfigInvalid, cur)
		}
	}
	info, err := root.Lstat(relPath)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: task log %q must not be a symlink", contracts.ErrConfigInvalid, relPath)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: task log %q must be a regular file", contracts.ErrConfigInvalid, relPath)
	}
	return nil
}

func (s *TaskLogStore) rollTruncateFileLocked(root *os.Root, relPath string, diskSize uint64) (uint64, error) {
	keep := min(diskSize, s.retainTaskBytes)
	f, err := root.Open(relPath)
	if err != nil {
		return 0, fmt.Errorf("open task log %q for roll truncate: %w", relPath, err)
	}
	tail := make([]byte, keep)
	startPos := int64(diskSize - keep)
	n, rErr := f.ReadAt(tail, startPos)
	_ = f.Close()
	if rErr != nil && !errors.Is(rErr, io.EOF) {
		return 0, fmt.Errorf("read tail of task log %q: %w", relPath, rErr)
	}
	tail = tail[:n]

	// 严格对齐 UTF-8 字符边界，避免把首部多字节汉字从中间截断。
	skip := advanceUTF8BoundaryStart(tail)
	if skip < len(tail) {
		tail = tail[skip:]
	}

	tmpRel := relPath + ".tmp"
	if err := rejectSymlinkTarget(root, tmpRel); err != nil {
		return 0, err
	}
	tf, err := root.OpenFile(tmpRel, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, logFilePerm)
	if err != nil {
		return 0, fmt.Errorf("create temp roll file %q: %w", tmpRel, err)
	}
	_ = tf.Chmod(logFilePerm)
	if _, err := tf.Write(tail); err != nil {
		_ = tf.Close()
		_ = root.Remove(tmpRel)
		return 0, fmt.Errorf("write temp roll file %q: %w", tmpRel, err)
	}
	if err := tf.Close(); err != nil {
		_ = root.Remove(tmpRel)
		return 0, fmt.Errorf("close temp roll file %q: %w", tmpRel, err)
	}
	if err := root.Rename(tmpRel, relPath); err != nil {
		_ = root.Remove(tmpRel)
		return 0, fmt.Errorf("rename temp roll file %q -> %q: %w", tmpRel, relPath, err)
	}
	return uint64(len(tail)), nil
}

func (s *TaskLogStore) scanExistingSizes() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.withRoot(func(root *os.Root) error {
		if _, err := root.Lstat("task-logs"); errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fs.WalkDir(root.FS(), "task-logs", func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if d.IsDir() || d.Type()&os.ModeSymlink != 0 || (!strings.HasSuffix(p, ".log") && !strings.HasSuffix(p, ".txt")) {
				return nil
			}
			info, infoErr := d.Info()
			if infoErr != nil || !info.Mode().IsRegular() {
				return nil
			}
			s.recordFileSizeLocked(p, info.Size())
			return nil
		})
	})
}

func extractSessionBucketFromRelPath(relPath string) string {
	parts := strings.Split(relPath, "/")
	if len(parts) == 3 && parts[0] == "task-logs" && parts[1] != "_workspace" {
		return parts[1]
	}
	return ""
}

func extractTaskIDFromRelPath(relPath string) string {
	base := path.Base(relPath)
	base = strings.TrimSuffix(base, ".log")
	base = strings.TrimSuffix(base, ".txt")
	return base
}

func taskStemFromRelPath(relPath string) string {
	if strings.HasSuffix(relPath, ".log") {
		return strings.TrimSuffix(relPath, ".log")
	}
	if strings.HasSuffix(relPath, ".txt") {
		return strings.TrimSuffix(relPath, ".txt")
	}
	return relPath
}

func pairedTaskFilePaths(cleanRel string) []string {
	switch {
	case strings.HasSuffix(cleanRel, ".log"):
		return []string{cleanRel, strings.TrimSuffix(cleanRel, ".log") + ".txt"}
	case strings.HasSuffix(cleanRel, ".txt"):
		return []string{cleanRel, strings.TrimSuffix(cleanRel, ".txt") + ".log"}
	default:
		return []string{cleanRel}
	}
}

func trimToValidUTF8Prefix(b []byte, maxBytes int) []byte {
	if maxBytes <= 0 || len(b) == 0 {
		return nil
	}
	if len(b) <= maxBytes {
		return b
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(b[cut]) {
		cut--
	}
	if cut == 0 {
		return nil
	}
	return b[:cut]
}

func (s *TaskLogStore) recordFileSizeLocked(relPath string, newSize int64) {
	oldSize := s.fileSizes[relPath]
	delta := newSize - oldSize
	s.fileSizes[relPath] = newSize
	s.globalBytes += delta
	if sid := extractSessionBucketFromRelPath(relPath); sid != "" {
		s.sessionBytes[sid] += delta
	}
}

func (s *TaskLogStore) removeFileSizeLocked(relPath string) {
	oldSize, ok := s.fileSizes[relPath]
	if !ok {
		return
	}
	delete(s.fileSizes, relPath)
	s.globalBytes -= oldSize
	if s.globalBytes < 0 {
		s.globalBytes = 0
	}
	if sid := extractSessionBucketFromRelPath(relPath); sid != "" {
		s.sessionBytes[sid] -= oldSize
		if s.sessionBytes[sid] <= 0 {
			delete(s.sessionBytes, sid)
		}
	}
}

func (s *TaskLogStore) isTaskActiveSafe(taskID string) bool {
	s.cbMu.RLock()
	fn := s.isTaskActive
	s.cbMu.RUnlock()
	if fn == nil {
		return false
	}
	return fn(taskID)
}

func (s *TaskLogStore) notifyEvicted(items []evictedLogItem) {
	if len(items) == 0 {
		return
	}
	s.cbMu.RLock()
	fn := s.onLogEvicted
	s.cbMu.RUnlock()
	if fn == nil {
		return
	}
	for _, item := range items {
		fn(item.taskID, item.relPath)
	}
}

type lruCandidate struct {
	stem    string
	relPath string   // 主通知路径（优先 .log）
	paths   []string // 同一 task_id 成对归属的磁盘文件（.log 与 .txt）
	taskID  string
	session string
	size    int64
	modTime time.Time
}

func (s *TaskLogStore) enforceQuotasLocked(root *os.Root, excludeTaskID string) []evictedLogItem {
	// 快速路径：单会话与全节点均未超限时零目录扫描。
	overGlobal := s.globalBytes > int64(s.globalQuotaBytes)
	var overSessions map[string]bool
	for sid, bytesUsed := range s.sessionBytes {
		if bytesUsed > int64(s.sessionQuotaBytes) {
			if overSessions == nil {
				overSessions = make(map[string]bool)
			}
			overSessions[sid] = true
		}
	}
	if !overGlobal && len(overSessions) == 0 {
		return nil
	}

	grouped := make(map[string]*lruCandidate, len(s.fileSizes))
	for relPath, sz := range s.fileSizes {
		tid := extractTaskIDFromRelPath(relPath)
		if tid == excludeTaskID || s.isTaskActiveSafe(tid) {
			continue
		}
		info, err := root.Lstat(relPath)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		stem := taskStemFromRelPath(relPath)
		cand := grouped[stem]
		if cand == nil {
			cand = &lruCandidate{
				stem:    stem,
				relPath: relPath,
				taskID:  tid,
				session: extractSessionBucketFromRelPath(relPath),
				modTime: info.ModTime(),
			}
			grouped[stem] = cand
		}
		if strings.HasSuffix(relPath, ".log") {
			cand.relPath = relPath
		}
		cand.paths = append(cand.paths, relPath)
		cand.size += sz
		if info.ModTime().After(cand.modTime) {
			cand.modTime = info.ModTime()
		}
	}

	candidates := make([]*lruCandidate, 0, len(grouped))
	for _, cand := range grouped {
		sort.Strings(cand.paths)
		candidates = append(candidates, cand)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].modTime.Equal(candidates[j].modTime) {
			return candidates[i].modTime.Before(candidates[j].modTime)
		}
		return candidates[i].stem < candidates[j].stem
	})

	var evicted []evictedLogItem
	evictedSet := make(map[string]bool)

	removePair := func(c *lruCandidate) bool {
		removedAny := false
		for _, p := range c.paths {
			if err := root.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
				continue
			}
			s.removeFileSizeLocked(p)
			delete(s.taskState, p)
			removedAny = true
		}
		return removedAny
	}

	// 1. 先按 LRU 成对淘汰超配额会话下的最早终态任务（.log + .txt）。
	for _, c := range candidates {
		if c.session == "" || !overSessions[c.session] {
			continue
		}
		if s.sessionBytes[c.session] <= int64(s.sessionQuotaBytes) {
			continue
		}
		if !removePair(c) {
			continue
		}
		evictedSet[c.stem] = true
		evicted = append(evicted, evictedLogItem{taskID: c.taskID, relPath: c.relPath})
	}

	// 2. 若全节点配额仍超限，继续按全局 LRU 成对淘汰最早终态任务（.log + .txt）。
	for _, c := range candidates {
		if s.globalBytes <= int64(s.globalQuotaBytes) {
			break
		}
		if evictedSet[c.stem] {
			continue
		}
		if !removePair(c) {
			continue
		}
		evictedSet[c.stem] = true
		evicted = append(evicted, evictedLogItem{taskID: c.taskID, relPath: c.relPath})
	}
	return evicted
}

func normalizeHistoryWindow(requested uint64) uint64 {
	if requested == 0 {
		return DefaultHistoryTailBytes
	}
	if requested > MaxHistoryReadBytes {
		return MaxHistoryReadBytes
	}
	return requested
}
