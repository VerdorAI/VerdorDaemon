package background

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/charmbracelet/x/xpty"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有任务模型、异步日志写盘器与 PTY 生命周期
// ==============================

const (
	maxPrePromoteBytes        = 64 << 10        // 10s 晋升门禁前的单任务首段脱敏输出暂存上限（64 KiB）
	maxInMemoryTimelineEvents = 500             // 无 SQLite 仓储时的内存时间线事件保留上限
	logPersistThrottle        = 5 * time.Second // 运行中任务 log_size_bytes 回写 SQLite 的节流间隔
	sessionTaskRetentionCap   = 200             // 单会话保留的终态任务历史上限
	workspaceTaskRetentionCap = 50              // 单工作区保留的终态用户终端历史上限

	// 终态任务内存环形缓冲缩容上限（64 KiB），既立即归还 2 MiB 堆内存，又完整保护 authPtyTaskKind 退出尾部 1024B 摘要读取（BUG 0202）。
	exitedTaskRingKeepBytes = 64 * 1024
	// 内存中最多保留的无订阅终态历史任务数与留存时长（BUG 0202）。
	maxRetainedExitedTasks = 32
	exitedTaskRetentionTTL = 30 * time.Minute
)

// pruneExitedTasks 在持有 m.mu 写锁下按 TTL 与数量上限淘汰内存中无活跃订阅者的终态任务（BUG 0202）。
func (m *BackgroundManager) pruneExitedTasks(nowMs int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.pruneExitedTasksLocked(nowMs)
	m.mu.Unlock()
}

// pruneExitedTasksLocked 必须在调用方已持有 m.mu.Lock() 时调用；严守 m.mu -> task.mu 锁序，
// 统一使用 !IsTaskStatusActive(t.status) 保护 RUNNING 与 SCHEDULED 任务及有活跃订阅者任务不被误淘汰（BUG 0202）。
func (m *BackgroundManager) pruneExitedTasksLocked(nowMs int64) {
	if m == nil || len(m.tasks) == 0 {
		return
	}
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	type exitedCandidate struct {
		id        string
		updatedMs int64
	}

	ttlCutoff := nowMs - exitedTaskRetentionTTL.Milliseconds()
	var remaining []exitedCandidate
	for id, t := range m.tasks {
		if t == nil {
			delete(m.tasks, id)
			continue
		}
		if _, heldByACP := m.acpHandles[id]; heldByACP {
			continue
		}
		t.mu.RLock()
		evictable := !IsTaskStatusActive(t.status) && len(t.subs) == 0
		updatedMs := t.updatedUnixMs
		t.mu.RUnlock()
		if !evictable {
			continue
		}
		if exitedTaskRetentionTTL > 0 && updatedMs > 0 && updatedMs < ttlCutoff {
			delete(m.tasks, id)
			continue
		}
		remaining = append(remaining, exitedCandidate{id: id, updatedMs: updatedMs})
	}
	if len(remaining) <= maxRetainedExitedTasks {
		return
	}
	slices.SortFunc(remaining, func(a, b exitedCandidate) int {
		if a.updatedMs != b.updatedMs {
			return cmp.Compare(a.updatedMs, b.updatedMs)
		}
		return strings.Compare(a.id, b.id)
	})
	overflow := len(remaining) - maxRetainedExitedTasks
	for i := 0; i < overflow; i++ {
		delete(m.tasks, remaining[i].id)
	}
}

type backgroundSubscriber struct {
	id       uint64                             // 订阅者唯一递增标识
	clientID string                             // 来源客户端标识（x-verdor-client-id）
	ch       chan *corev1.BackgroundServerFrame // 面向单个 WatchBackground 写协程的有界帧队列
	closed   atomic.Bool                        // 标记订阅者是否已注销退出，避免继续投递帧
}

type spawnSpec struct {
	scope            corev1.TaskScope        // 任务作用域（工作区级或会话级）
	category         corev1.TaskCategory     // 任务物理类别（USER_PTY / AGENT_PTY / USER_QUICK_SHELL）
	sourceEngine     string                  // 来源引擎标识（如 "local"）
	sessionID        string                  // 所属会话 ID（仅会话级任务非空）
	workspaceRoot    string                  // 任务归属顶层工作区根目录
	workingDir       string                  // 可选显式子进程 cmd.Dir（为空时沿用 workspaceRoot）
	command          string                  // 待启动可执行命令或 Shell 路径（execPath）
	displayCommand   string                  // 可选脱敏后的展示命令（为空时沿用 command）
	args             []string                // 命令参数列表
	env              []string                // 子进程环境变量列表
	cols             uint32                  // 初始终端列数
	rows             uint32                  // 初始终端行数
	title            string                  // 任务展示标题
	kind             string                  // 任务类型标识（如 user_pty / agent_pty / user_quick_shell / harness_auth_pty）
	initialOwner     string                  // 初始视口所有者客户端 ID
	quickShellSource corev1.QuickShellSource // 快捷终端触发来源（仅 USER_QUICK_SHELL）
	sourceMessageID  string                  // 可选触发代码块来源消息 ID
	sourceBlockIndex uint32                  // 可选触发代码块序号
	tempScriptPath   string                  // 可选超长命令临时脚本路径（pumpTask 退出时 defer 删除）
}

// taskLogWriter 为单个任务提供非阻塞合批的异步滚存落盘队列，
// 保证落盘字节与内存 ByteRingBuffer 严格 1:1 对齐且关闭/查询时可确定性排空。
type taskLogWriter struct {
	store     *TaskLogStore
	relPath   string
	onAppended func(res LogAppendResult, forcePersist bool)

	mu         sync.Mutex
	pending    [][]byte
	flushWait  []chan struct{}
	closed     bool
	notify     chan struct{}
	done       chan struct{}
}

func newTaskLogWriter(store *TaskLogStore, relPath string, onAppended func(res LogAppendResult, forcePersist bool)) *taskLogWriter {
	w := &taskLogWriter{
		store:      store,
		relPath:    relPath,
		onAppended: onAppended,
		notify:     make(chan struct{}, 1),
		done:       make(chan struct{}),
	}
	go w.loop()
	return w
}

func (w *taskLogWriter) enqueue(chunk []byte) {
	if w == nil || len(chunk) == 0 {
		return
	}
	cp := make([]byte, len(chunk))
	copy(cp, chunk)

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.pending = append(w.pending, cp)
	w.mu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}
}

func (w *taskLogWriter) flush(ctx context.Context) {
	if w == nil {
		return
	}
	waitCh := make(chan struct{})
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		select {
		case <-w.done:
		case <-ctx.Done():
		}
		return
	}
	w.flushWait = append(w.flushWait, waitCh)
	w.mu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}

	select {
	case <-waitCh:
	case <-w.done:
	case <-ctx.Done():
	}
}

func (w *taskLogWriter) isClosed() bool {
	if w == nil {
		return true
	}
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	return closed
}

func (w *taskLogWriter) closeAndWait() {
	if w == nil {
		return
	}
	w.mu.Lock()
	already := w.closed
	w.closed = true
	w.mu.Unlock()

	if !already {
		select {
		case w.notify <- struct{}{}:
		default:
		}
	}
	<-w.done
}

func (w *taskLogWriter) loop() {
	defer close(w.done)

	var (
		lastPersist        time.Time
		persistedTruncated bool
		lastEarliestOffset uint64
	)
	for {
		w.mu.Lock()
		batch := w.pending
		w.pending = nil
		waiters := w.flushWait
		w.flushWait = nil
		closed := w.closed
		w.mu.Unlock()

		if len(batch) > 0 {
			combined := joinByteChunks(batch)
			if res, err := w.store.Append(w.relPath, combined); err == nil && w.onAppended != nil {
				now := time.Now()
				// 发生头部滚动截断（首次截断或后续再次滚动推进 earliestOffset）时立即刷盘 SQLite，
				// 消除 5 秒节流窗口内崩溃导致 log_size_bytes 与 is_log_truncated 失准的风险。
				rolledNow := res.Truncated && (!persistedTruncated || res.EarliestOffset > lastEarliestOffset)
				shouldPersist := closed || rolledNow || lastPersist.IsZero() || now.Sub(lastPersist) >= logPersistThrottle
				if shouldPersist {
					lastPersist = now
					if res.Truncated {
						persistedTruncated = true
						lastEarliestOffset = res.EarliestOffset
					}
				}
				w.onAppended(res, shouldPersist)
			}
		}

		for _, ch := range waiters {
			close(ch)
		}

		if closed {
			// 再次检查确保无残留批次后退出。
			w.mu.Lock()
			empty := len(w.pending) == 0 && len(w.flushWait) == 0
			w.mu.Unlock()
			if empty {
				return
			}
			continue
		}

		<-w.notify
	}
}

func joinByteChunks(chunks [][]byte) []byte {
	if len(chunks) == 1 {
		return chunks[0]
	}
	total := 0
	for _, c := range chunks {
		total += len(c)
	}
	out := make([]byte, 0, total)
	for _, c := range chunks {
		out = append(out, c...)
	}
	return out
}

// managedTask 封装单个受管 PTY、ACP 代管只读终端或外部观测任务的句柄、环形输出缓冲、
// 流式脱敏器、订阅列表与可变运行态。
// 锁序红线：task.ioMu -> m.mu -> task.mu（绝不允许反向加锁）。
type managedTask struct {
	id               string                  // 任务全局唯一标识
	sessionID        string                  // 归属会话 ID
	workspaceRoot    string                  // 任务归属工作区根目录
	workingDir       string                  // 实际子进程启动目录
	scope            corev1.TaskScope        // 任务生命周期作用域
	category         corev1.TaskCategory     // 任务物理归属分类
	logFormat        corev1.TaskLogFormat    // 日志承载格式（ANSI 字节流或结构化时间线）
	kind             string                  // 任务类型标签
	command          string                  // 启动命令摘要（快捷终端保存脱敏后的用户命令）
	quickShellSource corev1.QuickShellSource // 快捷终端触发来源
	sourceMessageID  string                  // 快捷终端来源消息 ID
	sourceBlockIndex uint32                  // 快捷终端来源代码块序号
	tempScriptPath   string                  // 超长快捷命令的 0600 临时脚本绝对路径
	createdUnixMs    int64                   // 创建时间戳（Unix 毫秒）
	isObserved       bool                    // 是否为外部引擎观测任务（无宿主子进程句柄）

	pty               xpty.Pty           // 底层跨平台伪终端句柄（仅 USER_PTY / AGENT_PTY / USER_QUICK_SHELL 非空）
	cmd               *exec.Cmd          // 启动的子进程命令实例（托管进程非空）
	pid               int                // 子进程 PID
	pgid              int                // 子进程所属进程组 PGID
	ring              *ByteRingBuffer    // 累计字节偏移量环形输出缓冲区
	sanitizer         *StreamSanitizer   // 每任务独立流式 UTF-8 脱敏器
	acpOut            *acpOutputBuffer   // 仅 ACP 代管终端使用：独立 OutputByteLimit UTF-8 头部截断缓冲
	transcriptCleaner *TranscriptCleaner // 仅 USER_QUICK_SHELL 使用：恒定 <=64 KiB 活动行流式增量清洗器

	ioMu              sync.Mutex            // 串行化输出脱敏、环形缓冲写入与落盘入队
	logRelPath        string                // 滚存日志相对路径（写入前固定或晋升时生成）
	logWriter         *taskLogWriter        // 懒启动的有界异步滚存写盘器
	transcriptRelPath string                // 配对洁净文本相对路径（.txt）
	transcriptWriter  *taskTranscriptWriter // 懒启动的异步洁净文本写盘器
	prePromoteBuf     []byte                // 未晋升前的 <=64 KiB 首段脱敏输出缓冲

	mu                    sync.RWMutex                     // 保护以下运行态字段与订阅表的读写锁
	title                 string                           // 任务展示标题
	sourceEngine          string                           // 来源引擎标识
	externalTaskID        string                           // 外部引擎任务或进程聚类 ID
	toolCallID            string                           // 关联工具调用 ID
	subagentID            string                           // 关联外部子代理 ID
	status                corev1.TaskStatus                // 当前任务运行状态
	statusReason          string                           // 状态收敛或日志淘汰原因码
	userStopping          bool                             // 标记用户已发起协议原生直停且尚未完全收敛（防止晚到终态误标失败）
	stoppedByUser         bool                             // 标记由用户主动经停止按钮/Ctrl+C 终止
	exitCode              int32                            // 子进程退出码
	hasExitCode           bool                             // 是否存在有效退出码
	exitSignal            string                           // 子进程终止信号（如 "killed" / "terminated"）
	cols                  uint32                           // 当前 PTY 列数
	rows                  uint32                           // 当前 PTY 行数
	viewportOwnerClientID string                           // 当前拥有终端视口调整权（resize）的客户端 ID
	detectedLocalURL      string                           // 自动探测到的本地预览地址
	scheduleMeta          *corev1.TaskScheduleMeta         // 可选定时/调度元数据
	logTruncated          bool                             // 滚存日志是否发生过截断
	logSizeBytes          uint64                           // 累计脱敏写入总字节偏移
	logEarliestOffset     uint64                           // 滚存文件当前保留的最早逻辑偏移
	transcriptAvailable   bool                             // 配对 .txt 洁净输出当前是否可读
	transcriptSizeBytes   uint64                           // 洁净输出累计字节数
	transcriptTotalLines  uint32                           // 洁净输出累计行数
	binaryOmitted         bool                             // 是否因前 8 KiB 二进制抽样超阈值省略正文
	updatedUnixMs         int64                            // 最近一次状态或尺寸变更时间戳（Unix 毫秒）
	finishedUnixMs        int64                            // 进入终态时间戳（活跃态为 0）
	promoted              bool                             // 是否已通过 10s 晋升门禁对外暴露
	promoteTimer          *time.Timer                      // 待触发的 10s 晋升定时器
	events                []*corev1.TaskTimelineEvent      // 无持久化层时的内存时间线事件兜底缓冲
	subs                  map[uint64]*backgroundSubscriber // 活跃订阅者集合
	done                  chan struct{}                    // 任务终态广播完成后的关闭信号通道
	doneOnce              sync.Once                        // 保证 done 仅关闭一次
	closeOnce             sync.Once                        // 保证 PTY 句柄仅关闭一次
}

func (t *managedTask) closeDone() {
	t.doneOnce.Do(func() {
		close(t.done)
	})
}

func (t *managedTask) isPromoted() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.promoted
}

func (t *managedTask) currentStatus() corev1.TaskStatus {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.status
}

func (t *managedTask) stopPromoteTimer() {
	t.mu.Lock()
	timer := t.promoteTimer
	t.promoteTimer = nil
	t.mu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func (t *managedTask) getLogEarliestOffset() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.logEarliestOffset
}

func (t *managedTask) summaryLocked() *corev1.BackgroundTaskSummary {
	var schedClone *corev1.TaskScheduleMeta
	if t.scheduleMeta != nil {
		if c, ok := proto.Clone(t.scheduleMeta).(*corev1.TaskScheduleMeta); ok {
			schedClone = c
		}
	}
	caps := ComputeTaskCapabilitiesForTask(t.category, t.status, schedClone, t.sourceEngine, t.externalTaskID)
	logSizeBytes := t.logSizeBytes
	if t.ring != nil {
		if latest := t.ring.LatestOffset(); latest > logSizeBytes {
			logSizeBytes = latest
		}
	}
	return &corev1.BackgroundTaskSummary{
		TaskId:                t.id,
		SessionId:             t.sessionID,
		WorkspaceRoot:         t.workspaceRoot,
		Scope:                 t.scope,
		Status:                t.status,
		Title:                 t.title,
		Kind:                  t.kind,
		Command:               t.command,
		Cols:                  t.cols,
		Rows:                  t.rows,
		ExitCode:              t.exitCode,
		ViewportOwnerClientId: t.viewportOwnerClientID,
		CreatedUnixMs:         t.createdUnixMs,
		UpdatedUnixMs:         t.updatedUnixMs,
		Category:              t.category,
		LogFormat:             t.logFormat,
		Capabilities:          caps,
		SourceEngine:          t.sourceEngine,
		ExternalTaskId:        t.externalTaskID,
		ToolCallId:            t.toolCallID,
		SubagentId:            t.subagentID,
		DetectedLocalUrl:      t.detectedLocalURL,
		ScheduleMeta:          schedClone,
		HasExitCode:           t.hasExitCode,
		LogTruncated:          t.logTruncated,
		LogSizeBytes:          logSizeBytes,
		FinishedUnixMs:        t.finishedUnixMs,
		StatusReason:          t.statusReason,
		WorkingDir:            t.workingDir,
		QuickShellSource:      t.quickShellSource,
		TranscriptAvailable:   t.transcriptAvailable,
		TranscriptSizeBytes:   t.transcriptSizeBytes,
		TranscriptTotalLines:  t.transcriptTotalLines,
		SourceMessageId:       t.sourceMessageID,
		SourceBlockIndex:      t.sourceBlockIndex,
	}
}

func (t *managedTask) summary() *corev1.BackgroundTaskSummary {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.summaryLocked()
}

func (t *managedTask) broadcast(frame *corev1.BackgroundServerFrame) {
	t.mu.RLock()
	subs := make([]*backgroundSubscriber, 0, len(t.subs))
	for _, sub := range t.subs {
		subs = append(subs, sub)
	}
	t.mu.RUnlock()

	for _, sub := range subs {
		if sub.closed.Load() {
			continue
		}
		select {
		case sub.ch <- frame:
		default:
			// 慢消费者队列已满时直接丢弃该帧，防止阻塞读取协程或其他健康订阅者。
		}
	}
}

func (t *managedTask) appendInMemoryEvent(ev *corev1.TaskTimelineEvent) {
	if ev == nil {
		return
	}
	cloned, ok := proto.Clone(ev).(*corev1.TaskTimelineEvent)
	if !ok || cloned == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = append(t.events, cloned)
	if len(t.events) > maxInMemoryTimelineEvents {
		t.events = append([]*corev1.TaskTimelineEvent(nil), t.events[len(t.events)-maxInMemoryTimelineEvents:]...)
	}
}

func (t *managedTask) listInMemoryEvents(limit int) []*corev1.TaskTimelineEvent {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if len(t.events) == 0 {
		return nil
	}
	src := t.events
	if limit > 0 && len(src) > limit {
		src = src[len(src)-limit:]
	}
	out := make([]*corev1.TaskTimelineEvent, 0, len(src))
	for _, ev := range src {
		if c, ok := proto.Clone(ev).(*corev1.TaskTimelineEvent); ok && c != nil {
			out = append(out, c)
		}
	}
	return out
}

// ensureLogWriterLocked 必须在持有 task.ioMu 时调用。
// 若此前写盘器已关闭或被置空，将按原 logRelPath 重新以追加模式启动新写盘器，保证复用槽持续落盘。
func (m *BackgroundManager) ensureLogWriterLocked(task *managedTask) *taskLogWriter {
	if task.logWriter != nil && !task.logWriter.isClosed() {
		return task.logWriter
	}
	logStore := m.getLogStore()
	if logStore == nil || task.kind == authPtyTaskKind {
		return nil
	}
	if task.logRelPath == "" {
		rel, err := RelPathForTask(task.sessionID, task.workspaceRoot, task.id)
		if err != nil {
			return nil
		}
		task.logRelPath = rel
	}
	relPath := task.logRelPath
	task.logWriter = newTaskLogWriter(logStore, relPath, func(res LogAppendResult, forcePersist bool) {
		task.mu.Lock()
		if res.TotalOffset > task.logSizeBytes {
			task.logSizeBytes = res.TotalOffset
		}
		task.logEarliestOffset = res.EarliestOffset
		if res.Truncated {
			task.logTruncated = true
		}
		task.mu.Unlock()

		if forcePersist {
			m.persistTaskMetaWithRelPath(context.Background(), task, relPath)
		}
	})
	return task.logWriter
}

func (m *BackgroundManager) ensureTranscriptWriterLocked(task *managedTask) *taskTranscriptWriter {
	if task.transcriptWriter != nil && !task.transcriptWriter.isClosed() {
		return task.transcriptWriter
	}
	logStore := m.getLogStore()
	if logStore == nil || task.kind == authPtyTaskKind {
		return nil
	}
	if task.transcriptRelPath == "" {
		if task.logRelPath == "" {
			rel, err := RelPathForTask(task.sessionID, task.workspaceRoot, task.id)
			if err != nil {
				return nil
			}
			task.logRelPath = rel
		}
		tRel, err := TranscriptRelPath(task.logRelPath)
		if err != nil {
			return nil
		}
		task.transcriptRelPath = tRel
	}
	task.transcriptWriter = newTaskTranscriptWriter(logStore, task.transcriptRelPath, logStore.maxTaskBytes, func(diskSize uint64, _ bool) {
		task.mu.Lock()
		task.transcriptAvailable = true
		if diskSize > task.transcriptSizeBytes {
			task.transcriptSizeBytes = diskSize
		}
		task.mu.Unlock()
	})
	return task.transcriptWriter
}

func (m *BackgroundManager) flushTaskTranscriptWriter(ctx context.Context, task *managedTask) {
	if task == nil {
		return
	}
	task.ioMu.Lock()
	w := task.transcriptWriter
	task.ioMu.Unlock()
	if w != nil {
		w.flush(ctx)
	}
}

func (m *BackgroundManager) flushTaskLogWriter(ctx context.Context, task *managedTask) {
	if task == nil {
		return
	}
	task.ioMu.Lock()
	w := task.logWriter
	task.ioMu.Unlock()
	if w != nil {
		w.flush(ctx)
	}
}

// ingestSanitizedOutputLocked 将已完成流式脱敏的同一份字节同步写入内存环形缓冲、异步磁盘落盘队列并广播，
// 保证内存环与磁盘文件累计 offset 1:1 严格对齐。调用前必须持有 task.ioMu。
func (m *BackgroundManager) ingestSanitizedOutputLocked(task *managedTask, sanitized []byte) {
	if len(sanitized) == 0 {
		return
	}
	offset := task.ring.Write(sanitized)
	detected := detectLocalURL(sanitized)
	nowMs := time.Now().UnixMilli()

	task.mu.Lock()
	if offset > task.logSizeBytes {
		task.logSizeBytes = offset
	}
	task.updatedUnixMs = nowMs
	if detected != "" && task.detectedLocalURL == "" {
		task.detectedLocalURL = detected
	}
	task.mu.Unlock()

	if w := m.ensureLogWriterLocked(task); w != nil {
		w.enqueue(sanitized)
	}

	if task.transcriptCleaner != nil {
		task.transcriptCleaner.Write(sanitized)
		st := task.transcriptCleaner.Stats()
		task.mu.Lock()
		task.transcriptTotalLines = st.TotalLines
		if st.TotalBytes > task.transcriptSizeBytes {
			task.transcriptSizeBytes = st.TotalBytes
		}
		task.binaryOmitted = st.BinaryOmitted
		if st.BinaryOmitted {
			task.transcriptAvailable = false
		}
		task.mu.Unlock()
	}

	frameData := make([]byte, len(sanitized))
	copy(frameData, sanitized)
	task.broadcast(&corev1.BackgroundServerFrame{
		TaskId:          task.id,
		Offset:          offset,
		TimestampUnixMs: nowMs,
		Event: &corev1.BackgroundServerFrame_PtyOutput{
			PtyOutput: &corev1.PtyOutputEvent{Data: frameData},
		},
	})
}

// ingestTaskOutput 对原始输出执行流式脱敏后同步写入内存环与磁盘滚存队列。
func (m *BackgroundManager) ingestTaskOutput(task *managedTask, raw []byte) {
	if task == nil || len(raw) == 0 {
		return
	}
	task.ioMu.Lock()
	defer task.ioMu.Unlock()

	sanitized := raw
	if task.sanitizer != nil {
		sanitized = task.sanitizer.Write(raw)
	}
	m.ingestSanitizedOutputLocked(task, sanitized)
}

// flushAndCloseTaskOutput 冲刷流式脱敏器残片并同步等待异步滚存写盘器排空关闭。
// 关闭完成后在 ioMu 保护下置空 task.logWriter，确保复用槽重新切回活跃态或补写观测日志时可安全重新打开追加写盘器。
func (m *BackgroundManager) flushAndCloseTaskOutput(task *managedTask) {
	if task == nil {
		return
	}
	task.ioMu.Lock()
	defer task.ioMu.Unlock()

	if task.sanitizer != nil && task.isPromoted() {
		if tail := task.sanitizer.Flush(); len(tail) > 0 {
			m.ingestSanitizedOutputLocked(task, tail)
		}
	}
	if task.transcriptCleaner != nil {
		task.transcriptCleaner.Flush()
		st := task.transcriptCleaner.Stats()
		task.mu.Lock()
		task.transcriptTotalLines = st.TotalLines
		if st.TotalBytes > task.transcriptSizeBytes {
			task.transcriptSizeBytes = st.TotalBytes
		}
		task.binaryOmitted = st.BinaryOmitted
		if st.BinaryOmitted {
			task.transcriptAvailable = false
		}
		task.mu.Unlock()
	}
	if w := task.logWriter; w != nil {
		w.closeAndWait()
		task.logWriter = nil
	}
	if tw := task.transcriptWriter; tw != nil {
		tw.closeAndWait()
		task.transcriptWriter = nil
	}
}

func (m *BackgroundManager) spawnPtyTask(spec spawnSpec) (*managedTask, error) {
	pt, err := xpty.NewPty(int(spec.cols), int(spec.rows))
	if err != nil {
		return nil, fmt.Errorf("open pty: %w", err)
	}

	cmd := exec.Command(spec.command, spec.args...)
	cmdDir := strings.TrimSpace(spec.workingDir)
	if cmdDir == "" {
		cmdDir = spec.workspaceRoot
	}
	cmd.Dir = cmdDir
	cmd.Env = m.buildPtyTaskEnv(spec)
	supervisor.ConfigureCommand(cmd, true)

	if err := pt.Start(cmd); err != nil {
		_ = pt.Close()
		return nil, fmt.Errorf("start pty command %q: %w", spec.command, err)
	}

	// 在 Unix 上，Start 后立即关闭父进程持有的从端 FD 副本，
	// 以便子进程退出后主端 Read 能及时返回 EOF/EIO。
	if up, ok := pt.(*xpty.UnixPty); ok && up.Slave() != nil {
		_ = up.Slave().Close()
	}

	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	pgid := pid
	if m.supervisor != nil && pid > 0 {
		scopeName := "workspace"
		if spec.scope == corev1.TaskScope_TASK_SCOPE_SESSION {
			scopeName = "session"
		}
		if mp, trackErr := m.supervisor.TrackExternalProcess(pid, pid, scopeName, spec.sessionID, spec.title); trackErr == nil && mp != nil {
			pgid = mp.Record.PGID
		}
	}

	category := spec.category
	if category == corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED {
		if spec.scope == corev1.TaskScope_TASK_SCOPE_SESSION {
			category = corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY
		} else {
			category = corev1.TaskCategory_TASK_CATEGORY_USER_PTY
		}
	}

	nowMs := time.Now().UnixMilli()
	taskID := "bg_" + uuid.NewString()
	var (
		sanitizer         *StreamSanitizer
		logRelPath        string
		transcriptRelPath string
	)
	if spec.kind != authPtyTaskKind {
		sanitizer = m.newStreamSanitizer(spec.sessionID)
		if m.getLogStore() != nil {
			if rel, relErr := RelPathForTask(spec.sessionID, spec.workspaceRoot, taskID); relErr == nil {
				logRelPath = rel
				if category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL {
					if tRel, tErr := TranscriptRelPath(rel); tErr == nil {
						transcriptRelPath = tRel
					}
				}
			}
		}
	}

	displayCmd := spec.displayCommand
	if displayCmd == "" {
		displayCmd = spec.command
	}

	task := &managedTask{
		id:                    taskID,
		sessionID:             spec.sessionID,
		workspaceRoot:         spec.workspaceRoot,
		workingDir:            cmdDir,
		scope:                 spec.scope,
		category:              category,
		logFormat:             corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM,
		kind:                  spec.kind,
		command:               displayCmd,
		quickShellSource:      spec.quickShellSource,
		sourceMessageID:       spec.sourceMessageID,
		sourceBlockIndex:      spec.sourceBlockIndex,
		tempScriptPath:        spec.tempScriptPath,
		title:                 spec.title,
		sourceEngine:          spec.sourceEngine,
		createdUnixMs:         nowMs,
		updatedUnixMs:         nowMs,
		pty:                   pt,
		cmd:                   cmd,
		pid:                   pid,
		pgid:                  pgid,
		ring:                  NewByteRingBuffer(m.ringBufferBytes),
		sanitizer:             sanitizer,
		logRelPath:            logRelPath,
		transcriptRelPath:     transcriptRelPath,
		transcriptAvailable:   category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL,
		status:                corev1.TaskStatus_TASK_STATUS_RUNNING,
		cols:                  spec.cols,
		rows:                  spec.rows,
		viewportOwnerClientID: spec.initialOwner,
		promoted:              true,
		subs:                  make(map[uint64]*backgroundSubscriber),
		done:                  make(chan struct{}),
	}
	if category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL {
		memKeep := 0
		if m.getLogStore() == nil {
			memKeep = 512 * 1024
		}
		task.transcriptCleaner = NewTranscriptCleaner(func(chunk []byte) {
			if tw := m.ensureTranscriptWriterLocked(task); tw != nil {
				tw.enqueue(chunk)
			}
		}, memKeep)
	}

	m.mu.Lock()
	m.tasks[taskID] = task
	m.pruneExitedTasksLocked(nowMs)
	m.mu.Unlock()

	if spec.kind != authPtyTaskKind {
		m.persistTaskMeta(context.Background(), task)
	}
	m.publishNotice(task.summary())
	go m.pumpTask(task)
	return task, nil
}

// buildPtyTaskEnv 严格按 design/0089 §4.1 分层构造 PTY 子进程环境变量：
// os.Environ() -> proxyMgr.ApplyProcessEnv(scope) -> spec.env 覆写 -> netproxy.FinalizeChildEnv。
// 其中 USER_PTY / AGENT_PTY 归属 ScopeTerminal，隔离认证 PTY（authPtyTaskKind）归属 ScopeHarness。
func (m *BackgroundManager) buildPtyTaskEnv(spec spawnSpec) []string {
	scope := netproxy.ScopeTerminal
	if spec.kind == authPtyTaskKind {
		scope = netproxy.ScopeHarness
	}
	base := os.Environ()
	if proxyMgr := m.networkProxy(); proxyMgr != nil {
		base = proxyMgr.ApplyProcessEnv(base, scope)
	}
	if len(spec.env) > 0 {
		extra := append([]string(nil), spec.env...)
		if spec.category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL {
			extra = append(extra, "VERDOR_QUICK_SHELL=1")
		}
		return netproxy.FinalizeChildEnv(mergeCommandEnv(base, extra))
	}
	defaults := []string{"TERM=xterm-256color"}
	if spec.category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL {
		defaults = append(defaults, "VERDOR_QUICK_SHELL=1")
	}
	return netproxy.FinalizeChildEnv(mergeCommandEnv(base, defaults))
}

func (m *BackgroundManager) pumpTask(task *managedTask) {
	if task.tempScriptPath != "" {
		defer func() { _ = os.Remove(task.tempScriptPath) }()
	}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 8192)
		for {
			n, err := task.pty.Read(buf)
			if n > 0 {
				chunk := make([]byte, n)
				copy(chunk, buf[:n])
				if task.kind == authPtyTaskKind {
					offset := task.ring.Write(chunk)
					task.broadcast(&corev1.BackgroundServerFrame{
						TaskId:          task.id,
						Offset:          offset,
						TimestampUnixMs: time.Now().UnixMilli(),
						Event: &corev1.BackgroundServerFrame_PtyOutput{
							PtyOutput: &corev1.PtyOutputEvent{Data: chunk},
						},
					})
				} else {
					m.ingestTaskOutput(task, chunk)
				}
			}
			if err != nil {
				return
			}
		}
	}()

	waitErr := waitPtyCommand(task.cmd)
	if m.supervisor != nil && task.pid > 0 {
		m.supervisor.Untrack(task.pid)
	}

	// 留出短暂窗口供读取协程排空子进程退出前的尾部输出，再关闭 PTY 主端。
	select {
	case <-readDone:
	case <-time.After(150 * time.Millisecond):
		task.closeOnce.Do(func() {
			if task.pty != nil {
				_ = task.pty.Close()
			}
		})
		<-readDone
	}
	task.closeOnce.Do(func() {
		if task.pty != nil {
			_ = task.pty.Close()
		}
	})

	// 退出前排空流式脱敏残片并确保全部字节落盘。
	if task.kind != authPtyTaskKind {
		m.flushAndCloseTaskOutput(task)
	}

	exitCode := int32(0)
	hasExitCode := true
	finalStatus := corev1.TaskStatus_TASK_STATUS_EXITED
	msg := "process exited"
	sig := extractProcessSignal(waitErr)
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			exitCode = int32(exitErr.ExitCode())
			if exitCode < 0 || sig != "" {
				finalStatus = corev1.TaskStatus_TASK_STATUS_KILLED
				msg = "process killed"
			}
		} else {
			hasExitCode = false
			finalStatus = corev1.TaskStatus_TASK_STATUS_FAILED
			msg = waitErr.Error()
		}
	}

	nowMs := time.Now().UnixMilli()
	task.mu.Lock()
	if task.status == corev1.TaskStatus_TASK_STATUS_KILLED {
		finalStatus = corev1.TaskStatus_TASK_STATUS_KILLED
		if existingReason := strings.TrimSpace(task.statusReason); existingReason != "" && existingReason != "killed" {
			msg = existingReason
		} else {
			msg = "process killed"
		}
	} else {
		task.status = finalStatus
	}
	task.exitCode = exitCode
	task.hasExitCode = hasExitCode
	task.exitSignal = sig
	task.statusReason = msg
	task.updatedUnixMs = nowMs
	task.finishedUnixMs = nowMs
	stoppedByUser := task.stoppedByUser || (finalStatus == corev1.TaskStatus_TASK_STATUS_KILLED && (msg == "stopped_by_user" || msg == "session_teardown"))
	durationMs := uint64(0)
	if nowMs > task.createdUnixMs {
		durationMs = uint64(nowMs - task.createdUnixMs)
	}
	summary := task.summaryLocked()
	task.mu.Unlock()

	if task.kind != authPtyTaskKind {
		m.persistTaskMeta(context.Background(), task)
		m.pruneExcessTasks(context.Background(), task.sessionID, task.workspaceRoot)
	}

	var exitExcerpt contracts.QuickShellExcerpt
	if task.category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL {
		if ex, exErr := m.buildQuickShellExcerptForTask(context.Background(), task, summary, contracts.QuickShellPreviewMaxBytes, contracts.QuickShellPreviewMaxLines); exErr == nil && ex != nil {
			exitExcerpt = *ex
		} else {
			exitExcerpt = contracts.QuickShellExcerpt{
				TaskID:              task.id,
				TotalLines:          summary.GetTranscriptTotalLines(),
				TotalBytes:          summary.GetTranscriptSizeBytes(),
				RawLogRolled:        summary.GetLogTruncated(),
				TranscriptAvailable: summary.GetTranscriptAvailable(),
			}
		}
	}

	task.broadcast(&corev1.BackgroundServerFrame{
		TaskId:          task.id,
		Offset:          task.ring.LatestOffset(),
		TimestampUnixMs: nowMs,
		Event: &corev1.BackgroundServerFrame_TaskStateChanged{
			TaskStateChanged: &corev1.TaskStateChangedEvent{
				Status:   summary.Status,
				ExitCode: exitCode,
				Message:  msg,
			},
		},
	})
	m.publishNotice(summary)
	// BUG 0202: 退出排空磁盘落盘并完成广播后，将 2 MiB 环形缓冲缩容至 64 KiB 尾部摘要并按 TTL/数量上限淘汰旧终态任务。
	if task.ring != nil {
		task.ring.Compact(exitedTaskRingKeepBytes)
	}
	// AB-BA 死锁防线（design/0104 §异常与兼容.1）：
	// 必须严格先完成元数据持久化与 task.closeDone()，再异步派生协程触发 OnQuickShellExit，
	// 彻底消除与 KillBySession 等待 <-task.done 之间的双向死锁。
	task.closeDone()
	m.pruneExitedTasks(time.Now().UnixMilli())

	if task.category == corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL {
		if hook := m.getQuickShellExitHook(); hook != nil {
			ev := contracts.QuickShellExitEvent{
				SessionID:     task.sessionID,
				TaskID:        task.id,
				Summary:       summary,
				StoppedByUser: stoppedByUser,
				DurationMs:    durationMs,
				Excerpt:       exitExcerpt,
			}
			go hook(context.Background(), ev)
		}
	}
}

func (m *BackgroundManager) killTask(task *managedTask) error {
	return m.killTaskWithReason(task, "killed")
}

func (m *BackgroundManager) killTaskWithReason(task *managedTask, reason string) error {
	if task == nil {
		return nil
	}
	task.stopPromoteTimer()

	r := strings.TrimSpace(reason)
	if r == "" {
		r = "killed"
	}

	task.mu.Lock()
	alreadyDone := task.status != corev1.TaskStatus_TASK_STATUS_RUNNING
	if !alreadyDone {
		nowMs := time.Now().UnixMilli()
		task.status = corev1.TaskStatus_TASK_STATUS_KILLED
		task.statusReason = r
		if r == "stopped_by_user" || r == "session_teardown" {
			task.stoppedByUser = true
		}
		task.updatedUnixMs = nowMs
		task.finishedUnixMs = nowMs
	}
	task.mu.Unlock()

	var killErr error
	if !alreadyDone {
		if m.supervisor != nil && task.pgid > 0 {
			killErr = m.supervisor.KillGroup(task.pgid)
		} else if task.cmd != nil && task.cmd.Process != nil {
			killErr = task.cmd.Process.Kill()
		}
		if errors.Is(killErr, os.ErrProcessDone) {
			killErr = nil
		}
	}

	task.closeOnce.Do(func() {
		if task.pty != nil {
			_ = task.pty.Close()
		}
	})

	select {
	case <-task.done:
	case <-time.After(3 * time.Second):
	}
	return killErr
}

func formatCommandSummary(command string, args []string) string {
	parts := make([]string, 0, 1+len(args))
	if cmd := strings.TrimSpace(command); cmd != "" {
		parts = append(parts, cmd)
	}
	for _, a := range args {
		parts = append(parts, a)
	}
	joined := strings.TrimSpace(strings.Join(parts, " "))
	if len(joined) > 160 {
		return joined[:157] + "..."
	}
	return joined
}
