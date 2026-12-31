package background

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// ==============================
// ACP 受管强只读终端代管实现（contracts.ManagedTerminalRunner）
// ==============================

const defaultACPOutputByteLimit int64 = 1 << 20 // ACP 代理侧输出截断默认上限（1 MiB）

// acpOutputBuffer 维护面向 ACP 代理侧的独立命令输出缓冲，
// 超出 limit 时严格从头部按 UTF-8 字符边界截断并置 truncated=true（与 4 MiB TaskLogStore 彻底解耦）。
type acpOutputBuffer struct {
	mu        sync.Mutex
	limit     int64
	buf       []byte
	truncated bool
}

func newACPOutputBuffer(limit int64) *acpOutputBuffer {
	if limit <= 0 {
		limit = defaultACPOutputByteLimit
	}
	return &acpOutputBuffer{
		limit: limit,
	}
}

// Write 向 ACP 输出缓冲追加字节切片，超出字节上限时按 UTF-8 字符边界安全截断头部并标记已截断。
func (b *acpOutputBuffer) Write(p []byte) {
	if len(p) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	b.buf = append(b.buf, p...)
	if int64(len(b.buf)) > b.limit {
		excess := len(b.buf) - int(b.limit)
		// 跳过截断位置处的 UTF-8 后续字节（10xxxxxx），绝不将多字节字符从头部劈断。
		skip := advanceUTF8BoundaryStart(b.buf[excess:])
		cut := min(len(b.buf), excess+skip)
		b.buf = append([]byte(nil), b.buf[cut:]...)
		b.truncated = true
	}
}

// Snapshot 线程安全地返回当前缓冲输出文本及是否曾发生头部截断的标志。
func (b *acpOutputBuffer) Snapshot() (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf), b.truncated
}

// StartManagedCommand 实现 [contracts.ManagedTerminalRunner.StartManagedCommand]：
// 通过非交互 os/exec + 合并 stdout/stderr 管道（绝不分配可写 PTY）派生命令，
// 启用独立进程组以便级联回收，并挂接 10 秒短命令防刷屏晋升门禁。
func (m *BackgroundManager) StartManagedCommand(_ context.Context, spec contracts.ManagedCommandSpec) (string, error) {
	if m == nil {
		return "", fmt.Errorf("%w: background manager is nil", contracts.ErrInvalidArgument)
	}
	sessionID := strings.TrimSpace(spec.SessionID)
	if sessionID == "" {
		return "", fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	cmdName := strings.TrimSpace(spec.Command)
	if cmdName == "" {
		return "", fmt.Errorf("%w: command is required", contracts.ErrInvalidArgument)
	}

	cwd := strings.TrimSpace(spec.CWD)
	if cwd == "" {
		cwd = strings.TrimSpace(spec.WorkspaceRoot)
	}
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	wsRoot := strings.TrimSpace(spec.WorkspaceRoot)
	if wsRoot == "" {
		wsRoot = cwd
	}
	title := strings.TrimSpace(spec.Title)
	cmdSummary := formatCommandSummary(cmdName, spec.Args)
	if title == "" {
		title = cmdSummary
	}
	sourceEngine := strings.TrimSpace(spec.SourceEngine)
	if sourceEngine == "" {
		sourceEngine = "acp"
	}

	pr, pw, err := os.Pipe()
	if err != nil {
		return "", fmt.Errorf("create managed command pipe: %w", err)
	}

	cmd := exec.Command(cmdName, spec.Args...)
	cmd.Dir = cwd
	cmd.Env = m.buildManagedCommandEnv(spec.ExtraEnv)
	cmd.Stdin = nil
	cmd.Stdout = pw
	cmd.Stderr = pw
	// 非交互管道命令严格传 false（Unix 仅置 Setsid 建独立进程组，绝不设 Setctty；Windows 隐藏窗口并建新进程组）。
	supervisor.ConfigureCommand(cmd, false)

	if err := cmd.Start(); err != nil {
		_ = pr.Close()
		_ = pw.Close()
		return "", fmt.Errorf("start managed command %q: %w", cmdName, err)
	}
	// 父进程立即关闭写端，确保子进程树全部退出后读端正常收到 EOF。
	_ = pw.Close()

	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	pgid := pid
	if m.supervisor != nil && pid > 0 {
		if mp, trackErr := m.supervisor.TrackExternalProcess(pid, pid, "session", sessionID, title); trackErr == nil && mp != nil {
			pgid = mp.Record.PGID
		}
	}

	nowMs := time.Now().UnixMilli()
	taskID := "bg_" + uuid.NewString()
	task := &managedTask{
		id:            taskID,
		sessionID:     sessionID,
		workspaceRoot: wsRoot,
		scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		category:      corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL,
		logFormat:     corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM,
		kind:          "acp_terminal",
		command:       cmdSummary,
		title:         title,
		sourceEngine:  sourceEngine,
		toolCallID:    strings.TrimSpace(spec.ToolCallID),
		subagentID:    strings.TrimSpace(spec.SubagentID),
		createdUnixMs: nowMs,
		updatedUnixMs: nowMs,
		cmd:           cmd,
		pid:           pid,
		pgid:          pgid,
		ring:          NewByteRingBuffer(m.ringBufferBytes),
		sanitizer:     m.newStreamSanitizer(sessionID),
		acpOut:        newACPOutputBuffer(spec.OutputByteLimit),
		status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		promoted:      false,
		subs:          make(map[uint64]*backgroundSubscriber),
		done:          make(chan struct{}),
	}

	delay := m.getPromoteDelay()
	timer := time.AfterFunc(delay, func() {
		m.promoteTaskIfRunning(task)
	})
	task.mu.Lock()
	task.promoteTimer = timer
	task.mu.Unlock()

	m.mu.Lock()
	m.tasks[taskID] = task
	m.acpHandles[taskID] = task
	m.pruneExitedTasksLocked(nowMs)
	m.mu.Unlock()

	go m.pumpManagedCommand(task, pr)
	return taskID, nil
}

// PromoteManagedTerminal 显式将仍存活的 ACP 受管终端晋升为正式看板可见与可持久化任务
// （例如关联 tool_call 已结束但子进程仍在后台驻留时触发）。
func (m *BackgroundManager) PromoteManagedTerminal(sessionID, terminalID string) error {
	task, err := m.lookupACPHandle(sessionID, terminalID)
	if err != nil {
		return err
	}
	m.promoteTask(task, false)
	return nil
}

// LinkManagedTerminalToolCall 将 ACP 工具调用 toolCallID 关联至归属 sessionID 的受管终端句柄。
// 强校验 sessionID 归属；未晋升时仅更新内存字段等待晋升后落盘，已晋升时同步持久化并发布全局通知。
func (m *BackgroundManager) LinkManagedTerminalToolCall(sessionID, terminalID, toolCallID string) error {
	if m == nil {
		return fmt.Errorf("%w: background manager is nil", contracts.ErrInvalidArgument)
	}
	tid := strings.TrimSpace(terminalID)
	sid := strings.TrimSpace(sessionID)
	tcID := strings.TrimSpace(toolCallID)
	if tid == "" || sid == "" {
		return fmt.Errorf("%w: session_id and terminal_id are required", contracts.ErrInvalidArgument)
	}
	if tcID == "" {
		return fmt.Errorf("%w: tool_call_id is required", contracts.ErrInvalidArgument)
	}

	m.mu.RLock()
	task := m.acpHandles[tid]
	if task == nil {
		if candidate := m.tasks[tid]; candidate != nil && candidate.category == corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL {
			task = candidate
		}
	}
	m.mu.RUnlock()
	if task == nil {
		return contracts.ErrNotFound
	}
	if task.sessionID != sid {
		return fmt.Errorf("%w: terminal %q does not belong to session %q", contracts.ErrPermissionDenied, tid, sid)
	}

	task.mu.Lock()
	changed := task.toolCallID != tcID
	if changed {
		task.toolCallID = tcID
		task.updatedUnixMs = time.Now().UnixMilli()
	}
	promoted := task.promoted
	summary := task.summaryLocked()
	task.mu.Unlock()

	if changed && promoted {
		m.persistTaskMeta(context.Background(), task)
		m.publishNotice(summary)
	}
	return nil
}

// ReadManagedOutput 实现 [contracts.ManagedTerminalRunner.ReadManagedOutput]，
// 强校验 sessionID 归属后返回面向代理侧的输出快照、截断标记及退出态。
func (m *BackgroundManager) ReadManagedOutput(_ context.Context, sessionID, terminalID string) (string, bool, *int32, string, error) {
	task, err := m.lookupACPHandle(sessionID, terminalID)
	if err != nil {
		return "", false, nil, "", err
	}
	output, truncated := task.acpOut.Snapshot()
	exitCode, sig := snapshotManagedExit(task)
	return output, truncated, exitCode, sig, nil
}

// WaitManagedExit 实现 [contracts.ManagedTerminalRunner.WaitManagedExit]，
// 强校验 sessionID 归属后阻塞等待进程退出或 ctx 取消。
func (m *BackgroundManager) WaitManagedExit(ctx context.Context, sessionID, terminalID string) (*int32, string, error) {
	task, err := m.lookupACPHandle(sessionID, terminalID)
	if err != nil {
		return nil, "", err
	}
	select {
	case <-task.done:
		exitCode, sig := snapshotManagedExit(task)
		return exitCode, sig, nil
	case <-ctx.Done():
		return nil, "", ctx.Err()
	}
}

// KillManagedCommand 实现 [contracts.ManagedTerminalRunner.KillManagedCommand]，
// 强校验 sessionID 归属后级联终止目标受管进程组。
func (m *BackgroundManager) KillManagedCommand(_ context.Context, sessionID, terminalID string) error {
	task, err := m.lookupACPHandle(sessionID, terminalID)
	if err != nil {
		return err
	}
	return m.killTask(task)
}

// ReleaseManagedCommand 实现 [contracts.ManagedTerminalRunner.ReleaseManagedCommand]：
// 强校验 sessionID 归属；若进程仍存活立即级联终止防孤儿；注销代理侧句柄；
// 已晋升任务保留只读归档历史日志与 SQLite 记录，未晋升短命命令静默回收零噪音。
func (m *BackgroundManager) ReleaseManagedCommand(_ context.Context, sessionID, terminalID string) error {
	task, err := m.lookupACPHandle(sessionID, terminalID)
	if err != nil {
		return err
	}
	if task.currentStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING {
		_ = m.killTask(task)
	}
	task.stopPromoteTimer()

	m.mu.Lock()
	delete(m.acpHandles, task.id)
	if !task.isPromoted() {
		delete(m.tasks, task.id)
	}
	m.pruneExitedTasksLocked(time.Now().UnixMilli())
	m.mu.Unlock()
	return nil
}

func (m *BackgroundManager) lookupACPHandle(sessionID, terminalID string) (*managedTask, error) {
	tid := strings.TrimSpace(terminalID)
	sid := strings.TrimSpace(sessionID)
	if tid == "" || sid == "" {
		return nil, fmt.Errorf("%w: session_id and terminal_id are required", contracts.ErrInvalidArgument)
	}
	m.mu.RLock()
	task := m.acpHandles[tid]
	m.mu.RUnlock()
	if task == nil {
		return nil, contracts.ErrNotFound
	}
	if task.sessionID != sid {
		return nil, fmt.Errorf("%w: terminal %q does not belong to session %q", contracts.ErrPermissionDenied, tid, sid)
	}
	return task, nil
}

func snapshotManagedExit(task *managedTask) (*int32, string) {
	task.mu.RLock()
	defer task.mu.RUnlock()
	if task.status == corev1.TaskStatus_TASK_STATUS_RUNNING {
		return nil, ""
	}
	var codePtr *int32
	if task.hasExitCode {
		c := task.exitCode
		codePtr = &c
	}
	return codePtr, task.exitSignal
}

func (m *BackgroundManager) promoteTaskIfRunning(task *managedTask) {
	m.promoteTask(task, true)
}

func (m *BackgroundManager) promoteTask(task *managedTask, requireRunning bool) {
	if task == nil {
		return
	}
	task.ioMu.Lock()
	task.mu.Lock()
	if task.promoted || (requireRunning && task.status != corev1.TaskStatus_TASK_STATUS_RUNNING) {
		task.mu.Unlock()
		task.ioMu.Unlock()
		return
	}
	task.promoted = true
	timer := task.promoteTimer
	task.promoteTimer = nil
	task.updatedUnixMs = time.Now().UnixMilli()
	task.mu.Unlock()

	if timer != nil {
		timer.Stop()
	}

	preBuf := task.prePromoteBuf
	task.prePromoteBuf = nil
	if len(preBuf) > 0 {
		m.ingestSanitizedOutputLocked(task, preBuf)
	}
	task.ioMu.Unlock()

	m.persistTaskMeta(context.Background(), task)
	m.publishNotice(task.summary())
}

func (m *BackgroundManager) pumpManagedCommand(task *managedTask, pr *os.File) {
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		defer func() { _ = pr.Close() }()

		buf := make([]byte, 8192)
		for {
			n, err := pr.Read(buf)
			if n > 0 {
				raw := make([]byte, n)
				copy(raw, buf[:n])
				task.acpOut.Write(raw)
				m.handleManagedCommandChunk(task, raw)
			}
			if err != nil {
				return
			}
		}
	}()

	<-readDone
	waitErr := task.cmd.Wait()
	if m.supervisor != nil && task.pid > 0 {
		m.supervisor.Untrack(task.pid)
	}
	task.stopPromoteTimer()

	promoted := task.isPromoted()
	if promoted {
		m.flushAndCloseTaskOutput(task)
	} else {
		task.ioMu.Lock()
		task.prePromoteBuf = nil
		task.ioMu.Unlock()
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
			if sig != "" || exitCode < 0 {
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
	promoted = task.promoted
	summary := task.summaryLocked()
	task.mu.Unlock()

	if promoted {
		m.persistTaskMeta(context.Background(), task)
		m.pruneExcessTasks(context.Background(), task.sessionID, task.workspaceRoot)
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
	}
	if task.ring != nil {
		task.ring.Compact(exitedTaskRingKeepBytes)
	}
	task.closeDone()
	m.pruneExitedTasks(time.Now().UnixMilli())
}

func (m *BackgroundManager) handleManagedCommandChunk(task *managedTask, raw []byte) {
	var urlUpdatedSummary *corev1.BackgroundTaskSummary

	task.ioMu.Lock()
	sanitized := raw
	if task.sanitizer != nil {
		sanitized = task.sanitizer.Write(raw)
	}
	if len(sanitized) > 0 {
		detected := detectLocalURL(sanitized)
		urlChanged := false
		if detected != "" {
			task.mu.Lock()
			if task.detectedLocalURL == "" {
				task.detectedLocalURL = detected
				urlChanged = true
			}
			task.mu.Unlock()
		}
		if task.isPromoted() {
			m.ingestSanitizedOutputLocked(task, sanitized)
			if urlChanged {
				urlUpdatedSummary = task.summary()
			}
		} else {
			// 本地 URL 命中不再提前绕过 10s 晋升门禁，仅记录元数据并暂存首段缓冲待满阈值后一并刷出。
			task.prePromoteBuf = appendBoundedPrePromote(task.prePromoteBuf, sanitized)
		}
	}
	task.ioMu.Unlock()

	if urlUpdatedSummary != nil {
		m.persistTaskMeta(context.Background(), task)
		m.publishNotice(urlUpdatedSummary)
	}
}

func appendBoundedPrePromote(dst, chunk []byte) []byte {
	dst = append(dst, chunk...)
	if len(dst) > maxPrePromoteBytes {
		excess := len(dst) - maxPrePromoteBytes
		skip := advanceUTF8BoundaryStart(dst[excess:])
		cut := min(len(dst), excess+skip)
		dst = append([]byte(nil), dst[cut:]...)
	}
	return dst
}

// buildManagedCommandEnv 为 ACP 受管非交互命令注入 ScopeTerminal 代理环境并经 FinalizeChildEnv 后置收口。
func (m *BackgroundManager) buildManagedCommandEnv(extra []string) []string {
	base := os.Environ()
	if proxyMgr := m.networkProxy(); proxyMgr != nil {
		base = proxyMgr.ApplyProcessEnv(base, netproxy.ScopeTerminal)
	}
	return netproxy.FinalizeChildEnv(mergeCommandEnv(base, extra))
}

func isProxyEnvKeyFold(k string) bool {
	return strings.EqualFold(k, "HTTP_PROXY") ||
		strings.EqualFold(k, "HTTPS_PROXY") ||
		strings.EqualFold(k, "ALL_PROXY") ||
		strings.EqualFold(k, "NO_PROXY")
}

func mergeCommandEnv(base, extra []string) []string {
	caseInsensitive := runtime.GOOS == "windows"
	normKey := func(k string) string {
		if caseInsensitive {
			return strings.ToUpper(k)
		}
		return k
	}

	order := make([]string, 0, len(base)+len(extra))
	values := make(map[string]string, len(base)+len(extra))
	origKeys := make(map[string]string, len(base)+len(extra))

	apply := func(entries []string, overrideProxyFold bool) {
		for _, kv := range entries {
			eq := strings.IndexByte(kv, '=')
			if eq <= 0 {
				continue
			}
			k := kv[:eq]
			v := kv[eq+1:]
			if overrideProxyFold && isProxyEnvKeyFold(k) {
				// 清除既有大小写配对代理键并追加到尾部，避免高优先级单侧覆写被底层残留配对键遮蔽。
				for existingNK := range values {
					if strings.EqualFold(origKeys[existingNK], k) {
						delete(values, existingNK)
						delete(origKeys, existingNK)
					}
				}
				nk := normKey(k)
				order = append(order, nk)
				origKeys[nk] = k
				values[nk] = v
				continue
			}
			nk := normKey(k)
			if _, exists := values[nk]; !exists {
				order = append(order, nk)
			}
			origKeys[nk] = k
			values[nk] = v
		}
	}
	apply(base, false)
	apply(extra, true)

	out := make([]string, 0, len(values))
	// 按最终去重顺序输出，保证被尾部覆写的代理键严格位于非代理键之后。
	seenLast := make(map[string]int, len(values))
	for idx, nk := range order {
		if _, exists := values[nk]; exists {
			seenLast[nk] = idx
		}
	}
	for idx, nk := range order {
		if seenLast[nk] != idx {
			continue
		}
		out = append(out, origKeys[nk]+"="+values[nk])
	}
	return out
}

// ==============================
// 外部观测任务汇入与会话级生命周期实现（contracts.SessionBackgroundSink）
// ==============================

type recordObservedOptions struct {
	fromDB          bool   // 来自 SQLite 历史回载：刷新 updatedUnixMs、保留已持久化偏移并跳过 Compact/淘汰与重复写库
	overrideRelPath string // 从 SQLite 读出的历史日志相对路径（非空时优先复用）
}

// RecordObservedTask 记录或更新外部引擎观测到的异步命令/定时任务，强制覆写服务端权威能力位、
// 维护内存订阅槽、持久化至 SQLite 并广播全局通知。
func (m *BackgroundManager) RecordObservedTask(ctx context.Context, task *corev1.BackgroundTaskSummary) (*corev1.BackgroundTaskSummary, error) {
	summary, _, err := m.recordObservedTaskInternal(ctx, task, recordObservedOptions{})
	return summary, err
}

func (m *BackgroundManager) recordObservedTaskInternal(
	ctx context.Context,
	task *corev1.BackgroundTaskSummary,
	opts recordObservedOptions,
) (*corev1.BackgroundTaskSummary, *managedTask, error) {
	if m == nil {
		return nil, nil, fmt.Errorf("%w: background manager is nil", contracts.ErrInvalidArgument)
	}
	if task == nil || strings.TrimSpace(task.GetTaskId()) == "" {
		return nil, nil, fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}

	taskID := strings.TrimSpace(task.GetTaskId())
	nowMs := time.Now().UnixMilli()
	sessionID := strings.TrimSpace(task.GetSessionId())
	workspaceRoot := strings.TrimSpace(task.GetWorkspaceRoot())

	scope := task.GetScope()
	if scope == corev1.TaskScope_TASK_SCOPE_UNSPECIFIED {
		if sessionID != "" {
			scope = corev1.TaskScope_TASK_SCOPE_SESSION
		} else {
			scope = corev1.TaskScope_TASK_SCOPE_WORKSPACE
		}
	}

	category := task.GetCategory()
	if category == corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED {
		if task.GetScheduleMeta() != nil {
			category = corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER
		} else {
			category = corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND
		}
	}

	logFormat := task.GetLogFormat()
	if logFormat == corev1.TaskLogFormat_TASK_LOG_FORMAT_UNSPECIFIED {
		if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			logFormat = corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE
		} else {
			logFormat = corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM
		}
	}

	status := task.GetStatus()
	if status == corev1.TaskStatus_TASK_STATUS_UNSPECIFIED {
		if category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			status = corev1.TaskStatus_TASK_STATUS_SCHEDULED
		} else {
			status = corev1.TaskStatus_TASK_STATUS_RUNNING
		}
	}

	createdMs := task.GetCreatedUnixMs()
	if createdMs <= 0 {
		createdMs = nowMs
	}
	updatedMs := task.GetUpdatedUnixMs()
	if updatedMs <= 0 {
		updatedMs = nowMs
	}
	if opts.fromDB && updatedMs < nowMs {
		// 回载历史槽位时至少将 updatedUnixMs 刷新为当前时间，防止超 TTL 老终态槽被后续淘汰误逐。
		updatedMs = nowMs
	}
	finishedMs := task.GetFinishedUnixMs()
	if !IsTaskStatusActive(status) && finishedMs <= 0 {
		finishedMs = updatedMs
	}

	var schedClone *corev1.TaskScheduleMeta
	if task.GetScheduleMeta() != nil {
		if c, ok := proto.Clone(task.GetScheduleMeta()).(*corev1.TaskScheduleMeta); ok {
			if c.PromptSummary != "" {
				c.PromptSummary = m.sanitizePlainText(sessionID, c.PromptSummary)
			}
			schedClone = c
		}
	}

	cleanTitle := m.sanitizePlainText(sessionID, task.GetTitle())
	cleanCmd := m.sanitizePlainText(sessionID, task.GetCommand())

	var (
		slot              *managedTask
		transitionedToEnd bool
	)

	m.mu.Lock()
	existing := m.tasks[taskID]
	if existing != nil {
		slot = existing
	} else {
		var (
			ring       *ByteRingBuffer
			sanitizer  *StreamSanitizer
			logRelPath string
		)
		if logFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE {
			ring = NewByteRingBuffer(m.ringBufferBytes)
			sanitizer = NewStreamSanitizer(sessionID, m.lookupSessionSecrets, m.sanitizer)
			if rel := strings.TrimSpace(opts.overrideRelPath); rel != "" {
				logRelPath = rel
			} else if m.logStore != nil {
				if rel, err := RelPathForTask(sessionID, workspaceRoot, taskID); err == nil {
					logRelPath = rel
				}
			}
		}
		var initialLogSize uint64
		if opts.fromDB {
			initialLogSize = task.GetLogSizeBytes()
			if ring != nil && initialLogSize > 0 {
				ring.setInitialOffset(initialLogSize)
			}
		} else if ring != nil {
			initialLogSize = ring.LatestOffset()
		}
		slot = &managedTask{
			id:               taskID,
			sessionID:        sessionID,
			workspaceRoot:    workspaceRoot,
			scope:            scope,
			category:         category,
			logFormat:        logFormat,
			kind:             strings.TrimSpace(task.GetKind()),
			command:          cleanCmd,
			createdUnixMs:    createdMs,
			isObserved:       true,
			ring:             ring,
			sanitizer:        sanitizer,
			logRelPath:       logRelPath,
			title:            cleanTitle,
			sourceEngine:     strings.TrimSpace(task.GetSourceEngine()),
			externalTaskID:   strings.TrimSpace(task.GetExternalTaskId()),
			toolCallID:       strings.TrimSpace(task.GetToolCallId()),
			subagentID:       strings.TrimSpace(task.GetSubagentId()),
			status:           status,
			statusReason:     strings.TrimSpace(task.GetStatusReason()),
			exitCode:         task.GetExitCode(),
			hasExitCode:      task.GetHasExitCode(),
			detectedLocalURL: strings.TrimSpace(task.GetDetectedLocalUrl()),
			scheduleMeta:     schedClone,
			logSizeBytes:     initialLogSize,
			logTruncated:     task.GetLogTruncated(),
			updatedUnixMs:    updatedMs,
			finishedUnixMs:   finishedMs,
			promoted:         true,
			subs:             make(map[uint64]*backgroundSubscriber),
			done:             make(chan struct{}),
		}
		if !IsTaskStatusActive(status) {
			slot.closeDone()
		}
		m.tasks[taskID] = slot
	}
	m.mu.Unlock()

	if opts.fromDB {
		if existing != nil {
			slot.mu.Lock()
			if slot.updatedUnixMs < nowMs {
				slot.updatedUnixMs = nowMs
			}
			summary := slot.summaryLocked()
			slot.mu.Unlock()
			return summary, slot, nil
		}
		return slot.summary(), slot, nil
	}

	if existing != nil {
		slot.mu.Lock()
		wasActive := IsTaskStatusActive(slot.status)
		alreadyUserStopped := !wasActive && strings.EqualFold(strings.TrimSpace(slot.statusReason), "stopped_by_user")
		if alreadyUserStopped && !IsTaskStatusActive(status) {
			// 用户已手动终止该任务：保持原终止状态与 stopped_by_user 原因码，防止晚到外部终态覆写为 failed/exited。
			slot.statusReason = "stopped_by_user"
		} else if slot.userStopping && !IsTaskStatusActive(status) {
			// 在协议原生 stop_task 往返窗口内若上游抢先下发终态通知，归口为 CANCELLED + stopped_by_user。
			slot.status = corev1.TaskStatus_TASK_STATUS_CANCELLED
			slot.statusReason = "stopped_by_user"
		} else {
			slot.status = status
			if r := strings.TrimSpace(task.GetStatusReason()); r != "" {
				slot.statusReason = r
			}
		}
		if cleanTitle != "" {
			slot.title = cleanTitle
		}
		if cleanCmd != "" {
			slot.command = cleanCmd
		}
		if se := strings.TrimSpace(task.GetSourceEngine()); se != "" {
			slot.sourceEngine = se
		}
		if eid := strings.TrimSpace(task.GetExternalTaskId()); eid != "" {
			slot.externalTaskID = eid
		}
		if tcid := strings.TrimSpace(task.GetToolCallId()); tcid != "" {
			slot.toolCallID = tcid
		}
		if subid := strings.TrimSpace(task.GetSubagentId()); subid != "" {
			slot.subagentID = subid
		}
		if u := strings.TrimSpace(task.GetDetectedLocalUrl()); u != "" {
			slot.detectedLocalURL = u
		}
		if task.GetHasExitCode() {
			slot.exitCode = task.GetExitCode()
			slot.hasExitCode = true
		}
		if schedClone != nil {
			slot.scheduleMeta = schedClone
		}
		// 严禁采用上游未脱敏的 task.GetLogSizeBytes()：以本机脱敏后权威偏移（ring / logWriter）计账，
		// 保持 ByteRingBuffer、TaskLogStore 磁盘字节数与 SQLite log_size_bytes 严格 1:1 对齐。
		if slot.ring != nil {
			if latest := slot.ring.LatestOffset(); latest > slot.logSizeBytes {
				slot.logSizeBytes = latest
			}
		}
		if task.GetLogTruncated() {
			slot.logTruncated = true
		}
		slot.updatedUnixMs = updatedMs
		if !wasActive && IsTaskStatusActive(slot.status) {
			slot.finishedUnixMs = 0
		} else if finishedMs > 0 {
			slot.finishedUnixMs = finishedMs
		}
		transitionedToEnd = wasActive && !IsTaskStatusActive(slot.status)
		reopenedFromEnd := !wasActive && IsTaskStatusActive(slot.status)
		slot.mu.Unlock()

		if transitionedToEnd {
			m.flushAndCloseTaskOutput(slot)
		} else if reopenedFromEnd {
			// 复用既有槽位从终态重新切回活跃态时，清理已关闭的旧 logWriter 引用以便后续按追加模式重新打开。
			slot.ioMu.Lock()
			if slot.logWriter != nil && slot.logWriter.isClosed() {
				slot.logWriter = nil
			}
			slot.ioMu.Unlock()
		}
	}

	summary := slot.summary()
	if repo := m.getRepo(); repo != nil {
		slot.ioMu.Lock()
		relPath := slot.logRelPath
		slot.ioMu.Unlock()
		if err := repo.UpsertBackgroundTask(ctx, summary, relPath, m.getDaemonEpoch()); err != nil {
			return nil, nil, err
		}
		if !IsTaskStatusActive(summary.GetStatus()) {
			m.pruneExcessTasks(ctx, summary.GetSessionId(), summary.GetWorkspaceRoot())
		}
	}

	if transitionedToEnd {
		offset := uint64(0)
		if slot.ring != nil {
			offset = slot.ring.LatestOffset()
		}
		msg := strings.TrimSpace(summary.GetStatusReason())
		if msg == "" {
			msg = "task completed"
		}
		slot.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          slot.id,
			Offset:          offset,
			TimestampUnixMs: updatedMs,
			Event: &corev1.BackgroundServerFrame_TaskStateChanged{
				TaskStateChanged: &corev1.TaskStateChangedEvent{
					Status:   summary.GetStatus(),
					ExitCode: summary.GetExitCode(),
					Message:  msg,
				},
			},
		})
		slot.closeDone()
	}

	if !IsTaskStatusActive(summary.GetStatus()) {
		if slot.ring != nil {
			slot.ring.Compact(exitedTaskRingKeepBytes)
		}
		m.pruneExitedTasks(time.Now().UnixMilli())
	}

	m.publishNotice(summary)
	return summary, slot, nil
}

// loadOrReloadObservedTask 返回内存中的观测任务槽位；内存未命中但 SQLite 存在历史记录时，
// 以刷新后的 updatedUnixMs 直接回载并返回该槽位，绝不在返回前触发 pruneExitedTasks 自驱逐。
func (m *BackgroundManager) loadOrReloadObservedTask(ctx context.Context, taskID string) (*managedTask, error) {
	if task := m.getTask(taskID); task != nil {
		return task, nil
	}
	repo := m.getRepo()
	if repo == nil {
		return nil, contracts.ErrNotFound
	}
	rec, relPath, err := repo.GetBackgroundTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	_, slot, err := m.recordObservedTaskInternal(ctx, rec, recordObservedOptions{
		fromDB:          true,
		overrideRelPath: relPath,
	})
	if err != nil {
		return nil, err
	}
	if slot == nil {
		return nil, contracts.ErrNotFound
	}
	return slot, nil
}

// AppendObservedLog 将外部观测任务原始字节经独立 StreamSanitizer 脱敏后，
// 同源写入内存 ByteRingBuffer（实时广播给 WatchBackground）与 TaskLogStore 异步滚存队列。
func (m *BackgroundManager) AppendObservedLog(ctx context.Context, sessionID, taskID string, chunk []byte) error {
	if m == nil {
		return fmt.Errorf("%w: background manager is nil", contracts.ErrInvalidArgument)
	}
	tid := strings.TrimSpace(taskID)
	if tid == "" {
		return fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}
	if len(chunk) == 0 {
		return nil
	}

	task, err := m.loadOrReloadObservedTask(ctx, tid)
	if err != nil {
		return err
	}

	task.ioMu.Lock()
	task.mu.Lock()
	if task.ring == nil {
		task.ring = NewByteRingBuffer(m.ringBufferBytes)
	}
	task.mu.Unlock()
	if task.sanitizer == nil {
		sid := task.sessionID
		if sid == "" {
			sid = strings.TrimSpace(sessionID)
		}
		task.sanitizer = m.newStreamSanitizer(sid)
	}
	sanitized := task.sanitizer.Write(chunk)
	m.ingestSanitizedOutputLocked(task, sanitized)
	// 若目标任务已处于终态（如回载历史终态任务补推尾日志），立即排空并关闭临时追加写盘器，
	// 既确保新字节即刻落盘并刷新 SQLite 字节数，又杜绝后台写盘协程泄漏且下次补写可安全重开。
	if !IsTaskStatusActive(task.currentStatus()) && task.logWriter != nil {
		task.logWriter.closeAndWait()
		task.logWriter = nil
	}
	task.ioMu.Unlock()
	return nil
}

// AppendObservedEvent 脱敏并持久化一条任务生命周期或定时触发事件，同时向实时订阅者广播 TaskTimelineEvent 帧。
func (m *BackgroundManager) AppendObservedEvent(ctx context.Context, taskID string, ev *corev1.TaskTimelineEvent) error {
	if m == nil {
		return fmt.Errorf("%w: background manager is nil", contracts.ErrInvalidArgument)
	}
	tid := strings.TrimSpace(taskID)
	if tid == "" || ev == nil {
		return fmt.Errorf("%w: task_id and event are required", contracts.ErrInvalidArgument)
	}

	cloned, ok := proto.Clone(ev).(*corev1.TaskTimelineEvent)
	if !ok || cloned == nil {
		return fmt.Errorf("%w: invalid timeline event", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(cloned.EventId) == "" {
		cloned.EventId = "tev_" + uuid.NewString()
	}
	if cloned.TimestampUnixMs <= 0 {
		cloned.TimestampUnixMs = time.Now().UnixMilli()
	}

	task := m.getTask(tid)
	sid := ""
	if task != nil {
		sid = task.sessionID
	}
	cloned.Summary = m.sanitizePlainText(sid, cloned.Summary)
	cloned.Detail = m.sanitizePlainText(sid, cloned.Detail)

	if repo := m.getRepo(); repo != nil {
		if err := repo.AppendBackgroundTaskEvent(ctx, tid, cloned); err != nil {
			return err
		}
	}

	if task != nil {
		task.appendInMemoryEvent(cloned)
		offset := uint64(0)
		if task.ring != nil {
			offset = task.ring.LatestOffset()
		}
		task.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          tid,
			Offset:          offset,
			TimestampUnixMs: cloned.TimestampUnixMs,
			Event: &corev1.BackgroundServerFrame_TaskTimelineEvent{
				TaskTimelineEvent: cloned,
			},
		})
	}
	return nil
}

// ListSessionTasks 返回指定会话的全部受管任务、持久化外部任务及关联自动化投影。
func (m *BackgroundManager) ListSessionTasks(ctx context.Context, sessionID string, includeHistorical, includeAutomations bool) ([]*corev1.BackgroundTaskSummary, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil
	}
	resp, err := m.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
		SessionId:          sid,
		IncludeHistorical:  includeHistorical,
		IncludeAutomations: includeAutomations,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetTasks(), nil
}

// ReconcileSessionHarnessClosed 在底层 HarnessSession 休眠、换段或关闭时，
// 将归属 sessionID 的活跃外部私有异步任务与非持久外部定时收敛为 TASK_STATUS_UNKNOWN（能力位归零），
// 落盘、广播 TaskStateChangedEvent 并返回全部已收敛摘要。
func (m *BackgroundManager) ReconcileSessionHarnessClosed(ctx context.Context, sessionID, reason string) ([]*corev1.BackgroundTaskSummary, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil
	}
	closeReason := strings.TrimSpace(reason)
	if closeReason == "" {
		closeReason = "harness_closed"
	}

	m.mu.RLock()
	var memCandidates []*managedTask
	for _, t := range m.tasks {
		if t != nil && t.sessionID == sid && t.kind != authPtyTaskKind {
			memCandidates = append(memCandidates, t)
		}
	}
	repo := m.repo
	epoch := m.daemonEpoch
	m.mu.RUnlock()

	nowMs := time.Now().UnixMilli()
	updatedByID := make(map[string]*corev1.BackgroundTaskSummary)

	for _, t := range memCandidates {
		t.mu.RLock()
		active := IsTaskStatusActive(t.status)
		cat := t.category
		durable := t.scheduleMeta != nil && t.scheduleMeta.GetDurable()
		t.mu.RUnlock()

		if !active || !shouldReconcileOnHarnessClose(cat, durable) {
			continue
		}

		m.flushAndCloseTaskOutput(t)

		t.mu.Lock()
		if !IsTaskStatusActive(t.status) {
			t.mu.Unlock()
			continue
		}
		t.status = corev1.TaskStatus_TASK_STATUS_UNKNOWN
		t.statusReason = closeReason
		t.updatedUnixMs = nowMs
		t.finishedUnixMs = nowMs
		summary := t.summaryLocked()
		t.mu.Unlock()

		if repo != nil {
			t.ioMu.Lock()
			relPath := t.logRelPath
			t.ioMu.Unlock()
			_ = repo.UpsertBackgroundTask(ctx, summary, relPath, epoch)
		}

		offset := uint64(0)
		if t.ring != nil {
			offset = t.ring.LatestOffset()
		}
		t.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          t.id,
			Offset:          offset,
			TimestampUnixMs: nowMs,
			Event: &corev1.BackgroundServerFrame_TaskStateChanged{
				TaskStateChanged: &corev1.TaskStateChangedEvent{
					Status:  corev1.TaskStatus_TASK_STATUS_UNKNOWN,
					Message: closeReason,
				},
			},
		})
		if t.ring != nil {
			t.ring.Compact(exitedTaskRingKeepBytes)
		}
		t.closeDone()
		m.publishNotice(summary)
		updatedByID[summary.GetTaskId()] = summary
	}
	if len(updatedByID) > 0 {
		m.pruneExitedTasks(nowMs)
	}

	// 兜底检查 SQLite 中可能存在但不在内存中的活跃外部任务。
	if repo != nil {
		dbActive, err := repo.ListBackgroundTasks(ctx, sid, "", corev1.TaskScope_TASK_SCOPE_UNSPECIFIED, false, sessionTaskRetentionCap)
		if err != nil {
			return nil, err
		}
		for _, rec := range dbActive {
			if rec == nil || updatedByID[rec.GetTaskId()] != nil {
				continue
			}
			durable := rec.GetScheduleMeta() != nil && rec.GetScheduleMeta().GetDurable()
			if !shouldReconcileOnHarnessClose(rec.GetCategory(), durable) {
				continue
			}
			rec.Status = corev1.TaskStatus_TASK_STATUS_UNKNOWN
			rec.StatusReason = closeReason
			rec.UpdatedUnixMs = nowMs
			rec.FinishedUnixMs = nowMs
			rec.Capabilities = &corev1.TaskCapabilities{}
			if err := repo.UpsertBackgroundTask(ctx, rec, "", epoch); err != nil {
				return nil, err
			}
			m.publishNotice(rec)
			updatedByID[rec.GetTaskId()] = rec
		}
	}

	out := make([]*corev1.BackgroundTaskSummary, 0, len(updatedByID))
	for _, s := range updatedByID {
		out = append(out, s)
	}
	return out, nil
}

func shouldReconcileOnHarnessClose(cat corev1.TaskCategory, durable bool) bool {
	switch cat {
	case corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND:
		return true
	case corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER:
		return !durable
	default:
		return false
	}
}

// DeleteSessionTasksAndLogs 在会话删除时终止该会话受管进程、清理内存残留、
// 删除 SQLite 会话后台任务记录并递归清理 task-logs/<session_id>/ 目录。
func (m *BackgroundManager) DeleteSessionTasksAndLogs(ctx context.Context, sessionID string) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil
	}

	var errs []error
	if _, err := m.KillBySession(sid); err != nil {
		errs = append(errs, err)
	}

	// 摘除内存中该会话的全部残留任务并停止定时器与异步写盘器。
	m.mu.Lock()
	var removed []*managedTask
	for id, t := range m.tasks {
		if t != nil && t.sessionID == sid && t.kind != authPtyTaskKind {
			removed = append(removed, t)
			delete(m.tasks, id)
			delete(m.acpHandles, id)
		}
	}
	repo := m.repo
	logStore := m.logStore
	m.mu.Unlock()

	for _, t := range removed {
		t.stopPromoteTimer()
		m.flushAndCloseTaskOutput(t)
		t.closeDone()
	}

	var dbPaths []string
	if repo != nil {
		paths, err := repo.DeleteSessionBackgroundTasks(ctx, sid)
		if err != nil {
			errs = append(errs, err)
		} else {
			dbPaths = paths
		}
	}

	if logStore != nil {
		for _, p := range dbPaths {
			if err := logStore.DeleteLog(p); err != nil {
				errs = append(errs, err)
			}
		}
		if err := logStore.DeleteSessionDir(sid); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// CountLiveExternalTasks 返回指定会话当前存活的外部异步命令、非持久定时任务及运行中 ACP 受管终端总数，
// 供 SessionActor 在闲置休眠判定（idleTTL）时保护后台任务不被误杀。
func (m *BackgroundManager) CountLiveExternalTasks(sessionID string) int {
	if m == nil {
		return 0
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return 0
	}

	m.mu.RLock()
	candidates := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		if t != nil && t.sessionID == sid && t.kind != authPtyTaskKind {
			candidates = append(candidates, t)
		}
	}
	m.mu.RUnlock()

	count := 0
	for _, t := range candidates {
		t.mu.RLock()
		st := t.status
		cat := t.category
		durable := t.scheduleMeta != nil && t.scheduleMeta.GetDurable()
		t.mu.RUnlock()

		switch cat {
		case corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL:
			if st == corev1.TaskStatus_TASK_STATUS_RUNNING {
				count++
			}
		case corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER:
			if !durable && IsTaskStatusActive(st) {
				count++
			}
		case corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL:
			if st == corev1.TaskStatus_TASK_STATUS_RUNNING {
				count++
			}
		}
	}
	return count
}

// IsToolCallUserStopped 报告指定会话与 toolCallID 关联的后台任务是否正处于用户手动直停流程
// 或已由用户手动直停收敛（status_reason == "stopped_by_user"）。
//
// 供 SessionActor 在接收紧随其后的 ToolCallCompleted(is_error=true) 时做无竞态识别，
// 防止手动终止被错误持久化为失败的工具调用。
func (m *BackgroundManager) IsToolCallUserStopped(sessionID, toolCallID string) bool {
	if m == nil {
		return false
	}
	sid := strings.TrimSpace(sessionID)
	tcid := strings.TrimSpace(toolCallID)
	if sid == "" || tcid == "" {
		return false
	}

	m.mu.RLock()
	candidates := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		if t != nil && t.sessionID == sid {
			candidates = append(candidates, t)
		}
	}
	m.mu.RUnlock()

	for _, t := range candidates {
		t.mu.RLock()
		match := t.toolCallID == tcid && (t.userStopping || strings.EqualFold(strings.TrimSpace(t.statusReason), "stopped_by_user"))
		t.mu.RUnlock()
		if match {
			return true
		}
	}
	return false
}

// stopObservedExternalTask 通过注入的协议原生单任务直停回调终止外部异步后台任务（如 Claude Code stop_task），
// 仅停止目标后台子任务而不中断当前活跃对话回合；成功后收敛任务状态为 CANCELLED（status_reason="stopped_by_user"）。
func (m *BackgroundManager) stopObservedExternalTask(ctx context.Context, task *managedTask) (*corev1.BackgroundTaskSummary, error) {
	if m == nil || task == nil {
		return nil, fmt.Errorf("%w: background task is nil", contracts.ErrInvalidArgument)
	}
	stopper := m.getExternalStopper()
	if stopper == nil {
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonTaskNotDirectlyStoppable,
			"external background task direct stop is not configured",
			nil,
		)
	}

	task.mu.Lock()
	if !IsTaskStatusActive(task.status) {
		summary := task.summaryLocked()
		task.mu.Unlock()
		return summary, nil
	}
	sessionID := task.sessionID
	sourceEngine := task.sourceEngine
	externalTaskID := strings.TrimSpace(task.externalTaskID)
	if !SupportsNativeExternalStop(task.category, sourceEngine, externalTaskID) {
		task.mu.Unlock()
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonTaskNotDirectlyStoppable,
			"background task does not support protocol-native direct stop",
			nil,
		)
	}
	task.userStopping = true
	task.mu.Unlock()

	if err := stopper(ctx, sessionID, sourceEngine, externalTaskID); err != nil {
		task.mu.Lock()
		task.userStopping = false
		task.mu.Unlock()
		return nil, err
	}

	m.flushAndCloseTaskOutput(task)

	nowMs := time.Now().UnixMilli()
	task.mu.Lock()
	wasActive := IsTaskStatusActive(task.status)
	task.status = corev1.TaskStatus_TASK_STATUS_CANCELLED
	task.statusReason = "stopped_by_user"
	task.userStopping = false
	task.updatedUnixMs = nowMs
	if task.finishedUnixMs == 0 {
		task.finishedUnixMs = nowMs
	}
	summary := task.summaryLocked()
	task.mu.Unlock()

	m.persistTaskMeta(ctx, task)
	m.pruneExcessTasks(ctx, task.sessionID, task.workspaceRoot)

	if wasActive {
		offset := uint64(0)
		if task.ring != nil {
			offset = task.ring.LatestOffset()
		}
		task.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          offset,
			TimestampUnixMs: nowMs,
			Event: &corev1.BackgroundServerFrame_TaskStateChanged{
				TaskStateChanged: &corev1.TaskStateChangedEvent{
					Status:  corev1.TaskStatus_TASK_STATUS_CANCELLED,
					Message: "stopped_by_user",
				},
			},
		})
		if task.ring != nil {
			task.ring.Compact(exitedTaskRingKeepBytes)
		}
		task.closeDone()
	}
	m.pruneExitedTasks(nowMs)
	m.publishNotice(summary)
	return summary, nil
}
