package background

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charmbracelet/x/xpty"
	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

// ==============================
// 私有任务模型与进程组生命周期
// ==============================

type backgroundSubscriber struct {
	id       uint64                             // 订阅者唯一递增标识
	clientID string                             // 来源客户端标识（x-zephyr-client-id）
	ch       chan *corev1.BackgroundServerFrame // 面向单个 WatchBackground 写协程的有界帧队列
	closed   atomic.Bool                        // 标记订阅者是否已注销退出，避免继续投递帧
}

type spawnSpec struct {
	scope         corev1.TaskScope // 任务作用域（工作区级或会话级）
	sessionID     string           // 所属会话 ID（仅会话级任务非空）
	workspaceRoot string           // 子进程启动工作目录
	command       string           // 待启动可执行命令或 Shell 路径
	args          []string         // 命令参数列表
	env           []string         // 子进程环境变量列表
	cols          uint32           // 初始终端列数
	rows          uint32           // 初始终端行数
	title         string           // 任务展示标题
	kind          string           // 任务类型标识（如 user_pty / agent_pty）
	initialOwner  string           // 初始视口所有者客户端 ID
}

// managedTask 封装单个受管 PTY 任务的句柄、环形输出缓冲、订阅列表与可变运行态。
// 跨协程读写 status、exitCode、cols、rows、viewportOwnerClientID 与 subs 时必须持有 mu；
// done 在 pumpTask 完成尾部输出排空并广播终态帧后关闭。
type managedTask struct {
	id            string           // 任务全局唯一标识（bg_<uuid>）
	sessionID     string           // 归属会话 ID
	workspaceRoot string           // 任务工作目录
	scope         corev1.TaskScope // 任务生命周期作用域
	kind          string           // 任务类型标识
	command       string           // 启动命令
	title         string           // 任务标题
	createdUnixMs int64            // 创建时间戳（Unix 毫秒）

	pty  xpty.Pty        // 底层跨平台伪终端句柄
	cmd  *exec.Cmd       // 启动的子进程命令实例
	pid  int             // 子进程 PID
	pgid int             // 子进程所属进程组 PGID
	ring *ByteRingBuffer // 累计字节偏移量环形输出缓冲区

	mu                    sync.RWMutex                     // 保护以下运行态字段与订阅表的读写锁
	status                corev1.TaskStatus                // 当前任务运行状态
	exitCode              int32                            // 子进程退出码
	cols                  uint32                           // 当前 PTY 列数
	rows                  uint32                           // 当前 PTY 行数
	viewportOwnerClientID string                           // 当前拥有终端视口调整权（resize）的客户端 ID
	updatedUnixMs         int64                            // 最近一次状态或尺寸变更时间戳（Unix 毫秒）
	subs                  map[uint64]*backgroundSubscriber // 活跃订阅者集合
	done                  chan struct{}                    // 任务终态广播完成后的关闭信号通道
	closeOnce             sync.Once                        // 保证 PTY 句柄仅关闭一次
}

func (t *managedTask) summaryLocked() *corev1.BackgroundTaskSummary {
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
			// 慢消费者队列已满时直接丢弃该帧，防止阻塞 PTY 读取协程或其他健康订阅者。
		}
	}
}

func (m *BackgroundManager) spawnPtyTask(spec spawnSpec) (*managedTask, error) {
	pt, err := xpty.NewPty(int(spec.cols), int(spec.rows))
	if err != nil {
		return nil, fmt.Errorf("open pty: %w", err)
	}

	cmd := exec.Command(spec.command, spec.args...)
	cmd.Dir = spec.workspaceRoot
	if len(spec.env) > 0 {
		cmd.Env = spec.env
	} else {
		cmd.Env = append(os.Environ(), "TERM=xterm-256color")
	}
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

	nowMs := time.Now().UnixMilli()
	taskID := "bg_" + uuid.NewString()
	task := &managedTask{
		id:                    taskID,
		sessionID:             spec.sessionID,
		workspaceRoot:         spec.workspaceRoot,
		scope:                 spec.scope,
		kind:                  spec.kind,
		command:               spec.command,
		title:                 spec.title,
		createdUnixMs:         nowMs,
		updatedUnixMs:         nowMs,
		pty:                   pt,
		cmd:                   cmd,
		pid:                   pid,
		pgid:                  pgid,
		ring:                  NewByteRingBuffer(m.ringBufferBytes),
		status:                corev1.TaskStatus_TASK_STATUS_RUNNING,
		cols:                  spec.cols,
		rows:                  spec.rows,
		viewportOwnerClientID: spec.initialOwner,
		subs:                  make(map[uint64]*backgroundSubscriber),
		done:                  make(chan struct{}),
	}

	m.mu.Lock()
	m.tasks[taskID] = task
	m.mu.Unlock()

	m.publishNotice(task.summary())
	go m.pumpTask(task)
	return task, nil
}

func (m *BackgroundManager) pumpTask(task *managedTask) {
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		buf := make([]byte, 8192)
		for {
			n, err := task.pty.Read(buf)
			if n > 0 {
				chunk := make([]byte, n)
				copy(chunk, buf[:n])
				offset := task.ring.Write(chunk)
				task.broadcast(&corev1.BackgroundServerFrame{
					TaskId:          task.id,
					Offset:          offset,
					TimestampUnixMs: time.Now().UnixMilli(),
					Event: &corev1.BackgroundServerFrame_PtyOutput{
						PtyOutput: &corev1.PtyOutputEvent{Data: chunk},
					},
				})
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
		task.closeOnce.Do(func() { _ = task.pty.Close() })
		<-readDone
	}
	task.closeOnce.Do(func() { _ = task.pty.Close() })

	exitCode := int32(0)
	finalStatus := corev1.TaskStatus_TASK_STATUS_EXITED
	msg := "process exited"
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			exitCode = int32(exitErr.ExitCode())
			if exitCode < 0 {
				finalStatus = corev1.TaskStatus_TASK_STATUS_KILLED
				msg = "process killed"
			}
		} else {
			finalStatus = corev1.TaskStatus_TASK_STATUS_FAILED
			msg = waitErr.Error()
		}
	}

	task.mu.Lock()
	if task.status == corev1.TaskStatus_TASK_STATUS_KILLED {
		finalStatus = corev1.TaskStatus_TASK_STATUS_KILLED
		msg = "process killed"
	} else {
		task.status = finalStatus
	}
	task.exitCode = exitCode
	task.updatedUnixMs = time.Now().UnixMilli()
	summary := task.summaryLocked()
	task.mu.Unlock()

	task.broadcast(&corev1.BackgroundServerFrame{
		TaskId:          task.id,
		Offset:          task.ring.LatestOffset(),
		TimestampUnixMs: time.Now().UnixMilli(),
		Event: &corev1.BackgroundServerFrame_TaskStateChanged{
			TaskStateChanged: &corev1.TaskStateChangedEvent{
				Status:   summary.Status,
				ExitCode: exitCode,
				Message:  msg,
			},
		},
	})
	m.publishNotice(summary)
	close(task.done)
}

func (m *BackgroundManager) killTask(task *managedTask) error {
	task.mu.Lock()
	alreadyDone := task.status != corev1.TaskStatus_TASK_STATUS_RUNNING
	if !alreadyDone {
		task.status = corev1.TaskStatus_TASK_STATUS_KILLED
		task.updatedUnixMs = time.Now().UnixMilli()
	}
	task.mu.Unlock()

	var killErr error
	if m.supervisor != nil && task.pgid > 0 {
		killErr = m.supervisor.KillGroup(task.pgid)
	} else if task.cmd != nil && task.cmd.Process != nil {
		killErr = task.cmd.Process.Kill()
	}

	task.closeOnce.Do(func() {
		_ = task.pty.Close()
	})

	select {
	case <-task.done:
	case <-time.After(3 * time.Second):
	}
	return killErr
}
