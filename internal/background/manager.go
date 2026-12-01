// Package background hosts managed workspace User Interactive PTYs and
// session-scoped Agent Background PTYs using charmbracelet/x/xpty and
// ProcessSupervisor process-group isolation.
package background

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charmbracelet/x/xpty"
	"github.com/google/uuid"
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	defaultCols              = 120
	defaultRows              = 36
	defaultHeartbeatInterval = 25 * time.Second
	subscriberQueueSize      = 256
	replayChunkBytes         = 32 * 1024
)

// NoticePublisher publishes background task lifecycle transitions onto the global NoticeBus.
type NoticePublisher interface {
	PublishBackgroundTask(notice *corev1.BackgroundTaskNotice)
}

// ManagerConfig configures a BackgroundManager instance.
type ManagerConfig struct {
	Supervisor        *supervisor.ProcessSupervisor
	Workspace         contracts.WorkspaceManager
	NoticePublisher   NoticePublisher
	DaemonEpoch       string
	HeartbeatInterval time.Duration
	RingBufferBytes   int
}

// StartSessionPtySpec describes a session-scoped Agent Background PTY to spawn.
type StartSessionPtySpec struct {
	SessionID     string
	WorkspaceRoot string
	Command       string
	Args          []string
	Env           []string
	Cols          uint32
	Rows          uint32
	Title         string
	Kind          string
}

type backgroundSubscriber struct {
	id       uint64
	clientID string
	ch       chan *corev1.BackgroundServerFrame
	closed   atomic.Bool
}

type managedTask struct {
	id            string
	sessionID     string
	workspaceRoot string
	scope         corev1.TaskScope
	kind          string
	command       string
	title         string
	createdUnixMs int64

	pty  xpty.Pty
	cmd  *exec.Cmd
	pid  int
	pgid int
	ring *ByteRingBuffer

	mu                    sync.RWMutex
	status                corev1.TaskStatus
	exitCode              int32
	cols                  uint32
	rows                  uint32
	viewportOwnerClientID string
	updatedUnixMs         int64
	subs                  map[uint64]*backgroundSubscriber
	done                  chan struct{}
	closeOnce             sync.Once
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
			// Drop frame for slow PTY watcher without blocking PTY reader or other watchers.
		}
	}
}

// BackgroundManager implements corev1.BackgroundServiceServer and manages both
// workspace-scoped User Interactive PTYs and session-scoped Agent Background PTYs.
type BackgroundManager struct {
	corev1.UnimplementedBackgroundServiceServer

	supervisor        *supervisor.ProcessSupervisor
	workspace         contracts.WorkspaceManager
	noticePublisher   NoticePublisher
	daemonEpoch       string
	heartbeatInterval time.Duration
	ringBufferBytes   int

	nextSubID atomic.Uint64
	mu        sync.RWMutex
	tasks     map[string]*managedTask
}

// NewBackgroundManager constructs a BackgroundManager.
func NewBackgroundManager(cfg ManagerConfig) *BackgroundManager {
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = defaultHeartbeatInterval
	}
	ringBytes := cfg.RingBufferBytes
	if ringBytes <= 0 {
		ringBytes = DefaultRingBufferBytes
	} else if ringBytes < MinRingBufferBytes {
		ringBytes = MinRingBufferBytes
	} else if ringBytes > MaxRingBufferBytes {
		ringBytes = MaxRingBufferBytes
	}
	return &BackgroundManager{
		supervisor:        cfg.Supervisor,
		workspace:         cfg.Workspace,
		noticePublisher:   cfg.NoticePublisher,
		daemonEpoch:       cfg.DaemonEpoch,
		heartbeatInterval: hb,
		ringBufferBytes:   ringBytes,
		tasks:             make(map[string]*managedTask),
	}
}

// CreateUserTerminal creates a TASK_SCOPE_WORKSPACE interactive PTY.
func (m *BackgroundManager) CreateUserTerminal(ctx context.Context, req *corev1.CreateUserTerminalRequest) (*corev1.CreateUserTerminalResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}

	wsRoot := req.GetWorkspaceRoot()
	if wsRoot != "" && m.workspace != nil {
		resolved, err := m.workspace.ValidateRoot(ctx, wsRoot)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid workspace_root: %v", err)
		}
		wsRoot = resolved
	} else if wsRoot == "" {
		wsRoot, _ = os.Getwd()
	}

	shellPath := req.GetShell()
	if shellPath == "" {
		shellPath = defaultShell()
	}

	cols := req.GetCols()
	if cols == 0 {
		cols = defaultCols
	}
	rows := req.GetRows()
	if rows == 0 {
		rows = defaultRows
	}
	title := req.GetTitle()
	if title == "" {
		title = "Terminal"
	}

	clientID := extractClientID(ctx)
	task, err := m.spawnPtyTask(spawnSpec{
		scope:         corev1.TaskScope_TASK_SCOPE_WORKSPACE,
		workspaceRoot: wsRoot,
		command:       shellPath,
		cols:          cols,
		rows:          rows,
		title:         title,
		kind:          "user_pty",
		initialOwner:  clientID,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create user terminal: %v", err)
	}

	return &corev1.CreateUserTerminalResponse{
		Task: task.summary(),
	}, nil
}

// StartSessionPty spawns a TASK_SCOPE_SESSION Agent Background PTY owned by sessionID.
// When DeleteSession or KillBySession is invoked for sessionID, the entire process
// group (-pgid / Job Object) is cascade-terminated.
func (m *BackgroundManager) StartSessionPty(ctx context.Context, spec StartSessionPtySpec) (*corev1.BackgroundTaskSummary, int, error) {
	if spec.SessionID == "" {
		return nil, 0, fmt.Errorf("background: session_id is required")
	}
	cmdName := spec.Command
	if cmdName == "" {
		cmdName = defaultShell()
	}
	wsRoot := spec.WorkspaceRoot
	if wsRoot == "" {
		wsRoot, _ = os.Getwd()
	}
	cols := spec.Cols
	if cols == 0 {
		cols = defaultCols
	}
	rows := spec.Rows
	if rows == 0 {
		rows = defaultRows
	}
	kind := spec.Kind
	if kind == "" {
		kind = "agent_pty"
	}
	title := spec.Title
	if title == "" {
		title = cmdName
	}

	task, err := m.spawnPtyTask(spawnSpec{
		scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		sessionID:     spec.SessionID,
		workspaceRoot: wsRoot,
		command:       cmdName,
		args:          spec.Args,
		env:           spec.Env,
		cols:          cols,
		rows:          rows,
		title:         title,
		kind:          kind,
	})
	if err != nil {
		return nil, 0, err
	}
	return task.summary(), task.pgid, nil
}

type spawnSpec struct {
	scope         corev1.TaskScope
	sessionID     string
	workspaceRoot string
	command       string
	args          []string
	env           []string
	cols          uint32
	rows          uint32
	title         string
	kind          string
	initialOwner  string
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

	// On Unix, close the parent copy of the slave FD right after Start so that
	// master.Read returns EOF/EIO promptly once the child process exits.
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

	// Give reader a short window to flush trailing output before closing master.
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

// ListBackgroundTasks returns filtered background tasks.
func (m *BackgroundManager) ListBackgroundTasks(_ context.Context, req *corev1.ListBackgroundTasksRequest) (*corev1.ListBackgroundTasksResponse, error) {
	var sessionFilter, workspaceFilter string
	var scopeFilter corev1.TaskScope
	if req != nil {
		sessionFilter = req.GetSessionId()
		workspaceFilter = strings.TrimSpace(req.GetWorkspaceRoot())
		if workspaceFilter != "" {
			if resolved, err := filepath.EvalSymlinks(workspaceFilter); err == nil {
				workspaceFilter = resolved
			} else {
				workspaceFilter = filepath.Clean(workspaceFilter)
			}
		}
		scopeFilter = req.GetScope()
	}

	m.mu.RLock()
	list := make([]*corev1.BackgroundTaskSummary, 0, len(m.tasks))
	for _, t := range m.tasks {
		s := t.summary()
		if sessionFilter != "" && s.SessionId != sessionFilter {
			continue
		}
		if workspaceFilter != "" && s.WorkspaceRoot != workspaceFilter {
			continue
		}
		if scopeFilter != corev1.TaskScope_TASK_SCOPE_UNSPECIFIED && s.Scope != scopeFilter {
			continue
		}
		list = append(list, s)
	}
	m.mu.RUnlock()

	sort.Slice(list, func(i, j int) bool {
		return list[i].CreatedUnixMs < list[j].CreatedUnixMs
	})
	return &corev1.ListBackgroundTasksResponse{Tasks: list}, nil
}

// WatchBackground replays buffered PTY bytes after after_offset and streams live
// output, resize/viewport events, state changes, and 25s heartbeats from a single
// dedicated writer goroutine (this RPC handler goroutine).
func (m *BackgroundManager) WatchBackground(req *corev1.WatchBackgroundRequest, stream corev1.BackgroundService_WatchBackgroundServer) error {
	if req == nil || req.GetTaskId() == "" {
		return status.Error(codes.InvalidArgument, "task_id is required")
	}
	task := m.getTask(req.GetTaskId())
	if task == nil {
		return status.Errorf(codes.NotFound, "background task %q not found", req.GetTaskId())
	}

	sub := &backgroundSubscriber{
		id:       m.nextSubID.Add(1),
		clientID: extractClientID(stream.Context()),
		ch:       make(chan *corev1.BackgroundServerFrame, subscriberQueueSize),
	}

	// Register subscriber before reading ring snapshot so we do not miss bytes
	// produced concurrently between replay and live streaming.
	task.mu.Lock()
	task.subs[sub.id] = sub
	summary := task.summaryLocked()
	task.mu.Unlock()

	defer func() {
		sub.closed.Store(true)
		task.mu.Lock()
		delete(task.subs, sub.id)
		task.mu.Unlock()
	}()

	// Replay bytes after requested offset.
	replayData, replayEndOffset, _ := task.ring.ReadSince(req.GetAfterOffset())
	if len(replayData) > 0 {
		cursor := replayEndOffset - uint64(len(replayData))
		for len(replayData) > 0 {
			n := min(len(replayData), replayChunkBytes)
			chunk := replayData[:n]
			replayData = replayData[n:]
			cursor += uint64(n)
			if err := stream.Send(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          cursor,
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.BackgroundServerFrame_PtyOutput{
					PtyOutput: &corev1.PtyOutputEvent{Data: chunk},
				},
			}); err != nil {
				return err
			}
		}
	}

	// Inform watcher of current viewport owner if already set.
	if summary.ViewportOwnerClientId != "" {
		if err := stream.Send(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          replayEndOffset,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.BackgroundServerFrame_ViewportOwnerChanged{
				ViewportOwnerChanged: &corev1.ViewportOwnerChangedEvent{
					OwnerClientId: summary.ViewportOwnerClientId,
					Cols:          summary.Cols,
					Rows:          summary.Rows,
				},
			},
		}); err != nil {
			return err
		}
	}

	// If task already finished before attach, emit terminal state and close cleanly.
	if summary.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		return stream.Send(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          replayEndOffset,
			TimestampUnixMs: time.Now().UnixMilli(),
			Event: &corev1.BackgroundServerFrame_TaskStateChanged{
				TaskStateChanged: &corev1.TaskStateChangedEvent{
					Status:   summary.Status,
					ExitCode: summary.ExitCode,
					Message:  "task completed",
				},
			},
		})
	}

	ticker := time.NewTicker(m.heartbeatInterval)
	defer ticker.Stop()

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case frame := <-sub.ch:
			// Deduplicate bytes already sent during replay.
			if frame.GetPtyOutput() != nil && frame.GetOffset() <= replayEndOffset {
				continue
			}
			if err := stream.Send(frame); err != nil {
				return err
			}
			if frame.GetTaskStateChanged() != nil {
				st := frame.GetTaskStateChanged().GetStatus()
				if st != corev1.TaskStatus_TASK_STATUS_RUNNING {
					return nil
				}
			}
		case <-ticker.C:
			if err := stream.Send(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          task.ring.LatestOffset(),
				TimestampUnixMs: time.Now().UnixMilli(),
				Event: &corev1.BackgroundServerFrame_Heartbeat{
					Heartbeat: &corev1.BackgroundHeartbeatEvent{
						DaemonEpoch:  m.daemonEpoch,
						LatestOffset: task.ring.LatestOffset(),
					},
				},
			}); err != nil {
				return err
			}
		case <-task.done:
			// Drain any queued frames (including final state change) then exit.
			for {
				select {
				case frame := <-sub.ch:
					if frame.GetPtyOutput() != nil && frame.GetOffset() <= replayEndOffset {
						continue
					}
					if err := stream.Send(frame); err != nil {
						return err
					}
				default:
					return nil
				}
			}
		}
	}
}

// ControlBackground executes PTY input, viewport claim, resize arbitration, or kill actions.
func (m *BackgroundManager) ControlBackground(ctx context.Context, req *corev1.ControlBackgroundRequest) (*corev1.ControlBackgroundResponse, error) {
	if req == nil || req.GetTaskId() == "" {
		return nil, status.Error(codes.InvalidArgument, "task_id is required")
	}
	task := m.getTask(req.GetTaskId())
	if task == nil {
		return nil, status.Errorf(codes.NotFound, "background task %q not found", req.GetTaskId())
	}

	clientID := extractClientID(ctx)

	switch act := req.Action.(type) {
	case *corev1.ControlBackgroundRequest_WritePtyInput:
		data := act.WritePtyInput.GetData()
		if len(data) == 0 {
			return &corev1.ControlBackgroundResponse{Ok: true, Task: task.summary()}, nil
		}
		task.mu.RLock()
		running := task.status == corev1.TaskStatus_TASK_STATUS_RUNNING
		task.mu.RUnlock()
		if !running {
			return nil, status.Error(codes.FailedPrecondition, "background task is not running")
		}
		if _, err := task.pty.Write(data); err != nil {
			if errors.Is(err, io.ErrClosedPipe) || errors.Is(err, os.ErrClosed) {
				return nil, status.Error(codes.FailedPrecondition, "pty is closed")
			}
			return nil, status.Errorf(codes.Internal, "write pty input: %v", err)
		}
		return &corev1.ControlBackgroundResponse{Ok: true, Task: task.summary()}, nil

	case *corev1.ControlBackgroundRequest_ClaimViewport:
		if clientID == "" {
			return nil, status.Error(codes.InvalidArgument, "x-zephyr-client-id metadata is required to claim viewport")
		}
		cols := act.ClaimViewport.GetCols()
		rows := act.ClaimViewport.GetRows()

		task.mu.Lock()
		task.viewportOwnerClientID = clientID
		resized := false
		if cols > 0 && rows > 0 && task.status == corev1.TaskStatus_TASK_STATUS_RUNNING {
			if err := task.pty.Resize(int(cols), int(rows)); err != nil {
				task.mu.Unlock()
				return nil, status.Errorf(codes.Internal, "resize pty on claim: %v", err)
			}
			task.cols = cols
			task.rows = rows
			resized = true
		}
		task.updatedUnixMs = time.Now().UnixMilli()
		summary := task.summaryLocked()
		task.mu.Unlock()

		nowMs := time.Now().UnixMilli()
		offset := task.ring.LatestOffset()
		task.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          offset,
			TimestampUnixMs: nowMs,
			Event: &corev1.BackgroundServerFrame_ViewportOwnerChanged{
				ViewportOwnerChanged: &corev1.ViewportOwnerChangedEvent{
					OwnerClientId: clientID,
					Cols:          summary.Cols,
					Rows:          summary.Rows,
				},
			},
		})
		if resized {
			task.broadcast(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          offset,
				TimestampUnixMs: nowMs,
				Event: &corev1.BackgroundServerFrame_PtyResized{
					PtyResized: &corev1.PtyResizedEvent{
						Cols:          summary.Cols,
						Rows:          summary.Rows,
						OwnerClientId: clientID,
					},
				},
			})
		}
		return &corev1.ControlBackgroundResponse{
			Ok:      true,
			Message: "viewport claimed",
			Task:    summary,
		}, nil

	case *corev1.ControlBackgroundRequest_ResizePty:
		cols := act.ResizePty.GetCols()
		rows := act.ResizePty.GetRows()
		if cols == 0 || rows == 0 {
			return nil, status.Error(codes.InvalidArgument, "cols and rows must be > 0")
		}

		task.mu.Lock()
		if task.status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			summary := task.summaryLocked()
			task.mu.Unlock()
			return &corev1.ControlBackgroundResponse{
				Ok:      false,
				Message: "task is not running",
				Task:    summary,
			}, nil
		}

		ownerChanged := false
		if task.viewportOwnerClientID == "" && clientID != "" {
			// First active resize claims viewport ownership when unowned.
			task.viewportOwnerClientID = clientID
			ownerChanged = true
		} else if task.viewportOwnerClientID != "" && task.viewportOwnerClientID != clientID {
			// Reject passive/non-owner resize to prevent multi-client resize thrashing.
			summary := task.summaryLocked()
			task.mu.Unlock()
			return &corev1.ControlBackgroundResponse{
				Ok:      false,
				Message: fmt.Sprintf("viewport owned by %s", summary.ViewportOwnerClientId),
				Task:    summary,
			}, nil
		}

		if err := task.pty.Resize(int(cols), int(rows)); err != nil {
			task.mu.Unlock()
			return nil, status.Errorf(codes.Internal, "resize pty: %v", err)
		}
		task.cols = cols
		task.rows = rows
		task.updatedUnixMs = time.Now().UnixMilli()
		summary := task.summaryLocked()
		task.mu.Unlock()

		nowMs := time.Now().UnixMilli()
		offset := task.ring.LatestOffset()
		if ownerChanged {
			task.broadcast(&corev1.BackgroundServerFrame{
				TaskId:          task.id,
				Offset:          offset,
				TimestampUnixMs: nowMs,
				Event: &corev1.BackgroundServerFrame_ViewportOwnerChanged{
					ViewportOwnerChanged: &corev1.ViewportOwnerChangedEvent{
						OwnerClientId: summary.ViewportOwnerClientId,
						Cols:          cols,
						Rows:          rows,
					},
				},
			})
		}
		task.broadcast(&corev1.BackgroundServerFrame{
			TaskId:          task.id,
			Offset:          offset,
			TimestampUnixMs: nowMs,
			Event: &corev1.BackgroundServerFrame_PtyResized{
				PtyResized: &corev1.PtyResizedEvent{
					Cols:          cols,
					Rows:          rows,
					OwnerClientId: summary.ViewportOwnerClientId,
				},
			},
		})
		return &corev1.ControlBackgroundResponse{
			Ok:      true,
			Message: "resized",
			Task:    summary,
		}, nil

	case *corev1.ControlBackgroundRequest_KillTask:
		if err := m.killTask(task); err != nil {
			return nil, status.Errorf(codes.Internal, "kill task: %v", err)
		}
		return &corev1.ControlBackgroundResponse{
			Ok:      true,
			Message: "task killed",
			Task:    task.summary(),
		}, nil

	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported or missing control action")
	}
}

// KillBySession cascade-terminates all TASK_SCOPE_SESSION tasks owned by sessionID.
// TASK_SCOPE_WORKSPACE user terminals are deliberately untouched.
func (m *BackgroundManager) KillBySession(sessionID string) (uint32, error) {
	if sessionID == "" {
		return 0, nil
	}
	m.mu.RLock()
	var targets []*managedTask
	for _, t := range m.tasks {
		if t.scope == corev1.TaskScope_TASK_SCOPE_SESSION && t.sessionID == sessionID {
			targets = append(targets, t)
		}
	}
	m.mu.RUnlock()

	var errs []error
	var killed uint32
	for _, t := range targets {
		if err := m.killTask(t); err != nil {
			errs = append(errs, err)
		} else {
			killed++
		}
	}
	return killed, errors.Join(errs...)
}

// KillAll terminates every managed background task (both workspace and session scopes).
func (m *BackgroundManager) KillAll() error {
	m.mu.RLock()
	targets := make([]*managedTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		targets = append(targets, t)
	}
	m.mu.RUnlock()

	var errs []error
	for _, t := range targets {
		if err := m.killTask(t); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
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

func (m *BackgroundManager) getTask(taskID string) *managedTask {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.tasks[taskID]
}

func (m *BackgroundManager) publishNotice(summary *corev1.BackgroundTaskSummary) {
	if m.noticePublisher == nil || summary == nil {
		return
	}
	m.noticePublisher.PublishBackgroundTask(&corev1.BackgroundTaskNotice{
		TaskId:        summary.TaskId,
		SessionId:     summary.SessionId,
		WorkspaceRoot: summary.WorkspaceRoot,
		Scope:         summary.Scope,
		Status:        summary.Status,
		Title:         summary.Title,
	})
}

func extractClientID(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(contracts.MetadataClientID); len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func defaultShell() string {
	if runtime.GOOS == "windows" {
		if comspec := os.Getenv("COMSPEC"); comspec != "" {
			return comspec
		}
		return "cmd.exe"
	}
	if sh := os.Getenv("SHELL"); sh != "" {
		return sh
	}
	return "/bin/sh"
}

func waitPtyCommand(cmd *exec.Cmd) error {
	if runtime.GOOS == "windows" {
		return xpty.WaitProcess(context.Background(), cmd)
	}
	return cmd.Wait()
}
