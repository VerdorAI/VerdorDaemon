//go:build unix

package background

import (
	"context"
	"errors"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"google.golang.org/grpc/metadata"
)

type fakeWatchStream struct {
	corev1.BackgroundService_WatchBackgroundServer
	ctx    context.Context
	mu     sync.Mutex
	frames []*corev1.BackgroundServerFrame
	ch     chan *corev1.BackgroundServerFrame
}

func newFakeWatchStream(ctx context.Context) *fakeWatchStream {
	return &fakeWatchStream{
		ctx: ctx,
		ch:  make(chan *corev1.BackgroundServerFrame, 256),
	}
}

func (s *fakeWatchStream) Context() context.Context { return s.ctx }

func (s *fakeWatchStream) Send(f *corev1.BackgroundServerFrame) error {
	s.mu.Lock()
	s.frames = append(s.frames, f)
	s.mu.Unlock()
	select {
	case s.ch <- f:
	default:
	}
	return nil
}

func clientCtx(ctx context.Context, clientID string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs(
		contracts.MetadataClientKind, "cli",
		contracts.MetadataClientID, clientID,
	))
}

func TestByteRingBufferWrapAndReplay(t *testing.T) {
	ring := NewByteRingBuffer(10)
	ring.Write([]byte("012345"))
	data, end, trunc := ring.ReadSince(2)
	if trunc || end != 6 || string(data) != "2345" {
		t.Fatalf("unexpected replay: data=%q end=%d trunc=%v", data, end, trunc)
	}

	ring.Write([]byte("6789ABCDEF"))
	data, end, trunc = ring.ReadSince(2)
	if !trunc || end != 16 || string(data) != "6789ABCDEF" {
		t.Fatalf("unexpected wrapped replay: data=%q end=%d trunc=%v", data, end, trunc)
	}
}

func TestUserInteractivePtyEchoAndViewportArbitration(t *testing.T) {
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "epoch-bg-1")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	mgr := NewBackgroundManager(ManagerConfig{
		Supervisor:        sup,
		DaemonEpoch:       "epoch-bg-1",
		HeartbeatInterval: 200 * time.Millisecond,
	})
	defer func() { _ = mgr.KillAll() }()

	ctxA := clientCtx(context.Background(), "client-A")
	ctxB := clientCtx(context.Background(), "client-B")

	createResp, err := mgr.CreateUserTerminal(ctxA, &corev1.CreateUserTerminalRequest{
		WorkspaceRoot: t.TempDir(),
		Shell:         "/bin/sh",
		Cols:          80,
		Rows:          24,
		Title:         "User Shell",
	})
	if err != nil {
		t.Fatalf("CreateUserTerminal: %v", err)
	}
	taskID := createResp.GetTask().GetTaskId()
	if createResp.GetTask().GetScope() != corev1.TaskScope_TASK_SCOPE_WORKSPACE {
		t.Fatalf("expected TASK_SCOPE_WORKSPACE, got %v", createResp.GetTask().GetScope())
	}

	// Start watching the PTY output.
	watchCtx, cancelWatch := context.WithCancel(ctxA)
	defer cancelWatch()
	stream := newFakeWatchStream(watchCtx)
	watchErrCh := make(chan error, 1)
	go func() {
		watchErrCh <- mgr.WatchBackground(&corev1.WatchBackgroundRequest{
			TaskId:      taskID,
			AfterOffset: 0,
		}, stream)
	}()

	// Write "echo hello_zephyr\n" and verify output arrives.
	_, err = mgr.ControlBackground(ctxA, &corev1.ControlBackgroundRequest{
		TaskId: taskID,
		Action: &corev1.ControlBackgroundRequest_WritePtyInput{
			WritePtyInput: &corev1.WritePtyInputAction{Data: []byte("echo hello_zephyr\n")},
		},
	})
	if err != nil {
		t.Fatalf("WritePtyInput: %v", err)
	}

	var collected strings.Builder
	gotEcho := false
	gotHeartbeat := false
	deadline := time.After(4 * time.Second)
	for !gotEcho || !gotHeartbeat {
		select {
		case f := <-stream.ch:
			if out := f.GetPtyOutput(); out != nil {
				collected.Write(out.GetData())
				if strings.Contains(collected.String(), "hello_zephyr") {
					gotEcho = true
				}
			}
			if f.GetHeartbeat() != nil {
				gotHeartbeat = true
			}
		case <-deadline:
			t.Fatalf("timeout waiting echo=%v heartbeat=%v output=%q", gotEcho, gotHeartbeat, collected.String())
		}
	}

	// Viewport arbitration: client-A owns viewport initially; client-B resize must be rejected.
	resizeB, err := mgr.ControlBackground(ctxB, &corev1.ControlBackgroundRequest{
		TaskId: taskID,
		Action: &corev1.ControlBackgroundRequest_ResizePty{
			ResizePty: &corev1.ResizePtyAction{Cols: 100, Rows: 30},
		},
	})
	if err != nil {
		t.Fatalf("ResizePty client-B: %v", err)
	}
	if resizeB.GetOk() {
		t.Fatalf("expected non-owner client-B resize rejected, got ok=true")
	}
	if resizeB.GetTask().GetCols() != 80 || resizeB.GetTask().GetRows() != 24 {
		t.Fatalf("expected dimensions unchanged 80x24, got %dx%d", resizeB.GetTask().GetCols(), resizeB.GetTask().GetRows())
	}

	// Client-B explicitly claims viewport, then resizes successfully.
	claimB, err := mgr.ControlBackground(ctxB, &corev1.ControlBackgroundRequest{
		TaskId: taskID,
		Action: &corev1.ControlBackgroundRequest_ClaimViewport{
			ClaimViewport: &corev1.ClaimViewportAction{Cols: 110, Rows: 40},
		},
	})
	if err != nil {
		t.Fatalf("ClaimViewport client-B: %v", err)
	}
	if !claimB.GetOk() || claimB.GetTask().GetViewportOwnerClientId() != "client-B" || claimB.GetTask().GetCols() != 110 {
		t.Fatalf("unexpected claim response: %+v", claimB)
	}

	// Now client-A resize must be rejected while client-B resize succeeds.
	resizeA, err := mgr.ControlBackground(ctxA, &corev1.ControlBackgroundRequest{
		TaskId: taskID,
		Action: &corev1.ControlBackgroundRequest_ResizePty{
			ResizePty: &corev1.ResizePtyAction{Cols: 90, Rows: 25},
		},
	})
	if err != nil || resizeA.GetOk() {
		t.Fatalf("expected client-A resize rejected after client-B claim: resp=%+v err=%v", resizeA, err)
	}

	cancelWatch()
	<-watchErrCh
}

func TestSessionScopePtyCascadeKillPreservesWorkspacePty(t *testing.T) {
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "epoch-bg-2")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	mgr := NewBackgroundManager(ManagerConfig{
		Supervisor:  sup,
		DaemonEpoch: "epoch-bg-2",
	})
	defer func() { _ = mgr.KillAll() }()

	// Create a workspace-scoped User Interactive PTY.
	userResp, err := mgr.CreateUserTerminal(clientCtx(context.Background(), "cli-1"), &corev1.CreateUserTerminalRequest{
		WorkspaceRoot: t.TempDir(),
		Shell:         "/bin/sh",
	})
	if err != nil {
		t.Fatalf("CreateUserTerminal: %v", err)
	}
	userTaskID := userResp.GetTask().GetTaskId()

	// Spawn a session-scoped Agent Background PTY with a child process.
	_, sessionPGID, err := mgr.StartSessionPty(context.Background(), StartSessionPtySpec{
		SessionID:     "sess-bg-1",
		WorkspaceRoot: t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 60 & wait"},
		Title:         "Agent Build",
	})
	if err != nil {
		t.Fatalf("StartSessionPty: %v", err)
	}
	time.Sleep(120 * time.Millisecond)
	if err := syscall.Kill(-sessionPGID, 0); err != nil {
		t.Fatalf("expected session pty pgid %d alive: %v", sessionPGID, err)
	}

	// KillBySession must wipe the session PTY tree and leave User Interactive PTY alive.
	killed, err := mgr.KillBySession("sess-bg-1")
	if err != nil {
		t.Fatalf("KillBySession: %v", err)
	}
	if killed != 1 {
		t.Fatalf("expected killed=1, got %d", killed)
	}

	var probeErr error
	for i := 0; i < 40; i++ {
		probeErr = syscall.Kill(-sessionPGID, 0)
		if errors.Is(probeErr, syscall.ESRCH) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !errors.Is(probeErr, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for session pgid %d, got %v", sessionPGID, probeErr)
	}

	// Verify workspace User Interactive PTY is still running.
	listResp, err := mgr.ListBackgroundTasks(context.Background(), &corev1.ListBackgroundTasksRequest{
		Scope: corev1.TaskScope_TASK_SCOPE_WORKSPACE,
	})
	if err != nil {
		t.Fatalf("ListBackgroundTasks: %v", err)
	}
	foundAlive := false
	for _, task := range listResp.GetTasks() {
		if task.GetTaskId() == userTaskID && task.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING {
			foundAlive = true
		}
	}
	if !foundAlive {
		t.Fatalf("expected workspace user terminal %s to remain RUNNING", userTaskID)
	}
}
