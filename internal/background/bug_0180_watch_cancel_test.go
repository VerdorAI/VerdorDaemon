//go:build unix

package background

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBug0180_WatchBackgroundCancelReturnsCanceledStatus(t *testing.T) {
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "epoch-bug0180")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	mgr := NewBackgroundManager(ManagerConfig{
		Supervisor:        sup,
		DaemonEpoch:       "epoch-bug0180",
		HeartbeatInterval: time.Hour,
	})
	defer func() { _ = mgr.KillAll() }()

	ctxA := clientCtx(context.Background(), "client-bug0180")
	createResp, err := mgr.CreateUserTerminal(ctxA, &corev1.CreateUserTerminalRequest{
		WorkspaceRoot: t.TempDir(),
		Shell:         "/bin/sh",
		Cols:          80,
		Rows:          24,
		Title:         "bug0180-cancel",
	})
	if err != nil {
		t.Fatalf("CreateUserTerminal: %v", err)
	}
	taskID := createResp.GetTask().GetTaskId()

	// 1. 客户端主动取消应精确返回 codes.Canceled（绝非 codes.Unknown）。
	watchCtx, cancelWatch := context.WithCancel(ctxA)
	errCh := make(chan error, 1)
	go func() {
		errCh <- mgr.WatchBackground(&corev1.WatchBackgroundRequest{TaskId: taskID}, newFakeWatchStream(watchCtx))
	}()
	time.Sleep(30 * time.Millisecond)
	cancelWatch()

	select {
	case wErr := <-errCh:
		if got := status.Code(wErr); got != codes.Canceled {
			t.Fatalf("WatchBackground cancel code = %v (err=%v), want codes.Canceled", got, wErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WatchBackground cancel exit")
	}

	// 2. 上下文超时应精确返回 codes.DeadlineExceeded。
	dlCtx, dlCancel := context.WithTimeout(ctxA, 40*time.Millisecond)
	defer dlCancel()
	dlErr := mgr.WatchBackground(&corev1.WatchBackgroundRequest{TaskId: taskID}, newFakeWatchStream(dlCtx))
	if got := status.Code(dlErr); got != codes.DeadlineExceeded {
		t.Fatalf("WatchBackground timeout code = %v (err=%v), want codes.DeadlineExceeded", got, dlErr)
	}
}
