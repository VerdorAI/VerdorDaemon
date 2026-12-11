package background

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestStartAuthPtyIsolationAndExit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell test uses /bin/sh")
	}
	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-auth"})
	defer func() { _ = mgr.KillAll() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	taskID, doneCh, err := mgr.StartAuthPty(ctx, contracts.AuthPtySpec{
		ProviderID: "gemini-cli",
		Command:    "/bin/sh",
		Args:       []string{"-c", "echo auth-ok; exit 0"},
		Dir:        t.TempDir(),
	})
	if err != nil {
		t.Fatalf("StartAuthPty failed: %v", err)
	}
	if strings.TrimSpace(taskID) == "" {
		t.Fatalf("expected non-empty taskID")
	}

	// 认证 PTY 不得出现在右侧工作区/会话常规终端列表中。
	listed, err := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{})
	if err != nil {
		t.Fatalf("ListBackgroundTasks failed: %v", err)
	}
	for _, item := range listed.GetTasks() {
		if item.GetTaskId() == taskID {
			t.Fatalf("auth pty %s leaked into ListBackgroundTasks", taskID)
		}
	}

	select {
	case res, ok := <-doneCh:
		if !ok {
			t.Fatalf("doneCh closed without result")
		}
		if res.ExitCode != 0 || res.Err != nil {
			t.Fatalf("unexpected auth pty exit: code=%d err=%v tail=%q", res.ExitCode, res.Err, res.Tail)
		}
		if !strings.Contains(res.Tail, "auth-ok") {
			t.Fatalf("expected tail to contain auth-ok, got %q", res.Tail)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for auth pty exit")
	}
}

func TestStartAuthPtyContextCancelKillsProcess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell test uses /bin/sh")
	}
	mgr := NewBackgroundManager(ManagerConfig{DaemonEpoch: "ep-auth-cancel"})
	defer func() { _ = mgr.KillAll() }()

	ctx, cancel := context.WithCancel(context.Background())
	_, doneCh, err := mgr.StartAuthPty(ctx, contracts.AuthPtySpec{
		ProviderID: "cursor",
		Command:    "/bin/sh",
		Args:       []string{"-c", "sleep 30"},
		Dir:        t.TempDir(),
	})
	if err != nil {
		t.Fatalf("StartAuthPty failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case res := <-doneCh:
		if res.Err == nil && res.ExitCode == 0 {
			t.Fatalf("expected canceled auth pty to fail/non-zero, got %+v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for canceled auth pty termination")
	}
}
