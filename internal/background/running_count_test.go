package background

import (
	"context"
	"runtime"
	"testing"
	"time"
)

func TestBackgroundManagerRunningTaskCount(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX sleep command used in this test")
	}
	mgr := NewBackgroundManager(ManagerConfig{
		DaemonEpoch: "epoch_bg_count",
	})
	defer func() { _ = mgr.KillAll() }()

	if got := mgr.RunningTaskCount(); got != 0 {
		t.Fatalf("expected initial RunningTaskCount=0, got %d", got)
	}

	_, _, err := mgr.StartSessionPty(context.Background(), StartSessionPtySpec{
		SessionID:     "sess_count",
		WorkspaceRoot: t.TempDir(),
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 10"},
		Title:         "sleep-task",
	})
	if err != nil {
		t.Fatalf("StartSessionPty: %v", err)
	}
	if got := mgr.RunningTaskCount(); got != 1 {
		t.Fatalf("expected RunningTaskCount=1 while running, got %d", got)
	}

	if _, err := mgr.KillBySession("sess_count"); err != nil {
		t.Fatalf("KillBySession: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for mgr.RunningTaskCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("expected RunningTaskCount=0 after kill, still got %d", mgr.RunningTaskCount())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
