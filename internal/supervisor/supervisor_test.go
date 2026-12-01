//go:build unix

package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestSupervisorKillBySessionReapsProcessTree(t *testing.T) {
	stateDir := t.TempDir()
	sup, err := NewProcessSupervisor(stateDir, "epoch-1")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	// Spawn a shell that spawns a child sleep and ignores SIGTERM to test escalation too.
	mp, err := sup.StartCommand(context.Background(), ProcessSpec{
		Name:      "/bin/sh",
		Args:      []string{"-c", "sleep 60 & wait"},
		Scope:     "session",
		SessionID: "sess-tree",
		Label:     "test-tree",
	})
	if err != nil {
		t.Fatalf("StartCommand: %v", err)
	}
	pgid := mp.Record.PGID
	if pgid <= 0 {
		t.Fatalf("expected positive pgid, got %d", pgid)
	}

	// Reap zombie child goroutine so kernel clears process group promptly after kill.
	done := make(chan error, 1)
	go func() {
		done <- mp.Wait()
	}()

	// Give shell a moment to fork child sleep.
	time.Sleep(100 * time.Millisecond)
	if err := syscall.Kill(-pgid, 0); err != nil {
		t.Fatalf("expected process group %d alive before kill: %v", pgid, err)
	}

	killed, err := sup.KillBySession("sess-tree")
	if err != nil {
		t.Fatalf("KillBySession: %v", err)
	}
	if killed != 1 {
		t.Fatalf("expected killed=1, got %d", killed)
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for killed process to exit")
	}

	// Confirm entire process group is gone (ESRCH).
	var killErr error
	for i := 0; i < 40; i++ {
		killErr = syscall.Kill(-pgid, 0)
		if errors.Is(killErr, syscall.ESRCH) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !errors.Is(killErr, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for pgid %d, got %v", pgid, killErr)
	}
}

func TestSupervisorReapOrphansAcrossEpochs(t *testing.T) {
	stateDir := t.TempDir()

	// Start an isolated orphan command directly as if left over by epoch-old.
	cmd := exec.Command("/bin/sh", "-c", "sleep 60 & wait")
	ConfigureCommand(cmd, false)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start orphan: %v", err)
	}
	pid := cmd.Process.Pid
	pgid := resolvePGID(pid)
	reapedCh := make(chan error, 1)
	go func() { reapedCh <- cmd.Wait() }()

	time.Sleep(80 * time.Millisecond)

	records := []ProcessRecord{
		{
			PID:             pid,
			PGID:            pgid,
			StartTimeUnix:   time.Now().Unix(),
			StartTimeMarker: readProcessStartMarker(pid),
			DaemonEpoch:     "epoch-old",
			Scope:           "session",
			SessionID:       "sess-old",
			Label:           "orphan",
		},
	}
	raw, err := json.Marshal(records)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, stateFileName), raw, 0o600); err != nil {
		t.Fatalf("write state file: %v", err)
	}

	sup, err := NewProcessSupervisor(stateDir, "epoch-new")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	reaped, err := sup.ReapOrphans(context.Background(), "epoch-new")
	if err != nil {
		t.Fatalf("ReapOrphans: %v", err)
	}
	if reaped != 1 {
		t.Fatalf("expected reaped=1, got %d", reaped)
	}

	select {
	case <-reapedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("orphan did not exit")
	}

	if err := syscall.Kill(-pgid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected orphan pgid %d gone (ESRCH), got %v", pgid, err)
	}
}
