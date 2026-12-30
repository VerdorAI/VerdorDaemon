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

	// 启动派生子 sleep 进程的 shell，同时验证 SIGTERM 无效时升级为 SIGKILL 的整树清理链路。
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

	// 启动异步等待以回收子进程退出状态，确保内核在强杀后及时释放进程组。
	done := make(chan error, 1)
	go func() {
		done <- mp.Wait()
	}()

	// 短暂等待 shell 派生出子 sleep 进程。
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

	// 轮询确认整组进程已彻底消失（ESRCH）。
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

	// 直接拉起隔离孤儿进程，模拟上一代际 epoch-old 崩溃遗留的子进程树。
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

func TestSupervisorReapOrphansFailClosedOnMissingOrMismatchedMarker(t *testing.T) {
	stateDir := t.TempDir()

	cmd := exec.Command("/bin/sh", "-c", "sleep 60 & wait")
	ConfigureCommand(cmd, false)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start process: %v", err)
	}
	pid := cmd.Process.Pid
	pgid := resolvePGID(pid)
	defer func() {
		_ = killProcessGroup(pgid, 200*time.Millisecond)
		_ = cmd.Wait()
	}()
	time.Sleep(60 * time.Millisecond)

	// 两条记录分别模拟：1) StartTimeMarker 为空；2) StartTimeMarker 与当前进程不匹配。
	// fail-closed 护栏下均严禁误杀目标进程组（P0-01）。
	records := []ProcessRecord{
		{
			PID:             pid,
			PGID:            pgid,
			StartTimeUnix:   time.Now().Unix(),
			StartTimeMarker: "",
			DaemonEpoch:     "epoch-old",
			Scope:           "session",
		},
		{
			PID:             pid,
			PGID:            pgid,
			StartTimeUnix:   time.Now().Unix(),
			StartTimeMarker: "999999999:999999",
			DaemonEpoch:     "epoch-old",
			Scope:           "session",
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
	reaped, err := sup.ReapOrphans(context.Background(), "epoch-new")
	if err != nil {
		t.Fatalf("ReapOrphans: %v", err)
	}
	if reaped != 0 {
		t.Fatalf("expected fail-closed reaped=0, got %d", reaped)
	}
	if err := syscall.Kill(-pgid, 0); err != nil {
		t.Fatalf("process group %d must remain alive when identity cannot be verified: %v", pgid, err)
	}
}
