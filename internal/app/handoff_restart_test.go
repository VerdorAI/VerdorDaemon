//go:build unix

package app

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// TestHelperHandoffDaemonProcess 作为真实独立子进程运行 `verdor daemon --foreground --wait-lock-ms ...`，
// 供 TestDualProcessWaitLockHandoffRestart 验证跨进程 flock 交接与 daemon_epoch / version 刷新。
func TestHelperHandoffDaemonProcess(t *testing.T) {
	if os.Getenv("VERDOR_TEST_HANDOFF_HELPER") != "1" {
		return
	}
	homeDir := os.Getenv("VERDOR_TEST_HOME")
	sockPath := os.Getenv("VERDOR_TEST_SOCK")
	version := os.Getenv("VERDOR_TEST_VERSION")
	waitLockMs := os.Getenv("VERDOR_TEST_WAIT_LOCK_MS")
	if waitLockMs == "" {
		waitLockMs = "0"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	factory := DependencyFactory{
		DaemonVersion: version,
		NewConfig: func(home string) (contracts.ConfigManager, error) {
			return config.NewManager(config.WithHomeDir(home))
		},
	}

	err := RunCLI(ctx, []string{
		"daemon",
		"--foreground",
		"--home", homeDir,
		"--socket", sockPath,
		"--wait-lock-ms", waitLockMs,
	}, factory)
	if err != nil {
		if errors.Is(err, contracts.ErrDaemonLocked) {
			os.Exit(42)
		}
		t.Fatalf("helper daemon exited with error: %v", err)
	}
	os.Exit(0)
}

func TestDualProcessWaitLockHandoffRestart(t *testing.T) {
	shortDir, err := os.MkdirTemp("/tmp", "vdh-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(shortDir) }()

	homeDir := filepath.Join(shortDir, "h")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatalf("MkdirAll homeDir: %v", err)
	}
	sockPath := filepath.Join(shortDir, "d.sock")

	cfgMgr, err := config.NewManager(config.WithHomeDir(homeDir))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	paths := cfgMgr.Paths()

	spawnHelper := func(version, waitLockMs string) *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperHandoffDaemonProcess$")
		cmd.Env = append(os.Environ(),
			"VERDOR_TEST_HANDOFF_HELPER=1",
			"VERDOR_TEST_HOME="+homeDir,
			"VERDOR_TEST_SOCK="+sockPath,
			"VERDOR_TEST_VERSION="+version,
			"VERDOR_TEST_WAIT_LOCK_MS="+waitLockMs,
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start helper (%s): %v", version, err)
		}
		return cmd
	}

	// 1. 启动旧版进程 A（0.1.0），等待其持锁、监听 UDS 并发布 endpoint.json。
	procA := spawnHelper("0.1.0", "0")
	procADone := make(chan error, 1)
	go func() { procADone <- procA.Wait() }()
	t.Cleanup(func() {
		if procA.Process != nil {
			_ = procA.Process.Signal(syscall.SIGKILL)
		}
	})

	hsA, epA, _, err := waitForNewDaemonEpoch(context.Background(), paths, sockPath, "", 8*time.Second)
	if err != nil {
		t.Fatalf("wait for proc A ready: %v", err)
	}
	if hsA.GetDaemonVersion() != "0.1.0" || epA == nil || epA.PID != procA.Process.Pid {
		t.Fatalf("unexpected proc A state: ver=%q ep=%+v pidA=%d", hsA.GetDaemonVersion(), epA, procA.Process.Pid)
	}
	epochA := hsA.GetDaemonEpoch()

	// 2. 启动带极短等待窗口的探针进程 C，验证持锁期间按预期超时返回 ErrDaemonLocked（exit 42）。
	procC := spawnHelper("0.1.5", "150")
	errC := procC.Wait()
	var exitErr *exec.ExitError
	if !errors.As(errC, &exitErr) || exitErr.ExitCode() != 42 {
		t.Fatalf("expected short-wait proc C to fail with lock exit code 42, got err=%v", errC)
	}

	// 3. 在进程 A 仍存活持锁时启动新版进程 B（0.2.0，--wait-lock-ms 10000）进入锁接力等待。
	procB := spawnHelper("0.2.0", "10000")
	procBDone := make(chan error, 1)
	go func() { procBDone <- procB.Wait() }()
	t.Cleanup(func() {
		if procB.Process != nil {
			_ = procB.Process.Signal(syscall.SIGTERM)
			select {
			case <-procBDone:
			case <-time.After(3 * time.Second):
				_ = procB.Process.Signal(syscall.SIGKILL)
				<-procBDone
			}
		}
	})

	// 短暂等待确保进程 B 已开始轮询等待锁，然后优雅终止进程 A 触发无缝接力。
	time.Sleep(250 * time.Millisecond)
	if err := procA.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM proc A: %v", err)
	}
	select {
	case waitErr := <-procADone:
		if waitErr != nil {
			t.Fatalf("proc A exited with error: %v", waitErr)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for proc A graceful shutdown")
	}

	// 4. 验证进程 B 成功接管主机锁与 UDS，daemon_epoch 刷新且版本升级为 0.2.0。
	hsB, epB, _, err := waitForNewDaemonEpoch(context.Background(), paths, sockPath, epochA, 10*time.Second)
	if err != nil {
		t.Fatalf("wait for proc B handoff: %v", err)
	}
	if hsB.GetDaemonEpoch() == "" || hsB.GetDaemonEpoch() == epochA {
		t.Fatalf("expected new daemon_epoch != %q, got %q", epochA, hsB.GetDaemonEpoch())
	}
	if hsB.GetDaemonVersion() != "0.2.0" {
		t.Fatalf("expected new daemon_version=0.2.0, got %q", hsB.GetDaemonVersion())
	}
	if epB == nil || epB.PID != procB.Process.Pid {
		t.Fatalf("expected endpoint.json PID=%d, got %+v", procB.Process.Pid, epB)
	}
}
