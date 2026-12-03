package external_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

// ==============================
// 子进程测试桩入口与通用测试夹具
// ==============================

const helperEnvMode = "ZEPHYR_TEST_HARNESS_HELPER_MODE" // 指定子进程模拟运行的协议模式（acp 或 agy）

// TestHelperProcess 在受控测试子进程中运行真实 ACP v2 代理（基于 acp-go-sdk）
// 或模拟支持 `--version`、`acp --stdio` 与 `stream-json` 的 Antigravity (`agy`) CLI。
func TestHelperProcess(t *testing.T) {
	mode := os.Getenv(helperEnvMode)
	if mode == "" {
		return
	}

	args := helperArgsAfterDoubleDash(os.Args)

	switch mode {
	case "acp":
		runMockACPAgent()
	case "agy":
		runMockAgyCLI(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode: %s\n", mode)
		os.Exit(2)
	}
	os.Exit(0)
}

func helperArgsAfterDoubleDash(osArgs []string) []string {
	for i, a := range osArgs {
		if a == "--" {
			return osArgs[i+1:]
		}
	}
	return nil
}

type pgidProvider interface {
	// PGID 返回底层子进程所属的隔离操作系统进程组 ID。
	PGID() int
}

func createMockWrapperScript(t *testing.T, mode string) string {
	t.Helper()
	scriptPath := filepath.Join(t.TempDir(), "mock-"+mode+".sh")
	// 使用 exec 替换 shell 进程，确保 Go 测试二进制直接驻留在独立的 -pgid 进程组中。
	script := fmt.Sprintf("#!/bin/sh\nexport %s=%q\nexec %q -test.run=^TestHelperProcess$ -- \"$@\"\n",
		helperEnvMode, mode, os.Args[0])
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write wrapper script: %v", err)
	}
	return scriptPath
}

func newTestSupervisor(t *testing.T) *supervisor.ProcessSupervisor {
	t.Helper()
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "test-epoch")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)
	return sup
}

func waitForEvent(t *testing.T, ch <-chan contracts.CanonicalEvent, timeout time.Duration, pred func(contracts.CanonicalEvent) bool) (contracts.CanonicalEvent, []contracts.CanonicalEvent) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var seen []contracts.CanonicalEvent
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("events channel closed before matching event; seen=%d", len(seen))
			}
			seen = append(seen, ev)
			if pred(ev) {
				return ev, seen
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for matching event; seen=%+v", seen)
		}
	}
}

func assertProcessGroupGone(t *testing.T, pgid int) {
	t.Helper()
	if pgid <= 0 {
		t.Fatalf("expected positive pgid, got %d", pgid)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := syscall.Kill(-pgid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process group -%d still alive after Close (err=%v)", pgid, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}
