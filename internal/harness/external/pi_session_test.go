package external

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func TestPiMockCrashCapturesStderrToTurnFailed(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "crash", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:     "sess-crash-1",
			WorkspaceRoot: t.TempDir(),
		},
		&contracts.HarnessConfigEntry{Enabled: true, BinaryPath: wrapper},
		deps,
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-crash-1",
		Prompt: "trigger crash",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settledEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settledEv.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TURN_STATUS_FAILED, got %v", settledEv.TurnStatus)
	}
	if !strings.Contains(settledEv.ErrorMessage, "simulated pi crash detail xyz-987") {
		t.Fatalf("expected stderr tail in error message, got %q", settledEv.ErrorMessage)
	}
}

func TestPiMockCloseReapsProcessGroupAndGrandchild(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix process group test skipped on windows")
	}

	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "grandchild", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:     "sess-pgid-1",
			WorkspaceRoot: t.TempDir(),
		},
		&contracts.HarnessConfigEntry{Enabled: true, BinaryPath: wrapper},
		deps,
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	piSess := sess.(*piSession)
	pgid := piSess.processGroupID()
	if pgid <= 0 {
		t.Fatalf("expected valid positive pgid, got %d", pgid)
	}

	trace := readPiTrace(t, traceFile)
	if trace.GrandchildPID <= 0 {
		t.Fatalf("expected mock process to spawn grandchild PID, got %d", trace.GrandchildPID)
	}

	// 确认在调用 Close 前主进程组与孙进程均处于活跃状态。
	if err := syscall.Kill(-pgid, 0); err != nil {
		t.Fatalf("expected process group %d to be alive before Close: %v", pgid, err)
	}
	if err := syscall.Kill(trace.GrandchildPID, 0); err != nil {
		t.Fatalf("expected grandchild %d to be alive before Close: %v", trace.GrandchildPID, err)
	}

	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 验证在 Close 之后整个进程组 (-pgid) 与孙进程均已被回收（返回 ESRCH）。
	if err := syscall.Kill(-pgid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for -pgid (%d) after Close, got %v", pgid, err)
	}
	if err := syscall.Kill(trace.GrandchildPID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for grandchild PID %d after Close, got %v", trace.GrandchildPID, err)
	}
}

func TestPiProbeRealAndMissingBinary(t *testing.T) {
	drv := NewPiDriver()

	// 1. 显式配置的缺失二进制必须报告 Available=false 且不静默降级。
	missingPath := filepath.Join(t.TempDir(), "nonexistent-pi-binary")
	missingInfo := drv.Probe(context.Background(), &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: missingPath,
	})
	if missingInfo.GetAvailable() {
		t.Fatalf("expected Available=false for missing binary %q", missingPath)
	}
	if strings.TrimSpace(missingInfo.GetUnavailableReason()) == "" {
		t.Fatalf("expected non-empty UnavailableReason for missing binary")
	}

	// 2. 若宿主机安装了真实 `pi` 二进制，顺带探测真实状态与隔离行为。
	realInfo := drv.Probe(context.Background(), nil)
	if !realInfo.GetAvailable() {
		t.Skipf("local pi binary not installed on host: %s", realInfo.GetUnavailableReason())
	}
	if strings.TrimSpace(realInfo.GetVersion()) == "" {
		t.Fatalf("expected non-empty version for real pi binary")
	}
	t.Logf("detected local pi version: %s", realInfo.GetVersion())

	// 3. 在启动隔离 RPC 探测前快照用户真实的 ~/.pi/agent/sessions 目录状态。
	homeDir, _ := os.UserHomeDir()
	userSessionsDir := filepath.Join(homeDir, ".pi", "agent", "sessions")
	beforeSnapshot := snapshotPiDirEntries(userSessionsDir)

	deps, daemonDir := newPiTestDeps(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 打开真实的 `pi --mode rpc --session-dir <tmp>`（Open 内仅执行只读 get_state）。
	sess, err := drv.Open(
		ctx,
		contracts.OpenSessionOptions{
			SessionID:     "sess-real-probe-1",
			WorkspaceRoot: t.TempDir(),
			EffectiveCWD:  t.TempDir(),
			HarnessOptions: map[string]string{
				"no_extensions": "true",
			},
		},
		&contracts.HarnessConfigEntry{Enabled: true},
		deps,
	)
	if err != nil {
		t.Fatalf("real pi Open (get_state) failed: %v", err)
	}

	extID := sess.ExternalSessionID()
	if extID == "" {
		_ = sess.Close(context.Background())
		t.Fatalf("expected real pi get_state to populate ExternalSessionID")
	}
	t.Logf("real pi isolated external session id: %s", extID)

	piSess := sess.(*piSession)
	pgid := piSess.processGroupID()

	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("real pi Close failed: %v", err)
	}

	if runtime.GOOS != "windows" && pgid > 0 {
		if err := syscall.Kill(-pgid, 0); !errors.Is(err, syscall.ESRCH) {
			t.Fatalf("expected real pi process group -%d to exit cleanly (ESRCH), got %v", pgid, err)
		}
	}

	// 验证临时 daemonDir 下创建了隔离的会话目录，且真实用户 ~/.pi/agent/sessions 未受污染。
	isoDir := filepath.Join(daemonDir, "harnesses", "pi", "sessions")
	if st, err := os.Stat(isoDir); err != nil || !st.IsDir() {
		t.Fatalf("expected isolated session dir %q to exist: err=%v", isoDir, err)
	}
	afterSnapshot := snapshotPiDirEntries(userSessionsDir)
	if beforeSnapshot != afterSnapshot {
		t.Fatalf("real user ~/.pi/agent/sessions was modified!\nbefore: %s\nafter:  %s", beforeSnapshot, afterSnapshot)
	}
}
