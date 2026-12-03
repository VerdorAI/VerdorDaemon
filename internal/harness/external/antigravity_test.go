package external_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness/external"
)

func TestAntigravityDriverProbeLocalAndMissing(t *testing.T) {
	drv := external.NewAntigravityDriver()

	// 1. 显式指定的缺失二进制必须返回 Available=false 且不静默回退。
	missingCfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: filepath.Join(t.TempDir(), "does-not-exist-agy"),
	}
	missingInfo := drv.Probe(context.Background(), missingCfg)
	if missingInfo.Available || missingInfo.UnavailableReason == "" {
		t.Fatalf("expected missing agy probe unavailable, got %+v", missingInfo)
	}
	if _, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	}, missingCfg, harness.DriverDeps{}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when agy binary missing, got %v", err)
	}

	// 2. 配置禁用条目必须返回 Available=false。
	disabledInfo := drv.Probe(context.Background(), &contracts.HarnessConfigEntry{Enabled: false})
	if disabledInfo.Available {
		t.Fatalf("expected disabled agy probe unavailable, got %+v", disabledInfo)
	}

	// 3. 若本机安装了 /Users/xiaolfeng/.local/bin/agy，则附带校验真实版本与能力声明。
	if _, err := os.Stat("/Users/xiaolfeng/.local/bin/agy"); err == nil {
		realInfo := drv.Probe(context.Background(), nil)
		if !realInfo.Available {
			t.Fatalf("expected real local agy to be available, got %+v", realInfo)
		}
		if strings.TrimSpace(realInfo.Version) == "" {
			t.Fatalf("expected non-empty agy version, got %+v", realInfo)
		}
		if realInfo.Protocol != "acp" {
			t.Fatalf("expected default protocol acp, got %q", realInfo.Protocol)
		}
		if !realInfo.Capabilities.SupportsStreaming || !realInfo.Capabilities.SupportsToolApproval || !realInfo.Capabilities.SupportsSessionResume {
			t.Fatalf("unexpected real agy capabilities: %+v", realInfo.Capabilities)
		}
		if realInfo.Capabilities.SupportsSteer || realInfo.Capabilities.SupportsFollowUp {
			t.Fatalf("unexpected steer/followup on agy ACP: %+v", realInfo.Capabilities)
		}
	}
}

func TestAntigravityDriverACPProtocolWithMockBinary(t *testing.T) {
	mockAgy := createMockWrapperScript(t, "agy")
	ws := t.TempDir()
	extraDir := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewAntigravityDriver()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockAgy,
	}

	info := drv.Probe(context.Background(), cfg)
	if !info.Available || info.Version != "1.5.21-mock" {
		t.Fatalf("expected mock agy probe available with version 1.5.21-mock, got %+v", info)
	}

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-agy-acp",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		HarnessOptions: map[string]string{
			"sandbox": "true",
			"agent":   "reviewer",
			"add_dir": extraDir,
			"mode":    "plan",
		},
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("AntigravityDriver ACP Open failed: %v", err)
	}
	if sess.Kind() != corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		t.Fatalf("expected HARNESS_KIND_ANTIGRAVITY, got %v", sess.Kind())
	}

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-echo-args",
		Prompt: "echo_args",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	_, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})

	var echoed string
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTextDelta {
			echoed += ev.TextDelta
		}
	}
	for _, wantFlag := range []string{"acp", "--stdio", "--sandbox", "--agent", "reviewer", "--add-dir", extraDir} {
		if !strings.Contains(echoed, wantFlag) {
			t.Fatalf("expected agy acp invocation to contain %q, got %s", wantFlag, echoed)
		}
	}
	// 验证不被 `agy acp` 支持的 CLI 标志（--mode）未直接传给命令行。
	if strings.Contains(echoed, `"--mode"`) {
		t.Fatalf("agy acp must not receive unsupported --mode CLI flag, got %s", echoed)
	}

	pgid := sess.(pgidProvider).PGID()
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	assertProcessGroupGone(t, pgid)
}
