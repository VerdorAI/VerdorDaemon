package external_test

import (
	"context"
	"fmt"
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

func TestACPSessionWorkspaceConfinement(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	baseDir := t.TempDir()
	ws := filepath.Join(baseDir, "workspace")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}

	outsideFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkEscape := filepath.Join(ws, "escape_link.txt")
	if err := os.Symlink(outsideFile, symlinkEscape); err != nil {
		t.Fatal(err)
	}

	sup := newTestSupervisor(t)
	sess, err := external.OpenACPSession(context.Background(), external.ACPLaunchConfig{
		Kind:          corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:       mockBin,
		SessionID:     "sess-fs",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("OpenACPSession failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	prompt := fmt.Sprintf("fs_confinement:%s|%s|%s", ws, outsideFile, symlinkEscape)
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-fs",
		Prompt: prompt,
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settled, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("workspace confinement test failed: status=%v err=%s", settled.TurnStatus, settled.ErrorMessage)
	}
	foundOK := false
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "FS_CONFINEMENT_OK" {
			foundOK = true
		}
	}
	if !foundOK {
		t.Fatalf("expected FS_CONFINEMENT_OK text delta, events=%+v", events)
	}

	// 验证工作区外部的敏感文件未受影响。
	secretData, err := os.ReadFile(outsideFile)
	if err != nil || string(secretData) != "top-secret" {
		t.Fatalf("outside file was altered: data=%q err=%v", string(secretData), err)
	}
}

func TestACPSessionInterruptAndPGIDCleanup(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)

	sess, err := external.OpenACPSession(context.Background(), external.ACPLaunchConfig{
		Kind:              corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:           mockBin,
		SessionID:         "sess-int",
		WorkspaceRoot:     ws,
		EffectiveCWD:      ws,
		ExternalSessionID: "resumed-acp-77",
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("OpenACPSession failed: %v", err)
	}
	if sess.ExternalSessionID() != "resumed-acp-77" {
		t.Fatalf("expected resumed external session ID resumed-acp-77, got %q", sess.ExternalSessionID())
	}

	// 1. 中断活跃回合。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-cancel",
		Prompt: "block_until_cancel",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "working..."
	})
	if err := sess.Interrupt(context.Background(), "turn-cancel", "user requested"); err != nil {
		t.Fatalf("Interrupt failed: %v", err)
	}
	settled, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_ABORTED {
		t.Fatalf("expected TURN_STATUS_ABORTED after Interrupt, got %v", settled.TurnStatus)
	}

	// 2. 在隔离进程组内派生孙进程，并验证 Close 完整回收整个 -pgid 树。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-grandchild",
		Prompt: "spawn_grandchild",
	}); err != nil {
		t.Fatalf("StartTurn(spawn_grandchild) failed: %v", err)
	}
	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && strings.HasPrefix(ev.TextDelta, "GRANDCHILD_PID=")
	})

	pgid := sess.(pgidProvider).PGID()
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	assertProcessGroupGone(t, pgid)
}

func TestACPSessionNonZeroExitCapturesStderr(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)

	sess, err := external.OpenACPSession(context.Background(), external.ACPLaunchConfig{
		Kind:          corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:       mockBin,
		SessionID:     "sess-crash",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("OpenACPSession failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-crash",
		Prompt: "crash_nonzero",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settled, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TURN_STATUS_FAILED on crash, got %v", settled.TurnStatus)
	}
	if !strings.Contains(settled.ErrorMessage, "fatal boom from mock acp agent") {
		t.Fatalf("expected stderr tail in ErrorMessage, got %q", settled.ErrorMessage)
	}
}
