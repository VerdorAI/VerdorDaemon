package external_test

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness/external"
)

func TestAntigravityDriverStreamJSONLifecycleAndInterrupt(t *testing.T) {
	mockAgy := createMockWrapperScript(t, "agy")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewAntigravityDriver()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockAgy,
		Options: map[string]string{
			"protocol": "stream-json",
		},
	}

	info := drv.Probe(context.Background(), cfg)
	if !info.Available || info.Protocol != "stream-json" || info.Capabilities.SupportsToolApproval {
		t.Fatalf("unexpected stream-json probe info: %+v", info)
	}

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:         "sess-agy-sj",
		WorkspaceRoot:     ws,
		EffectiveCWD:      ws,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ExternalSessionID: "conv-prev-7",
		ModelID:           "gemini-2.5-pro",
		HarnessOptions: map[string]string{
			"protocol": "stream-json",
			"mode":     "plan",
			"effort":   "high",
			"sandbox":  "true",
		},
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("stream-json Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// 等待携带完整 CLI 参数与会话 ID 的初始化通知事件。
	initEv, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "stream_json_init"
	})
	for _, want := range []string{"--input-format", "stream-json", "--output-format", "-p=", "--mode", "plan", "--model", "gemini-2.5-pro", "--effort", "high", "--sandbox", "--conversation", "conv-prev-7"} {
		if !strings.Contains(initEv.NoticeMessage, want) {
			t.Fatalf("expected stream-json args to include %q, got %s", want, initEv.NoticeMessage)
		}
	}
	if sess.ExternalSessionID() != "conv-prev-7" {
		t.Fatalf("expected ExternalSessionID conv-prev-7, got %q", sess.ExternalSessionID())
	}

	// 回合 1：>100 KiB NDJSON 载荷 + 思考链 + 工具生命周期 + 用量 + 回合完成结算。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-big",
		Prompt: "large_stream",
	}); err != nil {
		t.Fatalf("StartTurn(large_stream) failed: %v", err)
	}
	settled, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED, got %v (err=%s)", settled.TurnStatus, settled.ErrorMessage)
	}
	var gotText, gotThinking string
	gotToolStart, gotToolDone := false, false
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventTextDelta:
			gotText += ev.TextDelta
		case contracts.CanonicalEventThinkingDelta:
			gotThinking += ev.ThinkingDelta
		case contracts.CanonicalEventToolCallStarted:
			if ev.ToolCallID == "sj-tc-1" && ev.ToolName == "read_file" {
				gotToolStart = true
			}
		case contracts.CanonicalEventToolCallCompleted:
			if ev.ToolCallID == "sj-tc-1" && ev.Output == "file contents ok" {
				gotToolDone = true
			}
		}
	}
	if len(gotText) != 100*1024 {
		t.Fatalf("expected 100 KiB text without truncation, got %d bytes", len(gotText))
	}
	if gotThinking != "deep thought" || !gotToolStart || !gotToolDone {
		t.Fatalf("missing stream-json events: thinking=%q toolStart=%v toolDone=%v", gotThinking, gotToolStart, gotToolDone)
	}
	if settled.Usage == nil || settled.Usage.InputTokens != 300 || settled.Usage.OutputTokens != 120 || settled.Usage.CostUSD != 0.0125 {
		t.Fatalf("unexpected usage: %+v", settled.Usage)
	}

	// 回合 2：执行 Interrupt 应平稳结算为 ABORTED。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-sj-int",
		Prompt: "block_until_interrupt",
	}); err != nil {
		t.Fatalf("StartTurn(block_until_interrupt) failed: %v", err)
	}
	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "blocking..."
	})
	if err := sess.Interrupt(context.Background(), "turn-sj-int", "stop"); err != nil {
		t.Fatalf("Interrupt failed: %v", err)
	}
	aborted, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if aborted.TurnStatus != corev1.TurnStatus_TURN_STATUS_ABORTED {
		t.Fatalf("expected TURN_STATUS_ABORTED, got %v", aborted.TurnStatus)
	}

	pgid := sess.(pgidProvider).PGID()
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	assertProcessGroupGone(t, pgid)
}

func TestAntigravityDriverStreamJSONCrashCapturesStderr(t *testing.T) {
	mockAgy := createMockWrapperScript(t, "agy")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewAntigravityDriver()

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-agy-crash",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		HarnessOptions: map[string]string{
			"protocol": "stream-json",
		},
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockAgy,
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "stream_json_init"
	})

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-sj-crash",
		Prompt: "crash_nonzero",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settled, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TURN_STATUS_FAILED, got %v", settled.TurnStatus)
	}
	if !strings.Contains(settled.ErrorMessage, "stream-json fatal stderr boom") {
		t.Fatalf("expected stderr tail in ErrorMessage, got %q", settled.ErrorMessage)
	}
}
