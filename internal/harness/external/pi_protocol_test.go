package external

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func TestPiMockLargeJSONLZeroTruncation(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "large", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:     "sess-large-1",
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
		TurnID: "turn-large-1",
		Prompt: "emit huge payload",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	const wantSize = 300 * 1024
	var gotTextLen, gotToolLen int
	settled := false

	timeout := time.After(5 * time.Second)
	for !settled {
		select {
		case ev, ok := <-sess.Events():
			if !ok {
				t.Fatalf("events closed unexpectedly")
			}
			switch ev.Kind {
			case contracts.CanonicalEventTextDelta:
				gotTextLen += len(ev.TextDelta)
			case contracts.CanonicalEventToolCallCompleted:
				gotToolLen = len(ev.Output)
				if ev.DurationMs != 42 {
					t.Fatalf("expected duration 42ms, got %d", ev.DurationMs)
				}
			case contracts.CanonicalEventTurnSettled:
				settled = true
			}
		case <-timeout:
			t.Fatalf("timed out waiting for large payload events (text=%d, tool=%d)", gotTextLen, gotToolLen)
		}
	}

	if gotTextLen != wantSize {
		t.Fatalf("expected >256KiB text delta %d bytes without truncation, got %d", wantSize, gotTextLen)
	}
	if gotToolLen != wantSize {
		t.Fatalf("expected >256KiB tool output %d bytes without truncation, got %d", wantSize, gotToolLen)
	}
}

func TestPiMockLifecycleSteerFollowUpApprovalAndAbort(t *testing.T) {
	t.Run("steer, follow_up and extension_ui_request roundtrip", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "lifecycle", traceFile)

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-life-1",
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
			TurnID: "turn-life-1",
			Prompt: "run workflow",
		}); err != nil {
			t.Fatalf("StartTurn failed: %v", err)
		}

		if err := sess.Steer(context.Background(), "focus on tests first"); err != nil {
			t.Fatalf("Steer failed: %v", err)
		}
		if err := sess.FollowUp(context.Background(), "summarize changes"); err != nil {
			t.Fatalf("FollowUp failed: %v", err)
		}

		// 等待思考增量、扩展通知以及 confirm 审批请求（未知 TUI 请求同时被安全忽略）。
		var sawThinking, sawNotify bool
		var confirmEv contracts.CanonicalEvent
		deadline := time.After(5 * time.Second)
		for confirmEv.ApprovalID == "" {
			select {
			case ev := <-sess.Events():
				switch ev.Kind {
				case contracts.CanonicalEventThinkingDelta:
					if ev.ThinkingDelta == "analyzing workspace" {
						sawThinking = true
					}
				case contracts.CanonicalEventSystemNotice:
					if ev.NoticeCode == "pi_extension_notify" && ev.NoticeMessage == "extension heads-up" {
						sawNotify = true
					}
				case contracts.CanonicalEventApprovalRequested:
					confirmEv = ev
				}
			case <-deadline:
				t.Fatalf("timed out waiting for confirm approval request")
			}
		}
		if !sawThinking || !sawNotify {
			t.Fatalf("expected thinking=%v and notify=%v before approval", sawThinking, sawNotify)
		}
		if confirmEv.ApprovalID != "ui-confirm-1" || confirmEv.SupportsRewrite {
			t.Fatalf("unexpected confirm approval event: %+v", confirmEv)
		}

		// 不支持参数改写时应明确返回 ErrUnsupported。
		if err := sess.ResolveApproval(context.Background(), "ui-confirm-1", contracts.ApprovalDecision{
			Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			UpdatedInputJSON: `{"patched":true}`,
		}); !errors.Is(err, contracts.ErrUnsupported) {
			t.Fatalf("expected ErrUnsupported for rewrite on Pi, got %v", err)
		}

		// 裁决 confirm -> ALLOW。
		if err := sess.ResolveApproval(context.Background(), "ui-confirm-1", contracts.ApprovalDecision{
			Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		}); err != nil {
			t.Fatalf("ResolveApproval confirm failed: %v", err)
		}

		// 等待随后的 select 对话框审批请求。
		selectEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventApprovalRequested && ev.ApprovalID == "ui-select-1"
		})
		if selectEv.ToolName != "pi_extension_ui:select" {
			t.Fatalf("unexpected select tool name: %q", selectEv.ToolName)
		}

		// 裁决 select -> DENY（需发送 cancelled: true）。
		if err := sess.ResolveApproval(context.Background(), "ui-select-1", contracts.ApprovalDecision{
			Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
		}); err != nil {
			t.Fatalf("ResolveApproval select failed: %v", err)
		}

		var sawPostText, sawUsage bool
		settledEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "post-approval-done" {
				sawPostText = true
			}
			if ev.Kind == contracts.CanonicalEventUsageUpdated && ev.Usage != nil && ev.Usage.InputTokens == 120 && ev.Usage.OutputTokens == 45 {
				sawUsage = true
			}
			return ev.Kind == contracts.CanonicalEventTurnSettled
		})
		if !sawPostText || !sawUsage {
			t.Fatalf("expected post-approval text=%v and usage=%v", sawPostText, sawUsage)
		}
		if settledEv.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
			t.Fatalf("expected COMPLETED, got %v", settledEv.TurnStatus)
		}

		// 验证链路实际收到的 steer、follow_up 与 extension_ui_response 报文。
		trace := readPiTrace(t, traceFile)
		var sawSteerCmd, sawFollowUpCmd bool
		for _, raw := range trace.ReceivedCommands {
			var cmd map[string]any
			_ = json.Unmarshal(raw, &cmd)
			if cmd["type"] == "steer" && cmd["message"] == "focus on tests first" {
				sawSteerCmd = true
			}
			if cmd["type"] == "follow_up" && cmd["message"] == "summarize changes" {
				sawFollowUpCmd = true
			}
		}
		if !sawSteerCmd || !sawFollowUpCmd {
			t.Fatalf("expected steer=%v and follow_up=%v on wire", sawSteerCmd, sawFollowUpCmd)
		}
		if len(trace.ReceivedUIReplies) != 2 {
			t.Fatalf("expected 2 extension_ui_response records, got %d", len(trace.ReceivedUIReplies))
		}
		var confirmReply, selectReply map[string]any
		_ = json.Unmarshal(trace.ReceivedUIReplies[0], &confirmReply)
		_ = json.Unmarshal(trace.ReceivedUIReplies[1], &selectReply)
		if confirmReply["confirmed"] != true {
			t.Fatalf("expected confirmed=true for confirm dialog, got %v", confirmReply)
		}
		if selectReply["cancelled"] != true {
			t.Fatalf("expected cancelled=true for denied select dialog, got %v", selectReply)
		}
	})

	t.Run("interrupt sends abort and settles aborted", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "abort", traceFile)

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-abort-1",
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
			TurnID: "turn-abort-1",
			Prompt: "long task",
		}); err != nil {
			t.Fatalf("StartTurn failed: %v", err)
		}

		waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventTextDelta
		})

		if err := sess.Interrupt(context.Background(), "turn-abort-1", "user cancelled"); err != nil {
			t.Fatalf("Interrupt failed: %v", err)
		}

		settledEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventTurnSettled
		})
		if settledEv.TurnStatus != corev1.TurnStatus_TURN_STATUS_ABORTED {
			t.Fatalf("expected TURN_STATUS_ABORTED, got %v", settledEv.TurnStatus)
		}
	})
}
