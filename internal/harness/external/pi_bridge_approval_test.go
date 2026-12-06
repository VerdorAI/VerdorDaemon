package external

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiBridgeApprovalRewriteAndValidation(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "bridge_approval", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-bridge-app",
		WorkspaceRoot: t.TempDir(),
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: wrapper,
	}, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-bridge-1",
		Prompt: "run command",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	appEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested
	})
	if !appEv.SupportsRewrite || appEv.InteractionKind != "approval" || appEv.ToolName != "bash" {
		t.Fatalf("unexpected bridge approval event: %+v", appEv)
	}

	// 非 JSON 对象改写载荷必须返回 ErrInvalidArgument，且绝不能弹出/消耗 pending approval。
	if err := sess.ResolveApproval(context.Background(), appEv.ApprovalID, contracts.ApprovalDecision{
		Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		UpdatedInputJSON: `["not","an","object"]`,
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for array JSON rewrite, got %v", err)
	}

	// 使用合法 JSON 对象原地改写参数放行后，应发出 __VERDOR_APPROVAL_V1__ JSON 回执并完成工具执行。
	if err := sess.ResolveApproval(context.Background(), appEv.ApprovalID, contracts.ApprovalDecision{
		Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		UpdatedInputJSON: `{"command":"echo safe-rewritten"}`,
	}); err != nil {
		t.Fatalf("ResolveApproval with valid rewrite failed: %v", err)
	}

	toolEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventToolCallStarted && ev.ToolCallID == "tc-bridge-1"
	})
	if !strings.Contains(toolEv.InputJSON, "echo safe-rewritten") {
		t.Fatalf("expected rewritten input in executed tool call, got %q", toolEv.InputJSON)
	}

	waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED
	})

	trace := readPiTrace(t, traceFile)
	if len(trace.ReceivedUIReplies) == 0 {
		t.Fatalf("expected extension_ui_response recorded in trace")
	}
	var uiReply map[string]any
	_ = json.Unmarshal(trace.ReceivedUIReplies[0], &uiReply)
	valStr, _ := uiReply["value"].(string)
	if !strings.Contains(valStr, `"decision":"allow"`) || !strings.Contains(valStr, `"echo safe-rewritten"`) {
		t.Fatalf("unexpected bridge receipt JSON value: %q", valStr)
	}
}

func TestPiStructuredUISelectAndSupportsRewriteRejection(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "structured_ui", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-struct-ui",
		WorkspaceRoot: t.TempDir(),
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: wrapper,
	}, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-ui-1",
		Prompt: "deploy",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	appEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested
	})
	if appEv.SupportsRewrite || appEv.InteractionKind != "select" || len(appEv.InteractionOptions) != 2 {
		t.Fatalf("unexpected structured select event: %+v", appEv)
	}

	// 第三方 extension UI select 必须拒绝 input rewrite 且保留 pending 状态。
	if err := sess.ResolveApproval(context.Background(), appEv.ApprovalID, contracts.ApprovalDecision{
		Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		UpdatedInputJSON: `{"foo":"bar"}`,
	}); !errors.Is(err, contracts.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for rewrite on third-party select UI, got %v", err)
	}

	// 使用 SelectedValue 透传精确选中的枚举值。
	if err := sess.ResolveApproval(context.Background(), appEv.ApprovalID, contracts.ApprovalDecision{
		Kind:          corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		SelectedValue: "prod",
	}); err != nil {
		t.Fatalf("ResolveApproval with SelectedValue failed: %v", err)
	}

	textEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && strings.Contains(ev.TextDelta, "selected:prod")
	})
	if !strings.Contains(textEv.TextDelta, "selected:prod") {
		t.Fatalf("expected mock echo selected:prod, got %q", textEv.TextDelta)
	}

	waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
}
