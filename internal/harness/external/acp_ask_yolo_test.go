package external

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBug0204_ACPYoloAutoApproveExemptsAskQuestion(t *testing.T) {
	sess := &acpSession{
		events:                 make(chan contracts.CanonicalEvent, 8),
		toolCalls:              make(map[string]*trackedToolCall),
		pendingApprovals:       make(map[string]*pendingApproval),
		closedCh:               make(chan struct{}),
		autoApprovePermissions: true,
	}
	handler := &acpClientHandler{sess: sess}

	allowAlwaysOpt := acp.PermissionOption{
		OptionId: "allow_always",
		Kind:     acp.PermissionOptionKindAllowAlways,
		Name:     "Always allow",
	}
	allowOnceOpt := acp.PermissionOption{
		OptionId: "allow_once",
		Kind:     acp.PermissionOptionKindAllowOnce,
		Name:     "Allow once",
	}

	// 1. 普通工具在 YOLO 模式下保持 0ms 自动放行，不触发审批请求。
	normalTool := "run_command"
	normalResp, err := handler.RequestPermission(context.Background(), acp.RequestPermissionRequest{
		ToolCall: acp.ToolCallUpdate{
			ToolCallId: "tc-yolo-normal",
			Name:       acp.PatchSet(normalTool),
		},
		Options: []acp.PermissionOption{allowOnceOpt, allowAlwaysOpt},
	})
	if err != nil {
		t.Fatalf("RequestPermission(normal) failed: %v", err)
	}
	if normalResp.Outcome.Selected == nil || normalResp.Outcome.Selected.OptionId != "allow_always" {
		t.Fatalf("expected YOLO auto-approve allow_always for normal tool, got %+v", normalResp.Outcome)
	}
	select {
	case ev := <-sess.events:
		t.Fatalf("expected no ApprovalRequested event for normal YOLO tool, got %+v", ev)
	default:
	}

	// 2. AskQuestion（含 server/ask_question 斜杠命名空间）在 YOLO 模式下严禁自动放行，必须阻塞等待人工选择。
	askTool := "server/ask_question"
	respCh := make(chan acp.RequestPermissionResponse, 1)
	errCh := make(chan error, 1)
	go func() {
		resp, reqErr := handler.RequestPermission(context.Background(), acp.RequestPermissionRequest{
			ToolCall: acp.ToolCallUpdate{
				ToolCallId: "tc-yolo-ask",
				Name:       acp.PatchSet(askTool),
				RawInput:   acp.PatchSet(json.RawMessage(`{"questions":[{"question":"继续？","options":["是","否"]}]}`)),
			},
			Options: []acp.PermissionOption{allowOnceOpt, allowAlwaysOpt},
		})
		if reqErr != nil {
			errCh <- reqErr
			return
		}
		respCh <- resp
	}()

	var approvalID string
	select {
	case ev := <-sess.events:
		if ev.Kind != contracts.CanonicalEventApprovalRequested {
			t.Fatalf("expected CanonicalEventApprovalRequested for YOLO ask_question, got %s", ev.Kind)
		}
		if ev.ToolCallID != "tc-yolo-ask" || ev.ToolName != askTool {
			t.Fatalf("unexpected approval payload: %+v", ev)
		}
		approvalID = ev.ApprovalID
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for CanonicalEventApprovalRequested on YOLO ask_question")
	}

	// 确认在人工裁决前保持阻塞，裁决后立刻解除阻塞返回。
	select {
	case resp := <-respCh:
		t.Fatalf("ask_question should block until user resolves, but auto-returned %+v", resp)
	default:
	}

	if err := sess.ResolveApproval(context.Background(), approvalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}); err != nil {
		t.Fatalf("ResolveApproval failed: %v", err)
	}

	select {
	case err := <-errCh:
		t.Fatalf("RequestPermission(ask_question) returned error: %v", err)
	case resp := <-respCh:
		if resp.Outcome.Selected == nil || resp.Outcome.Selected.OptionId != "allow_once" {
			t.Fatalf("expected allow_once after manual resolution, got %+v", resp.Outcome)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for resolved ask_question permission response")
	}
}
