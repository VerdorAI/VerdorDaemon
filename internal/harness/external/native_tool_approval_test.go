package external

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestClaudeCanUseToolSinglePointApprovalAndPlanMode(t *testing.T) {
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer func() {
		_ = pw.Close()
		_ = pr.Close()
	}()
	scanner := bufio.NewScanner(pr)
	readLine := func() string {
		if !scanner.Scan() {
			t.Fatalf("expected control_response line, err=%v", scanner.Err())
		}
		return scanner.Text()
	}

	emitter := harness.NewEventEmitter(16)
	sess := &claudeSession{
		emitter:          emitter,
		stdin:            pw,
		pendingApprovals: make(map[string]claudePendingApproval),
		currentMode:      "ask",
	}

	// 1. 非 plan 模式下 verdor-core 托管工具单次自动放行且不向宿主发 ApprovalRequested（消除双重弹窗）。
	sess.handleControlRequest(claudeInboundFrame{
		RequestID: "req_1",
		Request: &claudeControlReqPayload{
			Subtype:   "can_use_tool",
			ToolUseID: "tu_1",
			ToolName:  "mcp__verdor-core__verdor_browser_open",
			Input:     json.RawMessage(`{"url":"https://example.com"}`),
		},
	})
	if len(emitter.Events()) != 0 {
		t.Fatalf("expected 0 ApprovalRequested events for verdor-core tool in non-plan mode, got %d", len(emitter.Events()))
	}
	line1 := readLine()
	if !strings.Contains(line1, `"behavior":"allow"`) || strings.Contains(line1, "updatedPermissions") {
		t.Fatalf("expected single-shot allow without updatedPermissions, got %s", line1)
	}

	// 2. plan 模式下放行只读内置工具、拦截写内置工具。
	sess.currentMode = "plan"
	sess.handleControlRequest(claudeInboundFrame{
		RequestID: "req_2",
		Request: &claudeControlReqPayload{
			Subtype:   "can_use_tool",
			ToolUseID: "tu_2",
			ToolName:  "mcp__verdor-core__verdor_artifact_read",
			Input:     json.RawMessage(`{"artifact_id":"art_1"}`),
		},
	})
	line2 := readLine()
	if !strings.Contains(line2, `"behavior":"allow"`) {
		t.Fatalf("expected read-only verdor builtin allowed in plan mode, got %s", line2)
	}

	sess.handleControlRequest(claudeInboundFrame{
		RequestID: "req_3",
		Request: &claudeControlReqPayload{
			Subtype:   "can_use_tool",
			ToolUseID: "tu_3",
			ToolName:  "mcp__verdor-core__verdor_artifact_create",
			Input:     json.RawMessage(`{"title":"Doc"}`),
		},
	})
	line3 := readLine()
	if !strings.Contains(line3, `"behavior":"deny"`) {
		t.Fatalf("expected write verdor builtin denied in plan mode, got %s", line3)
	}
}

func TestACPRequestPermissionSinglePointApprovalAndPlanMode(t *testing.T) {
	ctx := context.Background()
	opts := []acp.PermissionOption{
		{OptionId: "opt_once", Kind: acp.PermissionOptionKindAllowOnce},
		{OptionId: "opt_always", Kind: acp.PermissionOptionKindAllowAlways},
		{OptionId: "opt_reject", Kind: acp.PermissionOptionKindRejectOnce},
	}

	makeSess := func(mode string) *acpSession {
		return &acpSession{
			events:           make(chan contracts.CanonicalEvent, 8),
			closedCh:         make(chan struct{}),
			eventsClosed:     make(chan struct{}),
			pendingApprovals: make(map[string]*pendingApproval),
			toolCalls:        make(map[string]*trackedToolCall),
			currentMode:      mode,
		}
	}

	// 1. 非 plan 模式：verdor-core 工具单次放行（ALLOW_ONCE，绝不选 ALLOW_ALWAYS）。
	sAsk := makeSess("default")
	resp, err := handleACPRequestPermission(ctx, sAsk, nil, acp.RequestPermissionRequest{
		ToolCall: acp.ToolCallUpdate{
			ToolCallId: "tc_acp_1",
			Name:       acp.PatchSet("verdor-core/verdor_browser_click"),
			RawInput:   acp.PatchSet(json.RawMessage(`{"ref":"e1"}`)),
		},
		Options: opts,
	})
	if err != nil {
		t.Fatalf("handleACPRequestPermission: %v", err)
	}
	if resp.Outcome.Selected == nil || resp.Outcome.Selected.OptionId != "opt_once" {
		t.Fatalf("expected single-shot AllowOnce (opt_once) for verdor-core tool, got %+v", resp.Outcome)
	}

	// 2. plan 模式：只读放行、写拦截。
	sPlan := makeSess("plan")
	respRead, _ := handleACPRequestPermission(ctx, sPlan, nil, acp.RequestPermissionRequest{
		ToolCall: acp.ToolCallUpdate{
			ToolCallId: "tc_acp_2",
			Name:       acp.PatchSet("verdor_browser_snapshot"),
		},
		Options: opts,
	})
	if respRead.Outcome.Selected == nil || respRead.Outcome.Selected.OptionId != "opt_once" {
		t.Fatalf("expected read-only builtin allowed in plan mode, got %+v", respRead.Outcome)
	}
	respWrite, _ := handleACPRequestPermission(ctx, sPlan, nil, acp.RequestPermissionRequest{
		ToolCall: acp.ToolCallUpdate{
			ToolCallId: "tc_acp_3",
			Name:       acp.PatchSet("verdor_artifact_create"),
		},
		Options: opts,
	})
	if respWrite.Outcome.Selected == nil || respWrite.Outcome.Selected.OptionId != "opt_reject" {
		t.Fatalf("expected write builtin rejected in plan mode, got %+v", respWrite.Outcome)
	}
}

func TestPiBridgeScriptReadOnlyAndSinglePointApprovalRules(t *testing.T) {
	src := string(verdorBridgeMJS)
	for _, needle := range []string{
		`"verdor_browser_list_tabs"`,
		`"verdor_artifact_read"`,
		`"verdor_computer_observe"`,
		`"list_automations"`,
		`function peelVerdorCoreToolName(toolName)`,
		`if (peelVerdorCoreToolName(toolName).managed)`,
	} {
		if !strings.Contains(src, needle) {
			t.Fatalf("expected verdor_bridge.mjs to contain %s", needle)
		}
	}
}
