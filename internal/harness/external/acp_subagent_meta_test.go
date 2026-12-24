package external

import (
	"encoding/json"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestExtractClaudeCodeMeta(t *testing.T) {
	outer := acp.Meta{
		"claudeCode": json.RawMessage(`{
			"subagent": true,
			"parentToolUseId": "outer_tc_1",
			"toolResponse": {"isAsync": true, "agentId": "outer_agent"}
		}`),
	}
	innerOverride := acp.Meta{
		"claudeCode": json.RawMessage(`{
			"subagent": false,
			"parentToolUseId": "inner_tc_2",
			"toolResponse": {"isAsync": false, "agentId": "inner_agent"}
		}`),
	}
	innerPartial := acp.Meta{
		"claudeCode": json.RawMessage(`{
			"parentToolUseId": "  inner_only_tc  "
		}`),
	}
	malformed := acp.Meta{
		"claudeCode": json.RawMessage(`"not-an-object"`),
	}

	if got := extractClaudeCodeMeta(nil, nil); got != (claudeCodeMetaInfo{}) {
		t.Fatalf("empty meta should return zero value, got %+v", got)
	}

	gotOuter := extractClaudeCodeMeta(outer, nil)
	if !gotOuter.IsSubagent || gotOuter.ParentToolUseID != "outer_tc_1" || !gotOuter.IsAsync || gotOuter.AgentID != "outer_agent" {
		t.Fatalf("outer fallback mismatch: %+v", gotOuter)
	}

	gotOverride := extractClaudeCodeMeta(outer, innerOverride)
	if gotOverride.IsSubagent || gotOverride.ParentToolUseID != "inner_tc_2" || gotOverride.IsAsync || gotOverride.AgentID != "inner_agent" {
		t.Fatalf("inner priority override mismatch: %+v", gotOverride)
	}

	gotPartial := extractClaudeCodeMeta(outer, innerPartial)
	if !gotPartial.IsSubagent || gotPartial.ParentToolUseID != "inner_only_tc" || !gotPartial.IsAsync || gotPartial.AgentID != "outer_agent" {
		t.Fatalf("partial inner fallback mismatch: %+v", gotPartial)
	}

	gotMalformed := extractClaudeCodeMeta(outer, malformed)
	if !gotMalformed.IsSubagent || gotMalformed.ParentToolUseID != "outer_tc_1" {
		t.Fatalf("malformed inner should safely fallback to outer, got %+v", gotMalformed)
	}

	gotUnsetPatch := extractClaudeCodeMetaFromPatch(outer, acp.Patch[acp.Meta]{})
	if gotUnsetPatch != gotOuter {
		t.Fatalf("unset patch should fallback to outer: got %+v, want %+v", gotUnsetPatch, gotOuter)
	}

	gotNullPatch := extractClaudeCodeMetaFromPatch(outer, acp.PatchNull[acp.Meta]())
	if gotNullPatch != gotOuter {
		t.Fatalf("null patch should fallback to outer: got %+v, want %+v", gotNullPatch, gotOuter)
	}

	gotSetPatch := extractClaudeCodeMetaFromPatch(outer, acp.PatchSet(innerOverride))
	if gotSetPatch != gotOverride {
		t.Fatalf("set patch should prefer inner: got %+v, want %+v", gotSetPatch, gotOverride)
	}
}

func TestExtractLinkedSubagentID(t *testing.T) {
	if got := extractLinkedSubagentID(nil); got != "" {
		t.Fatalf("nil content should return empty string, got %q", got)
	}

	content := []acp.ToolCallContent{
		{Content: &acp.ToolCallContentContent{}},
		{Session: &acp.ToolCallContentSession{SessionId: "   "}},
		{Session: &acp.ToolCallContentSession{SessionId: "  child_sess_42  "}},
	}
	if got := extractLinkedSubagentID(content); got != "child_sess_42" {
		t.Fatalf("expected trimmed linked session ID child_sess_42, got %q", got)
	}
}

func TestIsHeuristicSubagentTool(t *testing.T) {
	cases := []struct {
		name     string
		toolName string
		title    string
		rawInput json.RawMessage
		want     bool
	}{
		{name: "spawn_agent exact", toolName: "spawn_agent", want: true},
		{name: "invoke_subagent exact", toolName: "invoke_subagent", want: true},
		{name: "invoke_subagent namespaced", toolName: "default_api:invoke_subagent", want: true},
		{name: "invoke_subagent acp run title", title: "Run invoke_subagent", want: true},
		{name: "browser_subagent exact", toolName: "browser_subagent", want: true},
		{name: "browser_subagent namespaced", toolName: "default_api:browser_subagent", want: true},
		{name: "swarm add action", toolName: "swarm", rawInput: json.RawMessage(`{"action":"add","name":"worker"}`), want: true},
		{name: "swarm status action ignored", toolName: "swarm", rawInput: json.RawMessage(`{"action":"status"}`), want: false},
		{name: "mcp spawn_subsession", toolName: "mcp__verdor__spawn_subsession", want: true},
		{name: "collaboration dot spawn_agent", toolName: "collaboration.spawn_agent", want: true},
		{name: "codebase_investigator upper", toolName: "CODEBASE_INVESTIGATOR", want: true},
		{name: "task exact", toolName: "Task", want: true},
		{name: "title first word spawn_agent", title: "spawn_agent: analyze repo", want: true},
		{name: "title first word task", title: "Task (explore)", want: true},
		{name: "agent without subagent input", toolName: "Agent", rawInput: json.RawMessage(`{"query":"hello"}`), want: false},
		{name: "agent with null prompt", toolName: "agent", rawInput: json.RawMessage(`{"prompt":null}`), want: false},
		{name: "agent with prompt", toolName: "Agent", rawInput: json.RawMessage(`{"prompt":"check tests"}`), want: true},
		{name: "agent title with subagent_type", title: "Agent: explore", rawInput: json.RawMessage(`{"subagent_type":"explore"}`), want: true},
		{name: "unrelated tool with prompt", toolName: "read_file", title: "Read file", rawInput: json.RawMessage(`{"prompt":"ignored"}`), want: false},
		{name: "similar prefix non-match", toolName: "run_task", title: "run_task: build", want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isHeuristicSubagentTool(tc.toolName, tc.title, tc.rawInput); got != tc.want {
				t.Fatalf("isHeuristicSubagentTool(%q, %q, %s) = %v, want %v", tc.toolName, tc.title, string(tc.rawInput), got, tc.want)
			}
		})
	}
}

func TestDecodeACPSubagentState(t *testing.T) {
	cases := []struct {
		name       string
		st         acp.StateUpdate
		wantState  string
		wantReason string
	}{
		{name: "empty", st: acp.StateUpdate{}, wantState: "", wantReason: ""},
		{name: "running", st: acp.StateUpdate{Running: &acp.StateUpdateRunning{State: "running"}}, wantState: "running"},
		{name: "requires_action", st: acp.StateUpdate{RequiresAction: &acp.StateUpdateRequiresAction{State: "requires_action"}}, wantState: "requires_action"},
		{name: "unknown", st: acp.StateUpdate{Unknown: &acp.StateUpdateUnknown{State: "unknown"}}, wantState: "unknown"},
		{name: "other", st: acp.StateUpdate{Other: &acp.StateUpdateOther{State: " _paused "}}, wantState: "_paused"},
		{name: "idle end_turn", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{EndTurn: &acp.StateUpdateIdleEndTurn{}}}, wantState: "idle", wantReason: "end_turn"},
		{name: "idle max_tokens", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{MaxTokens: &acp.StateUpdateIdleMaxTokens{}}}, wantState: "idle", wantReason: "max_tokens"},
		{name: "idle max_turn_requests", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{MaxTurnRequests: &acp.StateUpdateIdleMaxTurnRequests{}}}, wantState: "idle", wantReason: "max_turn_requests"},
		{name: "idle refusal", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{Refusal: &acp.StateUpdateIdleRefusal{}}}, wantState: "idle", wantReason: "refusal"},
		{name: "idle cancelled", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{Cancelled: &acp.StateUpdateIdleCancelled{}}}, wantState: "idle", wantReason: "cancelled"},
		{name: "idle error", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{Error: &acp.StateUpdateIdleError{}}}, wantState: "idle", wantReason: "error"},
		{name: "idle other", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{Other: &acp.StateUpdateIdleOther{StopReason: " _custom_stop "}}}, wantState: "idle", wantReason: "_custom_stop"},
		{name: "idle none", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{None: &acp.StateUpdateIdleNone{}}}, wantState: "idle", wantReason: ""},
		{name: "idle empty", st: acp.StateUpdate{Idle: &acp.StateUpdateIdle{}}, wantState: "idle", wantReason: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotState, gotReason := decodeACPSubagentState(tc.st)
			if gotState != tc.wantState || gotReason != tc.wantReason {
				t.Fatalf("decodeACPSubagentState = (%q, %q), want (%q, %q)", gotState, gotReason, tc.wantState, tc.wantReason)
			}
		})
	}
}

func TestToolCallSlotKey(t *testing.T) {
	if got := contracts.ToolCallSlotKey("", "call_1"); got != "call_1" {
		t.Fatalf("parent tool call slot key mismatch: %q", got)
	}
	subKey := contracts.ToolCallSlotKey("sub_1", "call_1")
	if subKey != "sub_1\x00call_1" {
		t.Fatalf("subagent tool call slot key mismatch: %q", subKey)
	}
	if subKey == contracts.ToolCallSlotKey("", "call_1") {
		t.Fatalf("subagent and parent slot keys must not collide")
	}
}

func TestACPBucketKey_EnableElicitationHashIsolation(t *testing.T) {
	disabled := ACPBucketKey{
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
		BinaryPath:        "/usr/local/bin/agent",
		IsolationMode:     "verdor_managed",
		EnableElicitation: false,
	}
	enabled := disabled
	enabled.EnableElicitation = true

	if disabled == enabled {
		t.Fatalf("bucket keys with different EnableElicitation must not be equal")
	}
	if disabled.Hash() == enabled.Hash() {
		t.Fatalf("bucket key hashes with different EnableElicitation must differ")
	}
}
