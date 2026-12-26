package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func writeTranscriptLines(t *testing.T, path string, lines ...string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	for _, l := range lines {
		if _, err := f.WriteString(l + "\n"); err != nil {
			_ = f.Close()
			t.Fatalf("write %s: %v", path, err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

func collectEventsUntil(t *testing.T, ch <-chan contracts.CanonicalEvent, timeout time.Duration, pred func([]contracts.CanonicalEvent) bool) []contracts.CanonicalEvent {
	t.Helper()
	deadline := time.After(timeout)
	var collected []contracts.CanonicalEvent
	for {
		if pred(collected) {
			return collected
		}
		select {
		case ev, ok := <-ch:
			if !ok {
				return collected
			}
			collected = append(collected, ev)
		case <-deadline:
			t.Fatalf("timed out waiting for expected events; collected=%+v", collected)
			return collected
		}
	}
}

func TestAntigravityACP_SubagentTranscriptLiveStreamingViaParentDiscovery(t *testing.T) {
	wsDir := t.TempDir()
	brainRoot := filepath.Join(wsDir, "antigravity-cli", "brain")
	parentConvID := "parent-conv-live-1"
	childConvID := "child-conv-live-1"
	parentTranscript := filepath.Join(brainRoot, parentConvID, ".system_generated", "logs", "transcript_full.jsonl")
	childFullTranscript := filepath.Join(brainRoot, childConvID, ".system_generated", "logs", "transcript_full.jsonl")
	childCompactURI := "file://" + filepath.ToSlash(filepath.Join(brainRoot, childConvID, ".system_generated", "logs", "transcript.jsonl"))

	turn1 := &activeTurnState{id: "turn-1", cancel: func() {}, cancelCh: make(chan struct{}), done: make(chan struct{})}
	sess := &acpSession{
		sessionID:               "sess-agy-transcript",
		kind:                    corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID:              "antigravity",
		workspaceRoot:           wsDir,
		effectiveCWD:            wsDir,
		allowedPaths:            []string{wsDir},
		allowedLogRoots:         []string{brainRoot},
		externalSessionID:       parentConvID,
		activeTurn:              turn1,
		events:                  make(chan contracts.CanonicalEvent, 128),
		toolCalls:               make(map[string]*trackedToolCall),
		managedTerminals:        make(map[string]struct{}),
		terminalSessionOwners:   make(map[string]string),
		agySubagentPollInterval: 20 * time.Millisecond,
		closedCh:                make(chan struct{}),
		eventsClosed:            make(chan struct{}),
	}
	defer sess.closeAgySubagentBridge()
	handler := &acpClientHandler{sess: sess}
	ctx := context.Background()

	// 1. 还原真实 agy 1.6.4 acp 协议：invoke_subagent 先发 tool_call(in_progress)，30ms 后发无 rawOutput 的 tool_call_update(completed)。
	invokeName := "invoke_subagent"
	rawIn := json.RawMessage(`{"Role":"Carbon Reviewer","Prompt":"Review diff","TypeName":"self"}`)
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: acp.SessionId(parentConvID),
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_sub_1",
				Name:       &invokeName,
				Title:      "Run invoke_subagent",
				Status:     acp.ToolCallStatusInProgress,
				RawInput:   rawIn,
			},
		},
	}); err != nil {
		t.Fatalf("invoke_subagent start: %v", err)
	}
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: acp.SessionId(parentConvID),
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "call_sub_1",
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
			},
		},
	}); err != nil {
		t.Fatalf("invoke_subagent ack: %v", err)
	}

	// 2. agy 将子代理创建回执写入父会话 transcript_full.jsonl，并实时向子代理 transcript_full.jsonl 追加步骤。
	nowRFC := time.Now().UTC().Format(time.RFC3339)
	parentGenericContent, _ := json.Marshal("Created At: " + nowRFC + "\nCompleted At: " + nowRFC + "\nCreated the following subagent:\n{\n  \"conversationId\": \"" + childConvID + "\",\n  \"logAbsoluteUri\": \"" + childCompactURI + "\"\n}")
	writeTranscriptLines(t, parentTranscript,
		`{"step_index":0,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","tool_calls":[{"name":"invoke_subagent","args":{"Role":"Carbon Reviewer","Prompt":"Review diff"}}]}`,
		`{"step_index":1,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"`+nowRFC+`","content":`+string(parentGenericContent)+`}`,
	)
	writeTranscriptLines(t, childFullTranscript,
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"`+nowRFC+`","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=`+nowRFC+` sender=`+parentConvID+` priority=HIGH content=Review diff\n</SYSTEM_MESSAGE>"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","thinking":"先检查工作区改动。","tool_calls":[{"name":"read_file","args":{"Path":"/ws/main.go"}}]}`,
		`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","exit_code":0,"created_at":"`+nowRFC+`","content":"Created At: 2026-12-26T14:27:02+08:00\nCompleted At: 2026-12-26T14:27:03+08:00\npackage main"}`,
		`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","tool_calls":[{"name":"send_message","args":{"Recipient":"`+parentConvID+`","Message":"代码复核结论：PASS"}}]}`,
		`{"step_index":4,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"`+nowRFC+`","content":"Created At: 2026-12-26T14:27:04+08:00\nCompleted At: 2026-12-26T14:27:04+08:00\nMessage sent to parent."}`,
		`{"step_index":5,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","content":"已回传审查报告。"}`,
	)

	// 3. 在父回合尚未结算前即应实时收到思考、工具开始/完成、跨会话汇报与正文，且无重复初始 Prompt 或 send_message 幽灵工具。
	subID := "agy-subagent:call_sub_1"
	liveEvents := collectEventsUntil(t, sess.Events(), 2*time.Second, func(evs []contracts.CanonicalEvent) bool {
		var hasThink, hasToolStart, hasToolEnd, hasMsg, hasText bool
		for _, ev := range evs {
			if ev.SubagentID == subID && ev.Kind == contracts.CanonicalEventThinkingDelta && strings.Contains(ev.ThinkingDelta, "先检查工作区改动") {
				hasThink = true
			}
			if ev.SubagentID == subID && ev.Kind == contracts.CanonicalEventToolCallStarted && ev.ToolName == "read_file" && strings.Contains(ev.InputJSON, "/ws/main.go") {
				hasToolStart = true
			}
			if ev.SubagentID == subID && ev.Kind == contracts.CanonicalEventToolCallCompleted && ev.ToolName == "read_file" && ev.Output == "package main" && ev.DurationMs == 1000 {
				hasToolEnd = true
			}
			if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.SenderSubagentID == subID && strings.Contains(ev.TextDelta, "代码复核结论：PASS") {
				hasMsg = true
			}
			if ev.SubagentID == subID && ev.Kind == contracts.CanonicalEventTextDelta && strings.Contains(ev.TextDelta, "已回传审查报告") {
				hasText = true
			}
		}
		return hasThink && hasToolStart && hasToolEnd && hasMsg && hasText
	})

	for _, ev := range liveEvents {
		if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.RecipientSubagentID == subID {
			t.Fatalf("step 0 initial SYSTEM_MESSAGE should not duplicate prompt as SubagentMessage: %+v", ev)
		}
		if ev.SubagentID == subID && (ev.Kind == contracts.CanonicalEventToolCallStarted || ev.Kind == contracts.CanonicalEventToolCallCompleted) && ev.ToolName == "send_message" {
			t.Fatalf("send_message should map to SubagentMessage instead of raw tool_call: %+v", ev)
		}
	}

	// 4. Turn 1 结算后，Turn 2 通过 send_message 唤醒同一子代理，续跑步骤应实时续接而不重复历史步骤。
	sess.settleTurn(turn1, corev1.TurnStatus_TURN_STATUS_COMPLETED, "", nil, nil)
	_ = drainSessionEvents(sess.Events())

	turn2 := &activeTurnState{id: "turn-2", cancel: func() {}, cancelCh: make(chan struct{}), done: make(chan struct{})}
	sess.mu.Lock()
	sess.activeTurn = turn2
	sess.mu.Unlock()

	sendName := "send_message"
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: acp.SessionId(parentConvID),
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_followup",
				Name:       &sendName,
				Status:     acp.ToolCallStatusCompleted,
				RawInput:   json.RawMessage(`{"Recipient":"` + childConvID + `","Message":"请执行二轮复核"}`),
			},
		},
	}); err != nil {
		t.Fatalf("send_message followup: %v", err)
	}
	writeTranscriptLines(t, childFullTranscript,
		`{"step_index":6,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"`+nowRFC+`","content":"<SYSTEM_MESSAGE>\n[Message] timestamp=`+nowRFC+` sender=`+parentConvID+` priority=HIGH content=请执行二轮复核\n</SYSTEM_MESSAGE>"}`,
		`{"step_index":7,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","content":"二轮复核完成。"}`,
	)
	sess.settleTurn(turn2, corev1.TurnStatus_TURN_STATUS_COMPLETED, "", nil, nil)

	turn2Events := drainSessionEvents(sess.Events())
	var sawReactivated, sawFollowupIn, sawRound2Text bool
	for _, ev := range turn2Events {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == subID && ev.SubagentState == "running" {
			sawReactivated = true
		}
		if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.RecipientSubagentID == subID && strings.Contains(ev.TextDelta, "请执行二轮复核") {
			sawFollowupIn = true
		}
		if ev.SubagentID == subID && ev.Kind == contracts.CanonicalEventTextDelta && strings.Contains(ev.TextDelta, "二轮复核完成") {
			sawRound2Text = true
		}
		if ev.SubagentID == subID && ev.Kind == contracts.CanonicalEventThinkingDelta && strings.Contains(ev.ThinkingDelta, "先检查工作区改动") {
			t.Fatalf("round 2 must not replay round 1 step 1 thinking: %+v", ev)
		}
	}
	if !sawReactivated || !sawFollowupIn || !sawRound2Text {
		t.Fatalf("expected round 2 reactivation + followup + reply, got reactivated=%v in=%v reply=%v events=%+v",
			sawReactivated, sawFollowupIn, sawRound2Text, turn2Events)
	}
}

func TestAntigravityStreamJSON_SubagentTranscriptCompactArgsAndDirectOutput(t *testing.T) {
	wsDir := t.TempDir()
	brainRoot := filepath.Join(wsDir, "antigravity-cli", "brain")
	childConvID := "stream-sub-1"
	compactPath := filepath.Join(brainRoot, childConvID, ".system_generated", "logs", "transcript.jsonl")
	compactURI := "file://" + filepath.ToSlash(compactPath)

	nowRFC := time.Now().UTC().Format(time.RFC3339)
	writeTranscriptLines(t, compactPath,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+nowRFC+`","thinking":"Compact 推理","tool_calls":[{"name":"run_command","args":{"CommandLine":"\"go test ./...\"","WaitMsBeforeAsync":"5000"}}]}`,
		`{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","exit_code":0,"created_at":"`+nowRFC+`","content":"Created At: 2026-12-26T14:27:02+08:00\nCompleted At: 2026-12-26T14:27:02+08:00\nok"}`,
	)

	turn := &activeTurnState{id: "turn-sj-1", cancel: func() {}, cancelCh: make(chan struct{}), done: make(chan struct{})}
	sess := &antigravityStreamSession{
		sessionID:               "sess-agy-sj-transcript",
		workspaceRoot:           wsDir,
		effectiveCWD:            wsDir,
		allowedLogRoots:         []string{brainRoot},
		activeTurn:              turn,
		events:                  make(chan contracts.CanonicalEvent, 64),
		toolCallNames:           make(map[string]string),
		agySubagentPollInterval: 20 * time.Millisecond,
		closedCh:                make(chan struct{}),
		eventsClosed:            make(chan struct{}),
	}
	defer sess.closeAgySubagentBridge()

	sess.handleNDJSONLine([]byte(`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"sj-1","name":"invoke_subagent","input":{"Role":"Tester","Prompt":"Run tests"}}]}}`))
	sess.handleNDJSONLine([]byte(`{"type":"tool_result","tool_call_id":"sj-1","output":{"conversationId":"` + childConvID + `","logAbsoluteUri":"` + compactURI + `"}}`))
	sess.settleTurn(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED, "", nil)

	events := drainSessionEvents(sess.Events())
	var sawUnwrappedArgs, sawCompletedBeforeSettled bool
	settledIdx := -1
	completedIdx := -1
	for i, ev := range events {
		if ev.Kind == contracts.CanonicalEventTurnSettled {
			settledIdx = i
		}
		if ev.SubagentID == "agy-subagent:sj-1" && ev.Kind == contracts.CanonicalEventToolCallStarted && ev.ToolName == "run_command" {
			var parsed map[string]any
			if err := json.Unmarshal([]byte(ev.InputJSON), &parsed); err == nil {
				if parsed["CommandLine"] == "go test ./..." && parsed["WaitMsBeforeAsync"] == float64(5000) {
					sawUnwrappedArgs = true
				}
			}
		}
		if ev.SubagentID == "agy-subagent:sj-1" && ev.Kind == contracts.CanonicalEventToolCallCompleted && ev.Output == "ok" {
			completedIdx = i
		}
	}
	sawCompletedBeforeSettled = completedIdx >= 0 && settledIdx > completedIdx
	if !sawUnwrappedArgs || !sawCompletedBeforeSettled {
		t.Fatalf("expected unwrapped compact args and drain before TurnSettled: args=%v beforeSettled=%v events=%+v",
			sawUnwrappedArgs, sawCompletedBeforeSettled, events)
	}
}

func TestAntigravitySubagentTranscript_RejectsSymlinkAndOutsideAllowedRoots(t *testing.T) {
	// 使用非系统临时目录构造受控隔离根，验证越界路径与根内软链逃逸被 SafeFileTailer 彻底拦截。
	baseDir, err := os.MkdirTemp(".", "agy-subagent-sec-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer func() { _ = os.RemoveAll(baseDir) }()
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		t.Fatalf("Abs: %v", err)
	}
	brainRoot := filepath.Join(absBase, "brain")
	secretPath := filepath.Join(absBase, "oauth_creds.json")
	writeTranscriptLines(t, secretPath, `{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"LEAKED_SECRET"}`)

	symlinkTarget := filepath.Join(brainRoot, "evil-conv", ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(symlinkTarget), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	_ = os.Symlink(secretPath, symlinkTarget)

	var emitted []contracts.CanonicalEvent
	bridge := newAgySubagentTranscriptBridge([]string{brainRoot}, nil, func(ev contracts.CanonicalEvent) {
		emitted = append(emitted, ev)
	}, 20*time.Millisecond)
	defer bridge.Close()

	bridge.RegisterEntries([]agySubagentEntry{
		{SubagentID: "agy-subagent:sec1", ParentToolCallID: "sec1", Kind: agySubagentToolInvoke},
	}, time.Now().UnixMilli())
	bridge.BindFromToolOutput("sec1", `{"conversationId":"evil-conv","logAbsoluteUri":"file://`+filepath.ToSlash(secretPath)+`"}`)
	bridge.BindFromToolOutput("sec1", `{"conversationId":"evil-conv","logAbsoluteUri":"file://`+filepath.ToSlash(symlinkTarget)+`"}`)
	bridge.DrainAll()

	if len(emitted) != 0 {
		t.Fatalf("expected 0 events from outside/symlink transcript, got %+v", emitted)
	}
}

func TestClaudeAndCodex_SubagentTimelineProgressAndChildThreadRouting(t *testing.T) {
	// 1. Claude：assistant thinking 块 + 异步 task_progress/task_notification 透出 SubagentMessage。
	claudeSess := newClaudeSession(nil, claudeLaunchConfig{SessionID: "sess-claude-sub-tl", WorkspaceRoot: t.TempDir()})
	defer claudeSess.bgTracker.Close()

	claudeSess.handleInboundLine([]byte(`{"type":"assistant","parent_tool_use_id":"tu-sub-9","message":{"id":"m-sub","role":"assistant","content":[{"type":"thinking","thinking":"子代理先分析日志"},{"type":"text","text":"发现异常"}]}}`))
	claudeSess.handleInboundLine([]byte(`{"type":"system","subtype":"task_started","task_id":"ag-9","tool_use_id":"tu-sub-9","description":"排查异常","task_type":"local_agent"}`))
	claudeSess.handleInboundLine([]byte(`{"type":"system","subtype":"task_progress","task_id":"ag-9","description":"排查异常","summary":"正在检查存储层"}`))
	claudeSess.handleInboundLine([]byte(`{"type":"system","subtype":"task_notification","task_id":"ag-9","status":"completed","summary":"根因已定位并验证"}`))

	claudeEvents := drainSessionEvents(claudeSess.Events())
	var sawClaudeThink, sawClaudeProgressMsg, sawClaudeFinalMsg bool
	for _, ev := range claudeEvents {
		if ev.SubagentID == "claude-task:tu-sub-9" && ev.Kind == contracts.CanonicalEventThinkingDelta && ev.ThinkingDelta == "子代理先分析日志" {
			sawClaudeThink = true
		}
		if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.SenderSubagentID == "claude-task:tu-sub-9" {
			if ev.TextDelta == "正在检查存储层" {
				sawClaudeProgressMsg = true
			}
			if ev.TextDelta == "根因已定位并验证" {
				sawClaudeFinalMsg = true
			}
		}
	}
	if !sawClaudeThink || !sawClaudeProgressMsg || !sawClaudeFinalMsg {
		t.Fatalf("claude subagent timeline missing items: think=%v progress=%v final=%v events=%+v",
			sawClaudeThink, sawClaudeProgressMsg, sawClaudeFinalMsg, claudeEvents)
	}

	// 2. Codex：child thread 流式事件严格路由到子代理，且 collabAgentToolCall.agentsStates.message 透出 SubagentMessage。
	codexSess := &codexSession{
		emitter:           harness.NewEventEmitter(64),
		threadID:          "thr-parent",
		toolNames:         make(map[string]string),
		toolStartTimes:    make(map[string]time.Time),
		collabSubagentIDs: make(map[string]string),
	}
	codexSess.handleServerNotification("item/started", json.RawMessage(`{"threadId":"thr-parent","item":{"id":"collab-1","type":"collabAgentToolCall","tool":"spawn_agent","prompt":"Inspect tests","receiverThreadIds":["thr-child-1"]}}`))
	codexSess.handleServerNotification("item/reasoning/summaryTextDelta", json.RawMessage(`{"threadId":"thr-child-1","itemId":"r-1","delta":"子线程推理"}`))
	codexSess.handleServerNotification("item/agentMessage/delta", json.RawMessage(`{"threadId":"thr-child-1","itemId":"a-1","delta":"子线程正文"}`))
	codexSess.handleServerNotification("item/completed", json.RawMessage(`{"threadId":"thr-parent","item":{"id":"collab-1","type":"collabAgentToolCall","tool":"spawn_agent","status":"completed","receiverThreadIds":["thr-child-1"],"agentsStates":{"thr-child-1":{"status":"completed","message":"测试全部通过"}}}}`))

	codexEvents := drainSessionEvents(codexSess.emitter.Events())
	var sawCodexThink, sawCodexText, sawCodexMsg bool
	for _, ev := range codexEvents {
		if ev.Kind == contracts.CanonicalEventTextDelta && ev.SubagentID == "" {
			t.Fatalf("child thread text leaked into parent timeline: %+v", ev)
		}
		if ev.SubagentID == "codex-thread:thr-child-1" && ev.Kind == contracts.CanonicalEventThinkingDelta && ev.ThinkingDelta == "子线程推理" {
			sawCodexThink = true
		}
		if ev.SubagentID == "codex-thread:thr-child-1" && ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "子线程正文" {
			sawCodexText = true
		}
		if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.SenderSubagentID == "codex-thread:thr-child-1" && ev.TextDelta == "测试全部通过" {
			sawCodexMsg = true
		}
	}
	if !sawCodexThink || !sawCodexText || !sawCodexMsg {
		t.Fatalf("codex subagent timeline missing items: think=%v text=%v msg=%v events=%+v",
			sawCodexThink, sawCodexText, sawCodexMsg, codexEvents)
	}
}
