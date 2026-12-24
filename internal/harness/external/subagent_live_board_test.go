package external

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestClaudeSession_SubagentLiveStreamStartAndAsyncLifecycle(t *testing.T) {
	sess := newClaudeSession(nil, claudeLaunchConfig{
		SessionID:     "sess-claude-sub-live",
		WorkspaceRoot: t.TempDir(),
	})
	defer sess.bgTracker.Close()

	// 1. content_block_start 刚打开 Agent 工具即应立即发射 running SubagentUpdated，不等完整 assistant 帧或终态。
	sess.handleInboundLine([]byte(`{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu-agent-1","name":"Agent"}}}`))
	earlyEvents := drainSessionEvents(sess.Events())
	var sawEarlyRunning bool
	for _, ev := range earlyEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated &&
			ev.SubagentID == "claude-task:tu-agent-1" &&
			ev.ParentToolCallID == "tu-agent-1" &&
			ev.SubagentState == "running" {
			sawEarlyRunning = true
		}
	}
	if !sawEarlyRunning {
		t.Fatalf("expected immediate running SubagentUpdated on Agent content_block_start, got %+v", earlyEvents)
	}

	// 2. 后台异步子代理（isAsync=true）在 tool_result 返回时必须维持 running，绝不提前标记 idle。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m1","role":"assistant","content":[{"type":"tool_use","id":"tu-agent-1","name":"Agent","input":{"description":"分析依赖","run_in_background":true}}]}}`))
	_ = drainSessionEvents(sess.Events())

	sess.handleInboundLine([]byte(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-agent-1","content":"Launched background agent"}]},"tool_use_result":{"isAsync":true,"agentId":"ag_bg_42","status":"async_launched"}}`))
	asyncResultEvents := drainSessionEvents(sess.Events())
	var keptRunning bool
	for _, ev := range asyncResultEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "claude-task:tu-agent-1" {
			if ev.SubagentState != "running" {
				t.Fatalf("async Agent tool_result prematurely transitioned state to %q", ev.SubagentState)
			}
			keptRunning = true
		}
	}
	if !keptRunning {
		t.Fatalf("expected running SubagentUpdated on async Agent launch, got %+v", asyncResultEvents)
	}

	// 3. system/task_progress（即使缺省 task_type）与 task_notification 应沿同一 SubagentID 推进并最终收敛为 idle。
	sess.handleInboundLine([]byte(`{"type":"system","subtype":"task_progress","task_id":"ag_bg_42","description":"分析依赖","summary":"正在扫描 go.mod"}`))
	sess.handleInboundLine([]byte(`{"type":"system","subtype":"task_notification","task_id":"ag_bg_42","status":"completed","summary":"依赖核对完成"}`))
	notifEvents := drainSessionEvents(sess.Events())
	var sawProgressRunning, sawNotifIdle bool
	for _, ev := range notifEvents {
		if ev.Kind == contracts.CanonicalEventBackgroundTaskUpdated {
			t.Fatalf("async subagent ag_bg_42 must not leak into BackgroundTaskUpdated: %+v", ev.BackgroundTask)
		}
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "claude-task:tu-agent-1" {
			if ev.SubagentState == "running" && ev.SubagentDescription == "正在扫描 go.mod" {
				sawProgressRunning = true
			}
			if ev.SubagentState == "idle" && ev.SubagentDescription == "依赖核对完成" {
				sawNotifIdle = true
			}
		}
	}
	if !sawProgressRunning || !sawNotifIdle {
		t.Fatalf("expected progress running and notification idle on same subagent ID: progress=%v idle=%v events=%+v", sawProgressRunning, sawNotifIdle, notifEvents)
	}
}

func TestCodexSession_CollabAgentStableIDAndAsyncRunningState(t *testing.T) {
	sess := &codexSession{
		emitter:           harness.NewEventEmitter(32),
		toolNames:         make(map[string]string),
		toolStartTimes:    make(map[string]time.Time),
		collabSubagentIDs: make(map[string]string),
	}

	// started 时无 ReceiverThreads，completed 时补入 ReceiverThreads 且 agentsStates 仍为 running。
	sess.handleItemStarted(codexItemEntry{
		ID:     "item-collab-1",
		Type:   "collabAgentToolCall",
		Tool:   "spawn_agent",
		Prompt: "检查前端单测",
	})
	sess.handleItemCompleted(codexItemEntry{
		ID:              "item-collab-1",
		Type:            "collabAgentToolCall",
		Tool:            "spawn_agent",
		Status:          "completed",
		ReceiverThreads: []string{"thr-worker-9"},
		AgentsStates: map[string]codexCollabSt{
			"thr-worker-9": {Status: "running"},
		},
	})

	events := drainSessionEvents(sess.emitter.Events())
	if len(events) != 2 {
		raw, _ := json.Marshal(events)
		t.Fatalf("expected 2 subagent events, got %d: %s", len(events), string(raw))
	}
	if events[0].SubagentID != events[1].SubagentID {
		t.Fatalf("collabAgentToolCall split into two subagent IDs: start=%q end=%q", events[0].SubagentID, events[1].SubagentID)
	}
	if events[0].SubagentState != "running" || events[1].SubagentState != "running" {
		t.Fatalf("expected spawn_agent with running AgentsStates to stay running, got start=%q end=%q", events[0].SubagentState, events[1].SubagentState)
	}
}

func newTestAntigravityACPSession(t *testing.T, turnID string) (*acpSession, *acpClientHandler) {
	t.Helper()
	wsDir := t.TempDir()
	turn := &activeTurnState{
		id:       turnID,
		cancel:   func() {},
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	sess := &acpSession{
		sessionID:             "sess-agy-acp-sub",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID:            "antigravity",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		externalSessionID:     "agy-ext-1",
		activeTurn:            turn,
		events:                make(chan contracts.CanonicalEvent, 64),
		toolCalls:             make(map[string]*trackedToolCall),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	return sess, &acpClientHandler{sess: sess}
}

func TestAntigravityACP_InvokeSubagentLiveBoardAndAsyncLifecycle(t *testing.T) {
	sess, handler := newTestAntigravityACPSession(t, "turn-agy-1")
	ctx := context.Background()

	// 1. 还原真实 agy 1.6.4 acp 报文：invoke_subagent 先发 tool_call(in_progress)，30ms 后发无 rawOutput 的 tool_call_update(completed)。
	invokeName := "invoke_subagent"
	rawIn := json.RawMessage(`{"Model":"flash_lite","Prompt":"Read hello.txt","Role":"File Reader","TypeName":"research"}`)
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_1379",
				Name:       &invokeName,
				Title:      "Run invoke_subagent",
				Kind:       acp.ToolKindOther,
				Status:     acp.ToolCallStatusInProgress,
				RawInput:   rawIn,
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(invoke_subagent start): %v", err)
	}

	startEvents := drainSessionEvents(sess.Events())
	var sawRunning bool
	for _, ev := range startEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated &&
			ev.SubagentID == "agy-subagent:call_1379" &&
			ev.ParentToolCallID == "call_1379" &&
			ev.SubagentTitle == "File Reader" &&
			ev.SubagentDescription == "Read hello.txt" &&
			ev.SubagentState == "running" {
			sawRunning = true
		}
	}
	if !sawRunning {
		t.Fatalf("expected immediate running SubagentUpdated on agy invoke_subagent start, got %+v", startEvents)
	}

	// 2. 30ms 后 agy 发 tool_call_update(status=completed, 无 content/rawOutput)：后台子代理仍在运行，绝不得提前发 idle。
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "call_1379",
				Name:       acp.PatchSet(invokeName),
				Title:      acp.PatchSet("Run invoke_subagent"),
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
				RawInput:   acp.PatchSet(rawIn),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(invoke_subagent completed): %v", err)
	}
	ackEvents := drainSessionEvents(sess.Events())
	for _, ev := range ackEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:call_1379" {
			t.Fatalf("async agy invoke_subagent must stay running after launch ack, got unexpected SubagentUpdated: %+v", ev)
		}
	}

	// 3. 失败的 invoke_subagent 必须立刻收敛为 failed。
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_fail",
				Name:       &invokeName,
				Title:      "Run invoke_subagent",
				Status:     acp.ToolCallStatusFailed,
				RawInput:   json.RawMessage(`{"Role":"Broken Worker","Prompt":"fail fast","TypeName":"self"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(invoke_subagent failed): %v", err)
	}
	failEvents := drainSessionEvents(sess.Events())
	var sawFailed bool
	for _, ev := range failEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:call_fail" && ev.SubagentState == "failed" {
			sawFailed = true
		}
	}
	if !sawFailed {
		t.Fatalf("expected failed SubagentUpdated on failed invoke_subagent, got %+v", failEvents)
	}

	// 4. 同步 browser_subagent 应在完成时立即收敛为 idle。
	browserName := "browser_subagent"
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_browser",
				Name:       &browserName,
				Title:      "Run browser_subagent",
				Status:     acp.ToolCallStatusInProgress,
				RawInput:   json.RawMessage(`{"TaskName":"UI Check","Task":"Inspect board"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(browser_subagent start): %v", err)
	}
	_ = drainSessionEvents(sess.Events())
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "call_browser",
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(browser_subagent end): %v", err)
	}
	browserEndEvents := drainSessionEvents(sess.Events())
	var sawBrowserIdle bool
	for _, ev := range browserEndEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:call_browser" && ev.SubagentState == "idle" {
			sawBrowserIdle = true
		}
	}
	if !sawBrowserIdle {
		t.Fatalf("expected synchronous browser_subagent to settle idle on completion, got %+v", browserEndEvents)
	}

	// 5. swarm(action=add, n=2) 创建两个异步 worker，swarm(action=kill) 精准取消 worker-1，剩余条目随回合结算统一收敛 idle。
	swarmName := "swarm"
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_swarm_add",
				Name:       &swarmName,
				Status:     acp.ToolCallStatusCompleted,
				RawInput:   json.RawMessage(`{"action":"add","name":"reviewer","n":2,"brief":"audit"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(swarm add): %v", err)
	}
	swarmAddEvents := drainSessionEvents(sess.Events())
	runningSwarmIDs := map[string]bool{}
	for _, ev := range swarmAddEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentState == "running" {
			runningSwarmIDs[ev.SubagentID] = true
		}
	}
	if !runningSwarmIDs["agy-subagent:call_swarm_add:1"] || !runningSwarmIDs["agy-subagent:call_swarm_add:2"] {
		t.Fatalf("expected 2 running swarm workers, got %+v", swarmAddEvents)
	}

	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_swarm_kill",
				Name:       &swarmName,
				Status:     acp.ToolCallStatusCompleted,
				RawInput:   json.RawMessage(`{"action":"kill","name":"reviewer-1"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(swarm kill): %v", err)
	}
	killEvents := drainSessionEvents(sess.Events())
	var sawWorker1Cancelled bool
	for _, ev := range killEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated {
			if ev.SubagentID == "agy-subagent:call_swarm_add:1" && ev.SubagentState == "cancelled" {
				sawWorker1Cancelled = true
			}
			if ev.SubagentID == "agy-subagent:call_swarm_add:2" {
				t.Fatalf("worker-2 must not be cancelled when killing reviewer-1: %+v", ev)
			}
		}
	}
	if !sawWorker1Cancelled {
		t.Fatalf("expected reviewer-1 cancelled on swarm kill, got %+v", killEvents)
	}

	// 6. 回合完成结算：剩余运行中的 invoke_subagent 与 worker-2 必须在 TurnSettled 之前统一收敛为 idle。
	sess.settleTurn(sess.activeTurn, corev1.TurnStatus_TURN_STATUS_COMPLETED, "", nil, nil)
	settledEvents := drainSessionEvents(sess.Events())
	settledIdleIDs := map[string]int{}
	turnSettledIdx := -1
	for idx, ev := range settledEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentState == "idle" {
			if ev.TurnID != "turn-agy-1" {
				t.Fatalf("settled subagent event missing turn ID: %+v", ev)
			}
			settledIdleIDs[ev.SubagentID] = idx
		}
		if ev.Kind == contracts.CanonicalEventTurnSettled {
			turnSettledIdx = idx
		}
	}
	if turnSettledIdx < 0 {
		t.Fatalf("expected TurnSettled event, got %+v", settledEvents)
	}
	for _, wantID := range []string{"agy-subagent:call_1379", "agy-subagent:call_swarm_add:2"} {
		idx, ok := settledIdleIDs[wantID]
		if !ok || idx >= turnSettledIdx {
			t.Fatalf("expected %s to settle idle before TurnSettled(idx=%d), got idx=%d ok=%v events=%+v",
				wantID, turnSettledIdx, idx, ok, settledEvents)
		}
	}
}

func TestAntigravityACP_ManageSubagentsKillAllAndTurnAbort(t *testing.T) {
	sess, handler := newTestAntigravityACPSession(t, "turn-agy-abort")
	ctx := context.Background()

	invokeName := "invoke_subagent"
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_sub_a",
				Name:       &invokeName,
				Status:     acp.ToolCallStatusCompleted,
				RawInput:   json.RawMessage(`{"Role":"Worker A","Prompt":"scan","TypeName":"research"}`),
			},
		},
	}); err != nil {
		t.Fatalf("start call_sub_a: %v", err)
	}
	_ = drainSessionEvents(sess.Events())

	manageName := "manage_subagents"
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_kill_all",
				Name:       &manageName,
				Status:     acp.ToolCallStatusCompleted,
				RawInput:   json.RawMessage(`{"Action":"kill_all"}`),
			},
		},
	}); err != nil {
		t.Fatalf("manage_subagents kill_all: %v", err)
	}
	killAllEvents := drainSessionEvents(sess.Events())
	var sawKillAllCancelled bool
	for _, ev := range killAllEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:call_sub_a" && ev.SubagentState == "cancelled" {
			sawKillAllCancelled = true
		}
	}
	if !sawKillAllCancelled {
		t.Fatalf("expected manage_subagents kill_all to cancel agy-subagent:call_sub_a, got %+v", killAllEvents)
	}

	// 启动第二个子代理后中止回合：应收敛为 cancelled。
	if err := handler.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: "agy-ext-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "call_sub_b",
				Name:       &invokeName,
				Status:     acp.ToolCallStatusCompleted,
				RawInput:   json.RawMessage(`{"Role":"Worker B","Prompt":"scan b","TypeName":"research"}`),
			},
		},
	}); err != nil {
		t.Fatalf("start call_sub_b: %v", err)
	}
	_ = drainSessionEvents(sess.Events())

	sess.settleTurn(sess.activeTurn, corev1.TurnStatus_TURN_STATUS_ABORTED, "", nil, nil)
	abortEvents := drainSessionEvents(sess.Events())
	var sawAbortCancelled bool
	for _, ev := range abortEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:call_sub_b" && ev.SubagentState == "cancelled" {
			sawAbortCancelled = true
		}
	}
	if !sawAbortCancelled {
		t.Fatalf("expected aborted turn to cancel agy-subagent:call_sub_b, got %+v", abortEvents)
	}
}

func TestAntigravityStreamJSON_InvokeSubagentAsyncLifecycle(t *testing.T) {
	sess := &antigravityStreamSession{
		sessionID:     "sess-agy-stream-sub",
		workspaceRoot: t.TempDir(),
		effectiveCWD:  t.TempDir(),
		activeTurn: &activeTurnState{
			id:       "turn-stream-1",
			cancel:   func() {},
			cancelCh: make(chan struct{}),
			done:     make(chan struct{}),
		},
		events:        make(chan contracts.CanonicalEvent, 64),
		toolCallNames: make(map[string]string),
		closedCh:      make(chan struct{}),
		eventsClosed:  make(chan struct{}),
	}

	// 1. content_block_start 刚打开 invoke_subagent 即立即发射 running SubagentUpdated。
	sess.handleNDJSONLine([]byte(`{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"sj-sub-1","name":"invoke_subagent"}}}`))
	early := drainSessionEvents(sess.Events())
	var sawEarlyRunning bool
	for _, ev := range early {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:sj-sub-1" && ev.SubagentState == "running" {
			sawEarlyRunning = true
		}
	}
	if !sawEarlyRunning {
		t.Fatalf("expected immediate running SubagentUpdated on stream-json invoke_subagent start, got %+v", early)
	}

	// 2. assistant 完整入参补全 Role/Prompt，并由 tool_result 返回 conversationId 后仍保持 running。
	sess.handleNDJSONLine([]byte(`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"sj-sub-1","name":"invoke_subagent","input":{"Role":"Code Reviewer","TypeName":"research","Prompt":"Check diffs"}}]}}`))
	sess.handleNDJSONLine([]byte(`{"type":"tool_result","tool_call_id":"sj-sub-1","output":{"conversationId":"conv-sj-42"}}`))
	mid := drainSessionEvents(sess.Events())
	var sawEnrichedTitle bool
	for _, ev := range mid {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:sj-sub-1" {
			if ev.SubagentState != "running" {
				t.Fatalf("stream-json invoke_subagent prematurely transitioned to %q", ev.SubagentState)
			}
			if ev.SubagentTitle == "Code Reviewer" {
				sawEnrichedTitle = true
			}
		}
	}
	if !sawEnrichedTitle {
		t.Fatalf("expected enriched Role on assistant tool_use, got %+v", mid)
	}

	// 3. manage_subagents(Action=kill, ConversationIds=["conv-sj-42"]) 精准取消。
	sess.handleNDJSONLine([]byte(`{"type":"tool_use","tool_call_id":"sj-kill-1","tool_name":"manage_subagents","input":{"Action":"kill","ConversationIds":["conv-sj-42"]}}`))
	sess.handleNDJSONLine([]byte(`{"type":"tool_result","tool_call_id":"sj-kill-1","output":"killed"}`))
	killed := drainSessionEvents(sess.Events())
	var sawKilled bool
	for _, ev := range killed {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:sj-sub-1" && ev.SubagentState == "cancelled" {
			sawKilled = true
		}
	}
	if !sawKilled {
		t.Fatalf("expected manage_subagents kill by conversationId to cancel agy-subagent:sj-sub-1, got %+v", killed)
	}
}
