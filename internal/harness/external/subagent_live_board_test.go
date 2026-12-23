package external

import (
	"encoding/json"
	"testing"
	"time"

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
