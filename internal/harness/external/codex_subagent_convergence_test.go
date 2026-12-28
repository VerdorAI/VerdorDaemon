package external

import (
	"encoding/json"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func drainCodexEvents(ch <-chan contracts.CanonicalEvent) []contracts.CanonicalEvent {
	var out []contracts.CanonicalEvent
	for {
		select {
		case ev := <-ch:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func TestBug0195CodexChildTurnLifecycleAndWaitTitlePreservation(t *testing.T) {
	sess := &codexSession{
		threadID:            "thread-parent",
		activeTurnID:        "host-turn-1",
		serverTurnID:        "srv-turn-1",
		emitter:             harness.NewEventEmitter(64),
		toolNames:           make(map[string]string),
		toolStartTimes:      make(map[string]time.Time),
		collabSubagentIDs:   make(map[string]string),
		collabThreadToSubID: make(map[string]string),
		collabSubagentSeen:  make(map[string]struct{}),
	}

	// 1. spawn_agent 创建子代理并建立 thread-child -> codex-thread:thread-child 路由
	sess.handleItemStartedForThreadTurn("thread-parent", "srv-turn-1", codexItemEntry{
		ID:              "item-spawn-1",
		Type:            "collabAgentToolCall",
		Tool:            "spawn_agent",
		Prompt:          "Audit architecture",
		ReceiverThreads: []string{"thread-child"},
	})
	evs := drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].SubagentID != "codex-thread:thread-child" || evs[0].SubagentTitle != "spawn_agent" {
		t.Fatalf("unexpected spawn_agent events: %+v", evs)
	}

	// 2. 后续 wait 控制工具不得用 "wait" 覆写既有子代理标题（应传空由 FillSubagentMetadata 保留原标题）
	sess.handleItemStartedForThreadTurn("thread-parent", "srv-turn-1", codexItemEntry{
		ID:              "item-wait-1",
		Type:            "collabAgentToolCall",
		Tool:            "wait",
		ReceiverThreads: []string{"thread-child"},
	})
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].SubagentTitle != "" {
		t.Fatalf("expected wait control call to keep SubagentTitle empty, got %+v", evs)
	}

	// 3. 子线程 turn/completed 精准将子代理收敛为 idle，且绝不误结父线程 activeTurnID
	childDoneRaw, _ := json.Marshal(codexTurnNotification{
		ThreadID: "thread-child",
		Turn:     codexTurnObject{ID: "child-turn-1", Status: "completed"},
	})
	sess.handleServerNotification("turn/completed", childDoneRaw)
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].Kind != contracts.CanonicalEventSubagentUpdated ||
		evs[0].SubagentID != "codex-thread:thread-child" || evs[0].SubagentState != "idle" {
		t.Fatalf("expected child turn/completed -> SubagentUpdated(idle), got %+v", evs)
	}
	sess.stateMu.Lock()
	stillActive := sess.activeTurnID
	sess.stateMu.Unlock()
	if stillActive != "host-turn-1" {
		t.Fatalf("parent activeTurnID should remain host-turn-1, got %q", stillActive)
	}

	// 4. 子线程再次 turn/started 复燃为 running，随后 failed 收敛为 failed
	childStartRaw, _ := json.Marshal(codexTurnNotification{
		ThreadID: "thread-child",
		Turn:     codexTurnObject{ID: "child-turn-2"},
	})
	sess.handleServerNotification("turn/started", childStartRaw)
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].SubagentState != "running" {
		t.Fatalf("expected child turn/started -> running, got %+v", evs)
	}

	childFailRaw, _ := json.Marshal(codexTurnNotification{
		ThreadID: "thread-child",
		Turn:     codexTurnObject{ID: "child-turn-2", Status: "failed"},
	})
	sess.handleServerNotification("turn/completed", childFailRaw)
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].SubagentState != "failed" {
		t.Fatalf("expected child turn/completed(failed) -> failed, got %+v", evs)
	}
}

func TestBug0195ACPSubagentNullStateAndAsyncMetaSettlement(t *testing.T) {
	// 1. L1 subagent_update(state: null)：运行态转 unknown，终态保留原终态，绝不清成空串 ""
	runningBinding := &acpSubagentBinding{
		ChildSessionID: "sub-1",
		State:          "running",
	}
	nullUpd := &acp.SessionSubagentUpdate{
		SessionId: "sub-1",
		State:     acp.PatchNull[acp.StateUpdate](),
	}
	patchedRunning := applySubagentUpdatePatch(runningBinding, nil, "", nullUpd)
	if patchedRunning.State != "unknown" {
		t.Fatalf("expected running + state:null -> unknown, got %q", patchedRunning.State)
	}
	idleBinding := &acpSubagentBinding{
		ChildSessionID: "sub-1",
		State:          "idle",
		IdleReason:     "completed",
	}
	patchedIdle := applySubagentUpdatePatch(idleBinding, nil, "", nullUpd)
	if patchedIdle.State != "idle" || patchedIdle.IdleReason != "completed" {
		t.Fatalf("expected terminal idle preserved on state:null, got state=%q reason=%q", patchedIdle.State, patchedIdle.IdleReason)
	}

	// 2. L2 异步 meta:<tcID> 虚拟子代理在父回合结算时自动收敛
	sess := &acpSession{
		kind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		events:       make(chan contracts.CanonicalEvent, 32),
		eventsClosed: make(chan struct{}),
		closedCh:     make(chan struct{}),
	}
	turn := &activeTurnState{
		id:       "turn-meta-1",
		cancel:   func() {},
		cancelCh: make(chan struct{}),
		done:     make(chan struct{}),
	}
	sess.activeTurn = turn
	sess.ensureMetaSubagentAnnounced("meta:tc-async", "tc-async", "Async Helper", "", 1000)
	_ = drainCodexEvents(sess.events)

	sess.settleTurnWithOptions(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED, "", nil, nil, false)
	evs := drainCodexEvents(sess.events)
	var settledMeta bool
	for _, ev := range evs {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "meta:tc-async" && ev.SubagentState == "idle" {
			settledMeta = true
		}
	}
	if !settledMeta {
		t.Fatalf("expected async L2 meta subagent settled to idle on parent turn completion, got %+v", evs)
	}
}
