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

	// 1. 真实协议：spawn_agent item/started 无 ReceiverThreads -> 使用 codex-collab:item-spawn-1
	sess.handleItemStartedForThreadTurn("thread-parent", "srv-turn-1", codexItemEntry{
		ID:     "item-spawn-1",
		Type:   "collabAgentToolCall",
		Tool:   "spawn_agent",
		Prompt: "Audit architecture",
	})
	// item/completed 补回 ReceiverThreads=["thread-child"] 且保持 running，绑定到原 codex-collab:item-spawn-1
	sess.handleItemCompletedForThreadTurn("thread-parent", "srv-turn-1", codexItemEntry{
		ID:              "item-spawn-1",
		Type:            "collabAgentToolCall",
		Tool:            "spawn_agent",
		Status:          "completed",
		ReceiverThreads: []string{"thread-child"},
		AgentsStates:    map[string]codexCollabSt{"thread-child": {Status: "running"}},
	})
	evs := drainCodexEvents(sess.Events())
	if len(evs) != 2 || evs[0].SubagentID != "codex-collab:item-spawn-1" || evs[1].SubagentID != "codex-collab:item-spawn-1" {
		t.Fatalf("expected spawn_agent to keep stable codex-collab ID, got %+v", evs)
	}

	// 2. 后续 wait 控制调用 item/started 绝不新建第二张卡、不覆写标题、不发假 running
	sess.handleItemStartedForThreadTurn("thread-parent", "srv-turn-1", codexItemEntry{
		ID:              "item-wait-1",
		Type:            "collabAgentToolCall",
		Tool:            "wait",
		ReceiverThreads: []string{"thread-child"},
	})
	if evs = drainCodexEvents(sess.Events()); len(evs) != 0 {
		t.Fatalf("wait item/started must not emit duplicate card or fake running, got %+v", evs)
	}

	// 3. send_input 复燃沿用既有 codex-collab:item-spawn-1 且留空标题保护原标题
	sess.handleItemStartedForThreadTurn("thread-parent", "srv-turn-1", codexItemEntry{
		ID:              "item-send-1",
		Type:            "collabAgentToolCall",
		Tool:            "send_input",
		ReceiverThreads: []string{"thread-child"},
	})
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].SubagentID != "codex-collab:item-spawn-1" || evs[0].SubagentTitle != "" {
		t.Fatalf("expected send_input to reuse codex-collab ID with blank title, got %+v", evs)
	}

	// 4. 子线程 turn/completed 精准收敛原 codex-collab:item-spawn-1 为 idle，且不误结父 activeTurnID
	childDoneRaw, _ := json.Marshal(codexTurnNotification{
		ThreadID: "thread-child",
		Turn:     codexTurnObject{ID: "child-turn-1", Status: "completed"},
	})
	sess.handleServerNotification("turn/completed", childDoneRaw)
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].Kind != contracts.CanonicalEventSubagentUpdated ||
		evs[0].SubagentID != "codex-collab:item-spawn-1" || evs[0].SubagentState != "idle" {
		t.Fatalf("expected child turn/completed -> SubagentUpdated(idle) on original ID, got %+v", evs)
	}
	sess.stateMu.Lock()
	stillActive := sess.activeTurnID
	sess.stateMu.Unlock()
	if stillActive != "host-turn-1" {
		t.Fatalf("parent activeTurnID should remain host-turn-1, got %q", stillActive)
	}

	// 5. 子线程再次 turn/started 复燃为 running，随后 failed 收敛为 failed
	childStartRaw, _ := json.Marshal(codexTurnNotification{
		ThreadID: "thread-child",
		Turn:     codexTurnObject{ID: "child-turn-2"},
	})
	sess.handleServerNotification("turn/started", childStartRaw)
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].SubagentID != "codex-collab:item-spawn-1" || evs[0].SubagentState != "running" {
		t.Fatalf("expected child turn/started -> running, got %+v", evs)
	}

	childFailRaw, _ := json.Marshal(codexTurnNotification{
		ThreadID: "thread-child",
		Turn:     codexTurnObject{ID: "child-turn-2", Status: "failed"},
	})
	sess.handleServerNotification("turn/completed", childFailRaw)
	evs = drainCodexEvents(sess.Events())
	if len(evs) != 1 || evs[0].SubagentID != "codex-collab:item-spawn-1" || evs[0].SubagentState != "failed" {
		t.Fatalf("expected child turn/completed(failed) -> failed, got %+v", evs)
	}
}

func TestBug0195ACPSubagentNullStateDismissUnknownAndCloseNoDeadlock(t *testing.T) {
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

	// 2. 启发式子代理交接废弃发射 unknown（避免反杀刚接管的 L1 running 卡）
	tracker := &agySubagentTracker{}
	_ = tracker.onToolStartLocked("tc-handoff", "invoke_subagent", "", `{"Role":"Scout","Prompt":"scan"}`, 1000)
	dismissEvs := tracker.dismissForParentToolCallLocked("tc-handoff", 1001)
	if len(dismissEvs) != 1 || dismissEvs[0].SubagentState != "unknown" || dismissEvs[0].SubagentIdleReason != "superseded" {
		t.Fatalf("expected superseded dismiss state=unknown, got %+v", dismissEvs)
	}

	// 3. L2 异步 meta:<tcID> 虚拟子代理在父回合结算时自动收敛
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

	// 4. P0-3：s.events 满载阻塞 emit 时，Close() 必须先关闭 closedCh 脱困，绝不与 bridge.Close 死锁
	fullSess := &acpSession{
		kind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		events:       make(chan contracts.CanonicalEvent, 1),
		eventsClosed: make(chan struct{}),
		closedCh:     make(chan struct{}),
	}
	fullSess.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "fill"}
	emitDone := make(chan struct{})
	go func() {
		fullSess.emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TextDelta: "blocked"})
		close(emitDone)
	}()
	time.Sleep(20 * time.Millisecond)
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- fullSess.Close(context.Background())
	}()
	select {
	case <-emitDone:
	case <-time.After(1 * time.Second):
		t.Fatal("blocked emit did not unblock on Close() via closedCh")
	}
	select {
	case <-closeDone:
	case <-time.After(1 * time.Second):
		t.Fatal("Close() deadlocked when events channel was full")
	}
}
