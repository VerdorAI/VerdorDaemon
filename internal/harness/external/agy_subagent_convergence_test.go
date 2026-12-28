package external

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func writeChildTranscriptLines(t *testing.T, root, convID string, lines ...string) string {
	t.Helper()
	logDir := filepath.Join(root, convID, ".system_generated", "logs")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	path := filepath.Join(logDir, "transcript_full.jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	for _, line := range lines {
		if _, err := f.WriteString(line + "\n"); err != nil {
			_ = f.Close()
			t.Fatalf("WriteString: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return path
}

func TestBug0195AgySubagentFormsAToFAndWarmWatchSelfHeal(t *testing.T) {
	root := t.TempDir()
	var (
		mu       sync.Mutex
		tracker  = &agySubagentTracker{}
		emitted  []contracts.CanonicalEvent
		emitFunc = func(ev contracts.CanonicalEvent) {
			mu.Lock()
			emitted = append(emitted, ev)
			mu.Unlock()
		}
	)

	bridge := newAgySubagentTranscriptBridge(
		[]string{root},
		func() string { return "parent-conv-1" },
		emitFunc,
		20*time.Millisecond,
	)
	defer bridge.Close()
	bridge.SetQuiesceThresholds(35*time.Millisecond, 75*time.Millisecond)
	bridge.SetStateChangeCallback(func(subID, newState, idleReason string, nowMs int64) {
		mu.Lock()
		var evs []contracts.CanonicalEvent
		switch newState {
		case "idle":
			evs = tracker.markIdleLocked(subID, idleReason, nowMs)
		case "running":
			evs = tracker.markRunningLocked(subID, nowMs)
		}
		mu.Unlock()
		for _, ev := range evs {
			emitFunc(ev)
		}
	})

	startSub := func(tcID, role, convID string) string {
		nowMs := time.Now().UnixMilli()
		mu.Lock()
		evs := tracker.onToolStartLocked(tcID, "invoke_subagent", "", fmt.Sprintf(`{"Role":%q,"Prompt":"work"}`, role), nowMs)
		entries := tracker.entriesForToolLocked(tcID)
		mu.Unlock()
		for _, ev := range evs {
			emitFunc(ev)
		}
		bridge.RegisterEntries(entries, nowMs)
		bridge.BindFromToolOutput(tcID, fmt.Sprintf(`{"conversationId":%q}`, convID))
		return entries[0].SubagentID
	}

	latestSubState := func(subID string) (string, int) {
		mu.Lock()
		defer mu.Unlock()
		state := ""
		count := 0
		for _, ev := range emitted {
			if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == subID {
				state = ev.SubagentState
				count++
			}
		}
		return state, count
	}

	// 形态 B（仅 send_message + 父通知快通道）+ 形态 F（IDLE_WARM_WATCH 热复燃）
	subB := startSub("tc-b", "WorkerB", "conv-sub-b")
	writeChildTranscriptLines(t, root, "conv-sub-b",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"initial prompt"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"send_message","args":{"Recipient":"parent-conv-1","Message":"report ready"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","content":"sent"}`,
	)
	bridge.DrainAll()
	bridge.ObserveParentNotificationText(`<SYSTEM_MESSAGE>[Message] sender=conv-sub-b content=report ready</SYSTEM_MESSAGE>`)
	time.Sleep(55 * time.Millisecond)
	bridge.DrainAll()
	if st, _ := latestSubState(subB); st != "idle" {
		t.Fatalf("Form B expected idle via parent notify channel, got %q", st)
	}

	// 形态 F：热观察态下新步骤写入后必须先发 running 再发新正文事件
	mu.Lock()
	beforeLen := len(emitted)
	mu.Unlock()
	writeChildTranscriptLines(t, root, "conv-sub-b",
		`{"step_index":3,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>[Message] sender=parent-conv-1 content=follow up</SYSTEM_MESSAGE>"}`,
		`{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","content":"second answer"}`,
	)
	bridge.DrainAll()
	mu.Lock()
	deltaEvs := append([]contracts.CanonicalEvent(nil), emitted[beforeLen:]...)
	mu.Unlock()
	runningIdx, textIdx := -1, -1
	for i, ev := range deltaEvs {
		if ev.SubagentID == subB && ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentState == "running" && runningIdx < 0 {
			runningIdx = i
		}
		if ev.SubagentID == subB && ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "second answer" && textIdx < 0 {
			textIdx = i
		}
	}
	if runningIdx < 0 || textIdx < 0 || runningIdx > textIdx {
		t.Fatalf("Form F expected running before new step text, runningIdx=%d textIdx=%d", runningIdx, textIdx)
	}

	// 形态 C（无父通知，仅本地尾步纯正文静默收敛）
	subC := startSub("tc-c", "WorkerC", "conv-sub-c")
	writeChildTranscriptLines(t, root, "conv-sub-c",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"initial"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"all checks passed"}`,
	)
	bridge.DrainAll()
	if st, _ := latestSubState(subC); st != "running" {
		t.Fatalf("Form C should still be running before local quiesce, got %q", st)
	}
	time.Sleep(95 * time.Millisecond)
	bridge.DrainAll()
	if st, _ := latestSubState(subC); st != "idle" {
		t.Fatalf("Form C expected idle via local tail quiesce, got %q", st)
	}

	// 形态 D（内部 schedule 非 daemon 必须阻断本地静默收敛，直至内部唤醒后输出最终结果）
	subD := startSub("tc-d", "WorkerD", "conv-sub-d")
	writeChildTranscriptLines(t, root, "conv-sub-d",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"wait timer"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"schedule","args":{"DurationSeconds":10,"Prompt":"wake"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","content":"scheduled"}`,
		`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","content":"waiting for timer"}`,
	)
	bridge.DrainAll()
	time.Sleep(110 * time.Millisecond)
	bridge.DrainAll()
	if st, _ := latestSubState(subD); st != "running" {
		t.Fatalf("Form D must stay running while internal non-daemon schedule is pending, got %q", st)
	}
	writeChildTranscriptLines(t, root, "conv-sub-d",
		`{"step_index":4,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>[Message] sender=conv-sub-d/task-1 content=wake</SYSTEM_MESSAGE>"}`,
		`{"step_index":5,"source":"MODEL","type":"PLANNER_RESPONSE","content":"timer done, final report"}`,
	)
	bridge.DrainAll()
	time.Sleep(95 * time.Millisecond)
	bridge.DrainAll()
	if st, _ := latestSubState(subD); st != "idle" {
		t.Fatalf("Form D expected idle after internal schedule woke and finished, got %q", st)
	}

	// 形态 E（未完同步工具 pendingTools > 0 必须阻断收敛）
	subE := startSub("tc-e", "WorkerE", "conv-sub-e")
	writeChildTranscriptLines(t, root, "conv-sub-e",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"run tool"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"read_file","args":{"Path":"/tmp/x"}}]}`,
	)
	bridge.DrainAll()
	time.Sleep(110 * time.Millisecond)
	bridge.DrainAll()
	if st, _ := latestSubState(subE); st != "running" {
		t.Fatalf("Form E must stay running while sync tool is pending, got %q", st)
	}

	// 父回合结算：已收敛的 subC/subD 不重复发射终态，仅活跃 subE 收敛，且所有 known 槽位停表
	mu.Lock()
	knownIDs := tracker.allKnownIDsLocked()
	mu.Unlock()
	bridge.DrainAndDeactivate(knownIDs)
	mu.Lock()
	settledEvs := tracker.onTurnSettledLocked(corev1.TurnStatus_TURN_STATUS_COMPLETED, time.Now().UnixMilli())
	mu.Unlock()
	for _, ev := range settledEvs {
		if ev.SubagentID == subC || ev.SubagentID == subD {
			t.Fatalf("already-idle subagent %q should not be re-emitted on parent turn settled", ev.SubagentID)
		}
	}
}

func TestBug0195AgyBridgeConcurrentLockOrderNoDeadlock(t *testing.T) {
	root := t.TempDir()
	var (
		sessMu  sync.Mutex
		tracker = &agySubagentTracker{}
	)
	bridge := newAgySubagentTranscriptBridge(
		[]string{root},
		func() string { return "parent-race" },
		func(contracts.CanonicalEvent) {},
		5*time.Millisecond,
	)
	defer bridge.Close()
	bridge.SetQuiesceThresholds(10*time.Millisecond, 15*time.Millisecond)
	bridge.SetStateChangeCallback(func(subID, newState, idleReason string, nowMs int64) {
		sessMu.Lock()
		if newState == "idle" {
			tracker.markIdleLocked(subID, idleReason, nowMs)
		} else {
			tracker.markRunningLocked(subID, nowMs)
		}
		sessMu.Unlock()
	})

	sessMu.Lock()
	tracker.onToolStartLocked("tc-r1", "invoke_subagent", "", `{"Role":"RaceWorker"}`, time.Now().UnixMilli())
	entries := tracker.entriesForToolLocked("tc-r1")
	sessMu.Unlock()
	bridge.RegisterEntries(entries, time.Now().UnixMilli())
	writeChildTranscriptLines(t, root, "conv-race-1",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"go"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"done"}`,
	)
	bridge.BindFromToolOutput("tc-r1", `{"conversationId":"conv-race-1"}`)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				bridge.ObserveParentNotificationText(`<SYSTEM_MESSAGE>[Message] sender=conv-race-1 content=ok</SYSTEM_MESSAGE>`)
				bridge.DrainAll()
				if entry, ok := bridge.ReactivateByConversationID("conv-race-1"); ok && entry != nil {
					sessMu.Lock()
					tracker.reactivateEntryLocked(*entry, time.Now().UnixMilli())
					sessMu.Unlock()
				}
			}
		}(i)
	}
	wg.Wait()
}
