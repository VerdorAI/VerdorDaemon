package external

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type agyConvergenceHarness struct {
	root     string
	mu       sync.Mutex
	clock    time.Time
	tracker  *agySubagentTracker
	emitted  []contracts.CanonicalEvent
	bridge   *agySubagentTranscriptBridge
	parentID string
}

func newAgyConvergenceHarness(t *testing.T, parentID string) *agyConvergenceHarness {
	t.Helper()
	h := &agyConvergenceHarness{
		root:     t.TempDir(),
		clock:    time.Date(2026, 12, 30, 6, 30, 0, 200_000_000, time.UTC),
		tracker:  &agySubagentTracker{},
		parentID: parentID,
	}
	emitFn := func(ev contracts.CanonicalEvent) {
		h.mu.Lock()
		h.emitted = append(h.emitted, ev)
		h.mu.Unlock()
	}
	// 虚拟时钟 + 长轮询间隔，全程由 DrainAll() 与 advance() 确定性推进，零 time.Sleep 抖动。
	h.bridge = newAgySubagentTranscriptBridge([]string{h.root}, func() string { return h.parentID }, emitFn, time.Hour)
	h.bridge.nowFn = h.now
	t.Cleanup(h.bridge.Close)
	h.bridge.SetQuiesceThresholds(400*time.Millisecond, 1200*time.Millisecond)
	h.bridge.SetStateChangeCallback(func(subID, newState, idleReason string, nowMs int64) {
		h.mu.Lock()
		var evs []contracts.CanonicalEvent
		if newState == "idle" {
			evs = h.tracker.markIdleLocked(subID, idleReason, nowMs)
		} else if newState == "running" {
			evs = h.tracker.markRunningLocked(subID, nowMs)
		}
		h.mu.Unlock()
		for _, ev := range evs {
			emitFn(ev)
		}
	})
	return h
}

func (h *agyConvergenceHarness) now() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.clock
}

func (h *agyConvergenceHarness) startSub(tcID, role, convID string) string {
	nowMs := h.now().UnixMilli()
	h.mu.Lock()
	evs := h.tracker.onToolStartLocked(tcID, "invoke_subagent", "", fmt.Sprintf(`{"Role":%q,"Prompt":"review"}`, role), nowMs)
	entries := h.tracker.entriesForToolLocked(tcID)
	h.emitted = append(h.emitted, evs...)
	h.mu.Unlock()
	h.bridge.RegisterEntries(entries, nowMs)
	h.bridge.BindFromToolOutput(tcID, fmt.Sprintf(`{"conversationId":%q}`, convID))
	return entries[0].SubagentID
}

func (h *agyConvergenceHarness) drainAfter(d time.Duration) {
	h.bridge.DrainAll()
	h.mu.Lock()
	h.clock = h.clock.Add(d)
	h.mu.Unlock()
	h.bridge.DrainAll()
}

func (h *agyConvergenceHarness) latestState(subID string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	state := ""
	for _, ev := range h.emitted {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == subID {
			state = ev.SubagentState
		}
	}
	return state
}

func (h *agyConvergenceHarness) eventsAfter(offset int) []contracts.CanonicalEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]contracts.CanonicalEvent(nil), h.emitted[offset:]...)
}

func (h *agyConvergenceHarness) eventCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.emitted)
}

func TestAgySubagentConvergence_CompletedCommandOutputsNeverBlockIdle(t *testing.T) {
	cases := []struct {
		name        string
		genericLine string
	}{
		{
			name:        "completed_rg_output_with_taskId_and_exit_code_0",
			genericLine: `{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","exit_code":0,"content":"Created At: 2026-12-30T14:27:22+08:00\nCompleted At: 2026-12-30T14:27:24+08:00\nCommand exited with code 0.\n\nCommand output:\n2155: visible={shown && task.taskId === selectedId}"}`,
		},
		{
			name:        "completed_rg_with_background_phrases_and_unicode_case_expansion",
			genericLine: `{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","content":"Prefix İİİİİ\nCommand output:\nTool is running as a background task / running in the background / backgrounded"}`,
		},
		{
			name:        "truncated_completed_command_with_background_task_in_preview",
			genericLine: `{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","exit_code":0,"content":"Created At: 2026-12-30T14:27:22+08:00\nCompleted At: 2026-12-30T14:27:24+08:00\nThe tool's output was truncated due to being too long.\n\nHere is a preview:\nCommand exited with code 0.\n\nCommand output:\nbackground task taskId=abc"}`,
		},
		{
			name:        "completed_json_stdout_with_status_running_and_completed_at",
			genericLine: `{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","content":"Created At: 2026-12-30T14:27:22+08:00\nCompleted At: 2026-12-30T14:27:24+08:00\n{\"status\":\"running\",\"async\":true,\"pid\":42}"}`,
		},
		{
			name:        "done_json_stdout_without_completed_at_or_task_id",
			genericLine: `{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","content":"{\"status\":\"running\",\"worker\":\"healthy\"}"}`,
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newAgyConvergenceHarness(t, "parent-cmd-fp")
			convID := fmt.Sprintf("conv-cmd-fp-%d", i)
			subID := h.startSub(fmt.Sprintf("tc-cmd-fp-%d", i), "Carbon Code Reviewer", convID)
			writeChildTranscriptLines(t, h.root, convID,
				`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"review code"}`,
				`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command","args":{"CommandLine":"rg -n taskId src/"}}]}`,
				tc.genericLine,
				`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"send_message","args":{"Recipient":"parent-cmd-fp","Message":"review done"}}]}`,
				`{"step_index":4,"source":"TOOL","type":"GENERIC","status":"DONE","content":"Message sent to \"parent-cmd-fp\"."}`,
				`{"step_index":5,"source":"MODEL","type":"PLANNER_RESPONSE","content":"已完成对抗性 Code Review，完整报告已回传父代理。"}`,
			)
			h.drainAfter(1300 * time.Millisecond)
			if st := h.latestState(subID); st != "idle" {
				t.Fatalf("case %s: completed run_command must not wedge subagent running, got %q", tc.name, st)
			}
		})
	}
}

func TestAgySubagentConvergence_RealBackgroundDaemonAndMultiBlockSystemMessage(t *testing.T) {
	h := newAgyConvergenceHarness(t, "parent-bg-cmd")

	// 1. 真实后台命令（Task Description 含 Command exited）阻断收敛；父普通跟进不误核销；合并多块 SYSTEM_MESSAGE 批量核销且保留父气泡。
	subBG := h.startSub("tc-real-bg", "Runner", "conv-real-bg")
	writeChildTranscriptLines(t, h.root, "conv-real-bg",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"run builds"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command","args":{"CommandLine":"go test && echo 'Command exited with code 0'"}},{"name":"run_command","args":{"CommandLine":"pnpm build"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Created At: 2026-12-30T14:30:00+08:00\nTool is running as a background task with task id: conv-real-bg/task-2\nTask Description: go test && echo 'Command exited with code 0'"}`,
		`{"step_index":3,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Created At: 2026-12-30T14:30:00+08:00\nTool is running as a background task with task id: conv-real-bg/task-3\nTask Description: pnpm build"}`,
		`{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","content":"双构建已转后台，等待完成。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subBG); st != "running" {
		t.Fatalf("real background run_command must stay running before wake, got %q", st)
	}
	writeChildTranscriptLines(t, h.root, "conv-real-bg",
		`{"step_index":5,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>[Message] sender=parent-bg-cmd content=status?</SYSTEM_MESSAGE>"}`,
		`{"step_index":6,"source":"MODEL","type":"PLANNER_RESPONSE","content":"仍在等待后台构建。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subBG); st != "running" {
		t.Fatalf("parent follow-up must not clear unrelated background tasks, got %q", st)
	}
	offset := h.eventCount()
	writeChildTranscriptLines(t, h.root, "conv-real-bg",
		`{"step_index":7,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>[Message] sender=conv-real-bg/task-2 content=done 2</SYSTEM_MESSAGE>\n<SYSTEM_MESSAGE>[Message] sender=conv-real-bg/task-3 content=done 3</SYSTEM_MESSAGE>\n<SYSTEM_MESSAGE>[Message] sender=parent-bg-cmd content=summarize please</SYSTEM_MESSAGE>"}`,
		`{"step_index":8,"source":"MODEL","type":"PLANNER_RESPONSE","content":"双构建全部通过。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subBG); st != "idle" {
		t.Fatalf("multi-block SYSTEM_MESSAGE should clear all completed tasks and converge idle, got %q", st)
	}
	sawParentMsg := false
	for _, ev := range h.eventsAfter(offset) {
		if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.RecipientSubagentID == subBG && ev.TextDelta == "summarize please" {
			sawParentMsg = true
		}
	}
	if !sawParentMsg {
		t.Fatal("multi-block SYSTEM_MESSAGE swallowed parent follow-up SubagentMessage")
	}

	// 2. IsDaemon=true 常驻命令豁免阻塞。
	subDaemon := h.startSub("tc-daemon", "DevServer", "conv-daemon")
	writeChildTranscriptLines(t, h.root, "conv-daemon",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"start server"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command","args":{"CommandLine":"pnpm dev","IsDaemon":true}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-daemon/task-2"}`,
		`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","content":"常驻服务已启动。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subDaemon); st != "idle" {
		t.Fatalf("IsDaemon=true run_command must not block idle convergence, got %q", st)
	}
}

func TestAgySubagentConvergence_TypedAnonymousTasksReconciliationAndReactivation(t *testing.T) {
	h := newAgyConvergenceHarness(t, "parent-reconcile")

	// 1. 无 task id 的匿名 schedule(TimerCondition="any") 收到父消息提前取消并收敛。
	subAnonCond := h.startSub("tc-anon-cond", "CondTimer", "conv-anon-cond")
	writeChildTranscriptLines(t, h.root, "conv-anon-cond",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"wait"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"schedule","args":{"DurationSeconds":120,"Prompt":"timeout","TimerCondition":"any"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","content":"scheduled"}`,
		`{"step_index":3,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>[Message] sender=parent-reconcile content=wake now</SYSTEM_MESSAGE>"}`,
		`{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","content":"已提前收到消息。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subAnonCond); st != "idle" {
		t.Fatalf("anonymous TimerCondition=any schedule should cancel on parent message, got %q", st)
	}

	// 2. manage_subagents(kill_all) 不误清无关后台命令；manage_task(status, isErr=true) 核销失败任务；sender=system 清零多项挂起。
	subIso := h.startSub("tc-iso", "IsoWorker", "conv-iso")
	writeChildTranscriptLines(t, h.root, "conv-iso",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"work"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"run_command","args":{"CommandLine":"long job"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Command is running in the background"}`,
		`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"manage_subagents","args":{"Action":"kill_all"}}]}`,
		`{"step_index":4,"source":"TOOL","type":"GENERIC","status":"DONE","content":"ok"}`,
		`{"step_index":5,"source":"MODEL","type":"PLANNER_RESPONSE","content":"等待命令完成。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subIso); st != "running" {
		t.Fatalf("manage_subagents(kill_all) must not clear unrelated background command, got %q", st)
	}
	writeChildTranscriptLines(t, h.root, "conv-iso",
		`{"step_index":6,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"manage_task","args":{"Action":"status"}}]}`,
		`{"step_index":7,"source":"TOOL","type":"GENERIC","status":"ERROR","exit_code":1,"content":"{\"status\":\"failed\",\"exitCode\":1}"}`,
		`{"step_index":8,"source":"MODEL","type":"PLANNER_RESPONSE","content":"后台任务已失败结束。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subIso); st != "idle" {
		t.Fatalf("manage_task(status) with isErr=true should reconcile failed background task, got %q", st)
	}

	subStop := h.startSub("tc-stop", "StopWorker", "conv-stop")
	writeChildTranscriptLines(t, h.root, "conv-stop",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"wait two"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"schedule","args":{"CronExpression":"*/2 * * * *","MaxIterations":3,"Prompt":"c1"}},{"name":"swarm","args":{"action":"add","name":"w","n":2,"brief":"work"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-stop/task-2"}`,
		`{"step_index":3,"source":"TOOL","type":"GENERIC","status":"DONE","content":"spawned"}`,
		`{"step_index":4,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>[Message] sender=system content=[Notice] All your subagents and background tasks have been stopped due to server restart.</SYSTEM_MESSAGE>"}`,
		`{"step_index":5,"source":"MODEL","type":"PLANNER_RESPONSE","content":"已停止。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subStop); st != "idle" {
		t.Fatalf("sender=system stop notice should clear all pending tasks, got %q", st)
	}

	// 3. Turn 1 被中止后跨回合 ReactivateByConversationID 必须清空旧周期残留内部异步任务与工具。
	subReused := h.startSub("tc-reused", "ReusedWorker", "conv-reused")
	writeChildTranscriptLines(t, h.root, "conv-reused",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"turn 1"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"schedule","args":{"DurationSeconds":60,"Prompt":"t1"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"RUNNING","content":"Tool is running as a background task with task id: conv-reused/task-2"}`,
	)
	h.bridge.DrainAndDeactivate([]string{subReused})
	h.mu.Lock()
	_ = h.tracker.onTurnSettledLocked(corev1.TurnStatus_TURN_STATUS_ABORTED, h.clock.UnixMilli())
	h.mu.Unlock()
	entry, reactivated := h.bridge.ReactivateByConversationID("conv-reused")
	if !reactivated || entry == nil {
		t.Fatal("expected inactive subagent to reactivate")
	}
	h.mu.Lock()
	h.emitted = append(h.emitted, h.tracker.reactivateEntryLocked(*entry, h.clock.UnixMilli())...)
	h.mu.Unlock()
	writeChildTranscriptLines(t, h.root, "conv-reused",
		`{"step_index":3,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"<SYSTEM_MESSAGE>[Message] sender=parent-reconcile content=round 2</SYSTEM_MESSAGE>"}`,
		`{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","content":"二轮直接完成。"}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subReused); st != "idle" {
		t.Fatalf("reactivated subagent must not carry stale Turn 1 pending tasks, got %q", st)
	}
}

func TestAgySubagentConvergence_ForceDrainPreservesCancelledAndReactivatesAbortTail(t *testing.T) {
	// 场景 A：已停用（killed）槽位二次 DrainAndDeactivate 遇含 model 尾步不得覆写 cancelled。
	hA := newAgyConvergenceHarness(t, "parent-fd-a")
	subKill := hA.startSub("tc-kill", "KilledWorker", "conv-kill")
	writeChildTranscriptLines(t, hA.root, "conv-kill",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"go"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"working"}`,
	)
	hA.bridge.DrainAndDeactivate([]string{subKill})
	hA.mu.Lock()
	hA.emitted = append(hA.emitted, hA.tracker.onToolEndLocked("tc-kill-cmd", "manage_subagents", "", `{"Action":"kill_all"}`, "ok", false, hA.clock.UnixMilli())...)
	hA.mu.Unlock()
	offsetA := hA.eventCount()
	writeChildTranscriptLines(t, hA.root, "conv-kill",
		`{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","model":"gemini-4-carbon-high","content":"late flush"}`,
	)
	hA.bridge.DrainAndDeactivate([]string{subKill})
	if len(hA.eventsAfter(offsetA)) != 0 || hA.latestState(subKill) != "cancelled" {
		t.Fatalf("second DrainAndDeactivate on inactive slot must emit nothing and preserve cancelled, got evs=%+v state=%q", hA.eventsAfter(offsetA), hA.latestState(subKill))
	}

	// 场景 B：IdleWarm 收尾纯文本+新 model 保持 idle；IdleWarm 新增未闭工具+新 model 遇 ABORTED 先发 ToolCallStarted 再发 cancelled。
	hB := newAgyConvergenceHarness(t, "parent-fd-b")
	subBenign := hB.startSub("tc-benign", "Benign", "conv-benign")
	subAbort := hB.startSub("tc-abort", "AbortTail", "conv-abort")
	for _, cid := range []string{"conv-benign", "conv-abort"} {
		writeChildTranscriptLines(t, hB.root, cid,
			`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"go"}`,
			`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","content":"round 1 done"}`,
		)
	}
	hB.drainAfter(1500 * time.Millisecond)
	offsetB := hB.eventCount()
	writeChildTranscriptLines(t, hB.root, "conv-benign",
		`{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","model":"gemini-4-carbon-high","content":"closing"}`,
	)
	writeChildTranscriptLines(t, hB.root, "conv-abort",
		`{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","model":"gemini-4-carbon-high","tool_calls":[{"name":"run_command","args":{"CommandLine":"sleep 9"}}]}`,
	)
	hB.bridge.DrainAndDeactivate([]string{subBenign, subAbort})
	hB.mu.Lock()
	hB.emitted = append(hB.emitted, hB.tracker.onTurnSettledLocked(corev1.TurnStatus_TURN_STATUS_ABORTED, hB.clock.UnixMilli())...)
	hB.mu.Unlock()
	deltaB := hB.eventsAfter(offsetB)
	toolIdx, cancelIdx := -1, -1
	for i, ev := range deltaB {
		if ev.SubagentID == subBenign && ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentState == "running" {
			t.Fatalf("benign IdleWarm forceDrain must not emit running: %+v", deltaB)
		}
		if ev.SubagentID == subAbort && ev.Kind == contracts.CanonicalEventToolCallStarted {
			toolIdx = i
		}
		if ev.SubagentID == subAbort && ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentState == "cancelled" {
			cancelIdx = i
		}
	}
	if toolIdx < 0 || cancelIdx < 0 || cancelIdx < toolIdx {
		t.Fatalf("abort tail must emit cancelled AFTER ToolCallStarted, toolIdx=%d cancelIdx=%d evs=%+v", toolIdx, cancelIdx, deltaB)
	}
}

func TestAgySubagentConvergence_ParentTranscriptFallbackCausalOrder(t *testing.T) {
	parentID := "parent-form-b-causal"
	h := newAgyConvergenceHarness(t, parentID)
	subID := h.startSub("tc-form-b", "FormBWorker", "conv-form-b")
	parentLog := filepath.Join(h.root, parentID, ".system_generated", "logs", "transcript_full.jsonl")
	writeChildTranscriptLines(t, h.root, "conv-form-b",
		`{"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE","content":"work"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","tool_calls":[{"name":"send_message","args":{"Recipient":"`+parentID+`","Message":"r1"}}]}`,
		`{"step_index":2,"source":"TOOL","type":"GENERIC","status":"DONE","content":"Message sent."}`,
	)
	h.drainAfter(1500 * time.Millisecond)
	if st := h.latestState(subID); st != "running" {
		t.Fatalf("Form B without parent notification must remain running, got %q", st)
	}
	staleRFC := h.now().Add(-2 * time.Minute).UTC().Format(time.RFC3339)
	writeTranscriptLines(t, parentLog,
		`{"step_index":1,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"`+staleRFC+`","content":"<SYSTEM_MESSAGE>[Message] sender=conv-form-b content=stale</SYSTEM_MESSAGE>"}`,
		`{"step_index":2,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"<SYSTEM_MESSAGE>[Message] sender=conv-form-b content=no ts</SYSTEM_MESSAGE>"}`,
	)
	h.drainAfter(500 * time.Millisecond)
	if st := h.latestState(subID); st != "running" {
		t.Fatalf("stale or timestamp-less parent SYSTEM_MESSAGE must not converge subagent, got %q", st)
	}
	sameSecRFC := h.now().UTC().Format(time.RFC3339)
	writeTranscriptLines(t, parentLog,
		`{"step_index":5,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"`+sameSecRFC+`","content":"<SYSTEM_MESSAGE>[Message] sender=conv-form-b content=r1</SYSTEM_MESSAGE>"}`,
		`{"step_index":6,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"`+sameSecRFC+`","tool_calls":[{"name":"send_message","args":{"Recipient":"conv-form-b","Message":"round 2"}}]}`,
	)
	h.drainAfter(500 * time.Millisecond)
	if st := h.latestState(subID); st != "running" {
		t.Fatalf("same-second parent send_message after SYSTEM_MESSAGE must clear parentNotifiedAt, got %q", st)
	}
	r2RFC := h.now().UTC().Format(time.RFC3339)
	writeTranscriptLines(t, parentLog,
		`{"step_index":9,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"`+r2RFC+`","content":"<SYSTEM_MESSAGE>[Message] sender=conv-form-b content=r2 done</SYSTEM_MESSAGE>"}`,
	)
	h.drainAfter(450 * time.Millisecond)
	if st := h.latestState(subID); st != "idle" {
		t.Fatalf("Form B should converge idle after real Round 2 parent SYSTEM_MESSAGE, got %q", st)
	}
}
