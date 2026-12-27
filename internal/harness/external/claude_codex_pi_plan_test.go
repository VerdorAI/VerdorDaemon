package external

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
)

func extractPlanSnapshots(events []contracts.CanonicalEvent) []*contracts.PlanSnapshot {
	var out []*contracts.PlanSnapshot
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventPlanUpdated && ev.Plan != nil {
			out = append(out, ev.Plan)
		}
	}
	return out
}

func TestClaudePlan_TodoWriteAndIncrementalTaskLifecycle(t *testing.T) {
	sess := newClaudeSession(nil, claudeLaunchConfig{
		SessionID:     "sess-claude-plan-1",
		WorkspaceRoot: t.TempDir(),
	})
	defer func() { _ = sess.Close(context.Background()) }()
	sess.emitter.BeginTurn("turn-1")
	sess.planTracker.BeginTurn("turn-1")

	// 1. 流式 input_json_delta 半截 JSON 绝不可触发步骤更新。
	sess.handleInboundLine([]byte(`{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu-todo-1","name":"TodoWrite"}}}`))
	sess.handleInboundLine([]byte(`{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"todos\":[{\"content\":\"half"}}}`))
	if got := extractPlanSnapshots(drainSessionEvents(sess.Events())); len(got) != 0 {
		t.Fatalf("partial input_json_delta must not emit plan events, got %d", len(got))
	}

	// 2. 完整 TodoWrite 全量替换。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m1","role":"assistant","content":[{"type":"tool_use","id":"tu-todo-1","name":"TodoWrite","input":{"todos":[{"id":"t1","content":"Inspect driver","activeForm":"Inspecting driver","status":"in_progress","priority":"high"},{"id":"t2","content":"Run tests","status":"pending"}]}}]}}`))
	plans := extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || len(plans[0].Entries) != 2 || plans[0].Entries[0].Status != "in_progress" || plans[0].Entries[0].ActiveLabel != "Inspecting driver" {
		t.Fatalf("unexpected TodoWrite plan events: %+v", plans)
	}

	// 3. system/task_started / task_progress / task_notification 绝不可污染步骤清单。
	sess.handleInboundLine([]byte(`{"type":"system","subtype":"task_started","task_id":"bg-1","task_type":"local_bash","description":"build"}`))
	sess.handleInboundLine([]byte(`{"type":"system","subtype":"task_progress","task_id":"bg-1","summary":"50% done"}`))
	sess.handleInboundLine([]byte(`{"type":"system","subtype":"task_notification","task_id":"bg-1","task_type":"local_bash","status":"completed","summary":"done"}`))
	if got := extractPlanSnapshots(drainSessionEvents(sess.Events())); len(got) != 0 {
		t.Fatalf("system/task_* telemetry must never emit plan events, got %+v", got)
	}

	// 4. TaskCreate 乐观建项 -> tool_use_result.task.id 原子回填 -> TaskUpdate & deleted。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m2","role":"assistant","content":[{"type":"tool_use","id":"tu-tc-1","name":"TaskCreate","input":{"subject":"Implement adapter","activeForm":"Implementing adapter"}}]}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || len(plans[0].Entries) != 3 || plans[0].Entries[2].ID != "pending:tu-tc-1" {
		t.Fatalf("expected optimistic pending:tu-tc-1 entry, got %+v", plans)
	}
	sess.handleInboundLine([]byte(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-tc-1","content":"Created task"}]},"tool_use_result":{"task":{"id":"42","subject":"Implement adapter"}}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || plans[0].Entries[2].ID != "42" {
		t.Fatalf("expected rebound task id 42, got %+v", plans)
	}

	// 5. TaskCreate 遇到 is_error=true 时自动回滚乐观条目。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m3","role":"assistant","content":[{"type":"tool_use","id":"tu-tc-err","name":"TaskCreate","input":{"subject":"Broken task"}}]}}`))
	_ = drainSessionEvents(sess.Events())
	sess.handleInboundLine([]byte(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-tc-err","content":"disk error","is_error":true}]}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || len(plans[0].Entries) != 3 {
		t.Fatalf("expected is_error rollback back to 3 entries, got %+v", plans)
	}

	// 6. TaskUpdate 原地更新与 deleted 逻辑删除，随后 TaskList 全量对账。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m4","role":"assistant","content":[{"type":"tool_use","id":"tu-tu-1","name":"TaskUpdate","input":{"taskId":"42","status":"completed","addBlockedBy":["t1"]}},{"type":"tool_use","id":"tu-tu-2","name":"TaskUpdate","input":{"taskId":"t2","status":"deleted"}}]}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 2 {
		t.Fatalf("expected 2 updates for TaskUpdate + deleted, got %d", len(plans))
	}
	last := plans[len(plans)-1]
	if len(last.Entries) != 2 || last.Entries[1].ID != "42" || last.Entries[1].Status != "completed" {
		t.Fatalf("unexpected entries after TaskUpdate + deleted: %+v", last.Entries)
	}

	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m5","role":"assistant","content":[{"type":"tool_use","id":"tu-tl-1","name":"TaskList","input":{}}]}}`))
	sess.handleInboundLine([]byte(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-tl-1","content":"ok"}]},"tool_use_result":{"tasks":[{"id":"42","subject":"Implement adapter","status":"completed"},{"id":"99","subject":"Verify build","status":"in_progress"}]}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || len(plans[0].Entries) != 2 || plans[0].Entries[1].ID != "99" || plans[0].Entries[1].Status != "in_progress" {
		t.Fatalf("expected TaskList reconciliation, got %+v", plans)
	}
}

func TestClaudePlan_SyncPlansStateSeedsResumeBaseline(t *testing.T) {
	sess := newClaudeSession(nil, claudeLaunchConfig{
		SessionID:     "sess-claude-seed",
		WorkspaceRoot: t.TempDir(),
	})
	defer func() { _ = sess.Close(context.Background()) }()

	// 模拟休眠唤醒或原位回退后通过 PlanSyncableSession 重灌持久化计划。
	sess.SyncPlansState([]*corev1.SessionPlanSnapshot{
		{
			PlanId: plan.DefaultPlanID,
			Kind:   corev1.PlanKind_PLAN_KIND_CHECKLIST,
			Entries: []*corev1.SessionPlanEntry{
				{Id: "1", Content: "Step One", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_COMPLETED},
				{Id: "2", Content: "Step Two", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING},
			},
		},
	})
	sess.emitter.BeginTurn("turn-resume")
	sess.planTracker.BeginTurn("turn-resume")

	// 直接收到增量 TaskUpdate(taskId="2") 时必须保留基线任务 "1"，不得覆盖丢失。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m-res","role":"assistant","content":[{"type":"tool_use","id":"tu-res-1","name":"TaskUpdate","input":{"taskId":"2","status":"in_progress","activeForm":"Working on Step Two"}}]}}`))
	plans := extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || len(plans[0].Entries) != 2 {
		t.Fatalf("expected seeded baseline preserved with 2 entries, got %+v", plans)
	}
	if plans[0].Entries[0].ID != "1" || plans[0].Entries[0].Status != "completed" ||
		plans[0].Entries[1].ID != "2" || plans[0].Entries[1].Status != "in_progress" ||
		plans[0].Entries[1].ActiveLabel != "Working on Step Two" {
		t.Fatalf("unexpected resumed entries: %+v", plans[0].Entries)
	}
}

func TestCodexPlan_TurnPlanUpdatedAndMarkdownIsolation(t *testing.T) {
	sess := newCodexSession(codexSessionConfig{
		SessionID:    "sess-codex-plan",
		EffectiveCWD: t.TempDir(),
		ThreadID:     "thread-1",
	})
	defer func() { _ = sess.Close(context.Background()) }()
	sess.stateMu.Lock()
	sess.activeTurnID = "host-turn-1"
	sess.serverTurnToHost["srv-turn-1"] = "host-turn-1"
	sess.stateMu.Unlock()
	sess.emitter.BeginTurn("host-turn-1")
	sess.planTracker.BeginTurn("host-turn-1")

	// 1. 原生 turn/plan/updated（camelCase inProgress + explanation）。
	sess.handleServerNotification("turn/plan/updated", []byte(`{"threadId":"thread-1","turnId":"srv-turn-1","explanation":"Starting migration","plan":[{"step":"Audit protocol","status":"completed"},{"step":"Wire handlers","status":"inProgress"}]}`))
	plans := extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 {
		t.Fatalf("expected 1 plan event from turn/plan/updated, got %d", len(plans))
	}
	if plans[0].PlanID != plan.DefaultPlanID || plans[0].Kind != string(plan.KindChecklist) ||
		plans[0].TurnID != "host-turn-1" || plans[0].Explanation != "Starting migration" ||
		len(plans[0].Entries) != 2 || plans[0].Entries[1].Status != "in_progress" {
		t.Fatalf("unexpected codex turn/plan/updated snapshot: %+v", plans[0])
	}

	// 2. 同轮低优先级 dynamicToolCall(update_plan) 必须被原生 turn/plan/updated 压制。
	sess.handleServerNotification("item/started", []byte(`{"threadId":"thread-1","turnId":"srv-turn-1","item":{"id":"dyn-1","type":"dynamicToolCall","tool":"update_plan","arguments":{"plan":[{"step":"Shadow step","status":"pending"}]}}}`))
	if got := extractPlanSnapshots(drainSessionEvents(sess.Events())); len(got) != 0 {
		t.Fatalf("dynamicToolCall(update_plan) must be suppressed after native turn/plan/updated, got %+v", got)
	}

	// 3. item/plan/delta 与 item/completed(type="plan") 严格隔离到 proposed:<id> KindMarkdown，不覆盖 default。
	sess.handleServerNotification("item/plan/delta", []byte(`{"threadId":"thread-1","turnId":"srv-turn-1","itemId":"plan-item-7","delta":"# Proposed\n"}`))
	sess.handleServerNotification("item/plan/delta", []byte(`{"threadId":"thread-1","turnId":"srv-turn-1","itemId":"plan-item-7","delta":"1. Keep checklist isolated"}`))
	sess.handleServerNotification("item/completed", []byte(`{"threadId":"thread-1","turnId":"srv-turn-1","item":{"id":"plan-item-7","type":"plan","title":"Architecture Proposal","text":"# Final Proposal\nAll details here"}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 3 {
		t.Fatalf("expected 3 markdown plan updates (2 deltas + 1 completed), got %d", len(plans))
	}
	finalMD := plans[2]
	if finalMD.PlanID != "proposed:plan-item-7" || finalMD.Kind != string(plan.KindMarkdown) ||
		finalMD.Title != "Architecture Proposal" || !strings.Contains(finalMD.MarkdownContent, "Final Proposal") {
		t.Fatalf("unexpected codex markdown plan snapshot: %+v", finalMD)
	}
	if defSnap, ok := sess.planTracker.Snapshot("", plan.DefaultPlanID); !ok || len(defSnap.Entries) != 2 {
		t.Fatalf("default checklist must stay intact alongside markdown plan, got ok=%v snap=%+v", ok, defSnap)
	}

	// 4. 空 plan 数组触发 M06 显式清空 default，但保留 proposed markdown。
	sess.handleServerNotification("turn/plan/updated", []byte(`{"threadId":"thread-1","turnId":"srv-turn-1","plan":[]}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || !plans[0].Removed || plans[0].PlanID != plan.DefaultPlanID {
		t.Fatalf("expected removed default plan on empty array, got %+v", plans)
	}
	if _, ok := sess.planTracker.Snapshot("", "proposed:plan-item-7"); !ok {
		t.Fatal("clearing default checklist must not drop proposed markdown slot")
	}

	// 5. 新回合无原生通知时，dynamicToolCall(update_plan) 兜底生效，SyncPlansState 重灌正常。
	sess.planTracker.BeginTurn("host-turn-2")
	sess.handleServerNotification("item/started", []byte(`{"threadId":"thread-1","turnId":"srv-turn-2","item":{"id":"dyn-2","type":"dynamicToolCall","tool":"update_plan","arguments":{"plan":[{"step":"Fallback step","status":"in_progress"}]}}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.Events()))
	if len(plans) != 1 || len(plans[0].Entries) != 1 || plans[0].Entries[0].Content != "Fallback step" {
		t.Fatalf("expected dynamicToolCall fallback plan, got %+v", plans)
	}
	sess.SyncPlansState(nil)
	if len(sess.planTracker.Snapshots()) != 0 {
		t.Fatalf("expected SyncPlansState(nil) to clear tracker")
	}
}

func TestPiBridge_UpdateStepsInjectionAndModeOrder(t *testing.T) {
	src := string(verdorBridgeMJS)

	// 1. update_steps 必须列入 READ_ONLY_BUILTIN_TOOLS（保证四档模式免审批）。
	roIdx := strings.Index(src, "const READ_ONLY_BUILTIN_TOOLS = new Set([")
	if roIdx < 0 {
		t.Fatal("READ_ONLY_BUILTIN_TOOLS declaration not found in verdor_bridge.mjs")
	}
	roEnd := strings.Index(src[roIdx:], "]);")
	if roEnd < 0 || !strings.Contains(src[roIdx:roIdx+roEnd], `"update_steps"`) {
		t.Fatal(`expected "update_steps" inside READ_ONLY_BUILTIN_TOOLS`)
	}

	// 2. session_start 内必须先执行冲突正则检查与 registerTool("update_steps")，再调用 applyModeTools()。
	ssIdx := strings.Index(src, `pi.on("session_start"`)
	if ssIdx < 0 {
		t.Fatal("session_start listener not found in verdor_bridge.mjs")
	}
	ssBody := src[ssIdx:]
	getAllIdx := strings.Index(ssBody, "pi.getAllTools()")
	regIdx := strings.Index(ssBody, "pi.registerTool(")
	applyIdx := strings.Index(ssBody, `if (currentMode === "plan")`)
	if getAllIdx < 0 || regIdx < 0 || applyIdx < 0 {
		t.Fatalf("missing required calls in session_start: getAll=%d reg=%d apply=%d", getAllIdx, regIdx, applyIdx)
	}
	if !strings.Contains(ssBody[applyIdx:], "applyModeTools()") {
		t.Fatal("expected applyModeTools() inside if (currentMode === \"plan\") block")
	}
	if !(getAllIdx < regIdx && regIdx < applyIdx) {
		t.Fatalf("session_start order violation: expected getAllTools (%d) < registerTool (%d) < plan applyModeTools (%d)", getAllIdx, regIdx, applyIdx)
	}

	// 3. 校验冲突正则、verdor-plan-update 状态槽、verdor_plan 锚点与 5 态枚举声明。
	for _, needle := range []string{
		`/^(todo|todos|update_steps|update_plan|todowrite|todo_write|write_todos|taskcreate|task_create)$/i`,
		`setStatus("verdor-plan-update"`,
		`pi.appendEntry("verdor_plan"`,
		`"pending", "in_progress", "done", "skipped", "failed"`,
	} {
		if !strings.Contains(src, needle) {
			t.Fatalf("expected verdor_bridge.mjs to contain %s", needle)
		}
	}
}

func TestPiPlan_BridgeStatusThirdPartyTodoAndWidgets(t *testing.T) {
	sess := &piSession{
		events:              make(chan contracts.CanonicalEvent, 128),
		stopEmitCh:          make(chan struct{}),
		doneCh:              make(chan struct{}),
		cmdWaitDone:         make(chan struct{}),
		toolStartTimes:      make(map[string]time.Time),
		toolPartialOutput:   make(map[string]string),
		streamTextByIdx:     make(map[int]string),
		streamThinkingByIdx: make(map[int]string),
		activeTurnID:        "pi-turn-1",
	}

	// 1. verdor-plan-update 状态槽（SourceBridgeExtension=30）处理 5 态并压制后续低优先级工具重复发射。
	sess.handleStdoutLine([]byte(`{"type":"extension_ui_request","id":"ui-p1","method":"setStatus","statusKey":"verdor-plan-update","statusText":"{\"steps\":[{\"title\":\"Parse input\",\"status\":\"done\"},{\"title\":\"Apply patch\",\"status\":\"in_progress\"},{\"title\":\"Optional lint\",\"status\":\"skipped\"},{\"title\":\"Deploy\",\"status\":\"failed\"}]}"}`))
	plans := extractPlanSnapshots(drainSessionEvents(sess.events))
	if len(plans) != 1 || len(plans[0].Entries) != 4 ||
		plans[0].Entries[0].Status != "completed" ||
		plans[0].Entries[1].Status != "in_progress" ||
		plans[0].Entries[2].Status != "skipped" ||
		plans[0].Entries[3].Status != "failed" {
		t.Fatalf("unexpected verdor-plan-update snapshot: %+v", plans)
	}
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_start","toolCallId":"tc-low","toolName":"update_steps","args":{"steps":[{"title":"Stale","status":"pending"}]}}`))
	if got := extractPlanSnapshots(drainSessionEvents(sess.events)); len(got) != 0 {
		t.Fatalf("tool_execution_start(SourceToolStructured) must be suppressed after SourceBridgeExtension, got %+v", got)
	}

	// 2. 新回合验证第三方 todo.ts result.details.todos 权威快照提取。
	tracker, _ := sess.ensurePlanTrackers()
	tracker.BeginTurn("pi-turn-2")
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_start","toolCallId":"tc-todo","toolName":"todo","args":{"action":"add","text":"Write docs"}}`))
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_end","toolCallId":"tc-todo","toolName":"todo","isError":false,"result":{"content":[{"type":"text","text":"Added #1"}],"details":{"todos":[{"id":1,"text":"Write docs","done":false},{"id":2,"text":"Ship PR","done":true}]}}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.events))
	if len(plans) != 1 || len(plans[0].Entries) != 2 || plans[0].Entries[0].Status != "pending" || plans[0].Entries[1].Status != "completed" {
		t.Fatalf("unexpected todo.ts details.todos plan: %+v", plans)
	}

	// 3. setWidget：ANSI 剥离复选框解析、普通 Widget 安全忽略与空行触发移除。
	sess.handleStdoutLine([]byte(`{"type":"extension_ui_request","id":"ui-w1","method":"setWidget","widgetKey":"plan-todos","widgetLines":["\u001b[32m☑ Step A\u001b[0m","\u001b[33m[>] Step B\u001b[0m","☐ Step C"],"widgetPlacement":"aboveEditor"}`))
	sess.handleStdoutLine([]byte(`{"type":"extension_ui_request","id":"ui-w-misc","method":"setWidget","widgetKey":"status-clock","widgetLines":["CPU 12%","Mem 4GB"]}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.events))
	if len(plans) != 1 || plans[0].PlanID != "widget:plan-todos" || len(plans[0].Entries) != 3 ||
		plans[0].Entries[0].Content != "Step A" || plans[0].Entries[0].Status != "completed" ||
		plans[0].Entries[1].Content != "Step B" || plans[0].Entries[1].Status != "in_progress" ||
		plans[0].Entries[2].Content != "Step C" || plans[0].Entries[2].Status != "pending" {
		t.Fatalf("unexpected setWidget plan events: %+v", plans)
	}

	// 清空 plan-todos widget（空行数组）与清空未登记普通 widget（不发射事件）。
	sess.handleStdoutLine([]byte(`{"type":"extension_ui_request","id":"ui-w-clr1","method":"setWidget","widgetKey":"plan-todos","widgetLines":[]}`))
	sess.handleStdoutLine([]byte(`{"type":"extension_ui_request","id":"ui-w-clr2","method":"setWidget","widgetKey":"status-clock"}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.events))
	if len(plans) != 1 || !plans[0].Removed || plans[0].PlanID != "widget:plan-todos" {
		t.Fatalf("expected single removal event for widget:plan-todos, got %+v", plans)
	}

	// 4. SyncPlansState 预热后直接消费 pi-tasks 增量 TaskUpdate。
	sess.SyncPlansState([]*corev1.SessionPlanSnapshot{
		{
			PlanId: plan.DefaultPlanID,
			Kind:   corev1.PlanKind_PLAN_KIND_CHECKLIST,
			Entries: []*corev1.SessionPlanEntry{
				{Id: "10", Content: "Seeded Pi Task", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING},
			},
		},
	})
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_start","toolCallId":"tc-pt-1","toolName":"TaskUpdate","args":{"taskId":"10","status":"completed"}}`))
	plans = extractPlanSnapshots(drainSessionEvents(sess.events))
	if len(plans) != 1 || len(plans[0].Entries) != 1 || plans[0].Entries[0].ID != "10" || plans[0].Entries[0].Status != "completed" {
		t.Fatalf("expected pi-tasks SyncPlansState seeded TaskUpdate, got %+v", plans)
	}
}
