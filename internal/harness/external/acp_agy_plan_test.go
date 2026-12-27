package external

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
)

func drainACPPlanEvents(ch <-chan contracts.CanonicalEvent) ([]contracts.CanonicalEvent, []contracts.CanonicalEvent) {
	all := drainCanonicalEvents(ch)
	var plans []contracts.CanonicalEvent
	for _, ev := range all {
		if ev.Kind == contracts.CanonicalEventPlanUpdated {
			plans = append(plans, ev)
		}
	}
	return plans, all
}

func TestACPPlanHandshakeCapabilities(t *testing.T) {
	c2aR, c2aW := io.Pipe()
	a2cR, a2cW := io.Pipe()
	defer func() {
		_ = c2aW.Close()
		_ = c2aR.Close()
		_ = a2cW.Close()
		_ = a2cR.Close()
	}()

	agent := &captureInitAgent{}
	agentConn := acp.NewAgentSideConnection(agent, a2cW, c2aR)
	agentConn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

	clientConn := acp.NewClientSideConnection(&acpClientHandler{}, c2aW, a2cR)
	clientConn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

	if _, err := initACPConnection(context.Background(), clientConn, ACPLaunchConfig{}); err != nil {
		t.Fatalf("initACPConnection failed: %v", err)
	}
	agent.mu.Lock()
	planCap := agent.lastInitReq.ClientCapabilities.Plan
	agent.mu.Unlock()
	if planCap == nil {
		t.Fatal("expected ClientCapabilities.Plan to be advertised during ACP initialize")
	}
}

func TestACPPlanNativeUpdatesAndSubagentIsolation(t *testing.T) {
	sess := &acpSession{
		externalSessionID: "main-acp-sess",
		events:            make(chan contracts.CanonicalEvent, 32),
		toolCalls:         make(map[string]*trackedToolCall),
		activeTurn:        &activeTurnState{id: "turn-acp-1"},
		closedCh:          make(chan struct{}),
	}
	sess.ensurePlanTrackers()
	sess.planTracker.BeginTurn("turn-acp-1")
	handler := &acpClientHandler{sess: sess}

	// 1. 原生 u.Plan：发射 CanonicalEventPlanUpdated 且不再发射旧 SystemNotice("plan_update")。
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "main-acp-sess",
		Update: acp.SessionUpdate{
			Plan: &acp.SessionUpdatePlan{
				Entries: []acp.PlanEntry{
					{Content: "分析代码结构", Status: acp.PlanEntryStatusCompleted, Priority: acp.PlanEntryPriorityHigh},
					{Content: "实现 ACP 计划适配", Status: acp.PlanEntryStatusInProgress, Priority: acp.PlanEntryPriorityMedium},
				},
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(Plan) failed: %v", err)
	}
	plans, all := drainACPPlanEvents(sess.events)
	for _, ev := range all {
		if ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "plan_update" {
			t.Fatalf("legacy SystemNotice(plan_update) must not be emitted: %+v", ev)
		}
	}
	if len(plans) != 1 || plans[0].Plan == nil {
		t.Fatalf("expected 1 plan_updated event, got %d", len(plans))
	}
	p0 := plans[0].Plan
	if p0.PlanID != plan.DefaultPlanID || p0.SubagentID != "" || p0.Kind != string(plan.KindChecklist) || p0.TurnID != "turn-acp-1" {
		t.Fatalf("unexpected u.Plan metadata: %+v", p0)
	}
	if len(p0.Entries) != 2 || p0.Entries[0].Status != "completed" || p0.Entries[1].Status != "in_progress" || p0.Entries[0].Priority != "high" {
		t.Fatalf("unexpected u.Plan entries: %+v", p0.Entries)
	}

	// 2. u.PlanUpdate (Items + Markdown) 按 PlanId 分槽隔离，并映射 Markdown.Path -> FilePath。
	mdPath := "/workspace/docs/proposal.md"
	for _, upd := range []acp.SessionUpdate{
		{
			PlanUpdate: &acp.SessionPlanUpdate{
				Plan: acp.PlanUpdateContent{
					Items: &acp.PlanUpdateContentItems{
						PlanId: "sprint-1",
						Entries: []acp.PlanEntry{
							{Content: "补充单元测试", Status: acp.PlanEntryStatusPending, Priority: acp.PlanEntryPriorityLow},
						},
					},
				},
			},
		},
		{
			PlanUpdate: &acp.SessionPlanUpdate{
				Plan: acp.PlanUpdateContent{
					Markdown: &acp.PlanUpdateContentMarkdown{
						PlanId:  "proposal-1",
						Content: "# 设计方案\n\n步骤拆解",
						Path:    &mdPath,
					},
				},
			},
		},
	} {
		if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
			SessionId: "main-acp-sess",
			Update:    upd,
		}); err != nil {
			t.Fatalf("SessionUpdate(PlanUpdate) failed: %v", err)
		}
	}
	plans, _ = drainACPPlanEvents(sess.events)
	if len(plans) != 2 {
		t.Fatalf("expected 2 PlanUpdate events (items + markdown), got %d", len(plans))
	}
	if plans[0].Plan.PlanID != "sprint-1" || plans[0].Plan.Kind != string(plan.KindChecklist) || len(plans[0].Plan.Entries) != 1 {
		t.Fatalf("unexpected items PlanUpdate: %+v", plans[0].Plan)
	}
	if plans[1].Plan.PlanID != "proposal-1" || plans[1].Plan.Kind != string(plan.KindMarkdown) ||
		plans[1].Plan.FilePath != mdPath || plans[1].Plan.MarkdownContent != "# 设计方案\n\n步骤拆解" {
		t.Fatalf("unexpected markdown PlanUpdate: %+v", plans[1].Plan)
	}

	// 3. 外部 L1 子代理发送 u.Plan 严格透传 routedSubID，绝不覆盖主会话 default 槽位。
	childID := acp.SessionId("child-sub-1")
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "main-acp-sess",
		Update: acp.SessionUpdate{
			SubagentUpdate: &acp.SessionSubagentUpdate{
				SessionId: childID,
				Title:     acp.PatchSet("子代理"),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(SubagentUpdate) failed: %v", err)
	}
	_ = drainCanonicalEvents(sess.events)

	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: childID,
		Update: acp.SessionUpdate{
			Plan: &acp.SessionUpdatePlan{
				Entries: []acp.PlanEntry{
					{Content: "子代理调研任务", Status: acp.PlanEntryStatusInProgress},
				},
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(child Plan) failed: %v", err)
	}
	plans, _ = drainACPPlanEvents(sess.events)
	if len(plans) != 1 || plans[0].SubagentID != "child-sub-1" || plans[0].Plan.SubagentID != "child-sub-1" {
		t.Fatalf("expected child-scoped plan event, got %+v", plans)
	}
	mainSnap, ok := sess.planTracker.Snapshot("", plan.DefaultPlanID)
	if !ok || len(mainSnap.Entries) != 2 || mainSnap.Entries[0].Content != "分析代码结构" {
		t.Fatalf("main default plan slot was unexpectedly overwritten by subagent: ok=%v snap=%+v", ok, mainSnap)
	}

	// 4. u.PlanRemoved 精准移除指定槽位并发射 Removed=true。
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "main-acp-sess",
		Update: acp.SessionUpdate{
			PlanRemoved: &acp.SessionUpdatePlanRemoved{PlanId: "sprint-1"},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(PlanRemoved) failed: %v", err)
	}
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: childID,
		Update: acp.SessionUpdate{
			PlanRemoved: &acp.SessionUpdatePlanRemoved{PlanId: ""},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(child PlanRemoved) failed: %v", err)
	}
	plans, _ = drainACPPlanEvents(sess.events)
	if len(plans) != 2 {
		t.Fatalf("expected 2 PlanRemoved events, got %d", len(plans))
	}
	if !plans[0].Plan.Removed || plans[0].Plan.PlanID != "sprint-1" || plans[0].Plan.SubagentID != "" {
		t.Fatalf("unexpected main PlanRemoved event: %+v", plans[0].Plan)
	}
	if !plans[1].Plan.Removed || plans[1].Plan.PlanID != plan.DefaultPlanID || plans[1].Plan.SubagentID != "child-sub-1" {
		t.Fatalf("unexpected child PlanRemoved event: %+v", plans[1].Plan)
	}
}

func TestACPPlanNativeSuppressesToolCallAndClaudeTasksFallback(t *testing.T) {
	sess := &acpSession{
		externalSessionID: "acp-suppress-sess",
		events:            make(chan contracts.CanonicalEvent, 32),
		toolCalls:         make(map[string]*trackedToolCall),
		activeTurn:        &activeTurnState{id: "turn-1"},
		closedCh:          make(chan struct{}),
	}
	pt, _ := sess.ensurePlanTrackers()
	pt.BeginTurn("turn-1")
	handler := &acpClientHandler{sess: sess}

	// 同轮先收到原生 u.Plan，再收到 tool_call(update_steps) 须自动压制防双发。
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-suppress-sess",
		Update: acp.SessionUpdate{
			Plan: &acp.SessionUpdatePlan{
				Entries: []acp.PlanEntry{{Content: "原生协议步骤", Status: acp.PlanEntryStatusInProgress}},
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(Plan) failed: %v", err)
	}
	_ = drainCanonicalEvents(sess.events)

	toolName := "update_steps"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-suppress-sess",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-shadow-1",
				Name:       &toolName,
				Title:      "update_steps",
				RawInput:   json.RawMessage(`{"steps":[{"title":"工具旁路步骤","status":"pending"}]}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(ToolCall shadow) failed: %v", err)
	}
	if plans, _ := drainACPPlanEvents(sess.events); len(plans) != 0 {
		t.Fatalf("expected native u.Plan to suppress same-turn tool_call plan update, got %+v", plans)
	}

	// 新回合重置高水位后，验证非标 ACP 代理透出 TaskCreate -> ToolCallUpdate(taskId 回填) -> TaskUpdate 兜底。
	sess.mu.Lock()
	sess.activeTurn = &activeTurnState{id: "turn-2"}
	sess.mu.Unlock()
	pt.BeginTurn("turn-2")

	createName := "TaskCreate"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-suppress-sess",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-create-1",
				Name:       &createName,
				Title:      "TaskCreate",
				RawInput:   json.RawMessage(`{"subject":"补齐回退同步","activeForm":"正在补齐回退同步"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(TaskCreate) failed: %v", err)
	}
	plans, _ := drainACPPlanEvents(sess.events)
	if len(plans) != 1 || len(plans[0].Plan.Entries) != 1 || plans[0].Plan.Entries[0].ID != "pending:tc-create-1" {
		t.Fatalf("expected optimistic pending TaskCreate entry, got %+v", plans)
	}

	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-suppress-sess",
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "tc-create-1",
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
				RawOutput:  acp.PatchSet(json.RawMessage(`{"task":{"id":"42"}}`)),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(TaskCreate result) failed: %v", err)
	}
	plans, _ = drainACPPlanEvents(sess.events)
	if len(plans) != 1 || plans[0].Plan.Entries[0].ID != "42" {
		t.Fatalf("expected async taskId rebind to 42, got %+v", plans)
	}

	// 验证 SyncPlansState 同时重灌 planTracker 并 Seed claudeTasks，使后续增量 TaskUpdate 保留基线条目。
	sess.SyncPlansState([]*corev1.SessionPlanSnapshot{
		{
			PlanId: plan.DefaultPlanID,
			Kind:   corev1.PlanKind_PLAN_KIND_CHECKLIST,
			Entries: []*corev1.SessionPlanEntry{
				{Id: "10", Content: "保留历史步骤", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_COMPLETED},
				{Id: "11", Content: "待继续步骤", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING},
			},
		},
	})
	updateName := "TaskUpdate"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-suppress-sess",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "tc-upd-11",
				Name:       &updateName,
				Title:      "TaskUpdate",
				RawInput:   json.RawMessage(`{"taskId":"11","status":"in_progress","activeForm":"继续执行步骤11"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(TaskUpdate after SyncPlansState) failed: %v", err)
	}
	plans, _ = drainACPPlanEvents(sess.events)
	if len(plans) != 1 || len(plans[0].Plan.Entries) != 2 {
		t.Fatalf("expected seeded baseline entry preserved alongside TaskUpdate, got %+v", plans)
	}
	if plans[0].Plan.Entries[0].ID != "10" || plans[0].Plan.Entries[1].ID != "11" ||
		plans[0].Plan.Entries[1].Status != "in_progress" || plans[0].Plan.Entries[1].ActiveLabel != "继续执行步骤11" {
		t.Fatalf("unexpected seeded TaskUpdate result: %+v", plans[0].Plan.Entries)
	}
}

func TestAgyStreamPlanFiveStatesPartialJSONAndSync(t *testing.T) {
	sess := &antigravityStreamSession{
		sessionID:     "sess-agy-plan",
		events:        make(chan contracts.CanonicalEvent, 32),
		toolCallNames: make(map[string]string),
		activeTurn:    &activeTurnState{id: "turn-agy-1"},
		closedCh:      make(chan struct{}),
		eventsClosed:  make(chan struct{}),
	}
	sess.ensurePlanTracker().BeginTurn("turn-agy-1")

	feed := func(raw string) {
		t.Helper()
		sess.handleNDJSONLine([]byte(raw))
	}

	// 1. 流式 input_json_delta 半截碎片绝不触发 plan_updated。
	feed(`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tc-p1","name":"update_steps"}}`)
	feed(`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"steps\":[{\"title\":\"半截未闭合"}}`)
	if plans, _ := drainACPPlanEvents(sess.events); len(plans) != 0 {
		t.Fatalf("partial input_json_delta must not emit plan_updated: %+v", plans)
	}

	// 2. 完整 assistant.tool_use 含全部 5 态与多并行 in_progress。
	feed(`{"type":"assistant","message":{"content":[{"type":"tool_use","id":"tc-p1","name":"default_api:update_steps","input":{"explanation":"并行推进前后端","steps":[{"title":"设计协议","status":"done"},{"title":"实现 ACP 适配","status":"in_progress","active_label":"正在适配 ACP"},{"title":"实现 Bamboo 工具","status":"in_progress"},{"title":"跳过旧兼容","status":"skipped"},{"title":"执行压测","status":"failed","blocked_by":["2","3"]},{"title":"整理文档","status":"pending"}]}}]}}`)
	plans, _ := drainACPPlanEvents(sess.events)
	if len(plans) != 1 || plans[0].Plan == nil {
		t.Fatalf("expected 1 plan_updated event from assistant.tool_use, got %d", len(plans))
	}
	got := plans[0].Plan
	if got.TurnID != "turn-agy-1" || got.Explanation != "并行推进前后端" || len(got.Entries) != 6 {
		t.Fatalf("unexpected agy plan snapshot: %+v", got)
	}
	wantStatuses := []string{"completed", "in_progress", "in_progress", "skipped", "failed", "pending"}
	for i, want := range wantStatuses {
		if got.Entries[i].Status != want {
			t.Fatalf("entry[%d] status = %q, want %q", i, got.Entries[i].Status, want)
		}
	}
	if got.Entries[1].ActiveLabel != "正在适配 ACP" || len(got.Entries[4].BlockedBy) != 2 {
		t.Fatalf("unexpected entry metadata: e1=%+v e4=%+v", got.Entries[1], got.Entries[4])
	}

	// 3. M06 显式空数组清空发射 Removed=true。
	feed(`{"type":"tool_use","tool_call_id":"tc-p2","tool_name":"update_steps","input":{"steps":[]}}`)
	plans, _ = drainACPPlanEvents(sess.events)
	if len(plans) != 1 || !plans[0].Plan.Removed {
		t.Fatalf("expected Removed=true on empty update_steps array, got %+v", plans)
	}

	// 4. SyncPlansState 重灌后，相同内容防抖跳过，新内容正常发射。
	sess.SyncPlansState([]*corev1.SessionPlanSnapshot{
		{
			PlanId: plan.DefaultPlanID,
			Kind:   corev1.PlanKind_PLAN_KIND_CHECKLIST,
			Entries: []*corev1.SessionPlanEntry{
				{Id: "1", Content: "恢复步骤", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING},
			},
		},
	})
	feed(`{"type":"tool_use","tool_call_id":"tc-p3","tool_name":"update_steps","input":{"steps":[{"title":"恢复步骤","status":"pending"}]}}`)
	if plans, _ := drainACPPlanEvents(sess.events); len(plans) != 0 {
		t.Fatalf("expected equivalent update_steps after SyncPlansState to be deduped, got %+v", plans)
	}
	feed(`{"type":"tool_use","tool_call_id":"tc-p4","tool_name":"update_steps","input":{"steps":[{"title":"恢复步骤","status":"done"}]}}`)
	plans, _ = drainACPPlanEvents(sess.events)
	if len(plans) != 1 || plans[0].Plan.Entries[0].Status != "completed" {
		t.Fatalf("expected updated plan after SyncPlansState, got %+v", plans)
	}
}
