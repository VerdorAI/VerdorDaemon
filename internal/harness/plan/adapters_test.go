package plan_test

import (
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/harness/plan"
)

func TestClaudeTaskTrackerLifecycle(t *testing.T) {
	ct := plan.NewClaudeTaskTracker()

	// 未识别工具（含 TaskGet 与普通工具）返回 recognized=false。
	if _, changed, recognized := ct.HandleToolStart("", "tc-0", "TaskGet", []byte(`{"taskId":"1"}`)); changed || recognized {
		t.Fatalf("TaskGet should not be recognized: changed=%v recognized=%v", changed, recognized)
	}
	if _, changed, recognized := ct.HandleToolStart("", "tc-0b", "Bash", []byte(`{"command":"ls"}`)); changed || recognized {
		t.Fatalf("Bash should not be recognized: changed=%v recognized=%v", changed, recognized)
	}

	// 1. Seed 休眠唤醒预热后直接 TaskUpdate，不丢失已有基线任务。
	ct.Seed("", []plan.Entry{
		{ID: "1", Content: "Seeded step 1", Status: plan.StatusCompleted},
		{ID: "2", Content: "Seeded step 2", Status: plan.StatusPending},
	})
	entries, changed, recognized := ct.HandleToolStart("", "tc-upd1", "TaskUpdate", []byte(`{
		"taskId": "2",
		"status": "in_progress",
		"activeForm": "Running seeded step 2",
		"addBlockedBy": ["1"],
		"owner": "worker-a"
	}`))
	if !recognized || !changed || len(entries) != 2 {
		t.Fatalf("TaskUpdate after Seed failed: rec=%v ch=%v entries=%+v", recognized, changed, entries)
	}
	if entries[0].Content != "Seeded step 1" || entries[1].Status != plan.StatusInProgress ||
		entries[1].ActiveLabel != "Running seeded step 2" || !slices.Equal(entries[1].BlockedBy, []string{"1"}) || entries[1].Owner != "worker-a" {
		t.Fatalf("unexpected patched entry: %+v", entries)
	}

	// 2. 半截 JSON 静默忽略且不破坏已有状态。
	if _, ch, rec := ct.HandleToolStart("", "tc-bad", "TaskCreate", []byte(`{"subject":"broken`)); !rec || ch {
		t.Fatalf("partial JSON should be recognized and ignored: rec=%v ch=%v", rec, ch)
	}

	// 3. TaskCreate 乐观建项 -> tool_use_result.task.id 异步回填。
	entries, changed, recognized = ct.HandleToolStart("", "tc-c1", "TaskCreate", []byte(`{
		"subject": "Write integration test",
		"description": "Cover rollback path",
		"activeForm": "Writing integration test"
	}`))
	if !recognized || !changed || len(entries) != 3 || entries[2].ID != "pending:tc-c1" {
		t.Fatalf("optimistic TaskCreate failed: rec=%v ch=%v entries=%+v", recognized, changed, entries)
	}
	entries, changed, recognized = ct.HandleToolResult("", "tc-c1", "TaskCreate", []byte(`{"task":{"id":"3"}}`), "Task #3 created", false)
	if !recognized || !changed || len(entries) != 3 || entries[2].ID != "3" || entries[2].Content != "Write integration test" {
		t.Fatalf("async ID rebind failed: rec=%v ch=%v entries=%+v", recognized, changed, entries)
	}

	// 4. TaskCreate 乐观建项后发生 is_error=true 自动回滚。
	entries, changed, _ = ct.HandleToolStart("", "tc-c2", "TaskCreate", []byte(`{"subject":"Will fail"}`))
	if !changed || len(entries) != 4 || entries[3].ID != "pending:tc-c2" {
		t.Fatalf("second TaskCreate failed: %+v", entries)
	}
	entries, changed, recognized = ct.HandleToolResult("", "tc-c2", "TaskCreate", nil, "permission denied", true)
	if !recognized || !changed || len(entries) != 3 {
		t.Fatalf("is_error rollback failed: rec=%v ch=%v entries=%+v", recognized, changed, entries)
	}

	// 5. 乱序 TaskUpdate 先创建降级占位，再由 TaskCreate 文本正则 Task #(\S+) 回填合并字段。
	entries, changed, _ = ct.HandleToolStart("", "tc-c3", "TaskCreate", []byte(`{"subject":"Deploy edge","description":"Ship bundle"}`))
	if !changed || entries[3].ID != "pending:tc-c3" {
		t.Fatalf("third TaskCreate failed: %+v", entries)
	}
	entries, changed, _ = ct.HandleToolStart("", "tc-upd-ooo", "TaskUpdate", []byte(`{"taskId":"4","status":"in_progress","addBlockedBy":["3"]}`))
	if !changed || len(entries) != 5 || entries[4].Content != "Task #4" {
		t.Fatalf("out-of-order placeholder failed: %+v", entries)
	}
	entries, changed, _ = ct.HandleToolResult("", "tc-c3", "TaskCreate", nil, "Created Task #4: ready", false)
	if !changed || len(entries) != 4 || entries[3].ID != "4" || entries[3].Content != "Deploy edge" ||
		entries[3].Status != plan.StatusInProgress || !slices.Equal(entries[3].BlockedBy, []string{"3"}) {
		t.Fatalf("placeholder merge failed: %+v", entries)
	}

	// 6. status == "deleted" 逻辑删除。
	entries, changed, _ = ct.HandleToolStart("", "tc-del", "TaskUpdate", []byte(`{"taskId":"4","status":"deleted"}`))
	if !changed || len(entries) != 3 {
		t.Fatalf("deleted status should remove task: ch=%v entries=%+v", changed, entries)
	}

	// 7. TaskList 返回权威全量对账（过滤 deleted 项）。
	if _, ch, rec := ct.HandleToolStart("", "tc-list", "TaskList", []byte(`{}`)); !rec || ch {
		t.Fatalf("TaskList start should be no-op: rec=%v ch=%v", rec, ch)
	}
	entries, changed, recognized = ct.HandleToolResult("", "tc-list", "TaskList", []byte(`{
		"tasks": [
			{"id":"1","subject":"Final step 1","status":"completed"},
			{"id":"9","subject":"Gone","status":"deleted"},
			{"id":"2","subject":"Final step 2","status":"in_progress","activeForm":"Finishing"}
		]
	}`), "", false)
	if !recognized || !changed || len(entries) != 2 || entries[0].Content != "Final step 1" || entries[1].ActiveLabel != "Finishing" {
		t.Fatalf("TaskList reconciliation failed: rec=%v ch=%v entries=%+v", recognized, changed, entries)
	}

	// 8. TodoWrite 全量替换、子代理隔离与显式空数组清空。
	subEntries, subChanged, _ := ct.HandleToolStart("sub-2", "tc-sub", "TodoWrite", []byte(`{
		"todos": [{"id":"s1","content":"Sub work","status":"in_progress","priority":"high"}]
	}`))
	if !subChanged || len(subEntries) != 1 || subEntries[0].Priority != "high" {
		t.Fatalf("subagent TodoWrite failed: %+v", subEntries)
	}
	cleared, clearChanged, _ := ct.HandleToolStart("", "tc-clear", "TodoWrite", []byte(`{"todos":[]}`))
	if !clearChanged || len(cleared) != 0 {
		t.Fatalf("TodoWrite empty array should clear main scope: ch=%v len=%d", clearChanged, len(cleared))
	}
}

func TestCodexPlanAdapters(t *testing.T) {
	tr := plan.NewTracker()
	tr.BeginTurn("turn-codex-1")

	checklist := plan.NormalizeCodexPlan("", "turn-codex-1", "Refined build order", []plan.CodexPlanStep{
		{Step: "Compile schema", Status: "completed"},
		{Step: "Run unit tests", Status: "inProgress"},
		{Step: "Publish binary", Status: "pending"},
	}, 1000)
	if checklist.Removed || checklist.Kind != plan.KindChecklist || checklist.Explanation != "Refined build order" {
		t.Fatalf("unexpected Codex checklist snapshot: %+v", checklist)
	}
	if len(checklist.Entries) != 3 || checklist.Entries[1].Status != plan.StatusInProgress {
		t.Fatalf("Codex inProgress mapping failed: %+v", checklist.Entries)
	}
	if _, ok := tr.ApplyReplace(checklist); !ok {
		t.Fatalf("expected Codex checklist to apply")
	}

	// Markdown 方案严格隔离为 proposed:<itemID> 且不污染 default 清单。
	md := plan.NormalizeCodexMarkdownPlan("", "turn-codex-1", "item_42", "Migration Proposal", "# Proposal\n- Step A", 1050)
	if md.PlanID != "proposed:item_42" || md.Kind != plan.KindMarkdown {
		t.Fatalf("unexpected Codex markdown snapshot: %+v", md)
	}
	if _, ok := tr.ApplyReplace(md); !ok {
		t.Fatalf("expected Codex markdown plan to apply")
	}
	if cur, ok := tr.Snapshot("", plan.DefaultPlanID); !ok || len(cur.Entries) != 3 {
		t.Fatalf("default checklist should remain intact after markdown plan update: %+v", cur)
	}

	// 空数组触发 M06 清空。
	empty := plan.NormalizeCodexPlan("", "turn-codex-1", "", []plan.CodexPlanStep{}, 1100)
	if !empty.Removed {
		t.Fatalf("empty Codex plan should set Removed=true")
	}
	removed, ok := tr.ApplyReplace(empty)
	if !ok || !removed.Removed {
		t.Fatalf("empty Codex plan should remove default slot: ok=%v snap=%+v", ok, removed)
	}
	if _, ok := tr.Snapshot("", "proposed:item_42"); !ok {
		t.Fatalf("clearing default checklist must not remove isolated markdown slot")
	}
}

func TestParseToolPlan(t *testing.T) {
	toolCases := []struct {
		name string
		want bool
	}{
		{"update_steps", true},
		{"set_steps", true},
		{"update_plan", true},
		{"plan_update", true},
		{"TodoWrite", true},
		{"todo_write", true},
		{"write_todos", true},
		{"set_plan", true},
		{"todo", true},
		{"mcp__verdor__update_steps", true},
		{"agent.update_plan", true},
		{"read_file", false},
		{"task_progress", false},
	}
	for _, tc := range toolCases {
		if got := plan.IsPlanToolName(tc.name); got != tc.want {
			t.Errorf("IsPlanToolName(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}

	// 1. Antigravity update_steps 五态 + 多并行 in_progress。
	agyInput := []byte(`{
		"explanation": "Parallel verification",
		"steps": [
			{"title": "Inspect proto", "status": "done"},
			{"title": "Build daemon", "status": "in_progress"},
			{"title": "Build desktop", "status": "in_progress"},
			{"title": "Skip old path", "status": "skipped"},
			{"title": "Flaky lint", "status": "failed"}
		]
	}`)
	agySnap, ok := plan.ParseToolPlan("", "turn-agy", "update_steps", agyInput, []byte("OK"), 2000)
	if !ok || len(agySnap.Entries) != 5 || agySnap.Explanation != "Parallel verification" {
		t.Fatalf("Antigravity update_steps parse failed: ok=%v snap=%+v", ok, agySnap)
	}
	wantStatuses := []plan.EntryStatus{
		plan.StatusCompleted,
		plan.StatusInProgress,
		plan.StatusInProgress,
		plan.StatusSkipped,
		plan.StatusFailed,
	}
	for i, want := range wantStatuses {
		if agySnap.Entries[i].Status != want {
			t.Fatalf("entry[%d] status = %q, want %q", i, agySnap.Entries[i].Status, want)
		}
	}

	// 2. Pi todo.ts 返回 details.todos 嵌套权威快照（bool done 字段）。
	piInput := []byte(`{"action":"toggle","id":1}`)
	piOutput := []byte(`{"details":{"todos":[{"id":1,"text":"Fix parser","done":true},{"id":2,"text":"Add tests","done":false}]}}`)
	piSnap, ok := plan.ParseToolPlan("", "turn-pi", "todo", piInput, piOutput, 2100)
	if !ok || len(piSnap.Entries) != 2 || piSnap.Entries[0].Status != plan.StatusCompleted || piSnap.Entries[1].Status != plan.StatusPending {
		t.Fatalf("Pi todo.ts details.todos parse failed: ok=%v snap=%+v", ok, piSnap)
	}

	// 3. 扩展字段（active_label/description/priority/blocked_by/owner）与显式空数组 M06 快照。
	richSnap, ok := plan.ParseToolPlan("", "turn-rich", "mcp__tasks__TodoWrite", []byte(`{
		"todos": [{
			"id": "t-1",
			"content": "Migrate SQLite",
			"active_label": "Migrating SQLite",
			"description": "Add v32 table",
			"status": "in_progress",
			"priority": "high",
			"blocked_by": ["t-0"],
			"owner": "storage-agent"
		}]
	}`), nil, 2200)
	if !ok || len(richSnap.Entries) != 1 || richSnap.Entries[0].ActiveLabel != "Migrating SQLite" ||
		richSnap.Entries[0].Description != "Add v32 table" || richSnap.Entries[0].Priority != "high" ||
		!slices.Equal(richSnap.Entries[0].BlockedBy, []string{"t-0"}) || richSnap.Entries[0].Owner != "storage-agent" {
		t.Fatalf("rich metadata parse failed: ok=%v snap=%+v", ok, richSnap)
	}

	emptySnap, ok := plan.ParseToolPlan("", "turn-empty", "update_steps", []byte(`{"steps":[]}`), nil, 2300)
	if !ok || len(emptySnap.Entries) != 0 {
		t.Fatalf("explicit empty steps array should return valid empty snapshot: ok=%v snap=%+v", ok, emptySnap)
	}

	// 4. 半截 JSON 与全无效元素数组须被拒绝，避免误清空既有计划。
	if _, ok := plan.ParseToolPlan("", "turn-bad", "update_steps", []byte(`{"steps":[{"title":"cut`), nil, 2400); ok {
		t.Fatalf("unclosed JSON fragment must return false")
	}
	if _, ok := plan.ParseToolPlan("", "turn-bad", "update_steps", []byte(`{"steps":[{"unknown":"only"}]}`), nil, 2401); ok {
		t.Fatalf("malformed non-empty steps without titles must return false")
	}
}

func TestPiWidgetParser(t *testing.T) {
	colored := "\x1b[32m☑\x1b[0m \x1b]8;;https://verdor.dev\x07Build\x1b]8;;\x07"
	if got := plan.StripANSI(colored); got != "☑ Build" {
		t.Fatalf("StripANSI = %q, want %q", got, "☑ Build")
	}

	// 1. 任务类 widgetKey + ANSI 复选框多态解析。
	snap, isRemove, rec := plan.ParsePiWidget("", "turn-w1", "plan-todos", []string{
		"\x1b[1mPlan Progress\x1b[0m",
		"\x1b[32m☑ Step one\x1b[0m",
		"- [>] Step two",
		"3. [-] Skipped step",
		"✗ Failed step",
		"☐ Pending step",
	}, 3000)
	if !rec || isRemove || snap.PlanID != "widget:plan-todos" || snap.Title != "Plan Progress" || len(snap.Entries) != 5 {
		t.Fatalf("ParsePiWidget task widget failed: rec=%v rm=%v snap=%+v", rec, isRemove, snap)
	}
	want := []plan.EntryStatus{
		plan.StatusCompleted,
		plan.StatusInProgress,
		plan.StatusSkipped,
		plan.StatusFailed,
		plan.StatusPending,
	}
	for i, w := range want {
		if snap.Entries[i].Status != w {
			t.Fatalf("widget entry[%d] status = %q, want %q", i, snap.Entries[i].Status, w)
		}
	}

	// 2. 任务类 widgetKey 空行触发移除。
	rmSnap, isRemove, rec := plan.ParsePiWidget("", "turn-w2", "plan-todos", []string{"\x1b[0m   "}, 3100)
	if !rec || !isRemove || !rmSnap.Removed || rmSnap.PlanID != "widget:plan-todos" {
		t.Fatalf("empty task widget should trigger remove: rec=%v rm=%v snap=%+v", rec, isRemove, rmSnap)
	}

	// 3. 非任务 key 但全部非空行均符合标准复选框格式：仍识别为计划。
	autoSnap, isRemove, rec := plan.ParsePiWidget("", "turn-w3", "custom-box", []string{"[x] Alpha", "[ ] Beta"}, 3200)
	if !rec || isRemove || autoSnap.PlanID != "widget:custom-box" || len(autoSnap.Entries) != 2 {
		t.Fatalf("all-checkbox widget should be recognized: rec=%v rm=%v snap=%+v", rec, isRemove, autoSnap)
	}

	// 4. 普通状态栏/统计类 Widget 严格忽略。
	if _, _, rec := plan.ParsePiWidget("", "turn-w4", "metrics", []string{"CPU: 14%", "MEM: 480MB"}, 3300); rec {
		t.Fatalf("non-task metrics widget must not be recognized")
	}
	if _, _, rec := plan.ParsePiWidget("", "turn-w4", "status", nil, 3301); rec {
		t.Fatalf("empty non-task widget must not be recognized")
	}
}

func TestClaudeTaskTrackerConcurrentAccess(t *testing.T) {
	ct := plan.NewClaudeTaskTracker()
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sub := fmt.Sprintf("sub-%d", id%2)
			for i := 0; i < 40; i++ {
				tcID := fmt.Sprintf("tc-%d-%d", id, i)
				ct.HandleToolStart(sub, tcID, "TaskCreate", []byte(fmt.Sprintf(`{"subject":"Task %d-%d"}`, id, i)))
				ct.HandleToolResult(sub, tcID, "TaskCreate", []byte(fmt.Sprintf(`{"task":{"id":"%d-%d"}}`, id, i)), "", i%5 == 0)
				ct.HandleToolStart(sub, tcID, "TaskUpdate", []byte(fmt.Sprintf(`{"taskId":"%d-%d","status":"completed"}`, id, i)))
				if i%20 == 0 {
					ct.Seed(sub, []plan.Entry{{ID: "base", Content: "Seeded", Status: plan.StatusPending}})
				}
			}
		}(w)
	}
	wg.Wait()
	ct.Reset()
}
