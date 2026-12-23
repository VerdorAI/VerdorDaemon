package bgtrack_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func newClaudeTestTracker(clk *bgtrack.FakeClock, rec *eventRecorder, roots ...string) (*bgtrack.Tracker, *bgtrack.ClaudeAdapter) {
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess_claude_1",
		WorkspaceRoot:   "/workspace/demo",
		SourceEngine:    "claude-code",
		Clock:           clk,
		AllowedLogRoots: roots,
		OnTaskUpdated:   rec.onTask,
		OnLogChunk:      rec.onLog,
		OnTimelineEvent: rec.onTimeline,
	})
	return tr, bgtrack.NewClaudeAdapter(tr)
}

func TestClaudeAdapter_SystemTaskLifecycleAndSafeLogTail(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "task-b1.log")
	if err := os.WriteFile(logPath, []byte("booting server...\n"), 0o600); err != nil {
		t.Fatalf("write initial log: %v", err)
	}

	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newClaudeTestTracker(clk, rec, dir)
	defer tr.Close()

	// 1. system/task_started 0 延迟建档并采集首段 output_file。
	ad.OnSystemTaskStarted("b1", "tu-1", "local_bash", "Run dev server", logPath)

	task, ok := tr.GetTask("b1")
	if !ok {
		t.Fatal("expected task b1 immediately promoted")
	}
	if task.Category != corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND ||
		task.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM ||
		task.Status != corev1.TaskStatus_TASK_STATUS_RUNNING ||
		task.SourceEngine != "claude-code" ||
		task.ExternalTaskId != "b1" ||
		task.ToolCallId != "tu-1" {
		t.Fatalf("unexpected task summary after task_started: %+v", task)
	}
	if task.Capabilities.CanWriteInput || task.Capabilities.CanResizeViewport || !task.Capabilities.CanStopDirectly || task.Capabilities.CanRequestAgentStop {
		t.Fatalf("unexpected active capabilities for claude task with external_task_id: %+v", task.Capabilities)
	}

	// 2. 追加日志 + task_progress 仅增量读取新字节，并追加进度事件。
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open log for append: %v", err)
	}
	_, _ = f.WriteString("ready at http://localhost:5173\n")
	_ = f.Close()

	ad.OnSystemTaskProgress("b1", "Run dev server", "listening", "")

	task, _ = tr.GetTask("b1")
	if task.DetectedLocalUrl != "http://localhost:5173" {
		t.Fatalf("expected detected local URL http://localhost:5173, got %q", task.DetectedLocalUrl)
	}

	// 3. 结束前再追加尾部日志 + task_notification(completed, exit_code=0)。
	f, err = os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open log for final append: %v", err)
	}
	_, _ = f.WriteString("server stopped cleanly\n")
	_ = f.Close()

	exitZero := int32(0)
	ad.OnSystemTaskNotification("b1", "local_bash", "completed", "exited 0", logPath, &exitZero)

	task, ok = tr.GetTask("b1")
	if !ok {
		t.Fatal("expected completed task retained in tracker")
	}
	if task.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !task.HasExitCode || task.ExitCode != 0 {
		t.Fatalf("unexpected completed status: status=%v hasExit=%v code=%d", task.Status, task.HasExitCode, task.ExitCode)
	}
	if task.Capabilities.CanStopDirectly || task.Capabilities.CanRequestAgentStop {
		t.Fatalf("expected all capabilities cleared on terminal status: %+v", task.Capabilities)
	}

	var allLog strings.Builder
	var timelineKinds []string
	for _, ev := range rec.snapshot() {
		if ev.kind == "log" {
			allLog.Write(ev.logChunk)
		}
		if ev.kind == "timeline" && ev.event != nil {
			timelineKinds = append(timelineKinds, ev.event.Kind)
		}
	}
	wantLog := "booting server...\nready at http://localhost:5173\nserver stopped cleanly\n"
	if allLog.String() != wantLog {
		t.Fatalf("log mismatch:\ngot:  %q\nwant: %q", allLog.String(), wantLog)
	}
	if len(timelineKinds) != 2 || timelineKinds[0] != "progress" || timelineKinds[1] != "completed" {
		t.Fatalf("unexpected timeline kinds: %v", timelineKinds)
	}
}

func TestClaudeAdapter_SubagentStrictIsolation(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newClaudeTestTracker(clk, rec)
	defer tr.Close()

	// 子代理工具调用与各类子代理 task_type 必须 100% 静默跳过。
	ad.OnToolUse("tu-agent", "Agent", json.RawMessage(`{"description":"explore repo"}`))
	ad.OnToolResult("tu-agent", "Agent", "done", false, nil)
	ad.OnToolUse("tu-task", "Task", json.RawMessage(`{"description":"delegate"}`))
	ad.OnToolResult("tu-task", "Task", "done", false, nil)

	for _, tt := range []string{"local_agent", "remote_agent", "in_process_teammate"} {
		tid := "sub-" + tt
		ad.OnSystemTaskStarted(tid, "tu-"+tt, tt, "subagent work", "")
		// 后续 progress 不带 task_type 也必须依赖 subagentTaskIDs 拦截。
		ad.OnSystemTaskProgress(tid, "subagent work", "step 2", "")
		ad.OnSystemTaskNotification(tid, "", "completed", "done", "", nil)
	}

	clk.Advance(10 * time.Second)
	if events := rec.snapshot(); len(events) != 0 {
		t.Fatalf("expected 0 events for subagent traffic, got %d: %+v", len(events), events)
	}
}

func TestClaudeAdapter_BashBackgroundAndSyncThreshold(t *testing.T) {
	dir := t.TempDir()
	outFile := filepath.Join(dir, "bg-bash.log")
	if err := os.WriteFile(outFile, []byte("vite v6 dev server\n"), 0o600); err != nil {
		t.Fatalf("write bg log: %v", err)
	}

	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newClaudeTestTracker(clk, rec, dir)
	defer tr.Close()

	// 1. Bash(run_in_background: true) 0 延迟建档，OnToolResult 绑定 backgroundTaskId 与 outputFile 并保持 RUNNING。
	ad.OnToolUse("tu-bg", "Bash", json.RawMessage(`{"command":"npm run dev","description":"Start Vite","run_in_background":true}`))
	firstSnap, ok := tr.GetTask("tu-bg")
	if !ok {
		t.Fatal("expected run_in_background Bash immediately promoted")
	}
	ad.OnToolResult("tu-bg", "Bash", "Command running in background", false, json.RawMessage(`{
		"backgroundTaskId": "bg_8821",
		"outputFile": "`+filepath.ToSlash(outFile)+`",
		"status": "running"
	}`))

	merged, ok := tr.GetTask("bg_8821")
	if !ok {
		t.Fatal("expected lookup by bound backgroundTaskId bg_8821")
	}
	if merged.TaskId != firstSnap.TaskId {
		t.Fatalf("expected single merged task, got %q vs %q", merged.TaskId, firstSnap.TaskId)
	}
	if merged.Status != corev1.TaskStatus_TASK_STATUS_RUNNING || merged.ExternalTaskId != "bg_8821" {
		t.Fatalf("expected RUNNING task with ExternalTaskId=bg_8821, got %+v", merged)
	}

	// 2. 普通同步短命令（< 10s，即便因大输出溢出产出 outputFile）结束时静默销毁，不产生任何事件。
	beforeShort := len(rec.snapshot())
	ad.OnToolUse("tu-short", "Bash", json.RawMessage(`{"command":"git status"}`))
	clk.Advance(5 * time.Second)
	ad.OnToolResult("tu-short", "Bash", "clean", false, nil)

	ad.OnToolUse("tu-short-spill", "Bash", json.RawMessage(`{"command":"git log -n 500"}`))
	clk.Advance(1 * time.Second)
	ad.OnToolResult("tu-short-spill", "Bash", "truncated", false, json.RawMessage(`{
		"outputFile": "`+filepath.ToSlash(outFile)+`",
		"exitCode": 0
	}`))
	if len(rec.snapshot()) != beforeShort {
		t.Fatalf("expected 0 new events for short sync Bash (with or without outputFile), got %d", len(rec.snapshot())-beforeShort)
	}
	if clk.PendingTimers() != 0 {
		t.Fatalf("expected 0 pending timers, got %d", clk.PendingTimers())
	}

	// 3. 普通同步长命令满 10s 晋升并在 OnToolResult 归档输出并收敛终态。
	ad.OnToolUse("tu-long", "Bash", json.RawMessage(`{"command":"go test ./..."}`))
	clk.Advance(9999 * time.Millisecond)
	if _, ok := tr.GetTask("tu-long"); ok {
		t.Fatal("expected long sync Bash NOT promoted before 10s")
	}
	clk.Advance(1 * time.Millisecond)
	longTask, ok := tr.GetTask("tu-long")
	if !ok || longTask.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected long sync Bash promoted at 10s, got ok=%v task=%+v", ok, longTask)
	}
	ad.OnToolResult("tu-long", "Bash", "PASS\n", false, nil)
	longTask, _ = tr.GetTask("tu-long")
	if longTask.Status != corev1.TaskStatus_TASK_STATUS_EXITED {
		t.Fatalf("expected long sync Bash EXITED after result, got %v", longTask.Status)
	}
}

func TestClaudeAdapter_MonitorAndTaskStop(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newClaudeTestTracker(clk, rec)
	defer tr.Close()

	ad.OnToolUse("tu-mon", "Monitor", json.RawMessage(`{"command":"tail -f app.log","description":"Watch app log"}`))
	task, ok := tr.GetTask("tu-mon")
	if !ok || task.Kind != "monitor" || task.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected immediate running monitor task, got ok=%v task=%+v", ok, task)
	}
	ad.OnToolResult("tu-mon", "Monitor", "", false, json.RawMessage(`{"task_id":"mon_42","status":"running"}`))

	task, ok = tr.GetTask("mon_42")
	if !ok || task.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected monitor still RUNNING under mon_42, got ok=%v task=%+v", ok, task)
	}

	// TaskStop 终止目标任务 -> CANCELLED。
	ad.OnToolUse("tu-stop", "TaskStop", json.RawMessage(`{"task_id":"mon_42"}`))
	ad.OnToolResult("tu-stop", "TaskStop", "stopped", false, nil)

	task, _ = tr.GetTask("mon_42")
	if task.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED {
		t.Fatalf("expected monitor CANCELLED after TaskStop, got %v", task.Status)
	}
}

func TestClaudeAdapter_CronCreateDeleteAndListReconcile(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newClaudeTestTracker(clk, rec)
	defer tr.Close()

	// 1. CronCreate：从 tool_use_result 提取 8 位 ID、humanSchedule、recurring 与 durable。
	ad.OnToolUse("tu-c1", "CronCreate", json.RawMessage(`{"cron":"*/5 * * * *","prompt":"check CI","recurring":true,"durable":true}`))
	ad.OnToolResult("tu-c1", "CronCreate", "Created cron job", false, json.RawMessage(`{
		"id": "a1b2c3d4",
		"cron": "*/5 * * * *",
		"humanSchedule": "Every 5 minutes",
		"recurring": true,
		"durable": true
	}`))

	c1, ok := tr.GetTask("a1b2c3d4")
	if !ok {
		t.Fatal("expected cron task a1b2c3d4 created")
	}
	if c1.Category != corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER ||
		c1.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE ||
		c1.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED ||
		c1.ExternalTaskId != "a1b2c3d4" ||
		c1.ScheduleMeta == nil ||
		c1.ScheduleMeta.Expression != "*/5 * * * *" ||
		!c1.ScheduleMeta.Recurring ||
		!c1.ScheduleMeta.Durable {
		t.Fatalf("unexpected cron task summary: %+v", c1)
	}

	// 2. 再创建两个 cron，用于验证 CronDelete 与 CronList 缺失对账。
	ad.OnToolUse("tu-c2", "CronCreate", json.RawMessage(`{"cron":"0 9 * * *","prompt":"morning digest"}`))
	ad.OnToolResult("tu-c2", "CronCreate", "ok", false, json.RawMessage(`{"id":"e5f60718","cron":"0 9 * * *","recurring":true}`))

	ad.OnToolUse("tu-c3", "CronCreate", json.RawMessage(`{"cron":"30 18 * * *","prompt":"evening summary"}`))
	ad.OnToolResult("tu-c3", "CronCreate", "ok", false, json.RawMessage(`{"id":"99aabbcc","cron":"30 18 * * *","recurring":false}`))

	// 3. CronDelete 删除 c2。
	ad.OnToolUse("tu-del", "CronDelete", json.RawMessage(`{"id":"e5f60718"}`))
	ad.OnToolResult("tu-del", "CronDelete", "deleted", false, nil)
	c2, _ := tr.GetTask("e5f60718")
	if c2.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED {
		t.Fatalf("expected c2 CANCELLED after CronDelete, got %v", c2.Status)
	}

	// 4. CronList 仅返回 a1b2c3d4 -> 已消失的 99aabbcc 自动对账收敛为 CANCELLED。
	ad.OnToolUse("tu-list", "CronList", json.RawMessage(`{}`))
	ad.OnToolResult("tu-list", "CronList", "", false, json.RawMessage(`{"jobs":[{"id":"a1b2c3d4","cron":"*/5 * * * *"}]}`))

	c1, _ = tr.GetTask("a1b2c3d4")
	c3, _ := tr.GetTask("99aabbcc")
	if c1.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("expected surviving cron a1b2c3d4 still SCHEDULED, got %v", c1.Status)
	}
	if c3.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED || c3.StatusReason != "cron_list_reconciled" {
		t.Fatalf("expected missing cron 99aabbcc reconciled to CANCELLED, got status=%v reason=%q", c3.Status, c3.StatusReason)
	}
}

func TestClaudeAdapter_SubagentIDPassthroughAndPlainTextFallbackID(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newClaudeTestTracker(clk, rec)
	defer tr.Close()

	// 1. 子代理内部发起 Bash(run_in_background=true)，透传 SubagentID 且缺失 tool_use_result 时从纯文本提取 ID 防双槽分裂。
	ad.OnToolUseWithSubagent(
		"tu-sub-bash-1",
		"Bash",
		json.RawMessage(`{"command":"npm run dev","description":"Subagent Dev Server","run_in_background":true}`),
		"claude-task:tu-parent-1",
	)
	initialSnap, ok := tr.GetTask("tu-sub-bash-1")
	if !ok {
		t.Fatal("expected subagent background bash promoted immediately")
	}
	if initialSnap.SubagentId != "claude-task:tu-parent-1" {
		t.Fatalf("expected SubagentId=claude-task:tu-parent-1, got %q", initialSnap.SubagentId)
	}

	// rawToolUseResult == nil，仅靠纯文本回执兜底提取后台任务 ID。
	ad.OnToolResult("tu-sub-bash-1", "Bash", "Command running in background with background task id: bg_plain_99.", false, nil)
	boundSnap, ok := tr.GetTask("bg_plain_99")
	if !ok {
		t.Fatal("expected fallback extracted ID bg_plain_99 bound to tracker slot")
	}
	if boundSnap.TaskId != initialSnap.TaskId {
		t.Fatalf("expected single merged slot (no split), got %q vs %q", boundSnap.TaskId, initialSnap.TaskId)
	}
	if boundSnap.ExternalTaskId != "bg_plain_99" || boundSnap.SubagentId != "claude-task:tu-parent-1" || boundSnap.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("unexpected bound bash task: %+v", boundSnap)
	}

	// 后续 system/task_notification 使用 bg_plain_99 命中同一槽位并保留 SubagentId。
	exitZero := int32(0)
	ad.OnSystemTaskNotification("bg_plain_99", "local_bash", "completed", "done", "", &exitZero)
	doneSnap, ok := tr.GetTask("tu-sub-bash-1")
	if !ok || doneSnap.Status != corev1.TaskStatus_TASK_STATUS_EXITED || doneSnap.SubagentId != "claude-task:tu-parent-1" {
		t.Fatalf("expected single slot converged to EXITED preserving SubagentId, got ok=%v snap=%+v", ok, doneSnap)
	}

	// 2. 验证 shell_id 与 ID: 纯文本格式兜底提取。
	ad.OnToolUseWithSubagent("tu-sub-bash-2", "Bash", json.RawMessage(`{"command":"sleep 30","run_in_background":true}`), "claude-task:tu-parent-2")
	ad.OnToolResult("tu-sub-bash-2", "Bash", "Started background shell_id=sh_5501", false, nil)
	shSnap, ok := tr.GetTask("sh_5501")
	if !ok || shSnap.ExternalTaskId != "sh_5501" || shSnap.SubagentId != "claude-task:tu-parent-2" {
		t.Fatalf("expected shell_id fallback binding, got ok=%v snap=%+v", ok, shSnap)
	}

	// 3. 子代理内部发起 Monitor + 纯文本 task_id 兜底提取。
	ad.OnToolUseWithSubagent("tu-sub-mon-1", "Monitor", json.RawMessage(`{"command":"tail -f dev.log","description":"Watch log"}`), "claude-task:tu-parent-3")
	ad.OnToolResult("tu-sub-mon-1", "Monitor", "Monitor active. ID: mon_plain_7", false, nil)
	monSnap, ok := tr.GetTask("mon_plain_7")
	if !ok {
		t.Fatal("expected Monitor fallback ID mon_plain_7 bound")
	}
	if monSnap.SubagentId != "claude-task:tu-parent-3" || monSnap.ExternalTaskId != "mon_plain_7" || monSnap.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("unexpected Monitor task summary: %+v", monSnap)
	}
}
