package bgtrack_test

import (
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func newAgyTestHarness(startMs int64) (*bgtrack.FakeClock, *eventRecorder, *bgtrack.Tracker, *bgtrack.AgyAdapter) {
	clk := bgtrack.NewFakeClock(startMs)
	rec := &eventRecorder{}
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess_agy_test",
		WorkspaceRoot:   "/workspace/verdor",
		SourceEngine:    "antigravity",
		Clock:           clk,
		OnTaskUpdated:   rec.onTask,
		OnLogChunk:      rec.onLog,
		OnTimelineEvent: rec.onTimeline,
	})
	return clk, rec, tr, bgtrack.NewAgyAdapter(tr)
}

func TestAgyAdapter_RunCommandSyncUnder10sSilent(t *testing.T) {
	clk, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	agy.OnToolStart("tc-short", "default_api:run_command", `{"CommandLine":"git status","toolSummary":"Git status check","WaitMsBeforeAsync":10000}`, "")
	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected 1 pending promote timer, got %d", got)
	}

	clk.Advance(5 * time.Second)
	agy.OnToolDelta("tc-short", "default_api:run_command", "On branch main (http://localhost:5173)\n", false)
	agy.OnToolEnd("tc-short", "default_api:run_command", "Command exited with code 0\nOn branch main\n", false)

	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers after short run_command finished, got %d", got)
	}
	clk.Advance(20 * time.Second)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events for <10s sync run_command, got %+v", rec.snapshot())
	}
	if _, ok := tr.GetTask("tc-short"); ok {
		t.Fatal("expected <10s sync run_command not to remain in tracker")
	}
}

func TestAgyAdapter_RunCommandSyncOver10sPromotesAndFinishes(t *testing.T) {
	clk, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	agy.OnToolStart("tc-long", "run_command", `{"CommandLine":"go test ./...","toolSummary":"Unit test execution"}`, "")
	agy.OnToolDelta("tc-long", "run_command", "running pkg A...\n", false)

	clk.Advance(9999 * time.Millisecond)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s threshold, got %d", len(rec.snapshot()))
	}

	clk.Advance(1 * time.Millisecond)
	events := rec.snapshot()
	if len(events) != 2 {
		t.Fatalf("expected 2 events (task + pre-promote log), got %d: %+v", len(events), events)
	}
	if events[0].kind != "task" || events[0].task.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected RUNNING task update, got %+v", events[0])
	}
	if events[0].task.Title != "Unit test execution" || events[0].task.Command != "go test ./..." {
		t.Fatalf("unexpected task title/command: %+v", events[0].task)
	}
	if events[1].kind != "log" || string(events[1].logChunk) != "running pkg A...\n" {
		t.Fatalf("expected pre-promote buffered log flushed, got %+v", events[1])
	}

	clk.Advance(500 * time.Millisecond)
	agy.OnToolEnd("tc-long", "run_command", "Command exited with code 2", false)

	snap, ok := tr.GetTask("tc-long")
	if !ok {
		t.Fatal("expected promoted task to remain queryable after finish")
	}
	if snap.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !snap.HasExitCode || snap.ExitCode != 2 {
		t.Fatalf("expected EXITED(2), got status=%v hasExit=%v code=%d", snap.Status, snap.HasExitCode, snap.ExitCode)
	}
	caps := snap.GetCapabilities()
	if caps.GetCanWriteInput() || caps.GetCanResizeViewport() || caps.GetCanStopDirectly() || caps.GetCanRequestAgentStop() {
		t.Fatalf("expected all capabilities false in terminal state, got %+v", caps)
	}
}

func TestAgyAdapter_RunCommandDaemonZeroDelay(t *testing.T) {
	clk, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	agy.OnToolStart("tc-daemon", "default_api:run_command", `{"CommandLine":"pnpm dev","IsDaemon":true,"toolSummary":"Dev server startup"}`, "sub-1")
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers for IsDaemon=true, got %d", got)
	}
	events := rec.snapshot()
	if len(events) != 1 || events[0].kind != "task" {
		t.Fatalf("expected immediate task_updated event, got %+v", events)
	}
	if events[0].task.Status != corev1.TaskStatus_TASK_STATUS_RUNNING || events[0].task.Kind != "daemon" || events[0].task.SubagentId != "sub-1" {
		t.Fatalf("unexpected daemon task summary: %+v", events[0].task)
	}

	agy.OnToolEnd("tc-daemon", "default_api:run_command", "Background task started. TaskId: be0f757d/task-daemon-1\nReady on http://localhost:5173", false)
	snap, ok := tr.GetTask("be0f757d/task-daemon-1")
	if !ok {
		t.Fatal("expected daemon task to be aliased by extracted TaskId")
	}
	if snap.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected daemon task to remain RUNNING, got %v", snap.Status)
	}
	if snap.ExternalTaskId != "be0f757d/task-daemon-1" || snap.DetectedLocalUrl != "http://localhost:5173" {
		t.Fatalf("unexpected external ID / local URL: ext=%q url=%q", snap.ExternalTaskId, snap.DetectedLocalUrl)
	}
}

func TestAgyAdapter_RunCommandBackgroundedOutputKeepsRunning(t *testing.T) {
	clk, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	agy.OnToolStart("tc-bg", "run_command", `{"CommandLine":"python3 -m http.server 8000","WaitMsBeforeAsync":500}`, "")
	clk.Advance(500 * time.Millisecond)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before background transition, got %d", len(rec.snapshot()))
	}

	agy.OnToolEnd("tc-bg", "run_command", "Command is still running in the background. task id: task-http-8000\nServing HTTP on 0.0.0.0:8000", false)
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected promote timer stopped upon immediate background promotion, got %d", got)
	}

	snap, ok := tr.GetTask("task-http-8000")
	if !ok {
		t.Fatal("expected task to be promoted and aliased by task-http-8000")
	}
	if snap.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected backgrounded command to remain RUNNING, got %v", snap.Status)
	}
	if snap.DetectedLocalUrl != "http://localhost:8000" {
		t.Fatalf("expected detected local URL http://localhost:8000, got %q", snap.DetectedLocalUrl)
	}
}

func TestAgyAdapter_ManageTaskStatusSendInputKillAndList(t *testing.T) {
	_, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	// 启动两个后台命令 + 一个定时任务用于对账验证。
	agy.OnToolStart("tc-bg-1", "run_command", `{"CommandLine":"worker-1","IsDaemon":true}`, "")
	agy.OnToolEnd("tc-bg-1", "run_command", "TaskId: task-1", false)

	agy.OnToolStart("tc-bg-2", "run_command", `{"CommandLine":"worker-2","IsDaemon":true}`, "")
	agy.OnToolEnd("tc-bg-2", "run_command", "TaskId: task-2", false)

	agy.OnToolStart("tc-bg-3", "run_command", `{"CommandLine":"worker-3","IsDaemon":true}`, "")
	agy.OnToolEnd("tc-bg-3", "run_command", "TaskId: task-3", false)

	agy.OnToolStart("tc-sched", "schedule", `{"CronExpression":"*/5 * * * *","Prompt":"keep alive"}`, "")
	agy.OnToolEnd("tc-sched", "schedule", "TaskId: sched-keep", false)

	// 1. send_input 立即记录 [智能体输入]。
	agy.OnToolStart("tc-input", "default_api:manage_task", `{"Action":"send_input","TaskId":"task-1","Input":"yes\n"}`, "")
	agy.OnToolEnd("tc-input", "default_api:manage_task", "Input sent", false)

	// 2. status 两次轮询：重叠窗口去重，第二次仅追加新增尾部；第三次检测到退出自动收敛终态。
	agy.OnToolStart("tc-st-1", "manage_task", `{"Action":"status","TaskId":"task-1"}`, "")
	agy.OnToolEnd("tc-st-1", "manage_task", "line1\nline2\n", false)

	agy.OnToolStart("tc-st-2", "manage_task", `{"Action":"status","TaskId":"task-1"}`, "")
	agy.OnToolEnd("tc-st-2", "manage_task", "line2\nline3\n", false)

	var task1Logs strings.Builder
	task1Snap, _ := tr.GetTask("task-1")
	for _, ev := range rec.snapshot() {
		if ev.kind == "log" && ev.taskID == task1Snap.TaskId {
			task1Logs.Write(ev.logChunk)
		}
	}
	gotLogs := task1Logs.String()
	if !strings.Contains(gotLogs, "[智能体输入] yes") {
		t.Fatalf("expected agent input marker in logs, got %q", gotLogs)
	}
	if strings.Count(gotLogs, "line2\n") != 1 || !strings.Contains(gotLogs, "line3\n") {
		t.Fatalf("expected deduplicated status logs (single line2 + line3), got %q", gotLogs)
	}

	agy.OnToolStart("tc-st-3", "manage_task", `{"Action":"status","TaskId":"task-1"}`, "")
	agy.OnToolEnd("tc-st-3", "manage_task", "line3\nProcess exited with code 0\n", false)
	task1Done, ok := tr.GetTask("task-1")
	if !ok || task1Done.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !task1Done.HasExitCode || task1Done.ExitCode != 0 {
		t.Fatalf("expected task-1 auto-converged to EXITED(0), got %+v", task1Done)
	}

	// 3. kill 将 task-2 收敛为 CANCELLED 并写入 cancelled 时间线事件。
	agy.OnToolStart("tc-kill", "manage_task", `{"Action":"kill","TaskId":"task-2"}`, "")
	agy.OnToolEnd("tc-kill", "manage_task", "Task task-2 killed", false)
	task2Done, ok := tr.GetTask("task-2")
	if !ok || task2Done.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED {
		t.Fatalf("expected task-2 CANCELLED, got %+v", task2Done)
	}
	foundCancelEvent := false
	for _, ev := range rec.snapshot() {
		if ev.kind == "timeline" && ev.taskID == task2Done.TaskId && ev.event.GetKind() == "cancelled" {
			foundCancelEvent = true
		}
	}
	if !foundCancelEvent {
		t.Fatal("expected cancelled timeline event after manage_task(kill)")
	}

	// 4. list 返回空活跃任务集合：仅对账缺失的 EXTERNAL_ASYNC_COMMAND（task-3），不误伤 SCHEDULE_OR_TIMER（sched-keep）。
	agy.OnToolStart("tc-list", "manage_task", `{"Action":"list"}`, "")
	agy.OnToolEnd("tc-list", "manage_task", "No running tasks.", false)

	task3Done, ok := tr.GetTask("task-3")
	if !ok || task3Done.Status != corev1.TaskStatus_TASK_STATUS_EXITED || task3Done.StatusReason != "missing_from_task_list" {
		t.Fatalf("expected task-3 reconciled by list, got %+v", task3Done)
	}
	schedStillActive, ok := tr.GetTask("sched-keep")
	if !ok || schedStillActive.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("expected schedule task untouched by command list reconcile, got %+v", schedStillActive)
	}
}

func TestAgyAdapter_ScheduleOnceTimerCronAndFired(t *testing.T) {
	clk, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	// 1. 一次性计时器（DurationSeconds）。
	agy.OnToolStart("tc-once", "default_api:schedule", `{"DurationSeconds":90,"Prompt":"Check CI pipeline","TimerCondition":"any"}`, "")
	onceSnap, ok := tr.GetTask("tc-once")
	if !ok {
		t.Fatal("expected once_timer schedule task created immediately")
	}
	if onceSnap.Category != corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER ||
		onceSnap.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE ||
		onceSnap.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("unexpected once_timer metadata: %+v", onceSnap)
	}
	meta := onceSnap.GetScheduleMeta()
	if meta.GetKind() != "once_timer" || meta.GetExpression() != "90s" || meta.GetRecurring() || meta.GetNextFireUnixMs() != 1_700_000_090_000 {
		t.Fatalf("unexpected once_timer ScheduleMeta: %+v", meta)
	}
	agy.OnToolEnd("tc-once", "default_api:schedule", "Scheduled timer. TaskId: timer-90", false)
	clk.Advance(90 * time.Second)
	agy.OnScheduleFired("timer-90", "延时提醒已触发", "Check CI pipeline")

	onceAfter, _ := tr.GetTask("timer-90")
	if onceAfter.GetScheduleMeta().GetFireCount() != 1 || onceAfter.Status != corev1.TaskStatus_TASK_STATUS_EXITED {
		t.Fatalf("expected once_timer FireCount=1 and EXITED after firing, got %+v", onceAfter)
	}

	// 2. 周期 Cron 调度（CronExpression + MaxIterations=2 + IsDaemon=true）。
	agy.OnToolStart("tc-cron", "schedule", `{"CronExpression":"*/5 * * * *","Prompt":"Sync release status","MaxIterations":2,"ExactTiming":true,"IsDaemon":true}`, "")
	agy.OnToolEnd("tc-cron", "schedule", `{"taskId":"cron-sync-1","status":"scheduled"}`, false)

	cronSnap, ok := tr.GetTask("cron-sync-1")
	if !ok {
		t.Fatal("expected cron schedule aliased by cron-sync-1")
	}
	cm := cronSnap.GetScheduleMeta()
	if cm.GetKind() != "cron" || cm.GetExpression() != "*/5 * * * *" || !cm.GetRecurring() || !cm.GetDurable() || cm.GetMaxIterations() != 2 {
		t.Fatalf("unexpected cron ScheduleMeta: %+v", cm)
	}

	agy.OnScheduleFired("cron-sync-1", "第 1 次触发", "run 1")
	cronRun1, _ := tr.GetTask("cron-sync-1")
	if cronRun1.GetScheduleMeta().GetFireCount() != 1 || cronRun1.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("expected cron FireCount=1 and still SCHEDULED, got %+v", cronRun1)
	}

	agy.OnScheduleFired("cron-sync-1", "第 2 次触发", "run 2")
	cronRun2, _ := tr.GetTask("cron-sync-1")
	if cronRun2.GetScheduleMeta().GetFireCount() != 2 || cronRun2.Status != corev1.TaskStatus_TASK_STATUS_EXITED {
		t.Fatalf("expected cron FireCount=2 and EXITED at max_iterations, got %+v", cronRun2)
	}

	// 核对事件序列中同时包含 scheduled / confirmed / fired。
	var kinds []string
	for _, ev := range rec.snapshot() {
		if ev.kind == "timeline" && ev.taskID == cronSnap.TaskId {
			kinds = append(kinds, ev.event.GetKind())
		}
	}
	joined := strings.Join(kinds, ",")
	if joined != "scheduled,confirmed,fired,fired" {
		t.Fatalf("expected timeline kinds scheduled,confirmed,fired,fired, got %q", joined)
	}

	// 3. 创建失败的 schedule 应收敛为 FAILED。
	agy.OnToolStart("tc-bad-cron", "schedule", `{"CronExpression":"bad","Prompt":"broken"}`, "")
	agy.OnToolEnd("tc-bad-cron", "schedule", "invalid cron expression", true)
	badSnap, ok := tr.GetTask("tc-bad-cron")
	if !ok || badSnap.Status != corev1.TaskStatus_TASK_STATUS_FAILED {
		t.Fatalf("expected failed schedule to converge to FAILED, got %+v", badSnap)
	}
}

func TestAgyAdapter_SubagentToolsStrictlyIgnored(t *testing.T) {
	clk, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	for _, name := range []string{
		"invoke_subagent",
		"default_api:invoke_subagent",
		"Agent",
		"Task",
		"spawn_subsession",
		"mcp__verdor__spawn_agent",
	} {
		agy.OnToolStart("tc-"+name, name, `{"Prompt":"do research","IsDaemon":true}`, "")
		agy.OnToolDelta("tc-"+name, name, "working...\n", false)
		agy.OnToolEnd("tc-"+name, name, "TaskId: sub-999", false)
	}

	clk.Advance(10 * time.Second)
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers for subagent tools, got %d", got)
	}
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 background task events for subagent tools, got %+v", rec.snapshot())
	}
}

func TestAgyAdapter_OnceTimerAutoFiresAndCancelPreventsFire(t *testing.T) {
	clk, rec, tr, agy := newAgyTestHarness(1_700_000_000_000)
	defer tr.Close()

	// 1. 创建 10 秒一次性定时器：0s 处于 SCHEDULED 且 HasActiveTasks() == true。
	agy.OnToolStart("tc-once-10", "default_api:schedule", `{"DurationSeconds":10,"Prompt":"Check CI job"}`, "")
	agy.OnToolEnd("tc-once-10", "default_api:schedule", "TaskId: timer-10s", false)

	snap0, ok := tr.GetTask("timer-10s")
	if !ok || snap0.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("expected SCHEDULED at 0s, got ok=%v snap=%+v", ok, snap0)
	}
	if !tr.HasActiveTasks() {
		t.Fatal("expected tracker.HasActiveTasks() == true while once_timer is pending")
	}
	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected 1 pending schedule timer, got %d", got)
	}

	// 推进 9s 尚未到期。
	clk.Advance(9 * time.Second)
	if !tr.HasActiveTasks() {
		t.Fatal("expected tracker.HasActiveTasks() == true before 10s elapsed")
	}

	// 推进至 10s：自动触发 OnScheduleFired、写入 fired 事件、状态收敛 EXITED、FireCount==1 且不再阻断休眠。
	clk.Advance(1 * time.Second)
	snap10, ok := tr.GetTask("timer-10s")
	if !ok || snap10.Status != corev1.TaskStatus_TASK_STATUS_EXITED || snap10.GetScheduleMeta().GetFireCount() != 1 {
		t.Fatalf("expected EXITED with FireCount=1 after 10s advance, got ok=%v snap=%+v", ok, snap10)
	}
	if tr.HasActiveTasks() {
		t.Fatal("expected tracker.HasActiveTasks() == false after once_timer auto-fired")
	}
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers after once_timer auto-fired, got %d", got)
	}

	firedCount := 0
	for _, ev := range rec.snapshot() {
		if ev.kind == "timeline" && ev.taskID == snap10.TaskId && ev.event.GetKind() == "fired" {
			firedCount++
		}
	}
	if firedCount != 1 {
		t.Fatalf("expected exactly 1 fired timeline event, got %d", firedCount)
	}

	// 重复调用 OnScheduleFired 必须幂等（不重复递增 FireCount 或补写事件）。
	agy.OnScheduleFired("timer-10s", "duplicate wake", "")
	snapDup, _ := tr.GetTask("timer-10s")
	if snapDup.GetScheduleMeta().GetFireCount() != 1 {
		t.Fatalf("expected idempotent FireCount=1, got %d", snapDup.GetScheduleMeta().GetFireCount())
	}

	// 2. manage_task(kill) 提前取消后，Advance(10s) 绝不误触发。
	agy.OnToolStart("tc-once-kill", "schedule", `{"DurationSeconds":10,"Prompt":"Cancel me"}`, "")
	agy.OnToolEnd("tc-once-kill", "schedule", "TaskId: timer-kill-10s", false)
	if !tr.HasActiveTasks() || clk.PendingTimers() != 1 {
		t.Fatalf("expected active timer-kill-10s with 1 pending timer, active=%v timers=%d", tr.HasActiveTasks(), clk.PendingTimers())
	}

	clk.Advance(3 * time.Second)
	agy.OnToolStart("tc-kill-sched", "manage_task", `{"Action":"kill","TaskId":"timer-kill-10s"}`, "")
	agy.OnToolEnd("tc-kill-sched", "manage_task", "Task timer-kill-10s killed", false)

	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected schedule timer stopped immediately on manage_task(kill), got %d", got)
	}
	if tr.HasActiveTasks() {
		t.Fatal("expected tracker.HasActiveTasks() == false after manage_task(kill)")
	}

	clk.Advance(10 * time.Second)
	killedSnap, ok := tr.GetTask("timer-kill-10s")
	if !ok || killedSnap.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED || killedSnap.GetScheduleMeta().GetFireCount() != 0 {
		t.Fatalf("expected cancelled timer untouched after Advance(10s), got ok=%v snap=%+v", ok, killedSnap)
	}
	for _, ev := range rec.snapshot() {
		if ev.kind == "timeline" && ev.taskID == killedSnap.TaskId && ev.event.GetKind() == "fired" {
			t.Fatalf("cancelled schedule timer must never emit fired event: %+v", ev)
		}
	}

	// 3. Tracker.Close() 自动联动停止挂起的一次性定时器（零泄漏）。
	agy.OnToolStart("tc-once-close", "schedule", `{"DurationSeconds":10,"Prompt":"Close cleanup"}`, "")
	agy.OnToolEnd("tc-once-close", "schedule", "TaskId: timer-close-10s", false)
	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected 1 pending timer before Close, got %d", got)
	}
	tr.Close()
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers after Tracker.Close(), got %d", got)
	}
	beforeAfterClose := len(rec.snapshot())
	clk.Advance(20 * time.Second)
	if len(rec.snapshot()) != beforeAfterClose {
		t.Fatalf("expected 0 events after Tracker.Close() + Advance, got %d new events", len(rec.snapshot())-beforeAfterClose)
	}
}
