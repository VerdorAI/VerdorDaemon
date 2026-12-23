package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestV31MigrationIdempotencyAndTables(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v31_upgrade.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open fresh db failed: %v", err)
	}

	// 模拟 v30 老库状态：删除 v31 新表、created_by_session_id 列与迁移记录，验证升级与重复执行完全幂等。
	if _, err := store.sqlDB.ExecContext(ctx, `
DROP INDEX IF EXISTS idx_schedules_created_by_session;
ALTER TABLE schedules DROP COLUMN created_by_session_id;
DROP TABLE IF EXISTS session_task_timeline_events;
DROP TABLE IF EXISTS session_background_tasks;
DELETE FROM schema_migrations WHERE version = 31;
`); err != nil {
		t.Fatalf("simulate v30 state failed: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close before upgrade failed: %v", err)
	}

	store, err = Open(dbPath)
	if err != nil {
		t.Fatalf("re-open upgraded db failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := runMigrations(ctx, store.sqlDB); err != nil {
		t.Fatalf("re-run runMigrations failed: %v", err)
	}

	var migCount int
	if err := store.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 31 AND name = 'background_tasks_and_schedule_origin'`,
	).Scan(&migCount); err != nil || migCount != 1 {
		t.Fatalf("expected v31 migration record, count=%d err=%v", migCount, err)
	}

	for _, idx := range []string{
		"idx_session_bg_tasks_session_updated",
		"idx_session_bg_tasks_workspace_updated",
		"idx_session_bg_tasks_external_lookup",
		"idx_session_task_events_task_ts",
		"idx_schedules_created_by_session",
	} {
		var cnt int
		if err := store.sqlDB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx,
		).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("expected index %q to exist, count=%d err=%v", idx, cnt, err)
		}
	}
}

func TestBackgroundTaskRepoCRUDAndEventCap(t *testing.T) {
	ctx := context.Background()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open memory db: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. 不存在时返回 ErrNotFound。
	if _, _, err := store.GetBackgroundTask(ctx, "missing"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// 2. Upsert 读写 capabilities_json 与 schedule_json，冲突更新保留首次 created_unix_ms 与 log_rel_path。
	initial := &corev1.BackgroundTaskSummary{
		TaskId:           "bg_task_1",
		SessionId:        "sess_1",
		WorkspaceRoot:    "/ws/alpha",
		Scope:            corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:         corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		LogFormat:        corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
		SourceEngine:     "antigravity",
		ExternalTaskId:   "ext_1",
		ToolCallId:       "tc_1",
		SubagentId:       "sub_1",
		Status:           corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		Title:            "Every 5m health check",
		Command:          "schedule",
		DetectedLocalUrl: "http://localhost:5173",
		Capabilities: &corev1.TaskCapabilities{
			CanRequestAgentStop: true,
		},
		ScheduleMeta: &corev1.TaskScheduleMeta{
			Kind:           "cron",
			Expression:     "*/5 * * * *",
			Timezone:       "Asia/Shanghai",
			PromptSummary:  "Check build",
			Recurring:      true,
			NextFireUnixMs: 5000,
			FireCount:      1,
			MaxIterations:  10,
		},
		LogSizeBytes:  128,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.UpsertBackgroundTask(ctx, initial, "task-logs/sess_1/bg_task_1.log", "epoch_1"); err != nil {
		t.Fatalf("UpsertBackgroundTask initial: %v", err)
	}

	updated := &corev1.BackgroundTaskSummary{
		TaskId:        "bg_task_1",
		SessionId:     "sess_1",
		WorkspaceRoot: "/ws/alpha",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		LogFormat:     corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE,
		SourceEngine:  "antigravity",
		Status:        corev1.TaskStatus_TASK_STATUS_CANCELLED,
		StatusReason:  "user_requested",
		Title:         "Every 5m health check (stopped)",
		Capabilities:  &corev1.TaskCapabilities{},
		ScheduleMeta:  initial.ScheduleMeta,
		LogSizeBytes:  64, // 故意传入更小值，验证单调保高不覆盖 128
		LogTruncated:  true,
		CreatedUnixMs: 9999, // 冲突更新不得覆盖首次 created_unix_ms=1000
		UpdatedUnixMs: 2500,
		FinishedUnixMs: 2500,
	}
	if err := store.UpsertBackgroundTask(ctx, updated, "", ""); err != nil {
		t.Fatalf("UpsertBackgroundTask update: %v", err)
	}

	got, relPath, err := store.GetBackgroundTask(ctx, "bg_task_1")
	if err != nil {
		t.Fatalf("GetBackgroundTask: %v", err)
	}
	if relPath != "task-logs/sess_1/bg_task_1.log" {
		t.Fatalf("expected preserved log_rel_path, got %q", relPath)
	}
	if got.GetCreatedUnixMs() != 1000 || got.GetUpdatedUnixMs() != 2500 || got.GetFinishedUnixMs() != 2500 {
		t.Fatalf("unexpected timestamps: created=%d updated=%d finished=%d", got.CreatedUnixMs, got.UpdatedUnixMs, got.FinishedUnixMs)
	}
	if got.GetLogSizeBytes() != 128 || !got.GetLogTruncated() {
		t.Fatalf("expected log_size=128 truncated=true, got size=%d trunc=%v", got.LogSizeBytes, got.LogTruncated)
	}
	if got.GetDetectedLocalUrl() != "http://localhost:5173" {
		t.Fatalf("expected preserved detected_url, got %q", got.DetectedLocalUrl)
	}
	if got.GetScheduleMeta() == nil || got.GetScheduleMeta().GetExpression() != "*/5 * * * *" || got.GetScheduleMeta().GetMaxIterations() != 10 {
		t.Fatalf("unexpected schedule meta: %+v", got.GetScheduleMeta())
	}

	// 3. 时间线事件写入超过 500 条时自动封顶保留最新 500 条，limit 查询返回最新 N 条并按时间升序。
	for i := 1; i <= 510; i++ {
		if err := store.AppendBackgroundTaskEvent(ctx, "bg_task_1", &corev1.TaskTimelineEvent{
			EventId:         fmt.Sprintf("ev_%03d", i),
			Kind:            "fired",
			Summary:         fmt.Sprintf("tick %d", i),
			TimestampUnixMs: int64(1000 + i),
		}); err != nil {
			t.Fatalf("AppendBackgroundTaskEvent %d: %v", i, err)
		}
	}
	allEvents, err := store.ListBackgroundTaskEvents(ctx, "bg_task_1", 0)
	if err != nil {
		t.Fatalf("ListBackgroundTaskEvents all: %v", err)
	}
	if len(allEvents) != 500 {
		t.Fatalf("expected 500 capped events, got %d", len(allEvents))
	}
	if allEvents[0].GetEventId() != "ev_011" || allEvents[499].GetEventId() != "ev_510" {
		t.Fatalf("unexpected event retention window: first=%s last=%s", allEvents[0].GetEventId(), allEvents[499].GetEventId())
	}
	recent5, err := store.ListBackgroundTaskEvents(ctx, "bg_task_1", 5)
	if err != nil {
		t.Fatalf("ListBackgroundTaskEvents limit=5: %v", err)
	}
	if len(recent5) != 5 || recent5[0].GetEventId() != "ev_506" || recent5[4].GetEventId() != "ev_510" {
		t.Fatalf("expected recent 5 ascending [ev_506..ev_510], got %+v", recent5)
	}

	// 4. DeleteBackgroundTask 级联删除 events 并返回 log_rel_path。
	deletedPath, err := store.DeleteBackgroundTask(ctx, "bg_task_1")
	if err != nil || deletedPath != "task-logs/sess_1/bg_task_1.log" {
		t.Fatalf("DeleteBackgroundTask: path=%q err=%v", deletedPath, err)
	}
	remainingEvents, err := store.ListBackgroundTaskEvents(ctx, "bg_task_1", 0)
	if err != nil || len(remainingEvents) != 0 {
		t.Fatalf("expected cascade delete of events, got len=%d err=%v", len(remainingEvents), err)
	}
	if _, err := store.DeleteBackgroundTask(ctx, "bg_task_1"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on second delete, got %v", err)
	}
}

func TestBackgroundTaskRepoListReconcilePruneAndSessionDelete(t *testing.T) {
	ctx := context.Background()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open memory db: %v", err)
	}
	defer func() { _ = store.Close() }()

	mustUpsert := func(rec *corev1.BackgroundTaskSummary, rel, epoch string) {
		t.Helper()
		if err := store.UpsertBackgroundTask(ctx, rec, rel, epoch); err != nil {
			t.Fatalf("upsert %s: %v", rec.TaskId, err)
		}
	}

	// 旧代际活跃托管任务 -> 应收敛为 EXITED(daemon_restarted)
	mustUpsert(&corev1.BackgroundTaskSummary{
		TaskId:        "old_pty",
		SessionId:     "sess_a",
		WorkspaceRoot: "/ws/1",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Capabilities:  &corev1.TaskCapabilities{CanWriteInput: true, CanResizeViewport: true, CanStopDirectly: true},
		CreatedUnixMs: 100,
		UpdatedUnixMs: 100,
	}, "task-logs/sess_a/old_pty.log", "epoch_old")

	mustUpsert(&corev1.BackgroundTaskSummary{
		TaskId:        "old_acp",
		SessionId:     "sess_a",
		WorkspaceRoot: "/ws/1",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Capabilities:  &corev1.TaskCapabilities{CanStopDirectly: true},
		CreatedUnixMs: 110,
		UpdatedUnixMs: 110,
	}, "task-logs/sess_a/old_acp.log", "epoch_old")

	// 旧代际活跃外部任务与外部定时 -> 应收敛为 UNKNOWN(daemon_restarted)
	mustUpsert(&corev1.BackgroundTaskSummary{
		TaskId:        "old_ext",
		SessionId:     "sess_a",
		WorkspaceRoot: "/ws/1",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Capabilities:  &corev1.TaskCapabilities{CanRequestAgentStop: true},
		CreatedUnixMs: 120,
		UpdatedUnixMs: 120,
	}, "task-logs/sess_a/old_ext.log", "epoch_old")

	mustUpsert(&corev1.BackgroundTaskSummary{
		TaskId:        "old_sched",
		SessionId:     "sess_a",
		WorkspaceRoot: "/ws/1",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
		Status:        corev1.TaskStatus_TASK_STATUS_SCHEDULED,
		Capabilities:  &corev1.TaskCapabilities{CanRequestAgentStop: true},
		CreatedUnixMs: 130,
		UpdatedUnixMs: 130,
	}, "", "epoch_old")

	// 当前代际活跃任务 -> 不得被收敛
	mustUpsert(&corev1.BackgroundTaskSummary{
		TaskId:        "cur_live",
		SessionId:     "sess_a",
		WorkspaceRoot: "/ws/1",
		Scope:         corev1.TaskScope_TASK_SCOPE_SESSION,
		Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
		Capabilities:  &corev1.TaskCapabilities{CanRequestAgentStop: true},
		CreatedUnixMs: 200,
		UpdatedUnixMs: 200,
	}, "task-logs/sess_a/cur_live.log", "epoch_now")

	affected, err := store.ReconcileStaleTasksOnStartup(ctx, "epoch_now")
	if err != nil {
		t.Fatalf("ReconcileStaleTasksOnStartup: %v", err)
	}
	if affected != 4 {
		t.Fatalf("expected 4 reconciled rows, got %d", affected)
	}

	checkStatus := func(id string, wantStatus corev1.TaskStatus, wantReason string, wantAnyCap bool) {
		t.Helper()
		rec, _, err := store.GetBackgroundTask(ctx, id)
		if err != nil {
			t.Fatalf("GetBackgroundTask %s: %v", id, err)
		}
		if rec.GetStatus() != wantStatus || rec.GetStatusReason() != wantReason {
			t.Fatalf("%s: got status=%v reason=%q, want status=%v reason=%q", id, rec.GetStatus(), rec.GetStatusReason(), wantStatus, wantReason)
		}
		caps := rec.GetCapabilities()
		hasCap := caps.GetCanWriteInput() || caps.GetCanResizeViewport() || caps.GetCanStopDirectly() || caps.GetCanRequestAgentStop()
		if hasCap != wantAnyCap {
			t.Fatalf("%s: hasAnyCap=%v, want %v (caps=%+v)", id, hasCap, wantAnyCap, caps)
		}
	}
	checkStatus("old_pty", corev1.TaskStatus_TASK_STATUS_EXITED, "daemon_restarted", false)
	checkStatus("old_acp", corev1.TaskStatus_TASK_STATUS_EXITED, "daemon_restarted", false)
	checkStatus("old_ext", corev1.TaskStatus_TASK_STATUS_UNKNOWN, "daemon_restarted", false)
	checkStatus("old_sched", corev1.TaskStatus_TASK_STATUS_UNKNOWN, "daemon_restarted", false)
	checkStatus("cur_live", corev1.TaskStatus_TASK_STATUS_RUNNING, "", true)

	// ListBackgroundTasks: includeHistorical=false 只返活跃态
	activeOnly, err := store.ListBackgroundTasks(ctx, "sess_a", "", corev1.TaskScope_TASK_SCOPE_UNSPECIFIED, false, 10)
	if err != nil {
		t.Fatalf("ListBackgroundTasks activeOnly: %v", err)
	}
	if len(activeOnly) != 1 || activeOnly[0].GetTaskId() != "cur_live" {
		t.Fatalf("expected only cur_live when includeHistorical=false, got %+v", activeOnly)
	}

	// PruneExcessBackgroundTasks: 保留全部活跃任务，对 4 个终态任务 maxKeep=2 应淘汰最早 2 条并返回日志路径
	// 先确保各终态记录具有明确递增的 updated_unix_ms 顺序。
	for idx, id := range []string{"old_pty", "old_acp", "old_ext", "old_sched"} {
		if _, err := store.sqlDB.ExecContext(ctx, `UPDATE session_background_tasks SET updated_unix_ms = ? WHERE task_id = ?`, 1000+idx*100, id); err != nil {
			t.Fatalf("set updated_unix_ms: %v", err)
		}
	}
	prunedPaths, err := store.PruneExcessBackgroundTasks(ctx, "sess_a", "", 2)
	if err != nil {
		t.Fatalf("PruneExcessBackgroundTasks: %v", err)
	}
	if len(prunedPaths) != 2 {
		t.Fatalf("expected 2 pruned log paths (old_pty, old_acp), got %+v", prunedPaths)
	}
	afterPrune, err := store.ListBackgroundTasks(ctx, "sess_a", "", corev1.TaskScope_TASK_SCOPE_UNSPECIFIED, true, 10)
	if err != nil {
		t.Fatalf("ListBackgroundTasks after prune: %v", err)
	}
	if len(afterPrune) != 3 { // cur_live + old_sched + old_ext
		t.Fatalf("expected 3 remaining tasks (1 active + 2 newest terminal), got %d", len(afterPrune))
	}

	// DeleteSessionBackgroundTasks 返回剩余日志路径并全部清理
	delPaths, err := store.DeleteSessionBackgroundTasks(ctx, "sess_a")
	if err != nil {
		t.Fatalf("DeleteSessionBackgroundTasks: %v", err)
	}
	if len(delPaths) != 2 { // cur_live + old_ext (old_sched has empty path)
		t.Fatalf("expected 2 non-empty log paths on session delete, got %+v", delPaths)
	}
	afterDel, err := store.ListBackgroundTasks(ctx, "sess_a", "", corev1.TaskScope_TASK_SCOPE_UNSPECIFIED, true, 10)
	if err != nil || len(afterDel) != 0 {
		t.Fatalf("expected 0 tasks after DeleteSessionBackgroundTasks, got len=%d err=%v", len(afterDel), err)
	}
}

func TestAutomationScheduleCreatedBySessionAndThreeWayLink(t *testing.T) {
	ctx := context.Background()
	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open memory db: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. 通过 created_by_session_id 关联的默认 new_session 计划
	sCreated, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:         "sched_created",
		Enabled:            true,
		Title:              "Created in chat",
		TriggerKind:        contracts.AutomationTriggerTime,
		SessionMode:        contracts.AutomationSessionModeNew,
		CreatedBySessionID: "sess_target",
		CreatedUnixMs:      1000,
		UpdatedUnixMs:      1000,
	})
	if err != nil {
		t.Fatalf("create sched_created: %v", err)
	}
	if sCreated.CreatedBySessionID != "sess_target" {
		t.Fatalf("expected created_by_session_id='sess_target', got %q", sCreated.CreatedBySessionID)
	}

	// UpdateAutomationSchedule 不得覆盖既有 created_by_session_id
	sCreated.Title = "Updated Title"
	sCreated.CreatedBySessionID = "should_not_overwrite"
	sUpdated, err := store.UpdateAutomationSchedule(ctx, *sCreated, 1)
	if err != nil {
		t.Fatalf("update sched_created: %v", err)
	}
	if sUpdated.CreatedBySessionID != "sess_target" {
		t.Fatalf("UpdateAutomationSchedule overwrote created_by_session_id: got %q", sUpdated.CreatedBySessionID)
	}

	// 2. 通过 target_session_id 关联的计划
	if _, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:      "sched_target",
		Enabled:         true,
		Title:           "Targeted at session",
		TriggerKind:     contracts.AutomationTriggerManual,
		SessionMode:     contracts.AutomationSessionModeExisting,
		TargetSessionID: "sess_target",
		CreatedUnixMs:   2000,
		UpdatedUnixMs:   2000,
	}); err != nil {
		t.Fatalf("create sched_target: %v", err)
	}

	// 3. 通过 schedule_runs / automation_run_sessions 关联的计划
	if _, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:    "sched_run_linked",
		Enabled:       true,
		Title:         "Ran in session",
		TriggerKind:   contracts.AutomationTriggerManual,
		SessionMode:   contracts.AutomationSessionModeNew,
		CreatedUnixMs: 3000,
		UpdatedUnixMs: 3000,
	}); err != nil {
		t.Fatalf("create sched_run_linked: %v", err)
	}
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO schedule_runs (
	run_id, schedule_id, schedule_revision, source, trigger_key,
	triggered_unix_ms, state, session_id, started_unix_ms
) VALUES ('run_1', 'sched_run_linked', 1, 'manual', 'k1', 3100, 'succeeded', '', 3100)`); err != nil {
		t.Fatalf("insert run_1: %v", err)
	}
	if err := store.BindAutomationRunSession(ctx, "run_1", "sess_target"); err != nil {
		t.Fatalf("BindAutomationRunSession: %v", err)
	}

	// 4. 不相关计划 + 已逻辑删除计划（均不得命中）
	if _, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:         "sched_unrelated",
		Enabled:            true,
		Title:              "Other",
		TriggerKind:        contracts.AutomationTriggerManual,
		CreatedBySessionID: "sess_other",
		CreatedUnixMs:      4000,
		UpdatedUnixMs:      4000,
	}); err != nil {
		t.Fatalf("create sched_unrelated: %v", err)
	}
	if _, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:         "sched_deleted",
		Enabled:            true,
		Title:              "Deleted",
		TriggerKind:        contracts.AutomationTriggerManual,
		CreatedBySessionID: "sess_target",
		CreatedUnixMs:      5000,
		UpdatedUnixMs:      5000,
	}); err != nil {
		t.Fatalf("create sched_deleted: %v", err)
	}
	if err := store.DeleteAutomationSchedule(ctx, "sched_deleted", 1, 5500); err != nil {
		t.Fatalf("delete sched_deleted: %v", err)
	}

	linked, err := store.ListSessionLinkedAutomationSchedules(ctx, "sess_target")
	if err != nil {
		t.Fatalf("ListSessionLinkedAutomationSchedules: %v", err)
	}
	if len(linked) != 3 {
		t.Fatalf("expected 3 linked schedules, got %d: %+v", len(linked), linked)
	}
	gotIDs := map[string]bool{}
	for _, s := range linked {
		gotIDs[s.ScheduleID] = true
	}
	for _, want := range []string{"sched_created", "sched_target", "sched_run_linked"} {
		if !gotIDs[want] {
			t.Fatalf("missing expected linked schedule %q in %+v", want, gotIDs)
		}
	}
}
