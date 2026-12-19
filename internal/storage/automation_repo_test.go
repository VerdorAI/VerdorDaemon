package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func openAutomationTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	store, err := Open(filepath.Join(t.TempDir(), "automation.sqlite3"))
	if err != nil {
		t.Fatalf("Open sqlite store failed: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func fixedIntervalNextCalc(interval time.Duration) func(contracts.AutomationSchedule, time.Time) (int64, error) {
	return func(sched contracts.AutomationSchedule, after time.Time) (int64, error) {
		intervalMs := interval.Milliseconds()
		anchor := sched.AnchorUnixMs
		if anchor <= 0 {
			anchor = sched.CreatedUnixMs
		}
		afterMs := after.UTC().UnixMilli()
		if afterMs < anchor {
			return anchor, nil
		}
		steps := (afterMs-anchor)/intervalMs + 1
		return anchor + steps*intervalMs, nil
	}
}

func TestV29AutomationMigrationIdempotencyAndUpgrade(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v29_upgrade.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open fresh db failed: %v", err)
	}

	// 回退至模拟 v28 状态：移除 v29 表与迁移记录。
	for _, stmt := range []string{
		`DROP TABLE IF EXISTS automation_run_sessions;`,
		`DROP TABLE IF EXISTS automation_attempts;`,
		`DROP TABLE IF EXISTS schedule_runs;`,
		`DROP TABLE IF EXISTS automation_events;`,
		`DROP TABLE IF EXISTS schedules;`,
		`DELETE FROM schema_migrations WHERE version = 29;`,
	} {
		if _, err := store.sqlDB.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("prepare v28 state (%s): %v", stmt, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close before v29 upgrade: %v", err)
	}

	// 重新打开触发 v29 升级，并二次运行 runMigrations 验证幂等性。
	store, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen for v29 upgrade failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := runMigrations(ctx, store.sqlDB); err != nil {
		t.Fatalf("idempotent re-runMigrations failed: %v", err)
	}

	var v29Count int
	if err := store.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 29 AND name = 'automation_schedules_and_runs'`,
	).Scan(&v29Count); err != nil || v29Count != 1 {
		t.Fatalf("v29 migration record missing: count=%d err=%v", v29Count, err)
	}

	expectedIndexes := []string{
		"idx_schedules_due",
		"idx_schedules_due_scan",
		"idx_automation_events_pending",
		"idx_schedule_runs_active",
		"idx_schedule_runs_retry_due",
		"idx_schedule_runs_schedule_started",
		"idx_schedule_runs_session_turn",
		"idx_automation_run_sessions_session",
	}
	for _, idx := range expectedIndexes {
		var count int
		if err := store.sqlDB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx,
		).Scan(&count); err != nil || count != 1 {
			t.Fatalf("expected index %q missing: count=%d err=%v", idx, count, err)
		}
	}
}

func TestAutomationScheduleCRUDRevisionConflictAndLogicalDelete(t *testing.T) {
	ctx := context.Background()
	store := openAutomationTestStore(t)
	baseTime := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)

	created, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:      "sched_crud_1",
		Enabled:         true,
		Title:           "每日晨报",
		TriggerKind:     contracts.AutomationTriggerTime,
		TriggerConfig:   contracts.AutomationTriggerConfig{Time: &contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 600, Timezone: "UTC"}},
		Timezone:        "UTC",
		AnchorUnixMs:    baseTime.UnixMilli(),
		NextUnixMs:      baseTime.UnixMilli(),
		ProjectID:       "proj_1",
		InstructionText: "生成每日摘要",
		MaxRetries:      2,
		CreatedUnixMs:   baseTime.UnixMilli(),
		UpdatedUnixMs:   baseTime.UnixMilli(),
	})
	if err != nil {
		t.Fatalf("CreateAutomationSchedule failed: %v", err)
	}
	if created.Revision != 1 {
		t.Fatalf("expected revision=1, got %d", created.Revision)
	}

	// 认领并制造 1 条 retry_wait 运行与 1 条 pending 事件（均归属 rev=1）。
	claimed, _, err := store.ClaimDueAutomationWork(ctx, baseTime.Add(5*time.Second), 5, 2, 5*time.Minute, fixedIntervalNextCalc(10*time.Minute))
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected 1 claimed run, got len=%d err=%v", len(claimed), err)
	}
	runID := claimed[0].RunID
	if err := store.MarkAutomationRunRetryWait(ctx, runID, 1, "rate_limited", "429", baseTime.Add(2*time.Minute).UnixMilli(), baseTime.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatalf("MarkAutomationRunRetryWait failed: %v", err)
	}
	if _, _, err := store.EnqueueAutomationEvent(ctx, contracts.AutomationEvent{
		ScheduleID: "sched_crud_1",
		Revision:   1,
		Source:     contracts.AutomationTriggerManual,
		TriggerKey: "req_rev1",
	}); err != nil {
		t.Fatalf("EnqueueAutomationEvent failed: %v", err)
	}

	// 更新计划暂停（rev 1 -> 2）：应作废 rev 1 的 pending 事件并取消 rev 1 的 retry_wait。
	created.Enabled = false
	created.Title = "每日晨报（已暂停）"
	updated, err := store.UpdateAutomationSchedule(ctx, *created, 1)
	if err != nil {
		t.Fatalf("UpdateAutomationSchedule failed: %v", err)
	}
	if updated.Revision != 2 || updated.Enabled {
		t.Fatalf("unexpected updated schedule: %+v", updated)
	}

	// 使用过期的 rev=1 再次更新应返回乐观锁冲突（ErrPreconditionFailed）。
	if _, err := store.UpdateAutomationSchedule(ctx, *created, 1); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on stale revision, got %v", err)
	}
	// 不存在的计划应返回 ErrNotFound。
	if _, err := store.UpdateAutomationSchedule(ctx, contracts.AutomationSchedule{ScheduleID: "missing", TriggerKind: contracts.AutomationTriggerTime}, 1); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing schedule, got %v", err)
	}

	// 验证旧 retry_wait 已被自动取消、旧 pending 事件已被作废。
	gotRun, _, err := store.GetAutomationRun(ctx, runID)
	if err != nil {
		t.Fatalf("GetAutomationRun failed: %v", err)
	}
	if gotRun.State != contracts.AutomationRunStateCancelled || gotRun.ReasonCode != "schedule_paused" {
		t.Fatalf("expected retry_wait cancelled with schedule_paused, got state=%q reason=%q", gotRun.State, gotRun.ReasonCode)
	}
	pendingCnt, err := store.CountPendingAutomationEvents(ctx, "sched_crud_1")
	if err != nil || pendingCnt != 0 {
		t.Fatalf("expected 0 pending events after update, got %d err=%v", pendingCnt, err)
	}

	// 关联一个真实会话，验证逻辑删除计划绝不级联删除会话或运行历史。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_auto_keep_1",
		Title:         "自动化生成会话",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
		CreatedUnixMs: baseTime.UnixMilli(),
		UpdatedUnixMs: baseTime.UnixMilli(),
	}); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	if err := store.BindAutomationRunSession(ctx, runID, "sess_auto_keep_1"); err != nil {
		t.Fatalf("BindAutomationRunSession failed: %v", err)
	}

	// 使用过期版本删除应冲突，使用正确版本 rev=2 逻辑删除成功。
	if err := store.DeleteAutomationSchedule(ctx, "sched_crud_1", 1, baseTime.Add(time.Minute).UnixMilli()); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on stale delete, got %v", err)
	}
	if err := store.DeleteAutomationSchedule(ctx, "sched_crud_1", 2, baseTime.Add(time.Minute).UnixMilli()); err != nil {
		t.Fatalf("DeleteAutomationSchedule failed: %v", err)
	}
	if _, err := store.GetAutomationSchedule(ctx, "sched_crud_1", false); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after logical delete, got %v", err)
	}
	deletedSched, err := store.GetAutomationSchedule(ctx, "sched_crud_1", true)
	if err != nil || deletedSched.DeletedUnixMs == 0 || deletedSched.Enabled || deletedSched.NextUnixMs != 0 {
		t.Fatalf("unexpected logical deleted schedule: %+v err=%v", deletedSched, err)
	}

	// 用户会话与运行历史均完好无损。
	if _, err := store.GetSession(ctx, "sess_auto_keep_1"); err != nil {
		t.Fatalf("user session must survive schedule deletion: %v", err)
	}
	isOrig, err := store.IsAutomationOriginatedSession(ctx, "sess_auto_keep_1")
	if err != nil || !isOrig {
		t.Fatalf("expected IsAutomationOriginatedSession=true, got %v err=%v", isOrig, err)
	}
	runs, _, err := store.ListAutomationRuns(ctx, contracts.AutomationRunFilter{ScheduleID: "sched_crud_1"})
	if err != nil || len(runs) != 1 || runs[0].RunID != runID {
		t.Fatalf("run history must survive schedule deletion: runs=%+v err=%v", runs, err)
	}
}

func TestAutomationClaimConcurrentRaceAndRollbackPreservesCursor(t *testing.T) {
	ctx := context.Background()
	store := openAutomationTestStore(t)
	dueAt := time.Date(2026, 12, 20, 9, 0, 3, 0, time.UTC)

	_, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:    "sched_race",
		Enabled:       true,
		Title:         "并发竞态测试",
		TriggerKind:   contracts.AutomationTriggerTime,
		TriggerConfig: contracts.AutomationTriggerConfig{Time: &contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 3600, Timezone: "UTC"}},
		AnchorUnixMs:  dueAt.UnixMilli(),
		NextUnixMs:    dueAt.UnixMilli(),
		CreatedUnixMs: dueAt.UnixMilli(),
		UpdatedUnixMs: dueAt.UnixMilli(),
	})
	if err != nil {
		t.Fatalf("CreateAutomationSchedule failed: %v", err)
	}

	// 1. 模拟事务回滚必须保留原始游标且无残留运行行。
	tx, err := store.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin rollback test tx: %v", err)
	}
	if err := advanceScheduleCursorTx(ctx, tx, "sched_race", 1, dueAt.UnixMilli(), dueAt.Add(time.Hour).UnixMilli()); err != nil {
		t.Fatalf("advanceScheduleCursorTx in rollback test: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback tx: %v", err)
	}
	afterRollback, err := store.GetAutomationSchedule(ctx, "sched_race", false)
	if err != nil || afterRollback.NextUnixMs != dueAt.UnixMilli() {
		t.Fatalf("rollback must preserve original cursor %d, got %d err=%v", dueAt.UnixMilli(), afterRollback.NextUnixMs, err)
	}

	// 2. 8 个并发认领者竞争同一到期时刻，最终仅产出 1 条 schedule_runs。
	const workers = 8
	var (
		wg           sync.WaitGroup
		mu           sync.Mutex
		totalClaimed []contracts.AutomationRun
		errs         []error
	)
	now := dueAt.Add(2 * time.Second)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claimed, _, claimErr := store.ClaimDueAutomationWork(ctx, now, 5, 4, 5*time.Minute, fixedIntervalNextCalc(time.Hour))
			mu.Lock()
			defer mu.Unlock()
			if claimErr != nil {
				errs = append(errs, claimErr)
			}
			totalClaimed = append(totalClaimed, claimed...)
		}()
	}
	wg.Wait()

	if len(errs) != 0 {
		t.Fatalf("unexpected concurrent claim errors: %v", errs)
	}
	if len(totalClaimed) != 1 {
		t.Fatalf("expected strictly 1 claimed run across %d concurrent claimers, got %d", workers, len(totalClaimed))
	}
	runs, _, err := store.ListAutomationRuns(ctx, contracts.AutomationRunFilter{ScheduleID: "sched_race"})
	if err != nil || len(runs) != 1 {
		t.Fatalf("expected strictly 1 schedule_runs row in DB, got %d err=%v", len(runs), err)
	}
	afterClaim, err := store.GetAutomationSchedule(ctx, "sched_race", false)
	if err != nil || afterClaim.NextUnixMs != dueAt.Add(time.Hour).UnixMilli() {
		t.Fatalf("expected cursor advanced to %d, got %d err=%v", dueAt.Add(time.Hour).UnixMilli(), afterClaim.NextUnixMs, err)
	}
}

func TestAutomationZeroWriteFastPathAndQueryPlanWith1000NonDueSchedules(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "zero_write_1000.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open sqlite failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	futureBase := now.Add(time.Hour).UnixMilli()

	// 批量写入 1,000 条未到期定时计划。
	tx, err := store.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin bulk insert tx: %v", err)
	}
	stmt, err := tx.PrepareContext(ctx, `
INSERT INTO schedules (
	id, revision, enabled, title, trigger_kind, trigger_config_json,
	rule_expr, timezone, anchor_unix_ms, next_unix_ms,
	session_mode, target_session_id, project_id, workspace_root,
	harness_kind, provider_id, account_id, model_provider, model_id,
	instruction_text, max_retries, busy_policy,
	created_unix_ms, updated_unix_ms, deleted_unix_ms
) VALUES (?, 1, 1, ?, 'time', '{}', '', 'UTC', ?, ?, 'new_session', '', 'proj', '', 0, '', '', '', '', 'noop', 2, 'skip', ?, ?, 0)`)
	if err != nil {
		t.Fatalf("prepare bulk insert: %v", err)
	}
	for i := 0; i < 1000; i++ {
		nextMs := futureBase + int64(i)*1000
		if _, err := stmt.ExecContext(ctx, fmt.Sprintf("sched_%04d", i), "future", nextMs, nextMs, now.UnixMilli(), now.UnixMilli()); err != nil {
			t.Fatalf("insert schedule %d: %v", i, err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit bulk insert: %v", err)
	}

	// 1. 验证 EXPLAIN QUERY PLAN 命中 idx_schedules_due（无全表扫描、无临时排序）。
	rows, err := store.sqlDB.QueryContext(ctx, `
EXPLAIN QUERY PLAN
SELECT id FROM schedules
WHERE enabled = 1 AND deleted_unix_ms = 0 AND next_unix_ms > 0 AND next_unix_ms <= ?
ORDER BY next_unix_ms ASC, id ASC
LIMIT 10`, now.UnixMilli())
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed: %v", err)
	}
	var planLines []string
	for rows.Next() {
		var (
			id, parent, notused int
			detail              string
		)
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			_ = rows.Close()
			t.Fatalf("scan query plan: %v", err)
		}
		planLines = append(planLines, detail)
	}
	_ = rows.Close()
	planText := strings.Join(planLines, " | ")
	if !strings.Contains(planText, "idx_schedules_due") {
		t.Fatalf("expected EXPLAIN QUERY PLAN to use idx_schedules_due, got: %s", planText)
	}
	if strings.Contains(strings.ToUpper(planText), "USE TEMP B-TREE") {
		t.Fatalf("expected EXPLAIN QUERY PLAN without temp B-tree sort, got: %s", planText)
	}

	// 2. 用独立只读连接读取 PRAGMA data_version，并结合主连接 total_changes() 验证 10 次核对写盘次数严格为 0。
	observerDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open observer sqlite conn: %v", err)
	}
	defer func() { _ = observerDB.Close() }()

	var versionBefore, changesBefore int64
	if err := observerDB.QueryRowContext(ctx, `PRAGMA data_version;`).Scan(&versionBefore); err != nil {
		t.Fatalf("read PRAGMA data_version before: %v", err)
	}
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT total_changes();`).Scan(&changesBefore); err != nil {
		t.Fatalf("read total_changes before: %v", err)
	}

	for i := 0; i < 10; i++ {
		claimed, skipped, claimErr := store.ClaimDueAutomationWork(ctx, now.Add(time.Duration(i)*time.Second), 10, 2, 5*time.Minute, fixedIntervalNextCalc(time.Minute))
		if claimErr != nil {
			t.Fatalf("ClaimDueAutomationWork #%d failed: %v", i, claimErr)
		}
		if len(claimed) != 0 || len(skipped) != 0 {
			t.Fatalf("expected 0 claimed/skipped for non-due schedules, got claimed=%d skipped=%d", len(claimed), len(skipped))
		}
	}

	var versionAfter, changesAfter int64
	if err := observerDB.QueryRowContext(ctx, `PRAGMA data_version;`).Scan(&versionAfter); err != nil {
		t.Fatalf("read PRAGMA data_version after: %v", err)
	}
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT total_changes();`).Scan(&changesAfter); err != nil {
		t.Fatalf("read total_changes after: %v", err)
	}
	if versionAfter != versionBefore {
		t.Fatalf("expected PRAGMA data_version unchanged (0 writes), before=%d after=%d", versionBefore, versionAfter)
	}
	if changesAfter != changesBefore {
		t.Fatalf("expected 0 row mutations on non-due poll, before=%d after=%d", changesBefore, changesAfter)
	}
}

func TestAutomationSleepCatchUpAndMissedMerge(t *testing.T) {
	ctx := context.Background()
	store := openAutomationTestStore(t)
	anchor := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)

	// 场景 A：休眠跨过 6 个 10 分钟周期（08:00..08:50 超窗 + 09:00 仍在 5m 宽限内），09:02 唤醒。
	_, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:    "sched_sleep_catchup",
		Enabled:       true,
		Title:         "每10分钟巡检",
		TriggerKind:   contracts.AutomationTriggerTime,
		TriggerConfig: contracts.AutomationTriggerConfig{Time: &contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 600, Timezone: "UTC"}},
		AnchorUnixMs:  anchor.UnixMilli(),
		NextUnixMs:    anchor.UnixMilli(),
		CreatedUnixMs: anchor.UnixMilli(),
		UpdatedUnixMs: anchor.UnixMilli(),
	})
	if err != nil {
		t.Fatalf("CreateAutomationSchedule failed: %v", err)
	}

	wakeAt := anchor.Add(62 * time.Minute) // 09:02:00
	claimed, terminals, err := store.ClaimDueAutomationWork(ctx, wakeAt, 5, 2, 5*time.Minute, fixedIntervalNextCalc(10*time.Minute))
	if err != nil {
		t.Fatalf("ClaimDueAutomationWork failed: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("expected at most 1 catch-up run, got %d", len(claimed))
	}
	if claimed[0].ScheduledUnixMs != anchor.Add(60*time.Minute).UnixMilli() {
		t.Fatalf("expected catch-up scheduled_unix_ms=09:00:00 (%d), got %d",
			anchor.Add(60*time.Minute).UnixMilli(), claimed[0].ScheduledUnixMs)
	}
	if len(terminals) != 1 || terminals[0].State != contracts.AutomationRunStateMissed || terminals[0].ReasonCode != "late_grace_exceeded" {
		t.Fatalf("expected 1 merged missed record, got %+v", terminals)
	}
	updated, err := store.GetAutomationSchedule(ctx, "sched_sleep_catchup", false)
	if err != nil || updated.NextUnixMs != anchor.Add(70*time.Minute).UnixMilli() {
		t.Fatalf("expected next_unix_ms advanced to 09:10:00 (%d), got %d err=%v",
			anchor.Add(70*time.Minute).UnixMilli(), updated.NextUnixMs, err)
	}

	// 场景 B：一次性 at 计划超窗唤醒，记 1 条 missed 且清空 next_unix_ms 为 0。
	_, err = store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:    "sched_oneshot_missed",
		Enabled:       true,
		Title:         "一次性任务",
		TriggerKind:   contracts.AutomationTriggerTime,
		TriggerConfig: contracts.AutomationTriggerConfig{Time: &contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleAt, AtUnixMs: anchor.UnixMilli(), Timezone: "UTC"}},
		AnchorUnixMs:  anchor.UnixMilli(),
		NextUnixMs:    anchor.UnixMilli(),
		CreatedUnixMs: anchor.UnixMilli(),
		UpdatedUnixMs: anchor.UnixMilli(),
	})
	if err != nil {
		t.Fatalf("create oneshot failed: %v", err)
	}
	claimedB, terminalsB, err := store.ClaimDueAutomationWork(ctx, wakeAt, 5, 4, 5*time.Minute, fixedIntervalNextCalc(10*time.Minute))
	if err != nil {
		t.Fatalf("claim oneshot failed: %v", err)
	}
	if len(claimedB) != 0 || len(terminalsB) != 1 || terminalsB[0].State != contracts.AutomationRunStateMissed {
		t.Fatalf("expected 0 claimed and 1 missed for expired oneshot, got claimed=%d terminals=%+v", len(claimedB), terminalsB)
	}
	oneshotAfter, err := store.GetAutomationSchedule(ctx, "sched_oneshot_missed", false)
	if err != nil || oneshotAfter.NextUnixMs != 0 {
		t.Fatalf("expected oneshot next_unix_ms=0, got %d err=%v", oneshotAfter.NextUnixMs, err)
	}
}

func TestAutomationFairQuotaRetryEventTimeAndOverlap(t *testing.T) {
	ctx := context.Background()
	store := openAutomationTestStore(t)
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)

	// 准备 3 条不同计划：1 条等待重试、1 条有 pending 事件、1 条到期时间计划。
	for _, id := range []string{"s_retry", "s_event", "s_time"} {
		nextMs := int64(0)
		if id == "s_time" {
			nextMs = now.Add(-10 * time.Second).UnixMilli()
		}
		_, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
			ScheduleID:    id,
			Enabled:       true,
			Title:         id,
			TriggerKind:   contracts.AutomationTriggerTime,
			TriggerConfig: contracts.AutomationTriggerConfig{Time: &contracts.AutomationTimeRule{Kind: contracts.AutomationTimeRuleEvery, EverySeconds: 600, Timezone: "UTC"}},
			AnchorUnixMs:  now.Add(-10 * time.Second).UnixMilli(),
			NextUnixMs:    nextMs,
			CreatedUnixMs: now.Add(-time.Hour).UnixMilli(),
			UpdatedUnixMs: now.Add(-time.Hour).UnixMilli(),
		})
		if err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	// s_retry 先通过手动事件产生 1 条 run，再置入到期 retry_wait。
	if _, _, err := store.EnqueueAutomationEvent(ctx, contracts.AutomationEvent{
		ScheduleID: "s_retry", Revision: 1, Source: contracts.AutomationTriggerManual, TriggerKey: "init_retry",
	}); err != nil {
		t.Fatalf("enqueue init_retry: %v", err)
	}
	c0, _, err := store.ClaimDueAutomationWork(ctx, now.Add(-2*time.Minute), 1, 2, 5*time.Minute, fixedIntervalNextCalc(10*time.Minute))
	if err != nil || len(c0) != 1 {
		t.Fatalf("claim init_retry failed: len=%d err=%v", len(c0), err)
	}
	if err := store.MarkAutomationRunRetryWait(ctx, c0[0].RunID, 1, "transient", "temp", now.Add(-time.Second).UnixMilli(), now.Add(-time.Minute).UnixMilli()); err != nil {
		t.Fatalf("MarkAutomationRunRetryWait: %v", err)
	}

	// s_event 入箱 2 条事件（确保不能饿死 s_time）。
	for i := 0; i < 2; i++ {
		if _, _, err := store.EnqueueAutomationEvent(ctx, contracts.AutomationEvent{
			ScheduleID: "s_event", Revision: 1, Source: contracts.AutomationTriggerWebhook, TriggerKey: fmt.Sprintf("wh_%d", i),
		}); err != nil {
			t.Fatalf("enqueue wh_%d: %v", i, err)
		}
	}

	// maxGlobalActive=3, limit=3 -> 公平轮询应三类各认领 1 条（s_retry 升级 attempt_no=2，s_event，s_time）。
	claimed, _, err := store.ClaimDueAutomationWork(ctx, now, 3, 3, 5*time.Minute, fixedIntervalNextCalc(10*time.Minute))
	if err != nil {
		t.Fatalf("fair claim failed: %v", err)
	}
	if len(claimed) != 3 {
		t.Fatalf("expected 3 fair-claimed runs, got %d: %+v", len(claimed), claimed)
	}
	bySched := map[string]contracts.AutomationRun{}
	for _, r := range claimed {
		bySched[r.ScheduleID] = r
	}
	if bySched["s_retry"].AttemptNo != 2 || bySched["s_event"].Source != contracts.AutomationTriggerWebhook || bySched["s_time"].Source != contracts.AutomationTriggerTime {
		t.Fatalf("unexpected fair allocation result: %+v", bySched)
	}

	// 验证同计划重入保护：s_time 仍处于 claimed，10 分钟后再核对应记录 skipped(overlap_active) 且推进游标。
	claimedOverlap, terminalsOverlap, err := store.ClaimDueAutomationWork(ctx, now.Add(10*time.Minute), 5, 6, 5*time.Minute, fixedIntervalNextCalc(10*time.Minute))
	if err != nil {
		t.Fatalf("overlap claim failed: %v", err)
	}
	if len(claimedOverlap) != 0 {
		t.Fatalf("expected 0 claimed while schedules remain active, got %d", len(claimedOverlap))
	}
	foundTimeSkip := false
	for _, r := range terminalsOverlap {
		if r.ScheduleID == "s_time" && r.State == contracts.AutomationRunStateSkipped && r.ReasonCode == "overlap_active" {
			foundTimeSkip = true
		}
	}
	if !foundTimeSkip {
		t.Fatalf("expected overlap_active skipped run for s_time, got %+v", terminalsOverlap)
	}
}

func TestAutomationStateMachineGuardsLateComponentReceiptAndGitBaseline(t *testing.T) {
	ctx := context.Background()
	store := openAutomationTestStore(t)
	now := time.Date(2026, 12, 20, 11, 0, 0, 0, time.UTC)

	sched, err := store.CreateAutomationSchedule(ctx, contracts.AutomationSchedule{
		ScheduleID:  "sched_sm",
		Enabled:     true,
		Title:       "Git 触发计划",
		TriggerKind: contracts.AutomationTriggerGit,
		TriggerConfig: contracts.AutomationTriggerConfig{
			Git: &contracts.AutomationGitTrigger{RepoID: "repo_1", Branch: "main", LastSeenOID: "aaa111"},
		},
		CreatedUnixMs: now.UnixMilli(),
		UpdatedUnixMs: now.UnixMilli(),
	})
	if err != nil {
		t.Fatalf("create git schedule: %v", err)
	}

	// UpdateAutomationGitBaseline 原子推进基线并落箱（且不递增 revision）。
	changed, err := store.UpdateAutomationGitBaseline(ctx, sched.ScheduleID, 1, "main", "bbb222", &contracts.AutomationEvent{
		Source:         contracts.AutomationTriggerGit,
		TriggerKey:     "git:repo_1:refs/heads/main:bbb222",
		PayloadSummary: "main -> bbb222",
	})
	if err != nil || !changed {
		t.Fatalf("UpdateAutomationGitBaseline failed: changed=%v err=%v", changed, err)
	}
	// 相同 OID 幂等返回 false。
	changedAgain, err := store.UpdateAutomationGitBaseline(ctx, sched.ScheduleID, 1, "main", "bbb222", nil)
	if err != nil || changedAgain {
		t.Fatalf("expected idempotent false on same OID, got changed=%v err=%v", changedAgain, err)
	}

	claimed, _, err := store.ClaimDueAutomationWork(ctx, now, 2, 2, 5*time.Minute, nil)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim git event failed: len=%d err=%v", len(claimed), err)
	}
	runID := claimed[0].RunID

	// 最后可撤销点：claimed -> dispatching。
	ok, reason, err := store.TransitionAutomationRunDispatching(ctx, runID, 1, 1, fmt.Sprintf("auto:%s:1", runID), now.UnixMilli())
	if err != nil || !ok || reason != "" {
		t.Fatalf("TransitionAutomationRunDispatching failed: ok=%v reason=%q err=%v", ok, reason, err)
	}

	// 幂等会话绑定：同对可重复，不同 session 冲突报错。
	if err := store.BindAutomationRunSession(ctx, runID, "sess_git_1"); err != nil {
		t.Fatalf("BindAutomationRunSession first: %v", err)
	}
	if err := store.BindAutomationRunSession(ctx, runID, "sess_git_1"); err != nil {
		t.Fatalf("BindAutomationRunSession idempotent repeat: %v", err)
	}
	if err := store.BindAutomationRunSession(ctx, runID, "sess_git_2"); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on second session bind, got %v", err)
	}

	// 提交命令回执后运行进入 running；此时投递组件报告 succeeded 绝不能把业务运行改成 succeeded。
	if err := store.MarkAutomationRunSubmitted(ctx, runID, 1, "sess_git_1", "turn_1", now.Add(time.Second).UnixMilli()); err != nil {
		t.Fatalf("MarkAutomationRunSubmitted failed: %v", err)
	}
	if err := store.RecordAutomationComponentResult(ctx, runID, 1, contracts.AutomationRunStateSucceeded, "", "delivery done", now.Add(2*time.Second).UnixMilli()); err != nil {
		t.Fatalf("RecordAutomationComponentResult on running failed: %v", err)
	}
	runningRec, _, err := store.GetAutomationRun(ctx, runID)
	if err != nil || runningRec.State != contracts.AutomationRunStateRunning {
		t.Fatalf("delivery component succeeded must keep business run in running, got %q err=%v", runningRec.State, err)
	}

	// 通过 session+turn 反查命中。
	foundByTurn, err := store.FindAutomationRunBySessionTurn(ctx, "sess_git_1", "turn_1")
	if err != nil || foundByTurn == nil || foundByTurn.RunID != runID {
		t.Fatalf("FindAutomationRunBySessionTurn mismatch: got=%+v err=%v", foundByTurn, err)
	}

	// 回合终态落定 succeeded；之后迟到的组件 failed 回执或二次终态调用均不得覆写！
	updatedTerminal, err := store.MarkAutomationRunTerminal(ctx, runID, 1, contracts.AutomationRunStateSucceeded, "", "turn completed", now.Add(5*time.Second).UnixMilli())
	if err != nil || !updatedTerminal {
		t.Fatalf("MarkAutomationRunTerminal failed: updated=%v err=%v", updatedTerminal, err)
	}
	if err := store.RecordAutomationComponentResult(ctx, runID, 1, contracts.AutomationRunStateFailed, "late_timeout", "late", now.Add(10*time.Second).UnixMilli()); err != nil {
		t.Fatalf("late RecordAutomationComponentResult returned err: %v", err)
	}
	overwrote, err := store.MarkAutomationRunTerminal(ctx, runID, 1, contracts.AutomationRunStateFailed, "late", "late", now.Add(11*time.Second).UnixMilli())
	if err != nil || overwrote {
		t.Fatalf("terminal run must not be overwritten: overwrote=%v err=%v", overwrote, err)
	}
	finalRec, attempts, err := store.GetAutomationRun(ctx, runID)
	if err != nil || finalRec.State != contracts.AutomationRunStateSucceeded || len(attempts) != 1 || attempts[0].ClientCmdID != fmt.Sprintf("auto:%s:1", runID) {
		t.Fatalf("unexpected final run/attempts: run=%+v attempts=%+v err=%v", finalRec, attempts, err)
	}
}
