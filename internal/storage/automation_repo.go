package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// 编译期接口契约检查：确保 SQLiteStore 完整实现 AutomationRepository。
var _ contracts.AutomationRepository = (*SQLiteStore)(nil)

// ==============================
// 自动化计划 CRUD 与 Git 基线原子推进
// ==============================

// ListAutomationSchedules 按过滤条件列举自动化计划，默认排除已逻辑删除的计划。
func (s *SQLiteStore) ListAutomationSchedules(ctx context.Context, filter contracts.AutomationScheduleFilter) ([]contracts.AutomationSchedule, error) {
	var (
		conds []string
		args  []any
	)
	if !filter.IncludeDeleted {
		conds = append(conds, "deleted_unix_ms = 0")
	}
	if pid := strings.TrimSpace(filter.ProjectID); pid != "" {
		conds = append(conds, "project_id = ?")
		args = append(args, pid)
	}
	if tk := strings.TrimSpace(filter.TriggerKind); tk != "" {
		conds = append(conds, "trigger_kind = ?")
		args = append(args, tk)
	}

	query := selectAutomationScheduleColumns + " FROM schedules"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY created_unix_ms DESC, id ASC"

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list automation schedules: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]contracts.AutomationSchedule, 0)
	for rows.Next() {
		item, scanErr := scanAutomationSchedule(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate automation schedules: %w", err)
	}
	return out, nil
}

// ListSessionLinkedAutomationSchedules 按三路并集返回与指定会话关联的未删除自动化计划：
// 目标投递会话（target_session_id）、聊天发起创建会话（created_by_session_id）或任一运行/运行会话绑定记录。
func (s *SQLiteStore) ListSessionLinkedAutomationSchedules(ctx context.Context, sessionID string) ([]contracts.AutomationSchedule, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return []contracts.AutomationSchedule{}, nil
	}

	query := selectAutomationScheduleColumns + ` FROM schedules
WHERE deleted_unix_ms = 0 AND (
	target_session_id = ?
	OR created_by_session_id = ?
	OR EXISTS (
		SELECT 1
		FROM schedule_runs sr
		LEFT JOIN automation_run_sessions ars ON ars.run_id = sr.run_id
		WHERE sr.schedule_id = schedules.id
		  AND (sr.session_id = ? OR ars.session_id = ?)
	)
)
ORDER BY created_unix_ms DESC, id ASC`

	rows, err := s.sqlDB.QueryContext(ctx, query, sid, sid, sid, sid)
	if err != nil {
		return nil, fmt.Errorf("list session linked automation schedules: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]contracts.AutomationSchedule, 0)
	for rows.Next() {
		item, scanErr := scanAutomationSchedule(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate session linked automation schedules: %w", err)
	}
	return out, nil
}

// GetAutomationSchedule 按主键读取单条自动化计划；不存在（或已逻辑删除且未放开 includeDeleted）返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetAutomationSchedule(ctx context.Context, scheduleID string, includeDeleted bool) (*contracts.AutomationSchedule, error) {
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return nil, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	return queryAutomationSchedule(ctx, s.sqlDB, id, includeDeleted)
}

// CreateAutomationSchedule 在单写者串行锁内创建新自动化计划，初始版本固定为 1。
func (s *SQLiteStore) CreateAutomationSchedule(ctx context.Context, sched contracts.AutomationSchedule) (*contracts.AutomationSchedule, error) {
	sched.ScheduleID = strings.TrimSpace(sched.ScheduleID)
	if sched.ScheduleID == "" {
		sched.ScheduleID = "auto_" + uuid.NewString()
	}
	sched.TriggerKind = strings.TrimSpace(sched.TriggerKind)
	if sched.TriggerKind == "" {
		return nil, fmt.Errorf("%w: trigger_kind is required", contracts.ErrInvalidArgument)
	}
	normalizeAutomationScheduleForWrite(&sched, time.Now().UTC().UnixMilli(), true)

	cfgJSON, err := marshalAutomationTriggerConfig(sched.TriggerConfig)
	if err != nil {
		return nil, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO schedules (
	id, revision, enabled, title, trigger_kind, trigger_config_json,
	rule_expr, timezone, anchor_unix_ms, next_unix_ms,
	session_mode, target_session_id, created_by_session_id, project_id, workspace_root,
	harness_kind, provider_id, account_id, model_provider, model_id,
	instruction_text, max_retries, busy_policy,
	created_unix_ms, updated_unix_ms, deleted_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)`,
		sched.ScheduleID,
		sched.Revision,
		boolToSQLiteInt(sched.Enabled),
		sched.Title,
		sched.TriggerKind,
		cfgJSON,
		sched.RuleExpr,
		sched.Timezone,
		sched.AnchorUnixMs,
		sched.NextUnixMs,
		sched.SessionMode,
		sched.TargetSessionID,
		strings.TrimSpace(sched.CreatedBySessionID),
		sched.ProjectID,
		sched.WorkspaceRoot,
		int32(sched.HarnessKind),
		sched.ProviderID,
		sched.AccountID,
		sched.ModelProvider,
		sched.ModelID,
		sched.InstructionText,
		sched.MaxRetries,
		sched.BusyPolicy,
		sched.CreatedUnixMs,
		sched.UpdatedUnixMs,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return nil, fmt.Errorf("%w: automation schedule %q already exists", contracts.ErrAlreadyExists, sched.ScheduleID)
		}
		return nil, fmt.Errorf("create automation schedule: %w", err)
	}
	cp := sched
	return &cp, nil
}

// UpdateAutomationSchedule 基于乐观并发版本更新计划，并作废旧版本的待消费事件与等待重试记录。
// 目标不存在或已删除返回 [contracts.ErrNotFound]，版本落后返回 [contracts.ErrPreconditionFailed]。
func (s *SQLiteStore) UpdateAutomationSchedule(ctx context.Context, sched contracts.AutomationSchedule, expectedRevision uint64) (*contracts.AutomationSchedule, error) {
	sched.ScheduleID = strings.TrimSpace(sched.ScheduleID)
	if sched.ScheduleID == "" || expectedRevision == 0 {
		return nil, fmt.Errorf("%w: schedule_id and positive expected_revision are required", contracts.ErrInvalidArgument)
	}
	sched.TriggerKind = strings.TrimSpace(sched.TriggerKind)
	if sched.TriggerKind == "" {
		return nil, fmt.Errorf("%w: trigger_kind is required", contracts.ErrInvalidArgument)
	}
	nowMs := sched.UpdatedUnixMs
	if nowMs <= 0 {
		nowMs = time.Now().UTC().UnixMilli()
	}
	normalizeAutomationScheduleForWrite(&sched, nowMs, false)

	cfgJSON, err := marshalAutomationTriggerConfig(sched.TriggerConfig)
	if err != nil {
		return nil, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin update automation schedule tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
UPDATE schedules
SET revision = revision + 1,
	enabled = ?,
	title = ?,
	trigger_kind = ?,
	trigger_config_json = ?,
	rule_expr = ?,
	timezone = ?,
	anchor_unix_ms = ?,
	next_unix_ms = ?,
	session_mode = ?,
	target_session_id = ?,
	project_id = ?,
	workspace_root = ?,
	harness_kind = ?,
	provider_id = ?,
	account_id = ?,
	model_provider = ?,
	model_id = ?,
	instruction_text = ?,
	max_retries = ?,
	busy_policy = ?,
	updated_unix_ms = ?
WHERE id = ? AND deleted_unix_ms = 0 AND revision = ?`,
		boolToSQLiteInt(sched.Enabled),
		sched.Title,
		sched.TriggerKind,
		cfgJSON,
		sched.RuleExpr,
		sched.Timezone,
		sched.AnchorUnixMs,
		sched.NextUnixMs,
		sched.SessionMode,
		sched.TargetSessionID,
		sched.ProjectID,
		sched.WorkspaceRoot,
		int32(sched.HarnessKind),
		sched.ProviderID,
		sched.AccountID,
		sched.ModelProvider,
		sched.ModelID,
		sched.InstructionText,
		sched.MaxRetries,
		sched.BusyPolicy,
		sched.UpdatedUnixMs,
		sched.ScheduleID,
		expectedRevision,
	)
	if err != nil {
		return nil, fmt.Errorf("update automation schedule: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("check update automation schedule rows: %w", err)
	}
	if affected == 0 {
		return nil, classifyScheduleMutationMiss(ctx, tx, sched.ScheduleID, expectedRevision)
	}

	newRevision := expectedRevision + 1
	reasonCode := "schedule_updated"
	reasonMsg := "schedule updated to newer revision"
	if !sched.Enabled {
		reasonCode = "schedule_paused"
		reasonMsg = "schedule paused"
	}

	if err := invalidateStaleScheduleWorkTx(ctx, tx, sched.ScheduleID, newRevision, reasonCode, reasonMsg, sched.UpdatedUnixMs, false); err != nil {
		return nil, err
	}

	updated, err := queryAutomationSchedule(ctx, tx, sched.ScheduleID, false)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit update automation schedule: %w", err)
	}
	return updated, nil
}

// DeleteAutomationSchedule 逻辑删除计划（设置 deleted_unix_ms、停用并清空下次触发游标），
// 同步作废全部待消费事件与等待重试记录，但完整保留历史运行证据及已生成的用户会话。
func (s *SQLiteStore) DeleteAutomationSchedule(ctx context.Context, scheduleID string, expectedRevision uint64, deletedAtUnixMs int64) error {
	id := strings.TrimSpace(scheduleID)
	if id == "" || expectedRevision == 0 {
		return fmt.Errorf("%w: schedule_id and positive expected_revision are required", contracts.ErrInvalidArgument)
	}
	if deletedAtUnixMs <= 0 {
		deletedAtUnixMs = time.Now().UTC().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete automation schedule tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
UPDATE schedules
SET revision = revision + 1,
	enabled = 0,
	next_unix_ms = 0,
	updated_unix_ms = ?,
	deleted_unix_ms = ?
WHERE id = ? AND deleted_unix_ms = 0 AND revision = ?`,
		deletedAtUnixMs,
		deletedAtUnixMs,
		id,
		expectedRevision,
	)
	if err != nil {
		return fmt.Errorf("delete automation schedule: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("check delete automation schedule rows: %w", err)
	}
	if affected == 0 {
		return classifyScheduleMutationMiss(ctx, tx, id, expectedRevision)
	}

	if err := invalidateStaleScheduleWorkTx(ctx, tx, id, expectedRevision+1, "schedule_deleted", "schedule deleted", deletedAtUnixMs, true); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete automation schedule: %w", err)
	}
	return nil
}

// UpdateAutomationGitBaseline 在单事务内校验版本并原子推进本地 Git 分支基线 OID；
// 若同时传入 event 且计划处于启用态，则在同一事务内按触发键去重落箱。
func (s *SQLiteStore) UpdateAutomationGitBaseline(
	ctx context.Context,
	scheduleID string,
	expectedRevision uint64,
	branch string,
	newOID string,
	event *contracts.AutomationEvent,
) (bool, error) {
	id := strings.TrimSpace(scheduleID)
	oid := strings.TrimSpace(newOID)
	targetBranch := strings.TrimSpace(branch)
	if id == "" || oid == "" {
		return false, fmt.Errorf("%w: schedule_id and new_oid are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin update git baseline tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	sched, err := queryAutomationSchedule(ctx, tx, id, false)
	if err != nil {
		return false, err
	}
	if expectedRevision > 0 && sched.Revision != expectedRevision {
		return false, fmt.Errorf("%w: automation schedule %q revision mismatch (expected %d, current %d)",
			contracts.ErrPreconditionFailed, id, expectedRevision, sched.Revision)
	}
	if sched.TriggerKind != contracts.AutomationTriggerGit || sched.TriggerConfig.Git == nil {
		return false, fmt.Errorf("%w: schedule %q is not a git trigger schedule", contracts.ErrPreconditionFailed, id)
	}
	if targetBranch != "" && sched.TriggerConfig.Git.Branch != targetBranch {
		return false, nil
	}
	if sched.TriggerConfig.Git.LastSeenOID == oid {
		return false, nil
	}

	sched.TriggerConfig.Git.LastSeenOID = oid
	cfgJSON, err := marshalAutomationTriggerConfig(sched.TriggerConfig)
	if err != nil {
		return false, err
	}
	nowMs := time.Now().UTC().UnixMilli()
	res, err := tx.ExecContext(ctx, `
UPDATE schedules
SET trigger_config_json = ?, updated_unix_ms = ?
WHERE id = ? AND deleted_unix_ms = 0 AND revision = ?`,
		cfgJSON, nowMs, id, sched.Revision,
	)
	if err != nil {
		return false, fmt.Errorf("update git baseline json: %w", err)
	}
	if n, rErr := res.RowsAffected(); rErr != nil || n == 0 {
		if rErr != nil {
			return false, rErr
		}
		return false, fmt.Errorf("%w: automation schedule %q changed concurrently", contracts.ErrPreconditionFailed, id)
	}

	if event != nil && sched.Enabled {
		evt := *event
		evt.ScheduleID = id
		if evt.Revision == 0 {
			evt.Revision = sched.Revision
		}
		if strings.TrimSpace(evt.Source) == "" {
			evt.Source = contracts.AutomationTriggerGit
		}
		if _, _, err := insertAutomationEventTx(ctx, tx, evt, nowMs); err != nil {
			return false, err
		}
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit update git baseline: %w", err)
	}
	return true, nil
}

// ==============================
// 自动化事件收件箱
// ==============================

// EnqueueAutomationEvent 将手动、Git 或 Webhook 事件写入持久收件箱；
// 若 (schedule_id, source, trigger_key) 已存在则幂等返回既有记录且 created=false。
func (s *SQLiteStore) EnqueueAutomationEvent(ctx context.Context, evt contracts.AutomationEvent) (*contracts.AutomationEvent, bool, error) {
	evt.ScheduleID = strings.TrimSpace(evt.ScheduleID)
	evt.Source = strings.TrimSpace(evt.Source)
	evt.TriggerKey = strings.TrimSpace(evt.TriggerKey)
	if evt.ScheduleID == "" || evt.Source == "" || evt.TriggerKey == "" {
		return nil, false, fmt.Errorf("%w: schedule_id, source and trigger_key are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, fmt.Errorf("begin enqueue automation event tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	sched, err := queryAutomationSchedule(ctx, tx, evt.ScheduleID, false)
	if err != nil {
		return nil, false, err
	}
	if evt.Revision == 0 {
		evt.Revision = sched.Revision
	}

	stored, created, err := insertAutomationEventTx(ctx, tx, evt, time.Now().UTC().UnixMilli())
	if err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, fmt.Errorf("commit enqueue automation event: %w", err)
	}
	return stored, created, nil
}

// CountPendingAutomationEvents 返回指定计划当前尚未被消费的 pending 事件数量。
func (s *SQLiteStore) CountPendingAutomationEvents(ctx context.Context, scheduleID string) (int, error) {
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return 0, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	var count int
	if err := s.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM automation_events WHERE schedule_id = ? AND state = ?`,
		id, contracts.AutomationEventStatePending,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count pending automation events: %w", err)
	}
	return count, nil
}

// ==============================
// 运行记录与尝试查询
// ==============================

// ListAutomationRuns 按 started_unix_ms DESC, run_id DESC 游标分页列举运行记录。
func (s *SQLiteStore) ListAutomationRuns(ctx context.Context, filter contracts.AutomationRunFilter) ([]contracts.AutomationRun, string, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	var (
		conds []string
		args  []any
	)
	if sid := strings.TrimSpace(filter.ScheduleID); sid != "" {
		conds = append(conds, "schedule_id = ?")
		args = append(args, sid)
	}
	if cursor := strings.TrimSpace(filter.Cursor); cursor != "" {
		cStarted, cRunID, err := parseAutomationRunCursor(cursor)
		if err != nil {
			return nil, "", err
		}
		conds = append(conds, "(started_unix_ms < ? OR (started_unix_ms = ? AND run_id < ?))")
		args = append(args, cStarted, cStarted, cRunID)
	}

	query := selectAutomationRunColumns + " FROM schedule_runs"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY started_unix_ms DESC, run_id DESC LIMIT ?"
	args = append(args, limit+1)

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("list automation runs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	runs := make([]contracts.AutomationRun, 0, limit)
	for rows.Next() {
		r, scanErr := scanAutomationRun(rows)
		if scanErr != nil {
			return nil, "", scanErr
		}
		runs = append(runs, r)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("iterate automation runs: %w", err)
	}

	nextCursor := ""
	if len(runs) > limit {
		runs = runs[:limit]
		last := runs[len(runs)-1]
		nextCursor = formatAutomationRunCursor(last.StartedUnixMs, last.RunID)
	}
	return runs, nextCursor, nil
}

// GetAutomationRun 按 run_id 返回单条运行记录及其全部有序尝试明细；不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetAutomationRun(ctx context.Context, runID string) (*contracts.AutomationRun, []contracts.AutomationAttempt, error) {
	id := strings.TrimSpace(runID)
	if id == "" {
		return nil, nil, fmt.Errorf("%w: run_id is required", contracts.ErrInvalidArgument)
	}
	run, err := queryAutomationRun(ctx, s.sqlDB, id)
	if err != nil {
		return nil, nil, err
	}

	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT run_id, attempt_no, client_cmd_id, turn_id, state, reason_code, reason_message, started_unix_ms, finished_unix_ms
FROM automation_attempts
WHERE run_id = ?
ORDER BY attempt_no ASC`, id)
	if err != nil {
		return nil, nil, fmt.Errorf("list automation attempts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	attempts := make([]contracts.AutomationAttempt, 0)
	for rows.Next() {
		var a contracts.AutomationAttempt
		if scanErr := rows.Scan(
			&a.RunID,
			&a.AttemptNo,
			&a.ClientCmdID,
			&a.TurnID,
			&a.State,
			&a.ReasonCode,
			&a.ReasonMessage,
			&a.StartedUnixMs,
			&a.FinishedUnixMs,
		); scanErr != nil {
			return nil, nil, fmt.Errorf("scan automation attempt: %w", scanErr)
		}
		attempts = append(attempts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate automation attempts: %w", err)
	}
	return run, attempts, nil
}

// GetLatestAutomationRunBySchedule 返回指定计划最近一次运行记录；无运行记录时返回 nil, nil。
func (s *SQLiteStore) GetLatestAutomationRunBySchedule(ctx context.Context, scheduleID string) (*contracts.AutomationRun, error) {
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return nil, fmt.Errorf("%w: schedule_id is required", contracts.ErrInvalidArgument)
	}
	row := s.sqlDB.QueryRowContext(ctx,
		selectAutomationRunColumns+` FROM schedule_runs WHERE schedule_id = ? ORDER BY started_unix_ms DESC, run_id DESC LIMIT 1`,
		id,
	)
	r, err := scanAutomationRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get latest automation run: %w", err)
	}
	return &r, nil
}

// FindAutomationRunByTriggerKey 按唯一触发键 (schedule_id, source, trigger_key) 查找既有运行记录；不存在返回 nil, nil。
func (s *SQLiteStore) FindAutomationRunByTriggerKey(ctx context.Context, scheduleID, source, triggerKey string) (*contracts.AutomationRun, error) {
	sid := strings.TrimSpace(scheduleID)
	src := strings.TrimSpace(source)
	key := strings.TrimSpace(triggerKey)
	if sid == "" || src == "" || key == "" {
		return nil, fmt.Errorf("%w: schedule_id, source and trigger_key are required", contracts.ErrInvalidArgument)
	}
	return queryAutomationRunByTriggerKey(ctx, s.sqlDB, sid, src, key)
}

// ListInFlightAutomationRuns 返回全部处于占用态（未终结）的自动化运行，供重启对账使用。
func (s *SQLiteStore) ListInFlightAutomationRuns(ctx context.Context) ([]contracts.AutomationRun, error) {
	rows, err := s.sqlDB.QueryContext(ctx,
		selectAutomationRunColumns+` FROM schedule_runs WHERE state IN ('claimed', 'dispatching', 'running', 'retry_wait', 'unknown') ORDER BY started_unix_ms ASC, run_id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list in-flight automation runs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]contracts.AutomationRun, 0)
	for rows.Next() {
		r, scanErr := scanAutomationRun(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate in-flight automation runs: %w", err)
	}
	return out, nil
}

// CountActiveAutomationRuns 统计当前处于占用态的全局自动化运行总数。
func (s *SQLiteStore) CountActiveAutomationRuns(ctx context.Context) (int, error) {
	var count int
	if err := s.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schedule_runs WHERE state IN ('claimed', 'dispatching', 'running', 'retry_wait', 'unknown')`,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active automation runs: %w", err)
	}
	return count, nil
}

// FindAutomationRunBySessionTurn 按 (session_id, turn_id) 反查关联的自动化运行记录；不存在返回 nil, nil。
func (s *SQLiteStore) FindAutomationRunBySessionTurn(ctx context.Context, sessionID, turnID string) (*contracts.AutomationRun, error) {
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)
	if sid == "" || tid == "" {
		return nil, nil
	}
	row := s.sqlDB.QueryRowContext(ctx,
		selectAutomationRunColumns+` FROM schedule_runs WHERE session_id = ? AND turn_id = ? ORDER BY started_unix_ms DESC, run_id DESC LIMIT 1`,
		sid, tid,
	)
	r, err := scanAutomationRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("find automation run by session turn: %w", err)
	}
	return &r, nil
}

// ==============================
// 核心公平认领事务（ClaimDueAutomationWork）
// ==============================

// ClaimDueAutomationWork 在单一写事务内按轮询公平配额认领到期重试、待消费事件与到期时间计划。
// 当三类队列均无到期项时走纯只读快速路径，保证零写事务与零磁盘写入。
func (s *SQLiteStore) ClaimDueAutomationWork(
	ctx context.Context,
	now time.Time,
	limit int,
	maxGlobalActive int,
	lateGrace time.Duration,
	nextCalc func(sched contracts.AutomationSchedule, after time.Time) (int64, error),
) ([]contracts.AutomationRun, []contracts.AutomationRun, error) {
	if limit <= 0 {
		return nil, nil, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	nowMs := now.UnixMilli()
	if maxGlobalActive <= 0 {
		maxGlobalActive = contracts.DefaultAutomationMaxConcurrentRuns
	}
	if lateGrace < 0 {
		lateGrace = 0
	}

	// 只读快速路径：无任何到期重试、待消费事件或到期时间计划时直接返回，保持零写盘。
	hasRetry, hasEvent, hasTime, err := s.probeDueAutomationWork(ctx, nowMs)
	if err != nil {
		return nil, nil, err
	}
	if !hasRetry && !hasEvent && !hasTime {
		return nil, nil, nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("begin claim due automation work tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 统计当前并发占用：retry_wait 转 claimed 不增加 totalActive，但需满足 inFlightActive < maxGlobalActive；
	// 新事件与时间计划会新增占用行，需满足 totalActive < maxGlobalActive。
	inFlightActive, retryWaitCount, err := countActiveBucketsTx(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	totalActive := inFlightActive + retryWaitCount

	// 候选扫描上限留出余量以吸收少量 skipped/missed/superseded 记录，同时保持单事务有界。
	scanLimit := limit * 4
	if scanLimit < 16 {
		scanLimit = 16
	}
	if scanLimit > 256 {
		scanLimit = 256
	}

	var (
		retryCandidates []contracts.AutomationRun
		eventCandidates []contracts.AutomationEvent
		timeCandidates  []contracts.AutomationSchedule
	)
	if hasRetry {
		retryCandidates, err = listDueRetryCandidatesTx(ctx, tx, nowMs, scanLimit)
		if err != nil {
			return nil, nil, err
		}
	}
	if hasEvent {
		eventCandidates, err = listPendingEventCandidatesTx(ctx, tx, scanLimit)
		if err != nil {
			return nil, nil, err
		}
	}
	if hasTime {
		timeCandidates, err = listDueTimeScheduleCandidatesTx(ctx, tx, nowMs, scanLimit)
		if err != nil {
			return nil, nil, err
		}
	}

	var (
		claimed         []contracts.AutomationRun
		skippedOrMissed []contracts.AutomationRun
		retryIdx        int
		eventIdx        int
		timeIdx         int
		retryBlocked    bool
		eventBlocked    bool
		timeBlocked     bool
	)

	// 按 (重试 -> 事件 -> 时间计划) 轮询公平分配 limit 认领槽，防止单一队列突发饿死其余两类待办。
	for len(claimed) < limit {
		progressed := false

		// 1. 到期重试队列
		for !retryBlocked && retryIdx < len(retryCandidates) && len(claimed) < limit {
			cand := retryCandidates[retryIdx]
			retryIdx++
			outcome, runRec, stepErr := claimSingleRetryTx(
				ctx, tx, cand, nowMs, maxGlobalActive, &inFlightActive, &retryWaitCount, &totalActive,
			)
			if stepErr != nil {
				return nil, nil, stepErr
			}
			switch outcome {
			case claimOutcomeClaimed:
				claimed = append(claimed, runRec)
				progressed = true
				goto nextEventBucket
			case claimOutcomeRecordedTerminal:
				skippedOrMissed = append(skippedOrMissed, runRec)
				progressed = true
			case claimOutcomeCapacityFull:
				retryBlocked = true
			case claimOutcomeSkippedNoop:
				// 已在并发/同事务中处理，继续看下一候选
			}
		}

	nextEventBucket:
		// 2. 待消费事件收件箱队列
		for !eventBlocked && eventIdx < len(eventCandidates) && len(claimed) < limit {
			cand := eventCandidates[eventIdx]
			eventIdx++
			outcome, runRec, stepErr := claimSingleEventTx(
				ctx, tx, cand, nowMs, maxGlobalActive, &inFlightActive, &totalActive,
			)
			if stepErr != nil {
				return nil, nil, stepErr
			}
			switch outcome {
			case claimOutcomeClaimed:
				claimed = append(claimed, runRec)
				progressed = true
				goto nextTimeBucket
			case claimOutcomeRecordedTerminal:
				skippedOrMissed = append(skippedOrMissed, runRec)
				progressed = true
			case claimOutcomeCapacityFull:
				eventBlocked = true
			case claimOutcomeSkippedNoop:
				progressed = true
			}
		}

	nextTimeBucket:
		// 3. 到期时间计划队列
		for !timeBlocked && timeIdx < len(timeCandidates) && len(claimed) < limit {
			cand := timeCandidates[timeIdx]
			timeIdx++
			outcome, claimedRun, terminals, stepErr := claimSingleTimeScheduleTx(
				ctx, tx, cand, now, nowMs, lateGrace, maxGlobalActive, nextCalc, &inFlightActive, &totalActive,
			)
			if stepErr != nil {
				return nil, nil, stepErr
			}
			if len(terminals) > 0 {
				skippedOrMissed = append(skippedOrMissed, terminals...)
				progressed = true
			}
			switch outcome {
			case claimOutcomeClaimed:
				claimed = append(claimed, claimedRun)
				progressed = true
				goto roundEnd
			case claimOutcomeRecordedTerminal:
				progressed = true
			case claimOutcomeCapacityFull:
				timeBlocked = true
			case claimOutcomeSkippedNoop:
			}
		}

	roundEnd:
		retryDone := retryBlocked || retryIdx >= len(retryCandidates)
		eventDone := eventBlocked || eventIdx >= len(eventCandidates)
		timeDone := timeBlocked || timeIdx >= len(timeCandidates)
		if !progressed || (retryDone && eventDone && timeDone) {
			break
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("commit claim due automation work: %w", err)
	}
	return claimed, skippedOrMissed, nil
}

// ==============================
// 状态机跃迁与幂等会话绑定
// ==============================

// TransitionAutomationRunDispatching 作为最后可撤销点，核验计划版本与启停状态后将运行从 claimed 原子推进至 dispatching，
// 并持久化写入本次尝试的确定性 client_cmd_id。
func (s *SQLiteStore) TransitionAutomationRunDispatching(
	ctx context.Context,
	runID string,
	attemptNo int,
	expectedRevision uint64,
	clientCmdID string,
	nowUnixMs int64,
) (bool, string, error) {
	id := strings.TrimSpace(runID)
	if id == "" || attemptNo <= 0 {
		return false, "", fmt.Errorf("%w: run_id and positive attempt_no are required", contracts.ErrInvalidArgument)
	}
	if nowUnixMs <= 0 {
		nowUnixMs = time.Now().UTC().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return false, "", fmt.Errorf("begin transition dispatching tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	run, err := queryAutomationRun(ctx, tx, id)
	if err != nil {
		return false, "", err
	}
	if run.State != contracts.AutomationRunStateClaimed || run.AttemptNo != attemptNo {
		return false, "run_state_changed", nil
	}

	sched, err := queryAutomationSchedule(ctx, tx, run.ScheduleID, true)
	if err != nil {
		if errors.Is(err, contracts.ErrNotFound) {
			if cancelErr := cancelClaimedRunTx(ctx, tx, id, attemptNo, "schedule_deleted", "schedule no longer exists", nowUnixMs); cancelErr != nil {
				return false, "", cancelErr
			}
			if commitErr := tx.Commit(); commitErr != nil {
				return false, "", commitErr
			}
			return false, "schedule_deleted", nil
		}
		return false, "", err
	}

	if sched.DeletedUnixMs != 0 {
		if cancelErr := cancelClaimedRunTx(ctx, tx, id, attemptNo, "schedule_deleted", "schedule deleted before dispatch", nowUnixMs); cancelErr != nil {
			return false, "", cancelErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, "", commitErr
		}
		return false, "schedule_deleted", nil
	}
	if expectedRevision > 0 && sched.Revision != expectedRevision {
		if cancelErr := cancelClaimedRunTx(ctx, tx, id, attemptNo, "schedule_updated", "schedule revision changed before dispatch", nowUnixMs); cancelErr != nil {
			return false, "", cancelErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, "", commitErr
		}
		return false, "schedule_updated", nil
	}
	if !sched.Enabled && run.Source != contracts.AutomationTriggerManual {
		if cancelErr := cancelClaimedRunTx(ctx, tx, id, attemptNo, "schedule_paused", "schedule paused before dispatch", nowUnixMs); cancelErr != nil {
			return false, "", cancelErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return false, "", commitErr
		}
		return false, "schedule_paused", nil
	}

	res, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?
WHERE run_id = ? AND state = ? AND attempt_no = ?`,
		contracts.AutomationRunStateDispatching,
		id,
		contracts.AutomationRunStateClaimed,
		attemptNo,
	)
	if err != nil {
		return false, "", fmt.Errorf("transition run to dispatching: %w", err)
	}
	if n, rErr := res.RowsAffected(); rErr != nil || n == 0 {
		if rErr != nil {
			return false, "", rErr
		}
		return false, "run_state_changed", nil
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO automation_attempts (
	run_id, attempt_no, client_cmd_id, turn_id, state, reason_code, reason_message, started_unix_ms, finished_unix_ms
) VALUES (?, ?, ?, '', ?, '', '', ?, 0)
ON CONFLICT(run_id, attempt_no) DO UPDATE SET
	client_cmd_id = excluded.client_cmd_id,
	state = excluded.state`,
		id,
		attemptNo,
		strings.TrimSpace(clientCmdID),
		contracts.AutomationAttemptStateDispatching,
		nowUnixMs,
	); err != nil {
		return false, "", fmt.Errorf("upsert dispatching attempt: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return false, "", fmt.Errorf("commit transition dispatching: %w", err)
	}
	return true, "", nil
}

// BindAutomationRunSession 将自动化新建会话与 run_id 建立 1:1 唯一幂等映射；
// 同对重复绑定幂等成功，若该 run_id 已绑定其他会话则返回 [contracts.ErrAlreadyExists]。
func (s *SQLiteStore) BindAutomationRunSession(ctx context.Context, runID, sessionID string) error {
	rid := strings.TrimSpace(runID)
	sid := strings.TrimSpace(sessionID)
	if rid == "" || sid == "" {
		return fmt.Errorf("%w: run_id and session_id are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin bind automation run session tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var existingSID string
	err = tx.QueryRowContext(ctx, `SELECT session_id FROM automation_run_sessions WHERE run_id = ?`, rid).Scan(&existingSID)
	if err == nil {
		if existingSID != sid {
			return fmt.Errorf("%w: run %q is already bound to session %q", contracts.ErrAlreadyExists, rid, existingSID)
		}
		if _, uErr := tx.ExecContext(ctx,
			`UPDATE schedule_runs SET session_id = ? WHERE run_id = ? AND session_id = ''`,
			sid, rid,
		); uErr != nil {
			return fmt.Errorf("backfill run session_id: %w", uErr)
		}
		return tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("query existing run session binding: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO automation_run_sessions (run_id, session_id, created_unix_ms)
VALUES (?, ?, ?)`, rid, sid, time.Now().UTC().UnixMilli(),
	); err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: session %q or run %q already bound", contracts.ErrAlreadyExists, sid, rid)
		}
		return fmt.Errorf("insert automation_run_sessions: %w", err)
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE schedule_runs SET session_id = ? WHERE run_id = ? AND (session_id = '' OR session_id = ?)`,
		sid, rid, sid,
	); err != nil {
		return fmt.Errorf("update schedule_runs session_id: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit bind automation run session: %w", err)
	}
	return nil
}

// GetAutomationRunSessionID 查询与指定 run_id 绑定的会话 ID；尚未绑定时返回 "", nil。
func (s *SQLiteStore) GetAutomationRunSessionID(ctx context.Context, runID string) (string, error) {
	rid := strings.TrimSpace(runID)
	if rid == "" {
		return "", fmt.Errorf("%w: run_id is required", contracts.ErrInvalidArgument)
	}
	var sid string
	err := s.sqlDB.QueryRowContext(ctx, `SELECT session_id FROM automation_run_sessions WHERE run_id = ?`, rid).Scan(&sid)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get automation run session_id: %w", err)
	}
	return sid, nil
}

// IsAutomationOriginatedSession 判断指定会话是否由自动化新建模式创建，供权限隔离与防自触发循环拦截。
func (s *SQLiteStore) IsAutomationOriginatedSession(ctx context.Context, sessionID string) (bool, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false, nil
	}
	var exists int
	if err := s.sqlDB.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM automation_run_sessions WHERE session_id = ? LIMIT 1)`,
		sid,
	).Scan(&exists); err != nil {
		return false, fmt.Errorf("check automation originated session: %w", err)
	}
	return exists != 0, nil
}

// MarkAutomationRunSubmitted 记录命令受理回执 (session_id, turn_id) 并将运行状态切为 running；
// 若该运行已因高速回合抢先落定终态或进入更新尝试，则幂等忽略而不回退终态。
func (s *SQLiteStore) MarkAutomationRunSubmitted(ctx context.Context, runID string, attemptNo int, sessionID, turnID string, nowUnixMs int64) error {
	id := strings.TrimSpace(runID)
	if id == "" || attemptNo <= 0 {
		return fmt.Errorf("%w: run_id and positive attempt_no are required", contracts.ErrInvalidArgument)
	}
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin mark run submitted tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := queryAutomationRun(ctx, tx, id)
	if err != nil {
		return err
	}
	if cur.AttemptNo != attemptNo {
		return nil
	}

	// 即使回合已率先落定终态，也不覆盖终态，只补齐缺失的 session_id / turn_id 关联证据。
	if contracts.IsAutomationRunTerminalState(cur.State) {
		if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET session_id = CASE WHEN session_id = '' AND ? != '' THEN ? ELSE session_id END,
	turn_id = CASE WHEN turn_id = '' AND ? != '' THEN ? ELSE turn_id END
WHERE run_id = ? AND attempt_no = ?`,
			sid, sid, tid, tid, id, attemptNo,
		); err != nil {
			return fmt.Errorf("backfill terminal run turn receipt: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET turn_id = CASE WHEN turn_id = '' AND ? != '' THEN ? ELSE turn_id END
WHERE run_id = ? AND attempt_no = ?`,
			tid, tid, id, attemptNo,
		); err != nil {
			return fmt.Errorf("backfill terminal attempt turn_id: %w", err)
		}
		return tx.Commit()
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?,
	session_id = CASE WHEN ? != '' THEN ? ELSE session_id END,
	turn_id = CASE WHEN ? != '' THEN ? ELSE turn_id END
WHERE run_id = ? AND attempt_no = ? AND state IN ('claimed', 'dispatching', 'running')`,
		contracts.AutomationRunStateRunning,
		sid, sid,
		tid, tid,
		id, attemptNo,
	); err != nil {
		return fmt.Errorf("mark run submitted: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET turn_id = CASE WHEN ? != '' THEN ? ELSE turn_id END,
	state = ?
WHERE run_id = ? AND attempt_no = ? AND state IN ('claimed', 'dispatching', 'submitted')`,
		tid, tid,
		contracts.AutomationAttemptStateSubmitted,
		id, attemptNo,
	); err != nil {
		return fmt.Errorf("mark attempt submitted: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit mark run submitted: %w", err)
	}
	return nil
}

// MarkAutomationRunRetryWait 将一次可重试失败的运行置入 retry_wait 并写入下次退避时间点 retryUnixMs。
func (s *SQLiteStore) MarkAutomationRunRetryWait(ctx context.Context, runID string, attemptNo int, reasonCode, reasonMsg string, retryUnixMs int64, nowUnixMs int64) error {
	id := strings.TrimSpace(runID)
	if id == "" || attemptNo <= 0 || retryUnixMs <= 0 {
		return fmt.Errorf("%w: run_id, positive attempt_no and retry_unix_ms are required", contracts.ErrInvalidArgument)
	}
	if nowUnixMs <= 0 {
		nowUnixMs = time.Now().UTC().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin mark retry_wait tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := queryAutomationRun(ctx, tx, id)
	if err != nil {
		return err
	}
	if contracts.IsAutomationRunTerminalState(cur.State) || cur.AttemptNo != attemptNo {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = ?
WHERE run_id = ? AND attempt_no = ? AND state IN ('claimed', 'dispatching', 'running')`,
		contracts.AutomationRunStateRetryWait,
		strings.TrimSpace(reasonCode),
		strings.TrimSpace(reasonMsg),
		retryUnixMs,
		id,
		attemptNo,
	); err != nil {
		return fmt.Errorf("mark run retry_wait: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET state = ?, reason_code = ?, reason_message = ?, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ? AND state NOT IN ('succeeded', 'failed', 'cancelled')`,
		contracts.AutomationAttemptStateFailed,
		strings.TrimSpace(reasonCode),
		strings.TrimSpace(reasonMsg),
		nowUnixMs,
		id,
		attemptNo,
	); err != nil {
		return fmt.Errorf("mark retry attempt failed: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit mark retry_wait: %w", err)
	}
	return nil
}

// MarkAutomationRunTerminal 将运行记录不可逆地推进至指定终态，并同步收敛当前尝试状态；
// 若已处终态或 attemptNo 落后于当前尝试，则绝不覆写并返回 updated=false。
func (s *SQLiteStore) MarkAutomationRunTerminal(ctx context.Context, runID string, attemptNo int, state, reasonCode, reasonMsg string, nowUnixMs int64) (bool, error) {
	id := strings.TrimSpace(runID)
	targetState := strings.TrimSpace(state)
	if id == "" || !contracts.IsAutomationRunTerminalState(targetState) {
		return false, fmt.Errorf("%w: valid run_id and terminal state are required", contracts.ErrInvalidArgument)
	}
	if nowUnixMs <= 0 {
		nowUnixMs = time.Now().UTC().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin mark run terminal tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := queryAutomationRun(ctx, tx, id)
	if err != nil {
		return false, err
	}
	if contracts.IsAutomationRunTerminalState(cur.State) {
		return false, nil
	}
	if attemptNo > 0 && cur.AttemptNo != attemptNo {
		return false, nil
	}

	effectiveAttempt := cur.AttemptNo
	if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ?`,
		targetState,
		strings.TrimSpace(reasonCode),
		strings.TrimSpace(reasonMsg),
		nowUnixMs,
		id,
		effectiveAttempt,
	); err != nil {
		return false, fmt.Errorf("mark run terminal: %w", err)
	}

	attemptState := mapRunTerminalToAttemptState(targetState)
	if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET state = ?, reason_code = ?, reason_message = ?, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ? AND state NOT IN ('succeeded', 'failed', 'cancelled')`,
		attemptState,
		strings.TrimSpace(reasonCode),
		strings.TrimSpace(reasonMsg),
		nowUnixMs,
		id,
		effectiveAttempt,
	); err != nil {
		return false, fmt.Errorf("mark attempt terminal: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit mark run terminal: %w", err)
	}
	return true, nil
}

// MarkAutomationRunUnknown 将结果无法证伪的运行置入 unknown（保持单计划并发锁，阻止自动重发）。
func (s *SQLiteStore) MarkAutomationRunUnknown(ctx context.Context, runID string, attemptNo int, reasonCode, reasonMsg string, nowUnixMs int64) error {
	id := strings.TrimSpace(runID)
	if id == "" {
		return fmt.Errorf("%w: run_id is required", contracts.ErrInvalidArgument)
	}
	if nowUnixMs <= 0 {
		nowUnixMs = time.Now().UTC().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin mark run unknown tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := queryAutomationRun(ctx, tx, id)
	if err != nil {
		return err
	}
	if contracts.IsAutomationRunTerminalState(cur.State) {
		return nil
	}
	if attemptNo > 0 && cur.AttemptNo != attemptNo {
		return nil
	}

	effectiveAttempt := cur.AttemptNo
	if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0
WHERE run_id = ? AND attempt_no = ?`,
		contracts.AutomationRunStateUnknown,
		strings.TrimSpace(reasonCode),
		strings.TrimSpace(reasonMsg),
		id,
		effectiveAttempt,
	); err != nil {
		return fmt.Errorf("mark run unknown: %w", err)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET state = ?, reason_code = ?, reason_message = ?, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ? AND state NOT IN ('succeeded', 'failed', 'cancelled')`,
		contracts.AutomationAttemptStateUnknown,
		strings.TrimSpace(reasonCode),
		strings.TrimSpace(reasonMsg),
		nowUnixMs,
		id,
		effectiveAttempt,
	); err != nil {
		return fmt.Errorf("mark attempt unknown: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit mark run unknown: %w", err)
	}
	return nil
}

// RecordAutomationComponentResult 按 (run_id, attempt_no) 幂等记录调度器观察到的投递组件结果。
// 严格遵守状态机保护：迟到或旧尝试回执绝不覆写已落定终态、更新尝试、running 回合或 retry_wait 计划。
func (s *SQLiteStore) RecordAutomationComponentResult(ctx context.Context, runID string, attemptNo int, state, reasonCode, reasonMsg string, nowUnixMs int64) error {
	id := strings.TrimSpace(runID)
	compState := strings.TrimSpace(state)
	if id == "" || attemptNo <= 0 || compState == "" {
		return fmt.Errorf("%w: run_id, positive attempt_no and state are required", contracts.ErrInvalidArgument)
	}
	if nowUnixMs <= 0 {
		nowUnixMs = time.Now().UTC().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin record component result tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	cur, err := queryAutomationRun(ctx, tx, id)
	if err != nil {
		return err
	}
	// 1. 旧尝试或已终结的业务运行绝对不允许被组件回执覆写。
	if cur.AttemptNo != attemptNo || contracts.IsAutomationRunTerminalState(cur.State) {
		return nil
	}
	// 2. 已进入 running（等待真实回合终态）或 retry_wait（已安排退避重试）的运行，不受组件退出回执影响。
	if cur.State == contracts.AutomationRunStateRunning || cur.State == contracts.AutomationRunStateRetryWait {
		return nil
	}
	// 3. 已标记 unknown 的运行保持人工核对锁，不降级覆写。
	if cur.State == contracts.AutomationRunStateUnknown {
		return nil
	}

	rCode := strings.TrimSpace(reasonCode)
	rMsg := strings.TrimSpace(reasonMsg)

	switch cur.State {
	case contracts.AutomationRunStateClaimed:
		// 尚未越过 dispatching（例如 Activator 拒绝或组件未启动即取消/失败），释放并发锁。
		switch compState {
		case contracts.AutomationRunStateCancelled:
			if err := cancelClaimedRunTx(ctx, tx, id, attemptNo, rCode, rMsg, nowUnixMs); err != nil {
				return err
			}
		case contracts.AutomationRunStateFailed:
			if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ? AND state = ?`,
				contracts.AutomationRunStateFailed, rCode, rMsg, nowUnixMs, id, attemptNo, contracts.AutomationRunStateClaimed,
			); err != nil {
				return fmt.Errorf("mark claimed run failed on component result: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET state = ?, reason_code = ?, reason_message = ?, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ?`,
				contracts.AutomationAttemptStateFailed, rCode, rMsg, nowUnixMs, id, attemptNo,
			); err != nil {
				return fmt.Errorf("mark claimed attempt failed: %w", err)
			}
		case contracts.AutomationRunStateUnknown:
			if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0
WHERE run_id = ? AND attempt_no = ? AND state = ?`,
				contracts.AutomationRunStateUnknown, rCode, rMsg, id, attemptNo, contracts.AutomationRunStateClaimed,
			); err != nil {
				return fmt.Errorf("mark claimed run unknown: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET state = ?, reason_code = ?, reason_message = ?, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ?`,
				contracts.AutomationAttemptStateUnknown, rCode, rMsg, nowUnixMs, id, attemptNo,
			); err != nil {
				return fmt.Errorf("mark claimed attempt unknown: %w", err)
			}
		default:
			// claimed 状态下收到 succeeded 而不曾落库提交：保持原状不伪造业务成功。
			return nil
		}

	case contracts.AutomationRunStateDispatching:
		// 已越过最后可撤销点但未收到明确的 submitted / retry_wait / terminal 跃迁：
		// 若组件异常结束或观察超时，一律收敛为 unknown 以防副作用不明的盲目重发。
		switch compState {
		case contracts.AutomationRunStateFailed,
			contracts.AutomationRunStateCancelled,
			contracts.AutomationRunStateUnknown:
			if rCode == "" {
				rCode = "component_" + compState
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0
WHERE run_id = ? AND attempt_no = ? AND state = ?`,
				contracts.AutomationRunStateUnknown, rCode, rMsg, id, attemptNo, contracts.AutomationRunStateDispatching,
			); err != nil {
				return fmt.Errorf("mark dispatching run unknown: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET state = ?, reason_code = ?, reason_message = ?, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ?`,
				contracts.AutomationAttemptStateUnknown, rCode, rMsg, nowUnixMs, id, attemptNo,
			); err != nil {
				return fmt.Errorf("mark dispatching attempt unknown: %w", err)
			}
		default:
			return nil
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit record component result: %w", err)
	}
	return nil
}

// ==============================
// 私有查询、扫描与认领事务辅助函数
// ==============================

const selectAutomationScheduleColumns = `
SELECT
	id, revision, enabled, title, trigger_kind, trigger_config_json,
	rule_expr, timezone, anchor_unix_ms, next_unix_ms,
	session_mode, target_session_id, created_by_session_id, project_id, workspace_root,
	harness_kind, provider_id, account_id, model_provider, model_id,
	instruction_text, max_retries, busy_policy,
	created_unix_ms, updated_unix_ms, deleted_unix_ms`

const selectAutomationRunColumns = `
SELECT
	run_id, schedule_id, schedule_revision, source, trigger_key, payload_summary,
	scheduled_unix_ms, triggered_unix_ms, state, reason_code, reason_message,
	session_id, turn_id, attempt_no, max_retries, retry_unix_ms,
	started_unix_ms, finished_unix_ms`

type claimStepOutcome int

const (
	claimOutcomeSkippedNoop claimStepOutcome = iota
	claimOutcomeClaimed
	claimOutcomeRecordedTerminal
	claimOutcomeCapacityFull
)

func boolToSQLiteInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func normalizeAutomationScheduleForWrite(sched *contracts.AutomationSchedule, nowMs int64, isCreate bool) {
	if isCreate {
		sched.Revision = 1
		if sched.CreatedUnixMs <= 0 {
			sched.CreatedUnixMs = nowMs
		}
		sched.DeletedUnixMs = 0
	}
	if sched.UpdatedUnixMs <= 0 {
		sched.UpdatedUnixMs = nowMs
	}
	if strings.TrimSpace(sched.Timezone) == "" {
		sched.Timezone = "UTC"
	}
	if strings.TrimSpace(sched.SessionMode) == "" {
		sched.SessionMode = contracts.AutomationSessionModeNew
	}
	if strings.TrimSpace(sched.BusyPolicy) == "" {
		sched.BusyPolicy = contracts.AutomationBusyPolicySkip
	}
	if sched.MaxRetries < 0 {
		sched.MaxRetries = contracts.DefaultAutomationMaxRetries
	} else if sched.MaxRetries > contracts.MaxAutomationRetriesLimit {
		sched.MaxRetries = contracts.MaxAutomationRetriesLimit
	}
}

func marshalAutomationTriggerConfig(cfg contracts.AutomationTriggerConfig) (string, error) {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return "", fmt.Errorf("marshal automation trigger_config: %w", err)
	}
	if len(raw) == 0 {
		return "{}", nil
	}
	return string(raw), nil
}

func scanAutomationSchedule(scanner rowScanner) (contracts.AutomationSchedule, error) {
	var (
		s           contracts.AutomationSchedule
		enabledInt  int
		cfgJSON     string
		harnessKind int32
	)
	if err := scanner.Scan(
		&s.ScheduleID,
		&s.Revision,
		&enabledInt,
		&s.Title,
		&s.TriggerKind,
		&cfgJSON,
		&s.RuleExpr,
		&s.Timezone,
		&s.AnchorUnixMs,
		&s.NextUnixMs,
		&s.SessionMode,
		&s.TargetSessionID,
		&s.CreatedBySessionID,
		&s.ProjectID,
		&s.WorkspaceRoot,
		&harnessKind,
		&s.ProviderID,
		&s.AccountID,
		&s.ModelProvider,
		&s.ModelID,
		&s.InstructionText,
		&s.MaxRetries,
		&s.BusyPolicy,
		&s.CreatedUnixMs,
		&s.UpdatedUnixMs,
		&s.DeletedUnixMs,
	); err != nil {
		return contracts.AutomationSchedule{}, err
	}
	s.Enabled = enabledInt != 0
	s.HarnessKind = corev1.HarnessKind(harnessKind)
	if trimmed := strings.TrimSpace(cfgJSON); trimmed != "" && trimmed != "{}" {
		if err := json.Unmarshal([]byte(trimmed), &s.TriggerConfig); err != nil {
			return contracts.AutomationSchedule{}, fmt.Errorf("unmarshal trigger_config_json for schedule %q: %w", s.ScheduleID, err)
		}
	}
	return s, nil
}

func scanAutomationRun(scanner rowScanner) (contracts.AutomationRun, error) {
	var r contracts.AutomationRun
	if err := scanner.Scan(
		&r.RunID,
		&r.ScheduleID,
		&r.ScheduleRevision,
		&r.Source,
		&r.TriggerKey,
		&r.PayloadSummary,
		&r.ScheduledUnixMs,
		&r.TriggeredUnixMs,
		&r.State,
		&r.ReasonCode,
		&r.ReasonMessage,
		&r.SessionID,
		&r.TurnID,
		&r.AttemptNo,
		&r.MaxRetries,
		&r.RetryUnixMs,
		&r.StartedUnixMs,
		&r.FinishedUnixMs,
	); err != nil {
		return contracts.AutomationRun{}, err
	}
	return r, nil
}

func queryAutomationSchedule(ctx context.Context, q queryRower, scheduleID string, includeDeleted bool) (*contracts.AutomationSchedule, error) {
	query := selectAutomationScheduleColumns + " FROM schedules WHERE id = ?"
	if !includeDeleted {
		query += " AND deleted_unix_ms = 0"
	}
	row := q.QueryRowContext(ctx, query, scheduleID)
	s, err := scanAutomationSchedule(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query automation schedule %q: %w", scheduleID, err)
	}
	return &s, nil
}

func queryAutomationRun(ctx context.Context, q queryRower, runID string) (*contracts.AutomationRun, error) {
	row := q.QueryRowContext(ctx, selectAutomationRunColumns+" FROM schedule_runs WHERE run_id = ?", runID)
	r, err := scanAutomationRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("query automation run %q: %w", runID, err)
	}
	return &r, nil
}

func queryAutomationRunByTriggerKey(ctx context.Context, q queryRower, scheduleID, source, triggerKey string) (*contracts.AutomationRun, error) {
	row := q.QueryRowContext(ctx,
		selectAutomationRunColumns+` FROM schedule_runs WHERE schedule_id = ? AND source = ? AND trigger_key = ?`,
		scheduleID, source, triggerKey,
	)
	r, err := scanAutomationRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query automation run by trigger_key: %w", err)
	}
	return &r, nil
}

func classifyScheduleMutationMiss(ctx context.Context, tx *sql.Tx, scheduleID string, expectedRevision uint64) error {
	var (
		curRev    uint64
		deletedMs int64
	)
	err := tx.QueryRowContext(ctx, `SELECT revision, deleted_unix_ms FROM schedules WHERE id = ?`, scheduleID).Scan(&curRev, &deletedMs)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && deletedMs != 0) {
		return contracts.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("inspect automation schedule %q revision: %w", scheduleID, err)
	}
	return fmt.Errorf("%w: automation schedule %q revision mismatch (expected %d, current %d)",
		contracts.ErrPreconditionFailed, scheduleID, expectedRevision, curRev)
}

func invalidateStaleScheduleWorkTx(
	ctx context.Context,
	tx *sql.Tx,
	scheduleID string,
	newRevision uint64,
	reasonCode string,
	reasonMsg string,
	nowMs int64,
	allRevisions bool,
) error {
	if allRevisions {
		if _, err := tx.ExecContext(ctx, `
UPDATE automation_events
SET state = ?, consumed_unix_ms = ?
WHERE schedule_id = ? AND state = ?`,
			contracts.AutomationEventStateSuperseded, nowMs, scheduleID, contracts.AutomationEventStatePending,
		); err != nil {
			return fmt.Errorf("supersede all pending events for schedule %q: %w", scheduleID, err)
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0, finished_unix_ms = ?
WHERE schedule_id = ? AND state = ?`,
			contracts.AutomationRunStateCancelled, reasonCode, reasonMsg, nowMs, scheduleID, contracts.AutomationRunStateRetryWait,
		); err != nil {
			return fmt.Errorf("cancel all retry_wait runs for schedule %q: %w", scheduleID, err)
		}
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE automation_events
SET state = ?, consumed_unix_ms = ?
WHERE schedule_id = ? AND state = ? AND revision < ?`,
		contracts.AutomationEventStateSuperseded, nowMs, scheduleID, contracts.AutomationEventStatePending, newRevision,
	); err != nil {
		return fmt.Errorf("supersede stale pending events for schedule %q: %w", scheduleID, err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0, finished_unix_ms = ?
WHERE schedule_id = ? AND state = ? AND schedule_revision < ?`,
		contracts.AutomationRunStateCancelled, reasonCode, reasonMsg, nowMs, scheduleID, contracts.AutomationRunStateRetryWait, newRevision,
	); err != nil {
		return fmt.Errorf("cancel stale retry_wait runs for schedule %q: %w", scheduleID, err)
	}
	return nil
}

func insertAutomationEventTx(ctx context.Context, tx *sql.Tx, evt contracts.AutomationEvent, nowMs int64) (*contracts.AutomationEvent, bool, error) {
	evt.EventID = strings.TrimSpace(evt.EventID)
	if evt.EventID == "" {
		evt.EventID = "aevt_" + uuid.NewString()
	}
	if strings.TrimSpace(evt.State) == "" {
		evt.State = contracts.AutomationEventStatePending
	}
	if evt.ReceivedUnixMs <= 0 {
		evt.ReceivedUnixMs = nowMs
	}

	_, err := tx.ExecContext(ctx, `
INSERT INTO automation_events (
	event_id, schedule_id, revision, source, trigger_key,
	payload_summary, state, received_unix_ms, consumed_unix_ms, expires_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		evt.EventID,
		evt.ScheduleID,
		evt.Revision,
		evt.Source,
		evt.TriggerKey,
		evt.PayloadSummary,
		evt.State,
		evt.ReceivedUnixMs,
		evt.ConsumedUnixMs,
		evt.ExpiresUnixMs,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			existing, qErr := queryAutomationEventByTriggerKey(ctx, tx, evt.ScheduleID, evt.Source, evt.TriggerKey)
			if qErr != nil {
				return nil, false, qErr
			}
			return existing, false, nil
		}
		return nil, false, fmt.Errorf("insert automation event: %w", err)
	}
	cp := evt
	return &cp, true, nil
}

func queryAutomationEventByTriggerKey(ctx context.Context, q queryRower, scheduleID, source, triggerKey string) (*contracts.AutomationEvent, error) {
	var e contracts.AutomationEvent
	err := q.QueryRowContext(ctx, `
SELECT event_id, schedule_id, revision, source, trigger_key, payload_summary, state, received_unix_ms, consumed_unix_ms, expires_unix_ms
FROM automation_events
WHERE schedule_id = ? AND source = ? AND trigger_key = ?`,
		scheduleID, source, triggerKey,
	).Scan(
		&e.EventID,
		&e.ScheduleID,
		&e.Revision,
		&e.Source,
		&e.TriggerKey,
		&e.PayloadSummary,
		&e.State,
		&e.ReceivedUnixMs,
		&e.ConsumedUnixMs,
		&e.ExpiresUnixMs,
	)
	if err != nil {
		return nil, fmt.Errorf("query existing automation event: %w", err)
	}
	return &e, nil
}

func (s *SQLiteStore) probeDueAutomationWork(ctx context.Context, nowMs int64) (hasRetry, hasEvent, hasTime bool, err error) {
	var r, e, t int
	err = s.sqlDB.QueryRowContext(ctx, `
SELECT
	EXISTS(SELECT 1 FROM schedule_runs WHERE state = 'retry_wait' AND retry_unix_ms <= ? LIMIT 1),
	EXISTS(SELECT 1 FROM automation_events WHERE state = 'pending' LIMIT 1),
	EXISTS(SELECT 1 FROM schedules WHERE enabled = 1 AND deleted_unix_ms = 0 AND next_unix_ms > 0 AND next_unix_ms <= ? LIMIT 1)`,
		nowMs, nowMs,
	).Scan(&r, &e, &t)
	if err != nil {
		return false, false, false, fmt.Errorf("probe due automation work: %w", err)
	}
	return r != 0, e != 0, t != 0, nil
}

func countActiveBucketsTx(ctx context.Context, tx *sql.Tx) (inFlight int, retryWait int, err error) {
	err = tx.QueryRowContext(ctx, `
SELECT
	COALESCE(SUM(CASE WHEN state IN ('claimed', 'dispatching', 'running', 'unknown') THEN 1 ELSE 0 END), 0),
	COALESCE(SUM(CASE WHEN state = 'retry_wait' THEN 1 ELSE 0 END), 0)
FROM schedule_runs
WHERE state IN ('claimed', 'dispatching', 'running', 'retry_wait', 'unknown')`,
	).Scan(&inFlight, &retryWait)
	if err != nil {
		return 0, 0, fmt.Errorf("count active automation run buckets: %w", err)
	}
	return inFlight, retryWait, nil
}

func hasActiveRunForScheduleTx(ctx context.Context, tx *sql.Tx, scheduleID string) (bool, error) {
	var exists int
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS(
	SELECT 1 FROM schedule_runs
	WHERE schedule_id = ? AND state IN ('claimed', 'dispatching', 'running', 'retry_wait', 'unknown')
	LIMIT 1
)`, scheduleID).Scan(&exists); err != nil {
		return false, fmt.Errorf("check active run for schedule %q: %w", scheduleID, err)
	}
	return exists != 0, nil
}

func listDueRetryCandidatesTx(ctx context.Context, tx *sql.Tx, nowMs int64, limit int) ([]contracts.AutomationRun, error) {
	rows, err := tx.QueryContext(ctx,
		selectAutomationRunColumns+` FROM schedule_runs WHERE state = 'retry_wait' AND retry_unix_ms <= ? ORDER BY retry_unix_ms ASC, run_id ASC LIMIT ?`,
		nowMs, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list due retry candidates: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]contracts.AutomationRun, 0)
	for rows.Next() {
		r, scanErr := scanAutomationRun(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func listPendingEventCandidatesTx(ctx context.Context, tx *sql.Tx, limit int) ([]contracts.AutomationEvent, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT event_id, schedule_id, revision, source, trigger_key, payload_summary, state, received_unix_ms, consumed_unix_ms, expires_unix_ms
FROM automation_events
WHERE state = 'pending'
ORDER BY received_unix_ms ASC, event_id ASC
LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list pending event candidates: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]contracts.AutomationEvent, 0)
	for rows.Next() {
		var e contracts.AutomationEvent
		if scanErr := rows.Scan(
			&e.EventID,
			&e.ScheduleID,
			&e.Revision,
			&e.Source,
			&e.TriggerKey,
			&e.PayloadSummary,
			&e.State,
			&e.ReceivedUnixMs,
			&e.ConsumedUnixMs,
			&e.ExpiresUnixMs,
		); scanErr != nil {
			return nil, fmt.Errorf("scan pending event candidate: %w", scanErr)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func listDueTimeScheduleCandidatesTx(ctx context.Context, tx *sql.Tx, nowMs int64, limit int) ([]contracts.AutomationSchedule, error) {
	rows, err := tx.QueryContext(ctx,
		selectAutomationScheduleColumns+` FROM schedules WHERE enabled = 1 AND deleted_unix_ms = 0 AND next_unix_ms > 0 AND next_unix_ms <= ? ORDER BY next_unix_ms ASC, id ASC LIMIT ?`,
		nowMs, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list due time schedule candidates: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]contracts.AutomationSchedule, 0)
	for rows.Next() {
		s, scanErr := scanAutomationSchedule(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func claimSingleRetryTx(
	ctx context.Context,
	tx *sql.Tx,
	cand contracts.AutomationRun,
	nowMs int64,
	maxGlobalActive int,
	inFlightActive *int,
	retryWaitCount *int,
	totalActive *int,
) (claimStepOutcome, contracts.AutomationRun, error) {
	sched, err := queryAutomationSchedule(ctx, tx, cand.ScheduleID, true)
	if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, err
	}

	cancelReason := ""
	cancelMsg := ""
	switch {
	case sched == nil || sched.DeletedUnixMs != 0:
		cancelReason = "schedule_deleted"
		cancelMsg = "schedule deleted before retry"
	case sched.Revision != cand.ScheduleRevision:
		cancelReason = "schedule_updated"
		cancelMsg = "schedule updated before retry"
	case !sched.Enabled && cand.Source != contracts.AutomationTriggerManual:
		cancelReason = "schedule_paused"
		cancelMsg = "schedule paused before retry"
	}

	if cancelReason != "" {
		res, execErr := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0, finished_unix_ms = ?
WHERE run_id = ? AND state = 'retry_wait' AND attempt_no = ?`,
			contracts.AutomationRunStateCancelled, cancelReason, cancelMsg, nowMs, cand.RunID, cand.AttemptNo,
		)
		if execErr != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("cancel stale retry run: %w", execErr)
		}
		if n, _ := res.RowsAffected(); n > 0 {
			if *retryWaitCount > 0 {
				*retryWaitCount--
			}
			if *totalActive > 0 {
				*totalActive--
			}
			cand.State = contracts.AutomationRunStateCancelled
			cand.ReasonCode = cancelReason
			cand.ReasonMessage = cancelMsg
			cand.RetryUnixMs = 0
			cand.FinishedUnixMs = nowMs
			return claimOutcomeRecordedTerminal, cand, nil
		}
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	if *inFlightActive >= maxGlobalActive {
		return claimOutcomeCapacityFull, contracts.AutomationRun{}, nil
	}

	nextAttempt := cand.AttemptNo + 1
	res, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, attempt_no = ?, retry_unix_ms = 0, reason_code = '', reason_message = ''
WHERE run_id = ? AND state = 'retry_wait' AND attempt_no = ?`,
		contracts.AutomationRunStateClaimed, nextAttempt, cand.RunID, cand.AttemptNo,
	)
	if err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("claim retry run %q: %w", cand.RunID, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO automation_attempts (
	run_id, attempt_no, client_cmd_id, turn_id, state, reason_code, reason_message, started_unix_ms, finished_unix_ms
) VALUES (?, ?, '', '', ?, '', '', ?, 0)`,
		cand.RunID, nextAttempt, contracts.AutomationAttemptStateClaimed, nowMs,
	); err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("insert retry attempt row: %w", err)
	}

	*inFlightActive++
	if *retryWaitCount > 0 {
		*retryWaitCount--
	}

	cand.State = contracts.AutomationRunStateClaimed
	cand.AttemptNo = nextAttempt
	cand.RetryUnixMs = 0
	cand.ReasonCode = ""
	cand.ReasonMessage = ""
	return claimOutcomeClaimed, cand, nil
}

func claimSingleEventTx(
	ctx context.Context,
	tx *sql.Tx,
	evt contracts.AutomationEvent,
	nowMs int64,
	maxGlobalActive int,
	inFlightActive *int,
	totalActive *int,
) (claimStepOutcome, contracts.AutomationRun, error) {
	if evt.ExpiresUnixMs > 0 && evt.ExpiresUnixMs <= nowMs {
		if _, err := tx.ExecContext(ctx, `
UPDATE automation_events SET state = ?, consumed_unix_ms = ? WHERE event_id = ? AND state = 'pending'`,
			contracts.AutomationEventStateExpired, nowMs, evt.EventID,
		); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("expire automation event: %w", err)
		}
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	sched, err := queryAutomationSchedule(ctx, tx, evt.ScheduleID, true)
	if err != nil && !errors.Is(err, contracts.ErrNotFound) {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, err
	}

	if sched == nil || sched.DeletedUnixMs != 0 || sched.Revision != evt.Revision || (!sched.Enabled && evt.Source != contracts.AutomationTriggerManual) {
		if _, err := tx.ExecContext(ctx, `
UPDATE automation_events SET state = ?, consumed_unix_ms = ? WHERE event_id = ? AND state = 'pending'`,
			contracts.AutomationEventStateSuperseded, nowMs, evt.EventID,
		); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("supersede stale automation event: %w", err)
		}
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	existingRun, err := queryAutomationRunByTriggerKey(ctx, tx, evt.ScheduleID, evt.Source, evt.TriggerKey)
	if err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, err
	}
	if existingRun != nil {
		if _, err := tx.ExecContext(ctx, `
UPDATE automation_events SET state = ?, consumed_unix_ms = ? WHERE event_id = ? AND state = 'pending'`,
			contracts.AutomationEventStateConsumed, nowMs, evt.EventID,
		); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("mark duplicate event consumed: %w", err)
		}
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	active, err := hasActiveRunForScheduleTx(ctx, tx, evt.ScheduleID)
	if err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, err
	}
	if active {
		if _, err := tx.ExecContext(ctx, `
UPDATE automation_events SET state = ?, consumed_unix_ms = ? WHERE event_id = ? AND state = 'pending'`,
			contracts.AutomationEventStateConsumed, nowMs, evt.EventID,
		); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("mark overlapped event consumed: %w", err)
		}
		skipped := newTerminalAutomationRun(*sched, evt.Source, evt.TriggerKey, evt.PayloadSummary, 0, nowMs,
			contracts.AutomationRunStateSkipped, "overlap_active", "schedule already has an active run")
		inserted, err := insertRunRecordTx(ctx, tx, skipped, false)
		if err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, err
		}
		if inserted {
			return claimOutcomeRecordedTerminal, skipped, nil
		}
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	if *totalActive >= maxGlobalActive {
		return claimOutcomeCapacityFull, contracts.AutomationRun{}, nil
	}

	res, err := tx.ExecContext(ctx, `
UPDATE automation_events SET state = ?, consumed_unix_ms = ? WHERE event_id = ? AND state = 'pending'`,
		contracts.AutomationEventStateConsumed, nowMs, evt.EventID,
	)
	if err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, fmt.Errorf("consume automation event: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	run := newClaimedAutomationRun(*sched, evt.Source, evt.TriggerKey, evt.PayloadSummary, 0, nowMs)
	inserted, err := insertRunRecordTx(ctx, tx, run, true)
	if err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, err
	}
	if !inserted {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil
	}

	*inFlightActive++
	*totalActive++
	return claimOutcomeClaimed, run, nil
}

func claimSingleTimeScheduleTx(
	ctx context.Context,
	tx *sql.Tx,
	sched contracts.AutomationSchedule,
	now time.Time,
	nowMs int64,
	lateGrace time.Duration,
	maxGlobalActive int,
	nextCalc func(sched contracts.AutomationSchedule, after time.Time) (int64, error),
	inFlightActive *int,
	totalActive *int,
) (claimStepOutcome, contracts.AutomationRun, []contracts.AutomationRun, error) {
	scheduledMs := sched.NextUnixMs
	if scheduledMs <= 0 || scheduledMs > nowMs {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, nil
	}
	scheduledAt := time.UnixMilli(scheduledMs).UTC()
	isOneShot := sched.TriggerConfig.Time != nil && sched.TriggerConfig.Time.Kind == contracts.AutomationTimeRuleAt
	withinGrace := now.Sub(scheduledAt) <= lateGrace

	computeStrictNext := func(after time.Time) (int64, error) {
		if isOneShot {
			return 0, nil
		}
		if nextCalc == nil {
			return 0, fmt.Errorf("%w: nextCalc callback is required for repeating time schedules", contracts.ErrInvalidArgument)
		}
		nextMs, err := nextCalc(sched, after)
		if err != nil {
			return 0, err
		}
		// 保证时钟回拨时游标永不倒走。
		if nextMs > 0 && nextMs <= scheduledMs {
			nextMs, err = nextCalc(sched, scheduledAt)
			if err != nil {
				return 0, err
			}
			if nextMs > 0 && nextMs <= scheduledMs {
				return 0, fmt.Errorf("next schedule timestamp %d did not advance past %d", nextMs, scheduledMs)
			}
		}
		return nextMs, nil
	}

	disableCorruptSchedule := func(calcErr error) (claimStepOutcome, contracts.AutomationRun, []contracts.AutomationRun, error) {
		if _, uErr := tx.ExecContext(ctx, `
UPDATE schedules SET enabled = 0, next_unix_ms = 0, updated_unix_ms = ? WHERE id = ? AND revision = ?`,
			nowMs, sched.ScheduleID, sched.Revision,
		); uErr != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, fmt.Errorf("disable corrupt schedule %q: %w", sched.ScheduleID, uErr)
		}
		failedRun := newTerminalAutomationRun(sched, contracts.AutomationTriggerTime, fmt.Sprintf("time:%d", scheduledMs), "", scheduledMs, nowMs,
			contracts.AutomationRunStateSkipped, "invalid_rule", calcErr.Error())
		if inserted, iErr := insertRunRecordTx(ctx, tx, failedRun, false); iErr != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, iErr
		} else if inserted {
			return claimOutcomeRecordedTerminal, contracts.AutomationRun{}, []contracts.AutomationRun{failedRun}, nil
		}
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, nil
	}

	// 场景 A：当前到期点仍在迟到宽限窗口内（now - scheduledAt <= lateGrace）。
	if withinGrace {
		newNextMs, err := computeStrictNext(now)
		if err != nil {
			return disableCorruptSchedule(err)
		}

		active, err := hasActiveRunForScheduleTx(ctx, tx, sched.ScheduleID)
		if err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
		}
		if active {
			if err := advanceScheduleCursorTx(ctx, tx, sched.ScheduleID, sched.Revision, scheduledMs, newNextMs); err != nil {
				return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
			}
			skipped := newTerminalAutomationRun(sched, contracts.AutomationTriggerTime, fmt.Sprintf("time:%d", scheduledMs), "", scheduledMs, nowMs,
				contracts.AutomationRunStateSkipped, "overlap_active", "previous run is still active")
			inserted, iErr := insertRunRecordTx(ctx, tx, skipped, false)
			if iErr != nil {
				return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, iErr
			}
			if inserted {
				return claimOutcomeRecordedTerminal, contracts.AutomationRun{}, []contracts.AutomationRun{skipped}, nil
			}
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, nil
		}

		if *totalActive >= maxGlobalActive {
			// 全局并发名额已满，保留原游标等待下一轮核对认领。
			return claimOutcomeCapacityFull, contracts.AutomationRun{}, nil, nil
		}

		if err := advanceScheduleCursorTx(ctx, tx, sched.ScheduleID, sched.Revision, scheduledMs, newNextMs); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
		}
		run := newClaimedAutomationRun(sched, contracts.AutomationTriggerTime, fmt.Sprintf("time:%d", scheduledMs), "", scheduledMs, nowMs)
		inserted, iErr := insertRunRecordTx(ctx, tx, run, true)
		if iErr != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, iErr
		}
		if !inserted {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, nil
		}
		*inFlightActive++
		*totalActive++
		return claimOutcomeClaimed, run, nil, nil
	}

	// 场景 B：scheduledAt 已超出迟到宽限窗口（如机器休眠或守护进程离线跨过多个触发点）。
	// 合并全部超窗点为最多 1 条 missed 记录，且若 [now - lateGrace, now] 内存在更近触发点，最多只补跑最近 1 次。
	var (
		catchUpMs int64
		newNextMs int64
	)
	if isOneShot {
		catchUpMs = 0
		newNextMs = 0
	} else {
		if nextCalc == nil {
			return disableCorruptSchedule(fmt.Errorf("%w: nextCalc callback is required", contracts.ErrInvalidArgument))
		}
		graceStart := now.Add(-lateGrace)
		candMs, err := nextCalc(sched, graceStart.Add(-time.Millisecond))
		if err != nil {
			return disableCorruptSchedule(err)
		}
		if candMs > 0 && candMs <= scheduledMs {
			candMs, err = nextCalc(sched, scheduledAt)
			if err != nil {
				return disableCorruptSchedule(err)
			}
		}
		if candMs == 0 || candMs > nowMs {
			catchUpMs = 0
			newNextMs = candMs
		} else {
			// 在 [graceStart, now] 宽限窗内步进至最后一个 <= nowMs 的时点，避免触发多次补跑。
			curMs := candMs
			const maxGraceSteps = 10000
			for step := 0; step < maxGraceSteps; step++ {
				nxtMs, stepErr := nextCalc(sched, time.UnixMilli(curMs).UTC())
				if stepErr != nil {
					return disableCorruptSchedule(stepErr)
				}
				if nxtMs == 0 || nxtMs <= curMs {
					catchUpMs = curMs
					newNextMs = 0
					break
				}
				if nxtMs > nowMs {
					catchUpMs = curMs
					newNextMs = nxtMs
					break
				}
				curMs = nxtMs
			}
			if catchUpMs == 0 {
				catchUpMs = curMs
				nxtMs, stepErr := nextCalc(sched, now)
				if stepErr != nil {
					return disableCorruptSchedule(stepErr)
				}
				newNextMs = nxtMs
			}
		}
		// 严格保护：新游标永不倒走。
		if newNextMs > 0 && newNextMs <= scheduledMs {
			nxtMs, err := nextCalc(sched, scheduledAt)
			if err != nil {
				return disableCorruptSchedule(err)
			}
			newNextMs = nxtMs
		}
	}

	var terminals []contracts.AutomationRun
	missedMsg := fmt.Sprintf("missed scheduled trigger(s) starting at %s (exceeded %s late grace)",
		scheduledAt.Format(time.RFC3339), lateGrace)
	missedRun := newTerminalAutomationRun(sched, contracts.AutomationTriggerTime, fmt.Sprintf("time:%d", scheduledMs), "", scheduledMs, nowMs,
		contracts.AutomationRunStateMissed, "late_grace_exceeded", missedMsg)
	if inserted, err := insertRunRecordTx(ctx, tx, missedRun, false); err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
	} else if inserted {
		terminals = append(terminals, missedRun)
	}

	if catchUpMs == 0 {
		if err := advanceScheduleCursorTx(ctx, tx, sched.ScheduleID, sched.Revision, scheduledMs, newNextMs); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
		}
		return claimOutcomeRecordedTerminal, contracts.AutomationRun{}, terminals, nil
	}

	// 存在宽限窗内最近 1 个补跑候选点 catchUpMs。
	active, err := hasActiveRunForScheduleTx(ctx, tx, sched.ScheduleID)
	if err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
	}
	if active {
		if err := advanceScheduleCursorTx(ctx, tx, sched.ScheduleID, sched.Revision, scheduledMs, newNextMs); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
		}
		skipped := newTerminalAutomationRun(sched, contracts.AutomationTriggerTime, fmt.Sprintf("time:%d", catchUpMs), "", catchUpMs, nowMs,
			contracts.AutomationRunStateSkipped, "overlap_active", "previous run is still active during catch-up")
		if inserted, iErr := insertRunRecordTx(ctx, tx, skipped, false); iErr != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, iErr
		} else if inserted {
			terminals = append(terminals, skipped)
		}
		return claimOutcomeRecordedTerminal, contracts.AutomationRun{}, terminals, nil
	}

	if *totalActive >= maxGlobalActive {
		// 名额已满：先落库超窗 missed 摘要，把游标推到 catchUpMs 留给下一轮抢槽。
		if err := advanceScheduleCursorTx(ctx, tx, sched.ScheduleID, sched.Revision, scheduledMs, catchUpMs); err != nil {
			return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
		}
		return claimOutcomeCapacityFull, contracts.AutomationRun{}, terminals, nil
	}

	if err := advanceScheduleCursorTx(ctx, tx, sched.ScheduleID, sched.Revision, scheduledMs, newNextMs); err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
	}
	catchUpRun := newClaimedAutomationRun(sched, contracts.AutomationTriggerTime, fmt.Sprintf("time:%d", catchUpMs), "", catchUpMs, nowMs)
	inserted, err := insertRunRecordTx(ctx, tx, catchUpRun, true)
	if err != nil {
		return claimOutcomeSkippedNoop, contracts.AutomationRun{}, nil, err
	}
	if !inserted {
		return claimOutcomeRecordedTerminal, contracts.AutomationRun{}, terminals, nil
	}
	*inFlightActive++
	*totalActive++
	return claimOutcomeClaimed, catchUpRun, terminals, nil
}

func advanceScheduleCursorTx(ctx context.Context, tx *sql.Tx, scheduleID string, revision uint64, prevNextMs, newNextMs int64) error {
	if newNextMs > 0 && newNextMs < prevNextMs {
		newNextMs = prevNextMs
	}
	res, err := tx.ExecContext(ctx, `
UPDATE schedules
SET next_unix_ms = ?
WHERE id = ? AND deleted_unix_ms = 0 AND revision = ? AND next_unix_ms = ?`,
		newNextMs, scheduleID, revision, prevNextMs,
	)
	if err != nil {
		return fmt.Errorf("advance schedule %q cursor: %w", scheduleID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("check advance schedule cursor rows: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("%w: schedule %q cursor changed concurrently", contracts.ErrPreconditionFailed, scheduleID)
	}
	return nil
}

func newClaimedAutomationRun(
	sched contracts.AutomationSchedule,
	source string,
	triggerKey string,
	payloadSummary string,
	scheduledMs int64,
	nowMs int64,
) contracts.AutomationRun {
	return contracts.AutomationRun{
		RunID:            "arun_" + uuid.NewString(),
		ScheduleID:       sched.ScheduleID,
		ScheduleRevision: sched.Revision,
		Source:           source,
		TriggerKey:       triggerKey,
		PayloadSummary:   payloadSummary,
		ScheduledUnixMs:  scheduledMs,
		TriggeredUnixMs:  nowMs,
		State:            contracts.AutomationRunStateClaimed,
		AttemptNo:        1,
		MaxRetries:       sched.MaxRetries,
		StartedUnixMs:    nowMs,
	}
}

func newTerminalAutomationRun(
	sched contracts.AutomationSchedule,
	source string,
	triggerKey string,
	payloadSummary string,
	scheduledMs int64,
	nowMs int64,
	state string,
	reasonCode string,
	reasonMsg string,
) contracts.AutomationRun {
	return contracts.AutomationRun{
		RunID:            "arun_" + uuid.NewString(),
		ScheduleID:       sched.ScheduleID,
		ScheduleRevision: sched.Revision,
		Source:           source,
		TriggerKey:       triggerKey,
		PayloadSummary:   payloadSummary,
		ScheduledUnixMs:  scheduledMs,
		TriggeredUnixMs:  nowMs,
		State:            state,
		ReasonCode:       reasonCode,
		ReasonMessage:    reasonMsg,
		AttemptNo:        1,
		MaxRetries:       sched.MaxRetries,
		StartedUnixMs:    nowMs,
		FinishedUnixMs:   nowMs,
	}
}

func insertRunRecordTx(ctx context.Context, tx *sql.Tx, run contracts.AutomationRun, createInitialAttempt bool) (bool, error) {
	_, err := tx.ExecContext(ctx, `
INSERT INTO schedule_runs (
	run_id, schedule_id, schedule_revision, source, trigger_key, payload_summary,
	scheduled_unix_ms, triggered_unix_ms, state, reason_code, reason_message,
	session_id, turn_id, attempt_no, max_retries, retry_unix_ms,
	started_unix_ms, finished_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.RunID,
		run.ScheduleID,
		run.ScheduleRevision,
		run.Source,
		run.TriggerKey,
		run.PayloadSummary,
		run.ScheduledUnixMs,
		run.TriggeredUnixMs,
		run.State,
		run.ReasonCode,
		run.ReasonMessage,
		run.SessionID,
		run.TurnID,
		run.AttemptNo,
		run.MaxRetries,
		run.RetryUnixMs,
		run.StartedUnixMs,
		run.FinishedUnixMs,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return false, nil
		}
		return false, fmt.Errorf("insert schedule_runs: %w", err)
	}
	if createInitialAttempt {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO automation_attempts (
	run_id, attempt_no, client_cmd_id, turn_id, state, reason_code, reason_message, started_unix_ms, finished_unix_ms
) VALUES (?, ?, '', '', ?, '', '', ?, 0)`,
			run.RunID, run.AttemptNo, contracts.AutomationAttemptStateClaimed, run.StartedUnixMs,
		); err != nil {
			return false, fmt.Errorf("insert initial automation_attempts: %w", err)
		}
	}
	return true, nil
}

func cancelClaimedRunTx(ctx context.Context, tx *sql.Tx, runID string, attemptNo int, reasonCode, reasonMsg string, nowMs int64) error {
	if _, err := tx.ExecContext(ctx, `
UPDATE schedule_runs
SET state = ?, reason_code = ?, reason_message = ?, retry_unix_ms = 0, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ? AND state = ?`,
		contracts.AutomationRunStateCancelled, reasonCode, reasonMsg, nowMs, runID, attemptNo, contracts.AutomationRunStateClaimed,
	); err != nil {
		return fmt.Errorf("cancel claimed run %q: %w", runID, err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE automation_attempts
SET state = ?, reason_code = ?, reason_message = ?, finished_unix_ms = ?
WHERE run_id = ? AND attempt_no = ?`,
		contracts.AutomationAttemptStateCancelled, reasonCode, reasonMsg, nowMs, runID, attemptNo,
	); err != nil {
		return fmt.Errorf("cancel claimed attempt %q/%d: %w", runID, attemptNo, err)
	}
	return nil
}

func mapRunTerminalToAttemptState(runState string) string {
	switch runState {
	case contracts.AutomationRunStateSucceeded:
		return contracts.AutomationAttemptStateSucceeded
	case contracts.AutomationRunStateCancelled:
		return contracts.AutomationAttemptStateCancelled
	default:
		return contracts.AutomationAttemptStateFailed
	}
}

func formatAutomationRunCursor(startedUnixMs int64, runID string) string {
	return strconv.FormatInt(startedUnixMs, 10) + ":" + runID
}

func parseAutomationRunCursor(cursor string) (int64, string, error) {
	parts := strings.SplitN(cursor, ":", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[1]) == "" {
		return 0, "", fmt.Errorf("%w: invalid automation run cursor", contracts.ErrInvalidArgument)
	}
	startedMs, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("%w: invalid automation run cursor timestamp", contracts.ErrInvalidArgument)
	}
	return startedMs, parts[1], nil
}
