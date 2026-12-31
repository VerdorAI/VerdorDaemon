package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// 编译期接口契约检查：确保 SQLiteStore 完整实现 BackgroundTaskRepository。
var _ contracts.BackgroundTaskRepository = (*SQLiteStore)(nil)

// ==============================
// 后台异步任务与时间线事件持久化仓储（v31 · design/0081）
// ==============================

const maxBackgroundTaskEventsPerTask = 500 // 单任务允许保留的结构化时间线事件硬上限

// UpsertBackgroundTask 幂等写入或更新单条后台/定时任务元数据及关联日志相对路径。
//
// 冲突更新时保留首次 created_unix_ms；当入参 logRelPath 或 daemonEpoch 为空时保留库内既有非空值；
// log_size_bytes 与 is_log_truncated 采用单调保高策略以防纯元数据更新误抹日志进度。
func (s *SQLiteStore) UpsertBackgroundTask(ctx context.Context, rec *corev1.BackgroundTaskSummary, logRelPath, daemonEpoch string) error {
	if rec == nil || strings.TrimSpace(rec.GetTaskId()) == "" {
		return fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}

	taskID := strings.TrimSpace(rec.GetTaskId())
	nowMs := time.Now().UnixMilli()
	createdMs := rec.GetCreatedUnixMs()
	if createdMs <= 0 {
		createdMs = nowMs
	}
	updatedMs := rec.GetUpdatedUnixMs()
	if updatedMs <= 0 {
		updatedMs = nowMs
	}

	capsJSON, err := marshalTaskCapabilitiesWithQuickShell(rec)
	if err != nil {
		return err
	}
	schedJSON, err := marshalTaskScheduleMeta(rec.GetScheduleMeta())
	if err != nil {
		return err
	}

	scope := rec.GetScope()
	if scope == corev1.TaskScope_TASK_SCOPE_UNSPECIFIED {
		if strings.TrimSpace(rec.GetSessionId()) != "" {
			scope = corev1.TaskScope_TASK_SCOPE_SESSION
		} else {
			scope = corev1.TaskScope_TASK_SCOPE_WORKSPACE
		}
	}
	logFormat := rec.GetLogFormat()
	if logFormat == corev1.TaskLogFormat_TASK_LOG_FORMAT_UNSPECIFIED {
		if rec.GetCategory() == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			logFormat = corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE
		} else {
			logFormat = corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM
		}
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO session_background_tasks (
	task_id, session_id, workspace_root, scope, category, log_format,
	source_engine, external_task_id, tool_call_id, subagent_id,
	status, status_reason, title, command, exit_code, has_exit_code,
	capabilities_json, schedule_json, detected_url,
	log_rel_path, log_size_bytes, is_log_truncated, daemon_epoch,
	created_unix_ms, updated_unix_ms, finished_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(task_id) DO UPDATE SET
	session_id = excluded.session_id,
	workspace_root = excluded.workspace_root,
	scope = excluded.scope,
	category = excluded.category,
	log_format = excluded.log_format,
	source_engine = excluded.source_engine,
	external_task_id = excluded.external_task_id,
	tool_call_id = excluded.tool_call_id,
	subagent_id = excluded.subagent_id,
	status = excluded.status,
	status_reason = excluded.status_reason,
	title = excluded.title,
	command = excluded.command,
	exit_code = excluded.exit_code,
	has_exit_code = excluded.has_exit_code,
	capabilities_json = excluded.capabilities_json,
	schedule_json = excluded.schedule_json,
	detected_url = CASE
		WHEN excluded.detected_url != '' THEN excluded.detected_url
		ELSE session_background_tasks.detected_url
	END,
	log_rel_path = CASE
		WHEN excluded.log_rel_path != '' THEN excluded.log_rel_path
		ELSE session_background_tasks.log_rel_path
	END,
	log_size_bytes = CASE
		WHEN excluded.log_size_bytes > session_background_tasks.log_size_bytes THEN excluded.log_size_bytes
		ELSE session_background_tasks.log_size_bytes
	END,
	is_log_truncated = CASE
		WHEN excluded.is_log_truncated != 0 THEN 1
		ELSE session_background_tasks.is_log_truncated
	END,
	daemon_epoch = CASE
		WHEN excluded.daemon_epoch != '' THEN excluded.daemon_epoch
		ELSE session_background_tasks.daemon_epoch
	END,
	updated_unix_ms = excluded.updated_unix_ms,
	finished_unix_ms = CASE
		WHEN excluded.finished_unix_ms > 0 THEN excluded.finished_unix_ms
		ELSE session_background_tasks.finished_unix_ms
	END`,
		taskID,
		strings.TrimSpace(rec.GetSessionId()),
		strings.TrimSpace(rec.GetWorkspaceRoot()),
		int32(scope),
		int32(rec.GetCategory()),
		int32(logFormat),
		strings.TrimSpace(rec.GetSourceEngine()),
		strings.TrimSpace(rec.GetExternalTaskId()),
		strings.TrimSpace(rec.GetToolCallId()),
		strings.TrimSpace(rec.GetSubagentId()),
		int32(rec.GetStatus()),
		strings.TrimSpace(rec.GetStatusReason()),
		rec.GetTitle(),
		rec.GetCommand(),
		rec.GetExitCode(),
		boolToSQLiteInt(rec.GetHasExitCode()),
		capsJSON,
		schedJSON,
		strings.TrimSpace(rec.GetDetectedLocalUrl()),
		strings.TrimSpace(logRelPath),
		int64(rec.GetLogSizeBytes()),
		boolToSQLiteInt(rec.GetLogTruncated()),
		strings.TrimSpace(daemonEpoch),
		createdMs,
		updatedMs,
		rec.GetFinishedUnixMs(),
	)
	if err != nil {
		return fmt.Errorf("upsert background task %q: %w", taskID, err)
	}
	return nil
}

// GetBackgroundTask 按 taskID 读取任务元数据与日志相对路径；不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetBackgroundTask(ctx context.Context, taskID string) (*corev1.BackgroundTaskSummary, string, error) {
	id := strings.TrimSpace(taskID)
	if id == "" {
		return nil, "", fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}
	row := s.sqlDB.QueryRowContext(ctx, selectBackgroundTaskColumns+` FROM session_background_tasks WHERE task_id = ?`, id)
	rec, relPath, err := scanBackgroundTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", contracts.ErrNotFound
	}
	if err != nil {
		return nil, "", fmt.Errorf("get background task %q: %w", id, err)
	}
	return rec, relPath, nil
}

// ListBackgroundTasks 按会话、工作区与作用域查询持久化任务列表，按 updated_unix_ms DESC 排序受 limit 约束。
// 当 includeHistorical 为 false 时仅返回活跃态（RUNNING / SCHEDULED）。
func (s *SQLiteStore) ListBackgroundTasks(
	ctx context.Context,
	sessionID string,
	workspaceRoot string,
	scope corev1.TaskScope,
	includeHistorical bool,
	limit int,
) ([]*corev1.BackgroundTaskSummary, error) {
	var (
		conds []string
		args  []any
	)
	if sid := strings.TrimSpace(sessionID); sid != "" {
		conds = append(conds, "session_id = ?")
		args = append(args, sid)
	}
	if ws := strings.TrimSpace(workspaceRoot); ws != "" {
		conds = append(conds, "workspace_root = ?")
		args = append(args, ws)
	}
	if scope != corev1.TaskScope_TASK_SCOPE_UNSPECIFIED {
		conds = append(conds, "scope = ?")
		args = append(args, int32(scope))
	}
	if !includeHistorical {
		conds = append(conds, "status IN (?, ?)")
		args = append(args,
			int32(corev1.TaskStatus_TASK_STATUS_RUNNING),
			int32(corev1.TaskStatus_TASK_STATUS_SCHEDULED),
		)
	}

	query := selectBackgroundTaskColumns + " FROM session_background_tasks"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY updated_unix_ms DESC, created_unix_ms DESC, task_id ASC"
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list background tasks: %w", err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]*corev1.BackgroundTaskSummary, 0)
	for rows.Next() {
		rec, _, scanErr := scanBackgroundTask(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan background task: %w", scanErr)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate background tasks: %w", err)
	}
	return out, nil
}

// AppendBackgroundTaskEvent 插入一条结构化任务时间线事件，并对同一 task_id 强制封顶保留最新 500 条。
func (s *SQLiteStore) AppendBackgroundTaskEvent(ctx context.Context, taskID string, ev *corev1.TaskTimelineEvent) error {
	tid := strings.TrimSpace(taskID)
	if tid == "" || ev == nil {
		return fmt.Errorf("%w: task_id and event are required", contracts.ErrInvalidArgument)
	}

	eventID := strings.TrimSpace(ev.GetEventId())
	if eventID == "" {
		eventID = "tev_" + uuid.NewString()
	}
	tsMs := ev.GetTimestampUnixMs()
	if tsMs <= 0 {
		tsMs = time.Now().UnixMilli()
	}
	kind := strings.TrimSpace(ev.GetKind())
	if kind == "" {
		kind = "event"
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin append background task event tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
INSERT INTO session_task_timeline_events (
	event_id, task_id, kind, summary, detail, linked_session_id, timestamp_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(event_id) DO UPDATE SET
	kind = excluded.kind,
	summary = excluded.summary,
	detail = excluded.detail,
	linked_session_id = excluded.linked_session_id,
	timestamp_unix_ms = excluded.timestamp_unix_ms`,
		eventID,
		tid,
		kind,
		ev.GetSummary(),
		ev.GetDetail(),
		strings.TrimSpace(ev.GetLinkedSessionId()),
		tsMs,
	); err != nil {
		return fmt.Errorf("insert background task event %q for task %q: %w", eventID, tid, err)
	}

	if _, err := tx.ExecContext(ctx, `
DELETE FROM session_task_timeline_events
WHERE task_id = ?
  AND event_id NOT IN (
	SELECT event_id
	FROM session_task_timeline_events
	WHERE task_id = ?
	ORDER BY timestamp_unix_ms DESC, rowid DESC
	LIMIT ?
  )`,
		tid, tid, maxBackgroundTaskEventsPerTask,
	); err != nil {
		return fmt.Errorf("cap background task events for task %q: %w", tid, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit append background task event: %w", err)
	}
	return nil
}

// ListBackgroundTaskEvents 按 timestamp_unix_ms ASC 返回指定任务的时间线事件列表。
// 若 limit > 0，仅截取最新 limit 条事件后再按时间升序返回。
func (s *SQLiteStore) ListBackgroundTaskEvents(ctx context.Context, taskID string, limit int) ([]*corev1.TaskTimelineEvent, error) {
	tid := strings.TrimSpace(taskID)
	if tid == "" {
		return nil, fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}

	var (
		rows *sql.Rows
		err  error
	)
	if limit > 0 {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT event_id, kind, summary, detail, linked_session_id, timestamp_unix_ms
FROM session_task_timeline_events
WHERE task_id = ?
ORDER BY timestamp_unix_ms DESC, rowid DESC
LIMIT ?`, tid, limit)
	} else {
		rows, err = s.sqlDB.QueryContext(ctx, `
SELECT event_id, kind, summary, detail, linked_session_id, timestamp_unix_ms
FROM session_task_timeline_events
WHERE task_id = ?
ORDER BY timestamp_unix_ms ASC, rowid ASC`, tid)
	}
	if err != nil {
		return nil, fmt.Errorf("list background task events for %q: %w", tid, err)
	}
	defer func() { _ = rows.Close() }()

	out := make([]*corev1.TaskTimelineEvent, 0)
	for rows.Next() {
		ev := &corev1.TaskTimelineEvent{}
		if scanErr := rows.Scan(
			&ev.EventId,
			&ev.Kind,
			&ev.Summary,
			&ev.Detail,
			&ev.LinkedSessionId,
			&ev.TimestampUnixMs,
		); scanErr != nil {
			return nil, fmt.Errorf("scan background task event: %w", scanErr)
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate background task events: %w", err)
	}

	// limit > 0 时按倒序取最新窗口，翻转回严格时间升序。
	if limit > 0 && len(out) > 1 {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out, nil
}

// DeleteBackgroundTask 在写事务内读取 log_rel_path 并删除单条记录（外键级联清理事件）；不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) DeleteBackgroundTask(ctx context.Context, taskID string) (string, error) {
	id := strings.TrimSpace(taskID)
	if id == "" {
		return "", fmt.Errorf("%w: task_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return "", fmt.Errorf("begin delete background task tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var logRelPath string
	err = tx.QueryRowContext(ctx, `SELECT log_rel_path FROM session_background_tasks WHERE task_id = ?`, id).Scan(&logRelPath)
	if errors.Is(err, sql.ErrNoRows) {
		return "", contracts.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("query background task %q for delete: %w", id, err)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM session_background_tasks WHERE task_id = ?`, id); err != nil {
		return "", fmt.Errorf("delete background task %q: %w", id, err)
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("commit delete background task %q: %w", id, err)
	}
	return logRelPath, nil
}

// DeleteSessionBackgroundTasks 在写事务内删除归属 sessionID 的全部后台任务记录，返回需清理的日志相对路径列表。
func (s *SQLiteStore) DeleteSessionBackgroundTasks(ctx context.Context, sessionID string) ([]string, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin delete session background tasks tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `SELECT log_rel_path FROM session_background_tasks WHERE session_id = ?`, sid)
	if err != nil {
		return nil, fmt.Errorf("query session %q background log paths: %w", sid, err)
	}
	var paths []string
	for rows.Next() {
		var p string
		if scanErr := rows.Scan(&p); scanErr != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan session %q background log path: %w", sid, scanErr)
		}
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			paths = append(paths, trimmed)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate session %q background log paths: %w", sid, err)
	}
	_ = rows.Close()

	if _, err := tx.ExecContext(ctx, `DELETE FROM session_background_tasks WHERE session_id = ?`, sid); err != nil {
		return nil, fmt.Errorf("delete session %q background tasks: %w", sid, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit delete session %q background tasks: %w", sid, err)
	}
	return paths, nil
}

// ReconcileStaleTasksOnStartup 将非当前 daemonEpoch 遗留的所有活跃态任务收敛为重启终态，
// 清零能力位并返回受影响行数。仅允许在持有常驻排他 HostLock 后由装配层调用，严禁在 Open 中调用。
func (s *SQLiteStore) ReconcileStaleTasksOnStartup(ctx context.Context, currentDaemonEpoch string) (int, error) {
	epoch := strings.TrimSpace(currentDaemonEpoch)
	nowMs := time.Now().UnixMilli()

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin reconcile stale background tasks tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 读取上代遗留的所有活跃任务并逐条收敛，保留 capabilities_json 中可选的 quick_shell 扩展元数据（0 迁移，design/0104 P0-07）。
	type staleRow struct {
		taskID   string
		category corev1.TaskCategory
		capsJSON string
	}
	rows, err := tx.QueryContext(ctx, `
SELECT task_id, category, capabilities_json
FROM session_background_tasks
WHERE daemon_epoch != ?
  AND status IN (?, ?)`,
		epoch,
		int32(corev1.TaskStatus_TASK_STATUS_RUNNING),
		int32(corev1.TaskStatus_TASK_STATUS_SCHEDULED),
	)
	if err != nil {
		return 0, fmt.Errorf("query stale background tasks: %w", err)
	}
	var stale []staleRow
	for rows.Next() {
		var (
			r   staleRow
			cat int32
		)
		if scanErr := rows.Scan(&r.taskID, &cat, &r.capsJSON); scanErr != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("scan stale background task: %w", scanErr)
		}
		r.category = corev1.TaskCategory(cat)
		stale = append(stale, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("iterate stale background tasks: %w", err)
	}
	_ = rows.Close()

	for _, r := range stale {
		nextStatus := corev1.TaskStatus_TASK_STATUS_UNKNOWN
		switch r.category {
		case corev1.TaskCategory_TASK_CATEGORY_USER_PTY,
			corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
			corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL:
			nextStatus = corev1.TaskStatus_TASK_STATUS_EXITED
		}
		clearedCaps := clearCapabilitiesKeepQuickShellMeta(r.capsJSON)
		if _, err := tx.ExecContext(ctx, `
UPDATE session_background_tasks
SET status = ?,
	status_reason = 'daemon_restarted',
	finished_unix_ms = CASE WHEN finished_unix_ms = 0 THEN ? ELSE finished_unix_ms END,
	updated_unix_ms = ?,
	capabilities_json = ?
WHERE task_id = ?`,
			int32(nextStatus),
			nowMs,
			nowMs,
			clearedCaps,
			r.taskID,
		); err != nil {
			return 0, fmt.Errorf("reconcile stale background task %q: %w", r.taskID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit reconcile stale background tasks: %w", err)
	}
	return len(stale), nil
}

// PruneExcessBackgroundTasks 保留目标作用域内全部活跃任务，对终态任务按 updated_unix_ms DESC
// 超过 maxKeep 的最早记录执行滚动淘汰并返回被删除任务的日志相对路径列表。
func (s *SQLiteStore) PruneExcessBackgroundTasks(ctx context.Context, sessionID, workspaceRoot string, maxKeep int) ([]string, error) {
	if maxKeep <= 0 {
		return nil, nil
	}
	sid := strings.TrimSpace(sessionID)
	ws := strings.TrimSpace(workspaceRoot)
	if sid == "" && ws == "" {
		return nil, nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin prune excess background tasks tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		whereClause string
		args        []any
	)
	if sid != "" {
		whereClause = "session_id = ? AND status NOT IN (?, ?)"
		args = []any{
			sid,
			int32(corev1.TaskStatus_TASK_STATUS_RUNNING),
			int32(corev1.TaskStatus_TASK_STATUS_SCHEDULED),
			maxKeep,
		}
	} else {
		whereClause = "session_id = '' AND workspace_root = ? AND status NOT IN (?, ?)"
		args = []any{
			ws,
			int32(corev1.TaskStatus_TASK_STATUS_RUNNING),
			int32(corev1.TaskStatus_TASK_STATUS_SCHEDULED),
			maxKeep,
		}
	}

	rows, err := tx.QueryContext(ctx,
		`SELECT task_id, log_rel_path FROM session_background_tasks WHERE `+whereClause+` ORDER BY updated_unix_ms DESC, created_unix_ms DESC, task_id ASC LIMIT -1 OFFSET ?`,
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("query excess background tasks: %w", err)
	}
	type victim struct {
		taskID     string
		logRelPath string
	}
	var victims []victim
	for rows.Next() {
		var v victim
		if scanErr := rows.Scan(&v.taskID, &v.logRelPath); scanErr != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan excess background task: %w", scanErr)
		}
		victims = append(victims, v)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate excess background tasks: %w", err)
	}
	_ = rows.Close()

	if len(victims) == 0 {
		return nil, nil
	}

	var deletedPaths []string
	for _, v := range victims {
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_background_tasks WHERE task_id = ?`, v.taskID); err != nil {
			return nil, fmt.Errorf("delete excess background task %q: %w", v.taskID, err)
		}
		if trimmed := strings.TrimSpace(v.logRelPath); trimmed != "" {
			deletedPaths = append(deletedPaths, trimmed)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit prune excess background tasks: %w", err)
	}
	return deletedPaths, nil
}

// ==============================
// 私有列投影、JSON 序列化与扫描辅助
// ==============================

const selectBackgroundTaskColumns = `
SELECT
	task_id, session_id, workspace_root, scope, category, log_format,
	source_engine, external_task_id, tool_call_id, subagent_id,
	status, status_reason, title, command, exit_code, has_exit_code,
	capabilities_json, schedule_json, detected_url,
	log_rel_path, log_size_bytes, is_log_truncated,
	created_unix_ms, updated_unix_ms, finished_unix_ms`

type persistedQuickShellMeta struct {
	WorkingDir           string `json:"working_dir,omitempty"`
	QuickShellSource     int32  `json:"quick_shell_source,omitempty"`
	TranscriptAvailable  bool   `json:"transcript_available,omitempty"`
	TranscriptSizeBytes  uint64 `json:"transcript_size_bytes,omitempty"`
	TranscriptTotalLines uint32 `json:"transcript_total_lines,omitempty"`
	SourceMessageID      string `json:"source_message_id,omitempty"`
	SourceBlockIndex     uint32 `json:"source_block_index,omitempty"`
}

type persistedTaskCapabilities struct {
	CanWriteInput       bool                     `json:"can_write_input"`
	CanResizeViewport   bool                     `json:"can_resize_viewport"`
	CanStopDirectly     bool                     `json:"can_stop_directly"`
	CanRequestAgentStop bool                     `json:"can_request_agent_stop"`
	QuickShell          *persistedQuickShellMeta `json:"quick_shell,omitempty"`
}

type persistedTaskScheduleMeta struct {
	Kind           string `json:"kind,omitempty"`
	Expression     string `json:"expression,omitempty"`
	Timezone       string `json:"timezone,omitempty"`
	PromptSummary  string `json:"prompt_summary,omitempty"`
	Recurring      bool   `json:"recurring,omitempty"`
	Durable        bool   `json:"durable,omitempty"`
	NextFireUnixMs int64  `json:"next_fire_unix_ms,omitempty"`
	FireCount      uint32 `json:"fire_count,omitempty"`
	MaxIterations  uint32 `json:"max_iterations,omitempty"`
	AutomationID   string `json:"automation_id,omitempty"`
}

func extractPersistedQuickShellMeta(rec *corev1.BackgroundTaskSummary) *persistedQuickShellMeta {
	if rec == nil {
		return nil
	}
	m := persistedQuickShellMeta{
		WorkingDir:           strings.TrimSpace(rec.GetWorkingDir()),
		QuickShellSource:     int32(rec.GetQuickShellSource()),
		TranscriptAvailable:  rec.GetTranscriptAvailable(),
		TranscriptSizeBytes:  rec.GetTranscriptSizeBytes(),
		TranscriptTotalLines: rec.GetTranscriptTotalLines(),
		SourceMessageID:      strings.TrimSpace(rec.GetSourceMessageId()),
		SourceBlockIndex:     rec.GetSourceBlockIndex(),
	}
	if m == (persistedQuickShellMeta{}) {
		return nil
	}
	return &m
}

func marshalTaskCapabilitiesWithQuickShell(rec *corev1.BackgroundTaskSummary) (string, error) {
	caps := rec.GetCapabilities()
	qs := extractPersistedQuickShellMeta(rec)
	hasCaps := caps != nil && (caps.CanWriteInput || caps.CanResizeViewport || caps.CanStopDirectly || caps.CanRequestAgentStop)
	if !hasCaps && qs == nil {
		return "{}", nil
	}
	payload := persistedTaskCapabilities{
		QuickShell: qs,
	}
	if caps != nil {
		payload.CanWriteInput = caps.CanWriteInput
		payload.CanResizeViewport = caps.CanResizeViewport
		payload.CanStopDirectly = caps.CanStopDirectly
		payload.CanRequestAgentStop = caps.CanRequestAgentStop
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal task capabilities: %w", err)
	}
	return string(raw), nil
}

func clearCapabilitiesKeepQuickShellMeta(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return "{}"
	}
	var p persistedTaskCapabilities
	if err := json.Unmarshal([]byte(trimmed), &p); err != nil || p.QuickShell == nil {
		return "{}"
	}
	cleared := persistedTaskCapabilities{
		QuickShell: p.QuickShell,
	}
	out, err := json.Marshal(cleared)
	if err != nil {
		return "{}"
	}
	return string(out)
}

func unmarshalTaskCapabilitiesWithQuickShell(raw string, dst *corev1.BackgroundTaskSummary) (*corev1.TaskCapabilities, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return &corev1.TaskCapabilities{}, nil
	}
	var p persistedTaskCapabilities
	if err := json.Unmarshal([]byte(trimmed), &p); err != nil {
		return nil, fmt.Errorf("unmarshal task capabilities_json: %w", err)
	}
	if dst != nil && p.QuickShell != nil {
		dst.WorkingDir = p.QuickShell.WorkingDir
		dst.QuickShellSource = corev1.QuickShellSource(p.QuickShell.QuickShellSource)
		dst.TranscriptAvailable = p.QuickShell.TranscriptAvailable
		dst.TranscriptSizeBytes = p.QuickShell.TranscriptSizeBytes
		dst.TranscriptTotalLines = p.QuickShell.TranscriptTotalLines
		dst.SourceMessageId = p.QuickShell.SourceMessageID
		dst.SourceBlockIndex = p.QuickShell.SourceBlockIndex
	}
	return &corev1.TaskCapabilities{
		CanWriteInput:       p.CanWriteInput,
		CanResizeViewport:   p.CanResizeViewport,
		CanStopDirectly:     p.CanStopDirectly,
		CanRequestAgentStop: p.CanRequestAgentStop,
	}, nil
}

func marshalTaskScheduleMeta(meta *corev1.TaskScheduleMeta) (string, error) {
	if meta == nil {
		return "{}", nil
	}
	p := persistedTaskScheduleMeta{
		Kind:           meta.Kind,
		Expression:     meta.Expression,
		Timezone:       meta.Timezone,
		PromptSummary:  meta.PromptSummary,
		Recurring:      meta.Recurring,
		Durable:        meta.Durable,
		NextFireUnixMs: meta.NextFireUnixMs,
		FireCount:      meta.FireCount,
		MaxIterations:  meta.MaxIterations,
		AutomationID:   meta.AutomationId,
	}
	if p == (persistedTaskScheduleMeta{}) {
		return "{}", nil
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("marshal task schedule_meta: %w", err)
	}
	return string(raw), nil
}

func unmarshalTaskScheduleMeta(raw string) (*corev1.TaskScheduleMeta, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return nil, nil
	}
	var p persistedTaskScheduleMeta
	if err := json.Unmarshal([]byte(trimmed), &p); err != nil {
		return nil, fmt.Errorf("unmarshal task schedule_json: %w", err)
	}
	if p == (persistedTaskScheduleMeta{}) {
		return nil, nil
	}
	return &corev1.TaskScheduleMeta{
		Kind:           p.Kind,
		Expression:     p.Expression,
		Timezone:       p.Timezone,
		PromptSummary:  p.PromptSummary,
		Recurring:      p.Recurring,
		Durable:        p.Durable,
		NextFireUnixMs: p.NextFireUnixMs,
		FireCount:      p.FireCount,
		MaxIterations:  p.MaxIterations,
		AutomationId:   p.AutomationID,
	}, nil
}

func scanBackgroundTask(scanner rowScanner) (*corev1.BackgroundTaskSummary, string, error) {
	var (
		rec             corev1.BackgroundTaskSummary
		scopeInt        int32
		categoryInt     int32
		logFormatInt    int32
		statusInt       int32
		hasExitCodeInt  int
		capsJSON        string
		schedJSON       string
		logRelPath      string
		logSizeBytes    int64
		isLogTruncInt   int
	)
	if err := scanner.Scan(
		&rec.TaskId,
		&rec.SessionId,
		&rec.WorkspaceRoot,
		&scopeInt,
		&categoryInt,
		&logFormatInt,
		&rec.SourceEngine,
		&rec.ExternalTaskId,
		&rec.ToolCallId,
		&rec.SubagentId,
		&statusInt,
		&rec.StatusReason,
		&rec.Title,
		&rec.Command,
		&rec.ExitCode,
		&hasExitCodeInt,
		&capsJSON,
		&schedJSON,
		&rec.DetectedLocalUrl,
		&logRelPath,
		&logSizeBytes,
		&isLogTruncInt,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
		&rec.FinishedUnixMs,
	); err != nil {
		return nil, "", err
	}

	rec.Scope = corev1.TaskScope(scopeInt)
	rec.Category = corev1.TaskCategory(categoryInt)
	rec.LogFormat = corev1.TaskLogFormat(logFormatInt)
	rec.Status = corev1.TaskStatus(statusInt)
	rec.HasExitCode = hasExitCodeInt != 0
	if logSizeBytes > 0 {
		rec.LogSizeBytes = uint64(logSizeBytes)
	}
	rec.LogTruncated = isLogTruncInt != 0

	caps, err := unmarshalTaskCapabilitiesWithQuickShell(capsJSON, &rec)
	if err != nil {
		return nil, "", err
	}
	rec.Capabilities = caps

	schedMeta, err := unmarshalTaskScheduleMeta(schedJSON)
	if err != nil {
		return nil, "", err
	}
	rec.ScheduleMeta = schedMeta

	return &rec, logRelPath, nil
}
