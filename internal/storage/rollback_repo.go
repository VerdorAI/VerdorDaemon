package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出对话回退检查点、软归档事务与外部销毁发件箱仓储方法（design/0040）
// ==============================

var (
	_ contracts.ActiveTurnCounter          = (*SQLiteStore)(nil)
	_ contracts.ActiveUserTurnHeaderLister = (*SQLiteStore)(nil)
)

// SaveTurnCheckpoint 幂等写入或更新单条回合前检查点锚点。
// 当 SessionID 或 TurnID 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) SaveTurnCheckpoint(ctx context.Context, anchor contracts.TurnRollbackAnchor) error {
	if strings.TrimSpace(anchor.SessionID) == "" || strings.TrimSpace(anchor.TurnID) == "" {
		return fmt.Errorf("%w: session_id and turn_id are required", contracts.ErrInvalidArgument)
	}
	status := strings.TrimSpace(anchor.Status)
	if status == "" {
		status = contracts.TurnCheckpointStatusActive
	}
	wsJSON := strings.TrimSpace(anchor.WorkspaceSnapshotJSON)
	if wsJSON == "" {
		wsJSON = "{}"
	}
	created := anchor.CreatedUnixMs
	if created == 0 {
		created = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO session_turn_checkpoints (
	session_id, turn_id, turn_seq, external_entry_id, pre_turn_external_id,
	pre_turn_external_path, workspace_snapshot_json, status, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(session_id, turn_id) DO UPDATE SET
	turn_seq = excluded.turn_seq,
	external_entry_id = excluded.external_entry_id,
	pre_turn_external_id = excluded.pre_turn_external_id,
	pre_turn_external_path = excluded.pre_turn_external_path,
	workspace_snapshot_json = excluded.workspace_snapshot_json,
	status = excluded.status`,
		anchor.SessionID, anchor.TurnID, int64(anchor.TurnSeq),
		anchor.ExternalEntryID, anchor.PreTurnExternalID, anchor.PreTurnExternalPath,
		wsJSON, status, created,
	)
	if err != nil {
		return fmt.Errorf("save turn checkpoint (%s/%s): %w", anchor.SessionID, anchor.TurnID, err)
	}
	return nil
}

// ListTurnCheckpoints 按 turn_seq 升序返回指定会话的回合检查点列表；status 非空时仅筛选对应状态。
func (s *SQLiteStore) ListTurnCheckpoints(ctx context.Context, sessionID, status string) ([]contracts.TurnRollbackAnchor, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	query := `
SELECT session_id, turn_id, turn_seq, external_entry_id, pre_turn_external_id,
       pre_turn_external_path, workspace_snapshot_json, status, created_unix_ms
FROM session_turn_checkpoints
WHERE session_id = ?`
	args := []any{sessionID}
	if st := strings.TrimSpace(status); st != "" {
		query += ` AND status = ?`
		args = append(args, st)
	}
	query += ` ORDER BY turn_seq ASC, created_unix_ms ASC`

	rows, err := s.readPool().QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list turn checkpoints: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.TurnRollbackAnchor
	for rows.Next() {
		var (
			item    contracts.TurnRollbackAnchor
			turnSeq int64
		)
		if err := rows.Scan(
			&item.SessionID, &item.TurnID, &turnSeq, &item.ExternalEntryID,
			&item.PreTurnExternalID, &item.PreTurnExternalPath, &item.WorkspaceSnapshotJSON,
			&item.Status, &item.CreatedUnixMs,
		); err != nil {
			return nil, fmt.Errorf("scan turn checkpoint: %w", err)
		}
		if turnSeq > 0 {
			item.TurnSeq = uint64(turnSeq)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// CountActiveTurns 以 O(1) SQL 聚合返回当前会话活跃主线（superseded_by_seq = 0）的去重回合数，
// 避免回合前打点时全表反序列化历史 Protobuf 消息块（BUG 0197）。
func (s *SQLiteStore) CountActiveTurns(ctx context.Context, sessionID string) (int, error) {
	if strings.TrimSpace(sessionID) == "" {
		return 0, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	var count int
	if err := s.readPool().QueryRowContext(ctx, `
SELECT COUNT(DISTINCT turn_id)
FROM messages
WHERE session_id = ? AND superseded_by_seq = 0 AND TRIM(turn_id) <> ''`, sessionID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active turns: %w", err)
	}
	return count, nil
}

// ListActiveUserTurnHeaders 仅经覆盖索引读取活跃主线上每个用户轮次的 (turn_id, first_seq) 元数据，
// 跳过数 MB 级 blocks_proto BLOB 读取与反序列化，并按 first_seq、MIN(created_unix_ms)、turn_id 升序保证与
// groupActiveUserTurns 100% 确定性一致（BUG 0199）。
func (s *SQLiteStore) ListActiveUserTurnHeaders(ctx context.Context, sessionID string) ([]contracts.ActiveUserTurnHeader, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	rows, err := s.readPool().QueryContext(ctx, `
SELECT turn_id, MIN(seq) AS first_seq
FROM messages
WHERE session_id = ? AND superseded_by_seq = 0 AND TRIM(turn_id) <> ''
GROUP BY turn_id
ORDER BY first_seq ASC, MIN(created_unix_ms) ASC, turn_id ASC`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("list active user turn headers: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.ActiveUserTurnHeader
	for rows.Next() {
		var (
			turnID   string
			firstSeq int64
		)
		if err := rows.Scan(&turnID, &firstSeq); err != nil {
			return nil, err
		}
		if strings.TrimSpace(turnID) == "" {
			continue
		}
		var seq uint64
		if firstSeq > 0 {
			seq = uint64(firstSeq)
		}
		out = append(out, contracts.ActiveUserTurnHeader{
			TurnID:   turnID,
			FirstSeq: seq,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListAllActiveMessages 按 seq 升序返回指定会话当前活跃主线（superseded_by_seq = 0）的全部消息。
func (s *SQLiteStore) ListAllActiveMessages(ctx context.Context, sessionID string) ([]*contracts.StoredMessage, error) {
	if strings.TrimSpace(sessionID) == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin list active messages read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
SELECT message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms
FROM messages
WHERE session_id = ? AND superseded_by_seq = 0
ORDER BY seq ASC, created_unix_ms ASC`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("list active messages: %w", err)
	}

	var out []*contracts.StoredMessage
	for rows.Next() {
		m, _, err := scanStoredMessageWithSize(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	if err := hydrateMessagesTurnSegments(ctx, tx, sessionID, out); err != nil {
		return nil, err
	}
	return out, nil
}

// ListSupersededMessages 按 seq 升序返回由指定 rollbackEventSeq 软归档的全部消息。
func (s *SQLiteStore) ListSupersededMessages(ctx context.Context, sessionID string, rollbackEventSeq uint64) ([]*contracts.StoredMessage, error) {
	if strings.TrimSpace(sessionID) == "" || rollbackEventSeq == 0 {
		return nil, fmt.Errorf("%w: session_id and rollback_event_seq are required", contracts.ErrInvalidArgument)
	}
	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin list superseded messages read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
SELECT message_id, session_id, turn_id, role, blocks_proto, seq, created_unix_ms
FROM messages
WHERE session_id = ? AND superseded_by_seq = ?
ORDER BY seq ASC, created_unix_ms ASC`, sessionID, int64(rollbackEventSeq))
	if err != nil {
		return nil, fmt.Errorf("list superseded messages: %w", err)
	}

	var out []*contracts.StoredMessage
	for rows.Next() {
		m, _, err := scanStoredMessageWithSize(rows)
		if err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	if err := hydrateMessagesTurnSegments(ctx, tx, sessionID, out); err != nil {
		return nil, err
	}
	return out, nil
}

// CommitRollbackTx 在单个 SQLite 写事务内原子完成：
// 递增 sessions.latest_seq、软归档被回退轮次消息（superseded_by_seq = nextSeq）、
// 挂起对应回合检查点、写入追加式 SessionRolledBackEvent、同步更新 sessions 与 redoStack，
// 并按需向 pending_external_purges 发件箱入队废弃外部句柄。
func (s *SQLiteStore) CommitRollbackTx(ctx context.Context, params contracts.CommitRollbackParams) (uint64, error) {
	if strings.TrimSpace(params.SessionID) == "" || (!params.FilesOnly && len(params.RolledBackTurnIDs) == 0) {
		return 0, fmt.Errorf("%w: session_id and rolled_back_turn_ids are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin commit rollback tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var latestSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT latest_seq FROM sessions WHERE session_id = ?`, params.SessionID).Scan(&latestSeq); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: session %q", contracts.ErrNotFound, params.SessionID)
		}
		return 0, fmt.Errorf("query session latest_seq: %w", err)
	}

	nextSeq := uint64(latestSeq) + 1
	now := params.TimestampUnixMs
	if now == 0 {
		now = time.Now().UnixMilli()
	}

	if len(params.RolledBackTurnIDs) > 0 {
		// 1. 软归档受影响回合的所有活跃消息（严禁物理删除历史事件与消息）。
		placeholders := make([]string, len(params.RolledBackTurnIDs))
		msgArgs := make([]any, 0, len(params.RolledBackTurnIDs)+2)
		msgArgs = append(msgArgs, int64(nextSeq), params.SessionID)
		for i, tid := range params.RolledBackTurnIDs {
			placeholders[i] = "?"
			msgArgs = append(msgArgs, tid)
		}
		inClause := strings.Join(placeholders, ", ")
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf(`UPDATE messages SET superseded_by_seq = ? WHERE session_id = ? AND superseded_by_seq = 0 AND turn_id IN (%s)`, inClause),
			msgArgs...,
		); err != nil {
			return 0, fmt.Errorf("supersede rolled back messages: %w", err)
		}

		// 2. 将被回退回合对应的 active 检查点置为 superseded（保留至 /redo 恢复或被新回合覆盖清理）。
		cpArgs := make([]any, 0, len(params.RolledBackTurnIDs)+2)
		cpArgs = append(cpArgs, contracts.TurnCheckpointStatusSuperseded, params.SessionID)
		for _, tid := range params.RolledBackTurnIDs {
			cpArgs = append(cpArgs, tid)
		}
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf(`UPDATE session_turn_checkpoints SET status = ? WHERE session_id = ? AND status = 'active' AND turn_id IN (%s)`, inClause),
			cpArgs...,
		); err != nil {
			return 0, fmt.Errorf("supersede turn checkpoints: %w", err)
		}

		// 2b. 同步软归档首轮位于被回退轮次集合内的永久切换标记（design/0050）。
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf(`UPDATE session_continuation_markers SET superseded_by_seq = ? WHERE session_id = ? AND superseded_by_seq = 0 AND first_turn_id IN (%s)`, inClause),
			msgArgs...,
		); err != nil {
			return 0, fmt.Errorf("supersede continuation markers: %w", err)
		}
	}

	// 2c. 非 FILES_ONLY 模式下同事务按活跃主线重建 session_plans（design/0075）。
	if !params.FilesOnly {
		if err := RebuildActiveSessionPlansTx(ctx, tx, params.SessionID, nextSeq); err != nil {
			return 0, err
		}
	}

	// 3. 写入追加式 SessionRolledBackEvent（单调递增 seq）。
	if params.Event != nil {
		if err := insertEventInTx(ctx, tx, params.SessionID, nextSeq, now, params.Event); err != nil {
			return 0, err
		}
	}

	// 4. 更新会话主表元数据（latest_seq、undo_count、redo_count、redo_stack_json、可选 external_session_id）。
	redoJSON := strings.TrimSpace(params.RedoStackJSON)
	if redoJSON == "" {
		redoJSON = "[]"
	}
	setClauses := []string{
		"latest_seq = ?",
		"undo_count = ?",
		"redo_count = ?",
		"redo_stack_json = ?",
		"updated_unix_ms = ?",
	}
	args := []any{int64(nextSeq), int64(params.NewUndoCount), int64(params.NewRedoCount), redoJSON, now}
	if params.NewExternalSessionID != nil {
		if err := updateActiveSegmentHandleTx(ctx, tx, params.SessionID, params.ExpectedSegmentID, *params.NewExternalSessionID, ""); err != nil {
			return 0, err
		}
		setClauses = append(setClauses, "external_session_id = ?")
		args = append(args, *params.NewExternalSessionID)
	}
	args = append(args, params.SessionID)
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE sessions SET %s WHERE session_id = ?`, strings.Join(setClauses, ", ")), args...); err != nil {
		return 0, fmt.Errorf("update session after rollback: %w", err)
	}

	// 5. 同事务入队临时废弃句柄的持久化销毁发件箱。
	if err := insertExternalPurgesInTx(ctx, tx, params.Purges, now); err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit rollback tx: %w", err)
	}
	return nextSeq, nil
}

// CommitRedoTx 在单个 SQLite 写事务内原子完成：
// 恢复由 params.RollbackEventSeq 软归档的消息回主线、复原对应回合检查点、
// 写入追加式 SessionRedoneEvent、同步更新 sessions 与 redoStack，并入队废弃临时副本销毁任务。
func (s *SQLiteStore) CommitRedoTx(ctx context.Context, params contracts.CommitRedoParams) (uint64, error) {
	if strings.TrimSpace(params.SessionID) == "" || params.RollbackEventSeq == 0 {
		return 0, fmt.Errorf("%w: session_id and rollback_event_seq are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin commit redo tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var latestSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT latest_seq FROM sessions WHERE session_id = ?`, params.SessionID).Scan(&latestSeq); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: session %q", contracts.ErrNotFound, params.SessionID)
		}
		return 0, fmt.Errorf("query session latest_seq: %w", err)
	}

	nextSeq := uint64(latestSeq) + 1
	now := params.TimestampUnixMs
	if now == 0 {
		now = time.Now().UnixMilli()
	}

	// 1. 恢复对应回退步软归档的消息与永久切换标记至活跃主线。
	if _, err := tx.ExecContext(ctx, `
UPDATE messages SET superseded_by_seq = 0
WHERE session_id = ? AND superseded_by_seq = ?`,
		params.SessionID, int64(params.RollbackEventSeq),
	); err != nil {
		return 0, fmt.Errorf("restore superseded messages: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE session_continuation_markers SET superseded_by_seq = 0
WHERE session_id = ? AND superseded_by_seq = ?`,
		params.SessionID, int64(params.RollbackEventSeq),
	); err != nil {
		return 0, fmt.Errorf("restore superseded continuation markers: %w", err)
	}

	// 2. 复原对应回合检查点状态为 active。
	if len(params.RestoredTurnIDs) > 0 {
		placeholders := make([]string, len(params.RestoredTurnIDs))
		cpArgs := make([]any, 0, len(params.RestoredTurnIDs)+2)
		cpArgs = append(cpArgs, contracts.TurnCheckpointStatusActive, params.SessionID)
		for i, tid := range params.RestoredTurnIDs {
			placeholders[i] = "?"
			cpArgs = append(cpArgs, tid)
		}
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf(`UPDATE session_turn_checkpoints SET status = ? WHERE session_id = ? AND status = 'superseded' AND turn_id IN (%s)`, strings.Join(placeholders, ", ")),
			cpArgs...,
		); err != nil {
			return 0, fmt.Errorf("restore turn checkpoints: %w", err)
		}
	}

	// 2b. 非 FILES_ONLY 模式下同事务按活跃主线重建 session_plans（design/0075）。
	redoFilesOnly := params.Event != nil &&
		params.Event.Frame != nil &&
		params.Event.Frame.GetSessionRedone().GetMode() == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY
	if !redoFilesOnly {
		if err := RebuildActiveSessionPlansTx(ctx, tx, params.SessionID, nextSeq); err != nil {
			return 0, err
		}
	}

	// 3. 写入追加式 SessionRedoneEvent。
	if params.Event != nil {
		if err := insertEventInTx(ctx, tx, params.SessionID, nextSeq, now, params.Event); err != nil {
			return 0, err
		}
	}

	// 4. 更新会话主表元数据。
	redoJSON := strings.TrimSpace(params.RedoStackJSON)
	if redoJSON == "" {
		redoJSON = "[]"
	}
	setClauses := []string{
		"latest_seq = ?",
		"undo_count = ?",
		"redo_count = ?",
		"redo_stack_json = ?",
		"updated_unix_ms = ?",
	}
	args := []any{int64(nextSeq), int64(params.NewUndoCount), int64(params.NewRedoCount), redoJSON, now}
	if params.NewExternalSessionID != nil {
		if err := updateActiveSegmentHandleTx(ctx, tx, params.SessionID, params.ExpectedSegmentID, *params.NewExternalSessionID, ""); err != nil {
			return 0, err
		}
		setClauses = append(setClauses, "external_session_id = ?")
		args = append(args, *params.NewExternalSessionID)
	}
	args = append(args, params.SessionID)
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE sessions SET %s WHERE session_id = ?`, strings.Join(setClauses, ", ")), args...); err != nil {
		return 0, fmt.Errorf("update session after redo: %w", err)
	}

	// 5. 同事务入队临时废弃工作副本销毁发件箱。
	if err := insertExternalPurgesInTx(ctx, tx, params.Purges, now); err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit redo tx: %w", err)
	}
	return nextSeq, nil
}

// MarkTurnCheckpointsPurgedTx 在单个写事务内将指定回合检查点标记为 purged、
// 按需清空 sessions.redo_count / redo_stack_json，并原子写入外部销毁发件箱任务。
func (s *SQLiteStore) MarkTurnCheckpointsPurgedTx(
	ctx context.Context,
	sessionID string,
	turnIDs []string,
	clearRedoStack bool,
	purges []contracts.PendingExternalPurge,
) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin mark checkpoints purged tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UnixMilli()

	if len(turnIDs) > 0 {
		placeholders := make([]string, len(turnIDs))
		args := make([]any, 0, len(turnIDs)+2)
		args = append(args, contracts.TurnCheckpointStatusPurged, sessionID)
		for i, tid := range turnIDs {
			placeholders[i] = "?"
			args = append(args, tid)
		}
		if _, err := tx.ExecContext(ctx,
			fmt.Sprintf(`UPDATE session_turn_checkpoints SET status = ? WHERE session_id = ? AND turn_id IN (%s)`, strings.Join(placeholders, ", ")),
			args...,
		); err != nil {
			return fmt.Errorf("mark checkpoints purged: %w", err)
		}
	}

	if clearRedoStack {
		if _, err := tx.ExecContext(ctx,
			`UPDATE sessions SET redo_count = 0, redo_stack_json = '[]', updated_unix_ms = ? WHERE session_id = ?`,
			now, sessionID,
		); err != nil {
			return fmt.Errorf("clear session redo stack: %w", err)
		}
	}

	if err := insertExternalPurgesInTx(ctx, tx, purges, now); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit mark checkpoints purged tx: %w", err)
	}
	return nil
}

// ClearTurnCheckpointsExternalOnlyTx 仅清空指定回合检查点的外部对话预分叉句柄并原子入队销毁发件箱，
// 保留其轻量工作区 Git 快照（workspace_snapshot_json），用于双轨配额解耦裁剪（BUG 0197）；
// 若检查点本无有效工作区快照，则同步将 status 置为 purged。
func (s *SQLiteStore) ClearTurnCheckpointsExternalOnlyTx(
	ctx context.Context,
	sessionID string,
	turnIDs []string,
	purges []contracts.PendingExternalPurge,
) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if len(turnIDs) == 0 && len(purges) == 0 {
		return nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin clear checkpoints external only tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UnixMilli()
	for _, tid := range turnIDs {
		trimmed := strings.TrimSpace(tid)
		if trimmed == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `
UPDATE session_turn_checkpoints
SET pre_turn_external_id = '',
    pre_turn_external_path = '',
    status = CASE
      WHEN TRIM(workspace_snapshot_json) IN ('', '{}', 'null') THEN ?
      ELSE status
    END
WHERE session_id = ? AND turn_id = ?`,
			contracts.TurnCheckpointStatusPurged, sessionID, trimmed,
		); err != nil {
			return fmt.Errorf("clear checkpoint external handle (%s/%s): %w", sessionID, trimmed, err)
		}
	}

	if err := insertExternalPurgesInTx(ctx, tx, purges, now); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit clear checkpoints external only tx: %w", err)
	}
	return nil
}

// EnqueueExternalPurges 在单个写事务内幂等批量写入外部 Harness 存储销毁发件箱任务。
func (s *SQLiteStore) EnqueueExternalPurges(ctx context.Context, purges []contracts.PendingExternalPurge) error {
	if len(purges) == 0 {
		return nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin enqueue external purges tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := insertExternalPurgesInTx(ctx, tx, purges, time.Now().UnixMilli()); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit enqueue external purges tx: %w", err)
	}
	return nil
}

// ListDueExternalPurges 按 next_retry_unix_ms 升序查询到期可执行的外部销毁发件箱任务。
func (s *SQLiteStore) ListDueExternalPurges(ctx context.Context, nowUnixMs int64, limit int) ([]contracts.PendingExternalPurge, error) {
	if nowUnixMs == 0 {
		nowUnixMs = time.Now().UnixMilli()
	}
	if limit <= 0 {
		limit = 32
	}
	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT purge_id, origin_session_id, harness_kind, provider_id, namespace_key, dedup_key,
       external_session_id, external_session_path, launch_profile_json, attempt_count,
       next_retry_unix_ms, last_error, created_unix_ms
FROM pending_external_purges
WHERE next_retry_unix_ms <= ?
ORDER BY next_retry_unix_ms ASC, created_unix_ms ASC
LIMIT ?`, nowUnixMs, limit)
	if err != nil {
		return nil, fmt.Errorf("list due external purges: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.PendingExternalPurge
	for rows.Next() {
		var (
			item        contracts.PendingExternalPurge
			harnessKind int32
		)
		if err := rows.Scan(
			&item.PurgeID, &item.OriginSessionID, &harnessKind, &item.ProviderID,
			&item.NamespaceKey, &item.DedupKey,
			&item.ExternalSessionID, &item.ExternalSessionPath, &item.LaunchProfileJSON,
			&item.AttemptCount, &item.NextRetryUnixMs, &item.LastError, &item.CreatedUnixMs,
		); err != nil {
			return nil, fmt.Errorf("scan external purge: %w", err)
		}
		item.HarnessKind = corev1.HarnessKind(harnessKind)
		item.ProviderID = contracts.ResolveEffectiveProviderID(item.ProviderID, item.HarnessKind)
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// CompleteExternalPurge 删除已成功执行或目标已不存在的发件箱销毁记录。
func (s *SQLiteStore) CompleteExternalPurge(ctx context.Context, purgeID string) error {
	if strings.TrimSpace(purgeID) == "" {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `DELETE FROM pending_external_purges WHERE purge_id = ?`, purgeID); err != nil {
		return fmt.Errorf("complete external purge %q: %w", purgeID, err)
	}
	return nil
}

// RescheduleExternalPurge 更新单条销毁失败任务的尝试次数、下次退避时间与错误摘要。
func (s *SQLiteStore) RescheduleExternalPurge(ctx context.Context, purgeID string, attemptCount int, nextRetryUnixMs int64, lastError string) error {
	if strings.TrimSpace(purgeID) == "" {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `
UPDATE pending_external_purges
SET attempt_count = ?, next_retry_unix_ms = ?, last_error = ?
WHERE purge_id = ?`,
		attemptCount, nextRetryUnixMs, lastError, purgeID,
	); err != nil {
		return fmt.Errorf("reschedule external purge %q: %w", purgeID, err)
	}
	return nil
}

// ==============================
// 私有事务写入助手
// ==============================

func insertEventInTx(ctx context.Context, tx *sql.Tx, sessionID string, nextSeq uint64, now int64, event *contracts.StoredEvent) error {
	ts := event.TimestampUnixMs
	if ts == 0 {
		ts = now
		event.TimestampUnixMs = ts
	}
	event.SessionID = sessionID
	event.Seq = nextSeq

	var (
		frameBytes []byte
		err        error
	)
	if event.Frame != nil {
		event.Frame.SessionId = sessionID
		event.Frame.Seq = nextSeq
		if event.Frame.TimestampUnixMs == 0 {
			event.Frame.TimestampUnixMs = ts
		}
		if event.Frame.TurnId == "" && event.TurnID != "" {
			event.Frame.TurnId = event.TurnID
		}
		if event.TurnID == "" && event.Frame.TurnId != "" {
			event.TurnID = event.Frame.TurnId
		}
		frameBytes, err = proto.Marshal(event.Frame)
		if err != nil {
			return fmt.Errorf("marshal session server frame: %w", err)
		}
		event.PayloadBytes = frameBytes
	} else {
		frameBytes = event.PayloadBytes
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO events (session_id, seq, turn_id, event_type, timestamp_unix_ms, frame_proto)
VALUES (?, ?, ?, ?, ?, ?)`,
		sessionID, int64(nextSeq), event.TurnID, event.EventType, ts, frameBytes,
	); err != nil {
		return fmt.Errorf("insert event seq=%d: %w", nextSeq, err)
	}
	return nil
}

func insertExternalPurgesInTx(ctx context.Context, tx *sql.Tx, purges []contracts.PendingExternalPurge, now int64) error {
	for _, p := range purges {
		if strings.TrimSpace(p.PurgeID) == "" {
			continue
		}
		if strings.TrimSpace(p.ExternalSessionID) == "" && strings.TrimSpace(p.ExternalSessionPath) == "" {
			continue
		}
		profileJSON := strings.TrimSpace(p.LaunchProfileJSON)
		if profileJSON == "" {
			profileJSON = "{}"
		}
		created := p.CreatedUnixMs
		if created == 0 {
			created = now
		}
		providerID := contracts.ResolveEffectiveProviderID(p.ProviderID, p.HarnessKind)
		namespaceKey := strings.TrimSpace(p.NamespaceKey)
		dedupKey := computePurgeDedupKey(namespaceKey, p.DedupKey, p.ExternalSessionID, p.ExternalSessionPath)
		if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO pending_external_purges (
	purge_id, origin_session_id, harness_kind, provider_id, namespace_key, dedup_key,
	external_session_id, external_session_path, launch_profile_json, attempt_count,
	next_retry_unix_ms, last_error, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			p.PurgeID, p.OriginSessionID, int32(p.HarnessKind), providerID, namespaceKey, dedupKey,
			p.ExternalSessionID, p.ExternalSessionPath, profileJSON,
			p.AttemptCount, p.NextRetryUnixMs, p.LastError, created,
		); err != nil {
			return fmt.Errorf("insert pending external purge %q: %w", p.PurgeID, err)
		}
	}
	return nil
}
