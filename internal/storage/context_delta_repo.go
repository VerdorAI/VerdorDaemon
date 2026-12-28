package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/google/uuid"
)

// ==============================
// 导出上下文变更队列仓储方法
// ==============================

// RecordContextDelta 向会话的未消费上下文变更队列写入一条变更，并在单事务内执行同轮反向抵消与同向去重：
//   - 若未消费队列中存在同 (session_id, category, target_key) 且操作方向相反（add <-> remove）的记录，
//     则直接删除抵消，不插入新行；
//   - 若存在同向记录，则原地刷新 display_label 与 created_unix_ms，避免重复播报；
//   - 否则插入一条新的未消费记录（consumed_turn_id IS NULL）。
func (s *SQLiteStore) RecordContextDelta(ctx context.Context, rec *contracts.ContextDeltaRecord) error {
	if rec == nil {
		return fmt.Errorf("%w: context delta record is required", contracts.ErrInvalidArgument)
	}
	sid := strings.TrimSpace(rec.SessionID)
	if sid == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	category, err := contracts.ValidateContextDeltaCategory(rec.Category)
	if err != nil {
		return err
	}
	op, err := contracts.ValidateContextDeltaOp(rec.Op)
	if err != nil {
		return err
	}
	targetKey := strings.TrimSpace(rec.TargetKey)
	if targetKey == "" {
		return fmt.Errorf("%w: target_key is required", contracts.ErrInvalidArgument)
	}
	displayLabel := strings.TrimSpace(rec.DisplayLabel)
	if displayLabel == "" {
		displayLabel = targetKey
	}

	now := rec.CreatedUnixMs
	if now <= 0 {
		now = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin record context delta tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ensureSessionExistsTx(ctx, tx, sid); err != nil {
		return err
	}

	// 查询同会话同 (category, target_key) 的所有未消费记录。
	rows, err := tx.QueryContext(ctx, `
SELECT delta_id, op
FROM session_context_deltas
WHERE session_id = ? AND category = ? AND target_key = ? AND consumed_turn_id IS NULL
ORDER BY created_unix_ms ASC, rowid ASC`,
		sid, category, targetKey,
	)
	if err != nil {
		return fmt.Errorf("query pending context deltas for compaction: %w", err)
	}
	type existingDelta struct {
		deltaID string
		op      string
	}
	var existing []existingDelta
	for rows.Next() {
		var item existingDelta
		if scanErr := rows.Scan(&item.deltaID, &item.op); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		existing = append(existing, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	var oppositeIDs []string
	var sameOpID string
	for _, item := range existing {
		if item.op != op {
			oppositeIDs = append(oppositeIDs, item.deltaID)
		} else if sameOpID == "" {
			sameOpID = item.deltaID
		}
	}

	// 同轮反向抵消：存在反向未消费记录时直接删除抵消，不产生净变更。
	if len(oppositeIDs) > 0 {
		for _, id := range oppositeIDs {
			if _, err := tx.ExecContext(ctx, `DELETE FROM session_context_deltas WHERE delta_id = ?`, id); err != nil {
				return fmt.Errorf("cancel opposite context delta %q: %w", id, err)
			}
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit compacted context delta tx: %w", err)
		}
		return nil
	}

	// 同向去重：原地刷新展示名与时间戳。
	if sameOpID != "" {
		if _, err := tx.ExecContext(ctx, `
UPDATE session_context_deltas
SET display_label = ?, created_unix_ms = ?
WHERE delta_id = ?`,
			displayLabel, now, sameOpID,
		); err != nil {
			return fmt.Errorf("dedupe context delta %q: %w", sameOpID, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit deduped context delta tx: %w", err)
		}
		return nil
	}

	deltaID := strings.TrimSpace(rec.DeltaID)
	if deltaID == "" {
		deltaID = "cd_" + uuid.NewString()
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO session_context_deltas (
	delta_id, session_id, category, op, target_key, display_label, created_unix_ms, consumed_turn_id
) VALUES (?, ?, ?, ?, ?, ?, ?, NULL)`,
		deltaID, sid, category, op, targetKey, displayLabel, now,
	); err != nil {
		return fmt.Errorf("insert context delta %q: %w", deltaID, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit record context delta tx: %w", err)
	}
	return nil
}

// ListPendingContextDeltas 按创建时间升序返回指定会话尚未被任何回合消费的上下文变更列表。
func (s *SQLiteStore) ListPendingContextDeltas(ctx context.Context, sessionID string) ([]*contracts.ContextDeltaRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT delta_id, session_id, category, op, target_key, display_label, created_unix_ms, consumed_turn_id
FROM session_context_deltas
WHERE session_id = ? AND consumed_turn_id IS NULL
ORDER BY created_unix_ms ASC, rowid ASC`, sid)
	if err != nil {
		return nil, fmt.Errorf("list pending context deltas %q: %w", sid, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ContextDeltaRecord
	for rows.Next() {
		rec, scanErr := scanContextDelta(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pending context deltas %q: %w", sid, err)
	}
	return out, nil
}

// ConsumeContextDeltas 将指定会话全部未消费的上下文变更原子标记为由 turnID 消费。
func (s *SQLiteStore) ConsumeContextDeltas(ctx context.Context, sessionID, turnID string) error {
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)
	if sid == "" || tid == "" {
		return fmt.Errorf("%w: session_id and turn_id are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `
UPDATE session_context_deltas
SET consumed_turn_id = ?
WHERE session_id = ? AND consumed_turn_id IS NULL`,
		tid, sid,
	); err != nil {
		return fmt.Errorf("consume context deltas %q for turn %q: %w", sid, tid, err)
	}
	return nil
}

// ConsumeContextDeltasByIDs 仅将指定会话中精确匹配 deltaIDs 的未消费上下文变更标记为由 turnID 消费，
// 防止在异步热交接窗口内新产生的上下文增量被误吞。
func (s *SQLiteStore) ConsumeContextDeltasByIDs(ctx context.Context, sessionID, turnID string, deltaIDs []string) error {
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)
	if sid == "" || tid == "" {
		return fmt.Errorf("%w: session_id and turn_id are required", contracts.ErrInvalidArgument)
	}
	cleanIDs := normalizeNonEmptyIDs(deltaIDs)
	if len(cleanIDs) == 0 {
		return nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin consume context deltas by ids tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := consumeContextDeltasByIDsTx(ctx, tx, sid, tid, cleanIDs); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit consume context deltas by ids tx: %w", err)
	}
	return nil
}

func normalizeNonEmptyIDs(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

func consumeContextDeltasByIDsTx(ctx context.Context, tx *sql.Tx, sessionID, turnID string, deltaIDs []string) error {
	cleanIDs := normalizeNonEmptyIDs(deltaIDs)
	if len(cleanIDs) == 0 {
		return nil
	}
	placeholders := make([]string, len(cleanIDs))
	args := make([]any, 0, 2+len(cleanIDs))
	args = append(args, turnID, sessionID)
	for i, id := range cleanIDs {
		placeholders[i] = "?"
		args = append(args, id)
	}
	query := fmt.Sprintf(`
UPDATE session_context_deltas
SET consumed_turn_id = ?
WHERE session_id = ? AND consumed_turn_id IS NULL AND delta_id IN (%s)`, strings.Join(placeholders, ","))
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("consume context deltas by ids %q for turn %q: %w", sessionID, turnID, err)
	}
	return nil
}

// CountPendingContextDeltas 统计指定会话当前未消费的上下文变更条目数。
func (s *SQLiteStore) CountPendingContextDeltas(ctx context.Context, sessionID string) (uint32, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return 0, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	var count int64
	if err := s.sqlDB.QueryRowContext(ctx, `
SELECT COUNT(*)
FROM session_context_deltas
WHERE session_id = ? AND consumed_turn_id IS NULL`, sid).Scan(&count); err != nil {
		return 0, fmt.Errorf("count pending context deltas %q: %w", sid, err)
	}
	if count < 0 {
		return 0, nil
	}
	return uint32(count), nil
}

// ==============================
// 私有上下文变更行扫描助手
// ==============================

func scanContextDelta(s rowScanner) (*contracts.ContextDeltaRecord, error) {
	var (
		rec        contracts.ContextDeltaRecord
		consumedBy sql.NullString
	)
	if err := s.Scan(
		&rec.DeltaID,
		&rec.SessionID,
		&rec.Category,
		&rec.Op,
		&rec.TargetKey,
		&rec.DisplayLabel,
		&rec.CreatedUnixMs,
		&consumedBy,
	); err != nil {
		return nil, err
	}
	if consumedBy.Valid {
		rec.ConsumedTurnID = consumedBy.String
	}
	return &rec, nil
}
