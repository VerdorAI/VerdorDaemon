package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

var _ contracts.SessionArchiveStore = (*SQLiteStore)(nil)

func (s *SQLiteStore) archiveTx(ctx context.Context, fn func(*sql.Tx) error) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// ArchiveSessions 原子封存整批会话。已提交的同代请求只读返回，不能覆盖后续的挂载状态更新。
func (s *SQLiteStore) ArchiveSessions(ctx context.Context, snapshots []*corev1.SessionArchiveSnapshot) error {
	seen := make(map[string]bool, len(snapshots))
	for _, snap := range snapshots {
		id := snap.GetSessionId()
		if strings.TrimSpace(id) == "" || snap.ArchivedUnixMs <= 0 || seen[id] {
			return contracts.ErrInvalidArgument
		}
		seen[id] = true
	}
	// 仅在提交成功后向响应对象回填统计，事务失败不污染调用方的快照。
	completed := make([]*corev1.SessionArchiveSnapshot, len(snapshots))
	err := s.archiveTx(ctx, func(tx *sql.Tx) error {
		for i, snap := range snapshots {
			rec, err := querySessionRow(ctx, tx, snap.SessionId)
			if err != nil {
				return err
			}
			if rec.ArchivedUnixMs == snap.ArchivedUnixMs {
				continue
			}
			if rec.ArchivedUnixMs != 0 || rec.LatestSeq != snap.FrozenLatestSeq {
				return fmt.Errorf("%w: session %q changed", contracts.ErrPreconditionFailed, rec.SessionID)
			}
			var previous int64
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(archived_unix_ms),0) FROM session_archive_snapshots WHERE session_id=?`, rec.SessionID).Scan(&previous); err != nil {
				return err
			}
			if previous >= snap.ArchivedUnixMs {
				return fmt.Errorf("%w: stale archive generation", contracts.ErrPreconditionFailed)
			}
			completed[i] = proto.Clone(snap).(*corev1.SessionArchiveSnapshot)
			if err := fillArchiveStats(ctx, tx, completed[i]); err != nil {
				return err
			}
			if err := saveArchiveSnapshot(ctx, tx, completed[i]); err != nil {
				return err
			}
			if err := retireArchiveCheckpoints(ctx, tx, rec, false); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE sessions SET archived_unix_ms=?, events_compacted_unix_ms=0, redo_count=0, redo_stack_json='[]' WHERE session_id=?`, snap.ArchivedUnixMs, rec.SessionID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i, snap := range completed {
		if snap != nil {
			snapshots[i].MessageCount = snap.MessageCount
			snapshots[i].TurnCount = snap.TurnCount
			snapshots[i].LastAssistantExcerpt = snap.LastAssistantExcerpt
		}
	}
	return nil
}

func fillArchiveStats(ctx context.Context, tx *sql.Tx, snap *corev1.SessionArchiveSnapshot) error {
	if snap.MessageCount == 0 || snap.TurnCount == 0 {
		var messages, turns uint32
		err := tx.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(DISTINCT NULLIF(turn_id,'')) FROM messages WHERE session_id=? AND superseded_by_seq=0`, snap.SessionId).Scan(&messages, &turns)
		if err != nil {
			return err
		}
		if snap.MessageCount == 0 {
			snap.MessageCount = messages
		}
		if snap.TurnCount == 0 {
			snap.TurnCount = turns
		}
	}
	if snap.LastAssistantExcerpt != "" {
		return nil
	}
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT blocks_proto FROM messages WHERE session_id=? AND superseded_by_seq=0 AND role=? ORDER BY seq DESC, created_unix_ms DESC LIMIT 1`, snap.SessionId, corev1.MessageRole_MESSAGE_ROLE_ASSISTANT).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var msg corev1.StoredMessage
	if err := proto.Unmarshal(raw, &msg); err != nil {
		return err
	}
	var text strings.Builder
	for _, block := range msg.Blocks {
		text.WriteString(block.GetText().GetText())
	}
	excerpt := []rune(strings.Join(strings.Fields(text.String()), " "))
	snap.LastAssistantExcerpt = string(excerpt[:min(len(excerpt), 280)])
	return nil
}

// UnarchiveSession 恢复会话和同代子会话，保留最近快照和原活动时间。
func (s *SQLiteStore) UnarchiveSession(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return contracts.ErrInvalidArgument
	}
	return s.archiveTx(ctx, func(tx *sql.Tx) error {
		rec, err := querySessionRow(ctx, tx, id)
		if err != nil || rec.ArchivedUnixMs == 0 {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET archived_unix_ms=0, events_compacted_unix_ms=0 WHERE (session_id=? OR parent_session_id=?) AND archived_unix_ms=?`, id, id, rec.ArchivedUnixMs)
		return err
	})
}

// UpdateSessionArchiveSnapshot 仅允许更新仍处于归档态的同代快照，防止后台任务覆盖新归档。
func (s *SQLiteStore) UpdateSessionArchiveSnapshot(ctx context.Context, snap *corev1.SessionArchiveSnapshot) error {
	if strings.TrimSpace(snap.GetSessionId()) == "" || snap.ArchivedUnixMs <= 0 {
		return contracts.ErrInvalidArgument
	}
	return s.archiveTx(ctx, func(tx *sql.Tx) error {
		rec, err := querySessionRow(ctx, tx, snap.SessionId)
		if err != nil {
			return err
		}
		if rec.ArchivedUnixMs != snap.ArchivedUnixMs || rec.LatestSeq != snap.FrozenLatestSeq {
			return contracts.ErrPreconditionFailed
		}
		return saveArchiveSnapshot(ctx, tx, snap)
	})
}

// saveArchiveSnapshot 分表保存原生 protobuf，避免丢失未知字段及挂载顺序。
func saveArchiveSnapshot(ctx context.Context, tx *sql.Tx, snap *corev1.SessionArchiveSnapshot) error {
	content := proto.Clone(snap).(*corev1.SessionArchiveSnapshot)
	content.GitMounts = nil
	raw, err := proto.Marshal(content)
	if err != nil {
		return err
	}
	// 任一隔离树已回收时优先提示恢复；直挂主仓不算独立工作树。
	state := corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_UNSPECIFIED
	for _, m := range snap.GitMounts {
		if m.GetIsWorktree() {
			state = max(state, m.CurrentWorktreeState)
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO session_archive_snapshots(session_id, archived_unix_ms, snapshot_proto, worktree_state) VALUES(?,?,?,?)
 ON CONFLICT(session_id) DO UPDATE SET archived_unix_ms=excluded.archived_unix_ms, snapshot_proto=excluded.snapshot_proto, worktree_state=excluded.worktree_state`, snap.SessionId, snap.ArchivedUnixMs, raw, state); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM session_archive_git_mounts WHERE session_id=?`, snap.SessionId); err != nil {
		return err
	}
	for i, m := range snap.GitMounts {
		if strings.TrimSpace(m.GetMountKey()) == "" {
			return contracts.ErrInvalidArgument
		}
		data, err := proto.Marshal(m)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO session_archive_git_mounts(session_id,mount_key,position,mount_proto) VALUES(?,?,?,?)`, snap.SessionId, m.MountKey, i, data); err != nil {
			return fmt.Errorf("archive mount %q: %w", m.MountKey, err)
		}
	}
	return nil
}

// GetSessionArchiveSnapshot 在同一读事务中读取最新成功归档的内容与全部挂载。
func (s *SQLiteStore) GetSessionArchiveSnapshot(ctx context.Context, id string) (*corev1.SessionArchiveSnapshot, error) {
	if strings.TrimSpace(id) == "" {
		return nil, contracts.ErrInvalidArgument
	}
	tx, err := s.sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT snapshot_proto FROM session_archive_snapshots WHERE session_id=?`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	snap := new(corev1.SessionArchiveSnapshot)
	if err := proto.Unmarshal(raw, snap); err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT mount_proto FROM session_archive_git_mounts WHERE session_id=? ORDER BY position`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		m := new(corev1.ArchiveGitMountSnapshot)
		if err := proto.Unmarshal(raw, m); err != nil {
			return nil, err
		}
		snap.GitMounts = append(snap.GitMounts, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return snap, nil
}
