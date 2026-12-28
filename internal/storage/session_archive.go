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

// ==============================
// 导出会话归档快照读写与过期释放方法（design/0042）
// ==============================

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

const defaultExpiredArchiveSnapshotLimit = 20

// summarizeArchiveWorktreeState 按固定语义优先级汇总归档快照中受管工作树挂载的状态：
// PRESENT > RECLAIMED > SNAPSHOT_EXPIRED > REMOVED_WITHOUT_SNAPSHOT > UNSPECIFIED。
// 仅统计 is_worktree == true 的挂载（直挂主仓不算独立工作树）。
// ==============================
// 私有归档快照编码、工作树态汇总与挂载加载辅助
// ==============================

func summarizeArchiveWorktreeState(mounts []*corev1.ArchiveGitMountSnapshot) corev1.ArchiveWorktreeState {
	best := corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_UNSPECIFIED
	bestRank := archiveWorktreeStateRank(best)
	for _, m := range mounts {
		if m == nil || !m.GetIsWorktree() {
			continue
		}
		st := m.GetCurrentWorktreeState()
		if rank := archiveWorktreeStateRank(st); rank > bestRank {
			best = st
			bestRank = rank
		}
	}
	return best
}

func archiveWorktreeStateRank(state corev1.ArchiveWorktreeState) int {
	switch state {
	case corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_PRESENT:
		return 4
	case corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_RECLAIMED:
		return 3
	case corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_SNAPSHOT_EXPIRED:
		return 2
	case corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_REMOVED_WITHOUT_SNAPSHOT:
		return 1
	default:
		return 0
	}
}

// saveArchiveSnapshot 分表保存原生 protobuf 与过期/释放索引列，避免丢失未知字段及挂载顺序。
func saveArchiveSnapshot(ctx context.Context, tx *sql.Tx, snap *corev1.SessionArchiveSnapshot) error {
	expiresMs := snap.GetSnapshotExpiresUnixMs()
	if expiresMs < 0 {
		expiresMs = 0
	}
	purgedMs := snap.GetSnapshotPurgedUnixMs()
	if purgedMs < 0 {
		purgedMs = 0
	}

	content := proto.Clone(snap).(*corev1.SessionArchiveSnapshot)
	content.GitMounts = nil
	content.SnapshotExpiresUnixMs = expiresMs
	content.SnapshotPurgedUnixMs = purgedMs
	raw, err := proto.Marshal(content)
	if err != nil {
		return err
	}

	state := summarizeArchiveWorktreeState(snap.GitMounts)
	if _, err = tx.ExecContext(ctx, `INSERT INTO session_archive_snapshots(
	session_id, archived_unix_ms, snapshot_proto, worktree_state, snapshot_expires_unix_ms, snapshot_purged_unix_ms
) VALUES(?,?,?,?,?,?)
ON CONFLICT(session_id) DO UPDATE SET
	archived_unix_ms=excluded.archived_unix_ms,
	snapshot_proto=excluded.snapshot_proto,
	worktree_state=excluded.worktree_state,
	snapshot_expires_unix_ms=excluded.snapshot_expires_unix_ms,
	snapshot_purged_unix_ms=excluded.snapshot_purged_unix_ms`,
		snap.SessionId, snap.ArchivedUnixMs, raw, state, expiresMs, purgedMs,
	); err != nil {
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

func unmarshalArchiveSnapshot(raw []byte, colExpires, colPurged int64) (*corev1.SessionArchiveSnapshot, error) {
	snap := new(corev1.SessionArchiveSnapshot)
	if err := proto.Unmarshal(raw, snap); err != nil {
		return nil, err
	}
	// 对齐 DB 索引列与历史 snapshot_proto：v34 存量宽限回填仅写列时，读路径自动补齐 proto 字段。
	if colExpires > 0 {
		snap.SnapshotExpiresUnixMs = colExpires
	}
	if colPurged > 0 {
		snap.SnapshotPurgedUnixMs = colPurged
	}
	return snap, nil
}

func loadArchiveGitMounts(ctx context.Context, q queryRower, sessionID string) ([]*corev1.ArchiveGitMountSnapshot, error) {
	rows, err := q.QueryContext(ctx, `SELECT mount_proto FROM session_archive_git_mounts WHERE session_id=? ORDER BY position`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var mounts []*corev1.ArchiveGitMountSnapshot
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		m := new(corev1.ArchiveGitMountSnapshot)
		if err := proto.Unmarshal(raw, m); err != nil {
			return nil, err
		}
		mounts = append(mounts, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return mounts, nil
}

// GetSessionArchiveSnapshot 在同一读事务中读取最新成功归档的内容与全部挂载，并同步对齐过期/释放列值。
func (s *SQLiteStore) GetSessionArchiveSnapshot(ctx context.Context, id string) (*corev1.SessionArchiveSnapshot, error) {
	if strings.TrimSpace(id) == "" {
		return nil, contracts.ErrInvalidArgument
	}
	tx, err := s.sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var (
		raw        []byte
		colExpires int64
		colPurged  int64
	)
	err = tx.QueryRowContext(ctx,
		`SELECT snapshot_proto, snapshot_expires_unix_ms, snapshot_purged_unix_ms FROM session_archive_snapshots WHERE session_id=?`,
		id,
	).Scan(&raw, &colExpires, &colPurged)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	snap, err := unmarshalArchiveSnapshot(raw, colExpires, colPurged)
	if err != nil {
		return nil, err
	}
	mounts, err := loadArchiveGitMounts(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	snap.GitMounts = mounts
	return snap, nil
}

// ListExpiredArchiveSnapshots 经部分索引 idx_session_archive_snapshots_expiry 按过期时间升序分批扫描
// 已到期（snapshot_expires_unix_ms <= nowMs）且尚未释放的归档快照，并随行返回完整 GitMounts。
// limit <= 0 时默认按 20 条分批返回。
func (s *SQLiteStore) ListExpiredArchiveSnapshots(ctx context.Context, nowMs int64, limit int) ([]*corev1.SessionArchiveSnapshot, error) {
	if limit <= 0 {
		limit = defaultExpiredArchiveSnapshotLimit
	}
	tx, err := s.sqlDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
SELECT session_id, snapshot_proto, snapshot_expires_unix_ms, snapshot_purged_unix_ms
  FROM session_archive_snapshots
 WHERE snapshot_expires_unix_ms > 0
   AND snapshot_purged_unix_ms = 0
   AND snapshot_expires_unix_ms <= ?
 ORDER BY snapshot_expires_unix_ms ASC
 LIMIT ?`, nowMs, limit)
	if err != nil {
		return nil, err
	}

	type rawSnapRow struct {
		sessionID  string
		raw        []byte
		colExpires int64
		colPurged  int64
	}
	var batch []rawSnapRow
	for rows.Next() {
		var item rawSnapRow
		if scanErr := rows.Scan(&item.sessionID, &item.raw, &item.colExpires, &item.colPurged); scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		batch = append(batch, item)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	out := make([]*corev1.SessionArchiveSnapshot, 0, len(batch))
	for _, item := range batch {
		snap, err := unmarshalArchiveSnapshot(item.raw, item.colExpires, item.colPurged)
		if err != nil {
			return nil, err
		}
		mounts, err := loadArchiveGitMounts(ctx, tx, item.sessionID)
		if err != nil {
			return nil, err
		}
		snap.GitMounts = mounts
		out = append(out, snap)
	}
	return out, nil
}

// MarkArchiveSnapshotPurged 在写锁事务内校验归档代次与未释放状态后原子落盘释放回执：
//   - 要求 session_archive_snapshots.archived_unix_ms == generationMs 且 snapshot_purged_unix_ms == 0；
//   - 要求 sessions 仍存在且 sessions.archived_unix_ms == generationMs 或已恢复未重归档（sessions.archived_unix_ms == 0）；
//   - 匹配时原子写入 snapshot_purged_unix_ms、更新后的 snapshot_proto、worktree_state 与 session_archive_git_mounts 并返回 (true, nil)；
//   - 若会话已删除、已重归档到新代次或快照已释放，则安全放弃覆盖并返回 (false, nil)。
func (s *SQLiteStore) MarkArchiveSnapshotPurged(ctx context.Context, sessionID string, generationMs, purgedMs int64, updated *corev1.SessionArchiveSnapshot) (bool, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || generationMs <= 0 || purgedMs <= 0 || updated == nil {
		return false, contracts.ErrInvalidArgument
	}
	if updated.SessionId != "" && updated.SessionId != sid {
		return false, contracts.ErrInvalidArgument
	}
	if updated.ArchivedUnixMs != 0 && updated.ArchivedUnixMs != generationMs {
		return false, contracts.ErrInvalidArgument
	}

	next := proto.Clone(updated).(*corev1.SessionArchiveSnapshot)
	next.SessionId = sid
	next.ArchivedUnixMs = generationMs
	next.SnapshotPurgedUnixMs = purgedMs

	var marked bool
	err := s.archiveTx(ctx, func(tx *sql.Tx) error {
		var sessArchivedMs int64
		err := tx.QueryRowContext(ctx, `SELECT archived_unix_ms FROM sessions WHERE session_id=?`, sid).Scan(&sessArchivedMs)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}

		var (
			snapArchivedMs int64
			curPurgedMs    int64
			curExpiresMs   int64
		)
		err = tx.QueryRowContext(ctx,
			`SELECT archived_unix_ms, snapshot_purged_unix_ms, snapshot_expires_unix_ms FROM session_archive_snapshots WHERE session_id=?`,
			sid,
		).Scan(&snapArchivedMs, &curPurgedMs, &curExpiresMs)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}

		// 代次不匹配、已清理、或会话已进入其他归档代次时直接放弃，防并发覆盖新归档。
		if snapArchivedMs != generationMs || curPurgedMs != 0 || (sessArchivedMs != 0 && sessArchivedMs != generationMs) {
			return nil
		}
		if next.SnapshotExpiresUnixMs == 0 && curExpiresMs > 0 {
			next.SnapshotExpiresUnixMs = curExpiresMs
		}
		if err := saveArchiveSnapshot(ctx, tx, next); err != nil {
			return err
		}
		marked = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return marked, nil
}
