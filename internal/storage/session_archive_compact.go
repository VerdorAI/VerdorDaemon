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

// ==============================
// 导出归档会话检查点清理与事件压实方法（design/0042）
// ==============================

// PurgeArchivedCheckpoints 在工作树更换后、解除归档前单独清理指定会话的旧检查点。
// 与外部任务入队同事务，不裁剪消息、事件，也不改变归档代次。
func (s *SQLiteStore) PurgeArchivedCheckpoints(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return contracts.ErrInvalidArgument
	}
	return s.archiveTx(ctx, func(tx *sql.Tx) error {
		rec, err := querySessionRow(ctx, tx, id)
		if err != nil {
			return err
		}
		if rec.ArchivedUnixMs == 0 {
			return contracts.ErrPreconditionFailed
		}
		if err := retireArchiveCheckpoints(ctx, tx, rec, true); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_turn_checkpoints WHERE session_id=?`, id); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET undo_count=0 WHERE session_id=?`, id)
		return err
	})
}

// CompactArchivedSessions 按调用方提供的冷却截止时间（含）清理；每会话独立提交，
// 在事务间释放写锁，恢复或再次归档后旧代任务不再适用。
func (s *SQLiteStore) CompactArchivedSessions(ctx context.Context, beforeMs int64) error {
	compactedAny := false
	for {
		var id string
		var generation int64
		err := s.readPool().QueryRowContext(ctx, `SELECT session_id, archived_unix_ms FROM sessions
   WHERE archived_unix_ms>0 AND archived_unix_ms<=? AND events_compacted_unix_ms=0
   ORDER BY archived_unix_ms,session_id LIMIT 1`, beforeMs).Scan(&id, &generation)
		if errors.Is(err, sql.ErrNoRows) {
			if compactedAny {
				s.writeMu.Lock()
				if s.sqlDB != nil {
					_, _ = s.sqlDB.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`)
				}
				s.writeMu.Unlock()
			}
			return nil
		}
		if err != nil {
			return err
		}
		if err := s.compactArchive(ctx, id, generation); err != nil {
			return fmt.Errorf("compact archive %q: %w", id, err)
		}
		compactedAny = true
	}
}

// ==============================
// 私有归档压实与检查点退役事务辅助
// ==============================

func (s *SQLiteStore) compactArchive(ctx context.Context, id string, generation int64) error {
	return s.archiveTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE sessions SET events_compacted_unix_ms=?, undo_count=0
   WHERE session_id=? AND archived_unix_ms=? AND archived_unix_ms>0 AND events_compacted_unix_ms=0`, time.Now().UnixMilli(), id, generation)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err
		}
		rec, err := querySessionRow(ctx, tx, id)
		if err != nil {
			return err
		}
		if err := retireArchiveCheckpoints(ctx, tx, rec, true); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM events WHERE session_id=? AND event_type IN ('text_delta','thinking_delta','tool_call_delta')`, id); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM messages WHERE session_id=? AND superseded_by_seq>0`, id)
		return err
	})
}

// retireArchiveCheckpoints 归档时仅废弃 Redo 分支，冷压缩时再回收主线检查点。
// 以外部 ID 合并冗余锚点，始终保护同 Provider 下仍在使用的主会话和有效检查点。
func retireArchiveCheckpoints(ctx context.Context, tx *sql.Tx, rec *contracts.SessionRecord, cold bool) error {
	targets := map[string]string{}
	add := func(id, path string) {
		id = strings.TrimSpace(id)
		if id == "" || id == strings.TrimSpace(rec.ExternalSessionID) {
			return
		}
		if targets[id] == "" {
			targets[id] = path
		}
	}
	if !cold {
		var stack []contracts.RollbackRedoEntry
		if err := json.Unmarshal([]byte(rec.RedoStackJSON), &stack); err != nil {
			return fmt.Errorf("decode archive redo stack: %w", err)
		}
		for _, entry := range stack {
			add(entry.Token.PreviousExternalSessionID, "")
			add(entry.Token.WorkingCopyExternalID, entry.Token.WorkingCopyExternalPath)
			for _, anchor := range entry.SupersededAnchors {
				if anchor.SessionID != "" && anchor.SessionID != rec.SessionID {
					return contracts.ErrPreconditionFailed
				}
				add(anchor.PreTurnExternalID, anchor.PreTurnExternalPath)
			}
		}
	}
	rows, err := tx.QueryContext(ctx, `UPDATE session_turn_checkpoints SET status='purged'
 WHERE session_id=? AND (status='superseded' OR (? AND status='active'))
 RETURNING pre_turn_external_id,pre_turn_external_path`, rec.SessionID, cold)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, path string
		if err := rows.Scan(&id, &path); err != nil {
			return err
		}
		add(id, path)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !cold && isHeavyPreForkArchiveSession(rec) {
		// 重型整库预分叉引擎（如 Antigravity）在归档时即刻释放中间预分叉 .db 快照（BUG 0197），
		// 仅保留最终会话本体 external_session_id 供解档无损续聊，并保留轻量工作区 Git 快照直至冷压缩。
		activeRows, err := tx.QueryContext(ctx, `SELECT turn_id, pre_turn_external_id, pre_turn_external_path, workspace_snapshot_json
 FROM session_turn_checkpoints
 WHERE session_id=? AND status='active' AND (pre_turn_external_id <> '' OR pre_turn_external_path <> '')`, rec.SessionID)
		if err != nil {
			return err
		}
		var (
			clearExternalTurnIDs []string
			markPurgedTurnIDs    []string
		)
		for activeRows.Next() {
			var tid, id, path, wsJSON string
			if err := activeRows.Scan(&tid, &id, &path, &wsJSON); err != nil {
				_ = activeRows.Close()
				return err
			}
			add(id, path)
			trimmedWS := strings.TrimSpace(wsJSON)
			if trimmedWS == "" || trimmedWS == "{}" || trimmedWS == "null" {
				markPurgedTurnIDs = append(markPurgedTurnIDs, tid)
			} else {
				clearExternalTurnIDs = append(clearExternalTurnIDs, tid)
			}
		}
		if err := activeRows.Err(); err != nil {
			_ = activeRows.Close()
			return err
		}
		_ = activeRows.Close()
		for _, tid := range clearExternalTurnIDs {
			if _, err := tx.ExecContext(ctx,
				`UPDATE session_turn_checkpoints SET pre_turn_external_id='', pre_turn_external_path='' WHERE session_id=? AND turn_id=?`,
				rec.SessionID, tid,
			); err != nil {
				return err
			}
		}
		for _, tid := range markPurgedTurnIDs {
			if _, err := tx.ExecContext(ctx,
				`UPDATE session_turn_checkpoints SET pre_turn_external_id='', pre_turn_external_path='', status='purged' WHERE session_id=? AND turn_id=?`,
				rec.SessionID, tid,
			); err != nil {
				return err
			}
		}
		// 若无工作区 Git 快照的重型预分叉检查点被归档回收，同步校正 sessions.undo_count 避免解档后展示过期可撤回轮数（P2-5）。
		if len(markPurgedTurnIDs) > 0 {
			if _, err := tx.ExecContext(ctx,
				`UPDATE sessions SET undo_count=(SELECT COUNT(*) FROM session_turn_checkpoints WHERE session_id=? AND status='active') WHERE session_id=?`,
				rec.SessionID, rec.SessionID,
			); err != nil {
				return err
			}
		}
	}
	profileMap := map[string]string{
		"effective_cwd":  strings.TrimSpace(rec.EffectiveCWD),
		"workspace_root": strings.TrimSpace(rec.WorkspaceRoot),
	}
	if acctID := strings.TrimSpace(rec.AccountID); acctID != "" {
		profileMap["account_id"] = acctID
	}
	profile, err := json.Marshal(profileMap)
	if err != nil {
		return err
	}
	var purges []contracts.PendingExternalPurge
	for id, path := range targets {
		trimmedPath := strings.TrimSpace(path)
		var protected bool
		err := tx.QueryRowContext(ctx, `SELECT
   EXISTS(SELECT 1 FROM sessions s WHERE (s.provider_id=? OR s.provider_id='') AND s.harness_kind=? AND
     (s.external_session_id=? OR EXISTS(SELECT 1 FROM session_turn_checkpoints c WHERE c.session_id=s.session_id AND c.status!='purged' AND c.pre_turn_external_id=?)))
   OR EXISTS(SELECT 1 FROM session_segments seg WHERE (((seg.provider_id=? OR seg.provider_id='') AND seg.harness_kind=?) OR seg.session_id=?) AND
     ((? <> '' AND seg.external_session_id=?) OR (? <> '' AND seg.external_session_path=?)))`,
			rec.ProviderID, rec.HarnessKind, id, id,
			rec.ProviderID, rec.HarnessKind, rec.SessionID,
			id, id, trimmedPath, trimmedPath,
		).Scan(&protected)
		if err != nil {
			return err
		}
		if protected {
			continue
		}
		purges = append(purges, contracts.PendingExternalPurge{PurgeID: uuid.NewString(), OriginSessionID: rec.SessionID, ProviderID: rec.ProviderID, HarnessKind: rec.HarnessKind, ExternalSessionID: id, ExternalSessionPath: path, LaunchProfileJSON: string(profile)})
	}
	return insertExternalPurgesInTx(ctx, tx, purges, time.Now().UnixMilli())
}

func isHeavyPreForkArchiveSession(rec *contracts.SessionRecord) bool {
	if rec == nil {
		return false
	}
	return rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY ||
		rec.HarnessKind == corev1.HarnessKind_HARNESS_KIND_ACP ||
		strings.EqualFold(strings.TrimSpace(rec.ProviderID), "antigravity")
}
