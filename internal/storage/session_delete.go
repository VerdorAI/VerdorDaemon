package storage

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// DeleteSessionWithPurges 在同一写事务中持久化全部外部销毁任务并删除会话。
// 与一般回退入队不同，永久删除不能忽略无效任务、主键冲突或被触发器跳过的写入。
func (s *SQLiteStore) DeleteSessionWithPurges(ctx context.Context, sessionID string, purges []contracts.PendingExternalPurge) error {
	if strings.TrimSpace(sessionID) == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	for _, p := range purges {
		if p.OriginSessionID != sessionID || strings.TrimSpace(p.PurgeID) == "" ||
			(strings.TrimSpace(p.ExternalSessionID) == "" && strings.TrimSpace(p.ExternalSessionPath) == "") {
			return fmt.Errorf("%w: invalid purge for session %q", contracts.ErrInvalidArgument, sessionID)
		}
	}

	s.bindingMu.Lock()
	defer s.bindingMu.Unlock()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	now := time.Now().UnixMilli()
	for _, p := range purges {
		if err := insertExternalPurgesInTx(ctx, tx, []contracts.PendingExternalPurge{p}, now); err != nil {
			return err
		}
		// insertExternalPurgesInTx 使用 INSERT OR IGNORE；changes() 只检查本连接最近一条写入。
		var inserted int
		if err := tx.QueryRowContext(ctx, `SELECT changes()`).Scan(&inserted); err != nil {
			return err
		}
		if inserted != 1 {
			dedupKey := computePurgeDedupKey(p.NamespaceKey, p.DedupKey, p.ExternalSessionID, p.ExternalSessionPath)
			if dedupKey != "" {
				var alreadyQueued bool
				if err := tx.QueryRowContext(ctx,
					`SELECT EXISTS(SELECT 1 FROM pending_external_purges WHERE dedup_key = ? AND purge_id <> ?)`,
					dedupKey, p.PurgeID,
				).Scan(&alreadyQueued); err != nil {
					return err
				}
				if alreadyQueued {
					continue
				}
			}
			return fmt.Errorf("external purge %q not inserted", p.PurgeID)
		}
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE session_id = ?`, sessionID)
	if err != nil {
		return fmt.Errorf("delete session %q: %w", sessionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
	}
	return tx.Commit()
}
