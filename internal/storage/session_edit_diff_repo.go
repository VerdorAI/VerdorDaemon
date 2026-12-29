package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出会话编辑差异仓储方法（design/0098 & spec/0006）
// ==============================

var _ contracts.SessionEditDiffStore = (*SQLiteStore)(nil)

// UpsertSessionEditedFiles 在单事务内批量登记或重激活会话文件编辑轨迹。
// 处于 active 状态的既有记录严格保留首次锁定基线；处于 settled 的记录重激活并锁定新基线；
// 写入完成后对受影响的每个 (session_id, repo_root) 按 last_edited_unix_ms 升序强制执行 500 条活跃上限淘汰。
func (s *SQLiteStore) UpsertSessionEditedFiles(ctx context.Context, items []contracts.SessionEditedFileUpsert) error {
	if len(items) == 0 {
		return nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin upsert session edited files tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	nowMs := time.Now().UnixMilli()
	type pair struct {
		sessionID string
		repoRoot  string
	}
	touched := make(map[pair]struct{}, len(items))

	for _, raw := range items {
		item, ok := normalizeEditedFileUpsert(raw, nowMs)
		if !ok {
			continue
		}
		if err := upsertSingleEditedFileTx(ctx, tx, item); err != nil {
			return err
		}
		touched[pair{sessionID: item.SessionID, repoRoot: item.RepoRoot}] = struct{}{}
	}

	for p := range touched {
		if err := trimActiveEditedFilesCapTx(ctx, tx, p.sessionID, p.repoRoot); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit upsert session edited files tx: %w", err)
	}
	return nil
}

// ListActiveEditedFilesByRepo 返回指定物理仓库根目录下全部处于 active 状态的会话追踪记录。
func (s *SQLiteStore) ListActiveEditedFilesByRepo(ctx context.Context, repoRoot string) ([]contracts.SessionEditedFileRecord, error) {
	root := strings.TrimSpace(repoRoot)
	if root == "" {
		return nil, nil
	}
	rows, err := s.readPool().QueryContext(
		ctx,
		selectEditedFileColumns+` FROM session_edited_files WHERE repo_root = ? AND status = 'active' ORDER BY session_id ASC, rel_path ASC`,
		root,
	)
	if err != nil {
		return nil, fmt.Errorf("list active edited files by repo %q: %w", root, err)
	}
	return scanEditedFileRows(rows)
}

// ListActiveEditedFilesBySession 返回指定会话跨全部仓库的 active 文件追踪记录。
func (s *SQLiteStore) ListActiveEditedFilesBySession(ctx context.Context, sessionID string) ([]contracts.SessionEditedFileRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil
	}
	rows, err := s.readPool().QueryContext(
		ctx,
		selectEditedFileColumns+` FROM session_edited_files WHERE session_id = ? AND status = 'active' ORDER BY repo_root ASC, rel_path ASC`,
		sid,
	)
	if err != nil {
		return nil, fmt.Errorf("list active edited files by session %q: %w", sid, err)
	}
	return scanEditedFileRows(rows)
}

// ListEditedFileReposBySession 返回指定会话在 session_edited_files 中曾关联过的全部去重物理仓库根目录。
func (s *SQLiteStore) ListEditedFileReposBySession(ctx context.Context, sessionID string) ([]string, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil
	}
	rows, err := s.readPool().QueryContext(
		ctx,
		`SELECT DISTINCT repo_root FROM session_edited_files WHERE session_id = ? ORDER BY repo_root ASC`,
		sid,
	)
	if err != nil {
		return nil, fmt.Errorf("list edited file repos by session %q: %w", sid, err)
	}
	return scanStringColumnRows(rows)
}

// ListReposWithActiveEditedFiles 返回全库存在至少一条 active 追踪记录的去重物理仓库根目录列表。
func (s *SQLiteStore) ListReposWithActiveEditedFiles(ctx context.Context) ([]string, error) {
	rows, err := s.readPool().QueryContext(
		ctx,
		`SELECT DISTINCT repo_root FROM session_edited_files WHERE status = 'active' ORDER BY repo_root ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list repos with active edited files: %w", err)
	}
	return scanStringColumnRows(rows)
}

// ApplySessionEditedFileReconcile 在单事务内批量写回核销结果并原子聚合回写 sessions.edit_diff_*。
// 当统计值未变化时保持旧 UpdatedUnixMs 不变并返回 changed=false；发生变化（含核销归零）时严格单调递增
// edit_diff_updated_unix_ms，防止客户端在途旧快照覆盖已核销状态（design/0098 §6.2）。
func (s *SQLiteStore) ApplySessionEditedFileReconcile(
	ctx context.Context,
	sessionID string,
	repoRoot string,
	patches []contracts.SessionEditedFileReconcilePatch,
	updatedUnixMs int64,
) (contracts.SessionEditDiffTotals, contracts.SessionEditDiffTotals, int, bool, error) {
	sid := strings.TrimSpace(sessionID)
	root := strings.TrimSpace(repoRoot)
	if sid == "" || root == "" {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
			fmt.Errorf("%w: session_id and repo_root are required", contracts.ErrInvalidArgument)
	}
	if updatedUnixMs <= 0 {
		updatedUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
			fmt.Errorf("begin reconcile edit diff tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	oldTotals, err := querySessionEditDiffTotalsTx(ctx, tx, sid)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false, err
	}

	for _, p := range patches {
		rel := normalizeEditedRelPath(p.RelPath)
		if rel == "" {
			continue
		}
		binInt := 0
		if p.IsBinary {
			binInt = 1
		}
		if p.Status == contracts.SessionEditedFileStatusSettled {
			if p.ExpectedLastEditedUnixMs > 0 {
				_, err = tx.ExecContext(ctx, `
UPDATE session_edited_files
SET status = 'settled',
	last_verified_blob_sha = ?,
	last_additions = 0,
	last_deletions = 0,
	is_binary = ?,
	settled_unix_ms = ?,
	base_pinned_ref = ''
WHERE session_id = ? AND repo_root = ? AND rel_path = ? AND status = 'active' AND last_edited_unix_ms <= ?`,
					p.LastVerifiedBlobSHA, binInt, updatedUnixMs, sid, root, rel, p.ExpectedLastEditedUnixMs,
				)
			} else {
				_, err = tx.ExecContext(ctx, `
UPDATE session_edited_files
SET status = 'settled',
	last_verified_blob_sha = ?,
	last_additions = 0,
	last_deletions = 0,
	is_binary = ?,
	settled_unix_ms = ?,
	base_pinned_ref = ''
WHERE session_id = ? AND repo_root = ? AND rel_path = ? AND status = 'active'`,
					p.LastVerifiedBlobSHA, binInt, updatedUnixMs, sid, root, rel,
				)
			}
		} else {
			if p.ExpectedLastEditedUnixMs > 0 {
				_, err = tx.ExecContext(ctx, `
UPDATE session_edited_files
SET last_verified_blob_sha = ?,
	last_additions = ?,
	last_deletions = ?,
	is_binary = ?
WHERE session_id = ? AND repo_root = ? AND rel_path = ? AND status = 'active' AND last_edited_unix_ms <= ?`,
					p.LastVerifiedBlobSHA, int64(p.LastAdditions), int64(p.LastDeletions), binInt,
					sid, root, rel, p.ExpectedLastEditedUnixMs,
				)
			} else {
				_, err = tx.ExecContext(ctx, `
UPDATE session_edited_files
SET last_verified_blob_sha = ?,
	last_additions = ?,
	last_deletions = ?,
	is_binary = ?
WHERE session_id = ? AND repo_root = ? AND rel_path = ? AND status = 'active'`,
					p.LastVerifiedBlobSHA, int64(p.LastAdditions), int64(p.LastDeletions), binInt,
					sid, root, rel,
				)
			}
		}
		if err != nil {
			return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
				fmt.Errorf("apply edit diff patch (%s, %s): %w", sid, rel, err)
		}
	}

	newTotals, changed, err := recomputeAndPersistSessionEditDiffTotalsTx(ctx, tx, sid, oldTotals, updatedUnixMs)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false, err
	}

	remaining, err := countActiveEditedFilesInRepoTx(ctx, tx, root)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false, err
	}

	if err := tx.Commit(); err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
			fmt.Errorf("commit reconcile edit diff tx: %w", err)
	}
	return oldTotals, newTotals, remaining, changed, nil
}

// MigrateEditedFileRename 在单事务内处理文件重命名基线继承（design/0098 §5.1）。
// 若 oldPath 当前为 active，则将原基线字段迁移至 newPath 并将 oldPath 置为 settled；
// 否则使用 fallbackUpsert 为 newPath 建立新追踪记录。
func (s *SQLiteStore) MigrateEditedFileRename(
	ctx context.Context,
	sessionID string,
	repoRoot string,
	oldPath string,
	newPath string,
	fallbackUpsert contracts.SessionEditedFileUpsert,
) error {
	sid := strings.TrimSpace(sessionID)
	root := strings.TrimSpace(repoRoot)
	oldRel := normalizeEditedRelPath(oldPath)
	newRel := normalizeEditedRelPath(newPath)
	if sid == "" || root == "" || oldRel == "" || newRel == "" || oldRel == newRel {
		return nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migrate edited file rename tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	editedMs := fallbackUpsert.EditedUnixMs
	if editedMs <= 0 {
		editedMs = time.Now().UnixMilli()
	}

	oldRow, found, err := queryEditedFileRowTx(ctx, tx, sid, root, oldRel)
	if err != nil {
		return err
	}

	if found && oldRow.Status == contracts.SessionEditedFileStatusActive {
		if _, err := tx.ExecContext(ctx, `
UPDATE session_edited_files
SET status = 'settled',
	last_additions = 0,
	last_deletions = 0,
	settled_unix_ms = ?,
	base_pinned_ref = ''
WHERE session_id = ? AND repo_root = ? AND rel_path = ?`,
			editedMs, sid, root, oldRel,
		); err != nil {
			return fmt.Errorf("settle renamed old path %q: %w", oldRel, err)
		}

		mountKey := fallbackUpsert.MountKey
		if mountKey == "" {
			mountKey = oldRow.MountKey
		}
		inherited := contracts.SessionEditedFileUpsert{
			SessionID:         sid,
			RepoRoot:          root,
			RelPath:           newRel,
			MountKey:          mountKey,
			BaseSource:        oldRow.BaseSource,
			BaseHeadSHA:       oldRow.BaseHeadSHA,
			BaseHeadBlobSHA:   oldRow.BaseHeadBlobSHA,
			BaseBlobSHA:       oldRow.BaseBlobSHA,
			BasePinnedRef:     oldRow.BasePinnedRef,
			LastEditedBlobSHA: fallbackUpsert.LastEditedBlobSHA,
			LastTurnID:        fallbackUpsert.LastTurnID,
			EditedUnixMs:      editedMs,
		}
		if err := upsertSingleEditedFileTxWithFirstTs(ctx, tx, inherited, oldRow.FirstEditedUnixMs); err != nil {
			return err
		}
	} else {
		fallbackUpsert.SessionID = sid
		fallbackUpsert.RepoRoot = root
		fallbackUpsert.RelPath = newRel
		if norm, ok := normalizeEditedFileUpsert(fallbackUpsert, editedMs); ok {
			if err := upsertSingleEditedFileTx(ctx, tx, norm); err != nil {
				return err
			}
		}
	}

	if err := trimActiveEditedFilesCapTx(ctx, tx, sid, root); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migrate edited file rename tx: %w", err)
	}
	return nil
}

// MigrateSessionEditedFilesRepoRoot 在解档恢复 Worktree 至新目录时原子迁移指定会话的 repo_root。
// 若目标路径已存在同名 rel_path 记录则以迁移源记录覆盖合并。
func (s *SQLiteStore) MigrateSessionEditedFilesRepoRoot(ctx context.Context, sessionID, oldRepoRoot, newRepoRoot string) error {
	sid := strings.TrimSpace(sessionID)
	oldRoot := strings.TrimSpace(oldRepoRoot)
	newRoot := strings.TrimSpace(newRepoRoot)
	if sid == "" || oldRoot == "" || newRoot == "" || oldRoot == newRoot {
		return nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migrate edited files repo root tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
DELETE FROM session_edited_files
WHERE session_id = ? AND repo_root = ?
  AND rel_path IN (
	SELECT rel_path FROM session_edited_files
	WHERE session_id = ? AND repo_root = ?
  )`,
		sid, newRoot, sid, oldRoot,
	); err != nil {
		return fmt.Errorf("delete conflicting target edited files (%s, %s): %w", sid, newRoot, err)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE session_edited_files
SET repo_root = ?,
	last_verified_blob_sha = ''
WHERE session_id = ? AND repo_root = ?`,
		newRoot, sid, oldRoot,
	); err != nil {
		return fmt.Errorf("migrate edited files repo root (%s, %s -> %s): %w", sid, oldRoot, newRoot, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit migrate edited files repo root tx: %w", err)
	}
	return nil
}

// SettleSessionEditedFilesByRepo 在移树回收、直挂主分支或卸载挂载时将指定会话在该仓库的全部活跃记录置为 settled，
// 并原子重算回写 sessions.edit_diff_*。
func (s *SQLiteStore) SettleSessionEditedFilesByRepo(
	ctx context.Context,
	sessionID string,
	repoRoot string,
	settledUnixMs int64,
) (contracts.SessionEditDiffTotals, contracts.SessionEditDiffTotals, int, bool, error) {
	sid := strings.TrimSpace(sessionID)
	root := strings.TrimSpace(repoRoot)
	if sid == "" || root == "" {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
			fmt.Errorf("%w: session_id and repo_root are required", contracts.ErrInvalidArgument)
	}
	if settledUnixMs <= 0 {
		settledUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
			fmt.Errorf("begin settle session edited files by repo tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	oldTotals, err := querySessionEditDiffTotalsTx(ctx, tx, sid)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false, err
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE session_edited_files
SET status = 'settled',
	last_additions = 0,
	last_deletions = 0,
	settled_unix_ms = ?,
	base_pinned_ref = ''
WHERE session_id = ? AND repo_root = ? AND status = 'active'`,
		settledUnixMs, sid, root,
	); err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
			fmt.Errorf("settle edited files (%s, %s): %w", sid, root, err)
	}

	newTotals, changed, err := recomputeAndPersistSessionEditDiffTotalsTx(ctx, tx, sid, oldTotals, settledUnixMs)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false, err
	}

	remaining, err := countActiveEditedFilesInRepoTx(ctx, tx, root)
	if err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false, err
	}

	if err := tx.Commit(); err != nil {
		return contracts.SessionEditDiffTotals{}, contracts.SessionEditDiffTotals{}, 0, false,
			fmt.Errorf("commit settle session edited files by repo tx: %w", err)
	}
	return oldTotals, newTotals, remaining, changed, nil
}

// UpdateSessionEditedFilesPinnedRef 更新指定会话在指定仓库下所有预脏活跃记录的 base_pinned_ref。
func (s *SQLiteStore) UpdateSessionEditedFilesPinnedRef(ctx context.Context, sessionID, repoRoot, pinnedRef string) error {
	sid := strings.TrimSpace(sessionID)
	root := strings.TrimSpace(repoRoot)
	if sid == "" || root == "" {
		return nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `
UPDATE session_edited_files
SET base_pinned_ref = CASE
	WHEN base_blob_sha != '' AND base_blob_sha != base_head_blob_sha THEN ?
	ELSE ''
END
WHERE session_id = ? AND repo_root = ? AND status = 'active'`,
		strings.TrimSpace(pinnedRef), sid, root,
	); err != nil {
		return fmt.Errorf("update base_pinned_ref (%s, %s): %w", sid, root, err)
	}
	return nil
}

// ==============================
// 私有查询、归一化与事务辅助
// ==============================

const selectEditedFileColumns = `SELECT
	session_id, repo_root, rel_path, mount_key, status, base_source,
	base_head_sha, base_head_blob_sha, base_blob_sha, base_pinned_ref,
	last_edited_blob_sha, last_verified_blob_sha, last_additions, last_deletions,
	is_binary, first_edited_unix_ms, last_edited_unix_ms, last_turn_id, settled_unix_ms`

func normalizeEditedRelPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, "\\", "/")
	s = filepath.ToSlash(filepath.Clean(s))
	s = strings.TrimPrefix(s, "./")
	if s == "" || s == "." || strings.HasPrefix(s, "/") || s == ".." || strings.HasPrefix(s, "../") {
		return ""
	}
	if s == ".git" || strings.HasPrefix(s, ".git/") || strings.Contains(s, "/.git/") || strings.HasSuffix(s, "/.git") {
		return ""
	}
	return s
}

func normalizeEditedFileUpsert(raw contracts.SessionEditedFileUpsert, nowMs int64) (contracts.SessionEditedFileUpsert, bool) {
	sid := strings.TrimSpace(raw.SessionID)
	root := strings.TrimSpace(raw.RepoRoot)
	rel := normalizeEditedRelPath(raw.RelPath)
	if sid == "" || root == "" || rel == "" {
		return contracts.SessionEditedFileUpsert{}, false
	}
	src := raw.BaseSource
	switch src {
	case contracts.SessionEditedBaseSourcePreTurn,
		contracts.SessionEditedBaseSourcePreTool,
		contracts.SessionEditedBaseSourceHeadFallback:
	default:
		src = contracts.SessionEditedBaseSourcePreTurn
	}
	ts := raw.EditedUnixMs
	if ts <= 0 {
		ts = nowMs
	}
	return contracts.SessionEditedFileUpsert{
		SessionID:         sid,
		RepoRoot:          root,
		RelPath:           rel,
		MountKey:          strings.TrimSpace(raw.MountKey),
		BaseSource:        src,
		BaseHeadSHA:       strings.TrimSpace(raw.BaseHeadSHA),
		BaseHeadBlobSHA:   strings.TrimSpace(raw.BaseHeadBlobSHA),
		BaseBlobSHA:       strings.TrimSpace(raw.BaseBlobSHA),
		BasePinnedRef:     strings.TrimSpace(raw.BasePinnedRef),
		LastEditedBlobSHA: strings.TrimSpace(raw.LastEditedBlobSHA),
		LastTurnID:        strings.TrimSpace(raw.LastTurnID),
		EditedUnixMs:      ts,
	}, true
}

func upsertSingleEditedFileTx(ctx context.Context, tx *sql.Tx, item contracts.SessionEditedFileUpsert) error {
	return upsertSingleEditedFileTxWithFirstTs(ctx, tx, item, item.EditedUnixMs)
}

func upsertSingleEditedFileTxWithFirstTs(ctx context.Context, tx *sql.Tx, item contracts.SessionEditedFileUpsert, firstEditedMs int64) error {
	if firstEditedMs <= 0 {
		firstEditedMs = item.EditedUnixMs
	}
	existing, found, err := queryEditedFileRowTx(ctx, tx, item.SessionID, item.RepoRoot, item.RelPath)
	if err != nil {
		return err
	}
	if !found {
		_, err = tx.ExecContext(ctx, `
INSERT INTO session_edited_files (
	session_id, repo_root, rel_path, mount_key, status, base_source,
	base_head_sha, base_head_blob_sha, base_blob_sha, base_pinned_ref,
	last_edited_blob_sha, last_verified_blob_sha, last_additions, last_deletions,
	is_binary, first_edited_unix_ms, last_edited_unix_ms, last_turn_id, settled_unix_ms
) VALUES (?, ?, ?, ?, 'active', ?, ?, ?, ?, ?, ?, '', 0, 0, 0, ?, ?, ?, 0)`,
			item.SessionID, item.RepoRoot, item.RelPath, item.MountKey, string(item.BaseSource),
			item.BaseHeadSHA, item.BaseHeadBlobSHA, item.BaseBlobSHA, item.BasePinnedRef,
			item.LastEditedBlobSHA,
			firstEditedMs, item.EditedUnixMs, item.LastTurnID,
		)
		if err != nil {
			return fmt.Errorf("insert session_edited_files (%s, %s): %w", item.SessionID, item.RelPath, err)
		}
		return nil
	}

	if existing.Status == contracts.SessionEditedFileStatusActive {
		mountKey := existing.MountKey
		if item.MountKey != "" {
			mountKey = item.MountKey
		}
		lastEditedBlob := existing.LastEditedBlobSHA
		if item.LastEditedBlobSHA != "" {
			lastEditedBlob = item.LastEditedBlobSHA
		}
		lastTurnID := existing.LastTurnID
		if item.LastTurnID != "" {
			lastTurnID = item.LastTurnID
		}
		lastEditedMs := existing.LastEditedUnixMs
		if item.EditedUnixMs > lastEditedMs {
			lastEditedMs = item.EditedUnixMs
		}
		_, err = tx.ExecContext(ctx, `
UPDATE session_edited_files
SET mount_key = ?,
	last_edited_blob_sha = ?,
	last_edited_unix_ms = ?,
	last_turn_id = ?
WHERE session_id = ? AND repo_root = ? AND rel_path = ?`,
			mountKey, lastEditedBlob, lastEditedMs, lastTurnID,
			item.SessionID, item.RepoRoot, item.RelPath,
		)
		if err != nil {
			return fmt.Errorf("update active session_edited_files (%s, %s): %w", item.SessionID, item.RelPath, err)
		}
		return nil
	}

	// 已 settled 的记录重新被本会话编辑时重激活并锁定新基线。
	_, err = tx.ExecContext(ctx, `
UPDATE session_edited_files
SET mount_key = ?,
	status = 'active',
	base_source = ?,
	base_head_sha = ?,
	base_head_blob_sha = ?,
	base_blob_sha = ?,
	base_pinned_ref = ?,
	last_edited_blob_sha = ?,
	last_verified_blob_sha = '',
	last_additions = 0,
	last_deletions = 0,
	is_binary = 0,
	first_edited_unix_ms = ?,
	last_edited_unix_ms = ?,
	last_turn_id = ?,
	settled_unix_ms = 0
WHERE session_id = ? AND repo_root = ? AND rel_path = ?`,
		item.MountKey, string(item.BaseSource),
		item.BaseHeadSHA, item.BaseHeadBlobSHA, item.BaseBlobSHA, item.BasePinnedRef,
		item.LastEditedBlobSHA,
		firstEditedMs, item.EditedUnixMs, item.LastTurnID,
		item.SessionID, item.RepoRoot, item.RelPath,
	)
	if err != nil {
		return fmt.Errorf("reactivate session_edited_files (%s, %s): %w", item.SessionID, item.RelPath, err)
	}
	return nil
}

func trimActiveEditedFilesCapTx(ctx context.Context, tx *sql.Tx, sessionID, repoRoot string) error {
	var count int
	if err := tx.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM session_edited_files WHERE session_id = ? AND repo_root = ? AND status = 'active'`,
		sessionID, repoRoot,
	).Scan(&count); err != nil {
		return fmt.Errorf("count active edited files cap (%s, %s): %w", sessionID, repoRoot, err)
	}
	excess := count - contracts.MaxActiveEditedFilesPerSessionRepo
	if excess <= 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
DELETE FROM session_edited_files
WHERE (session_id, repo_root, rel_path) IN (
	SELECT session_id, repo_root, rel_path
	FROM session_edited_files
	WHERE session_id = ? AND repo_root = ? AND status = 'active'
	ORDER BY last_edited_unix_ms ASC, rel_path ASC
	LIMIT ?
)`,
		sessionID, repoRoot, excess,
	); err != nil {
		return fmt.Errorf("evict oldest active edited files (%s, %s): %w", sessionID, repoRoot, err)
	}
	return nil
}

func queryEditedFileRowTx(ctx context.Context, q queryRower, sessionID, repoRoot, relPath string) (contracts.SessionEditedFileRecord, bool, error) {
	row := q.QueryRowContext(
		ctx,
		selectEditedFileColumns+` FROM session_edited_files WHERE session_id = ? AND repo_root = ? AND rel_path = ?`,
		sessionID, repoRoot, relPath,
	)
	rec, err := scanEditedFileRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return contracts.SessionEditedFileRecord{}, false, nil
		}
		return contracts.SessionEditedFileRecord{}, false, err
	}
	return rec, true, nil
}

func querySessionEditDiffTotalsTx(ctx context.Context, q queryRower, sessionID string) (contracts.SessionEditDiffTotals, error) {
	var add, del, files, updated int64
	err := q.QueryRowContext(
		ctx,
		`SELECT edit_diff_additions, edit_diff_deletions, edit_diff_files, edit_diff_updated_unix_ms FROM sessions WHERE session_id = ?`,
		sessionID,
	).Scan(&add, &del, &files, &updated)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return contracts.SessionEditDiffTotals{}, fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return contracts.SessionEditDiffTotals{}, fmt.Errorf("query session edit diff totals %q: %w", sessionID, err)
	}
	var out contracts.SessionEditDiffTotals
	if add > 0 {
		out.Additions = uint32(add)
	}
	if del > 0 {
		out.Deletions = uint32(del)
	}
	if files > 0 {
		out.FilesChanged = uint32(files)
	}
	if updated > 0 {
		out.UpdatedUnixMs = updated
	}
	return out, nil
}

func recomputeAndPersistSessionEditDiffTotalsTx(
	ctx context.Context,
	tx *sql.Tx,
	sessionID string,
	oldTotals contracts.SessionEditDiffTotals,
	updatedUnixMs int64,
) (contracts.SessionEditDiffTotals, bool, error) {
	var sumAdd, sumDel, activeCount int64
	if err := tx.QueryRowContext(ctx, `
SELECT COALESCE(SUM(last_additions), 0), COALESCE(SUM(last_deletions), 0), COUNT(*)
FROM session_edited_files
WHERE session_id = ? AND status = 'active'`,
		sessionID,
	).Scan(&sumAdd, &sumDel, &activeCount); err != nil {
		return contracts.SessionEditDiffTotals{}, false, fmt.Errorf("aggregate session edit diff %q: %w", sessionID, err)
	}

	var newAdd, newDel, newFiles uint32
	if sumAdd > 0 {
		newAdd = uint32(sumAdd)
	}
	if sumDel > 0 {
		newDel = uint32(sumDel)
	}
	if activeCount > 0 {
		newFiles = uint32(activeCount)
	}

	changed := newAdd != oldTotals.Additions || newDel != oldTotals.Deletions || newFiles != oldTotals.FilesChanged
	if !changed {
		return oldTotals, false, nil
	}

	nextTs := updatedUnixMs
	if nextTs <= oldTotals.UpdatedUnixMs {
		nextTs = oldTotals.UpdatedUnixMs + 1
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE sessions
SET edit_diff_additions = ?,
	edit_diff_deletions = ?,
	edit_diff_files = ?,
	edit_diff_updated_unix_ms = ?
WHERE session_id = ?`,
		int64(newAdd), int64(newDel), int64(newFiles), nextTs, sessionID,
	); err != nil {
		return contracts.SessionEditDiffTotals{}, false, fmt.Errorf("persist session edit diff totals %q: %w", sessionID, err)
	}

	return contracts.SessionEditDiffTotals{
		Additions:     newAdd,
		Deletions:     newDel,
		FilesChanged:  newFiles,
		UpdatedUnixMs: nextTs,
	}, true, nil
}

func countActiveEditedFilesInRepoTx(ctx context.Context, q queryRower, repoRoot string) (int, error) {
	var n int
	if err := q.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM session_edited_files WHERE repo_root = ? AND status = 'active'`,
		repoRoot,
	).Scan(&n); err != nil {
		return 0, fmt.Errorf("count active edited files in repo %q: %w", repoRoot, err)
	}
	return n, nil
}

func scanEditedFileRecord(s rowScanner) (contracts.SessionEditedFileRecord, error) {
	var (
		rec       contracts.SessionEditedFileRecord
		statusStr string
		sourceStr string
		additions int64
		deletions int64
		isBinary  int64
	)
	err := s.Scan(
		&rec.SessionID, &rec.RepoRoot, &rec.RelPath, &rec.MountKey, &statusStr, &sourceStr,
		&rec.BaseHeadSHA, &rec.BaseHeadBlobSHA, &rec.BaseBlobSHA, &rec.BasePinnedRef,
		&rec.LastEditedBlobSHA, &rec.LastVerifiedBlobSHA, &additions, &deletions,
		&isBinary, &rec.FirstEditedUnixMs, &rec.LastEditedUnixMs, &rec.LastTurnID, &rec.SettledUnixMs,
	)
	if err != nil {
		return contracts.SessionEditedFileRecord{}, err
	}
	rec.Status = contracts.SessionEditedFileStatus(statusStr)
	rec.BaseSource = contracts.SessionEditedBaseSource(sourceStr)
	if additions > 0 {
		rec.LastAdditions = uint32(additions)
	}
	if deletions > 0 {
		rec.LastDeletions = uint32(deletions)
	}
	rec.IsBinary = isBinary != 0
	return rec, nil
}

func scanEditedFileRows(rows *sql.Rows) ([]contracts.SessionEditedFileRecord, error) {
	defer func() { _ = rows.Close() }()
	var out []contracts.SessionEditedFileRecord
	for rows.Next() {
		rec, err := scanEditedFileRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func scanStringColumnRows(rows *sql.Rows) ([]string, error) {
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var val string
		if err := rows.Scan(&val); err != nil {
			return nil, err
		}
		out = append(out, val)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
