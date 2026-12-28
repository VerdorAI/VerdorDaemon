package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出虚拟工作区预设仓储方法（design/0051）
// ==============================

// ListWorkspacePresets 用单条查询读取完整清单，避免并发更新混入不同版本的成员。
func (s *SQLiteStore) ListWorkspacePresets(ctx context.Context) ([]*contracts.WorkspacePresetRecord, error) {
	return s.queryWorkspacePresets(ctx, "")
}

// GetWorkspacePreset 按 ID 读取预设，不过滤已移出登记的成员。
func (s *SQLiteStore) GetWorkspacePreset(ctx context.Context, id string) (*contracts.WorkspacePresetRecord, error) {
	if id == "" {
		return nil, contracts.ErrInvalidArgument
	}
	records, err := s.queryWorkspacePresets(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, contracts.ErrNotFound
	}
	return records[0], nil
}

func (s *SQLiteStore) queryWorkspacePresets(ctx context.Context, id string) ([]*contracts.WorkspacePresetRecord, error) {
	query := `SELECT p.workspace_id,p.name,p.description,p.pinned,p.revision,p.created_unix_ms,p.updated_unix_ms,m.repo_id
 FROM workspace_presets p LEFT JOIN workspace_preset_members m ON p.workspace_id=m.workspace_id`
	var args []any
	if id != "" {
		query += " WHERE p.workspace_id=?"
		args = append(args, id)
	}
	rows, err := s.sqlDB.QueryContext(ctx, query+" ORDER BY p.name_key,p.workspace_id,m.sort_order", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	records := make([]*contracts.WorkspacePresetRecord, 0)
	var current *contracts.WorkspacePresetRecord
	for rows.Next() {
		var rec contracts.WorkspacePresetRecord
		var pinnedInt int
		var repoID sql.NullString
		if err := rows.Scan(&rec.WorkspaceID, &rec.Name, &rec.Description, &pinnedInt, &rec.Revision, &rec.CreatedUnixMs, &rec.UpdatedUnixMs, &repoID); err != nil {
			return nil, err
		}
		rec.Pinned = pinnedInt != 0
		if current == nil || current.WorkspaceID != rec.WorkspaceID {
			rec.RepoIDs = []string{}
			current = &rec
			records = append(records, current)
		}
		if repoID.Valid {
			current.RepoIDs = append(current.RepoIDs, repoID.String)
		}
	}
	return records, rows.Err()
}

// SaveWorkspacePreset 在单写者事务内比较版本并原子替换名称、描述、置顶态与有序成员（允许 0 成员空草稿）。
func (s *SQLiteStore) SaveWorkspacePreset(ctx context.Context, rec contracts.WorkspacePresetRecord, expectedRevision uint64) (*contracts.WorkspacePresetRecord, error) {
	if rec.WorkspaceID == "" || rec.Name == "" {
		return nil, contracts.ErrInvalidArgument
	}
	if rec.RepoIDs == nil {
		rec.RepoIDs = []string{}
	} else {
		rec.RepoIDs = append([]string{}, rec.RepoIDs...)
	}
	pinnedInt := 0
	if rec.Pinned {
		pinnedInt = 1
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	key := strings.ToLower(rec.Name)
	if expectedRevision == 0 {
		rec.CreatedUnixMs = rec.UpdatedUnixMs
		rec.Revision = 1
		_, err = tx.ExecContext(ctx, `INSERT INTO workspace_presets(workspace_id,name,name_key,description,pinned,revision,created_unix_ms,updated_unix_ms)
 VALUES(?,?,?,?,?,1,?,?)`, rec.WorkspaceID, rec.Name, key, rec.Description, pinnedInt, rec.CreatedUnixMs, rec.UpdatedUnixMs)
	} else {
		if err = checkPresetRevision(ctx, tx, rec.WorkspaceID, expectedRevision); err != nil {
			return nil, err
		}
		err = tx.QueryRowContext(ctx, `UPDATE workspace_presets SET name=?,name_key=?,description=?,pinned=?,revision=revision+1,updated_unix_ms=?
 WHERE workspace_id=? RETURNING revision,created_unix_ms`, rec.Name, key, rec.Description, pinnedInt, rec.UpdatedUnixMs, rec.WorkspaceID).Scan(&rec.Revision, &rec.CreatedUnixMs)
	}
	if err != nil {
		if isUniqueConstraintError(err) && strings.Contains(err.Error(), "workspace_presets.name_key") {
			return nil, contracts.ErrWorkspacePresetNameTaken
		}
		return nil, err
	}
	if expectedRevision != 0 {
		if _, err = tx.ExecContext(ctx, `DELETE FROM workspace_preset_members WHERE workspace_id=?`, rec.WorkspaceID); err != nil {
			return nil, err
		}
	}
	for i, id := range rec.RepoIDs {
		result, err := tx.ExecContext(ctx, `INSERT INTO workspace_preset_members(workspace_id,repo_id,sort_order)
 SELECT ?,repo_id,? FROM registered_repos WHERE repo_id=?`, rec.WorkspaceID, i, id)
		if isUniqueConstraintError(err) {
			return nil, fmt.Errorf("%w: duplicate repo_id %q", contracts.ErrInvalidArgument, id)
		}
		if err != nil {
			return nil, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, fmt.Errorf("%w: repo_id %q is not registered", contracts.ErrPreconditionFailed, id)
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &rec, nil
}

// ==============================
// 私有虚拟工作区预设查询与版本核验辅助
// ==============================

func checkPresetRevision(ctx context.Context, tx *sql.Tx, id string, expected uint64) error {
	var revision uint64
	err := tx.QueryRowContext(ctx, `SELECT revision FROM workspace_presets WHERE workspace_id=?`, id).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		return contracts.ErrNotFound
	}
	if err != nil {
		return err
	}
	if revision != expected {
		return contracts.ErrWorkspacePresetConflict
	}
	return nil
}

// DeleteWorkspacePreset 按版本删除预设，由外键级联删除本组成员关系。
func (s *SQLiteStore) DeleteWorkspacePreset(ctx context.Context, id string, expectedRevision uint64) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err = checkPresetRevision(ctx, tx, id, expectedRevision); errors.Is(err, contracts.ErrNotFound) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM workspace_presets WHERE workspace_id=?`, id); err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
