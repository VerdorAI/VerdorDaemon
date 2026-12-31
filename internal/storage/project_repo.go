package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出项目库（registered_repos）仓储方法
// ==============================

// CreateRegisteredRepo 在单写者互斥保护下插入一条受管项目库登记记录。
// rec 为 nil 或 RepoID / DisplayName / OriginRootPath / NormalizedPathKey 任一为空时返回 [contracts.ErrInvalidArgument]；
// 主键或 normalized_path_key 冲突时返回 [contracts.ErrAlreadyExists]。
func (s *SQLiteStore) CreateRegisteredRepo(ctx context.Context, rec *contracts.RegisteredRepoRecord) error {
	if rec == nil ||
		strings.TrimSpace(rec.RepoID) == "" ||
		strings.TrimSpace(rec.DisplayName) == "" ||
		strings.TrimSpace(rec.OriginRootPath) == "" ||
		strings.TrimSpace(rec.NormalizedPathKey) == "" {
		return fmt.Errorf("%w: repo_id, display_name, origin_root_path and normalized_path_key are required", contracts.ErrInvalidArgument)
	}

	tagsJSON, err := marshalStringSlice(rec.Tags)
	if err != nil {
		return err
	}
	gitMetaJSON, err := marshalRepoGitMeta(rec.GitMeta)
	if err != nil {
		return err
	}

	now := time.Now().UnixMilli()
	created := rec.CreatedUnixMs
	if created <= 0 {
		created = now
	}
	updated := rec.UpdatedUnixMs
	if updated <= 0 {
		updated = created
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO registered_repos (
	repo_id, display_name, origin_root_path, normalized_path_key,
	description, tags_json, created_unix_ms, updated_unix_ms,
	git_meta_json, icon_source
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		strings.TrimSpace(rec.RepoID),
		strings.TrimSpace(rec.DisplayName),
		rec.OriginRootPath,
		rec.NormalizedPathKey,
		rec.Description,
		tagsJSON,
		created,
		updated,
		gitMetaJSON,
		strings.TrimSpace(rec.IconSource),
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: registered repo %q (%s) already exists", contracts.ErrAlreadyExists, rec.RepoID, rec.NormalizedPathKey)
		}
		return fmt.Errorf("insert registered_repo %q: %w", rec.RepoID, err)
	}
	rec.Revision = 1
	return nil
}

// GetRegisteredRepo 按 repoID 查询单条已登记项目库记录并装配全局标签投影；不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetRegisteredRepo(ctx context.Context, repoID string) (*contracts.RegisteredRepoRecord, error) {
	if strings.TrimSpace(repoID) == "" {
		return nil, fmt.Errorf("%w: repo_id is required", contracts.ErrInvalidArgument)
	}
	row := s.sqlDB.QueryRowContext(ctx, selectRegisteredRepoColumns+` FROM registered_repos WHERE repo_id = ?`, strings.TrimSpace(repoID))
	rec, err := scanRegisteredRepoRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: registered repo %q", contracts.ErrNotFound, repoID)
		}
		return nil, fmt.Errorf("get registered_repo %q: %w", repoID, err)
	}
	if err := hydrateRegisteredReposTags(ctx, s.sqlDB, []*contracts.RegisteredRepoRecord{rec}); err != nil {
		return nil, err
	}
	return rec, nil
}

// GetRegisteredRepoByNormalizedKey 按跨平台规范化比对键查询已登记项目库并装配全局标签投影；不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetRegisteredRepoByNormalizedKey(ctx context.Context, normalizedKey string) (*contracts.RegisteredRepoRecord, error) {
	if strings.TrimSpace(normalizedKey) == "" {
		return nil, fmt.Errorf("%w: normalized_path_key is required", contracts.ErrInvalidArgument)
	}
	row := s.sqlDB.QueryRowContext(ctx, selectRegisteredRepoColumns+` FROM registered_repos WHERE normalized_path_key = ?`, normalizedKey)
	rec, err := scanRegisteredRepoRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: registered repo key %q", contracts.ErrNotFound, normalizedKey)
		}
		return nil, fmt.Errorf("get registered_repo by key %q: %w", normalizedKey, err)
	}
	if err := hydrateRegisteredReposTags(ctx, s.sqlDB, []*contracts.RegisteredRepoRecord{rec}); err != nil {
		return nil, err
	}
	return rec, nil
}

// ListRegisteredRepos 按更新时间倒序、名称升序列举项目库条目并批量装配全局标签投影；
// query 非空时按名称、路径、描述与标签做不区分大小写子串过滤。
func (s *SQLiteStore) ListRegisteredRepos(ctx context.Context, query string) ([]*contracts.RegisteredRepoRecord, error) {
	q := strings.TrimSpace(query)
	var (
		rows *sql.Rows
		err  error
	)
	if q == "" {
		rows, err = s.sqlDB.QueryContext(ctx, selectRegisteredRepoColumns+` FROM registered_repos ORDER BY updated_unix_ms DESC, display_name ASC`)
	} else {
		pattern := "%" + strings.ToLower(q) + "%"
		rows, err = s.sqlDB.QueryContext(ctx, selectRegisteredRepoColumns+`
FROM registered_repos
WHERE LOWER(display_name) LIKE ?
   OR LOWER(origin_root_path) LIKE ?
   OR LOWER(description) LIKE ?
   OR LOWER(tags_json) LIKE ?
ORDER BY updated_unix_ms DESC, display_name ASC`,
			pattern, pattern, pattern, pattern,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("list registered_repos: %w", err)
	}

	var out []*contracts.RegisteredRepoRecord
	for rows.Next() {
		rec, scanErr := scanRegisteredRepoRecord(rows)
		if scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate registered_repos: %w", err)
	}
	// 单连接池下须先关闭外层游标，再执行批量标签装配查询，防止连接死锁。
	_ = rows.Close()

	if err := hydrateRegisteredReposTags(ctx, s.sqlDB, out); err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateRegisteredRepo 按读取版本更新项目库记录；旧客户端由 Manager 补入当前版本。
func (s *SQLiteStore) UpdateRegisteredRepo(ctx context.Context, rec *contracts.RegisteredRepoRecord) error {
	if rec == nil || strings.TrimSpace(rec.RepoID) == "" ||
		strings.TrimSpace(rec.DisplayName) == "" ||
		strings.TrimSpace(rec.OriginRootPath) == "" ||
		strings.TrimSpace(rec.NormalizedPathKey) == "" {
		return fmt.Errorf("%w: repo_id, display_name, origin_root_path and normalized_path_key are required", contracts.ErrInvalidArgument)
	}

	tagsJSON, err := marshalStringSlice(rec.Tags)
	if err != nil {
		return err
	}
	updated := rec.UpdatedUnixMs
	if updated <= 0 {
		updated = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var revision uint64
	err = s.sqlDB.QueryRowContext(ctx, `
UPDATE registered_repos SET
	revision = revision + 1,
	display_name = ?,
	origin_root_path = ?,
	normalized_path_key = ?,
	description = ?,
	tags_json = ?,
	updated_unix_ms = ?
WHERE repo_id = ? AND revision = ? RETURNING revision`,
		strings.TrimSpace(rec.DisplayName),
		rec.OriginRootPath,
		rec.NormalizedPathKey,
		rec.Description,
		tagsJSON,
		updated,
		strings.TrimSpace(rec.RepoID), rec.Revision,
	).Scan(&revision)
	if errors.Is(err, sql.ErrNoRows) {
		return s.repoWriteMiss(ctx, rec.RepoID)
	}
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: normalized_path_key %q already registered", contracts.ErrAlreadyExists, rec.NormalizedPathKey)
		}
		return fmt.Errorf("update registered_repo %q: %w", rec.RepoID, err)
	}
	rec.Revision = revision
	return nil
}

func (s *SQLiteStore) repoWriteMiss(ctx context.Context, id string) error {
	if _, err := s.GetRegisteredRepo(ctx, id); err != nil {
		return err
	}
	return fmt.Errorf("%w: registered repo revision changed", contracts.ErrPreconditionFailed)
}

// RenameRegisteredRepo 按确认版本只改展示名，并返回同一条 SQL 写入的快照（附带全局标签投影）。
func (s *SQLiteStore) RenameRegisteredRepo(ctx context.Context, id string, revision uint64, name string, nowMs int64) (*contracts.RegisteredRepoRecord, error) {
	if revision == 0 || strings.TrimSpace(name) == "" {
		return nil, contracts.ErrInvalidArgument
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	rec, err := scanRegisteredRepoRecord(s.sqlDB.QueryRowContext(ctx, `
UPDATE registered_repos SET display_name=?, revision=revision+1, updated_unix_ms=?
WHERE repo_id=? AND revision=? RETURNING `+registeredRepoColumns, name, nowMs, id, revision))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, s.repoWriteMiss(ctx, id)
	}
	if err != nil {
		return nil, err
	}
	if err := hydrateRegisteredReposTags(ctx, s.sqlDB, []*contracts.RegisteredRepoRecord{rec}); err != nil {
		return nil, err
	}
	return rec, nil
}

// FillRepoDescription 只补登记时仍为空的描述；旧任务或记录已删除返回 false。
func (s *SQLiteStore) FillRepoDescription(ctx context.Context, id string, revision uint64, description string, nowMs int64) (bool, error) {
	if revision == 0 || strings.TrimSpace(description) == "" {
		return false, contracts.ErrInvalidArgument
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE registered_repos SET description=?, revision=revision+1, updated_unix_ms=?
WHERE repo_id=? AND revision=? AND trim(description)=''`, description, nowMs, id, revision)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// UpdateRegisteredRepoMetadata 仅刷新项目探测到的 .git 元数据与图标来源，不递增用户编辑 revision。
func (s *SQLiteStore) UpdateRegisteredRepoMetadata(
	ctx context.Context,
	repoID string,
	gitMeta *contracts.RepoGitMeta,
	iconSource string,
) error {
	repoID = strings.TrimSpace(repoID)
	if repoID == "" {
		return fmt.Errorf("%w: repo_id is required", contracts.ErrInvalidArgument)
	}
	gitMetaJSON, err := marshalRepoGitMeta(gitMeta)
	if err != nil {
		return err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE registered_repos
SET git_meta_json = ?, icon_source = ?
WHERE repo_id = ?`,
		gitMetaJSON,
		strings.TrimSpace(iconSource),
		repoID,
	)
	if err != nil {
		return fmt.Errorf("update registered_repo metadata %q: %w", repoID, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: registered repo %q", contracts.ErrNotFound, repoID)
	}
	return nil
}

// DeleteRegisteredRepo 从项目库移除指定记录；不级联修改历史 project_mounts，保障历史路径回放完整。
func (s *SQLiteStore) DeleteRegisteredRepo(ctx context.Context, repoID string) error {
	if strings.TrimSpace(repoID) == "" {
		return fmt.Errorf("%w: repo_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `DELETE FROM registered_repos WHERE repo_id = ?`, strings.TrimSpace(repoID))
	if err != nil {
		return fmt.Errorf("delete registered_repo %q: %w", repoID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: registered repo %q", contracts.ErrNotFound, repoID)
	}
	return nil
}

// GetRepoTags 按绑定创建时间升序返回指定项目的全局标签投影列表（design/0082）。
func (s *SQLiteStore) GetRepoTags(ctx context.Context, repoID string) ([]*contracts.RepoTagRefRecord, error) {
	rid := strings.TrimSpace(repoID)
	if rid == "" {
		return nil, fmt.Errorf("%w: repo_id is required", contracts.ErrInvalidArgument)
	}
	return queryRepoTagRefs(ctx, s.sqlDB, rid)
}

// ReplaceRepoTags 在单事务内将指定已登记项目的全局标签绑定替换为 tagIDs（上限 [contracts.MaxRepoTags] = 12），
// 保留交集绑定的原创建时间戳，并同事务刷新 registered_repos.tags_json 镜像（design/0082）。
func (s *SQLiteStore) ReplaceRepoTags(ctx context.Context, repoID string, tagIDs []string) ([]*contracts.RepoTagRefRecord, error) {
	rid := strings.TrimSpace(repoID)
	if rid == "" {
		return nil, fmt.Errorf("%w: repo_id is required", contracts.ErrInvalidArgument)
	}
	uniqueIDs := utility.UniqueTrimmed(tagIDs...)
	if len(uniqueIDs) > contracts.MaxRepoTags {
		return nil, fmt.Errorf("%w: repo cannot have more than %d tags", contracts.ErrInvalidArgument, contracts.MaxRepoTags)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin replace repo tags tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ensureRegisteredRepoExistsTx(ctx, tx, rid); err != nil {
		return nil, err
	}

	defsByID, err := loadTagDefinitionsByIDsTx(ctx, tx, uniqueIDs)
	if err != nil {
		return nil, err
	}
	for _, tid := range uniqueIDs {
		if _, ok := defsByID[tid]; !ok {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
		}
	}

	existing, err := queryRepoTagRefs(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	existingSet := make(map[string]struct{}, len(existing))
	for _, ref := range existing {
		existingSet[ref.TagID] = struct{}{}
	}
	desiredSet := make(map[string]struct{}, len(uniqueIDs))
	for _, tid := range uniqueIDs {
		desiredSet[tid] = struct{}{}
	}

	for _, ref := range existing {
		if _, keep := desiredSet[ref.TagID]; !keep {
			if _, err := tx.ExecContext(ctx, `DELETE FROM repo_tag_bindings WHERE repo_id = ? AND tag_id = ?`, rid, ref.TagID); err != nil {
				return nil, fmt.Errorf("delete repo tag binding %q/%q: %w", rid, ref.TagID, err)
			}
		}
	}

	now := time.Now().UnixMilli()
	for i, tid := range uniqueIDs {
		if _, exists := existingSet[tid]; exists {
			continue
		}
		ts := now + int64(i)
		if _, err := tx.ExecContext(ctx, `
INSERT INTO repo_tag_bindings (repo_id, tag_id, created_unix_ms)
VALUES (?, ?, ?)`, rid, tid, ts); err != nil {
			return nil, fmt.Errorf("insert repo tag binding %q/%q: %w", rid, tid, err)
		}
	}

	if err := syncReposTagsJSONTx(ctx, tx, []string{rid}); err != nil {
		return nil, err
	}
	refs, err := queryRepoTagRefs(ctx, tx, rid)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit replace repo tags tx: %w", err)
	}
	return refs, nil
}

// BatchUpdateRepoTags 在单事务内对一批已登记项目（上限 [contracts.MaxBatchTargets] = 200）批量追加或移除全局标签，
// 超过单项目 [contracts.MaxRepoTags]（12）上限时跳过追加并计数，并同事务刷新受影响项目的 registered_repos.tags_json 镜像（design/0082）。
func (s *SQLiteStore) BatchUpdateRepoTags(
	ctx context.Context,
	repoIDs, addTagIDs, removeTagIDs []string,
) (*contracts.BatchUpdateRepoTagsResult, error) {
	uniqueRepos := utility.UniqueTrimmed(repoIDs...)
	if len(uniqueRepos) == 0 {
		return nil, fmt.Errorf("%w: repo_ids is required", contracts.ErrInvalidArgument)
	}
	if len(uniqueRepos) > contracts.MaxBatchTargets {
		return nil, fmt.Errorf("%w: repo_ids exceeds maximum batch size of %d", contracts.ErrInvalidArgument, contracts.MaxBatchTargets)
	}

	uniqueAdd := utility.UniqueTrimmed(addTagIDs...)
	uniqueRemove := utility.UniqueTrimmed(removeTagIDs...)
	addSet := make(map[string]struct{}, len(uniqueAdd))
	for _, tid := range uniqueAdd {
		addSet[tid] = struct{}{}
	}
	removeSet := make(map[string]struct{}, len(uniqueRemove))
	for _, tid := range uniqueRemove {
		if _, alsoAdd := addSet[tid]; !alsoAdd {
			removeSet[tid] = struct{}{}
		}
	}
	if len(uniqueAdd) == 0 && len(removeSet) == 0 {
		return &contracts.BatchUpdateRepoTagsResult{}, nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin batch update repo tags tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	defsByID, err := loadTagDefinitionsByIDsTx(ctx, tx, uniqueAdd)
	if err != nil {
		return nil, err
	}
	for _, tid := range uniqueAdd {
		if _, ok := defsByID[tid]; !ok {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
		}
	}

	res := &contracts.BatchUpdateRepoTagsResult{}
	now := time.Now().UnixMilli()

	for _, rid := range uniqueRepos {
		if err := ensureRegisteredRepoExistsTx(ctx, tx, rid); err != nil {
			if errors.Is(err, contracts.ErrNotFound) {
				continue
			}
			return nil, err
		}

		existing, err := queryRepoTagRefs(ctx, tx, rid)
		if err != nil {
			return nil, err
		}
		remainingSet := make(map[string]struct{}, len(existing))
		var toRemove []string
		for _, ref := range existing {
			if _, rm := removeSet[ref.TagID]; rm {
				toRemove = append(toRemove, ref.TagID)
			} else {
				remainingSet[ref.TagID] = struct{}{}
			}
		}

		var toAdd []string
		for _, tid := range uniqueAdd {
			if _, exists := remainingSet[tid]; !exists {
				toAdd = append(toAdd, tid)
			}
		}

		if len(remainingSet)+len(toAdd) > contracts.MaxRepoTags {
			res.SkippedLimitCount++
			toAdd = nil
		}

		for _, tid := range toRemove {
			if _, err := tx.ExecContext(ctx, `DELETE FROM repo_tag_bindings WHERE repo_id = ? AND tag_id = ?`, rid, tid); err != nil {
				return nil, fmt.Errorf("batch delete repo tag binding %q/%q: %w", rid, tid, err)
			}
		}
		for i, tid := range toAdd {
			ts := now + int64(i)
			if _, err := tx.ExecContext(ctx, `
INSERT INTO repo_tag_bindings (repo_id, tag_id, created_unix_ms)
VALUES (?, ?, ?)`, rid, tid, ts); err != nil {
				return nil, fmt.Errorf("batch insert repo tag binding %q/%q: %w", rid, tid, err)
			}
		}

		if len(toRemove) > 0 || len(toAdd) > 0 {
			res.UpdatedCount++
			res.UpdatedRepoIDs = append(res.UpdatedRepoIDs, rid)
		}
	}

	if err := syncReposTagsJSONTx(ctx, tx, res.UpdatedRepoIDs); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit batch update repo tags tx: %w", err)
	}
	return res, nil
}

// ==============================
// 导出虚拟项目（projects）仓储方法
// ==============================

// CreateProject 插入一条新的虚拟项目记录；主键或 project_hash 冲突时返回 [contracts.ErrAlreadyExists]。
func (s *SQLiteStore) CreateProject(ctx context.Context, rec *contracts.ProjectRecord) error {
	if rec == nil ||
		strings.TrimSpace(rec.ProjectID) == "" ||
		strings.TrimSpace(rec.ProjectHash) == "" ||
		strings.TrimSpace(rec.ProjectionDir) == "" {
		return fmt.Errorf("%w: project_id, project_hash and projection_dir are required", contracts.ErrInvalidArgument)
	}

	layoutMode := strings.TrimSpace(rec.LayoutMode)
	if layoutMode == "" {
		layoutMode = contracts.ProjectLayoutEmpty
	}
	now := time.Now().UnixMilli()
	created := rec.CreatedUnixMs
	if created <= 0 {
		created = now
	}
	updated := rec.UpdatedUnixMs
	if updated <= 0 {
		updated = created
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	_, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO projects (
	project_id, project_hash, display_name, layout_mode, projection_dir,
	created_unix_ms, updated_unix_ms, archived_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		strings.TrimSpace(rec.ProjectID),
		strings.TrimSpace(rec.ProjectHash),
		rec.DisplayName,
		layoutMode,
		rec.ProjectionDir,
		created,
		updated,
		rec.ArchivedUnixMs,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: project %q (hash %q) already exists", contracts.ErrAlreadyExists, rec.ProjectID, rec.ProjectHash)
		}
		return fmt.Errorf("insert project %q: %w", rec.ProjectID, err)
	}
	return nil
}

// GetProject 按 projectID 查询单条虚拟项目记录；不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetProject(ctx context.Context, projectID string) (*contracts.ProjectRecord, error) {
	if strings.TrimSpace(projectID) == "" {
		return nil, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	row := s.readPool().QueryRowContext(ctx, selectProjectColumns+` FROM projects WHERE project_id = ?`, strings.TrimSpace(projectID))
	rec, err := scanProjectRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: project %q", contracts.ErrNotFound, projectID)
		}
		return nil, fmt.Errorf("get project %q: %w", projectID, err)
	}
	return rec, nil
}

// GetProjectByHash 按 16 位 projectHash 查询单条虚拟项目记录；不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetProjectByHash(ctx context.Context, projectHash string) (*contracts.ProjectRecord, error) {
	if strings.TrimSpace(projectHash) == "" {
		return nil, fmt.Errorf("%w: project_hash is required", contracts.ErrInvalidArgument)
	}
	row := s.readPool().QueryRowContext(ctx, selectProjectColumns+` FROM projects WHERE project_hash = ?`, strings.TrimSpace(projectHash))
	rec, err := scanProjectRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: project hash %q", contracts.ErrNotFound, projectHash)
		}
		return nil, fmt.Errorf("get project by hash %q: %w", projectHash, err)
	}
	return rec, nil
}

// ListProjects 按 updated_unix_ms 倒序、created_unix_ms 倒序分页列举虚拟项目列表并返回匹配总行数。
func (s *SQLiteStore) ListProjects(ctx context.Context, includeArchived bool, limit, offset uint32) ([]*contracts.ProjectRecord, uint32, error) {
	where := ""
	if !includeArchived {
		where = ` WHERE archived_unix_ms = 0`
	}

	tx, err := s.readPool().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, 0, fmt.Errorf("begin list projects read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var total int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM projects`+where).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count projects: %w", err)
	}

	listSQL := selectProjectColumns + ` FROM projects` + where + ` ORDER BY updated_unix_ms DESC, created_unix_ms DESC`
	var args []any
	if limit > 0 {
		listSQL += ` LIMIT ? OFFSET ?`
		args = append(args, limit, offset)
	} else if offset > 0 {
		listSQL += ` LIMIT -1 OFFSET ?`
		args = append(args, offset)
	}

	rows, err := tx.QueryContext(ctx, listSQL, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list projects: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ProjectRecord
	for rows.Next() {
		rec, scanErr := scanProjectRecord(rows)
		if scanErr != nil {
			return nil, 0, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate projects: %w", err)
	}
	return out, uint32(total), nil
}

// UpdateProject 更新虚拟项目名称、布局模式、归档时间戳与更新时间；目标不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) UpdateProject(ctx context.Context, rec *contracts.ProjectRecord) error {
	if rec == nil || strings.TrimSpace(rec.ProjectID) == "" {
		return fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	updated := rec.UpdatedUnixMs
	if updated <= 0 {
		updated = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE projects SET
	display_name = ?,
	layout_mode = ?,
	updated_unix_ms = ?,
	archived_unix_ms = ?
WHERE project_id = ?`,
		rec.DisplayName,
		rec.LayoutMode,
		updated,
		rec.ArchivedUnixMs,
		strings.TrimSpace(rec.ProjectID),
	)
	if err != nil {
		return fmt.Errorf("update project %q: %w", rec.ProjectID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: project %q", contracts.ErrNotFound, rec.ProjectID)
	}
	return nil
}

// DeleteProject 删除虚拟项目记录，并通过外键级联清理关联的 project_mounts 与 project_mount_revisions。
func (s *SQLiteStore) DeleteProject(ctx context.Context, projectID string) error {
	if strings.TrimSpace(projectID) == "" {
		return fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `DELETE FROM projects WHERE project_id = ?`, strings.TrimSpace(projectID))
	if err != nil {
		return fmt.Errorf("delete project %q: %w", projectID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: project %q", contracts.ErrNotFound, projectID)
	}
	return nil
}

// ==============================
// 导出挂载与修订历史（project_mounts / project_mount_revisions）仓储方法
// ==============================

// CreateProjectMount 在单写者事务内插入一条挂载记录及初始 attach 历史时间窗记录。
// 当同项目内存在活跃的相同 mount_alias 时返回 [contracts.ErrAlreadyExists]。
func (s *SQLiteStore) CreateProjectMount(ctx context.Context, rec *contracts.ProjectMountRecord, rev *contracts.ProjectMountRevisionRecord) error {
	if rec == nil ||
		strings.TrimSpace(rec.MountID) == "" ||
		strings.TrimSpace(rec.ProjectID) == "" ||
		strings.TrimSpace(rec.MountAlias) == "" ||
		strings.TrimSpace(rec.OriginRootPath) == "" ||
		strings.TrimSpace(rec.ActiveTargetPath) == "" {
		return fmt.Errorf("%w: mount_id, project_id, mount_alias, origin_root_path and active_target_path are required", contracts.ErrInvalidArgument)
	}

	status := strings.TrimSpace(rec.Status)
	if status == "" {
		status = contracts.MountStatusActive
	}
	mountKind := rec.NormalizedMountKind()
	attached := rec.AttachedUnixMs
	if attached <= 0 {
		attached = time.Now().UnixMilli()
	}
	isWorktreeInt := boolToInt(rec.IsWorktree)
	autoAttachInt := boolToInt(rec.AutoAttachNewWorktrees)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin create project_mount tx: %w", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	_, err = tx.ExecContext(ctx, `
INSERT INTO project_mounts (
	mount_id, project_id, repo_id, mount_alias, origin_root_path, active_target_path,
	active_worktree_branch, git_common_dir, is_worktree, sort_order, status,
	attached_unix_ms, detached_unix_ms,
	mount_kind, remote_url, clone_ref, clone_depth, parent_mount_id, auto_attach_new_worktrees
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		strings.TrimSpace(rec.MountID),
		strings.TrimSpace(rec.ProjectID),
		strings.TrimSpace(rec.RepoID),
		strings.TrimSpace(rec.MountAlias),
		rec.OriginRootPath,
		rec.ActiveTargetPath,
		rec.ActiveWorktreeBranch,
		rec.GitCommonDir,
		isWorktreeInt,
		rec.SortOrder,
		status,
		attached,
		rec.DetachedUnixMs,
		mountKind,
		strings.TrimSpace(rec.RemoteURL),
		strings.TrimSpace(rec.CloneRef),
		rec.CloneDepth,
		strings.TrimSpace(rec.ParentMountID),
		autoAttachInt,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: mount %q (alias %q) conflicts", contracts.ErrAlreadyExists, rec.MountID, rec.MountAlias)
		}
		return fmt.Errorf("insert project_mount %q: %w", rec.MountID, err)
	}

	if rev != nil {
		if err := insertMountRevisionTx(ctx, tx, rev, attached); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit create project_mount tx: %w", err)
	}
	tx = nil
	return nil
}

// GetProjectMount 按 mountID 查询单条挂载记录；不存在时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetProjectMount(ctx context.Context, mountID string) (*contracts.ProjectMountRecord, error) {
	if strings.TrimSpace(mountID) == "" {
		return nil, fmt.Errorf("%w: mount_id is required", contracts.ErrInvalidArgument)
	}
	row := s.readPool().QueryRowContext(ctx, selectProjectMountColumns+` FROM project_mounts WHERE mount_id = ?`, strings.TrimSpace(mountID))
	rec, err := scanProjectMountRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: project mount %q", contracts.ErrNotFound, mountID)
		}
		return nil, fmt.Errorf("get project_mount %q: %w", mountID, err)
	}
	return rec, nil
}

// ListProjectMounts 按 sort_order 升序、attached_unix_ms 升序返回指定虚拟项目的挂载记录。
func (s *SQLiteStore) ListProjectMounts(ctx context.Context, projectID string, includeDetached bool) ([]*contracts.ProjectMountRecord, error) {
	if strings.TrimSpace(projectID) == "" {
		return nil, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	query := selectProjectMountColumns + ` FROM project_mounts WHERE project_id = ?`
	if !includeDetached {
		query += ` AND status != 'detached'`
	}
	query += ` ORDER BY sort_order ASC, attached_unix_ms ASC`

	rows, err := s.readPool().QueryContext(ctx, query, strings.TrimSpace(projectID))
	if err != nil {
		return nil, fmt.Errorf("list project_mounts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ProjectMountRecord
	for rows.Next() {
		rec, scanErr := scanProjectMountRecord(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate project_mounts: %w", err)
	}
	return out, nil
}

// ListActiveProjectMounts 返回全库所有非 detached 状态的挂载记录，供启动或后台健康巡检使用。
func (s *SQLiteStore) ListActiveProjectMounts(ctx context.Context) ([]*contracts.ProjectMountRecord, error) {
	rows, err := s.readPool().QueryContext(ctx, selectProjectMountColumns+` FROM project_mounts WHERE status != 'detached' ORDER BY project_id ASC, sort_order ASC`)
	if err != nil {
		return nil, fmt.Errorf("list active project_mounts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ProjectMountRecord
	for rows.Next() {
		rec, scanErr := scanProjectMountRecord(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active project_mounts: %w", err)
	}
	return out, nil
}

// UpdateProjectMountTarget 在单写者事务内更新挂载的活跃物理路径、Worktree 分支与状态，
// 同时关闭该挂载当前开放的历史时间窗（effective_to_unix_ms = 0）并写入新的切换修订记录。
func (s *SQLiteStore) UpdateProjectMountTarget(
	ctx context.Context,
	mountID string,
	activeTargetPath string,
	activeWorktreeBranch string,
	gitCommonDir string,
	isWorktree bool,
	status string,
	updatedUnixMs int64,
	closePrevRevisionUnixMs int64,
	nextRev *contracts.ProjectMountRevisionRecord,
) error {
	if strings.TrimSpace(mountID) == "" || strings.TrimSpace(activeTargetPath) == "" {
		return fmt.Errorf("%w: mount_id and active_target_path are required", contracts.ErrInvalidArgument)
	}
	if status == "" {
		status = contracts.MountStatusActive
	}
	ts := updatedUnixMs
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}
	closeAt := closePrevRevisionUnixMs
	if closeAt <= 0 {
		closeAt = ts
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin update project_mount target tx: %w", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	res, err := tx.ExecContext(ctx, `
UPDATE project_mounts SET
	active_target_path = ?,
	active_worktree_branch = ?,
	git_common_dir = ?,
	is_worktree = ?,
	status = ?
WHERE mount_id = ?`,
		activeTargetPath,
		activeWorktreeBranch,
		gitCommonDir,
		boolToInt(isWorktree),
		status,
		strings.TrimSpace(mountID),
	)
	if err != nil {
		return fmt.Errorf("update project_mount target %q: %w", mountID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: project mount %q", contracts.ErrNotFound, mountID)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE project_mount_revisions SET effective_to_unix_ms = ?
WHERE mount_id = ? AND effective_to_unix_ms = 0`,
		closeAt, strings.TrimSpace(mountID),
	); err != nil {
		return fmt.Errorf("close previous mount revisions for %q: %w", mountID, err)
	}

	if nextRev != nil {
		if err := insertMountRevisionTx(ctx, tx, nextRev, closeAt); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit update project_mount target tx: %w", err)
	}
	tx = nil
	return nil
}

// UpdateProjectMountOptions 更新指定挂载的自动挂入后续新建 Worktree 选项开关（design/0105）。
func (s *SQLiteStore) UpdateProjectMountOptions(ctx context.Context, projectID, mountID string, autoAttachNewWorktrees bool) error {
	pid := strings.TrimSpace(projectID)
	mid := strings.TrimSpace(mountID)
	if pid == "" || mid == "" {
		return fmt.Errorf("%w: project_id and mount_id are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE project_mounts
SET auto_attach_new_worktrees = ?
WHERE project_id = ? AND mount_id = ? AND status != 'detached'`,
		boolToInt(autoAttachNewWorktrees), pid, mid,
	)
	if err != nil {
		return fmt.Errorf("update project_mount options %q/%q: %w", pid, mid, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: active project mount %q", contracts.ErrNotFound, mid)
	}
	return nil
}

// PromoteTempCloneMountTx 在单写者事务内将实体 temp_clone 挂载原子转正入项目库：
// 插入 registered_repos、可选绑定全局标签并同步 tags_json、升格 project_mounts 为 repo_link（清空临时克隆列）、
// 关闭旧修订窗口并追加 promote_temp_clone 修订记录（design/0105）。
func (s *SQLiteStore) PromoteTempCloneMountTx(
	ctx context.Context,
	repo *contracts.RegisteredRepoRecord,
	tagIDs []string,
	mountID string,
	originRootPath string,
	activeTargetPath string,
	gitCommonDir string,
	updatedUnixMs int64,
	closePrevRevisionUnixMs int64,
	promoteRev *contracts.ProjectMountRevisionRecord,
) error {
	mid := strings.TrimSpace(mountID)
	if repo == nil ||
		strings.TrimSpace(repo.RepoID) == "" ||
		strings.TrimSpace(repo.DisplayName) == "" ||
		strings.TrimSpace(repo.OriginRootPath) == "" ||
		strings.TrimSpace(repo.NormalizedPathKey) == "" ||
		mid == "" ||
		strings.TrimSpace(originRootPath) == "" ||
		strings.TrimSpace(activeTargetPath) == "" {
		return fmt.Errorf("%w: repo, mount_id, origin_root_path and active_target_path are required", contracts.ErrInvalidArgument)
	}

	uniqueTagIDs := utility.UniqueTrimmed(tagIDs...)
	if len(uniqueTagIDs) > contracts.MaxRepoTags {
		return fmt.Errorf("%w: repo cannot have more than %d tags", contracts.ErrInvalidArgument, contracts.MaxRepoTags)
	}

	tagsJSON, err := marshalStringSlice(repo.Tags)
	if err != nil {
		return err
	}
	gitMetaJSON, err := marshalRepoGitMeta(repo.GitMeta)
	if err != nil {
		return err
	}

	now := time.Now().UnixMilli()
	created := repo.CreatedUnixMs
	if created <= 0 {
		created = now
	}
	updated := updatedUnixMs
	if updated <= 0 {
		updated = now
	}
	closeAt := closePrevRevisionUnixMs
	if closeAt <= 0 {
		closeAt = updated
	}
	repoID := strings.TrimSpace(repo.RepoID)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin promote temp_clone tx: %w", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	_, err = tx.ExecContext(ctx, `
INSERT INTO registered_repos (
	repo_id, display_name, origin_root_path, normalized_path_key,
	description, tags_json, created_unix_ms, updated_unix_ms,
	git_meta_json, icon_source
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		repoID,
		strings.TrimSpace(repo.DisplayName),
		repo.OriginRootPath,
		repo.NormalizedPathKey,
		repo.Description,
		tagsJSON,
		created,
		updated,
		gitMetaJSON,
		strings.TrimSpace(repo.IconSource),
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: registered repo %q (%s) already exists", contracts.ErrAlreadyExists, repoID, repo.NormalizedPathKey)
		}
		return fmt.Errorf("insert promoted registered_repo %q: %w", repoID, err)
	}

	if len(uniqueTagIDs) > 0 {
		defsByID, loadErr := loadTagDefinitionsByIDsTx(ctx, tx, uniqueTagIDs)
		if loadErr != nil {
			return loadErr
		}
		for _, tid := range uniqueTagIDs {
			if _, ok := defsByID[tid]; !ok {
				return fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
			}
		}
		for i, tid := range uniqueTagIDs {
			if _, err := tx.ExecContext(ctx, `
INSERT INTO repo_tag_bindings (repo_id, tag_id, created_unix_ms)
VALUES (?, ?, ?)`, repoID, tid, updated+int64(i)); err != nil {
				return fmt.Errorf("insert promoted repo tag binding %q/%q: %w", repoID, tid, err)
			}
		}
		if err := syncReposTagsJSONTx(ctx, tx, []string{repoID}); err != nil {
			return err
		}
		refs, refErr := queryRepoTagRefs(ctx, tx, repoID)
		if refErr != nil {
			return refErr
		}
		repo.TagRefs = refs
		names := make([]string, 0, len(refs))
		for _, ref := range refs {
			names = append(names, ref.Name)
		}
		repo.Tags = names
	}

	res, err := tx.ExecContext(ctx, `
UPDATE project_mounts SET
	repo_id = ?,
	origin_root_path = ?,
	active_target_path = ?,
	active_worktree_branch = '',
	git_common_dir = ?,
	is_worktree = 0,
	status = 'active',
	mount_kind = 'repo_link',
	remote_url = '',
	clone_ref = '',
	clone_depth = 0
WHERE mount_id = ? AND mount_kind = 'temp_clone' AND status != 'detached'`,
		repoID,
		originRootPath,
		activeTargetPath,
		gitCommonDir,
		mid,
	)
	if err != nil {
		return fmt.Errorf("promote project_mount %q: %w", mid, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var existingKind, existingStatus string
		checkErr := tx.QueryRowContext(ctx, `SELECT mount_kind, status FROM project_mounts WHERE mount_id = ?`, mid).Scan(&existingKind, &existingStatus)
		if errors.Is(checkErr, sql.ErrNoRows) {
			return fmt.Errorf("%w: project mount %q", contracts.ErrNotFound, mid)
		}
		if checkErr != nil {
			return fmt.Errorf("inspect project_mount %q on promote miss: %w", mid, checkErr)
		}
		return fmt.Errorf("%w: project mount %q (kind=%s, status=%s) is not an active temp_clone", contracts.ErrPreconditionFailed, mid, existingKind, existingStatus)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE project_mount_revisions SET effective_to_unix_ms = ?
WHERE mount_id = ? AND effective_to_unix_ms = 0`,
		closeAt, mid,
	); err != nil {
		return fmt.Errorf("close mount revisions on promote %q: %w", mid, err)
	}

	if promoteRev != nil {
		if err := insertMountRevisionTx(ctx, tx, promoteRev, closeAt); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit promote temp_clone tx: %w", err)
	}
	tx = nil
	repo.Revision = 1
	return nil
}

// UpdateProjectMountStatus 更新指定挂载的健康状态字段（如 active / missing）。
func (s *SQLiteStore) UpdateProjectMountStatus(ctx context.Context, mountID, status string) error {
	if strings.TrimSpace(mountID) == "" || strings.TrimSpace(status) == "" {
		return fmt.Errorf("%w: mount_id and status are required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `UPDATE project_mounts SET status = ? WHERE mount_id = ?`, strings.TrimSpace(status), strings.TrimSpace(mountID))
	if err != nil {
		return fmt.Errorf("update project_mount status %q: %w", mountID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: project mount %q", contracts.ErrNotFound, mountID)
	}
	return nil
}

// DetachProjectMount 在单写者事务内将挂载标记为 detached、记录卸载时间、关闭开放时间窗并追加 detach 审计记录。
func (s *SQLiteStore) DetachProjectMount(ctx context.Context, mountID string, detachedUnixMs int64, detachRev *contracts.ProjectMountRevisionRecord) error {
	if strings.TrimSpace(mountID) == "" {
		return fmt.Errorf("%w: mount_id is required", contracts.ErrInvalidArgument)
	}
	ts := detachedUnixMs
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin detach project_mount tx: %w", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	res, err := tx.ExecContext(ctx, `
UPDATE project_mounts SET
	status = 'detached',
	detached_unix_ms = ?
WHERE mount_id = ? AND status != 'detached'`,
		ts, strings.TrimSpace(mountID),
	)
	if err != nil {
		return fmt.Errorf("detach project_mount %q: %w", mountID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: active project mount %q", contracts.ErrNotFound, mountID)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE project_mount_revisions SET effective_to_unix_ms = ?
WHERE mount_id = ? AND effective_to_unix_ms = 0`,
		ts, strings.TrimSpace(mountID),
	); err != nil {
		return fmt.Errorf("close mount revisions on detach %q: %w", mountID, err)
	}

	if detachRev != nil {
		if detachRev.EffectiveToUnixMs == 0 {
			detachRev.EffectiveToUnixMs = ts
		}
		if err := insertMountRevisionTx(ctx, tx, detachRev, ts); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit detach project_mount tx: %w", err)
	}
	tx = nil
	return nil
}

// ListProjectMountRevisions 按 effective_from_unix_ms 倒序返回指定虚拟项目的全部历史挂载修订时间窗。
func (s *SQLiteStore) ListProjectMountRevisions(ctx context.Context, projectID string) ([]*contracts.ProjectMountRevisionRecord, error) {
	if strings.TrimSpace(projectID) == "" {
		return nil, fmt.Errorf("%w: project_id is required", contracts.ErrInvalidArgument)
	}
	rows, err := s.readPool().QueryContext(ctx, selectMountRevisionColumns+`
FROM project_mount_revisions
WHERE project_id = ?
ORDER BY effective_from_unix_ms DESC, rowid DESC`,
		strings.TrimSpace(projectID),
	)
	if err != nil {
		return nil, fmt.Errorf("list project_mount_revisions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.ProjectMountRevisionRecord
	for rows.Next() {
		rec, scanErr := scanMountRevisionRecord(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate project_mount_revisions: %w", err)
	}
	return out, nil
}

// FindProjectMountRevisionAt 查询指定时间点 atUnixMs 在虚拟项目内生效的某 mount_alias 挂载历史窗口。
// 当 atUnixMs <= 0 时取该别名的最新非 detach 修订；未命中时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) FindProjectMountRevisionAt(ctx context.Context, projectID, mountAlias string, atUnixMs int64) (*contracts.ProjectMountRevisionRecord, error) {
	if strings.TrimSpace(projectID) == "" || strings.TrimSpace(mountAlias) == "" {
		return nil, fmt.Errorf("%w: project_id and mount_alias are required", contracts.ErrInvalidArgument)
	}

	var row *sql.Row
	rdb := s.readPool()
	if atUnixMs <= 0 {
		row = rdb.QueryRowContext(ctx, selectMountRevisionColumns+`
FROM project_mount_revisions
WHERE project_id = ? AND mount_alias = ? AND action != 'detach'
ORDER BY effective_from_unix_ms DESC, rowid DESC
LIMIT 1`,
			strings.TrimSpace(projectID), strings.TrimSpace(mountAlias),
		)
	} else {
		row = rdb.QueryRowContext(ctx, selectMountRevisionColumns+`
FROM project_mount_revisions
WHERE project_id = ?
  AND mount_alias = ?
  AND action != 'detach'
  AND effective_from_unix_ms <= ?
  AND (effective_to_unix_ms = 0 OR effective_to_unix_ms > ?)
ORDER BY effective_from_unix_ms DESC, rowid DESC
LIMIT 1`,
			strings.TrimSpace(projectID), strings.TrimSpace(mountAlias), atUnixMs, atUnixMs,
		)
	}

	rec, err := scanMountRevisionRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: mount revision for %s/%s at %d", contracts.ErrNotFound, projectID, mountAlias, atUnixMs)
		}
		return nil, fmt.Errorf("find project_mount_revision: %w", err)
	}
	return rec, nil
}

// ==============================
// 私有列常量、行扫描与事务辅助函数
// ==============================

const selectRegisteredRepoColumns = `SELECT ` + registeredRepoColumns
const registeredRepoColumns = `
	repo_id, display_name, origin_root_path, normalized_path_key,
	description, tags_json, created_unix_ms, updated_unix_ms, revision,
	git_meta_json, icon_source`

const selectProjectColumns = `SELECT
	project_id, project_hash, display_name, layout_mode, projection_dir,
	created_unix_ms, updated_unix_ms, archived_unix_ms`

const selectProjectMountColumns = `SELECT
	mount_id, project_id, repo_id, mount_alias, origin_root_path, active_target_path,
	active_worktree_branch, git_common_dir, is_worktree, sort_order, status,
	attached_unix_ms, detached_unix_ms,
	mount_kind, remote_url, clone_ref, clone_depth, parent_mount_id, auto_attach_new_worktrees`

const selectMountRevisionColumns = `SELECT
	revision_id, project_id, mount_id, mount_alias, target_path,
	worktree_branch, action, effective_from_unix_ms, effective_to_unix_ms`

func scanRegisteredRepoRecord(s rowScanner) (*contracts.RegisteredRepoRecord, error) {
	var (
		rec         contracts.RegisteredRepoRecord
		tagsJSON    string
		gitMetaJSON string
	)
	if err := s.Scan(
		&rec.RepoID,
		&rec.DisplayName,
		&rec.OriginRootPath,
		&rec.NormalizedPathKey,
		&rec.Description,
		&tagsJSON,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
		&rec.Revision,
		&gitMetaJSON,
		&rec.IconSource,
	); err != nil {
		return nil, err
	}
	if trimmed := strings.TrimSpace(tagsJSON); trimmed != "" && trimmed != "null" {
		if err := json.Unmarshal([]byte(trimmed), &rec.Tags); err != nil {
			return nil, fmt.Errorf("unmarshal tags_json: %w", err)
		}
	}
	if trimmed := strings.TrimSpace(gitMetaJSON); trimmed != "" && trimmed != "null" {
		var meta contracts.RepoGitMeta
		if err := json.Unmarshal([]byte(trimmed), &meta); err == nil {
			rec.GitMeta = &meta
		}
	}
	return &rec, nil
}

func marshalRepoGitMeta(meta *contracts.RepoGitMeta) (string, error) {
	if meta == nil {
		return "", nil
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return "", fmt.Errorf("marshal git_meta_json: %w", err)
	}
	return string(raw), nil
}

func scanProjectRecord(s rowScanner) (*contracts.ProjectRecord, error) {
	var rec contracts.ProjectRecord
	if err := s.Scan(
		&rec.ProjectID,
		&rec.ProjectHash,
		&rec.DisplayName,
		&rec.LayoutMode,
		&rec.ProjectionDir,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
		&rec.ArchivedUnixMs,
	); err != nil {
		return nil, err
	}
	return &rec, nil
}

func scanProjectMountRecord(s rowScanner) (*contracts.ProjectMountRecord, error) {
	var (
		rec        contracts.ProjectMountRecord
		isWorktree int
		autoAttach int
	)
	if err := s.Scan(
		&rec.MountID,
		&rec.ProjectID,
		&rec.RepoID,
		&rec.MountAlias,
		&rec.OriginRootPath,
		&rec.ActiveTargetPath,
		&rec.ActiveWorktreeBranch,
		&rec.GitCommonDir,
		&isWorktree,
		&rec.SortOrder,
		&rec.Status,
		&rec.AttachedUnixMs,
		&rec.DetachedUnixMs,
		&rec.MountKind,
		&rec.RemoteURL,
		&rec.CloneRef,
		&rec.CloneDepth,
		&rec.ParentMountID,
		&autoAttach,
	); err != nil {
		return nil, err
	}
	rec.IsWorktree = isWorktree != 0
	rec.AutoAttachNewWorktrees = autoAttach != 0
	rec.MountKind = rec.NormalizedMountKind()
	return &rec, nil
}

func scanMountRevisionRecord(s rowScanner) (*contracts.ProjectMountRevisionRecord, error) {
	var rec contracts.ProjectMountRevisionRecord
	if err := s.Scan(
		&rec.RevisionID,
		&rec.ProjectID,
		&rec.MountID,
		&rec.MountAlias,
		&rec.TargetPath,
		&rec.WorktreeBranch,
		&rec.Action,
		&rec.EffectiveFromUnixMs,
		&rec.EffectiveToUnixMs,
	); err != nil {
		return nil, err
	}
	return &rec, nil
}

func insertMountRevisionTx(ctx context.Context, tx *sql.Tx, rev *contracts.ProjectMountRevisionRecord, defaultTs int64) error {
	if rev == nil {
		return nil
	}
	if strings.TrimSpace(rev.RevisionID) == "" ||
		strings.TrimSpace(rev.ProjectID) == "" ||
		strings.TrimSpace(rev.MountID) == "" ||
		strings.TrimSpace(rev.MountAlias) == "" ||
		strings.TrimSpace(rev.TargetPath) == "" ||
		strings.TrimSpace(rev.Action) == "" {
		return fmt.Errorf("%w: revision_id, project_id, mount_id, mount_alias, target_path and action are required", contracts.ErrInvalidArgument)
	}
	from := rev.EffectiveFromUnixMs
	if from <= 0 {
		from = defaultTs
	}
	_, err := tx.ExecContext(ctx, `
INSERT INTO project_mount_revisions (
	revision_id, project_id, mount_id, mount_alias, target_path,
	worktree_branch, action, effective_from_unix_ms, effective_to_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		strings.TrimSpace(rev.RevisionID),
		strings.TrimSpace(rev.ProjectID),
		strings.TrimSpace(rev.MountID),
		strings.TrimSpace(rev.MountAlias),
		rev.TargetPath,
		rev.WorktreeBranch,
		strings.TrimSpace(rev.Action),
		from,
		rev.EffectiveToUnixMs,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: project mount revision %q already exists", contracts.ErrAlreadyExists, rev.RevisionID)
		}
		return fmt.Errorf("insert project_mount_revision %q: %w", rev.RevisionID, err)
	}
	return nil
}

func marshalStringSlice(items []string) (string, error) {
	if len(items) == 0 {
		return "[]", nil
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "", fmt.Errorf("marshal string slice: %w", err)
	}
	return string(raw), nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func ensureRegisteredRepoExistsTx(ctx context.Context, tx *sql.Tx, repoID string) error {
	var exists int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM registered_repos WHERE repo_id = ?`, repoID).Scan(&exists)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: registered repo %q", contracts.ErrNotFound, repoID)
		}
		return fmt.Errorf("check registered repo exists %q: %w", repoID, err)
	}
	return nil
}

func queryRepoTagRefs(ctx context.Context, q queryRower, repoID string) ([]*contracts.RepoTagRefRecord, error) {
	rows, err := q.QueryContext(ctx, `
SELECT b.tag_id, d.name, d.icon, d.color_token
FROM repo_tag_bindings b
INNER JOIN session_tag_definitions d ON d.tag_id = b.tag_id
WHERE b.repo_id = ?
ORDER BY b.created_unix_ms ASC, d.name ASC`, repoID)
	if err != nil {
		return nil, fmt.Errorf("query repo tag bindings %q: %w", repoID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.RepoTagRefRecord
	for rows.Next() {
		var ref contracts.RepoTagRefRecord
		if scanErr := rows.Scan(&ref.TagID, &ref.Name, &ref.Icon, &ref.ColorToken); scanErr != nil {
			return nil, scanErr
		}
		ref.Icon = contracts.NormalizeTagIcon(ref.Icon)
		ref.ColorToken = contracts.NormalizeTagColorToken(ref.ColorToken)
		out = append(out, &ref)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate repo tag bindings %q: %w", repoID, err)
	}
	return out, nil
}

// hydrateRegisteredReposTags 批量装配项目列表的 TagRefs，并在存在绑定记录时确保 Tags 与 TagRefs 名称列表严格同步。
func hydrateRegisteredReposTags(ctx context.Context, q queryRower, recs []*contracts.RegisteredRepoRecord) error {
	if len(recs) == 0 {
		return nil
	}
	ids := make([]string, 0, len(recs))
	byID := make(map[string]*contracts.RegisteredRepoRecord, len(recs))
	for _, r := range recs {
		if r == nil || strings.TrimSpace(r.RepoID) == "" {
			continue
		}
		if _, dup := byID[r.RepoID]; dup {
			continue
		}
		ids = append(ids, r.RepoID)
		byID[r.RepoID] = r
	}
	if len(ids) == 0 {
		return nil
	}

	inClause, args := buildInClause(ids)
	rows, err := q.QueryContext(ctx, `
SELECT b.repo_id, b.tag_id, d.name, d.icon, d.color_token
FROM repo_tag_bindings b
INNER JOIN session_tag_definitions d ON d.tag_id = b.tag_id
WHERE b.repo_id IN (`+inClause+`)
ORDER BY b.created_unix_ms ASC, d.name ASC`, args...)
	if err != nil {
		return fmt.Errorf("batch query repo tag bindings: %w", err)
	}
	refsByRepo := make(map[string][]*contracts.RepoTagRefRecord, len(ids))
	for rows.Next() {
		var (
			rid string
			ref contracts.RepoTagRefRecord
		)
		if scanErr := rows.Scan(&rid, &ref.TagID, &ref.Name, &ref.Icon, &ref.ColorToken); scanErr != nil {
			_ = rows.Close()
			return fmt.Errorf("scan batch repo tag binding: %w", scanErr)
		}
		ref.Icon = contracts.NormalizeTagIcon(ref.Icon)
		ref.ColorToken = contracts.NormalizeTagColorToken(ref.ColorToken)
		refsByRepo[rid] = append(refsByRepo[rid], &ref)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("iterate batch repo tag bindings: %w", err)
	}
	_ = rows.Close()

	for _, r := range recs {
		if r == nil {
			continue
		}
		refs := refsByRepo[r.RepoID]
		if len(refs) == 0 {
			r.TagRefs = nil
			continue
		}
		cloned := make([]*contracts.RepoTagRefRecord, 0, len(refs))
		names := make([]string, 0, len(refs))
		for _, ref := range refs {
			cp := *ref
			cloned = append(cloned, &cp)
			names = append(names, ref.Name)
		}
		r.TagRefs = cloned
		r.Tags = names
	}
	return nil
}
