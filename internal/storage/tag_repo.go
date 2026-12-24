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
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/google/uuid"
)

// ==============================
// 导出标签定义 CRUD 与批量管理仓储方法
// ==============================

const selectTagDefinitionsWithCountsSQL = `
SELECT
	d.tag_id,
	d.name,
	d.name_norm,
	d.icon,
	d.color_token,
	d.created_unix_ms,
	d.updated_unix_ms,
	COALESCE(sc.cnt, 0) AS session_count,
	COALESCE(rc.cnt, 0) AS repo_count
FROM session_tag_definitions d
LEFT JOIN (
	SELECT b.tag_id, COUNT(*) AS cnt
	FROM session_tag_bindings b
	INNER JOIN sessions s ON s.session_id = b.session_id
	WHERE s.archived_unix_ms = 0
	GROUP BY b.tag_id
) sc ON sc.tag_id = d.tag_id
LEFT JOIN (
	SELECT tag_id, COUNT(*) AS cnt
	FROM repo_tag_bindings
	GROUP BY tag_id
) rc ON rc.tag_id = d.tag_id`

// ListTagDefinitions 按创建时间升序返回全局所有标签定义，单 SQL 聚合活跃会话数（排除已归档）与项目绑定数（design/0082）。
func (s *SQLiteStore) ListTagDefinitions(ctx context.Context) ([]*contracts.TagDefinitionRecord, error) {
	rows, err := s.sqlDB.QueryContext(ctx, selectTagDefinitionsWithCountsSQL+`
ORDER BY d.created_unix_ms ASC, d.name ASC`)
	if err != nil {
		return nil, fmt.Errorf("list tag definitions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.TagDefinitionRecord
	for rows.Next() {
		rec, scanErr := scanTagDefinitionWithCounts(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tag definitions: %w", err)
	}
	return out, nil
}

// GetTagDefinition 按 tagID 查询单条标签定义（含活跃会话数与项目数）；tagID 为空返回 [contracts.ErrInvalidArgument]，不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetTagDefinition(ctx context.Context, tagID string) (*contracts.TagDefinitionRecord, error) {
	tid := strings.TrimSpace(tagID)
	if tid == "" {
		return nil, fmt.Errorf("%w: tag_id is required", contracts.ErrInvalidArgument)
	}
	rec, err := queryTagDefinitionWithCounts(ctx, s.sqlDB, "d.tag_id = ?", tid)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
		}
		return nil, err
	}
	return rec, nil
}

// GetTagDefinitionByName 按大小写不敏感的名称查询单条标签定义（含活跃会话数与项目数）；名称非法返回 [contracts.ErrInvalidArgument]，不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetTagDefinitionByName(ctx context.Context, name string) (*contracts.TagDefinitionRecord, error) {
	_, norm, err := contracts.NormalizeTagName(name)
	if err != nil {
		return nil, err
	}
	rec, err := queryTagDefinitionWithCounts(ctx, s.sqlDB, "d.name_norm = ?", norm)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, strings.TrimSpace(name))
		}
		return nil, err
	}
	return rec, nil
}

// UpsertTagDefinition 创建（TagID 为空）或更新（TagID 非空）一条全局标签定义。
// 名称自动 trim 并校验 1..16 rune；小写归一化防重名；icon 按 kebab-case 规范化兜底，color_token 按 6 色白名单兜底。
// 编辑改名时在同事务内同步刷新所有关联项目的 registered_repos.tags_json 镜像（design/0082）。
func (s *SQLiteStore) UpsertTagDefinition(ctx context.Context, rec *contracts.TagDefinitionRecord) (*contracts.TagDefinitionRecord, error) {
	if rec == nil {
		return nil, fmt.Errorf("%w: tag definition is required", contracts.ErrInvalidArgument)
	}
	display, norm, err := contracts.NormalizeTagName(rec.Name)
	if err != nil {
		return nil, err
	}
	icon := contracts.NormalizeTagIcon(rec.Icon)
	colorToken := contracts.NormalizeTagColorToken(rec.ColorToken)
	now := time.Now().UnixMilli()

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tid := strings.TrimSpace(rec.TagID)
	if tid == "" {
		tid = "tag_" + uuid.NewString()
		created := rec.CreatedUnixMs
		if created <= 0 {
			created = now
		}
		updated := rec.UpdatedUnixMs
		if updated <= 0 {
			updated = created
		}
		_, err = s.sqlDB.ExecContext(ctx, `
INSERT INTO session_tag_definitions (
	tag_id, name, name_norm, icon, color_token, created_unix_ms, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			tid, display, norm, icon, colorToken, created, updated,
		)
		if err != nil {
			if isUniqueConstraintError(err) {
				return nil, fmt.Errorf("%w: tag %q already exists", contracts.ErrAlreadyExists, display)
			}
			return nil, fmt.Errorf("insert tag definition %q: %w", display, err)
		}
		return &contracts.TagDefinitionRecord{
			TagID:         tid,
			Name:          display,
			NameNorm:      norm,
			Icon:          icon,
			ColorToken:    colorToken,
			CreatedUnixMs: created,
			UpdatedUnixMs: updated,
		}, nil
	}

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin update tag definition tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		existingName string
	)
	err = tx.QueryRowContext(ctx, `SELECT name FROM session_tag_definitions WHERE tag_id = ?`, tid).Scan(&existingName)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
		}
		return nil, fmt.Errorf("query tag definition %q: %w", tid, err)
	}

	updated := rec.UpdatedUnixMs
	if updated <= 0 {
		updated = now
	}
	_, err = tx.ExecContext(ctx, `
UPDATE session_tag_definitions
SET name = ?, name_norm = ?, icon = ?, color_token = ?, updated_unix_ms = ?
WHERE tag_id = ?`,
		display, norm, icon, colorToken, updated, tid,
	)
	if err != nil {
		if isUniqueConstraintError(err) {
			return nil, fmt.Errorf("%w: tag %q already exists", contracts.ErrAlreadyExists, display)
		}
		return nil, fmt.Errorf("update tag definition %q: %w", tid, err)
	}

	if existingName != display {
		affectedRepoIDs, err := listRepoIDsByTagIDsTx(ctx, tx, []string{tid})
		if err != nil {
			return nil, err
		}
		if err := syncReposTagsJSONTx(ctx, tx, affectedRepoIDs); err != nil {
			return nil, err
		}
	}

	saved, err := queryTagDefinitionWithCounts(ctx, tx, "d.tag_id = ?", tid)
	if err != nil {
		return nil, fmt.Errorf("reload updated tag definition %q: %w", tid, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit update tag definition tx: %w", err)
	}
	return saved, nil
}

// DeleteTagDefinition 在单事务内删除全局标签定义、依托外键 ON DELETE CASCADE 级联清理所有会话与项目绑定，
// 并同步刷新受影响项目的 registered_repos.tags_json 镜像（design/0082）；
// tagID 为空返回 [contracts.ErrInvalidArgument]，目标不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) DeleteTagDefinition(ctx context.Context, tagID string) error {
	tid := strings.TrimSpace(tagID)
	if tid == "" {
		return fmt.Errorf("%w: tag_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin delete tag definition tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	affectedRepoIDs, err := listRepoIDsByTagIDsTx(ctx, tx, []string{tid})
	if err != nil {
		return err
	}

	res, err := tx.ExecContext(ctx, `DELETE FROM session_tag_definitions WHERE tag_id = ?`, tid)
	if err != nil {
		return fmt.Errorf("delete tag definition %q: %w", tid, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
	}

	if err := syncReposTagsJSONTx(ctx, tx, affectedRepoIDs); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete tag definition tx: %w", err)
	}
	return nil
}

// BatchDeleteTagDefinitions 在单事务内批量删除全局标签定义（上限 [contracts.MaxBatchTagDefs]），
// 统计受影响会话与项目、级联清理 session_tag_bindings 与 repo_tag_bindings，并同步刷新受影响项目 tags_json 镜像（design/0082）。
func (s *SQLiteStore) BatchDeleteTagDefinitions(ctx context.Context, tagIDs []string) (*contracts.BatchDeleteTagDefinitionsResult, error) {
	uniqueIDs := utility.UniqueTrimmed(tagIDs...)
	if len(uniqueIDs) == 0 {
		return nil, fmt.Errorf("%w: tag_ids is required", contracts.ErrInvalidArgument)
	}
	if len(uniqueIDs) > contracts.MaxBatchTagDefs {
		return nil, fmt.Errorf("%w: tag_ids exceeds maximum batch size of %d", contracts.ErrInvalidArgument, contracts.MaxBatchTagDefs)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin batch delete tag definitions tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	existingByID, err := loadTagDefinitionsByIDsTx(ctx, tx, uniqueIDs)
	if err != nil {
		return nil, err
	}
	existingIDs := make([]string, 0, len(existingByID))
	for _, tid := range uniqueIDs {
		if _, ok := existingByID[tid]; ok {
			existingIDs = append(existingIDs, tid)
		}
	}
	if len(existingIDs) == 0 {
		return &contracts.BatchDeleteTagDefinitionsResult{}, nil
	}

	inClause, args := buildInClause(existingIDs)

	// 统计受影响会话与解绑条数（关闭 rows 后再执行下一条 SQL）。
	sessRows, err := tx.QueryContext(ctx, `SELECT session_id FROM session_tag_bindings WHERE tag_id IN (`+inClause+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("query affected sessions for batch delete tags: %w", err)
	}
	uniqueSessions := make(map[string]struct{})
	var detachedSessionBindings uint32
	for sessRows.Next() {
		var sid string
		if scanErr := sessRows.Scan(&sid); scanErr != nil {
			_ = sessRows.Close()
			return nil, fmt.Errorf("scan affected session for batch delete tags: %w", scanErr)
		}
		detachedSessionBindings++
		uniqueSessions[sid] = struct{}{}
	}
	if err := sessRows.Err(); err != nil {
		_ = sessRows.Close()
		return nil, fmt.Errorf("iterate affected sessions for batch delete tags: %w", err)
	}
	_ = sessRows.Close()

	// 统计受影响项目与解绑条数。
	repoRows, err := tx.QueryContext(ctx, `SELECT repo_id FROM repo_tag_bindings WHERE tag_id IN (`+inClause+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("query affected repos for batch delete tags: %w", err)
	}
	uniqueRepos := make(map[string]struct{})
	var affectedRepoIDs []string
	var detachedRepoBindings uint32
	for repoRows.Next() {
		var rid string
		if scanErr := repoRows.Scan(&rid); scanErr != nil {
			_ = repoRows.Close()
			return nil, fmt.Errorf("scan affected repo for batch delete tags: %w", scanErr)
		}
		detachedRepoBindings++
		if _, dup := uniqueRepos[rid]; !dup {
			uniqueRepos[rid] = struct{}{}
			affectedRepoIDs = append(affectedRepoIDs, rid)
		}
	}
	if err := repoRows.Err(); err != nil {
		_ = repoRows.Close()
		return nil, fmt.Errorf("iterate affected repos for batch delete tags: %w", err)
	}
	_ = repoRows.Close()

	if _, err := tx.ExecContext(ctx, `DELETE FROM session_tag_definitions WHERE tag_id IN (`+inClause+`)`, args...); err != nil {
		return nil, fmt.Errorf("batch delete tag definitions: %w", err)
	}

	if err := syncReposTagsJSONTx(ctx, tx, affectedRepoIDs); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit batch delete tag definitions tx: %w", err)
	}
	return &contracts.BatchDeleteTagDefinitionsResult{
		DeletedTagIDs:           existingIDs,
		DeletedCount:            uint32(len(existingIDs)),
		AffectedSessionCount:    uint32(len(uniqueSessions)),
		AffectedRepoCount:       uint32(len(affectedRepoIDs)),
		DetachedSessionBindings: detachedSessionBindings,
		DetachedRepoBindings:    detachedRepoBindings,
	}, nil
}

// MergeTagDefinitions 在单事务内将多个源标签原子合并至 targetTagID（design/0082）：
//   - 去重 sourceTagIDs 并排除 targetTagID 自身，有效源列表须在 1..MaxMergeSourceTags（50）内；
//   - 会话侧先删除源绑定释放名额（确保 8 标签满载会话不触发上限回滚），若未持有目标标签则以最早时间戳与优先 user 来源迁入；
//   - 项目侧以最早时间戳 INSERT OR IGNORE 迁入目标标签并删除源绑定，同事务刷新受影响项目 tags_json 镜像；
//   - 删除全部源标签定义，并返回最新目标标签定义（含最新聚合计数）与迁移统计。
func (s *SQLiteStore) MergeTagDefinitions(ctx context.Context, sourceTagIDs []string, targetTagID string) (*contracts.MergeTagDefinitionsResult, error) {
	targetID := strings.TrimSpace(targetTagID)
	if targetID == "" {
		return nil, fmt.Errorf("%w: target_tag_id is required", contracts.ErrInvalidArgument)
	}
	rawSources := utility.UniqueTrimmed(sourceTagIDs...)
	sources := make([]string, 0, len(rawSources))
	for _, sid := range rawSources {
		if sid != targetID {
			sources = append(sources, sid)
		}
	}
	if len(sources) == 0 {
		return nil, fmt.Errorf("%w: source_tag_ids must contain at least one tag distinct from target_tag_id", contracts.ErrInvalidArgument)
	}
	if len(sources) > contracts.MaxMergeSourceTags {
		return nil, fmt.Errorf("%w: source_tag_ids exceeds maximum limit of %d", contracts.ErrInvalidArgument, contracts.MaxMergeSourceTags)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin merge tag definitions tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	checkIDs := make([]string, 0, len(sources)+1)
	checkIDs = append(checkIDs, targetID)
	checkIDs = append(checkIDs, sources...)
	defsByID, err := loadTagDefinitionsByIDsTx(ctx, tx, checkIDs)
	if err != nil {
		return nil, err
	}
	if _, ok := defsByID[targetID]; !ok {
		return nil, fmt.Errorf("%w: target tag definition %q", contracts.ErrNotFound, targetID)
	}
	for _, srcID := range sources {
		if _, ok := defsByID[srcID]; !ok {
			return nil, fmt.Errorf("%w: source tag definition %q", contracts.ErrNotFound, srcID)
		}
	}

	srcInClause, srcArgs := buildInClause(sources)

	// 1. 收集受影响会话的源标签绑定元数据（最早时间戳、若任一源为 user 则合并后归属 user）。
	type mergedSessionMeta struct {
		earliestTs    int64
		origin        string
		taggedByModel string
		reason        string
	}
	sessMeta := make(map[string]*mergedSessionMeta)
	var affectedSessions []string

	sRows, err := tx.QueryContext(ctx, `
SELECT session_id, origin, tagged_by_model, reason, created_unix_ms
FROM session_tag_bindings
WHERE tag_id IN (`+srcInClause+`)
ORDER BY created_unix_ms ASC`, srcArgs...)
	if err != nil {
		return nil, fmt.Errorf("query source session tag bindings: %w", err)
	}
	for sRows.Next() {
		var (
			sid, origin, model, reason string
			ts                         int64
		)
		if scanErr := sRows.Scan(&sid, &origin, &model, &reason, &ts); scanErr != nil {
			_ = sRows.Close()
			return nil, fmt.Errorf("scan source session tag binding: %w", scanErr)
		}
		normOrigin := contracts.NormalizeTagOrigin(origin)
		cur, exists := sessMeta[sid]
		if !exists {
			cur = &mergedSessionMeta{
				earliestTs:    ts,
				origin:        normOrigin,
				taggedByModel: model,
				reason:        reason,
			}
			if normOrigin == contracts.TagOriginUser {
				cur.taggedByModel = ""
				cur.reason = ""
			}
			sessMeta[sid] = cur
			affectedSessions = append(affectedSessions, sid)
			continue
		}
		if ts < cur.earliestTs {
			cur.earliestTs = ts
		}
		if normOrigin == contracts.TagOriginUser {
			cur.origin = contracts.TagOriginUser
			cur.taggedByModel = ""
			cur.reason = ""
		}
	}
	if err := sRows.Err(); err != nil {
		_ = sRows.Close()
		return nil, fmt.Errorf("iterate source session tag bindings: %w", err)
	}
	_ = sRows.Close()

	if len(affectedSessions) > 0 {
		sessInClause, sessArgs := buildInClause(affectedSessions)
		targetQueryArgs := make([]any, 0, len(sessArgs)+1)
		targetQueryArgs = append(targetQueryArgs, targetID)
		targetQueryArgs = append(targetQueryArgs, sessArgs...)

		hasTargetRows, err := tx.QueryContext(ctx, `
SELECT session_id
FROM session_tag_bindings
WHERE tag_id = ? AND session_id IN (`+sessInClause+`)`, targetQueryArgs...)
		if err != nil {
			return nil, fmt.Errorf("query existing target session tag bindings: %w", err)
		}
		alreadyHasTarget := make(map[string]bool)
		for hasTargetRows.Next() {
			var sid string
			if scanErr := hasTargetRows.Scan(&sid); scanErr != nil {
				_ = hasTargetRows.Close()
				return nil, fmt.Errorf("scan existing target session tag binding: %w", scanErr)
			}
			alreadyHasTarget[sid] = true
		}
		if err := hasTargetRows.Err(); err != nil {
			_ = hasTargetRows.Close()
			return nil, fmt.Errorf("iterate existing target session tag bindings: %w", err)
		}
		_ = hasTargetRows.Close()

		// 先删源绑定释放单会话名额（保证满载 8 标签会话安全迁入不超限）。
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_tag_bindings WHERE tag_id IN (`+srcInClause+`)`, srcArgs...); err != nil {
			return nil, fmt.Errorf("delete merged source session bindings: %w", err)
		}
		for _, sid := range affectedSessions {
			if alreadyHasTarget[sid] {
				continue
			}
			m := sessMeta[sid]
			if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO session_tag_bindings (
	session_id, tag_id, origin, tagged_by_model, reason, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?)`,
				sid, targetID, m.origin, m.taggedByModel, m.reason, m.earliestTs,
			); err != nil {
				return nil, fmt.Errorf("migrate session %q binding to target tag %q: %w", sid, targetID, err)
			}
		}
	}

	// 2. 迁移项目标签绑定（repo_tag_bindings）。
	type affectedRepoMerge struct {
		repoID     string
		earliestTs int64
	}
	var affectedRepos []affectedRepoMerge
	var affectedRepoIDs []string

	rRows, err := tx.QueryContext(ctx, `
SELECT repo_id, MIN(created_unix_ms)
FROM repo_tag_bindings
WHERE tag_id IN (`+srcInClause+`)
GROUP BY repo_id`, srcArgs...)
	if err != nil {
		return nil, fmt.Errorf("query source repo tag bindings: %w", err)
	}
	for rRows.Next() {
		var ar affectedRepoMerge
		if scanErr := rRows.Scan(&ar.repoID, &ar.earliestTs); scanErr != nil {
			_ = rRows.Close()
			return nil, fmt.Errorf("scan source repo tag binding: %w", scanErr)
		}
		affectedRepos = append(affectedRepos, ar)
		affectedRepoIDs = append(affectedRepoIDs, ar.repoID)
	}
	if err := rRows.Err(); err != nil {
		_ = rRows.Close()
		return nil, fmt.Errorf("iterate source repo tag bindings: %w", err)
	}
	_ = rRows.Close()

	if len(affectedRepos) > 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM repo_tag_bindings WHERE tag_id IN (`+srcInClause+`)`, srcArgs...); err != nil {
			return nil, fmt.Errorf("delete merged source repo bindings: %w", err)
		}
		for _, ar := range affectedRepos {
			if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO repo_tag_bindings (repo_id, tag_id, created_unix_ms)
VALUES (?, ?, ?)`,
				ar.repoID, targetID, ar.earliestTs,
			); err != nil {
				return nil, fmt.Errorf("migrate repo %q binding to target tag %q: %w", ar.repoID, targetID, err)
			}
		}
	}

	// 3. 删除全部源标签定义。
	if _, err := tx.ExecContext(ctx, `DELETE FROM session_tag_definitions WHERE tag_id IN (`+srcInClause+`)`, srcArgs...); err != nil {
		return nil, fmt.Errorf("delete merged source tag definitions: %w", err)
	}

	// 4. 同步刷新所有受影响项目的 registered_repos.tags_json 镜像。
	if err := syncReposTagsJSONTx(ctx, tx, affectedRepoIDs); err != nil {
		return nil, err
	}

	// 5. 读取合并后目标标签的最新聚合计数。
	targetDef, err := queryTagDefinitionWithCounts(ctx, tx, "d.tag_id = ?", targetID)
	if err != nil {
		return nil, fmt.Errorf("reload merged target tag definition %q: %w", targetID, err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit merge tag definitions tx: %w", err)
	}
	return &contracts.MergeTagDefinitionsResult{
		TargetTag:            targetDef,
		MergedSourceCount:    uint32(len(sources)),
		AffectedSessionCount: uint32(len(affectedSessions)),
		AffectedRepoCount:    uint32(len(affectedRepoIDs)),
	}, nil
}

// BatchUpdateSessionTags 在单事务内批量更新多条会话的标签绑定（上限 [contracts.MaxBatchTargets] = 200，design/0082）。
// 不存在或已归档（archived_unix_ms != 0）的会话跳过并计入 SkippedArchivedCount；
// 先执行移除，若移除后加上净新增超过单会话 [contracts.MaxSessionTags]（8）上限则跳过追加并计入 SkippedLimitCount；
// 返回逐会话净增删明细供上层写入 session_context_deltas 与遵循 design/0067 静默 AI 自动改标。
func (s *SQLiteStore) BatchUpdateSessionTags(
	ctx context.Context,
	sessionIDs, addTagIDs, removeTagIDs []string,
) (*contracts.BatchUpdateSessionTagsResult, error) {
	uniqueSessions := utility.UniqueTrimmed(sessionIDs...)
	if len(uniqueSessions) == 0 {
		return nil, fmt.Errorf("%w: session_ids is required", contracts.ErrInvalidArgument)
	}
	if len(uniqueSessions) > contracts.MaxBatchTargets {
		return nil, fmt.Errorf("%w: session_ids exceeds maximum batch size of %d", contracts.ErrInvalidArgument, contracts.MaxBatchTargets)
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
		return &contracts.BatchUpdateSessionTagsResult{}, nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin batch update session tags tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 校验所有待追加标签均存在于全局定义表。
	defsByID, err := loadTagDefinitionsByIDsTx(ctx, tx, uniqueAdd)
	if err != nil {
		return nil, err
	}
	for _, tid := range uniqueAdd {
		if _, ok := defsByID[tid]; !ok {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
		}
	}

	res := &contracts.BatchUpdateSessionTagsResult{}
	now := time.Now().UnixMilli()

	for _, sid := range uniqueSessions {
		var archivedUnixMs int64
		err := tx.QueryRowContext(ctx, `SELECT archived_unix_ms FROM sessions WHERE session_id = ?`, sid).Scan(&archivedUnixMs)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				res.SkippedArchivedCount++
				continue
			}
			return nil, fmt.Errorf("check session %q archive state: %w", sid, err)
		}
		if archivedUnixMs != 0 {
			res.SkippedArchivedCount++
			continue
		}

		existing, err := querySessionTagBindings(ctx, tx, sid)
		if err != nil {
			return nil, err
		}
		remainingSet := make(map[string]struct{}, len(existing))
		var toRemove []*contracts.SessionTagBindingRecord
		for _, b := range existing {
			if _, rm := removeSet[b.TagID]; rm {
				toRemove = append(toRemove, b)
			} else {
				remainingSet[b.TagID] = struct{}{}
			}
		}

		var toAdd []string
		for _, tid := range uniqueAdd {
			if _, exists := remainingSet[tid]; !exists {
				toAdd = append(toAdd, tid)
			}
		}

		if len(remainingSet)+len(toAdd) > contracts.MaxSessionTags {
			res.SkippedLimitCount++
			toAdd = nil
		}

		for _, b := range toRemove {
			if _, err := tx.ExecContext(ctx, `DELETE FROM session_tag_bindings WHERE session_id = ? AND tag_id = ?`, sid, b.TagID); err != nil {
				return nil, fmt.Errorf("batch delete session tag binding %q/%q: %w", sid, b.TagID, err)
			}
		}

		var addedBindings []*contracts.SessionTagBindingRecord
		for i, tid := range toAdd {
			ts := now + int64(i)
			if _, err := tx.ExecContext(ctx, `
INSERT INTO session_tag_bindings (
	session_id, tag_id, origin, tagged_by_model, reason, created_unix_ms
) VALUES (?, ?, ?, '', '', ?)`,
				sid, tid, contracts.TagOriginUser, ts,
			); err != nil {
				return nil, fmt.Errorf("batch insert session tag binding %q/%q: %w", sid, tid, err)
			}
			def := defsByID[tid]
			addedBindings = append(addedBindings, &contracts.SessionTagBindingRecord{
				SessionID:     sid,
				TagID:         tid,
				Name:          def.Name,
				Icon:          def.Icon,
				ColorToken:    def.ColorToken,
				Origin:        contracts.TagOriginUser,
				CreatedUnixMs: ts,
			})
		}

		if len(toRemove) > 0 || len(addedBindings) > 0 {
			res.UpdatedCount++
			res.Changes = append(res.Changes, &contracts.SessionTagBatchChange{
				SessionID: sid,
				Added:     addedBindings,
				Removed:   toRemove,
			})
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit batch update session tags tx: %w", err)
	}
	return res, nil
}

// ==============================
// 导出会话标签绑定读写方法
// ==============================

// GetSessionTags 按绑定创建时间升序返回指定会话已绑定的标签列表。
func (s *SQLiteStore) GetSessionTags(ctx context.Context, sessionID string) ([]*contracts.SessionTagBindingRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return querySessionTagBindings(ctx, s.sqlDB, sid)
}

// ReplaceUserSessionTags 将 sessionID 的标签集合原子替换为 tagIDs。
// 既有交集绑定保留原来源元数据（含 AI 来源），新增项以 origin="user" 落盘，缺失项移除；
// 单会话标签总数严格不超过 [contracts.MaxSessionTags]（8 个）。
func (s *SQLiteStore) ReplaceUserSessionTags(
	ctx context.Context,
	sessionID string,
	tagIDs []string,
) (added, removed, current []*contracts.SessionTagBindingRecord, err error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, nil, nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	uniqueIDs := utility.UniqueTrimmed(tagIDs...)
	if len(uniqueIDs) > contracts.MaxSessionTags {
		return nil, nil, nil, fmt.Errorf("%w: session cannot have more than %d tags", contracts.ErrInvalidArgument, contracts.MaxSessionTags)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("begin replace session tags tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ensureSessionExistsTx(ctx, tx, sid); err != nil {
		return nil, nil, nil, err
	}

	// 校验所有目标 tag_id 均存在于全局定义表。
	defsByID, err := loadTagDefinitionsByIDsTx(ctx, tx, uniqueIDs)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, tid := range uniqueIDs {
		if _, ok := defsByID[tid]; !ok {
			return nil, nil, nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
		}
	}

	existing, err := querySessionTagBindings(ctx, tx, sid)
	if err != nil {
		return nil, nil, nil, err
	}
	existingByID := make(map[string]*contracts.SessionTagBindingRecord, len(existing))
	for _, b := range existing {
		existingByID[b.TagID] = b
	}
	desiredSet := make(map[string]struct{}, len(uniqueIDs))
	for _, tid := range uniqueIDs {
		desiredSet[tid] = struct{}{}
	}

	for _, b := range existing {
		if _, keep := desiredSet[b.TagID]; !keep {
			if _, err := tx.ExecContext(ctx, `DELETE FROM session_tag_bindings WHERE session_id = ? AND tag_id = ?`, sid, b.TagID); err != nil {
				return nil, nil, nil, fmt.Errorf("delete session tag binding %q/%q: %w", sid, b.TagID, err)
			}
			removed = append(removed, b)
		}
	}

	now := time.Now().UnixMilli()
	for i, tid := range uniqueIDs {
		if _, exists := existingByID[tid]; exists {
			continue
		}
		ts := now + int64(i)
		if _, err := tx.ExecContext(ctx, `
INSERT INTO session_tag_bindings (
	session_id, tag_id, origin, tagged_by_model, reason, created_unix_ms
) VALUES (?, ?, ?, '', '', ?)`,
			sid, tid, contracts.TagOriginUser, ts,
		); err != nil {
			return nil, nil, nil, fmt.Errorf("insert session tag binding %q/%q: %w", sid, tid, err)
		}
		def := defsByID[tid]
		added = append(added, &contracts.SessionTagBindingRecord{
			SessionID:     sid,
			TagID:         tid,
			Name:          def.Name,
			Icon:          def.Icon,
			ColorToken:    def.ColorToken,
			Origin:        contracts.TagOriginUser,
			CreatedUnixMs: ts,
		})
	}

	current, err = querySessionTagBindings(ctx, tx, sid)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, nil, fmt.Errorf("commit replace session tags tx: %w", err)
	}
	return added, removed, current, nil
}

// AddSessionTags 向指定会话追加若干标签绑定（幂等跳过已绑定标签，单会话上限 8 个标签），返回最新完整绑定列表。
func (s *SQLiteStore) AddSessionTags(
	ctx context.Context,
	sessionID string,
	bindings []*contracts.SessionTagBindingRecord,
) ([]*contracts.SessionTagBindingRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin add session tags tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ensureSessionExistsTx(ctx, tx, sid); err != nil {
		return nil, err
	}

	existing, err := querySessionTagBindings(ctx, tx, sid)
	if err != nil {
		return nil, err
	}
	existingSet := make(map[string]struct{}, len(existing))
	for _, b := range existing {
		existingSet[b.TagID] = struct{}{}
	}

	var toInsert []*contracts.SessionTagBindingRecord
	seenReq := make(map[string]struct{}, len(bindings))
	var checkIDs []string
	for _, b := range bindings {
		if b == nil {
			continue
		}
		tid := strings.TrimSpace(b.TagID)
		if tid == "" {
			return nil, fmt.Errorf("%w: tag_id is required", contracts.ErrInvalidArgument)
		}
		if _, dup := seenReq[tid]; dup {
			continue
		}
		seenReq[tid] = struct{}{}
		if _, exists := existingSet[tid]; exists {
			continue
		}
		cp := *b
		cp.SessionID = sid
		cp.TagID = tid
		cp.Origin = contracts.NormalizeTagOrigin(b.Origin)
		toInsert = append(toInsert, &cp)
		checkIDs = append(checkIDs, tid)
	}

	if len(existing)+len(toInsert) > contracts.MaxSessionTags {
		return nil, fmt.Errorf("%w: session cannot have more than %d tags", contracts.ErrInvalidArgument, contracts.MaxSessionTags)
	}

	if len(checkIDs) > 0 {
		defsByID, err := loadTagDefinitionsByIDsTx(ctx, tx, checkIDs)
		if err != nil {
			return nil, err
		}
		for _, tid := range checkIDs {
			if _, ok := defsByID[tid]; !ok {
				return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
			}
		}
	}

	now := time.Now().UnixMilli()
	for i, b := range toInsert {
		ts := b.CreatedUnixMs
		if ts <= 0 {
			ts = now + int64(i)
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO session_tag_bindings (
	session_id, tag_id, origin, tagged_by_model, reason, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?)`,
			sid, b.TagID, b.Origin, strings.TrimSpace(b.TaggedByModel), strings.TrimSpace(b.Reason), ts,
		); err != nil {
			return nil, fmt.Errorf("insert session tag binding %q/%q: %w", sid, b.TagID, err)
		}
	}

	current, err := querySessionTagBindings(ctx, tx, sid)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit add session tags tx: %w", err)
	}
	return current, nil
}

// RemoveSessionTags 从指定会话解除 tagIDs 对应的标签绑定（绝不删除全局标签定义），返回最新完整绑定列表。
func (s *SQLiteStore) RemoveSessionTags(
	ctx context.Context,
	sessionID string,
	tagIDs []string,
) ([]*contracts.SessionTagBindingRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	uniqueIDs := utility.UniqueTrimmed(tagIDs...)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin remove session tags tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ensureSessionExistsTx(ctx, tx, sid); err != nil {
		return nil, err
	}
	for _, tid := range uniqueIDs {
		if _, err := tx.ExecContext(ctx, `DELETE FROM session_tag_bindings WHERE session_id = ? AND tag_id = ?`, sid, tid); err != nil {
			return nil, fmt.Errorf("delete session tag binding %q/%q: %w", sid, tid, err)
		}
	}
	current, err := querySessionTagBindings(ctx, tx, sid)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit remove session tags tx: %w", err)
	}
	return current, nil
}

// ==============================
// 私有扫描、批量富化与校验助手
// ==============================

func scanTagDefinition(s rowScanner) (*contracts.TagDefinitionRecord, error) {
	var rec contracts.TagDefinitionRecord
	if err := s.Scan(
		&rec.TagID,
		&rec.Name,
		&rec.NameNorm,
		&rec.Icon,
		&rec.ColorToken,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.Icon = contracts.NormalizeTagIcon(rec.Icon)
	rec.ColorToken = contracts.NormalizeTagColorToken(rec.ColorToken)
	return &rec, nil
}

func scanTagDefinitionWithCounts(s rowScanner) (*contracts.TagDefinitionRecord, error) {
	var (
		rec          contracts.TagDefinitionRecord
		sessionCount int64
		repoCount    int64
	)
	if err := s.Scan(
		&rec.TagID,
		&rec.Name,
		&rec.NameNorm,
		&rec.Icon,
		&rec.ColorToken,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
		&sessionCount,
		&repoCount,
	); err != nil {
		return nil, err
	}
	rec.Icon = contracts.NormalizeTagIcon(rec.Icon)
	rec.ColorToken = contracts.NormalizeTagColorToken(rec.ColorToken)
	if sessionCount > 0 {
		rec.SessionCount = uint32(sessionCount)
	}
	if repoCount > 0 {
		rec.RepoCount = uint32(repoCount)
	}
	return &rec, nil
}

func queryTagDefinitionWithCounts(ctx context.Context, q queryRower, whereExpr string, arg any) (*contracts.TagDefinitionRecord, error) {
	row := q.QueryRowContext(ctx, selectTagDefinitionsWithCountsSQL+` WHERE `+whereExpr, arg)
	return scanTagDefinitionWithCounts(row)
}

func buildInClause(values []string) (string, []any) {
	placeholders := make([]string, len(values))
	args := make([]any, len(values))
	for i, v := range values {
		placeholders[i] = "?"
		args[i] = v
	}
	return strings.Join(placeholders, ","), args
}

func listRepoIDsByTagIDsTx(ctx context.Context, tx *sql.Tx, tagIDs []string) ([]string, error) {
	if len(tagIDs) == 0 {
		return nil, nil
	}
	inClause, args := buildInClause(tagIDs)
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT repo_id FROM repo_tag_bindings WHERE tag_id IN (`+inClause+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("list repo ids by tag ids: %w", err)
	}
	var out []string
	for rows.Next() {
		var rid string
		if scanErr := rows.Scan(&rid); scanErr != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan repo id by tag ids: %w", scanErr)
		}
		out = append(out, rid)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("iterate repo ids by tag ids: %w", err)
	}
	_ = rows.Close()
	return out, nil
}

// syncReposTagsJSONTx 在当前事务内按 repo_tag_bindings 真源同步回写受影响项目的 registered_repos.tags_json 镜像（design/0082）。
func syncReposTagsJSONTx(ctx context.Context, tx *sql.Tx, repoIDs []string) error {
	uniqueRepos := utility.UniqueTrimmed(repoIDs...)
	for _, rid := range uniqueRepos {
		rows, err := tx.QueryContext(ctx, `
SELECT d.name
FROM repo_tag_bindings b
INNER JOIN session_tag_definitions d ON d.tag_id = b.tag_id
WHERE b.repo_id = ?
ORDER BY b.created_unix_ms ASC, d.name ASC`, rid)
		if err != nil {
			return fmt.Errorf("query repo %q tag names for mirror sync: %w", rid, err)
		}
		var names []string
		for rows.Next() {
			var name string
			if scanErr := rows.Scan(&name); scanErr != nil {
				_ = rows.Close()
				return fmt.Errorf("scan repo %q tag name: %w", rid, scanErr)
			}
			names = append(names, name)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("iterate repo %q tag names: %w", rid, err)
		}
		_ = rows.Close()

		tagsJSON, err := marshalStringSlice(names)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE registered_repos SET tags_json = ? WHERE repo_id = ?`, tagsJSON, rid); err != nil {
			return fmt.Errorf("update registered_repos.tags_json mirror for %q: %w", rid, err)
		}
	}
	return nil
}

func scanSessionTagBinding(s rowScanner) (*contracts.SessionTagBindingRecord, error) {
	var rec contracts.SessionTagBindingRecord
	if err := s.Scan(
		&rec.SessionID,
		&rec.TagID,
		&rec.Name,
		&rec.Icon,
		&rec.ColorToken,
		&rec.Origin,
		&rec.TaggedByModel,
		&rec.Reason,
		&rec.CreatedUnixMs,
	); err != nil {
		return nil, err
	}
	rec.Icon = contracts.NormalizeTagIcon(rec.Icon)
	rec.ColorToken = contracts.NormalizeTagColorToken(rec.ColorToken)
	rec.Origin = contracts.NormalizeTagOrigin(rec.Origin)
	return &rec, nil
}

func querySessionTagBindings(ctx context.Context, q queryRower, sessionID string) ([]*contracts.SessionTagBindingRecord, error) {
	rows, err := q.QueryContext(ctx, `
SELECT b.session_id, b.tag_id, d.name, d.icon, d.color_token,
       b.origin, b.tagged_by_model, b.reason, b.created_unix_ms
FROM session_tag_bindings b
INNER JOIN session_tag_definitions d ON d.tag_id = b.tag_id
WHERE b.session_id = ?
ORDER BY b.created_unix_ms ASC, d.name ASC`, sessionID)
	if err != nil {
		return nil, fmt.Errorf("query session tag bindings %q: %w", sessionID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.SessionTagBindingRecord
	for rows.Next() {
		rec, scanErr := scanSessionTagBinding(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate session tag bindings %q: %w", sessionID, err)
	}
	return out, nil
}

// hydrateSessionsExtras 批量加载会话切片对应的标签绑定与未消费上下文变更计数，避免 N+1 查询。
func hydrateSessionsExtras(ctx context.Context, q queryRower, recs []*contracts.SessionRecord) error {
	if len(recs) == 0 {
		return nil
	}
	ids := make([]string, 0, len(recs))
	byID := make(map[string]*contracts.SessionRecord, len(recs))
	for _, r := range recs {
		if r == nil || r.SessionID == "" {
			continue
		}
		if _, dup := byID[r.SessionID]; dup {
			continue
		}
		ids = append(ids, r.SessionID)
		byID[r.SessionID] = r
	}
	if len(ids) == 0 {
		return nil
	}

	placeholders := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		placeholders[i] = "?"
		args[i] = id
	}
	inClause := strings.Join(placeholders, ",")

	tagRows, err := q.QueryContext(ctx, `
SELECT b.session_id, b.tag_id, d.name, d.icon, d.color_token,
       b.origin, b.tagged_by_model, b.reason, b.created_unix_ms
FROM session_tag_bindings b
INNER JOIN session_tag_definitions d ON d.tag_id = b.tag_id
WHERE b.session_id IN (`+inClause+`)
ORDER BY b.created_unix_ms ASC, d.name ASC`, args...)
	if err != nil {
		return fmt.Errorf("batch query session tags: %w", err)
	}
	for tagRows.Next() {
		b, scanErr := scanSessionTagBinding(tagRows)
		if scanErr != nil {
			_ = tagRows.Close()
			return scanErr
		}
		if target, ok := byID[b.SessionID]; ok {
			target.Tags = append(target.Tags, b.ToProto())
		}
	}
	if err := tagRows.Err(); err != nil {
		_ = tagRows.Close()
		return fmt.Errorf("iterate batch session tags: %w", err)
	}
	_ = tagRows.Close()

	deltaRows, err := q.QueryContext(ctx, `
SELECT session_id, COUNT(*)
FROM session_context_deltas
WHERE consumed_turn_id IS NULL AND session_id IN (`+inClause+`)
GROUP BY session_id`, args...)
	if err != nil {
		return fmt.Errorf("batch count pending context deltas: %w", err)
	}
	for deltaRows.Next() {
		var (
			sid   string
			count int64
		)
		if scanErr := deltaRows.Scan(&sid, &count); scanErr != nil {
			_ = deltaRows.Close()
			return scanErr
		}
		if target, ok := byID[sid]; ok && count > 0 {
			target.PendingContextDeltaCount = uint32(count)
		}
	}
	if err := deltaRows.Err(); err != nil {
		_ = deltaRows.Close()
		return fmt.Errorf("iterate batch pending context deltas: %w", err)
	}
	_ = deltaRows.Close()

	if err := hydrateSessionsContinuationExtras(ctx, q, inClause, args, byID); err != nil {
		return err
	}

	// 若输入 recs 中存在同一 session_id 重复指针，确保全部一致。
	for _, r := range recs {
		if r == nil {
			continue
		}
		if canonical, ok := byID[r.SessionID]; ok && canonical != r {
			r.Tags = contracts.CloneSessionTagBindings(canonical.Tags)
			r.PendingContextDeltaCount = canonical.PendingContextDeltaCount
			r.ActiveSegmentID = canonical.ActiveSegmentID
			r.SegmentCount = canonical.SegmentCount
			r.PendingContinuationID = canonical.PendingContinuationID
			r.ContinuationState = canonical.ContinuationState
		}
	}
	return nil
}

func ensureSessionExistsTx(ctx context.Context, tx *sql.Tx, sessionID string) error {
	var exists int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sessionID).Scan(&exists)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: session %q", contracts.ErrNotFound, sessionID)
		}
		return fmt.Errorf("check session exists %q: %w", sessionID, err)
	}
	return nil
}

func loadTagDefinitionsByIDsTx(ctx context.Context, tx *sql.Tx, tagIDs []string) (map[string]*contracts.TagDefinitionRecord, error) {
	out := make(map[string]*contracts.TagDefinitionRecord, len(tagIDs))
	if len(tagIDs) == 0 {
		return out, nil
	}
	placeholders := make([]string, len(tagIDs))
	args := make([]any, len(tagIDs))
	for i, tid := range tagIDs {
		placeholders[i] = "?"
		args[i] = tid
	}
	rows, err := tx.QueryContext(ctx, `
SELECT tag_id, name, name_norm, icon, color_token, created_unix_ms, updated_unix_ms
FROM session_tag_definitions
WHERE tag_id IN (`+strings.Join(placeholders, ",")+`)`, args...)
	if err != nil {
		return nil, fmt.Errorf("load tag definitions by ids: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		rec, scanErr := scanTagDefinition(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out[rec.TagID] = rec
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tag definitions by ids: %w", err)
	}
	return out, nil
}

// Unused import guard for corev1 if needed by Tags []*corev1.SessionTagBinding.
var _ *corev1.SessionTagBinding
