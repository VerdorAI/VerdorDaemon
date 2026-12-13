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
// 导出标签定义 CRUD 仓储方法
// ==============================

// ListTagDefinitions 按创建时间升序返回全局所有会话标签定义。
func (s *SQLiteStore) ListTagDefinitions(ctx context.Context) ([]*contracts.TagDefinitionRecord, error) {
	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT tag_id, name, name_norm, icon, color_token, created_unix_ms, updated_unix_ms
FROM session_tag_definitions
ORDER BY created_unix_ms ASC, name ASC`)
	if err != nil {
		return nil, fmt.Errorf("list tag definitions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []*contracts.TagDefinitionRecord
	for rows.Next() {
		rec, scanErr := scanTagDefinition(rows)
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

// GetTagDefinition 按 tagID 查询单条标签定义；tagID 为空返回 [contracts.ErrInvalidArgument]，不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetTagDefinition(ctx context.Context, tagID string) (*contracts.TagDefinitionRecord, error) {
	tid := strings.TrimSpace(tagID)
	if tid == "" {
		return nil, fmt.Errorf("%w: tag_id is required", contracts.ErrInvalidArgument)
	}
	row := s.sqlDB.QueryRowContext(ctx, `
SELECT tag_id, name, name_norm, icon, color_token, created_unix_ms, updated_unix_ms
FROM session_tag_definitions
WHERE tag_id = ?`, tid)
	rec, err := scanTagDefinition(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, tid)
		}
		return nil, err
	}
	return rec, nil
}

// GetTagDefinitionByName 按大小写不敏感的名称查询单条标签定义；名称非法返回 [contracts.ErrInvalidArgument]，不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetTagDefinitionByName(ctx context.Context, name string) (*contracts.TagDefinitionRecord, error) {
	_, norm, err := contracts.NormalizeTagName(name)
	if err != nil {
		return nil, err
	}
	row := s.sqlDB.QueryRowContext(ctx, `
SELECT tag_id, name, name_norm, icon, color_token, created_unix_ms, updated_unix_ms
FROM session_tag_definitions
WHERE name_norm = ?`, norm)
	rec, err := scanTagDefinition(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: tag definition %q", contracts.ErrNotFound, strings.TrimSpace(name))
		}
		return nil, err
	}
	return rec, nil
}

// UpsertTagDefinition 创建（TagID 为空）或更新（TagID 非空）一条全局标签定义。
// 名称自动 trim 并校验 1..16 rune；小写归一化防重名；icon 与 color_token 经白名单规范化兜底。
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

	var existingCreated int64
	err = s.sqlDB.QueryRowContext(ctx, `SELECT created_unix_ms FROM session_tag_definitions WHERE tag_id = ?`, tid).Scan(&existingCreated)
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
	_, err = s.sqlDB.ExecContext(ctx, `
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
	return &contracts.TagDefinitionRecord{
		TagID:         tid,
		Name:          display,
		NameNorm:      norm,
		Icon:          icon,
		ColorToken:    colorToken,
		CreatedUnixMs: existingCreated,
		UpdatedUnixMs: updated,
	}, nil
}

// DeleteTagDefinition 删除全局标签定义并依托外键 ON DELETE CASCADE 级联清理所有会话绑定；
// tagID 为空返回 [contracts.ErrInvalidArgument]，目标不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) DeleteTagDefinition(ctx context.Context, tagID string) error {
	tid := strings.TrimSpace(tagID)
	if tid == "" {
		return fmt.Errorf("%w: tag_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `DELETE FROM session_tag_definitions WHERE tag_id = ?`, tid)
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
	return nil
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
