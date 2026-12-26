package storage

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口契约断言：确保 SQLiteStore 完整实现 ArtifactRepository。
var _ contracts.ArtifactRepository = (*SQLiteStore)(nil)

// ==============================
// 产物元数据与不可变版本仓储（v33 · design/0071）
// ==============================

const (
	defaultArtifactPageSize = 50
	maxArtifactPageSize     = 200
)

// ListArtifacts 按项目、会话、类型、软删状态与关键词游标分页查询产物列表。
//
// 指定 SessionID 时同时匹配 artifact_session_links 与 artifacts 的 creator_session_id/latest_session_id，
// 确保分叉会话与跨会话协作产物均能稳定呈现。
func (s *SQLiteStore) ListArtifacts(ctx context.Context, filter contracts.ArtifactListFilter) ([]contracts.ArtifactRecord, string, error) {
	pageSize := filter.PageSize
	if pageSize <= 0 {
		pageSize = defaultArtifactPageSize
	}
	if pageSize > maxArtifactPageSize {
		pageSize = maxArtifactPageSize
	}

	var (
		conds []string
		args  []any
	)
	if pid := strings.TrimSpace(filter.ProjectID); pid != "" {
		conds = append(conds, "a.project_id = ?")
		args = append(args, pid)
	}
	if sid := strings.TrimSpace(filter.SessionID); sid != "" {
		conds = append(conds, `(a.creator_session_id = ? OR a.latest_session_id = ? OR EXISTS (SELECT 1 FROM artifact_session_links l WHERE l.artifact_id = a.artifact_id AND l.session_id = ?))`)
		args = append(args, sid, sid, sid)
	}
	if tn := strings.TrimSpace(filter.TypeName); tn != "" {
		conds = append(conds, "a.type_name = ?")
		args = append(args, tn)
	}
	if filter.OnlyDeleted {
		conds = append(conds, "a.deleted_unix_ms > 0")
	} else if !filter.IncludeDeleted {
		conds = append(conds, "a.deleted_unix_ms = 0")
	}
	if q := strings.ToLower(strings.TrimSpace(filter.Query)); q != "" {
		conds = append(conds, "verdor_contains_fold(a.title, ?)")
		args = append(args, q)
	}
	if cur := strings.TrimSpace(filter.Cursor); cur != "" {
		curMs, curID, err := decodeArtifactCursor(cur)
		if err != nil {
			return nil, "", fmt.Errorf("%w: invalid artifact list cursor", contracts.ErrInvalidArgument)
		}
		conds = append(conds, "(a.updated_unix_ms < ? OR (a.updated_unix_ms = ? AND a.artifact_id < ?))")
		args = append(args, curMs, curMs, curID)
	}

	query := selectArtifactColumns + " FROM artifacts a"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY a.updated_unix_ms DESC, a.artifact_id DESC LIMIT ?"
	args = append(args, pageSize+1)

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("list artifacts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	items := make([]contracts.ArtifactRecord, 0, min(pageSize, 16))
	for rows.Next() {
		rec, scanErr := scanArtifactRecord(rows)
		if scanErr != nil {
			return nil, "", fmt.Errorf("scan artifact record: %w", scanErr)
		}
		items = append(items, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("iterate artifacts: %w", err)
	}

	var nextCursor string
	if len(items) > pageSize {
		items = items[:pageSize]
		last := items[len(items)-1]
		nextCursor = encodeArtifactCursor(last.UpdatedUnixMs, last.ArtifactID)
	}
	return items, nextCursor, nil
}

// GetArtifact 按 artifactID 查询单个产物元数据；不存在或未指定 includeDeleted 且已软删时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetArtifact(ctx context.Context, artifactID string, includeDeleted bool) (*contracts.ArtifactRecord, error) {
	id := strings.TrimSpace(artifactID)
	if id == "" {
		return nil, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}
	rec, err := getArtifactWithQuerier(ctx, s.sqlDB, id, includeDeleted)
	if err != nil {
		return nil, err
	}
	return rec, nil
}

// CreateArtifactTx 在单个写事务内创建产物主记录、首个不可变版本、版本文件清单、CAS 对象登记与会话关联。
func (s *SQLiteStore) CreateArtifactTx(
	ctx context.Context,
	art contracts.ArtifactRecord,
	ver contracts.ArtifactVersionRecord,
	files []contracts.ArtifactVersionFileRecord,
	blobs []contracts.ArtifactBlobRecord,
	linkSessionID string,
) error {
	artID := strings.TrimSpace(art.ArtifactID)
	if artID == "" || strings.TrimSpace(art.Title) == "" || strings.TrimSpace(art.TypeName) == "" {
		return fmt.Errorf("%w: artifact_id, title and type_name are required", contracts.ErrInvalidArgument)
	}
	if ver.Version == 0 {
		ver.Version = 1
	}
	if art.HeadVersion == 0 {
		art.HeadVersion = ver.Version
	}
	now := time.Now().UnixMilli()
	if art.CreatedUnixMs <= 0 {
		art.CreatedUnixMs = now
	}
	if art.UpdatedUnixMs <= 0 {
		art.UpdatedUnixMs = art.CreatedUnixMs
	}
	if ver.CreatedUnixMs <= 0 {
		ver.CreatedUnixMs = art.CreatedUnixMs
	}
	if strings.TrimSpace(ver.ArtifactID) == "" {
		ver.ArtifactID = artID
	}
	if strings.TrimSpace(ver.TypeName) == "" {
		ver.TypeName = art.TypeName
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin create artifact tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := upsertArtifactBlobsTx(ctx, tx, blobs, now); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO artifacts (
	artifact_id, project_id, creator_session_id, latest_session_id,
	title, type_name, provider_plugin_id, head_version, seen_version,
	linked_mount_id, linked_relative_path,
	created_unix_ms, updated_unix_ms, deleted_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		artID,
		strings.TrimSpace(art.ProjectID),
		strings.TrimSpace(art.CreatorSessionID),
		strings.TrimSpace(art.LatestSessionID),
		art.Title,
		strings.TrimSpace(art.TypeName),
		strings.TrimSpace(art.ProviderPluginID),
		int64(art.HeadVersion),
		int64(art.SeenVersion),
		strings.TrimSpace(art.LinkedMountID),
		strings.TrimSpace(art.LinkedRelativePath),
		art.CreatedUnixMs,
		art.UpdatedUnixMs,
		art.DeletedUnixMs,
	); err != nil {
		if isUniqueConstraintError(err) {
			return fmt.Errorf("%w: artifact %q already exists", contracts.ErrAlreadyExists, artID)
		}
		return fmt.Errorf("insert artifact %q: %w", artID, err)
	}

	if err := insertArtifactVersionAndFilesTx(ctx, tx, ver, files); err != nil {
		return err
	}

	sid := strings.TrimSpace(linkSessionID)
	if sid == "" {
		sid = strings.TrimSpace(art.CreatorSessionID)
	}
	if sid != "" {
		if err := touchArtifactSessionLinkTx(ctx, tx, sid, artID, art.UpdatedUnixMs); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit create artifact %q: %w", artID, err)
	}
	return nil
}

// AppendArtifactVersionTx 在事务内以 baseVersion 执行乐观锁校验并追加新不可变版本。
//
// 当库内当前 head_version != baseVersion 时，返回 conflict=true、latestVersion=当前最新版本且 err=nil；
// 产物不存在或已被软删时返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) AppendArtifactVersionTx(
	ctx context.Context,
	artifactID string,
	baseVersion uint64,
	updatedTitle string,
	updatedLatestSession string,
	ver contracts.ArtifactVersionRecord,
	files []contracts.ArtifactVersionFileRecord,
	blobs []contracts.ArtifactBlobRecord,
	linkSessionID string,
) (bool, uint64, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return false, 0, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}

	now := time.Now().UnixMilli()
	if ver.CreatedUnixMs <= 0 {
		ver.CreatedUnixMs = now
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return false, 0, fmt.Errorf("begin append artifact version tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		headVer      int64
		deletedMs    int64
		currentType  string
		currentTitle string
		currentSess  string
	)
	err = tx.QueryRowContext(ctx, `
SELECT head_version, deleted_unix_ms, type_name, title, latest_session_id
FROM artifacts
WHERE artifact_id = ?`, artID).Scan(&headVer, &deletedMs, &currentType, &currentTitle, &currentSess)
	if errors.Is(err, sql.ErrNoRows) || deletedMs > 0 {
		return false, 0, contracts.ErrNotFound
	}
	if err != nil {
		return false, 0, fmt.Errorf("query artifact %q head_version: %w", artID, err)
	}

	if uint64(headVer) != baseVersion {
		return true, uint64(headVer), nil
	}

	newVersion := baseVersion + 1
	ver.ArtifactID = artID
	ver.Version = newVersion
	if strings.TrimSpace(ver.TypeName) == "" {
		ver.TypeName = currentType
	}

	if err := upsertArtifactBlobsTx(ctx, tx, blobs, now); err != nil {
		return false, 0, err
	}
	if err := insertArtifactVersionAndFilesTx(ctx, tx, ver, files); err != nil {
		return false, 0, err
	}

	nextTitle := currentTitle
	if trimmedTitle := strings.TrimSpace(updatedTitle); trimmedTitle != "" {
		nextTitle = trimmedTitle
	}
	nextLatestSession := currentSess
	if trimmedSess := strings.TrimSpace(updatedLatestSession); trimmedSess != "" {
		nextLatestSession = trimmedSess
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE artifacts
SET head_version = ?,
    title = ?,
    type_name = ?,
    latest_session_id = ?,
    updated_unix_ms = ?
WHERE artifact_id = ?`,
		int64(newVersion),
		nextTitle,
		strings.TrimSpace(ver.TypeName),
		nextLatestSession,
		ver.CreatedUnixMs,
		artID,
	); err != nil {
		return false, 0, fmt.Errorf("update artifact %q head_version to %d: %w", artID, newVersion, err)
	}

	sid := strings.TrimSpace(linkSessionID)
	if sid == "" {
		sid = strings.TrimSpace(updatedLatestSession)
	}
	if sid != "" {
		if err := touchArtifactSessionLinkTx(ctx, tx, sid, artID, ver.CreatedUnixMs); err != nil {
			return false, 0, err
		}
	}

	if err := tx.Commit(); err != nil {
		return false, 0, fmt.Errorf("commit append artifact version %q v%d: %w", artID, newVersion, err)
	}
	return false, newVersion, nil
}

// ListArtifactVersions 按版本号降序游标分页查询指定产物的全部不可变版本。
func (s *SQLiteStore) ListArtifactVersions(ctx context.Context, artifactID string, pageSize int, cursor string) ([]contracts.ArtifactVersionRecord, string, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, "", fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}
	if _, err := getArtifactWithQuerier(ctx, s.sqlDB, artID, true); err != nil {
		return nil, "", err
	}

	if pageSize <= 0 {
		pageSize = defaultArtifactPageSize
	}
	if pageSize > maxArtifactPageSize {
		pageSize = maxArtifactPageSize
	}

	args := []any{artID}
	query := `
SELECT artifact_id, version, type_name, format_version, author_session_id, note, file_count, total_bytes, created_unix_ms
FROM artifact_versions
WHERE artifact_id = ?`
	if cur := strings.TrimSpace(cursor); cur != "" {
		curVer, err := strconv.ParseUint(cur, 10, 64)
		if err != nil || curVer == 0 {
			return nil, "", fmt.Errorf("%w: invalid artifact version cursor", contracts.ErrInvalidArgument)
		}
		query += " AND version < ?"
		args = append(args, int64(curVer))
	}
	query += " ORDER BY version DESC LIMIT ?"
	args = append(args, pageSize+1)

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("list artifact versions for %q: %w", artID, err)
	}
	defer func() { _ = rows.Close() }()

	items := make([]contracts.ArtifactVersionRecord, 0, min(pageSize, 16))
	for rows.Next() {
		rec, scanErr := scanArtifactVersionRecord(rows)
		if scanErr != nil {
			return nil, "", fmt.Errorf("scan artifact version: %w", scanErr)
		}
		items = append(items, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("iterate artifact versions: %w", err)
	}

	var nextCursor string
	if len(items) > pageSize {
		items = items[:pageSize]
		nextCursor = strconv.FormatUint(items[len(items)-1].Version, 10)
	}
	return items, nextCursor, nil
}

// GetArtifactVersion 查询指定产物某不可变版本的元信息与按路径升序排列的文件清单。
// 当 version 为 0 时自动解析为该产物的当前 head_version。
func (s *SQLiteStore) GetArtifactVersion(ctx context.Context, artifactID string, version uint64) (*contracts.ArtifactVersionRecord, []contracts.ArtifactVersionFileRecord, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, nil, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}
	targetVer := version
	if targetVer == 0 {
		art, err := getArtifactWithQuerier(ctx, s.sqlDB, artID, true)
		if err != nil {
			return nil, nil, err
		}
		targetVer = art.HeadVersion
	}

	row := s.sqlDB.QueryRowContext(ctx, `
SELECT artifact_id, version, type_name, format_version, author_session_id, note, file_count, total_bytes, created_unix_ms
FROM artifact_versions
WHERE artifact_id = ? AND version = ?`, artID, int64(targetVer))
	verRec, err := scanArtifactVersionRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get artifact version %q v%d: %w", artID, targetVer, err)
	}

	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT artifact_id, version, path, blob_sha256, size_bytes, mime_type
FROM artifact_version_files
WHERE artifact_id = ? AND version = ?
ORDER BY path ASC`, artID, int64(targetVer))
	if err != nil {
		return nil, nil, fmt.Errorf("list artifact version files %q v%d: %w", artID, targetVer, err)
	}
	defer func() { _ = rows.Close() }()

	files := make([]contracts.ArtifactVersionFileRecord, 0, int(verRec.FileCount))
	for rows.Next() {
		var (
			f        contracts.ArtifactVersionFileRecord
			verInt   int64
			sizeByte int64
		)
		if scanErr := rows.Scan(&f.ArtifactID, &verInt, &f.Path, &f.BlobSHA256, &sizeByte, &f.MimeType); scanErr != nil {
			return nil, nil, fmt.Errorf("scan artifact version file: %w", scanErr)
		}
		if verInt > 0 {
			f.Version = uint64(verInt)
		}
		if sizeByte > 0 {
			f.SizeBytes = uint64(sizeByte)
		}
		files = append(files, f)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate artifact version files: %w", err)
	}
	return &verRec, files, nil
}

// TouchArtifactSessionLink 幂等记录或刷新会话与产物的最近触达关联。
func (s *SQLiteStore) TouchArtifactSessionLink(ctx context.Context, sessionID, artifactID string, touchedUnixMs int64) error {
	sid := strings.TrimSpace(sessionID)
	artID := strings.TrimSpace(artifactID)
	if sid == "" || artID == "" {
		return fmt.Errorf("%w: session_id and artifact_id are required", contracts.ErrInvalidArgument)
	}
	if touchedUnixMs <= 0 {
		touchedUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin touch artifact session link tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := getArtifactWithQuerier(ctx, tx, artID, true); err != nil {
		return err
	}
	if err := touchArtifactSessionLinkTx(ctx, tx, sid, artID, touchedUnixMs); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit touch artifact session link: %w", err)
	}
	return nil
}

// CopySessionArtifactLinks 将 fromSessionID 关联的全部未删除产物关联拷贝至 toSessionID（用于 ForkSession）。
func (s *SQLiteStore) CopySessionArtifactLinks(ctx context.Context, fromSessionID, toSessionID string, nowUnixMs int64) error {
	fromID := strings.TrimSpace(fromSessionID)
	toID := strings.TrimSpace(toSessionID)
	if fromID == "" || toID == "" || fromID == toID {
		return nil
	}
	if nowUnixMs <= 0 {
		nowUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin copy session artifact links tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var targetSessionExists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, toID).Scan(&targetSessionExists)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check target session %q exists: %w", toID, err)
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO artifact_session_links (session_id, artifact_id, touched_unix_ms)
SELECT ?, a.artifact_id, ?
FROM artifacts a
WHERE a.deleted_unix_ms = 0
  AND (
    a.creator_session_id = ?
    OR a.latest_session_id = ?
    OR EXISTS (
      SELECT 1 FROM artifact_session_links l
      WHERE l.session_id = ? AND l.artifact_id = a.artifact_id
    )
  )
ON CONFLICT(session_id, artifact_id) DO UPDATE SET
  touched_unix_ms = CASE
    WHEN excluded.touched_unix_ms > artifact_session_links.touched_unix_ms THEN excluded.touched_unix_ms
    ELSE artifact_session_links.touched_unix_ms
  END`, toID, nowUnixMs, fromID, fromID, fromID); err != nil {
		return fmt.Errorf("copy session artifact links from %q to %q: %w", fromID, toID, err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit copy session artifact links: %w", err)
	}
	return nil
}

// RenameArtifact 修改未软删产物的标题并返回更新后的记录。
func (s *SQLiteStore) RenameArtifact(ctx context.Context, artifactID, title string, updatedUnixMs int64) (*contracts.ArtifactRecord, error) {
	artID := strings.TrimSpace(artifactID)
	trimmedTitle := strings.TrimSpace(title)
	if artID == "" || trimmedTitle == "" {
		return nil, fmt.Errorf("%w: artifact_id and title are required", contracts.ErrInvalidArgument)
	}
	if updatedUnixMs <= 0 {
		updatedUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE artifacts
SET title = ?, updated_unix_ms = ?
WHERE artifact_id = ? AND deleted_unix_ms = 0`, trimmedTitle, updatedUnixMs, artID)
	if err != nil {
		return nil, fmt.Errorf("rename artifact %q: %w", artID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("rows affected rename artifact %q: %w", artID, err)
	}
	if affected == 0 {
		return nil, contracts.ErrNotFound
	}
	return getArtifactWithQuerier(ctx, s.sqlDB, artID, false)
}

// SoftDeleteArtifact 将产物移入回收站（写入 deleted_unix_ms）；若已处于软删态则幂等返回既有记录。
func (s *SQLiteStore) SoftDeleteArtifact(ctx context.Context, artifactID string, deletedUnixMs int64) (*contracts.ArtifactRecord, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}
	if deletedUnixMs <= 0 {
		deletedUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	rec, err := getArtifactWithQuerier(ctx, s.sqlDB, artID, true)
	if err != nil {
		return nil, err
	}
	if rec.DeletedUnixMs > 0 {
		return rec, nil
	}

	if _, err := s.sqlDB.ExecContext(ctx, `
UPDATE artifacts
SET deleted_unix_ms = ?, updated_unix_ms = ?
WHERE artifact_id = ? AND deleted_unix_ms = 0`, deletedUnixMs, deletedUnixMs, artID); err != nil {
		return nil, fmt.Errorf("soft delete artifact %q: %w", artID, err)
	}
	return getArtifactWithQuerier(ctx, s.sqlDB, artID, true)
}

// RestoreDeletedArtifact 将回收站内的产物还原为正常状态。
func (s *SQLiteStore) RestoreDeletedArtifact(ctx context.Context, artifactID string, updatedUnixMs int64) (*contracts.ArtifactRecord, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return nil, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}
	if updatedUnixMs <= 0 {
		updatedUnixMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := getArtifactWithQuerier(ctx, s.sqlDB, artID, true); err != nil {
		return nil, err
	}
	if _, err := s.sqlDB.ExecContext(ctx, `
UPDATE artifacts
SET deleted_unix_ms = 0, updated_unix_ms = ?
WHERE artifact_id = ?`, updatedUnixMs, artID); err != nil {
		return nil, fmt.Errorf("restore deleted artifact %q: %w", artID, err)
	}
	return getArtifactWithQuerier(ctx, s.sqlDB, artID, false)
}

// EraseArtifact 彻底硬删除产物元数据、版本与关联，并由数据库触发器自动清理产物多态评论线程。
func (s *SQLiteStore) EraseArtifact(ctx context.Context, artifactID string) (bool, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return false, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `DELETE FROM artifacts WHERE artifact_id = ?`, artID)
	if err != nil {
		return false, fmt.Errorf("erase artifact %q: %w", artID, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected erase artifact %q: %w", artID, err)
	}
	return affected > 0, nil
}

// ListExpiredDeletedArtifacts 列出软删除时间早于或等于 cutoffUnixMs 的已过期产物 ID 列表。
func (s *SQLiteStore) ListExpiredDeletedArtifacts(ctx context.Context, cutoffUnixMs int64, limit int) ([]string, error) {
	query := `
SELECT artifact_id
FROM artifacts
WHERE deleted_unix_ms > 0 AND deleted_unix_ms <= ?
ORDER BY deleted_unix_ms ASC, artifact_id ASC`
	args := []any{cutoffUnixMs}
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list expired deleted artifacts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var ids []string
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			return nil, fmt.Errorf("scan expired artifact id: %w", scanErr)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate expired artifact ids: %w", err)
	}
	return ids, nil
}

// ListUnreferencedBlobs 查询不再被任何 artifact_version_files 引用的孤儿 CAS 对象记录。
func (s *SQLiteStore) ListUnreferencedBlobs(ctx context.Context, limit int) ([]contracts.ArtifactBlobRecord, error) {
	query := `
SELECT b.sha256, b.size_bytes, b.created_unix_ms, b.last_verified_unix_ms
FROM artifact_blobs b
WHERE NOT EXISTS (
	SELECT 1 FROM artifact_version_files f WHERE f.blob_sha256 = b.sha256
)
ORDER BY b.created_unix_ms ASC, b.sha256 ASC`
	var args []any
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list unreferenced artifact blobs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var blobs []contracts.ArtifactBlobRecord
	for rows.Next() {
		var (
			b        contracts.ArtifactBlobRecord
			sizeByte int64
		)
		if scanErr := rows.Scan(&b.SHA256, &sizeByte, &b.CreatedUnixMs, &b.LastVerifiedUnixMs); scanErr != nil {
			return nil, fmt.Errorf("scan unreferenced artifact blob: %w", scanErr)
		}
		if sizeByte > 0 {
			b.SizeBytes = uint64(sizeByte)
		}
		blobs = append(blobs, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate unreferenced artifact blobs: %w", err)
	}
	return blobs, nil
}

// RecordArtifactBlob 幂等登记单个已落盘 CAS 对象的元数据（供分片上传与工作区导入立即可用）。
func (s *SQLiteStore) RecordArtifactBlob(ctx context.Context, blob contracts.ArtifactBlobRecord) error {
	sha := strings.ToLower(strings.TrimSpace(blob.SHA256))
	if sha == "" {
		return fmt.Errorf("%w: blob sha256 is required", contracts.ErrInvalidArgument)
	}
	now := time.Now().UnixMilli()
	created := blob.CreatedUnixMs
	if created <= 0 {
		created = now
	}
	verified := blob.LastVerifiedUnixMs
	if verified <= 0 {
		verified = created
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO artifact_blobs (sha256, size_bytes, created_unix_ms, last_verified_unix_ms)
VALUES (?, ?, ?, ?)
ON CONFLICT(sha256) DO UPDATE SET
	last_verified_unix_ms = CASE
		WHEN excluded.last_verified_unix_ms > artifact_blobs.last_verified_unix_ms THEN excluded.last_verified_unix_ms
		ELSE artifact_blobs.last_verified_unix_ms
	END`, sha, int64(blob.SizeBytes), created, verified); err != nil {
		return fmt.Errorf("record artifact blob %q: %w", sha, err)
	}
	return nil
}

// DeleteBlobRecord 在确认无引用后删除 artifact_blobs 表记录。
func (s *SQLiteStore) DeleteBlobRecord(ctx context.Context, sha256 string) error {
	_, err := s.DeleteUnreferencedBlobRecord(ctx, sha256)
	return err
}

// DeleteUnreferencedBlobRecord 仅在无 artifact_version_files 引用时原子删除 artifact_blobs 记录，
// 返回 true 表示确实删除了孤儿记录，调用方可安全删除对应物理 CAS 文件。
func (s *SQLiteStore) DeleteUnreferencedBlobRecord(ctx context.Context, sha256 string) (bool, error) {
	sha := strings.ToLower(strings.TrimSpace(sha256))
	if sha == "" {
		return false, fmt.Errorf("%w: blob sha256 is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `
DELETE FROM artifact_blobs
WHERE sha256 = ?
  AND NOT EXISTS (
    SELECT 1 FROM artifact_version_files WHERE blob_sha256 = ?
  )`, sha, sha)
	if err != nil {
		return false, fmt.Errorf("delete artifact blob record %q: %w", sha, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected delete artifact blob %q: %w", sha, err)
	}
	return affected > 0, nil
}

// MarkArtifactSeen 单调推进指定产物的已读版本水位 MAX(seen_version, version)，返回推进后的水位值。
func (s *SQLiteStore) MarkArtifactSeen(ctx context.Context, artifactID string, version uint64, _ int64) (uint64, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return 0, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin mark artifact seen tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
UPDATE artifacts
SET seen_version = MAX(seen_version, ?)
WHERE artifact_id = ?`, int64(version), artID)
	if err != nil {
		return 0, fmt.Errorf("mark artifact %q seen v%d: %w", artID, version, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("rows affected mark artifact seen %q: %w", artID, err)
	}
	if affected == 0 {
		return 0, contracts.ErrNotFound
	}

	var seenVer int64
	if err := tx.QueryRowContext(ctx, `SELECT seen_version FROM artifacts WHERE artifact_id = ?`, artID).Scan(&seenVer); err != nil {
		return 0, fmt.Errorf("query updated seen_version for %q: %w", artID, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit mark artifact seen %q: %w", artID, err)
	}
	if seenVer < 0 {
		seenVer = 0
	}
	return uint64(seenVer), nil
}

// CountArtifactComments 统计指定产物的未解决（OPEN）评论线程总数与未发送草稿（OPEN 且 sent_unix_ms=0）线程数。
func (s *SQLiteStore) CountArtifactComments(ctx context.Context, artifactID string) (uint32, uint32, error) {
	artID := strings.TrimSpace(artifactID)
	if artID == "" {
		return 0, 0, fmt.Errorf("%w: artifact_id is required", contracts.ErrInvalidArgument)
	}
	var (
		openCount   int64
		unsentCount int64
	)
	err := s.sqlDB.QueryRowContext(ctx, `
SELECT
	COUNT(*),
	COALESCE(SUM(CASE WHEN sent_unix_ms = 0 OR EXISTS (SELECT 1 FROM comment_entries ce WHERE ce.thread_id = comment_threads.thread_id AND ce.author_kind = ? AND ce.sent_unix_ms = 0) THEN 1 ELSE 0 END), 0)
FROM comment_threads
WHERE target_kind = ? AND target_id = ? AND status = ?`,
		int32(corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER),
		int32(corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT),
		artID,
		int32(corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN),
	).Scan(&openCount, &unsentCount)
	if err != nil {
		return 0, 0, fmt.Errorf("count artifact comments for %q: %w", artID, err)
	}
	if openCount < 0 {
		openCount = 0
	}
	if unsentCount < 0 {
		unsentCount = 0
	}
	return uint32(openCount), uint32(unsentCount), nil
}

// ==============================
// 私有扫描、游标编解码与事务辅助
// ==============================

const selectArtifactColumns = `
SELECT
	a.artifact_id, a.project_id, a.creator_session_id, a.latest_session_id,
	a.title, a.type_name, a.provider_plugin_id, a.head_version, a.seen_version,
	a.linked_mount_id, a.linked_relative_path,
	a.created_unix_ms, a.updated_unix_ms, a.deleted_unix_ms`

type artifactListCursor struct {
	UpdatedUnixMs int64  `json:"u"`
	ArtifactID    string `json:"id"`
}

func encodeArtifactCursor(updatedUnixMs int64, artifactID string) string {
	raw, _ := json.Marshal(artifactListCursor{
		UpdatedUnixMs: updatedUnixMs,
		ArtifactID:    artifactID,
	})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeArtifactCursor(cur string) (int64, string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cur)
	if err != nil {
		return 0, "", err
	}
	var c artifactListCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return 0, "", err
	}
	if strings.TrimSpace(c.ArtifactID) == "" {
		return 0, "", errors.New("empty artifact cursor id")
	}
	return c.UpdatedUnixMs, c.ArtifactID, nil
}

func scanArtifactRecord(scanner rowScanner) (contracts.ArtifactRecord, error) {
	var (
		rec     contracts.ArtifactRecord
		headVer int64
		seenVer int64
	)
	if err := scanner.Scan(
		&rec.ArtifactID,
		&rec.ProjectID,
		&rec.CreatorSessionID,
		&rec.LatestSessionID,
		&rec.Title,
		&rec.TypeName,
		&rec.ProviderPluginID,
		&headVer,
		&seenVer,
		&rec.LinkedMountID,
		&rec.LinkedRelativePath,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
		&rec.DeletedUnixMs,
	); err != nil {
		return contracts.ArtifactRecord{}, err
	}
	if headVer > 0 {
		rec.HeadVersion = uint64(headVer)
	}
	if seenVer > 0 {
		rec.SeenVersion = uint64(seenVer)
	}
	return rec, nil
}

func scanArtifactVersionRecord(scanner rowScanner) (contracts.ArtifactVersionRecord, error) {
	var (
		rec        contracts.ArtifactVersionRecord
		verInt     int64
		fmtVerInt  int64
		fileCount  int64
		totalBytes int64
	)
	if err := scanner.Scan(
		&rec.ArtifactID,
		&verInt,
		&rec.TypeName,
		&fmtVerInt,
		&rec.AuthorSessionID,
		&rec.Note,
		&fileCount,
		&totalBytes,
		&rec.CreatedUnixMs,
	); err != nil {
		return contracts.ArtifactVersionRecord{}, err
	}
	if verInt > 0 {
		rec.Version = uint64(verInt)
	}
	if fmtVerInt > 0 {
		rec.FormatVersion = uint32(fmtVerInt)
	}
	if fileCount > 0 {
		rec.FileCount = uint32(fileCount)
	}
	if totalBytes > 0 {
		rec.TotalBytes = uint64(totalBytes)
	}
	return rec, nil
}

func getArtifactWithQuerier(ctx context.Context, q queryRower, artifactID string, includeDeleted bool) (*contracts.ArtifactRecord, error) {
	row := q.QueryRowContext(ctx, selectArtifactColumns+` FROM artifacts a WHERE a.artifact_id = ?`, artifactID)
	rec, err := scanArtifactRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get artifact %q: %w", artifactID, err)
	}
	if !includeDeleted && rec.DeletedUnixMs > 0 {
		return nil, contracts.ErrNotFound
	}
	return &rec, nil
}

func upsertArtifactBlobsTx(ctx context.Context, tx *sql.Tx, blobs []contracts.ArtifactBlobRecord, now int64) error {
	for _, b := range blobs {
		sha := strings.ToLower(strings.TrimSpace(b.SHA256))
		if sha == "" {
			continue
		}
		created := b.CreatedUnixMs
		if created <= 0 {
			created = now
		}
		verified := b.LastVerifiedUnixMs
		if verified <= 0 {
			verified = created
		}
		if _, err := tx.ExecContext(ctx, `
INSERT INTO artifact_blobs (sha256, size_bytes, created_unix_ms, last_verified_unix_ms)
VALUES (?, ?, ?, ?)
ON CONFLICT(sha256) DO NOTHING`, sha, int64(b.SizeBytes), created, verified); err != nil {
			return fmt.Errorf("upsert artifact blob %q: %w", sha, err)
		}
	}
	return nil
}

func insertArtifactVersionAndFilesTx(
	ctx context.Context,
	tx *sql.Tx,
	ver contracts.ArtifactVersionRecord,
	files []contracts.ArtifactVersionFileRecord,
) error {
	fileCount := ver.FileCount
	if fileCount == 0 && len(files) > 0 {
		fileCount = uint32(len(files))
	}
	totalBytes := ver.TotalBytes
	if totalBytes == 0 && len(files) > 0 {
		for _, f := range files {
			totalBytes += f.SizeBytes
		}
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO artifact_versions (
	artifact_id, version, type_name, format_version,
	author_session_id, note, file_count, total_bytes, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ver.ArtifactID,
		int64(ver.Version),
		strings.TrimSpace(ver.TypeName),
		int64(ver.FormatVersion),
		strings.TrimSpace(ver.AuthorSessionID),
		ver.Note,
		int64(fileCount),
		int64(totalBytes),
		ver.CreatedUnixMs,
	); err != nil {
		return fmt.Errorf("insert artifact version %q v%d: %w", ver.ArtifactID, ver.Version, err)
	}

	for _, f := range files {
		if _, err := tx.ExecContext(ctx, `
INSERT INTO artifact_version_files (
	artifact_id, version, path, blob_sha256, size_bytes, mime_type
) VALUES (?, ?, ?, ?, ?, ?)`,
			ver.ArtifactID,
			int64(ver.Version),
			f.Path,
			strings.ToLower(strings.TrimSpace(f.BlobSHA256)),
			int64(f.SizeBytes),
			strings.TrimSpace(f.MimeType),
		); err != nil {
			return fmt.Errorf("insert artifact version file %q v%d %q: %w", ver.ArtifactID, ver.Version, f.Path, err)
		}
	}
	return nil
}

// ListArtifactLinkedSessions 查询 artifact_session_links 表中关联至指定产物的全部会话 ID。
func (s *SQLiteStore) ListArtifactLinkedSessions(ctx context.Context, artifactID string) ([]string, error) {
	aid := strings.TrimSpace(artifactID)
	if aid == "" {
		return nil, nil
	}
	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT session_id
FROM artifact_session_links
WHERE artifact_id = ?`, aid)
	if err != nil {
		return nil, fmt.Errorf("list artifact_session_links for %q: %w", aid, err)
	}
	defer func() { _ = rows.Close() }()

	var out []string
	for rows.Next() {
		var sid string
		if scanErr := rows.Scan(&sid); scanErr != nil {
			return nil, fmt.Errorf("scan artifact_session_links: %w", scanErr)
		}
		if trimmed := strings.TrimSpace(sid); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate artifact_session_links: %w", err)
	}
	return out, nil
}

func touchArtifactSessionLinkTx(ctx context.Context, tx *sql.Tx, sessionID, artifactID string, touchedUnixMs int64) error {
	var exists int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sessionID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		// 若调用方传入逻辑会话 ID 但未在 sessions 表建档，则保留主表字段记录，不触发外键错误。
		return nil
	}
	if err != nil {
		return fmt.Errorf("check session %q exists for artifact link: %w", sessionID, err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO artifact_session_links (session_id, artifact_id, touched_unix_ms)
VALUES (?, ?, ?)
ON CONFLICT(session_id, artifact_id) DO UPDATE SET
	touched_unix_ms = CASE
		WHEN excluded.touched_unix_ms > artifact_session_links.touched_unix_ms THEN excluded.touched_unix_ms
		ELSE artifact_session_links.touched_unix_ms
	END`, sessionID, artifactID, touchedUnixMs); err != nil {
		return fmt.Errorf("upsert artifact_session_links (%q, %q): %w", sessionID, artifactID, err)
	}
	return nil
}
