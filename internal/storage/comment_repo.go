package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// 编译期接口契约断言：确保 SQLiteStore 完整实现 CommentRepository。
var _ contracts.CommentRepository = (*SQLiteStore)(nil)

// ==============================
// 统一评论线程与条目持久化仓储（v33 · design/0071 & design/0055）
// ==============================

// ListCommentThreads 按目标类型、目标 ID、创建会话、解决态与未发送态筛选评论线程并附带全部升序评论条目。
func (s *SQLiteStore) ListCommentThreads(ctx context.Context, filter contracts.CommentListFilter) ([]contracts.CommentThreadRecord, error) {
	var (
		conds []string
		args  []any
	)
	if filter.TargetKind != corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED {
		conds = append(conds, "target_kind = ?")
		args = append(args, int32(filter.TargetKind))
	}
	if tid := strings.TrimSpace(filter.TargetID); tid != "" {
		conds = append(conds, "target_id = ?")
		args = append(args, tid)
	}
	if sid := strings.TrimSpace(filter.CreatorSessionID); sid != "" {
		conds = append(conds, "creator_session_id = ?")
		args = append(args, sid)
	}
	if !filter.IncludeResolved {
		conds = append(conds, "status = ?")
		args = append(args, int32(corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN))
	}
	if filter.OnlyUnsent {
		conds = append(conds, "(status = ? AND (sent_unix_ms = 0 OR EXISTS (SELECT 1 FROM comment_entries ce WHERE ce.thread_id = comment_threads.thread_id AND ce.author_kind = ? AND ce.sent_unix_ms = 0)))")
		args = append(args,
			int32(corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN),
			int32(corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER),
		)
	}

	query := selectCommentThreadColumns + " FROM comment_threads"
	if len(conds) > 0 {
		query += " WHERE " + strings.Join(conds, " AND ")
	}
	query += " ORDER BY created_unix_ms ASC, thread_id ASC"

	rows, err := s.sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list comment threads: %w", err)
	}
	defer func() { _ = rows.Close() }()

	threads := make([]contracts.CommentThreadRecord, 0)
	threadIDs := make([]string, 0)
	for rows.Next() {
		rec, scanErr := scanCommentThreadRecord(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan comment thread: %w", scanErr)
		}
		threads = append(threads, rec)
		threadIDs = append(threadIDs, rec.ThreadID)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate comment threads: %w", err)
	}
	if len(threads) == 0 {
		return threads, nil
	}

	entriesByThread, err := loadEntriesForThreads(ctx, s.sqlDB, threadIDs)
	if err != nil {
		return nil, err
	}
	for i := range threads {
		threads[i].Entries = entriesByThread[threads[i].ThreadID]
	}
	return threads, nil
}

// GetCommentThread 按 threadID 查询完整评论线程与升序条目；不存在返回 [contracts.ErrNotFound]。
func (s *SQLiteStore) GetCommentThread(ctx context.Context, threadID string) (*contracts.CommentThreadRecord, error) {
	id := strings.TrimSpace(threadID)
	if id == "" {
		return nil, fmt.Errorf("%w: thread_id is required", contracts.ErrInvalidArgument)
	}
	return getCommentThreadWithQuerier(ctx, s.sqlDB, id)
}

// CreateCommentThread 在单个写事务内校验单目标线程数上限与字数红线后创建评论线程及首条评论。
func (s *SQLiteStore) CreateCommentThread(
	ctx context.Context,
	thread contracts.CommentThreadRecord,
	firstEntry contracts.CommentEntryRecord,
) (*contracts.CommentThreadRecord, error) {
	tid := strings.TrimSpace(thread.ThreadID)
	targetID := strings.TrimSpace(thread.TargetID)
	cid := strings.TrimSpace(firstEntry.CommentID)
	if tid == "" || targetID == "" || cid == "" || thread.TargetKind == corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED {
		return nil, fmt.Errorf("%w: thread_id, target_kind, target_id and comment_id are required", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(firstEntry.Body) == "" {
		return nil, fmt.Errorf("%w: comment body cannot be empty", contracts.ErrInvalidArgument)
	}
	if utf8.RuneCountInString(firstEntry.Body) > contracts.ArtifactMaxCommentBodyChars {
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonCommentLimitExceeded,
			"comment body exceeds maximum length",
			map[string]string{"limit": strconv.Itoa(contracts.ArtifactMaxCommentBodyChars)},
		)
	}

	now := time.Now().UnixMilli()
	if thread.CreatedUnixMs <= 0 {
		thread.CreatedUnixMs = now
	}
	if thread.UpdatedUnixMs <= 0 {
		thread.UpdatedUnixMs = thread.CreatedUnixMs
	}
	if thread.Status == corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_UNSPECIFIED {
		thread.Status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN
	}
	anchorJSON := strings.TrimSpace(thread.AnchorJSON)
	if anchorJSON == "" {
		anchorJSON = "{}"
	}
	if firstEntry.AuthorKind == corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_UNSPECIFIED {
		firstEntry.AuthorKind = corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER
	}
	if firstEntry.CreatedUnixMs <= 0 {
		firstEntry.CreatedUnixMs = thread.CreatedUnixMs
	}
	firstEntry.ThreadID = tid
	firstEntry.Seq = 1

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin create comment thread tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var threadCount int
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM comment_threads WHERE target_kind = ? AND target_id = ?`,
		int32(thread.TargetKind), targetID,
	).Scan(&threadCount); err != nil {
		return nil, fmt.Errorf("count comment threads for target (%d, %q): %w", thread.TargetKind, targetID, err)
	}
	if threadCount >= contracts.ArtifactMaxThreadsPerTarget {
		return nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonCommentLimitExceeded,
			"maximum comment thread count per target reached",
			map[string]string{"limit": strconv.Itoa(contracts.ArtifactMaxThreadsPerTarget)},
		)
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO comment_threads (
	thread_id, target_kind, target_id, creator_session_id, anchor_json,
	status, sent_session_id, sent_unix_ms, created_unix_ms, updated_unix_ms, resolved_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		tid,
		int32(thread.TargetKind),
		targetID,
		strings.TrimSpace(thread.CreatorSessionID),
		anchorJSON,
		int32(thread.Status),
		strings.TrimSpace(thread.SentSessionID),
		thread.SentUnixMs,
		thread.CreatedUnixMs,
		thread.UpdatedUnixMs,
		thread.ResolvedUnixMs,
	); err != nil {
		if isUniqueConstraintError(err) {
			return nil, fmt.Errorf("%w: comment thread %q already exists", contracts.ErrAlreadyExists, tid)
		}
		return nil, fmt.Errorf("insert comment thread %q: %w", tid, err)
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO comment_entries (
	comment_id, thread_id, seq, author_kind, author_session_id, body, sent_unix_ms, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		cid,
		tid,
		int64(firstEntry.Seq),
		int32(firstEntry.AuthorKind),
		strings.TrimSpace(firstEntry.AuthorSessionID),
		firstEntry.Body,
		firstEntry.SentUnixMs,
		firstEntry.CreatedUnixMs,
	); err != nil {
		return nil, fmt.Errorf("insert first comment entry %q: %w", cid, err)
	}

	created, err := getCommentThreadWithQuerier(ctx, tx, tid)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit create comment thread %q: %w", tid, err)
	}
	return created, nil
}

// AppendCommentEntry 向既有评论线程追加一条回复，严格执行单线程 200 条与单条 4000 字符上限，
// 并分配严格递增的 seq（受 UNIQUE(thread_id, seq) 约束保护）。
func (s *SQLiteStore) AppendCommentEntry(
	ctx context.Context,
	threadID string,
	entry contracts.CommentEntryRecord,
) (*contracts.CommentThreadRecord, *contracts.CommentEntryRecord, error) {
	tid := strings.TrimSpace(threadID)
	cid := strings.TrimSpace(entry.CommentID)
	if tid == "" || cid == "" {
		return nil, nil, fmt.Errorf("%w: thread_id and comment_id are required", contracts.ErrInvalidArgument)
	}
	if strings.TrimSpace(entry.Body) == "" {
		return nil, nil, fmt.Errorf("%w: comment body cannot be empty", contracts.ErrInvalidArgument)
	}
	if utf8.RuneCountInString(entry.Body) > contracts.ArtifactMaxCommentBodyChars {
		return nil, nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonCommentLimitExceeded,
			"comment body exceeds maximum length",
			map[string]string{"limit": strconv.Itoa(contracts.ArtifactMaxCommentBodyChars)},
		)
	}

	now := time.Now().UnixMilli()
	if entry.CreatedUnixMs <= 0 {
		entry.CreatedUnixMs = now
	}
	if entry.AuthorKind == corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_UNSPECIFIED {
		entry.AuthorKind = corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("begin append comment entry tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM comment_threads WHERE thread_id = ?`, tid).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, nil, fmt.Errorf("check comment thread %q exists: %w", tid, err)
	}

	var (
		entryCount int
		maxSeq     int64
	)
	if err := tx.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(MAX(seq), 0)
FROM comment_entries
WHERE thread_id = ?`, tid).Scan(&entryCount, &maxSeq); err != nil {
		return nil, nil, fmt.Errorf("count comment entries for thread %q: %w", tid, err)
	}
	if entryCount >= contracts.ArtifactMaxEntriesPerThread {
		return nil, nil, contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonCommentLimitExceeded,
			"maximum comment entries per thread reached",
			map[string]string{"limit": strconv.Itoa(contracts.ArtifactMaxEntriesPerThread)},
		)
	}

	entry.ThreadID = tid
	entry.Seq = uint32(maxSeq + 1)
	if _, err := tx.ExecContext(ctx, `
INSERT INTO comment_entries (
	comment_id, thread_id, seq, author_kind, author_session_id, body, sent_unix_ms, created_unix_ms
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		cid,
		tid,
		int64(entry.Seq),
		int32(entry.AuthorKind),
		strings.TrimSpace(entry.AuthorSessionID),
		entry.Body,
		entry.SentUnixMs,
		entry.CreatedUnixMs,
	); err != nil {
		return nil, nil, fmt.Errorf("insert comment entry %q for thread %q: %w", cid, tid, err)
	}

	if _, err := tx.ExecContext(ctx, `
UPDATE comment_threads
SET updated_unix_ms = ?
WHERE thread_id = ?`, entry.CreatedUnixMs, tid); err != nil {
		return nil, nil, fmt.Errorf("update comment thread %q updated_unix_ms: %w", tid, err)
	}

	updatedThread, err := getCommentThreadWithQuerier(ctx, tx, tid)
	if err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("commit append comment entry %q: %w", cid, err)
	}
	entryCopy := entry
	return updatedThread, &entryCopy, nil
}

// SetCommentThreadResolved 切换评论线程的解决状态（OPEN <-> RESOLVED）。
func (s *SQLiteStore) SetCommentThreadResolved(ctx context.Context, threadID string, resolved bool, nowUnixMs int64) (*contracts.CommentThreadRecord, error) {
	tid := strings.TrimSpace(threadID)
	if tid == "" {
		return nil, fmt.Errorf("%w: thread_id is required", contracts.ErrInvalidArgument)
	}
	if nowUnixMs <= 0 {
		nowUnixMs = time.Now().UnixMilli()
	}

	status := corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_OPEN
	resolvedMs := int64(0)
	if resolved {
		status = corev1.CommentThreadStatus_COMMENT_THREAD_STATUS_RESOLVED
		resolvedMs = nowUnixMs
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE comment_threads
SET status = ?, resolved_unix_ms = ?, updated_unix_ms = ?
WHERE thread_id = ?`, int32(status), resolvedMs, nowUnixMs, tid)
	if err != nil {
		return nil, fmt.Errorf("set comment thread %q resolved=%v: %w", tid, resolved, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("rows affected set comment thread resolved %q: %w", tid, err)
	}
	if affected == 0 {
		return nil, contracts.ErrNotFound
	}
	return getCommentThreadWithQuerier(ctx, s.sqlDB, tid)
}

// UpdateCommentThreadAnchor 更新评论线程重锚定后的 anchor_json 元数据。
func (s *SQLiteStore) UpdateCommentThreadAnchor(ctx context.Context, threadID, anchorJSON string, updatedUnixMs int64) error {
	tid := strings.TrimSpace(threadID)
	if tid == "" {
		return fmt.Errorf("%w: thread_id is required", contracts.ErrInvalidArgument)
	}
	if updatedUnixMs <= 0 {
		updatedUnixMs = time.Now().UnixMilli()
	}
	trimmedAnchor := strings.TrimSpace(anchorJSON)
	if trimmedAnchor == "" {
		trimmedAnchor = "{}"
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `
UPDATE comment_threads
SET anchor_json = ?, updated_unix_ms = ?
WHERE thread_id = ?`, trimmedAnchor, updatedUnixMs, tid)
	if err != nil {
		return fmt.Errorf("update comment thread %q anchor: %w", tid, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected update anchor %q: %w", tid, err)
	}
	if affected == 0 {
		return contracts.ErrNotFound
	}
	return nil
}

// DeleteCommentThread 删除整条评论线程及其级联评论条目。
func (s *SQLiteStore) DeleteCommentThread(ctx context.Context, threadID string) (bool, error) {
	tid := strings.TrimSpace(threadID)
	if tid == "" {
		return false, fmt.Errorf("%w: thread_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	res, err := s.sqlDB.ExecContext(ctx, `DELETE FROM comment_threads WHERE thread_id = ?`, tid)
	if err != nil {
		return false, fmt.Errorf("delete comment thread %q: %w", tid, err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("rows affected delete comment thread %q: %w", tid, err)
	}
	return affected > 0, nil
}

// DeleteUnsentComment 删除单条尚未发送的评论草稿；若所在线程已无其余条目则一并删除线程。
// 若目标评论已标记发送（sent_unix_ms > 0），则拒绝删除并返回 [contracts.ErrPreconditionFailed]。
func (s *SQLiteStore) DeleteUnsentComment(ctx context.Context, commentID string) (bool, bool, string, corev1.CommentTargetKind, string, error) {
	deleted, threadDeleted, th, err := s.DeleteUnsentCommentWithThread(ctx, commentID)
	if th == nil {
		return deleted, threadDeleted, "", corev1.CommentTargetKind_COMMENT_TARGET_KIND_UNSPECIFIED, "", err
	}
	return deleted, threadDeleted, th.ThreadID, th.TargetKind, th.TargetID, err
}

// DeleteUnsentCommentWithThread 在单事务内删除未发送评论草稿并返回原评论线程元数据（含 creator_session_id），
// 供上层事件总线在空线程被级联移除时仍能精准投递至按单 session_id 订阅的客户端。
func (s *SQLiteStore) DeleteUnsentCommentWithThread(ctx context.Context, commentID string) (bool, bool, *contracts.CommentThreadRecord, error) {
	cid := strings.TrimSpace(commentID)
	if cid == "" {
		return false, false, nil, fmt.Errorf("%w: comment_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return false, false, nil, fmt.Errorf("begin delete unsent comment tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var (
		threadRec     contracts.CommentThreadRecord
		entrySentMs   int64
		targetKindInt int32
		statusInt     int32
	)
	err = tx.QueryRowContext(ctx, `
SELECT
	e.thread_id, e.sent_unix_ms,
	t.target_kind, t.target_id, t.creator_session_id, t.anchor_json,
	t.status, t.sent_session_id, t.sent_unix_ms, t.created_unix_ms, t.updated_unix_ms, t.resolved_unix_ms
FROM comment_entries e
JOIN comment_threads t ON t.thread_id = e.thread_id
WHERE e.comment_id = ?`, cid).Scan(
		&threadRec.ThreadID,
		&entrySentMs,
		&targetKindInt,
		&threadRec.TargetID,
		&threadRec.CreatorSessionID,
		&threadRec.AnchorJSON,
		&statusInt,
		&threadRec.SentSessionID,
		&threadRec.SentUnixMs,
		&threadRec.CreatedUnixMs,
		&threadRec.UpdatedUnixMs,
		&threadRec.ResolvedUnixMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil, nil
	}
	if err != nil {
		return false, false, nil, fmt.Errorf("query comment entry %q: %w", cid, err)
	}

	threadRec.TargetKind = corev1.CommentTargetKind(targetKindInt)
	threadRec.Status = corev1.CommentThreadStatus(statusInt)
	if entrySentMs > 0 || threadRec.SentUnixMs > 0 {
		return false, false, &threadRec, fmt.Errorf("%w: cannot delete already sent comment %q", contracts.ErrPreconditionFailed, cid)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM comment_entries WHERE comment_id = ?`, cid); err != nil {
		return false, false, &threadRec, fmt.Errorf("delete unsent comment entry %q: %w", cid, err)
	}

	var remaining int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM comment_entries WHERE thread_id = ?`, threadRec.ThreadID).Scan(&remaining); err != nil {
		return false, false, &threadRec, fmt.Errorf("count remaining entries in thread %q: %w", threadRec.ThreadID, err)
	}

	threadDeleted := false
	if remaining == 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM comment_threads WHERE thread_id = ?`, threadRec.ThreadID); err != nil {
			return false, false, &threadRec, fmt.Errorf("delete empty comment thread %q: %w", threadRec.ThreadID, err)
		}
		threadDeleted = true
	} else {
		if _, err := tx.ExecContext(ctx, `UPDATE comment_threads SET updated_unix_ms = ? WHERE thread_id = ?`, time.Now().UnixMilli(), threadRec.ThreadID); err != nil {
			return false, false, &threadRec, fmt.Errorf("update thread %q updated_unix_ms: %w", threadRec.ThreadID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return false, false, &threadRec, fmt.Errorf("commit delete unsent comment %q: %w", cid, err)
	}
	return true, threadDeleted, &threadRec, nil
}

// MarkCommentsSent 批量将未发送的评论线程及其内部草稿条目标记为已发送至指定会话（幂等不覆写首次发送时间）。
func (s *SQLiteStore) MarkCommentsSent(ctx context.Context, threadIDs []string, sessionID string, sentUnixMs int64) (uint32, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return 0, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	if sentUnixMs <= 0 {
		sentUnixMs = time.Now().UnixMilli()
	}

	seen := make(map[string]struct{}, len(threadIDs))
	cleanIDs := make([]string, 0, len(threadIDs))
	for _, raw := range threadIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		cleanIDs = append(cleanIDs, id)
	}
	if len(cleanIDs) == 0 {
		return 0, nil
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin mark comments sent tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var marked uint32
	for _, tid := range cleanIDs {
		res, err := tx.ExecContext(ctx, `
UPDATE comment_threads
SET sent_session_id = ?, sent_unix_ms = ?, updated_unix_ms = ?
WHERE thread_id = ? AND sent_unix_ms = 0`, sid, sentUnixMs, sentUnixMs, tid)
		if err != nil {
			return 0, fmt.Errorf("mark comment thread %q sent: %w", tid, err)
		}
		threadAffected, err := res.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("rows affected mark thread %q sent: %w", tid, err)
		}
		entryRes, err := tx.ExecContext(ctx, `
UPDATE comment_entries
SET sent_unix_ms = ?
WHERE thread_id = ? AND sent_unix_ms = 0`, sentUnixMs, tid)
		if err != nil {
			return 0, fmt.Errorf("mark comment entries sent for thread %q: %w", tid, err)
		}
		entryAffected, err := entryRes.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("rows affected mark entries sent for thread %q: %w", tid, err)
		}
		if threadAffected == 0 && entryAffected > 0 {
			if _, err := tx.ExecContext(ctx, `
UPDATE comment_threads
SET updated_unix_ms = ?
WHERE thread_id = ?`, sentUnixMs, tid); err != nil {
				return 0, fmt.Errorf("update comment thread %q updated_unix_ms: %w", tid, err)
			}
		}
		if threadAffected > 0 || entryAffected > 0 {
			marked++
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit mark comments sent: %w", err)
	}
	return marked, nil
}

// ==============================
// 私有列投影、扫描与批量条目装载辅助
// ==============================

const selectCommentThreadColumns = `
SELECT
	thread_id, target_kind, target_id, creator_session_id, anchor_json,
	status, sent_session_id, sent_unix_ms, created_unix_ms, updated_unix_ms, resolved_unix_ms`

func scanCommentThreadRecord(scanner rowScanner) (contracts.CommentThreadRecord, error) {
	var (
		rec           contracts.CommentThreadRecord
		targetKindInt int32
		statusInt     int32
	)
	if err := scanner.Scan(
		&rec.ThreadID,
		&targetKindInt,
		&rec.TargetID,
		&rec.CreatorSessionID,
		&rec.AnchorJSON,
		&statusInt,
		&rec.SentSessionID,
		&rec.SentUnixMs,
		&rec.CreatedUnixMs,
		&rec.UpdatedUnixMs,
		&rec.ResolvedUnixMs,
	); err != nil {
		return contracts.CommentThreadRecord{}, err
	}
	rec.TargetKind = corev1.CommentTargetKind(targetKindInt)
	rec.Status = corev1.CommentThreadStatus(statusInt)
	return rec, nil
}

func getCommentThreadWithQuerier(ctx context.Context, q queryRower, threadID string) (*contracts.CommentThreadRecord, error) {
	row := q.QueryRowContext(ctx, selectCommentThreadColumns+` FROM comment_threads WHERE thread_id = ?`, threadID)
	rec, err := scanCommentThreadRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, contracts.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get comment thread %q: %w", threadID, err)
	}
	entriesMap, err := loadEntriesForThreads(ctx, q, []string{rec.ThreadID})
	if err != nil {
		return nil, err
	}
	rec.Entries = entriesMap[rec.ThreadID]
	return &rec, nil
}

func loadEntriesForThreads(ctx context.Context, q queryRower, threadIDs []string) (map[string][]contracts.CommentEntryRecord, error) {
	out := make(map[string][]contracts.CommentEntryRecord, len(threadIDs))
	if len(threadIDs) == 0 {
		return out, nil
	}

	// 分批 IN 查询避免超大列表触碰 SQLite 变量上限（999）。
	const batchSize = 200
	for start := 0; start < len(threadIDs); start += batchSize {
		end := min(start+batchSize, len(threadIDs))
		batch := threadIDs[start:end]

		placeholders := make([]string, len(batch))
		args := make([]any, len(batch))
		for i, id := range batch {
			placeholders[i] = "?"
			args[i] = id
		}

		rows, err := q.QueryContext(ctx, `
SELECT comment_id, thread_id, seq, author_kind, author_session_id, body, sent_unix_ms, created_unix_ms
FROM comment_entries
WHERE thread_id IN (`+strings.Join(placeholders, ",")+`)
ORDER BY thread_id ASC, seq ASC`, args...)
		if err != nil {
			return nil, fmt.Errorf("query comment entries: %w", err)
		}
		for rows.Next() {
			var (
				e             contracts.CommentEntryRecord
				seqInt        int64
				authorKindInt int32
			)
			if scanErr := rows.Scan(
				&e.CommentID,
				&e.ThreadID,
				&seqInt,
				&authorKindInt,
				&e.AuthorSessionID,
				&e.Body,
				&e.SentUnixMs,
				&e.CreatedUnixMs,
			); scanErr != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("scan comment entry: %w", scanErr)
			}
			if seqInt > 0 {
				e.Seq = uint32(seqInt)
			}
			e.AuthorKind = corev1.CommentAuthorKind(authorKindInt)
			out[e.ThreadID] = append(out[e.ThreadID], e)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("iterate comment entries: %w", err)
		}
		_ = rows.Close()
	}
	return out, nil
}
