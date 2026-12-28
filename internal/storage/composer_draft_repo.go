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
)

// ==============================
// 私有草稿键规范化与扫描辅助
// ==============================

var _ contracts.ComposerDraftStore = (*SQLiteStore)(nil)

const maxComposerDraftKeyBytes = 256
const maxComposerDraftMarkupBytes = 1 << 20 // 1 MiB 纯文本/富标记草稿上限

func normalizeComposerDraftKey(rawKey, rawSessionID string) (draftKey string, sessionID string, err error) {
	draftKey = strings.TrimSpace(rawKey)
	sessionID = strings.TrimSpace(rawSessionID)
	if draftKey == "" {
		if sessionID != "" {
			draftKey = contracts.SessionDraftKey(sessionID)
		} else {
			return "", "", fmt.Errorf("%w: draft_key is required", contracts.ErrInvalidArgument)
		}
	}
	if len(draftKey) > maxComposerDraftKeyBytes {
		return "", "", fmt.Errorf("%w: draft_key exceeds %d bytes", contracts.ErrInvalidArgument, maxComposerDraftKeyBytes)
	}
	if strings.HasPrefix(draftKey, contracts.SessionDraftKeyPrefix) {
		derived := strings.TrimSpace(strings.TrimPrefix(draftKey, contracts.SessionDraftKeyPrefix))
		if derived == "" {
			return "", "", fmt.Errorf("%w: session draft_key missing session_id", contracts.ErrInvalidArgument)
		}
		if sessionID != "" && sessionID != derived {
			return "", "", fmt.Errorf("%w: draft_key session_id mismatch", contracts.ErrInvalidArgument)
		}
		sessionID = derived
	} else if draftKey == contracts.WelcomeDraftKey {
		sessionID = ""
	}
	return draftKey, sessionID, nil
}

func scanComposerDraft(row interface{ Scan(...any) error }) (*contracts.ComposerDraftRecord, error) {
	var (
		rec         contracts.ComposerDraftRecord
		payloadJSON string
	)
	if err := row.Scan(&rec.DraftKey, &rec.SessionID, &rec.Markup, &payloadJSON, &rec.UpdatedUnixMs); err != nil {
		return nil, err
	}
	atts, extraJSON, err := decodeDraftPayloadJSON(payloadJSON)
	if err != nil {
		return nil, err
	}
	rec.Attachments = atts
	rec.PayloadJSON = extraJSON
	return &rec, nil
}

func queryComposerDraft(ctx context.Context, q queryRower, draftKey string) (*contracts.ComposerDraftRecord, error) {
	rec, err := scanComposerDraft(q.QueryRowContext(ctx, `
SELECT draft_key, session_id, markup, payload_json, updated_unix_ms
FROM session_drafts
WHERE draft_key = ?`, draftKey))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get composer draft %q: %w", draftKey, err)
	}
	return rec, nil
}

// snapshotComposerDraft 在 GetSessionSnapshot 只读事务内读取会话草稿；不存在或解码异常时返回 nil 不阻断快照加载。
func snapshotComposerDraft(ctx context.Context, q queryRower, sessionID string) *corev1.ComposerDraft {
	rec, err := queryComposerDraft(ctx, q, contracts.SessionDraftKey(sessionID))
	if err != nil || rec == nil {
		return nil
	}
	return rec.ToProto()
}

// ==============================
// 导出输入舱草稿读写与删除方法
// ==============================

// GetComposerDraft 按草稿键读取持久化草稿；不存在时返回 nil, nil。
func (s *SQLiteStore) GetComposerDraft(ctx context.Context, draftKey string) (*contracts.ComposerDraftRecord, error) {
	key, _, err := normalizeComposerDraftKey(draftKey, "")
	if err != nil {
		return nil, err
	}
	return queryComposerDraft(ctx, s.sqlDB, key)
}

// UpsertComposerDraft 幂等持久化草稿（不写入 session_events）；若正文与附件均为空则自动删除并返回 nil, nil。
func (s *SQLiteStore) UpsertComposerDraft(ctx context.Context, record contracts.ComposerDraftRecord) (*contracts.ComposerDraftRecord, error) {
	key, sessionID, err := normalizeComposerDraftKey(record.DraftKey, record.SessionID)
	if err != nil {
		return nil, err
	}
	if len(record.Markup) > maxComposerDraftMarkupBytes {
		return nil, fmt.Errorf("%w: composer draft markup exceeds %d bytes", contracts.ErrInvalidArgument, maxComposerDraftMarkupBytes)
	}
	payloadJSON, err := encodeDraftPayloadJSON(record.Attachments, strings.TrimSpace(record.PayloadJSON))
	if err != nil {
		return nil, err
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	// 空草稿自动清理，防止数据库积压无意义的空行。
	if strings.TrimSpace(record.Markup) == "" && payloadJSON == "" {
		if _, err := s.sqlDB.ExecContext(ctx, `DELETE FROM session_drafts WHERE draft_key = ?`, key); err != nil {
			return nil, fmt.Errorf("delete empty composer draft %q: %w", key, err)
		}
		return nil, nil
	}

	nowMs := record.UpdatedUnixMs
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}

	if _, err := s.sqlDB.ExecContext(ctx, `
INSERT INTO session_drafts (draft_key, session_id, markup, payload_json, updated_unix_ms)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(draft_key) DO UPDATE SET
	session_id = excluded.session_id,
	markup = excluded.markup,
	payload_json = excluded.payload_json,
	updated_unix_ms = excluded.updated_unix_ms`,
		key, sessionID, record.Markup, payloadJSON, nowMs,
	); err != nil {
		return nil, fmt.Errorf("upsert composer draft %q: %w", key, err)
	}

	saved := &contracts.ComposerDraftRecord{
		DraftKey:      key,
		SessionID:     sessionID,
		Markup:        record.Markup,
		Attachments:   record.Attachments,
		PayloadJSON:   strings.TrimSpace(record.PayloadJSON),
		UpdatedUnixMs: nowMs,
	}
	return saved, nil
}

// DeleteComposerDraft 幂等删除指定草稿键。
func (s *SQLiteStore) DeleteComposerDraft(ctx context.Context, draftKey string) error {
	key, _, err := normalizeComposerDraftKey(draftKey, "")
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.sqlDB.ExecContext(ctx, `DELETE FROM session_drafts WHERE draft_key = ?`, key); err != nil {
		return fmt.Errorf("delete composer draft %q: %w", key, err)
	}
	return nil
}
