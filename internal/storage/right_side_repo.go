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
)

var _ contracts.SessionRightSideStore = (*SQLiteStore)(nil)

// ==============================
// 导出 Right Side 持久化仓储方法
// ==============================

// GetSessionRightSide 按会话 ID 读取持久化的 Right Side 协作面板状态；
// 若目标会话尚未持久化任何状态，则返回 nil, nil；当 sessionID 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) GetSessionRightSide(ctx context.Context, sessionID string) (*contracts.SessionRightSideRecord, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	return querySessionRightSide(ctx, s.sqlDB, sid)
}

// UpsertSessionRightSide 在乐观并发校验与安全门禁下持久化会话 Right Side 状态（不写入 events 流水）。
//
// 当 input.SessionID 为空、state_json 超出 [contracts.MaxRightSideStateBytes]、非合法 JSON 对象、
// 包含 data:image/ Base64 图片或敏感凭据键时返回 [contracts.ErrInvalidArgument]；
// 当目标会话不存在时返回 [contracts.ErrNotFound]。
// 当已有记录且 input.ExpectedRevision > 0 且服务端当前 revision > input.ExpectedRevision 时，
// 不覆写数据并返回 Conflict=true 与服务端当前权威状态。
func (s *SQLiteStore) UpsertSessionRightSide(
	ctx context.Context,
	input contracts.UpsertSessionRightSideInput,
) (*contracts.UpsertSessionRightSideResult, error) {
	sid := strings.TrimSpace(input.SessionID)
	if sid == "" {
		return nil, fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	stateJSON, err := validateRightSideStateJSON(input.StateJSON)
	if err != nil {
		return nil, err
	}

	schemaVersion := input.SchemaVersion
	if schemaVersion == 0 {
		schemaVersion = contracts.CurrentRightSideSchemaVersion
	}
	clientID := strings.TrimSpace(input.ClientID)
	nowMs := input.UpdatedUnixMs
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin upsert session right side tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 校验目标会话存在，避免在空会话上插入孤儿记录或暴露底层外键报错。
	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE session_id = ?`, sid).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: session %q", contracts.ErrNotFound, sid)
		}
		return nil, fmt.Errorf("check session %q for right side upsert: %w", sid, err)
	}

	current, err := querySessionRightSide(ctx, tx, sid)
	if err != nil {
		return nil, err
	}

	if current == nil {
		const initialRevision uint64 = 1
		if _, err := tx.ExecContext(ctx, `
INSERT INTO session_right_sides (
	session_id, schema_version, revision, state_json, updated_by_client_id, updated_unix_ms
) VALUES (?, ?, ?, ?, ?, ?)`,
			sid, int64(schemaVersion), int64(initialRevision), stateJSON, clientID, nowMs,
		); err != nil {
			return nil, fmt.Errorf("insert session right side %q: %w", sid, err)
		}
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit insert session right side %q: %w", sid, err)
		}
		return &contracts.UpsertSessionRightSideResult{
			State: &contracts.SessionRightSideRecord{
				SessionID:         sid,
				SchemaVersion:     schemaVersion,
				Revision:          initialRevision,
				StateJSON:         stateJSON,
				UpdatedByClientID: clientID,
				UpdatedUnixMs:     nowMs,
			},
			Conflict: false,
		}, nil
	}

	// 乐观并发判定：expected_revision == 0 表示无条件覆盖，> 0 时仅在匹配或领先时写入。
	if input.ExpectedRevision > 0 && current.Revision > input.ExpectedRevision {
		return &contracts.UpsertSessionRightSideResult{
			State:    current,
			Conflict: true,
		}, nil
	}

	nextRevision := current.Revision + 1
	if _, err := tx.ExecContext(ctx, `
UPDATE session_right_sides
SET schema_version = ?,
	revision = ?,
	state_json = ?,
	updated_by_client_id = ?,
	updated_unix_ms = ?
WHERE session_id = ?`,
		int64(schemaVersion), int64(nextRevision), stateJSON, clientID, nowMs, sid,
	); err != nil {
		return nil, fmt.Errorf("update session right side %q: %w", sid, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit update session right side %q: %w", sid, err)
	}

	return &contracts.UpsertSessionRightSideResult{
		State: &contracts.SessionRightSideRecord{
			SessionID:         sid,
			SchemaVersion:     schemaVersion,
			Revision:          nextRevision,
			StateJSON:         stateJSON,
			UpdatedByClientID: clientID,
			UpdatedUnixMs:     nowMs,
		},
		Conflict: false,
	}, nil
}

// DeleteSessionRightSide 幂等删除指定会话的 Right Side 状态；不存在时视为成功。
// 当 sessionID 为空时返回 [contracts.ErrInvalidArgument]。
func (s *SQLiteStore) DeleteSessionRightSide(ctx context.Context, sessionID string) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if _, err := s.sqlDB.ExecContext(ctx, `DELETE FROM session_right_sides WHERE session_id = ?`, sid); err != nil {
		return fmt.Errorf("delete session right side %q: %w", sid, err)
	}
	return nil
}

// ==============================
// 私有查询、快照辅助与安全校验
// ==============================

var forbiddenRightSideCredentialKeys = map[string]struct{}{
	"api_key":       {},
	"apikey":        {},
	"access_token":  {},
	"accesstoken":   {},
	"refresh_token": {},
	"refreshtoken":  {},
	"authorization": {},
	"password":      {},
	"secret":        {},
	"cookie":        {},
	"cookies":       {},
}

func scanSessionRightSide(row interface{ Scan(...any) error }) (*contracts.SessionRightSideRecord, error) {
	var (
		rec           contracts.SessionRightSideRecord
		schemaVersion int64
		revision      int64
	)
	if err := row.Scan(
		&rec.SessionID,
		&schemaVersion,
		&revision,
		&rec.StateJSON,
		&rec.UpdatedByClientID,
		&rec.UpdatedUnixMs,
	); err != nil {
		return nil, err
	}
	if schemaVersion > 0 {
		rec.SchemaVersion = uint32(schemaVersion)
	}
	if revision > 0 {
		rec.Revision = uint64(revision)
	}
	return &rec, nil
}

func querySessionRightSide(ctx context.Context, q queryRower, sessionID string) (*contracts.SessionRightSideRecord, error) {
	rec, err := scanSessionRightSide(q.QueryRowContext(ctx, `
SELECT session_id, schema_version, revision, state_json, updated_by_client_id, updated_unix_ms
FROM session_right_sides
WHERE session_id = ?`, sessionID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get session right side %q: %w", sessionID, err)
	}
	return rec, nil
}

// snapshotSessionRightSide 在 GetSessionSnapshot 只读事务内读取会话 Right Side 状态；
// 不存在或读取异常时返回 nil，不阻断快照加载且不触发任何写操作。
func snapshotSessionRightSide(ctx context.Context, q queryRower, sessionID string) *corev1.SessionRightSideState {
	rec, err := querySessionRightSide(ctx, q, sessionID)
	if err != nil || rec == nil {
		return nil
	}
	return rec.ToProto()
}

// validateRightSideStateJSON 校验 state_json 的非空性、256 KiB 体积上限、JSON 对象合法性，
// 并拦截 data:image/ Base64 图片与敏感凭据键，防止大体积二进制或凭据泄漏入库。
func validateRightSideStateJSON(raw string) (string, error) {
	if len(raw) > contracts.MaxRightSideStateBytes {
		return "", fmt.Errorf("%w: state_json exceeds %d bytes", contracts.ErrInvalidArgument, contracts.MaxRightSideStateBytes)
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: state_json is required", contracts.ErrInvalidArgument)
	}
	if len(trimmed) > contracts.MaxRightSideStateBytes {
		return "", fmt.Errorf("%w: state_json exceeds %d bytes", contracts.ErrInvalidArgument, contracts.MaxRightSideStateBytes)
	}
	if strings.Contains(strings.ToLower(trimmed), "data:image/") {
		return "", fmt.Errorf("%w: state_json must not contain data:image/ payload", contracts.ErrInvalidArgument)
	}

	var decoded any
	if err := json.Unmarshal([]byte(trimmed), &decoded); err != nil {
		return "", fmt.Errorf("%w: state_json must be valid JSON object: %v", contracts.ErrInvalidArgument, err)
	}
	root, ok := decoded.(map[string]any)
	if !ok || root == nil {
		return "", fmt.Errorf("%w: state_json must be a JSON object", contracts.ErrInvalidArgument)
	}
	if err := inspectRightSideJSONValue(root); err != nil {
		return "", err
	}
	return trimmed, nil
}

func inspectRightSideJSONValue(v any) error {
	switch node := v.(type) {
	case map[string]any:
		for k, val := range node {
			normalizedKey := strings.ToLower(strings.TrimSpace(k))
			if _, forbidden := forbiddenRightSideCredentialKeys[normalizedKey]; forbidden {
				return fmt.Errorf("%w: state_json contains forbidden credential key %q", contracts.ErrInvalidArgument, k)
			}
			if strings.Contains(normalizedKey, "data:image/") {
				return fmt.Errorf("%w: state_json must not contain data:image/ payload", contracts.ErrInvalidArgument)
			}
			if err := inspectRightSideJSONValue(val); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range node {
			if err := inspectRightSideJSONValue(item); err != nil {
				return err
			}
		}
	case string:
		if strings.Contains(strings.ToLower(node), "data:image/") {
			return fmt.Errorf("%w: state_json must not contain data:image/ payload", contracts.ErrInvalidArgument)
		}
	}
	return nil
}
