package storage

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出升级自动存储自愈清理仓储查询（BUG 0197）
// ==============================

var _ contracts.StorageReconcileStore = (*SQLiteStore)(nil)

// ListStorageReconcileSessions 返回全库会话的最小存储自愈元数据（不扫描 messages/events 正文）。
func (s *SQLiteStore) ListStorageReconcileSessions(ctx context.Context) ([]contracts.StorageReconcileSession, error) {
	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT session_id, provider_id, harness_kind, account_id, external_session_id,
       redo_stack_json, archived_unix_ms, updated_unix_ms
FROM sessions`)
	if err != nil {
		return nil, fmt.Errorf("list sessions for storage reconcile: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.StorageReconcileSession
	for rows.Next() {
		var (
			rec  contracts.StorageReconcileSession
			kind int32
		)
		if err := rows.Scan(
			&rec.SessionID, &rec.ProviderID, &kind, &rec.AccountID,
			&rec.ExternalSessionID, &rec.RedoStackJSON, &rec.ArchivedUnixMs, &rec.UpdatedUnixMs,
		); err != nil {
			return nil, fmt.Errorf("scan session for storage reconcile: %w", err)
		}
		rec.HarnessKind = corev1.HarnessKind(kind)
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListStorageReconcileSegmentIDs 返回 session_segments 中全部非空 external_session_id 列表，
// 供升级自愈扫描保护跨渠道接续段不被误回收。
func (s *SQLiteStore) ListStorageReconcileSegmentIDs(ctx context.Context) ([]string, error) {
	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT DISTINCT external_session_id
FROM session_segments
WHERE TRIM(external_session_id) <> ''`)
	if err != nil {
		return nil, fmt.Errorf("list segment external ids for storage reconcile: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan segment external id: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ListStorageReconcileCheckpoints 返回全库带有非空外部预分叉 ID 的全部检查点（含 active / superseded / purged），
// 按会话与 turn_seq 升序排列以便确定性裁剪历史超窗快照与回收滞留 purged 副本。
func (s *SQLiteStore) ListStorageReconcileCheckpoints(ctx context.Context) ([]contracts.StorageReconcileCheckpoint, error) {
	rows, err := s.sqlDB.QueryContext(ctx, `
SELECT session_id, turn_id, turn_seq, pre_turn_external_id, pre_turn_external_path,
       workspace_snapshot_json, status, created_unix_ms
FROM session_turn_checkpoints
WHERE TRIM(pre_turn_external_id) <> ''
ORDER BY session_id ASC, turn_seq ASC, created_unix_ms ASC`)
	if err != nil {
		return nil, fmt.Errorf("list checkpoints for storage reconcile: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.StorageReconcileCheckpoint
	for rows.Next() {
		var (
			cp      contracts.StorageReconcileCheckpoint
			turnSeq int64
		)
		if err := rows.Scan(
			&cp.SessionID, &cp.TurnID, &turnSeq, &cp.PreTurnExternalID,
			&cp.PreTurnExternalPath, &cp.WorkspaceSnapshotJSON, &cp.Status, &cp.CreatedUnixMs,
		); err != nil {
			return nil, fmt.Errorf("scan checkpoint for storage reconcile: %w", err)
		}
		if turnSeq > 0 {
			cp.TurnSeq = uint64(turnSeq)
		}
		out = append(out, cp)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ReadAntigravityParentLinks 以严格只读（immutable）模式读取指定 Antigravity 隔离目录下的
// `conversation_summaries.db`，提取非空的父子会话归属关系以保护活跃 SubAgent 子轨迹不被误判为孤儿。
// 文件缺失、为符号链接或旧版表结构缺列时安全返回空切片，绝不写入或锁定外部数据库。
func (s *SQLiteStore) ReadAntigravityParentLinks(ctx context.Context, summariesDBPath string) ([]contracts.AntigravityParentLink, error) {
	trimmed := strings.TrimSpace(summariesDBPath)
	if trimmed == "" {
		return nil, nil
	}
	info, err := os.Lstat(trimmed)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, nil
	}
	if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
		return nil, nil
	}

	uri := (&url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(trimmed),
		RawQuery: "mode=ro&immutable=1",
	}).String()
	extDB, err := sql.Open("sqlite", uri)
	if err != nil {
		return nil, nil
	}
	defer func() { _ = extDB.Close() }()
	extDB.SetMaxOpenConns(1)

	rows, err := extDB.QueryContext(ctx, `
SELECT conversation_id,
       COALESCE(parent_conversation_id, ''),
       COALESCE(spawner_conversation_id, '')
FROM conversation_summaries
WHERE TRIM(COALESCE(parent_conversation_id, '')) <> ''
   OR TRIM(COALESCE(spawner_conversation_id, '')) <> ''`)
	if err != nil {
		// 兼容旧版 agy（不含 spawner_conversation_id 列），降级仅查 parent_conversation_id。
		rows, err = extDB.QueryContext(ctx, `
SELECT conversation_id,
       COALESCE(parent_conversation_id, ''),
       ''
FROM conversation_summaries
WHERE TRIM(COALESCE(parent_conversation_id, '')) <> ''`)
		if err != nil {
			return nil, nil
		}
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.AntigravityParentLink
	for rows.Next() {
		var link contracts.AntigravityParentLink
		if err := rows.Scan(&link.ConversationID, &link.ParentID, &link.SpawnerID); err != nil {
			continue
		}
		link.ConversationID = strings.TrimSpace(link.ConversationID)
		link.ParentID = strings.TrimSpace(link.ParentID)
		link.SpawnerID = strings.TrimSpace(link.SpawnerID)
		if link.ConversationID != "" {
			out = append(out, link)
		}
	}
	return out, nil
}
