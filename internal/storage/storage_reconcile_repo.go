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

// buildSQLiteReadOnlyURI 为跨平台（含 Windows 盘符 `C:\...`、UNC 与含空格/`#`/`?` 路径）构造
// 合规的只读 SQLite file: URI，使用 mode=ro + query_only + busy_timeout 以正确读取活跃 WAL 帧（BUG 0197 P0-3）。
func buildSQLiteReadOnlyURI(dbPath string) string {
	raw := strings.ReplaceAll(strings.TrimSpace(dbPath), "\\", "/")
	u := &url.URL{
		Scheme:   "file",
		RawQuery: "mode=ro&_pragma=busy_timeout(2000)&_pragma=query_only(1)",
	}
	// SQLite URI 规范（https://www.sqlite.org/uri.html §3.1）严禁非空且非 localhost 的 Authority，
	// Windows UNC 路径必须保持空 Host 并以四斜杠形式编码为 file:////host/share/...（BUG 0197 R2-1）。
	if strings.HasPrefix(raw, "//") && !strings.HasPrefix(raw, "///") {
		rest := strings.TrimPrefix(raw, "//")
		if host, p, ok := strings.Cut(rest, "/"); ok && host != "" {
			u.Path = "//" + host + filepath.ToSlash(filepath.Clean("/"+p))
			return u.String()
		}
	}
	slashed := filepath.ToSlash(filepath.Clean(raw))
	if !strings.HasPrefix(slashed, "/") {
		// Windows 绝对盘符路径（如 C:/Users/...）必须补前导斜杠生成 file:///C:/...，避免 C: 落入 URI Authority。
		slashed = "/" + slashed
	}
	u.Path = slashed
	return u.String()
}

// ReadAntigravityParentLinks 以严格只读（含活跃 WAL 读取、零写入）模式读取指定 Antigravity 隔离目录下的
// `conversation_summaries.db`，提取非空的父子会话归属关系以保护活跃 SubAgent 子轨迹不被误判为孤儿。
//
// 仅当文件不存在或 PRAGMA table_info 证实旧版库无父子列时返回 nil, nil；
// 若文件存在但为符号链接、打开失败或查询异常，则返回非 nil 错误供上层 Fail-Closed 拒删孤儿（BUG 0197 P0-3）。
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
		return nil, fmt.Errorf("stat antigravity summaries db: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
		return nil, fmt.Errorf("refuse reading non-regular antigravity summaries db %q", trimmed)
	}

	uri := buildSQLiteReadOnlyURI(trimmed)
	extDB, err := sql.Open("sqlite", uri)
	if err != nil {
		return nil, fmt.Errorf("open antigravity summaries db: %w", err)
	}
	defer func() { _ = extDB.Close() }()
	extDB.SetMaxOpenConns(1)

	// 先通过 PRAGMA table_info 明确核验表与列是否存在，严格区分"旧版 schema 缺列"与"数据库损坏/锁死"。
	colRows, err := extDB.QueryContext(ctx, `PRAGMA table_info(conversation_summaries)`)
	if err != nil {
		return nil, fmt.Errorf("inspect antigravity summaries schema: %w", err)
	}
	hasParentCol := false
	hasSpawnerCol := false
	colCount := 0
	for colRows.Next() {
		var (
			cid        int
			name, ctyp string
			notnull    int
			dflt       sql.NullString
			pk         int
		)
		if scanErr := colRows.Scan(&cid, &name, &ctyp, &notnull, &dflt, &pk); scanErr != nil {
			_ = colRows.Close()
			return nil, fmt.Errorf("scan antigravity summaries schema: %w", scanErr)
		}
		colCount++
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "parent_conversation_id":
			hasParentCol = true
		case "spawner_conversation_id":
			hasSpawnerCol = true
		}
	}
	if err := colRows.Err(); err != nil {
		_ = colRows.Close()
		return nil, fmt.Errorf("iterate antigravity summaries schema: %w", err)
	}
	_ = colRows.Close()
	if colCount == 0 || (!hasParentCol && !hasSpawnerCol) {
		return nil, nil
	}

	query := `SELECT conversation_id, COALESCE(parent_conversation_id, ''), '' FROM conversation_summaries WHERE TRIM(COALESCE(parent_conversation_id, '')) <> ''`
	if hasParentCol && hasSpawnerCol {
		query = `SELECT conversation_id, COALESCE(parent_conversation_id, ''), COALESCE(spawner_conversation_id, '') FROM conversation_summaries WHERE TRIM(COALESCE(parent_conversation_id, '')) <> '' OR TRIM(COALESCE(spawner_conversation_id, '')) <> ''`
	} else if hasSpawnerCol {
		query = `SELECT conversation_id, '', COALESCE(spawner_conversation_id, '') FROM conversation_summaries WHERE TRIM(COALESCE(spawner_conversation_id, '')) <> ''`
	}

	rows, err := extDB.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("query antigravity summaries parent links: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []contracts.AntigravityParentLink
	for rows.Next() {
		var link contracts.AntigravityParentLink
		if err := rows.Scan(&link.ConversationID, &link.ParentID, &link.SpawnerID); err != nil {
			return nil, fmt.Errorf("scan antigravity summaries parent link: %w", err)
		}
		link.ConversationID = strings.TrimSpace(link.ConversationID)
		link.ParentID = strings.TrimSpace(link.ParentID)
		link.SpawnerID = strings.TrimSpace(link.SpawnerID)
		if link.ConversationID != "" {
			out = append(out, link)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate antigravity summaries parent links: %w", err)
	}
	return out, nil
}
