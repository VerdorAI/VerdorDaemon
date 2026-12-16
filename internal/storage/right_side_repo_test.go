package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func buildV23Database(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	ctx := context.Background()
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `PRAGMA foreign_keys = ON;`); err != nil {
		t.Fatalf("enable foreign_keys: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version         INTEGER PRIMARY KEY,
	name            TEXT NOT NULL,
	applied_unix_ms INTEGER NOT NULL
);`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}

	for _, m := range schemaMigrations {
		if m.version > 23 {
			continue
		}
		tx, err := rawDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin migration v%d: %v", m.version, err)
		}
		if strings.TrimSpace(m.sql) != "" {
			if _, err := tx.ExecContext(ctx, m.sql); err != nil {
				_ = tx.Rollback()
				t.Fatalf("apply sql v%d (%s): %v", m.version, m.name, err)
			}
		}
		if m.apply != nil {
			if err := m.apply(ctx, tx); err != nil {
				_ = tx.Rollback()
				t.Fatalf("apply hook v%d (%s): %v", m.version, m.name, err)
			}
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations(version, name, applied_unix_ms) VALUES (?, ?, ?)`,
			m.version, m.name, time.Now().UnixMilli(),
		); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record migration v%d: %v", m.version, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit migration v%d: %v", m.version, err)
		}
	}
	return rawDB
}

func TestMigrationV23ToV24Idempotent(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_v23.sqlite3")
	rawDB := buildV23Database(t, dbPath)

	now := time.Now().UnixMilli()
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO sessions (
	session_id, title, workspace_root, effective_cwd, harness_kind, provider_id,
	model_provider, model_id, created_unix_ms, updated_unix_ms
) VALUES ('sess_legacy_v23', '旧会话', '/tmp/ws', '/tmp/ws', 1, 'bamboo', 'openai', 'gpt-5', ?, ?)`,
		now, now,
	); err != nil {
		t.Fatalf("seed v23 session: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close v23 rawDB: %v", err)
	}

	// 1. 首次通过 Open 自动升级应用 v24。
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade v23->v24) failed: %v", err)
	}

	var appliedV24 int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = 24 AND name = 'session_right_sides'`).Scan(&appliedV24); err != nil || appliedV24 != 1 {
		t.Fatalf("expected migration v24 recorded, count=%d err=%v", appliedV24, err)
	}
	var tableName string
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name='session_right_sides'`).Scan(&tableName); err != nil {
		t.Fatalf("expected table session_right_sides to exist: %v", err)
	}
	var indexName string
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='index' AND name='idx_session_right_sides_updated'`).Scan(&indexName); err != nil {
		t.Fatalf("expected index idx_session_right_sides_updated to exist: %v", err)
	}

	// 写入一条数据用于校验重复执行 v24 迁移后数据无损。
	if _, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
		SessionID: "sess_legacy_v23",
		StateJSON: `{"right_open":true,"right_base_width":420}`,
		ClientID:  "desktop-a",
	}); err != nil {
		t.Fatalf("upsert right side on upgraded db: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close upgraded store: %v", err)
	}

	// 2. 删除 schema_migrations 中的 v24 记录后再次 Open，验证迁移 100% 幂等且不损数据。
	rawDB2, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("reopen raw sqlite: %v", err)
	}
	if _, err := rawDB2.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 24`); err != nil {
		_ = rawDB2.Close()
		t.Fatalf("delete v24 migration record: %v", err)
	}
	if err := rawDB2.Close(); err != nil {
		t.Fatalf("close rawDB2: %v", err)
	}

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen idempotent v24 failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	got, err := reopened.GetSessionRightSide(ctx, "sess_legacy_v23")
	if err != nil || got == nil {
		t.Fatalf("expected persisted right side after idempotent reopen, got=%+v err=%v", got, err)
	}
	if got.Revision != 1 || got.StateJSON != `{"right_open":true,"right_base_width":420}` {
		t.Fatalf("unexpected persisted right side after idempotent reopen: %+v", got)
	}
}

func TestSessionRightSideCRUDValidationAndOptimisticConcurrency(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "verdor.db")

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_rs_1",
		Title:         "Right Side CRUD",
		WorkspaceRoot: "/tmp/ws",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}); err != nil {
		t.Fatalf("create session: %v", err)
	}

	// 1. 初始无记录返回 nil, nil；空 session_id 报错；不存在会话 Upsert 返回 ErrNotFound。
	if got, err := store.GetSessionRightSide(ctx, "sess_rs_1"); err != nil || got != nil {
		t.Fatalf("expected nil, nil before insert, got=%+v err=%v", got, err)
	}
	if _, err := store.GetSessionRightSide(ctx, "   "); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for blank session_id, got %v", err)
	}
	if _, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
		SessionID: "sess_missing",
		StateJSON: `{"right_open":true}`,
	}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing session, got %v", err)
	}

	// 2. 载荷体积、JSON 对象形态、data:image/ Base64 与敏感凭据键门禁。
	oversized := `{"pad":"` + strings.Repeat("a", contracts.MaxRightSideStateBytes) + `"}`
	invalidPayloads := []struct {
		name    string
		payload string
	}{
		{"empty", ""},
		{"whitespace", "   "},
		{"oversized_over_256KiB", oversized},
		{"malformed_json", `{"right_open":true`},
		{"json_array", `["board","files"]`},
		{"json_string", `"hello"`},
		{"json_number", `42`},
		{"json_null", `null`},
		{"base64_lowercase", `{"browser":{"thumb":"data:image/png;base64,AAAA"}}`},
		{"base64_uppercase", `{"browser":{"thumb":"DATA:IMAGE/JPEG;base64,BBBB"}}`},
		{"base64_escaped_slash", `{"browser":{"thumb":"data:image\/webp;base64,CCCC"}}`},
		{"cred_api_key", `{"api_key":"sk-123"}`},
		{"cred_apiKey_nested", `{"nested":{"apiKey":"sk-123"}}`},
		{"cred_access_token", `{"auth":{"access_token":"tok"}}`},
		{"cred_accessToken", `{"list":[{"accessToken":"tok"}]}`},
		{"cred_refresh_token", `{"refresh_token":"rtok"}`},
		{"cred_refreshToken", `{"refreshToken":"rtok"}`},
		{"cred_authorization", `{"headers":{"Authorization":"Bearer xyz"}}`},
		{"cred_password", `{"password":"secret"}`},
		{"cred_secret", `{"secret":"s"}`},
		{"cred_cookie", `{"cookie":"sid=1"}`},
		{"cred_cookies", `{"browser":{"cookies":["a=b"]}}`},
	}
	for _, tc := range invalidPayloads {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			if _, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
				SessionID: "sess_rs_1",
				StateJSON: tc.payload,
				ClientID:  "desktop-1",
			}); !errors.Is(err, contracts.ErrInvalidArgument) {
				t.Fatalf("case %s: expected ErrInvalidArgument, got %v", tc.name, err)
			}
		})
	}

	// 3. 首次写入（schema_version=0 默认为 1，revision=1）。
	firstRes, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
		SessionID:     "sess_rs_1",
		StateJSON:     `{"right_open":true,"right_base_width":460}`,
		ClientID:      "desktop-1",
		UpdatedUnixMs: 2000,
	})
	if err != nil || firstRes == nil || firstRes.Conflict || firstRes.State == nil {
		t.Fatalf("first upsert failed: res=%+v err=%v", firstRes, err)
	}
	if firstRes.State.SchemaVersion != contracts.CurrentRightSideSchemaVersion ||
		firstRes.State.Revision != 1 ||
		firstRes.State.UpdatedByClientID != "desktop-1" ||
		firstRes.State.UpdatedUnixMs != 2000 {
		t.Fatalf("unexpected first upsert state: %+v", firstRes.State)
	}

	// 4. 匹配 expected_revision=1 更新成功，revision 递增为 2。
	secondRes, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
		SessionID:        "sess_rs_1",
		SchemaVersion:    1,
		ExpectedRevision: 1,
		StateJSON:        `{"right_open":true,"right_base_width":520}`,
		ClientID:         "desktop-2",
		UpdatedUnixMs:    3000,
	})
	if err != nil || secondRes.Conflict || secondRes.State.Revision != 2 {
		t.Fatalf("second upsert failed: res=%+v err=%v", secondRes, err)
	}

	// 5. 过期 expected_revision=1 触发冲突：返回 conflict=true + 服务端权威 revision=2，且不覆写数据库。
	conflictRes, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
		SessionID:        "sess_rs_1",
		ExpectedRevision: 1,
		StateJSON:        `{"right_open":false}`,
		ClientID:         "desktop-1",
		UpdatedUnixMs:    4000,
	})
	if err != nil || conflictRes == nil || !conflictRes.Conflict || conflictRes.State == nil {
		t.Fatalf("expected conflict=true, got res=%+v err=%v", conflictRes, err)
	}
	if conflictRes.State.Revision != 2 || conflictRes.State.StateJSON != `{"right_open":true,"right_base_width":520}` ||
		conflictRes.State.UpdatedByClientID != "desktop-2" {
		t.Fatalf("expected authoritative revision=2 state, got %+v", conflictRes.State)
	}

	// 6. expected_revision=0 无条件覆盖（Last-Write-Wins），revision 递增为 3。
	lwwRes, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
		SessionID:        "sess_rs_1",
		ExpectedRevision: 0,
		StateJSON:        `{"right_open":false,"right_base_width":380}`,
		ClientID:         "web-1",
		UpdatedUnixMs:    5000,
	})
	if err != nil || lwwRes.Conflict || lwwRes.State.Revision != 3 {
		t.Fatalf("expected LWW upsert revision=3, got res=%+v err=%v", lwwRes, err)
	}

	// 7. 幂等删除。
	if err := store.DeleteSessionRightSide(ctx, "sess_rs_1"); err != nil {
		t.Fatalf("delete right side: %v", err)
	}
	if err := store.DeleteSessionRightSide(ctx, "sess_rs_1"); err != nil {
		t.Fatalf("second idempotent delete right side: %v", err)
	}
	if got, err := store.GetSessionRightSide(ctx, "sess_rs_1"); err != nil || got != nil {
		t.Fatalf("expected nil after delete, got=%+v err=%v", got, err)
	}
}

func TestSessionRightSideSnapshotAndCascadeDelete(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "verdor.db")

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer func() { _ = store.Close() }()

	for _, id := range []string{"sess_snap_1", "sess_snap_2"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     id,
			Title:         id,
			WorkspaceRoot: "/tmp/ws",
			CreatedUnixMs: 1000,
			UpdatedUnixMs: 1000,
		}); err != nil {
			t.Fatalf("create session %s: %v", id, err)
		}
		if _, err := store.UpsertSessionRightSide(ctx, contracts.UpsertSessionRightSideInput{
			SessionID: id,
			StateJSON: `{"right_open":true,"right_split":true}`,
			ClientID:  "desktop-main",
		}); err != nil {
			t.Fatalf("upsert right side %s: %v", id, err)
		}
	}

	// GetSnapshotDataWindow 必须带回 RightSideState，且绝不推进 latest_seq。
	snap, err := store.GetSnapshotDataWindow(ctx, "sess_snap_1", 10, 10)
	if err != nil {
		t.Fatalf("get session snapshot: %v", err)
	}
	if snap.LatestSeq != 0 {
		t.Fatalf("expected latest_seq unchanged (0), got %d", snap.LatestSeq)
	}
	if snap.RightSideState == nil ||
		snap.RightSideState.GetSessionId() != "sess_snap_1" ||
		snap.RightSideState.GetRevision() != 1 ||
		snap.RightSideState.GetSchemaVersion() != 1 ||
		snap.RightSideState.GetStateJson() != `{"right_open":true,"right_split":true}` ||
		snap.RightSideState.GetUpdatedByClientId() != "desktop-main" {
		t.Fatalf("unexpected snapshot RightSideState: %+v", snap.RightSideState)
	}

	// DeleteSession 外键 ON DELETE CASCADE 自动清理 sess_snap_1，不影响 sess_snap_2。
	if err := store.DeleteSession(ctx, "sess_snap_1"); err != nil {
		t.Fatalf("delete session sess_snap_1: %v", err)
	}
	afterDel, err := store.GetSessionRightSide(ctx, "sess_snap_1")
	if err != nil || afterDel != nil {
		t.Fatalf("expected sess_snap_1 right side cascade deleted, got=%+v err=%v", afterDel, err)
	}
	preserved, err := store.GetSessionRightSide(ctx, "sess_snap_2")
	if err != nil || preserved == nil || preserved.StateJSON != `{"right_open":true,"right_split":true}` {
		t.Fatalf("expected sess_snap_2 right side preserved, got=%+v err=%v", preserved, err)
	}
}
