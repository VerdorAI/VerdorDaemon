package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func buildV20Database(t *testing.T, dbPath string) *sql.DB {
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
		if m.version > 20 {
			continue
		}
		tx, err := rawDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin migration v%d: %v", m.version, err)
		}
		if m.sql != "" {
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

func TestMigrationV20ToV21Idempotent(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy_v20.sqlite3")
	rawDB := buildV20Database(t, dbPath)

	// 在 v20 旧库写入一条存量会话与一条存量 pending_external_purges 记录（不含 namespace_key/dedup_key）。
	now := time.Now().UnixMilli()
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO sessions (
	session_id, title, workspace_root, effective_cwd, harness_kind, provider_id,
	external_session_id, model_provider, model_id, created_unix_ms, updated_unix_ms
) VALUES ('sess_legacy_v20', '旧会话', '/tmp/ws', '/tmp/ws', ?, 'codex', 'ext-legacy-1', 'openai', 'gpt-5', ?, ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_CODEX), now, now,
	); err != nil {
		t.Fatalf("seed v20 session: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO pending_external_purges (
	purge_id, origin_session_id, harness_kind, provider_id, external_session_id,
	external_session_path, launch_profile_json, attempt_count, next_retry_unix_ms, last_error, created_unix_ms
) VALUES ('purge_legacy_1', 'sess_deleted', ?, 'pi', 'ext-old', '', '{}', 0, 0, '', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_PI), now,
	); err != nil {
		t.Fatalf("seed v20 purge: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close v20 rawDB: %v", err)
	}

	// 1. 首次通过 Open 自动升级至 v21。
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade v20->v21) failed: %v", err)
	}

	var maxVer int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&maxVer); err != nil {
		t.Fatalf("query max version: %v", err)
	}
	if maxVer < 21 {
		t.Fatalf("expected schema version >= 21, got %d", maxVer)
	}

	// 验证 4 张新表与索引均已就位。
	for _, tbl := range []string{
		"session_segments",
		"session_turn_segments",
		"session_continuations",
		"session_continuation_markers",
	} {
		var name string
		if err := store.sqlDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name=?`, tbl).Scan(&name); err != nil {
			t.Fatalf("expected table %q to exist: %v", tbl, err)
		}
	}
	for _, idx := range []string{
		"idx_segments_active",
		"idx_segments_preparing",
		"idx_segments_handle_id",
		"idx_segments_handle_path",
		"idx_turn_segments_owner",
		"idx_continuations_session_phase",
		"idx_continuation_markers_session_active_seq",
		"idx_pending_purges_dedup",
	} {
		var name string
		if err := store.sqlDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='index' AND name=?`, idx).Scan(&name); err != nil {
			t.Fatalf("expected index %q to exist: %v", idx, err)
		}
	}

	// 验证存量会话与发件箱零损失可读，且存量未切段会话不会预建 session_segments。
	sess, err := store.GetSession(ctx, "sess_legacy_v20")
	if err != nil {
		t.Fatalf("GetSession(sess_legacy_v20): %v", err)
	}
	if sess.SegmentCount != 0 || sess.ActiveSegmentID != 0 || sess.PendingContinuationID != "" {
		t.Fatalf("expected unsegmented legacy session extras zero, got segCount=%d activeSeg=%d pending=%q",
			sess.SegmentCount, sess.ActiveSegmentID, sess.PendingContinuationID)
	}
	purges, err := store.ListDueExternalPurges(ctx, now+1000, 10)
	if err != nil || len(purges) != 1 || purges[0].PurgeID != "purge_legacy_1" || purges[0].NamespaceKey != "" || purges[0].DedupKey != "" {
		t.Fatalf("unexpected legacy purges after v21: %+v, err=%v", purges, err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close upgraded store: %v", err)
	}

	// 2. 删除 schema_migrations 中 v21 记录模拟重复执行迁移，验证 100% 幂等。
	rawDB2, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open(2): %v", err)
	}
	if _, err := rawDB2.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 21`); err != nil {
		t.Fatalf("delete v21 migration record: %v", err)
	}
	_ = rawDB2.Close()

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen idempotent v21 migration failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if err := reopened.IntegrityCheck(ctx); err != nil {
		t.Fatalf("IntegrityCheck after idempotent v21 failed: %v", err)
	}
	if _, err := reopened.GetSession(ctx, "sess_legacy_v20"); err != nil {
		t.Fatalf("GetSession after idempotent rerun: %v", err)
	}
}

func TestSchemaV21ConstraintsRejectViolations(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()

	for _, sid := range []string{"s_a", "s_b"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     sid,
			Title:         sid,
			WorkspaceRoot: "/tmp/ws",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
			ProviderID:    "codex",
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", sid, err)
		}
	}

	// 1. 插入 s_a 的 active 段 1（codex:iso_a:acct_1 / 42）。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, state, created_unix_ms
) VALUES ('s_a', 1, 0, 'codex', ?, 'codex:iso_a:acct_1', '42', 'active', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_CODEX), now,
	); err != nil {
		t.Fatalf("insert seg 1: %v", err)
	}

	// 2. 同一会话重复 active 段必须被 idx_segments_active 拒绝。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, state, created_unix_ms
) VALUES ('s_a', 2, 1, 'pi', ?, 'pi:iso_b:acct_2', '99', 'active', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_PI), now,
	); err == nil {
		t.Fatalf("expected duplicate active segment to be rejected by idx_segments_active")
	}

	// 3. 同一会话插入 preparing 段 2（不同命名空间复用相同外部号 '42' 允许！）。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, external_session_path, state, created_unix_ms
) VALUES ('s_a', 2, 1, 'pi', ?, 'pi:iso_b:acct_2', '42', '/tmp/pi/s42.jsonl', 'preparing', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_PI), now,
	); err != nil {
		t.Fatalf("expected different namespace with same extID '42' to succeed, got: %v", err)
	}

	// 4. 同一会话重复 preparing 段必须被 idx_segments_preparing 拒绝。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, state, created_unix_ms
) VALUES ('s_a', 3, 1, 'bamboo', ?, 'bamboo:default', '100', 'preparing', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_BAMBOO), now,
	); err == nil {
		t.Fatalf("expected duplicate preparing segment to be rejected by idx_segments_preparing")
	}

	// 5. 同命名空间重复 external_session_id 必须被 idx_segments_handle_id 拒绝。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, state, created_unix_ms
) VALUES ('s_b', 1, 0, 'codex', ?, 'codex:iso_a:acct_1', '42', 'active', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_CODEX), now,
	); err == nil {
		t.Fatalf("expected duplicate (namespace_key, external_session_id) to be rejected")
	}

	// 6. 同命名空间重复 external_session_path 必须被 idx_segments_handle_path 拒绝。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, external_session_path, state, created_unix_ms
) VALUES ('s_b', 1, 0, 'pi', ?, 'pi:iso_b:acct_2', 'other-id', '/tmp/pi/s42.jsonl', 'active', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_PI), now,
	); err == nil {
		t.Fatalf("expected duplicate (namespace_key, external_session_path) to be rejected")
	}

	// 7. 同命名空间允许多个空句柄段（部分唯一索引 WHERE external_session_id <> ''）。
	if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO session_segments (
	session_id, segment_id, prev_segment_id, provider_id, harness_kind,
	namespace_key, external_session_id, external_session_path, state, created_unix_ms
) VALUES ('s_b', 1, 0, 'codex', ?, 'codex:iso_a:acct_1', '', '', 'active', ?)`,
		int32(corev1.HarnessKind_HARNESS_KIND_CODEX), now,
	); err != nil {
		t.Fatalf("expected empty handle in same namespace to be allowed: %v", err)
	}

	// 8. 跨会话错误轮次归属（s_b 引用 s_a 才存在的 segment_id=2）必须被复合外键拒绝。
	if err := store.RecordTurnSegment(ctx, contracts.TurnSegmentRecord{
		SessionID:   "s_b",
		TurnID:      "turn_cross_bad",
		SegmentID:   2,
		ProviderID:  "pi",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI,
	}); err == nil {
		t.Fatalf("expected cross-session invalid segment_id FK to be rejected")
	}

	// 合法轮次归属写入且幂等重复写入不报错。
	validTurn := contracts.TurnSegmentRecord{
		SessionID:     "s_a",
		TurnID:        "turn_1",
		SegmentID:     1,
		ProviderID:    "codex",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ModelProvider: "openai",
		ModelID:       "gpt-5",
	}
	if err := store.RecordTurnSegment(ctx, validTurn); err != nil {
		t.Fatalf("RecordTurnSegment(valid) failed: %v", err)
	}
	if err := store.RecordTurnSegment(ctx, validTurn); err != nil {
		t.Fatalf("RecordTurnSegment(idempotent repeat) failed: %v", err)
	}

	// 9. pending_external_purges 同非空 dedup_key 受唯一索引保护；非空 namespace_key 自动拼装 dedup_key。
	if err := store.EnqueueExternalPurges(ctx, []contracts.PendingExternalPurge{
		{
			PurgeID:           "p1",
			OriginSessionID:   "s_a",
			ProviderID:        "codex",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
			NamespaceKey:      "codex:iso_a:acct_1",
			ExternalSessionID: "42",
		},
		{
			PurgeID:           "p2_dup_dedup",
			OriginSessionID:   "s_a",
			ProviderID:        "codex",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CODEX,
			NamespaceKey:      "codex:iso_a:acct_1",
			ExternalSessionID: "42",
		},
	}); err != nil {
		t.Fatalf("EnqueueExternalPurges failed: %v", err)
	}
	due, err := store.ListDueExternalPurges(ctx, now+1000, 10)
	if err != nil {
		t.Fatalf("ListDueExternalPurges failed: %v", err)
	}
	if len(due) != 1 || due[0].PurgeID != "p1" || due[0].DedupKey != "codex:iso_a:acct_1\x0042" {
		t.Fatalf("expected dedup_key to deduplicate second purge, got %+v", due)
	}
	if _, err := store.GetContinuationOperation(ctx, "s_a", "missing"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing op, got %v", err)
	}
}
