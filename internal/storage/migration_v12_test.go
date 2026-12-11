package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestMigrationV12_ProviderIDAndOutOfOrderAppliedSet(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "verdor.db")

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// 创建带具名 provider_id 的会话并验证读写保真。
	rec := &contracts.SessionRecord{
		SessionID:     "sess_gemini_1",
		Title:         "Gemini Session",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderID:    "gemini-cli",
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	got, err := store.GetSession(ctx, "sess_gemini_1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if got.ProviderID != "gemini-cli" {
		t.Fatalf("expected provider_id=gemini-cli, got %q", got.ProviderID)
	}

	// 写入 pending_external_purges 验证 provider_id 持久化。
	if err := store.EnqueueExternalPurges(ctx, []contracts.PendingExternalPurge{
		{
			PurgeID:           "purge_gem_1",
			OriginSessionID:   "sess_gemini_1",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
			ProviderID:        "gemini-cli",
			ExternalSessionID: "ext-gem-1",
			CreatedUnixMs:     1000,
			NextRetryUnixMs:   1000,
		},
	}); err != nil {
		t.Fatalf("EnqueueExternalPurges: %v", err)
	}
	due, err := store.ListDueExternalPurges(ctx, 2000, 10)
	if err != nil || len(due) != 1 || due[0].ProviderID != "gemini-cli" {
		t.Fatalf("unexpected due purges: %+v err=%v", due, err)
	}
	_ = store.Close()

	// 模拟 schema_migrations 中存在 v12 但缺失某个低版本记录，再次 Open 必须按已应用集合幂等补执行。
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if _, err := rawDB.Exec(`DELETE FROM schema_migrations WHERE version = 10`); err != nil {
		t.Fatalf("delete v10 row: %v", err)
	}
	_ = rawDB.Close()

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen after missing lower migration version failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	got2, err := reopened.GetSession(ctx, "sess_gemini_1")
	if err != nil || got2.ProviderID != "gemini-cli" {
		t.Fatalf("expected provider_id preserved after reopen, got %+v err=%v", got2, err)
	}
}
