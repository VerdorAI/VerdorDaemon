package storage

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func createTestEditDiffSession(t *testing.T, st *SQLiteStore, sessionID, root string) {
	t.Helper()
	err := st.CreateSession(context.Background(), &contracts.SessionRecord{
		SessionID:     sessionID,
		Title:         "edit-diff-" + sessionID,
		WorkspaceRoot: root,
		EffectiveCWD:  root,
	})
	if err != nil {
		t.Fatalf("CreateSession(%s): %v", sessionID, err)
	}
}

func TestMigrationV38IdempotentUpgradeFromV37(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v38.sqlite3")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open initial: %v", err)
	}
	var maxVer int
	if err := st.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&maxVer); err != nil {
		t.Fatalf("query max version: %v", err)
	}
	if maxVer < 38 {
		t.Fatalf("expected schema version >= 38, got %d", maxVer)
	}

	// 模拟删除 v38 迁移记录后再次 Open，验证表创建与 4 列补齐 100% 幂等。
	if _, err := st.sqlDB.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 38`); err != nil {
		t.Fatalf("delete v38 record: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close first: %v", err)
	}

	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open idempotent v38: %v", err)
	}
	defer func() { _ = st2.Close() }()

	var count int
	if err := st2.sqlDB.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 38 AND name = 'session_edited_files_and_diff_summary'`,
	).Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected v38 migration applied once, got count=%d err=%v", count, err)
	}
}

func TestSessionEditDiffBaselinePreservationAndReactivation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "repo.sqlite3"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	createTestEditDiffSession(t, st, "sess-1", "/tmp/repo-a")

	// 首次登记锁定基线（含 base_head_blob_sha）。
	if err := st.UpsertSessionEditedFiles(ctx, []contracts.SessionEditedFileUpsert{{
		SessionID:         "sess-1",
		RepoRoot:          "/tmp/repo-a",
		RelPath:           "pkg/a.go",
		MountKey:          "primary",
		BaseSource:        contracts.SessionEditedBaseSourcePreTurn,
		BaseHeadSHA:       "head-1",
		BaseHeadBlobSHA:   "head-blob-1",
		BaseBlobSHA:       "dirty-base-1",
		LastEditedBlobSHA: "edited-1",
		LastTurnID:        "turn-1",
		EditedUnixMs:      1000,
	}}); err != nil {
		t.Fatalf("first UpsertSessionEditedFiles: %v", err)
	}

	// 同活跃期内再次编辑不得覆写基线，仅更新 last_* 字段。
	if err := st.UpsertSessionEditedFiles(ctx, []contracts.SessionEditedFileUpsert{{
		SessionID:         "sess-1",
		RepoRoot:          "/tmp/repo-a",
		RelPath:           "pkg/a.go",
		MountKey:          "primary",
		BaseSource:        contracts.SessionEditedBaseSourcePreTool,
		BaseHeadSHA:       "head-2",
		BaseHeadBlobSHA:   "head-blob-2",
		BaseBlobSHA:       "other-base-2",
		LastEditedBlobSHA: "edited-2",
		LastTurnID:        "turn-2",
		EditedUnixMs:      2000,
	}}); err != nil {
		t.Fatalf("second UpsertSessionEditedFiles: %v", err)
	}

	active, err := st.ListActiveEditedFilesBySession(ctx, "sess-1")
	if err != nil || len(active) != 1 {
		t.Fatalf("ListActiveEditedFilesBySession: len=%d err=%v", len(active), err)
	}
	got := active[0]
	if got.BaseBlobSHA != "dirty-base-1" || got.BaseHeadBlobSHA != "head-blob-1" || got.BaseHeadSHA != "head-1" {
		t.Fatalf("active baseline was overwritten: %+v", got)
	}
	if got.LastEditedBlobSHA != "edited-2" || got.LastTurnID != "turn-2" || got.FirstEditedUnixMs != 1000 || got.LastEditedUnixMs != 2000 {
		t.Fatalf("active trailing metadata mismatch: %+v", got)
	}

	// 应用活跃核销补丁 -> 更新 sessions 4 列；重复同值不触发 changed。
	oldT, newT, rem, changed, err := st.ApplySessionEditedFileReconcile(ctx, "sess-1", "/tmp/repo-a", []contracts.SessionEditedFileReconcilePatch{{
		SessionID:           "sess-1",
		RepoRoot:            "/tmp/repo-a",
		RelPath:             "pkg/a.go",
		Status:              contracts.SessionEditedFileStatusActive,
		LastVerifiedBlobSHA: "edited-2",
		LastAdditions:       12,
		LastDeletions:       4,
	}}, 3000)
	if err != nil || !changed || rem != 1 || oldT.FilesChanged != 0 || newT.Additions != 12 || newT.Deletions != 4 || newT.FilesChanged != 1 || newT.UpdatedUnixMs != 3000 {
		t.Fatalf("first reconcile mismatch: old=%+v new=%+v rem=%d changed=%v err=%v", oldT, newT, rem, changed, err)
	}

	_, sameT, rem2, changed2, err := st.ApplySessionEditedFileReconcile(ctx, "sess-1", "/tmp/repo-a", []contracts.SessionEditedFileReconcilePatch{{
		SessionID:           "sess-1",
		RepoRoot:            "/tmp/repo-a",
		RelPath:             "pkg/a.go",
		Status:              contracts.SessionEditedFileStatusActive,
		LastVerifiedBlobSHA: "edited-2",
		LastAdditions:       12,
		LastDeletions:       4,
	}}, 4000)
	if err != nil || changed2 || rem2 != 1 || sameT.UpdatedUnixMs != 3000 {
		t.Fatalf("no-op reconcile should not change: same=%+v rem=%d changed=%v err=%v", sameT, rem2, changed2, err)
	}

	// 核销归零后保留单调递增的 UpdatedUnixMs，且 ToSummary() 仍携带 EditDiff。
	_, zeroT, rem3, changed3, err := st.ApplySessionEditedFileReconcile(ctx, "sess-1", "/tmp/repo-a", []contracts.SessionEditedFileReconcilePatch{{
		SessionID:           "sess-1",
		RepoRoot:            "/tmp/repo-a",
		RelPath:             "pkg/a.go",
		Status:              contracts.SessionEditedFileStatusSettled,
		LastVerifiedBlobSHA: "committed-blob",
	}}, 2500) // 故意传入较小时间戳，验证单调递增保护
	if err != nil || !changed3 || rem3 != 0 || zeroT.Additions != 0 || zeroT.Deletions != 0 || zeroT.FilesChanged != 0 || zeroT.UpdatedUnixMs != 3001 {
		t.Fatalf("settle reconcile mismatch: zero=%+v rem=%d changed=%v err=%v", zeroT, rem3, changed3, err)
	}

	rec, err := st.GetSession(ctx, "sess-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	summary := rec.ToSummary()
	if summary.GetEditDiff() == nil || summary.GetEditDiff().GetUpdatedUnixMs() != 3001 || summary.GetEditDiff().GetAdditions() != 0 {
		t.Fatalf("expected zeroed EditDiff with monotonic UpdatedUnixMs=3001, got %+v", summary.GetEditDiff())
	}

	// settled 后再次编辑必须重激活并锁定新基线。
	if err := st.UpsertSessionEditedFiles(ctx, []contracts.SessionEditedFileUpsert{{
		SessionID:         "sess-1",
		RepoRoot:          "/tmp/repo-a",
		RelPath:           "pkg/a.go",
		MountKey:          "primary",
		BaseSource:        contracts.SessionEditedBaseSourcePreTurn,
		BaseHeadSHA:       "head-3",
		BaseHeadBlobSHA:   "head-blob-3",
		BaseBlobSHA:       "head-blob-3",
		LastEditedBlobSHA: "edited-3",
		LastTurnID:        "turn-3",
		EditedUnixMs:      5000,
	}}); err != nil {
		t.Fatalf("reactivate UpsertSessionEditedFiles: %v", err)
	}
	active2, err := st.ListActiveEditedFilesByRepo(ctx, "/tmp/repo-a")
	if err != nil || len(active2) != 1 || active2[0].BaseBlobSHA != "head-blob-3" || active2[0].BaseHeadSHA != "head-3" || active2[0].SettledUnixMs != 0 {
		t.Fatalf("expected reactivated baseline head-blob-3, got %+v err=%v", active2, err)
	}
}

func TestSessionEditDiffRenameRepoRootSettleCapAndCascade(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "ops.sqlite3"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	createTestEditDiffSession(t, st, "sess-2", "/tmp/wt-old")

	// 1. 重命名迁移继承原基线。
	if err := st.UpsertSessionEditedFiles(ctx, []contracts.SessionEditedFileUpsert{{
		SessionID:       "sess-2",
		RepoRoot:        "/tmp/wt-old",
		RelPath:         "old.go",
		MountKey:        "primary",
		BaseHeadSHA:     "h1",
		BaseHeadBlobSHA: "hb1",
		BaseBlobSHA:     "bb1",
		EditedUnixMs:    100,
	}}); err != nil {
		t.Fatalf("upsert old.go: %v", err)
	}
	if err := st.MigrateEditedFileRename(ctx, "sess-2", "/tmp/wt-old", "old.go", "dir/new.go", contracts.SessionEditedFileUpsert{
		LastEditedBlobSHA: "nb1",
		LastTurnID:        "t2",
		EditedUnixMs:      200,
	}); err != nil {
		t.Fatalf("MigrateEditedFileRename: %v", err)
	}
	rows, err := st.ListActiveEditedFilesBySession(ctx, "sess-2")
	if err != nil || len(rows) != 1 || rows[0].RelPath != "dir/new.go" || rows[0].BaseBlobSHA != "bb1" || rows[0].FirstEditedUnixMs != 100 {
		t.Fatalf("rename inheritance mismatch: %+v err=%v", rows, err)
	}

	// 2. 解档迁移 repo_root + ListReposWithActiveEditedFiles 验证。
	if err := st.MigrateSessionEditedFilesRepoRoot(ctx, "sess-2", "/tmp/wt-old", "/tmp/wt-new"); err != nil {
		t.Fatalf("MigrateSessionEditedFilesRepoRoot: %v", err)
	}
	repos, err := st.ListReposWithActiveEditedFiles(ctx)
	if err != nil || len(repos) != 1 || repos[0] != "/tmp/wt-new" {
		t.Fatalf("expected migrated repo /tmp/wt-new, got %+v err=%v", repos, err)
	}

	// 3. 先写非零统计，再验证 SettleSessionEditedFilesByRepo 原子归零。
	if _, _, _, _, err := st.ApplySessionEditedFileReconcile(ctx, "sess-2", "/tmp/wt-new", []contracts.SessionEditedFileReconcilePatch{{
		SessionID:     "sess-2",
		RepoRoot:      "/tmp/wt-new",
		RelPath:       "dir/new.go",
		Status:        contracts.SessionEditedFileStatusActive,
		LastAdditions: 7,
		LastDeletions: 2,
	}}, 300); err != nil {
		t.Fatalf("apply active stats: %v", err)
	}
	_, settledT, rem, changed, err := st.SettleSessionEditedFilesByRepo(ctx, "sess-2", "/tmp/wt-new", 400)
	if err != nil || !changed || rem != 0 || settledT.FilesChanged != 0 || settledT.Additions != 0 || settledT.UpdatedUnixMs != 400 {
		t.Fatalf("SettleSessionEditedFilesByRepo mismatch: totals=%+v rem=%d changed=%v err=%v", settledT, rem, changed, err)
	}

	// 4. 500 条单会话单仓活跃上限淘汰最旧条目。
	batch := make([]contracts.SessionEditedFileUpsert, 0, 505)
	for i := 0; i < 505; i++ {
		batch = append(batch, contracts.SessionEditedFileUpsert{
			SessionID:    "sess-2",
			RepoRoot:     "/tmp/wt-cap",
			RelPath:      fmt.Sprintf("f_%03d.go", i),
			BaseBlobSHA:  "b",
			EditedUnixMs: int64(1000 + i),
		})
	}
	if err := st.UpsertSessionEditedFiles(ctx, batch); err != nil {
		t.Fatalf("upsert 505 items: %v", err)
	}
	capped, err := st.ListActiveEditedFilesByRepo(ctx, "/tmp/wt-cap")
	if err != nil || len(capped) != contracts.MaxActiveEditedFilesPerSessionRepo {
		t.Fatalf("expected %d capped active files, got %d err=%v", contracts.MaxActiveEditedFilesPerSessionRepo, len(capped), err)
	}
	for _, r := range capped {
		if r.RelPath == "f_000.go" || r.RelPath == "f_004.go" {
			t.Fatalf("oldest file %s should have been evicted", r.RelPath)
		}
	}

	// 5. ListEditedFileReposBySession 含已收口仓库，删会话后外键级联全清。
	allRepos, err := st.ListEditedFileReposBySession(ctx, "sess-2")
	if err != nil || len(allRepos) != 2 {
		t.Fatalf("expected 2 repos for sess-2, got %+v err=%v", allRepos, err)
	}
	if err := st.DeleteSession(ctx, "sess-2"); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	var leftover int
	if err := st.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM session_edited_files WHERE session_id = 'sess-2'`).Scan(&leftover); err != nil && err != sql.ErrNoRows {
		t.Fatalf("query leftover: %v", err)
	}
	if leftover != 0 {
		t.Fatalf("expected ON DELETE CASCADE to clear session_edited_files, got %d", leftover)
	}
}
