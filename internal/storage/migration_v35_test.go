package storage

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestV35MigrationIdempotentBackfillAndReuse(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v35_upgrade.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open initial db: %v", err)
	}

	// 模拟 v34 升级前状态：移除 v35 表、索引与迁移登记，预置全局标签与存量纯字符串项目标签。
	if _, err := store.sqlDB.ExecContext(ctx, `
DROP INDEX IF EXISTS idx_repo_tag_bindings_tag;
DROP INDEX IF EXISTS idx_session_tag_bindings_tag;
DROP TABLE IF EXISTS repo_tag_bindings;
DELETE FROM schema_migrations WHERE version = 35;`); err != nil {
		t.Fatalf("prepare v34 state: %v", err)
	}

	preset, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name:       "BugFix",
		Icon:       "bug-play",
		ColorToken: "vermilion",
	})
	if err != nil {
		t.Fatalf("seed existing tag definition: %v", err)
	}

	overlong := "这是一个超过十六个字符需要被截断的标签名"
	wantTruncated := "这是一个超过十六个字符需要被截断"
	if utf8.RuneCountInString(wantTruncated) != contracts.MaxTagNameRunes {
		t.Fatalf("fixture sanity: truncated rune count = %d, want %d", utf8.RuneCountInString(wantTruncated), contracts.MaxTagNameRunes)
	}

	insertLegacyRepo := func(id, name, pathKey, tagsJSON string, ts int64) {
		t.Helper()
		if _, err := store.sqlDB.ExecContext(ctx, `
INSERT INTO registered_repos (
	repo_id, display_name, origin_root_path, normalized_path_key,
	description, tags_json, created_unix_ms, updated_unix_ms, revision
) VALUES (?, ?, ?, ?, '', ?, ?, ?, 1)`,
			id, name, "/ws/"+id, pathKey, tagsJSON, ts, ts,
		); err != nil {
			t.Fatalf("insert legacy repo %s: %v", id, err)
		}
	}
	insertLegacyRepo("repo-1", "Alpha", "/ws/repo-1", `[" bugfix ", "  ", "BUGFIX", "`+overlong+`", "Go"]`, 1000)
	insertLegacyRepo("repo-2", "BlankOnly", "/ws/repo-2", `["   ", ""]`, 2000)
	insertLegacyRepo("repo-3", "Beta", "/ws/repo-3", `["go", "Rust"]`, 3000)
	if err := store.Close(); err != nil {
		t.Fatalf("Close v34 db: %v", err)
	}

	// 重新打开触发 v35 迁移。
	upgraded, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade v34->v35): %v", err)
	}
	defer func() { _ = upgraded.Close() }()

	// 1. 核验迁移登记与两个新反查索引均已落盘。
	var migCount int
	if err := upgraded.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 35 AND name = 'unified_global_tags_and_repo_bindings'`,
	).Scan(&migCount); err != nil || migCount != 1 {
		t.Fatalf("v35 migration record count = %d (err=%v), want 1", migCount, err)
	}
	for _, idxName := range []string{"idx_repo_tag_bindings_tag", "idx_session_tag_bindings_tag"} {
		var cnt int
		if err := upgraded.sqlDB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idxName,
		).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("index %s count = %d (err=%v), want 1", idxName, cnt, err)
		}
	}

	// 2. 核验存量复用、截断、去重与 tags_json 规范化回写。
	r1, err := upgraded.GetRegisteredRepo(ctx, "repo-1")
	if err != nil {
		t.Fatalf("GetRegisteredRepo(repo-1): %v", err)
	}
	wantR1Tags := []string{"BugFix", wantTruncated, "Go"}
	if !slices.Equal(r1.Tags, wantR1Tags) || len(r1.TagRefs) != 3 {
		t.Fatalf("repo-1 tags=%v refs=%d, want %v", r1.Tags, len(r1.TagRefs), wantR1Tags)
	}
	if r1.TagRefs[0].TagID != preset.TagID || r1.TagRefs[0].Icon != "bug-play" || r1.TagRefs[0].ColorToken != "vermilion" {
		t.Fatalf("repo-1 did not reuse preset BugFix definition: %+v", r1.TagRefs[0])
	}
	if r1.TagRefs[1].Icon != contracts.DefaultTagIcon || r1.TagRefs[1].ColorToken != contracts.DefaultTagColorToken {
		t.Fatalf("repo-1 backfilled tag unexpected defaults: %+v", r1.TagRefs[1])
	}

	r2, err := upgraded.GetRegisteredRepo(ctx, "repo-2")
	if err != nil {
		t.Fatalf("GetRegisteredRepo(repo-2): %v", err)
	}
	if len(r2.Tags) != 0 || len(r2.TagRefs) != 0 {
		t.Fatalf("repo-2 whitespace-only tags should normalize empty, got tags=%v refs=%+v", r2.Tags, r2.TagRefs)
	}
	var r2RawJSON string
	if err := upgraded.sqlDB.QueryRowContext(ctx, `SELECT tags_json FROM registered_repos WHERE repo_id = 'repo-2'`).Scan(&r2RawJSON); err != nil || r2RawJSON != "[]" {
		t.Fatalf("repo-2 raw tags_json = %q (err=%v), want []", r2RawJSON, err)
	}

	r3, err := upgraded.GetRegisteredRepo(ctx, "repo-3")
	if err != nil {
		t.Fatalf("GetRegisteredRepo(repo-3): %v", err)
	}
	if !slices.Equal(r3.Tags, []string{"Go", "Rust"}) || len(r3.TagRefs) != 2 {
		t.Fatalf("repo-3 tags=%v refs=%d, want [Go Rust]", r3.Tags, len(r3.TagRefs))
	}
	if r3.TagRefs[0].TagID != r1.TagRefs[2].TagID {
		t.Fatalf("expected repo-3 'go' to reuse repo-1 'Go' tag_id (%s != %s)", r3.TagRefs[0].TagID, r1.TagRefs[2].TagID)
	}

	// 3. 核验 ListTagDefinitions 单 SQL 聚合计数。
	defsBefore, err := upgraded.ListTagDefinitions(ctx)
	if err != nil {
		t.Fatalf("ListTagDefinitions: %v", err)
	}
	if len(defsBefore) != 4 {
		t.Fatalf("expected 4 unique global tag definitions, got %d", len(defsBefore))
	}
	repoCountByName := make(map[string]uint32, len(defsBefore))
	for _, d := range defsBefore {
		repoCountByName[d.Name] = d.RepoCount
		if d.SessionCount != 0 {
			t.Fatalf("tag %q expected SessionCount=0, got %d", d.Name, d.SessionCount)
		}
	}
	if repoCountByName["BugFix"] != 1 || repoCountByName["Go"] != 2 || repoCountByName["Rust"] != 1 || repoCountByName[wantTruncated] != 1 {
		t.Fatalf("unexpected repo counts: %+v", repoCountByName)
	}

	// 4. 重复执行 v35 迁移必须完全幂等、不增殖标签定义或绑定。
	if _, err := upgraded.sqlDB.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 35`); err != nil {
		t.Fatalf("reset v35 row: %v", err)
	}
	if err := runMigrations(ctx, upgraded.sqlDB); err != nil {
		t.Fatalf("re-run v35 migration failed: %v", err)
	}
	if err := runMigrations(ctx, upgraded.sqlDB); err != nil {
		t.Fatalf("third runMigrations failed: %v", err)
	}
	defsAfter, err := upgraded.ListTagDefinitions(ctx)
	if err != nil {
		t.Fatalf("ListTagDefinitions after idempotent rerun: %v", err)
	}
	if len(defsAfter) != len(defsBefore) {
		t.Fatalf("idempotent rerun changed definition count: before=%d after=%d", len(defsBefore), len(defsAfter))
	}
}

func TestRepoTagsMirrorSyncAcrossRenameDeleteBatchAndMerge(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	t1, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: "后端", Icon: "server", ColorToken: "lapis"})
	if err != nil {
		t.Fatalf("create t1: %v", err)
	}
	t2, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: "内核", Icon: "cpu", ColorToken: "bamboo"})
	if err != nil {
		t.Fatalf("create t2: %v", err)
	}
	t3, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: "临时", Icon: "flame", ColorToken: "amber"})
	if err != nil {
		t.Fatalf("create t3: %v", err)
	}
	t4, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: "遗留", Icon: "archive", ColorToken: "plum"})
	if err != nil {
		t.Fatalf("create t4: %v", err)
	}

	for _, id := range []string{"r1", "r2"} {
		if err := store.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{
			RepoID:            id,
			DisplayName:       "Repo-" + id,
			OriginRootPath:    "/ws/" + id,
			NormalizedPathKey: "/ws/" + id,
		}); err != nil {
			t.Fatalf("CreateRegisteredRepo(%s): %v", id, err)
		}
	}
	if _, err := store.ReplaceRepoTags(ctx, "r1", []string{t1.TagID, t2.TagID}); err != nil {
		t.Fatalf("ReplaceRepoTags(r1): %v", err)
	}
	if _, err := store.ReplaceRepoTags(ctx, "r2", []string{t2.TagID, t3.TagID, t4.TagID}); err != nil {
		t.Fatalf("ReplaceRepoTags(r2): %v", err)
	}

	// 活跃会话与已归档会话各绑一次 t1，验证 ListTagDefinitions 的 session_count 排除已归档会话。
	for _, sid := range []string{"s-active", "s-archived"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{SessionID: sid, WorkspaceRoot: "/ws/r1"}); err != nil {
			t.Fatalf("CreateSession(%s): %v", sid, err)
		}
		if _, _, _, err := store.ReplaceUserSessionTags(ctx, sid, []string{t1.TagID}); err != nil {
			t.Fatalf("ReplaceUserSessionTags(%s): %v", sid, err)
		}
	}
	if _, err := store.sqlDB.ExecContext(ctx, `UPDATE sessions SET archived_unix_ms = 9999 WHERE session_id = 's-archived'`); err != nil {
		t.Fatalf("mark s-archived: %v", err)
	}

	gotT1, err := store.GetTagDefinition(ctx, t1.TagID)
	if err != nil {
		t.Fatalf("GetTagDefinition(t1): %v", err)
	}
	if gotT1.SessionCount != 1 || gotT1.RepoCount != 1 {
		t.Fatalf("t1 counts = (sess=%d, repo=%d), want (1, 1)", gotT1.SessionCount, gotT1.RepoCount)
	}

	readRawTagsJSON := func(repoID string) string {
		t.Helper()
		var raw string
		if err := store.sqlDB.QueryRowContext(ctx, `SELECT tags_json FROM registered_repos WHERE repo_id = ?`, repoID).Scan(&raw); err != nil {
			t.Fatalf("read tags_json(%s): %v", repoID, err)
		}
		return raw
	}

	// 1. 改名 t1 -> "服务端"：同步更新 r1.tags_json 且不误增 revision。
	renamed, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		TagID:      t1.TagID,
		Name:       "服务端",
		Icon:       "server-cog",
		ColorToken: "lapis",
	})
	if err != nil || renamed.Name != "服务端" || renamed.Icon != "server-cog" {
		t.Fatalf("rename t1 failed: %+v err=%v", renamed, err)
	}
	r1, err := store.GetRegisteredRepo(ctx, "r1")
	if err != nil {
		t.Fatalf("GetRegisteredRepo(r1): %v", err)
	}
	if !slices.Equal(r1.Tags, []string{"服务端", "内核"}) || r1.Revision != 1 {
		t.Fatalf("r1 after rename: tags=%v rev=%d", r1.Tags, r1.Revision)
	}
	if raw := readRawTagsJSON("r1"); raw != `["服务端","内核"]` {
		t.Fatalf("r1 raw tags_json after rename = %s", raw)
	}

	// 2. 单删 t3：同步清理 r2.tags_json。
	if err := store.DeleteTagDefinition(ctx, t3.TagID); err != nil {
		t.Fatalf("DeleteTagDefinition(t3): %v", err)
	}
	if raw := readRawTagsJSON("r2"); raw != `["内核","遗留"]` {
		t.Fatalf("r2 raw tags_json after delete t3 = %s", raw)
	}

	// 3. 合并 t4 -> t1：r2 自动迁入「服务端」并同步 tags_json 镜像。
	mergeRes, err := store.MergeTagDefinitions(ctx, []string{t4.TagID}, t1.TagID)
	if err != nil {
		t.Fatalf("MergeTagDefinitions(t4->t1): %v", err)
	}
	if mergeRes.MergedSourceCount != 1 || mergeRes.AffectedRepoCount != 1 || mergeRes.TargetTag.RepoCount != 2 {
		t.Fatalf("unexpected merge result: %+v target=%+v", mergeRes, mergeRes.TargetTag)
	}
	if raw := readRawTagsJSON("r2"); raw != `["内核","服务端"]` {
		t.Fatalf("r2 raw tags_json after merge = %s", raw)
	}

	// 4. 批量删除 [t1, t2]：级联清理全部绑定并将 r1/r2 tags_json 清回 []。
	delRes, err := store.BatchDeleteTagDefinitions(ctx, []string{t1.TagID, t2.TagID, "tag_nonexistent"})
	if err != nil {
		t.Fatalf("BatchDeleteTagDefinitions: %v", err)
	}
	if delRes.DeletedCount != 2 || delRes.AffectedRepoCount != 2 || delRes.DetachedRepoBindings != 4 ||
		delRes.AffectedSessionCount != 2 || delRes.DetachedSessionBindings != 2 {
		t.Fatalf("unexpected batch delete stats: %+v", delRes)
	}
	for _, rid := range []string{"r1", "r2"} {
		if raw := readRawTagsJSON(rid); raw != "[]" {
			t.Fatalf("%s raw tags_json after batch delete = %s, want []", rid, raw)
		}
		repo, gErr := store.GetRegisteredRepo(ctx, rid)
		if gErr != nil || len(repo.Tags) != 0 || len(repo.TagRefs) != 0 {
			t.Fatalf("%s expected empty tags after batch delete: tags=%v refs=%v err=%v", rid, repo.Tags, repo.TagRefs, gErr)
		}
	}
}
