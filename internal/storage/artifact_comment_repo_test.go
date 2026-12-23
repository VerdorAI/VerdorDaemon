package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestV33MigrationIdempotencySchemaAndTrigger(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v33_upgrade.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open fresh db failed: %v", err)
	}

	// 模拟 v31 老库状态：删除 v33 全部 7 张表、触发器与迁移记录，验证增量升级与重复执行 100% 幂等。
	if _, err := store.sqlDB.ExecContext(ctx, `
DROP TRIGGER IF EXISTS trg_artifacts_delete_comments;
DROP TABLE IF EXISTS comment_entries;
DROP TABLE IF EXISTS comment_threads;
DROP TABLE IF EXISTS artifact_blobs;
DROP TABLE IF EXISTS artifact_version_files;
DROP TABLE IF EXISTS artifact_versions;
DROP TABLE IF EXISTS artifact_session_links;
DROP TABLE IF EXISTS artifacts;
DELETE FROM schema_migrations WHERE version = 33;
`); err != nil {
		t.Fatalf("simulate v31 state failed: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close before upgrade failed: %v", err)
	}

	store, err = Open(dbPath)
	if err != nil {
		t.Fatalf("re-open upgraded db failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := runMigrations(ctx, store.sqlDB); err != nil {
		t.Fatalf("re-run runMigrations failed: %v", err)
	}

	var migCount int
	if err := store.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 33 AND name = 'artifacts_and_unified_comments'`,
	).Scan(&migCount); err != nil || migCount != 1 {
		t.Fatalf("expected v33 migration record, count=%d err=%v", migCount, err)
	}

	for _, tbl := range []string{
		"artifacts",
		"artifact_session_links",
		"artifact_versions",
		"artifact_version_files",
		"artifact_blobs",
		"comment_threads",
		"comment_entries",
	} {
		var cnt int
		if err := store.sqlDB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, tbl,
		).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("expected table %q to exist, count=%d err=%v", tbl, cnt, err)
		}
	}

	for _, idx := range []string{
		"idx_artifacts_project_updated",
		"idx_artifacts_session_updated",
		"idx_artifact_session_links_session",
		"idx_artifact_version_files_blob",
		"idx_comment_threads_target",
		"idx_comment_threads_unsent",
		"idx_comment_entries_thread_seq",
	} {
		var cnt int
		if err := store.sqlDB.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx,
		).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("expected index %q to exist, count=%d err=%v", idx, cnt, err)
		}
	}

	// 验证 idx_comment_entries_thread_seq 为 UNIQUE 索引。
	var idxSQL string
	if err := store.sqlDB.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_comment_entries_thread_seq'`,
	).Scan(&idxSQL); err != nil || !strings.Contains(strings.ToUpper(idxSQL), "UNIQUE INDEX") {
		t.Fatalf("expected UNIQUE INDEX on comment_entries(thread_id, seq), got sql=%q err=%v", idxSQL, err)
	}

	// 验证触发器存在。
	var trgCount int
	if err := store.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND name = 'trg_artifacts_delete_comments'`,
	).Scan(&trgCount); err != nil || trgCount != 1 {
		t.Fatalf("expected trigger trg_artifacts_delete_comments, count=%d err=%v", trgCount, err)
	}
}

func TestArtifactRepoLifecycleLinksForkDeleteSessionAndGC(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 创建父会话与分叉会话，验证 artifact_session_links 外键与删会话保留产物本体。
	for _, sid := range []string{"sess_parent", "sess_fork", "sess_other"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:     sid,
			ProjectID:     "proj_1",
			WorkspaceRoot: "/ws/proj1",
			Title:         sid,
		}); err != nil {
			t.Fatalf("CreateSession(%s): %v", sid, err)
		}
	}

	shaShared := strings.Repeat("a", 64)
	shaOnly1 := strings.Repeat("b", 64)
	shaV2 := strings.Repeat("c", 64)

	art1 := contracts.ArtifactRecord{
		ArtifactID:       "art_01",
		ProjectID:        "proj_1",
		CreatorSessionID: "sess_parent",
		LatestSessionID:  "sess_parent",
		Title:            "架构方案文档",
		TypeName:         "document",
		HeadVersion:      1,
		CreatedUnixMs:    1000,
		UpdatedUnixMs:    1000,
	}
	ver1 := contracts.ArtifactVersionRecord{
		ArtifactID:      "art_01",
		Version:         1,
		TypeName:        "document",
		FormatVersion:   1,
		AuthorSessionID: "sess_parent",
		Note:            "init",
		FileCount:       2,
		TotalBytes:      300,
		CreatedUnixMs:   1000,
	}
	files1 := []contracts.ArtifactVersionFileRecord{
		{ArtifactID: "art_01", Version: 1, Path: "document.md", BlobSHA256: shaOnly1, SizeBytes: 100, MimeType: "text/markdown"},
		{ArtifactID: "art_01", Version: 1, Path: "images/a.png", BlobSHA256: shaShared, SizeBytes: 200, MimeType: "image/png"},
	}
	blobs1 := []contracts.ArtifactBlobRecord{
		{SHA256: shaOnly1, SizeBytes: 100, CreatedUnixMs: 1000},
		{SHA256: shaShared, SizeBytes: 200, CreatedUnixMs: 1000},
	}
	if err := store.CreateArtifactTx(ctx, art1, ver1, files1, blobs1, "sess_parent"); err != nil {
		t.Fatalf("CreateArtifactTx art_01: %v", err)
	}

	// 创建共享 shaShared 的第二份产物，用于验证 EraseArtifact art_01 不会误判 shaShared 为孤儿。
	art2 := contracts.ArtifactRecord{
		ArtifactID:       "art_02",
		ProjectID:        "proj_1",
		CreatorSessionID: "sess_other",
		LatestSessionID:  "sess_other",
		Title:            "交互演示页",
		TypeName:         "web",
		HeadVersion:      1,
		CreatedUnixMs:    2000,
		UpdatedUnixMs:    2000,
	}
	if err := store.CreateArtifactTx(ctx, art2,
		contracts.ArtifactVersionRecord{ArtifactID: "art_02", Version: 1, TypeName: "web", FormatVersion: 1, FileCount: 1, TotalBytes: 200, CreatedUnixMs: 2000},
		[]contracts.ArtifactVersionFileRecord{{ArtifactID: "art_02", Version: 1, Path: "index.html", BlobSHA256: shaShared, SizeBytes: 200, MimeType: "text/html"}},
		[]contracts.ArtifactBlobRecord{{SHA256: shaShared, SizeBytes: 200, CreatedUnixMs: 2000}},
		"sess_other",
	); err != nil {
		t.Fatalf("CreateArtifactTx art_02: %v", err)
	}

	// 1. 乐观锁追加版本（错 base_version 返回 conflict=true，正确 base_version 推进至 v2）。
	conflict, latest, err := store.AppendArtifactVersionTx(ctx, "art_01", 99, "", "sess_parent",
		contracts.ArtifactVersionRecord{TypeName: "document", FormatVersion: 1, CreatedUnixMs: 1500},
		nil, nil, "sess_parent",
	)
	if err != nil || !conflict || latest != 1 {
		t.Fatalf("expected optimistic conflict latest=1, got conflict=%v latest=%d err=%v", conflict, latest, err)
	}

	conflict, latest, err = store.AppendArtifactVersionTx(ctx, "art_01", 1, "架构方案文档 v2", "sess_parent",
		contracts.ArtifactVersionRecord{TypeName: "document", FormatVersion: 1, AuthorSessionID: "sess_parent", Note: "v2", FileCount: 1, TotalBytes: 150, CreatedUnixMs: 2500},
		[]contracts.ArtifactVersionFileRecord{{ArtifactID: "art_01", Version: 2, Path: "document.md", BlobSHA256: shaV2, SizeBytes: 150, MimeType: "text/markdown"}},
		[]contracts.ArtifactBlobRecord{{SHA256: shaV2, SizeBytes: 150, CreatedUnixMs: 2500}},
		"sess_parent",
	)
	if err != nil || conflict || latest != 2 {
		t.Fatalf("expected append v2 success, got conflict=%v latest=%d err=%v", conflict, latest, err)
	}

	// GetArtifactVersion(version=0) 应自动返回最新 head_version=2。
	headMeta, headFiles, err := store.GetArtifactVersion(ctx, "art_01", 0)
	if err != nil || headMeta.Version != 2 || len(headFiles) != 1 || headFiles[0].BlobSHA256 != shaV2 {
		t.Fatalf("unexpected head version: meta=%+v files=%+v err=%v", headMeta, headFiles, err)
	}

	// 2. ForkSession 拷贝关联，且删除父会话仅清理父会话关联、绝不删除产物本体！
	if err := store.CopySessionArtifactLinks(ctx, "sess_parent", "sess_fork", 3000); err != nil {
		t.Fatalf("CopySessionArtifactLinks: %v", err)
	}
	forkList, _, err := store.ListArtifacts(ctx, contracts.ArtifactListFilter{SessionID: "sess_fork"})
	if err != nil || len(forkList) != 1 || forkList[0].ArtifactID != "art_01" {
		t.Fatalf("expected forked session to see art_01, got %+v err=%v", forkList, err)
	}
	if err := store.DeleteSession(ctx, "sess_parent"); err != nil {
		t.Fatalf("DeleteSession(sess_parent): %v", err)
	}
	stillThere, err := store.GetArtifact(ctx, "art_01", false)
	if err != nil || stillThere.HeadVersion != 2 {
		t.Fatalf("deleting session must never delete artifact body, got %+v err=%v", stillThere, err)
	}
	// artifact_session_links 中 sess_parent 的关联应已级联清空，sess_fork 仍保留。
	var parentLinks, forkLinks int
	_ = store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM artifact_session_links WHERE session_id = 'sess_parent'`).Scan(&parentLinks)
	_ = store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM artifact_session_links WHERE session_id = 'sess_fork'`).Scan(&forkLinks)
	if parentLinks != 0 || forkLinks != 1 {
		t.Fatalf("expected parentLinks=0 forkLinks=1, got parent=%d fork=%d", parentLinks, forkLinks)
	}

	// 3. MarkArtifactSeen 严格单调递增 MAX(seen_version, ?)。
	seen, err := store.MarkArtifactSeen(ctx, "art_01", 2, 3100)
	if err != nil || seen != 2 {
		t.Fatalf("MarkArtifactSeen(2): seen=%d err=%v", seen, err)
	}
	seen, err = store.MarkArtifactSeen(ctx, "art_01", 1, 3200)
	if err != nil || seen != 2 {
		t.Fatalf("MarkArtifactSeen(1) must remain monotonic 2, got seen=%d err=%v", seen, err)
	}

	// 4. 列表分页与搜索过滤。
	page1, cursor, err := store.ListArtifacts(ctx, contracts.ArtifactListFilter{ProjectID: "proj_1", PageSize: 1})
	if err != nil || len(page1) != 1 || cursor == "" {
		t.Fatalf("page1 unexpected: len=%d cursor=%q err=%v", len(page1), cursor, err)
	}
	page2, cursor2, err := store.ListArtifacts(ctx, contracts.ArtifactListFilter{ProjectID: "proj_1", PageSize: 1, Cursor: cursor})
	if err != nil || len(page2) != 1 || cursor2 != "" || page2[0].ArtifactID == page1[0].ArtifactID {
		t.Fatalf("page2 unexpected: %+v cursor2=%q err=%v", page2, cursor2, err)
	}

	// 5. 为 art_01 添加产物评论，另为工作区文件添加一条评论，验证 EraseArtifact 触发器只删产物评论且检测孤儿 blob。
	if _, err := store.CreateCommentThread(ctx, contracts.CommentThreadRecord{
		ThreadID:         "thr_art_1",
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetID:         "art_01",
		CreatorSessionID: "sess_fork",
		CreatedUnixMs:    3300,
	}, contracts.CommentEntryRecord{
		CommentID: "cmt_art_1",
		Body:      "请补充性能数据",
	}); err != nil {
		t.Fatalf("CreateCommentThread artifact: %v", err)
	}
	if _, err := store.CreateCommentThread(ctx, contracts.CommentThreadRecord{
		ThreadID:         "thr_ws_1",
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetID:         "repo:r1:README.md",
		CreatorSessionID: "sess_fork",
		CreatedUnixMs:    3300,
	}, contracts.CommentEntryRecord{
		CommentID: "cmt_ws_1",
		Body:      "README 章节建议调整",
	}); err != nil {
		t.Fatalf("CreateCommentThread workspace: %v", err)
	}

	openCnt, unsentCnt, err := store.CountArtifactComments(ctx, "art_01")
	if err != nil || openCnt != 1 || unsentCnt != 1 {
		t.Fatalf("expected open=1 unsent=1, got open=%d unsent=%d err=%v", openCnt, unsentCnt, err)
	}

	// 软删 -> 恢复 -> 再软删过期。
	if _, err := store.SoftDeleteArtifact(ctx, "art_01", 4000); err != nil {
		t.Fatalf("SoftDeleteArtifact: %v", err)
	}
	if _, err := store.GetArtifact(ctx, "art_01", false); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for soft-deleted artifact, got %v", err)
	}
	if _, err := store.RestoreDeletedArtifact(ctx, "art_01", 4100); err != nil {
		t.Fatalf("RestoreDeletedArtifact: %v", err)
	}
	if _, err := store.SoftDeleteArtifact(ctx, "art_01", 5000); err != nil {
		t.Fatalf("SoftDeleteArtifact again: %v", err)
	}
	expired, err := store.ListExpiredDeletedArtifacts(ctx, 5000, 10)
	if err != nil || len(expired) != 1 || expired[0] != "art_01" {
		t.Fatalf("expected art_01 expired, got %+v err=%v", expired, err)
	}

	// 硬抹除 art_01：触发器自动清理 thr_art_1 及其条目，保留 thr_ws_1，且孤儿 blob 仅含 shaOnly1 与 shaV2（不含共享的 shaShared）。
	erased, err := store.EraseArtifact(ctx, "art_01")
	if err != nil || !erased {
		t.Fatalf("EraseArtifact: erased=%v err=%v", erased, err)
	}
	if _, err := store.GetCommentThread(ctx, "thr_art_1"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected trigger to delete artifact comment thread thr_art_1, got err=%v", err)
	}
	var orphanEntries int
	_ = store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM comment_entries WHERE thread_id = 'thr_art_1'`).Scan(&orphanEntries)
	if orphanEntries != 0 {
		t.Fatalf("expected 0 orphan comment_entries, got %d", orphanEntries)
	}
	if _, err := store.GetCommentThread(ctx, "thr_ws_1"); err != nil {
		t.Fatalf("workspace comment thread thr_ws_1 must survive artifact erase: %v", err)
	}

	orphans, err := store.ListUnreferencedBlobs(ctx, 100)
	if err != nil {
		t.Fatalf("ListUnreferencedBlobs: %v", err)
	}
	orphanSet := map[string]bool{}
	for _, b := range orphans {
		orphanSet[b.SHA256] = true
	}
	if !orphanSet[shaOnly1] || !orphanSet[shaV2] || orphanSet[shaShared] {
		t.Fatalf("unexpected orphan blobs: %+v", orphanSet)
	}
	// 对仍在被引用的 shaShared 执行原子孤儿删除必须返回 false 绝不误删。
	if delShared, err := store.DeleteUnreferencedBlobRecord(ctx, shaShared); err != nil || delShared {
		t.Fatalf("expected referenced blob not deleted, got deleted=%v err=%v", delShared, err)
	}
	if delOrphan, err := store.DeleteUnreferencedBlobRecord(ctx, shaOnly1); err != nil || !delOrphan {
		t.Fatalf("expected unreferenced blob deleted, got deleted=%v err=%v", delOrphan, err)
	}
}

func TestCommentRepoDraftSessionIsolationSentAndLimits(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 会话 A 与会话 B 针对同一工作区文件分别创建草稿评论，验证 BUG 0174 会话隔离。
	thA, err := store.CreateCommentThread(ctx, contracts.CommentThreadRecord{
		ThreadID:         "thr_A",
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetID:         "repo:r1:docs/spec.md",
		CreatorSessionID: "sess_A",
		AnchorJSON:       `{"anchor_kind":"paragraph","start_block":1}`,
		CreatedUnixMs:    1000,
	}, contracts.CommentEntryRecord{
		CommentID: "cmt_A1",
		Body:      "会话 A 的批注",
	})
	if err != nil || len(thA.Entries) != 1 || thA.Entries[0].Seq != 1 {
		t.Fatalf("CreateCommentThread A failed: %+v err=%v", thA, err)
	}
	if _, err := store.CreateCommentThread(ctx, contracts.CommentThreadRecord{
		ThreadID:         "thr_B",
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_WORKSPACE_FILE,
		TargetID:         "repo:r1:docs/spec.md",
		CreatorSessionID: "sess_B",
		CreatedUnixMs:    1100,
	}, contracts.CommentEntryRecord{
		CommentID: "cmt_B1",
		Body:      "会话 B 的批注",
	}); err != nil {
		t.Fatalf("CreateCommentThread B failed: %v", err)
	}

	unsentA, err := store.ListCommentThreads(ctx, contracts.CommentListFilter{
		CreatorSessionID: "sess_A",
		OnlyUnsent:       true,
	})
	if err != nil || len(unsentA) != 1 || unsentA[0].ThreadID != "thr_A" {
		t.Fatalf("expected isolated unsent draft only thr_A, got %+v err=%v", unsentA, err)
	}

	// MarkCommentsSent 幂等标记：首次返回 1，重复调用返回 0 且保留首次 sent_unix_ms。
	marked, err := store.MarkCommentsSent(ctx, []string{"thr_A", "thr_A"}, "sess_A", 2000)
	if err != nil || marked != 1 {
		t.Fatalf("MarkCommentsSent first: marked=%d err=%v", marked, err)
	}
	markedAgain, err := store.MarkCommentsSent(ctx, []string{"thr_A"}, "sess_A", 9999)
	if err != nil || markedAgain != 0 {
		t.Fatalf("MarkCommentsSent second should be idempotent 0, got %d err=%v", markedAgain, err)
	}
	gotA, err := store.GetCommentThread(ctx, "thr_A")
	if err != nil || gotA.SentUnixMs != 2000 || gotA.Entries[0].SentUnixMs != 2000 {
		t.Fatalf("expected preserved sent_unix_ms=2000, got %+v err=%v", gotA, err)
	}

	// DeleteUnsentComment 拒绝删除已发送评论，允许删除未发送草稿并清理空线程。
	if _, _, _, _, _, err := store.DeleteUnsentComment(ctx, "cmt_A1"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed deleting sent comment, got %v", err)
	}
	del, thDel, tid, _, _, err := store.DeleteUnsentComment(ctx, "cmt_B1")
	if err != nil || !del || !thDel || tid != "thr_B" {
		t.Fatalf("expected unsent comment and empty thread deleted, got del=%v thDel=%v tid=%q err=%v", del, thDel, tid, err)
	}

	// 校验单条 4000 字符上限与单线程 200 条上限。
	tooLong := strings.Repeat("字", contracts.ArtifactMaxCommentBodyChars+1)
	if _, _, err := store.AppendCommentEntry(ctx, "thr_A", contracts.CommentEntryRecord{
		CommentID: "cmt_too_long",
		Body:      tooLong,
	}); err == nil {
		t.Fatalf("expected error for body exceeding 4000 chars")
	}

	for i := 2; i <= contracts.ArtifactMaxEntriesPerThread; i++ {
		if _, _, err := store.AppendCommentEntry(ctx, "thr_A", contracts.CommentEntryRecord{
			CommentID: fmt.Sprintf("cmt_A_%d", i),
			Body:      fmt.Sprintf("reply %d", i),
		}); err != nil {
			t.Fatalf("AppendCommentEntry #%d failed: %v", i, err)
		}
	}
	if _, _, err := store.AppendCommentEntry(ctx, "thr_A", contracts.CommentEntryRecord{
		CommentID: "cmt_A_overflow",
		Body:      "overflow",
	}); err == nil {
		t.Fatalf("expected error exceeding 200 entries per thread")
	} else {
		var ce *contracts.CodedError
		if !errors.As(err, &ce) || ce.Reason != contracts.ReasonCommentLimitExceeded {
			t.Fatalf("expected ReasonCommentLimitExceeded, got %v", err)
		}
	}
}

func TestP17SentThreadUserFollowUpOnlyUnsentAndMarkCommentsSent(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	// 创建关联产物以便一并核验 CountArtifactComments 统计口径。
	if err := store.CreateArtifactTx(ctx,
		contracts.ArtifactRecord{
			ArtifactID:    "art_p17",
			Title:         "Follow-up Doc",
			TypeName:      "document",
			HeadVersion:   1,
			CreatedUnixMs: 1000,
			UpdatedUnixMs: 1000,
		},
		contracts.ArtifactVersionRecord{
			ArtifactID:    "art_p17",
			Version:       1,
			TypeName:      "document",
			FormatVersion: 1,
			FileCount:     1,
			TotalBytes:    10,
			CreatedUnixMs: 1000,
		},
		[]contracts.ArtifactVersionFileRecord{{
			ArtifactID: "art_p17",
			Version:    1,
			Path:       "document.md",
			BlobSHA256: strings.Repeat("d", 64),
			SizeBytes:  10,
			MimeType:   "text/markdown",
		}},
		[]contracts.ArtifactBlobRecord{{
			SHA256:        strings.Repeat("d", 64),
			SizeBytes:     10,
			CreatedUnixMs: 1000,
		}},
		"",
	); err != nil {
		t.Fatalf("CreateArtifactTx: %v", err)
	}

	// 1. 创建线程并首次标记已发送（sent_unix_ms=2000）。
	if _, err := store.CreateCommentThread(ctx, contracts.CommentThreadRecord{
		ThreadID:         "thr_p17",
		TargetKind:       corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetID:         "art_p17",
		CreatorSessionID: "sess_1",
		CreatedUnixMs:    1000,
	}, contracts.CommentEntryRecord{
		CommentID:       "cmt_u1",
		AuthorKind:      corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER,
		AuthorSessionID: "sess_1",
		Body:            "首轮批注",
	}); err != nil {
		t.Fatalf("CreateCommentThread: %v", err)
	}

	marked1, err := store.MarkCommentsSent(ctx, []string{"thr_p17"}, "sess_1", 2000)
	if err != nil || marked1 != 1 {
		t.Fatalf("first MarkCommentsSent: marked=%d err=%v", marked1, err)
	}

	// 2. 智能体回复（author_kind=AGENT, sent_unix_ms=0）不应把线程重新纳入 OnlyUnsent。
	if _, _, err := store.AppendCommentEntry(ctx, "thr_p17", contracts.CommentEntryRecord{
		CommentID:       "cmt_a2",
		AuthorKind:      corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_AGENT,
		AuthorSessionID: "sess_1",
		Body:            "智能体回复",
		CreatedUnixMs:   2500,
	}); err != nil {
		t.Fatalf("AppendCommentEntry agent: %v", err)
	}
	unsentAfterAgent, err := store.ListCommentThreads(ctx, contracts.CommentListFilter{
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetID:   "art_p17",
		OnlyUnsent: true,
	})
	if err != nil || len(unsentAfterAgent) != 0 {
		t.Fatalf("expected 0 unsent threads after agent reply, got %+v err=%v", unsentAfterAgent, err)
	}

	// 3. 用户在已发送线程下追加多轮追问（author_kind=USER, sent_unix_ms=0）。
	if _, _, err := store.AppendCommentEntry(ctx, "thr_p17", contracts.CommentEntryRecord{
		CommentID:       "cmt_u3",
		AuthorKind:      corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER,
		AuthorSessionID: "sess_1",
		Body:            "第二轮用户追问",
		CreatedUnixMs:   3000,
	}); err != nil {
		t.Fatalf("AppendCommentEntry user follow-up: %v", err)
	}

	// OnlyUnsent 必须查出该线程，且 CountArtifactComments 的 unsentCount 应为 1。
	unsentFollowUp, err := store.ListCommentThreads(ctx, contracts.CommentListFilter{
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetID:   "art_p17",
		OnlyUnsent: true,
	})
	if err != nil || len(unsentFollowUp) != 1 || unsentFollowUp[0].ThreadID != "thr_p17" {
		t.Fatalf("expected sent thread with unsent user follow-up returned by OnlyUnsent, got %+v err=%v", unsentFollowUp, err)
	}
	if _, unsentCnt, err := store.CountArtifactComments(ctx, "art_p17"); err != nil || unsentCnt != 1 {
		t.Fatalf("expected CountArtifactComments unsentCount=1 for user follow-up, got %d err=%v", unsentCnt, err)
	}

	// 4. MarkCommentsSent 必须将该追问置为 sent_unix_ms=5000，计入 marked=1，且不覆写线程首次 sent_unix_ms=2000！
	marked2, err := store.MarkCommentsSent(ctx, []string{"thr_p17"}, "sess_1", 5000)
	if err != nil || marked2 != 1 {
		t.Fatalf("MarkCommentsSent for follow-up: expected marked=1, got %d err=%v", marked2, err)
	}
	got, err := store.GetCommentThread(ctx, "thr_p17")
	if err != nil {
		t.Fatalf("GetCommentThread: %v", err)
	}
	if got.SentUnixMs != 2000 {
		t.Fatalf("expected thread original sent_unix_ms preserved as 2000, got %d", got.SentUnixMs)
	}
	if len(got.Entries) != 3 || got.Entries[2].SentUnixMs != 5000 {
		t.Fatalf("expected follow-up entry sent_unix_ms=5000, got %+v", got.Entries)
	}

	// 再次查询 OnlyUnsent 归零，幂等再次调用 MarkCommentsSent 返回 0。
	unsentAfterMark, err := store.ListCommentThreads(ctx, contracts.CommentListFilter{
		TargetKind: corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetID:   "art_p17",
		OnlyUnsent: true,
	})
	if err != nil || len(unsentAfterMark) != 0 {
		t.Fatalf("expected 0 unsent threads after marking follow-up sent, got %+v err=%v", unsentAfterMark, err)
	}
	if marked3, err := store.MarkCommentsSent(ctx, []string{"thr_p17"}, "sess_1", 9000); err != nil || marked3 != 0 {
		t.Fatalf("expected idempotent 0 on repeat MarkCommentsSent, got %d err=%v", marked3, err)
	}

	// 5. 若线程已被标记 RESOLVED，即使再含未发用户条目，OnlyUnsent 也不返回已解决线程。
	if _, _, err := store.AppendCommentEntry(ctx, "thr_p17", contracts.CommentEntryRecord{
		CommentID:  "cmt_u4",
		AuthorKind: corev1.CommentAuthorKind_COMMENT_AUTHOR_KIND_USER,
		Body:       "已解决线程上的条目",
	}); err != nil {
		t.Fatalf("AppendCommentEntry u4: %v", err)
	}
	if _, err := store.SetCommentThreadResolved(ctx, "thr_p17", true, 6000); err != nil {
		t.Fatalf("SetCommentThreadResolved: %v", err)
	}
	unsentResolved, err := store.ListCommentThreads(ctx, contracts.CommentListFilter{
		TargetKind:      corev1.CommentTargetKind_COMMENT_TARGET_KIND_ARTIFACT,
		TargetID:        "art_p17",
		IncludeResolved: true,
		OnlyUnsent:      true,
	})
	if err != nil || len(unsentResolved) != 0 {
		t.Fatalf("expected resolved thread excluded from OnlyUnsent even with IncludeResolved=true, got %+v err=%v", unsentResolved, err)
	}
}
