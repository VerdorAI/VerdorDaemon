package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestTagMigrationIdempotentAndReopen(t *testing.T) {
	ctx := context.Background()
	store, dbPath := openTestStore(t)

	// 模拟已存在列时重复执行 ensureTableColumn 与 runMigrations 必须幂等成功。
	tx, err := store.sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := ensureTableColumn(ctx, tx, "sessions", "last_read_seq", `ALTER TABLE sessions ADD COLUMN last_read_seq INTEGER NOT NULL DEFAULT 0`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ensureTableColumn(last_read_seq) should be idempotent: %v", err)
	}
	if err := ensureTableColumn(ctx, tx, "sessions", "pinned", `ALTER TABLE sessions ADD COLUMN pinned INTEGER NOT NULL DEFAULT 0`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ensureTableColumn(pinned) should be idempotent: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := runMigrations(ctx, store.sqlDB); err != nil {
		t.Fatalf("second runMigrations failed: %v", err)
	}

	// 写入 last_read_seq 与 pinned，关闭重开后应完整持久保留。
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-mig-1",
		Title:         "迁移验证",
		WorkspaceRoot: "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	seq := uint64(42)
	pinned := true
	title := "更新标题"
	if err := store.UpdateSessionBasicMetadata(ctx, "sess-mig-1", contracts.SessionBasicMetadataUpdate{
		Title:       &title,
		Pinned:      &pinned,
		LastReadSeq: &seq,
	}); err != nil {
		t.Fatalf("UpdateSessionBasicMetadata: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	got, err := reopened.GetSession(ctx, "sess-mig-1")
	if err != nil {
		t.Fatalf("GetSession after reopen: %v", err)
	}
	if got.Title != "更新标题" || !got.Pinned || got.LastReadSeq != 42 {
		t.Fatalf("unexpected persisted basic metadata: title=%q pinned=%v last_read_seq=%d", got.Title, got.Pinned, got.LastReadSeq)
	}
}

func TestTagDefinitionsNormalizationAndCascadeDelete(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-tag-1",
		Title:         "标签会话",
		WorkspaceRoot: "/tmp/ws",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 名称长度非法与空白应拒绝。
	if _, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: "   "}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for blank name, got %v", err)
	}
	if _, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: "这是一个超过十六个字符限制的标签名呀"}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for >16 rune name, got %v", err)
	}

	// 非法格式图标与非法色系自动兜底 tag / neutral；合法全套 Lucide kebab-case 图标与 6 档色系保留（design/0082）。
	def1, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name:       "  BugFix  ",
		Icon:       "bad_icon!",
		ColorToken: "rainbow-rgb",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition def1: %v", err)
	}
	if def1.Name != "BugFix" || def1.NameNorm != "bugfix" || def1.Icon != "tag" || def1.ColorToken != "neutral" {
		t.Fatalf("unexpected normalized def1: %+v", def1)
	}

	// 大小写不敏感防重名。
	if _, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name: "bugfix",
		Icon: "bug",
	}); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists for case-insensitive duplicate, got %v", err)
	}

	// 编辑合法白名单图标与色系。
	updatedDef1, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		TagID:      def1.TagID,
		Name:       "排障",
		Icon:       "bug",
		ColorToken: "vermilion",
	})
	if err != nil {
		t.Fatalf("update def1: %v", err)
	}
	if updatedDef1.Icon != "bug" || updatedDef1.ColorToken != "vermilion" || updatedDef1.Name != "排障" {
		t.Fatalf("unexpected updated def1: %+v", updatedDef1)
	}

	// 绑定到会话（AI 来源），随后再以 ReplaceUserSessionTags 保留并追加用户标签。
	if _, err := store.AddSessionTags(ctx, "sess-tag-1", []*contracts.SessionTagBindingRecord{
		{
			TagID:         def1.TagID,
			Origin:        contracts.TagOriginAI,
			TaggedByModel: "claude-sonnet-4",
			Reason:        "排查竞态",
		},
	}); err != nil {
		t.Fatalf("AddSessionTags: %v", err)
	}

	def2, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name:       "架构",
		Icon:       "layers",
		ColorToken: "lapis",
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition def2: %v", err)
	}

	added, removed, current, err := store.ReplaceUserSessionTags(ctx, "sess-tag-1", []string{def1.TagID, def2.TagID})
	if err != nil {
		t.Fatalf("ReplaceUserSessionTags: %v", err)
	}
	if len(added) != 1 || added[0].TagID != def2.TagID || len(removed) != 0 || len(current) != 2 {
		t.Fatalf("unexpected replace diff: added=%d removed=%d current=%d", len(added), len(removed), len(current))
	}
	// 既有 AI 来源元数据应完整保留。
	for _, b := range current {
		if b.TagID == def1.TagID && (b.Origin != contracts.TagOriginAI || b.TaggedByModel != "claude-sonnet-4" || b.Reason != "排查竞态") {
			t.Fatalf("AI binding metadata lost after replace: %+v", b)
		}
		if b.TagID == def2.TagID && b.Origin != contracts.TagOriginUser {
			t.Fatalf("expected user origin for newly added tag: %+v", b)
		}
	}

	// 验证单会话最多 8 个标签硬限制。
	nineIDs := []string{def1.TagID, def2.TagID}
	for i := 3; i <= 9; i++ {
		d, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{Name: fmt.Sprintf("标签%d", i)})
		if err != nil {
			t.Fatalf("create tag %d: %v", i, err)
		}
		nineIDs = append(nineIDs, d.TagID)
	}
	if _, _, _, err := store.ReplaceUserSessionTags(ctx, "sess-tag-1", nineIDs); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for >8 tags, got %v", err)
	}

	// 删除全局标签定义必须级联清理会话绑定。
	if err := store.DeleteTagDefinition(ctx, def1.TagID); err != nil {
		t.Fatalf("DeleteTagDefinition: %v", err)
	}
	sess, err := store.GetSession(ctx, "sess-tag-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if len(sess.Tags) != 1 || sess.Tags[0].GetTagId() != def2.TagID {
		t.Fatalf("expected cascade delete to leave only def2, got %+v", sess.Tags)
	}
}

func TestContextDeltaCompactionAndConsume(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-delta-1",
		Title:         "增量测试",
		WorkspaceRoot: "/tmp/ws",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 1. 先加后删同一实体 -> 自动抵消为空。
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    "sess-delta-1",
		Category:     contracts.ContextDeltaCategoryTag,
		Op:           contracts.ContextDeltaOpAdd,
		TargetKey:    "tag_1",
		DisplayLabel: "重构",
	}); err != nil {
		t.Fatalf("RecordContextDelta add: %v", err)
	}
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    "sess-delta-1",
		Category:     contracts.ContextDeltaCategoryTag,
		Op:           contracts.ContextDeltaOpRemove,
		TargetKey:    "tag_1",
		DisplayLabel: "重构",
	}); err != nil {
		t.Fatalf("RecordContextDelta remove: %v", err)
	}
	pending, err := store.ListPendingContextDeltas(ctx, "sess-delta-1")
	if err != nil {
		t.Fatalf("ListPendingContextDeltas: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("expected 0 pending deltas after add+remove compaction, got %d", len(pending))
	}

	// 2. 同向重复写入去重并刷新 label。
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    "sess-delta-1",
		Category:     contracts.ContextDeltaCategoryProject,
		Op:           contracts.ContextDeltaOpAdd,
		TargetKey:    "repo_a",
		DisplayLabel: "OldName",
	}); err != nil {
		t.Fatalf("RecordContextDelta project 1: %v", err)
	}
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    "sess-delta-1",
		Category:     contracts.ContextDeltaCategoryProject,
		Op:           contracts.ContextDeltaOpAdd,
		TargetKey:    "repo_a",
		DisplayLabel: "VerdorDesktop",
	}); err != nil {
		t.Fatalf("RecordContextDelta project 2: %v", err)
	}

	count, err := store.CountPendingContextDeltas(ctx, "sess-delta-1")
	if err != nil {
		t.Fatalf("CountPendingContextDeltas: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected deduped count=1, got %d", count)
	}
	pending, _ = store.ListPendingContextDeltas(ctx, "sess-delta-1")
	if len(pending) != 1 || pending[0].DisplayLabel != "VerdorDesktop" {
		t.Fatalf("unexpected deduped pending delta: %+v", pending)
	}

	// 验证 GetSession / ListSessionsFiltered / GetSnapshotData 同步带出 PendingContextDeltaCount。
	gotSess, err := store.GetSession(ctx, "sess-delta-1")
	if err != nil || gotSess.PendingContextDeltaCount != 1 {
		t.Fatalf("GetSession pending count = %d, err=%v", gotSess.PendingContextDeltaCount, err)
	}
	snap, err := store.GetSnapshotData(ctx, "sess-delta-1", 10)
	if err != nil || snap.Session.PendingContextDeltaCount != 1 {
		t.Fatalf("GetSnapshotData pending count = %d, err=%v", snap.Session.PendingContextDeltaCount, err)
	}

	// 3. 消费后归零；消费后再写入新变更互不干扰。
	if err := store.ConsumeContextDeltas(ctx, "sess-delta-1", "turn_1"); err != nil {
		t.Fatalf("ConsumeContextDeltas: %v", err)
	}
	count, err = store.CountPendingContextDeltas(ctx, "sess-delta-1")
	if err != nil || count != 0 {
		t.Fatalf("expected 0 pending deltas after consume, got %d (err=%v)", count, err)
	}
	if err := store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		SessionID:    "sess-delta-1",
		Category:     contracts.ContextDeltaCategoryProject,
		Op:           contracts.ContextDeltaOpRemove,
		TargetKey:    "repo_a",
		DisplayLabel: "VerdorDesktop",
	}); err != nil {
		t.Fatalf("RecordContextDelta post-consume remove: %v", err)
	}
	count, _ = store.CountPendingContextDeltas(ctx, "sess-delta-1")
	if count != 1 {
		t.Fatalf("expected 1 new pending delta after consume, got %d", count)
	}
}
