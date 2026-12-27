package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	_ "modernc.org/sqlite"
)

func TestMigrationV32SessionPlansAndLegacyV37Upgrade(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "plans_v32.sqlite3")

	// 1. 全新库初始化：确认 v32 迁移已落地且表与索引完整存在。
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open fresh db: %v", err)
	}
	assertV32SchemaReady(t, ctx, st)

	// 模拟老库已运行到 v37 但尚未包含 v32（无 session_plans 表且 schema_migrations 缺少 version=32）。
	if _, err := st.sqlDB.ExecContext(ctx, `
DROP TABLE IF EXISTS session_plans;
DELETE FROM schema_migrations WHERE version = 32;`); err != nil {
		t.Fatalf("simulate legacy v37 without v32: %v", err)
	}
	var maxVer int
	if err := st.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&maxVer); err != nil {
		t.Fatalf("query max version: %v", err)
	}
	if maxVer < 37 {
		t.Fatalf("expected legacy max version >= 37, got %d", maxVer)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close before upgrade: %v", err)
	}

	// 2. 重新打开老库：必须按 applied 集合补执行 v32，安全建表且保留 v37。
	upgraded, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open legacy v37 db for v32 backfill: %v", err)
	}
	assertV32SchemaReady(t, ctx, upgraded)

	if err := upgraded.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-v32-mig",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if _, err := upgraded.AppendPlanEventTx(ctx, "sess-v32-mig", nil, &corev1.SessionPlanSnapshot{
		PlanId: "default",
		Kind:   corev1.PlanKind_PLAN_KIND_CHECKLIST,
		Title:  "keep after idempotent re-run",
	}, false); err != nil {
		t.Fatalf("AppendPlanEventTx: %v", err)
	}
	if err := upgraded.Close(); err != nil {
		t.Fatalf("Close upgraded: %v", err)
	}

	// 3. 删除 schema_migrations 的 v32 记录但保留 session_plans 数据，再次 Open 必须 100% 幂等且不损数据。
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open raw: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version = 32`); err != nil {
		_ = rawDB.Close()
		t.Fatalf("delete v32 migration record: %v", err)
	}
	_ = rawDB.Close()

	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open idempotent v32 db: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	assertV32SchemaReady(t, ctx, reopened)

	plans, err := reopened.ListSessionPlans(ctx, "sess-v32-mig")
	if err != nil {
		t.Fatalf("ListSessionPlans after idempotent reopen: %v", err)
	}
	if len(plans) != 1 || plans[0].GetTitle() != "keep after idempotent re-run" {
		t.Fatalf("unexpected plans after idempotent reopen: %+v", plans)
	}
}

func assertV32SchemaReady(t *testing.T, ctx context.Context, st *SQLiteStore) {
	t.Helper()
	var migCount int
	if err := st.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 32 AND name = 'session_plans'`,
	).Scan(&migCount); err != nil || migCount != 1 {
		t.Fatalf("expected v32 migration recorded, count=%d err=%v", migCount, err)
	}
	var tblCount int
	if err := st.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'session_plans'`,
	).Scan(&tblCount); err != nil || tblCount != 1 {
		t.Fatalf("expected session_plans table, count=%d err=%v", tblCount, err)
	}
	var idxCount int
	if err := st.sqlDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_session_plans_session_updated'`,
	).Scan(&idxCount); err != nil || idxCount != 1 {
		t.Fatalf("expected idx_session_plans_session_updated index, count=%d err=%v", idxCount, err)
	}
}

func TestPlanRepoAppendListPaginationAndCascade(t *testing.T) {
	t.Parallel()
	store, _ := openTestStore(t)
	ctx := context.Background()

	const sid = "sess-plan-crud"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sid,
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 写入主会话 checklist、markdown 方案与子代理计划，并核对单调 nextSeq 覆写。
	pMain := &corev1.SessionPlanSnapshot{
		PlanId:        "default",
		Kind:          corev1.PlanKind_PLAN_KIND_CHECKLIST,
		Title:         "主计划",
		Explanation:   "首轮规划",
		TurnId:        "t1",
		UpdatedUnixMs: 1000,
		Entries: []*corev1.SessionPlanEntry{
			{Id: "1", Content: "步骤一", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_COMPLETED},
			{Id: "2", Content: "步骤二", ActiveLabel: "执行中", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_IN_PROGRESS},
		},
	}
	ev1 := &contracts.StoredEvent{TurnID: "t1", EventType: "plan_updated", TimestampUnixMs: 1000}
	seq1, err := store.AppendPlanEventTx(ctx, sid, ev1, pMain, false)
	if err != nil {
		t.Fatalf("AppendPlanEventTx main: %v", err)
	}
	if seq1 != 1 || pMain.Revision != seq1 || ev1.Seq != seq1 || ev1.Frame.GetSeq() != seq1 ||
		ev1.Frame.GetPlanUpdated().GetPlan().GetRevision() != seq1 {
		t.Fatalf("revision/seq mismatch: seq=%d planRev=%d evSeq=%d frameSeq=%d innerRev=%d",
			seq1, pMain.Revision, ev1.Seq, ev1.Frame.GetSeq(), ev1.Frame.GetPlanUpdated().GetPlan().GetRevision())
	}

	pSub := &corev1.SessionPlanSnapshot{
		PlanId:        "default",
		SubagentId:    "sub-worker-1",
		Kind:          corev1.PlanKind_PLAN_KIND_CHECKLIST,
		Title:         "子代理计划",
		TurnId:        "t1",
		UpdatedUnixMs: 2000,
		Entries:       []*corev1.SessionPlanEntry{{Id: "s1", Content: "检索代码", Status: corev1.PlanEntryStatus_PLAN_ENTRY_STATUS_PENDING}},
	}
	seq2, err := store.AppendPlanEventTx(ctx, sid, nil, pSub, false)
	if err != nil || seq2 != 2 {
		t.Fatalf("AppendPlanEventTx sub: seq=%d err=%v", seq2, err)
	}

	pMd := &corev1.SessionPlanSnapshot{
		PlanId:          "proposed:1",
		Kind:            corev1.PlanKind_PLAN_KIND_MARKDOWN,
		Title:           "方案稿",
		MarkdownContent: "# 设计提案\n详情",
		FilePath:        "/tmp/ws/plan.md",
		TurnId:          "t1",
		UpdatedUnixMs:   1500,
	}
	seq3, err := store.AppendPlanEventTx(ctx, sid, nil, pMd, false)
	if err != nil || seq3 != 3 {
		t.Fatalf("AppendPlanEventTx md: seq=%d err=%v", seq3, err)
	}

	// 追加多条普通消息与事件，模拟长会话窗口截断后 GetSnapshotDataWindow 仍保留全部 Plans。
	for i := 0; i < 5; i++ {
		if _, err := store.AppendEventTx(ctx, sid, &contracts.StoredEvent{
			TurnID:    "t1",
			EventType: "text_delta",
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_TextDelta{TextDelta: &corev1.TextDeltaEvent{Delta: "chunk"}},
			},
		}, &contracts.StoredMessage{
			MessageID: "m-" + string(rune('a'+i)),
			TurnID:    "t1",
			Role:      corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
			Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "body"}}}},
		}, nil); err != nil {
			t.Fatalf("AppendEventTx filler %d: %v", i, err)
		}
	}

	snap, err := store.GetSnapshotDataWindow(ctx, sid, 1, 1)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow: %v", err)
	}
	if len(snap.Messages) != 1 || len(snap.RecentEvents) != 1 {
		t.Fatalf("expected truncated window 1/1, got msgs=%d events=%d", len(snap.Messages), len(snap.RecentEvents))
	}
	if len(snap.Plans) != 3 {
		t.Fatalf("expected all 3 plans preserved across pagination, got %d", len(snap.Plans))
	}
	// 验证按 updated_unix_ms DESC 排序：sub(2000) -> md(1500) -> main(1000)。
	if snap.Plans[0].GetSubagentId() != "sub-worker-1" || snap.Plans[1].GetPlanId() != "proposed:1" || snap.Plans[2].GetPlanId() != "default" {
		t.Fatalf("unexpected plan sort order: %+v", snap.Plans)
	}

	// 验证 removed=true 精准删除主会话 default 槽位而不影响子代理与 markdown 槽位。
	rmPlan := &corev1.SessionPlanSnapshot{PlanId: "default", TurnId: "t1", UpdatedUnixMs: 2500}
	seqRm, err := store.AppendPlanEventTx(ctx, sid, nil, rmPlan, true)
	if err != nil || seqRm <= seq3 || rmPlan.Revision != seqRm {
		t.Fatalf("remove main plan: seq=%d rev=%d err=%v", seqRm, rmPlan.Revision, err)
	}
	afterRm, err := store.ListSessionPlans(ctx, sid)
	if err != nil || len(afterRm) != 2 {
		t.Fatalf("expected 2 remaining plans after remove, got %d err=%v", len(afterRm), err)
	}

	// 验证 DeleteSession 级联清理 session_plans。
	if err := store.DeleteSession(ctx, sid); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	var cnt int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM session_plans WHERE session_id = ?`, sid).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("expected cascade delete on session_plans, count=%d err=%v", cnt, err)
	}
}

func TestPlanRepoInterleavedRollbackAndRedoRebuild(t *testing.T) {
	t.Parallel()
	store, _ := openTestStore(t)
	ctx := context.Background()

	const sid = "sess-plan-rb"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sid,
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	commitUserTurn := func(turnID, msgID string) {
		t.Helper()
		if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID: sid,
			TurnID:    turnID,
			Message: &contracts.StoredMessage{
				MessageID: msgID,
				TurnID:    turnID,
				Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
				Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: turnID}}}},
			},
		}); err != nil {
			t.Fatalf("CommitTurnTx %s: %v", turnID, err)
		}
	}

	// Turn 1: 创建主计划 A 与子代理计划 S1。
	commitUserTurn("t1", "u1")
	if _, err := store.AppendPlanEventTx(ctx, sid, nil, &corev1.SessionPlanSnapshot{
		PlanId: "default", Kind: corev1.PlanKind_PLAN_KIND_CHECKLIST, Title: "Plan A", TurnId: "t1", UpdatedUnixMs: 100,
	}, false); err != nil {
		t.Fatalf("append Plan A: %v", err)
	}
	if _, err := store.AppendPlanEventTx(ctx, sid, nil, &corev1.SessionPlanSnapshot{
		PlanId: "default", SubagentId: "sub-1", Kind: corev1.PlanKind_PLAN_KIND_CHECKLIST, Title: "Sub S1", TurnId: "t1", UpdatedUnixMs: 110,
	}, false); err != nil {
		t.Fatalf("append Sub S1: %v", err)
	}

	// Turn 2: 覆写主计划为 Plan B 并新增 plan-2。
	commitUserTurn("t2", "u2")
	seqB, err := store.AppendPlanEventTx(ctx, sid, nil, &corev1.SessionPlanSnapshot{
		PlanId: "default", Kind: corev1.PlanKind_PLAN_KIND_CHECKLIST, Title: "Plan B", TurnId: "t2", UpdatedUnixMs: 200,
	}, false)
	if err != nil {
		t.Fatalf("append Plan B: %v", err)
	}
	if _, err := store.AppendPlanEventTx(ctx, sid, nil, &corev1.SessionPlanSnapshot{
		PlanId: "plan-2", Kind: corev1.PlanKind_PLAN_KIND_MARKDOWN, Title: "Doc B", TurnId: "t2", UpdatedUnixMs: 210,
	}, false); err != nil {
		t.Fatalf("append plan-2: %v", err)
	}

	// FILES_ONLY 回退不得修改 session_plans。
	if _, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:    sid,
		FilesOnly:    true,
		NewUndoCount: 2,
		NewRedoCount: 1,
		Event: &contracts.StoredEvent{
			EventType: "session_rolled_back",
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_SessionRolledBack{
					SessionRolledBack: &corev1.SessionRolledBackEvent{Mode: corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CommitRollbackTx files_only: %v", err)
	}
	plansAfterFilesOnly, _ := store.ListSessionPlans(ctx, sid)
	if len(plansAfterFilesOnly) != 3 {
		t.Fatalf("FILES_ONLY rollback must keep all 3 plans, got %d", len(plansAfterFilesOnly))
	}

	// 1. 回退 Turn 2：Plan B 与 plan-2 消失，恢复 Plan A + S1，且 revision 单调提升至 rb1Seq。
	rb1Seq, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:         sid,
		RolledBackTurnIDs: []string{"t2"},
		NewUndoCount:      1,
		NewRedoCount:      1,
		Event: &contracts.StoredEvent{
			EventType: "session_rolled_back",
			TurnID:    "t2",
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_SessionRolledBack{
					SessionRolledBack: &corev1.SessionRolledBackEvent{Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitRollbackTx t2: %v", err)
	}
	plansRB1, err := store.ListSessionPlans(ctx, sid)
	if err != nil || len(plansRB1) != 2 {
		t.Fatalf("after rollback t2 want 2 plans, got %d err=%v", len(plansRB1), err)
	}
	if plansRB1[0].GetTitle() != "Sub S1" || plansRB1[1].GetTitle() != "Plan A" {
		t.Fatalf("unexpected plans after rollback t2: %+v", plansRB1)
	}
	if plansRB1[1].GetRevision() != rb1Seq || rb1Seq <= seqB {
		t.Fatalf("expected monotonic rebuilt revision == %d (> %d), got %d", rb1Seq, seqB, plansRB1[1].GetRevision())
	}

	// 2. 交错新分支 Turn 3（Plan C）后再回退 Turn 3：绝不复活已废止分支 Turn 2 的 Plan B！
	commitUserTurn("t3", "u3")
	if _, err := store.AppendPlanEventTx(ctx, sid, nil, &corev1.SessionPlanSnapshot{
		PlanId: "default", Kind: corev1.PlanKind_PLAN_KIND_CHECKLIST, Title: "Plan C", TurnId: "t3", UpdatedUnixMs: 300,
	}, false); err != nil {
		t.Fatalf("append Plan C: %v", err)
	}
	rb2Seq, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:         sid,
		RolledBackTurnIDs: []string{"t3"},
		NewUndoCount:      1,
		NewRedoCount:      1,
		Event: &contracts.StoredEvent{
			EventType: "session_rolled_back",
			TurnID:    "t3",
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_SessionRolledBack{
					SessionRolledBack: &corev1.SessionRolledBackEvent{Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitRollbackTx t3: %v", err)
	}
	plansRB2, err := store.ListSessionPlans(ctx, sid)
	if err != nil || len(plansRB2) != 2 || plansRB2[1].GetTitle() != "Plan A" || plansRB2[1].GetRevision() != rb2Seq {
		t.Fatalf("interleaved rollback revived superseded branch or wrong rev: %+v (rb2Seq=%d)", plansRB2, rb2Seq)
	}

	// 3. Redo 恢复 Turn 3：精确回到 Plan C 且 revision 再次单调推进。
	redoSeq, err := store.CommitRedoTx(ctx, contracts.CommitRedoParams{
		SessionID:        sid,
		RollbackEventSeq: rb2Seq,
		RestoredTurnIDs:  []string{"t3"},
		NewUndoCount:     2,
		NewRedoCount:     0,
		Event: &contracts.StoredEvent{
			EventType: "session_redone",
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_SessionRedone{
					SessionRedone: &corev1.SessionRedoneEvent{Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitRedoTx t3: %v", err)
	}
	plansRedo, err := store.ListSessionPlans(ctx, sid)
	if err != nil || len(plansRedo) != 2 || plansRedo[0].GetTitle() != "Plan C" || plansRedo[0].GetRevision() != redoSeq || redoSeq <= rb2Seq {
		t.Fatalf("unexpected plans after redo t3: %+v (redoSeq=%d, rb2Seq=%d)", plansRedo, redoSeq, rb2Seq)
	}
}
