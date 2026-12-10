package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	bamboosqlite "github.com/bamboo-services/bamboo-base-go/plugins/database/adapter/sqlite/v2"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestSQLiteMigrationV3ToV4SubSessionLineageUpgrade(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_v3.sqlite3")
	ctx := context.Background()

	// 先手动以 v1 + v2 + v3 建库并写入存量会话与待审批，模拟 design/0016（Schema v3）线上库。
	adapter := bamboosqlite.New(dbPath)
	dialector, adpErr := adapter.Open()
	if adpErr != nil {
		t.Fatalf("open sqlite adapter: %v", adpErr)
	}
	gormDB, err := gorm.Open(dialector, &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("gorm open: %v", err)
	}
	rawDB, err := gormDB.DB()
	if err != nil {
		t.Fatalf("sql.DB: %v", err)
	}

	if _, err := rawDB.ExecContext(ctx, `
CREATE TABLE schema_migrations (
	version         INTEGER PRIMARY KEY,
	name            TEXT NOT NULL,
	applied_unix_ms INTEGER NOT NULL
);`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	for _, m := range schemaMigrations {
		if m.version >= 4 {
			continue
		}
		if _, err := rawDB.ExecContext(ctx, m.sql); err != nil {
			t.Fatalf("apply legacy migration v%d: %v", m.version, err)
		}
		if _, err := rawDB.ExecContext(ctx, `INSERT INTO schema_migrations(version, name, applied_unix_ms) VALUES (?, ?, ?)`, m.version, m.name, 1000); err != nil {
			t.Fatalf("record legacy migration v%d: %v", m.version, err)
		}
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO sessions (
	session_id, project_id, title, workspace_root, effective_cwd, created_unix_ms, updated_unix_ms
) VALUES ('v3-top-1', 'proj-v3', 'Top v3 Chat', '/tmp/v3', '/tmp/v3', 1000, 1000)`); err != nil {
		t.Fatalf("insert v3 session: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO approvals (
	approval_id, session_id, turn_id, tool_call_id, tool_name, input_json, reason, created_unix_ms
) VALUES ('v3-apr-1', 'v3-top-1', 'turn-1', 'tc-1', 'request_project_mount', '{}', 'mount repo', 1000)`); err != nil {
		t.Fatalf("insert v3 approval: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close v3 db: %v", err)
	}

	// 使用新版 Open() 自动迁移至 v4。
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade v3->v4) failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	var version int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&version); err != nil {
		t.Fatalf("query schema version: %v", err)
	}
	if version < 4 {
		t.Fatalf("schema version = %d, want >= 4", version)
	}

	// 验证存量会话全部默认获得顶层属性。
	gotSess, err := store.GetSession(ctx, "v3-top-1")
	if err != nil {
		t.Fatalf("GetSession(v3-top-1) failed: %v", err)
	}
	if gotSess.ParentSessionID != "" || gotSess.SubSessionDepth != 0 || gotSess.SubSessionState != "" || gotSess.SpawnPurpose != "" {
		t.Fatalf("unexpected upgraded v3 session lineage fields: %+v", gotSess)
	}

	// 验证存量待审批获得默认值。
	pending, err := store.ListPendingApprovals(ctx, "v3-top-1")
	if err != nil || len(pending) != 1 {
		t.Fatalf("ListPendingApprovals = (%+v, %v), want 1", pending, err)
	}
	if pending[0].OriginSessionID != "" || len(pending[0].SyncProjectIDs) != 0 || pending[0].ExpandsParentScope {
		t.Fatalf("unexpected upgraded v3 approval fields: %+v", pending[0])
	}
}

func TestSubSessionFilteringLifecycleAndParentApprovalResolution(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// 创建两个顶层会话与两个子会话。
	sessions := []*contracts.SessionRecord{
		{
			SessionID:     "top-1",
			ProjectID:     "proj-top-1",
			Title:         "Top 1",
			WorkspaceRoot: "/tmp/ws-1",
			EffectiveCWD:  "/tmp/ws-1",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			CreatedUnixMs: now,
			UpdatedUnixMs: now + 10,
		},
		{
			SessionID:       "sub-1a",
			ProjectID:       "proj-sub-1a",
			ParentSessionID: "top-1",
			SubSessionDepth: contracts.MaxSubSessionDepth,
			SubSessionState: contracts.SubSessionStateRunning,
			SpawnPurpose:    "audit storage",
			Title:           "Sub 1A",
			WorkspaceRoot:   "",
			EffectiveCWD:    "/tmp/p/sub-1a",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			CreatedUnixMs:   now + 20,
			UpdatedUnixMs:   now + 20,
		},
		{
			SessionID:       "sub-1b",
			ProjectID:       "proj-sub-1b",
			ParentSessionID: "top-1",
			SubSessionDepth: contracts.MaxSubSessionDepth,
			SubSessionState: contracts.SubSessionStateCompleted,
			SpawnPurpose:    "write tests",
			Title:           "Sub 1B",
			WorkspaceRoot:   "",
			EffectiveCWD:    "/tmp/p/sub-1b",
			HarnessKind:     corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			CreatedUnixMs:   now + 30,
			UpdatedUnixMs:   now + 30,
		},
		{
			SessionID:     "top-2",
			ProjectID:     "proj-top-2",
			Title:         "Top 2",
			WorkspaceRoot: "/tmp/ws-2",
			EffectiveCWD:  "/tmp/ws-2",
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			CreatedUnixMs: now + 40,
			UpdatedUnixMs: now + 40,
		},
	}
	for _, rec := range sessions {
		if err := store.CreateSession(ctx, rec); err != nil {
			t.Fatalf("CreateSession(%s): %v", rec.SessionID, err)
		}
	}

	// 1. 默认 ListSessions / IncludeSubsessions=false 仅返回顶层会话。
	topList, total, err := store.ListSessions(ctx, "", 20, 0)
	if err != nil || total != 2 || len(topList) != 2 {
		t.Fatalf("ListSessions default = (%d, %d, %v), want 2 top sessions", len(topList), total, err)
	}
	for _, s := range topList {
		if s.SubSessionDepth != 0 || s.ParentSessionID != "" {
			t.Fatalf("default ListSessions leaked subsession: %+v", s)
		}
	}

	// 2. IncludeSubsessions=true 返回全部 4 条。
	allList, allTotal, err := store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
		IncludeSubsessions: true,
		Limit:              20,
	})
	if err != nil || allTotal != 4 || len(allList) != 4 {
		t.Fatalf("ListSessionsFiltered(include_subsessions=true) = (%d, %d, %v), want 4", len(allList), allTotal, err)
	}

	// 3. 按 ParentSessionID 过滤精确返回 top-1 的 2 个子会话。
	subList, subTotal, err := store.ListSessionsFiltered(ctx, contracts.ListSessionsFilter{
		ParentSessionID: "top-1",
		Limit:           20,
	})
	if err != nil || subTotal != 2 || len(subList) != 2 {
		t.Fatalf("ListSessionsFiltered(parent=top-1) = (%d, %d, %v), want 2", len(subList), subTotal, err)
	}

	// 4. ListChildSessions、CountActiveChildSessions 与 UpdateSessionSubSessionState。
	children, err := store.ListChildSessions(ctx, "top-1")
	if err != nil || len(children) != 2 || children[0].SessionID != "sub-1b" {
		t.Fatalf("ListChildSessions(top-1) = (%+v, %v), want [sub-1b, sub-1a]", children, err)
	}
	activeCount, err := store.CountActiveChildSessions(ctx, "top-1")
	if err != nil || activeCount != 1 {
		t.Fatalf("CountActiveChildSessions = (%d, %v), want 1", activeCount, err)
	}
	if err := store.UpdateSessionSubSessionState(ctx, "sub-1a", contracts.SubSessionStateWaitingApproval); err != nil {
		t.Fatalf("UpdateSessionSubSessionState: %v", err)
	}
	gotSub1a, err := store.GetSession(ctx, "sub-1a")
	if err != nil || gotSub1a.SubSessionState != contracts.SubSessionStateWaitingApproval || gotSub1a.SpawnPurpose != "audit storage" {
		t.Fatalf("GetSession(sub-1a) = (%+v, %v)", gotSub1a, err)
	}
	activeCount, err = store.CountActiveChildSessions(ctx, "top-1")
	if err != nil || activeCount != 1 {
		t.Fatalf("CountActiveChildSessions(waiting_approval) = (%d, %v), want 1", activeCount, err)
	}
	if err := store.UpdateSessionSubSessionState(ctx, "sub-1a", contracts.SubSessionStateFailed); err != nil {
		t.Fatalf("UpdateSessionSubSessionState(failed): %v", err)
	}
	activeCount, err = store.CountActiveChildSessions(ctx, "top-1")
	if err != nil || activeCount != 0 {
		t.Fatalf("CountActiveChildSessions(failed) = (%d, %v), want 0", activeCount, err)
	}

	// 5. Approval 新字段读写与父会话代裁决隔离保护。
	apr := &contracts.ApprovalRecord{
		ApprovalID:         "apr-sub-expand",
		SessionID:          "sub-1a",
		OriginSessionID:    "sub-1a",
		SyncProjectIDs:     []string{"proj-top-1", "proj-sub-1a"},
		ExpandsParentScope: true,
		TurnID:             "turn-sub-1",
		ToolCallID:         "tc-sub-1",
		ToolName:           "request_project_mount",
		InputJSON:          `{"action":"attach","repo_id":"repo-c"}`,
		Reason:             "child requests out-of-scope repo C",
		Status:             "pending",
		CreatedUnixMs:      now + 50,
	}
	if err := store.RecordApproval(ctx, apr); err != nil {
		t.Fatalf("RecordApproval: %v", err)
	}
	gotPending, err := store.ListPendingApprovals(ctx, "sub-1a")
	if err != nil || len(gotPending) != 1 {
		t.Fatalf("ListPendingApprovals(sub-1a) = (%+v, %v), want 1", gotPending, err)
	}
	if gotPending[0].OriginSessionID != "sub-1a" || !gotPending[0].ExpandsParentScope ||
		len(gotPending[0].SyncProjectIDs) != 2 || gotPending[0].SyncProjectIDs[0] != "proj-top-1" {
		t.Fatalf("approval v4 fields mismatch: %+v", gotPending[0])
	}

	// 纯空白 actingSessionID 必须直接返回 ErrInvalidArgument，绝不降级为无归属条件更新。
	for _, blank := range []string{"", "   ", "\t\n"} {
		if _, _, err := store.ResolveApprovalForSessionOrParent(ctx, blank, "apr-sub-expand", contracts.ApprovalDecision{
			Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		}, "client-blank", now+55); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("ResolveApprovalForSessionOrParent(%q) err = %v, want ErrInvalidArgument", blank, err)
		}
	}
	stillPending, err := store.ListPendingApprovals(ctx, "sub-1a")
	if err != nil || len(stillPending) != 1 {
		t.Fatalf("approval must remain pending after blank caller rejection, got (%+v, %v)", stillPending, err)
	}

	// 非直属父会话 top-2 尝试代裁决必须被拒绝且不修改数据库行。
	_, _, err = store.ResolveApprovalForSessionOrParent(ctx, "top-2", "apr-sub-expand", contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}, "client-attacker", now+60)
	if !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound when unrelated top-2 resolves sub-1a approval, got %v", err)
	}

	// 直属父会话 top-1 代裁决必须原子成功。
	resolved, already, err := store.ResolveApprovalForSessionOrParent(ctx, "top-1", "apr-sub-expand", contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}, "client-parent", now+70)
	if err != nil || already || resolved == nil || resolved.Status != "resolved" || !resolved.ExpandsParentScope {
		t.Fatalf("ResolveApprovalForSessionOrParent(top-1) = (%+v, %v, %v)", resolved, already, err)
	}
}

func TestSQLiteMigrationV4ToV5ConfigOptionsAndThoughtTokens(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_v4.sqlite3")
	ctx := context.Background()

	adapter := bamboosqlite.New(dbPath)
	dialector, adpErr := adapter.Open()
	if adpErr != nil {
		t.Fatalf("open sqlite adapter: %v", adpErr)
	}
	gormDB, err := gorm.Open(dialector, &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("gorm open: %v", err)
	}
	rawDB, err := gormDB.DB()
	if err != nil {
		t.Fatalf("sql.DB: %v", err)
	}

	if _, err := rawDB.ExecContext(ctx, `
CREATE TABLE schema_migrations (
	version         INTEGER PRIMARY KEY,
	name            TEXT NOT NULL,
	applied_unix_ms INTEGER NOT NULL
);`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	for _, m := range schemaMigrations {
		if m.version >= 5 {
			continue
		}
		if _, err := rawDB.ExecContext(ctx, m.sql); err != nil {
			t.Fatalf("apply legacy migration v%d: %v", m.version, err)
		}
		if _, err := rawDB.ExecContext(ctx, `INSERT INTO schema_migrations(version, name, applied_unix_ms) VALUES (?, ?, ?)`, m.version, m.name, 1000); err != nil {
			t.Fatalf("record legacy migration v%d: %v", m.version, err)
		}
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO sessions (
	session_id, project_id, title, workspace_root, effective_cwd, created_unix_ms, updated_unix_ms
) VALUES ('v4-sess-1', 'proj-v4', 'Top v4 Chat', '/tmp/v4', '/tmp/v4', 1000, 1000)`); err != nil {
		t.Fatalf("insert v4 session: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close v4 db: %v", err)
	}

	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade v4->v5) failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	var version int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&version); err != nil {
		t.Fatalf("query schema version: %v", err)
	}
	if version < 5 {
		t.Fatalf("schema version = %d, want >= 5", version)
	}
	var hasV5 int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = 5`).Scan(&hasV5); err != nil || hasV5 != 1 {
		t.Fatalf("expected migration v5 to be recorded, count=%d err=%v", hasV5, err)
	}

	gotSess, err := store.GetSession(ctx, "v4-sess-1")
	if err != nil {
		t.Fatalf("GetSession(v4-sess-1) failed: %v", err)
	}
	if gotSess.Usage.ThoughtTokens != 0 || len(gotSess.ConfigOptions) != 0 {
		t.Fatalf("unexpected upgraded v4 defaults: usage=%+v configOpts=%+v", gotSess.Usage, gotSess.ConfigOptions)
	}
}
