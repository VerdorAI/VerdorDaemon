package storage

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestV28WorkspaceCanvasMetadataAndMigrationIdempotency(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v28_upgrade.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open fresh db failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. 构造模拟 v27 老库状态：workspace_presets 不含 description/pinned，sessions 不含 workspace_id，且 schema_migrations 无 v28。
	exec := func(q string) {
		t.Helper()
		if _, execErr := store.sqlDB.ExecContext(ctx, q); execErr != nil {
			t.Fatalf("exec %q failed: %v", q, execErr)
		}
	}
	exec(`
DROP INDEX IF EXISTS idx_sessions_workspace_id;
CREATE TABLE workspace_presets_v27 (
	workspace_id TEXT PRIMARY KEY,
	name TEXT NOT NULL,
	name_key TEXT NOT NULL UNIQUE,
	revision INTEGER NOT NULL,
	created_unix_ms INTEGER NOT NULL,
	updated_unix_ms INTEGER NOT NULL
);
INSERT INTO workspace_presets_v27(workspace_id,name,name_key,revision,created_unix_ms,updated_unix_ms)
VALUES ('ws_legacy', 'Legacy', 'legacy', 1, 10, 10);
DROP TABLE workspace_preset_members;
DROP TABLE workspace_presets;
ALTER TABLE workspace_presets_v27 RENAME TO workspace_presets;
CREATE TABLE workspace_preset_members (
	workspace_id TEXT NOT NULL REFERENCES workspace_presets(workspace_id) ON DELETE CASCADE,
	repo_id TEXT NOT NULL,
	sort_order INTEGER NOT NULL,
	PRIMARY KEY (workspace_id, repo_id),
	UNIQUE (workspace_id, sort_order)
);
CREATE INDEX idx_workspace_preset_members_repo_id ON workspace_preset_members(repo_id);
ALTER TABLE sessions DROP COLUMN workspace_id;
DELETE FROM schema_migrations WHERE version = 28;
`)

	// 2. 重启触发 v28 升级，并重复运行 runMigrations 验证幂等性。
	if err := store.Close(); err != nil {
		t.Fatalf("close before upgrade failed: %v", err)
	}
	store, err = Open(dbPath)
	if err != nil {
		t.Fatalf("Open upgrade db failed: %v", err)
	}
	if err := runMigrations(ctx, store.sqlDB); err != nil {
		t.Fatalf("re-run runMigrations failed: %v", err)
	}

	// 验证 v28 迁移记录与索引存在。
	var v28Count int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = 28 AND name = 'workspace_canvas_metadata_and_session_link'`).Scan(&v28Count); err != nil || v28Count != 1 {
		t.Fatalf("v28 migration record missing: count=%d err=%v", v28Count, err)
	}
	var idxCount int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_sessions_workspace_id'`).Scan(&idxCount); err != nil || idxCount != 1 {
		t.Fatalf("idx_sessions_workspace_id missing: count=%d err=%v", idxCount, err)
	}

	// 验证存量老工作区（无成员）通过 LEFT JOIN 正常读出且默认 description=""、pinned=false。
	legacy, err := store.GetWorkspacePreset(ctx, "ws_legacy")
	if err != nil {
		t.Fatalf("GetWorkspacePreset legacy failed: %v", err)
	}
	if legacy.Description != "" || legacy.Pinned || len(legacy.RepoIDs) != 0 {
		t.Fatalf("unexpected legacy preset after upgrade: %+v", legacy)
	}

	// 3. 验证空成员草稿、description、pinned 读写、清空最后一个成员及版本冲突。
	if err := store.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{
		RepoID: "repo_1", DisplayName: "Repo1", OriginRootPath: "/repo1", NormalizedPathKey: "/repo1",
	}); err != nil {
		t.Fatalf("CreateRegisteredRepo failed: %v", err)
	}
	draft, err := store.SaveWorkspacePreset(ctx, contracts.WorkspacePresetRecord{
		WorkspaceID:   "ws_draft",
		Name:          "Alpha Draft",
		Description:   "跨仓联调画布",
		Pinned:        true,
		RepoIDs:       nil,
		UpdatedUnixMs: 1000,
	}, 0)
	if err != nil {
		t.Fatalf("SaveWorkspacePreset draft failed: %v", err)
	}
	if draft.Revision != 1 || draft.Description != "跨仓联调画布" || !draft.Pinned || len(draft.RepoIDs) != 0 {
		t.Fatalf("unexpected draft: %+v", draft)
	}
	gotDraft, err := store.GetWorkspacePreset(ctx, "ws_draft")
	if err != nil || !reflect.DeepEqual(gotDraft, draft) {
		t.Fatalf("GetWorkspacePreset draft mismatch: got=%+v want=%+v err=%v", gotDraft, draft, err)
	}

	// 加入成员后再清空回 0 成员，同时测试过期版本冲突。
	withRepo, err := store.SaveWorkspacePreset(ctx, contracts.WorkspacePresetRecord{
		WorkspaceID:   "ws_draft",
		Name:          "Alpha Draft",
		Description:   "包含项目",
		Pinned:        false,
		RepoIDs:       []string{"repo_1"},
		UpdatedUnixMs: 2000,
	}, 1)
	if err != nil || withRepo.Revision != 2 || len(withRepo.RepoIDs) != 1 || withRepo.Pinned {
		t.Fatalf("add member failed: %+v %v", withRepo, err)
	}
	if _, err := store.SaveWorkspacePreset(ctx, contracts.WorkspacePresetRecord{
		WorkspaceID: "ws_draft", Name: "Stale", Description: "conflict", Pinned: true, UpdatedUnixMs: 2500,
	}, 1); !errors.Is(err, contracts.ErrWorkspacePresetConflict) {
		t.Fatalf("expected ErrWorkspacePresetConflict, got %v", err)
	}
	emptied, err := store.SaveWorkspacePreset(ctx, contracts.WorkspacePresetRecord{
		WorkspaceID:   "ws_draft",
		Name:          "Alpha Draft",
		Description:   "回到草稿",
		Pinned:        true,
		RepoIDs:       []string{},
		UpdatedUnixMs: 3000,
	}, 2)
	if err != nil || emptied.Revision != 3 || len(emptied.RepoIDs) != 0 || emptied.Description != "回到草稿" || !emptied.Pinned {
		t.Fatalf("empty member failed: %+v %v", emptied, err)
	}

	// 4. 验证 sessions.workspace_id 持久化、查询及删除工作区后会话完好保留（绝不级联删除）。
	sess := &contracts.SessionRecord{
		SessionID:     "sess_ws_1",
		Title:         "工作区对话",
		WorkspaceID:   "  ws_draft  ",
		WorkspaceRoot: "/repo1",
		EffectiveCWD:  "/repo1",
		CreatedUnixMs: 4000,
		UpdatedUnixMs: 4000,
	}
	if err := store.CreateSession(ctx, sess); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	gotSess, err := store.GetSession(ctx, "sess_ws_1")
	if err != nil || gotSess.WorkspaceID != "ws_draft" {
		t.Fatalf("GetSession workspace_id mismatch: got=%+v err=%v", gotSess, err)
	}
	if summary := gotSess.ToSummary(); summary.GetWorkspaceId() != "ws_draft" {
		t.Fatalf("ToSummary workspace_id mismatch: got %q", summary.GetWorkspaceId())
	}

	// 删除关联的工作区后，会话应毫发无损地保留。
	deleted, err := store.DeleteWorkspacePreset(ctx, "ws_draft", 3)
	if err != nil || !deleted {
		t.Fatalf("DeleteWorkspacePreset failed: deleted=%v err=%v", deleted, err)
	}
	surviving, err := store.GetSession(ctx, "sess_ws_1")
	if err != nil || surviving.WorkspaceID != "ws_draft" {
		t.Fatalf("session lost or corrupted after workspace delete: got=%+v err=%v", surviving, err)
	}
	listed, total, err := store.ListSessions(ctx, "", 10, 0)
	if err != nil || total != 1 || len(listed) != 1 || listed[0].WorkspaceID != "ws_draft" {
		t.Fatalf("ListSessions after workspace delete: listed=%+v total=%d err=%v", listed, total, err)
	}
}
