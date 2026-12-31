package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	bamboosqlite "github.com/bamboo-services/bamboo-base-go/plugins/database/adapter/sqlite/v2"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestSQLiteMigrationV1ToV2ToV3LosslessUpgrade(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_v2.sqlite3")
	ctx := context.Background()

	// 先手动以 v1 + v2 建库并写入存量单仓会话，模拟线上老版本 database.sqlite3。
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
		if m.version >= 3 {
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
	session_id, title, workspace_root, effective_cwd, created_unix_ms, updated_unix_ms
) VALUES ('legacy-sess-1', 'Legacy Chat', '/tmp/legacy-repo', '/tmp/legacy-repo', 1000, 1000)`); err != nil {
		t.Fatalf("insert legacy session: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	// 以新版 Open() 打开库，自动平滑迁移至最新版本（当前已包含 v4 subsession_lineage）。
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade v2->latest) failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	var version int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&version); err != nil {
		t.Fatalf("query schema version: %v", err)
	}
	if version < 3 {
		t.Fatalf("schema version = %d, want >= 3", version)
	}

	// 验证存量会话自动获得 project_id == "" 且原有字段完好无损。
	gotSess, err := store.GetSession(ctx, "legacy-sess-1")
	if err != nil {
		t.Fatalf("GetSession(legacy-sess-1) failed: %v", err)
	}
	if gotSess.ProjectID != "" || gotSess.WorkspaceRoot != "/tmp/legacy-repo" || gotSess.Title != "Legacy Chat" {
		t.Fatalf("unexpected upgraded legacy session: %+v", gotSess)
	}
}

func TestRegisteredRepoConditionalWrites(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := t.Context()
	rec := &contracts.RegisteredRepoRecord{RepoID: "id", DisplayName: "Name", OriginRootPath: "/repo", NormalizedPathKey: "/repo"}
	if err := store.CreateRegisteredRepo(ctx, rec); err != nil || rec.Revision != 1 {
		t.Fatalf("create: %+v %v", rec, err)
	}
	stale := *rec
	rec.Description = "Manual"
	if err := store.UpdateRegisteredRepo(ctx, rec); err != nil || rec.Revision != 2 {
		t.Fatalf("edit: %+v %v", rec, err)
	}
	if err := store.UpdateRegisteredRepo(ctx, &stale); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("stale update: %v", err)
	}
	if ok, err := store.FillRepoDescription(ctx, rec.RepoID, rec.Revision, "Generated", 200); err != nil || ok {
		t.Fatalf("nonempty description: %v %v", ok, err)
	}
	rec.Description = ""
	if err := store.UpdateRegisteredRepo(ctx, rec); err != nil || rec.Revision != 3 {
		t.Fatalf("clear: %+v %v", rec, err)
	}
	if ok, err := store.FillRepoDescription(ctx, rec.RepoID, stale.Revision, "Late", 300); err != nil || ok {
		t.Fatalf("stale generation: %v %v", ok, err)
	}
	got, err := store.GetRegisteredRepoByNormalizedKey(ctx, rec.NormalizedPathKey)
	if err != nil || got.Revision != 3 || got.Description != "" {
		t.Fatalf("unexpected write: %+v %v", got, err)
	}
}

func TestProjectRepoCRUDCascadeAliasUniquenessAndTimeWindow(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := context.Background()

	// 1. 项目库登记与 normalized_path_key 唯一约束。
	repoA := &contracts.RegisteredRepoRecord{
		RepoID:            "repo-a",
		DisplayName:       "VerdorDaemon",
		OriginRootPath:    "/Users/dev/VerdorDaemon",
		NormalizedPathKey: "/users/dev/verdordaemon",
		Description:       "Go kernel daemon",
		Tags:              []string{"go", "grpc"},
		CreatedUnixMs:     100,
		UpdatedUnixMs:     100,
	}
	if err := store.CreateRegisteredRepo(ctx, repoA); err != nil {
		t.Fatalf("CreateRegisteredRepo failed: %v", err)
	}
	if err := store.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{
		RepoID:            "repo-a-dup",
		DisplayName:       "Dup",
		OriginRootPath:    "/Users/dev/VerdorDaemon",
		NormalizedPathKey: "/users/dev/verdordaemon",
	}); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on duplicate normalized_path_key, got %v", err)
	}

	queried, err := store.ListRegisteredRepos(ctx, "kernel")
	if err != nil || len(queried) != 1 || len(queried[0].Tags) != 2 {
		t.Fatalf("ListRegisteredRepos(kernel) = (%+v, %v), want 1 with 2 tags", queried, err)
	}

	// 2. 创建虚拟项目与 0 挂载直聊会话。
	proj := &contracts.ProjectRecord{
		ProjectID:     "proj-1",
		ProjectHash:   "a1b2c3d4e5f60708",
		DisplayName:   "Multi Repo Workspace",
		LayoutMode:    contracts.ProjectLayoutEmpty,
		ProjectionDir: "/home/u/.verdor/daemon/p/a1b2c3d4e5f60708",
		CreatedUnixMs: 200,
		UpdatedUnixMs: 200,
	}
	if err := store.CreateProject(ctx, proj); err != nil {
		t.Fatalf("CreateProject failed: %v", err)
	}
	emptySess := &contracts.SessionRecord{
		SessionID:     "sess-empty-1",
		ProjectID:     "proj-1",
		Title:         "0-mount chat",
		WorkspaceRoot: "",
		EffectiveCWD:  proj.ProjectionDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: 250,
		UpdatedUnixMs: 250,
	}
	if err := store.CreateSession(ctx, emptySess); err != nil {
		t.Fatalf("CreateSession(0-mount) failed: %v", err)
	}
	byProj, totalByProj, err := store.ListSessionsByProject(ctx, "proj-1", 10, 0)
	if err != nil || totalByProj != 1 || len(byProj) != 1 || byProj[0].ProjectID != "proj-1" {
		t.Fatalf("ListSessionsByProject = (%+v, %d, %v), want 1", byProj, totalByProj, err)
	}

	// 3. 挂载仓库与 idx_project_mounts_active_alias 唯一约束。
	mount1 := &contracts.ProjectMountRecord{
		MountID:          "mnt-1",
		ProjectID:        "proj-1",
		RepoID:           "repo-a",
		MountAlias:       "VerdorDaemon",
		OriginRootPath:   "/Users/dev/VerdorDaemon",
		ActiveTargetPath: "/Users/dev/VerdorDaemon",
		GitCommonDir:     "/Users/dev/VerdorDaemon/.git",
		IsWorktree:       false,
		SortOrder:        0,
		Status:           contracts.MountStatusActive,
		AttachedUnixMs:   1000,
	}
	rev1 := &contracts.ProjectMountRevisionRecord{
		RevisionID:          "rev-1",
		ProjectID:           "proj-1",
		MountID:             "mnt-1",
		MountAlias:          "VerdorDaemon",
		TargetPath:          "/Users/dev/VerdorDaemon",
		Action:              contracts.MountRevisionActionAttach,
		EffectiveFromUnixMs: 1000,
	}
	if err := store.CreateProjectMount(ctx, mount1, rev1); err != nil {
		t.Fatalf("CreateProjectMount failed: %v", err)
	}
	// 同项目活跃挂载别名冲突必须拒绝。
	if err := store.CreateProjectMount(ctx, &contracts.ProjectMountRecord{
		MountID:          "mnt-dup",
		ProjectID:        "proj-1",
		RepoID:           "repo-a",
		MountAlias:       "VerdorDaemon",
		OriginRootPath:   "/Users/dev/VerdorDaemon",
		ActiveTargetPath: "/Users/dev/VerdorDaemon",
		Status:           contracts.MountStatusActive,
		AttachedUnixMs:   1100,
	}, nil); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on duplicate active mount_alias, got %v", err)
	}

	// 4. 热切 Worktree 更新目标路径并关闭旧时间窗。
	rev2 := &contracts.ProjectMountRevisionRecord{
		RevisionID:          "rev-2",
		ProjectID:           "proj-1",
		MountID:             "mnt-1",
		MountAlias:          "VerdorDaemon",
		TargetPath:          "/Users/dev/VerdorDaemon-wt-feat",
		WorktreeBranch:      "feat/virtual-ws",
		Action:              contracts.MountRevisionActionSwitchWorktree,
		EffectiveFromUnixMs: 2000,
	}
	if err := store.UpdateProjectMountTarget(
		ctx,
		"mnt-1",
		"/Users/dev/VerdorDaemon-wt-feat",
		"feat/virtual-ws",
		"/Users/dev/VerdorDaemon/.git",
		true,
		contracts.MountStatusActive,
		2000,
		2000,
		rev2,
	); err != nil {
		t.Fatalf("UpdateProjectMountTarget failed: %v", err)
	}

	// 验证历史时间窗查询：1500ms 命中主仓，2500ms 命中 Worktree。
	at1500, err := store.FindProjectMountRevisionAt(ctx, "proj-1", "VerdorDaemon", 1500)
	if err != nil || at1500.TargetPath != "/Users/dev/VerdorDaemon" {
		t.Fatalf("FindProjectMountRevisionAt(1500) = (%+v, %v), want /Users/dev/VerdorDaemon", at1500, err)
	}
	at2500, err := store.FindProjectMountRevisionAt(ctx, "proj-1", "VerdorDaemon", 2500)
	if err != nil || at2500.TargetPath != "/Users/dev/VerdorDaemon-wt-feat" || at2500.WorktreeBranch != "feat/virtual-ws" {
		t.Fatalf("FindProjectMountRevisionAt(2500) = (%+v, %v), want worktree", at2500, err)
	}

	// 5. 移除项目库登记（UnregisterRepo）不得破坏既有 project_mounts 记录。
	if err := store.DeleteRegisteredRepo(ctx, "repo-a"); err != nil {
		t.Fatalf("DeleteRegisteredRepo failed: %v", err)
	}
	mountsAfterUnreg, err := store.ListProjectMounts(ctx, "proj-1", false)
	if err != nil || len(mountsAfterUnreg) != 1 || mountsAfterUnreg[0].RepoID != "repo-a" {
		t.Fatalf("historical project_mount corrupted after UnregisterRepo: %+v, err=%v", mountsAfterUnreg, err)
	}

	// 6. Detach 后允许在同一项目重新使用同一 mount_alias。
	rev3 := &contracts.ProjectMountRevisionRecord{
		RevisionID:          "rev-3",
		ProjectID:           "proj-1",
		MountID:             "mnt-1",
		MountAlias:          "VerdorDaemon",
		TargetPath:          "/Users/dev/VerdorDaemon-wt-feat",
		WorktreeBranch:      "feat/virtual-ws",
		Action:              contracts.MountRevisionActionDetach,
		EffectiveFromUnixMs: 3000,
		EffectiveToUnixMs:   3000,
	}
	if err := store.DetachProjectMount(ctx, "mnt-1", 3000, rev3); err != nil {
		t.Fatalf("DetachProjectMount failed: %v", err)
	}
	// 3500ms 已卸载不应匹配活跃时间窗，而 2500ms 仍可精确回放。
	if _, err := store.FindProjectMountRevisionAt(ctx, "proj-1", "VerdorDaemon", 3500); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after detach window, got %v", err)
	}
	reattach := &contracts.ProjectMountRecord{
		MountID:          "mnt-2",
		ProjectID:        "proj-1",
		RepoID:           "",
		MountAlias:       "VerdorDaemon",
		OriginRootPath:   "/Users/dev/VerdorDaemon",
		ActiveTargetPath: "/Users/dev/VerdorDaemon",
		Status:           contracts.MountStatusActive,
		AttachedUnixMs:   4000,
	}
	if err := store.CreateProjectMount(ctx, reattach, nil); err != nil {
		t.Fatalf("re-attach same mount_alias after detach failed: %v", err)
	}

	// 7. DeleteProject 触发 ON DELETE CASCADE 清理 mounts 与 revisions。
	if err := store.DeleteProject(ctx, "proj-1"); err != nil {
		t.Fatalf("DeleteProject failed: %v", err)
	}
	var mntCount, revCount int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM project_mounts WHERE project_id = 'proj-1'`).Scan(&mntCount); err != nil && !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("count mounts: %v", err)
	}
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM project_mount_revisions WHERE project_id = 'proj-1'`).Scan(&revCount); err != nil {
		t.Fatalf("count revisions: %v", err)
	}
	if mntCount != 0 || revCount != 0 {
		t.Fatalf("expected ON DELETE CASCADE to clean mounts (%d) and revisions (%d)", mntCount, revCount)
	}
}

func TestSQLiteMigrationV38ToV39AndTempClonePromoteTx(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "v38_upgrade.sqlite3")
	ctx := context.Background()

	// 1. 构造 v38 基线库并写入存量 project_mounts 记录。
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
		if m.version >= 39 {
			continue
		}
		tx, beginErr := rawDB.BeginTx(ctx, nil)
		if beginErr != nil {
			t.Fatalf("begin v%d: %v", m.version, beginErr)
		}
		if m.sql != "" {
			if _, execErr := tx.ExecContext(ctx, m.sql); execErr != nil {
				_ = tx.Rollback()
				t.Fatalf("sql v%d: %v", m.version, execErr)
			}
		}
		if m.apply != nil {
			if applyErr := m.apply(ctx, tx); applyErr != nil {
				_ = tx.Rollback()
				t.Fatalf("apply v%d: %v", m.version, applyErr)
			}
		}
		if _, recErr := tx.ExecContext(ctx, `INSERT INTO schema_migrations(version, name, applied_unix_ms) VALUES (?, ?, ?)`, m.version, m.name, 1000); recErr != nil {
			_ = tx.Rollback()
			t.Fatalf("record v%d: %v", m.version, recErr)
		}
		if commitErr := tx.Commit(); commitErr != nil {
			t.Fatalf("commit v%d: %v", m.version, commitErr)
		}
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO projects (project_id, project_hash, display_name, layout_mode, projection_dir, created_unix_ms, updated_unix_ms, archived_unix_ms)
VALUES ('proj-v38', '0123456789abcdef', 'Legacy Proj', 'single', '/tmp/p/0123456789abcdef', 1000, 1000, 0)`); err != nil {
		t.Fatalf("insert v38 project: %v", err)
	}
	if _, err := rawDB.ExecContext(ctx, `
INSERT INTO project_mounts (mount_id, project_id, repo_id, mount_alias, origin_root_path, active_target_path, active_worktree_branch, git_common_dir, is_worktree, sort_order, status, attached_unix_ms, detached_unix_ms)
VALUES ('mnt-v38', 'proj-v38', 'repo-legacy', 'Legacy', '/tmp/legacy', '/tmp/legacy', 'main', '/tmp/legacy/.git', 0, 0, 'active', 1000, 0)`); err != nil {
		t.Fatalf("insert v38 mount: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close v38 db: %v", err)
	}

	// 2. 用 Open() 升级到 v39 并验证存量行默认值。
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(upgrade v38->v39): %v", err)
	}
	defer func() { _ = store.Close() }()

	var version int
	if err := store.sqlDB.QueryRowContext(ctx, `SELECT MAX(version) FROM schema_migrations`).Scan(&version); err != nil {
		t.Fatalf("query version: %v", err)
	}
	if version < 39 {
		t.Fatalf("version = %d, want >= 39", version)
	}
	legacyMount, err := store.GetProjectMount(ctx, "mnt-v38")
	if err != nil {
		t.Fatalf("GetProjectMount(mnt-v38): %v", err)
	}
	if legacyMount.MountKind != contracts.MountKindRepoLink || legacyMount.AutoAttachNewWorktrees || legacyMount.ParentMountID != "" {
		t.Fatalf("unexpected v38 upgraded mount defaults: %+v", legacyMount)
	}

	// 3. 更新主挂载的 auto_attach_new_worktrees 选项。
	if err := store.UpdateProjectMountOptions(ctx, "proj-v38", "mnt-v38", true); err != nil {
		t.Fatalf("UpdateProjectMountOptions: %v", err)
	}
	updatedLegacy, err := store.GetProjectMount(ctx, "mnt-v38")
	if err != nil || !updatedLegacy.AutoAttachNewWorktrees {
		t.Fatalf("expected auto_attach_new_worktrees=true, got (%+v, %v)", updatedLegacy, err)
	}

	// 4. 插入 temp_clone 挂载并执行单事务 PromoteTempCloneMountTx（含标签绑定）。
	tagDef, err := store.UpsertTagDefinition(ctx, &contracts.TagDefinitionRecord{
		Name:          "Go",
		Icon:          "code",
		ColorToken:    "bamboo",
		CreatedUnixMs: 1100,
		UpdatedUnixMs: 1100,
	})
	if err != nil {
		t.Fatalf("UpsertTagDefinition: %v", err)
	}
	tcMount := &contracts.ProjectMountRecord{
		MountID:          "mnt-tc",
		ProjectID:        "proj-v38",
		RepoID:           "",
		MountAlias:       "upstream-ref",
		OriginRootPath:   "/tmp/p/0123456789abcdef/upstream-ref",
		ActiveTargetPath: "/tmp/p/0123456789abcdef/upstream-ref",
		GitCommonDir:     "/tmp/p/0123456789abcdef/upstream-ref/.git",
		Status:           contracts.MountStatusActive,
		AttachedUnixMs:   2000,
		MountKind:        contracts.MountKindTempClone,
		RemoteURL:        "https://github.com/example/upstream.git",
		CloneRef:         "main",
		CloneDepth:       1,
	}
	tcRev := &contracts.ProjectMountRevisionRecord{
		RevisionID:          "rev-tc-1",
		ProjectID:           "proj-v38",
		MountID:             "mnt-tc",
		MountAlias:          "upstream-ref",
		TargetPath:          tcMount.ActiveTargetPath,
		Action:              contracts.MountRevisionActionAttachTempClone,
		EffectiveFromUnixMs: 2000,
	}
	if err := store.CreateProjectMount(ctx, tcMount, tcRev); err != nil {
		t.Fatalf("CreateProjectMount(temp_clone): %v", err)
	}
	gotTC, err := store.GetProjectMount(ctx, "mnt-tc")
	if err != nil || !gotTC.IsTempClone() || gotTC.RemoteURL != tcMount.RemoteURL || gotTC.CloneDepth != 1 {
		t.Fatalf("unexpected temp_clone mount: (%+v, %v)", gotTC, err)
	}

	promotedRepo := &contracts.RegisteredRepoRecord{
		RepoID:            "repo-promoted",
		DisplayName:       "Upstream Ref",
		OriginRootPath:    "/Users/dev/Code/upstream-ref",
		NormalizedPathKey: "/users/dev/code/upstream-ref",
		Description:       "Promoted from temp clone",
		CreatedUnixMs:     3000,
		UpdatedUnixMs:     3000,
	}
	promoteRev := &contracts.ProjectMountRevisionRecord{
		RevisionID:          "rev-tc-promote",
		ProjectID:           "proj-v38",
		MountID:             "mnt-tc",
		MountAlias:          "upstream-ref",
		TargetPath:          promotedRepo.OriginRootPath,
		Action:              contracts.MountRevisionActionPromoteTempClone,
		EffectiveFromUnixMs: 3000,
	}
	if err := store.PromoteTempCloneMountTx(
		ctx,
		promotedRepo,
		[]string{tagDef.TagID},
		"mnt-tc",
		promotedRepo.OriginRootPath,
		promotedRepo.OriginRootPath,
		filepath.Join(promotedRepo.OriginRootPath, ".git"),
		3000,
		3000,
		promoteRev,
	); err != nil {
		t.Fatalf("PromoteTempCloneMountTx: %v", err)
	}
	if promotedRepo.Revision != 1 || len(promotedRepo.TagRefs) != 1 || promotedRepo.TagRefs[0].TagID != tagDef.TagID {
		t.Fatalf("unexpected promoted repo: %+v", promotedRepo)
	}
	afterPromote, err := store.GetProjectMount(ctx, "mnt-tc")
	if err != nil {
		t.Fatalf("GetProjectMount after promote: %v", err)
	}
	if afterPromote.MountKind != contracts.MountKindRepoLink || afterPromote.RepoID != "repo-promoted" ||
		afterPromote.RemoteURL != "" || afterPromote.CloneRef != "" || afterPromote.CloneDepth != 0 ||
		afterPromote.ActiveTargetPath != promotedRepo.OriginRootPath {
		t.Fatalf("unexpected mount after promote: %+v", afterPromote)
	}
	// 再次对已转正挂载调用 PromoteTempCloneMountTx 必须原子回滚且返回 ErrPreconditionFailed（且不残留重复仓库）。
	dupRepo := &contracts.RegisteredRepoRecord{
		RepoID:            "repo-promoted-2",
		DisplayName:       "Dup",
		OriginRootPath:    "/Users/dev/Code/upstream-ref-2",
		NormalizedPathKey: "/users/dev/code/upstream-ref-2",
	}
	if err := store.PromoteTempCloneMountTx(ctx, dupRepo, nil, "mnt-tc", dupRepo.OriginRootPath, dupRepo.OriginRootPath, "", 4000, 4000, nil); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on second promote, got %v", err)
	}
	if _, err := store.GetRegisteredRepo(ctx, "repo-promoted-2"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected rolled-back registered_repo not found, got %v", err)
	}
}
