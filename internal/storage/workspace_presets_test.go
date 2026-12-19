package storage

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestWorkspacePresetUpgradeRestartAndRollback(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	open := func() *SQLiteStore {
		s, err := Open(path)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	defer func() { _ = s.Close() }()
	exec := func(sql string) {
		t.Helper()
		if _, err := s.sqlDB.ExecContext(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	// 模拟已应用主线 v15、v16 但尚未安装预留迁移 v13 的现有设备。
	exec(`DROP TABLE workspace_preset_members; DROP TABLE workspace_presets;
 DELETE FROM schema_migrations WHERE version=13;
 INSERT INTO projects(project_id,project_hash,projection_dir,created_unix_ms,updated_unix_ms) VALUES('p','hash','/p',1,1);
 INSERT INTO project_mounts(mount_id,project_id,repo_id,mount_alias,origin_root_path,active_target_path,attached_unix_ms) VALUES('m','p','a','A','/a','/a',1);
 INSERT INTO sessions(session_id,workspace_root,effective_cwd,created_unix_ms,updated_unix_ms) VALUES('s','/p','/p',1,1);`)
	for _, id := range []string{"a", "b"} {
		if err := s.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{RepoID: id, DisplayName: id, OriginRootPath: "/" + id, NormalizedPathKey: "/" + id}); err != nil {
			t.Fatal(err)
		}
	}
	restart := func() {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s = open()
	}
	restart()
	if got, err := s.ListWorkspacePresets(ctx); err != nil || len(got) != 0 {
		t.Fatalf("upgrade: %v %v", got, err)
	}
	save := func(id, name string, revision uint64, ids ...string) (*contracts.WorkspacePresetRecord, error) {
		return s.SaveWorkspacePreset(ctx, contracts.WorkspacePresetRecord{WorkspaceID: id, Name: name, RepoIDs: ids, UpdatedUnixMs: 100 + int64(revision)}, revision)
	}
	if _, err := save("1", "z", 0, "a"); err != nil {
		t.Fatal(err)
	}
	first, err := save("1", "Zulu", 1, "b", "a")
	if err != nil || first.Revision != 2 || first.CreatedUnixMs != 100 || first.UpdatedUnixMs != 101 {
		t.Fatalf("update: %+v %v", first, err)
	}
	second, err := save("2", "alpha", 0, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = save("1", "ALPHA", 2, "b"); !errors.Is(err, contracts.ErrWorkspacePresetNameTaken) {
		t.Fatal(err)
	}
	if _, err = save("1", "duplicate", 2, "a", "a"); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatal(err)
	}
	// 验证空成员草稿工作区可持久化并被读取。
	draft, err := save("3", "draft-empty", 0)
	if err != nil || len(draft.RepoIDs) != 0 || draft.Revision != 1 {
		t.Fatalf("empty draft save: %+v %v", draft, err)
	}
	if got, err := s.GetWorkspacePreset(ctx, "3"); err != nil || !reflect.DeepEqual(got, draft) {
		t.Fatalf("empty draft get: %+v %v", got, err)
	}
	if ok, err := s.DeleteWorkspacePreset(ctx, "3", 1); err != nil || !ok {
		t.Fatalf("empty draft delete: %v %v", ok, err)
	}
	exec(`CREATE TEMP TRIGGER interrupt_member BEFORE INSERT ON workspace_preset_members WHEN NEW.sort_order=1 BEGIN SELECT RAISE(ABORT,'interrupted'); END;`)
	if _, err = save("1", "changed", 2, "a", "b"); err == nil {
		t.Fatal("expected interrupted write")
	}
	restart()
	if got, err := s.ListWorkspacePresets(ctx); err != nil || !reflect.DeepEqual(got, []*contracts.WorkspacePresetRecord{second, first}) {
		t.Fatalf("rollback/restart: %v %v", got, err)
	}
	if ok, err := s.DeleteWorkspacePreset(ctx, "1", 2); err != nil || !ok {
		t.Fatalf("delete: %v %v", ok, err)
	}
	if got, err := s.GetWorkspacePreset(ctx, "2"); err != nil || !reflect.DeepEqual(got, second) {
		t.Fatalf("surviving preset: %+v %v", got, err)
	}
	for query, want := range map[string]int{
		`SELECT count(*) FROM schema_migrations WHERE version IN (13,15,16)`:                        3,
		`SELECT count(*) FROM registered_repos WHERE revision >= 1`:                                 2,
		`SELECT count(*) FROM workspace_preset_members WHERE workspace_id='1'`:                      0,
		`SELECT count(*) FROM registered_repos`:                                                     2,
		`SELECT count(*) FROM project_mounts WHERE mount_id='m' AND repo_id='a' AND project_id='p'`: 1,
		`SELECT count(*) FROM sessions WHERE session_id='s' AND workspace_root='/p'`:                1,
	} {
		var got int
		if err := s.sqlDB.QueryRowContext(ctx, query).Scan(&got); err != nil || got != want {
			t.Errorf("%s: %d %v", query, got, err)
		}
	}
}
