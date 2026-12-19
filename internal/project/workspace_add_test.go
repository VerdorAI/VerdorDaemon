package project

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// 共用真实 SQLite 和投影，只有故障点由测试替身拦截。
type batchFaultStore struct {
	*storage.SQLiteStore
	failRepo        string
	failDetach      bool
	failLayout      bool
	blockedSnapshot string
	removed         []string
}

func (s *batchFaultStore) CreateProjectMount(ctx context.Context, m *contracts.ProjectMountRecord, rev *contracts.ProjectMountRevisionRecord) error {
	if m.RepoID == s.failRepo {
		return errors.New("injected mount failure")
	}
	return s.SQLiteStore.CreateProjectMount(ctx, m, rev)
}

func (s *batchFaultStore) UpdateProject(ctx context.Context, p *contracts.ProjectRecord) error {
	if s.failLayout {
		s.failLayout = false
		return errors.New("injected layout failure")
	}
	return s.SQLiteStore.UpdateProject(ctx, p)
}

func (s *batchFaultStore) DetachProjectMount(ctx context.Context, id string, at int64, rev *contracts.ProjectMountRevisionRecord) error {
	s.removed = append(s.removed, rev.MountAlias)
	if s.blockedSnapshot != "" {
		// 解除故障，允许补偿路径恢复快照。
		if err := os.Remove(s.blockedSnapshot); err != nil {
			return err
		}
		s.blockedSnapshot = ""
	}
	if s.failDetach {
		return errors.New("injected cleanup failure")
	}
	return s.SQLiteStore.DetachProjectMount(ctx, id, at, rev)
}

func setupWorkspaceAdd(t *testing.T) (*testEnv, []string, contracts.AddWorkspaceInput) {
	t.Helper()
	ctx := t.Context()
	env := newTestEnv(t)
	var ids []string
	for _, name := range []string{"A", "B", "X", "C", "D"} {
		repo, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: t.TempDir(), DisplayName: name})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, repo.RepoID)
	}
	p, err := env.mgr.CreateProject(ctx, "mixed", ids[:3])
	if err != nil {
		t.Fatal(err)
	}
	rec := &contracts.SessionRecord{SessionID: "main", ProjectID: p.Project.ProjectID}
	if err := env.store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}
	group, err := env.mgr.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{Name: "second", RepoIDs: []string{ids[1], ids[3], ids[4]}})
	if err != nil {
		t.Fatal(err)
	}
	return env, ids, contracts.AddWorkspaceInput{SessionID: rec.SessionID, ExpectedProjectID: rec.ProjectID, WorkspaceID: group.WorkspaceID, ExpectedRevision: group.Revision}
}

func TestAddWorkspaceToSessionPreservesWorktree(t *testing.T) {
	env, ids, in := setupWorkspaceAdd(t)
	ctx := t.Context()
	dir := initTestGitRepo(t, filepath.Join(env.reposBase, "git"), "marker.txt", "main\n")
	repo, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dir, DisplayName: "Git"})
	if err != nil {
		t.Fatal(err)
	}
	_, base, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{ProjectID: in.ExpectedProjectID, RepoID: repo.RepoID, MountAlias: "custom"})
	if err != nil {
		t.Fatal(err)
	}
	_, worktree, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{ProjectID: in.ExpectedProjectID, MountID: base.MountID, CreateBranch: "feat/preset-test"})
	if err != nil {
		t.Fatal(err)
	}
	group, err := env.mgr.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{Name: "git", RepoIDs: []string{repo.RepoID, ids[3]}})
	if err != nil {
		t.Fatal(err)
	}
	in.WorkspaceID, in.ExpectedRevision = group.WorkspaceID, group.Revision
	result, err := env.mgr.AddWorkspaceToSession(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Added) != 1 || result.Added[0].RepoID != ids[3] || !slices.Equal(result.ExistingRepoIDs, []string{repo.RepoID}) {
		t.Fatalf("unexpected diff: %+v", result)
	}
	preserved := result.Details.Mounts[3]
	if preserved.MountID != base.MountID || preserved.MountAlias != "custom" || !preserved.IsWorktree || preserved.ActiveTargetPath != worktree.ActiveTargetPath || preserved.ActiveWorktreeBranch != "feat/preset-test" {
		t.Fatalf("changed worktree: %+v", preserved)
	}
	// 模拟后台健康巡检尚未运行时目录链接已经丢失，不能把它当作成功的幂等重试。
	if err := removeMountLinkSafe(filepath.Join(result.Details.Project.ProjectionDir, preserved.MountAlias)); err != nil {
		t.Fatal(err)
	}
	if _, err := env.mgr.AddWorkspaceToSession(ctx, in); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("missing projection link: %v", err)
	}
}

func TestAddWorkspaceToSessionMixedConcurrent(t *testing.T) {
	env, ids, input := setupWorkspaceAdd(t)
	ctx := t.Context()
	type outcome struct {
		res *contracts.AddWorkspaceResult
		err error
	}
	results := make(chan outcome, 2)
	for range 2 {
		go func() { r, err := env.mgr.AddWorkspaceToSession(ctx, input); results <- outcome{r, err} }()
	}
	added := 0
	for range 2 {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		added += len(r.res.Added)
		var got []string
		for _, mt := range r.res.Details.Mounts {
			got = append(got, mt.RepoID)
		}
		if !slices.Equal(got, ids) {
			t.Fatalf("mixed order: %v want %v", got, ids)
		}
	}
	if added != 2 {
		t.Fatalf("concurrent retries added %d", added)
	}
	input.ExpectedRevision++
	if _, err := env.mgr.AddWorkspaceToSession(ctx, input); !errors.Is(err, contracts.ErrWorkspacePresetConflict) {
		t.Fatalf("revision: %v", err)
	}
	input.ExpectedRevision--
	if err := env.store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "peer", ProjectID: input.ExpectedProjectID, ParentSessionID: input.SessionID, SubSessionDepth: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.mgr.AddWorkspaceToSession(ctx, input); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("shared: %v", err)
	}
	input.SessionID = "peer"
	if _, err := env.mgr.AddWorkspaceToSession(ctx, input); !errors.Is(err, contracts.ErrSubSessionPreset) {
		t.Fatalf("sub: %v", err)
	}
}

// 在归属检查之后、首次挂载写入之前暂停请求，验证绑定写入不会穿过该边界。
type bindingBarrierStore struct {
	*storage.SQLiteStore
	entered, release chan struct{}
}

func (s *bindingBarrierStore) ListSessionsByProject(ctx context.Context, id string, limit, offset uint32) ([]*contracts.SessionRecord, uint32, error) {
	rows, total, err := s.SQLiteStore.ListSessionsByProject(ctx, id, limit, offset)
	close(s.entered)
	select {
	case <-s.release:
		return rows, total, err
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	}
}

func TestAddWorkspaceToSessionBindingBarrier(t *testing.T) {
	for _, mode := range []string{"rebind", "share"} {
		t.Run(mode, func(t *testing.T) {
			env, _, in := setupWorkspaceAdd(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			other, err := env.mgr.CreateProject(ctx, "other", nil)
			if err != nil {
				t.Fatal(err)
			}
			barrier := &bindingBarrierStore{env.store, make(chan struct{}), make(chan struct{})}
			env.mgr.store = barrier
			added, bound := make(chan error, 1), make(chan error, 1)
			go func() { _, err := env.mgr.AddWorkspaceToSession(ctx, in); added <- err }()
			select {
			case <-barrier.entered:
			case err := <-added:
				t.Fatalf("missed barrier: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			started := make(chan struct{})
			go func() {
				close(started)
				if mode == "share" {
					bound <- env.store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "peer", ProjectID: in.ExpectedProjectID})
				} else {
					bound <- env.store.UpdateSessionBasicMetadata(ctx, in.SessionID, contracts.SessionBasicMetadataUpdate{ProjectID: &other.Project.ProjectID})
				}
			}()
			<-started
			select {
			case err := <-bound:
				close(barrier.release)
				<-added
				t.Fatalf("binding crossed batch: %v", err)
			case <-time.After(50 * time.Millisecond):
				close(barrier.release)
			}
			for _, done := range []chan error{added, bound} {
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			env.mgr.store = env.store
			if _, err := env.mgr.AddWorkspaceToSession(ctx, in); !errors.Is(err, contracts.ErrPreconditionFailed) {
				t.Fatalf("stale binding: %v", err)
			}
		})
	}
}

func TestAddWorkspaceToSessionCompensation(t *testing.T) {
	for _, mode := range []string{"second", "link", "snapshot", "layout", "cleanup", "unregistered"} {
		t.Run(mode, func(t *testing.T) {
			env, ids, input := setupWorkspaceAdd(t)
			ctx := t.Context()
			fault := &batchFaultStore{SQLiteStore: env.store, failRepo: ids[4], failDetach: mode == "cleanup"}
			before, err := env.mgr.GetProject(ctx, input.ExpectedProjectID)
			if err != nil {
				t.Fatal(err)
			}
			dir := before.Project.ProjectionDir
			snapshot := filepath.Join(dir, projectSnapshotFilename)
			if mode == "snapshot" {
				// 用同名目录使最终 rename 失败，不改生产代码或依赖文件权限。
				fault.failRepo = ""
				if err := os.Remove(snapshot); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(snapshot, 0o700); err != nil {
					t.Fatal(err)
				}
				fault.blockedSnapshot = snapshot
			}
			if mode == "link" {
				fault.failRepo = ""
				if err := os.WriteFile(filepath.Join(dir, "D"), []byte("existing"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "layout" {
				fault.failRepo = ""
				fault.failLayout = true
			}
			if mode == "unregistered" {
				if _, err := env.mgr.UnregisterRepo(ctx, ids[4]); err != nil {
					t.Fatal(err)
				}
			}
			env.mgr.store = fault
			result, err := env.mgr.AddWorkspaceToSession(ctx, input)
			if err == nil {
				t.Fatal("missing failure")
			}
			if mode == "cleanup" {
				if !errors.Is(err, contracts.ErrMountOutcomeUnknown) || result == nil || len(result.Added) != 1 || result.Added[0].RepoID != ids[3] {
					t.Fatalf("residual: %+v %v", result, err)
				}
				return
			}
			if mode == "unregistered" && !errors.Is(err, contracts.ErrPreconditionFailed) {
				t.Fatal(err)
			}
			proj, err := env.mgr.GetProject(ctx, input.ExpectedProjectID)
			if err != nil {
				t.Fatal(err)
			}
			if len(proj.Mounts) != 3 {
				t.Fatalf("remaining mounts: %+v", proj.Mounts)
			}
			for i, mt := range proj.Mounts {
				if mt.RepoID != ids[i] {
					t.Fatal("original replaced")
				}
				if _, err := os.Stat(filepath.Join(proj.Project.ProjectionDir, mt.MountAlias)); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "snapshot" && !slices.Equal(fault.removed, []string{"D", "C"}) {
				t.Fatalf("rollback order: %v, cause %v", fault.removed, err)
			}
			var snap projectSnapshotFile
			raw, readErr := os.ReadFile(snapshot)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if err := json.Unmarshal(raw, &snap); err != nil {
				t.Fatal(err)
			}
			if len(snap.Mounts) != len(before.Mounts) {
				t.Fatalf("snapshot not restored: %s", raw)
			}
			for i, mt := range before.Mounts {
				if snap.Mounts[i].MountID != mt.MountID {
					t.Fatalf("changed mount at %d", i)
				}
			}
			for _, alias := range []string{"C", "D"} {
				if mode == "link" && alias == "D" {
					data, err := os.ReadFile(filepath.Join(dir, alias))
					if err != nil || string(data) != "existing" {
						t.Fatalf("unrelated file damaged: %v", err)
					}
					continue
				}
				if _, err := os.Lstat(filepath.Join(proj.Project.ProjectionDir, alias)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("leaked link %s", alias)
				}
			}
		})
	}
}

func TestAddWorkspaceToSessionRejectsEmptyPreset(t *testing.T) {
	env, _, in := setupWorkspaceAdd(t)
	ctx := t.Context()
	draft, err := env.mgr.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{
		Name:        "empty-draft",
		Description: "尚未挂载任何项目的草稿",
		Pinned:      true,
	})
	if err != nil {
		t.Fatalf("SaveWorkspacePreset empty draft failed: %v", err)
	}
	in.WorkspaceID = draft.WorkspaceID
	in.ExpectedRevision = draft.Revision
	if _, err := env.mgr.AddWorkspaceToSession(ctx, in); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for empty workspace preset, got %v", err)
	}
}
