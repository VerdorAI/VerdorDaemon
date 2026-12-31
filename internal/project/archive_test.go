package project

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func archiveFixture(t *testing.T) (*testEnv, *contracts.ProjectDetails) {
	t.Helper()
	e := newTestEnv(t)
	ctx := t.Context()
	var ids []string
	for _, name := range []string{"alpha", "beta"} {
		root := initTestGitRepo(t, filepath.Join(e.reposBase, name), "marker", name)
		r, err := e.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: root, DisplayName: name})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.RepoID)
	}
	d, err := e.mgr.CreateProject(ctx, "archive", ids)
	if err != nil {
		t.Fatal(err)
	}
	return e, d
}

func TestProjectionArchiveRestore(t *testing.T) {
	e, d := archiveFixture(t)
	ctx := t.Context()
	id := d.Project.ProjectID
	mt := d.Mounts[0]
	link := filepath.Join(d.Project.ProjectionDir, mt.MountAlias)
	wt, err := e.ws.CreateWorktree(ctx, mt.OriginRootPath, "recovered", "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{wt.Path, mt.OriginRootPath} {
		if err := e.mgr.ArchiveProjectProjection(ctx, id); err != nil {
			t.Fatal(err)
		}
		archived, err := e.mgr.GetProject(ctx, id)
		if err != nil || archived.ToProto().GetArchivedUnixMs() == 0 {
			t.Fatalf("archive: %+v %v", archived, err)
		}
		for _, m := range d.Mounts {
			if _, err := os.Lstat(filepath.Join(d.Project.ProjectionDir, m.MountAlias)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("link still exists: %v", err)
			}
			assertFileContains(t, filepath.Join(m.OriginRootPath, "marker"), m.MountAlias)
		}
		if err := e.mgr.RestoreProjectProjection(ctx, id, map[string]string{mt.MountID: target}); err != nil {
			t.Fatal(err)
		}
		got, err := e.mgr.GetProject(ctx, id)
		if err != nil || got.ToProto().GetArchivedUnixMs() != 0 {
			t.Fatalf("restore: %+v %v", got, err)
		}
		m, err := e.store.GetProjectMount(ctx, mt.MountID)
		if err != nil || m.ActiveTargetPath != target || m.IsWorktree != (target == wt.Path) || (m.ActiveWorktreeBranch == "recovered") != m.IsWorktree {
			t.Fatalf("mount: %+v %v", m, err)
		}
		if err := removeMountLinkSafe(link); err != nil {
			t.Fatal(err)
		}
		if err := e.mgr.RestoreProjectProjection(ctx, id, nil); err != nil {
			t.Fatal(err)
		}
		if NormalizePathKey(link) != NormalizePathKey(target) {
			t.Fatal("missing link was not rebuilt")
		}
	}
}

type projectionCommitFailure struct{ contracts.Store }

func (projectionCommitFailure) UpdateProject(context.Context, *contracts.ProjectRecord) error {
	return errors.New("injected failure")
}

func TestProjectionRollbackAndSharedMounts(t *testing.T) {
	e, d := archiveFixture(t)
	ctx := t.Context()
	id := d.Project.ProjectID
	mt := d.Mounts[0]
	link := filepath.Join(d.Project.ProjectionDir, mt.MountAlias)
	wt, err := e.ws.CreateWorktree(ctx, mt.OriginRootPath, "recovered", "", "")
	if err != nil {
		t.Fatal(err)
	}
	targets := map[string]string{mt.MountID: wt.Path}
	if err := e.mgr.ArchiveProjectProjection(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := e.mgr.RestoreProjectProjection(ctx, id, map[string]string{mt.MountID: d.Mounts[1].OriginRootPath}); err == nil {
		t.Fatal("foreign repository accepted")
	}
	broken := NewManager(projectionCommitFailure{e.store}, e.paths, e.ws)
	if err := broken.RestoreProjectProjection(ctx, id, targets); err == nil {
		t.Fatal("commit failure ignored")
	}
	if _, err := os.Lstat(link); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("link not rolled back: %v", err)
	}
	got, err := e.mgr.GetProject(ctx, id)
	if err != nil || got.Project.ArchivedUnixMs == 0 || got.Mounts[0].ActiveTargetPath != mt.OriginRootPath {
		t.Fatalf("rollback: %+v %v", got, err)
	}
	if err := e.mgr.RestoreProjectProjection(ctx, id, nil); err != nil {
		t.Fatal(err)
	}
	if err := e.store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "peer", ProjectID: id}); err != nil {
		t.Fatal(err)
	}
	if err := e.mgr.RestoreProjectProjection(ctx, id, targets); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("shared switch: %v", err)
	}
	if err := e.mgr.ArchiveProjectProjection(ctx, id); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("shared auto archive: %v", err)
	}
	if _, err := e.mgr.DeleteProject(ctx, id, true); err != nil {
		t.Fatal(err)
	}
	if NormalizePathKey(link) != NormalizePathKey(mt.OriginRootPath) {
		t.Fatal("shared link disturbed")
	}
}

func TestProjectionRefusesRealDirectory(t *testing.T) {
	e, d := archiveFixture(t)
	ctx := t.Context()
	id := d.Project.ProjectID
	if err := e.mgr.ArchiveProjectProjection(ctx, id); err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(d.Project.ProjectionDir, d.Mounts[1].MountAlias)
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	if err := e.mgr.RestoreProjectProjection(ctx, id, nil); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("real directory: %v", err)
	}
	if info, err := os.Lstat(blocked); err != nil || !info.IsDir() {
		t.Fatal("real directory replaced")
	}
	if _, err := os.Lstat(filepath.Join(d.Project.ProjectionDir, d.Mounts[0].MountAlias)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("partial restore")
	}
}

func TestProjectionArchiveRestore_WithTempCloneMount(t *testing.T) {
	ctx := t.Context()
	e, _ := newTempCloneTestEnv(t)

	root := initTestGitRepo(t, filepath.Join(e.reposBase, "alpha"), "marker", "alpha")
	reg, err := e.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: root, DisplayName: "alpha"})
	if err != nil {
		t.Fatal(err)
	}
	d, err := e.mgr.CreateProject(ctx, "archive-with-temp-clone", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	repoMount := d.Mounts[0]

	tc, err := e.mgr.AttachTempCloneMount(ctx, contracts.AttachTempCloneMountInput{
		ProjectID: d.Project.ProjectID,
		Spec:      contracts.TempCloneSpec{RemoteURL: "https://github.com/verdor/archive-temp.git"},
	})
	if err != nil {
		t.Fatal(err)
	}
	tempMarker := filepath.Join(tc.Mount.ActiveTargetPath, "local-note.txt")
	if err := os.WriteFile(tempMarker, []byte("keep-on-archive\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 含 temp_clone 实目录的项目归档不得触发 os.Readlink EINVAL：摘除 repo_link 软链、原位保留 temp_clone 实目录。
	if err := e.mgr.ArchiveProjectProjection(ctx, d.Project.ProjectID); err != nil {
		t.Fatalf("ArchiveProjectProjection with temp_clone failed: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(d.Project.ProjectionDir, repoMount.MountAlias)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected repo_link symlink removed on archive, err=%v", err)
	}
	assertFileContains(t, tempMarker, "keep-on-archive")

	// 禁止在 RestoreProjectProjection 中通过 targets 重定向 temp_clone。
	if err := e.mgr.RestoreProjectProjection(ctx, d.Project.ProjectID, map[string]string{tc.Mount.MountID: root}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when retargeting temp_clone, got %v", err)
	}

	// 正常恢复投影：重建 repo_link 软链，同时原位保留 temp_clone 实体目录。
	if err := e.mgr.RestoreProjectProjection(ctx, d.Project.ProjectID, nil); err != nil {
		t.Fatalf("RestoreProjectProjection with temp_clone failed: %v", err)
	}
	if NormalizePathKey(filepath.Join(d.Project.ProjectionDir, repoMount.MountAlias)) != NormalizePathKey(repoMount.OriginRootPath) {
		t.Fatal("repo_link was not rebuilt on restore")
	}
	assertFileContains(t, tempMarker, "keep-on-archive")
}
