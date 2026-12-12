package daemon

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type archiveTestConfig struct {
	staticSettingsConfig
	dir string
}

func (c *archiveTestConfig) Paths() contracts.Paths {
	return contracts.Paths{DaemonDir: c.dir, ProjectsDir: filepath.Join(c.dir, "p")}
}

func openArchiveTestPool(t *testing.T, root string) (*DaemonCorePool, func()) {
	t.Helper()
	s, err := storage.Open(filepath.Join(root, "test.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &archiveTestConfig{dir: root}
	ws := workspace.NewManager(workspace.WithDaemonDir(root))
	pm := project.NewManager(s, cfg.Paths(), ws)
	p := NewDaemonCorePool(CorePoolConfig{Store: s, Config: cfg, Projects: pm, Workspace: ws})
	return p, func() {
		if err := p.Close(context.Background()); err != nil {
			t.Error(err)
		}
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestArchiveLifecycleAcrossRestart(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	p, closePool := openArchiveTestPool(t, root)
	d, err := p.projectManager().CreateProject(ctx, "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	id := d.Project.ProjectID
	for _, r := range []*contracts.SessionRecord{{SessionID: "parent", Title: "Archive me", ProjectID: id, UpdatedUnixMs: 1234}, {SessionID: "child", ParentSessionID: "parent", SubSessionDepth: 1, ProjectID: id, UpdatedUnixMs: 1235}} {
		if err := p.store.CreateSession(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	srv := NewSessionServer(p)
	req := &corev1.ArchiveSessionRequest{SessionId: "parent"}
	first, err := srv.ArchiveSession(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if first.ArchivedSubsessionCount != 1 || first.Session.ArchivedUnixMs == 0 || first.Snapshot.FrozenTitle != "Archive me" {
		t.Fatal(first)
	}
	again, err := srv.ArchiveSession(ctx, req)
	if err != nil || again.Session.ArchivedUnixMs != first.Session.ArchivedUnixMs {
		t.Fatal(again, err)
	}
	closePool()
	p, closePool = openArchiveTestPool(t, root)
	defer closePool()
	srv = NewSessionServer(p)
	active, err := srv.ListSessions(ctx, &corev1.ListSessionsRequest{})
	if err != nil || active.Total != 0 || !active.ArchiveSupported {
		t.Fatal(active, err)
	}
	archived, err := srv.ListSessions(ctx, &corev1.ListSessionsRequest{ArchiveFilter: corev1.SessionArchiveFilter_SESSION_ARCHIVE_FILTER_ONLY, IncludeSubsessions: true})
	if err != nil || archived.Total != 2 {
		t.Fatal(archived, err)
	}
	if _, err := srv.RollbackSession(ctx, &corev1.RollbackSessionRequest{SessionId: "parent"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	if _, err := srv.RedoSession(ctx, &corev1.RedoSessionRequest{SessionId: "child"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	if _, err := srv.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: "parent"}); err != nil {
		t.Fatal(err)
	}
	resp, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{SessionId: "parent"})
	if err != nil || resp.Session.UpdatedUnixMs != 1234 || resp.Session.ArchivedUnixMs != 0 {
		t.Fatal(resp, err)
	}
	child, err := p.store.GetSession(ctx, "child")
	if err != nil || child.ArchivedUnixMs != 0 {
		t.Fatal(child, err)
	}
	if _, err := srv.ArchiveSession(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: "parent"}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.store.GetSession(ctx, "child"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestArchiveSharedProjectAndMultiMountRestore(t *testing.T) {
	ctx := t.Context()
	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	pm := p.projectManager()
	var repos []string
	for _, name := range []string{"desktop", "daemon"} {
		repo, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: t.TempDir(), DisplayName: name})
		if err != nil {
			t.Fatal(err)
		}
		repos = append(repos, repo.RepoID)
	}
	d, err := pm.CreateProject(ctx, "shared", repos)
	if err != nil {
		t.Fatal(err)
	}
	checkProjection := func(archived bool) {
		t.Helper()
		data, err := pm.GetProject(ctx, d.Project.ProjectID)
		if err != nil || (data.Project.ArchivedUnixMs > 0) != archived {
			t.Fatalf("project archived=%v: %v, %v", archived, data, err)
		}
		for _, m := range d.Mounts {
			path := filepath.Join(d.Project.ProjectionDir, m.MountAlias)
			if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) != archived {
				t.Fatalf("archived=%v link %s: %v", archived, path, err)
			}
			if _, err := os.Stat(m.OriginRootPath); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, id := range []string{"first", "second"} {
		if err := p.store.CreateSession(ctx, &contracts.SessionRecord{SessionID: id, ProjectID: d.Project.ProjectID, EffectiveCWD: d.Project.ProjectionDir}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"first", "second"} {
		if _, err := p.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: id}); err != nil {
			t.Fatal(err)
		}
		checkProjection(id == "second")
	}
	if _, err := pm.DetachProjectMount(ctx, d.Project.ProjectID, d.Mounts[0].MountID, true); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("unexpected detach result: %v", err)
	}
	if _, err := p.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{SessionId: "second"}); err != nil {
		t.Fatal(err)
	}
	checkProjection(false)
	if !p.isArchived(ctx, "first") {
		t.Fatal("unrelated session restored")
	}
}

func TestArchiveWorktreeReleaseAndRecovery(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("requires git")
	}
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(base, "repo")
	path := filepath.Join(base, ".verdor-worktrees", "repo-topic")
	if err := os.Mkdir(origin, 0700); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) {
		t.Helper()
		c := exec.CommandContext(ctx, "git", args...)
		c.Dir = origin
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %s %v", args, out, err)
		}
	}
	git("init", "-b", "main")
	git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "--allow-empty", "-m", "initial")
	git("worktree", "add", "-b", "topic", path)
	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	r := &contracts.SessionRecord{SessionID: "archive-worktree", Title: "working", WorkspaceRoot: origin, EffectiveCWD: path, WorktreePath: path, WorktreeBranch: "topic"}
	if err := p.store.CreateSession(ctx, r); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(path, "code.txt")
	write := func(data string) {
		if err := os.WriteFile(file, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("archived\n")
	saved, err := p.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: r.SessionID})
	if err != nil || len(saved.Snapshot.GitMounts) != 1 {
		t.Fatal(saved, err)
	}
	patches, err := p.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{SessionId: r.SessionID, IncludePatches: true})
	if err != nil || patches.UncommittedPatches["primary"] == "" {
		t.Fatal(patches, err)
	}
	write("after archive\n")
	reclaim := &corev1.ReclaimArchivedWorktreeRequest{SessionId: r.SessionID}
	if _, err := p.ReclaimArchivedWorktree(ctx, reclaim); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != "after archive\n" {
		t.Fatal(err, string(data))
	}
	write("archived\n")
	freed, err := p.ReclaimArchivedWorktree(ctx, reclaim)
	if err != nil || freed.FreedWorktreeCount != 1 {
		t.Fatal(freed, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	restored, err := p.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{SessionId: r.SessionID, RecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE})
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(restored.RecoveredWorktreePath, "code.txt")); err != nil || string(data) != "archived\n" {
		t.Fatal(err, string(data))
	}
	if _, err := os.Stat(filepath.Join(origin, "code.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("main tree modified")
	}
}
