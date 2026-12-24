package daemon

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func initBug0165GitRepo(t *testing.T, dir, fileName, dirtyContent string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, dir, "init", "-b", "main")
	bug0162Git(t, dir, "config", "user.name", "Test")
	bug0162Git(t, dir, "config", "user.email", "test@example.invalid")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("base\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, dir, "add", ".")
	bug0162Git(t, dir, "commit", "-m", "initial")
	if dirtyContent != "" {
		if err := os.WriteFile(filepath.Join(dir, fileName), []byte(dirtyContent), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func attachWorktreeMounts(t *testing.T, ctx context.Context, pm contracts.ProjectManager, name string, repoIDs, wtPaths, branches []string) *contracts.ProjectDetails {
	t.Helper()
	proj, err := pm.CreateProject(ctx, name, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range repoIDs {
		if _, _, err := pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
			ProjectID:      proj.Project.ProjectID,
			RepoID:         repoIDs[i],
			WorktreePath:   wtPaths[i],
			WorktreeBranch: branches[i],
		}); err != nil {
			t.Fatal(err)
		}
	}
	latest, err := pm.GetProject(ctx, proj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	return latest
}

func TestBug0165MultiSubsessionArchiveDeduplicatesSameRepoCapturesAndIsolatesAssets(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	pm := p.projectManager()

	repoNames := []string{"VerdorDocument", "VerdorDesktop", "VerdorDaemon", "VerdorCLI", "VerdorPlugins", "VerdorMobile"}
	repoIDs := make([]string, len(repoNames))
	wtPaths := make([]string, len(repoNames))
	wtBranches := make([]string, len(repoNames))
	for i, name := range repoNames {
		origin := filepath.Join(base, name)
		initBug0165GitRepo(t, origin, "", "")
		wt := filepath.Join(base, ".verdor-worktrees", name+"-wt")
		branch := fmt.Sprintf("feat/%s", name)
		bug0162Git(t, origin, "worktree", "add", "-b", branch, wt)
		if i < 3 {
			if err := os.WriteFile(filepath.Join(wt, "dirty.txt"), []byte(fmt.Sprintf("dirty change in %s\n", name)), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		rec, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: origin, DisplayName: name})
		if err != nil {
			t.Fatal(err)
		}
		repoIDs[i] = rec.RepoID
		wtPaths[i] = wt
		wtBranches[i] = branch
	}

	// 主会话挂全部 6 个受管工作树；20 个子会话按不同子集共享同一批工作树，共 56 个工作树挂载。
	parentProj := attachWorktreeMounts(t, ctx, pm, "parent-proj", repoIDs, wtPaths, wtBranches)
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:    "sess-parent-0165",
		Title:        "Parent Session",
		ProjectID:    parentProj.Project.ProjectID,
		EffectiveCWD: parentProj.Project.ProjectionDir,
	}); err != nil {
		t.Fatal(err)
	}

	childRepoSubsets := [][]int{
		{0}, {1, 2, 3}, {1}, {0, 1}, {1}, {0, 1}, {1, 2}, {1, 2}, {1, 2},
		{0, 1, 2, 3}, {0, 1, 2, 3}, {0, 1, 2, 3}, {0, 1, 2, 3}, {0, 1, 2, 3}, {0, 1, 2, 3}, {0, 1, 2, 3},
		{1, 2, 3}, {2}, {1}, {1},
	}
	totalMounts := len(repoIDs)
	for idx, subset := range childRepoSubsets {
		subIDs := make([]string, len(subset))
		subWTs := make([]string, len(subset))
		subBranches := make([]string, len(subset))
		for j, rIdx := range subset {
			subIDs[j] = repoIDs[rIdx]
			subWTs[j] = wtPaths[rIdx]
			subBranches[j] = wtBranches[rIdx]
		}
		totalMounts += len(subIDs)
		proj := attachWorktreeMounts(t, ctx, pm, fmt.Sprintf("child-proj-%d", idx), subIDs, subWTs, subBranches)
		if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:       fmt.Sprintf("sess-child-%02d", idx),
			Title:           fmt.Sprintf("Child %d", idx),
			ParentSessionID: "sess-parent-0165",
			SubSessionDepth: 1,
			ProjectID:       proj.Project.ProjectID,
			EffectiveCWD:    proj.Project.ProjectionDir,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if totalMounts != 56 {
		t.Fatalf("expected 56 total worktree mounts in fixture, got %d", totalMounts)
	}

	var captureCalls atomic.Int32
	origCapture := captureArchiveRepoFunc
	captureArchiveRepoFunc = func(c context.Context, origin, path string) (*workspace.CapturedArchiveRepo, error) {
		captureCalls.Add(1)
		return origCapture(c, origin, path)
	}
	defer func() { captureArchiveRepoFunc = origCapture }()

	srv := NewSessionServer(p)
	resp, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: "sess-parent-0165"})
	if err != nil {
		t.Fatalf("ArchiveSession failed: %v", err)
	}
	if resp.ArchivedSubsessionCount != 20 {
		t.Fatalf("expected 20 archived subsessions, got %d", resp.ArchivedSubsessionCount)
	}
	// 核心断言：56 个工作树挂载指向同一批 6 个工作树，只执行 6 次 Git 现场采集。
	if got := captureCalls.Load(); got != 6 {
		t.Fatalf("expected 6 deduplicated worktree captures for 56 mounts, got %d", got)
	}
	if len(resp.Snapshot.GitMounts) != 6 {
		t.Fatalf("expected parent snapshot to keep all 6 worktree mounts, got %d", len(resp.Snapshot.GitMounts))
	}

	parentSnapResp, err := srv.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{
		SessionId:      "sess-parent-0165",
		IncludePatches: true,
	})
	if err != nil {
		t.Fatalf("GetSessionArchiveSnapshot(parent) failed: %v", err)
	}
	childSnapResp, err := srv.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{
		SessionId:      "sess-child-00",
		IncludePatches: true,
	})
	if err != nil {
		t.Fatalf("GetSessionArchiveSnapshot(child-00) failed: %v", err)
	}
	parentDoc := parentSnapResp.Snapshot.GitMounts[0]
	childDoc := childSnapResp.Snapshot.GitMounts[0]
	if parentDoc.PinnedHeadRef == childDoc.PinnedHeadRef || parentDoc.PinnedWorktreeRef == childDoc.PinnedWorktreeRef {
		t.Fatalf("expected isolated archive refs per session, got parent=%+v child=%+v", parentDoc, childDoc)
	}
	if parentSnapResp.UncommittedPatches[parentDoc.MountKey] == "" || childSnapResp.UncommittedPatches[childDoc.MountKey] == "" {
		t.Fatalf("expected non-empty uncommitted patches for both parent and child")
	}

	if err := workspace.DeleteArchiveMount(ctx, p.archiveRoot(), "sess-child-00", childDoc); err != nil {
		t.Fatalf("DeleteArchiveMount(child-00) failed: %v", err)
	}
	_, dirtyAfterChildDelete, err := workspace.ReadArchivePatches(p.archiveRoot(), "sess-parent-0165", parentDoc)
	if err != nil || dirtyAfterChildDelete == "" {
		t.Fatalf("expected parent archive patches intact after deleting child mount, err=%v", err)
	}
	if _, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{SessionId: "sess-parent-0165"}); err != nil {
		t.Fatalf("UnarchiveSession failed: %v", err)
	}
}

func TestBug0165DifferentWorktreesSameOriginNotDeduplicated(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(base, "repo-a")
	initBug0165GitRepo(t, origin, "", "")

	wt1 := filepath.Join(base, ".verdor-worktrees", "repo-a-wt1")
	bug0162Git(t, origin, "worktree", "add", "-b", "wt-branch-1", wt1)
	if err := os.WriteFile(filepath.Join(wt1, "wt1_only.txt"), []byte("from wt1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wt2 := filepath.Join(base, ".verdor-worktrees", "repo-a-wt2")
	bug0162Git(t, origin, "worktree", "add", "-b", "wt-branch-2", wt2)
	if err := os.WriteFile(filepath.Join(wt2, "wt2_only.txt"), []byte("from wt2\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:      "sess-wt-parent",
		Title:          "Worktree Parent",
		WorkspaceRoot:  origin,
		EffectiveCWD:   wt1,
		WorktreePath:   wt1,
		WorktreeBranch: "wt-branch-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sess-wt-child",
		ParentSessionID: "sess-wt-parent",
		SubSessionDepth: 1,
		Title:           "Worktree Child",
		WorkspaceRoot:   origin,
		EffectiveCWD:    wt2,
		WorktreePath:    wt2,
		WorktreeBranch:  "wt-branch-2",
	}); err != nil {
		t.Fatal(err)
	}

	var captureCalls atomic.Int32
	origCapture := captureArchiveRepoFunc
	captureArchiveRepoFunc = func(c context.Context, orig, path string) (*workspace.CapturedArchiveRepo, error) {
		captureCalls.Add(1)
		return origCapture(c, orig, path)
	}
	defer func() { captureArchiveRepoFunc = origCapture }()

	srv := NewSessionServer(p)
	if _, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: "sess-wt-parent"}); err != nil {
		t.Fatalf("ArchiveSession failed: %v", err)
	}
	if got := captureCalls.Load(); got != 2 {
		t.Fatalf("expected 2 separate captures for two distinct worktrees of same origin, got %d", got)
	}
	pSnap, err := srv.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{SessionId: "sess-wt-parent", IncludePatches: true})
	if err != nil {
		t.Fatal(err)
	}
	cSnap, err := srv.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{SessionId: "sess-wt-child", IncludePatches: true})
	if err != nil {
		t.Fatal(err)
	}
	if pSnap.UncommittedPatches["primary"] == cSnap.UncommittedPatches["primary"] {
		t.Fatalf("expected distinct patches for wt1 vs wt2")
	}
}

func TestBug0165ParentContextTimeoutAndCancelClassifiedDistinctFromSingleRepoTimeout(t *testing.T) {
	ctx := t.Context()
	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	base := t.TempDir()
	repoDir := filepath.Join(base, "VerdorDocument")
	wtDir := filepath.Join(base, ".verdor-worktrees", "VerdorDocument-wt")
	if err := os.MkdirAll(repoDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wtDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:      "sess-ctx-check",
		Title:          "Ctx Check",
		WorkspaceRoot:  repoDir,
		EffectiveCWD:   wtDir,
		WorktreePath:   wtDir,
		WorktreeBranch: "feat/ctx",
	}); err != nil {
		t.Fatal(err)
	}

	origCapture := captureArchiveRepoFunc
	defer func() { captureArchiveRepoFunc = origCapture }()
	srv := NewSessionServer(p)

	canceledCtx, cancelFn := context.WithCancel(ctx)
	captureArchiveRepoFunc = func(c context.Context, _, _ string) (*workspace.CapturedArchiveRepo, error) {
		cancelFn()
		<-c.Done()
		return nil, c.Err()
	}
	_, err := srv.ArchiveSession(canceledCtx, &corev1.ArchiveSessionRequest{SessionId: "sess-ctx-check"})
	if status.Code(err) != codes.Canceled {
		t.Fatalf("expected codes.Canceled for canceled parent ctx, got %v", err)
	}

	expiringCtx, expireCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer expireCancel()
	captureArchiveRepoFunc = func(c context.Context, _, _ string) (*workspace.CapturedArchiveRepo, error) {
		<-c.Done()
		return nil, &workspace.ArchiveSnapshotError{Kind: workspace.ArchiveErrTimeout, Err: c.Err()}
	}
	_, err = srv.ArchiveSession(expiringCtx, &corev1.ArchiveSessionRequest{SessionId: "sess-ctx-check"})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded for expired parent ctx, got %v", err)
	}
	info := extractErrorInfo(t, err)
	if info.GetReason() != "ARCHIVE_BATCH_TIMEOUT" || info.GetMetadata()["mount_alias"] != "" {
		t.Fatalf("expected ARCHIVE_BATCH_TIMEOUT without mount_alias blame, got %+v", info)
	}

	captureArchiveRepoFunc = func(c context.Context, _, _ string) (*workspace.CapturedArchiveRepo, error) {
		return nil, &workspace.ArchiveSnapshotError{Kind: workspace.ArchiveErrTimeout, Err: context.DeadlineExceeded}
	}
	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: "sess-ctx-check"})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded for single-repo timeout, got %v", err)
	}
	info = extractErrorInfo(t, err)
	if info.GetReason() != "ARCHIVE_SNAPSHOT_TIMEOUT" || info.GetMetadata()["mount_alias"] != "VerdorDocument" {
		t.Fatalf("expected ARCHIVE_SNAPSHOT_TIMEOUT with mount_alias=VerdorDocument, got %+v", info)
	}
}

func TestBug0165PartialBatchFailureLeavesNoResidualArchiveDirs(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	goodRepo := filepath.Join(base, "good-repo")
	initBug0165GitRepo(t, goodRepo, "", "")
	goodWT := filepath.Join(base, ".verdor-worktrees", "good-repo-wt")
	bug0162Git(t, goodRepo, "worktree", "add", "-b", "feat/good", goodWT)
	if err := os.WriteFile(filepath.Join(goodWT, "a.txt"), []byte("dirty\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	badRepo := filepath.Join(base, "bad-repo")
	initBug0165GitRepo(t, badRepo, "", "")
	badWT := filepath.Join(base, ".verdor-worktrees", "bad-repo-wt")
	bug0162Git(t, badRepo, "worktree", "add", "-b", "feat/bad", badWT)
	if err := os.WriteFile(filepath.Join(badRepo, "README.md"), []byte("main-conflict\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, badRepo, "commit", "-am", "main conflict")
	if err := os.WriteFile(filepath.Join(badWT, "README.md"), []byte("wt-conflict\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, badWT, "commit", "-am", "wt conflict")
	_ = exec.CommandContext(ctx, "git", "-C", badWT, "merge", "main").Run()

	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	pm := p.projectManager()
	r1, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: goodRepo, DisplayName: "good-repo"})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: badRepo, DisplayName: "bad-repo"})
	if err != nil {
		t.Fatal(err)
	}
	proj := attachWorktreeMounts(t, ctx, pm, "rollback-proj", []string{r1.RepoID, r2.RepoID}, []string{goodWT, badWT}, []string{"feat/good", "feat/bad"})
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:    "sess-rollback-0165",
		Title:        "Rollback",
		ProjectID:    proj.Project.ProjectID,
		EffectiveCWD: proj.Project.ProjectionDir,
	}); err != nil {
		t.Fatal(err)
	}

	srv := NewSessionServer(p)
	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId:      "sess-rollback-0165",
		WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	})
	if err == nil {
		t.Fatal("expected ArchiveSession to fail when second worktree has merge conflict under SNAPSHOT_AND_REMOVE")
	}
	if _, statErr := os.Stat(filepath.Join(p.archiveRoot(), "sess-rollback-0165")); !os.IsNotExist(statErr) {
		t.Fatalf("expected no residual archive directory after failure, statErr=%v", statErr)
	}
}
