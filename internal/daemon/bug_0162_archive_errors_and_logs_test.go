package daemon

import (
	"bytes"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func extractErrorInfo(t *testing.T, err error) *errdetails.ErrorInfo {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			return info
		}
	}
	t.Fatalf("expected google.rpc.ErrorInfo detail on error %v", err)
	return nil
}

func bug0162Git(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v in %s: %s (%v)", args, dir, out, err)
	}
}

func TestBug0162ArchiveMainRepoNestedRepoAndWorktreeGuard(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(base, "switchboard")
	if err := os.Mkdir(origin, 0o700); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, origin, "init", "-b", "main")
	bug0162Git(t, origin, "config", "user.name", "Test")
	bug0162Git(t, origin, "config", "user.email", "test@example.invalid")
	if err := os.WriteFile(filepath.Join(origin, "README.md"), []byte("hello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, origin, "add", ".")
	bug0162Git(t, origin, "commit", "-m", "initial")

	nested := filepath.Join(origin, "reports", ".miaoda-app_17hz9dyp0ub")
	if err := os.MkdirAll(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, nested, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(nested, "keep.txt"), []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	pm := p.projectManager()
	repo, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: origin, DisplayName: "switchboard"})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := pm.CreateProject(ctx, "main-project", []string{repo.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:    "sess-main",
		Title:        "Direct mount",
		ProjectID:    proj.Project.ProjectID,
		EffectiveCWD: proj.Project.ProjectionDir,
	}); err != nil {
		t.Fatal(err)
	}

	// 直挂主仓（is_worktree == false）免拍快照，仅记轻量 MainRepoNotices，绝不阻断且不写 refs/verdor/。
	srv := NewSessionServer(p)
	saved, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: "sess-main"})
	if err != nil {
		t.Fatalf("expected direct main repo session archive to succeed, got %v", err)
	}
	if len(saved.Snapshot.GitMounts) != 0 {
		t.Fatalf("expected main repo exempt from GitMounts snapshot, got %+v", saved.Snapshot.GitMounts)
	}
	if len(saved.Snapshot.MainRepoNotices) != 1 || !saved.Snapshot.MainRepoNotices[0].IsDirty {
		t.Fatalf("expected dirty main repo notice, got %+v", saved.Snapshot.MainRepoNotices)
	}
	if _, statErr := os.Stat(filepath.Join(origin, ".git", "refs", "verdor")); !os.IsNotExist(statErr) {
		t.Fatalf("expected zero refs/verdor writes in main repo, statErr=%v", statErr)
	}
	if data, err := os.ReadFile(filepath.Join(nested, "keep.txt")); err != nil || string(data) != "keep\n" {
		t.Fatalf("expected user file intact, data=%q err=%v", data, err)
	}

	// 独占 Worktree 同样允许 KEEP_WORKTREE 归档，但回收必须被安全门禁阻止（含 forceDiscardSkippedLargeFiles=true）。
	wt := filepath.Join(base, ".verdor-worktrees", "switchboard-wt")
	bug0162Git(t, origin, "worktree", "add", "-b", "wt-nested", wt)
	wtNested := filepath.Join(wt, "reports", ".nested-wt")
	if err := os.MkdirAll(wtNested, 0o700); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, wtNested, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(wtNested, "secret.txt"), []byte("stay\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:      "sess-wt",
		Title:          "Worktree mount",
		WorkspaceRoot:  origin,
		EffectiveCWD:   wt,
		WorktreePath:   wt,
		WorktreeBranch: "wt-nested",
	}); err != nil {
		t.Fatal(err)
	}
	wtSaved, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: "sess-wt"})
	if err != nil {
		t.Fatalf("expected worktree session archive to succeed, got %v", err)
	}
	if len(wtSaved.Snapshot.GitMounts) != 1 || !slices.Contains(wtSaved.Snapshot.GitMounts[0].SkippedLargeFiles, "reports/.nested-wt/") {
		t.Fatalf("expected worktree nested repo skipped metadata, got %+v", wtSaved.Snapshot.GitMounts)
	}
	_, err = srv.ReclaimArchivedWorktree(ctx, &corev1.ReclaimArchivedWorktreeRequest{SessionId: "sess-wt"})
	info := extractErrorInfo(t, err)
	if info.GetReason() != "ARCHIVE_SKIPPED_FILES_BLOCK_RECLAIM" {
		t.Fatalf("expected ARCHIVE_SKIPPED_FILES_BLOCK_RECLAIM, got %s (%v)", info.GetReason(), err)
	}
	_, err = srv.ReclaimArchivedWorktree(ctx, &corev1.ReclaimArchivedWorktreeRequest{SessionId: "sess-wt", ForceDiscardSkippedLargeFiles: true})
	info = extractErrorInfo(t, err)
	if info.GetReason() != "ARCHIVE_VERIFY_FAILED" {
		t.Fatalf("expected ARCHIVE_VERIFY_FAILED when discarding nested repo, got %s (%v)", info.GetReason(), err)
	}
	if data, err := os.ReadFile(filepath.Join(wtNested, "secret.txt")); err != nil || string(data) != "stay\n" {
		t.Fatalf("worktree nested repo was deleted or modified: data=%q err=%v", data, err)
	}
}

func TestBug0162ArchiveFailureReturnsStructuredErrorInfoAndLogsWarn(t *testing.T) {
	ctx := t.Context()
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})))
	defer slog.SetDefault(prev)

	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(base, "conflict-repo")
	if err := os.Mkdir(origin, 0o700); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, origin, "init", "-b", "main")
	bug0162Git(t, origin, "config", "user.name", "Test")
	bug0162Git(t, origin, "config", "user.email", "test@example.invalid")
	if err := os.WriteFile(filepath.Join(origin, "a.txt"), []byte("base\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, origin, "add", ".")
	bug0162Git(t, origin, "commit", "-m", "initial")

	wt := filepath.Join(base, ".verdor-worktrees", "conflict-repo-wt")
	bug0162Git(t, origin, "worktree", "add", "-b", "feat/c", wt)
	if err := os.WriteFile(filepath.Join(origin, "a.txt"), []byte("main\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, origin, "commit", "-am", "main edit")
	if err := os.WriteFile(filepath.Join(wt, "a.txt"), []byte("feat\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bug0162Git(t, wt, "commit", "-am", "feat edit")
	_ = exec.CommandContext(ctx, "git", "-C", wt, "merge", "main").Run()

	p, closePool := openArchiveTestPool(t, t.TempDir())
	defer closePool()
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:      "sess-conflict",
		Title:          "Conflict worktree",
		WorkspaceRoot:  origin,
		EffectiveCWD:   wt,
		WorktreePath:   wt,
		WorktreeBranch: "feat/c",
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sess-child",
		ParentSessionID: "sess-conflict",
		SubSessionDepth: 1,
		WorkspaceRoot:   origin,
		EffectiveCWD:    wt,
		WorktreePath:    wt,
		WorktreeBranch:  "feat/c",
	}); err != nil {
		t.Fatal(err)
	}

	srv := NewSessionServer(p)
	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId:      "sess-conflict",
		WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %v", err)
	}
	info := extractErrorInfo(t, err)
	if info.GetReason() != string(contracts.ReasonArchiveWorktreeConflict) || info.GetDomain() != ErrorDomainVerdor || info.GetMetadata()["mount_alias"] != "conflict-repo" {
		t.Fatalf("unexpected error info: %+v", info)
	}

	_, err = srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{SessionId: "sess-child", Force: true})
	info = extractErrorInfo(t, err)
	if info.GetReason() != string(contracts.ReasonArchiveParentRequired) {
		t.Fatalf("expected ARCHIVE_PARENT_REQUIRED, got %+v", info)
	}

	logs := buf.String()
	for _, needle := range []string{
		"archive operation failed",
		"session_id=sess-conflict",
		"reason=ARCHIVE_WORKTREE_CONFLICT",
		"session_id=sess-child",
		"force=true",
		"reason=ARCHIVE_PARENT_REQUIRED",
	} {
		if !strings.Contains(logs, needle) {
			t.Fatalf("expected log output to contain %q, got:\n%s", needle, logs)
		}
	}
}
