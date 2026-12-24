package workspace

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

func archiveFixture(t *testing.T) (root, origin, wt string) {
	t.Helper()
	dir := t.TempDir()
	root = filepath.Join(dir, "archives")
	origin = filepath.Join(dir, "repo")
	wt = filepath.Join(dir, "feature")
	testGit(t, dir, "", "init", "-b", "main", origin)
	testGit(t, origin, "", "config", "user.name", "Test")
	testGit(t, origin, "", "config", "user.email", "test@example.invalid")
	archiveWrite(t, origin, "base", "base\n")
	archiveWrite(t, origin, "partial", "before\n")
	testGit(t, origin, "", "add", ".")
	testGit(t, origin, "", "commit", "-m", "initial")
	testGit(t, origin, "", "worktree", "add", "-b", "feat/archive-test", wt)
	return
}
func archiveWrite(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}
func archiveRead(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
func archiveCapture(t *testing.T, root, origin, wt string) *corev1.ArchiveGitMountSnapshot {
	t.Helper()
	m, err := CaptureArchiveMount(t.Context(), root, "sid", "primary", origin, wt)
	if err != nil || m == nil {
		t.Fatalf("capture: %v", err)
	}
	return m
}
func TestArchiveRoundTrip(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	ctx := t.Context()
	archiveWrite(t, wt, "base", "committed\n")
	testGit(t, wt, "", "commit", "-am", "first")
	archiveWrite(t, wt, "second", "second\n")
	testGit(t, wt, "", "add", ".")
	testGit(t, wt, "", "commit", "-m", "second")
	archiveWrite(t, wt, "partial", "staged\n")
	testGit(t, wt, "", "add", "partial")
	archiveWrite(t, wt, "partial", "unstaged\n")
	archiveWrite(t, wt, "second", "dirty\n")
	archiveWrite(t, wt, "-空 格", "\x00\x01\x02")
	archiveWrite(t, origin, "main", "latest\n")
	testGit(t, origin, "", "add", ".")
	testGit(t, origin, "", "commit", "-m", "main advances")
	status := testGit(t, wt, "", "status", "--porcelain")
	idx := testGit(t, wt, "", "rev-parse", "--git-path", "index")
	before := archiveRead(t, idx)
	m := archiveCapture(t, root, origin, wt)
	if archiveRead(t, idx) != before || testGit(t, wt, "", "status", "--porcelain") != status {
		t.Fatal("real index or status changed")
	}
	if m.AheadCount != 2 || m.BehindCount != 1 || !m.WasDirty || !m.IsWorktree || !m.HasCommittedPatch || !m.HasUncommittedPatch {
		t.Fatal(m)
	}
	if err := VerifyArchiveMount(ctx, root, "sid", m); err != nil {
		t.Fatal(err)
	}
	c, u, err := ReadArchivePatches(root, "sid", m)
	if err != nil || !strings.Contains(c, "committed") || !strings.Contains(u, "GIT binary patch") {
		t.Fatal(c, u, err)
	}
	// 仅销毁测试专用临时仓中的模拟工作树。
	testGit(t, origin, "", "worktree", "remove", "--force", wt)
	testGit(t, origin, "", "branch", "-D", "feat/archive-test")
	gc := func() {
		testGit(t, origin, "", "reflog", "expire", "--expire=now", "--all")
		testGit(t, origin, "", "gc", "--prune=now")
	}
	gc()
	if p, _, err := RestoreArchiveMount(ctx, root, "sid", m, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_ATTACH_MAIN_BRANCH_DIRECTLY, ""); err != nil || p != origin {
		t.Fatal(p, err)
	}
	check := func(mode corev1.ArchiveRecoveryMode) string {
		t.Helper()
		path, conflicts, err := RestoreArchiveMount(ctx, root, "sid", m, mode, "")
		if err != nil || len(conflicts) != 0 {
			t.Fatal(path, conflicts, err)
		}
		if testGit(t, path, "", "show", ":partial") != "staged" || archiveRead(t, filepath.Join(path, "partial")) != "unstaged\n" || archiveRead(t, filepath.Join(path, "-空 格")) != "\x00\x01\x02" || archiveRead(t, filepath.Join(path, "second")) != "dirty\n" || archiveRead(t, filepath.Join(path, "base")) != "committed\n" {
			t.Fatal("restored content mismatch")
		}
		return path
	}
	main := check(corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT)
	if testGit(t, main, "", "rev-parse", "HEAD") != m.MainHeadCommit {
		t.Fatal("wrong main base")
	}
	for _, ref := range []string{m.PinnedHeadRef, m.PinnedWorktreeRef} {
		testGit(t, origin, "", "update-ref", "-d", ref)
	}
	gc()
	exact := check(corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE)
	if got := testGit(t, exact, "", "status", "--porcelain"); got != status {
		t.Fatal(got, status)
	}
	if err = DeleteArchiveMount(ctx, root, "sid", m); err != nil {
		t.Fatal(err)
	}
}
func TestArchiveConflicts(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	archiveWrite(t, wt, "base", "feature\n")
	testGit(t, wt, "", "commit", "-am", "feature")
	archiveWrite(t, wt, "base", "dirty\n")
	archiveWrite(t, wt, "other", "untracked\n")
	m := archiveCapture(t, root, origin, wt)
	archiveWrite(t, origin, "base", "main\n")
	testGit(t, origin, "", "commit", "-am", "advance")
	p, names, err := RestoreArchiveMount(t.Context(), root, "sid", m, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT, "recover")
	if err != nil || !slices.Equal(names, []string{"base"}) {
		t.Fatal(p, names, err)
	}
	if !strings.Contains(archiveRead(t, filepath.Join(p, "base")), "<<<<<<<") || archiveRead(t, filepath.Join(p, "other")) != "untracked\n" {
		t.Fatal("missing markers or unrelated change")
	}
}
func TestArchiveStagedConflict(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	archiveWrite(t, wt, "partial", "staged\n")
	testGit(t, wt, "", "add", "partial")
	archiveWrite(t, wt, "partial", "dirty\n")
	archiveWrite(t, wt, "extra", "untracked\n")
	m := archiveCapture(t, root, origin, wt)
	archiveWrite(t, origin, "partial", "main\n")
	testGit(t, origin, "", "commit", "-am", "advance")
	p, names, err := RestoreArchiveMount(t.Context(), root, "sid", m, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT, "recover")
	if err != nil || !slices.Equal(names, []string{"partial"}) {
		t.Fatal(names, err)
	}
	if !strings.Contains(archiveRead(t, filepath.Join(p, "partial")), "<<<<<<<") || archiveRead(t, filepath.Join(p, "extra")) != "untracked\n" {
		t.Fatal("missing conflict or independent change")
	}
}

func TestArchivePatchLimitsAndPins(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	ctx := t.Context()
	archiveWrite(t, wt, "partial", "dirty\n")
	m := archiveCapture(t, root, origin, wt)
	id, err := archiveID("sid", m)
	if err != nil {
		t.Fatal(err)
	}
	patch := filepath.Join(root, "sid", "primary", id, "uncommitted.patch.gz")
	if st, e := os.Stat(patch); e != nil || st.Mode().Perm() != 0600 {
		t.Fatal("patch permissions", e)
	}
	if err = os.Remove(patch); err != nil {
		t.Fatal(err)
	}
	if VerifyArchiveMount(ctx, root, "sid", m) == nil {
		t.Fatal("missing patch")
	}
	p, _, err := RestoreArchiveMount(ctx, root, "sid", m, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE, "")
	if err != nil || archiveRead(t, filepath.Join(p, "partial")) != "dirty\n" {
		t.Fatal("pin fallback", err)
	}
	archiveWrite(t, wt, "big", strings.Repeat("a", archivePatchLimit))
	testGit(t, wt, "", "add", "big")
	if _, err = CaptureArchiveMount(ctx, root, "sid", "primary", origin, wt); err == nil || !strings.Contains(err.Error(), "16 MiB") {
		t.Fatal("expected bounded diff failure", err)
	}
	if testGit(t, origin, "", "rev-parse", m.PinnedHeadRef) != m.HeadCommit {
		t.Fatal("failed retry overwrote old pin")
	}
}

func TestArchiveDiscardSkipped(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	ctx := t.Context()
	archiveWrite(t, wt, ".gitignore", ".env\nprivate/\n")
	archiveWrite(t, wt, "large", strings.Repeat("x", archiveFileLimit+1))
	old := archiveCapture(t, root, origin, wt)
	m := archiveCapture(t, root, origin, wt)
	if old.PinnedHeadRef == m.PinnedHeadRef || old.PinnedWorktreeRef == m.PinnedWorktreeRef {
		t.Fatal("reused archive generation")
	}
	if err := DeleteArchiveMount(ctx, root, "sid", old); err != nil {
		t.Fatal(err)
	}
	verify := func() error { return VerifyArchiveMountDiscardSkipped(ctx, root, "sid", m) }
	if err := verify(); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(wt, "private"), 0700); err != nil {
		t.Fatal(err)
	}
	// BUG 0185 G6：.gitignore 明确忽略的常规构建产物与缓存豁免覆盖检查，未忽略的新增文件仍必须拦截。
	for _, ignored := range []string{".env", "private/secret"} {
		archiveWrite(t, wt, ignored, "ignored")
		if err := verify(); err != nil {
			t.Fatalf("expected gitignored %s to be allowed, got: %v", ignored, err)
		}
		if err := os.Remove(filepath.Join(wt, ignored)); err != nil {
			t.Fatal(err)
		}
	}
	archiveWrite(t, wt, "new", "unignored")
	if verify() == nil {
		t.Fatal("discarded unignored new file")
	}
	if err := os.Remove(filepath.Join(wt, "new")); err != nil {
		t.Fatal(err)
	}
	archiveWrite(t, wt, "large", strings.Repeat("y", archiveFileLimit+1))
	if verify() == nil {
		t.Fatal("same-size skipped edit")
	}
	archiveWrite(t, wt, "large", strings.Repeat("x", archiveFileLimit+1))
	archiveWrite(t, wt, "base", "changed\n")
	if verify() == nil {
		t.Fatal("tracked edit")
	}
}

func TestArchiveIgnoredBeforeCapture(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	ctx := t.Context()
	archiveWrite(t, wt, ".gitignore", "node_modules/\ndist/\n.DS_Store\n")
	if err := os.MkdirAll(filepath.Join(wt, "node_modules", "pkg"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(wt, "dist"), 0700); err != nil {
		t.Fatal(err)
	}
	archiveWrite(t, wt, "node_modules/pkg/index.js", "module.exports = 1;\n")
	archiveWrite(t, wt, "dist/app.js", "console.log(1);\n")
	archiveWrite(t, wt, ".DS_Store", "junk")
	m := archiveCapture(t, root, origin, wt)
	if err := VerifyArchiveMount(ctx, root, "sid", m); err != nil {
		t.Fatalf("expected gitignored build artifacts to pass VerifyArchiveMount, got: %v", err)
	}
	if err := VerifyArchiveMountDiscardSkipped(ctx, root, "sid", m); err != nil {
		t.Fatalf("expected gitignored build artifacts to pass VerifyArchiveMountDiscardSkipped, got: %v", err)
	}
	archiveWrite(t, wt, "untracked.txt", "must-block\n")
	if VerifyArchiveMount(ctx, root, "sid", m) == nil {
		t.Fatal("expected unignored untracked file to block VerifyArchiveMount")
	}
}

func TestArchiveGuards(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	ctx := t.Context()
	plain := t.TempDir()
	if m, err := CaptureArchiveMount(ctx, root, "sid", "primary", plain, plain); m != nil || err != nil {
		t.Fatal(m, err)
	}
	if _, err := CaptureArchiveMount(ctx, root, "../bad", "primary", origin, wt); err == nil {
		t.Fatal("unsafe ID")
	}
	clean := archiveCapture(t, root, origin, wt)
	if err := VerifyArchiveMount(ctx, root, "sid", clean); err != nil {
		t.Fatal(err)
	}
	archiveWrite(t, wt, "large", strings.Repeat("x", archiveFileLimit+1))
	large := archiveCapture(t, root, origin, wt)
	if !slices.Equal(large.SkippedLargeFiles, []string{"large"}) || VerifyArchiveMount(ctx, root, "sid", large) == nil || VerifyArchiveMount(ctx, root, "sid", clean) == nil {
		t.Fatal("did not block skipped files or drift")
	}
	if err := os.Remove(filepath.Join(wt, "large")); err != nil {
		t.Fatal(err)
	}
	if err := DeleteArchiveMount(ctx, root, "sid", large); err != nil {
		t.Fatal(err)
	}
	if err := DeleteArchiveMount(ctx, root, "sid", large); err != nil {
		t.Fatal(err)
	}
	if err := VerifyArchiveMount(ctx, root, "sid", clean); err != nil {
		t.Fatal(err)
	}
	archiveWrite(t, wt, "partial", "staged\n")
	testGit(t, wt, "", "add", ".")
	archiveWrite(t, wt, "partial", "before\n")
	m := archiveCapture(t, root, origin, wt)
	testGit(t, wt, "", "reset", "--", "partial")
	if VerifyArchiveMount(ctx, root, "sid", m) == nil {
		t.Fatal("missed index-only drift")
	}
	bad := proto.Clone(m).(*corev1.ArchiveGitMountSnapshot)
	bad.PinnedHeadRef = "refs/heads/main"
	if DeleteArchiveMount(ctx, root, "sid", bad) == nil {
		t.Fatal("foreign ref")
	}
	id, err := archiveID("sid", clean)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "sid", "primary", id)
	archiveWrite(t, dir, archiveNames[0], "corrupt")
	if VerifyArchiveMount(ctx, root, "sid", clean) == nil {
		t.Fatal("corrupt patch")
	}
	if _, _, err = ReadArchivePatches(root, "sid", clean); err == nil {
		t.Fatal("corrupt patch accepted")
	}
	if err = os.Rename(dir, dir+".old"); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(dir+".old", dir); err != nil {
		t.Fatal(err)
	}
	if DeleteArchiveMount(ctx, root, "sid", clean) == nil {
		t.Fatal("symlink cleanup")
	}
}
