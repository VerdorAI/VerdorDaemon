package workspace

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
)

func TestArchiveV2GitignoreBuildArtifactsExemptAndUnignoredBlocked(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	ctx := t.Context()

	archiveWrite(t, wt, ".gitignore", "node_modules/\ndist/\ntarget/\n.DS_Store\n")
	testGit(t, wt, "", "add", ".gitignore")
	testGit(t, wt, "", "commit", "-m", "add gitignore")

	if err := os.MkdirAll(filepath.Join(wt, "node_modules", "pkg"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(wt, "dist"), 0o700); err != nil {
		t.Fatal(err)
	}
	// 忽略目录内含超大文件时也不得误判为脏文件或大文件风险。
	archiveWrite(t, wt, "node_modules/pkg/index.js", strings.Repeat("x", archiveFileLimit+1024))
	archiveWrite(t, wt, "dist/app.js", "console.log('ok');\n")
	archiveWrite(t, wt, ".DS_Store", "finder")

	readiness := InspectWorktreeReadiness(ctx, origin, wt)
	if !readiness.CanSnapshot || readiness.IsDirty || readiness.RiskReasonCode != "" || len(readiness.SkippedEntries) != 0 {
		t.Fatalf("gitignored artifacts should not mark dirty or risk: %+v", readiness)
	}

	captured, err := CaptureArchiveRepo(ctx, origin, wt)
	if err != nil || captured == nil {
		t.Fatalf("CaptureArchiveRepo failed: %v", err)
	}
	snap, err := captured.Materialize(ctx, root, "sid-g6", "primary")
	if err != nil {
		t.Fatalf("Materialize failed: %v", err)
	}
	if err := VerifyArchiveMount(ctx, root, "sid-g6", snap); err != nil {
		t.Fatalf("VerifyArchiveMount should exempt gitignored build artifacts, got: %v", err)
	}

	archiveWrite(t, wt, "unsaved.go", "package main\n")
	if err := VerifyArchiveMount(ctx, root, "sid-g6", snap); err == nil {
		t.Fatal("expected unignored untracked file to block VerifyArchiveMount")
	}
}

func TestArchiveV2MergeConflictDetection(t *testing.T) {
	_, origin, wt := archiveFixture(t)
	ctx := t.Context()

	archiveWrite(t, origin, "base", "main-side\n")
	testGit(t, origin, "", "commit", "-am", "main edit")
	archiveWrite(t, wt, "base", "feature-side\n")
	testGit(t, wt, "", "commit", "-am", "feature edit")

	if out, err := exec.Command("git", "-C", wt, "merge", "main").CombinedOutput(); err == nil {
		t.Fatalf("expected merge conflict, got success: %s", string(out))
	}

	readiness := InspectWorktreeReadiness(ctx, origin, wt)
	if readiness.CanSnapshot || readiness.RiskReasonCode != "MERGE_CONFLICT" || !readiness.IsDirty {
		t.Fatalf("expected MERGE_CONFLICT readiness, got: %+v", readiness)
	}

	_, err := CaptureArchiveRepo(ctx, origin, wt)
	var snapErr *ArchiveSnapshotError
	if !errors.As(err, &snapErr) || snapErr.Kind != ArchiveErrMergeConflict || snapErr.Kind.ErrorReason() != contracts.ReasonArchiveWorktreeConflict {
		t.Fatalf("expected ArchiveErrMergeConflict, got: %v", err)
	}
}

func TestArchiveV2UnbornHeadDetection(t *testing.T) {
	ctx := t.Context()
	emptyRepo := filepath.Join(t.TempDir(), "empty")
	testGit(t, filepath.Dir(emptyRepo), "", "init", "-b", "main", emptyRepo)
	archiveWrite(t, emptyRepo, "draft.txt", "hello\n")

	readiness := InspectWorktreeReadiness(ctx, emptyRepo, emptyRepo)
	if readiness.CanSnapshot || readiness.RiskReasonCode != "UNBORN_HEAD" || readiness.WorktreeBranch != "main" {
		t.Fatalf("expected UNBORN_HEAD readiness, got: %+v", readiness)
	}
	var snapErr *ArchiveSnapshotError
	if _, err := CaptureArchiveRepo(ctx, emptyRepo, emptyRepo); !errors.As(err, &snapErr) || snapErr.Kind != ArchiveErrUnbornHead || snapErr.Kind.ErrorReason() != contracts.ReasonArchiveWorktreeUnbornHead {
		t.Fatalf("expected ArchiveErrUnbornHead, got: %v", err)
	}

	// 同时验证独立孤儿空分支工作树（git worktree add --orphan）。
	_, origin, _ := archiveFixture(t)
	orphanWT := filepath.Join(filepath.Dir(origin), "orphan-unborn")
	testGit(t, origin, "", "worktree", "add", "--orphan", "-b", "feat/unborn", orphanWT)
	if wtRes := InspectWorktreeReadiness(ctx, origin, orphanWT); wtRes.CanSnapshot || wtRes.RiskReasonCode != "UNBORN_HEAD" {
		t.Fatalf("expected UNBORN_HEAD for orphan worktree, got: %+v", wtRes)
	}
	if _, err := CaptureArchiveRepo(ctx, origin, orphanWT); !errors.As(err, &snapErr) || snapErr.Kind != ArchiveErrUnbornHead {
		t.Fatalf("expected ArchiveErrUnbornHead for orphan worktree, got: %v", err)
	}
}

func TestArchiveV2OrphanBranchWithoutCommonAncestor(t *testing.T) {
	root, origin, _ := archiveFixture(t)
	ctx := t.Context()

	orphanWT := filepath.Join(filepath.Dir(origin), "orphan-wt")
	testGit(t, origin, "", "worktree", "add", "--orphan", "-b", "feat/orphan", orphanWT)
	archiveWrite(t, orphanWT, "orphan.txt", "rootless commit\n")
	testGit(t, orphanWT, "", "add", "orphan.txt")
	testGit(t, orphanWT, "", "commit", "-m", "orphan initial")
	archiveWrite(t, orphanWT, "dirty.txt", "uncommitted\n")

	if res := InspectWorktreeReadiness(ctx, origin, orphanWT); !res.CanSnapshot || res.RiskReasonCode != "" || res.WorktreeBranch != "feat/orphan" {
		t.Fatalf("expected orphan branch with commit to be snapshotable, got: %+v", res)
	}
	captured, err := CaptureArchiveRepo(ctx, origin, orphanWT)
	if err != nil || captured == nil {
		t.Fatalf("expected orphan branch capture to succeed, got: %v", err)
	}
	snap, err := captured.Materialize(ctx, root, "sid-orphan", "primary")
	if err != nil {
		t.Fatalf("Materialize orphan failed: %v", err)
	}
	if snap.MergeBaseCommit != "" || snap.HasCommittedPatch || !snap.HasUncommittedPatch || snap.AheadCount < 1 {
		t.Fatalf("unexpected orphan snapshot fields: %+v", snap)
	}
	if err := VerifyArchiveMount(ctx, root, "sid-orphan", snap); err != nil {
		t.Fatalf("VerifyArchiveMount orphan failed: %v", err)
	}
}

func TestArchiveV2InspectWorktreeRisksAndMissingDir(t *testing.T) {
	_, origin, wt := archiveFixture(t)
	ctx := t.Context()

	// 1. 目录已缺失 -> DirMissing=true, MISSING_DIR。
	missRes := InspectWorktreeReadiness(ctx, origin, filepath.Join(t.TempDir(), "gone"))
	if !missRes.DirMissing || missRes.CanSnapshot || missRes.RiskReasonCode != "MISSING_DIR" || missRes.MainBranch != "main" {
		t.Fatalf("expected MISSING_DIR readiness, got: %+v", missRes)
	}

	// 2. 超 2 MiB 未跟踪大文件 -> SKIPPED_LARGE_FILES。
	archiveWrite(t, wt, "huge.bin", strings.Repeat("z", archiveFileLimit+10))
	if res := InspectWorktreeReadiness(ctx, origin, wt); res.CanSnapshot || res.RiskReasonCode != "SKIPPED_LARGE_FILES" || !slices.Contains(res.SkippedEntries, "huge.bin") {
		t.Fatalf("expected SKIPPED_LARGE_FILES, got: %+v", res)
	}
	_ = os.Remove(filepath.Join(wt, "huge.bin"))

	// 3. 符号链接 -> UNSUPPORTED_FILE。
	if err := os.Symlink(filepath.Join(wt, "base"), filepath.Join(wt, "sym")); err != nil {
		t.Fatal(err)
	}
	if res := InspectWorktreeReadiness(ctx, origin, wt); res.CanSnapshot || res.RiskReasonCode != "UNSUPPORTED_FILE" || !slices.Contains(res.SkippedEntries, "sym") {
		t.Fatalf("expected UNSUPPORTED_FILE, got: %+v", res)
	}
	_ = os.Remove(filepath.Join(wt, "sym"))

	// 4. 嵌套仓库 -> NESTED_REPO。
	nested := filepath.Join(wt, "subrepo")
	if err := os.MkdirAll(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	testGit(t, nested, "", "init", "-b", "main")
	if res := InspectWorktreeReadiness(ctx, origin, wt); res.CanSnapshot || res.RiskReasonCode != "NESTED_REPO" || !slices.Contains(res.SkippedEntries, "subrepo/") {
		t.Fatalf("expected NESTED_REPO, got: %+v", res)
	}
	_ = os.RemoveAll(nested)

	// 5. > 16 MiB 补丁 -> PATCH_TOO_LARGE。
	archiveWrite(t, wt, "giant.txt", strings.Repeat("a", archivePatchLimit+1024))
	testGit(t, wt, "", "add", "giant.txt")
	if res := InspectWorktreeReadiness(ctx, origin, wt); res.CanSnapshot || res.RiskReasonCode != "PATCH_TOO_LARGE" {
		t.Fatalf("expected PATCH_TOO_LARGE, got: %+v", res)
	}
}

func TestArchiveV2InspectMainRepoStatus(t *testing.T) {
	_, origin, _ := archiveFixture(t)
	ctx := t.Context()

	if clean := InspectMainRepoStatus(ctx, origin); clean.StatusUnavailable || clean.IsDirty || clean.CurrentBranch != "main" || clean.ChangedFileCount != 0 || clean.UntrackedFileCount != 0 {
		t.Fatalf("expected clean main repo status, got: %+v", clean)
	}

	archiveWrite(t, origin, ".gitignore", "dist/\n")
	testGit(t, origin, "", "add", ".gitignore")
	testGit(t, origin, "", "commit", "-m", "ignore dist")
	if err := os.MkdirAll(filepath.Join(origin, "dist"), 0o700); err != nil {
		t.Fatal(err)
	}
	archiveWrite(t, origin, "dist/bundle.js", "ignored\n")
	archiveWrite(t, origin, "base", "modified\n")
	archiveWrite(t, origin, "u1.txt", "u1\n")
	archiveWrite(t, origin, "u2.txt", "u2\n")

	if dirty := InspectMainRepoStatus(ctx, origin); dirty.StatusUnavailable || !dirty.IsDirty || dirty.CurrentBranch != "main" || dirty.ChangedFileCount != 1 || dirty.UntrackedFileCount != 2 {
		t.Fatalf("expected dirty main repo (1 changed, 2 untracked), got: %+v", dirty)
	}
	if missing := InspectMainRepoStatus(ctx, filepath.Join(t.TempDir(), "not-exist")); !missing.StatusUnavailable || missing.IsDirty {
		t.Fatalf("expected StatusUnavailable for missing dir, got: %+v", missing)
	}
	if plain := InspectMainRepoStatus(ctx, t.TempDir()); !plain.StatusUnavailable || plain.IsDirty {
		t.Fatalf("expected StatusUnavailable for non-git dir, got: %+v", plain)
	}
}

func TestArchiveV2StderrCaptureRedactionAndBounds(t *testing.T) {
	_, origin, _ := archiveFixture(t)
	g := archiveGit{ctx: t.Context(), dir: origin}

	secret := "sk-ant-secret1234567890"
	hugeRef := secret + "-" + strings.Repeat("x", 6000)
	_, err := g.run("", "show", hugeRef)
	var snapErr *ArchiveSnapshotError
	if !errors.As(err, &snapErr) || snapErr.Kind != ArchiveErrFailed {
		t.Fatalf("expected ArchiveSnapshotError(failed), got: %T %v", err, err)
	}
	if snapErr.Detail == "" || !strings.Contains(snapErr.Detail, redact.Placeholder) {
		t.Fatalf("expected non-empty redacted stderr detail, got: %q", snapErr.Detail)
	}
	if strings.Contains(snapErr.Detail, secret) || strings.Contains(err.Error(), secret) {
		t.Fatalf("secret leaked in error detail: %q", snapErr.Detail)
	}
	if len(snapErr.Detail) > archiveStderrLimit {
		t.Fatalf("stderr detail exceeded 4 KiB bound: %d", len(snapErr.Detail))
	}
}

func TestArchiveV2NonUTF8CommitSubjectAndFileRaceTolerance(t *testing.T) {
	_, origin, wt := archiveFixture(t)
	ctx := t.Context()

	// 1. 构造 git show 原样输出非法 UTF-8 字节的 commit 对象，验证清洗为合法 UTF-8 且不阻断归档。
	head := testGit(t, wt, "", "rev-parse", "HEAD")
	tree := testGit(t, wt, "", "rev-parse", "HEAD^{tree}")
	rawCommit := "tree " + tree + "\nparent " + head + "\nauthor Test <t@example.invalid> 1700000000 +0000\ncommitter Test <t@example.invalid> 1700000000 +0000\nencoding x-unknown\n\nfix: bad-\xff\xfe-subject\n"
	badCommit := testGit(t, wt, rawCommit, "hash-object", "-t", "commit", "-w", "--stdin")
	testGit(t, wt, "", "update-ref", "HEAD", badCommit)

	captured, err := CaptureArchiveRepo(ctx, origin, wt)
	if err != nil || captured == nil {
		t.Fatalf("expected non-UTF-8 commit subject capture to succeed, got: %v", err)
	}
	if !utf8.ValidString(captured.template.HeadCommitSubject) || !strings.Contains(captured.template.HeadCommitSubject, "fix: bad-?-subject") {
		t.Fatalf("expected sanitized valid UTF-8 subject, got: %q", captured.template.HeadCommitSubject)
	}

	// 2. 构造 ls-files 到 git add 之间的未跟踪文件消失竞态，同时保留已跟踪文件删除。
	archiveWrite(t, wt, "vanishing.tmp", "temp\n")
	archiveWrite(t, wt, "kept.txt", "stay\n")
	if err := os.Remove(filepath.Join(wt, "partial")); err != nil {
		t.Fatal(err)
	}
	g := archiveGit{
		ctx: ctx,
		dir: wt,
		beforeAddHook: func() {
			_ = os.Remove(filepath.Join(wt, "vanishing.tmp"))
		},
	}
	_, gitDir, err := g.layout()
	if err != nil {
		t.Fatal(err)
	}
	state, err := g.state(gitDir)
	if err != nil {
		t.Fatalf("expected race tolerance to recover from vanishing untracked file, got: %v", err)
	}
	treeFiles, err := g.git("ls-tree", "-r", "--name-only", state.Work)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(treeFiles, "kept.txt") || strings.Contains(treeFiles, "vanishing.tmp") || strings.Contains(treeFiles, "partial") {
		t.Fatalf("unexpected work tree files after race recovery: %q", treeFiles)
	}
}

func TestArchiveV2RestoreExpiredAndSnapshotlessWorktreeOnMain(t *testing.T) {
	root, origin, _ := archiveFixture(t)
	ctx := t.Context()

	archiveWrite(t, origin, "latest.txt", "fresh-main\n")
	testGit(t, origin, "", "add", "latest.txt")
	testGit(t, origin, "", "commit", "-m", "main latest")
	latestHead := testGit(t, origin, "", "rev-parse", "HEAD")

	cases := []struct {
		name  string
		mount *corev1.ArchiveGitMountSnapshot
	}{
		{
			name: "removed_without_snapshot",
			mount: &corev1.ArchiveGitMountSnapshot{
				MountKey:             "primary",
				OriginRootPath:       origin,
				CapturedTargetPath:   filepath.Join(t.TempDir(), "removed-wt"),
				IsWorktree:           true,
				MainBranch:           "main",
				CurrentWorktreeState: corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_REMOVED_WITHOUT_SNAPSHOT,
				SnapshotSkipReason:   "FORCE_REMOVED",
			},
		},
		{
			name: "snapshot_expired",
			mount: &corev1.ArchiveGitMountSnapshot{
				MountKey:             "primary",
				OriginRootPath:       origin,
				CapturedTargetPath:   filepath.Join(t.TempDir(), "expired-wt"),
				IsWorktree:           true,
				MainBranch:           "main",
				CurrentWorktreeState: corev1.ArchiveWorktreeState_ARCHIVE_WORKTREE_STATE_SNAPSHOT_EXPIRED,
				PinnedHeadRef:        "refs/verdor/archives/sid/primary/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef/head",
				SnapshotPurgedUnixMs: 1700000000000,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := RestoreArchiveMount(ctx, root, "sid", tc.mount, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE, "")
			var ce *contracts.CodedError
			if !errors.Is(err, contracts.ErrPreconditionFailed) || !errors.As(err, &ce) || ce.Reason != contracts.ReasonArchiveSnapshotExpired {
				t.Fatalf("expected ErrPreconditionFailed + ARCHIVE_SNAPSHOT_EXPIRED, got: %v", err)
			}

			newPath, conflicts, err := RestoreArchiveMount(ctx, root, "sid", tc.mount, corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT, "")
			if err != nil || len(conflicts) != 0 {
				t.Fatalf("expected clean recreate on main to succeed, path=%q conflicts=%v err=%v", newPath, conflicts, err)
			}
			if got := testGit(t, newPath, "", "rev-parse", "HEAD"); got != latestHead {
				t.Fatalf("expected restored worktree HEAD=%s, got=%s", latestHead, got)
			}
			if got := archiveRead(t, filepath.Join(newPath, "latest.txt")); got != "fresh-main\n" {
				t.Fatalf("expected latest main content, got: %q", got)
			}
		})
	}
}

func TestArchiveV2ForceRemoveAbnormalWorktrees(t *testing.T) {
	_, origin, _ := archiveFixture(t)
	ctx := t.Context()
	mgr := NewManager()

	// 1. 合并冲突态 + 锁定工作树 -> RemoveWorktree(force=true) 稳定清理。
	conflictWT := filepath.Join(filepath.Dir(origin), "wt-conflict")
	testGit(t, origin, "", "worktree", "add", "-b", "feat/force-conflict", conflictWT)
	archiveWrite(t, origin, "base", "main-c\n")
	testGit(t, origin, "", "commit", "-am", "main-c")
	archiveWrite(t, conflictWT, "base", "wt-c\n")
	testGit(t, conflictWT, "", "commit", "-am", "wt-c")
	_ = exec.Command("git", "-C", conflictWT, "merge", "main").Run()
	testGit(t, origin, "", "worktree", "lock", conflictWT)

	if err := mgr.RemoveWorktree(ctx, origin, conflictWT, true); err != nil {
		t.Fatalf("force remove locked conflicted worktree failed: %v", err)
	}
	if _, err := os.Stat(conflictWT); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected conflictWT removed, stat err=%v", err)
	}

	// 2. 空仓 Unborn HEAD + 嵌套仓库 -> RemoveWorktree(force=true) 稳定清理。
	unbornWT := filepath.Join(filepath.Dir(origin), "wt-unborn")
	testGit(t, origin, "", "worktree", "add", "--orphan", "-b", "feat/force-unborn", unbornWT)
	nested := filepath.Join(unbornWT, "nested")
	if err := os.MkdirAll(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	testGit(t, nested, "", "init", "-b", "main")
	archiveWrite(t, nested, "a.txt", "nested\n")

	if err := mgr.RemoveWorktree(ctx, origin, unbornWT, true); err != nil {
		t.Fatalf("force remove unborn+nested worktree failed: %v", err)
	}
	if _, err := os.Stat(unbornWT); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected unbornWT removed, stat err=%v", err)
	}

	// 3. 主仓依然严格禁止移除。
	if err := mgr.RemoveWorktree(ctx, origin, origin, true); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when force removing main repo, got: %v", err)
	}
}
