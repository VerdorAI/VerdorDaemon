package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestBug0162CaptureArchiveSkipsNestedRepoAndSymlink(t *testing.T) {
	root, origin, wt := archiveFixture(t)
	ctx := t.Context()

	// 在直挂主仓与独立 Worktree 中同时构造未跟踪嵌套 Git 仓库、符号链接与普通改动文件。
	for _, dir := range []string{origin, wt} {
		nested := filepath.Join(dir, "reports", ".miaoda-app_test")
		if err := os.MkdirAll(nested, 0o700); err != nil {
			t.Fatal(err)
		}
		testGit(t, nested, "", "init", "-b", "main")
		archiveWrite(t, nested, "app.txt", "nested\n")
		if err := os.Symlink(filepath.Join(dir, "base"), filepath.Join(dir, "sym-link")); err != nil {
			t.Fatal(err)
		}
		archiveWrite(t, dir, "regular.txt", "kept\n")
	}

	// 1. 直挂主仓（is_worktree=false）归档应成功，记录跳过项且不触碰工作区任何文件。
	mainSnap, err := CaptureArchiveMount(ctx, root, "sid-main", "primary", origin, origin)
	if err != nil {
		t.Fatalf("expected direct main repo archive to succeed, got: %v", err)
	}
	if mainSnap.IsWorktree {
		t.Fatal("expected IsWorktree=false for main repo")
	}
	if !mainSnap.WasDirty {
		t.Fatal("expected WasDirty=true when skipped entries exist")
	}
	if !slices.Contains(mainSnap.SkippedLargeFiles, "reports/.miaoda-app_test/") {
		t.Fatalf("expected nested repo to be recorded in SkippedLargeFiles, got %v", mainSnap.SkippedLargeFiles)
	}
	if !slices.Contains(mainSnap.SkippedLargeFiles, "sym-link") {
		t.Fatalf("expected symlink to be recorded in SkippedLargeFiles, got %v", mainSnap.SkippedLargeFiles)
	}
	if got := archiveRead(t, filepath.Join(origin, "reports", ".miaoda-app_test", "app.txt")); got != "nested\n" {
		t.Fatalf("nested repo modified or deleted: %q", got)
	}
	_, dirtyPatch, err := ReadArchivePatches(root, "sid-main", mainSnap)
	if err != nil || dirtyPatch == "" {
		t.Fatalf("expected regular untracked file patch to be saved, patch=%q err=%v", dirtyPatch, err)
	}

	// 2. 独立 Worktree 归档成功，但无论是常规 Verify 还是 ForceDiscardSkipped 都必须阻止静默回收。
	wtSnap, err := CaptureArchiveMount(ctx, root, "sid-wt", "primary", origin, wt)
	if err != nil {
		t.Fatalf("expected worktree archive to succeed, got: %v", err)
	}
	if err := VerifyArchiveMount(ctx, root, "sid-wt", wtSnap); err == nil {
		t.Fatal("expected VerifyArchiveMount to block worktree reclaim with nested repo and symlink")
	}
	if err := VerifyArchiveMountDiscardSkipped(ctx, root, "sid-wt", wtSnap); err == nil {
		t.Fatal("expected VerifyArchiveMountDiscardSkipped to block discarding nested repo and symlink")
	}
}

func TestBug0162CaptureArchiveTypedErrors(t *testing.T) {
	root, origin, _ := archiveFixture(t)

	missing := filepath.Join(t.TempDir(), "does-not-exist")
	_, err := CaptureArchiveMount(t.Context(), root, "sid-miss", "primary", origin, missing)
	var snapErr *ArchiveSnapshotError
	if !errors.As(err, &snapErr) || snapErr.Kind != ArchiveErrMissingDir {
		t.Fatalf("expected ArchiveErrMissingDir, got %v", err)
	}

	expiredCtx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	_, err = CaptureArchiveMount(expiredCtx, root, "sid-timeout", "primary", origin, origin)
	if !errors.As(err, &snapErr) || snapErr.Kind != ArchiveErrTimeout {
		t.Fatalf("expected ArchiveErrTimeout, got %v", err)
	}
}
