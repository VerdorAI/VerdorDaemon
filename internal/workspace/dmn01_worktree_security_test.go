package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestCreateWorktree_RejectsOptionInjectionPathEscapeAndEnforces0700(t *testing.T) {
	ctx := context.Background()
	repo := initTempGitRepo(t)
	mgr := NewManager(WithDaemonDir(t.TempDir()))

	// 1. 拒绝以 '-' 开头、含空白或控制字符的 baseRef，阻断 Git 选项注入。
	for _, badBaseRef := range []string{
		"--orphan",
		"-f",
		"--detach",
		"HEAD --force",
		"HEAD\n--orphan",
		"HEAD\x00evil",
	} {
		if _, err := mgr.CreateWorktree(ctx, repo, "feat/safe-branch", badBaseRef, ""); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("CreateWorktree with bad baseRef %q must return ErrInvalidArgument, got %v", badBaseRef, err)
		}
	}

	// 2. 拒绝分支名含空白或控制字符。
	for _, badBranch := range []string{
		"feat space",
		"feat\tbranch",
		"feat\nbranch",
	} {
		if _, err := mgr.CreateWorktree(ctx, repo, badBranch, "", ""); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("CreateWorktree with bad branch %q must return ErrInvalidArgument, got %v", badBranch, err)
		}
	}

	// 3. 拒绝 targetPath 通过 `..`、宿主机外部任意目录或受管目录内软链逃逸越界。
	outsideDir := t.TempDir()
	for _, badTarget := range []string{
		"../../escape-wt",
		"../sibling-escape-wt",
		filepath.Join(outsideDir, "arbitrary-wt"),
	} {
		if _, err := mgr.CreateWorktree(ctx, repo, "feat/escape-check", "", badTarget); !errors.Is(err, contracts.ErrPermissionDenied) {
			t.Fatalf("CreateWorktree with escaping targetPath %q must return ErrPermissionDenied, got %v", badTarget, err)
		}
	}

	managedBase := filepath.Join(filepath.Dir(repo), ".verdor-worktrees")
	if err := os.MkdirAll(managedBase, 0o700); err != nil {
		t.Fatalf("mkdir managedBase: %v", err)
	}
	symlinkParent := filepath.Join(managedBase, "symlink-escape")
	if err := os.Symlink(outsideDir, symlinkParent); err == nil {
		if _, err := mgr.CreateWorktree(ctx, repo, "feat/symlink-escape", "", filepath.Join(symlinkParent, "wt")); !errors.Is(err, contracts.ErrPermissionDenied) {
			t.Fatalf("CreateWorktree through symlinked parent inside .verdor-worktrees must fail with ErrPermissionDenied, got %v", err)
		}
	}
	_ = os.RemoveAll(managedBase)

	// 4. 合法受管路径创建成功，且新建的 `.verdor-worktrees` 父目录权限严格为 0700（非 0755）。
	wt, err := mgr.CreateWorktree(ctx, repo, "feat/hardened-wt", "HEAD", "")
	if err != nil {
		t.Fatalf("CreateWorktree valid failed: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, statErr := os.Stat(filepath.Dir(wt.GetPath()))
		if statErr != nil {
			t.Fatalf("stat worktree parent dir: %v", statErr)
		}
		if perm := info.Mode().Perm(); perm != 0o700 {
			t.Fatalf("expected worktree parent dir perm 0700, got %04o", perm)
		}
	}
}
