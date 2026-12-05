package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestWatchWorkspaceDirsDebouncesAndReplaces(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	root := initTempGitRepo(t)
	notices := make(chan *corev1.WorkspaceFsChangedNotice, 16)
	m.SetNoticePublisher(func(notice *corev1.WorkspaceFsChangedNotice) { notices <- notice })
	watch, err := m.WatchWorkspaceDirs(ctx, root, []string{".", "internal", "internal"}, true)
	if err != nil || watch.GetWatchedCount() != 3 || watch.GetTruncated() {
		t.Fatalf("watch setup: %v, %v", watch, err)
	}

	start := time.Now()
	writeFixture(t, root, "root.txt", []byte("root changed"))
	writeFixture(t, root, "internal/first.txt", []byte("first nested change"))
	writeFixture(t, root, "internal/second.txt", []byte("second nested change"))
	writeFixture(t, root, ".git/ORIG_HEAD", []byte("orig head changed"))
	notice := nextWorkspaceNotice(t, notices)
	if time.Since(start) < 140*time.Millisecond || notice.GetWorkspaceRoot() != root ||
		!slices.Equal(notice.GetChangedDirs(), []string{".", "internal"}) || !notice.GetGitChanged() {
		t.Fatalf("debounced notice: %v", notice)
	}

	watch, err = m.WatchWorkspaceDirs(ctx, root, []string{"internal/service"}, false)
	if err != nil || watch.GetWatchedCount() != 1 {
		t.Fatalf("watch replacement: %v, %v", watch, err)
	}
	writeFixture(t, root, "root.txt", []byte("no longer watched"))
	writeFixture(t, root, ".git/MERGE_HEAD", []byte("no longer watched"))
	writeFixture(t, root, "internal/service/auth.go", []byte("package service\n// file changed\n"))
	notice = nextWorkspaceNotice(t, notices)
	if !slices.Equal(notice.GetChangedDirs(), []string{"internal/service"}) || notice.GetGitChanged() {
		t.Fatalf("replacement notice: %v", notice)
	}
}

func TestWatchWorkspaceDirsDoesNotFollowChildSymlinks(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() { _ = m.Close() })
	root, outside := t.TempDir(), t.TempDir()
	writeFixture(t, outside, "secret.txt", []byte("outside workspace"))
	if err := os.Symlink(filepath.Join(outside, "secret.txt"), filepath.Join(root, "link.txt")); err != nil {
		t.Fatal(err)
	}
	notices := make(chan *corev1.WorkspaceFsChangedNotice, 4)
	m.SetNoticePublisher(func(notice *corev1.WorkspaceFsChangedNotice) { notices <- notice })
	if _, err := m.WatchWorkspaceDirs(ctx, root, []string{"."}, false); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, outside, "secret.txt", []byte("outside edit"))
	select {
	case notice := <-notices:
		t.Fatalf("outside file triggered a notice: %v", notice)
	case <-time.After(350 * time.Millisecond):
	}
}

func TestWatchWorkspaceDirsLimitAndClose(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() { _ = m.Close() })
	root := t.TempDir()
	dirs := make([]string, 257)
	for i := range dirs {
		dirs[i] = fmt.Sprintf("dir-%03d", i)
		if err := os.Mkdir(filepath.Join(root, dirs[i]), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(root, "outside")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.WatchWorkspaceDirs(ctx, root, []string{"outside"}, false); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("watch escaping symlink: %v", err)
	}
	watch, err := m.WatchWorkspaceDirs(ctx, root, dirs, false)
	if err != nil || watch.GetWatchedCount() != 256 || !watch.GetTruncated() {
		t.Fatalf("watch limit: %v, %v", watch, err)
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		for range 10 {
			m.SetNoticePublisher(nil)
			_, err := m.WatchWorkspaceDirs(ctx, root, []string{dirs[0]}, false)
			if err != nil && !errors.Is(err, contracts.ErrPreconditionFailed) {
				t.Errorf("concurrent watch: %v", err)
			}
		}
	})
	for range 2 {
		wg.Go(func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if _, err := m.WatchWorkspaceDirs(ctx, root, []string{dirs[0]}, false); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("watch after close: %v", err)
	}
}

func TestWatchWorkspaceDirsIgnoresReadOnlyGitStatus(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() { _ = m.Close() })

	root := initTempGitRepo(t)
	notices := make(chan *corev1.WorkspaceFsChangedNotice, 16)
	m.SetNoticePublisher(func(notice *corev1.WorkspaceFsChangedNotice) { notices <- notice })
	if _, err := m.WatchWorkspaceDirs(ctx, root, []string{"."}, true); err != nil {
		t.Fatalf("watch setup: %v", err)
	}

	// 反复执行只读 Git 状态、目录列举与 Worktree 查询，不得触发任何文件系统变更通知。
	for range 3 {
		if _, err := m.GitStatus(ctx, root); err != nil {
			t.Fatalf("GitStatus: %v", err)
		}
		if _, err := m.ListDirectory(ctx, root, "", true); err != nil {
			t.Fatalf("ListDirectory: %v", err)
		}
		if _, err := m.IsDirty(ctx, root); err != nil {
			t.Fatalf("IsDirty: %v", err)
		}
		if _, err := m.ListWorktrees(ctx, root); err != nil {
			t.Fatalf("ListWorktrees: %v", err)
		}
	}

	select {
	case notice := <-notices:
		t.Fatalf("read-only git/list queries unexpectedly triggered workspace notice: %v", notice)
	case <-time.After(400 * time.Millisecond):
	}

	// 真实写入文件后仍应正常推送通知。
	writeFixture(t, root, "real-change.txt", []byte("modified"))
	notice := nextWorkspaceNotice(t, notices)
	if !slices.Equal(notice.GetChangedDirs(), []string{"."}) || !notice.GetGitChanged() {
		t.Fatalf("expected root dir + git notice after real write, got: %v", notice)
	}
}

func TestWatchWorkspaceDirsWorktreeAndRefsChanges(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() { _ = m.Close() })

	mainRoot := initTempGitRepo(t)
	wtInfo, err := m.CreateWorktree(ctx, mainRoot, "feat/watch-wt", "", "")
	if err != nil {
		t.Fatalf("CreateWorktree: %v", err)
	}
	wtRoot := wtInfo.GetPath()

	notices := make(chan *corev1.WorkspaceFsChangedNotice, 16)
	m.SetNoticePublisher(func(notice *corev1.WorkspaceFsChangedNotice) { notices <- notice })
	if _, err := m.WatchWorkspaceDirs(ctx, wtRoot, []string{"."}, true); err != nil {
		t.Fatalf("WatchWorkspaceDirs(worktree): %v", err)
	}

	// 验证只读查询不会触发自激通知。
	if _, err := m.GitStatus(ctx, wtRoot); err != nil {
		t.Fatalf("GitStatus(worktree): %v", err)
	}
	if _, err := m.ListWorktrees(ctx, wtRoot); err != nil {
		t.Fatalf("ListWorktrees(worktree): %v", err)
	}
	select {
	case unexpected := <-notices:
		t.Fatalf("read-only worktree queries triggered unexpected notice: %v", unexpected)
	case <-time.After(350 * time.Millisecond):
	}

	// 在 worktree 中暂存并提交，触发外部 gitdir 与 commondir/refs/heads 变更。
	writeFixture(t, wtRoot, "wt-change.txt", []byte("worktree edit\n"))
	notice := nextWorkspaceNotice(t, notices)
	if !notice.GetGitChanged() {
		t.Fatalf("expected GitChanged=true for worktree edit, got: %v", notice)
	}

	// 验证提交后 GitStatus 缓存及时刷新。
	if _, err := m.StageWorkspaceFiles(ctx, wtRoot, []string{"wt-change.txt"}, false); err != nil {
		t.Fatalf("StageWorkspaceFiles: %v", err)
	}
	if _, status, err := m.CommitWorkspaceChanges(ctx, wtRoot, "test commit in worktree", false); err != nil {
		t.Fatalf("CommitWorkspaceChanges: %v", err)
	} else if len(status.GetChanges()) != 0 {
		t.Fatalf("expected clean status after commit, got: %v", status.GetChanges())
	}
}

func TestGitStatusAndWorktreesConcurrentSingleflight(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() { _ = m.Close() })

	root := initTempGitRepo(t)
	if _, err := m.CreateWorktree(ctx, root, "feat/wt-a", "", ""); err != nil {
		t.Fatalf("CreateWorktree A: %v", err)
	}
	if _, err := m.CreateWorktree(ctx, root, "feat/wt-b", "", ""); err != nil {
		t.Fatalf("CreateWorktree B: %v", err)
	}
	if _, err := m.WatchWorkspaceDirs(ctx, root, []string{"."}, true); err != nil {
		t.Fatalf("WatchWorkspaceDirs: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 6 {
		wg.Go(func() {
			st, err := m.GitStatus(ctx, root)
			if err != nil {
				errs <- err
				return
			}
			if !st.GetIsGitRepo() {
				errs <- errors.New("expected git repo")
			}
		})
		wg.Go(func() {
			wts, err := m.ListWorktrees(ctx, root)
			if err != nil {
				errs <- err
				return
			}
			if len(wts) < 3 {
				errs <- fmt.Errorf("expected >=3 worktrees, got %d", len(wts))
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func nextWorkspaceNotice(t *testing.T, notices <-chan *corev1.WorkspaceFsChangedNotice) *corev1.WorkspaceFsChangedNotice {
	t.Helper()
	select {
	case notice := <-notices:
		return notice
	case <-time.After(4 * time.Second):
		t.Fatal("workspace notice timed out")
		return nil
	}
}
