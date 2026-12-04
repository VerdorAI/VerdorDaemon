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
	if !slices.Equal(notice.GetChangedDirs(), []string{"."}) {
		t.Fatalf("expected root dir notice after real write, got: %v", notice)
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
