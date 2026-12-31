//go:build unix

package workspace

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/fsnotify/fsnotify"
)

type fakeFailingDirWatcher struct {
	watched map[string]bool
	failAdd map[string]error
	events  chan fsnotify.Event
	errs    chan error
}

func newFakeFailingDirWatcher(failAdd map[string]error) *fakeFailingDirWatcher {
	return &fakeFailingDirWatcher{
		watched: make(map[string]bool),
		failAdd: failAdd,
		events:  make(chan fsnotify.Event),
		errs:    make(chan error),
	}
}

func (w *fakeFailingDirWatcher) Add(rel string) error {
	if err, ok := w.failAdd[rel]; ok {
		return err
	}
	w.watched[rel] = true
	return nil
}

func (w *fakeFailingDirWatcher) Remove(rel string) error {
	delete(w.watched, rel)
	return nil
}

func (w *fakeFailingDirWatcher) WatchList() []string {
	out := make([]string, 0, len(w.watched))
	for k := range w.watched {
		out = append(out, k)
	}
	return out
}

func (w *fakeFailingDirWatcher) Close() error                 { return nil }
func (w *fakeFailingDirWatcher) Events() <-chan fsnotify.Event { return w.events }
func (w *fakeFailingDirWatcher) Errors() <-chan error          { return w.errs }

func TestWatchWorkspaceDirsSkipsBadNonRootSubdirsWithoutBreakingRoot(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() { _ = m.Close() })

	root := t.TempDir()
	outside := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "good"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape-link")); err != nil {
		t.Fatal(err)
	}

	notices := make(chan *corev1.WorkspaceFsChangedNotice, 16)
	m.SetNoticePublisher(func(n *corev1.WorkspaceFsChangedNotice) { notices <- n })

	// 模拟 $HOME 展开监听：包含根 "."、正常目录 "good"、越界软链 "escape-link" 及不存在目录 "gone"。
	watch, err := m.WatchWorkspaceDirs(ctx, root, []string{".", "good", "escape-link", "gone"}, false)
	if err != nil {
		t.Fatalf("WatchWorkspaceDirs should skip bad non-root subdirs instead of failing: %v", err)
	}
	if watch.GetWatchedCount() != 2 {
		t.Fatalf("watched count = %d, want 2 ('.' and 'good')", watch.GetWatchedCount())
	}

	// 验证根与正常子目录监听保持健康。
	writeFixture(t, root, "note.txt", []byte("home root edit"))
	writeFixture(t, root, "good/file.txt", []byte("subdir edit"))
	notice := nextWorkspaceNotice(t, notices)
	if !slices.Contains(notice.GetChangedDirs(), ".") || !slices.Contains(notice.GetChangedDirs(), "good") {
		t.Fatalf("expected changed dirs to contain '.' and 'good', got %v", notice.GetChangedDirs())
	}
}

func TestUpdateWatchPathsSkipsUnwatchableNonRootSubdir(t *testing.T) {
	rootDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(rootDir, "ok"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(rootDir, "tcc-protected"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(rootDir, "symlink-dir")); err != nil {
		t.Fatal(err)
	}

	root, err := os.OpenRoot(rootDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	fw := newFakeFailingDirWatcher(map[string]error{
		"tcc-protected": syscall.EACCES,
	})
	current := &workspaceWatch{watcher: fw}
	paths := map[string]bool{
		".":             false,
		"ok":            false,
		"tcc-protected": false,
		"symlink-dir":   false,
		"vanished":      false,
	}

	if err := updateWatchPaths(root, current, paths); err != nil {
		t.Fatalf("updateWatchPaths should skip non-root errors locally, got: %v", err)
	}
	if !fw.watched["."] || !fw.watched["ok"] {
		t.Fatalf("root and ok subdir should remain watched, got %+v", fw.watched)
	}
	for _, skipped := range []string{"tcc-protected", "symlink-dir", "vanished"} {
		if _, stillPresent := paths[skipped]; stillPresent {
			t.Fatalf("skipped subdir %q should be deleted from paths map", skipped)
		}
	}

	// 若根目录 "." 自身 Add 失败，必须正常返回错误，不得静默吞错。
	rootFail := newFakeFailingDirWatcher(map[string]error{".": syscall.EACCES})
	if err := updateWatchPaths(root, &workspaceWatch{watcher: rootFail}, map[string]bool{".": false}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("root watch failure should return permission error, got %v", err)
	}
}

func TestListDirectorySkipsUnreadableIgnoreFilesAndSymlinkLoops(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Cleanup(func() { _ = m.Close() })

	root := t.TempDir()
	writeFixture(t, root, "visible.txt", []byte("hello"))
	writeFixture(t, root, ".git/info/exclude", []byte("ignored-by-exclude.log\n"))
	writeFixture(t, root, ".gitignore", []byte("ignored.tmp\n"))
	if err := os.Symlink("loop-b", filepath.Join(root, "loop-a")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("loop-a", filepath.Join(root, "loop-b")); err != nil {
		t.Fatal(err)
	}

	// 将 .gitignore 与 .git/info/exclude 设为不可读（非 root 触发 EACCES），确保目录列举优雅跳过而不中断。
	gitignorePath := filepath.Join(root, ".gitignore")
	excludePath := filepath.Join(root, ".git", "info", "exclude")
	if err := os.Chmod(gitignorePath, 0o000); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(excludePath, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(gitignorePath, 0o600)
		_ = os.Chmod(excludePath, 0o600)
	})

	resp, err := m.ListDirectory(ctx, root, "", true)
	if err != nil {
		t.Fatalf("ListDirectory should tolerate unreadable ignore files and symlink loops: %v", err)
	}
	foundVisible := false
	for _, entry := range resp.GetEntries() {
		if entry.GetName() == "visible.txt" {
			foundVisible = true
		}
	}
	if !foundVisible {
		t.Fatalf("expected visible.txt in directory listing, got %+v", resp.GetEntries())
	}

	// 验证单条目与子目录错误归类覆盖规范要求的全部跳过错误码。
	for _, errCase := range []error{os.ErrNotExist, os.ErrPermission, syscall.EACCES, syscall.EPERM, syscall.EIO, syscall.ELOOP} {
		if !isSkippableDirEntryError(errCase) {
			t.Fatalf("isSkippableDirEntryError(%v) = false, want true", errCase)
		}
	}
	for _, errCase := range []error{os.ErrPermission, os.ErrNotExist, syscall.EACCES, syscall.EPERM, syscall.ELOOP} {
		if !isSkippableSubdirWatchError(errCase) {
			t.Fatalf("isSkippableSubdirWatchError(%v) = false, want true", errCase)
		}
	}
	if isSkippableDirEntryError(errors.New("unexpected fatal error")) {
		t.Fatalf("arbitrary error must not be treated as skippable")
	}

	_ = time.Second
}
