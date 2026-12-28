//go:build !darwin

package workspace

import (
	"errors"
	"io/fs"
	"os"
	"testing"
)

func TestBug0202FsnotifyWatcherDoubleCloseAndClosedGuard(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	defer root.Close()

	w, err := newDirectoryWatcher(root)
	if err != nil {
		t.Fatalf("newDirectoryWatcher: %v", err)
	}
	if err := w.Add("."); err != nil {
		t.Fatalf("Add(.): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	// Linux/Windows fsnotify 实现双关必须经 closeOnce 保护零 panic。
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := w.Add("."); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("expected Add after Close to return fs.ErrClosed, got %v", err)
	}
	if err := w.Remove("."); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("expected Remove after Close to return fs.ErrClosed, got %v", err)
	}
}
