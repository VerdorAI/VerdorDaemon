//go:build darwin

package workspace

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRootedKqueueRespectsMaxFilesCapAndDetectsDirChanges(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 12; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f-%02d.txt", i)), []byte("init"), 0o600); err != nil {
			t.Fatalf("write fixture: %v", err)
		}
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open root: %v", err)
	}
	defer root.Close()

	dw, err := newDirectoryWatcher(root)
	if err != nil {
		t.Fatalf("newDirectoryWatcher: %v", err)
	}
	defer dw.Close()

	kq, ok := dw.(*rootedKqueue)
	if !ok {
		t.Fatalf("expected *rootedKqueue, got %T", dw)
	}
	// 设置较小的测试上限（1 个目录句柄 + 最多 4 个常规文件句柄）。
	kq.mu.Lock()
	kq.maxFiles = 5
	kq.mu.Unlock()

	if err := kq.Add("."); err != nil {
		t.Fatalf("Add(.): %v", err)
	}

	kq.mu.Lock()
	openCount := len(kq.files)
	childCount := len(kq.dirs["."].children)
	kq.mu.Unlock()

	if openCount > 5 {
		t.Fatalf("expected total open vnode fds <= 5, got %d", openCount)
	}
	if childCount != 4 {
		t.Fatalf("expected 4 watched regular child files, got %d", childCount)
	}

	// 即便已达常规文件上限，新增文件仍可通过目录级 NOTE_WRITE 捕获变更事件，且句柄数不突破上限。
	if err := os.WriteFile(filepath.Join(dir, "extra.txt"), []byte("new"), 0o600); err != nil {
		t.Fatalf("write extra file: %v", err)
	}

	deadline := time.After(2 * time.Second)
	seen := false
	for !seen {
		select {
		case ev := <-kq.Events():
			if ev.Name == "." {
				seen = true
			}
		case err := <-kq.Errors():
			t.Fatalf("unexpected watcher error: %v", err)
		case <-deadline:
			t.Fatal("timed out waiting for directory NOTE_WRITE event")
		}
	}

	kq.mu.Lock()
	openAfter := len(kq.files)
	kq.mu.Unlock()
	if openAfter > 5 {
		t.Fatalf("expected total open vnode fds <= 5 after dir refresh, got %d", openAfter)
	}
}
