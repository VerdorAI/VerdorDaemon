package workspace

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBug0202WatcherPruneExpiredSubscriptionsUnloadsRoot(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager()
	defer mgr.Close()

	var unwatched atomic.Int32
	mgr.watches.mu.Lock()
	mgr.watches.onRootUnwatched = func(root string) {
		if root != "" {
			unwatched.Add(1)
		}
	}
	mgr.watches.mu.Unlock()

	ctx := context.Background()
	resp, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"."}, false, "client-a", "sub-1", 1)
	if err != nil {
		t.Fatalf("WatchWorkspaceDirs: %v", err)
	}
	canonicalRoot := resp.GetWorkspaceRoot()

	mgr.watches.mu.Lock()
	if mgr.watches.roots[canonicalRoot] == nil {
		mgr.watches.mu.Unlock()
		t.Fatalf("expected active root watch for %s", canonicalRoot)
	}
	if !mgr.watches.reaperStarted {
		mgr.watches.mu.Unlock()
		t.Fatalf("expected background reaper goroutine to be started")
	}
	mgr.watches.mu.Unlock()

	// 未过期前不淘汰
	if evicted := mgr.watches.pruneExpiredSubscriptions(time.Now().Add(time.Minute), watchSubscriptionTTL); evicted != 0 {
		t.Fatalf("expected 0 evicted roots before TTL, got %d", evicted)
	}

	// 超过 TTL 后主动卸载整个工作区根并触发 onRootUnwatched
	if evicted := mgr.watches.pruneExpiredSubscriptions(time.Now().Add(watchSubscriptionTTL+time.Second), watchSubscriptionTTL); evicted != 1 {
		t.Fatalf("expected 1 evicted root after TTL, got %d", evicted)
	}

	mgr.watches.mu.Lock()
	_, stillWatched := mgr.watches.roots[canonicalRoot]
	mgr.watches.mu.Unlock()
	if stillWatched {
		t.Fatalf("expected expired root watch %s to be removed", canonicalRoot)
	}
	if unwatched.Load() != 1 {
		t.Fatalf("expected onRootUnwatched callback once, got %d", unwatched.Load())
	}
}

func TestBug0199WatcherOpMuConcurrentSubscriptionsDoNotDropDirs(t *testing.T) {
	dir := t.TempDir()
	for _, sub := range []string{"alpha", "beta", "gamma"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			t.Fatal(err)
		}
	}

	mgr := NewManager()
	defer mgr.Close()

	ctx := context.Background()
	var wg sync.WaitGroup
	errs := make(chan error, 60)

	// 多客户端并发订阅同一工作区不同目录，验证 opMu -> state.mu 锁序下不会用陈旧 unionPaths 覆盖最新订阅。
	for round := uint64(1); round <= 15; round++ {
		r := round
		wg.Add(3)
		go func() {
			defer wg.Done()
			if _, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"alpha"}, false, "cli-a", "s1", r); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"beta"}, false, "cli-b", "s2", r); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"gamma"}, false, "cli-c", "s3", r); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent WatchWorkspaceDirsWithSubscription failed: %v", err)
	}

	canonical, err := mgr.ValidateRoot(ctx, dir)
	if err != nil {
		t.Fatalf("ValidateRoot: %v", err)
	}
	mgr.watches.mu.Lock()
	cur := mgr.watches.roots[canonical]
	if cur == nil {
		mgr.watches.mu.Unlock()
		t.Fatalf("expected active watcher for %s", canonical)
	}
	watched := make(map[string]bool, len(cur.dirs))
	for k, v := range cur.dirs {
		watched[k] = v
	}
	list := cur.watcher.WatchList()
	mgr.watches.mu.Unlock()

	for _, want := range []string{"alpha", "beta", "gamma"} {
		if _, ok := watched[want]; !ok {
			t.Fatalf("expected %q present in merged current.dirs, got %v", want, watched)
		}
	}
	if len(list) < 3 {
		t.Fatalf("expected underlying watcher to retain all 3 dirs, got %v", list)
	}
}

func TestBug0202DirectoryWatcherDoubleCloseIdempotentAndAddAfterClose(t *testing.T) {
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
	// 第二次 Close 必须 100% 幂等零 panic。
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	// Close 后再次 Add 必须返回 fs.ErrClosed，严禁静默泄漏 FD。
	if err := w.Add("."); !errors.Is(err, fs.ErrClosed) {
		t.Fatalf("expected Add after Close to return fs.ErrClosed, got %v", err)
	}
}

func TestBug0199ScanSkillsDirCacheInvalidatesOnNestedSkillEdit(t *testing.T) {
	baseDir := t.TempDir()
	skillDir := filepath.Join(baseDir, "my-skill")
	if err := os.MkdirAll(skillDir, 0o700); err != nil {
		t.Fatal(err)
	}
	skillFile := filepath.Join(skillDir, "SKILL.md")
	v1 := "---\nname: my-skill\ndescription: v1 description\n---\nbody v1\n"
	if err := os.WriteFile(skillFile, []byte(v1), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	first, err := scanSkillsDir(ctx, baseDir, "project")
	if err != nil || len(first) != 1 || first[0].GetDescription() != "v1 description" {
		t.Fatalf("first scanSkillsDir = (%+v, %v)", first, err)
	}

	// 仅原地修改子目录下的 SKILL.md（不改动顶层 baseDir mtime），在 3s TTL 内必须立刻失效并读到最新内容。
	v2 := "---\nname: my-skill\ndescription: v2 updated description with different length\n---\nbody v2\n"
	if err := os.WriteFile(skillFile, []byte(v2), 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(skillFile, future, future)

	second, err := scanSkillsDir(ctx, baseDir, "project")
	if err != nil || len(second) != 1 || second[0].GetDescription() != "v2 updated description with different length" {
		t.Fatalf("expected nested SKILL.md edit to invalidate cache immediately, got (%+v, %v)", second, err)
	}
}
