package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestGitCacheSingleflightIsolationAndDecoupledInvalidation(t *testing.T) {
	var cache gitCache
	defer cache.close()

	root := "/tmp/fake-repo-a"
	var statusCalls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	computeStatus := func(ctx context.Context) (*corev1.GetGitStatusResponse, error) {
		n := statusCalls.Add(1)
		if n == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &corev1.GetGitStatusResponse{
			IsGitRepo: true,
			Branch:    "main",
			Changes: []*corev1.GitFileChange{
				{Path: "src/app/main.go", Status: ".M"},
			},
		}, nil
	}

	// 1. 首个调用者提前取消不得连坐同 flight 的其他等待者。
	cancelCtx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var err1, err2 error
	var resp2 *corev1.GetGitStatusResponse

	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err1 = cache.getStatus(cancelCtx, root, true, false, computeStatus)
	}()
	<-started
	go func() {
		defer wg.Done()
		resp2, err2 = cache.getStatus(context.Background(), root, true, false, computeStatus)
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()
	close(release)
	wg.Wait()

	if !errors.Is(err1, context.Canceled) {
		t.Fatalf("expected canceled caller to receive context.Canceled, got %v", err1)
	}
	if err2 != nil || resp2 == nil || resp2.GetBranch() != "main" {
		t.Fatalf("second waiter should succeed despite first caller cancel: resp=%v err=%v", resp2, err2)
	}
	if got := statusCalls.Load(); got != 1 {
		t.Fatalf("expected singleflight compute count=1, got %d", got)
	}

	// 2. 预构建祖先徽标快照可通过 peekStatusSnapshot 零 fork 只读命中。
	dirStatuses, hit, stale := cache.peekStatusSnapshot(root)
	if !hit || stale {
		t.Fatalf("expected fresh snapshot hit, got hit=%v stale=%v", hit, stale)
	}
	if dirStatuses["src"] != "M" || dirStatuses["src/app"] != "M" || dirStatuses["src/app/main.go"] != "M" {
		t.Fatalf("unexpected prebuilt dirStatuses: %+v", dirStatuses)
	}

	// 3. 写入 worktree 缓存后，invalidateStatus 仅标脏 status，不误伤 worktreeEntries。
	var wtCalls atomic.Int32
	computeWts := func(context.Context) ([]*corev1.WorktreeInfo, error) {
		wtCalls.Add(1)
		return []*corev1.WorktreeInfo{{Path: root, Branch: "main", IsMain: true}}, nil
	}
	if _, err := cache.getWorktrees(context.Background(), root, true, false, computeWts); err != nil {
		t.Fatalf("getWorktrees: %v", err)
	}
	cache.invalidateStatus(root)
	if _, err := cache.getWorktrees(context.Background(), root, true, false, computeWts); err != nil {
		t.Fatalf("getWorktrees cached: %v", err)
	}
	if got := wtCalls.Load(); got != 1 {
		t.Fatalf("invalidateStatus should not evict worktree cache, wtCalls=%d", got)
	}

	// 4. evictRoot 清理非活跃 root 的所有缓存条目。
	cache.storeRepoCheck(root, true, root)
	cache.evictRoot(root)
	if _, hit, _ := cache.peekStatusSnapshot(root); hit {
		t.Fatal("expected status snapshot evicted after evictRoot")
	}
	if _, _, hit := cache.lookupRepoCheck(root); hit {
		t.Fatal("expected repo check evicted after evictRoot")
	}
}

func TestDiscardWorkspaceFilesBypassesLongStatusCache(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	root := initTempGitRepo(t)
	if _, err := m.WatchWorkspaceDirs(ctx, root, []string{""}, true); err != nil {
		t.Fatalf("WatchWorkspaceDirs: %v", err)
	}
	// 预热展示层长 TTL 缓存（45s）。
	if _, err := m.GitStatus(ctx, root); err != nil {
		t.Fatalf("warm GitStatus: %v", err)
	}

	// 绕过 watcher 延迟，立即新建一个未跟踪文件并立刻执行破坏性 Discard。
	newFile := "fresh-untracked.txt"
	writeFixture(t, root, newFile, []byte("temporary\n"))

	st, err := m.DiscardWorkspaceFiles(ctx, root, []string{newFile})
	if err != nil {
		t.Fatalf("DiscardWorkspaceFiles should use fresh status even with warm long cache: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(root, newFile)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected untracked file removed, statErr=%v", statErr)
	}
	for _, ch := range st.GetChanges() {
		if ch.GetPath() == newFile {
			t.Fatalf("expected discarded file absent from returned status: %+v", st.GetChanges())
		}
	}
}

func TestPopulateGitChangeStatsRespectsUntrackedFileCountBudget(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	root := initTempGitRepo(t)
	totalFiles := maxUntrackedStatFiles + 15
	changes := make([]*corev1.GitFileChange, 0, totalFiles)
	for i := 0; i < totalFiles; i++ {
		rel := fmt.Sprintf("untracked-%03d.txt", i)
		writeFixture(t, root, rel, []byte("line1\nline2\n"))
		changes = append(changes, &corev1.GitFileChange{Path: rel, Status: "??"})
	}

	m.populateGitChangeStats(ctx, root, "", changes)

	counted := 0
	for _, ch := range changes {
		if ch.HasStats {
			counted++
		}
	}
	if counted != maxUntrackedStatFiles {
		t.Fatalf("expected untracked stat budget capped at %d files, got %d", maxUntrackedStatFiles, counted)
	}
}

func TestIsRootWatchedDowngradesWhenWatcherStops(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	defer m.Close()

	root := initTempGitRepo(t)
	if _, err := m.WatchWorkspaceDirs(ctx, root, []string{""}, true); err != nil {
		t.Fatalf("WatchWorkspaceDirs: %v", err)
	}
	if !m.isRootWatched(root) {
		t.Fatal("expected watched git repo to report isRootWatched=true")
	}

	// 停止监听应立即释放健康标记并淘汰该 root 缓存。
	if _, err := m.WatchWorkspaceDirs(ctx, root, nil, false); err != nil {
		t.Fatalf("unwatch: %v", err)
	}
	if m.isRootWatched(root) {
		t.Fatal("expected unwatched root to report isRootWatched=false")
	}
}
