package workspace

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestListWorktreesPorcelainLight(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })

	repo := initTempGitRepo(t)
	wtDir := filepath.Join(t.TempDir(), "wt-light")
	runCloneTestGit(t, repo, "worktree", "add", "-b", "feat/light", wtDir)

	lockedDir := filepath.Join(t.TempDir(), "wt-locked")
	runCloneTestGit(t, repo, "worktree", "add", "--lock", "-b", "feat/locked", lockedDir)

	prunableDir := filepath.Join(t.TempDir(), "wt-prunable")
	runCloneTestGit(t, repo, "worktree", "add", "-b", "feat/prunable", prunableDir)
	if err := os.RemoveAll(prunableDir); err != nil {
		t.Fatalf("remove prunable worktree dir: %v", err)
	}

	entries, err := mgr.ListWorktreesPorcelainLight(ctx, repo)
	if err != nil {
		t.Fatalf("ListWorktreesPorcelainLight: %v", err)
	}
	if len(entries) != 4 {
		t.Fatalf("expected 4 worktree entries, got %d: %+v", len(entries), entries)
	}

	byBranch := make(map[string]contracts.LightWorktreeEntry, len(entries))
	for _, e := range entries {
		byBranch[e.Branch] = e
	}
	if got := byBranch["feat/light"]; got.Path == "" || got.HeadCommit == "" || got.Locked || got.Bare || got.Prunable {
		t.Fatalf("unexpected feat/light entry: %+v", got)
	}
	if got := byBranch["feat/locked"]; !got.Locked || got.Prunable || got.Bare {
		t.Fatalf("expected feat/locked to have Locked=true, got %+v", got)
	}
	if got := byBranch["feat/prunable"]; !got.Prunable {
		t.Fatalf("expected feat/prunable to have Prunable=true, got %+v", got)
	}

	// 验证非 Git 目录返回 ReasonProjectNotGitRepo。
	nonGit := t.TempDir()
	_, nonGitErr := ListWorktreesPorcelainLight(ctx, nonGit)
	assertCodedReason(t, nonGitErr, contracts.ErrPreconditionFailed, contracts.ReasonProjectNotGitRepo)

	// 验证解析器对 bare / detached / locked reason / prunable reason 的精确处理。
	rawPorcelain := strings.Join([]string{
		"worktree /tmp/bare.git",
		"bare",
		"",
		"worktree /tmp/wt-detached",
		"HEAD 1111111111111111111111111111111111111111",
		"detached",
		"locked initializing",
		"",
		"worktree /tmp/wt-stale",
		"HEAD 2222222222222222222222222222222222222222",
		"branch refs/heads/old",
		"prunable gitdir file points to non-existent location",
		"",
	}, "\n")
	parsed := parseWorktreeListPorcelainLight(rawPorcelain)
	if len(parsed) != 3 {
		t.Fatalf("parsed count = %d, want 3", len(parsed))
	}
	if !parsed[0].Bare || parsed[0].Branch != "" {
		t.Fatalf("expected bare entry, got %+v", parsed[0])
	}
	if parsed[1].Branch != "" || !parsed[1].Locked || parsed[1].HeadCommit != "1111111111111111111111111111111111111111" {
		t.Fatalf("expected detached locked entry, got %+v", parsed[1])
	}
	if parsed[2].Branch != "old" || !parsed[2].Prunable {
		t.Fatalf("expected prunable entry, got %+v", parsed[2])
	}
}

func TestWorktreeDiscoveryWatcherRealGitWorktreeAdd(t *testing.T) {
	repo := initTempGitRepo(t)
	commonDir := filepath.Join(repo, ".git")

	type event struct {
		commonDir string
		entry     contracts.LightWorktreeEntry
	}
	discovered := make(chan event, 8)
	watcher, err := NewWorktreeDiscoveryWatcher(nil, func(cd string, entry contracts.LightWorktreeEntry) {
		discovered <- event{commonDir: cd, entry: entry}
	})
	if err != nil {
		t.Fatalf("NewWorktreeDiscoveryWatcher: %v", err)
	}
	t.Cleanup(func() { _ = watcher.Close() })

	// 初始时 .git/worktrees 尚不存在，SyncWatchedRepos 应暂监 .git 并自动在首次建树后切入 .git/worktrees。
	if err := watcher.SyncWatchedRepos(map[string]string{commonDir: repo}); err != nil {
		t.Fatalf("SyncWatchedRepos: %v", err)
	}

	wt1 := filepath.Join(t.TempDir(), "wt-one")
	runCloneTestGit(t, repo, "worktree", "add", "-b", "feat/discover-one", wt1)

	select {
	case ev := <-discovered:
		if ev.entry.Branch != "feat/discover-one" {
			t.Fatalf("first discovered branch = %q, want feat/discover-one", ev.entry.Branch)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for first discovered worktree")
	}

	// 二次建树此时已切入 .git/worktrees 单层监听，验证仅回调新增工作树不重复汇报 wt1。
	wt2 := filepath.Join(t.TempDir(), "wt-two")
	runCloneTestGit(t, repo, "worktree", "add", "-b", "feat/discover-two", wt2)

	select {
	case ev := <-discovered:
		if ev.entry.Branch != "feat/discover-two" {
			t.Fatalf("second discovered branch = %q, want feat/discover-two", ev.entry.Branch)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for second discovered worktree")
	}
}

func TestWorktreeDiscoveryWatcherLockedBackoffRetry(t *testing.T) {
	origBackoffs := worktreeLockedRetryBackoffs
	worktreeLockedRetryBackoffs = []time.Duration{
		60 * time.Millisecond,
		100 * time.Millisecond,
		150 * time.Millisecond,
	}
	t.Cleanup(func() { worktreeLockedRetryBackoffs = origBackoffs })

	repo := initTempGitRepo(t)
	commonDir := filepath.Join(repo, ".git")
	worktreesDir := filepath.Join(commonDir, "worktrees")
	if err := os.MkdirAll(worktreesDir, 0o700); err != nil {
		t.Fatal(err)
	}

	wtPath := filepath.Join(t.TempDir(), "wt-locked-retry")
	var (
		scanCalls atomic.Int32
		unlocked  atomic.Bool
	)
	discovered := make(chan contracts.LightWorktreeEntry, 4)

	listFn := func(_ context.Context, _ string) ([]contracts.LightWorktreeEntry, error) {
		n := scanCalls.Add(1)
		isLocked := !unlocked.Load()
		if n >= 2 {
			unlocked.Store(true)
			isLocked = false
		}
		return []contracts.LightWorktreeEntry{
			{Path: repo, Branch: "main", HeadCommit: "aaaa"},
			{Path: filepath.Join(t.TempDir(), "bare.git"), Bare: true},
			{Path: filepath.Join(t.TempDir(), "stale"), Branch: "stale", Prunable: true},
			{Path: wtPath, Branch: "feat/after-unlock", HeadCommit: "bbbb", Locked: isLocked},
		}, nil
	}

	watcher, err := NewWorktreeDiscoveryWatcher(listFn, func(_ string, entry contracts.LightWorktreeEntry) {
		discovered <- entry
	})
	if err != nil {
		t.Fatalf("NewWorktreeDiscoveryWatcher: %v", err)
	}
	t.Cleanup(func() { _ = watcher.Close() })

	if err := watcher.SyncWatchedRepos(map[string]string{commonDir: repo}); err != nil {
		t.Fatalf("SyncWatchedRepos: %v", err)
	}

	// 触发单层 <gitCommonDir>/worktrees 目录创建事件。
	if err := os.MkdirAll(filepath.Join(worktreesDir, "wt-locked-retry"), 0o700); err != nil {
		t.Fatal(err)
	}

	select {
	case ev := <-discovered:
		if ev.Branch != "feat/after-unlock" || ev.Locked {
			t.Fatalf("unexpected discovered entry after unlock: %+v", ev)
		}
		if scanCalls.Load() < 2 {
			t.Fatalf("expected at least 2 scans (initial locked + backoff retry), got %d", scanCalls.Load())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for locked worktree retry callback (scans=%d)", scanCalls.Load())
	}
}

func TestWorktreeDiscoveryWatcherSuppressAndCheckDirEntriesChanged(t *testing.T) {
	repo := initTempGitRepo(t)
	commonDir := filepath.Join(repo, ".git")

	var (
		mu       sync.Mutex
		branches []string
	)
	discovered := make(chan contracts.LightWorktreeEntry, 8)

	watcher, err := NewWorktreeDiscoveryWatcher(nil, func(_ string, entry contracts.LightWorktreeEntry) {
		mu.Lock()
		branches = append(branches, entry.Branch)
		mu.Unlock()
		discovered <- entry
	})
	if err != nil {
		t.Fatalf("NewWorktreeDiscoveryWatcher: %v", err)
	}
	t.Cleanup(func() { _ = watcher.Close() })

	// 传入重复/等价路径，验证按规范化 gitCommonDir 去重后仅占用 1 个 fsnotify 监控点。
	aliasCommonDir := filepath.Join(repo, ".", ".git")
	if err := watcher.SyncWatchedRepos(map[string]string{
		commonDir:      repo,
		aliasCommonDir: repo,
	}); err != nil {
		t.Fatalf("SyncWatchedRepos: %v", err)
	}
	if count := len(watcher.watcher.WatchList()); count != 1 {
		t.Fatalf("expected 1 deduplicated fsnotify watch point, got %d (%v)", count, watcher.watcher.WatchList())
	}

	// 初始快照无变更，零 fork 检查应返回 false。
	if watcher.CheckDirEntriesChanged(commonDir) {
		t.Fatalf("expected CheckDirEntriesChanged=false when unchanged")
	}

	// 屏蔽期间通过自身创建 Worktree，不应触发 onDiscovered。
	release := watcher.SuppressGitCommonDir(commonDir)
	wtSuppressed := filepath.Join(t.TempDir(), "wt-suppressed")
	runCloneTestGit(t, repo, "worktree", "add", "-b", "feat/self-created", wtSuppressed)
	release()
	release() // 幂等二次释放不得下溢

	select {
	case ev := <-discovered:
		t.Fatalf("suppressed worktree unexpectedly triggered onDiscovered: %+v", ev)
	case <-time.After(350 * time.Millisecond):
	}

	// 释放屏蔽后，外部新建 Worktree 应同时被 CheckDirEntriesChanged 与 onDiscovered 感知。
	wtExternal := filepath.Join(t.TempDir(), "wt-external")
	runCloneTestGit(t, repo, "worktree", "add", "-b", "feat/external-added", wtExternal)

	if !watcher.CheckDirEntriesChanged(commonDir) {
		t.Fatalf("expected CheckDirEntriesChanged=true after external worktree creation")
	}
	if watcher.CheckDirEntriesChanged(commonDir) {
		t.Fatalf("expected second CheckDirEntriesChanged=false after snapshot update")
	}

	select {
	case ev := <-discovered:
		if ev.Branch != "feat/external-added" {
			t.Fatalf("discovered branch = %q, want feat/external-added", ev.Branch)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for external worktree discovery")
	}

	mu.Lock()
	for _, b := range branches {
		if b == "feat/self-created" {
			mu.Unlock()
			t.Fatalf("suppressed branch leaked into discovered list: %v", branches)
		}
	}
	mu.Unlock()

	// 移除监听后应清空监控点且可幂等关闭。
	if err := watcher.SyncWatchedRepos(nil); err != nil {
		t.Fatalf("SyncWatchedRepos(nil): %v", err)
	}
	if count := len(watcher.watcher.WatchList()); count != 0 {
		t.Fatalf("expected 0 watch points after unsync, got %d", count)
	}
	if err := watcher.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := watcher.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
