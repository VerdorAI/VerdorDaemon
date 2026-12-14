package workspace

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestBug0113_MultiClientWatcherSubscriptionIsolation(t *testing.T) {
	dir := t.TempDir()
	subA := filepath.Join(dir, "dirA")
	subB := filepath.Join(dir, "dirB")
	if err := os.MkdirAll(subA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(subB, 0o755); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager()
	defer func() { _ = mgr.Close() }()

	ctx := context.Background()

	// 客户端 A 订阅 dirA
	respA, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"dirA"}, false, "client-a", "sub-a", 1)
	if err != nil {
		t.Fatalf("client A watch failed: %v", err)
	}
	if respA.GetWatchedCount() != 1 {
		t.Fatalf("client A watched_count=%d, want 1", respA.GetWatchedCount())
	}

	// 客户端 B 订阅 dirB，物理监听应为并集 {dirA, dirB}
	respB, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"dirB"}, false, "client-b", "sub-b", 1)
	if err != nil {
		t.Fatalf("client B watch failed: %v", err)
	}
	if respB.GetWatchedCount() != 2 {
		t.Fatalf("union watched_count=%d, want 2", respB.GetWatchedCount())
	}

	// 客户端 B 切走工作区发送空列表：严禁关闭客户端 A 的监听！
	respBClear, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, nil, false, "client-b", "sub-b", 2)
	if err != nil {
		t.Fatalf("client B clear failed: %v", err)
	}
	if respBClear.GetWatchedCount() != 1 {
		t.Fatalf("after client B cleared, watched_count=%d, want 1 (client A preserved)", respBClear.GetWatchedCount())
	}

	// 验证乱序旧修订号不会覆盖新状态
	respBStale, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"dirB"}, false, "client-b", "sub-b", 1)
	if err != nil {
		t.Fatalf("stale rev failed: %v", err)
	}
	// client-b 已从 subs 删除，这里会以 rev=1 重新加入并集变为 2；若先 rev=5 再 rev=3 则忽略
	_ = respBStale
	_, _ = mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, []string{"dirA"}, false, "client-a", "sub-a", 5)
	respAStale, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, nil, false, "client-a", "sub-a", 3)
	if err != nil {
		t.Fatalf("stale clear failed: %v", err)
	}
	if respAStale.GetWatchedCount() == 0 {
		t.Fatalf("stale revision 3 must not clear revision 5 subscription")
	}

	// 客户端 A 和 B 均退订后物理 watcher 才完全回收
	_, _ = mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, nil, false, "client-b", "sub-b", 6)
	respAllCleared, err := mgr.WatchWorkspaceDirsWithSubscription(ctx, dir, nil, false, "client-a", "sub-a", 6)
	if err != nil {
		t.Fatalf("final clear failed: %v", err)
	}
	if respAllCleared.GetWatchedCount() != 0 {
		t.Fatalf("after all unsubscribed, watched_count=%d, want 0", respAllCleared.GetWatchedCount())
	}
}
