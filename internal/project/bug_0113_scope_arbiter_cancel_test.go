package project

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestBug0113_ScopeArbiterLockHonorsContextCancellation(t *testing.T) {
	arbiter := NewScopeArbiter(nil, nil)

	unlock, err := arbiter.lockParentScope(context.Background(), "proj-busy")
	if err != nil {
		t.Fatalf("first lock failed: %v", err)
	}
	defer unlock()

	waitCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err = arbiter.lockParentScope(waitCtx, "proj-busy")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded while lock held, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("lock wait did not exit promptly on context cancel: %v", elapsed)
	}

	// 同理验证 repoWorktree 锁也可随 ctx 取消立即退出
	unlockWT, err := arbiter.lockRepoWorktree(context.Background(), "repo-busy")
	if err != nil {
		t.Fatalf("first wt lock failed: %v", err)
	}
	defer unlockWT()

	wtCtx, wtCancel := context.WithCancel(context.Background())
	wtCancel()
	_, err = arbiter.lockRepoWorktree(wtCtx, "repo-busy")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on pre-canceled ctx, got %v", err)
	}
}
