package workspace

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func initTestGitRepoForDiffCallback(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Tester",
			"GIT_AUTHOR_EMAIL=tester@verdor.dev",
			"GIT_COMMITTER_NAME=Tester",
			"GIT_COMMITTER_EMAIL=tester@verdor.dev",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	if err := os.MkdirAll(filepath.Join(dir, "deep", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	for rel, body := range map[string]string{
		"a.txt":          "line1\nline2\n",
		"b.txt":          "keep1\nkeep2\n",
		"deep/sub/c.txt": "deep1\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(rel)), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run("add", ".")
	run("commit", "-m", "initial")
	return dir
}

func TestDiffCallbackSkipsWhenNoSubscribers(t *testing.T) {
	repo := initTestGitRepoForDiffCallback(t)
	mgr := NewManager()
	defer func() { _ = mgr.Close() }()

	published := make(chan *corev1.WorkspaceDiffChangedCallback, 4)
	mgr.SetDiffCallbackPublisher(
		func(string) bool { return false },
		func(cb *corev1.WorkspaceDiffChangedCallback) { published <- cb },
	)

	_, err := mgr.WriteWorkspaceFile(context.Background(), repo, "a.txt", "line1\nmodified\n", "", contracts.WriteWorkspaceFileOptions{
		ForceOverwrite: true,
	})
	if err != nil {
		t.Fatalf("WriteWorkspaceFile failed: %v", err)
	}

	select {
	case cb := <-published:
		t.Fatalf("expected zero callbacks when no active subscriber, got %+v", cb)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestDiffCallbackEmitsIncrementalInlineDiffDeepDeltaAndRemoval(t *testing.T) {
	repo := initTestGitRepoForDiffCallback(t)
	mgr := NewManager()
	defer func() { _ = mgr.Close() }()

	var (
		mu       sync.Mutex
		received []*corev1.WorkspaceDiffChangedCallback
		notifyCh = make(chan *corev1.WorkspaceDiffChangedCallback, 16)
	)
	mgr.SetDiffCallbackPublisher(
		func(string) bool { return true },
		func(cb *corev1.WorkspaceDiffChangedCallback) {
			mu.Lock()
			received = append(received, cb)
			mu.Unlock()
			notifyCh <- cb
		},
	)

	waitNext := func(pred func(*corev1.WorkspaceDiffChangedCallback) bool) *corev1.WorkspaceDiffChangedCallback {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case cb := <-notifyCh:
				if pred(cb) {
					return cb
				}
			case <-deadline:
				mu.Lock()
				defer mu.Unlock()
				t.Fatalf("timed out waiting for matching diff callback; got %d frames", len(received))
			}
		}
	}

	// 首次 GitStatus 预置对比基线。
	if _, err := mgr.GitStatus(context.Background(), repo); err != nil {
		t.Fatalf("initial GitStatus failed: %v", err)
	}

	// 1. 修改 a.txt：应仅推送 a.txt 的内联 UnifiedDiff，不连带未修改的 b.txt。
	if _, err := mgr.WriteWorkspaceFile(context.Background(), repo, "a.txt", "line1\nline2\nadded-by-test\n", "", contracts.WriteWorkspaceFileOptions{
		ForceOverwrite: true,
	}); err != nil {
		t.Fatalf("WriteWorkspaceFile failed: %v", err)
	}
	cb1 := waitNext(func(cb *corev1.WorkspaceDiffChangedCallback) bool {
		for _, u := range cb.GetFileUpdates() {
			if u.GetRelativePath() == "a.txt" && !u.GetRemoved() && u.GetDiff() != nil {
				return true
			}
		}
		return false
	})
	if cb1.GetRevision() == 0 {
		t.Fatalf("expected positive monotonic revision, got 0")
	}
	var foundA bool
	for _, u := range cb1.GetFileUpdates() {
		if u.GetRelativePath() == "b.txt" {
			t.Fatalf("untouched file b.txt should not appear in incremental callback")
		}
		if u.GetRelativePath() == "a.txt" && !u.GetStaged() {
			foundA = true
			if !strings.Contains(u.GetDiff().GetUnifiedDiff(), "+added-by-test") {
				t.Fatalf("expected inline diff to contain +added-by-test, got %q", u.GetDiff().GetUnifiedDiff())
			}
		}
	}
	if !foundA {
		t.Fatalf("missing unstaged update for a.txt in %+v", cb1.GetFileUpdates())
	}

	// 2. 深层目录文件在未显式传入 ChangedPaths 时通过前后权威 GitStatus 差集仍被捕获。
	if err := os.WriteFile(filepath.Join(repo, "deep", "sub", "c.txt"), []byte("deep1\ndeep2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mgr.NotifyDiffChanged(WorkspaceDiffChangeEvent{
		WorkspaceRoot: repo,
		GitChanged:    true,
	})
	cb2 := waitNext(func(cb *corev1.WorkspaceDiffChangedCallback) bool {
		for _, u := range cb.GetFileUpdates() {
			if u.GetRelativePath() == "deep/sub/c.txt" && !u.GetRemoved() {
				return true
			}
		}
		return false
	})
	if cb2.GetRevision() <= cb1.GetRevision() {
		t.Fatalf("expected revision to advance: got %d <= %d", cb2.GetRevision(), cb1.GetRevision())
	}

	// 3. 丢弃 a.txt 变更后，应通过 removed=true 回调局部移除 a.txt，不影响 deep/sub/c.txt。
	if _, err := mgr.DiscardWorkspaceFiles(context.Background(), repo, []string{"a.txt"}); err != nil {
		t.Fatalf("DiscardWorkspaceFiles failed: %v", err)
	}
	cb3 := waitNext(func(cb *corev1.WorkspaceDiffChangedCallback) bool {
		for _, u := range cb.GetFileUpdates() {
			if u.GetRelativePath() == "a.txt" && !u.GetStaged() && u.GetRemoved() {
				return true
			}
		}
		return false
	})
	if cb3.GetRevision() <= cb2.GetRevision() {
		t.Fatalf("expected revision to advance on removal: got %d <= %d", cb3.GetRevision(), cb2.GetRevision())
	}
}

func TestCollectWatchEventPreservesFilePathsAndOverflow(t *testing.T) {
	watched := map[string]bool{
		".":    false,
		"src":  false,
		".git": true,
	}
	dirs := make(map[string]struct{})
	files := make(map[string]struct{})

	changed, git, gitMeta, overflow := collectWatchEvent(watched, true, "src/app.ts", dirs, files)
	if !changed || !git || gitMeta || overflow {
		t.Fatalf("unexpected flags: changed=%v git=%v gitMeta=%v overflow=%v", changed, git, gitMeta, overflow)
	}
	if _, ok := files["src/app.ts"]; !ok {
		t.Fatalf("expected files to contain src/app.ts, got %+v", files)
	}

	// 超过单批次路径上限时应置 fileOverflow=true 且不再无限扩容。
	for i := 0; i < maxCallbackChangedPaths+5; i++ {
		_, _, _, ov := collectWatchEvent(watched, true, "src/f"+string(rune('a'+i%26))+string(rune('0'+i/26))+".ts", dirs, files)
		if i >= maxCallbackChangedPaths && !ov {
			t.Fatalf("expected overflow=true after exceeding maxCallbackChangedPaths")
		}
	}
	if len(files) > maxCallbackChangedPaths {
		t.Fatalf("files cap exceeded: len=%d > %d", len(files), maxCallbackChangedPaths)
	}
}
