package automation

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

const (
	testOID1 = "1111111111111111111111111111111111111111"
	testOID2 = "2222222222222222222222222222222222222222"
	testOID3 = "3333333333333333333333333333333333333333"
)

func openTestGitAutomationStore(t *testing.T) *storage.SQLiteStore {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func initFakeGitRepo(t *testing.T, root string) {
	t.Helper()
	for _, rel := range []string{
		filepath.Join(".git", "refs", "heads"),
		filepath.Join(".git", "hooks"),
	} {
		if err := os.MkdirAll(filepath.Join(root, rel), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
}

func writeLooseRef(t *testing.T, gitDir, branch, content string) {
	t.Helper()
	target := filepath.Join(gitDir, "refs", "heads", filepath.FromSlash(branch))
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatalf("mkdir ref parent: %v", err)
	}
	if err := os.WriteFile(target, []byte(content), 0o644); err != nil {
		t.Fatalf("write loose ref %s: %v", branch, err)
	}
}

func assertNoGitHooksWritten(t *testing.T, gitDir string) {
	t.Helper()
	hooksDir := filepath.Join(gitDir, "hooks")
	entries, err := os.ReadDir(hooksDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		t.Fatalf("read hooks dir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected .git/hooks to remain untouched and empty, got %d entries", len(entries))
	}
}

func createTestGitSchedule(t *testing.T, store *storage.SQLiteStore, schedID, repoID, branch, lastSeen string) *contracts.AutomationSchedule {
	t.Helper()
	sched, err := store.CreateAutomationSchedule(context.Background(), contracts.AutomationSchedule{
		ScheduleID:      schedID,
		Enabled:         true,
		Title:           "Git Push Automation",
		TriggerKind:     contracts.AutomationTriggerGit,
		SessionMode:     contracts.AutomationSessionModeNew,
		InstructionText: "review latest commit",
		TriggerConfig: contracts.AutomationTriggerConfig{
			Git: &contracts.AutomationGitTrigger{
				RepoID:      repoID,
				Branch:      branch,
				LastSeenOID: lastSeen,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateAutomationSchedule: %v", err)
	}
	return sched
}

func drainWakeup(w *Wakeup) bool {
	select {
	case <-w.C():
		return true
	default:
		return false
	}
}

func TestResolveGitBranchOID_LooseSymRefPackedAndWorktree(t *testing.T) {
	t.Parallel()

	// 1. 普通仓库：松散分支（含 '/'）、符号引用、环保护与不存在分支。
	repo := t.TempDir()
	initFakeGitRepo(t, repo)
	gitDir := filepath.Join(repo, ".git")
	writeLooseRef(t, gitDir, "main", testOID1+"\n")
	writeLooseRef(t, gitDir, "feat/foo", testOID2+"\n")
	writeLooseRef(t, gitDir, "alias-main", "ref: refs/heads/main\n")
	writeLooseRef(t, gitDir, "loop-a", "ref: refs/heads/loop-b\n")
	writeLooseRef(t, gitDir, "loop-b", "ref: refs/heads/loop-a\n")

	got, err := ResolveGitBranchOID(repo, "main")
	if err != nil || got != testOID1 {
		t.Fatalf("ResolveGitBranchOID(main) = (%q, %v), want (%q, nil)", got, err, testOID1)
	}
	got, err = ResolveGitBranchOID(repo, "feat/foo")
	if err != nil || got != testOID2 {
		t.Fatalf("ResolveGitBranchOID(feat/foo) = (%q, %v), want (%q, nil)", got, err, testOID2)
	}
	got, err = ResolveGitBranchOID(repo, "alias-main")
	if err != nil || got != testOID1 {
		t.Fatalf("ResolveGitBranchOID(alias-main) = (%q, %v), want (%q, nil)", got, err, testOID1)
	}
	got, err = ResolveGitBranchOID(repo, "non-existent")
	if err != nil || got != "" {
		t.Fatalf("ResolveGitBranchOID(non-existent) = (%q, %v), want (\"\", nil)", got, err)
	}
	if _, err := ResolveGitBranchOID(repo, "loop-a"); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for symref cycle, got %v", err)
	}

	// 2. packed-refs 解析（忽略 # 注释与 ^ peel 行，精确匹配，且松散优先于 packed）。
	packed := strings.Join([]string{
		"# pack-refs with: peeled fully-peeled sorted",
		testOID3 + " refs/heads/packed-only",
		"^" + testOID2,
		testOID2 + " refs/heads/packed-only-extra",
		testOID3 + " refs/heads/main",
	}, "\n") + "\n"
	if err := os.WriteFile(filepath.Join(gitDir, "packed-refs"), []byte(packed), 0o644); err != nil {
		t.Fatalf("write packed-refs: %v", err)
	}
	got, err = ResolveGitBranchOID(repo, "packed-only")
	if err != nil || got != testOID3 {
		t.Fatalf("ResolveGitBranchOID(packed-only) = (%q, %v), want (%q, nil)", got, err, testOID3)
	}
	got, err = ResolveGitBranchOID(repo, "main")
	if err != nil || got != testOID1 {
		t.Fatalf("expected loose ref to win over packed-refs, got (%q, %v)", got, err)
	}

	// 3. Git Worktree（.git 文本指针 -> worktree gitdir -> commondir）。
	wtDir := t.TempDir()
	wtGitDir := filepath.Join(gitDir, "worktrees", "wt-a")
	if err := os.MkdirAll(wtGitDir, 0o755); err != nil {
		t.Fatalf("mkdir worktree gitdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtGitDir, "commondir"), []byte("../..\n"), 0o644); err != nil {
		t.Fatalf("write commondir: %v", err)
	}
	relGitDir, err := filepath.Rel(wtDir, wtGitDir)
	if err != nil {
		t.Fatalf("filepath.Rel: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtDir, ".git"), []byte("gitdir: "+relGitDir+"\n"), 0o644); err != nil {
		t.Fatalf("write worktree .git: %v", err)
	}

	got, err = ResolveGitBranchOID(wtDir, "feat/foo")
	if err != nil || got != testOID2 {
		t.Fatalf("worktree ResolveGitBranchOID(feat/foo) = (%q, %v), want (%q, nil)", got, err, testOID2)
	}
	got, err = ResolveGitBranchOID(wtDir, "packed-only")
	if err != nil || got != testOID3 {
		t.Fatalf("worktree ResolveGitBranchOID(packed-only) = (%q, %v), want (%q, nil)", got, err, testOID3)
	}
	assertNoGitHooksWritten(t, gitDir)
}

func TestResolveGitBranchOID_RejectsPathTraversal(t *testing.T) {
	t.Parallel()
	repo := t.TempDir()
	initFakeGitRepo(t, repo)

	invalidBranches := []string{
		"",
		"../HEAD",
		"refs/heads/../HEAD",
		"feat/../../HEAD",
		"/etc/passwd",
		"feat\\bar",
		"foo//bar",
		"foo/.hidden",
		"foo.lock",
		"foo~1",
		"foo^2",
		"foo@{0}",
	}
	for _, br := range invalidBranches {
		if _, err := ResolveGitBranchOID(repo, br); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("branch %q: expected ErrInvalidArgument, got %v", br, err)
		}
	}
	assertNoGitHooksWritten(t, filepath.Join(repo, ".git"))
}

func TestGitTriggerWatcher_BaselineAdvanceIdempotentAndPackedRefs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := openTestGitAutomationStore(t)
	wakeup := NewWakeup()

	repo := t.TempDir()
	initFakeGitRepo(t, repo)
	gitDir := filepath.Join(repo, ".git")
	writeLooseRef(t, gitDir, "main", testOID1+"\n")

	sched := createTestGitSchedule(t, store, "auto_git_main", "repo_1", "main", "")
	watcher, err := NewGitTriggerWatcher(GitTriggerWatcherOptions{
		Repo:   store,
		Wakeup: wakeup,
		ResolveRepoPath: func(_ context.Context, repoID string) (string, error) {
			if repoID == "repo_1" {
				return repo, nil
			}
			return "", contracts.ErrNotFound
		},
	})
	if err != nil {
		t.Fatalf("NewGitTriggerWatcher: %v", err)
	}

	// 验证 ResolveBaseline 可直接作为 GitBaselineResolver 使用。
	var resolver GitBaselineResolver = watcher.ResolveBaseline
	if oid, err := resolver(ctx, "repo_1", "main"); err != nil || oid != testOID1 {
		t.Fatalf("ResolveBaseline = (%q, %v), want (%q, nil)", oid, err, testOID1)
	}

	// 首次扫描：LastSeenOID 为空，仅建基线、零入队、零唤醒。
	if err := watcher.SyncAndScanOnce(ctx); err != nil {
		t.Fatalf("first SyncAndScanOnce: %v", err)
	}
	if drainWakeup(wakeup) {
		t.Fatalf("expected no wakeup on initial baseline establishment")
	}
	pending, err := store.CountPendingAutomationEvents(ctx, sched.ScheduleID)
	if err != nil || pending != 0 {
		t.Fatalf("pending after baseline = (%d, %v), want (0, nil)", pending, err)
	}
	loaded, err := store.GetAutomationSchedule(ctx, sched.ScheduleID, false)
	if err != nil || loaded.TriggerConfig.Git.LastSeenOID != testOID1 {
		t.Fatalf("baseline not persisted: got %+v, err=%v", loaded, err)
	}

	// 提交推进：应原子推进基线并入队 1 条幂等事件且唤醒调度器。
	writeLooseRef(t, gitDir, "main", testOID2+"\n")
	if err := watcher.SyncAndScanOnce(ctx); err != nil {
		t.Fatalf("second SyncAndScanOnce: %v", err)
	}
	if !drainWakeup(wakeup) {
		t.Fatalf("expected wakeup triggered on branch advance")
	}
	pending, err = store.CountPendingAutomationEvents(ctx, sched.ScheduleID)
	if err != nil || pending != 1 {
		t.Fatalf("pending after advance = (%d, %v), want (1, nil)", pending, err)
	}

	// 再次扫描无变化：零写库、不重复触发。
	if err := watcher.SyncAndScanOnce(ctx); err != nil {
		t.Fatalf("third SyncAndScanOnce: %v", err)
	}
	if drainWakeup(wakeup) {
		t.Fatalf("expected no duplicate wakeup when OID unchanged")
	}
	pending, err = store.CountPendingAutomationEvents(ctx, sched.ScheduleID)
	if err != nil || pending != 1 {
		t.Fatalf("pending after noop scan = (%d, %v), want (1, nil)", pending, err)
	}

	// 通过 ClaimDueAutomationWork 校验入箱事件的 TriggerKey 与 PayloadSummary 格式。
	claimed, _, err := store.ClaimDueAutomationWork(ctx, time.Now().UTC(), 4, 4, time.Minute, nil)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimDueAutomationWork = (%d runs, %v), want 1", len(claimed), err)
	}
	wantKey := "git:repo_1:refs/heads/main:" + testOID2
	wantSummary := "branch=refs/heads/main commit=" + testOID2[:7]
	if claimed[0].TriggerKey != wantKey || claimed[0].PayloadSummary != wantSummary {
		t.Fatalf("unexpected claimed event: key=%q summary=%q", claimed[0].TriggerKey, claimed[0].PayloadSummary)
	}

	// 测试 packed-refs 分支推进（删除松散引用，改由 packed-refs 推进到 testOID3）。
	if err := os.Remove(filepath.Join(gitDir, "refs", "heads", "main")); err != nil {
		t.Fatalf("remove loose ref: %v", err)
	}
	packed := "# pack-refs with: peeled\n" + testOID3 + " refs/heads/main\n"
	if err := os.WriteFile(filepath.Join(gitDir, "packed-refs"), []byte(packed), 0o644); err != nil {
		t.Fatalf("write packed-refs: %v", err)
	}
	if err := watcher.SyncAndScanOnce(ctx); err != nil {
		t.Fatalf("packed-refs SyncAndScanOnce: %v", err)
	}
	if !drainWakeup(wakeup) {
		t.Fatalf("expected wakeup on packed-refs branch advance")
	}
	pending, err = store.CountPendingAutomationEvents(ctx, sched.ScheduleID)
	if err != nil || pending != 1 {
		t.Fatalf("pending after packed-refs advance = (%d, %v), want (1, nil)", pending, err)
	}
	assertNoGitHooksWritten(t, gitDir)
}

func TestGitTriggerWatcher_FSNotifyRealtimeTrigger(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := openTestGitAutomationStore(t)
	wakeup := NewWakeup()

	repo := t.TempDir()
	initFakeGitRepo(t, repo)
	gitDir := filepath.Join(repo, ".git")
	writeLooseRef(t, gitDir, "main", testOID1+"\n")

	sched := createTestGitSchedule(t, store, "auto_git_fs", "repo_fs", "main", testOID1)
	watcher, err := NewGitTriggerWatcher(GitTriggerWatcherOptions{
		Repo:         store,
		Wakeup:       wakeup,
		ScanInterval: 30 * time.Second, // 远大于测试超时，确保由 fsnotify 实时驱动而非周期兜底
		Debounce:     30 * time.Millisecond,
		ResolveRepoPath: func(_ context.Context, repoID string) (string, error) {
			if repoID == "repo_fs" {
				return repo, nil
			}
			return "", contracts.ErrNotFound
		},
	})
	if err != nil {
		t.Fatalf("NewGitTriggerWatcher: %v", err)
	}

	if err := watcher.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 验证 Start 幂等性。
	if err := watcher.Start(ctx); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	defer func() {
		watcher.Stop()
		watcher.Stop() // 验证 Stop 幂等性。
	}()

	// 模拟分支提交推进（通过原子写临时文件再重命名，贴近真实 git 写 ref 行为）。
	tmpRef := filepath.Join(gitDir, "refs", "heads", "main.lock")
	dstRef := filepath.Join(gitDir, "refs", "heads", "main")
	if err := os.WriteFile(tmpRef, []byte(testOID2+"\n"), 0o644); err != nil {
		t.Fatalf("write temp ref: %v", err)
	}
	if err := os.Rename(tmpRef, dstRef); err != nil {
		t.Fatalf("rename ref: %v", err)
	}

	select {
	case <-wakeup.C():
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for fsnotify real-time git trigger wakeup")
	}

	pending, err := store.CountPendingAutomationEvents(ctx, sched.ScheduleID)
	if err != nil || pending != 1 {
		t.Fatalf("pending after fsnotify trigger = (%d, %v), want (1, nil)", pending, err)
	}
	loaded, err := store.GetAutomationSchedule(ctx, sched.ScheduleID, false)
	if err != nil || loaded.TriggerConfig.Git.LastSeenOID != testOID2 {
		t.Fatalf("expected LastSeenOID=%s after fsnotify trigger, got %+v (err=%v)", testOID2, loaded, err)
	}
	assertNoGitHooksWritten(t, gitDir)
}
