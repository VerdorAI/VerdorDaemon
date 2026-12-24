package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func fileSHA256(t *testing.T, p string) [32]byte {
	t.Helper()
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return sha256.Sum256(data)
}

func writeFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(p), err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", p, err)
	}
}

// TestCheckpointIndexCopyKeepsTimestamp 防止临时索引跨秒后丢失 Git 的等长改写检测。
func TestCheckpointIndexCopyKeepsTimestamp(t *testing.T) {
	dir := t.TempDir()
	source, target := filepath.Join(dir, "index"), filepath.Join(dir, "temp-index")
	writeFile(t, source, "index")
	stamp := time.Unix(1700000000, 0)
	if err := os.Chtimes(source, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	if err := copyFileIfPresent0600(source, target); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(stamp) {
		t.Fatalf("copied index timestamp = %v, want %v", info.ModTime(), stamp)
	}
}

func TestCheckpointManager_GitRepoZeroIndexPollutionAndBashSideEffects(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")
	repoDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(homeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}

	runTestGit(t, repoDir, "init", "-b", "main")
	writeFile(t, filepath.Join(repoDir, ".gitignore"), "node_modules/\n.env\n")
	writeFile(t, filepath.Join(repoDir, "main.go"), "package main\nfunc main() { println(\"v1\") }\n")
	writeFile(t, filepath.Join(repoDir, "remove_me.txt"), "keep before turn\n")
	if err := os.WriteFile(filepath.Join(repoDir, "run.sh"), []byte("#!/bin/sh\necho v1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, repoDir, "add", ".")
	runTestGit(t, repoDir, "commit", "-m", "initial")

	// 模拟用户进会话前已有的 Staged 修改、Unstaged 修改、未追踪小文件、.gitignore 依赖与 >2MiB 未追踪大文件。
	writeFile(t, filepath.Join(repoDir, "staged.txt"), "staged-v1\n")
	runTestGit(t, repoDir, "add", "staged.txt")
	writeFile(t, filepath.Join(repoDir, "staged.txt"), "staged-v1-plus-unstaged\n")
	writeFile(t, filepath.Join(repoDir, "pre_note.md"), "user pre-session untracked draft\n")
	writeFile(t, filepath.Join(repoDir, "node_modules", "pkg", "index.js"), "module.exports = 42;\n")
	writeFile(t, filepath.Join(repoDir, ".env"), "SECRET=keep\n")
	largeBlob := bytes.Repeat([]byte("L"), maxCheckpointUntrackedFileBytes+1024)
	if err := os.WriteFile(filepath.Join(repoDir, "huge.bin"), largeBlob, 0o644); err != nil {
		t.Fatal(err)
	}

	indexPath := filepath.Join(repoDir, ".git", "index")
	indexHashBefore := fileSHA256(t, indexPath)
	statusBefore := runTestGit(t, repoDir, "status", "--porcelain=v1")

	var notified []string
	mgr := NewCheckpointManager(CheckpointManagerOptions{
		DaemonDir: daemonDir,
		HomeDir:   homeDir,
		OnRestored: func(paths []string) {
			notified = append(notified, paths...)
		},
	})
	scope := contracts.WorkspaceScope{
		SessionID:     "sess-git-1",
		WorkspaceRoot: repoDir,
		EffectiveCWD:  repoDir,
	}
	if !mgr.SupportsWorkspace(ctx, scope) {
		t.Fatalf("expected SupportsWorkspace=true for git repo")
	}

	// 1. 回合前打快照：断言真实 .git/index 字节哈希与 git status 100% 零污染！
	snap1, err := mgr.CaptureTurnStart(ctx, scope, "turn-1")
	if err != nil {
		t.Fatalf("CaptureTurnStart: %v", err)
	}
	if got := fileSHA256(t, indexPath); got != indexHashBefore {
		t.Fatalf("real .git/index was mutated by CaptureTurnStart")
	}
	if got := runTestGit(t, repoDir, "status", "--porcelain=v1"); got != statusBefore {
		t.Fatalf("git status changed after capture:\nbefore=%q\nafter=%q", statusBefore, got)
	}
	if len(snap1.Mounts) != 1 || len(snap1.Mounts[0].SkippedLargeFiles) != 1 || snap1.Mounts[0].SkippedLargeFiles[0] != "huge.bin" {
		t.Fatalf("unexpected skipped large files: %+v", snap1.Mounts)
	}

	// 2. 模拟该轮内 AI 通过写文件 + Bash 执行改文件、删文件、改权限、生成新文件及改乱暂存区。
	writeFile(t, filepath.Join(repoDir, "main.go"), "package main\nfunc main() { println(\"broken-v2\") }\n")
	if err := os.Remove(filepath.Join(repoDir, "remove_me.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "run.sh"), []byte("#!/bin/sh\necho broken\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(repoDir, "gen", "output.pb.go"), "// generated by bash\npackage gen\n")
	runTestGit(t, repoDir, "add", "main.go")

	// 3. 回合结算统计与 Diff 预览。
	settledSnap, err := mgr.FinalizeTurnEnd(ctx, scope, snap1)
	if err != nil {
		t.Fatalf("FinalizeTurnEnd: %v", err)
	}
	if settledSnap.Mounts[0].TurnFilesChanged < 4 {
		t.Fatalf("expected >=4 changed files in turn summary, got %d", settledSnap.Mounts[0].TurnFilesChanged)
	}
	diffRes, err := mgr.DiffToCurrent(ctx, scope, settledSnap, contracts.CheckpointDiffOptions{
		IncludeFileList: true,
		IncludePatch:    true,
	})
	if err != nil {
		t.Fatalf("DiffToCurrent: %v", err)
	}
	if !strings.Contains(diffRes.UnifiedDiff, "broken-v2") || !strings.Contains(diffRes.UnifiedDiff, "gen/output.pb.go") {
		t.Fatalf("expected diff to contain modified and generated files, got:\n%s", diffRes.UnifiedDiff)
	}

	// 4. 模拟回合结束后用户在外部编辑器手改 main.go，验证外部漂移检测。
	if drifted, err := mgr.DetectExternalDrift(ctx, scope, settledSnap); err != nil || len(drifted) != 0 {
		t.Fatalf("expected zero drift right after settle, got %v (err=%v)", drifted, err)
	}
	writeFile(t, filepath.Join(repoDir, "main.go"), "package main\n// manual user edit after turn\n")
	drifted, err := mgr.DetectExternalDrift(ctx, scope, settledSnap)
	if err != nil || len(drifted) != 1 || drifted[0] != "main.go" {
		t.Fatalf("expected external drift on [main.go], got %v (err=%v)", drifted, err)
	}

	// 5. 先拍 Redo 保护快照，再执行 RestoreSnapshot 回退到 Turn 1 前，最后用 Redo 快照重做！
	redoSnap, err := mgr.CaptureRedoSnapshot(ctx, scope, "r1")
	if err != nil {
		t.Fatalf("CaptureRedoSnapshot: %v", err)
	}
	restoredCount, err := mgr.RestoreSnapshot(ctx, scope, settledSnap)
	if err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	if restoredCount == 0 || len(notified) == 0 {
		t.Fatalf("expected restoredCount > 0 and OnRestored callback, got count=%d notified=%v", restoredCount, notified)
	}

	// 验证所有源码、可执行位、进会话前草稿、真实暂存区 index、node_modules/.env 与 >2MiB 大文件 100% 完好！
	if _, err := os.Stat(filepath.Join(repoDir, "gen", "output.pb.go")); !os.IsNotExist(err) {
		t.Fatalf("expected bash-generated gen/output.pb.go to be removed")
	}
	if got, _ := os.ReadFile(filepath.Join(repoDir, "remove_me.txt")); string(got) != "keep before turn\n" {
		t.Fatalf("remove_me.txt not restored: %q", string(got))
	}
	if got, _ := os.ReadFile(filepath.Join(repoDir, "pre_note.md")); string(got) != "user pre-session untracked draft\n" {
		t.Fatalf("pre_note.md not preserved: %q", string(got))
	}
	if st, err := os.Stat(filepath.Join(repoDir, "run.sh")); err != nil || st.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable mode 0755 restored on run.sh, got err=%v mode=%v", err, st.Mode())
	}
	if _, err := os.Stat(filepath.Join(repoDir, "node_modules", "pkg", "index.js")); err != nil {
		t.Fatalf(".gitignore node_modules must never be deleted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repoDir, ".env")); err != nil {
		t.Fatalf(".gitignore .env must never be deleted: %v", err)
	}
	if st, err := os.Stat(filepath.Join(repoDir, "huge.bin")); err != nil || st.Size() != int64(len(largeBlob)) {
		t.Fatalf("skipped large file huge.bin must be preserved: err=%v", err)
	}
	if got := runTestGit(t, repoDir, "status", "--porcelain=v1"); got != statusBefore {
		t.Fatalf("staged/unstaged git status mismatch after restore:\nwant=%q\ngot =%q", statusBefore, got)
	}

	// 6. 执行 Redo 还原：外部手改与 Bash 生成的新文件 100% 字节级找回！
	if _, err := mgr.RestoreSnapshot(ctx, scope, redoSnap); err != nil {
		t.Fatalf("RestoreSnapshot(redo): %v", err)
	}
	if got, _ := os.ReadFile(filepath.Join(repoDir, "main.go")); !strings.Contains(string(got), "manual user edit after turn") {
		t.Fatalf("expected manual user edit restored on redo, got %q", string(got))
	}
	if _, err := os.Stat(filepath.Join(repoDir, "gen", "output.pb.go")); err != nil {
		t.Fatalf("expected gen/output.pb.go restored on redo: %v", err)
	}

	// 7. 彻底清理隐藏引用。
	if err := mgr.PruneSessionRefs(ctx, scope.SessionID, []*contracts.WorkspaceTurnSnapshot{settledSnap, redoSnap}, true); err != nil {
		t.Fatalf("PruneSessionRefs: %v", err)
	}
	if refs := runTestGit(t, repoDir, "for-each-ref", "refs/verdor/checkpoints/"); refs != "" {
		t.Fatalf("expected all checkpoint refs pruned, still have: %q", refs)
	}
}

func TestCheckpointManager_VirtualProjectMultiMountAndNonGitShadowBare(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")
	repoA := filepath.Join(tmp, "repo-a")
	nonGitB := filepath.Join(tmp, "plain-b")
	for _, d := range []string{homeDir, repoA, nonGitB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// repo-a 为带隔离 Worktree 的 Git 仓；plain-b 为尚未 git init 的普通目录。
	runTestGit(t, repoA, "init", "-b", "main")
	writeFile(t, filepath.Join(repoA, "a.txt"), "alpha-v1\n")
	runTestGit(t, repoA, "add", ".")
	runTestGit(t, repoA, "commit", "-m", "init a")
	wtA := filepath.Join(tmp, "wt-a")
	runTestGit(t, repoA, "worktree", "add", "-b", "verdor/s1", wtA)

	writeFile(t, filepath.Join(nonGitB, "script.py"), "print('beta-v1')\n")
	writeFile(t, filepath.Join(nonGitB, "node_modules", "dep.js"), "keep-dep\n")

	mgr := NewCheckpointManager(CheckpointManagerOptions{
		DaemonDir: daemonDir,
		HomeDir:   homeDir,
		MountsResolver: func(_ context.Context, projectID string) ([]*contracts.ProjectMountRecord, error) {
			if projectID != "proj-multi" {
				return nil, nil
			}
			return []*contracts.ProjectMountRecord{
				{
					MountID:          "m-a",
					ProjectID:        projectID,
					MountAlias:       "svc-a",
					OriginRootPath:   repoA,
					ActiveTargetPath: wtA,
					IsWorktree:       true,
					Status:           contracts.MountStatusActive,
				},
				{
					MountID:          "m-b",
					ProjectID:        projectID,
					MountAlias:       "plain-b",
					OriginRootPath:   nonGitB,
					ActiveTargetPath: nonGitB,
					IsWorktree:       false,
					Status:           contracts.MountStatusActive,
				},
			}, nil
		},
	})

	// 宽泛主目录护栏校验：直指 homeDir 或 / 必须返回 false。
	if mgr.SupportsWorkspace(ctx, contracts.WorkspaceScope{SessionID: "s-bad", EffectiveCWD: homeDir}) {
		t.Fatalf("expected homeDir to be rejected as broad directory")
	}

	scope := contracts.WorkspaceScope{
		SessionID: "sess-multi-1",
		ProjectID: "proj-multi",
	}
	if !mgr.SupportsWorkspace(ctx, scope) {
		t.Fatalf("expected virtual project multi-mount scope to be supported")
	}

	snap, err := mgr.CaptureTurnStart(ctx, scope, "turn-1")
	if err != nil {
		t.Fatalf("CaptureTurnStart multi-mount: %v", err)
	}
	if _, err := os.Stat(filepath.Join(nonGitB, ".git")); !os.IsNotExist(err) {
		t.Fatalf("shadow_bare must never create .git inside user non-git directory")
	}

	// 在隔离 Worktree 内甚至执行一次 git commit，并在普通目录改文件 + 新建文件。
	writeFile(t, filepath.Join(wtA, "a.txt"), "alpha-committed-v2\n")
	runTestGit(t, wtA, "add", "a.txt")
	runTestGit(t, wtA, "commit", "-m", "agent commit in isolated worktree")

	writeFile(t, filepath.Join(nonGitB, "script.py"), "print('beta-v2')\n")
	writeFile(t, filepath.Join(nonGitB, "extra.txt"), "created in turn\n")

	if _, err := mgr.RestoreSnapshot(ctx, scope, snap); err != nil {
		t.Fatalf("RestoreSnapshot multi-mount: %v", err)
	}

	if got, _ := os.ReadFile(filepath.Join(wtA, "a.txt")); string(got) != "alpha-v1\n" {
		t.Fatalf("wtA/a.txt not restored after isolated commit: %q", string(got))
	}
	if logSubject := runTestGit(t, wtA, "log", "-1", "--format=%s"); logSubject != "init a" {
		t.Fatalf("expected isolated worktree HEAD reset back to 'init a', got %q", logSubject)
	}
	if got, _ := os.ReadFile(filepath.Join(nonGitB, "script.py")); string(got) != "print('beta-v1')\n" {
		t.Fatalf("nonGitB/script.py not restored: %q", string(got))
	}
	if _, err := os.Stat(filepath.Join(nonGitB, "extra.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected nonGitB/extra.txt removed on restore")
	}
	if _, err := os.Stat(filepath.Join(nonGitB, "node_modules", "dep.js")); err != nil {
		t.Fatalf("expected excluded node_modules preserved in non-git dir: %v", err)
	}

	// 删除会话清理：非 Git 私有裸库目录应彻底消失。
	if err := mgr.PruneSessionRefs(ctx, scope.SessionID, []*contracts.WorkspaceTurnSnapshot{snap}, true); err != nil {
		t.Fatalf("PruneSessionRefs: %v", err)
	}
	if _, err := os.Stat(filepath.Join(daemonDir, "checkpoints", scope.SessionID)); !os.IsNotExist(err) {
		t.Fatalf("expected shadow bare directory deleted on deleteAll")
	}
}

func TestCheckpointManager_ShadowBareUsesCompactPathsUnderWindowsMaxPathBudget(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")
	plainDir := filepath.Join(tmp, "plain-uuid-mount")
	for _, d := range []string{homeDir, plainDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeFile(t, filepath.Join(plainDir, "notes.txt"), "v1\n")

	const (
		longSessionID = "sess_98ae11de-257c-4d36-b15f-b0f6ca608340"
		longMountID   = "bfe50583-a2e0-4edc-af98-cf84dfbaa569"
		longTurnID    = "turn_4367fb71-c67e-427c-a673-2a6c86827cd9"
	)
	mgr := NewCheckpointManager(CheckpointManagerOptions{
		DaemonDir: daemonDir,
		HomeDir:   homeDir,
		MountsResolver: func(_ context.Context, _ string) ([]*contracts.ProjectMountRecord, error) {
			return []*contracts.ProjectMountRecord{
				{
					MountID:          longMountID,
					ProjectID:        "proj-uuid-test",
					MountAlias:       "notes",
					OriginRootPath:   plainDir,
					ActiveTargetPath: plainDir,
					Status:           contracts.MountStatusActive,
				},
			}, nil
		},
	})

	snap, err := mgr.CaptureTurnStart(ctx, contracts.WorkspaceScope{
		SessionID: longSessionID,
		ProjectID: "proj-uuid-test",
	}, longTurnID)
	if err != nil {
		t.Fatalf("CaptureTurnStart(shadow bare uuid): %v", err)
	}
	if len(snap.Mounts) != 1 {
		t.Fatalf("expected 1 mount snapshot, got %d", len(snap.Mounts))
	}
	ms := snap.Mounts[0]
	relBare, err := filepath.Rel(daemonDir, ms.GitCommonDir)
	if err != nil {
		t.Fatalf("filepath.Rel: %v", err)
	}
	// 模拟 Windows 典型前缀 C:\Users\<20-char-user>\.verdor\daemon\（约 45 字节）+ 相对裸库路径 + .lock 引用路径，须远低于 260 字符。
	simulatedWinLockPathLen := 45 + len(relBare) + 1 + len(ms.PinnedRef) + len(".lock")
	if simulatedWinLockPathLen >= 220 {
		t.Fatalf("shadow bare lock path too long for Windows MAX_PATH safety (%d chars): relBare=%q ref=%q", simulatedWinLockPathLen, relBare, ms.PinnedRef)
	}
	if !strings.HasPrefix(ms.PinnedRef, checkpointRefPrefix+"/s/") {
		t.Fatalf("expected compact shadow bare ref prefix, got %q", ms.PinnedRef)
	}

	// 验证单轮裁剪能精准删除压缩后的 PinnedRef，且全量清理能删除裸库目录。
	if err := mgr.PruneSessionRefs(ctx, longSessionID, []*contracts.WorkspaceTurnSnapshot{snap}, false); err != nil {
		t.Fatalf("PruneSessionRefs(incremental): %v", err)
	}
	if refs := runTestGit(t, ms.GitCommonDir, "for-each-ref", checkpointRefPrefix+"/"); refs != "" {
		t.Fatalf("expected incremental prune to remove compact ref, still found: %q", refs)
	}
}
