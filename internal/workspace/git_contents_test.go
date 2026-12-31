package workspace

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func runGitMust(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Verdor Test",
		"GIT_AUTHOR_EMAIL=test@verdor.dev",
		"GIT_COMMITTER_NAME=Verdor Test",
		"GIT_COMMITTER_EMAIL=test@verdor.dev",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestGetFileDiffContentsWorkspaceAndStagedAndUnborn(t *testing.T) {
	ctx := context.Background()
	m := NewManager()

	t.Run("unstaged staged untracked deleted rename", func(t *testing.T) {
		root := initTempGitRepo(t)
		writeFixture(t, root, "README.md", []byte("staged content\n"))
		if _, err := m.StageWorkspaceFiles(ctx, root, []string{"README.md"}, false); err != nil {
			t.Fatal(err)
		}
		writeFixture(t, root, "README.md", []byte("staged content\nworktree line\n"))
		writeFixture(t, root, "untracked.txt", []byte("hello untracked\n"))
		if err := os.Remove(filepath.Join(root, "internal/service/auth.go")); err != nil {
			t.Fatal(err)
		}

		// Unified worktree view (!staged): HEAD vs Worktree，必须返回 new_sha256
		unstaged, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: root,
			RelativePath:  "README.md",
			Staged:        false,
		})
		if err != nil {
			t.Fatal(err)
		}
		if unstaged.GetOldContent() != "# Demo\n" || unstaged.GetNewContent() != "staged content\nworktree line\n" {
			t.Fatalf("unexpected unified worktree contents: old=%q new=%q", unstaged.GetOldContent(), unstaged.GetNewContent())
		}
		if unstaged.GetNewSha256() == "" || unstaged.GetOldMissing() || unstaged.GetNewMissing() {
			t.Fatalf("expected non-empty new_sha256 and both present, got sha=%q oldMiss=%v newMiss=%v",
				unstaged.GetNewSha256(), unstaged.GetOldMissing(), unstaged.GetNewMissing())
		}

		// Staged: HEAD vs Index :0:，new_sha256 必须为空（强制只读保护）
		staged, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: root,
			RelativePath:  "README.md",
			Staged:        true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if staged.GetNewContent() != "staged content\n" || staged.GetNewSha256() != "" {
			t.Fatalf("unexpected staged response: new=%q sha=%q", staged.GetNewContent(), staged.GetNewSha256())
		}

		// Untracked: old_missing = true
		untracked, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: root,
			RelativePath:  "untracked.txt",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !untracked.GetOldMissing() || untracked.GetNewMissing() || untracked.GetNewContent() != "hello untracked\n" || untracked.GetNewSha256() == "" {
			t.Fatalf("unexpected untracked response: %+v", untracked)
		}

		// Deleted (.D): new_missing = true, new_sha256 == ""
		deleted, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: root,
			RelativePath:  "internal/service/auth.go",
		})
		if err != nil {
			t.Fatal(err)
		}
		if deleted.GetOldMissing() || !deleted.GetNewMissing() || deleted.GetNewSha256() != "" || !strings.Contains(deleted.GetOldContent(), "package service") {
			t.Fatalf("unexpected deleted response: %+v", deleted)
		}

		// Staged rename: 保留足够相似度令 Git 识别 R，自动解析 old_path 读取 HEAD 原文
		origReadme, err := os.ReadFile(filepath.Join(root, "README.md"))
		if err != nil {
			t.Fatal(err)
		}
		writeFixture(t, root, "README.md", append(origReadme, []byte("line-1\nline-2\nline-3\nline-4\n")...))
		runGitMust(t, root, "add", "README.md")
		runGitMust(t, root, "commit", "-q", "-m", "expand readme")
		runGitMust(t, root, "mv", "README.md", "DOCS.md")
		writeFixture(t, root, "DOCS.md", append(origReadme, []byte("line-1\nline-2\nline-3\nline-4\nrenamed extra\n")...))
		runGitMust(t, root, "add", "DOCS.md")
		renamed, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: root,
			RelativePath:  "DOCS.md",
			Staged:        true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if renamed.GetOldMissing() || !strings.Contains(renamed.GetOldContent(), "line-4") || !strings.Contains(renamed.GetNewContent(), "renamed extra") {
			t.Fatalf("expected rename old content from HEAD, got %+v", renamed)
		}
	})

	t.Run("unborn HEAD staged AM", func(t *testing.T) {
		dir := t.TempDir()
		runGitMust(t, dir, "init", "-q")
		writeFixture(t, dir, "first.txt", []byte("hello unborn\n"))
		runGitMust(t, dir, "add", "first.txt")

		resp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: dir,
			RelativePath:  "first.txt",
			Staged:        true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetOldMissing() || resp.GetNewMissing() || resp.GetNewContent() != "hello unborn\n" || resp.GetNewSha256() != "" {
			t.Fatalf("unexpected unborn HEAD staged response: %+v", resp)
		}
	})
}

func TestGetFileDiffContentsConflictsAndCommitHistory(t *testing.T) {
	ctx := context.Background()
	m := NewManager()

	t.Run("UU conflict returns base ours theirs with empty old_content", func(t *testing.T) {
		dir := t.TempDir()
		runGitMust(t, dir, "init", "-q")
		writeFixture(t, dir, "app.txt", []byte("line1\nbase\nline3\n"))
		runGitMust(t, dir, "add", "app.txt")
		runGitMust(t, dir, "commit", "-q", "-m", "base")

		runGitMust(t, dir, "checkout", "-q", "-b", "feature")
		writeFixture(t, dir, "app.txt", []byte("line1\ntheirs\nline3\n"))
		runGitMust(t, dir, "commit", "-q", "-am", "feature")

		runGitMust(t, dir, "checkout", "-q", "-")
		writeFixture(t, dir, "app.txt", []byte("line1\nours\nline3\n"))
		runGitMust(t, dir, "commit", "-q", "-am", "main")

		// 制造真实 UU 合并冲突
		cmd := exec.Command("git", "merge", "feature")
		cmd.Dir = dir
		_ = cmd.Run()

		resp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: dir,
			RelativePath:  "app.txt",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetIsConflict() || resp.GetConflictStatus() != "UU" {
			t.Fatalf("expected UU conflict, got conflict=%v status=%q", resp.GetIsConflict(), resp.GetConflictStatus())
		}
		if resp.GetOldContent() != "" {
			t.Fatalf("expected old_content empty during conflict, got %q", resp.GetOldContent())
		}
		if resp.GetBaseContent() != "line1\nbase\nline3\n" ||
			resp.GetOursContent() != "line1\nours\nline3\n" ||
			resp.GetTheirsContent() != "line1\ntheirs\nline3\n" {
			t.Fatalf("unexpected 3-stage contents: base=%q ours=%q theirs=%q",
				resp.GetBaseContent(), resp.GetOursContent(), resp.GetTheirsContent())
		}
		if resp.GetBaseMissing() || resp.GetOursMissing() || resp.GetTheirsMissing() || resp.GetNewSha256() == "" {
			t.Fatalf("unexpected missing flags or empty sha256: %+v", resp)
		}
	})

	t.Run("AA conflict sets base_missing=true", func(t *testing.T) {
		dir := t.TempDir()
		runGitMust(t, dir, "init", "-q")
		writeFixture(t, dir, "init.txt", []byte("init\n"))
		runGitMust(t, dir, "add", "init.txt")
		runGitMust(t, dir, "commit", "-q", "-m", "init")

		runGitMust(t, dir, "checkout", "-q", "-b", "branch-b")
		writeFixture(t, dir, "both.txt", []byte("from-b\n"))
		runGitMust(t, dir, "add", "both.txt")
		runGitMust(t, dir, "commit", "-q", "-m", "add-b")

		runGitMust(t, dir, "checkout", "-q", "-")
		writeFixture(t, dir, "both.txt", []byte("from-a\n"))
		runGitMust(t, dir, "add", "both.txt")
		runGitMust(t, dir, "commit", "-q", "-m", "add-a")

		cmd := exec.Command("git", "merge", "branch-b")
		cmd.Dir = dir
		_ = cmd.Run()

		resp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: dir,
			RelativePath:  "both.txt",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !resp.GetIsConflict() || !resp.GetBaseMissing() || resp.GetOursMissing() || resp.GetTheirsMissing() {
			t.Fatalf("expected AA with base_missing=true, got %+v", resp)
		}
		if resp.GetOursContent() != "from-a\n" || resp.GetTheirsContent() != "from-b\n" {
			t.Fatalf("unexpected AA contents: ours=%q theirs=%q", resp.GetOursContent(), resp.GetTheirsContent())
		}
	})

	t.Run("commit history root and merge parent_index", func(t *testing.T) {
		dir := t.TempDir()
		runGitMust(t, dir, "init", "-q")
		writeFixture(t, dir, "a.txt", []byte("v1\n"))
		runGitMust(t, dir, "add", "a.txt")
		runGitMust(t, dir, "commit", "-q", "-m", "root")
		rootHash := runGitMust(t, dir, "rev-parse", "HEAD")

		writeFixture(t, dir, "a.txt", []byte("v2\n"))
		runGitMust(t, dir, "commit", "-q", "-am", "second")
		secondHash := runGitMust(t, dir, "rev-parse", "HEAD")

		rootResp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: dir,
			RelativePath:  "a.txt",
			CommitHash:    rootHash,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !rootResp.GetOldMissing() || rootResp.GetNewContent() != "v1\n" || rootResp.GetNewSha256() != "" {
			t.Fatalf("unexpected root commit response: %+v", rootResp)
		}

		secondResp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: dir,
			RelativePath:  "a.txt",
			CommitHash:    secondHash,
		})
		if err != nil {
			t.Fatal(err)
		}
		if secondResp.GetOldContent() != "v1\n" || secondResp.GetNewContent() != "v2\n" || secondResp.GetNewSha256() != "" {
			t.Fatalf("unexpected second commit response: %+v", secondResp)
		}
	})
}

func TestGetFileDiffContentsSafetyGuards(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := initTempGitRepo(t)

	// 1. 非 UTF-8（GBK 字节序列）必须标 is_binary=true 防止 Proto3 序列化失败
	gbkBytes := []byte{0xc4, 0xe3, 0xba, 0xc3, '\n'}
	writeFixture(t, root, "gbk.txt", gbkBytes)
	gbkResp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
		WorkspaceRoot: root,
		RelativePath:  "gbk.txt",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !gbkResp.GetIsBinary() || gbkResp.GetNewContent() != "" {
		t.Fatalf("expected non-UTF8 file marked binary with empty content, got %+v", gbkResp)
	}

	// 2. 超过 1.5 MiB 硬上限必须返回 truncated=true 并清空正文（O(1) 截断）
	huge := bytes.Repeat([]byte("a"), maxDiffContentsSideBytes+256)
	writeFixture(t, root, "huge.txt", huge)
	hugeResp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
		WorkspaceRoot: root,
		RelativePath:  "huge.txt",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !hugeResp.GetTruncated() || hugeResp.GetNewContent() != "" || hugeResp.GetOldContent() != "" {
		t.Fatalf("expected huge file truncated with empty content, got truncated=%v lenNew=%d", hugeResp.GetTruncated(), len(hugeResp.GetNewContent()))
	}

	// 3. Git mode 120000 符号链接必须拒绝展开（is_binary=true）
	if runtime.GOOS != "windows" {
		linkPath := filepath.Join(root, "link.txt")
		if err := os.Symlink("README.md", linkPath); err != nil {
			t.Fatal(err)
		}
		runGitMust(t, root, "add", "link.txt")
		linkResp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
			WorkspaceRoot: root,
			RelativePath:  "link.txt",
			Staged:        true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !linkResp.GetIsBinary() || linkResp.GetNewContent() != "" {
			t.Fatalf("expected git mode 120000 symlink rejected as binary, got %+v", linkResp)
		}
	}
}
