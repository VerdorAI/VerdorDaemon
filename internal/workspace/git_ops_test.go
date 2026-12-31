package workspace

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestGetFileDiffVariants(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := initTempGitRepo(t)
	writeFixture(t, root, "README.md", []byte("# Staged\n"))
	if _, err := m.StageWorkspaceFiles(ctx, root, []string{"README.md"}, false); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, root, "README.md", []byte("# Staged\nworking edit\n"))
	writeFixture(t, root, "新文件.txt", []byte("new\nsecond\n"))
	writeFixture(t, root, "bitmap.bin", []byte{0, 0xff, 0x12, 0x34})
	writeFixture(t, root, "large.txt", []byte(strings.Repeat("revision line\n", 45_000)))
	if err := os.Remove(filepath.Join(root, "internal/service/auth.go")); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name, file, marker          string
		staged, binary, truncated   bool
		limit, adds, deletes, hunks uint32
	}{
		{name: "staged", file: "README.md", staged: true, marker: "+# Staged", limit: 1024, adds: 1, deletes: 1, hunks: 1},
		{name: "unified_worktree", file: "README.md", marker: "+working edit", limit: 1024, adds: 2, deletes: 1, hunks: 1},
		{name: "untracked", file: "新文件.txt", marker: "+second", limit: 1024, adds: 2, hunks: 1},
		{name: "binary", file: "bitmap.bin", marker: "Binary files", binary: true, limit: 1024},
		{name: "deleted", file: "internal/service/auth.go", marker: "-package service", limit: 1024, deletes: 1, hunks: 1},
		{name: "requested limit", file: "large.txt", marker: "diff --git", limit: 128, truncated: true, adds: 45_000, hunks: 1},
		{name: "hard limit", file: "large.txt", marker: "diff --git", limit: 600_000, truncated: true, adds: 45_000, hunks: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := m.GetFileDiff(ctx, root, tc.file, tc.staged, 2, tc.limit)
			patch := resp.GetUnifiedDiff()
			if err != nil || !strings.Contains(patch, tc.marker) || resp.GetAdditions() != tc.adds ||
				resp.GetDeletions() != tc.deletes || resp.GetHunkCount() != tc.hunks ||
				resp.GetIsBinary() != tc.binary || resp.GetTruncated() != tc.truncated {
				t.Fatalf("patch size=%d added=%d deleted=%d hunks=%d binary=%v truncated=%v err=%v",
					len(patch), resp.GetAdditions(), resp.GetDeletions(), resp.GetHunkCount(),
					resp.GetIsBinary(), resp.GetTruncated(), err)
			}
			if tc.truncated && len(patch) != min(int(tc.limit), 524_288) {
				t.Fatalf("truncated patch size=%d", len(patch))
			}
		})
	}
}

func TestGetFileDiffRenameAndConflict(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	t.Run("rename", func(t *testing.T) {
		root := initTempGitRepo(t)
		testGit(t, root, "", "mv", "--", "README.md", "改名.md")
		resp, err := m.GetFileDiff(ctx, root, "改名.md", true, 3, 1024)
		if err != nil || !strings.Contains(resp.GetUnifiedDiff(), "rename from README.md") || resp.GetHunkCount() != 0 {
			t.Fatalf("rename diff: %v, %v", resp, err)
		}
	})
	t.Run("conflict", func(t *testing.T) {
		root := initTempGitRepo(t)
		ours := testGit(t, root, "ours line\n", "hash-object", "-w", "--stdin")
		theirs := testGit(t, root, "theirs line\n", "hash-object", "-w", "--stdin")
		testGit(t, root, "", "update-index", "--force-remove", "--", "README.md")
		testGit(t, root, "100644 "+ours+" 2\tREADME.md\n100644 "+theirs+" 3\tREADME.md\n", "update-index", "--index-info")
		conflicted := "<<<<<<< HEAD\nours line\n=======\ntheirs line\n>>>>>>> branch\n"
		writeFixture(t, root, "README.md", []byte(conflicted))
		resp, err := m.GetFileDiff(ctx, root, "README.md", false, 2, 1024)
		if err != nil || !strings.Contains(resp.GetUnifiedDiff(), "+<<<<<<< HEAD") ||
			resp.GetAdditions() != 4 || resp.GetDeletions() != 0 || resp.GetHunkCount() != 1 {
			t.Fatalf("conflict diff: %v, %v", resp, err)
		}
		if _, err := m.DiscardWorkspaceFiles(ctx, root, []string{"README.md"}); !errors.Is(err, contracts.ErrPreconditionFailed) {
			t.Fatalf("discard unresolved conflict: %v", err)
		}
		status, err := m.StageWorkspaceFiles(ctx, root, []string{"README.md"}, false)
		if err != nil || len(status.GetChanges()) != 1 || status.GetChanges()[0].GetStatus() != "M" {
			t.Fatalf("stage conflict resolution: %v, %v", status, err)
		}
	})
}

func TestWorkspaceGitWriteLifecycle(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := t.TempDir()
	testGit(t, root, "", "init", "-b", "wave")
	testGit(t, root, "", "config", "user.name", "Workspace Fixture")
	testGit(t, root, "", "config", "user.email", "workspace@example.test")
	testGit(t, root, "", "config", "commit.gpgsign", "false")
	testGit(t, root, "", "config", "core.hooksPath", t.TempDir())
	writeFixture(t, root, "--message", []byte("initial fixture\n"))

	for _, unstage := range []bool{false, true, false} {
		status, err := m.StageWorkspaceFiles(ctx, root, nil, unstage)
		if err != nil || len(status.GetChanges()) != 1 {
			t.Fatalf("unstage=%t: %v, %v", unstage, status, err)
		}
		porcelain := testGit(t, root, "", "status", "--porcelain=v1")
		wantStaged := !unstage
		gotStaged := strings.HasPrefix(porcelain, "A")
		if gotStaged != wantStaged {
			t.Fatalf("unstage=%t: real porcelain=%q", unstage, porcelain)
		}
	}
	if _, _, err := m.CommitWorkspaceChanges(ctx, root, " \n", false); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("empty commit message: %v", err)
	}
	hash, status, err := m.CommitWorkspaceChanges(ctx, root, "First workspace commit", false)
	if err != nil || hash == "" || status.GetDirty() || status.GetHeadCommit() != hash {
		t.Fatalf("first commit: %q, %v, %v", hash, status, err)
	}

	writeFixture(t, root, "--message", []byte("staged edit\n"))
	writeFixture(t, root, "untouched.md", []byte("untracked companion"))
	writeFixture(t, root, ":(glob)*.md", []byte("literal name"))
	status, err = m.StageWorkspaceFiles(ctx, root, []string{"--message", ":(glob)*.md"}, false)
	if err != nil || len(status.GetChanges()) != 3 {
		t.Fatalf("literal path selection: %v, %v", status, err)
	}
	porcelain := testGit(t, root, "", "status", "--porcelain=v1")
	if !strings.Contains(porcelain, "?? untouched.md") {
		t.Fatalf("expected untouched.md to remain untracked in real index: %q", porcelain)
	}
	writeFixture(t, root, "--message", []byte("unsaved working edit\n"))
	status, err = m.DiscardWorkspaceFiles(ctx, root, []string{"untouched.md", "--message"})
	if err != nil || len(status.GetChanges()) != 1 || status.GetChanges()[0].GetPath() != ":(glob)*.md" {
		t.Fatalf("discard worktree changes: %v, %v", status, err)
	}
	got, err := os.ReadFile(filepath.Join(root, "--message"))
	if err != nil || !bytes.Equal(got, []byte("initial fixture\n")) {
		t.Fatalf("restored HEAD contents: %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(root, "untouched.md")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("untracked file survived discard: %v", err)
	}

	amended, status, err := m.CommitWorkspaceChanges(ctx, root, "", true)
	if err != nil || amended == "" || amended == hash || status.GetHeadCommit() != amended || status.GetDirty() {
		t.Fatalf("amend: %q, %v, %v", amended, status, err)
	}
	if got := testGit(t, root, "", "log", "-1", "--format=%s"); got != "First workspace commit" {
		t.Fatalf("amend changed message: %q", got)
	}
}

func TestWorkspaceGitPathBoundary(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root, outside := initTempGitRepo(t), t.TempDir()
	writeFixture(t, root, "README.md", []byte("keep this change\n"))
	writeFixture(t, outside, "private.txt", []byte("outside"))
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := m.DiscardWorkspaceFiles(ctx, root, nil); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("discard without paths: %v", err)
	}
	for _, tc := range []struct {
		file string
		want error
	}{
		{"../private.txt", contracts.ErrInvalidArgument},
		{"link/private.txt", os.ErrPermission},
	} {
		t.Run(tc.file, func(t *testing.T) {
			if _, err := m.GetFileDiff(ctx, root, tc.file, false, 3, 1024); !errors.Is(err, tc.want) {
				t.Fatalf("diff unsafe path: %v", err)
			}
			files := []string{"README.md", tc.file}
			if _, err := m.StageWorkspaceFiles(ctx, root, files, false); !errors.Is(err, tc.want) {
				t.Fatalf("stage unsafe path: %v", err)
			}
			if _, err := m.DiscardWorkspaceFiles(ctx, root, files); !errors.Is(err, tc.want) {
				t.Fatalf("discard unsafe path: %v", err)
			}
		})
	}
	patch, err := m.GetFileDiff(ctx, root, "README.md", false, 3, 1024)
	if err != nil || !strings.Contains(patch.GetUnifiedDiff(), "+keep this change") {
		t.Fatalf("invalid batch altered legitimate file: %v, %v", patch, err)
	}
}

func TestGitStatusPopulatesNumstatAndUntrackedCounts(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := initTempGitRepo(t)

	// 1. 构造同时存在已暂存与未暂存改动的 MM 文件
	writeFixture(t, root, "README.md", []byte("# Staged Line\n"))
	if _, err := m.StageWorkspaceFiles(ctx, root, []string{"README.md"}, false); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, root, "README.md", []byte("# Staged Line\nworking 1\nworking 2\n"))
	// 2. 构造未跟踪新增文本文件与二进制文件
	writeFixture(t, root, "added_notes.txt", []byte("line1\nline2\nline3"))
	writeFixture(t, root, "blob.bin", []byte{0x00, 0x01, 0x02, 0x03})

	status, err := m.GitStatus(ctx, root)
	if err != nil {
		t.Fatalf("GitStatus failed: %v", err)
	}

	byPath := make(map[string]int)
	for i, c := range status.GetChanges() {
		byPath[c.GetPath()] = i
	}

	// 统一 HEAD ↔ Worktree 净统计：原 1 行被替换为 3 行，合并显示为 +3 / -1。
	readme := status.GetChanges()[byPath["README.md"]]
	if !readme.GetHasStats() || readme.GetAdditions() != 3 || readme.GetDeletions() != 1 || readme.GetStaged() {
		t.Fatalf("unexpected unified stats for README.md: %+v", readme)
	}

	added := status.GetChanges()[byPath["added_notes.txt"]]
	if !added.GetHasStats() || added.GetAdditions() != 3 || added.GetDeletions() != 0 || added.GetIsBinary() {
		t.Fatalf("unexpected untracked text stats: %+v", added)
	}

	bin := status.GetChanges()[byPath["blob.bin"]]
	if !bin.GetHasStats() || !bin.GetIsBinary() {
		t.Fatalf("unexpected untracked binary stats: %+v", bin)
	}
}

func testGit(t *testing.T, root, input string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", root}, args...)...)
	cmd.Stdin = strings.NewReader(input)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}
