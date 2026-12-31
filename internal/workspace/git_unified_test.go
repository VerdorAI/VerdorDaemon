package workspace

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestUnifiedGitStatusDetectsUnstagedCrossDirRenameWithoutMutatingRealIndex(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := initTempGitRepo(t)

	origHandler := strings.Join([]string{
		"package handler",
		"",
		"func Handle(name string) string {",
		"\tif name == \"\" {",
		"\t\treturn \"anonymous\"",
		"\t}",
		"\treturn \"hello \" + name",
		"}",
		"",
	}, "\n")
	writeFixture(t, root, "pkg/old/handler.go", []byte(origHandler))
	writeFixture(t, root, "keep.txt", []byte("keep v1\n"))
	testGit(t, root, "", "add", "pkg/old/handler.go", "keep.txt")
	testGit(t, root, "", "commit", "-m", "add handler and keep")

	// 在真实索引中暂存无关文件 keep.txt，确认虚拟索引绝不污染真实 `.git/index`。
	writeFixture(t, root, "keep.txt", []byte("keep v2\n"))
	testGit(t, root, "", "add", "keep.txt")

	// 执行未暂存跨目录移动 + 少量编辑。
	if err := os.Remove(filepath.Join(root, "pkg/old/handler.go")); err != nil {
		t.Fatal(err)
	}
	renamedContent := origHandler + "// moved across folders\n// second comment\n"
	writeFixture(t, root, "pkg/new/controller.go", []byte(renamedContent))

	indexBefore, err := os.ReadFile(filepath.Join(root, ".git", "index"))
	if err != nil {
		t.Fatal(err)
	}
	porcelainBefore := testGit(t, root, "", "status", "--porcelain=v1")

	status, err := m.GitStatus(ctx, root)
	if err != nil {
		t.Fatalf("GitStatus failed: %v", err)
	}
	if !status.GetIsGitRepo() || !status.GetDirty() {
		t.Fatalf("expected dirty git repo, got %+v", status)
	}

	byPath := make(map[string]*corev1.GitFileChange, len(status.GetChanges()))
	for _, ch := range status.GetChanges() {
		byPath[ch.GetPath()] = ch
	}

	if _, hasDeletedOld := byPath["pkg/old/handler.go"]; hasDeletedOld {
		t.Fatalf("old path should be folded into rename entry, got %+v", status.GetChanges())
	}
	renamed, ok := byPath["pkg/new/controller.go"]
	if !ok {
		t.Fatalf("expected renamed entry pkg/new/controller.go, got %+v", status.GetChanges())
	}
	if renamed.GetStatus() != "R" || renamed.GetOldPath() != "pkg/old/handler.go" || renamed.GetStaged() {
		t.Fatalf("unexpected rename metadata: %+v", renamed)
	}
	if !renamed.GetHasStats() || renamed.GetAdditions() != 2 || renamed.GetDeletions() != 0 {
		t.Fatalf("unexpected rename numstat: %+v", renamed)
	}

	keep, ok := byPath["keep.txt"]
	if !ok || keep.GetStatus() != "M" || keep.GetStaged() || !keep.GetHasStats() || keep.GetAdditions() != 1 || keep.GetDeletions() != 1 {
		t.Fatalf("unexpected keep.txt unified change: %+v", keep)
	}

	// 验证真实 `.git/index` 与真实 porcelain 状态纹丝未动。
	indexAfter, err := os.ReadFile(filepath.Join(root, ".git", "index"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(indexBefore, indexAfter) {
		t.Fatal("real .git/index bytes were mutated by virtual diff")
	}
	if porcelainAfter := testGit(t, root, "", "status", "--porcelain=v1"); porcelainAfter != porcelainBefore {
		t.Fatalf("real porcelain status mutated:\nbefore:\n%s\nafter:\n%s", porcelainBefore, porcelainAfter)
	}

	// GetFileDiff(staged=false) 应输出包含 rename from/to 与新增行的补丁。
	diffResp, err := m.GetFileDiff(ctx, root, "pkg/new/controller.go", false, 3, 4096)
	if err != nil {
		t.Fatalf("GetFileDiff rename failed: %v", err)
	}
	patch := diffResp.GetUnifiedDiff()
	if !strings.Contains(patch, "rename from pkg/old/handler.go") ||
		!strings.Contains(patch, "rename to pkg/new/controller.go") ||
		!strings.Contains(patch, "+// moved across folders") {
		t.Fatalf("unexpected rename patch:\n%s", patch)
	}

	// GetFileDiffContents(staged=false) 即使不传 old_relative_path 也应自动从 HEAD:oldPath 读取原文。
	contentsResp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
		WorkspaceRoot: root,
		RelativePath:  "pkg/new/controller.go",
		Staged:        false,
	})
	if err != nil {
		t.Fatalf("GetFileDiffContents rename failed: %v", err)
	}
	if contentsResp.GetOldMissing() || contentsResp.GetNewMissing() ||
		contentsResp.GetOldContent() != origHandler ||
		contentsResp.GetNewContent() != renamedContent ||
		contentsResp.GetNewSha256() == "" {
		t.Fatalf("unexpected rename contents: %+v", contentsResp)
	}

	// DiscardWorkspaceFiles 丢弃重命名后，原路径须恢复、新路径须删除，且 keep.txt 真实暂存态不受波及。
	afterDiscard, err := m.DiscardWorkspaceFiles(ctx, root, []string{"pkg/new/controller.go"})
	if err != nil {
		t.Fatalf("DiscardWorkspaceFiles rename failed: %v", err)
	}
	if len(afterDiscard.GetChanges()) != 1 || afterDiscard.GetChanges()[0].GetPath() != "keep.txt" {
		t.Fatalf("expected only keep.txt remaining, got %+v", afterDiscard.GetChanges())
	}
	restored, err := os.ReadFile(filepath.Join(root, "pkg/old/handler.go"))
	if err != nil || string(restored) != origHandler {
		t.Fatalf("old path not restored cleanly: %q, %v", string(restored), err)
	}
	if _, err := os.Stat(filepath.Join(root, "pkg/new/controller.go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("new renamed path survived discard: %v", err)
	}
	if keepPorcelain := testGit(t, root, "", "status", "--porcelain=v1"); !strings.Contains(keepPorcelain, "M  keep.txt") {
		t.Fatalf("unrelated real staged keep.txt was affected: %q", keepPorcelain)
	}
}

func TestUnifiedGitStatusMergesMMZeroNetADAndForceIgnored(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := initTempGitRepo(t)

	writeFixture(t, root, ".gitignore", []byte("*.log\n"))
	testGit(t, root, "", "add", ".gitignore")
	testGit(t, root, "", "commit", "-m", "add gitignore")

	origReadme, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatal(err)
	}

	// 1. MM 但工作区改回与 HEAD 一致：净差异为空，列表不应再显示 README.md。
	writeFixture(t, root, "README.md", []byte("temporary staged edit\n"))
	testGit(t, root, "", "add", "README.md")
	writeFixture(t, root, "README.md", origReadme)

	// 2. AD（暂存新增后从磁盘删除）：净差异为空且虚拟索引不应因 pathspec 未命中而报错。
	writeFixture(t, root, "ghost.txt", []byte("ephemeral\n"))
	testGit(t, root, "", "add", "ghost.txt")
	if err := os.Remove(filepath.Join(root, "ghost.txt")); err != nil {
		t.Fatal(err)
	}

	// 3. 强制暂存的被忽略文件（git add -f）：虚拟索引加 -f 后应正常统计显示。
	writeFixture(t, root, "force.log", []byte("line1\nline2\n"))
	testGit(t, root, "", "add", "-f", "force.log")

	status, err := m.GitStatus(ctx, root)
	if err != nil {
		t.Fatalf("GitStatus failed: %v", err)
	}
	if len(status.GetChanges()) != 1 {
		t.Fatalf("expected only force.log with net HEAD<->Worktree diff, got %+v", status.GetChanges())
	}
	ch := status.GetChanges()[0]
	if ch.GetPath() != "force.log" || ch.GetStatus() != "A" || !ch.GetHasStats() || ch.GetAdditions() != 2 {
		t.Fatalf("unexpected force-ignored entry: %+v", ch)
	}
}

func TestUnifiedDiscardRestoresStagedAndNewFilesWithoutTouchingOthers(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := initTempGitRepo(t)

	origReadme, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatal(err)
	}

	writeFixture(t, root, "README.md", []byte("staged change\n"))
	writeFixture(t, root, "new_staged.txt", []byte("brand new\n"))
	writeFixture(t, root, "other_staged.txt", []byte("keep me\n"))
	testGit(t, root, "", "add", "README.md", "new_staged.txt", "other_staged.txt")

	status, err := m.DiscardWorkspaceFiles(ctx, root, []string{"README.md", "new_staged.txt"})
	if err != nil {
		t.Fatalf("DiscardWorkspaceFiles failed: %v", err)
	}
	if len(status.GetChanges()) != 1 || status.GetChanges()[0].GetPath() != "other_staged.txt" {
		t.Fatalf("expected only other_staged.txt left, got %+v", status.GetChanges())
	}

	gotReadme, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil || !bytes.Equal(gotReadme, origReadme) {
		t.Fatalf("README.md not restored to HEAD: %q, %v", gotReadme, err)
	}
	if _, err := os.Stat(filepath.Join(root, "new_staged.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("new_staged.txt survived discard: %v", err)
	}
	porcelain := testGit(t, root, "", "status", "--porcelain=v1")
	if strings.Contains(porcelain, "README.md") || strings.Contains(porcelain, "new_staged.txt") || !strings.Contains(porcelain, "A  other_staged.txt") {
		t.Fatalf("unexpected real porcelain status after discard: %q", porcelain)
	}
}

func TestUnifiedGitStatusAndDiffOnUnbornHead(t *testing.T) {
	ctx := context.Background()
	m := NewManager()
	root := t.TempDir()
	testGit(t, root, "", "init", "-b", "main")
	writeFixture(t, root, "untracked.txt", []byte("u1\nu2\n"))
	writeFixture(t, root, "staged.txt", []byte("s1\n"))
	testGit(t, root, "", "add", "staged.txt")

	status, err := m.GitStatus(ctx, root)
	if err != nil {
		t.Fatalf("GitStatus unborn HEAD failed: %v", err)
	}
	byPath := make(map[string]*corev1.GitFileChange, len(status.GetChanges()))
	for _, ch := range status.GetChanges() {
		byPath[ch.GetPath()] = ch
	}
	if ch := byPath["untracked.txt"]; ch == nil || ch.GetStatus() != "??" || !ch.GetHasStats() || ch.GetAdditions() != 2 {
		t.Fatalf("unexpected untracked unborn entry: %+v", ch)
	}
	if ch := byPath["staged.txt"]; ch == nil || ch.GetStatus() != "A" || !ch.GetHasStats() || ch.GetAdditions() != 1 {
		t.Fatalf("unexpected staged unborn entry: %+v", ch)
	}

	diffResp, err := m.GetFileDiff(ctx, root, "staged.txt", false, 3, 1024)
	if err != nil || !strings.Contains(diffResp.GetUnifiedDiff(), "+s1") || diffResp.GetAdditions() != 1 {
		t.Fatalf("unexpected unborn diff: %+v, %v", diffResp, err)
	}

	contentsResp, err := m.GetFileDiffContents(ctx, &corev1.GetFileDiffContentsRequest{
		WorkspaceRoot: root,
		RelativePath:  "staged.txt",
		Staged:        false,
	})
	if err != nil || !contentsResp.GetOldMissing() || contentsResp.GetNewContent() != "s1\n" || contentsResp.GetNewSha256() == "" {
		t.Fatalf("unexpected unborn contents: %+v, %v", contentsResp, err)
	}
}
