package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestBug0173CompleteMentionPrunesGitignoreAndFindsNestedChineseFiles(t *testing.T) {
	ws := t.TempDir()
	mgr := NewManager(WithDaemonDir(t.TempDir()))
	ctx := context.Background()

	// 配置 .gitignore 与 .git/info/exclude，在 ASCII 字典序最前端放置超过 25,000 个被忽略文件。
	mustWriteFile := func(rel, content string) {
		t.Helper()
		full := filepath.Join(ws, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	mustWriteFile(".gitignore", "aaa_ignored/\n*.tmp\n")
	mustWriteFile(".git/info/exclude", "bbb_excluded/\n")
	mustWriteFile("sub/.gitignore", "gen/\n")

	// 制造 25,000 个被忽略产物文件（原 DFS maxWalkEntries=20000 会在进入 docs/ 前直接截断）。
	for dirIdx := 0; dirIdx < 25; dirIdx++ {
		dir := filepath.Join(ws, "aaa_ignored", fmt.Sprintf("b%02d", dirIdx))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for fileIdx := 0; fileIdx < 1000; fileIdx++ {
			p := filepath.Join(dir, fmt.Sprintf("f%04d.txt", fileIdx))
			if err := os.WriteFile(p, nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	mustWriteFile("bbb_excluded/noise.md", "noise")
	mustWriteFile("sub/gen/secret.md", "ignored by nested gitignore")
	mustWriteFile("other/gen/keep.md", "visible")
	mustWriteFile("docs/设计文档/模块二/示例方案-设计说明.md", "# 示例方案")

	cands, err := mgr.CompleteMention(ctx, ws, "示例方案", 20)
	if err != nil {
		t.Fatalf("CompleteMention failed: %v", err)
	}
	const expectedTarget = "docs/设计文档/模块二/示例方案-设计说明.md"
	if len(cands) == 0 || cands[0].Path != expectedTarget {
		t.Fatalf("expected %q as top candidate, got %+v", expectedTarget, cands)
	}

	// 支持 Windows 反斜杠查询路径。
	winCands, err := mgr.CompleteMention(ctx, ws, `docs\设计文档\模块二\示例方案`, 20)
	if err != nil {
		t.Fatalf("CompleteMention with Windows backslash failed: %v", err)
	}
	if len(winCands) == 0 || winCands[0].Path != expectedTarget {
		t.Fatalf("expected %q for backslash query, got %+v", expectedTarget, winCands)
	}

	// 验证 .gitignore、.git/info/exclude 及嵌套 .gitignore 均已剪枝，且不影响同级可见目录。
	for _, forbiddenQuery := range []string{"aaa_ignored", "bbb_excluded", "sub/gen/secret"} {
		res, err := mgr.CompleteMention(ctx, ws, forbiddenQuery, 20)
		if err != nil {
			t.Fatalf("CompleteMention(%q) failed: %v", forbiddenQuery, err)
		}
		if len(res) != 0 {
			t.Fatalf("expected ignored path %q to yield 0 candidates, got %+v", forbiddenQuery, res)
		}
	}
	keepRes, err := mgr.CompleteMention(ctx, ws, "other/gen/keep", 20)
	if err != nil {
		t.Fatalf("CompleteMention(other/gen/keep) failed: %v", err)
	}
	if len(keepRes) == 0 || keepRes[0].Path != "other/gen/keep.md" {
		t.Fatalf("expected other/gen/keep.md to stay visible, got %+v", keepRes)
	}
}

func TestBug0173CompleteMentionBFSFairnessAgainstDeepASCIIDir(t *testing.T) {
	ws := t.TempDir()
	mgr := NewManager(WithDaemonDir(t.TempDir()))
	ctx := context.Background()

	// 在 ASCII 目录深层放置超过 budget 的可见文件，验证广度优先遍历会先命中浅层中文目录。
	for i := 0; i < 60; i++ {
		p := filepath.Join(ws, "a_deep", "l1", "l2", fmt.Sprintf("item-%03d.txt", i))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	chineseFile := filepath.Join(ws, "中文目录", "示例方案.md")
	if err := os.MkdirAll(filepath.Dir(chineseFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(chineseFile, []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}

	rootPath, err := mgr.ValidateRoot(ctx, ws)
	if err != nil {
		t.Fatal(err)
	}
	rootFS, err := os.OpenRoot(rootPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rootFS.Close()

	// 即使预算低至 20 条，BFS 也能在进入 a_deep/l1/l2 的 60 个深层文件前命中 depth=2 的中文文件。
	cands, err := mgr.walkMentionBFS(ctx, rootFS, rootPath, nil, normalizeMentionText("示例方案"), 20)
	if err != nil {
		t.Fatalf("walkMentionBFS failed: %v", err)
	}
	if len(cands) != 1 || cands[0].Path != "中文目录/示例方案.md" {
		t.Fatalf("expected BFS to discover shallow Chinese file before deep ASCII subtree, got %+v", cands)
	}
}

func TestBug0173RuneSubsequencePreventsChineseUTF8FalsePositive(t *testing.T) {
	// "用大了" 的 UTF-8 字节序列为 E7 94 A8 / E5 A4 A7 / E4 BA 86，恰好跨汉字包含 "示"(E7 A4 BA) 的三字节；
	// 改为按 []rune 匹配后严禁出现跨汉字字节假阳性。
	if _, ok := fuzzySubsequenceScore("用大了", "示"); ok {
		t.Fatal("expected rune-based fuzzySubsequenceScore to reject cross-rune UTF-8 byte false positive")
	}
	if _, ok := fuzzySubsequenceScore("docs/设计文档/示例方案-说明.md", "示方明"); !ok {
		t.Fatal("expected rune-based fuzzySubsequenceScore to match genuine Chinese subsequence")
	}
}

func TestBug0173CompleteMentionInRepoSymlinkCycleAndEscapeBoundary(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires elevated privilege on Windows")
	}
	ws := t.TempDir()
	outside := t.TempDir()
	mgr := NewManager(WithDaemonDir(t.TempDir()))
	ctx := context.Background()

	// 仓内真实目录 + 合法软链目录 + 循环软链
	targetFile := filepath.Join(ws, "real_docs", "模块二", "链接文档.md")
	if err := os.MkdirAll(filepath.Dir(targetFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetFile, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real_docs", filepath.Join(ws, "docs_link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(ws, "real_docs", "loop_root")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".", filepath.Join(ws, "real_docs", "loop_self")); err != nil {
		t.Fatal(err)
	}

	// 仓外目录与越界逃逸软链（必须被 os.Root 严格拦截）
	outsideFile := filepath.Join(outside, "机密外泄.md")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(ws, "escape_dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(ws, "escape_file.md")); err != nil {
		t.Fatal(err)
	}

	cands, err := mgr.CompleteMention(ctx, ws, "链接文档", 20)
	if err != nil {
		t.Fatalf("CompleteMention with in-repo symlink failed: %v", err)
	}
	foundReal, foundLink := false, false
	for _, c := range cands {
		if c.Path == "real_docs/模块二/链接文档.md" {
			foundReal = true
		}
		if c.Path == "docs_link/模块二/链接文档.md" {
			foundLink = true
		}
	}
	if !foundReal || !foundLink {
		t.Fatalf("expected both real and in-repo symlink paths, got %+v", cands)
	}

	for _, q := range []string{"机密外泄", "escape_dir", "escape_file"} {
		escaped, err := mgr.CompleteMention(ctx, ws, q, 20)
		if err != nil {
			t.Fatalf("CompleteMention(%q) failed: %v", q, err)
		}
		if len(escaped) != 0 {
			t.Fatalf("escaping symlink leaked for query %q: %+v", q, escaped)
		}
	}
}

func TestBug0173CompleteMentionRespectsContextCancel(t *testing.T) {
	ws := t.TempDir()
	mgr := NewManager(WithDaemonDir(t.TempDir()))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := mgr.CompleteMention(ctx, ws, "foo", 20); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
