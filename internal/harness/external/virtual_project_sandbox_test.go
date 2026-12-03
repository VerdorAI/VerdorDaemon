package external

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestVirtualProjectSandboxAllowedPathsAndSystemPrompt(t *testing.T) {
	projDir := t.TempDir()
	mountTarget := t.TempDir()
	gitCommonDir := filepath.Join(t.TempDir(), "shared-git-dir")
	outsideDir := t.TempDir()

	if err := os.MkdirAll(gitCommonDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mountTarget, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitCommonDir, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outsideDir, "secret.txt"), []byte("nope"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(mountTarget, filepath.Join(projDir, "repo-a")); err != nil {
		t.Fatal(err)
	}

	allowed := mergeAllowedDirs([]string{projDir}, []string{mountTarget, gitCommonDir, mountTarget})
	if len(allowed) != 3 {
		t.Fatalf("expected deduplicated 3 allowed paths, got %v", allowed)
	}

	// 1. 经由 p/<hash>/repo-a/main.go 相对路径解析后落在活跃挂载真实目标内，必须放行。
	resolvedFile, err := validateAllowedWorkspacePath(projDir, allowed, "repo-a/main.go")
	if err != nil {
		t.Fatalf("expected symlinked mount file to be allowed, got %v", err)
	}
	realMountTarget, _ := filepath.EvalSymlinks(mountTarget)
	if resolvedFile != filepath.Join(realMountTarget, "main.go") {
		t.Fatalf("resolved file got %q, want %q", resolvedFile, filepath.Join(realMountTarget, "main.go"))
	}

	// 2. 访问共享 GitCommonDir 内的 HEAD 必须放行。
	if _, err := validateAllowedWorkspacePath(projDir, allowed, filepath.Join(gitCommonDir, "HEAD")); err != nil {
		t.Fatalf("expected git common dir to be allowed, got %v", err)
	}

	// 3. 越权访问未授权目录及 ../ 逃逸必须被 100% 拦截。
	if _, err := validateAllowedWorkspacePath(projDir, allowed, filepath.Join(outsideDir, "secret.txt")); err == nil {
		t.Fatal("expected outside file to be blocked")
	}
	if _, err := validateAllowedWorkspacePath(projDir, allowed, "repo-a/../../etc/passwd"); err == nil {
		t.Fatal("expected traversal path to be blocked")
	}

	// 4. 验证 SystemPrompt 温和拼接不覆盖原始 AGENTS.md 指令。
	composed := composeEffectiveSystemPrompt("Original AGENTS.md content", "Registered project library:\n- repo_1 (VerdorDaemon)")
	if !strings.HasPrefix(composed, "Original AGENTS.md content") || !strings.Contains(composed, "repo_1") {
		t.Fatalf("unexpected composed system prompt: %q", composed)
	}
	if got := composeEffectiveSystemPrompt("", "summary only"); got != "summary only" {
		t.Fatalf("unexpected summary-only prompt: %q", got)
	}
	if got := composeEffectiveSystemPrompt("base only", ""); got != "base only" {
		t.Fatalf("unexpected base-only prompt: %q", got)
	}
	if !slices.Contains(allowed, filepath.Clean(gitCommonDir)) {
		t.Fatalf("expected gitCommonDir in allowed list: %v", allowed)
	}
}
