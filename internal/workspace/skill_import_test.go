package workspace_test

import (
	"context"
	"errors"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func writeSkillTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestScanLocalSkillsDiscoveryDedupAndSafety(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	wsRoot := filepath.Join(tmp, "ws")
	outside := filepath.Join(tmp, "outside")
	if err := os.MkdirAll(wsRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. ~/.agents/skills/managed-one（已托管，带 references）
	writeSkillTestFile(t, filepath.Join(homeDir, ".agents", "skills", "managed-one", "SKILL.md"),
		"---\nname: Managed One\ndescription: Global managed skill\n---\nBody\n")
	writeSkillTestFile(t, filepath.Join(homeDir, ".agents", "skills", "managed-one", "references", "guide.md"), "# Guide\n")

	// 2. ~/.claude/skills/managed-one（与已托管同 slug，应去重）
	writeSkillTestFile(t, filepath.Join(homeDir, ".claude", "skills", "managed-one", "SKILL.md"),
		"---\nname: Duplicate Claude Copy\ndescription: Should be deduped\n---\nBody\n")

	// 3. ~/.claude/skills/claude-only（未托管，无 frontmatter name，回退 slug，带首段描述）
	writeSkillTestFile(t, filepath.Join(homeDir, ".claude", "skills", "claude-only", "SKILL.md"),
		"# Title\n\nHelpful paragraph from Claude skill.\n")

	// 4. ~/.codex/skills/codex-only（未托管，带 references）
	writeSkillTestFile(t, filepath.Join(homeDir, ".codex", "skills", "codex-only", "SKILL.md"),
		"---\nname: Codex Helper\ndescription: From Codex\n---\nBody\n")
	writeSkillTestFile(t, filepath.Join(homeDir, ".codex", "skills", "codex-only", "references", "ref.md"), "Ref\n")

	// 5. <workspace>/.agents/skills/ws-skill（工作区托管）
	writeSkillTestFile(t, filepath.Join(wsRoot, ".agents", "skills", "ws-skill", "SKILL.md"),
		"---\nname: Workspace Skill\ndescription: Repo local skill\n---\nBody\n")

	// 6. 超大 SKILL.md（> 256 KiB）与非法 UTF-8 均应被安全跳过。
	writeSkillTestFile(t, filepath.Join(homeDir, ".claude", "skills", "oversized-skill", "SKILL.md"),
		strings.Repeat("a", contracts.MaxSkillReadBytes+10))
	writeSkillTestFile(t, filepath.Join(homeDir, ".claude", "skills", "bad-utf8", "SKILL.md"),
		string([]byte{0xff, 0xfe, 0x00, 0x01}))

	// 7. Unix 平台验证软链目录与软链 SKILL.md 被拒绝跳过。
	if runtime.GOOS != "windows" {
		writeSkillTestFile(t, filepath.Join(outside, "evil-skill", "SKILL.md"), "---\nname: evil\n---\nBody\n")
		if err := os.Symlink(filepath.Join(outside, "evil-skill"), filepath.Join(homeDir, ".claude", "skills", "symlink-dir")); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(homeDir, ".claude", "skills", "symlink-doc"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(outside, "evil-skill", "SKILL.md"), filepath.Join(homeDir, ".claude", "skills", "symlink-doc", "SKILL.md")); err != nil {
			t.Fatal(err)
		}
	}

	mgr := workspace.NewManager(workspace.WithHomeDir(homeDir))
	handler := workspace.NewWorkspaceServiceHandler(mgr, nil)

	resp, err := handler.ScanLocalSkills(ctx, &corev1.ScanLocalSkillsRequest{WorkspaceRoot: wsRoot})
	if err != nil {
		t.Fatalf("ScanLocalSkills failed: %v", err)
	}

	bySlug := make(map[string]*corev1.LocalSkillCandidate, len(resp.GetCandidates()))
	for _, c := range resp.GetCandidates() {
		bySlug[c.GetSlug()] = c
	}

	if len(bySlug) != 4 {
		t.Fatalf("expected 4 valid deduplicated candidates, got %d: %+v", len(bySlug), resp.GetCandidates())
	}

	cManaged := bySlug["managed-one"]
	if cManaged == nil || cManaged.GetSourceOrigin() != "agents" || !cManaged.GetAlreadyManaged() || !cManaged.GetHasReferences() || cManaged.GetName() != "Managed One" {
		t.Fatalf("unexpected managed-one candidate: %+v", cManaged)
	}
	cWS := bySlug["ws-skill"]
	if cWS == nil || cWS.GetSourceOrigin() != "workspace" || !cWS.GetAlreadyManaged() || cWS.GetName() != "Workspace Skill" {
		t.Fatalf("unexpected ws-skill candidate: %+v", cWS)
	}
	cClaude := bySlug["claude-only"]
	if cClaude == nil || cClaude.GetSourceOrigin() != "claude" || cClaude.GetAlreadyManaged() || cClaude.GetName() != "claude-only" || cClaude.GetDescription() != "Helpful paragraph from Claude skill." {
		t.Fatalf("unexpected claude-only candidate: %+v", cClaude)
	}
	cCodex := bySlug["codex-only"]
	if cCodex == nil || cCodex.GetSourceOrigin() != "codex" || cCodex.GetAlreadyManaged() || !cCodex.GetHasReferences() {
		t.Fatalf("unexpected codex-only candidate: %+v", cCodex)
	}
}

func TestImportSkillLocalGlobalAndWorkspaceOverwriteLifecycle(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	wsRoot := filepath.Join(tmp, "ws")
	srcDir := filepath.Join(tmp, "sources", "My Awesome Skill")
	if err := os.MkdirAll(wsRoot, 0o755); err != nil {
		t.Fatal(err)
	}

	writeSkillTestFile(t, filepath.Join(srcDir, "SKILL.md"),
		"---\nname: Awesome Skill\ndescription: v1 description\n---\nHello v1\n")
	writeSkillTestFile(t, filepath.Join(srcDir, "references", "checklist.md"), "# Checklist\n")
	writeSkillTestFile(t, filepath.Join(srcDir, "assets", "icon.svg"), "<svg/>")
	// 不应复制 .git 与 scripts/，且绝不执行任何脚本。
	writeSkillTestFile(t, filepath.Join(srcDir, ".git", "HEAD"), "ref: refs/heads/main\n")
	writeSkillTestFile(t, filepath.Join(srcDir, "scripts", "install.sh"), "#!/bin/sh\ntouch "+filepath.Join(tmp, "pwned")+"\n")

	mgr := workspace.NewManager(workspace.WithHomeDir(homeDir))
	handler := workspace.NewWorkspaceServiceHandler(mgr, nil)

	// 1. 导入到 global 作用域（~/.agents/skills/awesome-skill）。
	resp, err := handler.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:  "local",
		SourceUri:   srcDir,
		TargetScope: "global",
		Slug:        "awesome-skill",
	})
	if err != nil {
		t.Fatalf("ImportSkill(global): %v", err)
	}
	wantGlobalDir := filepath.Join(homeDir, ".agents", "skills", "awesome-skill")
	if resp.GetInstalledPath() != wantGlobalDir || resp.GetOverwritten() {
		t.Fatalf("unexpected global import response: %+v", resp)
	}
	if resp.GetSkill().GetName() != "Awesome Skill" || resp.GetSkill().GetScope() != contracts.SkillScopeUser || !resp.GetSkill().GetHasReferences() {
		t.Fatalf("unexpected skill info: %+v", resp.GetSkill())
	}
	if _, err := os.Stat(filepath.Join(wantGlobalDir, "references", "checklist.md")); err != nil {
		t.Fatalf("expected references/checklist.md copied: %v", err)
	}
	if _, err := os.Stat(filepath.Join(wantGlobalDir, "assets", "icon.svg")); err != nil {
		t.Fatalf("expected assets/icon.svg copied: %v", err)
	}
	if _, err := os.Stat(filepath.Join(wantGlobalDir, ".git")); !os.IsNotExist(err) {
		t.Fatalf(".git must not be copied")
	}
	if _, err := os.Stat(filepath.Join(wantGlobalDir, "scripts")); !os.IsNotExist(err) {
		t.Fatalf("scripts/ must not be copied")
	}
	if _, err := os.Stat(filepath.Join(tmp, "pwned")); !os.IsNotExist(err) {
		t.Fatalf("import must never execute scripts")
	}
	if runtime.GOOS != "windows" {
		if info, err := os.Stat(filepath.Join(wantGlobalDir, "SKILL.md")); err == nil {
			if info.Mode().Perm()&0o177 != 0 {
				t.Fatalf("expected 0600 permissions on imported SKILL.md, got %o", info.Mode().Perm())
			}
		}
	}

	// 2. overwrite=false 重复导入必须返回 AlreadyExists。
	_, err = handler.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:  "local",
		SourceUri:   srcDir,
		TargetScope: "global",
		Slug:        "awesome-skill",
		Overwrite:   false,
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected codes.AlreadyExists when overwrite=false, got %v", err)
	}

	// 3. 修改源内容并以 overwrite=true 原子覆盖替换。
	writeSkillTestFile(t, filepath.Join(srcDir, "SKILL.md"),
		"---\nname: Awesome Skill v2\ndescription: v2 description\n---\nHello v2\n")
	resp2, err := handler.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:  "local",
		SourceUri:   srcDir,
		TargetScope: "global",
		Slug:        "awesome-skill",
		Overwrite:   true,
	})
	if err != nil {
		t.Fatalf("ImportSkill(overwrite=true): %v", err)
	}
	if !resp2.GetOverwritten() || resp2.GetSkill().GetName() != "Awesome Skill v2" {
		t.Fatalf("expected overwritten=true and v2 name, got %+v", resp2)
	}

	// 4. 导入到 workspace 作用域且省略 slug（自动安全推导 "my-awesome-skill"）。
	wsResp, err := handler.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:    "local",
		SourceUri:     srcDir,
		TargetScope:   "workspace",
		WorkspaceRoot: wsRoot,
	})
	if err != nil {
		t.Fatalf("ImportSkill(workspace): %v", err)
	}
	resolvedWS, _ := filepath.EvalSymlinks(wsRoot)
	wantWSDir := filepath.Join(resolvedWS, ".agents", "skills", "my-awesome-skill")
	if wsResp.GetInstalledPath() != wantWSDir || wsResp.GetSkill().GetScope() != contracts.SkillScopeProject {
		t.Fatalf("unexpected workspace import response: %+v (want %s)", wsResp, wantWSDir)
	}
}

func TestImportSkillSecurityRejections(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	wsRoot := filepath.Join(tmp, "ws")
	outside := filepath.Join(tmp, "outside")
	if err := os.MkdirAll(wsRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}

	validSrc := filepath.Join(tmp, "valid-src")
	writeSkillTestFile(t, filepath.Join(validSrc, "SKILL.md"), "---\nname: valid\n---\nBody\n")

	mgr := workspace.NewManager(workspace.WithHomeDir(homeDir))

	// 1. 非法 slug 拒绝。
	for _, badSlug := range []string{"../escape", "Bad Slug!", "-leading", "UPPERCASE", "a/b"} {
		_, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
			SourceKind:  "local",
			SourceUri:   validSrc,
			TargetScope: "global",
			Slug:        badSlug,
		})
		if !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for bad slug %q, got %v", badSlug, err)
		}
	}

	// 2. 超大 SKILL.md (> 256 KiB) 拒绝。
	bigDocSrc := filepath.Join(tmp, "big-doc")
	writeSkillTestFile(t, filepath.Join(bigDocSrc, "SKILL.md"), strings.Repeat("x", contracts.MaxSkillReadBytes+1))
	if _, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:  "local",
		SourceUri:   bigDocSrc,
		TargetScope: "global",
		Slug:        "big-doc",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for oversized SKILL.md, got %v", err)
	}

	// 3. references/ 中超大文件 (> 256 KiB) 拒绝且不留残留目录。
	bigRefSrc := filepath.Join(tmp, "big-ref")
	writeSkillTestFile(t, filepath.Join(bigRefSrc, "SKILL.md"), "---\nname: big-ref\n---\nBody\n")
	writeSkillTestFile(t, filepath.Join(bigRefSrc, "references", "huge.md"), strings.Repeat("y", contracts.MaxSkillReadBytes+1))
	if _, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:  "local",
		SourceUri:   bigRefSrc,
		TargetScope: "global",
		Slug:        "big-ref",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for oversized reference file, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(homeDir, ".agents", "skills", "big-ref")); !os.IsNotExist(err) {
		t.Fatalf("failed import must not create destination dir")
	}

	// 4. 危险 Git URI（flag 注入 / file:// / ext::）必须拒绝。
	for _, badGit := range []string{
		"-uext::sh -c id",
		"file:///etc/passwd",
		"ext::sh -c touch /tmp/pwn",
		"ftp://example.com/skill.git",
		"https://example.com/repo with space.git",
	} {
		_, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
			SourceKind:  "git",
			SourceUri:   badGit,
			TargetScope: "global",
			Slug:        "git-test",
		})
		if !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for dangerous git URI %q, got %v", badGit, err)
		}
	}

	// 5. Unix 软链攻击防线（incidents/0007）：源目录软链、references 子文件软链、工作区 .agents 软链均须拒绝。
	if runtime.GOOS != "windows" {
		symSrcDir := filepath.Join(tmp, "sym-src")
		if err := os.Symlink(validSrc, symSrcDir); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
			SourceKind:  "local",
			SourceUri:   symSrcDir,
			TargetScope: "global",
			Slug:        "sym-src",
		}); !errors.Is(err, contracts.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed for symlinked source dir, got %v", err)
		}

		symRefSrc := filepath.Join(tmp, "sym-ref-src")
		writeSkillTestFile(t, filepath.Join(symRefSrc, "SKILL.md"), "---\nname: sym-ref\n---\nBody\n")
		if err := os.MkdirAll(filepath.Join(symRefSrc, "references"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeSkillTestFile(t, filepath.Join(outside, "secret.txt"), "top-secret")
		if err := os.Symlink(filepath.Join(outside, "secret.txt"), filepath.Join(symRefSrc, "references", "leak.md")); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
			SourceKind:  "local",
			SourceUri:   symRefSrc,
			TargetScope: "global",
			Slug:        "sym-ref",
		}); !errors.Is(err, contracts.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed for symlink inside references/, got %v", err)
		}

		// 工作区 .agents 为指向仓外的软链 -> 拒绝写入。
		evilWS := filepath.Join(tmp, "evil-ws")
		if err := os.MkdirAll(evilWS, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(evilWS, ".agents")); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
			SourceKind:    "local",
			SourceUri:     validSrc,
			TargetScope:   "workspace",
			WorkspaceRoot: evilWS,
			Slug:          "escape-attempt",
		}); !errors.Is(err, contracts.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed when workspace .agents is symlink, got %v", err)
		}
	}
}

func TestImportSkillGitOverLocalHTTP(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	execPathOut, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Skipf("git --exec-path failed: %v", err)
	}
	httpBackend := filepath.Join(strings.TrimSpace(string(execPathOut)), "git-http-backend")
	if runtime.GOOS == "windows" {
		httpBackend += ".exe"
	}
	if _, err := os.Stat(httpBackend); err != nil {
		t.Skipf("git-http-backend not available at %s", httpBackend)
	}

	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")

	// 构造本地工作仓库并导出为通过 git-http-backend 智能 HTTP 浅克隆的 bare 仓库（含单子目录 SKILL.md）。
	workRepo := filepath.Join(tmp, "work-repo")
	bareRoot := filepath.Join(tmp, "http-git")
	bareRepo := filepath.Join(bareRoot, "demo-git-skill.git")
	if err := os.MkdirAll(bareRoot, 0o755); err != nil {
		t.Fatal(err)
	}

	writeSkillTestFile(t, filepath.Join(workRepo, "nested-skill", "SKILL.md"),
		"---\nname: Git Nested Skill\ndescription: Imported via shallow git clone\n---\nHello git\n")
	writeSkillTestFile(t, filepath.Join(workRepo, "nested-skill", "references", "usage.md"), "Usage\n")

	runGit := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}

	runGit(workRepo, "init")
	runGit(workRepo, "add", ".")
	runGit(workRepo, "commit", "-m", "init skill")
	runGit(tmp, "clone", "--bare", workRepo, bareRepo)
	runGit(bareRepo, "config", "http.uploadpack", "true")

	srv := httptest.NewServer(&cgi.Handler{
		Path: httpBackend,
		Dir:  bareRoot,
		Env: []string{
			"GIT_PROJECT_ROOT=" + bareRoot,
			"GIT_HTTP_EXPORT_ALL=1",
		},
	})
	defer srv.Close()

	mgr := workspace.NewManager(workspace.WithHomeDir(homeDir))
	resp, err := mgr.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:  "git",
		SourceUri:   srv.URL + "/demo-git-skill.git",
		TargetScope: "global",
	})
	if err != nil {
		t.Fatalf("ImportSkill(git): %v", err)
	}
	wantDir := filepath.Join(homeDir, ".agents", "skills", "demo-git-skill")
	if resp.GetInstalledPath() != wantDir || resp.GetSkill().GetName() != "Git Nested Skill" || !resp.GetSkill().GetHasReferences() {
		t.Fatalf("unexpected git import response: %+v", resp)
	}
	if _, err := os.Stat(filepath.Join(wantDir, ".git")); !os.IsNotExist(err) {
		t.Fatalf("imported git skill must not contain .git directory")
	}
}
