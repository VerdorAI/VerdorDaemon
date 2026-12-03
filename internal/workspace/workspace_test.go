package workspace

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func initTempGitRepo(t *testing.T) string {
	t.Helper()
	repoDir := filepath.Join(t.TempDir(), "demo-repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}

	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Zephyr Test",
			"GIT_AUTHOR_EMAIL=test@zephyr.local",
			"GIT_COMMITTER_NAME=Zephyr Test",
			"GIT_COMMITTER_EMAIL=test@zephyr.local",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}

	run("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("# Demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(repoDir, "internal", "service"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "internal", "service", "auth.go"), []byte("package service\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", ".")
	run("commit", "-m", "initial commit")

	resolved, err := filepath.EvalSymlinks(repoDir)
	if err != nil {
		return repoDir
	}
	return resolved
}

func TestValidateRootAndCompleteMention(t *testing.T) {
	ws := t.TempDir()
	mgr := NewManager(WithDaemonDir(t.TempDir()))
	ctx := context.Background()

	// 非法工作区路径校验。
	if _, err := mgr.ValidateRoot(ctx, "relative/path"); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for relative root, got %v", err)
	}
	if _, err := mgr.ValidateRoot(ctx, filepath.Join(ws, "missing")); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing root, got %v", err)
	}

	// 构造包含应被跳过的依赖/构建目录（.git、node_modules、dist）的测试文件树。
	for _, rel := range []string{
		"cmd/main.go",
		"internal/auth/handler.go",
		"internal/auth/token.go",
		"README.md",
		".git/config",
		"node_modules/pkg/index.js",
		"dist/bundle.js",
	} {
		full := filepath.Join(ws, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	cands, err := mgr.CompleteMention(ctx, ws, "handler", 10)
	if err != nil {
		t.Fatalf("CompleteMention failed: %v", err)
	}
	if len(cands) == 0 || cands[0].Path != "internal/auth/handler.go" {
		t.Fatalf("expected internal/auth/handler.go as top candidate, got %+v", cands)
	}

	// 确认忽略目录中的文件不会泄露到补全候选中。
	allCands, err := mgr.CompleteMention(ctx, ws, "", 100)
	if err != nil {
		t.Fatalf("CompleteMention(empty) failed: %v", err)
	}
	for _, c := range allCands {
		if c.Path == ".git/config" || c.Path == "node_modules/pkg/index.js" || c.Path == "dist/bundle.js" {
			t.Fatalf("skipped directory file leaked into mention candidates: %s", c.Path)
		}
	}
}

func TestGitStatusAndWorktreeLifecycle(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager(WithDaemonDir(t.TempDir()))

	// 非 Git 目录应优雅返回 IsGitRepo=false。
	nonGitDir := t.TempDir()
	st, err := mgr.GitStatus(ctx, nonGitDir)
	if err != nil {
		t.Fatalf("GitStatus on non-git dir failed: %v", err)
	}
	if st.GetIsGitRepo() {
		t.Fatal("expected IsGitRepo=false for non-git directory")
	}

	// 真实临时 Git 仓库。
	repo := initTempGitRepo(t)
	st, err = mgr.GitStatus(ctx, repo)
	if err != nil {
		t.Fatalf("GitStatus on clean repo failed: %v", err)
	}
	if !st.GetIsGitRepo() || st.GetBranch() != "main" || st.GetHeadCommit() == "" || st.GetDirty() {
		t.Fatalf("unexpected clean git status: %+v", st)
	}

	// 修改已追踪文件并新增未追踪文件。
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("# Updated\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "untracked.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	st, err = mgr.GitStatus(ctx, repo)
	if err != nil {
		t.Fatalf("GitStatus on dirty repo failed: %v", err)
	}
	if !st.GetDirty() || len(st.GetChanges()) < 2 {
		t.Fatalf("expected dirty status with >= 2 changes, got %+v", st)
	}

	// 基于新分支创建隔离 worktree。
	wt, err := mgr.CreateWorktree(ctx, repo, "feat/isolated", "", "")
	if err != nil {
		t.Fatalf("CreateWorktree failed: %v", err)
	}
	if wt.GetBranch() != "feat/isolated" || wt.GetIsMain() || wt.GetDirty() {
		t.Fatalf("unexpected created worktree: %+v", wt)
	}

	wts, err := mgr.ListWorktrees(ctx, repo)
	if err != nil || len(wts) != 2 {
		t.Fatalf("ListWorktrees = (%d, %v), want 2", len(wts), err)
	}

	// 写入未提交文件，验证 RemoveWorktree(force=false) 返回 ErrDirtyWorktree。
	dirtyFile := filepath.Join(wt.GetPath(), "wip.go")
	if err := os.WriteFile(dirtyFile, []byte("package wip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if dirty, err := mgr.IsDirty(ctx, wt.GetPath()); err != nil || !dirty {
		t.Fatalf("expected worktree to be dirty, got (%v, %v)", dirty, err)
	}
	if err := mgr.RemoveWorktree(ctx, repo, wt.GetPath(), false); !errors.Is(err, contracts.ErrDirtyWorktree) {
		t.Fatalf("expected ErrDirtyWorktree on non-force removal, got %v", err)
	}
	// 被拒绝移除后，工作树目录与文件必须完好保留。
	if _, err := os.Stat(dirtyFile); err != nil {
		t.Fatalf("dirty worktree file should remain after refused removal: %v", err)
	}

	// 拒绝移除主 worktree。
	if err := mgr.RemoveWorktree(ctx, repo, repo, true); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when removing main worktree, got %v", err)
	}

	// 强制移除应成功。
	if err := mgr.RemoveWorktree(ctx, repo, wt.GetPath(), true); err != nil {
		t.Fatalf("RemoveWorktree(force=true) failed: %v", err)
	}
	wtsAfter, err := mgr.ListWorktrees(ctx, repo)
	if err != nil || len(wtsAfter) != 1 {
		t.Fatalf("expected 1 worktree after removal, got (%d, %v)", len(wtsAfter), err)
	}
}

func TestListSkillsAndWorkspaceGRPCHandler(t *testing.T) {
	ctx := context.Background()
	daemonDir := t.TempDir()
	repo := initTempGitRepo(t)

	// 创建用户级与项目级 SKILL.md 文件。
	userSkill := filepath.Join(daemonDir, "skills", "code-review", "SKILL.md")
	projSkill := filepath.Join(repo, ".zephyr", "skills", "deploy-check", "SKILL.md")
	if err := os.MkdirAll(filepath.Dir(userSkill), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(projSkill), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(userSkill, []byte("---\nname: code-review\ndescription: \"Audit Go code quality\"\n---\n# Body\n"), 0o600)
	_ = os.WriteFile(projSkill, []byte("---\nname: deploy-check\ndescription: >\n  Validate release artifacts\n  before rollout\n---\n"), 0o600)

	mgr := NewManager(WithDaemonDir(daemonDir))
	capResolver := func(_ context.Context, sessionID string) (*corev1.HarnessCapabilities, error) {
		switch sessionID {
		case "sess-bamboo":
			return &corev1.HarnessCapabilities{
				SupportsCheckpointUndo: true,
				UsesCoreModelCatalog:   true,
			}, nil
		case "sess-claude":
			return &corev1.HarnessCapabilities{
				SupportsCheckpointUndo: false,
				UsesCoreModelCatalog:   false,
			}, nil
		default:
			return nil, contracts.ErrNotFound
		}
	}

	handler := NewWorkspaceServiceHandler(mgr, capResolver)

	// ListSkills RPC 验证。
	skillsResp, err := handler.ListSkills(ctx, &corev1.ListSkillsRequest{WorkspaceRoot: repo})
	if err != nil {
		t.Fatalf("ListSkills RPC failed: %v", err)
	}
	if len(skillsResp.GetSkills()) != 2 {
		t.Fatalf("expected 2 skills, got %+v", skillsResp.GetSkills())
	}
	if skillsResp.GetSkills()[0].GetName() != "deploy-check" || skillsResp.GetSkills()[0].GetScope() != "project" {
		t.Fatalf("unexpected first skill: %+v", skillsResp.GetSkills()[0])
	}
	if skillsResp.GetSkills()[1].GetName() != "code-review" || skillsResp.GetSkills()[1].GetScope() != "user" {
		t.Fatalf("unexpected second skill: %+v", skillsResp.GetSkills()[1])
	}

	// 按 HarnessCapabilities 过滤 ListCommands RPC 返回值。
	bambooCmds, err := handler.ListCommands(ctx, &corev1.ListCommandsRequest{SessionId: "sess-bamboo"})
	if err != nil {
		t.Fatalf("ListCommands(bamboo) failed: %v", err)
	}
	hasCmd := func(cmds []*corev1.SlashCommandInfo, name string) bool {
		for _, c := range cmds {
			if c.GetName() == name {
				return true
			}
		}
		return false
	}
	if !hasCmd(bambooCmds.GetCommands(), "/undo") || !hasCmd(bambooCmds.GetCommands(), "/redo") || !hasCmd(bambooCmds.GetCommands(), "/model") {
		t.Fatalf("expected /undo, /redo, /model for bamboo session, got %+v", bambooCmds.GetCommands())
	}

	claudeCmds, err := handler.ListCommands(ctx, &corev1.ListCommandsRequest{SessionId: "sess-claude"})
	if err != nil {
		t.Fatalf("ListCommands(claude) failed: %v", err)
	}
	if hasCmd(claudeCmds.GetCommands(), "/undo") || hasCmd(claudeCmds.GetCommands(), "/redo") || hasCmd(claudeCmds.GetCommands(), "/model") {
		t.Fatalf("external harness without checkpoint/catalog must not return /undo, /redo, /model: %+v", claudeCmds.GetCommands())
	}
	if !hasCmd(claudeCmds.GetCommands(), "/help") || !hasCmd(claudeCmds.GetCommands(), "/status") {
		t.Fatalf("expected common commands /help and /status for claude session")
	}

	// 通过 gRPC 处理器调用其余工作区 RPC。
	if _, err := handler.CompleteMention(ctx, &corev1.CompleteMentionRequest{WorkspaceRoot: repo, Query: "auth"}); err != nil {
		t.Fatalf("CompleteMention RPC failed: %v", err)
	}
	if _, err := handler.GetGitStatus(ctx, &corev1.GetGitStatusRequest{WorkspaceRoot: repo}); err != nil {
		t.Fatalf("GetGitStatus RPC failed: %v", err)
	}
	wtResp, err := handler.CreateWorktree(ctx, &corev1.CreateWorktreeRequest{WorkspaceRoot: repo, Branch: "rpc-wt"})
	if err != nil {
		t.Fatalf("CreateWorktree RPC failed: %v", err)
	}
	if _, err := handler.ListWorktrees(ctx, &corev1.ListWorktreesRequest{WorkspaceRoot: repo}); err != nil {
		t.Fatalf("ListWorktrees RPC failed: %v", err)
	}
	if _, err := handler.RemoveWorktree(ctx, &corev1.RemoveWorktreeRequest{WorkspaceRoot: repo, WorktreePath: wtResp.GetWorktree().GetPath()}); err != nil {
		t.Fatalf("RemoveWorktree RPC failed: %v", err)
	}
}
