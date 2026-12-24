package project

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// ==============================
// 核心生命周期、热切子进程与防误删测试
// ==============================

// TestProjectLifecycle_LiveChildHotSwitchAndSafeCleanup 端到端验证：
// 0 挂载建项目 -> 动态 Attach 两仓 -> 固定 Dir = p/<hash>/ 常驻子进程不重启下原子热切 Worktree
// 立即读到新分支内容 -> 回切主仓 -> Detach / Delete 验证原仓文件 100% 完好无损。
func TestProjectLifecycle_LiveChildHotSwitchAndSafeCleanup(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "AlphaRepo"), "marker.txt", "main-branch-content\n")
	repoB := initTestGitRepo(t, filepath.Join(env.reposBase, "BetaRepo"), "hello.txt", "beta-origin-content\n")

	// 1. 登记两个项目库。
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoA,
		DisplayName:    "AlphaRepo",
		Description:    "Primary backend service",
		Tags:           []string{"go", "daemon", "Go"}, // 验证大小写去重
	})
	if err != nil {
		t.Fatalf("RegisterRepo(repoA) failed: %v", err)
	}
	if len(regA.Tags) != 2 {
		t.Fatalf("expected deduplicated tags len=2, got %v", regA.Tags)
	}

	regB, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoB,
		DisplayName:    "BetaRepo",
		Description:    "Frontend desktop client",
		Tags:           []string{"ts", "electron"},
	})
	if err != nil {
		t.Fatalf("RegisterRepo(repoB) failed: %v", err)
	}

	// 2. 0 挂载创建虚拟项目。
	details, err := env.mgr.CreateProject(ctx, "Multi Workspace", nil)
	if err != nil {
		t.Fatalf("CreateProject(empty) failed: %v", err)
	}
	if details.Project.LayoutMode != contracts.ProjectLayoutEmpty {
		t.Fatalf("LayoutMode = %q, want %q", details.Project.LayoutMode, contracts.ProjectLayoutEmpty)
	}
	if len(details.Project.ProjectHash) != contracts.ProjectHashLength {
		t.Fatalf("ProjectHash length = %d, want %d", len(details.Project.ProjectHash), contracts.ProjectHashLength)
	}
	if len(details.Mounts) != 0 {
		t.Fatalf("expected 0 mounts, got %d", len(details.Mounts))
	}

	// 验证存在只读 .verdor-project.json 且绝不生成 .verdor-workspace.md。
	snapPath := filepath.Join(details.Project.ProjectionDir, projectSnapshotFilename)
	if _, err := os.Stat(snapPath); err != nil {
		t.Fatalf("expected %s to exist: %v", snapPath, err)
	}
	if _, err := os.Stat(filepath.Join(details.Project.ProjectionDir, ".verdor-workspace.md")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("must NOT create .verdor-workspace.md in projection dir, stat err=%v", err)
	}

	// 3. 动态 Attach 两仓，验证 layout_mode 演进：empty -> single -> multi。
	env.advanceClock(1000)
	details, mountA, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID: details.Project.ProjectID,
		RepoID:    regA.RepoID,
	})
	if err != nil {
		t.Fatalf("AttachProjectMount(repoA) failed: %v", err)
	}
	if details.Project.LayoutMode != contracts.ProjectLayoutSingle {
		t.Fatalf("LayoutMode after 1st attach = %q, want single", details.Project.LayoutMode)
	}
	if mountA.GitCommonDir == "" {
		t.Fatalf("expected non-empty GitCommonDir for git repoA")
	}

	env.advanceClock(1000)
	details, mountB, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID: details.Project.ProjectID,
		RepoID:    regB.RepoID,
	})
	if err != nil {
		t.Fatalf("AttachProjectMount(repoB) failed: %v", err)
	}
	if details.Project.LayoutMode != contracts.ProjectLayoutMulti {
		t.Fatalf("LayoutMode after 2nd attach = %q, want multi", details.Project.LayoutMode)
	}
	if len(details.Mounts) != 2 {
		t.Fatalf("expected 2 mounts, got %d", len(details.Mounts))
	}

	// 4. 启动常驻真实子进程，固定 Dir = p/<hash>/ 且全程不重启。
	if runtime.GOOS != "windows" {
		cmd := exec.CommandContext(ctx, "sh", "-c", `while IFS= read -r target; do cat "$target"; done`)
		cmd.Dir = details.Project.ProjectionDir
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatalf("StdinPipe failed: %v", err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("StdoutPipe failed: %v", err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatalf("start persistent child failed: %v", err)
		}
		defer func() {
			_ = stdin.Close()
			_ = cmd.Wait()
		}()
		reader := bufio.NewReader(stdout)

		readViaChild := func(rel string) string {
			t.Helper()
			if _, wErr := fmt.Fprintln(stdin, rel); wErr != nil {
				t.Fatalf("write to child stdin failed: %v", wErr)
			}
			line, rErr := reader.ReadString('\n')
			if rErr != nil {
				t.Fatalf("read from child stdout failed: %v", rErr)
			}
			return strings.TrimSpace(line)
		}

		if got := readViaChild(mountA.MountAlias + "/marker.txt"); got != "main-branch-content" {
			t.Fatalf("before switch child read = %q, want main-branch-content", got)
		}

		// 5. 通过 CreateBranch 自动创建 Worktree 并原子热切。
		env.advanceClock(2000)
		details, switchedA, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID:    details.Project.ProjectID,
			MountID:      mountA.MountID,
			CreateBranch: "feat/hot-switch",
		})
		if err != nil {
			t.Fatalf("SwitchMountWorktree(create_branch) failed: %v", err)
		}
		if !switchedA.IsWorktree || switchedA.ActiveWorktreeBranch != "feat/hot-switch" {
			t.Fatalf("unexpected switched mount state: %+v", switchedA)
		}
		if switchedA.GitCommonDir == "" {
			t.Fatalf("expected non-empty GitCommonDir after switching to worktree")
		}

		// 修改新 Worktree 中的文件，原主仓文件保持不动。
		if err := os.WriteFile(filepath.Join(switchedA.ActiveTargetPath, "marker.txt"), []byte("worktree-branch-content\n"), 0o600); err != nil {
			t.Fatalf("write worktree marker failed: %v", err)
		}

		// 同一常驻子进程（未重启、仍握持 p/<hash>/ inode）立即读到新分支内容！
		if got := readViaChild(mountA.MountAlias + "/marker.txt"); got != "worktree-branch-content" {
			t.Fatalf("after hot switch child read = %q, want worktree-branch-content", got)
		}
		// 同时另一个挂载仓依然可用。
		if got := readViaChild(mountB.MountAlias + "/hello.txt"); got != "beta-origin-content" {
			t.Fatalf("mountB child read = %q, want beta-origin-content", got)
		}

		// 6. ResetToOrigin 回切主仓，常驻子进程立即读回主仓内容。
		env.advanceClock(2000)
		_, resetA, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID:     details.Project.ProjectID,
			MountID:       mountA.MountID,
			ResetToOrigin: true,
		})
		if err != nil {
			t.Fatalf("SwitchMountWorktree(reset_to_origin) failed: %v", err)
		}
		if resetA.IsWorktree || resetA.ActiveWorktreeBranch != "" {
			t.Fatalf("expected reset to origin, got %+v", resetA)
		}
		if got := readViaChild(mountA.MountAlias + "/marker.txt"); got != "main-branch-content" {
			t.Fatalf("after reset child read = %q, want main-branch-content", got)
		}

		// 关闭常驻子进程准备清理。
		_ = stdin.Close()
		_ = cmd.Wait()
	}

	// 7. Detach mountB，验证 layout_mode 回落为 single 且原仓 repoB 文件完好。
	env.advanceClock(1000)
	details, err = env.mgr.DetachProjectMount(ctx, details.Project.ProjectID, mountB.MountID, false)
	if err != nil {
		t.Fatalf("DetachProjectMount(mountB) failed: %v", err)
	}
	if details.Project.LayoutMode != contracts.ProjectLayoutSingle {
		t.Fatalf("LayoutMode after detach = %q, want single", details.Project.LayoutMode)
	}
	if _, err := os.Lstat(filepath.Join(details.Project.ProjectionDir, mountB.MountAlias)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected detached mount symlink to be removed, err=%v", err)
	}
	assertFileContains(t, filepath.Join(repoB, "hello.txt"), "beta-origin-content")

	// 8. Archive 然后彻底 Delete 项目，确认原仓 repoA 与 repoB 均 100% 完好且投影目录已清理。
	archived, err := env.mgr.DeleteProject(ctx, details.Project.ProjectID, true)
	if err != nil || !archived {
		t.Fatalf("DeleteProject(archiveOnly=true) = (%v, %v), want (true, nil)", archived, err)
	}
	activeProjects, total, err := env.mgr.ListProjects(ctx, false, 10, 0)
	if err != nil || total != 0 || len(activeProjects) != 0 {
		t.Fatalf("ListProjects(includeArchived=false) = (%d, %d, %v), want empty", len(activeProjects), total, err)
	}
	allProjects, totalAll, err := env.mgr.ListProjects(ctx, true, 10, 0)
	if err != nil || totalAll != 1 || len(allProjects) != 1 {
		t.Fatalf("ListProjects(includeArchived=true) = (%d, %d, %v), want 1", len(allProjects), totalAll, err)
	}

	deleted, err := env.mgr.DeleteProject(ctx, details.Project.ProjectID, false)
	if err != nil || !deleted {
		t.Fatalf("DeleteProject(archiveOnly=false) = (%v, %v), want (true, nil)", deleted, err)
	}
	if _, err := os.Lstat(details.Project.ProjectionDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected projection dir to be removed, err=%v", err)
	}

	// 验证原仓 100% 完好无损。
	assertFileContains(t, filepath.Join(repoA, "marker.txt"), "main-branch-content")
	assertFileContains(t, filepath.Join(repoB, "hello.txt"), "beta-origin-content")
}

// ==============================
// 安全红线：自环拦截、白名单、写锁、防误删与 os.Root 阻断测试
// ==============================

// TestSecurityBoundaries_SelfLoopAndWhitelist 验证 ~/.verdor/、$HOME 自环、软链绕过与未登记 repo_id 拒挂。
func TestSecurityBoundaries_SelfLoopAndWhitelist(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	// 1. 强拦 ~/.verdor、~/.verdor/daemon、~/.verdor/daemon/p 以及祖先目录 $HOME。
	forbiddenPaths := []string{
		env.paths.HomeDir,
		env.paths.RootDir,
		env.paths.DaemonDir,
		env.paths.ProjectsDir,
	}
	for _, bad := range forbiddenPaths {
		if _, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: bad}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("RegisterRepo(%q) err = %v, want ErrInvalidArgument", bad, err)
		}
	}

	// 2. 强拦通过外部软链间接指向 ~/.verdor/daemon/p 的绕过路径。
	if runtime.GOOS != "windows" {
		sneakyLink := filepath.Join(env.reposBase, "sneaky-verdor-link")
		if err := os.Symlink(env.paths.ProjectsDir, sneakyLink); err != nil {
			t.Fatalf("create sneaky symlink failed: %v", err)
		}
		if _, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: sneakyLink}); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("RegisterRepo(sneakyLink) err = %v, want ErrInvalidArgument", err)
		}
	}

	// 3. 拦截相对路径、不存在路径与普通文件。
	if _, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: "relative/path"}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("RegisterRepo(relative) err = %v, want ErrInvalidArgument", err)
	}
	if _, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: filepath.Join(env.reposBase, "does-not-exist")}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("RegisterRepo(missing) err = %v, want ErrNotFound", err)
	}
	plainFile := filepath.Join(env.reposBase, "plain.txt")
	if err := os.WriteFile(plainFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: plainFile}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("RegisterRepo(file) err = %v, want ErrInvalidArgument", err)
	}

	// 4. 未登记的 repo_id 严禁 CreateProject 或 AttachProjectMount。
	if _, err := env.mgr.CreateProject(ctx, "Bad", []string{"non-existent-repo-id"}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("CreateProject(unregistered) err = %v, want ErrNotFound", err)
	}
	proj, err := env.mgr.CreateProject(ctx, "Empty", nil)
	if err != nil {
		t.Fatalf("CreateProject(empty) failed: %v", err)
	}
	if _, _, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID: proj.Project.ProjectID,
		RepoID:    "unregistered-repo",
	}); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("AttachProjectMount(unregistered) err = %v, want ErrNotFound", err)
	}
}

// TestActiveWriteLockAndForceOverride 验证活跃 Turn 写锁拦截与 force=true 强制覆盖。
func TestActiveWriteLockAndForceOverride(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoDir := initTestGitRepo(t, filepath.Join(env.reposBase, "LockRepo"), "a.txt", "v1\n")
	wtInfo, err := env.ws.CreateWorktree(ctx, repoDir, "feat/lock-wt", "", "")
	if err != nil {
		t.Fatalf("CreateWorktree failed: %v", err)
	}
	wtDir := wtInfo.GetPath()
	unrelatedDir := filepath.Join(env.reposBase, "UnrelatedDir")
	if err := os.MkdirAll(unrelatedDir, 0o700); err != nil {
		t.Fatal(err)
	}

	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := env.mgr.CreateProject(ctx, "LockTest", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	mount := proj.Mounts[0]

	var locked atomic.Bool
	locked.Store(true)
	env.mgr.SetActiveWriteChecker(func(_ context.Context, projectID, mountID string) (bool, string, error) {
		if locked.Load() && projectID == proj.Project.ProjectID && mountID == mount.MountID {
			return true, "turn-writing-42", nil
		}
		return false, "", nil
	})

	// 活跃写锁存在且 force=false：Switch 与 Detach 均应返回 ErrPreconditionFailed。
	if _, _, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:          proj.Project.ProjectID,
		MountID:            mount.MountID,
		TargetWorktreePath: wtDir,
		Force:              false,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("SwitchMountWorktree(locked, force=false) err = %v, want ErrPreconditionFailed", err)
	}
	if _, err := env.mgr.DetachProjectMount(ctx, proj.Project.ProjectID, mount.MountID, false); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("DetachProjectMount(locked, force=false) err = %v, want ErrPreconditionFailed", err)
	}

	// 尝试切往不属于该仓库的外部无关目录即使 force=true 也必须被安全校验拒绝。
	if _, _, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:          proj.Project.ProjectID,
		MountID:            mount.MountID,
		TargetWorktreePath: unrelatedDir,
		Force:              true,
	}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("SwitchMountWorktree(unrelated dir) err = %v, want os.ErrPermission", err)
	}

	// force=true 允许覆盖写锁执行热切与卸载。
	if _, switched, err := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:          proj.Project.ProjectID,
		MountID:            mount.MountID,
		TargetWorktreePath: wtDir,
		Force:              true,
	}); err != nil || switched.ActiveTargetPath != wtDir {
		t.Fatalf("SwitchMountWorktree(locked, force=true) = (%+v, %v), want target %q", switched, err, wtDir)
	}
	if _, err := env.mgr.DetachProjectMount(ctx, proj.Project.ProjectID, mount.MountID, true); err != nil {
		t.Fatalf("DetachProjectMount(locked, force=true) failed: %v", err)
	}
}

// TestResolveAuthorizedMountPath_WithOsRoot 校验 ResolveAuthorizedMountPath 配合 Go 1.25 os.OpenRoot
// 放行合法仓内路径并 100% 阻断 repo-a/../../etc/passwd、跨仓穿越与仓内恶意软链逃逸。
func TestResolveAuthorizedMountPath_WithOsRoot(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoA := filepath.Join(env.reposBase, "repo-a")
	repoB := filepath.Join(env.reposBase, "repo-b")
	if err := os.MkdirAll(filepath.Join(repoA, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repoB, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoA, "sub", "ok.txt"), []byte("authorized-ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoB, "secret.txt"), []byte("repo-b-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	// 在 repoA 内构造一个指向仓外文件的恶意软链，验证 os.OpenRoot 兜底拦截。
	outsideSecret := filepath.Join(env.reposBase, "outside-secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Symlink(outsideSecret, filepath.Join(repoA, "escape-link.txt")); err != nil {
			t.Fatal(err)
		}
	}

	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "repo-a"})
	if err != nil {
		t.Fatal(err)
	}
	regB, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoB, DisplayName: "repo-b"})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := env.mgr.CreateProject(ctx, "SandboxCheck", []string{regA.RepoID, regB.RepoID})
	if err != nil {
		t.Fatal(err)
	}

	// 1. 合法路径放行并经 os.OpenRoot 精准读到内容。
	validVirtual := filepath.Join(proj.Project.ProjectionDir, "repo-a", "sub", "ok.txt")
	pid, mount, relPath, err := env.mgr.ResolveAuthorizedMountPath(ctx, validVirtual)
	if err != nil {
		t.Fatalf("ResolveAuthorizedMountPath(valid) failed: %v", err)
	}
	if pid != proj.Project.ProjectID || mount.MountAlias != "repo-a" || relPath != "sub/ok.txt" {
		t.Fatalf("unexpected resolved tuple: (%q, %q, %q)", pid, mount.MountAlias, relPath)
	}
	root, err := os.OpenRoot(mount.ActiveTargetPath)
	if err != nil {
		t.Fatalf("os.OpenRoot(%q) failed: %v", mount.ActiveTargetPath, err)
	}
	defer func() { _ = root.Close() }()
	data, err := root.ReadFile(relPath)
	if err != nil || string(data) != "authorized-ok" {
		t.Fatalf("root.ReadFile(%q) = (%q, %v), want authorized-ok", relPath, string(data), err)
	}

	// 2. 仓内恶意软链指向仓外文件时，os.OpenRoot 必须 100% 拦截。
	if runtime.GOOS != "windows" {
		_, _, escapeRel, err := env.mgr.ResolveAuthorizedMountPath(ctx, filepath.Join(proj.Project.ProjectionDir, "repo-a", "escape-link.txt"))
		if err != nil {
			t.Fatalf("ResolveAuthorizedMountPath(escape-link) failed unexpectedly: %v", err)
		}
		if _, readErr := root.ReadFile(escapeRel); readErr == nil {
			t.Fatalf("expected os.OpenRoot to block symlink escaping active_target_path")
		}
	}

	// 3. 拦截 ../../etc/passwd 越界穿越、跨仓 ../repo-b 穿越、保留文件名与未授权别名。
	blockedCases := []struct {
		name    string
		rawPath string
		wantErr error
	}{
		{
			name:    "traverse-etc-passwd",
			rawPath: proj.Project.ProjectionDir + "/repo-a/../../etc/passwd",
			wantErr: contracts.ErrInvalidArgument,
		},
		{
			name:    "cross-mount-traversal",
			rawPath: proj.Project.ProjectionDir + "/repo-a/../repo-b/secret.txt",
			wantErr: contracts.ErrInvalidArgument,
		},
		{
			name:    "reserved-snapshot-file",
			rawPath: proj.Project.ProjectionDir + "/.verdor-project.json",
			wantErr: contracts.ErrInvalidArgument,
		},
		{
			name:    "reserved-agents-dir",
			rawPath: proj.Project.ProjectionDir + "/.agents/skills/demo",
			wantErr: contracts.ErrInvalidArgument,
		},
		{
			name:    "unauthorized-alias",
			rawPath: proj.Project.ProjectionDir + "/unknown-repo/file.go",
			wantErr: contracts.ErrNotFound,
		},
		{
			name:    "outside-projects-root",
			rawPath: repoA + "/sub/ok.txt",
			wantErr: contracts.ErrInvalidArgument,
		},
	}
	for _, tc := range blockedCases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := env.mgr.ResolveAuthorizedMountPath(ctx, tc.rawPath)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ResolveAuthorizedMountPath(%q) err = %v, want %v", tc.rawPath, err, tc.wantErr)
			}
		})
	}
}

// TestSafeCleanupRefusesRealDirectory 验证投影目录内若意外存在非受管真实目录，
// DeleteProject 与 removeMountLinkSafe 坚决拒绝删除以守护用户数据。
func TestSafeCleanupRefusesRealDirectory(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	proj, err := env.mgr.CreateProject(ctx, "GuardRealDir", nil)
	if err != nil {
		t.Fatal(err)
	}

	realDir := filepath.Join(proj.Project.ProjectionDir, "accidental-real-dir")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(realDir, "precious.txt")
	if err := os.WriteFile(sentinel, []byte("do-not-delete"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := removeMountLinkSafe(realDir); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("removeMountLinkSafe(realDir) err = %v, want ErrPreconditionFailed", err)
	}
	if _, err := env.mgr.DeleteProject(ctx, proj.Project.ProjectID, false); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("DeleteProject with unmanaged real dir err = %v, want ErrPreconditionFailed", err)
	}
	assertFileContains(t, sentinel, "do-not-delete")
}

// ==============================
// 别名规范化、项目库更新/摘要、旧仓兼容与健康巡检测试
// ==============================

// TestMountAliasNormalizationAndDeduplication 验证非法字符替换、32 字符截断、保留名避让与自动 -2/-3 消重。
func TestMountAliasNormalizationAndDeduplication(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	longName := strings.Repeat("a", 40)
	repoDir := filepath.Join(env.reposBase, "alias-repo")
	if err := os.MkdirAll(repoDir, 0o700); err != nil {
		t.Fatal(err)
	}
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoDir,
		DisplayName:    "My Cool / Repo:Name?",
	})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := env.mgr.CreateProject(ctx, "AliasCheck", nil)
	if err != nil {
		t.Fatal(err)
	}

	// 非法字符替换为 "-"。
	_, m1, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:  proj.Project.ProjectID,
		RepoID:     reg.RepoID,
		MountAlias: "My Cool / Repo:Name?",
	})
	if err != nil {
		t.Fatal(err)
	}
	if m1.MountAlias != "My-Cool-Repo-Name" {
		t.Fatalf("m1.MountAlias = %q, want My-Cool-Repo-Name", m1.MountAlias)
	}

	// 同名再挂载自动追加 -2。
	_, m2, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:  proj.Project.ProjectID,
		RepoID:     reg.RepoID,
		MountAlias: "My Cool / Repo:Name?",
	})
	if err != nil {
		t.Fatal(err)
	}
	if m2.MountAlias != "My-Cool-Repo-Name-2" {
		t.Fatalf("m2.MountAlias = %q, want My-Cool-Repo-Name-2", m2.MountAlias)
	}

	// 保留名 .agents / .verdor-project.json / .tmp-foo 均不可碰撞。
	for _, reserved := range []string{".agents", ".verdor-project.json", ".tmp-xyz"} {
		alias := normalizeMountAlias(reserved, "fallback", map[string]struct{}{})
		if isReservedProjectionEntry(alias) {
			t.Fatalf("normalizeMountAlias(%q) produced reserved alias %q", reserved, alias)
		}
	}

	// 超长名称与消重均严格 <= 32 字符。
	used := map[string]struct{}{}
	a1 := normalizeMountAlias(longName, "", used)
	used[strings.ToLower(a1)] = struct{}{}
	a2 := normalizeMountAlias(longName, "", used)
	if len([]rune(a1)) > contracts.MaxMountAliasRunes || len([]rune(a2)) > contracts.MaxMountAliasRunes {
		t.Fatalf("aliases exceed 32 runes: len(a1)=%d len(a2)=%d", len([]rune(a1)), len([]rune(a2)))
	}
	if !strings.HasSuffix(a2, "-2") {
		t.Fatalf("expected deduplicated suffix -2, got %q", a2)
	}
}

// TestRegisteredRepoRelocationSummaryAndLegacyWrapper 验证项目库重定位、摘要隐私边界与旧单仓自动包装。
func TestRegisteredRepoRelocationSummaryAndLegacyWrapper(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repo1 := filepath.Join(env.reposBase, "RepoOne")
	repo2 := filepath.Join(env.reposBase, "RepoOneMoved")
	unregRepo := filepath.Join(env.reposBase, "LegacyUnregistered")
	for _, d := range []string{repo1, repo2, unregRepo} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	// 在未挂载仓库中放置敏感文件内容，验证 BuildRegisteredReposSummary 绝不读取或泄露。
	if err := os.WriteFile(filepath.Join(repo1, "secret_file.txt"), []byte("SUPER_SECRET_CONTENT_DO_NOT_LEAK"), 0o600); err != nil {
		t.Fatal(err)
	}

	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repo1,
		DisplayName:    "CoreDaemon",
		Description:    "Go daemon kernel",
		Tags:           []string{"go", "kernel"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 依据 design/0076，登记后禁止修改物理绝对路径；修改元数据保持原路径不变。
	if _, err := env.mgr.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{
		RepoID:         reg.RepoID,
		OriginRootPath: repo2,
		Description:    "Moved go daemon kernel",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument when changing path, got: %v", err)
	}

	updated, err := env.mgr.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{
		RepoID:      reg.RepoID,
		Description: "Updated go daemon kernel",
		Tags:        []string{"go", "v2"},
		UpdateTags:  true,
	})
	if err != nil {
		t.Fatalf("UpdateRegisteredRepo failed: %v", err)
	}
	if updated.NormalizedPathKey != NormalizePathKey(repo1) {
		t.Fatalf("NormalizedPathKey = %q, want %q", updated.NormalizedPathKey, NormalizePathKey(repo1))
	}

	// 验证 BuildRegisteredReposSummary 仅含轻量元信息且无文件内容泄露。
	summary, err := env.mgr.BuildRegisteredReposSummary(ctx)
	if err != nil {
		t.Fatalf("BuildRegisteredReposSummary failed: %v", err)
	}
	for _, want := range []string{reg.RepoID, "CoreDaemon", "Updated go daemon kernel", "go", "v2"} {
		if !strings.Contains(summary, want) {
			t.Fatalf("summary missing %q:\n%s", want, summary)
		}
	}
	if strings.Contains(summary, "SUPER_SECRET_CONTENT_DO_NOT_LEAK") || strings.Contains(summary, "secret_file.txt") {
		t.Fatalf("summary leaked unmounted repo file contents:\n%s", summary)
	}

	// EnsureLegacyWorkspaceProject：命中已登记 repo1 时自动复用 repo_id，再次调用复用同一虚拟项目。
	legacy1, err := env.mgr.EnsureLegacyWorkspaceProject(ctx, repo1, "", "")
	if err != nil {
		t.Fatalf("EnsureLegacyWorkspaceProject(registered) failed: %v", err)
	}
	if len(legacy1.Mounts) != 1 || legacy1.Mounts[0].RepoID != reg.RepoID {
		t.Fatalf("expected reused repo_id %q, got %+v", reg.RepoID, legacy1.Mounts)
	}
	legacy1Again, err := env.mgr.EnsureLegacyWorkspaceProject(ctx, repo1, "", "")
	if err != nil {
		t.Fatal(err)
	}
	if legacy1Again.Project.ProjectID != legacy1.Project.ProjectID {
		t.Fatalf("expected EnsureLegacyWorkspaceProject to reuse existing single-mount project")
	}

	// EnsureLegacyWorkspaceProject：未登记目录以 repo_id = "" 过渡包装。
	legacyUnreg, err := env.mgr.EnsureLegacyWorkspaceProject(ctx, unregRepo, "", "")
	if err != nil {
		t.Fatalf("EnsureLegacyWorkspaceProject(unregistered) failed: %v", err)
	}
	if len(legacyUnreg.Mounts) != 1 || legacyUnreg.Mounts[0].RepoID != "" {
		t.Fatalf("expected empty repo_id for unregistered legacy repo, got %+v", legacyUnreg.Mounts)
	}

	// UnregisterRepo：仍有未归档虚拟项目持有活跃挂载时必须拦截（ErrPreconditionFailed），卸载/删除后再幂等移除。
	if removed, err := env.mgr.UnregisterRepo(ctx, reg.RepoID); !errors.Is(err, contracts.ErrPreconditionFailed) || removed {
		t.Fatalf("UnregisterRepo(while active mount exists) = (%v, %v), want (false, ErrPreconditionFailed)", removed, err)
	}
	if _, err := env.mgr.DeleteProject(ctx, legacy1.Project.ProjectID, false); err != nil {
		t.Fatalf("DeleteProject(legacy1) failed: %v", err)
	}
	removed, err := env.mgr.UnregisterRepo(ctx, reg.RepoID)
	if err != nil || !removed {
		t.Fatalf("UnregisterRepo = (%v, %v), want (true, nil)", removed, err)
	}
	removedAgain, err := env.mgr.UnregisterRepo(ctx, reg.RepoID)
	if err != nil || removedAgain {
		t.Fatalf("UnregisterRepo(2nd) = (%v, %v), want (false, nil)", removedAgain, err)
	}
}

// TestCheckMountsHealth_MissingAndRecovery 验证悬空挂载检测（标 missing）与目录恢复（回 active）。
func TestCheckMountsHealth_MissingAndRecovery(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoDir := filepath.Join(env.reposBase, "HealthRepo")
	movedDir := filepath.Join(env.reposBase, "HealthRepo-Elsewhere")
	if err := os.MkdirAll(repoDir, 0o700); err != nil {
		t.Fatal(err)
	}

	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := env.mgr.CreateProject(ctx, "HealthProj", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}

	// 初始健康巡检无异常。
	issues, err := env.mgr.CheckMountsHealth(ctx, proj.Project.ProjectID)
	if err != nil || len(issues) != 0 {
		t.Fatalf("initial CheckMountsHealth = (%+v, %v), want empty", issues, err)
	}

	// 外部移走物理目录，巡检发现 ENOENT 并标 missing，同时刷新 .verdor-project.json。
	if err := os.Rename(repoDir, movedDir); err != nil {
		t.Fatal(err)
	}
	issues, err = env.mgr.CheckMountsHealth(ctx, proj.Project.ProjectID)
	if err != nil || len(issues) != 1 || issues[0].Status != contracts.MountStatusMissing {
		t.Fatalf("missing CheckMountsHealth = (%+v, %v), want 1 missing issue", issues, err)
	}
	reloaded, err := env.mgr.GetProject(ctx, proj.Project.ProjectID)
	if err != nil || reloaded.Mounts[0].Status != contracts.MountStatusMissing {
		t.Fatalf("expected persisted status=missing, got %+v (err=%v)", reloaded, err)
	}

	// 悬空挂载应被 ResolveAuthorizedMountPath 拦截。
	if _, _, _, err := env.mgr.ResolveAuthorizedMountPath(ctx, filepath.Join(proj.Project.ProjectionDir, reloaded.Mounts[0].MountAlias, "a.txt")); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("ResolveAuthorizedMountPath(missing mount) err = %v, want ErrPreconditionFailed", err)
	}

	// 校验快照文件中的 status 已同步为 missing。
	snapRaw, err := os.ReadFile(filepath.Join(proj.Project.ProjectionDir, projectSnapshotFilename))
	if err != nil {
		t.Fatal(err)
	}
	var snap projectSnapshotFile
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Mounts) != 1 || snap.Mounts[0].Status != contracts.MountStatusMissing {
		t.Fatalf("expected snapshot mount status=missing, got %+v", snap.Mounts)
	}

	// 恢复物理目录，再次全量巡检（projectID=""）自动恢复为 active。
	if err := os.Rename(movedDir, repoDir); err != nil {
		t.Fatal(err)
	}
	issues, err = env.mgr.CheckMountsHealth(ctx, "")
	if err != nil || len(issues) != 0 {
		t.Fatalf("recovered CheckMountsHealth = (%+v, %v), want empty", issues, err)
	}
	reloaded, err = env.mgr.GetProject(ctx, proj.Project.ProjectID)
	if err != nil || reloaded.Mounts[0].Status != contracts.MountStatusActive {
		t.Fatalf("expected recovered status=active, got %+v (err=%v)", reloaded, err)
	}
}

// TestMacOSSymlinkAliasDeduplication 验证经由符号链接目录别名（如 macOS /tmp -> /private/tmp）
// 重复登记同一物理仓库时保留用户展示路径且被 NormalizedPathKey 唯一键精准去重。
func TestMacOSSymlinkAliasDeduplication(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink alias test targets POSIX symlinked parent paths")
	}
	ctx := context.Background()
	env := newTestEnv(t)

	realParent := filepath.Join(env.reposBase, "real-parent")
	realRepo := filepath.Join(realParent, "DemoRepo")
	if err := os.MkdirAll(realRepo, 0o700); err != nil {
		t.Fatal(err)
	}
	aliasParent := filepath.Join(env.reposBase, "alias-parent")
	if err := os.Symlink(realParent, aliasParent); err != nil {
		t.Fatal(err)
	}
	aliasedRepo := filepath.Join(aliasParent, "DemoRepo")

	// 以别名路径登记，OriginRootPath 保留用户原始路径，NormalizedPathKey 指向真实物理路径。
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: aliasedRepo})
	if err != nil {
		t.Fatalf("RegisterRepo(aliased) failed: %v", err)
	}
	if reg.OriginRootPath != aliasedRepo {
		t.Fatalf("OriginRootPath = %q, want preserved %q", reg.OriginRootPath, aliasedRepo)
	}

	// 再以真实路径重复登记，应被 NormalizedPathKey 唯一约束精准拦下。
	if _, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: realRepo}); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("RegisterRepo(real duplicate) err = %v, want ErrAlreadyExists", err)
	}

	// 批量 RealToVirtual 同样应通过规范化键跨别名命中。
	proj, err := env.mgr.CreateProject(ctx, "AliasTranslate", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := env.mgr.TranslateProjectPaths(
		ctx,
		proj.Project.ProjectID,
		corev1.PathTranslateDirection_PATH_TRANSLATE_DIRECTION_REAL_TO_VIRTUAL,
		[]string{filepath.Join(realRepo, "pkg", "main.go")},
		0,
	)
	if err != nil || len(entries) != 1 || !entries[0].Matched || entries[0].TranslatedPath != "DemoRepo/pkg/main.go" {
		t.Fatalf("TranslateProjectPaths(real alias) = (%+v, %v), want matched DemoRepo/pkg/main.go", entries, err)
	}
}

// ==============================
// 私有测试夹具与 Git 仓库构造辅助
// ==============================

type testEnv struct {
	root      string
	reposBase string
	paths     contracts.Paths
	store     *storage.SQLiteStore
	ws        contracts.WorkspaceManager
	mgr       *Manager
	clock     time.Time
}

// testGitWorkspace 仅实现 CreateWorktree（调用真实 git worktree add）供单测独立验证，
// 避免与并发修改中的 internal/workspace 包产生编译耦合。
type testGitWorkspace struct {
	contracts.WorkspaceManager
	worktreesBase string
}

func (w *testGitWorkspace) ListWorktrees(_ context.Context, _ string) ([]*corev1.WorktreeInfo, error) {
	return nil, nil
}

func (w *testGitWorkspace) CreateWorktree(ctx context.Context, workspaceRoot, branch, baseRef, targetPath string) (*corev1.WorktreeInfo, error) {
	dest := strings.TrimSpace(targetPath)
	if dest == "" {
		safeBranch := strings.ReplaceAll(branch, "/", "-")
		dest = filepath.Join(w.worktreesBase, filepath.Base(workspaceRoot)+"-"+safeBranch)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return nil, err
	}
	args := []string{"-C", workspaceRoot, "worktree", "add", "-b", branch, dest}
	if strings.TrimSpace(baseRef) != "" {
		args = append(args, strings.TrimSpace(baseRef))
	}
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("git worktree add failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return &corev1.WorktreeInfo{
		Path:   dest,
		Branch: branch,
	}, nil
}

func (w *testGitWorkspace) RemoveWorktree(ctx context.Context, workspaceRoot, worktreePath string, force bool) error {
	args := []string{"-C", workspaceRoot, "worktree", "remove"}
	if force {
		args = append(args, "--force")
	}
	args = append(args, worktreePath)
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("git worktree remove failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	root := t.TempDir()
	homeDir := filepath.Join(root, "home")
	reposBase := filepath.Join(root, "repos")
	worktreesBase := filepath.Join(root, "worktrees")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(reposBase, 0o700); err != nil {
		t.Fatal(err)
	}

	verdorRoot := filepath.Join(homeDir, ".verdor")
	daemonDir := filepath.Join(verdorRoot, "daemon")
	projectsDir := filepath.Join(daemonDir, "p")
	for _, dir := range []string{verdorRoot, daemonDir, projectsDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("create test layout dir %q failed: %v", dir, err)
		}
	}
	paths := contracts.Paths{
		HomeDir:      homeDir,
		RootDir:      verdorRoot,
		DaemonDir:    daemonDir,
		DatabaseFile: filepath.Join(daemonDir, "database.sqlite3"),
		ProjectsDir:  projectsDir,
	}

	store, err := storage.Open(paths.DatabaseFile)
	if err != nil {
		t.Fatalf("storage.Open failed: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ws := &testGitWorkspace{worktreesBase: worktreesBase}
	env := &testEnv{
		root:      root,
		reposBase: reposBase,
		paths:     paths,
		store:     store,
		ws:        ws,
		clock:     time.UnixMilli(1700000000000),
	}
	env.mgr = NewManager(store, paths, ws, WithNow(func() time.Time { return env.clock }))
	return env
}

func (e *testEnv) advanceClock(deltaMs int64) {
	e.clock = e.clock.Add(time.Duration(deltaMs) * time.Millisecond)
}

func initTestGitRepo(t *testing.T, dir, fileName, content string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_TERMINAL_PROMPT=0",
			"LC_ALL=C",
			"GIT_AUTHOR_NAME=Verdor Test",
			"GIT_AUTHOR_EMAIL=test@verdor.dev",
			"GIT_COMMITTER_NAME=Verdor Test",
			"GIT_COMMITTER_EMAIL=test@verdor.dev",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, fileName), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", fileName)
	runGit("commit", "-m", "initial commit")
	return dir
}

func assertFileContains(t *testing.T, path, expectedSubstr string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %q failed: %v", path, err)
	}
	if !strings.Contains(string(raw), expectedSubstr) {
		t.Fatalf("file %q content = %q, want substring %q", path, string(raw), expectedSubstr)
	}
}

func TestRenameProjectUpdatesStoreAndSnapshot(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	details, err := env.mgr.CreateProject(ctx, "初始预览标题", nil)
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	pid := details.Project.ProjectID
	snapPath := filepath.Join(details.Project.ProjectionDir, projectSnapshotFilename)
	assertFileContains(t, snapPath, `"display_name": "初始预览标题"`)

	env.advanceClock(2000)
	renamed, err := env.mgr.RenameProject(ctx, pid, "精炼后的对话标题")
	if err != nil {
		t.Fatalf("RenameProject: %v", err)
	}
	if renamed.Project.DisplayName != "精炼后的对话标题" {
		t.Fatalf("DisplayName = %q, want %q", renamed.Project.DisplayName, "精炼后的对话标题")
	}

	persisted, err := env.mgr.GetProject(ctx, pid)
	if err != nil {
		t.Fatalf("GetProject: %v", err)
	}
	if persisted.Project.DisplayName != "精炼后的对话标题" {
		t.Fatalf("persisted DisplayName = %q, want %q", persisted.Project.DisplayName, "精炼后的对话标题")
	}
	assertFileContains(t, snapPath, `"display_name": "精炼后的对话标题"`)

	// 同名幂等调用不推进 updated_unix_ms。
	updatedBefore := persisted.Project.UpdatedUnixMs
	env.advanceClock(3000)
	same, err := env.mgr.RenameProject(ctx, pid, "  精炼后的对话标题  ")
	if err != nil {
		t.Fatalf("idempotent RenameProject: %v", err)
	}
	if same.Project.UpdatedUnixMs != updatedBefore {
		t.Fatalf("expected idempotent rename to keep UpdatedUnixMs=%d, got %d", updatedBefore, same.Project.UpdatedUnixMs)
	}

	// 归档后的虚拟项目保持只读拒绝改名。
	if _, err := env.mgr.DeleteProject(ctx, pid, true); err != nil {
		t.Fatalf("DeleteProject(archiveOnly): %v", err)
	}
	if _, err := env.mgr.RenameProject(ctx, pid, "尝试修改归档项目"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for archived project, got %v", err)
	}
}
