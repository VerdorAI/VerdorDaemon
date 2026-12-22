package project

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// TestAttachProjectMount_CoexistingMainAndMultipleWorktrees 验证同一虚拟项目内允许同时挂载
// 同一仓库的主目录（main）与多个并行 Git Worktree，各自拥有独立别名、独立工作树目录与独立快照条目。
func TestAttachProjectMount_CoexistingMainAndMultipleWorktrees(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "AlphaRepo"), "marker.txt", "main-content\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoA,
		DisplayName:    "AlphaRepo",
	})
	if err != nil {
		t.Fatalf("RegisterRepo failed: %v", err)
	}

	details, err := env.mgr.CreateProject(ctx, "Parallel Worktree Workspace", []string{regA.RepoID})
	if err != nil {
		t.Fatalf("CreateProject failed: %v", err)
	}
	if len(details.Mounts) != 1 {
		t.Fatalf("expected 1 initial mount, got %d", len(details.Mounts))
	}
	mainMount := details.Mounts[0]
	if mainMount.IsWorktree {
		t.Fatalf("expected initial mount to be main directory, got is_worktree=true")
	}

	// 并列创建并挂入第一条独立分支工作树。
	env.advanceClock(1000)
	details, wtA, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:    details.Project.ProjectID,
		RepoID:       regA.RepoID,
		CreateBranch: "feat/parallel-a",
	})
	if err != nil {
		t.Fatalf("AttachProjectMount(feat/parallel-a) failed: %v", err)
	}
	if !wtA.IsWorktree || wtA.ActiveWorktreeBranch != "feat/parallel-a" {
		t.Fatalf("unexpected wtA metadata: %+v", wtA)
	}
	if wtA.MountAlias != "AlphaRepo-feat-parallel-a" {
		t.Fatalf("wtA.MountAlias = %q, want %q", wtA.MountAlias, "AlphaRepo-feat-parallel-a")
	}

	// 并列创建并挂入第二条独立分支工作树。
	env.advanceClock(1000)
	details, wtB, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:    details.Project.ProjectID,
		RepoID:       regA.RepoID,
		CreateBranch: "feat/parallel-b",
	})
	if err != nil {
		t.Fatalf("AttachProjectMount(feat/parallel-b) failed: %v", err)
	}
	if !wtB.IsWorktree || wtB.ActiveWorktreeBranch != "feat/parallel-b" {
		t.Fatalf("unexpected wtB metadata: %+v", wtB)
	}
	if wtB.MountAlias != "AlphaRepo-feat-parallel-b" {
		t.Fatalf("wtB.MountAlias = %q, want %q", wtB.MountAlias, "AlphaRepo-feat-parallel-b")
	}
	if details.Project.LayoutMode != contracts.ProjectLayoutMulti {
		t.Fatalf("LayoutMode = %q, want multi", details.Project.LayoutMode)
	}
	if len(details.Mounts) != 3 {
		t.Fatalf("expected 3 coexisting mounts, got %d", len(details.Mounts))
	}

	// 写入各自独立的文件内容，验证主目录与两个 worktree 完全隔离且同屏可读。
	if err := os.WriteFile(filepath.Join(wtA.ActiveTargetPath, "marker.txt"), []byte("branch-a-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtB.ActiveTargetPath, "marker.txt"), []byte("branch-b-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if runtime.GOOS != "windows" {
		assertFileContains(t, filepath.Join(details.Project.ProjectionDir, mainMount.MountAlias, "marker.txt"), "main-content")
		assertFileContains(t, filepath.Join(details.Project.ProjectionDir, wtA.MountAlias, "marker.txt"), "branch-a-content")
		assertFileContains(t, filepath.Join(details.Project.ProjectionDir, wtB.MountAlias, "marker.txt"), "branch-b-content")
	}

	// 验证 .verdor-project.json 同时收录全部 3 个挂载条目。
	snapRaw, err := os.ReadFile(filepath.Join(details.Project.ProjectionDir, projectSnapshotFilename))
	if err != nil {
		t.Fatalf("read snapshot failed: %v", err)
	}
	var snap projectSnapshotFile
	if err := json.Unmarshal(snapRaw, &snap); err != nil {
		t.Fatalf("unmarshal snapshot failed: %v", err)
	}
	if len(snap.Mounts) != 3 {
		t.Fatalf("snapshot mounts len = %d, want 3", len(snap.Mounts))
	}

	// CreateBranch 与 WorktreePath 互斥校验。
	if _, _, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:    details.Project.ProjectID,
		RepoID:       regA.RepoID,
		WorktreePath: wtA.ActiveTargetPath,
		CreateBranch: "feat/invalid",
	}); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument when both CreateBranch and WorktreePath set, got %v", err)
	}

	// 非法 BaseRef 失败时不得留下脏挂载。
	if _, _, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:    details.Project.ProjectID,
		RepoID:       regA.RepoID,
		CreateBranch: "feat/broken",
		BaseRef:      "refs/heads/does-not-exist",
	}); err == nil {
		t.Fatalf("expected error for nonexistent BaseRef")
	}
	after, err := env.mgr.GetProject(ctx, details.Project.ProjectID)
	if err != nil {
		t.Fatalf("GetProject failed: %v", err)
	}
	if len(after.Mounts) != 3 {
		t.Fatalf("expected mount count to remain 3 after failed worktree creation, got %d", len(after.Mounts))
	}
}
