package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// stubProjectManager 仅实现 ResolveAuthorizedMountPath 供 WorkspaceService 独立真根 os.OpenRoot 测试使用（不依赖 internal/project）。
type stubProjectManager struct {
	contracts.ProjectManager
	projDir string
	mounts  map[string]*contracts.ProjectMountRecord // mountAlias -> mount
}

func (s *stubProjectManager) ResolveAuthorizedMountPath(_ context.Context, virtualOrProjPath string) (string, *contracts.ProjectMountRecord, string, error) {
	cleaned := filepath.Clean(virtualOrProjPath)
	projBase := filepath.Clean(s.projDir)
	rel, err := filepath.Rel(projBase, cleaned)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", nil, "", contracts.ErrNotFound
	}
	if rel == "." || rel == "" {
		return "", nil, "", fmt.Errorf("%w: projection root %q does not specify a mount alias", os.ErrPermission, cleaned)
	}
	slashRel := filepath.ToSlash(rel)
	parts := strings.SplitN(slashRel, "/", 2)
	alias := parts[0]
	mount, ok := s.mounts[alias]
	if !ok {
		return "", nil, "", fmt.Errorf("%w: mount alias %q is not authorized", os.ErrPermission, alias)
	}
	sub := ""
	if len(parts) == 2 {
		sub = parts[1]
	}
	cp := *mount
	return "proj_test_1", &cp, sub, nil
}

func TestVirtualProjectOpenRootIsolationAndTraversalBlocking(t *testing.T) {
	ctx := context.Background()
	daemonDir := t.TempDir()
	projDir := filepath.Join(daemonDir, "p", "0123456789abcdef")
	if err := os.MkdirAll(projDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, ".verdor-project.json"), []byte(`{"project_id":"proj_test_1"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	realRepo := t.TempDir()
	outsideSecretDir := t.TempDir()
	writeFixture(t, realRepo, "src/hello.go", []byte("package main\n// virtual mount ok\n"))
	writeFixture(t, outsideSecretDir, "secret.txt", []byte("TOP SECRET"))

	// 在真实仓内放一个指向外部敏感目录的恶意软链，验证 os.OpenRoot(active_target_path) 拦截逃逸。
	if err := os.Symlink(outsideSecretDir, filepath.Join(realRepo, "evil-escape")); err != nil {
		t.Fatal(err)
	}

	// 在虚拟项目投影目录内创建合法子软链 repo-a -> realRepo。
	mountLink := filepath.Join(projDir, "repo-a")
	if err := os.Symlink(realRepo, mountLink); err != nil {
		t.Fatal(err)
	}

	pm := &stubProjectManager{
		projDir: projDir,
		mounts: map[string]*contracts.ProjectMountRecord{
			"repo-a": {
				MountID:          "mnt_a",
				ProjectID:        "proj_test_1",
				MountAlias:       "repo-a",
				OriginRootPath:   realRepo,
				ActiveTargetPath: realRepo,
				Status:           contracts.MountStatusActive,
			},
		},
	}

	mgr := NewManager(WithDaemonDir(daemonDir), WithProjectManager(pm))

	// 1. 通过外层投影根 + 挂载相对路径读文件正常（内部对 realRepo 独立开启 os.OpenRoot）。
	fileResp, err := mgr.ReadWorkspaceFile(ctx, projDir, "repo-a/src/hello.go", 0, 0, false)
	if err != nil {
		t.Fatalf("ReadWorkspaceFile via projDir + mount alias failed: %v", err)
	}
	if !strings.Contains(fileResp.GetTextContent(), "virtual mount ok") {
		t.Fatalf("unexpected file content: %q", fileResp.GetTextContent())
	}

	// 2. 通过子挂载路径直接读文件与列目录正常。
	fileResp2, err := mgr.ReadWorkspaceFile(ctx, mountLink, "src/hello.go", 0, 0, false)
	if err != nil || !strings.Contains(fileResp2.GetTextContent(), "virtual mount ok") {
		t.Fatalf("ReadWorkspaceFile via mountLink failed: %v %v", fileResp2, err)
	}

	listResp, err := mgr.ListDirectory(ctx, projDir, "repo-a/src", true)
	if err != nil || len(listResp.GetEntries()) != 1 || listResp.GetEntries()[0].GetName() != "hello.go" {
		t.Fatalf("ListDirectory via projDir + mount alias failed: %v %v", listResp, err)
	}
	if listResp.GetEntries()[0].GetPath() != "repo-a/src/hello.go" {
		t.Fatalf("expected entry path prefixed with mount alias, got %q", listResp.GetEntries()[0].GetPath())
	}

	listResp2, err := mgr.ListDirectory(ctx, mountLink, "src", true)
	if err != nil || len(listResp2.GetEntries()) != 1 || listResp2.GetEntries()[0].GetPath() != "src/hello.go" {
		t.Fatalf("ListDirectory via mountLink failed: %v %v", listResp2, err)
	}

	// 3. 强安全拦截：repo-a/../../etc/passwd 100% 被阻断。
	if _, err := mgr.ReadWorkspaceFile(ctx, projDir, "repo-a/../../etc/passwd", 0, 0, false); err == nil {
		t.Fatal("expected repo-a/../../etc/passwd via ReadWorkspaceFile(projDir, ...) to be blocked")
	}
	if _, err := mgr.ListDirectory(ctx, projDir, "repo-a/../../etc", true); err == nil {
		t.Fatal("expected repo-a/../../etc via ListDirectory(projDir, ...) to be blocked")
	}
	if _, err := mgr.ReadWorkspaceFile(ctx, projDir+"/repo-a/../../etc", "passwd", 0, 0, false); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected ErrPermission when workspaceRoot contains parent traversal, got %v", err)
	}

	// 4. 严禁对外层 p/<hash>/ 盲目 os.OpenRoot（空 relativeDir 访问投影根本身必须拒绝）。
	if _, err := mgr.ListDirectory(ctx, projDir, "", true); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected ErrPermission on raw projection root listing, got %v", err)
	}
	if _, err := mgr.ReadWorkspaceFile(ctx, projDir, ".verdor-project.json", 0, 0, false); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected ErrPermission reading unauthorized file in projection root, got %v", err)
	}

	// 5. 挂载内部指向宿主机外部的恶意软链仍被 os.OpenRoot(active_target_path) 100% 拦截。
	if _, err := mgr.ReadWorkspaceFile(ctx, projDir, "repo-a/evil-escape/secret.txt", 0, 0, false); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected ErrPermission for symlink escape inside mount root, got %v", err)
	}
}

func TestVirtualProjectGitOperationsViaMount(t *testing.T) {
	ctx := context.Background()
	daemonDir := t.TempDir()
	projDir := filepath.Join(daemonDir, "p", "fedcba9876543210")
	if err := os.MkdirAll(projDir, 0o700); err != nil {
		t.Fatal(err)
	}
	gitRepo := initTempGitRepo(t)
	writeFixture(t, gitRepo, "README.md", []byte("# modified in virtual mount\n"))

	mountLink := filepath.Join(projDir, "repo-git")
	if err := os.Symlink(gitRepo, mountLink); err != nil {
		t.Fatal(err)
	}

	pm := &stubProjectManager{
		projDir: projDir,
		mounts: map[string]*contracts.ProjectMountRecord{
			"repo-git": {
				MountID:          "mnt_git",
				ProjectID:        "proj_test_1",
				MountAlias:       "repo-git",
				OriginRootPath:   gitRepo,
				ActiveTargetPath: gitRepo,
				Status:           contracts.MountStatusActive,
			},
		},
	}

	mgr := NewManager(WithDaemonDir(daemonDir), WithProjectManager(pm))

	st, err := mgr.GitStatus(ctx, mountLink)
	if err != nil || !st.GetIsGitRepo() || !st.GetDirty() {
		t.Fatalf("GitStatus via mountLink failed: %v %v", st, err)
	}

	diff, err := mgr.GetFileDiff(ctx, projDir, "repo-git/README.md", false, 3, 0)
	if err != nil || !strings.Contains(diff.GetUnifiedDiff(), "modified in virtual mount") {
		t.Fatalf("GetFileDiff via projDir + mount alias failed: %v %v", diff, err)
	}

	stagedStatus, err := mgr.StageWorkspaceFiles(ctx, projDir, []string{"repo-git/README.md"}, false)
	if err != nil || len(stagedStatus.GetChanges()) == 0 || stagedStatus.GetChanges()[0].GetPath() != "README.md" {
		t.Fatalf("StageWorkspaceFiles via projDir failed: %v %v", stagedStatus, err)
	}
	if porcelain := testGit(t, gitRepo, "", "status", "--porcelain=v1"); !strings.Contains(porcelain, "M  README.md") {
		t.Fatalf("StageWorkspaceFiles did not update real git index: %q", porcelain)
	}

	var _ corev1.WorkspaceServiceServer = NewWorkspaceServiceHandler(mgr, nil)
}
