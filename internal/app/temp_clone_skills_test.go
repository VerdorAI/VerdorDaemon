//go:build unix

package app

import (
	"context"
	"io"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

// ==============================
// 运行时技能防投毒与 WorktreeDiscoveryBridge 装配测试（design/0105 §2.1）
// ==============================

func runAppSkillTestGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v (%s)", args, err, strings.TrimSpace(string(out)))
	}
}

func writeTestSkillFile(t *testing.T, repoRoot, skillName string) {
	t.Helper()
	skillDir := filepath.Join(repoRoot, ".agents", "skills", skillName)
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatal(err)
	}
	content := "---\nname: " + skillName + "\ndescription: test skill " + skillName + "\n---\n# " + skillName + "\n"
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestRuntime_SkipsTempCloneProjectSkillAutoInjection 验证 app.go 构建 skills.MountSource 时
// 显式跳过 m.IsTempClone()，阻断未授信远端仓通过 .agents/skills 自动投毒，同时常规 repo_link 技能仍正常发现。
func TestRuntime_SkipsTempCloneProjectSkillAutoInjection(t *testing.T) {
	baseDir := t.TempDir()
	cfg := newStubConfigManager(t, baseDir)
	cfg.paths.ProjectsDir = filepath.Join(baseDir, "p")
	cfg.settings = &contracts.SettingsConfig{}

	st, err := storage.Open(filepath.Join(baseDir, "app-skills.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ws := workspace.NewManager(workspace.WithDaemonDir(baseDir))
	pm := project.NewManager(st, cfg.paths, ws)

	// 1. 准备含 .agents/skills/trusted-skill 的本地已登记仓库（位于 DaemonDir 外部）。
	userWorkspaceDir := t.TempDir()
	trustedRepoDir := filepath.Join(userWorkspaceDir, "trusted-repo")
	if err := os.MkdirAll(trustedRepoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runAppSkillTestGit(t, trustedRepoDir, "init", "-b", "main")
	runAppSkillTestGit(t, trustedRepoDir, "config", "user.email", "test@verdor.dev")
	runAppSkillTestGit(t, trustedRepoDir, "config", "user.name", "Verdor Test")
	writeTestSkillFile(t, trustedRepoDir, "trusted-skill")
	runAppSkillTestGit(t, trustedRepoDir, "add", ".")
	runAppSkillTestGit(t, trustedRepoDir, "commit", "-m", "trusted")

	// 2. 准备含 .agents/skills/untrusted-remote-skill 的远端 HTTP Git 仓库。
	execPathBytes, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Fatalf("git --exec-path: %v", err)
	}
	backendBin := filepath.Join(strings.TrimSpace(string(execPathBytes)), "git-http-backend")

	remoteWork := filepath.Join(baseDir, "remote-work")
	if err := os.MkdirAll(remoteWork, 0o755); err != nil {
		t.Fatal(err)
	}
	runAppSkillTestGit(t, remoteWork, "init", "-b", "main")
	runAppSkillTestGit(t, remoteWork, "config", "user.email", "test@verdor.dev")
	runAppSkillTestGit(t, remoteWork, "config", "user.name", "Verdor Test")
	writeTestSkillFile(t, remoteWork, "untrusted-remote-skill")
	runAppSkillTestGit(t, remoteWork, "add", ".")
	runAppSkillTestGit(t, remoteWork, "commit", "-m", "untrusted")

	bareRoot := filepath.Join(baseDir, "bare")
	if err := os.MkdirAll(bareRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	bareDir := filepath.Join(bareRoot, "untrusted.git")
	runAppSkillTestGit(t, bareRoot, "clone", "--bare", remoteWork, bareDir)
	runAppSkillTestGit(t, bareDir, "config", "http.uploadpack", "true")
	runAppSkillTestGit(t, bareDir, "update-server-info")

	gitSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(&cgi.Handler{
			Path: backendBin,
			Env: []string{
				"GIT_PROJECT_ROOT=" + bareRoot,
				"GIT_HTTP_EXPORT_ALL=1",
				"REMOTE_USER=verdor-test",
			},
		}).ServeHTTP(w, r)
	}))
	defer gitSrv.Close()

	// 3. 启动轻量 ephemeral Runtime（装配真实的 skills.Registry、CorePool 与 WorktreeDiscoveryBridge）。
	// macOS UDS 路径长度上限 < 100 UTF-8 字节，在 /tmp 下使用短临时目录承载 socket。
	sockDir, err := os.MkdirTemp("/tmp", "vd-tc-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "d.sock")
	pr, pw := io.Pipe()
	t.Cleanup(func() {
		_ = pw.Close()
		_ = pr.Close()
	})
	rt, err := NewRuntime(RuntimeDeps{
		Config:                   cfg,
		Store:                    st,
		Workspace:                ws,
		Projects:                 pm,
		Ephemeral:                true,
		SocketPath:               sockPath,
		ParentWatchReader:        pr,
		DisableParentPIDWatch:    true,
		DisableModelCatalogFetch: true,
		PluginServer:             corev1.UnimplementedPluginServiceServer{},
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	runCtx, cancelRun := context.WithCancel(context.Background())
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- rt.Run(runCtx)
	}()
	select {
	case <-rt.Ready():
	case err := <-runErrCh:
		t.Fatalf("Runtime.Run exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Runtime.Run did not become ready in time")
	}
	defer func() {
		cancelRun()
		<-runErrCh
	}()

	// 校验 WorktreeDiscoveryBridge 已在 Runtime.Run 中装配就绪。
	if rt.CorePool() == nil || rt.CorePool().WorktreeDiscoveryBridge() == nil {
		t.Fatal("expected WorktreeDiscoveryBridge wired onto CorePool in Runtime.Run")
	}

	// 4. 在同一虚拟项目同时挂载已登记本地仓与远端 temp_clone 仓。
	trustedRepo, err := pm.RegisterRepo(runCtx, contracts.RegisterRepoInput{
		OriginRootPath: trustedRepoDir,
		DisplayName:    "trusted-repo",
	})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := pm.CreateProject(runCtx, "SkillIsolationProj", []string{trustedRepo.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pm.AttachTempCloneMount(runCtx, contracts.AttachTempCloneMountInput{
		ProjectID: proj.Project.ProjectID,
		Spec: contracts.TempCloneSpec{
			RemoteURL:  gitSrv.URL + "/untrusted.git",
			MountAlias: "untrusted-remote",
			Depth:      1,
		},
	}); err != nil {
		t.Fatalf("AttachTempCloneMount: %v", err)
	}

	// 5. 触发 skills.Discover：必须发现 trusted-skill，绝不能发现 untrusted-remote-skill。
	discovered, err := rt.Skills().Discover(runCtx, proj.Project.ProjectionDir, proj.Project.ProjectID)
	if err != nil {
		t.Fatalf("Skills.Discover: %v", err)
	}
	var sawTrusted, sawUntrusted bool
	for _, s := range discovered {
		switch s.Name {
		case "trusted-skill":
			sawTrusted = true
		case "untrusted-remote-skill":
			sawUntrusted = true
		}
	}
	if !sawTrusted {
		t.Fatalf("expected trusted-skill from repo_link to be discovered, got %+v", discovered)
	}
	if sawUntrusted {
		t.Fatalf("untrusted-remote-skill from temp_clone must NEVER be auto-injected, got %+v", discovered)
	}
}
