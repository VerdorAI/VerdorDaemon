package app

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

type stubDraftStore struct {
	contracts.Store
	repos map[string]*contracts.RegisteredRepoRecord
}

func (s *stubDraftStore) GetRegisteredRepo(_ context.Context, repoID string) (*contracts.RegisteredRepoRecord, error) {
	if rec, ok := s.repos[repoID]; ok {
		return rec, nil
	}
	return nil, contracts.ErrNotFound
}

type stubDraftConfig struct {
	contracts.ConfigManager
	homeDir string
}

func (s *stubDraftConfig) Paths() contracts.Paths {
	return contracts.Paths{HomeDir: s.homeDir}
}

func TestPluginHostAdapterDraftScopeResolveTargetsAndHomeExclusion(t *testing.T) {
	ctx := context.Background()
	homeDir := t.TempDir()
	if resolved, err := filepath.EvalSymlinks(homeDir); err == nil {
		homeDir = filepath.Clean(resolved)
	}

	repoA := t.TempDir()
	repoB := t.TempDir()
	runAppTestGit(t, repoA, "init", "-b", "main")
	runAppTestGit(t, repoA, "remote", "add", "origin", "https://github.com/VerdorAI/alpha.git")
	if err := os.WriteFile(filepath.Join(repoB, "README.md"), []byte("# b\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	store := &stubDraftStore{
		repos: map[string]*contracts.RegisteredRepoRecord{
			"repo-a": {
				RepoID:         "repo-a",
				DisplayName:    "Alpha",
				OriginRootPath: repoA,
			},
			"repo-b": {
				RepoID:         "repo-b",
				DisplayName:    "Beta",
				OriginRootPath: repoB,
				GitMeta: &contracts.RepoGitMeta{
					IsGitRepo: false,
					HostKind:  "none",
				},
			},
		},
	}

	projMgr := &stubGitProjectManager{
		projectID: "proj-virt",
		mount: &contracts.ProjectMountRecord{
			MountID:          "m-virt-1",
			ProjectID:        "proj-virt",
			MountAlias:       "alpha-mount",
			ActiveTargetPath: repoA,
			Status:           contracts.MountStatusActive,
		},
	}
	wsMgr := workspace.NewManager()
	defer wsMgr.Close()

	adapter := &pluginHostAdapter{
		runtime: &Runtime{
			deps: RuntimeDeps{
				Config:    &stubDraftConfig{homeDir: homeDir},
				Store:     store,
				Workspace: wsMgr,
			},
		},
		projectMgr: projMgr,
	}

	// 1. 欢迎态 ResolveInvocationScope 去重保序生成 draft:<repo_id>，自动忽略未知 repoID。
	scope, err := adapter.ResolveInvocationScope(ctx, "", "", []string{"repo-a", "unknown-repo", "repo-b", "repo-a"})
	if err != nil {
		t.Fatalf("ResolveInvocationScope(draft): %v", err)
	}
	if !scope.IsDraftScope || scope.ProjectID != "" || scope.BoundSessionID != "" {
		t.Fatalf("unexpected draft scope flags: %+v", scope)
	}
	if !slices.Equal(scope.AllowedMountIDs, []string{"draft:repo-a", "draft:repo-b"}) {
		t.Fatalf("AllowedMountIDs = %v, want [draft:repo-a draft:repo-b]", scope.AllowedMountIDs)
	}
	if len(scope.DraftMounts) != 2 || scope.DraftMounts[0].GetMountAlias() != "Alpha" || scope.DraftMounts[1].GetMountAlias() != "Beta" {
		t.Fatalf("unexpected DraftMounts: %+v", scope.DraftMounts)
	}

	// 2. resolveMountTarget 在 projectID="" 且 mountID="draft:<repo_id>" 时解析真实物理根；未知或非草稿 ID 拒绝。
	phys, alias, isWT, err := adapter.resolveMountTarget(ctx, "", "draft:repo-a")
	if err != nil || phys != filepath.Clean(repoA) || alias != "Alpha" || isWT {
		t.Fatalf("resolveMountTarget(draft:repo-a) = (%q,%q,%v,%v)", phys, alias, isWT, err)
	}
	if _, _, _, err := adapter.resolveMountTarget(ctx, "", "draft:does-not-exist"); err == nil {
		t.Fatalf("unknown draft mount should fail")
	}

	// 3. ResolveActivationTargets(welcome, repoIDs) 解析真实物理根与 Git hostKind（repoA 识别为 github）。
	wScope, wTargets, err := adapter.ResolveActivationTargets(ctx, homeDir, "", []string{"repo-a", "repo-b"}, true)
	if err != nil || !wScope.IsDraftScope || len(wTargets) != 2 {
		t.Fatalf("ResolveActivationTargets(welcome, repos) = (%+v, %+v, %v)", wScope, wTargets, err)
	}
	if !wTargets[0].IsGitRepo || wTargets[0].GitHostKind != "github" {
		t.Fatalf("repo-a expected github host kind, got %+v", wTargets[0])
	}
	if wTargets[1].IsGitRepo {
		t.Fatalf("repo-b expected non-git, got %+v", wTargets[1])
	}

	// 4. 欢迎态空 repoIDs 即使传入 workspaceRoot=$HOME，也绝不可把 $HOME 当项目工作区根！
	_, emptyWelcomeTargets, err := adapter.ResolveActivationTargets(ctx, homeDir, "", nil, true)
	if err != nil || len(emptyWelcomeTargets) != 0 {
		t.Fatalf("welcome without repoIDs must return 0 targets even with $HOME workspaceRoot, got %+v err=%v", emptyWelcomeTargets, err)
	}

	// 5. 存量单工作区自由会话若 workspaceRoot == $HOME，同样不得将 $HOME 当作有效项目根。
	_, homeSessionTargets, err := adapter.ResolveActivationTargets(ctx, homeDir, "", nil, false)
	if err != nil || len(homeSessionTargets) != 0 {
		t.Fatalf("session with workspaceRoot==$HOME must exclude $HOME, got %+v err=%v", homeSessionTargets, err)
	}

	// 6. 虚拟项目会话解析活跃挂载 ActiveTargetPath 与 Git hostKind。
	sScope, sTargets, err := adapter.ResolveActivationTargets(ctx, repoA, "", nil, false)
	if err != nil || sScope.ProjectID != "proj-virt" || len(sTargets) != 1 || sTargets[0].GitHostKind != "github" {
		t.Fatalf("ResolveActivationTargets(virtual project) mismatch: scope=%+v targets=%+v err=%v", sScope, sTargets, err)
	}
}
