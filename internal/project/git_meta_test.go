package project

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func newTestProjectManagerForGitMeta(t *testing.T, opts ...Option) (*Manager, string) {
	t.Helper()
	root := t.TempDir()
	dbPath := filepath.Join(root, "verdor.db")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	paths := contracts.Paths{
		RootDir:     root,
		ProjectsDir: filepath.Join(root, "p"),
	}
	return NewManager(store, paths, nil, opts...), root
}

func TestParseGitRemoteURL(t *testing.T) {
	cases := []struct {
		raw      string
		wantHost string
		wantOwn  string
		wantRepo string
		wantWeb  string
	}{
		{
			raw:      "https://github.com/VerdorAI/VerdorDesktop.git",
			wantHost: "github", wantOwn: "VerdorAI", wantRepo: "VerdorDesktop",
			wantWeb: "https://github.com/VerdorAI/VerdorDesktop",
		},
		{
			raw:      "git@github.com:VerdorAI/VerdorDaemon.git",
			wantHost: "github", wantOwn: "VerdorAI", wantRepo: "VerdorDaemon",
			wantWeb: "https://github.com/VerdorAI/VerdorDaemon",
		},
		{
			raw:      "ssh://git@github.com/xiao-lfeng/demo",
			wantHost: "github", wantOwn: "xiao-lfeng", wantRepo: "demo",
			wantWeb: "https://github.com/xiao-lfeng/demo",
		},
		{
			raw:      "https://gitlab.com/team/sub/proj.git",
			wantHost: "gitlab", wantOwn: "team", wantRepo: "proj",
			wantWeb: "https://gitlab.com/team/sub/proj",
		},
		{
			raw:      "https://internal.corp.local/org/app.git",
			wantHost: "local", wantOwn: "org", wantRepo: "app",
			wantWeb: "",
		},
		// 安全拒绝：包含空白/查询/路径穿越/非法 GitHub owner
		{raw: "git@github.com:../evil/repo.git"},
		{raw: "git@github.com:-badowner/repo.git"},
		{raw: "git@github.com:owner/repo?foo=bar"},
		{raw: "git@evil host:org/repo.git"},
	}

	for _, tc := range cases {
		host, owner, repo, web := parseGitRemoteURL(tc.raw)
		if host != tc.wantHost || owner != tc.wantOwn || repo != tc.wantRepo || web != tc.wantWeb {
			t.Errorf("parseGitRemoteURL(%q) = (%q,%q,%q,%q), want (%q,%q,%q,%q)",
				tc.raw, host, owner, repo, web, tc.wantHost, tc.wantOwn, tc.wantRepo, tc.wantWeb)
		}
	}
}

func TestIsAllowedGitHubIconHostProductionBlocksLocalhost(t *testing.T) {
	if isAllowedGitHubIconHost("127.0.0.1", false) || isAllowedGitHubIconHost("localhost", false) {
		t.Fatalf("production redirect whitelist must reject localhost/127.0.0.1")
	}
	if !isAllowedGitHubIconHost("avatars.githubusercontent.com", false) {
		t.Fatalf("expected avatars.githubusercontent.com allowed")
	}
	if !isAllowedGitHubIconHost("127.0.0.1", true) {
		t.Fatalf("expected 127.0.0.1 allowed only in local test mode")
	}
}

func TestDetectRepoGitMetaSupportsWorktreeDotGitFile(t *testing.T) {
	mgr, _ := newTestProjectManagerForGitMeta(t)

	mainRepo := t.TempDir()
	mainGit := filepath.Join(mainRepo, ".git")
	wtGitDir := filepath.Join(mainGit, "worktrees", "feat-ui")
	if err := os.MkdirAll(wtGitDir, 0o755); err != nil {
		t.Fatalf("mkdir worktrees: %v", err)
	}
	if err := os.WriteFile(filepath.Join(mainGit, "config"), []byte("[remote \"origin\"]\n\turl = https://github.com/VerdorAI/VerdorDaemon.git\n"), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtGitDir, "HEAD"), []byte("ref: refs/heads/feat/ui\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtGitDir, "commondir"), []byte("../..\n"), 0o644); err != nil {
		t.Fatalf("write commondir: %v", err)
	}

	wtDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wtDir, ".git"), []byte("gitdir: "+wtGitDir+"\n"), 0o644); err != nil {
		t.Fatalf("write .git file: %v", err)
	}

	meta := mgr.detectRepoGitMeta(wtDir)
	if !meta.IsGitRepo || meta.HostKind != "github" || meta.RemoteOwner != "VerdorAI" || meta.RemoteRepo != "VerdorDaemon" || meta.CurrentBranch != "feat/ui" {
		t.Fatalf("unexpected worktree git meta: %+v", meta)
	}
}

func TestFetchAndCacheGitHubIconSecurityGuards(t *testing.T) {
	validPNG := []byte{
		0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n',
		0x00, 0x00, 0x00, 0x0d, 'I', 'H', 'D', 'R',
	}
	oversized := append(append([]byte{}, validPNG...), bytes.Repeat([]byte{0x41}, repoIconMaxBytes+16)...)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/bad-redirect.png"):
			http.Redirect(w, r, "https://evil.example.com/icon.png", http.StatusFound)
		case strings.HasPrefix(r.URL.Path, "/oversized.png"):
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(oversized)
		case strings.HasPrefix(r.URL.Path, "/not-image.png"):
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html>not an image</html>"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cacheDir := filepath.Join(t.TempDir(), "cache", "repo-icons")
	for _, owner := range []string{"bad-redirect", "oversized", "not-image"} {
		if dataURL, ok := fetchAndCacheGitHubIcon(context.Background(), srv.URL, cacheDir, "repo-sec", owner); ok || dataURL != "" {
			t.Fatalf("expected owner %q rejected, got ok=%v url=%q", owner, ok, dataURL)
		}
	}
}

func TestUpdateRegisteredRepoRejectsPathChange(t *testing.T) {
	mgr, _ := newTestProjectManagerForGitMeta(t)
	ctx := context.Background()

	dirA := t.TempDir()
	dirB := t.TempDir()
	rec, err := mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: dirA,
		DisplayName:    "Alpha",
	})
	if err != nil {
		t.Fatalf("RegisterRepo: %v", err)
	}

	// 允许携带相同路径更新名称与标签
	updated, err := mgr.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{
		RepoID:           rec.RepoID,
		ExpectedRevision: rec.Revision,
		OriginRootPath:   dirA,
		DisplayName:      "Alpha Renamed",
		Tags:             []string{"go"},
		UpdateTags:       true,
	})
	if err != nil {
		t.Fatalf("UpdateRegisteredRepo same path failed: %v", err)
	}
	if updated.DisplayName != "Alpha Renamed" {
		t.Fatalf("unexpected display name: %q", updated.DisplayName)
	}

	// 禁止修改物理目录路径
	_, err = mgr.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{
		RepoID:           rec.RepoID,
		ExpectedRevision: updated.Revision,
		OriginRootPath:   dirB,
		DisplayName:      "Alpha Moved",
	})
	if !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument when changing origin_root_path, got: %v", err)
	}
}

func TestInspectRegisteredRepoDetectsGitIconRulesAndSkills(t *testing.T) {
	validPNG := []byte{
		0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n',
		0x00, 0x00, 0x00, 0x0d, 'I', 'H', 'D', 'R',
	}
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/VerdorAI.png") {
			hits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(validPNG)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	mgr, _ := newTestProjectManagerForGitMeta(t, WithGitHubIconBaseURL(srv.URL))
	var notified atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	mgr.SetRepoLibraryNotifier(ctx, func(_, _ string) {
		notified.Add(1)
	})

	repoDir := t.TempDir()
	dotGit := filepath.Join(repoDir, ".git")
	if err := os.MkdirAll(dotGit, 0o755); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dotGit, "HEAD"), []byte("ref: refs/heads/master\n"), 0o644); err != nil {
		t.Fatalf("write HEAD: %v", err)
	}
	gitCfg := "[remote \"origin\"]\n\turl = git@github.com:VerdorAI/VerdorDesktop.git\n"
	if err := os.WriteFile(filepath.Join(dotGit, "config"), []byte(gitCfg), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "AGENTS.md"), []byte("# Rules\n"), 0o644); err != nil {
		t.Fatalf("write AGENTS.md: %v", err)
	}
	skillDir := filepath.Join(repoDir, ".agents", "skills", "ts-doc")
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatalf("mkdir skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("# ts-doc\n"), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}

	rec, err := mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{
		OriginRootPath: repoDir,
		DisplayName:    "VerdorDesktop",
	})
	if err != nil {
		t.Fatalf("RegisterRepo: %v", err)
	}

	// 并发调用 InspectRegisteredRepo 验证单飞与原子落盘无竞态
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inspected, inspectErr := mgr.InspectRegisteredRepo(ctx, rec.RepoID, true)
			if inspectErr != nil {
				errs <- inspectErr
				return
			}
			if !inspected.PathExists ||
				inspected.Repo.GitMeta == nil ||
				!inspected.Repo.GitMeta.IsGitRepo ||
				inspected.Repo.GitMeta.HostKind != "github" ||
				inspected.Repo.GitMeta.RemoteOwner != "VerdorAI" ||
				inspected.Repo.GitMeta.RemoteRepo != "VerdorDesktop" ||
				inspected.Repo.GitMeta.CurrentBranch != "master" {
				errs <- errors.New("unexpected git meta")
				return
			}
			if !strings.HasPrefix(inspected.Repo.IconDataURL, "data:image/png;base64,") || inspected.Repo.IconSource != "github" {
				errs <- errors.New("missing cached github icon data url")
				return
			}
			if len(inspected.RuleFiles) != 1 || inspected.RuleFiles[0].Name != "AGENTS.md" {
				errs <- errors.New("unexpected rule files")
				return
			}
			if len(inspected.ProjectSkills) != 1 || inspected.ProjectSkills[0] != "ts-doc" {
				errs <- errors.New("unexpected project skills")
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}

	// UnregisterRepo 必须同步清理缓存图标
	removed, err := mgr.UnregisterRepo(ctx, rec.RepoID)
	if err != nil || !removed {
		t.Fatalf("UnregisterRepo = (%v, %v)", removed, err)
	}
	if cached := readCachedRepoIconDataURL(mgr.repoIconCacheDir(), rec.RepoID); cached != "" {
		t.Fatalf("expected cached icon removed after unregister")
	}
}
