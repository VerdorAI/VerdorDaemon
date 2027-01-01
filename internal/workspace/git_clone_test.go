package workspace

import (
	"context"
	"errors"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
)

type testGitHTTPFixture struct {
	serverURL         string
	sampleRepoURL     string
	escapingRepoURL   string
	absSymlinkRepoURL string
	safeSymlinkURL    string
	c1SHA             string
	c2SHA             string
	c3SHA             string
	featSHA           string
	bareRoot          string
}

func startTestGitHTTPServer(t *testing.T, hook func(w http.ResponseWriter, r *http.Request) bool) *testGitHTTPFixture {
	t.Helper()

	execPathBytes, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Fatalf("git --exec-path: %v", err)
	}
	backendBin := filepath.Join(strings.TrimSpace(string(execPathBytes)), "git-http-backend")
	if runtime.GOOS == "windows" {
		if _, statErr := os.Stat(backendBin + ".exe"); statErr == nil {
			backendBin += ".exe"
		}
	}
	if _, statErr := os.Stat(backendBin); statErr != nil {
		t.Skipf("git-http-backend not available at %s: %v", backendBin, statErr)
	}

	bareRoot := t.TempDir()
	fix := &testGitHTTPFixture{bareRoot: bareRoot}

	// 1. 构造含 3 个主线提交与 1 个特性分支的常规测试仓库。
	srcWork := t.TempDir()
	runCloneTestGit(t, srcWork, "init", "-b", "main")
	runCloneTestGit(t, srcWork, "config", "user.email", "test@verdor.dev")
	runCloneTestGit(t, srcWork, "config", "user.name", "Verdor Test")

	writeFixture(t, srcWork, "README.md", []byte("commit 1\n"))
	runCloneTestGit(t, srcWork, "add", ".")
	runCloneTestGit(t, srcWork, "commit", "-m", "c1")
	fix.c1SHA = strings.TrimSpace(runCloneTestGit(t, srcWork, "rev-parse", "HEAD"))

	writeFixture(t, srcWork, "README.md", []byte("commit 2\n"))
	runCloneTestGit(t, srcWork, "add", ".")
	runCloneTestGit(t, srcWork, "commit", "-m", "c2")
	fix.c2SHA = strings.TrimSpace(runCloneTestGit(t, srcWork, "rev-parse", "HEAD"))

	writeFixture(t, srcWork, "README.md", []byte("commit 3\n"))
	runCloneTestGit(t, srcWork, "add", ".")
	runCloneTestGit(t, srcWork, "commit", "-m", "c3")
	fix.c3SHA = strings.TrimSpace(runCloneTestGit(t, srcWork, "rev-parse", "HEAD"))

	runCloneTestGit(t, srcWork, "checkout", "-b", "feat/demo")
	writeFixture(t, srcWork, "feature.txt", []byte("feature branch\n"))
	runCloneTestGit(t, srcWork, "add", ".")
	runCloneTestGit(t, srcWork, "commit", "-m", "feat commit")
	fix.featSHA = strings.TrimSpace(runCloneTestGit(t, srcWork, "rev-parse", "HEAD"))
	runCloneTestGit(t, srcWork, "checkout", "main")

	publishBareRepo(t, srcWork, filepath.Join(bareRoot, "sample.git"))

	// 2. 构造含 Git Index 120000 相对逃逸软链（../../etc/passwd）的恶意仓库。
	escWork := t.TempDir()
	runCloneTestGit(t, escWork, "init", "-b", "main")
	runCloneTestGit(t, escWork, "config", "user.email", "test@verdor.dev")
	runCloneTestGit(t, escWork, "config", "user.name", "Verdor Test")
	writeFixture(t, escWork, "README.md", []byte("evil\n"))
	runCloneTestGit(t, escWork, "add", "README.md")
	addGitSymlinkIndexEntry(t, escWork, "sub/escape-link", "../../etc/passwd")
	runCloneTestGit(t, escWork, "commit", "-m", "add escaping relative symlink")
	publishBareRepo(t, escWork, filepath.Join(bareRoot, "escaping-symlink.git"))

	// 3. 构造含 Git Index 120000 绝对路径软链（/etc/passwd）的恶意仓库。
	absWork := t.TempDir()
	runCloneTestGit(t, absWork, "init", "-b", "main")
	runCloneTestGit(t, absWork, "config", "user.email", "test@verdor.dev")
	runCloneTestGit(t, absWork, "config", "user.name", "Verdor Test")
	addGitSymlinkIndexEntry(t, absWork, "abs-link", "/etc/passwd")
	runCloneTestGit(t, absWork, "commit", "-m", "add escaping absolute symlink")
	publishBareRepo(t, absWork, filepath.Join(bareRoot, "abs-symlink.git"))

	// 4. 构造含合法仓内相对软链（sub/ok-link -> ../README.md）的安全仓库。
	safeWork := t.TempDir()
	runCloneTestGit(t, safeWork, "init", "-b", "main")
	runCloneTestGit(t, safeWork, "config", "user.email", "test@verdor.dev")
	runCloneTestGit(t, safeWork, "config", "user.name", "Verdor Test")
	writeFixture(t, safeWork, "README.md", []byte("safe\n"))
	runCloneTestGit(t, safeWork, "add", "README.md")
	addGitSymlinkIndexEntry(t, safeWork, "sub/ok-link", "../README.md")
	runCloneTestGit(t, safeWork, "commit", "-m", "add safe internal symlink")
	publishBareRepo(t, safeWork, filepath.Join(bareRoot, "safe-symlink.git"))

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hook != nil && hook(w, r) {
			return
		}
		cgiHandler := &cgi.Handler{
			Path: backendBin,
			Env: []string{
				"GIT_PROJECT_ROOT=" + bareRoot,
				"GIT_HTTP_EXPORT_ALL=1",
				"REMOTE_USER=verdor-test",
			},
		}
		cgiHandler.ServeHTTP(w, r)
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	fix.serverURL = srv.URL
	fix.sampleRepoURL = srv.URL + "/sample.git"
	fix.escapingRepoURL = srv.URL + "/escaping-symlink.git"
	fix.absSymlinkRepoURL = srv.URL + "/abs-symlink.git"
	fix.safeSymlinkURL = srv.URL + "/safe-symlink.git"
	return fix
}

func publishBareRepo(t *testing.T, srcWork, bareDir string) {
	t.Helper()
	runCloneTestGit(t, filepath.Dir(bareDir), "clone", "--bare", srcWork, bareDir)
	runCloneTestGit(t, bareDir, "config", "http.uploadpack", "true")
	runCloneTestGit(t, bareDir, "config", "uploadpack.allowAnySHA1InWant", "true")
	runCloneTestGit(t, bareDir, "config", "uploadpack.allowReachableSHA1InWant", "true")
	runCloneTestGit(t, bareDir, "update-server-info")
}

func addGitSymlinkIndexEntry(t *testing.T, repoDir, entryPath, linkTarget string) {
	t.Helper()
	cmd := exec.Command("git", "-C", repoDir, "hash-object", "-w", "--stdin")
	cmd.Stdin = strings.NewReader(linkTarget)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git hash-object: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	oid := strings.TrimSpace(string(out))
	runCloneTestGit(t, repoDir, "update-index", "--add", "--cacheinfo", "120000,"+oid+","+entryPath)
}

func runCloneTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v (%s)", args, err, strings.TrimSpace(string(out)))
	}
	return string(out)
}

func assertCodedReason(t *testing.T, err error, wantSentinel error, wantReason contracts.ErrorReason) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with reason %q, got nil", wantReason)
	}
	if wantSentinel != nil && !errors.Is(err, wantSentinel) {
		t.Fatalf("expected sentinel %v, got %v", wantSentinel, err)
	}
	var ce *contracts.CodedError
	if !errors.As(err, &ce) {
		t.Fatalf("expected *contracts.CodedError, got %T (%v)", err, err)
	}
	if ce.Reason != wantReason {
		t.Fatalf("reason = %q, want %q (err=%v)", ce.Reason, wantReason, err)
	}
}

func TestValidateRemoteGitURL(t *testing.T) {
	mgr := NewManager()

	validCases := []struct {
		name         string
		raw          string
		wantScheme   string
		wantHost     string
		wantAlias    string
		wantInsecure bool
		wantNorm     string
	}{
		{
			name:         "https standard",
			raw:          "https://github.com/VerdorAI/VerdorDaemon.git",
			wantScheme:   "https",
			wantHost:     "github.com",
			wantAlias:    "VerdorDaemon",
			wantInsecure: false,
			wantNorm:     "https://github.com/VerdorAI/VerdorDaemon.git",
		},
		{
			name:         "http plaintext marked insecure",
			raw:          "http://git.internal.corp:8080/team/my_repo.git/",
			wantScheme:   "http",
			wantHost:     "git.internal.corp:8080",
			wantAlias:    "my_repo",
			wantInsecure: true,
			wantNorm:     "http://git.internal.corp:8080/team/my_repo.git",
		},
		{
			name:         "http ipv6 literal",
			raw:          "http://[::1]:9090/org/demo.git",
			wantScheme:   "http",
			wantHost:     "[::1]:9090",
			wantAlias:    "demo",
			wantInsecure: true,
			wantNorm:     "http://[::1]:9090/org/demo.git",
		},
		{
			name:         "git protocol plaintext marked insecure",
			raw:          "git://git.internal.corp:9418/team/my_repo.git/",
			wantScheme:   "git",
			wantHost:     "git.internal.corp:9418",
			wantAlias:    "my_repo",
			wantInsecure: true,
			wantNorm:     "git://git.internal.corp:9418/team/my_repo.git",
		},
		{
			name:         "git protocol ipv6 literal",
			raw:          "git://[::1]:9418/org/demo.git",
			wantScheme:   "git",
			wantHost:     "[::1]:9418",
			wantAlias:    "demo",
			wantInsecure: true,
			wantNorm:     "git://[::1]:9418/org/demo.git",
		},
		{
			name:         "git+ssh with user and port",
			raw:          "git+ssh://git@github.com:22/VerdorAI/VerdorCLI.git",
			wantScheme:   "git+ssh",
			wantHost:     "github.com:22",
			wantAlias:    "VerdorCLI",
			wantInsecure: false,
			wantNorm:     "git+ssh://git@github.com:22/VerdorAI/VerdorCLI.git",
		},
		{
			name:         "ssh+git without user",
			raw:          "ssh+git://git.example.com/team/service",
			wantScheme:   "ssh+git",
			wantHost:     "git.example.com",
			wantAlias:    "service",
			wantInsecure: false,
			wantNorm:     "ssh+git://git.example.com/team/service",
		},
		{
			name:         "ssh with user and port",
			raw:          "ssh://git@github.com:22/VerdorAI/VerdorCLI.git",
			wantScheme:   "ssh",
			wantHost:     "github.com:22",
			wantAlias:    "VerdorCLI",
			wantInsecure: false,
			wantNorm:     "ssh://git@github.com:22/VerdorAI/VerdorCLI.git",
		},
		{
			name:         "ssh without user",
			raw:          "ssh://git.example.com/team/service",
			wantScheme:   "ssh",
			wantHost:     "git.example.com",
			wantAlias:    "service",
			wantInsecure: false,
			wantNorm:     "ssh://git.example.com/team/service",
		},
		{
			name:         "scp git at host",
			raw:          "git@github.com:VerdorAI/VerdorDesktop.git",
			wantScheme:   "scp",
			wantHost:     "github.com",
			wantAlias:    "VerdorDesktop",
			wantInsecure: false,
			wantNorm:     "git@github.com:VerdorAI/VerdorDesktop.git",
		},
		{
			name:         "scp without user qualified host",
			raw:          "github.com:VerdorAI/VerdorHub.git",
			wantScheme:   "scp",
			wantHost:     "github.com",
			wantAlias:    "VerdorHub",
			wantInsecure: false,
			wantNorm:     "github.com:VerdorAI/VerdorHub.git",
		},
		{
			name:         "alias truncated to 32 runes",
			raw:          "https://github.com/org/this-repository-name-is-way-longer-than-thirty-two-chars.git",
			wantScheme:   "https",
			wantHost:     "github.com",
			wantAlias:    "this-repository-name-is-way-long",
			wantInsecure: false,
			wantNorm:     "https://github.com/org/this-repository-name-is-way-longer-than-thirty-two-chars.git",
		},
		{
			name:         "alias fallback to repo",
			raw:          "https://github.com/org/---.git",
			wantScheme:   "https",
			wantHost:     "github.com",
			wantAlias:    "repo",
			wantInsecure: false,
			wantNorm:     "https://github.com/org/---.git",
		},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := mgr.ValidateRemoteGitURL(tc.raw)
			if err != nil {
				t.Fatalf("ValidateRemoteGitURL(%q) unexpected error: %v", tc.raw, err)
			}
			if got.Scheme != tc.wantScheme ||
				got.Host != tc.wantHost ||
				got.DefaultAlias != tc.wantAlias ||
				got.InsecureTransport != tc.wantInsecure ||
				got.NormalizedURL != tc.wantNorm {
				t.Fatalf("got %+v, want scheme=%q host=%q alias=%q insecure=%v norm=%q",
					got, tc.wantScheme, tc.wantHost, tc.wantAlias, tc.wantInsecure, tc.wantNorm)
			}
		})
	}

	invalidCases := []string{
		"",
		"   ",
		"https://github.com/org/repo\n",
		"https://github.com/org/repo\x00",
		"https://github.com/org/my repo.git",
		"-uhttps://github.com/org/repo.git",
		"--upload-pack=sh",
		"file:///tmp/repo.git",
		"FILE:///tmp/repo.git",
		"ext::sh -c id",
		"fd::0",
		"/tmp/local/repo",
		"~/projects/repo",
		"./relative/repo",
		"../parent/repo",
		`C:\Users\dev\repo`,
		"C:/Users/dev/repo",
		"C:repo/path",
		"https://token@github.com/org/repo.git",
		"https://user:pass@github.com/org/repo.git",
		"http://user@git.internal/org/repo.git",
		"http://user:pass@git.internal/org/repo.git",
		"git://user@git.internal/org/repo.git",
		"git://user:pass@git.internal/org/repo.git",
		"git://git.internal/",
		"git://git.internal/org/repo.git?token=secret",
		"git+ssh://git:secret@github.com/org/repo.git",
		"ssh+git://git:secret@github.com/org/repo.git",
		"git:org/repo.git",
		"ssh://git:secret@github.com/org/repo.git",
		"ssh://git:@github.com/org/repo.git",
		"ssh://@github.com/org/repo.git",
		"git:secret@github.com:org/repo.git",
		"git@-evil:org/repo.git",
		"git@github.com:../escape/repo.git",
		"git@github.com:/abs/repo.git",
		"file:org/repo.git",
		"https://github.com/",
		"https://github.com/org/repo.git?token=secret",
		"https://github.com/org/repo.git#frag",
		"ftp://github.com/org/repo.git",
	}

	for _, raw := range invalidCases {
		t.Run("reject_"+raw, func(t *testing.T) {
			got, err := ValidateRemoteGitURL(raw)
			if got != nil {
				t.Fatalf("expected nil result for %q, got %+v", raw, got)
			}
			assertCodedReason(t, err, contracts.ErrInvalidArgument, contracts.ReasonProjectTempCloneInvalidURL)
		})
	}
}

func TestCloneRemoteRepoShallowFullBranchAndCommitSHA(t *testing.T) {
	fix := startTestGitHTTPServer(t, nil)
	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })
	ctx := context.Background()

	// 1. 默认浅克隆（Depth=0 -> 1），校验 InsecureTransport=true、进度回调与基准引用。
	var (
		progressMu sync.Mutex
		stages     []string
	)
	shallowDir := filepath.Join(t.TempDir(), "shallow")
	shallowRes, err := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.sampleRepoURL,
		TargetDir: shallowDir,
		OnProgress: func(stage string, percent uint32, detail string) {
			progressMu.Lock()
			stages = append(stages, stage)
			progressMu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("shallow CloneRemoteRepo failed: %v", err)
	}
	if !shallowRes.InsecureTransport || shallowRes.CloneDepth != 1 || shallowRes.HeadCommitSHA != fix.c3SHA || shallowRes.ActiveBranch != "main" {
		t.Fatalf("unexpected shallow result: %+v", shallowRes)
	}
	if shallowRes.GitCommonDir == "" {
		t.Fatalf("expected non-empty GitCommonDir")
	}
	if count := strings.TrimSpace(runCloneTestGit(t, shallowDir, "rev-list", "--count", "HEAD")); count != "1" {
		t.Fatalf("expected shallow depth 1 commit count, got %s", count)
	}
	if baseRef := strings.TrimSpace(runCloneTestGit(t, shallowDir, "rev-parse", tempCloneBaseRefName)); baseRef != fix.c3SHA {
		t.Fatalf("verdor-clone-base = %q, want %q", baseRef, fix.c3SHA)
	}
	progressMu.Lock()
	joinedStages := strings.Join(stages, ",")
	progressMu.Unlock()
	for _, wantStage := range []string{"validating", "cloning", "verifying", "ready"} {
		if !strings.Contains(joinedStages, wantStage) {
			t.Fatalf("expected progress stage %q in %q", wantStage, joinedStages)
		}
	}

	// 2. 全克隆（FullClone=true），校验完整 3 提交历史。
	fullDir := filepath.Join(t.TempDir(), "full")
	fullRes, err := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.sampleRepoURL,
		FullClone: true,
		TargetDir: fullDir,
	})
	if err != nil {
		t.Fatalf("full CloneRemoteRepo failed: %v", err)
	}
	if fullRes.CloneDepth != 0 || fullRes.HeadCommitSHA != fix.c3SHA {
		t.Fatalf("unexpected full result: %+v", fullRes)
	}
	if count := strings.TrimSpace(runCloneTestGit(t, fullDir, "rev-list", "--count", "HEAD")); count != "3" {
		t.Fatalf("expected full clone 3 commits, got %s", count)
	}

	// 3. 指定分支克隆（feat/demo）。
	branchDir := filepath.Join(t.TempDir(), "branch")
	branchRes, err := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.sampleRepoURL,
		CloneRef:  "feat/demo",
		TargetDir: branchDir,
	})
	if err != nil {
		t.Fatalf("branch CloneRemoteRepo failed: %v", err)
	}
	if branchRes.ActiveBranch != "feat/demo" || branchRes.HeadCommitSHA != fix.featSHA {
		t.Fatalf("unexpected branch result: %+v", branchRes)
	}

	// 4. 指定 40 位 Commit SHA（c2）克隆，校验 detached HEAD、verdor-clone-base 与初始干净脏检。
	shaDir := filepath.Join(t.TempDir(), "sha")
	shaRes, err := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.sampleRepoURL,
		CloneRef:  fix.c2SHA,
		TargetDir: shaDir,
	})
	if err != nil {
		t.Fatalf("SHA CloneRemoteRepo failed: %v", err)
	}
	if shaRes.ActiveBranch != "" || shaRes.HeadCommitSHA != fix.c2SHA {
		t.Fatalf("unexpected SHA result: %+v", shaRes)
	}
	if baseRef := strings.TrimSpace(runCloneTestGit(t, shaDir, "rev-parse", tempCloneBaseRefName)); baseRef != fix.c2SHA {
		t.Fatalf("verdor-clone-base for SHA clone = %q, want %q", baseRef, fix.c2SHA)
	}
	inspectRes, err := mgr.InspectTempClone(ctx, shaDir)
	if err != nil {
		t.Fatalf("InspectTempClone on SHA clone: %v", err)
	}
	if inspectRes.HasUnsavedChanges || inspectRes.InspectFailed || inspectRes.UnpushedCommitCount != 0 {
		t.Fatalf("expected fresh SHA clone to be clean, got %+v", inspectRes)
	}
}

func TestCloneRemoteRepoEscapingSymlinkBlockedAndSafeSymlinkAllowed(t *testing.T) {
	fix := startTestGitHTTPServer(t, nil)
	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })
	ctx := context.Background()

	// 1. 相对路径逃逸（mode 120000 -> ../../etc/passwd）必须拦截并删除目标目录。
	escDir := filepath.Join(t.TempDir(), "escaped-rel")
	_, err := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.escapingRepoURL,
		TargetDir: escDir,
	})
	assertCodedReason(t, err, contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneFailed)
	if _, statErr := os.Lstat(escDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected escaping clone dir %s to be deleted, statErr=%v", escDir, statErr)
	}

	// 2. 绝对路径软链（mode 120000 -> /etc/passwd）必须拦截并删除目标目录。
	absDir := filepath.Join(t.TempDir(), "escaped-abs")
	_, err = mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.absSymlinkRepoURL,
		TargetDir: absDir,
	})
	assertCodedReason(t, err, contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneFailed)
	if _, statErr := os.Lstat(absDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected absolute symlink clone dir %s to be deleted, statErr=%v", absDir, statErr)
	}

	// 3. 仓内合法相对软链（sub/ok-link -> ../README.md）应正常放行。
	safeDir := filepath.Join(t.TempDir(), "safe-link")
	if _, err := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.safeSymlinkURL,
		TargetDir: safeDir,
	}); err != nil {
		t.Fatalf("expected safe internal symlink repo to succeed, got %v", err)
	}
}

func TestCloneRemoteRepoChainedAndDanglingEscapingSymlinksBlocked(t *testing.T) {
	ctx := context.Background()
	fix := startTestGitHTTPServer(t, nil)
	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })

	// 1. 链式 Git Index 120000 逃逸（sub/up -> .. + sub/escape -> up/../../outside）必须拦截并删除目标目录。
	chainWork := t.TempDir()
	runCloneTestGit(t, chainWork, "init", "-b", "main")
	runCloneTestGit(t, chainWork, "config", "user.email", "test@verdor.dev")
	runCloneTestGit(t, chainWork, "config", "user.name", "Verdor Test")
	writeFixture(t, chainWork, "README.md", []byte("chained\n"))
	runCloneTestGit(t, chainWork, "add", "README.md")
	addGitSymlinkIndexEntry(t, chainWork, "sub/up", "..")
	addGitSymlinkIndexEntry(t, chainWork, "sub/escape", "up/../../outside")
	runCloneTestGit(t, chainWork, "commit", "-m", "add chained escaping symlinks")
	publishBareRepo(t, chainWork, filepath.Join(fix.bareRoot, "chained-escape.git"))

	chainDir := filepath.Join(t.TempDir(), "chained-escape")
	_, chainErr := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.serverURL + "/chained-escape.git",
		TargetDir: chainDir,
	})
	assertCodedReason(t, chainErr, contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneFailed)
	if _, statErr := os.Lstat(chainDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected chained escaping clone dir %s to be deleted, statErr=%v", chainDir, statErr)
	}

	// 2. 循环 Git Index 120000 软链（a -> b, b -> a）触发跳数上限必须拒绝。
	if isGitSymlinkChainWithinRoot("a", map[string]string{"a": "b", "b": "a"}, maxGitSymlinkHops) {
		t.Fatalf("expected cyclic symlink chain to be rejected")
	}
	if isGitSymlinkChainWithinRoot("sub/escape", map[string]string{"sub/up": "..", "sub/escape": "up/../../outside"}, maxGitSymlinkHops) {
		t.Fatalf("expected chained parent traversal to be rejected")
	}

	// 3. 磁盘悬空越界软链（EvalSymlinks 返回 ENOENT，经链式展开落于克隆根外尚不存在路径）必须 Fail-Closed 拦截；
	//    同时验证仓内悬空软链（指向克隆根内缺失文件）正常放行。
	diskRepo := initTempGitRepo(t)
	subDir := filepath.Join(diskRepo, "sub")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(subDir, "up")); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	if err := os.Symlink("../missing-inside.txt", filepath.Join(subDir, "dangling-inside")); err != nil {
		t.Fatal(err)
	}
	if err := verifyNoEscapingSymlinksInClone(ctx, diskRepo); err != nil {
		t.Fatalf("expected internal dangling symlink to be allowed, got %v", err)
	}

	if err := os.Symlink("up/../../nonexistent-outside-secret", filepath.Join(subDir, "dangling-escape")); err != nil {
		t.Fatal(err)
	}
	danglingErr := verifyNoEscapingSymlinksInClone(ctx, diskRepo)
	assertCodedReason(t, danglingErr, contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneFailed)
}

func TestCloneRemoteRepoCancelCleansUpTargetDir(t *testing.T) {
	reqArrived := make(chan struct{})
	var once sync.Once
	releaseServer := make(chan struct{})
	t.Cleanup(func() { close(releaseServer) })

	fix := startTestGitHTTPServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		once.Do(func() { close(reqArrived) })
		select {
		case <-r.Context().Done():
			return true
		case <-releaseServer:
			return false
		}
	})

	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })

	cloneCtx, cancel := context.WithCancel(context.Background())
	targetDir := filepath.Join(t.TempDir(), ".clone-tmp-cancel")

	errCh := make(chan error, 1)
	go func() {
		_, err := mgr.CloneRemoteRepo(cloneCtx, contracts.CloneRemoteRepoInput{
			RemoteURL: fix.sampleRepoURL,
			TargetDir: targetDir,
		})
		errCh <- err
	}()

	select {
	case <-reqArrived:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for git clone HTTP request")
	}
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("CloneRemoteRepo did not terminate promptly after cancel")
	}

	if _, statErr := os.Lstat(targetDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected canceled target dir %s to be cleaned up, statErr=%v", targetDir, statErr)
	}
}

func TestCloneRemoteRepoDiskSpaceLowAndConcurrencyLimit(t *testing.T) {
	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })

	// 1. 磁盘可用空间低于 1 GiB 时直接返回 ReasonProjectTempCloneDiskLow。
	tempCloneDiskFreeMu.Lock()
	origDiskFn := tempCloneDiskFreeFn
	tempCloneDiskFreeFn = func(string) (uint64, error) {
		return 512 << 20, nil
	}
	tempCloneDiskFreeMu.Unlock()
	t.Cleanup(func() {
		tempCloneDiskFreeMu.Lock()
		tempCloneDiskFreeFn = origDiskFn
		tempCloneDiskFreeMu.Unlock()
	})

	lowDir := filepath.Join(t.TempDir(), "low-disk")
	_, err := mgr.CloneRemoteRepo(context.Background(), contracts.CloneRemoteRepoInput{
		RemoteURL: "https://github.com/VerdorAI/VerdorDaemon.git",
		TargetDir: lowDir,
	})
	assertCodedReason(t, err, contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneDiskLow)
	if _, statErr := os.Lstat(lowDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no target dir created on low disk error")
	}

	// 恢复磁盘钩子后校验并发信号量上限 2 与超时返回 ReasonProjectTempCloneBusy。
	tempCloneDiskFreeMu.Lock()
	tempCloneDiskFreeFn = origDiskFn
	tempCloneDiskFreeMu.Unlock()

	var (
		inFlight   atomic.Int32
		maxSeen    atomic.Int32
		twoEntered = make(chan struct{})
		twoOnce    sync.Once
		unblock    = make(chan struct{})
	)
	fix := startTestGitHTTPServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		if strings.Contains(r.URL.Path, "info/refs") {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxSeen.Load()
				if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur >= 2 {
				twoOnce.Do(func() { close(twoEntered) })
			}
			select {
			case <-unblock:
			case <-r.Context().Done():
				return true
			}
		}
		return false
	})

	var wg sync.WaitGroup
	cloneErrs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		dir := filepath.Join(t.TempDir(), "slot")
		wg.Add(1)
		go func(dst string) {
			defer wg.Done()
			_, cErr := mgr.CloneRemoteRepo(context.Background(), contracts.CloneRemoteRepoInput{
				RemoteURL: fix.sampleRepoURL,
				TargetDir: dst,
			})
			cloneErrs <- cErr
		}(dir)
	}

	select {
	case <-twoEntered:
	case <-time.After(5 * time.Second):
		close(unblock)
		t.Fatalf("timed out waiting for 2 concurrent clones to enter")
	}

	// 槽位全满时第 3 个带短超时的克隆必须返回 ReasonProjectTempCloneBusy。
	busyCtx, busyCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer busyCancel()
	_, busyErr := mgr.CloneRemoteRepo(busyCtx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.sampleRepoURL,
		TargetDir: filepath.Join(t.TempDir(), "busy-third"),
	})
	assertCodedReason(t, busyErr, contracts.ErrPreconditionFailed, contracts.ReasonProjectTempCloneBusy)

	close(unblock)
	wg.Wait()
	close(cloneErrs)
	for cErr := range cloneErrs {
		if cErr != nil {
			t.Fatalf("concurrent clone failed: %v", cErr)
		}
	}
	if got := maxSeen.Load(); got > 2 {
		t.Fatalf("max concurrent clones = %d, want <= 2", got)
	}
}

func TestTempCloneProxyEnvUsesScopeTerminal(t *testing.T) {
	wsClearAmbientProxyEnv(t)
	t.Setenv("GIT_SSH_COMMAND", "ssh -i /custom/id_temp_clone")

	proxyMgr := newWSManualProxyMgr(t, 7899, true, nil)
	env := buildTempCloneGitEnv(proxyMgr)
	if got, _ := wsEnvLookup(env, "HTTPS_PROXY"); got != "http://127.0.0.1:7899" {
		t.Fatalf("HTTPS_PROXY = %q, want http://127.0.0.1:7899", got)
	}
	if got, _ := wsEnvLookup(env, "GIT_TERMINAL_PROMPT"); got != "0" {
		t.Fatalf("GIT_TERMINAL_PROMPT = %q, want 0", got)
	}
	if got, _ := wsEnvLookup(env, "LC_ALL"); got != "C" {
		t.Fatalf("LC_ALL = %q, want C", got)
	}
	if got, _ := wsEnvLookup(env, "GIT_LFS_SKIP_SMUDGE"); got != "1" {
		t.Fatalf("GIT_LFS_SKIP_SMUDGE = %q, want 1", got)
	}
	if got, _ := wsEnvLookup(env, "GIT_SSH_COMMAND"); got != "ssh -i /custom/id_temp_clone" {
		t.Fatalf("GIT_SSH_COMMAND altered: %q", got)
	}
	_ = netproxy.ScopeTerminal
}

func TestInspectTempCloneFailClosedMatrix(t *testing.T) {
	fix := startTestGitHTTPServer(t, nil)
	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })
	ctx := context.Background()

	cloneDir := filepath.Join(t.TempDir(), "inspect-target")
	if _, err := mgr.CloneRemoteRepo(ctx, contracts.CloneRemoteRepoInput{
		RemoteURL: fix.sampleRepoURL,
		TargetDir: cloneDir,
	}); err != nil {
		t.Fatalf("CloneRemoteRepo: %v", err)
	}
	runCloneTestGit(t, cloneDir, "config", "user.email", "test@verdor.dev")
	runCloneTestGit(t, cloneDir, "config", "user.name", "Verdor Test")

	// 1. 刚克隆完成的干净仓。
	clean, err := mgr.InspectTempClone(ctx, cloneDir)
	if err != nil {
		t.Fatalf("clean inspect err: %v", err)
	}
	if clean.HasUnsavedChanges || clean.InspectFailed || clean.DirtyFileCount != 0 || clean.UnpushedCommitCount != 0 || clean.StashCount != 0 {
		t.Fatalf("expected clean inspect, got %+v", clean)
	}
	if clean.ActiveBranch != "main" || clean.HeadCommitSHA != fix.c3SHA || clean.DiskUsageBytes == 0 {
		t.Fatalf("unexpected clean metadata: %+v", clean)
	}

	// 2. 未追踪文件。
	untracked := filepath.Join(cloneDir, "untracked.txt")
	if err := os.WriteFile(untracked, []byte("new\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resUntracked, err := mgr.InspectTempClone(ctx, cloneDir)
	if err != nil || !resUntracked.HasUnsavedChanges || resUntracked.DirtyFileCount != 1 || resUntracked.InspectFailed {
		t.Fatalf("untracked inspect = (%+v, %v)", resUntracked, err)
	}
	_ = os.Remove(untracked)

	// 3. 已追踪文件未提交修改。
	readmePath := filepath.Join(cloneDir, "README.md")
	if err := os.WriteFile(readmePath, []byte("modified locally\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resModified, err := mgr.InspectTempClone(ctx, cloneDir)
	if err != nil || !resModified.HasUnsavedChanges || resModified.DirtyFileCount != 1 || resModified.InspectFailed {
		t.Fatalf("modified inspect = (%+v, %v)", resModified, err)
	}

	// 4. git stash 储藏项（工作区干净但 StashCount=1）。
	runCloneTestGit(t, cloneDir, "stash", "push", "-m", "wip")
	resStash, err := mgr.InspectTempClone(ctx, cloneDir)
	if err != nil || !resStash.HasUnsavedChanges || resStash.DirtyFileCount != 0 || resStash.UnpushedCommitCount != 0 || resStash.StashCount != 1 || resStash.InspectFailed {
		t.Fatalf("stash inspect = (%+v, %v)", resStash, err)
	}
	runCloneTestGit(t, cloneDir, "stash", "drop")

	// 5. 新本地分支未推送提交。
	runCloneTestGit(t, cloneDir, "checkout", "-b", "local-only")
	if err := os.WriteFile(filepath.Join(cloneDir, "branch.txt"), []byte("b\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCloneTestGit(t, cloneDir, "add", "branch.txt")
	runCloneTestGit(t, cloneDir, "commit", "-m", "local branch commit")
	resBranch, err := mgr.InspectTempClone(ctx, cloneDir)
	if err != nil || !resBranch.HasUnsavedChanges || resBranch.UnpushedCommitCount != 1 || resBranch.ActiveBranch != "local-only" || resBranch.InspectFailed {
		t.Fatalf("local branch inspect = (%+v, %v)", resBranch, err)
	}
	runCloneTestGit(t, cloneDir, "checkout", "main")
	runCloneTestGit(t, cloneDir, "branch", "-D", "local-only")

	// 6. detached HEAD 本地未推送提交。
	runCloneTestGit(t, cloneDir, "checkout", "--detach", "HEAD")
	if err := os.WriteFile(filepath.Join(cloneDir, "detached.txt"), []byte("d\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCloneTestGit(t, cloneDir, "add", "detached.txt")
	runCloneTestGit(t, cloneDir, "commit", "-m", "detached local commit")
	resDetached, err := mgr.InspectTempClone(ctx, cloneDir)
	if err != nil || !resDetached.HasUnsavedChanges || resDetached.UnpushedCommitCount != 1 || resDetached.ActiveBranch != "" || resDetached.InspectFailed {
		t.Fatalf("detached HEAD inspect = (%+v, %v)", resDetached, err)
	}

	// 7. 损坏 .git/HEAD 触发 Fail-Closed。
	if err := os.WriteFile(filepath.Join(cloneDir, ".git", "HEAD"), []byte("not-a-valid-head\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resCorrupt, err := mgr.InspectTempClone(ctx, cloneDir)
	if err != nil || resCorrupt == nil || !resCorrupt.InspectFailed || !resCorrupt.HasUnsavedChanges {
		t.Fatalf("corrupted .git inspect must Fail-Closed, got (%+v, %v)", resCorrupt, err)
	}

	// 8. 不存在的目录触发 Fail-Closed 且不返回 nil。
	resMissing, err := mgr.InspectTempClone(ctx, filepath.Join(t.TempDir(), "does-not-exist"))
	if err != nil || resMissing == nil || !resMissing.InspectFailed || !resMissing.HasUnsavedChanges {
		t.Fatalf("missing dir inspect must Fail-Closed, got (%+v, %v)", resMissing, err)
	}
}

func TestForceUnwatchRootClosesMatchedAndPreservesOthers(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager()
	t.Cleanup(func() { _ = mgr.Close() })

	wsA := initTempGitRepo(t)
	wsB := initTempGitRepo(t)

	notices := make(chan *corev1.WorkspaceFsChangedNotice, 16)
	mgr.SetNoticePublisher(func(n *corev1.WorkspaceFsChangedNotice) { notices <- n })

	respA, err := mgr.WatchWorkspaceDirs(ctx, wsA, []string{"."}, true)
	if err != nil {
		t.Fatalf("watch wsA: %v", err)
	}
	respB, err := mgr.WatchWorkspaceDirs(ctx, wsB, []string{"."}, true)
	if err != nil {
		t.Fatalf("watch wsB: %v", err)
	}
	canonA := respA.GetWorkspaceRoot()
	canonB := respB.GetWorkspaceRoot()

	if err := mgr.ForceUnwatchRoot(wsA); err != nil {
		t.Fatalf("ForceUnwatchRoot(wsA): %v", err)
	}
	// 二次调用必须幂等返回 nil。
	if err := mgr.ForceUnwatchRoot(wsA); err != nil {
		t.Fatalf("second ForceUnwatchRoot(wsA): %v", err)
	}

	mgr.watches.mu.Lock()
	_, hasA := mgr.watches.roots[canonA]
	_, hasB := mgr.watches.roots[canonB]
	mgr.watches.mu.Unlock()
	if hasA {
		t.Fatalf("expected wsA %s to be removed from watches.roots", canonA)
	}
	if !hasB {
		t.Fatalf("expected unrelated wsB %s to remain watched", canonB)
	}

	// 验证 wsB 监听仍然活跃且可正常投递变更通知。
	writeFixture(t, wsB, "still_watched.txt", []byte("alive\n"))
	notice := nextWorkspaceNotice(t, notices)
	if notice.GetWorkspaceRoot() != canonB {
		t.Fatalf("expected notice from wsB %s, got %s", canonB, notice.GetWorkspaceRoot())
	}

	// 验证对父目录调用 ForceUnwatchRoot 会同步摘除其子树中的活跃监听。
	parentDir := t.TempDir()
	nestedDir := filepath.Join(parentDir, "nested-clone")
	if err := os.MkdirAll(nestedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	respNested, err := mgr.WatchWorkspaceDirs(ctx, nestedDir, []string{"."}, false)
	if err != nil {
		t.Fatalf("watch nestedDir: %v", err)
	}
	if err := mgr.ForceUnwatchRoot(parentDir); err != nil {
		t.Fatalf("ForceUnwatchRoot(parentDir): %v", err)
	}
	mgr.watches.mu.Lock()
	_, hasNested := mgr.watches.roots[respNested.GetWorkspaceRoot()]
	mgr.watches.mu.Unlock()
	if hasNested {
		t.Fatalf("expected nested watch under parentDir to be unwatched")
	}
}
