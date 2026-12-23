package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type readOnlyAuditWorkspace struct {
	contracts.WorkspaceManager
	writeCalls atomic.Int32
}

func (w *readOnlyAuditWorkspace) StageWorkspaceFiles(ctx context.Context, root string, paths []string, unstage bool) (*corev1.GetGitStatusResponse, error) {
	w.writeCalls.Add(1)
	return w.WorkspaceManager.StageWorkspaceFiles(ctx, root, paths, unstage)
}
func (w *readOnlyAuditWorkspace) DiscardWorkspaceFiles(ctx context.Context, root string, paths []string) (*corev1.GetGitStatusResponse, error) {
	w.writeCalls.Add(1)
	return w.WorkspaceManager.DiscardWorkspaceFiles(ctx, root, paths)
}
func (w *readOnlyAuditWorkspace) CommitWorkspaceChanges(ctx context.Context, root, msg string, amend bool) (string, *corev1.GetGitStatusResponse, error) {
	w.writeCalls.Add(1)
	return w.WorkspaceManager.CommitWorkspaceChanges(ctx, root, msg, amend)
}
func (w *readOnlyAuditWorkspace) CreateWorktree(ctx context.Context, root, branch, baseRef, targetPath string) (*corev1.WorktreeInfo, error) {
	w.writeCalls.Add(1)
	return w.WorkspaceManager.CreateWorktree(ctx, root, branch, baseRef, targetPath)
}
func (w *readOnlyAuditWorkspace) RemoveWorktree(ctx context.Context, root, worktreePath string, force bool) error {
	w.writeCalls.Add(1)
	return w.WorkspaceManager.RemoveWorktree(ctx, root, worktreePath, force)
}

type stubCommitProjectManager struct {
	contracts.ProjectManager
	details *contracts.ProjectDetails
}

func (m *stubCommitProjectManager) SetActiveWriteChecker(contracts.ActiveWriteChecker) {}
func (m *stubCommitProjectManager) GetProject(_ context.Context, projectID string) (*contracts.ProjectDetails, error) {
	if m.details != nil && m.details.Project != nil && m.details.Project.ProjectID == projectID {
		return m.details, nil
	}
	return nil, contracts.ErrNotFound
}

func runCommitTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_AUTHOR_NAME=Verdor Test",
		"GIT_AUTHOR_EMAIL=test@verdor.dev",
		"GIT_COMMITTER_NAME=Verdor Test",
		"GIT_COMMITTER_EMAIL=test@verdor.dev",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func initCommitTestRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runCommitTestGit(t, dir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "app.go"), []byte("package app\n\nfunc Hello() string { return \"v1\" }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCommitTestGit(t, dir, "add", "app.go")
	runCommitTestGit(t, dir, "commit", "-m", "chore: init")
	return dir
}

type commitLLMRecorder struct {
	mu          sync.Mutex
	calls       int
	lastPayload struct {
		Branch       string   `json:"branch"`
		Repo         string   `json:"repo"`
		Locale       string   `json:"locale"`
		ChangedPaths []string `json:"changed_paths"`
		DiffExcerpt  string   `json:"diff_excerpt"`
	}
}

func newCommitAssistTestRunner(t *testing.T, enabled bool) (*platformai.Runner, *config.Manager, *commitLLMRecorder) {
	t.Helper()
	ctx := t.Context()
	rec := &commitLLMRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Model    string `json:"model"`
			Stream   bool   `json:"stream"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if !body.Stream {
			http.Error(w, `{"error":{"message":"stream=true required"}}`, http.StatusBadRequest)
			return
		}
		rec.mu.Lock()
		rec.calls++
		for _, m := range body.Messages {
			if m.Role == "user" {
				_ = json.Unmarshal([]byte(m.Content), &rec.lastPayload)
			}
		}
		rec.mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		chunk, _ := json.Marshal(map[string]any{
			"id":    "chatcmpl-commit-assist",
			"model": body.Model,
			"choices": []map[string]any{{
				"index":         0,
				"delta":         map[string]any{"role": "assistant", "content": `{"subject":"feat(app): update hello greeting","body":"- return v2 greeting string"}`},
				"finish_reason": "stop",
			}},
			"usage": map[string]any{"prompt_tokens": 32, "completion_tokens": 18},
		})
		_, _ = w.Write([]byte("data: "))
		_, _ = w.Write(chunk)
		_, _ = w.Write([]byte("\n\ndata: [DONE]\n\n"))
	}))
	t.Cleanup(srv.Close)

	cfgMgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if err := cfgMgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{Type: "api_key", Key: "sk-commit-test-secret-key-999"}); err != nil {
		t.Fatal(err)
	}
	if _, err := cfgMgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		BaseURL: srv.URL,
		API:     config.APIOpenAICompletions,
		Models:  []contracts.ModelEntryConfig{{ID: "deepseek-flash", Name: "DeepSeek Flash"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cfgMgr.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:    enabled,
			ProviderID: "openai",
			ModelID:    "deepseek-flash",
			Features:   map[string]bool{string(platformai.FeatureCommitAssist): enabled},
		},
	}); err != nil {
		t.Fatal(err)
	}
	return platformai.NewRunner(cfgMgr), cfgMgr, rec
}

func TestSuggestCommitMessageBuiltinPriorityFilteringAndZeroGitWrites(t *testing.T) {
	ctx := t.Context()
	repoDir := initCommitTestRepo(t)

	// 暂存常规代码、敏感文件、锁文件与二进制文件，同时保留一个未暂存文件。
	mustWrite := func(rel string, data []byte) {
		p := filepath.Join(repoDir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite("app.go", []byte("package app\n\nfunc Hello() string { return \"v2\" }\n"))
	mustWrite(".env", []byte("OPENAI_API_KEY=sk-never-leak-this-secret-123456\n"))
	mustWrite(filepath.Join("config", "secret.yaml"), []byte("secret: hidden-secret-value\n"))
	mustWrite("go.sum", []byte("example.com/mod v1.0.0 h1:abc=\n"))
	mustWrite("asset.bin", []byte{0x00, 0x01, 0x02, 0xff, 0xfe, 0x00})
	mustWrite("unstaged.go", []byte("package app\n// unstaged\n"))
	runCommitTestGit(t, repoDir, "add", "app.go", ".env", "config/secret.yaml", "go.sum", "asset.bin")

	headBefore := runCommitTestGit(t, repoDir, "rev-parse", "HEAD")
	statusBefore := runCommitTestGit(t, repoDir, "status", "--porcelain=v2")

	runner, _, rec := newCommitAssistTestRunner(t, true)
	auditWS := &readOnlyAuditWorkspace{WorkspaceManager: workspace.NewManager()}
	var pluginCalls atomic.Int32
	srv := NewWorkspaceServer(auditWS, nil).
		WithCommitAssist(runner).
		WithPluginCommitSuggester(func(_ context.Context, _ *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
			pluginCalls.Add(1)
			return &corev1.SuggestPluginCommitMessageResponse{Ok: true, PluginId: "plug", Subject: "from plugin"}, nil
		})

	resp, err := srv.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{
		WorkspaceRoot: repoDir,
		Locale:        "zh-CN",
	})
	if err != nil {
		t.Fatalf("SuggestCommitMessage error: %v", err)
	}
	if !resp.GetOk() || resp.GetSource() != "builtin" || resp.GetProviderLabel() != "openai / deepseek-flash" ||
		resp.GetSubject() != "feat(app): update hello greeting" || resp.GetBody() != "- return v2 greeting string" {
		t.Fatalf("unexpected resp: %+v", resp)
	}
	if pluginCalls.Load() != 0 {
		t.Fatalf("expected builtin priority without calling plugin, got %d plugin calls", pluginCalls.Load())
	}

	// 验证敏感路径、锁文件、二进制与未暂存文件绝未进入模型输入。
	rec.mu.Lock()
	paths := append([]string(nil), rec.lastPayload.ChangedPaths...)
	diffExcerpt := rec.lastPayload.DiffExcerpt
	rec.mu.Unlock()
	if len(paths) != 1 || paths[0] != "app.go" {
		t.Fatalf("expected only [app.go], got %v", paths)
	}
	for _, forbidden := range []string{".env", "sk-never-leak", "secret.yaml", "hidden-secret", "go.sum", "asset.bin", "unstaged"} {
		if strings.Contains(diffExcerpt, forbidden) {
			t.Fatalf("forbidden content %q leaked into diff excerpt:\n%s", forbidden, diffExcerpt)
		}
	}

	// 断言严格零 Git 写操作。
	if auditWS.writeCalls.Load() != 0 {
		t.Fatalf("expected 0 git write calls, got %d", auditWS.writeCalls.Load())
	}
	if headAfter := runCommitTestGit(t, repoDir, "rev-parse", "HEAD"); headAfter != headBefore {
		t.Fatalf("HEAD mutated: %s -> %s", headBefore, headAfter)
	}
	if statusAfter := runCommitTestGit(t, repoDir, "status", "--porcelain=v2"); statusAfter != statusBefore {
		t.Fatalf("git status mutated:\nbefore:\n%s\nafter:\n%s", statusBefore, statusAfter)
	}
}

func TestSuggestCommitMessageUnstagedAndSensitiveOnly(t *testing.T) {
	ctx := i18n.WithLocale(t.Context(), i18n.LocaleZhCN)
	repoDir := initCommitTestRepo(t)
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n\nfunc Hello() string { return \"unstaged\" }\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	runner, _, rec := newCommitAssistTestRunner(t, true)
	var pluginCalls atomic.Int32
	srv := NewWorkspaceServer(workspace.NewManager(), nil).
		WithCommitAssist(runner).
		WithPluginCommitSuggester(func(_ context.Context, _ *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
			pluginCalls.Add(1)
			return &corev1.SuggestPluginCommitMessageResponse{Ok: true, PluginId: "plug", Subject: "s"}, nil
		})

	// 1. 仅有未暂存变更时直接提示先暂存，不调用模型或插件。
	resp, err := srv.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetOk() || resp.GetErrorMessage() != "请先暂存变更后再生成提交说明" {
		t.Fatalf("expected unstaged prompt, got %+v", resp)
	}
	if rec.calls != 0 || pluginCalls.Load() != 0 {
		t.Fatalf("expected zero model/plugin calls, got llm=%d plugin=%d", rec.calls, pluginCalls.Load())
	}

	// 2. 仅暂存 .env 时不发送给模型，返回安全提示。
	if err := os.WriteFile(filepath.Join(repoDir, ".env.local"), []byte("TOKEN=sk-secret1234567890abcd\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCommitTestGit(t, repoDir, "add", ".env.local")
	resp, err = srv.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resp.GetOk() || rec.calls != 0 || pluginCalls.Load() != 0 {
		t.Fatalf("expected sensitive-only staged change to be blocked: resp=%+v llm=%d plugin=%d", resp, rec.calls, pluginCalls.Load())
	}
}

func TestSuggestCommitMessageFallbackAndRouting(t *testing.T) {
	ctx := i18n.WithLocale(t.Context(), i18n.LocaleZhCN)
	repoDir := initCommitTestRepo(t)
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n\nfunc Hello() string { return \"v3\" }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runCommitTestGit(t, repoDir, "add", "app.go")

	// 1. 内置关闭 + 插件可用：auto 自动回退插件。
	disabledRunner, _, _ := newCommitAssistTestRunner(t, false)
	var pluginReq *corev1.SuggestPluginCommitMessageRequest
	srv := NewWorkspaceServer(workspace.NewManager(), nil).
		WithCommitAssist(disabledRunner).
		WithPluginCommitSuggester(func(_ context.Context, req *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
			pluginReq = req
			return &corev1.SuggestPluginCommitMessageResponse{Ok: true, PluginId: "official-commit-plugin", Subject: "feat: plugin generated subject", Body: "generated by plugin"}, nil
		})
	resp, err := srv.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir, PreferSource: "auto"})
	if err != nil || !resp.GetOk() || resp.GetSource() != "plugin" || resp.GetProviderLabel() != "official-commit-plugin" || resp.GetSubject() != "feat: plugin generated subject" || pluginReq == nil {
		t.Fatalf("unexpected plugin fallback: resp=%+v err=%v", resp, err)
	}

	// 2. prefer == "builtin" 时绝不回落插件。
	resp, err = srv.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir, PreferSource: "builtin"})
	if err != nil || resp.GetOk() || resp.GetErrorMessage() != "请先在设置中开启「提交信息建议」并选择高阶能力模型" {
		t.Fatalf("expected builtin disabled guidance: resp=%+v err=%v", resp, err)
	}

	// 3. 内置关闭且插件返回 NotFound（模拟未安装提交插件）时返回统一引导文案。
	srvNoPlugin := NewWorkspaceServer(workspace.NewManager(), nil).
		WithCommitAssist(disabledRunner).
		WithPluginCommitSuggester(func(_ context.Context, _ *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
			return nil, status.Error(codes.NotFound, "no enabled git.commit_message@v1 plugin available")
		})
	resp, err = srvNoPlugin.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir})
	if err != nil || resp.GetOk() || resp.GetErrorMessage() != "请先在设置中开启「提交信息建议」并选择高阶能力模型" {
		t.Fatalf("expected unified guidance: resp=%+v err=%v", resp, err)
	}

	// 4. 内置开启但显式 prefer == "plugin" 时直走插件，并通过 project_id + mount_id 定位仓库。
	enabledRunner, _, rec := newCommitAssistTestRunner(t, true)
	pool := NewDaemonCorePool(CorePoolConfig{Workspace: workspace.NewManager()}, WithProjectManager(&stubCommitProjectManager{
		details: &contracts.ProjectDetails{
			Project: &contracts.ProjectRecord{ProjectID: "proj-1"},
			Mounts: []*contracts.ProjectMountRecord{
				{MountID: "mnt-1", MountAlias: "backend", ActiveTargetPath: repoDir, Status: contracts.MountStatusActive},
			},
		},
	}))
	srvProj := NewWorkspaceServer(workspace.NewManager(), pool).
		WithCommitAssist(enabledRunner).
		WithPluginCommitSuggester(func(_ context.Context, req *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
			return &corev1.SuggestPluginCommitMessageResponse{
				Ok:       true,
				PluginId: "explicit-plugin",
				Subject:  "chore: explicit plugin",
			}, nil
		})
	resp, err = srvProj.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{
		ProjectId:    "proj-1",
		MountId:      "mnt-1",
		PreferSource: "plugin",
	})
	if err != nil || !resp.GetOk() || resp.GetSource() != "plugin" || resp.GetProviderLabel() != "explicit-plugin" || rec.calls != 0 {
		t.Fatalf("prefer plugin via project mount failed: resp=%+v llmCalls=%d err=%v", resp, rec.calls, err)
	}
	resp, err = srvProj.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{
		ProjectId: "proj-1",
		MountId:   "mnt-1",
	})
	if err != nil || !resp.GetOk() || resp.GetSource() != "builtin" || rec.lastPayload.Repo != "backend" {
		t.Fatalf("builtin via project mount failed: resp=%+v repo=%q err=%v", resp, rec.lastPayload.Repo, err)
	}
}

func TestSuggestCommitMessageDiffTruncatedTo12KiBValidUTF8(t *testing.T) {
	ctx := t.Context()
	repoDir := initCommitTestRepo(t)
	// 构造超出 12 KiB 的多字节中文已暂存差异，验证截断上限与 UTF-8 完整性。
	largeContent := "package app\n// " + strings.Repeat("幽篁工作区变更测试", 800) + "\n"
	if err := os.WriteFile(filepath.Join(repoDir, "large_cn.go"), []byte(largeContent), 0o600); err != nil {
		t.Fatal(err)
	}
	runCommitTestGit(t, repoDir, "add", "large_cn.go")

	runner, _, rec := newCommitAssistTestRunner(t, true)
	srv := NewWorkspaceServer(workspace.NewManager(), nil).WithCommitAssist(runner)
	resp, err := srv.SuggestCommitMessage(ctx, &corev1.SuggestCommitMessageRequest{WorkspaceRoot: repoDir})
	if err != nil || !resp.GetOk() {
		t.Fatalf("SuggestCommitMessage failed: resp=%+v err=%v", resp, err)
	}
	rec.mu.Lock()
	excerpt := rec.lastPayload.DiffExcerpt
	rec.mu.Unlock()
	if len(excerpt) == 0 || len(excerpt) > maxCommitAssistDiffBytes || !utf8.ValidString(excerpt) {
		t.Fatalf("diff excerpt invalid: len=%d limit=%d validUTF8=%v", len(excerpt), maxCommitAssistDiffBytes, utf8.ValidString(excerpt))
	}
}
