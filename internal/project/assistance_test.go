package project

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
)

type testRepoJob struct {
	disabled atomic.Bool
	calls    atomic.Int32
	started  chan string
	release  chan struct{}
}

func (j *testRepoJob) Valid(ctx context.Context) bool { return !j.disabled.Load() && ctx.Err() == nil }
func (j *testRepoJob) SuggestProjectName(_ context.Context, name string, tags []string, desc string) (string, error) {
	j.calls.Add(1)
	if name != "Before" || len(tags) != 1 || tags[0] != "go" || desc != "Applications" {
		return "", errors.New("unexpected metadata")
	}
	return "Suggested", nil
}
func (j *testRepoJob) GenerateProjectDescription(ctx context.Context, _ string, _ []string, readme string) (string, error) {
	j.calls.Add(1)
	j.started <- readme
	select {
	case <-j.release:
		return "Generated", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func setupRepoJob(t *testing.T) (*testEnv, *testRepoJob, chan bool, *[]platformai.ActivityRecord, *sync.Mutex) {
	t.Helper()
	env := newTestEnv(t)
	job := &testRepoJob{started: make(chan string, 2), release: make(chan struct{})}
	prepare := func(context.Context) (repoJob, error) { return job, nil }
	done := make(chan bool, 2)
	var mu sync.Mutex
	var activities []platformai.ActivityRecord
	env.mgr.assistance = &repoAssistance{
		lifetime: t.Context(),
		rename:   prepare,
		describe: prepare,
		publish:  func(_ string, updated bool) { done <- updated },
		record: func(rec platformai.ActivityRecord) {
			mu.Lock()
			activities = append(activities, rec)
			mu.Unlock()
		},
	}
	return env, job, done, &activities, &mu
}

func TestRepoNameRequiresConfirmation(t *testing.T) {
	ctx := t.Context()
	env, job, _, _, _ := setupRepoJob(t)
	m := env.mgr
	rec, err := m.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: t.TempDir(), DisplayName: "Before", Tags: []string{"go"}, Description: "Applications"})
	if err != nil {
		t.Fatal(err)
	}
	name, rev, err := m.SuggestRepoName(ctx, rec.RepoID)
	if err != nil || name != "Suggested" || rev != 1 {
		t.Fatalf("suggestion %q @%d: %v", name, rev, err)
	}
	before, err := env.store.GetRegisteredRepo(ctx, rec.RepoID)
	if err != nil || before.DisplayName != "Before" || before.Revision != 1 {
		t.Fatalf("suggestion wrote data: %+v %v", before, err)
	}
	for _, bad := range []string{"", "../repo", "x\nmore", "```", strings.Repeat("名", 49)} {
		if _, err = m.ApplyRepoName(ctx, rec.RepoID, rev, bad); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("name %q: %v", bad, err)
		}
	}
	got, err := m.ApplyRepoName(ctx, rec.RepoID, rev, "Edited")
	if err != nil || got.DisplayName != "Edited" || got.Revision != 2 || got.Description != rec.Description || got.OriginRootPath != rec.OriginRootPath || got.Tags[0] != "go" {
		t.Fatalf("apply: %+v %v", got, err)
	}
	if _, err = m.ApplyRepoName(ctx, rec.RepoID, rev, "Again"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("stale apply: %v", err)
	}
	if _, err = m.UpdateRegisteredRepo(ctx, contracts.UpdateRegisteredRepoInput{RepoID: rec.RepoID, ExpectedRevision: rev}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("stale edit: %v", err)
	}
	job.disabled.Store(true)
	if _, err = m.ApplyRepoName(ctx, rec.RepoID, 2, "Again"); !errors.Is(err, contracts.ErrPreconditionFailed) || job.calls.Load() != 1 {
		t.Fatalf("disabled apply: %v", err)
	}
}

func TestRepoDescriptionConditionalCompletion(t *testing.T) {
	for _, scenario := range []string{"success", "edit-clear", "edit-tags", "delete-recreate", "rename", "revoke"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			env, job, done, _, _ := setupRepoJob(t)
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# Title\nA [desktop](https://example.org) client\n```go\ncode\n```\n---\n"), 0600); err != nil {
				t.Fatal(err)
			}
			rpc, cancel := context.WithCancel(ctx)
			rec, err := env.mgr.RegisterRepo(rpc, contracts.RegisterRepoInput{OriginRootPath: dir, GenerateDescription: true})
			cancel()
			if err != nil || !rec.DescriptionPending || rec.Description != "" {
				t.Fatalf("registration: %+v %v", rec, err)
			}
			select {
			case input := <-job.started:
				if input != "Title\nA desktop client" {
					t.Fatalf("input %q", input)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("not started")
			}
			patch := contracts.UpdateRegisteredRepoInput{RepoID: rec.RepoID}
			switch scenario {
			case "edit-clear":
				patch.Description = "Manual"
				if _, err = env.mgr.UpdateRegisteredRepo(ctx, patch); err != nil {
					t.Fatal(err)
				}
				patch.Description = ""
				_, err = env.mgr.UpdateRegisteredRepo(ctx, patch)
			case "edit-tags":
				patch.Tags = []string{"updated"}
				patch.UpdateTags = true
				_, err = env.mgr.UpdateRegisteredRepo(ctx, patch)
			case "delete-recreate":
				if err = env.store.DeleteRegisteredRepo(ctx, rec.RepoID); err != nil {
					t.Fatal(err)
				}
				rec, err = env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dir})
			case "rename":
				_, err = env.mgr.ApplyRepoName(ctx, rec.RepoID, 1, "Edited")
			case "revoke":
				job.disabled.Store(true)
			}
			if err != nil {
				t.Fatal(err)
			}
			close(job.release)
			select {
			case updated := <-done:
				if updated != (scenario == "success") {
					t.Fatalf("updated=%v", updated)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("missing notification")
			}
			got, err := env.store.GetRegisteredRepo(ctx, rec.RepoID)
			if err != nil || job.calls.Load() != 1 {
				t.Fatalf("calls=%d err=%v", job.calls.Load(), err)
			}
			if scenario == "success" {
				if got.Description != "Generated" || got.Revision != 2 {
					t.Fatalf("completion: %+v", got)
				}
			} else if got.Description != "" {
				t.Fatalf("late write: %+v", got)
			}
		})
	}
}

func TestRepoDescriptionOptInAndMaterialEmptyActivity(t *testing.T) {
	env, job, done, activities, mu := setupRepoJob(t)
	for _, input := range []contracts.RegisterRepoInput{{}, {GenerateDescription: true, Description: "Manual"}, {GenerateDescription: true}} {
		input.OriginRootPath = t.TempDir()
		if input.GenerateDescription && input.Description == "" {
			job.disabled.Store(true)
		}
		got, err := env.mgr.RegisterRepo(t.Context(), input)
		if err != nil || got.DescriptionPending {
			t.Fatalf("registration: %+v %v", got, err)
		}
	}
	job.disabled.Store(false)
	got, err := env.mgr.RegisterRepo(t.Context(), contracts.RegisterRepoInput{OriginRootPath: t.TempDir(), GenerateDescription: true})
	if err != nil || !got.DescriptionPending {
		t.Fatalf("registration: %+v %v", got, err)
	}
	select {
	case updated := <-done:
		if updated || job.calls.Load() != 0 {
			t.Fatal("generated without evidence")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing notification")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(*activities) != 1 || (*activities)[0].Status != "skipped" || (*activities)[0].ErrorCode != "material_empty" || (*activities)[0].Feature != platformai.FeatureProjectDescription {
		t.Fatalf("expected skipped/material_empty activity, got %+v", *activities)
	}
}

func TestRepoAssistanceSuggestDescriptionReadOnly(t *testing.T) {
	ctx := t.Context()
	env, job, _, activities, mu := setupRepoJob(t)
	close(job.release)

	// 1. 正常按需建议返回草稿与读取版本，且绝不写库。
	dirWithReadme := t.TempDir()
	if err := os.WriteFile(filepath.Join(dirWithReadme, "README.md"), []byte("# VerdorDaemon\nLocal AI orchestration daemon written in Go.\n"), 0600); err != nil {
		t.Fatal(err)
	}
	rec, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dirWithReadme, DisplayName: "VerdorDaemon"})
	if err != nil {
		t.Fatal(err)
	}
	desc, rev, err := env.mgr.SuggestRepoDescription(ctx, rec.RepoID)
	if err != nil || desc != "Generated" || rev != 1 {
		t.Fatalf("SuggestRepoDescription: desc=%q rev=%d err=%v", desc, rev, err)
	}
	stored, err := env.store.GetRegisteredRepo(ctx, rec.RepoID)
	if err != nil || stored.Description != "" || stored.Revision != 1 {
		t.Fatalf("SuggestRepoDescription must be read-only, got %+v err=%v", stored, err)
	}

	// 2. 无 README 与清单元数据时返回清晰前置错误并记录脱敏跳过台账。
	emptyDir := t.TempDir()
	emptyRec, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: emptyDir, DisplayName: "EmptyRepo"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := env.mgr.SuggestRepoDescription(ctx, emptyRec.RepoID); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for empty material, got %v", err)
	}
	mu.Lock()
	gotActs := append([]platformai.ActivityRecord(nil), (*activities)...)
	mu.Unlock()
	if len(gotActs) != 1 || gotActs[0].Status != "skipped" || gotActs[0].ErrorCode != "material_empty" || gotActs[0].Trigger != "manual" {
		t.Fatalf("unexpected activity log: %+v", gotActs)
	}

	// 3. 参数为空与能力关闭边界。
	if _, _, err := env.mgr.SuggestRepoDescription(ctx, "  "); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for empty repo_id, got %v", err)
	}
	job.disabled.Store(true)
	if _, _, err := env.mgr.SuggestRepoDescription(ctx, rec.RepoID); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when disabled, got %v", err)
	}
}

func TestRepoReadmeBoundary(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "README.md")
	for _, raw := range []string{
		"",
		"---",
		"[![CI](https://img.shields.io/badge/ci-ok-green)](https://example.org)",
		"API_KEY=sk-1234567890abcdef1234",
		"-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA1234567890\n-----END RSA PRIVATE KEY-----",
		"Useful\x00content",
		"Useful\xffcontent",
		"~~~\nexample\n~~~",
		strings.Repeat("x ", 2048) + "outside",
	} {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if got := repoReadme(dir); got != "" {
			t.Fatalf("unsafe readme for %q: got %q", raw, got)
		}
	}
	if err := os.WriteFile(path, []byte("Example software workbench for local AI workflows"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := repoReadme(dir); got == "" {
		t.Fatal("expected valid regular README to be extracted")
	}
	other := t.TempDir()
	if err := os.Symlink(path, filepath.Join(other, "README.md")); err != nil {
		t.Skip(err)
	}
	if got := repoReadme(other); got != "" {
		t.Fatal("followed README symlink")
	}
}

func TestRepoReadmeMixedSecretsAndMarkdown(t *testing.T) {
	dir := t.TempDir()
	raw := strings.Join([]string{
		"# VerdorDaemon",
		"[![CI](https://img.shields.io/badge/ci-pass-green)](https://github.com/VerdorAI/VerdorDaemon)",
		`<p align="center"><img src="banner.png" alt="logo" /></p>`,
		"---",
		"支持本地 `token` 刷新、密钥管理与 [gRPC](https://grpc.io) 会话调度。",
		"API_KEY=sk-1234567890abcdef1234567890",
		"GITHUB_TOKEN=ghp_1234567890abcdefghij1234567890",
		"AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE",
		"password: \"SuperSecretPassword998877\"",
		"-----BEGIN PRIVATE KEY-----",
		"MIIBVQIBADANBgkqhkiG9w0BAQEFAASCAT8wggE7AgEAAkEA",
		"-----END PRIVATE KEY-----",
		"```bash",
		"export OPENAI_API_KEY=sk-fencedsecret1234567890",
		"```",
		"运行 `verdor serve` 启动单二进制服务，兼容 macOS/Linux/Windows。",
	}, "\n")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	got := repoReadme(dir)
	for _, leaked := range []string{"sk-1234", "ghp_1234", "AKIAIOSFODNN7EXAMPLE", "SuperSecretPassword", "MIIBVQIBADAN", "fencedsecret", "img.shields.io", "banner.png", "https://grpc.io", "`"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("unexpected leaked/uncleaned token %q in output:\n%s", leaked, got)
		}
	}
	for _, want := range []string{"VerdorDaemon", "支持本地 token 刷新、密钥管理与 gRPC 会话调度。", "运行 verdor serve 启动单二进制服务，兼容 macOS/Linux/Windows。"} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected %q in output:\n%s", want, got)
		}
	}
}

func TestRepoReadmeManifestFallback(t *testing.T) {
	// 1. 无 README 时降级读取 package.json 的 description。
	pkgDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(pkgDir, "package.json"), []byte(`{"name":"verdor-web","description":"Desktop and Web SPA client for Verdor AI workbench"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if got := repoReadme(pkgDir); got != "Desktop and Web SPA client for Verdor AI workbench" {
		t.Fatalf("package.json fallback got %q", got)
	}

	// 2. README 清洗后不足 20 字时降级读取 Cargo.toml [package].description（忽略 [dependencies]）。
	cargoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(cargoDir, "README.md"), []byte("# Short"), 0600); err != nil {
		t.Fatal(err)
	}
	cargoToml := "[package]\nname = \"verdor-cli\"\ndescription = \"Command-line client for Verdor local daemon\"\n\n[dependencies]\ndescription = \"ignored\"\n"
	if err := os.WriteFile(filepath.Join(cargoDir, "Cargo.toml"), []byte(cargoToml), 0600); err != nil {
		t.Fatal(err)
	}
	if got := repoReadme(cargoDir); got != "Command-line client for Verdor local daemon" {
		t.Fatalf("Cargo.toml fallback got %q", got)
	}

	// 3. pyproject.toml [project].description 兜底与 512 字节 UTF-8 安全截断。
	pyDir := t.TempDir()
	longDesc := strings.Repeat("幽篁", 200) // 1200 字节 > 512 字节
	pyToml := "[build-system]\nrequires = [\"hatchling\"]\n\n[project]\nname = \"verdor-py\"\ndescription = '" + longDesc + "'\n"
	if err := os.WriteFile(filepath.Join(pyDir, "pyproject.toml"), []byte(pyToml), 0600); err != nil {
		t.Fatal(err)
	}
	gotPy := repoReadme(pyDir)
	if gotPy == "" || len(gotPy) > manifestDescLimit || !utf8.ValidString(gotPy) {
		t.Fatalf("pyproject.toml fallback invalid: len=%d validUTF8=%v", len(gotPy), utf8.ValidString(gotPy))
	}

	// 4. package.json 为符号链接或 description 含真实密钥时拒绝读取。
	symDir := t.TempDir()
	if err := os.Symlink(filepath.Join(pkgDir, "package.json"), filepath.Join(symDir, "package.json")); err == nil {
		if got := repoReadme(symDir); got != "" {
			t.Fatalf("followed package.json symlink: %q", got)
		}
	}
	secretPkgDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(secretPkgDir, "package.json"), []byte(`{"description":"API_KEY=sk-1234567890abcdef1234567890"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if got := repoReadme(secretPkgDir); got != "" {
		t.Fatalf("expected secret package.json description to be dropped, got %q", got)
	}

	// 5. README.txt 备选文件名探测。
	txtDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(txtDir, "README.txt"), []byte("Plain text documentation for an embedded firmware project."), 0600); err != nil {
		t.Fatal(err)
	}
	if got := repoReadme(txtDir); got != "Plain text documentation for an embedded firmware project." {
		t.Fatalf("README.txt fallback got %q", got)
	}
}
