package project

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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
func setupRepoJob(t *testing.T) (*testEnv, *testRepoJob, chan bool) {
	t.Helper()
	env := newTestEnv(t)
	job := &testRepoJob{started: make(chan string, 2), release: make(chan struct{})}
	prepare := func(context.Context) (repoJob, error) { return job, nil }
	done := make(chan bool, 2)
	env.mgr.assistance = &repoAssistance{lifetime: t.Context(), rename: prepare, describe: prepare, publish: func(_ string, updated bool) { done <- updated }}
	return env, job, done
}
func TestRepoNameRequiresConfirmation(t *testing.T) {
	ctx := t.Context()
	env, job, _ := setupRepoJob(t)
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
	for _, scenario := range []string{"success", "edit-clear", "relocate", "delete-recreate", "rename", "revoke"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			env, job, done := setupRepoJob(t)
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("# Title\nA [desktop](https://example.org) client\n```go\ncode\n```\n/private/data\n"), 0600); err != nil {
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
				if input != "A desktop client" {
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
			case "relocate":
				patch.OriginRootPath = t.TempDir()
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

func TestRepoDescriptionOptIn(t *testing.T) {
	env, job, done := setupRepoJob(t)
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
}

func TestRepoReadmeBoundary(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "README.md")
	for _, raw := range []string{"# Name only", "Useful content\nAPI_KEY=hidden", "Useful\x00content", "Useful\xffcontent", "~~~\nexample\n~~~", strings.Repeat("x ", 2048) + "outside"} {
		if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if got := repoReadme(dir); got != "" {
			t.Fatalf("unsafe readme: %q", got)
		}
	}
	if err := os.WriteFile(path, []byte("Example software"), 0600); err != nil {
		t.Fatal(err)
	}
	other := t.TempDir()
	if err := os.Symlink(path, filepath.Join(other, "README.md")); err != nil {
		t.Skip(err)
	}
	if got := repoReadme(other); got != "" {
		t.Fatal("followed README symlink")
	}
}
