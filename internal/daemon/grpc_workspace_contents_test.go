package daemon

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

func TestWorkspaceDualServerGetFileDiffContentsParity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Verdor Test",
			"GIT_AUTHOR_EMAIL=test@verdor.dev",
			"GIT_COMMITTER_NAME=Verdor Test",
			"GIT_COMMITTER_EMAIL=test@verdor.dev",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}

	runGit("init", "-q")
	target := filepath.Join(dir, "main.go")
	if err := os.WriteFile(target, []byte("package main\nvar x = 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "main.go")
	runGit("commit", "-q", "-m", "init")
	if err := os.WriteFile(target, []byte("package main\nvar x = 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	mgr := workspace.NewManager()
	prodSrv := NewWorkspaceServer(mgr, nil)
	pkgHandler := workspace.NewWorkspaceServiceHandler(mgr, nil)

	req := &corev1.GetFileDiffContentsRequest{
		WorkspaceRoot: dir,
		RelativePath:  "main.go",
	}

	prodResp, err := prodSrv.GetFileDiffContents(ctx, req)
	if err != nil {
		t.Fatalf("production WorkspaceServer.GetFileDiffContents failed: %v", err)
	}
	pkgResp, err := pkgHandler.GetFileDiffContents(ctx, req)
	if err != nil {
		t.Fatalf("workspace.WorkspaceServiceHandler.GetFileDiffContents failed: %v", err)
	}

	if prodResp.GetOldContent() != pkgResp.GetOldContent() ||
		prodResp.GetNewContent() != pkgResp.GetNewContent() ||
		prodResp.GetNewSha256() != pkgResp.GetNewSha256() ||
		prodResp.GetOldContent() != "package main\nvar x = 1\n" ||
		prodResp.GetNewContent() != "package main\nvar x = 2\n" ||
		prodResp.GetNewSha256() == "" {
		t.Fatalf("dual server parity mismatch:\nprod=%+v\npkg=%+v", prodResp, pkgResp)
	}
}
