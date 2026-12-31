//go:build unix

package background

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

func TestCreateUserTerminalEmptyWorkspaceUsesCanonicalHomeDirAndIsolatesTasks(t *testing.T) {
	realHome := t.TempDir()
	canonicalHome, err := filepath.EvalSymlinks(realHome)
	if err != nil {
		t.Fatalf("EvalSymlinks(home): %v", err)
	}
	canonicalHome = filepath.Clean(canonicalHome)

	linkHome := filepath.Join(t.TempDir(), "home-link")
	if err := os.Symlink(canonicalHome, linkHome); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	projectDir := t.TempDir()
	if resolved, err := filepath.EvalSymlinks(projectDir); err == nil {
		projectDir = filepath.Clean(resolved)
	}

	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "epoch-home-0102")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	mgr := NewBackgroundManager(ManagerConfig{
		Supervisor:        sup,
		DaemonEpoch:       "epoch-home-0102",
		HomeDir:           linkHome,
		HeartbeatInterval: 200 * time.Millisecond,
	})
	defer func() { _ = mgr.KillAll() }()

	ctx := clientCtx(context.Background(), "desktop-home-1")

	// 1. workspace_root 为空时自动落盘规范化宿主机 HomeDir，且归属 TASK_SCOPE_WORKSPACE。
	homeResp, err := mgr.CreateUserTerminal(ctx, &corev1.CreateUserTerminalRequest{
		WorkspaceRoot: "",
		Shell:         "/bin/sh",
		Cols:          80,
		Rows:          24,
		Title:         "Home Terminal",
	})
	if err != nil {
		t.Fatalf("CreateUserTerminal(home) failed: %v", err)
	}
	homeTask := homeResp.GetTask()
	if homeTask.GetScope() != corev1.TaskScope_TASK_SCOPE_WORKSPACE {
		t.Fatalf("home task scope = %v, want TASK_SCOPE_WORKSPACE", homeTask.GetScope())
	}
	if homeTask.GetWorkspaceRoot() != canonicalHome {
		t.Fatalf("home task workspace_root = %q, want %q", homeTask.GetWorkspaceRoot(), canonicalHome)
	}

	// 2. 另创建一个绑定普通项目目录的终端，校验按 workspace_root 过滤能彻底隔离 Home 终端与项目终端。
	projResp, err := mgr.CreateUserTerminal(ctx, &corev1.CreateUserTerminalRequest{
		WorkspaceRoot: projectDir,
		Shell:         "/bin/sh",
		Cols:          80,
		Rows:          24,
		Title:         "Project Terminal",
	})
	if err != nil {
		t.Fatalf("CreateUserTerminal(project) failed: %v", err)
	}
	projTask := projResp.GetTask()

	homeList, err := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
		WorkspaceRoot: canonicalHome,
	})
	if err != nil {
		t.Fatalf("ListBackgroundTasks(home) failed: %v", err)
	}
	if len(homeList.GetTasks()) != 1 || homeList.GetTasks()[0].GetTaskId() != homeTask.GetTaskId() {
		t.Fatalf("home list should contain only home task %q, got %+v", homeTask.GetTaskId(), homeList.GetTasks())
	}

	projList, err := mgr.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
		WorkspaceRoot: projectDir,
	})
	if err != nil {
		t.Fatalf("ListBackgroundTasks(project) failed: %v", err)
	}
	if len(projList.GetTasks()) != 1 || projList.GetTasks()[0].GetTaskId() != projTask.GetTaskId() {
		t.Fatalf("project list should contain only project task %q, got %+v", projTask.GetTaskId(), projList.GetTasks())
	}
}
