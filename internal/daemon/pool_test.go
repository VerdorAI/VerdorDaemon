//go:build unix

package daemon

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/background"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDeleteSessionCascadesSessionPtyAndGuardsDirtyWorktree(t *testing.T) {
	store := newMemStore()
	ws := &mockWorkspace{dirty: true}
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "epoch-del-1")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)

	noticeBus := NewNoticeBus("epoch-del-1", 10*time.Second)
	bg := background.NewBackgroundManager(background.ManagerConfig{
		Supervisor:      sup,
		NoticePublisher: noticeBus,
		DaemonEpoch:     "epoch-del-1",
	})
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Workspace:   ws,
		Harnesses:   provider,
		Background:  bg,
		NoticeBus:   noticeBus,
		DaemonEpoch: "epoch-del-1",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	root := t.TempDir()
	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot:  root,
		WorktreeMode:   corev1.WorktreeMode_WORKTREE_MODE_AUTO,
		WorktreeBranch: "feat-del",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 创建 1 个工作区级用户交互 PTY（TASK_SCOPE_WORKSPACE）和 1 个会话级后台 PTY（TASK_SCOPE_SESSION）。
	userPty, err := bg.CreateUserTerminal(withClient(context.Background(), "cli", "c1"), &corev1.CreateUserTerminalRequest{
		WorkspaceRoot: root,
		Shell:         "/bin/sh",
	})
	if err != nil {
		t.Fatalf("CreateUserTerminal: %v", err)
	}
	_, sessPGID, err := bg.StartSessionPty(context.Background(), background.StartSessionPtySpec{
		SessionID:     sid,
		WorkspaceRoot: root,
		Command:       "/bin/sh",
		Args:          []string{"-c", "sleep 60 & wait"},
	})
	if err != nil {
		t.Fatalf("StartSessionPty: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	// 在脏 Worktree 上启用 cleanup_worktree=true 但未强制执行时，必须返回 FailedPrecondition。
	_, err = pool.DeleteSession(context.Background(), &corev1.DeleteSessionRequest{
		SessionId:          sid,
		CleanupWorktree:    true,
		ForceDirtyWorktree: false,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for dirty worktree, got %v", err)
	}

	// 传入 force_dirty_worktree=true 后执行删除并级联清理。
	delResp, err := pool.DeleteSession(context.Background(), &corev1.DeleteSessionRequest{
		SessionId:          sid,
		CleanupWorktree:    true,
		ForceDirtyWorktree: true,
	})
	if err != nil {
		t.Fatalf("DeleteSession forced: %v", err)
	}
	if !delResp.GetDeleted() || !delResp.GetWorktreeRemoved() || delResp.GetKilledTaskCount() != 1 || !ws.removed {
		t.Fatalf("unexpected DeleteSession resp=%+v removed=%v", delResp, ws.removed)
	}

	// 验证会话 PTY 进程组已彻底回收（ESRCH）。
	var killErr error
	for i := 0; i < 40; i++ {
		killErr = syscall.Kill(-sessPGID, 0)
		if errors.Is(killErr, syscall.ESRCH) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !errors.Is(killErr, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for session PTY pgid %d, got %v", sessPGID, killErr)
	}

	// 验证工作区用户交互 PTY 仍处于 RUNNING 状态。
	tasks, err := bg.ListBackgroundTasks(context.Background(), &corev1.ListBackgroundTasksRequest{
		Scope: corev1.TaskScope_TASK_SCOPE_WORKSPACE,
	})
	if err != nil {
		t.Fatalf("ListBackgroundTasks: %v", err)
	}
	alive := false
	for _, tk := range tasks.GetTasks() {
		if tk.GetTaskId() == userPty.GetTask().GetTaskId() && tk.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING {
			alive = true
		}
	}
	if !alive {
		t.Fatal("expected User Interactive PTY to survive DeleteSession")
	}
}
