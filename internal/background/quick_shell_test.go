package background

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
	"google.golang.org/grpc/metadata"
)

func TestQuickShellCapabilitiesAndExecSpecMatrix(t *testing.T) {
	t.Parallel()

	runningCaps := ComputeTaskCapabilities(corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL, corev1.TaskStatus_TASK_STATUS_RUNNING, nil)
	if !runningCaps.GetCanWriteInput() || !runningCaps.GetCanResizeViewport() || !runningCaps.GetCanStopDirectly() || runningCaps.GetCanRequestAgentStop() {
		t.Fatalf("unexpected running quick shell caps: %+v", runningCaps)
	}
	exitedCaps := ComputeTaskCapabilities(corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL, corev1.TaskStatus_TASK_STATUS_EXITED, nil)
	if exitedCaps.GetCanWriteInput() || exitedCaps.GetCanResizeViewport() || exitedCaps.GetCanStopDirectly() || exitedCaps.GetCanRequestAgentStop() {
		t.Fatalf("unexpected exited quick shell caps: %+v", exitedCaps)
	}

	// Unix sh 严禁携带 -l。
	shExec, shArgs, shTmp, err := buildQuickShellExecSpecForOS("linux", "echo hi", "sh", t.TempDir())
	if err != nil || shExec != "/bin/sh" || shTmp != "" || len(shArgs) != 2 || shArgs[0] != "-c" {
		t.Fatalf("unexpected unix sh spec: exec=%q args=%v tmp=%q err=%v", shExec, shArgs, shTmp, err)
	}

	// Windows 超 32 KiB 临时脚本必带 -NoLogo -NoProfile -NonInteractive -ExecutionPolicy Bypass -File <tmp.ps1>。
	largeCmd := strings.Repeat("Write-Output 'ok'\n", 2500)
	winTmpDir := t.TempDir()
	winExec, winArgs, winTmp, err := buildQuickShellExecSpecForOS("windows", largeCmd, "pwsh", winTmpDir)
	if err != nil {
		t.Fatalf("windows large script spec failed: %v", err)
	}
	defer func() { _ = os.Remove(winTmp) }()
	if winTmp == "" || !strings.HasSuffix(winTmp, ".ps1") || !strings.HasPrefix(winTmp, winTmpDir) {
		t.Fatalf("expected private temp .ps1 script in %q, got %q", winTmpDir, winTmp)
	}
	joinedArgs := strings.Join(winArgs, " ")
	for _, flag := range []string{"-NoLogo", "-NoProfile", "-NonInteractive", "-ExecutionPolicy Bypass", "-File"} {
		if !strings.Contains(joinedArgs, flag) {
			t.Fatalf("windows temp ps1 missing flag %q in %q (exec=%q)", flag, joinedArgs, winExec)
		}
	}
}

func TestQuickShellRunInteractiveTranscriptAndViewportOwner(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		return
	}

	ctx := context.Background()
	workDir := t.TempDir()
	logBase := t.TempDir()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: logBase})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}
	sup, err := supervisor.NewProcessSupervisor("", "epoch_qsh")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	mgr := NewBackgroundManager(ManagerConfig{
		Supervisor:  sup,
		DaemonEpoch: "epoch_qsh",
	})
	mgr.SetRuntimeDeps(RuntimeDeps{LogStore: logStore})
	defer func() { _ = mgr.KillAll() }()

	exitCh := make(chan contracts.QuickShellExitEvent, 1)
	mgr.SetQuickShellExitHook(func(_ context.Context, ev contracts.QuickShellExitEvent) {
		exitCh <- ev
	})

	// 通过 gRPC RunQuickShell 启动带初始 viewport_owner_client_id 的单命令 PTY，并验证 Password: 交互提示零死锁。
	mdCtx := metadata.NewIncomingContext(ctx, metadata.Pairs(contracts.MetadataClientID, "client-desktop-1"))
	resp, err := mgr.RunQuickShell(mdCtx, &corev1.RunQuickShellRequest{
		SessionId:        "sess_q1",
		WorkspaceRoot:    workDir,
		WorkingDir:       workDir,
		Command:          `printf 'Password: '; IFS= read -r ans; printf '\n\033[32mGOT:%s\033[0m\n' "$ans"`,
		ShellHint:        "sh",
		Source:           corev1.QuickShellSource_QUICK_SHELL_SOURCE_CODE_BLOCK,
		SourceMessageId:  "msg_1",
		SourceBlockIndex: 2,
	})
	if err != nil {
		t.Fatalf("RunQuickShell: %v", err)
	}
	taskSummary := resp.GetTask()
	if taskSummary.GetViewportOwnerClientId() != "client-desktop-1" {
		t.Fatalf("expected viewport_owner_client_id=client-desktop-1, got %q", taskSummary.GetViewportOwnerClientId())
	}
	if taskSummary.GetCategory() != corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL {
		t.Fatalf("unexpected category: %v", taskSummary.GetCategory())
	}
	if mgr.CountLiveExternalTasks("sess_q1") != 1 {
		t.Fatalf("expected CountLiveExternalTasks=1 while running, got %d", mgr.CountLiveExternalTasks("sess_q1"))
	}

	// 等待 "Password: " 零挂起立即到达内存缓冲，随后写入交互输入。
	taskObj := mgr.getTask(taskSummary.GetTaskId())
	deadline := time.Now().Add(4 * time.Second)
	sawPrompt := false
	for time.Now().Before(deadline) {
		raw, _, _ := taskObj.ring.ReadSince(0)
		if strings.Contains(string(raw), "Password: ") {
			sawPrompt = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !sawPrompt {
		t.Fatal("Password: prompt was swallowed/deadlocked in StreamSanitizer")
	}

	if _, err := mgr.ControlBackground(mdCtx, &corev1.ControlBackgroundRequest{
		TaskId: taskSummary.GetTaskId(),
		Action: &corev1.ControlBackgroundRequest_WritePtyInput{
			WritePtyInput: &corev1.WritePtyInputAction{Data: []byte("verdor_ok\n")},
		},
	}); err != nil {
		t.Fatalf("WritePtyInput: %v", err)
	}

	select {
	case ev := <-exitCh:
		if ev.StoppedByUser || ev.Summary.GetExitCode() != 0 {
			t.Fatalf("unexpected exit event: stopped=%v exit=%d", ev.StoppedByUser, ev.Summary.GetExitCode())
		}
		if !strings.Contains(ev.Excerpt.Content, "GOT:verdor_ok") {
			t.Fatalf("expected clean excerpt containing GOT:verdor_ok, got %q", ev.Excerpt.Content)
		}
		if strings.Contains(ev.Excerpt.Content, "\x1b") {
			t.Fatalf("ANSI leaked into excerpt: %q", ev.Excerpt.Content)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for OnQuickShellExit")
	}

	// 验证跨会话读取强拒权与同会话正常读取。
	runner := mgr.QuickShellRunner()
	if _, err := runner.ReadQuickShellTranscript(ctx, contracts.QuickShellTranscriptQuery{
		SessionID:  "sess_other",
		TaskID:     taskSummary.GetTaskId(),
		EnforceSID: true,
	}); !errors.Is(err, contracts.ErrPermissionDenied) {
		t.Fatalf("expected cross-session transcript read denied, got err=%v", err)
	}
	page, err := runner.ReadQuickShellTranscript(ctx, contracts.QuickShellTranscriptQuery{
		SessionID:  "sess_q1",
		TaskID:     taskSummary.GetTaskId(),
		Grep:       "GOT:",
		EnforceSID: true,
	})
	if err != nil || !strings.Contains(page.Content, "GOT:verdor_ok") {
		t.Fatalf("expected same-session grep read to succeed, page=%+v err=%v", page, err)
	}
}

func TestQuickShellConcurrencyLimit4KillBySessionAndLargeTempScriptCleanup(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		return
	}

	ctx := context.Background()
	workDir := t.TempDir()
	logBase := t.TempDir()
	logStore, err := NewTaskLogStore(TaskLogStoreOptions{BaseDir: logBase})
	if err != nil {
		t.Fatalf("NewTaskLogStore: %v", err)
	}
	sup, err := supervisor.NewProcessSupervisor("", "epoch_conc")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	mgr := NewBackgroundManager(ManagerConfig{Supervisor: sup, DaemonEpoch: "epoch_conc"})
	mgr.SetRuntimeDeps(RuntimeDeps{LogStore: logStore})
	defer func() { _ = mgr.KillAll() }()
	runner := mgr.QuickShellRunner()

	// 1. 验证空命令、超 128 KiB 与软链目录均按精确错误码拒绝。
	if _, err := runner.RunQuickShell(ctx, contracts.QuickShellSpec{SessionID: "s_err", WorkingDir: workDir, Command: "   "}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("expected empty command rejected, got %v", err)
	}
	if _, err := runner.RunQuickShell(ctx, contracts.QuickShellSpec{SessionID: "s_err", WorkingDir: workDir, Command: strings.Repeat("a", contracts.QuickShellMaxCommandBytes+1)}); err == nil {
		t.Fatal("expected >128 KiB command rejected")
	}
	symLink := filepath.Join(workDir, "symdir")
	if err := os.Symlink(workDir, symLink); err == nil {
		if _, err := runner.RunQuickShell(ctx, contracts.QuickShellSpec{SessionID: "s_err", WorkingDir: symLink, Command: "echo hi"}); err == nil {
			t.Fatal("expected symlink working_dir rejected")
		}
	}

	// 2. 启动 4 个并发运行任务，第 5 个触发 QUICK_SHELL_CONCURRENCY_LIMIT，并验证 KillBySession 级联终止零 AB-BA 死锁。
	exitSeen := make(chan contracts.QuickShellExitEvent, 8)
	runner.SetQuickShellExitHook(func(_ context.Context, ev contracts.QuickShellExitEvent) {
		exitSeen <- ev
	})
	for i := 0; i < contracts.QuickShellMaxConcurrentPerSession; i++ {
		if _, err := runner.RunQuickShell(ctx, contracts.QuickShellSpec{
			SessionID:  "sess_conc",
			WorkingDir: workDir,
			Command:    "sleep 30",
			ShellHint:  "sh",
		}); err != nil {
			t.Fatalf("start task %d: %v", i, err)
		}
	}
	if _, err := runner.RunQuickShell(ctx, contracts.QuickShellSpec{
		SessionID:  "sess_conc",
		WorkingDir: workDir,
		Command:    "echo fifth",
		ShellHint:  "sh",
	}); err == nil {
		t.Fatal("expected 5th concurrent quick shell task rejected")
	} else {
		var ce *contracts.CodedError
		if !errors.As(err, &ce) || ce.Reason != contracts.ReasonQuickShellConcurrencyLimit {
			t.Fatalf("expected ReasonQuickShellConcurrencyLimit, got %v", err)
		}
	}

	killed, err := mgr.KillBySession("sess_conc")
	if err != nil || killed != 4 {
		t.Fatalf("expected KillBySession killed=4 err=nil, got killed=%d err=%v", killed, err)
	}
	if mgr.CountLiveExternalTasks("sess_conc") != 0 {
		t.Fatalf("expected 0 live tasks after KillBySession, got %d", mgr.CountLiveExternalTasks("sess_conc"))
	}

	// 3. 超 32 KiB 命令落盘至私有 tmp 目录并在退出后 defer 清理，且绝不污染用户工作目录。
	bigCmd := strings.Repeat("# padding comment line for threshold\n", 1000) + "echo BIG_SCRIPT_DONE\n"
	bigDone := make(chan contracts.QuickShellExitEvent, 1)
	runner.SetQuickShellExitHook(func(_ context.Context, ev contracts.QuickShellExitEvent) {
		if ev.SessionID == "sess_big" {
			bigDone <- ev
		}
	})
	bigSum, err := runner.RunQuickShell(ctx, contracts.QuickShellSpec{
		SessionID:  "sess_big",
		WorkingDir: workDir,
		Command:    bigCmd,
		ShellHint:  "sh",
	})
	if err != nil {
		t.Fatalf("run >32 KiB quick shell: %v", err)
	}
	select {
	case ev := <-bigDone:
		if ev.Summary.GetExitCode() != 0 || !strings.Contains(ev.Excerpt.Content, "BIG_SCRIPT_DONE") {
			t.Fatalf("unexpected big script exit: code=%d content=%q", ev.Summary.GetExitCode(), ev.Excerpt.Content)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for >32 KiB script")
	}
	if entries, _ := os.ReadDir(filepath.Join(logBase, "tmp")); len(entries) != 0 {
		t.Fatalf("expected temp scripts cleaned up, remaining=%d (task=%s)", len(entries), bigSum.GetTaskId())
	}
}
