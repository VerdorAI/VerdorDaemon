package bgtrack_test

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func appendFile(t *testing.T, path, content string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	if _, err := f.WriteString(content); err != nil {
		_ = f.Close()
		t.Fatalf("write %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

func TestTracker_WatchExternalLogFileStreamsLiveChunksAndDrainsOnFinish(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "live-task.log")
	appendFile(t, logPath, "line 1\n")

	var (
		mu       sync.Mutex
		logBuf   strings.Builder
		lastTask *corev1.BackgroundTaskSummary
	)
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:               "sess-live-watch",
		WorkspaceRoot:           dir,
		SourceEngine:            "antigravity",
		ExternalLogPollInterval: 20 * time.Millisecond,
		AllowedLogRoots:         []string{dir},
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			mu.Lock()
			lastTask = task
			mu.Unlock()
		},
		OnLogChunk: func(_ string, chunk []byte) {
			mu.Lock()
			logBuf.Write(chunk)
			mu.Unlock()
		},
	})
	defer tr.Close()

	tr.StartPendingCommand(bgtrack.CommandStartSpec{
		Key:       "live-1",
		Command:   "pnpm dev",
		Immediate: true,
	})

	n, err := tr.WatchExternalLogFile("live-1", logPath)
	if err != nil || n == 0 {
		t.Fatalf("WatchExternalLogFile initial: n=%d err=%v", n, err)
	}

	// 运行中持续追加文件：无需任务结束，轮询器必须在短时间内实时推送日志与本地 URL。
	appendFile(t, logPath, "line 2\nLocal: http://localhost:5173/\n")
	waitForCondition(t, 2*time.Second, "live tailed chunks while running", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(logBuf.String(), "line 2\n") &&
			lastTask != nil &&
			strings.HasPrefix(lastTask.GetDetectedLocalUrl(), "http://localhost:5173") &&
			lastTask.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING
	})

	// 任务结束前的最后一行输出必须在 FinishCommand 时排空并落入日志，结束后停止轮询。
	appendFile(t, logPath, "final line\n")
	code := int32(0)
	tr.FinishCommand("live-1", corev1.TaskStatus_TASK_STATUS_EXITED, &code, "completed", true)

	mu.Lock()
	gotAfterFinish := logBuf.String()
	statusAfterFinish := lastTask.GetStatus()
	mu.Unlock()
	if !strings.Contains(gotAfterFinish, "final line\n") {
		t.Fatalf("expected FinishCommand to drain final line, got %q", gotAfterFinish)
	}
	if statusAfterFinish != corev1.TaskStatus_TASK_STATUS_EXITED {
		t.Fatalf("expected EXITED status, got %v", statusAfterFinish)
	}

	// 终态后继续向文件追加不再触发推送。
	appendFile(t, logPath, "ignored after exit\n")
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	gotLater := logBuf.String()
	mu.Unlock()
	if strings.Contains(gotLater, "ignored after exit") {
		t.Fatalf("expected poller to stop after FinishCommand, got %q", gotLater)
	}
}

func TestAgyAdapter_BackgroundLogFileURILiveTailingAndDedup(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "task-124.log")
	appendFile(t, logPath, "step 1: starting\n")

	var (
		mu     sync.Mutex
		logBuf strings.Builder
	)
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:               "sess-agy-live",
		WorkspaceRoot:           dir,
		SourceEngine:            "antigravity",
		ExternalLogPollInterval: 20 * time.Millisecond,
		AllowedLogRoots:         []string{dir},
		OnLogChunk: func(_ string, chunk []byte) {
			mu.Lock()
			logBuf.Write(chunk)
			mu.Unlock()
		},
	})
	defer tr.Close()
	agy := bgtrack.NewAgyAdapter(tr)

	agy.OnToolStart("tc-bg", "run_command", `{"CommandLine":"pnpm test","WaitMsBeforeAsync":10000}`, "")
	agy.OnToolEnd(
		"tc-bg",
		"run_command",
		"Tool is running as a background task with task id: conv-1/task-124\n"+
			"Task logs are available at: file://"+filepath.ToSlash(logPath)+"\n"+
			"Log output:\nstep 1: starting\n",
		false,
	)

	// 后台任务继续运行写入新日志，应自动实时流式采集。
	appendFile(t, logPath, "step 2: compiling\n")
	waitForCondition(t, 2*time.Second, "agy live log tailing", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(logBuf.String(), "step 2: compiling\n")
	})

	// 后续 manage_task(status) 携带重叠日志快照时不得重复输出。
	agy.OnToolStart("tc-st", "manage_task", `{"Action":"status","TaskId":"conv-1/task-124"}`, "")
	agy.OnToolEnd("tc-st", "manage_task", "step 1: starting\nstep 2: compiling\n", false)

	mu.Lock()
	got := logBuf.String()
	mu.Unlock()
	if strings.Count(got, "step 1: starting") != 1 || strings.Count(got, "step 2: compiling") != 1 {
		t.Fatalf("expected deduplicated live log output, got %q", got)
	}
}

func TestClaudeAdapter_BackgroundOutputFileStreamsLiveWhileRunning(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "claude-bg.output")
	// 启动时文件尚未有内容（0 字节），模拟真实 Claude Code run_in_background 场景。
	appendFile(t, logPath, "")

	var (
		mu     sync.Mutex
		logBuf strings.Builder
	)
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:               "sess-claude-live",
		WorkspaceRoot:           dir,
		SourceEngine:            "claude-code",
		ExternalLogPollInterval: 20 * time.Millisecond,
		AllowedLogRoots:         []string{dir},
		OnLogChunk: func(_ string, chunk []byte) {
			mu.Lock()
			logBuf.Write(chunk)
			mu.Unlock()
		},
	})
	defer tr.Close()
	ad := bgtrack.NewClaudeAdapter(tr)

	ad.OnSystemTaskStarted("bg_c1", "tu_c1", "local_bash", "Build project", logPath)

	// 无需等待 task_progress 或 task_notification，后台输出写入即实时送达。
	appendFile(t, logPath, "compiling module A...\n")
	waitForCondition(t, 2*time.Second, "claude live output_file tailing", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(logBuf.String(), "compiling module A...\n")
	})

	appendFile(t, logPath, "build succeeded!\n")
	code := int32(0)
	ad.OnSystemTaskNotification("bg_c1", "local_bash", "completed", "done", logPath, &code)

	mu.Lock()
	got := logBuf.String()
	mu.Unlock()
	if !strings.Contains(got, "build succeeded!\n") {
		t.Fatalf("expected final chunk on notification, got %q", got)
	}
}

func TestAgyAdapter_ZeroByteStartupEOFStatusAndSystemWakeupConvergence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "issue#24")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	logPath := filepath.Join(dir, "task-200.log")
	appendFile(t, logPath, "") // 后台初创 0 字节文件

	var (
		mu       sync.Mutex
		logBuf   strings.Builder
		lastTask *corev1.BackgroundTaskSummary
	)
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:               "sess-agy-zero",
		WorkspaceRoot:           dir,
		SourceEngine:            "antigravity",
		ExternalLogPollInterval: 20 * time.Millisecond,
		AllowedLogRoots:         []string{dir},
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			mu.Lock()
			lastTask = task
			mu.Unlock()
		},
		OnLogChunk: func(_ string, chunk []byte) {
			mu.Lock()
			logBuf.Write(chunk)
			mu.Unlock()
		},
	})
	defer tr.Close()
	agy := bgtrack.NewAgyAdapter(tr)

	// 1. 0 字节文件转入后台：严禁把工具信封与 LLM 指令灌入终端（同时覆盖反引号 + 句号 + 含 # 路径解析）。
	agy.OnToolStart("tc-z", "run_command", `{"CommandLine":"go test ./...","WaitMsBeforeAsync":500}`, "")
	agy.OnToolEnd(
		"tc-z",
		"run_command",
		"Tool is running as a background task with task id: conv-9/task-200\n"+
			"Task logs are available at: `file://"+filepath.ToSlash(logPath)+"`.\n"+
			"YOU MUST TAKE ONE OF THE FOLLOWING TWO ACTIONS:\nDO NOTHING ELSE",
		false,
	)

	mu.Lock()
	initialLog := logBuf.String()
	mu.Unlock()
	if strings.Contains(initialLog, "Tool is running") || strings.Contains(initialLog, "YOU MUST TAKE") {
		t.Fatalf("wrapper envelope leaked into terminal on 0-byte startup: %q", initialLog)
	}

	// 2. 真实输出随后写入，250ms/20ms 轮询器自动推流。
	appendFile(t, logPath, "real output line 1\n")
	waitForCondition(t, 2*time.Second, "live log after 0-byte startup", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(logBuf.String(), "real output line 1\n")
	})

	// 3. 轮询器已追平 EOF 时收到 manage_task(status) 截断摘要：严禁因 tailed==0 误回退灌入状态包装。
	agy.OnToolStart("tc-st-z", "manage_task", `{"Action":"status","TaskId":"conv-9/task-200"}`, "")
	agy.OnToolEnd(
		"tc-st-z",
		"manage_task",
		"Task: conv-9/task-200\nStatus: RUNNING\nLog: file://"+filepath.ToSlash(logPath)+"\n"+
			"Log output:\n<truncated 17 lines>\nreal output line 1\n\nLast progress: 3s ago",
		false,
	)
	mu.Lock()
	afterStatus := logBuf.String()
	mu.Unlock()
	if strings.Contains(afterStatus, "<truncated") || strings.Contains(afterStatus, "Last progress:") {
		t.Fatalf("manage_task(status) wrapper leaked after EOF: %q", afterStatus)
	}

	// 4. 后台命令由系统唤醒通知结束：应排空尾行并收敛为 EXITED(0)。
	appendFile(t, logPath, "final test pass\n")
	matched := agy.OnScheduleNotificationText(
		"Task id \"conv-9/task-200\" finished with result:\nDuration: 12s\nCommand exited with code 0.\nLog: file://" + filepath.ToSlash(logPath),
	)
	if !matched {
		t.Fatal("expected OnScheduleNotificationText to converge external background command")
	}
	mu.Lock()
	finalLog := logBuf.String()
	finalTask := lastTask
	mu.Unlock()
	if !strings.Contains(finalLog, "final test pass\n") {
		t.Fatalf("expected wakeup convergence to drain final line, got %q", finalLog)
	}
	if finalTask.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED || finalTask.GetExitCode() != 0 {
		t.Fatalf("expected EXITED(0), got status=%v code=%d", finalTask.GetStatus(), finalTask.GetExitCode())
	}
}

func TestPiAdapter_TerminalReportDrainsOutputBeforeTerminalUpdate(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "pi-ext.log")
	appendFile(t, logPath, "pi final line\n")

	var (
		mu     sync.Mutex
		events []string
	)
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess-pi-order",
		WorkspaceRoot:   dir,
		SourceEngine:    "pi",
		AllowedLogRoots: []string{dir},
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			mu.Lock()
			events = append(events, "task:"+task.GetStatus().String())
			mu.Unlock()
		},
		OnLogChunk: func(_ string, chunk []byte) {
			mu.Lock()
			events = append(events, "log:"+strings.TrimSpace(string(chunk)))
			mu.Unlock()
		},
	})
	defer tr.Close()
	pi := bgtrack.NewPiAdapter(tr)

	pi.OnExtensionBgTaskStatus(`{"id":"pi-1","title":"Build","status":"exited","exitCode":0,"outputFile":"` + filepath.ToSlash(logPath) + `"}`)

	mu.Lock()
	got := append([]string(nil), events...)
	mu.Unlock()
	logIdx, exitedIdx := -1, -1
	for i, ev := range got {
		if ev == "log:pi final line" {
			logIdx = i
		}
		if ev == "task:TASK_STATUS_EXITED" {
			exitedIdx = i
		}
	}
	if logIdx < 0 || exitedIdx < 0 || logIdx >= exitedIdx {
		t.Fatalf("expected log drained strictly before TASK_STATUS_EXITED, got sequence %v", got)
	}
}
