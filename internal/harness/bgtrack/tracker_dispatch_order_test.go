package bgtrack_test

import (
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

// TestTracker_ConcurrentPromoteAndFinish_StrictlyOrderedFIFO 验证并发 10s 晋升定时器与 FinishCommand
// 竞态触发时，OnTaskUpdated 严格按锁内提交 FIFO 顺序送达 [RUNNING, EXITED]，绝不出现终态先到、运行态反超复活（Q-02）。
func TestTracker_ConcurrentPromoteAndFinish_StrictlyOrderedFIFO(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)

	var (
		mu       sync.Mutex
		statuses []corev1.TaskStatus
	)
	runningEntered := make(chan struct{})
	releaseRunning := make(chan struct{})
	var runningOnce sync.Once

	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:     "sess_bgtrack_fifo",
		WorkspaceRoot: "/workspace/demo",
		SourceEngine:  "antigravity",
		Clock:         clk,
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			if task == nil {
				return
			}
			if task.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING {
				runningOnce.Do(func() {
					close(runningEntered)
					<-releaseRunning
				})
			}
			mu.Lock()
			statuses = append(statuses, task.GetStatus())
			mu.Unlock()
		},
	})
	defer tr.Close()

	tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-fifo-race",
		Command:    "sleep 12",
		Title:      "Sleep race",
	})

	promoteDone := make(chan struct{})
	go func() {
		defer close(promoteDone)
		clk.Advance(10 * time.Second)
	}()

	select {
	case <-runningEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for promote callback to enter OnTaskUpdated(RUNNING)")
	}

	// 在 onPromoteTimerFired 仍卡在 OnTaskUpdated(RUNNING) 时并发提交终态 EXITED
	exitZero := int32(0)
	tr.FinishCommand("tc-fifo-race", corev1.TaskStatus_TASK_STATUS_EXITED, &exitZero, "completed", true)

	// 放行 RUNNING 回调，随后 drainDispatches 必须按提交顺序再投递 EXITED
	close(releaseRunning)
	select {
	case <-promoteDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for promote goroutine to finish draining")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(statuses) != 2 {
		t.Fatalf("expected exactly 2 task status updates [RUNNING, EXITED], got %v", statuses)
	}
	if statuses[0] != corev1.TaskStatus_TASK_STATUS_RUNNING || statuses[1] != corev1.TaskStatus_TASK_STATUS_EXITED {
		t.Fatalf("expected strictly ordered [RUNNING, EXITED], got %v", statuses)
	}
}

// TestTracker_ReentrantFinishInsidePromoteCallback_NoDeadlockAndOrdered 验证在 OnTaskUpdated 回调内
// 同协程重入 FinishCommand 时绝不死锁，且回调事件依然严格保持 [RUNNING, EXITED] 顺序（Q-02）。
func TestTracker_ReentrantFinishInsidePromoteCallback_NoDeadlockAndOrdered(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)

	var (
		tr       *bgtrack.Tracker
		mu       sync.Mutex
		statuses []corev1.TaskStatus
	)
	tr = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:     "sess_bgtrack_reentrant",
		WorkspaceRoot: "/workspace/demo",
		SourceEngine:  "codex",
		Clock:         clk,
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			if task == nil {
				return
			}
			mu.Lock()
			statuses = append(statuses, task.GetStatus())
			mu.Unlock()
			if task.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING {
				exitZero := int32(0)
				tr.FinishCommand("tc-reentrant", corev1.TaskStatus_TASK_STATUS_EXITED, &exitZero, "reentrant", true)
			}
		},
	})
	defer tr.Close()

	tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-reentrant",
		Command:    "make test",
		Title:      "Reentrant test",
	})
	clk.Advance(10 * time.Second)

	mu.Lock()
	defer mu.Unlock()
	if len(statuses) != 2 ||
		statuses[0] != corev1.TaskStatus_TASK_STATUS_RUNNING ||
		statuses[1] != corev1.TaskStatus_TASK_STATUS_EXITED {
		t.Fatalf("expected reentrant [RUNNING, EXITED], got %v", statuses)
	}
}
