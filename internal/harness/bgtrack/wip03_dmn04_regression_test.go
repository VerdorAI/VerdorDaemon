package bgtrack_test

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func TestAgyAdapter_WakeupContextGuardAndMultiTaskReceiptIsolation(t *testing.T) {
	dir := t.TempDir()
	logA := filepath.Join(dir, "task-a.log")
	logB := filepath.Join(dir, "task-b.log")
	if err := os.WriteFile(logA, []byte("OUT_ONLY_A\n"), 0o600); err != nil {
		t.Fatalf("write logA: %v", err)
	}
	if err := os.WriteFile(logB, []byte("OUT_ONLY_B\n"), 0o600); err != nil {
		t.Fatalf("write logB: %v", err)
	}

	var (
		mu         sync.Mutex
		logsByTask = make(map[string]string)
	)
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess-wip03",
		WorkspaceRoot:   dir,
		SourceEngine:    "antigravity",
		AllowedLogRoots: []string{dir},
		OnLogChunk: func(taskID string, chunk []byte) {
			mu.Lock()
			logsByTask[taskID] += string(chunk)
			mu.Unlock()
		},
	})
	defer tr.Close()
	agy := bgtrack.NewAgyAdapter(tr)

	// 1. 普通不含唤醒头/系统信封的句子即使包含 timer ID 和关键字也不得误触发。
	agy.OnToolStart("tc-timer", "schedule", `{"DurationSeconds":300,"Prompt":"Verify release tag"}`, "")
	agy.OnToolEnd("tc-timer", "schedule", "TaskId: timer-55", false)

	if agy.OnScheduleNotificationText("I scheduled timer-55; do not poll until the timer has fired.") {
		t.Fatal("ordinary sentence mentioning timer-55 and 'fired' without wakeup header/system envelope must not trigger")
	}
	snapBefore, ok := tr.GetTask("timer-55")
	if !ok || snapBefore.GetStatus() != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("expected timer-55 still SCHEDULED, got %+v", snapBefore)
	}

	// 真实 <SYSTEM_MESSAGE> 唤醒信封正常触发收敛。
	sysWake := "The following is a <SYSTEM_MESSAGE> not actually sent by the user.\n\n" +
		"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-26T10:00:00Z sender=conv-1/timer-55 priority=MESSAGE_PRIORITY_HIGH content=Verify release tag\n</SYSTEM_MESSAGE>"
	if !agy.OnScheduleNotificationText(sysWake) {
		t.Fatal("expected real <SYSTEM_MESSAGE> wakeup to fire timer-55")
	}
	snapAfter, _ := tr.GetTask("timer-55")
	if snapAfter.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED || snapAfter.GetScheduleMeta().GetFireCount() != 1 {
		t.Fatalf("expected timer-55 EXITED with FireCount=1, got %+v", snapAfter)
	}

	// 2. 多任务合并系统回执：任务 A 失败（exit 2 + logA）与任务 B 成功（exit 0 + logB）同帧到达，严禁串账！
	agy.OnToolStart("tc-a", "run_command", `{"CommandLine":"cmd-a","WaitMsBeforeAsync":500}`, "")
	agy.OnToolEnd("tc-a", "run_command", "Tool is running as a background task with task id: conv-1/task-a", false)

	agy.OnToolStart("tc-b", "run_command", `{"CommandLine":"cmd-b","WaitMsBeforeAsync":500}`, "")
	agy.OnToolEnd("tc-b", "run_command", "Tool is running as a background task with task id: conv-1/task-b", false)

	snapA0, _ := tr.GetTask("conv-1/task-a")
	snapB0, _ := tr.GetTask("conv-1/task-b")

	combinedSysMsg := "The following is a <SYSTEM_MESSAGE> not actually sent by the user.\n\n" +
		"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-26T10:01:00Z sender=conv-1/task-a priority=HIGH content=Task id \"conv-1/task-a\" finished with result: failed\nCommand exited with code 2.\nLog: file://" + filepath.ToSlash(logA) + "\n</SYSTEM_MESSAGE>\n\n" +
		"The following is a <SYSTEM_MESSAGE> not actually sent by the user.\n\n" +
		"<SYSTEM_MESSAGE>\n[Message] timestamp=2026-12-26T10:01:00Z sender=conv-1/task-b priority=HIGH content=Task id \"conv-1/task-b\" finished with result:\nCommand exited with code 0.\nLog: file://" + filepath.ToSlash(logB) + "\n</SYSTEM_MESSAGE>"

	if !agy.OnScheduleNotificationText(combinedSysMsg) {
		t.Fatal("expected combined notification to converge both tasks")
	}

	snapA, _ := tr.GetTask("conv-1/task-a")
	snapB, _ := tr.GetTask("conv-1/task-b")
	if snapA.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED || !snapA.GetHasExitCode() || snapA.GetExitCode() != 2 || snapA.GetStatusReason() != "exit_nonzero" {
		t.Fatalf("unexpected task-a final state: %+v", snapA)
	}
	if snapB.GetStatus() != corev1.TaskStatus_TASK_STATUS_EXITED || !snapB.GetHasExitCode() || snapB.GetExitCode() != 0 || snapB.GetStatusReason() != "completed" {
		t.Fatalf("task-b corrupted by task-a failure: %+v", snapB)
	}

	mu.Lock()
	gotLogA := logsByTask[snapA0.GetTaskId()]
	gotLogB := logsByTask[snapB0.GetTaskId()]
	mu.Unlock()
	if !strings.Contains(gotLogA, "OUT_ONLY_A") || strings.Contains(gotLogA, "OUT_ONLY_B") {
		t.Fatalf("task-a logs cross-contaminated: %q", gotLogA)
	}
	if !strings.Contains(gotLogB, "OUT_ONLY_B") || strings.Contains(gotLogB, "OUT_ONLY_A") {
		t.Fatalf("task-b logs cross-contaminated: %q", gotLogB)
	}
}

func TestTracker_SupersededPromotedSlotEmitsCancelledOnBindAndACPTakeover(t *testing.T) {
	var (
		mu      sync.Mutex
		updates = make(map[string]*corev1.BackgroundTaskSummary)
	)
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:    "sess-dmn04",
		SourceEngine: "antigravity",
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			mu.Lock()
			updates[task.GetTaskId()] = task
			mu.Unlock()
		},
	})
	defer tr.Close()

	// 1. BindExternalID 合并两个已晋升槽位时，被丢弃的低优先级槽位必须发射 TASK_STATUS_CANCELLED (superseded_by_native_task)。
	lowTaskID := tr.StartPendingCommand(bgtrack.CommandStartSpec{
		Key:        "tc-low-1",
		ToolCallID: "tc-low-1",
		Command:    "npm run watch",
		SourceTier: bgtrack.SourceToolObserved,
		Immediate:  true,
	})
	nativeTaskID := tr.UpsertImmediate(bgtrack.ImmediateTaskSpec{
		Key:            "ext-native-1",
		ExternalTaskID: "ext-native-1",
		Command:        "npm run watch",
		Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
		SourceTier:     bgtrack.SourceProtocolNative,
	})
	if lowTaskID == "" || nativeTaskID == "" || lowTaskID == nativeTaskID {
		t.Fatalf("expected distinct task IDs, got low=%q native=%q", lowTaskID, nativeTaskID)
	}

	if !tr.BindExternalID("tc-low-1", "ext-native-1") {
		t.Fatal("BindExternalID returned false")
	}

	mu.Lock()
	droppedSnap := updates[lowTaskID]
	keeperSnap := updates[nativeTaskID]
	mu.Unlock()
	if droppedSnap == nil || droppedSnap.GetStatus() != corev1.TaskStatus_TASK_STATUS_CANCELLED || droppedSnap.GetStatusReason() != "superseded_by_native_task" {
		t.Fatalf("expected dropped slot %s to emit CANCELLED(superseded_by_native_task), got %+v", lowTaskID, droppedSnap)
	}
	if keeperSnap == nil || keeperSnap.GetStatus() != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected keeper slot %s still RUNNING, got %+v", nativeTaskID, keeperSnap)
	}
	code0 := int32(0)
	tr.FinishCommand("ext-native-1", corev1.TaskStatus_TASK_STATUS_EXITED, &code0, "completed", true)

	// 2. MarkACPManaged 接管已晋升活跃槽位时，必须发射 TASK_STATUS_CANCELLED (superseded_by_acp_terminal) 并解除活跃占用。
	acpPreTaskID := tr.StartPendingCommand(bgtrack.CommandStartSpec{
		Key:        "tc-acp-takeover",
		ToolCallID: "tc-acp-takeover",
		Command:    "cargo watch",
		SourceTier: bgtrack.SourceToolObserved,
		Immediate:  true,
	})
	if !tr.HasActiveTasks() {
		t.Fatal("expected HasActiveTasks() == true before MarkACPManaged")
	}

	tr.MarkACPManaged("tc-acp-takeover", "acp-term-42")
	if tr.HasActiveTasks() {
		t.Fatal("expected HasActiveTasks() == false after MarkACPManaged superseded slot")
	}

	mu.Lock()
	acpDroppedSnap := updates[acpPreTaskID]
	mu.Unlock()
	if acpDroppedSnap == nil || acpDroppedSnap.GetStatus() != corev1.TaskStatus_TASK_STATUS_CANCELLED || acpDroppedSnap.GetStatusReason() != "superseded_by_acp_terminal" {
		t.Fatalf("expected ACP-superseded slot %s to emit CANCELLED(superseded_by_acp_terminal), got %+v", acpPreTaskID, acpDroppedSnap)
	}
}
