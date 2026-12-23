package bgtrack_test

import (
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func newCodexTestTracker(clk *bgtrack.FakeClock, rec *eventRecorder) (*bgtrack.Tracker, *bgtrack.CodexAdapter) {
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess_codex_1",
		WorkspaceRoot:   "/workspace/codex",
		SourceEngine:    "codex",
		Clock:           clk,
		OnTaskUpdated:   rec.onTask,
		OnLogChunk:      rec.onLog,
		OnTimelineEvent: rec.onTimeline,
	})
	return tr, bgtrack.NewCodexAdapter(tr)
}

func TestCodexAdapter_UnifiedExecClusteringAndExitCodeTerminalRule(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newCodexTestTracker(clk, rec)
	defer tr.Close()

	// 1. unifiedExecStartup 0 延迟建立聚类槽。
	ad.OnCommandStarted("item-1", "proc-99", "unifiedExecStartup", "npm run dev", "/workspace/codex")
	task1, ok := tr.GetTask("codex:proc:proc-99")
	if !ok {
		t.Fatal("expected unifiedExecStartup immediately promoted")
	}
	if task1.Status != corev1.TaskStatus_TASK_STATUS_RUNNING ||
		task1.ExternalTaskId != "proc-99" ||
		task1.Command != "npm run dev" {
		t.Fatalf("unexpected startup task: %+v", task1)
	}

	// 2. outputDelta 命中同一槽位并识别本地端口。
	ad.OnCommandOutputDelta("item-1", "", "Server listening on http://localhost:3000\n")
	// 3. item/completed 但 exitCode == nil：底层进程仍在运行，必须保持 RUNNING 且不重复写日志！
	ad.OnCommandCompleted("item-1", "proc-99", "unifiedExecStartup", "completed", nil, "Server listening on http://localhost:3000\n")

	afterPoll1, _ := tr.GetTask("codex:proc:proc-99")
	if afterPoll1.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected RUNNING when unifiedExec completed with exitCode=nil, got %v", afterPoll1.Status)
	}
	if afterPoll1.DetectedLocalUrl != "http://localhost:3000" {
		t.Fatalf("expected detected URL http://localhost:3000, got %q", afterPoll1.DetectedLocalUrl)
	}

	// 4. terminalInteraction 写入可读 [智能体输入] 与 interaction 时间线事件。
	ad.OnTerminalInteraction("item-2", "proc-99", "status\n")
	// 5. unifiedExecInteraction 复用同一聚类槽，不生成第二张任务卡，保留原始命令与 ExternalTaskId。
	ad.OnCommandStarted("item-2", "proc-99", "unifiedExecInteraction", "", "/workspace/codex")
	ad.OnCommandOutputDelta("item-2", "", "uptime 5s\n")
	ad.OnCommandCompleted("item-2", "proc-99", "unifiedExecInteraction", "completed", nil, "uptime 5s\n")

	afterPoll2, _ := tr.GetTask("codex:proc:proc-99")
	if afterPoll2.TaskId != task1.TaskId {
		t.Fatalf("expected unifiedExecInteraction to reuse TaskId %q, got %q", task1.TaskId, afterPoll2.TaskId)
	}
	if afterPoll2.Status != corev1.TaskStatus_TASK_STATUS_RUNNING ||
		afterPoll2.Command != "npm run dev" ||
		afterPoll2.ExternalTaskId != "proc-99" {
		t.Fatalf("unexpected state after interaction poll: %+v", afterPoll2)
	}

	// 6. 最终收到非 nil exitCode -> 收敛为 EXITED 并记录退出码。
	exitZero := int32(0)
	ad.OnCommandStarted("item-3", "proc-99", "unifiedExecInteraction", "", "/workspace/codex")
	ad.OnCommandCompleted("item-3", "proc-99", "unifiedExecInteraction", "completed", &exitZero, "shutting down\n")

	finalTask, _ := tr.GetTask("codex:proc:proc-99")
	if finalTask.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !finalTask.HasExitCode || finalTask.ExitCode != 0 {
		t.Fatalf("expected EXITED(0) on non-nil exitCode, got status=%v hasExit=%v code=%d", finalTask.Status, finalTask.HasExitCode, finalTask.ExitCode)
	}

	// 校验所有任务更新均指向唯一 TaskId，且日志无重复并含 [智能体输入] 轨迹。
	uniqueTaskIDs := make(map[string]struct{})
	var logBuf strings.Builder
	var sawInteractionEvent bool
	for _, ev := range rec.snapshot() {
		switch ev.kind {
		case "task":
			uniqueTaskIDs[ev.taskID] = struct{}{}
		case "log":
			logBuf.Write(ev.logChunk)
		case "timeline":
			if ev.event != nil && ev.event.Kind == "interaction" {
				sawInteractionEvent = true
			}
		}
	}
	if len(uniqueTaskIDs) != 1 {
		t.Fatalf("expected exactly 1 clustered task ID, got %d: %v", len(uniqueTaskIDs), uniqueTaskIDs)
	}
	if !sawInteractionEvent {
		t.Fatal("expected interaction timeline event")
	}
	gotLog := logBuf.String()
	if strings.Count(gotLog, "Server listening on http://localhost:3000\n") != 1 {
		t.Fatalf("expected deduplicated output, got %q", gotLog)
	}
	if !strings.Contains(gotLog, "[智能体输入] status") || !strings.Contains(gotLog, "shutting down\n") {
		t.Fatalf("expected interaction marker and final tail in log, got %q", gotLog)
	}
}

func TestCodexAdapter_UnifiedExecFailedAndDeclined(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newCodexTestTracker(clk, rec)
	defer tr.Close()

	ad.OnCommandStarted("i-fail", "p-fail", "unifiedExecStartup", "bad-cmd", "")
	ad.OnCommandCompleted("i-fail", "p-fail", "unifiedExecStartup", "failed", nil, "boom\n")
	tf, _ := tr.GetTask("codex:proc:p-fail")
	if tf.Status != corev1.TaskStatus_TASK_STATUS_FAILED {
		t.Fatalf("expected FAILED, got %v", tf.Status)
	}

	ad.OnCommandStarted("i-dec", "p-dec", "unifiedExecStartup", "rm -rf /", "")
	ad.OnCommandCompleted("i-dec", "p-dec", "unifiedExecStartup", "declined", nil, "")
	td, _ := tr.GetTask("codex:proc:p-dec")
	if td.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED {
		t.Fatalf("expected CANCELLED for declined, got %v", td.Status)
	}
}

func TestCodexAdapter_AgentSyncCommand3sPromotion(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newCodexTestTracker(clk, rec)
	defer tr.Close()

	// 短命令 < 3s 静默回收。
	ad.OnCommandStarted("agent-fast", "", "agent", "git rev-parse HEAD", "/repo")
	clk.Advance(1 * time.Second)
	exitZero := int32(0)
	ad.OnCommandCompleted("agent-fast", "", "agent", "completed", &exitZero, "abc123\n")
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events for fast agent command, got %+v", rec.snapshot())
	}

	// 长命令满 3s 晋升并在完成时收敛。
	ad.OnCommandStarted("agent-slow", "", "agent", "go test ./...", "/repo")
	ad.OnCommandOutputDelta("agent-slow", "", "running...\n")
	clk.Advance(3 * time.Second)
	slow, ok := tr.GetTask("agent-slow")
	if !ok || slow.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected agent-slow promoted at 3s, got ok=%v task=%+v", ok, slow)
	}
	ad.OnCommandCompleted("agent-slow", "", "agent", "completed", &exitZero, "running...\nPASS\n")
	slow, _ = tr.GetTask("agent-slow")
	if slow.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !slow.HasExitCode || slow.ExitCode != 0 {
		t.Fatalf("expected EXITED(0), got %+v", slow)
	}
}

func TestCodexAdapter_SleepScheduleMapping(t *testing.T) {
	startMs := int64(1_700_000_000_000)
	clk := bgtrack.NewFakeClock(startMs)
	rec := &eventRecorder{}
	tr, ad := newCodexTestTracker(clk, rec)
	defer tr.Close()

	ad.OnSleepStarted("sleep-1", 15_000)
	s1, ok := tr.GetTask("sleep-1")
	if !ok {
		t.Fatal("expected sleep-1 immediately created")
	}
	if s1.Category != corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER ||
		s1.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE ||
		s1.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED ||
		s1.Kind != "sleep" ||
		s1.ScheduleMeta == nil ||
		s1.ScheduleMeta.Expression != "15s" ||
		s1.ScheduleMeta.NextFireUnixMs != startMs+15_000 {
		t.Fatalf("unexpected sleep task summary: %+v", s1)
	}

	ad.OnSleepCompleted("sleep-1", "completed")
	s1, _ = tr.GetTask("sleep-1")
	if s1.Status != corev1.TaskStatus_TASK_STATUS_EXITED {
		t.Fatalf("expected sleep-1 EXITED, got %v", s1.Status)
	}

	ad.OnSleepStarted("sleep-2", 500)
	ad.OnSleepCompleted("sleep-2", "interrupted")
	s2, _ := tr.GetTask("sleep-2")
	if s2.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED || s2.ScheduleMeta.Expression != "500ms" {
		t.Fatalf("expected sleep-2 CANCELLED with 500ms expr, got %+v", s2)
	}
}
