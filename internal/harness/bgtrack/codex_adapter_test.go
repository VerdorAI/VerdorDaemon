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

	// 1. unifiedExecStartup 不再 0 延迟建档，先进入 10s 待晋升聚类槽。
	ad.OnCommandStarted("item-1", "proc-99", "unifiedExecStartup", "npm run dev", "/workspace/codex")
	if _, ok := tr.GetTask("codex:proc:proc-99"); ok {
		t.Fatal("expected unifiedExecStartup NOT immediately promoted before 10s")
	}

	// 2. outputDelta 命中同一槽位并记录本地端口，但未满 10s 不提前晋升。
	clk.Advance(1 * time.Second)
	ad.OnCommandOutputDelta("item-1", "", "Server listening on http://localhost:3000\n")
	// 3. item/completed 但 exitCode == nil：底层进程仍在运行，保留待晋升槽继续计时且不重复写日志。
	ad.OnCommandCompleted("item-1", "proc-99", "unifiedExecStartup", "completed", nil, "Server listening on http://localhost:3000\n")
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s for running unifiedExec, got %+v", rec.snapshot())
	}

	// 4. terminalInteraction 暂存 [智能体输入] 与 interaction 时间线事件，仍不提前绕过 10s 门禁。
	clk.Advance(3 * time.Second) // 累计 4s
	ad.OnTerminalInteraction("item-2", "proc-99", "status\n")
	// 5. unifiedExecInteraction 复用同一聚类槽，不生成第二张任务卡，保留原始命令与 ExternalTaskId。
	ad.OnCommandStarted("item-2", "proc-99", "unifiedExecInteraction", "", "/workspace/codex")
	ad.OnCommandOutputDelta("item-2", "", "uptime 5s\n")
	ad.OnCommandCompleted("item-2", "proc-99", "unifiedExecInteraction", "completed", nil, "uptime 5s\n")
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events at 4s before 10s threshold, got %+v", rec.snapshot())
	}

	// 6. 满 10s 后原子晋升并补发前 10s 缓冲日志、本地 URL 与 interaction 事件。
	clk.Advance(6 * time.Second) // 累计 10s
	task1, ok := tr.GetTask("codex:proc:proc-99")
	if !ok {
		t.Fatal("expected unifiedExec promoted at 10s")
	}
	if task1.Status != corev1.TaskStatus_TASK_STATUS_RUNNING ||
		task1.ExternalTaskId != "proc-99" ||
		task1.Command != "npm run dev" ||
		task1.DetectedLocalUrl != "http://localhost:3000" {
		t.Fatalf("unexpected promoted unifiedExec task: %+v", task1)
	}

	// 7. 最终收到非 nil exitCode -> 复用同一 TaskId 收敛为 EXITED 并记录退出码。
	exitZero := int32(0)
	ad.OnCommandStarted("item-3", "proc-99", "unifiedExecInteraction", "", "/workspace/codex")
	ad.OnCommandCompleted("item-3", "proc-99", "unifiedExecInteraction", "completed", &exitZero, "shutting down\n")

	finalTask, _ := tr.GetTask("codex:proc:proc-99")
	if finalTask.TaskId != task1.TaskId {
		t.Fatalf("expected unifiedExecInteraction to reuse TaskId %q, got %q", task1.TaskId, finalTask.TaskId)
	}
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

func TestCodexAdapter_UnifiedExecShortUnder10sSilent(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newCodexTestTracker(clk, rec)
	defer tr.Close()

	// 1. 短耗时 unifiedExecStartup（50ms 即退出，即便输出含 localhost URL）完全静默。
	exitZero := int32(0)
	ad.OnCommandStarted("i-short-1", "p-short-1", "unifiedExecStartup", "rg localhost:3000", "/workspace/codex")
	clk.Advance(50 * time.Millisecond)
	ad.OnCommandOutputDelta("i-short-1", "p-short-1", "config.ts: http://localhost:3000\n")
	ad.OnCommandCompleted("i-short-1", "p-short-1", "unifiedExecStartup", "completed", &exitZero, "config.ts: http://localhost:3000\n")

	// 2. 多步交互 unifiedExec 在 6s 内退出（< 10s）同样按短执行静默回收。
	ad.OnCommandStarted("i-short-2", "p-short-2", "unifiedExecStartup", "pytest -k smoke", "/workspace/codex")
	clk.Advance(1 * time.Second)
	ad.OnCommandCompleted("i-short-2", "p-short-2", "unifiedExecStartup", "completed", nil, "collecting...\n")
	clk.Advance(2 * time.Second)
	ad.OnTerminalInteraction("i-short-3", "p-short-2", "y\n")
	ad.OnCommandStarted("i-short-3", "p-short-2", "unifiedExecInteraction", "", "/workspace/codex")
	clk.Advance(3 * time.Second)
	ad.OnCommandCompleted("i-short-3", "p-short-2", "unifiedExecInteraction", "completed", &exitZero, "1 passed\n")

	if clk.PendingTimers() != 0 {
		t.Fatalf("expected 0 pending timers after short unifiedExec commands finished, got %d", clk.PendingTimers())
	}
	clk.Advance(20 * time.Second)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events for <10s unifiedExec commands, got %+v", rec.snapshot())
	}
}

func TestCodexAdapter_UnifiedExecFailedAndDeclined(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newCodexTestTracker(clk, rec)
	defer tr.Close()

	// 未满 10s 即失败/被拒的短命令静默回收。
	ad.OnCommandStarted("i-fail-fast", "p-fail-fast", "unifiedExecStartup", "bad-cmd", "")
	clk.Advance(500 * time.Millisecond)
	ad.OnCommandCompleted("i-fail-fast", "p-fail-fast", "unifiedExecStartup", "failed", nil, "boom\n")
	if _, ok := tr.GetTask("codex:proc:p-fail-fast"); ok {
		t.Fatal("expected <10s failed unifiedExec silently dropped")
	}

	// 满 10s 后失败/被拒的命令收敛为 FAILED / CANCELLED。
	ad.OnCommandStarted("i-fail", "p-fail", "unifiedExecStartup", "long-bad-cmd", "")
	clk.Advance(10 * time.Second)
	ad.OnCommandCompleted("i-fail", "p-fail", "unifiedExecStartup", "failed", nil, "boom\n")
	tf, ok := tr.GetTask("codex:proc:p-fail")
	if !ok || tf.Status != corev1.TaskStatus_TASK_STATUS_FAILED {
		t.Fatalf("expected FAILED after >=10s, got ok=%v task=%+v", ok, tf)
	}

	ad.OnCommandStarted("i-dec", "p-dec", "unifiedExecStartup", "rm -rf /", "")
	clk.Advance(10 * time.Second)
	ad.OnCommandCompleted("i-dec", "p-dec", "unifiedExecStartup", "declined", nil, "")
	td, ok := tr.GetTask("codex:proc:p-dec")
	if !ok || td.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED {
		t.Fatalf("expected CANCELLED for declined after >=10s, got ok=%v task=%+v", ok, td)
	}
}

func TestCodexAdapter_AgentSyncCommand10sPromotion(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newCodexTestTracker(clk, rec)
	defer tr.Close()

	// 短命令 < 10s 静默回收。
	ad.OnCommandStarted("agent-fast", "", "agent", "git rev-parse HEAD", "/repo")
	clk.Advance(5 * time.Second)
	exitZero := int32(0)
	ad.OnCommandCompleted("agent-fast", "", "agent", "completed", &exitZero, "abc123\n")
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events for fast agent command, got %+v", rec.snapshot())
	}

	// 长命令满 10s 晋升并在完成时收敛。
	ad.OnCommandStarted("agent-slow", "", "agent", "go test ./...", "/repo")
	ad.OnCommandOutputDelta("agent-slow", "", "running...\n")
	clk.Advance(9999 * time.Millisecond)
	if _, ok := tr.GetTask("agent-slow"); ok {
		t.Fatal("expected agent-slow NOT promoted before 10s")
	}
	clk.Advance(1 * time.Millisecond)
	slow, ok := tr.GetTask("agent-slow")
	if !ok || slow.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected agent-slow promoted at 10s, got ok=%v task=%+v", ok, slow)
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
