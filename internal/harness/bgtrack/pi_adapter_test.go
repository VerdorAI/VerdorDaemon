package bgtrack_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func newPiTestTracker(clk *bgtrack.FakeClock, rec *eventRecorder, roots ...string) (*bgtrack.Tracker, *bgtrack.PiAdapter) {
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess_pi_1",
		WorkspaceRoot:   "/workspace/pi",
		SourceEngine:    "pi",
		Clock:           clk,
		AllowedLogRoots: roots,
		OnTaskUpdated:   rec.onTask,
		OnLogChunk:      rec.onLog,
		OnTimelineEvent: rec.onTimeline,
	})
	return tr, bgtrack.NewPiAdapter(tr)
}

func TestPiAdapter_ToolCallIDPromotionAndPartialSnapshotDedup(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newPiTestTracker(clk, rec)
	defer tr.Close()

	// 非终端工具与子代理工具必须被忽略。
	ad.OnToolExecutionStart("tc-read", "read", json.RawMessage(`{"path":"main.go"}`))
	ad.OnToolExecutionStart("tc-sub", "invoke_subagent", json.RawMessage(`{"prompt":"check"}`))
	clk.Advance(5 * time.Second)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events for non-terminal/subagent tools, got %+v", rec.snapshot())
	}

	// 短命令 < 3s 静默销毁。
	ad.OnToolExecutionStart("tc-fast", "bash", json.RawMessage(`{"command":"pwd"}`))
	clk.Advance(1 * time.Second)
	ad.OnToolExecutionEnd("tc-fast", "bash", "/workspace/pi\n", nil, false)
	if len(rec.snapshot()) != 0 || clk.PendingTimers() != 0 {
		t.Fatalf("expected short bash dropped cleanly, events=%d timers=%d", len(rec.snapshot()), clk.PendingTimers())
	}

	// 长命令按 ToolCallID 归并、3s 晋升并对累计 partialResult 快照去重。
	ad.OnToolExecutionStart("tc-build", "powershell", json.RawMessage(`{"command":"cargo test"}`))
	ad.OnToolExecutionUpdate("tc-build", "powershell", "compiling a\n")
	ad.OnToolExecutionUpdate("tc-build", "powershell", "compiling a\ncompiling b\n")

	clk.Advance(3 * time.Second)
	task, ok := tr.GetTask("tc-build")
	if !ok || task.Status != corev1.TaskStatus_TASK_STATUS_RUNNING || task.ToolCallId != "tc-build" || task.Kind != "powershell" {
		t.Fatalf("expected tc-build promoted at 3s, got ok=%v task=%+v", ok, task)
	}

	ad.OnToolExecutionEnd("tc-build", "powershell", "compiling a\ncompiling b\ntest result: ok\n", json.RawMessage(`{"exitCode":0}`), false)
	task, _ = tr.GetTask("tc-build")
	if task.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !task.HasExitCode || task.ExitCode != 0 {
		t.Fatalf("expected EXITED(0), got %+v", task)
	}

	var allLog strings.Builder
	for _, ev := range rec.snapshot() {
		if ev.kind == "log" {
			allLog.Write(ev.logChunk)
		}
	}
	want := "compiling a\ncompiling b\ntest result: ok\n"
	if allLog.String() != want {
		t.Fatalf("deduplicated log mismatch:\ngot:  %q\nwant: %q", allLog.String(), want)
	}
}

func TestPiAdapter_FullOutputPathSafeArchiveAndPromotion(t *testing.T) {
	allowedDir := t.TempDir()
	fullLogFile := filepath.Join(allowedDir, "pi-bash-full.log")
	fullContent := "line 1\nline 2\ncomplete full output archived\n"
	if err := os.WriteFile(fullLogFile, []byte(fullContent), 0o600); err != nil {
		t.Fatalf("write full log file: %v", err)
	}

	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newPiTestTracker(clk, rec, allowedDir)
	defer tr.Close()

	// 即使耗时不足 3s，返回合法 details.fullOutputPath 仍触发安全归档并自动晋升。
	ad.OnToolExecutionStart("tc-large", "bash", json.RawMessage(`{"command":"cat huge.log"}`))
	clk.Advance(500 * time.Millisecond)
	detailsJSON, _ := json.Marshal(map[string]any{
		"fullOutputPath": fullLogFile,
		"exitCode":       0,
	})
	ad.OnToolExecutionEnd("tc-large", "bash", "truncated preview...", detailsJSON, false)

	task, ok := tr.GetTask("tc-large")
	if !ok {
		t.Fatal("expected tc-large promoted upon archiving fullOutputPath")
	}
	if task.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !task.HasExitCode || task.ExitCode != 0 {
		t.Fatalf("unexpected final state: %+v", task)
	}

	var archived strings.Builder
	for _, ev := range rec.snapshot() {
		if ev.kind == "log" && ev.taskID == task.TaskId {
			archived.Write(ev.logChunk)
		}
	}
	if archived.String() != fullContent {
		t.Fatalf("expected archived full log %q, got %q", fullContent, archived.String())
	}

	// 路径穿越 / 白名单外 fullOutputPath 必须被安全拒绝且不得泄露内容。
	beforeUnsafe := len(rec.snapshot())
	ad.OnToolExecutionStart("tc-unsafe", "bash", json.RawMessage(`{"command":"cat secret"}`))
	ad.OnToolExecutionEnd("tc-unsafe", "bash", "", json.RawMessage(`{"fullOutputPath":"/etc/passwd","exitCode":0}`), false)
	if len(rec.snapshot()) != beforeUnsafe {
		t.Fatalf("expected unsafe fullOutputPath rejected without emitting events, got %d new events", len(rec.snapshot())-beforeUnsafe)
	}
}

func TestPiAdapter_ExtensionBgTaskStatusSlot(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr, ad := newPiTestTracker(clk, rec)
	defer tr.Close()

	// 1. 异步后台命令状态槽。
	ad.OnExtensionBgTaskStatus(`{"id":"ext-dev","title":"Ext Dev Server","command":"pnpm dev","status":"running","output":"starting...\n"}`)
	dev, ok := tr.GetTask("ext-dev")
	if !ok || dev.Category != corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND ||
		dev.Status != corev1.TaskStatus_TASK_STATUS_RUNNING ||
		dev.SourceEngine != "pi" {
		t.Fatalf("unexpected extension async task: ok=%v task=%+v", ok, dev)
	}

	// 2. 定时调度状态槽。
	ad.OnExtensionBgTaskStatus(`{
		"id": "ext-cron-1",
		"title": "Hourly health check",
		"status": "scheduled",
		"category": "schedule",
		"output": "next tick armed",
		"schedule": {
			"kind": "cron",
			"expression": "0 * * * *",
			"prompt": "check health",
			"recurring": true,
			"nextFireUnixMs": 1700003600000
		}
	}`)
	sched, ok := tr.GetTask("ext-cron-1")
	if !ok || sched.Category != corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER ||
		sched.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE ||
		sched.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED ||
		sched.ScheduleMeta == nil || sched.ScheduleMeta.Expression != "0 * * * *" {
		t.Fatalf("unexpected extension schedule task: ok=%v task=%+v", ok, sched)
	}

	// 3. 畸形或缺失 ID 的载荷静默忽略。
	beforeInvalid := len(rec.snapshot())
	ad.OnExtensionBgTaskStatus(`not-json`)
	ad.OnExtensionBgTaskStatus(`{"title":"missing id"}`)
	if len(rec.snapshot()) != beforeInvalid {
		t.Fatalf("expected invalid extension payloads ignored")
	}
}
