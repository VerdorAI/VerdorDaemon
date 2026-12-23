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
	clk.Advance(12 * time.Second)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events for non-terminal/subagent tools, got %+v", rec.snapshot())
	}

	// 短命令 < 10s 静默销毁。
	ad.OnToolExecutionStart("tc-fast", "bash", json.RawMessage(`{"command":"pwd"}`))
	clk.Advance(5 * time.Second)
	ad.OnToolExecutionEnd("tc-fast", "bash", "/workspace/pi\n", nil, false)
	if len(rec.snapshot()) != 0 || clk.PendingTimers() != 0 {
		t.Fatalf("expected short bash dropped cleanly, events=%d timers=%d", len(rec.snapshot()), clk.PendingTimers())
	}

	// 长命令按 ToolCallID 归并、10s 晋升并对累计 partialResult 快照去重。
	ad.OnToolExecutionStart("tc-build", "powershell", json.RawMessage(`{"command":"cargo test"}`))
	ad.OnToolExecutionUpdate("tc-build", "powershell", "compiling a\n")
	ad.OnToolExecutionUpdate("tc-build", "powershell", "compiling a\ncompiling b\n")

	clk.Advance(9999 * time.Millisecond)
	if _, ok := tr.GetTask("tc-build"); ok {
		t.Fatal("expected tc-build NOT promoted before 10s")
	}
	clk.Advance(1 * time.Millisecond)
	task, ok := tr.GetTask("tc-build")
	if !ok || task.Status != corev1.TaskStatus_TASK_STATUS_RUNNING || task.ToolCallId != "tc-build" || task.Kind != "powershell" {
		t.Fatalf("expected tc-build promoted at 10s, got ok=%v task=%+v", ok, task)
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

func TestPiAdapter_FullOutputPathRequires10sPromotion(t *testing.T) {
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

	detailsJSON, _ := json.Marshal(map[string]any{
		"fullOutputPath": fullLogFile,
		"exitCode":       0,
	})

	// 1. 耗时不足 10s 的短命令即便溢出写入 details.fullOutputPath，也必须静默丢弃而不提前晋升。
	ad.OnToolExecutionStart("tc-large-short", "bash", json.RawMessage(`{"command":"cat huge.log"}`))
	clk.Advance(500 * time.Millisecond)
	ad.OnToolExecutionEnd("tc-large-short", "bash", "truncated preview...", detailsJSON, false)
	if _, ok := tr.GetTask("tc-large-short"); ok {
		t.Fatal("expected <10s bash with fullOutputPath NOT promoted")
	}
	if len(rec.snapshot()) != 0 || clk.PendingTimers() != 0 {
		t.Fatalf("expected 0 events and 0 pending timers for short large-output bash, events=%d timers=%d", len(rec.snapshot()), clk.PendingTimers())
	}

	// 2. 运行满 10s 晋升后的长命令在结束时安全归档 fullOutputPath 完整日志。
	ad.OnToolExecutionStart("tc-large-long", "bash", json.RawMessage(`{"command":"make verbose-build"}`))
	clk.Advance(10 * time.Second)
	ad.OnToolExecutionEnd("tc-large-long", "bash", "truncated preview...", detailsJSON, false)

	task, ok := tr.GetTask("tc-large-long")
	if !ok {
		t.Fatal("expected >=10s bash promoted and retained")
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

	// 3. 已晋升命令返回白名单外/路径穿越 fullOutputPath 时必须安全拒绝且不得泄露内容。
	ad.OnToolExecutionStart("tc-unsafe", "bash", json.RawMessage(`{"command":"cat secret"}`))
	clk.Advance(10 * time.Second)
	ad.OnToolExecutionEnd("tc-unsafe", "bash", "", json.RawMessage(`{"fullOutputPath":"/etc/passwd","exitCode":0}`), false)
	unsafeTask, ok := tr.GetTask("tc-unsafe")
	if !ok {
		t.Fatal("expected >=10s tc-unsafe promoted")
	}
	for _, ev := range rec.snapshot() {
		if ev.kind == "log" && ev.taskID == unsafeTask.TaskId {
			t.Fatalf("expected unsafe fullOutputPath rejected without emitting log chunks, got %q", string(ev.logChunk))
		}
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
