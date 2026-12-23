package bgtrack_test

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

type recordedEvent struct {
	kind     string // "task" | "log" | "timeline"
	task     *corev1.BackgroundTaskSummary
	taskID   string
	logChunk []byte
	event    *corev1.TaskTimelineEvent
}

type eventRecorder struct {
	mu     sync.Mutex
	events []recordedEvent
}

func (r *eventRecorder) onTask(task *corev1.BackgroundTaskSummary) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, recordedEvent{kind: "task", task: task, taskID: task.GetTaskId()})
}

func (r *eventRecorder) onLog(taskID string, chunk []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, recordedEvent{kind: "log", taskID: taskID, logChunk: bytes.Clone(chunk)})
}

func (r *eventRecorder) onTimeline(taskID string, ev *corev1.TaskTimelineEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, recordedEvent{kind: "timeline", taskID: taskID, event: ev})
}

func (r *eventRecorder) snapshot() []recordedEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedEvent, len(r.events))
	copy(out, r.events)
	return out
}

func newTestTracker(clk *bgtrack.FakeClock, rec *eventRecorder, roots ...string) *bgtrack.Tracker {
	return bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess_test_1",
		WorkspaceRoot:   "/workspace/demo",
		SourceEngine:    "antigravity",
		Clock:           clk,
		AllowedLogRoots: roots,
		OnTaskUpdated:   rec.onTask,
		OnLogChunk:      rec.onLog,
		OnTimelineEvent: rec.onTimeline,
	})
}

func TestTracker_ShortCommandUnder10s_ZeroEventsAndNoPendingTimer(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)
	defer tr.Close()

	taskID := tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-short",
		Command:    "git status",
		Title:      "Git status",
	})
	if taskID == "" {
		t.Fatal("expected non-empty taskID")
	}
	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected 1 pending timer, got %d", got)
	}

	clk.Advance(5 * time.Second)
	tr.AppendOutput("tc-short", []byte("On branch main\nnothing to commit\n"))

	clk.Advance(4999 * time.Millisecond) // 累计 9999ms，尚未触发晋升
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s threshold, got %d", len(rec.snapshot()))
	}

	exitZero := int32(0)
	tr.FinishCommand("tc-short", corev1.TaskStatus_TASK_STATUS_EXITED, &exitZero, "completed", true)

	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers after short command finished, got %d", got)
	}
	// 继续推进时间后绝不可误触发晋升。
	clk.Advance(20 * time.Second)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events for short command, got %+v", rec.snapshot())
	}
	if _, ok := tr.GetTask("tc-short"); ok {
		t.Fatal("expected short command slot to be destroyed")
	}
}

func TestTracker_SilentBlockingCommand_PromotesAt10s(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)
	defer tr.Close()

	taskID := tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-silent",
		Command:    "go test ./...",
		Title:      "Run tests",
	})
	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected 1 pending timer, got %d", got)
	}

	clk.Advance(9999 * time.Millisecond)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events at 9999ms, got %d", len(rec.snapshot()))
	}

	clk.Advance(1 * time.Millisecond) // 精准抵达 10000ms
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers after promotion, got %d", got)
	}

	events := rec.snapshot()
	if len(events) != 1 || events[0].kind != "task" {
		t.Fatalf("expected exactly 1 task_updated event, got %+v", events)
	}
	summary := events[0].task
	if summary.TaskId != taskID {
		t.Fatalf("taskID mismatch: got %q, want %q", summary.TaskId, taskID)
	}
	if summary.SessionId != "sess_test_1" || summary.WorkspaceRoot != "/workspace/demo" {
		t.Fatalf("unexpected session/workspace metadata: %+v", summary)
	}
	if summary.Scope != corev1.TaskScope_TASK_SCOPE_SESSION {
		t.Fatalf("expected TASK_SCOPE_SESSION, got %v", summary.Scope)
	}
	if summary.Category != corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND {
		t.Fatalf("expected EXTERNAL_ASYNC_COMMAND, got %v", summary.Category)
	}
	if summary.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM {
		t.Fatalf("expected ANSI_STREAM, got %v", summary.LogFormat)
	}
	if summary.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected RUNNING, got %v", summary.Status)
	}
	if summary.SourceEngine != "antigravity" {
		t.Fatalf("expected source_engine=antigravity, got %q", summary.SourceEngine)
	}
	caps := summary.GetCapabilities()
	if caps.GetCanWriteInput() || caps.GetCanResizeViewport() || caps.GetCanStopDirectly() || !caps.GetCanRequestAgentStop() {
		t.Fatalf("unexpected capabilities for active external task: %+v", caps)
	}
	if summary.UpdatedUnixMs != 1_700_000_010_000 {
		t.Fatalf("expected UpdatedUnixMs at exact 10s mark, got %d", summary.UpdatedUnixMs)
	}

	// 终态后必须清零全部能力位并记录退出码。
	exitCode := int32(2)
	clk.Advance(500 * time.Millisecond)
	tr.FinishCommand("tc-silent", corev1.TaskStatus_TASK_STATUS_EXITED, &exitCode, "exit_nonzero", true)
	events = rec.snapshot()
	if len(events) != 2 {
		t.Fatalf("expected 2 events after finish, got %d", len(events))
	}
	final := events[1].task
	if final.Status != corev1.TaskStatus_TASK_STATUS_EXITED || !final.HasExitCode || final.ExitCode != 2 {
		t.Fatalf("unexpected final status/exitCode: %+v", final)
	}
	if final.FinishedUnixMs != 1_700_000_010_500 || final.StatusReason != "exit_nonzero" {
		t.Fatalf("unexpected finish metadata: %+v", final)
	}
	fc := final.GetCapabilities()
	if fc.GetCanWriteInput() || fc.GetCanResizeViewport() || fc.GetCanStopDirectly() || fc.GetCanRequestAgentStop() {
		t.Fatalf("expected all capabilities false in terminal state, got %+v", fc)
	}
}

func TestTracker_PrePromoteOutputFlushedAtomicallyOnPromotion(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)
	defer tr.Close()

	taskID := tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-buf",
		Command:    "cargo build",
	})

	clk.Advance(500 * time.Millisecond)
	tr.AppendOutput("tc-buf", []byte("Compiling a v0.1.0\n"))
	clk.Advance(1000 * time.Millisecond)
	tr.AppendOutput("tc-buf", []byte("Compiling b v0.2.0\n"))
	clk.Advance(8499 * time.Millisecond) // 累计 9999ms
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s, got %d", len(rec.snapshot()))
	}

	clk.Advance(1 * time.Millisecond) // 抵达 10000ms
	events := rec.snapshot()
	if len(events) != 2 {
		t.Fatalf("expected 2 events (task_updated then log_chunk), got %d: %+v", len(events), events)
	}
	if events[0].kind != "task" || events[0].task.TaskId != taskID {
		t.Fatalf("expected first event to be task_updated for %q, got %+v", taskID, events[0])
	}
	if events[1].kind != "log" || events[1].taskID != taskID {
		t.Fatalf("expected second event to be log_chunk for %q, got %+v", taskID, events[1])
	}
	wantLog := "Compiling a v0.1.0\nCompiling b v0.2.0\n"
	if string(events[1].logChunk) != wantLog {
		t.Fatalf("pre-promote log mismatch: got %q, want %q", string(events[1].logChunk), wantLog)
	}
	if events[0].task.LogTruncated {
		t.Fatal("expected LogTruncated=false for output within 64 KiB")
	}
}

func TestTracker_PrePromoteBufferBounded64KiB(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:             "sess_cap",
		SourceEngine:          "pi",
		PrePromoteBufferBytes: 128,
		Clock:                 clk,
		OnTaskUpdated:         rec.onTask,
		OnLogChunk:            rec.onLog,
	})
	defer tr.Close()

	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-big", Command: "yes"})
	tr.AppendOutput("tc-big", bytes.Repeat([]byte("A"), 100))
	tr.AppendOutput("tc-big", bytes.Repeat([]byte("B"), 80))

	clk.Advance(10 * time.Second)
	events := rec.snapshot()
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if !events[0].task.LogTruncated {
		t.Fatal("expected LogTruncated=true when pre-promote output exceeded buffer limit")
	}
	if len(events[1].logChunk) != 128 {
		t.Fatalf("expected bounded 128 bytes, got %d", len(events[1].logChunk))
	}
	wantTail := string(bytes.Repeat([]byte("A"), 48)) + string(bytes.Repeat([]byte("B"), 80))
	if string(events[1].logChunk) != wantTail {
		t.Fatalf("expected latest tail retained, got %q", string(events[1].logChunk))
	}
}

func TestTracker_LocalPortDoesNotPromoteBefore10s_PreservesURLOnPromotion(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)
	defer tr.Close()

	// 1. 短命令偶发输出包含本地端口（如 rg/cat/curl），未满 10s 结束必须静默丢弃零事件。
	tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID:    "tc-short-url",
		Command:       "rg localhost:5173",
		InitialOutput: []byte("vite.config.ts: http://localhost:5173/\n"),
	})
	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected pending timer kept despite local URL in InitialOutput, got %d", got)
	}
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s despite URL in InitialOutput, got %+v", rec.snapshot())
	}
	clk.Advance(200 * time.Millisecond)
	exitZero := int32(0)
	tr.FinishCommand("tc-short-url", corev1.TaskStatus_TASK_STATUS_EXITED, &exitZero, "completed", true)
	if len(rec.snapshot()) != 0 || clk.PendingTimers() != 0 {
		t.Fatalf("expected short URL command dropped cleanly, events=%d timers=%d", len(rec.snapshot()), clk.PendingTimers())
	}

	// 2. 长时服务在 100ms 输出本地端口：未满 10s 前不提前晋升，满 10s 晋升时完整携带 DetectedLocalUrl 与首段日志。
	taskID := tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-vite",
		Command:    "pnpm dev",
	})

	clk.Advance(50 * time.Millisecond)
	tr.AppendOutput("tc-vite", []byte("VITE v6.0.0 ready in 45 ms\n"))
	clk.Advance(50 * time.Millisecond) // 累计 100ms
	tr.AppendOutput("tc-vite", []byte("\x1b[32m  ➜  Local:   \x1b[36mhttp://localhost:5173/\x1b[0m\n"))

	if got := clk.PendingTimers(); got != 1 {
		t.Fatalf("expected promotion timer still armed at 100ms, got %d", got)
	}
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s threshold on URL detection, got %+v", rec.snapshot())
	}

	clk.Advance(9899 * time.Millisecond) // 累计 9999ms
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events at 9999ms, got %+v", rec.snapshot())
	}

	clk.Advance(1 * time.Millisecond) // 抵达 10000ms
	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected promotion timer cleared at 10s, got %d", got)
	}
	events := rec.snapshot()
	if len(events) != 2 {
		t.Fatalf("expected task_updated + buffered log_chunk at 10s, got %d: %+v", len(events), events)
	}
	if events[0].kind != "task" || events[0].task.TaskId != taskID {
		t.Fatalf("unexpected first event: %+v", events[0])
	}
	if events[0].task.DetectedLocalUrl != "http://localhost:5173" {
		t.Fatalf("expected DetectedLocalUrl=http://localhost:5173, got %q", events[0].task.DetectedLocalUrl)
	}
	if events[1].kind != "log" || !strings.Contains(string(events[1].logChunk), "VITE v6.0.0") || !strings.Contains(string(events[1].logChunk), "localhost:5173") {
		t.Fatalf("expected full pre-promote output including port line, got %q", string(events[1].logChunk))
	}
}

func TestDetectLocalURLAndStripANSI(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{name: "vite ansi localhost", in: "\x1b[32m➜ Local:\x1b[0m \x1b[36mhttp://localhost:5173/\x1b[0m", want: "http://localhost:5173"},
		{name: "loopback ipv4 https", in: "Ready at https://127.0.0.1:3000/app.", want: "https://127.0.0.1:3000/app"},
		{name: "loopback ipv6", in: "Serving http://[::1]:8080", want: "http://[::1]:8080"},
		{name: "loopback ipv6 bracketed", in: "Open [http://[::1]:8080/] now", want: "http://[::1]:8080"},
		{name: "wildcard ipv6 url", in: "Listening on http://[::]:8000/", want: "http://localhost:8000"},
		{name: "wildcard ipv4 url", in: "Uvicorn running on http://0.0.0.0:8000 (Press CTRL+C)", want: "http://localhost:8000"},
		{name: "wildcard bare host port", in: "Serving HTTP on 0.0.0.0:8000", want: "http://localhost:8000"},
		{name: "ipv6 bare host port", in: "bound [::1]:9090", want: "http://[::1]:9090"},
		{name: "natural listening phrase", in: "Express server listening on port 3000", want: "http://localhost:3000"},
		{name: "natural colon port", in: "Dev server running on :4173", want: "http://localhost:4173"},
		{name: "osc title stripped", in: "\x1b]0;vite\x07http://127.0.0.1:5174", want: "http://127.0.0.1:5174"},
		{name: "reject remote domain", in: "Connected to https://api.example.com:8443/v1", want: ""},
		{name: "reject lan ip", in: "Network: http://192.168.1.42:5173/", want: ""},
		{name: "reject lookalike domain", in: "http://localhost.evil.com:3000", want: ""},
		{name: "reject zero port", in: "http://localhost:0", want: ""},
		{name: "reject out of range port", in: "http://localhost:70000 and http://localhost:999999", want: ""},
		{name: "reject port phrase out of range", in: "listening on port 65536", want: ""},
		{name: "reject bind failure error", in: "Error: listen tcp :3000: bind: address already in use", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := bgtrack.DetectLocalURL(tc.in); got != tc.want {
				t.Fatalf("DetectLocalURL(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}

	raw := "\x1b[1;31mhello\x1b[0m \x1b]8;;https://example.com\x1b\\link\x1b]8;;\x1b\\"
	if got := bgtrack.StripANSI(raw); got != "hello link" {
		t.Fatalf("StripANSI(%q) = %q, want %q", raw, got, "hello link")
	}
}

func TestTracker_SourceTierHighWaterMark_SuppressesDuplicates(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)
	defer tr.Close()

	// 场景 A：先注册 ACP 托管占位，再收到同 toolCallID 的低优先级工具旁路 -> 零重复事件、零定时器。
	tr.MarkACPManaged("tc-acp-1", "acp_term_1")
	tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-acp-1",
		Command:    "npm run dev",
		Immediate:  true,
		SourceTier: bgtrack.SourceToolObserved,
	})
	tr.AppendOutput("tc-acp-1", []byte("http://localhost:3000\n"))
	tr.UpsertImmediate(bgtrack.ImmediateTaskSpec{
		ToolCallID: "tc-acp-1",
		Title:      "should be suppressed",
		SourceTier: bgtrack.SourceProtocolNative,
	})
	tr.FinishCommand("tc-acp-1", corev1.TaskStatus_TASK_STATUS_EXITED, nil, "done", true)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected ACP-managed slot to suppress all lower-tier events, got %+v", rec.snapshot())
	}
	if clk.PendingTimers() != 0 {
		t.Fatalf("expected 0 pending timers for ACP-managed slot, got %d", clk.PendingTimers())
	}

	// 场景 B：先启动低优先级待晋升命令，在晋升前被 MarkACPManaged 接管 -> 立即撤定时器且不发任何事件。
	tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-acp-2",
		Command:    "sleep 10",
		SourceTier: bgtrack.SourceToolObserved,
	})
	if clk.PendingTimers() != 1 {
		t.Fatalf("expected 1 pending timer before ACP takeover, got %d", clk.PendingTimers())
	}
	tr.MarkACPManaged("tc-acp-2", "acp_term_2")
	if clk.PendingTimers() != 0 {
		t.Fatalf("expected pending timer cancelled on ACP takeover, got %d", clk.PendingTimers())
	}
	clk.Advance(15 * time.Second)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events after ACP takeover, got %+v", rec.snapshot())
	}

	// 场景 C：SourceProtocolNative 接管后，SourceToolObserved 不可覆写权威状态，仅补全缺失 ToolCallId / DetectedLocalUrl。
	nativeID := tr.UpsertImmediate(bgtrack.ImmediateTaskSpec{
		ExternalTaskID: "ext-native-1",
		Title:          "Claude native task",
		Status:         corev1.TaskStatus_TASK_STATUS_RUNNING,
		SourceTier:     bgtrack.SourceProtocolNative,
	})
	tr.UpsertImmediate(bgtrack.ImmediateTaskSpec{
		ExternalTaskID:   "ext-native-1",
		ToolCallID:       "tc-tool-1",
		Title:            "Lower tier overwritten title",
		Status:           corev1.TaskStatus_TASK_STATUS_FAILED,
		DetectedLocalURL: "http://localhost:8080",
		SourceTier:       bgtrack.SourceToolObserved,
	})
	got, ok := tr.GetTask(nativeID)
	if !ok {
		t.Fatal("expected native task present")
	}
	if got.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected native status preserved as RUNNING, got %v", got.Status)
	}
	if got.Title != "Claude native task" {
		t.Fatalf("expected native title preserved, got %q", got.Title)
	}
	if got.ToolCallId != "tc-tool-1" || got.DetectedLocalUrl != "http://localhost:8080" {
		t.Fatalf("expected supplemental fields merged, got ToolCallId=%q DetectedLocalUrl=%q", got.ToolCallId, got.DetectedLocalUrl)
	}
}

func TestSubagentIsolationFilters(t *testing.T) {
	subagentTools := []string{
		"Agent", "agent", "Task", "TASK",
		"invoke_subagent", "default_api:invoke_subagent",
		"spawn_agent", "collaboration.spawn_agent",
		"spawn_subsession", "mcp__verdor__spawn_subsession",
		"create_subagent", "Create_Subagent",
		"subagent", "sub_agent", "codebase_investigator",
	}
	for _, name := range subagentTools {
		if !bgtrack.IsSubagentToolName(name) {
			t.Errorf("IsSubagentToolName(%q) = false, want true", name)
		}
	}

	nonSubagentTools := []string{
		"", "Bash", "bash", "run_command", "manage_task",
		"schedule", "Monitor", "TaskStop", "TaskOutput", "CronCreate", "CronList",
	}
	for _, name := range nonSubagentTools {
		if bgtrack.IsSubagentToolName(name) {
			t.Errorf("IsSubagentToolName(%q) = true, want false", name)
		}
	}

	subagentTypes := []string{
		"local_agent", "LOCAL_AGENT", "remote_agent",
		"in_process_teammate", "subagent", "sub_agent",
	}
	for _, typ := range subagentTypes {
		if !bgtrack.IsSubagentTaskType(typ) {
			t.Errorf("IsSubagentTaskType(%q) = false, want true", typ)
		}
	}

	nonSubagentTypes := []string{"", "local_bash", "bash", "monitor", "cron", "schedule", "sleep"}
	for _, typ := range nonSubagentTypes {
		if bgtrack.IsSubagentTaskType(typ) {
			t.Errorf("IsSubagentTaskType(%q) = true, want false", typ)
		}
	}
}

func TestTracker_BindAlias_SnapshotDedup_InputMarker_TimelineAndReconcile(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)
	defer tr.Close()

	// 启动后立即通过 BindExternalID + PromoteNow 绑定外部 ID 并晋升。
	taskID := tr.StartPendingCommand(bgtrack.CommandStartSpec{
		ToolCallID: "tc-agy-1",
		Command:    "python server.py",
		Title:      "Backend server",
	})
	if !tr.BindExternalID("tc-agy-1", "agy_bg_42") {
		t.Fatal("expected BindExternalID to succeed")
	}
	if !tr.PromoteNow("agy_bg_42") {
		t.Fatal("expected PromoteNow via bound externalID to succeed")
	}

	// 验证周期快照重叠去重。
	tr.AppendDeduplicatedLogSnapshot("agy_bg_42", "line1\nline2\nline3\n")
	tr.AppendDeduplicatedLogSnapshot("agy_bg_42", "line1\nline2\nline3\n")        // 完全重复：零追加
	tr.AppendDeduplicatedLogSnapshot("agy_bg_42", "line2\nline3\nline4\nline5\n") // 后缀重叠：仅追加 line4\nline5\n
	tr.AppendDeduplicatedLogSnapshot("tc-agy-1", "line4\nline5\nline6\n")         // 用原 toolCallID 寻址同一槽：仅追加 line6\n

	// 验证智能体只读输入标记。
	tr.AppendAgentInputMarker("agy_bg_42", "yes\n")

	// 验证结构化时间线事件自动补齐 EventId 与 TimestampUnixMs。
	clk.Advance(250 * time.Millisecond)
	tr.AppendTimelineEvent("agy_bg_42", &corev1.TaskTimelineEvent{
		Kind:    "status_poll",
		Summary: "Polled running task",
	})

	var combinedLog strings.Builder
	var timelineEvents []*corev1.TaskTimelineEvent
	for _, ev := range rec.snapshot() {
		switch ev.kind {
		case "log":
			if ev.taskID != taskID {
				t.Fatalf("log event taskID=%q, want %q", ev.taskID, taskID)
			}
			combinedLog.Write(ev.logChunk)
		case "timeline":
			if ev.taskID != taskID {
				t.Fatalf("timeline event taskID=%q, want %q", ev.taskID, taskID)
			}
			timelineEvents = append(timelineEvents, ev.event)
		}
	}

	wantLog := "line1\nline2\nline3\nline4\nline5\nline6\n\r\n[智能体输入] yes\r\n"
	if combinedLog.String() != wantLog {
		t.Fatalf("combined deduplicated log mismatch:\ngot:  %q\nwant: %q", combinedLog.String(), wantLog)
	}
	if len(timelineEvents) != 1 {
		t.Fatalf("expected 1 timeline event, got %d", len(timelineEvents))
	}
	if timelineEvents[0].EventId == "" || timelineEvents[0].TimestampUnixMs != 1_700_000_000_250 {
		t.Fatalf("expected auto-populated EventId and TimestampUnixMs, got %+v", timelineEvents[0])
	}

	// 新建一个定时任务，随后通过 ReconcileMissingExternalTasks 验证缺失任务被自动收敛。
	schedID := tr.UpsertImmediate(bgtrack.ImmediateTaskSpec{
		ExternalTaskID: "sched_99",
		Title:          "Check CI every 5m",
		ScheduleMeta: &corev1.TaskScheduleMeta{
			Kind:       "cron",
			Expression: "*/5 * * * *",
			Recurring:  true,
		},
	})
	schedSnap, ok := tr.GetTask(schedID)
	if !ok {
		t.Fatal("expected schedule task present")
	}
	if schedSnap.Category != corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER ||
		schedSnap.LogFormat != corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE ||
		schedSnap.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("unexpected schedule task defaults: %+v", schedSnap)
	}

	// 对账：仅保留 sched_99，缺失的 agy_bg_42 应收敛为 CANCELLED。
	reconciled := tr.ReconcileMissingExternalTasks(
		map[string]struct{}{"sched_99": {}},
		corev1.TaskStatus_TASK_STATUS_CANCELLED,
		"missing_from_list",
	)
	if reconciled != 1 {
		t.Fatalf("expected 1 reconciled task, got %d", reconciled)
	}
	afterCmd, ok := tr.GetTask("agy_bg_42")
	if !ok || afterCmd.Status != corev1.TaskStatus_TASK_STATUS_CANCELLED || afterCmd.StatusReason != "missing_from_list" {
		t.Fatalf("expected agy_bg_42 reconciled to CANCELLED, got %+v", afterCmd)
	}
	afterSched, ok := tr.GetTask("sched_99")
	if !ok || afterSched.Status != corev1.TaskStatus_TASK_STATUS_SCHEDULED {
		t.Fatalf("expected sched_99 to remain SCHEDULED, got %+v", afterSched)
	}
}

func TestTracker_CloseStopsAllPendingTimersAndBlocksFutureCallbacks(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)

	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-1", Command: "sleep 10"})
	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-2", Command: "sleep 20"})
	if got := clk.PendingTimers(); got != 2 {
		t.Fatalf("expected 2 pending timers, got %d", got)
	}

	tr.Close()
	tr.Close() // 验证幂等关闭

	if got := clk.PendingTimers(); got != 0 {
		t.Fatalf("expected 0 pending timers immediately after Close, got %d", got)
	}

	// 推进虚拟时间并在关闭后调用写入接口均不得触发回调。
	clk.Advance(30 * time.Second)
	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-3", Command: "echo hi", Immediate: true})
	tr.UpsertImmediate(bgtrack.ImmediateTaskSpec{ExternalTaskID: "late", Title: "ignored"})
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 callbacks after Close, got %+v", rec.snapshot())
	}
}

func TestTracker_TailExternalLogFileDoesNotAutoPromoteAndCapsOffset(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "claude-task.output")
	if err := os.WriteFile(logPath, []byte("step 1\n"), 0o600); err != nil {
		t.Fatalf("write initial log: %v", err)
	}

	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec, dir)
	defer tr.Close()

	// 未晋升槽调用 TailExternalLogFile 仅暂存至预晋升缓冲，绝不提前绕过 10s 门禁。
	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-tail", Command: "long job"})
	n, err := tr.TailExternalLogFile("tc-tail", logPath)
	if err != nil || n != len("step 1\n") {
		t.Fatalf("first tail got (%d, %v), want (%d, nil)", n, err, len("step 1\n"))
	}
	if clk.PendingTimers() != 1 {
		t.Fatalf("expected pending timer kept when tailing unpromoted slot, got %d", clk.PendingTimers())
	}
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s threshold after tailing unpromoted slot, got %+v", rec.snapshot())
	}

	// 满 10s 后晋升并原子刷出之前暂存的外部日志内容。
	clk.Advance(10 * time.Second)
	if clk.PendingTimers() != 0 {
		t.Fatalf("expected timer cleared after 10s promotion, got %d", clk.PendingTimers())
	}

	// 追加日志并二次增量读取，仅注入新增部分。
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	_, _ = f.WriteString("step 2 http://127.0.0.1:8787\n")
	_ = f.Close()

	n2, err := tr.TailExternalLogFile("tc-tail", logPath)
	if err != nil || n2 != len("step 2 http://127.0.0.1:8787\n") {
		t.Fatalf("second tail got (%d, %v)", n2, err)
	}

	snap, ok := tr.GetTask("tc-tail")
	if !ok || snap.DetectedLocalUrl != "http://127.0.0.1:8787" {
		t.Fatalf("expected detected URL updated from external log, got %+v", snap)
	}

	var combined strings.Builder
	for _, ev := range rec.snapshot() {
		if ev.kind == "log" && ev.taskID == snap.TaskId {
			combined.Write(ev.logChunk)
		}
	}
	if combined.String() != "step 1\nstep 2 http://127.0.0.1:8787\n" {
		t.Fatalf("unexpected combined tailed log: %q", combined.String())
	}
}

func TestTracker_PrePromoteTimelineEventsBufferedAndFlushedOn10s(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	rec := &eventRecorder{}
	tr := newTestTracker(clk, rec)
	defer tr.Close()

	// 1. 短命令在 10s 内记录的时间线事件须随槽位静默丢弃。
	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-short-ev", Command: "quick"})
	clk.Advance(2 * time.Second)
	tr.AppendTimelineEvent("tc-short-ev", &corev1.TaskTimelineEvent{Kind: "interaction", Summary: "ignored"})
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before promotion, got %+v", rec.snapshot())
	}
	tr.FinishCommand("tc-short-ev", corev1.TaskStatus_TASK_STATUS_EXITED, nil, "completed", true)
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected short command timeline event discarded, got %+v", rec.snapshot())
	}

	// 2. 长命令在 10s 前记录的时间线事件须在满 10s 晋升时按原始时间戳与顺序补发。
	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-long-ev", Command: "long"})
	clk.Advance(3 * time.Second)
	tr.AppendOutput("tc-long-ev", []byte("booting\n"))
	tr.AppendTimelineEvent("tc-long-ev", &corev1.TaskTimelineEvent{Kind: "interaction", Summary: "sent status"})
	if len(rec.snapshot()) != 0 {
		t.Fatalf("expected 0 events before 10s, got %+v", rec.snapshot())
	}

	clk.Advance(7 * time.Second)
	events := rec.snapshot()
	if len(events) != 3 {
		t.Fatalf("expected 3 events (task, log, timeline), got %d: %+v", len(events), events)
	}
	if events[0].kind != "task" || events[1].kind != "log" || events[2].kind != "timeline" {
		t.Fatalf("unexpected event order: %+v", events)
	}
	if events[2].event.GetKind() != "interaction" || events[2].event.GetTimestampUnixMs() != 1_700_000_005_000 {
		t.Fatalf("expected buffered timeline event preserving original timestamp, got %+v", events[2].event)
	}
}

func TestParsePromoteAfterAndMakeTaskID(t *testing.T) {
	if bgtrack.DefaultPromoteAfter != 10*time.Second {
		t.Fatalf("DefaultPromoteAfter = %v, want 10s", bgtrack.DefaultPromoteAfter)
	}
	if got := bgtrack.ParsePromoteAfter(nil); got != bgtrack.DefaultPromoteAfter {
		t.Fatalf("nil opts = %v, want %v", got, bgtrack.DefaultPromoteAfter)
	}
	if got := bgtrack.ParsePromoteAfter(map[string]string{bgtrack.PromoteAfterOptionKey: "200"}); got != bgtrack.MinPromoteAfter {
		t.Fatalf("low value should clamp to %v, got %v", bgtrack.MinPromoteAfter, got)
	}
	if got := bgtrack.ParsePromoteAfter(map[string]string{bgtrack.PromoteAfterOptionKey: "99999"}); got != bgtrack.MaxPromoteAfter {
		t.Fatalf("high value should clamp to %v, got %v", bgtrack.MaxPromoteAfter, got)
	}
	if got := bgtrack.ParsePromoteAfter(map[string]string{bgtrack.PromoteAfterOptionKey: "5000"}); got != 5*time.Second {
		t.Fatalf("valid 5000ms = %v, want 5s", got)
	}
	if got := bgtrack.ParsePromoteAfter(map[string]string{bgtrack.PromoteAfterOptionKey: "not-a-number"}); got != bgtrack.DefaultPromoteAfter {
		t.Fatalf("invalid value = %v, want %v", got, bgtrack.DefaultPromoteAfter)
	}

	id1 := bgtrack.MakeTaskID("Claude_Code", "tool/with spaces:123")
	id2 := bgtrack.MakeTaskID("claude-code", "tool/with spaces:123")
	if id1 != id2 {
		t.Fatalf("expected deterministic normalized MakeTaskID, got %q vs %q", id1, id2)
	}
	validID := regexp.MustCompile(`^[a-zA-Z0-9_-]{8,64}$`)
	if !validID.MatchString(id1) {
		t.Fatalf("MakeTaskID produced unsafe filename id %q", id1)
	}
}

func TestTracker_CallbacksInvokedOutsideLock_NoDeadlockOnReentry(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	var tr *bgtrack.Tracker
	reentered := false
	tr = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:    "sess_reentry",
		SourceEngine: "codex",
		Clock:        clk,
		OnTaskUpdated: func(task *corev1.BackgroundTaskSummary) {
			// 在回调内部安全重入 Tracker 读接口与 FakeClock，若持锁回调必立即死锁。
			if got, ok := tr.GetTask(task.TaskId); ok && got.TaskId == task.TaskId {
				_ = clk.NowUnixMs()
				reentered = true
			}
		},
	})
	defer tr.Close()

	tr.StartPendingCommand(bgtrack.CommandStartSpec{ToolCallID: "tc-reentry", Command: "build"})
	clk.Advance(10 * time.Second)
	if !reentered {
		t.Fatal("expected callback to execute and reenter Tracker without deadlock")
	}
}
