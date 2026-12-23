package external

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func TestPiBgTrack_ProtocolLinesEndToEndAndIsolationFromBashExecutionUpdate(t *testing.T) {
	dir := t.TempDir()
	fullLogPath := filepath.Join(dir, "pi-full.log")
	if err := os.WriteFile(fullLogPath, []byte("full archived line 1\nfull archived line 2\n"), 0o600); err != nil {
		t.Fatalf("write pi full log: %v", err)
	}

	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	sess := &piSession{
		events:            make(chan contracts.CanonicalEvent, 128),
		stopEmitCh:        make(chan struct{}),
		doneCh:            make(chan struct{}),
		cmdWaitDone:       make(chan struct{}),
		toolStartTimes:    make(map[string]time.Time),
		toolPartialOutput: make(map[string]string),
	}
	sess.bgTracker = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess-pi-e2e",
		WorkspaceRoot:   dir,
		SourceEngine:    "pi",
		Clock:           clk,
		AllowedLogRoots: []string{dir},
		OnTaskUpdated:   sess.emitBackgroundTaskUpdated,
		OnLogChunk:      sess.emitBackgroundTaskLogChunk,
		OnTimelineEvent: sess.emitBackgroundTaskEvent,
	})
	sess.bgAdapter = bgtrack.NewPiAdapter(sess.bgTracker)
	defer sess.bgTracker.Close()

	// 1. 用户 !cmd 的 bash_execution_update（使用 env.ID）绝不可混入 PiAdapter！
	sess.handleStdoutLine([]byte(`{"type":"bash_execution_update","id":"user-bang-99","delta":"manual shell output\n"}`))

	// 2. 智能体 bash 工具按 ToolCallID 归并、10s 晋升、接收 partialResult 快照并在结束时归档 fullOutputPath。
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_start","toolCallId":"tc-pi-1","toolName":"bash","args":{"command":"make test"}}`))
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_update","toolCallId":"tc-pi-1","toolName":"bash","partialResult":{"content":[{"type":"text","text":"step 1\n"}]}}`))
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_update","toolCallId":"tc-pi-1","toolName":"bash","partialResult":{"content":[{"type":"text","text":"step 1\nstep 2\n"}]}}`))
	clk.Advance(10 * time.Second)

	endFrame, _ := json.Marshal(map[string]any{
		"type":       "tool_execution_end",
		"toolCallId": "tc-pi-1",
		"toolName":   "bash",
		"isError":    false,
		"result": map[string]any{
			"content": []map[string]any{{"type": "text", "text": "truncated summary"}},
			"details": map[string]any{
				"fullOutputPath": fullLogPath,
				"exitCode":       0,
			},
		},
	})
	sess.handleStdoutLine(endFrame)

	// 3. 扩展状态槽 verdor-bg-task 透传定时任务。
	extStatusText, _ := json.Marshal(map[string]any{
		"id":       "pi-ext-sched-1",
		"title":    "Extension Timer",
		"status":   "scheduled",
		"category": "schedule",
		"output":   "timer registered",
		"schedule": map[string]any{
			"kind":       "cron",
			"expression": "*/15 * * * *",
			"prompt":     "run check",
			"recurring":  true,
		},
	})
	extFrame, _ := json.Marshal(map[string]any{
		"type":       "extension_ui_request",
		"id":         "ui-1",
		"method":     "setStatus",
		"statusKey":  "verdor-bg-task",
		"statusText": string(extStatusText),
	})
	sess.handleStdoutLine(extFrame)

	events := drainSessionEvents(sess.events)
	var (
		sawBashExited bool
		sawExtSched   bool
		sawExtEvent   bool
		logBuf        strings.Builder
	)
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventBackgroundTaskUpdated:
			if ev.BackgroundTask == nil {
				continue
			}
			if ev.BackgroundTask.ExternalTaskId == "user-bang-99" || ev.BackgroundTask.ToolCallId == "user-bang-99" {
				t.Fatalf("bash_execution_update env.ID must never enter bgtrack: %+v", ev.BackgroundTask)
			}
			if ev.BackgroundTask.ToolCallId == "tc-pi-1" &&
				ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_EXITED &&
				ev.BackgroundTask.HasExitCode && ev.BackgroundTask.ExitCode == 0 {
				sawBashExited = true
			}
			if ev.BackgroundTask.ExternalTaskId == "pi-ext-sched-1" &&
				ev.BackgroundTask.Category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER &&
				ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_SCHEDULED {
				sawExtSched = true
			}
		case contracts.CanonicalEventBackgroundTaskLogChunk:
			logBuf.Write(ev.BackgroundTaskLogChunk)
		case contracts.CanonicalEventBackgroundTaskEvent:
			if ev.BackgroundTaskEvent != nil && ev.BackgroundTaskEvent.Summary == "timer registered" {
				sawExtEvent = true
			}
		}
	}

	if !sawBashExited {
		t.Fatal("expected tc-pi-1 promoted and EXITED(0)")
	}
	if !sawExtSched || !sawExtEvent {
		t.Fatalf("expected verdor-bg-task extension schedule summary & timeline event, got sched=%v event=%v", sawExtSched, sawExtEvent)
	}
	gotLog := logBuf.String()
	if strings.Count(gotLog, "step 1\n") != 1 || !strings.Contains(gotLog, "step 2\n") || !strings.Contains(gotLog, "full archived line 2\n") {
		t.Fatalf("unexpected pi archived log: %q", gotLog)
	}
}

func TestPiBgTrack_PromoteAfterOptionHonored(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	cfg := &contracts.HarnessConfigEntry{
		Options: map[string]string{
			bgtrack.PromoteAfterOptionKey: "5000",
		},
	}
	sess := &piSession{
		events:            make(chan contracts.CanonicalEvent, 64),
		stopEmitCh:        make(chan struct{}),
		doneCh:            make(chan struct{}),
		cmdWaitDone:       make(chan struct{}),
		toolStartTimes:    make(map[string]time.Time),
		toolPartialOutput: make(map[string]string),
		bgPromoteAfter:    resolveBGTrackPromoteAfter(contracts.OpenSessionOptions{}, cfg),
		bgClock:           clk,
	}
	defer func() {
		if sess.bgTracker != nil {
			sess.bgTracker.Close()
		}
	}()

	// 经真实 handleStdoutLine -> ensureBgAdapter 懒初始化路径验证 bgPromoteAfter 生效。
	sess.handleStdoutLine([]byte(`{"type":"tool_execution_start","toolCallId":"tc-pi-5s","toolName":"bash","args":{"command":"cargo test"}}`))

	clk.Advance(4999 * time.Millisecond)
	if _, promoted := sess.bgTracker.GetTask("tc-pi-5s"); promoted {
		t.Fatal("expected pi bash command NOT promoted before configured 5000ms threshold")
	}

	clk.Advance(1 * time.Millisecond)
	snap, promoted := sess.bgTracker.GetTask("tc-pi-5s")
	if !promoted || snap.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected pi bash command promoted at 5000ms, got promoted=%v snap=%+v", promoted, snap)
	}
}
