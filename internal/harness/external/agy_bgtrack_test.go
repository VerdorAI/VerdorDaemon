package external

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func drainCanonicalEvents(ch <-chan contracts.CanonicalEvent) []contracts.CanonicalEvent {
	var out []contracts.CanonicalEvent
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				return out
			}
			out = append(out, ev)
		default:
			return out
		}
	}
}

func TestAgyBgTrack_StreamJSONRunManageAndSchedule(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	sess := &antigravityStreamSession{
		sessionID:     "sess-agy-stream-bg",
		workspaceRoot: "/workspace/verdor",
		effectiveCWD:  "/workspace/verdor",
		events:        make(chan contracts.CanonicalEvent, 64),
		toolCallNames: make(map[string]string),
		closedCh:      make(chan struct{}),
		eventsClosed:  make(chan struct{}),
	}
	sess.initBGTracker(3*time.Second, clk)
	defer sess.closeBGTracker()

	feed := func(frame map[string]any) {
		raw, err := json.Marshal(frame)
		if err != nil {
			t.Fatalf("marshal frame: %v", err)
		}
		sess.handleNDJSONLine(raw)
	}

	// 1. 短同步 run_command（<3s）不发射后台任务事件。
	feed(map[string]any{
		"type":         "tool_use",
		"tool_call_id": "tc-quick",
		"tool_name":    "run_command",
		"input":        map[string]any{"CommandLine": "git status"},
	})
	clk.Advance(1 * time.Second)
	feed(map[string]any{
		"type":         "tool_result",
		"tool_call_id": "tc-quick",
		"output":       "Command exited with code 0",
	})
	for _, ev := range drainCanonicalEvents(sess.events) {
		if ev.Kind == contracts.CanonicalEventBackgroundTaskUpdated ||
			ev.Kind == contracts.CanonicalEventBackgroundTaskLogChunk ||
			ev.Kind == contracts.CanonicalEventBackgroundTaskEvent {
			t.Fatalf("unexpected background event for <3s command: %+v", ev)
		}
	}

	// 2. 守护进程 run_command + manage_task（send_input / status / kill）。
	feed(map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"content": []map[string]any{
				{
					"type": "tool_use",
					"id":   "tc-dev",
					"name": "default_api:run_command",
					"input": map[string]any{
						"CommandLine": "pnpm dev",
						"IsDaemon":    true,
						"toolSummary": "启动开发服务",
					},
				},
			},
		},
	})
	feed(map[string]any{
		"type":         "tool_result",
		"tool_call_id": "tc-dev",
		"output":       "Background task started. TaskId: agy-task-dev\nLocal: http://localhost:5173",
	})

	feed(map[string]any{
		"type":         "tool_use",
		"tool_call_id": "tc-in",
		"tool_name":    "manage_task",
		"input":        map[string]any{"Action": "send_input", "TaskId": "agy-task-dev", "Input": "r\n"},
	})
	feed(map[string]any{
		"type":         "tool_result",
		"tool_call_id": "tc-in",
		"output":       "sent",
	})

	feed(map[string]any{
		"type":         "tool_use",
		"tool_call_id": "tc-st-1",
		"tool_name":    "manage_task",
		"input":        map[string]any{"Action": "status", "TaskId": "agy-task-dev"},
	})
	feed(map[string]any{
		"type":         "tool_result",
		"tool_call_id": "tc-st-1",
		"output":       "rebuilt chunk 1\n",
	})

	feed(map[string]any{
		"type":         "tool_use",
		"tool_call_id": "tc-kill",
		"tool_name":    "manage_task",
		"input":        map[string]any{"Action": "kill", "TaskId": "agy-task-dev"},
	})
	feed(map[string]any{
		"type":         "tool_result",
		"tool_call_id": "tc-kill",
		"output":       "killed agy-task-dev",
	})

	// 3. schedule（CronExpression）。
	feed(map[string]any{
		"type":         "tool_use",
		"tool_call_id": "tc-cron",
		"tool_name":    "default_api:schedule",
		"input": map[string]any{
			"CronExpression": "*/5 * * * *",
			"Prompt":         "检查流水线状态",
			"IsDaemon":       true,
		},
	})
	feed(map[string]any{
		"type":         "tool_result",
		"tool_call_id": "tc-cron",
		"output":       "TaskId: agy-cron-1",
	})

	// 4. 子代理工具严禁进入后台任务事件流。
	feed(map[string]any{
		"type":         "tool_use",
		"tool_call_id": "tc-sub",
		"tool_name":    "invoke_subagent",
		"input":        map[string]any{"Prompt": "inspect repo"},
	})
	feed(map[string]any{
		"type":         "tool_result",
		"tool_call_id": "tc-sub",
		"output":       "TaskId: sub-ignored",
	})

	events := drainCanonicalEvents(sess.events)
	var (
		sawDevRunning   bool
		sawDevCancelled bool
		sawDevURL       bool
		sawInputMarker  bool
		sawStatusChunk  bool
		sawCancelEv     bool
		sawCronSummary  bool
		sawCronEvents   int
		sawSubagentTask bool
	)
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventBackgroundTaskUpdated:
			task := ev.BackgroundTask
			if task == nil {
				continue
			}
			if task.ToolCallId == "tc-sub" || task.ExternalTaskId == "sub-ignored" {
				sawSubagentTask = true
			}
			if task.ToolCallId == "tc-dev" {
				if task.Status == corev1.TaskStatus_TASK_STATUS_RUNNING {
					sawDevRunning = true
				}
				if task.Status == corev1.TaskStatus_TASK_STATUS_CANCELLED {
					sawDevCancelled = true
				}
				if task.DetectedLocalUrl == "http://localhost:5173" {
					sawDevURL = true
				}
				if task.GetCapabilities().GetCanWriteInput() || task.GetCapabilities().GetCanResizeViewport() || task.GetCapabilities().GetCanStopDirectly() {
					t.Fatalf("external task must enforce read-only capabilities: %+v", task.GetCapabilities())
				}
			}
			if task.ToolCallId == "tc-cron" &&
				task.Category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER &&
				task.LogFormat == corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE &&
				task.Status == corev1.TaskStatus_TASK_STATUS_SCHEDULED {
				sawCronSummary = true
			}
		case contracts.CanonicalEventBackgroundTaskLogChunk:
			chunk := string(ev.BackgroundTaskLogChunk)
			if strings.Contains(chunk, "[智能体输入] r") {
				sawInputMarker = true
			}
			if strings.Contains(chunk, "rebuilt chunk 1") {
				sawStatusChunk = true
			}
		case contracts.CanonicalEventBackgroundTaskEvent:
			if ev.BackgroundTaskEvent == nil {
				continue
			}
			if ev.BackgroundTaskEvent.GetKind() == "cancelled" {
				sawCancelEv = true
			}
			if ev.BackgroundTaskEvent.GetKind() == "scheduled" || ev.BackgroundTaskEvent.GetKind() == "confirmed" {
				sawCronEvents++
			}
		}
	}

	if sawSubagentTask {
		t.Fatal("subagent tool must never emit background task updates")
	}
	if !sawDevRunning || !sawDevCancelled || !sawDevURL || !sawInputMarker || !sawStatusChunk || !sawCancelEv || !sawCronSummary || sawCronEvents < 2 {
		t.Fatalf("missing expected stream-json bgtrack events: running=%v cancelled=%v url=%v input=%v status=%v cancelEv=%v cron=%v cronEvs=%d",
			sawDevRunning, sawDevCancelled, sawDevURL, sawInputMarker, sawStatusChunk, sawCancelEv, sawCronSummary, sawCronEvents)
	}
}

func TestAgyBgTrack_ACPSessionAdapterPromotionAndSchedule(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	wsDir := t.TempDir()
	sess := &acpSession{
		sessionID:             "sess-agy-acp-bg",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID:            "antigravity",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		externalSessionID:     "acp-agy-1",
		events:                make(chan contracts.CanonicalEvent, 64),
		toolCalls:             make(map[string]*trackedToolCall),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	sess.initBGTracker(3*time.Second, clk)
	defer sess.closeBGTracker()
	handler := &acpClientHandler{sess: sess}

	runCmdName := "default_api:run_command"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-agy-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "acp-tc-1",
				Name:       &runCmdName,
				Title:      "Build project",
				Kind:       acp.ToolKindExecute,
				RawInput:   json.RawMessage(`{"CommandLine":"go build ./...","toolSummary":"编译项目"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(run_command start) failed: %v", err)
	}

	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-agy-1",
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "acp-tc-1",
				RawOutput:  acp.PatchSet(json.RawMessage(`"compiling...\n"`)),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(run_command delta) failed: %v", err)
	}

	// 推进 3s 触发晋升。
	clk.Advance(3 * time.Second)

	schedName := "default_api:schedule"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-agy-1",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "acp-tc-sched",
				Name:       &schedName,
				Title:      "Schedule reminder",
				RawInput:   json.RawMessage(`{"DurationSeconds":45,"Prompt":"Check build result"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(schedule start) failed: %v", err)
	}

	events := drainCanonicalEvents(sess.events)
	sawBuildPromoted, sawBuildLog, sawSchedTask, sawSchedEvent := false, false, false, false
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventBackgroundTaskUpdated:
			if ev.BackgroundTask.GetToolCallId() == "acp-tc-1" && ev.BackgroundTask.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING {
				sawBuildPromoted = true
			}
			if ev.BackgroundTask.GetToolCallId() == "acp-tc-sched" && ev.BackgroundTask.GetCategory() == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
				sawSchedTask = true
			}
		case contracts.CanonicalEventBackgroundTaskLogChunk:
			if strings.Contains(string(ev.BackgroundTaskLogChunk), "compiling...") {
				sawBuildLog = true
			}
		case contracts.CanonicalEventBackgroundTaskEvent:
			if ev.BackgroundTaskEvent.GetKind() == "scheduled" {
				sawSchedEvent = true
			}
		}
	}
	if !sawBuildPromoted || !sawBuildLog || !sawSchedTask || !sawSchedEvent {
		t.Fatalf("missing ACP Antigravity bgtrack events: promoted=%v log=%v sched=%v schedEv=%v",
			sawBuildPromoted, sawBuildLog, sawSchedTask, sawSchedEvent)
	}
}

func TestAgyBgTrack_NoticeWakeupAndSessionCloseCleanup(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	wsDir := t.TempDir()
	sess := &acpSession{
		sessionID:             "sess-agy-acp-wake",
		kind:                  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		providerID:            "antigravity",
		workspaceRoot:         wsDir,
		effectiveCWD:          wsDir,
		allowedPaths:          []string{wsDir},
		externalSessionID:     "acp-agy-wake",
		events:                make(chan contracts.CanonicalEvent, 64),
		toolCalls:             make(map[string]*trackedToolCall),
		managedTerminals:      make(map[string]struct{}),
		terminalSessionOwners: make(map[string]string),
		closedCh:              make(chan struct{}),
		eventsClosed:          make(chan struct{}),
	}
	sess.initBGTracker(3*time.Second, clk)
	handler := &acpClientHandler{sess: sess}

	schedName := "default_api:schedule"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-agy-wake",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "acp-tc-wake-1",
				Name:       &schedName,
				Title:      "Schedule reminder",
				RawInput:   json.RawMessage(`{"DurationSeconds":30,"Prompt":"Check deployment"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(schedule) failed: %v", err)
	}
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-agy-wake",
		Update: acp.SessionUpdate{
			ToolCallUpdate: &acp.SessionToolCallUpdate{
				ToolCallId: "acp-tc-wake-1",
				Status:     acp.PatchSet(acp.ToolCallStatusCompleted),
				RawOutput:  acp.PatchSet(json.RawMessage(`"Scheduled. TaskId: timer-wake-1"`)),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(schedule end) failed: %v", err)
	}
	if clk.PendingTimers() != 1 || !sess.bgTracker.HasActiveTasks() {
		t.Fatalf("expected 1 active schedule timer, timers=%d active=%v", clk.PendingTimers(), sess.bgTracker.HasActiveTasks())
	}

	// 提前收到 ACP Notice 定时唤醒通知：幂等触发 OnScheduleFired 并清理挂起定时器。
	desc := "Timer fired for task_id=timer-wake-1"
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-agy-wake",
		Update: acp.SessionUpdate{
			Notice: &acp.SessionUpdateNotice{
				Title:       "Scheduled Timer",
				Description: &desc,
				Severity:    acp.NoticeSeverityInfo,
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(Notice) failed: %v", err)
	}

	snap, ok := sess.bgTracker.GetTask("timer-wake-1")
	if !ok || snap.Status != corev1.TaskStatus_TASK_STATUS_EXITED || snap.GetScheduleMeta().GetFireCount() != 1 {
		t.Fatalf("expected EXITED(FireCount=1) after wake Notice, got ok=%v snap=%+v", ok, snap)
	}
	if clk.PendingTimers() != 0 || sess.bgTracker.HasActiveTasks() {
		t.Fatalf("expected 0 pending timers and no active tasks after wake Notice, timers=%d active=%v", clk.PendingTimers(), sess.bgTracker.HasActiveTasks())
	}

	// 再建一个未到期的定时器并关闭会话，确认 closeBGTracker 零泄漏清理定时器。
	if err := handler.SessionUpdate(context.Background(), acp.SessionNotification{
		SessionId: "acp-agy-wake",
		Update: acp.SessionUpdate{
			ToolCall: &acp.SessionUpdateToolCall{
				ToolCallId: "acp-tc-wake-2",
				Name:       &schedName,
				Title:      "Schedule cleanup",
				RawInput:   json.RawMessage(`{"DurationSeconds":60,"Prompt":"Cleanup check"}`),
			},
		},
	}); err != nil {
		t.Fatalf("SessionUpdate(schedule 2) failed: %v", err)
	}
	if clk.PendingTimers() != 1 {
		t.Fatalf("expected 1 pending timer before closeBGTracker, got %d", clk.PendingTimers())
	}
	sess.closeBGTracker()
	if clk.PendingTimers() != 0 {
		t.Fatalf("expected 0 pending timers after closeBGTracker, got %d", clk.PendingTimers())
	}
}
