package external

import (
	"bufio"
	"context"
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

func drainSessionEvents(ch <-chan contracts.CanonicalEvent) []contracts.CanonicalEvent {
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

func TestClaudeBgTrack_ProtocolFramesEndToEnd(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "claude-bg.log")
	if err := os.WriteFile(logPath, []byte("vite ready at http://localhost:5173\n"), 0o600); err != nil {
		t.Fatalf("write claude log file: %v", err)
	}

	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	sess := newClaudeSession(nil, claudeLaunchConfig{
		SessionID:     "sess-claude-e2e",
		WorkspaceRoot: dir,
		AddDirs:       []string{dir},
		HomeDir:       dir,
	})
	// 替换为注入 FakeClock 的 Tracker，保持与生产回调路径 100% 一致。
	sess.bgTracker.Close()
	sess.bgTracker = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess-claude-e2e",
		WorkspaceRoot:   dir,
		SourceEngine:    "claude-code",
		Clock:           clk,
		AllowedLogRoots: buildClaudeAllowedLogRoots(sess.launchCfg),
		OnTaskUpdated:   sess.emitter.EmitBackgroundTaskUpdated,
		OnLogChunk:      sess.emitter.EmitBackgroundTaskLogChunk,
		OnTimelineEvent: sess.emitter.EmitBackgroundTaskEvent,
	})
	sess.bgAdapter = bgtrack.NewClaudeAdapter(sess.bgTracker)
	defer func() { _ = sess.Close(context.Background()) }()

	// 1. 喂入 Bash(run_in_background) tool_use + system/task_started + user(tool_result + 顶层 tool_use_result)。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m1","role":"assistant","content":[{"type":"tool_use","id":"tu-bg-1","name":"Bash","input":{"command":"pnpm dev","description":"Dev server","run_in_background":true}}]}}`))
	startFrame, _ := json.Marshal(map[string]any{
		"type":        "system",
		"subtype":     "task_started",
		"task_id":     "bg_001",
		"tool_use_id": "tu-bg-1",
		"task_type":   "local_bash",
		"description": "Dev server",
		"output_file": logPath,
	})
	sess.handleInboundLine(startFrame)

	userBgFrame, _ := json.Marshal(map[string]any{
		"type": "user",
		"message": map[string]any{
			"role": "user",
			"content": []map[string]any{{
				"type":        "tool_result",
				"tool_use_id": "tu-bg-1",
				"content":     "Started in background",
			}},
		},
		"tool_use_result": map[string]any{
			"backgroundTaskId": "bg_001",
			"outputFile":       logPath,
			"status":           "running",
		},
	})
	sess.handleInboundLine(userBgFrame)

	// 2. 子代理 system/task_started(local_agent) 必须被严格过滤，不产生后台任务事件。
	sess.handleInboundLine([]byte(`{"type":"system","subtype":"task_started","task_id":"ag_sub_1","tool_use_id":"tu-ag-1","task_type":"local_agent","description":"Code search"}`))
	sess.handleInboundLine([]byte(`{"type":"system","subtype":"task_notification","task_id":"ag_sub_1","task_type":"local_agent","status":"completed","summary":"done"}`))

	// 3. 追加日志后喂入 system/task_notification(completed, exit_code=0)。
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("append claude log: %v", err)
	}
	_, _ = f.WriteString("shutdown complete\n")
	_ = f.Close()

	notifFrame, _ := json.Marshal(map[string]any{
		"type":        "system",
		"subtype":     "task_notification",
		"task_id":     "bg_001",
		"task_type":   "local_bash",
		"status":      "completed",
		"summary":     "dev server exited",
		"output_file": logPath,
		"exit_code":   0,
	})
	sess.handleInboundLine(notifFrame)

	// 4. CronCreate（顶层 tool_use_result 含 8 位 ID）+ CronDelete。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m2","role":"assistant","content":[{"type":"tool_use","id":"tu-cron-1","name":"CronCreate","input":{"cron":"*/10 * * * *","prompt":"ping health","recurring":true,"durable":false}}]}}`))
	sess.handleInboundLine([]byte(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-cron-1","content":"Scheduled"}]},"tool_use_result":{"id":"deadbeef","cron":"*/10 * * * *","humanSchedule":"Every 10 minutes","recurring":true,"durable":false}}`))

	// 5. 普通同步长命令满 10s 晋升。
	sess.handleInboundLine([]byte(`{"type":"assistant","message":{"id":"m3","role":"assistant","content":[{"type":"tool_use","id":"tu-sync-1","name":"Bash","input":{"command":"go build ./..."}}]}}`))
	clk.Advance(10 * time.Second)
	sess.handleInboundLine([]byte(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-sync-1","content":"ok"}]}}`))

	events := drainSessionEvents(sess.Events())

	var (
		sawBgExited   bool
		sawCronSched  bool
		sawCronEvent  bool
		sawSyncExited bool
		bgLog         strings.Builder
	)
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventBackgroundTaskUpdated:
			if ev.BackgroundTask == nil {
				continue
			}
			if ev.BackgroundTask.ExternalTaskId == "ag_sub_1" {
				t.Fatalf("subagent task ag_sub_1 must never emit BackgroundTaskUpdated")
			}
			if ev.BackgroundTask.ExternalTaskId == "bg_001" &&
				ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_EXITED &&
				ev.BackgroundTask.HasExitCode && ev.BackgroundTask.ExitCode == 0 &&
				ev.BackgroundTask.DetectedLocalUrl == "http://localhost:5173" {
				sawBgExited = true
			}
			if ev.BackgroundTask.ExternalTaskId == "deadbeef" &&
				ev.BackgroundTask.Category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER &&
				ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_SCHEDULED {
				sawCronSched = true
			}
			if ev.BackgroundTask.ToolCallId == "tu-sync-1" &&
				ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_EXITED {
				sawSyncExited = true
			}
		case contracts.CanonicalEventBackgroundTaskLogChunk:
			bgLog.Write(ev.BackgroundTaskLogChunk)
		case contracts.CanonicalEventBackgroundTaskEvent:
			if ev.BackgroundTaskEvent != nil && ev.BackgroundTaskEvent.Kind == "scheduled" {
				sawCronEvent = true
			}
		}
	}

	if !sawBgExited {
		t.Fatal("expected bg_001 EXITED(0) with detected local URL")
	}
	if !sawCronSched || !sawCronEvent {
		t.Fatalf("expected cron deadbeef scheduled summary & event, got sched=%v event=%v", sawCronSched, sawCronEvent)
	}
	if !sawSyncExited {
		t.Fatal("expected 10s sync Bash tu-sync-1 promoted and EXITED")
	}
	if !strings.Contains(bgLog.String(), "vite ready at http://localhost:5173") || !strings.Contains(bgLog.String(), "shutdown complete") {
		t.Fatalf("expected archived output_file chunks, got %q", bgLog.String())
	}
}

func TestClaudeBgTrack_SubagentNestedBashAndPlainTextFallbackEndToEnd(t *testing.T) {
	dir := t.TempDir()
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	sess := newClaudeSession(nil, claudeLaunchConfig{
		SessionID:     "sess-claude-sub-bg",
		WorkspaceRoot: dir,
		AddDirs:       []string{dir},
		HomeDir:       dir,
	})
	sess.bgTracker.Close()
	sess.bgTracker = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess-claude-sub-bg",
		WorkspaceRoot:   dir,
		SourceEngine:    "claude-code",
		Clock:           clk,
		AllowedLogRoots: buildClaudeAllowedLogRoots(sess.launchCfg),
		OnTaskUpdated:   sess.emitter.EmitBackgroundTaskUpdated,
		OnLogChunk:      sess.emitter.EmitBackgroundTaskLogChunk,
		OnTimelineEvent: sess.emitter.EmitBackgroundTaskEvent,
	})
	sess.bgAdapter = bgtrack.NewClaudeAdapter(sess.bgTracker)
	defer func() { _ = sess.Close(context.Background()) }()

	// 子代理（parent_tool_use_id=tu-parent-sub）内部发起 Bash(run_in_background=true)，
	// 且 user 帧仅返回纯文本 ID 回执（无顶层 tool_use_result）。
	sess.handleInboundLine([]byte(`{"type":"assistant","parent_tool_use_id":"tu-parent-sub","message":{"id":"m-sub-1","role":"assistant","content":[{"type":"tool_use","id":"tu-inner-bg","name":"Bash","input":{"command":"npm run dev","description":"Inner dev","run_in_background":true}}]}}`))
	sess.handleInboundLine([]byte(`{"type":"user","parent_tool_use_id":"tu-parent-sub","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-inner-bg","content":"Command running in background. ID: bg_sub_42"}]}}`))

	snap, ok := sess.bgTracker.GetTask("bg_sub_42")
	if !ok {
		t.Fatal("expected plain-text fallback ID bg_sub_42 bound on claudeSession")
	}
	if snap.SubagentId != "claude-task:tu-parent-sub" || snap.ExternalTaskId != "bg_sub_42" || snap.ToolCallId != "tu-inner-bg" {
		t.Fatalf("unexpected subagent background task summary: %+v", snap)
	}
	if !snap.Capabilities.GetCanStopDirectly() || snap.Capabilities.GetCanRequestAgentStop() {
		t.Fatalf("expected claude task with external_task_id upgraded to direct stop capability: %+v", snap.Capabilities)
	}
}

func TestClaudeBgTrack_StopBackgroundTaskControlFrameWithoutInterruptingTurn(t *testing.T) {
	dir := t.TempDir()
	sess := newClaudeSession(nil, claudeLaunchConfig{
		SessionID:     "sess-claude-stop-task",
		WorkspaceRoot: dir,
		AddDirs:       []string{dir},
		HomeDir:       dir,
	})
	defer func() { _ = sess.Close(context.Background()) }()

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer func() { _ = stdinR.Close() }()
	defer func() { _ = stdinW.Close() }()

	sess.stateMu.Lock()
	sess.stdin = stdinW
	sess.activeTurnID = "turn-active-1"
	sess.stateMu.Unlock()

	type capturedReq struct {
		Type      string         `json:"type"`
		RequestID string         `json:"request_id"`
		Request   map[string]any `json:"request"`
	}
	gotCh := make(chan capturedReq, 1)
	go func() {
		reader := bufio.NewReader(stdinR)
		line, rErr := reader.ReadBytes('\n')
		if rErr != nil {
			return
		}
		var req capturedReq
		if err := json.Unmarshal(line, &req); err != nil {
			return
		}
		gotCh <- req
		resp, _ := json.Marshal(map[string]any{
			"type": "control_response",
			"response": map[string]any{
				"subtype":    "success",
				"request_id": req.RequestID,
				"response":   map[string]any{"stopped": true},
			},
		})
		sess.handleInboundLine(resp)
	}()

	if err := sess.StopBackgroundTask(context.Background(), "bg_001"); err != nil {
		t.Fatalf("StopBackgroundTask failed: %v", err)
	}

	select {
	case req := <-gotCh:
		if req.Type != "control_request" {
			t.Fatalf("expected type=control_request, got %q", req.Type)
		}
		if req.Request["subtype"] != "stop_task" || req.Request["task_id"] != "bg_001" {
			t.Fatalf("unexpected stop_task payload: %+v", req.Request)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for outbound stop_task control_request")
	}

	// 验证活跃对话回合未被中断，且未产生 TurnSettled 事件。
	sess.stateMu.Lock()
	activeTurn := sess.activeTurnID
	sess.stateMu.Unlock()
	if activeTurn != "turn-active-1" {
		t.Fatalf("StopBackgroundTask must not clear activeTurnID, got %q", activeTurn)
	}
	for _, ev := range drainSessionEvents(sess.Events()) {
		if ev.Kind == contracts.CanonicalEventTurnSettled {
			t.Fatalf("StopBackgroundTask must not emit TurnSettled, got %+v", ev)
		}
	}
}
