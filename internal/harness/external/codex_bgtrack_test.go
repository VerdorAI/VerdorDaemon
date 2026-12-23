package external

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/bgtrack"
)

func TestCodexBgTrack_ProtocolNotificationsEndToEnd(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	sess := newCodexSession(codexSessionConfig{
		SessionID:    "sess-codex-e2e",
		EffectiveCWD: "/workspace/codex-e2e",
		ThreadID:     "thr-1",
	})
	sess.bgTracker.Close()
	sess.bgTracker = bgtrack.NewTracker(bgtrack.TrackerOptions{
		SessionID:       "sess-codex-e2e",
		WorkspaceRoot:   "/workspace/codex-e2e",
		SourceEngine:    "codex",
		Clock:           clk,
		OnTaskUpdated:   sess.emitter.EmitBackgroundTaskUpdated,
		OnLogChunk:      sess.emitter.EmitBackgroundTaskLogChunk,
		OnTimelineEvent: sess.emitter.EmitBackgroundTaskEvent,
	})
	sess.bgAdapter = bgtrack.NewCodexAdapter(sess.bgTracker)
	defer func() { _ = sess.Close(context.Background()) }()

	// 0. 短耗时 unifiedExecStartup（< 10s 退出，即便含本地 URL）完全静默不进入后台任务。
	sess.handleServerNotification("item/started", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-short","type":"commandExecution","processId":"proc-short","source":"unifiedExecStartup","command":"rg localhost:4173","cwd":"/workspace/codex-e2e"}
	}`))
	sess.handleServerNotification("item/commandExecution/outputDelta", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1","itemId":"cmd-short","delta":"url=http://127.0.0.1:4173\n"
	}`))
	clk.Advance(2 * time.Second)
	sess.handleServerNotification("item/completed", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-short","type":"commandExecution","processId":"proc-short","source":"unifiedExecStartup","status":"completed","exitCode":0,"aggregatedOutput":"url=http://127.0.0.1:4173\n"}
	}`))
	if _, ok := sess.bgTracker.GetTask("codex:proc:proc-short"); ok {
		t.Fatal("expected <10s unifiedExecStartup silently dropped")
	}

	// 1. unifiedExecStartup + outputDelta + item/completed(exitCode=null) -> 未满 10s 暂存，满 10s 晋升并保持 RUNNING。
	sess.handleServerNotification("item/started", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-1","type":"commandExecution","processId":"proc-77","source":"unifiedExecStartup","command":"npm run dev","cwd":"/workspace/codex-e2e"}
	}`))
	sess.handleServerNotification("item/commandExecution/outputDelta", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1","itemId":"cmd-1","delta":"ready on http://127.0.0.1:4173\n"
	}`))
	sess.handleServerNotification("item/completed", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-1","type":"commandExecution","processId":"proc-77","source":"unifiedExecStartup","status":"completed","aggregatedOutput":"ready on http://127.0.0.1:4173\n"}
	}`))

	if _, ok := sess.bgTracker.GetTask("codex:proc:proc-77"); ok {
		t.Fatal("expected unifiedExec NOT promoted before 10s threshold")
	}
	clk.Advance(10 * time.Second)
	cur, ok := sess.bgTracker.GetTask("codex:proc:proc-77")
	if !ok || cur.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected unifiedExec promoted and still RUNNING at 10s when exitCode is null, got ok=%v task=%+v", ok, cur)
	}

	// 2. terminalInteraction + unifiedExecInteraction 聚类同槽 + 最终 exitCode=0 收敛。
	sess.handleServerNotification("item/commandExecution/terminalInteraction", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1","itemId":"cmd-2","processId":"proc-77","stdin":"quit\n"
	}`))
	sess.handleServerNotification("item/started", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-2","type":"commandExecution","processId":"proc-77","source":"unifiedExecInteraction","command":""}
	}`))
	sess.handleServerNotification("item/completed", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-2","type":"commandExecution","processId":"proc-77","source":"unifiedExecInteraction","status":"completed","exitCode":0,"aggregatedOutput":"exited cleanly\n"}
	}`))

	// 3. sleep 延时等待项 -> SCHEDULE_OR_TIMER -> EXITED（0 延迟保持立即显示）。
	sess.handleServerNotification("item/started", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"slp-1","type":"sleep","durationMs":5000}
	}`))
	sess.handleServerNotification("item/completed", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"slp-1","type":"sleep","status":"completed"}
	}`))

	// 4. 普通 agent 命令满 10s 晋升。
	sess.handleServerNotification("item/started", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-sync","type":"commandExecution","source":"agent","command":"go test ./..."}
	}`))
	clk.Advance(10 * time.Second)
	sess.handleServerNotification("item/completed", json.RawMessage(`{
		"threadId":"thr-1","turnId":"turn-1",
		"item":{"id":"cmd-sync","type":"commandExecution","source":"agent","status":"completed","exitCode":0}
	}`))

	events := drainSessionEvents(sess.Events())
	var (
		procTaskIDs   = make(map[string]struct{})
		sawProcExit   bool
		sawSleepSched bool
		sawSleepExit  bool
		sawInterEv    bool
		sawSyncExit   bool
		logBuf        strings.Builder
	)
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventBackgroundTaskUpdated:
			if ev.BackgroundTask == nil {
				continue
			}
			switch ev.BackgroundTask.ExternalTaskId {
			case "proc-short":
				t.Fatalf("short unifiedExec proc-short must never emit BackgroundTaskUpdated: %+v", ev.BackgroundTask)
			case "proc-77":
				procTaskIDs[ev.BackgroundTask.TaskId] = struct{}{}
				if ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_EXITED &&
					ev.BackgroundTask.HasExitCode && ev.BackgroundTask.ExitCode == 0 {
					sawProcExit = true
				}
			case "slp-1":
				if ev.BackgroundTask.Category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER &&
					ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_SCHEDULED {
					sawSleepSched = true
				}
				if ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_EXITED {
					sawSleepExit = true
				}
			case "cmd-sync":
				if ev.BackgroundTask.Status == corev1.TaskStatus_TASK_STATUS_EXITED {
					sawSyncExit = true
				}
			}
		case contracts.CanonicalEventBackgroundTaskLogChunk:
			logBuf.Write(ev.BackgroundTaskLogChunk)
		case contracts.CanonicalEventBackgroundTaskEvent:
			if ev.BackgroundTaskEvent != nil && ev.BackgroundTaskEvent.Kind == "interaction" {
				sawInterEv = true
			}
		}
	}

	if len(procTaskIDs) != 1 || !sawProcExit {
		t.Fatalf("expected proc-77 clustered to 1 task and EXITED(0), ids=%v exited=%v", procTaskIDs, sawProcExit)
	}
	if !sawSleepSched || !sawSleepExit {
		t.Fatalf("expected sleep lifecycle scheduled->exited, got sched=%v exit=%v", sawSleepSched, sawSleepExit)
	}
	if !sawInterEv || !strings.Contains(logBuf.String(), "[智能体输入] quit") {
		t.Fatalf("expected terminalInteraction marker & event, event=%v log=%q", sawInterEv, logBuf.String())
	}
	if !sawSyncExit {
		t.Fatal("expected 10s agent command promoted and EXITED")
	}
}

func TestCodexBgTrack_PromoteAfterOptionHonored(t *testing.T) {
	clk := bgtrack.NewFakeClock(1_700_000_000_000)
	opts := contracts.OpenSessionOptions{
		HarnessOptions: map[string]string{
			bgtrack.PromoteAfterOptionKey: "5000",
		},
	}
	cfg := &contracts.HarnessConfigEntry{
		Options: map[string]string{
			bgtrack.PromoteAfterOptionKey: "2000",
		},
	}
	sess := newCodexSession(codexSessionConfig{
		SessionID:    "sess-codex-promote",
		EffectiveCWD: "/workspace/codex-promote",
		ThreadID:     "thr-promote",
		PromoteAfter: resolveBGTrackPromoteAfter(opts, cfg),
		BGClock:      clk,
	})
	defer func() { _ = sess.Close(context.Background()) }()

	sess.handleServerNotification("item/started", json.RawMessage(`{
		"threadId":"thr-promote","turnId":"turn-1",
		"item":{"id":"cmd-5s","type":"commandExecution","source":"agent","command":"make build"}
	}`))

	clk.Advance(4999 * time.Millisecond)
	if _, promoted := sess.bgTracker.GetTask("cmd-5s"); promoted {
		t.Fatal("expected codex command NOT promoted before configured 5000ms threshold")
	}

	clk.Advance(1 * time.Millisecond)
	snap, promoted := sess.bgTracker.GetTask("cmd-5s")
	if !promoted || snap.Status != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected codex command promoted at 5000ms, got promoted=%v snap=%+v", promoted, snap)
	}
}
