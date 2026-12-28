//go:build unix

package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBug0195AuditYOLOWithApprovalPreservesSubagentAndUserStopResumesCutover(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_audit_yolo_0195",
		Title:         "YOLO Audit Session",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		ActiveTurnID:  "turn-1",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	h := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
	})
	var (
		reopenMu    sync.Mutex
		reopenCalls int
	)
	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		DaemonEpoch: "ep-audit",
		OnReopenHarness: func(_ context.Context, _ contracts.SessionRecord, _ map[string]string) (contracts.HarnessSession, string, error) {
			reopenMu.Lock()
			reopenCalls++
			reopenMu.Unlock()
			return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, &corev1.HarnessCapabilities{
				SupportsStreaming: true,
			}), "tok-yolo", nil
		},
	})
	defer func() { _ = actor.Close(ctx) }()

	// 1. 激活异步子代理，此时 activeToolCalls == 0 但 hasTurnBlockingAsyncWaiters == true
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "claude-task:tc-yolo-1",
		SubagentTitle:   "Worker",
		SubagentState:   "running",
		RecognitionTier: "acp_native",
		TimestampUnixMs: nowMs,
	}
	waitFgCondition(t, 1*time.Second, "subagent running", func() bool {
		return len(actor.SnapshotExternalSubagents()) == 1
	})

	// 2. 切入 YOLO（bypassPermissions）应挂起等待，随后收到子代理审批请求必须自动放行而非杀进程重启（P0-2）
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-yolo-1",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "bypassPermissions",
			},
		},
	}, ClientIdentity{ID: "cli-1"}); err != nil {
		t.Fatalf("SetConfigOption yolo: %v", err)
	}
	waitFgCondition(t, 1*time.Second, "mode switch pending", func() bool {
		return actor.SnapshotRuntimeState().GetModeSwitchPending()
	})

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventApprovalRequested,
		TurnID:          "turn-1",
		ApprovalID:      "apr-yolo-1",
		ToolCallID:      "tc-sub-op",
		ToolName:        "bash",
		SubagentID:      "claude-task:tc-yolo-1",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "auto-approved without killing harness", func() bool {
		return h.resolveCount.Load() == 1
	})
	reopenMu.Lock()
	earlyReopens := reopenCalls
	reopenMu.Unlock()
	if earlyReopens != 0 {
		t.Fatalf("P0-2 regression: approval during YOLO pending with active subagent killed harness (%d reopens)", earlyReopens)
	}

	// 3. 启动一个非持久定时任务并让子代理先结束，确认仍挂起；随后通过 NotifyUserStoppedBackgroundTask 手动直停该任务应触发 cutover（P2-4）
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:       "sched-stop-1",
			SessionId:    rec.SessionID,
			Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
			Status:       corev1.TaskStatus_TASK_STATUS_SCHEDULED,
			Title:        "Timer 1",
			ScheduleMeta: &corev1.TaskScheduleMeta{Durable: false},
		},
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "claude-task:tc-yolo-1",
		SubagentState:   "idle",
		RecognitionTier: "acp_native",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(80 * time.Millisecond)
	reopenMu.Lock()
	midReopens := reopenCalls
	reopenMu.Unlock()
	if midReopens != 0 {
		t.Fatalf("mode switch must stay pending while schedule task active, got %d reopens", midReopens)
	}

	actor.NotifyUserStoppedBackgroundTask(ctx, contracts.TaskUserStoppedEvent{
		Summary: &corev1.BackgroundTaskSummary{
			TaskId:       "sched-stop-1",
			SessionId:    rec.SessionID,
			Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
			Status:       corev1.TaskStatus_TASK_STATUS_CANCELLED,
			Title:        "Timer 1",
			ScheduleMeta: &corev1.TaskScheduleMeta{Durable: false},
		},
	})
	waitFgCondition(t, 2*time.Second, "cutover triggered after user stopped last blocker", func() bool {
		reopenMu.Lock()
		defer reopenMu.Unlock()
		return reopenCalls == 1
	})
}

func TestBug0195AuditPriorTurnCrossTurnSubagentDoesNotHijackTurn2ForegroundPhase(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_audit_xturn_fg",
		Title:         "Cross-turn Isolation",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ProviderID:    "codex",
		ActiveTurnID:  "turn-1",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	h := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_CODEX, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
	})
	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		DaemonEpoch: "ep-xturn-fg",
	})
	defer func() { _ = actor.Close(ctx) }()
	actor.asyncQuiesceTextDelay = 30 * time.Millisecond
	actor.asyncQuiesceToolDelay = 40 * time.Millisecond

	// Turn 1 启动跨回合子代理后结算，Turn 1 结束时子代理保持 running
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "codex-thread:legacy-1",
		SubagentTitle:   "Turn 1 Worker",
		SubagentState:   "running",
		RecognitionTier: "acp_native",
		TimestampUnixMs: nowMs,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          "turn-1",
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: nowMs + 10,
	}
	waitFgCondition(t, 1*time.Second, "turn-1 settled idle", func() bool {
		rt := actor.SnapshotRuntimeState()
		return actor.ActiveTurnID() == "" && rt.GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_IDLE
	})

	// 开启 Turn 2，上一轮残留的跨回合子代理上报心跳/进度，绝不可劫持 Turn 2 误入 WAITING_ASYNC
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "second question"},
		},
	}, ClientIdentity{ID: "cli-1"}); err != nil {
		t.Fatalf("SubmitTurn turn-2: %v", err)
	}
	waitFgCondition(t, 1*time.Second, "turn-2 running", func() bool {
		return actor.ActiveTurnID() != ""
	})
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          actor.ActiveTurnID(),
		SubagentID:      "codex-thread:legacy-1",
		SubagentState:   "running",
		RecognitionTier: "acp_native",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          actor.ActiveTurnID(),
		ItemID:          "msg-t2",
		TextDelta:       "thinking on turn 2...",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(100 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("P2-4 regression: prior-turn cross-turn subagent hijacked Turn 2 into %v", got)
	}
}
