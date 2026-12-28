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

func waitFgCondition(t *testing.T, timeout time.Duration, desc string, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestBug0195ForegroundWaitingAsyncGateAndCounterexamples(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_fg_0195",
		Title:         "Async Wait Session",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:    "antigravity",
		ActiveTurnID:  "turn-1",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	h := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
	})
	nb := NewNoticeBus("ep-0195", time.Minute)
	defer nb.Close()
	noticeCh := make(chan *corev1.NoticeFrame, 64)
	nb.SetPublishHook(func(frame *corev1.NoticeFrame) {
		select {
		case noticeCh <- frame:
		default:
		}
	})

	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		NoticeBus:   nb,
		DaemonEpoch: "ep-0195",
	})
	defer func() { _ = actor.Close(ctx) }()
	actor.asyncQuiesceTextDelay = 40 * time.Millisecond
	actor.asyncQuiesceToolDelay = 60 * time.Millisecond

	// 反例 1：IsDaemon=true 与 Durable=true 任务绝不可触发 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:   "daemon-srv",
			Category: corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:   corev1.TaskStatus_TASK_STATUS_RUNNING,
			Kind:     "daemon",
			Title:    "pnpm dev",
		},
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:       "cron-durable",
			Category:     corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER,
			Status:       corev1.TaskStatus_TASK_STATUS_SCHEDULED,
			Title:        "Daily Cron",
			ScheduleMeta: &corev1.TaskScheduleMeta{Durable: true},
		},
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-1",
		TextDelta:       "Server started.",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(100 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("IsDaemon/Durable tasks must not trigger WAITING_ASYNC, got %v", got)
	}

	// 正例：派发外部子代理 + 主正文收束 -> 40ms 防抖后自动转入 WAITING_ASYNC 并广播 Notice
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:tc-1",
		SubagentTitle:   "Carbon Reviewer",
		SubagentState:   "running",
		RecognitionTier: "heuristic",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-1",
		TextDelta:       "已派出子代理分析，请稍候。",
		TimestampUnixMs: time.Now().UnixMilli(),
	}

	waitFgCondition(t, 2*time.Second, "foreground phase WAITING_ASYNC", func() bool {
		rt := actor.SnapshotRuntimeState()
		return rt.GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC &&
			rt.GetAsyncWait().GetActiveSubagentCount() == 1 &&
			rt.GetAsyncWait().GetPrimarySubagentId() == "agy-subagent:tc-1"
	})

	// 核验 NoticeBus 广播 runtime_phase_changed
	var sawPhaseNotice bool
	deadline := time.After(500 * time.Millisecond)
	for !sawPhaseNotice {
		select {
		case nf := <-noticeCh:
			if sc := nf.GetSessionChanged(); sc != nil &&
				sc.GetAction() == "runtime_phase_changed" &&
				sc.GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC {
				sawPhaseNotice = true
			}
		case <-deadline:
			t.Fatal("expected SessionChangedNotice(action=runtime_phase_changed, WAITING_ASYNC)")
		}
	}

	// 0ms 即刻回退 ACTIVE：主会话收到新 ThinkingDelta
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventThinkingDelta,
		TurnID:          "turn-1",
		ItemID:          "think-2",
		ThinkingDelta:   "汇总子代理结果中",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "immediate revert to ACTIVE", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
	})
}

func TestBug0195ModeSwitchWaitsForAsyncSubagentAndCrossTurnPreservation(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_guard_0195",
		Title:         "Guard Session",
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
		DaemonEpoch: "ep-guard",
		OnReopenHarness: func(_ context.Context, _ contracts.SessionRecord, _ map[string]string) (contracts.HarnessSession, string, error) {
			reopenMu.Lock()
			reopenCalls++
			reopenMu.Unlock()
			return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, &corev1.HarnessCapabilities{
				SupportsStreaming: true,
			}), "tok-new", nil
		},
	})
	defer func() { _ = actor.Close(ctx) }()

	// 1. 激活一个跨回合可存活的 claude-task 子代理
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "claude-task:tc-bg",
		SubagentTitle:   "Background Claude Agent",
		SubagentState:   "running",
		RecognitionTier: "acp_native",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "claude-task registered", func() bool {
		snaps := actor.SnapshotExternalSubagents()
		return len(snaps) == 1 && snaps[0].GetState() == "running"
	})

	// 2. 活跃回合中途请求切权限模式：存在运行中子代理，必须挂起等待，严禁立即重启杀子代理
	_, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-mode-1",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "bypassPermissions",
			},
		},
	}, ClientIdentity{ID: "cli-1"})
	if err != nil {
		t.Fatalf("SetConfigOption: %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	reopenMu.Lock()
	earlyReopens := reopenCalls
	reopenMu.Unlock()
	if earlyReopens != 0 {
		t.Fatalf("mode switch must defer while async subagent is running, got %d reopens", earlyReopens)
	}
	if !actor.SnapshotRuntimeState().GetModeSwitchPending() {
		t.Fatal("expected mode_switch_pending=true while waiting on subagent")
	}

	// 3. 子代理完成后自动触发安全边界 cutover 并重建句柄
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "claude-task:tc-bg",
		SubagentState:   "idle",
		RecognitionTier: "acp_native",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 2*time.Second, "deferred mode switch reopen", func() bool {
		reopenMu.Lock()
		defer reopenMu.Unlock()
		return reopenCalls == 1
	})
}

func TestBug0195CrossTurnSubagentSurvivesTurnSettledAndBlocksHibernate(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_xturn_0195",
		Title:         "Cross-turn Subagent",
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
		DaemonEpoch: "ep-xturn",
	})
	defer func() { _ = actor.Close(ctx) }()

	// 同时存在跨回合子代理（codex-thread）与单回合启发式子代理（agy-subagent）
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "codex-thread:child-99",
		SubagentTitle:   "Codex Child",
		SubagentState:   "running",
		RecognitionTier: "acp_native",
		TimestampUnixMs: nowMs,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:tc-single",
		SubagentTitle:   "Single-turn Child",
		SubagentState:   "running",
		RecognitionTier: "heuristic",
		TimestampUnixMs: nowMs,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          "turn-1",
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: nowMs + 10,
	}

	waitFgCondition(t, 1*time.Second, "turn settled with cross-turn subagent preserved", func() bool {
		if actor.ActiveTurnID() != "" {
			return false
		}
		snaps := actor.SnapshotExternalSubagents()
		if len(snaps) != 2 {
			return false
		}
		states := map[string]string{}
		for _, s := range snaps {
			states[s.GetSubagentId()] = s.GetState()
		}
		return states["codex-thread:child-99"] == "running" && states["agy-subagent:tc-single"] == "unknown"
	})

	// 存在跨回合活跃子代理时，常规 idleTTL 休眠必须拒绝
	if actor.HibernateIfIdle(ctx, time.Millisecond, false) {
		t.Fatal("idleTTL hibernation must be refused while cross-turn subagent is still running")
	}

	// 当底层连接真正脱离（SessionDetached）时，残留子代理必须收敛为 unknown
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSessionDetached,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "subagent converged to unknown on harness detached", func() bool {
		if actor.HasLiveHarness() {
			return false
		}
		for _, s := range actor.SnapshotExternalSubagents() {
			if s.GetSubagentId() == "codex-thread:child-99" && s.GetState() == "unknown" {
				return true
			}
		}
		return false
	})
}
