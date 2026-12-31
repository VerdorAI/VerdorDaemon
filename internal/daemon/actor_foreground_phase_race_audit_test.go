//go:build unix

package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// TestForegroundPhaseAudit_MultiWaiterPartialClearPreservesBounceBackoff 验证 Q-01 与 Q-09：
// 当两个异步等待物同时运行时，发生一次自发弹回（bounceCount=1）后，仅结束其中一个等待物绝不可清零退避计数；
// 且思考停顿同样享受指数退避（直到 maxBackoffDelay），彻底避免多等待物并发时立刻二次闪跳。
func TestForegroundPhaseAudit_MultiWaiterPartialClearPreservesBounceBackoff(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_fg_audit_multi_waiter",
		Title:         "Multi Waiter Bounce",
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
	bus := NewNoticeBus("ep-multi-waiter", time.Hour)
	defer bus.Close()
	recorder := &phaseNoticeRecorder{}
	bus.SetPublishHook(recorder.hook)

	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		NoticeBus:   bus,
		DaemonEpoch: "ep-multi-waiter",
	})
	defer func() { _ = actor.Close(ctx) }()
	actor.asyncQuiesceTextDelay = 30 * time.Millisecond
	actor.asyncQuiesceToolDelay = 40 * time.Millisecond
	actor.asyncQuiesceActiveWorkDelay = 60 * time.Millisecond

	// 1. 同时运行两个子代理 sub-a 与 sub-b
	for _, id := range []string{"agy-subagent:sub-a", "agy-subagent:sub-b"} {
		h.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventSubagentUpdated,
			TurnID:          "turn-1",
			SubagentID:      id,
			SubagentTitle:   id,
			SubagentState:   "running",
			RecognitionTier: "heuristic",
			TimestampUnixMs: time.Now().UnixMilli(),
		}
	}
	// 2. 主对话短正文静默后首次收敛为 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "m-1",
		TextDelta:       "先等待两个子代理",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "first WAITING_ASYNC", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC
	})

	// 3. 等待物未清空前主对话自发恢复思考 -> bounceCount 升至 1（activeWorkDelay 60ms 退避放大至 120ms）
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventThinkingDelta,
		TurnID:          "turn-1",
		ItemID:          "th-bounce",
		ThinkingDelta:   "我再深入推演一下",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "reverted to ACTIVE", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
	})

	// 4. 仅结束 sub-b（sub-a 仍运行）：严禁清零 bounceCount，因此超过首轮 60ms（但在退避后 120ms 内）仍须稳持 ACTIVE
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:sub-b",
		SubagentState:   "completed",
		RecognitionTier: "heuristic",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(85 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("partial subagent clear must preserve bounce backoff for thinking pause, got %v", got)
	}
	if n := recorder.countPhase(corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC); n != 1 {
		t.Fatalf("expected no second WAITING_ASYNC during backed-off thinking pause, notices=%v", recorder.snapshot())
	}

	// 5. 最后一个 sub-a 也完成后，主线持续保持 ACTIVE，不再触发任何 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:sub-a",
		SubagentState:   "completed",
		RecognitionTier: "heuristic",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(150 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("after all waiters finished, phase must remain ACTIVE, got %v", got)
	}
}

// TestForegroundPhaseAudit_UserStopReliableWhenLiveFrameChFull 验证 Q-03：
// 即使 liveFrameCh 已背压塞满，NotifyUserStoppedBackgroundTask 仍须通过独立不可丢弃唤醒通道
// 同步清理 Actor 内存态 observedTasks，不阻塞且不让已停任务继续把前景拉入 WAITING_ASYNC。
func TestForegroundPhaseAudit_UserStopReliableWhenLiveFrameChFull(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_fg_audit_userstop_full",
		Title:         "User Stop Under Backpressure",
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
	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		DaemonEpoch: "ep-userstop",
	})
	defer func() { _ = actor.Close(ctx) }()
	actor.asyncQuiesceTextDelay = 40 * time.Millisecond
	actor.asyncQuiesceToolDelay = 50 * time.Millisecond

	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:    "ext-stop-cmd",
			SessionId: rec.SessionID,
			Category:  corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:    corev1.TaskStatus_TASK_STATUS_RUNNING,
			Kind:      "command",
			Title:     "long build",
		},
		TimestampUnixMs: nowMs,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-stop-1",
		TextDelta:       "启动了构建",
		TimestampUnixMs: nowMs + 1,
	}
	waitFgCondition(t, 1*time.Second, "enter WAITING_ASYNC before stop", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC
	})

	// 故意将 liveFrameCh 塞满制造背压（模拟高频后台帧洪峰）
	for i := 0; i < cap(actor.liveFrameCh); i++ {
		select {
		case actor.liveFrameCh <- &corev1.SessionServerFrame{SessionId: rec.SessionID}:
		default:
		}
	}

	start := time.Now()
	actor.NotifyUserStoppedBackgroundTask(ctx, contracts.TaskUserStoppedEvent{
		Summary: &corev1.BackgroundTaskSummary{
			TaskId:    "ext-stop-cmd",
			SessionId: rec.SessionID,
			Category:  corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:    corev1.TaskStatus_TASK_STATUS_KILLED,
			Kind:      "command",
			Title:     "long build",
		},
	})
	if time.Since(start) > 250*time.Millisecond {
		t.Fatalf("NotifyUserStoppedBackgroundTask blocked under liveFrameCh backpressure: %v", time.Since(start))
	}

	waitFgCondition(t, 1*time.Second, "return to ACTIVE immediately after user stop", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
	})
	// 确认用户手动停止后，即使后续再收到同任务迟到 RUNNING 也不会复活进入 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:    "ext-stop-cmd",
			SessionId: rec.SessionID,
			Category:  corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:    corev1.TaskStatus_TASK_STATUS_RUNNING,
			Kind:      "command",
			Title:     "long build",
		},
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(90 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("stopped task must not resurrect into WAITING_ASYNC, got %v", got)
	}
}

// TestForegroundPhaseAudit_ClockAnchorTurnEndResetAndTerminalGuard 验证 Q-13 与 Q-02（Actor 防御层）：
// 1. 上游超前时间戳不会把 LastMainActivityUnixMs 钉到未来；
// 2. 回合结束后 LastMainActivityUnixMs 清零；
// 3. 非定时任务终态后，带旧时间戳的乱序 RUNNING 帧绝不复活为阻断等待物。
func TestForegroundPhaseAudit_ClockAnchorTurnEndResetAndTerminalGuard(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_fg_audit_clock_term",
		Title:         "Clock Anchor & Terminal Guard",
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
	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		DaemonEpoch: "ep-clock-term",
	})
	defer func() { _ = actor.Close(ctx) }()
	actor.asyncQuiesceTextDelay = 40 * time.Millisecond
	actor.asyncQuiesceToolDelay = 50 * time.Millisecond

	// 1. 注入带 +120s 未来时间戳的主事件
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-future",
		TextDelta:       "本地时钟测试",
		TimestampUnixMs: nowMs + 120_000,
	}
	waitFgCondition(t, 1*time.Second, "main activity recorded", func() bool {
		return actor.SnapshotRuntimeState().GetLastMainActivityUnixMs() > 0
	})
	gotActivityMs := actor.SnapshotRuntimeState().GetLastMainActivityUnixMs()
	if gotActivityMs > time.Now().UnixMilli()+5_000 {
		t.Fatalf("LastMainActivityUnixMs must stay anchored to local wall clock, got future %d", gotActivityMs)
	}

	// 2. 非定时任务先终态 EXITED，随后收到同/旧时间戳的乱序 RUNNING，不得复活进入 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:        "ext-term-guard",
			Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:        corev1.TaskStatus_TASK_STATUS_EXITED,
			Kind:          "command",
			Title:         "already exited",
			UpdatedUnixMs: nowMs + 50,
		},
		TimestampUnixMs: nowMs + 50,
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:        "ext-term-guard",
			Category:      corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:        corev1.TaskStatus_TASK_STATUS_RUNNING,
			Kind:          "command",
			Title:         "stale running",
			UpdatedUnixMs: nowMs + 40,
		},
		TimestampUnixMs: nowMs + 40,
	}
	time.Sleep(100 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("out-of-order stale RUNNING after EXITED must not resurrect waiter, got %v", got)
	}

	// 3. 回合终结后 LastMainActivityUnixMs 必须归零
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          "turn-1",
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "turn idle & lastMainActivity cleared", func() bool {
		rt := actor.SnapshotRuntimeState()
		return rt.GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_IDLE &&
			rt.GetLastMainActivityUnixMs() == 0
	})
}

// TestForegroundPhaseAudit_ErrorAndNonDispatchToolDoNotUseShortWindow 验证 Q-14：
// 失败的派发工具（IsError=true）以及带插件前缀的同名工具或 wait_subsessions 绝不可误走 4s 短窗口。
func TestForegroundPhaseAudit_ErrorAndNonDispatchToolDoNotUseShortWindow(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_fg_audit_tool_classify",
		Title:         "Tool Classify Guard",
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
	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Harness:     h,
		DaemonEpoch: "ep-tool-classify",
	})
	defer func() { _ = actor.Close(ctx) }()
	actor.asyncQuiesceTextDelay = 30 * time.Millisecond
	actor.asyncQuiesceToolDelay = 45 * time.Millisecond
	actor.asyncQuiesceActiveWorkDelay = 250 * time.Millisecond

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:tc-live",
		SubagentTitle:   "Live Helper",
		SubagentState:   "running",
		RecognitionTier: "heuristic",
		TimestampUnixMs: nowMs,
	}

	// 1. 失败的 invoke_subagent 必须走 activeWorkDelay（250ms），超过 45ms toolDelay 仍须保持 ACTIVE
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          "turn-1",
		ToolCallID:      "tc-fail-sub",
		ToolName:        "invoke_subagent",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallCompleted,
		TurnID:          "turn-1",
		ToolCallID:      "tc-fail-sub",
		ToolName:        "invoke_subagent",
		IsError:         true,
		Output:          "invalid role",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(110 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("failed invoke_subagent must use activeWorkDelay, got %v", got)
	}

	// 2. 插件命名空间工具与 wait_subsessions 同样不得误用 45ms toolDelay
	for _, tc := range []struct {
		id   string
		name string
	}{
		{id: "tc-plugin-1", name: "plugin__demo__spawn_agent"},
		{id: "tc-wait-1", name: "wait_subsessions"},
	} {
		h.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallStarted,
			TurnID:          "turn-1",
			ToolCallID:      tc.id,
			ToolName:        tc.name,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		h.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventToolCallCompleted,
			TurnID:          "turn-1",
			ToolCallID:      tc.id,
			ToolName:        tc.name,
			Output:          "ok",
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		time.Sleep(100 * time.Millisecond)
		if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
			t.Fatalf("tool %s must not enter short toolDelay window, got %v", tc.name, got)
		}
	}
}
