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

type recordingBgSink struct {
	blockFirstCh  chan struct{}
	blockSecondCh chan struct{}
	firstDoneCh   chan struct{}
	calls         int
}

func (s *recordingBgSink) RecordObservedTask(ctx context.Context, task *corev1.BackgroundTaskSummary) (*corev1.BackgroundTaskSummary, error) {
	s.calls++
	if s.calls == 1 {
		if s.blockFirstCh != nil {
			select {
			case <-s.blockFirstCh:
			case <-ctx.Done():
				return task, ctx.Err()
			}
		}
		if s.firstDoneCh != nil {
			close(s.firstDoneCh)
		}
	} else if s.calls == 2 && s.blockSecondCh != nil {
		select {
		case <-s.blockSecondCh:
		case <-ctx.Done():
			return task, ctx.Err()
		}
	}
	return task, nil
}

func (s *recordingBgSink) AppendObservedLog(_ context.Context, _, _ string, _ []byte) error { return nil }
func (s *recordingBgSink) AppendObservedEvent(_ context.Context, _ string, _ *corev1.TaskTimelineEvent) error { return nil }
func (s *recordingBgSink) ListSessionTasks(_ context.Context, _ string, _, _ bool) ([]*corev1.BackgroundTaskSummary, error) { return nil, nil }
func (s *recordingBgSink) ReconcileSessionHarnessClosed(_ context.Context, _, _ string) ([]*corev1.BackgroundTaskSummary, error) { return nil, nil }
func (s *recordingBgSink) DeleteSessionTasksAndLogs(_ context.Context, _ string) error { return nil }
func (s *recordingBgSink) CountLiveExternalTasks(_ string) int { return 0 }

type phaseNoticeRecorder struct {
	mu     sync.Mutex
	phases []corev1.SessionForegroundPhase
}

func (r *phaseNoticeRecorder) hook(frame *corev1.NoticeFrame) {
	if frame == nil {
		return
	}
	sc := frame.GetSessionChanged()
	if sc == nil || sc.GetAction() != "runtime_phase_changed" {
		return
	}
	r.mu.Lock()
	r.phases = append(r.phases, sc.GetForegroundPhase())
	r.mu.Unlock()
}

func (r *phaseNoticeRecorder) snapshot() []corev1.SessionForegroundPhase {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]corev1.SessionForegroundPhase, len(r.phases))
	copy(out, r.phases)
	return out
}

func (r *phaseNoticeRecorder) countPhase(target corev1.SessionForegroundPhase) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, p := range r.phases {
		if p == target {
			n++
		}
	}
	return n
}

func newFgRaceTestFixture(
	t *testing.T,
	sessionID string,
	sink contracts.SessionBackgroundSink,
) (*SessionActor, *mockHarnessSession, *phaseNoticeRecorder) {
	t.Helper()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     sessionID,
		Title:         sessionID,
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
	bus := NewNoticeBus("ep-"+sessionID, time.Hour)
	recorder := &phaseNoticeRecorder{}
	bus.SetPublishHook(recorder.hook)
	actor := NewSessionActor(SessionActorConfig{
		Session:        rec,
		Harness:        h,
		BackgroundSink: sink,
		NoticeBus:      bus,
		DaemonEpoch:    "ep-" + sessionID,
	})
	t.Cleanup(func() {
		_ = actor.Close(context.Background())
		bus.Close()
	})
	return actor, h, recorder
}

func waitForStreamTextDelta(t *testing.T, stream *fakeSessionStream, itemID string, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case frame := <-stream.recvCh:
			if frame != nil && frame.GetTextDelta() != nil && frame.GetTextDelta().GetItemId() == itemID {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for TextDelta item_id=%s", itemID)
		}
	}
}

// TestForegroundPhaseNoFlickerDuringActiveMainWorkWithSubagentOrTerminal 复现并验证：
// 当 SubAgent 或后台终端正在运行时，主对话思考或普通同步工具完成间隙全程（含 Notice 轨迹）不得瞬时跳入 WAITING_ASYNC；
// 正文真正静默后正常收敛为 WAITING_ASYNC，自发弹回后退避窗口放大防止二次短间隙抖动（Q-16A/B）。
func TestForegroundPhaseNoFlickerDuringActiveMainWorkWithSubagentOrTerminal(t *testing.T) {
	actor, h, recorder := newFgRaceTestFixture(t, "sess_fg_race_active_work", nil)
	actor.asyncQuiesceTextDelay = 60 * time.Millisecond
	actor.asyncQuiesceToolDelay = 80 * time.Millisecond

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:tc-sub-1",
		SubagentTitle:   "Researcher",
		SubagentState:   "running",
		RecognitionTier: "heuristic",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:     "ext-cmd-1",
			ToolCallId: "tc-bg-cmd",
			Category:   corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:     corev1.TaskStatus_TASK_STATUS_RUNNING,
			Kind:       "command",
			Title:      "pnpm test",
		},
		TimestampUnixMs: time.Now().UnixMilli(),
	}

	// 1. 思考停顿超过 textDelay(60ms) / toolDelay(80ms)，全程绝不可发任何 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventThinkingDelta,
		TurnID:          "turn-1",
		ItemID:          "think-1",
		ThinkingDelta:   "正在分析本地代码结构...",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(120 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("thinking pause while subagent/terminal running must stay ACTIVE, got %v", got)
	}
	if n := recorder.countPhase(corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC); n != 0 {
		t.Fatalf("thinking pause must never transiently emit WAITING_ASYNC, notices=%v", recorder.snapshot())
	}

	// 2. 普通同步工具 read_file 完成后的模型 TTFT 间隙：全程不得闪入 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          "turn-1",
		ToolCallID:      "tc-read-1",
		ToolName:        "read_file",
		InputJSON:       `{"Path":"/tmp/a.go"}`,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallCompleted,
		TurnID:          "turn-1",
		ToolCallID:      "tc-read-1",
		ToolName:        "read_file",
		Output:          "package main",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	time.Sleep(120 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("ordinary tool completion TTFT gap must stay ACTIVE, got %v", got)
	}
	if n := recorder.countPhase(corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC); n != 0 {
		t.Fatalf("ordinary tool TTFT gap must never transiently emit WAITING_ASYNC, notices=%v", recorder.snapshot())
	}

	// 3. 正文真正静默后正常进入 WAITING_ASYNC（保留 BUG 0195 契约）
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-final",
		TextDelta:       "已派出子代理与后台测试，等待汇总。",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "settle to WAITING_ASYNC after final text", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC
	})
	if n := recorder.countPhase(corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC); n != 1 {
		t.Fatalf("expected exactly 1 WAITING_ASYNC transition, got %d (%v)", n, recorder.snapshot())
	}

	// 4. 等待物仍在时主对话自发恢复：退避窗口由 60ms 放大至 120ms，85ms 内不得再次翻入 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-resume",
		TextDelta:       "我顺便先修另一处问题...",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 1*time.Second, "immediate revert to ACTIVE on resumed text", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
	})
	time.Sleep(85 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("after self-resumed bounce, quiesce backoff must prevent rapid re-flip, got %v", got)
	}
	if n := recorder.countPhase(corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC); n != 1 {
		t.Fatalf("backoff window must prevent a second WAITING_ASYNC transition, notices=%v", recorder.snapshot())
	}
}

// TestForegroundPhaseClockSkewFromSubagentTranscriptDoesNotTriggerInstantWaitingAsync 验证跨源时钟偏移下
// SubagentUpdated 绝不会在主活动刚发生后瞬间误翻为 WAITING_ASYNC。
func TestForegroundPhaseClockSkewFromSubagentTranscriptDoesNotTriggerInstantWaitingAsync(t *testing.T) {
	actor, h, recorder := newFgRaceTestFixture(t, "sess_fg_clock_skew", nil)
	actor.asyncQuiesceTextDelay = 500 * time.Millisecond
	actor.asyncQuiesceToolDelay = 800 * time.Millisecond
	nowMs := time.Now().UnixMilli()

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:tc-skew",
		SubagentTitle:   "Skew Worker",
		SubagentState:   "running",
		RecognitionTier: "heuristic",
		TimestampUnixMs: nowMs,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-skew",
		TextDelta:       "正在流式输出...",
		TimestampUnixMs: nowMs - 10_000,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          "turn-1",
		SubagentID:      "agy-subagent:tc-skew",
		SubagentTitle:   "Skew Worker",
		SubagentState:   "running",
		SubagentModel:   "gemini-3-flash",
		RecognitionTier: "heuristic",
		TimestampUnixMs: nowMs + 60_000,
	}

	time.Sleep(100 * time.Millisecond)
	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("skewed subagent/main timestamps must not prematurely flip foreground phase, got %v", got)
	}
	if n := recorder.countPhase(corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC); n != 0 {
		t.Fatalf("clock skew must never transiently emit WAITING_ASYNC, notices=%v", recorder.snapshot())
	}
}

// TestDelayedBgTaskWorkerLiveFrameDoesNotResurrectExitedTask 验证 bgTaskWorker 延迟回流到 liveFrameCh
// 的旧 RUNNING 帧绝不会把主循环已结束（EXITED）的任务复活回 observedTasks（Q-16C 确定性屏障同步）。
func TestDelayedBgTaskWorkerLiveFrameDoesNotResurrectExitedTask(t *testing.T) {
	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	unblockFirst := make(chan struct{})
	unblockSecond := make(chan struct{})
	firstDone := make(chan struct{})
	sink := &recordingBgSink{
		blockFirstCh:  unblockFirst,
		blockSecondCh: unblockSecond,
		firstDoneCh:   firstDone,
	}
	actor, h, recorder := newFgRaceTestFixture(t, "sess_fg_bg_resurrect", sink)
	defer close(unblockSecond)
	actor.asyncQuiesceTextDelay = 40 * time.Millisecond
	actor.asyncQuiesceToolDelay = 50 * time.Millisecond

	watchCtx, cancelWatch := context.WithCancel(withClient(ctx, "desktop", "cli-bg-race"))
	defer cancelWatch()
	stream := newFakeSessionStream(watchCtx, false)
	watchDone := make(chan error, 1)
	go func() { watchDone <- actor.WatchSession(0, stream) }()
	defer func() {
		cancelWatch()
		<-watchDone
	}()
	select {
	case <-stream.recvCh:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for WatchAttached frame")
	}

	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:   "ext-race-cmd",
			Category: corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:   corev1.TaskStatus_TASK_STATUS_RUNNING,
			Kind:     "command",
			Title:    "short build",
		},
		TimestampUnixMs: nowMs,
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventBackgroundTaskUpdated,
		BackgroundTask: &corev1.BackgroundTaskSummary{
			TaskId:   "ext-race-cmd",
			Category: corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
			Status:   corev1.TaskStatus_TASK_STATUS_EXITED,
			Kind:     "command",
			Title:    "short build",
		},
		TimestampUnixMs: nowMs + 5,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          "turn-1",
		ItemID:          "msg-after-exit",
		TextDelta:       "构建已结束，继续处理。",
		TimestampUnixMs: nowMs + 10,
	}

	waitForStreamTextDelta(t, stream, "msg-after-exit", 2*time.Second)

	close(unblockFirst)
	<-firstDone
	time.Sleep(110 * time.Millisecond)

	if got := actor.SnapshotRuntimeState().GetForegroundPhase(); got != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("delayed RUNNING frame from bgTaskWorker must not resurrect exited task, got %v", got)
	}
	if n := recorder.countPhase(corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC); n != 0 {
		t.Fatalf("delayed RUNNING frame must never transiently trigger WAITING_ASYNC, notices=%v", recorder.snapshot())
	}
}
