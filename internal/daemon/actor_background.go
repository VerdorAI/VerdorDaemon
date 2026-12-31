package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有每会话保序后台任务投递队列与能力位校准（design/0081）
// ==============================

const (
	bgTaskQueueCapacity         = 128 // 每会话后台任务有界队列容量
	bgTaskReserveLifecycleSlots = 8   // 为状态更新与收尾收敛预留的尾部槽位数，防高吞吐日志冲掉终态
	bgTaskOpTimeout             = 5 * time.Second
	bgTaskShutdownDrainTimeout  = 3 * time.Second
)

type bgTaskOpKind uint8

const (
	bgTaskOpUpdated bgTaskOpKind = iota + 1
	bgTaskOpLogChunk
	bgTaskOpEvent
	bgTaskOpReconcileClosed
)

type bgTaskOp struct {
	kind            bgTaskOpKind
	task            *corev1.BackgroundTaskSummary
	taskID          string
	chunk           []byte
	event           *corev1.TaskTimelineEvent
	reason          string
	pushFrame       bool
	timestampMs     int64
	sessionWritable bool
}

type sessionSecretRegistrar interface {
	RegisterSessionSecret(sessionID, token string)
	UnregisterSessionSecret(sessionID string)
}

type sessionSecretMatchUnregistrar interface {
	UnregisterSessionSecretIfMatch(sessionID, token string)
}

func registerSinkSessionSecret(sink contracts.SessionBackgroundSink, sessionID, token string) {
	if sink == nil || strings.TrimSpace(sessionID) == "" || strings.TrimSpace(token) == "" {
		return
	}
	if reg, ok := sink.(sessionSecretRegistrar); ok && reg != nil {
		reg.RegisterSessionSecret(sessionID, token)
	}
}

func unregisterSinkSessionSecret(sink contracts.SessionBackgroundSink, sessionID, token string) {
	if sink == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	if strings.TrimSpace(token) != "" {
		if matcher, ok := sink.(sessionSecretMatchUnregistrar); ok && matcher != nil {
			matcher.UnregisterSessionSecretIfMatch(sessionID, token)
			return
		}
		return
	}
	if reg, ok := sink.(sessionSecretRegistrar); ok && reg != nil {
		reg.UnregisterSessionSecret(sessionID)
	}
}

// ensureBgWorkerStarted 仅在 SessionActor.loop() 内调用，按需懒启动本会话唯一保序后台任务消费者协程。
func (a *SessionActor) ensureBgWorkerStarted() {
	if a.bgSink == nil || a.bgWorkerStarted {
		return
	}
	ch := make(chan bgTaskOp, bgTaskQueueCapacity)
	done := make(chan struct{})
	a.bgTaskCh = ch
	a.bgWorkerStarted = true
	a.metaMu.Lock()
	a.bgWorkerDone = done
	a.metaMu.Unlock()
	go a.runBgTaskWorker(ch, done)
}

// enqueueBgTaskOp 仅在 SessionActor.loop() 内调用，以 100% 非阻塞方式向单消费者队列追加操作，
// 保证同会话内 Updated / LogChunk / Event / ReconcileSessionHarnessClosed 严格按到达顺序执行。
func (a *SessionActor) enqueueBgTaskOp(op bgTaskOp) bool {
	if a.bgSink == nil {
		return false
	}
	a.ensureBgWorkerStarted()
	if op.kind == bgTaskOpLogChunk && len(a.bgTaskCh) >= cap(a.bgTaskCh)-bgTaskReserveLifecycleSlots {
		slog.Warn("dropping background task log chunk due to full per-session queue",
			"session_id", a.sessionID,
			"task_id", op.taskID,
		)
		return false
	}
	if op.kind == bgTaskOpUpdated {
		a.bgPendingUpdates.Add(1)
	}
	select {
	case a.bgTaskCh <- op:
		return true
	default:
		if op.kind == bgTaskOpUpdated {
			a.bgPendingUpdates.Add(-1)
		}
		slog.Warn("dropping background task op due to full per-session queue",
			"session_id", a.sessionID,
			"op_kind", op.kind,
			"task_id", op.taskID,
		)
		return false
	}
}

func (a *SessionActor) runBgTaskWorker(ch <-chan bgTaskOp, done chan struct{}) {
	defer close(done)
	for op := range ch {
		a.processBgTaskOp(op)
	}
	if a.bgReconcileOnExit.Load() && a.bgSink != nil {
		ctx, cancel := context.WithTimeout(context.Background(), bgTaskShutdownDrainTimeout)
		_, _ = a.bgSink.ReconcileSessionHarnessClosed(ctx, a.sessionID, "harness_closed")
		cancel()
	}
}

func (a *SessionActor) processBgTaskOp(op bgTaskOp) {
	ctx, cancel := context.WithTimeout(context.Background(), bgTaskOpTimeout)
	defer cancel()

	switch op.kind {
	case bgTaskOpUpdated:
		defer a.bgPendingUpdates.Add(-1)
		if op.task == nil {
			return
		}
		recorded, err := a.bgSink.RecordObservedTask(ctx, op.task)
		if err != nil {
			slog.Warn("record observed background task failed",
				"session_id", a.sessionID,
				"task_id", op.task.GetTaskId(),
				"error", err,
			)
		}
		if op.pushFrame && a.liveFrameCh != nil && a.subscriberCount.Load() > 0 {
			outTask := op.task
			if recorded != nil {
				if calibrated := calibrateTaskCapabilitiesForSession(recorded, op.sessionWritable); calibrated != nil {
					outTask = calibrated
				}
			}
			ts := op.timestampMs
			if ts <= 0 {
				ts = time.Now().UnixMilli()
			}
			frame := &corev1.SessionServerFrame{
				SessionId:       a.sessionID,
				Seq:             0,
				TimestampUnixMs: ts,
				Event: &corev1.SessionServerFrame_BackgroundTaskUpdated{
					BackgroundTaskUpdated: outTask,
				},
			}
			select {
			case a.liveFrameCh <- frame:
			case <-ctx.Done():
				slog.Warn("dropping background task updated live frame due to backpressure",
					"session_id", a.sessionID,
					"task_id", outTask.GetTaskId(),
				)
			case <-a.stopCh:
			case <-a.doneCh:
			}
		}

	case bgTaskOpLogChunk:
		if op.taskID == "" || len(op.chunk) == 0 {
			return
		}
		if err := a.bgSink.AppendObservedLog(ctx, a.sessionID, op.taskID, op.chunk); err != nil {
			slog.Warn("append observed background task log failed",
				"session_id", a.sessionID,
				"task_id", op.taskID,
				"error", err,
			)
		}

	case bgTaskOpEvent:
		if op.taskID == "" || op.event == nil {
			return
		}
		if err := a.bgSink.AppendObservedEvent(ctx, op.taskID, op.event); err != nil {
			slog.Warn("append observed background task event failed",
				"session_id", a.sessionID,
				"task_id", op.taskID,
				"error", err,
			)
		}

	case bgTaskOpReconcileClosed:
		reconciled, err := a.bgSink.ReconcileSessionHarnessClosed(ctx, a.sessionID, op.reason)
		if err != nil {
			slog.Warn("reconcile background tasks on harness closed failed",
				"session_id", a.sessionID,
				"reason", op.reason,
				"error", err,
			)
			return
		}
		if !op.pushFrame || len(reconciled) == 0 || a.liveFrameCh == nil || a.subscriberCount.Load() <= 0 {
			return
		}
		nowMs := time.Now().UnixMilli()
		for _, rec := range reconciled {
			calibrated := calibrateTaskCapabilitiesForSession(rec, false)
			if calibrated == nil {
				continue
			}
			frame := &corev1.SessionServerFrame{
				SessionId:       a.sessionID,
				Seq:             0,
				TimestampUnixMs: nowMs,
				Event: &corev1.SessionServerFrame_BackgroundTaskUpdated{
					BackgroundTaskUpdated: calibrated,
				},
			}
			select {
			case a.liveFrameCh <- frame:
			case <-ctx.Done():
				return
			case <-a.stopCh:
				return
			case <-a.doneCh:
				return
			}
		}
	}
}

// shutdownBgQueueInLoop 仅在 SessionActor.loop() 退出 defer 中（close(a.doneCh) 之前）调用，
// 在必要时标记停机收敛并关闭通道，使后台单消费者排空所有积压操作后优雅退出。
func (a *SessionActor) shutdownBgQueueInLoop() {
	if a.bgSink != nil && (a.harness != nil || len(a.liveObservedTaskIDs) > 0 || a.bgSink.CountLiveExternalTasks(a.sessionID) > 0) {
		a.bgReconcileOnExit.Store(true)
		a.ensureBgWorkerStarted()
	}
	clear(a.liveObservedTaskIDs)
	clear(a.observedTasks)
	clear(a.terminalObservedTaskIDs)
	if a.bgWorkerStarted && a.bgTaskCh != nil {
		close(a.bgTaskCh)
		a.bgTaskCh = nil
	}
}

// waitBgWorker 等待本会话后台任务保序消费者排空退出（带 ctx 与保底超时保护），
// 防止 DeleteSession 清理期间仍存在并发写盘竞态。
func (a *SessionActor) waitBgWorker(ctx context.Context) {
	a.metaMu.RLock()
	done := a.bgWorkerDone
	a.metaMu.RUnlock()
	if done == nil {
		return
	}
	if ctx == nil {
		timer := time.NewTimer(bgTaskShutdownDrainTimeout)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
		}
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
		fallback := time.NewTimer(500 * time.Millisecond)
		select {
		case <-done:
		case <-fallback.C:
		}
		fallback.Stop()
	}
}

// scheduleReconcileHarnessClosed 在底层 HarnessSession 休眠、脱离、重启或换段边界调用（仅在 loop() 内），
// 通过每会话保序队列异步收敛残留外部活跃任务为 UNKNOWN 并向订阅者直推 seq=0 更新帧。
func (a *SessionActor) scheduleReconcileHarnessClosed(reason string, pushFrame bool) {
	clear(a.liveObservedTaskIDs)
	clear(a.observedTasks)
	clear(a.terminalObservedTaskIDs)
	if a.bgSink == nil {
		return
	}
	r := strings.TrimSpace(reason)
	if r == "" {
		r = "harness_closed"
	}
	a.enqueueBgTaskOp(bgTaskOp{
		kind:      bgTaskOpReconcileClosed,
		reason:    r,
		pushFrame: pushFrame,
	})
}

// hasLiveExternalTasks 报告当前会话是否存在活跃的外部异步命令、非持久定时任务或运行中 ACP 终端，
// 用于在 idleTTL 休眠与冷 Actor 驱逐时保护后台运行任务不被误杀。
func (a *SessionActor) hasLiveExternalTasks() bool {
	if a.bgSink == nil {
		return false
	}
	if a.bgSink.CountLiveExternalTasks(a.sessionID) > 0 {
		return true
	}
	return a.bgPendingUpdates.Load() > 0 && len(a.liveObservedTaskIDs) > 0
}

func (a *SessionActor) trackObservedTaskLiveness(task *corev1.BackgroundTaskSummary) {
	if task == nil || strings.TrimSpace(task.GetTaskId()) == "" {
		return
	}
	if a.liveObservedTaskIDs == nil {
		a.liveObservedTaskIDs = make(map[string]struct{})
	}
	tid := strings.TrimSpace(task.GetTaskId())
	if a.isUserStoppedTask(tid) && background.IsTaskStatusActive(task.GetStatus()) {
		delete(a.liveObservedTaskIDs, tid)
		return
	}
	if task.GetCategory() != corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER &&
		background.IsTaskStatusActive(task.GetStatus()) {
		if termTs, terminated := a.terminalObservedTaskIDs[tid]; terminated &&
			(task.GetUpdatedUnixMs() <= 0 || task.GetUpdatedUnixMs() <= termTs) {
			delete(a.liveObservedTaskIDs, tid)
			return
		}
	}
	isLiveExternal := false
	switch task.GetCategory() {
	case corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND:
		isLiveExternal = task.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING
	case corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER:
		durable := task.GetScheduleMeta() != nil && task.GetScheduleMeta().GetDurable()
		isLiveExternal = !durable && background.IsTaskStatusActive(task.GetStatus())
	case corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL,
		corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY,
		corev1.TaskCategory_TASK_CATEGORY_USER_QUICK_SHELL:
		isLiveExternal = task.GetStatus() == corev1.TaskStatus_TASK_STATUS_RUNNING
	}
	if isLiveExternal {
		a.liveObservedTaskIDs[tid] = struct{}{}
	} else {
		delete(a.liveObservedTaskIDs, tid)
	}
	becameBlocker, clearedBlocker := a.trackObservedTaskForForeground(task)
	if becameBlocker {
		a.noteAsyncWaiterDispatched()
	}
	if becameBlocker || clearedBlocker {
		a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
		if clearedBlocker {
			a.maybeTriggerPendingCutoverAfterWaiterCleared(nil)
		}
	}
}

func (a *SessionActor) handleObservedBackgroundTaskUpdated(ev contracts.CanonicalEvent) {
	if ev.BackgroundTask == nil || strings.TrimSpace(ev.BackgroundTask.GetTaskId()) == "" {
		return
	}
	cloned, ok := proto.Clone(ev.BackgroundTask).(*corev1.BackgroundTaskSummary)
	if !ok || cloned == nil {
		return
	}

	nowMs := ev.TimestampUnixMs
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}

	cloned.SessionId = a.sessionID
	if strings.TrimSpace(cloned.WorkspaceRoot) == "" {
		cloned.WorkspaceRoot = a.session.WorkspaceRoot
	}
	if cloned.Scope == corev1.TaskScope_TASK_SCOPE_UNSPECIFIED {
		cloned.Scope = corev1.TaskScope_TASK_SCOPE_SESSION
	}
	if cloned.Category == corev1.TaskCategory_TASK_CATEGORY_UNSPECIFIED {
		if cloned.ScheduleMeta != nil {
			cloned.Category = corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER
		} else {
			cloned.Category = corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND
		}
	}
	if cloned.LogFormat == corev1.TaskLogFormat_TASK_LOG_FORMAT_UNSPECIFIED {
		if cloned.Category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			cloned.LogFormat = corev1.TaskLogFormat_TASK_LOG_FORMAT_STRUCTURED_TIMELINE
		} else {
			cloned.LogFormat = corev1.TaskLogFormat_TASK_LOG_FORMAT_ANSI_STREAM
		}
	}
	if cloned.Status == corev1.TaskStatus_TASK_STATUS_UNSPECIFIED {
		if cloned.Category == corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER {
			cloned.Status = corev1.TaskStatus_TASK_STATUS_SCHEDULED
		} else {
			cloned.Status = corev1.TaskStatus_TASK_STATUS_RUNNING
		}
	}
	if cloned.CreatedUnixMs <= 0 {
		cloned.CreatedUnixMs = nowMs
	}
	if cloned.UpdatedUnixMs <= 0 {
		cloned.UpdatedUnixMs = nowMs
	}

	if a.isUserStoppedTask(cloned.GetTaskId()) && !background.IsTaskStatusActive(cloned.GetStatus()) {
		if cloned.Status == corev1.TaskStatus_TASK_STATUS_FAILED {
			cloned.Status = corev1.TaskStatus_TASK_STATUS_CANCELLED
		}
		cloned.StatusReason = "stopped_by_user"
	}

	sessionWritable := a.isSessionWritableForAgentStop()
	calibrated := calibrateTaskCapabilitiesForSession(cloned, sessionWritable)
	if calibrated == nil {
		return
	}

	a.trackObservedTaskLiveness(calibrated)

	if a.bgSink != nil {
		if sinkCopy, ok := proto.Clone(calibrated).(*corev1.BackgroundTaskSummary); ok && sinkCopy != nil {
			// 先经单消费者完成 RecordObservedTask 注册内存槽与落盘，再向活流推送 seq=0 摘要，
			// 杜绝客户端收到更新后立刻 WatchBackground 撞上 NOT_FOUND 竞态导致实时日志预览失效。
			if a.enqueueBgTaskOp(bgTaskOp{
				kind:            bgTaskOpUpdated,
				task:            sinkCopy,
				taskID:          sinkCopy.GetTaskId(),
				pushFrame:       true,
				timestampMs:     nowMs,
				sessionWritable: sessionWritable,
			}) {
				return
			}
		}
	}

	// 无 bgSink 或保序队列满溢兜底时直接纯内存直推（seq = 0，严禁写入 SQLite events 表或递增 LatestSeq）。
	a.fanoutLiveFrame(&corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		Seq:             0,
		TimestampUnixMs: nowMs,
		Event: &corev1.SessionServerFrame_BackgroundTaskUpdated{
			BackgroundTaskUpdated: calibrated,
		},
	})
}

func (a *SessionActor) handleObservedBackgroundTaskLogChunk(ev contracts.CanonicalEvent) {
	if a.bgSink == nil {
		return
	}
	tid := strings.TrimSpace(ev.BackgroundTaskID)
	if tid == "" || len(ev.BackgroundTaskLogChunk) == 0 {
		return
	}
	chunk := make([]byte, len(ev.BackgroundTaskLogChunk))
	copy(chunk, ev.BackgroundTaskLogChunk)
	a.enqueueBgTaskOp(bgTaskOp{
		kind:   bgTaskOpLogChunk,
		taskID: tid,
		chunk:  chunk,
	})
}

func (a *SessionActor) handleObservedBackgroundTaskEvent(ev contracts.CanonicalEvent) {
	if a.bgSink == nil {
		return
	}
	tid := strings.TrimSpace(ev.BackgroundTaskID)
	if tid == "" || ev.BackgroundTaskEvent == nil {
		return
	}
	evClone, ok := proto.Clone(ev.BackgroundTaskEvent).(*corev1.TaskTimelineEvent)
	if !ok || evClone == nil {
		return
	}
	a.enqueueBgTaskOp(bgTaskOp{
		kind:   bgTaskOpEvent,
		taskID: tid,
		event:  evClone,
	})
}

// isSessionWritableForAgentStop 仅在 SessionActor.loop() 内调用，判断当前会话是否允许用户通过对话请求 Agent 停止外部后台任务。
func (a *SessionActor) isSessionWritableForAgentStop() bool {
	if a.session.ArchivedUnixMs != 0 {
		return false
	}
	if a.currentControlMode() == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return false
	}
	if a.continuationReadOnly {
		return false
	}
	if a.continuationOp != nil && a.continuationOp.reconcileRequired {
		return false
	}
	if a.session.ContinuationState == corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
		return false
	}
	return true
}

func isSnapshotSessionWritableForAgentStop(
	sess *contracts.SessionRecord,
	activeCont *corev1.ContinuationOperation,
	activeActor *SessionActor,
) bool {
	if sess == nil || sess.ArchivedUnixMs != 0 {
		return false
	}
	ctrlMode := contracts.NormalizeSessionControlMode(sess.ControlMode, sess.SubSessionDepth, sess.ParentSessionID)
	if activeActor != nil {
		ctrlMode = activeActor.ControlMode()
		if activeActor.IsContinuationReadOnly() {
			return false
		}
	}
	if ctrlMode == corev1.SessionControlMode_SESSION_CONTROL_MODE_AI_MANAGED {
		return false
	}
	if sess.ContinuationState == corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
		return false
	}
	if activeCont != nil && activeCont.GetPhase() == corev1.ContinuationPhase_CONTINUATION_PHASE_RECONCILE_REQUIRED {
		return false
	}
	return true
}

func calibrateTaskCapabilitiesForSession(task *corev1.BackgroundTaskSummary, sessionWritable bool) *corev1.BackgroundTaskSummary {
	if task == nil {
		return nil
	}
	cloned, ok := proto.Clone(task).(*corev1.BackgroundTaskSummary)
	if !ok || cloned == nil {
		return nil
	}
	caps := background.ComputeTaskCapabilitiesForTask(
		cloned.GetCategory(),
		cloned.GetStatus(),
		cloned.GetScheduleMeta(),
		cloned.GetSourceEngine(),
		cloned.GetExternalTaskId(),
	)
	if !sessionWritable {
		caps.CanRequestAgentStop = false
	}
	cloned.Capabilities = caps
	return cloned
}

func calibrateSessionTasks(tasks []*corev1.BackgroundTaskSummary, sessionWritable bool) []*corev1.BackgroundTaskSummary {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]*corev1.BackgroundTaskSummary, 0, len(tasks))
	for _, t := range tasks {
		if ct := calibrateTaskCapabilitiesForSession(t, sessionWritable); ct != nil {
			out = append(out, ct)
		}
	}
	return out
}

type toolCallUserStopLookup interface {
	IsToolCallUserStopped(sessionID, toolCallID string) bool
}

// StopExternalBackgroundTask 向本会话当前活跃底层 Harness 派发协议原生单任务直停指令（如 Claude Code stop_task），
// 仅停止目标后台子任务而不中断当前活跃回合；本方法经 metaMu 无阻塞读取 Harness，不进入 Actor.loop()。
func (a *SessionActor) StopExternalBackgroundTask(ctx context.Context, externalTaskID string) error {
	if a == nil {
		return contracts.ErrNotFound
	}
	a.metaMu.RLock()
	h := a.harness
	a.metaMu.RUnlock()
	if h == nil {
		return contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonTaskNotDirectlyStoppable,
			"session harness is not active",
			nil,
		)
	}
	stopper, ok := h.(contracts.BackgroundTaskStopper)
	if !ok || stopper == nil {
		return contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonTaskNotDirectlyStoppable,
			"harness does not support protocol-native direct background task stop",
			nil,
		)
	}
	return stopper.StopBackgroundTask(ctx, externalTaskID)
}

// NotifyUserStoppedBackgroundTask 在用户于前端手动直停后台任务成功后登记止损标记并向活流直推
// seq=0 的 BackgroundTaskUpdated 帧，使客户端按 tool_call_id 原位收敛原始 Timeline 段落而不新建失败条目。
func (a *SessionActor) NotifyUserStoppedBackgroundTask(ctx context.Context, ev contracts.TaskUserStoppedEvent) {
	if a == nil || ev.Summary == nil {
		return
	}
	tid := strings.TrimSpace(ev.Summary.GetTaskId())
	tcid := strings.TrimSpace(ev.Summary.GetToolCallId())

	calibrated := calibrateTaskCapabilitiesForSession(ev.Summary, false)
	if calibrated == nil {
		return
	}
	calibrated.SessionId = a.sessionID
	calibrated.StatusReason = "stopped_by_user"

	a.metaMu.Lock()
	if tid != "" {
		if a.userStoppedTaskIDs == nil {
			a.userStoppedTaskIDs = make(map[string]struct{})
		}
		a.userStoppedTaskIDs[tid] = struct{}{}
	}
	if tcid != "" {
		if a.userStoppedToolCalls == nil {
			a.userStoppedToolCalls = make(map[string]struct{})
		}
		a.userStoppedToolCalls[tcid] = struct{}{}
	}
	a.pendingUserStopped = append(a.pendingUserStopped, calibrated)
	a.metaMu.Unlock()

	// 通过不可丢弃的合并唤醒信号交给 Actor 主循环串行收敛 observedTasks / liveObservedTaskIDs 并扇出帧，
	// 即使 liveFrameCh 满溢也绝不丢失内部状态收敛与前景阶段重算。
	if a.userStoppedTaskWakeCh != nil {
		select {
		case a.userStoppedTaskWakeCh <- struct{}{}:
		default:
		}
	}
	_ = ctx
}

// drainPendingUserStoppedTasks 仅在 SessionActor.loop() 内调用，可靠排空全部用户直停后台任务并扇出更新帧。
func (a *SessionActor) drainPendingUserStoppedTasks() {
	a.metaMu.Lock()
	if len(a.pendingUserStopped) == 0 {
		a.metaMu.Unlock()
		return
	}
	batch := a.pendingUserStopped
	a.pendingUserStopped = nil
	a.metaMu.Unlock()

	for _, task := range batch {
		if task == nil {
			continue
		}
		a.trackObservedTaskLiveness(task)
		nowMs := task.GetUpdatedUnixMs()
		if nowMs <= 0 {
			nowMs = time.Now().UnixMilli()
		}
		a.fanoutLiveFrame(&corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			Seq:             0,
			TimestampUnixMs: nowMs,
			Event: &corev1.SessionServerFrame_BackgroundTaskUpdated{
				BackgroundTaskUpdated: task,
			},
		})
	}
}

func (a *SessionActor) isUserStoppedTask(taskID string) bool {
	tid := strings.TrimSpace(taskID)
	if a == nil || tid == "" {
		return false
	}
	a.metaMu.RLock()
	_, ok := a.userStoppedTaskIDs[tid]
	a.metaMu.RUnlock()
	return ok
}

func (a *SessionActor) isToolCallUserStopped(toolCallID string) bool {
	tcid := strings.TrimSpace(toolCallID)
	if a == nil || tcid == "" {
		return false
	}
	a.metaMu.RLock()
	_, ok := a.userStoppedToolCalls[tcid]
	a.metaMu.RUnlock()
	if ok {
		return true
	}
	if lookup, ok := a.bgSink.(toolCallUserStopLookup); ok && lookup != nil {
		return lookup.IsToolCallUserStopped(a.sessionID, tcid)
	}
	return false
}

// ==============================
// 池级后台任务直停与手动终止通知桥接（供 internal/app 注入 BackgroundManager）
// ==============================

// StopExternalBackgroundTask 将来自 BackgroundManager 的协议原生外部任务直停请求路由至目标会话 Actor。
func (p *DaemonCorePool) StopExternalBackgroundTask(ctx context.Context, sessionID, sourceEngine, externalTaskID string) error {
	if p == nil {
		return contracts.ErrNotFound
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return fmt.Errorf("%w: session_id is required", contracts.ErrInvalidArgument)
	}
	p.mu.RLock()
	actor := p.actors[sid]
	p.mu.RUnlock()
	if actor == nil {
		return contracts.NewCodedError(
			contracts.ErrPreconditionFailed,
			contracts.ReasonTaskNotDirectlyStoppable,
			"target session is not active",
			nil,
		)
	}
	return actor.StopExternalBackgroundTask(ctx, externalTaskID)
}

// NotifyUserStoppedBackgroundTask 将用户手动直停结果桥接至对应会话 Actor，
// 以记录 tool_call_id 止损标记并向订阅活流广播 seq=0 更新帧。
func (p *DaemonCorePool) NotifyUserStoppedBackgroundTask(ctx context.Context, ev contracts.TaskUserStoppedEvent) {
	if p == nil || ev.Summary == nil {
		return
	}
	sid := strings.TrimSpace(ev.SessionID)
	if sid == "" {
		sid = strings.TrimSpace(ev.Summary.GetSessionId())
	}
	if sid == "" {
		return
	}
	p.mu.RLock()
	actor := p.actors[sid]
	p.mu.RUnlock()
	if actor == nil {
		return
	}
	actor.NotifyUserStoppedBackgroundTask(ctx, ev)
}
