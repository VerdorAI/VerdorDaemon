package daemon

import (
	"context"
	"sort"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有前景静默双轨状态机与异步等待物判定（BUG 0195）
// ==============================

const (
	// defaultAsyncQuiesceAfterText 定义主会话在正文/思考流静默后转入 WAITING_ASYNC 的默认防抖窗口（2.5s）。
	defaultAsyncQuiesceAfterText = 2500 * time.Millisecond
	// defaultAsyncQuiesceAfterTool 定义主会话在工具调用完成但尚无新模型响应时转入 WAITING_ASYNC 的默认防抖窗口（4.0s），
	// 覆盖正常 1~3s LLM TTFT，避免每次工具调用间隙误闪等待态。
	defaultAsyncQuiesceAfterTool = 4000 * time.Millisecond
)

type mainActivityKind uint8

const (
	mainActivityNone mainActivityKind = iota
	mainActivityThinking
	mainActivityText
	mainActivityToolRunning
	mainActivityToolCompleted
	mainActivityOther
)

// observedTaskTrack 记录 Actor 主循环内存态观测到的外部/后台任务关键字段，
// 用于 5 条件 AND 门禁精确区分阻断型异步等待物与 IsDaemon/Durable 常驻任务。
type observedTaskTrack struct {
	taskID       string
	category     corev1.TaskCategory
	status       corev1.TaskStatus
	kind         string
	title        string
	durable      bool
	originTurnID string
	updatedMs    int64
}

func isSubagentActiveState(state string) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "running", "requires_action":
		return true
	default:
		return false
	}
}

// isCrossTurnCapableSubagent 判断该外部子代理是否属于协议上可跨父回合继续在后台存活的类型。
// Claude Agent (`claude-task:`)、Codex 协作子线程（`codex-thread:` / `codex-collab:`）与原生 ACP L1（`acp_native`）
// 在底层 Harness 存活期间可跨父回合持续运行；Antigravity 启发式子代理与 L2 `meta:` 绑定单回合。
func isCrossTurnCapableSubagent(snap *corev1.ExternalSubagentSnapshot) bool {
	if snap == nil {
		return false
	}
	id := strings.TrimSpace(snap.GetSubagentId())
	if strings.HasPrefix(id, "claude-task:") ||
		strings.HasPrefix(id, "codex-thread:") ||
		strings.HasPrefix(id, "codex-collab:") {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(snap.GetRecognitionTier()), "acp_native")
}

func isTaskTurnBlockingCandidate(track observedTaskTrack, activeTurnID string) (isSchedule bool, isCommand bool) {
	switch track.category {
	case corev1.TaskCategory_TASK_CATEGORY_SCHEDULE_OR_TIMER:
		if track.durable {
			return false, false
		}
		if track.status == corev1.TaskStatus_TASK_STATUS_SCHEDULED || track.status == corev1.TaskStatus_TASK_STATUS_RUNNING {
			return true, false
		}
		return false, false
	case corev1.TaskCategory_TASK_CATEGORY_EXTERNAL_ASYNC_COMMAND,
		corev1.TaskCategory_TASK_CATEGORY_ACP_HOSTED_TERMINAL,
		corev1.TaskCategory_TASK_CATEGORY_AGENT_PTY:
		if track.status != corev1.TaskStatus_TASK_STATUS_RUNNING {
			return false, false
		}
		if strings.EqualFold(strings.TrimSpace(track.kind), "daemon") {
			return false, false
		}
		if activeTurnID == "" || track.originTurnID != activeTurnID {
			return false, false
		}
		return false, true
	default:
		return false, false
	}
}

func (a *SessionActor) hasPendingApprovalsFast() bool {
	return len(a.harnessApprovalIDs) > 0 || len(a.pendingExternalApprovalIDs) > 0
}

func (a *SessionActor) hasMainActiveToolCalls() bool {
	for slot := range a.activeToolCalls {
		if !strings.Contains(slot, "\x00") {
			return true
		}
	}
	return false
}

// hasRunningExternalSubagents 报告当前会话内存中是否存在仍处于 running / requires_action 态的外部子代理。
func (a *SessionActor) hasRunningExternalSubagents() bool {
	for _, snap := range a.externalSubagents {
		if snap != nil && isSubagentActiveState(snap.GetState()) {
			return true
		}
	}
	return false
}

// collectTurnBlockingAsyncWaiters 汇总当前活跃回合下可触发前台 WAITING_ASYNC 的异步等待物：
//   - 本轮关联且运行中的外部子代理（`running` / `requires_action`，且归属当前活跃轮或无归属标记，防止上轮遗留跨回合子代理干扰本轮长思考）；
//   - 未结束的非持久定时/延时任务（`SCHEDULE_OR_TIMER && !durable && (SCHEDULED || RUNNING)`）；
//   - 本回合发起且仍在运行中的非守护后台命令/终端（`kind != "daemon" && originTurnID == activeTurnID`）。
//
// 严格排除 `IsDaemon=true` 常驻进程与 `Durable=true` 持久化 Cron，杜绝常驻开发服务器误触发等待态。
func (a *SessionActor) collectTurnBlockingAsyncWaiters(nowMs int64) *corev1.SessionAsyncWaitSummary {
	var (
		subCount    uint32
		schedCount  uint32
		cmdCount    uint32
		subs        []*corev1.ExternalSubagentSnapshot
		schedTracks []observedTaskTrack
		cmdTracks   []observedTaskTrack
	)
	activeTurn := a.session.ActiveTurnID
	for subID, snap := range a.externalSubagents {
		if snap == nil || !isSubagentActiveState(snap.GetState()) {
			continue
		}
		if origin := a.externalSubagentOriginTurns[subID]; origin != "" && activeTurn != "" && origin != activeTurn {
			continue
		}
		subCount++
		subs = append(subs, snap)
	}
	for _, tr := range a.observedTasks {
		isSched, isCmd := isTaskTurnBlockingCandidate(tr, activeTurn)
		if isSched {
			schedCount++
			schedTracks = append(schedTracks, tr)
		} else if isCmd {
			cmdCount++
			cmdTracks = append(cmdTracks, tr)
		}
	}
	if subCount == 0 && schedCount == 0 && cmdCount == 0 {
		return nil
	}

	sort.Slice(subs, func(i, j int) bool {
		if subs[i].GetUpdatedUnixMs() != subs[j].GetUpdatedUnixMs() {
			return subs[i].GetUpdatedUnixMs() > subs[j].GetUpdatedUnixMs()
		}
		return subs[i].GetSubagentId() < subs[j].GetSubagentId()
	})
	sort.Slice(schedTracks, func(i, j int) bool {
		if schedTracks[i].updatedMs != schedTracks[j].updatedMs {
			return schedTracks[i].updatedMs > schedTracks[j].updatedMs
		}
		return schedTracks[i].taskID < schedTracks[j].taskID
	})
	sort.Slice(cmdTracks, func(i, j int) bool {
		if cmdTracks[i].updatedMs != cmdTracks[j].updatedMs {
			return cmdTracks[i].updatedMs > cmdTracks[j].updatedMs
		}
		return cmdTracks[i].taskID < cmdTracks[j].taskID
	})

	summary := &corev1.SessionAsyncWaitSummary{
		ActiveSubagentCount: subCount,
		ActiveScheduleCount: schedCount,
		ActiveCommandCount:  cmdCount,
	}
	switch {
	case len(subs) > 0:
		summary.PrimarySubagentId = subs[0].GetSubagentId()
		summary.PrimaryTitle = utility.FirstNonBlank(subs[0].GetTitle(), subs[0].GetSubagentId())
	case len(schedTracks) > 0:
		summary.PrimaryTaskId = schedTracks[0].taskID
		summary.PrimaryTitle = schedTracks[0].title
	case len(cmdTracks) > 0:
		summary.PrimaryTaskId = cmdTracks[0].taskID
		summary.PrimaryTitle = cmdTracks[0].title
	}

	if a.foregroundPhase == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC &&
		a.asyncWaitSummary != nil && a.asyncWaitSummary.GetWaitingSinceUnixMs() > 0 {
		summary.WaitingSinceUnixMs = a.asyncWaitSummary.GetWaitingSinceUnixMs()
	} else {
		if nowMs <= 0 {
			nowMs = time.Now().UnixMilli()
		}
		summary.WaitingSinceUnixMs = nowMs
	}
	return summary
}

// hasTurnBlockingAsyncWaiters 报告当前是否存在任何存活异步等待物（包含跨回合遗留运行中子代理与阻断型定时/后台命令），
// 用于保护热切重启与 YOLO 切模不误杀在途子代理或定时器。
func (a *SessionActor) hasTurnBlockingAsyncWaiters() bool {
	if a.hasRunningExternalSubagents() {
		return true
	}
	return a.collectTurnBlockingAsyncWaiters(0) != nil
}

func (a *SessionActor) effectiveAsyncQuiesceDelays() (textDelay time.Duration, toolDelay time.Duration) {
	textDelay = a.asyncQuiesceTextDelay
	if textDelay <= 0 {
		textDelay = defaultAsyncQuiesceAfterText
	}
	toolDelay = a.asyncQuiesceToolDelay
	if toolDelay <= 0 {
		toolDelay = defaultAsyncQuiesceAfterTool
	}
	return textDelay, toolDelay
}

func (a *SessionActor) stopAsyncQuiesceTimer() {
	if a.asyncQuiesceTimer != nil {
		if !a.asyncQuiesceTimer.Stop() {
			select {
			case <-a.asyncQuiesceTimer.C:
			default:
			}
		}
		a.asyncQuiesceTimer = nil
	}
	a.asyncQuiesceTimerCh = nil
}

func (a *SessionActor) scheduleAsyncQuiesceTimer(delay time.Duration) {
	if delay <= 0 {
		delay = time.Millisecond
	}
	a.stopAsyncQuiesceTimer()
	a.asyncQuiesceTimer = time.NewTimer(delay)
	a.asyncQuiesceTimerCh = a.asyncQuiesceTimer.C
}

// resetTurnForegroundTracking 在开启新回合或回合彻底终结时重置主会话前景追踪状态与静默防抖定时器。
func (a *SessionActor) resetTurnForegroundTracking(nowMs int64, turnStarted bool) {
	a.stopAsyncQuiesceTimer()
	a.turnDispatchedAsyncWaiter = false
	a.lastMainEventKind = mainActivityNone
	if turnStarted {
		if nowMs <= 0 {
			nowMs = time.Now().UnixMilli()
		}
		a.lastMainActivityMs = nowMs
		a.foregroundPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
		a.asyncWaitSummary = nil
	} else {
		a.evaluateForegroundPhaseLocked(nowMs, false)
	}
}

// noteMainForegroundActivity 记录父主线（subagent_id == ""）的有效输出/思考/工具活动，
// 在原处于 WAITING_ASYNC 时 0ms 立即恢复 ACTIVE，并在满足异步等待条件时重设一次性静默防抖计时器。
func (a *SessionActor) noteMainForegroundActivity(kind mainActivityKind, nowMs int64) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	a.lastMainActivityMs = nowMs
	a.lastMainEventKind = kind
	a.evaluateForegroundPhaseLocked(nowMs, true)
}

// noteAsyncWaiterDispatched 标记当前活跃回合已实际派发或观测到阻断型异步等待物，
// 防止上轮残留的后台任务在新回合刚启动思考时提前劫持前景态。
func (a *SessionActor) noteAsyncWaiterDispatched() {
	if a.session.ActiveTurnID != "" && a.session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING {
		a.turnDispatchedAsyncWaiter = true
	}
}

func (a *SessionActor) computeDesiredForegroundPhaseLocked(nowMs int64) (
	phase corev1.SessionForegroundPhase,
	wait *corev1.SessionAsyncWaitSummary,
	scheduleDelay time.Duration,
) {
	if a.session.ActiveTurnID == "" || a.session.TurnStatus != corev1.TurnStatus_TURN_STATUS_RUNNING {
		if a.waitingForDecision || a.hasPendingApprovalsFast() {
			return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_DECISION, nil, 0
		}
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_IDLE, nil, 0
	}
	if a.reopeningHarness || a.waking.Load() || a.pendingWakeTurn != nil || a.delivery.hasActiveSteer() || len(a.delivery.steering) > 0 {
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE, nil, 0
	}
	if a.waitingForDecision || a.hasPendingApprovalsFast() {
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_DECISION, nil, 0
	}
	if a.hasMainActiveToolCalls() {
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE, nil, 0
	}
	if !a.turnDispatchedAsyncWaiter {
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE, nil, 0
	}
	if a.lastMainEventKind == mainActivityNone {
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE, nil, 0
	}
	waitSummary := a.collectTurnBlockingAsyncWaiters(nowMs)
	if waitSummary == nil {
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE, nil, 0
	}

	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	if a.lastMainActivityMs <= 0 {
		a.lastMainActivityMs = nowMs
	}
	textDelay, toolDelay := a.effectiveAsyncQuiesceDelays()
	requiredDelay := toolDelay
	if a.lastMainEventKind == mainActivityText || a.lastMainEventKind == mainActivityThinking {
		requiredDelay = textDelay
	}
	elapsedMs := nowMs - a.lastMainActivityMs
	if elapsedMs < 0 {
		elapsedMs = 0
	}
	elapsed := time.Duration(elapsedMs) * time.Millisecond
	if elapsed >= requiredDelay {
		return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC, waitSummary, 0
	}
	return corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE, nil, requiredDelay - elapsed
}

func asyncWaitSummaryEqual(a, b *corev1.SessionAsyncWaitSummary) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.GetActiveSubagentCount() == b.GetActiveSubagentCount() &&
		a.GetActiveScheduleCount() == b.GetActiveScheduleCount() &&
		a.GetActiveCommandCount() == b.GetActiveCommandCount() &&
		a.GetPrimarySubagentId() == b.GetPrimarySubagentId() &&
		a.GetPrimaryTaskId() == b.GetPrimaryTaskId() &&
		a.GetPrimaryTitle() == b.GetPrimaryTitle()
}

// evaluateForegroundPhaseLocked 按 5 条件 AND 门禁重算当前权威前景阶段；
// 阶段或等待摘要发生变化且 publishOnChange=true 时，主动推送 RuntimeStateChangedEvent，
// 仅在阶段枚举发生真实翻转时同步广播轻量的 SessionChangedNotice(action="runtime_phase_changed")。
func (a *SessionActor) evaluateForegroundPhaseLocked(nowMs int64, publishOnChange bool) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	prevPhase := a.foregroundPhase
	prevWait := a.asyncWaitSummary

	nextPhase, nextWait, nextDelay := a.computeDesiredForegroundPhaseLocked(nowMs)
	if nextDelay > 0 {
		a.scheduleAsyncQuiesceTimer(nextDelay)
	} else {
		a.stopAsyncQuiesceTimer()
	}

	// 从 WAITING_ASYNC 回到 ACTIVE（例如最后一个子代理或定时器完成唤醒父模型）时刷新主活动基线，
	// 避免前端用等待前的旧时间戳在回归瞬间误判 30s stalled。
	if prevPhase == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC &&
		nextPhase == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		a.lastMainActivityMs = nowMs
	}

	phaseChanged := nextPhase != prevPhase
	waitChanged := !asyncWaitSummaryEqual(prevWait, nextWait)
	a.foregroundPhase = nextPhase
	a.asyncWaitSummary = nextWait

	if !publishOnChange {
		a.buildRuntimeStateLocked()
		return
	}
	if phaseChanged || waitChanged {
		a.publishRuntimeStateChanged()
		if phaseChanged && a.noticeBus != nil {
			a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
				SessionId:          a.sessionID,
				Action:             "runtime_phase_changed",
				Title:              a.Title(),
				TurnStatus:         a.session.TurnStatus,
				LatestSeq:          a.session.LatestSeq,
				WaitingForDecision: a.waitingForDecision,
				ForegroundPhase:    nextPhase,
			})
		}
		return
	}
	a.buildRuntimeStateLocked()
}

func (a *SessionActor) handleAsyncQuiesceTimerFired() {
	a.asyncQuiesceTimer = nil
	a.asyncQuiesceTimerCh = nil
	a.evaluateForegroundPhaseLocked(time.Now().UnixMilli(), true)
}

// syncExternalSubagentsMirror 将主循环独占的 externalSubagents 表发布为跨协程只读镜像，
// 供 GetSessionSnapshot 在活跃 Harness 存活时直接读取跨回合运行中的子代理实况。
func (a *SessionActor) syncExternalSubagentsMirror() {
	snaps := a.snapshotExternalSubagents()
	a.metaMu.Lock()
	a.externalSubagentsMirror = snaps
	a.metaMu.Unlock()
}

// SnapshotExternalSubagents 线程安全地返回当前 Actor 内存态外部子代理快照副本。
func (a *SessionActor) SnapshotExternalSubagents() []*corev1.ExternalSubagentSnapshot {
	if a == nil {
		return nil
	}
	a.metaMu.RLock()
	mirror := a.externalSubagentsMirror
	a.metaMu.RUnlock()
	if len(mirror) == 0 {
		return nil
	}
	out := make([]*corev1.ExternalSubagentSnapshot, 0, len(mirror))
	for _, snap := range mirror {
		if snap != nil {
			out = append(out, proto.Clone(snap).(*corev1.ExternalSubagentSnapshot))
		}
	}
	return out
}

// convergeExternalSubagentsOnHarnessClosed 在底层 Harness 实际休眠、脱离、强杀或重启关闭时，
// 将所有残留的运行中外部子代理统一收敛为 unknown，避免进程已退但看板仍永久显示运行中。
func (a *SessionActor) convergeExternalSubagentsOnHarnessClosed(ctx context.Context, reason string) {
	nowMs := time.Now().UnixMilli()
	var updated []*corev1.ExternalSubagentSnapshot
	for _, snap := range a.externalSubagents {
		if snap == nil || !isSubagentActiveState(snap.GetState()) {
			continue
		}
		snap.State = "unknown"
		snap.UpdatedUnixMs = nowMs
		updated = append(updated, proto.Clone(snap).(*corev1.ExternalSubagentSnapshot))
	}
	if len(updated) == 0 {
		return
	}
	a.syncExternalSubagentsMirror()
	sort.Slice(updated, func(i, j int) bool {
		return updated[i].GetSubagentId() < updated[j].GetSubagentId()
	})
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = a.contextWithStop(defaultControlRPCTimeout)
		defer cancel()
	}
	for _, snap := range updated {
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          a.session.ActiveTurnID,
			Event: &corev1.SessionServerFrame_SubagentUpdated{
				SubagentUpdated: &corev1.SubagentUpdatedEvent{
					Subagent: snap,
				},
			},
		}
		if _, err := a.persistAndFanout(ctx, "subagent_updated", frame, nil, nil); err != nil {
			a.fanoutLiveFrame(frame)
		}
	}
	a.evaluateForegroundPhaseLocked(nowMs, true)
	_ = reason
}

// maybeTriggerPendingCutoverAfterWaiterCleared 在任一子代理或阻断型后台任务退场后复核安全边界：
// 当主/子工具槽位与全部阻断型异步等待物均已清零时，立即放行此前暂挂的权限/模型/思考深度切换或挂载重建。
func (a *SessionActor) maybeTriggerPendingCutoverAfterWaiterCleared(ctx context.Context) {
	if a.session.ActiveTurnID == "" || len(a.activeToolCalls) > 0 || a.hasTurnBlockingAsyncWaiters() {
		return
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = a.contextWithStop(defaultControlRPCTimeout)
		defer cancel()
	}
	if a.pendingModeSwitch != nil {
		_ = a.executeMidTurnModeCutover(ctx)
	} else if a.pendingWorkspaceSync != nil && a.workspaceSyncTimer == nil {
		_ = a.executeMidTurnWorkspaceSyncCutover(ctx)
	}
}

// trackObservedTaskForForeground 同步更新 observedTasks 元数据表并判定是否产生了新的阻断型等待物或清零事件。
func (a *SessionActor) trackObservedTaskForForeground(task *corev1.BackgroundTaskSummary) (becameActiveBlocker bool, clearedBlocker bool) {
	if task == nil || strings.TrimSpace(task.GetTaskId()) == "" {
		return false, false
	}
	if a.observedTasks == nil {
		a.observedTasks = make(map[string]observedTaskTrack)
	}
	tid := strings.TrimSpace(task.GetTaskId())
	activeTurn := a.session.ActiveTurnID
	prev, hadPrev := a.observedTasks[tid]
	wasSched, wasCmd := false, false
	if hadPrev {
		wasSched, wasCmd = isTaskTurnBlockingCandidate(prev, activeTurn)
	}

	durable := task.GetScheduleMeta() != nil && task.GetScheduleMeta().GetDurable()
	originTurn := prev.originTurnID
	if originTurn == "" && activeTurn != "" && background.IsTaskStatusActive(task.GetStatus()) {
		originTurn = activeTurn
	}
	updatedMs := task.GetUpdatedUnixMs()
	if updatedMs <= 0 {
		updatedMs = time.Now().UnixMilli()
	}
	next := observedTaskTrack{
		taskID:       tid,
		category:     task.GetCategory(),
		status:       task.GetStatus(),
		kind:         strings.TrimSpace(task.GetKind()),
		title:        strings.TrimSpace(task.GetTitle()),
		durable:      durable,
		originTurnID: originTurn,
		updatedMs:    updatedMs,
	}

	if background.IsTaskStatusActive(next.status) {
		a.observedTasks[tid] = next
	} else {
		delete(a.observedTasks, tid)
	}

	nowSched, nowCmd := isTaskTurnBlockingCandidate(next, activeTurn)
	wasBlocker := wasSched || wasCmd
	nowBlocker := nowSched || nowCmd
	return !wasBlocker && nowBlocker, wasBlocker && !nowBlocker
}
