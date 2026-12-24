package daemon

import (
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 内部权威 SessionRuntimeState 投影与事件下发（BUG 0112）
// ==============================

// resolveHarnessRuntimeState 根据 Actor 当前内存状态计算权威 Harness 运行态枚举。
// 仅由 SessionActor 主循环 goroutine 调用。
func (a *SessionActor) resolveHarnessRuntimeState() corev1.HarnessRuntimeState {
	if a.reopeningHarness {
		return corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_REOPENING
	}
	if a.waking.Load() || a.pendingWakeTurn != nil {
		return corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_WAKING
	}
	if a.harness != nil {
		return corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_ACTIVE
	}
	return corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_DORMANT
}

// buildRuntimeStateLocked 构造当前 Actor 的权威 SessionRuntimeState 副本，并刷新跨协程只读镜像。
// 仅由 SessionActor 主循环 goroutine 调用。
func (a *SessionActor) buildRuntimeStateLocked() *corev1.SessionRuntimeState {
	turnEndArchivePending := a.pendingArchive != nil
	turnEndArchiveAction := corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_UNSPECIFIED
	if a.pendingArchive != nil {
		turnEndArchiveAction = a.pendingArchive.worktreeAction
	}
	state := &corev1.SessionRuntimeState{
		Revision:              a.runtimeStateRev,
		ActiveTurnId:          a.session.ActiveTurnID,
		TurnStatus:            a.session.TurnStatus,
		WaitingForDecision:    a.waitingForDecision,
		WaitingDecisionTurnId: a.waitingDecisionTurnID,
		HarnessState:          a.resolveHarnessRuntimeState(),
		ModeSwitchPending:     a.pendingModeSwitch != nil,
		WorkspaceSyncPending:  a.pendingWorkspaceSync != nil,
		InterruptPending:      a.drainingTurnID != "",
		Queue:                 a.delivery.snapshot(),
		ApprovalExecutions:    a.SnapshotApprovalExecutions(),
		TurnEndArchivePending: turnEndArchivePending,
		TurnEndArchiveAction:  turnEndArchiveAction,
	}
	a.metaMu.Lock()
	a.runtimeStateMirror = proto.Clone(state).(*corev1.SessionRuntimeState)
	a.metaMu.Unlock()
	return state
}

// publishRuntimeStateChanged 递增单调修订号、刷新镜像并向所有活跃流订阅者广播 RuntimeStateChangedEvent。
// 仅由 SessionActor 主循环 goroutine 调用。
func (a *SessionActor) publishRuntimeStateChanged() {
	a.runtimeStateRev++
	state := a.buildRuntimeStateLocked()
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: time.Now().UnixMilli(),
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_RuntimeStateChanged{
			RuntimeStateChanged: &corev1.RuntimeStateChangedEvent{
				RuntimeState: state,
			},
		},
	}
	a.fanoutLiveFrame(frame)
}

// SnapshotRuntimeState 供外部（如 GetSessionSnapshot）免阻塞读取最新权威 SessionRuntimeState 副本。
func (a *SessionActor) SnapshotRuntimeState() *corev1.SessionRuntimeState {
	a.metaMu.RLock()
	mirror := a.runtimeStateMirror
	a.metaMu.RUnlock()
	if mirror != nil {
		cloned := proto.Clone(mirror).(*corev1.SessionRuntimeState)
		// 实时同步 waking 原子标记，防止主循环外刚进入唤醒态时镜像尚未翻转。
		if a.waking.Load() && cloned.HarnessState == corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_DORMANT {
			cloned.HarnessState = corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_WAKING
		}
		return cloned
	}
	a.metaMu.RLock()
	activeTurnID := a.activeTurnIDMirror
	a.metaMu.RUnlock()
	harnessState := corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_DORMANT
	if a.waking.Load() {
		harnessState = corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_WAKING
	}
	return &corev1.SessionRuntimeState{
		Revision:           0,
		ActiveTurnId:       activeTurnID,
		HarnessState:       harnessState,
		ApprovalExecutions: a.SnapshotApprovalExecutions(),
	}
}
