package daemon

import (
	"strings"
	"time"
	"unicode"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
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
	var asyncWaitClone *corev1.SessionAsyncWaitSummary
	if a.asyncWaitSummary != nil {
		asyncWaitClone = proto.Clone(a.asyncWaitSummary).(*corev1.SessionAsyncWaitSummary)
	}
	foregroundPhase := a.foregroundPhase
	if foregroundPhase == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_UNSPECIFIED {
		if a.waitingForDecision || a.hasPendingApprovalsFast() {
			foregroundPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_DECISION
		} else if a.session.ActiveTurnID != "" && a.session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING {
			foregroundPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
		} else {
			foregroundPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_IDLE
		}
	}
	state := &corev1.SessionRuntimeState{
		Revision:               a.runtimeStateRev,
		ActiveTurnId:           a.session.ActiveTurnID,
		TurnStatus:             a.session.TurnStatus,
		WaitingForDecision:     a.waitingForDecision,
		WaitingDecisionTurnId:  a.waitingDecisionTurnID,
		HarnessState:           a.resolveHarnessRuntimeState(),
		ModeSwitchPending:      a.pendingModeSwitch != nil,
		WorkspaceSyncPending:   a.pendingWorkspaceSync != nil,
		InterruptPending:       a.drainingTurnID != "",
		Queue:                  a.delivery.snapshot(),
		ApprovalExecutions:     a.SnapshotApprovalExecutions(),
		TurnEndArchivePending:  turnEndArchivePending,
		TurnEndArchiveAction:   turnEndArchiveAction,
		PromptSuggestion:       a.promptSuggestion,
		PromptSuggestionTurnId: a.promptSuggestionTurnID,
		ForegroundPhase:        foregroundPhase,
		AsyncWait:              asyncWaitClone,
		LastMainActivityUnixMs: a.lastMainActivityMs,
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
	fallbackPhase := corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_IDLE
	if activeTurnID != "" {
		fallbackPhase = corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE
	}
	return &corev1.SessionRuntimeState{
		Revision:           0,
		ActiveTurnId:       activeTurnID,
		HarnessState:       harnessState,
		ApprovalExecutions: a.SnapshotApprovalExecutions(),
		ForegroundPhase:    fallbackPhase,
	}
}

const maxPromptSuggestionRunes = 400

// normalizePromptSuggestion 清洗引擎原生预测文本：规整换行与控制字符、去除首尾空白并按上限截断。
func normalizePromptSuggestion(raw string) string {
	trimmed := strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(raw, "\r\n", "\n"), "\r", "\n"))
	if trimmed == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	runeCount := 0
	for _, r := range trimmed {
		if r == '\t' {
			r = ' '
		} else if unicode.IsControl(r) && r != '\n' {
			continue
		}
		if runeCount >= maxPromptSuggestionRunes {
			break
		}
		b.WriteRune(r)
		runeCount++
	}
	return strings.TrimSpace(b.String())
}

// handlePromptSuggestionUpdatedEvent 更新会话内存态的引擎原生输入预测并广播 RuntimeStateChangedEvent。
//
// 严格遵循纯内存瞬时不落盘原则，并防迟到预测污染新一轮活跃回合：
// - 忽略外部子代理产生的预测；
// - 若当前已有活跃运行回合且事件未显式绑定该活跃回合，则视作上一轮迟到通知直接丢弃；
// - 清洗后为空串表示引擎撤回或清空旧预测。
func (a *SessionActor) handlePromptSuggestionUpdatedEvent(ev contracts.CanonicalEvent) {
	if strings.TrimSpace(ev.SubagentID) != "" {
		return
	}
	evTurnID := strings.TrimSpace(ev.TurnID)
	if a.session.ActiveTurnID != "" &&
		a.session.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING &&
		(evTurnID == "" || evTurnID != a.session.ActiveTurnID) {
		return
	}
	nextText := normalizePromptSuggestion(ev.PromptSuggestion)
	if nextText != "" {
		if a.waitingForDecision {
			return
		}
		if a.session.ActiveTurnID == "" && a.session.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
			return
		}
	}
	nextTurnID := ""
	if nextText != "" {
		nextTurnID = evTurnID
		if nextTurnID == "" {
			nextTurnID = a.lastSettledTurnID
		}
	}
	if a.promptSuggestion == nextText && a.promptSuggestionTurnID == nextTurnID {
		return
	}
	a.promptSuggestion = nextText
	a.promptSuggestionTurnID = nextTurnID
	a.publishRuntimeStateChanged()
}
