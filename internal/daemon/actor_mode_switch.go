package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
)

// ==============================
// 私有权限模式无缝切换与轮次边界重启状态机
// ==============================

type pendingPermissionModeSwitch struct {
	optionID          string
	targetValue       string
	isYOLO            bool
	resumePrompt      string
	needsContinueTurn bool
}

// handlePermissionModeSwitch 承接底层 Harness 无法对话途中热切换权限模式（如 ACP 切入/切出 YOLO）的统一编排：
//   - 会话空闲：立即以同 Session / ExternalSessionID 按目标权限重建底层 Harness；
//   - 轮次运行中且存在在途工具调用：挂起切换并在当前工具全部落盘完成、准备发起下一次模型请求前的安全边界掐断重启并自动续跑；
//   - 轮次运行中且无在途工具调用：立即在安全边界完成前半轮结算、同 Session 重启底层 Harness 并自动发送续跑指令。
func (a *SessionActor) handlePermissionModeSwitch(
	ctx context.Context,
	cmdID string,
	optionID string,
	rawValue string,
) (*corev1.SendSessionCommandResponse, error) {
	targetValue := strings.TrimSpace(rawValue)
	if targetValue == "" {
		return nil, status.Error(codes.InvalidArgument, "permission mode value is required")
	}
	if a.onReopenHarness == nil {
		return nil, status.Errorf(codes.Unimplemented, "harness %s does not support runtime permission mode restart", a.session.HarnessKind.String())
	}

	isYOLO := contracts.IsYOLOPermissionMode(targetValue)
	pending := &pendingPermissionModeSwitch{
		optionID:          optionID,
		targetValue:       targetValue,
		isYOLO:            isYOLO,
		resumePrompt:      contracts.DefaultModeSwitchResumePrompt,
		needsContinueTurn: a.session.ActiveTurnID != "",
	}

	// 场景 A：会话当前空闲，立刻持久化目标权限配置并在 Actor 主循环外异步重启底层 Harness，
	// 立即返回 Accepted 避免因外部进程重启导致前端与 Actor 控制面卡死；仅发射一次 config_options_updated，不落盘 system_notice。
	if a.session.ActiveTurnID == "" {
		updatedOpts := contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, targetValue)
		seq, _, err := a.persistConfigOptionsIfChanged(ctx, "", updatedOpts, "")
		if err != nil {
			return nil, mapDomainError(err)
		}
		a.startAsyncReopen(reopenHarnessSpec{
			kind:       reopenKindModeIdle,
			targetMode: pending.targetValue,
			isYOLO:     pending.isYOLO,
		})
		ackMsg := "permission mode switch scheduled"
		a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: "", message: ackMsg})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     seq,
			TurnId:  "",
			Message: ackMsg,
		}, nil
	}

	updatedOpts := contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, targetValue)
	seq, _, err := a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, updatedOpts, "")
	if err != nil {
		return nil, mapDomainError(err)
	}

	// 场景 B：当前轮次正在运行。若切入 YOLO，先放行已挂起的 Harness 工具与非敏感外部 MCP/插件工具审批
	// （绝不放行虚拟项目挂载、越界派生或跨会话创建等敏感权限审批），让工具安全完成。
	if isYOLO {
		a.autoApprovePendingHarnessApprovalsForYOLO(ctx)
	}

	a.pauseDeliveries()
	a.pendingModeSwitch = pending

	// 场景 C：存在在途工具调用，等待本次工具调用全部完成后再于安全边界掐断重启并续跑。
	if len(a.activeToolCalls) > 0 {
		a.emitModeSwitchNotice(
			ctx,
			"info",
			"permission_mode_pending",
			modePendingNoticeText(isYOLO),
		)
		ackMsg := "permission mode switch scheduled at tool boundary"
		a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: a.session.ActiveTurnID, message: ackMsg})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     seq,
			TurnId:  a.session.ActiveTurnID,
			Message: ackMsg,
		}, nil
	}

	// 场景 D：轮次进行中但当前没有在途工具调用，已处于安全边界，立即掐断重启并自动续跑。
	if err := a.executeMidTurnModeCutover(ctx); err != nil {
		return nil, mapDomainError(err)
	}
	ackMsg := "permission mode switched and turn resumed"
	a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: a.session.ActiveTurnID, message: ackMsg})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: ackMsg,
	}, nil
}

// autoApprovePendingHarnessApprovalsForYOLO 在切入 YOLO 模式时自动放行挂起中的非敏感工具审批：
//   - 由 CanonicalEventApprovalRequested 登记在 a.harnessApprovalIDs 中的外部 Harness 审批；
//   - 经 onListYOLOAutoApproveExternalIDs 返回的外部 MCP / 常规插件工具审批（标记 autoApproveOnYOLO=true）。
// 严禁触碰虚拟项目挂载（request_project_mount）、越界派生（spawn_subsession）与跨会话创建（create_new_session）等敏感越权审批。
func (a *SessionActor) autoApprovePendingHarnessApprovalsForYOLO(ctx context.Context) {
	seen := make(map[string]struct{}, len(a.harnessApprovalIDs))
	ids := make([]string, 0, len(a.harnessApprovalIDs))
	for id := range a.harnessApprovalIDs {
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if a.onListYOLOAutoApproveExternalIDs != nil {
		for _, id := range a.onListYOLOAutoApproveExternalIDs(a.sessionID) {
			if id == "" {
				continue
			}
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			ids = append(ids, id)
		}
	}
	for _, approvalID := range ids {
		delete(a.harnessApprovalIDs, approvalID)
		_, _ = a.handleResolveApproval(
			ctx,
			"yolo_auto_"+uuid.NewString(),
			ClientIdentity{ID: "daemon-yolo-auto", Kind: "daemon"},
			&corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS,
				Reason:     "switched to full-auto permission mode",
			},
		)
	}
}

// executeMidTurnModeCutover 在轮次安全边界（当前工具调用已全部完成、下一次请求尚未推进）执行：
// 1) 将当前前半轮已产出的正文与工具调用结果正常落盘结算，保留完整时间线；
// 2) 递增 harnessGen 屏蔽旧连接关闭噪音，优雅中止并关闭旧 HarnessSession；
// 3) 使用相同顶层 Session / ExternalSessionID 按目标权限重建 HarnessSession；
// 4) 自动发送续跑指令（如「继续上述未完成的工作流程」）无缝继续未完成任务。
func (a *SessionActor) executeMidTurnModeCutover(ctx context.Context) error {
	pending := a.pendingModeSwitch
	if pending == nil {
		return nil
	}
	a.pendingModeSwitch = nil

	if ctx == nil {
		ctx = context.Background()
	}
	oldTurnID := a.session.ActiveTurnID
	nowMs := time.Now().UnixMilli()

	// 1. 屏蔽旧 Harness 后续异步事件，先以 COMPLETED 正常结算前半轮已落盘内容，避免向用户暴露伪失败或中止态。
	a.harnessGen++
	a.activeToolCalls = make(map[string]struct{})
	a.harnessApprovalIDs = make(map[string]struct{})

	if oldTurnID != "" {
		emptyTurn := ""
		completedStatus := corev1.TurnStatus_TURN_STATUS_COMPLETED
		undoCount := a.session.UndoCount
		statusUpd := &contracts.SessionStatusUpdate{
			ActiveTurnID:  &emptyTurn,
			TurnStatus:    &completedStatus,
			UndoCount:     &undoCount,
			UpdatedUnixMs: nowMs,
		}
		if a.session.ExternalSessionID != "" {
			extID := a.session.ExternalSessionID
			statusUpd.ExternalSessionID = &extID
		}
		assistantMsg := a.acc.finalize(a.sessionID, a.session.LatestSeq+1, nowMs)
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          oldTurnID,
			Event: &corev1.SessionServerFrame_TurnSettled{
				TurnSettled: &corev1.TurnSettledEvent{
					Status:    completedStatus,
					UndoCount: a.session.UndoCount,
				},
			},
		}
		_, _ = a.persistAndFanout(ctx, "turn_settled", frame, assistantMsg, statusUpd)
		a.session.ActiveTurnID = ""
		a.setActiveTurnID("")
		a.session.TurnStatus = completedStatus
		a.session.UpdatedUnixMs = nowMs
		a.endComputerTurn(ctx, oldTurnID, "turn_cutover")
		a.standbyBrowserTurn(ctx, "turn_cutover")
		a.releaseArtifactTurnLocks(oldTurnID, "turn_cutover")
	}

	// 2. BUG 0108: 将旧句柄中断、关闭与 onReopenHarness + 自动续跑迁出 Actor 主循环，杜绝冻结会话控制面。
	a.startAsyncReopen(reopenHarnessSpec{
		kind:              reopenKindModeCutover,
		targetMode:        pending.targetValue,
		isYOLO:            pending.isYOLO,
		oldTurnID:         a.driverTurnID(oldTurnID),
		interruptReason:   "permission_mode_switch_cutover",
		needsContinueTurn: pending.needsContinueTurn,
		resumePrompt:      pending.resumePrompt,
		resumeClientID:    "daemon-mode-switch",
		resumeCmdPrefix:   "mode_resume_",
	})
	return nil
}

// reopenHarnessInPlace 在保持顶层 SessionID、ExternalSessionID、订阅流与 seq 递增不变的前提下，
// 关闭旧底层 HarnessSession 并按目标权限参数创建并挂载新的 HarnessSession。
func (a *SessionActor) reopenHarnessInPlace(ctx context.Context, targetMode string) (uint64, error) {
	if a.onReopenHarness == nil {
		return 0, fmt.Errorf("%w: harness reopen callback is not configured", contracts.ErrUnsupported)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	oldGen := a.harnessGen
	oldPID := harnessProcessPID(a.harness)
	// 递增代次号以隔离旧连接关闭阶段可能发出的残留退出事件；同时合并消费待执行的挂载重建任务与防抖计时器。
	a.pendingWorkspaceSync = nil
	a.stopWorkspaceSyncTimer()
	a.harnessGen++

	oldHarness := a.harness
	oldToken := a.activeMCPToken
	a.setHarness(nil)
	a.activeMCPToken = ""
	if oldHarness != nil {
		a.scheduleReconcileHarnessClosed("harness_closed", true)
	}
	a.closeHarnessAsync(oldHarness, oldToken)

	recSnapshot := a.session
	_, dirty := a.overlayAuthoritativeProjectState(&recSnapshot)
	if targetMode != "" {
		recSnapshot.ConfigOptions = contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, targetMode)
	}
	var reopenOpts map[string]string
	if targetMode != "" {
		reopenOpts = contracts.HarnessOptionsForPermissionMode(targetMode)
	}
	reopenCtx, reopenCancel := withBoundedTimeout(ctx, defaultReopenHarnessTimeout)
	newHarness, newToken, err := a.onReopenHarness(reopenCtx, recSnapshot, reopenOpts)
	reopenCancel()
	if err != nil {
		a.setHarness(nil)
		slog.Warn("harness reopen failed",
			"session_id", a.sessionID,
			"old_gen", oldGen,
			"new_gen", a.harnessGen,
			"old_pid", oldPID,
			"target_mode", targetMode,
			"err", err,
		)
		return 0, err
	}

	a.setHarness(newHarness)
	a.activeMCPToken = newToken
	if newToken != "" {
		registerSinkSessionSecret(a.bgSink, a.sessionID, newToken)
	}
	a.drainingTurnID = ""
	a.touchActivity()
	slog.Info("harness reopened in place",
		"session_id", a.sessionID,
		"old_gen", oldGen,
		"new_gen", a.harnessGen,
		"old_pid", oldPID,
		"new_pid", harnessProcessPID(newHarness),
		"external_session_id", strings.TrimSpace(newHarness.ExternalSessionID()),
		"target_mode", targetMode,
	)
	if dirty {
		a.session.ProjectID = recSnapshot.ProjectID
		a.session.WorkspaceRoot = recSnapshot.WorkspaceRoot
		a.session.EffectiveCWD = recSnapshot.EffectiveCWD
		a.metaMu.Lock()
		a.effectiveCWD = strings.TrimSpace(recSnapshot.EffectiveCWD)
		a.metaMu.Unlock()
	}
	capsChanged := a.syncAuthoritativeCapabilities(newHarness)
	if extID := strings.TrimSpace(newHarness.ExternalSessionID()); extID != "" {
		a.session.ExternalSessionID = extID
	}

	// 合并新会话上报的 ConfigOptions，但保留本次目标权限模式当前值。
	var mergedOpts []*corev1.SessionConfigOption
	if cfgSess, ok := newHarness.(contracts.ConfigOptionsSession); ok {
		if liveOpts := cfgSess.ConfigOptions(); len(liveOpts) > 0 {
			mergedOpts = contracts.EnsureYOLOPermissionModeOption(liveOpts, targetMode)
		}
	}
	if len(mergedOpts) == 0 {
		mergedOpts = contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, targetMode)
	}

	seq, _, err := a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, mergedOpts, a.session.ExternalSessionID)
	if err != nil {
		return 0, err
	}

	a.startHarnessEventPump(newHarness.Events())
	if capsChanged {
		a.notifyCapabilitiesUpdated()
	}
	return seq, nil
}

func (a *SessionActor) emitModeSwitchNotice(ctx context.Context, level, code, message string, params ...map[string]string) {
	nowMs := time.Now().UnixMilli()
	var safeParams map[string]string
	if len(params) > 0 && len(params[0]) > 0 {
		safeParams = redact.SanitizeErrorMetadata(params[0])
	}
	frame := &corev1.SessionServerFrame{
		SessionId:       a.sessionID,
		TimestampUnixMs: nowMs,
		TurnId:          a.session.ActiveTurnID,
		Event: &corev1.SessionServerFrame_SystemNotice{
			SystemNotice: &corev1.SystemNoticeEvent{
				Level:   level,
				Code:    code,
				Message: message,
				Params:  safeParams,
			},
		},
	}
	_, _ = a.persistAndFanout(ctx, "system_notice", frame, nil, nil)
}

func modePendingNoticeText(isYOLO bool) string {
	if isYOLO {
		return "已预约切换为全自动模式，将在当前工具执行完成后重启会话并自动继续"
	}
	return "已预约切换权限模式，将在当前工具执行完成后重启会话并自动继续"
}

func modeResumingNoticeText(isYOLO bool) string {
	if isYOLO {
		return "已切换为全自动模式，正在继续未完成的工作流程"
	}
	return "已切换权限模式，正在继续未完成的工作流程"
}
