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
	modelOptionID     string
	targetModel       string
	effortOptionID    string
	targetEffort      string
	prevConfigOptions []*corev1.SessionConfigOption
	prevModelProvider string
	prevModelID       string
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
	if a.delivery.hasActiveSteer() || len(a.delivery.steerDeferred) > 0 || a.delivery.boundary.stopping != "" {
		return nil, status.Error(codes.FailedPrecondition, "delivery handoff in progress; retry the permission change after release")
	}
	if a.onReopenHarness == nil {
		return nil, status.Errorf(codes.Unimplemented, "harness %s does not support runtime permission mode restart", a.session.HarnessKind.String())
	}

	isYOLO := contracts.IsYOLOPermissionMode(targetValue)
	resumePrompt := contracts.DefaultModeSwitchResumePrompt
	if loc := a.lastRecordedClientLocale(); loc != "" {
		resumePrompt = contracts.ModeSwitchResumePrompt(loc)
	}
	prevOpts, prevProv, prevModel := a.captureRollbackConfigSnapshot()
	pending := &pendingPermissionModeSwitch{
		optionID:          optionID,
		targetValue:       targetValue,
		isYOLO:            isYOLO,
		prevConfigOptions: prevOpts,
		prevModelProvider: prevProv,
		prevModelID:       prevModel,
		resumePrompt:      resumePrompt,
		needsContinueTurn: a.session.ActiveTurnID != "",
	}
	if existing := a.pendingModeSwitch; existing != nil {
		if existing.targetModel != "" {
			pending.modelOptionID = existing.modelOptionID
			pending.targetModel = existing.targetModel
		}
		if existing.targetEffort != "" {
			pending.effortOptionID = existing.effortOptionID
			pending.targetEffort = existing.targetEffort
		}
		if len(existing.prevConfigOptions) > 0 {
			pending.prevConfigOptions = existing.prevConfigOptions
			pending.prevModelProvider = existing.prevModelProvider
			pending.prevModelID = existing.prevModelID
		}
		if existing.resumePrompt != "" {
			pending.resumePrompt = existing.resumePrompt
		}
	}

	// 场景 A：会话当前空闲，立刻持久化目标权限配置并在 Actor 主循环外异步重启底层 Harness，
	// 立即返回 Accepted 避免因外部进程重启导致前端与 Actor 控制面卡死；仅发射一次 config_options_updated，不落盘 system_notice。
	if a.session.ActiveTurnID == "" {
		updatedOpts := contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, targetValue)
		seq, _, err := a.persistConfigOptionsIfChanged(ctx, "", updatedOpts, "")
		if err != nil {
			return nil, mapDomainError(err)
		}
		spec := reopenHarnessSpec{
			kind:              reopenKindModeIdle,
			targetMode:        pending.targetValue,
			isYOLO:            pending.isYOLO,
			prevConfigOptions: prevOpts,
			prevModelProvider: prevProv,
			prevModelID:       prevModel,
		}
		if a.reopeningHarness && a.activeReopenSpec != nil {
			spec.modelOptionID = a.activeReopenSpec.modelOptionID
			spec.targetModel = a.activeReopenSpec.targetModel
			spec.effortOptionID = a.activeReopenSpec.effortOptionID
			spec.targetEffort = a.activeReopenSpec.targetEffort
			if len(a.activeReopenSpec.prevConfigOptions) > 0 {
				spec.prevConfigOptions = a.activeReopenSpec.prevConfigOptions
				spec.prevModelProvider = a.activeReopenSpec.prevModelProvider
				spec.prevModelID = a.activeReopenSpec.prevModelID
			}
			if a.activeReopenSpec.needsContinueTurn {
				spec.kind = reopenKindModeCutover
				spec.needsContinueTurn = true
				spec.resumePrompt = a.activeReopenSpec.resumePrompt
				spec.resumeClientID = a.activeReopenSpec.resumeClientID
				spec.resumeCmdPrefix = a.activeReopenSpec.resumeCmdPrefix
			}
		}
		a.startAsyncReopen(spec)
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
	a.publishRuntimeStateChanged()

	// 场景 C：存在在途工具调用或阻断型异步等待物（运行中子代理/定时调度/本轮异步命令），
	// 等待全部落盘收敛后再于安全边界掐断重启并续跑，严禁中途误杀在途后台工作（BUG 0195）。
	if len(a.activeToolCalls) > 0 || a.hasTurnBlockingAsyncWaiters() {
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

// handleEffortSwitch 复用权限模式无缝切换状态机，承接底层 Harness 不支持或运行中拒绝热切思考深度（Effort）时的静默安全边界降级：
//   - 会话空闲：直接持久化新思考深度并在 Actor 主循环外异步重建同会话，不发射任何多余 system_notice；
//   - 轮次运行中且存在在途工具调用：静默挂起至工具全部落盘后的安全边界再同会话重启并自动续跑；
//   - 轮次运行中且无在途工具调用：立即结算前半轮、同会话带上新思考深度异步重启并自动续跑。
func (a *SessionActor) handleEffortSwitch(
	ctx context.Context,
	cmdID string,
	optionID string,
	rawValue string,
	matchedOpt *corev1.SessionConfigOption,
) (*corev1.SendSessionCommandResponse, error) {
	targetValue := strings.TrimSpace(rawValue)
	allowEmpty := matchedOpt != nil && contracts.HasExplicitEmptyChoice(matchedOpt.GetChoices())
	if targetValue == "" && !allowEmpty {
		return nil, status.Error(codes.InvalidArgument, "effort value is required")
	}
	if matchedOpt != nil && len(matchedOpt.GetChoices()) > 0 {
		canonical, ok := contracts.EffortChoiceMatches(matchedOpt.GetChoices(), targetValue)
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "effort value %q is not valid for option %q", targetValue, optionID)
		}
		targetValue = canonical
	}
	if a.delivery.hasActiveSteer() || len(a.delivery.steerDeferred) > 0 || a.delivery.boundary.stopping != "" {
		return nil, status.Error(codes.FailedPrecondition, "delivery handoff in progress; retry the effort change after release")
	}
	if a.onReopenHarness == nil {
		return nil, status.Errorf(codes.Unimplemented, "harness %s does not support runtime effort restart", a.session.HarnessKind.String())
	}

	optID := strings.TrimSpace(optionID)
	if optID == "" {
		optID = contracts.DefaultEffortOptionID
	}
	prevOpts, prevProv, prevModel := a.captureRollbackConfigSnapshot()

	// 场景 A：会话当前空闲，立刻持久化目标思考深度并异步重建底层会话（完全静默，零 system_notice）。
	if a.session.ActiveTurnID == "" {
		updatedOpts := contracts.EnsureEffortOption(a.session.ConfigOptions, optID, targetValue)
		seq, _, err := a.persistConfigOptionsIfChanged(ctx, "", updatedOpts, "")
		if err != nil {
			return nil, mapDomainError(err)
		}
		spec := reopenHarnessSpec{
			kind:              reopenKindEffortIdle,
			effortOptionID:    optID,
			targetEffort:      targetValue,
			prevConfigOptions: prevOpts,
			prevModelProvider: prevProv,
			prevModelID:       prevModel,
		}
		if a.reopeningHarness && a.activeReopenSpec != nil {
			spec.targetMode = a.activeReopenSpec.targetMode
			spec.isYOLO = a.activeReopenSpec.isYOLO
			spec.modelOptionID = a.activeReopenSpec.modelOptionID
			spec.targetModel = a.activeReopenSpec.targetModel
			if len(a.activeReopenSpec.prevConfigOptions) > 0 {
				spec.prevConfigOptions = a.activeReopenSpec.prevConfigOptions
				spec.prevModelProvider = a.activeReopenSpec.prevModelProvider
				spec.prevModelID = a.activeReopenSpec.prevModelID
			}
			if a.activeReopenSpec.needsContinueTurn {
				switch {
				case spec.targetMode != "":
					spec.kind = reopenKindModeCutover
				case spec.targetModel != "":
					spec.kind = reopenKindModelCutover
				default:
					spec.kind = reopenKindEffortCutover
				}
				spec.needsContinueTurn = true
				spec.resumePrompt = a.activeReopenSpec.resumePrompt
				spec.resumeClientID = a.activeReopenSpec.resumeClientID
				spec.resumeCmdPrefix = a.activeReopenSpec.resumeCmdPrefix
			} else if spec.targetMode != "" {
				spec.kind = reopenKindModeIdle
			} else if spec.targetModel != "" {
				spec.kind = reopenKindModelIdle
			}
		}
		a.startAsyncReopen(spec)
		ackMsg := "effort switch scheduled"
		a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: "", message: ackMsg})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     seq,
			TurnId:  "",
			Message: ackMsg,
		}, nil
	}

	// 场景 B：回合运行中热切失败/不支持，持久化目标思考深度并并入待切换状态机。
	updatedOpts := contracts.EnsureEffortOption(a.session.ConfigOptions, optID, targetValue)
	seq, _, err := a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, updatedOpts, "")
	if err != nil {
		return nil, mapDomainError(err)
	}

	resumePrompt := contracts.DefaultModeSwitchResumePrompt
	if loc := a.lastRecordedClientLocale(); loc != "" {
		resumePrompt = contracts.ModeSwitchResumePrompt(loc)
	}
	pending := &pendingPermissionModeSwitch{
		effortOptionID:    optID,
		targetEffort:      targetValue,
		prevConfigOptions: prevOpts,
		prevModelProvider: prevProv,
		prevModelID:       prevModel,
		resumePrompt:      resumePrompt,
		needsContinueTurn: true,
	}
	if existing := a.pendingModeSwitch; existing != nil {
		pending.optionID = existing.optionID
		pending.targetValue = existing.targetValue
		pending.isYOLO = existing.isYOLO
		pending.modelOptionID = existing.modelOptionID
		pending.targetModel = existing.targetModel
		if len(existing.prevConfigOptions) > 0 {
			pending.prevConfigOptions = existing.prevConfigOptions
			pending.prevModelProvider = existing.prevModelProvider
			pending.prevModelID = existing.prevModelID
		}
		if existing.resumePrompt != "" {
			pending.resumePrompt = existing.resumePrompt
		}
	}
	a.pauseDeliveries()
	a.pendingModeSwitch = pending
	a.publishRuntimeStateChanged()

	// 场景 C：存在在途工具调用或阻断型异步等待物，静默等待全部收敛后于安全边界切档续跑（BUG 0195）。
	if len(a.activeToolCalls) > 0 || a.hasTurnBlockingAsyncWaiters() {
		ackMsg := "effort switch scheduled at tool boundary"
		a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: a.session.ActiveTurnID, message: ackMsg})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     seq,
			TurnId:  a.session.ActiveTurnID,
			Message: ackMsg,
		}, nil
	}

	// 场景 D：无在途工具调用，立即在安全边界完成前半轮结算、同会话重启并自动续跑。
	if err := a.executeMidTurnModeCutover(ctx); err != nil {
		return nil, mapDomainError(err)
	}
	ackMsg := "effort switched and turn resumed"
	a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: a.session.ActiveTurnID, message: ackMsg})
	return &corev1.SendSessionCommandResponse{
		Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
		Seq:     seq,
		TurnId:  a.session.ActiveTurnID,
		Message: ackMsg,
	}, nil
}

// handleModelSwitch 复用统一安全边界切换状态机，承接底层 Harness 不支持或运行中拒绝热切模型时的静默降级：
//   - 会话空闲：立即持久化新模型并在 Actor 主循环外异步重建同会话；
//   - 轮次运行中且存在在途工具调用：静默挂起至工具落盘完成后的安全边界，再同会话重启并自动续跑；
//   - 轮次运行中且无在途工具调用：立即结算前半轮、带新模型同会话重启并自动续跑。
func (a *SessionActor) handleModelSwitch(
	ctx context.Context,
	cmdID string,
	optionID string,
	rawValue string,
	matchedOpt *corev1.SessionConfigOption,
) (*corev1.SendSessionCommandResponse, error) {
	targetValue := strings.TrimSpace(rawValue)
	if targetValue == "" {
		return nil, status.Error(codes.InvalidArgument, "model value is required")
	}
	if matchedOpt != nil && len(matchedOpt.GetChoices()) > 0 {
		canonical, ok := contracts.ModelChoiceMatches(matchedOpt.GetChoices(), targetValue)
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "model value %q is not valid for option %q", targetValue, optionID)
		}
		targetValue = canonical
	}
	if a.delivery.hasActiveSteer() || len(a.delivery.steerDeferred) > 0 || a.delivery.boundary.stopping != "" {
		return nil, status.Error(codes.FailedPrecondition, "delivery handoff in progress; retry the model change after release")
	}
	if a.onReopenHarness == nil {
		return nil, status.Errorf(codes.Unimplemented, "harness %s does not support runtime model restart", a.session.HarnessKind.String())
	}

	optID := strings.TrimSpace(optionID)
	if optID == "" {
		optID = contracts.DefaultModelOptionID
	}
	prevOpts, prevProv, prevModel := a.captureRollbackConfigSnapshot()

	// 场景 A：会话当前空闲，立刻持久化目标模型并在循环外异步重启同会话。
	if a.session.ActiveTurnID == "" {
		updatedOpts := contracts.EnsureModelOption(a.session.ConfigOptions, optID, targetValue)
		seq, _, err := a.persistConfigOptionsIfChanged(ctx, "", updatedOpts, "")
		if err != nil {
			return nil, mapDomainError(err)
		}
		spec := reopenHarnessSpec{
			kind:              reopenKindModelIdle,
			modelOptionID:     optID,
			targetModel:       targetValue,
			prevConfigOptions: prevOpts,
			prevModelProvider: prevProv,
			prevModelID:       prevModel,
		}
		if a.reopeningHarness && a.activeReopenSpec != nil {
			spec.targetMode = a.activeReopenSpec.targetMode
			spec.isYOLO = a.activeReopenSpec.isYOLO
			spec.effortOptionID = a.activeReopenSpec.effortOptionID
			spec.targetEffort = a.activeReopenSpec.targetEffort
			if len(a.activeReopenSpec.prevConfigOptions) > 0 {
				spec.prevConfigOptions = a.activeReopenSpec.prevConfigOptions
				spec.prevModelProvider = a.activeReopenSpec.prevModelProvider
				spec.prevModelID = a.activeReopenSpec.prevModelID
			}
			if a.activeReopenSpec.needsContinueTurn {
				if spec.targetMode != "" {
					spec.kind = reopenKindModeCutover
				} else {
					spec.kind = reopenKindModelCutover
				}
				spec.needsContinueTurn = true
				spec.resumePrompt = a.activeReopenSpec.resumePrompt
				spec.resumeClientID = a.activeReopenSpec.resumeClientID
				spec.resumeCmdPrefix = a.activeReopenSpec.resumeCmdPrefix
			} else if spec.targetMode != "" {
				spec.kind = reopenKindModeIdle
			}
		}
		a.startAsyncReopen(spec)
		ackMsg := "model switch scheduled"
		a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: "", message: ackMsg})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     seq,
			TurnId:  "",
			Message: ackMsg,
		}, nil
	}

	// 场景 B：回合运行中热切失败/不支持，持久化目标模型并并入待切换状态机。
	updatedOpts := contracts.EnsureModelOption(a.session.ConfigOptions, optID, targetValue)
	seq, _, err := a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, updatedOpts, "")
	if err != nil {
		return nil, mapDomainError(err)
	}

	resumePrompt := contracts.DefaultModeSwitchResumePrompt
	if loc := a.lastRecordedClientLocale(); loc != "" {
		resumePrompt = contracts.ModeSwitchResumePrompt(loc)
	}
	pending := &pendingPermissionModeSwitch{
		modelOptionID:     optID,
		targetModel:       targetValue,
		prevConfigOptions: prevOpts,
		prevModelProvider: prevProv,
		prevModelID:       prevModel,
		resumePrompt:      resumePrompt,
		needsContinueTurn: true,
	}
	if existing := a.pendingModeSwitch; existing != nil {
		pending.optionID = existing.optionID
		pending.targetValue = existing.targetValue
		pending.isYOLO = existing.isYOLO
		pending.effortOptionID = existing.effortOptionID
		pending.targetEffort = existing.targetEffort
		if len(existing.prevConfigOptions) > 0 {
			pending.prevConfigOptions = existing.prevConfigOptions
			pending.prevModelProvider = existing.prevModelProvider
			pending.prevModelID = existing.prevModelID
		}
		if existing.resumePrompt != "" {
			pending.resumePrompt = existing.resumePrompt
		}
	}
	a.pauseDeliveries()
	a.pendingModeSwitch = pending
	a.publishRuntimeStateChanged()

	// 场景 C：存在在途工具调用或阻断型异步等待物，静默挂起等待全部收敛后再于安全边界切档续跑（BUG 0195）。
	if len(a.activeToolCalls) > 0 || a.hasTurnBlockingAsyncWaiters() {
		ackMsg := "model switch scheduled at tool boundary"
		a.idemp.Put(cmdID, cmdAckRecord{seq: seq, turnID: a.session.ActiveTurnID, message: ackMsg})
		return &corev1.SendSessionCommandResponse{
			Status:  corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED,
			Seq:     seq,
			TurnId:  a.session.ActiveTurnID,
			Message: ackMsg,
		}, nil
	}

	// 场景 D：无在途工具调用，立即在安全边界完成前半轮结算、同会话重启并自动续跑。
	if err := a.executeMidTurnModeCutover(ctx); err != nil {
		return nil, mapDomainError(err)
	}
	ackMsg := "model switched and turn resumed"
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

	cutoverKind := reopenKindModeCutover
	interruptReason := "permission_mode_switch_cutover"
	resumeClientID := "daemon-mode-switch"
	resumeCmdPrefix := "mode_resume_"
	if strings.TrimSpace(pending.targetValue) == "" {
		if strings.TrimSpace(pending.targetModel) != "" {
			cutoverKind = reopenKindModelCutover
			interruptReason = "model_switch_cutover"
			resumeClientID = "daemon-model-switch"
			resumeCmdPrefix = "model_resume_"
		} else if strings.TrimSpace(pending.targetEffort) != "" {
			cutoverKind = reopenKindEffortCutover
			interruptReason = "effort_switch_cutover"
			resumeClientID = "daemon-effort-switch"
			resumeCmdPrefix = "effort_resume_"
		}
	}

	// 1. 屏蔽旧 Harness 后续异步事件，收敛在途 steer 与未决审批，并以 COMPLETED 正常结算前半轮已落盘内容，避免暴露伪失败或僵尸审批卡。
	a.harnessGen++
	a.activeToolCalls = make(map[string]struct{})
	a.toolStartUnixMs = make(map[string]int64)
	a.boundApprovalToolCallIDs = make(map[string]string)
	a.harnessApprovalIDs = make(map[string]struct{})
	a.pendingExternalApprovalIDs = make(map[string]struct{})
	a.turnUsageEmitted = false
	a.resetTurnForegroundTracking(nowMs, false)
	a.convergePendingSteerOnInterrupt(ctx, interruptReason)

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
		a.recordAssistantCommittedInContextTracker(ctx, assistantMsg)
		var ctxWinProto *corev1.ContextWindowMetrics
		if a.lastContextWindow != nil {
			cw := a.lastContextWindow.Clone()
			a.attachContextComposition(ctx, cw, false)
			a.setLastContextWindow(cw)
			ctxWinProto = cw.ToProto()
		}
		frame := &corev1.SessionServerFrame{
			SessionId:       a.sessionID,
			TimestampUnixMs: nowMs,
			TurnId:          oldTurnID,
			Event: &corev1.SessionServerFrame_TurnSettled{
				TurnSettled: &corev1.TurnSettledEvent{
					Status:        completedStatus,
					UndoCount:     a.session.UndoCount,
					ContextWindow: ctxWinProto,
				},
			},
		}
		seq, persistErr := a.persistAndFanout(ctx, "turn_settled", frame, assistantMsg, statusUpd)
		if persistErr == nil && assistantMsg != nil && seq > 0 {
			assistantMsg.Seq = seq
			a.noteCommittedMessageSeq(seq)
		}
		a.lastSettledTurnID = oldTurnID
		a.session.ActiveTurnID = ""
		a.setActiveTurnID("")
		a.session.TurnStatus = completedStatus
		a.session.UpdatedUnixMs = nowMs
		a.endComputerTurn(ctx, oldTurnID, "turn_cutover")
		a.standbyBrowserTurn(ctx, "turn_cutover")
		a.releaseArtifactTurnLocks(oldTurnID, "turn_cutover")
		a.cancelPendingApprovalsInLoop(ctx, interruptReason)
		if a.onInterruptCleanupApprovals != nil {
			a.onInterruptCleanupApprovals(a.sessionID, interruptReason)
		}
	}

	// 2. BUG 0108: 将旧句柄中断、关闭与 onReopenHarness + 自动续跑迁出 Actor 主循环，杜绝冻结会话控制面。
	a.startAsyncReopen(reopenHarnessSpec{
		kind:              cutoverKind,
		targetMode:        pending.targetValue,
		isYOLO:            pending.isYOLO,
		modelOptionID:     pending.modelOptionID,
		targetModel:       pending.targetModel,
		effortOptionID:    pending.effortOptionID,
		targetEffort:      pending.targetEffort,
		prevConfigOptions: pending.prevConfigOptions,
		prevModelProvider: pending.prevModelProvider,
		prevModelID:       pending.prevModelID,
		oldTurnID:         a.driverTurnID(oldTurnID),
		interruptReason:   interruptReason,
		needsContinueTurn: pending.needsContinueTurn,
		resumePrompt:      pending.resumePrompt,
		resumeClientID:    resumeClientID,
		resumeCmdPrefix:   resumeCmdPrefix,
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
		a.convergeExternalSubagentsOnHarnessClosed(ctx, "harness_closed")
	}
	a.closeHarnessAsync(oldHarness, oldToken)

	recSnapshot := a.session
	_, dirty := a.overlayAuthoritativeProjectState(&recSnapshot)
	if targetMode != "" {
		recSnapshot.ConfigOptions = contracts.EnsureYOLOPermissionModeOption(a.session.ConfigOptions, targetMode)
	}
	savedEffort := contracts.ExtractEffortFromConfigOptions(recSnapshot.ConfigOptions)
	savedModel := contracts.ExtractModelFromConfigOptions(recSnapshot.ConfigOptions)
	var reopenOpts map[string]string
	if targetMode != "" {
		reopenOpts = contracts.HarnessOptionsForPermissionMode(targetMode)
	}
	if effortOpts := contracts.HarnessOptionsForEffort(savedEffort); len(effortOpts) > 0 {
		if reopenOpts == nil {
			reopenOpts = make(map[string]string, len(effortOpts))
		}
		for k, v := range effortOpts {
			reopenOpts[k] = v
		}
	}
	if savedModel != "" && recSnapshot.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		if reopenOpts == nil {
			reopenOpts = make(map[string]string, 1)
		}
		reopenOpts["model"] = savedModel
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

	// 合并新会话上报的 ConfigOptions，同时保留本次目标权限模式、模型与已持久化的思考深度。
	var mergedOpts []*corev1.SessionConfigOption
	if cfgSess, ok := newHarness.(contracts.ConfigOptionsSession); ok {
		if liveOpts := cfgSess.ConfigOptions(); len(liveOpts) > 0 {
			mergedOpts = contracts.EnsureYOLOPermissionModeOption(liveOpts, targetMode)
			if savedModel != "" {
				mergedOpts = contracts.ApplySavedModelToLiveConfigOptions(mergedOpts, "", savedModel, true)
			}
			if savedEffort != "" {
				mergedOpts = contracts.ApplySavedEffortToLiveConfigOptions(mergedOpts, "", savedEffort, true)
			}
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
