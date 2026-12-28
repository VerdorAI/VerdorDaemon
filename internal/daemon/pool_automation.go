package daemon

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/google/uuid"
)

// ==============================
// 导出自动化运行时桥接与安全守卫方法
// ==============================

// AutomationSessionProbe 描述自动化投递前对既有目标会话的只读探测结果。
type AutomationSessionProbe struct {
	Exists                       bool               // 目标会话是否存在
	Archived                     bool               // 目标会话当前是否已归档
	IsSubSession                 bool               // 目标会话是否为子会话（禁止自动化直接投递）
	ReadOnly                     bool               // 目标会话当前是否处于只读锁定态
	Busy                         bool               // 目标会话当前是否存在活跃回合或未决阻断
	BusyReason                   string             // 处于繁忙态时的可读阻断原因
	ProjectID                    string             // 目标会话关联的虚拟项目 ID
	WorkspaceRoot                string             // 目标会话的工作区根目录绝对路径
	HarnessKind                  corev1.HarnessKind // 目标会话绑定的执行引擎大类枚举
	ProviderID                   string             // 目标会话绑定的逻辑助手标识
	AccountID                    string             // 目标会话绑定的规范账号 ID
	ModelProvider                string             // 目标会话当前模型提供商 ID
	ModelID                      string             // 目标会话当前模型 ID
	SupportsPerTurnModelOverride bool               // 目标会话所绑定的引擎是否支持单轮覆盖模型
}

// SetAutomationObserver 挂载自动化运行回合终态观测器，用于将 SessionActor 的 TurnSettled 事件反向驱动至自动化运行状态机。
func (p *DaemonCorePool) SetAutomationObserver(obs contracts.AutomationSessionTurnObserver) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.automationObserver = obs
	p.mu.Unlock()
}

// SetAutomationRepo 挂载自动化持久化仓储，用于识别自动化起源会话以阻断自触发循环与无人值守高危工具调用。
func (p *DaemonCorePool) SetAutomationRepo(repo contracts.AutomationRepository) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.automationRepo = repo
	p.mu.Unlock()
}

// IsAutomationOriginatedSession 判断指定会话是否由自动化调度创建，用于硬拦截 Browser/Computer Use 与自触发循环工具。
func (p *DaemonCorePool) IsAutomationOriginatedSession(ctx context.Context, sessionID string) bool {
	if p == nil {
		return false
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false
	}
	p.mu.RLock()
	repo := p.automationRepo
	p.mu.RUnlock()
	if repo == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ok, err := repo.IsAutomationOriginatedSession(ctx, sid)
	return err == nil && ok
}

// IsTopLevelUserSession 判断指定会话是否为允许管理自动化计划的顶层非自动化用户会话。
func (p *DaemonCorePool) IsTopLevelUserSession(ctx context.Context, sessionID string) (bool, string) {
	if p == nil {
		return false, "session pool unavailable"
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false, "session_id is required"
	}
	parentID, depth, found := p.resolveSessionLineage(ctx, sid)
	if !found {
		return false, "session not found"
	}
	if depth > 0 || parentID != "" {
		return false, "automation write or run tools are forbidden inside sub-sessions"
	}
	if p.IsAutomationOriginatedSession(ctx, sid) {
		return false, "automation write or run tools are forbidden inside automation-originated sessions"
	}
	return true, ""
}

// ResolveSessionScopeForAutomation 返回指定会话当前绑定的项目 ID 与工作区根路径，供 MCP 聊天工具执行项目范围校验。
func (p *DaemonCorePool) ResolveSessionScopeForAutomation(ctx context.Context, sessionID string) (projectID, workspaceRoot string, ok bool) {
	if p == nil {
		return "", "", false
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return "", "", false
	}
	p.mu.RLock()
	actor := p.actors[sid]
	opening, isOpening := p.openingSessions[sid]
	p.mu.RUnlock()

	if isOpening {
		return opening.projectID, opening.workspaceRoot, true
	}
	if actor != nil {
		return actor.ProjectID(), actor.WorkspaceRoot(), true
	}
	if p.store != nil {
		if rec, err := p.store.GetSession(ctx, sid); err == nil && rec != nil {
			return rec.ProjectID, rec.WorkspaceRoot, true
		}
	}
	return "", "", false
}

// ProbeSessionForAutomation 无唤醒探测目标既有会话的存活性、归档态、忙碌态与模型路由能力。
func (p *DaemonCorePool) ProbeSessionForAutomation(ctx context.Context, sessionID string) (*AutomationSessionProbe, error) {
	if p == nil {
		return &AutomationSessionProbe{}, nil
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return &AutomationSessionProbe{}, nil
	}
	probe := &AutomationSessionProbe{}
	if p.isArchived(ctx, sid) {
		probe.Exists = true
		probe.Archived = true
		return probe, nil
	}

	p.mu.RLock()
	actor := p.actors[sid]
	p.mu.RUnlock()

	if actor != nil {
		probe.Exists = true
		probe.IsSubSession = actor.ParentSessionID() != "" || actor.SubSessionDepth() > 0
		probe.ReadOnly = actor.IsContinuationReadOnly()
		probe.ProjectID = actor.ProjectID()
		probe.WorkspaceRoot = actor.WorkspaceRoot()
		probe.HarnessKind = actor.HarnessKind()
		probe.ProviderID = actor.ProviderID()
		probe.AccountID = actor.AccountID()
		probe.ModelID = actor.ModelID()
		probe.SupportsPerTurnModelOverride = probe.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO

		if p.store != nil {
			if rec, err := p.store.GetSession(ctx, sid); err == nil && rec != nil {
				probe.ModelProvider = rec.ModelProvider
				if probe.ModelID == "" {
					probe.ModelID = rec.ModelID
				}
			}
		}

		if activeTurn := actor.ActiveTurnID(); activeTurn != "" {
			probe.Busy = true
			probe.BusyReason = "active_turn"
		} else if actor.queuedTurnCount.Load() > 0 {
			probe.Busy = true
			probe.BusyReason = "queued_turns"
		} else if p.approvals != nil {
			if pending, pErr := p.approvals.PendingForSession(ctx, sid); pErr == nil && len(pending) > 0 {
				probe.Busy = true
				probe.BusyReason = "pending_approval"
			}
		}
		return probe, nil
	}

	if p.store == nil {
		return probe, nil
	}
	rec, err := p.store.GetSession(ctx, sid)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return probe, nil
	}
	probe.Exists = true
	probe.Archived = rec.ArchivedUnixMs > 0
	probe.IsSubSession = rec.ParentSessionID != "" || rec.SubSessionDepth > 0
	probe.ProjectID = rec.ProjectID
	probe.WorkspaceRoot = rec.WorkspaceRoot
	probe.HarnessKind = rec.HarnessKind
	probe.ProviderID = contracts.ResolveEffectiveProviderID(rec.ProviderID, rec.HarnessKind)
	probe.AccountID = contracts.NormalizeAccountID(rec.AccountID)
	probe.ModelProvider = rec.ModelProvider
	probe.ModelID = rec.ModelID
	probe.SupportsPerTurnModelOverride = probe.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO

	if rec.ActiveTurnID != "" || rec.TurnStatus == corev1.TurnStatus_TURN_STATUS_RUNNING {
		probe.Busy = true
		probe.BusyReason = "active_turn"
	} else if p.approvals != nil {
		if pending, pErr := p.approvals.PendingForSession(ctx, sid); pErr == nil && len(pending) > 0 {
			probe.Busy = true
			probe.BusyReason = "pending_approval"
		}
	}
	return probe, nil
}

// CheckSessionTurnTerminalState 查询持久化事件表中指定 (sessionID, turnID) 是否已落盘 turn_settled 终态。
// 供启动崩溃对账器区分「已真实结算」与「崩溃前在途结果未知」。
func (p *DaemonCorePool) CheckSessionTurnTerminalState(ctx context.Context, sessionID, turnID string) (bool, corev1.TurnStatus, string, error) {
	if p == nil || p.store == nil {
		return false, corev1.TurnStatus_TURN_STATUS_UNSPECIFIED, "", nil
	}
	sid := strings.TrimSpace(sessionID)
	tid := strings.TrimSpace(turnID)
	if sid == "" || tid == "" {
		return false, corev1.TurnStatus_TURN_STATUS_UNSPECIFIED, "", nil
	}
	events, err := p.store.ListEventsAfter(ctx, sid, 0, 0)
	if err != nil {
		return false, corev1.TurnStatus_TURN_STATUS_UNSPECIFIED, "", err
	}
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		if ev == nil || ev.EventType != "turn_settled" || ev.Frame == nil {
			continue
		}
		if ev.Frame.GetTurnId() != tid {
			continue
		}
		settled := ev.Frame.GetTurnSettled()
		if settled == nil {
			continue
		}
		return true, settled.GetStatus(), settled.GetErrorMessage(), nil
	}
	return false, corev1.TurnStatus_TURN_STATUS_UNSPECIFIED, "", nil
}

// AuthorizeAutomationTool 为聊天触发的自动化写/运行工具执行强确认人工审批（严禁随 YOLO 跳过）。
// 调用前自动拦截子会话与自动化起源会话，彻底杜绝自触发循环。
func (p *DaemonCorePool) AuthorizeAutomationTool(
	ctx context.Context,
	sessionID, toolName, summary, argsJSON string,
) (bool, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil || p.approvals == nil || p.externalApprovals == nil {
		return false, "automation approval broker unavailable (fail-closed)", nil
	}
	sessionID = strings.TrimSpace(sessionID)
	toolName = strings.TrimSpace(toolName)
	if sessionID == "" || toolName == "" {
		return false, "session_id and tool_name are required", nil
	}
	if allowed, denyReason := p.IsTopLevelUserSession(ctx, sessionID); !allowed {
		return false, denyReason, nil
	}
	if strings.TrimSpace(summary) == "" {
		summary = i18n.T(i18n.LocaleFromContext(ctx), "approval.automation_action", map[string]string{"tool": toolName})
	}

	toolCallID := "tc_auto_" + uuid.NewString()
	approvalID := "apr_" + uuid.NewString()
	nowMs := time.Now().UnixMilli()

	rec := &contracts.ApprovalRecord{
		ApprovalID:      approvalID,
		SessionID:       sessionID,
		ToolCallID:      toolCallID,
		ToolName:        toolName,
		InputJSON:       argsJSON,
		Reason:          summary,
		SupportsRewrite: false,
		Status:          "pending",
		CreatedUnixMs:   nowMs,
	}

	p.mu.RLock()
	actor := p.actors[sessionID]
	p.mu.RUnlock()
	if actor != nil {
		rec.TurnID = actor.ActiveTurnID()
	}
	execHandle := attachNativeExecutionToApproval(ctx, rec)

	pending := &pendingExternalMCPApproval{
		approvalID: approvalID,
		sessionID:  sessionID,
		toolName:   toolName,
		resultCh:   make(chan externalMCPApprovalResult, 1),
	}

	// autoApproveInYOLO = false：自动化创建/编辑/删除/立即执行必须经过显式人工确认，严禁随 YOLO 自动放行。
	p.externalApprovals.RegisterWithYOLOPolicy(
		approvalID,
		sessionID,
		false,
		func(_ context.Context, decision contracts.ApprovalDecision) error {
			if decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW &&
				decision.Kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS {
				msg := fmt.Sprintf("automation tool %s denied by user", pending.toolName)
				if strings.TrimSpace(decision.Reason) != "" {
					msg = fmt.Sprintf("%s: %s", msg, strings.TrimSpace(decision.Reason))
				}
				pending.resultCh <- externalMCPApprovalResult{allowed: false, reason: msg}
				return nil
			}
			pending.resultCh <- externalMCPApprovalResult{allowed: true}
			return nil
		},
		func(err error) {
			reason := "session closed"
			if err != nil {
				reason = err.Error()
			}
			select {
			case pending.resultCh <- externalMCPApprovalResult{allowed: false, reason: reason, err: err}:
			default:
			}
		},
	)

	if regErr := p.registerAndPublishExternalApproval(ctx, actor, rec, &corev1.ApprovalPendingNotice{
		SessionId:  sessionID,
		ApprovalId: approvalID,
		ToolCallId: toolCallID,
		ToolName:   toolName,
		Summary:    summary,
	}); regErr != nil {
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		p.externalApprovals.Remove(approvalID)
		return false, fmt.Sprintf("register automation approval failed: %v", regErr), mapDomainError(regErr)
	}

	select {
	case res := <-pending.resultCh:
		notifyNativeExecutionApprovalOutcome(execHandle, res.allowed)
		return res.allowed, res.reason, res.err
	case <-ctx.Done():
		notifyNativeExecutionApprovalOutcome(execHandle, false)
		if p.externalApprovals.Remove(approvalID) {
			p.abortPendingExternalApproval(sessionID, approvalID, "automation tool request canceled")
		}
		return false, "automation tool request canceled", mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有回调转发与工具名分类助手
// ==============================

func (p *DaemonCorePool) notifyAutomationTurnSettled(ctx context.Context, sessionID, turnID string, turnStatus corev1.TurnStatus, errMsg string) {
	if p == nil {
		return
	}
	p.mu.RLock()
	obs := p.automationObserver
	p.mu.RUnlock()
	if obs != nil {
		obs.OnSessionTurnSettled(ctx, sessionID, turnID, turnStatus, errMsg)
	}
}

func isBrowserToolName(name string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(trimmed, "verdor_browser_")
}

func isAutomationWriteOrRunToolName(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "create_automation", "update_automation", "delete_automation", "run_automation":
		return true
	default:
		return false
	}
}
