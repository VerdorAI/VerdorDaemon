package app

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/automation"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
)

// ==============================
// 私有自动化会话宿主与项目授权适配器
// ==============================

type appAutomationSessionHost struct {
	pool *daemon.DaemonCorePool
}

var _ automation.SessionHost = (*appAutomationSessionHost)(nil)

// CreateAutomationSession 实现 [automation.SessionHost]，委托核心会话池创建自动化运行使用的会话。
func (h *appAutomationSessionHost) CreateAutomationSession(ctx context.Context, req *corev1.CreateSessionRequest) (*corev1.CreateSessionResponse, error) {
	if h == nil || h.pool == nil {
		return nil, fmt.Errorf("%w: session pool unavailable", contracts.ErrPreconditionFailed)
	}
	return h.pool.CreateSession(ctx, req)
}

// SubmitAutomationTurn 实现 [automation.SessionHost]，委托核心会话池向目标会话提交自动化回合指令。
func (h *appAutomationSessionHost) SubmitAutomationTurn(ctx context.Context, req *corev1.SendSessionCommandRequest) (*corev1.SendSessionCommandResponse, error) {
	if h == nil || h.pool == nil {
		return nil, fmt.Errorf("%w: session pool unavailable", contracts.ErrPreconditionFailed)
	}
	return h.pool.SendSessionCommand(ctx, req)
}

// GetSessionCommandResult 实现 [automation.SessionHost]，查询指定幂等命令 ID 的历史受理与执行结果。
func (h *appAutomationSessionHost) GetSessionCommandResult(ctx context.Context, req *corev1.GetSessionCommandResultRequest) (*corev1.GetSessionCommandResultResponse, error) {
	if h == nil || h.pool == nil {
		return nil, fmt.Errorf("%w: session pool unavailable", contracts.ErrPreconditionFailed)
	}
	return h.pool.GetSessionCommandResult(ctx, req)
}

// ProbeSession 实现 [automation.SessionHost]，只读探测目标会话的存在性、繁忙态与模型覆写能力。
func (h *appAutomationSessionHost) ProbeSession(ctx context.Context, sessionID string) (*automation.SessionProbe, error) {
	if h == nil || h.pool == nil {
		return &automation.SessionProbe{}, nil
	}
	p, err := h.pool.ProbeSessionForAutomation(ctx, sessionID)
	if err != nil || p == nil {
		return nil, err
	}
	return &automation.SessionProbe{
		Exists:                       p.Exists,
		Archived:                     p.Archived,
		IsSubSession:                 p.IsSubSession,
		ReadOnly:                     p.ReadOnly,
		Busy:                         p.Busy,
		BusyReason:                   p.BusyReason,
		ProjectID:                    p.ProjectID,
		WorkspaceRoot:                p.WorkspaceRoot,
		HarnessKind:                  p.HarnessKind,
		ProviderID:                   p.ProviderID,
		AccountID:                    p.AccountID,
		ModelProvider:                p.ModelProvider,
		ModelID:                      p.ModelID,
		SupportsPerTurnModelOverride: p.SupportsPerTurnModelOverride,
	}, nil
}

// CheckTurnTerminalState 实现 [automation.SessionHost]，检查指定会话回合是否已进入终态并返回终态原因。
func (h *appAutomationSessionHost) CheckTurnTerminalState(ctx context.Context, sessionID, turnID string) (bool, corev1.TurnStatus, string, error) {
	if h == nil || h.pool == nil {
		return false, corev1.TurnStatus_TURN_STATUS_UNSPECIFIED, "", nil
	}
	return h.pool.CheckSessionTurnTerminalState(ctx, sessionID, turnID)
}

type appAutomationProjectAuthorizer struct {
	projects  contracts.ProjectManager
	workspace contracts.WorkspaceManager
}

var _ automation.ProjectAuthorizer = (*appAutomationProjectAuthorizer)(nil)

// VerifyAutomationScope 实现 [automation.ProjectAuthorizer]，在运行自动化前核验目标虚拟项目未归档或工作区目录合法可达。
func (a *appAutomationProjectAuthorizer) VerifyAutomationScope(ctx context.Context, projectID, workspaceRoot string) error {
	pid := strings.TrimSpace(projectID)
	ws := strings.TrimSpace(workspaceRoot)
	if pid != "" && a.projects != nil {
		details, err := a.projects.GetProject(ctx, pid)
		if err != nil {
			return fmt.Errorf("%w: project %q unavailable: %v", contracts.ErrPreconditionFailed, pid, err)
		}
		if details == nil || details.Project == nil || details.Project.ArchivedUnixMs > 0 {
			return fmt.Errorf("%w: project %q is archived or missing", contracts.ErrPreconditionFailed, pid)
		}
		return nil
	}
	if ws != "" && a.workspace != nil {
		if _, err := a.workspace.ValidateRoot(ctx, ws); err != nil {
			return fmt.Errorf("%w: workspace %q unavailable: %v", contracts.ErrPreconditionFailed, ws, err)
		}
	}
	return nil
}

type appAutomationSettingsListener struct {
	rt *Runtime
}

// OnAutomationSettingsChanged 在 settings.automation 变更后热刷新自动化调度器与 Webhook HTTP 监听器。
func (l *appAutomationSettingsListener) OnAutomationSettingsChanged(ctx context.Context) {
	if l == nil || l.rt == nil {
		return
	}
	if l.rt.automationSvc != nil {
		l.rt.automationSvc.OnAutomationSettingsChanged(ctx)
	}
	if err := l.rt.reconcileWebhookServer(ctx); err != nil {
		slog.Warn("reconcile automation webhook listener failed after settings update", "error", err)
	}
}

func (r *Runtime) reconcileWebhookServer(ctx context.Context) error {
	if r == nil || r.webhookCtrl == nil || r.deps.Config == nil {
		return nil
	}
	cfg, err := r.deps.Config.Settings(ctx)
	if err != nil {
		return err
	}
	var autoCfg *contracts.AutomationConfig
	if cfg != nil {
		autoCfg = cfg.Automation
	}
	_, webhookEnabled, listenAddr, _ := contracts.ResolveAutomationConfig(autoCfg)
	return r.webhookCtrl.Reconcile(ctx, webhookEnabled, listenAddr)
}
