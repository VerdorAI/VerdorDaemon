package automation

import (
	"context"
	"fmt"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bamboo-services/bamboo-base-go/application/v2"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/apperr"
	"github.com/bamboo-services/bamboo-base-go/foundation/v2/ctxkey"
	"github.com/bamboo-services/bamboo-base-go/plugins/scheduler/v2"
)

// ==============================
// 导出 bamboo-base 调度器适配与单一装配入口
// ==============================

// bamboo-base 应用上下文中的自动化调度插件键。
const (
	PluginKeyAutomationScheduler ctxkey.Key = "verdor_automation_scheduler" // 单一周期核对调度 Worker 键
	PluginKeyScheduledTurn       ctxkey.Key = ScheduledTurnComponentKey     // 唯一预注册自动化投递组件键
)

// RegisterWithApp 在 VerdorDaemon 的 bamboo-base 应用中预注册唯一 `scheduled_turn` Component
// 与单一周期核对 `scheduler` Worker（常驻后台服务与桌面端随应用启停模式均可运行）。
func RegisterWithApp(baseApp *application.App, svc *Service, workerRequires []ctxkey.Key) (*scheduler.Handle, error) {
	if baseApp == nil || svc == nil {
		return nil, fmt.Errorf("%w: app and automation service are required", contracts.ErrInvalidArgument)
	}

	compInfo := application.PluginInfo{
		Key:  PluginKeyScheduledTurn,
		Name: "VerdorScheduledTurnComponent",
		Mode: application.ModeComponent,
		Overlap: application.OverlapPolicy{
			Kind:           application.OverlapAllow,
			MaxConcurrency: 4,
		},
	}
	if err := baseApp.RegisterComponent(compInfo, func() application.RunnablePlugin {
		return &scheduledTurnComponent{exec: svc.Executor()}
	}); err != nil {
		return nil, fmt.Errorf("automation: register scheduled_turn component: %w", err)
	}

	adapter := NewBambooSourceAdapter(svc.Source())
	handle, regErr := scheduler.Register(baseApp, scheduler.Config{
		Key:          PluginKeyAutomationScheduler,
		Name:         "VerdorAutomationScheduler",
		Requires:     workerRequires,
		PollInterval: contracts.DefaultAutomationPollInterval,
		MaxObservers: 16,
		Source:       adapter,
		Wakeup:       svc.Wakeup().C(),
	})
	if regErr != nil {
		return nil, fmt.Errorf("automation: register scheduler worker: %w", regErr)
	}
	return handle, nil
}

// BambooSourceAdapter 将 [DurableSource] 适配为 `bamboo-base-go/plugins/scheduler/v2` 的 [scheduler.Source] 与 [scheduler.Reconciler]。
type BambooSourceAdapter struct {
	source *DurableSource
}

var (
	_ scheduler.Source     = (*BambooSourceAdapter)(nil)
	_ scheduler.Reconciler = (*BambooSourceAdapter)(nil)
)

// NewBambooSourceAdapter 构造面向 `plugins/scheduler/v2` 的持久化源适配器。
func NewBambooSourceAdapter(src *DurableSource) *BambooSourceAdapter {
	return &BambooSourceAdapter{source: src}
}

// Reconcile 在调度 Worker 首轮核对前执行崩溃恢复对账。
func (a *BambooSourceAdapter) Reconcile(ctx context.Context, _ time.Time) *apperr.Error {
	if a == nil || a.source == nil {
		return nil
	}
	if err := a.source.Reconcile(ctx); err != nil {
		return apperr.From(scheduler.SchedulerError, "automation reconcile failed", err)
	}
	return nil
}

// ClaimDue 从 SQLite 持久化公平源认领最多 limit 条到期任务，并转换为 scheduler.ClaimedItem。
func (a *BambooSourceAdapter) ClaimDue(ctx context.Context, now time.Time, limit int) ([]scheduler.ClaimedItem, *apperr.Error) {
	if a == nil || a.source == nil {
		return nil, nil
	}
	items, err := a.source.ClaimDue(ctx, now, limit)
	if err != nil {
		return nil, apperr.From(scheduler.SchedulerError, "automation claim due failed", err)
	}
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]scheduler.ClaimedItem, 0, len(items))
	for _, it := range items {
		out = append(out, scheduler.ClaimedItem{
			TargetKey: ctxkey.Key(it.TargetKey),
			Fire: scheduler.Fire{
				ScheduleID:  it.Fire.ScheduleID,
				RunID:       it.Fire.RunID,
				AttemptNo:   it.Fire.AttemptNo,
				Revision:    int64(it.Fire.Revision),
				Source:      it.Fire.Source,
				TriggerKey:  it.Fire.TriggerKey,
				ScheduledAt: it.Fire.ScheduledAt,
				TriggeredAt: it.Fire.TriggeredAt,
			},
		})
	}
	return out, nil
}

// Record 将调度器对组件激活或异常退出的观察回写持久化仓储：
// 组件正常退出仅代表提交协程完成（run 已由 Executor 推进到 running 或对应终态），绝不将组件退出误写为业务 succeeded。
func (a *BambooSourceAdapter) Record(ctx context.Context, obs scheduler.Observation) *apperr.Error {
	if a == nil || a.source == nil {
		return nil
	}
	// 组件正常提交完成（Dispatched=true 且无 panic/错误/Unknown）：业务状态已由 Executor 精准维护，无需覆盖。
	if obs.Dispatched && !obs.Unknown && obs.Err == nil && obs.Outcome == application.OutcomeSuccess {
		return nil
	}

	var targetState, reasonCode, reasonMsg string
	switch {
	case !obs.Dispatched:
		targetState = contracts.AutomationRunStateFailed
		reasonCode = "component_not_dispatched"
		if obs.Err != nil {
			reasonMsg = obs.Err.Error()
		} else {
			reasonMsg = "scheduler did not dispatch target component"
		}
	case obs.Unknown:
		targetState = contracts.AutomationRunStateUnknown
		reasonCode = "component_observation_unknown"
		if obs.Err != nil {
			reasonMsg = obs.Err.Error()
		}
	case obs.Outcome == application.OutcomeCancelled:
		targetState = contracts.AutomationRunStateCancelled
		reasonCode = "component_canceled"
		if obs.Err != nil {
			reasonMsg = obs.Err.Error()
		}
	case obs.Outcome == application.OutcomeFailed || obs.Err != nil:
		targetState = contracts.AutomationRunStateFailed
		reasonCode = "component_failed"
		if obs.Err != nil {
			reasonMsg = obs.Err.Error()
		}
	default:
		return nil
	}

	if err := a.source.RecordComponentResult(
		ctx,
		obs.Fire.RunID,
		obs.Fire.AttemptNo,
		targetState,
		reasonCode,
		reasonMsg,
		obs.FinishedAt,
	); err != nil {
		return apperr.From(scheduler.SchedulerError, "record automation component observation failed", err)
	}
	return nil
}

// ==============================
// 私有唯一受控业务组件（scheduled_turn）
// ==============================

type scheduledTurnComponent struct {
	exec *Executor
}

var _ application.RunnablePlugin = (*scheduledTurnComponent)(nil)

// Start 实现 application.RunnablePlugin 生命周期钩子；无独立启动资源，直接返回 nil。
func (c *scheduledTurnComponent) Start(_ context.Context) *apperr.Error { return nil }

// Stop 实现 application.RunnablePlugin 生命周期钩子；无独立停止资源，直接返回 nil。
func (c *scheduledTurnComponent) Stop(_ context.Context) *apperr.Error { return nil }

// Run 从上下文提取调度器载荷并委托 [Executor.ExecuteFire] 执行本次自动化触发。
func (c *scheduledTurnComponent) Run(ctx context.Context) *apperr.Error {
	if c == nil || c.exec == nil {
		return apperr.From(scheduler.SchedulerError, "automation executor is nil", contracts.ErrPreconditionFailed)
	}
	fire, ok := application.PayloadFrom[scheduler.Fire](ctx)
	if !ok {
		return apperr.From(scheduler.SchedulerError, "missing scheduler.Fire payload", contracts.ErrInvalidArgument)
	}
	domainFire := contracts.AutomationFire{
		ScheduleID:  fire.ScheduleID,
		RunID:       fire.RunID,
		AttemptNo:   fire.AttemptNo,
		Revision:    uint64(fire.Revision),
		Source:      fire.Source,
		TriggerKey:  fire.TriggerKey,
		ScheduledAt: fire.ScheduledAt,
		TriggeredAt: fire.TriggeredAt,
	}
	if err := c.exec.ExecuteFire(ctx, domainFire); err != nil {
		return apperr.From(scheduler.SchedulerError, "execute automation fire failed", err)
	}
	return nil
}
