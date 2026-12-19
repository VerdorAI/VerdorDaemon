package automation

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出常量、契约接口与配置选项
// ==============================

// ScheduledTurnComponentKey 是常驻 Daemon 预注册的单一自动化投递组件键名（design/0065）。
const ScheduledTurnComponentKey = "scheduled_turn"

// Reconciler 定义调度 Worker 开放首轮认领前执行的启动崩溃对账钩子（Wave 2 实现）。
type Reconciler interface {
	ReconcileInFlightRuns(ctx context.Context) error
}

// ConfigReader 动态读取节点级自动化配置（总开关与全局并发上限），无需重启调度 Worker。
type ConfigReader func() *contracts.AutomationConfig

// ClaimedItem 表示 DurableSource.ClaimDue 原子认领成功并准备交给调度器激活的单条任务。
type ClaimedItem struct {
	TargetKey string                   // 预注册的受控业务组件键（固定为 ScheduledTurnComponentKey）
	Fire      contracts.AutomationFire // 通过 WithPayload 投递给组件的只读运行载荷
	Run       contracts.AutomationRun  // 持久化落库的运行快照
}

// SourceOption 配置 DurableSource 的可选依赖与运行参数。
type SourceOption func(*DurableSource)

// WithWakeup 注入共享的非阻塞唤醒信号器。
func WithWakeup(w *Wakeup) SourceOption {
	return func(s *DurableSource) {
		if w != nil {
			s.wakeup = w
		}
	}
}

// WithConfigReader 注入动态节点级自动化配置读取函数。
func WithConfigReader(fn ConfigReader) SourceOption {
	return func(s *DurableSource) {
		s.configFn = fn
	}
}

// WithLateGrace 覆盖时间计划离线迟到宽限窗口（默认 5 分钟）。
func WithLateGrace(d time.Duration) SourceOption {
	return func(s *DurableSource) {
		if d >= 0 {
			s.lateGrace = d
		}
	}
}

// WithTargetKey 覆盖投递目标组件键（默认 scheduled_turn）。
func WithTargetKey(key string) SourceOption {
	return func(s *DurableSource) {
		if trimmed := strings.TrimSpace(key); trimmed != "" {
			s.targetKey = trimmed
		}
	}
}

// WithReconciler 注入启动前未决运行对账器。
func WithReconciler(r Reconciler) SourceOption {
	return func(s *DurableSource) {
		s.reconciler = r
	}
}

// WithRunsObserver 注入在认领产生新运行、跳过或错过摘要时的只读观察回调（供 Wave 3 实时通知）。
func WithRunsObserver(fn func(runs []contracts.AutomationRun)) SourceOption {
	return func(s *DurableSource) {
		s.onRunsChanged = fn
	}
}

// ==============================
// DurableSource 持久化公平认领源
// ==============================

// DurableSource 将 SQLite [contracts.AutomationRepository] 封装为面向调度器 Worker 的持久化计划源，
// 负责读取节点级运行总控配置、按公平配额认领到期工作、转发组件观察结果及暴露合并唤醒通道。
type DurableSource struct {
	repo          contracts.AutomationRepository
	wakeup        *Wakeup
	configFn      ConfigReader
	lateGrace     time.Duration
	targetKey     string
	reconciler    Reconciler
	onRunsChanged func(runs []contracts.AutomationRun)
}

// NewDurableSource 构造持久化自动化认领源；repo 为空时返回 [contracts.ErrInvalidArgument]。
func NewDurableSource(repo contracts.AutomationRepository, opts ...SourceOption) (*DurableSource, error) {
	if repo == nil {
		return nil, fmt.Errorf("%w: automation repository is required", contracts.ErrInvalidArgument)
	}
	src := &DurableSource{
		repo:      repo,
		wakeup:    NewWakeup(),
		lateGrace: contracts.DefaultAutomationLateGraceWindow,
		targetKey: ScheduledTurnComponentKey,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(src)
		}
	}
	return src, nil
}

// Wakeup 返回供调度 Worker 监听的合并唤醒信号器。
func (s *DurableSource) Wakeup() *Wakeup {
	if s == nil {
		return nil
	}
	return s.wakeup
}

// NotifyWakeup 以非阻塞方式触发一次提前核对唤醒。
func (s *DurableSource) NotifyWakeup() {
	if s == nil {
		return
	}
	s.wakeup.Trigger()
}

// Reconcile 在 Worker 首轮认领前触发已注册的启动对账钩子；未配置对账器时安全返回 nil。
func (s *DurableSource) Reconcile(ctx context.Context) error {
	if s == nil || s.reconciler == nil {
		return nil
	}
	return s.reconciler.ReconcileInFlightRuns(ctx)
}

// ClaimDue 在读取当前节点级自动化开关与全局并发上限后，原子认领最多 limit 条到期运行。
// 当节点自动化总开关关闭或 limit <= 0 时直接返回空切片且零写库。
func (s *DurableSource) ClaimDue(ctx context.Context, now time.Time, limit int) ([]ClaimedItem, error) {
	if s == nil || limit <= 0 {
		return nil, nil
	}
	var cfg *contracts.AutomationConfig
	if s.configFn != nil {
		cfg = s.configFn()
	}
	enabled, _, _, maxConcurrent := contracts.ResolveAutomationConfig(cfg)
	if !enabled {
		return nil, nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	claimed, skippedOrMissed, err := s.repo.ClaimDueAutomationWork(
		ctx,
		now,
		limit,
		maxConcurrent,
		s.lateGrace,
		NextAfter,
	)
	if err != nil {
		return nil, err
	}

	if s.onRunsChanged != nil && (len(claimed) > 0 || len(skippedOrMissed) > 0) {
		combined := make([]contracts.AutomationRun, 0, len(claimed)+len(skippedOrMissed))
		combined = append(combined, claimed...)
		combined = append(combined, skippedOrMissed...)
		s.onRunsChanged(combined)
	}

	if len(claimed) == 0 {
		return nil, nil
	}

	items := make([]ClaimedItem, 0, len(claimed))
	for _, run := range claimed {
		var scheduledAt time.Time
		if run.ScheduledUnixMs > 0 {
			scheduledAt = time.UnixMilli(run.ScheduledUnixMs).UTC()
		}
		triggeredAt := time.UnixMilli(run.TriggeredUnixMs).UTC()
		items = append(items, ClaimedItem{
			TargetKey: s.targetKey,
			Fire: contracts.AutomationFire{
				ScheduleID:  run.ScheduleID,
				RunID:       run.RunID,
				AttemptNo:   run.AttemptNo,
				Revision:    run.ScheduleRevision,
				Source:      run.Source,
				TriggerKey:  run.TriggerKey,
				ScheduledAt: scheduledAt,
				TriggeredAt: triggeredAt,
			},
			Run: run,
		})
	}
	return items, nil
}

// RecordComponentResult 将调度器观察到的组件结束结果幂等回写仓储；
// 仓储层保证迟到或旧尝试回执绝不覆写已落定的业务终态。
func (s *DurableSource) RecordComponentResult(
	ctx context.Context,
	runID string,
	attemptNo int,
	state string,
	reasonCode string,
	reasonMsg string,
	now time.Time,
) error {
	if s == nil {
		return fmt.Errorf("%w: durable source is nil", contracts.ErrInvalidArgument)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return s.repo.RecordAutomationComponentResult(ctx, runID, attemptNo, state, reasonCode, reasonMsg, now.UTC().UnixMilli())
}
