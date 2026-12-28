package harness

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出外部 Harness 存储持久化发件箱异步销毁 Worker（design/0040 & design/0042 共用）
// ==============================

const (
	defaultPurgePollInterval = 15 * time.Second // 兜底巡检到期重试任务的周期
	defaultPurgeTaskTimeout  = 10 * time.Second // 单条外部销毁任务（如 agy clean / session/delete）的超时上限
	defaultPurgeBatchTimeout = 45 * time.Second // 同域批量清理任务（10–16 条）的超时上限
	defaultPurgeDebounce     = 200 * time.Millisecond
	defaultPurgeBatchPace    = 250 * time.Millisecond // 连续满批消费时的批间 I/O 节流间隔（BUG 0197）
	defaultPurgeBatchLimit   = 32
	maxPurgeBackoff          = 15 * time.Minute
)

// ExternalPurgeWorker 后台消费 SQLite `pending_external_purges` 发件箱，
// 在脱离 `SessionActor` 主循环锁与 `SQLiteStore.writeMu` 的独立协程中带超时执行外部快照与会话物理清理，
// 防止阻塞主对话流（incidents/0006）并确保 Daemon 重启后继续追杀未完成的孤儿外部副本。
type ExternalPurgeWorker struct {
	store        contracts.RollbackStore
	purger       contracts.HarnessStoragePurger
	pollInterval time.Duration
	taskTimeout  time.Duration
	debounce     time.Duration
	batchPace    time.Duration

	notifyCh chan struct{}
	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
	startMu  sync.Mutex
	started  bool
}

// WithPurgeBatchPace 覆盖连续批量消费发件箱时的批间节流间隔（设为 0 可加速单元测试）。
func WithPurgeBatchPace(d time.Duration) ExternalPurgeWorkerOption {
	return func(w *ExternalPurgeWorker) {
		if d >= 0 {
			w.batchPace = d
		}
	}
}

// ExternalPurgeWorkerOption 配置 [ExternalPurgeWorker] 的可选运行参数。
type ExternalPurgeWorkerOption func(*ExternalPurgeWorker)

// WithPurgePollInterval 覆盖发件箱后台轮询兜底周期。
func WithPurgePollInterval(d time.Duration) ExternalPurgeWorkerOption {
	return func(w *ExternalPurgeWorker) {
		if d > 0 {
			w.pollInterval = d
		}
	}
}

// WithPurgeTaskTimeout 覆盖单条外部销毁任务的执行超时。
func WithPurgeTaskTimeout(d time.Duration) ExternalPurgeWorkerOption {
	return func(w *ExternalPurgeWorker) {
		if d > 0 {
			w.taskTimeout = d
		}
	}
}

// WithPurgeDebounce 覆盖 Notify 触发后的防抖合并窗口时长。
func WithPurgeDebounce(d time.Duration) ExternalPurgeWorkerOption {
	return func(w *ExternalPurgeWorker) {
		if d >= 0 {
			w.debounce = d
		}
	}
}

// NewExternalPurgeWorker 构造绑定持久化存储与驱动级清理器的后台销毁工作器。
func NewExternalPurgeWorker(
	store contracts.RollbackStore,
	purger contracts.HarnessStoragePurger,
	opts ...ExternalPurgeWorkerOption,
) *ExternalPurgeWorker {
	w := &ExternalPurgeWorker{
		store:        store,
		purger:       purger,
		pollInterval: defaultPurgePollInterval,
		taskTimeout:  defaultPurgeTaskTimeout,
		debounce:     defaultPurgeDebounce,
		batchPace:    defaultPurgeBatchPace,
		notifyCh:     make(chan struct{}, 1),
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w
}

// Start 启动后台发件箱消费协程（幂等，重复调用不重复派生协程）。
func (w *ExternalPurgeWorker) Start(ctx context.Context) {
	if w == nil || w.store == nil || w.purger == nil {
		return
	}
	w.startMu.Lock()
	if w.started {
		w.startMu.Unlock()
		return
	}
	w.started = true
	w.startMu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}

	go w.loop(ctx)
}

// Notify 以非阻塞方式唤醒后台工作器尽快消费新入队的销毁任务。
func (w *ExternalPurgeWorker) Notify() {
	if w == nil {
		return
	}
	select {
	case w.notifyCh <- struct{}{}:
	default:
	}
}

// Stop 请求后台工作器退出并等待当前批次安全收敛。
func (w *ExternalPurgeWorker) Stop() {
	if w == nil {
		return
	}
	w.startMu.Lock()
	started := w.started
	w.startMu.Unlock()
	if !started {
		return
	}
	w.stopOnce.Do(func() {
		close(w.stopCh)
	})
	<-w.doneCh
}

// PurgeNow 尝试销毁一条已提交的任务。仅在成功或代理明确不支持时结清发件箱，
// 若存储支持多段归属核验且该外部句柄已被其他活跃/准备段重新绑定，则跳过物理删除并结清旧任务以防误杀；
// 其他错误（包括结清失败）保留持久化任务，交由后台重试。
func (w *ExternalPurgeWorker) PurgeNow(ctx context.Context, item contracts.PendingExternalPurge) error {
	if w == nil || w.store == nil || w.purger == nil {
		return errors.New("external purge worker unavailable")
	}
	if cs, ok := w.store.(contracts.ContinuationStore); ok && cs != nil {
		owned, checkErr := cs.IsExternalHandleOwnedByActiveSegment(
			ctx,
			item.NamespaceKey,
			item.ExternalSessionID,
			item.ExternalSessionPath,
		)
		if checkErr != nil {
			return checkErr
		}
		if owned {
			slog.Warn("external purge skipped because handle is owned by an active or preparing segment",
				"purge_id", item.PurgeID,
				"namespace_key", item.NamespaceKey,
				"provider_id", item.ProviderID,
			)
			return w.store.CompleteExternalPurge(ctx, item.PurgeID)
		}
	}
	err := w.purger.PurgeExternalSession(ctx, contracts.HarnessStoragePurgeTarget{
		OriginSessionID:     item.OriginSessionID,
		HarnessKind:         item.HarnessKind,
		ProviderID:          item.ProviderID,
		ExternalSessionID:   item.ExternalSessionID,
		ExternalSessionPath: item.ExternalSessionPath,
		LaunchProfileJSON:   item.LaunchProfileJSON,
	})
	if err != nil && !errors.Is(err, contracts.ErrUnsupported) {
		return err
	}
	if ackErr := w.store.CompleteExternalPurge(ctx, item.PurgeID); ackErr != nil {
		return ackErr
	}
	return err
}

// DrainOnce 同步消费当前一批到期任务，返回本次处理完成的任务数（供启动恢复及确定性单元测试直接调用）。
func (w *ExternalPurgeWorker) DrainOnce(ctx context.Context) int {
	completed, _ := w.drainBatch(ctx)
	return completed
}

func (w *ExternalPurgeWorker) drainBatch(ctx context.Context) (completed int, fetched int) {
	if w == nil || w.store == nil || w.purger == nil {
		return 0, 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	now := time.Now().UnixMilli()
	items, err := w.store.ListDueExternalPurges(ctx, now, defaultPurgeBatchLimit)
	if err != nil {
		slog.Warn("external purge worker failed to list due tasks", "error", err)
		return 0, 0
	}
	fetched = len(items)
	if fetched == 0 {
		return 0, 0
	}

	if batchPurger, ok := w.purger.(contracts.HarnessStorageBatchPurger); ok {
		return w.drainViaBatchPurger(ctx, items, batchPurger), fetched
	}

	for _, item := range items {
		if ctx.Err() != nil {
			break
		}
		taskCtx, cancel := context.WithTimeout(ctx, w.taskTimeout)
		purgeErr := w.PurgeNow(taskCtx, item)
		cancel()
		if errors.Is(purgeErr, contracts.ErrUnsupported) {
			slog.Warn("external purge unsupported by agent", "purge_id", item.PurgeID)
			continue
		}
		if purgeErr == nil {
			completed++
			continue
		}
		w.rescheduleFailedItem(ctx, item, purgeErr)
	}
	return completed, fetched
}

func (w *ExternalPurgeWorker) drainViaBatchPurger(
	ctx context.Context,
	items []contracts.PendingExternalPurge,
	batchPurger contracts.HarnessStorageBatchPurger,
) int {
	cs, _ := w.store.(contracts.ContinuationStore)
	eligible := make([]contracts.PendingExternalPurge, 0, len(items))
	targets := make([]contracts.HarnessStoragePurgeTarget, 0, len(items))
	completed := 0

	for _, item := range items {
		if ctx.Err() != nil {
			return completed
		}
		if cs != nil {
			owned, checkErr := cs.IsExternalHandleOwnedByActiveSegment(
				ctx,
				item.NamespaceKey,
				item.ExternalSessionID,
				item.ExternalSessionPath,
			)
			if checkErr != nil {
				w.rescheduleFailedItem(ctx, item, checkErr)
				continue
			}
			if owned {
				slog.Warn("external purge skipped because handle is owned by an active or preparing segment",
					"purge_id", item.PurgeID,
					"namespace_key", item.NamespaceKey,
					"provider_id", item.ProviderID,
				)
				if ackErr := w.store.CompleteExternalPurge(ctx, item.PurgeID); ackErr != nil {
					w.rescheduleFailedItem(ctx, item, ackErr)
				} else {
					completed++
				}
				continue
			}
		}
		eligible = append(eligible, item)
		targets = append(targets, contracts.HarnessStoragePurgeTarget{
			OriginSessionID:     item.OriginSessionID,
			HarnessKind:         item.HarnessKind,
			ProviderID:          item.ProviderID,
			ExternalSessionID:   item.ExternalSessionID,
			ExternalSessionPath: item.ExternalSessionPath,
			LaunchProfileJSON:   item.LaunchProfileJSON,
		})
	}
	if len(eligible) == 0 {
		return completed
	}

	batchTimeout := w.taskTimeout
	if len(eligible) > 1 && batchTimeout < defaultPurgeBatchTimeout {
		batchTimeout = defaultPurgeBatchTimeout
	}
	batchCtx, cancel := context.WithTimeout(ctx, batchTimeout)
	errByIdx := batchPurger.PurgeExternalSessionsBatch(batchCtx, targets)
	cancel()

	for i, item := range eligible {
		purgeErr := errByIdx[i]
		if purgeErr != nil && !errors.Is(purgeErr, contracts.ErrUnsupported) {
			w.rescheduleFailedItem(ctx, item, purgeErr)
			continue
		}
		if ackErr := w.store.CompleteExternalPurge(ctx, item.PurgeID); ackErr != nil {
			w.rescheduleFailedItem(ctx, item, ackErr)
			continue
		}
		if errors.Is(purgeErr, contracts.ErrUnsupported) {
			slog.Warn("external purge unsupported by agent", "purge_id", item.PurgeID)
			continue
		}
		completed++
	}
	return completed
}

func (w *ExternalPurgeWorker) rescheduleFailedItem(ctx context.Context, item contracts.PendingExternalPurge, purgeErr error) {
	nextAttempt := item.AttemptCount + 1
	backoff := computePurgeBackoff(nextAttempt)
	nextRetry := time.Now().Add(backoff).UnixMilli()
	if err := w.store.RescheduleExternalPurge(ctx, item.PurgeID, nextAttempt, nextRetry, purgeErr.Error()); err != nil {
		slog.Warn("external purge worker failed to reschedule task", "purge_id", item.PurgeID, "error", err)
		return
	}
	slog.Warn("external purge task failed, scheduled retry",
		"purge_id", item.PurgeID,
		"harness_kind", item.HarnessKind.String(),
		"attempt", nextAttempt,
		"backoff", backoff.String(),
		"error", purgeErr,
	)
}

func (w *ExternalPurgeWorker) drainUntilIdle(ctx context.Context) {
	for {
		completed, fetched := w.drainBatch(ctx)
		// 仅在满批且确有进展时按 batchPace 节流续排，避免失败项立即空转重试。
		if fetched < defaultPurgeBatchLimit || completed == 0 {
			return
		}
		if w.batchPace <= 0 {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-w.stopCh:
				return
			default:
				continue
			}
		}
		timer := time.NewTimer(w.batchPace)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-w.stopCh:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (w *ExternalPurgeWorker) loop(ctx context.Context) {
	defer close(w.doneCh)

	// 启动后立即扫一次，追杀上次 Daemon 异常退出遗留的未完成外部销毁任务。
	w.drainUntilIdle(ctx)

	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		case <-w.notifyCh:
			if w.debounce > 0 {
				timer := time.NewTimer(w.debounce)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-w.stopCh:
					timer.Stop()
					return
				case <-timer.C:
				}
			}
			w.drainUntilIdle(ctx)
		case <-ticker.C:
			w.drainUntilIdle(ctx)
		}
	}
}

func computePurgeBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return 5 * time.Second
	}
	d := 5 * time.Second
	for i := 1; i < attempt; i++ {
		d *= 3
		if d >= maxPurgeBackoff {
			return maxPurgeBackoff
		}
	}
	return d
}
