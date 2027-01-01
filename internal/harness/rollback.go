package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出回退薄封装协调器与降级策略（design/0040）
// ==============================

const (
	// defaultBeforeTurnTimeout 为回合前预打点（如 ACP session/fork+close）施加的独立超时上限，
	// 超时仅记录告警并跳过单轮快照，绝不阻塞主对话推理（design/0040 §异常与兼容）。
	defaultBeforeTurnTimeout = 3 * time.Second
)

// UnsupportedRollbackStrategy 是不具备零损原位回退能力引擎（如 stream-json）的默认只读降级策略。
// 严禁使用有损文本水合伪装成功，一律诚实返回不支持。
type UnsupportedRollbackStrategy struct{}

// Capabilities 恒返回不支持零损对话回退。
func (UnsupportedRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   false,
		RequiresPreTurnCapture: false,
	}
}

// BeforeTurn 无副作用，直接返回 nil。
func (UnsupportedRollbackStrategy) BeforeTurn(_ context.Context, _ int, _ string) (*contracts.TurnRollbackAnchor, error) {
	return nil, nil
}

// Rollback 诚实返回 [contracts.ErrUnsupported]。
func (UnsupportedRollbackStrategy) Rollback(_ context.Context, _ bool, _ contracts.TurnRollbackAnchor, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	return nil, fmt.Errorf("%w: conversation rollback is not supported by this harness", contracts.ErrUnsupported)
}

// Redo 诚实返回 [contracts.ErrUnsupported]。
func (UnsupportedRollbackStrategy) Redo(_ context.Context, _ contracts.RollbackRedoToken, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	return nil, fmt.Errorf("%w: conversation redo is not supported by this harness", contracts.ErrUnsupported)
}

// BuildPurgeTargets 无外部快照需要清理，直接返回 nil。
func (UnsupportedRollbackStrategy) BuildPurgeTargets(_ []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	return nil
}

// RollbackOutcome 封装一次成功原位回退后返回给调用方（SessionActor / gRPC / Slash）的聚合结果。
type RollbackOutcome = contracts.RollbackOutcome

// RedoOutcome 封装一次成功原位重做后返回给调用方的聚合结果。
type RedoOutcome = contracts.RedoOutcome

type defaultRollbackFactory struct{}

// NewRollbackCoordinatorFactory 返回标准 [contracts.RollbackCoordinatorFactory] 工厂实现，
// 供 `internal/app` 装配注入 `DaemonCorePool`，严格维护 `daemon` 与 `harness` 之间的单向契约隔离。
func NewRollbackCoordinatorFactory() contracts.RollbackCoordinatorFactory {
	return defaultRollbackFactory{}
}

// NewCoordinator 实现 [contracts.RollbackCoordinatorFactory]，为指定会话构造 [RollbackCoordinator]。
func (defaultRollbackFactory) NewCoordinator(
	sessionID string,
	harnessKind corev1.HarnessKind,
	strategy contracts.RollbackStrategy,
	store contracts.Store,
	maxCheckpoints int,
	onPurgeQueued func(),
) contracts.SessionRollbackCoordinator {
	return NewRollbackCoordinator(sessionID, harnessKind, strategy, store, maxCheckpoints, onPurgeQueued)
}

// CollectAllPurges 实现 [contracts.RollbackCoordinatorFactory]，收集会话删除或归档时的全部外部快照清理项。
func (defaultRollbackFactory) CollectAllPurges(
	ctx context.Context,
	store contracts.RollbackStore,
	rec *contracts.SessionRecord,
	strategy contracts.RollbackStrategy,
) ([]contracts.PendingExternalPurge, error) {
	return CollectAllRollbackPurges(ctx, store, rec, strategy)
}

// PruneWorkspaceCheckpoints 实现 [contracts.RollbackCoordinatorFactory]，清理会话关联的全部工作区文件检查点。
func (defaultRollbackFactory) PruneWorkspaceCheckpoints(
	ctx context.Context,
	store contracts.RollbackStore,
	rec *contracts.SessionRecord,
	checkpointer contracts.WorkspaceCheckpointer,
) {
	if rec == nil || checkpointer == nil {
		return
	}
	PruneAllWorkspaceCheckpoints(ctx, store, rec.SessionID, rec.RedoStackJSON, checkpointer)
}

// RollbackCoordinator 是位于 `internal/harness` 的统一对话回退薄封装协调器（承接 design/0039 与 design/0040）：
// 对上层 `SessionActor` 屏蔽具体执行引擎差异，集中负责 Turn 1 免备份短路、
// `0..50` 可调滑动窗口裁剪、持久化 `redoStack` 与新回合覆盖排空，并将废弃外部快照统一交由
// `pending_external_purges` 发件箱与后台 [ExternalPurgeWorker] 异步销毁。
type RollbackCoordinator struct {
	sessionID       string
	harnessKind     corev1.HarnessKind
	store           contracts.Store
	beforeTurnDelay time.Duration
	onPurgeQueued   func()

	mu                  sync.RWMutex
	strategy            contracts.RollbackStrategy
	wsScope             contracts.WorkspaceScope
	wsCheckpointer      contracts.WorkspaceCheckpointer
	wsEligible          bool
	maxCheckpoints      int
	heavyMaxCheckpoints int    // 重型预分叉对话轨独立上限（<0 表示跟随 maxCheckpoints；BUG 0197 双轨配额解耦）
	stagedRedoStackJSON string // 暂存已在 CommitTurnTx/CommitContinuationSegmentTx 原子清零前的旧 redoStack，供后续异步回收外部快照与隐藏 Git 引用
}

// NewRollbackCoordinator 构造绑定到单个受管会话的回退薄封装协调器。
// strategy 为 nil 时自动回退至 [UnsupportedRollbackStrategy]；
// maxCheckpoints 会被严格钳制在 [0, contracts.MaxRollbackCheckpointsLimit] 区间内。
func NewRollbackCoordinator(
	sessionID string,
	harnessKind corev1.HarnessKind,
	strategy contracts.RollbackStrategy,
	store contracts.Store,
	maxCheckpoints int,
	onPurgeQueued func(),
) *RollbackCoordinator {
	if strategy == nil {
		strategy = UnsupportedRollbackStrategy{}
	}
	c := &RollbackCoordinator{
		sessionID:           sessionID,
		harnessKind:         harnessKind,
		store:               store,
		beforeTurnDelay:     defaultBeforeTurnTimeout,
		onPurgeQueued:       onPurgeQueued,
		strategy:            strategy,
		maxCheckpoints:      clampRollbackCheckpoints(maxCheckpoints),
		heavyMaxCheckpoints: -1,
	}
	c.bindStrategyHooks(strategy, c.maxCheckpoints)
	return c
}

// SetStrategy 热替换底层 Provider 回退策略（例如会话从休眠懒唤醒重新挂载 HarnessSession 后调用）。
func (c *RollbackCoordinator) SetStrategy(strategy contracts.RollbackStrategy) {
	if c == nil {
		return
	}
	if strategy == nil {
		strategy = UnsupportedRollbackStrategy{}
	}
	c.mu.Lock()
	prev := c.strategy
	c.strategy = strategy
	convMax := c.effectiveHeavyPreForkMaxCheckpointsLocked()
	c.mu.Unlock()

	if prev != nil && prev != strategy {
		if idlePrev, ok := prev.(contracts.IdlePreForkStrategy); ok {
			if targets := idlePrev.DiscardStagedSnapshot(); len(targets) > 0 {
				c.enqueueOrphanPurges(targets)
			}
		}
	}
	c.bindStrategyHooks(strategy, convMax)
}

// SetHeavyPreForkMaxCheckpoints 独立配置重型回合前整库预分叉对话轨的保留上限（0..50，BUG 0197），
// 实现与工作区 Git 文件检查点轨（默认 20 轮）的配额解耦。
func (c *RollbackCoordinator) SetHeavyPreForkMaxCheckpoints(limit int) {
	if c == nil {
		return
	}
	clamped := clampRollbackCheckpoints(limit)
	c.mu.Lock()
	c.heavyMaxCheckpoints = clamped
	strat := c.strategy
	eff := c.effectiveHeavyPreForkMaxCheckpointsLocked()
	c.mu.Unlock()
	if aware, ok := strat.(contracts.HeavyPreForkBudgetAwareStrategy); ok {
		aware.SetMaxPreForkCheckpoints(eff)
	}
}

func (c *RollbackCoordinator) effectiveHeavyPreForkMaxCheckpointsLocked() int {
	if c.heavyMaxCheckpoints < 0 {
		return c.maxCheckpoints
	}
	if c.heavyMaxCheckpoints > c.maxCheckpoints {
		return c.maxCheckpoints
	}
	return c.heavyMaxCheckpoints
}

func (c *RollbackCoordinator) bindStrategyHooks(strat contracts.RollbackStrategy, convMax int) {
	if c == nil || strat == nil {
		return
	}
	if notifier, ok := strat.(contracts.OrphanPurgeNotifier); ok {
		notifier.SetOrphanPurgeHandler(c.enqueueOrphanPurges)
	}
	if aware, ok := strat.(contracts.HeavyPreForkBudgetAwareStrategy); ok {
		aware.SetMaxPreForkCheckpoints(convMax)
	}
}

func (c *RollbackCoordinator) enqueueOrphanPurges(targets []contracts.HarnessStoragePurgeTarget) {
	if c == nil || c.store == nil || len(targets) == 0 {
		return
	}
	purges := buildPendingPurges(c.sessionID, c.harnessKind, targets, time.Now().UnixMilli())
	if len(purges) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.store.EnqueueExternalPurges(ctx, purges); err != nil {
		slog.Warn("failed to enqueue orphan pre-fork snapshot purge",
			"session_id", c.sessionID,
			"count", len(purges),
			"error", err,
		)
		return
	}
	c.notifyPurgeQueued()
}

// SetWorkspace 绑定或刷新会话的工作区文件检查点作用域与宿主快照管理器（design/0043）。
func (c *RollbackCoordinator) SetWorkspace(scope contracts.WorkspaceScope, checkpointer contracts.WorkspaceCheckpointer) {
	if c == nil {
		return
	}
	if strings.TrimSpace(scope.SessionID) == "" {
		scope.SessionID = c.sessionID
	}
	eligible := false
	if checkpointer != nil {
		eligible = checkpointer.SupportsWorkspace(context.Background(), scope)
	}
	c.mu.Lock()
	c.wsScope = scope
	c.wsCheckpointer = checkpointer
	c.wsEligible = eligible
	c.mu.Unlock()
}

// SetMaxCheckpoints 热更新单会话可调检查点保留上限，严格钳制在 [0, 50] 区间内。
func (c *RollbackCoordinator) SetMaxCheckpoints(limit int) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.maxCheckpoints = clampRollbackCheckpoints(limit)
	strat := c.strategy
	eff := c.effectiveHeavyPreForkMaxCheckpointsLocked()
	c.mu.Unlock()
	if aware, ok := strat.(contracts.HeavyPreForkBudgetAwareStrategy); ok {
		aware.SetMaxPreForkCheckpoints(eff)
	}
}

// StageDiscardedRedoStack 暂存已在写事务中原子清零前的旧 redoStack JSON，
// 使紧随其后的 PrepareTurn 仍能完整回收废弃外部快照与工作区隐藏 Git 引用（BUG 0124）。
func (c *RollbackCoordinator) StageDiscardedRedoStack(rawJSON string) {
	if c == nil {
		return
	}
	trimmed := strings.TrimSpace(rawJSON)
	if trimmed == "" || trimmed == "[]" {
		return
	}
	c.mu.Lock()
	c.stagedRedoStackJSON = trimmed
	c.mu.Unlock()
}

// MaxCheckpoints 返回当前生效的检查点保留上限（0..50）。
func (c *RollbackCoordinator) MaxCheckpoints() int {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.maxCheckpoints
}

// Capabilities 返回综合了底层 Provider 策略、宿主文件检查点与生效 `max_checkpoints` 配置后的真实回退能力。
// 当策略依赖回合前预快照且用户已将 `max_checkpoints` 设为 0 时，诚实回报不支持原位对话回退；
// 当绑定了合格工作区且 `max_checkpoints > 0` 时，点亮 `SupportsFiles`。
func (c *RollbackCoordinator) Capabilities() contracts.RollbackStrategyCapabilities {
	if c == nil {
		return contracts.RollbackStrategyCapabilities{}
	}
	c.mu.RLock()
	strat := c.strategy
	ws := c.wsCheckpointer
	wsOK := c.wsEligible
	maxCP := c.maxCheckpoints
	convMaxCP := c.effectiveHeavyPreForkMaxCheckpointsLocked()
	c.mu.RUnlock()

	caps := strat.Capabilities()
	if caps.RequiresPreTurnCapture && convMaxCP == 0 {
		caps.SupportsConversation = false
	}
	caps.SupportsFiles = ws != nil && wsOK && maxCP > 0
	return caps
}

// NeedsHarnessForRollback 报告指定回退模式是否需要活跃的外部执行引擎会话实例。
// `ROLLBACK_MODE_FILES_ONLY` 纯由宿主文件检查点完成，休眠会话无需唤醒外部子进程。
func (c *RollbackCoordinator) NeedsHarnessForRollback(mode corev1.RollbackMode) bool {
	return mode != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY
}

// NeedsHarnessForRedo 报告重做顶部 steps 步是否需要活跃的外部执行引擎会话实例。
// 当待弹出的栈帧全部为 `ROLLBACK_MODE_FILES_ONLY` 时返回 false，实现休眠态零子进程唤醒文件重做。
func (c *RollbackCoordinator) NeedsHarnessForRedo(ctx context.Context, steps uint32) bool {
	if c == nil || c.store == nil {
		return true
	}
	rec, err := c.store.GetSession(ctx, c.sessionID)
	if err != nil || rec == nil {
		return true
	}
	stack := decodeRedoStack(rec.RedoStackJSON)
	if len(stack) == 0 {
		return false
	}
	n := int(steps)
	if n <= 0 {
		n = 1
	}
	if n > len(stack) {
		n = len(stack)
	}
	for i := 0; i < n; i++ {
		entry := stack[len(stack)-1-i]
		if normalizeEffectiveEntryMode(entry.Mode) != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
			return true
		}
	}
	return false
}

var _ contracts.PreCapturedTurnRollbackCoordinator = (*RollbackCoordinator)(nil)

// CapturePreTurnWorkspaceSnapshot 在热交接向底层引擎发出新 Prompt 之前提前采集干净的工作区文件基线快照，
// 防止新回合先于检查点修改磁盘文件导致文件轨回退基线被污染（BUG 0195 Q-06）。
func (c *RollbackCoordinator) CapturePreTurnWorkspaceSnapshot(ctx context.Context, turnID string) (*contracts.WorkspaceTurnSnapshot, error) {
	if c == nil || strings.TrimSpace(turnID) == "" {
		return nil, nil
	}
	c.mu.RLock()
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	wsOK := c.wsEligible
	maxCP := c.maxCheckpoints
	timeout := c.beforeTurnDelay
	c.mu.RUnlock()

	if ws == nil || !wsOK || maxCP <= 0 {
		return nil, nil
	}
	fileTimeout := timeout
	if fileTimeout < 5*time.Second {
		fileTimeout = 5 * time.Second
	}
	fileCtx, cancel := context.WithTimeout(ctx, fileTimeout)
	defer cancel()
	return ws.CaptureTurnStart(fileCtx, wsScope, turnID)
}

// DiscardPreTurnWorkspaceSnapshot 在热交接被对端提前拒收或失败时无痕清理预采集的工作区临时快照引用。
func (c *RollbackCoordinator) DiscardPreTurnWorkspaceSnapshot(ctx context.Context, snap *contracts.WorkspaceTurnSnapshot) {
	if c == nil || snap == nil || len(snap.Mounts) == 0 {
		return
	}
	c.mu.RLock()
	ws := c.wsCheckpointer
	c.mu.RUnlock()
	if ws == nil {
		return
	}
	pruneCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_ = ws.PruneSessionRefs(pruneCtx, c.sessionID, []*contracts.WorkspaceTurnSnapshot{snap}, false)
}

// PrepareTurn 在新一轮用户回合启动前执行三项薄封装治理动作：
//  1. 若存在未消费的 `redoStack`（回退后发送新消息覆盖旧分支），清空重做栈并将被覆盖的外部快照入队发件箱；
//  2. 若需要回合前锚点且非首轮（Turn 1 免备份短路），在独立 3s 超时下调用 `strategy.BeforeTurn`；
//     预打点偶发失败仅记录告警并跳过该单轮外部快照，绝不阻塞主对话；
//  3. 持久化本轮检查点，并按 `maxCheckpoints`（0..50）执行滑动窗口裁剪，淘汰最老超窗快照至持久化发件箱。
func (c *RollbackCoordinator) PrepareTurn(ctx context.Context, turnIndex int, turnID string, turnSeq uint64) error {
	return c.PrepareTurnWithWorkspaceSnapshot(ctx, turnIndex, turnID, turnSeq, nil, false)
}

// PrepareTurnWithWorkspaceSnapshot 与 [RollbackCoordinator.PrepareTurn] 语义一致，但允许直接复用热交接前已采集的
// 工作区文件基线快照，并可在底层会话忙态热交接时显式跳过必败的对话轨预分叉（BUG 0195 Q-06）。
func (c *RollbackCoordinator) PrepareTurnWithWorkspaceSnapshot(
	ctx context.Context,
	turnIndex int,
	turnID string,
	turnSeq uint64,
	preSnap *contracts.WorkspaceTurnSnapshot,
	skipConvPreFork bool,
) error {
	if c == nil || c.store == nil || strings.TrimSpace(turnID) == "" {
		return nil
	}

	c.mu.RLock()
	strat := c.strategy
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	wsOK := c.wsEligible
	maxCP := c.maxCheckpoints
	convMaxCP := c.effectiveHeavyPreForkMaxCheckpointsLocked()
	timeout := c.beforeTurnDelay
	c.mu.RUnlock()

	// 1. 新分支覆盖：排空挂起的 redoStack 及 superseded 检查点，防止废弃外部快照与隐藏 Git 引用泄漏。
	if err := c.discardPendingRedoBranch(ctx, strat, ws); err != nil {
		slog.Warn("failed to discard superseded redo branch before new turn",
			"session_id", c.sessionID,
			"turn_id", turnID,
			"error", err,
		)
	}

	caps := strat.Capabilities()
	anchor := contracts.TurnRollbackAnchor{
		SessionID:     c.sessionID,
		TurnID:        turnID,
		TurnSeq:       turnSeq,
		Status:        contracts.TurnCheckpointStatusActive,
		CreatedUnixMs: time.Now().UnixMilli(),
	}

	// 2. 并发执行对话轨道打点（2A）与工作区文件轨道打点（2B），消除串行叠加延迟（BUG 0197）。
	//    Turn 1 免备份短路：需要预分叉的引擎在首轮直接回退到空起点，无需克隆空库。
	shouldCaptureConv := caps.SupportsConversation
	if caps.RequiresPreTurnCapture {
		shouldCaptureConv = shouldCaptureConv && !skipConvPreFork && convMaxCP > 0 && turnIndex > 0
	}
	if shouldCaptureConv {
		c.syncActivePreForkIDsToStrategy(ctx, strat)
	}
	shouldCaptureFiles := ws != nil && wsOK && maxCP > 0 && preSnap == nil

	var (
		captured *contracts.TurnRollbackAnchor
		capErr   error
		wsSnap   = preSnap
		wsErr    error
	)

	switch {
	case shouldCaptureConv && shouldCaptureFiles:
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			capCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			captured, capErr = strat.BeforeTurn(capCtx, turnIndex, turnID)
		}()
		go func() {
			defer wg.Done()
			fileTimeout := timeout
			if fileTimeout < 5*time.Second {
				fileTimeout = 5 * time.Second
			}
			fileCtx, cancel := context.WithTimeout(ctx, fileTimeout)
			defer cancel()
			wsSnap, wsErr = ws.CaptureTurnStart(fileCtx, wsScope, turnID)
		}()
		wg.Wait()
	case shouldCaptureConv:
		capCtx, cancel := context.WithTimeout(ctx, timeout)
		captured, capErr = strat.BeforeTurn(capCtx, turnIndex, turnID)
		cancel()
	case shouldCaptureFiles:
		fileTimeout := timeout
		if fileTimeout < 5*time.Second {
			fileTimeout = 5 * time.Second
		}
		fileCtx, cancel := context.WithTimeout(ctx, fileTimeout)
		wsSnap, wsErr = ws.CaptureTurnStart(fileCtx, wsScope, turnID)
		cancel()
	}

	if shouldCaptureConv {
		if capErr != nil {
			slog.Warn("pre-turn rollback capture skipped due to provider error",
				"session_id", c.sessionID,
				"harness_kind", c.harnessKind.String(),
				"turn_id", turnID,
				"turn_index", turnIndex,
				"error", capErr,
			)
		} else if captured != nil {
			anchor.ExternalEntryID = strings.TrimSpace(captured.ExternalEntryID)
			anchor.PreTurnExternalID = strings.TrimSpace(captured.PreTurnExternalID)
			anchor.PreTurnExternalPath = strings.TrimSpace(captured.PreTurnExternalPath)
			if strings.TrimSpace(captured.WorkspaceSnapshotJSON) != "" {
				anchor.WorkspaceSnapshotJSON = captured.WorkspaceSnapshotJSON
			}
		}
	}

	if shouldCaptureFiles || wsSnap != nil {
		if wsErr != nil {
			slog.Warn("pre-turn workspace file checkpoint capture skipped",
				"session_id", c.sessionID,
				"turn_id", turnID,
				"turn_index", turnIndex,
				"error", wsErr,
			)
		} else if encoded := encodeWorkspaceSnapshot(wsSnap); encoded != "" {
			anchor.WorkspaceSnapshotJSON = encoded
		}
	}

	if err := c.store.SaveTurnCheckpoint(ctx, anchor); err != nil {
		return fmt.Errorf("save turn rollback checkpoint: %w", err)
	}

	// 3. 双轨滑动窗口裁剪：重型对话预分叉轨按 convMaxCP 独立瘦身，完整检查点与 Git 引用按 maxCP 裁剪。
	if (caps.RequiresPreTurnCapture || (ws != nil && wsOK)) && maxCP > 0 {
		if err := c.trimSlidingWindow(ctx, strat, ws, maxCP, convMaxCP); err != nil {
			slog.Warn("failed to trim rollback checkpoint sliding window",
				"session_id", c.sessionID,
				"max_checkpoints", maxCP,
				"heavy_conv_checkpoints", convMaxCP,
				"error", err,
			)
		}
	}

	return nil
}

var _ contracts.TurnChangesRollbackCoordinator = (*RollbackCoordinator)(nil)

// FinalizeTurn 在回合结束结算时记录工作区 PostTurn 树哈希及本轮文件增删统计（design/0043）。
func (c *RollbackCoordinator) FinalizeTurn(ctx context.Context, turnID string) error {
	_, err := c.FinalizeTurnWithChanges(ctx, turnID)
	return err
}

// FinalizeTurnWithChanges 在回合结束结算时记录工作区 PostTurn 树哈希及本轮文件增删统计，
// 并零额外进程返回各 Git 挂载（仅 MountCheckpointGitCommon）的双树逐文件变更明细（design/0098 §5.1）。
// 当工作区检查点未启用或 maxCheckpoints == 0 时返回 nil 切片与 nil 错误。
func (c *RollbackCoordinator) FinalizeTurnWithChanges(ctx context.Context, turnID string) ([]contracts.TurnMountFileChange, error) {
	if c == nil || c.store == nil || strings.TrimSpace(turnID) == "" {
		return nil, nil
	}
	c.mu.RLock()
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	wsOK := c.wsEligible
	c.mu.RUnlock()

	if ws == nil || !wsOK {
		return nil, nil
	}
	activeCPs, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return nil, err
	}
	for _, cp := range activeCPs {
		if cp.TurnID != turnID {
			continue
		}
		preSnap := decodeWorkspaceSnapshot(cp.WorkspaceSnapshotJSON)
		if preSnap == nil || len(preSnap.Mounts) == 0 {
			return nil, nil
		}
		settled, sErr := ws.FinalizeTurnEnd(ctx, wsScope, preSnap)
		if sErr != nil || settled == nil {
			return nil, sErr
		}
		var allChanges []contracts.TurnMountFileChange
		for _, ms := range settled.Mounts {
			if ms.Kind == contracts.MountCheckpointGitCommon && len(ms.TurnChanges) > 0 {
				allChanges = append(allChanges, ms.TurnChanges...)
			}
		}
		cp.WorkspaceSnapshotJSON = encodeWorkspaceSnapshot(settled)
		return allChanges, c.store.SaveTurnCheckpoint(ctx, cp)
	}
	return nil, nil
}

// ScheduleIdlePreFork 仅在回合正常完成且即将进入用户阅读/打字空闲窗口时触发后台异步预分叉（BUG 0197），
// 避免异常终态、即将自动归档/休眠/切模式重启或有排队连发回合时产生无意义的 50 MB 拷贝与回收抖动。
func (c *RollbackCoordinator) ScheduleIdlePreFork(ctx context.Context, turnID string) {
	if c == nil || c.store == nil {
		return
	}
	c.mu.RLock()
	strat := c.strategy
	convMaxCP := c.effectiveHeavyPreForkMaxCheckpointsLocked()
	c.mu.RUnlock()

	if convMaxCP <= 0 {
		return
	}
	idleStrat, ok := strat.(contracts.IdlePreForkStrategy)
	if !ok {
		return
	}
	c.syncActivePreForkIDsToStrategy(ctx, strat)
	idleStrat.OnTurnSettled(ctx, turnID)
}

func (c *RollbackCoordinator) syncActivePreForkIDsToStrategy(ctx context.Context, strat contracts.RollbackStrategy) {
	aware, ok := strat.(contracts.HeavyPreForkBudgetAwareStrategy)
	if !ok || c == nil || c.store == nil {
		return
	}
	activeCPs, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return
	}
	ids := make([]string, 0, len(activeCPs))
	for _, cp := range activeCPs {
		if id := strings.TrimSpace(cp.PreTurnExternalID); id != "" {
			ids = append(ids, id)
		}
	}
	aware.SetActivePreForkIDs(ids)
}

// Rollback 执行双轨三模（CONVERSATION_ONLY / CONVERSATION_AND_FILES / FILES_ONLY）Inclusive 零损原位回退（design/0040 & design/0043）。
func (c *RollbackCoordinator) Rollback(
	ctx context.Context,
	targetTurnID string,
	steps uint32,
	mode corev1.RollbackMode,
	force bool,
) (*RollbackOutcome, error) {
	if c == nil || c.store == nil {
		return nil, fmt.Errorf("%w: rollback coordinator is not initialized", contracts.ErrPreconditionFailed)
	}
	caps := c.Capabilities()
	effectiveMode, err := resolveEffectiveRollbackMode(mode, caps)
	if err != nil {
		return nil, err
	}

	needConv := effectiveMode != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY
	needFiles := effectiveMode == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY ||
		effectiveMode == corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES

	c.mu.RLock()
	strat := c.strategy
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	c.mu.RUnlock()

	sessionRec, err := c.store.GetSession(ctx, c.sessionID)
	if err != nil {
		return nil, err
	}
	activeMsgs, err := c.store.ListAllActiveMessages(ctx, c.sessionID)
	if err != nil {
		return nil, err
	}
	turns := groupActiveUserTurns(activeMsgs)
	if len(turns) == 0 {
		return nil, fmt.Errorf("%w: no active conversation turns to roll back", contracts.ErrPreconditionFailed)
	}

	cutIdx, err := resolveInclusiveCutIndex(turns, targetTurnID, steps)
	if err != nil {
		return nil, err
	}

	targetTurn := turns[cutIdx]
	isFirstTurn := cutIdx == 0
	rolledBackTurnSet := make(map[string]struct{}, len(turns)-cutIdx)
	rolledBackTurnIDs := make([]string, 0, len(turns)-cutIdx)
	for i := cutIdx; i < len(turns); i++ {
		rolledBackTurnSet[turns[i].TurnID] = struct{}{}
		rolledBackTurnIDs = append(rolledBackTurnIDs, turns[i].TurnID)
	}

	keptMessages := make([]*contracts.StoredMessage, 0, len(activeMsgs))
	for _, msg := range activeMsgs {
		if msg == nil {
			continue
		}
		if _, removed := rolledBackTurnSet[msg.TurnID]; removed {
			continue
		}
		keptMessages = append(keptMessages, msg)
	}

	activeAnchors, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return nil, err
	}
	anchorByTurn := make(map[string]contracts.TurnRollbackAnchor, len(activeAnchors))
	supersededAnchors := make([]contracts.TurnRollbackAnchor, 0, len(rolledBackTurnIDs))
	for _, a := range activeAnchors {
		anchorByTurn[a.TurnID] = a
		if needConv {
			if _, removed := rolledBackTurnSet[a.TurnID]; removed {
				supersededAnchors = append(supersededAnchors, a)
			}
		}
	}

	targetAnchor, hasAnchor := anchorByTurn[targetTurn.TurnID]
	if !hasAnchor {
		targetAnchor = contracts.TurnRollbackAnchor{
			SessionID: c.sessionID,
			TurnID:    targetTurn.TurnID,
			TurnSeq:   targetTurn.FirstSeq,
		}
	}
	if needConv && caps.RequiresPreTurnCapture && !isFirstTurn &&
		strings.TrimSpace(targetAnchor.PreTurnExternalID) == "" &&
		strings.TrimSpace(targetAnchor.PreTurnExternalPath) == "" {
		return nil, fmt.Errorf("%w: rollback checkpoint for turn %q is unavailable or expired outside retention window", contracts.ErrPreconditionFailed, targetTurn.TurnID)
	}

	var (
		targetWsSnap *contracts.WorkspaceTurnSnapshot
		redoWsSnap   *contracts.WorkspaceTurnSnapshot
	)
	expectedSeq := sessionRec.LatestSeq + 1

	if needFiles {
		if ws == nil {
			return nil, fmt.Errorf("%w: workspace file checkpointer is unavailable", contracts.ErrUnsupported)
		}
		targetWsSnap = decodeWorkspaceSnapshot(targetAnchor.WorkspaceSnapshotJSON)
		if targetWsSnap == nil || len(targetWsSnap.Mounts) == 0 {
			return nil, fmt.Errorf("%w: workspace file checkpoint for turn %q is unavailable or expired outside retention window", contracts.ErrPreconditionFailed, targetTurn.TurnID)
		}
		if !force {
			latestTurn := turns[len(turns)-1]
			if latestAnchor, ok := anchorByTurn[latestTurn.TurnID]; ok {
				if latestSnap := decodeWorkspaceSnapshot(latestAnchor.WorkspaceSnapshotJSON); latestSnap != nil {
					if drifted, dErr := ws.DetectExternalDrift(ctx, wsScope, latestSnap); dErr == nil && len(drifted) > 0 {
						return nil, fmt.Errorf("%w: %s", contracts.ErrWorkspaceExternalDrift, strings.Join(drifted, ", "))
					}
				}
			}
		}
		capturedRedo, capErr := ws.CaptureRedoSnapshot(ctx, wsScope, fmt.Sprintf("%d", expectedSeq))
		if capErr != nil {
			return nil, fmt.Errorf("capture pre-rollback workspace redo snapshot: %w", capErr)
		}
		redoWsSnap = capturedRedo
	}

	applyRes := &contracts.RollbackApplyResult{}
	if needConv {
		res, rbErr := strat.Rollback(ctx, isFirstTurn, targetAnchor, keptMessages)
		if rbErr != nil {
			if redoWsSnap != nil && ws != nil {
				_ = ws.PruneSessionRefs(ctx, c.sessionID, []*contracts.WorkspaceTurnSnapshot{redoWsSnap}, false)
			}
			return nil, rbErr
		}
		if res != nil {
			applyRes = res
		}
	}

	var (
		restoredFilesCount uint32
		skippedLargeFiles  []string
	)
	if needFiles {
		skippedLargeFiles = collectSkippedLargeFiles(targetWsSnap)
		restoredCnt, restoreErr := ws.RestoreSnapshot(ctx, wsScope, targetWsSnap)
		if restoreErr != nil {
			// 双轨双向补偿：磁盘还原失败时自动将外部对话引擎切回原会话并还原实时磁盘快照，严防脑裂。
			if needConv {
				_, _ = strat.Redo(ctx, applyRes.RedoToken, activeMsgs)
			}
			if redoWsSnap != nil {
				_, _ = ws.RestoreSnapshot(ctx, wsScope, redoWsSnap)
				_ = ws.PruneSessionRefs(ctx, c.sessionID, []*contracts.WorkspaceTurnSnapshot{redoWsSnap}, false)
			}
			return nil, restoreErr
		}
		restoredFilesCount = restoredCnt
		applyRes.RedoToken.PreRollbackWorkspaceJSON = encodeWorkspaceSnapshot(redoWsSnap)
	}

	var (
		restoredPrompt      string
		restoredMentions    []string
		restoredAttachments []*corev1.AttachmentContentBlock
		newUndoCount        uint32
		commitRolledIDs     []string
	)
	if needConv {
		restoredPrompt, restoredMentions, restoredAttachments = extractRestoredTurnPayload(targetTurn.UserMessage)
		newUndoCount = uint32(cutIdx)
		commitRolledIDs = rolledBackTurnIDs
	} else {
		newUndoCount = uint32(len(turns))
	}

	redoStack := decodeRedoStack(sessionRec.RedoStackJSON)
	newRedoCount := uint32(len(redoStack) + 1)

	now := time.Now().UnixMilli()
	redoEntry := contracts.RollbackRedoEntry{
		Mode:              effectiveMode,
		RollbackEventSeq:  expectedSeq,
		TargetTurnID:      targetTurn.TurnID,
		RolledBackTurnIDs: commitRolledIDs,
		Token:             applyRes.RedoToken,
		PreviousUndoCount: sessionRec.UndoCount,
		SupersededAnchors: supersededAnchors,
	}
	redoStack = append(redoStack, redoEntry)
	redoStackJSON := encodeRedoStack(redoStack)

	var newExtPtr *string
	if trimmedExt := strings.TrimSpace(applyRes.UpdatedExternalSessionID); trimmedExt != "" {
		newExtPtr = &trimmedExt
	}

	var purges []contracts.PendingExternalPurge
	if needConv && len(applyRes.DiscardedAnchors) > 0 {
		purges = buildPendingPurges(c.sessionID, c.harnessKind, strat.BuildPurgeTargets(applyRes.DiscardedAnchors), now)
	}

	evFrame := &corev1.SessionServerFrame{
		SessionId:       c.sessionID,
		TimestampUnixMs: now,
		TurnId:          targetTurn.TurnID,
		Event: &corev1.SessionServerFrame_SessionRolledBack{
			SessionRolledBack: &corev1.SessionRolledBackEvent{
				Mode:                effectiveMode,
				TargetTurnId:        targetTurn.TurnID,
				RolledBackTurnIds:   commitRolledIDs,
				UndoCount:           newUndoCount,
				RedoCount:           newRedoCount,
				RestoredPrompt:      restoredPrompt,
				RestoredMentions:    restoredMentions,
				RestoredAttachments: restoredAttachments,
				RestoredFilesCount:  restoredFilesCount,
				SkippedLargeFiles:   skippedLargeFiles,
			},
		},
	}
	storedEv := &contracts.StoredEvent{
		SessionID:       c.sessionID,
		TurnID:          targetTurn.TurnID,
		EventType:       "session_rolled_back",
		TimestampUnixMs: now,
		Frame:           evFrame,
	}

	actualSeq, err := c.store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:            c.sessionID,
		FilesOnly:            effectiveMode == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY,
		RolledBackTurnIDs:    commitRolledIDs,
		Event:                storedEv,
		NewExternalSessionID: newExtPtr,
		NewUndoCount:         newUndoCount,
		NewRedoCount:         newRedoCount,
		RedoStackJSON:        redoStackJSON,
		Purges:               purges,
		TimestampUnixMs:      now,
	})
	if err != nil {
		return nil, err
	}

	if actualSeq != expectedSeq {
		redoStack[len(redoStack)-1].RollbackEventSeq = actualSeq
		fixedJSON := encodeRedoStack(redoStack)
		if _, fixErr := c.store.AppendEventTx(ctx, c.sessionID, nil, nil, &contracts.SessionStatusUpdate{
			RedoStackJSON: &fixedJSON,
		}); fixErr != nil {
			slog.Warn("failed to reconcile redo entry rollback_event_seq", "session_id", c.sessionID, "error", fixErr)
		}
	}

	// FILES_ONLY 刻意保留了对话历史，向未消费上下文变更队列写入一条变更声明，防止下轮 AI 基于旧行号盲改文件。
	if effectiveMode == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
		_ = c.store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
			SessionID:     c.sessionID,
			Category:      contracts.ContextDeltaCategoryWorkspace,
			Op:            contracts.ContextDeltaOpAdd,
			TargetKey:     "rollback_files",
			DisplayLabel:  fmt.Sprintf("工作区文件已还原至较早检查点（共还原 %d 个文件），后续修改相关文件前请先重新读取磁盘最新内容", restoredFilesCount),
			CreatedUnixMs: now,
		})
	}

	if len(purges) > 0 {
		c.notifyPurgeQueued()
	}

	return &RollbackOutcome{
		Mode:                effectiveMode,
		EventSeq:            actualSeq,
		EventFrame:          storedEv.Frame,
		TargetTurnID:        targetTurn.TurnID,
		RolledBackTurnIDs:   commitRolledIDs,
		UpdatedExternalID:   strings.TrimSpace(applyRes.UpdatedExternalSessionID),
		UndoCount:           newUndoCount,
		RedoCount:           newRedoCount,
		RestoredPrompt:      restoredPrompt,
		RestoredMentions:    restoredMentions,
		RestoredAttachments: restoredAttachments,
		RestoredFilesCount:  restoredFilesCount,
		SkippedLargeFiles:   skippedLargeFiles,
		EnqueuedPurgeCount:  len(purges),
	}, nil
}

// Redo 执行双轨三模对称原位重做，弹出持久化 `redoStack` 顶部最多 steps 步（0 视为 1）。
func (c *RollbackCoordinator) Redo(ctx context.Context, steps uint32) (*RedoOutcome, error) {
	if c == nil || c.store == nil {
		return nil, fmt.Errorf("%w: rollback coordinator is not initialized", contracts.ErrPreconditionFailed)
	}
	caps := c.Capabilities()
	if !caps.SupportsConversation && !caps.SupportsFiles {
		return nil, fmt.Errorf("%w: rollback redo is not enabled or supported for this session", contracts.ErrUnsupported)
	}
	if steps == 0 {
		steps = 1
	}

	c.mu.RLock()
	strat := c.strategy
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	c.mu.RUnlock()

	sessionRec, err := c.store.GetSession(ctx, c.sessionID)
	if err != nil {
		return nil, err
	}
	redoStack := decodeRedoStack(sessionRec.RedoStackJSON)
	if len(redoStack) == 0 {
		return nil, fmt.Errorf("%w: nothing to redo for this session", contracts.ErrPreconditionFailed)
	}

	stepsToApply := int(steps)
	if stepsToApply > len(redoStack) {
		stepsToApply = len(redoStack)
	}

	outcome := &RedoOutcome{}
	for step := 0; step < stepsToApply; step++ {
		topIdx := len(redoStack) - 1
		entry := redoStack[topIdx]
		remainingStack := redoStack[:topIdx]
		entryMode := normalizeEffectiveEntryMode(entry.Mode)
		needConv := entryMode != corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY
		needFiles := entryMode == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY ||
			entryMode == corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES

		activeMsgs, err := c.store.ListAllActiveMessages(ctx, c.sessionID)
		if err != nil {
			return nil, err
		}
		var supersededMsgs []*contracts.StoredMessage
		if needConv {
			supersededMsgs, err = c.store.ListSupersededMessages(ctx, c.sessionID, entry.RollbackEventSeq)
			if err != nil {
				return nil, err
			}
		}

		mergedMsgs := make([]*contracts.StoredMessage, 0, len(activeMsgs)+len(supersededMsgs))
		mergedMsgs = append(mergedMsgs, activeMsgs...)
		mergedMsgs = append(mergedMsgs, supersededMsgs...)
		sort.SliceStable(mergedMsgs, func(i, j int) bool {
			return mergedMsgs[i].Seq < mergedMsgs[j].Seq
		})

		applyRes := &contracts.RollbackApplyResult{}
		if needConv {
			res, rErr := strat.Redo(ctx, entry.Token, mergedMsgs)
			if rErr != nil {
				return nil, rErr
			}
			if res != nil {
				applyRes = res
			}
		}

		var stepRestoredFiles uint32
		var redoWsSnap *contracts.WorkspaceTurnSnapshot
		if needFiles {
			redoWsSnap = decodeWorkspaceSnapshot(entry.Token.PreRollbackWorkspaceJSON)
			if ws != nil && redoWsSnap != nil && len(redoWsSnap.Mounts) > 0 {
				cnt, fErr := ws.RestoreSnapshot(ctx, wsScope, redoWsSnap)
				if fErr != nil {
					return nil, fErr
				}
				stepRestoredFiles = cnt
			}
		}

		restoredTurns := groupActiveUserTurns(mergedMsgs)
		newUndoCount := uint32(len(restoredTurns))
		newRedoCount := uint32(len(remainingStack))
		redoStackJSON := encodeRedoStack(remainingStack)

		now := time.Now().UnixMilli()
		var newExtPtr *string
		if trimmedExt := strings.TrimSpace(applyRes.UpdatedExternalSessionID); trimmedExt != "" {
			newExtPtr = &trimmedExt
		}

		var purges []contracts.PendingExternalPurge
		if needConv {
			discarded := append([]contracts.TurnRollbackAnchor(nil), applyRes.DiscardedAnchors...)
			if strings.TrimSpace(entry.Token.WorkingCopyExternalID) != "" || strings.TrimSpace(entry.Token.WorkingCopyExternalPath) != "" {
				discarded = append(discarded, contracts.TurnRollbackAnchor{
					SessionID:           c.sessionID,
					PreTurnExternalID:   strings.TrimSpace(entry.Token.WorkingCopyExternalID),
					PreTurnExternalPath: strings.TrimSpace(entry.Token.WorkingCopyExternalPath),
				})
			}
			purges = buildPendingPurges(c.sessionID, c.harnessKind, strat.BuildPurgeTargets(discarded), now)
		}

		pbRestored := make([]*corev1.StoredMessage, 0, len(supersededMsgs))
		for _, m := range supersededMsgs {
			if m != nil {
				pbRestored = append(pbRestored, m.ToProto())
			}
		}

		evFrame := &corev1.SessionServerFrame{
			SessionId:       c.sessionID,
			TimestampUnixMs: now,
			Event: &corev1.SessionServerFrame_SessionRedone{
				SessionRedone: &corev1.SessionRedoneEvent{
					RestoredMessages:   pbRestored,
					UndoCount:          newUndoCount,
					RedoCount:          newRedoCount,
					Mode:               entryMode,
					RestoredFilesCount: stepRestoredFiles,
				},
			},
		}
		storedEv := &contracts.StoredEvent{
			SessionID:       c.sessionID,
			EventType:       "session_redone",
			TimestampUnixMs: now,
			Frame:           evFrame,
		}

		seq, err := c.store.CommitRedoTx(ctx, contracts.CommitRedoParams{
			SessionID:            c.sessionID,
			RollbackEventSeq:     entry.RollbackEventSeq,
			RestoredTurnIDs:      entry.RolledBackTurnIDs,
			Event:                storedEv,
			NewExternalSessionID: newExtPtr,
			NewUndoCount:         newUndoCount,
			NewRedoCount:         newRedoCount,
			RedoStackJSON:        redoStackJSON,
			Purges:               purges,
			TimestampUnixMs:      now,
		})
		if err != nil {
			return nil, err
		}

		if redoWsSnap != nil && ws != nil {
			_ = ws.PruneSessionRefs(ctx, c.sessionID, []*contracts.WorkspaceTurnSnapshot{redoWsSnap}, false)
		}

		if entryMode == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
			// 若栈中已无其他未重做的 FILES_ONLY 步，自动反向抵消未消费的 workspace ContextDelta。
			hasRemainingFilesOnly := false
			for _, rem := range remainingStack {
				if normalizeEffectiveEntryMode(rem.Mode) == corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY {
					hasRemainingFilesOnly = true
					break
				}
			}
			if !hasRemainingFilesOnly {
				_ = c.store.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
					SessionID:     c.sessionID,
					Category:      contracts.ContextDeltaCategoryWorkspace,
					Op:            contracts.ContextDeltaOpRemove,
					TargetKey:     "rollback_files",
					DisplayLabel:  "已取消文件检查点还原",
					CreatedUnixMs: now,
				})
			}
		}

		if len(purges) > 0 {
			c.notifyPurgeQueued()
		}

		redoStack = remainingStack
		outcome.LastMode = entryMode
		outcome.EventSeq = seq
		outcome.EventFrames = append(outcome.EventFrames, storedEv.Frame)
		outcome.RedoneTurns += uint32(len(entry.RolledBackTurnIDs))
		outcome.RestoredFilesCount += stepRestoredFiles
		if newExtPtr != nil {
			outcome.UpdatedExternalID = *newExtPtr
		}
		outcome.UndoCount = newUndoCount
		outcome.RedoCount = newRedoCount
		outcome.EnqueuedPurgeCount += len(purges)
	}

	return outcome, nil
}

func sumTurnSnapshotStats(wsSnap *contracts.WorkspaceTurnSnapshot) (filesChanged, additions, deletions uint32) {
	if wsSnap == nil {
		return 0, 0, 0
	}
	for _, ms := range wsSnap.Mounts {
		filesChanged += ms.TurnFilesChanged
		additions += ms.TurnAdditions
		deletions += ms.TurnDeletions
	}
	return filesChanged, additions, deletions
}

func (c *RollbackCoordinator) listActiveUserTurns(ctx context.Context) ([]activeUserTurn, error) {
	if headerLister, ok := c.store.(contracts.ActiveUserTurnHeaderLister); ok {
		headers, hErr := headerLister.ListActiveUserTurnHeaders(ctx, c.sessionID)
		if hErr != nil {
			return nil, hErr
		}
		turns := make([]activeUserTurn, 0, len(headers))
		for _, h := range headers {
			turns = append(turns, activeUserTurn{
				TurnID:   h.TurnID,
				FirstSeq: h.FirstSeq,
			})
		}
		return turns, nil
	}
	activeMsgs, err := c.store.ListAllActiveMessages(ctx, c.sessionID)
	if err != nil {
		return nil, err
	}
	return groupActiveUserTurns(activeMsgs), nil
}

// ListCheckpoints 返回当前会话活跃时间轴上各轮检查点的可回退状态、累计变更文件统计及外部手改漂移提示（design/0043）。
func (c *RollbackCoordinator) ListCheckpoints(ctx context.Context, includeFileList bool) (*corev1.ListTurnCheckpointsResponse, error) {
	return c.ListCheckpointsWithOptions(ctx, contracts.ListCheckpointsOptions{
		IncludeFileList: includeFileList,
	})
}

// ListCheckpointsWithOptions 按指定粒度返回当前会话活跃时间轴上的检查点列表；
// 当 opts.SummaryOnly 为 true 时仅执行纯 SQLite 查询（零 git 子进程开销），具体文件变更清单交由 GetCheckpointDetail 按需获取。
func (c *RollbackCoordinator) ListCheckpointsWithOptions(
	ctx context.Context,
	opts contracts.ListCheckpointsOptions,
) (*corev1.ListTurnCheckpointsResponse, error) {
	if c == nil || c.store == nil {
		return &corev1.ListTurnCheckpointsResponse{}, nil
	}
	caps := c.Capabilities()
	c.mu.RLock()
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	c.mu.RUnlock()

	turns, err := c.listActiveUserTurns(ctx)
	if err != nil {
		return nil, err
	}
	anchors, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return nil, err
	}
	anchorByTurn := make(map[string]contracts.TurnRollbackAnchor, len(anchors))
	for _, a := range anchors {
		anchorByTurn[a.TurnID] = a
	}

	resp := &corev1.ListTurnCheckpointsResponse{
		Checkpoints: make([]*corev1.TurnCheckpointSummary, 0, len(turns)),
	}
	// BUG 0199: 同一请求内多个轮次共享等价挂载工作树快照（忽略每轮唯一的 pinned_ref / captured_at_ms 等非差异字段）
	// 时复用单次 DiffToCurrent 结果，减少重复 git fork；复用 Files 时深拷贝 Protobuf 元素杜绝跨轮共享指针。
	var diffMemo map[string]*contracts.CheckpointDiffResult
	if !opts.SummaryOnly {
		diffMemo = make(map[string]*contracts.CheckpointDiffResult, len(turns))
	}

	for idx, t := range turns {
		anchor, ok := anchorByTurn[t.TurnID]
		canConv := caps.SupportsConversation
		if canConv && caps.RequiresPreTurnCapture && idx > 0 {
			canConv = ok && (strings.TrimSpace(anchor.PreTurnExternalID) != "" || strings.TrimSpace(anchor.PreTurnExternalPath) != "")
		}
		wsSnap := decodeWorkspaceSnapshot(anchor.WorkspaceSnapshotJSON)
		canFiles := caps.SupportsFiles && wsSnap != nil && len(wsSnap.Mounts) > 0
		turnFiles, turnAdd, turnDel := sumTurnSnapshotStats(wsSnap)

		summary := &corev1.TurnCheckpointSummary{
			TurnId:                  t.TurnID,
			TurnSeq:                 t.FirstSeq,
			CreatedUnixMs:           anchor.CreatedUnixMs,
			CanRollbackConversation: canConv,
			CanRollbackFiles:        canFiles,
			SkippedLargeFiles:       collectSkippedLargeFiles(wsSnap),
			StatsComputed:           !opts.SummaryOnly || !canFiles,
			TurnFilesChanged:        turnFiles,
			TurnAdditions:           turnAdd,
			TurnDeletions:           turnDel,
		}
		if !opts.SummaryOnly && canFiles && ws != nil {
			memoKey := checkpointDiffMemoKey(wsSnap, opts.IncludeFileList)
			if memoKey != "" {
				diffRes, cached := diffMemo[memoKey]
				if !cached {
					if computed, dErr := ws.DiffToCurrent(ctx, wsScope, wsSnap, contracts.CheckpointDiffOptions{
						IncludeFileList: opts.IncludeFileList,
						IncludePatch:    false,
					}); dErr == nil {
						diffRes = computed
					}
					diffMemo[memoKey] = diffRes
				}
				if diffRes != nil {
					summary.CumulativeFilesChanged = diffRes.FilesChanged
					summary.CumulativeAdditions = diffRes.Additions
					summary.CumulativeDeletions = diffRes.Deletions
					summary.Files = cloneCheckpointFileChanges(diffRes.Files)
				}
			}
		}
		resp.Checkpoints = append(resp.Checkpoints, summary)
	}

	if !opts.SummaryOnly && ws != nil && len(turns) > 0 {
		latestAnchor := anchorByTurn[turns[len(turns)-1].TurnID]
		if latestSnap := decodeWorkspaceSnapshot(latestAnchor.WorkspaceSnapshotJSON); latestSnap != nil {
			if drifted, dErr := ws.DetectExternalDrift(ctx, wsScope, latestSnap); dErr == nil && len(drifted) > 0 {
				resp.HasExternalUncommittedDrift = true
				resp.ExternalDriftFiles = drifted
			}
		}
	}
	return resp, nil
}

// GetCheckpointDetail 按需计算单个指定轮次检查点相对当前实时工作区的累计变更统计、文件明细清单与外部手改漂移状态（design/0043）。
func (c *RollbackCoordinator) GetCheckpointDetail(
	ctx context.Context,
	req *corev1.GetTurnCheckpointDetailRequest,
) (*corev1.GetTurnCheckpointDetailResponse, error) {
	if c == nil || c.store == nil || req == nil {
		return nil, fmt.Errorf("%w: request is required", contracts.ErrInvalidArgument)
	}
	turnID := strings.TrimSpace(req.GetTurnId())
	if turnID == "" {
		return nil, fmt.Errorf("%w: turn_id is required", contracts.ErrInvalidArgument)
	}

	caps := c.Capabilities()
	c.mu.RLock()
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	c.mu.RUnlock()

	turns, err := c.listActiveUserTurns(ctx)
	if err != nil {
		return nil, err
	}
	targetIdx := -1
	var targetTurn activeUserTurn
	for idx, t := range turns {
		if t.TurnID == turnID {
			targetIdx = idx
			targetTurn = t
			break
		}
	}
	if targetIdx < 0 {
		return nil, fmt.Errorf("%w: turn checkpoint %q not found", contracts.ErrNotFound, turnID)
	}

	anchors, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return nil, err
	}
	anchorByTurn := make(map[string]contracts.TurnRollbackAnchor, len(anchors))
	for _, a := range anchors {
		anchorByTurn[a.TurnID] = a
	}

	anchor, ok := anchorByTurn[targetTurn.TurnID]
	canConv := caps.SupportsConversation
	if canConv && caps.RequiresPreTurnCapture && targetIdx > 0 {
		canConv = ok && (strings.TrimSpace(anchor.PreTurnExternalID) != "" || strings.TrimSpace(anchor.PreTurnExternalPath) != "")
	}
	wsSnap := decodeWorkspaceSnapshot(anchor.WorkspaceSnapshotJSON)
	canFiles := caps.SupportsFiles && wsSnap != nil && len(wsSnap.Mounts) > 0
	turnFiles, turnAdd, turnDel := sumTurnSnapshotStats(wsSnap)

	summary := &corev1.TurnCheckpointSummary{
		TurnId:                  targetTurn.TurnID,
		TurnSeq:                 targetTurn.FirstSeq,
		CreatedUnixMs:           anchor.CreatedUnixMs,
		CanRollbackConversation: canConv,
		CanRollbackFiles:        canFiles,
		SkippedLargeFiles:       collectSkippedLargeFiles(wsSnap),
		StatsComputed:           true,
		TurnFilesChanged:        turnFiles,
		TurnAdditions:           turnAdd,
		TurnDeletions:           turnDel,
	}
	if canFiles && ws != nil {
		if diffRes, dErr := ws.DiffToCurrent(ctx, wsScope, wsSnap, contracts.CheckpointDiffOptions{
			IncludeFileList: true,
			IncludePatch:    false,
		}); dErr == nil && diffRes != nil {
			summary.CumulativeFilesChanged = diffRes.FilesChanged
			summary.CumulativeAdditions = diffRes.Additions
			summary.CumulativeDeletions = diffRes.Deletions
			summary.Files = cloneCheckpointFileChanges(diffRes.Files)
		}
	}

	resp := &corev1.GetTurnCheckpointDetailResponse{
		Checkpoint: summary,
	}
	if ws != nil && len(turns) > 0 {
		latestAnchor := anchorByTurn[turns[len(turns)-1].TurnID]
		if latestSnap := decodeWorkspaceSnapshot(latestAnchor.WorkspaceSnapshotJSON); latestSnap != nil {
			if drifted, dErr := ws.DetectExternalDrift(ctx, wsScope, latestSnap); dErr == nil && len(drifted) > 0 {
				resp.HasExternalUncommittedDrift = true
				resp.ExternalDriftFiles = drifted
			}
		}
	}
	return resp, nil
}

// GetCheckpointDiff 计算指定回合检查点相对当前实时工作区的单文件或全量 Unified Diff（design/0043）。
func (c *RollbackCoordinator) GetCheckpointDiff(
	ctx context.Context,
	req *corev1.GetTurnCheckpointDiffRequest,
) (*corev1.GetTurnCheckpointDiffResponse, error) {
	if c == nil || c.store == nil || req == nil {
		return nil, fmt.Errorf("%w: request is required", contracts.ErrInvalidArgument)
	}
	turnID := strings.TrimSpace(req.GetTurnId())
	if turnID == "" {
		return nil, fmt.Errorf("%w: turn_id is required", contracts.ErrInvalidArgument)
	}

	c.mu.RLock()
	ws := c.wsCheckpointer
	wsScope := c.wsScope
	c.mu.RUnlock()
	if ws == nil {
		return nil, fmt.Errorf("%w: workspace file checkpointer is unavailable", contracts.ErrUnsupported)
	}

	anchors, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return nil, err
	}
	var targetSnap *contracts.WorkspaceTurnSnapshot
	for _, a := range anchors {
		if a.TurnID == turnID {
			targetSnap = decodeWorkspaceSnapshot(a.WorkspaceSnapshotJSON)
			break
		}
	}
	if targetSnap == nil || len(targetSnap.Mounts) == 0 {
		return nil, fmt.Errorf("%w: workspace file checkpoint for turn %q not found", contracts.ErrNotFound, turnID)
	}

	diffRes, err := ws.DiffToCurrent(ctx, wsScope, targetSnap, contracts.CheckpointDiffOptions{
		IncludeFileList: false,
		IncludePatch:    true,
		MountKey:        req.GetMountKey(),
		RelativePath:    req.GetRelativePath(),
		ContextLines:    req.GetContextLines(),
		MaxBytes:        req.GetMaxBytes(),
	})
	if err != nil {
		return nil, err
	}
	return &corev1.GetTurnCheckpointDiffResponse{
		UnifiedDiff: diffRes.UnifiedDiff,
		Truncated:   diffRes.Truncated,
		IsBinary:    diffRes.IsBinary,
		OldContent:  diffRes.OldContent,
		NewContent:  diffRes.NewContent,
	}, nil
}

// PruneAllWorkspaceCheckpoints 收集并物理清理指定会话在所有挂载仓下的隐藏检查点引用与私有影子裸库（供 DeleteSession 调用）。
func PruneAllWorkspaceCheckpoints(
	ctx context.Context,
	store contracts.RollbackStore,
	sessionID string,
	redoStackJSON string,
	ws contracts.WorkspaceCheckpointer,
) {
	if ws == nil || strings.TrimSpace(sessionID) == "" {
		return
	}
	var snaps []*contracts.WorkspaceTurnSnapshot
	if store != nil {
		if cps, err := store.ListTurnCheckpoints(ctx, sessionID, ""); err == nil {
			for _, cp := range cps {
				if s := decodeWorkspaceSnapshot(cp.WorkspaceSnapshotJSON); s != nil {
					snaps = append(snaps, s)
				}
			}
		}
	}
	for _, entry := range decodeRedoStack(redoStackJSON) {
		if s := decodeWorkspaceSnapshot(entry.Token.PreRollbackWorkspaceJSON); s != nil {
			snaps = append(snaps, s)
		}
	}
	_ = ws.PruneSessionRefs(ctx, sessionID, snaps, true)
}

// CollectAllRollbackPurges 收集指定会话（含活跃、休眠或冷态）所有未销毁的回合检查点与持久化 redoStack 中
// 残留的外部快照句柄，转换为可原子入队 `pending_external_purges` 的任务列表（供 DeleteSession 联动销毁）。
func CollectAllRollbackPurges(
	ctx context.Context,
	store contracts.RollbackStore,
	rec *contracts.SessionRecord,
	strategy contracts.RollbackStrategy,
) ([]contracts.PendingExternalPurge, error) {
	if store == nil || rec == nil {
		return nil, nil
	}
	checkpoints, err := store.ListTurnCheckpoints(ctx, rec.SessionID, "")
	if err != nil {
		return nil, err
	}

	var anchors []contracts.TurnRollbackAnchor
	for _, cp := range checkpoints {
		if cp.Status == contracts.TurnCheckpointStatusPurged {
			continue
		}
		if strings.TrimSpace(cp.PreTurnExternalID) != "" || strings.TrimSpace(cp.PreTurnExternalPath) != "" {
			anchors = append(anchors, cp)
		}
	}

	// 提取持久化 redoStack 中滞留的外部快照 ID（如回退前活跃的旧分支 ID 与临时工作副本 ID）。
	var redo []contracts.RollbackRedoEntry
	if raw := strings.TrimSpace(rec.RedoStackJSON); raw != "" {
		if err := json.Unmarshal([]byte(raw), &redo); err != nil {
			return nil, fmt.Errorf("decode redo stack for purge: %w", err)
		}
	}
	for _, entry := range redo {
		if id := strings.TrimSpace(entry.Token.PreviousExternalSessionID); id != "" && id != strings.TrimSpace(rec.ExternalSessionID) {
			anchors = append(anchors, contracts.TurnRollbackAnchor{
				SessionID:         rec.SessionID,
				PreTurnExternalID: id,
			})
		}
		id, path := strings.TrimSpace(entry.Token.WorkingCopyExternalID), strings.TrimSpace(entry.Token.WorkingCopyExternalPath)
		if path != "" || (id != "" && id != strings.TrimSpace(rec.ExternalSessionID)) {
			anchors = append(anchors, contracts.TurnRollbackAnchor{
				SessionID:           rec.SessionID,
				PreTurnExternalID:   id,
				PreTurnExternalPath: strings.TrimSpace(entry.Token.WorkingCopyExternalPath),
			})
		}
		for _, sup := range entry.SupersededAnchors {
			if strings.TrimSpace(sup.PreTurnExternalID) != "" || strings.TrimSpace(sup.PreTurnExternalPath) != "" {
				anchors = append(anchors, sup)
			}
		}
	}

	// 活跃策略也需要主线锚点，以保留运行时已知的路径、隔离配置和真实 provider。
	mainExtID := strings.TrimSpace(rec.ExternalSessionID)
	if rec.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO && mainExtID != "" {
		hasMain := false
		for _, anc := range anchors {
			if strings.TrimSpace(anc.PreTurnExternalID) == mainExtID {
				hasMain = true
				break
			}
		}
		if !hasMain {
			anchors = append(anchors, contracts.TurnRollbackAnchor{
				SessionID:         rec.SessionID,
				PreTurnExternalID: mainExtID,
			})
		}
	}

	if len(anchors) == 0 {
		return nil, nil
	}

	var targets []contracts.HarnessStoragePurgeTarget
	if strategy != nil {
		targets = strategy.BuildPurgeTargets(anchors)
	}
	if len(targets) == 0 {
		// 冷态无活跃 Strategy 实例时，仍按锚点原始标识与会话真实 provider_id 构造脱敏销毁目标交由驱动级 Purger 处理。
		targets = defaultPurgeTargetsFromAnchors(rec.SessionID, rec.HarnessKind, rec.ProviderID, anchors)
	}
	for i := range targets {
		if strings.TrimSpace(targets[i].ProviderID) == "" {
			targets[i].ProviderID = rec.ProviderID
		}
	}
	if fallbackProf := buildSessionRecordPurgeProfileJSON(rec); fallbackProf != "" {
		for i := range targets {
			if strings.TrimSpace(targets[i].LaunchProfileJSON) == "" {
				targets[i].LaunchProfileJSON = fallbackProf
			}
		}
	}
	return buildPendingPurges(rec.SessionID, rec.HarnessKind, targets, time.Now().UnixMilli()), nil
}

// ==============================
// 私有滑动窗口、消息分轮与序列化助手
// ==============================

func (c *RollbackCoordinator) discardPendingRedoBranch(
	ctx context.Context,
	strat contracts.RollbackStrategy,
	ws contracts.WorkspaceCheckpointer,
) error {
	rec, err := c.store.GetSession(ctx, c.sessionID)
	if err != nil {
		return err
	}
	c.mu.Lock()
	stagedJSON := c.stagedRedoStackJSON
	c.stagedRedoStackJSON = ""
	c.mu.Unlock()

	redoStack := decodeRedoStack(rec.RedoStackJSON)
	if stagedJSON != "" {
		redoStack = append(redoStack, decodeRedoStack(stagedJSON)...)
	}
	supersededCPs, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusSuperseded)
	if err != nil {
		return err
	}
	if len(redoStack) == 0 && len(supersededCPs) == 0 && rec.RedoCount == 0 {
		return nil
	}

	var (
		turnIDs       []string
		anchors       []contracts.TurnRollbackAnchor
		discardedSnap []*contracts.WorkspaceTurnSnapshot
	)
	for _, cp := range supersededCPs {
		turnIDs = append(turnIDs, cp.TurnID)
		if strings.TrimSpace(cp.PreTurnExternalID) != "" || strings.TrimSpace(cp.PreTurnExternalPath) != "" {
			anchors = append(anchors, cp)
		}
		if s := decodeWorkspaceSnapshot(cp.WorkspaceSnapshotJSON); s != nil {
			discardedSnap = append(discardedSnap, s)
		}
	}
	for _, entry := range redoStack {
		if id := strings.TrimSpace(entry.Token.PreviousExternalSessionID); id != "" && id != strings.TrimSpace(rec.ExternalSessionID) {
			anchors = append(anchors, contracts.TurnRollbackAnchor{
				SessionID:         c.sessionID,
				PreTurnExternalID: id,
			})
		}
		if s := decodeWorkspaceSnapshot(entry.Token.PreRollbackWorkspaceJSON); s != nil {
			discardedSnap = append(discardedSnap, s)
		}
	}

	now := time.Now().UnixMilli()
	targets := strat.BuildPurgeTargets(anchors)
	if len(targets) == 0 && len(anchors) > 0 {
		targets = defaultPurgeTargetsFromAnchors(c.sessionID, c.harnessKind, rec.ProviderID, anchors)
	}
	purges := buildPendingPurges(c.sessionID, c.harnessKind, targets, now)

	if err := c.store.MarkTurnCheckpointsPurgedTx(ctx, c.sessionID, turnIDs, true, purges); err != nil {
		return err
	}
	if ws != nil && len(discardedSnap) > 0 {
		_ = ws.PruneSessionRefs(ctx, c.sessionID, discardedSnap, false)
	}
	if len(purges) > 0 {
		c.notifyPurgeQueued()
	}
	return nil
}

type externalOnlyCheckpointCleaner interface {
	ClearTurnCheckpointsExternalOnlyTx(ctx context.Context, sessionID string, turnIDs []string, purges []contracts.PendingExternalPurge) error
}

func (c *RollbackCoordinator) trimSlidingWindow(
	ctx context.Context,
	strat contracts.RollbackStrategy,
	ws contracts.WorkspaceCheckpointer,
	maxCheckpoints int,
	convMaxCheckpoints int,
) error {
	activeCPs, err := c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
	if err != nil {
		return err
	}

	// 1. 双轨解耦瘦身（BUG 0197）：重型预分叉对话轨窗口（默认 5 轮）窄于 Git 文件轨（默认 20 轮）时，
	//    先仅淘汰超出 convMaxCheckpoints 的最老外部预分叉 .db 句柄，完整保留其工作区 Git 快照。
	caps := strat.Capabilities()
	if caps.RequiresPreTurnCapture && convMaxCheckpoints >= 0 && convMaxCheckpoints < maxCheckpoints {
		var convCPs []contracts.TurnRollbackAnchor
		for _, cp := range activeCPs {
			if strings.TrimSpace(cp.PreTurnExternalID) != "" || strings.TrimSpace(cp.PreTurnExternalPath) != "" {
				convCPs = append(convCPs, cp)
			}
		}
		if convOverflow := len(convCPs) - convMaxCheckpoints; convOverflow > 0 {
			convEvict := convCPs[:convOverflow]
			convTurnIDs := make([]string, 0, len(convEvict))
			for _, cp := range convEvict {
				convTurnIDs = append(convTurnIDs, cp.TurnID)
			}
			now := time.Now().UnixMilli()
			targets := strat.BuildPurgeTargets(convEvict)
			if len(targets) == 0 {
				if rec, rErr := c.store.GetSession(ctx, c.sessionID); rErr == nil && rec != nil {
					targets = defaultPurgeTargetsFromAnchors(c.sessionID, c.harnessKind, rec.ProviderID, convEvict)
					if fallbackProf := buildSessionRecordPurgeProfileJSON(rec); fallbackProf != "" {
						for i := range targets {
							if strings.TrimSpace(targets[i].LaunchProfileJSON) == "" {
								targets[i].LaunchProfileJSON = fallbackProf
							}
						}
					}
				}
			}
			purges := buildPendingPurges(c.sessionID, c.harnessKind, targets, now)
			if cleaner, ok := c.store.(externalOnlyCheckpointCleaner); ok {
				if err := cleaner.ClearTurnCheckpointsExternalOnlyTx(ctx, c.sessionID, convTurnIDs, purges); err != nil {
					return err
				}
			} else {
				if err := c.store.MarkTurnCheckpointsPurgedTx(ctx, c.sessionID, convTurnIDs, false, purges); err != nil {
					return err
				}
			}
			if len(purges) > 0 {
				c.notifyPurgeQueued()
			}
			// 重新拉取最新 active 列表供后续完整窗口裁剪。
			activeCPs, err = c.store.ListTurnCheckpoints(ctx, c.sessionID, contracts.TurnCheckpointStatusActive)
			if err != nil {
				return err
			}
		}
	}

	// 2. 完整检查点窗口裁剪（maxCheckpoints，默认 20 轮）：淘汰超窗整条检查点与隐藏 Git 引用。
	var snapshotCPs []contracts.TurnRollbackAnchor
	for _, cp := range activeCPs {
		hasExt := strings.TrimSpace(cp.PreTurnExternalID) != "" || strings.TrimSpace(cp.PreTurnExternalPath) != ""
		hasWs := ws != nil && decodeWorkspaceSnapshot(cp.WorkspaceSnapshotJSON) != nil
		if hasExt || hasWs {
			snapshotCPs = append(snapshotCPs, cp)
		}
	}
	overflow := len(snapshotCPs) - maxCheckpoints
	if overflow <= 0 {
		return nil
	}

	evict := snapshotCPs[:overflow]
	turnIDs := make([]string, 0, len(evict))
	var evictedSnaps []*contracts.WorkspaceTurnSnapshot
	for _, cp := range evict {
		turnIDs = append(turnIDs, cp.TurnID)
		if s := decodeWorkspaceSnapshot(cp.WorkspaceSnapshotJSON); s != nil {
			evictedSnaps = append(evictedSnaps, s)
		}
	}
	now := time.Now().UnixMilli()
	targets := strat.BuildPurgeTargets(evict)
	if len(targets) == 0 {
		if rec, rErr := c.store.GetSession(ctx, c.sessionID); rErr == nil && rec != nil {
			targets = defaultPurgeTargetsFromAnchors(c.sessionID, c.harnessKind, rec.ProviderID, evict)
			if fallbackProf := buildSessionRecordPurgeProfileJSON(rec); fallbackProf != "" {
				for i := range targets {
					if strings.TrimSpace(targets[i].LaunchProfileJSON) == "" {
						targets[i].LaunchProfileJSON = fallbackProf
					}
				}
			}
		}
	}
	purges := buildPendingPurges(c.sessionID, c.harnessKind, targets, now)
	if err := c.store.MarkTurnCheckpointsPurgedTx(ctx, c.sessionID, turnIDs, false, purges); err != nil {
		return err
	}
	if ws != nil && len(evictedSnaps) > 0 {
		_ = ws.PruneSessionRefs(ctx, c.sessionID, evictedSnaps, false)
	}
	if len(purges) > 0 {
		c.notifyPurgeQueued()
	}
	return nil
}

func (c *RollbackCoordinator) notifyPurgeQueued() {
	if c != nil && c.onPurgeQueued != nil {
		c.onPurgeQueued()
	}
}

func clampRollbackCheckpoints(v int) int {
	if v < 0 {
		return 0
	}
	if v > contracts.MaxRollbackCheckpointsLimit {
		return contracts.MaxRollbackCheckpointsLimit
	}
	return v
}

func resolveEffectiveRollbackMode(mode corev1.RollbackMode, caps contracts.RollbackStrategyCapabilities) (corev1.RollbackMode, error) {
	switch mode {
	case corev1.RollbackMode_ROLLBACK_MODE_UNSPECIFIED:
		if caps.SupportsConversation {
			return corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY, nil
		}
		if caps.SupportsFiles {
			return corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY, nil
		}
		return mode, fmt.Errorf("%w: rollback is not enabled or supported for this session", contracts.ErrUnsupported)
	case corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY:
		if !caps.SupportsConversation {
			return mode, fmt.Errorf("%w: conversation rollback is not enabled or supported for this session", contracts.ErrUnsupported)
		}
		return mode, nil
	case corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY:
		if !caps.SupportsFiles {
			return mode, fmt.Errorf("%w: workspace file checkpoint rollback is not enabled or supported for this session", contracts.ErrUnsupported)
		}
		return mode, nil
	case corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES:
		if !caps.SupportsConversation {
			return mode, fmt.Errorf("%w: conversation rollback is not enabled or supported for this session", contracts.ErrUnsupported)
		}
		if !caps.SupportsFiles {
			return mode, fmt.Errorf("%w: workspace file checkpoint rollback is not enabled or supported for this session", contracts.ErrUnsupported)
		}
		return mode, nil
	default:
		return mode, fmt.Errorf("%w: unknown rollback mode %v", contracts.ErrInvalidArgument, mode)
	}
}

func normalizeEffectiveEntryMode(mode corev1.RollbackMode) corev1.RollbackMode {
	if mode == corev1.RollbackMode_ROLLBACK_MODE_UNSPECIFIED {
		return corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY
	}
	return mode
}

func encodeWorkspaceSnapshot(snap *contracts.WorkspaceTurnSnapshot) string {
	if snap == nil || len(snap.Mounts) == 0 {
		return ""
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return ""
	}
	return string(raw)
}

func decodeWorkspaceSnapshot(raw string) *contracts.WorkspaceTurnSnapshot {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return nil
	}
	var snap contracts.WorkspaceTurnSnapshot
	if err := json.Unmarshal([]byte(trimmed), &snap); err != nil || len(snap.Mounts) == 0 {
		return nil
	}
	return &snap
}

func collectSkippedLargeFiles(snap *contracts.WorkspaceTurnSnapshot) []string {
	if snap == nil || len(snap.Mounts) == 0 {
		return nil
	}
	multi := len(snap.Mounts) > 1
	var out []string
	for _, ms := range snap.Mounts {
		for _, f := range ms.SkippedLargeFiles {
			if multi && strings.TrimSpace(ms.MountAlias) != "" {
				out = append(out, ms.MountAlias+"/"+f)
			} else {
				out = append(out, f)
			}
		}
	}
	sort.Strings(out)
	return out
}

type activeUserTurn struct {
	TurnID      string
	FirstSeq    uint64
	UserMessage *contracts.StoredMessage
}

func groupActiveUserTurns(messages []*contracts.StoredMessage) []activeUserTurn {
	seen := make(map[string]int)
	var turns []activeUserTurn
	for _, msg := range messages {
		if msg == nil || strings.TrimSpace(msg.TurnID) == "" {
			continue
		}
		if idx, exists := seen[msg.TurnID]; exists {
			if turns[idx].UserMessage == nil && msg.Role == corev1.MessageRole_MESSAGE_ROLE_USER {
				turns[idx].UserMessage = msg
			}
			continue
		}
		// 仅把存在用户发起或有效 TurnID 的顺序轮次计入可回退主线。
		seen[msg.TurnID] = len(turns)
		item := activeUserTurn{
			TurnID:   msg.TurnID,
			FirstSeq: msg.Seq,
		}
		if msg.Role == corev1.MessageRole_MESSAGE_ROLE_USER {
			item.UserMessage = msg
		}
		turns = append(turns, item)
	}
	return turns
}

func resolveInclusiveCutIndex(turns []activeUserTurn, targetTurnID string, steps uint32) (int, error) {
	trimmed := strings.TrimSpace(targetTurnID)
	if trimmed != "" {
		for i, t := range turns {
			if t.TurnID == trimmed {
				return i, nil
			}
		}
		return -1, fmt.Errorf("%w: target turn %q not found in active timeline", contracts.ErrNotFound, trimmed)
	}
	n := int(steps)
	if n <= 0 {
		n = 1
	}
	cutIdx := len(turns) - n
	if cutIdx < 0 {
		cutIdx = 0
	}
	return cutIdx, nil
}

func extractRestoredTurnPayload(userMsg *contracts.StoredMessage) (string, []string, []*corev1.AttachmentContentBlock) {
	if userMsg == nil {
		return "", nil, nil
	}
	var (
		textParts   []string
		attachments []*corev1.AttachmentContentBlock
	)
	for _, b := range userMsg.Blocks {
		if b == nil {
			continue
		}
		if tb := b.GetText(); tb != nil {
			textParts = append(textParts, tb.GetText())
		}
		if ab := b.GetAttachment(); ab != nil {
			attachments = append(attachments, &corev1.AttachmentContentBlock{
				Name:          ab.GetName(),
				MimeType:      ab.GetMimeType(),
				Kind:          ab.GetKind(),
				LocalPath:     ab.GetLocalPath(),
				SizeBytes:     ab.GetSizeBytes(),
				ThumbnailData: append([]byte(nil), ab.GetThumbnailData()...),
			})
		}
	}
	return strings.Join(textParts, "\n"), nil, attachments
}

func decodeRedoStack(raw string) []contracts.RollbackRedoEntry {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" || trimmed == "null" {
		return nil
	}
	var stack []contracts.RollbackRedoEntry
	if err := json.Unmarshal([]byte(trimmed), &stack); err != nil {
		return nil
	}
	return stack
}

func encodeRedoStack(stack []contracts.RollbackRedoEntry) string {
	if len(stack) == 0 {
		return "[]"
	}
	raw, err := json.Marshal(stack)
	if err != nil {
		return "[]"
	}
	return string(raw)
}

type sessionRecordPurgeProfile struct {
	EffectiveCWD  string `json:"effective_cwd,omitempty"`
	WorkspaceRoot string `json:"workspace_root,omitempty"`
	AccountID     string `json:"account_id,omitempty"`
}

func buildSessionRecordPurgeProfileJSON(rec *contracts.SessionRecord) string {
	if rec == nil {
		return ""
	}
	prof := sessionRecordPurgeProfile{
		EffectiveCWD:  strings.TrimSpace(rec.EffectiveCWD),
		WorkspaceRoot: strings.TrimSpace(rec.WorkspaceRoot),
		AccountID:     strings.TrimSpace(rec.AccountID),
	}
	if prof.EffectiveCWD == "" && prof.WorkspaceRoot == "" && prof.AccountID == "" {
		return ""
	}
	raw, err := json.Marshal(prof)
	if err != nil {
		return ""
	}
	return string(raw)
}

func defaultPurgeTargetsFromAnchors(sessionID string, kind corev1.HarnessKind, providerID string, anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	resolvedPID := contracts.ResolveEffectiveProviderID(providerID, kind)
	for _, a := range anchors {
		extID := strings.TrimSpace(a.PreTurnExternalID)
		extPath := strings.TrimSpace(a.PreTurnExternalPath)
		if extID == "" && extPath == "" {
			continue
		}
		out = append(out, contracts.HarnessStoragePurgeTarget{
			OriginSessionID:     sessionID,
			HarnessKind:         kind,
			ProviderID:          resolvedPID,
			ExternalSessionID:   extID,
			ExternalSessionPath: extPath,
		})
	}
	return out
}

func buildPendingPurges(
	sessionID string,
	kind corev1.HarnessKind,
	targets []contracts.HarnessStoragePurgeTarget,
	nowUnixMs int64,
) []contracts.PendingExternalPurge {
	if len(targets) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(targets))
	out := make([]contracts.PendingExternalPurge, 0, len(targets))
	for _, t := range targets {
		extID := strings.TrimSpace(t.ExternalSessionID)
		extPath := strings.TrimSpace(t.ExternalSessionPath)
		if extID == "" && extPath == "" {
			continue
		}
		dedupKey := fmt.Sprintf("%d|%s|%s|%s", int32(t.HarnessKind), strings.TrimSpace(t.ProviderID), extID, extPath)
		if _, dup := seen[dedupKey]; dup {
			continue
		}
		seen[dedupKey] = struct{}{}

		origin := strings.TrimSpace(t.OriginSessionID)
		if origin == "" {
			origin = sessionID
		}
		targetKind := t.HarnessKind
		if targetKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
			targetKind = kind
		}
		targetProviderID := contracts.ResolveEffectiveProviderID(t.ProviderID, targetKind)
		out = append(out, contracts.PendingExternalPurge{
			PurgeID:             "purge_" + uuid.NewString(),
			OriginSessionID:     origin,
			HarnessKind:         targetKind,
			ProviderID:          targetProviderID,
			ExternalSessionID:   extID,
			ExternalSessionPath: extPath,
			LaunchProfileJSON:   t.LaunchProfileJSON,
			AttemptCount:        0,
			NextRetryUnixMs:     nowUnixMs,
			CreatedUnixMs:       nowUnixMs,
		})
	}
	return out
}

// checkpointDiffMemoKey 基于 DiffToCurrent(IncludePatch=false) 真实依赖的挂载等价元组构造确定性缓存键，
// 剔除每轮唯一的 pinned_ref / captured_at_ms / settled_at_ms 等非差异字段，并用长度前缀防止分隔符注入（BUG 0199）。
func checkpointDiffMemoKey(wsSnap *contracts.WorkspaceTurnSnapshot, includeFileList bool) string {
	if wsSnap == nil || len(wsSnap.Mounts) == 0 {
		return ""
	}
	var b strings.Builder
	if includeFileList {
		b.WriteString("1:")
	} else {
		b.WriteString("0:")
	}
	b.WriteString(strconv.Itoa(len(wsSnap.Mounts)))
	writeField := func(s string) {
		b.WriteByte('|')
		b.WriteString(strconv.Itoa(len(s)))
		b.WriteByte(':')
		b.WriteString(s)
	}
	for _, ms := range wsSnap.Mounts {
		writeField(ms.MountKey)
		writeField(ms.MountAlias)
		writeField(string(ms.Kind))
		writeField(ms.GitDir)
		writeField(ms.GitCommonDir)
		writeField(ms.TargetPath)
		writeField(ms.WorktreeTreeSHA)
	}
	return b.String()
}

// cloneCheckpointFileChanges 逐项深拷贝 Protobuf 文件变更切片，避免 diffMemo 跨轮共享指针。
func cloneCheckpointFileChanges(src []*corev1.CheckpointFileChange) []*corev1.CheckpointFileChange {
	if len(src) == 0 {
		return nil
	}
	out := make([]*corev1.CheckpointFileChange, len(src))
	for i, f := range src {
		if f == nil {
			continue
		}
		if cloned, ok := proto.Clone(f).(*corev1.CheckpointFileChange); ok {
			out[i] = cloned
		}
	}
	return out
}
