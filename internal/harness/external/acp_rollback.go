package external

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出 ACP 会话回退策略挂载、空闲异步预分叉与共享连接换绑（design/0040 & BUG 0197）
// ==============================

const (
	defaultHeavyPreForkMaxDBBytes      int64 = 50 << 20                // 单主库 > 50 MiB 自动熔断停打每轮全库预分叉
	defaultHeavyPreForkMaxTotalBytes   int64 = 256 << 20               // 单会话真实已存快照总量 + 本轮预估 > 256 MiB 自动熔断
	defaultHeavyPreForkSlowThreshold         = 1500 * time.Millisecond // 单次 fork 超过 1.5s 计入慢操作连击
	defaultHeavyPreForkSlowStreakLimit       = 2                       // 连续 2 次慢 fork 触发软熔断
	defaultHeavyPreForkIdleJoinWait          = 400 * time.Millisecond  // 连发撞上在途异步预分叉时的最大短尾等待
	defaultHeavyPreForkAsyncTimeout          = 15 * time.Second        // 空闲期后台异步预分叉独立超时上限
)

var (
	_ contracts.RollbackCapableSession          = (*acpSession)(nil)
	_ contracts.RollbackStrategy                = (*acpRollbackStrategy)(nil)
	_ contracts.IdlePreForkStrategy             = (*acpRollbackStrategy)(nil)
	_ contracts.OrphanPurgeNotifier             = (*acpRollbackStrategy)(nil)
	_ contracts.HeavyPreForkBudgetAwareStrategy = (*acpRollbackStrategy)(nil)
)

type acpInFlightFork struct {
	sourceID string
	turnID   string
	gen      uint64
	done     chan struct{}
	snapID   string
	err      error
	duration time.Duration
	claimed  bool
	disposed bool // 已在 runForkAsync 中决定入队销毁，claimCompletedFlight 严禁再领用（防 Use-After-Dispose）
}

// acpPreForkState 维护绑定到单个 [acpSession] 的空闲期异步预分叉、超时防孤儿与体积/耗时软熔断状态。
// 独立持有 mu，严禁在持有 mu 期间调用 s.mu 或任何 ACP RPC，杜绝锁序反转。
type acpPreForkState struct {
	mu                 sync.Mutex
	closed             bool
	generation         uint64
	stagedSourceID     string
	stagedTurnID       string
	stagedSnapID       string
	inFlight           *acpInFlightFork
	slowStreak         int
	circuitTripped     bool
	maxConvCheckpoints int
	activePreForkIDs   []string
	maxDBBytes         int64
	maxTotalBytes      int64
	slowThreshold      time.Duration
	idleJoinWait       time.Duration
	orphanHandler      func([]contracts.HarnessStoragePurgeTarget)
}

func (st *acpPreForkState) limitsLocked() (maxDB, maxTotal int64, slowThresh, joinWait time.Duration) {
	maxDB = st.maxDBBytes
	if maxDB <= 0 {
		maxDB = defaultHeavyPreForkMaxDBBytes
	}
	maxTotal = st.maxTotalBytes
	if maxTotal <= 0 {
		maxTotal = defaultHeavyPreForkMaxTotalBytes
	}
	slowThresh = st.slowThreshold
	if slowThresh <= 0 {
		slowThresh = defaultHeavyPreForkSlowThreshold
	}
	joinWait = st.idleJoinWait
	if joinWait <= 0 {
		joinWait = defaultHeavyPreForkIdleJoinWait
	}
	return maxDB, maxTotal, slowThresh, joinWait
}

// RollbackStrategy 返回绑定到当前 ACP 会话的稳定唯一回退策略实例（避免重复 SetStrategy 误销毁预热快照）。
func (s *acpSession) RollbackStrategy() contracts.RollbackStrategy {
	if s == nil {
		return nil
	}
	s.rollbackStratOnce.Do(func() {
		s.rollbackStrat = &acpRollbackStrategy{sess: s}
	})
	return s.rollbackStrat
}

func (s *acpSession) invalidateStagedPreForkForTurnStart() {
	if s == nil {
		return
	}
	strat, _ := s.RollbackStrategy().(*acpRollbackStrategy)
	if strat != nil {
		strat.invalidateAndDisposeStaged()
	}
}

func (s *acpSession) discardStagedPreForkOnClose() {
	if s == nil {
		return
	}
	strat, _ := s.RollbackStrategy().(*acpRollbackStrategy)
	s.prefork.mu.Lock()
	s.prefork.closed = true
	s.prefork.generation++
	staleID := s.prefork.stagedSnapID
	s.prefork.stagedSnapID = ""
	s.prefork.stagedSourceID = ""
	s.prefork.stagedTurnID = ""
	handler := s.prefork.orphanHandler
	s.prefork.mu.Unlock()

	if staleID != "" && handler != nil && strat != nil {
		handler(strat.buildSinglePurgeTarget(staleID))
	}
}

// PurgeExternalSession 实现 [contracts.HarnessStoragePurger]，尝试通过当前连接池中同类型存活且支持
// `session/delete` 的热连接异步清理已废弃的 ACP 外部会话快照；无可用热连接时静默幂等返回 nil。
func (d *ACPDriver) PurgeExternalSession(ctx context.Context, target contracts.HarnessStoragePurgeTarget) error {
	sid := strings.TrimSpace(target.ExternalSessionID)
	if d == nil || sid == "" {
		return nil
	}
	return d.muxPool().TryDeleteExternalSession(ctx, acp.SessionId(sid))
}

// TryDeleteExternalSession 在连接池内查找任意存活且支持 `session/delete` 的热连接发送异步删除请求；
// 严禁在持有池锁或连接锁期间发起 RPC（防 incidents/0006）。
func (p *acpMuxPool) TryDeleteExternalSession(ctx context.Context, sid acp.SessionId) error {
	return purgeACPSessionFromPool(ctx, p, string(sid))
}

// rebindLogicalSession 在共享多路复用连接上原子将逻辑会话的外部路由从 oldID 切换至 newID，
// 同时级联清理 oldID 名下的历史外部子代理路由，严格遵守连接锁序。
func (c *acpMuxConnection) rebindLogicalSession(oldID, newID acp.SessionId, sess *acpSession) error {
	if c == nil || sess == nil || newID == "" {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.exited || c.closed {
		return errACPMuxConnClosed
	}
	if existing := c.sessions[newID]; existing != nil && existing != sess {
		return fmt.Errorf("%w: %q", errACPDuplicateSessionID, newID)
	}
	if oldID != "" && c.sessions[oldID] == sess {
		delete(c.sessions, oldID)
	}
	for childID, binding := range c.childSessions {
		if binding == nil || binding.Parent == sess {
			delete(c.childSessions, childID)
		}
	}
	c.sessions[newID] = sess
	return nil
}

// ==============================
// 私有 ACP 零损预分叉回退策略实现
// ==============================

type acpRollbackStrategy struct {
	sess *acpSession
}

// Capabilities 实现 [contracts.RollbackStrategy]，仅当代理同时支持 fork 与 resume/load 时开放零损对话回退。
func (a *acpRollbackStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	if a == nil || a.sess == nil {
		return contracts.RollbackStrategyCapabilities{}
	}
	supported := a.sess.supportsFork && (a.sess.supportsResume || a.sess.supportsLoad)
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   supported,
		RequiresPreTurnCapture: true,
	}
}

// SetOrphanPurgeHandler 注册异步清理孤儿预分叉快照的回调函数。
func (a *acpRollbackStrategy) SetOrphanPurgeHandler(fn func(targets []contracts.HarnessStoragePurgeTarget)) {
	if a == nil || a.sess == nil {
		return
	}
	a.sess.prefork.mu.Lock()
	a.sess.prefork.orphanHandler = fn
	a.sess.prefork.mu.Unlock()
}

// SetMaxPreForkCheckpoints 更新当前会话允许保留的最大预分叉快照窗口上限。
func (a *acpRollbackStrategy) SetMaxPreForkCheckpoints(limit int) {
	if a == nil || a.sess == nil {
		return
	}
	a.sess.prefork.mu.Lock()
	a.sess.prefork.maxConvCheckpoints = limit
	a.sess.prefork.mu.Unlock()
}

// SetActivePreForkIDs 同步当前仍在回退滑动窗口内的受保护预分叉外部会话标识集合。
func (a *acpRollbackStrategy) SetActivePreForkIDs(ids []string) {
	if a == nil || a.sess == nil {
		return
	}
	copied := append([]string(nil), ids...)
	a.sess.prefork.mu.Lock()
	a.sess.prefork.activePreForkIDs = copied
	a.sess.prefork.mu.Unlock()
}

// OnTurnSettled 在上一轮结算后的空闲期异步预分叉下一轮所需快照（BUG 0197），
// 绝不阻塞调用方；若已有任意在途后台 fork（无论代次）或命中体积/耗时软熔断则直接跳过，杜绝并发风暴。
func (a *acpRollbackStrategy) OnTurnSettled(_ context.Context, settledTurnID string) {
	if a == nil || a.sess == nil || !a.Capabilities().SupportsConversation {
		return
	}
	curID, conn, err := a.sess.snapshotActiveConn()
	if err != nil || strings.TrimSpace(curID) == "" || conn == nil {
		return
	}
	if a.shouldSkipPreFork(curID) {
		return
	}

	settledTurnID = strings.TrimSpace(settledTurnID)
	var (
		staleID string
		handler func([]contracts.HarnessStoragePurgeTarget)
		flight  *acpInFlightFork
	)
	st := &a.sess.prefork
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return
	}
	// 严禁在已有未结束的后台 fork 时叠加派生第二个并发整库拷贝（P1-3 防风暴）。
	if st.inFlight != nil {
		st.mu.Unlock()
		return
	}
	if st.stagedSnapID != "" && st.stagedSourceID == curID && (settledTurnID == "" || st.stagedTurnID == settledTurnID) {
		st.mu.Unlock()
		return
	}
	if st.stagedSnapID != "" {
		staleID = st.stagedSnapID
		st.stagedSnapID = ""
		st.stagedSourceID = ""
		st.stagedTurnID = ""
	}
	handler = st.orphanHandler
	flight = &acpInFlightFork{
		sourceID: curID,
		turnID:   settledTurnID,
		gen:      st.generation,
		done:     make(chan struct{}),
	}
	st.inFlight = flight
	st.mu.Unlock()

	if staleID != "" && handler != nil {
		handler(a.buildSinglePurgeTarget(staleID))
	}

	go a.runForkAsync(conn, curID, flight, defaultHeavyPreForkAsyncTimeout)
}

// DiscardStagedSnapshot 递增代次并回收尚未被下一轮消费的空闲期预热快照。
func (a *acpRollbackStrategy) DiscardStagedSnapshot() []contracts.HarnessStoragePurgeTarget {
	if a == nil || a.sess == nil {
		return nil
	}
	st := &a.sess.prefork
	st.mu.Lock()
	st.generation++
	staleID := st.stagedSnapID
	st.stagedSnapID = ""
	st.stagedSourceID = ""
	st.stagedTurnID = ""
	st.mu.Unlock()
	if staleID == "" {
		return nil
	}
	return a.buildSinglePurgeTarget(staleID)
}

// BeforeTurn 实现 [contracts.RollbackStrategy]，消费空闲期预分叉快照或在需要时捕获回合前外部锚点。
func (a *acpRollbackStrategy) BeforeTurn(ctx context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	if a == nil || a.sess == nil || turnIndex == 0 {
		return nil, nil
	}
	if !a.Capabilities().SupportsConversation {
		return nil, nil
	}
	curID, conn, err := a.sess.snapshotActiveConn()
	if err != nil {
		return nil, err
	}

	st := &a.sess.prefork
	var (
		staleID        string
		handler        func([]contracts.HarnessStoragePurgeTarget)
		flight         *acpInFlightFork
		hasOtherFlight bool
		joinDur        time.Duration
	)

	// 1. O(1) 零延迟快路径：直接领用上一轮空闲期已预热好的快照 ID（0 ms）。
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return nil, nil
	}
	_, _, _, joinDur = st.limitsLocked()
	handler = st.orphanHandler
	if st.stagedSnapID != "" {
		if st.stagedSourceID == curID {
			snapID := st.stagedSnapID
			st.stagedSnapID = ""
			st.stagedSourceID = ""
			st.stagedTurnID = ""
			st.generation++
			st.mu.Unlock()
			return &contracts.TurnRollbackAnchor{
				TurnID:            turnID,
				PreTurnExternalID: snapID,
			}, nil
		}
		staleID = st.stagedSnapID
		st.stagedSnapID = ""
		st.stagedSourceID = ""
		st.stagedTurnID = ""
	}
	if st.inFlight != nil {
		if st.inFlight.sourceID == curID && st.inFlight.gen == st.generation {
			flight = st.inFlight
		} else {
			hasOtherFlight = true
		}
	}
	st.mu.Unlock()

	if staleID != "" && handler != nil {
		handler(a.buildSinglePurgeTarget(staleID))
	}

	// 2. 连发单飞合流路径：若空闲期异步预分叉仍在途，短尾等待（默认 400ms）后领用，绝不双倍克隆。
	if flight != nil {
		timer := time.NewTimer(joinDur)
		defer timer.Stop()
		select {
		case <-flight.done:
			if snapID, ok := a.claimCompletedFlight(flight); ok {
				return &contracts.TurnRollbackAnchor{
					TurnID:            turnID,
					PreTurnExternalID: snapID,
				}, nil
			}
			a.invalidateAndDisposeStaged()
			return nil, flight.err
		case <-ctx.Done():
			a.invalidateAndDisposeStaged()
			return nil, ctx.Err()
		case <-timer.C:
			// 短尾超时不阻塞用户发送；递增代次并同步清掉任何竞态落入 stagedSnapID 的陈旧快照（防 P0-2）。
			a.invalidateAndDisposeStaged()
			return nil, nil
		}
	}

	// 若前序旧代后台 fork 尚未结束（P1-3），绝不叠加派生并发大库克隆，直接跳过本轮预快照（Git 文件轨照常生效）。
	if hasOtherFlight {
		a.invalidateAndDisposeStaged()
		return nil, nil
	}

	// 3. 冷态/唤醒首轮兜底路径：先查体积/预算/慢连击软熔断；未熔断时以防孤儿异步协程执行同步等待。
	if a.shouldSkipPreFork(curID) {
		a.invalidateAndDisposeStaged()
		return nil, nil
	}

	st.mu.Lock()
	if st.closed || st.inFlight != nil {
		st.mu.Unlock()
		a.invalidateAndDisposeStaged()
		return nil, nil
	}
	st.generation++
	gen := st.generation
	syncFlight := &acpInFlightFork{
		sourceID: curID,
		gen:      gen,
		done:     make(chan struct{}),
	}
	st.inFlight = syncFlight
	st.mu.Unlock()

	go a.runForkAsync(conn, curID, syncFlight, defaultHeavyPreForkAsyncTimeout)

	select {
	case <-syncFlight.done:
		if snapID, ok := a.claimCompletedFlight(syncFlight); ok {
			return &contracts.TurnRollbackAnchor{
				TurnID:            turnID,
				PreTurnExternalID: snapID,
			}, nil
		}
		a.invalidateAndDisposeStaged()
		if syncFlight.err != nil {
			return nil, syncFlight.err
		}
		return nil, fmt.Errorf("acp pre-turn session/fork returned empty sessionId")
	case <-ctx.Done():
		// 即使调用方 3s 超时放弃，递增代次并清理任意竞态 stagedSnapID；迟到返回由 runForkAsync 直接回收！
		a.invalidateAndDisposeStaged()
		return nil, ctx.Err()
	}
}

// claimCompletedFlight 严格校验关闭态、已销毁态与代次一致性（防 P0-1 Use-After-Dispose），
// 绝不领用任何已被 runForkAsync 投递销毁或已被并发操作作废的快照 ID。
func (a *acpRollbackStrategy) claimCompletedFlight(flight *acpInFlightFork) (string, bool) {
	if a == nil || a.sess == nil || flight == nil {
		return "", false
	}
	st := &a.sess.prefork
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed || flight.disposed || flight.claimed || st.generation != flight.gen {
		return "", false
	}
	if flight.err != nil || strings.TrimSpace(flight.snapID) == "" {
		return "", false
	}
	// 若 runForkAsync 已将其暂存到 stagedSnapID，一并取走清空，防止后续重复清理或跨轮误用。
	if st.stagedSnapID == flight.snapID {
		st.stagedSnapID = ""
		st.stagedSourceID = ""
		st.stagedTurnID = ""
	}
	flight.claimed = true
	st.generation++
	return flight.snapID, true
}

// invalidateAndDisposeStaged 原子递增代次并同步弹出/回收任何残留的 stagedSnapID（防 P0-2 跨轮快照投毒）。
func (a *acpRollbackStrategy) invalidateAndDisposeStaged() {
	if a == nil || a.sess == nil {
		return
	}
	st := &a.sess.prefork
	st.mu.Lock()
	st.generation++
	staleID := st.stagedSnapID
	st.stagedSnapID = ""
	st.stagedSourceID = ""
	st.stagedTurnID = ""
	handler := st.orphanHandler
	st.mu.Unlock()

	if staleID != "" && handler != nil {
		handler(a.buildSinglePurgeTarget(staleID))
	}
}

func (a *acpRollbackStrategy) runForkAsync(
	conn *acp.ClientSideConnection,
	curID string,
	flight *acpInFlightFork,
	timeout time.Duration,
) {
	startedAt := time.Now()
	forkCtx, cancel := context.WithTimeout(context.Background(), timeout)
	forkResp, err := conn.UnstableForkSession(forkCtx, acp.UnstableForkSessionRequest{
		SessionId:             acp.SessionId(curID),
		Cwd:                   a.sess.effectiveCWD,
		McpServers:            a.sess.mcpServers,
		AdditionalDirectories: a.sess.addDirs,
		SystemPrompt:          a.sess.sysPrompt,
		Meta:                  buildACPSessionMeta(a.sess.sysPromptMeta, a.sess.providerID, a.sess.autoApprovePermissions),
	})
	cancel()
	elapsed := time.Since(startedAt)

	snapID := ""
	if err == nil {
		snapID = strings.TrimSpace(string(forkResp.SessionId))
		if snapID == "" {
			err = fmt.Errorf("acp pre-turn session/fork returned empty sessionId")
		}
	} else {
		err = fmt.Errorf("acp pre-turn session/fork failed: %w", err)
	}

	// 立即关闭克隆出的检查点会话句柄以释放远端活跃内存，仅保留持久化冷快照（如 .db）。
	if snapID != "" && a.sess.supportsClose {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
			SessionId: acp.SessionId(snapID),
		})
		closeCancel()
	}

	var (
		disposeID string
		handler   func([]contracts.HarnessStoragePurgeTarget)
	)
	st := &a.sess.prefork
	st.mu.Lock()
	_, _, slowThresh, _ := st.limitsLocked()
	if err == nil {
		if elapsed >= slowThresh {
			st.slowStreak++
		} else {
			st.slowStreak = 0
		}
	}
	flight.snapID = snapID
	flight.err = err
	flight.duration = elapsed
	if st.inFlight == flight {
		st.inFlight = nil
	}
	handler = st.orphanHandler
	if snapID != "" {
		// 仅当仍在同一代次、会话未关闭且未被领用时才暂存；否则置 disposed=true 防止竞态领用并立刻入队销毁！
		if !st.closed && !flight.claimed && st.generation == flight.gen {
			if st.stagedSnapID != "" && st.stagedSnapID != snapID {
				disposeID = st.stagedSnapID
			}
			st.stagedSourceID = curID
			st.stagedTurnID = flight.turnID
			st.stagedSnapID = snapID
		} else if !flight.claimed {
			flight.disposed = true
			disposeID = snapID
		}
	}
	close(flight.done)
	st.mu.Unlock()

	if disposeID != "" && handler != nil {
		handler(a.buildSinglePurgeTarget(disposeID))
	}
}

func (a *acpRollbackStrategy) shouldSkipPreFork(curID string) bool {
	if a == nil || a.sess == nil {
		return false
	}
	st := &a.sess.prefork
	st.mu.Lock()
	maxDB, maxTotal, _, _ := st.limitsLocked()
	slowStreak := st.slowStreak
	wasTripped := st.circuitTripped
	activeIDs := append([]string(nil), st.activePreForkIDs...)
	st.mu.Unlock()

	var (
		dbSize            int64
		existingSnapBytes int64
	)
	if geminiDir := a.extractPurgeGeminiDir(); geminiDir != "" {
		if p := antigravitySnapshotPath(geminiDir, curID); p != "" {
			if info, err := os.Stat(p); err == nil {
				dbSize = info.Size()
				// 若用户通过 /compact 将主库压缩回半阈值以下，自动清零慢连击并恢复预分叉。
				if dbSize <= maxDB/2 && slowStreak > 0 {
					st.mu.Lock()
					st.slowStreak = 0
					st.mu.Unlock()
					slowStreak = 0
				}
			}
		}
		// 精确统计本会话当前实际已存的活跃预分叉 .db 总字节，彻底消除 maxConv 乘数配置悖论（P2-2）。
		for _, snapID := range activeIDs {
			if sp := antigravitySnapshotPath(geminiDir, snapID); sp != "" {
				if sInfo, sErr := os.Stat(sp); sErr == nil {
					existingSnapBytes += sInfo.Size()
				}
			}
		}
	}

	reason := ""
	switch {
	case dbSize > maxDB:
		reason = fmt.Sprintf("db_size=%d exceeds limit=%d", dbSize, maxDB)
	case dbSize > 0 && existingSnapBytes > 0 && existingSnapBytes+dbSize > maxTotal:
		reason = fmt.Sprintf("active_snapshots_bytes=%d plus next=%d exceeds budget=%d", existingSnapBytes, dbSize, maxTotal)
	case slowStreak >= defaultHeavyPreForkSlowStreakLimit:
		reason = fmt.Sprintf("consecutive_slow_forks=%d", slowStreak)
	}

	if reason != "" {
		if !wasTripped {
			st.mu.Lock()
			st.circuitTripped = true
			st.mu.Unlock()
			slog.Info("heavy pre-turn conversation fork paused by storage/latency guard; git file checkpoints remain active",
				"session_id", a.sess.sessionID,
				"provider_id", a.sess.providerID,
				"reason", reason,
			)
		}
		return true
	}

	if wasTripped {
		st.mu.Lock()
		st.circuitTripped = false
		st.mu.Unlock()
	}
	return false
}

func (a *acpRollbackStrategy) extractPurgeGeminiDir() string {
	if a == nil || a.sess == nil {
		return ""
	}
	raw := strings.TrimSpace(a.sess.purgeProfileJSON)
	if raw == "" || raw == "{}" {
		return ""
	}
	var prof antigravityPurgeProfile
	if err := json.Unmarshal([]byte(raw), &prof); err != nil {
		return ""
	}
	if dir := strings.TrimSpace(prof.GeminiDir); dir != "" {
		return dir
	}
	if strings.EqualFold(strings.TrimSpace(prof.IsolationMode), contracts.HarnessIsolationModePassthrough) {
		if homeDir, err := os.UserHomeDir(); err == nil && strings.TrimSpace(homeDir) != "" {
			return filepath.Join(homeDir, ".gemini")
		}
	}
	return ""
}

func (a *acpRollbackStrategy) buildSinglePurgeTarget(extID string) []contracts.HarnessStoragePurgeTarget {
	if a == nil || a.sess == nil || strings.TrimSpace(extID) == "" {
		return nil
	}
	return []contracts.HarnessStoragePurgeTarget{{
		OriginSessionID:   a.sess.sessionID,
		HarnessKind:       a.sess.kind,
		ProviderID:        contracts.ResolveEffectiveProviderID(a.sess.providerID, a.sess.kind),
		ExternalSessionID: strings.TrimSpace(extID),
		LaunchProfileJSON: a.sess.purgeProfileJSON,
	}}
}

// Rollback 实现 [contracts.RollbackStrategy]，通过新建或从冷快照派生可写工作副本完成 ACP 原位对话回退。
func (a *acpRollbackStrategy) Rollback(
	ctx context.Context,
	isFirstTurn bool,
	anchor contracts.TurnRollbackAnchor,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if a == nil || a.sess == nil {
		return nil, fmt.Errorf("%w: acp session is nil", contracts.ErrPreconditionFailed)
	}
	if !a.Capabilities().SupportsConversation {
		return nil, fmt.Errorf("%w: acp agent does not support session/fork + resume/load", contracts.ErrUnsupported)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// 回退切换外部会话前，先废弃当前未消费的空闲期预热快照并归入回收结果。
	discardedStaged := a.discardStagedAnchors()

	curID, conn, err := a.sess.snapshotActiveConn()
	if err != nil {
		return nil, err
	}
	prevConfigOpts := a.sess.ConfigOptions()

	// 先将当前活跃分支优雅休眠，保留其持久化状态供 /redo 秒切回。
	if a.sess.supportsClose && curID != "" {
		closeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
			SessionId: acp.SessionId(curID),
		})
		cancel()
	}

	var (
		workID           acp.SessionId
		newConfigOptions []acp.SessionConfigOption
		newModeState     *acp.SessionModeState
	)

	if isFirstTurn {
		newResp, err := conn.NewSession(ctx, acp.NewSessionRequest{
			Cwd:                   a.sess.effectiveCWD,
			McpServers:            a.sess.mcpServers,
			AdditionalDirectories: a.sess.addDirs,
			SystemPrompt:          a.sess.sysPrompt,
			Meta:                  buildACPSessionMeta(a.sess.sysPromptMeta, a.sess.providerID, a.sess.autoApprovePermissions),
		})
		if err != nil {
			return nil, fmt.Errorf("acp rollback session/new failed: %w", err)
		}
		workID = newResp.SessionId
		newConfigOptions = newResp.ConfigOptions
		newModeState = newResp.Modes
	} else {
		snapID := acp.SessionId(strings.TrimSpace(anchor.PreTurnExternalID))
		if snapID == "" {
			return nil, fmt.Errorf("%w: missing pre-turn ACP snapshot ID for turn %q", contracts.ErrPreconditionFailed, anchor.TurnID)
		}
		resOpts, resModes, err := a.sess.resumeOrLoadExternalSession(ctx, conn, snapID)
		if err != nil {
			return nil, fmt.Errorf("acp rollback resume snapshot %q failed: %w", snapID, err)
		}

		// 从冷快照派生独立可写工作副本，随后重新休眠原冷快照以保持快照幂等可复用。
		forkResp, forkErr := conn.UnstableForkSession(ctx, acp.UnstableForkSessionRequest{
			SessionId:             snapID,
			Cwd:                   a.sess.effectiveCWD,
			McpServers:            a.sess.mcpServers,
			AdditionalDirectories: a.sess.addDirs,
			SystemPrompt:          a.sess.sysPrompt,
			Meta:                  buildACPSessionMeta(a.sess.sysPromptMeta, a.sess.providerID, a.sess.autoApprovePermissions),
		})
		if forkErr == nil && strings.TrimSpace(string(forkResp.SessionId)) != "" {
			workID = forkResp.SessionId
			newConfigOptions = forkResp.ConfigOptions
			newModeState = forkResp.Modes
			if a.sess.supportsClose {
				closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
					SessionId: snapID,
				})
				cancel()
			}
		} else {
			// 若代理不支持对刚恢复快照二次 fork，则直接使用已唤醒快照作为工作副本。
			workID = snapID
			newConfigOptions = resOpts
			newModeState = resModes
		}
	}

	if err := a.sess.rebindExternalSession(acp.SessionId(curID), workID, newConfigOptions, newModeState); err != nil {
		return nil, err
	}
	if isFirstTurn {
		// 首轮 /undo 重建全新空会话时，若为无原生 SystemPrompt 的 Tier C 会话，必须从母本恢复 pendingSystemPrompt，
		// 杜绝首轮回退后永久丢失系统提示词（design/0095）。
		a.sess.mu.Lock()
		if a.sess.sysPrompt == nil && len(a.sess.sysPromptMeta) == 0 && a.sess.fallbackSystemPrompt != "" {
			a.sess.pendingSystemPrompt = a.sess.fallbackSystemPrompt
		}
		a.sess.needsPostCompactSkillReminder = false
		a.sess.mu.Unlock()
	}
	a.sess.replayConfigOptionsBestEffort(ctx, prevConfigOpts)

	workStr := strings.TrimSpace(string(workID))
	redoWorkingCopy := workStr
	if !isFirstTurn && workStr == strings.TrimSpace(anchor.PreTurnExternalID) {
		// 若直接复用了原冷快照作为工作副本，绝不在 Redo 时误删原快照。
		redoWorkingCopy = ""
	}
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: workStr,
		RedoToken: contracts.RollbackRedoToken{
			PreviousExternalSessionID: curID,
			WorkingCopyExternalID:     redoWorkingCopy,
		},
		DiscardedAnchors: discardedStaged,
	}, nil
}

// Redo 实现 [contracts.RollbackStrategy]，恢复回退前休眠的外部会话分支并重新绑定当前逻辑会话。
func (a *acpRollbackStrategy) Redo(
	ctx context.Context,
	token contracts.RollbackRedoToken,
	_ []*contracts.StoredMessage,
) (*contracts.RollbackApplyResult, error) {
	if a == nil || a.sess == nil {
		return nil, fmt.Errorf("%w: acp session is nil", contracts.ErrPreconditionFailed)
	}
	prevID := acp.SessionId(strings.TrimSpace(token.PreviousExternalSessionID))
	if prevID == "" {
		return nil, fmt.Errorf("%w: missing previous ACP session ID for redo", contracts.ErrPreconditionFailed)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	discardedStaged := a.discardStagedAnchors()

	curID, conn, err := a.sess.snapshotActiveConn()
	if err != nil {
		return nil, err
	}
	prevConfigOpts := a.sess.ConfigOptions()

	if a.sess.supportsClose && curID != "" && curID != string(prevID) {
		closeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, _ = conn.CloseSession(closeCtx, acp.CloseSessionRequest{
			SessionId: acp.SessionId(curID),
		})
		cancel()
	}

	resOpts, resModes, err := a.sess.resumeOrLoadExternalSession(ctx, conn, prevID)
	if err != nil {
		return nil, fmt.Errorf("acp redo resume session %q failed: %w", prevID, err)
	}
	if err := a.sess.rebindExternalSession(acp.SessionId(curID), prevID, resOpts, resModes); err != nil {
		return nil, err
	}
	a.sess.replayConfigOptionsBestEffort(ctx, prevConfigOpts)

	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: string(prevID),
		DiscardedAnchors:         discardedStaged,
	}, nil
}

func (a *acpRollbackStrategy) discardStagedAnchors() []contracts.TurnRollbackAnchor {
	targets := a.DiscardStagedSnapshot()
	if len(targets) == 0 {
		return nil
	}
	out := make([]contracts.TurnRollbackAnchor, 0, len(targets))
	for _, t := range targets {
		if id := strings.TrimSpace(t.ExternalSessionID); id != "" {
			out = append(out, contracts.TurnRollbackAnchor{
				SessionID:         a.sess.sessionID,
				PreTurnExternalID: id,
			})
		}
	}
	return out
}

// BuildPurgeTargets 实现 [contracts.RollbackStrategy]，将待回收的回退锚点映射为外部快照异步清理目标列表。
func (a *acpRollbackStrategy) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	if a == nil || a.sess == nil || len(anchors) == 0 {
		return nil
	}
	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	for _, anchor := range anchors {
		extID := strings.TrimSpace(anchor.PreTurnExternalID)
		if extID == "" {
			continue
		}
		out = append(out, contracts.HarnessStoragePurgeTarget{
			OriginSessionID:   anchor.SessionID,
			HarnessKind:       a.sess.kind,
			ProviderID:        contracts.ResolveEffectiveProviderID(a.sess.providerID, a.sess.kind),
			ExternalSessionID: extID,
			LaunchProfileJSON: a.sess.purgeProfileJSON,
		})
	}
	return out
}

func (s *acpSession) snapshotActiveConn() (string, *acp.ClientSideConnection, error) {
	if s.sharedConn != nil && s.sharedConn.isDead() {
		return "", nil, fmt.Errorf("%w: ACP shared connection is closed", contracts.ErrPreconditionFailed)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.closed || s.exited || s.conn == nil {
		return "", nil, fmt.Errorf("%w: ACP session is closed", contracts.ErrPreconditionFailed)
	}
	if s.activeTurn != nil {
		return "", nil, fmt.Errorf("%w: cannot roll back while ACP turn is running", contracts.ErrPreconditionFailed)
	}
	return s.externalSessionID, s.conn, nil
}

func (s *acpSession) resumeOrLoadExternalSession(
	ctx context.Context,
	conn *acp.ClientSideConnection,
	sid acp.SessionId,
) ([]acp.SessionConfigOption, *acp.SessionModeState, error) {
	if s.supportsResume {
		sessionMeta := buildACPSessionMeta(s.sysPromptMeta, s.providerID, s.autoApprovePermissions)
		resp, err := conn.ResumeSession(ctx, acp.ResumeSessionRequest{
			SessionId:             sid,
			Cwd:                   s.effectiveCWD,
			McpServers:            s.mcpServers,
			AdditionalDirectories: s.addDirs,
			SystemPrompt:          s.sysPrompt,
			Meta:                  sessionMeta,
		})
		if err == nil {
			return resp.ConfigOptions, resp.Modes, nil
		}
		if !s.supportsLoad {
			return nil, nil, err
		}
	}
	if s.supportsLoad {
		resp, err := conn.LoadSession(ctx, acp.LoadSessionRequest{
			SessionId:             sid,
			Cwd:                   s.effectiveCWD,
			McpServers:            s.mcpServers,
			AdditionalDirectories: s.addDirs,
			SystemPrompt:          s.sysPrompt,
			Meta:                  buildACPSessionMeta(s.sysPromptMeta, s.providerID, s.autoApprovePermissions),
		})
		if err != nil {
			return nil, nil, err
		}
		return resp.ConfigOptions, resp.Modes, nil
	}
	return nil, nil, fmt.Errorf("%w: ACP agent supports neither session/resume nor session/load", contracts.ErrUnsupported)
}

func (s *acpSession) rebindExternalSession(
	oldID, newID acp.SessionId,
	configOptions []acp.SessionConfigOption,
	modeState *acp.SessionModeState,
) error {
	if s.pooled && s.sharedConn != nil {
		if err := s.sharedConn.rebindLogicalSession(oldID, newID, s); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.externalSessionID = string(newID)
	s.subagents = nil
	s.nativeSubagentsActive = false
	s.toolCallToL1Child = nil
	s.metaSubagents = nil
	s.agySubagents = nil
	s.compactions = nil
	if modeState != nil {
		s.availableModes = append([]acp.SessionMode(nil), modeState.AvailableModes...)
		s.currentMode = string(modeState.CurrentModeId)
	}
	if len(configOptions) > 0 {
		s.configOptions = convertACPConfigOptions(configOptions, s.autoApprovePermissions)
	}
	s.mu.Unlock()
	return nil
}

func (s *acpSession) replayConfigOptionsBestEffort(ctx context.Context, desired []*corev1.SessionConfigOption) {
	if len(desired) == 0 {
		return
	}
	current := s.ConfigOptions()
	curMap := make(map[string]*corev1.SessionConfigOption, len(current))
	for _, opt := range current {
		if opt != nil {
			curMap[opt.GetId()] = opt
		}
	}
	for _, want := range desired {
		if want == nil || strings.TrimSpace(want.GetId()) == "" {
			continue
		}
		cur := curMap[want.GetId()]
		if cur == nil {
			continue
		}
		isBool := strings.EqualFold(want.GetKind(), "boolean") || strings.EqualFold(want.GetKind(), "bool")
		if isBool {
			if cur.GetCurrentBool() == want.GetCurrentBool() {
				continue
			}
		} else if cur.GetCurrentValue() == want.GetCurrentValue() {
			continue
		}
		replayCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, _ = s.SetConfigOption(replayCtx, want.GetId(), want.GetCurrentValue(), want.GetCurrentBool(), isBool)
		cancel()
	}
}
