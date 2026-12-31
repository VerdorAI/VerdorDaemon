package daemon

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 私有懒唤醒、闲置休眠、冷驱逐与挂载重建哨兵错误
// ==============================

var (
	// errActorEvicting 标识目标冷 SessionActor 已进入池级卸载流程，调用方应等待摘除后透明重新恢复新 Actor。
	errActorEvicting = errors.New("session actor is being evicted")
	// errHarnessDormant 标识指令进入 Actor 主循环时底层 Harness 恰好已退回休眠态，允许外层重走 EnsureHarness。
	errHarnessDormant = errors.New("harness session is dormant")
	// errWakeTopologyStale 标识懒唤醒期间项目挂载发生撤权或变更，需要丢弃按旧权限创建的句柄并用新拓扑重试。
	errWakeTopologyStale = errors.New("project topology changed during harness wake")
)

const (
	defaultWorkspaceSyncResumePrompt = "项目挂载目录已更新，请基于最新挂载工作区继续上述未完成的工作流程。"
	defaultWorkspaceSyncTimeout      = 30 * time.Second
	defaultWorkspaceSyncDebounce     = 800 * time.Millisecond
)

type wakeHarnessCall struct {
	done         chan struct{}
	cancel       context.CancelFunc
	waiters      int
	nextWaiterID uint64
	waiterCtxs   map[uint64]context.Context
	err          error
}

type attachHarnessReq struct {
	harness         contracts.HarnessSession
	mcpToken        string
	topoEpoch       uint64
	proxyRefreshSeq uint64
	projectDirty    bool
	projectID       string
	workspaceRoot   string
	effectiveCWD    string
	staticBaseline  *ContextStaticBaseline
	skillsInjected  bool
	respCh          chan error
}

type hibernateReq struct {
	idleTTL         time.Duration
	forceLRU        bool
	forMountRelease bool
	respCh          chan bool
}

type evictActorReq struct {
	idleActorTTL time.Duration
	respCh       chan bool
}

type sessionSnapshotResp struct {
	rec          contracts.SessionRecord
	topoEpoch    uint64
	projectDirty bool
	hasHarness   bool
	evicting     bool
}

type sessionSnapshotReq struct {
	respCh chan sessionSnapshotResp
}

type pendingWorkspaceSyncTask struct {
	needsContinueTurn bool
	resumePrompt      string
}

// ==============================
// 导出懒唤醒、闲置休眠与状态查询方法
// ==============================

// EnsureHarness 在 [SessionActor] 主事件循环之外以单飞（singleflight）方式按需唤醒底层 [contracts.HarnessSession]。
//
// 并发 guarantee 与资源防泄漏约束：
//   - 多个并发业务请求（如 SubmitTurn、SetConfigOption、ForkSession）命中同一休眠 Actor 时合并为单次唤醒；
//   - 唤醒耗时期间绝不阻塞同一会话的 WatchSession 附着、快照读取与 Interrupt 指令；
//   - 若全部并发等待方的 ctx 均已取消，后台唤醒协程会立即取消并关闭多余句柄、按精确令牌吊销 MCP Token，零资源泄漏；
//   - 若上一次休眠清理协程仍在收尾（如共享 ACP 连接发送 session/close），会先等待其收敛后再发新恢复请求。
func (a *SessionActor) EnsureHarness(ctx context.Context) error {
	// 已归档的 Actor 只用于历史回放；解封会先关闭该代，再按需载入新一代。
	if a.session.ArchivedUnixMs != 0 {
		return archivedSessionReadOnlyError(ctx, "archived session is read-only")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return mapDomainError(err)
	}
	for {
		if a.currentHarness() != nil {
			return nil
		}
		reopenDone := a.currentReopenDone()
		if reopenDone == nil {
			break
		}
		select {
		case <-reopenDone:
		case <-a.doneCh:
			if a.isEvicting() {
				return errActorEvicting
			}
			return status.Error(codes.Unavailable, "session actor closed")
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		}
	}

	a.wakeMu.Lock()
	if a.currentHarness() != nil {
		a.wakeMu.Unlock()
		return nil
	}
	call := a.wakeCall
	var waiterID uint64
	if call != nil {
		call.waiters++
		call.nextWaiterID++
		waiterID = call.nextWaiterID
		if call.waiterCtxs == nil {
			call.waiterCtxs = make(map[uint64]context.Context)
		}
		call.waiterCtxs[waiterID] = ctx
		a.wakeMu.Unlock()
	} else {
		if a.onEnsureHarness == nil {
			a.wakeMu.Unlock()
			return status.Error(codes.FailedPrecondition, "harness session is not initialized")
		}
		wakeCtx, wakeCancel := a.contextWithStopNoTimeout()
		waiterID = 1
		call = &wakeHarnessCall{
			done:         make(chan struct{}),
			cancel:       wakeCancel,
			waiters:      1,
			nextWaiterID: 1,
			waiterCtxs:   map[uint64]context.Context{waiterID: ctx},
		}
		a.wakeCall = call
		a.waking.Store(true)
		a.wakeMu.Unlock()

		go a.runWakeHarness(wakeCtx, call)
	}

	select {
	case <-call.done:
		a.wakeMu.Lock()
		delete(call.waiterCtxs, waiterID)
		call.waiters--
		a.wakeMu.Unlock()
		return call.err
	case <-a.doneCh:
		a.wakeMu.Lock()
		delete(call.waiterCtxs, waiterID)
		call.waiters--
		if call.waiters == 0 {
			call.cancel()
		}
		a.wakeMu.Unlock()
		if a.isEvicting() {
			return errActorEvicting
		}
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		a.wakeMu.Lock()
		delete(call.waiterCtxs, waiterID)
		call.waiters--
		if call.waiters == 0 {
			call.cancel()
		}
		a.wakeMu.Unlock()
		return mapDomainError(ctx.Err())
	}
}

// HibernateIfIdle 在 [SessionActor] 主循环内严格验证 4 项安全不变式后，原子卸载底层 [contracts.HarnessSession]
// 并由后台协程执行关闭与精确 MCP Token 吊销，同时保持当前 Actor、环形缓冲与所有活跃 WatchSession 订阅流不断流。
//
// 安全不变式（全部满足且满足空闲时长或 forceLRU 时才返回 true）：
//  1. 无进行中回合（ActiveTurnID == ""）；
//  2. 无在途工具调用、无底层待决审批且 ApprovalBroker 无该会话挂起审批；
//  3. 无待执行权限模式切换或挂载同步边界重启任务；
//  4. 当前持有活跃底层句柄且不处于单飞唤醒过程中。
func (a *SessionActor) HibernateIfIdle(ctx context.Context, idleTTL time.Duration, forceLRU bool) bool {
	if a.currentHarness() == nil || a.waking.Load() {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan bool, 1)
	req := hibernateReq{
		idleTTL:  idleTTL,
		forceLRU: forceLRU,
		respCh:   respCh,
	}
	select {
	case a.hibernateCh <- req:
	case <-a.doneCh:
		return false
	case <-ctx.Done():
		return false
	}
	select {
	case hibernated := <-respCh:
		return hibernated
	case <-a.doneCh:
		return false
	case <-ctx.Done():
		return false
	}
}

// CloseHarnessForMountRelease 在卸载、清理或转正实体 temp_clone 目录的句柄释放屏障期间，
// 优雅关闭当前会话绑定的底层 [contracts.HarnessSession] 并等待后台关闭协程彻底收口（design/0105 §2.1）。
//
// 行为契约：
//   - 绝不删除 SessionActor 本身或断开客户端 WatchSession 流，用户下次发消息可透明懒唤醒；
//   - 若当前会话无进行中回合，同时取消挂起的防抖挂载同步定时器并释放底层句柄；
//   - 若当前存在运行中回合或跨渠道接续（如 AI 回合内发起安全卸载），安全跳过而不中断在途推理。
func (a *SessionActor) CloseHarnessForMountRelease(ctx context.Context) error {
	if a == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if a.currentHarness() != nil {
		respCh := make(chan bool, 1)
		req := hibernateReq{
			idleTTL:         0,
			forceLRU:        true,
			forMountRelease: true,
			respCh:          respCh,
		}
		select {
		case a.hibernateCh <- req:
		case <-a.doneCh:
			return nil
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		}
		select {
		case <-respCh:
		case <-a.doneCh:
			return nil
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		}
	}

	// 等待本次或更早触发的底层 Harness Close() 异步收口完成，确保文件/目录句柄已归零。
	if done := a.currentHibernateDone(); done != nil {
		select {
		case <-done:
		case <-a.doneCh:
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		}
	}
	if a.onWaitHibernateDone != nil {
		if err := a.onWaitHibernateDone(ctx, a.sessionID); err != nil {
			return mapDomainError(err)
		}
	}
	return nil
}

// LastActivityUnixMs 返回本会话最近一次有效用户交互或引擎事件的 Unix 毫秒时间戳。
func (a *SessionActor) LastActivityUnixMs() int64 {
	return a.lastActivityUnixMs.Load()
}

// SubscriberCount 返回当前活跃 WatchSession 订阅者的原子计数近似值。
func (a *SessionActor) SubscriberCount() int {
	return int(a.subscriberCount.Load())
}

// HasLiveHarness 报告当前 Actor 是否已挂载活跃的底层 [contracts.HarnessSession]。
func (a *SessionActor) HasLiveHarness() bool {
	return a.currentHarness() != nil
}

// IsArchived 返回当前会话是否已归档的并发安全镜像。
func (a *SessionActor) IsArchived() bool {
	if a == nil {
		return false
	}
	a.metaMu.RLock()
	archived := a.archivedMirror
	a.metaMu.RUnlock()
	return archived
}

// RequestProxyRefreshHibernate 在网络代理变更后尝试平滑休眠外部引擎会话以切入新代理环境（design/0089）：
// 若当前空闲则立即休眠释放旧进程；若当前存在运行中回合、待决审批或处于唤醒/重建窗口，
// 则推进代理刷新代次并置位 hibernateAfterTurn 在本轮结算且队列空闲后自动休眠，绝不强杀正在生成的回复。
func (a *SessionActor) RequestProxyRefreshHibernate(ctx context.Context) bool {
	if a == nil {
		return false
	}
	seq := a.proxyRefreshSeq.Add(1)
	if a.currentHarness() == nil {
		if a.waking.Load() || a.reopeningFlag.Load() {
			a.hibernateAfterTurn.Store(true)
		}
		return false
	}
	if a.HibernateIfIdle(ctx, 0, true) {
		if a.proxyRefreshSeq.Load() == seq {
			a.hibernateAfterTurn.Store(false)
		}
		return true
	}
	a.hibernateAfterTurn.Store(true)
	return false
}

// MarkProxyRefreshPending 在底层句柄尚未挂载但正处于懒唤醒或异步重建窗口时，
// 推进代理刷新代次并置位 hibernateAfterTurn，防止旧代理下刚拉起的子进程漏过代理切换（design/0089）。
func (a *SessionActor) MarkProxyRefreshPending() {
	if a == nil {
		return
	}
	a.proxyRefreshSeq.Add(1)
	a.hibernateAfterTurn.Store(true)
}

// ==============================
// 私有唤醒单飞、休眠卸载与冷 Actor 驱逐实现
// ==============================

func (a *SessionActor) touchActivity() {
	a.lastActivityUnixMs.Store(time.Now().UnixMilli())
}

// clearHarnessAndSetHibernateDone 在同一把 metaMu 锁内原子发布后台休眠屏障并清空活跃句柄，
// 随后同步清空回退协调器中的旧引擎策略引用，避免休眠后下一次发消息预打点仍访问已关闭的旧连接，
// 同时消除“句柄已清空但新唤醒尚未看到休眠屏障”的竞态窗口。
func (a *SessionActor) clearHarnessAndSetHibernateDone(done chan struct{}) {
	a.metaMu.Lock()
	a.lastHibernateDone = done
	a.harness = nil
	a.metaMu.Unlock()
	a.syncRollbackCoordinator(nil)
}

func (a *SessionActor) currentHibernateDone() chan struct{} {
	a.metaMu.RLock()
	ch := a.lastHibernateDone
	a.metaMu.RUnlock()
	return ch
}

func (a *SessionActor) isEvicting() bool {
	return a.evictingFlag.Load()
}

func (a *SessionActor) markEvictRemoved() {
	a.metaMu.RLock()
	ch := a.evictDone
	a.metaMu.RUnlock()
	if ch != nil {
		a.evictDoneOnce.Do(func() {
			close(ch)
		})
	}
}

func (a *SessionActor) waitEvictRemoved(ctx context.Context) error {
	a.metaMu.RLock()
	ch := a.evictDone
	a.metaMu.RUnlock()
	if ch == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// overlayAuthoritativeProjectState 读取受 metaMu 保护的最新项目绑定与拓扑代次，
// 若项目绑定曾被 SyncProjectState/QueueTopologyUpdate 更新（含解绑清空），将其覆盖到 rec 中。
func (a *SessionActor) overlayAuthoritativeProjectState(rec *contracts.SessionRecord) (topoEpoch uint64, dirty bool) {
	a.metaMu.RLock()
	topoEpoch = a.topoEpoch
	dirty = a.projectStateDirty
	projID := a.projectID
	wsRoot := a.workspaceRoot
	projDir := a.projectionDir
	a.metaMu.RUnlock()

	if dirty && rec != nil {
		rec.ProjectID = projID
		rec.WorkspaceRoot = wsRoot
		if projID != "" {
			if projDir != "" {
				rec.EffectiveCWD = projDir
			} else if wsRoot != "" {
				rec.EffectiveCWD = wsRoot
			}
		} else {
			rec.EffectiveCWD = wsRoot
		}
	}
	return topoEpoch, dirty
}

func (a *SessionActor) contextWithStop(timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	go func() {
		select {
		case <-a.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// contextWithStopNoTimeout 创建不设短 RPC 截止时间、仅受 Actor 停机或显式取消控制的上下文，
// 专供等待活跃执行步自然交接的原生插队通道（如 Antigravity ACP）使用。
func (a *SessionActor) contextWithStopNoTimeout() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-a.stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

func (a *SessionActor) updateCapsMirror(caps *corev1.HarnessCapabilities) {
	a.metaMu.Lock()
	a.capsMirror = caps
	a.metaMu.Unlock()
}

// syncAuthoritativeCapabilities 在重绑底层 Harness 后立即计算权威投递能力并更新内存镜像，
// 返回本次能力是否较之前发生了实质变更，供落库后统一向订阅端广播。
func (a *SessionActor) syncAuthoritativeCapabilities(h contracts.HarnessSession) bool {
	if h == nil {
		return false
	}
	prev := a.session.HarnessCapabilities
	next := applyAuthoritativeDeliveryCapabilities(
		h.Capabilities(),
		h,
		a.session.HarnessKind,
		a.delivery.store != nil,
	)
	changed := !proto.Equal(prev, next)
	a.session.HarnessCapabilities = next
	a.updateCapsMirror(next)
	return changed
}

func (a *SessionActor) notifyCapabilitiesUpdated() {
	a.publishRuntimeStateChanged()
	if a.noticeBus != nil {
		a.noticeBus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId:  a.sessionID,
			Action:     "updated",
			Title:      a.Title(),
			TurnStatus: a.session.TurnStatus,
			LatestSeq:  a.session.LatestSeq,
		})
	}
}

func (a *SessionActor) snapshotSessionRecord(ctx context.Context) (sessionSnapshotResp, error) {
	respCh := make(chan sessionSnapshotResp, 1)
	select {
	case a.sessionSnapshotCh <- sessionSnapshotReq{respCh: respCh}:
	case <-a.doneCh:
		if a.isEvicting() {
			return sessionSnapshotResp{}, errActorEvicting
		}
		return sessionSnapshotResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return sessionSnapshotResp{}, mapDomainError(ctx.Err())
	}
	select {
	case snap := <-respCh:
		return snap, nil
	case <-a.doneCh:
		if a.isEvicting() {
			return sessionSnapshotResp{}, errActorEvicting
		}
		return sessionSnapshotResp{}, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return sessionSnapshotResp{}, mapDomainError(ctx.Err())
	}
}

func (a *SessionActor) runWakeHarness(wakeCtx context.Context, call *wakeHarnessCall) {
	defer func() {
		call.cancel()
		a.wakeMu.Lock()
		if a.wakeCall == call {
			a.wakeCall = nil
		}
		a.waking.Store(false)
		close(call.done)
		a.wakeMu.Unlock()
	}()

	// 1. 先等待本 Actor 与池级跨代遗留的休眠收尾屏障（如共享 ACP session/close）收敛，避免同 ExternalSessionID 冲突。
	if prevDone := a.currentHibernateDone(); prevDone != nil {
		select {
		case <-prevDone:
		case <-a.doneCh:
			if a.isEvicting() {
				call.err = errActorEvicting
			} else {
				call.err = status.Error(codes.Unavailable, "session actor closed")
			}
			return
		case <-wakeCtx.Done():
			call.err = mapDomainError(wakeCtx.Err())
			return
		}
	}
	if a.onWaitHibernateDone != nil {
		if err := a.onWaitHibernateDone(wakeCtx, a.sessionID); err != nil {
			call.err = mapDomainError(err)
			return
		}
	}

	const maxTopoRetry = 3
	for attempt := 0; attempt < maxTopoRetry; attempt++ {
		// 2. 从 Actor 主循环原子拷贝最新权威 SessionRecord 与拓扑代次快照，杜绝跨协程并发读 a.session。
		snap, err := a.snapshotSessionRecord(wakeCtx)
		if err != nil {
			call.err = err
			return
		}
		if snap.evicting {
			call.err = errActorEvicting
			return
		}
		if snap.hasHarness {
			return
		}

		// 3. 在 Actor 主循环之外、完全无锁地拉起或复用底层 HarnessSession；先拍代理代次快照以检测唤醒期代理变更。
		wakeProxySeq := a.proxyRefreshSeq.Load()
		hSess, mcpToken, openErr := a.onEnsureHarness(wakeCtx, snap.rec)
		if openErr != nil {
			call.err = mapDomainError(openErr)
			return
		}
		if hSess == nil {
			call.err = status.Error(codes.Internal, "harness wake callback returned nil session")
			return
		}

		cleanupExcess := func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = hSess.Close(closeCtx)
			cancel()
			if a.onHibernateCleanup != nil && mcpToken != "" {
				a.onHibernateCleanup(a.sessionID, mcpToken)
			}
		}

		// 4. 若在耗时唤醒期间全部调用方均已取消（含调用方 ctx 已 cancel 但调度器尚未唤醒 EnsureHarness 协程的竞态窗口），
		// 立即优雅回收新开句柄并精确吊销其令牌，绝不泄漏。
		wakeCanceledErr := func() error {
			if err := wakeCtx.Err(); err != nil {
				return err
			}
			a.wakeMu.Lock()
			defer a.wakeMu.Unlock()
			if call.waiters <= 0 {
				call.cancel()
				return context.Canceled
			}
			var lastErr error
			for _, wCtx := range call.waiterCtxs {
				if wCtx == nil {
					return nil
				}
				err := wCtx.Err()
				if err == nil {
					return nil
				}
				lastErr = err
			}
			if lastErr != nil {
				call.cancel()
				return lastErr
			}
			return nil
		}
		if cErr := wakeCanceledErr(); cErr != nil {
			cleanupExcess()
			call.err = mapDomainError(cErr)
			return
		}

		// 4.5 在循环外构造最新静态上下文构成基线（零阻塞主循环，design/0095）。
		var (
			staticBaseline *ContextStaticBaseline
			skillsInjected bool
		)
		if a.onBuildStaticBaseline != nil {
			b, inj := a.onBuildStaticBaseline(wakeCtx, snap.rec, hSess)
			staticBaseline = &b
			skillsInjected = inj
		}

		// 5. 投递至 Actor 主循环原子核验拓扑代次并挂入句柄与令牌，更新元数据并启动事件泵。
		attachRespCh := make(chan error, 1)
		select {
		case a.attachHarnessCh <- attachHarnessReq{
			harness:         hSess,
			mcpToken:        mcpToken,
			topoEpoch:       snap.topoEpoch,
			proxyRefreshSeq: wakeProxySeq,
			projectDirty:    snap.projectDirty,
			projectID:       snap.rec.ProjectID,
			workspaceRoot:   snap.rec.WorkspaceRoot,
			effectiveCWD:    snap.rec.EffectiveCWD,
			staticBaseline:  staticBaseline,
			skillsInjected:  skillsInjected,
			respCh:          attachRespCh,
		}:
		case <-a.doneCh:
			cleanupExcess()
			if a.isEvicting() {
				call.err = errActorEvicting
			} else {
				call.err = status.Error(codes.Unavailable, "session actor closed")
			}
			return
		}

		select {
		case attachErr := <-attachRespCh:
			if attachErr != nil {
				cleanupExcess()
				if errors.Is(attachErr, errWakeTopologyStale) && attempt+1 < maxTopoRetry {
					continue
				}
				call.err = attachErr
				return
			}
			return
		case <-a.doneCh:
			cleanupExcess()
			if a.isEvicting() {
				call.err = errActorEvicting
			} else {
				call.err = status.Error(codes.Unavailable, "session actor closed")
			}
			return
		}
	}
}

func (a *SessionActor) handleSessionSnapshot(req sessionSnapshotReq) {
	recCopy := a.session
	recCopy.ConfigOptions = contracts.CloneSessionConfigOptions(a.session.ConfigOptions)
	topoEpoch, dirty := a.overlayAuthoritativeProjectState(&recCopy)
	req.respCh <- sessionSnapshotResp{
		rec:          recCopy,
		topoEpoch:    topoEpoch,
		projectDirty: dirty,
		hasHarness:   a.harness != nil,
		evicting:     a.evicting,
	}
}

func (a *SessionActor) handleAttachHarness(req attachHarnessReq) {
	if a.evicting {
		req.respCh <- errActorEvicting
		return
	}
	if a.harness != nil {
		// 已有胜出句柄存在时，让调用方回收多余句柄并按成功返回。
		if req.harness != nil {
			go func(h contracts.HarnessSession, tok string) {
				closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = h.Close(closeCtx)
				cancel()
				if a.onHibernateCleanup != nil && tok != "" {
					a.onHibernateCleanup(a.sessionID, tok)
				}
			}(req.harness, req.mcpToken)
		}
		req.respCh <- nil
		return
	}

	// 校验懒唤醒期间是否发生挂载撤权或项目解绑/换绑：
	// 若代次变化，立即收紧本地白名单；若需要同步对端 AdditionalDirectories 或项目归属已变，拒绝发布旧句柄由外层重试。
	a.metaMu.RLock()
	curEpoch := a.topoEpoch
	curProjectID := a.projectID
	latestPaths := append([]string(nil), a.latestSandboxPaths...)
	a.metaMu.RUnlock()
	if curEpoch != req.topoEpoch {
		if updater, ok := req.harness.(interface{ UpdateSandboxAllowedPaths([]string) }); ok {
			updater.UpdateSandboxAllowedPaths(latestPaths)
		}
		if curProjectID != req.projectID {
			req.respCh <- errWakeTopologyStale
			return
		}
		if syncable, ok := req.harness.(contracts.WorkspaceSyncableSession); ok && syncable.NeedsWorkspaceReopen(latestPaths) {
			req.respCh <- errWakeTopologyStale
			return
		}
	}

	prevGen := a.harnessGen
	a.harnessGen++
	if a.pendingWakeTurn != nil && !a.delivery.paused.Load() && a.delivery.generation == prevGen && a.delivery.topology == a.deliveryTopology() {
		a.delivery.generation = a.harnessGen
	}
	a.setHarness(req.harness)
	a.activeMCPToken = req.mcpToken
	a.applyStaticBaselineLocked(req.staticBaseline, req.skillsInjected)
	if a.lastContextWindow == nil && a.session.LatestSeq == 0 && a.contextTracker != nil {
		a.setLastContextWindow(a.buildEstimatedOnlyContextWindow(context.Background()))
	}
	// 仅当本次唤醒是在最新一次网络代理变更之后拉起时才清零延后休眠标记；
	// 若唤醒耗时期间再次发生代理变更，则保留 hibernateAfterTurn=true 待回合安全结束后切入新代理。
	if a.proxyRefreshSeq.Load() == req.proxyRefreshSeq {
		a.hibernateAfterTurn.Store(false)
	} else if req.harness != nil && req.harness.Kind() != corev1.HarnessKind_HARNESS_KIND_BAMBOO && isAutoHibernatableHarness(req.harness) {
		a.hibernateAfterTurn.Store(true)
	}
	if req.mcpToken != "" {
		registerSinkSessionSecret(a.bgSink, a.sessionID, req.mcpToken)
	}
	a.touchActivity()

	metaDirty := false
	if req.projectDirty {
		if a.session.ProjectID != req.projectID || a.session.WorkspaceRoot != req.workspaceRoot || a.session.EffectiveCWD != req.effectiveCWD {
			a.session.ProjectID = req.projectID
			a.session.WorkspaceRoot = req.workspaceRoot
			a.session.EffectiveCWD = req.effectiveCWD
			a.metaMu.Lock()
			a.effectiveCWD = strings.TrimSpace(req.effectiveCWD)
			a.metaMu.Unlock()
			metaDirty = true
		}
	}
	capsChanged := a.syncAuthoritativeCapabilities(req.harness)
	if capsChanged || req.harness.Capabilities() != nil {
		metaDirty = true
	}
	if extID := strings.TrimSpace(req.harness.ExternalSessionID()); extID != "" && extID != a.session.ExternalSessionID {
		a.session.ExternalSessionID = extID
		metaDirty = true
	}

	savedMode := contracts.ExtractPermissionModeFromConfigOptions(a.session.ConfigOptions)
	savedModel := contracts.ExtractModelFromConfigOptions(a.session.ConfigOptions)
	savedEffort := contracts.ExtractEffortFromConfigOptions(a.session.ConfigOptions)
	var liveOpts []*corev1.SessionConfigOption
	if cfgSess, ok := req.harness.(contracts.ConfigOptionsSession); ok {
		if rawOpts := cfgSess.ConfigOptions(); len(rawOpts) > 0 {
			liveOpts = rawOpts
			if savedMode != "" {
				liveOpts = contracts.EnsureYOLOPermissionModeOption(liveOpts, savedMode)
			}
			if savedModel != "" {
				liveOpts = contracts.ApplySavedModelToLiveConfigOptions(liveOpts, "", savedModel, true)
			}
			if savedEffort != "" {
				liveOpts = contracts.ApplySavedEffortToLiveConfigOptions(liveOpts, "", savedEffort, true)
			}
		}
	}

	if modelVal := extractModelIDFromConfigOptions(liveOpts); modelVal != "" {
		cfgProvider, cfgModelID := normalizeSessionModelPair(a.session.HarnessKind, a.session.ModelProvider, modelVal)
		_, _, isCompositeVal := contracts.SplitCompositeModelOptionValue(modelVal)
		if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			nextProvider, nextModel := normalizeSessionModelPair(a.session.HarnessKind, "", modelVal)
			if nextModel != "" && (a.session.ModelProvider != nextProvider || a.session.ModelID != nextModel) {
				a.session.ModelProvider = nextProvider
				a.session.ModelID = nextModel
				a.setModelIDMirror(nextModel)
				metaDirty = true
			}
		} else if a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_PI || isCompositeVal {
			if cfgProvider != "" && cfgModelID != "" && (a.session.ModelProvider != cfgProvider || a.session.ModelID != cfgModelID) {
				a.session.ModelProvider = cfgProvider
				a.session.ModelID = cfgModelID
				a.setModelIDMirror(cfgModelID)
				metaDirty = true
			}
		} else if a.session.ModelID == "" && cfgModelID != "" {
			if a.session.ModelProvider == "" && cfgProvider != "" {
				a.session.ModelProvider = cfgProvider
			}
			a.session.ModelID = cfgModelID
			a.setModelIDMirror(cfgModelID)
			metaDirty = true
		}
	}

	ctx := context.Background()
	optsChanged := false
	if len(liveOpts) > 0 {
		_, changed, _ := a.persistConfigOptionsIfChanged(ctx, a.session.ActiveTurnID, liveOpts, a.session.ExternalSessionID)
		optsChanged = changed
	}
	if metaDirty && !optsChanged && a.store != nil {
		// 回写前同步最新标题与 user_renamed 镜像，防止休眠重连将旧 a.session 覆盖掉期间用户手工改名。
		a.session.Title = a.Title()
		a.session.UserRenamed = a.IsUserRenamed()
		a.session.UpdatedUnixMs = currentUnixMs()
		recCopy := a.session
		_ = a.store.UpdateSessionMeta(ctx, &recCopy)
	}

	a.startHarnessEventPump(req.harness.Events())
	if capsChanged || metaDirty {
		a.notifyCapabilitiesUpdated()
	} else {
		a.publishRuntimeStateChanged()
	}
	req.respCh <- nil
}

func (a *SessionActor) hasPendingApprovalsInLoop() bool {
	if len(a.harnessApprovalIDs) > 0 {
		return true
	}
	if a.approvals == nil {
		return false
	}
	checkCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	list, err := a.approvals.PendingForSession(checkCtx, a.sessionID)
	if err != nil {
		// 查询异常时采取保守策略拒绝休眠，避免误伤潜在待决审批。
		return true
	}
	return len(list) > 0
}

func (a *SessionActor) handleHibernateIfIdle(req hibernateReq) bool {
	if !req.forMountRelease {
		if a.delivery.hasActiveSteer() || len(a.delivery.steerDeferred) > 0 || a.delivery.boundary.stopping != "" || len(a.delivery.engineSteer) > 0 || len(a.delivery.engineFollow) > 0 {
			return false
		}
	}
	// 严格验证安全不变式，任一不满足立即拒绝休眠。
	if a.evicting || a.harness == nil || a.waking.Load() || a.pendingWakeTurn != nil || a.reopeningHarness {
		return false
	}
	if a.session.ActiveTurnID != "" || a.activeComputerTurnID != "" {
		return false
	}
	if len(a.activeToolCalls) > 0 || a.hasPendingApprovalsInLoop() {
		return false
	}
	if a.nativeTools != nil && a.nativeTools.HasInFlight() {
		return false
	}
	if req.forMountRelease {
		if a.continuationOp != nil {
			return false
		}
		// 挂载句柄释放屏障关闭底层句柄后，下轮唤醒会按最新挂载重建，直接取消待防抖同步任务即可。
		a.stopWorkspaceSyncTimer()
		a.pendingWorkspaceSync = nil
		a.pendingModeSwitch = nil
	} else if a.pendingModeSwitch != nil || a.pendingWorkspaceSync != nil || a.workspaceSyncTimer != nil || a.continuationOp != nil {
		return false
	}
	if !req.forceLRU {
		// 纯内存无持久化存储的内生 Bamboo 会话仅依赖内存 MemoryStore 保存上下文，拒绝非强制 TTL 休眠（BUG 0202）。
		if a.store == nil && a.session.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
			return false
		}
		if a.hasLiveExternalTasks() || a.hasRunningSubagentWaitersLocked() {
			return false
		}
		if req.idleTTL <= 0 {
			return false
		}
		idleMs := time.Now().UnixMilli() - a.lastActivityUnixMs.Load()
		if idleMs < req.idleTTL.Milliseconds() {
			return false
		}
	}

	oldHarness := a.harness
	oldToken := a.activeMCPToken
	a.harnessGen++
	a.activeMCPToken = ""
	if a.nativeTools != nil {
		a.nativeTools.Reset()
	}
	a.pauseDeliveries()
	a.scheduleReconcileHarnessClosed("harness_closed", true)
	a.convergeExternalSubagentsOnHarnessClosed(context.Background(), "harness_closed")
	// BUG 0202: 在收敛外部子代理落库广播之后清空内存帧环形缓冲，释放滞留的大体积工具输出与历史帧引用
	// （仅当存在持久化存储时清空，重连时自动从 SQLite 读取）。
	if a.store != nil {
		a.ring.Reset()
	}

	done := make(chan struct{})
	var releasePoolBarrier func()
	if a.onHibernateBarrier != nil {
		releasePoolBarrier = a.onHibernateBarrier(a.sessionID, done)
	}
	// 原子同时发布休眠收尾屏障与清空活跃句柄，彻底消除并发唤醒越过屏障的窗口。
	a.clearHarnessAndSetHibernateDone(done)

	// 异步关闭底层句柄并按当次签发的 oldToken 精确吊销 MCP Token，绝不阻塞主循环或断开 WatchSession 流。
	go func(h contracts.HarnessSession, tok string, cleanupDone chan struct{}, release func()) {
		defer func() {
			if release != nil {
				release()
			}
			close(cleanupDone)
		}()
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = h.Close(closeCtx)
		cancel()
		if a.onHibernateCleanup != nil && tok != "" {
			a.onHibernateCleanup(a.sessionID, tok)
		} else if tok != "" {
			unregisterSinkSessionSecret(a.bgSink, a.sessionID, tok)
		}
	}(oldHarness, oldToken, done, releasePoolBarrier)

	return true
}

// tryMarkEvicting 在 Actor 主循环内串行校验冷 Actor 卸载条件，满足时原子置位 evicting 标志
// 并创建淘汰完成通道，防止卸载间隙并发附着的新订阅或命令误落入即将销毁的旧实例。
func (a *SessionActor) tryMarkEvicting(ctx context.Context, idleActorTTL time.Duration) bool {
	if a.currentHarness() != nil || a.waking.Load() || a.SubscriberCount() > 0 {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan bool, 1)
	select {
	case a.evictActorCh <- evictActorReq{idleActorTTL: idleActorTTL, respCh: respCh}:
	case <-a.doneCh:
		return false
	case <-ctx.Done():
		return false
	}
	select {
	case marked := <-respCh:
		return marked
	case <-a.doneCh:
		return false
	case <-ctx.Done():
		return false
	}
}

func (a *SessionActor) handleTryMarkEvicting(req evictActorReq) bool {
	if a.evicting || a.harness != nil || a.waking.Load() || a.pendingWakeTurn != nil || a.reopeningHarness {
		return false
	}
	if prevDone := a.currentHibernateDone(); prevDone != nil {
		select {
		case <-prevDone:
		default:
			// 后台休眠收尾尚未收敛前暂缓冷淘汰，确保屏障与清理不跨实例丢失。
			return false
		}
	}
	if len(a.subs) > 0 || a.session.ActiveTurnID != "" {
		return false
	}
	if len(a.activeToolCalls) > 0 || a.hasPendingApprovalsInLoop() {
		return false
	}
	if a.nativeTools != nil && a.nativeTools.HasInFlight() {
		return false
	}
	if a.pendingModeSwitch != nil || a.pendingWorkspaceSync != nil || a.workspaceSyncTimer != nil || a.continuationOp != nil {
		return false
	}
	if a.hasLiveExternalTasks() || a.hasRunningExternalSubagents() {
		return false
	}
	if req.idleActorTTL > 0 {
		idleMs := time.Now().UnixMilli() - a.lastActivityUnixMs.Load()
		if idleMs < req.idleActorTTL.Milliseconds() {
			return false
		}
	}
	a.metaMu.Lock()
	if a.evictDone == nil {
		a.evictDone = make(chan struct{})
	}
	a.metaMu.Unlock()
	a.evicting = true
	a.evictingFlag.Store(true)
	return true
}

// handleSessionDetached 在共享连接意外断开且当前会话空闲时静默将句柄退回休眠态，
// 保留 ExternalSessionID 与所有 WatchSession 活流，绝不向对话流注入报错噪音。
func (a *SessionActor) handleSessionDetached() {
	if a.harness == nil || a.session.ActiveTurnID != "" {
		return
	}
	a.endComputerTurn(context.Background(), a.activeComputerTurnID, "session_detached")
	a.standbyBrowserTurn(context.Background(), "session_detached")
	a.releaseArtifactTurnLocks("", "session_detached")
	oldToken := a.activeMCPToken
	a.harnessGen++
	a.setHarness(nil)
	a.activeMCPToken = ""
	a.scheduleReconcileHarnessClosed("harness_closed", true)
	a.convergeExternalSubagentsOnHarnessClosed(context.Background(), "harness_closed")
	if a.onHibernateCleanup != nil && oldToken != "" {
		go a.onHibernateCleanup(a.sessionID, oldToken)
	} else if oldToken != "" {
		unregisterSinkSessionSecret(a.bgSink, a.sessionID, oldToken)
	}
}

func (a *SessionActor) handleHarnessStreamClosed(gen uint64) {
	if gen != a.harnessGen {
		return
	}
	slog.Warn("harness event stream closed",
		"session_id", a.sessionID,
		"harness_gen", gen,
		"pid", harnessProcessPID(a.harness),
		"external_session_id", a.session.ExternalSessionID,
		"active_turn_id", a.session.ActiveTurnID,
		"reason", "harness_eof",
	)
	a.handleSessionDetached()
}

// ==============================
// 私有动态挂载变更安全边界重建（共享池 ACP）
// ==============================

func (a *SessionActor) notifyWorkspaceSyncNeeded() {
	select {
	case a.workspaceSyncCh <- struct{}{}:
	default:
	}
}

func (a *SessionActor) stopWorkspaceSyncTimer() {
	if a.workspaceSyncTimer != nil {
		if !a.workspaceSyncTimer.Stop() {
			select {
			case <-a.workspaceSyncTimer.C:
			default:
			}
		}
		a.workspaceSyncTimer = nil
	}
	a.workspaceSyncTimerCh = nil
}

// scheduleDebouncedWorkspaceSync 对短时间内连续触发的虚拟项目挂载/卸载/切分支变更执行防抖合并，
// 避免每添加一个临时项目就立刻切分回合、重建 Harness 并发出一条独立的拓扑更新续跑消息（BUG 0046）。
func (a *SessionActor) scheduleDebouncedWorkspaceSync() {
	if a.evicting || a.harness == nil || a.onReopenHarness == nil {
		a.stopWorkspaceSyncTimer()
		return
	}
	delay := a.workspaceSyncDebounce
	if delay <= 0 {
		a.stopWorkspaceSyncTimer()
		a.handleWorkspaceSyncSignal()
		return
	}
	a.stopWorkspaceSyncTimer()
	a.workspaceSyncTimer = time.NewTimer(delay)
	a.workspaceSyncTimerCh = a.workspaceSyncTimer.C
}

func (a *SessionActor) handleWorkspaceSyncSignal() {
	if a.evicting || a.harness == nil || a.onReopenHarness == nil {
		return
	}
	a.metaMu.RLock()
	latestPaths := append([]string(nil), a.latestSandboxPaths...)
	a.metaMu.RUnlock()
	if syncable, ok := a.harness.(contracts.WorkspaceSyncableSession); !ok || !syncable.NeedsWorkspaceReopen(latestPaths) {
		return
	}
	if a.session.ActiveTurnID == "" {
		syncCtx, cancel := a.contextWithStop(defaultWorkspaceSyncTimeout)
		defer cancel()
		_ = a.reopenHarnessForWorkspaceSync(syncCtx)
		return
	}
	a.pauseDeliveries()
	a.pendingWorkspaceSync = &pendingWorkspaceSyncTask{
		needsContinueTurn: true,
		resumePrompt:      defaultWorkspaceSyncResumePrompt,
	}
	if len(a.activeToolCalls) == 0 && !a.hasTurnBlockingAsyncWaiters() && a.pendingModeSwitch == nil {
		syncCtx, cancel := a.contextWithStop(defaultWorkspaceSyncTimeout)
		defer cancel()
		_ = a.executeMidTurnWorkspaceSyncCutover(syncCtx)
	}
}

// reopenHarnessForWorkspaceSync 在空闲期或安全边界保持顶层 SessionID、ExternalSessionID 与订阅流不断开的前提下，
// 在循环外异步重建底层逻辑会话以携带最新 AdditionalDirectories 挂载目录列表（BUG 0108）。
func (a *SessionActor) reopenHarnessForWorkspaceSync(_ context.Context) error {
	if a.onReopenHarness == nil {
		return nil
	}
	a.startAsyncReopen(reopenHarnessSpec{
		kind: reopenKindWorkspaceSync,
	})
	return nil
}

// executeMidTurnWorkspaceSyncCutover 复用权限模式切换的安全边界机制，在工具调用全部落盘完成后
// 正常结算前半轮、同桶重建底层逻辑会话以刷新 AdditionalDirectories，并自动续跑未完成流程。
func (a *SessionActor) executeMidTurnWorkspaceSyncCutover(ctx context.Context) error {
	pending := a.pendingWorkspaceSync
	if pending == nil {
		return nil
	}
	a.pendingWorkspaceSync = nil

	if a.harness != nil {
		a.metaMu.RLock()
		latestPaths := append([]string(nil), a.latestSandboxPaths...)
		a.metaMu.RUnlock()
		if syncable, ok := a.harness.(contracts.WorkspaceSyncableSession); !ok || !syncable.NeedsWorkspaceReopen(latestPaths) {
			// 当前活跃句柄已与最新挂载拓扑一致，跳过冗余重建与重复续跑消息。
			return nil
		}
	}

	if ctx == nil {
		ctx = context.Background()
	}
	oldTurnID := a.session.ActiveTurnID
	nowMs := time.Now().UnixMilli()

	a.harnessGen++
	a.activeToolCalls = make(map[string]struct{})
	a.harnessApprovalIDs = make(map[string]struct{})
	a.pendingExternalApprovalIDs = make(map[string]struct{})
	a.resetTurnForegroundTracking(nowMs, false)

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
		a.session.ActiveTurnID = ""
		a.setActiveTurnID("")
		a.session.TurnStatus = completedStatus
		a.session.UpdatedUnixMs = nowMs
		a.endComputerTurn(ctx, oldTurnID, "turn_cutover")
		a.standbyBrowserTurn(ctx, "turn_cutover")
		a.releaseArtifactTurnLocks(oldTurnID, "turn_cutover")
	}

	// BUG 0108: 将旧句柄中断、关闭、重建与自动续跑全部移出 Actor 主循环异步执行。
	a.startAsyncReopen(reopenHarnessSpec{
		kind:              reopenKindWorkspaceCutover,
		oldTurnID:         a.driverTurnID(oldTurnID),
		interruptReason:   "workspace_sync_cutover",
		needsContinueTurn: pending.needsContinueTurn,
		resumePrompt:      pending.resumePrompt,
		resumeClientID:    "daemon-workspace-sync",
		resumeCmdPrefix:   "ws_sync_resume_",
	})
	return nil
}
