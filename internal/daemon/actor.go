package daemon

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// SessionActorConfig 定义构造单个 [SessionActor] 所需的会话状态、执行驱动与运行参数。
type SessionActorConfig struct {
	Session                *contracts.SessionRecord                                                                // 会话初始元数据快照（构造时会拷贝一份由 Actor 独占维护）
	Harness                contracts.HarnessSession                                                                // 关联的 Harness 执行会话；允许为 nil（此时 Turn/Steer/FollowUp 返回前置条件失败）
	Store                  contracts.Store                                                                         // SQLite 持久化接口；为 nil 时仅更新内存状态与环形缓冲
	Approvals              *ApprovalBroker                                                                         // 跨端审批仲裁器；为 nil 时 ResolveApproval 返回前置条件失败
	NoticeBus              *NoticeBus                                                                              // 全局通知总线；为 nil 时跳过全局会话及审批通知广播
	Projects               contracts.ProjectManager                                                                // 可选虚拟项目管理器，用于实时事件路径还原与拓扑同步
	Skills                 contracts.SkillRegistry                                                                 // 可选动态 Skill 注册表，用于 Turn 前置增量索引注入（通道 B）
	ProjectionDir          string                                                                                  // 虚拟项目投影根目录绝对路径（为空时默认取 Session.EffectiveCWD）
	OnResolveMountApproval func(ctx context.Context, approvalID string, decision contracts.ApprovalDecision) (bool, error) // 处理内置 request_project_mount 审批裁决的回调
	DaemonEpoch            string                                                                                  // 当前守护进程启动纪元标识
	HeartbeatInterval      time.Duration                                                                           // WatchSession 流心跳周期；小于等于 0 时采用 [DefaultSessionHeartbeatInterval]
	SubscriberBufSize      int                                                                                     // 单个订阅者的帧缓冲容量；小于等于 0 时采用 [SessionSubscriberQueueSize]
}

// SessionActor 为单个会话维护单线程 Actor 模型，串行化所有客户端指令、
// Harness 事件转换、单调序列号分配、事务持久化与多端扇出。
//
// 所有可变会话状态均严格归属于内部唯一事件循环 goroutine，
// 从而在不引入粗粒度锁的情况下保持严格的帧序一致性，并对慢消费者执行单流隔离断路保护。
type SessionActor struct {
	sessionID         string        // 所托管会话唯一标识
	daemonEpoch       string        // 守护进程启动纪元标识
	heartbeatInterval time.Duration // 订阅流心跳周期
	subscriberBufSize int           // 单订阅者缓冲队列容量

	store                  contracts.Store                                                                         // SQLite 持久化契约
	approvals              *ApprovalBroker                                                                         // 工具审批仲裁器
	noticeBus              *NoticeBus                                                                              // 全局通知总线
	projects               contracts.ProjectManager                                                                // 虚拟项目管理器
	skills                 contracts.SkillRegistry                                                                 // 动态 Skill 注册表（用于 Turn 增量差集消费）
	onResolveMountApproval func(ctx context.Context, approvalID string, decision contracts.ApprovalDecision) (bool, error) // 内置挂载与需审批插件工具裁决回调
	harness                contracts.HarnessSession                                                                // 底层执行引擎会话驱动

	session               contracts.SessionRecord       // 当前会话元数据与累计使用量状态（仅由 Actor 主循环 goroutine 独占读写）
	initialSkillsInjected bool                          // 标记无虚拟项目会话是否已完成首轮 Skill 索引提示（仅由 Actor 主循环读写）
	idemp                 *idempotencyTable             // 最近客户端指令的幂等确认表（仅由 Actor 主循环读写）
	ring                  *frameRing                    // 近期有序输出帧环形缓存（仅由 Actor 主循环读写）
	subs                  map[uint64]*sessionSubscriber // 当前活跃的流订阅者集合（仅由 Actor 主循环读写）
	acc                   turnAccumulator               // 当前回合流式内容块归并器（仅由 Actor 主循环读写）

	metaMu             sync.RWMutex // 轻量保护跨协程只读/排队状态（projectID、workspaceRoot、projectionDir、activeTurnID、pendingTopoUpdates）
	projectID          string       // 关联虚拟项目 ID 镜像
	workspaceRoot      string       // 会话主工作区根目录镜像
	projectionDir      string       // 虚拟项目投影目录镜像
	activeTurnIDMirror string       // 当前活跃回合 ID 镜像（供 HasActiveWriteOnProject 无阻塞查询）
	pendingTopoUpdates []string     // 待在下一次 SubmitTurn 发送前注入给 Harness 的拓扑变更声明队列

	nextSubID atomic.Uint64 // 递增生成订阅者标识的原子计数器

	cmdCh                 chan commandEnvelope              // 客户端控制指令串行邮箱
	extApprovalCh         chan externalApprovalRequest      // 内置受控工具（如 request_project_mount）向 Actor 登记待审批帧的通道
	extApprovalResolvedCh chan externalApprovalResolvedReq  // 外部工具审批断线取消后向 Actor 写回结束帧的通道
	attachCh              chan attachRequest                // 订阅附着请求通道
	detachCh              chan detachRequest                // 订阅注销通知通道
	harnessEvents         chan contracts.CanonicalEvent     // 桥接自 Harness 的规范事件通道
	stopCh                chan struct{}                     // 触发 Actor 主循环退出的停止信号
	doneCh                chan struct{}                     // Actor 主循环彻底退出后的完成信号
	stopOnce              sync.Once                         // 保证 stopCh 仅关闭一次
}

type externalApprovalRequest struct {
	ctx    context.Context
	rec    *contracts.ApprovalRecord
	respCh chan error
}

type externalApprovalResolvedReq struct {
	ctx        context.Context
	rec        *contracts.ApprovalRecord
	approvalID string
	decision   contracts.ApprovalDecision
	clientID   string
	respCh     chan error
}

// NewSessionActor 根据 cfg 创建并立即启动专属于单个会话的 [SessionActor] 事件循环协程。
//
// 若配置了带非空事件通道的 HarnessSession，同时启动桥接协程将其事件持续泵入 Actor 内部队列。
// 调用方在不再使用该 Actor 时须调用 [SessionActor.Close] 释放后台协程与底层 Harness 资源。
func NewSessionActor(cfg SessionActorConfig) *SessionActor {
	hb := cfg.HeartbeatInterval
	if hb <= 0 {
		hb = DefaultSessionHeartbeatInterval
	}
	subBuf := cfg.SubscriberBufSize
	if subBuf <= 0 {
		subBuf = SessionSubscriberQueueSize
	}
	var rec contracts.SessionRecord
	if cfg.Session != nil {
		rec = *cfg.Session
	}
	if rec.HarnessCapabilities == nil && cfg.Harness != nil {
		rec.HarnessCapabilities = cfg.Harness.Capabilities()
	}
	projDir := cfg.ProjectionDir
	if projDir == "" && rec.ProjectID != "" {
		projDir = rec.EffectiveCWD
	}

	actor := &SessionActor{
		sessionID:              rec.SessionID,
		daemonEpoch:            cfg.DaemonEpoch,
		heartbeatInterval:      hb,
		subscriberBufSize:      subBuf,
		store:                  cfg.Store,
		approvals:              cfg.Approvals,
		noticeBus:              cfg.NoticeBus,
		projects:               cfg.Projects,
		skills:                 cfg.Skills,
		onResolveMountApproval: cfg.OnResolveMountApproval,
		harness:                cfg.Harness,
		session:                rec,
		projectID:              rec.ProjectID,
		workspaceRoot:          rec.WorkspaceRoot,
		projectionDir:          projDir,
		activeTurnIDMirror:     rec.ActiveTurnID,
		idemp:                  newIdempotencyTable(IdempotencyTableCapacity),
		ring:                   newFrameRing(FrameRingCapacity),
		subs:                   make(map[uint64]*sessionSubscriber),
		cmdCh:                 make(chan commandEnvelope, 64),
		extApprovalCh:         make(chan externalApprovalRequest, 32),
		extApprovalResolvedCh: make(chan externalApprovalResolvedReq, 32),
		attachCh:              make(chan attachRequest, 32),
		detachCh:               make(chan detachRequest, 32),
		harnessEvents:          make(chan contracts.CanonicalEvent, 256),
		stopCh:                 make(chan struct{}),
		doneCh:                 make(chan struct{}),
	}

	if cfg.Harness != nil && cfg.Harness.Events() != nil {
		go actor.pumpHarnessEvents(cfg.Harness.Events())
	}
	go actor.loop()
	return actor
}

// Close 幂等地停止 Actor 主循环、释放所有活跃 WatchSession 订阅流，并关闭底层 HarnessSession。
//
// 若 ctx 在主循环退出前取消，方法将不再继续等待协程退出而直接向下关闭 Harness。
func (a *SessionActor) Close(ctx context.Context) error {
	a.stopOnce.Do(func() {
		close(a.stopCh)
	})
	select {
	case <-a.doneCh:
	case <-ctx.Done():
	}
	if a.harness != nil {
		return a.harness.Close(ctx)
	}
	return nil
}

// SendCommand 将控制指令投递到 Actor 串行邮箱并同步等待处理结果。
//
// 当 Actor 已关闭返回 [codes.Unavailable]；当 ctx 被取消或超时时按领域错误规则映射对应状态码。
func (a *SessionActor) SendCommand(ctx context.Context, req *corev1.SendSessionCommandRequest, client ClientIdentity) (*corev1.SendSessionCommandResponse, error) {
	respCh := make(chan commandResult, 1)
	env := commandEnvelope{
		ctx:    ctx,
		req:    req,
		client: client,
		respCh: respCh,
	}
	select {
	case a.cmdCh <- env:
	case <-a.doneCh:
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}

	select {
	case res := <-respCh:
		return res.resp, res.err
	case <-a.doneCh:
		return nil, status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return nil, mapDomainError(ctx.Err())
	}
}

// ProjectID 返回当前会话绑定的虚拟项目 ID（存量单仓会话为空字符串）。
func (a *SessionActor) ProjectID() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.projectID
}

// WorkspaceRoot 返回当前会话关联的工作区根目录镜像。
func (a *SessionActor) WorkspaceRoot() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.workspaceRoot
}

// ActiveTurnID 返回当前正在执行的回合 ID（空闲时为空字符串），供写锁检查无阻塞读取。
func (a *SessionActor) ActiveTurnID() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.activeTurnIDMirror
}

// QueueTopologyUpdate 向当前活跃会话排队一条轻量拓扑变更声明，供下一次 SubmitTurn 自动前置注入给底层 Harness，
// 同时刷新缓存的投影目录路径。
func (a *SessionActor) QueueTopologyUpdate(summary string, latest *contracts.ProjectDetails) {
	a.metaMu.Lock()
	if summary != "" {
		a.pendingTopoUpdates = append(a.pendingTopoUpdates, summary)
	}
	if latest != nil && latest.Project != nil && latest.Project.ProjectionDir != "" {
		a.projectionDir = latest.Project.ProjectionDir
	}
	if latest != nil {
		if primary := primaryActiveMount(latest.Mounts); primary != nil {
			a.workspaceRoot = primary.OriginRootPath
		} else {
			a.workspaceRoot = ""
		}
	}
	a.metaMu.Unlock()

	// 同步刷新运行中外部 Harness（如 ACP）的文件读写沙盒放行路径集合，确保卸载立即撤销权限、新挂载立即可读。
	if latest != nil {
		if updater, ok := a.harness.(interface{ UpdateSandboxAllowedPaths([]string) }); ok {
			updater.UpdateSandboxAllowedPaths(collectSandboxAllowedPaths(latest))
		}
	}
}

// RegisterExternalApproval 通过 Actor 串行循环登记内置受控工具（如 request_project_mount）的待审批记录，
// 持久化并扇出 ApprovalRequestedEvent 帧，并向全局 NoticeBus 广播 ApprovalPendingNotice。
func (a *SessionActor) RegisterExternalApproval(ctx context.Context, rec *contracts.ApprovalRecord) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	req := externalApprovalRequest{
		ctx:    ctx,
		rec:    rec,
		respCh: respCh,
	}
	select {
	case a.extApprovalCh <- req:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// NotifyExternalApprovalResolved 通过 Actor 串行循环记录外部审批取消/结束事件帧并广播全局通知。
func (a *SessionActor) NotifyExternalApprovalResolved(
	ctx context.Context,
	rec *contracts.ApprovalRecord,
	approvalID string,
	decision contracts.ApprovalDecision,
	clientID string,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	respCh := make(chan error, 1)
	req := externalApprovalResolvedReq{
		ctx:        ctx,
		rec:        rec,
		approvalID: approvalID,
		decision:   decision,
		clientID:   clientID,
		respCh:     respCh,
	}
	select {
	case a.extApprovalResolvedCh <- req:
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
	select {
	case err := <-respCh:
		return err
	case <-a.doneCh:
		return status.Error(codes.Unavailable, "session actor closed")
	case <-ctx.Done():
		return mapDomainError(ctx.Err())
	}
}

// ==============================
// 私有 Actor 主循环与扇出持久化
// ==============================

func (a *SessionActor) setActiveTurnID(turnID string) {
	a.metaMu.Lock()
	a.activeTurnIDMirror = turnID
	a.metaMu.Unlock()
}

func (a *SessionActor) currentProjectionDir() string {
	a.metaMu.RLock()
	defer a.metaMu.RUnlock()
	return a.projectionDir
}

func (a *SessionActor) drainTopologyUpdates() []string {
	a.metaMu.Lock()
	defer a.metaMu.Unlock()
	if len(a.pendingTopoUpdates) == 0 {
		return nil
	}
	out := a.pendingTopoUpdates
	a.pendingTopoUpdates = nil
	return out
}

func (a *SessionActor) pumpHarnessEvents(src <-chan contracts.CanonicalEvent) {
	for {
		select {
		case <-a.stopCh:
			return
		case ev, ok := <-src:
			if !ok {
				return
			}
			select {
			case a.harnessEvents <- ev:
			case <-a.stopCh:
				return
			}
		}
	}
}

func (a *SessionActor) loop() {
	defer close(a.doneCh)

	for {
		select {
		case <-a.stopCh:
			return
		case env := <-a.cmdCh:
			resp, err := a.handleCommand(env.ctx, env.req, env.client)
			env.respCh <- commandResult{resp: resp, err: err}
		case req := <-a.extApprovalCh:
			req.respCh <- a.handleExternalApproval(req.ctx, req.rec)
		case req := <-a.extApprovalResolvedCh:
			req.respCh <- a.handleExternalApprovalResolved(req)
		case ev := <-a.harnessEvents:
			a.handleHarnessEvent(ev)
		case req := <-a.attachCh:
			req.respCh <- a.handleAttach(req)
		case d := <-a.detachCh:
			delete(a.subs, d.subID)
		}
	}
}

func (a *SessionActor) capabilities() *corev1.HarnessCapabilities {
	if a.harness != nil && a.harness.Capabilities() != nil {
		return a.harness.Capabilities()
	}
	if a.session.HarnessCapabilities != nil {
		return a.session.HarnessCapabilities
	}
	return &corev1.HarnessCapabilities{}
}

func (a *SessionActor) persistAndFanout(
	ctx context.Context,
	eventType string,
	frame *corev1.SessionServerFrame,
	msg *contracts.StoredMessage,
	statusUpdate *contracts.SessionStatusUpdate,
) (uint64, error) {
	var seq uint64
	if a.store != nil {
		payloadBytes, _ := proto.Marshal(frame)
		var err error
		seq, err = a.store.AppendEventTx(ctx, a.sessionID, &contracts.StoredEvent{
			SessionID:       a.sessionID,
			TurnID:          frame.GetTurnId(),
			EventType:       eventType,
			TimestampUnixMs: frame.GetTimestampUnixMs(),
			Frame:           frame,
			PayloadBytes:    payloadBytes,
		}, msg, statusUpdate)
		if err != nil {
			return 0, err
		}
	} else {
		seq = a.session.LatestSeq + 1
	}

	frame.Seq = seq
	a.session.LatestSeq = seq
	if frame.GetTimestampUnixMs() > 0 {
		a.session.UpdatedUnixMs = frame.GetTimestampUnixMs()
	}
	a.recordAndFanout(frame)
	return seq, nil
}

func (a *SessionActor) recordAndFanout(frame *corev1.SessionServerFrame) {
	a.ring.Push(frame)
	earliest := a.ring.EarliestSeq()

	for id, sub := range a.subs {
		if sub.closed.Load() {
			delete(a.subs, id)
			continue
		}
		select {
		case sub.ch <- frame:
			sub.lastQueuedSeq = frame.GetSeq()
		default:
			// 慢消费者溢出 256 帧有界缓冲时，仅针对该订阅流触发断路，不拖慢其他观察者。
			sub.triggerGap(&corev1.StreamGapEvent{
				RequestedAfterSeq:    sub.lastQueuedSeq,
				EarliestAvailableSeq: earliest,
				LatestSeq:            frame.GetSeq(),
				Reason:               "slow_consumer_buffer_overflow",
			})
			delete(a.subs, id)
		}
	}
}

func currentUnixMs() int64 {
	return time.Now().UnixMilli()
}
