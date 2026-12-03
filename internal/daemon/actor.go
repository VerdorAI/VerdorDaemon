package daemon

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// SessionActorConfig 定义构造单个 [SessionActor] 所需的会话状态、执行驱动与运行参数。
type SessionActorConfig struct {
	Session           *contracts.SessionRecord // 会话初始元数据快照（构造时会拷贝一份由 Actor 独占维护）
	Harness           contracts.HarnessSession // 关联的 Harness 执行会话；允许为 nil（此时 Turn/Steer/FollowUp 返回前置条件失败）
	Store             contracts.Store          // SQLite 持久化接口；为 nil 时仅更新内存状态与环形缓冲
	Approvals         *ApprovalBroker          // 跨端审批仲裁器；为 nil 时 ResolveApproval 返回前置条件失败
	NoticeBus         *NoticeBus               // 全局通知总线；为 nil 时跳过全局会话及审批通知广播
	DaemonEpoch       string                   // 当前守护进程启动纪元标识
	HeartbeatInterval time.Duration            // WatchSession 流心跳周期；小于等于 0 时采用 [DefaultSessionHeartbeatInterval]
	SubscriberBufSize int                      // 单个订阅者的帧缓冲容量；小于等于 0 时采用 [SessionSubscriberQueueSize]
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

	store     contracts.Store          // SQLite 持久化契约
	approvals *ApprovalBroker          // 工具审批仲裁器
	noticeBus *NoticeBus               // 全局通知总线
	harness   contracts.HarnessSession // 底层执行引擎会话驱动

	session contracts.SessionRecord       // 当前会话元数据与累计使用量状态（仅由 Actor 主循环 goroutine 独占读写）
	idemp   *idempotencyTable             // 最近客户端指令的幂等确认表（仅由 Actor 主循环读写）
	ring    *frameRing                    // 近期有序输出帧环形缓存（仅由 Actor 主循环读写）
	subs    map[uint64]*sessionSubscriber // 当前活跃的流订阅者集合（仅由 Actor 主循环读写）
	acc     turnAccumulator               // 当前回合流式内容块归并器（仅由 Actor 主循环读写）

	nextSubID atomic.Uint64 // 递增生成订阅者标识的原子计数器

	cmdCh         chan commandEnvelope          // 客户端控制指令串行邮箱
	attachCh      chan attachRequest            // 订阅附着请求通道
	detachCh      chan detachRequest            // 订阅注销通知通道
	harnessEvents chan contracts.CanonicalEvent // 桥接自 Harness 的规范事件通道
	stopCh        chan struct{}                 // 触发 Actor 主循环退出的停止信号
	doneCh        chan struct{}                 // Actor 主循环彻底退出后的完成信号
	stopOnce      sync.Once                     // 保证 stopCh 仅关闭一次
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

	actor := &SessionActor{
		sessionID:         rec.SessionID,
		daemonEpoch:       cfg.DaemonEpoch,
		heartbeatInterval: hb,
		subscriberBufSize: subBuf,
		store:             cfg.Store,
		approvals:         cfg.Approvals,
		noticeBus:         cfg.NoticeBus,
		harness:           cfg.Harness,
		session:           rec,
		idemp:             newIdempotencyTable(IdempotencyTableCapacity),
		ring:              newFrameRing(FrameRingCapacity),
		subs:              make(map[uint64]*sessionSubscriber),
		cmdCh:             make(chan commandEnvelope, 64),
		attachCh:          make(chan attachRequest, 32),
		detachCh:          make(chan detachRequest, 32),
		harnessEvents:     make(chan contracts.CanonicalEvent, 256),
		stopCh:            make(chan struct{}),
		doneCh:            make(chan struct{}),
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

// ==============================
// 私有 Actor 主循环与扇出持久化
// ==============================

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
