package daemon

import (
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 编译期契约断言：确保 CallbackBus 实现纯内存插件工具实时进度广播接口（design/0097）。
var _ contracts.PluginToolProgressPublisher = (*CallbackBus)(nil)

// 回调总线默认心跳周期与单订阅者有界队列容量。
const (
	defaultCallbackHeartbeatInterval = 25 * time.Second // SubscribeCallbacks 流默认应用层心跳周期
	callbackSubscriberQueueSize      = 128              // 单个回调订阅者的有界瞬时帧队列容量（满载时丢弃最旧瞬时帧）
)

// ==============================
// 导出瞬时回调总线与发布接口
// ==============================

// CallbackBus 承载守护进程到客户端的纯内存、零持久化长连接回调流（CallbackService.SubscribeCallbacks）。
//
// 与 [NoticeBus] 和 [SessionActor] 的持久化事件流严格解耦：
//   - 不写 SQLite，不消耗 WatchSession 序列号，不保留历史回放窗口；
//   - 按 session_id 与 topic 白名单在内存中轻量过滤扇出；
//   - 当某个订阅者消费偏慢导致队列满载时，仅丢弃该订阅者队列中最旧的瞬时帧并投递最新帧，
//     绝不阻塞生产者，也不因瞬时 UI 补充帧断开长连接。
type CallbackBus struct {
	corev1.UnimplementedCallbackServiceServer

	daemonEpoch       string        // 当前守护进程启动纪元标识
	heartbeatInterval time.Duration // 定期发送心跳帧的时间间隔

	nextSubID atomic.Uint64 // 递增生成订阅者唯一 ID 的原子计数器

	mu      sync.RWMutex                   // 保护序列号、关闭态与订阅者集合的读写锁
	nextID  uint64                         // 单调递增的 callback_id
	subs    map[uint64]*callbackSubscriber // 当前活跃的回调流订阅者集合
	closed  bool                           // 标记总线是否已关闭
	closeCh chan struct{}                  // 总线关闭时广播退出的信号通道
}

// NewCallbackBus 创建并初始化绑定 daemonEpoch 的 [CallbackBus] 实例。
// 当 heartbeatInterval 小于等于 0 时，默认回退为 25 秒。
func NewCallbackBus(daemonEpoch string, heartbeatInterval time.Duration) *CallbackBus {
	if heartbeatInterval <= 0 {
		heartbeatInterval = defaultCallbackHeartbeatInterval
	}
	return &CallbackBus{
		daemonEpoch:       daemonEpoch,
		heartbeatInterval: heartbeatInterval,
		subs:              make(map[uint64]*callbackSubscriber),
		closeCh:           make(chan struct{}),
	}
}

// Close 幂等地关闭回调总线，并通知所有活跃的 SubscribeCallbacks 流优雅退出。
func (b *CallbackBus) Close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.closeCh)
	}
	b.mu.Unlock()
}

// PublishToolEditProgress 向匹配的活跃回调订阅者扇出一条长耗时文件编辑进度帧。
// b 或 cb 为 nil、或总线已关闭时返回 nil。
func (b *CallbackBus) PublishToolEditProgress(
	sessionID, turnID string,
	timestampUnixMs int64,
	cb *corev1.ToolEditProgressCallback,
) *corev1.CallbackFrame {
	if b == nil || cb == nil {
		return nil
	}
	if timestampUnixMs <= 0 {
		timestampUnixMs = time.Now().UnixMilli()
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.nextID++
	frame := &corev1.CallbackFrame{
		CallbackId:      b.nextID,
		TimestampUnixMs: timestampUnixMs,
		SessionId:       sessionID,
		TurnId:          turnID,
		Topic:           corev1.CallbackTopic_CALLBACK_TOPIC_TOOL_EDIT_PROGRESS,
		Payload: &corev1.CallbackFrame_ToolEditProgress{
			ToolEditProgress: cb,
		},
	}
	targets := make([]*callbackSubscriber, 0, len(b.subs))
	for _, sub := range b.subs {
		if sub.matches(sessionID, frame.Topic) {
			targets = append(targets, sub)
		}
	}
	b.mu.Unlock()

	for _, sub := range targets {
		sub.enqueueDropOldest(frame)
	}
	return frame
}

// HasWorkspaceDiffSubscribers 判断当前是否存在至少一个会接收指定工作区 Diff 增量回调的活跃订阅者。
// 用于工作区监听层短路昂贵的单文件 Diff 预计算，确保无订阅端时零后台开销（BUG 0127）。
func (b *CallbackBus) HasWorkspaceDiffSubscribers(workspaceRoot string) bool {
	if b == nil {
		return false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || len(b.subs) == 0 {
		return false
	}
	for _, sub := range b.subs {
		if sub.matchesWorkspace(workspaceRoot, corev1.CallbackTopic_CALLBACK_TOPIC_WORKSPACE_DIFF_CHANGED) {
			return true
		}
	}
	return false
}

// PublishWorkspaceDiffChanged 向匹配的活跃回调订阅者扇出一条工作区文件与 Diff 增量变更帧（BUG 0127）。
// b 或 cb 为 nil、或总线已关闭时返回 nil。
func (b *CallbackBus) PublishWorkspaceDiffChanged(
	workspaceRoot string,
	timestampUnixMs int64,
	cb *corev1.WorkspaceDiffChangedCallback,
) *corev1.CallbackFrame {
	if b == nil || cb == nil {
		return nil
	}
	root := strings.TrimSpace(workspaceRoot)
	if root == "" {
		root = strings.TrimSpace(cb.GetWorkspaceRoot())
	}
	if root == "" {
		return nil
	}
	if timestampUnixMs <= 0 {
		timestampUnixMs = time.Now().UnixMilli()
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.nextID++
	frame := &corev1.CallbackFrame{
		CallbackId:      b.nextID,
		TimestampUnixMs: timestampUnixMs,
		Topic:           corev1.CallbackTopic_CALLBACK_TOPIC_WORKSPACE_DIFF_CHANGED,
		Payload: &corev1.CallbackFrame_WorkspaceDiffChanged{
			WorkspaceDiffChanged: cb,
		},
	}
	targets := make([]*callbackSubscriber, 0, len(b.subs))
	for _, sub := range b.subs {
		if sub.matchesWorkspace(root, frame.Topic) {
			targets = append(targets, sub)
		}
	}
	b.mu.Unlock()

	for _, sub := range targets {
		sub.enqueueDropOldest(frame)
	}
	return frame
}

// HasPluginToolProgressSubscribers 判断当前是否存在至少一个匹配的活跃回调流订阅者（design/0097）。
// 当 sessionID 为空或总线已关闭时立即返回 false，杜绝无会话归属进度向全局订阅流串流。
func (b *CallbackBus) HasPluginToolProgressSubscribers(sessionID, pluginID string) bool {
	if b == nil {
		return false
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return false
	}
	pid := strings.TrimSpace(pluginID)

	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed || len(b.subs) == 0 {
		return false
	}
	for _, sub := range b.subs {
		if sub.matchesPluginProgress(sid, pid) {
			return true
		}
	}
	return false
}

// PublishPluginToolProgress 向匹配的活跃回调订阅者扇出一条脱敏后的插件工具实时进度帧（design/0097）。
// 当 b 或 cb 为 nil、sessionID 为空、总线已关闭或无匹配订阅者时零分配返回 0；
// 返回本次成功入队的订阅端数，满载队列采取丢旧保新策略，绝不阻塞调用方。
func (b *CallbackBus) PublishPluginToolProgress(
	sessionID, turnID string,
	timestampUnixMs int64,
	cb *corev1.PluginToolProgressCallback,
) uint32 {
	if b == nil || cb == nil {
		return 0
	}
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return 0
	}
	pid := strings.TrimSpace(cb.GetPluginId())
	if timestampUnixMs <= 0 {
		timestampUnixMs = time.Now().UnixMilli()
	}

	b.mu.Lock()
	if b.closed || len(b.subs) == 0 {
		b.mu.Unlock()
		return 0
	}
	targets := make([]*callbackSubscriber, 0, len(b.subs))
	for _, sub := range b.subs {
		if sub.matchesPluginProgress(sid, pid) {
			targets = append(targets, sub)
		}
	}
	if len(targets) == 0 {
		b.mu.Unlock()
		return 0
	}
	b.nextID++
	frame := &corev1.CallbackFrame{
		CallbackId:      b.nextID,
		TimestampUnixMs: timestampUnixMs,
		SessionId:       sid,
		TurnId:          strings.TrimSpace(turnID),
		Topic:           corev1.CallbackTopic_CALLBACK_TOPIC_PLUGIN_TOOL_PROGRESS,
		Payload: &corev1.CallbackFrame_PluginToolProgress{
			PluginToolProgress: cb,
		},
	}
	b.mu.Unlock()

	var delivered uint32
	for _, sub := range targets {
		if sub.enqueueDropOldest(frame) {
			delivered++
		}
	}
	return delivered
}

// SubscribeCallbacks 实现 [corev1.CallbackServiceServer] 服务端长流订阅接口。
//
// 建连后立即下发首帧心跳确认通道就绪，随后按 req.session_id、req.topics、req.workspace_roots 与 req.plugin_ids 过滤并实时推送回调帧。
func (b *CallbackBus) SubscribeCallbacks(
	req *corev1.SubscribeCallbacksRequest,
	stream corev1.CallbackService_SubscribeCallbacksServer,
) error {
	var (
		sessionFilter   string
		topicAllow      map[corev1.CallbackTopic]struct{}
		workspaceFilter map[string]struct{}
		pluginFilter    map[string]struct{}
	)
	if req != nil {
		sessionFilter = strings.TrimSpace(req.GetSessionId())
		for _, t := range req.GetTopics() {
			if t == corev1.CallbackTopic_CALLBACK_TOPIC_UNSPECIFIED {
				continue
			}
			if topicAllow == nil {
				topicAllow = make(map[corev1.CallbackTopic]struct{}, len(req.GetTopics()))
			}
			topicAllow[t] = struct{}{}
		}
		for _, rawRoot := range req.GetWorkspaceRoots() {
			cleaned := strings.TrimSpace(rawRoot)
			if cleaned == "" {
				continue
			}
			cleaned = filepath.Clean(cleaned)
			if workspaceFilter == nil {
				workspaceFilter = make(map[string]struct{}, len(req.GetWorkspaceRoots()))
			}
			workspaceFilter[cleaned] = struct{}{}
		}
		for _, rawPID := range req.GetPluginIds() {
			pid := strings.TrimSpace(rawPID)
			if pid == "" {
				continue
			}
			if pluginFilter == nil {
				pluginFilter = make(map[string]struct{}, len(req.GetPluginIds()))
			}
			pluginFilter[pid] = struct{}{}
		}
	}

	sub := &callbackSubscriber{
		id:              b.nextSubID.Add(1),
		sessionFilter:   sessionFilter,
		topicAllow:      topicAllow,
		workspaceFilter: workspaceFilter,
		pluginFilter:    pluginFilter,
		ch:              make(chan *corev1.CallbackFrame, callbackSubscriberQueueSize),
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return status.Error(codes.Unavailable, "daemon shutting down")
	}
	b.subs[sub.id] = sub
	b.mu.Unlock()

	defer func() {
		sub.closed.Store(true)
		b.mu.Lock()
		delete(b.subs, sub.id)
		b.mu.Unlock()
	}()

	ctx := stream.Context()
	// 首帧立即下发心跳确认回调通道就绪。
	if err := stream.Send(&corev1.CallbackFrame{
		CallbackId:      0,
		TimestampUnixMs: time.Now().UnixMilli(),
		Topic:           corev1.CallbackTopic_CALLBACK_TOPIC_UNSPECIFIED,
		Payload: &corev1.CallbackFrame_Heartbeat{
			Heartbeat: &corev1.CallbackHeartbeat{DaemonEpoch: b.daemonEpoch},
		},
	}); err != nil {
		return normalizeStreamError(ctx, err)
	}

	ticker := time.NewTicker(b.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		case <-b.closeCh:
			return nil
		case frame := <-sub.ch:
			if err := stream.Send(frame); err != nil {
				return normalizeStreamError(ctx, err)
			}
		case <-ticker.C:
			if err := stream.Send(&corev1.CallbackFrame{
				CallbackId:      0,
				TimestampUnixMs: time.Now().UnixMilli(),
				Topic:           corev1.CallbackTopic_CALLBACK_TOPIC_UNSPECIFIED,
				Payload: &corev1.CallbackFrame_Heartbeat{
					Heartbeat: &corev1.CallbackHeartbeat{DaemonEpoch: b.daemonEpoch},
				},
			}); err != nil {
				return normalizeStreamError(ctx, err)
			}
		}
	}
}

// ==============================
// 私有回调订阅者与背压丢旧队列
// ==============================

type callbackSubscriber struct {
	id              uint64
	sessionFilter   string
	topicAllow      map[corev1.CallbackTopic]struct{}
	workspaceFilter map[string]struct{}
	pluginFilter    map[string]struct{}
	ch              chan *corev1.CallbackFrame
	closed          atomic.Bool
}

func (s *callbackSubscriber) matches(sessionID string, topic corev1.CallbackTopic) bool {
	if s.closed.Load() {
		return false
	}
	if s.sessionFilter != "" && s.sessionFilter != sessionID {
		return false
	}
	if len(s.topicAllow) > 0 {
		if _, ok := s.topicAllow[topic]; !ok {
			return false
		}
	}
	return true
}

func (s *callbackSubscriber) matchesPluginProgress(sessionID, pluginID string) bool {
	if s.closed.Load() || sessionID == "" {
		return false
	}
	if s.sessionFilter != "" && s.sessionFilter != sessionID {
		return false
	}
	if len(s.topicAllow) > 0 {
		if _, ok := s.topicAllow[corev1.CallbackTopic_CALLBACK_TOPIC_PLUGIN_TOOL_PROGRESS]; !ok {
			return false
		}
	}
	if len(s.pluginFilter) > 0 {
		if pluginID == "" {
			return false
		}
		if _, ok := s.pluginFilter[pluginID]; !ok {
			return false
		}
	}
	return true
}

func (s *callbackSubscriber) matchesWorkspace(workspaceRoot string, topic corev1.CallbackTopic) bool {
	if s.closed.Load() {
		return false
	}
	if len(s.topicAllow) > 0 {
		if _, ok := s.topicAllow[topic]; !ok {
			return false
		}
	} else if s.sessionFilter != "" && len(s.workspaceFilter) == 0 {
		// 仅绑定单一会话且未显式订阅工作区 Diff 主题的流，不混入全局工作区变更帧。
		return false
	}
	if len(s.workspaceFilter) > 0 {
		cleanRoot := strings.TrimSpace(workspaceRoot)
		if cleanRoot == "" {
			return false
		}
		if _, ok := s.workspaceFilter[filepath.Clean(cleanRoot)]; !ok {
			return false
		}
	}
	return true
}

func (s *callbackSubscriber) enqueueDropOldest(frame *corev1.CallbackFrame) bool {
	if s.closed.Load() {
		return false
	}
	select {
	case s.ch <- frame:
		return true
	default:
	}
	// 瞬时回调通道满载时丢弃最旧帧并尝试推入最新帧，保障前端始终拿到最新进度且不断流。
	select {
	case <-s.ch:
	default:
	}
	select {
	case s.ch <- frame:
		return true
	default:
		return false
	}
}
