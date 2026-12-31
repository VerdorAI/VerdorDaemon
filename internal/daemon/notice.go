package daemon

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 通知总线的心跳间隔、单订阅者队列容量与历史窗口上限。
const (
	defaultNoticeHeartbeatInterval = 15 * time.Second // WatchNotices 节点级独立保活心跳默认周期（依据 design/0094）
	noticeSubscriberQueueSize      = 256              // 单个订阅者的有界通知队列容量
	noticeHistoryCapacity          = 512              // 内存中保留用于按 after_notice_id 重放的最近通知条数
)

// ==============================
// 导出通知总线与发布接口
// ==============================

// NoticeBus 承载守护进程全局轻量事件通知与节点级独立保活心跳源（NoticeService.WatchNotices，依据 design/0094）。
//
// 总线维护最近 512 条历史通知与单调递增的 notice_id，支持订阅者按 after_notice_id 断线重放，
// 并在每条订阅流建连后立即下发首帧 [corev1.NoticeHeartbeat] 且默认按 15 秒周期持续发送心跳。
// 每个活跃流独享一个容量为 256 的有界通道与单写者发送循环；若订阅者消费过慢导致队列溢出，
// 仅向该订阅者发散溢出信号并返回 [codes.ResourceExhausted]，不阻塞其他订阅者。
type NoticeBus struct {
	corev1.UnimplementedNoticeServiceServer

	daemonEpoch       string        // 当前守护进程启动纪元标识
	heartbeatInterval time.Duration // 定期发送心跳帧的时间间隔

	nextSubID atomic.Uint64 // 递增生成订阅者唯一 ID 的原子计数器

	mu      sync.RWMutex                 // 保护历史缓冲、序列号、关闭态与订阅者映射表的读写锁
	nextID  uint64                       // 下一个待分配的单调递增 notice_id
	history []*corev1.NoticeFrame        // 环形截断保存的近期通知帧历史列表
	subs    map[uint64]*noticeSubscriber // 当前活跃的流订阅者集合
	closed  bool                         // 标记总线是否已关闭
	closeCh chan struct{}                // 总线关闭时广播退出的信号通道
	hook    func(*corev1.NoticeFrame)    // 可选：每帧广播后同步触发的进程内脱敏观测钩子（如 PluginEventRouter）
}

// SetPublishHook 注册进程内轻量观测钩子，在每次广播完成后以脱敏方式桥接至插件事件路由器。
func (b *NoticeBus) SetPublishHook(fn func(*corev1.NoticeFrame)) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.hook = fn
	b.mu.Unlock()
}

// NewNoticeBus 创建并初始化绑定 daemonEpoch 的 [NoticeBus] 实例，作为节点级独立保活心跳源（依据 design/0094）。
//
// 当 heartbeatInterval 小于等于 0 时，默认回退为 15 秒，用于支撑各端节点级保活监控并满足服务端
// KeepaliveEnforcementPolicy 的 10 秒最小间隔约束。
func NewNoticeBus(daemonEpoch string, heartbeatInterval time.Duration) *NoticeBus {
	if heartbeatInterval <= 0 {
		heartbeatInterval = defaultNoticeHeartbeatInterval
	}
	return &NoticeBus{
		daemonEpoch:       daemonEpoch,
		heartbeatInterval: heartbeatInterval,
		history:           make([]*corev1.NoticeFrame, 0, noticeHistoryCapacity),
		subs:              make(map[uint64]*noticeSubscriber),
		closeCh:           make(chan struct{}),
	}
}

// Close 幂等地关闭通知总线，并唤醒所有活跃的 WatchNotices 流干净退出。
func (b *NoticeBus) Close() {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.closeCh)
	}
	b.mu.Unlock()
}

// Publish 为支持的通知载荷分配单调递增的 notice_id、追加进近期历史窗口，
// 并以非阻塞方式扇出到全部活跃的 WatchNotices 订阅者。
//
// 若总线已关闭或 payload 类型不受支持，返回 nil。
func (b *NoticeBus) Publish(payload any) *corev1.NoticeFrame {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.nextID++
	frame := &corev1.NoticeFrame{
		NoticeId:        b.nextID,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	switch p := payload.(type) {
	case *corev1.SessionChangedNotice:
		frame.Payload = &corev1.NoticeFrame_SessionChanged{SessionChanged: p}
	case *corev1.ApprovalPendingNotice:
		frame.Payload = &corev1.NoticeFrame_ApprovalPending{ApprovalPending: p}
	case *corev1.ApprovalResolvedNotice:
		frame.Payload = &corev1.NoticeFrame_ApprovalResolved{ApprovalResolved: p}
	case *corev1.BackgroundTaskNotice:
		frame.Payload = &corev1.NoticeFrame_BackgroundTask{BackgroundTask: p}
	case *corev1.DaemonStatusNotice:
		frame.Payload = &corev1.NoticeFrame_DaemonStatus{DaemonStatus: p}
	case *corev1.PluginStateChangedNotice:
		frame.Payload = &corev1.NoticeFrame_PluginStateChanged{PluginStateChanged: p}
	case *corev1.PluginUiEffectNotice:
		frame.Payload = &corev1.NoticeFrame_PluginUiEffect{PluginUiEffect: p}
	case *corev1.PluginViewPatchedNotice:
		frame.Payload = &corev1.NoticeFrame_PluginViewPatched{PluginViewPatched: p}
	case *corev1.WorkspaceFsChangedNotice:
		frame.Payload = &corev1.NoticeFrame_WorkspaceFsChanged{WorkspaceFsChanged: p}
	case *corev1.RepoDescriptionNotice:
		frame.Payload = &corev1.NoticeFrame_RepoDescription{RepoDescription: p}
	case *corev1.ProjectTopologyChangedNotice:
		frame.Payload = &corev1.NoticeFrame_ProjectTopologyChanged{ProjectTopologyChanged: p}
	case *corev1.SubSessionChangedNotice:
		frame.Payload = &corev1.NoticeFrame_SubSessionChanged{SubSessionChanged: p}
	case *corev1.DaemonUpdateNotice:
		frame.Payload = &corev1.NoticeFrame_DaemonUpdate{DaemonUpdate: p}
	case *corev1.RepoRenameProposalNotice:
		frame.Payload = &corev1.NoticeFrame_RepoRenameProposal{RepoRenameProposal: p}
	case *corev1.QuotaThresholdNotice:
		frame.Payload = &corev1.NoticeFrame_QuotaThreshold{QuotaThreshold: p}
	case *corev1.ConfigChangedNotice:
		frame.Payload = &corev1.NoticeFrame_ConfigChanged{ConfigChanged: p}
	case *corev1.BrowserControlStateNotice:
		frame.Payload = &corev1.NoticeFrame_BrowserControlState{BrowserControlState: p}
	case *corev1.ComputerControlStateNotice:
		frame.Payload = &corev1.NoticeFrame_ComputerControlState{ComputerControlState: p}
	case *corev1.PluginActionApprovalNotice:
		frame.Payload = &corev1.NoticeFrame_PluginActionApproval{PluginActionApproval: p}
	case *corev1.HarnessCatalogChangedNotice:
		frame.Payload = &corev1.NoticeFrame_HarnessCatalogChanged{HarnessCatalogChanged: p}
	case *corev1.RepoLibraryChangedNotice:
		frame.Payload = &corev1.NoticeFrame_RepoLibraryChanged{RepoLibraryChanged: p}
	case *corev1.SessionRightSideChangedNotice:
		frame.Payload = &corev1.NoticeFrame_SessionRightSideChanged{SessionRightSideChanged: p}
	case *corev1.AutomationChangedNotice:
		frame.Payload = &corev1.NoticeFrame_AutomationChanged{AutomationChanged: p}
	case *corev1.ArtifactChangedNotice:
		frame.Payload = &corev1.NoticeFrame_ArtifactChanged{ArtifactChanged: p}
	case *corev1.DirectEndpointsChangedNotice:
		frame.Payload = &corev1.NoticeFrame_DirectEndpointsChanged{DirectEndpointsChanged: p}
	case *corev1.PluginWindowCommandNotice:
		frame.Payload = &corev1.NoticeFrame_PluginWindowCommand{PluginWindowCommand: p}
	case *corev1.TempCloneProgressNotice:
		frame.Payload = &corev1.NoticeFrame_TempCloneProgress{TempCloneProgress: p}
	case *corev1.WorktreeDiscoveredNotice:
		frame.Payload = &corev1.NoticeFrame_WorktreeDiscovered{WorktreeDiscovered: p}
	case *corev1.NoticeHeartbeat:
		frame.Payload = &corev1.NoticeFrame_Heartbeat{Heartbeat: p}
	default:
		b.mu.Unlock()
		return nil
	}

	if len(b.history) >= noticeHistoryCapacity {
		copy(b.history, b.history[1:])
		b.history[len(b.history)-1] = frame
	} else {
		b.history = append(b.history, frame)
	}

	subs := make([]*noticeSubscriber, 0, len(b.subs))
	for _, sub := range b.subs {
		subs = append(subs, sub)
	}
	hook := b.hook
	b.mu.Unlock()

	if hook != nil {
		hook(frame)
	}

	for _, sub := range subs {
		if sub.closed.Load() {
			continue
		}
		select {
		case sub.ch <- frame:
		default:
			sub.signalOverflow()
		}
	}
	return frame
}

// PublishSessionChanged 广播会话生命周期或回合状态变更通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishSessionChanged(n *corev1.SessionChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishSessionRightSideChanged 广播会话 Right Side 状态变更通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishSessionRightSideChanged(n *corev1.SessionRightSideChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishAutomationChanged 广播自动化计划或运行状态变更轻量通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishAutomationChanged(n *corev1.AutomationChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishArtifactChanged 广播产物版本、已读水位或评论变更轻量通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishArtifactChanged(n *corev1.ArtifactChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishDirectEndpointsChanged 广播宿主机直连候选端点与叶证书指纹变更通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishDirectEndpointsChanged(n *corev1.DirectEndpointsChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishApprovalPending 广播新增待审批工具调用通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishApprovalPending(n *corev1.ApprovalPendingNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishApprovalResolved 广播工具审批已被裁决的通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishApprovalResolved(n *corev1.ApprovalResolvedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishBackgroundTask 广播后台 PTY 任务状态通知（实现 [background.NoticePublisher] 接口）；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishBackgroundTask(n *corev1.BackgroundTaskNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishDaemonStatus 广播守护进程运行状态与诊断级别通知；b 为 nil 时忽略。
func (b *NoticeBus) PublishDaemonStatus(level, msg string) {
	b.PublishDaemonStatusWithReason(level, msg, "", nil)
}

// PublishDaemonStatusWithReason 广播携带结构化错误原因码与白名单元数据的守护进程状态通知；b 为 nil 时忽略。
func (b *NoticeBus) PublishDaemonStatusWithReason(level, msg string, reason contracts.ErrorReason, meta map[string]string) {
	if b == nil {
		return
	}
	b.Publish(&corev1.DaemonStatusNotice{
		DaemonEpoch:   b.daemonEpoch,
		Level:         level,
		Message:       msg,
		ErrorReason:   strings.TrimSpace(string(reason)),
		ErrorMetadata: redact.SanitizeErrorMetadata(meta),
	})
}

// PublishDaemonStatusError 从错误对象自动提取结构化原因码与脱敏元数据并广播守护进程状态通知。
func (b *NoticeBus) PublishDaemonStatusError(level, fallbackMsg string, err error) {
	if b == nil {
		return
	}
	reason, meta := rpcerr.ExtractErrorReason(err)
	msg := strings.TrimSpace(fallbackMsg)
	if msg == "" && err != nil {
		msg = redact.SanitizeFallbackDetail(err.Error())
	}
	b.PublishDaemonStatusWithReason(level, msg, reason, meta)
}

// PublishConfigChanged 广播配置、模型提供商或 MCP 等全局配置变更通知（BUG 0112）。
func (b *NoticeBus) PublishConfigChanged(scope string, revision uint64) {
	if b == nil {
		return
	}
	if scope == "" {
		scope = "all"
	}
	b.Publish(&corev1.ConfigChangedNotice{
		Scope:    scope,
		Revision: revision,
	})
}

// PublishHarnessCatalogChanged 广播引擎鉴权、托管安装/卸载或自定义 ACP 配置变更通知（BUG 0112）。
func (b *NoticeBus) PublishHarnessCatalogChanged(providerID, action string) {
	b.PublishHarnessAccountCatalogChanged(providerID, "", action)
}

// PublishHarnessAccountCatalogChanged 广播带可选账号维度的引擎目录或认证变更通知（design/0068）。
func (b *NoticeBus) PublishHarnessAccountCatalogChanged(providerID, accountID, action string) {
	if b == nil {
		return
	}
	b.Publish(&corev1.HarnessCatalogChangedNotice{
		ProviderId: providerID,
		AccountId:  accountID,
		Action:     action,
	})
}

// PublishRepoLibraryChanged 广播项目库白名单注册、重命名、更新或移出变更通知（BUG 0112）。
func (b *NoticeBus) PublishRepoLibraryChanged(repoID, action string) {
	if b == nil {
		return
	}
	b.Publish(&corev1.RepoLibraryChangedNotice{
		RepoId: repoID,
		Action: action,
	})
}

// PublishPluginStateChanged 广播插件启用或信任状态变更通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishPluginStateChanged(n *corev1.PluginStateChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishComputerControlState 广播脱敏后的本机 Computer Use 租约状态迁移通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishComputerControlState(n *corev1.ComputerControlStateNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishPluginUiEffect 广播插件触发的客户端界面反馈效果（如提示气泡）；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishPluginUiEffect(n *corev1.PluginUiEffectNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishPluginViewPatched 广播插件视图局部增量更新通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishPluginViewPatched(n *corev1.PluginViewPatchedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishPluginActionApproval 广播插件宿主受控写操作审批单创建或决议通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishPluginActionApproval(n *corev1.PluginActionApprovalNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishPluginWindowCommand 广播插件通过 host.window@v1 发起的独立窗口与悬浮表面调度指令（design/0091）；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishPluginWindowCommand(n *corev1.PluginWindowCommandNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishWorkspaceFsChanged 广播工作区目录和 Git 状态失效通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishWorkspaceFsChanged(n *corev1.WorkspaceFsChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishProjectTopologyChanged 广播虚拟项目挂载拓扑、Worktree 热切或项目删除通知；b 为 nil 时忽略。
func (b *NoticeBus) PublishProjectTopologyChanged(
	projectID, action, mountID, mountAlias, activeTargetPath, activeWorktreeBranch, layoutMode string,
	isWorktree ...bool,
) {
	wt := false
	if len(isWorktree) > 0 {
		wt = isWorktree[0]
	}
	b.PublishProjectTopologyChangedWithMeta(
		projectID,
		action,
		mountID,
		mountAlias,
		activeTargetPath,
		activeWorktreeBranch,
		layoutMode,
		wt,
		"",
		"",
	)
}

// PublishProjectTopologyChangedWithMeta 广播携带挂载形态（mount_kind）与脱敏远端地址（remote_url）的
// 虚拟项目拓扑变更通知（design/0105）；b 为 nil 时忽略。
func (b *NoticeBus) PublishProjectTopologyChangedWithMeta(
	projectID, action, mountID, mountAlias, activeTargetPath, activeWorktreeBranch, layoutMode string,
	isWorktree bool,
	mountKind, remoteURL string,
) {
	if b == nil {
		return
	}
	b.Publish(&corev1.ProjectTopologyChangedNotice{
		ProjectId:            projectID,
		Action:               action,
		MountId:              mountID,
		MountAlias:           mountAlias,
		ActiveTargetPath:     activeTargetPath,
		ActiveWorktreeBranch: activeWorktreeBranch,
		LayoutMode:           layoutMode,
		IsWorktree:           isWorktree,
		MountKind:            mountKind,
		RemoteUrl:            remoteURL,
	})
}

// PublishTempCloneProgress 广播远端 Git 临时克隆阶段进度通知（design/0105）；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishTempCloneProgress(n *corev1.TempCloneProgressNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishWorktreeDiscovered 广播基于已挂载主项目新发现的 Git Worktree 候选或自动挂入结果通知（design/0105）；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishWorktreeDiscovered(n *corev1.WorktreeDiscoveredNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishSubSessionChanged 广播单层派生子会话的创建、状态迁移、联动扩权、中止或删除通知；b 或 n 为 nil 时忽略。
func (b *NoticeBus) PublishSubSessionChanged(n *corev1.SubSessionChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishDaemonUpdate 广播守护进程软件更新阶段进展通知（如 DOWNLOADING / RESTARTING）；b 为 nil 时忽略。
func (b *NoticeBus) PublishDaemonUpdate(
	epoch string,
	stage corev1.DaemonUpdateStage,
	targetVersion string,
	triggeredByClientID string,
	message string,
) {
	if b == nil {
		return
	}
	if epoch == "" {
		epoch = b.daemonEpoch
	}
	b.Publish(&corev1.DaemonUpdateNotice{
		DaemonEpoch:         epoch,
		Stage:               stage,
		TargetVersion:       targetVersion,
		TriggeredByClientId: triggeredByClientID,
		Message:             message,
	})
}

// WatchNotices 实现 [corev1.NoticeServiceServer] 流式订阅接口，以单写者循环推送节点级保活心跳、重放历史与实时通知（依据 design/0094）。
//
// 建连后立即下发首帧 [corev1.NoticeHeartbeat] 并按配置周期（默认 15 秒）持续保活；若请求携带大于 0 的 after_notice_id，
// 将重放内存中保留的后续通知并通过水位线去重。若总线已关闭返回 [codes.Unavailable]；
// 若慢消费者队列溢出，则返回 [codes.ResourceExhausted]。
func (b *NoticeBus) WatchNotices(req *corev1.WatchNoticesRequest, stream corev1.NoticeService_WatchNoticesServer) error {
	var (
		afterID       uint64
		expectedEpoch string
	)
	if req != nil {
		afterID = req.GetAfterNoticeId()
		expectedEpoch = strings.TrimSpace(req.GetExpectedDaemonEpoch())
	}

	sub := &noticeSubscriber{
		id:         b.nextSubID.Add(1),
		ch:         make(chan *corev1.NoticeFrame, noticeSubscriberQueueSize),
		overflowed: make(chan struct{}),
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return status.Error(codes.Unavailable, "daemon shutting down")
	}
	var earliestID uint64
	if len(b.history) > 0 {
		earliestID = b.history[0].GetNoticeId()
	}
	latestID := b.nextID
	var (
		hasGap    bool
		gapReason string
	)
	if expectedEpoch != "" && expectedEpoch != b.daemonEpoch {
		hasGap = true
		gapReason = "daemon_epoch changed; full domain resync required"
	} else if afterID > 0 {
		if afterID > latestID {
			hasGap = true
			gapReason = "requested after_notice_id exceeds latest notice_id"
		} else if earliestID > 0 && afterID+1 < earliestID {
			hasGap = true
			gapReason = "requested after_notice_id predates retained notice history"
		}
	}
	var replay []*corev1.NoticeFrame
	if afterID > 0 && !hasGap {
		for _, f := range b.history {
			if f.GetNoticeId() > afterID {
				replay = append(replay, f)
			}
		}
	}
	replayWatermark := uint64(0)
	if len(replay) > 0 {
		replayWatermark = replay[len(replay)-1].GetNoticeId()
	} else if hasGap {
		replayWatermark = latestID
	}
	recovery := &corev1.StreamRecoveryInfo{
		DaemonEpoch:          b.daemonEpoch,
		EarliestAvailableSeq: earliestID,
		LatestSeq:            latestID,
		ReplayComplete:       !hasGap,
		SnapshotRequired:     hasGap,
	}
	b.subs[sub.id] = sub
	b.mu.Unlock()

	defer func() {
		sub.closed.Store(true)
		b.mu.Lock()
		delete(b.subs, sub.id)
		b.mu.Unlock()
	}()

	nowMs := time.Now().UnixMilli()
	// 建连后立即发送首帧心跳并附带权威 StreamRecoveryInfo。
	if err := stream.Send(&corev1.NoticeFrame{
		NoticeId:        0,
		TimestampUnixMs: nowMs,
		Payload: &corev1.NoticeFrame_Heartbeat{
			Heartbeat: &corev1.NoticeHeartbeat{
				DaemonEpoch: b.daemonEpoch,
				Recovery:    recovery,
			},
		},
	}); err != nil {
		return normalizeStreamError(stream.Context(), err)
	}

	// BUG 0109: 当历史缓冲截断或 daemon_epoch 变化时显式下发 NoticeGapEvent 触发客户端全量域刷新。
	if hasGap {
		if err := stream.Send(&corev1.NoticeFrame{
			NoticeId:        0,
			TimestampUnixMs: nowMs,
			Payload: &corev1.NoticeFrame_NoticeGap{
				NoticeGap: &corev1.NoticeGapEvent{
					RequestedAfterNoticeId:    afterID,
					EarliestAvailableNoticeId: earliestID,
					LatestNoticeId:            latestID,
					Reason:                    gapReason,
					RequiredResyncDomains:     []string{"sessions", "approvals", "projects", "plugins", "config", "harnesses"},
					Recovery:                  recovery,
				},
			},
		}); err != nil {
			return normalizeStreamError(stream.Context(), err)
		}
	}

	ctx := stream.Context()
	for _, f := range replay {
		if err := stream.Send(f); err != nil {
			return normalizeStreamError(ctx, err)
		}
	}

	ticker := time.NewTicker(b.heartbeatInterval)
	defer ticker.Stop()

	for {
		// 优先响应队列溢出与流取消信号，避免积压帧延后断路处理。
		select {
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		case <-b.closeCh:
			return nil
		case <-sub.overflowed:
			return status.Error(codes.ResourceExhausted, "notice subscriber buffer overflow")
		default:
		}

		select {
		case <-ctx.Done():
			return mapDomainError(ctx.Err())
		case <-b.closeCh:
			return nil
		case <-sub.overflowed:
			return status.Error(codes.ResourceExhausted, "notice subscriber buffer overflow")
		case frame := <-sub.ch:
			if replayWatermark > 0 && frame.GetNoticeId() > 0 && frame.GetNoticeId() <= replayWatermark {
				continue
			}
			if err := stream.Send(frame); err != nil {
				return normalizeStreamError(ctx, err)
			}
		case <-ticker.C:
			if err := stream.Send(&corev1.NoticeFrame{
				NoticeId:        0,
				TimestampUnixMs: time.Now().UnixMilli(),
				Payload: &corev1.NoticeFrame_Heartbeat{
					Heartbeat: &corev1.NoticeHeartbeat{DaemonEpoch: b.daemonEpoch},
				},
			}); err != nil {
				return normalizeStreamError(ctx, err)
			}
		}
	}
}

// ==============================
// 私有订阅者与溢出信号
// ==============================

type noticeSubscriber struct {
	id         uint64                   // 订阅者唯一标识
	ch         chan *corev1.NoticeFrame // 面向单个 WatchNotices 协程的有界通知帧通道
	overflowed chan struct{}            // 慢消费者队列溢出时关闭的通知通道
	closed     atomic.Bool              // 标记订阅流是否已退出清理
	ovfOnce    sync.Once                // 保证 overflowed 通道仅关闭一次
}

func (s *noticeSubscriber) signalOverflow() {
	s.ovfOnce.Do(func() {
		close(s.overflowed)
	})
}
