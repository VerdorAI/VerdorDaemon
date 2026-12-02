package daemon

import (
	"sync"
	"sync/atomic"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultNoticeHeartbeatInterval = 25 * time.Second
	noticeSubscriberQueueSize      = 256
	noticeHistoryCapacity          = 512
)

type noticeSubscriber struct {
	id         uint64
	ch         chan *corev1.NoticeFrame
	overflowed chan struct{}
	closed     atomic.Bool
	ovfOnce    sync.Once
}

func (s *noticeSubscriber) signalOverflow() {
	s.ovfOnce.Do(func() {
		close(s.overflowed)
	})
}

// NoticeBus hosts daemon-wide lightweight notifications (NoticeService.WatchNotices).
// Each stream gets a bounded 256-frame channel drained by its own single-writer loop.
type NoticeBus struct {
	corev1.UnimplementedNoticeServiceServer

	daemonEpoch       string
	heartbeatInterval time.Duration

	nextSubID atomic.Uint64

	mu      sync.RWMutex
	nextID  uint64
	history []*corev1.NoticeFrame
	subs    map[uint64]*noticeSubscriber
	closed  bool
	closeCh chan struct{}
}

// NewNoticeBus constructs a NoticeBus.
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

// Close closes the NoticeBus and terminates all active WatchNotices streams cleanly.
func (b *NoticeBus) Close() {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.closeCh)
	}
	b.mu.Unlock()
}

// Publish assigns a monotonic notice_id, appends to recent history, and fans out
// non-blockingly to all WatchNotices subscribers.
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
	b.mu.Unlock()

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

// PublishSessionChanged broadcasts a SessionChangedNotice.
func (b *NoticeBus) PublishSessionChanged(n *corev1.SessionChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishApprovalPending broadcasts an ApprovalPendingNotice.
func (b *NoticeBus) PublishApprovalPending(n *corev1.ApprovalPendingNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishApprovalResolved broadcasts an ApprovalResolvedNotice.
func (b *NoticeBus) PublishApprovalResolved(n *corev1.ApprovalResolvedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishBackgroundTask broadcasts a BackgroundTaskNotice (implements background.NoticePublisher).
func (b *NoticeBus) PublishBackgroundTask(n *corev1.BackgroundTaskNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishDaemonStatus broadcasts a DaemonStatusNotice.
func (b *NoticeBus) PublishDaemonStatus(level, msg string) {
	if b == nil {
		return
	}
	b.Publish(&corev1.DaemonStatusNotice{
		DaemonEpoch: b.daemonEpoch,
		Level:       level,
		Message:     msg,
	})
}

// PublishPluginStateChanged broadcasts a PluginStateChangedNotice.
func (b *NoticeBus) PublishPluginStateChanged(n *corev1.PluginStateChangedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishPluginUiEffect broadcasts a PluginUiEffectNotice.
func (b *NoticeBus) PublishPluginUiEffect(n *corev1.PluginUiEffectNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// PublishPluginViewPatched broadcasts a PluginViewPatchedNotice.
func (b *NoticeBus) PublishPluginViewPatched(n *corev1.PluginViewPatchedNotice) {
	if b != nil && n != nil {
		b.Publish(n)
	}
}

// WatchNotices implements corev1.NoticeServiceServer using a single-writer send loop.
func (b *NoticeBus) WatchNotices(req *corev1.WatchNoticesRequest, stream corev1.NoticeService_WatchNoticesServer) error {
	var afterID uint64
	if req != nil {
		afterID = req.GetAfterNoticeId()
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
	var replay []*corev1.NoticeFrame
	if afterID > 0 {
		for _, f := range b.history {
			if f.GetNoticeId() > afterID {
				replay = append(replay, f)
			}
		}
	}
	replayWatermark := uint64(0)
	if len(replay) > 0 {
		replayWatermark = replay[len(replay)-1].GetNoticeId()
	}
	b.subs[sub.id] = sub
	b.mu.Unlock()

	defer func() {
		sub.closed.Store(true)
		b.mu.Lock()
		delete(b.subs, sub.id)
		b.mu.Unlock()
	}()

	// Send initial heartbeat to establish stream liveness immediately.
	if err := stream.Send(&corev1.NoticeFrame{
		NoticeId:        0,
		TimestampUnixMs: time.Now().UnixMilli(),
		Payload: &corev1.NoticeFrame_Heartbeat{
			Heartbeat: &corev1.NoticeHeartbeat{DaemonEpoch: b.daemonEpoch},
		},
	}); err != nil {
		return err
	}

	for _, f := range replay {
		if err := stream.Send(f); err != nil {
			return err
		}
	}

	ticker := time.NewTicker(b.heartbeatInterval)
	defer ticker.Stop()

	ctx := stream.Context()
	for {
		// Prioritize overflow and cancellation checks before draining queued notices.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.closeCh:
			return nil
		case <-sub.overflowed:
			return status.Error(codes.ResourceExhausted, "notice subscriber buffer overflow")
		default:
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.closeCh:
			return nil
		case <-sub.overflowed:
			return status.Error(codes.ResourceExhausted, "notice subscriber buffer overflow")
		case frame := <-sub.ch:
			if replayWatermark > 0 && frame.GetNoticeId() > 0 && frame.GetNoticeId() <= replayWatermark {
				continue
			}
			if err := stream.Send(frame); err != nil {
				return err
			}
		case <-ticker.C:
			if err := stream.Send(&corev1.NoticeFrame{
				NoticeId:        0,
				TimestampUnixMs: time.Now().UnixMilli(),
				Payload: &corev1.NoticeFrame_Heartbeat{
					Heartbeat: &corev1.NoticeHeartbeat{DaemonEpoch: b.daemonEpoch},
				},
			}); err != nil {
				return err
			}
		}
	}
}
