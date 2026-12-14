package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc"
)

type bug0109NoticeStream struct {
	grpc.ServerStream
	ctx context.Context
	ch  chan *corev1.NoticeFrame
}

func (s *bug0109NoticeStream) Context() context.Context { return s.ctx }
func (s *bug0109NoticeStream) Send(frame *corev1.NoticeFrame) error {
	select {
	case s.ch <- frame:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestBug0109_NoticeBusEmitsNoticeGapOnTruncatedHistoryAndEpochChange(t *testing.T) {
	bus := NewNoticeBus("epoch-v2", 10*time.Second)
	defer bus.Close()

	// 写入超过 noticeHistoryCapacity(512) 条通知，触发环形历史截断
	for i := 0; i < noticeHistoryCapacity+20; i++ {
		bus.PublishSessionChanged(&corev1.SessionChangedNotice{
			SessionId: "s-1",
			Action:    "updated",
		})
	}

	// 1. 携带已被截断的旧 after_notice_id=1 重连，必须收到 snapshot_required=true 与 NoticeGapEvent
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	st1 := &bug0109NoticeStream{ctx: ctx1, ch: make(chan *corev1.NoticeFrame, 16)}
	go func() {
		_ = bus.WatchNotices(&corev1.WatchNoticesRequest{AfterNoticeId: 1}, st1)
	}()

	hb1 := <-st1.ch
	if hb1.GetHeartbeat() == nil || !hb1.GetHeartbeat().GetRecovery().GetSnapshotRequired() {
		t.Fatalf("expected heartbeat with snapshot_required=true, got %+v", hb1)
	}
	gap1 := <-st1.ch
	if gap1.GetNoticeGap() == nil || len(gap1.GetNoticeGap().GetRequiredResyncDomains()) == 0 {
		t.Fatalf("expected NoticeGapEvent with resync domains, got %+v", gap1)
	}

	// 2. 携带过期 expected_daemon_epoch 重连，也必须收到 NoticeGapEvent
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	st2 := &bug0109NoticeStream{ctx: ctx2, ch: make(chan *corev1.NoticeFrame, 16)}
	go func() {
		_ = bus.WatchNotices(&corev1.WatchNoticesRequest{
			AfterNoticeId:       uint64(noticeHistoryCapacity + 20),
			ExpectedDaemonEpoch: "epoch-v1",
		}, st2)
	}()

	hb2 := <-st2.ch
	if hb2.GetHeartbeat() == nil || !hb2.GetHeartbeat().GetRecovery().GetSnapshotRequired() {
		t.Fatalf("expected epoch-mismatch heartbeat with snapshot_required=true, got %+v", hb2)
	}
	gap2 := <-st2.ch
	if gap2.GetNoticeGap() == nil {
		t.Fatalf("expected NoticeGapEvent on epoch mismatch, got %+v", gap2)
	}
}
