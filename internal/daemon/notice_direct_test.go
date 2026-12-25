package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc/metadata"
)

type captureNoticeStream struct {
	ctx    context.Context
	frames chan *corev1.NoticeFrame
}

func (s *captureNoticeStream) Send(frame *corev1.NoticeFrame) error {
	s.frames <- frame
	return nil
}
func (s *captureNoticeStream) SetHeader(metadata.MD) error  { return nil }
func (s *captureNoticeStream) SendHeader(metadata.MD) error { return nil }
func (s *captureNoticeStream) SetTrailer(metadata.MD)       {}
func (s *captureNoticeStream) Context() context.Context     { return s.ctx }
func (s *captureNoticeStream) SendMsg(any) error            { return nil }
func (s *captureNoticeStream) RecvMsg(any) error            { return nil }

func TestNoticeBusPublishesDirectEndpointsChangedNotice(t *testing.T) {
	t.Parallel()

	bus := NewNoticeBus("epoch-direct-notice", time.Hour)
	defer bus.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &captureNoticeStream{
		ctx:    ctx,
		frames: make(chan *corev1.NoticeFrame, 8),
	}

	done := make(chan error, 1)
	go func() {
		done <- bus.WatchNotices(&corev1.WatchNoticesRequest{}, stream)
	}()

	// 先消费首帧心跳。
	select {
	case first := <-stream.frames:
		if first.GetHeartbeat() == nil {
			t.Fatalf("expected initial heartbeat frame, got %+v", first)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial heartbeat")
	}

	payload := &corev1.DirectEndpointsChangedNotice{
		DirectEndpoints: []*corev1.DirectEndpointInfo{
			{Kind: "lan", Addr: "192.168.1.50:54321"},
			{Kind: "tailscale", Addr: "100.64.12.34:54321"},
		},
		CertSha256:    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		UpdatedUnixMs: 1760000000999,
	}
	published := bus.Publish(payload)
	if published == nil || published.GetNoticeId() != 1 || published.GetDirectEndpointsChanged() == nil {
		t.Fatalf("expected NoticeBus.Publish to register DirectEndpointsChangedNotice, got %+v", published)
	}

	select {
	case frame := <-stream.frames:
		got := frame.GetDirectEndpointsChanged()
		if got == nil {
			t.Fatalf("expected DirectEndpointsChanged frame, got %+v", frame)
		}
		if frame.GetNoticeId() != 1 || got.GetCertSha256() != payload.CertSha256 || len(got.GetDirectEndpoints()) != 2 {
			t.Fatalf("unexpected DirectEndpointsChanged payload: %+v", got)
		}
		if got.GetDirectEndpoints()[0].GetAddr() != "192.168.1.50:54321" {
			t.Fatalf("unexpected first endpoint: %+v", got.GetDirectEndpoints()[0])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DirectEndpointsChangedNotice frame")
	}

	cancel()
	<-done
}
