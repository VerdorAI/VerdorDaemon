package daemon

import (
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NoticeServer wraps NoticeBus to implement corev1.NoticeServiceServer.
type NoticeServer struct {
	corev1.UnimplementedNoticeServiceServer
	bus *NoticeBus
}

// NewNoticeServer constructs a NoticeServer delegating to bus.
func NewNoticeServer(bus *NoticeBus) *NoticeServer {
	return &NoticeServer{bus: bus}
}

// WatchNotices streams daemon-wide notifications and heartbeats.
func (s *NoticeServer) WatchNotices(req *corev1.WatchNoticesRequest, stream corev1.NoticeService_WatchNoticesServer) error {
	if s.bus == nil {
		return status.Error(codes.Unavailable, "notice bus unavailable")
	}
	return s.bus.WatchNotices(req, stream)
}
