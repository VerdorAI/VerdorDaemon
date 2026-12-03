package daemon

import (
	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NoticeServer 将 [NoticeBus] 适配为 [corev1.NoticeServiceServer]。
type NoticeServer struct {
	corev1.UnimplementedNoticeServiceServer
	bus *NoticeBus // 底层全局事件通知总线
}

// NewNoticeServer 构造委托给 bus 的 [NoticeServer] 实例。
func NewNoticeServer(bus *NoticeBus) *NoticeServer {
	return &NoticeServer{bus: bus}
}

// WatchNotices 持续向订阅流推送守护进程全局通知与保活心跳。
//
// 当底层 bus 为 nil 时返回 [codes.Unavailable]。
func (s *NoticeServer) WatchNotices(req *corev1.WatchNoticesRequest, stream corev1.NoticeService_WatchNoticesServer) error {
	if s.bus == nil {
		return status.Error(codes.Unavailable, "notice bus unavailable")
	}
	return s.bus.WatchNotices(req, stream)
}
