package daemon

import (
	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CallbackServer 将 [CallbackBus] 适配为 [corev1.CallbackServiceServer]。
type CallbackServer struct {
	corev1.UnimplementedCallbackServiceServer
	bus *CallbackBus // 底层纯内存瞬时回调总线
}

// NewCallbackServer 构造委托给 bus 的 [CallbackServer] 实例。
func NewCallbackServer(bus *CallbackBus) *CallbackServer {
	return &CallbackServer{bus: bus}
}

// SubscribeCallbacks 持续向客户端推送守护进程瞬时回调补充事件与保活心跳。
// 当底层 bus 为 nil 时返回 [codes.Unavailable]。
func (s *CallbackServer) SubscribeCallbacks(
	req *corev1.SubscribeCallbacksRequest,
	stream corev1.CallbackService_SubscribeCallbacksServer,
) error {
	if s.bus == nil {
		return status.Error(codes.Unavailable, "callback bus unavailable")
	}
	return s.bus.SubscribeCallbacks(req, stream)
}
