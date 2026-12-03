package preview

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出 gRPC 链接预览处理器
// ==============================

// GRPCHandler 将 [*Service] 适配为 [corev1.PluginServiceServer] 的链接预览服务实现。
type GRPCHandler struct {
	corev1.UnimplementedPluginServiceServer // 嵌入默认未实现桩以保障前向兼容

	service *Service // 底层链接预览编排服务，为 nil 时返回 Unavailable
}

// NewGRPCHandler 构造由 svc 驱动的 [GRPCHandler] 实例。
func NewGRPCHandler(svc *Service) *GRPCHandler {
	return &GRPCHandler{service: svc}
}

// PreviewLink 解析并返回统一结构的链接预览卡片响应；若底层服务未配置则返回 [codes.Unavailable]。
func (h *GRPCHandler) PreviewLink(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, error) {
	if h.service == nil {
		return nil, status.Error(codes.Unavailable, "preview service unavailable")
	}
	return h.service.PreviewLink(ctx, req)
}
