package preview

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GRPCHandler adapts *Service to corev1.PluginServiceServer.
type GRPCHandler struct {
	corev1.UnimplementedPluginServiceServer
	service *Service
}

// NewGRPCHandler constructs a corev1.PluginServiceServer backed by svc.
func NewGRPCHandler(svc *Service) *GRPCHandler {
	return &GRPCHandler{service: svc}
}

// PreviewLink resolves a URL into a unified LinkCard response.
func (h *GRPCHandler) PreviewLink(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, error) {
	if h.service == nil {
		return nil, status.Error(codes.Unavailable, "preview service unavailable")
	}
	return h.service.PreviewLink(ctx, req)
}
