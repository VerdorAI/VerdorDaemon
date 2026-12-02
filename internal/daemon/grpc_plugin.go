package daemon

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PluginServer adapts preview.Service to corev1.PluginServiceServer.
type PluginServer struct {
	corev1.UnimplementedPluginServiceServer
	handler *preview.GRPCHandler
}

// NewPluginServer constructs a PluginServer backed by svc.
func NewPluginServer(svc *preview.Service) *PluginServer {
	var h *preview.GRPCHandler
	if svc != nil {
		h = preview.NewGRPCHandler(svc)
	}
	return &PluginServer{handler: h}
}

// PreviewLink delegates URL resolution to the preview service handler.
func (s *PluginServer) PreviewLink(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, error) {
	if s.handler == nil {
		return nil, status.Error(codes.Unavailable, "plugin preview service unavailable")
	}
	return s.handler.PreviewLink(ctx, req)
}
