package daemon

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PluginRuntimeServer defines the plugin framework RPC subset delegated by PluginServer.
type PluginRuntimeServer interface {
	ListPlugins(ctx context.Context, req *corev1.ListPluginsRequest) (*corev1.ListPluginsResponse, error)
	SetPluginTrust(ctx context.Context, req *corev1.SetPluginTrustRequest) (*corev1.SetPluginTrustResponse, error)
	ReadPluginAsset(ctx context.Context, req *corev1.ReadPluginAssetRequest) (*corev1.ReadPluginAssetResponse, error)
	GetPluginView(ctx context.Context, req *corev1.GetPluginViewRequest) (*corev1.GetPluginViewResponse, error)
	InvokePluginAction(ctx context.Context, req *corev1.InvokePluginActionRequest) (*corev1.InvokePluginActionResponse, error)
	RenderPluginTui(ctx context.Context, req *corev1.RenderPluginTuiRequest) (*corev1.RenderPluginTuiResponse, error)
	ListPluginBoardStatus(ctx context.Context, req *corev1.ListPluginBoardStatusRequest) (*corev1.ListPluginBoardStatusResponse, error)
}

// PluginServer adapts preview.Service and PluginRuntimeServer to corev1.PluginServiceServer.
type PluginServer struct {
	corev1.UnimplementedPluginServiceServer
	handler *preview.GRPCHandler
	runtime PluginRuntimeServer
}

// NewPluginServer constructs a PluginServer backed by preview svc only.
func NewPluginServer(svc *preview.Service) *PluginServer {
	return NewPluginServerWithRuntime(svc, nil)
}

// NewPluginServerWithRuntime constructs a PluginServer backed by preview svc and plugin broker runtime.
func NewPluginServerWithRuntime(svc *preview.Service, rt PluginRuntimeServer) *PluginServer {
	var h *preview.GRPCHandler
	if svc != nil {
		h = preview.NewGRPCHandler(svc)
	}
	return &PluginServer{handler: h, runtime: rt}
}

// PreviewLink delegates URL resolution to the preview service handler.
func (s *PluginServer) PreviewLink(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, error) {
	if s.handler == nil {
		return nil, status.Error(codes.Unavailable, "plugin preview service unavailable")
	}
	return s.handler.PreviewLink(ctx, req)
}

func (s *PluginServer) ListPlugins(ctx context.Context, req *corev1.ListPluginsRequest) (*corev1.ListPluginsResponse, error) {
	if s.runtime == nil {
		return &corev1.ListPluginsResponse{PluginsEnabled: false}, nil
	}
	return s.runtime.ListPlugins(ctx, req)
}

func (s *PluginServer) SetPluginTrust(ctx context.Context, req *corev1.SetPluginTrustRequest) (*corev1.SetPluginTrustResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.SetPluginTrust(ctx, req)
}

func (s *PluginServer) ReadPluginAsset(ctx context.Context, req *corev1.ReadPluginAssetRequest) (*corev1.ReadPluginAssetResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.ReadPluginAsset(ctx, req)
}

func (s *PluginServer) GetPluginView(ctx context.Context, req *corev1.GetPluginViewRequest) (*corev1.GetPluginViewResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.GetPluginView(ctx, req)
}

func (s *PluginServer) InvokePluginAction(ctx context.Context, req *corev1.InvokePluginActionRequest) (*corev1.InvokePluginActionResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.InvokePluginAction(ctx, req)
}

func (s *PluginServer) RenderPluginTui(ctx context.Context, req *corev1.RenderPluginTuiRequest) (*corev1.RenderPluginTuiResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.RenderPluginTui(ctx, req)
}

func (s *PluginServer) ListPluginBoardStatus(ctx context.Context, req *corev1.ListPluginBoardStatusRequest) (*corev1.ListPluginBoardStatusResponse, error) {
	if s.runtime == nil {
		return &corev1.ListPluginBoardStatusResponse{}, nil
	}
	return s.runtime.ListPluginBoardStatus(ctx, req)
}
