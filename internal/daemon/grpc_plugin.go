package daemon

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/preview"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PluginRuntimeServer 抽象插件框架委托给 [PluginServer] 暴露的 gRPC 方法子集。
type PluginRuntimeServer interface {
	// ListPlugins 列举已发现的插件及其启用、信任与权限状态。
	ListPlugins(ctx context.Context, req *corev1.ListPluginsRequest) (*corev1.ListPluginsResponse, error)
	// SetPluginTrust 更新指定插件的信任及启用状态。
	SetPluginTrust(ctx context.Context, req *corev1.SetPluginTrustRequest) (*corev1.SetPluginTrustResponse, error)
	// ReadPluginAsset 读取已信任插件导出的受控静态资源。
	ReadPluginAsset(ctx context.Context, req *corev1.ReadPluginAssetRequest) (*corev1.ReadPluginAssetResponse, error)
	// GetPluginView 获取插件声明的交互视图模型与初始状态。
	GetPluginView(ctx context.Context, req *corev1.GetPluginViewRequest) (*corev1.GetPluginViewResponse, error)
	// InvokePluginAction 触发插件视图或扩展动作回调。
	InvokePluginAction(ctx context.Context, req *corev1.InvokePluginActionRequest) (*corev1.InvokePluginActionResponse, error)
	// RenderPluginTui 为终端客户端渲染插件 TUI 视图帧。
	RenderPluginTui(ctx context.Context, req *corev1.RenderPluginTuiRequest) (*corev1.RenderPluginTuiResponse, error)
	// ListPluginBoardStatus 返回面向状态面板展示的插件摘要指标。
	ListPluginBoardStatus(ctx context.Context, req *corev1.ListPluginBoardStatusRequest) (*corev1.ListPluginBoardStatusResponse, error)
}

// PluginServer 将 [preview.Service] 与 [PluginRuntimeServer] 适配为 [corev1.PluginServiceServer]。
type PluginServer struct {
	corev1.UnimplementedPluginServiceServer
	handler *preview.GRPCHandler // 链接预览 gRPC 处理器；为 nil 时 PreviewLink 返回 Unavailable
	runtime PluginRuntimeServer  // 插件框架运行时处理器；为 nil 时插件管理调用降级或返回 Unimplemented
}

// NewPluginServer 构造仅包含链接预览能力的 [PluginServer] 实例。
func NewPluginServer(svc *preview.Service) *PluginServer {
	return NewPluginServerWithRuntime(svc, nil)
}

// NewPluginServerWithRuntime 构造同时绑定链接预览服务 svc 与插件运行时 rt 的 [PluginServer] 实例。
func NewPluginServerWithRuntime(svc *preview.Service, rt PluginRuntimeServer) *PluginServer {
	var h *preview.GRPCHandler
	if svc != nil {
		h = preview.NewGRPCHandler(svc)
	}
	return &PluginServer{handler: h, runtime: rt}
}

// PreviewLink 解析并返回链接预览卡片；当预览服务未配置时返回 [codes.Unavailable]。
func (s *PluginServer) PreviewLink(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, error) {
	if s.handler == nil {
		return nil, status.Error(codes.Unavailable, "plugin preview service unavailable")
	}
	return s.handler.PreviewLink(ctx, req)
}

// ListPlugins 返回插件清单；当插件运行时未配置时返回 PluginsEnabled=false 的空列表。
func (s *PluginServer) ListPlugins(ctx context.Context, req *corev1.ListPluginsRequest) (*corev1.ListPluginsResponse, error) {
	if s.runtime == nil {
		return &corev1.ListPluginsResponse{PluginsEnabled: false}, nil
	}
	return s.runtime.ListPlugins(ctx, req)
}

// SetPluginTrust 设置插件信任状态；当插件运行时未配置时返回 [codes.Unimplemented]。
func (s *PluginServer) SetPluginTrust(ctx context.Context, req *corev1.SetPluginTrustRequest) (*corev1.SetPluginTrustResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.SetPluginTrust(ctx, req)
}

// ReadPluginAsset 读取插件受控资源；当插件运行时未配置时返回 [codes.Unimplemented]。
func (s *PluginServer) ReadPluginAsset(ctx context.Context, req *corev1.ReadPluginAssetRequest) (*corev1.ReadPluginAssetResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.ReadPluginAsset(ctx, req)
}

// GetPluginView 获取插件 UI 视图声明；当插件运行时未配置时返回 [codes.Unimplemented]。
func (s *PluginServer) GetPluginView(ctx context.Context, req *corev1.GetPluginViewRequest) (*corev1.GetPluginViewResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.GetPluginView(ctx, req)
}

// InvokePluginAction 执行插件动作；当插件运行时未配置时返回 [codes.Unimplemented]。
func (s *PluginServer) InvokePluginAction(ctx context.Context, req *corev1.InvokePluginActionRequest) (*corev1.InvokePluginActionResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.InvokePluginAction(ctx, req)
}

// RenderPluginTui 渲染插件 TUI 面板；当插件运行时未配置时返回 [codes.Unimplemented]。
func (s *PluginServer) RenderPluginTui(ctx context.Context, req *corev1.RenderPluginTuiRequest) (*corev1.RenderPluginTuiResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.RenderPluginTui(ctx, req)
}

// ListPluginBoardStatus 列举插件状态栏摘要；当插件运行时未配置时返回空响应。
func (s *PluginServer) ListPluginBoardStatus(ctx context.Context, req *corev1.ListPluginBoardStatusRequest) (*corev1.ListPluginBoardStatusResponse, error) {
	if s.runtime == nil {
		return &corev1.ListPluginBoardStatusResponse{}, nil
	}
	return s.runtime.ListPluginBoardStatus(ctx, req)
}
