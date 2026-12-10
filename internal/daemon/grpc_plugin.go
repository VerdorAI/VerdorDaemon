package daemon

import (
	"context"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UnifiedBrowserServer 抽象 Daemon 统一内置浏览器（verdor-browser）向 [PluginServer] 暴露的 RPC 子集。
type UnifiedBrowserServer interface {
	GetBrowserRuntimeStatus(ctx context.Context, req *corev1.GetBrowserRuntimeStatusRequest) (*corev1.GetBrowserRuntimeStatusResponse, error)
	InstallManagedBrowserRuntime(req *corev1.InstallManagedBrowserRuntimeRequest, stream grpc.ServerStreamingServer[corev1.InstallManagedBrowserRuntimeResponse]) error
	BrowserOpenTab(ctx context.Context, req *corev1.BrowserOpenTabRequest) (*corev1.BrowserOpenTabResponse, error)
	BrowserNavigate(ctx context.Context, req *corev1.BrowserNavigateRequest) (*corev1.BrowserNavigateResponse, error)
	BrowserControl(ctx context.Context, req *corev1.BrowserControlRequest) (*corev1.BrowserControlResponse, error)
	BrowserDispatchInput(ctx context.Context, req *corev1.BrowserDispatchInputRequest) (*corev1.BrowserDispatchInputResponse, error)
	BrowserWatchTab(req *corev1.BrowserWatchTabRequest, stream grpc.ServerStreamingServer[corev1.BrowserWatchTabResponse]) error
	BrowserListTabs(ctx context.Context, req *corev1.BrowserListTabsRequest) (*corev1.BrowserListTabsResponse, error)
	BrowserImportCookies(ctx context.Context, req *corev1.BrowserImportCookiesRequest) (*corev1.BrowserImportCookiesResponse, error)
}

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
	// ScanLocalExternalPlugins 只读扫描本机 Claude Code 与 Codex 插件缓存。
	ScanLocalExternalPlugins(ctx context.Context, req *corev1.ScanLocalExternalPluginsRequest) (*corev1.ScanLocalExternalPluginsResponse, error)
	// InspectExternalPlugin 探测外部插件/市场并构建兼容性与权限预览报告。
	InspectExternalPlugin(ctx context.Context, req *corev1.InspectExternalPluginRequest) (*corev1.InspectExternalPluginResponse, error)
	// InstallExternalPlugin 转换并原子安装外部插件至全局插件目录。
	InstallExternalPlugin(ctx context.Context, req *corev1.InstallExternalPluginRequest) (*corev1.InstallExternalPluginResponse, error)
	// UpdateImportedPlugin 检查或执行已导入外部插件的版本更新。
	UpdateImportedPlugin(ctx context.Context, req *corev1.UpdateImportedPluginRequest) (*corev1.UpdateImportedPluginResponse, error)
	// UninstallPlugin 停止并移除已安装的全局插件。
	UninstallPlugin(ctx context.Context, req *corev1.UninstallPluginRequest) (*corev1.UninstallPluginResponse, error)
}

// PluginServer 将 [preview.Service]、[PluginRuntimeServer] 与 [UnifiedBrowserServer] 适配为 [corev1.PluginServiceServer]。
type PluginServer struct {
	corev1.UnimplementedPluginServiceServer
	handler *preview.GRPCHandler // 链接预览 gRPC 处理器；为 nil 时 PreviewLink 返回 Unavailable
	runtime PluginRuntimeServer  // 插件框架运行时处理器；为 nil 时插件管理调用降级或返回 Unimplemented
	browser UnifiedBrowserServer // Daemon 统一内置浏览器处理器；为 nil 时返回 Unimplemented
}

// NewPluginServer 构造仅包含链接预览能力的 [PluginServer] 实例。
func NewPluginServer(svc *preview.Service) *PluginServer {
	return NewPluginServerWithRuntime(svc, nil)
}

// NewPluginServerWithRuntime 构造同时绑定链接预览服务 svc 与插件运行时 rt 的 [PluginServer] 实例。
func NewPluginServerWithRuntime(svc *preview.Service, rt PluginRuntimeServer) *PluginServer {
	return NewPluginServerFull(svc, rt, nil)
}

// NewPluginServerFull 构造同时绑定链接预览、插件运行时与统一内置浏览器处理器的 [PluginServer] 实例。
func NewPluginServerFull(svc *preview.Service, rt PluginRuntimeServer, br UnifiedBrowserServer) *PluginServer {
	var h *preview.GRPCHandler
	if svc != nil {
		h = preview.NewGRPCHandler(svc)
	}
	return &PluginServer{handler: h, runtime: rt, browser: br}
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

// ScanLocalExternalPlugins 只读扫描本机 Claude Code 与 Codex 插件缓存。
func (s *PluginServer) ScanLocalExternalPlugins(ctx context.Context, req *corev1.ScanLocalExternalPluginsRequest) (*corev1.ScanLocalExternalPluginsResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.ScanLocalExternalPlugins(ctx, req)
}

// InspectExternalPlugin 探测外部插件或市场目录并返回兼容预审报告。
func (s *PluginServer) InspectExternalPlugin(ctx context.Context, req *corev1.InspectExternalPluginRequest) (*corev1.InspectExternalPluginResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.InspectExternalPlugin(ctx, req)
}

// InstallExternalPlugin 转换并原子安装外部插件至守护进程全局插件目录。
func (s *PluginServer) InstallExternalPlugin(ctx context.Context, req *corev1.InstallExternalPluginRequest) (*corev1.InstallExternalPluginResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.InstallExternalPlugin(ctx, req)
}

// UpdateImportedPlugin 检查或执行已导入外部插件的版本更新。
func (s *PluginServer) UpdateImportedPlugin(ctx context.Context, req *corev1.UpdateImportedPluginRequest) (*corev1.UpdateImportedPluginResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.UpdateImportedPlugin(ctx, req)
}

// UninstallPlugin 停止并删除全局插件目录。
func (s *PluginServer) UninstallPlugin(ctx context.Context, req *corev1.UninstallPluginRequest) (*corev1.UninstallPluginResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	return s.runtime.UninstallPlugin(ctx, req)
}

// GetBrowserRuntimeStatus 返回宿主机四级浏览器内核探测状态。
func (s *PluginServer) GetBrowserRuntimeStatus(ctx context.Context, req *corev1.GetBrowserRuntimeStatusRequest) (*corev1.GetBrowserRuntimeStatusResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.GetBrowserRuntimeStatus(ctx, req)
}

// InstallManagedBrowserRuntime 流式按需下载并校验托管浏览器内核。
func (s *PluginServer) InstallManagedBrowserRuntime(req *corev1.InstallManagedBrowserRuntimeRequest, stream grpc.ServerStreamingServer[corev1.InstallManagedBrowserRuntimeResponse]) error {
	if s.browser == nil {
		return status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.InstallManagedBrowserRuntime(req, stream)
}

// BrowserOpenTab 在统一 Daemon 浏览器中新建或复用标签页。
func (s *PluginServer) BrowserOpenTab(ctx context.Context, req *corev1.BrowserOpenTabRequest) (*corev1.BrowserOpenTabResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.BrowserOpenTab(ctx, req)
}

// BrowserNavigate 将指定统一浏览器标签页导航至目标 HTTP/HTTPS URL。
func (s *PluginServer) BrowserNavigate(ctx context.Context, req *corev1.BrowserNavigateRequest) (*corev1.BrowserNavigateResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.BrowserNavigate(ctx, req)
}

// BrowserControl 执行后退、前进、刷新、视口调整、关闭或清 Cookie 控制动作。
func (s *PluginServer) BrowserControl(ctx context.Context, req *corev1.BrowserControlRequest) (*corev1.BrowserControlResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.BrowserControl(ctx, req)
}

// BrowserDispatchInput 将前端交互输入事件转发至统一浏览器标签页。
func (s *PluginServer) BrowserDispatchInput(ctx context.Context, req *corev1.BrowserDispatchInputRequest) (*corev1.BrowserDispatchInputResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.BrowserDispatchInput(ctx, req)
}

// BrowserWatchTab 持续推送标签页导航状态与实时画面帧。
func (s *PluginServer) BrowserWatchTab(req *corev1.BrowserWatchTabRequest, stream grpc.ServerStreamingServer[corev1.BrowserWatchTabResponse]) error {
	if s.browser == nil {
		return status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.BrowserWatchTab(req, stream)
}

// BrowserListTabs 返回当前打开的全部统一浏览器标签页。
func (s *PluginServer) BrowserListTabs(ctx context.Context, req *corev1.BrowserListTabsRequest) (*corev1.BrowserListTabsResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.BrowserListTabs(ctx, req)
}

// BrowserImportCookies 承接旧版桌面分区 Cookie 的一次性迁移导入。
func (s *PluginServer) BrowserImportCookies(ctx context.Context, req *corev1.BrowserImportCookiesRequest) (*corev1.BrowserImportCookiesResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "unified browser runtime unavailable")
	}
	return s.browser.BrowserImportCookies(ctx, req)
}
