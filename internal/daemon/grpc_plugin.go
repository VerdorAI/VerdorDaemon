package daemon

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/preview"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出 PluginService 扩展契约与 gRPC 适配器
// ==============================

// BrowserCookieSyncServer 抽象 Daemon 共享 Cookie Store 向 [PluginServer] 暴露的同步 RPC。
type BrowserCookieSyncServer interface {
	// BrowserImportCookies 将桌面内置浏览器按域名导出的 Cookie 快照写入受管共享 Cookie Store。
	BrowserImportCookies(ctx context.Context, req *corev1.BrowserImportCookiesRequest) (*corev1.BrowserImportCookiesResponse, error)
}

// PluginApprovalServer 抽象宿主独立插件动作审批屏障向 [PluginServer] 暴露的 RPC（design/0014 §7.1.4）。
type PluginApprovalServer interface {
	// ListPendingPluginApprovals 列举当前挂起等待人工裁决的插件宿主写操作审批单。
	ListPendingPluginApprovals(ctx context.Context, req *corev1.ListPendingPluginApprovalsRequest) (*corev1.ListPendingPluginApprovalsResponse, error)
	// ResolvePluginApproval 提交用户对指定插件宿主动作审批单的批准或拒绝决议。
	ResolvePluginApproval(ctx context.Context, req *corev1.ResolvePluginApprovalRequest) (*corev1.ResolvePluginApprovalResponse, error)
}

// PluginInteractiveServer 抽象协议级零新 UI 骨架交互扩展（command.slash@v1 / context.mention@v1 / git.commit_message@v1）。
type PluginInteractiveServer interface {
	// ListPluginSlashCommands 汇总已启用插件注册的命名空间斜杠命令清单。
	ListPluginSlashCommands(ctx context.Context, req *corev1.ListPluginSlashCommandsRequest) (*corev1.ListPluginSlashCommandsResponse, error)
	// InvokePluginSlashCommand 调用指定已启用插件注册的命名空间斜杠命令。
	InvokePluginSlashCommand(ctx context.Context, req *corev1.InvokePluginSlashCommandRequest) (*corev1.InvokePluginSlashCommandResponse, error)
	// CompletePluginMention 按输入前缀汇总已启用插件提供的 @-Mention 补全候选项。
	CompletePluginMention(ctx context.Context, req *corev1.CompletePluginMentionRequest) (*corev1.CompletePluginMentionResponse, error)
	// ResolvePluginMention 展开用户选中的插件 @-Mention 为可预览与插入的上下文内容。
	ResolvePluginMention(ctx context.Context, req *corev1.ResolvePluginMentionRequest) (*corev1.ResolvePluginMentionResponse, error)
	// SuggestPluginCommitMessage 调用支持提交说明生成的插件基于当前变更生成提交草稿。
	SuggestPluginCommitMessage(ctx context.Context, req *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error)
}

// PluginBundleFileServer 抽象已安装插件包内文档只读预览向 [PluginServer] 暴露的可选 RPC。
type PluginBundleFileServer interface {
	// ReadPluginBundleFile 在沙盒内安全只读读取已安装插件包中的文档文件内容。
	ReadPluginBundleFile(ctx context.Context, req *corev1.ReadPluginBundleFileRequest) (*corev1.ReadPluginBundleFileResponse, error)
}

// PluginSecretsServer 抽象通用插件隔离凭据状态查询与写入向 [PluginServer] 暴露的可选 RPC（design/0078）。
type PluginSecretsServer interface {
	// GetPluginSecretStatus 查询指定插件已声明凭据键的配置状态摘要（绝不返回明文）。
	GetPluginSecretStatus(ctx context.Context, req *corev1.GetPluginSecretStatusRequest) (*corev1.GetPluginSecretStatusResponse, error)
	// SetPluginSecrets 校验白名单后原子写入或删除插件隔离凭据并返回最新状态（绝不返回明文）。
	SetPluginSecrets(ctx context.Context, req *corev1.SetPluginSecretsRequest) (*corev1.SetPluginSecretsResponse, error)
}

// PluginDataAndBoardServer 抽象按需切片数据查询与会话级看板状态双向登记向 [PluginServer] 暴露的可选 RPC（design/0078 v2）。
type PluginDataAndBoardServer interface {
	// QueryPluginData 按 data_key 查询插件切片数据并支持 ETag 304 协商。
	QueryPluginData(ctx context.Context, req *corev1.QueryPluginDataRequest) (*corev1.QueryPluginDataResponse, error)
	// TrackPluginBoardStatus 向插件登记当前会话需持续追踪的实况看板状态项。
	TrackPluginBoardStatus(ctx context.Context, req *corev1.TrackPluginBoardStatusRequest) (*corev1.TrackPluginBoardStatusResponse, error)
	// UntrackPluginBoardStatus 从插件移除当前会话不再追踪的实况看板状态项。
	UntrackPluginBoardStatus(ctx context.Context, req *corev1.UntrackPluginBoardStatusRequest) (*corev1.UntrackPluginBoardStatusResponse, error)
}

// PluginMarketplaceAdminServer 抽象设置中心「应用市场」立即重扫与只读外部发现决策 RPC（design/0087）。
type PluginMarketplaceAdminServer interface {
	// RescanMarketplaceCapabilities 触发全部市场源与外部扩展目录的立即重扫并返回最新指标。
	RescanMarketplaceCapabilities(ctx context.Context, req *corev1.RescanMarketplaceCapabilitiesRequest) (*corev1.RescanMarketplaceCapabilitiesResponse, error)
	// SetExternalCapabilityDecision 持久化用户在幽篁侧对只读外部发现能力的确认启用或停用决策。
	SetExternalCapabilityDecision(ctx context.Context, req *corev1.SetExternalCapabilityDecisionRequest) (*corev1.SetExternalCapabilityDecisionResponse, error)
}

// PluginWindowServer 抽象大体积插件静态资源分片读取与客户端独立窗口状态上报 RPC（design/0091）。
type PluginWindowServer interface {
	// ReadPluginAssetChunk 在沙盒边界内按分片只读拉取大体积插件静态资源。
	ReadPluginAssetChunk(ctx context.Context, req *corev1.ReadPluginAssetChunkRequest) (*corev1.ReadPluginAssetChunkResponse, error)
	// ReportPluginWindowState 接收客户端宿主上报的插件独立窗口脱敏运行状态快照。
	ReportPluginWindowState(ctx context.Context, req *corev1.ReportPluginWindowStateRequest) (*corev1.ReportPluginWindowStateResponse, error)
}

// PluginActivationServer 抽象开放插件静态与动态激活态批量评估 RPC（design/0102）。
type PluginActivationServer interface {
	// EvaluatePluginActivations 批量评估当前上下文下启用插件的右侧栏激活状态。
	EvaluatePluginActivations(ctx context.Context, req *corev1.EvaluatePluginActivationsRequest) (*corev1.EvaluatePluginActivationsResponse, error)
}

// PluginMarketServer 抽象插件多源市场引擎向 [PluginServer] 暴露的 8 个市场 RPC（design/0037）。
type PluginMarketServer interface {
	// ListMarketSources 返回已配置的市场源列表及运行态同步摘要。
	ListMarketSources(ctx context.Context, req *corev1.ListMarketSourcesRequest) (*corev1.ListMarketSourcesResponse, error)
	// UpsertMarketSource 新增或更新市场源配置与隔离凭据。
	UpsertMarketSource(ctx context.Context, req *corev1.UpsertMarketSourceRequest) (*corev1.UpsertMarketSourceResponse, error)
	// RemoveMarketSource 删除指定的自定义市场源。
	RemoveMarketSource(ctx context.Context, req *corev1.RemoveMarketSourceRequest) (*corev1.RemoveMarketSourceResponse, error)
	// SearchMarket 聚合检索启用市场源中的插件、MCP 与 Skill 条目。
	SearchMarket(ctx context.Context, req *corev1.SearchMarketRequest) (*corev1.SearchMarketResponse, error)
	// GetMarketItem 获取单个市场条目的完整详情与平台资产表。
	GetMarketItem(ctx context.Context, req *corev1.GetMarketItemRequest) (*corev1.GetMarketItemResponse, error)
	// InspectMarketItem 执行安装前跨平台选路、风险分级与 ID 冲突预审。
	InspectMarketItem(ctx context.Context, req *corev1.InspectMarketItemRequest) (*corev1.InspectMarketItemResponse, error)
	// InstallMarketItem 下载、校验并原子安装目标市场条目。
	InstallMarketItem(ctx context.Context, req *corev1.InstallMarketItemRequest) (*corev1.InstallMarketItemResponse, error)
	// CheckMarketUpdates 检查已装受管市场插件的可用更新与 yanked 安全通告。
	CheckMarketUpdates(ctx context.Context, req *corev1.CheckMarketUpdatesRequest) (*corev1.CheckMarketUpdatesResponse, error)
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

// PluginServer 将 [preview.Service]、[PluginRuntimeServer] 与 [BrowserCookieSyncServer] 适配为 [corev1.PluginServiceServer]。
type PluginServer struct {
	corev1.UnimplementedPluginServiceServer
	handler *preview.GRPCHandler    // 链接预览 gRPC 处理器；为 nil 时 PreviewLink 返回 Unavailable
	runtime PluginRuntimeServer     // 插件框架运行时处理器；为 nil 时插件管理调用降级或返回 Unimplemented
	browser BrowserCookieSyncServer // Daemon 共享 Cookie 同步处理器；为 nil 时返回 Unimplemented
}

// NewPluginServer 构造仅包含链接预览能力的 [PluginServer] 实例。
func NewPluginServer(svc *preview.Service) *PluginServer {
	return NewPluginServerWithRuntime(svc, nil)
}

// NewPluginServerWithRuntime 构造同时绑定链接预览服务 svc 与插件运行时 rt 的 [PluginServer] 实例。
func NewPluginServerWithRuntime(svc *preview.Service, rt PluginRuntimeServer) *PluginServer {
	return NewPluginServerFull(svc, rt, nil)
}

// NewPluginServerFull 构造同时绑定链接预览、插件运行时与共享 Cookie 同步处理器的 [PluginServer] 实例。
func NewPluginServerFull(svc *preview.Service, rt PluginRuntimeServer, br BrowserCookieSyncServer) *PluginServer {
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
	if req != nil && strings.TrimSpace(req.GetLocale()) == "" {
		cloned := proto.Clone(req).(*corev1.PreviewLinkRequest)
		cloned.Locale = i18n.LocaleFromContext(ctx)
		req = cloned
	}
	resp, err := s.handler.PreviewLink(ctx, req)
	if err == nil && resp != nil && !resp.GetOk() && strings.TrimSpace(resp.GetErrorReason()) == "" {
		if reason, meta := classifyPluginFailureFallback(resp.GetPluginId(), resp.GetFailureReason()); reason != "" {
			resp.ErrorReason = reason
			resp.ErrorMetadata = meta
		}
	}
	return resp, err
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

// ReadPluginBundleFile 安全只读预览插件包内文档文件；当运行时未实现该接口时返回 [codes.Unimplemented]。
func (s *PluginServer) ReadPluginBundleFile(ctx context.Context, req *corev1.ReadPluginBundleFileRequest) (*corev1.ReadPluginBundleFileResponse, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin runtime unavailable")
	}
	bfs, ok := s.runtime.(PluginBundleFileServer)
	if !ok || bfs == nil {
		return nil, status.Error(codes.Unimplemented, "plugin bundle file preview unavailable")
	}
	return bfs.ReadPluginBundleFile(ctx, req)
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
	resp, err := s.runtime.InvokePluginAction(ctx, req)
	if err == nil && resp != nil && !resp.GetOk() && strings.TrimSpace(resp.GetErrorReason()) == "" {
		if reason, meta := classifyPluginFailureFallback(req.GetPluginId(), resp.GetErrorMessage()); reason != "" {
			resp.ErrorReason = reason
			resp.ErrorMetadata = meta
		}
	}
	return resp, err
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

// BrowserImportCookies 承接桌面原生内置浏览器 Cookie 快照同步。
func (s *PluginServer) BrowserImportCookies(ctx context.Context, req *corev1.BrowserImportCookiesRequest) (*corev1.BrowserImportCookiesResponse, error) {
	if s.browser == nil {
		return nil, status.Error(codes.Unimplemented, "browser cookie sync unavailable")
	}
	return s.browser.BrowserImportCookies(ctx, req)
}

// ListMarketSources 返回已配置的市场源列表；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) ListMarketSources(ctx context.Context, req *corev1.ListMarketSourcesRequest) (*corev1.ListMarketSourcesResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.ListMarketSources(ctx, req)
}

// UpsertMarketSource 新增或更新市场源配置；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) UpsertMarketSource(ctx context.Context, req *corev1.UpsertMarketSourceRequest) (*corev1.UpsertMarketSourceResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.UpsertMarketSource(ctx, req)
}

// RemoveMarketSource 删除指定的自定义市场源；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) RemoveMarketSource(ctx context.Context, req *corev1.RemoveMarketSourceRequest) (*corev1.RemoveMarketSourceResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.RemoveMarketSource(ctx, req)
}

// SearchMarket 聚合检索已启用市场源；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) SearchMarket(ctx context.Context, req *corev1.SearchMarketRequest) (*corev1.SearchMarketResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.SearchMarket(ctx, req)
}

// GetMarketItem 获取市场条目完整详情；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) GetMarketItem(ctx context.Context, req *corev1.GetMarketItemRequest) (*corev1.GetMarketItemResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.GetMarketItem(ctx, req)
}

// InspectMarketItem 执行市场条目安装前预审；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) InspectMarketItem(ctx context.Context, req *corev1.InspectMarketItemRequest) (*corev1.InspectMarketItemResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.InspectMarketItem(ctx, req)
}

// InstallMarketItem 下载、校验并原子安装市场条目；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) InstallMarketItem(ctx context.Context, req *corev1.InstallMarketItemRequest) (*corev1.InstallMarketItemResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.InstallMarketItem(ctx, req)
}

// CheckMarketUpdates 检查已装市场插件的可用更新与撤回告警；当插件运行时未配置市场服务时返回 [codes.Unimplemented]。
func (s *PluginServer) CheckMarketUpdates(ctx context.Context, req *corev1.CheckMarketUpdatesRequest) (*corev1.CheckMarketUpdatesResponse, error) {
	ms, err := s.marketServer()
	if err != nil {
		return nil, err
	}
	return ms.CheckMarketUpdates(ctx, req)
}

// ListPendingPluginApprovals 列举当前待用户审批的宿主插件写操作单。
func (s *PluginServer) ListPendingPluginApprovals(ctx context.Context, req *corev1.ListPendingPluginApprovalsRequest) (*corev1.ListPendingPluginApprovalsResponse, error) {
	if ap, ok := s.runtime.(PluginApprovalServer); ok && ap != nil {
		return ap.ListPendingPluginApprovals(ctx, req)
	}
	return &corev1.ListPendingPluginApprovalsResponse{}, nil
}

// ResolvePluginApproval 提交用户对插件宿主受控动作的批准或拒绝决议。
func (s *PluginServer) ResolvePluginApproval(ctx context.Context, req *corev1.ResolvePluginApprovalRequest) (*corev1.ResolvePluginApprovalResponse, error) {
	if ap, ok := s.runtime.(PluginApprovalServer); ok && ap != nil {
		return ap.ResolvePluginApproval(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin approval service unavailable")
}

// ListPluginSlashCommands 汇总已启用插件注册的命名空间斜杠命令。
func (s *PluginServer) ListPluginSlashCommands(ctx context.Context, req *corev1.ListPluginSlashCommandsRequest) (*corev1.ListPluginSlashCommandsResponse, error) {
	if iv, ok := s.runtime.(PluginInteractiveServer); ok && iv != nil {
		return iv.ListPluginSlashCommands(ctx, req)
	}
	return &corev1.ListPluginSlashCommandsResponse{}, nil
}

// InvokePluginSlashCommand 执行已启用插件的命名空间斜杠命令。
func (s *PluginServer) InvokePluginSlashCommand(ctx context.Context, req *corev1.InvokePluginSlashCommandRequest) (*corev1.InvokePluginSlashCommandResponse, error) {
	if iv, ok := s.runtime.(PluginInteractiveServer); ok && iv != nil {
		resp, err := iv.InvokePluginSlashCommand(ctx, req)
		if err == nil && resp != nil && !resp.GetOk() && strings.TrimSpace(resp.GetErrorReason()) == "" {
			if reason, meta := classifyPluginFailureFallback(req.GetPluginId(), resp.GetErrorMessage()); reason != "" {
				resp.ErrorReason = reason
				resp.ErrorMetadata = meta
			}
		}
		return resp, err
	}
	return nil, status.Error(codes.Unimplemented, "plugin slash command service unavailable")
}

// CompletePluginMention 汇总已启用插件贡献的 @-Mention 候选列表。
func (s *PluginServer) CompletePluginMention(ctx context.Context, req *corev1.CompletePluginMentionRequest) (*corev1.CompletePluginMentionResponse, error) {
	if iv, ok := s.runtime.(PluginInteractiveServer); ok && iv != nil {
		return iv.CompletePluginMention(ctx, req)
	}
	return &corev1.CompletePluginMentionResponse{}, nil
}

// ResolvePluginMention 展开选中的插件 @-Mention 供用户预览后插入正文。
func (s *PluginServer) ResolvePluginMention(ctx context.Context, req *corev1.ResolvePluginMentionRequest) (*corev1.ResolvePluginMentionResponse, error) {
	if iv, ok := s.runtime.(PluginInteractiveServer); ok && iv != nil {
		return iv.ResolvePluginMention(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin mention service unavailable")
}

// SuggestPluginCommitMessage 调用 git.commit_message@v1 插件生成提交说明草稿。
func (s *PluginServer) SuggestPluginCommitMessage(ctx context.Context, req *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error) {
	if iv, ok := s.runtime.(PluginInteractiveServer); ok && iv != nil {
		if req != nil && strings.TrimSpace(req.GetLocale()) == "" {
			cloned := proto.Clone(req).(*corev1.SuggestPluginCommitMessageRequest)
			cloned.Locale = i18n.LocaleFromContext(ctx)
			req = cloned
		}
		return iv.SuggestPluginCommitMessage(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin commit message service unavailable")
}

// GetPluginSecretStatus 返回指定插件声明的 secret:<key> 配置状态（永不返回明文）。
func (s *PluginServer) GetPluginSecretStatus(ctx context.Context, req *corev1.GetPluginSecretStatusRequest) (*corev1.GetPluginSecretStatusResponse, error) {
	if ss, ok := s.runtime.(PluginSecretsServer); ok && ss != nil {
		return ss.GetPluginSecretStatus(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin secrets service unavailable")
}

// SetPluginSecrets 校验白名单后原子更新或删除插件隔离凭据，返回最新配置状态（永不返回明文）。
func (s *PluginServer) SetPluginSecrets(ctx context.Context, req *corev1.SetPluginSecretsRequest) (*corev1.SetPluginSecretsResponse, error) {
	if ss, ok := s.runtime.(PluginSecretsServer); ok && ss != nil {
		return ss.SetPluginSecrets(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin secrets service unavailable")
}

// QueryPluginData 按 data_key 查询插件切片数据并协商 ETag 304；当运行时未配置该能力时返回 [codes.Unimplemented]。
func (s *PluginServer) QueryPluginData(ctx context.Context, req *corev1.QueryPluginDataRequest) (*corev1.QueryPluginDataResponse, error) {
	if ds, ok := s.runtime.(PluginDataAndBoardServer); ok && ds != nil {
		if req != nil && strings.TrimSpace(req.GetLocale()) == "" {
			cloned := proto.Clone(req).(*corev1.QueryPluginDataRequest)
			cloned.Locale = i18n.LocaleFromContext(ctx)
			req = cloned
		}
		return ds.QueryPluginData(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin data query service unavailable")
}

// TrackPluginBoardStatus 向指定插件登记当前会话的实况看板状态项；当运行时未配置该能力时返回 [codes.Unimplemented]。
func (s *PluginServer) TrackPluginBoardStatus(ctx context.Context, req *corev1.TrackPluginBoardStatusRequest) (*corev1.TrackPluginBoardStatusResponse, error) {
	if ds, ok := s.runtime.(PluginDataAndBoardServer); ok && ds != nil {
		if req != nil && strings.TrimSpace(req.GetLocale()) == "" {
			cloned := proto.Clone(req).(*corev1.TrackPluginBoardStatusRequest)
			cloned.Locale = i18n.LocaleFromContext(ctx)
			req = cloned
		}
		return ds.TrackPluginBoardStatus(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin board tracking service unavailable")
}

// UntrackPluginBoardStatus 从指定插件移除当前会话中已登记的实况看板状态项；当运行时未配置该能力时返回 [codes.Unimplemented]。
func (s *PluginServer) UntrackPluginBoardStatus(ctx context.Context, req *corev1.UntrackPluginBoardStatusRequest) (*corev1.UntrackPluginBoardStatusResponse, error) {
	if ds, ok := s.runtime.(PluginDataAndBoardServer); ok && ds != nil {
		if req != nil && strings.TrimSpace(req.GetLocale()) == "" {
			cloned := proto.Clone(req).(*corev1.UntrackPluginBoardStatusRequest)
			cloned.Locale = i18n.LocaleFromContext(ctx)
			req = cloned
		}
		return ds.UntrackPluginBoardStatus(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin board tracking service unavailable")
}

// RescanMarketplaceCapabilities 触发市场源与标准文件夹立即重扫并返回最新汇总指标（design/0087）。
func (s *PluginServer) RescanMarketplaceCapabilities(ctx context.Context, req *corev1.RescanMarketplaceCapabilitiesRequest) (*corev1.RescanMarketplaceCapabilitiesResponse, error) {
	if ms, ok := s.runtime.(PluginMarketplaceAdminServer); ok && ms != nil {
		return ms.RescanMarketplaceCapabilities(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "marketplace rescan service unavailable")
}

// SetExternalCapabilityDecision 持久化用户在幽篁侧对只读外部发现能力的确认启用或停用决策（design/0087）。
func (s *PluginServer) SetExternalCapabilityDecision(ctx context.Context, req *corev1.SetExternalCapabilityDecisionRequest) (*corev1.SetExternalCapabilityDecisionResponse, error) {
	if ms, ok := s.runtime.(PluginMarketplaceAdminServer); ok && ms != nil {
		return ms.SetExternalCapabilityDecision(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "external capability decision service unavailable")
}

// ReadPluginAssetChunk 在沙盒内按 <= 1 MiB 分片流式读取上限 64 MiB 的插件静态资源（design/0091）。
func (s *PluginServer) ReadPluginAssetChunk(ctx context.Context, req *corev1.ReadPluginAssetChunkRequest) (*corev1.ReadPluginAssetChunkResponse, error) {
	if ws, ok := s.runtime.(PluginWindowServer); ok && ws != nil {
		return ws.ReadPluginAssetChunk(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin asset chunk service unavailable")
}

// ReportPluginWindowState 接收客户端宿主上报的本机已打开插件独立窗口脱敏快照（design/0091）。
func (s *PluginServer) ReportPluginWindowState(ctx context.Context, req *corev1.ReportPluginWindowStateRequest) (*corev1.ReportPluginWindowStateResponse, error) {
	if ws, ok := s.runtime.(PluginWindowServer); ok && ws != nil {
		return ws.ReportPluginWindowState(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin window state service unavailable")
}

// EvaluatePluginActivations 批量评估当前上下文下启用插件的右侧栏激活状态（design/0102）。
func (s *PluginServer) EvaluatePluginActivations(ctx context.Context, req *corev1.EvaluatePluginActivationsRequest) (*corev1.EvaluatePluginActivationsResponse, error) {
	if as, ok := s.runtime.(PluginActivationServer); ok && as != nil {
		if req != nil && strings.TrimSpace(req.GetLocale()) == "" {
			cloned := proto.Clone(req).(*corev1.EvaluatePluginActivationsRequest)
			cloned.Locale = i18n.LocaleFromContext(ctx)
			req = cloned
		}
		return as.EvaluatePluginActivations(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "plugin activation evaluation service unavailable")
}

// ==============================
// 私有市场解析与错误兜底归类辅助
// ==============================

func (s *PluginServer) marketServer() (PluginMarketServer, error) {
	if s.runtime == nil {
		return nil, status.Error(codes.Unimplemented, "plugin market service unavailable")
	}
	ms, ok := s.runtime.(PluginMarketServer)
	if !ok || ms == nil {
		return nil, status.Error(codes.Unimplemented, "plugin market service unavailable")
	}
	return ms, nil
}

func classifyPluginFailureFallback(pluginID, errMsg string) (string, map[string]string) {
	trimmed := strings.TrimSpace(errMsg)
	if trimmed == "" {
		return "", nil
	}
	lower := strings.ToLower(trimmed)
	pid := strings.TrimSpace(pluginID)
	name := pid
	if pid == "verdor-github" {
		name = "GitHub"
	}
	meta := redact.SanitizeErrorMetadata(map[string]string{
		"plugin_name": name,
		"plugin_id":   pid,
		"detail":      trimmed,
	})
	switch {
	case strings.Contains(trimmed, "访问令牌") ||
		strings.Contains(trimmed, "无权访问") ||
		strings.Contains(trimmed, "身份验证失败") ||
		strings.Contains(lower, "plugin_secret_required") ||
		strings.Contains(lower, "unauthorized") ||
		strings.Contains(lower, "http 401") ||
		strings.Contains(lower, "status 401") ||
		strings.Contains(lower, "access token") ||
		strings.Contains(lower, "secret required") ||
		strings.Contains(lower, "token required"):
		return string(contracts.ReasonPluginSecretRequired), meta
	case strings.Contains(lower, "plugin_permission_denied") ||
		strings.Contains(lower, "lacks permission") ||
		strings.Contains(lower, "permission denied") ||
		strings.Contains(trimmed, "缺少所需权限"):
		return string(contracts.ReasonPluginPermissionDenied), meta
	case strings.Contains(lower, "rate limit") ||
		strings.Contains(lower, "secondary rate limit") ||
		strings.Contains(lower, "too many requests") ||
		strings.Contains(lower, "429") ||
		strings.Contains(trimmed, "请求过于频繁") ||
		strings.Contains(trimmed, "频率"):
		return string(contracts.ReasonPluginRateLimited), meta
	case strings.Contains(lower, "not found") ||
		strings.Contains(lower, "404") ||
		strings.Contains(trimmed, "未关联") ||
		strings.Contains(trimmed, "找不到") ||
		strings.Contains(trimmed, "不存在"):
		return string(contracts.ReasonNotFound), meta
	default:
		return string(contracts.ReasonPluginDataQueryFailed), meta
	}
}
