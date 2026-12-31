package pluginsdk

import (
	"context"
	"fmt"
	"strings"
	"sync"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出服务端与构造器
// ==============================

// Server 基于 [ServeConfig] 实现 gRPC 插件契约服务，负责能力分发、
// 协议握手、布局哈希协商与反向 [HostClient] 生命周期托管。
type Server struct {
	pluginv1.UnimplementedVerdorPluginServiceServer // 内嵌默认未实现桩以保障向后兼容

	cfg ServeConfig // 构造时传入的不可变插件服务配置

	mu   sync.RWMutex // 保护并发读写当前关联的宿主回调客户端
	host *HostClient  // 握手后建立的宿主回调连接实例，握手前或关闭后为 nil
}

// NewServer 创建一个由 cfg 驱动的 [Server] 实例。
// 当 cfg.Version 为空字符串时，会自动设置默认版本号 "0.1.0"。
func NewServer(cfg ServeConfig) *Server {
	if cfg.Version == "" {
		cfg.Version = "0.1.0"
	}
	return &Server{cfg: cfg}
}

// Host 返回最近一次 [Server.Handshake] 建立的宿主回调客户端。
// 在首次握手完成前、宿主未提供回调端点或调用 [Server.Close] 之后，返回值可能为 nil。
func (s *Server) Host() *HostClient {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.host
}

// hostForContext 优先返回按次调用通过 [WithCallHostClient] 注入到 ctx 的宿主客户端，
// 否则回退至 [Server.Handshake] 建立的长连接客户端，确保单实例并发调用下作用域零串台。
func (s *Server) hostForContext(ctx context.Context) *HostClient {
	if hc := HostClientFromContext(ctx); hc != nil {
		return hc
	}
	return s.Host()
}

// Close 关闭当前持有的宿主回调客户端连接并清空引用，重复调用幂等安全。
func (s *Server) Close() error {
	s.mu.Lock()
	h := s.host
	s.host = nil
	s.mu.Unlock()
	if h != nil {
		return h.Close()
	}
	return nil
}

// ToolRequiresApproval 若底层工具提供者实现了 [ToolApprovalEvaluator]，按单次入参动态判定是否需要人工审批。
// 注意：该动态评估仅由宿主进程内 `builtin` 运行时直接调用，外部 `grpc` / `wasm` 插件须在清单中静态声明 `requiresApproval`。
func (s *Server) ToolRequiresApproval(toolName, inputJSON string) bool {
	if s == nil || s.cfg.Tools == nil {
		return false
	}
	if eval, ok := s.cfg.Tools.(ToolApprovalEvaluator); ok {
		return eval.ToolRequiresApproval(toolName, inputJSON)
	}
	return false
}

// ==============================
// VerdorPluginService gRPC 接口实现
// ==============================

// Handshake 协商协议版本、开放能力与工具列表，并建立反向宿主回调连接。
//
// 当 req 为 nil 时返回 codes.InvalidArgument；当宿主协议版本低于 [ProtocolVersion] 时
// 返回 Compatible 为 false 且包含升级提示的响应；若回调端点拨号失败返回 codes.Internal；
// 若已配置 [ServeConfig.OnHandshake] 且其返回错误则返回 codes.FailedPrecondition。
func (s *Server) Handshake(ctx context.Context, req *pluginv1.HandshakeRequest) (*pluginv1.HandshakeResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "handshake request is required")
	}
	if req.GetHostProtocolVersion() < ProtocolVersion {
		return &pluginv1.HandshakeResponse{
			PluginProtocolVersion: ProtocolVersion,
			PluginId:              s.cfg.PluginID,
			PluginVersion:         s.cfg.Version,
			Compatible:            false,
			IncompatibilityReason: fmt.Sprintf("host protocol %d < required %d; please upgrade VerdorDaemon", req.GetHostProtocolVersion(), ProtocolVersion),
		}, nil
	}

	var hostClient *HostClient
	if ep := strings.TrimSpace(req.GetHostCallbackEndpoint()); ep != "" {
		hc, err := DialHostCallback(ep, req.GetPluginToken())
		if err != nil {
			return nil, status.Errorf(codes.Internal, "dial host callback %q: %v", ep, err)
		}
		hostClient = hc
	}

	s.mu.Lock()
	prev := s.host
	s.host = hostClient
	s.mu.Unlock()
	if prev != nil {
		_ = prev.Close()
	}

	if s.cfg.OnHandshake != nil {
		if err := s.cfg.OnHandshake(ctx, hostClient, req); err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "plugin handshake hook failed: %v", err)
		}
	}

	var tools []*pluginv1.ToolDefinition
	if s.cfg.Tools != nil {
		tools = s.cfg.Tools.Tools()
	}

	return &pluginv1.HandshakeResponse{
		PluginProtocolVersion: ProtocolVersion,
		PluginId:              s.cfg.PluginID,
		PluginVersion:         s.cfg.Version,
		ProvidedAbilities:     collectProvidedAbilities(s.cfg),
		UsedAbilities:         append([]string(nil), s.cfg.UsedAbilities...),
		Tools:                 tools,
		Compatible:            true,
	}, nil
}

// HealthCheck 上报插件存活状态，始终返回 Ok 为 true 且 Message 为 "ok"。
func (s *Server) HealthCheck(_ context.Context, _ *pluginv1.HealthCheckRequest) (*pluginv1.HealthCheckResponse, error) {
	return &pluginv1.HealthCheckResponse{Ok: true, Message: "ok"}, nil
}

// CallTool 将工具调用委派给已注册的 [ToolProvider]。
// 若插件未配置 Tools 实现，返回 gRPC codes.Unimplemented 错误。
func (s *Server) CallTool(ctx context.Context, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	if s.cfg.Tools == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ai.tools@v1")
	}
	return s.cfg.Tools.CallTool(ctx, s.hostForContext(ctx), req)
}

// GetView 将 SDUI 视图构建委派给已注册的 [ViewProvider]，并自动执行布局哈希与缓存协商。
//
// 若插件未配置 Views 实现，返回 gRPC codes.Unimplemented 错误。
// 当下层响应携带 Document 且未预先设置 LayoutHash 时，会自动调用 [ComputeLayoutHash] 补全；
// 若请求携带的 KnownLayoutHash 与计算结果匹配且 KnownDataRev 大于 0 并与当前 DataRev 一致，
// 将直接返回 NotModified 为 true；若仅布局一致而数据版本号不同，则设置 LayoutUnchanged
// 为 true 并剥离响应文档中的 Root 节点。
func (s *Server) GetView(ctx context.Context, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	if s.cfg.Views == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ui.sdui@v1")
	}
	resp, err := s.cfg.Views.GetView(ctx, s.hostForContext(ctx), req)
	if err != nil || resp == nil {
		return resp, err
	}
	if resp.NotModified {
		return resp, nil
	}
	if resp.Document != nil {
		if resp.Document.LayoutHash == "" {
			resp.Document.LayoutHash = ComputeLayoutHash(resp.Document)
		}
		if req.GetKnownLayoutHash() != "" && req.GetKnownLayoutHash() == resp.Document.LayoutHash {
			if req.GetKnownDataRev() > 0 && req.GetKnownDataRev() == resp.Document.DataRev {
				return &pluginv1.GetViewResponse{NotModified: true}, nil
			}
			resp.LayoutUnchanged = true
			resp.Document.Root = nil
		}
	}
	return resp, nil
}

// InvokeAction 将显式 SDUI 动作分发给已注册的 [ViewProvider]。
// 若插件未配置 Views 实现，返回 gRPC codes.Unimplemented 错误；
// 当响应返回 UpdatedDocument 且其 LayoutHash 为空时，会自动补算布局摘要。
func (s *Server) InvokeAction(ctx context.Context, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	if s.cfg.Views == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ui.sdui@v1")
	}
	resp, err := s.cfg.Views.InvokeAction(ctx, s.hostForContext(ctx), req)
	if err != nil || resp == nil {
		return resp, err
	}
	if resp.UpdatedDocument != nil && resp.UpdatedDocument.LayoutHash == "" {
		resp.UpdatedDocument.LayoutHash = ComputeLayoutHash(resp.UpdatedDocument)
	}
	return resp, nil
}

// RenderTui 将终端差分渲染请求委派给已注册的 [TuiCanvasProvider]。
// 若插件未配置 TuiCanvas 实现，返回 gRPC codes.Unimplemented 错误。
func (s *Server) RenderTui(ctx context.Context, req *pluginv1.RenderTuiRequest) (*pluginv1.RenderTuiResponse, error) {
	if s.cfg.TuiCanvas == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide ui.tui_canvas@v1")
	}
	return s.cfg.TuiCanvas.RenderTui(ctx, s.hostForContext(ctx), req)
}

// ResolveLinkCard 将 URL 悬停卡片解析委派给已注册的 [LinkCardProvider]。
// 若插件未配置 LinkCards 实现，返回 Matched 为 false 且 error 为 nil 的默认响应。
func (s *Server) ResolveLinkCard(ctx context.Context, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	if s.cfg.LinkCards == nil {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
	return s.cfg.LinkCards.ResolveLinkCard(ctx, s.hostForContext(ctx), req)
}

// GetBoardStatus 将实况看板状态行查询委派给已注册的 [BoardStatusProvider]。
// 若插件未配置 BoardStatus 实现，返回空状态行列表且 error 为 nil 的默认响应。
func (s *Server) GetBoardStatus(ctx context.Context, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	if s.cfg.BoardStatus == nil {
		return &pluginv1.GetBoardStatusResponse{}, nil
	}
	return s.cfg.BoardStatus.GetBoardStatus(ctx, s.hostForContext(ctx), req)
}

// OnEvent 将宿主事件路由器推送的脱敏事件批次委派给已注册的 [EventProvider]。
func (s *Server) OnEvent(ctx context.Context, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
	if s.cfg.Events == nil {
		var last uint64
		for _, ev := range req.GetEvents() {
			if ev.GetCursor() > last {
				last = ev.GetCursor()
			}
		}
		return &pluginv1.OnEventResponse{Ok: true, AckCursor: last}, nil
	}
	return s.cfg.Events.OnEvent(ctx, s.hostForContext(ctx), req)
}

// ListSlashCommands 将斜杠命令发现委派给已注册的 [SlashCommandProvider]。
func (s *Server) ListSlashCommands(ctx context.Context, req *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error) {
	if s.cfg.SlashCommands == nil {
		return &pluginv1.ListSlashCommandsResponse{}, nil
	}
	return s.cfg.SlashCommands.ListSlashCommands(ctx, s.hostForContext(ctx), req)
}

// InvokeSlashCommand 将斜杠命令执行委派给已注册的 [SlashCommandProvider]。
func (s *Server) InvokeSlashCommand(ctx context.Context, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	if s.cfg.SlashCommands == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide command.slash@v1")
	}
	return s.cfg.SlashCommands.InvokeSlashCommand(ctx, s.hostForContext(ctx), req)
}

// CompletePluginMention 将外部资源 @-Mention 补全委派给已注册的 [MentionProvider]。
func (s *Server) CompletePluginMention(ctx context.Context, req *pluginv1.CompletePluginMentionRequest) (*pluginv1.CompletePluginMentionResponse, error) {
	if s.cfg.Mentions == nil {
		return &pluginv1.CompletePluginMentionResponse{}, nil
	}
	return s.cfg.Mentions.CompletePluginMention(ctx, s.hostForContext(ctx), req)
}

// ResolvePluginMention 将选中的 @-Mention 展开预览委派给已注册的 [MentionProvider]。
func (s *Server) ResolvePluginMention(ctx context.Context, req *pluginv1.ResolvePluginMentionRequest) (*pluginv1.ResolvePluginMentionResponse, error) {
	if s.cfg.Mentions == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide context.mention@v1")
	}
	return s.cfg.Mentions.ResolvePluginMention(ctx, s.hostForContext(ctx), req)
}

// SuggestCommitMessage 将提交说明草稿生成委派给已注册的 [CommitMessageProvider]。
func (s *Server) SuggestCommitMessage(ctx context.Context, req *pluginv1.SuggestCommitMessageRequest) (*pluginv1.SuggestCommitMessageResponse, error) {
	if s.cfg.CommitMessage == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide git.commit_message@v1")
	}
	return s.cfg.CommitMessage.SuggestCommitMessage(ctx, s.hostForContext(ctx), req)
}

// GetArtifactTypeGuidance 将自定义产物类型写作规范按需披露委派给已注册的 [ArtifactTypeProvider]。
func (s *Server) GetArtifactTypeGuidance(ctx context.Context, req *pluginv1.GetArtifactTypeGuidanceRequest) (*pluginv1.GetArtifactTypeGuidanceResponse, error) {
	if s.cfg.ArtifactTypes == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide artifact.type@v1")
	}
	return s.cfg.ArtifactTypes.GetArtifactTypeGuidance(ctx, s.hostForContext(ctx), req)
}

// ValidateArtifact 将自定义产物校验委派给已注册的 [ArtifactTypeProvider]。
func (s *Server) ValidateArtifact(ctx context.Context, req *pluginv1.ValidateArtifactRequest) (*pluginv1.ValidateArtifactResponse, error) {
	if s.cfg.ArtifactTypes == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide artifact.type@v1")
	}
	return s.cfg.ArtifactTypes.ValidateArtifact(ctx, s.hostForContext(ctx), req)
}

// DiffArtifact 将自定义产物真实内容 Diff 委派给已注册的 [ArtifactTypeProvider]。
func (s *Server) DiffArtifact(ctx context.Context, req *pluginv1.DiffArtifactRequest) (*pluginv1.DiffArtifactResponse, error) {
	if s.cfg.ArtifactTypes == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide artifact.type@v1")
	}
	return s.cfg.ArtifactTypes.DiffArtifact(ctx, s.hostForContext(ctx), req)
}

// MigrateArtifact 将自定义产物逐级格式迁移委派给已注册的 [ArtifactTypeProvider]。
func (s *Server) MigrateArtifact(ctx context.Context, req *pluginv1.MigrateArtifactRequest) (*pluginv1.MigrateArtifactResponse, error) {
	if s.cfg.ArtifactTypes == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide artifact.type@v1")
	}
	return s.cfg.ArtifactTypes.MigrateArtifact(ctx, s.hostForContext(ctx), req)
}

// ExportArtifact 将自定义产物导出转换委派给已注册的 [ArtifactTypeProvider]。
func (s *Server) ExportArtifact(ctx context.Context, req *pluginv1.ExportArtifactRequest) (*pluginv1.ExportArtifactResponse, error) {
	if s.cfg.ArtifactTypes == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not provide artifact.type@v1")
	}
	return s.cfg.ArtifactTypes.ExportArtifact(ctx, s.hostForContext(ctx), req)
}

// QueryData 将按 data_key 的切片查询委派给已注册的 [DataQueryProvider]（或实现了该接口的 [ViewProvider]）。
// 未实现时返回 gRPC codes.Unimplemented，保障既有参考插件零破坏向后兼容。
func (s *Server) QueryData(ctx context.Context, req *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error) {
	provider := s.cfg.DataQueries
	if provider == nil && s.cfg.Views != nil {
		if qp, ok := s.cfg.Views.(DataQueryProvider); ok {
			provider = qp
		}
	}
	if provider == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not implement QueryData")
	}
	return provider.QueryData(ctx, s.hostForContext(ctx), req)
}

// TrackBoardStatus 将会话级看板状态登记委派给 [BoardStatusTracker]（或实现了该接口的 [BoardStatusProvider]）。
func (s *Server) TrackBoardStatus(ctx context.Context, req *pluginv1.TrackBoardStatusRequest) (*pluginv1.TrackBoardStatusResponse, error) {
	tracker := s.cfg.BoardTracker
	if tracker == nil && s.cfg.BoardStatus != nil {
		if bt, ok := s.cfg.BoardStatus.(BoardStatusTracker); ok {
			tracker = bt
		}
	}
	if tracker == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not support board status tracking")
	}
	return tracker.TrackBoardStatus(ctx, s.hostForContext(ctx), req)
}

// UntrackBoardStatus 将会话级看板状态移除委派给 [BoardStatusTracker]（或实现了该接口的 [BoardStatusProvider]）。
func (s *Server) UntrackBoardStatus(ctx context.Context, req *pluginv1.UntrackBoardStatusRequest) (*pluginv1.UntrackBoardStatusResponse, error) {
	tracker := s.cfg.BoardTracker
	if tracker == nil && s.cfg.BoardStatus != nil {
		if bt, ok := s.cfg.BoardStatus.(BoardStatusTracker); ok {
			tracker = bt
		}
	}
	if tracker == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not support board status tracking")
	}
	return tracker.UntrackBoardStatus(ctx, s.hostForContext(ctx), req)
}

// EvaluateActivation 将动态激活态判定委派给已注册的 [ActivationEvaluator]（或实现了该接口的 [ViewProvider]）。
// 未实现时返回 gRPC codes.Unimplemented，由宿主回落至静态规则结果（design/0102）。
func (s *Server) EvaluateActivation(ctx context.Context, req *pluginv1.EvaluateActivationRequest) (*pluginv1.EvaluateActivationResponse, error) {
	eval := s.cfg.Activation
	if eval == nil && s.cfg.Views != nil {
		if ae, ok := s.cfg.Views.(ActivationEvaluator); ok {
			eval = ae
		}
	}
	if eval == nil {
		return nil, status.Error(codes.Unimplemented, "plugin does not implement EvaluateActivation")
	}
	return eval.EvaluateActivation(ctx, s.hostForContext(ctx), req)
}

// ==============================
// 私有能力推导辅助函数
// ==============================

func collectProvidedAbilities(cfg ServeConfig) []string {
	provided := append([]string(nil), cfg.ProvidedAbilities...)
	if len(provided) > 0 {
		return provided
	}
	if cfg.Tools != nil {
		provided = append(provided, AbilityAITools)
	}
	if cfg.Views != nil {
		provided = append(provided, AbilityUISDUI)
	}
	if cfg.LinkCards != nil {
		provided = append(provided, AbilityLinkCard)
	}
	if cfg.TuiCanvas != nil {
		provided = append(provided, AbilityUITuiCanvas)
	}
	if cfg.BoardStatus != nil {
		provided = append(provided, AbilityBoardStatus)
	}
	if cfg.SlashCommands != nil {
		provided = append(provided, AbilityCommandSlash)
	}
	if cfg.Mentions != nil {
		provided = append(provided, AbilityContextMention)
	}
	if cfg.CommitMessage != nil {
		provided = append(provided, AbilityGitCommitMessage)
	}
	if cfg.ArtifactTypes != nil {
		provided = append(provided, AbilityArtifactType)
	}
	return provided
}
