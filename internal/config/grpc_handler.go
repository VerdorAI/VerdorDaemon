package config

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出类型、构造函数与 RPC 处理器方法
// ==============================

// ProviderConnectionTester 定义测试已配置模型提供商端点连通性的回调签名。
// 测试函数应探测 provider 与可选 modelID 在使用 auth 凭据时的可达性，并返回人类可读的探测结果消息。
type ProviderConnectionTester func(ctx context.Context, provider contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, modelID string) (string, error)

// HubRelayRuntimeHook 定义配置层与运行时热重载 VerdorHub 连接器的桥接契约。
type HubRelayRuntimeHook interface {
	// ReloadHubRelay 在 settings.json / auth.json 变更后动态启停或重连 HubConnector。
	ReloadHubRelay(ctx context.Context) error
	// HubRelayState 返回当前运行时 HubConnector 的活跃连接状态与最近原因描述。
	HubRelayState() (state, lastReason string)
}

// HubRelayRuntimeState 描述单个 VerdorHub 连接器的运行时连接状态与最近原因摘要。
type HubRelayRuntimeState struct {
	State      string // 运行时连接状态（connecting/connected/disconnected/revoked/stopped）
	LastReason string // 最近一次状态变更或断开原因
}

// HubRelayMultiRuntimeHook 是支持返回多 VerdorHub 运行时状态明细的可选扩展接口。
type HubRelayMultiRuntimeHook interface {
	HubRelayRuntimeHook
	// HubRelayStates 返回按规范化 hub_endpoint 索引的各连接器运行状态快照。
	HubRelayStates() map[string]HubRelayRuntimeState
}

// BrowserSettingsHook 定义配置层与共享 Cookie Store 之间的开关变更通知契约。
type BrowserSettingsHook interface {
	// OnBrowserSettingsChanged 在浏览器 Cookie 共享开关变更后通知下游清理或失效缓存。
	OnBrowserSettingsChanged(ctx context.Context)
}

// ConfigServiceHandler 实现 verdor.core.v1.ConfigServiceServer gRPC 服务端接口，
// 将配置查询、局部修改、凭据写入、模型列表拉取、连通性探测与诊断映射到底层 [contracts.ConfigManager]。
type ConfigServiceHandler struct {
	corev1.UnimplementedConfigServiceServer // 嵌入 gRPC 未实现桩以保持向前协议兼容

	manager                 contracts.ConfigManager                                        // 负责配置读写、锁定与诊断的底层管理器
	store                   contracts.Store                                                // 可选 SQLite 存储句柄，供 GetDiagnostics 检查库完整性
	tester                  ProviderConnectionTester                                       // 模型提供商连通性探测回调，默认走协议感知真实鉴权探测
	modelCatalog            *modelcatalog.Catalog                                          // 可选 models.dev 模型元信息目录缓存
	ephemeral               bool                                                           // 是否运行在 --ephemeral 临时边车模式（禁止绑定持久化中继）
	hubHook                 HubRelayRuntimeHook                                            // 可选运行时 HubConnector 热重载与状态查询桥接
	browserHook             BrowserSettingsHook                                            // 可选共享 Cookie 开关变更失效回调
	onConfigMutated         func()                                                         // 可选写后钩子（在释放配置锁后回调，如失效 Bamboo 探测缓存）
	onHarnessConfigMutated  func(corev1.HarnessKind)                                       // 可选引擎配置写后钩子（兼容按 HarnessKind 通知）
	onProviderConfigMutated func(string)                                                   // 可选按 provider_id 精准通知 Registry 失效缓存与旧连接桶
	onCustomACPChanged      func(providerID string, spec *contracts.CustomACPProviderSpec) // 可选自定义 ACP 增删热注册/热卸载回调（spec 为 nil 表示删除）
}

// WithHubRelayHook 挂载运行时 VerdorHub 连接器热重载与状态查询接口。
func (h *ConfigServiceHandler) WithHubRelayHook(hook HubRelayRuntimeHook, ephemeral bool) *ConfigServiceHandler {
	h.hubHook = hook
	h.ephemeral = ephemeral
	return h
}

// WithBrowserSettingsHook 挂载浏览器 Cookie 共享开关变更回调。
func (h *ConfigServiceHandler) WithBrowserSettingsHook(hook BrowserSettingsHook) *ConfigServiceHandler {
	h.browserHook = hook
	return h
}

// SetBrowserSettingsHook 在装配阶段挂载浏览器 Cookie 共享开关变更回调。
func (h *ConfigServiceHandler) SetBrowserSettingsHook(hook BrowserSettingsHook) {
	if h != nil {
		h.browserHook = hook
	}
}

// NewConfigServiceHandler 创建由 manager 与可选 store 驱动的 [ConfigServiceHandler] 实例。
func NewConfigServiceHandler(manager contracts.ConfigManager, store contracts.Store) *ConfigServiceHandler {
	return &ConfigServiceHandler{
		manager: manager,
		store:   store,
		tester:  defaultProviderConnectionTester,
	}
}

// WithModelCatalog 挂载远端模型元信息目录缓存实例并返回自身以支持链式调用。
func (h *ConfigServiceHandler) WithModelCatalog(cat *modelcatalog.Catalog) *ConfigServiceHandler {
	h.modelCatalog = cat
	return h
}

// SetModelCatalog 挂载远端模型元信息目录缓存实例（兼容 app.go 的接口注入约定）。
func (h *ConfigServiceHandler) SetModelCatalog(cat *modelcatalog.Catalog) {
	if h != nil {
		h.modelCatalog = cat
	}
}

// WithOnConfigMutated 注册在任意模型、凭据或引擎设置写操作完成后的异步无锁回调钩子。
func (h *ConfigServiceHandler) WithOnConfigMutated(fn func()) *ConfigServiceHandler {
	h.onConfigMutated = fn
	return h
}

// WithOnHarnessConfigMutated 注册在指定执行引擎配置写操作完成后的回调钩子，
// 用于在切换隔离模式、二进制路径或引擎选项后立即触发对应引擎探测缓存与共享连接池旧桶失效。
func (h *ConfigServiceHandler) WithOnHarnessConfigMutated(fn func(corev1.HarnessKind)) *ConfigServiceHandler {
	h.onHarnessConfigMutated = fn
	return h
}

// WithOnProviderConfigMutated 注册按 provider_id 触发的引擎配置写后失效回调钩子。
func (h *ConfigServiceHandler) WithOnProviderConfigMutated(fn func(string)) *ConfigServiceHandler {
	h.onProviderConfigMutated = fn
	return h
}

// WithOnCustomACPChanged 注册自定义外部 ACP 代理增改或删除后的热注册/热卸载回调钩子。
func (h *ConfigServiceHandler) WithOnCustomACPChanged(fn func(providerID string, spec *contracts.CustomACPProviderSpec)) *ConfigServiceHandler {
	h.onCustomACPChanged = fn
	return h
}

// WithConnectionTester 替换 [ConfigServiceHandler.TestProviderConnection] 所使用的连通性探测函数；
// 若传入 nil 则保持当前探测函数不变，并返回自身以支持链式调用。
func (h *ConfigServiceHandler) WithConnectionTester(fn ProviderConnectionTester) *ConfigServiceHandler {
	if fn != nil {
		h.tester = fn
	}
	return h
}

// GetConfigSummary 返回严格脱敏的全局配置摘要（不含明文密钥及全局指令正文）。
func (h *ConfigServiceHandler) GetConfigSummary(ctx context.Context, _ *corev1.GetConfigSummaryRequest) (*corev1.GetConfigSummaryResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	summary, err := h.manager.ConfigSummary(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
		h.modelCatalog.EnrichConfigSummary(summary)
	}
	return summary, nil
}

// UpdateSettings 对 settings.json 应用请求中的非空指针字段并原子持久化，随后返回最新配置摘要。
func (h *ConfigServiceHandler) UpdateSettings(ctx context.Context, req *corev1.UpdateSettingsRequest) (*corev1.UpdateSettingsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}

	patch := contracts.SettingsPatch{
		MergeSteering:        req.MergeSteering,
		MergeFollowUp:        req.MergeFollowUp,
		DefaultProvider:      req.DefaultProvider,
		DefaultModel:         req.DefaultModel,
		DefaultThinkingLevel: req.DefaultThinkingLevel,
		DirectListenAddr:     req.DirectListenAddr,
		DirectEnabled:        req.DirectEnabled,
		HubEndpoint:          req.HubEndpoint,
		SocketPath:           req.SocketPath,
	}
	if req.GetBambooCapabilities() != nil {
		bcReq := req.GetBambooCapabilities()
		bc := &contracts.BambooCapabilitiesConfig{
			Enabled:       bcReq.GetEnabled(),
			ProviderID:    strings.TrimSpace(bcReq.GetProviderId()),
			ModelID:       strings.TrimSpace(bcReq.GetModelId()),
			ThinkingLevel: strings.TrimSpace(bcReq.GetThinkingLevel()),
		}
		if len(bcReq.GetFeatures()) > 0 {
			bc.Features = make(map[string]bool, len(bcReq.GetFeatures()))
			for k, v := range bcReq.GetFeatures() {
				bc.Features[k] = v
			}
		}
		patch.BambooCapabilities = bc
	}

	if req.UpdateChannel != nil {
		if contracts.IsRemoteOrigin(ctx) {
			currentSettings, sErr := h.manager.Settings(ctx)
			if sErr != nil {
				return nil, mapConfigError(sErr)
			}
			_, allowRemote := contracts.ResolveUpdateConfig(currentSettings.Update)
			if !allowRemote {
				return nil, status.Error(codes.PermissionDenied, "remote update channel modification is disabled by host settings")
			}
		}
		patch.UpdateChannel = req.UpdateChannel
	}
	if req.MaxRollbackCheckpoints != nil {
		if *req.MaxRollbackCheckpoints > contracts.MaxRollbackCheckpointsLimit {
			return nil, status.Errorf(codes.InvalidArgument, "max_rollback_checkpoints must be between 0 and %d", contracts.MaxRollbackCheckpointsLimit)
		}
		patch.MaxRollbackCheckpoints = req.MaxRollbackCheckpoints
	}
	browserMutated := false
	if req.AllowBrowserInternalCookies != nil {
		patch.AllowBrowserInternalCookies = req.AllowBrowserInternalCookies
		browserMutated = true
	}

	if _, err := h.manager.UpdateSettings(ctx, patch); err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyConfigMutated()
	if browserMutated && h.browserHook != nil {
		h.browserHook.OnBrowserSettingsChanged(ctx)
	}

	summary, err := h.manager.ConfigSummary(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
		h.modelCatalog.EnrichConfigSummary(summary)
	}
	return &corev1.UpdateSettingsResponse{Summary: summary}, nil
}

// UpsertModelProvider 新增或替换 models.json 中的指定提供商配置，并返回脱敏后的提供商摘要。
func (h *ConfigServiceHandler) UpsertModelProvider(ctx context.Context, req *corev1.UpsertModelProviderRequest) (*corev1.UpsertModelProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	providerID := strings.TrimSpace(req.GetProviderId())
	cfg := contracts.ModelProviderConfig{
		DisplayName:  strings.TrimSpace(req.GetDisplayName()),
		PresetID:     strings.TrimSpace(req.GetPresetId()),
		AuthOptional: req.GetAuthOptional(),
		BaseURL:      strings.TrimSpace(req.GetBaseUrl()),
		API:          NormalizeProviderAPI(req.GetApi()),
	}
	if len(req.GetHeaders()) > 0 {
		cfg.Headers = make(map[string]string, len(req.GetHeaders()))
		for k, v := range req.GetHeaders() {
			cfg.Headers[k] = v
		}
	}
	for _, mdl := range req.GetModels() {
		entry := contracts.ModelEntryConfig{
			ID:            strings.TrimSpace(mdl.GetId()),
			Name:          strings.TrimSpace(mdl.GetName()),
			Reasoning:     mdl.GetReasoning(),
			Input:         append([]string(nil), mdl.GetInput()...),
			ContextWindow: mdl.GetContextWindow(),
			MaxTokens:     mdl.GetMaxTokens(),
			API:           strings.TrimSpace(mdl.GetApi()),
			BaseURL:       strings.TrimSpace(mdl.GetBaseUrl()),
		}
		if mdl.GetCost() != nil {
			entry.Cost = &contracts.ModelCostEntry{
				Input:      mdl.GetCost().GetInput(),
				Output:     mdl.GetCost().GetOutput(),
				CacheRead:  mdl.GetCost().GetCacheRead(),
				CacheWrite: mdl.GetCost().GetCacheWrite(),
			}
		}
		cfg.Models = append(cfg.Models, entry)
	}

	updated, err := h.manager.UpsertModelProvider(ctx, providerID, cfg)
	if err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyConfigMutated()

	authCfg, err := h.manager.Auth(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	summary := buildProviderSummary(providerID, *updated, authCfg)
	if h.modelCatalog != nil {
		h.modelCatalog.EnsureFreshAsync(ctx)
		h.modelCatalog.EnrichConfigSummary(&corev1.GetConfigSummaryResponse{
			Providers: []*corev1.ModelProviderSummary{summary},
		})
	}
	return &corev1.UpsertModelProviderResponse{Provider: summary}, nil
}

// DeleteModelProvider 删除指定模型提供商，按需清理对应认证记录，并清空命中该提供商的悬空默认指针。
func (h *ConfigServiceHandler) DeleteModelProvider(ctx context.Context, req *corev1.DeleteModelProviderRequest) (*corev1.DeleteModelProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	res, err := h.manager.DeleteModelProvider(ctx, req.GetProviderId(), req.GetDeleteAuth())
	if err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyConfigMutated()
	return &corev1.DeleteModelProviderResponse{
		Deleted:                 res.Deleted,
		AuthDeleted:             res.AuthDeleted,
		ClearedDefaultChatModel: res.ClearedDefaultChatModel,
		ClearedCapabilityModel:  res.ClearedCapabilityModel,
	}, nil
}

// SetProviderAuth 写入或更新 auth.json 中 models_provider 分区的指定提供商 API Key 或 OAuth 凭据。
func (h *ConfigServiceHandler) SetProviderAuth(ctx context.Context, req *corev1.SetProviderAuthRequest) (*corev1.SetProviderAuthResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	providerID := strings.TrimSpace(req.GetProviderId())
	var authRec contracts.ModelProviderAuthConfig
	switch a := req.GetAuth().(type) {
	case *corev1.SetProviderAuthRequest_ApiKey:
		if a.ApiKey == nil {
			return nil, status.Error(codes.InvalidArgument, "api_key payload is nil")
		}
		authRec = contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  a.ApiKey.GetApiKey(),
		}
	case *corev1.SetProviderAuthRequest_Oauth:
		if a.Oauth == nil {
			return nil, status.Error(codes.InvalidArgument, "oauth payload is nil")
		}
		var extra map[string]string
		if len(a.Oauth.GetExtra()) > 0 {
			extra = make(map[string]string, len(a.Oauth.GetExtra()))
			for k, v := range a.Oauth.GetExtra() {
				extra[k] = v
			}
		}
		authRec = contracts.ModelProviderAuthConfig{
			Type:    "oauth",
			Access:  a.Oauth.GetAccessToken(),
			Refresh: a.Oauth.GetRefreshToken(),
			Expires: a.Oauth.GetExpiresUnixMs(),
			Extra:   extra,
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "auth payload (api_key or oauth) is required")
	}

	if err := h.manager.SetProviderAuth(ctx, providerID, authRec); err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyConfigMutated()
	return &corev1.SetProviderAuthResponse{
		ProviderId:        providerID,
		AuthConfigured:    true,
		AuthType:          authRec.Type,
		AuthExpiresUnixMs: authRec.Expires,
		AuthHint:          FormatAuthHint(authRec),
	}, nil
}

// DeleteProviderAuth 从 auth.json 的 models_provider 分区移除指定提供商认证记录，并返回是否存在并已删除。
func (h *ConfigServiceHandler) DeleteProviderAuth(ctx context.Context, req *corev1.DeleteProviderAuthRequest) (*corev1.DeleteProviderAuthResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	deleted, err := h.manager.DeleteProviderAuth(ctx, req.GetProviderId())
	if err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyConfigMutated()
	return &corev1.DeleteProviderAuthResponse{Deleted: deleted}, nil
}

// TestProviderConnection 校验目标提供商或草稿配置的连通性与凭据可用性。
// 支持已保存服务商（传 provider_id）与保存前草稿试测（传 base_url / api / ephemeral_api_key），
// 临时密钥仅在本次内存请求中使用，绝不落盘、绝不记录日志。
func (h *ConfigServiceHandler) TestProviderConnection(ctx context.Context, req *corev1.TestProviderConnectionRequest) (*corev1.TestProviderConnectionResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}

	prov, authRec, modelID, resolveErr := h.resolveProviderTargetForProbe(
		ctx,
		req.GetProviderId(),
		req.GetModelId(),
		req.GetBaseUrl(),
		req.GetApi(),
		req.GetHeaders(),
		req.GetEphemeralApiKey(),
		req.GetAuthOptional(),
	)
	if resolveErr != nil {
		if _, isStatus := status.FromError(resolveErr); isStatus {
			return nil, resolveErr
		}
		return &corev1.TestProviderConnectionResponse{
			Ok:      false,
			Message: "credentials unavailable: " + redactError(resolveErr, extractSecretToken(authRec)),
		}, nil
	}

	start := time.Now()
	msg, testErr := h.tester(ctx, prov, authRec, modelID)
	latency := time.Since(start).Milliseconds()
	if testErr != nil {
		return &corev1.TestProviderConnectionResponse{
			Ok:        false,
			LatencyMs: latency,
			Message:   redactError(testErr, extractSecretToken(authRec)),
		}, nil
	}
	return &corev1.TestProviderConnectionResponse{
		Ok:        true,
		LatencyMs: latency,
		Message:   msg,
	}, nil
}

// FetchProviderModels 按协议方言向上游端点拉取可用模型列表，并结合本地 models.dev 缓存补全模型元信息。
// 支持已保存服务商与保存前草稿试拉取（ephemeral_api_key 绝不落盘）。
func (h *ConfigServiceHandler) FetchProviderModels(ctx context.Context, req *corev1.FetchProviderModelsRequest) (*corev1.FetchProviderModelsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}

	prov, authRec, _, resolveErr := h.resolveProviderTargetForProbe(
		ctx,
		req.GetProviderId(),
		"",
		req.GetBaseUrl(),
		req.GetApi(),
		req.GetHeaders(),
		req.GetEphemeralApiKey(),
		req.GetAuthOptional(),
	)
	if resolveErr != nil {
		if _, isStatus := status.FromError(resolveErr); isStatus {
			return nil, resolveErr
		}
		return &corev1.FetchProviderModelsResponse{
			Ok:                   false,
			SupportsModelListing: true,
			Message:              "credentials unavailable: " + redactError(resolveErr, extractSecretToken(authRec)),
		}, nil
	}

	res, err := FetchProviderModelsFromUpstream(ctx, req.GetProviderId(), prov, authRec, h.modelCatalog)
	if err != nil {
		return &corev1.FetchProviderModelsResponse{
			Ok:                   false,
			SupportsModelListing: true,
			Message:              redactError(err, extractSecretToken(authRec)),
		}, nil
	}
	return &corev1.FetchProviderModelsResponse{
		Ok:                   res.OK,
		SupportsModelListing: res.SupportsModelListing,
		Message:              res.Message,
		Models:               res.Models,
	}, nil
}

// ListProviderPresets 返回守护进程权威维护的预置模型服务商模板清单。
func (h *ConfigServiceHandler) ListProviderPresets(_ context.Context, _ *corev1.ListProviderPresetsRequest) (*corev1.ListProviderPresetsResponse, error) {
	return &corev1.ListProviderPresetsResponse{
		Presets: DefaultProviderPresets(),
	}, nil
}

// ListMcpServers 列举 settings.json 中配置的全部 MCP 服务器摘要信息。
func (h *ConfigServiceHandler) ListMcpServers(ctx context.Context, _ *corev1.ListMcpServersRequest) (*corev1.ListMcpServersResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	servers, err := h.manager.ListMcpServers(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	resp := &corev1.ListMcpServersResponse{
		Servers: make([]*corev1.McpServerSummary, 0, len(servers)),
	}
	for _, s := range servers {
		target := s.URL
		if target == "" {
			target = s.Command
		}
		resp.Servers = append(resp.Servers, &corev1.McpServerSummary{
			Name:      s.Name,
			Transport: s.Transport,
			Target:    target,
			Connected: s.Enabled,
		})
	}
	return resp, nil
}

// UpdateHarnessConfig 更新 settings.json 中指定执行引擎的配置条目并返回更新后的摘要。
func (h *ConfigServiceHandler) UpdateHarnessConfig(ctx context.Context, req *corev1.UpdateHarnessConfigRequest) (*corev1.UpdateHarnessConfigResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	rawProviderID := strings.TrimSpace(req.GetProviderId())
	if rawProviderID == "" && req.GetKind() == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "provider_id or harness kind is required")
	}

	// P0 安全守卫：远端通道在 allow_remote_update=false 时严禁篡改宿主机可执行路径或进程启动选项。
	if req.BinaryPath != nil || contracts.FindDisallowedRemoteHarnessOptionKey(req.GetOptions()) != "" {
		if err := h.checkRemoteHostMutationAllowed(ctx, "remote harness execution config mutation is disabled by host settings"); err != nil {
			return nil, err
		}
	}

	patch := contracts.HarnessConfigPatch{
		Enabled:               req.Enabled,
		BinaryPath:            req.BinaryPath,
		DefaultPermissionMode: req.DefaultPermissionMode,
		InjectVerdorAPI:       req.InjectVerdorApi,
		Options:               req.GetOptions(),
	}
	if req.IsolationMode != nil {
		if mode, ok := contracts.HarnessIsolationModeFromProto(*req.IsolationMode); ok {
			patch.IsolationMode = &mode
		}
	}

	var (
		resolvedID string
		updated    *contracts.HarnessConfigEntry
		err        error
	)
	if pm, ok := h.manager.(contracts.ProviderConfigManager); ok {
		resolvedID, updated, err = pm.UpdateHarnessConfigByProvider(ctx, rawProviderID, req.GetKind(), patch)
	} else {
		resolvedID = contracts.ResolveEffectiveProviderID(rawProviderID, req.GetKind())
		updated, err = h.manager.UpdateHarnessConfig(ctx, req.GetKind(), patch)
	}
	if err != nil {
		return nil, mapConfigError(err)
	}

	effectiveKind := req.GetKind()
	if effectiveKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		effectiveKind = contracts.HarnessKindForProviderID(resolvedID)
	}
	h.notifyConfigMutated()
	h.notifyHarnessConfigMutated(effectiveKind)
	h.notifyProviderConfigMutated(resolvedID)
	return &corev1.UpdateHarnessConfigResponse{
		Harness: harnessEntryToProto(resolvedID, effectiveKind, *updated),
	}, nil
}

// UpsertCustomAcpProvider 新增或增量更新用户自定义的具名外部 ACP 代理声明（远程调用受 allow_remote_update 守卫）。
func (h *ConfigServiceHandler) UpsertCustomAcpProvider(ctx context.Context, req *corev1.UpsertCustomAcpProviderRequest) (*corev1.UpsertCustomAcpProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote custom ACP provider registration is disabled by host settings"); err != nil {
		return nil, err
	}
	pm, ok := h.manager.(contracts.ProviderConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "custom ACP provider management is not supported")
	}
	summary, err := pm.UpsertCustomACPProvider(ctx, contracts.CustomACPProviderUpsert{
		Slug:              req.GetSlug(),
		DisplayName:       req.GetDisplayName(),
		Command:           req.GetCommand(),
		Args:              req.GetArgs(),
		Env:               req.GetEnv(),
		UnsetEnvKeys:      req.GetUnsetEnvKeys(),
		AllowMultiplexing: req.GetAllowMultiplexing(),
		Enabled:           req.GetEnabled(),
	})
	if err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyConfigMutated()
	if h.onCustomACPChanged != nil {
		if settingsCfg, sErr := h.manager.Settings(ctx); sErr == nil && settingsCfg != nil {
			if spec, found := settingsCfg.CustomACPProviders[summary.GetSlug()]; found {
				cp := spec
				h.onCustomACPChanged(summary.GetProviderId(), &cp)
			}
		}
	}
	h.notifyProviderConfigMutated(summary.GetProviderId())
	return &corev1.UpsertCustomAcpProviderResponse{Provider: summary}, nil
}

// DeleteCustomAcpProvider 移除指定的用户自定义外部 ACP 代理（远程调用受 allow_remote_update 守卫）。
func (h *ConfigServiceHandler) DeleteCustomAcpProvider(ctx context.Context, req *corev1.DeleteCustomAcpProviderRequest) (*corev1.DeleteCustomAcpProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	if err := h.checkRemoteHostMutationAllowed(ctx, "remote custom ACP provider deletion is disabled by host settings"); err != nil {
		return nil, err
	}
	pm, ok := h.manager.(contracts.ProviderConfigManager)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "custom ACP provider management is not supported")
	}
	deleted, resolvedID, err := pm.DeleteCustomACPProvider(ctx, req.GetProviderId())
	if err != nil {
		return nil, mapConfigError(err)
	}
	if deleted {
		h.notifyConfigMutated()
		if h.onCustomACPChanged != nil {
			h.onCustomACPChanged(resolvedID, nil)
		}
		h.notifyProviderConfigMutated(resolvedID)
	}
	return &corev1.DeleteCustomAcpProviderResponse{Deleted: deleted}, nil
}

// GetIdentity 返回当前宿主机的持久化守护进程标识、X25519 公钥信息与既有直连 TLS 证书指纹。
func (h *ConfigServiceHandler) GetIdentity(ctx context.Context, _ *corev1.GetIdentityRequest) (*corev1.GetIdentityResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	id, err := h.manager.Identity(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	certFP, _ := ReadDirectCertSHA256(h.manager.Paths())
	if certFP == "" {
		if tlsBundle, tlsErr := h.manager.DirectTLSConfig(ctx); tlsErr == nil && tlsBundle != nil {
			certFP = tlsBundle.CertSHA256
		}
	}
	return &corev1.GetIdentityResponse{
		DaemonId:                   id.DaemonID,
		HostHash:                   id.HostHash,
		Hostname:                   id.Hostname,
		StaticPublicKeyHex:         id.StaticPublicKeyHex,
		StaticPublicKeyFingerprint: id.StaticPublicKeyFingerprint,
		DirectCertSha256:           certFP,
	}, nil
}

// GetDiagnostics 委托底层配置管理器运行配置、套接字预算、全局指令与数据库完整性检查。
func (h *ConfigServiceHandler) GetDiagnostics(ctx context.Context, _ *corev1.GetDiagnosticsRequest) (*corev1.GetDiagnosticsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	diag, err := h.manager.Diagnostics(ctx, h.store)
	if err != nil {
		return nil, mapConfigError(err)
	}
	return diag, nil
}

// ResolveModelMetadata 结合本地 models.json 与远端目录缓存批量解析模型元信息。
func (h *ConfigServiceHandler) ResolveModelMetadata(ctx context.Context, req *corev1.ResolveModelMetadataRequest) (*corev1.ResolveModelMetadataResponse, error) {
	var modelsCfg *contracts.ModelsConfig
	if h.manager != nil {
		if cfg, err := h.manager.Models(ctx); err == nil {
			modelsCfg = cfg
		}
	}
	if h.modelCatalog != nil {
		if req != nil && req.GetRefreshCatalog() {
			_ = h.modelCatalog.Refresh(ctx)
		} else {
			h.modelCatalog.EnsureFreshAsync(ctx)
		}
	}
	var queries []*corev1.ModelMetadataQuery
	if req != nil {
		queries = req.GetQueries()
	}
	return modelcatalog.ResolveQueries(modelsCfg, h.modelCatalog, queries), nil
}

// ==============================
// 私有接口断言、草稿目标解析、脱敏与 gRPC 错误映射
// ==============================

var _ corev1.ConfigServiceServer = (*ConfigServiceHandler)(nil)

func (h *ConfigServiceHandler) notifyConfigMutated() {
	if h != nil && h.onConfigMutated != nil {
		h.onConfigMutated()
	}
}

func (h *ConfigServiceHandler) notifyHarnessConfigMutated(kind corev1.HarnessKind) {
	if h != nil && h.onHarnessConfigMutated != nil && kind != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		h.onHarnessConfigMutated(kind)
	}
}

func (h *ConfigServiceHandler) notifyProviderConfigMutated(providerID string) {
	if h != nil && h.onProviderConfigMutated != nil && strings.TrimSpace(providerID) != "" {
		h.onProviderConfigMutated(strings.TrimSpace(providerID))
	}
}

func (h *ConfigServiceHandler) checkRemoteHostMutationAllowed(ctx context.Context, msg string) error {
	if !contracts.IsRemoteOrigin(ctx) {
		return nil
	}
	currentSettings, err := h.manager.Settings(ctx)
	if err != nil {
		return mapConfigError(err)
	}
	_, allowRemote := contracts.ResolveUpdateConfig(currentSettings.Update)
	if !allowRemote {
		return status.Error(codes.PermissionDenied, msg)
	}
	return nil
}

func (h *ConfigServiceHandler) resolveProviderTargetForProbe(
	ctx context.Context,
	rawProviderID string,
	rawModelID string,
	rawBaseURL string,
	rawAPI string,
	reqHeaders map[string]string,
	ephemeralAPIKey string,
	authOptional bool,
) (contracts.ModelProviderConfig, *contracts.ModelProviderAuthConfig, string, error) {
	providerID := strings.TrimSpace(rawProviderID)
	modelID := strings.TrimSpace(rawModelID)
	hasDraftOverride := strings.TrimSpace(rawBaseURL) != "" ||
		strings.TrimSpace(rawAPI) != "" ||
		strings.TrimSpace(ephemeralAPIKey) != "" ||
		len(reqHeaders) > 0 ||
		authOptional

	if providerID == "" && !hasDraftOverride {
		return contracts.ModelProviderConfig{}, nil, "", status.Error(codes.InvalidArgument, "provider_id or draft base_url/api is required")
	}

	var prov contracts.ModelProviderConfig
	loadedSaved := false
	if providerID != "" {
		modelsCfg, err := h.manager.Models(ctx)
		if err != nil {
			return contracts.ModelProviderConfig{}, nil, "", mapConfigError(err)
		}
		if saved, ok := modelsCfg.Providers[providerID]; ok {
			prov = saved
			loadedSaved = true
		} else if !hasDraftOverride {
			return contracts.ModelProviderConfig{}, nil, "", status.Errorf(codes.NotFound, "provider %q not configured", providerID)
		}
	}

	if loadedSaved && modelID != "" && !hasDraftOverride {
		found := false
		for _, mdl := range prov.Models {
			if mdl.ID == modelID {
				found = true
				break
			}
		}
		if !found {
			return contracts.ModelProviderConfig{}, nil, "", status.Errorf(codes.NotFound, "model %q not found under provider %q", modelID, providerID)
		}
	}

	if strings.TrimSpace(rawBaseURL) != "" {
		prov.BaseURL = strings.TrimSpace(rawBaseURL)
	}
	if strings.TrimSpace(rawAPI) != "" {
		prov.API = NormalizeProviderAPI(rawAPI)
	} else {
		prov.API = NormalizeProviderAPI(prov.API)
	}
	if authOptional {
		prov.AuthOptional = true
	}
	if len(reqHeaders) > 0 {
		merged := make(map[string]string, len(prov.Headers)+len(reqHeaders))
		for k, v := range prov.Headers {
			merged[k] = v
		}
		for k, v := range reqHeaders {
			merged[k] = v
		}
		prov.Headers = merged
	}

	if strings.TrimSpace(ephemeralAPIKey) != "" {
		resolvedKey, err := resolveCredentialValue(ephemeralAPIKey)
		if err != nil {
			return prov, nil, modelID, fmt.Errorf("%w: %v", contracts.ErrConfigInvalid, err)
		}
		return prov, &contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  resolvedKey,
		}, modelID, nil
	}

	if providerID != "" {
		authRec, authErr := h.manager.ResolveModelAuth(ctx, providerID)
		if authErr == nil {
			return prov, authRec, modelID, nil
		}
		if prov.AuthOptional {
			return prov, nil, modelID, nil
		}
		return prov, nil, modelID, authErr
	}

	if prov.AuthOptional {
		return prov, nil, modelID, nil
	}
	return prov, nil, modelID, fmt.Errorf("%w: missing api key for draft provider", contracts.ErrPreconditionFailed)
}

func redactError(err error, secret string) string {
	if err == nil {
		return ""
	}
	return sanitizeSecretString(err.Error(), secret)
}

func mapConfigError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, contracts.ErrInvalidArgument),
		errors.Is(err, contracts.ErrConfigInvalid),
		errors.Is(err, contracts.ErrSocketPathTooLong):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, contracts.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, contracts.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, contracts.ErrPreconditionFailed),
		errors.Is(err, contracts.ErrInstructionLoad),
		errors.Is(err, contracts.ErrDaemonLocked),
		errors.Is(err, contracts.ErrCapabilityDisabled):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, contracts.ErrUnsupported):
		return status.Error(codes.Unimplemented, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// SetHubRelayConfig 写入、替换或清空 VerdorHub 中继端点与长期 vhub_ 节点凭据，并即时热启/重载/停止对应 HubConnector。
func (h *ConfigServiceHandler) SetHubRelayConfig(ctx context.Context, req *corev1.SetHubRelayConfigRequest) (*corev1.SetHubRelayConfigResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}
	if h.ephemeral {
		return nil, status.Error(codes.FailedPrecondition, "ephemeral daemon cannot bind persistent VerdorHub relay")
	}
	configurator, ok := h.manager.(contracts.HubRelayConfigurator)
	if !ok || configurator == nil {
		return nil, status.Error(codes.Unimplemented, "hub relay configurator not supported")
	}

	mut := contracts.HubRelayConfigMutation{
		HubEndpoint:        req.GetHubEndpoint(),
		RelayToken:         req.GetRelayToken(),
		Clear:              req.GetClear(),
		ReplaceHubEndpoint: req.GetReplaceHubEndpoint(),
	}
	if err := configurator.ConfigureHubRelayMutation(ctx, mut); err != nil {
		return nil, mapConfigError(err)
	}
	h.notifyConfigMutated()

	if h.hubHook != nil {
		if err := h.hubHook.ReloadHubRelay(ctx); err != nil {
			return nil, status.Errorf(codes.Internal, "reload hub relay: %v", err)
		}
	}

	st, err := h.GetHubRelayStatus(ctx, &corev1.GetHubRelayStatusRequest{})
	if err != nil {
		return nil, err
	}
	return &corev1.SetHubRelayConfigResponse{Status: st}, nil
}

// GetHubRelayStatus 返回当前守护进程的 VerdorHub 接入摘要、多 Hub 运行明细与脱敏凭据前缀（绝不泄露完整密钥）。
func (h *ConfigServiceHandler) GetHubRelayStatus(ctx context.Context, _ *corev1.GetHubRelayStatusRequest) (*corev1.GetHubRelayStatusResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	settingsCfg, err := h.manager.Settings(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	authCfg, err := h.manager.Auth(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}

	relays := ResolveConfiguredHubRelays(settingsCfg, authCfg)
	if len(relays) == 0 {
		lastReason := ""
		if h.ephemeral {
			lastReason = "ephemeral_mode"
		}
		return &corev1.GetHubRelayStatusResponse{
			Configured: false,
			State:      "stopped",
			LastReason: lastReason,
		}, nil
	}

	var (
		multiStates    map[string]HubRelayRuntimeState
		hasMultiStates bool
		legacyState    string
		legacyReason   string
	)
	if !h.ephemeral && h.hubHook != nil {
		if multiHook, ok := h.hubHook.(HubRelayMultiRuntimeHook); ok {
			multiStates = multiHook.HubRelayStates()
			hasMultiStates = true
		} else {
			legacyState, legacyReason = h.hubHook.HubRelayState()
		}
	}

	hubStatuses := make([]*corev1.HubRelayEndpointStatus, 0, len(relays))
	anyConfigured := false
	for _, r := range relays {
		if r.Configured {
			anyConfigured = true
		}
		var st, reason string
		switch {
		case h.ephemeral:
			st = "stopped"
			reason = "ephemeral_mode"
		case hasMultiStates:
			if rs, ok := multiStates[r.Endpoint]; ok {
				st = rs.State
				reason = rs.LastReason
			} else if r.Configured {
				st = "disconnected"
			} else {
				st = "stopped"
			}
		case h.hubHook != nil:
			st = legacyState
			reason = legacyReason
		case r.Configured:
			st = "disconnected"
		default:
			st = "stopped"
		}
		if st == "" {
			st = "stopped"
		}
		hubStatuses = append(hubStatuses, &corev1.HubRelayEndpointStatus{
			HubEndpoint: r.Endpoint,
			Configured:  r.Configured,
			State:       st,
			LastReason:  reason,
			TokenPrefix: r.TokenPrefix,
		})
	}

	rep := selectRepresentativeHubStatus(hubStatuses)
	return &corev1.GetHubRelayStatusResponse{
		Configured:  anyConfigured,
		HubEndpoint: rep.GetHubEndpoint(),
		State:       rep.GetState(),
		LastReason:  rep.GetLastReason(),
		TokenPrefix: rep.GetTokenPrefix(),
		Hubs:        hubStatuses,
	}, nil
}

func selectRepresentativeHubStatus(hubs []*corev1.HubRelayEndpointStatus) *corev1.HubRelayEndpointStatus {
	if len(hubs) == 0 {
		return nil
	}
	best := hubs[0]
	bestPri := hubRelayStatePriority(best.GetState())
	for _, cur := range hubs[1:] {
		if pri := hubRelayStatePriority(cur.GetState()); pri > bestPri {
			best = cur
			bestPri = pri
		}
	}
	return best
}

func hubRelayStatePriority(state string) int {
	switch state {
	case "connected":
		return 5
	case "connecting":
		return 4
	case "disconnected":
		return 3
	case "revoked":
		return 2
	case "stopped":
		return 1
	default:
		return 0
	}
}
