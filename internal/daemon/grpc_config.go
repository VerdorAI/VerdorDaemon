package daemon

import (
	"context"
	"net/http"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ConfigServer 将 [contracts.ConfigManager] 与 [contracts.Store] 适配为 [corev1.ConfigServiceServer]。
//
// 当底层 config 管理器为 nil 时，除 ListMcpServers 返回空列表外，其余写操作或查询均返回 [codes.Unimplemented]。
type ConfigServer struct {
	corev1.UnimplementedConfigServiceServer
	config contracts.ConfigManager // 全局配置、认证与 TLS 证书管理器
	store  contracts.Store         // 持久化存储接口，用于获取运行诊断统计
}

// NewConfigServer 构造基于 cfg 与 store 的 [ConfigServer] 实例。
func NewConfigServer(cfg contracts.ConfigManager, store contracts.Store) *ConfigServer {
	return &ConfigServer{config: cfg, store: store}
}

// GetConfigSummary 读取当前守护进程的聚合配置摘要（不含敏感密钥原文）。
func (s *ConfigServer) GetConfigSummary(ctx context.Context, _ *corev1.GetConfigSummaryRequest) (*corev1.GetConfigSummaryResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	resp, err := s.config.ConfigSummary(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

// UpdateSettings 对全局基础设置应用选择性字段补丁，并返回更新后的聚合配置摘要。
func (s *ConfigServer) UpdateSettings(ctx context.Context, req *corev1.UpdateSettingsRequest) (*corev1.UpdateSettingsResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	patch := contracts.SettingsPatch{
		DefaultProvider:      req.DefaultProvider,
		DefaultModel:         req.DefaultModel,
		DefaultThinkingLevel: req.DefaultThinkingLevel,
		DirectListenAddr:     req.DirectListenAddr,
		DirectEnabled:        req.DirectEnabled,
		HubEndpoint:          req.HubEndpoint,
		SocketPath:           req.SocketPath,
	}
	if _, err := s.config.UpdateSettings(ctx, patch); err != nil {
		return nil, mapDomainError(err)
	}
	summary, err := s.config.ConfigSummary(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.UpdateSettingsResponse{Summary: summary}, nil
}

// UpsertModelProvider 新增或更新指定模型提供商配置及其模型目录，并回填当前认证状态。
//
// 若 provider_id 为空，返回 [codes.InvalidArgument]。
func (s *ConfigServer) UpsertModelProvider(ctx context.Context, req *corev1.UpsertModelProviderRequest) (*corev1.UpsertModelProviderResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	if req.GetProviderId() == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	models := make([]contracts.ModelEntryConfig, 0, len(req.GetModels()))
	for _, m := range req.GetModels() {
		entry := contracts.ModelEntryConfig{
			ID:            m.GetId(),
			Name:          m.GetName(),
			Reasoning:     m.GetReasoning(),
			Input:         append([]string(nil), m.GetInput()...),
			ContextWindow: m.GetContextWindow(),
			MaxTokens:     m.GetMaxTokens(),
			API:           m.GetApi(),
			BaseURL:       m.GetBaseUrl(),
		}
		if c := m.GetCost(); c != nil {
			entry.Cost = &contracts.ModelCostEntry{
				Input:      c.GetInput(),
				Output:     c.GetOutput(),
				CacheRead:  c.GetCacheRead(),
				CacheWrite: c.GetCacheWrite(),
			}
		}
		models = append(models, entry)
	}
	updated, err := s.config.UpsertModelProvider(ctx, req.GetProviderId(), contracts.ModelProviderConfig{
		BaseURL: req.GetBaseUrl(),
		API:     req.GetApi(),
		Headers: req.GetHeaders(),
		Models:  models,
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	authCfg, _ := s.config.ResolveModelAuth(ctx, req.GetProviderId())
	out := &corev1.ModelProviderSummary{
		ProviderId: req.GetProviderId(),
		BaseUrl:    updated.BaseURL,
		Api:        updated.API,
		Models:     req.GetModels(),
	}
	if authCfg != nil {
		out.AuthConfigured = true
		out.AuthType = authCfg.Type
		out.AuthExpiresUnixMs = authCfg.Expires
	}
	return &corev1.UpsertModelProviderResponse{Provider: out}, nil
}

// SetProviderAuth 为指定模型提供商写入 API Key 或 OAuth 凭据。
//
// 当 provider_id 为空或未提供认证载荷时返回 [codes.InvalidArgument]。
func (s *ConfigServer) SetProviderAuth(ctx context.Context, req *corev1.SetProviderAuthRequest) (*corev1.SetProviderAuthResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	if req.GetProviderId() == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}
	var auth contracts.ModelProviderAuthConfig
	switch a := req.Auth.(type) {
	case *corev1.SetProviderAuthRequest_ApiKey:
		auth = contracts.ModelProviderAuthConfig{
			Type: "api_key",
			Key:  a.ApiKey.GetApiKey(),
		}
	case *corev1.SetProviderAuthRequest_Oauth:
		auth = contracts.ModelProviderAuthConfig{
			Type:    "oauth",
			Access:  a.Oauth.GetAccessToken(),
			Refresh: a.Oauth.GetRefreshToken(),
			Expires: a.Oauth.GetExpiresUnixMs(),
			Extra:   a.Oauth.GetExtra(),
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "auth payload is required")
	}
	if err := s.config.SetProviderAuth(ctx, req.GetProviderId(), auth); err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.SetProviderAuthResponse{
		ProviderId:        req.GetProviderId(),
		AuthConfigured:    true,
		AuthType:          auth.Type,
		AuthExpiresUnixMs: auth.Expires,
	}, nil
}

// DeleteProviderAuth 删除指定模型提供商已保存的认证凭据。
func (s *ConfigServer) DeleteProviderAuth(ctx context.Context, req *corev1.DeleteProviderAuthRequest) (*corev1.DeleteProviderAuthResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	deleted, err := s.config.DeleteProviderAuth(ctx, req.GetProviderId())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.DeleteProviderAuthResponse{Deleted: deleted}, nil
}

// TestProviderConnection 对已配置模型提供商的 BaseURL 发起 5 秒超时的 HTTP HEAD 连通性探测。
//
// 提供商不存在时返回 [codes.NotFound]；网络探测失败或返回 5xx 状态码时不报错，而是通过响应中 Ok=false 与诊断信息反馈。
func (s *ConfigServer) TestProviderConnection(ctx context.Context, req *corev1.TestProviderConnectionRequest) (*corev1.TestProviderConnectionResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	modelsCfg, err := s.config.Models(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	prov, ok := modelsCfg.Providers[req.GetProviderId()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "provider %q not found", req.GetProviderId())
	}
	if prov.BaseURL == "" {
		return &corev1.TestProviderConnectionResponse{Ok: false, Message: "base_url is empty"}, nil
	}
	start := time.Now()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodHead, prov.BaseURL, nil)
	if err != nil {
		return &corev1.TestProviderConnectionResponse{Ok: false, Message: err.Error()}, nil
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(httpReq)
	latency := time.Since(start).Milliseconds()
	if err != nil {
		return &corev1.TestProviderConnectionResponse{Ok: false, LatencyMs: latency, Message: err.Error()}, nil
	}
	_ = resp.Body.Close()
	return &corev1.TestProviderConnectionResponse{
		Ok:        resp.StatusCode < 500,
		LatencyMs: latency,
		Message:   resp.Status,
	}, nil
}

// ListMcpServers 列举当前配置中的所有 MCP 服务条目；当 config 为 nil 时返回空列表。
func (s *ConfigServer) ListMcpServers(ctx context.Context, _ *corev1.ListMcpServersRequest) (*corev1.ListMcpServersResponse, error) {
	if s.config == nil {
		return &corev1.ListMcpServersResponse{}, nil
	}
	servers, err := s.config.ListMcpServers(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	out := make([]*corev1.McpServerSummary, 0, len(servers))
	for _, srv := range servers {
		target := srv.URL
		if target == "" {
			target = srv.Command
		}
		out = append(out, &corev1.McpServerSummary{
			Name:      srv.Name,
			Transport: srv.Transport,
			Target:    target,
			Connected: srv.Enabled,
		})
	}
	return &corev1.ListMcpServersResponse{Servers: out}, nil
}

// UpdateHarnessConfig 更新指定类型 Harness 的配置项并返回更新后的配置摘要。
func (s *ConfigServer) UpdateHarnessConfig(ctx context.Context, req *corev1.UpdateHarnessConfigRequest) (*corev1.UpdateHarnessConfigResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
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
	entry, err := s.config.UpdateHarnessConfig(ctx, req.GetKind(), patch)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.UpdateHarnessConfigResponse{
		Harness: &corev1.HarnessConfigSummary{
			Kind:                  req.GetKind(),
			Enabled:               entry.Enabled,
			BinaryPath:            entry.BinaryPath,
			DefaultPermissionMode: entry.DefaultPermissionMode,
			InjectVerdorApi:       entry.InjectVerdorAPI,
			Options:               entry.Options,
			IsolationMode:         contracts.HarnessIsolationModeToProto(entry.IsolationMode),
		},
	}, nil
}

// GetIdentity 返回守护进程宿主机身份、公钥指纹以及 Direct TLS 证书的 SHA-256 指纹。
func (s *ConfigServer) GetIdentity(ctx context.Context, _ *corev1.GetIdentityRequest) (*corev1.GetIdentityResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	ident, err := s.config.Identity(ctx)
	if err != nil {
		return nil, mapDomainError(err)
	}
	var certSHA string
	if tlsBundle, tlsErr := s.config.DirectTLSConfig(ctx); tlsErr == nil && tlsBundle != nil {
		certSHA = tlsBundle.CertSHA256
	}
	return &corev1.GetIdentityResponse{
		DaemonId:                   ident.DaemonID,
		HostHash:                   ident.HostHash,
		Hostname:                   ident.Hostname,
		StaticPublicKeyHex:         ident.StaticPublicKeyHex,
		StaticPublicKeyFingerprint: ident.StaticPublicKeyFingerprint,
		DirectCertSha256:           certSHA,
	}, nil
}

// GetDiagnostics 收集并返回配置路径、存储完整性及运行时诊断信息。
func (s *ConfigServer) GetDiagnostics(ctx context.Context, _ *corev1.GetDiagnosticsRequest) (*corev1.GetDiagnosticsResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	resp, err := s.config.Diagnostics(ctx, s.store)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}
