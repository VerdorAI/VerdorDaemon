package daemon

import (
	"context"
	"net/http"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ConfigServer adapts contracts.ConfigManager and contracts.Store to corev1.ConfigServiceServer.
type ConfigServer struct {
	corev1.UnimplementedConfigServiceServer
	config contracts.ConfigManager
	store  contracts.Store
}

// NewConfigServer constructs a ConfigServer backed by contracts.ConfigManager.
func NewConfigServer(cfg contracts.ConfigManager, store contracts.Store) *ConfigServer {
	return &ConfigServer{config: cfg, store: store}
}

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

func (s *ConfigServer) UpdateHarnessConfig(ctx context.Context, req *corev1.UpdateHarnessConfigRequest) (*corev1.UpdateHarnessConfigResponse, error) {
	if s.config == nil {
		return nil, status.Error(codes.Unimplemented, "config manager unavailable")
	}
	entry, err := s.config.UpdateHarnessConfig(ctx, req.GetKind(), contracts.HarnessConfigPatch{
		Enabled:               req.Enabled,
		BinaryPath:            req.BinaryPath,
		DefaultPermissionMode: req.DefaultPermissionMode,
		InjectZephyrAPI:       req.InjectZephyrApi,
		Options:               req.GetOptions(),
	})
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.UpdateHarnessConfigResponse{
		Harness: &corev1.HarnessConfigSummary{
			Kind:                  req.GetKind(),
			Enabled:               entry.Enabled,
			BinaryPath:            entry.BinaryPath,
			DefaultPermissionMode: entry.DefaultPermissionMode,
			InjectZephyrApi:       entry.InjectZephyrAPI,
			Options:               entry.Options,
		},
	}, nil
}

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
