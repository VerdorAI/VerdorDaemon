package config

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ corev1.ConfigServiceServer = (*ConfigServiceHandler)(nil)

// ProviderConnectionTester probes connectivity to a configured provider endpoint.
type ProviderConnectionTester func(ctx context.Context, provider contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, modelID string) (string, error)

// ConfigServiceHandler implements zephyr.core.v1.ConfigServiceServer.
type ConfigServiceHandler struct {
	corev1.UnimplementedConfigServiceServer

	manager contracts.ConfigManager
	store   contracts.Store
	tester  ProviderConnectionTester
}

// NewConfigServiceHandler constructs a ConfigService gRPC handler backed by ConfigManager and Store.
func NewConfigServiceHandler(manager contracts.ConfigManager, store contracts.Store) *ConfigServiceHandler {
	return &ConfigServiceHandler{
		manager: manager,
		store:   store,
		tester:  defaultProviderConnectionTester,
	}
}

// WithConnectionTester overrides the connection probe used by TestProviderConnection.
func (h *ConfigServiceHandler) WithConnectionTester(fn ProviderConnectionTester) *ConfigServiceHandler {
	if fn != nil {
		h.tester = fn
	}
	return h
}

func (h *ConfigServiceHandler) GetConfigSummary(ctx context.Context, _ *corev1.GetConfigSummaryRequest) (*corev1.GetConfigSummaryResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	summary, err := h.manager.ConfigSummary(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	return summary, nil
}

func (h *ConfigServiceHandler) UpdateSettings(ctx context.Context, req *corev1.UpdateSettingsRequest) (*corev1.UpdateSettingsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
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
	if _, err := h.manager.UpdateSettings(ctx, patch); err != nil {
		return nil, mapConfigError(err)
	}
	summary, err := h.manager.ConfigSummary(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	return &corev1.UpdateSettingsResponse{Summary: summary}, nil
}

func (h *ConfigServiceHandler) UpsertModelProvider(ctx context.Context, req *corev1.UpsertModelProviderRequest) (*corev1.UpsertModelProviderResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	providerID := strings.TrimSpace(req.GetProviderId())
	cfg := contracts.ModelProviderConfig{
		BaseURL: strings.TrimSpace(req.GetBaseUrl()),
		API:     strings.TrimSpace(req.GetApi()),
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
	authCfg, err := h.manager.Auth(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	return &corev1.UpsertModelProviderResponse{
		Provider: buildProviderSummary(providerID, *updated, authCfg),
	}, nil
}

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
	return &corev1.SetProviderAuthResponse{
		ProviderId:        providerID,
		AuthConfigured:    true,
		AuthType:          authRec.Type,
		AuthExpiresUnixMs: authRec.Expires,
	}, nil
}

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
	return &corev1.DeleteProviderAuthResponse{Deleted: deleted}, nil
}

func (h *ConfigServiceHandler) TestProviderConnection(ctx context.Context, req *corev1.TestProviderConnectionRequest) (*corev1.TestProviderConnectionResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetProviderId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "provider_id is required")
	}

	providerID := strings.TrimSpace(req.GetProviderId())
	modelsCfg, err := h.manager.Models(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	prov, ok := modelsCfg.Providers[providerID]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "provider %q not configured", providerID)
	}

	modelID := strings.TrimSpace(req.GetModelId())
	if modelID != "" {
		found := false
		for _, mdl := range prov.Models {
			if mdl.ID == modelID {
				found = true
				break
			}
		}
		if !found {
			return nil, status.Errorf(codes.NotFound, "model %q not found under provider %q", modelID, providerID)
		}
	}

	authRec, authErr := h.manager.ResolveModelAuth(ctx, providerID)
	if authErr != nil {
		return &corev1.TestProviderConnectionResponse{
			Ok:      false,
			Message: "credentials unavailable: " + redactError(authErr),
		}, nil
	}

	start := time.Now()
	msg, testErr := h.tester(ctx, prov, authRec, modelID)
	latency := time.Since(start).Milliseconds()
	if testErr != nil {
		return &corev1.TestProviderConnectionResponse{
			Ok:        false,
			LatencyMs: latency,
			Message:   redactError(testErr),
		}, nil
	}
	return &corev1.TestProviderConnectionResponse{
		Ok:        true,
		LatencyMs: latency,
		Message:   msg,
	}, nil
}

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
		})
	}
	return resp, nil
}

func (h *ConfigServiceHandler) UpdateHarnessConfig(ctx context.Context, req *corev1.UpdateHarnessConfigRequest) (*corev1.UpdateHarnessConfigResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	if req == nil || req.GetKind() == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "harness kind is required")
	}

	patch := contracts.HarnessConfigPatch{
		Enabled:               req.Enabled,
		BinaryPath:            req.BinaryPath,
		DefaultPermissionMode: req.DefaultPermissionMode,
		InjectZephyrAPI:       req.InjectZephyrApi,
		Options:               req.GetOptions(),
	}
	updated, err := h.manager.UpdateHarnessConfig(ctx, req.GetKind(), patch)
	if err != nil {
		return nil, mapConfigError(err)
	}
	return &corev1.UpdateHarnessConfigResponse{
		Harness: harnessEntryToProto(req.GetKind(), *updated),
	}, nil
}

func (h *ConfigServiceHandler) GetIdentity(ctx context.Context, _ *corev1.GetIdentityRequest) (*corev1.GetIdentityResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "config manager not configured")
	}
	id, err := h.manager.Identity(ctx)
	if err != nil {
		return nil, mapConfigError(err)
	}
	certFP, _ := ReadDirectCertSHA256(h.manager.Paths())
	return &corev1.GetIdentityResponse{
		DaemonId:                   id.DaemonID,
		HostHash:                   id.HostHash,
		Hostname:                   id.Hostname,
		StaticPublicKeyHex:         id.StaticPublicKeyHex,
		StaticPublicKeyFingerprint: id.StaticPublicKeyFingerprint,
		DirectCertSha256:           certFP,
	}, nil
}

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

func defaultProviderConnectionTester(ctx context.Context, prov contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, _ string) (string, error) {
	rawURL := strings.TrimSpace(prov.BaseURL)
	if rawURL == "" {
		return "", fmt.Errorf("provider base_url is not configured")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("invalid provider base_url")
	}

	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	if auth != nil {
		if auth.Type == "api_key" && auth.Key != "" {
			req.Header.Set("Authorization", "Bearer "+auth.Key)
		} else if auth.Type == "oauth" && auth.Access != "" {
			req.Header.Set("Authorization", "Bearer "+auth.Access)
		}
	}

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("endpoint unreachable: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return "", fmt.Errorf("authentication rejected (HTTP %d)", resp.StatusCode)
	}
	return fmt.Sprintf("reachable (HTTP %d)", resp.StatusCode), nil
}

func redactError(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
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
		errors.Is(err, contracts.ErrDaemonLocked):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, contracts.ErrUnsupported):
		return status.Error(codes.Unimplemented, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
