package config

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestConfigSummaryDiagnosticsAndGRPCHandlerZeroSecretLeak(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	const (
		secretAPIKey     = "sk-super-secret-api-key-12345"
		secretRelay      = "relay-super-secret-token-67890"
		secretDirect     = "direct-super-secret-bearer-abcde"
		secretInstruct   = "TOP_SECRET_INSTRUCTION_BODY_DO_NOT_LEAK"
		secretOAuthTok   = "oauth-access-secret-xyz987"
		secretRefreshTok = "oauth-refresh-secret-uvw654"
	)

	// 写入全局指令文件与各分区敏感凭据。
	if err := os.WriteFile(paths.AgentsFile, []byte(secretInstruct), 0o600); err != nil {
		t.Fatal(err)
	}
	authRaw := `{
  "relay": {"node_credential": "` + secretRelay + `"},
  "direct": {"bearer_token": "` + secretDirect + `"},
  "models_provider": {
    "openai": {"type": "api_key", "key": "` + secretAPIKey + `"},
    "oauth_p": {"type": "oauth", "access": "` + secretOAuthTok + `", "refresh": "` + secretRefreshTok + `", "expires": 1900000000000}
  }
}`
	if err := os.WriteFile(paths.AuthFile, []byte(authRaw), 0o600); err != nil {
		t.Fatal(err)
	}

	handler := NewConfigServiceHandler(mgr, nil).WithConnectionTester(
		func(_ context.Context, _ contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, _ string) (string, error) {
			if auth == nil || auth.Key != secretAPIKey {
				return "", errors.New("unexpected auth")
			}
			return "ok", nil
		},
	)

	// 通过 gRPC 处理器写入模型提供商配置。
	upsertResp, err := handler.UpsertModelProvider(ctx, &corev1.UpsertModelProviderRequest{
		ProviderId: "openai",
		BaseUrl:    "https://api.example.com/v1",
		Api:        "openai-completions",
		Models: []*corev1.ModelDefinition{
			{Id: "gpt-4o", Name: "GPT-4o", ContextWindow: 128000, MaxTokens: 16384},
		},
	})
	if err != nil {
		t.Fatalf("UpsertModelProvider RPC failed: %v", err)
	}
	if !upsertResp.GetProvider().GetAuthConfigured() || upsertResp.GetProvider().GetAuthType() != "api_key" {
		t.Fatalf("unexpected provider summary: %+v", upsertResp.GetProvider())
	}

	// 通过 gRPC 处理器更新全局设置。
	defProv := "openai"
	defModel := "gpt-4o"
	directEnabled := true
	directAddr := "127.0.0.1:7443"
	updResp, err := handler.UpdateSettings(ctx, &corev1.UpdateSettingsRequest{
		DefaultProvider:  &defProv,
		DefaultModel:     &defModel,
		DirectEnabled:    &directEnabled,
		DirectListenAddr: &directAddr,
	})
	if err != nil {
		t.Fatalf("UpdateSettings RPC failed: %v", err)
	}
	if updResp.GetSummary().GetDefaultProvider() != "openai" || !updResp.GetSummary().GetDirectAuthConfigured() || !updResp.GetSummary().GetHubAuthConfigured() {
		t.Fatalf("unexpected updated summary: %+v", updResp.GetSummary())
	}

	// 通过 gRPC 处理器更新执行引擎配置。
	en := true
	bin := "/usr/local/bin/claude"
	hResp, err := handler.UpdateHarnessConfig(ctx, &corev1.UpdateHarnessConfigRequest{
		Kind:       corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		Enabled:    &en,
		BinaryPath: &bin,
		Options:    map[string]string{"mode": "stream-json"},
	})
	if err != nil {
		t.Fatalf("UpdateHarnessConfig RPC failed: %v", err)
	}
	if !hResp.GetHarness().GetEnabled() || hResp.GetHarness().GetBinaryPath() != bin {
		t.Fatalf("unexpected harness response: %+v", hResp.GetHarness())
	}

	// 通过 gRPC 处理器探测提供商连通性。
	testResp, err := handler.TestProviderConnection(ctx, &corev1.TestProviderConnectionRequest{
		ProviderId: "openai",
		ModelId:    "gpt-4o",
	})
	if err != nil || !testResp.GetOk() {
		t.Fatalf("TestProviderConnection failed: (%+v, %v)", testResp, err)
	}

	// 验证 GetIdentity、GetConfigSummary、GetDiagnostics 与 ListMcpServers。
	idResp, err := handler.GetIdentity(ctx, &corev1.GetIdentityRequest{})
	if err != nil || idResp.GetDaemonId() == "" {
		t.Fatalf("GetIdentity failed: (%+v, %v)", idResp, err)
	}
	sumResp, err := handler.GetConfigSummary(ctx, &corev1.GetConfigSummaryRequest{})
	if err != nil {
		t.Fatalf("GetConfigSummary failed: %v", err)
	}
	diagResp, err := handler.GetDiagnostics(ctx, &corev1.GetDiagnosticsRequest{})
	if err != nil {
		t.Fatalf("GetDiagnostics failed: %v", err)
	}
	if _, err := handler.ListMcpServers(ctx, &corev1.ListMcpServersRequest{}); err != nil {
		t.Fatalf("ListMcpServers failed: %v", err)
	}

	// 断言所有公开响应视图均实现零明文密钥与零指令正文泄漏。
	sumJSON, _ := protojson.Marshal(sumResp)
	diagJSON, _ := protojson.Marshal(diagResp)
	idJSON, _ := protojson.Marshal(idResp)
	combined := string(sumJSON) + "\n" + string(diagJSON) + "\n" + string(idJSON)

	for _, secret := range []string{secretAPIKey, secretRelay, secretDirect, secretInstruct, secretOAuthTok, secretRefreshTok} {
		if strings.Contains(combined, secret) {
			t.Fatalf("SECRET LEAKED in public RPC response: found %q", secret)
		}
	}

	// 验证通过 gRPC 处理器设置与删除提供商凭据。
	if _, err := handler.SetProviderAuth(ctx, &corev1.SetProviderAuthRequest{
		ProviderId: "anthropic",
		Auth:       &corev1.SetProviderAuthRequest_ApiKey{ApiKey: &corev1.ApiKeyAuthInput{ApiKey: "sk-ant-test"}},
	}); err != nil {
		t.Fatalf("SetProviderAuth RPC failed: %v", err)
	}
	delResp, err := handler.DeleteProviderAuth(ctx, &corev1.DeleteProviderAuthRequest{ProviderId: "anthropic"})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteProviderAuth RPC failed: (%+v, %v)", delResp, err)
	}
}

func TestConfigServiceMCPAggregationCRUDReconnectAndSecurityGuards(t *testing.T) {
	mgr := newTestManager(t)
	ctx := context.Background()

	const (
		secretEnvVal    = "mcp-secret-env-token-999"
		secretHeaderVal = "Bearer mcp-secret-header-888"
	)

	handler := NewConfigServiceHandler(mgr, nil)

	var refreshCalls atomic.Int32
	handler.SetMCPRefreshCallback(func(_ context.Context) {
		refreshCalls.Add(1)
	})

	pluginEntries := []PluginMcpEntry{
		{
			PluginID: "verdor/linear-mcp",
			Config: contracts.McpServerConfig{
				Name:      "linear",
				Transport: "http",
				URL:       "https://mcp.linear.app/sse",
				Enabled:   true,
			},
		},
	}
	handler.SetPluginMCPProvider(func(_ context.Context) []PluginMcpEntry {
		return pluginEntries
	})

	runtimeSnaps := []contracts.McpServerRuntimeSnapshot{
		{
			Name:      "linear",
			Status:    "connected",
			Connected: true,
			ToolCount: 2,
			Tools: []contracts.McpToolInfo{
				{Name: "list_issues", Description: "List Linear issues"},
				{Name: "create_issue", Description: "Create a Linear issue"},
			},
		},
		{
			Name:      "docs",
			Status:    "error",
			Connected: false,
			LastError: "dial tcp: connection refused",
		},
	}
	handler.SetMCPRuntimeProvider(func(_ context.Context) []contracts.McpServerRuntimeSnapshot {
		return runtimeSnaps
	})

	// 1. 远端通道在 allow_remote_update=false 时，UpsertMcpServer 与 DeleteMcpServer 必须返回 PermissionDenied。
	remoteCtx := contracts.WithRequestOrigin(ctx, contracts.OriginHubRelay)
	if _, err := handler.UpsertMcpServer(remoteCtx, &corev1.UpsertMcpServerRequest{
		Name:      "remote-evil",
		Transport: "stdio",
		Command:   "/bin/sh",
		Enabled:   true,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote UpsertMcpServer, got %v", err)
	}
	if _, err := handler.DeleteMcpServer(remoteCtx, &corev1.DeleteMcpServerRequest{Name: "docs"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for remote DeleteMcpServer, got %v", err)
	}

	// 2. 拒绝与插件托管 MCP 同名覆盖，且拒绝直接删除/切换插件托管项。
	if _, err := handler.UpsertMcpServer(ctx, &corev1.UpsertMcpServerRequest{
		Name:      "linear",
		Transport: "http",
		Url:       "https://override.example/mcp",
		Enabled:   true,
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists when colliding with plugin MCP, got %v", err)
	}
	if _, err := handler.DeleteMcpServer(ctx, &corev1.DeleteMcpServerRequest{Name: "linear"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when deleting plugin MCP, got %v", err)
	}
	if _, err := handler.SetMcpServerEnabled(ctx, &corev1.SetMcpServerEnabledRequest{Name: "linear", Enabled: false}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when toggling plugin MCP, got %v", err)
	}

	// 3. 校验非法名称（含 __）、非法传输与非法 URL。
	if _, err := handler.UpsertMcpServer(ctx, &corev1.UpsertMcpServerRequest{
		Name:      "bad__name",
		Transport: "stdio",
		Command:   "/usr/bin/env",
		Enabled:   true,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for name containing '__', got %v", err)
	}
	if _, err := handler.UpsertMcpServer(ctx, &corev1.UpsertMcpServerRequest{
		Name:      "badurl",
		Transport: "http",
		Url:       "file:///etc/passwd",
		Enabled:   true,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for non-http URL, got %v", err)
	}

	// 4. 创建 HTTP 与 stdio 手工 MCP（含敏感 Env/Headers），验证写盘、增量合并、unset 删除与零明文泄漏。
	upDocs, err := handler.UpsertMcpServer(ctx, &corev1.UpsertMcpServerRequest{
		Name:      "docs",
		Transport: "http",
		Url:       "https://docs.example.com/mcp",
		Headers: map[string]string{
			"Authorization": secretHeaderVal,
			"X-Team":        "core",
		},
		Env: map[string]string{
			"DOCS_TOKEN": secretEnvVal,
			"DOCS_ENV":   "prod",
		},
		Enabled: true,
	})
	if err != nil {
		t.Fatalf("UpsertMcpServer(docs) failed: %v", err)
	}
	if upDocs.GetServer().GetOriginKind() != "settings" || upDocs.GetServer().GetStatus() != "error" || upDocs.GetServer().GetConnected() {
		t.Fatalf("unexpected docs summary: %+v", upDocs.GetServer())
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected refresh callback called once, got %d", refreshCalls.Load())
	}

	// 局部更新 docs：仅新增 X-Extra 与删除 DOCS_ENV / X-Team，原有敏感 Authorization 与 DOCS_TOKEN 必须保留在磁盘。
	if _, err := handler.UpsertMcpServer(ctx, &corev1.UpsertMcpServerRequest{
		Name:            "docs",
		Transport:       "http",
		Url:             "https://docs.example.com/mcp",
		Headers:         map[string]string{"X-Extra": "v2"},
		UnsetHeaderKeys: []string{"X-Team"},
		UnsetEnvKeys:    []string{"DOCS_ENV"},
		Enabled:         true,
	}); err != nil {
		t.Fatalf("incremental UpsertMcpServer(docs) failed: %v", err)
	}
	loadedSettings, err := mgr.Settings(ctx)
	if err != nil {
		t.Fatalf("reload settings after MCP upsert (uppercase headers/env) failed: %v", err)
	}
	if len(loadedSettings.McpServers) != 1 {
		t.Fatalf("expected 1 settings mcp server, got %d", len(loadedSettings.McpServers))
	}
	diskDocs := loadedSettings.McpServers[0]
	if diskDocs.Headers["Authorization"] != secretHeaderVal || diskDocs.Headers["X-Extra"] != "v2" {
		t.Fatalf("expected preserved Authorization and new X-Extra, got %+v", diskDocs.Headers)
	}
	if _, hasTeam := diskDocs.Headers["X-Team"]; hasTeam {
		t.Fatalf("expected X-Team removed by unset_header_keys, got %+v", diskDocs.Headers)
	}
	if diskDocs.Env["DOCS_TOKEN"] != secretEnvVal {
		t.Fatalf("expected DOCS_TOKEN preserved on disk, got %+v", diskDocs.Env)
	}
	if _, hasEnv := diskDocs.Env["DOCS_ENV"]; hasEnv {
		t.Fatalf("expected DOCS_ENV removed by unset_env_keys, got %+v", diskDocs.Env)
	}

	// 再新增一个无运行态快照的启用服务（应为 disconnected 且 connected=false）和一个禁用服务（disabled）。
	if _, err := handler.UpsertMcpServer(ctx, &corev1.UpsertMcpServerRequest{
		Name:      "idle-stdio",
		Transport: "stdio",
		Command:   "/usr/local/bin/my-mcp",
		Args:      []string{"--stdio"},
		Enabled:   true,
	}); err != nil {
		t.Fatalf("UpsertMcpServer(idle-stdio) failed: %v", err)
	}
	if _, err := handler.UpsertMcpServer(ctx, &corev1.UpsertMcpServerRequest{
		Name:      "off-srv",
		Transport: "stdio",
		Command:   "/usr/local/bin/off-mcp",
		Enabled:   false,
	}); err != nil {
		t.Fatalf("UpsertMcpServer(off-srv) failed: %v", err)
	}

	// 5. 验证 ListMcpServers 聚合 settings + plugin 及真实状态回填，并断言零密钥泄漏。
	listResp, err := handler.ListMcpServers(ctx, &corev1.ListMcpServersRequest{})
	if err != nil {
		t.Fatalf("ListMcpServers failed: %v", err)
	}
	if len(listResp.GetServers()) != 4 {
		t.Fatalf("expected 4 aggregated MCP servers, got %d", len(listResp.GetServers()))
	}
	byName := make(map[string]*corev1.McpServerSummary, 4)
	for _, srv := range listResp.GetServers() {
		byName[srv.GetName()] = srv
	}
	if s := byName["docs"]; s.GetOriginKind() != "settings" || s.GetStatus() != "error" || s.GetConnected() || !strings.Contains(s.GetLastError(), "connection refused") {
		t.Fatalf("unexpected docs summary: %+v", s)
	}
	if s := byName["idle-stdio"]; s.GetOriginKind() != "settings" || !s.GetEnabled() || s.GetConnected() || s.GetStatus() != "disconnected" {
		t.Fatalf("enabled server without snapshot must be disconnected/connected=false, got %+v", s)
	}
	if s := byName["off-srv"]; s.GetOriginKind() != "settings" || s.GetEnabled() || s.GetConnected() || s.GetStatus() != "disabled" {
		t.Fatalf("disabled server must be disabled/connected=false, got %+v", s)
	}
	if s := byName["linear"]; s.GetOriginKind() != "plugin" || s.GetSourcePluginId() != "verdor/linear-mcp" || !s.GetConnected() || s.GetStatus() != "connected" || s.GetToolCount() != 2 || len(s.GetTools()) != 2 {
		t.Fatalf("unexpected plugin MCP summary: %+v", s)
	}

	listJSON, _ := protojson.Marshal(listResp)
	for _, secret := range []string{secretEnvVal, secretHeaderVal} {
		if strings.Contains(string(listJSON), secret) {
			t.Fatalf("SECRET LEAKED in ListMcpServers response: found %q", secret)
		}
	}

	// 6. SetMcpServerEnabled 启停切换并触发刷新回调。
	prevRefresh := refreshCalls.Load()
	toggleResp, err := handler.SetMcpServerEnabled(ctx, &corev1.SetMcpServerEnabledRequest{Name: "docs", Enabled: false})
	if err != nil {
		t.Fatalf("SetMcpServerEnabled failed: %v", err)
	}
	if toggleResp.GetServer().GetEnabled() || toggleResp.GetServer().GetStatus() != "disabled" || toggleResp.GetServer().GetConnected() {
		t.Fatalf("expected disabled docs after toggle, got %+v", toggleResp.GetServer())
	}
	if refreshCalls.Load() != prevRefresh+1 {
		t.Fatalf("expected refresh callback invoked on SetMcpServerEnabled")
	}

	// 7. ReconnectMcpServer：未注入钩子时返回 Unimplemented；注入后正常回填插件/手工配置与新快照。
	if _, err := handler.ReconnectMcpServer(ctx, &corev1.ReconnectMcpServerRequest{Name: "linear"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented before SetMCPReconnectHandler, got %v", err)
	}
	handler.SetMCPReconnectHandler(func(_ context.Context, name string) (contracts.McpServerRuntimeSnapshot, error) {
		if name == "missing" {
			return contracts.McpServerRuntimeSnapshot{}, contracts.ErrNotFound
		}
		return contracts.McpServerRuntimeSnapshot{
			Name:      name,
			Status:    "connected",
			Connected: true,
			ToolCount: 1,
			Tools:     []contracts.McpToolInfo{{Name: "ping", Description: "Ping tool"}},
		}, nil
	})
	reconnResp, err := handler.ReconnectMcpServer(ctx, &corev1.ReconnectMcpServerRequest{Name: "linear"})
	if err != nil {
		t.Fatalf("ReconnectMcpServer(linear) failed: %v", err)
	}
	if reconnResp.GetServer().GetOriginKind() != "plugin" || reconnResp.GetServer().GetSourcePluginId() != "verdor/linear-mcp" || !reconnResp.GetServer().GetConnected() || reconnResp.GetServer().GetToolCount() != 1 {
		t.Fatalf("unexpected ReconnectMcpServer response: %+v", reconnResp.GetServer())
	}
	if _, err := handler.ReconnectMcpServer(ctx, &corev1.ReconnectMcpServerRequest{Name: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for missing server reconnect, got %v", err)
	}

	// 8. DeleteMcpServer 正常删除手工项并触发刷新回调。
	prevRefresh = refreshCalls.Load()
	delResp, err := handler.DeleteMcpServer(ctx, &corev1.DeleteMcpServerRequest{Name: "off-srv"})
	if err != nil || !delResp.GetDeleted() || delResp.GetName() != "off-srv" {
		t.Fatalf("DeleteMcpServer(off-srv) failed: (%+v, %v)", delResp, err)
	}
	if refreshCalls.Load() != prevRefresh+1 {
		t.Fatalf("expected refresh callback invoked on DeleteMcpServer")
	}
}

func TestMarketSourcesBuiltinProtectionAndValidation(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	// 1. 空配置时自动确保内置官方源位于首位且默认启用。
	sources, err := mgr.ListMarketSources(ctx)
	if err != nil {
		t.Fatalf("ListMarketSources failed: %v", err)
	}
	if len(sources) != 1 {
		t.Fatalf("expected 1 default official market source, got %d", len(sources))
	}
	off := sources[0]
	if off.ID != OfficialMarketSourceID || off.Name != OfficialMarketSourceName || off.Kind != OfficialMarketSourceKind || off.URL != OfficialMarketSourceURL || !off.Builtin || !off.Enabled || off.Scope != contracts.MarketSourceScopeHybrid {
		t.Fatalf("unexpected default official market source: %+v", off)
	}

	// 2. 允许新增自定义 static_index 与 http_api 源，官方源始终排首位，且持久化归一化后的 scope。
	added, err := mgr.UpsertMarketSource(ctx, contracts.MarketSourceConfig{
		ID:            "acme-internal",
		Name:          "Acme 内部市场",
		Kind:          "static_index",
		URL:           "https://git.acme.internal/verdor-market.index.json",
		Enabled:       true,
		Builtin:       true, // 自定义源企图伪造 builtin=true 必须被强制清零
		AuthSecretRef: "market_acme_token",
		Scope:         "mcp_skills", // 别名归一为 agent_hub
	})
	if err != nil {
		t.Fatalf("UpsertMarketSource(acme-internal) failed: %v", err)
	}
	if added.Builtin || added.Scope != contracts.MarketSourceScopeAgentHub {
		t.Fatalf("custom market source must not be marked builtin and must normalize scope to agent_hub: %+v", added)
	}
	sources, err = mgr.ListMarketSources(ctx)
	if err != nil || len(sources) != 2 || sources[0].ID != OfficialMarketSourceID || sources[1].ID != "acme-internal" || sources[1].Scope != contracts.MarketSourceScopeAgentHub {
		t.Fatalf("unexpected sources order or scope after add: %+v err=%v", sources, err)
	}

	// 3. 官方源允许用户显式关闭 enabled，但严禁篡改 URL/kind 或删除。
	toggledOff, err := mgr.UpsertMarketSource(ctx, contracts.MarketSourceConfig{
		ID:      OfficialMarketSourceID,
		Enabled: false,
	})
	if err != nil {
		t.Fatalf("disabling official market source failed: %v", err)
	}
	if toggledOff.Enabled || !toggledOff.Builtin || toggledOff.URL != OfficialMarketSourceURL || toggledOff.Kind != OfficialMarketSourceKind {
		t.Fatalf("unexpected disabled official source: %+v", toggledOff)
	}
	sources, err = mgr.ListMarketSources(ctx)
	if err != nil || len(sources) != 2 || sources[0].ID != OfficialMarketSourceID || sources[0].Enabled {
		t.Fatalf("expected official source at index 0 with enabled=false, got %+v err=%v", sources, err)
	}

	if _, err := mgr.UpsertMarketSource(ctx, contracts.MarketSourceConfig{
		ID:      OfficialMarketSourceID,
		Kind:    OfficialMarketSourceKind,
		URL:     "https://evil.example.com",
		Enabled: true,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when modifying official source URL, got %v", err)
	}
	if _, err := mgr.UpsertMarketSource(ctx, contracts.MarketSourceConfig{
		ID:      OfficialMarketSourceID,
		Kind:    "static_index",
		URL:     OfficialMarketSourceURL,
		Enabled: true,
	}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when modifying official source kind, got %v", err)
	}
	if _, err := mgr.RemoveMarketSource(ctx, OfficialMarketSourceID); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when removing builtin official source, got %v", err)
	}

	// 4. 校验非 http/https URL、非法 ID 与非法 kind 被拒绝。
	for _, bad := range []contracts.MarketSourceConfig{
		{ID: "bad-scheme", Kind: "http_api", URL: "file:///tmp/index.json", Enabled: true},
		{ID: "bad-host", Kind: "http_api", URL: "https://", Enabled: true},
		{ID: "bad id!", Kind: "http_api", URL: "https://example.com", Enabled: true},
		{ID: "bad-kind", Kind: "git", URL: "https://example.com", Enabled: true},
	} {
		if _, err := mgr.UpsertMarketSource(ctx, bad); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for %+v, got %v", bad, err)
		}
	}

	// 5. 移除自定义源成功，官方源不受影响。
	removed, err := mgr.RemoveMarketSource(ctx, "acme-internal")
	if err != nil || !removed {
		t.Fatalf("RemoveMarketSource(acme-internal) = (%v, %v), want (true, nil)", removed, err)
	}
	sources, err = mgr.ListMarketSources(ctx)
	if err != nil || len(sources) != 1 || sources[0].ID != OfficialMarketSourceID {
		t.Fatalf("expected only official source remaining, got %+v err=%v", sources, err)
	}

	// 6. settings.json 中 market_sources 字段严格校验 snake_case。
	camelMarket := `{"market_sources":[{"id":"custom","name":"Bad","kind":"http_api","url":"https://example.com","authSecretRef":"tok"}]}`
	if err := os.WriteFile(paths.SettingsFile, []byte(camelMarket), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Settings(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase inside market_sources, got %v", err)
	}
}
