package config

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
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
