package platformai

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

func setupContextSummaryConfig(t *testing.T, enabled bool, modelID string, features map[string]bool) *config.Manager {
	t.Helper()
	m := newTestConfigManager(t)
	ctx := context.Background()
	if err := m.SetProviderAuth(ctx, "anthropic", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-ant-secret-summary-key-9876543210",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.UpsertModelProvider(ctx, "anthropic", contracts.ModelProviderConfig{
		DisplayName: "Anthropic",
		API:         config.APIAnthropicMessages,
		BaseURL:     "https://api.anthropic.com",
		Models: []contracts.ModelEntryConfig{
			{ID: "claude-haiku-4-5", Name: "Claude Haiku 4.5", ContextWindow: 200000, MaxTokens: 8192},
			{ID: "claude-sonnet-4-5", Name: "Claude Sonnet 4.5", ContextWindow: 200000, MaxTokens: 16384},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       enabled,
			ProviderID:    "anthropic",
			ModelID:       modelID,
			ThinkingLevel: "off",
			Features:      features,
		},
	}); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestContextSummary_InspectAndPrepare_AuthorizationAndRedaction(t *testing.T) {
	ctx := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)

	// 1. 总开关开启但 context_summary 未显式授权时必须拒绝。
	m := setupContextSummaryConfig(t, true, "claude-haiku-4-5", map[string]bool{
		string(FeatureAutoTitle): true,
	})
	r := NewRunner(m)
	if r.IsFeatureEnabled(ctx, FeatureContextSummary) {
		t.Fatal("expected FeatureContextSummary disabled without explicit grant")
	}
	if _, err := r.InspectContextSummary(ctx); !errors.Is(err, contracts.ErrCapabilityDisabled) {
		t.Fatalf("expected ErrCapabilityDisabled, got %v", err)
	}
	if _, _, err := r.PrepareContextSummary(ctx); !errors.Is(err, contracts.ErrCapabilityDisabled) {
		t.Fatalf("expected ErrCapabilityDisabled, got %v", err)
	}
	// 直接绕过 Assistance 调用 Invoke 也必须被拦截。
	if _, err := r.Invoke(ctx, InvokeRequest{
		Feature:    FeatureContextSummary,
		UserPrompt: "summarize this",
	}); !errors.Is(err, contracts.ErrCapabilityDisabled) {
		t.Fatalf("expected direct Invoke without grant to fail with ErrCapabilityDisabled, got %v", err)
	}

	// 2. 显式开启 context_summary 后可正常检视与签发，且返回指纹确定且不含明文密钥。
	if _, err := m.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderID:    "anthropic",
			ModelID:       "claude-haiku-4-5",
			ThinkingLevel: "off",
			Features:      map[string]bool{string(FeatureContextSummary): true},
		},
	}); err != nil {
		t.Fatal(err)
	}

	inspected, err := r.InspectContextSummary(ctx)
	if err != nil {
		t.Fatalf("InspectContextSummary failed: %v", err)
	}
	grant, prepared, err := r.PrepareContextSummary(ctx)
	if err != nil {
		t.Fatalf("PrepareContextSummary failed: %v", err)
	}
	if !grant.Valid(ctx) {
		t.Fatal("expected newly prepared grant to be valid")
	}
	if inspected.RecipientFingerprint == "" || inspected.RecipientFingerprint != prepared.RecipientFingerprint {
		t.Fatalf("fingerprint mismatch: inspect=%q prepare=%q", inspected.RecipientFingerprint, prepared.RecipientFingerprint)
	}
	if prepared.ProviderID != "anthropic" || prepared.ModelID != "claude-haiku-4-5" {
		t.Fatalf("unexpected recipient provider/model: %+v", prepared)
	}
	if prepared.ContextWindowTokens != 200000 || prepared.MaxOutputTokens != 8192 {
		t.Fatalf("unexpected window/output: %+v", prepared)
	}
	if prepared.DisplayLabel != "Anthropic · API 密钥" {
		t.Fatalf("unexpected display label: %q", prepared.DisplayLabel)
	}
	// 严禁在接收方字段中泄漏任何密钥原文。
	joined := strings.Join([]string{
		prepared.ProviderID, prepared.ModelID, prepared.DisplayLabel,
		prepared.ProviderLabel, prepared.AccountAlias, prepared.RecipientFingerprint,
	}, " ")
	if strings.Contains(joined, "sk-ant-") || strings.Contains(joined, "9876543210") {
		t.Fatalf("recipient leaked secret material: %q", joined)
	}
}

func TestContextSummary_SummarizeChunk_ZeroToolsAndDriftDetection(t *testing.T) {
	ctx := context.Background()
	m := setupContextSummaryConfig(t, true, "claude-haiku-4-5", map[string]bool{
		string(FeatureContextSummary): true,
	})

	var gotToolChoice string
	var gotModel string
	r := NewRunner(m).WithClientBuilder(func(target ResolvedModelTarget) (bamboo.BambooClient, error) {
		gotModel = target.ModelID
		return &mockBambooClient{
			completeFn: func(_ context.Context, _ []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (*bamboo.Response, error) {
				if len(cfg.Tools) != 0 {
					t.Fatalf("expected zero tools, got %d", len(cfg.Tools))
				}
				gotToolChoice = cfg.ToolChoice
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("  ## 当前目标\n完成测试  ")},
					Usage:   bamboo.Usage{InputTokens: 120, OutputTokens: 45},
				}, nil
			},
		}, nil
	})

	grant, _, err := r.PrepareContextSummary(ctx)
	if err != nil {
		t.Fatalf("PrepareContextSummary failed: %v", err)
	}

	res, err := grant.SummarizeContinuationChunk(ctx, "只读摘要系统指令", "第一轮对话内容", 1024)
	if err != nil {
		t.Fatalf("SummarizeContinuationChunk failed: %v", err)
	}
	if gotToolChoice != "" || gotModel != "claude-haiku-4-5" {
		t.Fatalf("unexpected request routing: toolChoice=%q model=%q", gotToolChoice, gotModel)
	}
	if res.Text != "## 当前目标\n完成测试" {
		t.Fatalf("unexpected trimmed text: %q", res.Text)
	}
	if res.InputTokens != 120 || res.OutputTokens != 45 || res.ProviderID != "anthropic" || res.ModelID != "claude-haiku-4-5" {
		t.Fatalf("unexpected usage result: %+v", res)
	}

	// 模拟配置漂移（切换摘要模型）：既有的 grant 必须立即失效且拒绝再次调用。
	if _, err := m.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderID:    "anthropic",
			ModelID:       "claude-sonnet-4-5",
			ThinkingLevel: "off",
			Features:      map[string]bool{string(FeatureContextSummary): true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if grant.Valid(ctx) {
		t.Fatal("expected grant invalid after model drift")
	}
	if _, err := grant.SummarizeContinuationChunk(ctx, "sys", "user", 512); !errors.Is(err, contracts.ErrCapabilityDisabled) {
		t.Fatalf("expected ErrCapabilityDisabled after drift, got %v", err)
	}

	// 模拟调用进行中发生配置漂移（Complete 返回前修改开关）：必须在返回后复验拦截。
	grant2, _, err := r.PrepareContextSummary(ctx)
	if err != nil {
		t.Fatalf("PrepareContextSummary(2) failed: %v", err)
	}
	r.WithClientBuilder(func(_ ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &mockBambooClient{
			completeFn: func(c context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
				_, _ = m.UpdateSettings(c, contracts.SettingsPatch{
					BambooCapabilities: &contracts.BambooCapabilitiesConfig{
						Enabled:    true,
						ProviderID: "anthropic",
						ModelID:    "claude-sonnet-4-5",
						Features:   map[string]bool{string(FeatureContextSummary): false},
					},
				})
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("should be discarded")},
					Usage:   bamboo.Usage{InputTokens: 10, OutputTokens: 5},
				}, nil
			},
		}, nil
	})
	if res2, err := grant2.SummarizeContinuationChunk(ctx, "sys", "secret-body", 512); !errors.Is(err, contracts.ErrCapabilityDisabled) || res2 != nil {
		t.Fatalf("expected mid-flight revocation to fail with ErrCapabilityDisabled, got res=%v err=%v", res2, err)
	}
}

// TestContextSummary_ResolvesContextWindowViaModelCatalog 验证摘要模型在未显式填写 ContextWindow 时，
// 统一经 ResolveEffectiveSpec 对齐离线 catalog_ref 快照与在线目录推荐上下文上限（design/0069）。
func TestContextSummary_ResolvesContextWindowViaModelCatalog(t *testing.T) {
	ctx := context.Background()
	m := newTestConfigManager(t)
	if err := m.SetProviderAuth(ctx, "relay", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-relay-summary-catalog-test",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.UpsertModelProvider(ctx, "relay", contracts.ModelProviderConfig{
		DisplayName: "中转服务",
		API:         config.APIOpenAICompletions,
		BaseURL:     "https://relay.example.com/v1",
		Models: []contracts.ModelEntryConfig{
			{
				ID:                  "grok-DeepSeekflash",
				Name:                "复合别名摘要模型",
				ContextWindow:       0,
				CatalogRef:          "xai/grok-4-fast",
				CachedContextWindow: 2000000,
			},
			{
				ID:            "deepseek-chat",
				Name:          "DeepSeek Chat",
				ContextWindow: 0,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderID:    "relay",
			ModelID:       "grok-DeepSeekflash",
			ThinkingLevel: "off",
			Features:      map[string]bool{string(FeatureContextSummary): true},
		},
	}); err != nil {
		t.Fatal(err)
	}

	r := NewRunner(m)
	// 1. 兼容调用 InspectContextSummary（无目录实例）仍命中离线 CachedContextWindow 快照。
	offlineRecipient, err := r.InspectContextSummary(ctx)
	if err != nil {
		t.Fatalf("InspectContextSummary(offline) failed: %v", err)
	}
	if offlineRecipient.ContextWindowTokens != 2000000 || offlineRecipient.ModelID != "grok-DeepSeekflash" {
		t.Fatalf("unexpected offline catalog_ref recipient: %+v", offlineRecipient)
	}

	// 2. 切换至无显式上限的 deepseek-chat 并传入模型目录，命中 catalog_auto 返回 131072 / 8192。
	if _, err := m.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderID:    "relay",
			ModelID:       "deepseek-chat",
			ThinkingLevel: "off",
			Features:      map[string]bool{string(FeatureContextSummary): true},
		},
	}); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"deepseek":{"id":"deepseek","models":{"deepseek-chat":{"id":"deepseek-chat","canonical_model_id":"deepseek/deepseek-chat","name":"DeepSeek Chat","limit":{"context":131072,"output":8192}}}}}`))
	}))
	defer srv.Close()

	cat := modelcatalog.New(modelcatalog.Options{
		StateDir:         filepath.Join(t.TempDir(), "state"),
		EndpointURL:      srv.URL,
		DisableAutoFetch: true,
	})
	defer cat.Close()
	if err := cat.Refresh(ctx); err != nil {
		t.Fatalf("Refresh catalog: %v", err)
	}

	_, onlineRecipient, err := r.PrepareContextSummaryWithCatalog(ctx, cat)
	if err != nil {
		t.Fatalf("PrepareContextSummaryWithCatalog failed: %v", err)
	}
	if onlineRecipient.ContextWindowTokens != 131072 || onlineRecipient.MaxOutputTokens != 8192 || onlineRecipient.ModelID != "deepseek-chat" {
		t.Fatalf("unexpected catalog_auto recipient: %+v", onlineRecipient)
	}
}
