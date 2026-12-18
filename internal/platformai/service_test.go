package platformai

import (
	"context"
	"errors"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type mockBambooClient struct {
	completeFn func(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (*bamboo.Response, error)
}

func (m *mockBambooClient) Chat(ctx context.Context, messages []bamboo.BambooMessage, system string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	var resp *bamboo.Response
	var err error
	if m.completeFn != nil {
		resp, err = m.completeFn(ctx, messages, system, cfg)
	} else {
		resp = &bamboo.Response{
			Content: []bamboo.ContentBlock{bamboo.NewTextBlock("默认标题")},
			Usage:   bamboo.Usage{InputTokens: 12, OutputTokens: 6},
		}
	}
	if err != nil {
		return nil, err
	}
	ch := make(chan bamboo.StreamEvent, 8)
	if resp != nil {
		usage := resp.Usage
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: usage.InputTokens}}
		for _, blk := range resp.Content {
			if tb, ok := blk.(*bamboo.TextBlock); ok && tb != nil {
				ch <- bamboo.StreamEvent{
					Type:  bamboo.EventContentBlockDelta,
					Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: tb.Text},
				}
			} else if tbv, ok := blk.(bamboo.TextBlock); ok {
				ch <- bamboo.StreamEvent{
					Type:  bamboo.EventContentBlockDelta,
					Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: tbv.Text},
				}
			}
		}
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Usage: &usage}
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
	}
	close(ch)
	return ch, nil
}

func (m *mockBambooClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, errors.New("unexpected non-streaming Complete call; platformai must use streaming Chat")
}

func newTestConfigManager(t *testing.T) *config.Manager {
	t.Helper()
	mgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	return mgr
}

func TestRunner_DisabledAndFeatureToggleFallback(t *testing.T) {
	ctx := context.Background()
	mgr := newTestConfigManager(t)
	runner := NewRunner(mgr)

	// 1. 未开启 bamboo_capabilities 时应返回 ErrCapabilityDisabled。
	if runner.IsFeatureEnabled(ctx, FeatureAutoTitle) {
		t.Fatal("expected IsFeatureEnabled=false when unconfigured")
	}
	if _, err := runner.SuggestSessionTitle(ctx, "帮我重构配置系统"); !errors.Is(err, contracts.ErrCapabilityDisabled) {
		t.Fatalf("expected ErrCapabilityDisabled, got %v", err)
	}

	// 2. 配置服务商和凭据并开启总开关，但关闭 auto_tag。
	if err := mgr.SetProviderAuth(ctx, "google", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "AIzaSy-test-key-123456",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "google", contracts.ModelProviderConfig{
		BaseURL: "https://generativelanguage.googleapis.com/v1beta",
		API:     config.APIGoogleGenerativeAI,
		Models:  []contracts.ModelEntryConfig{{ID: "gemini-2.5-flash", Name: "Gemini 2.5 Flash"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:       true,
			ProviderID:    "google",
			ModelID:       "gemini-2.5-flash",
			ThinkingLevel: "off",
			Features: map[string]bool{
				string(FeatureAutoTitle): true,
				string(FeatureAutoTag):   false,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	if !runner.IsFeatureEnabled(ctx, FeatureAutoTitle) {
		t.Fatal("expected FeatureAutoTitle enabled")
	}
	if runner.IsFeatureEnabled(ctx, FeatureAutoTag) {
		t.Fatal("expected FeatureAutoTag disabled")
	}

	// 3. 验证 SuggestSessionTitle 路由至轻量模型、零工具时不传 ToolChoice 并清洗引号。
	var gotProvider, gotModel, gotToolChoice string
	var gotThinkingNil bool
	runner.WithClientBuilder(func(target ResolvedModelTarget) (bamboo.BambooClient, error) {
		gotProvider = target.ProviderID
		gotModel = target.ModelID
		return &mockBambooClient{
			completeFn: func(_ context.Context, _ []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (*bamboo.Response, error) {
				gotToolChoice = cfg.ToolChoice
				gotThinkingNil = cfg.ThinkingConfig == nil
				return &bamboo.Response{
					Content: []bamboo.ContentBlock{bamboo.NewTextBlock("「重构设置页与密钥管理」\n附加说明")},
					Usage:   bamboo.Usage{InputTokens: 25, OutputTokens: 10},
				}, nil
			},
		}, nil
	})

	title, err := runner.SuggestSessionTitle(ctx, "请帮我重构设置页与密钥管理")
	if err != nil {
		t.Fatalf("SuggestSessionTitle failed: %v", err)
	}
	if title != "重构设置页与密钥管理" {
		t.Fatalf("unexpected cleaned title: %q", title)
	}
	if gotProvider != "google" || gotModel != "gemini-2.5-flash" || gotToolChoice != "" || !gotThinkingNil {
		t.Fatalf("unexpected routing: provider=%q model=%q toolChoice=%q thinkingNil=%v", gotProvider, gotModel, gotToolChoice, gotThinkingNil)
	}
}
