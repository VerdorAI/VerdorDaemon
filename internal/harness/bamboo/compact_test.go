package bamboo

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type compactCaptureClient struct {
	mu          sync.Mutex
	systems     []string
	userPrompts []string
	replies     []string
	callIdx     int
}

func (c *compactCaptureClient) Chat(_ context.Context, messages []bamboo.BambooMessage, system string, _ *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.systems = append(c.systems, system)
	var prompt strings.Builder
	for _, msg := range messages {
		for _, blk := range msg.Content {
			if txt, ok := extractTextBlock(blk); ok {
				prompt.WriteString(txt)
			}
		}
	}
	c.userPrompts = append(c.userPrompts, prompt.String())
	reply := "核心目标：完成模块重构。\n关键结论：已完成第 1-2 轮架构梳理与接口冻结。"
	if c.callIdx < len(c.replies) {
		reply = c.replies[c.callIdx]
	}
	c.callIdx++
	ch := make(chan bamboo.StreamEvent, 6)
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: 120}}
	ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: reply}}
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Usage: &bamboo.Usage{InputTokens: 120, OutputTokens: 32}}
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
	close(ch)
	return ch, nil
}

func (c *compactCaptureClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, errors.New("unexpected non-streaming Complete call")
}

func setupCompactTestConfig(t *testing.T, contextSummaryEnabled bool) *config.Manager {
	t.Helper()
	ctx := context.Background()
	mgr := newTestManager(t)
	if err := mgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-test-bamboo-compact-123456",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		DisplayName: "OpenAI",
		BaseURL:     "https://api.openai.com/v1",
		API:         config.APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{
			{ID: "gpt-4.1", Name: "GPT-4.1", ContextWindow: 128000, MaxTokens: 16384},
			{ID: "gpt-4.1-mini", Name: "GPT-4.1 mini", ContextWindow: 16000, MaxTokens: 4096},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		BambooCapabilities: &contracts.BambooCapabilitiesConfig{
			Enabled:    contextSummaryEnabled,
			ProviderID: "openai",
			ModelID:    "gpt-4.1-mini",
			Features: map[string]bool{
				string(platformai.FeatureContextSummary): contextSummaryEnabled,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	return mgr
}

func TestBambooCompactRejectsShortHistoryAndActiveTurn(t *testing.T) {
	ctx := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)
	mgr := setupCompactTestConfig(t, true)
	client := &compactCaptureClient{}
	sess := newBambooSession(
		mgr,
		func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) { return client, nil },
		contracts.OpenSessionOptions{SessionID: "sess-compact-short"},
		"openai", "gpt-4.1", "medium", "ask",
	)
	defer func() { _ = sess.Close(ctx) }()

	// 1. 空对话返回无需压缩提示。
	if _, err := sess.Compact(ctx, ""); !errors.Is(err, contracts.ErrPreconditionFailed) || !strings.Contains(err.Error(), "当前对话内容较短，暂无需压缩") {
		t.Fatalf("expected short history error on empty store, got %v", err)
	}

	// 2. 仅 1 轮完整问答返回无需压缩提示。
	if err := sess.sessionStore.Save(ctx, sess.storeKey, []bamboo.BambooMessage{
		bamboo.NewUserMessage("第 1 轮提问"),
		bamboo.NewAssistantMessage("第 1 轮回答"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Compact(ctx, ""); !errors.Is(err, contracts.ErrPreconditionFailed) || !strings.Contains(err.Error(), "当前对话内容较短，暂无需压缩") {
		t.Fatalf("expected short history error on 1 turn, got %v", err)
	}

	// 3. 恰好 2 轮且无更早历史时，保留最近 2 轮后无可压缩早期内容，返回无需压缩提示。
	if err := sess.sessionStore.Save(ctx, sess.storeKey, []bamboo.BambooMessage{
		bamboo.NewUserMessage("第 1 轮提问"),
		bamboo.NewAssistantMessage("第 1 轮回答"),
		bamboo.NewUserMessage("第 2 轮提问"),
		bamboo.NewAssistantMessage("第 2 轮回答"),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Compact(ctx, ""); !errors.Is(err, contracts.ErrPreconditionFailed) || !strings.Contains(err.Error(), "当前对话内容较短，暂无需压缩") {
		t.Fatalf("expected short history error on 2 turns without older history, got %v", err)
	}

	// 4. 在途回合运行期间拒绝执行 /compact。
	sess.mu.Lock()
	sess.activeTurnID = "turn-running"
	sess.mu.Unlock()
	if _, err := sess.Compact(ctx, ""); !errors.Is(err, contracts.ErrPreconditionFailed) || !strings.Contains(err.Error(), "当前轮次正在运行") {
		t.Fatalf("expected active turn rejection, got %v", err)
	}
	sess.mu.Lock()
	sess.activeTurnID = ""
	sess.mu.Unlock()
}

func TestBambooCompactRequiresContextSummaryEnabled(t *testing.T) {
	ctx := i18n.WithLocale(context.Background(), i18n.LocaleZhCN)
	mgr := setupCompactTestConfig(t, false)
	client := &compactCaptureClient{}
	sess := newBambooSession(
		mgr,
		func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) { return client, nil },
		contracts.OpenSessionOptions{SessionID: "sess-compact-disabled"},
		"openai", "gpt-4.1", "medium", "ask",
	)
	defer func() { _ = sess.Close(ctx) }()

	if err := sess.sessionStore.Save(ctx, sess.storeKey, []bamboo.BambooMessage{
		bamboo.NewUserMessage("第 1 轮：" + strings.Repeat("架构讨论详情", 40)),
		bamboo.NewAssistantMessage("第 1 轮结论：" + strings.Repeat("核心约束说明", 40)),
		bamboo.NewUserMessage("第 2 轮：" + strings.Repeat("接口定义细节", 40)),
		bamboo.NewAssistantMessage("第 2 轮结论：" + strings.Repeat("数据流定义", 40)),
		bamboo.NewUserMessage("第 3 轮：请核对边界条件"),
		bamboo.NewAssistantMessage("第 3 轮：已核对全部边界条件"),
	}); err != nil {
		t.Fatal(err)
	}

	_, err := sess.Compact(ctx, "")
	if !errors.Is(err, contracts.ErrCapabilityDisabled) {
		t.Fatalf("expected ErrCapabilityDisabled, got %v", err)
	}
	if !strings.Contains(err.Error(), "请先在设置中开启『对话摘要与压缩辅助』并选择高阶能力模型") {
		t.Fatalf("unexpected disabled error message: %v", err)
	}
}
