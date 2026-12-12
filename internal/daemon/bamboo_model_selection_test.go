package daemon

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	bambooharness "github.com/VerdorAI/VerdorDaemon/internal/harness/bamboo"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type stubBambooClient struct {
	requestedModels chan<- string
}

func (c *stubBambooClient) Chat(ctx context.Context, _ []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	select {
	case c.requestedModels <- cfg.Model:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	ch := make(chan bamboo.StreamEvent, 2)
	ch <- bamboo.StreamEvent{
		Type:  bamboo.EventContentBlockDelta,
		Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "pong"},
	}
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
	close(ch)
	return ch, nil
}

func (c *stubBambooClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock("pong")}}, nil
}

func TestDaemonPool_BambooModelSelectionRefreshAndHotSwitch(t *testing.T) {
	ctx := context.Background()
	cfgMgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}

	// 1. 初始化两个可用模型，且默认指向 openai/gpt-4.1。
	if err := cfgMgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-openai-pool-1234",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cfgMgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		DisplayName: "OpenAI",
		BaseURL:     "https://api.openai.com/v1",
		API:         config.APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{
			{ID: "gpt-4.1", Name: "GPT-4.1"},
			{ID: "gpt-4.1-mini", Name: "GPT-4.1 Mini"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	defProv, defModel := "openai", "gpt-4.1"
	if _, err := cfgMgr.UpdateSettings(ctx, contracts.SettingsPatch{
		DefaultProvider: &defProv,
		DefaultModel:    &defModel,
	}); err != nil {
		t.Fatal(err)
	}

	var (
		mu          sync.Mutex
		seenTargets []platformai.ResolvedModelTarget
	)
	requestedModels := make(chan string, 1)
	drv := bambooharness.NewDriver(cfgMgr).WithClientBuilder(func(target platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		mu.Lock()
		seenTargets = append(seenTargets, target)
		mu.Unlock()
		return &stubBambooClient{requestedModels: requestedModels}, nil
	})
	reg := harness.NewRegistry(harness.DriverDeps{Config: cfgMgr}, drv)

	store := newMemStore()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Config:    cfgMgr,
		Harnesses: reg,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	// 2. 显式指定非默认模型 openai/gpt-4.1-mini 建会，严禁落回默认模型 openai/gpt-4.1。
	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		WorkspaceRoot: t.TempDir(),
		ModelProvider: "openai",
		ModelId:       "gpt-4.1-mini",
	})
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	sess := createResp.GetSession()
	if sess.GetModelProvider() != "openai" || sess.GetModelId() != "gpt-4.1-mini" {
		t.Fatalf("expected openai/gpt-4.1-mini, got %s/%s", sess.GetModelProvider(), sess.GetModelId())
	}

	// 3. 在会话活跃期间于设置新增 OpenRouter 服务商及含斜杠的模型 ID（anthropic/claude-3.5-sonnet），
	//    刷新活跃 Bamboo 会话配置项后，快照应立即暴露新增模型且保留原会话绑定模型。
	if err := cfgMgr.SetProviderAuth(ctx, "openrouter", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-or-pool-5678",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := cfgMgr.UpsertModelProvider(ctx, "openrouter", contracts.ModelProviderConfig{
		DisplayName: "OpenRouter",
		BaseURL:     "https://openrouter.ai/api/v1",
		API:         config.APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{
			{ID: "anthropic/claude-3.5-sonnet", Name: "Claude 3.5 Sonnet"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	pool.RefreshBambooSessionsConfigOptions(ctx)

	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId: sess.GetSessionId(),
	})
	if err != nil {
		t.Fatalf("GetSessionSnapshot failed: %v", err)
	}
	var modelOpt *corev1.SessionConfigOption
	for _, opt := range snap.GetSession().GetConfigOptions() {
		if opt.GetId() == "model" {
			modelOpt = opt
			break
		}
	}
	if modelOpt == nil {
		t.Fatal("expected model config option in snapshot")
	}
	if modelOpt.GetCurrentValue() != "openai::gpt-4.1-mini" {
		t.Fatalf("expected active session to keep openai::gpt-4.1-mini, got %q", modelOpt.GetCurrentValue())
	}
	hasOpenRouterChoice := false
	for _, c := range modelOpt.GetChoices() {
		if c.GetValue() == "openrouter::anthropic/claude-3.5-sonnet" {
			hasOpenRouterChoice = true
			break
		}
	}
	if !hasOpenRouterChoice {
		t.Fatalf("expected newly added openrouter::anthropic/claude-3.5-sonnet in choices, got %+v", modelOpt.GetChoices())
	}

	// 4. 对话中通过 SetSessionConfigOption 热切至 openrouter::anthropic/claude-3.5-sonnet，
	//    校验持久化元数据正确拆解 provider/modelId（不被 '/' 破坏），且下一轮不带覆写即命中新模型。
	_, err = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sess.GetSessionId(),
		ClientCmdId: "cmd-hot-switch-model",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "model",
				Value:    "openrouter::anthropic/claude-3.5-sonnet",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption failed: %v", err)
	}

	afterSwitch, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId: sess.GetSessionId(),
	})
	if err != nil {
		t.Fatalf("GetSessionSnapshot after switch failed: %v", err)
	}
	if afterSwitch.GetSession().GetModelProvider() != "openrouter" ||
		afterSwitch.GetSession().GetModelId() != "anthropic/claude-3.5-sonnet" {
		t.Fatalf(
			"expected persisted model openrouter / anthropic/claude-3.5-sonnet, got %q / %q",
			afterSwitch.GetSession().GetModelProvider(),
			afterSwitch.GetSession().GetModelId(),
		)
	}

	_, err = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sess.GetSessionId(),
		ClientCmdId: "cmd-turn-after-switch",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{
				Prompt: "hello after hot switch",
			},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn failed: %v", err)
	}

	// 工厂参数正确并不代表 Agent 循环实际提交了同一个模型。
	select {
	case got := <-requestedModels:
		if got != "anthropic/claude-3.5-sonnet" {
			t.Fatalf("Chat requested model %q, want anthropic/claude-3.5-sonnet", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Bamboo Chat request")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seenTargets) == 0 {
		t.Fatal("expected bamboo client builder to be called")
	}
	if seenTargets[0].ProviderID != "openrouter" || seenTargets[0].ModelID != "anthropic/claude-3.5-sonnet" {
		t.Fatalf("expected turn to run on openrouter / anthropic/claude-3.5-sonnet, got %s / %s", seenTargets[0].ProviderID, seenTargets[0].ModelID)
	}
	if strings.Contains(seenTargets[0].ModelID, "::") {
		t.Fatalf("model id must not retain composite separator: %q", seenTargets[0].ModelID)
	}
}
