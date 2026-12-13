package bamboo

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type stubStreamClient struct {
	events []bamboo.StreamEvent
}

func (c *stubStreamClient) Chat(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	ch := make(chan bamboo.StreamEvent, len(c.events))
	for _, ev := range c.events {
		ch <- ev
	}
	close(ch)
	return ch, nil
}

func (c *stubStreamClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return &bamboo.Response{
		Content: []bamboo.ContentBlock{bamboo.NewTextBlock("ok")},
	}, nil
}

func newTestManager(t *testing.T) *config.Manager {
	t.Helper()
	mgr, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	return mgr
}

func TestBambooDriver_ProbeWarmupAndStreamTurn(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	drv := NewDriver(mgr)

	// 1. 未配置服务商时 Probe 返回不可用，Warmup 报 AuthRequired。
	info := drv.Probe(ctx, nil)
	if info.GetAvailable() {
		t.Fatalf("expected Bamboo unavailable when no provider configured, got %+v", info)
	}
	warmupEmpty, err := drv.Warmup(ctx, nil, nil, harness.DriverDeps{Config: mgr})
	if err != nil || warmupEmpty.Ready || !warmupEmpty.AuthRequired {
		t.Fatalf("expected Warmup AuthRequired when unconfigured, got (%+v, %v)", warmupEmpty, err)
	}

	// 2. 配置服务商和凭据后，Probe 立即转可用，Warmup 秒返配置项。
	if err := mgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-test-bamboo-12345678",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		DisplayName: "OpenAI",
		BaseURL:     "https://api.openai.com/v1",
		API:         config.APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{
			{ID: "gpt-4.1", Name: "GPT-4.1", ContextWindow: 128000, MaxTokens: 16384},
			{ID: "gpt-4.1-mini", Name: "GPT-4.1 mini", ContextWindow: 128000, MaxTokens: 16384},
		},
	}); err != nil {
		t.Fatal(err)
	}

	info = drv.Probe(ctx, nil)
	if !info.GetAvailable() || info.GetVersion() != "builtin" {
		t.Fatalf("expected Bamboo available after config, got %+v", info)
	}

	warmupReady, err := drv.Warmup(ctx, nil, nil, harness.DriverDeps{Config: mgr})
	if err != nil || !warmupReady.Ready || len(warmupReady.ConfigOptions) < 3 {
		t.Fatalf("expected ready Warmup options, got (%+v, %v)", warmupReady, err)
	}

	// 3. 注入离线流式客户端，验证 Open -> SetConfigOption -> StartTurn 全事件流。
	drv.WithClientBuilder(func(_ platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &stubStreamClient{
			events: []bamboo.StreamEvent{
				{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: 20}},
				{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaThinkingDelta, Thinking: "先思考一下"}},
				{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "你好，"}},
				{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "幽篁！"}},
				{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonEndTurn}, Usage: &bamboo.Usage{OutputTokens: 12}},
				{Type: bamboo.EventMessageStop},
			},
		}, nil
	})

	sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess_bamboo_test",
		ModelProvider: "openai",
		ModelID:       "gpt-4.1",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("Open bamboo session failed: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	cfgSess, ok := sess.(contracts.ConfigOptionsSession)
	if !ok {
		t.Fatal("BambooSession must implement ConfigOptionsSession")
	}
	if _, err := cfgSess.SetConfigOption(ctx, "model", "openai::gpt-4.1-mini", false, false); err != nil {
		t.Fatalf("SetConfigOption model failed: %v", err)
	}

	handle, err := sess.StartTurn(ctx, contracts.TurnInput{
		TurnID: "turn_1",
		Prompt: "打个招呼",
	})
	if err != nil || handle.TurnID != "turn_1" {
		t.Fatalf("StartTurn failed: (%+v, %v)", handle, err)
	}

	var gotText, gotThinking strings.Builder
	var settled *contracts.CanonicalEvent
	timeout := time.After(5 * time.Second)
	for settled == nil {
		select {
		case ev, ok := <-sess.Events():
			if !ok {
				t.Fatal("event channel closed prematurely")
			}
			switch ev.Kind {
			case contracts.CanonicalEventTextDelta:
				gotText.WriteString(ev.TextDelta)
			case contracts.CanonicalEventThinkingDelta:
				gotThinking.WriteString(ev.ThinkingDelta)
			case contracts.CanonicalEventTurnSettled:
				cp := ev
				settled = &cp
			}
		case <-timeout:
			t.Fatal("timed out waiting for bamboo turn settled")
		}
	}

	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected TURN_STATUS_COMPLETED, got %+v", settled)
	}
	if gotText.String() != "你好，幽篁！" {
		t.Fatalf("unexpected text delta stream: %q", gotText.String())
	}
	if gotThinking.String() != "先思考一下" {
		t.Fatalf("unexpected thinking delta stream: %q", gotThinking.String())
	}
}

func TestBambooDriver_WarmupAndSessionReflectNewlyAddedModelsAndHotSwitch(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	drv := NewDriver(mgr)

	var seenTargets []platformai.ResolvedModelTarget
	drv.WithClientBuilder(func(target platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		seenTargets = append(seenTargets, target)
		return &stubStreamClient{
			events: []bamboo.StreamEvent{
				{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "ok"}},
				{Type: bamboo.EventMessageStop},
			},
		}, nil
	})

	reg := harness.NewRegistry(harness.DriverDeps{Config: mgr}, drv)

	// 1. 仅配置可用服务商但未设置任何全局默认模型，WarmupHarness 应立即返回全部可选模型。
	if err := mgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-openai-test-key-1234",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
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

	firstWarmup, err := reg.WarmupHarness(ctx, corev1.HarnessKind_HARNESS_KIND_BAMBOO, nil, false)
	if err != nil || firstWarmup == nil || !firstWarmup.Ready {
		t.Fatalf("expected initial bamboo warmup ready, got (%+v, %v)", firstWarmup, err)
	}
	if got := countModelChoices(firstWarmup.ConfigOptions); got != 2 {
		t.Fatalf("expected 2 initial model choices, got %d", got)
	}

	// 2. 新增第二个带密钥服务商与第三个本机免鉴权服务商（无需手动 Invalidate 或 forceRefresh），
	//    WarmupHarness 必须立刻返回最新全量 4 个模型，绝不返回旧缓存。
	if err := mgr.SetProviderAuth(ctx, "anthropic", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-ant-test-key-5678",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "anthropic", contracts.ModelProviderConfig{
		DisplayName: "Anthropic",
		BaseURL:     "https://api.anthropic.com",
		API:         config.APIAnthropicMessages,
		Models: []contracts.ModelEntryConfig{
			{ID: "claude-opus-4-1", Name: "Claude Opus 4.1"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "ollama", contracts.ModelProviderConfig{
		DisplayName:  "Ollama",
		BaseURL:      "http://127.0.0.1:11434/v1",
		API:          config.APIOpenAICompletions,
		AuthOptional: true,
		Models: []contracts.ModelEntryConfig{
			{ID: "qwen2.5-coder:32b", Name: "Qwen 2.5 Coder 32B"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	secondWarmup, err := reg.WarmupHarness(ctx, corev1.HarnessKind_HARNESS_KIND_BAMBOO, nil, false)
	if err != nil || secondWarmup == nil || !secondWarmup.Ready {
		t.Fatalf("expected updated bamboo warmup ready, got (%+v, %v)", secondWarmup, err)
	}
	if got := countModelChoices(secondWarmup.ConfigOptions); got != 4 {
		t.Fatalf("expected 4 model choices immediately after adding providers, got %d", got)
	}

	// 3. 设置全局默认模型为 openai/gpt-4.1，但建会显式选型 anthropic/claude-opus-4-1 + effort/mode，
	//    校验建会与首轮严格使用选定模型而不被全局默认覆盖。
	defProv, defModel := "openai", "gpt-4.1"
	if _, err := mgr.UpdateSettings(ctx, contracts.SettingsPatch{
		DefaultProvider: &defProv,
		DefaultModel:    &defModel,
	}); err != nil {
		t.Fatal(err)
	}

	sess, err := reg.OpenSession(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess_bamboo_select",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "anthropic",
		ModelID:       "claude-opus-4-1",
		HarnessOptions: map[string]string{
			"effort": "high",
			"mode":   "yolo",
		},
	})
	if err != nil {
		t.Fatalf("OpenSession failed: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	cfgSess := sess.(contracts.ConfigOptionsSession)
	opts := cfgSess.ConfigOptions()
	if got := findCurrentOptionValue(opts, "model"); got != "anthropic::claude-opus-4-1" {
		t.Fatalf("expected initial model option anthropic::claude-opus-4-1, got %q", got)
	}
	if got := findCurrentOptionValue(opts, "thought_level"); got != "high" {
		t.Fatalf("expected initial thought_level high from effort option, got %q", got)
	}
	if got := findCurrentOptionValue(opts, "mode"); got != "yolo" {
		t.Fatalf("expected initial mode yolo, got %q", got)
	}

	// 4. 首轮推理应使用 anthropic/claude-opus-4-1，热切至免鉴权 ollama::qwen2.5-coder:32b 后下一轮应使用新模型。
	runTurnAndWait := func(turnID string) {
		t.Helper()
		if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: turnID, Prompt: "hi"}); err != nil {
			t.Fatalf("StartTurn(%s) failed: %v", turnID, err)
		}
		timeout := time.After(5 * time.Second)
		for {
			select {
			case ev := <-sess.Events():
				if ev.Kind == contracts.CanonicalEventTurnSettled {
					if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
						t.Fatalf("turn %s failed: %+v", turnID, ev)
					}
					return
				}
			case <-timeout:
				t.Fatalf("timed out waiting for %s", turnID)
			}
		}
	}

	runTurnAndWait("turn_1")
	if len(seenTargets) != 1 || seenTargets[0].ProviderID != "anthropic" || seenTargets[0].ModelID != "claude-opus-4-1" {
		t.Fatalf("expected first turn to use anthropic/claude-opus-4-1, got %+v", seenTargets)
	}

	updatedOpts, err := cfgSess.SetConfigOption(ctx, "model", "ollama::qwen2.5-coder:32b", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption hot switch failed: %v", err)
	}
	if got := findCurrentOptionValue(updatedOpts, "model"); got != "ollama::qwen2.5-coder:32b" {
		t.Fatalf("expected model switched to ollama::qwen2.5-coder:32b, got %q", got)
	}

	runTurnAndWait("turn_2")
	if len(seenTargets) != 2 || seenTargets[1].ProviderID != "ollama" || seenTargets[1].ModelID != "qwen2.5-coder:32b" {
		t.Fatalf("expected second turn to use ollama/qwen2.5-coder:32b, got %+v", seenTargets)
	}
}

func TestBambooDriver_OpenRecognizesYOLOOptionAliases(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	if err := mgr.SetProviderAuth(ctx, "openai", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-test-bamboo-12345678",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "openai", contracts.ModelProviderConfig{
		DisplayName: "OpenAI",
		BaseURL:     "https://api.openai.com/v1",
		API:         config.APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{
			{ID: "gpt-4.1", Name: "GPT-4.1", ContextWindow: 128000, MaxTokens: 16384},
		},
	}); err != nil {
		t.Fatal(err)
	}

	drv := NewDriver(mgr)
	for _, opts := range []map[string]string{
		{"dangerously_skip_permissions": "true"},
		{"mode": "bypassPermissions"},
		{"permission_mode": "dangerously-skip-permissions"},
	} {
		sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:      "sess-bamboo-yolo",
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			ModelProvider:  "openai",
			ModelID:        "gpt-4.1",
			HarnessOptions: opts,
		}, nil, harness.DriverDeps{Config: mgr})
		if err != nil {
			t.Fatalf("Open(%+v) failed: %v", opts, err)
		}
		cfgOpts := sess.(contracts.ConfigOptionsSession).ConfigOptions()
		if got := findCurrentOptionValue(cfgOpts, "mode"); got != "yolo" {
			_ = sess.Close(ctx)
			t.Fatalf("Open(%+v): expected mode=yolo in ConfigOptions, got %q", opts, got)
		}
		_ = sess.Close(ctx)
	}
}

func countModelChoices(opts []*corev1.SessionConfigOption) int {
	for _, opt := range opts {
		if opt != nil && (opt.GetCategory() == "model" || opt.GetId() == "model") {
			return len(opt.GetChoices())
		}
	}
	return 0
}

func findCurrentOptionValue(opts []*corev1.SessionConfigOption, id string) string {
	for _, opt := range opts {
		if opt != nil && opt.GetId() == id {
			return opt.GetCurrentValue()
		}
	}
	return ""
}
