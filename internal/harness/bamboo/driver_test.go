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
		SessionID:   "sess_bamboo_test",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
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
