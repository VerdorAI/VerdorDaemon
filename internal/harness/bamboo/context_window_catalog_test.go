package bamboo

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

const bambooCatalogSampleJSON = `{
  "xai": {
    "id": "xai",
    "models": {
      "grok-4-fast": {
        "id": "grok-4-fast",
        "canonical_model_id": "xai/grok-4-fast",
        "name": "Grok 4 Fast",
        "attachment": true,
        "modalities": {"input": ["text", "image"], "output": ["text"]},
        "limit": {"context": 2000000, "output": 65536}
      }
    }
  },
  "deepseek": {
    "id": "deepseek",
    "models": {
      "deepseek-chat": {
        "id": "deepseek-chat",
        "canonical_model_id": "deepseek/deepseek-chat",
        "name": "DeepSeek Chat",
        "limit": {"context": 131072, "output": 8192}
      }
    }
  }
}`

func newBambooTestCatalog(t *testing.T) *modelcatalog.Catalog {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(bambooCatalogSampleJSON))
	}))
	t.Cleanup(srv.Close)

	cat := modelcatalog.New(modelcatalog.Options{
		StateDir:         filepath.Join(t.TempDir(), "state"),
		EndpointURL:      srv.URL,
		DisableAutoFetch: true,
	})
	if err := cat.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh catalog: %v", err)
	}
	t.Cleanup(cat.Close)
	return cat
}

type captureModelUsageClient struct {
	mu             sync.Mutex
	requestedModel string
}

func (c *captureModelUsageClient) Chat(_ context.Context, _ []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	c.mu.Lock()
	if cfg != nil {
		c.requestedModel = cfg.Model
	}
	c.mu.Unlock()

	ch := make(chan bamboo.StreamEvent, 4)
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: 4200}}
	ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "校准完成"}}
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonEndTurn}, Usage: &bamboo.Usage{InputTokens: 4200, OutputTokens: 120}}
	ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
	close(ch)
	return ch, nil
}

func (c *captureModelUsageClient) Complete(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (*bamboo.Response, error) {
	return &bamboo.Response{Content: []bamboo.ContentBlock{bamboo.NewTextBlock("ok")}}, nil
}

func (c *captureModelUsageClient) lastRequestedModel() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.requestedModel
}

// TestBambooCatalogRefContextWindowAndUnmodifiedRequestModel 验证 Bamboo 模型绑定 catalog_ref 后：
// 1. resolveCurrentModelContextWindow 与 ResolveContinuationTarget 均返回目录推荐上下文上限（2000000）；
// 2. StartTurn 上报的 UsageUpdated 携带 2000000 上限，同时发往上游网关的真实请求模型 ID 零篡改；
// 3. 离线目录缺失时自动回退至 CachedContextWindow（catalog_ref_cached）。
func TestBambooCatalogRefContextWindowAndUnmodifiedRequestModel(t *testing.T) {
	ctx := context.Background()
	mgr := newTestManager(t)
	cat := newBambooTestCatalog(t)

	if err := mgr.SetProviderAuth(ctx, "relay", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "sk-test-relay-catalog-ref",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.UpsertModelProvider(ctx, "relay", contracts.ModelProviderConfig{
		DisplayName: "自定义中转站",
		BaseURL:     "https://relay.example.com/v1",
		API:         config.APIOpenAICompletions,
		Models: []contracts.ModelEntryConfig{
			{
				ID:                  "grok-DeepSeekflash",
				Name:                "复合别名测试模型",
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

	captureClient := &captureModelUsageClient{}
	drv := NewDriver(mgr).
		WithModelCatalog(cat).
		WithClientBuilder(func(target platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
			if target.ModelID != "grok-DeepSeekflash" {
				t.Errorf("client builder received mutated model ID %q", target.ModelID)
			}
			return captureClient, nil
		})

	// 1. ResolveContinuationTarget 返回目录推荐上下文上限且 ModelID 保持原样。
	contTarget, err := drv.ResolveContinuationTarget(ctx, contracts.ContinuationTargetSpec{
		ProviderID:    "bamboo",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "relay",
		ModelID:       "grok-DeepSeekflash",
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("ResolveContinuationTarget failed: %v", err)
	}
	if contTarget.ContextWindowTokens != 2000000 {
		t.Fatalf("ContextWindowTokens = %d, want 2000000", contTarget.ContextWindowTokens)
	}
	if contTarget.ModelID != "grok-DeepSeekflash" || contTarget.ModelProvider != "relay" {
		t.Fatalf("continuation target mutated model identity: provider=%q model=%q", contTarget.ModelProvider, contTarget.ModelID)
	}
	if !contTarget.SupportsImageAttach {
		t.Fatalf("expected SupportsImageAttach=true inferred from bound catalog_ref")
	}

	// 2. Open -> resolveCurrentModelContextWindow 与 StartTurn 实时 UsageUpdated 对齐 2000000 且请求模型零篡改。
	rawSess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-bamboo-catalog-ref",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "relay",
		ModelID:       "grok-DeepSeekflash",
		WorkspaceRoot: t.TempDir(),
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("Open bamboo session failed: %v", err)
	}
	defer func() { _ = rawSess.Close(ctx) }()

	bSess, ok := rawSess.(*BambooSession)
	if !ok {
		t.Fatalf("expected *BambooSession, got %T", rawSess)
	}
	if got := bSess.resolveCurrentModelContextWindow(ctx, "relay", "grok-DeepSeekflash"); got != 2000000 {
		t.Fatalf("resolveCurrentModelContextWindow(catalog_ref) = %d, want 2000000", got)
	}
	if got := bSess.resolveCurrentModelContextWindow(ctx, "relay", "deepseek-chat"); got != 131072 {
		t.Fatalf("resolveCurrentModelContextWindow(catalog_auto) = %d, want 131072", got)
	}

	if _, err := bSess.StartTurn(ctx, contracts.TurnInput{Prompt: "验证上下文上限"}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	var gotUsageMax uint64
	deadline := time.After(3 * time.Second)
	for {
		select {
		case ev, ok := <-bSess.Events():
			if !ok {
				t.Fatal("events channel closed before TurnSettled")
			}
			if ev.Kind == contracts.CanonicalEventUsageUpdated && ev.ContextWindow != nil {
				gotUsageMax = ev.ContextWindow.MaxTokens
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				goto doneTurn
			}
		case <-deadline:
			t.Fatal("timeout waiting Bamboo TurnSettled")
		}
	}
doneTurn:
	if gotUsageMax != 2000000 {
		t.Fatalf("UsageUpdated ContextWindow.MaxTokens = %d, want 2000000", gotUsageMax)
	}
	if reqModel := captureClient.lastRequestedModel(); reqModel != "grok-DeepSeekflash" {
		t.Fatalf("upstream request model was tampered: got %q, want %q", reqModel, "grok-DeepSeekflash")
	}

	// 3. 离线兜底：未注入 modelCatalog 时，catalog_ref 自动回退 CachedContextWindow（2000000）。
	offlineDrv := NewDriver(mgr)
	offlineTarget, err := offlineDrv.ResolveContinuationTarget(ctx, contracts.ContinuationTargetSpec{
		ProviderID:    "bamboo",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ModelProvider: "relay",
		ModelID:       "grok-DeepSeekflash",
	}, nil, harness.DriverDeps{Config: mgr})
	if err != nil {
		t.Fatalf("offline ResolveContinuationTarget failed: %v", err)
	}
	if offlineTarget.ContextWindowTokens != 2000000 || offlineTarget.ModelID != "grok-DeepSeekflash" {
		t.Fatalf("offline cached fallback mismatch: %+v", offlineTarget)
	}
}
