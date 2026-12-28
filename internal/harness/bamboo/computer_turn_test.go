package bamboo

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type testComputerBackend struct {
	mu           sync.Mutex
	expectedAuth contracts.MCPCallAuthContext
	calls        []contracts.ComputerToolCallParams
	observeJSON  string
	imagePNG     []byte
}

func (b *testComputerBackend) Status(context.Context, contracts.MCPCallAuthContext) contracts.ComputerStatusSummary {
	return contracts.ComputerStatusSummary{}
}

func (b *testComputerBackend) VerifyTurnCaller(_ context.Context, auth contracts.MCPCallAuthContext) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if auth != b.expectedAuth {
		return contracts.ErrComputerCallerUnauthorized
	}
	return nil
}

func (b *testComputerBackend) ExecuteOperation(_ context.Context, params contracts.ComputerToolCallParams) (contracts.ComputerToolCallOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, params)
	return contracts.ComputerToolCallOutcome{
		Delivery:      contracts.ComputerDeliveryDispatched,
		ResultJSON:    b.observeJSON,
		ImagePNG:      b.imagePNG,
		ImageMimeType: "image/png",
	}, nil
}

func (b *testComputerBackend) InvalidatePreparedForSession(string, string)         {}
func (b *testComputerBackend) RevokeTurn(context.Context, string, string, string) {}
func (b *testComputerBackend) RevokeSession(context.Context, string, string)      {}
func (b *testComputerBackend) RevokeAll(context.Context, string)                  {}

type testComputerCfg struct {
	contracts.ConfigManager
}

func (*testComputerCfg) Settings(context.Context) (*contracts.SettingsConfig, error) {
	e := true
	return &contracts.SettingsConfig{
		ComputerUse: &contracts.ComputerUseConfig{
			Enabled:       &e,
			ImagesEnabled: &e,
		},
	}, nil
}

func (*testComputerCfg) ConfigSummary(context.Context) (*corev1.GetConfigSummaryResponse, error) {
	e := true
	return &corev1.GetConfigSummaryResponse{
		ComputerUseEnabled:       &e,
		ComputerUseImagesEnabled: &e,
	}, nil
}

type scriptComputerClient struct {
	mu           sync.Mutex
	seenToolSets [][]string
	toolCalls    int
	lastMessages []bamboo.BambooMessage
}

func (c *scriptComputerClient) Chat(_ context.Context, messages []bamboo.BambooMessage, _ string, cfg *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	c.mu.Lock()
	var names []string
	if cfg != nil {
		for _, t := range cfg.Tools {
			names = append(names, t.Name)
		}
	}
	c.seenToolSets = append(c.seenToolSets, names)
	c.lastMessages = append([]bamboo.BambooMessage(nil), messages...)
	step := c.toolCalls
	hasComputer := false
	for _, n := range names {
		if n == "verdor_computer_observe" {
			hasComputer = true
			break
		}
	}
	c.mu.Unlock()

	ch := make(chan bamboo.StreamEvent, 16)
	go func() {
		defer close(ch)
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: 10}}
		if step == 0 && hasComputer {
			c.mu.Lock()
			c.toolCalls++
			c.mu.Unlock()
			ch <- bamboo.StreamEvent{
				Type:         bamboo.EventContentBlockStart,
				Index:        0,
				ContentBlock: bamboo.NewToolUseBlock("tu_cu_1", "verdor_computer_observe", map[string]any{"image": true}),
			}
			ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockStop, Index: 0}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonToolUse}}
			ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
			return
		}
		ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockDelta, Delta: &bamboo.StreamDelta{Type: bamboo.DeltaTextDelta, Text: "done"}}
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageDelta, Delta: &bamboo.MessageDelta{StopReason: bamboo.FinishReasonEndTurn}}
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStop}
	}()
	return ch, nil
}

func (c *scriptComputerClient) Complete(context.Context, []bamboo.BambooMessage, string, *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, errors.New("unused")
}

func TestBambooSessionComputerTurnIsolationAndImageStrip(t *testing.T) {
	mgr := newSessionTestManager(t)
	ctx := context.Background()

	binding := contracts.ComputerTurnTokenBinding{
		SessionID:            "sess-bamboo-cu",
		TurnID:               "turn-cu-1",
		LeaseID:              "lease-cu-1",
		ConnectionGeneration: 1,
		ControlEpoch:         1,
		Caller:               "bamboo_top_level",
		HarnessKind:          "bamboo",
	}
	backend := &testComputerBackend{
		expectedAuth: contracts.MCPCallAuthContext{
			Scope:                contracts.MCPTokenScopeComputerTurn,
			SessionID:            binding.SessionID,
			TurnID:               binding.TurnID,
			LeaseID:              binding.LeaseID,
			ConnectionGeneration: binding.ConnectionGeneration,
			ControlEpoch:         binding.ControlEpoch,
			Caller:               binding.Caller,
		},
		observeJSON: `{"snapshot":"snap-1","text":"SECRET_IN_BAMBOO_TURN"}`,
		imagePNG:    []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a},
	}

	prov, err := mcpbridge.NewComputerToolProvider(mcpbridge.ComputerToolProviderOptions{
		Backend:       backend,
		ConfigManager: &testComputerCfg{},
	})
	if err != nil {
		t.Fatalf("NewComputerToolProvider: %v", err)
	}
	router := mcpbridge.NewRouter()
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name:     "computer",
		Prefix:   mcpbridge.ComputerToolPrefix,
		Provider: prov,
		Executor: prov,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
	srv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{Router: router})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	turnCred, err := srv.IssueComputerTurnToken(binding)
	if err != nil {
		t.Fatalf("IssueComputerTurnToken: %v", err)
	}

	llm := &scriptComputerClient{}
	scopedComputer, err := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
		Router:          router,
		AllowedPrefixes: []string{mcpbridge.ComputerToolPrefix},
	})
	if err != nil {
		t.Fatalf("NewScopedNativeRouter: %v", err)
	}
	// 特意使用 "default" 权限模式，确保不会因缺 yolo 而向 Daemon 抛出 ApprovalRequested 阻塞或泄漏入参。
	sess := newBambooSession(mgr, func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return llm, nil
	}, contracts.OpenSessionOptions{
		SessionID:         binding.SessionID,
		ComputerTools:     scopedComputer,
		ComputerTokenAuth: srv,
	}, "openai", "gpt-4.1", "", "default")
	defer func() { _ = sess.Close(context.Background()) }()

	// 1. 授权轮次：暴露 verdor_computer_* 并真实执行 observe，但强制剥离 image: true -> false。
	if _, err := sess.StartTurn(ctx, contracts.TurnInput{
		TurnID:           binding.TurnID,
		Prompt:           "inspect window",
		ComputerTurnAuth: &turnCred,
	}); err != nil {
		t.Fatalf("StartTurn authorized: %v", err)
	}

	var events []contracts.CanonicalEvent
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-sess.Events():
			events = append(events, ev)
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatalf("expected COMPLETED settlement, got %+v", ev)
				}
				goto afterTurn1
			}
		case <-deadline:
			t.Fatal("timed out waiting for authorized turn settlement")
		}
	}

afterTurn1:
	backend.mu.Lock()
	if len(backend.calls) != 1 {
		backend.mu.Unlock()
		t.Fatalf("expected 1 ExecuteOperation call, got %d", len(backend.calls))
	}
	call := backend.calls[0]
	backend.mu.Unlock()
	if call.Operation != "observe" || call.IncludeImage {
		t.Fatalf("expected observe with IncludeImage=false (C5 stripped for text-only Bamboo), got %+v", call)
	}

	rawEvents, _ := json.Marshal(events)
	if strings.Contains(string(rawEvents), turnCred.Token) {
		t.Fatal("bearer token leaked into canonical events")
	}
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventApprovalRequested {
			t.Fatalf("computer tool must not emit daemon ApprovalRequested, got %+v", ev)
		}
	}

	// 吊销逐轮令牌后执行普通轮次：普通轮次绝不可见 verdor_computer_*，且直调工具也必须因 401/未挂载而被拒绝。
	srv.RevokeComputerTurnToken(binding.SessionID, binding.TurnID)
	if _, err := sess.StartTurn(ctx, contracts.TurnInput{
		TurnID: "turn-ordinary-2",
		Prompt: "normal turn without computer access",
	}); err != nil {
		t.Fatalf("StartTurn ordinary: %v", err)
	}
	deadline = time.After(5 * time.Second)
	for {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatalf("expected ordinary turn COMPLETED, got %+v", ev)
				}
				goto afterTurn2
			}
		case <-deadline:
			t.Fatal("timed out waiting for ordinary turn settlement")
		}
	}

afterTurn2:
	llm.mu.Lock()
	defer llm.mu.Unlock()
	if len(llm.seenToolSets) < 3 {
		t.Fatalf("expected >= 3 model requests across both turns, got %d", len(llm.seenToolSets))
	}
	ordinaryTools := llm.seenToolSets[len(llm.seenToolSets)-1]
	for _, n := range ordinaryTools {
		if strings.HasPrefix(n, "verdor_computer_") {
			t.Fatalf("ordinary turn must NOT expose %q", n)
		}
	}
}
