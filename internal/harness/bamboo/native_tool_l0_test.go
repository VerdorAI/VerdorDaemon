package bamboo

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	bambooagent "github.com/bamboo-services/bamboo-agent/agent"
	"github.com/bamboo-services/bamboo-messages/bamboo"
)

type recordingObserver struct {
	mu     sync.Mutex
	events []contracts.NativeToolEvent
}

func (o *recordingObserver) OnNativeToolEvent(ev contracts.NativeToolEvent) {
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
}

func (o *recordingObserver) list() []contracts.NativeToolEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]contracts.NativeToolEvent(nil), o.events...)
}

type parallelBatchStreamClient struct {
	mu   sync.Mutex
	step int
}

func (c *parallelBatchStreamClient) Chat(_ context.Context, _ []bamboo.BambooMessage, _ string, _ *bamboo.RequestConfig) (<-chan bamboo.StreamEvent, error) {
	c.mu.Lock()
	step := c.step
	c.step++
	c.mu.Unlock()

	ch := make(chan bamboo.StreamEvent, 24)
	go func() {
		defer close(ch)
		ch <- bamboo.StreamEvent{Type: bamboo.EventMessageStart, Usage: &bamboo.Usage{InputTokens: 10}}
		if step == 0 {
			// 同批次两条并发只读产物工具调用，测试 toolTrackingBambooClient 的真 L0 直绑与完整入参富化。
			calls := []struct {
				id   string
				name string
				args string
			}{
				{id: "tc_l0_a", name: mcpbridge.ToolNameArtifactList, args: `{"query":"alpha"}`},
				{id: "tc_l0_b", name: mcpbridge.ToolNameArtifactList, args: `{"query":"beta"}`},
			}
			for i, tc := range calls {
				ch <- bamboo.StreamEvent{
					Type:         bamboo.EventContentBlockStart,
					Index:        i,
					ContentBlock: bamboo.NewToolUseBlock(tc.id, tc.name, nil),
				}
				ch <- bamboo.StreamEvent{
					Type:  bamboo.EventContentBlockDelta,
					Index: i,
					Delta: &bamboo.StreamDelta{Type: bamboo.DeltaInputJSON, PartialJSON: tc.args},
				}
				ch <- bamboo.StreamEvent{Type: bamboo.EventContentBlockStop, Index: i}
			}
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

func (c *parallelBatchStreamClient) Complete(context.Context, []bamboo.BambooMessage, string, *bamboo.RequestConfig) (*bamboo.Response, error) {
	return nil, errors.New("unused")
}

func TestBambooToolTrackingL0DirectBindingAndEnrichedStart(t *testing.T) {
	ctx := context.Background()
	mgr := newSessionTestManager(t)
	dir := t.TempDir()

	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:     "dmn-l0",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	artProv, err := mcpbridge.NewArtifactToolProvider(mcpbridge.ArtifactToolProviderOptions{Service: artSvc})
	if err != nil {
		t.Fatalf("NewArtifactToolProvider: %v", err)
	}

	obs := &recordingObserver{}
	router := mcpbridge.NewRouter()
	router.SetNativeToolObserver(obs)
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name:     "artifact",
		Provider: artProv,
		Executor: artProv,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
	scopedArt, err := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
		Router:          router,
		AllowedPrefixes: []string{mcpbridge.ArtifactToolPrefix, mcpbridge.CommentToolPrefix},
	})
	if err != nil {
		t.Fatalf("NewScopedNativeRouter: %v", err)
	}

	sess := newBambooSession(mgr, func(platformai.ResolvedModelTarget) (bamboo.BambooClient, error) {
		return &parallelBatchStreamClient{}, nil
	}, contracts.OpenSessionOptions{
		SessionID:     "sess_l0",
		ArtifactTools: scopedArt,
	}, "openai", "gpt-4.1", "", "default")
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "turn_l0", Prompt: "list both"}); err != nil {
		t.Fatalf("StartTurn: %v", err)
	}

	enrichedInputs := make(map[string]string)
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev := <-sess.Events():
			if ev.Kind == contracts.CanonicalEventToolCallStarted && strings.TrimSpace(ev.InputJSON) != "" {
				enrichedInputs[ev.ToolCallID] = ev.InputJSON
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatalf("expected COMPLETED, got %+v", ev)
				}
				goto done
			}
		case <-deadline:
			t.Fatal("timed out waiting for Bamboo L0 turn")
		}
	}

done:
	if !strings.Contains(enrichedInputs["tc_l0_a"], "alpha") || !strings.Contains(enrichedInputs["tc_l0_b"], "beta") {
		t.Fatalf("expected enriched ToolCallStarted with full InputJSON, got %+v", enrichedInputs)
	}

	// 验证 Router 旁路收到了严格对应的真 L0 ToolCallID（区分 alpha 与 beta）。
	seenByQuery := make(map[string]string)
	for _, ev := range obs.list() {
		if ev.Kind == contracts.NativeToolEventCompleted {
			if strings.Contains(ev.RawArgsJSON, "alpha") {
				seenByQuery["alpha"] = ev.ToolCallID
			}
			if strings.Contains(ev.RawArgsJSON, "beta") {
				seenByQuery["beta"] = ev.ToolCallID
			}
		}
	}
	if seenByQuery["alpha"] != "tc_l0_a" || seenByQuery["beta"] != "tc_l0_b" {
		t.Fatalf("expected exact L0 ToolCallID binding per call, got %+v (events=%+v)", seenByQuery, obs.list())
	}
}

func TestComputerBridgeToolEnforcesC2RevocationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	binding := contracts.ComputerTurnTokenBinding{
		SessionID:            "sess_cu_rev",
		TurnID:               "turn_cu_rev",
		LeaseID:              "lease_1",
		ConnectionGeneration: 1,
		ControlEpoch:         1,
		Caller:               "bamboo_top_level",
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
		observeJSON: `{"app_name":"Notes","snapshot":"s1"}`,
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
	cred, err := srv.IssueComputerTurnToken(binding)
	if err != nil {
		t.Fatalf("IssueComputerTurnToken: %v", err)
	}

	// 1. 缺 ComputerTokenAuth 时 fail-closed 拒绝。
	unwired := buildComputerTurnTools(contracts.OpenSessionOptions{
		SessionID:     binding.SessionID,
		ComputerTools: router,
	}, &cred, nil)
	res, err := unwired[0].Execute(ctx, json.RawMessage(`{}`))
	if err != nil || !res.IsError {
		t.Fatalf("expected fail-closed error when ComputerTokenAuth is nil, got res=%+v err=%v", res, err)
	}

	// 2. 令牌有效时放行，吊销后立即拒绝，绝不绕过 C2 屏障。
	wired := buildComputerTurnTools(contracts.OpenSessionOptions{
		SessionID:         binding.SessionID,
		ComputerTools:     router,
		ComputerTokenAuth: srv,
	}, &cred, nil)
	okRes, err := wired[0].Execute(ctx, json.RawMessage(`{}`))
	if err != nil || okRes.IsError {
		t.Fatalf("expected valid token call to succeed, got res=%+v err=%v", okRes, err)
	}

	srv.RevokeComputerTurnToken(binding.SessionID, binding.TurnID)
	revRes, err := wired[0].Execute(ctx, json.RawMessage(`{}`))
	if err != nil || !revRes.IsError {
		t.Fatalf("expected revoked C2 token call rejected immediately, got res=%+v err=%v", revRes, err)
	}
}

func TestBambooPermissionHandlerSinglePointAndPlanMode(t *testing.T) {
	mgr := newSessionTestManager(t)
	ctx := context.Background()

	sess := newBambooSession(mgr, nil, contracts.OpenSessionOptions{SessionID: "sess_perm"}, "openai", "gpt-4.1", "", "ask")
	defer func() { _ = sess.Close(ctx) }()

	// 非 plan 模式：verdor-core 托管工具单次放行（由 verdor-core 内聚审批点负责）。
	askHandler := sess.makePermissionHandler("t1", "ask")
	for _, tool := range []string{"verdor_browser_evaluate", "verdor_artifact_create", "plugin__demo__act", "propose_project_rename"} {
		res, err := askHandler(ctx, tool, json.RawMessage(`{}`))
		if err != nil || res.Behavior != bambooagent.PermissionAllow {
			t.Fatalf("non-plan mode must single-shot allow verdor-core tool %q, got %+v err=%v", tool, res, err)
		}
	}

	// plan 模式：只读内置工具放行，写内置工具硬拦截。
	planHandler := sess.makePermissionHandler("t2", "plan")
	readRes, err := planHandler(ctx, "verdor_artifact_read", json.RawMessage(`{}`))
	if err != nil || readRes.Behavior != bambooagent.PermissionAllow {
		t.Fatalf("plan mode must allow read-only builtin tool, got %+v err=%v", readRes, err)
	}
	writeRes, err := planHandler(ctx, "verdor_artifact_create", json.RawMessage(`{}`))
	if err != nil || writeRes.Behavior != bambooagent.PermissionDeny {
		t.Fatalf("plan mode must deny write builtin tool, got %+v err=%v", writeRes, err)
	}
}
