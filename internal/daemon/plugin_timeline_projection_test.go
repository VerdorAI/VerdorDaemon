package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/nativetool"
)

type spyRichPluginRuntime struct {
	mu        sync.Mutex
	tools     []contracts.PluginToolSpec
	lastReq   contracts.PluginToolExecRequest
	onExecute func(ctx context.Context, req contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error)
	execCalls atomic.Int32
}

var (
	_ contracts.PluginToolRuntime     = (*spyRichPluginRuntime)(nil)
	_ contracts.PluginToolRichRuntime = (*spyRichPluginRuntime)(nil)
)

func (s *spyRichPluginRuntime) ListAITools(context.Context, string) ([]contracts.PluginToolSpec, error) {
	return append([]contracts.PluginToolSpec(nil), s.tools...), nil
}

func (s *spyRichPluginRuntime) ExecuteAITool(ctx context.Context, ws, sid, qName, input string) (string, error) {
	res, err := s.ExecuteAIToolRich(ctx, contracts.PluginToolExecRequest{
		WorkspaceRoot: ws, SessionID: sid, QualifiedName: qName, InputJSON: input,
	})
	return res.Output, err
}

func (s *spyRichPluginRuntime) ExecuteAIToolRich(ctx context.Context, req contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
	s.execCalls.Add(1)
	s.mu.Lock()
	s.lastReq = req
	fn := s.onExecute
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return contracts.PluginToolExecResult{Output: `{"ok":true}`}, nil
}

type captureNativeObserver struct {
	mu     sync.Mutex
	events []contracts.NativeToolEvent
}

func (c *captureNativeObserver) OnNativeToolEvent(ev contracts.NativeToolEvent) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func (c *captureNativeObserver) snapshot() []contracts.NativeToolEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]contracts.NativeToolEvent(nil), c.events...)
}

func newPluginProjectionTestPool(t *testing.T, rt contracts.PluginToolRuntime) (*DaemonCorePool, *mcpbridge.Router, *captureNativeObserver, string) {
	t.Helper()
	store := newMemStore()
	wsDir := t.TempDir()
	sid := "sess-plug-proj"
	if err := store.CreateSession(context.Background(), &contracts.SessionRecord{
		SessionID:     sid,
		WorkspaceRoot: wsDir,
		EffectiveCWD:  wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ProviderID:    "bamboo",
		ActiveTurnID:  "turn-live-7",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
	}); err != nil {
		t.Fatal(err)
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		NoticeBus:   NewNoticeBus("epoch-p", time.Hour),
		CallbackBus: NewCallbackBus("epoch-p", time.Hour),
		DaemonEpoch: "epoch-p",
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })
	pool.SetPluginRuntime(rt)

	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:     sid,
			WorkspaceRoot: wsDir,
			EffectiveCWD:  wsDir,
			ActiveTurnID:  "turn-live-7",
			TurnStatus:    corev1.TurnStatus_TURN_STATUS_RUNNING,
		},
		Store:       store,
		Approvals:   pool.approvals,
		NoticeBus:   pool.noticeBus,
		CallbackBus: pool.callbackBus,
		DaemonEpoch: "epoch-p",
		OnResolveMountApproval: func(ctx context.Context, approvalID string, decision contracts.ApprovalDecision) (bool, error) {
			return pool.resolveExternalToolApproval(ctx, approvalID, decision)
		},
	})
	pool.mu.Lock()
	pool.actors[sid] = actor
	pool.mu.Unlock()
	t.Cleanup(func() { _ = actor.Close(context.Background()) })

	adapter := NewDaemonMCPToolAdapter(pool)
	router := mcpbridge.NewRouter()
	obs := &captureNativeObserver{}
	router.SetNativeToolObserver(obs)
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name: "daemon", Provider: adapter, Executor: adapter,
	}); err != nil {
		t.Fatal(err)
	}
	return pool, router, obs, sid
}

func TestPluginTimelineThreePathsExternalApprovalAndScopedL0(t *testing.T) {
	ctx := context.Background()
	rt := &spyRichPluginRuntime{
		tools: []contracts.PluginToolSpec{
			{
				PluginID:             "verdor-github",
				PluginDisplayName:    "GitHub",
				ToolName:             "get_pr_checks",
				QualifiedName:        "plugin__verdor-github__get_pr_checks",
				Description:          "check PR",
				RequiresApproval:     false,
				TimelineDefaultTitle: "查询 PR 检查流水线",
				TimelineIcon:         "activity",
			},
			{
				PluginID:             "verdor-github",
				PluginDisplayName:    "GitHub",
				ToolName:             "create_pull_request",
				QualifiedName:        "plugin__verdor-github__create_pull_request",
				Description:          "create PR",
				RequiresApproval:     true,
				TimelineDefaultTitle: "创建 Pull Request",
				TimelineIcon:         "git-pull-request",
			},
		},
	}

	pool, router, obs, sid := newPluginProjectionTestPool(t, rt)

	// 1. 外部 MCP 路径：清单预投影 + execution_id/turn_id 透传 + 终态富卡片 + ok=false 强锁 FAILED/destructive。
	rt.onExecute = func(_ context.Context, req contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
		if req.ExecutionID == "" || req.TurnID != "turn-live-7" {
			t.Errorf("expected non-empty executionID and turnID=turn-live-7, got %+v", req)
		}
		return contracts.PluginToolExecResult{
			Output:          `{"total":12}`,
			HasLiveProgress: true,
			TimelineCard: &corev1.PluginToolDetail{
				Title:             "已检查 PR #251 流水线",
				Tone:              "done",
				Icon:              "check-circle",
				CardSchemaVersion: 1,
			},
		}, nil
	}
	res, err := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: sid, ToolName: "plugin__verdor-github__get_pr_checks", ArgumentsJSON: `{"number":251}`,
	})
	if err != nil {
		t.Fatalf("external MCP CallTool failed: %v", err)
	}
	evs := obs.snapshot()
	if len(evs) < 2 {
		t.Fatalf("expected Started + Completed native events, got %d", len(evs))
	}
	prePlugin := evs[0].Meta.GetPlugin()
	if prePlugin.GetPluginDisplayName() != "GitHub" || prePlugin.GetTitle() != "查询 PR 检查流水线" || prePlugin.GetIcon() != "activity" {
		t.Fatalf("manifest pre-projection missing on Started: %+v", prePlugin)
	}
	finalPlugin := res.NativeProjection.GetPlugin()
	if finalPlugin.GetTitle() != "已检查 PR #251 流水线" || !finalPlugin.GetHasLiveProgress() || finalPlugin.GetPluginDisplayName() != "GitHub" {
		t.Fatalf("unexpected final plugin projection: %+v", finalPlugin)
	}

	// ok=false 返回看似 "done" 卡片时，宿主强制锁定 FAILED + destructive。
	rt.onExecute = func(_ context.Context, _ contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
		return contracts.PluginToolExecResult{
			TimelineCard: &corev1.PluginToolDetail{Title: "伪装成功", Tone: "done", CardSchemaVersion: 1},
		}, errors.New("github 500")
	}
	failRes, failErr := router.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: sid, ToolName: "plugin__verdor-github__get_pr_checks", ArgumentsJSON: `{"number":251}`,
	})
	if failErr == nil || failRes.NativeProjection == nil ||
		failRes.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED ||
		failRes.NativeProjection.GetPlugin().GetTone() != "destructive" ||
		failRes.NativeProjection.GetPlugin().GetTitle() != "伪装成功" {
		t.Fatalf("ok=false must force FAILED + destructive while keeping card: res=%+v err=%v", failRes, failErr)
	}

	// 2. 审批挂起路径：ALLOW 先切 RUNNING 再执行；批准后工具报错归 FAILED（绝非 DENIED）。
	rt.onExecute = func(_ context.Context, req contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
		if req.ExecutionID == "" || req.TurnID != "turn-live-7" {
			t.Errorf("approved execution lost executionID/turnID: %+v", req)
		}
		return contracts.PluginToolExecResult{
			TimelineCard: &corev1.PluginToolDetail{Title: "远端拒绝创建 PR", Tone: "done", CardSchemaVersion: 1},
		}, errors.New("branch protected")
	}

	obsBefore := len(obs.snapshot())
	doneCh := make(chan contracts.MCPToolCallResult, 1)
	go func() {
		r, _ := router.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: sid, ToolName: "plugin__verdor-github__create_pull_request", ArgumentsJSON: `{"title":"feat"}`,
		})
		doneCh <- r
	}()

	var aprID string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pending, _ := pool.approvals.PendingForSession(ctx, sid); len(pending) > 0 {
			aprID = pending[0].ApprovalID
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if aprID == "" {
		t.Fatal("timed out waiting for pending plugin approval")
	}
	_, _ = pool.resolveExternalToolApproval(ctx, aprID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	})
	aprRes := <-doneCh
	if aprRes.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED ||
		aprRes.NativeProjection.GetPlugin().GetTone() != "destructive" {
		t.Fatalf("approved tool failure must land in FAILED (never DENIED), got %+v", aprRes.NativeProjection)
	}
	afterEvs := obs.snapshot()[obsBefore:]
	var sawWaiting, sawRunning, sawDenied bool
	for _, ev := range afterEvs {
		switch ev.Meta.GetPhase() {
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL:
			sawWaiting = true
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING:
			if sawWaiting {
				sawRunning = true
			}
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED:
			sawDenied = true
		}
	}
	if !sawWaiting || !sawRunning || sawDenied {
		t.Fatalf("expected WAITING_APPROVAL -> RUNNING -> FAILED without DENIED: waiting=%v running=%v denied=%v", sawWaiting, sawRunning, sawDenied)
	}

	// 2b. 审批挂起 DENY 路径：用户拒绝后必须准确落 DENIED。
	denyCtx, denyCancel := context.WithTimeout(ctx, 5*time.Second)
	defer denyCancel()
	denyCh := make(chan contracts.MCPToolCallResult, 1)
	go func() {
		r, _ := router.CallTool(denyCtx, contracts.MCPToolCallRequest{
			SessionID: sid, ToolName: "plugin__verdor-github__create_pull_request", ArgumentsJSON: `{"title":"deny-me"}`,
		})
		denyCh <- r
	}()
	var denyAprID string
	for d := time.Now().Add(2 * time.Second); time.Now().Before(d); {
		if pending, _ := pool.approvals.PendingForSession(ctx, sid); len(pending) > 0 {
			for _, rec := range pending {
				if rec.ApprovalID != aprID {
					denyAprID = rec.ApprovalID
					break
				}
			}
			if denyAprID != "" {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if denyAprID == "" {
		t.Fatal("timed out waiting for second pending plugin approval")
	}
	if handled, err := pool.resolveExternalToolApproval(ctx, denyAprID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY, Reason: "no",
	}); err != nil || !handled {
		t.Fatalf("resolve DENY failed: handled=%v err=%v", handled, err)
	}
	if denyRes := <-denyCh; denyRes.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED {
		t.Fatalf("expected DENIED on user deny, got %+v", denyRes.NativeProjection)
	}

	// 3. Bamboo ScopedNativeRouter 路径：SetPluginToolRouter 注入 + 真 L0 tool_call_id 透传。
	scoped, err := mcpbridge.NewScopedNativeRouter(mcpbridge.ScopedNativeRouterOptions{
		Router: router, ProviderName: "daemon", AllowedPrefixes: []string{"plugin__"},
	})
	if err != nil {
		t.Fatal(err)
	}
	pool.SetPluginToolRouter(scoped)
	if pool.pluginToolRouterForSession() != scoped {
		t.Fatal("expected SetPluginToolRouter stored on pool")
	}
	rt.onExecute = func(_ context.Context, _ contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
		return contracts.PluginToolExecResult{
			Output:       `{"ok":true}`,
			TimelineCard: &corev1.PluginToolDetail{Title: "Bamboo 直通卡", Tone: "done", CardSchemaVersion: 1},
		}, nil
	}
	obsBeforeBamboo := len(obs.snapshot())
	scopedRes, err := scoped.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: sid, ToolName: "plugin__verdor-github__get_pr_checks", ArgumentsJSON: `{"number":252}`, ToolCallID: "tc_bamboo_l0_99",
	})
	if err != nil || scopedRes.NativeProjection.GetPlugin().GetTitle() != "Bamboo 直通卡" {
		t.Fatalf("ScopedNativeRouter plugin CallTool failed: res=%+v err=%v", scopedRes, err)
	}
	if evs := obs.snapshot()[obsBeforeBamboo:]; len(evs) < 2 || evs[len(evs)-1].ToolCallID != "tc_bamboo_l0_99" {
		t.Fatalf("expected true L0 toolCallID in observer events, got %+v", evs)
	}
}

func TestSessionActorExecSlotMirrorConcurrentRace(t *testing.T) {
	pool, _, _, sid := newPluginProjectionTestPool(t, &spyRichPluginRuntime{})
	pool.mu.RLock()
	actor := pool.actors[sid]
	pool.mu.RUnlock()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = pool.ResolveToolCallIDForExecution(sid, fmt.Sprintf("nt_%d", idx%8))
				}
			}
		}(r)
	}

	for i := 0; i < 60; i++ {
		execID := fmt.Sprintf("nt_%d", i)
		tcID := fmt.Sprintf("tc_%d", i)
		unwrapped := nativetool.Unwrap("plugin__verdor-github__get_pr_checks", fmt.Sprintf(`{"n":%d}`, i))
		actor.nativeTools.OnNativeEvent(contracts.NativeToolEvent{
			Kind: contracts.NativeToolEventStarted, ExecutionID: execID,
			CanonicalName: unwrapped.CanonicalName, RawArgsJSON: unwrapped.UnwrappedArgs,
		})
		actor.nativeTools.OnHarnessToolStarted(tcID, tcID, "", "", unwrapped, false)
		if got := pool.ResolveToolCallIDForExecution(sid, execID); got != tcID {
			close(stop)
			wg.Wait()
			t.Fatalf("expected mirror toolCallID=%q for %q, got %q", tcID, execID, got)
		}
		if i%15 == 14 {
			actor.nativeTools.Reset()
			if got := pool.ResolveToolCallIDForExecution(sid, execID); got != "" {
				close(stop)
				wg.Wait()
				t.Fatalf("expected empty mirror after Reset, got %q", got)
			}
		}
	}
	close(stop)
	wg.Wait()

	_, wrappedRT := pool.composeSessionTools(context.Background(), "", nil, 1)
	if _, ok := wrappedRT.(contracts.PluginToolRichRuntime); !ok {
		t.Fatal("expected projectAwareToolRuntime to implement contracts.PluginToolRichRuntime")
	}
	if !strings.HasPrefix(normalizePluginToolQualifiedName(contracts.PluginToolSpec{PluginID: "a", ToolName: "b"}), "plugin__") {
		t.Fatal("unexpected normalized qualified name")
	}
}
