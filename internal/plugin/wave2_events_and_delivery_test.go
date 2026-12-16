package plugin

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type spyWorkspaceWatcher struct {
	mu           sync.Mutex
	registered   map[string][]string
	unregistered []string
}

func (s *spyWorkspaceWatcher) RegisterPluginWorkspaceWatch(_ context.Context, subID, _ string, mountIDs []string) error {
	s.mu.Lock()
	if s.registered == nil {
		s.registered = make(map[string][]string)
	}
	s.registered[subID] = append([]string(nil), mountIDs...)
	s.mu.Unlock()
	return nil
}

func (s *spyWorkspaceWatcher) UnregisterPluginWorkspaceWatch(_ context.Context, subID string) error {
	s.mu.Lock()
	s.unregistered = append(s.unregistered, subID)
	delete(s.registered, subID)
	s.mu.Unlock()
	return nil
}

type stubDeliveryBackend struct {
	mu          sync.Mutex
	calls       int
	totalQueued uint32
}

func (s *stubDeliveryBackend) DeliverSessionTurn(_ context.Context, pluginID, _, sessionID, _ string, _ []string, _ pluginv1.PluginDeliveryIntent, idemKey string) (*pluginv1.DeliverSessionTurnResponse, error) {
	s.mu.Lock()
	s.calls++
	n := s.calls
	s.mu.Unlock()
	return &pluginv1.DeliverSessionTurnResponse{
		Ok:         true,
		DeliveryId: "dlv-" + pluginID + "-" + idemKey,
		TurnId:     "turn-" + string(rune('0'+n)),
		Status:     "QUEUED",
	}, nil
}

func (s *stubDeliveryBackend) GetDeliveryResult(_ context.Context, _, _, _, _, _ string) (*pluginv1.GetDeliveryResultResponse, error) {
	return &pluginv1.GetDeliveryResultResponse{Found: false}, nil
}

func (s *stubDeliveryBackend) GetDeliveryQueue(_ context.Context, _, _, _ string) (*pluginv1.GetDeliveryQueueResponse, error) {
	return &pluginv1.GetDeliveryQueueResponse{TotalQueued: s.totalQueued}, nil
}

func TestWave2EventRouterIsolationSelfLoopWatchLifecycleAndGap(t *testing.T) {
	ctx := context.Background()
	receivedCh := make(chan *pluginv1.OnEventRequest, 16)
	router := NewPluginEventRouter(func(_ context.Context, _ *PluginSessionAuth, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
		receivedCh <- req
		var ack uint64
		for _, e := range req.GetEvents() {
			if e.GetCursor() > ack {
				ack = e.GetCursor()
			}
		}
		return &pluginv1.OnEventResponse{Ok: true, AckCursor: ack}, nil
	})
	defer router.Close()

	watcher := &spyWorkspaceWatcher{}
	router.SetWorkspaceWatcher(watcher)

	auth := &PluginSessionAuth{
		PluginID: "ev-plugin",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "ev-plugin",
			Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostEvents}},
			Permissions:   []string{"events:workspace", "events:delivery", "events:approval"},
		},
		GrantedPermissions: []string{"events:workspace", "events:delivery"},
		Scope: InvocationScope{
			ProjectID:       "proj-1",
			BoundSessionID:  "sess-1",
			AllowedMountIDs: []string{"m-1"},
			GrantRevision:   1,
		},
	}

	// 1. 拒绝通配符与未授权事件域。
	if _, err := router.UpdateSubscription(ctx, auth, &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:*"},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("expected events:* rejected, got %v", err)
	}
	if _, err := router.UpdateSubscription(ctx, auth, &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:approval"},
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected ungranted events:approval rejected, got %v", err)
	}

	// 2. 订阅 events:workspace + events:delivery，验证宿主生成 plugin-runtime:* 目录监听订阅。
	subResp, err := router.UpdateSubscription(ctx, auth, &pluginv1.UpdateEventSubscriptionRequest{
		Domains: []string{"events:workspace", "events:delivery"},
	})
	if err != nil || !subResp.Ok || len(subResp.ActiveDomains) != 2 {
		t.Fatalf("UpdateSubscription failed: %+v err=%v", subResp, err)
	}
	watcher.mu.Lock()
	var watchID string
	for k := range watcher.registered {
		watchID = k
	}
	watcher.mu.Unlock()
	if !strings.HasPrefix(watchID, "plugin-runtime:ev-plugin:") {
		t.Fatalf("expected host-generated plugin-runtime:* watch id, got %q", watchID)
	}

	// 3. 跨项目事件与 origin_plugin_id 自触发事件必须被静默过滤。
	if n := router.Publish(&pluginv1.PluginEventEnvelope{
		Domain:    "events:delivery",
		EventType: "DeliveryQueued",
		ProjectId: "proj-other",
		SessionId: "sess-1",
	}); n != 0 {
		t.Fatalf("cross-project event must be dropped, enqueued=%d", n)
	}
	if n := router.Publish(&pluginv1.PluginEventEnvelope{
		Domain:         "events:delivery",
		EventType:      "DeliveryQueued",
		ProjectId:      "proj-1",
		SessionId:      "sess-1",
		OriginPluginId: "ev-plugin",
	}); n != 0 {
		t.Fatalf("self-originated event must be dropped to prevent loop, enqueued=%d", n)
	}

	// 4. 合法同作用域事件正常派发且分配插件独立单调游标。
	if n := router.Publish(&pluginv1.PluginEventEnvelope{
		Domain:      "events:workspace",
		EventType:   "WorkspaceChanged",
		ProjectId:   "proj-1",
		MountId:     "m-1",
		PayloadJson: `{"git_changed":true}`,
	}); n != 1 {
		t.Fatalf("expected 1 plugin enqueued, got %d", n)
	}
	select {
	case batch := <-receivedCh:
		if len(batch.Events) != 1 || batch.Events[0].Cursor != 1 || batch.Events[0].Domain != "events:workspace" {
			t.Fatalf("unexpected delivered event batch: %+v", batch)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async plugin event dispatch")
	}

	// 5. 撤权时立即清空订阅并释放 plugin-runtime:* 目录监听。
	router.RevokePlugin("", "ev-plugin")
	watcher.mu.Lock()
	unregCount := len(watcher.unregistered)
	watcher.mu.Unlock()
	if unregCount != 1 {
		t.Fatalf("expected workspace watch released on revoke, got %d", unregCount)
	}
	recState, err := router.GetRecoveryState(auth)
	if err != nil || len(recState.ActiveDomains) != 0 {
		t.Fatalf("expected active domains cleared after revoke, got %+v err=%v", recState, err)
	}
}

func TestWave2SessionDeliveryIdempotencyAndQueueRedaction(t *testing.T) {
	ctx := context.Background()
	backend := &stubDeliveryBackend{totalQueued: 4}
	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{SessionDelivery: backend})

	authA := &PluginSessionAuth{
		PluginID: "plugin-a",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "plugin-a",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/p"},
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostSessionDelivery}},
			Permissions:   []string{"session:deliver", "session:delivery_read", "session:queue_read"},
		},
		GrantedPermissions: []string{"session:deliver", "session:delivery_read", "session:queue_read"},
		Scope:              InvocationScope{ProjectID: "proj-1", BoundSessionID: "sess-1"},
	}
	authB := &PluginSessionAuth{
		PluginID: "plugin-b",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "plugin-b",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/p"},
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostSessionDelivery}},
			Permissions:   []string{"session:delivery_read", "session:queue_read"},
		},
		GrantedPermissions: []string{"session:delivery_read", "session:queue_read"},
		Scope:              InvocationScope{ProjectID: "proj-1", BoundSessionID: "sess-1"},
	}

	// 1. 缺少幂等键被拒。
	if _, err := hub.DeliverSessionTurnForAuth(ctx, authA, &pluginv1.DeliverSessionTurnRequest{
		Prompt: "follow up",
		Intent: pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_ENQUEUE,
	}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("expected missing idempotency_key rejected, got %v", err)
	}

	// 2. 首次投递成功，相同幂等键二次投递去重返回且不重复调用后端。
	d1, err := hub.DeliverSessionTurnForAuth(ctx, authA, &pluginv1.DeliverSessionTurnRequest{
		Prompt:         "check linear issue",
		Intent:         pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_ENQUEUE,
		IdempotencyKey: "issue-42",
	})
	if err != nil || !d1.Ok || d1.Deduplicated || backend.calls != 1 {
		t.Fatalf("first DeliverSessionTurn failed: %+v err=%v calls=%d", d1, err, backend.calls)
	}
	d2, err := hub.DeliverSessionTurnForAuth(ctx, authA, &pluginv1.DeliverSessionTurnRequest{
		Prompt:         "check linear issue",
		Intent:         pluginv1.PluginDeliveryIntent_PLUGIN_DELIVERY_INTENT_ENQUEUE,
		IdempotencyKey: "issue-42",
	})
	if err != nil || !d2.Deduplicated || backend.calls != 1 {
		t.Fatalf("expected deduplicated second delivery, got %+v err=%v calls=%d", d2, err, backend.calls)
	}

	// 3. GetDeliveryResult 强隔离：plugin-a 可查到，plugin-b 查不到 plugin-a 的投递。
	resA, err := hub.GetDeliveryResultForAuth(ctx, authA, &pluginv1.GetDeliveryResultRequest{IdempotencyKey: "issue-42"})
	if err != nil || !resA.Found || resA.DeliveryId != d1.DeliveryId {
		t.Fatalf("plugin-a GetDeliveryResult failed: %+v err=%v", resA, err)
	}
	resB, err := hub.GetDeliveryResultForAuth(ctx, authB, &pluginv1.GetDeliveryResultRequest{DeliveryId: d1.DeliveryId})
	if err != nil || resB.Found {
		t.Fatalf("plugin-b must not see plugin-a delivery, got %+v err=%v", resB, err)
	}

	// 4. GetDeliveryQueue 脱敏视图：plugin-a 见 1 条自有 + 3 条他人计数；plugin-b 见 0 条自有 + 4 条他人计数。
	qA, err := hub.GetDeliveryQueueForAuth(ctx, authA, &pluginv1.GetDeliveryQueueRequest{})
	if err != nil || qA.TotalQueued != 4 || len(qA.OwnItems) != 1 || qA.OtherQueuedCount != 3 {
		t.Fatalf("unexpected plugin-a queue view: %+v err=%v", qA, err)
	}
	qB, err := hub.GetDeliveryQueueForAuth(ctx, authB, &pluginv1.GetDeliveryQueueRequest{})
	if err != nil || qB.TotalQueued != 4 || len(qB.OwnItems) != 0 || qB.OtherQueuedCount != 4 {
		t.Fatalf("unexpected plugin-b queue view: %+v err=%v", qB, err)
	}
}
