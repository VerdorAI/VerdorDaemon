package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// modeLessGrokFakeSession 模拟 Grok 1.0.70 的原生 ACP 行为：
//   - configOptions 仅含 [model, reasoning_effort]，不含 mode 项；
//   - 建会/重启时（可配置）立刻在 events 通道压入一条无 mode 的 CanonicalEventConfigOptionsUpdated；
//   - 热切 model/reasoning_effort 后仅回传无 mode 的 [model, reasoning_effort]。
type modeLessGrokFakeSession struct {
	mu          sync.Mutex
	extID       string
	autoApprove bool
	events      chan contracts.CanonicalEvent
	modelVal    string
	effortVal   string
	closed      bool
}

func newModeLessGrokFakeSession(extID string, autoApprove bool, emitImmediateUpdate bool) *modeLessGrokFakeSession {
	s := &modeLessGrokFakeSession{
		extID:       extID,
		autoApprove: autoApprove,
		events:      make(chan contracts.CanonicalEvent, 16),
		modelVal:    "grok-4",
		effortVal:   "high",
	}
	if emitImmediateUpdate {
		// 复现 Grok 收到 set_config_option 后在 OpenSession 返回前立即推送无 mode config_option_update 的真实竞态。
		s.events <- contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventConfigOptionsUpdated,
			ConfigOptions: s.rawModeLessOptionsLocked(),
		}
	}
	return s
}

func (s *modeLessGrokFakeSession) rawModeLessOptionsLocked() []*corev1.SessionConfigOption {
	return []*corev1.SessionConfigOption{
		{
			Id:           "model",
			Name:         "Model",
			Category:     "model",
			Kind:         "select",
			CurrentValue: s.modelVal,
			Choices: []*corev1.SessionConfigChoice{
				{Value: "grok-4", Label: "Grok 4"},
				{Value: "grok-4-fast", Label: "Grok 4 Fast"},
			},
		},
		{
			Id:           "reasoning_effort",
			Name:         "Reasoning Effort",
			Category:     "thought_level",
			Kind:         "select",
			CurrentValue: s.effortVal,
			Choices: []*corev1.SessionConfigChoice{
				{Value: "high", Label: "High"},
				{Value: "xhigh", Label: "X-High"},
			},
		},
	}
}

func (s *modeLessGrokFakeSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_ACP
}
func (s *modeLessGrokFakeSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: true, SupportsToolApproval: true}
}
func (s *modeLessGrokFakeSession) ExternalSessionID() string               { return s.extID }
func (s *modeLessGrokFakeSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *modeLessGrokFakeSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rawModeLessOptionsLocked()
}
func (s *modeLessGrokFakeSession) SetConfigOption(_ context.Context, optionID, value string, _ bool, isBool bool) ([]*corev1.SessionConfigOption, error) {
	if !isBool && contracts.IsPermissionModeOption(nil, optionID) {
		return nil, contracts.ErrModeSwitchRequiresRestart
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch optionID {
	case "model":
		s.modelVal = value
	case "reasoning_effort":
		s.effortVal = value
	}
	return s.rawModeLessOptionsLocked(), nil
}
func (s *modeLessGrokFakeSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: s.extID}, nil
}
func (s *modeLessGrokFakeSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (s *modeLessGrokFakeSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (s *modeLessGrokFakeSession) Interrupt(_ context.Context, _, _ string) error { return nil }
func (s *modeLessGrokFakeSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (s *modeLessGrokFakeSession) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.events)
	}
	return nil
}

func waitForOpenedSessionCount(t *testing.T, mu *sync.Mutex, opened *[]contracts.OpenSessionOptions, want int) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		mu.Lock()
		n := len(*opened)
		mu.Unlock()
		if n >= want {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("timeout waiting for %d opened harness sessions, got %d", want, n)
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func TestBUG0205_ModeLessACPYOLOSurvivesImmediateConfigUpdateAndModelSwitch(t *testing.T) {
	store := newMemStore()
	var (
		mu       sync.Mutex
		opened   []contracts.OpenSessionOptions
		sessions []*modeLessGrokFakeSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			opened = append(opened, opts)
			mode, _ := contracts.ExtractPermissionModeFromHarnessOptions(opts.HarnessOptions)
			isYOLO := contracts.IsYOLOPermissionMode(mode)
			// 每次重建都立即推送无 mode 的 config_option_update，模拟 Grok 重启秒弹回竞态。
			sess := newModeLessGrokFakeSession("grok-ext-1", isYOLO, len(sessions) > 0)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-bug0205-a",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx := withClient(context.Background(), "desktop", "desk-bug0205-a")
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderId:    "grok",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 1. 切换为完全权限（YOLO），等待异步重启完成并让事件泵消费缓冲的 config_option_update。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "mode", Value: "yolo"},
		},
	}); err != nil {
		t.Fatalf("SetConfigOption(yolo): %v", err)
	}
	waitForOpenedSessionCount(t, &mu, &opened, 2)
	// 给事件泵充分时间消费建会时已压入的无 mode ConfigOptionsUpdated 事件。
	time.Sleep(80 * time.Millisecond)

	if !pool.isSessionYOLOPermissionMode(ctx, sid) {
		t.Fatalf("expected session to remain in YOLO mode after immediate mode-less config_option_update")
	}

	// 2. 在 YOLO 态热切模型（底层仅回传 [model, reasoning_effort]），权限绝不得回弹。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-model",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "model", Value: "grok-4-fast"},
		},
	}); err != nil {
		t.Fatalf("SetConfigOption(model): %v", err)
	}
	if !pool.isSessionYOLOPermissionMode(ctx, sid) {
		t.Fatalf("expected session to remain in YOLO mode after model switch on mode-less ACP agent")
	}
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if gotMode := contracts.ExtractPermissionModeFromConfigOptions(snap.GetSession().GetConfigOptions()); !contracts.IsYOLOPermissionMode(gotMode) {
		t.Fatalf("expected persisted mode=yolo, got %q", gotMode)
	}
}

func TestBUG0205_DowngradeFromYOLODoesNotResurrectOnHibernateWake(t *testing.T) {
	store := newMemStore()
	var (
		mu       sync.Mutex
		opened   []contracts.OpenSessionOptions
		sessions []*modeLessGrokFakeSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			opened = append(opened, opts)
			mode, _ := contracts.ExtractPermissionModeFromHarnessOptions(opts.HarnessOptions)
			sess := newModeLessGrokFakeSession("grok-ext-2", contracts.IsYOLOPermissionMode(mode), false)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-bug0205-b",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx := withClient(context.Background(), "desktop", "desk-bug0205-b")
	// 1. 欢迎页直接以 YOLO + 静态启动选项建会。
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		ProviderId:    "grok",
		HarnessOptions: map[string]string{
			"mode":                         "yolo",
			"dangerously_skip_permissions": "true",
			"sandbox":                      "true",
		},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// sessionLaunchOpts 必须保留静态参数 sandbox，同时彻底剥离易变权限键，防双真相源。
	savedLaunch := pool.loadSessionLaunchOpts(sid)
	if savedLaunch["sandbox"] != "true" {
		t.Fatalf("expected static launch opt sandbox=true preserved, got %+v", savedLaunch)
	}
	if _, hasMode := contracts.ExtractPermissionModeFromHarnessOptions(savedLaunch); hasMode {
		t.Fatalf("expected permission keys stripped from sessionLaunchOpts, got %+v", savedLaunch)
	}

	// 2. 对话中显式降级切回 default，随后底层推送一条无 mode 的 config_option_update。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-downgrade",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "mode", Value: "default"},
		},
	}); err != nil {
		t.Fatalf("SetConfigOption(default): %v", err)
	}
	waitForOpenedSessionCount(t, &mu, &opened, 2)
	mu.Lock()
	secondSess := sessions[1]
	mu.Unlock()
	secondSess.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventConfigOptionsUpdated,
		ConfigOptions: secondSess.ConfigOptions(),
	}
	time.Sleep(60 * time.Millisecond)

	if pool.isSessionYOLOPermissionMode(ctx, sid) {
		t.Fatal("expected session downgraded to default (non-YOLO)")
	}

	// 3. 主动触发 RefreshConfigOptions（无 mode 快照）亦必须保留显式降级后的 default，防 F4 洗空后复活。
	pool.mu.RLock()
	actor := pool.actors[sid]
	pool.mu.RUnlock()
	if actor == nil {
		t.Fatal("expected active actor")
	}
	if err := actor.RefreshConfigOptions(ctx); err != nil {
		t.Fatalf("RefreshConfigOptions: %v", err)
	}
	recAfterRefresh, err := store.GetSession(ctx, sid)
	if err != nil {
		t.Fatalf("GetSession after RefreshConfigOptions: %v", err)
	}
	if got := contracts.ExtractPermissionModeFromConfigOptions(recAfterRefresh.ConfigOptions); got != "default" {
		t.Fatalf("expected explicit default preserved after RefreshConfigOptions, got %q", got)
	}

	// 4. 休眠后再发消息唤醒：必须以 default（dangerously_skip_permissions=false）拉起，严禁复活 Zombie YOLO！
	if hibernated := actor.HibernateIfIdle(ctx, 0, true); !hibernated {
		t.Fatal("expected actor to hibernate when idle")
	}
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-wake-turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello after wake"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn after hibernate: %v", err)
	}
	waitForOpenedSessionCount(t, &mu, &opened, 3)

	mu.Lock()
	wakeOpts := opened[2].HarnessOptions
	mu.Unlock()
	wakeMode, _ := contracts.ExtractPermissionModeFromHarnessOptions(wakeOpts)
	if contracts.IsYOLOPermissionMode(wakeMode) {
		t.Fatalf("Zombie YOLO resurrected on wake! wakeOpts=%+v", wakeOpts)
	}
	if wakeOpts["sandbox"] != "true" {
		t.Fatalf("expected static launch opt sandbox=true on wake, got %+v", wakeOpts)
	}
}
