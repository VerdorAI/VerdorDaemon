package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type fakeEffortSwitchSession struct {
	mu               sync.Mutex
	kind             corev1.HarnessKind
	extSessionID     string
	events           chan contracts.CanonicalEvent
	opts             []*corev1.SessionConfigOption
	hotSwitchSucceed bool
	startedTurns     []contracts.TurnInput
	setCalls         []string
	closed           bool
}

func newFakeEffortSwitchSession(extID, effort string, hotSwitchSucceed bool) *fakeEffortSwitchSession {
	if effort == "" {
		effort = "medium"
	}
	return &fakeEffortSwitchSession{
		kind:             corev1.HarnessKind_HARNESS_KIND_ACP,
		extSessionID:     extID,
		events:           make(chan contracts.CanonicalEvent, 32),
		hotSwitchSucceed: hotSwitchSucceed,
		opts: []*corev1.SessionConfigOption{
			{
				Id:           "thought_level",
				Name:         "思考深度",
				Category:     "thought_level",
				Kind:         "select",
				CurrentValue: effort,
				Choices: []*corev1.SessionConfigChoice{
					{Value: "low", Label: "Low"},
					{Value: "medium", Label: "Medium"},
					{Value: "high", Label: "High"},
					{Value: "xhigh", Label: "Extra"},
				},
			},
			{
				Id:           "mode",
				Name:         "权限模式",
				Category:     "mode",
				Kind:         "select",
				CurrentValue: "default",
				Choices: []*corev1.SessionConfigChoice{
					{Value: "default", Label: "默认"},
					{Value: "yolo", Label: "完全权限"},
				},
			},
		},
	}
}

func (f *fakeEffortSwitchSession) Kind() corev1.HarnessKind { return f.kind }
func (f *fakeEffortSwitchSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: true}
}
func (f *fakeEffortSwitchSession) ExternalSessionID() string               { return f.extSessionID }
func (f *fakeEffortSwitchSession) Events() <-chan contracts.CanonicalEvent { return f.events }
func (f *fakeEffortSwitchSession) ConfigOptions() []*corev1.SessionConfigOption {
	f.mu.Lock()
	defer f.mu.Unlock()
	return contracts.CloneSessionConfigOptions(f.opts)
}
func (f *fakeEffortSwitchSession) SetConfigOption(_ context.Context, optionID, value string, _ bool, isBool bool) ([]*corev1.SessionConfigOption, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !isBool && contracts.IsEffortOption(nil, optionID) {
		f.setCalls = append(f.setCalls, value)
		canonical, ok := contracts.EffortChoiceMatches(f.opts[0].GetChoices(), value)
		if !ok {
			return nil, contracts.ErrInvalidArgument
		}
		if !f.hotSwitchSucceed {
			return nil, contracts.ErrEffortSwitchRequiresRestart
		}
		f.opts[0].CurrentValue = canonical
		return contracts.CloneSessionConfigOptions(f.opts), nil
	}
	return contracts.CloneSessionConfigOptions(f.opts), nil
}
func (f *fakeEffortSwitchSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	f.mu.Lock()
	f.startedTurns = append(f.startedTurns, input)
	f.mu.Unlock()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: f.extSessionID}, nil
}
func (f *fakeEffortSwitchSession) Steer(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (f *fakeEffortSwitchSession) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (f *fakeEffortSwitchSession) Interrupt(_ context.Context, _, _ string) error {
	return nil
}
func (f *fakeEffortSwitchSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (f *fakeEffortSwitchSession) Close(_ context.Context) error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	f.mu.Unlock()
	close(f.events)
	return nil
}

func TestSessionActorEffortSwitchHotSwitchFirst(t *testing.T) {
	store := newMemStore()
	var (
		mu       sync.Mutex
		sessions []*fakeEffortSwitchSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "effort-hot-ext-1"
			}
			effort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
			sess := newFakeEffortSwitchSession(extID, effort, true)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-effort-hot",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()

	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "Effort Hot Switch First",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	st := newFakeSessionStream(ctx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sessionID}, st) }()
	select {
	case <-st.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	// 启动运行中回合后切换思考深度：支持热切时不得打断或重启会话，且零 system_notice。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-effort-hot-turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "开始分析架构"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-effort-hot-xhigh",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "thought_level",
				Value:    "xhigh",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption(thought_level=xhigh): %v", err)
	}
	if ack.GetMessage() != "config option updated" {
		t.Fatalf("expected direct hot-switch message, got %q", ack.GetMessage())
	}

	deadline := time.After(2 * time.Second)
	sawUpdated := false
	for !sawUpdated {
		select {
		case frame := <-st.recvCh:
			if frame.GetSystemNotice() != nil {
				t.Fatalf("expected zero system_notice during effort hot switch, got %+v", frame.GetSystemNotice())
			}
			if upd := frame.GetConfigOptionsUpdated(); upd != nil {
				if contracts.ExtractEffortFromConfigOptions(upd.GetConfigOptions()) == "xhigh" {
					sawUpdated = true
				}
			}
		case <-deadline:
			t.Fatal("timeout waiting ConfigOptionsUpdated(xhigh)")
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sessions) != 1 {
		t.Fatalf("expected zero harness restarts on hot-switch, got %d sessions", len(sessions))
	}
	if len(sessions[0].setCalls) != 1 || sessions[0].setCalls[0] != "xhigh" {
		t.Fatalf("expected SetConfigOption called with xhigh, got %+v", sessions[0].setCalls)
	}
}

func TestSessionActorEffortSwitchFallbackAtToolBoundaryAndResume(t *testing.T) {
	store := newMemStore()
	var (
		mu         sync.Mutex
		openedOpts []contracts.OpenSessionOptions
		sessions   []*fakeEffortSwitchSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			openedOpts = append(openedOpts, opts)
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "effort-boundary-ext-1"
			}
			effort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
			sess := newFakeEffortSwitchSession(extID, effort, false)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-effort-boundary",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()

	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "Effort Boundary Fallback Test",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	st := newFakeSessionStream(ctx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sessionID}, st) }()
	select {
	case <-st.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-effort-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "先读取代码再深度重构"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	mu.Lock()
	firstSess := sessions[0]
	mu.Unlock()

	firstSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		ToolCallID: "tc-read-1",
		ToolName:   "read_file",
		InputJSON:  `{"path":"main.go"}`,
	}

	var lastSeq uint64
	waitForFrame := func(match func(*corev1.SessionServerFrame) bool, desc string) *corev1.SessionServerFrame {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case frame := <-st.recvCh:
				if frame == nil {
					t.Fatalf("stream closed while waiting for %s", desc)
				}
				if frame.GetSeq() > 0 {
					if frame.GetSeq() <= lastSeq {
						t.Fatalf("non-monotonic seq: got %d after %d", frame.GetSeq(), lastSeq)
					}
					lastSeq = frame.GetSeq()
				}
				if frame.GetSystemNotice() != nil {
					t.Fatalf("expected silent effort switch with zero system_notice, got %+v", frame.GetSystemNotice())
				}
				if ts := frame.GetTurnSettled(); ts != nil && ts.GetStatus() == corev1.TurnStatus_TURN_STATUS_FAILED {
					t.Fatalf("unexpected FAILED turn_settled during effort cutover: %+v", ts)
				}
				if match(frame) {
					return frame
				}
			case <-deadline:
				t.Fatalf("timeout waiting for %s", desc)
			}
		}
	}

	waitForFrame(func(f *corev1.SessionServerFrame) bool {
		return f.GetToolCallStarted() != nil && f.GetToolCallStarted().GetToolCallId() == "tc-read-1"
	}, "tool_call_started")

	// 工具执行途中切 Effort：底层返回 ErrEffortSwitchRequiresRestart -> 静默挂起至工具边界！
	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-effort-xhigh",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "thought_level",
				Value:    "xhigh",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption(thought_level=xhigh): %v", err)
	}
	if ack.GetMessage() != "effort switch scheduled at tool boundary" {
		t.Fatalf("expected scheduled at tool boundary, got %q", ack.GetMessage())
	}

	waitForFrame(func(f *corev1.SessionServerFrame) bool {
		rs := f.GetRuntimeStateChanged().GetRuntimeState()
		return rs != nil && rs.GetModeSwitchPending()
	}, "runtimeState modeSwitchPending=true")

	mu.Lock()
	openedBeforeComplete := len(sessions)
	mu.Unlock()
	if openedBeforeComplete != 1 {
		t.Fatalf("expected harness NOT to restart while tool call is in-flight, got %d sessions", openedBeforeComplete)
	}

	// 工具完成落盘 -> 到达安全边界：前半轮 COMPLETED -> 带新 Effort 同会话重启 -> 自动续跑（全程零 system_notice）！
	firstSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		ToolCallID: "tc-read-1",
		ToolName:   "read_file",
		Output:     "package main",
	}

	waitForFrame(func(f *corev1.SessionServerFrame) bool {
		utc := f.GetUserTurnCommitted()
		return utc != nil && utc.GetPrompt() == contracts.DefaultModeSwitchResumePrompt
	}, "effort auto continuation user_turn_committed")

	mu.Lock()
	if len(sessions) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 harness sessions after effort cutover, got %d", len(sessions))
	}
	secondOpen := openedOpts[1]
	secondSess := sessions[1]
	mu.Unlock()

	if secondOpen.ExternalSessionID != "effort-boundary-ext-1" {
		t.Fatalf("expected reused ExternalSessionID, got %q", secondOpen.ExternalSessionID)
	}
	if secondOpen.HarnessOptions["effort"] != "xhigh" || secondOpen.HarnessOptions["thought_level"] != "xhigh" {
		t.Fatalf("expected reopened harness options to carry effort/thought_level=xhigh, got %+v", secondOpen.HarnessOptions)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		secondSess.mu.Lock()
		n := len(secondSess.startedTurns)
		secondSess.mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	secondSess.mu.Lock()
	defer secondSess.mu.Unlock()
	if len(secondSess.startedTurns) != 1 || secondSess.startedTurns[0].Prompt != contracts.DefaultModeSwitchResumePrompt {
		t.Fatalf("expected reopened harness to receive resume prompt, got %+v", secondSess.startedTurns)
	}
}

func TestSessionActorEffortSwitchWhenDormantDoesNotWakeAndRestoresOnWake(t *testing.T) {
	store := newMemStore()
	var (
		mu         sync.Mutex
		openedOpts []contracts.OpenSessionOptions
		sessions   []*fakeEffortSwitchSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			openedOpts = append(openedOpts, opts)
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "effort-dormant-ext-1"
			}
			effort, _ := contracts.ExtractEffortFromHarnessOptions(opts.HarnessOptions)
			sess := newFakeEffortSwitchSession(extID, effort, true)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-effort-dormant",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx := withClient(context.Background(), "desktop", "desk-1")
	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "Dormant Effort Switch Test",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	// 强制休眠会话。
	pool.mu.RLock()
	actor := pool.actors[sessionID]
	pool.mu.RUnlock()
	if !actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("expected actor to hibernate")
	}

	// 休眠态切 Effort：不得唤醒底层进程，应直接落盘。
	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-dormant-effort-high",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "thought_level",
				Value:    "high",
			},
		},
	})
	if err != nil {
		t.Fatalf("dormant SetConfigOption(thought_level=high): %v", err)
	}
	if ack.GetMessage() != "effort updated while dormant" {
		t.Fatalf("expected dormant update message, got %q", ack.GetMessage())
	}

	mu.Lock()
	openedAfterDormantSwitch := len(sessions)
	mu.Unlock()
	if openedAfterDormantSwitch != 1 {
		t.Fatalf("dormant effort switch must NOT wake harness, got %d opens", openedAfterDormantSwitch)
	}

	// 非法档位在休眠态同样被拒绝。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-dormant-effort-invalid",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "thought_level",
				Value:    "turbo_max",
			},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for invalid effort choice, got %v", err)
	}

	// 后续唤醒发送消息时，新打开的底层会话必须还原休眠期间保存的 effort=high。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-wake-after-effort",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "唤醒后继续"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn after dormant effort switch: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(openedOpts)
		mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(openedOpts) < 2 {
		t.Fatalf("expected harness to wake on SubmitTurn, got %d opens", len(openedOpts))
	}
	if openedOpts[1].HarnessOptions["effort"] != "high" || openedOpts[1].HarnessOptions["thought_level"] != "high" {
		t.Fatalf("expected woken harness to restore effort/thought_level=high, got %+v", openedOpts[1].HarnessOptions)
	}
}
