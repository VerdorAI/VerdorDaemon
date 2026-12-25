package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type fakeModelSwitchSession struct {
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

func newFakeModelSwitchSession(extID, model string, hotSwitchSucceed bool) *fakeModelSwitchSession {
	if model == "" {
		model = "gemini-neon"
	}
	return &fakeModelSwitchSession{
		kind:             corev1.HarnessKind_HARNESS_KIND_ACP,
		extSessionID:     extID,
		events:           make(chan contracts.CanonicalEvent, 32),
		hotSwitchSucceed: hotSwitchSucceed,
		opts: []*corev1.SessionConfigOption{
			{
				Id:           "model",
				Name:         "模型",
				Category:     "model",
				Kind:         "select",
				CurrentValue: model,
				Choices: []*corev1.SessionConfigChoice{
					{Value: "gemini-neon", Label: "Gemini Neon"},
					{Value: "gemini-carbon", Label: "Gemini Carbon"},
				},
			},
			{
				Id:           "thought_level",
				Name:         "思考深度",
				Category:     "thought_level",
				Kind:         "select",
				CurrentValue: "medium",
				Choices: []*corev1.SessionConfigChoice{
					{Value: "low", Label: "Low"},
					{Value: "medium", Label: "Medium"},
					{Value: "high", Label: "High"},
				},
			},
		},
	}
}

func (f *fakeModelSwitchSession) Kind() corev1.HarnessKind { return f.kind }
func (f *fakeModelSwitchSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: true}
}
func (f *fakeModelSwitchSession) ExternalSessionID() string               { return f.extSessionID }
func (f *fakeModelSwitchSession) Events() <-chan contracts.CanonicalEvent { return f.events }
func (f *fakeModelSwitchSession) ConfigOptions() []*corev1.SessionConfigOption {
	f.mu.Lock()
	defer f.mu.Unlock()
	return contracts.CloneSessionConfigOptions(f.opts)
}
func (f *fakeModelSwitchSession) SetConfigOption(_ context.Context, optionID, value string, _ bool, isBool bool) ([]*corev1.SessionConfigOption, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !isBool && contracts.IsModelOption(nil, optionID) {
		f.setCalls = append(f.setCalls, value)
		canonical, ok := contracts.ModelChoiceMatches(f.opts[0].GetChoices(), value)
		if !ok {
			return nil, contracts.ErrInvalidArgument
		}
		if !f.hotSwitchSucceed {
			return nil, contracts.ErrModelSwitchRequiresRestart
		}
		f.opts[0].CurrentValue = canonical
		return contracts.CloneSessionConfigOptions(f.opts), nil
	}
	return contracts.CloneSessionConfigOptions(f.opts), nil
}
func (f *fakeModelSwitchSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	f.mu.Lock()
	f.startedTurns = append(f.startedTurns, input)
	f.mu.Unlock()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: f.extSessionID}, nil
}
func (f *fakeModelSwitchSession) Steer(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (f *fakeModelSwitchSession) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (f *fakeModelSwitchSession) Interrupt(_ context.Context, _, _ string) error {
	return nil
}
func (f *fakeModelSwitchSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (f *fakeModelSwitchSession) Close(_ context.Context) error {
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

func TestSessionActorModelSwitchFallbackAtToolBoundaryAndResume(t *testing.T) {
	store := newMemStore()
	var (
		mu         sync.Mutex
		openedOpts []contracts.OpenSessionOptions
		sessions   []*fakeModelSwitchSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			openedOpts = append(openedOpts, opts)
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "model-boundary-ext-1"
			}
			mdl := opts.ModelID
			if opts.HarnessOptions != nil && opts.HarnessOptions["model"] != "" {
				mdl = opts.HarnessOptions["model"]
			}
			sess := newFakeModelSwitchSession(extID, mdl, false)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-model-boundary",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()

	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:  t.TempDir(),
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:          "Model Boundary Fallback Test",
		HarnessOptions: map[string]string{"model": "gemini-neon"},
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
		ClientCmdId: "cmd-model-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "先读文件再改写"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	mu.Lock()
	firstSess := sessions[0]
	mu.Unlock()

	firstSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		ToolCallID: "tc-model-read-1",
		ToolName:   "read_file",
		InputJSON:  `{"path":"app.go"}`,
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
					t.Fatalf("expected silent model switch with zero system_notice, got %+v", frame.GetSystemNotice())
				}
				if ts := frame.GetTurnSettled(); ts != nil && ts.GetStatus() == corev1.TurnStatus_TURN_STATUS_FAILED {
					t.Fatalf("unexpected FAILED turn_settled during model cutover: %+v", ts)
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
		return f.GetToolCallStarted() != nil && f.GetToolCallStarted().GetToolCallId() == "tc-model-read-1"
	}, "tool_call_started")

	// 工具执行途中切模型：底层返回 ErrModelSwitchRequiresRestart -> 静默挂起至工具边界！
	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-model-carbon",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "model",
				Value:    "gemini-carbon",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption(model=gemini-carbon): %v", err)
	}
	if ack.GetMessage() != "model switch scheduled at tool boundary" {
		t.Fatalf("expected scheduled at tool boundary, got %q", ack.GetMessage())
	}

	waitForFrame(func(f *corev1.SessionServerFrame) bool {
		rs := f.GetRuntimeStateChanged().GetRuntimeState()
		return rs != nil && rs.GetModeSwitchPending()
	}, "runtimeState modeSwitchPending=true")

	mu.Lock()
	if len(sessions) != 1 {
		mu.Unlock()
		t.Fatalf("expected harness NOT to restart while tool call is in-flight, got %d sessions", len(sessions))
	}
	mu.Unlock()

	firstSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		ToolCallID: "tc-model-read-1",
		ToolName:   "read_file",
		Output:     "package app",
	}

	waitForFrame(func(f *corev1.SessionServerFrame) bool {
		utc := f.GetUserTurnCommitted()
		return utc != nil && utc.GetPrompt() == contracts.DefaultModeSwitchResumePrompt
	}, "model auto continuation user_turn_committed")

	mu.Lock()
	if len(sessions) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 harness sessions after model cutover, got %d", len(sessions))
	}
	secondOpen := openedOpts[1]
	mu.Unlock()

	if secondOpen.ExternalSessionID != "model-boundary-ext-1" {
		t.Fatalf("expected reused ExternalSessionID, got %q", secondOpen.ExternalSessionID)
	}
	if secondOpen.ModelID != "gemini-carbon" || secondOpen.HarnessOptions["model"] != "gemini-carbon" {
		t.Fatalf("expected reopened harness to use gemini-carbon (not stale launch opts), got modelID=%q opts=%+v", secondOpen.ModelID, secondOpen.HarnessOptions)
	}
}

func TestSessionActorModelSwitchPreservedAcrossHibernationWakeup(t *testing.T) {
	store := newMemStore()
	var (
		mu         sync.Mutex
		openedOpts []contracts.OpenSessionOptions
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			openedOpts = append(openedOpts, opts)
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "model-hibernate-ext-1"
			}
			mdl := opts.ModelID
			if opts.HarnessOptions != nil && opts.HarnessOptions["model"] != "" {
				mdl = opts.HarnessOptions["model"]
			}
			return newFakeModelSwitchSession(extID, mdl, true)
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-model-hibernate",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx := withClient(context.Background(), "desktop", "desk-1")
	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:  t.TempDir(),
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:          "Model Wakeup Preservation Test",
		HarnessOptions: map[string]string{"model": "gemini-neon"},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	// 热切到 gemini-carbon 后休眠，再唤醒发消息：建会期的 launchOpts["model"]="gemini-neon" 绝不能覆盖新模型！
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-model-hot-carbon",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "model",
				Value:    "gemini-carbon",
			},
		},
	}); err != nil {
		t.Fatalf("SetConfigOption(model=gemini-carbon): %v", err)
	}

	pool.mu.RLock()
	actor := pool.actors[sessionID]
	pool.mu.RUnlock()
	if !actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("expected actor to hibernate")
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-wake-after-model",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "唤醒后继续"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn after hibernate: %v", err)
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
		t.Fatalf("expected harness to wake, got %d opens", len(openedOpts))
	}
	if openedOpts[1].HarnessOptions["model"] != "gemini-carbon" || openedOpts[1].ModelID != "gemini-carbon" {
		t.Fatalf("expected woken harness to preserve gemini-carbon, got modelID=%q opts=%+v", openedOpts[1].ModelID, openedOpts[1].HarnessOptions)
	}
}
