package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type fakeModeSwitchSession struct {
	mu              sync.Mutex
	kind            corev1.HarnessKind
	extSessionID    string
	events          chan contracts.CanonicalEvent
	opts            []*corev1.SessionConfigOption
	startedTurns    []contracts.TurnInput
	interrupted     []string
	closed          bool
	emitFailOnClose bool
}

func newFakeModeSwitchSession(extID string, mode string, emitFailOnClose bool) *fakeModeSwitchSession {
	return &fakeModeSwitchSession{
		kind:            corev1.HarnessKind_HARNESS_KIND_ACP,
		extSessionID:    extID,
		events:          make(chan contracts.CanonicalEvent, 32),
		emitFailOnClose: emitFailOnClose,
		opts: []*corev1.SessionConfigOption{
			{
				Id:           "mode",
				Name:         "权限模式",
				Category:     "mode",
				Kind:         "select",
				CurrentValue: mode,
				Choices: []*corev1.SessionConfigChoice{
					{Value: "default", Label: "默认"},
					{Value: "yolo", Label: "完全权限"},
				},
			},
		},
	}
}

func (f *fakeModeSwitchSession) Kind() corev1.HarnessKind { return f.kind }
func (f *fakeModeSwitchSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: true, SupportsToolApproval: true}
}
func (f *fakeModeSwitchSession) ExternalSessionID() string               { return f.extSessionID }
func (f *fakeModeSwitchSession) Events() <-chan contracts.CanonicalEvent { return f.events }
func (f *fakeModeSwitchSession) ConfigOptions() []*corev1.SessionConfigOption {
	f.mu.Lock()
	defer f.mu.Unlock()
	return contracts.CloneSessionConfigOptions(f.opts)
}
func (f *fakeModeSwitchSession) SetConfigOption(_ context.Context, optionID, _ string, _ bool, isBool bool) ([]*corev1.SessionConfigOption, error) {
	if !isBool && contracts.IsPermissionModeOption(nil, optionID) {
		return nil, contracts.ErrModeSwitchRequiresRestart
	}
	return f.ConfigOptions(), nil
}
func (f *fakeModeSwitchSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	f.mu.Lock()
	f.startedTurns = append(f.startedTurns, input)
	f.mu.Unlock()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: f.extSessionID}, nil
}
func (f *fakeModeSwitchSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (f *fakeModeSwitchSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (f *fakeModeSwitchSession) Interrupt(_ context.Context, turnID, _ string) error {
	f.mu.Lock()
	f.interrupted = append(f.interrupted, turnID)
	f.mu.Unlock()
	return nil
}
func (f *fakeModeSwitchSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (f *fakeModeSwitchSession) Close(_ context.Context) error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	f.closed = true
	shouldEmitFail := f.emitFailOnClose
	f.mu.Unlock()
	if shouldEmitFail {
		// 模拟旧进程关闭时异步抛出残留 FAILED 事件，应被 harnessGen 彻底隔离而不暴露给客户端。
		select {
		case f.events <- contracts.CanonicalEvent{
			Kind:         contracts.CanonicalEventTurnSettled,
			TurnStatus:   corev1.TurnStatus_TURN_STATUS_FAILED,
			ErrorMessage: "stale old session closed",
		}:
		default:
		}
	}
	close(f.events)
	return nil
}

func TestSessionActorYOLOModeSwitchAtToolBoundaryAndResume(t *testing.T) {
	store := newMemStore()
	var (
		mu         sync.Mutex
		openedOpts []contracts.OpenSessionOptions
		sessions   []*fakeModeSwitchSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			openedOpts = append(openedOpts, opts)
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "acp-ext-session-001"
			}
			mode := "default"
			if opts.HarnessOptions != nil && opts.HarnessOptions["mode"] != "" {
				mode = opts.HarnessOptions["mode"]
			}
			sess := newFakeModeSwitchSession(extID, mode, len(sessions) == 0)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-yolo-1",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()

	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "YOLO Mid-Turn Cutover Test",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	st := newFakeSessionStream(ctx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sessionID}, st) }()

	// 消费 WatchAttached 初始帧。
	select {
	case <-st.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	// 1. 发起 Turn 1，并模拟工具调用正在执行中。
	_, err = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "请依次修改 A 和 B 两个文件"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	mu.Lock()
	firstSess := sessions[0]
	mu.Unlock()

	firstSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		ToolCallID: "tc-edit-a",
		ToolName:   "edit_file",
		InputJSON:  `{"path":"a.go"}`,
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
				if ts := frame.GetTurnSettled(); ts != nil && ts.GetStatus() == corev1.TurnStatus_TURN_STATUS_FAILED {
					t.Fatalf("unexpected FAILED turn_settled during mode switch: %+v", ts)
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
		return f.GetToolCallStarted() != nil && f.GetToolCallStarted().GetToolCallId() == "tc-edit-a"
	}, "tool_call_started")

	// 2. 工具执行途中，用户切换为 YOLO 模式：必须挂起等待工具完成，绝不立即掐断！
	_, err = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-switch-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "yolo",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption(yolo): %v", err)
	}

	waitForFrame(func(f *corev1.SessionServerFrame) bool {
		return f.GetSystemNotice() != nil && f.GetSystemNotice().GetCode() == "permission_mode_pending"
	}, "permission_mode_pending notice")

	mu.Lock()
	openedBeforeComplete := len(sessions)
	mu.Unlock()
	if openedBeforeComplete != 1 {
		t.Fatalf("expected harness NOT to restart while tool call is still in-flight, got %d sessions", openedBeforeComplete)
	}

	// 3. 工具调用完成落盘 -> 触发黄金安全边界：前半轮正常 COMPLETED -> 同 ExternalSessionID 重启成 YOLO -> 自动发送续跑指令！
	firstSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		ToolCallID: "tc-edit-a",
		ToolName:   "edit_file",
		Output:     "ok",
	}

	resumeTurnFrame := waitForFrame(func(f *corev1.SessionServerFrame) bool {
		utc := f.GetUserTurnCommitted()
		return utc != nil && utc.GetPrompt() == contracts.DefaultModeSwitchResumePrompt
	}, "auto continuation user_turn_committed")

	if resumeTurnFrame.GetSessionId() != sessionID {
		t.Fatalf("expected same top-level sessionID %q, got %q", sessionID, resumeTurnFrame.GetSessionId())
	}

	mu.Lock()
	if len(sessions) != 2 {
		mu.Unlock()
		t.Fatalf("expected exactly 2 harness sessions after cutover, got %d", len(sessions))
	}
	secondOpen := openedOpts[1]
	secondSess := sessions[1]
	mu.Unlock()

	if secondOpen.ExternalSessionID != "acp-ext-session-001" {
		t.Fatalf("expected reopened harness to reuse ExternalSessionID %q, got %q", "acp-ext-session-001", secondOpen.ExternalSessionID)
	}
	if secondOpen.HarnessOptions["mode"] != "yolo" || secondOpen.HarnessOptions["dangerously_skip_permissions"] != "true" {
		t.Fatalf("expected reopened harness options to enable yolo, got %+v", secondOpen.HarnessOptions)
	}

	var started []contracts.TurnInput
	deadline := time.Now().Add(2 * time.Second)
	for {
		secondSess.mu.Lock()
		started = append(started[:0], secondSess.startedTurns...)
		secondSess.mu.Unlock()
		if len(started) > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(started) != 1 || started[0].Prompt != contracts.DefaultModeSwitchResumePrompt {
		t.Fatalf("expected reopened harness to receive continuation prompt, got %+v", started)
	}
}

func TestSessionActorYOLOModeSwitchWhenIdleDoesNotSendResumePrompt(t *testing.T) {
	store := newMemStore()
	var (
		mu         sync.Mutex
		openedOpts []contracts.OpenSessionOptions
		sessions   []*fakeModeSwitchSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			defer mu.Unlock()
			openedOpts = append(openedOpts, opts)
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "acp-ext-session-001"
			}
			mode := "default"
			if opts.HarnessOptions != nil && opts.HarnessOptions["mode"] != "" {
				mode = opts.HarnessOptions["mode"]
			}
			sess := newFakeModeSwitchSession(extID, mode, false)
			sessions = append(sessions, sess)
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-yolo-2",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx := withClient(context.Background(), "desktop", "desk-1")
	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "YOLO Idle Switch Test",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	st := newFakeSessionStream(watchCtx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sessionID}, st) }()
	select {
	case <-st.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	_, err = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-idle-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "yolo",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption(yolo) idle: %v", err)
	}

	// 验证空闲切换仅发射 1 条 config_options_updated，且绝不发射 permission_mode_switched 等 system_notice。
	var cfgCount int
	drainDeadline := time.After(150 * time.Millisecond)
drainLoop:
	for {
		select {
		case frame := <-st.recvCh:
			if frame == nil {
				break drainLoop
			}
			if frame.GetSystemNotice() != nil {
				t.Fatalf("expected NO system_notice when switching permission mode while idle, got %+v", frame.GetSystemNotice())
			}
			if frame.GetConfigOptionsUpdated() != nil {
				cfgCount++
			}
		case <-drainDeadline:
			break drainLoop
		}
	}
	if cfgCount != 1 {
		t.Fatalf("expected exactly 1 config_options_updated frame on idle mode switch, got %d", cfgCount)
	}

	// 额外验证重复相同配置更新推送会被 SessionActor 去重拦截。
	mu.Lock()
	activeSess := sessions[1]
	mu.Unlock()
	activeSess.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventConfigOptionsUpdated,
		ConfigOptions: activeSess.ConfigOptions(),
	}
	select {
	case dupFrame := <-st.recvCh:
		t.Fatalf("expected duplicate ConfigOptionsUpdated to be suppressed, got %+v", dupFrame)
	case <-time.After(100 * time.Millisecond):
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sessions) != 2 {
		t.Fatalf("expected immediate harness restart when idle, got %d sessions", len(sessions))
	}
	if openedOpts[1].ExternalSessionID != "acp-ext-session-001" {
		t.Fatalf("expected reused ExternalSessionID, got %q", openedOpts[1].ExternalSessionID)
	}
	if len(sessions[1].startedTurns) != 0 {
		t.Fatalf("expected no continuation prompt when switching while idle, got %+v", sessions[1].startedTurns)
	}
}

func TestSessionActorYOLOModeSwitchWhenIdleIsAsyncAndCoalescesSubmitTurn(t *testing.T) {
	store := newMemStore()
	reopenGate := make(chan struct{})
	reopenStarted := make(chan struct{}, 1)
	var (
		mu       sync.Mutex
		sessions []*fakeModeSwitchSession
	)
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			mu.Lock()
			idx := len(sessions)
			mu.Unlock()
			if idx == 1 {
				select {
				case reopenStarted <- struct{}{}:
				default:
				}
				<-reopenGate
			}
			extID := opts.ExternalSessionID
			if extID == "" {
				extID = "acp-ext-async-idle"
			}
			mode := "default"
			if opts.HarnessOptions != nil && opts.HarnessOptions["mode"] != "" {
				mode = opts.HarnessOptions["mode"]
			}
			sess := newFakeModeSwitchSession(extID, mode, false)
			mu.Lock()
			sessions = append(sessions, sess)
			mu.Unlock()
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-yolo-async-idle",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	ctx := withClient(context.Background(), "desktop", "desk-1")
	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "YOLO Async Idle Switch Test",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := createResp.GetSession().GetSessionId()

	// SetConfigOption(yolo) 必须立即返回 Accepted，绝不被阻塞在慢速 OpenSession 上。
	start := time.Now()
	resp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessionID,
		ClientCmdId: "cmd-async-idle-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "yolo",
			},
		},
	})
	if err != nil {
		t.Fatalf("SetConfigOption(yolo) idle async: %v", err)
	}
	if resp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("expected ACCEPTED, got %v", resp.GetStatus())
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("expected async idle mode switch to return promptly, took %v", elapsed)
	}

	select {
	case <-reopenStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for async reopen goroutine to start")
	}

	// 在后台重启尚未完成时发起 SubmitTurn：应毫秒级乐观落库返回 ACCEPTED，
	// 并在后台等待既有异步重启收敛后直接派发，绝不重复拉起第 3 个进程。
	submitErrCh := make(chan error, 1)
	go func() {
		_, sErr := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sessionID,
			ClientCmdId: "cmd-turn-during-reopen",
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{
				SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "after yolo reopen"},
			},
		})
		submitErrCh <- sErr
	}()

	select {
	case sErr := <-submitErrCh:
		if sErr != nil {
			t.Fatalf("SubmitTurn during async reopen failed: %v", sErr)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("expected SubmitTurn during async reopen to commit immediately without blocking")
	}

	close(reopenGate)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ready := len(sessions) == 2
		var started int
		if ready {
			sessions[1].mu.Lock()
			started = len(sessions[1].startedTurns)
			sessions[1].mu.Unlock()
		}
		mu.Unlock()
		if ready && started >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sessions) != 2 {
		t.Fatalf("expected exactly 2 harness sessions (no duplicate wake), got %d", len(sessions))
	}
	sessions[1].mu.Lock()
	defer sessions[1].mu.Unlock()
	if len(sessions[1].startedTurns) != 1 || sessions[1].startedTurns[0].Prompt != "after yolo reopen" {
		t.Fatalf("expected SubmitTurn to run on reopened YOLO session, got %+v", sessions[1].startedTurns)
	}
}
