//go:build unix

package daemon

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSlowConsumerBackpressureCircuitBreaker(t *testing.T) {
	store := newMemStore()
	var hSess *mockHarnessSession
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			hSess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
			return hSess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-slow-1",
		HeartbeatInterval: 30 * time.Second,
		SubscriberBufSize: SessionSubscriberQueueSize, // 256 帧有界缓冲
	})
	defer func() { _ = pool.Close(context.Background()) }()

	resp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := resp.GetSession().GetSessionId()

	// 3 个订阅者：s1 与 s2 正常消费，s3 故意阻塞模拟慢消费者。
	ctx1, c1 := context.WithCancel(withClient(context.Background(), "cli", "healthy-1"))
	defer c1()
	ctx2, c2 := context.WithCancel(withClient(context.Background(), "desktop", "healthy-2"))
	defer c2()
	ctx3, c3 := context.WithCancel(withClient(context.Background(), "web", "slow-3"))
	defer c3()

	s1 := newFakeSessionStream(ctx1, false)
	s2 := newFakeSessionStream(ctx2, false)
	s3 := newFakeSessionStream(ctx3, true) // 收到首个非附着帧时阻塞

	errCh3 := make(chan error, 1)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s1) }()
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s2) }()
	go func() { errCh3 <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, s3) }()

	for _, st := range []*fakeSessionStream{s1, s2, s3} {
		select {
		case f := <-st.recvCh:
			if f.GetWatchAttached() == nil {
				t.Fatalf("expected WatchAttached")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting WatchAttached")
		}
	}

	// 突发灌入超过 SessionSubscriberQueueSize 的帧数触发 s3 背压断路；
	// 分批微微让渡调度，避免高负载 CI 下健康订阅者的写协程在首轮未获调度就被一次性灌满队列。
	const totalFrames = SessionSubscriberQueueSize + 64
	for i := 0; i < totalFrames; i++ {
		hSess.events <- contracts.CanonicalEvent{
			Kind:      contracts.CanonicalEventTextDelta,
			TurnID:    "t1",
			ItemID:    "item-1",
			TextDelta: fmt.Sprintf("chunk-%d", i),
		}
		if (i+1)%64 == 0 {
			time.Sleep(2 * time.Millisecond)
		}
	}

	// 两个健康订阅者均应无阻塞地接收全部 320 帧且序列号严格单调递增。
	for idx, st := range []*fakeSessionStream{s1, s2} {
		var prevSeq uint64
		for i := 0; i < totalFrames; i++ {
			select {
			case f := <-st.recvCh:
				if f.GetTextDelta() == nil {
					t.Fatalf("healthy-%d frame %d expected TextDelta, got %T", idx+1, i, f.Event)
				}
				if f.GetSeq() <= prevSeq {
					t.Fatalf("healthy-%d non-monotonic seq: prev=%d cur=%d", idx+1, prevSeq, f.GetSeq())
				}
				prevSeq = f.GetSeq()
			case <-time.After(4 * time.Second):
				t.Fatalf("healthy-%d stalled at frame %d/%d", idx+1, i, totalFrames)
			}
		}
	}

	// 解除慢消费者 s3 阻塞，使其写协程接收 StreamGapEvent 并以 ResourceExhausted 退出。
	close(s3.blockCh)

	select {
	case err3 := <-errCh3:
		if status.Code(err3) != codes.ResourceExhausted {
			t.Fatalf("expected slow consumer exit with codes.ResourceExhausted, got %v", err3)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting slow consumer circuit-breaker exit")
	}

	s3.mu.Lock()
	sawGap := false
	for _, f := range s3.frames {
		if f.GetStreamGap() != nil {
			sawGap = true
			if f.GetStreamGap().GetLatestSeq() == 0 {
				t.Fatalf("expected StreamGapEvent with non-zero LatestSeq, got %+v", f.GetStreamGap())
			}
		}
	}
	s3.mu.Unlock()
	if !sawGap {
		t.Fatal("expected slow consumer to receive StreamGapEvent before disconnect")
	}
}

func TestHonestDegradationReturnsUnimplemented(t *testing.T) {
	store := newMemStore()
	provider := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			// 构造不支持 Steer、FollowUp 与 CheckpointUndo 的外部 Harness 替身。
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
				SupportsSteer:          false,
				SupportsFollowUp:       false,
				SupportsCheckpointUndo: false,
			})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Harnesses:   provider,
		DaemonEpoch: "epoch-degrade-1",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	resp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := resp.GetSession().GetSessionId()

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "steer-1",
		Command: &corev1.SendSessionCommandRequest_Steer{
			Steer: &corev1.SteerCommand{Text: "change plan"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for Steer, got %v", err)
	}

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "followup-1",
		Command: &corev1.SendSessionCommandRequest_FollowUp{
			FollowUp: &corev1.FollowUpCommand{Text: "next task"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for FollowUp, got %v", err)
	}

	_, err = pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "undo-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/undo"},
		},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for /undo, got %v", err)
	}

	// /status 命令仍应正常工作并广播 SlashCommandOutputEvent。
	ack, err := pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "status-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/status"},
		},
	})
	if err != nil || ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("expected /status accepted, got ack=%+v err=%v", ack, err)
	}
}

type mockConfigOptionsSession struct {
	*mockHarnessSession
	opts []*corev1.SessionConfigOption
}

func (m *mockConfigOptionsSession) ConfigOptions() []*corev1.SessionConfigOption {
	return contracts.CloneSessionConfigOptions(m.opts)
}

func (m *mockConfigOptionsSession) SetConfigOption(_ context.Context, optionID, value string, boolVal, isBool bool) ([]*corev1.SessionConfigOption, error) {
	for _, opt := range m.opts {
		if opt.GetId() != optionID {
			continue
		}
		if isBool || opt.GetKind() == "boolean" {
			opt.CurrentBool = boolVal
		} else {
			opt.CurrentValue = value
		}
		return contracts.CloneSessionConfigOptions(m.opts), nil
	}
	return nil, contracts.ErrNotFound
}

type mockConfigHarnessProvider struct {
	factory func(opts contracts.OpenSessionOptions) contracts.HarnessSession
}

func (p *mockConfigHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{Kind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, Available: true}}, nil
}

func (p *mockConfigHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return p.factory(opts), nil
}

func TestSessionActorSetConfigOptionAndThoughtTokens(t *testing.T) {
	store := newMemStore()
	var sess *mockConfigOptionsSession
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			sess = &mockConfigOptionsSession{
				mockHarnessSession: newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true}),
				opts: []*corev1.SessionConfigOption{
					{
						Id:           "model",
						Name:         "Model",
						Category:     "model",
						Kind:         "select",
						CurrentValue: "gemini-4-neon",
						Choices: []*corev1.SessionConfigChoice{
							{Value: "gemini-4-neon", Label: "Gemini 4 Neon"},
							{Value: "gemini-4-hydrogen", Label: "Gemini 4 Hydrogen"},
						},
					},
					{
						Id:           "thought_level",
						Name:         "Thinking Level",
						Category:     "thought_level",
						Kind:         "select",
						CurrentValue: "high",
						Choices: []*corev1.SessionConfigChoice{
							{Value: "low", Label: "Low"},
							{Value: "high", Label: "High"},
						},
					},
				},
			}
			return sess
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-cfg-1",
		HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	createResp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if len(createResp.GetSession().GetConfigOptions()) != 2 {
		t.Fatalf("expected 2 initial ConfigOptions in CreateSessionResponse, got %+v", createResp.GetSession().GetConfigOptions())
	}
	sid := createResp.GetSession().GetSessionId()

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-1"))
	defer cancel()
	st := newFakeSessionStream(ctx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, st) }()

	// 1. WatchAttached 必须携带初始 ConfigOptions。
	var attachedFrame *corev1.SessionServerFrame
	select {
	case attachedFrame = <-st.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}
	if len(attachedFrame.GetWatchAttached().GetConfigOptions()) != 2 {
		t.Fatalf("expected 2 ConfigOptions in WatchAttached, got %+v", attachedFrame.GetWatchAttached().GetConfigOptions())
	}

	// 2. 通过 SendSessionCommand 热更新 thought_level 与 model，应同步持久化并广播 ConfigOptionsUpdatedEvent。
	ack, err := pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cfg-cmd-1",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "thought_level",
				Value:    "low",
			},
		},
	})
	if err != nil || ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("SetConfigOption failed: ack=%+v err=%v", ack, err)
	}

	select {
	case f := <-st.recvCh:
		upd := f.GetConfigOptionsUpdated()
		if upd == nil || len(upd.GetConfigOptions()) != 2 || upd.GetConfigOptions()[1].GetCurrentValue() != "low" {
			t.Fatalf("expected ConfigOptionsUpdatedEvent with thought_level=low, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting ConfigOptionsUpdatedEvent")
	}

	// 3. 验证 UsageUpdated 中的 ThoughtTokens 透传与累计。
	sess.events <- contracts.CanonicalEvent{
		Kind:   contracts.CanonicalEventUsageUpdated,
		TurnID: "turn-t1",
		Usage: &contracts.UsageTotals{
			InputTokens:   100,
			OutputTokens:  20,
			ThoughtTokens: 64,
		},
	}
	select {
	case f := <-st.recvCh:
		u := f.GetUsageUpdated()
		if u == nil || u.GetTurnUsage().GetThoughtTokens() != 64 || u.GetSessionTotal().GetThoughtTokens() != 64 {
			t.Fatalf("expected ThoughtTokens=64 in UsageUpdatedEvent, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting UsageUpdatedEvent")
	}

	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if len(snap.GetSession().GetConfigOptions()) != 2 || snap.GetSession().GetConfigOptions()[1].GetCurrentValue() != "low" {
		t.Fatalf("expected persisted ConfigOptions in GetSessionSnapshot, got %+v", snap.GetSession().GetConfigOptions())
	}
}

func TestSessionActor_ContextWindowDecoupledAndNoDoubleUsageCount(t *testing.T) {
	store := newMemStore()
	var sess *mockHarnessSession
	provider := &mockConfigHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) contracts.HarnessSession {
			sess = newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
			return sess
		},
	}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             store,
		Harnesses:         provider,
		DaemonEpoch:       "epoch-ctx",
		HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	createResp, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:         "ctx-window-test",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := createResp.GetSession().GetSessionId()

	ctx, cancel := context.WithCancel(withClient(context.Background(), "desktop", "desk-ctx"))
	defer cancel()
	st := newFakeSessionStream(ctx, false)
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, st)
	}()
	// 消费 WatchAttached
	select {
	case <-st.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	// 1. 纯上下文窗口水位更新（如 ACP UsageUpdate / Compact 后复位）：绝不污染累计用量。
	sess.events <- contracts.CanonicalEvent{
		Kind:   contracts.CanonicalEventUsageUpdated,
		TurnID: "turn-c1",
		ContextWindow: &contracts.ContextWindowSnapshot{
			UsedTokens: 120_000,
			MaxTokens:  1_048_576,
		},
	}
	select {
	case f := <-st.recvCh:
		u := f.GetUsageUpdated()
		if u == nil || u.GetContextWindow().GetUsedTokens() != 120_000 || u.GetContextWindow().GetMaxTokens() != 1_048_576 {
			t.Fatalf("expected context_window 120k/1M, got %+v", f)
		}
		if u.GetSessionTotal().GetInputTokens() != 0 {
			t.Fatalf("context window update must not pollute cumulative session_total, got %+v", u.GetSessionTotal())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting context_window frame")
	}

	// 2. 自动 Compact 发生后水位回落：必须携带 compacted=true 且累计用量仍不受污染。
	sess.events <- contracts.CanonicalEvent{
		Kind:   contracts.CanonicalEventUsageUpdated,
		TurnID: "turn-c1",
		ContextWindow: &contracts.ContextWindowSnapshot{
			UsedTokens: 32_000,
			MaxTokens:  1_048_576,
			Compacted:  true,
		},
	}
	select {
	case f := <-st.recvCh:
		u := f.GetUsageUpdated()
		if u == nil || !u.GetContextWindow().GetCompacted() || u.GetContextWindow().GetUsedTokens() != 32_000 {
			t.Fatalf("expected compacted context_window=32000, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting compacted context_window frame")
	}

	// 3. 轮末同时发 UsageUpdated + TurnSettled（含同一 Usage）：数据库累计用量只记一次，绝不二次累加。
	turnUsage := &contracts.UsageTotals{
		InputTokens:     5000,
		OutputTokens:    1200,
		CacheReadTokens: 80_000,
		ThoughtTokens:   600,
		CostUSD:         0.15,
	}
	sess.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventUsageUpdated,
		TurnID:        "turn-c1",
		Usage:         turnUsage,
		ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 38_000, MaxTokens: 1_048_576},
	}
	select {
	case <-st.recvCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting billing usage frame")
	}

	sess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     "turn-c1",
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		Usage:      turnUsage,
	}
	select {
	case f := <-st.recvCh:
		if f.GetTurnSettled().GetContextWindow().GetUsedTokens() != 38_000 {
			t.Fatalf("expected TurnSettled to preserve context_window=38000, got %+v", f.GetTurnSettled())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting turn_settled frame")
	}

	rec, err := store.GetSession(context.Background(), sid)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if rec.Usage.InputTokens != 5000 || rec.Usage.CacheReadTokens != 80_000 {
		t.Fatalf("expected single-counted usage in store (5000/80000), got %+v", rec.Usage)
	}
}
