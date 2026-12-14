package daemon

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func openBug0108Store(t *testing.T) *storage.SQLiteStore {
	t.Helper()
	st, err := storage.Open(filepath.Join(t.TempDir(), "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

type bug0108HungHarness struct {
	events       chan contracts.CanonicalEvent
	steerEntered chan struct{}
	steerCtxDone chan struct{}
	closed       atomic.Bool
}

func newBug0108HungHarness() *bug0108HungHarness {
	return &bug0108HungHarness{
		events:       make(chan contracts.CanonicalEvent, 16),
		steerEntered: make(chan struct{}, 1),
		steerCtxDone: make(chan struct{}, 1),
	}
}

func (h *bug0108HungHarness) Kind() corev1.HarnessKind { return corev1.HarnessKind_HARNESS_KIND_CODEX }
func (h *bug0108HungHarness) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		DaemonFollowUp:       true,
		SupportsSteer:        true,
		SupportsFollowUp:     true,
		SupportsQueueControl: true,
	}
}
func (h *bug0108HungHarness) ExternalSessionID() string               { return "ext-0108" }
func (h *bug0108HungHarness) Events() <-chan contracts.CanonicalEvent { return h.events }
func (h *bug0108HungHarness) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: "ext-0108"}, nil
}
func (h *bug0108HungHarness) Steer(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (h *bug0108HungHarness) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (h *bug0108HungHarness) SteerTurn(ctx context.Context, _, _ string) error {
	select {
	case h.steerEntered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case h.steerCtxDone <- struct{}{}:
	default:
	}
	return ctx.Err()
}
func (h *bug0108HungHarness) Interrupt(ctx context.Context, _, _ string) error {
	// 模拟外部 CLI 永不回包，必须受服务端 2s 硬超时兜底释放
	<-ctx.Done()
	return ctx.Err()
}
func (h *bug0108HungHarness) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (h *bug0108HungHarness) Close(_ context.Context) error {
	h.closed.Store(true)
	return nil
}

func TestBug0108_HungInterruptAndSteerConvergeAndUnlockSession(t *testing.T) {
	ctx := context.Background()
	h := newBug0108HungHarness()
	store := openBug0108Store(t)
	sid := "sess-0108-hung"
	wsDir := t.TempDir()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sid,
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:     sid,
			WorkspaceRoot: wsDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		},
		Harness: h,
		Store:   store,
	})
	defer func() { _ = actor.Close(ctx) }()

	// 1. 启动一个运行中的轮次，并发起原生 Steer（会卡死在 SteerTurn 等待回包）。
	startAck, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-start-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run task"},
		},
	}, ClientIdentity{ID: "c1", Kind: "desktop"})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-steer-hung",
		Command: &corev1.SendSessionCommandRequest_Steer{
			Steer: &corev1.SteerCommand{
				Text:           "adjust direction",
				ExpectedTurnId: startAck.GetTurnId(),
			},
		},
	}, ClientIdentity{ID: "c1", Kind: "desktop"}); err != nil {
		t.Fatalf("Steer: %v", err)
	}

	select {
	case <-h.steerEntered:
	case <-time.After(2 * time.Second):
		t.Fatalf("SteerTurn did not start")
	}

	// 2. 用户执行 Interrupt：尽管底层 Interrupt 也永不回包，必须在 ~2s 硬超时内收敛返回成功，
	// 取消 SteerTurn 并收敛 d.steering，绝不永久锁死 ClearQueue！
	intStart := time.Now()
	intAck, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-int-1",
		Command: &corev1.SendSessionCommandRequest_Interrupt{
			Interrupt: &corev1.InterruptCommand{
				TurnId: startAck.GetTurnId(),
				Reason: "user_stop",
			},
		},
	}, ClientIdentity{ID: "c1", Kind: "desktop"})
	intElapsed := time.Since(intStart)
	if err != nil {
		t.Fatalf("Interrupt failed: %v", err)
	}
	if intAck.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("unexpected interrupt ack: %+v", intAck)
	}
	if intElapsed > 3500*time.Millisecond {
		t.Fatalf("Interrupt exceeded 2s hard budget: %v", intElapsed)
	}

	// 验证悬挂 SteerTurn 的 Context 已被取消
	select {
	case <-h.steerCtxDone:
	case <-time.After(1 * time.Second):
		t.Fatalf("SteerTurn context was not cancelled on Interrupt")
	}

	// 验证会话已立即解锁：ClearQueue 不再报 "steer still in flight"
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-clear-after-int",
		Command: &corev1.SendSessionCommandRequest_ClearQueue{
			ClearQueue: &corev1.ClearQueueCommand{},
		},
	}, ClientIdentity{ID: "c1", Kind: "desktop"}); err != nil {
		t.Fatalf("ClearQueue after Interrupt must succeed, got: %v", err)
	}
}

func TestBug0108_AsyncReopenDoesNotBlockActorLoopAndCancelsOnClose(t *testing.T) {
	ctx := context.Background()
	reopenStarted := make(chan struct{}, 1)
	reopenCancelled := make(chan struct{}, 1)
	h := newBug0108HungHarness()
	wsDir := t.TempDir()

	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:     "sess-0108-reopen",
			WorkspaceRoot: wsDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		},
		Harness: h,
		OnReopenHarness: func(reopenCtx context.Context, _ contracts.SessionRecord, _ map[string]string) (contracts.HarnessSession, string, error) {
			select {
			case reopenStarted <- struct{}{}:
			default:
			}
			<-reopenCtx.Done()
			select {
			case reopenCancelled <- struct{}{}:
			default:
			}
			return nil, "", reopenCtx.Err()
		},
	})

	// 1. 启动一个运行中轮次，然后触发需要重建的权限模式切换（场景 D -> executeMidTurnModeCutover -> startAsyncReopen）
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-0108-reopen",
		ClientCmdId: "cmd-reopen-turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "work"},
		},
	}, ClientIdentity{ID: "c1", Kind: "desktop"}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	modeStart := time.Now()
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-0108-reopen",
		ClientCmdId: "cmd-reopen-mode",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "yolo",
			},
		},
	}, ClientIdentity{ID: "c1", Kind: "desktop"}); err != nil {
		t.Fatalf("SetConfigOption(mode): %v", err)
	}
	if time.Since(modeStart) > 200*time.Millisecond {
		t.Fatalf("mid-turn mode switch blocked actor loop for %v", time.Since(modeStart))
	}

	select {
	case <-reopenStarted:
	case <-time.After(4 * time.Second):
		t.Fatalf("async reopen did not start")
	}

	// 即使 onReopenHarness 卡死，Actor 主循环控制面仍毫秒级响应
	queryStart := time.Now()
	_, err := actor.GetCommandResult(ctx, "cmd-reopen-mode")
	if err != nil {
		t.Fatalf("GetCommandResult while reopening failed: %v", err)
	}
	if time.Since(queryStart) > 200*time.Millisecond {
		t.Fatalf("Actor loop was blocked during async reopen")
	}

	// 关闭 Actor 必须立即取消正在进行的 onReopenHarness
	if err := actor.Close(ctx); err != nil {
		t.Fatalf("actor.Close: %v", err)
	}
	select {
	case <-reopenCancelled:
	case <-time.After(2 * time.Second):
		t.Fatalf("onReopenHarness context was not cancelled on actor.Close")
	}
}

func TestBug0108_DormantWakeupMatrixAndDormantModePersist(t *testing.T) {
	// 1. commandRequiresHarnessWakeup 路由矩阵校验
	if commandRequiresHarnessWakeup(&corev1.SendSessionCommandRequest{
		Command: &corev1.SendSessionCommandRequest_ClearQueue{ClearQueue: &corev1.ClearQueueCommand{}},
	}) {
		t.Fatalf("ClearQueue must NOT wake a dormant harness")
	}
	if commandRequiresHarnessWakeup(&corev1.SendSessionCommandRequest{
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "mode", Value: "yolo"},
		},
	}) {
		t.Fatalf("dormant permission mode SetConfigOption must NOT wake a dormant harness")
	}
	if !commandRequiresHarnessWakeup(&corev1.SendSessionCommandRequest{
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{ResumeQueue: true},
		},
	}) {
		t.Fatalf("ManageDelivery(resume_queue=true) MUST wake a dormant harness")
	}

	// 2. 休眠态（harness == nil）修改权限模式直接落盘，零冷启动。
	ctx := context.Background()
	store := openBug0108Store(t)
	sid := "sess-0108-dormant-mode"
	wsDir := t.TempDir()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sid,
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	wakeCalled := atomic.Bool{}
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:     sid,
			WorkspaceRoot: wsDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		},
		Store: store,
		OnEnsureHarness: func(context.Context, contracts.SessionRecord) (contracts.HarnessSession, string, error) {
			wakeCalled.Store(true)
			return nil, "", contracts.ErrUnsupported
		},
	})
	defer func() { _ = actor.Close(ctx) }()

	ack, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-dormant-mode",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "yolo",
			},
		},
	}, ClientIdentity{ID: "c1", Kind: "desktop"})
	if err != nil {
		t.Fatalf("dormant SetConfigOption(mode) failed: %v", err)
	}
	if ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("unexpected ack: %+v", ack)
	}
	if wakeCalled.Load() {
		t.Fatalf("dormant permission mode change must not trigger OnEnsureHarness")
	}
}
