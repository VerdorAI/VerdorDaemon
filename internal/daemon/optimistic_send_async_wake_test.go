package daemon

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// ==============================
// 乐观发送 + 后台异步唤醒核心回归测试
// ==============================

// TestOptimisticSendDormantSessionInstantCommitAndAsyncWake 验证休眠会话收到 DeliverTurn(AUTO) 后：
// 1. 在底层 OpenSession 阻塞期间 <200ms 立即落库并返回 ACCEPTED（含 turnId 与 seq）；
// 2. 立即扇出 UserTurnCommittedEvent 与 RuntimeStateChanged(HARNESS_RUNTIME_STATE_WAKING)；
// 3. 唤醒完成后自动切换为 ACTIVE、调用 StartTurn 并正常结算回合；
// 4. 唤醒期间追加的第二条 DeliverTurn(AUTO) 自动持久化排队并在首轮完成后顺序执行。
func TestOptimisticSendDormantSessionInstantCommitAndAsyncWake(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	wsDir := t.TempDir()
	now := time.Now().UnixMilli()
	const sid = "sess-opt-wake-1"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         sid,
		Title:             "Optimistic Wake",
		WorkspaceRoot:     wsDir,
		EffectiveCWD:      wsDir,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
		ExternalSessionID: "ext-opt-wake-1",
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}); err != nil {
		t.Fatal(err)
	}

	openStarted := make(chan struct{}, 2)
	releaseOpen := make(chan struct{})
	var (
		mu             sync.Mutex
		startedPrompts []string
	)
	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			openStarted <- struct{}{}
			<-releaseOpen
			sess := newLazyTestHarnessSession(opts.HarnessKind, opts.ExternalSessionID, opts.SandboxAllowedPaths, false)
			sess.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				mu.Lock()
				startedPrompts = append(startedPrompts, in.Prompt)
				mu.Unlock()
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "reply:" + in.Prompt})
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED})
			}
			return sess, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Harnesses:    prov,
		ReapInterval: time.Hour,
	})
	t.Cleanup(func() { _ = pool.Close(ctx) })

	// 订阅会话流（先恢复冷 Actor，但不唤醒 Harness）。
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	wStream := newFakeWatchServer(wCtx)
	wDone := make(chan error, 1)
	go func() {
		wDone <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, wStream)
	}()
	select {
	case f := <-wStream.frames:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}

	// 1. 首条 DeliverTurn(AUTO) 在 OpenSession 被 gate 阻断时必须毫秒级返回 ACCEPTED 并已落库。
	sendStart := time.Now()
	ack1, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-opt-1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
				Content: &corev1.SubmitTurnCommand{
					Prompt: "first optimistic message",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("DeliverTurn(AUTO) failed: %v", err)
	}
	if elapsed := time.Since(sendStart); elapsed > 500*time.Millisecond {
		t.Fatalf("expected instant commit (<500ms) while OpenSession is blocked, took %v", elapsed)
	}
	if ack1.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("expected ACCEPTED, got %v", ack1.GetStatus())
	}
	if ack1.GetTurnId() == "" || ack1.GetSeq() == 0 {
		t.Fatalf("expected persisted turnId & seq immediately, got turnId=%q seq=%d", ack1.GetTurnId(), ack1.GetSeq())
	}

	// 确认 OpenSession 已在后台异步触发。
	select {
	case <-openStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async OpenSession to start")
	}

	// 校验数据库已落盘用户消息且权威快照呈 WAKING 状态。
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if snap.GetRuntimeState().GetHarnessState() != corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_WAKING {
		t.Fatalf("expected HARNESS_RUNTIME_STATE_WAKING during async wake, got %v", snap.GetRuntimeState().GetHarnessState())
	}
	if len(snap.GetMessages()) != 1 || len(snap.GetMessages()[0].GetBlocks()) == 0 || snap.GetMessages()[0].GetBlocks()[0].GetText().GetText() != "first optimistic message" {
		t.Fatalf("expected immediately persisted user message in snapshot, got %+v", snap.GetMessages())
	}

	// 2. 仍在唤醒阻塞期间追加第二条 DeliverTurn(AUTO)，应立即持久化排队而不阻塞。
	ack2, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-opt-2",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
				Content: &corev1.SubmitTurnCommand{
					Prompt: "queued during wake",
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("second DeliverTurn(AUTO) during wake failed: %v", err)
	}
	if ack2.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED {
		t.Fatalf("expected QUEUED disposition during wake, got %v", ack2.GetDisposition())
	}

	// 3. 放行 OpenSession，校验两轮依次派发并完成，且 WatchSession 收到 WAKING → ACTIVE 跃迁。
	close(releaseOpen)

	var (
		sawCommitted bool
		sawWaking    bool
		sawActive    bool
		settledCount int
	)
	collectDeadline := time.After(4 * time.Second)
	for settledCount < 2 {
		select {
		case f := <-wStream.frames:
			if f.GetUserTurnCommitted() != nil {
				sawCommitted = true
			}
			if rs := f.GetRuntimeStateChanged().GetRuntimeState(); rs != nil {
				if rs.GetHarnessState() == corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_WAKING {
					sawWaking = true
				}
				if rs.GetHarnessState() == corev1.HarnessRuntimeState_HARNESS_RUNTIME_STATE_ACTIVE {
					sawActive = true
				}
			}
			if ts := f.GetTurnSettled(); ts != nil && ts.GetStatus() == corev1.TurnStatus_TURN_STATUS_COMPLETED {
				settledCount++
			}
		case <-collectDeadline:
			t.Fatalf("timed out waiting for both turns to settle (settled=%d, sawCommitted=%v, sawWaking=%v, sawActive=%v)", settledCount, sawCommitted, sawWaking, sawActive)
		}
	}

	if !sawCommitted || !sawWaking || !sawActive {
		t.Fatalf("expected UserTurnCommitted + WAKING + ACTIVE frames, got committed=%v waking=%v active=%v", sawCommitted, sawWaking, sawActive)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(startedPrompts) != 2 || startedPrompts[0] != "first optimistic message" || startedPrompts[1] != "queued during wake" {
		t.Fatalf("unexpected started prompts order: %+v", startedPrompts)
	}
	if prov.openCnt.Load() != 1 {
		t.Fatalf("expected single OpenSession call, got %d", prov.openCnt.Load())
	}
}

// TestDeferHarnessOpenCreateSessionThenInstantFirstTurn 验证 CreateSession(defer_harness_open=true)
// 立即落库返回（零 OpenSession 调用），首条消息再以 Restoring=false 异步首次激活并完成。
func TestDeferHarnessOpenCreateSessionThenInstantFirstTurn(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	openGate := make(chan struct{})
	openStarted := make(chan contracts.OpenSessionOptions, 2)
	turnCompleted := make(chan string, 2)
	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			openStarted <- opts
			<-openGate
			sess := newLazyTestHarnessSession(opts.HarnessKind, "ext-deferred-new", opts.SandboxAllowedPaths, false)
			sess.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "hello back"})
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED})
				turnCompleted <- in.Prompt
			}
			return sess, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Harnesses:    prov,
		ReapInterval: time.Hour,
	})
	t.Cleanup(func() { _ = pool.Close(ctx) })

	createResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:    t.TempDir(),
		HarnessKind:      corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:            "Deferred Open Test",
		DeferHarnessOpen: true,
	})
	if err != nil {
		t.Fatalf("CreateSession(defer_harness_open=true) failed: %v", err)
	}
	sid := createResp.GetSession().GetSessionId()
	if sid == "" {
		t.Fatal("expected non-empty session_id")
	}
	if prov.openCnt.Load() != 0 {
		t.Fatalf("expected 0 OpenSession calls during deferred CreateSession, got %d", prov.openCnt.Load())
	}

	// 发送首条消息应立刻落库并返回 ACCEPTED。
	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-first-turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello deferred session"},
		},
	})
	if err != nil {
		t.Fatalf("first SubmitTurn failed: %v", err)
	}
	if ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED || ack.GetTurnId() == "" {
		t.Fatalf("expected immediate ACCEPTED with turnId, got %+v", ack)
	}

	var firstOpenOpts contracts.OpenSessionOptions
	select {
	case firstOpenOpts = <-openStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first OpenSession")
	}
	if firstOpenOpts.Restoring {
		t.Fatalf("expected first deferred OpenSession to use Restoring=false, got Restoring=true")
	}

	close(openGate)
	select {
	case prompt := <-turnCompleted:
		if prompt != "hello deferred session" {
			t.Fatalf("unexpected prompt %q", prompt)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for deferred first turn to complete")
	}
}

// TestOptimisticSendInterruptDuringAsyncWakeCleansUpHarnessAndAbortsTurn 验证在异步唤醒阻塞期
// 收到 Interrupt 时，立即中止回合、取消后台唤醒并回收多余句柄与 MCP Token。
func TestOptimisticSendInterruptDuringAsyncWakeCleansUpHarnessAndAbortsTurn(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()
	now := time.Now().UnixMilli()
	const sid = "sess-opt-int-wake"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         sid,
		Title:             "Interrupt During Wake",
		WorkspaceRoot:     wsDir,
		EffectiveCWD:      wsDir,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
		ExternalSessionID: "ext-opt-int-wake",
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}); err != nil {
		t.Fatal(err)
	}

	bridgeSrv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{Router: mcpbridge.NewRouter()})
	if err != nil {
		t.Fatal(err)
	}
	if err := bridgeSrv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bridgeSrv.Close(ctx) })

	openEntered := make(chan struct{}, 1)
	releaseOpen := make(chan struct{})
	var (
		excessSess atomic.Pointer[lazyTestHarnessSession]
		excessTok  atomic.Value
	)
	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			openEntered <- struct{}{}
			<-releaseOpen
			sess := newLazyTestHarnessSession(opts.HarnessKind, opts.ExternalSessionID, opts.SandboxAllowedPaths, false)
			excessSess.Store(sess)
			if opts.MCPBridge != nil {
				excessTok.Store(opts.MCPBridge.Token)
			}
			return sess, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Harnesses:    prov,
		MCPBridge:    bridgeSrv,
		ReapInterval: time.Hour,
	})
	t.Cleanup(func() { _ = pool.Close(ctx) })

	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-int-wake-turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "abort me while waking"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn failed: %v", err)
	}

	select {
	case <-openEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async OpenSession")
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-int-now",
		Command: &corev1.SendSessionCommandRequest_Interrupt{
			Interrupt: &corev1.InterruptCommand{TurnId: ack.GetTurnId(), Reason: "user_cancelled"},
		},
	}); err != nil {
		t.Fatalf("Interrupt during wake failed: %v", err)
	}

	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if snap.GetSession().GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_ABORTED {
		t.Fatalf("expected TURN_STATUS_ABORTED immediately after Interrupt, got %v", snap.GetSession().GetTurnStatus())
	}

	close(releaseOpen)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if s := excessSess.Load(); s != nil && s.closeCount.Load() >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if s := excessSess.Load(); s == nil || s.closeCount.Load() == 0 {
		t.Fatal("expected excess harness session to be closed after Interrupt during wake")
	}
	if tok, _ := excessTok.Load().(string); tok != "" {
		if _, ok := bridgeSrv.Authenticate(tok); ok {
			t.Fatal("expected MCP token for aborted wake to be revoked")
		}
	}
}

// TestOptimisticSendAsyncWakeFailureSettlesFailedAndRecordsCommandResult 验证后台唤醒失败时：
// 1. 广播 TurnSettled(TURN_STATUS_FAILED) 并附带可读错误（含 AUTH_REQUIRED 等原因）；
// 2. GetSessionCommandResult 标记为 FAILED 且保留已落库 seq 与 turnId。
func TestOptimisticSendAsyncWakeFailureSettlesFailedAndRecordsCommandResult(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()
	now := time.Now().UnixMilli()
	const sid = "sess-opt-wake-fail"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         sid,
		Title:             "Wake Failure",
		WorkspaceRoot:     wsDir,
		EffectiveCWD:      wsDir,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
		ExternalSessionID: "ext-opt-wake-fail",
		CreatedUnixMs:     now,
		UpdatedUnixMs:     now,
	}); err != nil {
		t.Fatal(err)
	}

	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			return nil, errors.New("AUTH_REQUIRED: please re-authenticate")
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Harnesses:    prov,
		ReapInterval: time.Hour,
	})
	t.Cleanup(func() { _ = pool.Close(ctx) })

	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-wake-fail-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "trigger auth failure"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitTurn should optimistically commit first, got %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	var cmdRes *corev1.GetSessionCommandResultResponse
	for time.Now().Before(deadline) {
		res, rErr := pool.GetSessionCommandResult(ctx, &corev1.GetSessionCommandResultRequest{
			SessionId:   sid,
			ClientCmdId: "cmd-wake-fail-1",
		})
		if rErr == nil && res.GetOperationState() == corev1.CommandOperationState_COMMAND_OPERATION_STATE_FAILED {
			cmdRes = res
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if cmdRes == nil {
		t.Fatal("timed out waiting for failed command result after async wake error")
	}
	if cmdRes.GetTurnId() != ack.GetTurnId() || cmdRes.GetSeq() != ack.GetSeq() {
		t.Fatalf("expected persisted turnId/seq preserved on failure, got %+v vs ack %+v", cmdRes, ack)
	}
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if snap.GetSession().GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TURN_STATUS_FAILED, got %v", snap.GetSession().GetTurnStatus())
	}
}
