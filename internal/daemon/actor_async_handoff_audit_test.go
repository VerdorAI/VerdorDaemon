//go:build unix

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
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type failingHandoffStore struct {
	*storage.SQLiteStore
	failNext atomic.Bool
}

func (f *failingHandoffStore) CommitHandoffTurnTx(
	ctx context.Context,
	params contracts.CommitHandoffTurnParams,
) (contracts.CommitHandoffTurnResult, error) {
	if f.failNext.Swap(false) {
		return contracts.CommitHandoffTurnResult{}, errors.New("injected sqlite handoff failure")
	}
	return f.SQLiteStore.CommitHandoffTurnTx(ctx, params)
}

type auditHandoffMockHarness struct {
	*mockHarnessSession

	mu         sync.Mutex
	onHandoff  func(ctx context.Context, activeTurnID string, nextInput contracts.TurnInput) (contracts.TurnHandoffResult, error)
}

func (h *auditHandoffMockHarness) CanHandoffAsyncWaitTurn(activeTurnID string) bool {
	return activeTurnID != ""
}

func (h *auditHandoffMockHarness) HandoffAsyncWaitTurn(
	ctx context.Context,
	activeTurnID string,
	nextInput contracts.TurnInput,
) (contracts.TurnHandoffResult, error) {
	h.mu.Lock()
	fn := h.onHandoff
	h.mu.Unlock()
	if fn != nil {
		return fn(ctx, activeTurnID, nextInput)
	}
	return contracts.TurnHandoffResult{
		Handle:     contracts.TurnHandle{TurnID: nextInput.TurnID, ExternalSessionID: "ext-audit"},
		PrevTurnID: activeTurnID,
	}, nil
}

func setupAuditHandoffActor(
	t *testing.T,
	store contracts.Store,
	h contracts.HarnessSession,
	onAutoSettled func(ctx context.Context, sessionID, turnID string, status corev1.TurnStatus, errMsg string),
) (*SessionActor, *contracts.SessionRecord) {
	t.Helper()
	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_audit_handoff",
		Title:         "Audit Handoff",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:    "antigravity",
		ModelProvider: "google",
		ModelID:       "gemini-2.5-pro",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_UNSPECIFIED,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	if err := store.CreateSession(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	actor := NewSessionActor(SessionActorConfig{
		Session:                 rec,
		Store:                   store,
		Harness:                 h,
		DaemonEpoch:             "ep-audit",
		OnAutomationTurnSettled: onAutoSettled,
	})
	actor.asyncQuiesceTextDelay = 25 * time.Millisecond
	actor.asyncQuiesceToolDelay = 35 * time.Millisecond
	return actor, rec
}

func seedTurn1WaitingAsync(t *testing.T, actor *SessionActor, events chan<- contracts.CanonicalEvent, turnID, subID string) {
	t.Helper()
	now := time.Now().UnixMilli()
	events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          turnID,
		SubagentID:      subID,
		SubagentTitle:   "Audit Subagent",
		SubagentState:   "running",
		RecognitionTier: "heuristic",
		TimestampUnixMs: now,
	}
	events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          turnID,
		ItemID:          "a-1",
		TextDelta:       "正在后台核查",
		TimestampUnixMs: now,
	}
	waitFgCondition(t, 2*time.Second, "WAITING_ASYNC", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC
	})
}

// TestAsyncWaitTurnHandoffAuditAtomicityDeltasModelAndAutomation 覆盖：
//   - Q-02：CommitHandoffTurnTx 故障注入后 Actor/SQLite 均不撕裂，随后重试成功；
//   - Q-15：热交接窗口内新产生的上下文增量绝不被误吞；
//   - Q-14：旧回合经热交接结算后必须触发 onAutomationTurnSettled；
//   - Q-16：显式请求不同模型覆写时拒绝热交接并安全排队；
//   - Q-03 & Q-05：跨热交接的子代理旧 TurnID 进度事件不被丢弃，且 Turn 2 正常完成后继承子代理不被洗为 unknown。
func TestAsyncWaitTurnHandoffAuditAtomicityDeltasModelAndAutomation(t *testing.T) {
	ctx := context.Background()
	rawStore, err := storage.Open(filepath.Join(t.TempDir(), "audit-handoff.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawStore.Close() }()
	store := &failingHandoffStore{SQLiteStore: rawStore}

	base := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
		SupportsSteer:     true,
		DaemonFollowUp:    true,
		SupportsFollowUp:  true,
	})
	h := &auditHandoffMockHarness{mockHarnessSession: base}

	autoSettledCh := make(chan string, 4)
	actor, rec := setupAuditHandoffActor(t, store, h, func(_ context.Context, _, turnID string, st corev1.TurnStatus, _ string) {
		if st == corev1.TurnStatus_TURN_STATUS_COMPLETED {
			autoSettledCh <- turnID
		}
	})
	defer func() { _ = actor.Close(ctx) }()

	sendAuto := func(cmdID, prompt, prov, model string) (*corev1.SendSessionCommandResponse, error) {
		return actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   rec.SessionID,
			ClientCmdId: cmdID,
			Command: &corev1.SendSessionCommandRequest_DeliverTurn{
				DeliverTurn: &corev1.DeliverTurnCommand{
					Intent: corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
					Content: &corev1.SubmitTurnCommand{
						Prompt:        prompt,
						ModelProvider: prov,
						ModelId:       model,
					},
				},
			},
		}, ClientIdentity{ID: "desktop-1"})
	}

	// 1. 启动 Turn 1 并进入 WAITING_ASYNC
	resp1, err := sendAuto("cmd-audit-1", "start", "", "")
	if err != nil {
		t.Fatalf("start turn 1: %v", err)
	}
	turn1ID := resp1.GetTurnId()
	seedTurn1WaitingAsync(t, actor, h.events, turn1ID, "agy-subagent:tc-audit")

	// 2. Q-16：显式请求切换为不同模型时，绝不走热交接写入假模型，而是走正常队列等待切模
	diffModelResp, err := sendAuto("cmd-diff-model", "switch model", "google", "gemini-2.5-flash")
	if err != nil {
		t.Fatalf("diff model DeliverTurn: %v", err)
	}
	if diffModelResp.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_QUEUED {
		t.Fatalf("Q-16: expected diff-model request to queue instead of handoff, got %v", diffModelResp.GetDisposition())
	}
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-clear-q",
		Command:     &corev1.SendSessionCommandRequest_ClearQueue{ClearQueue: &corev1.ClearQueueCommand{}},
	}, ClientIdentity{ID: "desktop-1"}); err != nil {
		t.Fatalf("ClearQueue: %v", err)
	}

	// 3. Q-02：注入 CommitHandoffTurnTx 写库故障 -> Actor 与 SQLite 均保持 Turn 1 不撕裂
	store.failNext.Store(true)
	if _, err := sendAuto("cmd-fail-tx", "will fail db tx", "", ""); err == nil {
		t.Fatal("expected CommitHandoffTurnTx failure to surface as error")
	}
	if rt := actor.SnapshotRuntimeState(); rt.GetActiveTurnId() != turn1ID ||
		rt.GetForegroundPhase() != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC {
		t.Fatalf("Q-02: failed CommitHandoffTurnTx corrupted Actor state: %+v", rt)
	}
	dbSess, err := rawStore.GetSession(ctx, rec.SessionID)
	if err != nil || dbSess.ActiveTurnID != turn1ID {
		t.Fatalf("Q-02: failed CommitHandoffTurnTx corrupted SQLite state: %+v err=%v", dbSess, err)
	}

	// 4. Q-15：写入 delta-before；并在 HandoffAsyncWaitTurn 回调窗口中写入 delta-during
	if err := rawStore.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
		DeltaID:       "delta-before",
		SessionID:     rec.SessionID,
		Category:      contracts.ContextDeltaCategoryProject,
		Op:            contracts.ContextDeltaOpAdd,
		TargetKey:     "repo-a",
		DisplayLabel:  "Repo A",
		CreatedUnixMs: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	h.onHandoff = func(_ context.Context, activeTurnID string, nextInput contracts.TurnInput) (contracts.TurnHandoffResult, error) {
		_ = rawStore.RecordContextDelta(ctx, &contracts.ContextDeltaRecord{
			DeltaID:       "delta-during",
			SessionID:     rec.SessionID,
			Category:      contracts.ContextDeltaCategoryProject,
			Op:            contracts.ContextDeltaOpAdd,
			TargetKey:     "repo-b",
			DisplayLabel:  "Repo B",
			CreatedUnixMs: time.Now().UnixMilli(),
		})
		return contracts.TurnHandoffResult{
			Handle:     contracts.TurnHandle{TurnID: nextInput.TurnID, ExternalSessionID: "ext-audit"},
			PrevTurnID: activeTurnID,
		}, nil
	}
	h.mu.Unlock()

	resp2, err := sendAuto("cmd-audit-2", "second turn", "", "")
	if err != nil {
		t.Fatalf("handoff turn 2: %v", err)
	}
	turn2ID := resp2.GetTurnId()

	// Q-15 校验：delta-before 已消费，delta-during 仍保留未消费
	pendingDeltas, err := rawStore.ListPendingContextDeltas(ctx, rec.SessionID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pendingDeltas) != 1 || pendingDeltas[0].DeltaID != "delta-during" {
		t.Fatalf("Q-15: expected only delta-during unconsumed, got %+v", pendingDeltas)
	}

	// Q-14 校验：onAutomationTurnSettled 已触发 oldTurnID
	select {
	case got := <-autoSettledCh:
		if got != turn1ID {
			t.Fatalf("Q-14: expected onAutomationTurnSettled(%s), got %s", turn1ID, got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Q-14: timed out waiting for onAutomationTurnSettled")
	}

	// 5. Q-03 & Q-05：带旧 TurnID 的子代理更新不被丢弃；Turn 2 正常完成后继承子代理仍保持 running 不被洗为 unknown
	h.events <- contracts.CanonicalEvent{
		Kind:                contracts.CanonicalEventSubagentUpdated,
		TurnID:              turn1ID,
		SubagentID:          "agy-subagent:tc-audit",
		SubagentDescription: "progressing under turn-2",
		SubagentState:       "running",
		TimestampUnixMs:     time.Now().UnixMilli(),
	}
	waitFgCondition(t, 2*time.Second, "subagent description updated despite old turnID", func() bool {
		for _, sn := range actor.SnapshotExternalSubagents() {
			if sn.GetSubagentId() == "agy-subagent:tc-audit" && sn.GetDescription() == "progressing under turn-2" {
				return true
			}
		}
		return false
	})

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          turn2ID,
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 2*time.Second, "turn 2 completed", func() bool {
		return actor.SnapshotRuntimeState().GetActiveTurnId() == ""
	})
	snaps := actor.SnapshotExternalSubagents()
	if len(snaps) != 1 || snaps[0].GetState() != "running" {
		t.Fatalf("Q-05: inherited subagent must stay running after Turn 2 COMPLETED, got %+v", snaps)
	}
}

// TestAsyncWaitTurnHandoffLateConvergenceInActor 验证 Q-01：
// 热交接发出后调用方超时返回 AsyncWaitHandoffInFlightError 时，Actor 记录 UNKNOWN 而不阻塞主循环；
// 随后底层 WaitCh 延迟送达成功回执，Actor 自动原子落盘并收敛至 Turn 2，零状态分裂。
func TestAsyncWaitTurnHandoffLateConvergenceInActor(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "late-convergence.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	base := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
		SupportsSteer:     true,
		DaemonFollowUp:    true,
		SupportsFollowUp:  true,
	})
	lateWaitCh := make(chan contracts.AsyncWaitLateHandoffEvent, 1)
	var capturedNextTurnID string
	h := &auditHandoffMockHarness{
		mockHarnessSession: base,
		onHandoff: func(_ context.Context, _ string, nextInput contracts.TurnInput) (contracts.TurnHandoffResult, error) {
			capturedNextTurnID = nextInput.TurnID
			return contracts.TurnHandoffResult{}, &contracts.AsyncWaitHandoffInFlightError{
				Cause:  context.DeadlineExceeded,
				WaitCh: lateWaitCh,
			}
		},
	}

	actor, rec := setupAuditHandoffActor(t, store, h, nil)
	defer func() { _ = actor.Close(ctx) }()

	resp1, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-late-1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
				Content: &corev1.SubmitTurnCommand{Prompt: "turn 1"},
			},
		},
	}, ClientIdentity{ID: "desktop-1"})
	if err != nil {
		t.Fatal(err)
	}
	turn1ID := resp1.GetTurnId()
	seedTurn1WaitingAsync(t, actor, h.events, turn1ID, "agy-subagent:late-1")

	// 发起热交接但遭遇超时 -> 返回 DeadlineExceeded，GetCommandResult 为 UNKNOWN
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-late-2",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
				Content: &corev1.SubmitTurnCommand{Prompt: "turn 2 late"},
			},
		},
	}, ClientIdentity{ID: "desktop-1"}); err == nil {
		t.Fatal("expected DeadlineExceeded error on in-flight timeout")
	}
	resUnknown, err := actor.GetCommandResult(ctx, "cmd-late-2")
	if err != nil || resUnknown.GetOperationState() != corev1.CommandOperationState_COMMAND_OPERATION_STATE_UNKNOWN {
		t.Fatalf("expected UNKNOWN state while handoff in flight, got %+v err=%v", resUnknown, err)
	}

	// 随后底层迟来确认热交接成功 -> Actor 主循环自动原子提交并收敛至 Turn 2！
	lateWaitCh <- contracts.AsyncWaitLateHandoffEvent{
		Result: contracts.TurnHandoffResult{
			Handle:     contracts.TurnHandle{TurnID: capturedNextTurnID, ExternalSessionID: "ext-late"},
			PrevTurnID: turn1ID,
		},
	}
	waitFgCondition(t, 2*time.Second, "late handoff converged to turn 2", func() bool {
		return actor.SnapshotRuntimeState().GetActiveTurnId() == capturedNextTurnID
	})
	resRunning, err := actor.GetCommandResult(ctx, "cmd-late-2")
	if err != nil || resRunning.GetOperationState() != corev1.CommandOperationState_COMMAND_OPERATION_STATE_RUNNING ||
		resRunning.GetTurnId() != capturedNextTurnID {
		t.Fatalf("expected reconciled RUNNING result after late convergence, got %+v err=%v", resRunning, err)
	}
	dbSess, err := store.GetSession(ctx, rec.SessionID)
	if err != nil || dbSess.ActiveTurnID != capturedNextTurnID {
		t.Fatalf("expected SQLite ActiveTurnID=%s after late convergence, got %+v err=%v", capturedNextTurnID, dbSess, err)
	}
}
