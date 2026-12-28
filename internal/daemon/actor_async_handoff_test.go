//go:build unix

package daemon

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type asyncHandoffMockHarness struct {
	*mockHarnessSession

	mu           sync.Mutex
	handoffErr   error
	handoffCalls []struct {
		activeTurnID string
		nextTurnID   string
		prompt       string
	}
}

func (h *asyncHandoffMockHarness) CanHandoffAsyncWaitTurn(activeTurnID string) bool {
	return activeTurnID != ""
}

func (h *asyncHandoffMockHarness) HandoffAsyncWaitTurn(
	_ context.Context,
	activeTurnID string,
	nextInput contracts.TurnInput,
) (contracts.TurnHandoffResult, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.handoffCalls = append(h.handoffCalls, struct {
		activeTurnID string
		nextTurnID   string
		prompt       string
	}{
		activeTurnID: activeTurnID,
		nextTurnID:   nextInput.TurnID,
		prompt:       nextInput.Prompt,
	})
	if h.handoffErr != nil {
		return contracts.TurnHandoffResult{}, h.handoffErr
	}
	return contracts.TurnHandoffResult{
		Handle: contracts.TurnHandle{
			TurnID:            nextInput.TurnID,
			ExternalSessionID: "ext-agy-handoff",
		},
		PrevTurnID: activeTurnID,
		PrevTurnUsage: &contracts.UsageTotals{
			InputTokens:  120,
			OutputTokens: 30,
		},
	}, nil
}

func TestAsyncWaitTurnHandoffImmediateDeliveryAndWaiterInheritance(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "async-handoff.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	nowMs := time.Now().UnixMilli()
	rec := &contracts.SessionRecord{
		SessionID:     "sess_handoff_1",
		Title:         "Async Handoff Session",
		WorkspaceRoot: t.TempDir(),
		EffectiveCWD:  t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ProviderID:    "antigravity",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_UNSPECIFIED,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}

	base := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
		SupportsSteer:     true,
		DaemonFollowUp:    true,
		SupportsFollowUp:  true,
	})
	h := &asyncHandoffMockHarness{mockHarnessSession: base}

	actor := NewSessionActor(SessionActorConfig{
		Session:     rec,
		Store:       store,
		Harness:     h,
		DaemonEpoch: "ep-handoff",
	})
	defer func() { _ = actor.Close(ctx) }()
	actor.asyncQuiesceTextDelay = 30 * time.Millisecond
	actor.asyncQuiesceToolDelay = 40 * time.Millisecond

	// 1. 启动 Turn 1，派发运行中 SubAgent 并完成阶段正文，进入 WAITING_ASYNC
	resp1, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
				Content: &corev1.SubmitTurnCommand{Prompt: "派发后台子代理"},
			},
		},
	}, ClientIdentity{ID: "desktop-1"})
	if err != nil {
		t.Fatalf("DeliverTurn 1: %v", err)
	}
	turn1ID := resp1.GetTurnId()

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventSubagentUpdated,
		TurnID:          turn1ID,
		SubagentID:      "agy-subagent:tc-1",
		SubagentTitle:   "Deep Reviewer",
		SubagentState:   "running",
		RecognitionTier: "heuristic",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          turn1ID,
		ItemID:          "a-1",
		TextDelta:       "子代理已开始后台审计。",
		TimestampUnixMs: time.Now().UnixMilli(),
	}

	waitFgCondition(t, 2*time.Second, "Turn 1 WAITING_ASYNC", func() bool {
		return actor.SnapshotRuntimeState().GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC
	})

	// 2. WAITING_ASYNC 期间直接以 DELIVERY_INTENT_AUTO 发送新消息 -> 必须立即热交接（绝不入排队！）
	resp2, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn-2",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
				Content: &corev1.SubmitTurnCommand{Prompt: "顺便帮我看一下 README"},
			},
		},
	}, ClientIdentity{ID: "desktop-1"})
	if err != nil {
		t.Fatalf("DeliverTurn 2 during WAITING_ASYNC: %v", err)
	}
	if resp2.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED {
		t.Fatalf("expected STARTED immediate handoff, got %v", resp2.GetDisposition())
	}
	turn2ID := resp2.GetTurnId()
	if turn2ID == "" || turn2ID == turn1ID {
		t.Fatalf("expected distinct new turn ID, got %q (prev %q)", turn2ID, turn1ID)
	}

	// 3. 核验：Turn 2 启动后立刻处于 ACTIVE，即使继承了活跃子代理在首字前也绝不提前跳回 WAITING_ASYNC
	time.Sleep(80 * time.Millisecond)
	rt := actor.SnapshotRuntimeState()
	if rt.GetActiveTurnId() != turn2ID {
		t.Fatalf("expected activeTurnId=%s, got %s", turn2ID, rt.GetActiveTurnId())
	}
	if rt.GetForegroundPhase() != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_ACTIVE {
		t.Fatalf("Turn 2 must remain ACTIVE before first model output, got %v", rt.GetForegroundPhase())
	}
	// 子代理必须无损存活
	snaps := actor.SnapshotExternalSubagents()
	if len(snaps) != 1 || snaps[0].GetState() != "running" {
		t.Fatalf("expected subagent still running after handoff, got %+v", snaps)
	}

	// 4. Turn 2 产出回复并静默防抖后，因继承的子代理仍在运行，应自动优雅回到 WAITING_ASYNC
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          turn2ID,
		ItemID:          "a-2",
		TextDelta:       "README 已检查完毕。",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitFgCondition(t, 2*time.Second, "Turn 2 back to WAITING_ASYNC", func() bool {
		rt := actor.SnapshotRuntimeState()
		return rt.GetActiveTurnId() == turn2ID &&
			rt.GetForegroundPhase() == corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC &&
			rt.GetAsyncWait().GetActiveSubagentCount() == 1
	})

	// 5. SubmitTurn（CLI / Mobile 路径）在 WAITING_ASYNC 期间同样可直接热交接；若驱动拒单则原状态丝毫无损
	h.mu.Lock()
	h.handoffErr = contracts.ErrPreconditionFailed
	h.mu.Unlock()
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn-3-reject",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "will reject"},
		},
	}, ClientIdentity{ID: "cli-1"}); err == nil {
		t.Fatal("expected error when harness rejects pre-handoff")
	}
	if got := actor.SnapshotRuntimeState(); got.GetActiveTurnId() != turn2ID ||
		got.GetForegroundPhase() != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_ASYNC {
		t.Fatalf("failed handoff must leave Turn 2 WAITING_ASYNC intact, got %+v", got)
	}

	h.mu.Lock()
	h.handoffErr = nil
	h.mu.Unlock()
	resp3, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn-3-ok",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "CLI 直发新消息"},
		},
	}, ClientIdentity{ID: "cli-1"})
	if err != nil {
		t.Fatalf("SubmitTurn handoff failed: %v", err)
	}
	if resp3.GetDisposition() != corev1.DeliveryDisposition_DELIVERY_DISPOSITION_STARTED || resp3.GetTurnId() == turn2ID {
		t.Fatalf("expected SubmitTurn handoff to start turn 3, got %+v", resp3)
	}

	// 6. 核验落盘事件序列包含 turn1 turn_settled -> turn2 user_turn_committed -> turn2 turn_settled -> turn3 user_turn_committed
	snap, err := store.GetSnapshotData(ctx, rec.SessionID, 100)
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	var seqTypes []string
	for _, ev := range snap.RecentEvents {
		if ev.EventType == "turn_settled" || ev.EventType == "user_turn_committed" {
			seqTypes = append(seqTypes, ev.EventType+":"+ev.TurnID)
		}
	}
	wantOrder := []string{
		"user_turn_committed:" + turn1ID,
		"turn_settled:" + turn1ID,
		"user_turn_committed:" + turn2ID,
		"turn_settled:" + turn2ID,
		"user_turn_committed:" + resp3.GetTurnId(),
	}
	if len(seqTypes) != len(wantOrder) {
		t.Fatalf("unexpected persisted turn lifecycle order:\ngot:  %v\nwant: %v", seqTypes, wantOrder)
	}
	for i := range wantOrder {
		if seqTypes[i] != wantOrder[i] {
			t.Fatalf("mismatch at index %d: got %q, want %q (all=%v)", i, seqTypes[i], wantOrder[i], seqTypes)
		}
	}
	_ = errors.Is(nil, nil)
}
