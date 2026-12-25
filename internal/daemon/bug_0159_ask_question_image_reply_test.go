//go:build unix

package daemon

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type preflightDecisionHarness struct {
	*mockHarnessSession
	onStart func(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error)
}

func (h *preflightDecisionHarness) PreflightsDecisionReply() bool {
	return true
}

func (h *preflightDecisionHarness) StartTurn(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	if h.onStart != nil {
		return h.onStart(ctx, input)
	}
	return h.mockHarnessSession.StartTurn(ctx, input)
}

func waitActorIdle(t *testing.T, a *SessionActor) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && a.ActiveTurnID() != "" {
		time.Sleep(10 * time.Millisecond)
	}
	if a.ActiveTurnID() != "" {
		t.Fatalf("actor still active on turn %s", a.ActiveTurnID())
	}
}

func TestBug0159_PreflightRejectionLeavesZeroGhostMessagesAndPreservesWaiting(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0159_preflight_reject.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0159-preflight-reject",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	var sawWaitingFlag bool
	h := &preflightDecisionHarness{
		mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true}),
	}
	h.onStart = func(ctx context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
		if len(input.Attachments) > 0 {
			sawWaitingFlag = input.WaitingForDecision
			return contracts.TurnHandle{}, fmt.Errorf("%w: 当前提问仅支持纯文本回复，请先回答提问后再发送图片或附件", contracts.ErrPreconditionFailed)
		}
		return h.mockHarnessSession.StartTurn(ctx, input)
	}

	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(ctx) })

	// Turn 1：AI 发起非阻塞 ask_question 并以 COMPLETED 结算，进入 waitingForDecision=true
	ack1, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn1-ask",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: "帮我检查页面"},
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          ack1.GetTurnId(),
		ToolCallID:      "tc-ask-1",
		ToolName:        "ask_question",
		InputJSON:       `{"questions":[{"question":"哪个页面异常？"}]}`,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          ack1.GetTurnId(),
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitActorIdle(t, a)

	if rt := a.SnapshotRuntimeState(); !rt.GetWaitingForDecision() || rt.GetWaitingDecisionTurnId() != ack1.GetTurnId() {
		t.Fatalf("expected waitingForDecision=true on %s, got %+v", ack1.GetTurnId(), rt)
	}

	// Turn 2：在提问等待态发送带图片消息，被上游预检拒单
	_, err = a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-turn2-img-reject",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_REPLY,
				Content: &corev1.SubmitTurnCommand{
					Prompt:          "我给你附上截图了",
					IsDecisionReply: true,
					Attachments: []*corev1.TurnAttachment{
						{
							Name:     "shot.png",
							MimeType: "image/png",
							Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
							Data:     []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'},
						},
					},
				},
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on preflight rejection, got %v", err)
	}
	if !sawWaitingFlag {
		t.Fatal("expected TurnInput.WaitingForDecision=true passed to StartTurn")
	}

	// 1. 严禁写入幽灵用户消息到 SQLite：messages 中只能有 Turn 1 的消息
	snap, err := store.GetSnapshotDataWindow(ctx, rec.SessionID, 20, 50)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow: %v", err)
	}
	for _, msg := range snap.Messages {
		if msg.TurnID != ack1.GetTurnId() {
			t.Fatalf("unexpected ghost message persisted for rejected turn: %+v", msg)
		}
	}

	// 2. waitingForDecision 与 waitingDecisionTurnId 必须保持原样，绝不提前清零
	if rt := a.SnapshotRuntimeState(); !rt.GetWaitingForDecision() || rt.GetWaitingDecisionTurnId() != ack1.GetTurnId() {
		t.Fatalf("expected waitingForDecision preserved after rejection, got %+v", rt)
	}
}

func TestBug0159_PreflightSuccessOrdersUserBeforeEventsAndClearsWaitingOnAnsweredToolComplete(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0159_preflight_ok.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0159-preflight-ok",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := &preflightDecisionHarness{
		mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true}),
	}
	h.onStart = func(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
		if len(input.Attachments) > 0 {
			// 模拟预检解封阶段在 StartTurn 返回前就产出首条 ask_question 完成事件：
			// 因为 Actor 是单协程循环，CommitTurnTx 必须先以更小 seq 落库，随后事件泵再按序落库。
			h.events <- contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventToolCallCompleted,
				TurnID:          input.TurnID,
				ToolCallID:      "tc-ask-from-turn1",
				ToolName:        "ask_question",
				Output:          "A1: 我给你附上截图了",
				TimestampUnixMs: time.Now().UnixMilli(),
			}
			h.events <- contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventTextDelta,
				TurnID:          input.TurnID,
				TextDelta:       "已看到截图并完成分析。",
				TimestampUnixMs: time.Now().UnixMilli(),
			}
			h.events <- contracts.CanonicalEvent{
				Kind:            contracts.CanonicalEventTurnSettled,
				TurnID:          input.TurnID,
				TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
				TimestampUnixMs: time.Now().UnixMilli(),
			}
		}
		return contracts.TurnHandle{TurnID: input.TurnID}, nil
	}

	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(ctx) })

	// Turn 1 发起 ask_question
	ack1, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-ok-turn1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: "帮我排查"},
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          ack1.GetTurnId(),
		ToolCallID:      "tc-ask-from-turn1",
		ToolName:        "ask_question",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          ack1.GetTurnId(),
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitActorIdle(t, a)

	// Turn 2 带图回复并成功两段接续
	ack2, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-ok-turn2-img",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_REPLY,
				Content: &corev1.SubmitTurnCommand{
					Prompt:          "我给你附上截图了",
					IsDecisionReply: true,
					Attachments: []*corev1.TurnAttachment{
						{
							Name:     "shot.png",
							MimeType: "image/png",
							Kind:     corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
							Data:     []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'},
						},
					},
				},
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("turn 2 image reply failed: %v", err)
	}
	waitActorIdle(t, a)

	// 校验因果顺序：Turn 2 的 user_turn_committed 的 seq 严格小于其 tool_call_completed 与 text_delta
	events, err := store.ListEventsAfter(ctx, rec.SessionID, 0, 100)
	if err != nil {
		t.Fatalf("ListEventsAfter: %v", err)
	}
	var userSeq, toolDoneSeq, textSeq uint64
	for _, ev := range events {
		if ev.TurnID != ack2.GetTurnId() {
			continue
		}
		switch ev.EventType {
		case "user_turn_committed":
			userSeq = ev.Seq
		case "tool_call_completed":
			toolDoneSeq = ev.Seq
		case "text_delta":
			textSeq = ev.Seq
		}
	}
	if userSeq == 0 || toolDoneSeq == 0 || textSeq == 0 || !(userSeq < toolDoneSeq && toolDoneSeq < textSeq) {
		t.Fatalf("unexpected Turn 2 event seq order: user=%d toolDone=%d text=%d", userSeq, toolDoneSeq, textSeq)
	}

	// 校验 Turn 2 收到旧 ask_question 完成回执后，waitingForDecision 必须保持 false（绝不被误重新置 true）
	if rt := a.SnapshotRuntimeState(); rt.GetWaitingForDecision() {
		t.Fatalf("expected waitingForDecision=false after answering ask_question, got %+v", rt)
	}
}

func TestBug0159_AsyncPendingQuestionRejectionRestoresWaitingForDecision(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0159_async_restore.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0159-async-restore",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 使用普通非预检 mockHarness，模拟异步 TurnSettled(FAILED) 返回 pending question 拒单错误
	h := newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true})
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(ctx) })

	// 订阅实时事件流以验证 RuntimeStateChanged 广播
	watchCtx, watchCancel := context.WithCancel(withClient(ctx, "desktop", "alice"))
	t.Cleanup(watchCancel)
	stream := newFakeSessionStream(watchCtx, false)
	go func() { _ = a.WatchSession(0, stream) }()
	select {
	case f := <-stream.recvCh:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}

	ack1, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-async-turn1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: "开始任务"},
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          ack1.GetTurnId(),
		ToolCallID:      "tc-ask-async",
		ToolName:        "ask_question",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          ack1.GetTurnId(),
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitActorIdle(t, a)

	ack2, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-async-turn2",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_REPLY,
				Content: &corev1.SubmitTurnCommand{
					Prompt:          "我附了图片",
					IsDecisionReply: true,
				},
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}

	h.events <- contracts.CanonicalEvent{
		Kind:                       contracts.CanonicalEventTurnSettled,
		TurnID:                     ack2.GetTurnId(),
		TurnStatus:                 corev1.TurnStatus_TURN_STATUS_FAILED,
		ErrorMessage:               "Media attachments can't answer the agent's pending question; reply in text",
		PreserveWaitingForDecision: true,
		TimestampUnixMs:            time.Now().UnixMilli(),
	}
	waitActorIdle(t, a)

	if rt := a.SnapshotRuntimeState(); !rt.GetWaitingForDecision() || rt.GetWaitingDecisionTurnId() != ack1.GetTurnId() {
		t.Fatalf("expected waitingForDecision restored to turn1=%s, got %+v", ack1.GetTurnId(), rt)
	}

	// 核验订阅者收到了包含 WaitingForDecision=true 的 RuntimeStateChanged 广播帧
	sawRestoredBroadcast := false
	drainDeadline := time.After(500 * time.Millisecond)
drain:
	for {
		select {
		case f := <-stream.recvCh:
			if rsc := f.GetRuntimeStateChanged(); rsc != nil && rsc.GetRuntimeState() != nil {
				rs := rsc.GetRuntimeState()
				if rs.GetWaitingForDecision() && rs.GetWaitingDecisionTurnId() == ack1.GetTurnId() && rs.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_FAILED {
					sawRestoredBroadcast = true
					break drain
				}
			}
		case <-drainDeadline:
			break drain
		}
	}
	if !sawRestoredBroadcast {
		t.Fatal("expected RuntimeStateChanged broadcast restoring waitingForDecision=true after FAILED settlement")
	}
}

func TestAskQuestion_PriorTurnToolCallStartedInReplyTurnDoesNotReactivateWaiting(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "ask_prior_replay.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-ask-prior-replay",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true})
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(ctx) })

	// Turn 1：发起非阻塞 ask_question 并结算进入 waitingForDecision=true
	ack1, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-prior-turn1",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Content: &corev1.SubmitTurnCommand{Prompt: "请帮我排查问题"},
				Intent:  corev1.DeliveryIntent_DELIVERY_INTENT_AUTO,
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          ack1.GetTurnId(),
		ToolCallID:      "tc-ask-prior-1",
		ToolName:        "ask_question",
		InputJSON:       `{"questions":[{"question":"优先查哪一处？"}]}`,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          ack1.GetTurnId(),
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitActorIdle(t, a)
	if rt := a.SnapshotRuntimeState(); !rt.GetWaitingForDecision() {
		t.Fatalf("expected waitingForDecision=true after turn 1, got %+v", rt)
	}

	// Turn 2：用户直接在输入框回复，模拟上游在回答轮中先补发旧 tc-ask-prior-1 的 ToolCallStarted 再发 ToolCallCompleted
	ack2, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-prior-turn2",
		Command: &corev1.SendSessionCommandRequest_DeliverTurn{
			DeliverTurn: &corev1.DeliverTurnCommand{
				Intent: corev1.DeliveryIntent_DELIVERY_INTENT_REPLY,
				Content: &corev1.SubmitTurnCommand{
					Prompt:          "直接查 Timeline 部分",
					IsDecisionReply: true,
				},
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	if rt := a.SnapshotRuntimeState(); rt.GetWaitingForDecision() {
		t.Fatalf("expected waitingForDecision=false right after turn 2 accepted, got %+v", rt)
	}

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          ack2.GetTurnId(),
		ToolCallID:      "tc-ask-prior-1",
		ToolName:        "ask_question",
		InputJSON:       `{"questions":[{"question":"优先查哪一处？"}],"updated":true}`,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallCompleted,
		TurnID:          ack2.GetTurnId(),
		ToolCallID:      "tc-ask-prior-1",
		ToolName:        "ask_question",
		Output:          "直接查 Timeline 部分",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTextDelta,
		TurnID:          ack2.GetTurnId(),
		ItemID:          "reply-2",
		TextDelta:       "收到，开始排查 Timeline 部分。",
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          ack2.GetTurnId(),
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitActorIdle(t, a)

	if rt := a.SnapshotRuntimeState(); rt.GetWaitingForDecision() {
		t.Fatalf("expected waitingForDecision=false after prior ask_question replay in turn 2, got %+v", rt)
	}
}

func TestAskQuestion_ResolveApprovalClearsWaitingForDecisionAndMatchesClaudeOutput(t *testing.T) {
	if !isAskQuestionAnsweredOutput(`User has answered your questions: "优先模块？"="Timeline". You can now continue.`) {
		t.Fatalf("expected Claude Code 'User has answered' output to be recognized as answered")
	}

	// 验证 deriveAskQuestionStateFromMessages：历史未回答末轮保持等待态，已作答末轮归零，历史工具 ID 完整收集。
	unansweredMsgs := []*contracts.StoredMessage{
		{
			TurnID: "turn-1",
			Role:   corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: "tc-ask-1",
					ToolName:   "AskUserQuestion",
				}}},
			},
		},
	}
	priorIDs, waiting, waitTurn := deriveAskQuestionStateFromMessages(unansweredMsgs)
	if len(priorIDs) != 1 || priorIDs[0] != "tc-ask-1" || !waiting || waitTurn != "turn-1" {
		t.Fatalf("unexpected unanswered derivation: prior=%v waiting=%v turn=%q", priorIDs, waiting, waitTurn)
	}

	answeredMsgs := []*contracts.StoredMessage{
		{
			TurnID: "turn-1",
			Role:   corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: "tc-ask-1",
					ToolName:   "AskUserQuestion",
				}}},
				{Block: &corev1.ContentBlock_ToolResult{ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: "tc-ask-1",
					Output:     `User has answered your questions: "优先模块？"="Timeline".`,
				}}},
			},
		},
	}
	priorIDs2, waiting2, waitTurn2 := deriveAskQuestionStateFromMessages(answeredMsgs)
	if len(priorIDs2) != 1 || priorIDs2[0] != "tc-ask-1" || waiting2 || waitTurn2 != "" {
		t.Fatalf("unexpected answered derivation: prior=%v waiting=%v turn=%q", priorIDs2, waiting2, waitTurn2)
	}

	// 端到端验证：阻塞式 AskUserQuestion 审批经 ResolveApproval 后，立即清除 waitingForDecision
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "ask_resolve_clear.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-ask-resolve-clear",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true})
	broker := NewApprovalBroker(store)
	a := NewSessionActor(SessionActorConfig{
		Session:   rec,
		Harness:   h,
		Store:     store,
		Approvals: broker,
	})
	t.Cleanup(func() { _ = a.Close(ctx) })

	ack1, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-block-ask-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "开始排查"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("submit turn 1: %v", err)
	}

	// Claude Code 先发 ToolCallStarted(AskUserQuestion)，再发 ApprovalRequested
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          ack1.GetTurnId(),
		ToolCallID:      "toolu_ask_1",
		ToolName:        "AskUserQuestion",
		InputJSON:       `{"questions":[{"question":"选择方案？"}]}`,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventApprovalRequested,
		TurnID:          ack1.GetTurnId(),
		ApprovalID:      "apr_ask_1",
		ToolCallID:      "toolu_ask_1",
		ToolName:        "AskUserQuestion",
		InputJSON:       `{"questions":[{"question":"选择方案？"}]}`,
		SupportsRewrite: true,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if a.SnapshotRuntimeState().GetWaitingForDecision() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rt := a.SnapshotRuntimeState(); !rt.GetWaitingForDecision() {
		t.Fatalf("expected waitingForDecision=true after AskUserQuestion ApprovalRequested, got %+v", rt)
	}

	// 提交 ResolveApproval 裁决后，waitingForDecision 必须立刻清零
	_, err = a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-resolve-ask-1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId:       "apr_ask_1",
				Decision:         corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
				UpdatedInputJson: `{"answers":{"选择方案？":"方案 A"}}`,
				SelectedValue:    "方案 A",
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("ResolveApproval failed: %v", err)
	}
	if rt := a.SnapshotRuntimeState(); rt.GetWaitingForDecision() {
		t.Fatalf("expected waitingForDecision=false right after ResolveApproval for AskUserQuestion, got %+v", rt)
	}
}

func TestAskQuestion_DeferredNameInToolCallCompletedPreservesWaitingForDecision(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "ask_deferred_name.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-ask-deferred-name",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{})
	a := NewSessionActor(SessionActorConfig{
		Session: rec,
		Harness: h,
		Store:   store,
	})
	t.Cleanup(func() { _ = a.Close(ctx) })

	ack, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-ask-deferred-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "帮我确认方案"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("submit turn: %v", err)
	}

	// 模拟首帧以占位通用名 "other" 到达，完成帧才揭示真实工具名 "ask_question"
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallStarted,
		TurnID:          ack.GetTurnId(),
		ToolCallID:      "tc-deferred-ask-1",
		ToolName:        "other",
		InputJSON:       `{"questions":[{"question":"选择哪个方案？","options":["A","B"]}]}`,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventToolCallCompleted,
		TurnID:          ack.GetTurnId(),
		ToolCallID:      "tc-deferred-ask-1",
		ToolName:        "ask_question",
		Output:          "",
		IsError:         false,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          ack.GetTurnId(),
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}
	waitActorIdle(t, a)

	rt := a.SnapshotRuntimeState()
	if !rt.GetWaitingForDecision() || rt.GetWaitingDecisionTurnId() != ack.GetTurnId() {
		t.Fatalf("expected waitingForDecision=true turn=%q after deferred ask_question name, got %+v", ack.GetTurnId(), rt)
	}

	// 验证落盘消息里的 ToolUse 名称已被同步修正为 ask_question，供冷启动水合正确识别
	msgs, err := store.ListAllActiveMessages(ctx, rec.SessionID)
	if err != nil {
		t.Fatalf("ListAllActiveMessages: %v", err)
	}
	_, derivedWaiting, derivedTurnID := deriveAskQuestionStateFromMessages(msgs)
	if !derivedWaiting || derivedTurnID != ack.GetTurnId() {
		t.Fatalf("expected persisted messages to derive waiting=true turn=%q, got waiting=%v turn=%q", ack.GetTurnId(), derivedWaiting, derivedTurnID)
	}
}
