//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestBug0204_AskQuestionHeuristicsAndToolNames(t *testing.T) {
	// N1: 正常待答提示（含「等待用户回答」与待答占位）绝不得误判为已作答。
	pendingOutputs := []string{
		"",
		"已向用户发起提问，请等待用户回答",
		"等待用户回答中",
		`{"status":"pending","answers":{}}`,
		`{"questions":[{"question":"选择目标"}],"answers":null}`,
		"Answer: pending",
		"Answers: null",
		`{"selected_value":null}`,
		"Waiting for user's answer: do not proceed",
	}
	for _, out := range pendingOutputs {
		if isAskQuestionAnsweredOutput(out) {
			t.Fatalf("expected pending output %q NOT to be treated as answered", out)
		}
	}

	answeredOutputs := []string{
		"User answered: Desktop",
		"user has answered the questions",
		"用户已回答：方案 A",
		"已选择：立即构建",
		"A1: Desktop",
		"Answer: Desktop",
		`{"selected_value":"Desktop"}`,
		`{"answers":{"是否继续部署？":"继续"}}`,
	}
	for _, out := range answeredOutputs {
		if !isAskQuestionAnsweredOutput(out) {
			t.Fatalf("expected answered output %q to be recognized as answered", out)
		}
	}

	// N3: 对齐前端的 __ / : / . / / 命名空间尾部剥离。
	for _, name := range []string{
		"ask_question",
		"AskUserQuestion",
		"mcp__verdor__ask_question",
		"server/ask_question",
		"tools.ask_user_question",
		"ns:request_user_input",
	} {
		if !isAskQuestionToolName(name) {
			t.Fatalf("expected %q to be recognized as ask question tool", name)
		}
	}
}

func TestBug0204_ParallelEarlierToolAndPlanToolPreserveWaitingForDecision(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0204_parallel.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0204-parallel",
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

	ack, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-parallel-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "帮我确认方案"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	turnID := ack.GetTurnId()

	// 1) 早于提问启动的并行只读工具 read_file 先开始；
	// 2) 随后 ask_question 启动并以含「等待用户回答」输出完成；
	// 3) 伴生计划工具 update_steps 启动并完成；
	// 4) 早先启动的 read_file 晚于 ask_question 完成。
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallStarted, TurnID: turnID,
		ToolCallID: "tc-read-early", ToolName: "read_file", InputJSON: `{"path":"README.md"}`,
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallStarted, TurnID: turnID,
		ToolCallID: "tc-ask-1", ToolName: "ask_question",
		InputJSON: `{"questions":[{"question":"选择方案？","options":["A","B"]}]}`,
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallCompleted, TurnID: turnID,
		ToolCallID: "tc-ask-1", ToolName: "ask_question", Output: "已向用户发起提问，请等待用户回答",
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallStarted, TurnID: turnID,
		ToolCallID: "tc-plan-1", ToolName: "update_steps", InputJSON: `{"steps":[{"title":"等待确认","status":"in_progress"}]}`,
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallCompleted, TurnID: turnID,
		ToolCallID: "tc-plan-1", ToolName: "update_steps", Output: "ok",
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallCompleted, TurnID: turnID,
		ToolCallID: "tc-read-early", ToolName: "read_file", Output: "content",
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventTurnSettled, TurnID: turnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitActorIdle(t, a)

	rt := a.SnapshotRuntimeState()
	if !rt.GetWaitingForDecision() || rt.GetWaitingDecisionTurnId() != turnID {
		t.Fatalf("expected waitingForDecision=true turn=%q after parallel+plan tools, got waiting=%v turn=%q",
			turnID, rt.GetWaitingForDecision(), rt.GetWaitingDecisionTurnId())
	}
	if rt.GetForegroundPhase() != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_DECISION {
		t.Fatalf("expected WAITING_DECISION phase, got %v", rt.GetForegroundPhase())
	}
}

func TestBug0204_LateAskBackfillAfterTurnSettledPersistsAndArmsWaiting(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0204_late_backfill.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0204-late-backfill",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{})
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(ctx) })

	ack, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-late-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "开始分析"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	turnID := ack.GetTurnId()

	// 先以占位名 other + 空入参 {} 完成并立刻 TurnSettled（触发 finalize 清空 acc.blocks 但保留 acc.finished）。
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallStarted, TurnID: turnID,
		ToolCallID: "tc-late-ask", ToolName: "other", InputJSON: `{}`,
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallCompleted, TurnID: turnID,
		ToolCallID: "tc-late-ask", ToolName: "other", Output: "",
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventTurnSettled, TurnID: turnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitActorIdle(t, a)
	if a.SnapshotRuntimeState().GetWaitingForDecision() {
		t.Fatalf("expected waitingForDecision=false before late backfill")
	}

	// TurnSettled 后迟到的完整 ask_question 富化帧抵达。
	richJSON := `{"questions":[{"question":"确认部署目标？","options":["Staging","Prod"]}]}`
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallStarted, TurnID: "",
		ToolCallID: "tc-late-ask", ToolName: "ask_question", InputJSON: richJSON,
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !a.SnapshotRuntimeState().GetWaitingForDecision() {
		time.Sleep(10 * time.Millisecond)
	}
	rt := a.SnapshotRuntimeState()
	if !rt.GetWaitingForDecision() || rt.GetWaitingDecisionTurnId() != turnID {
		t.Fatalf("expected late post-settle backfill to arm waitingForDecision=true turn=%q, got waiting=%v turn=%q",
			turnID, rt.GetWaitingForDecision(), rt.GetWaitingDecisionTurnId())
	}

	// 验证 SQLite 已原位回填落盘消息，冷重载不丢失真实工具名与题目入参。
	msgs, err := store.ListAllActiveMessages(ctx, rec.SessionID)
	if err != nil {
		t.Fatalf("ListAllActiveMessages: %v", err)
	}
	var foundUpgraded bool
	for _, m := range msgs {
		for _, blk := range m.Blocks {
			if tu := blk.GetToolUse(); tu != nil && tu.GetToolCallId() == "tc-late-ask" {
				if tu.GetToolName() == "ask_question" && tu.GetInputJson() == richJSON {
					foundUpgraded = true
				}
			}
		}
	}
	if !foundUpgraded {
		t.Fatalf("expected persisted ToolUse to be upgraded to ask_question with rich questions JSON")
	}
}

func TestBug0204_WatchSessionAfterSeqZeroReplaysInitialWindow(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0204_watch_zero.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0204-watch-zero",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	h := newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{})
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(ctx) })

	// 模拟新建会话在 WatchSession(after_seq=0) 抵达之前已落库 seq=1..k 并触发 ask_question。
	ack, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-watch-zero",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "你好"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	turnID := ack.GetTurnId()
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallStarted, TurnID: turnID,
		ToolCallID: "tc-first-ask", ToolName: "ask_question",
		InputJSON: `{"questions":[{"question":"确认开始？","options":["是","否"]}]}`,
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventToolCallCompleted, TurnID: turnID,
		ToolCallID: "tc-first-ask", ToolName: "ask_question", Output: "",
	}
	h.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventTurnSettled, TurnID: turnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitActorIdle(t, a)

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	framesCh := make(chan *corev1.SessionServerFrame, 32)
	stream := &mockWatchServer{ctx: watchCtx, ch: framesCh}
	go func() {
		_ = a.WatchSession(0, stream)
		close(framesCh)
	}()

	var (
		attached    *corev1.WatchAttachedEvent
		sawAskFrame bool
		replayedCnt int
	)
	deadline := time.After(2 * time.Second)
	for !sawAskFrame {
		select {
		case f, ok := <-framesCh:
			if !ok {
				t.Fatal("stream closed before receiving replayed ask_question frame")
			}
			if wa := f.GetWatchAttached(); wa != nil {
				attached = wa
			}
			if f.GetSeq() > 0 {
				replayedCnt++
			}
			if tc := f.GetToolCallStarted(); tc != nil && tc.GetToolCallId() == "tc-first-ask" {
				sawAskFrame = true
			}
		case <-deadline:
			t.Fatalf("timeout waiting for replayed ask_question frame (attached=%+v, replayed=%d)", attached, replayedCnt)
		}
	}
	if attached == nil || attached.GetReplayFromSeq() != 1 {
		t.Fatalf("expected WatchAttached.ReplayFromSeq=1, got %+v", attached)
	}
}

func TestBug0204_ColdSnapshotRestoresWaitingAcrossTrailingFailedTurn(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0204_cold_snap.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0204-cold-snap",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_FAILED,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 2000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// Turn 1：助手发起非阻塞 ask_question 且未作答；Turn 2：用户发送失败孤儿轮次（仅有 USER 消息无助手块）。
	_, err = store.AppendEventTx(ctx, rec.SessionID, nil, &contracts.StoredMessage{
		MessageID: "msg-t1-user", TurnID: "turn-1", Role: corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "请开始"}}}},
	}, nil)
	if err != nil {
		t.Fatalf("append msg-t1-user: %v", err)
	}
	_, err = store.AppendEventTx(ctx, rec.SessionID, nil, &contracts.StoredMessage{
		MessageID: "msg-t1-asst", TurnID: "turn-1", Role: corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks: []*corev1.ContentBlock{
			{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
				ToolCallId: "tc-cold-ask", ToolName: "ask_question",
				InputJson: `{"questions":[{"question":"是否继续？","options":["继续","取消"]}]}`,
			}}},
			{Block: &corev1.ContentBlock_ToolResult{ToolResult: &corev1.ToolResultContentBlock{
				ToolCallId: "tc-cold-ask", ToolName: "ask_question", Output: "等待用户回答",
			}}},
			{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{
				ToolCallId: "tc-cold-plan", ToolName: "update_steps", InputJson: `{"steps":[]}`,
			}}},
		},
	}, nil)
	if err != nil {
		t.Fatalf("append msg-t1-asst: %v", err)
	}
	_, err = store.AppendEventTx(ctx, rec.SessionID, nil, &contracts.StoredMessage{
		MessageID: "msg-t2-failed-user", TurnID: "turn-2-failed", Role: corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "附带截图"}}}},
	}, nil)
	if err != nil {
		t.Fatalf("append msg-t2-failed-user: %v", err)
	}

	// 冷池（activeActor == nil）调用 GetSessionSnapshot，必须还原 turn-1 的决策等待态。
	pool := NewDaemonCorePool(CorePoolConfig{Store: store})
	t.Cleanup(func() { _ = pool.Close(ctx) })

	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: rec.SessionID})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	rt := snap.GetRuntimeState()
	if !rt.GetWaitingForDecision() || rt.GetWaitingDecisionTurnId() != "turn-1" {
		t.Fatalf("expected cold snapshot waitingForDecision=true turn=turn-1, got waiting=%v turn=%q",
			rt.GetWaitingForDecision(), rt.GetWaitingDecisionTurnId())
	}
	if rt.GetForegroundPhase() != corev1.SessionForegroundPhase_SESSION_FOREGROUND_PHASE_WAITING_DECISION {
		t.Fatalf("expected cold snapshot WAITING_DECISION phase, got %v", rt.GetForegroundPhase())
	}
	if !snap.GetSession().GetWaitingForDecision() {
		t.Fatalf("expected cold snapshot session summary waitingForDecision=true")
	}
}
