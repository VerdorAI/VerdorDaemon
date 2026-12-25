//go:build unix

package daemon

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func waitForTurnSettled(
	t *testing.T,
	recvCh <-chan *corev1.SessionServerFrame,
	wantTurnID string,
) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case frame := <-recvCh:
			if frame.GetTurnSettled() != nil && (wantTurnID == "" || frame.GetTurnId() == wantTurnID) {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for TurnSettled (turnID=%q)", wantTurnID)
		}
	}
}

func waitForRuntimeState(
	t *testing.T,
	recvCh <-chan *corev1.SessionServerFrame,
	match func(*corev1.SessionRuntimeState) bool,
	desc string,
) *corev1.SessionRuntimeState {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case frame := <-recvCh:
			if rsc := frame.GetRuntimeStateChanged(); rsc != nil && rsc.GetRuntimeState() != nil {
				if match(rsc.GetRuntimeState()) {
					return rsc.GetRuntimeState()
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for RuntimeStateChanged: %s", desc)
		}
	}
}

func TestSessionActorPromptSuggestionLifecycle(t *testing.T) {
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
		DaemonEpoch:       "epoch-suggest-1",
		HeartbeatInterval: 30 * time.Second,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(context.Background(), &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(withClient(context.Background(), "desktop", "client-1"))
	defer watchCancel()
	stream := newFakeSessionStream(watchCtx, false)
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, stream)
	}()

	// 等待 WatchAttached
	select {
	case f := <-stream.recvCh:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached, got %+v", f)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	// 1. 提交第 1 轮并正常结算
	ack1, err := pool.SendSessionCommand(withClient(context.Background(), "desktop", "client-1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "先分析当前代码"},
		},
	})
	if err != nil || ack1.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 1 failed: ack=%+v err=%v", ack1, err)
	}
	turn1ID := ack1.GetTurnId()
	if turn1ID == "" {
		t.Fatal("expected non-empty turn1ID")
	}

	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     turn1ID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitForTurnSettled(t, stream.recvCh, turn1ID)

	// 2. 引擎异步推送主会话原生预测 -> 清洗控制符与 Tab 后广播并同步到 GetSessionSnapshot
	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: "  跑一下\t单元测试\x00并验证构建  ",
	}
	stWithSuggestion := waitForRuntimeState(t, stream.recvCh, func(st *corev1.SessionRuntimeState) bool {
		return st.GetPromptSuggestion() == "跑一下 单元测试并验证构建"
	}, "turn 1 prompt suggestion")
	if stWithSuggestion.GetPromptSuggestionTurnId() != turn1ID {
		t.Fatalf("promptSuggestionTurnId=%q, want %q", stWithSuggestion.GetPromptSuggestionTurnId(), turn1ID)
	}

	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if got := snap.GetRuntimeState().GetPromptSuggestion(); got != "跑一下 单元测试并验证构建" {
		t.Fatalf("snapshot promptSuggestion=%q, want normalized suggestion", got)
	}
	if got := snap.GetRuntimeState().GetPromptSuggestionTurnId(); got != turn1ID {
		t.Fatalf("snapshot promptSuggestionTurnId=%q, want %q", got, turn1ID)
	}

	// 3. 子代理预测应静默忽略，不覆盖主会话预测
	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		SubagentID:       "sub-agent-1",
		PromptSuggestion: "子代理越权预测",
	}

	// 4. 提交第 2 轮 -> 立即清空旧预测并广播
	ack2, err := pool.SendSessionCommand(withClient(context.Background(), "desktop", "client-1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-turn-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "跑一下单元测试并验证构建"},
		},
	})
	if err != nil || ack2.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn 2 failed: ack=%+v err=%v", ack2, err)
	}
	turn2ID := ack2.GetTurnId()

	waitForRuntimeState(t, stream.recvCh, func(st *corev1.SessionRuntimeState) bool {
		return st.GetActiveTurnId() == turn2ID &&
			st.GetPromptSuggestion() == "" &&
			st.GetPromptSuggestionTurnId() == ""
	}, "turn 2 submit clears suggestion")

	// 5. 第 2 轮运行期间若收到上一轮迟到的预测（无 TurnID 或旧 turn1ID），必须直接丢弃
	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		TurnID:           turn1ID,
		PromptSuggestion: "上一轮迟到的旧预测",
	}
	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: "无 TurnID 的迟到预测",
	}

	// 结算第 2 轮并随后验证快照里仍不含迟到预测
	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     turn2ID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitForTurnSettled(t, stream.recvCh, turn2ID)
	snapAfterTurn2, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot after turn 2: %v", err)
	}
	if got := snapAfterTurn2.GetRuntimeState().GetPromptSuggestion(); got != "" {
		t.Fatalf("expected late suggestions during turn 2 to be dropped, got %q", got)
	}

	// 6. 超过 400 字符上限的预测会被安全截断，随后收到引擎空串清空
	longText := strings.Repeat("测", maxPromptSuggestionRunes+50)
	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: longText,
	}
	stTrunc := waitForRuntimeState(t, stream.recvCh, func(st *corev1.SessionRuntimeState) bool {
		return st.GetPromptSuggestion() != ""
	}, "truncated long suggestion")
	if gotLen := len([]rune(stTrunc.GetPromptSuggestion())); gotLen != maxPromptSuggestionRunes {
		t.Fatalf("truncated rune count=%d, want %d", gotLen, maxPromptSuggestionRunes)
	}

	hSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: "",
	}
	waitForRuntimeState(t, stream.recvCh, func(st *corev1.SessionRuntimeState) bool {
		return st.GetPromptSuggestion() == "" && st.GetPromptSuggestionTurnId() == ""
	}, "explicit empty suggestion clears state")
}
