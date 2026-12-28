package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func newTestAgyHandoffSession(out io.Writer, in io.Reader) (*acpSession, *acpMuxConnection) {
	mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
	s := &acpSession{
		conn:              acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, out, in),
		externalSessionID: "S-handoff",
		kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		agyTurnUsage:      true,
		caps:              defaultACPCapabilities(false),
		events:            make(chan contracts.CanonicalEvent, 64),
		pendingApprovals:  map[string]*pendingApproval{},
		agySubagents:      &agySubagentTracker{},
	}
	s.caps.SupportsSteer = true
	mux.sessions["S-handoff"] = s
	return s, mux
}

func readACPPromptRequest(t *testing.T, dec *json.Decoder) (int, string) {
	t.Helper()
	var req struct {
		ID     int
		Method string
		Params acp.PromptRequest
	}
	if err := dec.Decode(&req); err != nil || req.Method != "session/prompt" || req.Params.SessionId != "S-handoff" {
		t.Fatalf("expected same-session prompt, got %+v %v", req, err)
	}
	var text string
	for _, blk := range req.Params.Prompt {
		if blk.Text != nil {
			text += blk.Text.Text
		}
	}
	return req.ID, text
}

func TestAntigravityAsyncWaitTurnHandoffPreservesSubagentsAndChains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests, out := io.Pipe()
		in, responses := io.Pipe()
		defer requests.Close()
		defer responses.Close()

		s, _ := newTestAgyHandoffSession(out, in)
		dec := json.NewDecoder(requests)

		ctx := context.Background()
		if _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-1", Prompt: "spawn child"}); err != nil {
			t.Fatal(err)
		}
		p1ID, _ := readACPPromptRequest(t, dec)

		// Turn 1 输出正文并激活一个异步子代理，进入 WAITING_ASYNC
		fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S-handoff","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"子代理已派出"}}}}`)
		if ev := <-s.events; ev.TurnID != "turn-1" || ev.TextDelta != "子代理已派出" {
			t.Fatalf("unexpected turn-1 delta: %+v", ev)
		}
		s.mu.Lock()
		_ = s.agySubagents.onToolStartLocked("tc-sub-1", "invoke_subagent", "", `{"Role":"Auditor"}`, 1000)
		s.mu.Unlock()

		if !s.CanHandoffAsyncWaitTurn("turn-1") {
			t.Fatal("expected CanHandoffAsyncWaitTurn(turn-1) == true")
		}

		// 1. 热交接至 Turn 2（不等待子代理结束）
		hoDone := make(chan struct {
			res contracts.TurnHandoffResult
			err error
		}, 1)
		go func() {
			res, err := s.HandoffAsyncWaitTurn(ctx, "turn-1", contracts.TurnInput{
				TurnID: "turn-2",
				Prompt: "先回答一下 1+1",
			})
			hoDone <- struct {
				res contracts.TurnHandoffResult
				err error
			}{res: res, err: err}
		}()

		p2ID, p2Text := readACPPromptRequest(t, dec)
		if p2Text != "先回答一下 1+1" {
			t.Fatalf("unexpected prompt2 text: %q", p2Text)
		}
		fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":100,"outputTokens":20,"totalTokens":120}}}`+"\n", p1ID)

		ho := <-hoDone
		if ho.err != nil {
			t.Fatalf("HandoffAsyncWaitTurn failed: %v", ho.err)
		}
		if ho.res.Handle.TurnID != "turn-2" || ho.res.PrevTurnID != "turn-1" {
			t.Fatalf("unexpected handoff result: %+v", ho.res)
		}
		if ho.res.PrevTurnUsage == nil || ho.res.PrevTurnUsage.InputTokens != 100 || ho.res.PrevTurnUsage.OutputTokens != 20 {
			t.Fatalf("expected prev turn usage preserved, got %+v", ho.res.PrevTurnUsage)
		}

		// 校验：热交接保留仍在后台运行的子代理并标记为 Inherited
		s.mu.Lock()
		activeSub := s.agySubagents.active["agy-subagent:tc-sub-1"]
		curActiveTurn := s.activeTurn
		s.mu.Unlock()
		if activeSub == nil || !activeSub.Inherited {
			t.Fatalf("expected active inherited agy subagent preserved across handoff, got %+v", activeSub)
		}
		if curActiveTurn == nil || curActiveTurn.id != "turn-2" {
			t.Fatalf("expected s.activeTurn swapped to turn-2, got %+v", curActiveTurn)
		}

		// 校验：Prompt 2 后续输出精确归属 turn-2
		fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S-handoff","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"等于 2"}}}}`)
		if ev := <-s.events; ev.TurnID != "turn-2" || ev.TextDelta != "等于 2" {
			t.Fatalf("expected turn-2 text delta, got %+v", ev)
		}

		// 2. 交接前对端拒单回滚校验（Prompt 3 被 -32602 拒绝，turn-2 完好无损）
		rejDone := make(chan error, 1)
		go func() {
			_, err := s.HandoffAsyncWaitTurn(ctx, "turn-2", contracts.TurnInput{
				TurnID: "turn-3",
				Prompt: "bad prompt",
			})
			rejDone <- err
		}()
		p3ID, _ := readACPPromptRequest(t, dec)
		fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32602,"message":"invalid params"}}`+"\n", p3ID)
		if err := <-rejDone; !errors.Is(err, contracts.ErrPreconditionFailed) {
			t.Fatalf("expected ErrPreconditionFailed on pre-handoff rejection, got %v", err)
		}

		// 3. Q-05：Turn 2 正常完成（COMPLETED）时，无真实完成证据的继承子代理绝不被伪造 idle/end_turn，继续存活！
		fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":40,"outputTokens":10,"totalTokens":50}}}`+"\n", p2ID)
		var settledTurn2 bool
		for !settledTurn2 {
			ev := <-s.events
			if ev.Kind == contracts.CanonicalEventSubagentUpdated && ev.SubagentID == "agy-subagent:tc-sub-1" && ev.SubagentState == "idle" {
				t.Fatalf("Q-05 violation: inherited active subagent must NOT be force-settled on Turn 2 COMPLETED")
			}
			if ev.Kind == contracts.CanonicalEventTurnSettled {
				if ev.TurnID != "turn-2" || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatalf("unexpected final settlement: %+v", ev)
				}
				settledTurn2 = true
			}
		}
		s.mu.Lock()
		stillAlive := s.agySubagents.active["agy-subagent:tc-sub-1"] != nil
		s.mu.Unlock()
		if !stillAlive {
			t.Fatal("expected inherited subagent to remain active after Turn 2 COMPLETED")
		}
	})
}

// TestAntigravityAsyncWaitTurnHandoffFirstFrameBarrierAndLateTimeoutConvergence 验证：
//   - Q-03：Prompt 2 抢跑首帧若早于 Prompt 1 end_turn 到达，必须经屏障缓存并标定为 turn-2，严禁错标 turn-1；
//   - Q-01：Prompt 2 发出后调用方 ctx 先取消时，返回 AsyncWaitHandoffInFlightError 且不取消底层 Prompt，
//     待旧 Prompt 随后返回 end_turn 时通过 WaitCh 无损收敛，绝不分裂状态。
func TestAntigravityAsyncWaitTurnHandoffFirstFrameBarrierAndLateTimeoutConvergence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests, out := io.Pipe()
		in, responses := io.Pipe()
		defer requests.Close()
		defer responses.Close()

		s, _ := newTestAgyHandoffSession(out, in)
		dec := json.NewDecoder(requests)
		ctx := context.Background()

		if _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-1", Prompt: "start"}); err != nil {
			t.Fatal(err)
		}
		p1ID, _ := readACPPromptRequest(t, dec)
		fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S-handoff","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ready"}}}}`)
		if ev := <-s.events; ev.TurnID != "turn-1" {
			t.Fatalf("expected turn-1 ready event, got %+v", ev)
		}

		// 1. Q-03：发起热交接至 turn-2，并在 p1 返回 end_turn 之前注入 Prompt 2 抢跑首帧
		ho2Done := make(chan error, 1)
		go func() {
			_, err := s.HandoffAsyncWaitTurn(ctx, "turn-1", contracts.TurnInput{
				TurnID: "turn-2",
				Prompt: "second",
			})
			ho2Done <- err
		}()
		p2ID, _ := readACPPromptRequest(t, dec)

		// 在 Prompt 1 返回前注入抢跑首帧
		fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S-handoff","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"抢跑首帧"}}}}`)
		synctest.Wait()

		// 此时尚未返回 p1，s.events 中不应提前出现错标为 turn-1 的抢跑首帧
		select {
		case unexpected := <-s.events:
			t.Fatalf("Q-03 violation: pre-handoff frame leaked before barrier release: %+v", unexpected)
		default:
		}

		// 现在 p1 返回 end_turn 完成交接 -> 屏障释放，抢跑首帧必须归属 turn-2！
		fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", p1ID)
		if err := <-ho2Done; err != nil {
			t.Fatalf("handoff to turn-2 failed: %v", err)
		}
		firstFrame := <-s.events
		if firstFrame.TurnID != "turn-2" || firstFrame.TextDelta != "抢跑首帧" {
			t.Fatalf("expected buffered first frame stamped as turn-2, got %+v", firstFrame)
		}

		// 2. Q-01：发起热交接至 turn-3，在 p2 返回前取消调用方 ctx -> 必须返回 AsyncWaitHandoffInFlightError 且后台收敛
		shortCtx, cancelShort := context.WithCancel(ctx)
		ho3ErrCh := make(chan error, 1)
		go func() {
			_, err := s.HandoffAsyncWaitTurn(shortCtx, "turn-2", contracts.TurnInput{
				TurnID: "turn-3",
				Prompt: "third",
			})
			ho3ErrCh <- err
		}()
		p3ID, _ := readACPPromptRequest(t, dec)

		// 客户端超时/取消
		cancelShort()
		err := <-ho3ErrCh
		var inFlight *contracts.AsyncWaitHandoffInFlightError
		if !errors.As(err, &inFlight) || inFlight == nil || inFlight.WaitCh == nil {
			t.Fatalf("expected AsyncWaitHandoffInFlightError on post-send cancel, got %v", err)
		}

		// 随后 p2 延迟返回 end_turn -> 后台 WaitCh 必须成功收敛，且 activeTurn 切至 turn-3
		fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", p2ID)
		late := <-inFlight.WaitCh
		if late.Err != nil || late.Result.Handle.TurnID != "turn-3" || late.Result.PrevTurnID != "turn-2" {
			t.Fatalf("expected late handoff convergence to turn-3, got %+v", late)
		}

		// 确认 turn-3 后续可正常产出事件并结算（未因 shortCtx 取消而被误杀）
		fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S-handoff","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"第三轮正文"}}}}`)
		if ev := <-s.events; ev.TurnID != "turn-3" || ev.TextDelta != "第三轮正文" {
			t.Fatalf("expected turn-3 text after late convergence, got %+v", ev)
		}
		fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", p3ID)
		for {
			ev := <-s.events
			if ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == "turn-3" {
				break
			}
		}
	})
}
