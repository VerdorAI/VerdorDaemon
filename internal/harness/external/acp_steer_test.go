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

func TestACPSteerHandshake(t *testing.T) {
	for _, tc := range []struct {
		supported, queue     string
		steerHint, queueHint bool
	}{
		{"true", "true", true, true}, {"false", "true", false, true}, {"true", "false", true, false}, {`"true"`, "1", false, false},
	} {
		var resp acp.InitializeResponse
		err := json.Unmarshal([]byte(fmt.Sprintf(`{"protocolVersion":1,"agentInfo":{"name":"@agentclientprotocol/claude-agent-acp","version":"0.108.0"},"_meta":{"steering":{"supported":%s,"method":"session/cancel"}},"agentCapabilities":{"_meta":{"claudeCode":{"promptQueueing":%s}}}}`, tc.supported, tc.queue)), &resp)
		if err != nil {
			t.Fatal(err)
		}
		h := inspectACPSteering("stdio", resp)
		if h.steering != tc.steerHint || h.promptQueueing != tc.queueHint || h.protocol != 1 || h.name != resp.AgentInfo.Name || h.version != "0.108.0" || h.transport != "stdio" || verifiedACPReentrantPrompts[h] {
			t.Fatalf("unexpected negotiation: %+v", h)
		}
	}
}

// 通过 SDK 的真实 JSON-RPC 收发和通知水位验证驱动边界，不作为生产代理的准入证据。
func TestACPSteerPromptGroup(t *testing.T) {
	for _, order := range []string{"unsupported", "main-first", "attached-first"} {
		t.Run(order, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				requests, out := io.Pipe()
				in, responses := io.Pipe()
				defer requests.Close()
				defer responses.Close()
				mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
				conn := acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, out, in)
				newSession := func(id string) *acpSession {
					s := &acpSession{conn: conn, externalSessionID: id, caps: defaultACPCapabilities(false), events: make(chan contracts.CanonicalEvent, 8), pendingApprovals: map[string]*pendingApproval{}}
					mux.sessions[acp.SessionId(id)] = s
					return s
				}
				s, other := newSession("S"), newSession("other")
				s.pendingSystemPrompt = "only A"
				s.caps.SupportsSteer = order != "unsupported"
				dec := json.NewDecoder(requests)
				readPrompt := func(id, text string, blocks int) int {
					t.Helper()
					var req struct {
						ID     int
						Method string
						Params acp.PromptRequest
					}
					if err := dec.Decode(&req); err != nil {
						t.Fatal(err)
					}
					if req.Method != "session/prompt" || string(req.Params.SessionId) != id || len(req.Params.Prompt) != blocks || extractACPContentText(req.Params.Prompt[blocks-1]) != text {
						t.Fatalf("unexpected frame: %+v", req)
					}
					return req.ID
				}
				start := func(target *acpSession, id, text string, blocks int) int {
					t.Helper()
					if _, err := target.StartTurn(ctx, contracts.TurnInput{TurnID: id, Prompt: text}); err != nil {
						t.Fatal(err)
					}
					return readPrompt(target.externalSessionID, text, blocks)
				}
				reply := func(id int) {
					fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", id)
				}
				update := func(text string) {
					fmt.Fprintf(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"%s"}}}}`+"\n", text)
				}
				settled := func(target *acpSession, id string) {
					t.Helper()
					ev := <-target.events
					if ev.Kind != contracts.CanonicalEventTurnSettled || ev.TurnID != id || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
						t.Fatalf("unexpected settlement %+v", ev)
					}
				}
				a := start(s, "T", "A", 2)
				update("running")
				if ev := <-s.events; ev.TurnID != "T" || ev.TextDelta != "running" {
					t.Fatal(ev)
				}
				if order == "unsupported" {
					if err := s.SteerTurn(ctx, "T", "B"); !errors.Is(err, contracts.ErrUnsupported) {
						t.Fatal(err)
					}
					reply(a)
				} else {
					if err := s.SteerTurn(ctx, "old", "B"); !errors.Is(err, contracts.ErrPreconditionFailed) {
						t.Fatal(err)
					}
					client, cancel := context.WithCancel(ctx)
					result := make(chan error, 1)
					go func() { result <- s.SteerTurn(client, "T", "B") }()
					b := readPrompt("S", "B", 1)
					if a == b {
						t.Fatal("reused request id")
					}
					cancel()
					synctest.Wait()
					if len(result) != 0 {
						t.Fatal("caller cancellation affected attached prompt")
					}
					// 同一连接的另一会话必须可独立结算；任何额外 Cancel 帧都会使 readPrompt 失败。
					reply(start(other, "O", "other", 1))
					settled(other, "O")
					fmt.Fprintln(responses, `{"jsonrpc":"2.0","id":101,"method":"session/request_permission","params":{"sessionId":"S","toolCall":{"toolCallId":"tool"},"options":[]}}`)
					ev := <-s.events
					if ev.Kind != contracts.CanonicalEventApprovalRequested || ev.TurnID != "T" || ev.ToolCallID != "tool" {
						t.Fatal(ev)
					}
					s.cancelAllPendingApprovals()
					var approval struct{ ID int }
					if err := dec.Decode(&approval); err != nil || approval.ID != 101 {
						t.Fatalf("approval response: %+v %v", approval, err)
					}
					first, last := a, b
					if order == "attached-first" {
						first, last = b, a
					}
					reply(first)
					synctest.Wait()
					if len(s.events) != 0 {
						t.Fatal("settled before both responses")
					}
					if order == "main-first" {
						if err := s.SteerTurn(ctx, "T", "late"); !errors.Is(err, contracts.ErrPreconditionFailed) {
							t.Fatal(err)
						}
					}
					update("tail")
					reply(last)
					if err := <-result; err != nil {
						t.Fatal(err)
					}
					if ev := <-s.events; ev.TurnID != "T" || ev.TextDelta != "tail" {
						t.Fatalf("undrained notification: %+v", ev)
					}
				}
				settled(s, "T")
				reply(start(s, "T2", "C", 1))
				settled(s, "T2")
			})
		})
	}
}
