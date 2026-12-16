package external

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
)

func TestAntigravitySteerHandshake(t *testing.T) {
	const handshake = `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"1.5.32"},"agentCapabilities":{"_meta":{"antigravity":{"turnUsage":true}}}}`
	for _, raw := range []string{handshake, strings.Replace(handshake, "1.5.32", "1.5.33", 1), strings.Replace(handshake, "true", "false", 1), strings.Replace(handshake, "Antigravity", "Other", 1)} {
		var resp acp.InitializeResponse
		if err := json.Unmarshal([]byte(raw), &resp); err != nil {
			t.Fatal(err)
		}
		if supportsACPSteering(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, resp) != (raw == handshake) || supportsACPSteering(corev1.HarnessKind_HARNESS_KIND_ACP, resp) {
			t.Fatalf("unexpected ACP steer negotiation: %s", raw)
		}
	}
}

func TestAntigravitySteerHandoff(t *testing.T) {
	for _, terminal := range []string{"success", "cancelled", "missing-usage", "rejected"} {
		t.Run(terminal, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				requests, out := io.Pipe()
				in, responses := io.Pipe()
				defer requests.Close()
				defer responses.Close()
				mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
				s := &acpSession{conn: acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, out, in), externalSessionID: "S", kind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, caps: defaultACPCapabilities(false), events: make(chan contracts.CanonicalEvent, 16)}
				s.caps.SupportsSteer = true
				mux.sessions["S"] = s
				dec := json.NewDecoder(requests)
				readPrompt := func() int {
					t.Helper()
					var req struct {
						ID     int
						Method string
						Params acp.PromptRequest
					}
					if err := dec.Decode(&req); err != nil || req.Method != "session/prompt" || req.Params.SessionId != "S" {
						t.Fatalf("expected same-session prompt, got %+v %v", req, err)
					}
					return req.ID
				}
				ctx := context.Background()
				if _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "T", Prompt: "A"}); err != nil {
					t.Fatal(err)
				}
				current := readPrompt()
				for _, id := range []string{"B", "C"} {
					ack := make(chan error, 1)
					go func() { ack <- s.SteerTurnWithID(ctx, "T", id, id) }()
					if id == "B" {
						fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"running"}}}}`)
						if ev := <-s.events; ev.TextDelta != "running" {
							t.Fatal(ev)
						}
					}
					next := readPrompt()
					if terminal == "rejected" {
						fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32602,"message":"rejected"}}`+"\n", next)
						if err := <-ack; err == nil {
							t.Fatal("rejection accepted")
						}
						break
					}
					fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", current)
					if err := <-ack; err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					if len(s.events) != 0 {
						t.Fatal("handoff is not consumption or settlement")
					}
					current = next
				}
				result := `{"stopReason":"end_turn","usage":{"inputTokens":8,"outputTokens":4,"totalTokens":12}}`
				if terminal == "cancelled" {
					result = `{"stopReason":"cancelled"}`
				}
				if terminal == "missing-usage" {
					result = `{"stopReason":"end_turn"}`
				}
				fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":%s}`+"\n", current, result)
				var consumed []string
				for ev := range s.events {
					if ev.Kind == contracts.CanonicalEventSteerConsumed {
						consumed = append(consumed, ev.ItemID)
					}
					if ev.Kind == contracts.CanonicalEventTurnSettled {
						if (terminal == "success" && (strings.Join(consumed, "") != "BC" || ev.Usage == nil)) || (terminal != "success" && len(consumed) > 0) {
							t.Fatalf("unexpected settlement %+v %v", ev, consumed)
						}
						if (terminal == "cancelled") != (ev.TurnStatus == corev1.TurnStatus_TURN_STATUS_ABORTED) {
							t.Fatal(ev)
						}
						break
					}
				}
			})
		})
	}
}

// 显式启用才会在独立临时工作区发起真实模型请求，避免普通测试消耗配额。
func TestAntigravitySteerReal(t *testing.T) {
	if os.Getenv("VERDOR_TEST_REAL_AGY_STEER") != "1" {
		t.Skip("requires authenticated agy 1.5.32")
	}
	bin, err := exec.LookPath("agy")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	work := t.TempDir()
	s, err := OpenACPSession(ctx, ACPLaunchConfig{Kind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, Command: bin, Args: []string{"acp", "--stdio", "--disable-telemetry", "--gemini-dir", t.TempDir(), "--include-default-customizations=false"}, SessionID: "test-agy-steer", WorkspaceRoot: work, EffectiveCWD: work}, harness.DriverDeps{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if !delivery.SupportsNonInterruptingSteer(s) {
		t.Fatal("unsupported handshake")
	}
	_, err = s.StartTurn(ctx, contracts.TurnInput{TurnID: "T", Prompt: "Write the numbers 1 through 80 in English, in order, one per line. No tools or commentary. Finish with END_OF_ORIGINAL."})
	if err != nil {
		t.Fatal(err)
	}
	var text strings.Builder
	var sent, consumed bool
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case ev, ok := <-s.Events():
			if !ok {
				t.Fatal("session closed")
			}
			switch ev.Kind {
			case contracts.CanonicalEventTextDelta:
				text.WriteString(ev.TextDelta)
				if !sent {
					sent = true
					if err := s.(delivery.TurnSteererWithID).SteerTurnWithID(ctx, "T", "B", "After the original answer, output only MIDPOINT, nothing else. No tools."); err != nil {
						t.Fatal(err)
					}
				}
			case contracts.CanonicalEventSteerConsumed:
				if ev.ItemID != "B" || consumed || ev.TurnID != "T" {
					t.Fatal("unexpected steer event")
				}
				consumed = true
			case contracts.CanonicalEventTurnSettled:
				a, b := strings.Index(text.String(), "END_OF_ORIGINAL"), strings.Index(text.String(), "MIDPOINT")
				t.Logf("status=%v, original end=%d, inserted answer=%d, consumed=%v", ev.TurnStatus, a, b, consumed)
				if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || !consumed || a < 0 || b <= a {
					t.Fatal("incomplete original or missing steer")
				}
				return
			}
		}
	}
}
