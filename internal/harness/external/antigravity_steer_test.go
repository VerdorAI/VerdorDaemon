package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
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
	tests := []struct {
		name          string
		raw           string
		kind          corev1.HarnessKind
		wantSteer     bool
		wantTurnUsage bool
	}{
		{
			name:          "agy-1.5.15-min-supported-without-turnUsage",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"1.5.15"},"agentCapabilities":{}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     true,
			wantTurnUsage: false,
		},
		{
			name:          "agy-1.5.32-with-turnUsage",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"1.5.32"},"agentCapabilities":{"_meta":{"antigravity":{"turnUsage":true}}}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     true,
			wantTurnUsage: true,
		},
		{
			name:          "agy-1.6.0-with-turnUsage",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"1.6.0"},"agentCapabilities":{"_meta":{"antigravity":{"tier":true,"turnUsage":true}}}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     true,
			wantTurnUsage: true,
		},
		{
			name:          "agy-1.6.1-rc-supported",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"v1.6.1-rc.1+build.9"},"agentCapabilities":{"_meta":{"antigravity":{"turnUsage":true}}}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     true,
			wantTurnUsage: true,
		},
		{
			name:          "agy-1.5.14-too-old",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"1.5.14"},"agentCapabilities":{"_meta":{"antigravity":{"turnUsage":false}}}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     false,
			wantTurnUsage: false,
		},
		{
			name:          "agy-1.5.15-prerelease-below-floor",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"1.5.15-beta.1"},"agentCapabilities":{}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     false,
			wantTurnUsage: false,
		},
		{
			name:          "agy-invalid-version",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"dev"},"agentCapabilities":{}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     false,
			wantTurnUsage: false,
		},
		{
			name:          "other-server-name-rejected",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Other ACP Server","version":"1.6.0"},"agentCapabilities":{"_meta":{"antigravity":{"turnUsage":true}}}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     false,
			wantTurnUsage: true,
		},
		{
			name:          "generic-acp-kind-never-inherits-agy",
			raw:           `{"protocolVersion":1,"agentInfo":{"name":"Antigravity ACP Server","version":"1.6.0"},"agentCapabilities":{"_meta":{"antigravity":{"turnUsage":true}}}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ACP,
			wantSteer:     false,
			wantTurnUsage: true,
		},
		{
			name:          "protocol-v2-not-enabled-on-v1-chain",
			raw:           `{"protocolVersion":2,"agentInfo":{"name":"Antigravity ACP Server","version":"1.6.0"},"agentCapabilities":{"_meta":{"antigravity":{"turnUsage":true}}}}`,
			kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			wantSteer:     false,
			wantTurnUsage: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var resp acp.InitializeResponse
			if err := json.Unmarshal([]byte(tc.raw), &resp); err != nil {
				t.Fatal(err)
			}
			if got := supportsACPSteering(tc.kind, resp); got != tc.wantSteer {
				t.Fatalf("supportsACPSteering() = %v, want %v", got, tc.wantSteer)
			}
			if got := hasAgyTurnUsageCapability(resp); got != tc.wantTurnUsage {
				t.Fatalf("hasAgyTurnUsageCapability() = %v, want %v", got, tc.wantTurnUsage)
			}
		})
	}
}

func TestAntigravitySteerHandoff(t *testing.T) {
	for _, terminal := range []string{"success", "tool-phase-intermediate-usage", "cancelled", "missing-usage", "legacy-no-turn-usage", "rejected"} {
		t.Run(terminal, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				requests, out := io.Pipe()
				in, responses := io.Pipe()
				defer requests.Close()
				defer responses.Close()
				mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
				s := &acpSession{
					conn:              acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, out, in),
					externalSessionID: "S",
					kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
					agyTurnUsage:      terminal != "legacy-no-turn-usage",
					caps:              defaultACPCapabilities(false),
					events:            make(chan contracts.CanonicalEvent, 16),
					pendingApprovals:  map[string]*pendingApproval{},
				}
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
						err := <-ack
						if !errors.Is(err, contracts.ErrPreconditionFailed) {
							t.Fatalf("expected wrapped ErrPreconditionFailed for pre-handoff RPC rejection, got %v", err)
						}
						break
					}
					if terminal == "tool-phase-intermediate-usage" && id == "B" {
						// 模拟 agy 1.6.0 工具执行期间交接：旧 Prompt 带上已完成步的 usage。
						fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":9611,"outputTokens":238,"thoughtTokens":109,"totalTokens":9849}}}`+"\n", current)
					} else {
						fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", current)
					}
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
				switch terminal {
				case "tool-phase-intermediate-usage":
					result = `{"stopReason":"end_turn","usage":{"inputTokens":4812,"outputTokens":338,"cachedReadTokens":15263,"thoughtTokens":57,"totalTokens":20413}}`
				case "cancelled":
					result = `{"stopReason":"cancelled"}`
				case "missing-usage", "legacy-no-turn-usage":
					result = `{"stopReason":"end_turn"}`
				}
				fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":%s}`+"\n", current, result)
				var consumed []string
				for ev := range s.events {
					if ev.Kind == contracts.CanonicalEventSteerConsumed {
						consumed = append(consumed, ev.ItemID)
					}
					if ev.Kind == contracts.CanonicalEventTurnSettled {
						switch terminal {
						case "success":
							if strings.Join(consumed, "") != "BC" || ev.Usage == nil {
								t.Fatalf("unexpected settlement %+v %v", ev, consumed)
							}
						case "tool-phase-intermediate-usage":
							if strings.Join(consumed, "") != "BC" || ev.Usage == nil {
								t.Fatalf("unexpected settlement %+v %v", ev, consumed)
							}
							if ev.Usage.InputTokens != 9611+4812 || ev.Usage.OutputTokens != 238+338 || ev.Usage.CacheReadTokens != 15263 || ev.Usage.ThoughtTokens != 109+57 {
								t.Fatalf("expected accumulated chain usage, got %+v", ev.Usage)
							}
						case "legacy-no-turn-usage":
							if strings.Join(consumed, "") != "BC" {
								t.Fatalf("expected legacy agy without turnUsage to confirm consumption, got %v", consumed)
							}
						default:
							if len(consumed) > 0 {
								t.Fatalf("unexpected consumed events on %s: %v", terminal, consumed)
							}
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

func TestAntigravitySteerWaitingForAnswerAndSerialization(t *testing.T) {
	t.Run("waiting-for-answer-retry-and-clean-rollback", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			requests, out := io.Pipe()
			in, responses := io.Pipe()
			defer requests.Close()
			defer responses.Close()
			mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
			s := &acpSession{
				conn:              acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, out, in),
				externalSessionID: "S",
				kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				agyTurnUsage:      true,
				caps:              defaultACPCapabilities(false),
				events:            make(chan contracts.CanonicalEvent, 16),
				pendingApprovals:  map[string]*pendingApproval{},
			}
			s.caps.SupportsSteer = true
			mux.sessions["S"] = s
			dec := json.NewDecoder(requests)
			readPrompt := func() (int, string) {
				t.Helper()
				var req struct {
					ID     int
					Method string
					Params acp.PromptRequest
				}
				if err := dec.Decode(&req); err != nil || req.Method != "session/prompt" {
					t.Fatalf("expected session/prompt, got %+v %v", req, err)
				}
				return req.ID, extractACPContentText(req.Params.Prompt[0])
			}
			ctx := context.Background()
			if _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "T", Prompt: "A"}); err != nil {
				t.Fatal(err)
			}
			aID, _ := readPrompt()
			// 先以 usage_update 确认主请求已启动（验证纯 usage_update 也能解除 ready 门控）。
			fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S","update":{"sessionUpdate":"usage_update","used":120,"size":1000}}}`)
			if ev := <-s.events; ev.Kind != contracts.CanonicalEventUsageUpdated {
				t.Fatal(ev)
			}

			// 场景 1：本地存在挂起审批时，不发包即返回 ErrPreconditionFailed，且不破坏原回合。
			s.mu.Lock()
			s.pendingApprovals["apr-1"] = &pendingApproval{approvalID: "apr-1"}
			s.mu.Unlock()
			if err := s.SteerTurnWithID(ctx, "T", "blocked", "blocked"); !errors.Is(err, contracts.ErrPreconditionFailed) {
				t.Fatalf("expected ErrPreconditionFailed while approval pending, got %v", err)
			}
			s.mu.Lock()
			delete(s.pendingApprovals, "apr-1")
			s.mu.Unlock()

			// 场景 2：审批刚解除后的短暂异步解锁窗口，第 1 次被 agy 拒收 WAITING_FOR_ANSWER，自动重试后第 2 次交接成功。
			ack := make(chan error, 1)
			go func() { ack <- s.SteerTurnWithID(ctx, "T", "B", "steer-after-approval") }()
			bTry1, _ := readPrompt()
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32603,"message":"Can't add this prompt to session S: the running prompt is waiting for a permission or question answer; answer it or send session/cancel, then send this prompt again."}}`+"\n", bTry1)
			bTry2, txt := readPrompt()
			if txt != "steer-after-approval" {
				t.Fatalf("unexpected retry prompt text: %q", txt)
			}
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", aID)
			if err := <-ack; err != nil {
				t.Fatalf("expected retry handoff to succeed, got %v", err)
			}
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":20,"outputTokens":10,"totalTokens":30}}}`+"\n", bTry2)

			var consumed []string
			for ev := range s.events {
				if ev.Kind == contracts.CanonicalEventSteerConsumed {
					consumed = append(consumed, ev.ItemID)
				}
				if ev.Kind == contracts.CanonicalEventTurnSettled {
					if strings.Join(consumed, ",") != "B" || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
						t.Fatalf("unexpected settlement: status=%v consumed=%v", ev.TurnStatus, consumed)
					}
					break
				}
			}
		})
	})

	t.Run("concurrent-steers-serialize-strictly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			requests, out := io.Pipe()
			in, responses := io.Pipe()
			defer requests.Close()
			defer responses.Close()
			mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
			s := &acpSession{
				conn:              acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, out, in),
				externalSessionID: "S",
				kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				agyTurnUsage:      true,
				caps:              defaultACPCapabilities(false),
				events:            make(chan contracts.CanonicalEvent, 16),
				pendingApprovals:  map[string]*pendingApproval{},
			}
			s.caps.SupportsSteer = true
			mux.sessions["S"] = s
			dec := json.NewDecoder(requests)
			readPrompt := func() (int, string) {
				t.Helper()
				var req struct {
					ID     int
					Method string
					Params acp.PromptRequest
				}
				if err := dec.Decode(&req); err != nil || req.Method != "session/prompt" {
					t.Fatalf("expected session/prompt, got %+v %v", req, err)
				}
				return req.ID, extractACPContentText(req.Params.Prompt[0])
			}
			ctx := context.Background()
			if _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "T", Prompt: "A"}); err != nil {
				t.Fatal(err)
			}
			aID, _ := readPrompt()
			fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"running"}}}}`)
			<-s.events

			var wg sync.WaitGroup
			errs := make(chan error, 2)
			for _, id := range []string{"B", "C"} {
				wg.Add(1)
				go func(item string) {
					defer wg.Done()
					errs <- s.SteerTurnWithID(ctx, "T", item, item)
				}(id)
			}
			firstSteerID, firstText := readPrompt()
			// 在 A 尚未确认交接前，第二个并发 Steer 必须被 gate 串行阻塞，不能抢先发包。
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", aID)
			secondSteerID, secondText := readPrompt()
			if firstText == secondText {
				t.Fatalf("duplicate steer text: %q", firstText)
			}
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", firstSteerID)
			wg.Wait()
			close(errs)
			for err := range errs {
				if err != nil {
					t.Fatalf("expected both serialized steers to succeed, got %v", err)
				}
			}
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":12,"outputTokens":6,"totalTokens":18}}}`+"\n", secondSteerID)
			var consumed []string
			for ev := range s.events {
				if ev.Kind == contracts.CanonicalEventSteerConsumed {
					consumed = append(consumed, ev.ItemID)
				}
				if ev.Kind == contracts.CanonicalEventTurnSettled {
					if len(consumed) != 2 || consumed[0] != firstText || consumed[1] != secondText {
						t.Fatalf("expected consumed [%s %s], got %v", firstText, secondText, consumed)
					}
					break
				}
			}
		})
	})

	t.Run("handoff-emits-steer-consumed-before-next-output-without-disconnect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			requests, out := io.Pipe()
			in, responses := io.Pipe()
			defer requests.Close()
			defer responses.Close()
			mux := &acpMuxConnection{sessions: map[acp.SessionId]*acpSession{}}
			s := &acpSession{
				conn:              acp.NewClientSideConnection(&acpMuxClientHandler{conn: mux}, out, in),
				externalSessionID: "S",
				kind:              corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				agyTurnUsage:      true,
				caps:              defaultACPCapabilities(false),
				events:            make(chan contracts.CanonicalEvent, 16),
				pendingApprovals:  map[string]*pendingApproval{},
			}
			s.caps.SupportsSteer = true
			mux.sessions["S"] = s
			if !s.AwaitsTurnStepForSteerAck() {
				t.Fatal("Antigravity ACP session must declare AwaitsTurnStepForSteerAck=true")
			}
			dec := json.NewDecoder(requests)
			readPrompt := func() int {
				t.Helper()
				var req struct {
					ID     int
					Method string
				}
				if err := dec.Decode(&req); err != nil || req.Method != "session/prompt" {
					t.Fatalf("expected session/prompt without session/cancel, got %+v %v", req, err)
				}
				return req.ID
			}
			ctx := context.Background()
			if _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "T-stream", Prompt: "A"}); err != nil {
				t.Fatal(err)
			}
			firstID := readPrompt()
			fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"part-A"}}}}`)
			if ev := <-s.events; ev.Kind != contracts.CanonicalEventTextDelta || ev.TextDelta != "part-A" {
				t.Fatalf("unexpected first delta: %+v", ev)
			}
			ack := make(chan error, 1)
			go func() { ack <- s.SteerTurnWithID(ctx, "T-stream", "B-live", "B") }()
			secondID := readPrompt()
			// 旧 Prompt 以 end_turn 无断开交接给新 Prompt。
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn"}}`+"\n", firstID)
			if err := <-ack; err != nil {
				t.Fatalf("handoff ack failed: %v", err)
			}
			// 新 Prompt 开始产出首个流式片段：必须先发射 SteerConsumed(B-live)，紧接着才是 part-B，全程同一 turnID 且无 TurnSettled。
			fmt.Fprintln(responses, `{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"part-B"}}}}`)
			evConsumed := <-s.events
			if evConsumed.Kind != contracts.CanonicalEventSteerConsumed || evConsumed.ItemID != "B-live" || evConsumed.TurnID != "T-stream" {
				t.Fatalf("expected SteerConsumed(B-live) immediately before part-B, got %+v", evConsumed)
			}
			evPartB := <-s.events
			if evPartB.Kind != contracts.CanonicalEventTextDelta || evPartB.TextDelta != "part-B" || evPartB.TurnID != "T-stream" {
				t.Fatalf("expected part-B on same turn T-stream, got %+v", evPartB)
			}
			// 末段正常结束：不得重复发射 SteerConsumed，整轮只结算一次（允许先发射 usage_updated）。
			fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"end_turn","usage":{"inputTokens":10,"outputTokens":5,"totalTokens":15}}}`+"\n", secondID)
			for ev := range s.events {
				if ev.Kind == contracts.CanonicalEventSteerConsumed {
					t.Fatalf("unexpected duplicate SteerConsumed after already emitted on first output: %+v", ev)
				}
				if ev.Kind == contracts.CanonicalEventTurnSettled {
					if ev.TurnID != "T-stream" || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
						t.Fatalf("expected clean TurnSettled, got %+v", ev)
					}
					break
				}
			}
		})
	})
}

// 显式启用才会在独立临时工作区发起真实模型请求，避免普通测试消耗配额。
func TestAntigravitySteerReal(t *testing.T) {
	if os.Getenv("VERDOR_TEST_REAL_AGY_STEER") != "1" {
		t.Skip("requires authenticated agy >= 1.5.15")
	}
	bin, err := exec.LookPath("agy")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("streaming-phase", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		work := t.TempDir()
		s, err := OpenACPSession(ctx, ACPLaunchConfig{
			Kind:          corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			Command:       bin,
			Args:          []string{"acp", "--stdio", "--disable-telemetry", "--gemini-dir", t.TempDir(), "--include-default-customizations=false"},
			SessionID:     "test-agy-steer-stream",
			WorkspaceRoot: work,
			EffectiveCWD:  work,
		}, harness.DriverDeps{})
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
					t.Logf("status=%v, original end=%d, inserted answer=%d, consumed=%v, usage=%+v", ev.TurnStatus, a, b, consumed, ev.Usage)
					if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || !consumed || a < 0 || b <= a {
						t.Fatal("incomplete original or missing steer")
					}
					return
				}
			}
		}
	})

	t.Run("tool-phase-accumulates-usage", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		work := t.TempDir()
		if err := os.WriteFile(work+"/a.txt", []byte("ALPHA_OK\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(work+"/b.txt", []byte("BETA_OK\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := OpenACPSession(ctx, ACPLaunchConfig{
			Kind:                   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			Command:                bin,
			Args:                   []string{"acp", "--stdio", "--disable-telemetry", "--dangerously-skip-permissions", "--gemini-dir", t.TempDir(), "--include-default-customizations=false"},
			SessionID:              "test-agy-steer-tool",
			WorkspaceRoot:          work,
			EffectiveCWD:           work,
			AutoApprovePermissions: true,
		}, harness.DriverDeps{})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close(context.Background())
		if !delivery.SupportsNonInterruptingSteer(s) {
			t.Fatal("unsupported handshake")
		}
		_, err = s.StartTurn(ctx, contracts.TurnInput{TurnID: "T-tool", Prompt: "Read a.txt and b.txt in this directory using your file-reading tool, then print their contents."})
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
				case contracts.CanonicalEventToolCallStarted:
					if !sent {
						sent = true
						if err := s.(delivery.TurnSteererWithID).SteerTurnWithID(ctx, "T-tool", "B-tool", "Also include the exact token TOOL_STEER_VERIFIED in your response."); err != nil {
							t.Fatalf("tool-phase steer failed: %v", err)
						}
					}
				case contracts.CanonicalEventTextDelta:
					text.WriteString(ev.TextDelta)
				case contracts.CanonicalEventSteerConsumed:
					if ev.ItemID != "B-tool" || consumed || ev.TurnID != "T-tool" {
						t.Fatalf("unexpected steer event: %+v", ev)
					}
					consumed = true
				case contracts.CanonicalEventTurnSettled:
					out := text.String()
					t.Logf("status=%v, alpha=%v, beta=%v, marker=%v, consumed=%v, usage=%+v",
						ev.TurnStatus, strings.Contains(out, "ALPHA_OK"), strings.Contains(out, "BETA_OK"), strings.Contains(out, "TOOL_STEER_VERIFIED"), consumed, ev.Usage)
					if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED || !consumed ||
						!strings.Contains(out, "ALPHA_OK") || !strings.Contains(out, "BETA_OK") || !strings.Contains(out, "TOOL_STEER_VERIFIED") ||
						ev.Usage == nil || ev.Usage.InputTokens == 0 || ev.Usage.OutputTokens == 0 {
						t.Fatalf("tool-phase steer incomplete: status=%v consumed=%v usage=%+v out=%q", ev.TurnStatus, consumed, ev.Usage, out)
					}
					return
				}
			}
		}
	})
}
