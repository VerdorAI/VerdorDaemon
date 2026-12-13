package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
)

func TestACPBoundaryAfterPromptReturn(t *testing.T) {
	// 不提供连接：响应已抵达时不应有任何写操作。
	s := &acpSession{promptReturned: true, boundaryPassedID: "T", activeTurn: &activeTurnState{id: "T"}}
	if err := s.StopAtBoundary(t.Context(), "stale"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("stale target accepted: %v", err)
	}
	for _, active := range []*activeTurnState{s.activeTurn, nil} {
		s.activeTurn = active
		if !errors.Is(s.StopAtBoundary(t.Context(), "other"), contracts.ErrPreconditionFailed) {
			t.Fatal("wrong turn accepted after release")
		}
		if err := s.StopAtBoundary(t.Context(), "T"); !errors.Is(err, delivery.ErrBoundaryPassed) || s.boundary != nil {
			t.Fatalf("unexpected stop after prompt returned: %v", err)
		}
	}
}

func TestACPStopAtBoundary(t *testing.T) {
	for _, mode := range []string{"cancelled", "response-before-write", "timeout", "disconnect", "rpc-error", "unknown-reason"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				requests, out := io.Pipe()
				in, responses := io.Pipe()
				defer requests.Close()
				defer responses.Close()
				s := &acpSession{externalSessionID: "S", caps: defaultACPCapabilities(false), events: make(chan contracts.CanonicalEvent, 8)}
				s.conn = acp.NewClientSideConnection(&acpClientHandler{sess: s}, out, in)
				dec := json.NewDecoder(requests)
				readFrame := func(method string) int {
					t.Helper()
					var frame struct {
						ID     int
						Method string
						Params struct{ SessionID string }
					}
					if err := dec.Decode(&frame); err != nil {
						t.Fatal(err)
					}
					if frame.Method != method || frame.Params.SessionID != "S" {
						t.Fatalf("unexpected frame %+v", frame)
					}
					return frame.ID
				}
				start := func(id string) error {
					_, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: id, Prompt: id})
					return err
				}
				if err := start("T"); err != nil {
					t.Fatal(err)
				}
				id := readFrame("session/prompt")
				reject := func(id string) {
					t.Helper()
					if !errors.Is(s.StopAtBoundary(ctx, id), contracts.ErrPreconditionFailed) {
						t.Fatal("accepted unsafe boundary", id)
					}
				}
				reject("old")
				reject("")
				s.caps.SupportsSteer = true
				if !errors.Is(s.StopAtBoundary(ctx, "T"), contracts.ErrUnsupported) {
					t.Fatal("native session accepted fallback")
				}
				s.caps.SupportsSteer = false
				s.pendingApprovals = map[string]*pendingApproval{"approval": {cancelCh: make(chan struct{})}}
				reject("T")
				if len(s.pendingApprovals) != 1 {
					t.Fatal("boundary resolved approval")
				}
				s.pendingApprovals = nil
				s.toolCalls = map[string]*trackedToolCall{"tool": {}}
				reject("T")
				s.toolCalls = nil
				sent := make(chan error, 1)
				go func() { sent <- s.StopAtBoundary(ctx, "T") }()
				synctest.Wait()
				reply := func(id int, reason string) {
					fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"result":{"stopReason":"%s"}}`+"\n", id, reason)
				}
				if mode == "response-before-write" {
					reply(id, "end_turn")
					synctest.Wait()
					if len(s.events) != 0 || start("early") == nil {
						t.Fatal("reused session before cancel was written")
					}
				}
				readFrame("session/cancel")
				if err := <-sent; err != nil {
					t.Fatal(err)
				}
				if mode != "response-before-write" {
					reject("T")
					time.Sleep(defaultACPInterruptWait + time.Second) // synctest 虚拟时间，验证未使用 Interrupt 软超时。
					if len(s.events) != 0 || start("early") == nil {
						t.Fatal("released without prompt response")
					}
				}
				want := corev1.TurnStatus_TURN_STATUS_FAILED
				switch mode {
				case "response-before-write":
					want = corev1.TurnStatus_TURN_STATUS_ABORTED
				case "cancelled":
					reply(id, "cancelled")
					want = corev1.TurnStatus_TURN_STATUS_ABORTED
				case "timeout":
					time.Sleep(acpBoundaryTimeout)
				case "disconnect":
					responses.Close()
				case "unknown-reason":
					reply(id, "unexpected")
				case "rpc-error":
					fmt.Fprintf(responses, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32603,"message":"failed"}}`+"\n", id)
				}
				ev := <-s.events
				if ev.Kind != contracts.CanonicalEventTurnSettled || ev.TurnID != "T" || ev.TurnStatus != want {
					t.Fatal(ev)
				}
				if want == corev1.TurnStatus_TURN_STATUS_FAILED {
					if mode == "timeout" {
						reply(id, "cancelled")
						synctest.Wait()
					}
					if start("unsafe") == nil || len(s.events) != 0 {
						t.Fatal("uncertain session reused or settled twice")
					}
					return
				}
				if err := start("next"); err != nil {
					t.Fatal(err)
				}
				next := readFrame("session/prompt")
				reject("T")
				time.Sleep(acpBoundaryTimeout)
				reply(next, "end_turn")
				if ev := <-s.events; ev.TurnID != "next" || ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
					t.Fatal(ev)
				}
			})
		})
	}
}
