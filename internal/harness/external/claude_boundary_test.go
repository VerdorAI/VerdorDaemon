package external

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
)

type boundaryTestSession interface {
	StartTurn(context.Context, contracts.TurnInput) (contracts.TurnHandle, error)
	StopAtBoundary(context.Context, string) error
	Events() <-chan contracts.CanonicalEvent
}

func TestClaudeStopAtBoundary(t *testing.T)      { testBoundaryStop(t, true) }
func TestAntigravityStopAtBoundary(t *testing.T) { testBoundaryStop(t, false) }

func testBoundaryStop(t *testing.T, claude bool) {
	for _, tc := range []struct {
		subtype string
		status  corev1.TurnStatus
	}{
		{"interrupted", corev1.TurnStatus_TURN_STATUS_ABORTED},
		{"success", corev1.TurnStatus_TURN_STATUS_COMPLETED},
		{"error", corev1.TurnStatus_TURN_STATUS_FAILED},
		{"unexpected_error", corev1.TurnStatus_TURN_STATUS_FAILED},
		{"timeout", corev1.TurnStatus_TURN_STATUS_FAILED},
	} {
		t.Run(tc.subtype, func(t *testing.T) {
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			defer w.Close()
			if err := r.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			var session boundaryTestSession
			var receive func([]byte)
			if claude {
				s := newClaudeSession(nil, claudeLaunchConfig{})
				s.stdin = w
				session, receive = s, s.handleInboundLine
			} else {
				s := &antigravityStreamSession{stdinW: w, events: make(chan contracts.CanonicalEvent, 8)}
				session, receive = s, s.handleNDJSONLine
			}
			dec := json.NewDecoder(r)
			start := func(id string) {
				t.Helper()
				handle, err := session.StartTurn(t.Context(), contracts.TurnInput{TurnID: id, Prompt: "run"})
				if err != nil || handle.TurnID != id {
					t.Fatalf("start %s: %+v %v", id, handle, err)
				}
				if id == "B" && handle.ExternalSessionID != "session" {
					t.Fatalf("lost session: %+v", handle)
				}
				var frame struct{ Type string }
				if err := dec.Decode(&frame); err != nil || frame.Type != "user" {
					t.Fatalf("expected user frame: %+v %v", frame, err)
				}
			}
			start("A")
			reject := func(id string) {
				t.Helper()
				if err := session.StopAtBoundary(t.Context(), id); !errors.Is(err, contracts.ErrPreconditionFailed) {
					t.Fatalf("expected rejection for %q: %v", id, err)
				}
			}
			reject("")
			reject("old")
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := session.StopAtBoundary(ctx, "A"); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled: %v", err)
			}
			if s, ok := session.(*claudeSession); ok {
				s.pendingApprovals["p"] = claudePendingApproval{}
				reject("A")
				delete(s.pendingApprovals, "p")
				s.toolStartTimes["tool"] = time.Now()
				reject("A")
				delete(s.toolStartTimes, "tool")
			}
			if err := session.StopAtBoundary(t.Context(), "A"); err != nil {
				t.Fatal(err)
			}
			var ctrl struct {
				Type, Subtype string
				ID            string `json:"request_id"`
				Request       struct{ Subtype string }
			}
			if err := dec.Decode(&ctrl); err != nil || ctrl.Type != "control_request" {
				t.Fatalf("control: %+v %v", ctrl, err)
			}
			if claude {
				if ctrl.ID == "" || ctrl.Request.Subtype != "interrupt" {
					t.Fatalf("control: %+v", ctrl)
				}
				receive([]byte(`{"type":"control_response","response":{"request_id":"` + ctrl.ID + `","subtype":"success"}}`))
			} else if ctrl.Subtype != "interrupt" {
				t.Fatalf("control: %+v", ctrl)
			}
			reject("A")
			if _, err := session.StartTurn(t.Context(), contracts.TurnInput{TurnID: "B", Prompt: "early"}); !errors.Is(err, contracts.ErrPreconditionFailed) {
				t.Fatalf("released early: %v", err)
			}
			select {
			case ev := <-session.Events():
				t.Fatalf("unexpected event before result: %+v", ev)
			default:
			}
			raw, _ := json.Marshal(map[string]any{"type": "result", "subtype": tc.subtype, "is_error": tc.subtype == "error", "session_id": "session"})
			if tc.subtype == "timeout" {
				// 加速真实 watchdog，随后注入迟到的成功帧。
				switch s := session.(type) {
				case *claudeSession:
					s.boundary.timer.Reset(0)
				case *antigravityStreamSession:
					s.boundary.timer.Reset(0)
				}
			} else {
				receive(raw)
			}
			select {
			case ev := <-session.Events():
				if ev.Kind != contracts.CanonicalEventTurnSettled || ev.TurnID != "A" || ev.TurnStatus != tc.status {
					t.Fatalf("settlement: %+v", ev)
				}
			case <-time.After(time.Second):
				t.Fatal("missing settlement")
			}
			if tc.subtype == "timeout" {
				receive([]byte(`{"type":"result","subtype":"success"}`))
				if _, err := session.StartTurn(t.Context(), contracts.TurnInput{TurnID: "B", Prompt: "late"}); !errors.Is(err, contracts.ErrPreconditionFailed) || len(session.Events()) != 0 {
					t.Fatalf("reused or settled twice after timeout: %v", err)
				}
				return
			}
			start("B")
			reject("A")
			receive([]byte(`{"type":"result","subtype":"success"}`))
			if err := session.StopAtBoundary(t.Context(), "B"); !errors.Is(err, delivery.ErrBoundaryPassed) {
				t.Fatalf("late stop: %v", err)
			}
			reject("A")
			start("C") // 下一帧必须是 user，不能补写 interrupt。
			reject("B")
		})
	}
}

func TestClaudeBoundaryRejectedControl(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	s := newClaudeSession(nil, claudeLaunchConfig{})
	s.stdin = w
	if _, err := s.StartTurn(t.Context(), contracts.TurnInput{TurnID: "A", Prompt: "run"}); err != nil {
		t.Fatal(err)
	}
	if err := s.StopAtBoundary(t.Context(), "A"); err != nil {
		t.Fatal(err)
	}
	s.handleInboundLine([]byte(`{"type":"control_response","response":{"request_id":"` + s.boundaryRequestID + `","subtype":"error","error":"rejected"}}`))
	s.handleInboundLine([]byte(`{"type":"result","subtype":"success"}`))
	select {
	case ev := <-s.Events():
		if ev.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
			t.Fatal(ev)
		}
	case <-time.After(time.Second):
		t.Fatal("missing settlement")
	}
}

func TestClaudeBoundaryWriteTimeoutIsNotRetried(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if err := w.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(make([]byte, 2<<20)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("fill pipe: %v", err)
	}
	s := newClaudeSession(nil, claudeLaunchConfig{})
	s.stdin = w
	s.activeTurnID = "A"
	if err := s.StopAtBoundary(t.Context(), "A"); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("expected timeout: %v", err)
	}
	if err := s.StopAtBoundary(t.Context(), "A"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("unexpected retry: %v", err)
	}
	if s.activeTurnID != "A" || len(s.Events()) != 0 {
		t.Fatal("unconfirmed stop settled the turn")
	}
}
