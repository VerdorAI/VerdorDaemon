package external

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiSteerTurnModeAndSettlement(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if err := r.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	s := &piSession{stdin: w, activeTurnID: "A", steeringMode: "all", pendingCmds: make(map[string]chan piRPCResponse), events: make(chan contracts.CanonicalEvent, 16)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dec := json.NewDecoder(r)
	read := func(command, mode string) piRPCRequest {
		t.Helper()
		var req piRPCRequest
		if err := dec.Decode(&req); err != nil {
			t.Fatal(err)
		}
		if req.Type != command || req.Mode != mode {
			t.Fatalf("unexpected command %+v", req)
		}
		return req
	}
	reply := func(req piRPCRequest, disposition string) {
		s.handleStdoutLine([]byte(fmt.Sprintf(`{"type":"response","id":%q,"command":%q,"success":true,"data":{"disposition":%q}}`, req.ID, req.Type, disposition)))
	}
	steer := func() <-chan error {
		ch := make(chan error, 1)
		go func() { ch <- s.SteerTurn(ctx, "A", "same") }()
		return ch
	}
	for _, tc := range []struct {
		mode, disposition string
		wantErr           bool
	}{{"one-at-a-time", "queued", false}, {"all", "handled", false}, {"", "started", true}, {"", "", true}} {
		if tc.mode == "all" {
			s.SetSteerMerge(true)
		}
		result := steer()
		if tc.mode != "" {
			reply(read("set_steering_mode", tc.mode), "")
		}
		reply(read("steer", ""), tc.disposition)
		if err := <-result; (err != nil) != tc.wantErr {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
	s.handleStdoutLine([]byte(`{"type":"agent_end"}`))
	s.handleStdoutLine([]byte(`{"type":"compaction_start"}`))
	time.Sleep(120 * time.Millisecond)
	s.handleStdoutLine([]byte(`{"type":"compaction_end"}`))
	s.handleStdoutLine([]byte(`{"type":"agent_end"}`))
	if s.currentTurnID() != "A" {
		t.Fatal("settled before agent_settled")
	}
	s.SetSteerMerge(false)
	result := steer()
	req := read("set_steering_mode", "one-at-a-time")
	s.handleStdoutLine([]byte(`{"type":"agent_settled"}`))
	settled := false
	for len(s.events) > 0 {
		ev := <-s.events
		if ev.Kind == contracts.CanonicalEventTurnSettled {
			if settled || ev.TurnID != "A" || s.currentTurnID() != "" {
				t.Fatal("duplicate settlement or turn not released")
			}
			settled = true
		}
	}
	if !settled {
		t.Fatal("missing TurnSettled")
	}
	next := make(chan error, 1)
	go func() { _, err := s.StartTurn(ctx, contracts.TurnInput{TurnID: "B", Prompt: "next"}); next <- err }()
	reply(read("prompt", ""), "started")
	if err := <-next; err != nil {
		t.Fatal(err)
	}
	reply(req, "")
	if err := <-result; !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("stale steer: %v", err)
	}
}
