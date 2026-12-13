package external

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestCodexSteerTurnBindsRemoteID(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if err := r.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	conn := &codexMuxConn{stdin: w, pendingRPC: make(map[int64]chan codexRPCMessage)}
	s := &codexSession{conn: conn, threadID: "thread", activeTurnID: "A"}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.SteerTurn(ctx, "A", "test"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("missing remote ID: %v", err)
	}
	s.serverTurnID = "remote-A"
	if err := s.SteerTurn(ctx, "old", "test"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("stale host ID: %v", err)
	}
	s.handleTurnCompleted(codexTurnNotification{ThreadID: "thread", Turn: codexTurnObject{ID: "old"}})
	done := make(chan error, 1)
	go func() { done <- s.SteerTurn(ctx, "A", "test") }()
	var req struct {
		ID     int64
		Method string
		Params codexTurnSteerParams
	}
	if err := json.NewDecoder(r).Decode(&req); err != nil {
		t.Fatal(err)
	}
	if req.Method != "turn/steer" || req.Params.ExpectedTurnID != "remote-A" || req.Params.ThreadID != "thread" {
		t.Fatalf("unexpected request %+v", req)
	}
	conn.rpcMu.Lock()
	response := conn.pendingRPC[req.ID]
	conn.rpcMu.Unlock()
	response <- codexRPCMessage{Error: &codexRPCError{Message: "expectedTurnId mismatch"}}
	if err := <-done; err == nil {
		t.Fatal("remote mismatch accepted")
	}
	s.handleTurnCompleted(codexTurnNotification{ThreadID: "thread", Turn: codexTurnObject{ID: "remote-A", Status: "completed"}})
	if s.activeTurnID != "" || s.serverTurnID != "" {
		t.Fatal("turn not released")
	}
}
