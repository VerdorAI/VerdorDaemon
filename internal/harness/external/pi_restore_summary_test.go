package external

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiRestoreSummaryInjectedAndChannelAFlag(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	runStartTurn := func(t *testing.T, restoring bool, extID string) string {
		t.Helper()
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer r.Close()
		defer w.Close()

		sess := &piSession{
			stdin:                  w,
			events:                 make(chan contracts.CanonicalEvent, 8),
			stopEmitCh:             make(chan struct{}),
			doneCh:                 make(chan struct{}),
			pendingCmds:            make(map[string]chan piRPCResponse),
			externalSessionID:      extID,
			registeredReposSummary: "GLOBAL_SYS_FALLBACK",
			summaryInjected:        restoring && strings.TrimSpace(extID) != "",
			systemPromptInjected:   false,
			supportsSkillIsolation: true,
		}
		if !sess.UsesChannelASkills() {
			t.Fatal("expected UsesChannelASkills() == true when supportsSkillIsolation is true")
		}

		// 异步消费 stdin 并立即回写 prompt handled 回执。
		msgCh := make(chan string, 1)
		go func() {
			dec := json.NewDecoder(r)
			var req struct {
				ID      string `json:"id"`
				Type    string `json:"type"`
				Message string `json:"message"`
			}
			if decErr := dec.Decode(&req); decErr == nil {
				msgCh <- req.Message
				sess.cmdMu.Lock()
				ch := sess.pendingCmds[req.ID]
				sess.cmdMu.Unlock()
				if ch != nil {
					ch <- piRPCResponse{
						ID:      req.ID,
						Success: true,
						Data:    json.RawMessage(`{"disposition":"handled"}`),
					}
				}
			}
		}()

		if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "t1", Prompt: "hello pi"}); err != nil {
			t.Fatalf("StartTurn: %v", err)
		}
		return <-msgCh
	}

	freshMsg := runStartTurn(t, false, "")
	if !strings.Contains(freshMsg, "GLOBAL_SYS_FALLBACK") {
		t.Fatalf("fresh legacy Pi turn must inject fallback system prompt once, got %q", freshMsg)
	}

	restoredMsg := runStartTurn(t, true, "pi-sess-existing")
	if strings.Contains(restoredMsg, "GLOBAL_SYS_FALLBACK") {
		t.Fatalf("restored legacy Pi turn must NOT re-inject fallback system prompt, got %q", restoredMsg)
	}
	if _, err := io.WriteString(io.Discard, restoredMsg); err != nil {
		t.Fatalf("unexpected discard err: %v", err)
	}
}
