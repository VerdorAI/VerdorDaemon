package external_test

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
)

// 使用测试二进制派生可控 Agent。第一轮阻塞至实际收到停止，第二轮自然结束。
func TestBoundaryAgentProcess(t *testing.T) {
	for _, agent := range []string{"acp", "agy"} {
		t.Run(agent, func(t *testing.T) {
			ws := t.TempDir()
			bin := createMockWrapperScript(t, agent)
			deps := harness.DriverDeps{Supervisor: newTestSupervisor(t)}
			var sess contracts.HarnessSession
			var err error
			block, next := "block_until_cancel", "second message"
			if agent == "acp" {
				sess, err = external.OpenACPSession(t.Context(), external.ACPLaunchConfig{
					Kind: corev1.HarnessKind_HARNESS_KIND_ACP, Command: bin, SessionID: "boundary", WorkspaceRoot: ws, EffectiveCWD: ws,
				}, deps)
			} else {
				block, next = "block_until_interrupt", "large_stream"
				opts := map[string]string{"protocol": "stream-json"}
				sess, err = external.NewAntigravityDriver().Open(t.Context(), contracts.OpenSessionOptions{
					HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, SessionID: "boundary", WorkspaceRoot: ws, EffectiveCWD: ws, HarnessOptions: opts,
				}, &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: bin, Options: opts}, deps)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close(context.Background())
			stop := sess.(delivery.BoundaryStopper)
			for _, input := range []contracts.TurnInput{{TurnID: "A", Prompt: block}, {TurnID: "B", Prompt: next}} {
				if _, err := sess.StartTurn(t.Context(), input); err != nil {
					t.Fatal(err)
				}
				want := corev1.TurnStatus_TURN_STATUS_COMPLETED
				if input.TurnID == "A" {
					waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool { return ev.Kind == contracts.CanonicalEventTextDelta })
					if err := stop.StopAtBoundary(t.Context(), "A"); err != nil {
						t.Fatal(err)
					}
					want = corev1.TurnStatus_TURN_STATUS_ABORTED
				}
				ev, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool { return ev.Kind == contracts.CanonicalEventTurnSettled })
				if ev.TurnID != input.TurnID || ev.TurnStatus != want {
					t.Fatalf("unexpected settlement: %+v", ev)
				}
			}
			if err := stop.StopAtBoundary(t.Context(), "B"); !errors.Is(err, delivery.ErrBoundaryPassed) {
				t.Fatal("late stop:", err)
			}
		})
	}
}
