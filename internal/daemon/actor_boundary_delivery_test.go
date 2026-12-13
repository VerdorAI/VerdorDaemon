//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/delivery"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

// 模拟不支持原生注入的驱动。停止回执与真正的执行段终态由两个独立信号控制。
type boundaryHarness struct {
	*deliveryHarness
	stops   chan string
	stopErr error
}

func (h *boundaryHarness) StopAtBoundary(_ context.Context, id string) error {
	h.stops <- id
	return h.stopErr
}

func boundaryFixture(t *testing.T) (*SessionActor, *boundaryHarness, *storage.SQLiteStore, string) {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "boundary.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := &boundaryHarness{deliveryHarness: &deliveryHarness{mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{}), started: make(chan contracts.TurnInput, 8), inserted: make(chan string, 8)}, stops: make(chan string, 4)}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	if !a.capabilities().GetSupportsSteer() || h.Capabilities().GetSupportsSteer() {
		t.Fatal("effective vs native capabilities confused")
	}
	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	submitDelivery(t, a, "follow", "c", "C", turn)
	submitDelivery(t, a, "steer", "b", "B", turn)
	return a, h, store, turn
}

func (h *boundaryHarness) end(id string, state corev1.TurnStatus) {
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: id, TurnStatus: state}
}
func (h *boundaryHarness) tool(id, name string, kind contracts.CanonicalEventKind) {
	h.events <- contracts.CanonicalEvent{Kind: kind, TurnID: id, ToolCallID: name, ToolName: "read"}
}
func (h *boundaryHarness) next(t *testing.T) contracts.TurnInput {
	t.Helper()
	select {
	case in := <-h.started:
		return in
	case <-time.After(3 * time.Second):
		t.Fatal("missing continuation")
		return contracts.TurnInput{}
	}
}

func TestBoundarySteerWaitsForLastToolAndDriverRelease(t *testing.T) {
	a, h, store, turn := boundaryFixture(t)
	if len(h.stops) != 0 {
		t.Fatal("interrupted during inference")
	}
	h.tool(turn, "first", contracts.CanonicalEventToolCallStarted)
	h.tool(turn, "second", contracts.CanonicalEventToolCallStarted)
	h.tool(turn, "first", contracts.CanonicalEventToolCallCompleted)
	// 同一事件流中的文本帧作为消费屏障。
	h.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: turn, TextDelta: "progress"}
	deadline := time.Now().Add(3 * time.Second)
	for {
		snap, err := store.GetSnapshotDataWindow(t.Context(), "s", 10, 30)
		if err != nil {
			t.Fatal(err)
		}
		if n := len(snap.RecentEvents); n > 0 && snap.RecentEvents[n-1].Frame.GetTextDelta() != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no text barrier")
		}
	}
	if len(h.stops) != 0 || len(h.started) != 0 {
		t.Fatal("stopped while parallel tool running")
	}
	h.tool(turn, "second", contracts.CanonicalEventToolCallCompleted)
	select {
	case target := <-h.stops:
		if target != turn {
			t.Fatal(target)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no boundary stop")
	}
	if len(h.started) != 0 {
		t.Fatal("stop request was mistaken for release")
	}
	h.end(turn, corev1.TurnStatus_TURN_STATUS_ABORTED)
	next := h.next(t)
	if !strings.Contains(next.Prompt, "B") || strings.Contains(next.Prompt, "C") || a.ActiveTurnID() != turn || len(h.inserted) != 0 || h.interrupts.Load() != 0 {
		t.Fatal(next)
	}
	h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED) // 旧执行段迟到的终态不能触发追问。
	h.end(next.TurnID, corev1.TurnStatus_TURN_STATUS_COMPLETED)
	follow := h.next(t)
	if follow.Prompt != "C" || follow.TurnID == turn || len(h.started) != 0 {
		t.Fatal(follow)
	}
	snap, err := store.GetSnapshotDataWindow(t.Context(), "s", 20, 60)
	if err != nil {
		t.Fatal(err)
	}
	var settled int
	for _, ev := range snap.RecentEvents {
		if ev.Frame.GetTurnSettled() != nil {
			settled++
			if ev.Frame.GetTurnId() != turn || ev.Frame.GetTurnSettled().GetStatus() != corev1.TurnStatus_TURN_STATUS_COMPLETED {
				t.Fatal(ev)
			}
		}
	}
	if settled != 1 {
		t.Fatalf("logical terminal count %d", settled)
	}
}

func TestBoundarySteerReleaseRace(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result corev1.TurnStatus
	}{
		{"normal completion", corev1.TurnStatus_TURN_STATUS_COMPLETED},
		{"unsolicited abort", corev1.TurnStatus_TURN_STATUS_ABORTED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, h, _, turn := boundaryFixture(t)
			h.stopErr = delivery.ErrBoundaryPassed
			h.tool(turn, "read", contracts.CanonicalEventToolCallStarted)
			h.tool(turn, "read", contracts.CanonicalEventToolCallCompleted)
			h.end(turn, tc.result)
			if tc.result == corev1.TurnStatus_TURN_STATUS_COMPLETED {
				if got := h.next(t); got.Prompt != "B" || a.ActiveTurnID() != turn {
					t.Fatal(got)
				}
				return
			}
			deadline := time.Now().Add(3 * time.Second)
			for !a.delivery.paused.Load() && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if !a.delivery.paused.Load() || len(h.started) > 0 {
				t.Fatal("unsolicited abort resumed the session")
			}
		})
	}
	t.Run("user stop while awaiting release", func(t *testing.T) {
		a, h, _, turn := boundaryFixture(t)
		h.tool(turn, "read", contracts.CanonicalEventToolCallStarted)
		h.tool(turn, "read", contracts.CanonicalEventToolCallCompleted)
		select {
		case <-h.stops:
		case <-time.After(3 * time.Second):
			t.Fatal("missing boundary stop")
		}
		submitDelivery(t, a, "stop", "stop", "", turn)
		clear := submitDelivery(t, a, "clear", "recover", "", "")
		if len(clear.ClearedSteering) != 1 || clear.ClearedSteering[0] != "B" || len(clear.ClearedFollowUp) != 1 || clear.ClearedFollowUp[0] != "C" || len(h.started) > 0 {
			t.Fatal(clear)
		}
	})
}

func TestBoundarySteerNaturalEndAndStop(t *testing.T) {
	t.Run("natural end prioritizes steer", func(t *testing.T) {
		a, h, _, turn := boundaryFixture(t)
		h.end(turn, corev1.TurnStatus_TURN_STATUS_COMPLETED)
		next := h.next(t)
		if next.Prompt != "B" || a.ActiveTurnID() != turn || len(h.stops) != 0 {
			t.Fatal(next)
		}
		h.end(next.TurnID, corev1.TurnStatus_TURN_STATUS_COMPLETED)
		if got := h.next(t); got.Prompt != "C" {
			t.Fatal(got)
		}
	})
	t.Run("user stop wins", func(t *testing.T) {
		a, h, _, turn := boundaryFixture(t)
		submitDelivery(t, a, "stop", "cancel", "", turn)
		h.end(turn, corev1.TurnStatus_TURN_STATUS_ABORTED)
		clear := submitDelivery(t, a, "clear", "recover", "", "")
		if len(clear.ClearedSteering) != 1 || clear.ClearedSteering[0] != "B" || len(clear.ClearedFollowUp) != 1 || clear.ClearedFollowUp[0] != "C" || len(h.started) > 0 {
			t.Fatal(clear)
		}
	})
}
