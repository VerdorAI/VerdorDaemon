package storage

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func TestSQLiteStoreConcurrentResolveApprovalFirstDecisionWins(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := context.Background()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-race",
		WorkspaceRoot: "/tmp/ws-race",
		EffectiveCWD:  "/tmp/ws-race",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}); err != nil {
		t.Fatal(err)
	}

	if err := store.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID: "appr-race",
		SessionID:  "sess-race",
		TurnID:     "turn-1",
		ToolCallID: "tc-race",
		ToolName:   "shell",
		InputJSON:  `{"cmd":"echo hi"}`,
	}); err != nil {
		t.Fatal(err)
	}

	const workers = 32
	var (
		wg               sync.WaitGroup
		winnerCount      atomic.Int32
		alreadyResCount  atomic.Int32
		winnerClientMu   sync.Mutex
		observedWinnerID string
		errCh            = make(chan error, workers)
	)

	startBarrier := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBarrier
			clientID := fmt.Sprintf("client-%02d", idx)
			kind := corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW
			if idx%2 == 1 {
				kind = corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY
			}
			rec, alreadyResolved, err := store.ResolveApproval(ctx, "appr-race", contracts.ApprovalDecision{
				Kind:   kind,
				Reason: "decision from " + clientID,
			}, clientID, time.Now().UnixMilli())
			if err != nil {
				errCh <- err
				return
			}
			if !alreadyResolved {
				winnerCount.Add(1)
				if rec.ResolvedByClientID != clientID {
					errCh <- fmt.Errorf("winner record client mismatch: got %q want %q", rec.ResolvedByClientID, clientID)
					return
				}
			} else {
				alreadyResCount.Add(1)
			}

			winnerClientMu.Lock()
			if observedWinnerID == "" {
				observedWinnerID = rec.ResolvedByClientID
			} else if observedWinnerID != rec.ResolvedByClientID {
				errCh <- fmt.Errorf("inconsistent winner seen: %q vs %q", observedWinnerID, rec.ResolvedByClientID)
			}
			winnerClientMu.Unlock()
		}(i)
	}

	close(startBarrier)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent ResolveApproval error: %v", err)
	}
	if winnerCount.Load() != 1 {
		t.Fatalf("expected exactly 1 winner, got %d", winnerCount.Load())
	}
	if alreadyResCount.Load() != workers-1 {
		t.Fatalf("expected %d alreadyResolved, got %d", workers-1, alreadyResCount.Load())
	}

	pending, err := store.ListPendingApprovals(ctx, "sess-race")
	if err != nil || len(pending) != 0 {
		t.Fatalf("expected 0 pending approvals after resolution, got (%d, %v)", len(pending), err)
	}
}

func TestSQLiteStoreConcurrentAppendEventMonotonicSeq(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := context.Background()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-seq",
		WorkspaceRoot: "/tmp/ws-seq",
		EffectiveCWD:  "/tmp/ws-seq",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}); err != nil {
		t.Fatal(err)
	}

	const totalEvents = 40
	var wg sync.WaitGroup
	seqCh := make(chan uint64, totalEvents)
	errCh := make(chan error, totalEvents)

	for i := 0; i < totalEvents; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ev := &contracts.StoredEvent{
				TurnID:    "turn-seq",
				EventType: "text_delta",
				Frame: &corev1.SessionServerFrame{
					TurnId: "turn-seq",
					Event: &corev1.SessionServerFrame_TextDelta{
						TextDelta: &corev1.TextDeltaEvent{
							ItemId: "item-1",
							Delta:  fmt.Sprintf("chunk-%d", idx),
						},
					},
				},
			}
			seq, err := store.AppendEventTx(ctx, "sess-seq", ev, nil, nil)
			if err != nil {
				errCh <- err
				return
			}
			seqCh <- seq
		}(i)
	}

	wg.Wait()
	close(seqCh)
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent AppendEventTx failed: %v", err)
	}

	seen := make(map[uint64]bool, totalEvents)
	for seq := range seqCh {
		if seen[seq] {
			t.Fatalf("duplicate seq assigned: %d", seq)
		}
		seen[seq] = true
	}
	for s := uint64(1); s <= totalEvents; s++ {
		if !seen[s] {
			t.Fatalf("missing seq %d in monotonic sequence 1..%d", s, totalEvents)
		}
	}
}
