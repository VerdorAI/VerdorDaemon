package storage

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestSnapshotRecentEventsBounded(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := context.Background()
	const sid = "snapshot-event-budget"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sid,
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}); err != nil {
		t.Fatal(err)
	}
	// 用纯主会话帧覆盖历史补扫路径；它们不应再被当作子代理事件补回。
	const count = maxSnapshotRecentEvents + 5
	for i := 0; i < count; i++ {
		_, err := store.AppendEventTx(ctx, sid, &contracts.StoredEvent{
			EventType: "text_delta",
			Frame: &corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_TextDelta{
				TextDelta: &corev1.TextDeltaEvent{Delta: "正文"},
			}},
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
	}
	for limit, want := range map[uint32]int{0: defaultRecentEventLimit, 7: 7, ^uint32(0): maxSnapshotRecentEvents} {
		snap, err := store.GetSnapshotDataWindow(ctx, sid, 0, limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(snap.RecentEvents) != want {
			t.Fatalf("limit %d: got %d events, want %d", limit, len(snap.RecentEvents), want)
		}
		for i, event := range snap.RecentEvents {
			if event.Seq != uint64(count-want+i+1) {
				t.Fatalf("limit %d: unexpected seq %d at %d", limit, event.Seq, i)
			}
		}
	}
}
