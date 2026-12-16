//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestBug0142TurnSettledPersistsCompletedAfterRetryWithoutStaleFailure(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "pi-retry.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	rec := &contracts.SessionRecord{
		SessionID:     "sess-pi-retry-0142",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
	}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true})
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	t.Cleanup(func() { _ = a.Close(context.Background()) })

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ack, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-start-pi",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"},
		},
	}, ClientIdentity{Kind: "desktop", ID: "desk"})
	if err != nil {
		t.Fatal(err)
	}
	turnID := ack.GetTurnId()

	// 回放重试通知 + 正文输出 + 唯一一次 COMPLETED 终态结算
	h.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventSystemNotice,
		TurnID:        turnID,
		NoticeLevel:   "warning",
		NoticeCode:    "pi_auto_retry",
		NoticeMessage: "正在自动重试（第 1/3 次）：temporary 503",
	}
	h.events <- contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		TurnID:    turnID,
		ItemID:    "text-0",
		TextDelta: "回答完毕",
	}
	h.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventSystemNotice,
		TurnID:        turnID,
		NoticeLevel:   "info",
		NoticeCode:    "pi_auto_retry_succeeded",
		NoticeMessage: "自动重试已恢复",
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     turnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if a.ActiveTurnID() == "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if a.ActiveTurnID() != "" {
		t.Fatal("turn did not settle")
	}

	// 核对持久化会话摘要（模拟重新打开会话与侧栏列表拉取）
	reloaded, err := store.GetSession(t.Context(), rec.SessionID)
	if err != nil || reloaded == nil {
		t.Fatalf("reload session failed: rec=%+v err=%v", reloaded, err)
	}
	if reloaded.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected persisted TurnStatus COMPLETED, got %v", reloaded.TurnStatus)
	}

	snap, err := store.GetSnapshotDataWindow(t.Context(), rec.SessionID, 20, 40)
	if err != nil {
		t.Fatal(err)
	}
	var settledCount int
	for _, ev := range snap.RecentEvents {
		if ts := ev.Frame.GetTurnSettled(); ts != nil {
			settledCount++
			if ts.GetStatus() != corev1.TurnStatus_TURN_STATUS_COMPLETED || ts.GetErrorMessage() != "" {
				t.Fatalf("unexpected TurnSettled frame: %+v", ts)
			}
		}
	}
	if settledCount != 1 {
		t.Fatalf("expected exactly 1 TurnSettled frame, got %d", settledCount)
	}
}
