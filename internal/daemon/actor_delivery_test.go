//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type deliveryHarness struct {
	*mockHarnessSession
	started    chan contracts.TurnInput
	inserted   chan string
	interrupts atomic.Int32
}

func (h *deliveryHarness) StartTurn(_ context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	h.started <- in
	return contracts.TurnHandle{TurnID: in.TurnID}, nil
}
func (h *deliveryHarness) SteerTurn(_ context.Context, turnID, text string) error {
	h.inserted <- turnID + ":" + text
	return nil
}
func (h *deliveryHarness) Interrupt(context.Context, string, string) error {
	h.interrupts.Add(1)
	return nil
}
func (h *deliveryHarness) FollowUp(context.Context, string) error {
	panic("unexpected engine follow-up")
}

func deliveryFixture(t *testing.T, merge bool) (*SessionActor, *deliveryHarness, *storage.SQLiteStore) {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "delivery.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := &contracts.SessionRecord{SessionID: "s", WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX}
	if err = store.CreateSession(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	h := &deliveryHarness{mockHarnessSession: newMockHarnessSession(rec.HarnessKind, &corev1.HarnessCapabilities{SupportsSteer: true}), started: make(chan contracts.TurnInput, 8), inserted: make(chan string, 8)}
	a := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h, DeliverySettings: func() (bool, bool) { return merge, merge }})
	t.Cleanup(func() { _ = a.Close(context.Background()) })
	return a, h, store
}

func deliveryCommand(a *SessionActor, kind, id, text, target string) (*corev1.SendSessionCommandResponse, error) {
	req := &corev1.SendSessionCommandRequest{ClientCmdId: id, SessionId: "s"}
	switch kind {
	case "start":
		req.Command = &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: text}}
	case "steer":
		req.Command = &corev1.SendSessionCommandRequest_Steer{Steer: &corev1.SteerCommand{Text: text, ExpectedTurnId: target}}
	case "follow":
		req.Command = &corev1.SendSessionCommandRequest_FollowUp{FollowUp: &corev1.FollowUpCommand{Text: text, ExpectedTurnId: target}}
	case "stop":
		req.Command = &corev1.SendSessionCommandRequest_Interrupt{Interrupt: &corev1.InterruptCommand{TurnId: target}}
	case "clear":
		req.Command = &corev1.SendSessionCommandRequest_ClearQueue{ClearQueue: &corev1.ClearQueueCommand{}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return a.SendCommand(ctx, req, ClientIdentity{Kind: "desktop", ID: "alice"})
}

func submitDelivery(t *testing.T, a *SessionActor, kind, id, text, target string) *corev1.SendSessionCommandResponse {
	t.Helper()
	ack, err := deliveryCommand(a, kind, id, text, target)
	if err != nil {
		t.Fatal(kind, err)
	}
	return ack
}

func TestDeliveryWholeTurnBoundary(t *testing.T) {
	for _, merge := range []bool{false, true} {
		t.Run(map[bool]string{true: "merged", false: "fifo"}[merge], func(t *testing.T) {
			a, h, store := deliveryFixture(t, merge)
			turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
			if got := <-h.started; got.Prompt != "A" {
				t.Fatal(got)
			}
			ack := submitDelivery(t, a, "follow", "c", "C", turn)
			if dup := submitDelivery(t, a, "follow", "c", "C", turn); dup.Seq != ack.Seq || dup.Status != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE {
				t.Fatal(dup)
			}
			if _, err := deliveryCommand(a, "follow", "c", "changed", turn); status.Code(err) != codes.AlreadyExists {
				t.Fatal(err)
			}
			submitDelivery(t, a, "follow", "d", "D", turn)
			if _, err := deliveryCommand(a, "steer", "stale", "B", "wrong"); status.Code(err) != codes.FailedPrecondition {
				t.Fatal(err)
			}
			submitDelivery(t, a, "steer", "b", "B", turn)
			select {
			case in := <-h.inserted:
				if in != turn+":B" {
					t.Fatal(in)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("missing injection")
			}
			// 观察驱动回执完成的持久化屏障，不按时间猜测事件顺序。
			deadline := time.Now().Add(3 * time.Second)
			for {
				r, err := store.GetDelivery(t.Context(), "s", "b")
				if err != nil {
					t.Fatal(err)
				}
				if r.State == "accepted" {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal(r)
				}
			}
			if len(h.started) != 0 || a.ActiveTurnID() != turn || h.interrupts.Load() != 0 {
				t.Fatal("insertion started or cancelled a turn")
			}
			h.events <- contracts.CanonicalEvent{TurnID: turn, Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
			var next contracts.TurnInput
			select {
			case next = <-h.started:
			case <-time.After(3 * time.Second):
				t.Fatal("follow-up not started")
			}
			want := "C"
			if merge {
				want = "C\n\nD"
			}
			if next.Prompt != want || next.TurnID == turn || h.interrupts.Load() != 0 {
				t.Fatal(next)
			}
			r, err := store.GetDelivery(t.Context(), "s", "c")
			if err != nil || r.TurnID != next.TurnID || r.State != "started" {
				t.Fatal(r, err)
			}
			if !merge {
				h.events <- contracts.CanonicalEvent{TurnID: next.TurnID, Kind: contracts.CanonicalEventTurnSettled, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED}
				select {
				case last := <-h.started:
					if last.Prompt != "D" {
						t.Fatal(last)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("missing D")
				}
			}
		})
	}
}

func TestDeliveryStopAndRestore(t *testing.T) {
	a, h, store := deliveryFixture(t, false)
	turn := submitDelivery(t, a, "start", "a", "A", "").TurnId
	<-h.started
	submitDelivery(t, a, "follow", "c", "C", turn)
	submitDelivery(t, a, "stop", "x", "", turn)
	if h.interrupts.Load() != 1 || !a.delivery.paused.Load() {
		t.Fatal("stop should pause the queue")
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	rec, err := store.GetSession(t.Context(), "s")
	if err != nil {
		t.Fatal(err)
	}
	restored := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	defer restored.Close(context.Background())
	dup := submitDelivery(t, restored, "follow", "c", "C", turn)
	if dup.Status != corev1.CommandAckStatus_COMMAND_ACK_STATUS_DUPLICATE || !restored.delivery.paused.Load() {
		t.Fatal(dup)
	}
	clear := submitDelivery(t, restored, "clear", "recover", "", "")
	if len(clear.ClearedFollowUp) != 1 || clear.ClearedFollowUp[0] != "C" || len(h.started) != 0 {
		t.Fatal(clear)
	}
}

func TestBug0133DeliveryRichPayloadRestoreDisplayAndDispatch(t *testing.T) {
	a, h, store := deliveryFixture(t, false)
	turn := submitDelivery(t, a, "start", "t1", "第一轮", "").TurnId
	<-h.started

	imgBytes := []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// 纯图片附件（无正文）+ Mentions + 模型覆盖入队，验证 SQLite payload_json 持久化与重启恢复。
	if _, err := a.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "rich-q1",
		Command: &corev1.SendSessionCommandRequest_FollowUp{
			FollowUp: &corev1.FollowUpCommand{
				Text:           "",
				ExpectedTurnId: turn,
				Mentions:       []string{"docs/spec.md"},
				ModelProvider:  "anthropic",
				ModelId:        "claude-sonnet-4",
				Attachments: []*corev1.TurnAttachment{
					{
						Name:      "shot.png",
						MimeType:  "image/png",
						Kind:      corev1.AttachmentKind_ATTACHMENT_KIND_IMAGE,
						Data:      imgBytes,
						SizeBytes: uint64(len(imgBytes)),
					},
				},
			},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"}); err != nil {
		t.Fatalf("enqueue rich follow-up: %v", err)
	}

	// 模拟当前轮次自然结束前直接停机重启（保留 pending 状态）。
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateSessionMeta(ctx, &contracts.SessionRecord{
		SessionID:     "s",
		WorkspaceRoot: a.session.WorkspaceRoot,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CODEX,
		ActiveTurnID:  "",
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}); err != nil {
		t.Fatal(err)
	}

	snapData, err := store.GetSnapshotDataWindow(ctx, "s", 10, 50)
	if err != nil {
		t.Fatalf("get snapshot: %v", err)
	}
	pool := &DaemonCorePool{store: store, actors: map[string]*SessionActor{}}
	qSnap := pool.deliverySnapshot(snapData)
	if !qSnap.GetPaused() || len(qSnap.GetFollowUp()) != 1 || qSnap.GetFollowUp()[0] != "shot.png" {
		t.Fatalf("expected restored attachment display text shot.png in snapshot, got %+v", qSnap)
	}

	rec, err := store.GetSession(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	restored := NewSessionActor(SessionActorConfig{Session: rec, Store: store, Harness: h})
	defer restored.Close(context.Background())

	if _, err := restored.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "s",
		ClientCmdId: "resume-rich",
		Command: &corev1.SendSessionCommandRequest_ManageDelivery{
			ManageDelivery: &corev1.ManageDeliveryCommand{ResumeQueue: true},
		},
	}, ClientIdentity{Kind: "desktop", ID: "alice"}); err != nil {
		t.Fatalf("resume restored rich delivery: %v", err)
	}

	select {
	case next := <-h.started:
		if len(next.Mentions) != 1 || next.Mentions[0] != "docs/spec.md" {
			t.Fatalf("restored mentions lost: %+v", next.Mentions)
		}
		if next.ModelProvider != "anthropic" || next.ModelID != "claude-sonnet-4" {
			t.Fatalf("restored model override lost: %s/%s", next.ModelProvider, next.ModelID)
		}
		if len(next.Attachments) != 1 || next.Attachments[0].Name != "shot.png" || string(next.Attachments[0].Data) != string(imgBytes) {
			t.Fatalf("restored attachment lost: %+v", next.Attachments)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for resumed rich delivery turn")
	}
}
