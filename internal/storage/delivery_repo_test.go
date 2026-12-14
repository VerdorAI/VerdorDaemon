package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func deliveryEvent() *contracts.StoredEvent {
	return &contracts.StoredEvent{EventType: "delivery", Frame: &corev1.SessionServerFrame{}}
}

func deliveryStore(t *testing.T) (*SQLiteStore, string) {
	t.Helper()
	s, path := openTestStore(t)
	for _, id := range []string{"s", "other"} {
		if err := s.CreateSession(context.Background(), &contracts.SessionRecord{SessionID: id, WorkspaceRoot: t.TempDir()}); err != nil {
			t.Fatal(err)
		}
	}
	return s, path
}

func TestDeliveryMigrationAndRecovery(t *testing.T) {
	ctx := context.Background()
	s, path := deliveryStore(t)
	// 模拟升级前已有会话的 v17 库。
	if _, err := s.sqlDB.Exec(`DROP TABLE session_deliveries; DELETE FROM schema_migrations WHERE version = 18`); err != nil {
		t.Fatal(err)
	}
	reopen := func() {
		t.Helper()
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		var err error
		s, err = Open(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	reopen()
	defer func() { _ = s.Close() }()
	if got, err := s.GetDelivery(ctx, "s", "z"); err != nil || got != nil {
		t.Fatalf("missing: %+v, %v", got, err)
	}
	r := contracts.DeliveryRecord{SessionID: "s", ClientCmdID: "z", ClientID: "c", ClientKind: "desktop", Intent: "steer", TargetTurnID: "t", Text: "你好", State: "dispatching"}
	if seq, err := s.AppendDeliveryTx(ctx, r, deliveryEvent()); err != nil || seq != 1 {
		t.Fatalf("append: %d, %v", seq, err)
	}
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		state := "dispatching"
		if id == "a" || id == "e" {
			state = "pending"
		}
		if _, err := s.AppendDeliveryTx(ctx, contracts.DeliveryRecord{SessionID: "s", ClientCmdID: id, State: state}, deliveryEvent()); err != nil {
			t.Fatal(err)
		}
	}
	for id, state := range map[string]string{"z": "unknown", "c": "accepted", "d": "rejected", "e": "cleared"} {
		if _, err := s.UpdateDeliveriesTx(ctx, "s", []string{id}, state, deliveryEvent()); err != nil {
			t.Fatal(err)
		}
	}
	reopen()
	if seq, err := s.AppendDeliveryTx(ctx, r, deliveryEvent()); err != nil || seq != 1 {
		t.Fatalf("retry: %d, %v", seq, err)
	}
	changed := r
	changed.Text += "!"
	if _, err := s.AppendDeliveryTx(ctx, changed, deliveryEvent()); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("conflict: %v", err)
	}
	changed.SessionID = "other"
	if seq, err := s.AppendDeliveryTx(ctx, changed, deliveryEvent()); err != nil || seq != 1 {
		t.Fatalf("other session: %d, %v", seq, err)
	}
	r.Seq, r.State = 1, "unknown"
	got, err := s.ListDeliveries(ctx, "s")
	if err != nil || len(got) != 4 || !reflect.DeepEqual(got[0], r) || got[1].ClientCmdID != "a" || got[2].ClientCmdID != "b" || got[3].ClientCmdID != "d" || got[3].State != "rejected" {
		t.Fatalf("recovered: %+v, %v", got, err)
	}
	snapshot, err := s.GetSnapshotDataWindow(ctx, "s", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.LatestSeq != 10 || !reflect.DeepEqual(snapshot.Deliveries, got) {
		t.Fatalf("snapshot seq=%d deliveries=%+v, want seq=10 deliveries=%+v", snapshot.LatestSeq, snapshot.Deliveries, got)
	}
	if events, err := s.ListEventsAfter(ctx, "s", 0, 20); err != nil || len(events) != 10 {
		t.Fatalf("events: %d, %v", len(events), err)
	}
}

func TestDeliveryAtomicTransitions(t *testing.T) {
	ctx := context.Background()
	s, _ := deliveryStore(t)
	r := contracts.DeliveryRecord{SessionID: "s", ClientCmdID: "a", State: "pending"}
	// 非法 UTF-8 使事件在投递写入后序列化失败。
	bad := func() *contracts.StoredEvent {
		e := deliveryEvent()
		e.Frame.TurnId = "\xff"
		return e
	}
	if _, err := s.AppendDeliveryTx(ctx, r, bad()); err == nil {
		t.Fatal("invalid event accepted")
	}
	if got, err := s.GetDelivery(ctx, "s", "a"); err != nil || got != nil {
		t.Fatalf("append leaked: %+v, %v", got, err)
	}
	for _, id := range []string{"a", "b"} {
		r.ClientCmdID = id
		if _, err := s.AppendDeliveryTx(ctx, r, deliveryEvent()); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		ids   []string
		state string
		event *contracts.StoredEvent
	}{
		{[]string{"a"}, "cleared", nil},
		{[]string{"a"}, "cleared", bad()},
		{[]string{"a"}, "started", deliveryEvent()},
		{[]string{"a"}, "accepted", deliveryEvent()},
		{[]string{"a", "missing"}, "cleared", deliveryEvent()},
	} {
		if _, err := s.UpdateDeliveriesTx(ctx, "s", tc.ids, tc.state, tc.event); err == nil {
			t.Fatalf("invalid transition succeeded: %+v", tc)
		}
	}
	params := contracts.CommitTurnParams{SessionID: "s", TurnID: "t", DeliveryIDs: []string{"a", "a"}}
	if _, err := s.CommitTurnTx(ctx, params); err == nil {
		t.Fatal("duplicate ID accepted")
	}
	params.DeliveryIDs = []string{"a", "b"}
	params.Event = bad()
	if _, err := s.CommitTurnTx(ctx, params); err == nil {
		t.Fatal("invalid turn event accepted")
	}
	results := make(chan error, 2)
	for _, turn := range []string{"t1", "t2"} {
		go func(id string) {
			_, err := s.CommitTurnTx(ctx, contracts.CommitTurnParams{SessionID: "s", TurnID: id, DeliveryIDs: params.DeliveryIDs})
			results <- err
		}(turn)
	}
	if first, second := <-results, <-results; (first == nil) == (second == nil) {
		t.Fatalf("expected one commit: %v, %v", first, second)
	}
	events, err := s.ListEventsAfter(ctx, "s", 2, 10)
	if err != nil || len(events) != 1 || events[0].Seq != 3 || events[0].TurnID == "" {
		t.Fatalf("commit events: %+v, %v", events, err)
	}
	for _, id := range params.DeliveryIDs {
		got, err := s.GetDelivery(ctx, "s", id)
		if err != nil || got == nil || got.State != "started" || got.TurnID != events[0].TurnID {
			t.Fatalf("binding: %+v, %v", got, err)
		}
	}
}
