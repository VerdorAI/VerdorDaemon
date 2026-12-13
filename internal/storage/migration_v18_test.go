package storage

import (
	"context"
	"slices"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestDeliveryPreviewUpgrade(t *testing.T) {
	s, _ := deliveryStore(t)
	defer s.Close()
	ctx := context.Background()
	// 预览版同一回合合并两条排队消息，且预留了未消费的第三条。
	event := protowire.AppendString(protowire.AppendTag(nil, 4, protowire.BytesType), "你好")
	for _, id := range []string{"a", "b"} {
		event = protowire.AppendString(protowire.AppendTag(event, 7, protowire.BytesType), id)
	}
	frame := protowire.AppendBytes(protowire.AppendTag(nil, 13, protowire.BytesType), event)
	if _, err := s.sqlDB.Exec(`DELETE FROM schema_migrations WHERE version=18;
 UPDATE schema_migrations SET name='session_deliveries' WHERE version=13;
 DROP TABLE workspace_preset_members; DROP TABLE workspace_presets;
 INSERT INTO session_deliveries(session_id,client_cmd_id,client_id,client_kind,intent,target_turn_id,text,state,seq) VALUES ('s','c','cli','desktop','follow_up','t','next','pending',2);
 INSERT INTO events(session_id,seq,event_type,timestamp_unix_ms,frame_proto) VALUES('s',1,'user_turn_committed',1,?)`, frame); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := runMigrations(ctx, s.sqlDB); err != nil {
			t.Fatal(err)
		}
		var raw []byte
		if err := s.sqlDB.QueryRow(`SELECT frame_proto FROM events WHERE session_id='s' AND seq=1`).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var got corev1.SessionServerFrame
		if err := proto.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		turn := got.GetUserTurnCommitted()
		if turn.GetPrompt() != "你好" || turn.GetRequestedModel() != nil || !slices.Equal(turn.GetSourceDeliveryIds(), []string{"a", "b"}) {
			t.Fatal(turn)
		}
		if _, err := s.ListWorkspacePresets(ctx); err != nil {
			t.Fatal(err)
		}
		if row, err := s.GetDelivery(ctx, "s", "c"); err != nil || row == nil || row.Text != "next" {
			t.Fatalf("lost delivery: %v %v", row, err)
		}
	}
}
