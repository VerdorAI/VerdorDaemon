package storage

import (
	"errors"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

func TestSessionRecapSQLite(t *testing.T) {
	s, path := openTestStore(t)
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"main", "fork"} {
		rec := &contracts.SessionRecord{SessionID: id, WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO}
		if id == "fork" {
			rec.ForkedFromSessionID = "main"
		}
		check(s.CreateSession(ctx, rec))
	}
	settle := func(turn string) uint64 {
		msg := func(text string, role corev1.MessageRole) *contracts.StoredMessage {
			return &contracts.StoredMessage{TurnID: turn, MessageID: text + turn, Role: role, Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: text + turn}}},
				{Block: &corev1.ContentBlock_Thinking{Thinking: &corev1.ThinkingContentBlock{Thinking: "private"}}},
				{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{InputJson: "secret"}}},
				{Block: &corev1.ContentBlock_ToolResult{ToolResult: &corev1.ToolResultContentBlock{Output: "secret"}}},
				{Block: &corev1.ContentBlock_Attachment{Attachment: &corev1.AttachmentContentBlock{LocalPath: "/secret"}}},
			}}
		}
		_, err := s.CommitTurnTx(ctx, contracts.CommitTurnParams{SessionID: "main", TurnID: turn, Message: msg("q", corev1.MessageRole_MESSAGE_ROLE_USER)})
		check(err)
		empty := ""
		completed := corev1.TurnStatus_TURN_STATUS_COMPLETED
		seq, err := s.AppendEventTx(ctx, "main", &contracts.StoredEvent{EventType: "turn_settled", TurnID: turn, Frame: &corev1.SessionServerFrame{Event: &corev1.SessionServerFrame_TurnSettled{TurnSettled: &corev1.TurnSettledEvent{Status: completed}}}}, msg("a", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT), &contracts.SessionStatusUpdate{ActiveTurnID: &empty, TurnStatus: &completed})
		check(err)
		return seq
	}
	snapshot := func(id string) *contracts.SessionSnapshotData {
		t.Helper()
		snap, err := s.GetSnapshotData(ctx, id, 0)
		check(err)
		return snap
	}
	load := func(seqs ...uint64) *contracts.SessionRecapInput {
		t.Helper()
		in, err := s.LoadSessionRecapInput(ctx, "main", seqs)
		check(err)
		return in
	}
	save := func(g uint64, r *corev1.SessionRecap, want bool) {
		t.Helper()
		ok, err := s.SaveSessionRecap(ctx, "main", g, r)
		check(err)
		if ok != want {
			t.Fatalf("saved=%v want %v", ok, want)
		}
	}
	settle("before")
	first := settle("1")
	before := snapshot("main")
	input := load(first)
	if input == nil || len(input.Turns) != 1 || input.Turns[0] != (contracts.RecapTurn{User: "q1", Assistant: "a1"}) {
		t.Fatalf("unexpected material: %+v", input)
	}
	r := &corev1.SessionRecap{ThroughTurnId: "1", ThroughSeq: first, GeneratedUnixMs: 1, Done: []string{"done"}}
	save(input.Generation, r, true)
	check(s.Close())
	var err error
	s, err = Open(path)
	check(err)
	defer s.Close()
	after := snapshot("main")
	if !proto.Equal(after.Recap, r) || snapshot("fork").Recap != nil || len(before.Messages) != len(after.Messages) || before.LatestSeq != after.LatestSeq || before.Session.UpdatedUnixMs != after.Session.UpdatedUnixMs {
		t.Fatal("restart/fork or timeline isolation failed")
	}
	for i, m := range before.Messages {
		if !proto.Equal(m.ToProto(), after.Messages[i].ToProto()) {
			t.Fatal("recap changed conversation")
		}
	}
	second := settle("2")
	save(input.Generation, r, false)
	next := load(first, second)
	if next == nil || !proto.Equal(next.Previous, r) || len(next.Turns) != 1 || next.Turns[0].User != "q2" {
		t.Fatalf("incremental material: %+v", next)
	}
	// RecentTurns 在保留 Turns 严格增量语义的同时，滚动返回 (valid_after, latest_seq] 内最近最多 3 轮对话。
	if len(next.RecentTurns) != 3 || next.RecentTurns[0].User != "qbefore" || next.RecentTurns[1].User != "q1" || next.RecentTurns[2].User != "q2" {
		t.Fatalf("unexpected recent turns before clear: %+v", next.RecentTurns)
	}
	r.ThroughTurnId = "2"
	r.ThroughSeq = second
	check(s.ClearSessionRecap(ctx, "main"))
	save(next.Generation, r, false)
	if snapshot("main").Recap != nil || load(second) != nil {
		t.Fatal("cleared recap resurrected")
	}
	third := settle("3")
	input = load(second, third)
	if input == nil || len(input.Turns) != 1 || input.Turns[0].User != "q3" {
		t.Fatal("pre-clear material was reused")
	}
	if len(input.RecentTurns) != 1 || input.RecentTurns[0].User != "q3" {
		t.Fatalf("RecentTurns must honor ClearSessionRecap valid_after watermark, got %+v", input.RecentTurns)
	}
	r.ThroughSeq = third
	r.ThroughTurnId = "3"
	save(input.Generation, r, true)
	fourth := settle("4")
	input4 := load(fourth)
	if input4 == nil || len(input4.Turns) != 1 || input4.Turns[0].User != "q4" {
		t.Fatalf("unexpected turn 4 incremental material: %+v", input4)
	}
	if len(input4.RecentTurns) != 2 || input4.RecentTurns[0].User != "q3" || input4.RecentTurns[1].User != "q4" {
		t.Fatalf("expected post-clear recent turns [q3, q4], got %+v", input4.RecentTurns)
	}
	r.ThroughSeq = fourth
	r.ThroughTurnId = "4"
	save(input4.Generation, r, true)
	for _, superseded := range []int{99, 0} {
		_, err = s.sqlDB.ExecContext(ctx, `UPDATE messages SET superseded_by_seq=? WHERE session_id='main' AND turn_id='4'`, superseded)
		check(err)
		save(input4.Generation, r, false)
		if snapshot("main").Recap != nil {
			t.Fatal("rollback or redo restored recap")
		}
	}
	check(s.DeleteSession(ctx, "main"))
	save(input.Generation, r, false)
	if err = s.ClearSessionRecap(ctx, "main"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("clear deleted: %v", err)
	}
	var count int
	check(s.sqlDB.QueryRow(`SELECT count(*) FROM session_recaps`).Scan(&count))
	if count != 0 {
		t.Fatal("orphan recap")
	}
}
