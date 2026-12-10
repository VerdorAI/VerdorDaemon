package storage

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestRollbackRepoAndExternalPurgeOutbox(t *testing.T) {
	store, _ := openTestStore(t)

	ctx := context.Background()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-rb-1",
		Title:         "rollback test",
		WorkspaceRoot: "/tmp/ws",
		EffectiveCWD:  "/tmp/ws",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		HarnessCapabilities: &corev1.HarnessCapabilities{
			SupportsConversationRollback: true,
		},
		ExternalSessionID: "ext-cur",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	// 验证能力字段持久化。
	gotSess, err := store.GetSession(ctx, "sess-rb-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if !gotSess.HarnessCapabilities.GetSupportsConversationRollback() {
		t.Fatalf("expected SupportsConversationRollback persisted as true")
	}

	// 写入两轮消息与检查点。
	seq1, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID: "sess-rb-1",
		TurnID:    "turn-1",
		Message: &contracts.StoredMessage{
			MessageID: "msg-u1",
			TurnID:    "turn-1",
			Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
			Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "hello 1"}}}},
		},
	})
	if err != nil {
		t.Fatalf("CommitTurnTx turn-1: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID: "sess-rb-1",
		TurnID:    "turn-1",
		TurnSeq:   seq1,
	}); err != nil {
		t.Fatalf("SaveTurnCheckpoint turn-1: %v", err)
	}

	seq2, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID: "sess-rb-1",
		TurnID:    "turn-2",
		Message: &contracts.StoredMessage{
			MessageID: "msg-u2",
			TurnID:    "turn-2",
			Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
			Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "hello 2"}}}},
		},
	})
	if err != nil {
		t.Fatalf("CommitTurnTx turn-2: %v", err)
	}
	if err := store.SaveTurnCheckpoint(ctx, contracts.TurnRollbackAnchor{
		SessionID:         "sess-rb-1",
		TurnID:            "turn-2",
		TurnSeq:           seq2,
		PreTurnExternalID: "ext-snap-before-turn-2",
	}); err != nil {
		t.Fatalf("SaveTurnCheckpoint turn-2: %v", err)
	}

	// 原子软归档 turn-2。
	newExtID := "ext-work-after-rb"
	rbSeq, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:            "sess-rb-1",
		RolledBackTurnIDs:    []string{"turn-2"},
		NewExternalSessionID: &newExtID,
		NewUndoCount:         1,
		NewRedoCount:         1,
		RedoStackJSON:        `[{"rollback_event_seq":3,"rolled_back_turn_ids":["turn-2"]}]`,
		Event: &contracts.StoredEvent{
			EventType: "session_rolled_back",
			TurnID:    "turn-2",
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_SessionRolledBack{
					SessionRolledBack: &corev1.SessionRolledBackEvent{
						Mode:              corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
						TargetTurnId:      "turn-2",
						RolledBackTurnIds: []string{"turn-2"},
						UndoCount:         1,
						RedoCount:         1,
					},
				},
			},
		},
		Purges: []contracts.PendingExternalPurge{
			{
				PurgeID:           "purge-1",
				OriginSessionID:   "sess-rb-1",
				HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				ExternalSessionID: "ext-old-discarded",
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitRollbackTx: %v", err)
	}
	if rbSeq <= seq2 {
		t.Fatalf("rollback seq %d must be strictly greater than seq2 %d", rbSeq, seq2)
	}

	// 活跃主线快照必须过滤掉 superseded_by_seq > 0 的消息。
	snap, err := store.GetSnapshotData(ctx, "sess-rb-1", 50)
	if err != nil {
		t.Fatalf("GetSnapshotData: %v", err)
	}
	if len(snap.Messages) != 1 || snap.Messages[0].TurnID != "turn-1" {
		t.Fatalf("active messages = %d, want only turn-1", len(snap.Messages))
	}
	if snap.Session.RedoCount != 1 || snap.Session.ExternalSessionID != newExtID {
		t.Fatalf("session after rollback = redo:%d ext:%q", snap.Session.RedoCount, snap.Session.ExternalSessionID)
	}

	// 验证发件箱可查到待清理任务并可标记完成。
	due, err := store.ListDueExternalPurges(ctx, 0, 10)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	if len(due) != 1 || due[0].PurgeID != "purge-1" {
		t.Fatalf("due purges = %+v, want purge-1", due)
	}
	if err := store.CompleteExternalPurge(ctx, "purge-1"); err != nil {
		t.Fatalf("CompleteExternalPurge: %v", err)
	}

	// 原子 Redo 恢复 turn-2。
	origExtID := "ext-cur"
	redoSeq, err := store.CommitRedoTx(ctx, contracts.CommitRedoParams{
		SessionID:            "sess-rb-1",
		RollbackEventSeq:     rbSeq,
		RestoredTurnIDs:      []string{"turn-2"},
		NewExternalSessionID: &origExtID,
		NewUndoCount:         2,
		NewRedoCount:         0,
		RedoStackJSON:        "[]",
		Event: &contracts.StoredEvent{
			EventType: "session_redone",
			Frame: &corev1.SessionServerFrame{
				Event: &corev1.SessionServerFrame_SessionRedone{
					SessionRedone: &corev1.SessionRedoneEvent{
						UndoCount: 2,
						RedoCount: 0,
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CommitRedoTx: %v", err)
	}
	if redoSeq <= rbSeq {
		t.Fatalf("redo seq %d must be strictly greater than rbSeq %d", redoSeq, rbSeq)
	}

	activeMsgs, err := store.ListAllActiveMessages(ctx, "sess-rb-1")
	if err != nil {
		t.Fatalf("ListAllActiveMessages: %v", err)
	}
	if len(activeMsgs) != 2 || activeMsgs[1].TurnID != "turn-2" {
		t.Fatalf("active messages after redo = %d, want 2", len(activeMsgs))
	}
}
