package storage

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// TestBug0148LongConversationPaginationCompleteness 验证 BUG 0148 持久化与游标分页层契约：
// 1. 80 轮长对话（含不同轮次相同文案与超长单条消息触发 2 MiB 字节预算截断）经首屏快照 + 游标翻页后，
//    按时间顺序 100% 还原全部 U001..U080 用户消息与对应助手回复，零缺失、零重复、零乱序；
// 2. 跨页边界将单轮用户与助手拆在不同页时，游标严格单调递减，合并后仍保持完整回合关联；
// 3. 回退（CommitRollbackTx）与重做（CommitRedoTx）后，分页窗口严格排除被软归档轮次且重做可完整恢复。
func TestBug0148LongConversationPaginationCompleteness(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()
	const sessionID = "sess-bug-0148-long"

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sessionID,
		Title:         "BUG 0148 Long History",
		WorkspaceRoot: "/tmp/ws-bug-0148",
		EffectiveCWD:  "/tmp/ws-bug-0148",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	const totalTurns = 80
	type manifestEntry struct {
		turnID    string
		userMsgID string
		userText  string
		asstMsgID string
	}
	manifest := make([]manifestEntry, 0, totalTurns)

	for i := 1; i <= totalTurns; i++ {
		turnID := fmt.Sprintf("turn-%03d", i)
		userMsgID := fmt.Sprintf("u-msg-%03d", i)
		asstMsgID := fmt.Sprintf("a-msg-%03d", i)

		// 故意让第 10 轮与第 55 轮使用完全相同的用户文案，验证不同回合不因内容相同被误去重。
		userText := fmt.Sprintf("U%03d 长对话历史校验消息", i)
		if i == 10 || i == 55 {
			userText = "继续"
		}
		// 故意让第 37 轮与第 63 轮的助手回复超过 1.3 MiB，触发 2 MiB 软字节预算提前截断分页。
		asstText := fmt.Sprintf("A%03d 对应回复", i)
		if i == 37 || i == 63 {
			asstText = fmt.Sprintf("A%03d-", i) + strings.Repeat("X", 1350*1024)
		}

		userMsg := &contracts.StoredMessage{
			MessageID:     userMsgID,
			SessionID:     sessionID,
			TurnID:        turnID,
			Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
			CreatedUnixMs: now + int64(i*2-1),
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: userText}}},
			},
		}
		if _, err := store.AppendEventTx(ctx, sessionID, nil, userMsg, nil); err != nil {
			t.Fatalf("append user turn %d failed: %v", i, err)
		}

		asstMsg := &contracts.StoredMessage{
			MessageID:     asstMsgID,
			SessionID:     sessionID,
			TurnID:        turnID,
			Role:          corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
			CreatedUnixMs: now + int64(i*2),
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: asstText}}},
			},
		}
		if _, err := store.AppendEventTx(ctx, sessionID, nil, asstMsg, nil); err != nil {
			t.Fatalf("append assistant turn %d failed: %v", i, err)
		}

		manifest = append(manifest, manifestEntry{
			turnID:    turnID,
			userMsgID: userMsgID,
			userText:  userText,
			asstMsgID: asstMsgID,
		})
	}

	// 1. 核对持久化基线：活跃主线必须包含全部 160 条消息。
	allActive, err := store.ListAllActiveMessages(ctx, sessionID)
	if err != nil {
		t.Fatalf("ListAllActiveMessages failed: %v", err)
	}
	if len(allActive) != totalTurns*2 {
		t.Fatalf("expected %d persisted active messages, got %d", totalTurns*2, len(allActive))
	}

	// 2. 用奇数 pageLimit=15（刻意在每页边界拆半单轮 user/assistant）从首屏快照逐页向上翻至第一条消息。
	collectViaPagination := func(pageLimit uint32) []*contracts.StoredMessage {
		t.Helper()
		snap, err := store.GetSnapshotDataWindow(ctx, sessionID, pageLimit, 200)
		if err != nil {
			t.Fatalf("GetSnapshotDataWindow failed: %v", err)
		}
		collected := append([]*contracts.StoredMessage(nil), snap.Messages...)
		hasMore := snap.HasMoreMessages
		cursor := snap.OldestMessageSeq
		pages := 1

		for hasMore {
			if cursor == 0 {
				t.Fatalf("hasMore=true but cursor=0 after %d pages", pages)
			}
			page, err := store.ListSessionMessages(ctx, sessionID, cursor, pageLimit)
			if err != nil {
				t.Fatalf("ListSessionMessages(beforeSeq=%d) failed: %v", cursor, err)
			}
			if len(page.Messages) == 0 {
				if page.HasMore {
					t.Fatalf("empty page returned with HasMore=true at beforeSeq=%d", cursor)
				}
				break
			}
			// 游标必须严格递减，绝不出现重叠或跳过。
			if page.OldestSeq >= cursor {
				t.Fatalf("non-decreasing cursor: prev=%d next=%d", cursor, page.OldestSeq)
			}
			if page.Messages[len(page.Messages)-1].Seq >= cursor {
				t.Fatalf("page tail seq %d >= cursor %d", page.Messages[len(page.Messages)-1].Seq, cursor)
			}
			collected = append(page.Messages, collected...)
			cursor = page.OldestSeq
			hasMore = page.HasMore
			pages++
			if pages > 200 {
				t.Fatalf("pagination exceeded safety bound at cursor=%d", cursor)
			}
		}
		return collected
	}

	got := collectViaPagination(15)
	if len(got) != totalTurns*2 {
		t.Fatalf("expected %d paginated messages, got %d", totalTurns*2, len(got))
	}

	seenIDs := make(map[string]struct{}, len(got))
	var gotUsers []*contracts.StoredMessage
	for idx, m := range got {
		if _, dup := seenIDs[m.MessageID]; dup {
			t.Fatalf("duplicate message %s at index %d", m.MessageID, idx)
		}
		seenIDs[m.MessageID] = struct{}{}
		if idx > 0 && m.Seq <= got[idx-1].Seq {
			t.Fatalf("messages out of order at %d: prev seq=%d cur seq=%d", idx, got[idx-1].Seq, m.Seq)
		}
		if m.Role == corev1.MessageRole_MESSAGE_ROLE_USER {
			gotUsers = append(gotUsers, m)
		}
	}

	if len(gotUsers) != totalTurns {
		t.Fatalf("expected %d user messages, got %d", totalTurns, len(gotUsers))
	}
	for i, want := range manifest {
		um := gotUsers[i]
		if um.MessageID != want.userMsgID || um.TurnID != want.turnID {
			t.Fatalf("user[%d] mismatch: want (%s, %s), got (%s, %s)", i, want.userMsgID, want.turnID, um.MessageID, um.TurnID)
		}
		if len(um.Blocks) == 0 || um.Blocks[0].GetText().GetText() != want.userText {
			t.Fatalf("user[%d] text mismatch: want %q, got %q", i, want.userText, um.Blocks[0].GetText().GetText())
		}
	}

	// 3. 回退末尾 5 轮（turn-076..turn-080）后翻页遍历：仅剩 75 轮且绝不复活被回退轮次。
	rollbackSeq, err := store.CommitRollbackTx(ctx, contracts.CommitRollbackParams{
		SessionID:         sessionID,
		RolledBackTurnIDs: []string{"turn-076", "turn-077", "turn-078", "turn-079", "turn-080"},
		NewUndoCount:      75,
		NewRedoCount:      1,
		TimestampUnixMs:   now + 10_000,
	})
	if err != nil {
		t.Fatalf("CommitRollbackTx failed: %v", err)
	}

	afterRollback := collectViaPagination(20)
	if len(afterRollback) != 75*2 {
		t.Fatalf("expected %d messages after rollback, got %d", 75*2, len(afterRollback))
	}
	for _, m := range afterRollback {
		if m.TurnID >= "turn-076" {
			t.Fatalf("rolled back message %s (%s) unexpectedly resurrected", m.MessageID, m.TurnID)
		}
	}

	// 4. 重做（CommitRedoTx）恢复全部 5 轮后，再次分页遍历应完整还原全部 80 轮。
	if _, err := store.CommitRedoTx(ctx, contracts.CommitRedoParams{
		SessionID:        sessionID,
		RollbackEventSeq: rollbackSeq,
		RestoredTurnIDs:  []string{"turn-076", "turn-077", "turn-078", "turn-079", "turn-080"},
		NewUndoCount:     80,
		NewRedoCount:     0,
		TimestampUnixMs:  now + 20_000,
	}); err != nil {
		t.Fatalf("CommitRedoTx failed: %v", err)
	}

	afterRedo := collectViaPagination(20)
	if len(afterRedo) != totalTurns*2 {
		t.Fatalf("expected %d messages after redo, got %d", totalTurns*2, len(afterRedo))
	}
}
