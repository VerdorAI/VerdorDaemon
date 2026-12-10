package bamboo

import (
	"context"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBambooRollbackLosslessMemoryStoreRebuild(t *testing.T) {
	sess := newBambooSession(nil, nil, contracts.OpenSessionOptions{SessionID: "sess-bamboo-rb"}, "p", "m", "medium", "ask")
	strat := sess.RollbackStrategy()
	if !strat.Capabilities().SupportsConversation || strat.Capabilities().RequiresPreTurnCapture {
		t.Fatalf("unexpected bamboo rollback capabilities: %+v", strat.Capabilities())
	}

	largePayload := strings.Repeat("VERDOR_FULL_FILE_LINE\n", 4000) // ~88 KiB 模拟大段 ToolResult 原文
	turn1 := []*contracts.StoredMessage{
		{
			MessageID: "u1",
			TurnID:    "t1",
			Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
			Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "read big file"}}}},
		},
		{
			MessageID: "a1",
			TurnID:    "t1",
			Role:      corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_Thinking{Thinking: &corev1.ThinkingContentBlock{Thinking: "step 1", Signature: "sig-xyz"}}},
				{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{ToolCallId: "tc1", ToolName: "read_file", InputJson: `{"path":"a.go"}`}}},
				{Block: &corev1.ContentBlock_ToolResult{ToolResult: &corev1.ToolResultContentBlock{ToolCallId: "tc1", ToolName: "read_file", Output: largePayload}}},
				{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "done reading"}}},
			},
		},
	}

	ctx := context.Background()
	if _, err := strat.Rollback(ctx, false, contracts.TurnRollbackAnchor{TurnID: "t2"}, turn1); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	loaded, err := sess.sessionStore.Load(ctx, sess.storeKey)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// 应拆出：user("read big file") -> assistant(thinking+tool_use) -> user(tool_result) -> assistant("done reading")
	if len(loaded) != 4 {
		t.Fatalf("loaded messages = %d, want 4", len(loaded))
	}

	// 回退到首轮（isFirstTurn=true）应彻底清空 MemoryStore。
	if _, err := strat.Rollback(ctx, true, contracts.TurnRollbackAnchor{TurnID: "t1"}, nil); err != nil {
		t.Fatalf("Rollback first turn: %v", err)
	}
	exists, err := sess.sessionStore.Exists(ctx, sess.storeKey)
	if err != nil {
		t.Fatalf("Exists: %v", err)
	}
	if exists {
		t.Fatalf("expected empty MemoryStore after rolling back turn 1")
	}

	// Redo 应完整恢复全部 4 条消息。
	if _, err := strat.Redo(ctx, contracts.RollbackRedoToken{}, turn1); err != nil {
		t.Fatalf("Redo: %v", err)
	}
	restored, err := sess.sessionStore.Load(ctx, sess.storeKey)
	if err != nil {
		t.Fatalf("Load after redo: %v", err)
	}
	if len(restored) != 4 {
		t.Fatalf("restored messages = %d, want 4", len(restored))
	}
}
