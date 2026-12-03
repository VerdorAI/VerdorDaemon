package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestSQLiteStoreLifecycleWALAndRestartRecovery(t *testing.T) {
	store, dbPath := openTestStore(t)
	ctx := context.Background()

	// 验证 0600 文件权限与数据库初始完整性（WAL 模式）。
	info, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db file: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("database.sqlite3 perm = %04o, want 0600", info.Mode().Perm())
	}
	if err := store.IntegrityCheck(ctx); err != nil {
		t.Fatalf("IntegrityCheck failed: %v", err)
	}

	now := time.Now().UnixMilli()
	sess := &contracts.SessionRecord{
		SessionID:      "sess-001",
		Title:          "Refactor Storage",
		WorkspaceRoot:  "/tmp/ws-alpha",
		EffectiveCWD:   "/tmp/ws-alpha/.wt/feat",
		WorktreePath:   "/tmp/ws-alpha/.wt/feat",
		WorktreeBranch: "feat/storage",
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		HarnessCapabilities: &corev1.HarnessCapabilities{
			SupportsSteer:           true,
			SupportsFollowUp:        true,
			SupportsApprovalRewrite: true,
			SupportsCheckpointUndo:  true,
			UsesCoreModelCatalog:    true,
			SupportsSessionResume:   true,
			SupportsStreaming:       true,
			SupportsToolApproval:    true,
		},
		ExternalSessionID: "ext-1",
		Instruction: contracts.InstructionSnapshot{
			Source:   corev1.InstructionSource_INSTRUCTION_SOURCE_VERDOR,
			Path:     "/home/u/.verdor/daemon/AGENTS.md",
			Content:  "Always write clean Go code.",
			SHA256:   "deadbeef",
			ByteSize: 27,
		},
		ModelProvider: "gateway",
		ModelID:       "claude-sonnet",
		ConfigOptions: []*corev1.SessionConfigOption{
			{
				Id:           "thought_level",
				Name:         "Thinking Level",
				Category:     "thought_level",
				Kind:         "select",
				CurrentValue: "high",
				Choices: []*corev1.SessionConfigChoice{
					{Value: "low", Label: "Low"},
					{Value: "high", Label: "High"},
				},
			},
			{
				Id:          "fast_mode",
				Name:        "Fast Mode",
				Category:    "speed",
				Kind:        "boolean",
				CurrentBool: true,
			},
		},
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}

	if err := store.CreateSession(ctx, sess); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	// 重复创建相同主键的会话必须返回 ErrAlreadyExists。
	if err := store.CreateSession(ctx, sess); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on duplicate session, got %v", err)
	}

	// 1. CommitTurnTx 原子写入 seq=1、用户消息、提交事件并置状态为 RUNNING。
	userMsg := &contracts.StoredMessage{
		MessageID:     "msg-u1",
		TurnID:        "turn-1",
		Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks:        []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "Fix the bug"}}}},
		CreatedUnixMs: now + 10,
	}
	seq1, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess-001",
		TurnID:          "turn-1",
		ClientCmdID:     "cmd-1",
		ClientID:        "cli-1",
		Message:         userMsg,
		TimestampUnixMs: now + 10,
	})
	if err != nil {
		t.Fatalf("CommitTurnTx failed: %v", err)
	}
	if seq1 != 1 {
		t.Fatalf("expected seq=1, got %d", seq1)
	}

	// 2. AppendEventTx 写入携带多内容块（thinking/tool_use/tool_result/text）的助手消息与用量增量。
	assistantMsg := &contracts.StoredMessage{
		MessageID: "msg-a1",
		TurnID:    "turn-1",
		Role:      corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks: []*corev1.ContentBlock{
			{Block: &corev1.ContentBlock_Thinking{Thinking: &corev1.ThinkingContentBlock{Thinking: "Analyzing root cause", Signature: "sig-1"}}},
			{Block: &corev1.ContentBlock_ToolUse{ToolUse: &corev1.ToolUseContentBlock{ToolCallId: "tc-1", ToolName: "read_file", InputJson: `{"path":"main.go"}`}}},
			{Block: &corev1.ContentBlock_ToolResult{ToolResult: &corev1.ToolResultContentBlock{ToolCallId: "tc-1", ToolName: "read_file", Output: "package main", IsError: false}}},
			{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "Fixed!"}}},
		},
		CreatedUnixMs: now + 20,
	}
	completed := corev1.TurnStatus_TURN_STATUS_COMPLETED
	emptyTurn := ""
	undoCnt := uint32(2)
	settledEv := &contracts.StoredEvent{
		TurnID:          "turn-1",
		EventType:       "turn_settled",
		TimestampUnixMs: now + 20,
		Frame: &corev1.SessionServerFrame{
			TurnId: "turn-1",
			Event: &corev1.SessionServerFrame_TurnSettled{
				TurnSettled: &corev1.TurnSettledEvent{
					Status:    completed,
					UndoCount: undoCnt,
				},
			},
		},
	}
	seq2, err := store.AppendEventTx(ctx, "sess-001", settledEv, assistantMsg, &contracts.SessionStatusUpdate{
		ActiveTurnID: &emptyTurn,
		TurnStatus:   &completed,
		UndoCount:    &undoCnt,
		UsageDelta: &contracts.UsageTotals{
			InputTokens:      1000,
			OutputTokens:     250,
			CacheReadTokens:  400,
			CacheWriteTokens: 100,
			ThoughtTokens:    320,
			CostUSD:          0.0125,
		},
		UpdatedUnixMs: now + 20,
	})
	if err != nil {
		t.Fatalf("AppendEventTx failed: %v", err)
	}
	if seq2 != 2 || settledEv.Frame.GetSeq() != 2 {
		t.Fatalf("expected seq=2 written back to frame, got seq2=%d frame.Seq=%d", seq2, settledEv.Frame.GetSeq())
	}

	// 记录一条待裁决审批，验证重启快照中包含该条目。
	if err := store.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID:      "appr-1",
		SessionID:       "sess-001",
		TurnID:          "turn-1",
		ToolCallID:      "tc-2",
		ToolName:        "shell",
		InputJSON:       `{"cmd":"rm -rf build"}`,
		Reason:          "destructive command",
		SupportsRewrite: true,
		CreatedUnixMs:   now + 25,
	}); err != nil {
		t.Fatalf("RecordApproval failed: %v", err)
	}

	// 模拟守护进程重启：关闭后重新打开 database.sqlite3。
	if err := store.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	reopened, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen Open(%s) failed: %v", dbPath, err)
	}
	defer func() { _ = reopened.Close() }()

	snap, err := reopened.GetSnapshotData(ctx, "sess-001", 50)
	if err != nil {
		t.Fatalf("GetSnapshotData after restart failed: %v", err)
	}
	if snap.LatestSeq != 2 || snap.Session.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("unexpected restored session state: seq=%d status=%v", snap.LatestSeq, snap.Session.TurnStatus)
	}
	if snap.Session.Instruction.Content != "Always write clean Go code." || snap.Session.Instruction.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_VERDOR {
		t.Fatalf("instruction snapshot not restored: %+v", snap.Session.Instruction)
	}
	if snap.Session.Usage.InputTokens != 1000 || snap.Session.Usage.OutputTokens != 250 || snap.Session.Usage.ThoughtTokens != 320 || snap.Session.UndoCount != 2 {
		t.Fatalf("usage/undo not restored: usage=%+v undo=%d", snap.Session.Usage, snap.Session.UndoCount)
	}
	if len(snap.Session.ConfigOptions) != 2 || snap.Session.ConfigOptions[0].GetCurrentValue() != "high" || !snap.Session.ConfigOptions[1].GetCurrentBool() {
		t.Fatalf("config options not restored: %+v", snap.Session.ConfigOptions)
	}
	if len(snap.Messages) != 2 || len(snap.Messages[1].Blocks) != 4 {
		t.Fatalf("structured ContentBlocks not restored: %+v", snap.Messages)
	}
	if snap.Messages[1].Blocks[0].GetThinking().GetThinking() != "Analyzing root cause" ||
		snap.Messages[1].Blocks[1].GetToolUse().GetToolName() != "read_file" ||
		snap.Messages[1].Blocks[2].GetToolResult().GetOutput() != "package main" ||
		snap.Messages[1].Blocks[3].GetText().GetText() != "Fixed!" {
		t.Fatalf("restored ContentBlocks mismatch: %+v", snap.Messages[1].Blocks)
	}
	if len(snap.PendingApprovals) != 1 || snap.PendingApprovals[0].ApprovalID != "appr-1" {
		t.Fatalf("pending approvals not restored: %+v", snap.PendingApprovals)
	}
	if len(snap.RecentEvents) != 2 || snap.RecentEvents[0].Seq != 1 || snap.RecentEvents[1].Seq != 2 {
		t.Fatalf("recent events not restored in ascending seq order: %+v", snap.RecentEvents)
	}

	// ListEventsAfter(afterSeq=1) 仅返回 seq=2。
	afterEvs, err := reopened.ListEventsAfter(ctx, "sess-001", 1, 10)
	if err != nil || len(afterEvs) != 1 || afterEvs[0].Seq != 2 {
		t.Fatalf("ListEventsAfter(1) = (%+v, %v), want [seq=2]", afterEvs, err)
	}

	// ListSessions 按 workspace_root 过滤。
	list, total, err := reopened.ListSessions(ctx, "/tmp/ws-alpha", 10, 0)
	if err != nil || total != 1 || len(list) != 1 {
		t.Fatalf("ListSessions = (%d, %d, %v), want 1", len(list), total, err)
	}

	// DeleteSession 级联删除关联的消息、事件与审批记录。
	if err := reopened.DeleteSession(ctx, "sess-001"); err != nil {
		t.Fatalf("DeleteSession failed: %v", err)
	}
	if _, err := reopened.GetSession(ctx, "sess-001"); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after DeleteSession, got %v", err)
	}
}

func TestSQLiteStoreCorruptedNeverDeletes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "corrupt.sqlite3")
	garbage := []byte("NOT A VALID SQLITE DATABASE HEADER - CORRUPTED BYTES")
	if err := os.WriteFile(dbPath, garbage, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(dbPath); err == nil {
		t.Fatal("expected Open to fail on corrupted SQLite file")
	}

	// 损坏文件必须原封不动保留（绝不自动删除或覆盖重建）。
	after, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("corrupted file should not have been deleted: %v", err)
	}
	if string(after) != string(garbage) {
		t.Fatalf("corrupted file was modified unexpectedly")
	}
}

func TestSQLiteStorePluginGrantsRoundTrip(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open(:memory:) failed: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	rec := &contracts.PluginGrantRecord{
		WorkspaceRoot:      "/tmp/ws-plugin",
		PluginID:           "repo-helper",
		ManifestHash:       "sha256-deadbeef",
		GrantedPermissions: []string{"network:api.example.com", "secret:token"},
		Trusted:            true,
		Enabled:            true,
	}
	if err := store.UpsertPluginGrant(ctx, rec); err != nil {
		t.Fatalf("UpsertPluginGrant failed: %v", err)
	}

	got, err := store.GetPluginGrant(ctx, "/tmp/ws-plugin", "repo-helper")
	if err != nil {
		t.Fatalf("GetPluginGrant failed: %v", err)
	}
	if !got.Trusted || !got.Enabled || got.ManifestHash != "sha256-deadbeef" || len(got.GrantedPermissions) != 2 {
		t.Fatalf("unexpected grant record: %+v", got)
	}

	all, err := store.ListPluginGrants(ctx, "/tmp/ws-plugin")
	if err != nil || len(all) != 1 {
		t.Fatalf("ListPluginGrants failed: len=%d err=%v", len(all), err)
	}

	if err := store.DeletePluginGrant(ctx, "/tmp/ws-plugin", "repo-helper"); err != nil {
		t.Fatalf("DeletePluginGrant failed: %v", err)
	}
	if _, err := store.GetPluginGrant(ctx, "/tmp/ws-plugin", "repo-helper"); err != contracts.ErrNotFound {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}
