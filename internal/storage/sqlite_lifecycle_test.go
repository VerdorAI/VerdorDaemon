package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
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
		DeniedPermissions:  []string{"workspace:write"},
		Trusted:            true,
		Enabled:            true,
		EnabledMode:        contracts.PluginEnabledModeDefault,
	}
	if err := store.UpsertPluginGrant(ctx, rec); err != nil {
		t.Fatalf("UpsertPluginGrant failed: %v", err)
	}

	got, err := store.GetPluginGrant(ctx, "/tmp/ws-plugin", "repo-helper")
	if err != nil {
		t.Fatalf("GetPluginGrant failed: %v", err)
	}
	if !got.Trusted || !got.Enabled || got.ManifestHash != "sha256-deadbeef" ||
		len(got.GrantedPermissions) != 2 || len(got.DeniedPermissions) != 1 ||
		got.DeniedPermissions[0] != "workspace:write" ||
		got.EnabledMode != contracts.PluginEnabledModeDefault {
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

func TestGetSnapshotDataPreservesFullActiveTurnWhenRecentLimitExceeded(t *testing.T) {
	store, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open(:memory:) failed: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-loop",
		Title:         "Long Loop Session",
		WorkspaceRoot: "/tmp/ws-loop",
		EffectiveCWD:  "/tmp/ws-loop",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	userMsg := &contracts.StoredMessage{
		MessageID:     "msg-loop-u1",
		TurnID:        "turn-loop",
		Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
		Blocks:        []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "Run long loop"}}}},
		CreatedUnixMs: now + 1,
	}
	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID:       "sess-loop",
		TurnID:          "turn-loop",
		ClientCmdID:     "cmd-loop",
		ClientID:        "cli-loop",
		Message:         userMsg,
		TimestampUnixMs: now + 1,
	}); err != nil {
		t.Fatalf("CommitTurnTx failed: %v", err)
	}

	// 追加早期工具调用 + 10 条流式 delta，然后用小于总数的 recentEventLimit=4 取快照，
	// 验证活跃轮次早期工具调用事件仍被完整保留，不被尾部 LIMIT 截断（BUG 0011）。
	toolEv := &contracts.StoredEvent{
		TurnID:          "turn-loop",
		EventType:       "tool_call_started",
		TimestampUnixMs: now + 2,
		Frame: &corev1.SessionServerFrame{
			SessionId: "sess-loop",
			TurnId:    "turn-loop",
			Event: &corev1.SessionServerFrame_ToolCallStarted{
				ToolCallStarted: &corev1.ToolCallStartedEvent{
					ToolCallId: "tc-early",
					ToolName:   "read_file",
					InputJson:  `{"path":"README.md"}`,
				},
			},
		},
	}
	if _, err := store.AppendEventTx(ctx, "sess-loop", toolEv, nil, nil); err != nil {
		t.Fatalf("AppendEventTx toolEv failed: %v", err)
	}

	for i := 0; i < 8; i++ {
		deltaEv := &contracts.StoredEvent{
			TurnID:          "turn-loop",
			EventType:       "text_delta",
			TimestampUnixMs: now + 3 + int64(i),
			Frame: &corev1.SessionServerFrame{
				SessionId: "sess-loop",
				TurnId:    "turn-loop",
				Event: &corev1.SessionServerFrame_TextDelta{
					TextDelta: &corev1.TextDeltaEvent{ItemId: "a1", Delta: "chunk"},
				},
			},
		}
		if _, err := store.AppendEventTx(ctx, "sess-loop", deltaEv, nil, nil); err != nil {
			t.Fatalf("AppendEventTx delta %d failed: %v", i, err)
		}
	}

	snap, err := store.GetSnapshotData(ctx, "sess-loop", 4)
	if err != nil {
		t.Fatalf("GetSnapshotData failed: %v", err)
	}
	if len(snap.RecentEvents) < 9 {
		t.Fatalf("expected active turn prefix events preserved beyond limit=4, got %d", len(snap.RecentEvents))
	}
	foundEarlyTool := false
	for _, ev := range snap.RecentEvents {
		if ev.EventType == "tool_call_started" && ev.Frame.GetToolCallStarted().GetToolCallId() == "tc-early" {
			foundEarlyTool = true
			break
		}
	}
	if !foundEarlyTool {
		t.Fatalf("expected tc-early tool_call_started to be preserved in RecentEvents")
	}
}

func TestSnapshotWindowAndListSessionMessagesCursorPagination(t *testing.T) {
	ctx := context.Background()
	store, _ := openTestStore(t)
	now := time.Now().UnixMilli()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-paged",
		Title:         "Paged History",
		WorkspaceRoot: "/tmp/ws-paged",
		EffectiveCWD:  "/tmp/ws-paged",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_PI,
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	// 写入 5 条历史消息，使总体积超过 2 MiB 软预算，验证快照只取近期窗口、其余通过游标分页懒加载。
	largeChunkA := strings.Repeat("A", 1300*1024) // ~1.3 MiB
	largeChunkB := strings.Repeat("B", 1300*1024) // ~1.3 MiB
	fixtures := []struct {
		id     string
		turnID string
		role   corev1.MessageRole
		text   string
	}{
		{"m1", "t1", corev1.MessageRole_MESSAGE_ROLE_USER, "turn1 user"},
		{"m2", "t1", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, largeChunkA},
		{"m3", "t2", corev1.MessageRole_MESSAGE_ROLE_USER, "turn2 user"},
		{"m4", "t2", corev1.MessageRole_MESSAGE_ROLE_ASSISTANT, largeChunkB},
		{"m5", "t3", corev1.MessageRole_MESSAGE_ROLE_USER, "turn3 user"},
	}

	for i, fx := range fixtures {
		msg := &contracts.StoredMessage{
			MessageID:     fx.id,
			SessionID:     "sess-paged",
			TurnID:        fx.turnID,
			Role:          fx.role,
			CreatedUnixMs: now + int64(i+1),
			Blocks: []*corev1.ContentBlock{
				{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: fx.text}}},
			},
		}
		if _, err := store.AppendEventTx(ctx, "sess-paged", nil, msg, nil); err != nil {
			t.Fatalf("AppendEventTx %s failed: %v", fx.id, err)
		}
	}

	// 1. 首屏快照受 2 MiB 软预算约束，只取到 m5、m4、m3（不把 1.3 MiB 的 m2 也塞入首屏）。
	snap, err := store.GetSnapshotDataWindow(ctx, "sess-paged", 0, 10)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow failed: %v", err)
	}
	if !snap.HasMoreMessages {
		t.Fatal("expected HasMoreMessages=true for >2 MiB session history")
	}
	if len(snap.Messages) != 3 {
		t.Fatalf("expected recent 3 messages [m3 m4 m5], got %d", len(snap.Messages))
	}
	if snap.Messages[0].MessageID != "m3" || snap.Messages[2].MessageID != "m5" {
		t.Fatalf("unexpected snapshot window order: %s..%s", snap.Messages[0].MessageID, snap.Messages[2].MessageID)
	}
	if snap.OldestMessageSeq != snap.Messages[0].Seq {
		t.Fatalf("expected OldestMessageSeq=%d, got %d", snap.Messages[0].Seq, snap.OldestMessageSeq)
	}

	// 2. 使用 OldestMessageSeq 游标向前分页，应拿到剩余更早消息 [m1 m2] 且 HasMore=false。
	page, err := store.ListSessionMessages(ctx, "sess-paged", snap.OldestMessageSeq, 20)
	if err != nil {
		t.Fatalf("ListSessionMessages failed: %v", err)
	}
	if page.HasMore {
		t.Fatalf("expected HasMore=false on final older page")
	}
	if len(page.Messages) != 2 || page.Messages[0].MessageID != "m1" || page.Messages[1].MessageID != "m2" {
		t.Fatalf("unexpected older page messages: %+v", page.Messages)
	}

	// 3. 若显式指定条数 limit=1，应逐条游标倒序翻页且不丢失任何记录。
	page1, err := store.ListSessionMessages(ctx, "sess-paged", 0, 1)
	if err != nil {
		t.Fatalf("ListSessionMessages limit=1 failed: %v", err)
	}
	if !page1.HasMore || len(page1.Messages) != 1 || page1.Messages[0].MessageID != "m5" {
		t.Fatalf("unexpected page1: %+v", page1)
	}
}

func TestMigrationV8AndRuntimeSnapshotHydration(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "v8-runtime.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.IntegrityCheck(ctx); err != nil {
		t.Fatalf("IntegrityCheck failed: %v", err)
	}

	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-v8",
		Title:         "新对话",
		WorkspaceRoot: "/tmp/ws-v8",
		EffectiveCWD:  "/tmp/ws-v8",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	// 验证 user_renamed 持久化与局部更新。
	renamed := true
	newTitle := "手工标题"
	if err := store.UpdateSessionBasicMetadata(ctx, "sess-v8", contracts.SessionBasicMetadataUpdate{
		Title:       &newTitle,
		UserRenamed: &renamed,
	}); err != nil {
		t.Fatalf("UpdateSessionBasicMetadata failed: %v", err)
	}
	gotSess, err := store.GetSession(ctx, "sess-v8")
	if err != nil {
		t.Fatalf("GetSession failed: %v", err)
	}
	if !gotSess.UserRenamed || gotSess.Title != "手工标题" {
		t.Fatalf("unexpected UserRenamed/Title: %+v", gotSess)
	}

	// 验证 approvals 新增 4 列写入、读取及 ToPendingProto 映射。
	if err := store.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID:      "appr-v8-1",
		SessionID:       "sess-v8",
		TurnID:          "turn-1",
		ToolCallID:      "tc-1",
		ToolName:        "elicitation",
		InputJSON:       `{"type":"object"}`,
		Reason:          "请授权",
		SupportsRewrite: true,
		InteractionKind: "elicitation_url",
		SubagentID:      "sub-1",
		SubagentTitle:   "子代理A",
		ElicitationID:   "elicit-1",
		ElicitationURL:  "https://example.com/auth",
		CreatedUnixMs:   now,
	}); err != nil {
		t.Fatalf("RecordApproval failed: %v", err)
	}

	// 写入子代理更新与斜杠命令更新事件。
	appendFrame := func(evType string, ev *corev1.SessionServerFrame) {
		t.Helper()
		if _, err := store.AppendEventTx(ctx, "sess-v8", &contracts.StoredEvent{
			SessionID:       "sess-v8",
			TurnID:          "turn-1",
			EventType:       evType,
			TimestampUnixMs: now,
			Frame:           ev,
		}, nil, nil); err != nil {
			t.Fatalf("AppendEventTx(%s) failed: %v", evType, err)
		}
	}
	appendFrame(string(contracts.CanonicalEventSubagentUpdated), &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_SubagentUpdated{
			SubagentUpdated: &corev1.SubagentUpdatedEvent{
				Subagent: &corev1.ExternalSubagentSnapshot{
					SubagentId:      "sub-run",
					RecognitionTier: "acp_native",
					Title:           "运行中子代理",
					State:           "running",
					CanCancel:       true,
				},
			},
		},
	})
	appendFrame(string(contracts.CanonicalEventSubagentUpdated), &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_SubagentUpdated{
			SubagentUpdated: &corev1.SubagentUpdatedEvent{
				Subagent: &corev1.ExternalSubagentSnapshot{
					SubagentId:      "sub-idle",
					RecognitionTier: "acp_native",
					Title:           "已完成子代理",
					State:           "idle",
				},
			},
		},
	})
	appendFrame(string(contracts.CanonicalEventSubagentUpdated), &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_SubagentUpdated{
			SubagentUpdated: &corev1.SubagentUpdatedEvent{
				Subagent: &corev1.ExternalSubagentSnapshot{
					SubagentId:      "sub-req",
					RecognitionTier: "acp_native",
					Title:           "待审批子代理",
					State:           "requires_action",
				},
			},
		},
	})
	appendFrame(string(contracts.CanonicalEventAvailableCommandsUpdated), &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_AvailableCommandsUpdated{
			AvailableCommandsUpdated: &corev1.AvailableCommandsUpdatedEvent{
				Commands: []*corev1.SlashCommandInfo{
					{Name: "old", Available: true, Source: "acp_agent"},
				},
			},
		},
	})
	appendFrame(string(contracts.CanonicalEventAvailableCommandsUpdated), &corev1.SessionServerFrame{
		Event: &corev1.SessionServerFrame_AvailableCommandsUpdated{
			AvailableCommandsUpdated: &corev1.AvailableCommandsUpdatedEvent{
				Commands: []*corev1.SlashCommandInfo{
					{Name: "review", Description: "审查变更", Usage: "/review <scope>", Available: true, Source: "acp_agent"},
				},
			},
		},
	})

	// 无活跃回合时，running / requires_action 应收敛为 unknown，idle 保留不变，commands 取最新一条。
	snap, err := store.GetSnapshotDataWindow(ctx, "sess-v8", 10, 10)
	if err != nil {
		t.Fatalf("GetSnapshotDataWindow failed: %v", err)
	}
	if len(snap.PendingApprovals) != 1 {
		t.Fatalf("expected 1 pending approval, got %d", len(snap.PendingApprovals))
	}
	pa := snap.PendingApprovals[0].ToPendingProto()
	if pa.GetSubagentId() != "sub-1" || pa.GetSubagentTitle() != "子代理A" ||
		pa.GetElicitationId() != "elicit-1" || pa.GetElicitationUrl() != "https://example.com/auth" {
		t.Fatalf("unexpected pending approval proto fields: %+v", pa)
	}
	if len(snap.ExternalSubagents) != 3 {
		t.Fatalf("expected 3 external subagents, got %d", len(snap.ExternalSubagents))
	}
	if snap.ExternalSubagents[0].GetState() != "unknown" ||
		snap.ExternalSubagents[1].GetState() != "idle" ||
		snap.ExternalSubagents[2].GetState() != "unknown" {
		t.Fatalf("expected stale states converged to unknown on cold snapshot: %+v", snap.ExternalSubagents)
	}
	if len(snap.AvailableCommands) != 1 || snap.AvailableCommands[0].GetName() != "review" {
		t.Fatalf("expected latest available command 'review', got %+v", snap.AvailableCommands)
	}

	// 有活跃回合时，LoadSessionRuntimeSnapshots 保留 running / requires_action。
	liveSubs, liveCmds, err := store.LoadSessionRuntimeSnapshots(ctx, "sess-v8", true)
	if err != nil {
		t.Fatalf("LoadSessionRuntimeSnapshots failed: %v", err)
	}
	if len(liveSubs) != 3 || liveSubs[0].GetState() != "running" || liveSubs[2].GetState() != "requires_action" {
		t.Fatalf("expected active states preserved when hasActiveTurn=true: %+v", liveSubs)
	}
	if len(liveCmds) != 1 || liveCmds[0].GetUsage() != "/review <scope>" {
		t.Fatalf("unexpected live commands: %+v", liveCmds)
	}
}
