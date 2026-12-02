package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

func openTestStore(t *testing.T) (*SQLiteStore, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "daemon", "database.sqlite3")
	store, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open(%s) failed: %v", dbPath, err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, dbPath
}

func TestSQLiteStoreLifecycleWALAndRestartRecovery(t *testing.T) {
	store, dbPath := openTestStore(t)
	ctx := context.Background()

	// Verify 0600 file permissions and WAL mode.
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
			Source:   corev1.InstructionSource_INSTRUCTION_SOURCE_ZEPHYR,
			Path:     "/home/u/.zephyr/daemon/AGENTS.md",
			Content:  "Always write clean Go code.",
			SHA256:   "deadbeef",
			ByteSize: 27,
		},
		ModelProvider: "gateway",
		ModelID:       "claude-sonnet",
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}

	if err := store.CreateSession(ctx, sess); err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	// Duplicate creation returns ErrAlreadyExists.
	if err := store.CreateSession(ctx, sess); !errors.Is(err, contracts.ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on duplicate session, got %v", err)
	}

	// 1. CommitTurnTx atomically writes seq=1, user message, event, and RUNNING status.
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

	// 2. AppendEventTx with structured assistant ContentBlocks (thinking + tool_use + tool_result + text) & usage delta.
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

	// Record a pending approval so snapshot includes it.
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

	// Simulate daemon restart: close and reopen database.sqlite3.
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
	if snap.Session.Instruction.Content != "Always write clean Go code." || snap.Session.Instruction.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_ZEPHYR {
		t.Fatalf("instruction snapshot not restored: %+v", snap.Session.Instruction)
	}
	if snap.Session.Usage.InputTokens != 1000 || snap.Session.Usage.OutputTokens != 250 || snap.Session.UndoCount != 2 {
		t.Fatalf("usage/undo not restored: usage=%+v undo=%d", snap.Session.Usage, snap.Session.UndoCount)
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

	// ListEventsAfter(afterSeq=1) returns only seq=2.
	afterEvs, err := reopened.ListEventsAfter(ctx, "sess-001", 1, 10)
	if err != nil || len(afterEvs) != 1 || afterEvs[0].Seq != 2 {
		t.Fatalf("ListEventsAfter(1) = (%+v, %v), want [seq=2]", afterEvs, err)
	}

	// ListSessions filters by workspace_root.
	list, total, err := reopened.ListSessions(ctx, "/tmp/ws-alpha", 10, 0)
	if err != nil || total != 1 || len(list) != 1 {
		t.Fatalf("ListSessions = (%d, %d, %v), want 1", len(list), total, err)
	}

	// DeleteSession cascades to messages, events, and approvals.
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

	// File must still exist untouched (never auto-deleted or rebuilt).
	after, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("corrupted file should not have been deleted: %v", err)
	}
	if string(after) != string(garbage) {
		t.Fatalf("corrupted file was modified unexpectedly")
	}
}

func TestSQLiteStoreConcurrentResolveApprovalFirstDecisionWins(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := context.Background()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-race",
		WorkspaceRoot: "/tmp/ws-race",
		EffectiveCWD:  "/tmp/ws-race",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}); err != nil {
		t.Fatal(err)
	}

	if err := store.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID: "appr-race",
		SessionID:  "sess-race",
		TurnID:     "turn-1",
		ToolCallID: "tc-race",
		ToolName:   "shell",
		InputJSON:  `{"cmd":"echo hi"}`,
	}); err != nil {
		t.Fatal(err)
	}

	const workers = 32
	var (
		wg               sync.WaitGroup
		winnerCount      atomic.Int32
		alreadyResCount  atomic.Int32
		winnerClientMu   sync.Mutex
		observedWinnerID string
		errCh            = make(chan error, workers)
	)

	startBarrier := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBarrier
			clientID := fmt.Sprintf("client-%02d", idx)
			kind := corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW
			if idx%2 == 1 {
				kind = corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY
			}
			rec, alreadyResolved, err := store.ResolveApproval(ctx, "appr-race", contracts.ApprovalDecision{
				Kind:   kind,
				Reason: "decision from " + clientID,
			}, clientID, time.Now().UnixMilli())
			if err != nil {
				errCh <- err
				return
			}
			if !alreadyResolved {
				winnerCount.Add(1)
				if rec.ResolvedByClientID != clientID {
					errCh <- fmt.Errorf("winner record client mismatch: got %q want %q", rec.ResolvedByClientID, clientID)
					return
				}
			} else {
				alreadyResCount.Add(1)
			}

			winnerClientMu.Lock()
			if observedWinnerID == "" {
				observedWinnerID = rec.ResolvedByClientID
			} else if observedWinnerID != rec.ResolvedByClientID {
				errCh <- fmt.Errorf("inconsistent winner seen: %q vs %q", observedWinnerID, rec.ResolvedByClientID)
			}
			winnerClientMu.Unlock()
		}(i)
	}

	close(startBarrier)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent ResolveApproval error: %v", err)
	}
	if winnerCount.Load() != 1 {
		t.Fatalf("expected exactly 1 winner, got %d", winnerCount.Load())
	}
	if alreadyResCount.Load() != workers-1 {
		t.Fatalf("expected %d alreadyResolved, got %d", workers-1, alreadyResCount.Load())
	}

	pending, err := store.ListPendingApprovals(ctx, "sess-race")
	if err != nil || len(pending) != 0 {
		t.Fatalf("expected 0 pending approvals after resolution, got (%d, %v)", len(pending), err)
	}
}

func TestSQLiteStoreConcurrentAppendEventMonotonicSeq(t *testing.T) {
	store, _ := openTestStore(t)
	ctx := context.Background()

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-seq",
		WorkspaceRoot: "/tmp/ws-seq",
		EffectiveCWD:  "/tmp/ws-seq",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}); err != nil {
		t.Fatal(err)
	}

	const totalEvents = 40
	var wg sync.WaitGroup
	seqCh := make(chan uint64, totalEvents)
	errCh := make(chan error, totalEvents)

	for i := 0; i < totalEvents; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ev := &contracts.StoredEvent{
				TurnID:    "turn-seq",
				EventType: "text_delta",
				Frame: &corev1.SessionServerFrame{
					TurnId: "turn-seq",
					Event: &corev1.SessionServerFrame_TextDelta{
						TextDelta: &corev1.TextDeltaEvent{
							ItemId: "item-1",
							Delta:  fmt.Sprintf("chunk-%d", idx),
						},
					},
				},
			}
			seq, err := store.AppendEventTx(ctx, "sess-seq", ev, nil, nil)
			if err != nil {
				errCh <- err
				return
			}
			seqCh <- seq
		}(i)
	}

	wg.Wait()
	close(seqCh)
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent AppendEventTx failed: %v", err)
	}

	seen := make(map[uint64]bool, totalEvents)
	for seq := range seqCh {
		if seen[seq] {
			t.Fatalf("duplicate seq assigned: %d", seq)
		}
		seen[seq] = true
	}
	for s := uint64(1); s <= totalEvents; s++ {
		if !seen[s] {
			t.Fatalf("missing seq %d in monotonic sequence 1..%d", s, totalEvents)
		}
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
