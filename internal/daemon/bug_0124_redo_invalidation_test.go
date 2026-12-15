package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBug0124_CommitTurnTxAtomicallyClearsRedoStack(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0124_commit.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0124-atomic",
		Title:         "Atomic Redo Clear",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		RedoCount:     2,
		RedoStackJSON: `[{"token":{"previous_external_session_id":"ext-old"}}]`,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID: rec.SessionID,
		TurnID:    "turn-new-branch",
		Message: &contracts.StoredMessage{
			MessageID:     "msg-new-branch",
			SessionID:     rec.SessionID,
			TurnID:        "turn-new-branch",
			Role:          corev1.MessageRole_MESSAGE_ROLE_USER,
			Blocks:        []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "new branch prompt"}}}},
			CreatedUnixMs: 2000,
		},
		TimestampUnixMs: 2000,
	}); err != nil {
		t.Fatalf("CommitTurnTx: %v", err)
	}

	after, err := store.GetSession(ctx, rec.SessionID)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if after.RedoCount != 0 || after.RedoStackJSON != "[]" {
		t.Fatalf("CommitTurnTx must atomically clear redo state, got redo_count=%d stack=%s", after.RedoCount, after.RedoStackJSON)
	}
}

func TestBug0124_NewMessageAfterRollbackInvalidatesRedoAndPurgesSnapshots(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	store, err := storage.Open(filepath.Join(tmpDir, "bug0124_e2e.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	prov := &mockRollbackProvider{purgeCh: make(chan string, 16)}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:               store,
		Harnesses:           prov,
		RollbackFactory:     harness.NewRollbackCoordinatorFactory(),
		ExternalPurgeWorker: harness.NewExternalPurgeWorker(store, prov),
		DaemonEpoch:         "epoch-bug-0124",
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:         "BUG 0124 E2E",
		WorkspaceRoot: tmpDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessID := created.GetSession().GetSessionId()

	submitAndWait := func(cmdID, prompt string) string {
		t.Helper()
		resp, sErr := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sessID,
			ClientCmdId: cmdID,
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{
				SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt},
			},
		})
		if sErr != nil {
			t.Fatalf("SubmitTurn(%s): %v", prompt, sErr)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			snap, gErr := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
				SessionId:        sessID,
				RecentEventLimit: 10,
			})
			if gErr == nil && snap.GetSession().GetActiveTurnId() == "" && snap.GetSession().GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_COMPLETED {
				return resp.GetTurnId()
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out waiting turn %s to settle", prompt)
		return ""
	}

	_ = submitAndWait("cmd-1", "turn 1 prompt")
	turn2ID := submitAndWait("cmd-2", "turn 2 prompt")

	// 1. 回退第 2 轮，确认进入可 Redo 态（RedoCount == 1）。
	rbResp, err := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId:    sessID,
		TargetTurnId: turn2ID,
		Mode:         corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	})
	if err != nil {
		t.Fatalf("RollbackSession: %v", err)
	}
	if rbResp.GetSession().GetRedoCount() != 1 {
		t.Fatalf("expected redo_count=1 after rollback, got %d", rbResp.GetSession().GetRedoCount())
	}

	// 2. 在回退点发送全新消息，开启新分支。
	_ = submitAndWait("cmd-3-branch", "brand new branch prompt")

	// 3. 校验 Snapshot 与 ListSessions 均已归零 RedoCount，且再次调用 RedoSession 必须被明确拒绝。
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId:        sessID,
		RecentEventLimit: 20,
	})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if snap.GetSession().GetRedoCount() != 0 {
		t.Fatalf("expected snapshot redo_count=0 after new branch turn, got %d", snap.GetSession().GetRedoCount())
	}

	listResp, err := pool.ListSessions(ctx, &corev1.ListSessionsRequest{Limit: 10})
	if err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
	foundSess := false
	for _, s := range listResp.GetSessions() {
		if s.GetSessionId() == sessID {
			foundSess = true
			if s.GetRedoCount() != 0 {
				t.Fatalf("expected ListSessions redo_count=0 after new branch turn, got %d", s.GetRedoCount())
			}
		}
	}
	if !foundSess {
		t.Fatalf("session %s not found in ListSessions", sessID)
	}

	if _, redoErr := pool.RedoSession(ctx, &corev1.RedoSessionRequest{
		SessionId: sessID,
		Steps:     1,
	}); status.Code(redoErr) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when redoing after branch override, got %v", redoErr)
	}

	// 4. 验证被新分支覆盖的旧 redoStack 外部快照仍通过 StageDiscardedRedoStack 正常入队销毁，零孤儿泄漏。
	deadline := time.After(3 * time.Second)
	for {
		select {
		case id := <-prov.purgeCh:
			if id != "" {
				return
			}
		case <-deadline:
			t.Fatal("expected discarded rollback external snapshot to be purged asynchronously")
		}
	}
}

func TestBug0124_ContinuationCommitClearsRedoCountAndStack(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "bug0124_cont.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	rec := &contracts.SessionRecord{
		SessionID:     "sess-0124-cont",
		Title:         "Continuation Redo Clear",
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		RedoCount:     1,
		RedoStackJSON: `[{"token":{"previous_external_session_id":"ext-before-cont"}}]`,
		CreatedUnixMs: 1000,
		UpdatedUnixMs: 1000,
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	prep, err := store.PrepareContinuationSegmentTx(ctx, contracts.PrepareContinuationSegmentParams{
		SessionID:        rec.SessionID,
		ExpectedSourceID: 0,
		InitialNamespace: "claude:iso_a",
		InitialRecipient: "Claude",
		TargetSegment: contracts.SessionSegmentRecord{
			ProviderID:     "pi",
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_PI,
			ModelProvider:  "anthropic",
			ModelID:        "claude-sonnet-4",
			RecipientLabel: "Pi",
			NamespaceKey:   "pi:iso_b",
		},
		Operation: contracts.ContinuationOperationRecord{
			OperationID:          "cont-op-1",
			ClientID:             "desktop-1",
			Mode:                 corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			HistoryVersion:       "hv-1",
			CutoffTurnID:         "turn-1",
			CutoffSeq:            2,
			RequestDigestSHA256:  "digest-cont-1",
			RecipientFingerprint: "fp-pi",
		},
		TimestampUnixMs: 2000,
	})
	if err != nil {
		t.Fatalf("PrepareContinuationSegmentTx: %v", err)
	}
	if err := store.UpdateContinuationDispatchingTx(ctx, rec.SessionID, "cont-op-1", prep.TargetSegmentID, "pi-ext-1", "", "{}", "turn-seg2-1", 2100); err != nil {
		t.Fatalf("UpdateContinuationDispatchingTx: %v", err)
	}

	res, err := store.CommitContinuationSegmentTx(ctx, contracts.CommitContinuationSegmentParams{
		SessionID:        rec.SessionID,
		OperationID:      "cont-op-1",
		SourceSegmentID:  prep.SourceSegmentID,
		TargetSegmentID:  prep.TargetSegmentID,
		TargetExternalID: "pi-ext-1",
		TargetTurnID:     "turn-seg2-1",
		TargetAckRef:     "ack-seg2-1",
		Marker: &contracts.ContinuationMarkerRecord{
			FirstTurnID:       "turn-seg2-1",
			Reason:            corev1.ContinuationReason_CONTINUATION_REASON_CROSS_PROVIDER,
			Mode:              corev1.ContinuationMode_CONTINUATION_MODE_FULL_TRANSCRIPT,
			IncludedTurnCount: 1,
			ThroughTurnID:     "turn-1",
		},
		TimestampUnixMs: 2500,
	})
	if err != nil {
		t.Fatalf("CommitContinuationSegmentTx: %v", err)
	}
	if res.UpdatedSession == nil || res.UpdatedSession.RedoCount != 0 || res.UpdatedSession.RedoStackJSON != "[]" {
		t.Fatalf("CommitContinuationSegmentTx must clear redo state, got %+v", res.UpdatedSession)
	}
}
