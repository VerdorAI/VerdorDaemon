package daemon

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/background"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type stubArchiveBrowserBackend struct {
	contracts.BrowserBackend
	tabsBySession map[string][]contracts.BrowserTabBinding
}

func (b *stubArchiveBrowserBackend) Status(_ context.Context, sessionID string) contracts.BrowserControlStatusSummary {
	return contracts.BrowserControlStatusSummary{SessionTabs: b.tabsBySession[sessionID]}
}

func (b *stubArchiveBrowserBackend) ReleaseSession(_ context.Context, sessionID string) {
	delete(b.tabsBySession, sessionID)
}

func TestArchiveV2PreviewAllStagesSingleBatchDeliveriesAndAIReason(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mainRepo := filepath.Join(base, "main-only")
	initBug0165GitRepo(t, mainRepo, "dirty.txt", "dirty\n")

	p, _, closePool := openArchiveV2TestPool(t, t.TempDir())
	defer closePool()
	p.SetBrowserBackend(&stubArchiveBrowserBackend{
		tabsBySession: map[string][]contracts.BrowserTabBinding{
			"sess-full": {{TabID: "tab-1", OwnerSessionID: "sess-full", ControlState: contracts.BrowserControlStateAgentControlled}},
		},
	})
	srv := NewSessionServer(p)

	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "sess-full", Title: "Busy Session", WorkspaceRoot: mainRepo, EffectiveCWD: mainRepo,
		ActiveTurnID: "turn-1", TurnStatus: corev1.TurnStatus_TURN_STATUS_RUNNING,
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "sess-sub", ParentSessionID: "sess-full", SubSessionDepth: 1,
		SubSessionState: contracts.SubSessionStateRunning, WorkspaceRoot: mainRepo, EffectiveCWD: mainRepo,
	}); err != nil {
		t.Fatal(err)
	}
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "sess-clean", Title: "Clean Session", WorkspaceRoot: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	if err := p.store.RecordApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID: "appr-1", SessionID: "sess-full", TurnID: "turn-1", ToolName: "bash", Status: "pending", CreatedUnixMs: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	ds := p.store.(contracts.DeliveryStore)
	qFrame := &corev1.SessionServerFrame{SessionId: "sess-full", TimestampUnixMs: time.Now().UnixMilli(), Event: &corev1.SessionServerFrame_QueueUpdated{QueueUpdated: &corev1.QueueUpdatedEvent{DeliveryState: "pending"}}}
	qBytes, _ := proto.Marshal(qFrame)
	if _, err := ds.AppendDeliveryTx(ctx, contracts.DeliveryRecord{
		SessionID: "sess-full", ClientCmdID: "cmd-q1", ClientID: "c1", Intent: "follow_up", Text: "queued msg", State: "pending",
	}, &contracts.StoredEvent{SessionID: "sess-full", EventType: "queue_updated", TimestampUnixMs: qFrame.TimestampUnixMs, Frame: qFrame, PayloadBytes: qBytes}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.background.StartSessionPty(ctx, background.StartSessionPtySpec{
		SessionID: "sess-full", WorkspaceRoot: mainRepo, Command: "sh", Args: []string{"-c", "sleep 30"}, Title: "bg",
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := srv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{"nope"}}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound, got %v", err)
	}
	_, err = srv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{SessionIds: []string{"sess-sub"}})
	if extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveParentRequired) {
		t.Fatalf("expected ARCHIVE_PARENT_REQUIRED, got %v", err)
	}

	batchResp, err := srv.PreviewArchiveSession(ctx, &corev1.PreviewArchiveSessionRequest{
		SessionIds: []string{"sess-full", "missing", "sess-sub", "sess-full", "sess-clean"},
	})
	if err != nil || len(batchResp.Items) != 2 || batchResp.SnapshotRetentionDays != 30 {
		t.Fatalf("unexpected batch preview: %+v err=%v", batchResp, err)
	}
	if batchResp.Items[0].SessionId != "sess-full" || batchResp.Items[1].SessionId != "sess-clean" {
		t.Fatalf("batch order broken: %+v", batchResp.Items)
	}
	it := batchResp.Items[0]
	if !it.IsRunning || it.ActiveSubsessionCount != 1 || it.TotalSubsessionCount != 1 ||
		it.PendingApprovalCount != 1 || it.PendingDeliveryCount != 1 ||
		it.SessionBackgroundTaskCount != 1 || !it.HasBrowserSession ||
		len(it.MainRepos) != 1 || !it.MainRepos[0].IsDirty ||
		it.HighestRisk != corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_WARNING {
		t.Fatalf("stage 1-3 preview mismatch: %+v", it)
	}
	if batchResp.Items[1].HighestRisk != corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE {
		t.Fatalf("expected clean session SAFE, got %+v", batchResp.Items[1])
	}

	// clear_pending_deliveries 校验与 ai_requested 归档原因透传。
	if err := p.store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "sess-queue", Title: "Queued", WorkspaceRoot: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	qFrame2 := &corev1.SessionServerFrame{SessionId: "sess-queue", TimestampUnixMs: time.Now().UnixMilli(), Event: &corev1.SessionServerFrame_QueueUpdated{QueueUpdated: &corev1.QueueUpdatedEvent{DeliveryState: "pending"}}}
	qBytes2, _ := proto.Marshal(qFrame2)
	if _, err := ds.AppendDeliveryTx(ctx, contracts.DeliveryRecord{
		SessionID: "sess-queue", ClientCmdID: "cmd-q2", ClientID: "c1", Intent: "follow_up", Text: "pending", State: "pending",
	}, &contracts.StoredEvent{SessionID: "sess-queue", EventType: "queue_updated", TimestampUnixMs: qFrame2.TimestampUnixMs, Frame: qFrame2, PayloadBytes: qBytes2}); err != nil {
		t.Fatal(err)
	}
	_, err = p.ArchiveSession(withArchiveReason(ctx, "ai_requested"), &corev1.ArchiveSessionRequest{SessionId: "sess-queue"})
	if extractErrorInfo(t, err).GetReason() != "SESSION_HAS_PENDING_DELIVERIES" {
		t.Fatalf("expected SESSION_HAS_PENDING_DELIVERIES without clear_pending_deliveries, got %v", err)
	}
	res, err := p.ArchiveSession(withArchiveReason(ctx, "ai_requested"), &corev1.ArchiveSessionRequest{
		SessionId: "sess-queue", ClearPendingDeliveries: true,
	})
	if err != nil || res.Snapshot.ArchiveReason != "ai_requested" {
		t.Fatalf("expected ai_requested archive success after clearing queue, resp=%+v err=%v", res, err)
	}
}

func TestBug0185PositiveOrderPreservesIdleActorAndBackgroundTaskOnSnapshotFailure(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin, conflictWT := makeMergeConflictWorktree(t, base, "g5-repo")
	p, _, closePool := openArchiveV2TestPool(t, t.TempDir())
	defer closePool()

	rec := &contracts.SessionRecord{
		SessionID: "sess-g5", Title: "Idle G5", WorkspaceRoot: origin, EffectiveCWD: conflictWT, WorktreePath: conflictWT, WorktreeBranch: "feat/conflict",
	}
	if err := p.store.CreateSession(ctx, rec); err != nil {
		t.Fatal(err)
	}
	actor := NewSessionActor(SessionActorConfig{Session: rec, Store: p.store})
	p.mu.Lock()
	p.actors[rec.SessionID] = actor
	p.mu.Unlock()

	task, _, err := p.background.StartSessionPty(ctx, background.StartSessionPtySpec{
		SessionID: rec.SessionID, WorkspaceRoot: origin, Command: "sh", Args: []string{"-c", "sleep 30"}, Title: "keep-alive",
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = p.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: rec.SessionID, WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	})
	if status.Code(err) != codes.FailedPrecondition || extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveWorktreeConflict) {
		t.Fatalf("expected ARCHIVE_WORKTREE_CONFLICT, got %v", err)
	}
	if live := p.liveActor(rec.SessionID); live != actor {
		t.Fatalf("expected original live SessionActor intact after snapshot failure, got %p want %p", live, actor)
	}
	tasksResp, err := p.background.ListBackgroundTasks(ctx, &corev1.ListBackgroundTasksRequest{
		SessionId: rec.SessionID, Scope: corev1.TaskScope_TASK_SCOPE_SESSION,
	})
	if err != nil || len(tasksResp.GetTasks()) != 1 || tasksResp.GetTasks()[0].GetTaskId() != task.GetTaskId() || tasksResp.GetTasks()[0].GetStatus() != corev1.TaskStatus_TASK_STATUS_RUNNING {
		t.Fatalf("expected session background task still running after snapshot failure, got %+v err=%v", tasksResp, err)
	}
}

func TestArchiveV2ThirtyDaySnapshotAutoPurgeAndDegradedRestore(t *testing.T) {
	ctx := t.Context()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	origin := filepath.Join(base, "repo-30d")
	initBug0165GitRepo(t, origin, "", "")
	wt := filepath.Join(base, ".verdor-worktrees", "repo-30d-wt")
	bug0162Git(t, origin, "worktree", "add", "-b", "feat/30d", wt)
	_ = os.WriteFile(filepath.Join(wt, "work.txt"), []byte("snapshot-data\n"), 0o600)
	wtKept := filepath.Join(base, ".verdor-worktrees", "repo-30d-kept")
	bug0162Git(t, origin, "worktree", "add", "-b", "feat/kept", wtKept)
	_ = os.WriteFile(filepath.Join(wtKept, "kept.txt"), []byte("stay\n"), 0o600)

	p, cfg, closePool := openArchiveV2TestPool(t, t.TempDir())
	defer closePool()
	srv := NewSessionServer(p)

	sid := "sess-30d"
	_ = p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: sid, Title: "Keep Messages Forever", WorkspaceRoot: origin, EffectiveCWD: wt, WorktreePath: wt, WorktreeBranch: "feat/30d",
	})
	_ = p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "sess-kept", Title: "Kept WT", WorkspaceRoot: origin, EffectiveCWD: wtKept, WorktreePath: wtKept, WorktreeBranch: "feat/kept",
	})
	nowMs := time.Now().UnixMilli()
	msgFrame := &corev1.SessionServerFrame{SessionId: sid, TimestampUnixMs: nowMs}
	msgBytes, _ := proto.Marshal(msgFrame)
	if _, err := p.store.AppendEventTx(ctx, sid, &contracts.StoredEvent{
		SessionID: sid, EventType: "assistant_message", TimestampUnixMs: nowMs, Frame: msgFrame, PayloadBytes: msgBytes,
	}, &contracts.StoredMessage{
		MessageID: "msg-1", SessionID: sid, TurnID: "turn-1", Role: corev1.MessageRole_MESSAGE_ROLE_ASSISTANT,
		Blocks: []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "Final architectural summary."}}}},
		CreatedUnixMs: nowMs,
	}, nil); err != nil {
		t.Fatal(err)
	}

	archived, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: sid, WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
	})
	if err != nil || !archived.WorktreeReclaimed {
		t.Fatalf("archive sess-30d failed: resp=%+v err=%v", archived, err)
	}
	keptArchived, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "sess-kept", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE,
	})
	if err != nil {
		t.Fatal(err)
	}
	headRef := archived.Snapshot.GitMounts[0].PinnedHeadRef
	if out, err := exec.CommandContext(ctx, "git", "-C", origin, "show-ref", "--verify", headRef).CombinedOutput(); err != nil {
		t.Fatalf("expected pinned ref before purge: %s %v", out, err)
	}

	// 调长保留期至 90 天应延缓释放；恢复默认 30 天后巡检彻底摘除 Ref 与补丁目录。
	days90 := uint32(90)
	cfg.mu.Lock()
	cfg.settings = &contracts.SettingsConfig{ArchiveSnapshotRetentionDays: &days90}
	cfg.mu.Unlock()
	future31d := max(archived.Snapshot.ArchivedUnixMs, keptArchived.Snapshot.ArchivedUnixMs) + 31*archiveDayMs
	p.maintainArchives(ctx, p, future31d)
	if afterDelay, err := srv.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{SessionId: sid}); err != nil || afterDelay.Snapshot.SnapshotPurgedUnixMs != 0 {
		t.Fatalf("expected purge postponed when retention extended to 90d, got %+v err=%v", afterDelay, err)
	}

	cfg.mu.Lock()
	cfg.settings = &contracts.SettingsConfig{}
	cfg.mu.Unlock()
	p.maintainArchives(ctx, p, future31d)

	if err := exec.CommandContext(ctx, "git", "-C", origin, "show-ref", "--verify", headRef).Run(); err == nil {
		t.Fatalf("expected pinned ref %s deleted after 30d purge", headRef)
	}
	if _, statErr := os.Stat(filepath.Join(p.archiveRoot(), sid)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected archive patch dir deleted after purge, statErr=%v", statErr)
	}

	purgedSnap, err := srv.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{SessionId: sid})
	if err != nil || purgedSnap.Snapshot.SnapshotPurgedUnixMs != future31d ||
		purgedSnap.Snapshot.GitMounts[0].CurrentWorktreeState != archiveSnapshotExpired ||
		purgedSnap.Snapshot.GitMounts[0].PinnedHeadRef != "" ||
		purgedSnap.Snapshot.FrozenTitle != "Keep Messages Forever" ||
		purgedSnap.Snapshot.LastAssistantExcerpt != "Final architectural summary." {
		t.Fatalf("unexpected purged snapshot state: %+v err=%v", purgedSnap, err)
	}
	if msgs, err := p.store.ListSessionMessages(ctx, sid, 0, 20); err != nil || len(msgs.Messages) != 1 {
		t.Fatalf("expected messages preserved after snapshot purge, got %+v err=%v", msgs, err)
	}
	if keptSnap, err := srv.GetSessionArchiveSnapshot(ctx, &corev1.GetSessionArchiveSnapshotRequest{SessionId: "sess-kept"}); err != nil ||
		keptSnap.Snapshot.SnapshotPurgedUnixMs != future31d ||
		keptSnap.Snapshot.GitMounts[0].CurrentWorktreeState != archivePresent ||
		keptSnap.Snapshot.GitMounts[0].PinnedHeadRef != "" {
		t.Fatalf("unexpected kept worktree purged snapshot: %+v err=%v", keptSnap, err)
	}
	if _, statErr := os.Stat(filepath.Join(wtKept, "kept.txt")); statErr != nil {
		t.Fatalf("kept worktree directory must stay intact on disk: %v", statErr)
	}

	// 过期快照恢复：拒绝精确恢复（ARCHIVE_SNAPSHOT_EXPIRED），放行最新主分支新建干净工作树与直切主分支。
	_, err = srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId: sid, RecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RESTORE_EXACT_SNAPSHOT_WORKTREE,
	})
	if extractErrorInfo(t, err).GetReason() != string(contracts.ReasonArchiveSnapshotExpired) {
		t.Fatalf("expected ARCHIVE_SNAPSHOT_EXPIRED for exact restore, got %v", err)
	}
	_ = os.WriteFile(filepath.Join(origin, "fresh.txt"), []byte("latest-main\n"), 0o600)
	bug0162Git(t, origin, "add", "fresh.txt")
	bug0162Git(t, origin, "commit", "-m", "latest main")

	restored, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId: sid, RecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_RECREATE_ON_MAIN_WITH_SNAPSHOT,
	})
	if err != nil || restored.RecoveredWorktreePath == "" {
		t.Fatalf("expected clean recreate on main to succeed after expiry, resp=%+v err=%v", restored, err)
	}
	if got, err := os.ReadFile(filepath.Join(restored.RecoveredWorktreePath, "fresh.txt")); err != nil || string(got) != "latest-main\n" {
		t.Fatalf("expected clean worktree from latest main, got=%q err=%v", got, err)
	}
	if _, statErr := os.Stat(filepath.Join(restored.RecoveredWorktreePath, "work.txt")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expired snapshot file should not reappear in clean worktree, statErr=%v", statErr)
	}

	wtAttach := filepath.Join(base, ".verdor-worktrees", "repo-30d-force")
	bug0162Git(t, origin, "worktree", "add", "-b", "feat/force-attach", wtAttach)
	_ = p.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID: "sess-force-attach", WorkspaceRoot: origin, EffectiveCWD: wtAttach, WorktreePath: wtAttach, WorktreeBranch: "feat/force-attach",
	})
	if _, err := srv.ArchiveSession(ctx, &corev1.ArchiveSessionRequest{
		SessionId: "sess-force-attach", WorktreeAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT, ConfirmDiscardUntrackedOrUnsnapshotable: true,
	}); err != nil {
		t.Fatal(err)
	}
	attached, err := srv.UnarchiveSession(ctx, &corev1.UnarchiveSessionRequest{
		SessionId: "sess-force-attach", RecoveryMode: corev1.ArchiveRecoveryMode_ARCHIVE_RECOVERY_MODE_ATTACH_MAIN_BRANCH_DIRECTLY,
	})
	if err != nil || !sameCleanPath(attached.RecoveredWorktreePath, origin) || attached.Session.WorktreePath != "" {
		t.Fatalf("expected attach main branch directly to succeed, resp=%+v err=%v", attached, err)
	}
}
