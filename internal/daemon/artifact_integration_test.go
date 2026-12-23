package daemon

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/artifact"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type recordingArtifactTurnLockObserver struct {
	mu       sync.Mutex
	releases []struct {
		sessionID string
		turnID    string
		reason    string
	}
}

func (o *recordingArtifactTurnLockObserver) ReleaseTurnLocks(sessionID, turnID, reason string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.releases = append(o.releases, struct {
		sessionID string
		turnID    string
		reason    string
	}{sessionID: sessionID, turnID: turnID, reason: reason})
}

func (o *recordingArtifactTurnLockObserver) hasReason(prefix string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, r := range o.releases {
		if len(r.reason) >= len(prefix) && r.reason[:len(prefix)] == prefix {
			return true
		}
	}
	return false
}

func TestNoticeBusPublishArtifactChanged(t *testing.T) {
	bus := NewNoticeBus("epoch-art-notice", 50*time.Millisecond)
	defer bus.Close()

	frame := bus.Publish(&corev1.ArtifactChangedNotice{
		ArtifactId:  "art_test_1",
		ProjectId:   "proj_1",
		SessionId:   "sess_1",
		Action:      "created",
		TypeName:    "document",
		Title:       "Spec",
		HeadVersion: 1,
	})
	if frame == nil || frame.GetArtifactChanged() == nil || frame.GetArtifactChanged().GetArtifactId() != "art_test_1" {
		t.Fatalf("expected ArtifactChangedNotice in frame, got %+v", frame)
	}

	bus.PublishArtifactChanged(&corev1.ArtifactChangedNotice{
		ArtifactId:  "art_test_2",
		Action:      "seen",
		SeenVersion: 2,
	})
}

type forkableArtifactMockHarness struct {
	*mockHarnessSession
}

func (f *forkableArtifactMockHarness) ListForkPoints(context.Context) ([]*corev1.SessionForkPoint, error) {
	return nil, nil
}

func (f *forkableArtifactMockHarness) ForkSession(_ context.Context, _ string) (*contracts.ForkSessionResult, error) {
	return &contracts.ForkSessionResult{
		NewExternalSessionID: "ext-forked-1",
	}, nil
}

type forkableArtifactMockProvider struct {
	lastOpts contracts.OpenSessionOptions
}

func (p *forkableArtifactMockProvider) ListHarnesses(context.Context, bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}

func (p *forkableArtifactMockProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.lastOpts = opts
	base := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
	})
	return &forkableArtifactMockHarness{mockHarnessSession: base}, nil
}

func TestForkSessionCopiesArtifactLinksAndResolvesContext(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	hp := &forkableArtifactMockProvider{}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Harnesses:   hp,
		DaemonEpoch: "epoch-fork-art",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:        "daemon-fork-test",
		ArtifactRepo:    store,
		CommentRepo:     store,
		ArtifactsDir:    filepath.Join(dir, "artifacts"),
		SessionResolver: pool,
		NoticePublisher: pool.NoticeBus().PublishArtifactChanged,
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	pool.SetArtifactTurnLockObserver(artSvc)

	createdSess, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:         "Source Session",
		WorkspaceRoot: dir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	srcSID := createdSess.GetSession().GetSessionId()

	// 验证 ResolveArtifactSessionContext 准确返回工作区与会话 ID。
	artCtx, err := pool.ResolveArtifactSessionContext(ctx, srcSID)
	if err != nil || artCtx.SessionID != srcSID || artCtx.WorkspaceRoot != dir {
		t.Fatalf("ResolveArtifactSessionContext = (%+v, %v)", artCtx, err)
	}

	// 在源会话创建产物。
	artResp, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId: srcSID,
		Title:     "Shared Spec",
		TypeName:  "document",
		Files: []*corev1.ArtifactFileInput{{
			Path:          "document.md",
			InlineContent: []byte("# Shared Spec\n"),
		}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact: %v", err)
	}
	artID := artResp.GetArtifact().GetArtifactId()

	// 分叉会话：验证 artifact_session_links 自动拷贝至新分叉会话！
	forkResp, err := pool.ForkSession(ctx, &corev1.ForkSessionRequest{
		SessionId: srcSID,
		Title:     "Forked Session",
	})
	if err != nil {
		t.Fatalf("ForkSession: %v", err)
	}
	forkedSID := forkResp.GetSession().GetSessionId()

	listForked, err := artSvc.ListArtifacts(ctx, &corev1.ListArtifactsRequest{
		SessionId: forkedSID,
	})
	if err != nil {
		t.Fatalf("ListArtifacts(forkedSID): %v", err)
	}
	if len(listForked.GetArtifacts()) != 1 || listForked.GetArtifacts()[0].GetArtifactId() != artID {
		t.Fatalf("expected forked session %s to inherit artifact link %s, got %+v", forkedSID, artID, listForked.GetArtifacts())
	}
}

func TestSessionActorReleasesArtifactTurnLocksOnInterruptSettleAndClose(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:     "daemon-lock-test",
		ArtifactRepo: store,
		CommentRepo:  store,
		ArtifactsDir: filepath.Join(dir, "artifacts"),
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}

	obs := &recordingArtifactTurnLockObserver{}
	h := newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
	})
	rec := &contracts.SessionRecord{
		SessionID:     "sess_lock_actor",
		Title:         "Lock Release Actor",
		WorkspaceRoot: dir,
		EffectiveCWD:  dir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: time.Now().UnixMilli(),
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	artResp, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId: rec.SessionID,
		Title:     "Locked Doc",
		TypeName:  "document",
		Files: []*corev1.ArtifactFileInput{{
			Path:          "document.md",
			InlineContent: []byte("# Initial\n"),
		}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact: %v", err)
	}
	artID := artResp.GetArtifact().GetArtifactId()

	actor := NewSessionActor(SessionActorConfig{
		Session: rec,
		Harness: h,
		Store:   store,
		OnArtifactTurnEnded: func(sessionID, turnID, reason string) {
			obs.ReleaseTurnLocks(sessionID, turnID, reason)
			artSvc.ReleaseTurnLocks(sessionID, turnID, reason)
		},
	})

	// 1. 启动 Turn 并挂上产物占用锁 -> Interrupt 必须立即释放锁。
	submitResp, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "edit doc"},
		},
	}, ClientIdentity{ID: "cli-1", Kind: "cli"})
	if err != nil {
		t.Fatalf("SubmitTurn 1: %v", err)
	}
	turn1 := submitResp.GetTurnId()
	artSvc.AcquireTurnLock(artID, rec.SessionID, turn1, []string{"document.md"})

	// 持锁期间用户直编被拒绝。
	if _, uErr := artSvc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 1,
		Title:       "blocked",
	}); uErr == nil {
		t.Fatal("expected direct edit blocked during active turn hold")
	}

	// 中断回合 -> 立即触发 turn_interrupted 释放锁。
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-int",
		Command: &corev1.SendSessionCommandRequest_Interrupt{
			Interrupt: &corev1.InterruptCommand{TurnId: turn1, Reason: "user_stop"},
		},
	}, ClientIdentity{ID: "cli-1", Kind: "cli"}); err != nil {
		t.Fatalf("Interrupt: %v", err)
	}
	if !obs.hasReason("turn_interrupted") {
		t.Fatal("expected turn_interrupted artifact lock release callback")
	}
	// 锁已释放，用户直编立刻放行。
	if _, uErr := artSvc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 1,
		Title:       "Edited After Interrupt",
	}); uErr != nil {
		t.Fatalf("expected direct edit to succeed after interrupt release, got %v", uErr)
	}

	// 2. 再启一轮 Turn 并正常结算 -> 必须触发 turn_settled 释放锁。
	submitResp2, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   rec.SessionID,
		ClientCmdId: "cmd-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "edit doc 2"},
		},
	}, ClientIdentity{ID: "cli-1", Kind: "cli"})
	if err != nil {
		t.Fatalf("SubmitTurn 2: %v", err)
	}
	turn2 := submitResp2.GetTurnId()
	artSvc.AcquireTurnLock(artID, rec.SessionID, turn2, []string{"document.md"})

	h.events <- contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventTurnSettled,
		TurnID:          turn2,
		TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
		TimestampUnixMs: time.Now().UnixMilli(),
	}

	deadline := time.Now().Add(3 * time.Second)
	for !obs.hasReason("turn_settled_") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !obs.hasReason("turn_settled_") {
		t.Fatal("expected turn_settled_* artifact lock release callback")
	}
	if _, uErr := artSvc.UpdateArtifact(ctx, &corev1.UpdateArtifactRequest{
		ArtifactId:  artID,
		BaseVersion: 2,
		Title:       "Edited After Settle",
	}); uErr != nil {
		t.Fatalf("expected direct edit to succeed after turn settle release, got %v", uErr)
	}

	// 3. 关闭 Actor -> 必须触发 actor_closed 释放全部遗留锁。
	artSvc.AcquireTurnLock(artID, rec.SessionID, "turn_leftover", []string{"whole"})
	if err := actor.Close(ctx); err != nil {
		t.Fatalf("actor.Close: %v", err)
	}
	if !obs.hasReason("actor_closed") {
		t.Fatal("expected actor_closed artifact lock release callback")
	}
	got, err := artSvc.GetArtifact(ctx, &corev1.GetArtifactRequest{ArtifactId: artID})
	if err != nil {
		t.Fatalf("GetArtifact after close: %v", err)
	}
	if got.GetArtifact().GetActiveHold() != nil {
		t.Fatalf("expected zero leftover holds after actor close, got %+v", got.GetArtifact().GetActiveHold())
	}
}

func TestP08ResolveArtifactSessionContextPrefersWorktreeEffectiveCWD(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	mainRepoDir := filepath.Join(base, "main_repo")
	worktreeDir := filepath.Join(base, "wt_feature")
	for _, d := range []string{mainRepoDir, worktreeDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	if err := os.WriteFile(filepath.Join(mainRepoDir, "report.md"), []byte("# MAIN REPO VERSION\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(worktreeDir, "report.md"), []byte("# WORKTREE VERSION\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	store, err := storage.Open(filepath.Join(base, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		DaemonEpoch: "epoch-p08-wt",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	// 1. 活跃 Actor 场景：单仓独立 Worktree 会话（ProjectID=""，WorkspaceRoot=mainRepoDir，EffectiveCWD=worktreeDir）。
	recLive := &contracts.SessionRecord{
		SessionID:     "sess_wt_live",
		ProjectID:     "",
		Title:         "Live Worktree Session",
		WorkspaceRoot: mainRepoDir,
		EffectiveCWD:  worktreeDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: time.Now().UnixMilli(),
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	if err := store.CreateSession(ctx, recLive); err != nil {
		t.Fatalf("CreateSession live: %v", err)
	}
	actor := NewSessionActor(SessionActorConfig{
		Session: recLive,
		Harness: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{SupportsStreaming: true}),
		Store:   store,
	})
	defer func() { _ = actor.Close(context.Background()) }()

	pool.mu.Lock()
	pool.actors[recLive.SessionID] = actor
	pool.mu.Unlock()

	liveCtx, err := pool.ResolveArtifactSessionContext(ctx, recLive.SessionID)
	if err != nil {
		t.Fatalf("ResolveArtifactSessionContext live: %v", err)
	}
	if liveCtx.WorkspaceRoot != worktreeDir {
		t.Fatalf("expected live single-repo worktree session to prefer EffectiveCWD %q, got %q", worktreeDir, liveCtx.WorkspaceRoot)
	}

	// 2. 落库非活跃会话场景：同样优先返回 EffectiveCWD（worktreeDir）。
	recStored := &contracts.SessionRecord{
		SessionID:     "sess_wt_stored",
		ProjectID:     "",
		Title:         "Stored Worktree Session",
		WorkspaceRoot: mainRepoDir,
		EffectiveCWD:  worktreeDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: time.Now().UnixMilli(),
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	if err := store.CreateSession(ctx, recStored); err != nil {
		t.Fatalf("CreateSession stored: %v", err)
	}
	storedCtx, err := pool.ResolveArtifactSessionContext(ctx, recStored.SessionID)
	if err != nil {
		t.Fatalf("ResolveArtifactSessionContext stored: %v", err)
	}
	if storedCtx.WorkspaceRoot != worktreeDir {
		t.Fatalf("expected stored single-repo worktree session to prefer EffectiveCWD %q, got %q", worktreeDir, storedCtx.WorkspaceRoot)
	}

	// 3. 经 artifact.Service.ImportWorkspaceSource 验证实际导入自 worktreeDir 而非 mainRepoDir！
	artSvc, err := artifact.NewService(artifact.Config{
		DaemonID:        "daemon-p08-wt",
		ArtifactRepo:    store,
		CommentRepo:     store,
		ArtifactsDir:    filepath.Join(base, "artifacts"),
		SessionResolver: pool,
	})
	if err != nil {
		t.Fatalf("artifact.NewService: %v", err)
	}
	created, err := artSvc.CreateArtifact(ctx, &corev1.CreateArtifactRequest{
		SessionId: recLive.SessionID,
		Title:     "Imported from Worktree",
		TypeName:  artifact.TypeDocument,
		Files: []*corev1.ArtifactFileInput{{
			Path:               "document.md",
			SourceRelativePath: "report.md",
		}},
	})
	if err != nil {
		t.Fatalf("CreateArtifact from worktree source: %v", err)
	}
	docBytes, err := artSvc.GetArtifactFileText(ctx, created.GetArtifact().GetArtifactId(), 1, "document.md")
	if err != nil || string(docBytes) != "# WORKTREE VERSION\n" {
		t.Fatalf("expected imported file from worktreeDir (# WORKTREE VERSION), got %q err=%v", string(docBytes), err)
	}
}
