package daemon

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockSlashRollbackHarness struct {
	*mockRollbackHarnessSession
	slashTurnID string
}

func (w *mockSlashRollbackHarness) RollbackStrategy() contracts.RollbackStrategy {
	return &mockRollbackStrategyAdapter{sess: w.mockRollbackHarnessSession}
}

func (w *mockSlashRollbackHarness) ListSlashCommands(_ context.Context) ([]*corev1.SlashCommandInfo, error) {
	return []*corev1.SlashCommandInfo{{
		Name:        "/skill:demo",
		Description: "Trigger a new turn via slash command",
		Available:   true,
		Source:      "mock",
	}}, nil
}

func (w *mockSlashRollbackHarness) ExecuteSlashCommand(_ context.Context, rawInput string) (bool, string, error) {
	turnID := w.slashTurnID
	if turnID == "" {
		turnID = "turn-slash-branch"
	}
	go func() {
		// 稍作让步以确保 commitStartedSlashTurn 完成落盘与 activeTurn 绑定后再结算，复现真实异步斜杠回合流。
		time.Sleep(20 * time.Millisecond)
		w.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTextDelta,
			TurnID:          turnID,
			TextDelta:       "slash-reply:" + rawInput,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		w.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          turnID,
			TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
	}()
	return false, turnID, nil
}

type mockSlashRollbackProvider struct {
	mu      sync.Mutex
	sess    *mockRollbackHarnessSession
	purgeCh chan string
}

func (p *mockSlashRollbackProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Id:           "antigravity",
		Available:    true,
		Capabilities: &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsConversationRollback: true},
	}}, nil
}

func (p *mockSlashRollbackProvider) OpenSession(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sess == nil || p.sess.closed {
		p.sess = newMockRollbackHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, "ext-slash-init")
	}
	return &mockSlashRollbackHarness{
		mockRollbackHarnessSession: p.sess,
		slashTurnID:                "turn-slash-branch",
	}, nil
}

func (p *mockSlashRollbackProvider) PurgeExternalSession(_ context.Context, target contracts.HarnessStoragePurgeTarget) error {
	select {
	case p.purgeCh <- target.ExternalSessionID:
	default:
	}
	return nil
}

func TestBug0134_SlashTurnAfterRollbackClearsInMemoryRedoAndPurgesStagedStack(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	store, err := storage.Open(filepath.Join(tmpDir, "bug0134_slash.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	prov := &mockSlashRollbackProvider{purgeCh: make(chan string, 16)}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:               store,
		Harnesses:           prov,
		RollbackFactory:     harness.NewRollbackCoordinatorFactory(),
		ExternalPurgeWorker: harness.NewExternalPurgeWorker(store, prov),
		DaemonEpoch:         "epoch-bug-0134",
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:         "BUG 0134 Slash Redo Clear",
		WorkspaceRoot: tmpDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessID := created.GetSession().GetSessionId()

	waitIdle := func(label string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			snap, gErr := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
				SessionId:        sessID,
				RecentEventLimit: 10,
			})
			if gErr == nil && snap.GetSession().GetActiveTurnId() == "" && snap.GetSession().GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_COMPLETED {
				return
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out waiting %s to settle", label)
	}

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
		waitIdle(prompt)
		return resp.GetTurnId()
	}

	_ = submitAndWait("cmd-1", "turn 1")
	turn2ID := submitAndWait("cmd-2", "turn 2")

	// 1. 回退第 2 轮进入可 Redo 态（RedoCount == 1）。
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

	// 2. 通过外部斜杠命令启动全新分支回合（触发 commitStartedSlashTurn）。
	slashResp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "cmd-slash-3",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{
				Name:     "/skill:demo",
				RawInput: "/skill:demo arg1",
			},
		},
	})
	if err != nil {
		t.Fatalf("SlashCommand: %v", err)
	}
	if slashResp.GetTurnId() != "turn-slash-branch" {
		t.Fatalf("expected slash turn id turn-slash-branch, got %q", slashResp.GetTurnId())
	}

	waitIdle("slash turn")

	// 3. 验证热态 Actor 内存摘要（不经磁盘重载）已同步归零 RedoCount，同时快照与会话列表均保持 0。
	pool.mu.RLock()
	actor := pool.actors[sessID]
	pool.mu.RUnlock()
	if actor == nil {
		t.Fatalf("expected active actor for session %s", sessID)
	}
	if got := actor.session.RedoCount; got != 0 {
		t.Fatalf("expected actor in-memory RedoCount=0 after slash turn, got %d", got)
	}
	if got := actor.session.RedoStackJSON; got != "[]" {
		t.Fatalf("expected actor in-memory RedoStackJSON=[], got %q", got)
	}

	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId:        sessID,
		RecentEventLimit: 20,
	})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if snap.GetSession().GetRedoCount() != 0 {
		t.Fatalf("expected snapshot redo_count=0 after slash turn, got %d", snap.GetSession().GetRedoCount())
	}

	// 4. 再次调用 RedoSession 必须被明确拒绝。
	if _, redoErr := pool.RedoSession(ctx, &corev1.RedoSessionRequest{
		SessionId: sessID,
		Steps:     1,
	}); status.Code(redoErr) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when redoing after slash branch override, got %v", redoErr)
	}

	// 5. 验证被新斜杠回合覆盖的旧重做栈外部快照已通过 stagePendingRedoStackBeforeCommit + PrepareTurn 入队销毁。
	select {
	case id := <-prov.purgeCh:
		if id == "" {
			t.Fatal("expected non-empty purged external session id")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("expected discarded rollback external snapshot to be purged asynchronously after slash turn")
	}
}
