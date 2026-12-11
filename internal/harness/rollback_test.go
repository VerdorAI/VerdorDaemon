package harness_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

type fakePreTurnStrategy struct {
	mu          sync.Mutex
	beforeCalls int
	rolledBacks []string
	redos       []string
	activeExtID string
}

func (f *fakePreTurnStrategy) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   true,
		RequiresPreTurnCapture: true,
	}
}

func (f *fakePreTurnStrategy) BeforeTurn(_ context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beforeCalls++
	return &contracts.TurnRollbackAnchor{
		TurnID:            turnID,
		PreTurnExternalID: fmt.Sprintf("snap-before-%s-%d", turnID, turnIndex),
	}, nil
}

func (f *fakePreTurnStrategy) Rollback(_ context.Context, isFirstTurn bool, anchor contracts.TurnRollbackAnchor, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	prev := f.activeExtID
	var workID string
	if isFirstTurn {
		workID = "work-fresh-empty"
	} else {
		workID = "work-from-" + anchor.PreTurnExternalID
	}
	f.activeExtID = workID
	f.rolledBacks = append(f.rolledBacks, anchor.TurnID)
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: workID,
		RedoToken: contracts.RollbackRedoToken{
			PreviousExternalSessionID: prev,
			WorkingCopyExternalID:     workID,
		},
	}, nil
}

func (f *fakePreTurnStrategy) Redo(_ context.Context, token contracts.RollbackRedoToken, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.activeExtID = token.PreviousExternalSessionID
	f.redos = append(f.redos, token.PreviousExternalSessionID)
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: token.PreviousExternalSessionID,
	}, nil
}

func (f *fakePreTurnStrategy) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	for _, a := range anchors {
		if a.PreTurnExternalID != "" {
			out = append(out, contracts.HarnessStoragePurgeTarget{
				OriginSessionID:   a.SessionID,
				HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
				ExternalSessionID: a.PreTurnExternalID,
			})
		}
	}
	return out
}

type fakePurger struct {
	mu      sync.Mutex
	purged  []string
	failCnt int
}

func (p *fakePurger) PurgeExternalSession(_ context.Context, target contracts.HarnessStoragePurgeTarget) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failCnt > 0 {
		p.failCnt--
		return errors.New("transient purge error")
	}
	p.purged = append(p.purged, target.ExternalSessionID)
	return nil
}

func TestRollbackCoordinatorSlidingWindowAndWorker(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	sessionID := "sess-coord-1"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         sessionID,
		Title:             "coord",
		WorkspaceRoot:     "/tmp/ws",
		EffectiveCWD:      "/tmp/ws",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ExternalSessionID: "ext-main-0",
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	strat := &fakePreTurnStrategy{activeExtID: "ext-main-0"}
	purger := &fakePurger{}
	worker := harness.NewExternalPurgeWorker(store, purger, harness.WithPurgeDebounce(0))

	// 设置滑动窗口为 2，连续执行 5 轮（turn-0 为首轮免备份短路，turn-1..4 共产生 4 个外部快照，应淘汰前 2 个）。
	coord := harness.NewRollbackCoordinator(sessionID, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, strat, store, 2, nil)
	if coord.MaxCheckpoints() != 2 {
		t.Fatalf("MaxCheckpoints = %d, want 2", coord.MaxCheckpoints())
	}
	// 硬上限钳制校验：传入 999 必须钳制到 50。
	coord.SetMaxCheckpoints(999)
	if coord.MaxCheckpoints() != contracts.MaxRollbackCheckpointsLimit {
		t.Fatalf("clamped MaxCheckpoints = %d, want 50", coord.MaxCheckpoints())
	}
	coord.SetMaxCheckpoints(2)

	for i := 0; i < 5; i++ {
		turnID := fmt.Sprintf("turn-%d", i+1)
		seq, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
			SessionID: sessionID,
			TurnID:    turnID,
			Message: &contracts.StoredMessage{
				MessageID: fmt.Sprintf("msg-u-%d", i+1),
				TurnID:    turnID,
				Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
				Blocks: []*corev1.ContentBlock{
					{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: fmt.Sprintf("prompt %d", i+1)}}},
				},
			},
		})
		if err != nil {
			t.Fatalf("CommitTurnTx %s: %v", turnID, err)
		}
		if err := coord.PrepareTurn(ctx, i, turnID, seq); err != nil {
			t.Fatalf("PrepareTurn %s: %v", turnID, err)
		}
	}

	// Turn 1 短路，所以 BeforeTurn 仅应调用 4 次。
	if strat.beforeCalls != 4 {
		t.Fatalf("BeforeTurn calls = %d, want 4", strat.beforeCalls)
	}

	// 消费发件箱，应恰好清理掉最老的 2 个超窗快照（snap-before-turn-2-1, snap-before-turn-3-2）。
	drained := worker.DrainOnce(ctx)
	if drained != 2 {
		t.Fatalf("drained = %d, want 2", drained)
	}
	if len(purger.purged) != 2 || purger.purged[0] != "snap-before-turn-2-1" || purger.purged[1] != "snap-before-turn-3-2" {
		t.Fatalf("purged = %v, want [snap-before-turn-2-1 snap-before-turn-3-2]", purger.purged)
	}

	// 尝试回退到已被窗口淘汰的 turn-2 应诚实返回 ErrPreconditionFailed。
	if _, err := coord.Rollback(ctx, "turn-2", 0, corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY, false); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("rollback expired turn-2 err = %v, want ErrPreconditionFailed", err)
	}

	// 回退到仍在窗口内的 turn-4（Inclusive 撤掉 turn-4 与 turn-5，回填 prompt 4）。
	rbOut, err := coord.Rollback(ctx, "turn-4", 0, corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY, false)
	if err != nil {
		t.Fatalf("Rollback turn-4: %v", err)
	}
	if rbOut.RestoredPrompt != "prompt 4" || len(rbOut.RolledBackTurnIDs) != 2 || rbOut.RedoCount != 1 {
		t.Fatalf("unexpected rollback outcome: %+v", rbOut)
	}

	// 模拟重建协调器（模拟 Daemon 重启）后执行 Redo，必须零损恢复 turn-4 与 turn-5。
	coordAfterRestart := harness.NewRollbackCoordinator(sessionID, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, strat, store, 2, nil)
	redoOut, err := coordAfterRestart.Redo(ctx, 1)
	if err != nil {
		t.Fatalf("Redo after restart: %v", err)
	}
	if redoOut.RedoneTurns != 2 || redoOut.RedoCount != 0 {
		t.Fatalf("unexpected redo outcome: %+v", redoOut)
	}
	// Redo 废弃的临时工作副本应入队发件箱。
	if drained := worker.DrainOnce(ctx); drained != 1 {
		t.Fatalf("redo discarded working copy drained = %d, want 1", drained)
	}

	// 当 max_checkpoints 设为 0 时，需要预分叉的策略必须诚实上报不支持。
	coordAfterRestart.SetMaxCheckpoints(0)
	if coordAfterRestart.Capabilities().SupportsConversation {
		t.Fatalf("expected SupportsConversation=false when max_checkpoints=0 for pre-turn strategy")
	}
}

type failingRestoreCheckpointer struct {
	contracts.WorkspaceCheckpointer
	failNextRestore bool
}

func (f *failingRestoreCheckpointer) RestoreSnapshot(ctx context.Context, scope contracts.WorkspaceScope, snap *contracts.WorkspaceTurnSnapshot) (uint32, error) {
	if f.failNextRestore {
		f.failNextRestore = false
		return 0, errors.New("simulated disk write failure")
	}
	return f.WorkspaceCheckpointer.RestoreSnapshot(ctx, scope, snap)
}

func TestRollbackCoordinatorDualTrackThreeModesAndCompensation(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "test.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	repoDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	gitCmd := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, cErr := cmd.CombinedOutput(); cErr != nil {
			t.Fatalf("git %v: %v (%s)", args, cErr, string(out))
		}
	}
	gitCmd("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n// baseline\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd("add", ".")
	gitCmd("commit", "-m", "baseline")
	// 进会话前已有本地未提交手改，Turn 1 文件回退也必须保留它。
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n// pre-session edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	sessionID := "sess-dual-1"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         sessionID,
		Title:             "dual",
		WorkspaceRoot:     repoDir,
		EffectiveCWD:      repoDir,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ExternalSessionID: "ext-0",
	}); err != nil {
		t.Fatal(err)
	}

	realWS := workspace.NewCheckpointManager(workspace.CheckpointManagerOptions{
		DaemonDir: filepath.Join(tmp, "daemon"),
		HomeDir:   filepath.Join(tmp, "home"),
	})
	wrapWS := &failingRestoreCheckpointer{WorkspaceCheckpointer: realWS}
	strat := &fakePreTurnStrategy{activeExtID: "ext-0"}
	coord := harness.NewRollbackCoordinator(sessionID, corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, strat, store, 20, nil)
	coord.SetWorkspace(contracts.WorkspaceScope{
		SessionID:     sessionID,
		WorkspaceRoot: repoDir,
		EffectiveCWD:  repoDir,
	}, wrapWS)

	if !coord.Capabilities().SupportsFiles || !coord.Capabilities().SupportsConversation {
		t.Fatalf("expected both SupportsConversation and SupportsFiles true: %+v", coord.Capabilities())
	}

	// Turn 1: AI 修改了 app.go 并生成了 gen.txt
	seq1, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
		SessionID: sessionID,
		TurnID:    "turn-1",
		Message: &contracts.StoredMessage{
			MessageID: "m-1",
			TurnID:    "turn-1",
			Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
			Blocks:    []*corev1.ContentBlock{{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "do turn 1"}}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.PrepareTurn(ctx, 0, "turn-1", seq1); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n// turn 1 edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "gen.txt"), []byte("turn 1 generated\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := coord.FinalizeTurn(ctx, "turn-1"); err != nil {
		t.Fatalf("FinalizeTurn: %v", err)
	}

	// 检查点列表与 Diff 预览。
	cpList, err := coord.ListCheckpoints(ctx, true)
	if err != nil || len(cpList.GetCheckpoints()) != 1 || cpList.GetCheckpoints()[0].GetCumulativeFilesChanged() != 2 {
		t.Fatalf("unexpected ListCheckpoints: %+v (err=%v)", cpList, err)
	}
	cpDiff, err := coord.GetCheckpointDiff(ctx, &corev1.GetTurnCheckpointDiffRequest{
		SessionId: sessionID,
		TurnId:    "turn-1",
	})
	if err != nil || !strings.Contains(cpDiff.GetUnifiedDiff(), "turn 1 edit") {
		t.Fatalf("unexpected GetCheckpointDiff: %+v (err=%v)", cpDiff, err)
	}

	// 1. FILES_ONLY 回退：不删除对话消息，写入 workspace ContextDelta，且紧接 Redo 后文件恢复、ContextDelta 自动抵消！
	if coord.NeedsHarnessForRollback(corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY) {
		t.Fatalf("FILES_ONLY must not require waking external harness")
	}
	filesOut, err := coord.Rollback(ctx, "turn-1", 0, corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY, false)
	if err != nil {
		t.Fatalf("Rollback FILES_ONLY: %v", err)
	}
	if len(filesOut.RolledBackTurnIDs) != 0 || filesOut.RestoredPrompt != "" || filesOut.RestoredFilesCount != 2 {
		t.Fatalf("unexpected FILES_ONLY outcome: %+v", filesOut)
	}
	if got, _ := os.ReadFile(filepath.Join(repoDir, "app.go")); string(got) != "package app\n// pre-session edit\n" {
		t.Fatalf("Turn 1 pre-session edit not restored: %q", string(got))
	}
	deltas, _ := store.ListPendingContextDeltas(ctx, sessionID)
	if len(deltas) != 1 || deltas[0].Category != contracts.ContextDeltaCategoryWorkspace {
		t.Fatalf("expected 1 workspace context delta after FILES_ONLY, got %+v", deltas)
	}
	if coord.NeedsHarnessForRedo(ctx, 1) {
		t.Fatalf("FILES_ONLY redo must not require waking external harness")
	}
	if _, err := coord.Redo(ctx, 1); err != nil {
		t.Fatalf("Redo FILES_ONLY: %v", err)
	}
	if got, _ := os.ReadFile(filepath.Join(repoDir, "app.go")); string(got) != "package app\n// turn 1 edit\n" {
		t.Fatalf("Redo FILES_ONLY did not restore file: %q", string(got))
	}
	if deltas, _ := store.ListPendingContextDeltas(ctx, sessionID); len(deltas) != 0 {
		t.Fatalf("expected workspace context delta cancelled on redo, still have %+v", deltas)
	}

	// 2. 双轨失败自动补偿防脑裂：注入一次磁盘还原失败，断言外部对话会话 ID 自动切回原 ext-0！
	wrapWS.failNextRestore = true
	if _, err := coord.Rollback(ctx, "turn-1", 0, corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES, false); err == nil {
		t.Fatalf("expected simulated disk restore failure")
	}
	if strat.activeExtID != "ext-0" {
		t.Fatalf("expected conversation strategy compensated back to ext-0, got %q", strat.activeExtID)
	}

	// 3. 模拟外部手改文件：force=false 返回 ErrWorkspaceExternalDrift，force=true 成功回退，且 Redo 找回外部手改！
	if err := os.WriteFile(filepath.Join(repoDir, "app.go"), []byte("package app\n// external editor tweak\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.Rollback(ctx, "turn-1", 0, corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES, false); !errors.Is(err, contracts.ErrWorkspaceExternalDrift) {
		t.Fatalf("expected ErrWorkspaceExternalDrift, got %v", err)
	}
	bothOut, err := coord.Rollback(ctx, "turn-1", 0, corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_AND_FILES, true)
	if err != nil {
		t.Fatalf("Rollback CONVERSATION_AND_FILES force=true: %v", err)
	}
	if bothOut.RestoredPrompt != "do turn 1" || len(bothOut.RolledBackTurnIDs) != 1 {
		t.Fatalf("unexpected CONVERSATION_AND_FILES outcome: %+v", bothOut)
	}
	if got, _ := os.ReadFile(filepath.Join(repoDir, "app.go")); string(got) != "package app\n// pre-session edit\n" {
		t.Fatalf("expected pre-session edit restored, got %q", string(got))
	}
	if _, err := coord.Redo(ctx, 1); err != nil {
		t.Fatalf("Redo CONVERSATION_AND_FILES: %v", err)
	}
	if got, _ := os.ReadFile(filepath.Join(repoDir, "app.go")); string(got) != "package app\n// external editor tweak\n" {
		t.Fatalf("expected external editor tweak recovered via Redo, got %q", string(got))
	}
}

func TestCollectAllRollbackPurges_DormantMainlineIncludesLaunchProfile(t *testing.T) {
	tmpRoot := t.TempDir()
	store, err := storage.Open(filepath.Join(tmpRoot, "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	rec := &contracts.SessionRecord{
		SessionID:         "sess-dormant-claude",
		WorkspaceRoot:     "/ws/root",
		EffectiveCWD:      "/ws/effective",
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:        "claude-code",
		ExternalSessionID: "claude-main-uuid-1",
	}
	if err := store.CreateSession(ctx, rec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	purges, err := harness.CollectAllRollbackPurges(ctx, store, rec, nil)
	if err != nil {
		t.Fatalf("CollectAllRollbackPurges: %v", err)
	}
	if len(purges) != 1 || purges[0].ExternalSessionID != "claude-main-uuid-1" || purges[0].ProviderID != "claude-code" {
		t.Fatalf("unexpected dormant mainline purges: %+v", purges)
	}
	var prof map[string]string
	if err := json.Unmarshal([]byte(purges[0].LaunchProfileJSON), &prof); err != nil {
		t.Fatalf("decode LaunchProfileJSON: %v", err)
	}
	if prof["effective_cwd"] != "/ws/effective" || prof["workspace_root"] != "/ws/root" {
		t.Fatalf("unexpected LaunchProfileJSON fields: %+v", prof)
	}
}
