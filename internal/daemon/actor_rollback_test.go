package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockRollbackHarnessSession struct {
	mu          sync.Mutex
	kind        corev1.HarnessKind
	extID       string
	events      chan contracts.CanonicalEvent
	closed      bool
	beforeCount int
	rollbackCnt int
	redoCnt     int
	onTurn      func(input contracts.TurnInput)
}

func newMockRollbackHarnessSession(kind corev1.HarnessKind, extID string) *mockRollbackHarnessSession {
	return &mockRollbackHarnessSession{
		kind:   kind,
		extID:  extID,
		events: make(chan contracts.CanonicalEvent, 64),
	}
}

func (m *mockRollbackHarnessSession) Kind() corev1.HarnessKind { return m.kind }
func (m *mockRollbackHarnessSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsStreaming:            true,
		SupportsSessionResume:        true,
		SupportsConversationRollback: true,
	}
}
func (m *mockRollbackHarnessSession) ExternalSessionID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.extID
}
func (m *mockRollbackHarnessSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	m.mu.Lock()
	ext := m.extID
	hook := m.onTurn
	m.mu.Unlock()
	go func() {
		if hook != nil {
			hook(input)
		}
		m.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTextDelta,
			TurnID:          input.TurnID,
			TextDelta:       "reply:" + input.Prompt,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
		m.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          input.TurnID,
			TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
	}()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: ext}, nil
}
func (m *mockRollbackHarnessSession) Steer(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (m *mockRollbackHarnessSession) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (m *mockRollbackHarnessSession) Interrupt(_ context.Context, _, _ string) error { return nil }
func (m *mockRollbackHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (m *mockRollbackHarnessSession) Events() <-chan contracts.CanonicalEvent { return m.events }
func (m *mockRollbackHarnessSession) Close(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.closed = true
		close(m.events)
	}
	return nil
}

type mockWatchServer struct {
	grpc.ServerStream
	ctx context.Context
	ch  chan *corev1.SessionServerFrame
}

func (s *mockWatchServer) Context() context.Context { return s.ctx }
func (s *mockWatchServer) Send(frame *corev1.SessionServerFrame) error {
	s.ch <- frame
	return nil
}

type mockRollbackStrategyAdapter struct {
	sess *mockRollbackHarnessSession
}

func (a *mockRollbackStrategyAdapter) Capabilities() contracts.RollbackStrategyCapabilities {
	return contracts.RollbackStrategyCapabilities{
		SupportsConversation:   true,
		RequiresPreTurnCapture: true,
	}
}
func (a *mockRollbackStrategyAdapter) BeforeTurn(_ context.Context, turnIndex int, turnID string) (*contracts.TurnRollbackAnchor, error) {
	a.sess.mu.Lock()
	defer a.sess.mu.Unlock()
	a.sess.beforeCount++
	return &contracts.TurnRollbackAnchor{
		TurnID:            turnID,
		PreTurnExternalID: fmt.Sprintf("ext-snap-%s-%d", turnID, turnIndex),
	}, nil
}
func (a *mockRollbackStrategyAdapter) Rollback(_ context.Context, isFirstTurn bool, anchor contracts.TurnRollbackAnchor, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	a.sess.mu.Lock()
	defer a.sess.mu.Unlock()
	a.sess.rollbackCnt++
	prev := a.sess.extID
	next := "ext-work-" + anchor.PreTurnExternalID
	if isFirstTurn {
		next = "ext-work-empty"
	}
	a.sess.extID = next
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: next,
		RedoToken: contracts.RollbackRedoToken{
			PreviousExternalSessionID: prev,
			WorkingCopyExternalID:     next,
		},
	}, nil
}
func (a *mockRollbackStrategyAdapter) Redo(_ context.Context, token contracts.RollbackRedoToken, _ []*contracts.StoredMessage) (*contracts.RollbackApplyResult, error) {
	a.sess.mu.Lock()
	defer a.sess.mu.Unlock()
	a.sess.redoCnt++
	a.sess.extID = token.PreviousExternalSessionID
	return &contracts.RollbackApplyResult{
		UpdatedExternalSessionID: token.PreviousExternalSessionID,
	}, nil
}
func (a *mockRollbackStrategyAdapter) BuildPurgeTargets(anchors []contracts.TurnRollbackAnchor) []contracts.HarnessStoragePurgeTarget {
	out := make([]contracts.HarnessStoragePurgeTarget, 0, len(anchors))
	for _, anchor := range anchors {
		if anchor.PreTurnExternalID != "" {
			out = append(out, contracts.HarnessStoragePurgeTarget{
				OriginSessionID:   anchor.SessionID,
				HarnessKind:       a.sess.kind,
				ExternalSessionID: anchor.PreTurnExternalID,
			})
		}
	}
	return out
}

type mockRollbackProvider struct {
	mu        sync.Mutex
	sess      *mockRollbackHarnessSession
	onTurn    func(input contracts.TurnInput)
	openCount int
	purged    []string
	purgeCh   chan string
}

func (p *mockRollbackProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:         corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Id:           "antigravity",
		Available:    true,
		Capabilities: &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsConversationRollback: true},
	}}, nil
}

func (p *mockRollbackProvider) OpenSession(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.openCount++
	if p.sess == nil || p.sess.closed {
		p.sess = newMockRollbackHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, "ext-main-init")
		p.sess.onTurn = p.onTurn
	}
	return &mockRollbackHarnessWrapper{mockRollbackHarnessSession: p.sess}, nil
}

func (p *mockRollbackProvider) PurgeExternalSession(_ context.Context, target contracts.HarnessStoragePurgeTarget) error {
	p.mu.Lock()
	p.purged = append(p.purged, target.ExternalSessionID)
	p.mu.Unlock()
	select {
	case p.purgeCh <- target.ExternalSessionID:
	default:
	}
	return nil
}

type mockRollbackHarnessWrapper struct {
	*mockRollbackHarnessSession
}

func (w *mockRollbackHarnessWrapper) RollbackStrategy() contracts.RollbackStrategy {
	return &mockRollbackStrategyAdapter{sess: w.mockRollbackHarnessSession}
}

func TestDaemonPoolRollbackRedoSlashAndDeletePurge(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "daemon.sqlite3")
	store, err := storage.Open(dbPath)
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
		DaemonEpoch:         "test-epoch",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	ctx := context.Background()
	wsDir := t.TempDir()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Title:         "rb-e2e",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessID := created.GetSession().GetSessionId()

	// 打开 WatchSession 订阅，校验所有帧 seq 严格单调递增且零 StreamGapEvent。
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	framesCh := make(chan *corev1.SessionServerFrame, 128)
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: framesCh}
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sessID, AfterSeq: 0}, watchSrv)
		close(framesCh)
	}()

	var (
		seqMu     sync.Mutex
		lastSeq   uint64
		sawRB     bool
		sawRedo   bool
		sawGap    bool
		settledCh = make(chan string, 8)
	)
	go func() {
		for frame := range framesCh {
			if frame == nil {
				continue
			}
			seqMu.Lock()
			if frame.GetSeq() > 0 {
				if frame.GetSeq() <= lastSeq {
					t.Errorf("non-monotonic frame seq: got %d after %d", frame.GetSeq(), lastSeq)
				}
				lastSeq = frame.GetSeq()
			}
			switch frame.Event.(type) {
			case *corev1.SessionServerFrame_StreamGap:
				sawGap = true
			case *corev1.SessionServerFrame_SessionRolledBack:
				sawRB = true
			case *corev1.SessionServerFrame_SessionRedone:
				sawRedo = true
			case *corev1.SessionServerFrame_TurnSettled:
				settledCh <- frame.GetTurnId()
			}
			seqMu.Unlock()
		}
	}()

	// 连续提交 2 轮对话并等待结算。
	submitAndWait := func(cmdID, prompt string) string {
		t.Helper()
		resp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sessID,
			ClientCmdId: cmdID,
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{
				SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt},
			},
		})
		if err != nil {
			t.Fatalf("SubmitTurn %s: %v", prompt, err)
		}
		select {
		case tid := <-settledCh:
			if tid != resp.GetTurnId() {
				t.Fatalf("settled turn %q != %q", tid, resp.GetTurnId())
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting turn %s to settle", prompt)
		}
		return resp.GetTurnId()
	}

	_ = submitAndWait("cmd-1", "first question")
	turn2ID := submitAndWait("cmd-2", "second question")

	// Phase 2 文件回退模式必须返回 Unimplemented。
	if _, err := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId:    sessID,
		TargetTurnId: turn2ID,
		Mode:         corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY,
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("FILES_ONLY code = %v, want Unimplemented", status.Code(err))
	}

	// 1. 执行 Inclusive 回退到第 2 轮，检查 restored_prompt 回填与快照裁剪。
	rbResp, err := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId:    sessID,
		TargetTurnId: turn2ID,
		Mode:         corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	})
	if err != nil {
		t.Fatalf("RollbackSession: %v", err)
	}
	if rbResp.GetRolledBackTurns() != 1 || rbResp.GetRestoredPrompt() != "second question" || rbResp.GetSession().GetRedoCount() != 1 {
		t.Fatalf("unexpected rollback resp: %+v", rbResp)
	}

	snapAfterRB, err := store.GetSnapshotData(ctx, sessID, 50)
	if err != nil {
		t.Fatalf("GetSnapshotData after RB: %v", err)
	}
	// 第 1 轮应剩 user + assistant 两条消息。
	if len(snapAfterRB.Messages) != 2 {
		t.Fatalf("active messages after rollback = %d, want 2", len(snapAfterRB.Messages))
	}

	// 2. 通过 /redo 斜杠命令零损恢复第 2 轮。
	redoSlashResp, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "cmd-redo-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/redo"},
		},
	})
	if err != nil {
		t.Fatalf("Slash /redo: %v", err)
	}
	if redoSlashResp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("unexpected slash /redo status: %v", redoSlashResp.GetStatus())
	}

	snapAfterRedo, err := store.GetSnapshotData(ctx, sessID, 50)
	if err != nil {
		t.Fatalf("GetSnapshotData after Redo: %v", err)
	}
	if len(snapAfterRedo.Messages) != 4 || snapAfterRedo.Session.RedoCount != 0 {
		t.Fatalf("active messages after redo = %d (redo_count=%d), want 4 (0)", len(snapAfterRedo.Messages), snapAfterRedo.Session.RedoCount)
	}

	// 等待流帧落到 watcher。
	time.Sleep(100 * time.Millisecond)
	seqMu.Lock()
	if sawGap || !sawRB || !sawRedo {
		t.Fatalf("watcher flags: sawGap=%v sawRB=%v sawRedo=%v", sawGap, sawRB, sawRedo)
	}
	seqMu.Unlock()

	// 3. DeleteSession 必须将残留的第 2 轮预分叉快照自动送入 pending_external_purges 并由后台 Worker 清理。
	if _, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessID}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	wantSnap := fmt.Sprintf("ext-snap-%s-1", turn2ID)
	deadline := time.After(3 * time.Second)
	found := false
	for !found {
		select {
		case got := <-prov.purgeCh:
			if got == wantSnap {
				found = true
			}
		case <-deadline:
			prov.mu.Lock()
			t.Fatalf("timed out waiting for external purge %q; purged so far: %v", wantSnap, prov.purged)
			prov.mu.Unlock()
		}
	}
}

func runGitForActorTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestDaemonPoolThreeModeWorkspaceRollbackDormantSlashAndDiff(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	tmpRoot := t.TempDir()
	dbPath := filepath.Join(tmpRoot, "daemon.sqlite3")
	daemonDir := filepath.Join(tmpRoot, "daemon-state")
	wsDir := filepath.Join(tmpRoot, "repo")
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatalf("mkdir repo: %v", err)
	}

	runGitForActorTest(t, wsDir, "init")
	runGitForActorTest(t, wsDir, "config", "user.email", "test@verdor.dev")
	runGitForActorTest(t, wsDir, "config", "user.name", "Verdor Test")
	appFile := filepath.Join(wsDir, "app.txt")
	extraFile := filepath.Join(wsDir, "extra.txt")
	if err := os.WriteFile(appFile, []byte("v0\n"), 0o644); err != nil {
		t.Fatalf("write v0: %v", err)
	}
	runGitForActorTest(t, wsDir, "add", "app.txt")
	runGitForActorTest(t, wsDir, "commit", "-m", "init")

	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	wsCheckpointer := workspace.NewCheckpointManager(workspace.CheckpointManagerOptions{
		DaemonDir: daemonDir,
		HomeDir:   filepath.Join(tmpRoot, "fake-home"),
	})

	prov := &mockRollbackProvider{
		purgeCh: make(chan string, 16),
		onTurn: func(input contracts.TurnInput) {
			switch input.Prompt {
			case "turn-1":
				_ = os.WriteFile(appFile, []byte("v1\n"), 0o644)
			case "turn-2":
				_ = os.WriteFile(appFile, []byte("v2\n"), 0o644)
				_ = os.WriteFile(extraFile, []byte("new-from-t2\n"), 0o644)
			}
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:                 store,
		WorkspaceCheckpointer: wsCheckpointer,
		Harnesses:             prov,
		RollbackFactory:       harness.NewRollbackCoordinatorFactory(),
		ExternalPurgeWorker:   harness.NewExternalPurgeWorker(store, prov),
		DaemonEpoch:           "test-epoch-1",
	})

	ctx := context.Background()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		Title:         "rb-phase2",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if !created.GetSession().GetHarnessCapabilities().GetSupportsCheckpointUndo() {
		t.Fatalf("expected SupportsCheckpointUndo = true on session create")
	}
	sessID := created.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(ctx)
	framesCh := make(chan *corev1.SessionServerFrame, 128)
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: framesCh}
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sessID, AfterSeq: 0}, watchSrv)
	}()
	settledCh := make(chan string, 8)
	go func() {
		for frame := range framesCh {
			if frame != nil && frame.GetTurnSettled() != nil {
				settledCh <- frame.GetTurnId()
			}
		}
	}()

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
			t.Fatalf("SubmitTurn %s: %v", prompt, sErr)
		}
		select {
		case <-settledCh:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting turn %s", prompt)
		}
		return resp.GetTurnId()
	}

	_ = submitAndWait("c1", "turn-1")
	turn2ID := submitAndWait("c2", "turn-2")

	// 1. 审阅检查点列表与单轮 Unified Diff。
	cpList, err := pool.ListTurnCheckpoints(ctx, &corev1.ListTurnCheckpointsRequest{
		SessionId:       sessID,
		IncludeFileList: true,
	})
	if err != nil {
		t.Fatalf("ListTurnCheckpoints: %v", err)
	}
	if len(cpList.GetCheckpoints()) != 2 {
		t.Fatalf("checkpoints len = %d, want 2", len(cpList.GetCheckpoints()))
	}
	cp2 := cpList.GetCheckpoints()[1]
	if !cp2.GetCanRollbackConversation() || !cp2.GetCanRollbackFiles() || cp2.GetCumulativeFilesChanged() != 2 {
		t.Fatalf("unexpected cp2 summary: %+v", cp2)
	}
	diffResp, err := pool.GetTurnCheckpointDiff(ctx, &corev1.GetTurnCheckpointDiffRequest{
		SessionId: sessID,
		TurnId:    turn2ID,
	})
	if err != nil {
		t.Fatalf("GetTurnCheckpointDiff: %v", err)
	}
	if !strings.Contains(diffResp.GetUnifiedDiff(), "+v2") || !strings.Contains(diffResp.GetUnifiedDiff(), "+new-from-t2") {
		t.Fatalf("unexpected unified diff:\n%s", diffResp.GetUnifiedDiff())
	}

	// 2. 注入对话后外部手动修改，验证 RPC 漂移守卫（FailedPrecondition）、斜杠友好提示与 --force 放行。
	if err := os.WriteFile(appFile, []byte("manual-user-edit\n"), 0o644); err != nil {
		t.Fatalf("write manual edit: %v", err)
	}
	_, err = pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId: sessID,
		Steps:     1,
		Mode:      corev1.RollbackMode_ROLLBACK_MODE_FILES_ONLY,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on external drift RPC, got %v (%v)", status.Code(err), err)
	}
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "c-undo-drift",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/undo", Args: []string{"--files"}},
		},
	}); err != nil {
		t.Fatalf("Slash /undo --files on drift should emit inline warning event: %v", err)
	}
	if gotBeforeForce, _ := os.ReadFile(appFile); string(gotBeforeForce) != "manual-user-edit\n" {
		t.Fatalf("app.txt mutated without --force: %q", string(gotBeforeForce))
	}

	// /undo --files --force：仅还原文件至 Turn 2 前（v1），对话保留 4 条消息。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "c-undo-files-force",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/undo", Args: []string{"--files", "--force"}},
		},
	}); err != nil {
		t.Fatalf("Slash /undo --files --force: %v", err)
	}
	gotApp, _ := os.ReadFile(appFile)
	if string(gotApp) != "v1\n" {
		t.Fatalf("app.txt after /undo --files = %q, want v1", string(gotApp))
	}
	if _, statErr := os.Stat(extraFile); !os.IsNotExist(statErr) {
		t.Fatalf("expected extra.txt removed after /undo --files, err=%v", statErr)
	}
	snapFilesOnly, _ := store.GetSnapshotData(ctx, sessID, 50)
	if len(snapFilesOnly.Messages) != 4 {
		t.Fatalf("messages after FILES_ONLY undo = %d, want 4", len(snapFilesOnly.Messages))
	}

	// 3. 关闭当前连接池模拟守护进程重启/休眠，验证冷态零外部子进程唤醒的 /redo 与 /undo --files！
	watchCancel()
	_ = pool.Close(ctx)

	coldProv := &mockRollbackProvider{purgeCh: make(chan string, 16)}
	coldPool := NewDaemonCorePool(CorePoolConfig{
		Store:                 store,
		WorkspaceCheckpointer: wsCheckpointer,
		Harnesses:             coldProv,
		RollbackFactory:       harness.NewRollbackCoordinatorFactory(),
		ExternalPurgeWorker:   harness.NewExternalPurgeWorker(store, coldProv),
		DaemonEpoch:           "test-epoch-2",
	})
	defer func() { _ = coldPool.Close(ctx) }()

	// 冷态 ListTurnCheckpoints 不唤醒引擎，且准确回报对话与文件双可回退标记。
	coldCPs, err := coldPool.ListTurnCheckpoints(ctx, &corev1.ListTurnCheckpointsRequest{SessionId: sessID})
	if err != nil {
		t.Fatalf("cold ListTurnCheckpoints: %v", err)
	}
	if len(coldCPs.GetCheckpoints()) != 2 || !coldCPs.GetCheckpoints()[1].GetCanRollbackConversation() || !coldCPs.GetCheckpoints()[1].GetCanRollbackFiles() {
		t.Fatalf("unexpected cold checkpoints: %+v", coldCPs.GetCheckpoints())
	}

	// 冷态 /redo（栈顶为 FILES_ONLY）：零唤醒字节级找回被覆盖的外部手动修改！
	if _, err := coldPool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "cold-redo-files",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/redo"},
		},
	}); err != nil {
		t.Fatalf("cold /redo: %v", err)
	}
	gotAppAfterRedo, _ := os.ReadFile(appFile)
	if string(gotAppAfterRedo) != "manual-user-edit\n" {
		t.Fatalf("app.txt after cold /redo = %q, want manual-user-edit", string(gotAppAfterRedo))
	}
	coldProv.mu.Lock()
	if coldProv.openCount != 0 {
		t.Fatalf("expected 0 OpenSession calls during cold FILES_ONLY redo, got %d", coldProv.openCount)
	}
	coldProv.mu.Unlock()

	// 冷态 /undo --files --force 同样零子进程唤醒！
	if _, err := coldPool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "cold-undo-files",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/undo", Args: []string{"--files", "--force"}},
		},
	}); err != nil {
		t.Fatalf("cold /undo --files: %v", err)
	}
	if _, err := coldPool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "cold-redo-files-2",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/redo"},
		},
	}); err != nil {
		t.Fatalf("cold /redo 2: %v", err)
	}
	coldProv.mu.Lock()
	if coldProv.openCount != 0 {
		t.Fatalf("expected 0 OpenSession calls after cold FILES_ONLY undo+redo, got %d", coldProv.openCount)
	}
	coldProv.mu.Unlock()

	// 冷态 /undo --force（默认 CONVERSATION_AND_FILES）：按需懒唤醒引擎，同时回退对话与文件！
	if _, err := coldPool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessID,
		ClientCmdId: "cold-undo-both",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/undo", Args: []string{"--force"}},
		},
	}); err != nil {
		t.Fatalf("cold /undo --force (both): %v", err)
	}
	coldProv.mu.Lock()
	if coldProv.openCount != 1 {
		t.Fatalf("expected 1 OpenSession call for CONVERSATION_AND_FILES undo, got %d", coldProv.openCount)
	}
	coldProv.mu.Unlock()

	snapBoth, _ := store.GetSnapshotData(ctx, sessID, 50)
	if len(snapBoth.Messages) != 2 {
		t.Fatalf("messages after CONVERSATION_AND_FILES undo = %d, want 2", len(snapBoth.Messages))
	}
	gotAppBoth, _ := os.ReadFile(appFile)
	if string(gotAppBoth) != "v1\n" {
		t.Fatalf("app.txt after CONVERSATION_AND_FILES undo = %q, want v1", string(gotAppBoth))
	}

	// 4. 删除会话，验证 refs/verdor/checkpoints/<sid>/* 被彻底回收清零。
	if _, err := coldPool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessID}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	refsOut := runGitForActorTest(t, wsDir, "for-each-ref", "refs/verdor/checkpoints/")
	if refsOut != "" {
		t.Fatalf("expected all checkpoint refs pruned on DeleteSession, remaining:\n%s", refsOut)
	}
}

// TestRestoreDormantActorWithConfigAndRollbackNoDeadlock 验证同时注入 Config 与 RollbackFactory 时，
// 懒恢复历史休眠会话绝不因 p.mu.Lock() 重入 resolveMaxRollbackCheckpoints -> p.mu.RLock() 触发自死锁。
func TestRestoreDormantActorWithConfigAndRollbackNoDeadlock(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "daemon.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	wsDir := t.TempDir()
	nowMs := time.Now().UnixMilli()
	const sessID = "sess-cold-restore-deadlock-regression"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sessID,
		Title:         "persisted-session",
		WorkspaceRoot: wsDir,
		EffectiveCWD:  wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("CreateSession in store: %v", err)
	}

	prov := &mockRollbackProvider{purgeCh: make(chan string, 4)}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:           store,
		Config:          &stubSettingsConfig{settings: &contracts.SettingsConfig{}},
		Harnesses:       prov,
		RollbackFactory: harness.NewRollbackCoordinatorFactory(),
		DaemonEpoch:     "cold-restore-epoch",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	done := make(chan error, 1)
	go func() {
		snap, snapErr := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
			SessionId: sessID,
		})
		if snapErr != nil {
			done <- fmt.Errorf("GetSessionSnapshot: %w", snapErr)
			return
		}
		if snap.GetSession().GetSessionId() != sessID {
			done <- fmt.Errorf("snapshot session_id = %q, want %q", snap.GetSession().GetSessionId(), sessID)
			return
		}
		// 紧接着调用依赖 p.mu.RLock() 的 ActiveTurnCount（NodeService.Handshake 路径）确认池锁完全畅通。
		_ = pool.ActiveTurnCount()
		done <- nil
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock detected: restoreDormantActorSingleflight blocked on p.mu while Config and RollbackFactory are both set")
	}
}

func TestDormantClaudeAndCodexCheckpointsAndDeleteMainlinePurge(t *testing.T) {
	tmpRoot := t.TempDir()
	store, err := storage.Open(filepath.Join(tmpRoot, "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	nowMs := time.Now().UnixMilli()
	wsDir := filepath.Join(tmpRoot, "ws")
	if err := os.MkdirAll(wsDir, 0o755); err != nil {
		t.Fatalf("mkdir ws: %v", err)
	}

	for _, tc := range []struct {
		sessID     string
		kind       corev1.HarnessKind
		providerID string
		extID      string
	}{
		{sessID: "dormant-claude", kind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, providerID: "claude-code", extID: "claude-ext-1"},
		{sessID: "dormant-codex", kind: corev1.HarnessKind_HARNESS_KIND_CODEX, providerID: "codex", extID: "codex-thr-1"},
	} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:         tc.sessID,
			Title:             tc.sessID,
			WorkspaceRoot:     wsDir,
			EffectiveCWD:      wsDir,
			HarnessKind:       tc.kind,
			ProviderID:        tc.providerID,
			ExternalSessionID: tc.extID,
			HarnessCapabilities: &corev1.HarnessCapabilities{
				SupportsConversationRollback: true,
			},
			TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
			CreatedUnixMs: nowMs,
			UpdatedUnixMs: nowMs,
		}); err != nil {
			t.Fatalf("CreateSession %s: %v", tc.sessID, err)
		}
		for i, tid := range []string{"turn-1", "turn-2"} {
			if _, err := store.CommitTurnTx(ctx, contracts.CommitTurnParams{
				SessionID:       tc.sessID,
				TurnID:          tid,
				TimestampUnixMs: nowMs + int64(i),
				Message: &contracts.StoredMessage{
					MessageID: fmt.Sprintf("msg-%s-%s", tc.sessID, tid),
					SessionID: tc.sessID,
					TurnID:    tid,
					Role:      corev1.MessageRole_MESSAGE_ROLE_USER,
					Blocks: []*corev1.ContentBlock{
						{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: "msg " + tid}}},
					},
					CreatedUnixMs: nowMs + int64(i),
				},
			}); err != nil {
				t.Fatalf("CommitTurnTx %s/%s: %v", tc.sessID, tid, err)
			}
		}
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:           store,
		Config:          &stubSettingsConfig{settings: &contracts.SettingsConfig{}},
		Harnesses:       &mockRollbackProvider{purgeCh: make(chan string, 4)},
		RollbackFactory: harness.NewRollbackCoordinatorFactory(),
		DaemonEpoch:     "dormant-claude-codex-epoch",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	for _, sessID := range []string{"dormant-claude", "dormant-codex"} {
		cpResp, err := pool.ListTurnCheckpoints(ctx, &corev1.ListTurnCheckpointsRequest{SessionId: sessID})
		if err != nil {
			t.Fatalf("ListTurnCheckpoints(%s): %v", sessID, err)
		}
		if len(cpResp.GetCheckpoints()) != 2 {
			t.Fatalf("%s checkpoints len = %d, want 2", sessID, len(cpResp.GetCheckpoints()))
		}
		for _, cp := range cpResp.GetCheckpoints() {
			if !cp.GetCanRollbackConversation() {
				t.Fatalf("%s turn %s expected CanRollbackConversation=true in dormant state", sessID, cp.GetTurnId())
			}
		}
		if _, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessID}); err != nil {
			t.Fatalf("DeleteSession(%s): %v", sessID, err)
		}
	}

	pending, err := store.ListDueExternalPurges(ctx, nowMs+10_000, 10)
	if err != nil {
		t.Fatalf("ListDueExternalPurges: %v", err)
	}
	foundByExt := make(map[string]contracts.PendingExternalPurge, len(pending))
	for _, p := range pending {
		foundByExt[p.ExternalSessionID] = p
	}
	for _, extID := range []string{"claude-ext-1", "codex-thr-1"} {
		item, ok := foundByExt[extID]
		if !ok {
			t.Fatalf("expected dormant DeleteSession to enqueue mainline purge for %q, got %+v", extID, pending)
		}
		var prof map[string]string
		if err := json.Unmarshal([]byte(item.LaunchProfileJSON), &prof); err != nil {
			t.Fatalf("unmarshal LaunchProfileJSON for %q: %v", extID, err)
		}
		if prof["effective_cwd"] != wsDir || prof["workspace_root"] != wsDir || prof["isolation_mode"] == "" {
			t.Fatalf("unexpected LaunchProfileJSON for %q: %+v", extID, prof)
		}
	}
}
