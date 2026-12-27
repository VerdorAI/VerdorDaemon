//go:build unix

package daemon

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type stubPlanProjectManager struct {
	contracts.ProjectManager
	projectID, projectionDir, realRepoDir string
}

func (m *stubPlanProjectManager) GetProject(_ context.Context, projectID string) (*contracts.ProjectDetails, error) {
	if projectID != m.projectID {
		return nil, contracts.ErrNotFound
	}
	return &contracts.ProjectDetails{
		Project: &contracts.ProjectRecord{ProjectID: m.projectID, DisplayName: "proj-plan", ProjectionDir: m.projectionDir},
		Mounts: []*contracts.ProjectMountRecord{{
			MountID: "mnt-1", ProjectID: m.projectID, MountAlias: "repo-a",
			OriginRootPath: m.realRepoDir, ActiveTargetPath: m.realRepoDir, Status: contracts.MountStatusActive,
		}},
	}, nil
}

func (m *stubPlanProjectManager) SetActiveWriteChecker(contracts.ActiveWriteChecker) {}

func (m *stubPlanProjectManager) ListRegisteredRepos(_ context.Context, _ string) ([]*contracts.RegisteredRepoRecord, error) {
	return nil, nil
}

func (m *stubPlanProjectManager) BuildRegisteredReposSummary(_ context.Context) (string, error) {
	return "", nil
}

func (m *stubPlanProjectManager) TranslateVirtualToReal(_ context.Context, projectID, inputPath string, _ int64) (contracts.PathTranslationResult, error) {
	if projectID != m.projectID {
		return contracts.PathTranslationResult{}, nil
	}
	prefix := filepath.Clean(m.projectionDir) + string(filepath.Separator) + "repo-a"
	cleaned := filepath.Clean(inputPath)
	if cleaned == prefix || strings.HasPrefix(cleaned, prefix+string(filepath.Separator)) {
		return contracts.PathTranslationResult{
			Matched:        true,
			TranslatedPath: filepath.Clean(m.realRepoDir + strings.TrimPrefix(cleaned, prefix)),
		}, nil
	}
	return contracts.PathTranslationResult{}, nil
}

type planSyncRollbackSession struct {
	*mockRollbackHarnessSession
	syncCh chan []*corev1.SessionPlanSnapshot
}

func (s *planSyncRollbackSession) RollbackStrategy() contracts.RollbackStrategy {
	return &mockRollbackStrategyAdapter{sess: s.mockRollbackHarnessSession}
}

func (s *planSyncRollbackSession) SyncPlansState(plans []*corev1.SessionPlanSnapshot) {
	select {
	case s.syncCh <- cloneSessionPlanSnapshots(plans):
	default:
	}
}

type planLifecycleProvider struct {
	mu      sync.Mutex
	opens   []contracts.OpenSessionOptions
	current *planSyncRollbackSession
	onTurn  func(in contracts.TurnInput, emit func(contracts.CanonicalEvent))
}

func (p *planLifecycleProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, Id: "antigravity", Available: true,
		Capabilities: &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: true, SupportsConversationRollback: true},
	}}, nil
}

func (p *planLifecycleProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := opts
	cp.InitialPlans = cloneSessionPlanSnapshots(opts.InitialPlans)
	p.opens = append(p.opens, cp)
	base := newMockRollbackHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, "ext-plan-1")
	base.onTurn = func(in contracts.TurnInput) {
		if p.onTurn != nil {
			p.onTurn(in, func(ev contracts.CanonicalEvent) { base.events <- ev })
		}
	}
	sess := &planSyncRollbackSession{mockRollbackHarnessSession: base, syncCh: make(chan []*corev1.SessionPlanSnapshot, 8)}
	p.current = sess
	return sess, nil
}

func waitWatchFrame(t *testing.T, ch <-chan *corev1.SessionServerFrame, match func(*corev1.SessionServerFrame) bool) *corev1.SessionServerFrame {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case f := <-ch:
			if match(f) {
				return f
			}
		case <-deadline:
			t.Fatal("timed out waiting for expected watch frame")
		}
	}
}

func TestSessionPlanCapabilityHydrationSanitizeAndRestore(t *testing.T) {
	ctx := context.Background()
	nodeSrv := NewNodeServer(NodeServerConfig{DaemonID: "d-plan", DaemonEpoch: "ep-1"})
	hs, err := nodeSrv.Handshake(ctx, &corev1.HandshakeRequest{})
	if err != nil {
		t.Fatalf("Handshake: %v", err)
	}
	if !slices.Contains(hs.GetCapabilities(), contracts.CapabilitySessionPlansV1) {
		t.Fatalf("expected capability %q in %v", contracts.CapabilitySessionPlansV1, hs.GetCapabilities())
	}

	store, err := storage.Open(filepath.Join(t.TempDir(), "daemon.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	projDir := filepath.Join(t.TempDir(), "p", "deadbeef")
	realRepo := filepath.Join(t.TempDir(), "repos", "repo-a")
	pm := &stubPlanProjectManager{projectID: "proj-1", projectionDir: projDir, realRepoDir: realRepo}
	virtFile := filepath.Join(projDir, "repo-a", "docs", "plan.md")
	realFile := filepath.Join(realRepo, "docs", "plan.md")

	prov := &planLifecycleProvider{}
	prov.onTurn = func(in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
		emit(contracts.CanonicalEvent{
			Kind: contracts.CanonicalEventPlanUpdated, TurnID: in.TurnID, TimestampUnixMs: 5000,
			Plan: &contracts.PlanSnapshot{
				PlanID: "default", Kind: "checklist", Title: "修改 " + virtFile, Explanation: "参考 " + virtFile, FilePath: virtFile,
				Entries: []contracts.PlanEntry{
					{ID: "1", Content: "检查 " + virtFile, ActiveLabel: "正在检查 " + virtFile, Description: "详见 " + virtFile, Status: "in_progress"},
					{ID: "2", Content: "跳过步骤", Status: "skipped"},
				},
			},
		})
		emit(contracts.CanonicalEvent{
			Kind: contracts.CanonicalEventPlanUpdated, TurnID: in.TurnID, SubagentID: "sub-ext-1", TimestampUnixMs: 5100,
			Plan: &contracts.PlanSnapshot{
				PlanID: "proposed:1", Kind: "markdown", Title: "子代理方案", FilePath: virtFile, MarkdownContent: "审阅路径：" + virtFile,
			},
		})
	}

	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Harnesses: prov, Projects: pm, DaemonEpoch: "ep-1"})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId: "proj-1", HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, Title: "plan-virt",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	ws := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 64)}
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, ws) }()
	waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool { return f.GetWatchAttached() != nil })

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "cmd-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "run plan"}},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}

	mainFrame := waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool {
		pu := f.GetPlanUpdated()
		return pu != nil && pu.GetPlan().GetSubagentId() == "" && pu.GetPlan().GetPlanId() == "default"
	})
	subFrame := waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool {
		pu := f.GetPlanUpdated()
		return pu != nil && pu.GetPlan().GetSubagentId() == "sub-ext-1"
	})
	waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool { return f.GetTurnSettled() != nil })

	mp := mainFrame.GetPlanUpdated().GetPlan()
	if mp.GetRevision() != mainFrame.GetSeq() || strings.Contains(mp.GetTitle(), projDir) || !strings.Contains(mp.GetTitle(), realFile) ||
		!strings.Contains(mp.GetExplanation(), realFile) || mp.GetFilePath() != realFile ||
		!strings.Contains(mp.GetEntries()[0].GetActiveLabel(), realFile) || !strings.Contains(mp.GetEntries()[0].GetDescription(), realFile) {
		t.Fatalf("write-time sanitize failed on main plan: %+v", mp)
	}
	sp := subFrame.GetPlanUpdated().GetPlan()
	if sp.GetKind() != corev1.PlanKind_PLAN_KIND_MARKDOWN || strings.Contains(sp.GetMarkdownContent(), projDir) || !strings.Contains(sp.GetMarkdownContent(), realFile) {
		t.Fatalf("write-time sanitize failed on subagent markdown plan: %+v", sp)
	}

	// 直接写入含原始虚拟路径的 Markdown 计划，验证快照读时还原（含分页截断不丢计划）。
	if _, err := store.AppendPlanEventTx(ctx, sid, nil, &corev1.SessionPlanSnapshot{
		PlanId: "raw-db-md", Kind: corev1.PlanKind_PLAN_KIND_MARKDOWN, Title: "Raw " + virtFile,
		FilePath: virtFile, MarkdownContent: "RawMD " + virtFile, UpdatedUnixMs: 6000,
	}, false); err != nil {
		t.Fatalf("direct AppendPlanEventTx: %v", err)
	}
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{
		SessionId: sid, RecentMessageLimit: 1, RecentEventLimit: 1,
	})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if len(snap.GetPlans()) != 3 || snap.GetPlans()[0].GetPlanId() != "raw-db-md" ||
		strings.Contains(snap.GetPlans()[0].GetMarkdownContent(), projDir) || !strings.Contains(snap.GetPlans()[0].GetMarkdownContent(), realFile) {
		t.Fatalf("read-time translate/pagination failed on snapshot plans: %+v", snap.GetPlans())
	}

	// 休眠后唤醒驱动（Restoring == true）必须将 activePlans 深拷贝传入 OpenSessionOptions.InitialPlans。
	pool.mu.RLock()
	actor := pool.actors[sid]
	pool.mu.RUnlock()
	if actor == nil || !actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("expected actor hibernate succeed")
	}
	if err := actor.EnsureHarness(ctx); err != nil {
		t.Fatalf("EnsureHarness after hibernate: %v", err)
	}
	prov.mu.Lock()
	openCount := len(prov.opens)
	reopenOpts := prov.opens[openCount-1]
	prov.mu.Unlock()
	if openCount < 2 || !reopenOpts.Restoring || len(reopenOpts.InitialPlans) != 2 {
		t.Fatalf("expected restoring OpenSession with 2 InitialPlans, opens=%d restoring=%v plans=%d",
			openCount, reopenOpts.Restoring, len(reopenOpts.InitialPlans))
	}

	// 新开冷池水合验证：WatchAttachedEvent.Plans 自动从 session_plans 水合并执行读时路径还原。
	pool2 := NewDaemonCorePool(CorePoolConfig{Store: store, Harnesses: prov, Projects: pm, DaemonEpoch: "ep-2"})
	defer func() { _ = pool2.Close(context.Background()) }()
	ws2Ctx, ws2Cancel := context.WithCancel(ctx)
	defer ws2Cancel()
	ws2 := &mockWatchServer{ctx: ws2Ctx, ch: make(chan *corev1.SessionServerFrame, 16)}
	go func() { _ = pool2.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, ws2) }()
	att := waitWatchFrame(t, ws2.ch, func(f *corev1.SessionServerFrame) bool { return f.GetWatchAttached() != nil })
	attPlans := att.GetWatchAttached().GetPlans()
	if len(attPlans) != 3 || strings.Contains(attPlans[0].GetMarkdownContent(), projDir) || !strings.Contains(attPlans[0].GetMarkdownContent(), realFile) {
		t.Fatalf("cold-restore WatchAttached.Plans hydration/translate failed: %+v", attPlans)
	}
}

func TestSessionPlanRollbackRedoAndSyncableDriver(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(filepath.Join(t.TempDir(), "rb_plan.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	turnNo := 0
	prov := &planLifecycleProvider{}
	prov.onTurn = func(in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
		turnNo++
		if turnNo == 1 {
			emit(contracts.CanonicalEvent{
				Kind: contracts.CanonicalEventPlanUpdated, TurnID: in.TurnID, TimestampUnixMs: 1000,
				Plan: &contracts.PlanSnapshot{
					PlanID: "default", Kind: "checklist", Title: "Turn1 Plan",
					Entries: []contracts.PlanEntry{{ID: "1", Content: "步一", Status: "completed"}},
				},
			})
			return
		}
		emit(contracts.CanonicalEvent{
			Kind: contracts.CanonicalEventPlanUpdated, TurnID: in.TurnID, TimestampUnixMs: 2000,
			Plan: &contracts.PlanSnapshot{
				PlanID: "default", Kind: "checklist", Title: "Turn2 Plan",
				Entries: []contracts.PlanEntry{{ID: "1", Content: "步二", Status: "in_progress"}},
			},
		})
		emit(contracts.CanonicalEvent{
			Kind: contracts.CanonicalEventPlanUpdated, TurnID: in.TurnID, TimestampUnixMs: 2100,
			Plan: &contracts.PlanSnapshot{
				PlanID: "extra", Kind: "markdown", Title: "Turn2 Extra", MarkdownContent: "extra body",
			},
		})
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store: store, Harnesses: prov, RollbackFactory: harness.NewRollbackCoordinatorFactory(), DaemonEpoch: "ep-rb",
	})
	defer func() { _ = pool.Close(context.Background()) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: t.TempDir(), HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, Title: "rb-plans",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	ws := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 64)}
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, ws) }()
	waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool { return f.GetWatchAttached() != nil })

	submitAndWait := func(cmdID, prompt string) {
		t.Helper()
		if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId: sid, ClientCmdId: cmdID,
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt}},
		}); err != nil {
			t.Fatalf("SubmitTurn %s: %v", cmdID, err)
		}
		waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool { return f.GetTurnSettled() != nil })
	}

	submitAndWait("c1", "first")
	submitAndWait("c2", "second")

	// 回退 Turn 2：校验 SyncPlansState、removed(extra) 与 updated(default->Turn1 Plan) 且 revision == rbSeq。
	rbResp, err := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId: sid, Steps: 1, Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	})
	if err != nil {
		t.Fatalf("RollbackSession: %v", err)
	}
	rbSeq := rbResp.GetSeq()
	rmFrame := waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool {
		pu := f.GetPlanUpdated()
		return pu != nil && pu.GetRemoved() && pu.GetPlan().GetPlanId() == "extra"
	})
	updFrame := waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool {
		pu := f.GetPlanUpdated()
		return pu != nil && !pu.GetRemoved() && pu.GetPlan().GetPlanId() == "default"
	})
	if rmFrame.GetPlanUpdated().GetPlan().GetRevision() != rbSeq ||
		updFrame.GetPlanUpdated().GetPlan().GetRevision() != rbSeq ||
		updFrame.GetPlanUpdated().GetPlan().GetTitle() != "Turn1 Plan" {
		t.Fatalf("unexpected rollback plan frames: rm=%+v upd=%+v rbSeq=%d", rmFrame.GetPlanUpdated(), updFrame.GetPlanUpdated(), rbSeq)
	}
	select {
	case synced := <-prov.current.syncCh:
		if len(synced) != 1 || synced[0].GetTitle() != "Turn1 Plan" {
			t.Fatalf("unexpected SyncPlansState on rollback: %+v", synced)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SyncPlansState on rollback")
	}

	// Redo 恢复 Turn 2：校验广播 Turn2 Plan + extra，且 revision == redoSeq > rbSeq。
	redoResp, err := pool.RedoSession(ctx, &corev1.RedoSessionRequest{SessionId: sid, Steps: 1})
	if err != nil {
		t.Fatalf("RedoSession: %v", err)
	}
	redoSeq := redoResp.GetSeq()
	if redoSeq <= rbSeq {
		t.Fatalf("expected redoSeq %d > rbSeq %d", redoSeq, rbSeq)
	}
	redoMain := waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool {
		pu := f.GetPlanUpdated()
		return pu != nil && !pu.GetRemoved() && pu.GetPlan().GetPlanId() == "default"
	})
	redoExtra := waitWatchFrame(t, ws.ch, func(f *corev1.SessionServerFrame) bool {
		pu := f.GetPlanUpdated()
		return pu != nil && !pu.GetRemoved() && pu.GetPlan().GetPlanId() == "extra"
	})
	if redoMain.GetPlanUpdated().GetPlan().GetTitle() != "Turn2 Plan" ||
		redoMain.GetPlanUpdated().GetPlan().GetRevision() != redoSeq ||
		redoExtra.GetPlanUpdated().GetPlan().GetRevision() != redoSeq {
		t.Fatalf("unexpected redo plan frames: main=%+v extra=%+v redoSeq=%d", redoMain.GetPlanUpdated(), redoExtra.GetPlanUpdated(), redoSeq)
	}
	select {
	case synced := <-prov.current.syncCh:
		if len(synced) != 2 {
			t.Fatalf("unexpected SyncPlansState on redo: %+v", synced)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SyncPlansState on redo")
	}
}
