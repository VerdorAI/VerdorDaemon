package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type compTestHarnessSession struct {
	*mockRollbackHarnessSession
	compactReminders atomic.Int32
	onStartTurn      func(input contracts.TurnInput)
}

func newCompTestHarnessSession(kind corev1.HarnessKind, extID string) *compTestHarnessSession {
	base := newMockRollbackHarnessSession(kind, extID)
	base.events = make(chan contracts.CanonicalEvent, 512)
	return &compTestHarnessSession{mockRollbackHarnessSession: base}
}

func (s *compTestHarnessSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	s.mu.Lock()
	ext := s.extID
	hook := s.onStartTurn
	s.mu.Unlock()
	if hook != nil {
		go hook(input)
	}
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: ext}, nil
}
func (s *compTestHarnessSession) MarkCompactedReminder() { s.compactReminders.Add(1) }
func (s *compTestHarnessSession) ToolSchemaLoadMode() corev1.ToolSchemaLoadMode {
	return corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_LAZY
}
func (s *compTestHarnessSession) ExposesMCPTools() bool { return true }
func (s *compTestHarnessSession) RollbackStrategy() contracts.RollbackStrategy {
	return &mockRollbackStrategyAdapter{sess: s.mockRollbackHarnessSession}
}

type compTestHarnessProvider struct {
	sess *compTestHarnessSession
}

func (p *compTestHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}
func (p *compTestHarnessProvider) OpenSession(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	return p.sess, nil
}

func TestActorThreeWayCompactionAndSubagentIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	hSess := newCompTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, "ext-comp-1")
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-comp-3way",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ProviderID:  "antigravity",
		},
		Harness: hSess,
		InitialStaticContext: &ContextStaticBaseline{
			HarnessKind:        corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			InstructionContent: "Follow design/0095",
			SkillsSummary:      "# Verdor Skills\n- verdor-github-help",
			TotalEnabledSkills: 1,
			ToolSchemaLoadMode: corev1.ToolSchemaLoadMode_TOOL_SCHEMA_LOAD_MODE_LAZY,
			ExposesMCPTools:    true,
		},
	})
	defer func() { _ = actor.Close(context.Background()) }()

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 64)}
	go func() { _ = actor.WatchSession(0, watchSrv) }()

	// 跳过握手帧。
	select {
	case <-watchSrv.ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}

	// 注入子代理大输出与文本（SubagentID != ""），随后发一次主线 UsageUpdated，核验子代理零串账。
	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTextDelta,
		TurnID:     "t-sub",
		SubagentID: "sub-worker-1",
		TextDelta:  strings.Repeat("SUBAGENT_NOISE ", 1000),
	}
	hSess.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		TurnID:     "t-sub",
		SubagentID: "sub-worker-1",
		ToolCallID: "sub-tc-1",
		ToolName:   "read_file",
		Output:     strings.Repeat("SUBAGENT_OUTPUT ", 1000),
	}
	hSess.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventUsageUpdated,
		TurnID:        "t-sub",
		ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 10000, MaxTokens: 200000},
	}

	waitUsage := func(t *testing.T) *corev1.UsageUpdatedEvent {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case f := <-watchSrv.ch:
				if uu := f.GetUsageUpdated(); uu != nil {
					return uu
				}
			case <-deadline:
				t.Fatal("timeout waiting UsageUpdatedEvent")
			}
		}
	}

	uSub := waitUsage(t)
	compSub := contracts.ContextCompositionFromProto(uSub.GetContextWindow().GetComposition())
	if compSub == nil {
		t.Fatal("expected Composition attached on UsageUpdated")
	}
	if act := findCategory(t, compSub, corev1.ContextCategory_CONTEXT_CATEGORY_TOOL_ACTIVITY); act.Tokens != 0 {
		t.Fatalf("subagent tool output leaked into parent TOOL_ACTIVITY: %+v", act)
	}
	if conv := findCategory(t, compSub, corev1.ContextCategory_CONTEXT_CATEGORY_CONVERSATION); conv.Tokens != 0 {
		t.Fatalf("subagent text leaked into parent CONVERSATION: %+v", conv)
	}

	// 路 1：CanonicalEventCompactionUpdated(completed) 携带 ev.ContextWindow（修复 actor_events.go:1353 丢弃漏洞）。
	hSess.events <- contracts.CanonicalEvent{
		Kind:              contracts.CanonicalEventCompactionUpdated,
		TurnID:            "t-sub",
		CompactionID:      "cmp-1",
		CompactionStatus:  "completed",
		CompactionSummary: "Summary after compaction 1",
		ContextWindow:     &contracts.ContextWindowSnapshot{UsedTokens: 3200, MaxTokens: 200000},
	}
	uCmp := waitUsage(t)
	if !uCmp.GetContextWindow().GetCompacted() || uCmp.GetContextWindow().GetUsedTokens() != 3200 {
		t.Fatalf("CompactionUpdated(completed) must emit UsageUpdated with Compacted=true UsedTokens=3200, got %+v", uCmp.GetContextWindow())
	}
	if hSess.compactReminders.Load() != 1 {
		t.Fatalf("expected compactReminders=1 after CompactionUpdated, got %d", hSess.compactReminders.Load())
	}

	// 路 2：UsageUpdated 携带 Compacted=true。
	hSess.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventUsageUpdated,
		TurnID:        "t-sub",
		ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 2800, MaxTokens: 200000, Compacted: true},
	}
	_ = waitUsage(t)
	if hSess.compactReminders.Load() != 2 {
		t.Fatalf("expected compactReminders=2 after Compacted=true UsageUpdated, got %d", hSess.compactReminders.Load())
	}

	// 路 3：SystemNotice(pi_compaction_end)。
	hSess.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventSystemNotice,
		TurnID:        "t-sub",
		NoticeLevel:   "info",
		NoticeCode:    "pi_compaction_end",
		NoticeMessage: "Pi compaction complete",
		ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 2100, MaxTokens: 200000},
	}
	uPi := waitUsage(t)
	if !uPi.GetContextWindow().GetCompacted() || uPi.GetContextWindow().GetUsedTokens() != 2100 {
		t.Fatalf("pi_compaction_end must emit compacted UsageUpdated, got %+v", uPi.GetContextWindow())
	}
	if hSess.compactReminders.Load() != 3 {
		t.Fatalf("expected compactReminders=3 after SystemNotice, got %d", hSess.compactReminders.Load())
	}
}

func TestActorRollbackRedoContextBroadcastAndSnapshotOver200Frames(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	dbPath := filepath.Join(t.TempDir(), "state.db")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	hSess := newCompTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY, "ext-rb-1")
	var turnNum atomic.Int32
	hSess.onStartTurn = func(input contracts.TurnInput) {
		n := turnNum.Add(1)
		if n == 1 {
			hSess.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: input.TurnID, TextDelta: "reply one"}
			hSess.events <- contracts.CanonicalEvent{
				Kind:          contracts.CanonicalEventTurnSettled,
				TurnID:        input.TurnID,
				TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
				ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 12000, MaxTokens: 200000},
			}
			return
		}
		// 第 2 轮制造 >210 帧事件，验证超 200 帧快照窗口下 latest_context_window 依然准确！
		for i := 0; i < 215; i++ {
			hSess.events <- contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: input.TurnID, TextDelta: "a"}
		}
		hSess.events <- contracts.CanonicalEvent{
			Kind:          contracts.CanonicalEventTurnSettled,
			TurnID:        input.TurnID,
			TurnStatus:    corev1.TurnStatus_TURN_STATUS_COMPLETED,
			ContextWindow: &contracts.ContextWindowSnapshot{UsedTokens: 35000, MaxTokens: 200000},
		}
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:           store,
		Harnesses:       &compTestHarnessProvider{sess: hSess},
		RollbackFactory: harness.NewRollbackCoordinatorFactory(),
	})
	defer func() { _ = pool.Close(context.Background()) }()

	wsDir := t.TempDir()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 零轮次新会话快照应返回 ESTIMATED_ONLY。
	snap0, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil || snap0.GetLatestContextWindow() == nil || snap0.GetLatestContextWindow().GetComposition() == nil {
		t.Fatalf("zero-turn snapshot must return LatestContextWindow with ESTIMATED_ONLY: err=%v cw=%+v", err, snap0.GetLatestContextWindow())
	}
	if snap0.GetLatestContextWindow().GetComposition().GetMode() != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_ESTIMATED_ONLY {
		t.Fatalf("zero-turn mode = %v, want ESTIMATED_ONLY", snap0.GetLatestContextWindow().GetComposition().GetMode())
	}

	// 启动 WatchSession 捕获回退与重做广播的 UsageUpdatedEvent。
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 512)}
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid, AfterSeq: 0}, watchSrv)
	}()
	<-watchSrv.ch // WatchAttached

	submitAndWaitSettle := func(cmdID, prompt string) {
		t.Helper()
		if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sid,
			ClientCmdId: cmdID,
			Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: prompt}},
		}); err != nil {
			t.Fatalf("SubmitTurn %s: %v", cmdID, err)
		}
		deadline := time.After(5 * time.Second)
		for {
			select {
			case f := <-watchSrv.ch:
				if f.GetTurnSettled() != nil {
					return
				}
			case <-deadline:
				t.Fatalf("timeout waiting TurnSettled for %s", cmdID)
			}
		}
	}

	submitAndWaitSettle("c1", "first turn")
	submitAndWaitSettle("c2", "second turn")

	// 回退第 2 轮（>215 帧）：必须广播 UsageUpdated(12000) 且冷快照 LatestContextWindow 精准返回 12000。
	if _, err := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId: sid, Steps: 1, Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	}); err != nil {
		t.Fatalf("RollbackSession #1: %v", err)
	}
	drainUsage := func(t *testing.T, wantUsed uint64) *corev1.ContextWindowMetrics {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case f := <-watchSrv.ch:
				if uu := f.GetUsageUpdated(); uu != nil && uu.GetContextWindow() != nil && uu.GetContextWindow().GetUsedTokens() == wantUsed {
					return uu.GetContextWindow()
				}
			case <-deadline:
				t.Fatalf("timeout waiting UsageUpdated with UsedTokens=%d", wantUsed)
			}
		}
	}
	cwAfterRB1 := drainUsage(t, 12000)
	if cwAfterRB1.GetComposition() == nil {
		t.Fatal("expected Composition on post-rollback UsageUpdated")
	}

	// 模拟冷重启/休眠查库（仅带 50 帧近期窗口，远小于第 2 轮 215 帧）：LatestContextWindow 必须准确返回 12000！
	coldPool := NewDaemonCorePool(CorePoolConfig{Store: store})
	defer func() { _ = coldPool.Close(context.Background()) }()
	coldSnap, err := coldPool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid, RecentEventLimit: 50})
	if err != nil {
		t.Fatalf("cold GetSessionSnapshot: %v", err)
	}
	if coldSnap.GetLatestContextWindow().GetUsedTokens() != 12000 || coldSnap.GetLatestContextWindow().GetComposition() == nil {
		t.Fatalf("cold snapshot over 200 frames must restore 12000 + composition, got %+v", coldSnap.GetLatestContextWindow())
	}

	// 继续回退至 UndoCount==0 -> 广播 ESTIMATED_ONLY (UsedTokens == 0)。
	if _, err := pool.RollbackSession(ctx, &corev1.RollbackSessionRequest{
		SessionId: sid, Steps: 1, Mode: corev1.RollbackMode_ROLLBACK_MODE_CONVERSATION_ONLY,
	}); err != nil {
		t.Fatalf("RollbackSession #2: %v", err)
	}
	cwZero := drainUsage(t, 0)
	if cwZero.GetComposition().GetMode() != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_ESTIMATED_ONLY {
		t.Fatalf("UndoCount==0 must broadcast ESTIMATED_ONLY, got %+v", cwZero)
	}

	// 重做 2 步 -> 恢复第 2 轮权威水位 35000（绝不被旧回退补发帧遮蔽）。
	if _, err := pool.RedoSession(ctx, &corev1.RedoSessionRequest{SessionId: sid, Steps: 2}); err != nil {
		t.Fatalf("RedoSession: %v", err)
	}
	cwRedo := drainUsage(t, 35000)
	if cwRedo.GetComposition() == nil || cwRedo.GetComposition().GetAnchoredTotalTokens() != 35000 {
		t.Fatalf("Redo must restore Turn 2 watermark 35000 + composition, got %+v", cwRedo)
	}
}

func TestActorWatchDormantHydratesLatestContextWindowOutsideLoop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var hydrated atomic.Bool
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess-dormant-watch",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			LatestSeq:   10,
		},
		OnHydrateContextWindow: func(_ context.Context, sid string) *contracts.ContextWindowSnapshot {
			hydrated.Store(true)
			return &contracts.ContextWindowSnapshot{
				UsedTokens: 8800,
				MaxTokens:  200000,
				Composition: &contracts.ContextCompositionBreakdown{
					Mode:                corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_HYBRID_ANCHORED,
					AnchoredTotalTokens: 8800,
				},
			}
		},
	})
	defer func() { _ = actor.Close(context.Background()) }()

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 8)}
	go func() { _ = actor.WatchSession(0, watchSrv) }()

	select {
	case f := <-watchSrv.ch:
		wa := f.GetWatchAttached()
		if wa == nil || wa.GetLatestContextWindow() == nil || wa.GetLatestContextWindow().GetUsedTokens() != 8800 {
			t.Fatalf("WatchAttached must hydrate dormant LatestContextWindow outside loop, got %+v", wa)
		}
		if !hydrated.Load() {
			t.Fatal("expected OnHydrateContextWindow callback invoked outside loop")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting WatchAttached")
	}
}
