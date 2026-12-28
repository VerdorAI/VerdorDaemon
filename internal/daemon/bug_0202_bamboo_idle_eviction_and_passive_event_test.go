package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBug0202LazyIdempotencyFrameRingResetAndPassiveEvents(t *testing.T) {
	// 1. idempotencyTable 构造时懒分配，避免只读休眠恢复历史会话预分配 1024 槽。
	tbl := newIdempotencyTable(IdempotencyTableCapacity)
	if tbl.items != nil || tbl.order != nil {
		t.Fatal("expected lazy idempotencyTable allocation before first Put")
	}
	if _, ok := tbl.Get("cmd-1"); ok {
		t.Fatal("expected miss on empty lazy table")
	}
	tbl.Put("cmd-1", cmdAckRecord{seq: 7})
	if rec, ok := tbl.Get("cmd-1"); !ok || rec.seq != 7 {
		t.Fatalf("expected hit seq=7 after Put, got ok=%v seq=%d", ok, rec.seq)
	}

	// 2. frameRing.Reset 清空全部历史帧指针便于 GC 回收。
	ring := newFrameRing(8)
	ring.Push(&corev1.SessionServerFrame{Seq: 1})
	ring.Push(&corev1.SessionServerFrame{Seq: 2})
	if ring.LatestSeq() != 2 {
		t.Fatalf("expected LatestSeq=2, got %d", ring.LatestSeq())
	}
	ring.Reset()
	if ring.count != 0 || ring.LatestSeq() != 0 {
		t.Fatalf("expected empty ring after Reset, count=%d latest=%d", ring.count, ring.LatestSeq())
	}
	for i, f := range ring.buf {
		if f != nil {
			t.Fatalf("expected nil pointer at slot %d after Reset", i)
		}
	}

	// 3. 被动元数据事件分类准确（含主干新增 PromptSuggestionUpdated；子代理与真实流事件保持续期）。
	for _, passive := range []contracts.CanonicalEventKind{
		contracts.CanonicalEventUsageUpdated,
		contracts.CanonicalEventAvailableCommandsUpdated,
		contracts.CanonicalEventConfigOptionsUpdated,
		contracts.CanonicalEventSessionInfoUpdated,
		contracts.CanonicalEventPromptSuggestionUpdated,
	} {
		if !isPassiveMetadataEvent(passive) {
			t.Fatalf("expected %q to be classified as passive metadata event", passive)
		}
	}
	for _, active := range []contracts.CanonicalEventKind{
		contracts.CanonicalEventTextDelta,
		contracts.CanonicalEventToolCallStarted,
		contracts.CanonicalEventTurnSettled,
		contracts.CanonicalEventApprovalRequested,
		contracts.CanonicalEventSubagentUpdated,
		contracts.CanonicalEventSubagentMessage,
	} {
		if isPassiveMetadataEvent(active) {
			t.Fatalf("expected %q NOT to be classified as passive metadata event", active)
		}
	}

	// 4. 内生 Bamboo 引擎纳入 TTL 自动休眠候选，但不计入外部 OS 进程数。
	bambooFake := &bug0202StubHarness{
		kind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		caps: &corev1.HarnessCapabilities{SupportsSessionResume: true},
		meta: contracts.HarnessPoolMetadata{ExternalProc: false},
	}
	if isExternalProcessHarness(bambooFake) {
		t.Fatal("expected Bamboo not to be counted as external OS process")
	}
	if isAutoHibernatableHarness(bambooFake) {
		t.Fatal("expected Bamboo not to be treated as external-process LRU candidate")
	}
	if !isTTLAutoHibernatableHarness(bambooFake) {
		t.Fatal("expected Bamboo with SupportsSessionResume=true to be eligible for TTL hibernation")
	}
}

func TestBug0202ActorPassiveEventNoRenewAndBambooTTLGuards(t *testing.T) {
	ctx := context.Background()
	staleTs := time.Now().Add(-15 * time.Minute).UnixMilli()
	wsDir := t.TempDir()

	// 1. 构造真实运行的 Bamboo 会话与 DaemonCorePool，通过正常事件通道与 reapIdleOnce 无竞态验证全链路。
	store := newMemStore()
	idleHarnessSec := 60
	cfgMgr := &staticSettingsConfig{
		settings: &contracts.SettingsConfig{
			HarnessPool: &contracts.HarnessPoolConfig{
				IdleHarnessTTLSeconds: &idleHarnessSec,
			},
		},
	}
	var bambooSess *lazyTestHarnessSession
	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			bambooSess = newLazyTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-bamboo-ttl", opts.SandboxAllowedPaths, false)
			bambooSess.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				emit(contracts.CanonicalEvent{
					Kind:       contracts.CanonicalEventTurnSettled,
					TurnID:     in.TurnID,
					TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
				})
			}
			return bambooSess, nil
		},
	}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Config:       cfgMgr,
		Harnesses:    prov,
		ReapInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	actor, err := pool.getOrRestoreActorWithMode(ctx, sid, restoreDormant)
	if err != nil {
		t.Fatalf("getOrRestoreActorWithMode: %v", err)
	}

	// 完成第 1 轮，建立 lastCompletedTurnID 并向 frameRing 写入真实帧。
	ack, err := pool.SendSessionCommand(withClient(ctx, "desktop", "cli-1"), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-b161-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello"},
		},
	})
	if err != nil || ack.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("SubmitTurn: ack=%+v err=%v", ack, err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		st := actor.SnapshotRuntimeState()
		return st.GetActiveTurnId() == "" && st.GetTurnStatus() == corev1.TurnStatus_TURN_STATUS_COMPLETED
	})
	actor.lastActivityUnixMs.Store(staleTs)

	// 空闲态 PromptSuggestionUpdated 应生效但不刷新 lastActivityUnixMs。
	bambooSess.events <- contracts.CanonicalEvent{
		Kind:             contracts.CanonicalEventPromptSuggestionUpdated,
		PromptSuggestion: "next step?",
	}
	waitUntil(t, 2*time.Second, func() bool {
		return actor.SnapshotRuntimeState().GetPromptSuggestion() == "next step?"
	})
	if got := actor.lastActivityUnixMs.Load(); got != staleTs {
		t.Fatalf("expected idle PromptSuggestionUpdated NOT to refresh activity: got %d want %d", got, staleTs)
	}

	// BUG 0195 子代理事件在空闲态应正常续期 lastActivityUnixMs。
	bambooSess.events <- contracts.CanonicalEvent{
		Kind:          contracts.CanonicalEventSubagentUpdated,
		SubagentID:    "sub-alive",
		SubagentState: "idle",
	}
	waitUntil(t, 2*time.Second, func() bool {
		return actor.lastActivityUnixMs.Load() > staleTs
	})

	// 回拨活跃时间并运行 reapIdleOnce：内生 Bamboo（有 store）应被 TTL 自动休眠且清空 frameRing。
	actor.lastActivityUnixMs.Store(staleTs)
	pool.reapIdleOnce(ctx)
	if actor.HasLiveHarness() {
		t.Fatal("expected Bamboo session with store to auto-hibernate under IdleHarnessTTL")
	}

	// 2. 使用未启动后台循环的轻量 Actor 实例直接同步验证陈旧回合防续期、reopeningHarness 守卫与无 store Bamboo 保护。
	syncActor := &SessionActor{
		sessionID: "sess-sync-guard",
		session: contracts.SessionRecord{
			SessionID:    "sess-sync-guard",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_BAMBOO,
			ActiveTurnID: "turn-new",
		},
		harness:             newLazyTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-sync", nil, false),
		ring:                newFrameRing(8),
		activeToolCalls:     make(map[string]struct{}),
		harnessApprovalIDs:  make(map[string]struct{}),
		subs:                make(map[uint64]*sessionSubscriber),
		externalSubagents:   make(map[string]*corev1.ExternalSubagentSnapshot),
		stopCh:              make(chan struct{}),
		doneCh:              make(chan struct{}),
	}
	syncActor.ring.Push(&corev1.SessionServerFrame{SessionId: "sess-sync-guard", Seq: 1})
	syncActor.lastActivityUnixMs.Store(staleTs)

	// 陈旧回合事件提前返回不得刷新活跃时间。
	syncActor.handleHarnessEvent(contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		TurnID:    "turn-old",
		TextDelta: "stale",
	})
	if got := syncActor.lastActivityUnixMs.Load(); got != staleTs {
		t.Fatalf("expected stale-turn event NOT to refresh activity: got %d want %d", got, staleTs)
	}
	syncActor.session.ActiveTurnID = ""

	// 无 store 的纯内存 Bamboo 会话拒绝非强制 TTL 休眠，防止 MemoryStore 失忆。
	if syncActor.handleHibernateIfIdle(hibernateReq{idleTTL: time.Minute, forceLRU: false}) {
		t.Fatal("expected Bamboo with store==nil to reject non-forced TTL hibernation")
	}

	// reopeningHarness=true 期间拒绝休眠与冷淘汰。
	syncActor.store = store
	syncActor.reopeningHarness = true
	if syncActor.handleHibernateIfIdle(hibernateReq{idleTTL: time.Minute, forceLRU: false}) {
		t.Fatal("expected handleHibernateIfIdle=false while reopeningHarness=true")
	}
	syncActor.reopeningHarness = false
	if !syncActor.handleHibernateIfIdle(hibernateReq{idleTTL: time.Minute, forceLRU: false}) {
		t.Fatal("expected Bamboo with store to hibernate once reopeningHarness=false")
	}
	if syncActor.ring.count != 0 {
		t.Fatalf("expected frameRing cleared on hibernation when store != nil, got count=%d", syncActor.ring.count)
	}

	syncActor.reopeningHarness = true
	if syncActor.handleTryMarkEvicting(evictActorReq{idleActorTTL: time.Millisecond}) {
		t.Fatal("expected handleTryMarkEvicting=false while reopeningHarness=true")
	}
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}

type bug0202StubHarness struct {
	contracts.HarnessSession
	kind corev1.HarnessKind
	caps *corev1.HarnessCapabilities
	meta contracts.HarnessPoolMetadata
}

func (s *bug0202StubHarness) Kind() corev1.HarnessKind                  { return s.kind }
func (s *bug0202StubHarness) Capabilities() *corev1.HarnessCapabilities { return s.caps }
func (s *bug0202StubHarness) PoolMetadata() contracts.HarnessPoolMetadata {
	return s.meta
}
