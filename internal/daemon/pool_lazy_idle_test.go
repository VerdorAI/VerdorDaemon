//go:build unix

package daemon

import (
	"context"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"google.golang.org/grpc/metadata"
)

// ==============================
// 私有测试夹具：支持配置注入、池元数据与挂载重建的模拟执行引擎
// ==============================

type staticSettingsConfig struct {
	contracts.ConfigManager
	mu       sync.RWMutex
	settings *contracts.SettingsConfig
}

func (c *staticSettingsConfig) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.settings == nil {
		return &contracts.SettingsConfig{}, nil
	}
	cp := *c.settings
	return &cp, nil
}

func (c *staticSettingsConfig) ResolveInstruction(_ context.Context) (*contracts.InstructionSnapshot, error) {
	return &contracts.InstructionSnapshot{Source: corev1.InstructionSource_INSTRUCTION_SOURCE_NONE}, nil
}

type lazyTestHarnessSession struct {
	kind           corev1.HarnessKind
	caps           *corev1.HarnessCapabilities
	extID          string
	events         chan contracts.CanonicalEvent
	meta           contracts.HarnessPoolMetadata
	pooledSyncable bool

	mu               sync.Mutex
	configOptions    []*corev1.SessionConfigOption
	initialPathsKey  string
	updatedPaths     []string
	closeCount       atomic.Int32
	startTurnCount   atomic.Int32
	closeDelay       time.Duration
	onClose          func()
	onStartTurn      func(ctx context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent))
	eventsMu         sync.RWMutex
	eventsClosedFlag bool
}

func newLazyTestHarnessSession(kind corev1.HarnessKind, extID string, initialPaths []string, pooled bool) *lazyTestHarnessSession {
	return &lazyTestHarnessSession{
		kind:            kind,
		caps:            &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: true, SupportsToolApproval: true},
		extID:           extID,
		events:          make(chan contracts.CanonicalEvent, 256),
		meta:            contracts.HarnessPoolMetadata{Pooled: pooled, BucketKey: "bucket-test", ExternalProc: kind != corev1.HarnessKind_HARNESS_KIND_BAMBOO},
		pooledSyncable:  pooled,
		initialPathsKey: canonicalPathsKey(initialPaths),
	}
}

func canonicalPathsKey(paths []string) string {
	clean := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		t := strings.TrimSpace(p)
		if t == "" {
			continue
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		clean = append(clean, t)
	}
	sort.Strings(clean)
	return strings.Join(clean, "|")
}

func (s *lazyTestHarnessSession) Kind() corev1.HarnessKind                  { return s.kind }
func (s *lazyTestHarnessSession) Capabilities() *corev1.HarnessCapabilities { return s.caps }
func (s *lazyTestHarnessSession) ExternalSessionID() string                 { return s.extID }
func (s *lazyTestHarnessSession) Events() <-chan contracts.CanonicalEvent   { return s.events }
func (s *lazyTestHarnessSession) PoolMetadata() contracts.HarnessPoolMetadata {
	return s.meta
}
func (s *lazyTestHarnessSession) Steer(_ context.Context, _ string) error    { return contracts.ErrUnsupported }
func (s *lazyTestHarnessSession) FollowUp(_ context.Context, _ string) error { return contracts.ErrUnsupported }
func (s *lazyTestHarnessSession) Interrupt(_ context.Context, _, _ string) error {
	return nil
}
func (s *lazyTestHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (s *lazyTestHarnessSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.mu.Lock()
	defer s.mu.Unlock()
	return contracts.CloneSessionConfigOptions(s.configOptions)
}
func (s *lazyTestHarnessSession) SetConfigOption(_ context.Context, optionID, value string, boolVal, isBool bool) ([]*corev1.SessionConfigOption, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, opt := range s.configOptions {
		if opt != nil && opt.GetId() == optionID {
			if isBool {
				opt.CurrentBool = boolVal
			} else {
				opt.CurrentValue = value
			}
		}
	}
	return contracts.CloneSessionConfigOptions(s.configOptions), nil
}
func (s *lazyTestHarnessSession) UpdateSandboxAllowedPaths(paths []string) {
	s.mu.Lock()
	s.updatedPaths = append([]string(nil), paths...)
	s.mu.Unlock()
}
func (s *lazyTestHarnessSession) NeedsWorkspaceReopen(paths []string) bool {
	if !s.pooledSyncable {
		return false
	}
	return canonicalPathsKey(paths) != s.initialPathsKey
}
func (s *lazyTestHarnessSession) emit(ev contracts.CanonicalEvent) {
	s.eventsMu.RLock()
	defer s.eventsMu.RUnlock()
	if s.eventsClosedFlag {
		return
	}
	s.events <- ev
}
func (s *lazyTestHarnessSession) closeEvents() {
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()
	if s.eventsClosedFlag {
		return
	}
	s.eventsClosedFlag = true
	close(s.events)
}
func (s *lazyTestHarnessSession) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	s.startTurnCount.Add(1)
	if s.onStartTurn != nil {
		// StartTurn 的 ctx 仅覆盖握手 RPC 阶段，异步推流协程不得绑定短命的 StartTurn RPC context。
		go s.onStartTurn(context.WithoutCancel(ctx), in, s.emit)
	}
	return contracts.TurnHandle{TurnID: in.TurnID, ExternalSessionID: s.extID}, nil
}
func (s *lazyTestHarnessSession) Close(_ context.Context) error {
	s.closeCount.Add(1)
	if s.closeDelay > 0 {
		time.Sleep(s.closeDelay)
	}
	if s.onClose != nil {
		s.onClose()
	}
	s.closeEvents()
	return nil
}

type lazyTestHarnessProvider struct {
	mu      sync.Mutex
	onOpen  func(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error)
	opens   []contracts.OpenSessionOptions
	openCnt atomic.Int32
}

func (p *lazyTestHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}
func (p *lazyTestHarnessProvider) OpenSession(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.openCnt.Add(1)
	p.mu.Lock()
	p.opens = append(p.opens, opts)
	fn := p.onOpen
	p.mu.Unlock()
	if fn != nil {
		return fn(ctx, opts)
	}
	return newLazyTestHarnessSession(opts.HarnessKind, opts.ExternalSessionID, opts.SandboxAllowedPaths, false), nil
}

type fakeWatchServer struct {
	corev1.SessionService_WatchSessionServer
	ctx    context.Context
	frames chan *corev1.SessionServerFrame
}

func newFakeWatchServer(ctx context.Context) *fakeWatchServer {
	return &fakeWatchServer{
		ctx:    ctx,
		frames: make(chan *corev1.SessionServerFrame, 128),
	}
}

func (f *fakeWatchServer) Context() context.Context { return f.ctx }
func (f *fakeWatchServer) Send(frame *corev1.SessionServerFrame) error {
	select {
	case f.frames <- frame:
		return nil
	case <-f.ctx.Done():
		return f.ctx.Err()
	}
}

type fakeStaticProjectManager struct {
	contracts.ProjectManager
	mu      sync.RWMutex
	details map[string]*contracts.ProjectDetails
}

func (m *fakeStaticProjectManager) SetActiveWriteChecker(_ contracts.ActiveWriteChecker) {}
func (m *fakeStaticProjectManager) GetProject(_ context.Context, projectID string) (*contracts.ProjectDetails, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.details[projectID]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	return d, nil
}
func (m *fakeStaticProjectManager) BuildRegisteredReposSummary(_ context.Context) (string, error) {
	return "", nil
}
func (m *fakeStaticProjectManager) ListRegisteredRepos(_ context.Context, _ string) ([]*contracts.RegisteredRepoRecord, error) {
	return nil, nil
}
func (m *fakeStaticProjectManager) TranslateRealToVirtual(_ context.Context, _, p string) (contracts.PathTranslationResult, error) {
	return contracts.PathTranslationResult{Matched: false, TranslatedPath: p}, nil
}
func (m *fakeStaticProjectManager) TranslateVirtualToReal(_ context.Context, _, p string, _ int64) (contracts.PathTranslationResult, error) {
	return contracts.PathTranslationResult{Matched: false, TranslatedPath: p}, nil
}

// ==============================
// 1. 只读历史浏览零外部进程 + 异常残留 ActiveTurnID 校准
// ==============================

func TestPoolLazyWakeupReadOnlyWatchZeroOpenSession(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()
	now := time.Now().UnixMilli()

	savedCaps := &corev1.HarnessCapabilities{
		SupportsStreaming:      true,
		SupportsSessionResume:  true,
		SupportsCheckpointUndo: true,
	}
	savedOpts := []*corev1.SessionConfigOption{
		{
			Id:           "model",
			Name:         "Model",
			Kind:         "select",
			Category:     "model",
			CurrentValue: "gemini-4-neon",
			Choices: []*corev1.SessionConfigChoice{
				{Value: "gemini-4-neon", Label: "Neon"},
				{Value: "gemini-4-carbon", Label: "Carbon"},
			},
		},
	}

	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:           "sess-lazy-hist",
		Title:               "History Chat",
		WorkspaceRoot:       wsDir,
		EffectiveCWD:        wsDir,
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		HarnessCapabilities: savedCaps,
		ConfigOptions:       savedOpts,
		ExternalSessionID:   "ext-hist-1",
		TurnStatus:          corev1.TurnStatus_TURN_STATUS_COMPLETED,
		CreatedUnixMs:       now,
		UpdatedUnixMs:       now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:           "sess-crashed-turn",
		Title:               "Crashed Mid Turn",
		WorkspaceRoot:       wsDir,
		EffectiveCWD:        wsDir,
		HarnessKind:         corev1.HarnessKind_HARNESS_KIND_ACP,
		HarnessCapabilities: savedCaps,
		ActiveTurnID:        "turn-leftover",
		TurnStatus:          corev1.TurnStatus_TURN_STATUS_RUNNING,
		CreatedUnixMs:       now,
		UpdatedUnixMs:       now,
	}); err != nil {
		t.Fatal(err)
	}

	bridgeSrv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{Router: mcpbridge.NewRouter()})
	if err != nil {
		t.Fatal(err)
	}
	if err := bridgeSrv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bridgeSrv.Close(ctx) }()

	prov := &lazyTestHarnessProvider{}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Harnesses:    prov,
		MCPBridge:    bridgeSrv,
		ReapInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	// 1. 快照、命令清单与 WatchSession 只读浏览均不得调用 OpenSession。
	snap, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: "sess-lazy-hist"})
	if err != nil || snap.GetSession().GetSessionId() != "sess-lazy-hist" {
		t.Fatalf("GetSessionSnapshot failed: %v", err)
	}
	cmds, err := pool.ListCommandsForSession(ctx, "sess-lazy-hist")
	if err != nil || len(cmds) == 0 {
		t.Fatalf("ListCommandsForSession failed: %v", err)
	}

	watchCtx, cancelWatch := context.WithCancel(metadata.NewIncomingContext(ctx, metadata.Pairs("x-verdor-client-id", "watch-ro")))
	stream := newFakeWatchServer(watchCtx)
	watchDone := make(chan error, 1)
	go func() {
		watchDone <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: "sess-lazy-hist"}, stream)
	}()

	select {
	case frame := <-stream.frames:
		attached := frame.GetWatchAttached()
		if attached == nil {
			t.Fatalf("expected WatchAttachedEvent first, got %+v", frame)
		}
		if !attached.GetHarnessCapabilities().GetSupportsSessionResume() || !attached.GetHarnessCapabilities().GetSupportsCheckpointUndo() {
			t.Fatalf("expected persisted HarnessCapabilities in dormant WatchAttached, got %+v", attached.GetHarnessCapabilities())
		}
		if len(attached.GetConfigOptions()) != 1 || attached.GetConfigOptions()[0].GetCurrentValue() != "gemini-4-neon" {
			t.Fatalf("expected persisted ConfigOptions in dormant WatchAttached, got %+v", attached.GetConfigOptions())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WatchAttachedEvent")
	}

	// 内置斜杠命令 /help 与 Interrupt 在休眠态免唤醒处理。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-lazy-hist",
		ClientCmdId: "cmd-help-1",
		Command: &corev1.SendSessionCommandRequest_SlashCommand{
			SlashCommand: &corev1.SlashCommand{Name: "/help"},
		},
	}); err != nil {
		t.Fatalf("builtin /help failed on dormant actor: %v", err)
	}
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-lazy-hist",
		ClientCmdId: "cmd-int-1",
		Command: &corev1.SendSessionCommandRequest_Interrupt{
			Interrupt: &corev1.InterruptCommand{Reason: "cancel dormant"},
		},
	}); err != nil {
		t.Fatalf("Interrupt failed on dormant actor: %v", err)
	}

	if prov.openCnt.Load() != 0 {
		t.Fatalf("expected 0 OpenSession calls for read-only watch + builtin/interrupt, got %d", prov.openCnt.Load())
	}

	cancelWatch()
	<-watchDone

	// 2. 残留 ActiveTurnID 的历史会话在 WatchSession 恢复时自动安全校准为 FAILED 且零进程启动。
	watchCtx2, cancelWatch2 := context.WithCancel(ctx)
	stream2 := newFakeWatchServer(watchCtx2)
	done2 := make(chan error, 1)
	go func() {
		done2 <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: "sess-crashed-turn"}, stream2)
	}()
	select {
	case frame := <-stream2.frames:
		attached := frame.GetWatchAttached()
		if attached == nil {
			t.Fatalf("expected WatchAttachedEvent, got %+v", frame)
		}
		if attached.GetActiveTurnId() != "" || attached.GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_FAILED {
			t.Fatalf("expected leftover turn calibrated to FAILED, got activeTurn=%q status=%v", attached.GetActiveTurnId(), attached.GetTurnStatus())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for crashed-session WatchAttachedEvent")
	}
	cancelWatch2()
	<-done2

	if prov.openCnt.Load() != 0 {
		t.Fatalf("expected still 0 OpenSession calls after crashed-turn calibration, got %d", prov.openCnt.Load())
	}
}

// ==============================
// 2. 唤醒门控单飞、不阻塞 Watch/Interrupt 与全取消防泄漏
// ==============================

func TestPoolLazyWakeupSingleflightNonBlockingAndCancelCleanup(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()
	now := time.Now().UnixMilli()

	for _, sid := range []string{"sess-wake-sf", "sess-wake-cancel"} {
		if err := store.CreateSession(ctx, &contracts.SessionRecord{
			SessionID:         sid,
			Title:             sid,
			WorkspaceRoot:     wsDir,
			EffectiveCWD:      wsDir,
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
			ExternalSessionID: "ext-" + sid,
			ConfigOptions: []*corev1.SessionConfigOption{
				{Id: "model", Kind: "select", CurrentValue: "m1", Choices: []*corev1.SessionConfigChoice{{Value: "m1"}, {Value: "m2"}}},
			},
			CreatedUnixMs: now,
			UpdatedUnixMs: now,
		}); err != nil {
			t.Fatal(err)
		}
	}

	bridgeSrv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{Router: mcpbridge.NewRouter()})
	if err != nil {
		t.Fatal(err)
	}
	if err := bridgeSrv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bridgeSrv.Close(ctx) }()

	openEntered := make(chan string, 4)
	releaseSF := make(chan struct{})
	releaseCancel := make(chan struct{})
	var canceledSess atomic.Pointer[lazyTestHarnessSession]
	var canceledTok atomic.Value

	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			openEntered <- opts.SessionID
			if opts.SessionID == "sess-wake-sf" {
				<-releaseSF
			} else {
				<-releaseCancel
			}
			sess := newLazyTestHarnessSession(opts.HarnessKind, opts.ExternalSessionID, opts.SandboxAllowedPaths, false)
			sess.configOptions = []*corev1.SessionConfigOption{
				{Id: "model", Kind: "select", CurrentValue: "m1", Choices: []*corev1.SessionConfigChoice{{Value: "m1"}, {Value: "m2"}}},
			}
			sess.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "ok"})
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED})
			}
			if opts.SessionID == "sess-wake-cancel" {
				canceledSess.Store(sess)
				if opts.MCPBridge != nil {
					canceledTok.Store(opts.MCPBridge.Token)
				}
			}
			return sess, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Harnesses:    prov,
		MCPBridge:    bridgeSrv,
		ReapInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	// A. 多个并发业务请求命中同一休眠 Actor，严格单飞唤醒 1 次（含立即落库+异步唤醒的 SubmitTurn 与同步等待唤醒的 SetConfigOption），
	// 且阻塞期不卡死 WatchSession 与 Interrupt。
	var wg sync.WaitGroup
	errs := make([]error, 3)
	wg.Add(3)
	go func() {
		defer wg.Done()
		_, errs[0] = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   "sess-wake-sf",
			ClientCmdId: "cmd-sf-opt-1",
			Command: &corev1.SendSessionCommandRequest_SetConfigOption{
				SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "model", Value: "m2"},
			},
		})
	}()
	go func() {
		defer wg.Done()
		_, errs[1] = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   "sess-wake-sf",
			ClientCmdId: "cmd-sf-opt-2",
			Command: &corev1.SendSessionCommandRequest_SetConfigOption{
				SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "model", Value: "m2"},
			},
		})
	}()
	go func() {
		defer wg.Done()
		_, errs[2] = pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   "sess-wake-sf",
			ClientCmdId: "cmd-sf-turn-1",
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{
				SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello 1"},
			},
		})
	}()

	select {
	case sid := <-openEntered:
		if sid != "sess-wake-sf" {
			t.Fatalf("unexpected open session id %q", sid)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for singleflight OpenSession")
	}

	// 唤醒耗时阻塞期间，WatchSession 与 Interrupt 必须毫秒级响应不阻塞！
	wCtx, wCancel := context.WithCancel(ctx)
	wStream := newFakeWatchServer(wCtx)
	wDone := make(chan error, 1)
	go func() {
		wDone <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: "sess-wake-sf"}, wStream)
	}()
	select {
	case f := <-wStream.frames:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached during wake, got %+v", f)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("WatchSession blocked while EnsureHarness was running")
	}
	wCancel()
	<-wDone

	intCtx, intCancel := context.WithTimeout(ctx, 1*time.Second)
	defer intCancel()
	if _, err := pool.SendSessionCommand(intCtx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-wake-sf",
		ClientCmdId: "cmd-int-during-wake",
		Command:     &corev1.SendSessionCommandRequest_Interrupt{Interrupt: &corev1.InterruptCommand{Reason: "non-blocking"}},
	}); err != nil {
		t.Fatalf("Interrupt during wake must not block or fail: %v", err)
	}

	close(releaseSF)
	wg.Wait()

	if prov.openCnt.Load() != 1 {
		t.Fatalf("expected exactly 1 singleflight OpenSession for 3 concurrent commands, got %d", prov.openCnt.Load())
	}
	for i, e := range errs {
		if e != nil {
			t.Fatalf("concurrent command %d failed: %v", i, e)
		}
	}
	prov.mu.Lock()
	if len(prov.opens) == 0 || prov.opens[0].ExternalSessionID != "ext-sess-wake-sf" {
		prov.mu.Unlock()
		t.Fatalf("expected wake to carry persisted ExternalSessionID, got %+v", prov.opens)
	}
	prov.mu.Unlock()

	// B. 全部调用方在唤醒未返回前取消 ctx，返回后的多余句柄与 MCP Token 必须自动回收清理。
	cCtx, cCancel := context.WithCancel(ctx)
	cancelErrCh := make(chan error, 1)
	go func() {
		_, err := pool.SendSessionCommand(cCtx, &corev1.SendSessionCommandRequest{
			SessionId:   "sess-wake-cancel",
			ClientCmdId: "cmd-cancel-wake",
			Command: &corev1.SendSessionCommandRequest_SetConfigOption{
				SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: "model", Value: "m2"},
			},
		})
		cancelErrCh <- err
	}()
	select {
	case <-openEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for cancel-wake OpenSession")
	}
	cCancel()
	if err := <-cancelErrCh; err == nil {
		t.Fatal("expected canceled wake command to return error")
	}
	close(releaseCancel)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cs := canceledSess.Load(); cs != nil && cs.closeCount.Load() >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cs := canceledSess.Load()
	if cs == nil || cs.closeCount.Load() == 0 {
		t.Fatalf("expected excess harness session to be closed after all waiters canceled")
	}
	if tok, _ := canceledTok.Load().(string); tok != "" {
		if _, ok := bridgeSrv.Authenticate(tok); ok {
			t.Fatalf("expected MCP token for canceled wake to be revoked")
		}
	}
}

// ==============================
// 3. 闲置休眠 4 不变式、不断流与 100 次并发休眠/唤醒 Token 竞态压测
// ==============================

func TestPoolIdleHibernateSafetyInvariantsAndTokenRaceStress(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()

	bridgeSrv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{Router: mcpbridge.NewRouter()})
	if err != nil {
		t.Fatal(err)
	}
	if err := bridgeSrv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bridgeSrv.Close(ctx) }()

	var (
		latestSess atomic.Pointer[lazyTestHarnessSession]
		latestTok  atomic.Value
		holdTurn   atomic.Pointer[chan struct{}]
	)

	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			sess := newLazyTestHarnessSession(opts.HarnessKind, "ext-idle-1", opts.SandboxAllowedPaths, false)
			sess.closeDelay = 2 * time.Millisecond
			sess.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				if gate := holdTurn.Load(); gate != nil {
					<-*gate
				}
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "hi"})
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED})
			}
			latestSess.Store(sess)
			if opts.MCPBridge != nil {
				latestTok.Store(opts.MCPBridge.Token)
			}
			return sess, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Harnesses:    prov,
		MCPBridge:    bridgeSrv,
		ReapInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	firstSess := latestSess.Load()
	firstTok, _ := latestTok.Load().(string)

	// 保持 WatchSession 活流贯穿休眠与再唤醒。
	wCtx, wCancel := context.WithCancel(ctx)
	wStream := newFakeWatchServer(wCtx)
	wDone := make(chan error, 1)
	go func() {
		wDone <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, wStream)
	}()
	select {
	case <-wStream.frames:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WatchAttached")
	}

	actor, err := pool.getOrRestoreActorWithMode(ctx, sid, restoreDormant)
	if err != nil {
		t.Fatal(err)
	}

	// 不变式 1：在途 Turn 期间绝不休眠。
	gate := make(chan struct{})
	holdTurn.Store(&gate)
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "turn-block-1",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "running"}},
	}); err != nil {
		t.Fatal(err)
	}
	if actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("invariant violated: hibernated while turn was active")
	}
	holdTurn.Store(nil)
	close(gate)

	// 等待 Turn 结算。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && actor.ActiveTurnID() != "" {
		time.Sleep(10 * time.Millisecond)
	}
	if actor.ActiveTurnID() != "" {
		t.Fatal("turn did not settle in time")
	}

	// 不变式 2：有挂起审批时绝不休眠。
	if err := actor.RegisterExternalApproval(ctx, &contracts.ApprovalRecord{
		ApprovalID: "apr-guard-1",
		SessionID:  sid,
		ToolName:   "request_project_mount",
		Status:     "pending",
	}); err != nil {
		t.Fatal(err)
	}
	if actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("invariant violated: hibernated while approval was pending")
	}
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "resolve-guard-1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: "apr-guard-1",
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 满足全部 4 不变式后休眠成功：旧句柄 Close、旧 Token 精准吊销、Watch 流不断流！
	if !actor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("expected idle actor to hibernate")
	}
	if actor.HasLiveHarness() {
		t.Fatal("expected actor harness nil after hibernate")
	}
	if done := actor.currentHibernateDone(); done != nil {
		<-done
	}
	if firstSess.closeCount.Load() == 0 {
		t.Fatal("expected old harness closed by hibernate")
	}
	if _, ok := bridgeSrv.Authenticate(firstTok); ok {
		t.Fatal("expected old MCP token revoked after hibernate")
	}
	select {
	case err := <-wDone:
		t.Fatalf("WatchSession stream must stay alive across hibernate, exited with: %v", err)
	default:
	}

	// 休眠后再次发送 Turn，自动唤醒并通过同一活 WatchSession 流推送事件。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "turn-after-hibernate",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "wake up"}},
	}); err != nil {
		t.Fatalf("SubmitTurn after hibernate failed: %v", err)
	}
	gotNewFrame := false
	frameDeadline := time.After(3 * time.Second)
	for !gotNewFrame {
		select {
		case f := <-wStream.frames:
			if f.GetTextDelta() != nil && f.GetTextDelta().GetDelta() == "hi" {
				gotNewFrame = true
			}
		case <-frameDeadline:
			t.Fatal("did not receive live TextDelta on existing WatchSession stream after wake")
		}
	}
	wCancel()
	<-wDone

	// 100 次高速并发「休眠异步收尾 vs 并发唤醒」压测，断言胜出新 Token 绝不被旧收尾误吊销。
	for i := 0; i < 100; i++ {
		if actor.ActiveTurnID() != "" {
			for actor.ActiveTurnID() != "" {
				time.Sleep(time.Millisecond)
			}
		}
		_ = actor.HibernateIfIdle(ctx, 0, true)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = actor.EnsureHarness(ctx)
		}()
		go func() {
			defer wg.Done()
			_ = actor.EnsureHarness(ctx)
		}()
		wg.Wait()

		if done := actor.currentHibernateDone(); done != nil {
			<-done
		}
		if !actor.HasLiveHarness() {
			t.Fatalf("iteration %d: expected live harness after EnsureHarness", i)
		}
		tok, _ := latestTok.Load().(string)
		if tok == "" {
			t.Fatalf("iteration %d: empty latest token", i)
		}
		if gotSID, ok := bridgeSrv.Authenticate(tok); !ok || gotSID != sid {
			t.Fatalf("iteration %d: winner MCP token was erroneously revoked! ok=%v sid=%q", i, ok, gotSID)
		}
	}
}

// ==============================
// 4. 进程软上限安全 LRU 淘汰与冷 Actor 卸载
// ==============================

func TestPoolLRUProcessSoftLimitAndColdActorEviction(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()

	maxProcs := 2
	idleActorSec := 1
	idleHarnessSec := 0
	cfgMgr := &staticSettingsConfig{
		settings: &contracts.SettingsConfig{
			HarnessPool: &contracts.HarnessPoolConfig{
				MaxLiveHarnessProcesses: &maxProcs,
				IdleActorTTLSeconds:     &idleActorSec,
				IdleHarnessTTLSeconds:   &idleHarnessSec,
			},
		},
	}

	prov := &lazyTestHarnessProvider{}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Config:       cfgMgr,
		Harnesses:    prov,
		ReapInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	c1, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP})
	if err != nil {
		t.Fatal(err)
	}
	a1, _ := pool.getOrRestoreActorWithMode(ctx, c1.GetSession().GetSessionId(), restoreDormant)
	a2, _ := pool.getOrRestoreActorWithMode(ctx, c2.GetSession().GetSessionId(), restoreDormant)
	// 让 a1 成为最久未活跃会话。
	a1.lastActivityUnixMs.Store(time.Now().Add(-5 * time.Minute).UnixMilli())
	a2.lastActivityUnixMs.Store(time.Now().UnixMilli())

	// 创建第 3 个外部进程会话，应按 LRU 安全休眠最久未活跃的 a1，保留较新的 a2。
	c3, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP})
	if err != nil {
		t.Fatal(err)
	}
	a3, _ := pool.getOrRestoreActorWithMode(ctx, c3.GetSession().GetSessionId(), restoreDormant)
	if a1.HasLiveHarness() {
		t.Fatal("expected oldest idle actor a1 to be hibernated by LRU soft limit")
	}
	if !a2.HasLiveHarness() || !a3.HasLiveHarness() {
		t.Fatalf("expected newer actors a2 and a3 to remain live (a2=%v a3=%v)", a2.HasLiveHarness(), a3.HasLiveHarness())
	}

	// 等待后台休眠收尾收敛后再触发冷 Actor 卸载（避免并发收尾屏障故意暂缓淘汰导致低速 CI 抖动）。
	if hDone := a1.currentHibernateDone(); hDone != nil {
		select {
		case <-hDone:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for a1 background hibernate completion")
		}
	}
	a1.lastActivityUnixMs.Store(time.Now().Add(-5 * time.Minute).UnixMilli())

	// 冷 Actor 卸载：a1 已休眠、无订阅者且空闲超过 idle_actor_ttl，reapIdleOnce 应将其从 p.actors 卸载。
	pool.reapIdleOnce(ctx)
	pool.mu.RLock()
	_, stillInPool := pool.actors[c1.GetSession().GetSessionId()]
	pool.mu.RUnlock()
	if stillInPool {
		t.Fatal("expected cold dormant actor a1 with no subscribers to be evicted from pool.actors")
	}

	// 卸载后再次 WatchSession 仍能无缝重建恢复。
	wCtx, wCancel := context.WithCancel(ctx)
	wStream := newFakeWatchServer(wCtx)
	wDone := make(chan error, 1)
	go func() {
		wDone <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: c1.GetSession().GetSessionId()}, wStream)
	}()
	select {
	case f := <-wStream.frames:
		if f.GetWatchAttached() == nil {
			t.Fatalf("expected WatchAttached after cold actor reload, got %+v", f)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out reloading evicted cold actor")
	}
	wCancel()
	<-wDone
}

// ==============================
// 5. 共享连接崩溃空闲静默休眠与动态挂载安全边界重建
// ==============================

func TestPoolSharedSessionDetachedAndWorkspaceSyncReopen(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	projDir := t.TempDir()
	repoA := t.TempDir()
	repoB := t.TempDir()

	pm := &fakeStaticProjectManager{
		details: map[string]*contracts.ProjectDetails{
			"proj-sync-1": {
				Project: &contracts.ProjectRecord{ProjectID: "proj-sync-1", ProjectionDir: projDir, DisplayName: "SyncProj"},
				Mounts: []*contracts.ProjectMountRecord{
					{MountID: "m1", RepoID: "r1", MountAlias: "repoA", OriginRootPath: repoA, ActiveTargetPath: repoA, Status: contracts.MountStatusActive},
				},
			},
		},
	}

	var (
		mu          sync.Mutex
		sessions    []*lazyTestHarnessSession
		releaseTool = make(chan struct{})
		toolStarted = make(chan struct{}, 1)
		resumeSeen  = make(chan string, 2)
	)

	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			s := newLazyTestHarnessSession(opts.HarnessKind, "ext-pooled-1", opts.SandboxAllowedPaths, true)
			mu.Lock()
			idx := len(sessions)
			sessions = append(sessions, s)
			mu.Unlock()

			s.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				if idx == 1 {
					// 第 2 代会话（空闲挂载重建后的会话）：模拟工具执行中途遭遇二次挂载变更。
					emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallStarted, TurnID: in.TurnID, ToolCallID: "tc-mount-1", ToolName: "request_project_mount"})
					select {
					case toolStarted <- struct{}{}:
					default:
					}
					<-releaseTool
					emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventToolCallCompleted, TurnID: in.TurnID, ToolCallID: "tc-mount-1", ToolName: "request_project_mount", Output: "mounted"})
					return
				}
				if idx >= 2 {
					select {
					case resumeSeen <- in.Prompt:
					default:
					}
				}
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "done"})
				emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED})
			}
			return s, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Projects:     pm,
		Harnesses:    prov,
		ReapInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId:   "proj-sync-1",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.GetSession().GetSessionId()
	actor, err := pool.getOrRestoreActorWithMode(ctx, sid, restoreDormant)
	if err != nil {
		t.Fatal(err)
	}

	// 场景 A：空闲期动态新增 repoB 挂载，触发共享池会话无感重建（携带最新 SandboxAllowedPaths）。
	pm.mu.Lock()
	pm.details["proj-sync-1"] = &contracts.ProjectDetails{
		Project: &contracts.ProjectRecord{ProjectID: "proj-sync-1", ProjectionDir: projDir, DisplayName: "SyncProj"},
		Mounts: []*contracts.ProjectMountRecord{
			{MountID: "m1", RepoID: "r1", MountAlias: "repoA", OriginRootPath: repoA, ActiveTargetPath: repoA, Status: contracts.MountStatusActive},
			{MountID: "m2", RepoID: "r2", MountAlias: "repoB", OriginRootPath: repoB, ActiveTargetPath: repoB, Status: contracts.MountStatusActive},
		},
	}
	pm.mu.Unlock()

	pool.NotifyProjectTopologyChanged("proj-sync-1", "mounted repoB")

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && prov.openCnt.Load() < 2 {
		time.Sleep(15 * time.Millisecond)
	}
	if prov.openCnt.Load() != 2 {
		t.Fatalf("expected idle workspace sync to reopen pooled session once (total opens=2), got %d", prov.openCnt.Load())
	}

	// 场景 B：在途 Turn 工具执行期间撤销 repoB，应立即热刷客户端白名单并在工具落盘完成后自动重建并续跑！
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "turn-mid-mount",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "mount and continue"}},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-toolStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for tool call start")
	}
	// 等待 Actor 主循环真正消费并落盘 ToolCallStarted（写入 activeToolCalls）后再发挂载变更，避免测试与事件泵竞态。
	toolProcessed := false
	toolDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(toolDeadline) {
		evs, _ := store.ListEventsAfter(ctx, sid, 0, 50)
		for _, ev := range evs {
			if ev != nil && ev.EventType == "tool_call_started" {
				toolProcessed = true
				break
			}
		}
		if toolProcessed {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !toolProcessed {
		t.Fatal("timed out waiting for actor loop to process tool_call_started")
	}

	pm.mu.Lock()
	pm.details["proj-sync-1"] = &contracts.ProjectDetails{
		Project: &contracts.ProjectRecord{ProjectID: "proj-sync-1", ProjectionDir: projDir, DisplayName: "SyncProj"},
		Mounts: []*contracts.ProjectMountRecord{
			{MountID: "m1", RepoID: "r1", MountAlias: "repoA", OriginRootPath: repoA, ActiveTargetPath: repoA, Status: contracts.MountStatusActive},
		},
	}
	pm.mu.Unlock()
	actor.SyncProjectState("proj-sync-1", pm.details["proj-sync-1"])

	// 工具未完成前绝不提前重建！
	time.Sleep(40 * time.Millisecond)
	if prov.openCnt.Load() != 2 {
		t.Fatalf("expected no reopen while tool call is still active, got opens=%d", prov.openCnt.Load())
	}

	// 放行工具完成 -> 触发安全边界重建并自动发送续跑指令！
	close(releaseTool)
	select {
	case resumePrompt := <-resumeSeen:
		if resumePrompt == "" {
			t.Fatal("expected non-empty resume prompt after mid-turn workspace sync cutover")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for mid-turn workspace sync cutover and resume turn")
	}
	if prov.openCnt.Load() != 3 {
		t.Fatalf("expected 3rd OpenSession after mid-turn workspace sync cutover, got %d", prov.openCnt.Load())
	}

	// 等待续跑回合结算。
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && actor.ActiveTurnID() != "" {
		time.Sleep(10 * time.Millisecond)
	}

	// 场景 C：共享连接崩溃时，空闲会话收到 CanonicalEventSessionDetached 应静默回退休眠态，不向 WatchSession 刷错屏。
	wCtx, wCancel := context.WithCancel(ctx)
	wStream := newFakeWatchServer(wCtx)
	wDone := make(chan error, 1)
	go func() {
		wDone <- pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, wStream)
	}()
	select {
	case <-wStream.frames:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WatchAttached before detach")
	}

	mu.Lock()
	curSess := sessions[len(sessions)-1]
	mu.Unlock()
	curSess.emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventSessionDetached})
	curSess.closeEvents()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && actor.HasLiveHarness() {
		time.Sleep(10 * time.Millisecond)
	}
	if actor.HasLiveHarness() {
		t.Fatal("expected idle actor to fall back to dormant state after CanonicalEventSessionDetached")
	}
	// 确认 WatchSession 未收到报错系统通知。
	select {
	case f := <-wStream.frames:
		if sn := f.GetSystemNotice(); sn != nil && sn.GetLevel() == "error" {
			t.Fatalf("unexpected error system notice on idle detach: %+v", sn)
		}
	case <-time.After(80 * time.Millisecond):
	}
	wCancel()
	<-wDone

	// 再次发言立即落库受理并在后台自动无缝唤醒。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "turn-after-detach",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "recover"}},
	}); err != nil {
		t.Fatalf("SubmitTurn after silent detach failed: %v", err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && prov.openCnt.Load() < 4 {
		time.Sleep(15 * time.Millisecond)
	}
	if prov.openCnt.Load() != 4 {
		t.Fatalf("expected 4th OpenSession on wake after silent detach, got %d", prov.openCnt.Load())
	}
}

// ==============================
// 6. Wave 3.3 终检并发与安全回归：唤醒途中撤权、选项保活、项目重绑、EOF 严格排序与不可恢复会话免自动休眠
// ==============================

func TestAuditRegressionsWakeTopoStaleOptionsEOFAndNonResumable(t *testing.T) {
	ctx := context.Background()

	// 6.1 P0-2 & P1-3：休眠 Actor 更新项目绑定后以新项目唤醒；若唤醒途中发生挂载撤权，自动丢弃旧权限句柄并按新挂载重试。
	t.Run("wake_applies_rebound_project_and_retries_on_mid_wake_revocation", func(t *testing.T) {
		store := newMemStore()
		projOldDir := t.TempDir()
		projNewDir := t.TempDir()
		repoA := t.TempDir()
		repoB := t.TempDir()

		pm := &fakeStaticProjectManager{
			details: map[string]*contracts.ProjectDetails{
				"proj-old": {
					Project: &contracts.ProjectRecord{ProjectID: "proj-old", ProjectionDir: projOldDir},
					Mounts:  []*contracts.ProjectMountRecord{{MountID: "m-old", OriginRootPath: repoA, ActiveTargetPath: repoA, Status: contracts.MountStatusActive}},
				},
				"proj-new": {
					Project: &contracts.ProjectRecord{ProjectID: "proj-new", ProjectionDir: projNewDir},
					Mounts: []*contracts.ProjectMountRecord{
						{MountID: "m-a", OriginRootPath: repoA, ActiveTargetPath: repoA, Status: contracts.MountStatusActive},
						{MountID: "m-b", OriginRootPath: repoB, ActiveTargetPath: repoB, Status: contracts.MountStatusActive},
					},
				},
			},
		}

		var (
			mu          sync.Mutex
			openRecords []contracts.OpenSessionOptions
			actorRef    *SessionActor
		)
		prov := &lazyTestHarnessProvider{
			onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
				mu.Lock()
				openIdx := len(openRecords)
				openRecords = append(openRecords, opts)
				a := actorRef
				mu.Unlock()

				// 第 2 次 Open（即休眠后首次唤醒）途中模拟撤掉 repoB 挂载！
				if openIdx == 1 && a != nil {
					pm.mu.Lock()
					reduced := &contracts.ProjectDetails{
						Project: &contracts.ProjectRecord{ProjectID: "proj-new", ProjectionDir: projNewDir},
						Mounts: []*contracts.ProjectMountRecord{
							{MountID: "m-a", OriginRootPath: repoA, ActiveTargetPath: repoA, Status: contracts.MountStatusActive},
						},
					}
					pm.details["proj-new"] = reduced
					pm.mu.Unlock()
					a.SyncProjectState("proj-new", reduced)
				}
				return newLazyTestHarnessSession(opts.HarnessKind, "ext-topo", opts.SandboxAllowedPaths, true), nil
			},
		}

		pool := NewDaemonCorePool(CorePoolConfig{
			Store:        store,
			Harnesses:    prov,
			Projects:     pm,
			ReapInterval: time.Hour,
		})
		defer func() { _ = pool.Close(ctx) }()

		created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
			ProjectId:   "proj-old",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
		})
		if err != nil {
			t.Fatal(err)
		}
		sid := created.GetSession().GetSessionId()
		actor, _ := pool.getOrRestoreActorWithMode(ctx, sid, restoreDormant)
		mu.Lock()
		actorRef = actor
		mu.Unlock()

		// 休眠后，在休眠态更新项目绑定到 proj-new（含 repoA + repoB）。
		if !actor.HibernateIfIdle(ctx, 0, true) {
			t.Fatal("expected hibernate to succeed")
		}
		pm.mu.RLock()
		newProj := pm.details["proj-new"]
		pm.mu.RUnlock()
		actor.SyncProjectState("proj-new", newProj)

		// 唤醒：第 2 次 Open 必须使用 proj-new（P1-3），且因途中撤权 repoB 触发第 3 次重试 Open（P0-2）仅含 repoA！
		if err := actor.EnsureHarness(ctx); err != nil {
			t.Fatalf("EnsureHarness failed: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(openRecords) != 3 {
			t.Fatalf("expected 3 opens (create + stale wake + retried wake), got %d", len(openRecords))
		}
		if openRecords[1].ProjectID != "proj-new" || openRecords[1].EffectiveCWD != projNewDir {
			t.Fatalf("regression (P1-3): dormant wake used stale project binding: %+v", openRecords[1])
		}
		if len(openRecords[2].SandboxAllowedPaths) != 1 || openRecords[2].SandboxAllowedPaths[0] != repoA {
			t.Fatalf("regression (P0-2): retried wake did not pick up revoked mount set: %v", openRecords[2].SandboxAllowedPaths)
		}
	})

	// 6.2 P1-2 & P1-5 & P1-6：保留会话级隔离选项；EOF 在 TurnSettled 后有序卸载死句柄；不可恢复会话免疫自动休眠。
	t.Run("preserve_harness_options_ordered_eof_and_skip_non_resumable_hibernate", func(t *testing.T) {
		store := newMemStore()
		wsDir := t.TempDir()
		maxProcs := 1
		idleHarnessSec := 1
		cfgMgr := &staticSettingsConfig{
			settings: &contracts.SettingsConfig{
				HarnessPool: &contracts.HarnessPoolConfig{
					MaxLiveHarnessProcesses: &maxProcs,
					IdleHarnessTTLSeconds:   &idleHarnessSec,
				},
			},
		}

		var (
			mu       sync.Mutex
			seenOpts []map[string]string
			sessions []*lazyTestHarnessSession
		)
		prov := &lazyTestHarnessProvider{
			onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
				cloned := make(map[string]string, len(opts.HarnessOptions))
				for k, v := range opts.HarnessOptions {
					cloned[k] = v
				}
				s := newLazyTestHarnessSession(opts.HarnessKind, "ext-opts", opts.SandboxAllowedPaths, false)
				if opts.HarnessOptions["non_resumable"] == "true" {
					s.caps = &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsSessionResume: false}
				}
				s.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
					// 模拟共享/独占进程崩溃瞬间：先发 TurnSettled(FAILED)，紧接着立刻关闭 events 通道。
					emit(contracts.CanonicalEvent{
						Kind:         contracts.CanonicalEventTurnSettled,
						TurnID:       in.TurnID,
						TurnStatus:   corev1.TurnStatus_TURN_STATUS_FAILED,
						ErrorMessage: "crashed",
					})
					s.closeEvents()
				}
				mu.Lock()
				seenOpts = append(seenOpts, cloned)
				sessions = append(sessions, s)
				mu.Unlock()
				return s, nil
			},
		}

		pool := NewDaemonCorePool(CorePoolConfig{
			Store:        store,
			Config:       cfgMgr,
			Harnesses:    prov,
			ReapInterval: time.Hour,
		})
		defer func() { _ = pool.Close(ctx) }()

		// 创建不可恢复会话（SupportsSessionResume == false）并标老为 10 分钟前空闲，验证自动 TTL 巡检绝不休眠它（P1-6）。
		nrResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot: wsDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			HarnessOptions: map[string]string{
				"non_resumable": "true",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		nrActor, _ := pool.getOrRestoreActorWithMode(ctx, nrResp.GetSession().GetSessionId(), restoreDormant)
		nrActor.lastActivityUnixMs.Store(time.Now().Add(-10 * time.Minute).UnixMilli())
		pool.reapIdleOnce(ctx)
		if !nrActor.HasLiveHarness() {
			t.Fatal("regression (P1-6): non-resumable session was auto-hibernated by TTL/LRU")
		}

		// 创建带会话级隔离选项的常规可恢复会话，验证休眠唤醒后保留 force_dedicated_process 与 agent（P1-2）。
		isoResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot: wsDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			HarnessOptions: map[string]string{
				"force_dedicated_process": "true",
				"agent":                   "custom-isolated",
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		isoSID := isoResp.GetSession().GetSessionId()
		isoActor, _ := pool.getOrRestoreActorWithMode(ctx, isoSID, restoreDormant)
		if !isoActor.HibernateIfIdle(ctx, 0, true) {
			t.Fatal("expected resumable session to hibernate")
		}
		if err := isoActor.EnsureHarness(ctx); err != nil {
			t.Fatalf("wake iso session: %v", err)
		}
		mu.Lock()
		wakeOpts := seenOpts[len(seenOpts)-1]
		mu.Unlock()
		if wakeOpts["force_dedicated_process"] != "true" || wakeOpts["agent"] != "custom-isolated" {
			t.Fatalf("regression (P1-2): session-level HarnessOptions lost across hibernate/wake: %+v", wakeOpts)
		}

		// P1-5：在运行 Turn 时紧跟 TurnSettled(FAILED) 关闭 events 通道，Actor 必须先结算 Turn 再有序卸载死句柄。
		if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   isoSID,
			ClientCmdId: "turn-crash-eof",
			Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "boom"}},
		}); err != nil {
			t.Fatalf("SubmitTurn boom: %v", err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) && (isoActor.ActiveTurnID() != "" || isoActor.HasLiveHarness()) {
			time.Sleep(10 * time.Millisecond)
		}
		if isoActor.ActiveTurnID() != "" || isoActor.HasLiveHarness() {
			t.Fatalf("regression (P1-5): dead harness left attached after TurnSettled+EOF (activeTurn=%q hasHarness=%v)",
				isoActor.ActiveTurnID(), isoActor.HasLiveHarness())
		}
	})
}

type fdGovernedTestProvider struct {
	*lazyTestHarnessProvider
	mu            sync.Mutex
	pooledStatus  map[string]contracts.PooledProcessFDStatus
	pidFDs        map[int]int
	softLimit     uint64
	forceClosed   map[string]int
	onForceClose  func(processKey string)
	inspectCalled atomic.Int32
}

func (f *fdGovernedTestProvider) InspectAndReclaimPooledFDs(_ context.Context, softMaxFDs int) []contracts.PooledProcessFDStatus {
	f.inspectCalled.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]contracts.PooledProcessFDStatus, 0, len(f.pooledStatus))
	for k, st := range f.pooledStatus {
		if softMaxFDs > 0 && st.FDCount >= softMaxFDs {
			st.Drained = true
			if st.Evicted {
				delete(f.pooledStatus, k)
			} else {
				f.pooledStatus[k] = st
			}
		}
		out = append(out, st)
	}
	return out
}

func (f *fdGovernedTestProvider) ForceClosePooledProcess(_ context.Context, processKey string) bool {
	f.mu.Lock()
	f.forceClosed[processKey]++
	delete(f.pooledStatus, processKey)
	cb := f.onForceClose
	f.mu.Unlock()
	if cb != nil {
		cb(processKey)
	}
	return true
}

func (f *fdGovernedTestProvider) InspectProcessFDCount(pid int) (int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.pidFDs[pid]
	return v, ok
}

func (f *fdGovernedTestProvider) ProcessOpenFileSoftLimit() (uint64, bool) {
	return f.softLimit, f.softLimit > 0
}

func TestPoolFDWatchdogSoftHighAndEmergencyRecycle(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()

	zero := 0
	cfgMgr := &staticSettingsConfig{
		settings: &contracts.SettingsConfig{
			HarnessPool: &contracts.HarnessPoolConfig{
				// 禁用 TTL 回收，单独验证 FD 看门狗的三级水位行为。
				IdleHarnessTTLSeconds:   &zero,
				IdleBucketTTLSeconds:    &zero,
				IdleActorTTLSeconds:     &zero,
				MaxLiveHarnessProcesses: &zero,
			},
		},
	}

	turnHold := make(chan struct{})
	defer close(turnHold)

	var mu sync.Mutex
	sessions := make(map[string]*lazyTestHarnessSession)
	baseProv := &lazyTestHarnessProvider{}
	govProv := &fdGovernedTestProvider{
		lazyTestHarnessProvider: baseProv,
		pooledStatus:            make(map[string]contracts.PooledProcessFDStatus),
		pidFDs:                  make(map[int]int),
		softLimit:               92160,
		forceClosed:             make(map[string]int),
	}
	baseProv.onOpen = func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
		pooled := opts.HarnessOptions["pooled"] == "true"
		s := newLazyTestHarnessSession(opts.HarnessKind, "ext-"+opts.SessionID, nil, pooled)
		stopCh := make(chan struct{})
		turnDone := make(chan struct{})
		isBusy := opts.HarnessOptions["busy"] == "true"
		if !isBusy {
			close(turnDone)
		}
		var stopOnce sync.Once
		stopAndWaitTurn := func() {
			stopOnce.Do(func() { close(stopCh) })
			<-turnDone
		}
		if pooled {
			procKey := opts.HarnessOptions["proc_key"]
			s.meta.ProcessKey = procKey
			s.meta.OSPID = 8001
			if isBusy {
				s.meta.OSPID = 8002
			}
			s.onClose = func() {
				stopAndWaitTurn()
				govProv.mu.Lock()
				if st, ok := govProv.pooledStatus[procKey]; ok {
					st.Evicted = true
					govProv.pooledStatus[procKey] = st
				}
				govProv.mu.Unlock()
			}
		} else {
			pid := 9001
			if isBusy {
				pid = 9002
			}
			s.meta.OSPID = pid
			s.meta.ProcessKey = ""
			s.onClose = stopAndWaitTurn
		}
		if isBusy {
			s.onStartTurn = func(tctx context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				defer close(turnDone)
				select {
				case <-turnHold:
				case <-stopCh:
				case <-tctx.Done():
				}
				emit(contracts.CanonicalEvent{
					Kind:         contracts.CanonicalEventTurnSettled,
					TurnID:       in.TurnID,
					TurnStatus:   corev1.TurnStatus_TURN_STATUS_FAILED,
					ErrorMessage: "recycled",
				})
			}
		}
		mu.Lock()
		sessions[opts.SessionID] = s
		mu.Unlock()
		return s, nil
	}
	govProv.onForceClose = func(processKey string) {
		mu.Lock()
		var targets []*lazyTestHarnessSession
		for _, s := range sessions {
			if s.meta.Pooled && s.meta.ProcessKey == processKey {
				targets = append(targets, s)
			}
		}
		mu.Unlock()
		for _, s := range targets {
			_ = s.Close(context.Background())
		}
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Config:       cfgMgr,
		Harnesses:    govProv,
		ReapInterval: time.Hour,
	})
	pool.fdSoftMaxOverride = 100
	pool.fdHighMaxOverride = 200
	pool.fdEmergencyMaxOverride = 500
	defer func() { _ = pool.Close(ctx) }()

	createSess := func(opts map[string]string) (string, *SessionActor) {
		resp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
			WorkspaceRoot:  wsDir,
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ACP,
			HarnessOptions: opts,
		})
		if err != nil {
			t.Fatalf("CreateSession: %v", err)
		}
		sid := resp.GetSession().GetSessionId()
		actor, _ := pool.getOrRestoreActorWithMode(ctx, sid, restoreDormant)
		return sid, actor
	}

	// 1. 高水位场景：空闲可恢复的共享与独占会话应温和休眠，且不触发强杀。
	_, idlePooledActor := createSess(map[string]string{"pooled": "true", "proc_key": "pid:8001"})
	_, idleDedActor := createSess(map[string]string{"pooled": "false"})
	govProv.mu.Lock()
	govProv.pooledStatus["pid:8001"] = contracts.PooledProcessFDStatus{ProcessKey: "pid:8001", PID: 8001, FDCount: 250}
	govProv.pidFDs[9001] = 260
	govProv.mu.Unlock()

	// 2. 紧急熔断场景：忙碌中且 FD 超 500 的共享与独占进程，应投递用户提示后强关。
	busyPooledSID, busyPooledActor := createSess(map[string]string{"pooled": "true", "proc_key": "pid:8002", "busy": "true"})
	busyDedSID, busyDedActor := createSess(map[string]string{"pooled": "false", "busy": "true"})
	govProv.mu.Lock()
	govProv.pooledStatus["pid:8002"] = contracts.PooledProcessFDStatus{ProcessKey: "pid:8002", PID: 8002, FDCount: 600}
	govProv.pidFDs[9002] = 650
	govProv.mu.Unlock()

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	pooledWatcher := newFakeWatchServer(watchCtx)
	dedWatcher := newFakeWatchServer(watchCtx)
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: busyPooledSID}, pooledWatcher)
	}()
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: busyDedSID}, dedWatcher)
	}()

	for _, sid := range []string{busyPooledSID, busyDedSID} {
		if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   sid,
			ClientCmdId: "turn-" + sid,
			Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hold"}},
		}); err != nil {
			t.Fatalf("SubmitTurn(%s): %v", sid, err)
		}
	}

	pool.reapIdleOnce(ctx)

	// 验证高水位空闲会话已温和休眠，且未触发 pid:8001 强制关闭。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (idlePooledActor.HasLiveHarness() || idleDedActor.HasLiveHarness() || busyPooledActor.HasLiveHarness() || busyDedActor.HasLiveHarness()) {
		time.Sleep(10 * time.Millisecond)
	}
	if idlePooledActor.HasLiveHarness() || idleDedActor.HasLiveHarness() {
		t.Fatal("expected high-watermark idle sessions to be hibernated")
	}
	govProv.mu.Lock()
	fc8001 := govProv.forceClosed["pid:8001"]
	fc8002 := govProv.forceClosed["pid:8002"]
	_, remain8001 := govProv.pooledStatus["pid:8001"]
	govProv.mu.Unlock()
	if fc8001 != 0 || remain8001 {
		t.Fatalf("expected pid:8001 reclaimed gracefully without force-close (fc=%d remain=%v)", fc8001, remain8001)
	}
	if fc8002 != 1 {
		t.Fatalf("expected emergency pooled process pid:8002 force-closed once, got %d", fc8002)
	}

	mu.Lock()
	dedCloseCnt := sessions[busyDedSID].closeCount.Load()
	mu.Unlock()
	if dedCloseCnt == 0 {
		t.Fatal("expected emergency dedicated process PID=9002 to be force-closed")
	}
	if busyPooledActor.HasLiveHarness() || busyDedActor.HasLiveHarness() {
		t.Fatal("expected emergency recycled harnesses to be detached from actors")
	}

	assertNotice := func(name string, ch <-chan *corev1.SessionServerFrame) {
		t.Helper()
		timeout := time.After(2 * time.Second)
		for {
			select {
			case frame := <-ch:
				if sn := frame.GetSystemNotice(); sn != nil && sn.GetCode() == "harness_resource_recycled" {
					if sn.GetMessage() != harnessResourceRecycledNotice {
						t.Fatalf("%s unexpected notice text: %q", name, sn.GetMessage())
					}
					return
				}
			case <-timeout:
				t.Fatalf("%s timed out waiting for harness_resource_recycled SystemNotice", name)
			}
		}
	}
	assertNotice("busyPooledWatcher", pooledWatcher.frames)
	assertNotice("busyDedWatcher", dedWatcher.frames)
}

func TestWorkspaceSyncDebouncesRapidMultiMountBurst(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	repoA := t.TempDir()
	repoB := t.TempDir()
	repoC := t.TempDir()
	repoD := t.TempDir()
	projDir := t.TempDir()

	pm := &fakeStaticProjectManager{
		details: map[string]*contracts.ProjectDetails{
			"proj-debounce": {
				Project: &contracts.ProjectRecord{ProjectID: "proj-debounce", ProjectionDir: projDir, DisplayName: "DebounceProj"},
				Mounts: []*contracts.ProjectMountRecord{
					{MountID: "m1", RepoID: "r1", MountAlias: "repoA", OriginRootPath: repoA, ActiveTargetPath: repoA, Status: contracts.MountStatusActive},
				},
			},
		},
	}

	var mu sync.Mutex
	var resumePrompts []string
	turnStarted := make(chan struct{}, 1)
	prov := &lazyTestHarnessProvider{
		onOpen: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			s := newLazyTestHarnessSession(opts.HarnessKind, "ext-debounce-1", opts.SandboxAllowedPaths, true)
			s.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
				if strings.Contains(in.Prompt, defaultWorkspaceSyncResumePrompt) {
					mu.Lock()
					resumePrompts = append(resumePrompts, in.Prompt)
					mu.Unlock()
					emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTextDelta, TurnID: in.TurnID, TextDelta: "ok"})
					emit(contracts.CanonicalEvent{Kind: contracts.CanonicalEventTurnSettled, TurnID: in.TurnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED})
					return
				}
				// 首轮保持运行态等待防抖窗口合并多次连续挂载。
				select {
				case turnStarted <- struct{}{}:
				default:
				}
			}
			return s, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:        store,
		Projects:     pm,
		Harnesses:    prov,
		ReapInterval: time.Hour,
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId:   "proj-debounce",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := created.GetSession().GetSessionId()

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "turn-initial-burst",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "initial"}},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-turnStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial turn start")
	}

	// 连续快速添加 3 个临时挂载项目（间隔 120ms < 800ms 防抖窗口）。
	burstMounts := []struct {
		id, repo, alias, dir string
	}{
		{"m2", "r2", "repoB", repoB},
		{"m3", "r3", "repoC", repoC},
		{"m4", "r4", "repoD", repoD},
	}
	for _, m := range burstMounts {
		pm.mu.Lock()
		prev := pm.details["proj-debounce"]
		nextMounts := append([]*contracts.ProjectMountRecord(nil), prev.Mounts...)
		nextMounts = append(nextMounts, &contracts.ProjectMountRecord{
			MountID:          m.id,
			RepoID:           m.repo,
			MountAlias:       m.alias,
			OriginRootPath:   m.dir,
			ActiveTargetPath: m.dir,
			Status:           contracts.MountStatusActive,
		})
		pm.details["proj-debounce"] = &contracts.ProjectDetails{
			Project: prev.Project,
			Mounts:  nextMounts,
		}
		pm.mu.Unlock()
		pool.NotifyProjectTopologyChanged("proj-debounce", "mount "+m.alias+" attached")
		time.Sleep(120 * time.Millisecond)
	}

	// 等待防抖收敛后完成单次重建与单条合并续跑消息。
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(resumePrompts)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	// 再观察 300ms 确认没有多余重复续跑消息。
	time.Sleep(300 * time.Millisecond)

	mu.Lock()
	gotPrompts := append([]string(nil), resumePrompts...)
	mu.Unlock()
	if len(gotPrompts) != 1 {
		t.Fatalf("expected rapid 3-mount burst to coalesce into 1 resume message, got %d: %#v", len(gotPrompts), gotPrompts)
	}
	if prov.openCnt.Load() != 2 {
		t.Fatalf("expected exactly 1 reopen (total opens=2), got %d", prov.openCnt.Load())
	}
	for _, want := range []string{"repoB", "repoC", "repoD"} {
		if !strings.Contains(gotPrompts[0], want) {
			t.Fatalf("expected coalesced topology update to include %q, got %q", want, gotPrompts[0])
		}
	}
}
