package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/metadata"
)

type yoloRecordingOpenCall struct {
	SessionID      string
	HarnessKind    corev1.HarnessKind
	ProviderID     string
	HarnessOptions map[string]string
}

type yoloRecordingHarnessProvider struct {
	mu       sync.Mutex
	opens    []yoloRecordingOpenCall
	sessions map[string]*yoloRecordingHarnessSession
}

func newYOLORecordingHarnessProvider() *yoloRecordingHarnessProvider {
	return &yoloRecordingHarnessProvider{
		sessions: make(map[string]*yoloRecordingHarnessSession),
	}
}

func (p *yoloRecordingHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}

func (p *yoloRecordingHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	mode := contracts.DefaultPermissionModeDefaultValue
	if parsed, ok := contracts.ExtractPermissionModeFromHarnessOptions(opts.HarnessOptions); ok {
		mode = parsed
	}
	sess := &yoloRecordingHarnessSession{
		sessionID: opts.SessionID,
		kind:      opts.HarnessKind,
		events:    make(chan contracts.CanonicalEvent, 32),
		mode:      mode,
	}
	p.mu.Lock()
	p.opens = append(p.opens, yoloRecordingOpenCall{
		SessionID:      opts.SessionID,
		HarnessKind:    opts.HarnessKind,
		ProviderID:     opts.ProviderID,
		HarnessOptions: maps.Clone(opts.HarnessOptions),
	})
	p.sessions[opts.SessionID] = sess
	p.mu.Unlock()
	return sess, nil
}

func (p *yoloRecordingHarnessProvider) OpensFor(sessionID string) []yoloRecordingOpenCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []yoloRecordingOpenCall
	for _, item := range p.opens {
		if item.SessionID == sessionID {
			out = append(out, yoloRecordingOpenCall{
				SessionID:      item.SessionID,
				HarnessKind:    item.HarnessKind,
				ProviderID:     item.ProviderID,
				HarnessOptions: maps.Clone(item.HarnessOptions),
			})
		}
	}
	return out
}

type yoloRecordingHarnessSession struct {
	sessionID string
	kind      corev1.HarnessKind
	events    chan contracts.CanonicalEvent

	mu     sync.Mutex
	mode   string
	closed bool
}

func (s *yoloRecordingHarnessSession) Kind() corev1.HarnessKind { return s.kind }
func (s *yoloRecordingHarnessSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{
		SupportsStreaming:     true,
		SupportsSessionResume: true,
		SupportsToolApproval:  true,
	}
}
func (s *yoloRecordingHarnessSession) ExternalSessionID() string               { return "ext_" + s.sessionID }
func (s *yoloRecordingHarnessSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *yoloRecordingHarnessSession) Steer(_ context.Context, _ string) error { return nil }
func (s *yoloRecordingHarnessSession) FollowUp(_ context.Context, _ string) error {
	return nil
}
func (s *yoloRecordingHarnessSession) Interrupt(_ context.Context, _, _ string) error { return nil }
func (s *yoloRecordingHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}

func (s *yoloRecordingHarnessSession) ConfigOptions() []*corev1.SessionConfigOption {
	s.mu.Lock()
	mode := s.mode
	s.mu.Unlock()
	return contracts.EnsureYOLOPermissionModeOption(nil, mode)
}

func (s *yoloRecordingHarnessSession) SetConfigOption(_ context.Context, optionID, value string, _ bool, _ bool) ([]*corev1.SessionConfigOption, error) {
	if contracts.IsPermissionModeOption(nil, optionID) {
		s.mu.Lock()
		s.mode = strings.TrimSpace(value)
		s.mu.Unlock()
	}
	return s.ConfigOptions(), nil
}

func (s *yoloRecordingHarnessSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if !closed {
		s.events <- contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnID:     input.TurnID,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		}
	}
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: "ext_" + s.sessionID}, nil
}

func (s *yoloRecordingHarnessSession) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.events)
	}
	return nil
}

type yoloCaptureCreateStream struct {
	ctx    context.Context
	frames []*corev1.CreateSessionStreamFrame
}

func (s *yoloCaptureCreateStream) Send(f *corev1.CreateSessionStreamFrame) error {
	s.frames = append(s.frames, f)
	return nil
}
func (s *yoloCaptureCreateStream) SetHeader(metadata.MD) error  { return nil }
func (s *yoloCaptureCreateStream) SendHeader(metadata.MD) error { return nil }
func (s *yoloCaptureCreateStream) SetTrailer(metadata.MD)       {}
func (s *yoloCaptureCreateStream) Context() context.Context     { return s.ctx }
func (s *yoloCaptureCreateStream) SendMsg(any) error            { return nil }
func (s *yoloCaptureCreateStream) RecvMsg(any) error            { return nil }

func assertYOLOInheritedInOpenAndSnapshot(t *testing.T, pool *DaemonCorePool, harnesses *yoloRecordingHarnessProvider, subID string) {
	t.Helper()
	opens := harnesses.OpensFor(subID)
	if len(opens) == 0 {
		t.Fatalf("expected OpenSession calls for %s", subID)
	}
	first := opens[0]
	if first.HarnessOptions["mode"] != "yolo" ||
		first.HarnessOptions["permission_mode"] != "yolo" ||
		first.HarnessOptions["dangerously_skip_permissions"] != "true" {
		t.Fatalf("subsession %s OpenSession did not inherit YOLO options: %+v", subID, first.HarnessOptions)
	}
	snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: subID})
	if err != nil {
		t.Fatalf("GetSessionSnapshot(%s): %v", subID, err)
	}
	if mode := contracts.ExtractPermissionModeFromConfigOptions(snap.GetSession().GetConfigOptions()); !contracts.IsYOLOPermissionMode(mode) {
		t.Fatalf("subsession %s ConfigOptions mode = %q, want YOLO", subID, mode)
	}
}

func TestSubSessionYOLOInheritance_SpawnAndCreateAndHibernateWake(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	store, err := storage.Open(filepath.Join(tmpDir, "daemon", "db.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	pm := newMockProjectManager(filepath.Join(tmpDir, ".verdor", "daemon", "p"))
	arbiter := newFakeScopeArbiter(pm)
	harnesses := newYOLORecordingHarnessProvider()
	noticeBus := NewNoticeBus("epoch_yolo_sub_test", 10*time.Second)

	repoADir := filepath.Join(tmpDir, "repos", "repo-a")
	repoBDir := filepath.Join(tmpDir, "repos", "repo-b")
	for _, d := range []string{repoADir, repoBDir} {
		if mkErr := os.MkdirAll(d, 0o755); mkErr != nil {
			t.Fatalf("mkdir %s: %v", d, mkErr)
		}
	}
	repoA, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoADir, DisplayName: "RepoA"})
	if err != nil {
		t.Fatalf("RegisterRepo A: %v", err)
	}
	repoB, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoBDir, DisplayName: "RepoB"})
	if err != nil {
		t.Fatalf("RegisterRepo B: %v", err)
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Harnesses:   harnesses,
		NoticeBus:   noticeBus,
		DaemonEpoch: "epoch_yolo_sub_test",
	}, WithProjectManager(pm), WithScopeArbiter(arbiter))
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	// 1. 创建顶层父会话（挂载 RepoA），初始默认审批模式，然后运行期切换至 YOLO。
	parentResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:       "ParentSession",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		RepoIds:     []string{repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "cmd-parent-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "yolo",
			},
		},
	}); err != nil {
		t.Fatalf("switch parent to yolo failed: %v", err)
	}

	// 2. 路径一：spawn_subsession 免审批快速路径（0 挂载 / 父范围挂载）。
	spawnArgs, _ := json.Marshal(map[string]any{
		"title":   "FastSub",
		"prompt":  "inspect repoA",
		"repo_id": nil,
		"repo_ids": []string{
			repoA.RepoID,
		},
	})
	fastOut, err := pool.ExecuteSpawnSubSessionTool(ctx, parentID, string(spawnArgs))
	if err != nil {
		t.Fatalf("ExecuteSpawnSubSessionTool fast path failed: %v", err)
	}
	var fastRes struct {
		SubSessionID string `json:"subsession_id"`
	}
	if uErr := json.Unmarshal([]byte(fastOut), &fastRes); uErr != nil || fastRes.SubSessionID == "" {
		t.Fatalf("unexpected fast spawn output %q: %v", fastOut, uErr)
	}
	assertYOLOInheritedInOpenAndSnapshot(t, pool, harnesses, fastRes.SubSessionID)

	// 3. 路径二：spawn_subsession 越界挂载审批路径（挂载 RepoB），批准后同步扩权并建会。
	expandArgs, _ := json.Marshal(map[string]any{
		"title":    "ExpandSub",
		"prompt":   "inspect repoB",
		"repo_ids": []string{repoB.RepoID},
	})
	type spawnCallResult struct {
		out string
		err error
	}
	expandDone := make(chan spawnCallResult, 1)
	go func() {
		out, sErr := pool.ExecuteSpawnSubSessionTool(ctx, parentID, string(expandArgs))
		expandDone <- spawnCallResult{out: out, err: sErr}
	}()

	var approvalID string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		snap, lErr := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: parentID})
		if lErr == nil {
			for _, pRec := range snap.GetPendingApprovals() {
				if pRec.GetExpandsParentScope() {
					approvalID = pRec.GetApprovalId()
					break
				}
			}
			if approvalID != "" {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if approvalID == "" {
		t.Fatal("timed out waiting for expands_parent_scope approval")
	}
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "cmd-approve-expand",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("approve out-of-scope spawn failed: %v", err)
	}
	expOutcome := <-expandDone
	if expOutcome.err != nil {
		t.Fatalf("out-of-scope spawn failed after approval: %v", expOutcome.err)
	}
	var expandRes struct {
		SubSessionID string `json:"subsession_id"`
	}
	if uErr := json.Unmarshal([]byte(expOutcome.out), &expandRes); uErr != nil || expandRes.SubSessionID == "" {
		t.Fatalf("unexpected expand spawn output %q: %v", expOutcome.out, uErr)
	}
	assertYOLOInheritedInOpenAndSnapshot(t, pool, harnesses, expandRes.SubSessionID)

	// 4. 路径三：直接 CreateSession(ParentSessionId=parentID) 且未传 HarnessOptions。
	directSubResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:           "DirectSub",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ParentSessionId: parentID,
	})
	if err != nil {
		t.Fatalf("CreateSession direct sub failed: %v", err)
	}
	directSubID := directSubResp.GetSession().GetSessionId()
	assertYOLOInheritedInOpenAndSnapshot(t, pool, harnesses, directSubID)

	// 5. 路径四：CreateSessionStream(ParentSessionId=parentID) 且未传 HarnessOptions。
	stream := &yoloCaptureCreateStream{ctx: ctx}
	if err := pool.CreateSessionStream(&corev1.CreateSessionRequest{
		Title:           "StreamSub",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ParentSessionId: parentID,
	}, stream); err != nil {
		t.Fatalf("CreateSessionStream sub failed: %v", err)
	}
	var streamSubID string
	for _, f := range stream.frames {
		if ready := f.GetReady(); ready != nil && ready.GetSession() != nil {
			streamSubID = ready.GetSession().GetSessionId()
		}
	}
	if streamSubID == "" {
		t.Fatal("CreateSessionStream did not emit ready session")
	}
	assertYOLOInheritedInOpenAndSnapshot(t, pool, harnesses, streamSubID)

	// 6. 休眠后懒唤醒：等待 fastRes.SubSessionID 空闲并强制休眠，再发一条 Prompt 唤醒，验证重建仍带 YOLO。
	pool.mu.RLock()
	fastActor := pool.actors[fastRes.SubSessionID]
	pool.mu.RUnlock()
	if fastActor == nil {
		t.Fatalf("missing actor for %s", fastRes.SubSessionID)
	}
	// 等待首轮 StartTurn 产生的 TurnSettled 事件被 Actor 消费并置 IDLE。
	waitDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitDeadline) {
		snap, sErr := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: fastRes.SubSessionID})
		if sErr == nil && snap.GetSession().GetTurnStatus() != corev1.TurnStatus_TURN_STATUS_RUNNING {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if !fastActor.HibernateIfIdle(ctx, 0, true) {
		t.Fatal("expected subsession hibernate to succeed")
	}

	if _, err := pool.ExecuteMessageSubSessionTool(ctx, parentID, fmt.Sprintf(`{"subsession_id":%q,"message":"wake up and run"}`, fastRes.SubSessionID)); err != nil {
		t.Fatalf("wake subsession failed: %v", err)
	}
	wakeDeadline := time.Now().Add(3 * time.Second)
	opensAfterWake := harnesses.OpensFor(fastRes.SubSessionID)
	for time.Now().Before(wakeDeadline) && len(opensAfterWake) < 2 {
		time.Sleep(15 * time.Millisecond)
		opensAfterWake = harnesses.OpensFor(fastRes.SubSessionID)
	}
	if len(opensAfterWake) < 2 {
		t.Fatalf("expected second OpenSession on wake, got %d opens", len(opensAfterWake))
	}
	woke := opensAfterWake[len(opensAfterWake)-1]
	if woke.HarnessOptions["mode"] != "yolo" || woke.HarnessOptions["dangerously_skip_permissions"] != "true" {
		t.Fatalf("woken subsession lost YOLO options: %+v", woke.HarnessOptions)
	}
}

func TestSubSessionYOLOInheritance_CrossProviderExplicitOverrideSwitchBackAndMemoryFallback(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()

	// Part A: 带 SQLite store 验证跨 Provider 继承、显式覆写、父会话切回 default 与非 YOLO 跨引擎隔离。
	store, err := storage.Open(filepath.Join(tmpDir, "daemon", "db.sqlite3"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	harnesses := newYOLORecordingHarnessProvider()
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Harnesses:   harnesses,
		DaemonEpoch: "epoch_yolo_cross_test",
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	// 1. 创建 Bamboo 父会话并以 HarnessOptions 显式指定 YOLO。
	parentResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:          "BambooParent",
		HarnessKind:    corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		HarnessOptions: map[string]string{"mode": "yolo"},
	})
	if err != nil {
		t.Fatalf("CreateSession BambooParent: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	// 2. 跨 Provider 派生 Codex 与 ACP 子会话（不传 HarnessOptions）：均应继承标准 "yolo"。
	for _, tc := range []struct {
		name string
		kind corev1.HarnessKind
	}{
		{name: "codex", kind: corev1.HarnessKind_HARNESS_KIND_CODEX},
		{name: "acp", kind: corev1.HarnessKind_HARNESS_KIND_ACP},
	} {
		argsJSON, _ := json.Marshal(map[string]any{
			"title":        "Cross-" + tc.name,
			"prompt":       "work autonomously",
			"harness_kind": tc.name,
		})
		out, sErr := pool.ExecuteSpawnSubSessionTool(ctx, parentID, string(argsJSON))
		if sErr != nil {
			t.Fatalf("spawn cross-provider %s failed: %v", tc.name, sErr)
		}
		var parsed struct {
			SubSessionID string `json:"subsession_id"`
		}
		if uErr := json.Unmarshal([]byte(out), &parsed); uErr != nil || parsed.SubSessionID == "" {
			t.Fatalf("unexpected output for %s: %q (%v)", tc.name, out, uErr)
		}
		assertYOLOInheritedInOpenAndSnapshot(t, pool, harnesses, parsed.SubSessionID)
	}

	// 3. 显式覆写测试：父会话处于 YOLO 时，调用方明确要求 mode=default，必须尊重调用方覆写。
	overrideResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:           "ExplicitDefaultSub",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CODEX,
		ParentSessionId: parentID,
		HarnessOptions:  map[string]string{"mode": "default"},
	})
	if err != nil {
		t.Fatalf("CreateSession explicit override failed: %v", err)
	}
	overrideID := overrideResp.GetSession().GetSessionId()
	overrideOpens := harnesses.OpensFor(overrideID)
	if len(overrideOpens) == 0 || overrideOpens[0].HarnessOptions["mode"] != "default" {
		t.Fatalf("expected explicit default override preserved, got %+v", overrideOpens)
	}
	if contracts.IsYOLOPermissionMode(contracts.ExtractPermissionModeFromConfigOptions(overrideResp.GetSession().GetConfigOptions())) {
		t.Fatalf("explicit default subsession should NOT have YOLO in ConfigOptions")
	}

	// 4. 父会话切回 accept-edits 后：同引擎子会话应继承 accept-edits（非 YOLO），异构 ACP 不应误注 accept-edits。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "cmd-parent-accept-edits",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "accept-edits",
			},
		},
	}); err != nil {
		t.Fatalf("switch parent back to accept-edits failed: %v", err)
	}

	sameEngineSub, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:           "SameEngineAfterSwitchBack",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ParentSessionId: parentID,
	})
	if err != nil {
		t.Fatalf("CreateSession sameEngineSub failed: %v", err)
	}
	sameOpens := harnesses.OpensFor(sameEngineSub.GetSession().GetSessionId())
	if len(sameOpens) == 0 || sameOpens[0].HarnessOptions["mode"] != "accept-edits" || sameOpens[0].HarnessOptions["dangerously_skip_permissions"] != "false" {
		t.Fatalf("expected same-engine subsession after switch-back to inherit accept-edits, got %+v", sameOpens)
	}

	crossACPSub, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:           "CrossACPAfterSwitchBack",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
		ParentSessionId: parentID,
	})
	if err != nil {
		t.Fatalf("CreateSession crossACPSub failed: %v", err)
	}
	crossACPOpens := harnesses.OpensFor(crossACPSub.GetSession().GetSessionId())
	if len(crossACPOpens) == 0 {
		t.Fatal("missing OpenSession for crossACPSub")
	}
	if _, hasMode := crossACPOpens[0].HarnessOptions["mode"]; hasMode {
		t.Fatalf("did not expect Bamboo non-YOLO dialect injected into cross-engine ACP subsession: %+v", crossACPOpens[0].HarnessOptions)
	}

	// Part B: 无持久化 store（Store == nil）纯内存模式下，spawn_subsession 仍能读取内存 Actor 最新 YOLO ConfigOptions 并继承。
	memHarnesses := newYOLORecordingHarnessProvider()
	memPool := NewDaemonCorePool(CorePoolConfig{
		Store:       nil,
		Harnesses:   memHarnesses,
		DaemonEpoch: "epoch_yolo_mem_test",
	})
	t.Cleanup(func() { _ = memPool.Close(context.Background()) })

	memParentResp, err := memPool.CreateSession(ctx, &corev1.CreateSessionRequest{
		Title:       "MemParent",
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
	})
	if err != nil {
		t.Fatalf("memPool CreateSession parent: %v", err)
	}
	memParentID := memParentResp.GetSession().GetSessionId()
	if _, err := memPool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   memParentID,
		ClientCmdId: "cmd-mem-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: "mode",
				Value:    "yolo",
			},
		},
	}); err != nil {
		t.Fatalf("memPool switch parent to yolo: %v", err)
	}

	memSpawnArgs, _ := json.Marshal(map[string]any{
		"title":        "MemSub",
		"prompt":       "run in memory mode",
		"harness_kind": "codex",
	})
	memOut, err := memPool.ExecuteSpawnSubSessionTool(ctx, memParentID, string(memSpawnArgs))
	if err != nil {
		t.Fatalf("memPool ExecuteSpawnSubSessionTool failed: %v", err)
	}
	var memParsed struct {
		SubSessionID string `json:"subsession_id"`
	}
	if uErr := json.Unmarshal([]byte(memOut), &memParsed); uErr != nil || memParsed.SubSessionID == "" {
		t.Fatalf("unexpected memPool spawn output %q: %v", memOut, uErr)
	}
	memOpens := memHarnesses.OpensFor(memParsed.SubSessionID)
	if len(memOpens) == 0 ||
		memOpens[0].HarnessOptions["mode"] != "yolo" ||
		memOpens[0].HarnessOptions["permission_mode"] != "yolo" ||
		memOpens[0].HarnessOptions["dangerously_skip_permissions"] != "true" {
		t.Fatalf("memPool subsession OpenSession did not inherit YOLO options: %+v", memOpens)
	}
	memSubRec, gErr := memPool.getSessionRecord(ctx, memParsed.SubSessionID)
	if gErr != nil {
		t.Fatalf("memPool.getSessionRecord(%s): %v", memParsed.SubSessionID, gErr)
	}
	if mode := contracts.ExtractPermissionModeFromConfigOptions(memSubRec.ConfigOptions); !contracts.IsYOLOPermissionMode(mode) {
		t.Fatalf("memPool subsession ConfigOptions mode = %q, want YOLO", mode)
	}

	// 验证子会话列表确实包含已派生的 SubSession。
	listResp, err := pool.ListSessions(ctx, &corev1.ListSessionsRequest{
		ParentSessionId: parentID,
	})
	if err != nil || len(listResp.GetSessions()) != 5 {
		t.Fatalf("expected 5 subsessions under BambooParent, got %d (err=%v)", len(listResp.GetSessions()), err)
	}
	_ = fmt.Sprintf("verified %d subsessions", len(listResp.GetSessions()))
}
