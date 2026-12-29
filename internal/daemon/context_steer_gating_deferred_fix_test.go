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
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type noSkillToolsBambooStub struct {
	*compTestHarnessSession
	exposesMCP   bool
	exposesSkill bool
	channelA     bool
}

func (s *noSkillToolsBambooStub) ExposesMCPTools() bool    { return s.exposesMCP }
func (s *noSkillToolsBambooStub) ExposesSkillTools() bool  { return s.exposesSkill }
func (s *noSkillToolsBambooStub) UsesChannelASkills() bool { return s.channelA }

type countingDiscoverSkillRegistry struct {
	*skills.Registry
	discoverCalls atomic.Int32
}

func (r *countingDiscoverSkillRegistry) Discover(ctx context.Context, ws, proj string) ([]contracts.SkillRecord, error) {
	r.discoverCalls.Add(1)
	return r.Registry.Discover(ctx, ws, proj)
}
func (r *countingDiscoverSkillRegistry) ResolveSessionSkills(ctx context.Context, sid, proj, ws string) ([]contracts.SkillRecord, error) {
	r.discoverCalls.Add(1)
	return r.Registry.ResolveSessionSkills(ctx, sid, proj, ws)
}
func (r *countingDiscoverSkillRegistry) BuildSessionSkillsSummary(ctx context.Context, sid, proj, ws string) (*contracts.SkillsSummaryBuildResult, error) {
	r.discoverCalls.Add(1)
	return r.Registry.BuildSessionSkillsSummary(ctx, sid, proj, ws)
}

func TestSteerAndMidTurnCutoverAccountCommittedLedger(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. 验证 persistAndFanoutSteerCommitted 同时记账先序助手消息（含技能/工具）与插队用户消息（含附件）。
	actor := &SessionActor{
		sessionID: "sess-steer-ledger",
		session: contracts.SessionRecord{
			SessionID:    "sess-steer-ledger",
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			ActiveTurnID: "t1",
			LatestSeq:    1,
		},
		ring: newFrameRing(64),
		subs: make(map[uint64]*sessionSubscriber),
	}
	actor.acc.reset("t1")
	actor.acc.blocks = []*corev1.ContentBlock{
		{
			Block: &corev1.ContentBlock_ToolUse{
				ToolUse: &corev1.ToolUseContentBlock{
					ToolCallId: "tc-read-1",
					ToolName:   "mcp__verdor-core__verdor_read_skill",
					InputJson:  `{"name":"go-doc"}`,
				},
			},
		},
		{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: "tc-read-1",
					ToolName:   "mcp__verdor-core__verdor_read_skill",
					ToolMeta: &corev1.ToolInvocationMeta{
						CanonicalName: "verdor_read_skill",
						Detail: &corev1.ToolInvocationMeta_Skill{
							Skill: &corev1.SkillToolDetail{SkillName: "go-doc", ContentBytes: 6000},
						},
					},
				},
			},
		},
		{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: "tc-grep-1",
					ToolName:   "grep_search",
					Output:     strings.Repeat("match line\n", 100),
				},
			},
		},
	}

	actor.persistAndFanoutSteerCommitted(ctx, contracts.DeliveryRecord{
		ClientCmdID:  "cmd-steer-1",
		TargetTurnID: "t1",
		Text:         "please check attached file",
		Attachments: []*corev1.TurnAttachment{{
			Name:      "spec.md",
			MimeType:  "text/markdown",
			LocalPath: "/tmp/spec.md",
		}},
	})
	snapSteer := actor.ensureContextTrackerLocked().BuildSnapshot(0, 0, nil, nil)
	skillsCat := findCategory(t, snapSteer, corev1.ContextCategory_CONTEXT_CATEGORY_SKILLS)
	if skillsCat.ActiveCount != 1 {
		t.Fatalf("persistAndFanoutSteerCommitted must record preMsg skill body, got %+v", skillsCat)
	}
	actCat := findCategory(t, snapSteer, corev1.ContextCategory_CONTEXT_CATEGORY_TOOL_ACTIVITY)
	if actCat.Tokens == 0 {
		t.Fatalf("persistAndFanoutSteerCommitted must record preMsg tool output, got %+v", actCat)
	}
	convCat := findCategory(t, snapSteer, corev1.ContextCategory_CONTEXT_CATEGORY_CONVERSATION)
	if convCat.ItemCount != 1 || convCat.Tokens == 0 {
		t.Fatalf("persistAndFanoutSteerCommitted must record steer userMsg (text+attachment) once, got %+v", convCat)
	}
	if actor.lastCommittedMsgSeq == 0 {
		t.Fatal("expected lastCommittedMsgSeq updated after steer commit")
	}

	// 2. 验证运行中模式热切（executeMidTurnModeCutover）与工作区同步热切（executeMidTurnWorkspaceSyncCutover）
	//    均将 finalize 助手消息记入 committedLedger，且在 turn_settled 帧携带最新 ContextWindow。
	checkCutover := func(t *testing.T, name string, trigger func(a *SessionActor)) {
		t.Helper()
		a := &SessionActor{
			sessionID:          "sess-cutover-" + name,
			session:            contracts.SessionRecord{SessionID: "sess-cutover-" + name, ActiveTurnID: "t-cut", LatestSeq: 0},
			ring:               newFrameRing(32),
			subs:               make(map[uint64]*sessionSubscriber),
			activeToolCalls:    make(map[string]struct{}),
			toolStartUnixMs:    make(map[string]int64),
			harnessApprovalIDs: make(map[string]struct{}),
			pendingExternalApprovalIDs: make(map[string]struct{}),
		}
		a.setLastContextWindow(&contracts.ContextWindowSnapshot{UsedTokens: 12000, MaxTokens: 200000})
		a.acc.reset("t-cut")
		a.acc.blocks = []*corev1.ContentBlock{{
			Block: &corev1.ContentBlock_ToolResult{
				ToolResult: &corev1.ToolResultContentBlock{
					ToolCallId: "tc-cut",
					ToolName:   "read_file",
					Output:     strings.Repeat("code ", 200),
				},
			},
		}}
		trigger(a)
		snap := a.ensureContextTrackerLocked().BuildSnapshot(12000, 0, nil, nil)
		if act := findCategory(t, snap, corev1.ContextCategory_CONTEXT_CATEGORY_TOOL_ACTIVITY); act.Tokens == 0 {
			t.Fatalf("%s must account finalized assistantMsg tool activity, got %+v", name, act)
		}
		frames, _ := a.ring.SliceAfter(0)
		var sawSettledCW bool
		for _, f := range frames {
			if ts := f.GetTurnSettled(); ts != nil && ts.GetContextWindow() != nil && ts.GetContextWindow().GetComposition() != nil {
				sawSettledCW = true
			}
		}
		if !sawSettledCW {
			t.Fatalf("%s must attach refreshed ContextWindow on turn_settled frame", name)
		}
	}
	checkCutover(t, "mode", func(a *SessionActor) {
		a.pendingModeSwitch = &pendingPermissionModeSwitch{targetValue: "yolo", isYOLO: true}
		_ = a.executeMidTurnModeCutover(ctx)
	})
	checkCutover(t, "workspace", func(a *SessionActor) {
		a.pendingWorkspaceSync = &pendingWorkspaceSyncTask{}
		_ = a.executeMidTurnWorkspaceSyncCutover(ctx)
	})
}

func TestDormantWakeNoDoubleInjectAndSkillToolGating(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	daemonDir := t.TempDir()
	wsDir := t.TempDir()
	writeTestSkillDir(t, filepath.Join(daemonDir, "skills"), "global-alpha", "Alpha skill")

	reg := skills.NewRegistry(skills.Options{DaemonDir: daemonDir})
	store, err := storage.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. 单仓历史会话休眠恢复（restoreDormantActorSingleflight）：
	//    必须同步初始化 InitialSkillsInjectedInSystemPrompt=true，绝不重发全量 [Verdor Skills Available]。
	const sidDormant = "sess-single-repo-dormant"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:         sidDormant,
		WorkspaceRoot:     wsDir,
		EffectiveCWD:      wsDir,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:        "claude-code",
		ExternalSessionID: "ext-claude-old",
		LatestSeq:         4,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Skills:    reg,
		MCPBridge: &stubSkillMCPBridge{},
		Harnesses: &skillLifecycleHarnessProvider{},
	})
	defer func() { _ = pool.Close(context.Background()) }()

	actor, err := pool.getOrRestoreActor(ctx, sidDormant)
	if err != nil {
		t.Fatalf("getOrRestoreActor: %v", err)
	}
	// 休眠态（harness == nil）下直接验证不会触发全量 [Verdor Skills Available]。
	if notice, _ := actor.prepareTurnSkillPreamble(ctx); strings.Contains(notice, "[Verdor Skills Available]") {
		t.Fatalf("dormant restored single-repo actor must NOT re-inject full [Verdor Skills Available], got %q", notice)
	}

	// 2. Bamboo 无 SkillTools（即使 ExposesMCPTools=true，如仅挂 ArtifactTools）：通道 B 必须严格关闭。
	bambooNoSkill := &SessionActor{
		sessionID: "sess-bamboo-noskill",
		session:   contracts.SessionRecord{SessionID: "sess-bamboo-noskill", WorkspaceRoot: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO},
		harness:   &noSkillToolsBambooStub{compTestHarnessSession: newCompTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, "ext-b"), exposesMCP: true, exposesSkill: false},
		skills:    reg,
	}
	if notice, _ := bambooNoSkill.prepareTurnSkillPreamble(ctx); notice != "" {
		t.Fatalf("Bamboo without SkillTools must block Channel B preamble, got %q", notice)
	}

	// 3. agy stream-json（含休眠态 hSess==nil）：不暴露 MCP/Skill 工具，冷快照 SKILLS/TOOLS_AND_MCP 为 0 且通道 B 禁发。
	cfgStream := &stubPassthroughConfigManager{}
	streamPool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Skills:    reg,
		MCPBridge: &stubSkillMCPBridge{},
		Config:    cfgStream,
	})
	defer func() { _ = streamPool.Close(context.Background()) }()

	createdSJ, err := streamPool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:    wsDir,
		HarnessKind:      corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		DeferHarnessOpen: true,
		HarnessOptions:   map[string]string{"protocol": "stream-json"},
	})
	if err != nil {
		t.Fatalf("CreateSession agy stream-json: %v", err)
	}
	sjID := createdSJ.GetSession().GetSessionId()
	snapSJ, err := streamPool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sjID})
	if err != nil {
		t.Fatalf("GetSessionSnapshot agy stream-json: %v", err)
	}
	compSJ := contracts.ContextCompositionFromProto(snapSJ.GetLatestContextWindow().GetComposition())
	if findCategory(t, compSJ, corev1.ContextCategory_CONTEXT_CATEGORY_SKILLS).Tokens != 0 ||
		findCategory(t, compSJ, corev1.ContextCategory_CONTEXT_CATEGORY_TOOLS_AND_MCP).Tokens != 0 {
		t.Fatalf("agy stream-json must report 0 SKILLS and 0 TOOLS_AND_MCP, got %+v", compSJ)
	}
	streamPool.mu.RLock()
	sjActor := streamPool.actors[sjID]
	streamPool.mu.RUnlock()
	if notice, _ := sjActor.prepareTurnSkillPreamble(ctx); notice != "" {
		t.Fatalf("dormant agy stream-json must block Channel B preamble, got %q", notice)
	}
}

func TestDeferHarnessOpenModelIDRestartAlignEmptyNoDiskScanAndPiChannelA(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	daemonDir := t.TempDir()
	wsDir := t.TempDir()
	writeTestSkillDir(t, filepath.Join(daemonDir, "skills"), "only-skill", "Single global skill")

	baseReg := skills.NewRegistry(skills.Options{DaemonDir: daemonDir})
	countingReg := &countingDiscoverSkillRegistry{Registry: baseReg}
	store, err := storage.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. defer_harness_open=true 建会快路径严禁同步扫描技能目录；首次 GetSessionSnapshot 按需水合完整 ESTIMATED_ONLY。
	pool1 := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Skills:    countingReg,
		MCPBridge: &stubSkillMCPBridge{},
	})
	defer func() { _ = pool1.Close(context.Background()) }()

	created, err := pool1.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:    wsDir,
		HarnessKind:      corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ModelId:          "claude-sonnet-4",
		DeferHarnessOpen: true,
	})
	if err != nil {
		t.Fatalf("CreateSession deferred: %v", err)
	}
	if countingReg.discoverCalls.Load() != 0 {
		t.Fatalf("CreateSession(defer_harness_open=true) must NOT scan skills synchronously, got %d calls", countingReg.discoverCalls.Load())
	}
	sid := created.GetSession().GetSessionId()

	// 首次 GetSessionSnapshot 仍完整返回含 SKILLS 的 ESTIMATED_ONLY。
	snap, err := pool1.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("GetSessionSnapshot deferred: %v", err)
	}
	comp := contracts.ContextCompositionFromProto(snap.GetLatestContextWindow().GetComposition())
	if comp == nil || comp.Mode != corev1.ContextBreakdownMode_CONTEXT_BREAKDOWN_MODE_ESTIMATED_ONLY ||
		findCategory(t, comp, corev1.ContextCategory_CONTEXT_CATEGORY_SKILLS).Tokens == 0 {
		t.Fatalf("deferred GetSessionSnapshot must hydrate full ESTIMATED_ONLY with SKILLS, got %+v", comp)
	}

	// 2. 模拟 Daemon 重启（新池无 deferredOpenSessions 内存标记，但会话带 ModelID="claude-sonnet-4"）：
	//    首轮前关闭全部技能 -> 重启后首开必须 Restoring=false 且对齐空技能基线，第 2 轮不误发 Removed 差集！
	if _, err := baseReg.UpdateSessionSkills(ctx, sid, "", wsDir, nil, []string{"only-skill"}); err != nil {
		t.Fatalf("disable all skills before turn 1: %v", err)
	}
	prov := &skillLifecycleHarnessProvider{}
	pool2 := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Skills:    baseReg,
		MCPBridge: &stubSkillMCPBridge{},
		Harnesses: prov,
	})
	defer func() { _ = pool2.Close(context.Background()) }()

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 64)}
	go func() { _ = pool2.WatchSession(&corev1.WatchSessionRequest{SessionId: sid, AfterSeq: 0}, watchSrv) }()
	<-watchSrv.ch

	submitAndWait := func(cmdID, prompt string) {
		t.Helper()
		if _, err := pool2.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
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
				t.Fatalf("timeout waiting TurnSettled %s", cmdID)
			}
		}
	}
	submitAndWait("c-restart-1", "turn one")
	submitAndWait("c-restart-2", "turn two")

	prov.mu.Lock()
	defer prov.mu.Unlock()
	if len(prov.openOpts) != 1 || prov.openOpts[0].Restoring {
		t.Fatalf("deferred session with ModelID after restart must open with Restoring=false, got %+v", prov.openOpts)
	}
	if len(prov.prompts) != 2 || strings.Contains(prov.prompts[1], "[Verdor Skills Updated]") {
		t.Fatalf("disabling all skills before turn 1 must align baseline so turn 2 emits zero Removed delta, got %#v", prov.prompts)
	}

	// 3. Pi disable_bridge=true（无 MCP、verdor_managed 通道 A --skill）：自动填充 PiChannelASkillsPrompt 计入 SKILLS。
	piPool := NewDaemonCorePool(CorePoolConfig{Skills: baseReg})
	defer func() { _ = piPool.Close(context.Background()) }()
	piSess := &noSkillToolsBambooStub{
		compTestHarnessSession: newCompTestHarnessSession(corev1.HarnessKind_HARNESS_KIND_PI, "ext-pi-cha"),
		exposesMCP:             false,
		exposesSkill:           false,
		channelA:               true,
	}
	piBase, piInj := piPool.buildContextStaticBaselineForSessionWithOpts(
		ctx,
		contracts.SessionRecord{SessionID: "sess-pi-cha", WorkspaceRoot: wsDir, HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI, ProviderID: "pi"},
		"", "", 0,
		map[string]string{"disable_bridge": "true"},
		piSess,
	)
	if piInj || strings.TrimSpace(piBase.PiChannelASkillsPrompt) == "" || !strings.Contains(piBase.PiChannelASkillsPrompt, "only-skill") {
		t.Fatalf("Pi disable_bridge Channel A must populate PiChannelASkillsPrompt, got inj=%v base=%+v", piInj, piBase)
	}
	piSnap := NewContextCompositionTracker(piBase).BuildSnapshot(0, 0, nil, nil)
	if sk := findCategory(t, piSnap, corev1.ContextCategory_CONTEXT_CATEGORY_SKILLS); sk.Tokens == 0 || sk.ItemCount != 1 {
		t.Fatalf("Pi Channel A skills must be counted in SKILLS category, got %+v", sk)
	}
}
