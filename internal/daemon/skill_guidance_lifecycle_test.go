package daemon

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

type skillLifecycleHarnessProvider struct {
	mu           sync.Mutex
	openOpts     []contracts.OpenSessionOptions
	prompts      []string
	onOpen       func(opts contracts.OpenSessionOptions)
	lastSessions []*compTestHarnessSession
}

func (p *skillLifecycleHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}
func (p *skillLifecycleHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	p.openOpts = append(p.openOpts, opts)
	hook := p.onOpen
	p.mu.Unlock()
	if hook != nil {
		hook(opts)
	}
	sess := newCompTestHarnessSession(opts.HarnessKind, "ext-"+opts.SessionID)
	sess.onStartTurn = func(input contracts.TurnInput) {
		p.mu.Lock()
		p.prompts = append(p.prompts, input.Prompt)
		p.mu.Unlock()
		sess.events <- contracts.CanonicalEvent{
			Kind:            contracts.CanonicalEventTurnSettled,
			TurnID:          input.TurnID,
			TurnStatus:      corev1.TurnStatus_TURN_STATUS_COMPLETED,
			TimestampUnixMs: time.Now().UnixMilli(),
		}
	}
	p.mu.Lock()
	p.lastSessions = append(p.lastSessions, sess)
	p.mu.Unlock()
	return sess, nil
}

type stubSkillMCPBridge struct{}

func (b *stubSkillMCPBridge) Start(_ context.Context) error { return nil }
func (b *stubSkillMCPBridge) Close(_ context.Context) error { return nil }
func (b *stubSkillMCPBridge) EndpointURL() string           { return "http://127.0.0.1:1/mcp" }
func (b *stubSkillMCPBridge) IssueSession(sessionID string) (contracts.MCPBridgeSpec, error) {
	return contracts.MCPBridgeSpec{EndpointURL: b.EndpointURL(), Token: "tok-" + sessionID}, nil
}
func (b *stubSkillMCPBridge) RevokeSession(_ string)                  {}
func (b *stubSkillMCPBridge) Authenticate(tok string) (string, bool)  { return strings.TrimPrefix(tok, "tok-"), strings.HasPrefix(tok, "tok-") }
func (b *stubSkillMCPBridge) SetToolFilter(contracts.MCPToolFilterFunc) {}

type stubPassthroughConfigManager struct {
	contracts.ConfigManager
	modes map[string]string
}

func (c *stubPassthroughConfigManager) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	harnesses := make(map[string]contracts.HarnessConfigEntry, len(c.modes))
	for k, v := range c.modes {
		harnesses[k] = contracts.HarnessConfigEntry{IsolationMode: v}
	}
	return &contracts.SettingsConfig{Harnesses: harnesses}, nil
}

func (c *stubPassthroughConfigManager) Models(_ context.Context) (*contracts.ModelsConfig, error) {
	return &contracts.ModelsConfig{}, nil
}

func (c *stubPassthroughConfigManager) ResolveInstruction(_ context.Context) (*contracts.InstructionSnapshot, error) {
	return &contracts.InstructionSnapshot{Source: corev1.InstructionSource_INSTRUCTION_SOURCE_NONE}, nil
}

func writeTestSkillDir(t *testing.T, root, name, desc string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	content := "---\nname: " + name + "\ndescription: " + desc + "\n---\n# " + name + "\nBody content.\n"
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte(content), 0o600); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}
	return dir
}

func TestDeferHarnessOpenPreTurnToggleNoDoubleInjectionAndHotEnableChannelB(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	daemonDir := t.TempDir()
	globalDir := filepath.Join(daemonDir, "skills")
	pluginDir := t.TempDir()
	writeTestSkillDir(t, globalDir, "alpha-skill", "Alpha global skill")
	ghSkillRoot := filepath.Join(pluginDir, "gh-skills")
	writeTestSkillDir(t, ghSkillRoot, "verdor-github-help", "GitHub PR workflow")

	var pluginEnabled atomicBoolFlag
	reg := skills.NewRegistry(skills.Options{
		DaemonDir: daemonDir,
		PluginProvider: func(_ context.Context) ([]skills.PluginSkillSource, error) {
			if !pluginEnabled.Get() {
				return nil, nil
			}
			return []skills.PluginSkillSource{{
				PluginID:   "verdor-github",
				SkillsDir:  ghSkillRoot,
				IsBuiltin:  true,
				HasAITools: true,
			}}, nil
		},
	})

	store, err := storage.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	prov := &skillLifecycleHarnessProvider{}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Skills:    reg,
		MCPBridge: &stubSkillMCPBridge{},
		Harnesses: prov,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	// 1. 以 defer_harness_open=true 创建会话。
	wsDir := t.TempDir()
	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:   wsDir,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		DeferHarnessOpen: true,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 2. 首轮发言前热启插件并更新会话技能，验证首轮仅由 SystemPrompt.SkillsSummary 注入一次，绝不附带通道 B 重复前缀。
	pluginEnabled.Set(true)
	reg.InvalidateProject("")
	if _, err := reg.UpdateSessionSkills(ctx, sid, "", wsDir, []string{"verdor-github-help"}, nil); err != nil {
		t.Fatalf("UpdateSessionSkills before turn 1: %v", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	watchSrv := &mockWatchServer{ctx: watchCtx, ch: make(chan *corev1.SessionServerFrame, 64)}
	go func() {
		_ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid, AfterSeq: 0}, watchSrv)
	}()
	<-watchSrv.ch

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "turn-1",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "check open PRs"}},
	}); err != nil {
		t.Fatalf("SubmitTurn 1: %v", err)
	}
	waitSettle := func(t *testing.T) {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case f := <-watchSrv.ch:
				if f.GetTurnSettled() != nil {
					return
				}
			case <-deadline:
				t.Fatal("timeout waiting TurnSettled")
			}
		}
	}
	waitSettle(t)

	prov.mu.Lock()
	if len(prov.openOpts) != 1 {
		prov.mu.Unlock()
		t.Fatalf("want 1 OpenSession call, got %d", len(prov.openOpts))
	}
	if !strings.Contains(prov.openOpts[0].SkillsSummary, "verdor-github-help") {
		prov.mu.Unlock()
		t.Fatalf("deferred initial OpenSession must include freshly toggled verdor-github-help in SkillsSummary, got:\n%s", prov.openOpts[0].SkillsSummary)
	}
	if len(prov.prompts) != 1 || strings.Contains(prov.prompts[0], "[Verdor Skills") {
		prov.mu.Unlock()
		t.Fatalf("deferred Turn 1 must NOT double-inject Channel B preamble, got prompt: %q", prov.prompts)
	}
	prov.mu.Unlock()

	// 3. 聊中新增另一项全局技能并触发 InvalidateAll()，核验第 2 轮通过代次刷新自动发出通道 B [Verdor Skills Updated]！
	writeTestSkillDir(t, globalDir, "hot-added-skill", "Mid-chat newly installed skill")
	reg.InvalidateProject("")
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "turn-2",
		Command:     &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "second question"}},
	}); err != nil {
		t.Fatalf("SubmitTurn 2: %v", err)
	}
	waitSettle(t)

	prov.mu.Lock()
	defer prov.mu.Unlock()
	if len(prov.prompts) != 2 || !strings.Contains(prov.prompts[1], "[Verdor Skills Updated]") || !strings.Contains(prov.prompts[1], "hot-added-skill") {
		t.Fatalf("mid-chat hot-enabled skill must trigger Channel B delta on Turn 2, got prompts: %#v", prov.prompts)
	}
}

func TestOpeningSessionsSuppressionAndSubSessionOverrideInheritance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	daemonDir := t.TempDir()
	globalDir := filepath.Join(daemonDir, "skills")
	writeTestSkillDir(t, globalDir, "keep-skill", "Keep enabled")
	writeTestSkillDir(t, globalDir, "disabled-by-parent", "Should stay disabled in subsession")

	reg := skills.NewRegistry(skills.Options{DaemonDir: daemonDir})
	cfgMgr := &stubPassthroughConfigManager{
		modes: map[string]string{
			"claude-code": contracts.HarnessIsolationModePassthrough,
			"codex":       contracts.HarnessIsolationModePassthrough,
		},
	}

	var observedDuringCreate string
	prov := &skillLifecycleHarnessProvider{}
	pool := NewDaemonCorePool(CorePoolConfig{
		Config:    cfgMgr,
		Skills:    reg,
		MCPBridge: &stubSkillMCPBridge{},
		Harnesses: prov,
	})
	defer func() { _ = pool.Close(context.Background()) }()

	prov.onOpen = func(opts contracts.OpenSessionOptions) {
		if observedDuringCreate == "" {
			observedDuringCreate = pool.SuppressedEcosystemForSession(ctx, opts.SessionID)
		}
	}

	// 1. 同步建会（actor 尚未入表）期间，SuppressedEcosystemForSession 必须命中 openingSessions 返回 "claude_code"。
	wsDir := t.TempDir()
	parent, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderId:    "claude-code",
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	if observedDuringCreate != contracts.OriginEcosystemClaudeCode {
		t.Fatalf("during sync CreateSession, SuppressedEcosystemForSession = %q, want claude_code", observedDuringCreate)
	}

	// 2. 跨渠道接续期间：actor 仍持有旧段 claude-code，但 openingSessions 登记新目标 codex -> 必须优先返回 "codex"！
	parentID := parent.GetSession().GetSessionId()
	pool.mu.Lock()
	pool.openingSessions[parentID] = openingSessionContext{
		harnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX,
		providerID:  "codex",
	}
	pool.mu.Unlock()
	if got := pool.SuppressedEcosystemForSession(ctx, parentID); got != contracts.OriginEcosystemCodex {
		t.Fatalf("during continuation openingSessions must take precedence over old actor, got %q want codex", got)
	}
	pool.mu.Lock()
	delete(pool.openingSessions, parentID)
	pool.mu.Unlock()

	// 3. 父会话禁用 disabled-by-parent，派生 SubSession 必须继承该禁用覆盖，防止在子会话复活！
	if _, err := reg.UpdateSessionSkills(ctx, parentID, "", wsDir, nil, []string{"disabled-by-parent"}); err != nil {
		t.Fatalf("UpdateSessionSkills parent: %v", err)
	}
	child, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ParentSessionId: parentID,
		WorkspaceRoot:   wsDir,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderId:      "claude-code",
	})
	if err != nil {
		t.Fatalf("CreateSession child: %v", err)
	}
	childSkills, err := reg.ResolveSessionSkills(ctx, child.GetSession().GetSessionId(), "", wsDir)
	if err != nil {
		t.Fatalf("ResolveSessionSkills child: %v", err)
	}
	for _, s := range childSkills {
		if s.Name == "disabled-by-parent" && s.Enabled {
			t.Fatalf("SubSession must inherit parent disabled override; disabled-by-parent resurrected as enabled")
		}
		if s.Name == "keep-skill" && !s.Enabled {
			t.Fatalf("expected keep-skill enabled in SubSession")
		}
	}
}

type atomicBoolFlag struct {
	mu sync.Mutex
	v  bool
}

func (f *atomicBoolFlag) Set(v bool) {
	f.mu.Lock()
	f.v = v
	f.mu.Unlock()
}

func (f *atomicBoolFlag) Get() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.v
}
