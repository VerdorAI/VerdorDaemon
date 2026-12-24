//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// Stub SkillRegistry / MCPBridge / PluginRuntime / Harness
// ==============================

type stubSkillRegistry struct {
	mu sync.Mutex

	discovered        []contracts.SkillRecord
	sessionEnabled    map[string]map[string]bool
	pendingDeltas     map[string]*contracts.SessionSkillDelta
	projectedCalls    []projectedCall
	cleanupCalls      []cleanupCall
	invalidatedProjID []string
}

type projectedCall struct {
	sessionID     string
	projectID     string
	projectionDir string
}

type cleanupCall struct {
	sessionID     string
	projectionDir string
}

func newStubSkillRegistry(skills []contracts.SkillRecord) *stubSkillRegistry {
	return &stubSkillRegistry{
		discovered:     append([]contracts.SkillRecord(nil), skills...),
		sessionEnabled: make(map[string]map[string]bool),
		pendingDeltas:  make(map[string]*contracts.SessionSkillDelta),
	}
}

func (r *stubSkillRegistry) Discover(_ context.Context, _, _ string) ([]contracts.SkillRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]contracts.SkillRecord, len(r.discovered))
	copy(out, r.discovered)
	return out, nil
}

func (r *stubSkillRegistry) ResolveSessionSkills(_ context.Context, sessionID, _, _ string) ([]contracts.SkillRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	overrides := r.sessionEnabled[sessionID]
	out := make([]contracts.SkillRecord, len(r.discovered))
	for i, s := range r.discovered {
		if overrides != nil {
			if v, ok := overrides[s.Name]; ok {
				s.Enabled = v
			}
		}
		out[i] = s
	}
	return out, nil
}

func (r *stubSkillRegistry) UpdateSessionSkills(_ context.Context, sessionID, _, _ string, enabledNames, disabledNames []string) ([]contracts.SkillRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	overrides, ok := r.sessionEnabled[sessionID]
	if !ok {
		overrides = make(map[string]bool)
		r.sessionEnabled[sessionID] = overrides
	}
	delta := &contracts.SessionSkillDelta{}
	byName := make(map[string]contracts.SkillRecord, len(r.discovered))
	for _, s := range r.discovered {
		byName[s.Name] = s
	}
	for _, name := range enabledNames {
		overrides[name] = true
		if rec, exists := byName[name]; exists {
			rec.Enabled = true
			delta.Added = append(delta.Added, rec)
		}
	}
	for _, name := range disabledNames {
		overrides[name] = false
		delta.Removed = append(delta.Removed, name)
	}

	var active []contracts.SkillRecord
	for _, s := range r.discovered {
		if v, has := overrides[s.Name]; has {
			s.Enabled = v
		}
		if s.Enabled {
			active = append(active, s)
		}
	}
	delta.TotalEnabled = len(active)
	r.pendingDeltas[sessionID] = delta
	return active, nil
}

func (r *stubSkillRegistry) ProjectSessionSkills(_ context.Context, sessionID, projectID, projectionDir string) ([]contracts.SkillRecord, error) {
	r.mu.Lock()
	r.projectedCalls = append(r.projectedCalls, projectedCall{
		sessionID:     sessionID,
		projectID:     projectID,
		projectionDir: projectionDir,
	})
	r.mu.Unlock()
	return r.ResolveSessionSkills(context.Background(), sessionID, projectID, projectionDir)
}

func (r *stubSkillRegistry) CleanupSessionSkills(_ context.Context, sessionID, projectionDir string) error {
	r.mu.Lock()
	r.cleanupCalls = append(r.cleanupCalls, cleanupCall{
		sessionID:     sessionID,
		projectionDir: projectionDir,
	})
	delete(r.sessionEnabled, sessionID)
	delete(r.pendingDeltas, sessionID)
	r.mu.Unlock()
	return nil
}

func (r *stubSkillRegistry) ReadSkill(_ context.Context, _, name, _ string) (*contracts.SkillReadResult, error) {
	return &contracts.SkillReadResult{Name: name, ResourcePath: "SKILL.md", Content: "# " + name}, nil
}

func (r *stubSkillRegistry) ConsumeSessionDelta(_ context.Context, sessionID string) (*contracts.SessionSkillDelta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d := r.pendingDeltas[sessionID]
	delete(r.pendingDeltas, sessionID)
	return d, nil
}

func (r *stubSkillRegistry) InvalidateProject(projectID string) {
	r.mu.Lock()
	r.invalidatedProjID = append(r.invalidatedProjID, projectID)
	r.mu.Unlock()
}

type stubMCPBridge struct {
	mu          sync.Mutex
	endpointURL string
	tokens      map[string]string
	revoked     []string
}

func newStubMCPBridge(endpoint string) *stubMCPBridge {
	return &stubMCPBridge{
		endpointURL: endpoint,
		tokens:      make(map[string]string),
	}
}

func (b *stubMCPBridge) EndpointURL() string { return b.endpointURL }

func (b *stubMCPBridge) IssueSession(sessionID string) (contracts.MCPBridgeSpec, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	tok := "tok_" + sessionID
	b.tokens[sessionID] = tok
	return contracts.MCPBridgeSpec{
		EndpointURL: b.endpointURL,
		Token:       tok,
		SessionID:   sessionID,
		ServerName:  contracts.DefaultMCPBridgeServerName,
	}, nil
}

func (b *stubMCPBridge) RevokeSession(sessionID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.tokens, sessionID)
	b.revoked = append(b.revoked, sessionID)
}

func (b *stubMCPBridge) Authenticate(token string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for sid, tok := range b.tokens {
		if tok == token {
			return sid, true
		}
	}
	return "", false
}

func (b *stubMCPBridge) SetToolFilter(contracts.MCPToolFilterFunc) {}
func (b *stubMCPBridge) Start(context.Context) error               { return nil }
func (b *stubMCPBridge) Close(context.Context) error               { return nil }

type captureHarnessProvider struct {
	mu          sync.Mutex
	openedOpts  []contracts.OpenSessionOptions
	lastHarness *capturingHarnessSession
}

func (p *captureHarnessProvider) ListHarnesses(context.Context, bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}

func (p *captureHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.openedOpts = append(p.openedOpts, opts)
	sess := &capturingHarnessSession{
		kind:   opts.HarnessKind,
		events: make(chan contracts.CanonicalEvent, 32),
	}
	p.lastHarness = sess
	return sess, nil
}

type capturingHarnessSession struct {
	kind    corev1.HarnessKind
	events  chan contracts.CanonicalEvent
	mu      sync.Mutex
	prompts []string
}

func (s *capturingHarnessSession) Kind() corev1.HarnessKind { return s.kind }
func (s *capturingHarnessSession) Capabilities() *corev1.HarnessCapabilities {
	return &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsToolApproval: true}
}
func (s *capturingHarnessSession) ExternalSessionID() string { return "ext-1" }
func (s *capturingHarnessSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	s.mu.Lock()
	s.prompts = append(s.prompts, input.Prompt)
	s.mu.Unlock()
	s.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnID:     input.TurnID,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	return contracts.TurnHandle{TurnID: input.TurnID}, nil
}
func (s *capturingHarnessSession) Steer(context.Context, string) error                           { return contracts.ErrUnsupported }
func (s *capturingHarnessSession) FollowUp(context.Context, string) error                        { return contracts.ErrUnsupported }
func (s *capturingHarnessSession) Interrupt(context.Context, string, string) error               { return nil }
func (s *capturingHarnessSession) ResolveApproval(context.Context, string, contracts.ApprovalDecision) error {
	return nil
}
func (s *capturingHarnessSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *capturingHarnessSession) Close(context.Context) error             { return nil }

type stubPluginRuntime struct {
	mu       sync.Mutex
	tools    []contracts.PluginToolSpec
	executed []string
}

func (p *stubPluginRuntime) ListAITools(context.Context, string) ([]contracts.PluginToolSpec, error) {
	return append([]contracts.PluginToolSpec(nil), p.tools...), nil
}

func (p *stubPluginRuntime) ExecuteAITool(_ context.Context, _, sessionID, qualifiedName, inputJSON string) (string, error) {
	p.mu.Lock()
	p.executed = append(p.executed, fmt.Sprintf("%s:%s:%s", sessionID, qualifiedName, inputJSON))
	p.mu.Unlock()
	return fmt.Sprintf(`{"ok":true,"tool":%q,"session":%q}`, qualifiedName, sessionID), nil
}

type stubSettingsConfig struct {
	contracts.ConfigManager
	settings *contracts.SettingsConfig
}

func (c *stubSettingsConfig) Settings(context.Context) (*contracts.SettingsConfig, error) {
	return c.settings, nil
}

func (c *stubSettingsConfig) ResolveInstruction(context.Context) (*contracts.InstructionSnapshot, error) {
	return &contracts.InstructionSnapshot{Source: corev1.InstructionSource_INSTRUCTION_SOURCE_NONE}, nil
}

// ==============================
// 闭环单元测试
// ==============================

func TestPoolSessionSkillsMCPBridgeLifecycleAndDeltaInjection(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	store := newMemStore()
	paths := contracts.Paths{
		HomeDir:     tmpDir,
		DaemonDir:   filepath.Join(tmpDir, ".verdor", "daemon"),
		ProjectsDir: filepath.Join(tmpDir, ".verdor", "daemon", "p"),
	}
	pm := project.NewManager(store, paths, nil)

	// 准备两个已登记仓库供虚拟项目使用。
	repoA := filepath.Join(tmpDir, "repo-a")
	repoB := filepath.Join(tmpDir, "repo-b")
	if err := os.MkdirAll(repoA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repoB, 0o755); err != nil {
		t.Fatal(err)
	}
	regA, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "Repo A"})
	if err != nil {
		t.Fatalf("RegisterRepo A: %v", err)
	}
	regB, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoB, DisplayName: "Repo B"})
	if err != nil {
		t.Fatalf("RegisterRepo B: %v", err)
	}
	proj, err := pm.CreateProject(ctx, "Test Project", []string{regA.RepoID})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	skillsReg := newStubSkillRegistry([]contracts.SkillRecord{
		{Name: "go-doc", Description: "GoDoc 中文注释规范", Scope: contracts.SkillScopeProject, OriginPath: "/skills/go-doc/SKILL.md", Enabled: true, HasReferences: true},
		{Name: "ui-ux", Description: "UI 设计系统", Scope: contracts.SkillScopeUser, OriginPath: "/skills/ui-ux/SKILL.md", Enabled: false},
	})
	bridge := newStubMCPBridge("http://127.0.0.1:45555/mcp")
	harnesses := &captureHarnessProvider{}
	cfgMgr := &stubSettingsConfig{
		settings: &contracts.SettingsConfig{
			Harnesses: map[string]contracts.HarnessConfigEntry{
				"antigravity": {Enabled: true, IsolationMode: contracts.HarnessIsolationModePassthrough},
			},
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Config:    cfgMgr,
		Harnesses: harnesses,
	},
		WithProjectManager(pm),
		WithSkillRegistry(skillsReg),
		WithMCPBridge(bridge),
		WithShimBinaryPath("/opt/verdor/bin/verdor"),
	)
	defer func() { _ = pool.Close(ctx) }()

	// 1. 创建同一虚拟项目的两个会话 A / B。
	respA, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId:   proj.Project.ProjectID,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	})
	if err != nil {
		t.Fatalf("CreateSession A: %v", err)
	}
	sessA := respA.GetSession().GetSessionId()

	respB, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		ProjectId:   proj.Project.ProjectID,
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatalf("CreateSession B: %v", err)
	}
	sessB := respB.GetSession().GetSessionId()

	// 验证 OpenSession 收到正确的 IsolationMode（A 为 passthrough，B 默认 verdor_managed）与 MCPBridgeSpec。
	if len(harnesses.openedOpts) != 2 {
		t.Fatalf("expected 2 OpenSession calls, got %d", len(harnesses.openedOpts))
	}
	if harnesses.openedOpts[0].IsolationMode != contracts.HarnessIsolationModePassthrough {
		t.Fatalf("expected session A IsolationMode=passthrough, got %q", harnesses.openedOpts[0].IsolationMode)
	}
	if harnesses.openedOpts[1].IsolationMode != contracts.HarnessIsolationModeVerdorManaged {
		t.Fatalf("expected session B IsolationMode=verdor_managed, got %q", harnesses.openedOpts[1].IsolationMode)
	}
	specA := harnesses.openedOpts[0].MCPBridge
	if specA == nil || specA.Token != "tok_"+sessA || specA.ShimCommand != "/opt/verdor/bin/verdor" {
		t.Fatalf("unexpected MCPBridgeSpec for A: %+v", specA)
	}
	for _, arg := range specA.ShimArgs {
		if strings.Contains(arg, specA.Token) {
			t.Fatalf("token leaked into ShimArgs: %v", specA.ShimArgs)
		}
	}
	if specA.ShimEnv[contracts.EnvMCPBridgeToken] != specA.Token || specA.ShimEnv[contracts.EnvMCPBridgeEndpoint] != bridge.EndpointURL() {
		t.Fatalf("unexpected ShimEnv: %+v", specA.ShimEnv)
	}

	// 验证 WorkspaceServer.ListSkills 与 UpdateSessionSkills + Turn 通道 B 增量索引注入。
	wsSrv := NewWorkspaceServer(nil, pool)
	listResp, err := wsSrv.ListSkills(ctx, &corev1.ListSkillsRequest{SessionId: sessB})
	if err != nil {
		t.Fatalf("ListSkills(session): %v", err)
	}
	if len(listResp.GetSkills()) != 2 || !listResp.GetSkills()[0].GetEnabled() || !listResp.GetSkills()[0].GetHasReferences() {
		t.Fatalf("unexpected ListSkills(session) response: %+v", listResp.GetSkills())
	}

	updResp, err := wsSrv.UpdateSessionSkills(ctx, &corev1.UpdateSessionSkillsRequest{
		SessionId:          sessB,
		EnabledSkillNames:  []string{"ui-ux"},
		DisabledSkillNames: []string{"go-doc"},
	})
	if err != nil {
		t.Fatalf("UpdateSessionSkills: %v", err)
	}
	if len(updResp.GetActiveSkills()) != 1 || updResp.GetActiveSkills()[0].GetName() != "ui-ux" {
		t.Fatalf("unexpected active skills after update: %+v", updResp.GetActiveSkills())
	}

	// 发送下一轮 Turn，确认自动前置 [Verdor Skills Updated] 极简差集索引且不含正文。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessB,
		ClientCmdId: "cmd-turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello skills"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	harnesses.lastHarness.mu.Lock()
	gotPrompt := harnesses.lastHarness.prompts[0]
	harnesses.lastHarness.mu.Unlock()
	if !strings.Contains(gotPrompt, "[Verdor Skills Updated]") ||
		!strings.Contains(gotPrompt, "+ ui-ux — UI 设计系统") ||
		!strings.Contains(gotPrompt, "- go-doc (disabled)") ||
		!strings.Contains(gotPrompt, "verdor_read_skill(name)") {
		t.Fatalf("expected compact skill delta preamble in turn prompt, got:\n%s", gotPrompt)
	}

	// 拓扑变更通知必须触发 InvalidateProject。
	pool.NotifyProjectTopologyChanged(proj.Project.ProjectID, "attached repo B")
	skillsReg.mu.Lock()
	invCount := len(skillsReg.invalidatedProjID)
	skillsReg.mu.Unlock()
	if invCount == 0 {
		t.Fatalf("expected NotifyProjectTopologyChanged to call InvalidateProject")
	}

	// 验证 DaemonMCPToolAdapter 暴露 request_project_mount 与插件工具并完成审批闭环！
	pluginRT := &stubPluginRuntime{
		tools: []contracts.PluginToolSpec{
			{PluginID: "demo", ToolName: "ping", QualifiedName: "plugin__demo__ping", Description: "ping tool", RequiresApproval: false},
			{PluginID: "demo", ToolName: "write", QualifiedName: "plugin__demo__write", Description: "write tool", RequiresApproval: true},
		},
	}
	pool.SetPluginRuntime(pluginRT)
	adapter := NewDaemonMCPToolAdapter(pool)

	tools, err := adapter.ListTools(ctx, sessB)
	if err != nil {
		t.Fatalf("adapter.ListTools: %v", err)
	}
	if len(tools) != 13 {
		t.Fatalf("expected 13 tools (verdor_list_registered_repos + request_project_mount + request_session_archive + 8 orchestration tools + 2 plugin tools), got %+v", tools)
	}

	// 0) 只读发现工具 verdor_list_registered_repos 实时返回项目库元数据且绝不泄露物理路径。
	listReposRes, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessB,
		ToolName:      ToolNameListRegisteredRepos,
		ArgumentsJSON: `{}`,
	})
	if err != nil || listReposRes.IsError {
		t.Fatalf("verdor_list_registered_repos failed: res=%+v err=%v", listReposRes, err)
	}
	if !strings.Contains(listReposRes.Content, regB.RepoID) || !strings.Contains(listReposRes.Content, "Repo B") {
		t.Fatalf("expected registered repo metadata in output, got: %s", listReposRes.Content)
	}
	if strings.Contains(listReposRes.Content, repoB) || strings.Contains(listReposRes.Content, "origin_root_path") {
		t.Fatalf("verdor_list_registered_repos leaked physical path: %s", listReposRes.Content)
	}

	// 0.1) 未命中的 repo_id 必须被拒绝且提示调用 verdor_list_registered_repos。
	if _, missErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessB,
		ToolName:      ToolNameRequestProjectMount,
		ArgumentsJSON: `{"action":"attach","repo_id":"nonexistent-repo","reason":"test missing"}`,
	}); missErr == nil || !strings.Contains(missErr.Error(), "is not in registered_repos") || !strings.Contains(missErr.Error(), ToolNameListRegisteredRepos) {
		t.Fatalf("expected PermissionDenied with discovery hint, got: %v", missErr)
	}

	// 0.2) 会话运行中途新登记重名仓库：verdor_list_registered_repos 实时可见，但重名 display_name 传给 request_project_mount 必须拒绝并给出候选 ID。
	dupDir1 := t.TempDir()
	dupDir2 := t.TempDir()
	dup1, err := pool.projectManager().RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dupDir1, DisplayName: "DupSDK"})
	if err != nil {
		t.Fatalf("RegisterRepo(dup1): %v", err)
	}
	dup2, err := pool.projectManager().RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dupDir2, DisplayName: "DupSDK"})
	if err != nil {
		t.Fatalf("RegisterRepo(dup2): %v", err)
	}
	filteredRes, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessB,
		ToolName:      ToolNameListRegisteredRepos,
		ArgumentsJSON: `{"query":"DupSDK"}`,
	})
	if err != nil || filteredRes.IsError || !strings.Contains(filteredRes.Content, dup1.RepoID) || !strings.Contains(filteredRes.Content, dup2.RepoID) {
		t.Fatalf("expected live query of newly registered repos, got res=%+v err=%v", filteredRes, err)
	}
	if _, ambigErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessB,
		ToolName:      ToolNameRequestProjectMount,
		ArgumentsJSON: `{"action":"attach","repo_id":"DupSDK","reason":"ambiguous display_name"}`,
	}); ambigErr == nil || !strings.Contains(ambigErr.Error(), dup1.RepoID) || !strings.Contains(ambigErr.Error(), dup2.RepoID) {
		t.Fatalf("expected ambiguous display_name rejection listing candidate repo_ids, got: %v", ambigErr)
	}

	// 1) 免审批插件工具直通执行。
	pingRes, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sessB,
		ToolName:      "plugin__demo__ping",
		ArgumentsJSON: `{"x":1}`,
	})
	if err != nil || pingRes.IsError || !strings.Contains(pingRes.Content, sessB) {
		t.Fatalf("unexpected plugin ping call result: res=%+v err=%v", pingRes, err)
	}

	// 2) request_project_mount 经 Adapter 支持以唯一 display_name 自动消歧为合法 repo_id，并触发 PendingApproval，批准后真实挂载 repoB！
	mountErrCh := make(chan error, 1)
	mountResCh := make(chan contracts.MCPToolCallResult, 1)
	go func() {
		res, callErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     sessB,
			ToolName:      ToolNameRequestProjectMount,
			ArgumentsJSON: `{"action":"attach","repo_id":"Repo B","reason":"need repo B"}`,
		})
		mountResCh <- res
		mountErrCh <- callErr
	}()

	// 等待审批进入挂起态并裁决 ALLOW。
	approvalID := waitForPendingApproval(t, pool, sessB, ToolNameRequestProjectMount)
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessB,
		ClientCmdId: "cmd-approve-mount",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval(mount): %v", err)
	}
	mRes := <-mountResCh
	if mErr := <-mountErrCh; mErr != nil || mRes.IsError || !strings.Contains(mRes.Content, `"approved":true`) {
		t.Fatalf("expected approved mount result, got res=%+v err=%v", mRes, mErr)
	}

	// 3) 需审批插件工具经 Adapter 触发 PendingApproval 并被用户拒绝。
	writeErrCh := make(chan error, 1)
	writeResCh := make(chan contracts.MCPToolCallResult, 1)
	go func() {
		res, callErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     sessB,
			ToolName:      "plugin__demo__write",
			ArgumentsJSON: `{"file":"a.txt"}`,
		})
		writeResCh <- res
		writeErrCh <- callErr
	}()
	writeApprID := waitForPendingApproval(t, pool, sessB, "plugin__demo__write")
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sessB,
		ClientCmdId: "cmd-deny-plugin",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: writeApprID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "not now",
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval(plugin): %v", err)
	}
	wRes := <-writeResCh
	wErr := <-writeErrCh
	if status.Code(wErr) != codes.PermissionDenied || !wRes.IsError {
		t.Fatalf("expected denied plugin tool PermissionDenied, got res=%+v err=%v", wRes, wErr)
	}

	// 4) 删除会话 A 时仍有会话 B 共享项目 -> 吊销 A 的 Token，且 CleanupSessionSkills 传空 projectionDir 不误删共享投影！
	if _, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessA}); err != nil {
		t.Fatalf("DeleteSession A: %v", err)
	}
	if _, ok := bridge.Authenticate("tok_" + sessA); ok {
		t.Fatalf("expected session A token revoked immediately on DeleteSession")
	}
	skillsReg.mu.Lock()
	if len(skillsReg.cleanupCalls) != 1 || skillsReg.cleanupCalls[0].sessionID != sessA || skillsReg.cleanupCalls[0].projectionDir != "" {
		skillsReg.mu.Unlock()
		t.Fatalf("expected CleanupSessionSkills for A to skip shared projectionDir, got %+v", skillsReg.cleanupCalls)
	}
	skillsReg.mu.Unlock()

	// 5) 删除最后一个会话 B -> 吊销 B 的 Token，并传入 projectionDir 清理投影软链。
	if _, err := pool.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessB}); err != nil {
		t.Fatalf("DeleteSession B: %v", err)
	}
	if _, ok := bridge.Authenticate("tok_" + sessB); ok {
		t.Fatalf("expected session B token revoked on DeleteSession")
	}
	skillsReg.mu.Lock()
	if len(skillsReg.cleanupCalls) != 2 || skillsReg.cleanupCalls[1].sessionID != sessB || skillsReg.cleanupCalls[1].projectionDir != proj.Project.ProjectionDir {
		skillsReg.mu.Unlock()
		t.Fatalf("expected CleanupSessionSkills for last session B to clean projectionDir %q, got %+v", proj.Project.ProjectionDir, skillsReg.cleanupCalls)
	}
	skillsReg.mu.Unlock()
}

func TestSkillDeltaOverflowCapAndNonProjectFirstTurnIndex(t *testing.T) {
	ctx := context.Background()
	many := make([]contracts.SkillRecord, 0, 40)
	for i := 0; i < 40; i++ {
		many = append(many, contracts.SkillRecord{
			Name:        fmt.Sprintf("skill-%02d", i),
			Description: fmt.Sprintf("desc %d", i),
			Scope:       contracts.SkillScopeUser,
			Enabled:     true,
		})
	}

	// 验证单轮差集上限 <= 32 条。
	deltaText := formatSkillDeltaPreamble(&contracts.SessionSkillDelta{
		Added:        many,
		TotalEnabled: 40,
	})
	if !strings.Contains(deltaText, "verdor_list_skills()") || strings.Contains(deltaText, "skill-35") {
		t.Fatalf("expected delta preamble capped at 32 entries with verdor_list_skills hint, got:\n%s", deltaText)
	}

	// 验证无虚拟项目存量会话：不调用 ProjectSessionSkills，首轮自动注入 [Verdor Skills Available]。
	skillsReg := newStubSkillRegistry(many[:2])
	harnesses := &captureHarnessProvider{}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     newMemStore(),
		Harnesses: harnesses,
	}, WithSkillRegistry(skillsReg))
	defer func() { _ = pool.Close(ctx) }()

	ws := t.TempDir()
	resp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	})
	if err != nil {
		t.Fatalf("CreateSession legacy: %v", err)
	}
	skillsReg.mu.Lock()
	projCount := len(skillsReg.projectedCalls)
	skillsReg.mu.Unlock()
	if projCount != 0 {
		t.Fatalf("non-project session must NOT project symlinks into real workspace, got %d calls", projCount)
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   resp.GetSession().GetSessionId(),
		ClientCmdId: "cmd-legacy-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "first legacy turn"},
		},
	}); err != nil {
		t.Fatalf("SubmitTurn legacy: %v", err)
	}

	harnesses.lastHarness.mu.Lock()
	prompt := harnesses.lastHarness.prompts[0]
	harnesses.lastHarness.mu.Unlock()
	if !strings.Contains(prompt, "[Verdor Skills Available]") || !strings.Contains(prompt, "skill-00") {
		t.Fatalf("expected initial skills preamble for non-project session, got:\n%s", prompt)
	}
}

func waitForPendingApproval(t *testing.T, pool *DaemonCorePool, sessionID, toolName string) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, err := pool.GetSessionSnapshot(context.Background(), &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
		if err == nil {
			for _, ap := range snap.GetPendingApprovals() {
				if ap.GetToolName() == toolName {
					return ap.GetApprovalId()
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pending approval %q on session %q", toolName, sessionID)
	return ""
}

// 防止导入未使用的 encoding/json 报错的断言检查。
var _ = json.Valid
