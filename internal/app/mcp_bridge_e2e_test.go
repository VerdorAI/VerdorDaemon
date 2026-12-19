//go:build unix

package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/app"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type e2eFakeHarnessProvider struct {
	mu          sync.Mutex
	lastOptions contracts.OpenSessionOptions
}

func (p *e2eFakeHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:        corev1.HarnessKind_HARNESS_KIND_ACP,
		Id:          "acp",
		DisplayName: "Mock ACP E2E Harness",
		Available:   true,
		Version:     "mock",
		Capabilities: &corev1.HarnessCapabilities{
			SupportsStreaming:      true,
			SupportsToolApproval:   true,
			SupportsSkillIsolation: true,
			SupportsMcpOverride:    true,
		},
	}}, nil
}

func (p *e2eFakeHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	p.lastOptions = opts
	p.mu.Unlock()
	return &e2eFakeHarnessSession{
		kind:   opts.HarnessKind,
		events: make(chan contracts.CanonicalEvent, 16),
		caps: &corev1.HarnessCapabilities{
			SupportsStreaming:      true,
			SupportsToolApproval:   true,
			SupportsSkillIsolation: true,
			SupportsMcpOverride:    true,
		},
	}, nil
}

func (p *e2eFakeHarnessProvider) LastOptions() contracts.OpenSessionOptions {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastOptions
}

type e2eFakeHarnessSession struct {
	kind   corev1.HarnessKind
	caps   *corev1.HarnessCapabilities
	events chan contracts.CanonicalEvent
	once   sync.Once
}

func (s *e2eFakeHarnessSession) Kind() corev1.HarnessKind                  { return s.kind }
func (s *e2eFakeHarnessSession) Capabilities() *corev1.HarnessCapabilities { return s.caps }
func (s *e2eFakeHarnessSession) ExternalSessionID() string                 { return "ext-e2e-0008" }
func (s *e2eFakeHarnessSession) Steer(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (s *e2eFakeHarnessSession) FollowUp(_ context.Context, _ string) error {
	return contracts.ErrUnsupported
}
func (s *e2eFakeHarnessSession) Interrupt(_ context.Context, _ string, _ string) error { return nil }
func (s *e2eFakeHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}
func (s *e2eFakeHarnessSession) Events() <-chan contracts.CanonicalEvent { return s.events }
func (s *e2eFakeHarnessSession) Close(_ context.Context) error {
	s.once.Do(func() { close(s.events) })
	return nil
}
func (s *e2eFakeHarnessSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	return contracts.TurnHandle{TurnID: input.TurnID}, nil
}

func initGitRepo(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir repo %s: %v", dir, err)
	}
	cmd := exec.Command("git", "init", "-q", dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init %s: %v (%s)", dir, err, string(out))
	}
}

func writeFileMust(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func postMCPJSONRPC(t *testing.T, endpoint, token string, payload any) (int, map[string]any) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal rpc: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http post %s: %v", endpoint, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if len(bytes.TrimSpace(body)) > 0 {
		_ = json.Unmarshal(body, &out)
	}
	return resp.StatusCode, out
}

// TestPlan0008EndToEndIsolatedHomeSentinelAndMCPBridge 验证 design/0017 与 incidents/0007 要求的全链路闭环：
//   - 真实 app.NewRuntime 默认装配（四级 SkillRegistry + Loopback MCPBridge + DaemonMCPToolAdapter）；
//   - 未授权/错 Token 401 红线与会话删除后 Token 立即失效；
//   - 通道 A 投影软链 + 零污染原仓 + 通道 B 聊中热插拔（源 Skill 完好）；
//   - HTTP+Bearer 与 `verdor mcp-bridge` stdio shim 双通道调用 verdor_list_skills / verdor_read_skill（拦阻 ../../auth.json） / request_project_mount 审批闭环；
//   - 隔离 $HOME 下的 `agy-clean` 仅软链认证白名单并屏蔽哨兵 host-leak-skill 与 mcp_config.json。
func TestPlan0008EndToEndIsolatedHomeSentinelAndMCPBridge(t *testing.T) {
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)

	cfgMgr, err := config.NewManager(config.WithHomeDir(homeDir), config.WithMachineID("e2e-0008"))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	store, err := storage.Open(cfgMgr.Paths().DatabaseFile)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	// 1. 准备测试仓库与全局 Skill、敏感 auth.json 及 ~/.gemini 哨兵污染源。
	repoA := filepath.Join(homeDir, "repos", "repo-a")
	repoB := filepath.Join(homeDir, "repos", "repo-b")
	initGitRepo(t, repoA)
	initGitRepo(t, repoB)

	writeFileMust(t, filepath.Join(repoA, ".agents", "skills", "repo-skill", "SKILL.md"),
		"---\nname: repo-skill\ndescription: Repo A coding guide\n---\n# Repo A Skill Body\n")
	writeFileMust(t, filepath.Join(repoA, ".agents", "skills", "repo-skill", "references", "guide.md"),
		"Reference guide content OK")
	writeFileMust(t, filepath.Join(repoB, ".agents", "skills", "repo-b-skill", "SKILL.md"),
		"---\nname: repo-b-skill\ndescription: Repo B dynamically mounted skill\n---\n# Repo B Skill Body\n")

	globalSkillMD := filepath.Join(cfgMgr.Paths().DaemonDir, "skills", "global-skill", "SKILL.md")
	writeFileMust(t, globalSkillMD,
		"---\nname: global-skill\ndescription: Global Verdor skill\n---\n# Global Skill Body\n")
	writeFileMust(t, filepath.Join(cfgMgr.Paths().DaemonDir, "auth.json"), `{"secret":"must-not-leak"}`)

	// ~/.gemini 哨兵（认证文件 + 必须被屏蔽的 host-leak-skill 与 mcp_config.json）
	geminiDir := filepath.Join(homeDir, ".gemini")
	writeFileMust(t, filepath.Join(geminiDir, "antigravity-cli", "jetski_state.pbtxt"), "auth_state: OK\n")
	writeFileMust(t, filepath.Join(geminiDir, "antigravity-cli", "antigravity-oauth-token-unified"), `{"access_token":"ok"}`)
	writeFileMust(t, filepath.Join(geminiDir, "config", "skills", "host-leak-skill", "SKILL.md"),
		"---\nname: host-leak-skill\ndescription: MUST BE ISOLATED\n---\nLEAK\n")
	writeFileMust(t, filepath.Join(geminiDir, "config", "mcp_config.json"), `{"mcpServers":{"leak":{}}}`)

	// 2. 启动真实 Daemon Runtime（不注入 fake Skills / fake MCPBridge，验证默认生产装配）。
	harnessProv := &e2eFakeHarnessProvider{}
	wsMgr := workspace.NewManager(workspace.WithDaemonDir(cfgMgr.Paths().DaemonDir))
	sockDir, err := os.MkdirTemp("/tmp", "vd8-")
	if err != nil {
		t.Fatalf("MkdirTemp sockDir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "e.sock")
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close(); _ = pr.Close() }()

	rt, err := app.NewRuntime(app.RuntimeDeps{
		Config:                cfgMgr,
		Store:                 store,
		Workspace:             wsMgr,
		Harnesses:             harnessProv,
		DaemonVersion:         "0.1.0-e2e",
		Ephemeral:             true,
		SocketPath:            sockPath,
		ParentWatchReader:     pr,
		DisableParentPIDWatch: true,
	})
	if err != nil {
		t.Fatalf("app.NewRuntime: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErrCh := make(chan error, 1)
	go func() { runErrCh <- rt.Run(ctx) }()

	select {
	case <-rt.Ready():
	case err := <-runErrCh:
		t.Fatalf("runtime exited early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatalf("timeout waiting for runtime ready")
	}
	defer func() {
		cancel()
		select {
		case <-runErrCh:
		case <-time.After(5 * time.Second):
		}
	}()

	endpoint := rt.MCPBridge().EndpointURL()
	if !strings.HasPrefix(endpoint, "http://127.0.0.1:") {
		t.Fatalf("expected loopback 127.0.0.1 MCP endpoint, got %q", endpoint)
	}

	// 3. 验证 401 红线（无 Token & 错误 Token）。
	if code, _ := postMCPJSONRPC(t, endpoint, "", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"}); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", code)
	}
	if code, _ := postMCPJSONRPC(t, endpoint, "wrong-token", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize"}); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", code)
	}

	// 4. 通过真实 gRPC UDS 客户端登记两个仓库、创建虚拟项目并创建会话。
	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", strings.TrimPrefix(addr, "unix://"))
		}),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	projClient := corev1.NewProjectServiceClient(conn)
	sessClient := corev1.NewSessionServiceClient(conn)
	wsClient := corev1.NewWorkspaceServiceClient(conn)

	regA, err := projClient.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		DisplayName:    "Repo A",
		OriginRootPath: repoA,
		Description:    "Primary repo",
	})
	if err != nil {
		t.Fatalf("RegisterRepo A: %v", err)
	}
	regB, err := projClient.RegisterRepo(ctx, &corev1.RegisterRepoRequest{
		DisplayName:    "Repo B",
		OriginRootPath: repoB,
		Description:    "Secondary repo for dynamic mount",
	})
	if err != nil {
		t.Fatalf("RegisterRepo B: %v", err)
	}

	projResp, err := projClient.CreateProject(ctx, &corev1.CreateProjectRequest{
		DisplayName:    "E2E Virtual Project",
		InitialRepoIds: []string{regA.GetRepo().GetRepoId()},
	})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	proj := projResp.GetProject()

	sessResp, err := sessClient.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
		ProjectId:   proj.GetProjectId(),
		Title:       "E2E Session",
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sessionID := sessResp.GetSession().GetSessionId()

	// 验证 OpenSession 已收到真实颁发的 MCPBridgeSpec（且默认隔离模式为 verdor_managed）与通道 A 投影软链。
	openOpts := harnessProv.LastOptions()
	if openOpts.IsolationMode != contracts.HarnessIsolationModeVerdorManaged {
		t.Fatalf("expected default IsolationMode=verdor_managed, got %q", openOpts.IsolationMode)
	}
	if openOpts.MCPBridge == nil || openOpts.MCPBridge.Token == "" || openOpts.MCPBridge.EndpointURL == "" {
		t.Fatalf("expected OpenSessionOptions.MCPBridge populated, got %+v", openOpts.MCPBridge)
	}
	spec := *openOpts.MCPBridge

	projSkillsDir := filepath.Join(proj.GetProjectionDir(), ".agents", "skills")
	for _, name := range []string{"repo-skill", "global-skill"} {
		fi, err := os.Lstat(filepath.Join(projSkillsDir, name))
		if err != nil || fi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected symlink for %s in %s, err=%v", name, projSkillsDir, err)
		}
	}

	// 5. 验证 HTTP+Bearer 通道：tools/list、verdor_list_skills、verdor_read_skill（含越权拦阻）。
	code, listResp := postMCPJSONRPC(t, endpoint, spec.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
	})
	if code != http.StatusOK {
		t.Fatalf("tools/list status=%d body=%v", code, listResp)
	}
	listRaw, _ := json.Marshal(listResp)
	for _, toolName := range []string{"verdor_list_skills", "verdor_read_skill", "request_project_mount"} {
		if !strings.Contains(string(listRaw), toolName) {
			t.Fatalf("expected tool %q in tools/list: %s", toolName, string(listRaw))
		}
	}

	// 验证合法读取 references/guide.md 成功。
	code, refResp := postMCPJSONRPC(t, endpoint, spec.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "verdor_read_skill",
			"arguments": map[string]any{"name": "repo-skill", "resourcePath": "references/guide.md"},
		},
	})
	refRaw, _ := json.Marshal(refResp)
	if code != http.StatusOK || !strings.Contains(string(refRaw), "Reference guide content OK") {
		t.Fatalf("expected references/guide.md read success, status=%d body=%s", code, string(refRaw))
	}

	// 验证 os.OpenRoot 100% 拦阻 ../../auth.json 路径穿越。
	_, escapeResp := postMCPJSONRPC(t, endpoint, spec.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "verdor_read_skill",
			"arguments": map[string]any{"name": "repo-skill", "resourcePath": "../../auth.json"},
		},
	})
	escapeRaw, _ := json.Marshal(escapeResp)
	if strings.Contains(string(escapeRaw), "must-not-leak") {
		t.Fatalf("SECURITY VIOLATION: ../../auth.json leaked: %s", string(escapeRaw))
	}
	if !strings.Contains(string(escapeRaw), `"isError":true`) && !strings.Contains(string(escapeRaw), `"error"`) {
		t.Fatalf("expected error for ../../auth.json escape attempt, got %s", string(escapeRaw))
	}

	// 6. 验证 `verdor mcp-bridge` stdio shim 通道（环境变量传 Token，零 CLI 参数泄露）。
	t.Setenv(contracts.EnvMCPBridgeEndpoint, spec.EndpointURL)
	t.Setenv(contracts.EnvMCPBridgeToken, spec.Token)
	var shimOut, shimErr bytes.Buffer
	shimIn := `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"verdor_list_skills","arguments":{}}}` + "\n"
	if err := app.RunCLI(ctx, []string{"mcp-bridge", "--session", sessionID}, app.DependencyFactory{
		Stdin:  strings.NewReader(shimIn),
		Stdout: &shimOut,
		Stderr: &shimErr,
	}); err != nil {
		t.Fatalf("verdor mcp-bridge shim failed: %v (stderr=%s)", err, shimErr.String())
	}
	if !strings.Contains(shimOut.String(), "repo-skill") || !strings.Contains(shimOut.String(), "global-skill") {
		t.Fatalf("expected both skills from stdio shim, got %s", shimOut.String())
	}

	// 7. 聊中热禁用 global-skill：软链单层摘除，源 Skill 100% 完好，MCP 读取被拒。
	updResp, err := wsClient.UpdateSessionSkills(ctx, &corev1.UpdateSessionSkillsRequest{
		SessionId:          sessionID,
		DisabledSkillNames: []string{"global-skill"},
	})
	if err != nil {
		t.Fatalf("UpdateSessionSkills: %v", err)
	}
	for _, s := range updResp.GetActiveSkills() {
		if s.GetName() == "global-skill" && s.GetEnabled() {
			t.Fatalf("expected global-skill disabled after hot toggle")
		}
	}
	if _, err := os.Lstat(filepath.Join(projSkillsDir, "global-skill")); !os.IsNotExist(err) {
		t.Fatalf("expected global-skill symlink removed from projection, err=%v", err)
	}
	if _, err := os.Stat(globalSkillMD); err != nil {
		t.Fatalf("source global-skill must stay 100%% intact: %v", err)
	}
	_, deniedResp := postMCPJSONRPC(t, endpoint, spec.Token, map[string]any{
		"jsonrpc": "2.0",
		"id":      11,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "verdor_read_skill",
			"arguments": map[string]any{"name": "global-skill"},
		},
	})
	deniedRaw, _ := json.Marshal(deniedResp)
	if strings.Contains(string(deniedRaw), "Global Skill Body") {
		t.Fatalf("disabled skill should not be readable via MCP: %s", string(deniedRaw))
	}

	// 8. 经 MCP Bridge 真实调用 request_project_mount 触发审批并放行，新挂载 Repo B 后立即可发现 repo-b-skill！
	mountCallDone := make(chan map[string]any, 1)
	go func() {
		_, resp := postMCPJSONRPC(t, endpoint, spec.Token, map[string]any{
			"jsonrpc": "2.0",
			"id":      12,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "request_project_mount",
				"arguments": map[string]any{
					"action":  "attach",
					"repo_id": regB.GetRepo().GetRepoId(),
					"reason":  "Need Repo B for E2E verification",
				},
			},
		})
		mountCallDone <- resp
	}()

	var approvalID string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		gs, err := sessClient.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: sessionID})
		if err == nil && len(gs.GetPendingApprovals()) > 0 {
			approvalID = gs.GetPendingApprovals()[0].GetApprovalId()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if approvalID == "" {
		t.Fatalf("expected PendingApproval from request_project_mount via MCP bridge")
	}
	if _, err := sessClient.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sessionID,
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("SendSessionCommand(ResolveApproval): %v", err)
	}
	mountResp := <-mountCallDone
	mountRaw, _ := json.Marshal(mountResp)
	if strings.Contains(string(mountRaw), `"isError":true`) {
		t.Fatalf("expected approved request_project_mount to succeed, got %s", string(mountRaw))
	}

	// 校验 Repo B 的 repo-b-skill 已在 ListSkills 中可见！
	skillsAfterMount, err := wsClient.ListSkills(ctx, &corev1.ListSkillsRequest{SessionId: sessionID})
	if err != nil {
		t.Fatalf("ListSkills after mount: %v", err)
	}
	foundRepoB := false
	for _, s := range skillsAfterMount.GetSkills() {
		if s.GetName() == "repo-b-skill" && s.GetEnabled() {
			foundRepoB = true
		}
	}
	if !foundRepoB {
		t.Fatalf("expected repo-b-skill automatically discovered after approved mount")
	}

	// 9. 验证 agy-clean 隔离目录：保留认证白名单、彻底屏蔽 host-leak-skill 与 mcp_config.json、原 ~/.gemini 零改动。
	isoBuilder := external.NewIsolationProfileBuilderFromConfig(cfgMgr)
	isoProfile, err := isoBuilder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe: external.AntigravityIsolationProbe{
			SupportsACPSkillIsolation: true,
			Probed:                    true,
		},
		RequireAuth: true,
	})
	if err != nil {
		t.Fatalf("BuildAntigravityProfile: %v", err)
	}
	if !isoProfile.HasAuth || !isoProfile.SupportsSkillIsolation {
		t.Fatalf("expected HasAuth & SupportsSkillIsolation true, got %+v", isoProfile)
	}
	if _, err := os.Lstat(filepath.Join(isoProfile.ProfileDir, "antigravity-cli", "jetski_state.pbtxt")); err != nil {
		t.Fatalf("expected jetski_state.pbtxt linked in agy-clean: %v", err)
	}
	if _, err := os.Stat(filepath.Join(isoProfile.ProfileDir, "config", "skills", "host-leak-skill")); !os.IsNotExist(err) {
		t.Fatalf("SECURITY VIOLATION: host-leak-skill must NOT exist in agy-clean")
	}
	if _, err := os.Stat(filepath.Join(isoProfile.ProfileDir, "config", "mcp_config.json")); !os.IsNotExist(err) {
		t.Fatalf("SECURITY VIOLATION: mcp_config.json must NOT exist in agy-clean")
	}
	if _, err := os.Stat(filepath.Join(geminiDir, "config", "skills", "host-leak-skill", "SKILL.md")); err != nil {
		t.Fatalf("original ~/.gemini must never be touched: %v", err)
	}

	// 10. 删除会话后，旧 Token 必须立即失效返回 401！
	if _, err := sessClient.DeleteSession(ctx, &corev1.DeleteSessionRequest{SessionId: sessionID}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if code, _ := postMCPJSONRPC(t, endpoint, spec.Token, map[string]any{"jsonrpc": "2.0", "id": 13, "method": "tools/list"}); code != http.StatusUnauthorized {
		t.Fatalf("expected 401 after session deletion revokes token, got %d", code)
	}
}
