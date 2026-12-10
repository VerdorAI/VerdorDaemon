//go:build unix

package app_test

import (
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
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type subSessionE2EHarnessProvider struct {
	mu      sync.Mutex
	options map[string]contracts.OpenSessionOptions
}

func newSubSessionE2EHarnessProvider() *subSessionE2EHarnessProvider {
	return &subSessionE2EHarnessProvider{
		options: make(map[string]contracts.OpenSessionOptions),
	}
}

func (p *subSessionE2EHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:        corev1.HarnessKind_HARNESS_KIND_ACP,
		Id:          "acp",
		DisplayName: "Mock ACP SubSession E2E",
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

func (p *subSessionE2EHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	p.options[opts.SessionID] = opts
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

func (p *subSessionE2EHarnessProvider) OptionsFor(sessionID string) (contracts.OpenSessionOptions, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	opts, ok := p.options[sessionID]
	return opts, ok
}

func initCommittedGitRepo(t *testing.T, dir string) {
	t.Helper()
	initGitRepo(t, dir)
	writeFileMust(t, filepath.Join(dir, "README.md"), "# "+filepath.Base(dir)+"\n")
	for _, args := range [][]string{
		{"config", "user.name", "Verdor Test"},
		{"config", "user.email", "test@verdor.dev"},
		{"add", "README.md"},
		{"commit", "-q", "-m", "init"},
	} {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s: %v (%s)", args, dir, err, string(out))
		}
	}
}

// TestPlan0009EndToEndSubSessionAndScopeDelegation 验证 design/0020 与 incidents/0009、incidents/0010 要求的真实三仓隔离 $HOME 全闭环：
//   - 3 个真实 Git 仓（A、B、C），顶层挂载 [A, B]；
//   - 经 verdor-mcp-bridge 调用 spawn_subsession 派生 0 挂载独立 p/<sub_hash>/ 子会话；
//   - 校验 ListSessions 默认隐藏子会话、--parent 查询可见；
//   - 校验 MCPToolFilter 隐藏并拦截子会话的 spawn_subsession，且 CreateSession(parent=sub) 返回 FailedPrecondition；
//   - 校验子会话范围内 attach(A) 与 switch_worktree(create_branch) 零审批直通；
//   - 校验越界 attach(C) 触发父子联动审批（无关第三会话裁决被拒、父拒绝零改动、父批准后父子同步挂载 C）；
//   - 校验父卸载 A 级联摘除子会话 A，守住 ActiveRepos(Sub) ⊆ ActiveRepos(Parent)。
func TestPlan0009EndToEndSubSessionAndScopeDelegation(t *testing.T) {
	homeDir := t.TempDir()
	t.Setenv("HOME", homeDir)

	cfgMgr, err := config.NewManager(config.WithHomeDir(homeDir), config.WithMachineID("e2e-0009"))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	store, err := storage.Open(cfgMgr.Paths().DatabaseFile)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = store.Close() }()

	repoA := filepath.Join(homeDir, "repos", "repo-a")
	repoB := filepath.Join(homeDir, "repos", "repo-b")
	repoC := filepath.Join(homeDir, "repos", "repo-c")
	initCommittedGitRepo(t, repoA)
	initCommittedGitRepo(t, repoB)
	initCommittedGitRepo(t, repoC)

	harnessProv := newSubSessionE2EHarnessProvider()
	wsMgr := workspace.NewManager(workspace.WithDaemonDir(cfgMgr.Paths().DaemonDir))
	sockDir, err := os.MkdirTemp("/tmp", "vd9-")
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
		DaemonVersion:         "0.1.0-e2e-0009",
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

	// 1. 登记 RepoA、RepoB、RepoC；创建父项目挂载 [A, B] 与顶层父会话 + 无关第三方会话。
	regA, err := projClient.RegisterRepo(ctx, &corev1.RegisterRepoRequest{DisplayName: "Repo A", OriginRootPath: repoA})
	if err != nil {
		t.Fatalf("RegisterRepo A: %v", err)
	}
	regB, err := projClient.RegisterRepo(ctx, &corev1.RegisterRepoRequest{DisplayName: "Repo B", OriginRootPath: repoB})
	if err != nil {
		t.Fatalf("RegisterRepo B: %v", err)
	}
	regC, err := projClient.RegisterRepo(ctx, &corev1.RegisterRepoRequest{DisplayName: "Repo C", OriginRootPath: repoC})
	if err != nil {
		t.Fatalf("RegisterRepo C: %v", err)
	}
	repoAID := regA.GetRepo().GetRepoId()
	repoBID := regB.GetRepo().GetRepoId()
	repoCID := regC.GetRepo().GetRepoId()

	parentProjResp, err := projClient.CreateProject(ctx, &corev1.CreateProjectRequest{
		DisplayName:    "Parent Project",
		InitialRepoIds: []string{repoAID, repoBID},
	})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	parentProjID := parentProjResp.GetProject().GetProjectId()

	parentSessResp, err := sessClient.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
		ProjectId:   parentProjID,
		Title:       "Top-Level Parent",
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	parentID := parentSessResp.GetSession().GetSessionId()

	bystanderResp, err := sessClient.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
		Title:       "Unrelated Bystander",
	})
	if err != nil {
		t.Fatalf("CreateSession bystander: %v", err)
	}
	bystanderID := bystanderResp.GetSession().GetSessionId()

	parentOpts, ok := harnessProv.OptionsFor(parentID)
	if !ok || parentOpts.MCPBridge == nil || parentOpts.MCPBridge.Token == "" {
		t.Fatalf("expected parent MCPBridge token")
	}
	parentToken := parentOpts.MCPBridge.Token

	// 2. 顶层会话 MCP tools/list 可见 spawn_subsession 等 4 个编排工具。
	code, parentToolsResp := postMCPJSONRPC(t, endpoint, parentToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	parentToolsRaw, _ := json.Marshal(parentToolsResp)
	if code != http.StatusOK || !strings.Contains(string(parentToolsRaw), "spawn_subsession") {
		t.Fatalf("expected spawn_subsession in parent tools/list, status=%d body=%s", code, string(parentToolsRaw))
	}

	// 3. 经 MCP Bridge 派生默认 0 挂载 SubSession。
	code, spawnResp := postMCPJSONRPC(t, endpoint, parentToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "spawn_subsession",
			"arguments": map[string]any{
				"title":  "Sub Explorer",
				"prompt": "Explore isolated scope",
			},
		},
	})
	spawnRaw, _ := json.Marshal(spawnResp)
	if code != http.StatusOK || strings.Contains(string(spawnRaw), `"isError":true`) {
		t.Fatalf("spawn_subsession failed: status=%d body=%s", code, string(spawnRaw))
	}

	// 验证 ListSessions 默认不返回 SubSession，但按 parent_session_id 可查到。
	topList, err := sessClient.ListSessions(ctx, &corev1.ListSessionsRequest{})
	if err != nil {
		t.Fatalf("ListSessions default: %v", err)
	}
	for _, s := range topList.GetSessions() {
		if s.GetParentSessionId() != "" || s.GetSubsessionDepth() > 0 {
			t.Fatalf("default ListSessions must not return SubSession: %+v", s)
		}
	}
	childList, err := sessClient.ListSessions(ctx, &corev1.ListSessionsRequest{ParentSessionId: parentID})
	if err != nil || len(childList.GetSessions()) != 1 {
		t.Fatalf("ListSessions(parent) expected 1 child, got len=%d err=%v", len(childList.GetSessions()), err)
	}
	sub := childList.GetSessions()[0]
	subID := sub.GetSessionId()
	subProjID := sub.GetProjectId()
	if sub.GetSubsessionDepth() != 1 || sub.GetParentSessionId() != parentID {
		t.Fatalf("unexpected subsession metadata: %+v", sub)
	}
	if subProjID == "" || subProjID == parentProjID {
		t.Fatalf("SubSession must have its own independent project_id, got %q (parent=%q)", subProjID, parentProjID)
	}
	subProjDetails, err := projClient.GetProject(ctx, &corev1.GetProjectRequest{ProjectId: subProjID})
	if err != nil {
		t.Fatalf("GetProject sub: %v", err)
	}
	if subProjDetails.GetProject().GetLayoutMode() != contracts.ProjectLayoutEmpty || len(subProjDetails.GetProject().GetMounts()) != 0 {
		t.Fatalf("expected default 0-mount empty sub project, got %+v", subProjDetails.GetProject())
	}

	// 4. 验证 SubSession 单层限制（MCPToolFilter 隐藏+阻断 spawn_subsession + CreateSession 返回 FailedPrecondition）。
	subOpts, ok := harnessProv.OptionsFor(subID)
	if !ok || subOpts.MCPBridge == nil || subOpts.MCPBridge.Token == "" {
		t.Fatalf("expected subsession MCPBridge token")
	}
	subToken := subOpts.MCPBridge.Token

	_, subToolsResp := postMCPJSONRPC(t, endpoint, subToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/list",
	})
	subToolsRaw, _ := json.Marshal(subToolsResp)
	if strings.Contains(string(subToolsRaw), "spawn_subsession") {
		t.Fatalf("SECURITY VIOLATION: spawn_subsession must be hidden from SubSession: %s", string(subToolsRaw))
	}
	_, nestedSpawnResp := postMCPJSONRPC(t, endpoint, subToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "spawn_subsession",
			"arguments": map[string]any{"title": "Illegal Grandchild", "prompt": "nope"},
		},
	})
	nestedSpawnRaw, _ := json.Marshal(nestedSpawnResp)
	if !strings.Contains(string(nestedSpawnRaw), `"error"`) && !strings.Contains(string(nestedSpawnRaw), `"isError":true`) {
		t.Fatalf("expected nested spawn_subsession blocked, got %s", string(nestedSpawnRaw))
	}
	if _, err := sessClient.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_ACP,
		ParentSessionId: subID,
		Title:           "Illegal Depth 2",
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for depth>=2 CreateSession, got %v", err)
	}

	// 5. 范围内默许：attach RepoA 与 switch_worktree(create_branch) 零审批直通！
	_, attachAResp := postMCPJSONRPC(t, endpoint, subToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "request_project_mount",
			"arguments": map[string]any{
				"action":  "attach",
				"repo_id": repoAID,
				"reason":  "Need Repo A inside parent scope",
			},
		},
	})
	attachARaw, _ := json.Marshal(attachAResp)
	if strings.Contains(string(attachARaw), `"isError":true`) {
		t.Fatalf("expected in-scope attach RepoA auto-allowed, got %s", string(attachARaw))
	}
	subProjAfterA, err := projClient.GetProject(ctx, &corev1.GetProjectRequest{ProjectId: subProjID})
	if err != nil || len(subProjAfterA.GetProject().GetMounts()) != 1 {
		t.Fatalf("expected 1 mount on sub after auto-allow attach A, got %+v err=%v", subProjAfterA, err)
	}
	subMountAID := subProjAfterA.GetProject().GetMounts()[0].GetMountId()

	_, wtResp := postMCPJSONRPC(t, endpoint, subToken, map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "request_project_mount",
			"arguments": map[string]any{
				"action":        "switch_worktree",
				"mount_id":      subMountAID,
				"create_branch": "verdor/sub-e2e-a",
				"reason":        "Isolate sub edits on Repo A",
			},
		},
	})
	wtRaw, _ := json.Marshal(wtResp)
	if strings.Contains(string(wtRaw), `"isError":true`) {
		t.Fatalf("expected in-scope isolated worktree auto-allowed, got %s", string(wtRaw))
	}
	subProjAfterWT, err := projClient.GetProject(ctx, &corev1.GetProjectRequest{ProjectId: subProjID})
	if err != nil || !subProjAfterWT.GetProject().GetMounts()[0].GetIsWorktree() {
		t.Fatalf("expected sub mount A switched to isolated worktree, got %+v err=%v", subProjAfterWT, err)
	}

	// 6. 越界申请 RepoC：先验证无关第三会话裁决被拒 + 父拒绝零改动，再验证父批准后父子同开！
	waitForParentApproval := func() *corev1.PendingApproval {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			snap, err := sessClient.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: parentID})
			if err == nil {
				for _, ap := range snap.GetPendingApprovals() {
					if ap.GetOriginSessionId() == subID && ap.GetExpandsParentScope() {
						return ap
					}
				}
			}
			time.Sleep(40 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for subsession out-of-scope approval on parent snapshot")
		return nil
	}

	// 6a. 拒绝分支
	denyDone := make(chan map[string]any, 1)
	go func() {
		_, r := postMCPJSONRPC(t, endpoint, subToken, map[string]any{
			"jsonrpc": "2.0",
			"id":      7,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "request_project_mount",
				"arguments": map[string]any{
					"action":  "attach",
					"repo_id": repoCID,
					"reason":  "Need Repo C (will be denied)",
				},
			},
		})
		denyDone <- r
	}()
	apDeny := waitForParentApproval()
	// 无关第三方会话不能提前消费该审批！
	if _, err := sessClient.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: bystanderID,
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: apDeny.GetApprovalId(),
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err == nil {
		t.Fatalf("SECURITY VIOLATION: bystander session must not resolve child's approval")
	}
	// 父会话拒绝
	if _, err := sessClient.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: parentID,
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: apDeny.GetApprovalId(),
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
			},
		},
	}); err != nil {
		t.Fatalf("parent deny approval: %v", err)
	}
	<-denyDone
	parentAfterDeny, _ := projClient.GetProject(ctx, &corev1.GetProjectRequest{ProjectId: parentProjID})
	if len(parentAfterDeny.GetProject().GetMounts()) != 2 {
		t.Fatalf("denied mount must leave parent untouched (2 mounts), got %d", len(parentAfterDeny.GetProject().GetMounts()))
	}

	// 6b. 允许分支 → 父子同开 RepoC！
	allowDone := make(chan map[string]any, 1)
	go func() {
		_, r := postMCPJSONRPC(t, endpoint, subToken, map[string]any{
			"jsonrpc": "2.0",
			"id":      8,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "request_project_mount",
				"arguments": map[string]any{
					"action":  "attach",
					"repo_id": repoCID,
					"reason":  "Need Repo C (will be approved)",
				},
			},
		})
		allowDone <- r
	}()
	apAllow := waitForParentApproval()
	if _, err := sessClient.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: parentID,
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: apAllow.GetApprovalId(),
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("parent allow approval: %v", err)
	}
	allowResp := <-allowDone
	allowRaw, _ := json.Marshal(allowResp)
	if strings.Contains(string(allowRaw), `"isError":true`) {
		t.Fatalf("expected approved sync-expand RepoC to succeed, got %s", string(allowRaw))
	}

	hasRepo := func(projID, repoID string) bool {
		p, err := projClient.GetProject(ctx, &corev1.GetProjectRequest{ProjectId: projID})
		if err != nil {
			return false
		}
		for _, m := range p.GetProject().GetMounts() {
			if m.GetRepoId() == repoID && m.GetStatus() == contracts.MountStatusActive {
				return true
			}
		}
		return false
	}
	if !hasRepo(parentProjID, repoCID) || !hasRepo(subProjID, repoCID) {
		t.Fatalf("expected RepoC mounted on BOTH parent and sub after approval")
	}

	// 7. 父卸载 RepoA → 级联摘除子会话的 RepoA（守住 ActiveRepos(Sub) ⊆ ActiveRepos(Parent)）！
	parentNow, err := projClient.GetProject(ctx, &corev1.GetProjectRequest{ProjectId: parentProjID})
	if err != nil {
		t.Fatalf("GetProject parent: %v", err)
	}
	var parentMountAID string
	for _, m := range parentNow.GetProject().GetMounts() {
		if m.GetRepoId() == repoAID {
			parentMountAID = m.GetMountId()
		}
	}
	if parentMountAID == "" {
		t.Fatalf("expected parent mount for RepoA")
	}
	// 7a. 子会话存在活跃写入 Turn 时，父未传 force 卸载 RepoA 必须被写锁拦截（FailedPrecondition）且父子零变动！
	if _, err := projClient.DetachProjectMount(ctx, &corev1.DetachProjectMountRequest{
		ProjectId: parentProjID,
		MountId:   parentMountAID,
		Force:     false,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when detaching RepoA while subsession turn is active, got %v", err)
	}
	if !hasRepo(parentProjID, repoAID) || !hasRepo(subProjID, repoAID) {
		t.Fatalf("blocked detach must leave both parent and sub RepoA intact")
	}

	// 7b. 显式传 force=true 强制卸载 RepoA → 级联摘除子会话的 RepoA（守住 ActiveRepos(Sub) ⊆ ActiveRepos(Parent)）！
	if _, err := projClient.DetachProjectMount(ctx, &corev1.DetachProjectMountRequest{
		ProjectId: parentProjID,
		MountId:   parentMountAID,
		Force:     true,
	}); err != nil {
		t.Fatalf("DetachProjectMount(force=true) parent RepoA: %v", err)
	}
	if hasRepo(parentProjID, repoAID) || hasRepo(subProjID, repoAID) {
		t.Fatalf("expected parent detach RepoA to cascade detach from subsession as well")
	}
}
