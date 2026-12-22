package daemon

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type batchMountTestEnv struct {
	root        string
	store       *storage.SQLiteStore
	ws          *workspace.Manager
	pm          *project.Manager
	arbiter     *project.ScopeArbiter
	bus         *NoticeBus
	pool        *DaemonCorePool
	repoA       *contracts.RegisteredRepoRecord
	repoB       *contracts.RegisteredRepoRecord
	repoC       *contracts.RegisteredRepoRecord
	preset      *contracts.WorkspacePresetRecord
	projDetails *contracts.ProjectDetails
	sessionID   string
}

func initBatchTestGitRepo(t *testing.T, dir, fileName, content string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_TERMINAL_PROMPT=0",
			"LC_ALL=C",
			"GIT_AUTHOR_NAME=Verdor Test",
			"GIT_AUTHOR_EMAIL=test@verdor.dev",
			"GIT_COMMITTER_NAME=Verdor Test",
			"GIT_COMMITTER_EMAIL=test@verdor.dev",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, fileName), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", fileName)
	runGit("commit", "-m", "initial commit")
	return dir
}

func newBatchMountTestEnv(t *testing.T) *batchMountTestEnv {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	homeDir := filepath.Join(root, "home")
	verdorRoot := filepath.Join(homeDir, ".verdor")
	daemonDir := filepath.Join(verdorRoot, "daemon")
	projectsDir := filepath.Join(daemonDir, "p")
	reposBase := filepath.Join(root, "repos")
	for _, dir := range []string{homeDir, verdorRoot, daemonDir, projectsDir, reposBase} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	paths := contracts.Paths{
		HomeDir:      homeDir,
		RootDir:      verdorRoot,
		DaemonDir:    daemonDir,
		DatabaseFile: filepath.Join(daemonDir, "database.sqlite3"),
		ProjectsDir:  projectsDir,
	}
	store, err := storage.Open(paths.DatabaseFile)
	if err != nil {
		t.Fatalf("storage.Open failed: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ws := workspace.NewManager()
	pm := project.NewManager(store, paths, ws)
	arbiter := project.NewScopeArbiter(pm, store)
	bus := NewNoticeBus("epoch-batch-mount-test", time.Hour)
	t.Cleanup(func() { bus.Close() })

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		NoticeBus: bus,
		Workspace: ws,
	}, WithProjectManager(pm), WithScopeArbiter(arbiter))
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	dirA := initBatchTestGitRepo(t, filepath.Join(reposBase, "AlphaSvc"), "a.txt", "alpha-main\n")
	dirB := initBatchTestGitRepo(t, filepath.Join(reposBase, "BetaWeb"), "b.txt", "beta-main\n")
	dirC := initBatchTestGitRepo(t, filepath.Join(reposBase, "GammaDocs"), "c.txt", "gamma-main\n")

	repoA, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dirA, DisplayName: "AlphaSvc", Tags: []string{"go"}})
	if err != nil {
		t.Fatalf("register AlphaSvc: %v", err)
	}
	repoB, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dirB, DisplayName: "BetaWeb", Tags: []string{"ts"}})
	if err != nil {
		t.Fatalf("register BetaWeb: %v", err)
	}
	repoC, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: dirC, DisplayName: "GammaDocs", Tags: []string{"docs"}})
	if err != nil {
		t.Fatalf("register GammaDocs: %v", err)
	}

	preset, err := pm.SaveWorkspacePreset(ctx, contracts.SaveWorkspacePresetInput{
		Name:    "CoreStack",
		RepoIDs: []string{repoA.RepoID, repoB.RepoID},
	})
	if err != nil {
		t.Fatalf("SaveWorkspacePreset: %v", err)
	}

	projDetails, err := pm.CreateProject(ctx, "Session Virtual Project", []string{repoA.RepoID})
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}

	now := time.Now().UnixMilli()
	sessionID := "sess-batch-mount-1"
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     sessionID,
		ProjectID:     projDetails.Project.ProjectID,
		WorkspaceRoot: projDetails.Project.ProjectionDir,
		Title:         "Batch Mount Test",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	return &batchMountTestEnv{
		root:        root,
		store:       store,
		ws:          ws,
		pm:          pm,
		arbiter:     arbiter,
		bus:         bus,
		pool:        pool,
		repoA:       repoA,
		repoB:       repoB,
		repoC:       repoC,
		preset:      preset,
		projDetails: projDetails,
		sessionID:   sessionID,
	}
}

func (e *batchMountTestEnv) approveMount(t *testing.T, approvalID string) {
	t.Helper()
	ctx := context.Background()
	if _, err := e.pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: e.sessionID,
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("SendSessionCommand(ResolveApproval) failed: %v", err)
	}
}

func (e *batchMountTestEnv) submitAndApprove(t *testing.T, inputJSON string) (map[string]any, string) {
	t.Helper()
	ctx := context.Background()
	rec, resCh, err := e.pool.SubmitProjectMountApproval(ctx, e.sessionID, "tc-"+t.Name(), inputJSON)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval failed: %v", err)
	}
	displayJSON := rec.InputJSON
	e.approveMount(t, rec.ApprovalID)
	res := <-resCh
	if res.Err != nil {
		t.Fatalf("approved mount result returned error: %v", res.Err)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(res.Output), &parsed); err != nil {
		t.Fatalf("unmarshal tool output failed: %v (raw=%s)", err, res.Output)
	}
	return parsed, displayJSON
}

func TestListRegisteredRepos_IncludesWorkspacesAndCurrentMountsWithoutHostPathLeak(t *testing.T) {
	ctx := context.Background()
	env := newBatchMountTestEnv(t)

	outJSON, err := env.pool.ExecuteListRegisteredReposTool(ctx, env.sessionID, `{}`)
	if err != nil {
		t.Fatalf("ExecuteListRegisteredReposTool failed: %v", err)
	}

	// 安全底线：严禁向模型泄露宿主机物理路径或内部 p/<hash> 投影路径。
	for _, forbidden := range []string{env.repoA.OriginRootPath, env.repoB.OriginRootPath, env.projDetails.Project.ProjectionDir} {
		if strings.Contains(outJSON, forbidden) {
			t.Fatalf("verdor_list_registered_repos leaked host path %q in %s", forbidden, outJSON)
		}
	}

	var payload struct {
		Total         int `json:"total"`
		Repos         []struct {
			RepoID     string `json:"repo_id"`
			Mounted    bool   `json:"mounted"`
			MountCount int    `json:"mount_count"`
		} `json:"repos"`
		CurrentMounts []struct {
			MountID    string `json:"mount_id"`
			RepoID     string `json:"repo_id"`
			MountAlias string `json:"mount_alias"`
		} `json:"current_mounts"`
		Workspaces []struct {
			WorkspaceID string   `json:"workspace_id"`
			Name        string   `json:"name"`
			RepoIDs     []string `json:"repo_ids"`
		} `json:"workspaces"`
	}
	if err := json.Unmarshal([]byte(outJSON), &payload); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if payload.Total != 3 || len(payload.CurrentMounts) != 1 || len(payload.Workspaces) != 1 {
		t.Fatalf("unexpected list payload: total=%d current_mounts=%d workspaces=%d", payload.Total, len(payload.CurrentMounts), len(payload.Workspaces))
	}
	if payload.Workspaces[0].WorkspaceID != env.preset.WorkspaceID || payload.Workspaces[0].Name != "CoreStack" {
		t.Fatalf("unexpected workspace entry: %+v", payload.Workspaces[0])
	}
}

func TestProjectMountTool_BatchAttachParallelWorktreesAndRollback(t *testing.T) {
	ctx := context.Background()
	env := newBatchMountTestEnv(t)

	// 1. batch_attach 混合场景：跳过已挂载主目录 AlphaSvc + 挂入主目录 BetaWeb + 同仓并列新建两个 Worktree。
	batchReq, _ := json.Marshal(map[string]any{
		"action": "batch_attach",
		"items": []map[string]any{
			{"repo_id": env.repoA.RepoID},                                             // 已有主目录 → 幂等跳过
			{"repo_id": env.repoB.RepoID},                                             // 新挂主目录
			{"repo_id": env.repoA.RepoID, "create_branch": "feat/parallel-one"},       // 与 AlphaSvc main 共存
			{"repo_id": env.repoA.RepoID, "create_branch": "feat/parallel-two"},       // 与 main + parallel-one 共存
		},
		"reason": "并行联调主干与两条特性分支",
	})
	out, displayJSON := env.submitAndApprove(t, string(batchReq))
	if int(out["added_count"].(float64)) != 3 {
		t.Fatalf("added_count = %v, want 3 (out=%v)", out["added_count"], out)
	}
	if !strings.Contains(displayJSON, `"skipped_existing_count":1`) {
		t.Fatalf("expected displayJSON to report skipped_existing_count=1, got %s", displayJSON)
	}

	details, err := env.pm.GetProject(ctx, env.projDetails.Project.ProjectID)
	if err != nil {
		t.Fatalf("GetProject: %v", err)
	}
	// 初始 AlphaSvc main + BetaWeb main + 2 parallel AlphaSvc worktrees = 4 active mounts。
	if len(details.Mounts) != 4 {
		t.Fatalf("expected 4 active mounts, got %d", len(details.Mounts))
	}

	// 2. 回滚验证：batch_attach 第 1 项成功建 Worktree，第 2 项非法 base_ref 失败 → 逆序回滚并清理新建 Worktree。
	rollbackReq, _ := json.Marshal(map[string]any{
		"action": "batch_attach",
		"items": []map[string]any{
			{"repo_id": env.repoC.RepoID, "create_branch": "feat/will-rollback"},
			{"repo_id": env.repoB.RepoID, "create_branch": "feat/fail-here", "base_ref": "refs/heads/nonexistent-ref"},
		},
		"reason": "验证中途失败原子回滚",
	})
	rec, resCh, err := env.pool.SubmitProjectMountApproval(ctx, env.sessionID, "tc-rollback", string(rollbackReq))
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval(rollback) failed: %v", err)
	}
	_, _ = env.pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: env.sessionID,
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: rec.ApprovalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	})
	res := <-resCh
	if res.Err == nil {
		t.Fatalf("expected batch_attach rollback failure, got nil err")
	}
	afterRollback, err := env.pm.GetProject(ctx, env.projDetails.Project.ProjectID)
	if err != nil {
		t.Fatalf("GetProject after rollback: %v", err)
	}
	if len(afterRollback.Mounts) != 4 {
		t.Fatalf("expected mounts to stay 4 after atomic rollback, got %d", len(afterRollback.Mounts))
	}
	wtListC, err := env.ws.ListWorktrees(ctx, env.repoC.OriginRootPath)
	if err != nil {
		t.Fatalf("ListWorktrees(repoC): %v", err)
	}
	for _, wt := range wtListC {
		if wt.GetBranch() == "feat/will-rollback" {
			t.Fatalf("expected rolled-back worktree feat/will-rollback to be removed, still found at %s", wt.GetPath())
		}
	}

	// 3. 安全底线：items[] 内严禁偷渡未登记路径字段。
	forbiddenReq := `{"action":"batch_attach","items":[{"repo_id":"` + env.repoC.RepoID + `","path":"/etc/passwd"}],"reason":"attack"}`
	if _, _, err := env.pool.SubmitProjectMountApproval(ctx, env.sessionID, "tc-attack", forbiddenReq); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for forbidden item path, got %v", err)
	}
}

func TestProjectMountTool_AttachAndDetachWorkspaceAndBatchDetach(t *testing.T) {
	ctx := context.Background()
	env := newBatchMountTestEnv(t)

	// 1. attach_workspace（默认仅挂缺失仓库 BetaWeb，幂等跳过已挂载的 AlphaSvc）。
	attachWSReq, _ := json.Marshal(map[string]any{
		"action":         "attach_workspace",
		"workspace_name": "CoreStack",
		"reason":         "挂载完整核心栈工作区",
	})
	out, _ := env.submitAndApprove(t, string(attachWSReq))
	if int(out["added_count"].(float64)) != 1 || out["workspace_id"] != env.preset.WorkspaceID {
		t.Fatalf("unexpected attach_workspace output: %v", out)
	}

	// 2. attach_workspace + create_branch：为工作区全体成员并行创建分支 worktree 与 main 共存。
	attachWSWTReq, _ := json.Marshal(map[string]any{
		"action":        "attach_workspace",
		"workspace_id":  env.preset.WorkspaceID,
		"create_branch": "feat/ws-parallel",
		"reason":        "在独立分支并行开发整套核心栈",
	})
	outWT, _ := env.submitAndApprove(t, string(attachWSWTReq))
	if int(outWT["added_count"].(float64)) != 2 {
		t.Fatalf("expected 2 parallel worktree mounts for CoreStack, got %v", outWT)
	}

	// 再额外挂入不在 CoreStack 预设内的 GammaDocs。
	attachCReq, _ := json.Marshal(map[string]any{
		"action":  "attach",
		"repo_id": env.repoC.RepoID,
		"reason":  "补充文档仓",
	})
	env.submitAndApprove(t, string(attachCReq))

	// 3. detach 按 repo_id 遇到同仓多挂载（AlphaSvc main + worktree）必须报歧义错，防止误卸。
	ambiguousDetach, _ := json.Marshal(map[string]any{
		"action":  "detach",
		"repo_id": env.repoA.RepoID,
		"reason":  "测试同仓多挂载歧义拦截",
	})
	if _, _, err := env.pool.SubmitProjectMountApproval(ctx, env.sessionID, "tc-ambig", string(ambiguousDetach)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for ambiguous repo_id detach, got %v", err)
	}

	// 4. detach_workspace（按预设卸载 CoreStack 全部相关挂载，同时保留 GammaDocs）。
	detachWSReq, _ := json.Marshal(map[string]any{
		"action":         "detach_workspace",
		"workspace_name": "CoreStack",
		"reason":         "卸出核心栈工作区",
	})
	outDetWS, _ := env.submitAndApprove(t, string(detachWSReq))
	if int(outDetWS["detached_count"].(float64)) != 4 {
		t.Fatalf("expected 4 CoreStack mounts detached (2 main + 2 worktree), got %v", outDetWS)
	}
	afterDetWS, err := env.pm.GetProject(ctx, env.projDetails.Project.ProjectID)
	if err != nil {
		t.Fatalf("GetProject: %v", err)
	}
	if len(afterDetWS.Mounts) != 1 || afterDetWS.Mounts[0].RepoID != env.repoC.RepoID {
		t.Fatalf("expected only GammaDocs to remain, got %+v", afterDetWS.Mounts)
	}

	// 5. detach_workspace(clear_all=true)：一键清空剩余挂载回到 empty。
	clearAllReq := `{"action":"detach_workspace","clear_all":true,"reason":"清空虚拟项目挂载"}`
	outClear, _ := env.submitAndApprove(t, clearAllReq)
	if outClear["clear_all"] != true || outClear["layout_mode"] != contracts.ProjectLayoutEmpty {
		t.Fatalf("expected clear_all=true and layout_mode=empty, got %v", outClear)
	}
}

func TestDetachProjectMountWithCascade_PreservesParentMainAndChildWhenDetachingExtraWorktree(t *testing.T) {
	ctx := context.Background()
	env := newBatchMountTestEnv(t)

	// 父项目已挂 AlphaSvc main，再并列挂一条 AlphaSvc worktree。
	_, wtMount, err := env.pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:    env.projDetails.Project.ProjectID,
		RepoID:       env.repoA.RepoID,
		CreateBranch: "feat/sub-cascade-guard",
	})
	if err != nil {
		t.Fatalf("attach extra worktree to parent: %v", err)
	}

	// 创建子项目及子会话，子项目也挂载 AlphaSvc。
	subProj, err := env.pm.CreateProject(ctx, "Child Project", []string{env.repoA.RepoID})
	if err != nil {
		t.Fatalf("create child project: %v", err)
	}
	now := time.Now().UnixMilli()
	if err := env.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sess-child-1",
		ParentSessionID: env.sessionID,
		SubSessionDepth: 1,
		ProjectID:       subProj.Project.ProjectID,
		WorkspaceRoot:   subProj.Project.ProjectionDir,
		Title:           "Child Session",
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs:   now,
		UpdatedUnixMs:   now,
	}); err != nil {
		t.Fatalf("CreateSession(child): %v", err)
	}

	// 1. 父卸载额外 worktree：父仍保留 AlphaSvc main，绝不能误删父 main 或级联摘除子会话挂载。
	parentAfterWT, _, cascaded, err := env.pool.DetachProjectMountWithCascade(
		ctx,
		env.projDetails.Project.ProjectID,
		wtMount.MountID,
		env.sessionID,
		false,
	)
	if err != nil {
		t.Fatalf("DetachProjectMountWithCascade(worktree) failed: %v", err)
	}
	if len(cascaded) != 0 {
		t.Fatalf("expected 0 cascaded children while parent still holds main mount, got %v", cascaded)
	}
	if len(parentAfterWT.Mounts) != 1 || parentAfterWT.Mounts[0].IsWorktree {
		t.Fatalf("expected parent main mount to remain intact, got %+v", parentAfterWT.Mounts)
	}
	subAfterWT, err := env.pm.GetProject(ctx, subProj.Project.ProjectID)
	if err != nil {
		t.Fatalf("GetProject(sub): %v", err)
	}
	if len(subAfterWT.Mounts) != 1 {
		t.Fatalf("expected child mount to remain intact, got %d", len(subAfterWT.Mounts))
	}

	// 2. 父卸载最后一个 AlphaSvc main 挂载：必须级联摘除子会话的 AlphaSvc 挂载，维护 Sub ⊆ Parent。
	mainMountID := parentAfterWT.Mounts[0].MountID
	_, _, cascadedFinal, err := env.pool.DetachProjectMountWithCascade(
		ctx,
		env.projDetails.Project.ProjectID,
		mainMountID,
		env.sessionID,
		false,
	)
	if err != nil {
		t.Fatalf("DetachProjectMountWithCascade(main) failed: %v", err)
	}
	if len(cascadedFinal) != 1 || cascadedFinal[0] != subProj.Project.ProjectID {
		t.Fatalf("expected child project %q to be cascaded, got %v", subProj.Project.ProjectID, cascadedFinal)
	}
	subAfterFinal, err := env.pm.GetProject(ctx, subProj.Project.ProjectID)
	if err != nil {
		t.Fatalf("GetProject(sub after final): %v", err)
	}
	if len(subAfterFinal.Mounts) != 0 {
		t.Fatalf("expected 0 active mounts on child after parent last mount detached, got %d", len(subAfterFinal.Mounts))
	}
}
