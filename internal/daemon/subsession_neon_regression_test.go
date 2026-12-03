//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// Neon 回归测试夹具（真实 SQLite + 真实 ProjectManager + 真实 ScopeArbiter + DaemonCorePool）
// ==============================

type neonRegressionEnv struct {
	t        *testing.T
	ctx      context.Context
	tmpDir   string
	reposDir string
	store    *storage.SQLiteStore
	ws       *neonStubWorkspaceManager
	pm       *project.Manager
	arbiter  *project.ScopeArbiter
	pool     *DaemonCorePool
	projSrv  *ProjectServer
	harnesses *neonStubHarnessProvider

	repoADir string
	repoBDir string
	repoCDir string
	repoA    *contracts.RegisteredRepoRecord
	repoB    *contracts.RegisteredRepoRecord
	repoC    *contracts.RegisteredRepoRecord
}

type neonStubWorkspaceManager struct {
	contracts.WorkspaceManager
	mu             sync.Mutex
	removedPaths   []string
	failRemovePath string
	worktreesRoot  string
}

func (w *neonStubWorkspaceManager) ValidateRoot(_ context.Context, path string) (string, error) {
	return filepath.Clean(path), nil
}
func (w *neonStubWorkspaceManager) IsDirty(_ context.Context, _ string) (bool, error) {
	return false, nil
}
func (w *neonStubWorkspaceManager) ListWorktrees(_ context.Context, _ string) ([]*corev1.WorktreeInfo, error) {
	return nil, nil
}
func (w *neonStubWorkspaceManager) CreateWorktree(_ context.Context, repoRoot, branch, baseRef, targetPath string) (*corev1.WorktreeInfo, error) {
	dst := strings.TrimSpace(targetPath)
	if dst == "" {
		safeName := strings.ReplaceAll(branch, "/", "-")
		dst = filepath.Join(w.worktreesRoot, fmt.Sprintf("%s-%d", safeName, time.Now().UnixNano()))
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return nil, err
	}
	args := []string{"-C", repoRoot, "worktree", "add", "-b", branch, dst}
	if strings.TrimSpace(baseRef) != "" {
		args = append(args, baseRef)
	}
	cmd := exec.Command("git", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("git worktree add failed: %v: %s", err, string(out))
	}
	return &corev1.WorktreeInfo{Path: dst, Branch: branch}, nil
}
func (w *neonStubWorkspaceManager) RemoveWorktree(_ context.Context, _ string, worktreePath string, _ bool) error {
	w.mu.Lock()
	w.removedPaths = append(w.removedPaths, worktreePath)
	failPath := w.failRemovePath
	w.mu.Unlock()
	if failPath != "" && sameCleanPath(failPath, worktreePath) {
		return errors.New("injected remove worktree failure")
	}
	return os.RemoveAll(worktreePath)
}

type neonStubHarnessProvider struct {
	mu       sync.Mutex
	sessions map[string]*mockHarnessSession
	onStart  func(sessionID string, in contracts.TurnInput, emit func(contracts.CanonicalEvent))
}

func newNeonStubHarnessProvider() *neonStubHarnessProvider {
	return &neonStubHarnessProvider{
		sessions: make(map[string]*mockHarnessSession),
	}
}

func (p *neonStubHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:         corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Id:           "bamboo",
		DisplayName:  "Bamboo",
		Available:    true,
		Capabilities: &corev1.HarnessCapabilities{SupportsStreaming: true, SupportsFollowUp: true},
	}}, nil
}

func (p *neonStubHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	sess := newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
		SupportsStreaming: true,
		SupportsFollowUp:  true,
	})
	sid := opts.SessionID
	sess.onStartTurn = func(_ context.Context, in contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
		p.mu.Lock()
		cb := p.onStart
		p.mu.Unlock()
		if cb != nil {
			cb(sid, in, emit)
		}
	}
	p.mu.Lock()
	p.sessions[sid] = sess
	p.mu.Unlock()
	return sess, nil
}

func initNeonGitRepo(t *testing.T, dir, filename, content string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.email", "neon@verdor.test")
	runGit("config", "user.name", "NeonTest")
	if err := os.WriteFile(filepath.Join(dir, filename), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "init")
	return dir
}

func newNeonRegressionEnv(t *testing.T, maxSubSessions int) *neonRegressionEnv {
	t.Helper()
	ctx := context.Background()
	tmpDir := t.TempDir()
	verdorRoot := filepath.Join(tmpDir, "verdor-home")
	daemonDir := filepath.Join(verdorRoot, "daemon")
	projectsDir := filepath.Join(daemonDir, "p")
	worktreesRoot := filepath.Join(tmpDir, "worktrees")
	reposDir := filepath.Join(tmpDir, "repos")

	dbPath := filepath.Join(daemonDir, "database.sqlite3")
	paths := contracts.Paths{
		RootDir:     verdorRoot,
		DaemonDir:   daemonDir,
		ProjectsDir: projectsDir,
	}
	if err := os.MkdirAll(daemonDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(worktreesRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	ws := &neonStubWorkspaceManager{worktreesRoot: worktreesRoot}
	pm := project.NewManager(store, paths, ws)
	arbiter := project.NewScopeArbiter(pm, store)
	harnesses := newNeonStubHarnessProvider()
	noticeBus := NewNoticeBus("epoch-neon-reg", 30*time.Second)

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:                   store,
		Workspace:               ws,
		Projects:                pm,
		ScopeArbiter:            arbiter,
		MaxSubSessionsPerParent: maxSubSessions,
		Harnesses:               harnesses,
		NoticeBus:               noticeBus,
		DaemonEpoch:             "epoch-neon-reg",
		HeartbeatInterval:       30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	projSrv := NewProjectServer(pm, noticeBus, pool)

	repoADir := initNeonGitRepo(t, filepath.Join(reposDir, "RepoA"), "a.txt", "repo-a\n")
	repoBDir := initNeonGitRepo(t, filepath.Join(reposDir, "RepoB"), "b.txt", "repo-b\n")
	repoCDir := initNeonGitRepo(t, filepath.Join(reposDir, "RepoC"), "c.txt", "repo-c\n")

	repoA, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoADir, DisplayName: "RepoA"})
	if err != nil {
		t.Fatal(err)
	}
	repoB, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoBDir, DisplayName: "RepoB"})
	if err != nil {
		t.Fatal(err)
	}
	repoC, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoCDir, DisplayName: "RepoC"})
	if err != nil {
		t.Fatal(err)
	}

	return &neonRegressionEnv{
		t:         t,
		ctx:       ctx,
		tmpDir:    tmpDir,
		reposDir:  reposDir,
		store:     store,
		ws:        ws,
		pm:        pm,
		arbiter:   arbiter,
		pool:      pool,
		projSrv:   projSrv,
		harnesses: harnesses,
		repoADir:  repoADir,
		repoBDir:  repoBDir,
		repoCDir:  repoCDir,
		repoA:     repoA,
		repoB:     repoB,
		repoC:     repoC,
	}
}

// ==============================
// P0-1 & P1-4：删除子会话绝不误删父 Worktree，且自动单层清理专属子项目投影目录
// ==============================

func TestNeonRegression_DeleteSubSessionNeverDeletesParentWorktree(t *testing.T) {
	env := newNeonRegressionEnv(t, 8)

	// 1. 创建父项目挂载 RepoA，并将父挂载切到一个真实父 Worktree。
	parentProj, err := env.pm.CreateProject(env.ctx, "ParentWTProj", []string{env.repoA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	_, parentMountWT, err := env.pm.SwitchMountWorktree(env.ctx, contracts.SwitchMountWorktreeInput{
		ProjectID:    parentProj.Project.ProjectID,
		MountID:      parentProj.Mounts[0].MountID,
		CreateBranch: "feat/parent-worktree",
		Force:        true,
	})
	if err != nil {
		t.Fatalf("switch parent mount to worktree: %v", err)
	}
	parentWTPath := parentMountWT.ActiveTargetPath

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:     "ParentOnWT",
		ProjectId: parentProj.Project.ProjectID,
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	// 2. 派生子会话挂载 RepoA（继承父当前活跃 Worktree 软链目标）。
	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "ChildInheritsParentWT",
		ParentSessionId: parentID,
		RepoIds:         []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession sub: %v", err)
	}
	subID := subResp.GetSession().GetSessionId()
	subProjID := subResp.GetSession().GetProjectId()
	subProjDetails, err := env.pm.GetProject(env.ctx, subProjID)
	if err != nil {
		t.Fatal(err)
	}
	subProjDir := subProjDetails.Project.ProjectionDir

	// 校验数据库子会话记录绝未将借用的父 Worktree 写入 WorktreePath。
	subRec, err := env.store.GetSession(env.ctx, subID)
	if err != nil {
		t.Fatal(err)
	}
	if subRec.WorktreePath != "" {
		t.Fatalf("subsession inheriting parent worktree must have empty WorktreePath, got %q", subRec.WorktreePath)
	}

	// 即使恶意/历史脏数据把父 WorktreePath 写入了子会话记录，DeleteSession 二次核验也绝不删父物理目录。
	subRec.WorktreePath = parentWTPath
	subRec.WorktreeBranch = "feat/parent-worktree"
	if err := env.store.UpdateSessionMeta(env.ctx, subRec); err != nil {
		t.Fatal(err)
	}

	delResp, err := env.pool.DeleteSession(env.ctx, &corev1.DeleteSessionRequest{
		SessionId:       subID,
		CleanupWorktree: true,
	})
	if err != nil {
		t.Fatalf("DeleteSession(sub, CleanupWorktree=true) failed: %v", err)
	}
	if delResp.GetWorktreeRemoved() {
		t.Fatalf("expected WorktreeRemoved=false when worktree is owned/shared by parent")
	}
	if _, statErr := os.Stat(filepath.Join(parentWTPath, "a.txt")); statErr != nil {
		t.Fatalf("parent physical worktree was damaged or deleted: %v", statErr)
	}
	// 同时验证 P1-4：子会话专属投影目录已被安全单层清理，源仓与父 Worktree 完好无损。
	if _, statErr := os.Stat(subProjDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected owned subsession projection dir %q cleaned up, stat err=%v", subProjDir, statErr)
	}
	if _, statErr := os.Stat(filepath.Join(env.repoADir, "a.txt")); statErr != nil {
		t.Fatalf("origin repo damaged: %v", statErr)
	}
}

// ==============================
// P0-3：直接调用 ProjectService.AttachProjectMount RPC 强制走子作用域仲裁
// ==============================

func TestNeonRegression_AttachProjectMountRPCEnforcesSubSessionScopeArbiter(t *testing.T) {
	env := newNeonRegressionEnv(t, 8)

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "ParentRPC",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "SubRPC",
		ParentSessionId: parentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	subProjID := subResp.GetSession().GetProjectId()

	// 1. 未登记 repo_id：直接调 AttachProjectMount RPC 必须返回 PermissionDenied。
	if _, err := env.projSrv.AttachProjectMount(env.ctx, &corev1.AttachProjectMountRequest{
		ProjectId: subProjID,
		RepoId:    "repo-forged-unregistered",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for unregistered repo via RPC on subproject, got %v", err)
	}

	// 2. 父范围内 repoA：正常挂载到子项目。
	if _, err := env.projSrv.AttachProjectMount(env.ctx, &corev1.AttachProjectMountRequest{
		ProjectId: subProjID,
		RepoId:    env.repoA.RepoID,
	}); err != nil {
		t.Fatalf("AttachProjectMount RPC in-scope repoA failed: %v", err)
	}

	// 3. 越界已登记 repoC（父尚未挂载）：显式用户 RPC 必须走 ExecuteSyncExpand「先父后子」同步开启，绝不破坏 Sub ⊆ Parent。
	if _, err := env.projSrv.AttachProjectMount(env.ctx, &corev1.AttachProjectMountRequest{
		ProjectId: subProjID,
		RepoId:    env.repoC.RepoID,
	}); err != nil {
		t.Fatalf("AttachProjectMount RPC out-of-scope repoC failed: %v", err)
	}

	parentDetails, err := env.pm.GetProject(env.ctx, parentProjID)
	if err != nil {
		t.Fatal(err)
	}
	subDetails, err := env.pm.GetProject(env.ctx, subProjID)
	if err != nil {
		t.Fatal(err)
	}
	hasRepo := func(d *contracts.ProjectDetails, repoID string) bool {
		for _, m := range d.Mounts {
			if m != nil && m.Status != contracts.MountStatusDetached && m.RepoID == repoID {
				return true
			}
		}
		return false
	}
	if !hasRepo(parentDetails, env.repoC.RepoID) || !hasRepo(subDetails, env.repoC.RepoID) {
		t.Fatalf("expected RPC out-of-scope attach to sync-expand BOTH parent and sub (parent=%+v sub=%+v)", parentDetails.Mounts, subDetails.Mounts)
	}
}

// ==============================
// P0-8：DeleteProject 在父项目存在活跃子会话时拦截
// ==============================

func TestNeonRegression_DeleteProjectBlockedByActiveSubSessions(t *testing.T) {
	env := newNeonRegressionEnv(t, 8)

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "ParentDelProj",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "ActiveSubBlockingDelete",
		ParentSessionId: parentID,
		RepoIds:         []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	subID := subResp.GetSession().GetSessionId()

	// 活跃子会话存在时，DeleteProject（删除与归档）均必须返回 FailedPrecondition。
	if _, err := env.projSrv.DeleteProject(env.ctx, &corev1.DeleteProjectRequest{ProjectId: parentProjID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition deleting parent project with active subsession, got %v", err)
	}
	if _, err := env.projSrv.DeleteProject(env.ctx, &corev1.DeleteProjectRequest{ProjectId: parentProjID, ArchiveOnly: true}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition archiving parent project with active subsession, got %v", err)
	}

	// 中止子会话后即可归档/删除父项目。
	if _, err := env.pool.ExecuteCancelSubSessionTool(env.ctx, parentID, fmt.Sprintf(`{"subsession_id":%q}`, subID)); err != nil {
		t.Fatalf("cancel subsession: %v", err)
	}
	delResp, err := env.projSrv.DeleteProject(env.ctx, &corev1.DeleteProjectRequest{ProjectId: parentProjID, ArchiveOnly: true})
	if err != nil || !delResp.GetDeleted() {
		t.Fatalf("DeleteProject(archive) after cancelling subsession = (%+v, %v), want deleted=true", delResp, err)
	}
}

// ==============================
// P1-1 & P2-3：message_subsession 复活受并发上限约束；CreateSession 子会话拒绝混传 project_id/workspace_root
// ==============================

func TestNeonRegression_MessageSubSessionRevivalEnforcesQuotaAndCreateRejectsInvalidArgs(t *testing.T) {
	env := newNeonRegressionEnv(t, 2)

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "QuotaParent",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	// P2-3：子会话 CreateSession 混传 project_id 或 workspace_root 必须返回 InvalidArgument。
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		ParentSessionId: parentID,
		ProjectId:       parentProjID,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument when subsession CreateSession sets project_id, got %v", err)
	}
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		ParentSessionId: parentID,
		WorkspaceRoot:   env.repoADir,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument when subsession CreateSession sets workspace_root, got %v", err)
	}

	// P1-1：上限 2；建 sub1 和 sub2，中止 sub1 腾出 1 个名额，建 sub3 占满 2 个名额；
	// 此时尝试通过 message_subsession 复活终态 sub1 必须返回 ResourceExhausted！
	sub1Resp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{Title: "Sub1", ParentSessionId: parentID})
	if err != nil {
		t.Fatal(err)
	}
	sub1ID := sub1Resp.GetSession().GetSessionId()
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{Title: "Sub2", ParentSessionId: parentID}); err != nil {
		t.Fatal(err)
	}
	if _, err := env.pool.ExecuteCancelSubSessionTool(env.ctx, parentID, fmt.Sprintf(`{"subsession_id":%q}`, sub1ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{Title: "Sub3", ParentSessionId: parentID}); err != nil {
		t.Fatal(err)
	}

	_, reviveErr := env.pool.ExecuteMessageSubSessionTool(env.ctx, parentID, fmt.Sprintf(`{"subsession_id":%q,"message":"wake up"}`, sub1ID))
	if status.Code(reviveErr) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted when message_subsession revives cancelled sub at quota limit, got %v", reviveErr)
	}

	// 并发创建压测：即使 10 协程同时调用 CreateSession，也严格不超限。
	p2Resp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{Title: "RaceQuotaParent"})
	if err != nil {
		t.Fatal(err)
	}
	p2ID := p2Resp.GetSession().GetSessionId()
	const goroutines = 10
	startCh := make(chan struct{})
	var (
		wg        sync.WaitGroup
		succeeded atomic.Int32
		exhausted atomic.Int32
	)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			_, cErr := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
				Title:           fmt.Sprintf("RaceSub-%d", idx),
				ParentSessionId: p2ID,
			})
			if cErr == nil {
				succeeded.Add(1)
			} else if status.Code(cErr) == codes.ResourceExhausted {
				exhausted.Add(1)
			} else {
				t.Errorf("unexpected error in concurrent CreateSession: %v", cErr)
			}
		}(i)
	}
	close(startCh)
	wg.Wait()
	if succeeded.Load() != 2 || exhausted.Load() != goroutines-2 {
		t.Fatalf("concurrent CreateSession quota mismatch: succeeded=%d exhausted=%d", succeeded.Load(), exhausted.Load())
	}
}

// ==============================
// P1-4：多仓 spawn_subsession 中途失败按逆序原子回滚（删子会话、删专属子项目、仅摘除本次新建父挂载）
// ==============================

func TestNeonRegression_MultiRepoSpawnFailureRollsBackAtomically(t *testing.T) {
	env := newNeonRegressionEnv(t, 8)

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "MultiRepoParent",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	// 发起 spawn_subsession 同时请求两个越界仓 repoB 与 repoC。
	type spawnOut struct {
		out string
		err error
	}
	spawnCh := make(chan spawnOut, 1)
	argsJSON, _ := json.Marshal(map[string]any{
		"title":    "MultiRepoSub",
		"prompt":   "inspect B and C",
		"repo_ids": []string{env.repoB.RepoID, env.repoC.RepoID},
	})
	go func() {
		out, err := env.pool.ExecuteSpawnSubSessionTool(env.ctx, parentID, string(argsJSON))
		spawnCh <- spawnOut{out: out, err: err}
	}()

	// 等待父会话出现待审批记录。
	var approvalID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pendings, _ := env.store.ListPendingApprovals(env.ctx, parentID)
		if len(pendings) > 0 {
			approvalID = pendings[0].ApprovalID
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if approvalID == "" {
		t.Fatal("timed out waiting for spawn_subsession pending approval")
	}

	// 在批准前破坏 repoC 物理目录，使第一仓 repoB 成功而第二仓 repoC 在 ExecuteSyncExpand 失败！
	if err := os.RemoveAll(env.repoCDir); err != nil {
		t.Fatal(err)
	}

	// 批准审批，触发多仓扩权及中途失败逆序回滚。
	_, _ = env.pool.SendSessionCommand(withClient(env.ctx, "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "cmd-approve-multi-fail",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	})

	res := <-spawnCh
	if res.err == nil {
		t.Fatalf("expected multi-repo spawn to fail when repoC vanished, got output=%s", res.out)
	}

	// 校验逆序原子回滚结果：
	// 1. 无残留子会话；
	children, err := env.store.ListChildSessions(env.ctx, parentID)
	if err != nil || len(children) != 0 {
		t.Fatalf("expected 0 child sessions after rollback, got %+v (err=%v)", children, err)
	}
	// 2. 父项目仅保留原本已有的 repoA，本次新建的 repoB 已被补偿摘除；
	parentDetails, err := env.pm.GetProject(env.ctx, parentProjID)
	if err != nil {
		t.Fatal(err)
	}
	if len(parentDetails.Mounts) != 1 || parentDetails.Mounts[0].RepoID != env.repoA.RepoID {
		t.Fatalf("expected parent project to only retain original repoA after rollback, got %+v", parentDetails.Mounts)
	}
	// 3. 无残留专属子项目（总项目数应只剩 parentProjID 1 个）。
	allProjs, _, err := env.pm.ListProjects(env.ctx, false, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(allProjs) != 1 || allProjs[0].Project.ProjectID != parentProjID {
		t.Fatalf("expected owned subproject cleaned up on rollback, remaining projects=%d", len(allProjs))
	}
}

// ==============================
// P1-5 & P1-6：中止子会话同步清 SQLite 审批 & 同一 Turn 第二次审批正确切回 waiting_approval
// ==============================

func TestNeonRegression_InterruptAndCancelClearSQLiteApprovalsAndSecondApprovalInTurn(t *testing.T) {
	env := newNeonRegressionEnv(t, 8)

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "ApprovalLifecycleParent",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "ApprovalLifecycleSub",
		ParentSessionId: parentID,
		RepoIds:         []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	subID := subResp.GetSession().GetSessionId()

	// P1-6：同一 Turn 连续两次越界审批，第一次完成后状态回 running，第二次仍必须正确切回 waiting_approval！
	mountInputB := fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"first expand"}`, env.repoB.RepoID)
	rec1, ch1, err := env.pool.SubmitProjectMountApproval(env.ctx, subID, "tc-1", mountInputB)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval #1: %v", err)
	}
	if st, _ := env.pool.liveActorSubSessionState(subID); st != contracts.SubSessionStateWaitingApproval {
		t.Fatalf("after approval #1 state = %q, want waiting_approval", st)
	}

	// 批准第一次审批。
	if _, err := env.pool.SendSessionCommand(withClient(env.ctx, "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "cmd-apr-1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: rec1.ApprovalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("resolve approval #1: %v", err)
	}
	res1 := <-ch1
	if res1.Err != nil || !res1.Approved {
		t.Fatalf("approval #1 result = (%+v), want approved", res1)
	}
	if st, _ := env.pool.liveActorSubSessionState(subID); st != contracts.SubSessionStateRunning {
		t.Fatalf("after approval #1 resolved state = %q, want running", st)
	}

	// 同一 Turn 紧接着发起第二次越界审批（repoC）：状态必须再次切回 waiting_approval（修复 P1-6）。
	mountInputC := fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"second expand"}`, env.repoC.RepoID)
	rec2, ch2, err := env.pool.SubmitProjectMountApproval(env.ctx, subID, "tc-2", mountInputC)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval #2: %v", err)
	}
	if st, _ := env.pool.liveActorSubSessionState(subID); st != contracts.SubSessionStateWaitingApproval {
		t.Fatalf("after approval #2 state = %q, want waiting_approval (P1-6 regression)", st)
	}
	subRecDB, err := env.store.GetSession(env.ctx, subID)
	if err != nil || subRecDB.SubSessionState != contracts.SubSessionStateWaitingApproval {
		t.Fatalf("DB subsession_state after approval #2 = %q (err=%v), want waiting_approval", subRecDB.SubSessionState, err)
	}

	// P1-5：通过 Interrupt（Desktop 看板中止）中止子会话，必须同步将 SQLite 挂起审批标为 resolved(DENY) 并唤醒等待器。
	if _, err := env.pool.SendSessionCommand(withClient(env.ctx, "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "cmd-interrupt-sub",
		Command: &corev1.SendSessionCommandRequest_Interrupt{
			Interrupt: &corev1.InterruptCommand{Reason: "user clicked stop"},
		},
	}); err != nil {
		t.Fatalf("Interrupt subsession: %v", err)
	}

	// 等待器必须被取消唤醒且 SQLite 中不再存在 pending 审批。
	select {
	case r2 := <-ch2:
		if r2.Approved || r2.Err == nil {
			t.Fatalf("expected approval #2 canceled on Interrupt, got %+v", r2)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for approval #2 waiter cancellation")
	}

	remainingPending, err := env.store.ListPendingApprovals(env.ctx, subID)
	if err != nil || len(remainingPending) != 0 {
		t.Fatalf("expected 0 SQLite pending approvals after Interrupt, got %+v (err=%v)", remainingPending, err)
	}
	if st, _ := env.pool.liveActorSubSessionState(subID); st != contracts.SubSessionStateCancelled {
		t.Fatalf("expected subsession state cancelled after Interrupt, got %q", st)
	}

	// 即使后续再触发 restoreSubSessionRunningState，也绝不可把 cancelled 终态改回 running。
	env.pool.restoreSubSessionRunningState(subID, parentID, "ApprovalLifecycleSub")
	if st, _ := env.pool.liveActorSubSessionState(subID); st != contracts.SubSessionStateCancelled {
		t.Fatalf("restoreSubSessionRunningState must not overwrite cancelled state, got %q", st)
	}
	_ = rec2
}

// ==============================
// P1-7：父会话 WatchSession 握手快照与实时流推送直属子审批（含消卡）
// ==============================

func TestNeonRegression_ParentWatchSessionHandshakeAndLiveChildApprovals(t *testing.T) {
	env := newNeonRegressionEnv(t, 8)

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "WatchParent",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "WatchChild",
		ParentSessionId: parentID,
		RepoIds:         []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	subID := subResp.GetSession().GetSessionId()

	// 1. 先在子会话产生一条待审批项（repoB 越界），再连上父会话 WatchSession，验证握手帧 WatchAttached.PendingApprovals 包含子审批！
	mountInputB := fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"need repoB"}`, env.repoB.RepoID)
	rec1, _, err := env.pool.SubmitProjectMountApproval(env.ctx, subID, "tc-watch-1", mountInputB)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval #1: %v", err)
	}

	watchCtx, cancelWatch := context.WithCancel(withClient(env.ctx, "desktop", "parent-viewer"))
	defer cancelWatch()
	parentStream := newFakeSessionStream(watchCtx, false)
	go func() {
		_ = env.pool.WatchSession(&corev1.WatchSessionRequest{SessionId: parentID}, parentStream)
	}()

	// 接收父流握手帧 WatchAttached。
	var attached *corev1.WatchAttachedEvent
	select {
	case f := <-parentStream.recvCh:
		attached = f.GetWatchAttached()
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for parent WatchAttached frame")
	}
	if attached == nil {
		t.Fatal("expected WatchAttached frame first")
	}
	foundInHandshake := false
	for _, pa := range attached.GetPendingApprovals() {
		if pa.GetApprovalId() == rec1.ApprovalID && pa.GetOriginSessionId() == subID && pa.GetExpandsParentScope() && len(pa.GetSyncProjectIds()) == 2 {
			foundInHandshake = true
			break
		}
	}
	if !foundInHandshake {
		t.Fatalf("parent WatchAttached.PendingApprovals missing child approval %q: %+v", rec1.ApprovalID, attached.GetPendingApprovals())
	}

	// 2. 父流在线驻留期间，子会话产生第二条新审批（repoC 越界）：父流必须实时收到 ApprovalRequestedEvent！
	mountInputC := fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"need repoC live"}`, env.repoC.RepoID)
	rec2, _, err := env.pool.SubmitProjectMountApproval(env.ctx, subID, "tc-watch-2", mountInputC)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval #2: %v", err)
	}

	gotLiveReq := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !gotLiveReq {
		select {
		case f := <-parentStream.recvCh:
			if ar := f.GetApprovalRequested(); ar != nil && ar.GetApproval().GetApprovalId() == rec2.ApprovalID {
				ap := ar.GetApproval()
				if ap.GetOriginSessionId() != subID || !ap.GetExpandsParentScope() || len(ap.GetSyncProjectIds()) != 2 {
					t.Fatalf("live child ApprovalRequested missing metadata: %+v", ap)
				}
				gotLiveReq = true
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !gotLiveReq {
		t.Fatalf("parent live WatchSession did not receive real-time ApprovalRequested for child approval %q", rec2.ApprovalID)
	}

	// 3. 在子会话侧取消/中止该子会话：父流必须实时收到 ApprovalResolved 消卡帧！
	if _, err := env.pool.ExecuteCancelSubSessionTool(env.ctx, parentID, fmt.Sprintf(`{"subsession_id":%q,"reason":"done"}`, subID)); err != nil {
		t.Fatalf("cancel_subsession: %v", err)
	}

	resolvedIDs := make(map[string]bool)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (!resolvedIDs[rec1.ApprovalID] || !resolvedIDs[rec2.ApprovalID]) {
		select {
		case f := <-parentStream.recvCh:
			if ar := f.GetApprovalResolved(); ar != nil {
				resolvedIDs[ar.GetApprovalId()] = true
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	if !resolvedIDs[rec1.ApprovalID] || !resolvedIDs[rec2.ApprovalID] {
		t.Fatalf("parent live WatchSession did not receive ApprovalResolved for both child approvals: got=%v", resolvedIDs)
	}
}

// ==============================
// P2-2：无关的 0 挂载子会话活跃 Turn 不阻拦父卸载
// ==============================

func TestNeonRegression_UnrelatedEmptySubSessionTurnDoesNotBlockParentDetach(t *testing.T) {
	env := newNeonRegressionEnv(t, 8)

	// 让子会话的 Turn 一直保持运行态直到测试结束。
	turnStarted := make(chan struct{})
	releaseTurn := make(chan struct{})
	defer close(releaseTurn)
	env.harnesses.onStart = func(_ string, _ contracts.TurnInput, emit func(contracts.CanonicalEvent)) {
		select {
		case <-turnStarted:
		default:
			close(turnStarted)
		}
		<-releaseTurn
		emit(contracts.CanonicalEvent{
			Kind:       contracts.CanonicalEventTurnSettled,
			TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
		})
	}

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "DetachParent",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatal(err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()
	parentProj, err := env.pm.GetProject(env.ctx, parentProjID)
	if err != nil {
		t.Fatal(err)
	}
	parentMountID := parentProj.Mounts[0].MountID

	// 派生一个 0 挂载子会话并启动活跃 Turn。
	emptySubResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "EmptyRunningSub",
		ParentSessionId: parentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	emptySubID := emptySubResp.GetSession().GetSessionId()
	if _, err := env.pool.SendSessionCommand(withClient(env.ctx, "desktop", "c1"), &corev1.SendSessionCommandRequest{
		SessionId:   emptySubID,
		ClientCmdId: "cmd-empty-sub-turn",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "think without repo"},
		},
	}); err != nil {
		t.Fatalf("submit turn on empty subsession: %v", err)
	}
	<-turnStarted

	// 父会话在 force=false 下卸载 RepoA：无关的 0 挂载活跃子会话绝不可阻拦父卸载！
	details, _, _, err := env.pool.DetachProjectMountWithCascade(env.ctx, parentProjID, parentMountID, "", false)
	if err != nil {
		t.Fatalf("DetachProjectMountWithCascade(force=false) blocked by unrelated 0-mount subsession: %v", err)
	}
	if details == nil || len(details.Mounts) != 0 {
		t.Fatalf("expected parent mount detached cleanly, got %+v", details)
	}
}
