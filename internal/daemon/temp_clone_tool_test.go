package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/project"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc"
)

// ==============================
// 临时克隆与 Worktree 集成测试共享夹具（design/0105）
// ==============================

type trackingBucketHarnessProvider struct {
	mu               sync.Mutex
	openOpts         []contracts.OpenSessionOptions
	closedBuckets    []string
	closeHarnessCnt  atomic.Int32
	lastOpenedHandle *trackingCloseHarnessSession
}

var _ contracts.TempCloneBucketCloser = (*trackingBucketHarnessProvider)(nil)

type trackingCloseHarnessSession struct {
	*mockHarnessSession
	onClose func()
}

func (s *trackingCloseHarnessSession) Close(ctx context.Context) error {
	if s.onClose != nil {
		s.onClose()
	}
	return s.mockHarnessSession.Close(ctx)
}

func (p *trackingBucketHarnessProvider) ListHarnesses(context.Context, bool) ([]*corev1.HarnessInfo, error) {
	return []*corev1.HarnessInfo{{
		Kind:      corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Available: true,
	}}, nil
}

func (p *trackingBucketHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	p.mu.Lock()
	p.openOpts = append(p.openOpts, opts)
	p.mu.Unlock()
	sess := &trackingCloseHarnessSession{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{}),
		onClose: func() {
			p.closeHarnessCnt.Add(1)
		},
	}
	p.mu.Lock()
	p.lastOpenedHandle = sess
	p.mu.Unlock()
	return sess, nil
}

func (p *trackingBucketHarnessProvider) ForceCloseIsolatedTempCloneBucket(_ context.Context, projectID string) error {
	p.mu.Lock()
	p.closedBuckets = append(p.closedBuckets, projectID)
	p.mu.Unlock()
	return nil
}

func (p *trackingBucketHarnessProvider) recordedOpenOpts() []contracts.OpenSessionOptions {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]contracts.OpenSessionOptions(nil), p.openOpts...)
}

func (p *trackingBucketHarnessProvider) recordedClosedBuckets() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.closedBuckets...)
}

type trackingForceUnwatchWorkspace struct {
	contracts.WorkspaceManager
	contracts.TempCloneWorkspaceOps
	mu              sync.Mutex
	unwatchedTarget []string
}

func (w *trackingForceUnwatchWorkspace) ForceUnwatchRoot(targetPath string) error {
	w.mu.Lock()
	w.unwatchedTarget = append(w.unwatchedTarget, targetPath)
	w.mu.Unlock()
	if w.TempCloneWorkspaceOps != nil {
		return w.TempCloneWorkspaceOps.ForceUnwatchRoot(targetPath)
	}
	return nil
}

func (w *trackingForceUnwatchWorkspace) unwatchedTargets() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.unwatchedTarget...)
}

func runBridgeTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v (%s)", args, err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out))
}

func initBridgeTestRepo(t *testing.T, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	runBridgeTestGit(t, dir, "init", "-b", "main")
	runBridgeTestGit(t, dir, "config", "user.email", "test@verdor.dev")
	runBridgeTestGit(t, dir, "config", "user.name", "Verdor Test")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runBridgeTestGit(t, dir, "add", ".")
	runBridgeTestGit(t, dir, "commit", "-m", "initial")
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		return resolved
	}
	return dir
}

type tempCloneIntegrationEnv struct {
	root        string
	userDir     string
	store       *storage.SQLiteStore
	ws          *workspace.Manager
	pm          *project.Manager
	bus         *NoticeBus
	harnesses   *trackingBucketHarnessProvider
	pool        *DaemonCorePool
	projSrv     *ProjectServer
	sessSrv     *SessionServer
	remoteURL   string
	remoteSHA   string
	remoteDir   string
	mu          sync.Mutex
	notices     []*corev1.NoticeFrame
	cleanupFunc func()
}

func newTempCloneIntegrationEnv(t *testing.T) *tempCloneIntegrationEnv {
	t.Helper()
	root := t.TempDir()
	st, err := storage.Open(filepath.Join(root, "it.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &archiveTestConfig{dir: root}
	ws := workspace.NewManager(workspace.WithDaemonDir(root))
	pm := project.NewManager(st, cfg.Paths(), ws)
	bus := NewNoticeBus("epoch-tc", time.Hour)
	harnesses := &trackingBucketHarnessProvider{}

	env := &tempCloneIntegrationEnv{
		root:      root,
		userDir:   t.TempDir(),
		store:     st,
		ws:        ws,
		pm:        pm,
		bus:       bus,
		harnesses: harnesses,
	}
	bus.SetPublishHook(func(frame *corev1.NoticeFrame) {
		env.mu.Lock()
		env.notices = append(env.notices, frame)
		env.mu.Unlock()
	})

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     st,
		Config:    cfg,
		Projects:  pm,
		Workspace: ws,
		Harnesses: harnesses,
		NoticeBus: bus,
	})
	pm.SetMountHandleReleaseHook(pool.ReleaseProjectMountHandles)

	env.pool = pool
	env.projSrv = NewProjectServer(pm, bus, pool)
	env.sessSrv = NewSessionServer(pool)
	env.remoteURL, env.remoteSHA, env.remoteDir = startLocalGitHTTPRemote(t, filepath.Join(root, "git-http-bare"), "sample.git")

	env.cleanupFunc = func() {
		_ = pool.Close(context.Background())
		bus.Close()
		_ = st.Close()
	}
	t.Cleanup(env.cleanupFunc)
	return env
}

func startLocalGitHTTPRemote(t *testing.T, bareRoot, repoName string) (string, string, string) {
	t.Helper()
	execPathBytes, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Fatalf("git --exec-path: %v", err)
	}
	backendBin := filepath.Join(strings.TrimSpace(string(execPathBytes)), "git-http-backend")
	if runtime.GOOS == "windows" {
		if _, statErr := os.Stat(backendBin + ".exe"); statErr == nil {
			backendBin += ".exe"
		}
	}
	if _, statErr := os.Stat(backendBin); statErr != nil {
		t.Fatalf("git-http-backend missing at %s: %v", backendBin, statErr)
	}

	if err := os.MkdirAll(bareRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	srcWork := t.TempDir()
	runBridgeTestGit(t, srcWork, "init", "-b", "main")
	runBridgeTestGit(t, srcWork, "config", "user.email", "test@verdor.dev")
	runBridgeTestGit(t, srcWork, "config", "user.name", "Verdor Test")
	if err := os.WriteFile(filepath.Join(srcWork, "README.md"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runBridgeTestGit(t, srcWork, "add", ".")
	runBridgeTestGit(t, srcWork, "commit", "-m", "initial commit")
	headSHA := runBridgeTestGit(t, srcWork, "rev-parse", "HEAD")

	bareDir := filepath.Join(bareRoot, repoName)
	runBridgeTestGit(t, bareRoot, "clone", "--bare", srcWork, bareDir)
	runBridgeTestGit(t, bareDir, "config", "http.uploadpack", "true")
	runBridgeTestGit(t, bareDir, "config", "uploadpack.allowAnySHA1InWant", "true")
	runBridgeTestGit(t, bareDir, "config", "uploadpack.allowReachableSHA1InWant", "true")
	runBridgeTestGit(t, bareDir, "update-server-info")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(&cgi.Handler{
			Path: backendBin,
			Env: []string{
				"GIT_PROJECT_ROOT=" + bareRoot,
				"GIT_HTTP_EXPORT_ALL=1",
				"REMOTE_USER=verdor-test",
			},
		}).ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/" + repoName, headSHA, bareDir
}

type tempCloneCreateStream struct {
	grpc.ServerStream
	ctx    context.Context
	mu     sync.Mutex
	frames []*corev1.CreateSessionStreamFrame
}

func (s *tempCloneCreateStream) Context() context.Context { return s.ctx }

func (s *tempCloneCreateStream) Send(frame *corev1.CreateSessionStreamFrame) error {
	s.mu.Lock()
	s.frames = append(s.frames, frame)
	s.mu.Unlock()
	return nil
}

// ==============================
// AI 内置工具 request_project_mount 扩展校验
// ==============================

// TestRequestProjectMountTool_TempClone_ParentMount_And_DirtyDetachGuard 验证：
// 1. attach_temp_clone 携带明文 http:// 生成 insecure_transport=true 审批卡且 YOLO 模式下绝不自动放行；
// 2. 子会话禁止调用 attach_temp_clone（返回 ReasonProjectTempCloneSubSessionForbidden）；
// 3. 已挂载主项目上调用 attach(create_branch) 自动回填 parent_mount_id 与 parent_repo_mounted=true；
// 4. AI 发起卸载脏 temp_clone 被拒绝并返回 ReasonProjectTempCloneDirty。
func TestRequestProjectMountTool_TempClone_ParentMount_And_DirtyDetachGuard(t *testing.T) {
	ctx := t.Context()
	env := newTempCloneIntegrationEnv(t)

	repoDir := initBridgeTestRepo(t, filepath.Join(env.userDir, "ai-main-repo"))
	repo, err := env.pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "ai-main"})
	if err != nil {
		t.Fatal(err)
	}
	sessResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		RepoIds:     []string{repo.RepoID},
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "AIToolSess",
	})
	if err != nil {
		t.Fatal(err)
	}
	sessID := sessResp.GetSession().GetSessionId()
	projID := sessResp.GetSession().GetProjectId()
	proj, err := env.pm.GetProject(ctx, projID)
	if err != nil || len(proj.Mounts) != 1 {
		t.Fatalf("unexpected project mounts: %+v %v", proj, err)
	}
	mainMountID := proj.Mounts[0].MountID

	// 1. attach_temp_clone（明文 http://）：检查审批载荷 insecure_transport=true，且不在 YOLO 自动放行名单。
	rec, resCh, err := env.pool.SubmitProjectMountApproval(ctx, sessID, "tc-http", `{
		"action": "attach_temp_clone",
		"remote_url": "`+env.remoteURL+`",
		"mount_alias": "ai-cloned",
		"depth": 1,
		"reason": "Inspect upstream implementation"
	}`)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval(attach_temp_clone): %v", err)
	}
	var display map[string]any
	if err := json.Unmarshal([]byte(rec.InputJSON), &display); err != nil {
		t.Fatalf("unmarshal approval InputJSON: %v", err)
	}
	if insecureFlag, _ := display["insecure_transport"].(bool); !insecureFlag {
		t.Fatalf("expected insecure_transport=true in approval payload, got %v", display)
	}
	if yoloIDs := env.pool.externalApprovals.ListYOLOAutoApproveIDs(sessID); len(yoloIDs) != 0 {
		t.Fatalf("attach_temp_clone must NEVER be autoApproveOnYOLO, got %v", yoloIDs)
	}

	// 批准后验证克隆执行成功并返回 mount_kind=temp_clone。
	if _, err := env.pool.resolveExternalToolApproval(ctx, rec.ApprovalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}); err != nil {
		t.Fatalf("resolve attach_temp_clone approval: %v", err)
	}
	res := <-resCh
	if !res.Approved || res.Err != nil {
		t.Fatalf("attach_temp_clone result: %+v", res)
	}
	var outMap map[string]any
	if err := json.Unmarshal([]byte(res.Output), &outMap); err != nil {
		t.Fatal(err)
	}
	tempMountID, _ := outMap["mount_id"].(string)
	if tempMountID == "" || outMap["mount_kind"] != contracts.MountKindTempClone {
		t.Fatalf("unexpected attach_temp_clone output: %v", outMap)
	}
	if outMap["origin_root_path"] != "ai-cloned" || outMap["active_target_path"] != "ai-cloned" {
		t.Fatalf("expected attach_temp_clone output paths redacted to mount_alias, got origin=%q active=%q",
			outMap["origin_root_path"], outMap["active_target_path"])
	}
	if strings.Contains(res.Output, env.root) {
		t.Fatalf("attach_temp_clone tool output leaked daemon internal path: %s", res.Output)
	}
	var tempTarget string
	if projNow, gErr := env.pm.GetProject(ctx, projID); gErr == nil && projNow != nil {
		for _, m := range projNow.Mounts {
			if m != nil && m.MountID == tempMountID {
				tempTarget = m.ActiveTargetPath
				break
			}
		}
	}
	if tempTarget == "" {
		t.Fatalf("could not locate physical temp_clone target for mount %q", tempMountID)
	}

	// 2. 子会话禁止 attach_temp_clone。
	subProj, err := env.pm.CreateProject(ctx, "SubProj", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sub-sess-1",
		ParentSessionID: sessID,
		SubSessionDepth: 1,
		ProjectID:       subProj.Project.ProjectID,
		Title:           "Sub",
	}); err != nil {
		t.Fatal(err)
	}
	_, _, subErr := env.pool.SubmitProjectMountApproval(ctx, "sub-sess-1", "tc-sub", `{
		"action": "attach_temp_clone",
		"remote_url": "`+env.remoteURL+`",
		"reason": "subsession attempt"
	}`)
	subReason, _ := rpcerr.ExtractErrorReason(subErr)
	if subReason != contracts.ReasonProjectTempCloneSubSessionForbidden {
		t.Fatalf("subsession attach_temp_clone got (%v, reason=%q), want %s", subErr, subReason, contracts.ReasonProjectTempCloneSubSessionForbidden)
	}

	// 3. 已挂载主项目上调用 attach(create_branch) 回填 parent_mount_id 与 parent_repo_mounted=true。
	wtRec, _, err := env.pool.SubmitProjectMountApproval(ctx, sessID, "tc-wt", `{
		"action": "attach",
		"repo_id": "`+repo.RepoID+`",
		"create_branch": "feat/ai-wt",
		"reason": "Work in isolated branch"
	}`)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval(attach create_branch): %v", err)
	}
	var wtDisplay map[string]any
	if err := json.Unmarshal([]byte(wtRec.InputJSON), &wtDisplay); err != nil {
		t.Fatal(err)
	}
	if mounted, _ := wtDisplay["parent_repo_mounted"].(bool); !mounted || wtDisplay["parent_mount_id"] != mainMountID {
		t.Fatalf("expected parent_repo_mounted=true & parent_mount_id=%q, got %v", mainMountID, wtDisplay)
	}
	env.pool.externalApprovals.Remove(wtRec.ApprovalID)

	// 4. 写脏 temp_clone 后，AI 发起 detach 必须直接拒绝（ReasonProjectTempCloneDirty），绝不放行强删。
	if err := os.WriteFile(filepath.Join(tempTarget, "README.md"), []byte("dirty by ai\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, dirtyDetachErr := env.pool.SubmitProjectMountApproval(ctx, sessID, "tc-detach", `{
		"action": "detach",
		"mount_id": "`+tempMountID+`",
		"reason": "Cleanup temp clone"
	}`)
	dirtyReason, _ := rpcerr.ExtractErrorReason(dirtyDetachErr)
	if dirtyReason != contracts.ReasonProjectTempCloneDirty {
		t.Fatalf("AI detach dirty temp_clone got (%v, reason=%q), want %s", dirtyDetachErr, dirtyReason, contracts.ReasonProjectTempCloneDirty)
	}
}

// TestRequestProjectMountTool_TempCloneDetachRedactsInternalPaths 验证 Daemon NEW-05：
// request_project_mount(detach / batch_detach) 对 temp_clone 的审批摘要、审批载荷与工具返回输出
// 均彻底脱敏，绝不泄露 ~/.verdor/daemon/p/<hash>/ 实体路径。
func TestRequestProjectMountTool_TempCloneDetachRedactsInternalPaths(t *testing.T) {
	ctx := t.Context()
	env := newTempCloneIntegrationEnv(t)

	sessResp, err := env.sessSrv.CreateSession(ctx, &corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		Title:       "RedactTempCloneTool",
	})
	if err != nil {
		t.Fatal(err)
	}
	sessID := sessResp.GetSession().GetSessionId()
	projID := sessResp.GetSession().GetProjectId()
	projDetails, err := env.pm.GetProject(ctx, projID)
	if err != nil {
		t.Fatal(err)
	}
	projHash := projDetails.Project.ProjectHash

	// 1. 单项 detach：校验审批摘要显示 RemoteURL，审批载荷与返回输出零 p/<hash> 泄露。
	attached, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "clean-detach",
			Depth:      1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mountID := attached.GetMount().GetMountId()

	rec, resCh, err := env.pool.SubmitProjectMountApproval(ctx, sessID, "tc-clean-detach", `{
		"action": "detach",
		"mount_id": "`+mountID+`",
		"reason": "Done reading upstream"
	}`)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval(detach clean temp_clone): %v", err)
	}
	if !strings.Contains(rec.Reason, env.remoteURL) || strings.Contains(rec.Reason, env.root) || strings.Contains(rec.Reason, projHash) {
		t.Fatalf("detach approval summary leaked internal path or missing remoteURL: %q", rec.Reason)
	}
	if strings.Contains(rec.InputJSON, env.root) || strings.Contains(rec.InputJSON, projHash) {
		t.Fatalf("detach approval InputJSON leaked internal path: %s", rec.InputJSON)
	}
	var approvalPayload map[string]any
	if err := json.Unmarshal([]byte(rec.InputJSON), &approvalPayload); err != nil {
		t.Fatal(err)
	}
	if approvalPayload["origin_root_path"] != "clean-detach" || approvalPayload["active_target_path"] != "clean-detach" {
		t.Fatalf("unexpected redacted approval paths: %+v", approvalPayload)
	}

	if _, err := env.pool.resolveExternalToolApproval(ctx, rec.ApprovalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}); err != nil {
		t.Fatalf("approve detach: %v", err)
	}
	res := <-resCh
	if !res.Approved || res.Err != nil {
		t.Fatalf("detach result: %+v", res)
	}
	if strings.Contains(res.Output, env.root) || strings.Contains(res.Output, projHash) {
		t.Fatalf("detach tool output leaked internal path: %s", res.Output)
	}
	var outMap map[string]any
	if err := json.Unmarshal([]byte(res.Output), &outMap); err != nil {
		t.Fatal(err)
	}
	if outMap["origin_root_path"] != "clean-detach" || outMap["active_target_path"] != "" {
		t.Fatalf("unexpected detach output paths: origin=%q active=%q", outMap["origin_root_path"], outMap["active_target_path"])
	}

	// 2. batch_detach：同样零 p/<hash> 泄露。
	attached2, err := env.projSrv.AttachTempCloneMount(ctx, &corev1.AttachTempCloneMountRequest{
		ProjectId: projID,
		Spec: &corev1.TempCloneSpec{
			RemoteUrl:  env.remoteURL,
			MountAlias: "batch-detach-tc",
			Depth:      1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rec2, resCh2, err := env.pool.SubmitProjectMountApproval(ctx, sessID, "tc-batch-detach", `{
		"action": "batch_detach",
		"mount_ids": ["`+attached2.GetMount().GetMountId()+`"],
		"reason": "Batch cleanup"
	}`)
	if err != nil {
		t.Fatalf("SubmitProjectMountApproval(batch_detach temp_clone): %v", err)
	}
	if strings.Contains(rec2.InputJSON, env.root) || strings.Contains(rec2.InputJSON, projHash) {
		t.Fatalf("batch_detach approval InputJSON leaked internal path: %s", rec2.InputJSON)
	}
	if _, err := env.pool.resolveExternalToolApproval(ctx, rec2.ApprovalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}); err != nil {
		t.Fatalf("approve batch_detach: %v", err)
	}
	res2 := <-resCh2
	if !res2.Approved || res2.Err != nil {
		t.Fatalf("batch_detach result: %+v", res2)
	}
	if strings.Contains(res2.Output, env.root) || strings.Contains(res2.Output, projHash) {
		t.Fatalf("batch_detach tool output leaked internal path: %s", res2.Output)
	}
}
