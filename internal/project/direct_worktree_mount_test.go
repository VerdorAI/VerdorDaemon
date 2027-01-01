package project

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 临时克隆与轻量 Worktree 探测共享测试替身
// ==============================

type fakeTempCloneWorkspace struct {
	*testGitWorkspace

	mu             sync.Mutex
	validateFn     func(rawURL string) (*contracts.ValidatedRemoteGitURL, error)
	cloneFn        func(ctx context.Context, req contracts.CloneRemoteRepoInput) (*contracts.CloneRemoteRepoResult, error)
	inspectFn      func(ctx context.Context, cloneDir string) (*contracts.TempCloneInspectResult, error)
	listLightFn    func(ctx context.Context, workspaceRoot string) ([]contracts.LightWorktreeEntry, error)
	createWTFn     func(ctx context.Context, workspaceRoot, branch, baseRef, targetDir string) (*corev1.WorktreeInfo, error)
	unwatchedPaths []string
	removedWTs     []string
}

var (
	_ contracts.WorkspaceManager      = (*fakeTempCloneWorkspace)(nil)
	_ contracts.TempCloneWorkspaceOps = (*fakeTempCloneWorkspace)(nil)
)

func newFakeTempCloneWorkspace(t *testing.T, worktreesBase string) *fakeTempCloneWorkspace {
	t.Helper()
	w := &fakeTempCloneWorkspace{testGitWorkspace: &testGitWorkspace{worktreesBase: worktreesBase}}
	w.validateFn = func(rawURL string) (*contracts.ValidatedRemoteGitURL, error) {
		trimmed := strings.TrimSpace(rawURL)
		lower := strings.ToLower(trimmed)
		var scheme string
		switch {
		case strings.HasPrefix(lower, "https://"):
			scheme = "https"
		case strings.HasPrefix(lower, "http://"):
			scheme = "http"
		case strings.HasPrefix(lower, "ssh://"):
			scheme = "ssh"
		case strings.HasPrefix(lower, "git@") && strings.Contains(trimmed, ":"):
			scheme = "scp"
		default:
			return nil, contracts.NewCodedError(contracts.ErrInvalidArgument, contracts.ReasonProjectTempCloneInvalidURL, "invalid URL", nil)
		}
		return &contracts.ValidatedRemoteGitURL{
			NormalizedURL: trimmed, Scheme: scheme, Host: "example.com",
			DefaultAlias: fallbackAliasFromRemoteURL(trimmed), InsecureTransport: scheme == "http",
		}, nil
	}
	w.cloneFn = func(_ context.Context, req contracts.CloneRemoteRepoInput) (*contracts.CloneRemoteRepoResult, error) {
		if req.OnProgress != nil {
			req.OnProgress("cloning", 50, "receiving objects")
		}
		initTestGitRepo(t, req.TargetDir, "README.md", "cloned "+req.RemoteURL+"\n")
		depth := req.Depth
		if req.FullClone {
			depth = 0
		} else if depth == 0 {
			depth = 1
		}
		branch := req.CloneRef
		if branch == "" {
			branch = "main"
		}
		return &contracts.CloneRemoteRepoResult{
			NormalizedURL: req.RemoteURL, HeadCommitSHA: "1111111111111111111111111111111111111111",
			ActiveBranch: branch, CloneDepth: depth,
			InsecureTransport: strings.HasPrefix(strings.ToLower(req.RemoteURL), "http://"),
			GitCommonDir:      filepath.Join(req.TargetDir, ".git"),
		}, nil
	}
	w.inspectFn = func(context.Context, string) (*contracts.TempCloneInspectResult, error) {
		return &contracts.TempCloneInspectResult{ActiveBranch: "main", HeadCommitSHA: "1111111111111111111111111111111111111111", DiskUsageBytes: 4096}, nil
	}
	return w
}

func (w *fakeTempCloneWorkspace) setInspect(fn func(context.Context, string) (*contracts.TempCloneInspectResult, error)) {
	w.mu.Lock()
	w.inspectFn = fn
	w.mu.Unlock()
}

func (w *fakeTempCloneWorkspace) ValidateRemoteGitURL(rawURL string) (*contracts.ValidatedRemoteGitURL, error) {
	w.mu.Lock()
	fn := w.validateFn
	w.mu.Unlock()
	return fn(rawURL)
}

func (w *fakeTempCloneWorkspace) CloneRemoteRepo(ctx context.Context, req contracts.CloneRemoteRepoInput) (*contracts.CloneRemoteRepoResult, error) {
	w.mu.Lock()
	fn := w.cloneFn
	w.mu.Unlock()
	return fn(ctx, req)
}

func (w *fakeTempCloneWorkspace) InspectTempClone(ctx context.Context, cloneDir string) (*contracts.TempCloneInspectResult, error) {
	w.mu.Lock()
	fn := w.inspectFn
	w.mu.Unlock()
	return fn(ctx, cloneDir)
}

func (w *fakeTempCloneWorkspace) ForceUnwatchRoot(targetPath string) error {
	w.mu.Lock()
	w.unwatchedPaths = append(w.unwatchedPaths, targetPath)
	w.mu.Unlock()
	return nil
}

func (w *fakeTempCloneWorkspace) ListWorktreesPorcelainLight(ctx context.Context, workspaceRoot string) ([]contracts.LightWorktreeEntry, error) {
	w.mu.Lock()
	fn := w.listLightFn
	w.mu.Unlock()
	if fn != nil {
		return fn(ctx, workspaceRoot)
	}
	return nil, nil
}

func (w *fakeTempCloneWorkspace) CreateWorktree(ctx context.Context, workspaceRoot, branch, baseRef, targetDir string) (*corev1.WorktreeInfo, error) {
	w.mu.Lock()
	fn := w.createWTFn
	w.mu.Unlock()
	if fn != nil {
		return fn(ctx, workspaceRoot, branch, baseRef, targetDir)
	}
	return w.testGitWorkspace.CreateWorktree(ctx, workspaceRoot, branch, baseRef, targetDir)
}

func (w *fakeTempCloneWorkspace) RemoveWorktree(ctx context.Context, workspaceRoot, worktreePath string, force bool) error {
	w.mu.Lock()
	w.removedWTs = append(w.removedWTs, worktreePath)
	w.mu.Unlock()
	return w.testGitWorkspace.RemoveWorktree(ctx, workspaceRoot, worktreePath, force)
}

func newTempCloneTestEnv(t *testing.T) (*testEnv, *fakeTempCloneWorkspace) {
	t.Helper()
	env := newTestEnv(t)
	fakeWS := newFakeTempCloneWorkspace(t, filepath.Join(env.root, "worktrees"))
	env.ws = fakeWS
	env.mgr = NewManager(env.store, env.paths, fakeWS, WithNow(func() time.Time { return env.clock }))
	return env, fakeWS
}

// ==============================
// 结构化直挂 Worktree、精准回滚与动态 Worktree 发现测试（design/0105）
// ==============================

// TestCreateProjectWithMounts_MixedAndRollbackPreservesExistingWT 验证混合结构化建项与失败回滚不误删既有 WorktreePath。
func TestCreateProjectWithMounts_MixedAndRollbackPreservesExistingWT(t *testing.T) {
	ctx := context.Background()
	env, fakeWS := newTempCloneTestEnv(t)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoAlpha"), "a.txt", "alpha\n")
	repoB := initTestGitRepo(t, filepath.Join(env.reposBase, "RepoBeta"), "b.txt", "beta\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "RepoAlpha"})
	if err != nil {
		t.Fatal(err)
	}
	regB, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoB, DisplayName: "RepoBeta"})
	if err != nil {
		t.Fatal(err)
	}

	wtExisting, err := fakeWS.CreateWorktree(ctx, repoA, "feat/existing", "", filepath.Join(env.root, "existing-wt"))
	if err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(wtExisting.GetPath(), "precious.txt"), []byte("keep-me\n"), 0o600)

	var supMu sync.Mutex
	var suppressed, released int
	var releasedPaths []string
	env.mgr.SetWorktreeInFlightSuppressor(func(string) func(string) {
		supMu.Lock()
		suppressed++
		supMu.Unlock()
		return func(createdPath string) {
			supMu.Lock()
			released++
			releasedPaths = append(releasedPaths, createdPath)
			supMu.Unlock()
		}
	})

	// 1. 成功路径：去重 initialRepoIDs + 主仓 + 已有 WT + 新建 WT + TempClone。
	details, err := env.mgr.CreateProjectWithMounts(ctx, "DirectMount", []string{regA.RepoID, regB.RepoID}, []contracts.ProjectMountSpec{
		{RepoID: regA.RepoID, AutoAttachNewWorktrees: true},
		{RepoID: regA.RepoID, WorktreePath: wtExisting.GetPath(), WorktreeBranch: "feat/existing"},
		{RepoID: regA.RepoID, CreateBranch: "feat/created-in-place"},
		{MountAlias: "ref-up", TempClone: &contracts.TempCloneSpec{RemoteURL: "https://github.com/verdor/ref.git", Depth: 1}},
	}, nil)
	if err != nil || len(details.Mounts) != 5 || details.Project.LayoutMode != contracts.ProjectLayoutMulti {
		t.Fatalf("CreateProjectWithMounts = (%+v, %v)", details, err)
	}
	supMu.Lock()
	if suppressed != 1 || released != 1 || len(releasedPaths) != 1 || strings.TrimSpace(releasedPaths[0]) == "" {
		t.Fatalf("worktreeSuppressor mismatch: suppressed=%d released=%d paths=%v", suppressed, released, releasedPaths)
	}
	supMu.Unlock()

	snapRaw, err := os.ReadFile(filepath.Join(details.Project.ProjectionDir, projectSnapshotFilename))
	if err != nil {
		t.Fatal(err)
	}
	var snap projectSnapshotFile
	if err := json.Unmarshal(snapRaw, &snap); err != nil || len(snap.Mounts) != 5 {
		t.Fatalf("snapshot mounts = %+v err=%v", snap.Mounts, err)
	}

	// 2. 失败回滚路径：仅移除本轮新建 CreateBranch WT 与 TempClone，严禁删除既有 WorktreePath！
	baseClone := fakeWS.cloneFn
	calls := 0
	fakeWS.cloneFn = func(c context.Context, req contracts.CloneRemoteRepoInput) (*contracts.CloneRemoteRepoResult, error) {
		calls++
		if calls == 2 {
			return nil, errors.New("network reset")
		}
		return baseClone(c, req)
	}
	_, err = env.mgr.CreateProjectWithMounts(ctx, "WillFail", nil, []contracts.ProjectMountSpec{
		{RepoID: regA.RepoID, WorktreePath: wtExisting.GetPath(), WorktreeBranch: "feat/existing"},
		{RepoID: regA.RepoID, CreateBranch: "feat/ephemeral-rollback"},
		{TempClone: &contracts.TempCloneSpec{RemoteURL: "https://github.com/verdor/ok1.git"}},
		{TempClone: &contracts.TempCloneSpec{RemoteURL: "https://github.com/verdor/fail2.git"}},
	}, nil)
	if err == nil {
		t.Fatal("expected rollback failure")
	}
	fakeWS.mu.Lock()
	removed := append([]string(nil), fakeWS.removedWTs...)
	fakeWS.mu.Unlock()
	if len(removed) != 1 || NormalizePathKey(removed[0]) == NormalizePathKey(wtExisting.GetPath()) {
		t.Fatalf("rollback removed wrong worktrees: %v", removed)
	}
	assertFileContains(t, filepath.Join(wtExisting.GetPath(), "precious.txt"), "keep-me")

	// 3. 互斥参数校验。
	for _, badSpec := range []contracts.ProjectMountSpec{
		{},
		{RepoID: regA.RepoID, TempClone: &contracts.TempCloneSpec{RemoteURL: "https://github.com/verdor/x.git"}},
		{RepoID: regA.RepoID, WorktreePath: wtExisting.GetPath(), CreateBranch: "feat/conflict"},
	} {
		if _, err := env.mgr.CreateProjectWithMounts(ctx, "Bad", nil, []contracts.ProjectMountSpec{badSpec}, nil); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("spec %+v: expected ErrInvalidArgument, got %v", badSpec, err)
		}
	}
}

// TestDiscoverUpdateAndAutoAttachDiscoveredWorktree 验证轻量发现、选项开关、幂等自动挂入与异仓拦截。
func TestDiscoverUpdateAndAutoAttachDiscoveredWorktree(t *testing.T) {
	ctx := context.Background()
	env, fakeWS := newTempCloneTestEnv(t)

	repoA := initTestGitRepo(t, filepath.Join(env.reposBase, "DiscoverRepo"), "f.txt", "main\n")
	repoForeign := initTestGitRepo(t, filepath.Join(env.reposBase, "ForeignRepo"), "x.txt", "foreign\n")
	regA, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoA, DisplayName: "DiscoverRepo"})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := env.mgr.CreateProject(ctx, "DiscoverProj", []string{regA.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	mainMount := proj.Mounts[0]

	wt1, err := fakeWS.CreateWorktree(ctx, repoA, "feat/wt-already", "", filepath.Join(env.root, "wt-already"))
	if err != nil {
		t.Fatal(err)
	}
	wt2, err := fakeWS.CreateWorktree(ctx, repoA, "feat/wt-new", "", filepath.Join(env.root, "wt-new"))
	if err != nil {
		t.Fatal(err)
	}
	_, attWT1, err := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID: proj.Project.ProjectID, RepoID: regA.RepoID, WorktreePath: wt1.GetPath(), WorktreeBranch: "feat/wt-already", ParentMountID: mainMount.MountID,
	})
	if err != nil || attWT1.ParentMountID != mainMount.MountID {
		t.Fatalf("AttachProjectMount(wt1) = (%+v, %v)", attWT1, err)
	}

	fakeWS.listLightFn = func(context.Context, string) ([]contracts.LightWorktreeEntry, error) {
		return []contracts.LightWorktreeEntry{
			{Path: repoA, Branch: "refs/heads/main", HeadCommit: "111"},
			{Path: wt1.GetPath(), Branch: "refs/heads/feat/wt-already", HeadCommit: "222"},
			{Path: wt2.GetPath(), Branch: "refs/heads/feat/wt-new", HeadCommit: "333"},
			{Path: filepath.Join(env.root, "wt-locked"), Branch: "refs/heads/feat/wt-locked", Locked: true},
			{Path: filepath.Join(env.root, "bare.git"), Bare: true},
			{Path: filepath.Join(env.root, "pruned"), Prunable: true},
			{Path: filepath.Join(env.paths.ProjectsDir, "self-loop"), Branch: "refs/heads/evil"},
		}, nil
	}

	cands, err := env.mgr.DiscoverProjectWorktrees(ctx, proj.Project.ProjectID)
	if err != nil || len(cands) != 2 {
		t.Fatalf("DiscoverProjectWorktrees = (%+v, %v)", cands, err)
	}
	byBranch := map[string]contracts.DiscoveredWorktree{}
	for _, c := range cands {
		byBranch[c.Branch] = c
	}
	if !byBranch["feat/wt-already"].AlreadyMounted || byBranch["feat/wt-new"].AlreadyMounted || byBranch["feat/wt-new"].ParentMountID != mainMount.MountID {
		t.Fatalf("unexpected candidates: %+v", byBranch)
	}

	// 关闭态拒自动挂入；开启后原子挂入并写 auto_attach_worktree 修订；二次调用幂等。
	if _, _, err := env.mgr.AutoAttachDiscoveredWorktree(ctx, proj.Project.ProjectID, mainMount.MountID, wt2.GetPath(), "feat/wt-new"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when disabled, got %v", err)
	}
	if _, updated, err := env.mgr.UpdateProjectMountOptions(ctx, proj.Project.ProjectID, mainMount.MountID, true); err != nil || !updated.AutoAttachNewWorktrees {
		t.Fatalf("UpdateProjectMountOptions = (%+v, %v)", updated, err)
	}
	env.advanceClock(1000)
	after, autoMt, err := env.mgr.AutoAttachDiscoveredWorktree(ctx, proj.Project.ProjectID, mainMount.MountID, wt2.GetPath(), "feat/wt-new")
	if err != nil || len(after.Mounts) != 3 || autoMt.ParentMountID != mainMount.MountID {
		t.Fatalf("AutoAttachDiscoveredWorktree = (%+v, %+v, %v)", after, autoMt, err)
	}
	revs, err := env.store.ListProjectMountRevisions(ctx, proj.Project.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	foundRev := false
	for _, r := range revs {
		if r.MountID == autoMt.MountID && r.Action == contracts.MountRevisionActionAutoAttachWorktree {
			foundRev = true
		}
	}
	if !foundRev {
		t.Fatalf("missing auto_attach_worktree revision in %+v", revs)
	}
	if dupAfter, dupMt, err := env.mgr.AutoAttachDiscoveredWorktree(ctx, proj.Project.ProjectID, mainMount.MountID, wt2.GetPath(), "feat/wt-new"); err != nil || dupMt.MountID != autoMt.MountID || len(dupAfter.Mounts) != 3 {
		t.Fatalf("idempotent auto-attach = (%+v, %+v, %v)", dupAfter, dupMt, err)
	}

	// 异仓与非根子目录均拒绝。
	if _, _, err := env.mgr.AutoAttachDiscoveredWorktree(ctx, proj.Project.ProjectID, mainMount.MountID, repoForeign, "main"); err == nil {
		t.Fatal("expected foreign repo rejected")
	}
	subDir := filepath.Join(wt2.GetPath(), "nested")
	_ = os.MkdirAll(subDir, 0o700)
	if _, _, err := env.mgr.AutoAttachDiscoveredWorktree(ctx, proj.Project.ProjectID, mainMount.MountID, subDir, "feat/wt-new"); err == nil {
		t.Fatal("expected non-toplevel subdir rejected")
	}
}

// TestWorktreeCreateLockFreeAndSyncExpandForwarding 验证 AttachProjectMount / SwitchMountWorktree 在 topoMu 锁外执行 CreateWorktree、
// 传递真实新建路径给 Suppressor release，以及 ScopeArbiter.ExecuteSyncExpand 透传 WorktreePath/WorktreeBranch。
func TestWorktreeCreateLockFreeAndSyncExpandForwarding(t *testing.T) {
	ctx := context.Background()
	env, fakeWS := newTempCloneTestEnv(t)

	repoDir := initTestGitRepo(t, filepath.Join(env.reposBase, "LockFreeWT"), "a.txt", "main\n")
	reg, err := env.mgr.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoDir, DisplayName: "LockFreeWT"})
	if err != nil {
		t.Fatal(err)
	}
	proj, err := env.mgr.CreateProject(ctx, "LockFreeProj", []string{reg.RepoID})
	if err != nil {
		t.Fatal(err)
	}
	pid := proj.Project.ProjectID
	mainMount := proj.Mounts[0]

	var (
		supMu         sync.Mutex
		releasedPaths []string
	)
	env.mgr.SetWorktreeInFlightSuppressor(func(string) func(string) {
		return func(createdPath string) {
			supMu.Lock()
			releasedPaths = append(releasedPaths, createdPath)
			supMu.Unlock()
		}
	})

	// 1. AttachProjectMount(CreateBranch != "") 阻塞在 CreateWorktree 时，RenameProject 不应阻塞在 topoMu。
	enteredAttach, unblockAttach := make(chan struct{}), make(chan struct{})
	fakeWS.createWTFn = func(c context.Context, wsRoot, branch, baseRef, targetDir string) (*corev1.WorktreeInfo, error) {
		close(enteredAttach)
		<-unblockAttach
		return fakeWS.testGitWorkspace.CreateWorktree(c, wsRoot, branch, baseRef, targetDir)
	}
	attachDone := make(chan *contracts.ProjectMountRecord, 1)
	attachErrCh := make(chan error, 1)
	go func() {
		_, mt, aErr := env.mgr.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
			ProjectID: pid, RepoID: reg.RepoID, CreateBranch: "feat/attach-lockfree",
		})
		attachErrCh <- aErr
		attachDone <- mt
	}()
	<-enteredAttach
	renameErr := make(chan error, 1)
	go func() { _, e := env.mgr.RenameProject(ctx, pid, "RenamedDuringAttachWT"); renameErr <- e }()
	select {
	case e := <-renameErr:
		if e != nil {
			t.Fatalf("RenameProject during AttachProjectMount CreateWorktree: %v", e)
		}
	case <-time.After(2 * time.Second):
		close(unblockAttach)
		t.Fatal("RenameProject deadlocked on topoMu during AttachProjectMount CreateWorktree")
	}
	close(unblockAttach)
	if aErr := <-attachErrCh; aErr != nil {
		t.Fatalf("AttachProjectMount: %v", aErr)
	}
	attMount := <-attachDone

	// 2. SwitchMountWorktree(CreateBranch != "") 阻塞在 CreateWorktree 时，RenameProject 不应阻塞在 topoMu。
	enteredSwitch, unblockSwitch := make(chan struct{}), make(chan struct{})
	fakeWS.createWTFn = func(c context.Context, wsRoot, branch, baseRef, targetDir string) (*corev1.WorktreeInfo, error) {
		close(enteredSwitch)
		<-unblockSwitch
		return fakeWS.testGitWorkspace.CreateWorktree(c, wsRoot, branch, baseRef, targetDir)
	}
	switchDone := make(chan *contracts.ProjectMountRecord, 1)
	switchErrCh := make(chan error, 1)
	go func() {
		_, mt, sErr := env.mgr.SwitchMountWorktree(ctx, contracts.SwitchMountWorktreeInput{
			ProjectID: pid, MountID: mainMount.MountID, CreateBranch: "feat/switch-lockfree",
		})
		switchErrCh <- sErr
		switchDone <- mt
	}()
	<-enteredSwitch
	renameErr2 := make(chan error, 1)
	go func() { _, e := env.mgr.RenameProject(ctx, pid, "RenamedDuringSwitchWT"); renameErr2 <- e }()
	select {
	case e := <-renameErr2:
		if e != nil {
			t.Fatalf("RenameProject during SwitchMountWorktree CreateWorktree: %v", e)
		}
	case <-time.After(2 * time.Second):
		close(unblockSwitch)
		t.Fatal("RenameProject deadlocked on topoMu during SwitchMountWorktree CreateWorktree")
	}
	close(unblockSwitch)
	if sErr := <-switchErrCh; sErr != nil {
		t.Fatalf("SwitchMountWorktree: %v", sErr)
	}
	swMount := <-switchDone
	fakeWS.createWTFn = nil

	supMu.Lock()
	if len(releasedPaths) != 2 || NormalizePathKey(releasedPaths[0]) != NormalizePathKey(attMount.ActiveTargetPath) || NormalizePathKey(releasedPaths[1]) != NormalizePathKey(swMount.ActiveTargetPath) {
		t.Fatalf("expected released paths [%q, %q], got %v", attMount.ActiveTargetPath, swMount.ActiveTargetPath, releasedPaths)
	}
	supMu.Unlock()

	// 3. Q-05a：ScopeArbiter.ExecuteSyncExpand 透传 WorktreePath 与 WorktreeBranch 到子项目挂载。
	parentProj, err := env.mgr.CreateProject(ctx, "SyncParent", nil)
	if err != nil {
		t.Fatal(err)
	}
	subProj, err := env.mgr.CreateProject(ctx, "SyncSub", nil)
	if err != nil {
		t.Fatal(err)
	}
	explicitWT, err := fakeWS.testGitWorkspace.CreateWorktree(ctx, repoDir, "feat/sync-explicit-wt", "", filepath.Join(env.root, "sync-explicit-wt"))
	if err != nil {
		t.Fatal(err)
	}
	arb := NewScopeArbiter(env.mgr, env.store)
	expandRes, err := arb.ExecuteSyncExpand(ctx, contracts.SyncExpandRequest{
		ParentProjectID: parentProj.Project.ProjectID,
		SubProjectID:    subProj.Project.ProjectID,
		RepoID:          reg.RepoID,
		WorktreePath:    explicitWT.GetPath(),
		WorktreeBranch:  "feat/sync-explicit-wt",
	})
	if err != nil {
		t.Fatalf("ExecuteSyncExpand: %v", err)
	}
	if expandRes.SubMount == nil || !expandRes.SubMount.IsWorktree || NormalizePathKey(expandRes.SubMount.ActiveTargetPath) != NormalizePathKey(explicitWT.GetPath()) || expandRes.SubMount.ActiveWorktreeBranch != "feat/sync-explicit-wt" {
		t.Fatalf("ExecuteSyncExpand did not forward WorktreePath/WorktreeBranch: %+v", expandRes.SubMount)
	}
}
