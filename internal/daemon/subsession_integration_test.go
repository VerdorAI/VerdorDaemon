//go:build unix

package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 集成测试替身：ScopeArbiter & 热刷沙盒 Harness
// ==============================

type fakeScopeArbiter struct {
	pm contracts.ProjectManager

	mu                     sync.Mutex
	evalCalls              []contracts.SubSessionMountEvalRequest
	syncExpandCalls        []contracts.SyncExpandRequest
	cascadeDetachCalls     int
	failSyncExpandForRepos map[string]error
}

func newFakeScopeArbiter(pm contracts.ProjectManager) *fakeScopeArbiter {
	return &fakeScopeArbiter{
		pm:                     pm,
		failSyncExpandForRepos: make(map[string]error),
	}
}

func (f *fakeScopeArbiter) EvaluateSubSessionMount(ctx context.Context, req contracts.SubSessionMountEvalRequest) (*contracts.ScopeDecision, error) {
	f.mu.Lock()
	f.evalCalls = append(f.evalCalls, req)
	f.mu.Unlock()

	switch req.Action {
	case contracts.MountRevisionActionDetach:
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionAutoAllow,
			Reason: "subsession self-detach auto-allowed",
		}, nil

	case contracts.MountRevisionActionSwitchWorktree:
		branch := req.CreateBranch
		if branch == "" {
			branch = "verdor/sub-" + shortSessionSuffix(req.SubSessionID)
		}
		return &contracts.ScopeDecision{
			Kind:                   contracts.ScopeDecisionAutoAllow,
			Reason:                 "isolated worktree within parent scope auto-allowed",
			ResolvedWorktreeBranch: branch,
		}, nil

	case contracts.MountRevisionActionAttach:
		repos, err := f.pm.ListRegisteredRepos(ctx, "")
		if err != nil {
			return nil, err
		}
		var matched *contracts.RegisteredRepoRecord
		for _, r := range repos {
			if r != nil && r.RepoID == req.RepoID {
				cp := *r
				matched = &cp
				break
			}
		}
		if matched == nil {
			return &contracts.ScopeDecision{
				Kind:   contracts.ScopeDecisionDenied,
				Reason: fmt.Sprintf("repo_id %q is not registered", req.RepoID),
				RepoID: req.RepoID,
			}, nil
		}

		// 检查父项目活跃挂载或存量单仓 WorkspaceRoot 上限。
		if req.ParentProjectID != "" {
			if pd, derr := f.pm.GetProject(ctx, req.ParentProjectID); derr == nil && pd != nil {
				for _, m := range pd.Mounts {
					if m != nil && m.Status != contracts.MountStatusDetached && m.RepoID == req.RepoID {
						return &contracts.ScopeDecision{
							Kind:       contracts.ScopeDecisionAutoAllow,
							Reason:     "repo within parent active mounts",
							RepoID:     req.RepoID,
							MountAlias: m.MountAlias,
						}, nil
					}
				}
			}
		} else if req.ParentWorkspaceRoot != "" && sameCleanPath(req.ParentWorkspaceRoot, matched.OriginRootPath) {
			return &contracts.ScopeDecision{
				Kind:   contracts.ScopeDecisionAutoAllow,
				Reason: "repo matches legacy parent workspace root",
				RepoID: req.RepoID,
			}, nil
		}

		syncIDs := make([]string, 0, 2)
		if req.ParentProjectID != "" {
			syncIDs = append(syncIDs, req.ParentProjectID)
		}
		if req.SubProjectID != "" {
			syncIDs = append(syncIDs, req.SubProjectID)
		}
		return &contracts.ScopeDecision{
			Kind:               contracts.ScopeDecisionNeedsApproval,
			Reason:             fmt.Sprintf("repo %q exceeds parent active scope", matched.DisplayName),
			RepoID:             req.RepoID,
			SyncProjectIDs:     syncIDs,
			ExpandsParentScope: true,
		}, nil

	default:
		return &contracts.ScopeDecision{
			Kind:   contracts.ScopeDecisionDenied,
			Reason: "unsupported action",
		}, nil
	}
}

func (f *fakeScopeArbiter) ExecuteSyncExpand(ctx context.Context, req contracts.SyncExpandRequest) (*contracts.SyncExpandResult, error) {
	f.mu.Lock()
	f.syncExpandCalls = append(f.syncExpandCalls, req)
	injectErr := f.failSyncExpandForRepos[req.RepoID]
	f.mu.Unlock()
	if injectErr != nil {
		return nil, injectErr
	}

	// 检查父项目是否已幂等挂载该仓库。
	var (
		parentDetails *contracts.ProjectDetails
		parentMount   *contracts.ProjectMountRecord
		parentReused  bool
	)
	if pd, err := f.pm.GetProject(ctx, req.ParentProjectID); err == nil && pd != nil {
		for _, m := range pd.Mounts {
			if m != nil && m.Status != contracts.MountStatusDetached && m.RepoID == req.RepoID {
				cp := *m
				parentMount = &cp
				parentDetails = pd
				parentReused = true
				break
			}
		}
	}
	if !parentReused {
		var err error
		parentDetails, parentMount, err = f.pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
			ProjectID:  req.ParentProjectID,
			RepoID:     req.RepoID,
			MountAlias: req.MountAlias,
		})
		if err != nil {
			return nil, err
		}
	}

	subDetails, subMount, err := f.pm.AttachProjectMount(ctx, contracts.AttachProjectMountInput{
		ProjectID:  req.SubProjectID,
		RepoID:     req.RepoID,
		MountAlias: req.MountAlias,
	})
	if err != nil {
		if !parentReused && parentMount != nil {
			_, _ = f.pm.DetachProjectMount(context.Background(), req.ParentProjectID, parentMount.MountID, true)
		}
		return nil, err
	}
	return &contracts.SyncExpandResult{
		ParentDetails:    parentDetails,
		ParentMount:      parentMount,
		ParentReused:     parentReused,
		SubDetails:       subDetails,
		SubMount:         subMount,
		SyncedProjectIDs: []string{req.ParentProjectID, req.SubProjectID},
	}, nil
}

func (f *fakeScopeArbiter) CascadeDetachFromChildren(
	ctx context.Context,
	parentProjectID string,
	childProjectIDs []string,
	repoID string,
	force bool,
) (*contracts.CascadeDetachResult, error) {
	f.mu.Lock()
	f.cascadeDetachCalls++
	f.mu.Unlock()

	var detachedChildren []string
	for _, childProjID := range childProjectIDs {
		cd, err := f.pm.GetProject(ctx, childProjID)
		if err != nil || cd == nil {
			continue
		}
		for _, m := range cd.Mounts {
			if m != nil && m.Status != contracts.MountStatusDetached && m.RepoID == repoID {
				if _, derr := f.pm.DetachProjectMount(ctx, childProjID, m.MountID, force); derr != nil {
					return nil, derr
				}
				detachedChildren = append(detachedChildren, childProjID)
			}
		}
	}

	pd, err := f.pm.GetProject(ctx, parentProjectID)
	if err != nil {
		return nil, err
	}
	var parentMountID string
	for _, m := range pd.Mounts {
		if m != nil && m.Status != contracts.MountStatusDetached && m.RepoID == repoID {
			parentMountID = m.MountID
			break
		}
	}
	if parentMountID == "" {
		return nil, fmt.Errorf("%w: repo %q not mounted on parent project %q", contracts.ErrNotFound, repoID, parentProjectID)
	}
	parentDetails, err := f.pm.DetachProjectMount(ctx, parentProjectID, parentMountID, force)
	if err != nil {
		return nil, err
	}
	return &contracts.CascadeDetachResult{
		ParentDetails:           parentDetails,
		DetachedChildProjectIDs: detachedChildren,
	}, nil
}

// sandboxTrackingHarness 记录每个会话的 UpdateSandboxAllowedPaths 热刷与 Turn/Interrupt/Close 调用。
type sandboxTrackingHarnessProvider struct {
	mu       sync.Mutex
	sessions map[string]*sandboxTrackingHarnessSession
}

func newSandboxTrackingHarnessProvider() *sandboxTrackingHarnessProvider {
	return &sandboxTrackingHarnessProvider{
		sessions: make(map[string]*sandboxTrackingHarnessSession),
	}
}

func (p *sandboxTrackingHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}

func (p *sandboxTrackingHarnessProvider) OpenSession(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	s := &sandboxTrackingHarnessSession{
		sessionID:    opts.SessionID,
		events:       make(chan contracts.CanonicalEvent, 64),
		allowedPaths: append([]string(nil), opts.SandboxAllowedPaths...),
		caps: &corev1.HarnessCapabilities{
			SupportsFollowUp:        true,
			SupportsStreaming:       true,
			SupportsToolApproval:    true,
			SupportsApprovalRewrite: false,
		},
	}
	p.mu.Lock()
	p.sessions[opts.SessionID] = s
	p.mu.Unlock()
	return s, nil
}

func (p *sandboxTrackingHarnessProvider) Session(sessionID string) *sandboxTrackingHarnessSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sessions[sessionID]
}

type sandboxTrackingHarnessSession struct {
	sessionID string
	events    chan contracts.CanonicalEvent
	caps      *corev1.HarnessCapabilities

	mu               sync.Mutex
	allowedPaths     []string
	updatePathCalls  int
	startedPrompts   []string
	followUps        []string
	interruptedTurns []string
	closed           bool
}

func (s *sandboxTrackingHarnessSession) Kind() corev1.HarnessKind {
	return corev1.HarnessKind_HARNESS_KIND_BAMBOO
}
func (s *sandboxTrackingHarnessSession) Capabilities() *corev1.HarnessCapabilities { return s.caps }
func (s *sandboxTrackingHarnessSession) ExternalSessionID() string                 { return "ext_" + s.sessionID }
func (s *sandboxTrackingHarnessSession) Events() <-chan contracts.CanonicalEvent   { return s.events }
func (s *sandboxTrackingHarnessSession) Steer(_ context.Context, _ string) error   { return nil }
func (s *sandboxTrackingHarnessSession) Undo(_ context.Context, _ uint32) (uint32, error) {
	return 0, nil
}
func (s *sandboxTrackingHarnessSession) ResolveApproval(_ context.Context, _ string, _ contracts.ApprovalDecision) error {
	return nil
}

func (s *sandboxTrackingHarnessSession) StartTurn(_ context.Context, input contracts.TurnInput) (contracts.TurnHandle, error) {
	s.mu.Lock()
	s.startedPrompts = append(s.startedPrompts, input.Prompt)
	s.mu.Unlock()
	return contracts.TurnHandle{TurnID: input.TurnID, ExternalSessionID: "ext_" + s.sessionID}, nil
}

func (s *sandboxTrackingHarnessSession) FollowUp(_ context.Context, text string) error {
	s.mu.Lock()
	s.followUps = append(s.followUps, text)
	s.mu.Unlock()
	return nil
}

func (s *sandboxTrackingHarnessSession) Interrupt(_ context.Context, turnID, _ string) error {
	s.mu.Lock()
	s.interruptedTurns = append(s.interruptedTurns, turnID)
	s.mu.Unlock()
	return nil
}

func (s *sandboxTrackingHarnessSession) Close(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.events)
	}
	return nil
}

func (s *sandboxTrackingHarnessSession) UpdateSandboxAllowedPaths(paths []string) {
	s.mu.Lock()
	s.allowedPaths = append([]string(nil), paths...)
	s.updatePathCalls++
	s.mu.Unlock()
}

func (s *sandboxTrackingHarnessSession) SnapshotAllowedPaths() ([]string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.allowedPaths...), s.updatePathCalls
}

func (s *sandboxTrackingHarnessSession) IsClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// ==============================
// 公共测试夹具（真实 SQLite v4 + ProjectManager + fake ScopeArbiter）
// ==============================

type subSessionTestEnv struct {
	ctx       context.Context
	store     *storage.SQLiteStore
	pm        *mockProjectManager
	arbiter   *fakeScopeArbiter
	harnesses *sandboxTrackingHarnessProvider
	noticeBus *NoticeBus
	pool      *DaemonCorePool
	repoA     *contracts.RegisteredRepoRecord
	repoB     *contracts.RegisteredRepoRecord
	repoC     *contracts.RegisteredRepoRecord
	repoADir  string
	repoBDir  string
	repoCDir  string
}

func setupSubSessionTestEnv(t *testing.T, opts ...PoolOption) *subSessionTestEnv {
	t.Helper()
	ctx := context.Background()
	tmpDir := t.TempDir()

	dbPath := filepath.Join(tmpDir, "daemon", "database.sqlite3")
	store, err := storage.Open(dbPath)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	pm := newMockProjectManager(filepath.Join(tmpDir, ".verdor", "daemon", "p"))
	arbiter := newFakeScopeArbiter(pm)
	harnesses := newSandboxTrackingHarnessProvider()
	noticeBus := NewNoticeBus("epoch_subsession_test", 10*time.Second)

	repoADir := filepath.Join(tmpDir, "repos", "repo-alpha")
	repoBDir := filepath.Join(tmpDir, "repos", "repo-beta")
	repoCDir := filepath.Join(tmpDir, "repos", "repo-gamma")
	for _, d := range []string{repoADir, repoBDir, repoCDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	repoA, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoADir, DisplayName: "RepoAlpha"})
	if err != nil {
		t.Fatalf("RegisterRepo A: %v", err)
	}
	repoB, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoBDir, DisplayName: "RepoBeta"})
	if err != nil {
		t.Fatalf("RegisterRepo B: %v", err)
	}
	repoC, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{OriginRootPath: repoCDir, DisplayName: "RepoGamma"})
	if err != nil {
		t.Fatalf("RegisterRepo C: %v", err)
	}

	allOpts := append([]PoolOption{
		WithProjectManager(pm),
		WithScopeArbiter(arbiter),
	}, opts...)
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:       store,
		Harnesses:   harnesses,
		NoticeBus:   noticeBus,
		DaemonEpoch: "epoch_subsession_test",
	}, allOpts...)
	t.Cleanup(func() { _ = pool.Close(context.Background()) })

	return &subSessionTestEnv{
		ctx:       ctx,
		store:     store,
		pm:        pm,
		arbiter:   arbiter,
		harnesses: harnesses,
		noticeBus: noticeBus,
		pool:      pool,
		repoA:     repoA,
		repoB:     repoB,
		repoC:     repoC,
		repoADir:  repoADir,
		repoBDir:  repoBDir,
		repoCDir:  repoCDir,
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func collectNoticeHistory(bus *NoticeBus) []*corev1.NoticeFrame {
	bus.mu.RLock()
	defer bus.mu.RUnlock()
	return append([]*corev1.NoticeFrame(nil), bus.history...)
}

// ==============================
// 集成测试用例 1：单层限制、并发上限、默认 0 挂载与 ListSessions 过滤
// ==============================

func TestSubSessionOutcomeSummaryBudget(t *testing.T) {
	block := func(text string) *corev1.ContentBlock {
		return &corev1.ContentBlock{Block: &corev1.ContentBlock_Text{Text: &corev1.TextContentBlock{Text: text}}}
	}
	msg := &contracts.StoredMessage{Blocks: []*corev1.ContentBlock{nil, block(" 一 "), block(strings.Repeat("文", 238))}}
	if got := extractSubSessionOutcomeSummary(msg, "ignored"); got != "一\n"+strings.Repeat("文", 238) {
		t.Fatalf("exact boundary: %q", got)
	}
	msg.Blocks = append(msg.Blocks, block("more"))
	if got := extractSubSessionOutcomeSummary(msg, ""); got != "一\n"+strings.Repeat("文", 235)+"..." {
		t.Fatalf("expected bounded summary: %q", got)
	}
	if got := extractSubSessionOutcomeSummary(nil, " failure "); got != "failure" {
		t.Fatalf("error fallback: %q", got)
	}
}

func TestSubSessionCreateSingleLayerConcurrencyAndList(t *testing.T) {
	env := setupSubSessionTestEnv(t)

	// 1. 创建挂载 [RepoA, RepoB] 的顶层父会话。
	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "TopParent",
		RepoIds: []string{env.repoA.RepoID, env.repoB.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	parent := parentResp.GetSession()
	if parent.GetSubsessionDepth() != 0 || parent.GetParentSessionId() != "" {
		t.Fatalf("expected top-level session, got depth=%d parent=%q", parent.GetSubsessionDepth(), parent.GetParentSessionId())
	}

	// 2. 派生默认 0 挂载 SubSession，验证独立空虚拟项目 p/<sub_hash>/（绝不复用父项目）与 spawned 通知。
	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "EmptySub",
		ParentSessionId: parent.GetSessionId(),
		SpawnPurpose:    "research module layout",
	})
	if err != nil {
		t.Fatalf("CreateSession sub 0-mount: %v", err)
	}
	sub := subResp.GetSession()
	if sub.GetParentSessionId() != parent.GetSessionId() || sub.GetSubsessionDepth() != 1 || sub.GetSubsessionState() != contracts.SubSessionStateRunning {
		t.Fatalf("unexpected subsession lineage: %+v", sub)
	}
	if sub.GetSpawnPurpose() != "research module layout" {
		t.Fatalf("unexpected spawn_purpose: %q", sub.GetSpawnPurpose())
	}
	if sub.GetProjectId() == "" || sub.GetProjectId() == parent.GetProjectId() {
		t.Fatalf("subsession must have isolated project_id != parent (%q vs %q)", sub.GetProjectId(), parent.GetProjectId())
	}
	if len(sub.GetMountedRepos()) != 0 {
		t.Fatalf("expected 0-mount subsession, got %d mounts", len(sub.GetMountedRepos()))
	}
	subProj, err := env.pm.GetProject(env.ctx, sub.GetProjectId())
	if err != nil || subProj.Project.LayoutMode != contracts.ProjectLayoutEmpty {
		t.Fatalf("expected subsession project layout_mode=empty, got err=%v proj=%+v", err, subProj)
	}

	// 验证广播了 SubSessionChangedNotice(action="spawned")。
	foundSpawnNotice := false
	for _, f := range collectNoticeHistory(env.noticeBus) {
		if n := f.GetSubSessionChanged(); n != nil && n.GetSessionId() == sub.GetSessionId() && n.GetParentSessionId() == parent.GetSessionId() && n.GetAction() == "spawned" {
			foundSpawnNotice = true
			break
		}
	}
	if !foundSpawnNotice {
		t.Fatalf("expected SubSessionChangedNotice(action=spawned) for %s", sub.GetSessionId())
	}

	// 3. 严格单层派发红线：depth=1 子会话再次 CreateSession 必须返回 FailedPrecondition。
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "NestedGrandchild",
		ParentSessionId: sub.GetSessionId(),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for depth>=1 spawn, got err=%v", err)
	}

	// 4. CreateSession 传越界 repo_id（RepoC 不在父 ActiveRepos 中）返回 FailedPrecondition。
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "OutOfScopeSub",
		ParentSessionId: parent.GetSessionId(),
		RepoIds:         []string{env.repoC.RepoID},
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for out-of-scope repo on CreateSession, got err=%v", err)
	}

	// 5. CreateSession 传父范围内子集 RepoA：默许创建成功，仅挂载 RepoA。
	subAResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "SubWithA",
		ParentSessionId: parent.GetSessionId(),
		RepoIds:         []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession sub with RepoA: %v", err)
	}
	if len(subAResp.GetSession().GetMountedRepos()) != 1 || subAResp.GetSession().GetMountedRepos()[0].GetRepoId() != env.repoA.RepoID {
		t.Fatalf("expected subsession mounted only RepoA, got %+v", subAResp.GetSession().GetMountedRepos())
	}

	// 6. 单父并发上限红线（默认 8）：当前已有 2 个活跃子会话，再建 6 个至满 8 个，第 9 个返回 ResourceExhausted。
	for i := 3; i <= contracts.DefaultMaxSubSessionsPerParent; i++ {
		if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
			Title:           fmt.Sprintf("Sub-%d", i),
			ParentSessionId: parent.GetSessionId(),
		}); err != nil {
			t.Fatalf("create sub %d failed: %v", i, err)
		}
	}
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "Sub-9-Overflow",
		ParentSessionId: parent.GetSessionId(),
	}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted on 9th active subsession, got err=%v", err)
	}

	// 7. ListSessions 过滤验证：默认不含子会话；按 parent_session_id 返回 8 个；include_subsessions=true 返回 9 个。
	defaultList, err := env.pool.ListSessions(env.ctx, &corev1.ListSessionsRequest{})
	if err != nil {
		t.Fatalf("ListSessions default: %v", err)
	}
	if len(defaultList.GetSessions()) != 1 || defaultList.GetSessions()[0].GetSessionId() != parent.GetSessionId() {
		t.Fatalf("default ListSessions should return only top-level session, got %d", len(defaultList.GetSessions()))
	}

	childList, err := env.pool.ListSessions(env.ctx, &corev1.ListSessionsRequest{ParentSessionId: parent.GetSessionId()})
	if err != nil {
		t.Fatalf("ListSessions by parent: %v", err)
	}
	if len(childList.GetSessions()) != contracts.DefaultMaxSubSessionsPerParent {
		t.Fatalf("expected %d child sessions, got %d", contracts.DefaultMaxSubSessionsPerParent, len(childList.GetSessions()))
	}

	allList, err := env.pool.ListSessions(env.ctx, &corev1.ListSessionsRequest{IncludeSubsessions: true})
	if err != nil {
		t.Fatalf("ListSessions include_subsessions: %v", err)
	}
	if len(allList.GetSessions()) != contracts.DefaultMaxSubSessionsPerParent+1 {
		t.Fatalf("expected %d total sessions, got %d", contracts.DefaultMaxSubSessionsPerParent+1, len(allList.GetSessions()))
	}
}

// ==============================
// 集成测试用例 2：MCPToolFilter 会话深度工具过滤与 4 个编排工具
// ==============================

func TestSubSessionMCPToolFilterAndOrchestrationTools(t *testing.T) {
	env := setupSubSessionTestEnv(t)

	// 装配真实 verdor-mcp-bridge 网关并挂接 pool.MCPToolFilter()。
	router := mcpbridge.NewRouter()
	adapter := NewDaemonMCPToolAdapter(env.pool)
	if err := router.RegisterProvider(mcpbridge.ToolProviderEntry{
		Name:     "daemon",
		Provider: adapter,
		Executor: adapter,
	}); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
	bridge, err := mcpbridge.NewServer(mcpbridge.ServerOptions{
		Router:     router,
		ToolFilter: env.pool.MCPToolFilter(),
	})
	if err != nil {
		t.Fatalf("mcpbridge.NewServer: %v", err)
	}
	if err := bridge.Start(env.ctx); err != nil {
		t.Fatalf("bridge.Start: %v", err)
	}
	t.Cleanup(func() { _ = bridge.Close(context.Background()) })
	env.pool.SetMCPBridge(bridge)

	// 创建两个顶层会话（parent 与 outsider）。
	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "Orchestrator",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()

	outsiderResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title: "OutsiderTop",
	})
	if err != nil {
		t.Fatalf("CreateSession outsider: %v", err)
	}
	outsiderID := outsiderResp.GetSession().GetSessionId()

	// 重新签发 Token 以便直接用 HTTP 调网关（验证真实 Bearer 鉴权 + ToolFilter）。
	parentSpec, err := bridge.IssueSession(parentID)
	if err != nil {
		t.Fatalf("IssueSession parent: %v", err)
	}

	// 1. 顶层会话 tools/list 完整包含 4 个编排工具与 request_project_mount。
	topTools := mcpToolsListHTTP(t, parentSpec.EndpointURL, parentSpec.Token)
	for _, want := range []string{
		ToolNameRequestProjectMount,
		ToolNameSpawnSubSession,
		ToolNameListSubSessions,
		ToolNameMessageSubSession,
		ToolNameCancelSubSession,
	} {
		if !topTools[want] {
			t.Fatalf("top-level session should see tool %q, got %v", want, topTools)
		}
	}

	// 2. 顶层会话通过 spawn_subsession 派生一个挂载 RepoA 的子会话。
	spawnRes := mcpToolsCallHTTP(t, parentSpec.EndpointURL, parentSpec.Token, ToolNameSpawnSubSession, map[string]any{
		"title":    "WorkerA",
		"prompt":   "Inspect alpha repository",
		"repo_ids": []string{env.repoA.RepoID},
	})
	if spawnRes.RPCError != nil || spawnRes.IsError {
		t.Fatalf("spawn_subsession failed: %+v", spawnRes)
	}
	var spawnPayload struct {
		SubSessionID string `json:"subsession_id"`
		TurnID       string `json:"turn_id"`
	}
	if err := json.Unmarshal([]byte(spawnRes.Text), &spawnPayload); err != nil || spawnPayload.SubSessionID == "" {
		t.Fatalf("invalid spawn output: %q err=%v", spawnRes.Text, err)
	}
	subID := spawnPayload.SubSessionID

	// 3. 子会话在网关 tools/list 中完全隐藏 4 个编排工具，且 tools/call 盲调被网关拦截！
	subSpec, err := bridge.IssueSession(subID)
	if err != nil {
		t.Fatalf("IssueSession sub: %v", err)
	}
	subTools := mcpToolsListHTTP(t, subSpec.EndpointURL, subSpec.Token)
	if !subTools[ToolNameRequestProjectMount] {
		t.Fatalf("subsession should still see request_project_mount, got %v", subTools)
	}
	for _, forbidden := range []string{
		ToolNameSpawnSubSession,
		ToolNameListSubSessions,
		ToolNameMessageSubSession,
		ToolNameCancelSubSession,
	} {
		if subTools[forbidden] {
			t.Fatalf("subsession must NOT see orchestration tool %q, got %v", forbidden, subTools)
		}
	}
	blockedCall := mcpToolsCallHTTP(t, subSpec.EndpointURL, subSpec.Token, ToolNameSpawnSubSession, map[string]any{
		"prompt": "nested attempt",
	})
	if blockedCall.RPCError == nil {
		t.Fatalf("expected gateway to block subsession tools/call(spawn_subsession), got %+v", blockedCall)
	}

	// 4. 即使绕过网关直接调 adapter.CallTool，服务端二次校验仍返回 FailedPrecondition。
	if _, err := adapter.CallTool(env.ctx, contracts.MCPToolCallRequest{
		SessionID:     subID,
		ToolName:      ToolNameSpawnSubSession,
		ArgumentsJSON: `{"prompt":"bypass attempt"}`,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition from adapter second-line guard, got err=%v", err)
	}

	// 5. list_subsessions / message_subsession / cancel_subsession 及跨父越权拦截。
	if _, err := env.pool.ExecuteMessageSubSessionTool(env.ctx, outsiderID, fmt.Sprintf(`{"subsession_id":%q,"message":"hijack"}`, subID)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for outsider message_subsession, got err=%v", err)
	}
	msgOut, err := env.pool.ExecuteMessageSubSessionTool(env.ctx, parentID, fmt.Sprintf(`{"subsession_id":%q,"message":"focus on tests"}`, subID))
	if err != nil || !strings.Contains(msgOut, subID) {
		t.Fatalf("message_subsession failed: out=%q err=%v", msgOut, err)
	}
	cancelOut, err := env.pool.ExecuteCancelSubSessionTool(env.ctx, parentID, fmt.Sprintf(`{"subsession_id":%q,"reason":"no longer needed"}`, subID))
	if err != nil || !strings.Contains(cancelOut, contracts.SubSessionStateCancelled) {
		t.Fatalf("cancel_subsession failed: out=%q err=%v", cancelOut, err)
	}
	listOut, err := env.pool.ExecuteListSubSessionsTool(env.ctx, parentID)
	if err != nil || !strings.Contains(listOut, subID) || !strings.Contains(listOut, contracts.SubSessionStateCancelled) {
		t.Fatalf("list_subsessions unexpected: out=%q err=%v", listOut, err)
	}
}

// ==============================
// 集成测试用例 3：范围内免审批、越界审批双路由、父代裁决与父子同开
// ==============================

func TestSubSessionMountScopeArbiterDualRoutingAndSyncExpand(t *testing.T) {
	env := setupSubSessionTestEnv(t)

	// 顶层父会话挂载 RepoA（RepoB 已登记但未挂于父会话）。
	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "ParentScope",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	// 无关第三会话（用于验证跨会话审批越权被严阻）。
	thirdResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title: "UnrelatedThird",
	})
	if err != nil {
		t.Fatalf("CreateSession third: %v", err)
	}
	thirdID := thirdResp.GetSession().GetSessionId()

	// 派生 0 挂载子会话。
	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "SubScopeWorker",
		ParentSessionId: parentID,
		SpawnPurpose:    "audit alpha then beta",
	})
	if err != nil {
		t.Fatalf("CreateSession sub: %v", err)
	}
	subID := subResp.GetSession().GetSessionId()
	subProjID := subResp.GetSession().GetProjectId()

	parentHarness := env.harnesses.Session(parentID)
	subHarness := env.harnesses.Session(subID)

	// 1. 尝试挂载未登记路径或伪造 repo_id → PermissionDenied，零审批卡。
	if _, err := env.pool.ExecuteProjectMountTool(env.ctx, subID, "", `{"action":"attach","repo_id":"repo_unregistered","reason":"bad"}`); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for unregistered repo, got %v", err)
	}
	if _, err := env.pool.ExecuteProjectMountTool(env.ctx, subID, "", `{"action":"attach","path":"/etc","reason":"bypass"}`); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for forbidden raw path, got %v", err)
	}

	// 2. 范围内 RepoA 默许直通（零 PendingApproval，且热刷子会话活 Harness allowedPaths）。
	_, beforeSubUpdates := subHarness.SnapshotAllowedPaths()
	autoOut, err := env.pool.ExecuteProjectMountTool(env.ctx, subID, "", fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"need alpha"}`, env.repoA.RepoID))
	if err != nil {
		t.Fatalf("auto-allow attach RepoA failed: %v", err)
	}
	if !strings.Contains(autoOut, `"auto_allowed":true`) {
		t.Fatalf("expected auto_allowed=true output, got %s", autoOut)
	}
	pendingAfterAuto, err := env.store.ListPendingApprovals(env.ctx, subID)
	if err != nil || len(pendingAfterAuto) != 0 {
		t.Fatalf("expected 0 pending approvals after auto-allow mount, got %d err=%v", len(pendingAfterAuto), err)
	}
	subPaths, afterSubUpdates := subHarness.SnapshotAllowedPaths()
	if afterSubUpdates <= beforeSubUpdates || !containsPath(subPaths, env.repoADir) {
		t.Fatalf("expected sub harness allowedPaths hot-updated with repoA, paths=%v calls=%d->%d", subPaths, beforeSubUpdates, afterSubUpdates)
	}

	// 3. 子会话 detach 仅摘除自身，父会话 RepoA 完好无损。
	subProj, _ := env.pm.GetProject(env.ctx, subProjID)
	if len(subProj.Mounts) != 1 {
		t.Fatalf("expected 1 mount on sub project, got %d", len(subProj.Mounts))
	}
	if _, err := env.pool.ExecuteProjectMountTool(env.ctx, subID, "", fmt.Sprintf(`{"action":"detach","mount_id":%q,"reason":"done with alpha"}`, subProj.Mounts[0].MountID)); err != nil {
		t.Fatalf("sub detach failed: %v", err)
	}
	parentProjAfterSubDetach, _ := env.pm.GetProject(env.ctx, parentProjID)
	if len(activeProtoMounts(parentProjAfterSubDetach.Mounts)) != 1 {
		t.Fatalf("sub detach must NOT detach parent mount; parent mounts=%+v", parentProjAfterSubDetach.Mounts)
	}

	// 4. 越界申请 RepoB → 生成 expands_parent_scope=true 审批，路由至父会话 GetSessionSnapshot。
	type mountCallOutcome struct {
		out string
		err error
	}
	expandCh := make(chan mountCallOutcome, 1)
	go func() {
		out, callErr := env.pool.ExecuteProjectMountTool(env.ctx, subID, "", fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"need beta"}`, env.repoB.RepoID))
		expandCh <- mountCallOutcome{out: out, err: callErr}
	}()

	var approvalID string
	waitForCondition(t, 3*time.Second, "parent snapshot aggregates child out-of-scope approval", func() bool {
		snap, serr := env.pool.GetSessionSnapshot(env.ctx, &corev1.GetSessionSnapshotRequest{SessionId: parentID})
		if serr != nil {
			return false
		}
		for _, pa := range snap.GetPendingApprovals() {
			if pa.GetToolName() == ToolNameRequestProjectMount && pa.GetOriginSessionId() == subID && pa.GetExpandsParentScope() {
				approvalID = pa.GetApprovalId()
				return true
			}
		}
		return false
	})

	// 验证子会话状态已持久化为 waiting_approval。
	subStored, err := env.store.GetSession(env.ctx, subID)
	if err != nil || subStored.SubSessionState != contracts.SubSessionStateWaitingApproval {
		t.Fatalf("expected subsession state waiting_approval, got %+v err=%v", subStored, err)
	}

	// 5. 安全红线（incidents/0006）：无关第三会话尝试裁决被拒且不污染审批状态！
	if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
		SessionId:   thirdID,
		ClientCmdId: "third_hijack_1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
			},
		},
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound when unrelated third session attempts to resolve child approval, got %v", err)
	}
	stillPending, err := env.store.ListPendingApprovals(env.ctx, subID)
	if err != nil || len(stillPending) != 1 || stillPending[0].ApprovalID != approvalID {
		t.Fatalf("third session rejection must leave approval untouched in pending state, got %+v err=%v", stillPending, err)
	}

	// 6. 父会话一键代为批准 → 触发父子同开、双侧热刷 allowedPaths、双侧拓扑广播与 scope_expanded 通知！
	_, parentUpdatesBefore := parentHarness.SnapshotAllowedPaths()
	_, subUpdatesBefore := subHarness.SnapshotAllowedPaths()

	resolveResp, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "parent_approve_1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	})
	if err != nil || resolveResp.GetStatus() != corev1.CommandAckStatus_COMMAND_ACK_STATUS_ACCEPTED {
		t.Fatalf("parent resolve approval failed: resp=%+v err=%v", resolveResp, err)
	}

	var outcome mountCallOutcome
	select {
	case outcome = <-expandCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for subsession ExecuteProjectMountTool after parent approval")
	}
	if outcome.err != nil || !strings.Contains(outcome.out, `"expands_parent_scope":true`) {
		t.Fatalf("unexpected sync-expand tool result: out=%q err=%v", outcome.out, outcome.err)
	}

	// 验证父子项目均已挂载 RepoB，且双侧活 Harness allowedPaths 均包含 repoBDir！
	parentPaths, parentUpdatesAfter := parentHarness.SnapshotAllowedPaths()
	subPathsAfter, subUpdatesAfter := subHarness.SnapshotAllowedPaths()
	if parentUpdatesAfter <= parentUpdatesBefore || !containsPath(parentPaths, env.repoBDir) {
		t.Fatalf("parent harness allowedPaths not refreshed with repoB: paths=%v calls=%d->%d", parentPaths, parentUpdatesBefore, parentUpdatesAfter)
	}
	if subUpdatesAfter <= subUpdatesBefore || !containsPath(subPathsAfter, env.repoBDir) {
		t.Fatalf("sub harness allowedPaths not refreshed with repoB: paths=%v calls=%d->%d", subPathsAfter, subUpdatesBefore, subUpdatesAfter)
	}

	// 验证子会话状态已恢复 running，且广播了 scope_expanded 与父子双侧 ProjectTopologyChangedNotice。
	subStoredAfter, _ := env.store.GetSession(env.ctx, subID)
	if subStoredAfter.SubSessionState != contracts.SubSessionStateRunning {
		t.Fatalf("expected subsession state restored to running, got %q", subStoredAfter.SubSessionState)
	}
	var gotParentTopo, gotSubTopo, gotScopeExpanded bool
	for _, f := range collectNoticeHistory(env.noticeBus) {
		if tn := f.GetProjectTopologyChanged(); tn != nil && tn.GetAction() == contracts.MountRevisionActionAttach {
			if tn.GetProjectId() == parentProjID {
				gotParentTopo = true
			}
			if tn.GetProjectId() == subProjID {
				gotSubTopo = true
			}
		}
		if sn := f.GetSubSessionChanged(); sn != nil && sn.GetSessionId() == subID && sn.GetAction() == "scope_expanded" {
			gotScopeExpanded = true
		}
	}
	if !gotParentTopo || !gotSubTopo || !gotScopeExpanded {
		t.Fatalf("missing sync-expand notices: parentTopo=%v subTopo=%v scopeExpanded=%v", gotParentTopo, gotSubTopo, gotScopeExpanded)
	}

	// 7. 越界拒绝分支：子会话申请 RepoC，父会话 DENY → 父子零改动且子会话恢复 running。
	denyCh := make(chan mountCallOutcome, 1)
	go func() {
		out, callErr := env.pool.ExecuteProjectMountTool(env.ctx, subID, "", fmt.Sprintf(`{"action":"attach","repo_id":%q,"reason":"need gamma"}`, env.repoC.RepoID))
		denyCh <- mountCallOutcome{out: out, err: callErr}
	}()
	var denyApprovalID string
	waitForCondition(t, 3*time.Second, "pending approval for repoC", func() bool {
		list, lerr := env.store.ListPendingApprovals(env.ctx, subID)
		if lerr != nil || len(list) == 0 {
			return false
		}
		denyApprovalID = list[0].ApprovalID
		return true
	})
	if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "parent_deny_1",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: denyApprovalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "not needed",
			},
		},
	}); err != nil {
		t.Fatalf("parent deny approval failed: %v", err)
	}
	denyOutcome := <-denyCh
	if status.Code(denyOutcome.err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied on rejected out-of-scope mount, got %v", denyOutcome.err)
	}
	parentAfterDeny, _ := env.pm.GetProject(env.ctx, parentProjID)
	for _, m := range parentAfterDeny.Mounts {
		if m.RepoID == env.repoC.RepoID && m.Status != contracts.MountStatusDetached {
			t.Fatalf("rejected repoC must not be mounted on parent")
		}
	}

	// 8. 子会话 Turn 结算自动流转至 completed 并向父会话投递轻量完成摘要。
	if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "sub_run_1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "summarize beta"},
		},
	}); err != nil {
		t.Fatalf("submit turn on sub: %v", err)
	}
	subHarness.events <- contracts.CanonicalEvent{
		Kind:      contracts.CanonicalEventTextDelta,
		TextDelta: "Beta audit passed cleanly.",
	}
	subHarness.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}

	waitForCondition(t, 3*time.Second, "subsession completed and parent received compact notice", func() bool {
		rec, rerr := env.store.GetSession(env.ctx, subID)
		if rerr != nil || rec.SubSessionState != contracts.SubSessionStateCompleted {
			return false
		}
		snap, serr := env.pool.GetSessionSnapshot(env.ctx, &corev1.GetSessionSnapshotRequest{SessionId: parentID, RecentEventLimit: 20})
		if serr != nil {
			return false
		}
		for _, ev := range snap.GetRecentEvents() {
			if sn := ev.GetSystemNotice(); sn != nil && sn.GetCode() == "subsession_completed" {
				if !strings.HasSuffix(sn.GetMessage(), "("+subID+") completed") {
					t.Fatalf("unexpected completion notice: %q", sn.GetMessage())
				}
				if got := env.pool.getSubSessionSummary(subID).Summary; got != "Beta audit passed cleanly." {
					t.Fatalf("missing child result summary: %q", got)
				}
				return true
			}
		}
		return false
	})
}

// ==============================
// 集成测试用例 4：父卸载级联摘除与父删除级联清理
// ==============================

func TestParentDetachCascadeAndDeleteParentCascade(t *testing.T) {
	env := setupSubSessionTestEnv(t)

	// 注册 MCPBridge 以验证父删除时同步吊销子会话 Token。
	router := mcpbridge.NewRouter()
	bridge, err := mcpbridge.NewServer(mcpbridge.ServerOptions{Router: router})
	if err != nil {
		t.Fatalf("mcpbridge.NewServer: %v", err)
	}
	if err := bridge.Start(env.ctx); err != nil {
		t.Fatalf("bridge.Start: %v", err)
	}
	t.Cleanup(func() { _ = bridge.Close(context.Background()) })
	env.pool.SetMCPBridge(bridge)

	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "CascadeParent",
		RepoIds: []string{env.repoA.RepoID, env.repoB.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	subResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "CascadeSub",
		ParentSessionId: parentID,
		RepoIds:         []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession sub: %v", err)
	}
	subID := subResp.GetSession().GetSessionId()
	subProjID := subResp.GetSession().GetProjectId()

	subSpec, err := bridge.IssueSession(subID)
	if err != nil {
		t.Fatalf("IssueSession sub: %v", err)
	}
	if _, ok := bridge.Authenticate(subSpec.Token); !ok {
		t.Fatalf("expected subsession token valid before delete")
	}

	// 找到父项目上 RepoA 的 mountID。
	parentProj, _ := env.pm.GetProject(env.ctx, parentProjID)
	var parentMountAID string
	for _, m := range parentProj.Mounts {
		if m.RepoID == env.repoA.RepoID && m.Status != contracts.MountStatusDetached {
			parentMountAID = m.MountID
			break
		}
	}

	// 1. 子会话正处于活跃 Turn 时，父卸载 RepoA（force=false）必须被写锁拦截（incidents/0003）。
	if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
		SessionId:   subID,
		ClientCmdId: "sub_busy_write",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "editing repoA"},
		},
	}); err != nil {
		t.Fatalf("submit turn on sub: %v", err)
	}
	projSrv := NewProjectServer(env.pm, env.noticeBus, env.pool)
	if _, err := projSrv.DetachProjectMount(env.ctx, &corev1.DetachProjectMountRequest{
		ProjectId: parentProjID,
		MountId:   parentMountAID,
		Force:     false,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when child has active write turn, got %v", err)
	}

	// 2. 子会话 Turn 结算后卸载父 RepoA → 触发级联摘除，父子均不再含 RepoA，双侧 allowedPaths 均刷新。
	subHarness := env.harnesses.Session(subID)
	subHarness.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventTurnSettled,
		TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	waitForCondition(t, 2*time.Second, "subsession idle", func() bool {
		env.pool.mu.RLock()
		a := env.pool.actors[subID]
		env.pool.mu.RUnlock()
		return a != nil && a.ActiveTurnID() == ""
	})

	if _, err := projSrv.DetachProjectMount(env.ctx, &corev1.DetachProjectMountRequest{
		ProjectId: parentProjID,
		MountId:   parentMountAID,
		Force:     false,
	}); err != nil {
		t.Fatalf("DetachProjectMount with cascade failed: %v", err)
	}
	subProjAfter, _ := env.pm.GetProject(env.ctx, subProjID)
	if len(activeProtoMounts(subProjAfter.Mounts)) != 0 {
		t.Fatalf("expected child RepoA mount cascade-detached, got %+v", subProjAfter.Mounts)
	}
	subPathsAfterDetach, _ := subHarness.SnapshotAllowedPaths()
	if containsPath(subPathsAfterDetach, env.repoADir) {
		t.Fatalf("expected child allowedPaths to revoke repoA after cascade detach, got %v", subPathsAfterDetach)
	}

	// 3. 删除顶层父会话 → 级联清理子会话（关子 Actor、吊销子 Token、删子存储行、广播 deleted 通知）。
	if _, err := env.pool.DeleteSession(env.ctx, &corev1.DeleteSessionRequest{SessionId: parentID}); err != nil {
		t.Fatalf("DeleteSession parent: %v", err)
	}
	if !subHarness.IsClosed() {
		t.Fatalf("expected child harness closed on parent delete")
	}
	if _, ok := bridge.Authenticate(subSpec.Token); ok {
		t.Fatalf("expected child MCP token revoked on parent delete")
	}
	if _, err := env.store.GetSession(env.ctx, subID); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected child session deleted from store, got err=%v", err)
	}
	foundSubDeletedNotice := false
	for _, f := range collectNoticeHistory(env.noticeBus) {
		if n := f.GetSubSessionChanged(); n != nil && n.GetSessionId() == subID && n.GetParentSessionId() == parentID && n.GetAction() == "deleted" {
			foundSubDeletedNotice = true
			break
		}
	}
	if !foundSubDeletedNotice {
		t.Fatalf("expected SubSessionChangedNotice(action=deleted) on parent cascade delete")
	}
}

// ==============================
// 集成测试用例 5：spawn_subsession 越界审批父子同开、存量单仓父会话兼容与自定义并发配额释放
// ==============================

func TestSpawnSubSessionOutOfScopeApprovalAndLegacyParent(t *testing.T) {
	env := setupSubSessionTestEnv(t, WithMaxSubSessionsPerParent(2))

	// 1. 顶层父会话仅挂载 RepoA。
	parentResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:   "SpawnParent",
		RepoIds: []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	parentID := parentResp.GetSession().GetSessionId()
	parentProjID := parentResp.GetSession().GetProjectId()

	// 2. spawn_subsession 携带未登记 repo_id → 立即 PermissionDenied 且零审批卡。
	if _, err := env.pool.ExecuteSpawnSubSessionTool(env.ctx, parentID, `{"title":"Bad","prompt":"do","repo_ids":["repo_nonexistent"]}`); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for unregistered repo in spawn_subsession, got %v", err)
	}

	// 3. spawn_subsession 携带越界 RepoC → 挂起 expands_parent_scope=true 审批，批准后父子同开并启动首轮 Turn。
	type spawnOutcome struct {
		out string
		err error
	}
	spawnCh := make(chan spawnOutcome, 1)
	go func() {
		out, callErr := env.pool.ExecuteSpawnSubSessionTool(env.ctx, parentID, fmt.Sprintf(
			`{"title":"ExpandWorker","prompt":"inspect gamma","repo_ids":[%q,%q]}`,
			env.repoA.RepoID,
			env.repoC.RepoID,
		))
		spawnCh <- spawnOutcome{out: out, err: callErr}
	}()

	var spawnApprovalID string
	waitForCondition(t, 3*time.Second, "spawn_subsession out-of-scope approval pending", func() bool {
		list, lerr := env.store.ListPendingApprovals(env.ctx, parentID)
		if lerr != nil {
			return false
		}
		for _, a := range list {
			if a.ToolName == ToolNameSpawnSubSession && a.ExpandsParentScope {
				spawnApprovalID = a.ApprovalID
				return true
			}
		}
		return false
	})

	if _, err := env.pool.SendSessionCommand(env.ctx, &corev1.SendSessionCommandRequest{
		SessionId:   parentID,
		ClientCmdId: "approve_spawn_expand",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: spawnApprovalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("approve spawn_subsession failed: %v", err)
	}

	res := <-spawnCh
	if res.err != nil {
		t.Fatalf("spawn_subsession sync-expand failed: %v", res.err)
	}
	var payload struct {
		SubSessionID       string   `json:"subsession_id"`
		ProjectID          string   `json:"project_id"`
		ExpandsParentScope bool     `json:"expands_parent_scope"`
		SyncedProjectIDs   []string `json:"synced_project_ids"`
	}
	if err := json.Unmarshal([]byte(res.out), &payload); err != nil || !payload.ExpandsParentScope || payload.SubSessionID == "" {
		t.Fatalf("unexpected spawn_subsession output: %s err=%v", res.out, err)
	}

	// 验证父与子均已挂载 RepoC。
	parentDetails, _ := env.pm.GetProject(env.ctx, parentProjID)
	subDetails, _ := env.pm.GetProject(env.ctx, payload.ProjectID)
	hasRepo := func(d *contracts.ProjectDetails, repoID string) bool {
		if d == nil {
			return false
		}
		for _, m := range d.Mounts {
			if m != nil && m.Status != contracts.MountStatusDetached && m.RepoID == repoID {
				return true
			}
		}
		return false
	}
	if !hasRepo(parentDetails, env.repoC.RepoID) || !hasRepo(subDetails, env.repoC.RepoID) {
		t.Fatalf("expected both parent and sub to mount repoC after spawn sync-expand")
	}

	// 4. 验证自定义并发上限（2）及 cancel_subsession 释放配额。
	sub2Resp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "SecondSub",
		ParentSessionId: parentID,
	})
	if err != nil {
		t.Fatalf("create second sub failed: %v", err)
	}
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "ThirdSubOverflow",
		ParentSessionId: parentID,
	}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted with custom max=2, got %v", err)
	}
	if _, err := env.pool.ExecuteCancelSubSessionTool(env.ctx, parentID, fmt.Sprintf(`{"subsession_id":%q}`, sub2Resp.GetSession().GetSessionId())); err != nil {
		t.Fatalf("cancel second sub: %v", err)
	}
	if _, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "ThirdSubAfterCancel",
		ParentSessionId: parentID,
	}); err != nil {
		t.Fatalf("expected slot freed after cancel_subsession, got %v", err)
	}

	// 5. 存量单仓父会话（ProjectID == "" 且有 WorkspaceRoot == repoADir）兼容性验证。
	legacyParent := &contracts.SessionRecord{
		SessionID:     "sess_legacy_parent",
		ProjectID:     "",
		Title:         "LegacySingleRepoParent",
		WorkspaceRoot: env.repoADir,
		EffectiveCWD:  env.repoADir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: time.Now().UnixMilli(),
		UpdatedUnixMs: time.Now().UnixMilli(),
	}
	if err := env.store.CreateSession(env.ctx, legacyParent); err != nil {
		t.Fatalf("insert legacy parent session: %v", err)
	}
	legacySubResp, err := env.pool.CreateSession(env.ctx, &corev1.CreateSessionRequest{
		Title:           "LegacyChild",
		ParentSessionId: legacyParent.SessionID,
		RepoIds:         []string{env.repoA.RepoID},
	})
	if err != nil {
		t.Fatalf("spawn child from legacy single-repo parent failed: %v", err)
	}
	if len(legacySubResp.GetSession().GetMountedRepos()) != 1 || legacySubResp.GetSession().GetMountedRepos()[0].GetRepoId() != env.repoA.RepoID {
		t.Fatalf("expected legacy child to mount repoA, got %+v", legacySubResp.GetSession().GetMountedRepos())
	}
}

// ==============================
// HTTP JSON-RPC 辅助
// ==============================

type mcpCallHTTPOutcome struct {
	Text     string
	IsError  bool
	RPCError *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
}

func mcpToolsListHTTP(t *testing.T, endpoint, token string) map[string]bool {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
		"params":  map[string]any{},
	})
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP tools/list: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected HTTP status %d", resp.StatusCode)
	}
	var rpcResp struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpcResp); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	if rpcResp.Error != nil {
		t.Fatalf("tools/list rpc error: %+v", rpcResp.Error)
	}
	out := make(map[string]bool, len(rpcResp.Result.Tools))
	for _, item := range rpcResp.Result.Tools {
		out[item.Name] = true
	}
	return out
}

func mcpToolsCallHTTP(t *testing.T, endpoint, token, toolName string, args map[string]any) mcpCallHTTPOutcome {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": args,
		},
	})
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP tools/call: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var rpcResp struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpcResp); err != nil {
		t.Fatalf("decode tools/call: %v", err)
	}
	out := mcpCallHTTPOutcome{
		IsError:  rpcResp.Result.IsError,
		RPCError: rpcResp.Error,
	}
	if len(rpcResp.Result.Content) > 0 {
		out.Text = rpcResp.Result.Content[0].Text
	}
	return out
}

func containsPath(paths []string, want string) bool {
	for _, p := range paths {
		if sameCleanPath(p, want) {
			return true
		}
	}
	return false
}
