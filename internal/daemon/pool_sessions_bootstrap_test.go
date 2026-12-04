//go:build unix

package daemon

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeCreateSessionStream struct {
	corev1.SessionService_CreateSessionStreamServer
	ctx    context.Context
	mu     sync.Mutex
	frames []*corev1.CreateSessionStreamFrame
}

func newFakeCreateSessionStream(ctx context.Context) *fakeCreateSessionStream {
	return &fakeCreateSessionStream{ctx: ctx}
}

func (s *fakeCreateSessionStream) Context() context.Context { return s.ctx }

func (s *fakeCreateSessionStream) Send(f *corev1.CreateSessionStreamFrame) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	s.frames = append(s.frames, f)
	s.mu.Unlock()
	return nil
}

func (s *fakeCreateSessionStream) snapshotFrames() []*corev1.CreateSessionStreamFrame {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*corev1.CreateSessionStreamFrame, len(s.frames))
	copy(out, s.frames)
	return out
}

type bootstrapCloseTrackingSession struct {
	*mockHarnessSession
	closed        atomic.Bool
	configOptions []*corev1.SessionConfigOption
}

func (s *bootstrapCloseTrackingSession) Close(_ context.Context) error {
	s.closed.Store(true)
	return nil
}

func (s *bootstrapCloseTrackingSession) ConfigOptions() []*corev1.SessionConfigOption {
	return contracts.CloneSessionConfigOptions(s.configOptions)
}

func (s *bootstrapCloseTrackingSession) SetConfigOption(_ context.Context, _, _ string, _, _ bool) ([]*corev1.SessionConfigOption, error) {
	return contracts.CloneSessionConfigOptions(s.configOptions), nil
}

var _ contracts.ConfigOptionsSession = (*bootstrapCloseTrackingSession)(nil)

type bootstrapMockHarnessProvider struct {
	openFn func(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error)
}

func (p *bootstrapMockHarnessProvider) ListHarnesses(_ context.Context, _ bool) ([]*corev1.HarnessInfo, error) {
	return nil, nil
}

func (p *bootstrapMockHarnessProvider) OpenSession(ctx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
	if p.openFn != nil {
		return p.openFn(ctx, opts)
	}
	return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true}), nil
}

func TestCreateSessionStream_MountedRepoAndWorktree_RealPhaseOrder(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	pm := newMockProjectManager(t.TempDir())
	ws := &mockWorkspace{}
	skills := newStubSkillRegistry([]contracts.SkillRecord{
		{Name: "skill-a", Enabled: true},
		{Name: "skill-b", Enabled: true},
		{Name: "skill-disabled", Enabled: false},
	})
	bridge := newStubMCPBridge("http://127.0.0.1:18080/mcp")
	harnesses := &bootstrapMockHarnessProvider{
		openFn: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
			return &bootstrapCloseTrackingSession{
				mockHarnessSession: newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true}),
				configOptions: []*corev1.SessionConfigOption{
					{Id: "model", Name: "Model", CurrentValue: "gemini-2.5-pro"},
				},
			}, nil
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Projects:  pm,
		Workspace: ws,
		Skills:    skills,
		MCPBridge: bridge,
		Harnesses: harnesses,
	})
	defer func() { _ = pool.Close(ctx) }()

	t.Run("workspace_root with worktree emits full ordered phases", func(t *testing.T) {
		wsDir := t.TempDir()
		stream := newFakeCreateSessionStream(ctx)
		err := pool.CreateSessionStream(&corev1.CreateSessionRequest{
			WorkspaceRoot:  wsDir,
			HarnessKind:    corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			WorktreeMode:   corev1.WorktreeMode_WORKTREE_MODE_AUTO,
			WorktreeBranch: "verdor/cold-start-ui",
		}, stream)
		if err != nil {
			t.Fatalf("CreateSessionStream failed: %v", err)
		}

		frames := stream.snapshotFrames()
		type phaseStatus struct {
			phase  string
			status corev1.BootstrapStepStatus
		}
		var gotSteps []phaseStatus
		var readySess *corev1.SessionSummary
		var wtTarget, skillTarget, launchTarget, handshakeTarget string
		for _, f := range frames {
			if st := f.GetStep(); st != nil {
				gotSteps = append(gotSteps, phaseStatus{phase: st.GetPhase(), status: st.GetStatus()})
				if strings.Contains(st.GetTarget(), "p/") || strings.Contains(st.GetTarget(), ".verdor") {
					t.Fatalf("step %q leaked internal path in target: %q", st.GetPhase(), st.GetTarget())
				}
				if st.GetStatus() == corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED {
					switch st.GetPhase() {
					case "worktree_create":
						wtTarget = st.GetTarget()
					case "skill_mcp_prepare":
						skillTarget = st.GetTarget()
					case "harness_launch":
						launchTarget = st.GetTarget()
					case "acp_handshake":
						handshakeTarget = st.GetTarget()
					}
				}
			}
			if rd := f.GetReady(); rd != nil {
				readySess = rd.GetSession()
			}
		}

		wantSteps := []phaseStatus{
			{"project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING},
			{"project_projection", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED},
			{"worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING},
			{"worktree_create", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED},
			{"skill_mcp_prepare", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING},
			{"skill_mcp_prepare", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED},
			{"harness_launch", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING},
			{"harness_launch", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED},
			{"acp_handshake", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_RUNNING},
			{"acp_handshake", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED},
			{"ready", corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED},
		}
		if len(gotSteps) != len(wantSteps) {
			t.Fatalf("unexpected step count: got %d (%+v), want %d (%+v)", len(gotSteps), gotSteps, len(wantSteps), wantSteps)
		}
		for i := range wantSteps {
			if gotSteps[i] != wantSteps[i] {
				t.Fatalf("step[%d] = %+v, want %+v", i, gotSteps[i], wantSteps[i])
			}
		}

		if wtTarget != "verdor/cold-start-ui" {
			t.Fatalf("worktree_create target = %q, want verdor/cold-start-ui", wtTarget)
		}
		if skillTarget != "2 项技能 · MCP" {
			t.Fatalf("skill_mcp_prepare target = %q, want 2 项技能 · MCP", skillTarget)
		}
		if launchTarget != "Antigravity" || handshakeTarget != "Antigravity" {
			t.Fatalf("provider targets = (%q, %q), want Antigravity", launchTarget, handshakeTarget)
		}
		if readySess == nil || readySess.GetSessionId() == "" || len(readySess.GetConfigOptions()) != 1 {
			t.Fatalf("unexpected ready session summary: %+v", readySess)
		}
	})

	t.Run("mounted repo_ids join display names and skip worktree_create", func(t *testing.T) {
		repoA, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{
			OriginRootPath: t.TempDir(),
			DisplayName:    "RepoAlpha",
		})
		if err != nil {
			t.Fatalf("RegisterRepo A: %v", err)
		}
		repoB, err := pm.RegisterRepo(ctx, contracts.RegisterRepoInput{
			OriginRootPath: t.TempDir(),
			DisplayName:    "RepoBeta",
		})
		if err != nil {
			t.Fatalf("RegisterRepo B: %v", err)
		}

		stream := newFakeCreateSessionStream(ctx)
		err = pool.CreateSessionStream(&corev1.CreateSessionRequest{
			RepoIds:     []string{repoA.RepoID, repoB.RepoID},
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		}, stream)
		if err != nil {
			t.Fatalf("CreateSessionStream failed: %v", err)
		}

		var projTarget string
		for _, f := range stream.snapshotFrames() {
			if st := f.GetStep(); st != nil {
				if st.GetPhase() == "worktree_create" {
					t.Fatalf("worktree_create must be skipped when no worktree created, got %+v", st)
				}
				if st.GetPhase() == "project_projection" && st.GetStatus() == corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED {
					projTarget = st.GetTarget()
				}
				if st.GetPhase() == "harness_launch" && st.GetStatus() == corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED {
					if st.GetTarget() != "Claude Code" {
						t.Fatalf("harness_launch target = %q, want Claude Code", st.GetTarget())
					}
				}
			}
		}
		if projTarget != "RepoAlpha, RepoBeta" {
			t.Fatalf("project_projection target = %q, want %q", projTarget, "RepoAlpha, RepoBeta")
		}
	})
}

func TestCreateSessionStream_ZeroMountFastPath_SkipsWorktreeAndSanitizes(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	pm := newMockProjectManager(t.TempDir())
	harnesses := &bootstrapMockHarnessProvider{}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Projects:  pm,
		Harnesses: harnesses,
	})
	defer func() { _ = pool.Close(ctx) }()

	stream := newFakeCreateSessionStream(ctx)
	err := pool.CreateSessionStream(&corev1.CreateSessionRequest{
		HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
	}, stream)
	if err != nil {
		t.Fatalf("CreateSessionStream 0-mount failed: %v", err)
	}

	var phases []string
	var readySess *corev1.SessionSummary
	for _, f := range stream.snapshotFrames() {
		if st := f.GetStep(); st != nil {
			if st.GetPhase() == "worktree_create" || st.GetPhase() == "harness_launch" || st.GetPhase() == "skill_mcp_prepare" {
				t.Fatalf("0-mount bamboo fast path should skip %q, got %+v", st.GetPhase(), st)
			}
			if strings.Contains(st.GetTarget(), "p/") || strings.Contains(st.GetTarget(), ".verdor") {
				t.Fatalf("leaked internal path in target: %q", st.GetTarget())
			}
			if st.GetStatus() == corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_COMPLETED {
				phases = append(phases, st.GetPhase())
			}
		}
		if rd := f.GetReady(); rd != nil {
			readySess = rd.GetSession()
		}
	}

	wantCompleted := []string{"project_projection", "acp_handshake", "ready"}
	if strings.Join(phases, ",") != strings.Join(wantCompleted, ",") {
		t.Fatalf("completed phases = %v, want %v", phases, wantCompleted)
	}
	if readySess == nil || readySess.GetSessionId() == "" {
		t.Fatalf("expected valid ready session summary, got %+v", readySess)
	}
}

func TestCreateSessionStream_AuthRequired_NoDirtySessionAndCleansRuntime(t *testing.T) {
	ctx := context.Background()
	projBase := t.TempDir()

	cases := []struct {
		name    string
		openErr error
		wantURL string
	}{
		{
			name:    "AUTH_REQUIRED marker with URL and internal path",
			openErr: fmt.Errorf("AUTH_REQUIRED: 请完成账号登录后继续 https://auth.example.com/oauth/start?flow=1 (dir=%s/p/0123456789abcdef)", projBase),
			wantURL: "https://auth.example.com/oauth/start?flow=1",
		},
		{
			name:    "gRPC Unauthenticated code",
			openErr: status.Error(codes.Unauthenticated, "登录过期，请前往 https://accounts.example.com/login 重新授权"),
			wantURL: "https://accounts.example.com/login",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemStore()
			pm := newMockProjectManager(projBase)
			skills := newStubSkillRegistry([]contracts.SkillRecord{{Name: "skill-1", Enabled: true}})
			bridge := newStubMCPBridge("http://127.0.0.1:18081/mcp")
			harnesses := &bootstrapMockHarnessProvider{
				openFn: func(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
					return nil, tc.openErr
				},
			}

			pool := NewDaemonCorePool(CorePoolConfig{
				Store:     store,
				Projects:  pm,
				Skills:    skills,
				MCPBridge: bridge,
				Harnesses: harnesses,
			})
			defer func() { _ = pool.Close(ctx) }()

			stream := newFakeCreateSessionStream(ctx)
			err := pool.CreateSessionStream(&corev1.CreateSessionRequest{
				HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
			}, stream)
			if err != nil {
				t.Fatalf("expected nil stream error on auth required, got %v", err)
			}

			var (
				failedStep *corev1.BootstrapStepEvent
				authEv     *corev1.BootstrapAuthRequiredEvent
				readyEv    *corev1.BootstrapReadyEvent
			)
			for _, f := range stream.snapshotFrames() {
				if st := f.GetStep(); st != nil && st.GetStatus() == corev1.BootstrapStepStatus_BOOTSTRAP_STEP_STATUS_FAILED {
					failedStep = st
				}
				if ae := f.GetAuthRequired(); ae != nil {
					authEv = ae
				}
				if rd := f.GetReady(); rd != nil {
					readyEv = rd
				}
			}

			if readyEv != nil {
				t.Fatalf("expected no BootstrapReadyEvent on AUTH_REQUIRED, got %+v", readyEv)
			}
			if failedStep == nil || failedStep.GetPhase() != "acp_handshake" {
				t.Fatalf("expected acp_handshake FAILED step, got %+v", failedStep)
			}
			if authEv == nil {
				t.Fatal("expected BootstrapAuthRequiredEvent, got nil")
			}
			if authEv.GetProviderId() != "antigravity" || authEv.GetProviderName() != "Antigravity" || authEv.GetFailedPhase() != "acp_handshake" {
				t.Fatalf("unexpected auth event metadata: %+v", authEv)
			}
			if authEv.GetAuthUrl() != tc.wantURL {
				t.Fatalf("AuthUrl = %q, want %q", authEv.GetAuthUrl(), tc.wantURL)
			}
			if strings.Contains(authEv.GetReason(), "AUTH_REQUIRED") || strings.Contains(authEv.GetReason(), "p/") || strings.Contains(authEv.GetReason(), projBase) {
				t.Fatalf("auth reason leaked raw code/path: %q", authEv.GetReason())
			}

			listed, err := pool.ListSessions(ctx, &corev1.ListSessionsRequest{IncludeSubsessions: true})
			if err != nil {
				t.Fatalf("ListSessions: %v", err)
			}
			if len(listed.GetSessions()) != 0 {
				t.Fatalf("expected 0 dirty sessions in store, got %d", len(listed.GetSessions()))
			}
			pool.mu.RLock()
			actorCount := len(pool.actors)
			pool.mu.RUnlock()
			if actorCount != 0 {
				t.Fatalf("expected 0 registered actors, got %d", actorCount)
			}
			if len(bridge.tokens) != 0 || len(bridge.revoked) != 1 {
				t.Fatalf("expected MCP bridge token revoked, tokens=%v revoked=%v", bridge.tokens, bridge.revoked)
			}
			if len(skills.cleanupCalls) != 1 {
				t.Fatalf("expected 1 skill cleanup call, got %d", len(skills.cleanupCalls))
			}
		})
	}
}

func TestCreateSessionStream_ContextCancelMidOpen_CleansUpSubprojectAndRuntime(t *testing.T) {
	t.Run("cancelled while OpenSession blocks", func(t *testing.T) {
		ctx := context.Background()
		store := newMemStore()
		pm := newMockProjectManager(t.TempDir())
		skills := newStubSkillRegistry([]contracts.SkillRecord{{Name: "skill-1", Enabled: true}})
		bridge := newStubMCPBridge("http://127.0.0.1:18082/mcp")

		enteredOpen := make(chan struct{})
		harnesses := &bootstrapMockHarnessProvider{
			openFn: func(openCtx context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
				if opts.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
					return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{}), nil
				}
				close(enteredOpen)
				<-openCtx.Done()
				return nil, openCtx.Err()
			},
		}

		pool := NewDaemonCorePool(CorePoolConfig{
			Store:     store,
			Projects:  pm,
			Skills:    skills,
			MCPBridge: bridge,
			Harnesses: harnesses,
		})
		defer func() { _ = pool.Close(ctx) }()

		parentResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		})
		if err != nil {
			t.Fatalf("create parent session: %v", err)
		}
		parentID := parentResp.GetSession().GetSessionId()

		streamCtx, cancel := context.WithCancel(ctx)
		stream := newFakeCreateSessionStream(streamCtx)
		errCh := make(chan error, 1)
		go func() {
			errCh <- pool.CreateSessionStream(&corev1.CreateSessionRequest{
				ParentSessionId: parentID,
				HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
			}, stream)
		}()

		select {
		case <-enteredOpen:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for OpenSession")
		}
		cancel()

		streamErr := <-errCh
		if status.Code(streamErr) != codes.Canceled {
			t.Fatalf("expected codes.Canceled, got %v", streamErr)
		}

		listed, err := pool.ListSessions(ctx, &corev1.ListSessionsRequest{IncludeSubsessions: true})
		if err != nil {
			t.Fatalf("ListSessions: %v", err)
		}
		if len(listed.GetSessions()) != 1 || listed.GetSessions()[0].GetSessionId() != parentID {
			t.Fatalf("expected only parent session in store, got %+v", listed.GetSessions())
		}
		projs, _, err := pm.ListProjects(ctx, true, 0, 0)
		if err != nil {
			t.Fatalf("ListProjects: %v", err)
		}
		if len(projs) != 1 {
			t.Fatalf("expected orphan subproject deleted (only 1 parent project left), got %d", len(projs))
		}
		if len(bridge.tokens) != 1 {
			t.Fatalf("expected only parent bridge token remaining, got %v", bridge.tokens)
		}
		if len(skills.cleanupCalls) != 1 {
			t.Fatalf("expected 1 cleanup call for cancelled subsession, got %d", len(skills.cleanupCalls))
		}
	})

	t.Run("cancelled concurrently right as OpenSession returns session closes hSess", func(t *testing.T) {
		ctx := context.Background()
		store := newMemStore()
		pm := newMockProjectManager(t.TempDir())
		bridge := newStubMCPBridge("http://127.0.0.1:18083/mcp")

		streamCtx, cancel := context.WithCancel(ctx)
		var openedSess *bootstrapCloseTrackingSession
		harnesses := &bootstrapMockHarnessProvider{
			openFn: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
				openedSess = &bootstrapCloseTrackingSession{
					mockHarnessSession: newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{}),
				}
				cancel()
				return openedSess, nil
			},
		}

		pool := NewDaemonCorePool(CorePoolConfig{
			Store:     store,
			Projects:  pm,
			MCPBridge: bridge,
			Harnesses: harnesses,
		})
		defer func() { _ = pool.Close(ctx) }()

		stream := newFakeCreateSessionStream(streamCtx)
		streamErr := pool.CreateSessionStream(&corev1.CreateSessionRequest{
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		}, stream)
		if status.Code(streamErr) != codes.Canceled {
			t.Fatalf("expected codes.Canceled, got %v", streamErr)
		}
		if openedSess == nil || !openedSess.closed.Load() {
			t.Fatal("expected opened HarnessSession to be closed on concurrent cancellation")
		}
		listed, err := pool.ListSessions(ctx, &corev1.ListSessionsRequest{IncludeSubsessions: true})
		if err != nil {
			t.Fatalf("ListSessions: %v", err)
		}
		if len(listed.GetSessions()) != 0 {
			t.Fatalf("expected 0 sessions in store, got %d", len(listed.GetSessions()))
		}
		if len(bridge.tokens) != 0 {
			t.Fatalf("expected 0 active MCP tokens, got %v", bridge.tokens)
		}
	})
}

func TestCreateSession_UnaryBackwardCompatible_AndSessionServerDelegation(t *testing.T) {
	ctx := context.Background()

	t.Run("SessionServer returns Unavailable when pool is nil", func(t *testing.T) {
		srv := NewSessionServer(nil)
		err := srv.CreateSessionStream(&corev1.CreateSessionRequest{}, newFakeCreateSessionStream(ctx))
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected codes.Unavailable, got %v", err)
		}
	})

	t.Run("unary CreateSession preserves error return on AUTH_REQUIRED and success response", func(t *testing.T) {
		store := newMemStore()
		pm := newMockProjectManager(t.TempDir())
		var shouldFail atomic.Bool
		shouldFail.Store(true)

		harnesses := &bootstrapMockHarnessProvider{
			openFn: func(_ context.Context, opts contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
				if shouldFail.Load() {
					return nil, status.Error(codes.Unauthenticated, "AUTH_REQUIRED: please login")
				}
				return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{SupportsStreaming: true}), nil
			},
		}

		pool := NewDaemonCorePool(CorePoolConfig{
			Store:     store,
			Projects:  pm,
			Harnesses: harnesses,
		})
		defer func() { _ = pool.Close(ctx) }()
		srv := NewSessionServer(pool)

		// 1. Unary CreateSession 遇 AUTH_REQUIRED 仍直接返回 gRPC 错误且不写库。
		_, err := srv.CreateSession(ctx, &corev1.CreateSessionRequest{
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		})
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected codes.Unauthenticated from unary CreateSession, got %v", err)
		}
		listed, _ := pool.ListSessions(ctx, &corev1.ListSessionsRequest{IncludeSubsessions: true})
		if len(listed.GetSessions()) != 0 {
			t.Fatalf("expected 0 sessions in store after failed unary CreateSession, got %d", len(listed.GetSessions()))
		}

		// 2. Unary CreateSession 正常成功且返回 CreateSessionResponse；SessionServer.CreateSessionStream 也正常工作。
		shouldFail.Store(false)
		unaryResp, err := srv.CreateSession(ctx, &corev1.CreateSessionRequest{
			Title:       "Unary OK",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		})
		if err != nil {
			t.Fatalf("unary CreateSession failed: %v", err)
		}
		if unaryResp.GetSession().GetTitle() != "Unary OK" {
			t.Fatalf("unexpected unary session title: %+v", unaryResp.GetSession())
		}

		stream := newFakeCreateSessionStream(ctx)
		if err := srv.CreateSessionStream(&corev1.CreateSessionRequest{
			Title:       "Stream OK",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		}, stream); err != nil {
			t.Fatalf("SessionServer.CreateSessionStream failed: %v", err)
		}
		var gotReady bool
		for _, f := range stream.snapshotFrames() {
			if rd := f.GetReady(); rd != nil && rd.GetSession().GetTitle() == "Stream OK" {
				gotReady = true
			}
		}
		if !gotReady {
			t.Fatal("expected BootstrapReadyEvent from SessionServer.CreateSessionStream")
		}
	})
}

type failOnReadyStream struct {
	*fakeCreateSessionStream
	readyErr error
}

func (s *failOnReadyStream) Send(f *corev1.CreateSessionStreamFrame) error {
	if f.GetReady() != nil && s.readyErr != nil {
		return s.readyErr
	}
	return s.fakeCreateSessionStream.Send(f)
}

func TestCreateSessionStream_ReadySendFailureAndTopLevelProjectCleanup(t *testing.T) {
	ctx := context.Background()

	t.Run("Ready frame Send failure rolls back persisted session, actor, and newly created project", func(t *testing.T) {
		store := newMemStore()
		pm := newMockProjectManager(t.TempDir())
		harnesses := &bootstrapMockHarnessProvider{}
		pool := NewDaemonCorePool(CorePoolConfig{
			Store:     store,
			Projects:  pm,
			Harnesses: harnesses,
		})
		defer func() { _ = pool.Close(ctx) }()

		stream := &failOnReadyStream{
			fakeCreateSessionStream: newFakeCreateSessionStream(ctx),
			readyErr:                status.Error(codes.Canceled, "client disconnected before ready"),
		}
		err := pool.CreateSessionStream(&corev1.CreateSessionRequest{
			Title:       "Rollback Ready",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		}, stream)
		if status.Code(err) != codes.Canceled {
			t.Fatalf("expected codes.Canceled on Ready send failure, got %v", err)
		}

		listed, _ := pool.ListSessions(ctx, &corev1.ListSessionsRequest{IncludeSubsessions: true})
		if len(listed.GetSessions()) != 0 {
			t.Fatalf("expected 0 sessions after Ready send rollback, got %d", len(listed.GetSessions()))
		}
		projects, _, _ := pm.ListProjects(ctx, false, 100, 0)
		if len(projects) != 0 {
			t.Fatalf("expected 0 orphaned top-level projects after Ready send rollback, got %d", len(projects))
		}
		pool.mu.RLock()
		actorCount := len(pool.actors)
		pool.mu.RUnlock()
		if actorCount != 0 {
			t.Fatalf("expected 0 active actors after Ready send rollback, got %d", actorCount)
		}
	})

	t.Run("AUTH_REQUIRED on newly created top-level project cleans up project and leaves 0 sessions", func(t *testing.T) {
		store := newMemStore()
		pm := newMockProjectManager(t.TempDir())
		harnesses := &bootstrapMockHarnessProvider{
			openFn: func(_ context.Context, _ contracts.OpenSessionOptions) (contracts.HarnessSession, error) {
				return nil, fmt.Errorf("open harness antigravity: antigravity auth required: Antigravity 尚未登录（未在 /tmp/test/.gemini 检测到认证凭据），请先运行 `agy --login` 完成授权，或在设置中切换为 passthrough 模式")
			},
		}
		pool := NewDaemonCorePool(CorePoolConfig{
			Store:     store,
			Projects:  pm,
			Harnesses: harnesses,
		})
		defer func() { _ = pool.Close(ctx) }()

		stream := newFakeCreateSessionStream(ctx)
		if err := pool.CreateSessionStream(&corev1.CreateSessionRequest{
			Title:       "Top Auth Cleanup",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		}, stream); err != nil {
			t.Fatalf("unexpected stream error: %v", err)
		}

		projects, _, _ := pm.ListProjects(ctx, false, 100, 0)
		if len(projects) != 0 {
			t.Fatalf("expected 0 orphaned projects after AUTH_REQUIRED, got %d", len(projects))
		}
		var authReason string
		for _, f := range stream.snapshotFrames() {
			if ar := f.GetAuthRequired(); ar != nil {
				authReason = ar.GetReason()
			}
		}
		if strings.Contains(authReason, "agy --login") || strings.Contains(authReason, "passthrough") || strings.Contains(authReason, "/tmp/") {
			t.Fatalf("authReason leaked CLI/path/passthrough jargon: %q", authReason)
		}
	})
}
