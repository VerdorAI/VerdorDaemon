//go:build unix

package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// P0-1：从持久化 Store 恢复历史会话（同时注入 SkillRegistry）绝不发生 p.mu 自身死锁。
func TestPoolRestoreHistoricalSessionWithSkillRegistryNoDeadlock(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()
	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-hist-1",
		Title:         "Historical Session",
		WorkspaceRoot: wsDir,
		EffectiveCWD:  wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("seed historical session: %v", err)
	}

	reg := skills.NewRegistry(skills.Options{})
	harnesses := &mockHarnessProvider{
		factory: func(_ contracts.OpenSessionOptions) *mockHarnessSession {
			return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{
				SupportsSteer: true,
			})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: harnesses,
		Skills:    reg,
	})
	defer func() { _ = pool.Close(ctx) }()

	done := make(chan error, 1)
	go func() {
		_, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
			SessionId:   "sess-hist-1",
			ClientCmdId: "cmd-restore-1",
			Command: &corev1.SendSessionCommandRequest_SubmitTurn{
				SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "hello restored"},
			},
		})
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("restore historical session failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("DEADLOCK: getOrRestoreActor hung while restoring session with SkillRegistry")
	}
}

// P1-2：并发 getOrRestoreActor 恢复同一会话，单飞协调仅签发一次 Token 且不误吊销胜出 Harness 的 Token。
func TestPoolConcurrentRestoreSingleflightPreservesWinnerToken(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()
	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-sf-1",
		Title:         "Singleflight Session",
		WorkspaceRoot: wsDir,
		EffectiveCWD:  wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("seed session: %v", err)
	}

	bridgeSrv, err := mcpbridge.NewServer(mcpbridge.ServerOptions{Router: mcpbridge.NewRouter()})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := bridgeSrv.Start(ctx); err != nil {
		t.Fatalf("Start bridge: %v", err)
	}
	defer func() { _ = bridgeSrv.Close(ctx) }()

	var openCount atomic.Int32
	var issuedToken atomic.Value
	harnesses := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			openCount.Add(1)
			time.Sleep(60 * time.Millisecond)
			if opts.MCPBridge != nil {
				issuedToken.Store(opts.MCPBridge.Token)
			}
			return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{})
		},
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: harnesses,
		MCPBridge: bridgeSrv,
	})
	defer func() { _ = pool.Close(ctx) }()

	const workers = 6
	var wg sync.WaitGroup
	actors := make([]*SessionActor, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			actors[idx], errs[idx] = pool.getOrRestoreActor(ctx, "sess-sf-1")
		}(i)
	}
	wg.Wait()

	if openCount.Load() != 1 {
		t.Fatalf("expected OpenSession called exactly once via singleflight, got %d", openCount.Load())
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d restore failed: %v", i, errs[i])
		}
		if actors[i] != actors[0] {
			t.Fatalf("worker %d got different actor instance", i)
		}
	}
	tok, _ := issuedToken.Load().(string)
	if tok == "" {
		t.Fatalf("expected non-empty MCP bridge token")
	}
	if sid, ok := bridgeSrv.Authenticate(tok); !ok || sid != "sess-sf-1" {
		t.Fatalf("winner token must remain valid after concurrent restore, ok=%v sid=%q", ok, sid)
	}
}

// P1-1：CreateSession 调用 OpenSession 握手期间，回调 ResolveSessionSkillContext 可查到尚未落库的会话。
func TestCreateSessionOpeningContextVisibleDuringOpenSession(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()

	var pool *DaemonCorePool
	var observedWS string
	var callbackErr error
	harnesses := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			_, observedWS, _, callbackErr = pool.ResolveSessionSkillContext(ctx, opts.SessionID)
			return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{})
		},
	}

	pool = NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: harnesses,
	})
	defer func() { _ = pool.Close(ctx) }()

	resp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if callbackErr != nil {
		t.Fatalf("ResolveSessionSkillContext failed during OpenSession handshake: %v", callbackErr)
	}
	if observedWS != wsDir {
		t.Fatalf("expected workspaceRoot=%q during OpenSession, got %q", wsDir, observedWS)
	}
	// 创建完成后 openingSessions 应已清理。
	pool.mu.RLock()
	_, stillOpening := pool.openingSessions[resp.GetSession().GetSessionId()]
	pool.mu.RUnlock()
	if stillOpening {
		t.Fatalf("openingSessions entry leaked after CreateSession returned")
	}
}

// P0-2 & P1-3：外部 MCP 工具审批闭环、审批器缺失 Fail-Closed、以及断线取消后同步清理悬空 pending 审批。
func TestAuthorizeExternalMCPToolApprovalAndCancellationCleanup(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	bus := NewNoticeBus("epoch-ext-apr", time.Second)
	wsDir := t.TempDir()

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		NoticeBus: bus,
		Harnesses: &mockHarnessProvider{
			factory: func(_ contracts.OpenSessionOptions) *mockHarnessSession {
				return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{})
			},
		},
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 1. 审批器缺失时直接 Fail-Closed 拒绝。
	noBrokerPool := &DaemonCorePool{}
	if allowed, _, err := noBrokerPool.AuthorizeExternalMCPTool(ctx, contracts.MCPToolCallRequest{
		SessionID: sid,
		ToolName:  "mcp__srv__exec",
	}, contracts.MCPToolDefinition{Name: "mcp__srv__exec"}); err != nil || allowed {
		t.Fatalf("expected fail-closed deny when approval broker missing, allowed=%v err=%v", allowed, err)
	}

	// 2. 断线取消（ctx.Cancel）：必须同步清理 ApprovalBroker 中的 pending 审批并广播 ApprovalResolved。
	cancelCtx, cancel := context.WithCancel(ctx)
	resCh := make(chan struct {
		allowed bool
		err     error
	}, 1)
	go func() {
		allowed, _, aErr := pool.AuthorizeExternalMCPTool(cancelCtx, contracts.MCPToolCallRequest{
			SessionID:     sid,
			ToolName:      "mcp__srv__danger",
			ArgumentsJSON: `{"cmd":"rm"}`,
		}, contracts.MCPToolDefinition{Name: "mcp__srv__danger", Description: "danger"})
		resCh <- struct {
			allowed bool
			err     error
		}{allowed, aErr}
	}()

	// 等待待审批记录落库。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		pending, _ := pool.Approvals().PendingForSession(ctx, sid)
		if len(pending) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	pendingBefore, _ := pool.Approvals().PendingForSession(ctx, sid)
	if len(pendingBefore) != 1 {
		t.Fatalf("expected 1 pending external MCP approval, got %d", len(pendingBefore))
	}

	cancel()
	got := <-resCh
	if got.allowed || got.err == nil {
		t.Fatalf("expected canceled approval to deny with error, got allowed=%v err=%v", got.allowed, got.err)
	}

	// 断线取消后不得遗留悬空 pending 审批。
	pendingAfter, err := pool.Approvals().PendingForSession(ctx, sid)
	if err != nil {
		t.Fatalf("PendingForSession: %v", err)
	}
	if len(pendingAfter) != 0 {
		t.Fatalf("expected 0 pending approvals after ctx cancel, got %+v", pendingAfter)
	}

	// 3. 正常批准路径：用户点击 ALLOW 后 AuthorizeExternalMCPTool 放行返回 allowed=true。
	allowCh := make(chan struct {
		allowed bool
		err     error
	}, 1)
	go func() {
		allowed, _, aErr := pool.AuthorizeExternalMCPTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     sid,
			ToolName:      "mcp__srv__safe",
			ArgumentsJSON: `{}`,
		}, contracts.MCPToolDefinition{Name: "mcp__srv__safe"})
		allowCh <- struct {
			allowed bool
			err     error
		}{allowed, aErr}
	}()

	var approvalID string
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		pending, _ := pool.Approvals().PendingForSession(ctx, sid)
		if len(pending) == 1 {
			approvalID = pending[0].ApprovalID
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if approvalID == "" {
		t.Fatalf("timed out waiting for external MCP pending approval")
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-allow-ext-mcp",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: approvalID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval(ALLOW): %v", err)
	}

	allowRes := <-allowCh
	if !allowRes.allowed || allowRes.err != nil {
		t.Fatalf("expected external MCP approval allowed=true, got %+v", allowRes)
	}
}

// P0-3：WorkspaceServer.ListSkills 携带 session_id 时，矛盾的 project_id / workspace_root 必须返回 InvalidArgument。
func TestWorkspaceServerListSkillsRejectsConflictingSessionScope(t *testing.T) {
	ctx := context.Background()
	wsA := t.TempDir()
	wsB := t.TempDir()
	if err := os.MkdirAll(filepath.Join(wsA, ".agents", "skills", "skill-a"), 0o755); err != nil {
		t.Fatalf("mkdir skill-a: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsA, ".agents", "skills", "skill-a", "SKILL.md"), []byte("---\nname: skill-a\n---\nA"), 0o644); err != nil {
		t.Fatalf("write skill-a: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(wsB, ".agents", "skills", "skill-b"), 0o755); err != nil {
		t.Fatalf("mkdir skill-b: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsB, ".agents", "skills", "skill-b", "SKILL.md"), []byte("---\nname: skill-b\n---\nB"), 0o644); err != nil {
		t.Fatalf("write skill-b: %v", err)
	}

	reg := skills.NewRegistry(skills.Options{})
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:  newMemStore(),
		Skills: reg,
		Harnesses: &mockHarnessProvider{
			factory: func(_ contracts.OpenSessionOptions) *mockHarnessSession {
				return newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{})
			},
		},
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsA})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	wsSrv := NewWorkspaceServer(nil, pool)

	// 传入矛盾 workspace_root -> 必须返回 codes.InvalidArgument。
	if _, err := wsSrv.ListSkills(ctx, &corev1.ListSkillsRequest{
		SessionId:     sid,
		WorkspaceRoot: wsB,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for conflicting workspace_root, got %v", err)
	}

	// 传入矛盾 project_id -> 必须返回 codes.InvalidArgument。
	if _, err := wsSrv.ListSkills(ctx, &corev1.ListSkillsRequest{
		SessionId: sid,
		ProjectId: "proj-forged",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for conflicting project_id, got %v", err)
	}

	// 仅传 session_id -> 正常返回权威 wsA 的 skill-a。
	resp, err := wsSrv.ListSkills(ctx, &corev1.ListSkillsRequest{SessionId: sid})
	if err != nil {
		t.Fatalf("ListSkills(authoritative): %v", err)
	}
	if len(resp.GetSkills()) != 1 || resp.GetSkills()[0].GetName() != "skill-a" {
		t.Fatalf("expected only skill-a, got %+v", resp.GetSkills())
	}
}

// P1-7：UpdateSessionSkills 磁盘投射失败时必须原子回滚内存开关快照。
func TestUpdateSessionSkillsRollsBackMemoryOnProjectionFailure(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	repoDir := filepath.Join(tmp, "repo")
	projDir := filepath.Join(tmp, "proj")
	outside := filepath.Join(tmp, "outside")
	for _, d := range []string{filepath.Join(repoDir, ".agents", "skills", "s1"), projDir, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	if err := os.WriteFile(filepath.Join(repoDir, ".agents", "skills", "s1", "SKILL.md"), []byte("---\nname: s1\n---\nbody"), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}

	reg := skills.NewRegistry(skills.Options{
		MountProvider: func(_ context.Context, _ string) ([]skills.MountSource, error) {
			return []skills.MountSource{{RepoID: "r1", RootPath: repoDir, Status: contracts.MountStatusActive}}, nil
		},
	})
	store := newMemStore()
	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess-rb",
		ProjectID:     "proj-rb",
		WorkspaceRoot: repoDir,
		EffectiveCWD:  projDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	if _, err := reg.ResolveSessionSkills(ctx, "sess-rb", "proj-rb", repoDir); err != nil {
		t.Fatalf("ResolveSessionSkills: %v", err)
	}
	// 故意将 projDir/.agents 置为指向外部的软链，诱发 ProjectSessionSkills 失败。
	if err := os.Symlink(outside, filepath.Join(projDir, ".agents")); err != nil {
		t.Fatalf("symlink .agents: %v", err)
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:  store,
		Skills: reg,
	})
	defer func() { _ = pool.Close(ctx) }()

	if _, err := pool.UpdateSessionSkills(ctx, &corev1.UpdateSessionSkillsRequest{
		SessionId:          "sess-rb",
		DisabledSkillNames: []string{"s1"},
	}); err == nil {
		t.Fatalf("expected UpdateSessionSkills to fail when projection fails")
	}

	// 验证内存快照已回滚：s1 仍然处于 Enabled == true 且可读。
	if _, err := reg.ReadSkill(ctx, "sess-rb", "s1", ""); err != nil {
		t.Fatalf("expected s1 to remain enabled after rollback, got %v", err)
	}
}

type failingStartTurnHarness struct {
	*mockHarnessSession
	failFirst atomic.Bool
	prompts   []string
	mu        sync.Mutex
}

func (f *failingStartTurnHarness) StartTurn(ctx context.Context, in contracts.TurnInput) (contracts.TurnHandle, error) {
	f.mu.Lock()
	f.prompts = append(f.prompts, in.Prompt)
	f.mu.Unlock()
	if f.failFirst.CompareAndSwap(true, false) {
		return contracts.TurnHandle{}, errors.New("transient harness start failure")
	}
	return f.mockHarnessSession.StartTurn(ctx, in)
}

// P2 #18：StartTurn 失败时不提交 ConsumeSessionDelta，重试成功时仍可收到完整增量通知。
func TestActorSubmitTurnCommitsSkillDeltaOnlyAfterStartTurnSuccess(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(wsDir, ".agents", "skills", "delta-s"), 0o755); err != nil {
		t.Fatalf("mkdir skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, ".agents", "skills", "delta-s", "SKILL.md"), []byte("---\nname: delta-s\ndescription: delta test\n---\nbody"), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}

	reg := skills.NewRegistry(skills.Options{})
	if _, err := reg.ResolveSessionSkills(ctx, "sess-delta", "", wsDir); err != nil {
		t.Fatalf("ResolveSessionSkills: %v", err)
	}
	// 禁用 delta-s 制造一条待消费差集。
	if _, err := reg.UpdateSessionSkills(ctx, "sess-delta", "", wsDir, nil, []string{"delta-s"}); err != nil {
		t.Fatalf("UpdateSessionSkills: %v", err)
	}

	fh := &failingStartTurnHarness{
		mockHarnessSession: newMockHarnessSession(corev1.HarnessKind_HARNESS_KIND_BAMBOO, &corev1.HarnessCapabilities{}),
	}
	fh.failFirst.Store(true)

	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:     "sess-delta",
			WorkspaceRoot: wsDir,
			EffectiveCWD:  wsDir,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		},
		Harness: fh,
		Skills:  reg,
	})
	defer func() { _ = actor.Close(ctx) }()

	// 第一次 StartTurn 失败。
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-delta",
		ClientCmdId: "cmd-fail-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "try 1"},
		},
	}, ClientIdentity{ID: "cli-1"}); err == nil {
		t.Fatalf("expected first StartTurn to fail")
	}

	// 第二次 StartTurn 成功，仍应收到 [Verdor Skills Updated]。
	if _, err := actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess-delta",
		ClientCmdId: "cmd-ok-2",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{
			SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "try 2"},
		},
	}, ClientIdentity{ID: "cli-1"}); err != nil {
		t.Fatalf("expected second StartTurn to succeed, got %v", err)
	}

	fh.mu.Lock()
	defer fh.mu.Unlock()
	if len(fh.prompts) != 2 {
		t.Fatalf("expected 2 prompts recorded, got %d", len(fh.prompts))
	}
	if !containsSubstr(fh.prompts[1], "[Verdor Skills Updated]") || !containsSubstr(fh.prompts[1], "delta-s") {
		t.Fatalf("expected retry Turn prompt to still contain skill delta after failed attempt, got %q", fh.prompts[1])
	}
}

func containsSubstr(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || indexSubstr(s, sub) >= 0)
}

func indexSubstr(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
