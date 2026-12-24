//go:build unix

package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func extractErrorInfoReason(err error) string {
	st, ok := status.FromError(err)
	if !ok {
		return ""
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info != nil {
			return info.GetReason()
		}
	}
	return ""
}

func setupArchiveMCPTestPool(t *testing.T, customStore contracts.Store) (*DaemonCorePool, contracts.Store, *mockHarnessProvider, *DaemonMCPToolAdapter) {
	t.Helper()
	st := customStore
	if st == nil {
		st = newMemStore()
	}
	prov := &mockHarnessProvider{
		factory: func(opts contracts.OpenSessionOptions) *mockHarnessSession {
			return newMockHarnessSession(opts.HarnessKind, &corev1.HarnessCapabilities{
				SupportsStreaming: true,
				SupportsSteer:     true,
				SupportsFollowUp:  true,
			})
		},
	}
	pool := NewDaemonCorePool(CorePoolConfig{
		Store:             st,
		Harnesses:         prov,
		DaemonEpoch:       "epoch-archive-mcp",
		HeartbeatInterval: 30 * time.Second,
	})
	t.Cleanup(func() { _ = pool.Close(context.Background()) })
	return pool, st, prov, NewDaemonMCPToolAdapter(pool)
}

func resolveApprovalCmd(t *testing.T, ctx context.Context, pool *DaemonCorePool, sid, cmdID, aprID string, kind corev1.ApprovalDecisionKind, reason string) {
	t.Helper()
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: cmdID,
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{ApprovalId: aprID, Decision: kind, Reason: reason},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval(%s): %v", cmdID, err)
	}
}

// TestRequestSessionArchiveMCPBoundariesAndPermissions 验证四条硬安全边界与审批载荷脱敏：
// SubSession 屏蔽/拒调、伪造 session_id 忽略、禁 AI 强删（ARCHIVE_AI_FORCE_FORBIDDEN）、p/<hash> 脱敏与预检降级。
func TestRequestSessionArchiveMCPBoundariesAndPermissions(t *testing.T) {
	ctx := context.Background()
	pool, _, _, adapter := setupArchiveMCPTestPool(t, nil)
	wsDir := t.TempDir()

	topResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir, Title: "TopMain"})
	if err != nil {
		t.Fatalf("CreateSession top: %v", err)
	}
	topSID := topResp.GetSession().GetSessionId()

	victimResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir, Title: "Victim"})
	if err != nil {
		t.Fatalf("CreateSession victim: %v", err)
	}
	victimSID := victimResp.GetSession().GetSessionId()

	subResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir, Title: "SubWorker", ParentSessionId: topSID,
	})
	if err != nil {
		t.Fatalf("CreateSession sub: %v", err)
	}
	subSID := subResp.GetSession().GetSessionId()

	// 1. 顶层会话可见且 RequiresApproval=true；SubSession 在 ListTools 与 MCPToolFilter 均隐藏且 CallTool 被拒。
	topDefs, err := adapter.ListTools(ctx, topSID)
	if err != nil {
		t.Fatalf("ListTools top: %v", err)
	}
	foundTop := false
	for _, d := range topDefs {
		if d.Name == MCPToolRequestSessionArchive {
			foundTop = true
			if !d.RequiresApproval {
				t.Fatalf("request_session_archive must enforce RequiresApproval=true")
			}
		}
	}
	if !foundTop {
		t.Fatalf("top-level session must see %s", MCPToolRequestSessionArchive)
	}

	subDefs, err := adapter.ListTools(ctx, subSID)
	if err != nil {
		t.Fatalf("ListTools sub: %v", err)
	}
	for _, d := range subDefs {
		if d.Name == MCPToolRequestSessionArchive {
			t.Fatalf("subsession must NOT see %s in ListTools", MCPToolRequestSessionArchive)
		}
	}
	filter := pool.MCPToolFilter()
	if got := filter(ctx, subSID, []contracts.MCPToolDefinition{BuiltinSessionArchiveMCPToolDef()}); len(got) != 0 {
		t.Fatalf("MCPToolFilter must hide %s from subsession", MCPToolRequestSessionArchive)
	}
	if got := filter(ctx, topSID, []contracts.MCPToolDefinition{BuiltinSessionArchiveMCPToolDef()}); len(got) != 1 {
		t.Fatalf("MCPToolFilter must keep %s for top-level session", MCPToolRequestSessionArchive)
	}
	if _, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: subSID, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"sub attempt"}`,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("subsession CallTool must fail with PermissionDenied, got %v", err)
	}

	// 2. 禁止 AI 触发无快照强制删树与非法 worktree_action。
	for _, bad := range []string{"force_remove_without_snapshot", "ARCHIVE_WORKTREE_ACTION_FORCE_REMOVE_WITHOUT_SNAPSHOT", "force"} {
		_, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: topSID, ToolName: MCPToolRequestSessionArchive,
			ArgumentsJSON: `{"reason":"cleanup","worktree_action":"` + bad + `"}`,
		})
		if status.Code(err) != codes.PermissionDenied || extractErrorInfoReason(err) != string(contracts.ReasonArchiveAIForceForbidden) {
			t.Fatalf("action %q want PermissionDenied/%s, got %v (%q)", bad, contracts.ReasonArchiveAIForceForbidden, status.Code(err), extractErrorInfoReason(err))
		}
	}
	if _, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: topSID, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"x","worktree_action":"invalid_mode"}`,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid worktree_action must return InvalidArgument, got %v", err)
	}

	// 3. 伪造 session_id 忽略、预检载荷脱敏剥离 p/<hash>、预检 Unimplemented 安全降级。
	cleanupPreview := pool.setPreviewArchiveHookForTest(func(_ context.Context, req *corev1.PreviewArchiveSessionRequest) (*corev1.PreviewArchiveSessionResponse, error) {
		if len(req.GetSessionIds()) != 1 || req.GetSessionIds()[0] != topSID {
			t.Errorf("preview queried %v, want [%s]", req.GetSessionIds(), topSID)
		}
		return &corev1.PreviewArchiveSessionResponse{
			SnapshotRetentionDays: 30,
			Items: []*corev1.ArchiveSessionPreviewItem{{
				SessionId: topSID, HighestRisk: corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_NOTICE, IsRunning: true,
				MainRepos: []*corev1.ArchiveMainRepoNotice{{MountKey: "m1", MountAlias: "Docs", CurrentBranch: "main", IsDirty: true, ChangedFileCount: 2}},
				Worktrees: []*corev1.ArchiveWorktreePreview{{
					MountKey: "m2", MountAlias: "Desktop", WorktreeBranch: "feat/archive", MainBranch: "main",
					CanSnapshot: true, RiskLevel: corev1.ArchiveRiskLevel_ARCHIVE_RISK_LEVEL_SAFE,
					RiskDetail: "ok /Users/dev/.verdor/daemon/p/639900e20bd69715/Desktop", RecommendedAction: corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_SNAPSHOT_AND_REMOVE,
				}},
			}},
		}, nil
	})
	defer cleanupPreview()

	callDone := make(chan error, 1)
	go func() {
		_, callErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: topSID, ToolName: MCPToolRequestSessionArchive,
			ArgumentsJSON: `{"session_id":"` + victimSID + `","reason":"检查 /Users/dev/.verdor/daemon/p/639900e20bd69715/repo 完毕"}`,
		})
		callDone <- callErr
	}()

	aprID := waitForPendingApproval(t, pool, topSID, MCPToolRequestSessionArchive)
	if vp, _ := pool.approvals.PendingForSession(ctx, victimSID); len(vp) != 0 {
		t.Fatalf("forged session_id must NOT receive approval, got %+v", vp)
	}
	pendingTop, _ := pool.approvals.PendingForSession(ctx, topSID)
	if len(pendingTop) != 1 || strings.Contains(pendingTop[0].InputJSON, "639900e20bd69715") || strings.Contains(pendingTop[0].Reason, "639900e20bd69715") {
		t.Fatalf("approval payload leaked projection hash: %+v", pendingTop)
	}
	var payload archiveApprovalPayload
	if err := json.Unmarshal([]byte(pendingTop[0].InputJSON), &payload); err != nil || !payload.Preview.Available || len(payload.Preview.MainRepos) != 1 || len(payload.Preview.Worktrees) != 1 {
		t.Fatalf("unexpected approval payload: %+v err=%v", payload, err)
	}
	resolveApprovalCmd(t, ctx, pool, topSID, "deny-preview", aprID, corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY, "")
	if callErr := <-callDone; callErr != nil {
		t.Fatalf("denied call returned error: %v", callErr)
	}

	cleanupPreview()
	fbCtx, fbCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer fbCancel()
	_, _ = adapter.CallTool(fbCtx, contracts.MCPToolCallRequest{
		SessionID: topSID, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"fallback preview"}`,
	})
}

// TestRequestSessionArchiveMCPYOLONeverBypassesApproval 验证 YOLO 模式下与切入 YOLO 时均强制人工审批且拒绝保持活跃。
func TestRequestSessionArchiveMCPYOLONeverBypassesApproval(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Harnesses: newYOLORecordingHarnessProvider()})
	defer func() { _ = pool.Close(ctx) }()
	adapter := NewDaemonMCPToolAdapter(pool)
	wsDir := t.TempDir()

	yoloResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir, HarnessOptions: contracts.HarnessOptionsForPermissionMode(contracts.DefaultYOLOModeValue),
	})
	if err != nil {
		t.Fatalf("CreateSession YOLO: %v", err)
	}
	yoloSID := yoloResp.GetSession().GetSessionId()

	type callOut struct {
		res contracts.MCPToolCallResult
		err error
	}
	resCh := make(chan callOut, 1)
	go func() {
		r, e := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: yoloSID, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"done in YOLO"}`,
		})
		resCh <- callOut{res: r, err: e}
	}()

	aprID := waitForPendingApproval(t, pool, yoloSID, MCPToolRequestSessionArchive)
	if ids := pool.externalApprovals.ListYOLOAutoApproveIDs(yoloSID); len(ids) != 0 {
		t.Fatalf("request_session_archive must not be YOLO auto-approvable: %v", ids)
	}
	resolveApprovalCmd(t, ctx, pool, yoloSID, "deny-yolo", aprID, corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY, "keep open")

	select {
	case out := <-resCh:
		var body map[string]any
		if out.err != nil || out.res.IsError || json.Unmarshal([]byte(out.res.Content), &body) != nil || body["approved"] != false || body["status"] != "denied" {
			t.Fatalf("unexpected denied output: res=%+v err=%v", out.res, out.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting denied result")
	}
	if pool.actors[yoloSID].SnapshotRuntimeState().GetTurnEndArchivePending() {
		t.Fatalf("denied archive must keep turn_end_archive_pending=false")
	}

	// 等待审批期间从 default 切入 YOLO 也不得自动放行。
	defResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir})
	if err != nil {
		t.Fatalf("CreateSession default: %v", err)
	}
	defSID := defResp.GetSession().GetSessionId()
	defCtx, defCancel := context.WithCancel(ctx)
	defDone := make(chan struct{})
	go func() {
		defer close(defDone)
		_, _ = adapter.CallTool(defCtx, contracts.MCPToolCallRequest{
			SessionID: defSID, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"mid-switch"}`,
		})
	}()
	defAprID := waitForPendingApproval(t, pool, defSID, MCPToolRequestSessionArchive)
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: defSID, ClientCmdId: "switch-yolo",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{OptionId: contracts.DefaultPermissionModeOptionID, Value: contracts.DefaultYOLOModeValue},
		},
	}); err != nil {
		t.Fatalf("SetConfigOption YOLO: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if pending, err := pool.approvals.PendingForSession(ctx, defSID); err != nil || len(pending) != 1 || pending[0].ApprovalID != defAprID {
		t.Fatalf("SECURITY VIOLATION: archive approval was auto-approved on YOLO switch: %+v err=%v", pending, err)
	}
	defCancel()
	<-defDone
}

// TestRequestSessionArchiveMCPApproveIdempotentAndTurnEndAutoArchive 验证完整正流：
// 同意审批 -> scheduled_after_turn & RuntimeStateChanged -> 同轮幂等 already_scheduled -> 回合结束异步归档（含真实 SQLite 无死锁回归）。
func TestRequestSessionArchiveMCPApproveIdempotentAndTurnEndAutoArchive(t *testing.T) {
	ctx := context.Background()
	pool, _, prov, adapter := setupArchiveMCPTestPool(t, nil)

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: t.TempDir(), Title: "AutoArchive"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	var (
		mu          sync.Mutex
		gotReq      *corev1.ArchiveSessionRequest
		gotReason   string
		archiveDone = make(chan struct{}, 1)
	)
	defer pool.setTurnEndArchiveHookForTest(func(aCtx context.Context, req *corev1.ArchiveSessionRequest) (*corev1.ArchiveSessionResponse, error) {
		mu.Lock()
		gotReq = req
		gotReason = archiveReasonFromContext(aCtx)
		mu.Unlock()
		select {
		case archiveDone <- struct{}{}:
		default:
		}
		return &corev1.ArchiveSessionResponse{}, nil
	})()

	wCtx, wCancel := context.WithCancel(withClient(ctx, "desktop", "c1"))
	defer wCancel()
	stream := newFakeSessionStream(wCtx, false)
	go func() { _ = pool.WatchSession(&corev1.WatchSessionRequest{SessionId: sid}, stream) }()
	waitDaemonFrame(t, stream.recvCh, func(f *corev1.SessionServerFrame) bool { return f.GetWatchAttached() != nil }, "WatchAttached")

	ack, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId: sid, ClientCmdId: "turn-1",
		Command: &corev1.SendSessionCommandRequest_SubmitTurn{SubmitTurn: &corev1.SubmitTurnCommand{Prompt: "wrap up"}},
	})
	if err != nil {
		t.Fatalf("SubmitTurn: %v", err)
	}
	turnID := ack.GetTurnId()

	type callOut struct {
		res contracts.MCPToolCallResult
		err error
	}
	callCh := make(chan callOut, 1)
	go func() {
		r, e := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID: sid, ToolName: MCPToolRequestSessionArchive,
			ArgumentsJSON: `{"reason":"任务已完成","worktree_action":"keep_worktree"}`,
		})
		callCh <- callOut{res: r, err: e}
	}()

	aprID := waitForPendingApproval(t, pool, sid, MCPToolRequestSessionArchive)
	resolveApprovalCmd(t, ctx, pool, sid, "allow-1", aprID, corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW, "")

	out := <-callCh
	var body map[string]any
	if out.err != nil || out.res.IsError || json.Unmarshal([]byte(out.res.Content), &body) != nil ||
		body["approved"] != true || body["status"] != "scheduled_after_turn" || body["worktree_action"] != "keep_worktree" {
		t.Fatalf("unexpected allow response: res=%+v err=%v", out.res, out.err)
	}

	rsFrame := waitDaemonFrame(t, stream.recvCh, func(f *corev1.SessionServerFrame) bool {
		return f.GetRuntimeStateChanged().GetRuntimeState().GetTurnEndArchivePending()
	}, "RuntimeStateChanged(pending=true)")
	if rsFrame.GetRuntimeStateChanged().GetRuntimeState().GetTurnEndArchiveAction() != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE {
		t.Fatalf("unexpected RuntimeState action: %v", rsFrame.GetRuntimeStateChanged().GetRuntimeState().GetTurnEndArchiveAction())
	}

	// 同轮二次调用幂等返回 already_scheduled，不重复弹审批卡。
	dupRes, dupErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID: sid, ToolName: MCPToolRequestSessionArchive, ArgumentsJSON: `{"reason":"dup"}`,
	})
	var dupBody map[string]any
	if dupErr != nil || json.Unmarshal([]byte(dupRes.Content), &dupBody) != nil || dupBody["approved"] != true || dupBody["status"] != "already_scheduled" {
		t.Fatalf("expected already_scheduled, got res=%+v err=%v", dupRes, dupErr)
	}
	if pending, _ := pool.approvals.PendingForSession(ctx, sid); len(pending) != 0 {
		t.Fatalf("duplicate call must not create pending approvals")
	}

	prov.last.events <- contracts.CanonicalEvent{
		Kind: contracts.CanonicalEventTurnSettled, TurnID: turnID, TurnStatus: corev1.TurnStatus_TURN_STATUS_COMPLETED,
	}
	select {
	case <-archiveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting async ArchiveSession")
	}
	mu.Lock()
	defer mu.Unlock()
	if gotReq == nil || gotReq.GetSessionId() != sid || gotReq.GetForce() || gotReq.GetConfirmDiscardUntrackedOrUnsnapshotable() ||
		gotReq.GetWorktreeAction() != corev1.ArchiveWorktreeAction_ARCHIVE_WORKTREE_ACTION_KEEP_WORKTREE || gotReason != "ai_requested" {
		t.Fatalf("unexpected archive invocation: req=%+v reason=%q", gotReq, gotReason)
	}
}
