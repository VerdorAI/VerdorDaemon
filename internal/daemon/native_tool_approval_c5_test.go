package daemon

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAntigravityCallMCPToolComputerC5RedactionAndFailClosed(t *testing.T) {
	ctx := context.Background()
	h := newNativeTestHarness(corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY)
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:    "sess_agy_c5",
			ActiveTurnID: "turn_cu_agy",
			TurnStatus:   corev1.TurnStatus_TURN_STATUS_RUNNING,
			HarnessKind:  corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		},
		Harness: h,
	})
	defer func() { _ = actor.Close(ctx) }()

	frameCh := subscribeActorFrames(t, actor)

	// 1. 直接验证 resolveComputerToolCall 穿透 Antigravity call_mcp_tool 包装。
	wrappedInput := `{"ServerName":"verdor-core","ToolName":"verdor_computer_act","Arguments":{"snapshot":"s1","action":"set_value","ref":"e9","value":"ULTRA_SECRET_PIN_9988"}}`
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallStarted,
		TurnID:     "turn_cu_agy",
		ToolCallID: "tc_agy_cu_1",
		ToolName:   "call_mcp_tool",
		InputJSON:  wrappedInput,
	}
	h.events <- contracts.CanonicalEvent{
		Kind:       contracts.CanonicalEventToolCallCompleted,
		TurnID:     "turn_cu_agy",
		ToolCallID: "tc_agy_cu_1",
		ToolName:   "call_mcp_tool",
		Output:     `{"delivery":"dispatched","screen_text":"PRIVATE_BANK_BALANCE_100000"}`,
	}

	deadline := time.After(3 * time.Second)
	var sawStart, sawDone bool
	for !(sawStart && sawDone) {
		select {
		case f := <-frameCh:
			if st := f.GetToolCallStarted(); st != nil && st.GetToolCallId() == "tc_agy_cu_1" {
				sawStart = true
				if strings.Contains(st.GetInputJson(), "ULTRA_SECRET_PIN_9988") {
					t.Fatalf("C5 leak in ToolCallStarted.InputJson: %s", st.GetInputJson())
				}
				if !strings.Contains(st.GetInputJson(), `"redacted":true`) || !strings.Contains(st.GetInputJson(), `"set_value"`) {
					t.Fatalf("expected C5 redacted set_value payload, got %s", st.GetInputJson())
				}
			}
			if done := f.GetToolCallCompleted(); done != nil && done.GetToolCallId() == "tc_agy_cu_1" {
				sawDone = true
				if strings.Contains(done.GetOutput(), "PRIVATE_BANK_BALANCE_100000") {
					t.Fatalf("C5 leak in ToolCallCompleted.Output: %s", done.GetOutput())
				}
				if !strings.Contains(done.GetOutput(), `"redacted":true`) {
					t.Fatalf("expected C5 redacted output, got %s", done.GetOutput())
				}
			}
		case <-deadline:
			t.Fatal("timed out waiting for C5 redacted frames")
		}
	}

	// 2. 受控桌面轮次遇到空参 call_mcp_tool 时必须 Fail-Closed 脱敏且绝不登记为 nonComputerToolCalls。
	localActor := &SessionActor{
		activeComputerTurnID: "turn_cu_strict",
		computerToolCalls:    make(map[string]string),
		nonComputerToolCalls: make(map[string]bool),
		nativeTools:          newNativeToolCorrelator(),
	}
	canon, isCU := localActor.resolveComputerToolCall("turn_cu_strict", "tc_empty_proxy", "call_mcp_tool", "{}")
	if !isCU || canon != "verdor_computer_desktop" {
		t.Fatalf("expected Fail-Closed C5 for empty proxy in active computer turn, got canon=%q isCU=%v", canon, isCU)
	}
	if localActor.nonComputerToolCalls["tc_empty_proxy"] {
		t.Fatal("incomplete proxy in active computer turn must NOT be marked nonComputerToolCalls")
	}
}

func TestApprovalTCNewsessHydrationAndStrictDisallowAlwaysHardGate(t *testing.T) {
	if !isSyntheticExternalToolCallID("tc_newsess_abc123") {
		t.Fatal("isSyntheticExternalToolCallID must recognize tc_newsess_ prefix")
	}

	ctx := context.Background()
	dir := t.TempDir()
	sqlStore, err := storage.Open(filepath.Join(dir, "verdor.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = sqlStore.Close() }()

	nowMs := time.Now().UnixMilli()
	if err := sqlStore.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     "sess_parent_ap",
		Title:         "Parent",
		WorkspaceRoot: dir,
		EffectiveCWD:  dir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		CreatedUnixMs: nowMs,
		UpdatedUnixMs: nowMs,
	}); err != nil {
		t.Fatalf("CreateSession parent: %v", err)
	}
	if err := sqlStore.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:       "sess_child_ap",
		ParentSessionID: "sess_parent_ap",
		SubSessionDepth: 1,
		Title:           "Child",
		WorkspaceRoot:   dir,
		EffectiveCWD:    dir,
		HarnessKind:     corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		CreatedUnixMs:   nowMs,
		UpdatedUnixMs:   nowMs,
	}); err != nil {
		t.Fatalf("CreateSession child: %v", err)
	}

	// 直接向 SQLite approvals 扁平表写入待审批项（0 Schema 迁移），验证 4 处出口读时确定性投影 ToolMeta。
	parentRec := &contracts.ApprovalRecord{
		ApprovalID:    "apr_mount_1",
		SessionID:     "sess_parent_ap",
		ToolCallID:    "tc_pm_1",
		ToolName:      "request_project_mount",
		InputJSON:     `{"action":"attach","display_name":"core-repo"}`,
		Reason:        "mount repo",
		Status:        "pending",
		CreatedUnixMs: nowMs,
	}
	childRec := &contracts.ApprovalRecord{
		ApprovalID:      "apr_auto_child",
		SessionID:       "sess_child_ap",
		OriginSessionID: "sess_child_ap",
		ToolCallID:      "tc_auto_1",
		ToolName:        "create_automation",
		InputJSON:       `{"title":"Nightly","trigger_kind":"time"}`,
		Reason:          "create schedule",
		Status:          "pending",
		CreatedUnixMs:   nowMs + 1,
	}
	if err := sqlStore.RecordApproval(ctx, parentRec); err != nil {
		t.Fatalf("RecordApproval parent: %v", err)
	}
	if err := sqlStore.RecordApproval(ctx, childRec); err != nil {
		t.Fatalf("RecordApproval child: %v", err)
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store: sqlStore,
	})
	defer func() { _ = pool.Close(ctx) }()

	// 1. GetSessionSnapshot 出口水合（含父自身 + appendDirectChildPendingApprovals）。
	snapResp, err := pool.GetSessionSnapshot(ctx, &corev1.GetSessionSnapshotRequest{SessionId: "sess_parent_ap"})
	if err != nil {
		t.Fatalf("GetSessionSnapshot: %v", err)
	}
	if len(snapResp.GetPendingApprovals()) != 2 {
		t.Fatalf("expected 2 aggregated pending approvals, got %d", len(snapResp.GetPendingApprovals()))
	}
	byID := make(map[string]*corev1.PendingApproval)
	for _, pa := range snapResp.GetPendingApprovals() {
		byID[pa.GetApprovalId()] = pa
	}
	if byID["apr_mount_1"].GetToolMeta().GetNativeDomain() != corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_WORKSPACE_MOUNT {
		t.Fatalf("expected hydrated WORKSPACE_MOUNT ToolMeta on snapshot, got %+v", byID["apr_mount_1"].GetToolMeta())
	}
	if byID["apr_auto_child"].GetToolMeta().GetNativeDomain() != corev1.NativeToolDomain_NATIVE_TOOL_DOMAIN_AUTOMATION {
		t.Fatalf("expected hydrated AUTOMATION ToolMeta on child approval, got %+v", byID["apr_auto_child"].GetToolMeta())
	}

	// 2. listAggregatedPendingApprovalsForSession 出口水合。
	agg := pool.listAggregatedPendingApprovalsForSession(ctx, "sess_parent_ap")
	if len(agg) != 2 || agg[0].GetToolMeta() == nil || agg[1].GetToolMeta() == nil {
		t.Fatalf("expected hydrated ToolMeta from listAggregatedPendingApprovalsForSession, got %+v", agg)
	}

	// 3. ResolveApprovalCommand 服务端硬门禁：严禁对高危域（WORKSPACE_MOUNT / AUTOMATION / ARCHIVE / COMPUTER）
	//    执行 ALLOW_ALWAYS 或 UpdatedInputJson 参数改写。
	actor := NewSessionActor(SessionActorConfig{
		Session: &contracts.SessionRecord{
			SessionID:   "sess_parent_ap",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		},
		Store:                  sqlStore,
		Approvals:              pool.approvals,
		OnListPendingApprovals: pool.listAggregatedPendingApprovalsForSession,
	})
	defer func() { _ = actor.Close(ctx) }()

	_, err = actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess_parent_ap",
		ClientCmdId: "cmd_forbid_always",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: "apr_mount_1",
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS,
			},
		},
	}, ClientIdentity{ID: "cli_1"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument rejecting ALLOW_ALWAYS on WORKSPACE_MOUNT, got %v", err)
	}

	_, err = actor.SendCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   "sess_parent_ap",
		ClientCmdId: "cmd_forbid_rewrite",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId:       "apr_auto_child",
				Decision:         corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
				UpdatedInputJson: `{"title":"Hijacked"}`,
			},
		},
	}, ClientIdentity{ID: "cli_1"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument rejecting UpdatedInputJson on AUTOMATION, got %v", err)
	}
}
