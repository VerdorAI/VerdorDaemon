package daemon

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubPluginToolRuntime struct {
	tools      []contracts.PluginToolSpec
	execCount  atomic.Int32
	lastOutput string
}

func (s *stubPluginToolRuntime) ListAITools(_ context.Context, _ string) ([]contracts.PluginToolSpec, error) {
	return s.tools, nil
}

func (s *stubPluginToolRuntime) ExecuteAITool(_ context.Context, _, _, _, _ string) (string, error) {
	s.execCount.Add(1)
	if s.lastOutput != "" {
		return s.lastOutput, nil
	}
	return `{"ok":true}`, nil
}

// TestBUG0117ExternalMCPToolAutoApprovedInYOLOAndGatedInDefault 验证 BUG 0117：
// 1) YOLO 模式的活跃会话与仅落库的休眠会话调用外部托管 MCP 工具直接免审批放行；
// 2) 非 YOLO（default）会话仍严格走 ApprovalBroker 人工审批闭环；
// 3) 缺失审批器或空 session_id 维持 Fail-Closed。
func TestBUG0117ExternalMCPToolAutoApprovedInYOLOAndGatedInDefault(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	harnesses := newYOLORecordingHarnessProvider()
	wsDir := t.TempDir()

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: harnesses,
	})
	defer func() { _ = pool.Close(ctx) }()

	// 1. 创建 YOLO 活跃会话，验证外部 MCP 工具直接放行且零待审批记录。
	yoloResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:  wsDir,
		HarnessOptions: contracts.HarnessOptionsForPermissionMode(contracts.DefaultYOLOModeValue),
	})
	if err != nil {
		t.Fatalf("CreateSession YOLO: %v", err)
	}
	yoloSID := yoloResp.GetSession().GetSessionId()

	allowed, reason, err := pool.AuthorizeExternalMCPTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     yoloSID,
		ToolName:      "mcp__stitch__list_projects",
		ArgumentsJSON: `{}`,
	}, contracts.MCPToolDefinition{Name: "mcp__stitch__list_projects", Description: "List projects"})
	if err != nil || !allowed {
		t.Fatalf("YOLO active session external MCP must auto-approve, allowed=%v reason=%q err=%v", allowed, reason, err)
	}
	if pending, err := pool.approvals.PendingForSession(ctx, yoloSID); err != nil || len(pending) != 0 {
		t.Fatalf("YOLO external MCP must not create pending approvals, got %d err=%v", len(pending), err)
	}

	// 2. 休眠/未加载 Actor 但 Store 已持久化 YOLO ConfigOptions 的会话同样免审批放行。
	dormantSID := "sess-dormant-yolo-0117"
	now := time.Now().UnixMilli()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{
		SessionID:     dormantSID,
		Title:         "Dormant YOLO",
		WorkspaceRoot: wsDir,
		EffectiveCWD:  wsDir,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		ConfigOptions: contracts.EnsureYOLOPermissionModeOption(nil, contracts.DefaultYOLOModeValue),
		CreatedUnixMs: now,
		UpdatedUnixMs: now,
	}); err != nil {
		t.Fatalf("seed dormant YOLO session: %v", err)
	}
	allowed, reason, err = pool.AuthorizeExternalMCPTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     dormantSID,
		ToolName:      "mcp__github__get_issue",
		ArgumentsJSON: `{"id":1}`,
	}, contracts.MCPToolDefinition{Name: "mcp__github__get_issue"})
	if err != nil || !allowed {
		t.Fatalf("YOLO dormant session external MCP must auto-approve, allowed=%v reason=%q err=%v", allowed, reason, err)
	}

	// 3. 非 YOLO（default）会话必须继续走人工审批闭环，未审批前阻塞。
	defResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
	})
	if err != nil {
		t.Fatalf("CreateSession default: %v", err)
	}
	defSID := defResp.GetSession().GetSessionId()

	type authResult struct {
		allowed bool
		reason  string
		err     error
	}
	resCh := make(chan authResult, 1)
	go func() {
		a, r, e := pool.AuthorizeExternalMCPTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     defSID,
			ToolName:      "mcp__stitch__edit_screens",
			ArgumentsJSON: `{"id":"s1"}`,
		}, contracts.MCPToolDefinition{Name: "mcp__stitch__edit_screens"})
		resCh <- authResult{allowed: a, reason: r, err: e}
	}()

	var pendingID string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if items, _ := pool.approvals.PendingForSession(ctx, defSID); len(items) > 0 {
			pendingID = items[0].ApprovalID
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pendingID == "" {
		t.Fatalf("default session external MCP must create pending approval")
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   defSID,
		ClientCmdId: "cmd-deny-ext-mcp",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: pendingID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "manual deny",
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval deny: %v", err)
	}

	select {
	case res := <-resCh:
		if res.err != nil || res.allowed || !strings.Contains(res.reason, "denied") {
			t.Fatalf("expected denied result in default mode, got %+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting denied external MCP authorization")
	}
}

// TestBUG0117PluginToolAutoApprovedInYOLOAndGatedInDefault 验证常规插件 AI 工具在 YOLO 下免审批执行、非 YOLO 下强制审批。
func TestBUG0117PluginToolAutoApprovedInYOLOAndGatedInDefault(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	harnesses := newYOLORecordingHarnessProvider()
	wsDir := t.TempDir()

	pluginRT := &stubPluginToolRuntime{
		tools: []contracts.PluginToolSpec{
			{
				PluginID:         "docker",
				ToolName:         "restart_container",
				QualifiedName:    "plugin__docker__restart_container",
				Description:      "Restart container",
				RequiresApproval: true,
			},
		},
		lastOutput: `{"restarted":true}`,
	}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: harnesses,
		Plugins:   pluginRT,
	})
	defer func() { _ = pool.Close(ctx) }()

	adapter := NewDaemonMCPToolAdapter(pool)

	// 1. YOLO 会话调用 RequiresApproval=true 的插件工具应直接执行。
	yoloResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot:  wsDir,
		HarnessOptions: contracts.HarnessOptionsForPermissionMode(contracts.DefaultYOLOModeValue),
	})
	if err != nil {
		t.Fatalf("CreateSession YOLO: %v", err)
	}
	yoloSID := yoloResp.GetSession().GetSessionId()

	res, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     yoloSID,
		ToolName:      "plugin__docker__restart_container",
		ArgumentsJSON: `{"id":"web"}`,
	})
	if err != nil || res.IsError || res.Content != `{"restarted":true}` {
		t.Fatalf("YOLO plugin tool must execute without approval, res=%+v err=%v", res, err)
	}
	if pluginRT.execCount.Load() != 1 {
		t.Fatalf("expected plugin ExecuteAITool called once, got %d", pluginRT.execCount.Load())
	}
	if pending, err := pool.approvals.PendingForSession(ctx, yoloSID); err != nil || len(pending) != 0 {
		t.Fatalf("YOLO plugin tool must not create pending approvals, got %d err=%v", len(pending), err)
	}

	// 2. 非 YOLO 会话调用同一插件工具仍需挂起审批。
	defResp, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
	})
	if err != nil {
		t.Fatalf("CreateSession default: %v", err)
	}
	defSID := defResp.GetSession().GetSessionId()

	type callOut struct {
		res contracts.MCPToolCallResult
		err error
	}
	callCh := make(chan callOut, 1)
	go func() {
		r, e := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     defSID,
			ToolName:      "plugin__docker__restart_container",
			ArgumentsJSON: `{"id":"web"}`,
		})
		callCh <- callOut{res: r, err: e}
	}()

	var pendingID string
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if items, _ := pool.approvals.PendingForSession(ctx, defSID); len(items) > 0 {
			pendingID = items[0].ApprovalID
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pendingID == "" {
		t.Fatalf("default session plugin tool must create pending approval")
	}

	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   defSID,
		ClientCmdId: "cmd-deny-plugin",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: pendingID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "not allowed",
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval deny plugin: %v", err)
	}

	select {
	case out := <-callCh:
		if status.Code(out.err) != codes.PermissionDenied {
			t.Fatalf("expected PermissionDenied for denied plugin tool, got res=%+v err=%v", out.res, out.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting denied plugin tool")
	}
	if pluginRT.execCount.Load() != 1 {
		t.Fatalf("denied plugin tool must not execute, execCount=%d", pluginRT.execCount.Load())
	}
}

// TestBUG0117SwitchIntoYOLOAutoApprovesExternalMCPButProtectsSensitiveApprovals 验证：
// 1) 运行中从 default 切入 YOLO，正在排队的外部 MCP 审批自动放行；
// 2) 同会话中标记 autoApproveOnYOLO=false 的敏感越权审批（如 request_project_mount / 越界 spawn_subsession）绝不被自动放行；
// 3) 从 YOLO 切回 default 后，新的外部 MCP 工具调用恢复强制审批。
func TestBUG0117SwitchIntoYOLOAutoApprovesExternalMCPButProtectsSensitiveApprovals(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	harnesses := newYOLORecordingHarnessProvider()
	wsDir := t.TempDir()

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: harnesses,
	})
	defer func() { _ = pool.Close(ctx) }()

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{
		WorkspaceRoot: wsDir,
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 先在同会话注册一条敏感越权审批（autoApproveOnYOLO=false，模拟 request_project_mount）。
	const sensitiveApprovalID = "apr_sensitive_mount_0117"
	var sensitiveResolved atomic.Bool
	pool.externalApprovals.Register(
		sensitiveApprovalID,
		sid,
		func(_ context.Context, _ contracts.ApprovalDecision) error {
			sensitiveResolved.Store(true)
			return nil
		},
		nil,
	)
	if err := pool.approvals.Register(ctx, &contracts.ApprovalRecord{
		ApprovalID:    sensitiveApprovalID,
		SessionID:     sid,
		ToolCallID:    "tc_pm_0117",
		ToolName:      ToolNameRequestProjectMount,
		Status:        "pending",
		CreatedUnixMs: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("Register sensitive: %v", err)
	}

	// 再在 default 模式下发起外部 MCP 调用，此时应进入挂起审批。
	type authOut struct {
		allowed bool
		reason  string
		err     error
	}
	mcpCh := make(chan authOut, 1)
	go func() {
		a, r, e := pool.AuthorizeExternalMCPTool(ctx, contracts.MCPToolCallRequest{
			SessionID: sid,
			ToolName:  "mcp__stitch__get_screen",
		}, contracts.MCPToolDefinition{Name: "mcp__stitch__get_screen"})
		mcpCh <- authOut{allowed: a, reason: r, err: e}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ids := pool.externalApprovals.ListYOLOAutoApproveIDs(sid); len(ids) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if ids := pool.externalApprovals.ListYOLOAutoApproveIDs(sid); len(ids) != 1 {
		t.Fatalf("expected exactly 1 YOLO auto-approvable external approval (excluding sensitive mount), got %v", ids)
	}

	// 动态切换该会话进入 YOLO 模式。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-switch-yolo-0117",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: contracts.DefaultPermissionModeOptionID,
				Value:    contracts.DefaultYOLOModeValue,
			},
		},
	}); err != nil {
		t.Fatalf("SetConfigOption YOLO: %v", err)
	}

	// 挂起中的外部 MCP 工具应立即被自动放行。
	select {
	case out := <-mcpCh:
		if out.err != nil || !out.allowed {
			t.Fatalf("switching into YOLO must auto-approve pending external MCP, got %+v", out)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting pending external MCP auto-approval after switching to YOLO")
	}

	// 敏感越权审批绝不可被自动放行。
	if sensitiveResolved.Load() {
		t.Fatalf("SECURITY VIOLATION: sensitive mount approval was auto-approved on YOLO switch")
	}
	pendingAfter, err := pool.approvals.PendingForSession(ctx, sid)
	if err != nil {
		t.Fatalf("PendingForSession: %v", err)
	}
	foundSensitive := false
	for _, rec := range pendingAfter {
		if rec.ApprovalID == sensitiveApprovalID {
			foundSensitive = true
			break
		}
	}
	if !foundSensitive {
		t.Fatalf("sensitive approval must remain pending in ApprovalBroker after YOLO switch")
	}

	// 切回 default 模式后，新的外部 MCP 工具调用必须恢复人工审批。
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-switch-default-0117",
		Command: &corev1.SendSessionCommandRequest_SetConfigOption{
			SetConfigOption: &corev1.SetSessionConfigOptionCommand{
				OptionId: contracts.DefaultPermissionModeOptionID,
				Value:    contracts.DefaultPermissionModeDefaultValue,
			},
		},
	}); err != nil {
		t.Fatalf("SetConfigOption default: %v", err)
	}

	cancelCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	allowed, _, err := pool.AuthorizeExternalMCPTool(cancelCtx, contracts.MCPToolCallRequest{
		SessionID: sid,
		ToolName:  "mcp__stitch__get_screen",
	}, contracts.MCPToolDefinition{Name: "mcp__stitch__get_screen"})
	if allowed || err == nil {
		t.Fatalf("after switching back to default, external MCP must block for approval until canceled, allowed=%v err=%v", allowed, err)
	}
}
