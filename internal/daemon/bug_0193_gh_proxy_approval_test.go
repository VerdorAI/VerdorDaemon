package daemon

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubDynamicApprovalPluginRuntime struct {
	execCalls atomic.Int32
}

func (s *stubDynamicApprovalPluginRuntime) ListAITools(_ context.Context, _ string) ([]contracts.PluginToolSpec, error) {
	return []contracts.PluginToolSpec{
		{
			PluginID:         "verdor-github",
			ToolName:         "gh",
			QualifiedName:    "plugin__verdor-github__gh",
			Description:      "gh proxy",
			RequiresApproval: false,
		},
	}, nil
}

func (s *stubDynamicApprovalPluginRuntime) ExecuteAITool(_ context.Context, _, _, _, inputJSON string) (string, error) {
	s.execCalls.Add(1)
	return `{"ok":true,"input":` + inputJSON + `}`, nil
}

func (s *stubDynamicApprovalPluginRuntime) ToolRequiresApproval(_ context.Context, _, qualifiedName, inputJSON string) bool {
	if qualifiedName != "plugin__verdor-github__gh" {
		return false
	}
	return strings.Contains(inputJSON, "comment") || strings.Contains(inputJSON, "create")
}

func TestBug0193_GHProxyDynamicApprovalAndYOLOBypass(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	wsDir := t.TempDir()
	rt := &stubDynamicApprovalPluginRuntime{}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: &captureHarnessProvider{},
	})
	defer func() { _ = pool.Close(ctx) }()
	pool.SetPluginRuntime(rt)

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir})
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	sid := created.GetSession().GetSessionId()
	adapter := NewDaemonMCPToolAdapter(pool)

	// 1. 普通模式下，只读子命令（check 251）免审批直接执行。
	readRes, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sid,
		ToolName:      "plugin__verdor-github__gh",
		ArgumentsJSON: `{"command":"check 251"}`,
	})
	if err != nil || readRes.IsError || rt.execCalls.Load() != 1 {
		t.Fatalf("expected read-only gh check to execute without approval, res=%+v err=%v calls=%d", readRes, err, rt.execCalls.Load())
	}

	// 2. 普通模式下，写操作子命令（pr comment）触发人工审批，拒绝后不得执行工具。
	writeResCh := make(chan contracts.MCPToolCallResult, 1)
	writeErrCh := make(chan error, 1)
	go func() {
		res, callErr := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
			SessionID:     sid,
			ToolName:      "plugin__verdor-github__gh",
			ArgumentsJSON: `{"command":"pr comment 251 --body LGTM"}`,
		})
		writeResCh <- res
		writeErrCh <- callErr
	}()

	pendingID := waitForPendingApproval(t, pool, sid, "plugin__verdor-github__gh")
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-deny-gh-write",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: pendingID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "denied by user",
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval deny failed: %v", err)
	}
	wRes := <-writeResCh
	wErr := <-writeErrCh
	if status.Code(wErr) != codes.PermissionDenied || !wRes.IsError {
		t.Fatalf("expected denied write gh command PermissionDenied, got res=%+v err=%v", wRes, wErr)
	}
	if rt.execCalls.Load() != 1 {
		t.Fatalf("expected denied write command not to execute, calls=%d", rt.execCalls.Load())
	}

	// 3. 切换为 YOLO 权限模式后，写操作子命令（pr comment）同样直接自动放行，不触发人工审批。
	pool.mu.RLock()
	actor := pool.actors[sid]
	pool.mu.RUnlock()
	if actor == nil {
		t.Fatal("expected live actor for session")
	}
	actor.setPermissionModeMirror([]*corev1.SessionConfigOption{
		{Id: "permission_mode", CurrentValue: "yolo"},
	})

	yoloRes, err := adapter.CallTool(ctx, contracts.MCPToolCallRequest{
		SessionID:     sid,
		ToolName:      "plugin__verdor-github__gh",
		ArgumentsJSON: `{"command":"pr comment 251 --body LGTM"}`,
	})
	if err != nil || yoloRes.IsError || rt.execCalls.Load() != 2 {
		t.Fatalf("expected YOLO write gh command to auto-approve and execute, res=%+v err=%v calls=%d", yoloRes, err, rt.execCalls.Load())
	}
}

func TestBug0193_BambooPluginRuntimeEnforcesApprovalForTopAndSubSession(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	wsDir := t.TempDir()
	rt := &stubDynamicApprovalPluginRuntime{}

	pool := NewDaemonCorePool(CorePoolConfig{
		Store:     store,
		Harnesses: &captureHarnessProvider{},
	})
	defer func() { _ = pool.Close(ctx) }()
	pool.SetPluginRuntime(rt)

	created, err := pool.CreateSession(ctx, &corev1.CreateSessionRequest{WorkspaceRoot: wsDir})
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	sid := created.GetSession().GetSessionId()

	// 覆盖 P0-1：即使是 `pm == nil && subSessionDepth > 0` 的子会话，也必须包装进 projectAwareToolRuntime 走统一审批门禁。
	_, wrappedRT := pool.composeSessionTools(ctx, wsDir, nil, 1)
	if wrappedRT == nil {
		t.Fatal("expected wrapped PluginToolRuntime for sub-session")
	}
	checker, ok := wrappedRT.(contracts.PluginToolApprovalChecker)
	if !ok || !checker.ToolRequiresApproval(ctx, wsDir, "plugin__verdor-github__gh", `{"command":"pr comment 1"}`) {
		t.Fatal("expected wrapped PluginToolRuntime to forward ToolRequiresApproval")
	}

	// 1. Bamboo 普通模式下，只读命令免审批直接执行。
	if _, err := wrappedRT.ExecuteAITool(ctx, wsDir, sid, "plugin__verdor-github__gh", `{"command":"check 251"}`); err != nil {
		t.Fatalf("expected Bamboo read-only gh check to succeed without approval, got %v", err)
	}
	if rt.execCalls.Load() != 1 {
		t.Fatalf("expected execCalls=1, got %d", rt.execCalls.Load())
	}

	// 2. Bamboo 普通模式下，写操作必须挂起人工审批；拒绝后绝不执行底层插件。
	errCh := make(chan error, 1)
	go func() {
		_, callErr := wrappedRT.ExecuteAITool(ctx, wsDir, sid, "plugin__verdor-github__gh", `{"command":"pr comment 251 --body test"}`)
		errCh <- callErr
	}()
	pendingID := waitForPendingApproval(t, pool, sid, "plugin__verdor-github__gh")
	if _, err := pool.SendSessionCommand(ctx, &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-deny-bamboo-gh",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: pendingID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
				Reason:     "blocked in bamboo normal mode",
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval deny failed: %v", err)
	}
	if callErr := <-errCh; status.Code(callErr) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for denied Bamboo plugin write, got %v", callErr)
	}
	if rt.execCalls.Load() != 1 {
		t.Fatalf("expected denied Bamboo write not to execute, calls=%d", rt.execCalls.Load())
	}

	// 3. 切换为 YOLO 后，Bamboo 写操作自动放行。
	pool.mu.RLock()
	actor := pool.actors[sid]
	pool.mu.RUnlock()
	actor.setPermissionModeMirror([]*corev1.SessionConfigOption{
		{Id: "permission_mode", CurrentValue: "yolo"},
	})
	if _, err := wrappedRT.ExecuteAITool(ctx, wsDir, sid, "plugin__verdor-github__gh", `{"command":"pr comment 251 --body yolo"}`); err != nil {
		t.Fatalf("expected Bamboo YOLO write to succeed, got %v", err)
	}
	if rt.execCalls.Load() != 2 {
		t.Fatalf("expected execCalls=2 after YOLO execution, got %d", rt.execCalls.Load())
	}
}
