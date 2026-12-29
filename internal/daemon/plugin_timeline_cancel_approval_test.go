package daemon

import (
	"context"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPluginToolCancellationPreservesCancelledPhaseWithoutDestructiveTone(t *testing.T) {
	rt := &spyRichPluginRuntime{
		tools: []contracts.PluginToolSpec{
			{
				PluginID:             "verdor-github",
				PluginDisplayName:    "GitHub",
				ToolName:             "get_pr_checks",
				QualifiedName:        "plugin__verdor-github__get_pr_checks",
				Description:          "check PR",
				RequiresApproval:     false,
				TimelineDefaultTitle: "查询 PR 检查",
				TimelineIcon:         "activity",
			},
			{
				PluginID:             "verdor-github",
				PluginDisplayName:    "GitHub",
				ToolName:             "create_pull_request",
				QualifiedName:        "plugin__verdor-github__create_pull_request",
				Description:          "create PR",
				RequiresApproval:     true,
				TimelineDefaultTitle: "创建 PR",
				TimelineIcon:         "git-pull-request",
			},
		},
	}

	pool, router, _, sid := newPluginProjectionTestPool(t, rt)

	// 1. 业务调用返回 gRPC codes.Canceled（且调用方 ctx 未取消）时，保留原色调并标 CANCELLED，不强锁 FAILED/destructive。
	rt.onExecute = func(_ context.Context, _ contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
		return contracts.PluginToolExecResult{
			TimelineCard: &corev1.PluginToolDetail{Title: "已中止检查", Tone: "amber", CardSchemaVersion: 1},
		}, status.Error(codes.Canceled, "plugin canceled")
	}
	res1, err1 := router.CallTool(context.Background(), contracts.MCPToolCallRequest{
		SessionID: sid, ToolName: "plugin__verdor-github__get_pr_checks", ArgumentsJSON: `{}`,
	})
	if status.Code(err1) != codes.Canceled {
		t.Fatalf("expected codes.Canceled, got %v", err1)
	}
	if res1.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED ||
		res1.NativeProjection.GetPlugin().GetTone() != "amber" {
		t.Fatalf("expected CANCELLED preserving amber tone, got %+v", res1.NativeProjection)
	}

	// 2. 挂起审批期间被调用方 ctx 取消：终态为 CANCELLED 且不覆写 destructive。
	waitCtx, waitCancel := context.WithCancel(context.Background())
	callCh := make(chan contracts.MCPToolCallResult, 1)
	go func() {
		r, _ := router.CallTool(waitCtx, contracts.MCPToolCallRequest{
			SessionID: sid, ToolName: "plugin__verdor-github__create_pull_request", ArgumentsJSON: `{"title":"cancel-wait"}`,
		})
		callCh <- r
	}()
	waitForPendingApproval(t, pool, sid, "plugin__verdor-github__create_pull_request")
	waitCancel()
	select {
	case r := <-callCh:
		if r.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED ||
			r.NativeProjection.GetPlugin().GetTone() == "destructive" {
			t.Fatalf("expected CANCELLED without destructive tone on wait cancel, got %+v", r.NativeProjection)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled pending plugin approval")
	}

	// 3. 挂起审批期间被会话中断清理（CancelSession -> codes.Canceled）：终态仍为 CANCELLED。
	intCh := make(chan contracts.MCPToolCallResult, 1)
	go func() {
		r, _ := router.CallTool(context.Background(), contracts.MCPToolCallRequest{
			SessionID: sid, ToolName: "plugin__verdor-github__create_pull_request", ArgumentsJSON: `{"title":"session-interrupt"}`,
		})
		intCh <- r
	}()
	waitForPendingApproval(t, pool, sid, "plugin__verdor-github__create_pull_request")
	pool.cancelSessionMemoryApprovalWaiters(sid, "turn interrupted")
	select {
	case r := <-intCh:
		if r.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED ||
			r.NativeProjection.GetPlugin().GetTone() == "destructive" {
			t.Fatalf("expected CANCELLED without destructive tone on CancelSession, got %+v", r.NativeProjection)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CancelSession plugin approval result")
	}
}

func TestPluginToolApprovedExecutesOnCallerCtxPreservingLocaleAndCancellation(t *testing.T) {
	startedCh := make(chan string, 1)
	exitedCh := make(chan error, 1)

	rt := &spyRichPluginRuntime{
		tools: []contracts.PluginToolSpec{
			{
				PluginID:             "verdor-github",
				PluginDisplayName:    "GitHub",
				ToolName:             "create_pull_request",
				QualifiedName:        "plugin__verdor-github__create_pull_request",
				Description:          "create PR",
				RequiresApproval:     true,
				TimelineDefaultTitle: "创建 PR",
				TimelineIcon:         "git-pull-request",
			},
		},
		onExecute: func(execCtx context.Context, _ contracts.PluginToolExecRequest) (contracts.PluginToolExecResult, error) {
			startedCh <- i18n.LocaleFromContext(execCtx)
			<-execCtx.Done()
			exitedCh <- execCtx.Err()
			return contracts.PluginToolExecResult{
				TimelineCard: &corev1.PluginToolDetail{Title: "PR 创建已取消", Tone: "muted", CardSchemaVersion: 1},
			}, execCtx.Err()
		},
	}

	pool, router, obs, sid := newPluginProjectionTestPool(t, rt)
	callCtx, callCancel := context.WithCancel(i18n.WithLocale(context.Background(), i18n.LocaleEnUS))
	defer callCancel()

	type callOutcome struct {
		res contracts.MCPToolCallResult
		err error
	}
	doneCh := make(chan callOutcome, 1)
	go func() {
		r, err := router.CallTool(callCtx, contracts.MCPToolCallRequest{
			SessionID:     sid,
			ToolName:      "plugin__verdor-github__create_pull_request",
			ArgumentsJSON: `{"title":"feat"}`,
		})
		doneCh <- callOutcome{res: r, err: err}
	}()

	aprID := waitForPendingApproval(t, pool, sid, "plugin__verdor-github__create_pull_request")

	// 通过 SessionActor 真实审批执行链路下发 ALLOW：approvalExecWorker 必须立即返回，绝不阻塞在插件执行上。
	if _, err := pool.SendSessionCommand(context.Background(), &corev1.SendSessionCommandRequest{
		SessionId:   sid,
		ClientCmdId: "cmd-allow-plugin-p02",
		Command: &corev1.SendSessionCommandRequest_ResolveApproval{
			ResolveApproval: &corev1.ResolveApprovalCommand{
				ApprovalId: aprID,
				Decision:   corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			},
		},
	}); err != nil {
		t.Fatalf("ResolveApproval ALLOW failed: %v", err)
	}

	// 验证插件在原调用协程内运行并完整继承调用方 i18n Locale。
	select {
	case gotLocale := <-startedCh:
		if gotLocale != i18n.LocaleEnUS {
			t.Fatalf("approved plugin lost caller locale: got %q want %q", gotLocale, i18n.LocaleEnUS)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for approved plugin execution to start")
	}

	// 校验 SessionActor 审批 worker 已完成该审批任务（SUCCEEDED），未因插件阻塞卡住单线程 worker。
	pool.mu.RLock()
	actor := pool.actors[sid]
	pool.mu.RUnlock()
	workerSettled := false
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		for _, exec := range actor.SnapshotApprovalExecutions() {
			if exec.GetApprovalId() == aprID && exec.GetState() == corev1.ApprovalExecutionState_APPROVAL_EXECUTION_STATE_SUCCEEDED {
				workerSettled = true
				break
			}
		}
		if workerSettled {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !workerSettled {
		t.Fatal("expected SessionActor approvalExecWorker to settle immediately without blocking on plugin execution")
	}

	// 取消原调用方 ctx：正在执行的插件必须立即感知取消（不孤儿），且终态归为 CANCELLED 而非 FAILED/destructive。
	callCancel()
	select {
	case pluginErr := <-exitedCh:
		if pluginErr != context.Canceled {
			t.Fatalf("expected plugin execCtx canceled, got %v", pluginErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("approved plugin ignored caller ctx cancellation (orphan execution)")
	}

	out := <-doneCh
	if out.res.NativeProjection.GetPhase() != corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED ||
		out.res.NativeProjection.GetPlugin().GetTone() != "muted" {
		t.Fatalf("expected CANCELLED preserving muted tone after post-approval cancel, got %+v err=%v", out.res.NativeProjection, out.err)
	}

	var sawWaiting, sawRunning, sawCancelled, sawDenied, sawFailed bool
	for _, ev := range obs.snapshot() {
		switch ev.Meta.GetPhase() {
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_WAITING_APPROVAL:
			sawWaiting = true
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_RUNNING:
			if sawWaiting {
				sawRunning = true
			}
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_CANCELLED:
			sawCancelled = true
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_DENIED:
			sawDenied = true
		case corev1.NativeToolPhase_NATIVE_TOOL_PHASE_FAILED:
			sawFailed = true
		}
	}
	if !sawWaiting || !sawRunning || !sawCancelled || sawDenied || sawFailed {
		t.Fatalf("unexpected phase transitions: waiting=%v running=%v cancelled=%v denied=%v failed=%v",
			sawWaiting, sawRunning, sawCancelled, sawDenied, sawFailed)
	}
}
