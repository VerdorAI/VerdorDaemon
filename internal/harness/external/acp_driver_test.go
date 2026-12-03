package external_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
)

func TestACPSessionFullLifecycleAllowAndDeny(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
	}

	// 已配置合法二进制时 Probe 返回可用与准确能力声明。
	info := drv.Probe(context.Background(), cfg)
	if !info.Available || info.Kind != corev1.HarnessKind_HARNESS_KIND_ACP {
		t.Fatalf("expected ACP probe available, got %+v", info)
	}
	if info.Capabilities.SupportsSteer || info.Capabilities.SupportsFollowUp || !info.Capabilities.SupportsToolApproval {
		t.Fatalf("unexpected ACP capabilities: %+v", info.Capabilities)
	}

	// 未配置命令时 Probe 诚实返回不可用与诊断原因。
	t.Setenv(external.EnvACPCommand, "")
	unavail := drv.Probe(context.Background(), nil)
	if unavail.Available || unavail.UnavailableReason == "" {
		t.Fatalf("expected unconfigured ACP probe unavailable, got %+v", unavail)
	}

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-acp-1",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("ACP Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if sess.ExternalSessionID() != "mock-acp-sess-1" {
		t.Fatalf("expected external session ID mock-acp-sess-1, got %q", sess.ExternalSessionID())
	}
	if !errors.Is(sess.Steer(context.Background(), "hi"), contracts.ErrUnsupported) {
		t.Fatalf("expected Steer to return ErrUnsupported")
	}
	if !errors.Is(sess.FollowUp(context.Background(), "hi"), contracts.ErrUnsupported) {
		t.Fatalf("expected FollowUp to return ErrUnsupported")
	}

	// 回合 1：思考增量、文本增量与工具审批 ALLOW。
	handle, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-allow",
		Prompt: "stream_and_approve",
	})
	if err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	if handle.TurnID != "turn-allow" {
		t.Fatalf("unexpected turn handle: %+v", handle)
	}

	approvalEv, preEvents := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested
	})
	if approvalEv.ToolCallID != "tc-1" || approvalEv.ApprovalID == "" {
		t.Fatalf("unexpected approval event: %+v", approvalEv)
	}

	var gotThinking, gotText strings.Builder
	gotToolStarted := false
	for _, ev := range preEvents {
		switch ev.Kind {
		case contracts.CanonicalEventThinkingDelta:
			gotThinking.WriteString(ev.ThinkingDelta)
		case contracts.CanonicalEventTextDelta:
			gotText.WriteString(ev.TextDelta)
		case contracts.CanonicalEventToolCallStarted:
			gotToolStarted = true
		}
	}
	if gotThinking.String() != "analyzing request" || gotText.String() != "hello verdor" || !gotToolStarted {
		t.Fatalf("missing streamed events: thinking=%q text=%q toolStarted=%v", gotThinking.String(), gotText.String(), gotToolStarted)
	}

	if err := sess.ResolveApproval(context.Background(), approvalEv.ApprovalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
	}); err != nil {
		t.Fatalf("ResolveApproval(ALLOW) failed: %v", err)
	}

	settledEv, postEvents := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settledEv.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected TURN_STATUS_COMPLETED, got %v (err=%s)", settledEv.TurnStatus, settledEv.ErrorMessage)
	}
	if settledEv.Usage == nil || settledEv.Usage.InputTokens != 120 || settledEv.Usage.OutputTokens != 45 || settledEv.Usage.ThoughtTokens != 88 {
		t.Fatalf("unexpected settled usage: %+v", settledEv.Usage)
	}
	foundAllowedTool := false
	for _, ev := range postEvents {
		if ev.Kind == contracts.CanonicalEventToolCallCompleted && !ev.IsError && strings.Contains(ev.Output, "allowed:opt_allow_once") {
			foundAllowedTool = true
		}
	}
	if !foundAllowedTool {
		t.Fatalf("expected allowed tool completion in %+v", postEvents)
	}

	// 回合 2：工具审批 DENY。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-deny",
		Prompt: "stream_and_approve",
	}); err != nil {
		t.Fatalf("StartTurn(deny) failed: %v", err)
	}
	denyApproval, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested
	})
	if err := sess.ResolveApproval(context.Background(), denyApproval.ApprovalID, contracts.ApprovalDecision{
		Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
	}); err != nil {
		t.Fatalf("ResolveApproval(DENY) failed: %v", err)
	}
	_, denyPost := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	foundDeniedTool := false
	for _, ev := range denyPost {
		if ev.Kind == contracts.CanonicalEventToolCallCompleted && ev.IsError && strings.Contains(ev.Output, "rejected:opt_reject_once") {
			foundDeniedTool = true
		}
	}
	if !foundDeniedTool {
		t.Fatalf("expected rejected tool completion in %+v", denyPost)
	}

	pgid := sess.(pgidProvider).PGID()
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	assertProcessGroupGone(t, pgid)
}

func TestACPSessionConfigOptionsHydrationAndHotSwitch(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
	}

	// 验证旧式组合模型 ID（gemini-4-neon-medium）能自动拆解为基础模型与思考等级。
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-acp-cfg-1",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		ModelID:       "gemini-4-neon-medium",
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("ACP Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	cfgSess, ok := sess.(contracts.ConfigOptionsSession)
	if !ok {
		t.Fatalf("expected acpSession to implement contracts.ConfigOptionsSession")
	}

	initial := cfgSess.ConfigOptions()
	if len(initial) != 3 {
		t.Fatalf("expected 3 hydrated config options, got %d (%+v)", len(initial), initial)
	}
	if initial[0].GetId() != "model" || initial[0].GetCurrentValue() != "gemini-4-neon" {
		t.Fatalf("unexpected model option after composite拆解: %+v", initial[0])
	}
	if initial[1].GetId() != "thought_level" || initial[1].GetCurrentValue() != "medium" {
		t.Fatalf("expected thought_level inferred as medium, got %+v", initial[1])
	}

	// 热切换 thought_level 为 xhigh，以及 boolean 开关 fast_mode 为 true。
	updated, err := cfgSess.SetConfigOption(context.Background(), "thought_level", "xhigh", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption(thought_level=xhigh) failed: %v", err)
	}
	if updated[1].GetCurrentValue() != "xhigh" {
		t.Fatalf("expected thought_level=xhigh, got %q", updated[1].GetCurrentValue())
	}

	updated, err = cfgSess.SetConfigOption(context.Background(), "fast_mode", "", true, true)
	if err != nil {
		t.Fatalf("SetConfigOption(fast_mode=true) failed: %v", err)
	}
	if !updated[2].GetCurrentBool() {
		t.Fatalf("expected fast_mode=true")
	}

	// 切换至 gemini-4-carbon 后，代理动态裁剪 xhigh 并把 thought_level 收敛回 high。
	updated, err = cfgSess.SetConfigOption(context.Background(), "model", "gemini-4-carbon", false, false)
	if err != nil {
		t.Fatalf("SetConfigOption(model=gemini-4-carbon) failed: %v", err)
	}
	if updated[0].GetCurrentValue() != "gemini-4-carbon" || updated[1].GetCurrentValue() != "high" || len(updated[1].GetChoices()) != 3 {
		t.Fatalf("expected dynamic model-scoped thought_level refresh, got %+v", updated)
	}

	// 无效选项 ID 与非法值必须诚实报错。
	if _, err := cfgSess.SetConfigOption(context.Background(), "nonexistent", "foo", false, false); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown option, got %v", err)
	}
	if _, err := cfgSess.SetConfigOption(context.Background(), "thought_level", "xhigh", false, false); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for disallowed value xhigh on carbon, got %v", err)
	}

	// 代理主动推送 config_option_update 时应更新缓存并发射 CanonicalEventConfigOptionsUpdated。
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-cfg-push",
		Prompt: "push_config_update",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	cfgEv, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventConfigOptionsUpdated
	})
	if len(cfgEv.ConfigOptions) != 3 || cfgEv.ConfigOptions[1].GetCurrentValue() != "medium" {
		t.Fatalf("unexpected ConfigOptionUpdate event payload: %+v", cfgEv.ConfigOptions)
	}
	if live := cfgSess.ConfigOptions(); live[1].GetCurrentValue() != "medium" {
		t.Fatalf("expected live ConfigOptions updated to medium, got %+v", live[1])
	}
}
