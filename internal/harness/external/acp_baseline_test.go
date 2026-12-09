package external

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

// ==============================
// 4. 无 SessionId 的 elicitation/complete 广播唤醒与防僵尸
// ==============================

func TestACPMux_CompleteElicitationWithoutSessionID_ClearsPendingApproval(t *testing.T) {
	ctx := context.Background()
	mockBin := newSubagentMockWrapper(t)
	sup := newSubagentTestSupervisor(t)
	drv := NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	elicitOn := true
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options:    map[string]string{"env.VERDOR_MOCK_ACP_MCP_HTTP": "1"},
	}
	deps := harness.DriverDeps{
		Supervisor: sup,
		Config:     &subagentPoolConfigMgr{pool: &contracts.HarnessPoolConfig{EnableACPElicitation: &elicitOn}},
	}

	wsA, wsB := t.TempDir(), t.TempDir()
	sessA, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-elicit-a",
		WorkspaceRoot: wsA,
		EffectiveCWD:  wsA,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open A failed: %v", err)
	}
	defer func() { _ = sessA.Close(ctx) }()

	sessB, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-elicit-b",
		WorkspaceRoot: wsB,
		EffectiveCWD:  wsB,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open B failed: %v", err)
	}
	defer func() { _ = sessB.Close(ctx) }()

	if drv.LivePooledProcessCount() != 1 {
		t.Fatalf("expected shared pooled process, got %d", drv.LivePooledProcessCount())
	}

	if _, err := sessB.StartTurn(ctx, contracts.TurnInput{
		TurnID: "turn-elicit-b",
		Prompt: "elicitation_url_wait_complete:sub-b|elicit-oauth-1|https://auth.example.com/oauth",
	}); err != nil {
		t.Fatalf("StartTurn B failed: %v", err)
	}

	aprB, _ := waitCanonicalEvent(t, sessB.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested &&
			ev.SubagentID == "sub-b" &&
			ev.ElicitationID == "elicit-oauth-1" &&
			ev.InteractionKind == "elicitation_url"
	})

	// 通过同一共享连接上的会话 A 触发不含 SessionId 的 CompleteElicitationNotification 广播。
	if outA, evsA := runSubagentTurnText(t, sessA, "turn-complete-a", "complete_elicitation:elicit-oauth-1"); outA != "COMPLETED_SENT:elicit-oauth-1" {
		t.Fatalf("unexpected complete trigger output on A: %q", outA)
	} else {
		for _, ev := range evsA {
			if ev.Kind == contracts.CanonicalEventApprovalRequested || ev.Kind == contracts.CanonicalEventApprovalCanceled {
				t.Fatalf("session A must have zero approval interference, got %+v", ev)
			}
		}
	}

	settledB, postB := waitCanonicalEvent(t, sessB.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settledB.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected B COMPLETED, got %v err=%q", settledB.TurnStatus, settledB.ErrorMessage)
	}

	sawCanceled, sawAccepted := false, false
	for _, ev := range postB {
		if ev.Kind == contracts.CanonicalEventApprovalCanceled &&
			ev.ApprovalID == aprB.ApprovalID &&
			ev.AutoAllowed &&
			ev.ApprovalReason == "elicitation_completed_by_agent" &&
			ev.SubagentID == "sub-b" {
			sawCanceled = true
		}
		if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "ELICIT_URL:accept" {
			sawAccepted = true
		}
	}
	if !sawCanceled || !sawAccepted {
		t.Fatalf("expected B ApprovalCanceled(AutoAllowed=true) and accept response: canceled=%v accepted=%v", sawCanceled, sawAccepted)
	}
}

// ==============================
// 5. Elicitation 门控、URL 校验、多租户 RequestScope 安全拒绝与 Form 强类型校验
// ==============================

func TestACPMux_RequestScopedElicitation_MultiTenantDeclinesSafely(t *testing.T) {
	ctx := context.Background()
	mockBin := newSubagentMockWrapper(t)
	sup := newSubagentTestSupervisor(t)

	// ③ 默认 EnableACPElicitation == false 时握手不声明 Elicitation 能力；true 时声明 Form + Url。
	for _, enabled := range []bool{false, true} {
		traceFile := filepath.Join(t.TempDir(), "init-trace.log")
		drv := NewACPDriver()
		cfg := &contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: mockBin,
			Options:    map[string]string{"env.VERDOR_MOCK_ACP_TRACE_FILE": traceFile},
		}
		deps := harness.DriverDeps{
			Supervisor: sup,
			Config:     &subagentPoolConfigMgr{pool: &contracts.HarnessPoolConfig{EnableACPElicitation: &enabled}},
		}
		ws := t.TempDir()
		s, err := drv.Open(ctx, contracts.OpenSessionOptions{
			SessionID:     "sess-cap",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
		}, cfg, deps)
		if err != nil {
			t.Fatalf("Open(enabled=%v): %v", enabled, err)
		}
		_ = s.Close(ctx)
		_ = drv.ClosePool(ctx)

		want := "init_elicitation:cap=false,form=false,url=false"
		if enabled {
			want = "init_elicitation:cap=true,form=true,url=true"
		}
		lines := readTraceLines(t, traceFile)
		if len(lines) == 0 || lines[0] != want {
			t.Fatalf("enabled=%v: got trace %v, want first line %q", enabled, lines, want)
		}
	}

	drv := NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })
	elicitOn := true
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options:    map[string]string{"env.VERDOR_MOCK_ACP_MCP_HTTP": "1"},
	}
	deps := harness.DriverDeps{
		Supervisor: sup,
		Config:     &subagentPoolConfigMgr{pool: &contracts.HarnessPoolConfig{EnableACPElicitation: &elicitOn}},
	}

	wsA, wsB := t.TempDir(), t.TempDir()
	sessA, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-mt-a", WorkspaceRoot: wsA, EffectiveCWD: wsA, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open A: %v", err)
	}
	defer func() { _ = sessA.Close(ctx) }()

	sessB, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-mt-b", WorkspaceRoot: wsB, EffectiveCWD: wsB, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open B: %v", err)
	}
	defer func() { _ = sessB.Close(ctx) }()

	// ① 2 个活跃会话共享池并发时收到 RequestScope -> 必须安全 Decline。
	if out, _ := runSubagentTurnText(t, sessA, "turn-req-scope", "elicitation_request_scope"); out != "REQ_SCOPE:decline" {
		t.Fatalf("expected multi-tenant RequestScope to decline, got %q", out)
	}

	// ② 非法 javascript: 与非回环 http://example.com URL -> 直接拒绝并 Decline。
	for _, badURL := range []string{"javascript:alert(1)", "http://example.com/oauth"} {
		if out, _ := runSubagentTurnText(t, sessA, "turn-bad-url-"+badURL, "elicitation_url_check:"+badURL); out != "URL_CHECK:decline" {
			t.Fatalf("expected bad URL %q to decline, got %q", badURL, out)
		}
	}

	// ④ CreateElicitationForm 合法标量 JSON 返回强类型 Accept.Content；含嵌套对象安全降级 Decline。
	formCases := []struct {
		name       string
		payload    string
		wantAccept bool
	}{
		{name: "valid_scalars", payload: `{"env":"prod","retries":3,"dry_run":true,"tags":["a","b"]}`, wantAccept: true},
		{name: "nested_object_declines", payload: `{"nested":{"bad":1}}`, wantAccept: false},
	}
	for _, fc := range formCases {
		if _, err := sessA.StartTurn(ctx, contracts.TurnInput{
			TurnID: "turn-form-" + fc.name,
			Prompt: "elicitation_form",
		}); err != nil {
			t.Fatalf("StartTurn(%s): %v", fc.name, err)
		}
		aprEv, _ := waitCanonicalEvent(t, sessA.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventApprovalRequested && ev.InteractionKind == "elicitation_form"
		})
		if !aprEv.SupportsRewrite {
			t.Fatalf("expected elicitation_form SupportsRewrite=true")
		}
		if err := sessA.ResolveApproval(ctx, aprEv.ApprovalID, contracts.ApprovalDecision{
			Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			UpdatedInputJSON: fc.payload,
		}); err != nil {
			t.Fatalf("ResolveApproval(%s): %v", fc.name, err)
		}
		settled, evs := waitCanonicalEvent(t, sessA.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventTurnSettled
		})
		if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
			t.Fatalf("%s settled %v", fc.name, settled.TurnStatus)
		}
		var rawForm string
		for _, ev := range evs {
			if ev.Kind == contracts.CanonicalEventTextDelta && strings.HasPrefix(ev.TextDelta, "FORM_RESULT:") {
				rawForm = strings.TrimPrefix(ev.TextDelta, "FORM_RESULT:")
			}
		}
		var parsed struct {
			Action  string         `json:"action"`
			Content map[string]any `json:"content"`
		}
		if err := json.Unmarshal([]byte(rawForm), &parsed); err != nil {
			t.Fatalf("unmarshal form result %q: %v", rawForm, err)
		}
		if fc.wantAccept {
			if parsed.Action != "accept" || parsed.Content["env"] != "prod" || parsed.Content["dry_run"] != true {
				t.Fatalf("expected typed accept content, got %+v", parsed)
			}
		} else if parsed.Action != "decline" {
			t.Fatalf("expected nested payload to decline safely, got %+v", parsed)
		}
	}
}

// ==============================
// 6. Compaction、SlashCommands、UnstableSessionOptions 零建会预热与 DeleteSession
// ==============================

func TestACPBaseline_CompactionSlashOptionsAndDelete(t *testing.T) {
	ctx := context.Background()
	mockBin := newSubagentMockWrapper(t)
	traceFile := filepath.Join(t.TempDir(), "baseline-trace.log")
	sup := newSubagentTestSupervisor(t)
	drv := NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
		Options: map[string]string{
			"env.VERDOR_MOCK_ACP_TRACE_FILE":      traceFile,
			"env.VERDOR_MOCK_ACP_SUPPORT_OPTIONS": "1",
			"env.VERDOR_MOCK_ACP_SUPPORT_DELETE":  "1",
		},
	}
	deps := harness.DriverDeps{Supervisor: sup}

	// ③ UnstableSessionOptions 优先零建会预热（断言 NewSession 次数为 0）。
	wRes, err := drv.Warmup(ctx, cfg, nil, deps)
	if err != nil || !wRes.Ready || len(wRes.ConfigOptions) != 3 {
		t.Fatalf("Warmup failed: res=%+v err=%v", wRes, err)
	}
	var optionsCalls, newSessionCalls int
	for _, line := range readTraceLines(t, traceFile) {
		if strings.HasPrefix(line, "options:") {
			optionsCalls++
		}
		if strings.HasPrefix(line, "new_session:") {
			newSessionCalls++
		}
	}
	if optionsCalls != 1 || newSessionCalls != 0 {
		t.Fatalf("expected UnstableSessionOptions warmup with 0 NewSession calls, got options=%d new_session=%d", optionsCalls, newSessionCalls)
	}

	ws := t.TempDir()
	sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-baseline-1",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// ① CompactionUpdate(completed) + CompactionSummaryChunk 校准且抑制旧 Notice 二次触发。
	_, cmpEvents := runSubagentTurnText(t, sess, "turn-cmp", "baseline_compaction")
	compactedCWCount := 0
	sawFinalSummary := false
	for _, ev := range cmpEvents {
		if ev.Kind == contracts.CanonicalEventUsageUpdated && ev.ContextWindow != nil && ev.ContextWindow.Compacted {
			compactedCWCount++
			if ev.ContextWindow.UsedTokens != 0 || ev.ContextWindow.MaxTokens != 100_000 {
				t.Fatalf("unexpected compacted context window: %+v", ev.ContextWindow)
			}
		}
		if ev.Kind == contracts.CanonicalEventCompactionUpdated &&
			ev.CompactionID == "cmp-1" &&
			ev.CompactionStatus == "completed" &&
			ev.CompactionSummary == "part1 part2" {
			sawFinalSummary = true
		}
	}
	if compactedCWCount != 1 || !sawFinalSummary {
		t.Fatalf("compaction check failed: compactedCWCount=%d sawFinalSummary=%v", compactedCWCount, sawFinalSummary)
	}

	// ② AvailableCommandsUpdate 刷新与 ExecuteSlashCommand 空闲启动/忙时拒绝。
	runSubagentTurnText(t, sess, "turn-cmds", "baseline_commands")
	slashSess, ok := sess.(contracts.SlashCommandsSession)
	if !ok {
		t.Fatal("expected SlashCommandsSession")
	}
	cmds, err := slashSess.ListSlashCommands(ctx)
	if err != nil || len(cmds) != 1 || cmds[0].GetUsage() != "/review <target>" {
		t.Fatalf("unexpected slash commands: cmds=%+v err=%v", cmds, err)
	}

	if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-busy", Prompt: "block_until_cancel"}); err != nil {
		t.Fatalf("StartTurn(busy): %v", err)
	}
	waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "working..."
	})
	if _, _, busyErr := slashSess.ExecuteSlashCommand(ctx, "/review main.go"); !errors.Is(busyErr, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when busy, got %v", busyErr)
	}
	_ = sess.Interrupt(ctx, "turn-busy", "done")
	waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})

	handled, turnID, execErr := slashSess.ExecuteSlashCommand(ctx, "/review main.go")
	if execErr != nil || handled || turnID == "" {
		t.Fatalf("expected idle ExecuteSlashCommand=(false, non-empty turnID, nil), got (%v, %q, %v)", handled, turnID, execErr)
	}
	waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})

	// ④ DeleteRemoteSession 准确调用 session/delete。
	delSess, ok := sess.(contracts.RemoteDeletableSession)
	if !ok {
		t.Fatal("expected RemoteDeletableSession")
	}
	extID := sess.ExternalSessionID()
	if err := delSess.DeleteRemoteSession(ctx); err != nil {
		t.Fatalf("DeleteRemoteSession failed: %v", err)
	}
	_ = sess.Close(ctx)

	sawDelete := false
	for _, line := range readTraceLines(t, traceFile) {
		if line == "delete_session:"+extID {
			sawDelete = true
		}
	}
	if !sawDelete {
		t.Fatalf("expected delete_session:%s in trace %v", extID, readTraceLines(t, traceFile))
	}
}
