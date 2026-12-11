package external

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/supervisor"
)

type subagentPoolConfigMgr struct {
	contracts.ConfigManager
	pool *contracts.HarnessPoolConfig
}

func (c *subagentPoolConfigMgr) Settings(_ context.Context) (*contracts.SettingsConfig, error) {
	return &contracts.SettingsConfig{HarnessPool: c.pool}, nil
}

func newSubagentMockWrapper(t *testing.T) string {
	t.Helper()
	scriptPath := filepath.Join(t.TempDir(), "mock-acp.sh")
	script := fmt.Sprintf("#!/bin/sh\nexport VERDOR_TEST_HARNESS_HELPER_MODE=\"acp\"\nexec %q -test.run=^TestHelperProcess$ -- \"$@\"\n", os.Args[0])
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write wrapper script: %v", err)
	}
	return scriptPath
}

func newSubagentTestSupervisor(t *testing.T) *supervisor.ProcessSupervisor {
	t.Helper()
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "subagent-test")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)
	return sup
}

func waitCanonicalEvent(t *testing.T, ch <-chan contracts.CanonicalEvent, timeout time.Duration, pred func(contracts.CanonicalEvent) bool) (contracts.CanonicalEvent, []contracts.CanonicalEvent) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var seen []contracts.CanonicalEvent
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("events channel closed before matching event; seen=%d", len(seen))
			}
			seen = append(seen, ev)
			if pred(ev) {
				return ev, seen
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for matching event; seen=%+v", seen)
		}
	}
}

func runSubagentTurnText(t *testing.T, sess contracts.HarnessSession, turnID, prompt string) (string, []contracts.CanonicalEvent) {
	t.Helper()
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{TurnID: turnID, Prompt: prompt}); err != nil {
		t.Fatalf("StartTurn(%s): %v", prompt, err)
	}
	settled, events := waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("prompt %q settled with status=%v err=%q", prompt, settled.TurnStatus, settled.ErrorMessage)
	}
	var sb strings.Builder
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTextDelta && ev.SubagentID == "" {
			sb.WriteString(ev.TextDelta)
		}
	}
	return sb.String(), events
}

func readTraceLines(t *testing.T, tracePath string) []string {
	t.Helper()
	data, err := os.ReadFile(tracePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("ReadFile(%s): %v", tracePath, err)
	}
	var lines []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// 1. L1 Subagent 生命周期、嵌套归口、CancelSubagent 与路由零泄漏（共享池 + 1:1）。
func TestACPMux_SubagentL1LifecycleAndCancel(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dedicated bool
	}{
		{name: "pooled", dedicated: false},
		{name: "dedicated_1_to_1", dedicated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mockBin := newSubagentMockWrapper(t)
			traceFile := filepath.Join(t.TempDir(), "trace.log")
			ws := t.TempDir()
			drv := NewACPDriver()
			t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

			multiplex := !tc.dedicated
			sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
				SessionID: "sess-l1-" + tc.name, WorkspaceRoot: ws, EffectiveCWD: ws, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
			}, &contracts.HarnessConfigEntry{
				Enabled: true, BinaryPath: mockBin,
				Options: map[string]string{"env.VERDOR_MOCK_ACP_TRACE_FILE": traceFile, "env.VERDOR_MOCK_ACP_MCP_HTTP": "1"},
			}, harness.DriverDeps{
				Supervisor: newSubagentTestSupervisor(t),
				Config:     &subagentPoolConfigMgr{pool: &contracts.HarnessPoolConfig{ACPMultiplexingEnabled: &multiplex}},
			})
			if err != nil {
				t.Fatalf("Open failed: %v", err)
			}

			acpSess := sess.(*acpSession)
			shared := acpSess.sharedConn
			if !tc.dedicated && shared == nil {
				t.Fatal("expected pooled session to have non-nil sharedConn")
			}

			if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-l1", Prompt: "subagent_l1_lifecycle"}); err != nil {
				t.Fatalf("StartTurn failed: %v", err)
			}
			aprEv, preEvents := waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
				return ev.Kind == contracts.CanonicalEventApprovalRequested && ev.SubagentID == "sub-l1-1"
			})

			var sawL1, sawNested, sawParentLink, sawMsg, sawChunk, sawChildThought, sawChildText, sawChildTool bool
			for _, ev := range preEvents {
				switch ev.Kind {
				case contracts.CanonicalEventSubagentUpdated:
					if ev.SubagentID == "sub-l1-1" && ev.SubagentState == "running" && ev.SubagentCanCancel && ev.RecognitionTier == "acp_native" {
						sawL1 = true
					}
					if ev.SubagentID == "sub-l1-2" && ev.ParentSubagentID == "sub-l1-1" && ev.SubagentState == "running" {
						sawNested = true
					}
				case contracts.CanonicalEventToolCallStarted:
					if ev.ToolCallID == "tc-parent-spawn" && ev.LinkedSubagentID == "sub-l1-1" && ev.RecognitionTier == "acp_native" {
						sawParentLink = true
					}
					if ev.SubagentID == "sub-l1-1" && ev.ToolCallID == "sub-tc-1" {
						sawChildTool = true
					}
				case contracts.CanonicalEventSubagentMessage:
					if !ev.IsMessageChunk && ev.SenderSubagentID == "" && ev.RecipientSubagentID == "sub-l1-1" && ev.TextDelta == "scan files" {
						sawMsg = true
					}
					if ev.IsMessageChunk && ev.ItemID == "sm-1" && ev.TextDelta == " now" {
						sawChunk = true
					}
				case contracts.CanonicalEventThinkingDelta:
					if ev.SubagentID == "sub-l1-1" && ev.ThinkingDelta == "child thinking" {
						sawChildThought = true
					}
				case contracts.CanonicalEventTextDelta:
					if ev.SubagentID == "sub-l1-1" && ev.TextDelta == "child output" {
						sawChildText = true
					}
				}
			}
			if !sawL1 || !sawNested || !sawParentLink || !sawMsg || !sawChunk || !sawChildThought || !sawChildText || !sawChildTool {
				t.Fatalf("missing L1 assertions: l1=%v nested=%v link=%v msg=%v chunk=%v thought=%v text=%v tool=%v",
					sawL1, sawNested, sawParentLink, sawMsg, sawChunk, sawChildThought, sawChildText, sawChildTool)
			}

			if err := sess.(contracts.SubagentControllableSession).CancelSubagent(ctx, "sub-l1-1"); err != nil {
				t.Fatalf("CancelSubagent failed: %v", err)
			}
			settled, postEvents := waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
				return ev.Kind == contracts.CanonicalEventTurnSettled
			})
			if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
				t.Fatalf("expected COMPLETED after cancel, got %v err=%q", settled.TurnStatus, settled.ErrorMessage)
			}

			sawCanceled, sawOutcome := false, false
			for _, ev := range postEvents {
				if ev.Kind == contracts.CanonicalEventApprovalCanceled && ev.ApprovalID == aprEv.ApprovalID &&
					ev.SubagentID == "sub-l1-1" && !ev.AutoAllowed && ev.ApprovalReason == "subagent_cancelled" {
					sawCanceled = true
				}
				if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "SUBAGENT_PERM:cancelled" {
					sawOutcome = true
				}
			}
			if !sawCanceled || !sawOutcome {
				t.Fatalf("expected ApprovalCanceled(AutoAllowed=false) & cancelled outcome: canceled=%v outcome=%v", sawCanceled, sawOutcome)
			}

			hasCancelTrace := false
			for _, line := range readTraceLines(t, traceFile) {
				if line == "cancel:sub-l1-1" {
					hasCancelTrace = true
				}
			}
			if !hasCancelTrace {
				t.Fatalf("expected cancel:sub-l1-1 in trace, got %v", readTraceLines(t, traceFile))
			}

			if err := sess.Close(ctx); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			if shared != nil {
				shared.mu.RLock()
				rem := len(shared.childSessions)
				shared.mu.RUnlock()
				if rem != 0 {
					t.Fatalf("expected 0 residual childSessions after parent close, got %d", rem)
				}
			}
		})
	}
}

// 2. 动态沙箱实时求交与热摘除吊销 + 越界 CWD 拒绝。
func TestACPMux_SubagentDynamicSandboxRevocationOnParentUnmount(t *testing.T) {
	ctx := context.Background()
	mockBin := newSubagentMockWrapper(t)
	rootDir := t.TempDir()
	repoA, repoB, outsideDir := filepath.Join(rootDir, "repo-a"), filepath.Join(rootDir, "repo-b"), filepath.Join(rootDir, "outside")
	for _, dir := range []string{repoA, repoB, outsideDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	fileA, fileB := filepath.Join(repoA, "a.txt"), filepath.Join(repoB, "a.txt")
	if err := os.WriteFile(fileA, []byte("REPO_A_OK"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("REPO_B_OK"), 0o600); err != nil {
		t.Fatal(err)
	}

	drv := NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })
	sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-sb-dyn", ProjectID: "proj-dyn", WorkspaceRoot: repoA, EffectiveCWD: repoA,
		SandboxAllowedPaths: []string{repoA, repoB}, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, &contracts.HarnessConfigEntry{
		Enabled: true, BinaryPath: mockBin, Options: map[string]string{"env.VERDOR_MOCK_ACP_MCP_HTTP": "1"},
	}, harness.DriverDeps{Supervisor: newSubagentTestSupervisor(t)})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	if out, _ := runSubagentTurnText(t, sess, "turn-dec-b", "subagent_declare_dirs:sub-sb||"+repoB); out != "DECLARED:sub-sb" {
		t.Fatalf("unexpected declare output: %q", out)
	}
	if out, _ := runSubagentTurnText(t, sess, "turn-read-b1", "subagent_read:sub-sb|"+fileB); out != "READ:REPO_B_OK" {
		t.Fatalf("expected subagent to read RepoB/a.txt before unmount, got %q", out)
	}

	sess.(contracts.WorkspaceSyncableSession).UpdateSandboxAllowedPaths([]string{repoA})
	if out, _ := runSubagentTurnText(t, sess, "turn-read-b2", "subagent_read:sub-sb|"+fileB); !strings.HasPrefix(out, "DENIED:") {
		t.Fatalf("SECURITY VIOLATION: expected subagent read on unmounted RepoB to be denied, got %q", out)
	}

	if out, _ := runSubagentTurnText(t, sess, "turn-dec-oob", "subagent_declare_dirs:sub-oob|"+outsideDir+"|"); out != "DECLARED:sub-oob" {
		t.Fatalf("unexpected declare oob output: %q", out)
	}
	if out, _ := runSubagentTurnText(t, sess, "turn-read-oob", "subagent_read:sub-oob|"+fileA); !strings.HasPrefix(out, "DENIED:") {
		t.Fatalf("SECURITY VIOLATION: expected out-of-bounds cwd subagent to be rejected, got %q", out)
	}
}

// 3. L2 _meta 兼容、L1 严格压制、L3 弱标注与 1:1 未知 ID 防串台。
func TestACP_SubagentL2MetaCompatAndL1SuppressionDedup(t *testing.T) {
	ctx := context.Background()
	mockBin := newSubagentMockWrapper(t)
	sup := newSubagentTestSupervisor(t)
	drv := NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })
	cfg := &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockBin}

	ws1 := t.TempDir()
	sMeta, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-l2-meta", WorkspaceRoot: ws1, EffectiveCWD: ws1, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("Open(L2) failed: %v", err)
	}
	defer func() { _ = sMeta.Close(ctx) }()

	_, l2Events := runSubagentTurnText(t, sMeta, "turn-l2", "subagent_l2_meta")
	var sawMetaStart, sawMetaIdle, sawNestedText, sawNestedTool bool
	for _, ev := range l2Events {
		switch ev.Kind {
		case contracts.CanonicalEventSubagentUpdated:
			if ev.SubagentID == "meta:tc-l2-outer" && ev.RecognitionTier == "meta_transcript" {
				if ev.SubagentState == "running" {
					sawMetaStart = true
				} else if ev.SubagentState == "idle" {
					sawMetaIdle = true
				}
			}
		case contracts.CanonicalEventTextDelta:
			if ev.SubagentID == "meta:tc-l2-outer" && ev.TextDelta == "l2 nested text" {
				sawNestedText = true
			}
		case contracts.CanonicalEventToolCallStarted:
			if ev.ToolCallID == "tc-l2-child" && ev.SubagentID == "meta:tc-l2-outer" && ev.ParentToolCallID == "tc-l2-outer" {
				sawNestedTool = true
			}
		}
	}
	if !sawMetaStart || !sawMetaIdle || !sawNestedText || !sawNestedTool {
		t.Fatalf("L2 meta compat failed: start=%v idle=%v text=%v tool=%v", sawMetaStart, sawMetaIdle, sawNestedText, sawNestedTool)
	}

	_, l3Events := runSubagentTurnText(t, sMeta, "turn-l3", "subagent_l3_heuristic")
	sawL3Tier := false
	for _, ev := range l3Events {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated {
			t.Fatalf("L3 heuristic tool must NOT emit SubagentUpdated, got %+v", ev)
		}
		if ev.Kind == contracts.CanonicalEventToolCallStarted && ev.ToolCallID == "tc-l3-1" && ev.RecognitionTier == "heuristic" {
			sawL3Tier = true
		}
	}
	if !sawL3Tier {
		t.Fatalf("expected L3 ToolCallStarted with RecognitionTier=heuristic, events=%+v", l3Events)
	}

	ws2 := t.TempDir()
	sSup, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-l1-supp", WorkspaceRoot: ws2, EffectiveCWD: ws2, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("Open(L1 suppress) failed: %v", err)
	}
	defer func() { _ = sSup.Close(ctx) }()
	supParentOut, supEvents := runSubagentTurnText(t, sSup, "turn-sup", "subagent_l1_suppresses_l2")
	if supParentOut != "" {
		t.Fatalf("L1 active session must not leak parentToolUseId text into parent output, got %q", supParentOut)
	}
	sawFallbackMetaText := false
	for _, ev := range supEvents {
		if ev.Kind == contracts.CanonicalEventSubagentUpdated && strings.HasPrefix(ev.SubagentID, "meta:") {
			t.Fatalf("L1 active session must suppress meta:* SubagentUpdated cards, got %+v", ev)
		}
		if strings.HasPrefix(ev.LinkedSubagentID, "meta:") {
			t.Fatalf("L1 active session must suppress meta:* LinkedSubagentID, got %+v", ev)
		}
		if ev.Kind == contracts.CanonicalEventTextDelta &&
			ev.SubagentID == "meta:tc-suppressed" &&
			ev.ParentToolCallID == "tc-suppressed" &&
			ev.TextDelta == "plain text after l1" {
			sawFallbackMetaText = true
		}
	}
	if !sawFallbackMetaText {
		t.Fatalf("L1 active session must not silently drop unmapped parentToolUseId text; expected meta:tc-suppressed fallback, events=%+v", supEvents)
	}

	ws3 := t.TempDir()
	dedFalse := false
	sDed, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-1to1-ignore", WorkspaceRoot: ws3, EffectiveCWD: ws3, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, cfg, harness.DriverDeps{Supervisor: sup, Config: &subagentPoolConfigMgr{pool: &contracts.HarnessPoolConfig{ACPMultiplexingEnabled: &dedFalse}}})
	if err != nil {
		t.Fatalf("Open(1:1) failed: %v", err)
	}
	defer func() { _ = sDed.Close(ctx) }()
	if out, unkEvents := runSubagentTurnText(t, sDed, "turn-unk", "unknown_session_update"); out != "PARENT_CLEAN" {
		t.Fatalf("expected only PARENT_CLEAN without ghost leak, got %q (events=%+v)", out, unkEvents)
	}
}

// 4. BUG 0040 回归：子代理流式事件先于 subagent_update 到达时必须前置缓冲并保序回放（1:1 与共享连接池双模式）。
func TestACP_SubagentEarlyUpdatesBufferedBeforeAnnounce(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dedicated bool
	}{
		{name: "pooled", dedicated: false},
		{name: "dedicated_1_to_1", dedicated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mockBin := newSubagentMockWrapper(t)
			ws := t.TempDir()
			drv := NewACPDriver()
			t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

			multiplex := !tc.dedicated
			sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
				SessionID: "sess-early-" + tc.name, WorkspaceRoot: ws, EffectiveCWD: ws, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
			}, &contracts.HarnessConfigEntry{
				Enabled: true, BinaryPath: mockBin,
				Options: map[string]string{"env.VERDOR_MOCK_ACP_MCP_HTTP": "1"},
			}, harness.DriverDeps{
				Supervisor: newSubagentTestSupervisor(t),
				Config:     &subagentPoolConfigMgr{pool: &contracts.HarnessPoolConfig{ACPMultiplexingEnabled: &multiplex}},
			})
			if err != nil {
				t.Fatalf("Open failed: %v", err)
			}
			defer func() { _ = sess.Close(ctx) }()

			parentOut, events := runSubagentTurnText(t, sess, "turn-early", "subagent_early_updates_before_announce")
			if parentOut != "" {
				t.Fatalf("early subagent updates must not leak into parent text, got %q", parentOut)
			}

			var sawAnnounce, sawThought, sawToolStart, sawToolDone bool
			var childText strings.Builder
			for _, ev := range events {
				switch ev.Kind {
				case contracts.CanonicalEventSubagentUpdated:
					if ev.SubagentID == "sub-early-1" && ev.SubagentTitle == "EarlyWorker" {
						sawAnnounce = true
					}
				case contracts.CanonicalEventThinkingDelta:
					if ev.SubagentID == "sub-early-1" && ev.ThinkingDelta == "early thinking" {
						sawThought = true
					}
				case contracts.CanonicalEventToolCallStarted:
					if ev.SubagentID == "sub-early-1" && ev.ToolCallID == "early-tc-1" {
						sawToolStart = true
					}
				case contracts.CanonicalEventToolCallCompleted:
					if ev.SubagentID == "sub-early-1" && ev.ToolCallID == "early-tc-1" {
						sawToolDone = true
					}
				case contracts.CanonicalEventTextDelta:
					if ev.SubagentID == "sub-early-1" {
						childText.WriteString(ev.TextDelta)
					}
				}
			}
			if !sawAnnounce || !sawThought || !sawToolStart || !sawToolDone || childText.String() != "early text and late text" {
				t.Fatalf("early buffered replay mismatch: announce=%v thought=%v toolStart=%v toolDone=%v text=%q",
					sawAnnounce, sawThought, sawToolStart, sawToolDone, childText.String())
			}
		})
	}
}

// 5. BUG 0040 回归：nativeSubagentsActive 状态下 _meta.parentToolUseId 未映射时不丢帧，后续 SessionReference 建立关联后自动切换至 L1 ID。
func TestACP_SubagentMetaFallbackAndLateSessionReferenceLink(t *testing.T) {
	ctx := context.Background()
	mockBin := newSubagentMockWrapper(t)
	ws := t.TempDir()
	drv := NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-meta-late-link", WorkspaceRoot: ws, EffectiveCWD: ws, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, &contracts.HarnessConfigEntry{
		Enabled: true, BinaryPath: mockBin,
	}, harness.DriverDeps{Supervisor: newSubagentTestSupervisor(t)})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	parentOut, events := runSubagentTurnText(t, sess, "turn-race", "subagent_meta_then_late_l1_link")
	if parentOut != "" {
		t.Fatalf("subagent text must not leak into parent text, got %q", parentOut)
	}

	var sawThought, sawInnerTool, sawBeforeText, sawL1AnnounceWithParentTC, sawAfterText bool
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventThinkingDelta:
			if ev.SubagentID == "meta:tc-race-1" && ev.ParentToolCallID == "tc-race-1" && ev.ThinkingDelta == "race thought" {
				sawThought = true
			}
		case contracts.CanonicalEventToolCallStarted:
			if ev.SubagentID == "meta:tc-race-1" && ev.ParentToolCallID == "tc-race-1" && ev.ToolCallID == "tc-race-inner" {
				sawInnerTool = true
			}
		case contracts.CanonicalEventSubagentUpdated:
			if ev.SubagentID == "sub-race-l1" && ev.ParentToolCallID == "tc-race-1" {
				sawL1AnnounceWithParentTC = true
			}
		case contracts.CanonicalEventTextDelta:
			if ev.SubagentID == "meta:tc-race-1" && ev.TextDelta == "race text before link" {
				sawBeforeText = true
			}
			if ev.SubagentID == "sub-race-l1" && ev.TextDelta == "race text after link" {
				sawAfterText = true
			}
		}
	}
	if !sawThought || !sawInnerTool || !sawBeforeText || !sawL1AnnounceWithParentTC || !sawAfterText {
		t.Fatalf("late SessionReference link assertions failed: thought=%v innerTool=%v before=%v announce=%v after=%v",
			sawThought, sawInnerTool, sawBeforeText, sawL1AnnounceWithParentTC, sawAfterText)
	}
}

// 6. BUG 0040 回归：SessionMessageChunk 继承先前 SessionMessage 的发送/接收方子代理路由。
func TestACP_SessionMessageChunkPreservesSubagentRoute(t *testing.T) {
	ctx := context.Background()
	mockBin := newSubagentMockWrapper(t)
	ws := t.TempDir()
	drv := NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	sess, err := drv.Open(ctx, contracts.OpenSessionOptions{
		SessionID: "sess-msg-chunk-route", WorkspaceRoot: ws, EffectiveCWD: ws, HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
	}, &contracts.HarnessConfigEntry{
		Enabled: true, BinaryPath: mockBin,
	}, harness.DriverDeps{Supervisor: newSubagentTestSupervisor(t)})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(ctx) }()

	if _, err := sess.StartTurn(ctx, contracts.TurnInput{TurnID: "turn-msg-chunk", Prompt: "subagent_l1_lifecycle"}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	_, preEvents := waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventApprovalRequested && ev.SubagentID == "sub-l1-1"
	})
	_ = sess.(contracts.SubagentControllableSession).CancelSubagent(ctx, "sub-l1-1")
	_, _ = waitCanonicalEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})

	foundRoutedChunk := false
	for _, ev := range preEvents {
		if ev.Kind == contracts.CanonicalEventSubagentMessage && ev.IsMessageChunk && ev.ItemID == "sm-1" {
			if ev.RecipientSubagentID == "sub-l1-1" && ev.TextDelta == " now" {
				foundRoutedChunk = true
			}
		}
	}
	if !foundRoutedChunk {
		t.Fatalf("expected SessionMessageChunk sm-1 to inherit RecipientSubagentID=sub-l1-1, events=%+v", preEvents)
	}
}

// 7. BUG 0040 回归：Antigravity stream-json 透传 parent_tool_use_id 至 meta:* 子代理并标注启发式委派层级。
func TestAntigravityStream_ParentToolUseIDSubagentRouting(t *testing.T) {
	s := &antigravityStreamSession{
		events:       make(chan contracts.CanonicalEvent, 16),
		closedCh:     make(chan struct{}),
		eventsClosed: make(chan struct{}),
	}

	s.handleNDJSONLine([]byte(`{"type":"tool_use","tool_call_id":"tc-spawn-1","tool_name":"invoke_subagent","input":{"prompt":"scan"}}`))
	s.handleNDJSONLine([]byte(`{"type":"thinking_delta","parent_tool_use_id":"tc-spawn-1","text":"inner thought"}`))
	s.handleNDJSONLine([]byte(`{"type":"tool_use","parent_tool_use_id":"tc-spawn-1","tool_call_id":"inner-tc-1","tool_name":"read_file","input":{"path":"a.go"}}`))
	s.handleNDJSONLine([]byte(`{"type":"text_delta","parent_tool_use_id":"tc-spawn-1","text":"inner progress"}`))

	close(s.events)
	var got []contracts.CanonicalEvent
	for ev := range s.events {
		got = append(got, ev)
	}

	var sawParentHeuristic, sawMetaAnnounce, sawThought, sawInnerTool, sawText bool
	for _, ev := range got {
		switch ev.Kind {
		case contracts.CanonicalEventToolCallStarted:
			if ev.ToolCallID == "tc-spawn-1" && ev.SubagentID == "" && ev.RecognitionTier == "heuristic" {
				sawParentHeuristic = true
			}
			if ev.ToolCallID == "inner-tc-1" && ev.SubagentID == "meta:tc-spawn-1" && ev.ParentToolCallID == "tc-spawn-1" {
				sawInnerTool = true
			}
		case contracts.CanonicalEventSubagentUpdated:
			if ev.SubagentID == "meta:tc-spawn-1" && ev.ParentToolCallID == "tc-spawn-1" && ev.RecognitionTier == "meta_transcript" {
				sawMetaAnnounce = true
			}
		case contracts.CanonicalEventThinkingDelta:
			if ev.SubagentID == "meta:tc-spawn-1" && ev.ThinkingDelta == "inner thought" {
				sawThought = true
			}
		case contracts.CanonicalEventTextDelta:
			if ev.SubagentID == "meta:tc-spawn-1" && ev.TextDelta == "inner progress" {
				sawText = true
			}
		}
	}
	if !sawParentHeuristic || !sawMetaAnnounce || !sawThought || !sawInnerTool || !sawText {
		t.Fatalf("antigravity stream subagent routing mismatch: parent=%v announce=%v thought=%v innerTool=%v text=%v events=%+v",
			sawParentHeuristic, sawMetaAnnounce, sawThought, sawInnerTool, sawText, got)
	}
}
