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
	_, supEvents := runSubagentTurnText(t, sSup, "turn-sup", "subagent_l1_suppresses_l2")
	for _, ev := range supEvents {
		if strings.HasPrefix(ev.SubagentID, "meta:") || strings.HasPrefix(ev.LinkedSubagentID, "meta:") {
			t.Fatalf("L1 active session must suppress meta:* subagent entries, got %+v", ev)
		}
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
