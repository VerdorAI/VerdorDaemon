package external

import (
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiCompactionEventsAbortedAndEstimatedTokensAfter(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "compaction_events", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-compact-1",
		WorkspaceRoot: t.TempDir(),
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: wrapper,
	}, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// RPC Compact 应优先使用 estimatedTokensAfter 并回填 MaxTokens。
	compactable := sess.(contracts.CompactableSession)
	snap, err := compactable.Compact(context.Background(), "keep decisions")
	if err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if snap.UsedTokens != 900 || snap.MaxTokens != 200000 || !snap.Compacted {
		t.Fatalf("unexpected Compact snapshot: %+v", snap)
	}

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-compact-events",
		Prompt: "run",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	var usageUpdates []*contracts.ContextWindowSnapshot
	var abortedNotice bool
	waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		if ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "pi_compaction_aborted" {
			abortedNotice = true
		}
		if ev.Kind == contracts.CanonicalEventUsageUpdated && ev.ContextWindow != nil {
			usageUpdates = append(usageUpdates, ev.ContextWindow)
		}
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})

	if !abortedNotice {
		t.Fatalf("expected pi_compaction_aborted system notice")
	}
	if len(usageUpdates) != 1 || usageUpdates[0].UsedTokens != 640 || usageUpdates[0].MaxTokens != 200000 {
		t.Fatalf("expected aborted compaction not to zero window and success compaction to report (640/200000), got %+v", usageUpdates)
	}
}

func TestPiAbortedTurnPreservesUsageTokens(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "aborted_usage", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-aborted-usage",
		WorkspaceRoot: t.TempDir(),
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: wrapper,
	}, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-abort-usage",
		Prompt: "go",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	var sawUsage *contracts.ContextWindowSnapshot
	waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		if ev.Kind == contracts.CanonicalEventUsageUpdated && ev.ContextWindow != nil {
			sawUsage = ev.ContextWindow
		}
		return ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnStatus == corev1.TurnStatus_TURN_STATUS_ABORTED
	})
	if sawUsage == nil || sawUsage.UsedTokens != 350 || sawUsage.MaxTokens != 200000 {
		t.Fatalf("expected aborted turn to report non-zero context usage (350/200000), got %+v", sawUsage)
	}
}

func TestPiSlashCommandsQueueControlAndSessionFork(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "queue_populated", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-features-1",
		WorkspaceRoot: t.TempDir(),
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: wrapper,
	}, deps)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// 1. SlashCommandsSession：验证过滤内部 verdor-set-mode，并透传执行 handled 与 started 斜杠指令。
	slashSess := sess.(contracts.SlashCommandsSession)
	cmds, err := slashSess.ListSlashCommands(context.Background())
	if err != nil {
		t.Fatalf("ListSlashCommands failed: %v", err)
	}
	sources := make(map[string]string, len(cmds))
	for _, c := range cmds {
		sources[c.GetName()] = c.GetSource()
	}
	if _, leaked := sources["/verdor-set-mode"]; leaked {
		t.Fatalf("internal /verdor-set-mode must be filtered from slash commands")
	}
	if sources["/skill:demo"] != "skill" || sources["/review"] != "prompt" || sources["/lint"] != "extension" {
		t.Fatalf("unexpected slash command sources map: %+v", sources)
	}

	handled, _, err := slashSess.ExecuteSlashCommand(context.Background(), "/handled-cmd")
	if err != nil || !handled {
		t.Fatalf("expected handled=true for /handled-cmd, got handled=%v err=%v", handled, err)
	}

	handled, startedTurnID, err := slashSess.ExecuteSlashCommand(context.Background(), "/review")
	if err != nil || handled || startedTurnID == "" {
		t.Fatalf("expected handled=false + non-empty turnID for /review, got handled=%v turnID=%q err=%v", handled, startedTurnID, err)
	}
	waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnID == startedTurnID
	})

	// 2. QueueControlSession：验证 ClearQueue 返回清空明细且发射 queue_updated 事件。
	qc := sess.(contracts.QueueControlSession)
	steer, follow, err := qc.ClearQueue(context.Background())
	if err != nil {
		t.Fatalf("ClearQueue failed: %v", err)
	}
	if !slices.Equal(steer, []string{"steer-pending-1"}) || !slices.Equal(follow, []string{"followup-pending-1"}) {
		t.Fatalf("unexpected cleared queue: steer=%v follow=%v", steer, follow)
	}

	// 3. ForkableSession：验证锚点发现、消息提取以及 switch_session + 模式恢复写回源会话。
	forkable := sess.(contracts.ForkableSession)
	pts, err := forkable.ListForkPoints(context.Background())
	if err != nil || len(pts) != 2 {
		t.Fatalf("expected 2 fork points, got len=%d err=%v", len(pts), err)
	}
	if pts[1].GetEntryId() != "entry-u2" || !pts[1].GetIsActiveLeaf() || pts[1].GetParentId() != "entry-u1" || pts[1].GetTimestampUnixMs() <= 0 {
		t.Fatalf("unexpected second fork point metadata: %+v", pts[1])
	}

	forkRes, err := forkable.ForkSession(context.Background(), "entry-u2")
	if err != nil {
		t.Fatalf("ForkSession failed: %v", err)
	}
	if forkRes.NewExternalSessionID != "/tmp/forked-entry-u2.jsonl" || forkRes.ForkedPrompt != "second user msg" {
		t.Fatalf("unexpected ForkSession result: %+v", forkRes)
	}
	if len(forkRes.CopiedMessages) != 2 {
		t.Fatalf("expected 2 copied messages from forked branch, got %d", len(forkRes.CopiedMessages))
	}

	// 验证最终必须通过 switch_session 切回原会话文件与原模式，且不劫持原进程外部会话 ID。
	trace := readPiTrace(t, traceFile)
	var switchedBackPath string
	var restoredModeCmd string
	for _, raw := range trace.ReceivedCommands {
		var cmd map[string]any
		_ = json.Unmarshal(raw, &cmd)
		if cmd["type"] == "switch_session" {
			switchedBackPath, _ = cmd["sessionPath"].(string)
		}
		if cmd["type"] == "prompt" {
			if m, _ := cmd["message"].(string); m == "/verdor-set-mode default" {
				restoredModeCmd = m
			}
		}
	}
	if switchedBackPath != "/tmp/mock-session.jsonl" {
		t.Fatalf("expected switch_session back to original file /tmp/mock-session.jsonl, got %q", switchedBackPath)
	}
	if restoredModeCmd == "" {
		t.Fatalf("expected /verdor-set-mode restore after switch_session")
	}
}
