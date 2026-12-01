package external

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

type piTestConfigManager struct {
	contracts.ConfigManager
	paths contracts.Paths
}

func (m *piTestConfigManager) Paths() contracts.Paths {
	return m.paths
}

func newPiTestDeps(t *testing.T) (harness.DriverDeps, string) {
	t.Helper()
	daemonDir := filepath.Join(t.TempDir(), "daemon")
	stateDir := filepath.Join(daemonDir, "state")
	sup, err := supervisor.NewProcessSupervisor(stateDir, "test-epoch")
	if err != nil {
		t.Fatalf("new supervisor: %v", err)
	}
	sup.SetGracePeriod(150 * time.Millisecond)
	return harness.DriverDeps{
		Config:     &piTestConfigManager{paths: contracts.Paths{DaemonDir: daemonDir, StateDir: stateDir}},
		Supervisor: sup,
	}, daemonDir
}

// writePiMockWrapper creates a tiny executable shim that execs the current Go test
// binary directly into TestPiHelperProcess without needing TestMain (avoiding conflicts
// with other test files in package external).
func writePiMockWrapper(t *testing.T, scenario string, traceFile string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("unix shell wrapper test skipped on windows")
	}
	dir := t.TempDir()
	wrapperPath := filepath.Join(dir, "mock-pi")
	script := fmt.Sprintf("#!/bin/sh\nexport ZEPHYR_PI_HELPER_MODE=%q\nexport ZEPHYR_PI_HELPER_TRACE=%q\nexec %q -test.run=^TestPiHelperProcess$ -- \"$@\"\n",
		scenario, traceFile, os.Args[0])
	if err := os.WriteFile(wrapperPath, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock pi wrapper: %v", err)
	}
	return wrapperPath
}

type piMockTraceRecord struct {
	Args              []string          `json:"args,omitempty"`
	PiCodingAgentDir  string            `json:"pi_coding_agent_dir,omitempty"`
	GrandchildPID     int               `json:"grandchild_pid,omitempty"`
	ReceivedCommands  []json.RawMessage `json:"received_commands,omitempty"`
	ReceivedUIReplies []json.RawMessage `json:"received_ui_replies,omitempty"`
}

// TestPiHelperProcess acts as a real subprocess speaking Pi's JSONL RPC protocol.
func TestPiHelperProcess(t *testing.T) {
	mode := os.Getenv("ZEPHYR_PI_HELPER_MODE")
	if mode == "" {
		return
	}
	tracePath := os.Getenv("ZEPHYR_PI_HELPER_TRACE")

	// Extract arguments after "--".
	var cliArgs []string
	for i, arg := range os.Args {
		if arg == "--" {
			cliArgs = os.Args[i+1:]
			break
		}
	}

	// Handle `--version` probe directly.
	for _, a := range cliArgs {
		if a == "--version" {
			fmt.Fprintln(os.Stderr, "[pi-subagents] diagnostic warning on stderr")
			fmt.Fprintln(os.Stdout, "1.7.0-mock")
			os.Exit(0)
		}
	}

	trace := piMockTraceRecord{
		Args:             cliArgs,
		PiCodingAgentDir: os.Getenv("PI_CODING_AGENT_DIR"),
	}
	writeTrace := func() {
		if tracePath == "" {
			return
		}
		if b, err := json.Marshal(trace); err == nil {
			_ = os.WriteFile(tracePath, b, 0o600)
		}
	}
	writeTrace()

	emitJSON := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = os.Stdout.Write(append(b, '\n'))
	}

	// Emit non-JSON prefix noise and fire-and-forget TUI requests like real Pi extensions do.
	fmt.Fprintln(os.Stdout, "[pi-mock] non-json diagnostic line that must be skipped")
	emitJSON(map[string]any{
		"type":      "extension_ui_request",
		"id":        "tui-status-1",
		"method":    "setStatus",
		"statusKey": "goal",
	})
	emitJSON(map[string]any{
		"type":      "extension_ui_request",
		"id":        "tui-widget-1",
		"method":    "setWidget",
		"widgetKey": "goal",
	})

	if mode == "grandchild" {
		// Spawn a long-lived grandchild in the same process group (no Setsid).
		gc := exec.Command("sleep", "60")
		if err := gc.Start(); err == nil {
			trace.GrandchildPID = gc.Process.Pid
			writeTrace()
		}
	}

	reader := bufio.NewReaderSize(os.Stdin, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := strings.TrimSpace(string(line))
			if trimmed != "" {
				var req map[string]any
				if jsonErr := json.Unmarshal([]byte(trimmed), &req); jsonErr == nil {
					reqType, _ := req["type"].(string)
					reqID, _ := req["id"].(string)
					if reqType == "extension_ui_response" {
						trace.ReceivedUIReplies = append(trace.ReceivedUIReplies, json.RawMessage(trimmed))
						writeTrace()
						// After confirm approval resolves, emit a select dialog, then complete.
						switch reqID {
						case "ui-confirm-1":
							emitJSON(map[string]any{
								"type":    "extension_ui_request",
								"id":      "ui-select-1",
								"method":  "select",
								"title":   "Choose action",
								"options": []string{"Allow once", "Deny"},
							})
						case "ui-select-1":
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        "post-approval-done",
								},
							})
							emitJSON(map[string]any{
								"type": "message_end",
								"message": map[string]any{
									"role":       "assistant",
									"stopReason": "stop",
									"usage": map[string]any{
										"input":      120,
										"output":     45,
										"cacheRead":  10,
										"cacheWrite": 5,
										"cost":       map[string]any{"total": 0.0125},
									},
								},
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})
						}
						continue
					}

					trace.ReceivedCommands = append(trace.ReceivedCommands, json.RawMessage(trimmed))
					writeTrace()

					switch reqType {
					case "get_state":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "get_state",
							"success": true,
							"data": map[string]any{
								"sessionId":   "pi-mock-session-001",
								"sessionFile": "/tmp/mock-session.jsonl",
								"isStreaming": false,
							},
						})
					case "prompt":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "prompt",
							"success": true,
							"data":    map[string]any{"disposition": "started"},
						})
						switch mode {
						case "large":
							bigText := strings.Repeat("A", 300*1024)
							bigTool := strings.Repeat("B", 300*1024)
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        bigText,
								},
							})
							emitJSON(map[string]any{
								"type":       "tool_execution_start",
								"toolCallId": "tc-big",
								"toolName":   "bash",
								"args":       map[string]any{"command": "cat big.log"},
							})
							emitJSON(map[string]any{
								"type":       "tool_execution_end",
								"toolCallId": "tc-big",
								"toolName":   "bash",
								"result": map[string]any{
									"content": []map[string]any{{"type": "text", "text": bigTool}},
								},
								"isError":    false,
								"durationMs": 42,
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})

						case "lifecycle":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "thinking_delta",
									"contentIndex": 0,
									"delta":        "analyzing workspace",
								},
							})
							emitJSON(map[string]any{
								"type":       "extension_ui_request",
								"id":         "ui-notify-1",
								"method":     "notify",
								"notifyType": "warning",
								"message":    "extension heads-up",
							})
							emitJSON(map[string]any{
								"type":       "extension_ui_request",
								"id":         "ui-unknown-1",
								"method":     "customCanvasWidget",
								"statusText": "should-be-ignored",
							})
							emitJSON(map[string]any{
								"type":    "extension_ui_request",
								"id":      "ui-confirm-1",
								"method":  "confirm",
								"title":   "Run dangerous command?",
								"message": "rm -rf /tmp/demo",
							})

						case "abort":
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        "working...",
								},
							})

						case "crash":
							fmt.Fprintln(os.Stderr, "FATAL: simulated pi crash detail xyz-987")
							os.Exit(23)

						default:
							emitJSON(map[string]any{"type": "agent_start"})
							emitJSON(map[string]any{
								"type": "message_update",
								"assistantMessageEvent": map[string]any{
									"type":         "text_delta",
									"contentIndex": 0,
									"delta":        "ok",
								},
							})
							emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
							emitJSON(map[string]any{"type": "agent_settled", "aborted": false})
						}

					case "steer":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "steer",
							"success": true,
							"data":    map[string]any{"disposition": "queued"},
						})

					case "follow_up":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "follow_up",
							"success": true,
							"data":    map[string]any{"disposition": "queued"},
						})

					case "abort":
						emitJSON(map[string]any{
							"id":      reqID,
							"type":    "response",
							"command": "abort",
							"success": true,
						})
						emitJSON(map[string]any{"type": "agent_end", "willRetry": false})
						emitJSON(map[string]any{"type": "agent_settled", "aborted": true})
					}
				}
			}
		}
		if err != nil {
			if mode == "grandchild" {
				// Simulate a slow process that ignores stdin EOF briefly so Close must reap the whole group.
				time.Sleep(10 * time.Second)
			}
			os.Exit(0)
		}
	}
}

func readPiTrace(t *testing.T, tracePath string) piMockTraceRecord {
	t.Helper()
	raw, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace file: %v", err)
	}
	var rec piMockTraceRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatalf("unmarshal trace file: %v", err)
	}
	return rec
}

func waitForPiEvent(t *testing.T, ch <-chan contracts.CanonicalEvent, timeout time.Duration, pred func(contracts.CanonicalEvent) bool) contracts.CanonicalEvent {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("events channel closed before expected event arrived")
			}
			if pred(ev) {
				return ev
			}
		case <-deadline:
			t.Fatalf("timed out after %v waiting for expected canonical event", timeout)
		}
	}
}

func TestPiDriverKindAndCapabilities(t *testing.T) {
	drv := NewPiDriver()
	if drv.Kind() != corev1.HarnessKind_HARNESS_KIND_PI {
		t.Fatalf("expected HARNESS_KIND_PI, got %v", drv.Kind())
	}

	caps := piCapabilities()
	if !caps.GetSupportsSteer() || !caps.GetSupportsFollowUp() ||
		!caps.GetSupportsSessionResume() || !caps.GetSupportsStreaming() ||
		!caps.GetSupportsToolApproval() {
		t.Fatalf("expected steer/follow_up/resume/streaming/tool_approval=true, got %+v", caps)
	}
	if caps.GetSupportsApprovalRewrite() || caps.GetSupportsCheckpointUndo() || caps.GetUsesCoreModelCatalog() {
		t.Fatalf("expected rewrite/undo/core_model_catalog=false, got %+v", caps)
	}
}

func TestPiMockLaunchArgsNoAtFileAndDefaultEnv(t *testing.T) {
	deps, daemonDir := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "basic", traceFile)

	// Set a sentinel env var to verify default mode preserves inherited PI_CODING_AGENT_DIR.
	const sentinelAgentDir = "/tmp/zephyr-test-inherited-pi-agent-dir"
	t.Setenv("PI_CODING_AGENT_DIR", sentinelAgentDir)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:         "sess-args-1",
			WorkspaceRoot:     t.TempDir(),
			EffectiveCWD:      t.TempDir(),
			ExternalSessionID: "resume-id-42",
			ModelProvider:     "openai",
			ModelID:           "gpt-4.1",
		},
		&contracts.HarnessConfigEntry{
			Enabled:    true,
			BinaryPath: wrapper,
		},
		deps,
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if sess.ExternalSessionID() != "pi-mock-session-001" {
		t.Fatalf("expected external session id from get_state, got %q", sess.ExternalSessionID())
	}

	// Submit a turn with Mentions to verify mentions go into stdin JSON prompt, never CLI @file args.
	handle, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID:   "turn-mentions-1",
		Prompt:   "Inspect these files",
		Mentions: []string{"README.md", "internal/harness/external/pi.go"},
	})
	if err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	if handle.TurnID != "turn-mentions-1" {
		t.Fatalf("unexpected turn id %q", handle.TurnID)
	}

	waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled && ev.TurnStatus == corev1.TurnStatus_TURN_STATUS_COMPLETED
	})

	trace := readPiTrace(t, traceFile)
	expectedSessionDir := filepath.Join(daemonDir, "harnesses", "pi", "sessions")
	argsJoined := strings.Join(trace.Args, " ")

	if !strings.Contains(argsJoined, "--mode rpc") {
		t.Fatalf("expected --mode rpc in args, got %v", trace.Args)
	}
	if !strings.Contains(argsJoined, "--session-dir "+expectedSessionDir) {
		t.Fatalf("expected isolated --session-dir %q in args, got %v", expectedSessionDir, trace.Args)
	}
	if !strings.Contains(argsJoined, "--session resume-id-42") {
		t.Fatalf("expected --session resume-id-42 in args, got %v", trace.Args)
	}
	if !strings.Contains(argsJoined, "--provider openai --model gpt-4.1") {
		t.Fatalf("expected --provider/--model in args, got %v", trace.Args)
	}
	for _, a := range trace.Args {
		if strings.HasPrefix(a, "@") {
			t.Fatalf("forbidden CLI @file arg found: %q in %v", a, trace.Args)
		}
	}
	if trace.PiCodingAgentDir != sentinelAgentDir {
		t.Fatalf("default mode must not override PI_CODING_AGENT_DIR: want %q, got %q", sentinelAgentDir, trace.PiCodingAgentDir)
	}

	// Verify prompt message carried the mentions inside stdin JSON.
	foundPromptWithMentions := false
	for _, raw := range trace.ReceivedCommands {
		var cmd map[string]any
		_ = json.Unmarshal(raw, &cmd)
		if cmd["type"] == "prompt" {
			msg, _ := cmd["message"].(string)
			if strings.Contains(msg, "README.md") && strings.Contains(msg, "internal/harness/external/pi.go") && strings.Contains(msg, "Inspect these files") {
				foundPromptWithMentions = true
			}
		}
	}
	if !foundPromptWithMentions {
		t.Fatalf("expected mentions embedded in stdin prompt JSON, got commands: %s", trace.ReceivedCommands)
	}
}

func TestPiMockEnvIsolation(t *testing.T) {
	t.Run("isolate_agent_dir option", func(t *testing.T) {
		deps, daemonDir := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "basic", traceFile)
		t.Setenv("PI_CODING_AGENT_DIR", "/tmp/should-be-overridden")

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-iso-1",
				WorkspaceRoot: t.TempDir(),
			},
			&contracts.HarnessConfigEntry{
				Enabled:    true,
				BinaryPath: wrapper,
				Options:    map[string]string{"isolate_agent_dir": "true"},
			},
			deps,
		)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		wantDir := filepath.Join(daemonDir, "harnesses", "pi", "agent")
		trace := readPiTrace(t, traceFile)
		if trace.PiCodingAgentDir != wantDir {
			t.Fatalf("expected PI_CODING_AGENT_DIR=%q, got %q", wantDir, trace.PiCodingAgentDir)
		}
		if st, err := os.Stat(wantDir); err != nil || !st.IsDir() {
			t.Fatalf("expected isolated agent dir %q to exist: err=%v", wantDir, err)
		}
	})

	t.Run("InjectZephyrAPI forces isolation", func(t *testing.T) {
		deps, daemonDir := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "basic", traceFile)
		t.Setenv("PI_CODING_AGENT_DIR", "/tmp/should-be-overridden")

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-iso-2",
				WorkspaceRoot: t.TempDir(),
			},
			&contracts.HarnessConfigEntry{
				Enabled:         true,
				BinaryPath:      wrapper,
				InjectZephyrAPI: true,
			},
			deps,
		)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		wantDir := filepath.Join(daemonDir, "harnesses", "pi", "agent")
		trace := readPiTrace(t, traceFile)
		if trace.PiCodingAgentDir != wantDir {
			t.Fatalf("expected PI_CODING_AGENT_DIR=%q when InjectZephyrAPI=true, got %q", wantDir, trace.PiCodingAgentDir)
		}
	})
}

func TestPiMockLargeJSONLZeroTruncation(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "large", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:     "sess-large-1",
			WorkspaceRoot: t.TempDir(),
		},
		&contracts.HarnessConfigEntry{Enabled: true, BinaryPath: wrapper},
		deps,
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-large-1",
		Prompt: "emit huge payload",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	const wantSize = 300 * 1024
	var gotTextLen, gotToolLen int
	settled := false

	timeout := time.After(5 * time.Second)
	for !settled {
		select {
		case ev, ok := <-sess.Events():
			if !ok {
				t.Fatalf("events closed unexpectedly")
			}
			switch ev.Kind {
			case contracts.CanonicalEventTextDelta:
				gotTextLen += len(ev.TextDelta)
			case contracts.CanonicalEventToolCallCompleted:
				gotToolLen = len(ev.Output)
				if ev.DurationMs != 42 {
					t.Fatalf("expected duration 42ms, got %d", ev.DurationMs)
				}
			case contracts.CanonicalEventTurnSettled:
				settled = true
			}
		case <-timeout:
			t.Fatalf("timed out waiting for large payload events (text=%d, tool=%d)", gotTextLen, gotToolLen)
		}
	}

	if gotTextLen != wantSize {
		t.Fatalf("expected >256KiB text delta %d bytes without truncation, got %d", wantSize, gotTextLen)
	}
	if gotToolLen != wantSize {
		t.Fatalf("expected >256KiB tool output %d bytes without truncation, got %d", wantSize, gotToolLen)
	}
}

func TestPiMockLifecycleSteerFollowUpApprovalAndAbort(t *testing.T) {
	t.Run("steer, follow_up and extension_ui_request roundtrip", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "lifecycle", traceFile)

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-life-1",
				WorkspaceRoot: t.TempDir(),
			},
			&contracts.HarnessConfigEntry{Enabled: true, BinaryPath: wrapper},
			deps,
		)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
			TurnID: "turn-life-1",
			Prompt: "run workflow",
		}); err != nil {
			t.Fatalf("StartTurn failed: %v", err)
		}

		if err := sess.Steer(context.Background(), "focus on tests first"); err != nil {
			t.Fatalf("Steer failed: %v", err)
		}
		if err := sess.FollowUp(context.Background(), "summarize changes"); err != nil {
			t.Fatalf("FollowUp failed: %v", err)
		}

		// Wait for thinking, notify notice, and confirm approval request (while unknown TUI request is safely ignored).
		var sawThinking, sawNotify bool
		var confirmEv contracts.CanonicalEvent
		deadline := time.After(5 * time.Second)
		for confirmEv.ApprovalID == "" {
			select {
			case ev := <-sess.Events():
				switch ev.Kind {
				case contracts.CanonicalEventThinkingDelta:
					if ev.ThinkingDelta == "analyzing workspace" {
						sawThinking = true
					}
				case contracts.CanonicalEventSystemNotice:
					if ev.NoticeCode == "pi_extension_notify" && ev.NoticeMessage == "extension heads-up" {
						sawNotify = true
					}
				case contracts.CanonicalEventApprovalRequested:
					confirmEv = ev
				}
			case <-deadline:
				t.Fatalf("timed out waiting for confirm approval request")
			}
		}
		if !sawThinking || !sawNotify {
			t.Fatalf("expected thinking=%v and notify=%v before approval", sawThinking, sawNotify)
		}
		if confirmEv.ApprovalID != "ui-confirm-1" || confirmEv.SupportsRewrite {
			t.Fatalf("unexpected confirm approval event: %+v", confirmEv)
		}

		// Reject rewrite attempt honestly with ErrUnsupported.
		if err := sess.ResolveApproval(context.Background(), "ui-confirm-1", contracts.ApprovalDecision{
			Kind:             corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
			UpdatedInputJSON: `{"patched":true}`,
		}); !errors.Is(err, contracts.ErrUnsupported) {
			t.Fatalf("expected ErrUnsupported for rewrite on Pi, got %v", err)
		}

		// Resolve confirm -> ALLOW.
		if err := sess.ResolveApproval(context.Background(), "ui-confirm-1", contracts.ApprovalDecision{
			Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW,
		}); err != nil {
			t.Fatalf("ResolveApproval confirm failed: %v", err)
		}

		// Expect follow-up select dialog.
		selectEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventApprovalRequested && ev.ApprovalID == "ui-select-1"
		})
		if selectEv.ToolName != "pi_extension_ui:select" {
			t.Fatalf("unexpected select tool name: %q", selectEv.ToolName)
		}

		// Resolve select -> DENY (sends cancelled: true).
		if err := sess.ResolveApproval(context.Background(), "ui-select-1", contracts.ApprovalDecision{
			Kind: corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY,
		}); err != nil {
			t.Fatalf("ResolveApproval select failed: %v", err)
		}

		var sawPostText, sawUsage bool
		settledEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "post-approval-done" {
				sawPostText = true
			}
			if ev.Kind == contracts.CanonicalEventUsageUpdated && ev.Usage != nil && ev.Usage.InputTokens == 120 && ev.Usage.OutputTokens == 45 {
				sawUsage = true
			}
			return ev.Kind == contracts.CanonicalEventTurnSettled
		})
		if !sawPostText || !sawUsage {
			t.Fatalf("expected post-approval text=%v and usage=%v", sawPostText, sawUsage)
		}
		if settledEv.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
			t.Fatalf("expected COMPLETED, got %v", settledEv.TurnStatus)
		}

		// Verify wire-level steer, follow_up and extension_ui_response records.
		trace := readPiTrace(t, traceFile)
		var sawSteerCmd, sawFollowUpCmd bool
		for _, raw := range trace.ReceivedCommands {
			var cmd map[string]any
			_ = json.Unmarshal(raw, &cmd)
			if cmd["type"] == "steer" && cmd["message"] == "focus on tests first" {
				sawSteerCmd = true
			}
			if cmd["type"] == "follow_up" && cmd["message"] == "summarize changes" {
				sawFollowUpCmd = true
			}
		}
		if !sawSteerCmd || !sawFollowUpCmd {
			t.Fatalf("expected steer=%v and follow_up=%v on wire", sawSteerCmd, sawFollowUpCmd)
		}
		if len(trace.ReceivedUIReplies) != 2 {
			t.Fatalf("expected 2 extension_ui_response records, got %d", len(trace.ReceivedUIReplies))
		}
		var confirmReply, selectReply map[string]any
		_ = json.Unmarshal(trace.ReceivedUIReplies[0], &confirmReply)
		_ = json.Unmarshal(trace.ReceivedUIReplies[1], &selectReply)
		if confirmReply["confirmed"] != true {
			t.Fatalf("expected confirmed=true for confirm dialog, got %v", confirmReply)
		}
		if selectReply["cancelled"] != true {
			t.Fatalf("expected cancelled=true for denied select dialog, got %v", selectReply)
		}
	})

	t.Run("interrupt sends abort and settles aborted", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "abort", traceFile)

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-abort-1",
				WorkspaceRoot: t.TempDir(),
			},
			&contracts.HarnessConfigEntry{Enabled: true, BinaryPath: wrapper},
			deps,
		)
		if err != nil {
			t.Fatalf("Open failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
			TurnID: "turn-abort-1",
			Prompt: "long task",
		}); err != nil {
			t.Fatalf("StartTurn failed: %v", err)
		}

		waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventTextDelta
		})

		if err := sess.Interrupt(context.Background(), "turn-abort-1", "user cancelled"); err != nil {
			t.Fatalf("Interrupt failed: %v", err)
		}

		settledEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
			return ev.Kind == contracts.CanonicalEventTurnSettled
		})
		if settledEv.TurnStatus != corev1.TurnStatus_TURN_STATUS_ABORTED {
			t.Fatalf("expected TURN_STATUS_ABORTED, got %v", settledEv.TurnStatus)
		}
	})
}

func TestPiMockCrashCapturesStderrToTurnFailed(t *testing.T) {
	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "crash", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:     "sess-crash-1",
			WorkspaceRoot: t.TempDir(),
		},
		&contracts.HarnessConfigEntry{Enabled: true, BinaryPath: wrapper},
		deps,
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-crash-1",
		Prompt: "trigger crash",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settledEv := waitForPiEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settledEv.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TURN_STATUS_FAILED, got %v", settledEv.TurnStatus)
	}
	if !strings.Contains(settledEv.ErrorMessage, "simulated pi crash detail xyz-987") {
		t.Fatalf("expected stderr tail in error message, got %q", settledEv.ErrorMessage)
	}
}

func TestPiMockCloseReapsProcessGroupAndGrandchild(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix process group test skipped on windows")
	}

	deps, _ := newPiTestDeps(t)
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "grandchild", traceFile)

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:     "sess-pgid-1",
			WorkspaceRoot: t.TempDir(),
		},
		&contracts.HarnessConfigEntry{Enabled: true, BinaryPath: wrapper},
		deps,
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	piSess := sess.(*piSession)
	pgid := piSess.processGroupID()
	if pgid <= 0 {
		t.Fatalf("expected valid positive pgid, got %d", pgid)
	}

	trace := readPiTrace(t, traceFile)
	if trace.GrandchildPID <= 0 {
		t.Fatalf("expected mock process to spawn grandchild PID, got %d", trace.GrandchildPID)
	}

	// Confirm the process group and grandchild are alive prior to Close.
	if err := syscall.Kill(-pgid, 0); err != nil {
		t.Fatalf("expected process group %d to be alive before Close: %v", pgid, err)
	}
	if err := syscall.Kill(trace.GrandchildPID, 0); err != nil {
		t.Fatalf("expected grandchild %d to be alive before Close: %v", trace.GrandchildPID, err)
	}

	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Verify the entire process group (-pgid) returns ESRCH after Close.
	if err := syscall.Kill(-pgid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for -pgid (%d) after Close, got %v", pgid, err)
	}
	if err := syscall.Kill(trace.GrandchildPID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("expected ESRCH for grandchild PID %d after Close, got %v", trace.GrandchildPID, err)
	}
}

func TestPiProbeRealAndMissingBinary(t *testing.T) {
	drv := NewPiDriver()

	// 1. Missing configured binary must report Available=false without silent fallback.
	missingPath := filepath.Join(t.TempDir(), "nonexistent-pi-binary")
	missingInfo := drv.Probe(context.Background(), &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: missingPath,
	})
	if missingInfo.GetAvailable() {
		t.Fatalf("expected Available=false for missing binary %q", missingPath)
	}
	if strings.TrimSpace(missingInfo.GetUnavailableReason()) == "" {
		t.Fatalf("expected non-empty UnavailableReason for missing binary")
	}

	// 2. Probe local real `pi` binary if installed on this machine.
	realInfo := drv.Probe(context.Background(), nil)
	if !realInfo.GetAvailable() {
		t.Skipf("local pi binary not installed on host: %s", realInfo.GetUnavailableReason())
	}
	if strings.TrimSpace(realInfo.GetVersion()) == "" {
		t.Fatalf("expected non-empty version for real pi binary")
	}
	t.Logf("detected local pi version: %s", realInfo.GetVersion())

	// 3. Snapshot user's real ~/.pi/agent/sessions directory before running isolated RPC probe.
	homeDir, _ := os.UserHomeDir()
	userSessionsDir := filepath.Join(homeDir, ".pi", "agent", "sessions")
	beforeSnapshot := snapshotPiDirEntries(userSessionsDir)

	deps, daemonDir := newPiTestDeps(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Open real `pi --mode rpc --session-dir <tmp>` (executes read-only get_state on open).
	sess, err := drv.Open(
		ctx,
		contracts.OpenSessionOptions{
			SessionID:     "sess-real-probe-1",
			WorkspaceRoot: t.TempDir(),
			EffectiveCWD:  t.TempDir(),
			HarnessOptions: map[string]string{
				"no_extensions": "true",
			},
		},
		&contracts.HarnessConfigEntry{Enabled: true},
		deps,
	)
	if err != nil {
		t.Fatalf("real pi Open (get_state) failed: %v", err)
	}

	extID := sess.ExternalSessionID()
	if extID == "" {
		_ = sess.Close(context.Background())
		t.Fatalf("expected real pi get_state to populate ExternalSessionID")
	}
	t.Logf("real pi isolated external session id: %s", extID)

	piSess := sess.(*piSession)
	pgid := piSess.processGroupID()

	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("real pi Close failed: %v", err)
	}

	if runtime.GOOS != "windows" && pgid > 0 {
		if err := syscall.Kill(-pgid, 0); !errors.Is(err, syscall.ESRCH) {
			t.Fatalf("expected real pi process group -%d to exit cleanly (ESRCH), got %v", pgid, err)
		}
	}

	// Verify isolated session dir was created under temp daemonDir and real user sessions were untouched.
	isoDir := filepath.Join(daemonDir, "harnesses", "pi", "sessions")
	if st, err := os.Stat(isoDir); err != nil || !st.IsDir() {
		t.Fatalf("expected isolated session dir %q to exist: err=%v", isoDir, err)
	}
	afterSnapshot := snapshotPiDirEntries(userSessionsDir)
	if beforeSnapshot != afterSnapshot {
		t.Fatalf("real user ~/.pi/agent/sessions was modified!\nbefore: %s\nafter:  %s", beforeSnapshot, afterSnapshot)
	}
}

func snapshotPiDirEntries(root string) string {
	var parts []string
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil || rel == "." {
			return nil
		}
		if d.IsDir() {
			parts = append(parts, "D:"+rel)
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			parts = append(parts, "F:"+rel)
			return nil
		}
		parts = append(parts, "F:"+rel+":"+strconv.FormatInt(info.Size(), 10))
		return nil
	})
	return strings.Join(parts, "|")
}
