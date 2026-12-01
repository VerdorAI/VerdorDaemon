package external_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/harness/external"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/supervisor"
)

const (
	helperEnvMode = "ZEPHYR_TEST_HARNESS_HELPER_MODE"
)

// TestHelperProcess is executed in a child process to serve either a real
// ACP v2 agent (using github.com/coder/acp-go-sdk) or a mock Antigravity (`agy`)
// binary supporting `--version`, `acp --stdio`, and `stream-json`.
func TestHelperProcess(t *testing.T) {
	mode := os.Getenv(helperEnvMode)
	if mode == "" {
		return
	}

	args := helperArgsAfterDoubleDash(os.Args)

	switch mode {
	case "acp":
		runMockACPAgent()
	case "agy":
		runMockAgyCLI(args)
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode: %s\n", mode)
		os.Exit(2)
	}
	os.Exit(0)
}

func helperArgsAfterDoubleDash(osArgs []string) []string {
	for i, a := range osArgs {
		if a == "--" {
			return osArgs[i+1:]
		}
	}
	return nil
}

// --- Real Mock ACP Agent using github.com/coder/acp-go-sdk ---

type mockACPAgent struct {
	conn *acp.AgentSideConnection

	mu            sync.Mutex
	mode          string
	configValues  map[string]string
	lastSessionID string
}

var _ acp.Agent = (*mockACPAgent)(nil)

func runMockACPAgent() {
	agent := &mockACPAgent{
		configValues: make(map[string]string),
	}
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin)
	conn.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	agent.conn = conn
	<-conn.Done()
}

func (a *mockACPAgent) Initialize(_ context.Context, _ acp.InitializeRequest) (acp.InitializeResponse, error) {
	return acp.InitializeResponse{
		ProtocolVersion: acp.ProtocolVersionNumber,
		AgentInfo: &acp.Implementation{
			Name:    "Mock ACP Agent",
			Version: "0.9.9-test",
		},
		AgentCapabilities: acp.AgentCapabilities{
			LoadSession: true,
			SessionCapabilities: acp.SessionCapabilities{
				Resume:                &acp.SessionResumeCapabilities{},
				Close:                 &acp.SessionCloseCapabilities{},
				AdditionalDirectories: &acp.SessionAdditionalDirectoriesCapabilities{},
				SystemPrompt:          &acp.SessionSystemPromptCapabilities{},
			},
		},
	}, nil
}

func (a *mockACPAgent) Authenticate(_ context.Context, _ acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	return acp.AuthenticateResponse{}, nil
}

func (a *mockACPAgent) Logout(_ context.Context, _ acp.LogoutRequest) (acp.LogoutResponse, error) {
	return acp.LogoutResponse{}, nil
}

func (a *mockACPAgent) NewSession(_ context.Context, _ acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	id := acp.SessionId("mock-acp-sess-1")
	a.mu.Lock()
	a.lastSessionID = string(id)
	a.mu.Unlock()
	return acp.NewSessionResponse{
		SessionId: id,
	}, nil
}

func (a *mockACPAgent) LoadSession(_ context.Context, req acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	a.mu.Lock()
	a.lastSessionID = string(req.SessionId)
	a.mu.Unlock()
	return acp.LoadSessionResponse{}, nil
}

func (a *mockACPAgent) ResumeSession(_ context.Context, req acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	a.mu.Lock()
	a.lastSessionID = string(req.SessionId)
	a.mu.Unlock()
	return acp.ResumeSessionResponse{}, nil
}

func (a *mockACPAgent) CloseSession(_ context.Context, _ acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}

func (a *mockACPAgent) DeleteSession(_ context.Context, _ acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	return acp.DeleteSessionResponse{}, nil
}

func (a *mockACPAgent) ListSessions(_ context.Context, _ acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}

func (a *mockACPAgent) Cancel(_ context.Context, _ acp.CancelNotification) error {
	return nil
}

func (a *mockACPAgent) SetSessionMode(_ context.Context, req acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	a.mu.Lock()
	a.mode = string(req.ModeId)
	a.mu.Unlock()
	return acp.SetSessionModeResponse{}, nil
}

func (a *mockACPAgent) SetSessionConfigOption(_ context.Context, req acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	if req.ValueId != nil {
		a.mu.Lock()
		a.configValues[string(req.ValueId.ConfigId)] = string(req.ValueId.Value)
		a.mu.Unlock()
	}
	return acp.SetSessionConfigOptionResponse{}, nil
}

func (a *mockACPAgent) Prompt(ctx context.Context, req acp.PromptRequest) (acp.PromptResponse, error) {
	promptText := ""
	for _, blk := range req.Prompt {
		if blk.Text != nil {
			promptText += blk.Text.Text
		}
	}

	switch {
	case strings.HasPrefix(promptText, "stream_and_approve"):
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentThoughtText("analyzing request"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("hello "),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("zephyr"),
		})
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update: acp.StartToolCall(
				"tc-1",
				"run shell command",
				acp.WithStartKind(acp.ToolKindExecute),
				acp.WithStartRawInput(json.RawMessage(`{"cmd":"echo ok"}`)),
			),
		})

		permResp, err := a.conn.RequestPermission(ctx, acp.RequestPermissionRequest{
			SessionId: req.SessionId,
			ToolCall: acp.ToolCallUpdate{
				ToolCallId: "tc-1",
				Title:      acp.PatchSet("run shell command"),
				RawInput:   acp.PatchSet(json.RawMessage(`{"cmd":"echo ok"}`)),
			},
			Options: []acp.PermissionOption{
				{OptionId: "opt_allow_once", Name: "Allow once", Kind: acp.PermissionOptionKindAllowOnce},
				{OptionId: "opt_allow_always", Name: "Allow always", Kind: acp.PermissionOptionKindAllowAlways},
				{OptionId: "opt_reject_once", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce},
			},
		})
		if err != nil {
			return acp.PromptResponse{}, err
		}

		if permResp.Outcome.Selected != nil &&
			(permResp.Outcome.Selected.OptionId == "opt_allow_once" || permResp.Outcome.Selected.OptionId == "opt_allow_always") {
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update: acp.UpdateToolCall(
					"tc-1",
					acp.WithUpdateStatus(acp.ToolCallStatusCompleted),
					acp.WithUpdateContent([]acp.ToolCallContent{
						acp.ToolContent(acp.TextBlock("allowed:" + string(permResp.Outcome.Selected.OptionId))),
					}),
				),
			})
		} else {
			reason := "cancelled"
			if permResp.Outcome.Selected != nil {
				reason = "rejected:" + string(permResp.Outcome.Selected.OptionId)
			}
			_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
				SessionId: req.SessionId,
				Update: acp.UpdateToolCall(
					"tc-1",
					acp.WithUpdateStatus(acp.ToolCallStatusFailed),
					acp.WithUpdateContent([]acp.ToolCallContent{
						acp.ToolContent(acp.TextBlock(reason)),
					}),
				),
			})
		}

		return acp.PromptResponse{
			StopReason: acp.StopReasonEndTurn,
			Usage: &acp.Usage{
				InputTokens:  120,
				OutputTokens: 45,
				TotalTokens:  165,
			},
		}, nil

	case strings.HasPrefix(promptText, "fs_confinement:"):
		// Format: fs_confinement:<workspaceRoot>|<outsideFile>|<symlinkEscape>
		parts := strings.Split(strings.TrimPrefix(promptText, "fs_confinement:"), "|")
		wsRoot, outsideFile, symlinkEscape := parts[0], parts[1], parts[2]

		insideFile := filepath.Join(wsRoot, "nested", "inside.txt")
		if _, err := a.conn.WriteTextFile(ctx, acp.WriteTextFileRequest{
			SessionId: req.SessionId,
			Path:      insideFile,
			Content:   "line1\nline2\nline3",
		}); err != nil {
			return acp.PromptResponse{}, fmt.Errorf("expected inside write to succeed: %w", err)
		}

		readResp, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: req.SessionId,
			Path:      insideFile,
			Line:      acp.Ptr(int64(2)),
			Limit:     acp.Ptr(int64(1)),
		})
		if err != nil {
			return acp.PromptResponse{}, fmt.Errorf("expected inside read to succeed: %w", err)
		}
		if readResp.Content != "line2" {
			return acp.PromptResponse{}, fmt.Errorf("unexpected sliced content: %q", readResp.Content)
		}

		// Must reject traversal via ..
		traversalPath := filepath.Join(wsRoot, "..", filepath.Base(outsideFile))
		if _, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: req.SessionId,
			Path:      traversalPath,
		}); err == nil {
			return acp.PromptResponse{}, errors.New("expected traversal read to be rejected")
		}

		// Must reject direct outside path
		if _, err := a.conn.WriteTextFile(ctx, acp.WriteTextFileRequest{
			SessionId: req.SessionId,
			Path:      outsideFile,
			Content:   "pwned",
		}); err == nil {
			return acp.PromptResponse{}, errors.New("expected outside write to be rejected")
		}

		// Must reject symlink inside workspace pointing outside
		if _, err := a.conn.ReadTextFile(ctx, acp.ReadTextFileRequest{
			SessionId: req.SessionId,
			Path:      symlinkEscape,
		}); err == nil {
			return acp.PromptResponse{}, errors.New("expected symlink escape read to be rejected")
		}

		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("FS_CONFINEMENT_OK"),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil

	case promptText == "block_until_cancel":
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText("working..."),
		})
		<-ctx.Done()
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil

	case promptText == "spawn_grandchild":
		// Spawn a grandchild in our same process group to prove -pgid teardown kills it.
		sub := exec.Command("sleep", "60")
		_ = sub.Start()
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(fmt.Sprintf("GRANDCHILD_PID=%d", sub.Process.Pid)),
		})
		<-ctx.Done()
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil

	case promptText == "crash_nonzero":
		fmt.Fprintln(os.Stderr, "fatal boom from mock acp agent")
		os.Exit(42)

	case promptText == "echo_args":
		rawArgs, _ := json.Marshal(os.Args)
		_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: req.SessionId,
			Update:    acp.UpdateAgentMessageText(string(rawArgs)),
		})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}

	_ = a.conn.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: req.SessionId,
		Update:    acp.UpdateAgentMessageText("echo:" + promptText),
	})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

// --- Mock Antigravity (`agy`) CLI supporting --version, acp, and stream-json ---

func runMockAgyCLI(args []string) {
	for _, a := range args {
		if a == "--version" {
			fmt.Println("1.5.21-mock")
			return
		}
	}
	if len(args) > 0 && args[0] == "acp" {
		runMockACPAgent()
		return
	}

	// stream-json mode
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT)

	enc := json.NewEncoder(os.Stdout)
	writeEvent := func(v any) {
		_ = enc.Encode(v)
	}

	// Echo startup args in init notice so tests can assert exact CLI flag wiring.
	convID := "conv-new-101"
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--conversation" {
			convID = args[i+1]
		}
	}
	argsJSON, _ := json.Marshal(args)
	writeEvent(map[string]any{
		"type":            "system",
		"subtype":         "init:" + string(argsJSON),
		"conversation_id": convID,
	})

	reader := bufio.NewReaderSize(os.Stdin, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			var frame map[string]any
			if jErr := json.Unmarshal(bytes.TrimSpace(line), &frame); jErr == nil {
				typ, _ := frame["type"].(string)
				if typ == "control_request" {
					continue
				}
				prompt := extractPromptFromUserFrame(frame)
				switch prompt {
				case "large_stream":
					writeEvent(map[string]any{
						"type": "content_block_delta",
						"delta": map[string]any{
							"type":     "thinking_delta",
							"thinking": "deep thought",
						},
					})
					// Emit > 100 KiB single NDJSON line to verify no 64 KiB Scanner truncation.
					bigText := strings.Repeat("Z", 100*1024)
					writeEvent(map[string]any{
						"type": "content_block_delta",
						"delta": map[string]any{
							"type": "text_delta",
							"text": bigText,
						},
					})
					writeEvent(map[string]any{
						"type":         "tool_use",
						"tool_call_id": "sj-tc-1",
						"tool_name":    "read_file",
						"input":        map[string]any{"path": "README.md"},
					})
					writeEvent(map[string]any{
						"type":         "tool_result",
						"tool_call_id": "sj-tc-1",
						"tool_name":    "read_file",
						"output":       "file contents ok",
						"is_error":     false,
					})
					writeEvent(map[string]any{
						"type":            "result",
						"subtype":         "success",
						"conversation_id": convID,
						"cost_usd":        0.0125,
						"usage": map[string]any{
							"input_tokens":  300,
							"output_tokens": 120,
						},
					})

				case "block_until_interrupt":
					writeEvent(map[string]any{
						"type": "text_delta",
						"text": "blocking...",
					})
					// Wait for either SIGINT or control_request interrupt on stdin.
					doneWait := make(chan struct{})
					go func() {
						defer close(doneWait)
						for {
							l, rErr := reader.ReadBytes('\n')
							if rErr != nil {
								return
							}
							if bytes.Contains(l, []byte(`"interrupt"`)) {
								return
							}
						}
					}()
					select {
					case <-sigCh:
					case <-doneWait:
					case <-time.After(10 * time.Second):
					}
					writeEvent(map[string]any{
						"type":            "result",
						"subtype":         "interrupted",
						"conversation_id": convID,
					})

				case "crash_nonzero":
					fmt.Fprintln(os.Stderr, "stream-json fatal stderr boom")
					os.Exit(17)
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func extractPromptFromUserFrame(frame map[string]any) string {
	msg, ok := frame["message"].(map[string]any)
	if !ok {
		return ""
	}
	content, ok := msg["content"].([]any)
	if !ok {
		return ""
	}
	var out strings.Builder
	for _, item := range content {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if text, ok := m["text"].(string); ok {
			out.WriteString(text)
		}
	}
	return out.String()
}

// --- Helper builders for tests ---

func createMockWrapperScript(t *testing.T, mode string) string {
	t.Helper()
	scriptPath := filepath.Join(t.TempDir(), "mock-"+mode+".sh")
	// Use `exec` so the Go test binary replaces the shell process cleanly in its -pgid.
	script := fmt.Sprintf("#!/bin/sh\nexport %s=%q\nexec %q -test.run=^TestHelperProcess$ -- \"$@\"\n",
		helperEnvMode, mode, os.Args[0])
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write wrapper script: %v", err)
	}
	return scriptPath
}

func newTestSupervisor(t *testing.T) *supervisor.ProcessSupervisor {
	t.Helper()
	sup, err := supervisor.NewProcessSupervisor(t.TempDir(), "test-epoch")
	if err != nil {
		t.Fatalf("NewProcessSupervisor: %v", err)
	}
	sup.SetGracePeriod(200 * time.Millisecond)
	return sup
}

func waitForEvent(t *testing.T, ch <-chan contracts.CanonicalEvent, timeout time.Duration, pred func(contracts.CanonicalEvent) bool) (contracts.CanonicalEvent, []contracts.CanonicalEvent) {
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

func assertProcessGroupGone(t *testing.T, pgid int) {
	t.Helper()
	if pgid <= 0 {
		t.Fatalf("expected positive pgid, got %d", pgid)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := syscall.Kill(-pgid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("process group -%d still alive after Close (err=%v)", pgid, err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

type pgidProvider interface {
	PGID() int
}

// --- Tests ---

func TestACPSessionFullLifecycleAllowAndDeny(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockBin,
	}

	// Probe succeeds with configured binary.
	info := drv.Probe(context.Background(), cfg)
	if !info.Available || info.Kind != corev1.HarnessKind_HARNESS_KIND_ACP {
		t.Fatalf("expected ACP probe available, got %+v", info)
	}
	if info.Capabilities.SupportsSteer || info.Capabilities.SupportsFollowUp || !info.Capabilities.SupportsToolApproval {
		t.Fatalf("unexpected ACP capabilities: %+v", info.Capabilities)
	}

	// Probe without command reports unavailable cleanly.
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

	// Turn 1: streaming thinking + text + approval ALLOW.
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
	if gotThinking.String() != "analyzing request" || gotText.String() != "hello zephyr" || !gotToolStarted {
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
	if settledEv.Usage == nil || settledEv.Usage.InputTokens != 120 || settledEv.Usage.OutputTokens != 45 {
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

	// Turn 2: approval DENY.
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

func TestACPSessionWorkspaceConfinement(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	baseDir := t.TempDir()
	ws := filepath.Join(baseDir, "workspace")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}

	outsideFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("top-secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkEscape := filepath.Join(ws, "escape_link.txt")
	if err := os.Symlink(outsideFile, symlinkEscape); err != nil {
		t.Fatal(err)
	}

	sup := newTestSupervisor(t)
	sess, err := external.OpenACPSession(context.Background(), external.ACPLaunchConfig{
		Kind:          corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:       mockBin,
		SessionID:     "sess-fs",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("OpenACPSession failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	prompt := fmt.Sprintf("fs_confinement:%s|%s|%s", ws, outsideFile, symlinkEscape)
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-fs",
		Prompt: prompt,
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settled, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("workspace confinement test failed: status=%v err=%s", settled.TurnStatus, settled.ErrorMessage)
	}
	foundOK := false
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "FS_CONFINEMENT_OK" {
			foundOK = true
		}
	}
	if !foundOK {
		t.Fatalf("expected FS_CONFINEMENT_OK text delta, events=%+v", events)
	}

	// Verify outside secret file was NOT modified.
	secretData, err := os.ReadFile(outsideFile)
	if err != nil || string(secretData) != "top-secret" {
		t.Fatalf("outside file was altered: data=%q err=%v", string(secretData), err)
	}
}

func TestACPSessionInterruptAndPGIDCleanup(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)

	sess, err := external.OpenACPSession(context.Background(), external.ACPLaunchConfig{
		Kind:              corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:           mockBin,
		SessionID:         "sess-int",
		WorkspaceRoot:     ws,
		EffectiveCWD:      ws,
		ExternalSessionID: "resumed-acp-77",
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("OpenACPSession failed: %v", err)
	}
	if sess.ExternalSessionID() != "resumed-acp-77" {
		t.Fatalf("expected resumed external session ID resumed-acp-77, got %q", sess.ExternalSessionID())
	}

	// 1. Interrupt active turn.
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-cancel",
		Prompt: "block_until_cancel",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "working..."
	})
	if err := sess.Interrupt(context.Background(), "turn-cancel", "user requested"); err != nil {
		t.Fatalf("Interrupt failed: %v", err)
	}
	settled, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_ABORTED {
		t.Fatalf("expected TURN_STATUS_ABORTED after Interrupt, got %v", settled.TurnStatus)
	}

	// 2. Spawn a grandchild inside the process group and verify Close kills entire -pgid.
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-grandchild",
		Prompt: "spawn_grandchild",
	}); err != nil {
		t.Fatalf("StartTurn(spawn_grandchild) failed: %v", err)
	}
	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && strings.HasPrefix(ev.TextDelta, "GRANDCHILD_PID=")
	})

	pgid := sess.(pgidProvider).PGID()
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	assertProcessGroupGone(t, pgid)
}

func TestACPSessionNonZeroExitCapturesStderr(t *testing.T) {
	mockBin := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)

	sess, err := external.OpenACPSession(context.Background(), external.ACPLaunchConfig{
		Kind:          corev1.HarnessKind_HARNESS_KIND_ACP,
		Command:       mockBin,
		SessionID:     "sess-crash",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("OpenACPSession failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-crash",
		Prompt: "crash_nonzero",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settled, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TURN_STATUS_FAILED on crash, got %v", settled.TurnStatus)
	}
	if !strings.Contains(settled.ErrorMessage, "fatal boom from mock acp agent") {
		t.Fatalf("expected stderr tail in ErrorMessage, got %q", settled.ErrorMessage)
	}
}

func TestAntigravityDriverProbeLocalAndMissing(t *testing.T) {
	drv := external.NewAntigravityDriver()

	// 1. Explicit missing binary must report Available=false without silent fallback.
	missingCfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: filepath.Join(t.TempDir(), "does-not-exist-agy"),
	}
	missingInfo := drv.Probe(context.Background(), missingCfg)
	if missingInfo.Available || missingInfo.UnavailableReason == "" {
		t.Fatalf("expected missing agy probe unavailable, got %+v", missingInfo)
	}
	if _, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		WorkspaceRoot: t.TempDir(),
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
	}, missingCfg, harness.DriverDeps{}); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when agy binary missing, got %v", err)
	}

	// 2. Disabled entry must report Available=false.
	disabledInfo := drv.Probe(context.Background(), &contracts.HarnessConfigEntry{Enabled: false})
	if disabledInfo.Available {
		t.Fatalf("expected disabled agy probe unavailable, got %+v", disabledInfo)
	}

	// 3. Real local probe if /Users/xiaolfeng/.local/bin/agy (or agy in PATH) is installed.
	if _, err := os.Stat("/Users/xiaolfeng/.local/bin/agy"); err == nil {
		realInfo := drv.Probe(context.Background(), nil)
		if !realInfo.Available {
			t.Fatalf("expected real local agy to be available, got %+v", realInfo)
		}
		if strings.TrimSpace(realInfo.Version) == "" {
			t.Fatalf("expected non-empty agy version, got %+v", realInfo)
		}
		if realInfo.Protocol != "acp" {
			t.Fatalf("expected default protocol acp, got %q", realInfo.Protocol)
		}
		if !realInfo.Capabilities.SupportsStreaming || !realInfo.Capabilities.SupportsToolApproval || !realInfo.Capabilities.SupportsSessionResume {
			t.Fatalf("unexpected real agy capabilities: %+v", realInfo.Capabilities)
		}
		if realInfo.Capabilities.SupportsSteer || realInfo.Capabilities.SupportsFollowUp {
			t.Fatalf("unexpected steer/followup on agy ACP: %+v", realInfo.Capabilities)
		}
	}
}

func TestAntigravityDriverACPProtocolWithMockBinary(t *testing.T) {
	mockAgy := createMockWrapperScript(t, "agy")
	ws := t.TempDir()
	extraDir := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewAntigravityDriver()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockAgy,
	}

	info := drv.Probe(context.Background(), cfg)
	if !info.Available || info.Version != "1.5.21-mock" {
		t.Fatalf("expected mock agy probe available with version 1.5.21-mock, got %+v", info)
	}

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-agy-acp",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		HarnessOptions: map[string]string{
			"sandbox": "true",
			"agent":   "reviewer",
			"add_dir": extraDir,
			"mode":    "plan",
		},
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("AntigravityDriver ACP Open failed: %v", err)
	}
	if sess.Kind() != corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY {
		t.Fatalf("expected HARNESS_KIND_ANTIGRAVITY, got %v", sess.Kind())
	}

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-echo-args",
		Prompt: "echo_args",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	_, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})

	var echoed string
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTextDelta {
			echoed += ev.TextDelta
		}
	}
	for _, wantFlag := range []string{"acp", "--stdio", "--sandbox", "--agent", "reviewer", "--add-dir", extraDir} {
		if !strings.Contains(echoed, wantFlag) {
			t.Fatalf("expected agy acp invocation to contain %q, got %s", wantFlag, echoed)
		}
	}
	// Verify unsupported CLI flags (--mode) were NOT passed directly to `agy acp`.
	if strings.Contains(echoed, `"--mode"`) {
		t.Fatalf("agy acp must not receive unsupported --mode CLI flag, got %s", echoed)
	}

	pgid := sess.(pgidProvider).PGID()
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	assertProcessGroupGone(t, pgid)
}

func TestAntigravityDriverStreamJSONLifecycleAndInterrupt(t *testing.T) {
	mockAgy := createMockWrapperScript(t, "agy")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewAntigravityDriver()

	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockAgy,
		Options: map[string]string{
			"protocol": "stream-json",
		},
	}

	info := drv.Probe(context.Background(), cfg)
	if !info.Available || info.Protocol != "stream-json" || info.Capabilities.SupportsToolApproval {
		t.Fatalf("unexpected stream-json probe info: %+v", info)
	}

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:         "sess-agy-sj",
		WorkspaceRoot:     ws,
		EffectiveCWD:      ws,
		HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		ExternalSessionID: "conv-prev-7",
		ModelID:           "gemini-2.5-pro",
		HarnessOptions: map[string]string{
			"protocol": "stream-json",
			"mode":     "plan",
			"effort":   "high",
			"sandbox":  "true",
		},
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("stream-json Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	// Wait for init system notice carrying exact CLI args and conversation ID.
	initEv, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "stream_json_init"
	})
	for _, want := range []string{"--input-format", "stream-json", "--output-format", "-p=", "--mode", "plan", "--model", "gemini-2.5-pro", "--effort", "high", "--sandbox", "--conversation", "conv-prev-7"} {
		if !strings.Contains(initEv.NoticeMessage, want) {
			t.Fatalf("expected stream-json args to include %q, got %s", want, initEv.NoticeMessage)
		}
	}
	if sess.ExternalSessionID() != "conv-prev-7" {
		t.Fatalf("expected ExternalSessionID conv-prev-7, got %q", sess.ExternalSessionID())
	}

	// Turn 1: >100 KiB NDJSON payload + thinking + tool lifecycle + usage + settled.
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-big",
		Prompt: "large_stream",
	}); err != nil {
		t.Fatalf("StartTurn(large_stream) failed: %v", err)
	}
	settled, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED, got %v (err=%s)", settled.TurnStatus, settled.ErrorMessage)
	}
	var gotText, gotThinking string
	gotToolStart, gotToolDone := false, false
	for _, ev := range events {
		switch ev.Kind {
		case contracts.CanonicalEventTextDelta:
			gotText += ev.TextDelta
		case contracts.CanonicalEventThinkingDelta:
			gotThinking += ev.ThinkingDelta
		case contracts.CanonicalEventToolCallStarted:
			if ev.ToolCallID == "sj-tc-1" && ev.ToolName == "read_file" {
				gotToolStart = true
			}
		case contracts.CanonicalEventToolCallCompleted:
			if ev.ToolCallID == "sj-tc-1" && ev.Output == "file contents ok" {
				gotToolDone = true
			}
		}
	}
	if len(gotText) != 100*1024 {
		t.Fatalf("expected 100 KiB text without truncation, got %d bytes", len(gotText))
	}
	if gotThinking != "deep thought" || !gotToolStart || !gotToolDone {
		t.Fatalf("missing stream-json events: thinking=%q toolStart=%v toolDone=%v", gotThinking, gotToolStart, gotToolDone)
	}
	if settled.Usage == nil || settled.Usage.InputTokens != 300 || settled.Usage.OutputTokens != 120 || settled.Usage.CostUSD != 0.0125 {
		t.Fatalf("unexpected usage: %+v", settled.Usage)
	}

	// Turn 2: Interrupt settles cleanly as ABORTED.
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-sj-int",
		Prompt: "block_until_interrupt",
	}); err != nil {
		t.Fatalf("StartTurn(block_until_interrupt) failed: %v", err)
	}
	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTextDelta && ev.TextDelta == "blocking..."
	})
	if err := sess.Interrupt(context.Background(), "turn-sj-int", "stop"); err != nil {
		t.Fatalf("Interrupt failed: %v", err)
	}
	aborted, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if aborted.TurnStatus != corev1.TurnStatus_TURN_STATUS_ABORTED {
		t.Fatalf("expected TURN_STATUS_ABORTED, got %v", aborted.TurnStatus)
	}

	pgid := sess.(pgidProvider).PGID()
	if err := sess.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	assertProcessGroupGone(t, pgid)
}

func TestAntigravityDriverStreamJSONCrashCapturesStderr(t *testing.T) {
	mockAgy := createMockWrapperScript(t, "agy")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewAntigravityDriver()

	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-agy-crash",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		HarnessOptions: map[string]string{
			"protocol": "stream-json",
		},
	}, &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockAgy,
	}, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventSystemNotice && ev.NoticeCode == "stream_json_init"
	})

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-sj-crash",
		Prompt: "crash_nonzero",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}

	settled, _ := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	if settled.TurnStatus != corev1.TurnStatus_TURN_STATUS_FAILED {
		t.Fatalf("expected TURN_STATUS_FAILED, got %v", settled.TurnStatus)
	}
	if !strings.Contains(settled.ErrorMessage, "stream-json fatal stderr boom") {
		t.Fatalf("expected stderr tail in ErrorMessage, got %q", settled.ErrorMessage)
	}
}
