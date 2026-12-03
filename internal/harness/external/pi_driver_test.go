package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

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

	// 预设哨兵环境变量，验证默认模式保留宿主机继承的 PI_CODING_AGENT_DIR。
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

	// 提交含 Mentions 的回合，确认文件引用随 stdin JSON 提示词下发，绝不作为 CLI @file 参数传递。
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

	// 验证标准输入 JSON prompt 负载中已正确内联 Mentions 文件列表。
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
