package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiDriverKindAndCapabilities(t *testing.T) {
	drv := NewPiDriver()
	if drv.Kind() != corev1.HarnessKind_HARNESS_KIND_PI {
		t.Fatalf("expected HARNESS_KIND_PI, got %v", drv.Kind())
	}

	caps := piCapabilities()
	if !caps.GetSupportsSteer() || !caps.GetSupportsFollowUp() ||
		!caps.GetSupportsSessionResume() || !caps.GetSupportsStreaming() ||
		!caps.GetSupportsToolApproval() || !caps.GetSupportsApprovalRewrite() ||
		!caps.GetSupportsSkillIsolation() || !caps.GetSupportsMcpOverride() ||
		!caps.GetSupportsSessionFork() || !caps.GetSupportsQueueControl() ||
		!caps.GetSupportsStructuredUiPrompt() {
		t.Fatalf("expected Pi capabilities to report full wave1B support, got %+v", caps)
	}
	if caps.GetSupportsCheckpointUndo() || caps.GetUsesCoreModelCatalog() {
		t.Fatalf("expected undo/core_model_catalog=false, got %+v", caps)
	}

	// 验证当底层 CLI 探针不支持扩展与隔离参数时，Probe 结果与运行时能力诚实降级。
	degraded := piCapabilitiesForProbe(PiIsolationProbe{Probed: true})
	if degraded.GetSupportsApprovalRewrite() || degraded.GetSupportsMcpOverride() || degraded.GetSupportsSkillIsolation() {
		t.Fatalf("expected unsupported isolation probe to disable rewrite/mcp/skill isolation, got %+v", degraded)
	}
}

func TestPiMockLaunchArgsNoAtFileAndDefaultEnv(t *testing.T) {
	deps, daemonDir := newPiTestDeps(t)
	stateDir := deps.Config.Paths().StateDir
	traceFile := filepath.Join(t.TempDir(), "trace.json")
	wrapper := writePiMockWrapper(t, "basic", traceFile)

	// 预设哨兵环境变量，验证默认 verdor_managed 模式强制隔离 PI_CODING_AGENT_DIR 到 pi-clean。
	const sentinelAgentDir = "/tmp/verdor-test-inherited-pi-agent-dir"
	t.Setenv("PI_CODING_AGENT_DIR", sentinelAgentDir)

	effCWD := t.TempDir()
	skillDir := filepath.Join(effCWD, ".agents", "skills", "demo")
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatalf("mkdir skill dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("# Demo"), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}

	drv := NewPiDriver()
	sess, err := drv.Open(
		context.Background(),
		contracts.OpenSessionOptions{
			SessionID:              "sess-args-1",
			WorkspaceRoot:          t.TempDir(),
			EffectiveCWD:           effCWD,
			ExternalSessionID:      "resume-id-42",
			ModelProvider:          "openai",
			ModelID:                "gpt-4.1",
			RegisteredReposSummary: "Registered repos summary",
			MCPBridge: &contracts.MCPBridgeSpec{
				EndpointURL: "http://127.0.0.1:43210/mcp",
				Token:       "tok-secret-123",
				SessionID:   "sess-args-1",
			},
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

	// 验证首轮提示在已通过 --append-system-prompt 注入后不再向用户首句重复拼接仓库摘要。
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
	expectedPiCleanDir := filepath.Join(stateDir, "harness-profiles", "pi-clean")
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
	if !strings.Contains(argsJoined, "--agent-dir "+expectedPiCleanDir) {
		t.Fatalf("expected --agent-dir %q in args, got %v", expectedPiCleanDir, trace.Args)
	}
	if !strings.Contains(argsJoined, "--no-extensions") || !strings.Contains(argsJoined, "--no-skills") {
		t.Fatalf("expected --no-extensions and --no-skills in verdor_managed args, got %v", trace.Args)
	}
	if !strings.Contains(argsJoined, "--skill "+filepath.Join(effCWD, ".agents", "skills")) {
		t.Fatalf("expected --skill pointing to project .agents/skills, got %v", trace.Args)
	}
	if !strings.Contains(argsJoined, "--append-system-prompt ") {
		t.Fatalf("expected --append-system-prompt in args, got %v", trace.Args)
	}
	if !strings.Contains(argsJoined, "verdor-bridge-") {
		t.Fatalf("expected -e <verdor-bridge-*.mjs> in args, got %v", trace.Args)
	}
	for _, a := range trace.Args {
		if strings.HasPrefix(a, "@") {
			t.Fatalf("forbidden CLI @file arg found: %q in %v", a, trace.Args)
		}
	}
	if trace.PiCodingAgentDir != expectedPiCleanDir {
		t.Fatalf("verdor_managed must isolate PI_CODING_AGENT_DIR=%q, got %q", expectedPiCleanDir, trace.PiCodingAgentDir)
	}
	if trace.MCPEndpoint != "http://127.0.0.1:43210/mcp" || trace.MCPToken != "tok-secret-123" {
		t.Fatalf("expected MCP bridge env vars injected, got endpoint=%q token=%q", trace.MCPEndpoint, trace.MCPToken)
	}

	// 验证标准输入 JSON prompt 负载中已正确内联 Mentions 文件列表且未重复拼接 ReposSummary。
	foundPromptWithMentions := false
	for _, raw := range trace.ReceivedCommands {
		var cmd map[string]any
		_ = json.Unmarshal(raw, &cmd)
		if cmd["type"] == "prompt" {
			msg, _ := cmd["message"].(string)
			if strings.Contains(msg, "README.md") && strings.Contains(msg, "Inspect these files") && !strings.Contains(msg, "Registered repos summary") {
				foundPromptWithMentions = true
			}
		}
	}
	if !foundPromptWithMentions {
		t.Fatalf("expected mentions embedded without duplicated repos summary in stdin prompt JSON, got commands: %s", trace.ReceivedCommands)
	}
}

func TestPiMockEnvIsolation(t *testing.T) {
	t.Run("passthrough preserves host env and skips pi-clean while keeping bridge", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "basic", traceFile)
		const hostDir = "/tmp/verdor-host-pi-dir"
		t.Setenv("PI_CODING_AGENT_DIR", hostDir)

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-iso-passthrough",
				WorkspaceRoot: t.TempDir(),
				IsolationMode: contracts.HarnessIsolationModePassthrough,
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

		trace := readPiTrace(t, traceFile)
		if trace.PiCodingAgentDir != hostDir {
			t.Fatalf("passthrough must preserve PI_CODING_AGENT_DIR=%q, got %q", hostDir, trace.PiCodingAgentDir)
		}
		argsJoined := strings.Join(trace.Args, " ")
		if strings.Contains(argsJoined, "--no-extensions") || strings.Contains(argsJoined, "--agent-dir") {
			t.Fatalf("passthrough must not force --no-extensions/--agent-dir, got %v", trace.Args)
		}
		if !strings.Contains(argsJoined, "verdor-bridge-") {
			t.Fatalf("passthrough must still inject verdor-bridge-*.mjs, got %v", trace.Args)
		}
	})

	t.Run("fallback mcp.json written without plaintext token when bridge flag unavailable", func(t *testing.T) {
		deps, _ := newPiTestDeps(t)
		traceFile := filepath.Join(t.TempDir(), "trace.json")
		wrapper := writePiMockWrapper(t, "basic", traceFile)
		t.Setenv("VERDOR_PI_MOCK_NO_ISOLATION", "1")

		drv := NewPiDriver()
		sess, err := drv.Open(
			context.Background(),
			contracts.OpenSessionOptions{
				SessionID:     "sess-fallback-mcp",
				WorkspaceRoot: t.TempDir(),
				MCPBridge: &contracts.MCPBridgeSpec{
					EndpointURL: "http://127.0.0.1:45555/mcp",
					Token:       "super-secret-do-not-write",
					SessionID:   "sess-fallback-mcp",
				},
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

		mcpPath := filepath.Join(deps.Config.Paths().StateDir, "harness-profiles", "pi-clean", "mcp.json")
		raw, err := os.ReadFile(mcpPath)
		if err != nil {
			t.Fatalf("expected fallback mcp.json at %q: %v", mcpPath, err)
		}
		text := string(raw)
		if strings.Contains(text, "super-secret-do-not-write") {
			t.Fatalf("mcp.json must NEVER persist plaintext token: %s", text)
		}
		if !strings.Contains(text, "${"+contracts.EnvMCPBridgeToken+"}") {
			t.Fatalf("expected %s placeholder in mcp.json: %s", contracts.EnvMCPBridgeToken, text)
		}
		if sess.Capabilities().GetSupportsApprovalRewrite() {
			t.Fatalf("expected fallback session without bridge to report SupportsApprovalRewrite=false")
		}
	})
}

func TestPiProbeAndResolveUnderStrippedGUIPATH(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell shebang env PATH test requires Unix")
	}

	fakeHome := t.TempDir()
	localBin := filepath.Join(fakeHome, ".local", "bin")
	npmGlobalBin := filepath.Join(fakeHome, ".npm-global", "bin")
	if err := os.MkdirAll(localBin, 0o755); err != nil {
		t.Fatalf("mkdir localBin: %v", err)
	}
	if err := os.MkdirAll(npmGlobalBin, 0o755); err != nil {
		t.Fatalf("mkdir npmGlobalBin: %v", err)
	}

	// 模拟用户通过 Homebrew / npm-global 安装 node，而 GUI 启动的 Daemon 仅有 /usr/bin:/bin 精简 PATH。
	mockNode := filepath.Join(npmGlobalBin, "node")
	if err := os.WriteFile(mockNode, []byte("#!/bin/sh\nfor arg in \"$@\"; do\n  if [ \"$arg\" = \"--version\" ]; then\n    echo \"1.9.0\"\n    exit 0\n  fi\ndone\necho \"--no-extensions --extension --no-skills --skill --agent-dir --append-system-prompt --offline --tools\"\n"), 0o755); err != nil {
		t.Fatalf("write mock node: %v", err)
	}

	// 模拟官方 ~/.local/bin/pi 脚本经由 `#!/usr/bin/env node` 间接触发 node。
	mockPi := filepath.Join(localBin, "pi")
	piBody := "#!/usr/bin/env node\nconsole.log(process.argv.includes('--version') ? '1.9.0' : '--no-extensions --extension --no-skills --skill --agent-dir --append-system-prompt --offline --tools');\n"
	if err := os.WriteFile(mockPi, []byte(piBody), 0o755); err != nil {
		t.Fatalf("write mock pi: %v", err)
	}

	t.Setenv("HOME", fakeHome)
	t.Setenv("PATH", "/usr/bin:/bin")

	drv := NewPiDriver()
	info := drv.Probe(context.Background(), nil)
	if !info.GetAvailable() {
		t.Fatalf("expected Pi Probe to succeed under stripped GUI PATH, got unavailable reason=%q", info.GetUnavailableReason())
	}
	if info.GetVersion() != "1.9.0" {
		t.Fatalf("expected probed version 1.9.0, got %q", info.GetVersion())
	}
	if info.GetResolvedBinary() != mockPi {
		t.Fatalf("expected resolved binary %q, got %q", mockPi, info.GetResolvedBinary())
	}
	if !info.GetCapabilities().GetSupportsSkillIsolation() || !info.GetCapabilities().GetSupportsMcpOverride() {
		t.Fatalf("expected full probe capabilities under enriched PATH, got %+v", info.GetCapabilities())
	}

	// 移除 ~/.local/bin/pi，验证 ~/.npm-global/bin/pi 等 commonUserBinDirs 也能被发现。
	if err := os.Remove(mockPi); err != nil {
		t.Fatalf("remove mockPi: %v", err)
	}
	npmPi := filepath.Join(npmGlobalBin, "pi")
	if err := os.WriteFile(npmPi, []byte(piBody), 0o755); err != nil {
		t.Fatalf("write npmPi: %v", err)
	}
	resolved, err := resolvePiBinary(nil)
	if err != nil {
		t.Fatalf("expected resolvePiBinary to find %q: %v", npmPi, err)
	}
	if resolved != npmPi {
		t.Fatalf("expected resolved binary %q, got %q", npmPi, resolved)
	}
}
