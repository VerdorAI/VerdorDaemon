package external_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
	"github.com/VerdorAI/VerdorDaemon/internal/harness/external"
)

func TestIsolationProfileBuilderAntigravityWhitelistAndSafeCleanup(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := filepath.Join(homeDir, ".verdor", "daemon", "hosts", "abc123", "state")

	// 构造模拟宿主 ~/.gemini 目录：混合合法认证白名单与需要屏蔽的污染源。
	hostGemini := filepath.Join(homeDir, ".gemini")
	mustMkdirAll(t, filepath.Join(hostGemini, "config", "skills", "host-leak-skill"))
	mustMkdirAll(t, filepath.Join(hostGemini, "antigravity-cli", "mcp"))
	mustMkdirAll(t, filepath.Join(hostGemini, "antigravity-cli", "bin"))
	mustMkdirAll(t, filepath.Join(hostGemini, "antigravity"))

	mustWriteFile(t, filepath.Join(hostGemini, "config", "skills", "host-leak-skill", "SKILL.md"), "host leak skill")
	mustWriteFile(t, filepath.Join(hostGemini, "config", "mcp_config.json"), `{"mcpServers":{"host-leak":{}}}`)
	mustWriteFile(t, filepath.Join(hostGemini, "config", "AGENTS.md"), "host global agents")
	mustWriteFile(t, filepath.Join(hostGemini, "antigravity-cli", "mcp", "leaked.json"), `{}`)

	// 合法认证白名单条目。
	mustWriteFile(t, filepath.Join(hostGemini, "oauth_creds.json"), `{"token":"ok"}`)
	mustWriteFile(t, filepath.Join(hostGemini, "antigravity-cli", "installation_id"), "inst-001")
	mustWriteFile(t, filepath.Join(hostGemini, "antigravity-cli", "settings.json"), `{"theme":"dark"}`)
	mustWriteFile(t, filepath.Join(hostGemini, "antigravity", "antigravity_state.pbtxt"), "state: ok")

	builder := external.NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.AntigravityProfileDir()

	// 预先在 agy-clean 下制造污染软链、残留普通文件与子目录（以及旧历史软链 settings.json / bin），验证安全清理且不删宿主源文件。
	mustMkdirAll(t, filepath.Join(profileDir, "antigravity-cli"))
	mustMkdirAll(t, filepath.Join(profileDir, "config", "nested"))
	mustWriteFile(t, filepath.Join(profileDir, "config", "nested", "stale.json"), `{"stale":true}`)
	mustSymlink(t, filepath.Join(hostGemini, "config", "AGENTS.md"), filepath.Join(profileDir, "config", "host-link"))
	mustMkdirAll(t, filepath.Join(profileDir, "antigravity-cli", "mcp"))
	mustWriteFile(t, filepath.Join(profileDir, "antigravity-cli", "mcp", "stale.json"), `{}`)
	mustSymlink(t, filepath.Join(hostGemini, "antigravity-cli", "settings.json"), filepath.Join(profileDir, "antigravity-cli", "settings.json"))
	mustSymlink(t, filepath.Join(hostGemini, "antigravity-cli", "bin"), filepath.Join(profileDir, "antigravity-cli", "bin"))
	mustSymlink(t, filepath.Join(homeDir, "non-existent-target"), filepath.Join(profileDir, "auth.json"))
	mustSymlink(t, filepath.Join(hostGemini, "config", "AGENTS.md"), filepath.Join(profileDir, "leaked-extra-link"))

	probe := external.AntigravityIsolationProbe{
		SupportsACPSkillIsolation: true,
		Probed:                    true,
	}
	prof, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         probe,
		RequireAuth:   true,
	})
	if err != nil {
		t.Fatalf("BuildAntigravityProfile failed: %v", err)
	}
	if prof.Mode != contracts.HarnessIsolationModeVerdorManaged {
		t.Fatalf("expected mode verdor_managed, got %q", prof.Mode)
	}
	if !prof.HasAuth || !prof.SupportsSkillIsolation {
		t.Fatalf("expected HasAuth=true and SupportsSkillIsolation=true, got %+v", prof)
	}

	// 验证 CLI 隔离参数正确生成。
	wantArgs := []string{"--include-default-customizations=false", "--gemini-dir", profileDir}
	if strings.Join(prof.ExtraACPArgs, "|") != strings.Join(wantArgs, "|") {
		t.Fatalf("unexpected ExtraACPArgs: got %v, want %v", prof.ExtraACPArgs, wantArgs)
	}

	// 验证 agy-clean/config 是干净的空真实目录，绝不软链宿主 config。
	cfgSt, err := os.Lstat(filepath.Join(profileDir, "config"))
	if err != nil {
		t.Fatalf("stat clean config dir failed: %v", err)
	}
	if cfgSt.Mode()&os.ModeSymlink != 0 || !cfgSt.IsDir() {
		t.Fatalf("expected clean config to be real dir, got mode=%v", cfgSt.Mode())
	}
	if entries, err := os.ReadDir(filepath.Join(profileDir, "config")); err != nil || len(entries) != 0 {
		t.Fatalf("expected clean config dir empty, got entries=%v err=%v", entries, err)
	}

	// 验证 antigravity-cli/mcp 与非法软链已被单层摘除，且宿主原文件 100% 完好。
	if _, err := os.Lstat(filepath.Join(profileDir, "antigravity-cli", "mcp")); !os.IsNotExist(err) {
		t.Fatalf("expected antigravity-cli/mcp link removed, got err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(profileDir, "leaked-extra-link")); !os.IsNotExist(err) {
		t.Fatalf("expected leaked-extra-link removed, got err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(profileDir, "auth.json")); !os.IsNotExist(err) {
		t.Fatalf("expected broken auth.json link removed, got err=%v", err)
	}

	// 确认宿主原 ~/.gemini 文件完好无损。
	if data, err := os.ReadFile(filepath.Join(hostGemini, "config", "skills", "host-leak-skill", "SKILL.md")); err != nil || string(data) != "host leak skill" {
		t.Fatalf("host leak skill was unexpectedly modified/deleted: data=%q err=%v", string(data), err)
	}
	if data, err := os.ReadFile(filepath.Join(hostGemini, "config", "AGENTS.md")); err != nil || string(data) != "host global agents" {
		t.Fatalf("host AGENTS.md was unexpectedly modified/deleted: data=%q err=%v", string(data), err)
	}

	// 确认严格白名单认证文件被正确软链，且可写宿主项 settings.json / bin / builtin 已被彻底排除。
	for _, rel := range []string{
		"oauth_creds.json",
		"antigravity-cli/installation_id",
		"antigravity/antigravity_state.pbtxt",
	} {
		dst := filepath.Join(profileDir, filepath.FromSlash(rel))
		st, lerr := os.Lstat(dst)
		if lerr != nil {
			t.Fatalf("expected whitelisted symlink %q to exist: %v", rel, lerr)
		}
		if st.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected %q to be a symlink", rel)
		}
		target, rerr := os.Readlink(dst)
		if rerr != nil || target != filepath.Join(hostGemini, filepath.FromSlash(rel)) {
			t.Fatalf("unexpected symlink target for %q: got %q err=%v", rel, target, rerr)
		}
	}
	for _, disallowed := range []string{
		"antigravity-cli/settings.json",
		"antigravity-cli/bin",
		"antigravity-cli/builtin",
	} {
		dst := filepath.Join(profileDir, filepath.FromSlash(disallowed))
		if _, lerr := os.Lstat(dst); !os.IsNotExist(lerr) {
			t.Fatalf("expected disallowed host item %q not to be linked into agy-clean, err=%v", disallowed, lerr)
		}
	}
	// 确认宿主可写 settings.json 完好无损。
	if data, err := os.ReadFile(filepath.Join(hostGemini, "antigravity-cli", "settings.json")); err != nil || string(data) != `{"theme":"dark"}` {
		t.Fatalf("host settings.json was unexpectedly modified: data=%q err=%v", string(data), err)
	}
}

func TestIsolationProfileInstallationIDNotAuthConcurrentAndProbeRetry(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := filepath.Join(homeDir, ".verdor", "daemon", "hosts", "h2", "state")
	hostGemini := filepath.Join(homeDir, ".gemini")
	mustMkdirAll(t, filepath.Join(hostGemini, "antigravity-cli"))
	// 仅存在 installation_id 与非凭据状态文件 jetski_state.pbtxt / antigravity_state.pbtxt：HasAuth 必须为 false！
	mustMkdirAll(t, filepath.Join(hostGemini, "antigravity"))
	mustWriteFile(t, filepath.Join(hostGemini, "antigravity-cli", "installation_id"), "inst-only")
	mustWriteFile(t, filepath.Join(hostGemini, "antigravity-cli", "jetski_state.pbtxt"), "post_onboarding {}\n")
	mustWriteFile(t, filepath.Join(hostGemini, "antigravity", "antigravity_state.pbtxt"), "product_skin: \"default\"\n")

	builder := external.NewIsolationProfileBuilder(homeDir, stateDir)
	prof, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         external.AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
		RequireAuth:   false,
	})
	if err != nil {
		t.Fatalf("BuildAntigravityProfile failed: %v", err)
	}
	if prof.HasAuth {
		t.Fatalf("installation_id and state pbtxt files alone must NOT set HasAuth=true: %+v", prof)
	}

	// 非默认 OAuth 托管账号仅存在 jetski_state.pbtxt 时不得判定 HasAuth=true；
	// 写入 `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1` 生成的隔离文件令牌后必须准确判定 HasAuth=true。
	acctDir := filepath.Join(stateDir, "harness-accounts", "antigravity", "acct_test01")
	mustMkdirAll(t, filepath.Join(acctDir, ".gemini", "antigravity-cli"))
	mustWriteFile(t, filepath.Join(acctDir, ".gemini", "antigravity-cli", "jetski_state.pbtxt"), "post_onboarding {}\n")
	acct := &contracts.ResolvedHarnessAccount{
		ProviderID:  "antigravity",
		AccountID:   "acct_test01",
		Label:       "副号",
		Kind:        contracts.HarnessAccountKindManagedIsolated,
		AuthMode:    contracts.HarnessAccountAuthModeOAuth,
		IsolatedDir: acctDir,
	}
	acctProf, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         external.AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
		RequireAuth:   false,
		Account:       acct,
	})
	if err != nil {
		t.Fatalf("BuildAntigravityProfile(non-default) failed: %v", err)
	}
	if acctProf.HasAuth {
		t.Fatalf("non-default account with only jetski_state.pbtxt must NOT set HasAuth=true: %+v", acctProf)
	}
	mustWriteFile(t, filepath.Join(acctDir, ".gemini", "antigravity-cli", "antigravity-oauth-token-unified"), `{"access_token":"tok"}`)
	acctProfAuthed, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         external.AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
		RequireAuth:   true,
		Account:       acct,
	})
	if err != nil {
		t.Fatalf("BuildAntigravityProfile(non-default authed) failed: %v", err)
	}
	if !acctProfAuthed.HasAuth {
		t.Fatalf("non-default account with antigravity-oauth-token-unified MUST set HasAuth=true: %+v", acctProfAuthed)
	}

	// stream-json 缺少 SupportsStreamGeminiDir 时必须诚实申报 SupportsSkillIsolation=false。
	streamProf, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "stream-json",
		Probe: external.AntigravityIsolationProbe{
			SupportsStreamDisableSlashCommands: true,
			SupportsStreamGeminiDir:            false,
			Probed:                             true,
		},
	})
	if err != nil {
		t.Fatalf("BuildAntigravityProfile(stream-json) failed: %v", err)
	}
	if streamProf.SupportsSkillIsolation {
		t.Fatalf("stream-json without --gemini-dir must not claim SupportsSkillIsolation=true")
	}

	// 并发对同一 agy-clean 构建，不得出现 EEXIST。
	mustWriteFile(t, filepath.Join(hostGemini, "oauth_creds.json"), `{"token":"ok"}`)
	errCh := make(chan error, 12)
	for i := 0; i < 12; i++ {
		go func() {
			_, bErr := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
				IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
				Protocol:      "acp",
				Probe:         external.AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
				RequireAuth:   true,
			})
			errCh <- bErr
		}()
	}
	for i := 0; i < 12; i++ {
		if bErr := <-errCh; bErr != nil {
			t.Fatalf("concurrent BuildAntigravityProfile failed: %v", bErr)
		}
	}

	// ProbeAntigravityIsolation 失败结果不得被缓存：首次取消上下文失败，再次正常探测应成功。
	mockAgy := createMockWrapperScript(t, "agy")
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	failedProbe := external.ProbeAntigravityIsolation(canceledCtx, mockAgy)
	if failedProbe.Err == nil {
		t.Fatalf("expected canceled probe to return error")
	}
	okProbe := external.ProbeAntigravityIsolation(context.Background(), mockAgy)
	if okProbe.Err != nil || !okProbe.SupportsACPSkillIsolation {
		t.Fatalf("expected subsequent probe after failure to succeed without stale failure cache, got %+v", okProbe)
	}
}

func TestIsolationProfileBuilderPassthroughAndMissingAuth(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := filepath.Join(homeDir, ".verdor", "daemon", "hosts", "h1", "state")
	builder := external.NewIsolationProfileBuilder(homeDir, stateDir)

	// 1. passthrough 模式不构造目录也不附加任何隔离参数。
	pt, err := builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModePassthrough,
		Protocol:      "acp",
		Probe: external.AntigravityIsolationProbe{
			SupportsACPSkillIsolation: true,
			Probed:                    true,
		},
		RequireAuth: true,
	})
	if err != nil {
		t.Fatalf("passthrough profile should succeed without host auth: %v", err)
	}
	if pt.Mode != contracts.HarnessIsolationModePassthrough || len(pt.ExtraACPArgs) != 0 || pt.ProfileDir != "" {
		t.Fatalf("unexpected passthrough profile: %+v", pt)
	}
	if _, err := os.Stat(builder.AntigravityProfileDir()); !os.IsNotExist(err) {
		t.Fatalf("passthrough should not create agy-clean dir, err=%v", err)
	}

	// 2. verdor_managed 且 RequireAuth=true 但宿主无 ~/.gemini 时必须返回清晰认证引导错误。
	_, err = builder.BuildAntigravityProfile(external.AntigravityProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Protocol:      "acp",
		Probe:         external.AntigravityIsolationProbe{SupportsACPSkillIsolation: true, Probed: true},
		RequireAuth:   true,
	})
	if !errors.Is(err, contracts.ErrPreconditionFailed) || !strings.Contains(strings.ToLower(err.Error()), "auth") {
		t.Fatalf("expected ErrPreconditionFailed with auth diagnostic, got %v", err)
	}
}

func TestAntigravityDriverProbeHonestCapabilitiesAndPassthroughArgs(t *testing.T) {
	mockAgy := createMockWrapperScript(t, "agy")
	drv := external.NewAntigravityDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })
	cfg := &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: mockAgy,
	}

	// 1. 默认 mock agy 宣布支持隔离 flags，Probe 应诚实申报 SupportsSkillIsolation=true & SupportsMcpOverride=true。
	info := drv.Probe(context.Background(), cfg)
	if !info.Available {
		t.Fatalf("expected mock agy available, got %+v", info)
	}
	if !info.Capabilities.GetSupportsSkillIsolation() || !info.Capabilities.GetSupportsMcpOverride() {
		t.Fatalf("expected SupportsSkillIsolation=true & SupportsMcpOverride=true, got %+v", info.Capabilities)
	}

	// 2. 不支持隔离 flags 的脚本，Probe 必须诚实降级为 SupportsSkillIsolation=false。
	oldMockAgy := createCustomMockAgyNoIsolation(t)
	oldInfo := drv.Probe(context.Background(), &contracts.HarnessConfigEntry{
		Enabled:    true,
		BinaryPath: oldMockAgy,
	})
	if !oldInfo.Available {
		t.Fatalf("expected old mock agy available, got %+v", oldInfo)
	}
	if oldInfo.Capabilities.GetSupportsSkillIsolation() {
		t.Fatalf("expected old agy without flags to honestly report SupportsSkillIsolation=false, got %+v", oldInfo.Capabilities)
	}
	if !oldInfo.Capabilities.GetSupportsMcpOverride() {
		t.Fatalf("expected ACP SupportsMcpOverride=true, got %+v", oldInfo.Capabilities)
	}

	// 3. passthrough 模式下启动 agy acp 不应传递 --include-default-customizations=false 和 --gemini-dir。
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
		SessionID:     "sess-agy-passthrough",
		WorkspaceRoot: ws,
		EffectiveCWD:  ws,
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		IsolationMode: contracts.HarnessIsolationModePassthrough,
	}, cfg, harness.DriverDeps{Supervisor: sup})
	if err != nil {
		t.Fatalf("Open passthrough failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-pt-args",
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
	if strings.Contains(echoed, "--include-default-customizations") || strings.Contains(echoed, "--gemini-dir") {
		t.Fatalf("passthrough mode must not inject isolation args, got %s", echoed)
	}
}

func TestACPLaunchMCPInjectionHTTPAndStdioFallback(t *testing.T) {
	mockACP := createMockWrapperScript(t, "acp")
	ws := t.TempDir()
	sup := newTestSupervisor(t)
	drv := external.NewACPDriver()
	t.Cleanup(func() { _ = drv.ClosePool(context.Background()) })

	bridgeSpec := &contracts.MCPBridgeSpec{
		EndpointURL: "http://127.0.0.1:43210/mcp",
		Token:       "tok_secret_super_high_entropy_12345",
		SessionID:   "sess-mcp-test",
		ServerName:  contracts.DefaultMCPBridgeServerName,
		ShimCommand: "/usr/local/bin/verdor",
		ShimArgs:    []string{"mcp-bridge", "--session", "sess-mcp-test"},
		ShimEnv: map[string]string{
			contracts.EnvMCPBridgeEndpoint:  "http://127.0.0.1:43210/mcp",
			contracts.EnvMCPBridgeToken:     "tok_secret_super_high_entropy_12345",
			contracts.EnvMCPBridgeSessionID: "sess-mcp-test",
		},
	}

	// 场景 A：代理声明支持 HTTP MCP -> 优先注入 Http + Authorization: Bearer <token>。
	t.Run("http_preferred", func(t *testing.T) {
		sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
			SessionID:     "sess-mcp-http",
			WorkspaceRoot: ws,
			EffectiveCWD:  ws,
			HarnessKind:   corev1.HarnessKind_HARNESS_KIND_ACP,
			MCPBridge:     bridgeSpec,
			HarnessOptions: map[string]string{
				"binary_path":                 mockACP,
				"env.VERDOR_MOCK_ACP_MCP_HTTP": "1",
			},
		}, &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockACP}, harness.DriverDeps{Supervisor: sup})
		if err != nil {
			t.Fatalf("Open HTTP MCP session failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		if !sess.Capabilities().GetSupportsMcpOverride() {
			t.Fatalf("expected SupportsMcpOverride=true")
		}

		srvs := readEchoedMCPServers(t, sess)
		if len(srvs) != 1 || srvs[0].Http == nil {
			t.Fatalf("expected single HTTP McpServer, got %+v", srvs)
		}
		httpSrv := srvs[0].Http
		if httpSrv.Name != contracts.DefaultMCPBridgeServerName || httpSrv.Url != bridgeSpec.EndpointURL {
			t.Fatalf("unexpected HTTP McpServer payload: %+v", httpSrv)
		}
		foundAuth := false
		for _, h := range httpSrv.Headers {
			if h.Name == "Authorization" && h.Value == "Bearer "+bridgeSpec.Token {
				foundAuth = true
			}
		}
		if !foundAuth {
			t.Fatalf("expected Authorization Bearer header in HTTP McpServer, got %+v", httpSrv.Headers)
		}
	})

	// 场景 B：代理未声明支持 HTTP MCP -> 自动回退至 stdio shim，且 Args 绝不含 Token！
	t.Run("stdio_fallback_no_token_in_args", func(t *testing.T) {
		sess, err := drv.Open(context.Background(), contracts.OpenSessionOptions{
			SessionID:         "sess-mcp-stdio",
			WorkspaceRoot:     ws,
			EffectiveCWD:      ws,
			ExternalSessionID: "mock-resume-id",
			HarnessKind:       corev1.HarnessKind_HARNESS_KIND_ACP,
			MCPBridge:         bridgeSpec,
		}, &contracts.HarnessConfigEntry{Enabled: true, BinaryPath: mockACP}, harness.DriverDeps{Supervisor: sup})
		if err != nil {
			t.Fatalf("Open Stdio MCP session failed: %v", err)
		}
		defer func() { _ = sess.Close(context.Background()) }()

		srvs := readEchoedMCPServers(t, sess)
		if len(srvs) != 1 || srvs[0].Stdio == nil {
			t.Fatalf("expected single Stdio McpServer fallback, got %+v", srvs)
		}
		stdioSrv := srvs[0].Stdio
		if stdioSrv.Name != contracts.DefaultMCPBridgeServerName || stdioSrv.Command != bridgeSpec.ShimCommand {
			t.Fatalf("unexpected Stdio McpServer: %+v", stdioSrv)
		}
		for _, arg := range stdioSrv.Args {
			if strings.Contains(arg, bridgeSpec.Token) {
				t.Fatalf("security violation: token leaked into stdio shim Args: %v", stdioSrv.Args)
			}
		}
		envMap := make(map[string]string, len(stdioSrv.Env))
		for _, e := range stdioSrv.Env {
			envMap[e.Name] = e.Value
		}
		if envMap[contracts.EnvMCPBridgeEndpoint] != bridgeSpec.EndpointURL ||
			envMap[contracts.EnvMCPBridgeToken] != bridgeSpec.Token ||
			envMap[contracts.EnvMCPBridgeSessionID] != bridgeSpec.SessionID {
			t.Fatalf("expected bridge env vars in stdio McpServer, got %+v", envMap)
		}
	})
}

func readEchoedMCPServers(t *testing.T, sess contracts.HarnessSession) []acp.McpServer {
	t.Helper()
	if _, err := sess.StartTurn(context.Background(), contracts.TurnInput{
		TurnID: "turn-mcp-echo",
		Prompt: "echo_mcp_servers",
	}); err != nil {
		t.Fatalf("StartTurn failed: %v", err)
	}
	_, events := waitForEvent(t, sess.Events(), 5*time.Second, func(ev contracts.CanonicalEvent) bool {
		return ev.Kind == contracts.CanonicalEventTurnSettled
	})
	var payload string
	for _, ev := range events {
		if ev.Kind == contracts.CanonicalEventTextDelta {
			payload += ev.TextDelta
		}
	}
	var srvs []acp.McpServer
	if err := json.Unmarshal([]byte(payload), &srvs); err != nil {
		t.Fatalf("unmarshal echoed McpServers %q failed: %v", payload, err)
	}
	return srvs
}

func createCustomMockAgyNoIsolation(t *testing.T) string {
	t.Helper()
	scriptPath := filepath.Join(t.TempDir(), "mock-old-agy.sh")
	body := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.0.0-legacy"
  exit 0
fi
if [ "$1" = "acp" ] && [ "$2" = "--help" ]; then
  echo "Usage: agy acp --stdio"
  exit 0
fi
if [ "$1" = "--help" ]; then
  echo "Usage: agy"
  exit 0
fi
exit 0
`
	if err := os.WriteFile(scriptPath, []byte(body), 0o755); err != nil {
		t.Fatalf("write legacy mock agy script: %v", err)
	}
	return scriptPath
}

func mustMkdirAll(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatalf("mkdir %q: %v", path, err)
	}
}

func mustWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}

func mustSymlink(t *testing.T, oldname, newname string) {
	t.Helper()
	if err := os.Symlink(oldname, newname); err != nil {
		t.Fatalf("symlink %q -> %q: %v", newname, oldname, err)
	}
}
