package external

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestPiCleanIsolationWhitelistAndNoHostMutation(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	hostAgentDir := filepath.Join(homeDir, ".pi", "agent")
	if err := os.MkdirAll(filepath.Join(hostAgentDir, "extensions"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(hostAgentDir, "skills", "host-skill"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(hostAgentDir, "prompts"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(hostAgentDir, "themes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(hostAgentDir, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}

	// 白名单凭据与模型目录。
	if err := os.WriteFile(filepath.Join(hostAgentDir, "auth.json"), []byte(`{"anthropic":{"type":"api_key","key":"secret"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostAgentDir, "models.json"), []byte(`{"providers":{"xlf":{}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostAgentDir, "models-store.json"), []byte(`{"cached":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	// 非白名单宿主配置文件，绝不能出现在 pi-clean 中。
	if err := os.WriteFile(filepath.Join(hostAgentDir, "settings.json"), []byte(`{"theme":"dark"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostAgentDir, "mcp.json"), []byte(`{"mcpServers":{"bad":{}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostAgentDir, "AGENTS.md"), []byte("host agents"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostAgentDir, "extensions", "provider.ts"), []byte("export default () => {}"), 0o600); err != nil {
		t.Fatal(err)
	}

	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	profileDir := builder.PiProfileDir()
	if err := os.MkdirAll(profileDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// 预先制造非白名单软链与悬空软链，确认单层摘除而不伤及宿主文件。
	if err := os.Symlink(filepath.Join(hostAgentDir, "settings.json"), filepath.Join(profileDir, "settings.json")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(hostAgentDir, "extensions"), filepath.Join(profileDir, "extensions")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(hostAgentDir, "missing.json"), filepath.Join(profileDir, "dangling.json")); err != nil {
		t.Fatal(err)
	}

	profile, err := builder.BuildPiProfile(PiProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Probe: PiIsolationProbe{
			Probed:                   true,
			SupportsAgentDir:         true,
			SupportsNoExtensions:     true,
			SupportsExtensionFlag:    true,
			SupportsSkillFlags:       true,
			SupportsNoApprove:        true,
			SupportsOffline:          true,
			SupportsNoPromptTemplates: true,
			SupportsNoThemes:         true,
		},
		RequireAuth:        true,
		AllowExtensionsRaw: `["provider.ts", "../escape.ts", "~/nonexistent.ts", "~/", "~/.pi/agent/../agent"]`,
	})
	if err != nil {
		t.Fatalf("BuildPiProfile failed: %v", err)
	}

	if !profile.HasAuth {
		t.Fatalf("expected HasAuth=true")
	}
	if !profile.SupportsSkillIsolation {
		t.Fatalf("expected SupportsSkillIsolation=true")
	}
	if len(profile.LinkedAuthEntries) != 3 {
		t.Fatalf("expected 3 linked entries, got %v", profile.LinkedAuthEntries)
	}
	for _, forbidden := range []string{"settings.json", "extensions", "dangling.json", "mcp.json", "AGENTS.md", "skills"} {
		if _, lerr := os.Lstat(filepath.Join(profileDir, forbidden)); !os.IsNotExist(lerr) {
			t.Fatalf("expected forbidden entry %q to be absent from pi-clean, lstat err=%v", forbidden, lerr)
		}
	}
	// 宿主文件必须完好无损。
	for _, hostMustExist := range []string{"settings.json", "mcp.json", "AGENTS.md", "extensions/provider.ts"} {
		if _, err := os.Stat(filepath.Join(hostAgentDir, hostMustExist)); err != nil {
			t.Fatalf("host file %q must remain intact: %v", hostMustExist, err)
		}
	}
	if len(profile.AllowedExtensions) != 1 || !strings.HasSuffix(profile.AllowedExtensions[0], filepath.Join("extensions", "provider.ts")) {
		t.Fatalf("expected only provider.ts in AllowedExtensions, got %v", profile.AllowedExtensions)
	}
	if len(profile.Warnings) != 4 {
		t.Fatalf("expected 4 warnings for traversal/home/missing extensions, got %v", profile.Warnings)
	}

	// 验证 extensions 目录内的外逃软链在相对路径白名单校验中会被拦截。
	outsideExt := filepath.Join(t.TempDir(), "outside.ts")
	if err := os.WriteFile(outsideExt, []byte("export default () => {}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideExt, filepath.Join(hostAgentDir, "extensions", "escape-symlink.ts")); err != nil {
		t.Fatal(err)
	}
	escapeProfile, err := builder.BuildPiProfile(PiProfileOptions{
		IsolationMode:      contracts.HarnessIsolationModeVerdorManaged,
		AllowExtensionsRaw: "escape-symlink.ts",
	})
	if err != nil {
		t.Fatalf("BuildPiProfile with symlink escape test failed: %v", err)
	}
	if len(escapeProfile.AllowedExtensions) != 0 {
		t.Fatalf("symlink escaping extensions dir must be rejected, got %v", escapeProfile.AllowedExtensions)
	}
}

func TestPiCleanIsolationAuthRequiredAndConcurrentBuild(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	// 清空常见 API Key 环境变量防止宿主环境干扰未授权判定。
	for _, k := range piAuthEnvVars {
		t.Setenv(k, "")
	}

	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	_, err := builder.BuildPiProfile(PiProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		RequireAuth:   true,
	})
	if err == nil || !strings.Contains(err.Error(), "pi auth login") {
		t.Fatalf("expected pi auth required error with guidance, got %v", err)
	}

	// 写入有效 auth.json 后验证并发构建零 EEXIST 竞态。
	hostAgentDir := filepath.Join(homeDir, ".pi", "agent")
	if err := os.MkdirAll(hostAgentDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostAgentDir, "auth.json"), []byte(`{"openai":{"type":"api_key","key":"sk-test"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, berr := builder.BuildPiProfile(PiProfileOptions{
				IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
				RequireAuth:   true,
				UseFallbackMCPFile: true,
				MCPBridge: &contracts.MCPBridgeSpec{
					ServerName:  "verdor-core",
					EndpointURL: "http://127.0.0.1:43210/mcp",
					Token:       "secret-raw-token-must-never-appear-on-disk",
				},
			})
			if berr != nil {
				errs <- berr
			}
		}()
	}
	wg.Wait()
	close(errs)
	for berr := range errs {
		t.Fatalf("concurrent BuildPiProfile error: %v", berr)
	}

	// 验证降级 mcp.json 存在且不含明文 Token。
	mcpBytes, err := os.ReadFile(filepath.Join(builder.PiProfileDir(), "mcp.json"))
	if err != nil {
		t.Fatalf("read fallback mcp.json: %v", err)
	}
	mcpText := string(mcpBytes)
	if strings.Contains(mcpText, "secret-raw-token-must-never-appear-on-disk") {
		t.Fatalf("fallback mcp.json must NEVER contain plaintext token!")
	}
	if !strings.Contains(mcpText, "${"+contracts.EnvMCPBridgeToken+"}") {
		t.Fatalf("expected env var placeholder in fallback mcp.json, got %s", mcpText)
	}
}

func TestEnsurePiBridgeExtensionAtomicAndCleanup(t *testing.T) {
	stateDir := t.TempDir()
	bridgeDir := filepath.Join(stateDir, "harness-profiles", "pi-bridge")
	if err := os.MkdirAll(bridgeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	oldPath := filepath.Join(bridgeDir, "verdor-bridge-00000000.mjs")
	if err := os.WriteFile(oldPath, []byte("// stale"), 0o600); err != nil {
		t.Fatal(err)
	}

	path, err := EnsurePiBridgeExtension(stateDir)
	if err != nil {
		t.Fatalf("EnsurePiBridgeExtension failed: %v", err)
	}
	st, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat materialized bridge failed: %v", err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 mode, got %o", st.Mode().Perm())
	}
	if _, err := os.Lstat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("expected stale old bridge file %q to be cleaned up", oldPath)
	}
}

func TestProbePiIsolationRealBinaryIfInstalled(t *testing.T) {
	binPath, err := resolvePiBinary(nil)
	if err != nil {
		t.Skip("pi binary not installed")
	}
	probe := ProbePiIsolation(context.Background(), binPath)
	if !probe.Probed || probe.Err != nil {
		t.Fatalf("expected real pi --help probe to succeed, got %+v", probe)
	}
	if !probe.SupportsAgentDir || !probe.SupportsNoExtensions || !probe.SupportsExtensionFlag || !probe.SupportsSkillFlags || !probe.SupportsAppendSystemPrompt {
		t.Fatalf("expected pi 1.7.0 isolation flags to be detected, got %+v", probe)
	}
}
