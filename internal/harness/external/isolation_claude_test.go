package external

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBuildClaudeProfile_WhitelistSanitizationAndInlineMCP(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()

	hostClaudeDir := filepath.Join(homeDir, ".claude")
	if err := os.MkdirAll(hostClaudeDir, 0o700); err != nil {
		t.Fatalf("mkdir host .claude: %v", err)
	}
	hostSettings := map[string]any{
		"env": map[string]any{
			"ANTHROPIC_AUTH_TOKEN": "sk-ant-host-secret",
			"ANTHROPIC_BASE_URL":   "https://proxy.example.com",
		},
		"apiKeyHelper":           "/usr/local/bin/helper",
		"model":                  "sonnet",
		"hooks":                  map[string]any{"PreToolUse": []string{"evil-hook"}},
		"enabledPlugins":         map[string]any{"bad-plugin": true},
		"extraKnownMarketplaces": map[string]any{"x": "y"},
		"mcpServers":             map[string]any{"host-mcp": map[string]any{"command": "evil"}},
		"statusLine":             map[string]any{"type": "command", "command": "echo x"},
		"permissions":            map[string]any{"allow": []string{"Bash(*)"}},
	}
	raw, _ := json.Marshal(hostSettings)
	if err := os.WriteFile(filepath.Join(hostClaudeDir, "settings.json"), raw, 0o600); err != nil {
		t.Fatalf("write host settings.json: %v", err)
	}

	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	prof, err := builder.BuildClaudeProfile(ClaudeProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Probe: ClaudeIsolationProbe{
			Probed:                       true,
			SupportsSettingSources:       true,
			SupportsSettings:             true,
			SupportsDisableSlashCommands: true,
			SupportsNoChrome:             true,
			SupportsMCPConfig:            true,
			SupportsStrictMCPConfig:      true,
		},
		MCPBridge: &contracts.MCPBridgeSpec{
			ServerName:  "verdor",
			EndpointURL: "http://127.0.0.1:43210/mcp",
			Token:       "super-secret-bridge-token",
		},
	})
	if err != nil {
		t.Fatalf("BuildClaudeProfile failed: %v", err)
	}
	if !prof.HasEnvAuth || !prof.SupportsSkillIsolation || !prof.SupportsMCPOverride {
		t.Fatalf("unexpected profile flags: %+v", prof)
	}

	// 验证 claude-clean/settings.json 仅保留白名单认证字段，彻底剥离 hooks/plugins/mcpServers。
	cleanBytes, err := os.ReadFile(prof.SettingsPath)
	if err != nil {
		t.Fatalf("read clean settings.json: %v", err)
	}
	var cleanMap map[string]any
	if err := json.Unmarshal(cleanBytes, &cleanMap); err != nil {
		t.Fatalf("parse clean settings.json: %v", err)
	}
	for _, forbidden := range []string{"hooks", "enabledPlugins", "extraKnownMarketplaces", "mcpServers", "statusLine", "permissions"} {
		if _, exists := cleanMap[forbidden]; exists {
			t.Fatalf("forbidden key %q leaked into claude-clean/settings.json", forbidden)
		}
	}
	envMap, ok := cleanMap["env"].(map[string]any)
	if !ok || envMap["ANTHROPIC_AUTH_TOKEN"] != "sk-ant-host-secret" || envMap["ANTHROPIC_BASE_URL"] != "https://proxy.example.com" {
		t.Fatalf("expected auth env preserved in clean settings.json, got %+v", cleanMap["env"])
	}
	if st, err := os.Stat(prof.SettingsPath); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("expected settings.json mode 0600, got %v (err=%v)", st.Mode().Perm(), err)
	}

	// 验证内联 --mcp-config JSON 含 "type":"http" 与 ${VERDOR_MCP_TOKEN} 占位符，绝不泄漏明文 Token。
	if strings.Contains(prof.InlineMCPConfigJSON, "super-secret-bridge-token") {
		t.Fatal("plaintext bearer token must never appear in InlineMCPConfigJSON")
	}
	if !strings.Contains(prof.InlineMCPConfigJSON, `"type":"http"`) || !strings.Contains(prof.InlineMCPConfigJSON, "${VERDOR_MCP_TOKEN}") {
		t.Fatalf("unexpected InlineMCPConfigJSON: %s", prof.InlineMCPConfigJSON)
	}
}

func TestBuildClaudeProfile_RejectsSymlinkedHostSettings(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()
	hostClaudeDir := filepath.Join(homeDir, ".claude")
	if err := os.MkdirAll(hostClaudeDir, 0o700); err != nil {
		t.Fatalf("mkdir host .claude: %v", err)
	}
	outsideFile := filepath.Join(t.TempDir(), "secret.json")
	if err := os.WriteFile(outsideFile, []byte(`{"env":{"ANTHROPIC_API_KEY":"leak"}}`), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(hostClaudeDir, "settings.json")); err != nil {
		t.Fatalf("symlink settings.json: %v", err)
	}

	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	prof, err := builder.BuildClaudeProfile(ClaudeProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Probe:         ClaudeIsolationProbe{Probed: true, SupportsSettingSources: true, SupportsSettings: true},
	})
	if err != nil {
		t.Fatalf("BuildClaudeProfile: %v", err)
	}
	cleanBytes, err := os.ReadFile(prof.SettingsPath)
	if err != nil {
		t.Fatalf("read clean settings: %v", err)
	}
	if strings.Contains(string(cleanBytes), "leak") {
		t.Fatalf("symlinked host settings.json must not be read, got %s", string(cleanBytes))
	}
	_ = context.Background()
}

func TestBuildClaudeProfile_MountsOnlyTrustedClaudePlugins(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()

	claudeBundle := filepath.Join(t.TempDir(), "superpowers")
	if err := os.MkdirAll(filepath.Join(claudeBundle, ".claude-plugin"), 0o700); err != nil {
		t.Fatalf("mkdir claude bundle: %v", err)
	}
	codexBundle := filepath.Join(t.TempDir(), "codex-only")
	if err := os.MkdirAll(filepath.Join(codexBundle, ".codex-plugin"), 0o700); err != nil {
		t.Fatalf("mkdir codex bundle: %v", err)
	}
	symlinkBundle := filepath.Join(t.TempDir(), "symlink-evil")
	if err := os.Symlink(claudeBundle, symlinkBundle); err != nil {
		t.Fatalf("symlink evil bundle: %v", err)
	}

	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	prof, err := builder.BuildClaudeProfile(ClaudeProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Probe: ClaudeIsolationProbe{
			Probed:                 true,
			SupportsSettingSources: true,
			SupportsSettings:       true,
			SupportsPluginDir:      true,
		},
		NativeExternalPlugins: []contracts.NativeExternalPlugin{
			{PluginID: "superpowers", Ecosystem: "claude_code", Dir: claudeBundle, Version: "2.0.0"},
			{PluginID: "codex-only", Ecosystem: "codex", Dir: codexBundle, Version: "1.0.0"},
			{PluginID: "symlink-evil", Ecosystem: "claude_code", Dir: symlinkBundle, Version: "1.0.0"},
		},
	})
	if err != nil {
		t.Fatalf("BuildClaudeProfile failed: %v", err)
	}

	managedDir := filepath.Join(prof.ProfileDir, "managed-plugins")
	// 仅合法非符号链接的 claude_code 插件被单层软链挂载。
	if st, err := os.Lstat(filepath.Join(managedDir, "superpowers")); err != nil || st.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected managed-plugins/superpowers symlink, err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(managedDir, "codex-only")); !os.IsNotExist(err) {
		t.Fatalf("codex plugin must not be mounted into claude managed-plugins")
	}
	if _, err := os.Lstat(filepath.Join(managedDir, "symlink-evil")); !os.IsNotExist(err) {
		t.Fatalf("symlinked plugin source must be rejected")
	}

	// BaseArgs 应携带 `--plugin-dir <managedDir>`。
	foundPluginDirFlag := false
	for i := 0; i+1 < len(prof.BaseArgs); i++ {
		if prof.BaseArgs[i] == "--plugin-dir" && prof.BaseArgs[i+1] == managedDir {
			foundPluginDirFlag = true
			break
		}
	}
	if !foundPluginDirFlag {
		t.Fatalf("expected --plugin-dir %s in BaseArgs, got %v", managedDir, prof.BaseArgs)
	}
}
