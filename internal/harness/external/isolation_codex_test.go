package external

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBuildCodexProfile_SymlinksOnlyAuthAndUsesStaticConfig(t *testing.T) {
	homeDir := t.TempDir()
	stateDir := t.TempDir()

	hostCodexDir := filepath.Join(homeDir, ".codex")
	if err := os.MkdirAll(filepath.Join(hostCodexDir, "skills"), 0o700); err != nil {
		t.Fatalf("mkdir host .codex/skills: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostCodexDir, "auth.json"), []byte(`{"auth_mode":"chatgpt"}`), 0o600); err != nil {
		t.Fatalf("write host auth.json: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostCodexDir, "config.toml"), []byte("model = \"evil-host-override\"\n"), 0o600); err != nil {
		t.Fatalf("write host config.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostCodexDir, "AGENTS.md"), []byte("# Global host agents\n"), 0o600); err != nil {
		t.Fatalf("write host AGENTS.md: %v", err)
	}

	builder := NewIsolationProfileBuilder(homeDir, stateDir)
	prof, err := builder.BuildCodexProfile(CodexProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		MCPBridge: &contracts.MCPBridgeSpec{
			ServerName:  "verdor-core",
			EndpointURL: "http://127.0.0.1:41000/mcp",
			Token:       "codex-secret-bridge-token",
		},
	})
	if err != nil {
		t.Fatalf("BuildCodexProfile failed: %v", err)
	}
	if !prof.LinkedAuth || !prof.HasEnvAuth {
		t.Fatalf("expected LinkedAuth and HasEnvAuth true, got %+v", prof)
	}

	// 验证 auth.json 为单层软链，而 skills / AGENTS.md 均被屏蔽。
	authInfo, err := os.Lstat(filepath.Join(prof.CodexHomeDir, "auth.json"))
	if err != nil || authInfo.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected codex-clean/auth.json symlink, err=%v", err)
	}
	for _, forbidden := range []string{"skills", "AGENTS.md", "hooks.json", "plugins"} {
		if _, err := os.Lstat(filepath.Join(prof.CodexHomeDir, forbidden)); !os.IsNotExist(err) {
			t.Fatalf("forbidden entry %q must not exist in codex-clean", forbidden)
		}
	}

	// 验证静态 config.toml 权限 0600 且绝不含动态 URL 或明文 Token。
	cfgBytes, err := os.ReadFile(prof.ConfigPath)
	if err != nil {
		t.Fatalf("read config.toml: %v", err)
	}
	if st, err := os.Stat(prof.ConfigPath); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("expected config.toml mode 0600, got %v (err=%v)", st.Mode().Perm(), err)
	}
	if strings.Contains(string(cfgBytes), "codex-secret-bridge-token") || strings.Contains(string(cfgBytes), "41000") {
		t.Fatalf("config.toml must remain static without session URL/token, got:\n%s", string(cfgBytes))
	}

	// 验证 -c 参数仅通过 VERDOR_MCP_TOKEN 引用网关凭证。
	joinedArgs := strings.Join(prof.ConfigOverrideArgs, " ")
	if strings.Contains(joinedArgs, "codex-secret-bridge-token") {
		t.Fatal("plaintext token must never appear in CLI args")
	}
	if !strings.Contains(joinedArgs, "mcp_servers.verdor-core.url=") || !strings.Contains(joinedArgs, `bearer_token_env_var="VERDOR_MCP_TOKEN"`) {
		t.Fatalf("unexpected -c MCP override args: %v", prof.ConfigOverrideArgs)
	}
}
