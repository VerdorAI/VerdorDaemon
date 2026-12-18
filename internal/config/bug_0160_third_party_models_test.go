package config

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestBug0160_CodexConfigSanitizeAndBidirectionalPatchPreservesUnrelatedSections(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	codexDir := filepath.Join(home, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	hostTOML := `# User custom comment
approval_policy = "on-request"
model_provider = "my_relay"
model = "deepseek-chat"

[mcp_servers.local_ext]
command = "npx"
args = ["-y", "demo-mcp"]

[projects."/tmp/work"]
trust_level = "trusted"

[model_providers.my_relay]
name = "My Relay"
base_url = "https://relay.example.invalid/v1"
env_key = "MY_RELAY_KEY"
wire_api = "responses"
requires_openai_auth = false
experimental_bearer_token = "sk-secret-token-9999"

[model_providers.my_relay.http_headers]
X-Custom = "keep-me"

[profiles.reasoner]
model_provider = "my_relay"
model = "deepseek-reasoner"
model_reasoning_effort = "high"
`
	hostCfgPath := filepath.Join(codexDir, "config.toml")
	if err := os.WriteFile(hostCfgPath, []byte(hostTOML), 0o600); err != nil {
		t.Fatalf("write host config.toml: %v", err)
	}

	// 1. 验证安全白名单投影剥离 mcp_servers / projects，同时完整保留 model_providers 与 profiles。
	sanitized, nativeCfg, err := SanitizeCodexConfigTOML(hostCfgPath)
	if err != nil {
		t.Fatalf("SanitizeCodexConfigTOML: %v", err)
	}
	if strings.Contains(sanitized, "mcp_servers") || strings.Contains(sanitized, "local_ext") || strings.Contains(sanitized, "trust_level") {
		t.Fatalf("sanitized config.toml leaked forbidden sections:\n%s", sanitized)
	}
	if !strings.Contains(sanitized, "check_for_update_on_startup = false") ||
		!strings.Contains(sanitized, `[model_providers.my_relay]`) ||
		!strings.Contains(sanitized, `model = "deepseek-chat"`) ||
		!strings.Contains(sanitized, `model = "deepseek-reasoner"`) ||
		!strings.Contains(sanitized, `X-Custom = "keep-me"`) {
		t.Fatalf("sanitized config.toml missing expected whitelisted model/provider entries:\n%s", sanitized)
	}
	if nativeCfg == nil || !nativeCfg.HasThirdPartyAuth(func(string) string { return "" }) {
		t.Fatalf("expected HasThirdPartyAuth=true for requires_openai_auth=false / inline token provider")
	}

	// 2. 验证 GetHarnessThirdPartyModels 严格脱敏，绝不回传明文令牌。
	ctx := context.Background()
	handler := NewConfigServiceHandler(mgr, nil)
	var mutatedEvents []string
	handler.SetOnAccountMutated(func(pid, aid string) {
		mutatedEvents = append(mutatedEvents, pid+"@"+aid)
	})

	getResp, err := handler.GetHarnessThirdPartyModels(ctx, &corev1.GetHarnessThirdPartyModelsRequest{
		ProviderId: "codex",
		AccountId:  "default",
	})
	if err != nil {
		t.Fatalf("GetHarnessThirdPartyModels: %v", err)
	}
	cfgProto := getResp.GetConfig()
	if !cfgProto.GetSupported() || !cfgProto.GetConfigExists() {
		t.Fatalf("expected supported & existing config, got %+v", cfgProto)
	}
	if cfgProto.GetActiveProviderId() != "my_relay" || cfgProto.GetDefaultModel() != "deepseek-chat" {
		t.Fatalf("unexpected default provider/model: %q / %q", cfgProto.GetActiveProviderId(), cfgProto.GetDefaultModel())
	}
	if len(cfgProto.GetProviders()) != 1 {
		t.Fatalf("expected 1 provider, got %d", len(cfgProto.GetProviders()))
	}
	p0 := cfgProto.GetProviders()[0]
	if !p0.GetHasInlineToken() || p0.GetInlineToken() != "" || strings.Contains(p0.GetInlineTokenHint(), "sk-secret-token-9999") {
		t.Fatalf("inline token must be strictly redacted, got has=%v raw=%q hint=%q", p0.GetHasInlineToken(), p0.GetInlineToken(), p0.GetInlineTokenHint())
	}
	if len(cfgProto.GetModels()) != 2 {
		t.Fatalf("expected 2 configured models (default + reasoner profile), got %d: %+v", len(cfgProto.GetModels()), cfgProto.GetModels())
	}

	// 3. 双向编辑写回：不传新 inline_token、新增第 3 个模型 deepseek-v3，验证原令牌/无关段/注释零丢失。
	saveResp, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{
		ProviderId:       "codex",
		AccountId:        "default",
		ActiveProviderId: "my_relay",
		DefaultModel:     "deepseek-chat",
		Providers: []*corev1.HarnessThirdPartyProviderEntry{
			{
				Id:                 "my_relay",
				DisplayName:        "My Relay Updated",
				BaseUrl:            "https://relay.example.invalid/v1",
				EnvKey:             "MY_RELAY_KEY",
				WireApi:            "responses",
				RequiresOpenaiAuth: false,
			},
		},
		Models: []*corev1.HarnessThirdPartyModelEntry{
			{ModelId: "deepseek-chat", ProviderId: "my_relay", IsDefault: true},
			{ModelId: "deepseek-reasoner", ProviderId: "my_relay", ProfileName: "reasoner", ReasoningEffort: "high"},
			{ModelId: "deepseek-v3", ProviderId: "my_relay"},
		},
	})
	if err != nil {
		t.Fatalf("SaveHarnessThirdPartyModels: %v", err)
	}
	if len(mutatedEvents) != 1 || mutatedEvents[0] != "codex@default" {
		t.Fatalf("expected onAccountMutated(codex@default), got %v", mutatedEvents)
	}
	if len(saveResp.GetConfig().GetModels()) != 3 {
		t.Fatalf("expected 3 models after save, got %d", len(saveResp.GetConfig().GetModels()))
	}

	rawAfter, err := os.ReadFile(hostCfgPath)
	if err != nil {
		t.Fatalf("read patched host config.toml: %v", err)
	}
	textAfter := string(rawAfter)
	for _, mustKeep := range []string{
		`# User custom comment`,
		`approval_policy = "on-request"`,
		`[mcp_servers.local_ext]`,
		`[projects."/tmp/work"]`,
		`experimental_bearer_token = "sk-secret-token-9999"`,
		`X-Custom = "keep-me"`,
		`name = "My Relay Updated"`,
		`model = "deepseek-v3"`,
	} {
		if !strings.Contains(textAfter, mustKeep) {
			t.Fatalf("patched host config.toml missing %q:\n%s", mustKeep, textAfter)
		}
	}

	// 4. 独立托管账号完全写各自隔离目录，不碰宿主机 ~/.codex/config.toml。
	createdAcct, _, _, err := mgr.CreateHarnessAccount(ctx, contracts.CreateHarnessAccountSpec{
		ProviderID: "codex",
		Label:      "Work Relay",
		Kind:       contracts.HarnessAccountKindManagedIsolated,
		AuthMode:   contracts.HarnessAccountAuthModeOAuth,
	})
	if err != nil {
		t.Fatalf("CreateHarnessAccount: %v", err)
	}
	acctSave, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{
		ProviderId:       "codex",
		AccountId:        createdAcct.AccountID,
		ActiveProviderId: "corp_gw",
		DefaultModel:     "corp-coder",
		Providers: []*corev1.HarnessThirdPartyProviderEntry{
			{
				Id:                 "corp_gw",
				BaseUrl:            "https://corp.example.invalid/v1",
				WireApi:            "responses",
				RequiresOpenaiAuth: false,
			},
		},
		Models: []*corev1.HarnessThirdPartyModelEntry{
			{ModelId: "corp-coder", ProviderId: "corp_gw", IsDefault: true},
		},
	})
	if err != nil {
		t.Fatalf("SaveHarnessThirdPartyModels(managed account): %v", err)
	}
	if !strings.Contains(acctSave.GetConfig().GetConfigPath(), createdAcct.AccountID) {
		t.Fatalf("expected isolated account path, got %q", acctSave.GetConfig().GetConfigPath())
	}
	hostAgain, _ := os.ReadFile(hostCfgPath)
	if strings.Contains(string(hostAgain), "corp-coder") {
		t.Fatalf("managed account write polluted host ~/.codex/config.toml!")
	}

	// 5. 拒绝符号链接配置文件（incidents/0007）。
	secretTarget := filepath.Join(t.TempDir(), "outside.toml")
	_ = os.WriteFile(secretTarget, []byte(`model = "leak"`), 0o600)
	_ = os.Remove(hostCfgPath)
	if err := os.Symlink(secretTarget, hostCfgPath); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	if _, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{
		ProviderId:   "codex",
		AccountId:    "default",
		DefaultModel: "blocked",
	}); err == nil {
		t.Fatalf("expected error when saving to symlinked config.toml")
	}
}

func TestBug0160_ClaudeSettingsBidirectionalSyncAndWriteOnlyProtection(t *testing.T) {
	home := t.TempDir()
	mgr, err := NewManager(WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	claudeDir := filepath.Join(home, ".claude")
	if err := os.MkdirAll(claudeDir, 0o700); err != nil {
		t.Fatalf("mkdir .claude: %v", err)
	}
	initialJSON := `{
  "hooks": {"PreToolUse": [{"matcher": "Bash"}]},
  "permissions": {"allow": ["Read"]},
  "model": "deepseek-chat",
  "availableModels": ["deepseek-chat", "qwen-coder"],
  "env": {
    "ANTHROPIC_BASE_URL": "https://claude-relay.example.invalid",
    "ANTHROPIC_AUTH_TOKEN": "sk-ant-relay-secret-8888",
    "ANTHROPIC_DEFAULT_SONNET_MODEL": "kimi-k2",
    "UNRELATED_ENV": "stay-intact"
  }
}`
	settingsPath := filepath.Join(claudeDir, "settings.json")
	if err := os.WriteFile(settingsPath, []byte(initialJSON), 0o600); err != nil {
		t.Fatalf("write claude settings.json: %v", err)
	}

	ctx := context.Background()
	handler := NewConfigServiceHandler(mgr, nil)
	var mutated []string
	handler.SetOnAccountMutated(func(pid, aid string) {
		mutated = append(mutated, pid+"@"+aid)
	})

	getResp, err := handler.GetHarnessThirdPartyModels(ctx, &corev1.GetHarnessThirdPartyModelsRequest{
		ProviderId: "claude-code",
		AccountId:  "default",
	})
	if err != nil {
		t.Fatalf("GetHarnessThirdPartyModels(claude): %v", err)
	}
	cfg := getResp.GetConfig()
	if cfg.GetDefaultModel() != "deepseek-chat" || cfg.GetClaudeSlots().GetSonnetModel() != "kimi-k2" {
		t.Fatalf("unexpected claude readback: default=%q sonnet=%q", cfg.GetDefaultModel(), cfg.GetClaudeSlots().GetSonnetModel())
	}
	if len(cfg.GetProviders()) != 1 || !cfg.GetProviders()[0].GetHasInlineToken() || cfg.GetProviders()[0].GetInlineToken() != "" {
		t.Fatalf("claude token must be write-only redacted: %+v", cfg.GetProviders())
	}
	if strings.Contains(cfg.GetProviders()[0].GetInlineTokenHint(), "sk-ant-relay-secret-8888") {
		t.Fatalf("claude token hint leaked plaintext: %q", cfg.GetProviders()[0].GetInlineTokenHint())
	}

	// 编辑：新增 glm-4.7 并设为默认模型，不传新令牌，验证原 hooks/permissions/UNRELATED_ENV/ANTHROPIC_AUTH_TOKEN 全保留。
	saveResp, err := handler.SaveHarnessThirdPartyModels(ctx, &corev1.SaveHarnessThirdPartyModelsRequest{
		ProviderId:      "claude-code",
		AccountId:       "default",
		DefaultModel:    "glm-4.7",
		AuthTokenEnvKey: "ANTHROPIC_AUTH_TOKEN",
		Providers: []*corev1.HarnessThirdPartyProviderEntry{
			{
				Id:      "anthropic",
				BaseUrl: "https://claude-relay.example.invalid/v2",
				EnvKey:  "ANTHROPIC_AUTH_TOKEN",
			},
		},
		Models: []*corev1.HarnessThirdPartyModelEntry{
			{ModelId: "deepseek-chat"},
			{ModelId: "glm-4.7", IsDefault: true},
		},
		ClaudeSlots: &corev1.ClaudeModelSlotOverrides{
			SonnetModel: "kimi-k2",
			OpusModel:   "glm-4.7-pro",
		},
	})
	if err != nil {
		t.Fatalf("SaveHarnessThirdPartyModels(claude): %v", err)
	}
	if len(mutated) != 1 || mutated[0] != "claude-code@default" {
		t.Fatalf("expected onAccountMutated(claude-code@default), got %v", mutated)
	}
	if saveResp.GetConfig().GetDefaultModel() != "glm-4.7" {
		t.Fatalf("expected defaultModel=glm-4.7, got %q", saveResp.GetConfig().GetDefaultModel())
	}

	rawAfter, err := os.ReadFile(settingsPath)
	if err != nil {
		t.Fatalf("read patched claude settings.json: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(rawAfter, &parsed); err != nil {
		t.Fatalf("unmarshal patched claude settings.json: %v", err)
	}
	if _, ok := parsed["hooks"]; !ok {
		t.Fatalf("hooks must be preserved in host settings.json")
	}
	if _, ok := parsed["permissions"]; !ok {
		t.Fatalf("permissions must be preserved in host settings.json")
	}
	envMap, _ := parsed["env"].(map[string]any)
	if envMap["ANTHROPIC_AUTH_TOKEN"] != "sk-ant-relay-secret-8888" {
		t.Fatalf("existing ANTHROPIC_AUTH_TOKEN must be preserved when inline_token is blank, got %v", envMap["ANTHROPIC_AUTH_TOKEN"])
	}
	if envMap["UNRELATED_ENV"] != "stay-intact" {
		t.Fatalf("unrelated env var lost: %v", envMap["UNRELATED_ENV"])
	}
	if envMap["ANTHROPIC_BASE_URL"] != "https://claude-relay.example.invalid/v2" {
		t.Fatalf("base url not updated: %v", envMap["ANTHROPIC_BASE_URL"])
	}
	if envMap["ANTHROPIC_DEFAULT_OPUS_MODEL"] != "glm-4.7-pro" {
		t.Fatalf("opus override not saved: %v", envMap["ANTHROPIC_DEFAULT_OPUS_MODEL"])
	}
}
