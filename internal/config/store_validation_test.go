package config

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestGlobalInstructionPrecedenceAndErrors(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	claudePath := filepath.Join(paths.HomeDir, ".claude", "CLAUDE.md")
	agentsPath := filepath.Join(paths.HomeDir, ".agents", "AGENTS.md")
	if err := os.MkdirAll(filepath.Dir(claudePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(agentsPath), 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. 三个路径均不存在时返回 INSTRUCTION_SOURCE_NONE。
	snap, err := mgr.ResolveInstruction(ctx)
	if err != nil {
		t.Fatalf("all-missing failed: %v", err)
	}
	if snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_NONE || snap.Path != "" || snap.Content != "" {
		t.Fatalf("expected NONE, got %+v", snap)
	}

	// 2. 同时存在时严格遵循 Verdor -> Claude -> Agents 优先级。
	_ = os.WriteFile(agentsPath, []byte("from-agents"), 0o600)
	_ = os.WriteFile(claudePath, []byte("from-claude"), 0o600)
	_ = os.WriteFile(paths.AgentsFile, []byte("from-verdor"), 0o600)

	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_VERDOR || snap.Content != "from-verdor" {
		t.Fatalf("expected VERDOR, got (%+v, %v)", snap, err)
	}

	// 3. 高优先级存在但仅含空白字符时直接生效，不得回退至下一级。
	_ = os.WriteFile(paths.AgentsFile, []byte("   \n\t "), 0o600)
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_VERDOR || snap.Content != "   \n\t " {
		t.Fatalf("empty/whitespace VERDOR must not fall back, got (%+v, %v)", snap, err)
	}

	// 4. 移除 Verdor 后回退至 Claude。
	_ = os.Remove(paths.AgentsFile)
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_CLAUDE || snap.Content != "from-claude" {
		t.Fatalf("expected CLAUDE, got (%+v, %v)", snap, err)
	}

	// 5. 移除 Claude 后回退至 Agents。
	_ = os.Remove(claudePath)
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_AGENTS || snap.Content != "from-agents" {
		t.Fatalf("expected AGENTS, got (%+v, %v)", snap, err)
	}

	// 6. 指向有效常规文件的符号链接可正常解析。
	realFile := filepath.Join(paths.HomeDir, "real-instructions.md")
	_ = os.WriteFile(realFile, []byte("symlink-content"), 0o600)
	if err := os.Symlink(realFile, paths.AgentsFile); err != nil {
		t.Fatal(err)
	}
	snap, err = mgr.ResolveInstruction(ctx)
	if err != nil || snap.Source != corev1.InstructionSource_INSTRUCTION_SOURCE_VERDOR || snap.Content != "symlink-content" {
		t.Fatalf("valid symlink should succeed, got (%+v, %v)", snap, err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 7. 悬空符号链接必须返回 ErrInstructionLoad 且不得回退至 agentsPath。
	if err := os.Symlink(filepath.Join(paths.HomeDir, "nonexistent-target.md"), paths.AgentsFile); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) || !strings.Contains(err.Error(), paths.AgentsFile) {
		t.Fatalf("dangling symlink must return ErrInstructionLoad with path, got %v", err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 8. 循环符号链接必须返回 ErrInstructionLoad 且不得回退。
	loopA := paths.AgentsFile
	loopB := filepath.Join(paths.DaemonDir, "loop-b.md")
	_ = os.Symlink(loopB, loopA)
	_ = os.Symlink(loopA, loopB)
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) {
		t.Fatalf("cyclic symlink must return ErrInstructionLoad, got %v", err)
	}
	_ = os.Remove(loopA)
	_ = os.Remove(loopB)

	// 9. 候选路径为目录时必须返回 ErrInstructionLoad 且不得回退。
	if err := os.Mkdir(paths.AgentsFile, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) {
		t.Fatalf("directory candidate must return ErrInstructionLoad, got %v", err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 10. 非法 UTF-8 字节必须返回 ErrInstructionLoad 且不得回退。
	if err := os.WriteFile(paths.AgentsFile, []byte{0xff, 0xfe, 0xfd}, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveInstruction(ctx); !errors.Is(err, contracts.ErrInstructionLoad) {
		t.Fatalf("invalid UTF-8 must return ErrInstructionLoad, got %v", err)
	}
	_ = os.Remove(paths.AgentsFile)

	// 11. 不可读文件（0000）对非 root Unix 用户必须返回 ErrInstructionLoad 且不泄漏正文（Windows chmod 0000 仅设只读位，不阻断读取）。
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		if err := os.WriteFile(paths.AgentsFile, []byte("secret-body"), 0o000); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(paths.AgentsFile, 0o600) })
		_, err := mgr.ResolveInstruction(ctx)
		if !errors.Is(err, contracts.ErrInstructionLoad) {
			t.Fatalf("unreadable file must return ErrInstructionLoad, got %v", err)
		}
		if strings.Contains(err.Error(), "secret-body") {
			t.Fatalf("instruction error must not leak body content: %v", err)
		}
	}
}

func TestSnakeCaseEnforcementAndModelsExtraRoundTrip(t *testing.T) {
	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	// 拒绝 models.json 中的 camelCase 键名。
	camelModels := `{"providers":{"gw":{"baseUrl":"https://api.example.com/v1","models":[{"id":"m1","contextWindow":128000}]}}}`
	if err := os.WriteFile(paths.ModelsFile, []byte(camelModels), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Models(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase models.json, got %v", err)
	}

	// 拒绝 settings.json 中的 camelCase 键名。
	camelSettings := `{"defaultProvider":"gw","defaultModel":"m1"}`
	if err := os.WriteFile(paths.SettingsFile, []byte(camelSettings), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Settings(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase settings.json, got %v", err)
	}
	_ = os.Remove(paths.SettingsFile)

	// 拒绝 auth.json 中的 camelCase 键名。
	camelAuth := `{"modelsProvider":{"gw":{"type":"api_key","key":"sk-1"}}}`
	if err := os.WriteFile(paths.AuthFile, []byte(camelAuth), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Auth(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase auth.json, got %v", err)
	}
	_ = os.Remove(paths.AuthFile)

	// 合法 snake_case models.json 需保留未知 Extra 字段与大小写 HTTP 请求头。
	validModels := `{
  "providers": {
    "gateway": {
      "base_url": "https://models.example.com/v1",
      "api": "openai-completions",
      "headers": {
        "X-Custom-Header": "preserve-case"
      },
      "compat": {
        "supports_developer_role": true
      },
      "models": [
        {
          "id": "gpt-test",
          "name": "GPT Test",
          "reasoning": true,
          "context_window": 128000,
          "max_tokens": 16384,
          "cost": {
            "input": 1.0,
            "output": 2.0,
            "cache_read": 0.1,
            "cache_write": 0.2
          }
        }
      ]
    }
  }
}`
	if err := os.WriteFile(paths.ModelsFile, []byte(validModels), 0o600); err != nil {
		t.Fatal(err)
	}
	mc, err := mgr.Models(ctx)
	if err != nil {
		t.Fatalf("valid models.json failed: %v", err)
	}
	gw := mc.Providers["gateway"]
	if gw.Headers["X-Custom-Header"] != "preserve-case" {
		t.Fatalf("HTTP header case was not preserved: %+v", gw.Headers)
	}
	if _, hasCompat := gw.Extra["compat"]; !hasCompat {
		t.Fatalf("expected unknown field 'compat' preserved in Extra, got %+v", gw.Extra)
	}

	// UpsertModelProvider 写回时必须保留原有未知 Extra 字段。
	_, err = mgr.UpsertModelProvider(ctx, "gateway", contracts.ModelProviderConfig{
		BaseURL: "https://models2.example.com/v1",
		API:     "openai-responses",
		Models:  []contracts.ModelEntryConfig{{ID: "gpt-test-2", Name: "GPT Test 2"}},
	})
	if err != nil {
		t.Fatalf("UpsertModelProvider failed: %v", err)
	}
	rawBytes, err := os.ReadFile(paths.ModelsFile)
	if err != nil {
		t.Fatal(err)
	}
	var rawDecoded map[string]any
	if err := json.Unmarshal(rawBytes, &rawDecoded); err != nil {
		t.Fatal(err)
	}
	provObj := rawDecoded["providers"].(map[string]any)["gateway"].(map[string]any)
	if _, ok := provObj["compat"]; !ok {
		t.Fatalf("Extra field 'compat' was dropped on write-back: %s", string(rawBytes))
	}
}

func TestAuthPartitionedUpdateAndCredentialResolution(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	mgr := newTestManager(t, WithNow(func() time.Time { return now }))
	paths := mgr.Paths()
	ctx := context.Background()

	// 预置包含 relay、direct 与两个模型提供商的 auth.json。
	initialAuth := `{
  "relay": {
    "node_credential": "relay-secret-node-token"
  },
  "direct": {
    "bearer_token": "direct-secret-bearer-token"
  },
  "models_provider": {
    "alpha": {
      "type": "api_key",
      "key": "sk-alpha-literal"
    },
    "beta": {
      "type": "oauth",
      "access": "oauth-beta-access",
      "refresh": "oauth-beta-refresh",
      "expires": 1900000000000
    }
  }
}`
	if err := os.WriteFile(paths.AuthFile, []byte(initialAuth), 0o600); err != nil {
		t.Fatal(err)
	}

	// 仅更新 beta，relay、direct 与 alpha 必须保持不变。
	t.Setenv("VERDOR_TEST_KEY", "sk-env-expanded-999")
	if err := mgr.SetProviderAuth(ctx, "beta", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "${VERDOR_TEST_KEY}",
	}); err != nil {
		t.Fatalf("SetProviderAuth(beta) failed: %v", err)
	}

	resolvedBeta, err := mgr.ResolveModelAuth(ctx, "beta")
	if err != nil || resolvedBeta.Key != "sk-env-expanded-999" {
		t.Fatalf("env var expansion failed: (%+v, %v)", resolvedBeta, err)
	}

	// 删除 alpha 后，relay、direct 与 beta 仍需保持原样。
	deleted, err := mgr.DeleteProviderAuth(ctx, "alpha")
	if err != nil || !deleted {
		t.Fatalf("DeleteProviderAuth(alpha) = (%v, %v), want (true, nil)", deleted, err)
	}

	after, err := mgr.Auth(ctx)
	if err != nil {
		t.Fatalf("Auth() failed: %v", err)
	}
	if after.Relay == nil || after.Relay.NodeCredential != "relay-secret-node-token" {
		t.Fatalf("relay partition modified: %+v", after.Relay)
	}
	if after.Direct == nil || after.Direct.BearerToken != "direct-secret-bearer-token" {
		t.Fatalf("direct partition modified: %+v", after.Direct)
	}
	if _, exists := after.ModelsProvider["alpha"]; exists {
		t.Fatal("alpha should have been deleted")
	}
	if after.ModelsProvider["beta"].Key != "${VERDOR_TEST_KEY}" {
		t.Fatalf("beta raw env placeholder should be preserved on disk, got %+v", after.ModelsProvider["beta"])
	}

	// 拒绝 !command 形式凭据。
	if err := mgr.SetProviderAuth(ctx, "evil", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "!cat /etc/passwd",
	}); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for !command credential, got %v", err)
	}

	// 引用不存在的环境变量时必须显式报错，不得静默解析为空串。
	if err := mgr.SetProviderAuth(ctx, "missing_env", contracts.ModelProviderAuthConfig{
		Type: "api_key",
		Key:  "${VERDOR_DEFINITELY_MISSING_VAR_XYZ}",
	}); err != nil {
		t.Fatalf("SetProviderAuth(missing_env) failed: %v", err)
	}
	if _, err := mgr.ResolveModelAuth(ctx, "missing_env"); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for missing env var, got %v", err)
	}

	// 已过期的 OAuth 必须显式报错，且绝不回退至 relay/direct。
	if err := mgr.SetProviderAuth(ctx, "expired_oauth", contracts.ModelProviderAuthConfig{
		Type:    "oauth",
		Access:  "expired-access-token",
		Expires: now.UnixMilli() - 1000,
	}); err != nil {
		t.Fatalf("SetProviderAuth(expired_oauth) failed: %v", err)
	}
	if _, err := mgr.ResolveModelAuth(ctx, "expired_oauth"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for expired OAuth, got %v", err)
	}

	// 未配置凭据的提供商必须直接失败，不得回退至 relay/direct。
	if _, err := mgr.ResolveModelAuth(ctx, "nonexistent"); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for unconfigured provider, got %v", err)
	}
}

func TestMultiHubValidationRules(t *testing.T) {
	t.Parallel()

	mgr := newTestManager(t)
	paths := mgr.Paths()
	ctx := context.Background()

	// 1. settings.json: hubs 数组元素包含 camelCase 键必须被拒绝。
	badSettings := `{
  "hubs": [
    {"endpoint": "https://hub-a.example.com", "credentialRef": "bad"}
  ]
}`
	if err := os.WriteFile(paths.SettingsFile, []byte(badSettings), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Settings(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
		t.Fatalf("expected ErrConfigInvalid for camelCase inside hubs[], got %v", err)
	}

	// 合法 snake_case hubs 数组应正常读取。
	goodSettings := `{
  "hubs": [
    {"endpoint": "https://hub-a.example.com"},
    {"endpoint": "https://hub-b.example.com", "credential_ref": "ref-b"}
  ]
}`
	if err := os.WriteFile(paths.SettingsFile, []byte(goodSettings), 0o600); err != nil {
		t.Fatal(err)
	}
	sCfg, err := mgr.Settings(ctx)
	if err != nil || len(sCfg.Hubs) != 2 {
		t.Fatalf("expected valid hubs[] in settings.json, got cfg=%+v err=%v", sCfg, err)
	}

	// 2. auth.json: relay.nodes 下的混合大小写 URL 键名不得被误判为 camelCase。
	goodAuth := `{
  "relay": {
    "node_credential": "vhub_primary_secret_1234",
    "nodes": {
      "https://MyCamelHost.Example.com:8443": "vhub_camel_host_token_5678",
      "https://hubB.example.com": "vhub_b_token_9012"
    }
  }
}`
	if err := os.WriteFile(paths.AuthFile, []byte(goodAuth), 0o600); err != nil {
		t.Fatal(err)
	}
	aCfg, err := mgr.Auth(ctx)
	if err != nil || aCfg.Relay == nil || len(aCfg.Relay.Nodes) != 2 {
		t.Fatalf("expected relay.nodes with URL keys to pass validation, got cfg=%+v err=%v", aCfg, err)
	}

	// 3. auth.json: relay 顶层 camelCase 键（如 nodeCredential 或 relayNodes）仍必须被拒绝。
	for _, badAuth := range []string{
		`{"relay": {"nodeCredential": "vhub_bad"}}`,
		`{"relay": {"relayNodes": {"https://hub.example.com": "vhub_bad"}}}`,
	} {
		if err := os.WriteFile(paths.AuthFile, []byte(badAuth), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.Auth(ctx); !errors.Is(err, contracts.ErrConfigInvalid) {
			t.Fatalf("expected ErrConfigInvalid for %s, got %v", badAuth, err)
		}
	}
}
