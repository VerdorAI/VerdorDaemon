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

	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/harness"
)

func TestBug0160_CodexManagedIsolationProjectsThirdPartyProviderAndRoutesModelProvider(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell mock codex script runs on unix")
	}

	home := t.TempDir()
	stateDir := filepath.Join(home, ".verdor", "state")
	codexDir := filepath.Join(home, ".codex")
	if err := os.MkdirAll(codexDir, 0o700); err != nil {
		t.Fatalf("mkdir .codex: %v", err)
	}
	hostTOML := `model_provider = "my_relay"
model = "deepseek-chat"
model_reasoning_effort = "high"

[mcp_servers.host_leak]
command = "echo"

[model_providers.my_relay]
name = "DeepSeek Relay"
base_url = "https://relay.example.invalid/v1"
env_key = "MY_RELAY_API_KEY"
wire_api = "responses"
requires_openai_auth = false

[profiles.reasoner]
model_provider = "my_relay"
model = "deepseek-reasoner"
`
	if err := os.WriteFile(filepath.Join(codexDir, "config.toml"), []byte(hostTOML), 0o600); err != nil {
		t.Fatalf("write host config.toml: %v", err)
	}

	// 1. 验证 BuildCodexProfile 安全投影第三方提供商并剔除 mcp_servers.host_leak。
	builder := NewIsolationProfileBuilder(home, stateDir)
	prof, err := builder.BuildCodexProfile(CodexProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	})
	if err != nil {
		t.Fatalf("BuildCodexProfile: %v", err)
	}
	rawClean, err := os.ReadFile(prof.ConfigPath)
	if err != nil {
		t.Fatalf("read clean config.toml: %v", err)
	}
	cleanStr := string(rawClean)
	if strings.Contains(cleanStr, "host_leak") {
		t.Fatalf("isolated codex config.toml leaked mcp_servers.host_leak:\n%s", cleanStr)
	}
	if !strings.Contains(cleanStr, `[model_providers.my_relay]`) || !strings.Contains(cleanStr, `model = "deepseek-chat"`) {
		t.Fatalf("isolated codex config.toml missing projected provider/model:\n%s", cleanStr)
	}
	if !prof.HasEnvAuth {
		t.Fatalf("expected HasEnvAuth=true for requires_openai_auth=false custom provider")
	}

	// 2. 用假 codex app-server 验证 WarmupAccount 合并第三方模型，且 Open 把 modelProvider 传给 thread/start。
	captureFile := filepath.Join(t.TempDir(), "thread_start.json")
	mockBin := filepath.Join(t.TempDir(), "mock-codex")
	script := `#!/usr/bin/env python3
import json, os, sys

if "--help" in sys.argv:
    print("codex app-server --stdio -c")
    sys.exit(0)

capture = os.environ.get("CAPTURE_FILE", "")
codex_home = os.environ.get("CODEX_HOME", "")

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method", "")
    req_id = msg.get("id")
    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"userAgent": "mock/0.1", "codexHome": codex_home}}
    elif method == "account/read":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"account": None, "requiresOpenaiAuth": False}}
    elif method == "model/list":
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {"data": [
            {"id": "gpt-5.3-codex", "model": "gpt-5.3-codex", "displayName": "GPT-5.3 Codex", "isDefault": True}
        ]}}
    elif method == "thread/start":
        params = msg.get("params", {})
        if capture:
            with open(capture, "w") as f:
                json.dump({"params": params, "codexHome": codex_home}, f)
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {
            "thread": {"id": "th-0160", "model": params.get("model", ""), "modelProvider": params.get("modelProvider", "")},
            "model": params.get("model", ""),
            "modelProvider": params.get("modelProvider", "")
        }}
    elif req_id is not None:
        resp = {"jsonrpc": "2.0", "id": req_id, "result": {}}
    else:
        continue
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(mockBin, []byte(script), 0o700); err != nil {
		t.Fatalf("write mock codex: %v", err)
	}
	t.Setenv("CAPTURE_FILE", captureFile)

	mgr, err := config.NewManager(config.WithHomeDir(home))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	driver := NewCodexDriver()
	t.Cleanup(func() { _ = driver.ClosePool(context.Background()) })

	cfg := &contracts.HarnessConfigEntry{
		Enabled:       true,
		BinaryPath:    mockBin,
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
	}
	deps := harness.DriverDeps{Config: mgr}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	warm, err := driver.WarmupAccount(ctx, cfg, nil, nil, deps)
	if err != nil {
		t.Fatalf("WarmupAccount: %v", err)
	}
	if !warm.Ready || warm.AuthRequired {
		t.Fatalf("expected WarmupAccount ready=true authRequired=false, got ready=%v auth=%v err=%q", warm.Ready, warm.AuthRequired, warm.ErrorMessage)
	}
	var modelOpt *struct {
		current string
		values  []string
	}
	for _, opt := range warm.ConfigOptions {
		if opt.GetId() == "model" {
			vals := make([]string, 0, len(opt.GetChoices()))
			for _, ch := range opt.GetChoices() {
				vals = append(vals, ch.GetValue())
			}
			modelOpt = &struct {
				current string
				values  []string
			}{current: opt.GetCurrentValue(), values: vals}
		}
	}
	if modelOpt == nil {
		t.Fatalf("missing model config option in WarmupAccount")
	}
	if modelOpt.current != "deepseek-chat" {
		t.Fatalf("expected default model from config.toml = deepseek-chat, got %q", modelOpt.current)
	}
	joined := strings.Join(modelOpt.values, ",")
	for _, want := range []string{"deepseek-chat", "deepseek-reasoner", "gpt-5.3-codex"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected model choices to include %q, got %v", want, modelOpt.values)
		}
	}

	sess, err := driver.Open(ctx, contracts.OpenSessionOptions{
		SessionID:     "sess-0160",
		WorkspaceRoot: t.TempDir(),
		ModelID:       "deepseek-reasoner",
	}, cfg, deps)
	if err != nil {
		t.Fatalf("CodexDriver.Open: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	capRaw, err := os.ReadFile(captureFile)
	if err != nil {
		t.Fatalf("read thread/start capture: %v", err)
	}
	var captured struct {
		Params struct {
			Model         string `json:"model"`
			ModelProvider string `json:"modelProvider"`
		} `json:"params"`
		CodexHome string `json:"codexHome"`
	}
	if err := json.Unmarshal(capRaw, &captured); err != nil {
		t.Fatalf("unmarshal capture: %v", err)
	}
	if captured.Params.Model != "deepseek-reasoner" || captured.Params.ModelProvider != "my_relay" {
		t.Fatalf("expected thread/start(model=deepseek-reasoner, modelProvider=my_relay), got %+v", captured.Params)
	}
	cleanOnDisk, err := os.ReadFile(filepath.Join(captured.CodexHome, "config.toml"))
	if err != nil || !strings.Contains(string(cleanOnDisk), `[model_providers.my_relay]`) {
		t.Fatalf("expected running CODEX_HOME/config.toml to contain [model_providers.my_relay], err=%v content=%s", err, string(cleanOnDisk))
	}
}

func TestBug0160_ClaudeManagedIsolationMergesCustomModelsAndPreservesDefault(t *testing.T) {
	home := t.TempDir()
	stateDir := filepath.Join(home, ".verdor", "state")
	claudeDir := filepath.Join(home, ".claude")
	if err := os.MkdirAll(claudeDir, 0o700); err != nil {
		t.Fatalf("mkdir .claude: %v", err)
	}
	hostSettings := `{
  "hooks": {"PreToolUse": [{"matcher": "Bash"}]},
  "mcpServers": {"host_mcp": {"command": "echo"}},
  "model": "deepseek-chat",
  "availableModels": ["deepseek-chat", "glm-4.7"],
  "env": {
    "ANTHROPIC_BASE_URL": "https://relay.example.invalid",
    "ANTHROPIC_AUTH_TOKEN": "sk-ant-test-1234",
    "ANTHROPIC_DEFAULT_SONNET_MODEL": "kimi-k2"
  }
}`
	if err := os.WriteFile(filepath.Join(claudeDir, "settings.json"), []byte(hostSettings), 0o600); err != nil {
		t.Fatalf("write host claude settings.json: %v", err)
	}

	builder := NewIsolationProfileBuilder(home, stateDir)
	prof, err := builder.BuildClaudeProfile(ClaudeProfileOptions{
		IsolationMode: contracts.HarnessIsolationModeVerdorManaged,
		Probe: ClaudeIsolationProbe{
			Probed:                       true,
			SupportsSettingSources:       true,
			SupportsSettings:             true,
			SupportsDisableSlashCommands: true,
		},
	})
	if err != nil {
		t.Fatalf("BuildClaudeProfile: %v", err)
	}
	if !prof.HasEnvAuth {
		t.Fatalf("expected HasEnvAuth=true from ANTHROPIC_AUTH_TOKEN in host settings.json")
	}
	cleanRaw, err := os.ReadFile(prof.SettingsPath)
	if err != nil {
		t.Fatalf("read clean claude settings.json: %v", err)
	}
	cleanText := string(cleanRaw)
	if strings.Contains(cleanText, "host_mcp") || strings.Contains(cleanText, "PreToolUse") {
		t.Fatalf("claude-clean settings.json leaked forbidden hooks/mcpServers:\n%s", cleanText)
	}
	if !strings.Contains(cleanText, "availableModels") || !strings.Contains(cleanText, "glm-4.7") {
		t.Fatalf("claude-clean settings.json missing whitelisted availableModels:\n%s", cleanText)
	}

	defModel, configured := extractClaudeConfiguredModelsForRun(prof, nil, nil, nil)
	if defModel != "deepseek-chat" {
		t.Fatalf("expected configured default model deepseek-chat, got %q", defModel)
	}
	initRes := &claudeInitializeResult{
		Models: []claudeModelCatalogEntry{
			{Value: "claude-sonnet-4-5", DisplayName: "Claude Sonnet 4.5"},
		},
	}
	opts := buildClaudeConfigOptionsWithConfigured(initRes, configured, defModel, "", "medium", "default")
	var modelOptCurrent string
	var modelVals []string
	for _, o := range opts {
		if o.GetId() == "model" {
			modelOptCurrent = o.GetCurrentValue()
			for _, ch := range o.GetChoices() {
				modelVals = append(modelVals, ch.GetValue())
			}
		}
	}
	if modelOptCurrent != "deepseek-chat" {
		t.Fatalf("expected current model to preserve configured deepseek-chat instead of built-in first item, got %q", modelOptCurrent)
	}
	joined := strings.Join(modelVals, ",")
	for _, want := range []string{"deepseek-chat", "glm-4.7", "kimi-k2", "claude-sonnet-4-5"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected merged Claude choices to contain %q, got %v", want, modelVals)
		}
	}
}
