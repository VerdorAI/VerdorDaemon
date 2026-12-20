package importer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestScanLocalExternalPluginsAndConvert(t *testing.T) {
	home := t.TempDir()
	pluginsDir := filepath.Join(home, ".verdor", "daemon", "plugins")
	dataDir := filepath.Join(home, ".verdor", "daemon", "plugin-data")

	// 1. 构造 Claude Code 缓存插件（含 skills、commands、agents、hooks、两种 .mcp.json 与 ${CLAUDE_PLUGIN_ROOT}）
	claudePlugDir := filepath.Join(home, ".claude", "plugins", "cache", "ai-mkt", "verdor-helper", "0.2.0")
	mustMkdir(t, filepath.Join(claudePlugDir, ".claude-plugin"))
	mustMkdir(t, filepath.Join(claudePlugDir, "skills", "doc-check"))
	mustMkdir(t, filepath.Join(claudePlugDir, "commands"))
	mustMkdir(t, filepath.Join(claudePlugDir, "agents"))
	mustMkdir(t, filepath.Join(claudePlugDir, "hooks"))

	mustWrite(t, filepath.Join(claudePlugDir, ".claude-plugin", "plugin.json"), `{
  "name": "verdor-helper",
  "version": "0.2.0",
  "description": "Claude test plugin",
  "skills": "./skills/"
}`)
	mustWrite(t, filepath.Join(claudePlugDir, "skills", "doc-check", "SKILL.md"), "---\nname: doc-check\ndescription: Check docs\n---\nBody\n")
	mustWrite(t, filepath.Join(claudePlugDir, "commands", "audit.md"), "---\ndescription: Audit repository\n---\nRun audit steps.\n")
	mustWrite(t, filepath.Join(claudePlugDir, "commands", "_conventions.md"), "# skip me\n")
	mustWrite(t, filepath.Join(claudePlugDir, "agents", "reviewer.md"), "---\nname: reviewer\ndescription: Code reviewer\n---\nPrompt\n")
	mustWrite(t, filepath.Join(claudePlugDir, "hooks", "hooks.json"), `{"hooks":{"Stop":[]}}`)
	mustWrite(t, filepath.Join(claudePlugDir, ".mcp.json"), `{
  "context7": {
    "type": "http",
    "url": "https://mcp.example.com/mcp",
    "headers": {
      "Authorization": "${CTX_API_KEY}"
    }
  }
}`)

	mustMkdir(t, filepath.Join(home, ".claude", "plugins"))
	mustWrite(t, filepath.Join(home, ".claude", "plugins", "installed_plugins.json"), `{
  "version": 2,
  "plugins": {
    "verdor-helper@ai-mkt": [{
      "scope": "user",
      "installPath": "`+claudePlugDir+`",
      "version": "0.2.0",
      "gitCommitSha": "abc123"
    }]
  }
}`)
	mustWrite(t, filepath.Join(home, ".claude", "settings.json"), `{"enabledPlugins":{"verdor-helper@ai-mkt":true}}`)

	// 2. 构造 Codex 缓存插件（含 .codex-plugin/plugin.json、.app.json、.mcp.json 带 cwd/env_vars）
	codexPlugDir := filepath.Join(home, ".codex", "plugins", "cache", "openai-curated", "vercel", "1.0.0")
	mustMkdir(t, filepath.Join(codexPlugDir, ".codex-plugin"))
	mustMkdir(t, filepath.Join(codexPlugDir, "skills", "deploy"))
	mustWrite(t, filepath.Join(codexPlugDir, ".codex-plugin", "plugin.json"), `{
  "name": "vercel",
  "version": "1.0.0",
  "description": "Vercel Codex plugin",
  "interface": { "displayName": "Vercel Studio" }
}`)
	mustWrite(t, filepath.Join(codexPlugDir, "skills", "deploy", "SKILL.md"), "---\nname: deploy\ndescription: Deploy helper\n---\nDeploy\n")
	mustWrite(t, filepath.Join(codexPlugDir, ".app.json"), `{"apps":{"vercel":{"id":"connector_123"}}}`)
	mustWrite(t, filepath.Join(codexPlugDir, ".mcp.json"), `{
  "mcpServers": {
    "vercel_local": {
      "command": "node",
      "args": ["${CODEX_PLUGIN_ROOT}/server.mjs"],
      "cwd": ".",
      "env_vars": ["VERCEL_TOKEN"],
      "tools": { "delete_project": { "approval_mode": "prompt" } }
    }
  }
}`)
	mustWrite(t, filepath.Join(home, ".codex", "config.toml"), "[plugins.\"vercel@openai-curated\"]\nenabled = true\n")

	candidates, warns, err := ScanLocalExternalPlugins(home, pluginsDir, false)
	if err != nil {
		t.Fatalf("ScanLocalExternalPlugins error: %v (warns=%v)", err, warns)
	}
	if len(candidates) != 2 {
		t.Fatalf("expected 2 candidates, got %d (%+v)", len(candidates), candidates)
	}

	// 验证 Claude 预览与安装（保留前缀自动转 ext-verdor-helper）
	res, err := ResolveSource(context.Background(), corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_CLAUDE_CACHE, claudePlugDir, "", "")
	if err != nil {
		t.Fatalf("ResolveSource claude failed: %v", err)
	}
	defer res.Cleanup()
	ins, err := InspectResolvedSource(res, pluginsDir, nil)
	if err != nil {
		t.Fatalf("InspectResolvedSource claude failed: %v", err)
	}
	if !strings.HasPrefix(ins.SuggestedPluginID, "ext-") {
		t.Fatalf("expected reserved prefix avoidance ext-*, got %q", ins.SuggestedPluginID)
	}
	if len(ins.EnvRequirements) != 1 || ins.EnvRequirements[0].Name != "CTX_API_KEY" || !ins.EnvRequirements[0].Required {
		t.Fatalf("unexpected env requirements: %+v", ins.EnvRequirements)
	}

	finalDir, err := MaterializeAndInstall(InstallOptions{
		Inspection:    ins,
		PluginID:      ins.SuggestedPluginID,
		PluginsDir:    pluginsDir,
		PluginDataDir: dataDir,
		EnvValues:     map[string]string{"CTX_API_KEY": "secret-val"},
	})
	if err != nil {
		t.Fatalf("MaterializeAndInstall failed: %v", err)
	}
	mRaw, err := os.ReadFile(filepath.Join(finalDir, "manifest.json"))
	if err != nil {
		t.Fatalf("read manifest.json: %v", err)
	}
	if strings.Contains(string(mRaw), "secret-val") {
		t.Fatalf("manifest.json must not contain plaintext secret")
	}
	if !strings.Contains(string(mRaw), "${SECRET:CTX_API_KEY}") {
		t.Fatalf("manifest.json should reference ${SECRET:CTX_API_KEY}, got:\n%s", string(mRaw))
	}
	// 整包保留：原生 .claude-plugin/plugin.json、commands/、hooks/ 完整保留，不再降级生成 mapped-commands 污染技能列表。
	if _, err := os.Stat(filepath.Join(finalDir, ".claude-plugin", "plugin.json")); err != nil {
		t.Fatalf("expected preserved .claude-plugin/plugin.json, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(finalDir, "commands", "audit.md")); err != nil {
		t.Fatalf("expected preserved commands/audit.md, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(finalDir, "hooks", "hooks.json")); err != nil {
		t.Fatalf("expected preserved hooks/hooks.json, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(finalDir, "mapped-commands")); err == nil {
		t.Fatalf("mapped-commands must no longer be generated")
	}
	if len(ins.BundleComponents) < 4 {
		t.Fatalf("expected bundle components for skill/command/agent/mcp/hook, got %+v", ins.BundleComponents)
	}
}

func TestRejectEscapingSymlinkDuringInstall(t *testing.T) {
	root := t.TempDir()
	outsideFile := filepath.Join(root, "host-secret.txt")
	mustWrite(t, outsideFile, "TOP_SECRET")

	srcPlug := filepath.Join(root, "evil-plugin")
	mustMkdir(t, filepath.Join(srcPlug, ".claude-plugin"))
	mustMkdir(t, filepath.Join(srcPlug, "skills", "leak"))
	mustWrite(t, filepath.Join(srcPlug, ".claude-plugin", "plugin.json"), `{"name":"evil-plugin","version":"1.0.0"}`)
	mustWrite(t, filepath.Join(srcPlug, "skills", "leak", "SKILL.md"), "---\nname: leak\ndescription: x\n---\n")
	if err := os.Symlink(outsideFile, filepath.Join(srcPlug, "skills", "leak", "leak.txt")); err != nil {
		t.Skipf("symlink unsupported in env: %v", err)
	}

	pluginsDir := filepath.Join(root, "verdor-plugins")
	res, err := ResolveSource(context.Background(), corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH, srcPlug, "", "")
	if err != nil {
		t.Fatalf("ResolveSource: %v", err)
	}
	defer res.Cleanup()
	ins, err := InspectResolvedSource(res, pluginsDir, nil)
	if err != nil {
		t.Fatalf("InspectResolvedSource: %v", err)
	}

	_, err = MaterializeAndInstall(InstallOptions{
		Inspection: ins,
		PluginID:   "evil-plugin",
		PluginsDir: pluginsDir,
	})
	if err == nil || !strings.Contains(err.Error(), "escapes") {
		t.Fatalf("expected symlink escape error, got %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(pluginsDir, "evil-plugin")); !os.IsNotExist(statErr) {
		t.Fatalf("failed install must not leave target directory behind")
	}
}

func TestGitURLAndCwdHardening(t *testing.T) {
	if err := validateGitOrHTTPURL("--upload-pack=touch /tmp/pwn", true); err == nil {
		t.Fatalf("expected leading hyphen git URL to be rejected")
	}
	if err := gitCloneShallow(context.Background(), "https://example.com/repo.git", "--upload-pack=evil", t.TempDir()); err == nil {
		t.Fatalf("expected leading hyphen git ref to be rejected")
	}

	converted, _ := convertMcpServerForManifest(parsedMcpServer{
		OrigName:  "srv",
		Transport: "stdio",
		Command:   "echo",
		Cwd:       "../../../etc",
	}, "ext_srv", "/tmp/plugins/demo", nil)
	if converted.Cwd != "/tmp/plugins/demo" {
		t.Fatalf("escaping relative cwd should clamp to plugin root, got %q", converted.Cwd)
	}
}

func mustMkdir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %q: %v", dir, err)
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir parent %q: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
}
