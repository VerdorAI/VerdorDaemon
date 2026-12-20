package plugin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

func TestBrokerExternalImportLifecycleAndSecrets(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	pluginsDir := filepath.Join(root, "verdor-plugins")
	dataDir := filepath.Join(root, "verdor-plugin-data")
	stagingDir := filepath.Join(root, "staging")

	// 准备外部插件市场目录（Codex .agents/plugins/marketplace.json）
	mktDir := filepath.Join(root, "external-mkt")
	plugSrc := filepath.Join(mktDir, "plugins", "demo-ext")
	if err := os.MkdirAll(filepath.Join(mktDir, ".agents", "plugins"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(plugSrc, ".codex-plugin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(plugSrc, "skills", "alpha"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(plugSrc, "commands"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(mktDir, ".agents", "plugins", "marketplace.json"), []byte(`{
  "name": "demo-mkt",
  "plugins": [{
    "name": "demo-ext",
    "source": { "source": "local", "path": "./plugins/demo-ext" }
  }]
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(plugSrc, ".codex-plugin", "plugin.json"), []byte(`{
  "name": "demo-ext",
  "version": "1.0.0",
  "description": "Demo external plugin"
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(plugSrc, "skills", "alpha", "SKILL.md"), []byte("---\nname: alpha\ndescription: Alpha skill\n---\nHello\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(plugSrc, "commands", "run.md"), []byte("---\ndescription: Run cmd\n---\nExecute $ARGUMENTS\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(plugSrc, ".mcp.json"), []byte(`{
  "mcpServers": {
    "demo_srv": {
      "command": "echo",
      "args": ["ok"],
      "cwd": ".",
      "env": { "API_TOKEN": "${DEMO_TOKEN}" }
    }
  }
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	changedCalls := 0
	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{pluginsDir},
		PluginDataDir:    dataDir,
		HomeDir:          home,
		StagingDir:       stagingDir,
		OnPluginsChanged: func() { changedCalls++ },
	})
	defer func() { _ = broker.Close() }()

	ctx := context.Background()

	// 1. 探测市场目录（未传 plugin_selector 返回市场条目）
	mktResp, err := broker.InspectExternalPlugin(ctx, &corev1.InspectExternalPluginRequest{
		SourceKind: corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
		Location:   mktDir,
	})
	if err != nil {
		t.Fatalf("InspectExternalPlugin marketplace: %v", err)
	}
	if len(mktResp.GetInspection().GetMarketplaceEntries()) != 1 {
		t.Fatalf("expected 1 marketplace entry, got %d", len(mktResp.GetInspection().GetMarketplaceEntries()))
	}

	// 2. 安装但未批准执行权限 -> 默认 UNTRUSTED，Skill 与 MCP 均不暴露
	instUntrusted, err := broker.InstallExternalPlugin(ctx, &corev1.InstallExternalPluginRequest{
		SourceKind:       corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
		Location:         mktDir,
		PluginSelector:   "demo-ext",
		ApproveExecution: false,
	})
	if err != nil {
		t.Fatalf("InstallExternalPlugin untrusted: %v", err)
	}
	if instUntrusted.GetPlugin().GetTrusted() || instUntrusted.GetPlugin().GetEnabled() {
		t.Fatalf("expected untrusted/disabled plugin before approval")
	}
	if dirs := broker.ListEnabledSkillDirs(ctx); len(dirs) != 0 {
		t.Fatalf("untrusted plugin must not expose skills, got %+v", dirs)
	}
	if mcps := broker.ListEnabledMcpServers(ctx); len(mcps) != 0 {
		t.Fatalf("untrusted plugin must not expose mcps, got %+v", mcps)
	}

	// 3. 覆盖安装并传入秘钥与批准权限 -> 整包保留（仅暴露真实原生 skills/ 与解析好秘钥的 MCP，不再生成 mapped-commands），
	//    同时在 ListEnabledNativeExternalPlugins 与 BundleComponents 中暴露完整插件元数据。
	instTrusted, err := broker.InstallExternalPlugin(ctx, &corev1.InstallExternalPluginRequest{
		SourceKind:        corev1.ExternalPluginSourceKind_EXTERNAL_PLUGIN_SOURCE_KIND_LOCAL_PATH,
		Location:          mktDir,
		PluginSelector:    "demo-ext",
		EnvValues:         map[string]string{"DEMO_TOKEN": "tok-xyz"},
		ApproveExecution:  true,
		OverwriteExisting: true,
	})
	if err != nil {
		t.Fatalf("InstallExternalPlugin trusted: %v", err)
	}
	if instTrusted.GetPlugin().GetRuntimeKind() != corev1.PluginRuntimeKind_PLUGIN_RUNTIME_KIND_ASSETS {
		t.Fatalf("expected ASSETS runtime kind, got %v", instTrusted.GetPlugin().GetRuntimeKind())
	}
	if !instTrusted.GetPlugin().GetTrusted() || !instTrusted.GetPlugin().GetEnabled() {
		t.Fatalf("expected trusted & enabled plugin")
	}
	if dirs := broker.ListEnabledSkillDirs(ctx); len(dirs) != 1 {
		t.Fatalf("expected 1 native skill dir (no mapped-commands), got %+v", dirs)
	}
	if nativePlugs := broker.ListEnabledNativeExternalPlugins(ctx); len(nativePlugs) != 1 || nativePlugs[0].Ecosystem != "codex" {
		t.Fatalf("expected 1 native codex external plugin, got %+v", nativePlugs)
	}
	if len(instTrusted.GetPlugin().GetBundleComponents()) < 3 {
		t.Fatalf("expected bundle components (skill+command+mcp), got %+v", instTrusted.GetPlugin().GetBundleComponents())
	}
	if cmdDoc, rErr := broker.ReadPluginBundleFile(ctx, &corev1.ReadPluginBundleFileRequest{
		PluginId: "demo-ext",
		RelPath:  "commands/run.md",
	}); rErr != nil || !strings.Contains(cmdDoc.GetContent(), "Execute $ARGUMENTS") {
		t.Fatalf("ReadPluginBundleFile(commands/run.md) failed: (%+v, %v)", cmdDoc, rErr)
	}
	mcps := broker.ListEnabledMcpServers(ctx)
	if len(mcps) != 1 || mcps[0].Env["API_TOKEN"] != "tok-xyz" || !strings.HasSuffix(mcps[0].Cwd, "demo-ext") {
		t.Fatalf("unexpected resolved mcp server configs: %+v", mcps)
	}

	// 验证 secrets.json 为 0600 权限
	secInfo, err := os.Stat(filepath.Join(dataDir, "demo-ext", "secrets.json"))
	if err != nil {
		t.Fatalf("stat secrets.json: %v", err)
	}
	if secInfo.Mode().Perm() != 0o600 {
		t.Fatalf("expected secrets.json perm 0600, got %04o", secInfo.Mode().Perm())
	}

	// 4. 升级源版本并触发 UpdateImportedPlugin（保留原秘钥）
	if err := os.WriteFile(filepath.Join(plugSrc, ".codex-plugin", "plugin.json"), []byte(`{
  "name": "demo-ext",
  "version": "1.1.0",
  "description": "Updated plugin"
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	chk, err := broker.UpdateImportedPlugin(ctx, &corev1.UpdateImportedPluginRequest{
		PluginId:  "demo-ext",
		CheckOnly: true,
	})
	if err != nil || !chk.GetUpdateAvailable() || chk.GetUpdated() {
		t.Fatalf("expected update_available=true updated=false, got (%+v, %v)", chk, err)
	}
	upd, err := broker.UpdateImportedPlugin(ctx, &corev1.UpdateImportedPluginRequest{
		PluginId:         "demo-ext",
		ApproveExecution: true,
	})
	if err != nil || !upd.GetUpdated() || upd.GetPlugin().GetVersion() != "1.1.0" {
		t.Fatalf("expected updated to 1.1.0, got (%+v, %v)", upd, err)
	}
	if mcpsAfter := broker.ListEnabledMcpServers(ctx); len(mcpsAfter) != 1 || mcpsAfter[0].Env["API_TOKEN"] != "tok-xyz" {
		t.Fatalf("expected preserved secret after update, got %+v", mcpsAfter)
	}

	// 5. 卸载并清理数据目录
	uninst, err := broker.UninstallPlugin(ctx, &corev1.UninstallPluginRequest{
		PluginId:  "demo-ext",
		PurgeData: true,
	})
	if err != nil || !uninst.GetRemoved() {
		t.Fatalf("UninstallPlugin failed: (%+v, %v)", uninst, err)
	}
	if dirs := broker.ListEnabledSkillDirs(ctx); len(dirs) != 0 {
		t.Fatalf("expected 0 skill dirs after uninstall, got %+v", dirs)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "demo-ext")); !os.IsNotExist(err) {
		t.Fatalf("expected plugin-data purged, err=%v", err)
	}
	if changedCalls < 4 {
		t.Fatalf("expected OnPluginsChanged callbacks >= 4, got %d", changedCalls)
	}
}
