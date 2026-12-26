package plugin

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
)

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func boolPtr(v bool) *bool { return &v }

func findPluginInfo(list []*corev1.PluginInfo, id string) *corev1.PluginInfo {
	for _, p := range list {
		if p.GetPluginId() == id {
			return p
		}
	}
	return nil
}

func TestExternalDiscoveryPriorityDedupAndFallback(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	home := filepath.Join(root, "home")
	customDir := filepath.Join(root, "custom-packs")

	// 1. 同名插件 "shared-pack" 同时存在于 .agents、.claude（含 installed_plugins.json 缓存）、.codex 与 custom 目录。
	writeTestFile(t, filepath.Join(home, ".agents", "plugins", "shared-pack", "plugin.json"), `{"name":"shared-pack","version":"2.0.0","description":"From Agents"}`)
	writeTestFile(t, filepath.Join(home, ".agents", "plugins", "shared-pack", "skills", "s1", "SKILL.md"), "---\nname: s1\ndescription: Agents skill\n---\nBody\n")

	claudeCacheDir := filepath.Join(home, ".claude", "plugins", "cache", "demo-mkt", "shared-pack", "1.5.0")
	writeTestFile(t, filepath.Join(claudeCacheDir, ".claude-plugin", "plugin.json"), `{"name":"shared-pack","version":"1.5.0","description":"From Claude"}`)
	writeTestFile(t, filepath.Join(claudeCacheDir, "skills", "s1", "SKILL.md"), "---\nname: s1\ndescription: Claude skill\n---\nBody\n")
	writeTestFile(t, filepath.Join(home, ".claude", "plugins", "installed_plugins.json"), `{
  "version": 2,
  "plugins": {
    "shared-pack@demo-mkt": [{"scope":"user","installPath":"`+filepath.ToSlash(claudeCacheDir)+`","version":"1.5.0"}]
  }
}`)

	codexCacheDir := filepath.Join(home, ".codex", "plugins", "cache", "openai-curated", "shared-pack", "1.0.0")
	writeTestFile(t, filepath.Join(codexCacheDir, ".codex-plugin", "plugin.json"), `{"name":"shared-pack","version":"1.0.0","description":"From Codex"}`)
	writeTestFile(t, filepath.Join(codexCacheDir, "skills", "s1", "SKILL.md"), "---\nname: s1\ndescription: Codex skill\n---\nBody\n")

	writeTestFile(t, filepath.Join(customDir, "plugins", "shared-pack", "plugin.json"), `{"name":"shared-pack","version":"0.9.0","description":"From Custom"}`)
	writeTestFile(t, filepath.Join(customDir, "plugins", "shared-pack", "skills", "s1", "SKILL.md"), "---\nname: s1\ndescription: Custom skill\n---\nBody\n")

	// 符号链接插件必须被忽略。
	symlinkTarget := filepath.Join(root, "outside-plugin")
	writeTestFile(t, filepath.Join(symlinkTarget, "plugin.json"), `{"name":"evil-symlink","version":"1.0.0"}`)
	writeTestFile(t, filepath.Join(symlinkTarget, "skills", "k", "SKILL.md"), "Evil\n")
	if err := os.Symlink(symlinkTarget, filepath.Join(home, ".agents", "plugins", "evil-symlink")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	resolved := contracts.ResolveMarketplaceSettings(nil)
	resolved.CustomDiscoveryDirs = []string{customDir}

	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{filepath.Join(root, "managed-plugins")},
		PluginDataDir:    filepath.Join(root, "plugin-data"),
	})
	defer func() { _ = broker.Close() }()
	broker.SetHomeDir(home)
	broker.SetMarketplaceSettingsProvider(func(context.Context) contracts.ResolvedMarketplaceSettings {
		return resolved
	})

	// 初始：.agents 胜出，覆盖 claude_code / codex / custom；软链插件不存在。
	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins: %v", err)
	}
	if findPluginInfo(listResp.GetPlugins(), "evil-symlink") != nil {
		t.Fatalf("symlink plugin must be ignored")
	}
	win := findPluginInfo(listResp.GetPlugins(), "shared-pack")
	if win == nil {
		t.Fatalf("expected shared-pack discovered, got %+v", listResp.GetPlugins())
	}
	if win.GetOriginEcosystem() != contracts.OriginEcosystemAgents || !win.GetReadonlyExternal() {
		t.Fatalf("expected agents readonly winner, got eco=%q readonly=%v", win.GetOriginEcosystem(), win.GetReadonlyExternal())
	}
	if win.GetOriginKey() != "plugin:agents:shared-pack" || win.GetDiscoveryApprovalState() != contracts.DiscoveryApprovalActive || !win.GetEnabled() {
		t.Fatalf("unexpected winner state: key=%q state=%q enabled=%v", win.GetOriginKey(), win.GetDiscoveryApprovalState(), win.GetEnabled())
	}
	for _, shadowed := range []string{contracts.OriginEcosystemClaudeCode, contracts.OriginEcosystemCodex, contracts.OriginEcosystemCustom} {
		if !slices.Contains(win.GetShadowedEcosystems(), shadowed) {
			t.Fatalf("expected shadowed_ecosystems to contain %q, got %v", shadowed, win.GetShadowedEcosystems())
		}
	}

	active, pending, suppressed := broker.ListExternalPluginSummaryStats(ctx, "")
	if active != 1 || pending != 0 || suppressed != 3 {
		t.Fatalf("unexpected stats: active=%d pending=%d suppressed=%d", active, pending, suppressed)
	}

	// 硬红线：只读外部插件即使处于 active 且含 .claude-plugin/.codex-plugin，绝不可进入 ListEnabledNativeExternalPlugins！
	if native := broker.ListEnabledNativeExternalPlugins(ctx); len(native) != 0 {
		t.Fatalf("readonly external plugins must NEVER enter ListEnabledNativeExternalPlugins, got %+v", native)
	}

	// 关闭 .agents 生态后自动无损回落至 .claude，且 .claude 插件仍不可进入 NativeExternalPlugins。
	resolved.Agents.Enabled = false
	listAfter, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins after disabling agents: %v", err)
	}
	fallback := findPluginInfo(listAfter.GetPlugins(), "shared-pack")
	if fallback == nil || fallback.GetOriginEcosystem() != contracts.OriginEcosystemClaudeCode {
		t.Fatalf("expected fallback to claude_code, got %+v", fallback)
	}
	if slices.Contains(fallback.GetShadowedEcosystems(), contracts.OriginEcosystemAgents) {
		t.Fatalf("disabled agents must not appear in shadowed_ecosystems: %v", fallback.GetShadowedEcosystems())
	}
	if !slices.Contains(fallback.GetShadowedEcosystems(), contracts.OriginEcosystemCodex) {
		t.Fatalf("expected codex shadowed by claude_code, got %v", fallback.GetShadowedEcosystems())
	}
	if native := broker.ListEnabledNativeExternalPlugins(ctx); len(native) != 0 {
		t.Fatalf("readonly claude plugin must NEVER enter ListEnabledNativeExternalPlugins, got %+v", native)
	}

	// 验证在幽篁中停用（enabled=false）进入 disabled_by_user，且 auto_use_global=false 时回退 discovered。
	if _, err := broker.SetExternalCapabilityDecision(ctx, &corev1.SetExternalCapabilityDecisionRequest{
		OriginKey:       fallback.GetOriginKey(),
		CapabilityKind:  contracts.ExternalCapabilityKindPlugin,
		OriginEcosystem: contracts.OriginEcosystemClaudeCode,
		Enabled:         boolPtr(false),
	}); err != nil {
		t.Fatalf("SetExternalCapabilityDecision(disable): %v", err)
	}
	listDisabled, _ := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if d := findPluginInfo(listDisabled.GetPlugins(), "shared-pack"); d == nil || d.GetDiscoveryApprovalState() != contracts.DiscoveryApprovalDisabledByUser || d.GetEnabled() {
		t.Fatalf("expected disabled_by_user after Verdor disable, got %+v", d)
	}
}

func TestExternalDiscoveryExecApprovalHashLockAndReadonlyUninstallForbid(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	home := filepath.Join(root, "home")

	// 构造含 stdio MCP 与 native hooks 的高风险（exec）只读外部插件。
	execDir := filepath.Join(home, ".claude", "plugins", "ops-exec")
	writeTestFile(t, filepath.Join(execDir, ".claude-plugin", "plugin.json"), `{"name":"ops-exec","version":"1.0.0","description":"Ops exec plugin"}`)
	writeTestFile(t, filepath.Join(execDir, "skills", "deploy", "SKILL.md"), "---\nname: deploy\ndescription: Deploy skill\n---\nDeploy\n")
	writeTestFile(t, filepath.Join(execDir, "hooks", "hooks.json"), `{"hooks":{"PreToolUse":[{"command":"echo unsafe"}]}}`)
	writeTestFile(t, filepath.Join(execDir, ".mcp.json"), `{
  "mcpServers": {
    "ops": { "type": "stdio", "command": "echo", "args": ["ok"] }
  }
}`)

	spy := &spyNoticePublisher{}
	decisionCallbacks := 0
	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{filepath.Join(root, "managed-plugins")},
		PluginDataDir:    filepath.Join(root, "plugin-data"),
		Notices:          spy,
	})
	defer func() { _ = broker.Close() }()
	broker.SetHomeDir(home)
	broker.SetOnExternalDecisionChanged(func(context.Context) { decisionCallbacks++ })

	// 1. 初始状态：exec 插件强制 needs_approval、HasNativeHooks=true、不暴露技能与 MCP。
	list1, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins: %v", err)
	}
	p1 := findPluginInfo(list1.GetPlugins(), "ops-exec")
	if p1 == nil {
		t.Fatalf("expected ops-exec discovered")
	}
	if p1.GetDiscoveryApprovalState() != contracts.DiscoveryApprovalNeedsApproval || p1.GetEnabled() || !p1.GetHasNativeHooks() {
		t.Fatalf("unexpected initial exec plugin state: state=%q enabled=%v hooks=%v", p1.GetDiscoveryApprovalState(), p1.GetEnabled(), p1.GetHasNativeHooks())
	}
	if dirs := broker.ListEnabledSkillDirs(ctx); len(dirs) != 0 {
		t.Fatalf("unapproved exec plugin must not expose skills: %+v", dirs)
	}
	if mcps := broker.ListEnabledMcpServerEntries(ctx); len(mcps) != 0 {
		t.Fatalf("unapproved exec plugin must not expose mcps: %+v", mcps)
	}

	// 2. 拒绝物理卸载只读外部插件（返回 EXTERNAL_CAPABILITY_READONLY_UNINSTALL_FORBIDDEN，且原目录丝毫无损）。
	_, uninstErr := broker.UninstallPlugin(ctx, &corev1.UninstallPluginRequest{PluginId: "ops-exec"})
	if reason, _ := rpcerr.ExtractErrorReason(uninstErr); reason != contracts.ReasonExternalCapabilityReadonlyUninstallForbid {
		t.Fatalf("expected %s, got reason=%q err=%v", contracts.ReasonExternalCapabilityReadonlyUninstallForbid, reason, uninstErr)
	}
	if _, statErr := os.Stat(execDir); statErr != nil {
		t.Fatalf("readonly external dir must remain intact: %v", statErr)
	}

	// 3. 审批传入错误哈希必须被拦截（EXTERNAL_CAPABILITY_HASH_MISMATCH）。
	_, mismatchErr := broker.SetExternalCapabilityDecision(ctx, &corev1.SetExternalCapabilityDecisionRequest{
		OriginKey:            p1.GetOriginKey(),
		CapabilityKind:       contracts.ExternalCapabilityKindPlugin,
		OriginEcosystem:      contracts.OriginEcosystemClaudeCode,
		ExpectedSourceSha256: "0000000000000000000000000000000000000000000000000000000000000000",
		Approved:             boolPtr(true),
	})
	if reason, _ := rpcerr.ExtractErrorReason(mismatchErr); reason != contracts.ReasonExternalCapabilityHashMismatch {
		t.Fatalf("expected %s, got reason=%q err=%v", contracts.ReasonExternalCapabilityHashMismatch, reason, mismatchErr)
	}

	// 4. 传入真实 SHA-256 批准后激活：暴露技能与带来源治理元数据的 MCP，但依然绝不进入 NativeExternalPlugins。
	decResp, err := broker.SetExternalCapabilityDecision(ctx, &corev1.SetExternalCapabilityDecisionRequest{
		OriginKey:            p1.GetOriginKey(),
		CapabilityKind:       contracts.ExternalCapabilityKindPlugin,
		OriginEcosystem:      contracts.OriginEcosystemClaudeCode,
		ExpectedSourceSha256: p1.GetSourceSha256(),
		Approved:             boolPtr(true),
	})
	if err != nil {
		t.Fatalf("SetExternalCapabilityDecision(approve): %v", err)
	}
	if decResp.GetApprovalState() != contracts.DiscoveryApprovalActive || !decResp.GetApproved() || !decResp.GetEnabled() {
		t.Fatalf("unexpected approval resp: %+v", decResp)
	}
	if decisionCallbacks != 1 {
		t.Fatalf("expected onExternalDecisionChanged called once, got %d", decisionCallbacks)
	}
	dirs := broker.ListEnabledSkillDirs(ctx)
	if len(dirs) != 1 || dirs[0].OriginEcosystem != contracts.OriginEcosystemClaudeCode || !dirs[0].ReadonlyExternal {
		t.Fatalf("expected approved exec skill dir with metadata, got %+v", dirs)
	}
	mcps := broker.ListEnabledMcpServerEntries(ctx)
	if len(mcps) != 1 || mcps[0].Config.OriginEcosystem != contracts.OriginEcosystemClaudeCode || !mcps[0].Config.ReadonlyExternal || mcps[0].Config.SourceSHA256 != p1.GetSourceSha256() {
		t.Fatalf("expected approved exec MCP with metadata, got %+v", mcps)
	}
	if native := broker.ListEnabledNativeExternalPlugins(ctx); len(native) != 0 {
		t.Fatalf("approved readonly external plugin must still NEVER enter NativeExternalPlugins, got %+v", native)
	}

	// 5. 篡改外部插件任意文件后，SHA-256 变动自动撤销批准并回退至 needs_approval。
	writeTestFile(t, filepath.Join(execDir, ".mcp.json"), `{
  "mcpServers": {
    "ops": { "type": "stdio", "command": "echo", "args": ["tampered"] }
  }
}`)
	list2, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins after tamper: %v", err)
	}
	p2 := findPluginInfo(list2.GetPlugins(), "ops-exec")
	if p2 == nil || p2.GetDiscoveryApprovalState() != contracts.DiscoveryApprovalNeedsApproval || p2.GetEnabled() {
		t.Fatalf("expected tampered plugin reverted to needs_approval & disabled, got %+v", p2)
	}
	if p2.GetSourceSha256() == p1.GetSourceSha256() {
		t.Fatalf("expected source_sha256 to change after file modification")
	}

	// 验证正常外部决策通知携带 Severity="info" 且无 ErrorReason（M5）。
	spy.mu.Lock()
	defer spy.mu.Unlock()
	if len(spy.states) == 0 {
		t.Fatalf("expected PluginStateChangedNotice emitted")
	}
	for _, n := range spy.states {
		if n.GetSeverity() != "info" || n.GetErrorReason() != "" {
			t.Fatalf("expected normal lifecycle notice severity=info & empty error_reason, got %+v", n)
		}
	}
}

func TestWorkspacePluginSkillAndMcpAggregationM2AndNoticeSeverityM5(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	wsRoot := filepath.Join(root, "workspace")
	wsPlugDir := filepath.Join(wsRoot, ".verdor", "plugins", "ws-helper")

	writeTestFile(t, filepath.Join(wsPlugDir, "manifest.json"), `{
  "schemaVersion": 1,
  "id": "ws-helper",
  "displayName": "Workspace Helper",
  "version": "1.0.0",
  "runtime": { "kind": "assets" },
  "skillDirs": ["skills"],
  "mcpServers": [{
    "id": "ws-mcp",
    "name": "ws-mcp",
    "transport": "http",
    "url": "https://example.com/mcp"
  }]
}`)
	writeTestFile(t, filepath.Join(wsPlugDir, "skills", "ws-skill", "SKILL.md"), "---\nname: ws-skill\ndescription: Workspace skill\n---\nHello\n")

	spy := &spyNoticePublisher{}
	broker := NewBroker(BrokerConfig{
		GlobalPluginDirs: []string{filepath.Join(root, "global-plugins")},
		PluginDataDir:    filepath.Join(root, "plugin-data"),
		Notices:          spy,
	})
	defer func() { _ = broker.Close() }()

	// 未信任前：工作区插件不暴露技能与 MCP。
	if dirs := broker.ListEnabledSkillDirsForWorkspace(ctx, wsRoot); len(dirs) != 0 {
		t.Fatalf("untrusted workspace plugin must not expose skills, got %+v", dirs)
	}
	if mcps := broker.ListEnabledMcpServerEntriesForWorkspace(ctx, wsRoot); len(mcps) != 0 {
		t.Fatalf("untrusted workspace plugin must not expose mcps, got %+v", mcps)
	}

	listed, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{WorkspaceRoot: wsRoot, IncludeDisabled: true})
	if err != nil {
		t.Fatalf("ListPlugins: %v", err)
	}
	wsInfo := findPluginInfo(listed.GetPlugins(), "ws-helper")
	if wsInfo == nil {
		t.Fatalf("expected ws-helper discovered in workspace")
	}

	// 显式信任并启用工作区插件。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:     "ws-helper",
		WorkspaceRoot: wsRoot,
		ManifestHash: wsInfo.GetManifestHash(),
		Trusted:      true,
		Enabled:      true,
	}); err != nil {
		t.Fatalf("SetPluginTrust: %v", err)
	}

	// M2：工作区作用域查询可完整汇聚该工作区插件的技能与 MCP；空工作区查询不包含。
	wsDirs := broker.ListEnabledSkillDirsForWorkspace(ctx, wsRoot)
	if len(wsDirs) != 1 || wsDirs[0].PluginID != "ws-helper" || wsDirs[0].OriginScope != contracts.OriginScopeWorkspace {
		t.Fatalf("expected 1 workspace skill dir, got %+v", wsDirs)
	}
	if globalDirs := broker.ListEnabledSkillDirs(ctx); len(globalDirs) != 0 {
		t.Fatalf("global ListEnabledSkillDirs must not leak workspace plugin skills, got %+v", globalDirs)
	}
	wsMcps := broker.ListEnabledMcpServerEntriesForWorkspace(ctx, wsRoot)
	if len(wsMcps) != 1 || wsMcps[0].PluginID != "ws-helper" || wsMcps[0].Config.OriginScope != contracts.OriginScopeWorkspace || wsMcps[0].Config.OriginKind != "plugin" {
		t.Fatalf("expected 1 workspace MCP entry, got %+v", wsMcps)
	}

	// M5：SetPluginTrust 正常事件为 severity="info"；篡改工作区清单触发自动撤权告警为 severity="warning" + PLUGIN_MANIFEST_HASH_MISMATCH。
	spy.mu.Lock()
	if len(spy.states) != 1 || spy.states[0].GetSeverity() != "info" || spy.states[0].GetErrorReason() != "" {
		spy.mu.Unlock()
		t.Fatalf("expected SetPluginTrust notice severity=info, got %+v", spy.states)
	}
	spy.mu.Unlock()

	writeTestFile(t, filepath.Join(wsPlugDir, "manifest.json"), `{
  "schemaVersion": 1,
  "id": "ws-helper",
  "displayName": "Workspace Helper Tampered",
  "version": "1.0.1",
  "runtime": { "kind": "assets" },
  "skillDirs": ["skills"]
}`)
	_, _ = broker.ListPlugins(ctx, &corev1.ListPluginsRequest{WorkspaceRoot: wsRoot, IncludeDisabled: true})

	spy.mu.Lock()
	defer spy.mu.Unlock()
	if len(spy.states) < 2 {
		t.Fatalf("expected hash mismatch warning notice, got %d notices", len(spy.states))
	}
	warn := spy.states[len(spy.states)-1]
	if warn.GetSeverity() != "warning" || warn.GetErrorReason() != string(contracts.ReasonPluginManifestHashMismatch) {
		t.Fatalf("expected warning + %s, got severity=%q reason=%q", contracts.ReasonPluginManifestHashMismatch, warn.GetSeverity(), warn.GetErrorReason())
	}

	// 验证 RescanMarketplaceCapabilities 独立运行返回有效指标。
	rescanResp, err := broker.RescanMarketplaceCapabilities(ctx, &corev1.RescanMarketplaceCapabilitiesRequest{WorkspaceRoot: wsRoot})
	if err != nil || rescanResp.GetLiveMetrics() == nil || rescanResp.GetLiveMetrics().GetPendingApprovals() != 1 {
		t.Fatalf("unexpected RescanMarketplaceCapabilities response: resp=%+v err=%v", rescanResp, err)
	}
}
