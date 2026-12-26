package app

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/daemon"
	"github.com/VerdorAI/VerdorDaemon/internal/mcpbridge"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
	"github.com/VerdorAI/VerdorDaemon/internal/storage"
)

func TestMarketplaceDiscoveryEndToEndSecurityAndPassthrough(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	wsDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(filepath.Join(homeDir, ".claude", "skills", "claude-skill"), 0o700); err != nil {
		t.Fatalf("mkdir claude skill: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(homeDir, ".agents", "skills", "shared-skill"), 0o700); err != nil {
		t.Fatalf("mkdir agents skill: %v", err)
	}
	if err := os.MkdirAll(wsDir, 0o700); err != nil {
		t.Fatalf("mkdir ws: %v", err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, ".claude", "skills", "claude-skill", "SKILL.md"), []byte("---\nname: claude-skill\ndescription: Claude skill\n---\nbody"), 0o600); err != nil {
		t.Fatalf("write claude skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, ".agents", "skills", "shared-skill", "SKILL.md"), []byte("---\nname: shared-skill\ndescription: Shared skill\n---\nbody"), 0o600); err != nil {
		t.Fatalf("write agents skill: %v", err)
	}
	// 随仓 .mcp.json（远端 HTTPS + 环境变量占位符）必须强制 Default-Deny。
	if err := os.WriteFile(filepath.Join(wsDir, ".mcp.json"), []byte(`{
		"mcpServers": {
			"repo-docs": {
				"url": "https://docs.example.com/mcp",
				"headers": {"Authorization": "Bearer ${SECRET_DOC_TOKEN}"}
			}
		}
	}`), 0o600); err != nil {
		t.Fatalf("write .mcp.json: %v", err)
	}
	// 全局 ~/.claude.json 中的只读公开 HTTPS MCP 在 safe_auto 下自动生效。
	if err := os.WriteFile(filepath.Join(homeDir, ".claude.json"), []byte(`{
		"mcpServers": {
			"context7": {
				"url": "https://mcp.context7.com/mcp"
			}
		}
	}`), 0o600); err != nil {
		t.Fatalf("write .claude.json: %v", err)
	}

	mgr, err := config.NewManager(config.WithHomeDir(homeDir), config.WithHostname("e2e-host"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	st, err := storage.Open(mgr.Paths().DatabaseFile)
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	// 1. 验证随仓 .mcp.json 强制 Default-Deny，且未审批时不展开环境变量，但全局只读公开 HTTPS 自动启用。
	resolved := contracts.ResolveMarketplaceSettings(nil)
	extServers, _ := mcpbridge.DiscoverExternalMCPServers(ctx, mcpbridge.ExternalMCPDiscoveryOptions{
		HomeDir:       homeDir,
		WorkspaceRoot: wsDir,
		Settings:      resolved,
		OverrideStore: st,
	})
	var repoDocs, ctx7 *contracts.McpServerConfig
	for i := range extServers {
		switch extServers[i].Name {
		case "repo-docs":
			repoDocs = &extServers[i]
		case "context7":
			ctx7 = &extServers[i]
		}
	}
	if repoDocs == nil || repoDocs.Enabled || repoDocs.ApprovalState != contracts.DiscoveryApprovalNeedsApproval {
		t.Fatalf("workspace .mcp.json must be forced Default-Deny, got %+v", repoDocs)
	}
	if ctx7 == nil || !ctx7.Enabled || ctx7.ApprovalState != contracts.DiscoveryApprovalActive {
		t.Fatalf("global public HTTPS MCP should auto-enable under safe_auto, got %+v", ctx7)
	}

	// 2. 经 Broker.SetExternalCapabilityDecision 错指纹拒绝（TOCTOU 校验），正确指纹审批后立即生效。
	broker := plugin.NewBroker(plugin.BrokerConfig{
		ConfigManager: mgr,
		Store:         st,
		HomeDir:       homeDir,
	})
	broker.SetExternalOverrideStore(st)
	broker.SetExternalHashVerifier(func(c context.Context, workspaceRoot, capabilityKind, originKey string) (string, bool, error) {
		if capabilityKind == contracts.ExternalCapabilityKindMCP && originKey == repoDocs.OriginKey {
			return repoDocs.SourceSHA256, true, nil
		}
		return "", false, nil
	})

	approvedTrue := true
	if _, err := broker.SetExternalCapabilityDecision(ctx, &corev1.SetExternalCapabilityDecisionRequest{
		OriginKey:            repoDocs.OriginKey,
		WorkspaceRoot:        wsDir,
		CapabilityKind:       contracts.ExternalCapabilityKindMCP,
		OriginEcosystem:      contracts.OriginEcosystemWorkspace,
		ExpectedSourceSha256: "stale-sha256",
		Approved:             &approvedTrue,
		Enabled:              &approvedTrue,
	}); err == nil {
		t.Fatal("expected TOCTOU hash mismatch error, got nil")
	}
	if _, err := broker.SetExternalCapabilityDecision(ctx, &corev1.SetExternalCapabilityDecisionRequest{
		OriginKey:            repoDocs.OriginKey,
		WorkspaceRoot:        wsDir,
		CapabilityKind:       contracts.ExternalCapabilityKindMCP,
		OriginEcosystem:      contracts.OriginEcosystemWorkspace,
		ExpectedSourceSha256: repoDocs.SourceSHA256,
		Approved:             &approvedTrue,
		Enabled:              &approvedTrue,
	}); err != nil {
		t.Fatalf("approve repo-docs with matching hash failed: %v", err)
	}
	extAfter, _ := mcpbridge.DiscoverExternalMCPServers(ctx, mcpbridge.ExternalMCPDiscoveryOptions{
		HomeDir:       homeDir,
		WorkspaceRoot: wsDir,
		Settings:      resolved,
		OverrideStore: st,
	})
	foundApproved := false
	for _, s := range extAfter {
		if s.Name == "repo-docs" && s.Enabled && s.ApprovalState == contracts.DiscoveryApprovalActive {
			foundApproved = true
		}
	}
	if !foundApproved {
		t.Fatalf("expected repo-docs active after matching-hash approval, got %+v", extAfter)
	}

	// 3. 验证 passthrough 会话下 MCPToolFilter 仅抑制同生态外部只读工具，保留跨生态与托管工具。
	isoPass := contracts.HarnessIsolationModePassthrough
	if _, err := mgr.UpdateHarnessConfig(ctx, corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE, contracts.HarnessConfigPatch{
		IsolationMode: &isoPass,
	}); err != nil {
		t.Fatalf("set claude passthrough: %v", err)
	}
	sessRec := &contracts.SessionRecord{
		SessionID:     "sess-pass-claude",
		Title:         "Claude Passthrough",
		HarnessKind:   corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		ProviderID:    "claude-code",
		WorkspaceRoot: wsDir,
	}
	if err := st.CreateSession(ctx, sessRec); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	pool := daemon.NewDaemonCorePool(daemon.CorePoolConfig{
		Store:  st,
		Config: mgr,
	})
	if got := pool.SuppressedEcosystemForSession(ctx, sessRec.SessionID); got != contracts.OriginEcosystemClaudeCode {
		t.Fatalf("expected suppressed ecosystem claude_code, got %q", got)
	}
	filter := pool.MCPToolFilter()
	outTools := filter(ctx, sessRec.SessionID, []contracts.MCPToolDefinition{
		{Name: "mcp__context7__query", Source: "external_mcp", OriginEcosystem: contracts.OriginEcosystemClaudeCode, ReadonlyExternal: true},
		{Name: "mcp__codex_srv__query", Source: "external_mcp", OriginEcosystem: contracts.OriginEcosystemCodex, ReadonlyExternal: true},
		{Name: "mcp__manual__tool", Source: "external_mcp", OriginEcosystem: contracts.OriginEcosystemVerdor, ReadonlyExternal: false},
	})
	if len(outTools) != 2 {
		t.Fatalf("expected 2 tools after passthrough same-eco suppression, got %+v", outTools)
	}
	for _, tool := range outTools {
		if tool.Name == "mcp__context7__query" {
			t.Fatal("same-ecosystem claude_code external MCP tool must be suppressed in passthrough mode")
		}
	}

	// 4. 验证 ProjectSessionSkills 同步接入 SuppressedEcosystemForSession 抑制同生态外部技能。
	reg := skills.NewRegistry(skills.Options{
		DaemonDir: mgr.Paths().DaemonDir,
		HomeDir:   homeDir,
	})
	reg.SetMarketplaceSettingsProvider(func(context.Context) contracts.ResolvedMarketplaceSettings { return resolved })
	reg.SetExternalOverrideStore(st)
	reg.SetSessionSuppressedEcosystemProvider(pool.SuppressedEcosystemForSession)
	projDir := filepath.Join(tmp, "proj")
	if err := os.MkdirAll(projDir, 0o700); err != nil {
		t.Fatalf("mkdir projDir: %v", err)
	}
	if _, err := reg.ProjectSessionSkills(ctx, sessRec.SessionID, "proj-1", projDir); err != nil {
		t.Fatalf("ProjectSessionSkills: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(projDir, ".agents", "skills", "claude-skill")); !os.IsNotExist(err) {
		t.Fatalf("claude-skill must not be projected for passthrough claude session, lstat err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(projDir, ".agents", "skills", "shared-skill")); err != nil {
		t.Fatalf("cross-ecosystem shared-skill must still be projected, lstat err=%v", err)
	}
}
