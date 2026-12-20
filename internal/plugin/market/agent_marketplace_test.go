package market

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestAgentMarketplaceAutoDiscoveryBrowseInspectAndWholeBundleInstall(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	pluginsDir := filepath.Join(root, "verdor-plugins")
	dataDir := filepath.Join(root, "verdor-plugin-data")
	stateDir := filepath.Join(root, "state")

	// 1. 构造本机 Claude Code 市场（含完整插件：skills + commands + hooks + README.md）
	claudeMktDir := filepath.Join(home, ".claude", "plugins", "marketplaces", "ai-marketplace")
	edPlugDir := filepath.Join(claudeMktDir, "plugins", "engineering-design")
	mustWriteFile(t, filepath.Join(claudeMktDir, ".claude-plugin", "marketplace.json"), `{
  "name": "ai-marketplace",
  "plugins": [{
    "name": "engineering-design",
    "source": "./plugins/engineering-design",
    "version": "0.0.5",
    "description": "工程设计文档套件",
    "category": "developer-tools"
  }]
}`)
	mustWriteFile(t, filepath.Join(edPlugDir, ".claude-plugin", "plugin.json"), `{
  "name": "engineering-design",
  "version": "0.0.5",
  "description": "工程设计文档套件"
}`)
	mustWriteFile(t, filepath.Join(edPlugDir, "README.md"), "# Engineering Design\n\n完整工程设计插件文档。\n")
	mustWriteFile(t, filepath.Join(edPlugDir, "skills", "draft", "SKILL.md"), "---\nname: draft\ndescription: 撰写草案\n---\nDraft body\n")
	mustWriteFile(t, filepath.Join(edPlugDir, "skills", "adr", "SKILL.md"), "---\nname: adr\ndescription: 晋升 ADR\n---\nADR body\n")
	mustWriteFile(t, filepath.Join(edPlugDir, "commands", "doc-clean.md"), "---\ndescription: 整理工程文档\n---\nClean docs\n")

	mustWriteFile(t, filepath.Join(home, ".claude", "plugins", "known_marketplaces.json"), `{
  "ai-marketplace": {
    "source": { "source": "github", "repo": "xiaolfeng/ai-marketplace" },
    "installLocation": "`+filepath.ToSlash(claudeMktDir)+`"
  }
}`)

	// 2. 构造本机 Codex 缓存市场
	codexPlugDir := filepath.Join(home, ".codex", "plugins", "cache", "openai-curated", "github", "0.1.13")
	mustWriteFile(t, filepath.Join(codexPlugDir, ".codex-plugin", "plugin.json"), `{
  "name": "github",
  "version": "0.1.13",
  "description": "GitHub workflow plugin",
  "interface": { "displayName": "GitHub" }
}`)
	mustWriteFile(t, filepath.Join(codexPlugDir, "skills", "pr-review", "SKILL.md"), "---\nname: pr-review\ndescription: Review PRs\n---\nReview\n")
	mustWriteFile(t, filepath.Join(codexPlugDir, ".app.json"), `{"apps":{"github":{"id":"connector_gh"}}}`)

	svc := NewService(ServiceConfig{
		HomeDir:       home,
		PluginsDir:    pluginsDir,
		PluginDataDir: dataDir,
		StateDir:      stateDir,
		ValidateStaged: func(stagedDir string) (StagedValidationResult, error) {
			return StagedValidationResult{
				ManifestHash: "sha256:test-hash",
				RuntimeKind:  "assets",
			}, nil
		},
	})

	ctx := context.Background()

	// 验证 ListSources 自动发现了 2 个本机市场源 + 1 个官方内置源
	listResp, err := svc.ListSources(ctx, &corev1.ListMarketSourcesRequest{Refresh: true})
	if err != nil {
		t.Fatalf("ListSources: %v", err)
	}
	var claudeSrcID, codexSrcID string
	for _, s := range listResp.GetSources() {
		if s.GetAutoDiscovered() && s.GetEcosystem() == "claude_code" {
			claudeSrcID = s.GetId()
		}
		if s.GetAutoDiscovered() && s.GetEcosystem() == "codex" {
			codexSrcID = s.GetId()
		}
	}
	if claudeSrcID == "" || codexSrcID == "" {
		t.Fatalf("expected auto-discovered claude & codex sources, got %+v", listResp.GetSources())
	}

	// 验证 Search(section="agent_plugins") 仅返回两个 Agent 完整插件且准确计数
	searchResp, err := svc.Search(ctx, &corev1.SearchMarketRequest{
		Section: "agent_plugins",
		Limit:   50,
	})
	if err != nil {
		t.Fatalf("Search(agent_plugins): %v", err)
	}
	if len(searchResp.GetItems()) != 2 {
		t.Fatalf("expected 2 agent plugins, got %d (%+v)", len(searchResp.GetItems()), searchResp.GetItems())
	}
	var edItem *corev1.MarketListingSummary
	for _, it := range searchResp.GetItems() {
		if strings.HasPrefix(it.GetListingId(), "engineering-design@") {
			edItem = it
		}
	}
	if edItem == nil {
		t.Fatalf("expected engineering-design listing in agent_plugins search")
	}
	if edItem.GetSkillCount() != 2 || edItem.GetCommandCount() != 1 || !edItem.GetQuickInstallable() {
		t.Fatalf("unexpected engineering-design summary: skills=%d cmds=%d quick=%v",
			edItem.GetSkillCount(), edItem.GetCommandCount(), edItem.GetQuickInstallable())
	}

	// 验证 GetItem 返回完整 BundleComponents 与 README.md
	detailResp, err := svc.GetItem(ctx, &corev1.GetMarketItemRequest{
		SourceId:  edItem.GetSourceId(),
		ListingId: edItem.GetListingId(),
	})
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if len(detailResp.GetItem().GetBundleComponents()) != 3 || !strings.Contains(detailResp.GetItem().GetOverviewMarkdown(), "完整工程设计插件文档") {
		t.Fatalf("unexpected detail: comps=%d overview=%q",
			len(detailResp.GetItem().GetBundleComponents()), detailResp.GetItem().GetOverviewMarkdown())
	}

	// 验证 InstallItem 整包安装（完整保留原 .claude-plugin / commands / README，且不再生成 mapped-commands）
	instRes, err := svc.InstallItem(ctx, &corev1.InstallMarketItemRequest{
		SourceId:         edItem.GetSourceId(),
		ListingId:        edItem.GetListingId(),
		ApproveExecution: false,
	})
	if err != nil {
		t.Fatalf("InstallItem(agent_plugin): %v", err)
	}
	if _, err := os.Stat(filepath.Join(instRes.PluginDir, ".claude-plugin", "plugin.json")); err != nil {
		t.Fatalf("expected preserved .claude-plugin/plugin.json, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(instRes.PluginDir, "commands", "doc-clean.md")); err != nil {
		t.Fatalf("expected preserved commands/doc-clean.md, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(instRes.PluginDir, "README.md")); err != nil {
		t.Fatalf("expected preserved README.md, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(instRes.PluginDir, "mapped-commands")); err == nil {
		t.Fatalf("mapped-commands must not be created")
	}

	// 验证安装后再次 Search 标注 Installed=true
	searchAfter, err := svc.Search(ctx, &corev1.SearchMarketRequest{
		SourceId: edItem.GetSourceId(),
		Section:  "agent_plugins",
	})
	if err != nil || len(searchAfter.GetItems()) != 1 || !searchAfter.GetItems()[0].GetInstalled() {
		t.Fatalf("expected installed=true after install, got (%+v, %v)", searchAfter.GetItems(), err)
	}

	// 验证用户自定义新增 agent_marketplace_git 支持 owner/repo 简写归一化
	upResp, err := svc.UpsertSource(ctx, &corev1.UpsertMarketSourceRequest{
		Id:      "my-team-mkt",
		Name:    "团队 Agent 插件库",
		Kind:    SourceKindAgentMarketplaceGit,
		Url:     "xiaolfeng/ai-marketplace",
		Enabled: true,
	})
	if err != nil {
		t.Fatalf("UpsertSource(agent_marketplace_git): %v", err)
	}
	if upResp.GetSource().GetUrl() != "https://github.com/xiaolfeng/ai-marketplace.git" ||
		upResp.GetSource().GetScope() != contracts.MarketSourceScopeAgentPlugin {
		t.Fatalf("unexpected upserted agent source: %+v", upResp.GetSource())
	}
}

func mustWriteFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
