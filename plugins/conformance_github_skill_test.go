package plugins_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/internal/skills"
	builtinplugins "github.com/VerdorAI/VerdorDaemon/plugins"
)

func TestBuiltinGitHubSkillEndToEndDiscoveryProjectionAndRead(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	daemonDir := t.TempDir()
	projDir := t.TempDir()

	broker := plugin.NewBroker(plugin.BrokerConfig{
		PluginDataDir: dataDir,
	})
	defer func() { _ = broker.Close() }()

	for _, spec := range builtinplugins.BuiltinSpecs() {
		if spec.ID != "verdor-github" {
			continue
		}
		var m plugin.Manifest
		if err := json.Unmarshal(spec.ManifestRaw, &m); err != nil {
			t.Fatalf("unmarshal %s manifest: %v", spec.ID, err)
		}
		if err := broker.RegisterBuiltin(plugin.BuiltinPluginEntry{
			Manifest:     &m,
			ManifestRaw:  spec.ManifestRaw,
			AssetsFS:     spec.AssetsFS,
			Server:       spec.Server,
			OnActivate:   spec.OnActivate,
			OnDeactivate: spec.OnDeactivate,
		}); err != nil {
			t.Fatalf("RegisterBuiltin(%s): %v", spec.ID, err)
		}
	}

	reg := skills.NewRegistry(skills.Options{
		DaemonDir: daemonDir,
		PluginProvider: func(c context.Context) ([]skills.PluginSkillSource, error) {
			dirs := broker.ListEnabledSkillDirs(c)
			out := make([]skills.PluginSkillSource, 0, len(dirs))
			for _, d := range dirs {
				out = append(out, skills.PluginSkillSource{
					PluginID:         d.PluginID,
					SkillsDir:        d.SkillsDir,
					MarketID:         d.MarketID,
					OriginEcosystem:  d.OriginEcosystem,
					OriginScope:      d.OriginScope,
					ReadonlyExternal: d.ReadonlyExternal,
				})
			}
			return out, nil
		},
	})

	// 1. 默认关闭时，技能注册表不应发现 verdor-github-help；但 PluginInfo 包含该组件且支持在线预览。
	before, err := reg.Discover(ctx, "", "")
	if err != nil {
		t.Fatalf("Discover(before enable): %v", err)
	}
	for _, rec := range before {
		if rec.Name == "verdor-github-help" {
			t.Fatalf("expected verdor-github-help hidden while plugin disabled, got %+v", rec)
		}
	}

	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(listResp.GetPlugins()) != 1 {
		t.Fatalf("ListPlugins: resp=%+v err=%v", listResp, err)
	}
	ghInfo := listResp.GetPlugins()[0]
	var hasHelpComp bool
	for _, comp := range ghInfo.GetBundleComponents() {
		if comp.GetKind() == "skill" && comp.GetName() == "verdor-github-help" {
			hasHelpComp = true
		}
	}
	if !hasHelpComp {
		t.Fatalf("expected verdor-github-help in PluginInfo.BundleComponents, got %+v", ghInfo.GetBundleComponents())
	}

	// 2. 启用 verdor-github 后，Discover、通道 A 软链投射与 ReadSkill 全链路打通。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "verdor-github",
		ManifestHash:       ghInfo.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: ghInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("enable verdor-github: %v", err)
	}

	discovered, err := reg.Discover(ctx, "", "")
	if err != nil {
		t.Fatalf("Discover(enabled): %v", err)
	}
	var found *contracts.SkillRecord
	for i := range discovered {
		if discovered[i].Name == "verdor-github-help" {
			found = &discovered[i]
			break
		}
	}
	if found == nil || found.Scope != contracts.SkillScopePlugin || found.SourcePluginID != "verdor-github" {
		t.Fatalf("expected plugin skill verdor-github-help discovered, got %+v", discovered)
	}
	if !strings.Contains(found.Description, "使用帮助") || !found.HasReferences {
		t.Fatalf("unexpected skill metadata (expected 使用帮助 + HasReferences=true): %+v", found)
	}

	projected, err := reg.ProjectSessionSkills(ctx, "sess-gh-1", "proj-gh-1", projDir)
	if err != nil || len(projected) != 1 || projected[0].Name != "verdor-github-help" {
		t.Fatalf("ProjectSessionSkills failed: projected=%+v err=%v", projected, err)
	}
	linkPath := filepath.Join(projDir, ".agents", "skills", "verdor-github-help")
	if _, err := os.Lstat(linkPath); err != nil {
		t.Fatalf("expected projected skill symlink at %q, err=%v", linkPath, err)
	}

	readRes, err := reg.ReadSkill(ctx, "sess-gh-1", "verdor-github-help", "")
	if err != nil || !strings.Contains(readRes.Content, "references/structured-tools.md") {
		t.Fatalf("ReadSkill(SKILL.md) failed: res=%+v err=%v", readRes, err)
	}
	if len(readRes.References) != 3 {
		t.Fatalf("expected 3 skill references listed, got %v", readRes.References)
	}
	for _, refPath := range []string{
		"references/structured-tools.md",
		"references/gh-proxy.md",
		"references/verdor-workflows.md",
	} {
		refRes, refErr := reg.ReadSkill(ctx, "sess-gh-1", "verdor-github-help", refPath)
		if refErr != nil || strings.TrimSpace(refRes.Content) == "" {
			t.Fatalf("ReadSkill(%s) failed: res=%+v err=%v", refPath, refRes, refErr)
		}
	}
	if _, badErr := reg.ReadSkill(ctx, "sess-gh-1", "verdor-github-help", "../manifest.json"); badErr == nil {
		t.Fatal("expected traversal resourcePath rejected by ReadSkill")
	}

	// 3. 停用 verdor-github 后，技能立即下线。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           "verdor-github",
		ManifestHash:       ghInfo.GetManifestHash(),
		Trusted:            true,
		Enabled:            false,
		GrantedPermissions: ghInfo.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("disable verdor-github: %v", err)
	}
	after, err := reg.Discover(ctx, "", "")
	if err != nil {
		t.Fatalf("Discover(disabled): %v", err)
	}
	for _, rec := range after {
		if rec.Name == "verdor-github-help" {
			t.Fatalf("expected verdor-github-help removed after disable, got %+v", rec)
		}
	}
}
