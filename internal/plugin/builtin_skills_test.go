package plugin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestBuiltinPluginEmbeddedSkillsMaterializationAndBundleComponents(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	broker := NewBroker(BrokerConfig{
		PluginDataDir: dataDir,
	})
	defer func() { _ = broker.Close() }()

	defaultDisabled := false
	manifestRaw := []byte(`{"schemaVersion":1,"id":"verdor-skill-demo","version":"0.1.0","runtime":{"kind":"builtin"},"builtin":{"stage":"beta","defaultEnabled":false},"skillDirs":["skills","extra-skills"]}`)
	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-skill-demo",
		DisplayName:   "Skill Demo",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin:       &BuiltinManifestConfig{Stage: BuiltinStageBeta, DefaultEnabled: &defaultDisabled},
		SkillDirs:     []string{"skills", "extra-skills"},
	}
	assets := fstest.MapFS{
		"README.md": {Data: []byte("# Skill Demo\n")},
		"skills/verdor-demo-help/SKILL.md": {Data: []byte("---\nname: verdor-demo-help\ndescription: 示例使用帮助，指导 AI 优先复用插件工具。\n---\n\n# 使用帮助\n正文内容。\n")},
		"extra-skills/verdor-extra/SKILL.md": {Data: []byte("---\nname: verdor-extra\ndescription: 第二技能目录示例。\n---\n\n# Extra\n")},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, Version: m.Version})
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{
		Manifest:    m,
		ManifestRaw: manifestRaw,
		AssetsFS:    assets,
		Server:      srv,
	}); err != nil {
		t.Fatalf("RegisterBuiltin failed: %v", err)
	}

	// 1. 默认关闭态：不暴露 Skill 目录也不提前落盘物化；ListPlugins 仍能展示 BundleComponents 且可预览 SKILL.md。
	if dirs := broker.ListEnabledSkillDirs(ctx); len(dirs) != 0 {
		t.Fatalf("expected no skill dirs while builtin disabled, got %+v", dirs)
	}
	if _, err := os.Stat(filepath.Join(dataDir, m.ID, builtinSkillsCacheDirName)); !os.IsNotExist(err) {
		t.Fatalf("expected no cache dir created while builtin disabled, err=%v", err)
	}

	listResp, err := broker.ListPlugins(ctx, &corev1.ListPluginsRequest{IncludeDisabled: true})
	if err != nil || len(listResp.GetPlugins()) != 1 {
		t.Fatalf("ListPlugins failed: resp=%+v err=%v", listResp, err)
	}
	info := listResp.GetPlugins()[0]
	if len(info.GetBundleComponents()) != 2 {
		t.Fatalf("expected 2 embedded skill bundle components, got %+v", info.GetBundleComponents())
	}
	var foundDemoComp bool
	for _, comp := range info.GetBundleComponents() {
		if comp.GetKind() == "skill" && comp.GetName() == "verdor-demo-help" && comp.GetRelPath() == "skills/verdor-demo-help/SKILL.md" {
			foundDemoComp = true
		}
	}
	if !foundDemoComp {
		t.Fatalf("expected verdor-demo-help bundle component, got %+v", info.GetBundleComponents())
	}
	previewResp, err := broker.ReadPluginBundleFile(ctx, &corev1.ReadPluginBundleFileRequest{
		PluginId: m.ID,
		RelPath:  "skills/verdor-demo-help/SKILL.md",
	})
	if err != nil || !strings.Contains(previewResp.GetContent(), "# 使用帮助") {
		t.Fatalf("ReadPluginBundleFile(SKILL.md) failed: resp=%+v err=%v", previewResp, err)
	}

	// 2. 启用后自动物化双 skillDirs，权限严格 0700/0600，幂等重复调用返回稳定路径。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           m.ID,
		ManifestHash:       info.GetManifestHash(),
		Trusted:            true,
		Enabled:            true,
		GrantedPermissions: info.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("enable builtin failed: %v", err)
	}

	dirs := broker.ListEnabledSkillDirs(ctx)
	if len(dirs) != 2 {
		t.Fatalf("expected 2 materialized skill dirs, got %+v", dirs)
	}
	for _, d := range dirs {
		st, stErr := os.Lstat(d.SkillsDir)
		if stErr != nil || !st.IsDir() || st.Mode().Perm() != 0o700 {
			t.Fatalf("unexpected materialized dir %q: st=%+v err=%v", d.SkillsDir, st, stErr)
		}
	}
	docPath := filepath.Join(dirs[0].SkillsDir, "verdor-demo-help", "SKILL.md")
	docSt, err := os.Lstat(docPath)
	if err != nil || !docSt.Mode().IsRegular() || docSt.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 materialized SKILL.md at %q, st=%+v err=%v", docPath, docSt, err)
	}

	// 再次调用应命中幂等快路径并返回相同路径。
	dirs2 := broker.ListEnabledSkillDirs(ctx)
	if len(dirs2) != 2 || dirs2[0].SkillsDir != dirs[0].SkillsDir || dirs2[1].SkillsDir != dirs[1].SkillsDir {
		t.Fatalf("expected idempotent materialized dirs, first=%+v second=%+v", dirs, dirs2)
	}

	// 3. 更新嵌入式 SKILL.md 内容后，内容指纹变更应物化新版本并自动清理同前缀旧目录。
	oldVersionDir := filepath.Dir(dirs[0].SkillsDir)
	assets["skills/verdor-demo-help/SKILL.md"] = &fstest.MapFile{
		Data: []byte("---\nname: verdor-demo-help\ndescription: 更新后的使用帮助。\n---\n\n# 新版\n"),
	}
	dirs3 := broker.ListEnabledSkillDirs(ctx)
	if len(dirs3) != 2 || dirs3[0].SkillsDir == dirs[0].SkillsDir {
		t.Fatalf("expected new materialized path after content update, old=%q new=%+v", dirs[0].SkillsDir, dirs3)
	}
	if _, err := os.Lstat(oldVersionDir); !os.IsNotExist(err) {
		t.Fatalf("expected stale version dir %q pruned, err=%v", oldVersionDir, err)
	}
	if _, err := os.Lstat(dirs3[1].SkillsDir); err != nil {
		t.Fatalf("expected sibling skillDir %q preserved during prune, err=%v", dirs3[1].SkillsDir, err)
	}

	// 4. 停用后立即下线暴露。
	if _, err := broker.SetPluginTrust(ctx, &corev1.SetPluginTrustRequest{
		PluginId:           m.ID,
		ManifestHash:       info.GetManifestHash(),
		Trusted:            true,
		Enabled:            false,
		GrantedPermissions: info.GetGrantedPermissions(),
	}); err != nil {
		t.Fatalf("disable builtin failed: %v", err)
	}
	if afterDisable := broker.ListEnabledSkillDirs(ctx); len(afterDisable) != 0 {
		t.Fatalf("expected no skill dirs after disable, got %+v", afterDisable)
	}
}

func TestBuiltinSkillMaterializationRejectsSymlinkCacheDir(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	outsideDir := t.TempDir()
	pluginData := filepath.Join(dataDir, "verdor-symlink-test")
	if err := os.MkdirAll(pluginData, 0o700); err != nil {
		t.Fatalf("mkdir pluginData: %v", err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(pluginData, builtinSkillsCacheDirName)); err != nil {
		t.Skipf("symlink unsupported on this platform: %v", err)
	}

	broker := NewBroker(BrokerConfig{PluginDataDir: dataDir})
	defer func() { _ = broker.Close() }()

	defaultEnabled := true
	m := &Manifest{
		SchemaVersion: 1,
		ID:            "verdor-symlink-test",
		Version:       "0.1.0",
		Runtime:       RuntimeConfig{Kind: "builtin", MinHostProtocol: 1},
		Builtin:       &BuiltinManifestConfig{Stage: BuiltinStageStable, DefaultEnabled: &defaultEnabled},
		SkillDirs:     []string{"skills"},
	}
	assets := fstest.MapFS{
		"skills/demo/SKILL.md": {Data: []byte("---\nname: demo\ndescription: demo\n---\nbody\n")},
	}
	srv := pluginsdk.NewServer(pluginsdk.ServeConfig{PluginID: m.ID, Version: m.Version})
	if err := broker.RegisterBuiltin(BuiltinPluginEntry{Manifest: m, AssetsFS: assets, Server: srv}); err != nil {
		t.Fatalf("RegisterBuiltin: %v", err)
	}
	if dirs := broker.ListEnabledSkillDirs(ctx); len(dirs) != 0 {
		t.Fatalf("expected symlink cache dir rejected, got %+v", dirs)
	}
	entries, err := os.ReadDir(outsideDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("expected outside symlink target untouched, entries=%v err=%v", entries, err)
	}
}
