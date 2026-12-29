package skills

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func writeTestSkillDir(t *testing.T, baseDir, name, desc, body string) {
	t.Helper()
	dir := filepath.Join(baseDir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir skill %s: %v", name, err)
	}
	content := fmt.Sprintf("---\nname: %s\ndescription: %q\n---\n\n%s\n", name, desc, body)
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte(content), 0o644); err != nil {
		t.Fatalf("write SKILL.md %s: %v", name, err)
	}
}

func TestBuildSessionSkillsSummaryThreeBucketPriorityAndTailTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	globalSkills := filepath.Join(daemonDir, "skills")
	projRoot := filepath.Join(tmp, "proj-repo")
	projSkills := filepath.Join(projRoot, ".verdor", "skills")
	builtinPlugDir := filepath.Join(tmp, "plug-builtin")
	thirdPartyPlugDir := filepath.Join(tmp, "plug-thirdparty")
	assetsPlugDir := filepath.Join(tmp, "plug-assets")

	// 55 个字母序靠前的全局技能，确保纯字母序下 verdor-github-help 会被 32 条截断隐藏。
	for i := 1; i <= 55; i++ {
		writeTestSkillDir(t, globalSkills, fmt.Sprintf("alpha-%02d", i), fmt.Sprintf("Global skill %02d", i), "SECRET_BODY_DO_NOT_INLINE")
	}
	writeTestSkillDir(t, projSkills, "zzz-proj-skill", "Project local guide", "PROJECT_BODY")
	writeTestSkillDir(t, builtinPlugDir, "verdor-github-help", "GitHub built-in guidance", "GITHUB_BODY")
	writeTestSkillDir(t, thirdPartyPlugDir, "aaa-thirdparty-tool-help", "Third-party tool plugin guide", "TP_BODY")
	writeTestSkillDir(t, assetsPlugDir, "aaa-assets-only", "Pure assets plugin skill", "ASSETS_BODY")

	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		MountProvider: func(_ context.Context, _ string) ([]MountSource, error) {
			return []MountSource{{RepoID: "repo_1", RootPath: projRoot, Status: contracts.MountStatusActive}}, nil
		},
		PluginProvider: func(_ context.Context) ([]PluginSkillSource, error) {
			return []PluginSkillSource{
				{PluginID: "third-party", SkillsDir: thirdPartyPlugDir, IsBuiltin: false, HasAITools: true},
				{PluginID: "verdor-github", SkillsDir: builtinPlugDir, IsBuiltin: true, HasAITools: true},
				{PluginID: "assets-pack", SkillsDir: assetsPlugDir, IsBuiltin: false, HasAITools: false},
			}, nil
		},
	})

	res, err := reg.BuildSessionSkillsSummary(ctx, "sess_59", "proj_1", projRoot)
	if err != nil {
		t.Fatalf("BuildSessionSkillsSummary failed: %v", err)
	}
	if res.TotalEnabled != 59 {
		t.Fatalf("want TotalEnabled=59, got %d", res.TotalEnabled)
	}
	if res.DetailedCount != MaxDetailedSkillsSummary {
		t.Fatalf("want DetailedCount=%d, got %d", MaxDetailedSkillsSummary, res.DetailedCount)
	}
	if res.OverflowCount != 59-MaxDetailedSkillsSummary {
		t.Fatalf("want OverflowCount=%d, got %d", 59-MaxDetailedSkillsSummary, res.OverflowCount)
	}
	if res.EstimatedBytes != len(res.PromptText) || res.EstimatedBytes > MaxSkillsSummaryBytes {
		t.Fatalf("unexpected bytes=%d (limit %d)", res.EstimatedBytes, MaxSkillsSummaryBytes)
	}
	if strings.Contains(res.PromptText, "SECRET_BODY_DO_NOT_INLINE") || strings.Contains(res.PromptText, "GITHUB_BODY") {
		t.Fatalf("summary must never inline SKILL.md body")
	}

	idxProj := strings.Index(res.PromptText, "- zzz-proj-skill — ")
	idxGH := strings.Index(res.PromptText, "- verdor-github-help — ")
	idxTP := strings.Index(res.PromptText, "- aaa-thirdparty-tool-help — ")
	idxAsset := strings.Index(res.PromptText, "- aaa-assets-only — ")
	if idxProj < 0 || idxGH < 0 || idxTP < 0 || idxAsset < 0 {
		t.Fatalf("expected priority skills in detailed section, got:\n%s", res.PromptText)
	}
	if !(idxProj < idxGH && idxGH < idxTP && idxTP < idxAsset) {
		t.Fatalf("bucket ordering violated: proj=%d gh=%d tp=%d asset=%d", idxProj, idxGH, idxTP, idxAsset)
	}
	if !strings.Contains(res.PromptText, "More active skills (name only):") || !strings.Contains(res.PromptText, "alpha-55") {
		t.Fatalf("expected compact tail table containing overflow skills, got:\n%s", res.PromptText)
	}
	if len(res.CompactNames) < 3 || res.CompactNames[0] != "zzz-proj-skill" || res.CompactNames[1] != "verdor-github-help" {
		t.Fatalf("unexpected compact priority names: %v", res.CompactNames)
	}
}

func TestBuildSessionSkillsSummaryHard12KiBLimitAndSanitization(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	globalSkills := filepath.Join(daemonDir, "skills")
	builtinPlugDir := filepath.Join(tmp, "plug-builtin")

	// 写入包含真实控制字符（NUL / ESC / BEL）与多行换行的 Frontmatter，验证单行剥离效果。
	ghDir := filepath.Join(builtinPlugDir, "verdor-github-help")
	if err := os.MkdirAll(ghDir, 0o755); err != nil {
		t.Fatalf("mkdir verdor-github-help: %v", err)
	}
	rawSkill := "---\nname: verdor-github-help\ndescription: |\n  Line1\x00\x1b[31m\x07\n  Line2\tEnd\n---\n\nBODY\n"
	if err := os.WriteFile(filepath.Join(ghDir, "SKILL.md"), []byte(rawSkill), 0o644); err != nil {
		t.Fatalf("write verdor-github-help: %v", err)
	}
	longDesc := strings.Repeat("中文描述带多字节字符", 30)
	for i := 1; i <= 180; i++ {
		name := fmt.Sprintf("skill-long-name-padding-%03d-%s", i, strings.Repeat("x", 32))
		writeTestSkillDir(t, globalSkills, name, longDesc, "BODY")
	}

	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		PluginProvider: func(_ context.Context) ([]PluginSkillSource, error) {
			return []PluginSkillSource{
				{PluginID: "verdor-github", SkillsDir: builtinPlugDir, IsBuiltin: true, HasAITools: true},
			}, nil
		},
	})

	res, err := reg.BuildSessionSkillsSummary(ctx, "sess_big", "", "")
	if err != nil {
		t.Fatalf("BuildSessionSkillsSummary failed: %v", err)
	}
	if len(res.PromptText) > MaxSkillsSummaryBytes {
		t.Fatalf("summary exceeded 12 KiB hard limit: got %d bytes", len(res.PromptText))
	}
	if !strings.Contains(res.PromptText, "- verdor-github-help — Line1[31m Line2 End") {
		t.Fatalf("control chars / newlines not sanitized properly in:\n%s", res.PromptText)
	}
	if !strings.Contains(res.PromptText, "... (+") {
		t.Fatalf("expected overflow (+K more) marker for 181 skills")
	}
	reminder := FormatPostCompactSkillReminder(res.CompactNames)
	if len(reminder) > MaxCompactReminderBytes || !strings.Contains(reminder, "verdor-github-help") {
		t.Fatalf("invalid compact reminder (len=%d): %q", len(reminder), reminder)
	}
}

func TestPassthroughSuppressedEcosystemConsistency(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")
	writeTestSkillDir(t, filepath.Join(daemonDir, "skills"), "verdor-native", "Verdor native skill", "V")
	writeTestSkillDir(t, filepath.Join(homeDir, ".claude", "skills"), "claude-ext-skill", "Claude external skill", "C")
	writeTestSkillDir(t, filepath.Join(homeDir, ".codex", "skills"), "codex-ext-skill", "Codex external skill", "X")

	reg := NewRegistry(Options{DaemonDir: daemonDir, HomeDir: homeDir})
	reg.SetSessionSuppressedEcosystemProvider(func(_ context.Context, sid string) string {
		if sid == "sess_claude_pt" {
			return contracts.OriginEcosystemClaudeCode
		}
		return ""
	})

	visible, err := reg.ListVisibleSessionSkills(ctx, "sess_claude_pt", "", "")
	if err != nil {
		t.Fatalf("ListVisibleSessionSkills: %v", err)
	}
	names := make(map[string]bool)
	for _, r := range visible {
		names[r.Name] = true
	}
	if !names["verdor-native"] || !names["codex-ext-skill"] || names["claude-ext-skill"] {
		t.Fatalf("passthrough suppression mismatch: %v", names)
	}

	sum, err := reg.BuildSessionSkillsSummary(ctx, "sess_claude_pt", "", "")
	if err != nil {
		t.Fatalf("BuildSessionSkillsSummary: %v", err)
	}
	if strings.Contains(sum.PromptText, "claude-ext-skill") || !strings.Contains(sum.PromptText, "codex-ext-skill") {
		t.Fatalf("summary did not honor passthrough suppression:\n%s", sum.PromptText)
	}
}

func TestGlobalEpochRefreshProducesDeltaAndAllowsReadSkill(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	plugDir := filepath.Join(tmp, "plug-github")
	writeTestSkillDir(t, filepath.Join(daemonDir, "skills"), "base-skill", "Base", "BASE_BODY")
	writeTestSkillDir(t, plugDir, "verdor-github-help", "GitHub help", "GITHUB_GUIDE_CONTENT")

	var pluginEnabled atomic.Bool
	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		PluginProvider: func(_ context.Context) ([]PluginSkillSource, error) {
			if !pluginEnabled.Load() {
				return nil, nil
			}
			return []PluginSkillSource{
				{PluginID: "verdor-github", SkillsDir: plugDir, IsBuiltin: true, HasAITools: true},
			}, nil
		},
	})

	// 建会解析并建立基线（此时 verdor-github 尚未启用）。
	if _, err := reg.ResolveSessionSkills(ctx, "sess_live", "", ""); err != nil {
		t.Fatalf("ResolveSessionSkills: %v", err)
	}
	if delta, err := reg.PeekSessionDelta(ctx, "sess_live"); err != nil || delta.HasChanges() {
		t.Fatalf("expected empty initial delta, got %+v err=%v", delta, err)
	}

	// 模拟聊中全局启用 verdor-github 插件 -> 仅调用 InvalidateProject("")。
	pluginEnabled.Store(true)
	reg.InvalidateProject("")

	// 不需要重新调用 ResolveSessionSkills，PeekSessionDelta 与 ReadSkill 均应感知 globalEpoch 过期并自动刷新。
	delta, err := reg.PeekSessionDelta(ctx, "sess_live")
	if err != nil {
		t.Fatalf("PeekSessionDelta after hot enable: %v", err)
	}
	if !delta.HasChanges() || len(delta.Added) != 1 || delta.Added[0].Name != "verdor-github-help" {
		t.Fatalf("expected verdor-github-help in Added delta, got %+v", delta)
	}
	readRes, err := reg.ReadSkill(ctx, "sess_live", "verdor-github-help", "")
	if err != nil {
		t.Fatalf("ReadSkill after hot enable failed: %v", err)
	}
	if !strings.Contains(readRes.Content, "GITHUB_GUIDE_CONTENT") {
		t.Fatalf("unexpected ReadSkill content: %q", readRes.Content)
	}

	// ConsumeSessionDelta 推进基线；随后再次检查差集为空。
	consumed, err := reg.ConsumeSessionDelta(ctx, "sess_live")
	if err != nil || len(consumed.Added) != 1 {
		t.Fatalf("ConsumeSessionDelta: %+v err=%v", consumed, err)
	}
	if after, err := reg.PeekSessionDelta(ctx, "sess_live"); err != nil || after.HasChanges() {
		t.Fatalf("expected empty delta after consume, got %+v err=%v", after, err)
	}

	// 验证 AlignSessionBaseline 对齐待消费变更（模拟 defer_harness_open 首轮前改技能）。
	if _, err := reg.UpdateSessionSkills(ctx, "sess_live", "", "", nil, []string{"base-skill"}); err != nil {
		t.Fatalf("UpdateSessionSkills: %v", err)
	}
	if err := reg.AlignSessionBaseline(ctx, "sess_live"); err != nil {
		t.Fatalf("AlignSessionBaseline: %v", err)
	}
	if after, err := reg.PeekSessionDelta(ctx, "sess_live"); err != nil || after.HasChanges() {
		t.Fatalf("expected empty delta after AlignSessionBaseline, got %+v err=%v", after, err)
	}
}

func TestCloneSessionOverridesInheritsExplicitTogglesWithProjectIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	parentProj := filepath.Join(tmp, "parent-repo")
	childProj := filepath.Join(tmp, "child-repo")
	writeTestSkillDir(t, filepath.Join(daemonDir, "skills"), "global-a", "Global A", "A")
	writeTestSkillDir(t, filepath.Join(daemonDir, "skills"), "global-b", "Global B", "B")
	writeTestSkillDir(t, filepath.Join(parentProj, ".verdor", "skills"), "parent-only", "Parent Only", "P")
	writeTestSkillDir(t, filepath.Join(childProj, ".verdor", "skills"), "child-only", "Child Only", "C")

	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		MountProvider: func(_ context.Context, projectID string) ([]MountSource, error) {
			switch projectID {
			case "proj_parent":
				return []MountSource{{RepoID: "r1", RootPath: parentProj, Status: contracts.MountStatusActive}}, nil
			case "proj_child":
				return []MountSource{{RepoID: "r2", RootPath: childProj, Status: contracts.MountStatusActive}}, nil
			default:
				return nil, nil
			}
		},
	})

	if _, err := reg.ResolveSessionSkills(ctx, "parent", "proj_parent", parentProj); err != nil {
		t.Fatalf("resolve parent: %v", err)
	}
	if _, err := reg.UpdateSessionSkills(ctx, "parent", "proj_parent", parentProj, nil, []string{"global-a"}); err != nil {
		t.Fatalf("disable global-a on parent: %v", err)
	}

	reg.CloneSessionOverrides("parent", "child")
	childSkills, err := reg.ResolveSessionSkills(ctx, "child", "proj_child", childProj)
	if err != nil {
		t.Fatalf("resolve child: %v", err)
	}
	byName := make(map[string]contracts.SkillRecord, len(childSkills))
	for _, rec := range childSkills {
		byName[rec.Name] = rec
	}
	if rec, ok := byName["global-a"]; !ok || rec.Enabled {
		t.Fatalf("expected global-a disabled in child, got %+v (ok=%v)", rec, ok)
	}
	if rec, ok := byName["global-b"]; !ok || !rec.Enabled {
		t.Fatalf("expected global-b enabled in child, got %+v (ok=%v)", rec, ok)
	}
	if _, leaked := byName["parent-only"]; leaked {
		t.Fatalf("parent project skill must not leak into child project")
	}
	if rec, ok := byName["child-only"]; !ok || !rec.Enabled {
		t.Fatalf("expected child-only enabled in child, got %+v (ok=%v)", rec, ok)
	}
}
