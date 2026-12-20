package skills

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// helperWriteSkill 在 <baseDir>/<dirName> 下创建 SKILL.md 与可选附属文件。
func helperWriteSkill(t *testing.T, baseDir, dirName, skillMD string, extraFiles map[string]string) string {
	t.Helper()
	skillDir := filepath.Join(baseDir, dirName)
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatalf("mkdir skill dir %q: %v", skillDir, err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(skillMD), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}
	for rel, body := range extraFiles {
		full := filepath.Join(skillDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir extra file parent %q: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatalf("write extra file %q: %v", full, err)
		}
	}
	return skillDir
}

func TestDiscoverFourTierPriorityAndParsing(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	repoA := filepath.Join(tmp, "repo-a")
	repoB := filepath.Join(tmp, "repo-b")
	inactiveRepo := filepath.Join(tmp, "repo-inactive")
	daemonDir := filepath.Join(tmp, "daemon")
	pluginDir := filepath.Join(tmp, "plugin-skills")

	// 1. repo-a 同时包含 .verdor/skills 与 .agents/skills 同名技能（.verdor 优先于 .agents）
	helperWriteSkill(t, filepath.Join(repoA, ".verdor", "skills"), "shared-skill", `---
name: shared-skill
description: >
  Project verdor tier
  takes precedence
---
# Shared
Full body text should not leak into description.
`, map[string]string{"references/guide.md": "# Guide\n"})

	helperWriteSkill(t, filepath.Join(repoA, ".agents", "skills"), "shared-skill", `---
name: shared-skill
description: Project agents tier (should lose to .verdor)
---
Body`, nil)

	// repo-a 无 frontmatter 的技能：退化为目录名与首段摘要
	helperWriteSkill(t, filepath.Join(repoA, ".agents", "skills"), "fallback-skill", `# Heading Only

First paragraph line one
and line two.

Second paragraph ignored.
`, nil)

	// repo-a Frontmatter 声明非法路径穿越名：应被安全跳过
	helperWriteSkill(t, filepath.Join(repoA, ".agents", "skills"), "bad-frontmatter", `---
name: ../escape-name
description: malicious
---
Body`, nil)

	// 2. repo-b 仅在第二个挂载仓中提供 repo-b-only，同时尝试与 repo-a 冲突
	helperWriteSkill(t, filepath.Join(repoB, ".agents", "skills"), "shared-skill", `---
name: shared-skill
description: Repo B duplicate (should lose to repo A)
---
`, nil)
	helperWriteSkill(t, filepath.Join(repoB, ".agents", "skills"), "repo-b-only", `---
name: repo-b-only
description: "From repo B"
---
`, nil)

	// 3. 非活跃挂载仓（status != "active"）应完全忽略
	helperWriteSkill(t, filepath.Join(inactiveRepo, ".agents", "skills"), "detached-secret", `---
name: detached-secret
description: Should never be visible
---
`, nil)

	// 4. 用户全局 Skill
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "shared-skill", `---
name: shared-skill
description: User global duplicate (should lose to project)
---
`, nil)
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "user-global", `---
name: user-global
description: Global helper skill
---
`, nil)

	// 5. 已启用插件 Skill
	helperWriteSkill(t, pluginDir, "user-global", `---
name: user-global
description: Plugin duplicate (should lose to user global)
---
`, nil)
	helperWriteSkill(t, pluginDir, "plugin-only", `---
name: plugin-only
description: Read-only plugin skill
---
`, nil)

	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		MountProvider: func(_ context.Context, projectID string) ([]MountSource, error) {
			if projectID != "proj-1" {
				return nil, nil
			}
			return []MountSource{
				{RepoID: "repo-a-id", MountAlias: "a", RootPath: repoA, Status: contracts.MountStatusActive},
				{RepoID: "repo-b-id", MountAlias: "b", RootPath: repoB, Status: contracts.MountStatusActive},
				{RepoID: "repo-c-id", MountAlias: "c", RootPath: inactiveRepo, Status: contracts.MountStatusDetached},
			}, nil
		},
		PluginProvider: func(_ context.Context) ([]PluginSkillSource, error) {
			return []PluginSkillSource{{PluginID: "plug-1", SkillsDir: pluginDir}}, nil
		},
	})

	records, err := reg.Discover(ctx, "", "proj-1")
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}

	byName := make(map[string]contracts.SkillRecord, len(records))
	for _, r := range records {
		byName[r.Name] = r
	}

	if _, leaked := byName["detached-secret"]; leaked {
		t.Fatalf("inactive mount skill leaked into discovery: %+v", byName["detached-secret"])
	}
	if _, leaked := byName["../escape-name"]; leaked {
		t.Fatalf("malicious frontmatter skill name leaked")
	}

	shared, ok := byName["shared-skill"]
	if !ok {
		t.Fatal("missing shared-skill")
	}
	if shared.Scope != contracts.SkillScopeProject || shared.SourceRepoID != "repo-a-id" {
		t.Fatalf("shared-skill priority wrong: %+v", shared)
	}
	if shared.Description != "Project verdor tier takes precedence" {
		t.Fatalf("unexpected shared-skill description: %q", shared.Description)
	}
	if !shared.HasReferences {
		t.Fatal("expected shared-skill HasReferences=true")
	}

	fb, ok := byName["fallback-skill"]
	if !ok {
		t.Fatal("missing fallback-skill")
	}
	if fb.Description != "First paragraph line one and line two." {
		t.Fatalf("unexpected fallback description: %q", fb.Description)
	}
	if fb.HasReferences {
		t.Fatal("expected fallback-skill HasReferences=false")
	}

	userSkill, ok := byName["user-global"]
	if !ok || userSkill.Scope != contracts.SkillScopeUser || userSkill.Description != "Global helper skill" {
		t.Fatalf("user-global mismatch: %+v", userSkill)
	}

	plugSkill, ok := byName["plugin-only"]
	if !ok || plugSkill.Scope != contracts.SkillScopePlugin {
		t.Fatalf("plugin-only mismatch: %+v", plugSkill)
	}

	repoBSkill, ok := byName["repo-b-only"]
	if !ok || repoBSkill.SourceRepoID != "repo-b-id" {
		t.Fatalf("repo-b-only mismatch: %+v", repoBSkill)
	}

	// 单仓模式（projectID == "" 且提供 workspaceRoot）：应扫描该 workspaceRoot
	singleRecords, err := reg.Discover(ctx, repoB, "")
	if err != nil {
		t.Fatalf("single-repo Discover failed: %v", err)
	}
	foundRepoB := false
	for _, r := range singleRecords {
		if r.Name == "repo-b-only" && r.Scope == contracts.SkillScopeProject {
			foundRepoB = true
		}
	}
	if !foundRepoB {
		t.Fatalf("expected repo-b-only in single-repo mode, got: %+v", singleRecords)
	}
}

func TestChannelAProjectionAndSafeSingleLayerCleanup(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	daemonDir := filepath.Join(tmp, "daemon")
	projDir := filepath.Join(tmp, "p", "0123456789abcdef")
	realRepo := filepath.Join(tmp, "real-repo")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(realRepo, 0o755); err != nil {
		t.Fatal(err)
	}

	dirA := helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "skill-a", "---\nname: skill-a\ndescription: Skill A\n---\nBody A\n", nil)
	dirB := helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "skill-b", "---\nname: skill-b\ndescription: Skill B\n---\nBody B\n", nil)

	reg := NewRegistry(Options{DaemonDir: daemonDir})

	// 1. 旧版无虚拟项目会话（projectID == "" 或 projectionDir == ""）：必须无害跳过，绝不写入真实仓库！
	if _, err := reg.ResolveSessionSkills(ctx, "legacy-sess", "", realRepo); err != nil {
		t.Fatalf("ResolveSessionSkills legacy failed: %v", err)
	}
	legacyActive, err := reg.ProjectSessionSkills(ctx, "legacy-sess", "", "")
	if err != nil {
		t.Fatalf("ProjectSessionSkills empty projectionDir failed: %v", err)
	}
	if len(legacyActive) != 2 {
		t.Fatalf("expected 2 active skills in legacy session, got %d", len(legacyActive))
	}
	if _, err := os.Lstat(filepath.Join(realRepo, ".agents", "skills")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("real repository must not be touched when projectionDir is empty, stat err=%v", err)
	}

	// 2. 虚拟项目会话开局投射 A 与 B
	active, err := reg.ProjectSessionSkills(ctx, "sess-1", "proj-1", projDir)
	if err != nil {
		t.Fatalf("ProjectSessionSkills failed: %v", err)
	}
	if len(active) != 2 {
		t.Fatalf("expected 2 active skills, got %d", len(active))
	}

	linkA := filepath.Join(projDir, ".agents", "skills", "skill-a")
	linkB := filepath.Join(projDir, ".agents", "skills", "skill-b")
	for name, p := range map[string]string{"skill-a": linkA, "skill-b": linkB} {
		info, lerr := os.Lstat(p)
		if lerr != nil {
			t.Fatalf("projected link %s missing: %v", name, lerr)
		}
		if info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("projected entry %s is not a symlink", name)
		}
	}

	// 在投影目录放一个非软链普通标记文件，验证清理逻辑绝不删除非软链条目。
	sentinelFile := filepath.Join(projDir, ".agents", "skills", ".keep-marker")
	if err := os.WriteFile(sentinelFile, []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. 聊中禁用 skill-a，重新投射应仅摘除 skill-a 软链，保留 skill-b，源目录 dirA 完好无损！
	if _, err := reg.UpdateSessionSkills(ctx, "sess-1", "proj-1", "", nil, []string{"skill-a"}); err != nil {
		t.Fatalf("UpdateSessionSkills failed: %v", err)
	}
	active, err = reg.ProjectSessionSkills(ctx, "sess-1", "proj-1", projDir)
	if err != nil {
		t.Fatalf("re-ProjectSessionSkills failed: %v", err)
	}
	if len(active) != 1 || active[0].Name != "skill-b" {
		t.Fatalf("unexpected active after disabling skill-a: %+v", active)
	}
	if _, err := os.Lstat(linkA); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("disabled skill-a link should be removed, err=%v", err)
	}
	if _, err := os.Lstat(linkB); err != nil {
		t.Fatalf("enabled skill-b link should remain intact: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dirA, "SKILL.md")); err != nil {
		t.Fatalf("source skill-a SKILL.md was damaged: %v", err)
	}

	// 4. CleanupSessionSkills 单层摘除剩余软链并清理内存状态，源目录 dirB 与非软链标记文件均完好。
	if err := reg.CleanupSessionSkills(ctx, "sess-1", projDir); err != nil {
		t.Fatalf("CleanupSessionSkills failed: %v", err)
	}
	if _, err := os.Lstat(linkB); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("skill-b link should be removed on cleanup, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dirB, "SKILL.md")); err != nil {
		t.Fatalf("source skill-b SKILL.md was damaged after cleanup: %v", err)
	}
	if _, err := os.Stat(sentinelFile); err != nil {
		t.Fatalf("non-symlink sentinel file should not be removed: %v", err)
	}
}

func TestReadSkillOpenRootSandboxAndTruncation(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	daemonDir := filepath.Join(tmp, "daemon")
	secretFile := filepath.Join(tmp, "auth.json")
	if err := os.WriteFile(secretFile, []byte(`{"secret":"top-secret-token"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// 构造含合法参考文件与越权软链的 Skill
	skillDir := helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "safe-skill", "---\nname: safe-skill\ndescription: Safe\n---\n# Safe Body\n", map[string]string{
		"references/guide.md": "Guide content",
	})
	escapeLink := filepath.Join(skillDir, "references", "escape.json")
	if err := os.Symlink(secretFile, escapeLink); err != nil {
		t.Fatalf("create escape symlink: %v", err)
	}

	// 构造超过 256 KiB 的超大 Skill（含中文 UTF-8 字符验证截断边界安全）
	bigBody := strings.Repeat("幽篁技能测试数据0123456789\n", 14000) // > 350 KiB
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "huge-skill", "---\nname: huge-skill\ndescription: Huge\n---\n"+bigBody, nil)

	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "disabled-skill", "---\nname: disabled-skill\ndescription: Disabled\n---\nDisabled body\n", nil)

	reg := NewRegistry(Options{DaemonDir: daemonDir})
	if _, err := reg.UpdateSessionSkills(ctx, "sess-sec", "", "", nil, []string{"disabled-skill"}); err != nil {
		t.Fatal(err)
	}

	// 1. 正常读取主 SKILL.md 与 references 列表（逃逸软链不应出现在 References 中）
	res, err := reg.ReadSkill(ctx, "sess-sec", "safe-skill", "")
	if err != nil {
		t.Fatalf("ReadSkill main failed: %v", err)
	}
	if res.ResourcePath != "SKILL.md" || !strings.Contains(res.Content, "# Safe Body") || res.Truncated {
		t.Fatalf("unexpected ReadSkill main result: %+v", res)
	}
	if len(res.References) != 1 || res.References[0] != "references/guide.md" {
		t.Fatalf("expected only safe references/guide.md (escape symlink filtered), got %v", res.References)
	}

	// 2. 正常读取 references/guide.md
	refRes, err := reg.ReadSkill(ctx, "sess-sec", "safe-skill", "references/guide.md")
	if err != nil || refRes.Content != "Guide content" {
		t.Fatalf("ReadSkill reference failed: res=%+v err=%v", refRes, err)
	}

	// 3. 拦截 ../../auth.json 路径穿越
	if _, err := reg.ReadSkill(ctx, "sess-sec", "safe-skill", "../../auth.json"); err == nil {
		t.Fatal("expected path traversal ../../auth.json to be blocked")
	}

	// 4. 拦截绝对路径
	if _, err := reg.ReadSkill(ctx, "sess-sec", "safe-skill", secretFile); err == nil {
		t.Fatal("expected absolute path to be blocked")
	}

	// 5. 拦截目录内指向外部的软链逃逸（os.OpenRoot 硬防线）
	if _, err := reg.ReadSkill(ctx, "sess-sec", "safe-skill", "references/escape.json"); err == nil {
		t.Fatal("expected in-directory symlink escape to be blocked by os.OpenRoot")
	}

	// 6. 拦截读取已禁用的 Skill
	if _, err := reg.ReadSkill(ctx, "sess-sec", "disabled-skill", ""); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for disabled skill, got %v", err)
	}

	// 7. 256 KiB 硬上限截断 + 合法 UTF-8 边界
	hugeRes, err := reg.ReadSkill(ctx, "sess-sec", "huge-skill", "")
	if err != nil {
		t.Fatalf("ReadSkill huge-skill failed: %v", err)
	}
	if !hugeRes.Truncated {
		t.Fatal("expected huge-skill to be truncated")
	}
	if len(hugeRes.Content) > contracts.MaxSkillReadBytes {
		t.Fatalf("truncated content exceeded 256 KiB: %d", len(hugeRes.Content))
	}
	if !utf8.ValidString(hugeRes.Content) {
		t.Fatal("truncated content broke UTF-8 boundary")
	}
}

func TestChannelBDeltaTrackingAndMaxEntriesClamp(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	repoExtra := filepath.Join(tmp, "repo-extra")

	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "alpha", "---\nname: alpha\ndescription: Alpha helper\n---\nSECRET_BODY_ALPHA\n", nil)
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "beta", "---\nname: beta\ndescription: Beta helper\n---\nSECRET_BODY_BETA\n", nil)
	helperWriteSkill(t, filepath.Join(repoExtra, ".agents", "skills"), "gamma", "---\nname: gamma\ndescription: Mounted repo gamma\n---\nSECRET_BODY_GAMMA\n", nil)

	mounted := false
	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		MountProvider: func(_ context.Context, projectID string) ([]MountSource, error) {
			if projectID == "proj-delta" && mounted {
				return []MountSource{{RepoID: "r1", RootPath: repoExtra, Status: contracts.MountStatusActive}}, nil
			}
			return nil, nil
		},
	})

	// 初始解析建立基线，首次消费差集应为空。
	if _, err := reg.ResolveSessionSkills(ctx, "s-delta", "proj-delta", ""); err != nil {
		t.Fatal(err)
	}
	d0, err := reg.ConsumeSessionDelta(ctx, "s-delta")
	if err != nil || d0.HasChanges() {
		t.Fatalf("expected empty initial delta, got %+v err=%v", d0, err)
	}

	// 禁用 alpha，同时模拟动态挂载包含 gamma 的新仓库 + 失效项目缓存。
	if _, err := reg.UpdateSessionSkills(ctx, "s-delta", "proj-delta", "", nil, []string{"alpha"}); err != nil {
		t.Fatal(err)
	}
	mounted = true
	reg.InvalidateProject("proj-delta")
	if _, err := reg.ResolveSessionSkills(ctx, "s-delta", "proj-delta", ""); err != nil {
		t.Fatal(err)
	}

	d1, err := reg.ConsumeSessionDelta(ctx, "s-delta")
	if err != nil {
		t.Fatal(err)
	}
	if !d1.HasChanges() || len(d1.Added) != 1 || d1.Added[0].Name != "gamma" || len(d1.Removed) != 1 || d1.Removed[0] != "alpha" {
		t.Fatalf("unexpected delta d1: %+v", d1)
	}
	notice := FormatSkillDeltaNotice(d1)
	if !strings.Contains(notice, "gamma — Mounted repo gamma") || !strings.Contains(notice, "Removed: alpha") {
		t.Fatalf("unexpected notice: %q", notice)
	}
	if strings.Contains(notice, "SECRET_BODY_") {
		t.Fatalf("notice must never embed SKILL.md body: %q", notice)
	}

	// 二次消费应归空。
	d2, err := reg.ConsumeSessionDelta(ctx, "s-delta")
	if err != nil || d2.HasChanges() {
		t.Fatalf("expected empty delta on second consume, got %+v err=%v", d2, err)
	}

	// 验证超过 32 条（contracts.MaxSkillDeltaEntries）时收口为摘要并引导调用 verdor_list_skills()。
	hugeDelta := &contracts.SessionSkillDelta{TotalEnabled: 40}
	for i := 0; i < contracts.MaxSkillDeltaEntries+3; i++ {
		hugeDelta.Added = append(hugeDelta.Added, contracts.SkillRecord{
			Name:        fmt.Sprintf("skill-%02d", i),
			Description: "desc",
		})
	}
	clamped := FormatSkillDeltaNotice(hugeDelta)
	if !strings.Contains(clamped, "verdor_list_skills()") || strings.Contains(clamped, "skill-00") {
		t.Fatalf("expected clamped summary notice prompting verdor_list_skills(), got %q", clamped)
	}
}

func TestValidateSkillNameAndReparseBuffer(t *testing.T) {
	badNames := []string{"", ".", "..", "a/b", `a\b`, "c:drive", " lead", "trail ", "bad\x00name", "bad\nname"}
	for _, name := range badNames {
		if err := ValidateSkillName(name); err == nil {
			t.Fatalf("expected ValidateSkillName(%q) to fail", name)
		}
	}
	if err := ValidateSkillName("go-doc_v1.2"); err != nil {
		t.Fatalf("expected valid skill name to pass: %v", err)
	}

	if _, err := buildMountPointReparseBuffer(" \t"); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("empty skill junction target: %v", err)
	}
	buf, err := buildMountPointReparseBuffer(`C:\Users\dev\.verdor\skills\go-doc`)
	if err != nil {
		t.Fatalf("buildMountPointReparseBuffer failed: %v", err)
	}
	if gotTag := binary.LittleEndian.Uint32(buf[0:4]); gotTag != 0xA0000003 {
		t.Fatalf("unexpected reparse tag: 0x%x", gotTag)
	}
}

func TestRegistryConcurrentRaceSafety(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	projDir := filepath.Join(tmp, "p", "fedcba9876543210")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}

	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "s1", "---\nname: s1\ndescription: S1\n---\nBody 1\n", nil)
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "s2", "---\nname: s2\ndescription: S2\n---\nBody 2\n", nil)

	reg := NewRegistry(Options{DaemonDir: daemonDir})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sid := fmt.Sprintf("sess-%d", idx)
			_, _ = reg.ResolveSessionSkills(ctx, sid, "proj-r", "")
			_, _ = reg.UpdateSessionSkills(ctx, sid, "proj-r", "", []string{"s1"}, []string{"s2"})
			_, _ = reg.ProjectSessionSkills(ctx, sid, "proj-r", projDir)
			_, _ = reg.ReadSkill(ctx, sid, "s1", "")
			_, _ = reg.ConsumeSessionDelta(ctx, sid)
			reg.InvalidateProject("proj-r")
		}(i)
	}
	wg.Wait()
}

func TestPluginSkillSourceTrackingAndProto(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	marketPluginDir := filepath.Join(tmp, "market-plugin-skills")
	localPluginDir := filepath.Join(tmp, "local-plugin-skills")

	helperWriteSkill(t, marketPluginDir, "market-review", "---\nname: market-review\ndescription: Market review skill\n---\n# Review\n", map[string]string{
		"references/checklist.md": "# Checklist\n",
	})
	helperWriteSkill(t, localPluginDir, "local-helper", "---\nname: local-helper\ndescription: Local plugin skill\n---\n# Local\n", nil)

	reg := NewRegistry(Options{
		PluginProvider: func(_ context.Context) ([]PluginSkillSource, error) {
			return []PluginSkillSource{
				{
					PluginID:  "verdor-review",
					SkillsDir: marketPluginDir,
					MarketID:  "official/verdor/code-review",
				},
				{
					PluginID:  "acme-local",
					SkillsDir: localPluginDir,
				},
			}, nil
		},
	})

	discovered, err := reg.Discover(ctx, "", "")
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}
	byName := make(map[string]contracts.SkillRecord, len(discovered))
	for _, rec := range discovered {
		byName[rec.Name] = rec
	}

	marketRec, ok := byName["market-review"]
	if !ok {
		t.Fatalf("missing market-review in discovered records: %+v", discovered)
	}
	if marketRec.Scope != contracts.SkillScopePlugin ||
		marketRec.SourcePluginID != "verdor-review" ||
		marketRec.SourceMarketID != "official/verdor/code-review" {
		t.Fatalf("unexpected market-review source tracking: %+v", marketRec)
	}
	pb := marketRec.ToProto()
	if pb.GetSourcePluginId() != "verdor-review" || pb.GetSourceMarketId() != "official/verdor/code-review" {
		t.Fatalf("unexpected ToProto source fields: %+v", pb)
	}

	localRec, ok := byName["local-helper"]
	if !ok {
		t.Fatalf("missing local-helper in discovered records: %+v", discovered)
	}
	if localRec.SourcePluginID != "acme-local" || localRec.SourceMarketID != "" {
		t.Fatalf("unexpected local-helper source tracking: %+v", localRec)
	}

	// 验证 ResolveSessionSkills 同样保留来源追踪字段。
	resolved, err := reg.ResolveSessionSkills(ctx, "sess-source", "", "")
	if err != nil {
		t.Fatalf("ResolveSessionSkills failed: %v", err)
	}
	foundMarket := false
	for _, rec := range resolved {
		if rec.Name == "market-review" {
			foundMarket = true
			if rec.SourcePluginID != "verdor-review" || rec.SourceMarketID != "official/verdor/code-review" {
				t.Fatalf("session resolved record lost source metadata: %+v", rec)
			}
		}
	}
	if !foundMarket {
		t.Fatalf("market-review missing from ResolveSessionSkills result: %+v", resolved)
	}
}

func TestReadDiscoveredSkillPreviewAndScopeFilter(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	wsRoot := filepath.Join(tmp, "ws")
	pluginSkillsDir := filepath.Join(tmp, "plugin-skills")

	helperWriteSkill(t, filepath.Join(wsRoot, ".verdor", "skills"), "proj-skill", "---\nname: proj-skill\ndescription: Project skill\n---\n# Project Skill Body\n", nil)
	helperWriteSkill(t, pluginSkillsDir, "plug-skill", "---\nname: plug-skill\ndescription: Plugin skill\n---\n# Plugin Skill Body\n", map[string]string{
		"references/guide.md": "# Plugin Guide\n",
	})

	reg := NewRegistry(Options{
		PluginProvider: func(_ context.Context) ([]PluginSkillSource, error) {
			return []PluginSkillSource{
				{
					PluginID:  "plug-demo",
					SkillsDir: pluginSkillsDir,
					MarketID:  "official/demo/plug-skill",
				},
			}, nil
		},
	})

	// 1. 无会话上下文：默认 resourcePath == "" 读取 SKILL.md，返回完整来源与 references 列表。
	res, rec, err := reg.ReadDiscoveredSkill(ctx, wsRoot, "", "", "plug-skill", contracts.SkillScopePlugin, "")
	if err != nil {
		t.Fatalf("ReadDiscoveredSkill(SKILL.md) failed: %v", err)
	}
	if res.Name != "plug-skill" || res.ResourcePath != "SKILL.md" || res.Truncated {
		t.Fatalf("unexpected ReadDiscoveredSkill result: %+v", res)
	}
	if !strings.Contains(res.Content, "# Plugin Skill Body") {
		t.Fatalf("unexpected SKILL.md content: %q", res.Content)
	}
	if len(res.References) != 1 || res.References[0] != "references/guide.md" {
		t.Fatalf("unexpected references: %v", res.References)
	}
	if rec.SourcePluginID != "plug-demo" || rec.SourceMarketID != "official/demo/plug-skill" || !strings.HasSuffix(rec.OriginPath, filepath.Join("plug-skill", "SKILL.md")) {
		t.Fatalf("unexpected skill record metadata: %+v", rec)
	}

	// 2. 读取 references/guide.md。
	refRes, _, err := reg.ReadDiscoveredSkill(ctx, wsRoot, "", "", "plug-skill", "", "references/guide.md")
	if err != nil {
		t.Fatalf("ReadDiscoveredSkill(references/guide.md) failed: %v", err)
	}
	if refRes.ResourcePath != "references/guide.md" || refRes.Content != "# Plugin Guide\n" {
		t.Fatalf("unexpected reference result: %+v", refRes)
	}

	// 3. scope 不匹配时必须返回 ErrNotFound。
	if _, _, err := reg.ReadDiscoveredSkill(ctx, wsRoot, "", "", "plug-skill", contracts.SkillScopeProject, ""); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on scope mismatch, got %v", err)
	}

	// 4. 会话中禁用某个技能后，ReadSkill 仍拦截，但只读预览 ReadDiscoveredSkill 应正常可读。
	if _, err := reg.UpdateSessionSkills(ctx, "sess-preview", "", wsRoot, nil, []string{"proj-skill"}); err != nil {
		t.Fatalf("UpdateSessionSkills failed: %v", err)
	}
	if _, err := reg.ReadSkill(ctx, "sess-preview", "proj-skill", ""); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ReadSkill blocked for disabled skill, got %v", err)
	}
	prevRes, prevRec, err := reg.ReadDiscoveredSkill(ctx, wsRoot, "", "sess-preview", "proj-skill", contracts.SkillScopeProject, "")
	if err != nil {
		t.Fatalf("ReadDiscoveredSkill should preview disabled session skill: %v", err)
	}
	if prevRec.Enabled {
		t.Fatalf("expected disabled record metadata in session preview, got %+v", prevRec)
	}
	if !strings.Contains(prevRes.Content, "# Project Skill Body") {
		t.Fatalf("unexpected disabled skill preview content: %q", prevRes.Content)
	}
}

func TestReadDiscoveredSkillTruncationUTF8AndSymlinkEscape(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	daemonDir := filepath.Join(tmp, "daemon")
	secretFile := filepath.Join(tmp, "host-secret.txt")
	if err := os.WriteFile(secretFile, []byte("TOP_SECRET_HOST_DATA"), 0o600); err != nil {
		t.Fatalf("write secretFile: %v", err)
	}

	// 1. 超过 256 KiB 的超大中文 Skill 验证截断与 UTF-8 边界。
	bigBody := strings.Repeat("幽篁市场技能预览截断边界校验0123456789\n", 14000)
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "huge-preview", "---\nname: huge-preview\ndescription: Huge\n---\n"+bigBody, nil)

	// 2. 含非法 UTF-8 字节的参考文件应被拒绝。
	binDir := helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "bin-ref", "---\nname: bin-ref\ndescription: Binary ref\n---\n# Valid MD\n", nil)
	if err := os.MkdirAll(filepath.Join(binDir, "references"), 0o755); err != nil {
		t.Fatalf("mkdir references: %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "references", "bad.bin"), []byte{0xff, 0xfe, 0x80, 0x81}, 0o644); err != nil {
		t.Fatalf("write bad.bin: %v", err)
	}

	// 3. 普通技能附带禁止直读文件。
	safeDir := helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "safe-preview", "---\nname: safe-preview\ndescription: Safe\n---\n# Safe\n", map[string]string{
		"references/ok.md": "ok",
		"scripts/run.sh":   "echo nope",
	})

	reg := NewRegistry(Options{DaemonDir: daemonDir})

	hugeRes, _, err := reg.ReadDiscoveredSkill(ctx, "", "", "", "huge-preview", contracts.SkillScopeUser, "")
	if err != nil {
		t.Fatalf("ReadDiscoveredSkill(huge-preview) failed: %v", err)
	}
	if !hugeRes.Truncated || len(hugeRes.Content) > contracts.MaxSkillReadBytes || !utf8.ValidString(hugeRes.Content) {
		t.Fatalf("unexpected truncation result: truncated=%v len=%d validUTF8=%v", hugeRes.Truncated, len(hugeRes.Content), utf8.ValidString(hugeRes.Content))
	}

	if _, _, err := reg.ReadDiscoveredSkill(ctx, "", "", "", "bin-ref", contracts.SkillScopeUser, "references/bad.bin"); !errors.Is(err, contracts.ErrInvalidArgument) {
		t.Fatalf("expected ErrInvalidArgument for invalid UTF-8 reference, got %v", err)
	}

	// 路径穿越、裸绝对路径与非白名单子路径必须全部拦截。
	for _, badPath := range []string{"../../host-secret.txt", secretFile, "scripts/run.sh", "../safe-preview/SKILL.md"} {
		if _, _, err := reg.ReadDiscoveredSkill(ctx, "", "", "", "safe-preview", contracts.SkillScopeUser, badPath); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for disallowed resourcePath %q, got %v", badPath, err)
		}
	}

	if runtime.GOOS == "windows" {
		return
	}

	// 4. references/ 内指向外部文件的软链逃逸必须拦截。
	if err := os.Symlink(secretFile, filepath.Join(safeDir, "references", "escape.md")); err != nil {
		t.Fatalf("symlink escape.md: %v", err)
	}
	if _, _, err := reg.ReadDiscoveredSkill(ctx, "", "", "", "safe-preview", contracts.SkillScopeUser, "references/escape.md"); err == nil {
		t.Fatal("expected ReadDiscoveredSkill to reject symlink escape inside references/")
	}

	// 5. 项目缓存命中后，技能目录被替换为指向外部目录的软链，必须被 openTrustedSkillRoot 拒绝。
	outsideDir := filepath.Join(tmp, "outside-skill")
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatalf("mkdir outsideDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outsideDir, "SKILL.md"), []byte("---\nname: cached-skill\n---\nESCAPED_SECRET"), 0o644); err != nil {
		t.Fatalf("write outside SKILL.md: %v", err)
	}

	repo := filepath.Join(tmp, "repo-cache-escape")
	skillsRoot := filepath.Join(repo, ".agents", "skills")
	cachedSkillDir := helperWriteSkill(t, skillsRoot, "cached-skill", "---\nname: cached-skill\ndescription: Legit\n---\n# Legit\n", nil)

	projReg := NewRegistry(Options{
		MountProvider: func(_ context.Context, projectID string) ([]MountSource, error) {
			if projectID == "proj-sec" {
				return []MountSource{{RepoID: "repo-sec", RootPath: repo, Status: contracts.MountStatusActive}}, nil
			}
			return nil, nil
		},
	})
	// 预热项目缓存。
	if _, _, err := projReg.ReadDiscoveredSkill(ctx, "", "proj-sec", "", "cached-skill", contracts.SkillScopeProject, ""); err != nil {
		t.Fatalf("warm cache ReadDiscoveredSkill failed: %v", err)
	}
	// 将已缓存技能目录替换为指向外部目录的软链。
	if err := os.RemoveAll(cachedSkillDir); err != nil {
		t.Fatalf("remove cachedSkillDir: %v", err)
	}
	if err := os.Symlink(outsideDir, cachedSkillDir); err != nil {
		t.Fatalf("symlink cachedSkillDir: %v", err)
	}
	if _, _, err := projReg.ReadDiscoveredSkill(ctx, "", "proj-sec", "", "cached-skill", contracts.SkillScopeProject, ""); err == nil {
		t.Fatal("expected ReadDiscoveredSkill to block cached skill directory replaced with external symlink")
	}

	// 6. 将受信任来源根目录 (.agents/skills) 本身替换为指向外部目录的软链，也必须拒绝。
	outsideSkillsRoot := filepath.Join(tmp, "outside-skills-root")
	helperWriteSkill(t, outsideSkillsRoot, "cached-skill", "---\nname: cached-skill\n---\nESCAPED_ROOT_SECRET", nil)
	if err := os.RemoveAll(skillsRoot); err != nil {
		t.Fatalf("remove skillsRoot: %v", err)
	}
	if err := os.Symlink(outsideSkillsRoot, skillsRoot); err != nil {
		t.Fatalf("symlink skillsRoot: %v", err)
	}
	if _, _, err := projReg.ReadDiscoveredSkill(ctx, "", "proj-sec", "", "cached-skill", contracts.SkillScopeProject, ""); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when trusted skills root is replaced with symlink, got %v", err)
	}
}

func TestRegistryDiscover_ScansHomeAgentsSkillsWithDaemonPriority(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")

	// daemonDir/skills 放一个同名技能（应优先）
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "shared-skill",
		"---\nname: shared-skill\ndescription: From daemon dir\n---\n# Daemon\n", nil)
	// homeDir/.agents/skills 放一个同名技能（应被去重覆盖）与一个全局导入技能（应被发现）
	helperWriteSkill(t, filepath.Join(homeDir, ".agents", "skills"), "shared-skill",
		"---\nname: shared-skill\ndescription: From home agents dir\n---\n# Home\n", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".agents", "skills"), "imported-global",
		"---\nname: imported-global\ndescription: Imported globally\n---\n# Global\n", nil)

	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		HomeDir:   homeDir,
	})
	list, err := reg.Discover(ctx, "", "")
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}

	byName := make(map[string]contracts.SkillRecord, len(list))
	for _, s := range list {
		byName[s.Name] = s
	}
	if got, ok := byName["imported-global"]; !ok {
		t.Fatalf("expected ~/.agents/skills/imported-global to be discovered, got %+v", list)
	} else if got.Scope != contracts.SkillScopeUser {
		t.Fatalf("expected user scope for imported-global, got %q", got.Scope)
	}
	if got, ok := byName["shared-skill"]; !ok || got.Description != "From daemon dir" {
		t.Fatalf("expected daemonDir skill to take precedence over ~/.agents/skills, got %+v", got)
	}

	// 不设 HomeDir 时应仅扫描 daemonDir，保持单测与宿主环境完全隔离。
	isolatedReg := NewRegistry(Options{DaemonDir: daemonDir})
	isoList, err := isolatedReg.Discover(ctx, "", "")
	if err != nil {
		t.Fatalf("isolated Discover failed: %v", err)
	}
	if len(isoList) != 1 || isoList[0].Name != "shared-skill" {
		t.Fatalf("expected only daemonDir skill when HomeDir is empty, got %+v", isoList)
	}
}
