package skills

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

	buf, err := buildMountPointReparseBuffer(`C:\Users\dev\.verdor\skills\go-doc`)
	if err != nil {
		t.Fatalf("buildMountPointReparseBuffer failed: %v", err)
	}
	if gotTag := binary.LittleEndian.Uint32(buf[0:4]); gotTag != ioReparseTagMountPoint {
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
