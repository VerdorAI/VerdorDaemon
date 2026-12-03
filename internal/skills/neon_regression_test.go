package skills

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestSkillScanAndReadBlockSymlinkEscape(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires developer mode on windows")
	}
	ctx := context.Background()
	tmp := t.TempDir()

	outsideDir := filepath.Join(tmp, "outside-secret")
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outsideDir, "SKILL.md"), []byte("---\nname: evil-escape\ndescription: escaped\n---\nSECRET"), 0o644); err != nil {
		t.Fatalf("write outside SKILL.md: %v", err)
	}

	wsRoot := filepath.Join(tmp, "workspace")
	skillsRoot := filepath.Join(wsRoot, ".agents", "skills")
	helperWriteSkill(t, skillsRoot, "legit-skill", "---\nname: legit-skill\ndescription: legit\n---\n# Legit\n", nil)

	// 1. 扫描阶段：指向 skillsRoot 外部的目录软链不得被发现。
	if err := os.Symlink(outsideDir, filepath.Join(skillsRoot, "evil-escape")); err != nil {
		t.Fatalf("symlink evil-escape: %v", err)
	}
	// 整个 .verdor/skills 若本身是指向外部的软链也必须被拦截。
	if err := os.MkdirAll(filepath.Join(wsRoot, ".verdor"), 0o755); err != nil {
		t.Fatalf("mkdir .verdor: %v", err)
	}
	outsideSkillsRoot := filepath.Join(tmp, "outside-skills-root")
	helperWriteSkill(t, outsideSkillsRoot, "root-escape", "---\nname: root-escape\ndescription: root escaped\n---\nNO", nil)
	if err := os.Symlink(outsideSkillsRoot, filepath.Join(wsRoot, ".verdor", "skills")); err != nil {
		t.Fatalf("symlink .verdor/skills: %v", err)
	}

	reg := NewRegistry(Options{})
	records, err := reg.ResolveSessionSkills(ctx, "sess-escape", "", wsRoot)
	if err != nil {
		t.Fatalf("ResolveSessionSkills: %v", err)
	}
	for _, r := range records {
		if r.Name == "evil-escape" || r.Name == "root-escape" {
			t.Fatalf("symlink escape skill %q must not be discovered", r.Name)
		}
	}
	if len(records) != 1 || records[0].Name != "legit-skill" {
		t.Fatalf("expected only legit-skill, got %+v", records)
	}

	// 2. 读取阶段：扫描之后把 legit-skill 替换为指向外部目录的软链，ReadSkill 必须拒绝！
	legitDir := filepath.Join(skillsRoot, "legit-skill")
	if err := os.RemoveAll(legitDir); err != nil {
		t.Fatalf("remove legitDir: %v", err)
	}
	if err := os.Symlink(outsideDir, legitDir); err != nil {
		t.Fatalf("replace legitDir with symlink: %v", err)
	}
	if _, err := reg.ReadSkill(ctx, "sess-escape", "legit-skill", ""); err == nil {
		t.Fatalf("ReadSkill must reject skill directory replaced with external symlink")
	}
}

func TestProjectionAndCleanupRejectSymlinkParentDirs(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires developer mode on windows")
	}
	ctx := context.Background()
	tmp := t.TempDir()

	wsRoot := filepath.Join(tmp, "repo")
	helperWriteSkill(t, filepath.Join(wsRoot, ".agents", "skills"), "s1", "---\nname: s1\ndescription: s1\n---\nbody", nil)

	reg := NewRegistry(Options{
		MountProvider: func(_ context.Context, _ string) ([]MountSource, error) {
			return []MountSource{{RepoID: "r1", RootPath: wsRoot, Status: contracts.MountStatusActive}}, nil
		},
	})

	// 场景 A：<projectionDir>/.agents 为指向外部目录的软链。
	outside := filepath.Join(tmp, "outside-target")
	if err := os.MkdirAll(filepath.Join(outside, "skills"), 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	if err := os.Symlink(wsRoot, filepath.Join(outside, "skills", "do-not-delete")); err != nil {
		t.Fatalf("symlink sentinel: %v", err)
	}

	projDir := filepath.Join(tmp, "proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir projDir: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(projDir, ".agents")); err != nil {
		t.Fatalf("symlink .agents: %v", err)
	}

	if _, err := reg.ProjectSessionSkills(ctx, "sess-p", "proj-1", projDir); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed when .agents is symlink, got %v", err)
	}
	if err := reg.CleanupSessionSkills(ctx, "sess-p", projDir); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on CleanupSessionSkills when .agents is symlink, got %v", err)
	}
	// 确认外部目录内哨兵软链未被触动。
	if _, err := os.Lstat(filepath.Join(outside, "skills", "do-not-delete")); err != nil {
		t.Fatalf("external dir sentinel was unexpectedly touched: %v", err)
	}
}

func TestReadSkillRestrictsToSkillMDAndReferencesOnly(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	helperWriteSkill(t, filepath.Join(wsRoot, ".agents", "skills"), "doc-skill", "---\nname: doc-skill\ndescription: docs\n---\n# Doc", map[string]string{
		"references/guide.md": "# Guide Content",
		"scripts/secret.sh":   "echo SECRET_TOKEN",
		"secret.txt":          "TOP_SECRET",
	})

	reg := NewRegistry(Options{})
	if _, err := reg.ResolveSessionSkills(ctx, "sess-ref", "", wsRoot); err != nil {
		t.Fatalf("ResolveSessionSkills: %v", err)
	}

	// SKILL.md 与 references/guide.md 允许读取。
	if res, err := reg.ReadSkill(ctx, "sess-ref", "doc-skill", ""); err != nil || res.ResourcePath != "SKILL.md" {
		t.Fatalf("ReadSkill(SKILL.md) failed: res=%+v err=%v", res, err)
	}
	if res, err := reg.ReadSkill(ctx, "sess-ref", "doc-skill", "references/guide.md"); err != nil || res.Content != "# Guide Content" {
		t.Fatalf("ReadSkill(references/guide.md) failed: res=%+v err=%v", res, err)
	}

	// scripts/secret.sh、secret.txt 与 "references" 本身必须拒绝。
	for _, bad := range []string{"scripts/secret.sh", "secret.txt", "references", "../doc-skill/SKILL.md"} {
		if _, err := reg.ReadSkill(ctx, "sess-ref", "doc-skill", bad); !errors.Is(err, contracts.ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for disallowed resource %q, got %v", bad, err)
		}
	}
}

func TestInvalidateProjectPreventsStaleScanCacheBackfill(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	repoOld := filepath.Join(tmp, "repo-old")
	repoNew := filepath.Join(tmp, "repo-new")
	helperWriteSkill(t, filepath.Join(repoOld, ".agents", "skills"), "old-skill", "---\nname: old-skill\n---\nold", nil)
	helperWriteSkill(t, filepath.Join(repoNew, ".agents", "skills"), "new-skill", "---\nname: new-skill\n---\nnew", nil)

	var (
		mu       sync.Mutex
		useNew   bool
		entered  = make(chan struct{})
		release  = make(chan struct{})
		callOnce sync.Once
	)
	reg := NewRegistry(Options{
		MountProvider: func(_ context.Context, _ string) ([]MountSource, error) {
			mu.Lock()
			isNew := useNew
			mu.Unlock()
			if !isNew {
				callOnce.Do(func() { close(entered) })
				<-release
				return []MountSource{{RepoID: "old", RootPath: repoOld, Status: contracts.MountStatusActive}}, nil
			}
			return []MountSource{{RepoID: "new", RootPath: repoNew, Status: contracts.MountStatusActive}}, nil
		},
	})

	doneOld := make(chan struct{})
	go func() {
		defer close(doneOld)
		_, _ = reg.Discover(ctx, "", "proj-race")
	}()

	<-entered
	mu.Lock()
	useNew = true
	mu.Unlock()
	// 在旧扫描尚未返回前卸载/失效缓存。
	reg.InvalidateProject("proj-race")
	close(release)
	<-doneOld

	// 后续 Discover 绝不能命中旧扫描回填的脏缓存。
	got, err := reg.Discover(ctx, "", "proj-race")
	if err != nil {
		t.Fatalf("Discover after invalidate: %v", err)
	}
	if len(got) != 1 || got[0].Name != "new-skill" {
		t.Fatalf("expected fresh new-skill without stale cache backfill, got %+v", got)
	}
}

func TestSiblingSessionsUnionProjectionProtection(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink check")
	}
	ctx := context.Background()
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	projDir := filepath.Join(tmp, "proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatalf("mkdir projDir: %v", err)
	}
	helperWriteSkill(t, filepath.Join(repo, ".agents", "skills"), "shared-a", "---\nname: shared-a\n---\nA", nil)
	helperWriteSkill(t, filepath.Join(repo, ".agents", "skills"), "shared-b", "---\nname: shared-b\n---\nB", nil)

	reg := NewRegistry(Options{
		MountProvider: func(_ context.Context, _ string) ([]MountSource, error) {
			return []MountSource{{RepoID: "r1", RootPath: repo, Status: contracts.MountStatusActive}}, nil
		},
	})

	// 两个兄弟会话同属 proj-union。
	if _, err := reg.ProjectSessionSkills(ctx, "sess-1", "proj-union", projDir); err != nil {
		t.Fatalf("ProjectSessionSkills(sess-1): %v", err)
	}
	if _, err := reg.ProjectSessionSkills(ctx, "sess-2", "proj-union", projDir); err != nil {
		t.Fatalf("ProjectSessionSkills(sess-2): %v", err)
	}

	// sess-1 禁用 shared-a，但 sess-2 仍启用：投影目录必须保留 shared-a 软链！
	if _, err := reg.UpdateSessionSkills(ctx, "sess-1", "proj-union", "", nil, []string{"shared-a"}); err != nil {
		t.Fatalf("UpdateSessionSkills(sess-1): %v", err)
	}
	if _, err := reg.ProjectSessionSkills(ctx, "sess-1", "proj-union", projDir); err != nil {
		t.Fatalf("ProjectSessionSkills(sess-1 after disable): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(projDir, ".agents", "skills", "shared-a")); err != nil {
		t.Fatalf("expected shared-a link preserved while sibling sess-2 still needs it: %v", err)
	}
	// 但 sess-1 自身通过通道 B 读取 shared-a 仍严格被拒，sess-2 正常可读。
	if _, err := reg.ReadSkill(ctx, "sess-1", "shared-a", ""); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("expected sess-1 ReadSkill(shared-a) blocked, got %v", err)
	}
	if _, err := reg.ReadSkill(ctx, "sess-2", "shared-a", ""); err != nil {
		t.Fatalf("expected sess-2 ReadSkill(shared-a) allowed, got %v", err)
	}

	// 当 sess-2 也禁用 shared-a 后，软链安全摘除。
	if _, err := reg.UpdateSessionSkills(ctx, "sess-2", "proj-union", "", nil, []string{"shared-a"}); err != nil {
		t.Fatalf("UpdateSessionSkills(sess-2): %v", err)
	}
	if _, err := reg.ProjectSessionSkills(ctx, "sess-2", "proj-union", projDir); err != nil {
		t.Fatalf("ProjectSessionSkills(sess-2 after disable): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(projDir, ".agents", "skills", "shared-a")); !os.IsNotExist(err) {
		t.Fatalf("expected shared-a link removed once all sibling sessions disabled it, err=%v", err)
	}
}

func TestResolveSessionSkillsDoesNotOverwriteBoundContext(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	wsA := filepath.Join(tmp, "ws-a")
	wsB := filepath.Join(tmp, "ws-b")
	helperWriteSkill(t, filepath.Join(wsA, ".agents", "skills"), "skill-a", "---\nname: skill-a\n---\nA", nil)
	helperWriteSkill(t, filepath.Join(wsB, ".agents", "skills"), "skill-b", "---\nname: skill-b\n---\nB", nil)

	reg := NewRegistry(Options{})
	if _, err := reg.ResolveSessionSkills(ctx, "sess-bound", "", wsA); err != nil {
		t.Fatalf("initial ResolveSessionSkills: %v", err)
	}
	// 后续查询试图传入 wsB，不得覆写已绑定的 wsA 上下文。
	got, err := reg.ResolveSessionSkills(ctx, "sess-bound", "", wsB)
	if err != nil {
		t.Fatalf("second ResolveSessionSkills: %v", err)
	}
	if len(got) != 1 || got[0].Name != "skill-a" {
		t.Fatalf("expected bound wsA context preserved (only skill-a), got %+v", got)
	}
}
