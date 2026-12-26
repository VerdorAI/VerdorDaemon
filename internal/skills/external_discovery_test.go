package skills

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type memOverrideStore struct {
	mu      sync.RWMutex
	records map[string]*contracts.ExternalDiscoveryOverride
}

func newMemOverrideStore() *memOverrideStore {
	return &memOverrideStore{records: make(map[string]*contracts.ExternalDiscoveryOverride)}
}

func (s *memOverrideStore) key(ws, originKey string) string { return ws + "\x00" + originKey }

func (s *memOverrideStore) UpsertExternalDiscoveryOverride(_ context.Context, rec *contracts.ExternalDiscoveryOverride) (*contracts.ExternalDiscoveryOverride, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := *rec
	s.records[s.key(cp.WorkspaceRoot, cp.OriginKey)] = &cp
	return &cp, nil
}

func (s *memOverrideStore) GetExternalDiscoveryOverride(_ context.Context, ws, originKey string) (*contracts.ExternalDiscoveryOverride, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.records[s.key(ws, originKey)]
	if !ok {
		return nil, contracts.ErrNotFound
	}
	cp := *rec
	return &cp, nil
}

func (s *memOverrideStore) ListExternalDiscoveryOverrides(_ context.Context, ws string) ([]*contracts.ExternalDiscoveryOverride, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*contracts.ExternalDiscoveryOverride
	for _, r := range s.records {
		if ws == "" || r.WorkspaceRoot == "" || r.WorkspaceRoot == ws {
			cp := *r
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (s *memOverrideStore) DeleteExternalDiscoveryOverride(_ context.Context, ws, originKey string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, s.key(ws, originKey))
	return nil
}

func TestExternalDiscoveryFourEcosystemsPriorityAndFallback(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	ws := filepath.Join(tmp, "ws")
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")
	customDir := filepath.Join(tmp, "custom-pack")
	wsPlugDir := filepath.Join(tmp, "ws-plugin-skills")

	// 工作区四生态：.verdor > .agents > .claude > .codex
	helperWriteSkill(t, filepath.Join(ws, ".verdor", "skills"), "ws-shared", "---\nname: ws-shared\ndescription: ws verdor\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(ws, ".agents", "skills"), "ws-shared", "---\nname: ws-shared\ndescription: ws agents\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(ws, ".claude", "skills"), "ws-shared", "---\nname: ws-shared\ndescription: ws claude\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(ws, ".codex", "skills"), "ws-shared", "---\nname: ws-shared\ndescription: ws codex\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(ws, ".claude", "skills"), "ws-claude-only", "---\nname: ws-claude-only\ndescription: ws claude\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(ws, ".codex", "skills"), "ws-codex-only", "---\nname: ws-codex-only\ndescription: ws codex\n---\nbody", nil)

	// 全局五源：daemon > ~/.agents > ~/.claude > ~/.codex > custom
	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "global-verdor", "---\nname: global-verdor\ndescription: daemon\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".agents", "skills"), "eco-fallback", "---\nname: eco-fallback\ndescription: global agents\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".claude", "skills"), "eco-fallback", "---\nname: eco-fallback\ndescription: global claude\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".codex", "skills"), "eco-fallback", "---\nname: eco-fallback\ndescription: global codex\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".codex", "skills"), "codex-global", "---\nname: codex-global\ndescription: codex only\n---\nbody", nil)

	// 自定义目录：depth 1、depth 2 应被扫描，depth 3 超界应被跳过。
	helperWriteSkill(t, customDir, "custom-d1", "---\nname: custom-d1\ndescription: depth 1\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(customDir, "skills"), "custom-d2", "---\nname: custom-d2\ndescription: depth 2\n---\nbody", nil)
	helperWriteSkill(t, filepath.Join(customDir, "a", "b"), "custom-d3", "---\nname: custom-d3\ndescription: too deep\n---\nbody", nil)

	// 工作区感知插件技能。
	helperWriteSkill(t, wsPlugDir, "ws-plugin-skill", "---\nname: ws-plugin-skill\ndescription: from ws plugin\n---\nbody", nil)

	settings := contracts.ResolveMarketplaceSettings(nil)
	settings.CustomDiscoveryDirs = []string{customDir}

	reg := NewRegistry(Options{DaemonDir: daemonDir})
	reg.SetHomeDir(homeDir)
	reg.SetMarketplaceSettingsProvider(func(context.Context) contracts.ResolvedMarketplaceSettings {
		return settings
	})
	reg.SetWorkspacePluginSkillProvider(func(_ context.Context, workspaceRoot string) ([]PluginSkillSource, error) {
		if workspaceRoot == filepath.Clean(ws) {
			return []PluginSkillSource{{PluginID: "ws-plug", SkillsDir: wsPlugDir, OriginScope: contracts.OriginScopeWorkspace}}, nil
		}
		return nil, nil
	})

	list, err := reg.Discover(ctx, ws, "")
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}
	byName := make(map[string]contracts.SkillRecord, len(list))
	for _, r := range list {
		byName[r.Name] = r
	}

	// 验证工作区四生态优先级与 ShadowedEcosystems。
	wsShared := byName["ws-shared"]
	if wsShared.OriginEcosystem != contracts.OriginEcosystemVerdor || wsShared.ReadonlyExternal {
		t.Fatalf("expected ws-shared from verdor non-readonly, got %+v", wsShared)
	}
	wantShadow := []string{contracts.OriginEcosystemAgents, contracts.OriginEcosystemClaudeCode, contracts.OriginEcosystemCodex}
	if !reflect.DeepEqual(wsShared.ShadowedEcosystems, wantShadow) {
		t.Fatalf("ws-shared shadowed = %v, want %v", wsShared.ShadowedEcosystems, wantShadow)
	}
	if wsShared.SourceSHA256 == "" {
		t.Fatalf("expected non-empty SourceSHA256 on ws-shared")
	}

	// 验证工作区 .claude 与 .codex 外部技能元信息与 OriginKey。
	wsClaude := byName["ws-claude-only"]
	if wsClaude.OriginEcosystem != contracts.OriginEcosystemClaudeCode ||
		wsClaude.OriginScope != contracts.OriginScopeWorkspace ||
		!wsClaude.ReadonlyExternal ||
		wsClaude.OriginKey != "skill:workspace:claude_code:ws-claude-only" ||
		wsClaude.DiscoveryApprovalState != contracts.DiscoveryApprovalActive ||
		!wsClaude.Enabled {
		t.Fatalf("unexpected ws-claude-only: %+v", wsClaude)
	}
	if _, ok := byName["ws-codex-only"]; !ok {
		t.Fatalf("missing ws-codex-only")
	}

	// 验证全局五源与自定义目录 depth 限制。
	fb := byName["eco-fallback"]
	if fb.OriginEcosystem != contracts.OriginEcosystemAgents || fb.OriginKey != "skill:agents:eco-fallback" {
		t.Fatalf("expected eco-fallback from agents, got %+v", fb)
	}
	if !reflect.DeepEqual(fb.ShadowedEcosystems, []string{contracts.OriginEcosystemClaudeCode, contracts.OriginEcosystemCodex}) {
		t.Fatalf("unexpected eco-fallback shadowed: %v", fb.ShadowedEcosystems)
	}
	if d1, ok := byName["custom-d1"]; !ok || d1.OriginEcosystem != contracts.OriginEcosystemCustom {
		t.Fatalf("expected custom-d1 discovered, got %+v", d1)
	}
	if d2, ok := byName["custom-d2"]; !ok || d2.OriginEcosystem != contracts.OriginEcosystemCustom {
		t.Fatalf("expected custom-d2 discovered, got %+v", d2)
	}
	if _, leaked := byName["custom-d3"]; leaked {
		t.Fatalf("depth-3 custom skill must not be scanned")
	}
	if _, ok := byName["ws-plugin-skill"]; !ok {
		t.Fatalf("expected workspace plugin skill discovered")
	}

	// 关闭 .agents 生态后，eco-fallback 自动无损回落至 .claude。
	settings.Agents.Enabled = false
	list2, err := reg.Discover(ctx, ws, "")
	if err != nil {
		t.Fatalf("Discover after agents off failed: %v", err)
	}
	var fb2 contracts.SkillRecord
	for _, r := range list2 {
		if r.Name == "eco-fallback" {
			fb2 = r
		}
	}
	if fb2.OriginEcosystem != contracts.OriginEcosystemClaudeCode || fb2.Description != "global claude" {
		t.Fatalf("expected fallback to claude_code when agents off, got %+v", fb2)
	}
	if !reflect.DeepEqual(fb2.ShadowedEcosystems, []string{contracts.OriginEcosystemCodex}) {
		t.Fatalf("unexpected fallback shadowed: %v", fb2.ShadowedEcosystems)
	}

	// 关闭 AutoDiscoverWorkspace 后，工作区技能与工作区插件均不再暴露。
	settings.AutoDiscoverWorkspace = false
	list3, err := reg.Discover(ctx, ws, "")
	if err != nil {
		t.Fatalf("Discover with AutoDiscoverWorkspace=false failed: %v", err)
	}
	for _, r := range list3 {
		if r.Name == "ws-shared" || r.Name == "ws-claude-only" || r.Name == "ws-plugin-skill" {
			t.Fatalf("workspace skill %q leaked when AutoDiscoverWorkspace=false", r.Name)
		}
	}

	// 关闭全局总开关 PluginsEnabled=false 应返回空列表。
	settings.PluginsEnabled = false
	list4, err := reg.Discover(ctx, ws, "")
	if err != nil || len(list4) != 0 {
		t.Fatalf("expected empty list when PluginsEnabled=false, got len=%d err=%v", len(list4), err)
	}
}

func TestExternalDiscoveryApprovalStatesManualAllDisabledAndHashRevocation(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	ws := filepath.Join(tmp, "ws")
	homeDir := filepath.Join(tmp, "home")

	globalSkillDir := helperWriteSkill(t, filepath.Join(homeDir, ".claude", "skills"), "claude-doc",
		"---\nname: claude-doc\ndescription: v1\n---\nHello v1\n", nil)
	helperWriteSkill(t, filepath.Join(ws, ".codex", "skills"), "ws-doc",
		"---\nname: ws-doc\ndescription: ws v1\n---\nWorkspace v1\n", nil)

	store := newMemOverrideStore()
	settings := contracts.ResolveMarketplaceSettings(nil)
	settings.DiscoveryTrustMode = contracts.DiscoveryTrustModeManualAll

	reg := NewRegistry(Options{HomeDir: homeDir})
	reg.SetExternalOverrideStore(store)
	reg.SetMarketplaceSettingsProvider(func(context.Context) contracts.ResolvedMarketplaceSettings {
		return settings
	})

	findSkill := func(name string) contracts.SkillRecord {
		t.Helper()
		list, err := reg.Discover(ctx, ws, "")
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		for _, r := range list {
			if r.Name == name {
				return r
			}
		}
		t.Fatalf("skill %q not found", name)
		return contracts.SkillRecord{}
	}

	// 1. manual_all 下全局与工作区外部技能均落入 needs_approval（Enabled=false），且不可被会话开关绕过。
	gRec := findSkill("claude-doc")
	wRec := findSkill("ws-doc")
	if gRec.DiscoveryApprovalState != contracts.DiscoveryApprovalNeedsApproval || gRec.Enabled {
		t.Fatalf("expected claude-doc needs_approval under manual_all, got %+v", gRec)
	}
	if wRec.DiscoveryApprovalState != contracts.DiscoveryApprovalNeedsApproval || wRec.Enabled {
		t.Fatalf("expected ws-doc needs_approval under manual_all, got %+v", wRec)
	}
	if _, err := reg.UpdateSessionSkills(ctx, "sess-gate", "", ws, []string{"claude-doc"}, nil); err != nil {
		t.Fatalf("UpdateSessionSkills: %v", err)
	}
	if _, err := reg.ReadSkill(ctx, "sess-gate", "claude-doc", ""); !errors.Is(err, contracts.ErrPreconditionFailed) {
		t.Fatalf("session enabledOverride must not bypass needs_approval gate, got err=%v", err)
	}

	// 2. 以匹配 SourceSHA256 审批通过后生效为 active。
	_, _ = store.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   "",
		OriginKey:       gRec.OriginKey,
		CapabilityKind:  contracts.ExternalCapabilityKindSkill,
		OriginEcosystem: contracts.OriginEcosystemClaudeCode,
		SourceSHA256:    gRec.SourceSHA256,
		Approved:        true,
		Enabled:         true,
	})
	gApproved := findSkill("claude-doc")
	if gApproved.DiscoveryApprovalState != contracts.DiscoveryApprovalActive || !gApproved.Enabled {
		t.Fatalf("expected claude-doc active after matching hash approval, got %+v", gApproved)
	}

	// 3. 外部修改 SKILL.md 导致 SHA-256 变化，审批自动撤销回退至 needs_approval。
	if err := os.WriteFile(filepath.Join(globalSkillDir, "SKILL.md"), []byte("---\nname: claude-doc\ndescription: v2 tampered\n---\nChanged\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gTampered := findSkill("claude-doc")
	if gTampered.DiscoveryApprovalState != contracts.DiscoveryApprovalNeedsApproval || gTampered.Enabled {
		t.Fatalf("expected hash mismatch to revoke approval, got %+v", gTampered)
	}

	// 4. AutoUseGlobal=false 下未审批全局外部技能为 discovered（Enabled=false）。
	settings.DiscoveryTrustMode = contracts.DiscoveryTrustModeSafeAuto
	settings.AutoUseGlobal = false
	gDisc := findSkill("claude-doc")
	if gDisc.DiscoveryApprovalState != contracts.DiscoveryApprovalDiscovered || gDisc.Enabled {
		t.Fatalf("expected discovered when AutoUseGlobal=false, got %+v", gDisc)
	}

	// 5. disabled_by_user 在 safe_auto + AutoUseGlobal=true 下依然 fail-closed 且不改动磁盘文件。
	settings.AutoUseGlobal = true
	_, _ = store.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   "",
		OriginKey:       gDisc.OriginKey,
		CapabilityKind:  contracts.ExternalCapabilityKindSkill,
		OriginEcosystem: contracts.OriginEcosystemClaudeCode,
		Approved:        false,
		Enabled:         false,
	})
	gDisabled := findSkill("claude-doc")
	if gDisabled.DiscoveryApprovalState != contracts.DiscoveryApprovalDisabledByUser || gDisabled.Enabled {
		t.Fatalf("expected disabled_by_user fail-closed, got %+v", gDisabled)
	}
	if _, err := os.Stat(filepath.Join(globalSkillDir, "SKILL.md")); err != nil {
		t.Fatalf("disabled_by_user must not modify host skill file: %v", err)
	}
}

func TestProjectSessionSkillsPassthroughSuppressionAndNativeMountDedup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink projection check on unix")
	}
	ctx := context.Background()
	tmp := t.TempDir()
	daemonDir := filepath.Join(tmp, "daemon")
	homeDir := filepath.Join(tmp, "home")
	repo := filepath.Join(tmp, "repo")
	projDir := filepath.Join(tmp, "proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}

	helperWriteSkill(t, filepath.Join(daemonDir, "skills"), "verdor-skill", "---\nname: verdor-skill\n---\nV", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".claude", "skills"), "claude-skill", "---\nname: claude-skill\n---\nC", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".codex", "skills"), "codex-skill", "---\nname: codex-skill\n---\nX", nil)
	helperWriteSkill(t, filepath.Join(homeDir, ".agents", "skills"), "disabled-skill", "---\nname: disabled-skill\n---\nD", nil)
	helperWriteSkill(t, filepath.Join(repo, ".agents", "skills"), "native-repo-skill", "---\nname: native-repo-skill\n---\nN", nil)

	store := newMemOverrideStore()
	_, _ = store.UpsertExternalDiscoveryOverride(ctx, &contracts.ExternalDiscoveryOverride{
		WorkspaceRoot:   "",
		OriginKey:       "skill:agents:disabled-skill",
		CapabilityKind:  contracts.ExternalCapabilityKindSkill,
		OriginEcosystem: contracts.OriginEcosystemAgents,
		Enabled:         false,
	})

	reg := NewRegistry(Options{
		DaemonDir: daemonDir,
		HomeDir:   homeDir,
		MountProvider: func(_ context.Context, projectID string) ([]MountSource, error) {
			if projectID == "proj-1" {
				return []MountSource{{RepoID: "r1", RootPath: repo, Status: contracts.MountStatusActive}}, nil
			}
			return nil, nil
		},
	})
	reg.SetExternalOverrideStore(store)
	reg.SetSessionSuppressedEcosystemProvider(func(_ context.Context, sessionID string) string {
		if sessionID == "sess-claude-passthrough" {
			return contracts.OriginEcosystemClaudeCode
		}
		return ""
	})

	// 1. passthrough 模式下同生态 claude_code 技能被抑制，跨生态 codex/verdor 保留，disabled_by_user 跳过。
	active, err := reg.ProjectSessionSkills(ctx, "sess-claude-passthrough", "proj-1", projDir)
	if err != nil {
		t.Fatalf("ProjectSessionSkills failed: %v", err)
	}
	gotNames := make(map[string]bool, len(active))
	for _, s := range active {
		gotNames[s.Name] = true
	}
	if gotNames["claude-skill"] {
		t.Fatalf("expected claude-skill suppressed for claude_code passthrough session")
	}
	if gotNames["disabled-skill"] {
		t.Fatalf("expected disabled_by_user skill excluded from projection")
	}
	if !gotNames["verdor-skill"] || !gotNames["codex-skill"] || !gotNames["native-repo-skill"] {
		t.Fatalf("expected verdor/codex/native skills preserved, got %v", gotNames)
	}
	if _, err := os.Lstat(filepath.Join(projDir, ".agents", "skills", "claude-skill")); !os.IsNotExist(err) {
		t.Fatalf("suppressed claude-skill must not be symlinked into projection dir")
	}
	if _, err := os.Lstat(filepath.Join(projDir, ".agents", "skills", "codex-skill")); err != nil {
		t.Fatalf("cross-ecosystem codex-skill should be projected: %v", err)
	}

	// 2. 单仓直挂去重：当 projectionDir 本身就是 repo（.agents/skills/native-repo-skill 已为实体目录）时，不报错也不制造重复软链。
	if _, err := reg.ProjectSessionSkills(ctx, "sess-native-dedup", "proj-1", repo); err != nil {
		t.Fatalf("ProjectSessionSkills native mount dedup failed: %v", err)
	}
	info, err := os.Lstat(filepath.Join(repo, ".agents", "skills", "native-repo-skill"))
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		t.Fatalf("expected native-repo-skill to remain original real dir, info=%v err=%v", info, err)
	}
}
