package workspace_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

func TestScanLocalSkillsDiscoversWorkspaceClaudeAndCodex(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	wsRoot := filepath.Join(tmp, "ws")
	outside := filepath.Join(tmp, "outside")
	for _, d := range []string{homeDir, wsRoot, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// 1. <ws>/.agents/skills/managed-ws（工作区已托管）
	writeSkillTestFile(t, filepath.Join(wsRoot, ".agents", "skills", "managed-ws", "SKILL.md"),
		"---\nname: Managed Workspace Skill\ndescription: managed\n---\nBody\n")

	// 2. <ws>/.claude/skills/managed-ws（与已托管同 slug，应去重并保持 already_managed=true）
	writeSkillTestFile(t, filepath.Join(wsRoot, ".claude", "skills", "managed-ws", "SKILL.md"),
		"---\nname: Duplicate Workspace Claude\ndescription: duplicate\n---\nBody\n")

	// 3. <ws>/.claude/skills/ws-claude-only（工作区 Claude 技能，且与 ~/.claude 同名时优先工作区）
	writeSkillTestFile(t, filepath.Join(wsRoot, ".claude", "skills", "ws-claude-only", "SKILL.md"),
		"---\nname: Workspace Claude Skill\ndescription: From workspace claude\n---\nBody\n")
	writeSkillTestFile(t, filepath.Join(homeDir, ".claude", "skills", "ws-claude-only", "SKILL.md"),
		"---\nname: Global Claude Copy\ndescription: From home claude\n---\nBody\n")

	// 4. <ws>/.codex/skills/ws-codex-only（工作区 Codex 技能，带 references）
	writeSkillTestFile(t, filepath.Join(wsRoot, ".codex", "skills", "ws-codex-only", "SKILL.md"),
		"---\nname: Workspace Codex Skill\ndescription: From workspace codex\n---\nBody\n")
	writeSkillTestFile(t, filepath.Join(wsRoot, ".codex", "skills", "ws-codex-only", "references", "guide.md"), "# Guide\n")

	// 5. Unix 软链逃逸防线：<ws>/.claude/skills 与 <ws>/.codex/skills 内的软链必须被安全跳过。
	if runtime.GOOS != "windows" {
		writeSkillTestFile(t, filepath.Join(outside, "evil-skill", "SKILL.md"), "---\nname: evil\n---\nBody\n")
		if err := os.Symlink(filepath.Join(outside, "evil-skill"), filepath.Join(wsRoot, ".claude", "skills", "sym-claude")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Join(outside, "evil-skill"), filepath.Join(wsRoot, ".codex", "skills", "sym-codex")); err != nil {
			t.Fatal(err)
		}
	}

	mgr := workspace.NewManager(workspace.WithHomeDir(homeDir))
	handler := workspace.NewWorkspaceServiceHandler(mgr, nil)
	resp, err := handler.ScanLocalSkills(ctx, &corev1.ScanLocalSkillsRequest{WorkspaceRoot: wsRoot})
	if err != nil {
		t.Fatalf("ScanLocalSkills failed: %v", err)
	}

	bySlug := make(map[string]*corev1.LocalSkillCandidate, len(resp.GetCandidates()))
	for _, c := range resp.GetCandidates() {
		bySlug[c.GetSlug()] = c
	}

	if len(bySlug) != 3 {
		t.Fatalf("expected 3 valid candidates, got %d: %+v", len(bySlug), resp.GetCandidates())
	}

	resolvedWS, _ := filepath.EvalSymlinks(wsRoot)

	cManaged := bySlug["managed-ws"]
	if cManaged == nil || cManaged.GetSourceOrigin() != "workspace" || !cManaged.GetAlreadyManaged() {
		t.Fatalf("unexpected managed-ws candidate: %+v", cManaged)
	}

	cClaude := bySlug["ws-claude-only"]
	wantClaudePath := filepath.Join(resolvedWS, ".claude", "skills", "ws-claude-only")
	if cClaude == nil || cClaude.GetSourceOrigin() != "claude" || cClaude.GetAlreadyManaged() ||
		cClaude.GetName() != "Workspace Claude Skill" || cClaude.GetSourcePath() != wantClaudePath {
		t.Fatalf("unexpected ws-claude-only candidate: %+v (want path %s)", cClaude, wantClaudePath)
	}

	cCodex := bySlug["ws-codex-only"]
	wantCodexPath := filepath.Join(resolvedWS, ".codex", "skills", "ws-codex-only")
	if cCodex == nil || cCodex.GetSourceOrigin() != "codex" || cCodex.GetAlreadyManaged() ||
		!cCodex.GetHasReferences() || cCodex.GetSourcePath() != wantCodexPath {
		t.Fatalf("unexpected ws-codex-only candidate: %+v (want path %s)", cCodex, wantCodexPath)
	}
}
