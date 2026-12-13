package daemon

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubInvalidateRegistry struct {
	contracts.SkillRegistry
	invalidateCalls int
}

func (s *stubInvalidateRegistry) InvalidateProject(string) {
	s.invalidateCalls++
}

func TestWorkspaceServerScanAndImportSkillRPC(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	wsRoot := filepath.Join(tmp, "ws")
	if err := os.MkdirAll(wsRoot, 0o755); err != nil {
		t.Fatal(err)
	}

	claudeSkillDir := filepath.Join(homeDir, ".claude", "skills", "review-helper")
	if err := os.MkdirAll(filepath.Join(claudeSkillDir, "references"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(claudeSkillDir, "SKILL.md"), []byte("---\nname: Review Helper\ndescription: Helps review PRs\n---\nBody\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(claudeSkillDir, "references", "rules.md"), []byte("# Rules\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	wsMgr := workspace.NewManager(workspace.WithHomeDir(homeDir))
	srv := NewWorkspaceServer(wsMgr, nil)
	stubReg := &stubInvalidateRegistry{}
	srv.SetSkillRegistry(stubReg)

	// 1. ScanLocalSkills 发现未托管技能。
	scanResp, err := srv.ScanLocalSkills(ctx, &corev1.ScanLocalSkillsRequest{WorkspaceRoot: wsRoot})
	if err != nil {
		t.Fatalf("ScanLocalSkills: %v", err)
	}
	if len(scanResp.GetCandidates()) != 1 || scanResp.GetCandidates()[0].GetAlreadyManaged() {
		t.Fatalf("expected 1 unmanaged candidate, got %+v", scanResp.GetCandidates())
	}

	// 2. ImportSkill 导入到工作区并触发 SkillRegistry 缓存失效。
	impResp, err := srv.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:    "local",
		SourceUri:     scanResp.GetCandidates()[0].GetSourcePath(),
		TargetScope:   "workspace",
		WorkspaceRoot: wsRoot,
		Slug:          "review-helper",
	})
	if err != nil {
		t.Fatalf("ImportSkill: %v", err)
	}
	if impResp.GetSkill().GetName() != "Review Helper" || stubReg.invalidateCalls != 1 {
		t.Fatalf("unexpected ImportSkill result=%+v invalidateCalls=%d", impResp, stubReg.invalidateCalls)
	}

	// 3. 再次扫描应标为 already_managed=true。
	scanResp2, err := srv.ScanLocalSkills(ctx, &corev1.ScanLocalSkillsRequest{WorkspaceRoot: wsRoot})
	if err != nil {
		t.Fatalf("ScanLocalSkills(after import): %v", err)
	}
	if len(scanResp2.GetCandidates()) != 1 || !scanResp2.GetCandidates()[0].GetAlreadyManaged() {
		t.Fatalf("expected candidate marked already_managed=true after import, got %+v", scanResp2.GetCandidates())
	}

	// 4. 重复导入（overwrite=false）经 mapDomainError 返回 codes.AlreadyExists。
	_, err = srv.ImportSkill(ctx, &corev1.ImportSkillRequest{
		SourceKind:    "local",
		SourceUri:     claudeSkillDir,
		TargetScope:   "workspace",
		WorkspaceRoot: wsRoot,
		Slug:          "review-helper",
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected codes.AlreadyExists, got %v", err)
	}

	// 5. 未注入 workspace 时返回 codes.Unimplemented。
	emptySrv := NewWorkspaceServer(nil, nil)
	if _, err := emptySrv.ScanLocalSkills(ctx, &corev1.ScanLocalSkillsRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for nil workspace ScanLocalSkills, got %v", err)
	}
	if _, err := emptySrv.ImportSkill(ctx, &corev1.ImportSkillRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected codes.Unimplemented for nil workspace ImportSkill, got %v", err)
	}
}
