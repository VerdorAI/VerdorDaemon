package workspace_test

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
)

type stubWorkspaceSkillRegistry struct {
	discovered     []contracts.SkillRecord
	projectedCalls int
	lastEnabled    []string
	lastDisabled   []string
}

func (s *stubWorkspaceSkillRegistry) Discover(_ context.Context, _, _ string) ([]contracts.SkillRecord, error) {
	return append([]contracts.SkillRecord(nil), s.discovered...), nil
}

func (s *stubWorkspaceSkillRegistry) ResolveSessionSkills(_ context.Context, _, _, _ string) ([]contracts.SkillRecord, error) {
	return append([]contracts.SkillRecord(nil), s.discovered...), nil
}

func (s *stubWorkspaceSkillRegistry) UpdateSessionSkills(_ context.Context, _, _, _ string, enabled, disabled []string) ([]contracts.SkillRecord, error) {
	s.lastEnabled = append([]string(nil), enabled...)
	s.lastDisabled = append([]string(nil), disabled...)
	var out []contracts.SkillRecord
	for _, r := range s.discovered {
		for _, e := range enabled {
			if r.Name == e {
				r.Enabled = true
				out = append(out, r)
			}
		}
	}
	return out, nil
}

func (s *stubWorkspaceSkillRegistry) ProjectSessionSkills(_ context.Context, _, _, _ string) ([]contracts.SkillRecord, error) {
	s.projectedCalls++
	return nil, nil
}

func (s *stubWorkspaceSkillRegistry) CleanupSessionSkills(context.Context, string, string) error {
	return nil
}

func (s *stubWorkspaceSkillRegistry) ReadSkill(context.Context, string, string, string) (*contracts.SkillReadResult, error) {
	return nil, contracts.ErrNotFound
}

func (s *stubWorkspaceSkillRegistry) ConsumeSessionDelta(context.Context, string) (*contracts.SessionSkillDelta, error) {
	return nil, nil
}

func (s *stubWorkspaceSkillRegistry) InvalidateProject(string) {}

func TestWorkspaceServiceHandlerDynamicSkillsRPC(t *testing.T) {
	mgr := workspace.NewManager()
	handler := workspace.NewWorkspaceServiceHandler(mgr, nil)
	reg := &stubWorkspaceSkillRegistry{
		discovered: []contracts.SkillRecord{
			{Name: "go-doc", Description: "GoDoc 规范", Scope: contracts.SkillScopeProject, OriginPath: "/p/go-doc/SKILL.md", Enabled: true, HasReferences: true},
			{Name: "rust-doc", Description: "Rustdoc 规范", Scope: contracts.SkillScopeUser, OriginPath: "/u/rust-doc/SKILL.md", Enabled: false},
		},
	}
	handler.SetSkillRegistry(reg)
	handler.SetSessionSkillContextResolver(func(_ context.Context, sessionID string) (string, string, string, error) {
		if sessionID != "sess-ws-1" {
			return "", "", "", contracts.ErrNotFound
		}
		return "proj-1", "/repo", "/daemon/p/hash1", nil
	})

	// 1. 按 session_id 列出技能。
	listResp, err := handler.ListSkills(context.Background(), &corev1.ListSkillsRequest{SessionId: "sess-ws-1"})
	if err != nil {
		t.Fatalf("ListSkills(session_id): %v", err)
	}
	if len(listResp.GetSkills()) != 2 || !listResp.GetSkills()[0].GetHasReferences() {
		t.Fatalf("unexpected ListSkills(session_id) response: %+v", listResp.GetSkills())
	}

	// 1.1 按 session_id + 虚拟项目投影目录（projectionDir）作为 workspace_root 仍应匹配放行。
	projDirResp, err := handler.ListSkills(context.Background(), &corev1.ListSkillsRequest{
		SessionId:     "sess-ws-1",
		WorkspaceRoot: "/daemon/p/hash1",
	})
	if err != nil {
		t.Fatalf("ListSkills(session_id + projectionDir): %v", err)
	}
	if len(projDirResp.GetSkills()) != 2 {
		t.Fatalf("unexpected ListSkills(session_id + projectionDir) response: %+v", projDirResp.GetSkills())
	}

	// 1.2 矛盾的 workspace_root 仍须拒绝。
	if _, err := handler.ListSkills(context.Background(), &corev1.ListSkillsRequest{
		SessionId:     "sess-ws-1",
		WorkspaceRoot: "/unrelated/repo",
	}); err == nil {
		t.Fatalf("expected error for mismatched workspace_root, got nil")
	}

	// 2. 按 project_id 列出技能。
	projResp, err := handler.ListSkills(context.Background(), &corev1.ListSkillsRequest{ProjectId: "proj-1"})
	if err != nil {
		t.Fatalf("ListSkills(project_id): %v", err)
	}
	if len(projResp.GetSkills()) != 2 {
		t.Fatalf("unexpected ListSkills(project_id) response: %+v", projResp.GetSkills())
	}

	// 3. UpdateSessionSkills 同步触发通道 A 投射。
	updResp, err := handler.UpdateSessionSkills(context.Background(), &corev1.UpdateSessionSkillsRequest{
		SessionId:          "sess-ws-1",
		EnabledSkillNames:  []string{"rust-doc"},
		DisabledSkillNames: []string{"go-doc"},
	})
	if err != nil {
		t.Fatalf("UpdateSessionSkills: %v", err)
	}
	if len(updResp.GetActiveSkills()) != 1 || updResp.GetActiveSkills()[0].GetName() != "rust-doc" {
		t.Fatalf("unexpected active skills: %+v", updResp.GetActiveSkills())
	}
	if reg.projectedCalls != 1 {
		t.Fatalf("expected ProjectSessionSkills to be called once, got %d", reg.projectedCalls)
	}
}
