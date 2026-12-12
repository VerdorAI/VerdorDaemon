package daemon

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type namingManager struct {
	contracts.ProjectManager
	applied int
}

func (m *namingManager) SuggestRepoName(context.Context, string) (string, uint64, error) {
	return "Candidate", 7, nil
}
func (m *namingManager) ApplyRepoName(_ context.Context, id string, rev uint64, name string) (*contracts.RegisteredRepoRecord, error) {
	m.applied++
	return &contracts.RegisteredRepoRecord{RepoID: id, DisplayName: name, Revision: rev + 1}, nil
}
func TestProjectNamingRPC(t *testing.T) {
	pm := &namingManager{}
	s := NewProjectServer(pm, nil, nil)
	suggestion, err := s.SuggestRepoName(t.Context(), &corev1.SuggestRepoNameRequest{RepoId: "repo"})
	if err != nil || suggestion.Revision != 7 || suggestion.SuggestedName != "Candidate" || pm.applied != 0 {
		t.Fatalf("suggest: %v %v", suggestion, err)
	}
	req := &corev1.ApplyRepoNameRequest{RepoId: "repo", ExpectedRevision: 7, DisplayName: "Edited", ProposalId: "unverified"}
	if _, err := s.ApplyRepoName(t.Context(), req); status.Code(err) != codes.FailedPrecondition || pm.applied != 0 {
		t.Fatalf("unverified proposal: %v", err)
	}
	req.ProposalId = ""
	result, err := s.ApplyRepoName(t.Context(), req)
	if err != nil || result.Repo.Revision != 8 || result.Repo.DisplayName != "Edited" || pm.applied != 1 {
		t.Fatalf("apply: %v %v", result, err)
	}
}
func TestRepoDescriptionNotice(t *testing.T) {
	bus := NewNoticeBus("epoch", 0)
	defer bus.Close()
	bus.PublishRepoDescription("repo", true)
	if len(bus.history) != 1 {
		t.Fatal("missing notice")
	}
	n := bus.history[0].GetRepoDescription()
	if n.GetRepoId() != "repo" || !n.GetUpdated() {
		t.Fatalf("notice: %v", n)
	}
}
