package daemon

import (
	"context"
	"fmt"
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

type descriptionManager struct {
	contracts.ProjectManager
	desc    string
	rev     uint64
	err     error
	lastID  string
	applied int
}

func (m *descriptionManager) SuggestRepoDescription(_ context.Context, id string) (string, uint64, error) {
	m.lastID = id
	if m.err != nil {
		return "", 0, m.err
	}
	return m.desc, m.rev, nil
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

func TestSuggestRepoDescriptionRPC(t *testing.T) {
	// 1. 未实现 RepoDescriptionSuggester 时返回 Unimplemented。
	unimpl := NewProjectServer(&namingManager{}, nil, nil)
	if _, err := unimpl.SuggestRepoDescription(t.Context(), &corev1.SuggestRepoDescriptionRequest{RepoId: "repo-1"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Unimplemented, got %v", err)
	}

	// 2. 空请求或空 repo_id 返回 InvalidArgument。
	dm := &descriptionManager{desc: "本地 AI 编排守护进程", rev: 5}
	srv := NewProjectServer(dm, nil, nil)
	if _, err := srv.SuggestRepoDescription(t.Context(), nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil req, got %v", err)
	}
	if _, err := srv.SuggestRepoDescription(t.Context(), &corev1.SuggestRepoDescriptionRequest{RepoId: "   "}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for blank repo_id, got %v", err)
	}

	// 3. 正常返回只读草稿与读取版本。
	resp, err := srv.SuggestRepoDescription(t.Context(), &corev1.SuggestRepoDescriptionRequest{RepoId: " repo-1 "})
	if err != nil || resp.GetSuggestedDescription() != "本地 AI 编排守护进程" || resp.GetRevision() != 5 || dm.lastID != "repo-1" || dm.applied != 0 {
		t.Fatalf("SuggestRepoDescription: resp=%+v lastID=%q err=%v", resp, dm.lastID, err)
	}

	// 4. 前置条件错误正确映射为 FailedPrecondition。
	dm.err = fmt.Errorf("%w: 未找到可用于总结的 README 或项目说明，请手动填写", contracts.ErrPreconditionFailed)
	if _, err := srv.SuggestRepoDescription(t.Context(), &corev1.SuggestRepoDescriptionRequest{RepoId: "repo-1"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %v", err)
	}
}
