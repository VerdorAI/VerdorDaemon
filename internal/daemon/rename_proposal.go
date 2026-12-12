package daemon

import (
	"context"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/google/uuid"
)

// WithRepoRenameProposals 只向顶层 Bamboo 会话授予提案能力，不开放直接改名工具。
func WithRepoRenameProposals(r *platformai.Runner) PoolOption {
	return func(p *DaemonCorePool) {
		p.renames.runner = r
		p.renames.pending = make(map[string]renameProposal)
	}
}

type repoRenameProposals struct {
	runner  *platformai.Runner
	mu      sync.Mutex
	pending map[string]renameProposal
}

type renameProposal struct {
	sessionID, repoID, mountID string
	revision                   uint64
	expires                    time.Time
	grant                      *platformai.Assistance
}

func (p *DaemonCorePool) activeRenameMount(ctx context.Context, sessionID, repoID string) (string, error) {
	session, err := p.store.GetSession(ctx, sessionID)
	if err != nil || session == nil || session.HarnessKind != corev1.HarnessKind_HARNESS_KIND_BAMBOO ||
		session.ParentSessionID != "" || session.SubSessionDepth != 0 || session.ProjectID == "" {
		return "", contracts.ErrPreconditionFailed
	}
	mounts, err := p.store.ListProjectMounts(ctx, session.ProjectID, false)
	if err != nil {
		return "", err
	}
	for _, m := range mounts {
		if m != nil && m.RepoID == repoID && m.Status == contracts.MountStatusActive && m.MountID != "" {
			return m.MountID, nil
		}
	}
	return "", contracts.ErrPreconditionFailed
}

func (p *DaemonCorePool) repoRenameTool(sessionID, parentID string, kind corev1.HarnessKind) func(context.Context, string, string) error {
	if kind != corev1.HarnessKind_HARNESS_KIND_BAMBOO || parentID != "" || p.renames.runner == nil || p.store == nil {
		return nil
	}
	return func(ctx context.Context, repoID, candidate string) error {
		grant, err := p.renames.runner.PrepareProjectRename(ctx)
		if err != nil {
			return err
		}
		mountID, err := p.activeRenameMount(ctx, sessionID, repoID)
		if err != nil {
			return err
		}
		repo, err := p.store.GetRegisteredRepo(ctx, repoID)
		if err != nil || repo == nil || repo.Revision == 0 {
			return contracts.ErrPreconditionFailed
		}
		if candidate == "" {
			candidate, err = grant.SuggestProjectName(ctx, repo.DisplayName, repo.Tags, repo.Description)
			if err != nil {
				return err
			}
		}
		if candidate == "" || utf8.RuneCountInString(candidate) > 48 || strings.ContainsAny(candidate, "/\\") || strings.ContainsFunc(candidate, unicode.IsControl) {
			return contracts.ErrInvalidArgument
		}
		if current, err := p.activeRenameMount(ctx, sessionID, repoID); err != nil || current != mountID || !grant.Valid(ctx) {
			return contracts.ErrPreconditionFailed
		}
		now := time.Now()
		id := uuid.NewString()
		expires := now.Add(5 * time.Minute)
		p.renames.mu.Lock()
		// 同一会话只保留最新提案；历史通知不能使旧提案重新生效。
		for key, old := range p.renames.pending {
			if old.sessionID == sessionID || !old.expires.After(now) {
				delete(p.renames.pending, key)
			}
		}
		p.renames.pending[id] = renameProposal{sessionID: sessionID, repoID: repoID, mountID: mountID, revision: repo.Revision, expires: expires, grant: grant}
		p.renames.mu.Unlock()
		if p.noticeBus.Publish(&corev1.RepoRenameProposalNotice{SessionId: sessionID, RepoId: repoID, ProposalId: id, Revision: repo.Revision, CurrentName: repo.DisplayName, SuggestedName: candidate, ExpiresUnixMs: expires.UnixMilli()}) == nil {
			return contracts.ErrPreconditionFailed
		}
		return nil
	}
}

// consumeRenameProposal 仅由用户侧 ApplyRepoName 调用。原子取走凭证后重查授权、会话和挂载。
func (p *DaemonCorePool) consumeRenameProposal(ctx context.Context, req *corev1.ApplyRepoNameRequest) error {
	if p == nil || p.store == nil {
		return contracts.ErrPreconditionFailed
	}
	p.renames.mu.Lock()
	proposal, ok := p.renames.pending[req.GetProposalId()]
	delete(p.renames.pending, req.GetProposalId())
	p.renames.mu.Unlock()
	if !ok || proposal.repoID != req.GetRepoId() || proposal.revision != req.GetExpectedRevision() || !proposal.expires.After(time.Now()) || !proposal.grant.Valid(ctx) {
		return contracts.ErrPreconditionFailed
	}
	mountID, err := p.activeRenameMount(ctx, proposal.sessionID, proposal.repoID)
	if err != nil || mountID != proposal.mountID {
		return contracts.ErrPreconditionFailed
	}
	return nil
}
