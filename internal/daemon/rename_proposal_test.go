package daemon

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/config"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
)

func TestBambooRenameProposalIsBoundToLiveMountAndSingleUse(t *testing.T) {
	ctx := context.Background()
	cfg, err := config.NewManager(config.WithHomeDir(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.UpsertModelProvider(ctx, "local", contracts.ModelProviderConfig{API: config.APIOpenAICompletions, BaseURL: "http://127.0.0.1:1/v1", AuthOptional: true, Models: []contracts.ModelEntryConfig{{ID: "mini"}}}); err != nil {
		t.Fatal(err)
	}
	setEnabled := func(enabled bool) {
		t.Helper()
		_, err := cfg.UpdateSettings(ctx, contracts.SettingsPatch{BambooCapabilities: &contracts.BambooCapabilitiesConfig{Enabled: true, ProviderID: "local", ModelID: "mini", Features: map[string]bool{"project_rename": enabled}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	setEnabled(true)
	kind := corev1.HarnessKind_HARNESS_KIND_BAMBOO
	store := newMemStore()
	if err := store.CreateSession(ctx, &contracts.SessionRecord{SessionID: "chat", ProjectID: "project", HarnessKind: kind}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateRegisteredRepo(ctx, &contracts.RegisteredRepoRecord{RepoID: "repo", Revision: 3, DisplayName: "原名"}); err != nil {
		t.Fatal(err)
	}
	if err := store.CreateProjectMount(ctx, &contracts.ProjectMountRecord{ProjectID: "project", RepoID: "repo", MountID: "mount", Status: contracts.MountStatusActive}, nil); err != nil {
		t.Fatal(err)
	}
	pool := NewDaemonCorePool(CorePoolConfig{Store: store, Config: cfg}, WithRepoRenameProposals(platformai.NewRunner(cfg)))
	defer pool.Close(ctx)
	if pool.repoRenameTool("chat", "parent", kind) != nil || pool.repoRenameTool("chat", "", corev1.HarnessKind_HARNESS_KIND_PI) != nil {
		t.Fatal("exposed private tool outside primary Bamboo session")
	}
	propose := pool.repoRenameTool("chat", "", kind)
	if err := propose(ctx, "other", "越界"); err == nil {
		t.Fatal("allowed unmounted repo")
	}
	makeRequest := func() *corev1.ApplyRepoNameRequest {
		t.Helper()
		if err := propose(ctx, "repo", "候选名"); err != nil {
			t.Fatal(err)
		}
		pool.noticeBus.mu.Lock()
		defer pool.noticeBus.mu.Unlock()
		history := pool.noticeBus.history
		proposal := history[len(history)-1].GetRepoRenameProposal()
		if proposal.GetCurrentName() != "原名" || proposal.GetSuggestedName() != "候选名" || proposal.GetProposalId() == "" {
			t.Fatal("missing proposal")
		}
		return &corev1.ApplyRepoNameRequest{RepoId: "repo", DisplayName: "用户修改后的名称", ExpectedRevision: 3, ProposalId: proposal.ProposalId}
	}
	req := makeRequest()
	if err := pool.consumeRenameProposal(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := pool.consumeRenameProposal(ctx, req); err == nil {
		t.Fatal("accepted replay")
	}
	req = makeRequest()
	setEnabled(false)
	if err := pool.consumeRenameProposal(ctx, req); err == nil {
		t.Fatal("accepted revoked grant")
	}
	setEnabled(true)
	req = makeRequest()
	if err := store.UpdateProjectMountStatus(ctx, "mount", contracts.MountStatusDetached); err != nil {
		t.Fatal(err)
	}
	if err := pool.consumeRenameProposal(ctx, req); err == nil {
		t.Fatal("accepted proposal after detach")
	}
}
