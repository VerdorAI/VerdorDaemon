package plugins_test

import (
	"context"
	"strings"
	"sync"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
)

// stubConformanceDomains 为 28 项开放 Ability 与 60 个宿主回调 RPC 合规测试提供脱敏领域后端（含 PluginGitHistoryReader）。
type stubConformanceDomains struct{}

var _ plugin.PluginGitHistoryReader = (*stubConformanceDomains)(nil)

func (s *stubConformanceDomains) ResolveInvocationScope(_ context.Context, _, sessionID string, _ []string) (plugin.InvocationScope, error) {
	return plugin.InvocationScope{
		ProjectID:       "proj-1",
		BoundSessionID:  strings.TrimSpace(sessionID),
		AllowedMountIDs: []string{"m-1"},
	}, nil
}

func (s *stubConformanceDomains) GetSessionContext(_ context.Context, projectID, sessionID string) (*pluginv1.PluginSessionContext, error) {
	return &pluginv1.PluginSessionContext{SessionId: sessionID, ProjectId: projectID, Title: "Conformance Session"}, nil
}
func (s *stubConformanceDomains) GetSessionRuntimeState(_ context.Context, _, sessionID string) (*pluginv1.PluginSessionRuntimeState, error) {
	return &pluginv1.PluginSessionRuntimeState{SessionId: sessionID, Phase: "idle"}, nil
}
func (s *stubConformanceDomains) ListScopedSessions(_ context.Context, _ string, _ bool, _ uint32, _ string) ([]*pluginv1.PluginSessionSummary, string, error) {
	return nil, "", nil
}
func (s *stubConformanceDomains) GetSessionRecap(_ context.Context, _, _ string) (*pluginv1.PluginSessionRecap, bool, error) {
	return nil, false, nil
}
func (s *stubConformanceDomains) ListSessionCommands(_ context.Context, _, _ string) ([]*pluginv1.PluginVisibleCommand, error) {
	return nil, nil
}
func (s *stubConformanceDomains) ListSubSessions(_ context.Context, _, _ string, _ uint32) ([]*pluginv1.PluginSubSessionSummary, error) {
	return nil, nil
}
func (s *stubConformanceDomains) GetProjectTopology(_ context.Context, projectID string) (*pluginv1.PluginProjectTopology, error) {
	return &pluginv1.PluginProjectTopology{
		ProjectId: projectID,
		Mounts:    []*pluginv1.PluginProjectMount{{MountId: "m-1", MountAlias: "verdor", Status: "attached", ActiveBranch: "feat/42-plugins"}},
	}, nil
}
func (s *stubConformanceDomains) ListWorkspaceDirectory(_ context.Context, _, mountID, rel string, _ uint32, _ string) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	return &pluginv1.ListWorkspaceDirectoryResponse{MountId: mountID, RelativePath: rel}, nil
}
func (s *stubConformanceDomains) ReadWorkspaceFile(_ context.Context, _, mountID, rel string, _, _, _ uint32) (*pluginv1.ReadWorkspaceFileResponse, error) {
	return &pluginv1.ReadWorkspaceFileResponse{MountId: mountID, RelativePath: rel, Content: "old content", Sha256: "sha-old"}, nil
}
func (s *stubConformanceDomains) CompleteWorkspaceMention(_ context.Context, _, _, _ string, _ uint32) ([]*pluginv1.PluginWorkspaceMentionCandidate, error) {
	return nil, nil
}
func (s *stubConformanceDomains) GetGitSummary(_ context.Context, _, mountID string) (*pluginv1.PluginGitSummary, error) {
	return &pluginv1.PluginGitSummary{
		MountId:    mountID,
		MountAlias: "verdor",
		IsGitRepo:  true,
		Branch:     "feat/42-plugins",
		HeadSha:    "951e094",
		RemoteHost: "github.com",
		RemoteSlug: "VerdorAI/VerdorDaemon",
		ChangedFiles: []*pluginv1.PluginGitChangedFile{
			{RelativePath: "plugins/registry.go", Status: "M"},
		},
	}, nil
}
func (s *stubConformanceDomains) GetWorkspaceFileDiff(_ context.Context, _, mountID, rel string, _ bool, _, _ uint32) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	return &pluginv1.GetWorkspaceFileDiffResponse{MountId: mountID, RelativePath: rel, UnifiedDiff: "+hello", Additions: 1}, nil
}
func (s *stubConformanceDomains) ListWorktreeTopology(_ context.Context, _, _ string) ([]*pluginv1.PluginWorktreeEntry, error) {
	return []*pluginv1.PluginWorktreeEntry{{WorktreeAlias: "main", Branch: "feat/42-plugins", IsMain: true, IsCurrent: true}}, nil
}
func (s *stubConformanceDomains) ListGitCommits(_ context.Context, _, mountID, _, _, _ string, _ uint32) (*pluginv1.ListGitCommitsResponse, error) {
	return &pluginv1.ListGitCommitsResponse{
		MountId: mountID,
		Commits: []*pluginv1.PluginGitCommitSummary{{
			Hash: "951e094abcdef", ShortHash: "951e094", Subject: "feat(plugins): open rside v2",
			AuthorName: "xiao_lfeng", AuthorTimeUnix: 1700000000, IsHead: true, Unpushed: true, Additions: 42, Deletions: 3,
		}},
	}, nil
}
func (s *stubConformanceDomains) GetGitCommitDetail(_ context.Context, _, mountID, _ string) (*pluginv1.GetGitCommitDetailResponse, error) {
	return &pluginv1.GetGitCommitDetailResponse{
		MountId: mountID,
		Body:    "commit details",
		Commit: &pluginv1.PluginGitCommitSummary{
			Hash: "951e094abcdef", ShortHash: "951e094", Subject: "feat(plugins): open rside v2",
			AuthorName: "xiao_lfeng", Additions: 42, Deletions: 3, Unpushed: true,
		},
		Files: []*pluginv1.PluginGitCommitFileChange{{
			RelativePath: "plugins/registry.go", Status: "M", Additions: 42, Deletions: 3,
		}},
	}, nil
}
func (s *stubConformanceDomains) GetGitCommitFileDiff(_ context.Context, _, mountID, sha, rel string, _, _ uint32) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	return &pluginv1.GetGitCommitFileDiffResponse{
		MountId:      mountID,
		CommitSha:    sha,
		RelativePath: rel,
		Additions:    42,
		Deletions:    3,
		UnifiedDiff:  "diff --git a/" + rel + " b/" + rel + "\n--- a/" + rel + "\n+++ b/" + rel + "\n@@ -1 +1,2 @@\n package plugins\n+// v2\n",
	}, nil
}
func (s *stubConformanceDomains) CompareGitRefs(_ context.Context, _, mountID, baseRef, headRef string, _ uint32) (*pluginv1.CompareGitRefsResponse, error) {
	return &pluginv1.CompareGitRefsResponse{
		MountId:    mountID,
		BaseRef:    baseRef,
		HeadRef:    headRef,
		AheadCount: 1,
		Commits: []*pluginv1.PluginGitCommitSummary{{
			Hash: "951e094abcdef", ShortHash: "951e094", Subject: "feat(plugins): open rside v2", AuthorName: "xiao_lfeng",
		}},
		Files: []*pluginv1.PluginGitCommitFileChange{{
			RelativePath: "plugins/registry.go", Status: "M", Additions: 42, Deletions: 3,
		}},
	}, nil
}
func (s *stubConformanceDomains) GetUsageSummary(_ context.Context, _ pluginv1.PluginUsageScope, _ string, _ int64) (*pluginv1.GetUsageSummaryResponse, error) {
	return &pluginv1.GetUsageSummaryResponse{TotalTokens: 1234, TotalRequests: 3}, nil
}
func (s *stubConformanceDomains) GetProviderQuota(_ context.Context, _ string) ([]*pluginv1.PluginProviderQuota, error) {
	return nil, nil
}
func (s *stubConformanceDomains) RequestQuotaRefresh(_ context.Context, _ string) error { return nil }
func (s *stubConformanceDomains) GetHostCatalog(_ context.Context) (*pluginv1.GetHostCatalogResponse, error) {
	return &pluginv1.GetHostCatalogResponse{Harnesses: []*pluginv1.PluginHarnessInfo{{HarnessId: "bamboo", DisplayName: "Bamboo", Available: true}}}, nil
}
func (s *stubConformanceDomains) ResolveModelMetadata(_ context.Context, _, _ string) (*pluginv1.PluginModelMetadata, bool, error) {
	return nil, false, nil
}
func (s *stubConformanceDomains) ListAvailableSkills(_ context.Context, _, _, _ string, _ uint32) ([]*pluginv1.PluginSkillSummary, error) {
	return nil, nil
}
func (s *stubConformanceDomains) ReadSkillResource(_ context.Context, _, _, _ string, _ uint32) (*pluginv1.ReadSkillResourceResponse, error) {
	return &pluginv1.ReadSkillResourceResponse{}, nil
}
func (s *stubConformanceDomains) ListMcpCatalog(_ context.Context) ([]*pluginv1.PluginMcpServerSummary, error) {
	return nil, nil
}
func (s *stubConformanceDomains) ListBackgroundTaskStatus(_ context.Context, _, _ string, _ bool) ([]*pluginv1.PluginBackgroundTaskStatus, error) {
	return nil, nil
}
func (s *stubConformanceDomains) DeliverSessionTurn(_ context.Context, _, _, _, _ string, _ []string, _ pluginv1.PluginDeliveryIntent, _ string) (*pluginv1.DeliverSessionTurnResponse, error) {
	return &pluginv1.DeliverSessionTurnResponse{Ok: true, DeliveryId: "deliv-1"}, nil
}
func (s *stubConformanceDomains) GetDeliveryResult(_ context.Context, _, _, _, id, _ string) (*pluginv1.GetDeliveryResultResponse, error) {
	return &pluginv1.GetDeliveryResultResponse{DeliveryId: id, Status: "queued"}, nil
}
func (s *stubConformanceDomains) GetDeliveryQueue(_ context.Context, _, _, _ string) (*pluginv1.GetDeliveryQueueResponse, error) {
	return &pluginv1.GetDeliveryQueueResponse{TotalQueued: 1}, nil
}
func (s *stubConformanceDomains) ApplyWorkspaceEdit(_ context.Context, _, _, _, _, _ string, _ bool) (string, int64, error) {
	return "sha-new", 7, nil
}
func (s *stubConformanceDomains) ExecuteGitOperation(_ context.Context, _, _ string, _ *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
	return &pluginv1.RequestGitOperationResponse{Executed: true, Summary: "staged"}, nil
}
func (s *stubConformanceDomains) RegisterPluginWorkspaceWatch(_ context.Context, _, _ string, _ []string) error {
	return nil
}
func (s *stubConformanceDomains) UnregisterPluginWorkspaceWatch(_ context.Context, _ string) error {
	return nil
}

type stubPromptSink struct{}

func (s *stubPromptSink) SendPluginSessionPrompt(_ context.Context, _, _, _ string, _ []string, _ bool) (string, error) {
	return "turn-1", nil
}

type spyNoticePublisher struct {
	mu          sync.Mutex
	uiEffects   []*corev1.PluginUiEffectNotice
	stateEvents []*corev1.PluginStateChangedNotice
	windowCmds  []*corev1.PluginWindowCommandNotice
}

func (s *spyNoticePublisher) PublishPluginStateChanged(n *corev1.PluginStateChangedNotice) {
	s.mu.Lock()
	s.stateEvents = append(s.stateEvents, n)
	s.mu.Unlock()
}
func (s *spyNoticePublisher) PublishPluginUiEffect(n *corev1.PluginUiEffectNotice) {
	s.mu.Lock()
	s.uiEffects = append(s.uiEffects, n)
	s.mu.Unlock()
}
func (s *spyNoticePublisher) PublishPluginViewPatched(*corev1.PluginViewPatchedNotice) {}
func (s *spyNoticePublisher) PublishPluginWindowCommand(n *corev1.PluginWindowCommandNotice) {
	s.mu.Lock()
	s.windowCmds = append(s.windowCmds, n)
	s.mu.Unlock()
}

func (s *spyNoticePublisher) snapshotWindowCommands() []*corev1.PluginWindowCommandNotice {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*corev1.PluginWindowCommandNotice, len(s.windowCmds))
	copy(out, s.windowCmds)
	return out
}
