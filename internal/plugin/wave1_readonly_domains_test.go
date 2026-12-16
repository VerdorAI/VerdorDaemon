package plugin

import (
	"context"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

type stubWave1Domains struct {
	refreshCalls int
}

func (s *stubWave1Domains) GetSessionContext(_ context.Context, projectID, sessionID string) (*pluginv1.PluginSessionContext, error) {
	return &pluginv1.PluginSessionContext{SessionId: sessionID, ProjectId: projectID, Title: "Demo Session"}, nil
}
func (s *stubWave1Domains) GetSessionRuntimeState(_ context.Context, _, sessionID string) (*pluginv1.PluginSessionRuntimeState, error) {
	return &pluginv1.PluginSessionRuntimeState{SessionId: sessionID, Phase: "IDLE", IsRunning: false}, nil
}
func (s *stubWave1Domains) ListScopedSessions(_ context.Context, projectID string, _ bool, _ uint32, _ string) ([]*pluginv1.PluginSessionSummary, string, error) {
	return []*pluginv1.PluginSessionSummary{{SessionId: "sess-1", ProjectId: projectID, Title: "Scoped"}}, "", nil
}
func (s *stubWave1Domains) GetSessionRecap(_ context.Context, _, sessionID string) (*pluginv1.PluginSessionRecap, bool, error) {
	return &pluginv1.PluginSessionRecap{SessionId: sessionID, Summary: "Done Wave 0"}, true, nil
}
func (s *stubWave1Domains) ListSessionCommands(_ context.Context, _, _ string) ([]*pluginv1.PluginVisibleCommand, error) {
	return []*pluginv1.PluginVisibleCommand{{Name: "/help", Source: "builtin"}}, nil
}
func (s *stubWave1Domains) ListSubSessions(_ context.Context, _, parentID string, _ uint32) ([]*pluginv1.PluginSubSessionSummary, error) {
	return []*pluginv1.PluginSubSessionSummary{{SessionId: "sub-1", ParentSessionId: parentID, Depth: 1, State: "completed"}}, nil
}
func (s *stubWave1Domains) GetProjectTopology(_ context.Context, projectID string) (*pluginv1.PluginProjectTopology, error) {
	return &pluginv1.PluginProjectTopology{
		ProjectId:   projectID,
		DisplayName: "Verdor",
		LayoutMode:  "multi",
		Mounts:      []*pluginv1.PluginProjectMount{{MountId: "m-1", MountAlias: "daemon", Status: "active", IsWorktree: true}},
	}, nil
}
func (s *stubWave1Domains) ListWorkspaceDirectory(_ context.Context, _, mountID, rel string, _ uint32, _ string) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	return &pluginv1.ListWorkspaceDirectoryResponse{
		MountId:      mountID,
		RelativePath: rel,
		Entries: []*pluginv1.PluginWorkspaceEntry{
			{Name: "main.go", RelativePath: "main.go"},
			{Name: ".env", RelativePath: ".env"},
			{Name: "secrets.json", RelativePath: "config/secrets.json"},
		},
	}, nil
}
func (s *stubWave1Domains) ReadWorkspaceFile(_ context.Context, _, mountID, rel string, _ uint32, _, _ uint32) (*pluginv1.ReadWorkspaceFileResponse, error) {
	return &pluginv1.ReadWorkspaceFileResponse{
		MountId:      mountID,
		RelativePath: rel,
		Content:      strings.Repeat("x", 1024),
		Sha256:       "sha-main",
	}, nil
}
func (s *stubWave1Domains) CompleteWorkspaceMention(_ context.Context, _, mountID, _ string, _ uint32) ([]*pluginv1.PluginWorkspaceMentionCandidate, error) {
	return []*pluginv1.PluginWorkspaceMentionCandidate{
		{MountId: mountID, MountAlias: "daemon", RelativePath: "main.go"},
		{MountId: mountID, MountAlias: "daemon", RelativePath: ".env.local"},
	}, nil
}
func (s *stubWave1Domains) GetGitSummary(_ context.Context, _, mountID string) (*pluginv1.PluginGitSummary, error) {
	return &pluginv1.PluginGitSummary{
		MountId:         mountID,
		MountAlias:      "daemon",
		IsGitRepo:       true,
		Branch:          "master",
		HeadSha:         "abcdef1",
		UnpushedCommits: []*pluginv1.PluginGitUnpushedCommit{{ShortSha: "abcdef1", Subject: "feat: wave1"}},
	}, nil
}
func (s *stubWave1Domains) GetWorkspaceFileDiff(_ context.Context, _, mountID, rel string, _ bool, _, _ uint32) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	return &pluginv1.GetWorkspaceFileDiffResponse{
		MountId:      mountID,
		RelativePath: rel,
		UnifiedDiff:  strings.Repeat("+line\n", 100),
		Additions:    100,
	}, nil
}
func (s *stubWave1Domains) ListWorktreeTopology(_ context.Context, _, _ string) ([]*pluginv1.PluginWorktreeEntry, error) {
	return []*pluginv1.PluginWorktreeEntry{{WorktreeAlias: "daemon#main", Branch: "master", IsMain: true, IsCurrent: true}}, nil
}
func (s *stubWave1Domains) GetUsageSummary(_ context.Context, scope pluginv1.PluginUsageScope, projectID string, _ int64) (*pluginv1.GetUsageSummaryResponse, error) {
	return &pluginv1.GetUsageSummaryResponse{Scope: scope, ProjectId: projectID, TotalTokens: 4200}, nil
}
func (s *stubWave1Domains) GetProviderQuota(_ context.Context, providerID string) ([]*pluginv1.PluginProviderQuota, error) {
	return []*pluginv1.PluginProviderQuota{{ProviderId: providerID, Status: "OK"}}, nil
}
func (s *stubWave1Domains) RequestQuotaRefresh(_ context.Context, _ string) error {
	s.refreshCalls++
	return nil
}
func (s *stubWave1Domains) GetHostCatalog(_ context.Context) (*pluginv1.GetHostCatalogResponse, error) {
	return &pluginv1.GetHostCatalogResponse{HostVersion: "0.9.0", HostProtocolVersion: 1}, nil
}
func (s *stubWave1Domains) ResolveModelMetadata(_ context.Context, providerID, modelID string) (*pluginv1.PluginModelMetadata, bool, error) {
	return &pluginv1.PluginModelMetadata{ProviderId: providerID, ModelId: modelID, ContextWindow: 200000}, true, nil
}
func (s *stubWave1Domains) ListAvailableSkills(_ context.Context, _, _, _ string, _ uint32) ([]*pluginv1.PluginSkillSummary, error) {
	return []*pluginv1.PluginSkillSummary{{Name: "go-doc", Scope: "project"}}, nil
}
func (s *stubWave1Domains) ReadSkillResource(_ context.Context, _, _, name string, _ uint32) (*pluginv1.ReadSkillResourceResponse, error) {
	return &pluginv1.ReadSkillResourceResponse{Found: true, SkillName: name, Content: strings.Repeat("s", 512)}, nil
}
func (s *stubWave1Domains) ListMcpCatalog(_ context.Context) ([]*pluginv1.PluginMcpServerSummary, error) {
	return []*pluginv1.PluginMcpServerSummary{{Name: "verdor-core", HealthStatus: "connected", Enabled: true}}, nil
}
func (s *stubWave1Domains) ListBackgroundTaskStatus(_ context.Context, _, sessionID string, _ bool) ([]*pluginv1.PluginBackgroundTaskStatus, error) {
	return []*pluginv1.PluginBackgroundTaskStatus{{TaskId: "bg-1", SessionId: sessionID, Label: "build", Status: "RUNNING"}}, nil
}

func TestWave1ReadOnlyDomainsScopeRedactionAndRateLimit(t *testing.T) {
	ctx := context.Background()
	stub := &stubWave1Domains{}
	hub := NewHostCallbackHub(nil, nil)
	hub.SetDomainProviders(HostDomainProviders{
		SessionReader:   stub,
		ProjectReader:   stub,
		WorkspaceReader: stub,
		GitReader:       stub,
		UsageReader:     stub,
		CatalogReader:   stub,
	})

	// 1. 旧版 host.session@v1 插件绝不可静默提权调用新版 host.session_read@v1。
	legacyAuth := &PluginSessionAuth{
		PluginID: "legacy-plugin",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "legacy-plugin",
			Runtime:       RuntimeConfig{Kind: "wasm", Entrypoint: "./wasm/plugin.wasm"},
			Abilities:     AbilitiesConfig{Uses: []string{pluginsdk.AbilityHostSession}},
			Permissions:   []string{"session:send"},
		},
		GrantedPermissions: []string{"session:send"},
		Scope:              InvocationScope{ProjectID: "proj-1", BoundSessionID: "sess-1"},
	}
	if _, err := hub.GetSessionContextForAuth(ctx, legacyAuth, &pluginv1.GetSessionContextRequest{}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("legacy host.session@v1 must not access host.session_read@v1, got %v", err)
	}

	// 2. 全量授权新版只读能力与权限，验证 6 大域正常投影、敏感路径过滤、限长与限流。
	fullPerms := []string{
		"session:context", "session:state", "session:list", "session:recap", "session:commands", "subsession:read",
		"project:read",
		"workspace:list", "workspace:read", "workspace:mention",
		"git:status", "git:diff", "git:worktrees",
		"usage:project", "quota:read", "quota:refresh",
		"catalog:read", "skills:list", "skills:read", "mcp:catalog", "background:status",
	}
	auth := &PluginSessionAuth{
		PluginID: "v2-reader",
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "v2-reader",
			Runtime:       RuntimeConfig{Kind: "grpc", Entrypoint: "./bin/p"},
			Abilities: AbilitiesConfig{Uses: []string{
				pluginsdk.AbilityHostSessionRead,
				pluginsdk.AbilityHostProject,
				pluginsdk.AbilityHostWorkspace,
				pluginsdk.AbilityHostGit,
				pluginsdk.AbilityHostUsage,
				pluginsdk.AbilityHostCatalog,
			}},
			Permissions: fullPerms,
		},
		GrantedPermissions: fullPerms,
		Scope: InvocationScope{
			ProjectID:       "proj-1",
			BoundSessionID:  "sess-1",
			AllowedMountIDs: []string{"m-1"},
			GrantRevision:   1,
		},
	}

	// Session read + 跨会话越权拦截。
	sc, err := hub.GetSessionContextForAuth(ctx, auth, &pluginv1.GetSessionContextRequest{})
	if err != nil || sc.Context.GetSessionId() != "sess-1" {
		t.Fatalf("GetSessionContext failed: %+v err=%v", sc, err)
	}
	if _, err := hub.GetSessionRuntimeStateForAuth(ctx, auth, &pluginv1.GetSessionRuntimeStateRequest{SessionId: "sess-other"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH for cross-session read, got %v", err)
	}
	if recap, err := hub.GetSessionRecapForAuth(ctx, auth, &pluginv1.GetSessionRecapRequest{}); err != nil || !recap.Found {
		t.Fatalf("GetSessionRecap failed: %+v err=%v", recap, err)
	}
	if subs, err := hub.ListSubSessionsForAuth(ctx, auth, &pluginv1.ListSubSessionsRequest{}); err != nil || len(subs.Subsessions) != 1 {
		t.Fatalf("ListSubSessions failed: %+v err=%v", subs, err)
	}

	// Project topology + 跨项目越权拦截。
	topo, err := hub.GetProjectTopologyForAuth(ctx, auth, &pluginv1.GetProjectTopologyRequest{})
	if err != nil || len(topo.Project.Mounts) != 1 || !topo.Project.Mounts[0].IsWorktree {
		t.Fatalf("GetProjectTopology failed: %+v err=%v", topo, err)
	}
	if _, err := hub.GetProjectTopologyForAuth(ctx, auth, &pluginv1.GetProjectTopologyRequest{ProjectId: "proj-evil"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("expected SCOPE_MISMATCH for cross-project read, got %v", err)
	}

	// Workspace: 自动过滤 .env 与 secrets.json，拦截 ../ 与直接读取 .env，以及截断限长。
	dirResp, err := hub.ListWorkspaceDirectoryForAuth(ctx, auth, &pluginv1.ListWorkspaceDirectoryRequest{MountId: "m-1"})
	if err != nil || len(dirResp.Entries) != 1 || dirResp.Entries[0].Name != "main.go" {
		t.Fatalf("expected sensitive files filtered from directory list, got %+v err=%v", dirResp, err)
	}
	if _, err := hub.ReadWorkspaceFileForAuth(ctx, auth, &pluginv1.ReadWorkspaceFileRequest{MountId: "m-1", RelativePath: ".env"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected .env file read blocked, got %v", err)
	}
	if _, err := hub.ReadWorkspaceFileForAuth(ctx, auth, &pluginv1.ReadWorkspaceFileRequest{MountId: "m-1", RelativePath: "../etc/passwd"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT {
		t.Fatalf("expected ../ traversal blocked, got %v", err)
	}
	fileResp, err := hub.ReadWorkspaceFileForAuth(ctx, auth, &pluginv1.ReadWorkspaceFileRequest{MountId: "m-1", RelativePath: "main.go", MaxBytes: 128})
	if err != nil || len(fileResp.Content) != 128 || !fileResp.Truncated {
		t.Fatalf("expected truncated 128B file read, got len=%d trunc=%v err=%v", len(fileResp.Content), fileResp.Truncated, err)
	}
	mentions, err := hub.CompleteWorkspaceMentionForAuth(ctx, auth, &pluginv1.CompleteWorkspaceMentionRequest{MountId: "m-1", Query: "m"})
	if err != nil || len(mentions.Candidates) != 1 || mentions.Candidates[0].RelativePath != "main.go" {
		t.Fatalf("expected .env.local filtered from mentions, got %+v err=%v", mentions, err)
	}

	// Git: Summary 含 unpushed_commits, Diff 截断, Worktree 脱敏。
	gitSum, err := hub.GetGitSummaryForAuth(ctx, auth, &pluginv1.GetGitSummaryRequest{MountId: "m-1"})
	if err != nil || len(gitSum.Summary.UnpushedCommits) != 1 {
		t.Fatalf("GetGitSummary failed: %+v err=%v", gitSum, err)
	}
	diffResp, err := hub.GetWorkspaceFileDiffForAuth(ctx, auth, &pluginv1.GetWorkspaceFileDiffRequest{MountId: "m-1", RelativePath: "main.go", MaxBytes: 64})
	if err != nil || len(diffResp.UnifiedDiff) != 64 || !diffResp.Truncated {
		t.Fatalf("expected truncated 64B diff, got %+v err=%v", diffResp, err)
	}
	wts, err := hub.ListWorktreeTopologyForAuth(ctx, auth, &pluginv1.ListWorktreeTopologyRequest{MountId: "m-1"})
	if err != nil || len(wts.Worktrees) != 1 || wts.Worktrees[0].WorktreeAlias != "daemon#main" {
		t.Fatalf("ListWorktreeTopology failed: %+v err=%v", wts, err)
	}

	// Usage: project 放行，global 未授 usage:global 被拒；QuotaRefresh 第二次触发 60s 冷却限流。
	uProj, err := hub.GetUsageSummaryForAuth(ctx, auth, &pluginv1.GetUsageSummaryRequest{Scope: pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_PROJECT})
	if err != nil || uProj.TotalTokens != 4200 {
		t.Fatalf("GetUsageSummary(project) failed: %+v err=%v", uProj, err)
	}
	if _, err := hub.GetUsageSummaryForAuth(ctx, auth, &pluginv1.GetUsageSummaryRequest{Scope: pluginv1.PluginUsageScope_PLUGIN_USAGE_SCOPE_GLOBAL}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED {
		t.Fatalf("expected usage:global denied without permission, got %v", err)
	}
	ref1, err := hub.RequestQuotaRefreshForAuth(ctx, auth, &pluginv1.RequestQuotaRefreshRequest{ProviderId: "anthropic"})
	if err != nil || !ref1.Accepted || stub.refreshCalls != 1 {
		t.Fatalf("first RequestQuotaRefresh failed: %+v err=%v", ref1, err)
	}
	if _, err := hub.RequestQuotaRefreshForAuth(ctx, auth, &pluginv1.RequestQuotaRefreshRequest{ProviderId: "anthropic"}); pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_RATE_LIMITED || pluginsdk.ExtractPluginError(err).GetRetryAfterMs() <= 0 {
		t.Fatalf("expected RATE_LIMITED with retry_after_ms on second refresh, got %v", err)
	}

	// Catalog: 全 6 个子方法放行与限长。
	if cat, err := hub.GetHostCatalogForAuth(ctx, auth, &pluginv1.GetHostCatalogRequest{}); err != nil || cat.HostVersion != "0.9.0" {
		t.Fatalf("GetHostCatalog failed: %+v err=%v", cat, err)
	}
	if mm, err := hub.ResolveModelMetadataForAuth(ctx, auth, &pluginv1.ResolveModelMetadataRequest{ProviderId: "anthropic", ModelId: "claude-sonnet"}); err != nil || !mm.Found || mm.Metadata.ContextWindow != 200000 {
		t.Fatalf("ResolveModelMetadata failed: %+v err=%v", mm, err)
	}
	if sk, err := hub.ReadSkillResourceForAuth(ctx, auth, &pluginv1.ReadSkillResourceRequest{SkillName: "go-doc", MaxBytes: 100}); err != nil || len(sk.Content) != 100 || !sk.Truncated {
		t.Fatalf("ReadSkillResource failed: %+v err=%v", sk, err)
	}
	if mcp, err := hub.ListMcpCatalogForAuth(ctx, auth, &pluginv1.ListMcpCatalogRequest{}); err != nil || len(mcp.Servers) != 1 {
		t.Fatalf("ListMcpCatalog failed: %+v err=%v", mcp, err)
	}
	if bgs, err := hub.ListBackgroundTaskStatusForAuth(ctx, auth, &pluginv1.ListBackgroundTaskStatusRequest{}); err != nil || len(bgs.Tasks) != 1 {
		t.Fatalf("ListBackgroundTaskStatus failed: %+v err=%v", bgs, err)
	}
}
