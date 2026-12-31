package plugin

import (
	"context"
	"testing"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func fullPermDraftAuth(t *testing.T) *PluginSessionAuth {
	t.Helper()
	allAbilities := []string{
		pluginsdk.AbilityHostSessionRead,
		pluginsdk.AbilityHostSession,
		pluginsdk.AbilityHostSessionDelivery,
		pluginsdk.AbilityHostArtifact,
		pluginsdk.AbilityHostWorkspace,
		pluginsdk.AbilityHostGit,
		pluginsdk.AbilityHostCatalog,
		pluginsdk.AbilityHostEvents,
		pluginsdk.AbilityHostProject,
		pluginsdk.AbilityHostStorage,
	}
	allPerms := []string{
		"session:read", "session:send", "session:deliver", "subsession:read",
		"artifact:read", "artifact:write", "artifact:comment",
		"workspace:read", "workspace:write", "workspace:create",
		"git:read", "git:stage", "git:commit",
		"background:read", "skills:list", "skills:read", "events:session",
		"project:read", "storage:own",
	}
	return &PluginSessionAuth{
		PluginID:           "draft-guard-test",
		DataDir:            t.TempDir(),
		GrantedPermissions: allPerms,
		Manifest: &Manifest{
			SchemaVersion: 1,
			ID:            "draft-guard-test",
			Abilities:     AbilitiesConfig{Uses: allAbilities},
			Permissions:   allPerms,
		},
		Scope: InvocationScope{
			IsDraftScope:    true,
			AllowedMountIDs: []string{"draft:repo-1", "draft:repo-2"},
			DraftMounts: []*pluginv1.PluginProjectMount{
				{MountId: "draft:repo-1", MountAlias: "alpha", Status: "active", ActiveBranch: "main", SortOrder: 1},
				{MountId: "draft:repo-2", MountAlias: "beta", Status: "active", ActiveBranch: "dev", SortOrder: 2},
			},
		},
	}
}

func assertDraftBlocked(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected FAILED_PRECONDITION error in draft scope, got nil", label)
	}
	info := pluginsdk.ExtractPluginError(err)
	if info.GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION {
		t.Fatalf("%s: got code %v (%v), want PLUGIN_ERROR_CODE_FAILED_PRECONDITION", label, info.GetCode(), err)
	}
}

func TestInvocationScopeAndTokenHotReuseClearStaleSessionAndProject(t *testing.T) {
	hub := NewHostCallbackHub(nil, nil)
	base := &PluginSessionAuth{
		PluginID: "hot-token-plugin",
		DataDir:  t.TempDir(),
		Manifest: &Manifest{SchemaVersion: 1, ID: "hot-token-plugin"},
		Scope: InvocationScope{
			ProjectID:        "proj-prev",
			BoundSessionID:   "sess-prev",
			TargetArtifactID: "art-prev",
			AllowedMountIDs:  []string{"m-prev"},
			GrantRevision:    2,
		},
	}

	// 1. WithInvocationScope 切换为草稿态必须显式清空上一会话的 ProjectID/BoundSessionID/TargetArtifactID。
	draftScope := InvocationScope{
		IsDraftScope:    true,
		AllowedMountIDs: []string{"draft:r1"},
		DraftMounts:     []*pluginv1.PluginProjectMount{{MountId: "draft:r1", MountAlias: "repo1"}},
		GrantRevision:   3,
	}
	switched := base.WithInvocationScope(draftScope)
	if !switched.Scope.IsDraftScope || switched.Scope.ProjectID != "" || switched.Scope.BoundSessionID != "" || switched.Scope.TargetArtifactID != "" {
		t.Fatalf("draft scope leaked stale fields: %+v", switched.Scope)
	}
	if len(switched.Scope.DraftMounts) != 1 || switched.Scope.DraftMounts[0].GetMountId() != "draft:r1" {
		t.Fatalf("draft mounts not copied: %+v", switched.Scope.DraftMounts)
	}
	// 深拷贝防外部篡改。
	draftScope.DraftMounts[0].MountAlias = "mutated"
	if switched.Scope.DraftMounts[0].GetMountAlias() != "repo1" {
		t.Fatalf("DraftMounts was not deep-copied")
	}

	// 2. HostCallbackHub.UpdateTokenScope 在复用热进程令牌切换草稿态与普通会话态时均零串台。
	tok, err := hub.IssueToken(base)
	if err != nil {
		t.Fatalf("IssueToken: %v", err)
	}
	hub.UpdateTokenScope(tok, draftScope)
	hub.mu.RLock()
	tokAuth := hub.tokens[tok]
	hub.mu.RUnlock()
	if !tokAuth.Scope.IsDraftScope || tokAuth.Scope.ProjectID != "" || tokAuth.Scope.BoundSessionID != "" {
		t.Fatalf("UpdateTokenScope(draft) leaked stale scope: %+v", tokAuth.Scope)
	}

	// 切回普通会话态必须清空 IsDraftScope 与 DraftMounts。
	hub.UpdateTokenScope(tok, InvocationScope{
		ProjectID:       "proj-new",
		BoundSessionID:  "sess-new",
		AllowedMountIDs: []string{"m-new"},
		GrantRevision:   4,
	})
	hub.mu.RLock()
	tokAuth = hub.tokens[tok]
	hub.mu.RUnlock()
	if tokAuth.Scope.IsDraftScope || len(tokAuth.Scope.DraftMounts) != 0 || tokAuth.Scope.ProjectID != "proj-new" {
		t.Fatalf("UpdateTokenScope(session) did not clear draft fields: %+v", tokAuth.Scope)
	}
}

func TestDraftScopeProjectTopologyProjectionAndAllEightBlockedCategories(t *testing.T) {
	ctx := context.Background()
	hub := NewHostCallbackHub(nil, nil)
	auth := fullPermDraftAuth(t)

	// 0. GetProjectTopologyForAuth：草稿态直接投影只读 DraftMounts，并拒绝传入显式 project_id。
	topResp, err := hub.GetProjectTopologyForAuth(ctx, auth, &pluginv1.GetProjectTopologyRequest{})
	if err != nil {
		t.Fatalf("GetProjectTopologyForAuth(draft) failed: %v", err)
	}
	if topResp.GetProject().GetProjectId() != "" || len(topResp.GetProject().GetMounts()) != 2 {
		t.Fatalf("unexpected draft topology: %+v", topResp)
	}
	if _, err := hub.GetProjectTopologyForAuth(ctx, auth, &pluginv1.GetProjectTopologyRequest{ProjectId: "proj-other"}); err == nil {
		t.Fatalf("explicit project_id must be rejected in draft scope")
	}

	// 1. host.session_read@v1 全 6 个 RPC 拦截。
	_, err = hub.GetSessionContextForAuth(ctx, auth, &pluginv1.GetSessionContextRequest{})
	assertDraftBlocked(t, "GetSessionContext", err)
	_, err = hub.GetSessionRuntimeStateForAuth(ctx, auth, &pluginv1.GetSessionRuntimeStateRequest{})
	assertDraftBlocked(t, "GetSessionRuntimeState", err)
	_, err = hub.ListScopedSessionsForAuth(ctx, auth, &pluginv1.ListScopedSessionsRequest{})
	assertDraftBlocked(t, "ListScopedSessions", err)
	_, err = hub.GetSessionRecapForAuth(ctx, auth, &pluginv1.GetSessionRecapRequest{})
	assertDraftBlocked(t, "GetSessionRecap", err)
	_, err = hub.ListSessionCommandsForAuth(ctx, auth, &pluginv1.ListSessionCommandsRequest{})
	assertDraftBlocked(t, "ListSessionCommands", err)
	_, err = hub.ListSubSessionsForAuth(ctx, auth, &pluginv1.ListSubSessionsRequest{})
	assertDraftBlocked(t, "ListSubSessions", err)

	// 2. host.session@v1 SendSessionPrompt 拦截。
	_, err = hub.SendSessionPromptForAuth(ctx, auth, &pluginv1.SendSessionPromptRequest{Prompt: "hi"})
	assertDraftBlocked(t, "SendSessionPrompt", err)

	// 3. host.session_delivery@v1 全 3 个 RPC 拦截。
	_, err = hub.DeliverSessionTurnForAuth(ctx, auth, &pluginv1.DeliverSessionTurnRequest{Prompt: "hi"})
	assertDraftBlocked(t, "DeliverSessionTurn", err)
	_, err = hub.GetDeliveryResultForAuth(ctx, auth, &pluginv1.GetDeliveryResultRequest{DeliveryId: "d1"})
	assertDraftBlocked(t, "GetDeliveryResult", err)
	_, err = hub.GetDeliveryQueueForAuth(ctx, auth, &pluginv1.GetDeliveryQueueRequest{})
	assertDraftBlocked(t, "GetDeliveryQueue", err)

	// 4. host.artifact@v1 全 10 个 RPC 拦截。
	_, err = hub.ListScopedArtifactsForAuth(ctx, auth, &pluginv1.ListScopedArtifactsRequest{})
	assertDraftBlocked(t, "ListScopedArtifacts", err)
	_, err = hub.GetScopedArtifactForAuth(ctx, auth, &pluginv1.GetScopedArtifactRequest{ArtifactId: "a1"})
	assertDraftBlocked(t, "GetScopedArtifact", err)
	_, err = hub.GetScopedArtifactVersionForAuth(ctx, auth, &pluginv1.GetScopedArtifactVersionRequest{ArtifactId: "a1"})
	assertDraftBlocked(t, "GetScopedArtifactVersion", err)
	_, err = hub.ReadArtifactBlobChunkForAuth(ctx, auth, &pluginv1.ReadArtifactBlobChunkRequest{ArtifactId: "a1", BlobSha256: "abc"})
	assertDraftBlocked(t, "ReadArtifactBlobChunk", err)
	_, err = hub.UploadPluginArtifactBlobChunkForAuth(ctx, auth, &pluginv1.UploadPluginArtifactBlobChunkRequest{})
	assertDraftBlocked(t, "UploadPluginArtifactBlobChunk", err)
	_, err = hub.CreatePluginArtifactForAuth(ctx, auth, &pluginv1.CreatePluginArtifactRequest{})
	assertDraftBlocked(t, "CreatePluginArtifact", err)
	_, err = hub.UpdatePluginArtifactForAuth(ctx, auth, &pluginv1.UpdatePluginArtifactRequest{ArtifactId: "a1"})
	assertDraftBlocked(t, "UpdatePluginArtifact", err)
	_, err = hub.ListScopedCommentsForAuth(ctx, auth, &pluginv1.ListScopedCommentsRequest{ArtifactId: "a1"})
	assertDraftBlocked(t, "ListScopedComments", err)
	_, err = hub.ReplyScopedCommentForAuth(ctx, auth, &pluginv1.ReplyScopedCommentRequest{})
	assertDraftBlocked(t, "ReplyScopedComment", err)
	_, err = hub.ResolveScopedCommentForAuth(ctx, auth, &pluginv1.ResolveScopedCommentRequest{})
	assertDraftBlocked(t, "ResolveScopedComment", err)

	// 5. host.workspace@v1 写操作（2 个）拦截。
	_, err = hub.ProposeWorkspaceEditForAuth(ctx, auth, &pluginv1.ProposeWorkspaceEditRequest{MountId: "draft:repo-1", RelativePath: "a.txt"})
	assertDraftBlocked(t, "ProposeWorkspaceEdit", err)
	_, err = hub.ApplyApprovedWorkspaceEditForAuth(ctx, auth, &pluginv1.ApplyApprovedWorkspaceEditRequest{ProposalId: "p1"})
	assertDraftBlocked(t, "ApplyApprovedWorkspaceEdit", err)

	// 6. host.git@v1 写操作拦截。
	_, err = hub.RequestGitOperationForAuth(ctx, auth, &pluginv1.RequestGitOperationRequest{MountId: "draft:repo-1"})
	assertDraftBlocked(t, "RequestGitOperation", err)

	// 7. host.catalog@v1 后台任务无条件拦截 + 带 session_id 的技能查询拦截（不带 session_id 放行）。
	_, err = hub.ListBackgroundTaskStatusForAuth(ctx, auth, &pluginv1.ListBackgroundTaskStatusRequest{})
	assertDraftBlocked(t, "ListBackgroundTaskStatus", err)
	_, err = hub.ListAvailableSkillsForAuth(ctx, auth, &pluginv1.ListAvailableSkillsRequest{SessionId: "sess-1"})
	assertDraftBlocked(t, "ListAvailableSkills(session_id)", err)
	_, err = hub.ReadSkillResourceForAuth(ctx, auth, &pluginv1.ReadSkillResourceRequest{SkillName: "demo", SessionId: "sess-1"})
	assertDraftBlocked(t, "ReadSkillResource(session_id)", err)
	if _, err := hub.ListAvailableSkillsForAuth(ctx, auth, &pluginv1.ListAvailableSkillsRequest{}); err != nil {
		t.Fatalf("ListAvailableSkills without session_id should be allowed in draft scope, got: %v", err)
	}

	// 8. host.events@v1 事件订阅拦截。
	_, err = hub.UpdateEventSubscriptionForAuth(ctx, auth, &pluginv1.UpdateEventSubscriptionRequest{Domains: []string{"events:session"}})
	assertDraftBlocked(t, "UpdateEventSubscription", err)
}

func TestNorthboundBoardStatusRejectsEmptySessionID(t *testing.T) {
	ctx := context.Background()
	broker := NewBroker(BrokerConfig{
		PluginDataDir: t.TempDir(),
		SocketDir:     t.TempDir(),
	})
	defer broker.Close()

	if _, err := broker.TrackPluginBoardStatus(ctx, &corev1.TrackPluginBoardStatusRequest{
		PluginId:  "verdor-github",
		TargetKey: "pr-1",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("TrackPluginBoardStatus empty session_id expected InvalidArgument, got %v", err)
	}
	if _, err := broker.UntrackPluginBoardStatus(ctx, &corev1.UntrackPluginBoardStatusRequest{
		PluginId: "verdor-github",
		ItemId:   "pr-1",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("UntrackPluginBoardStatus empty session_id expected InvalidArgument, got %v", err)
	}
}

func TestCarbonSecurityGuardsForMountIDUnboundSandboxAndDraftSessionLeak(t *testing.T) {
	ctx := context.Background()
	hub := NewHostCallbackHub(nil, nil)

	// 1. 非草稿态严禁通过 draft:<repo_id> 越权借道；空草稿态严禁放行任意 mount_id。
	nonDraft := &PluginSessionAuth{PluginID: "p", Scope: InvocationScope{}}
	if _, err := nonDraft.resolveMountID("draft:repo-1"); err == nil ||
		pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("non-draft draft: mount must fail with SCOPE_MISMATCH, got %v", err)
	}
	emptyDraft := &PluginSessionAuth{PluginID: "p", Scope: InvocationScope{IsDraftScope: true}}
	if _, err := emptyDraft.resolveMountID("mnt-any"); err == nil ||
		pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("empty draft non-empty mount must fail with SCOPE_MISMATCH, got %v", err)
	}
	if _, err := emptyDraft.resolveMountID(""); err == nil ||
		pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_FAILED_PRECONDITION {
		t.Fatalf("empty draft empty mount must fail with FAILED_PRECONDITION, got %v", err)
	}

	// 2. enforceUnboundDraftSandbox 必须把无会话、无项目、无产物的 Welcome 调用锁入草稿只读沙箱，同时放行已绑定项目/产物的调用。
	unbound := &PluginSessionAuth{PluginID: "p", DataDir: t.TempDir(), Manifest: &Manifest{SchemaVersion: 1, ID: "p"}}
	locked := enforceUnboundDraftSandbox(unbound, "")
	if !locked.Scope.IsDraftScope {
		t.Fatalf("unbound call must be sandboxed into IsDraftScope=true")
	}
	artAuth := &PluginSessionAuth{
		PluginID: "p",
		DataDir:  t.TempDir(),
		Manifest: &Manifest{SchemaVersion: 1, ID: "p"},
		Scope:    InvocationScope{TargetArtifactID: "art-1", ProjectID: "proj-1"},
	}
	if enforceUnboundDraftSandbox(artAuth, "").Scope.IsDraftScope {
		t.Fatalf("standalone artifact viewer scope must not be forced into IsDraftScope")
	}

	// 3. EmitUiEffect 与 OpenPluginWindow 在草稿态严禁指定其他 session_id。
	draftUIAuth := fullPermDraftAuth(t)
	draftUIAuth.Manifest.Abilities.Uses = append(draftUIAuth.Manifest.Abilities.Uses, pluginsdk.AbilityHostUiEffect, pluginsdk.AbilityHostWindow)
	draftUIAuth.Manifest.Permissions = append(draftUIAuth.Manifest.Permissions, "ui:effect", "window:manage")
	draftUIAuth.GrantedPermissions = append(draftUIAuth.GrantedPermissions, "ui:effect", "window:manage")
	_, err := hub.EmitUiEffectForAuth(ctx, draftUIAuth, &pluginv1.EmitUiEffectRequest{
		SessionId:    "sess-victim",
		ToastMessage: "hi",
	})
	if err == nil || pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("EmitUiEffect with session_id in draft scope must fail with SCOPE_MISMATCH, got %v", err)
	}
	_, err = hub.OpenPluginWindowForAuth(ctx, draftUIAuth, &pluginv1.OpenPluginWindowRequest{
		WindowKey: "demo-win",
		SessionId: "sess-victim",
		ViewId:    "main",
	})
	if err == nil || pluginsdk.ExtractPluginError(err).GetCode() != pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH {
		t.Fatalf("OpenPluginWindow with session_id in draft scope must fail with SCOPE_MISMATCH, got %v", err)
	}
}
