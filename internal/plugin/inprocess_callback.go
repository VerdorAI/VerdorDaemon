package plugin

import (
	"context"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
)

// ==============================
// 进程内零网络宿主回调直通适配器
// ==============================

// 编译期守卫：严禁匿名嵌入 HostCallbackServiceClient，强制确保 60 个开放 RPC 零漏接。
var _ pluginv1.HostCallbackServiceClient = (*inProcessHostCallbackClient)(nil)

// inProcessHostCallbackClient 将进程内官方内置插件的 HostCallbackService 请求
// 零序列化直通转发至 [HostCallbackHub] 对应的 `*ForAuth` 处理器，
// 与外部 gRPC/WASM 插件 100% 共用同一套权限、作用域、SSRF、脱敏与审批安全基座。
type inProcessHostCallbackClient struct {
	hub  *HostCallbackHub   // 宿主回调中心
	auth *PluginSessionAuth // 本次调用专属的权限与 InvocationScope 快照
}

func newInProcessHostClient(hub *HostCallbackHub, auth *PluginSessionAuth) *pluginsdk.HostClient {
	if hub == nil || auth == nil {
		return nil
	}
	return pluginsdk.NewHostClient(&inProcessHostCallbackClient{
		hub:  hub,
		auth: auth,
	}, "")
}

func (c *inProcessHostCallbackClient) HttpFetch(ctx context.Context, in *pluginv1.HttpFetchRequest, _ ...grpc.CallOption) (*pluginv1.HttpFetchResponse, error) {
	return c.hub.HttpFetchForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetSecret(ctx context.Context, in *pluginv1.GetSecretRequest, _ ...grpc.CallOption) (*pluginv1.GetSecretResponse, error) {
	return c.hub.GetSecretForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetSetting(ctx context.Context, in *pluginv1.GetSettingRequest, _ ...grpc.CallOption) (*pluginv1.GetSettingResponse, error) {
	return c.hub.GetSettingForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) EmitUiEffect(ctx context.Context, in *pluginv1.EmitUiEffectRequest, _ ...grpc.CallOption) (*pluginv1.EmitUiEffectResponse, error) {
	return c.hub.EmitUiEffectForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) SendSessionPrompt(ctx context.Context, in *pluginv1.SendSessionPromptRequest, _ ...grpc.CallOption) (*pluginv1.SendSessionPromptResponse, error) {
	return c.hub.SendSessionPromptForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) SetSetting(ctx context.Context, in *pluginv1.SetSettingRequest, _ ...grpc.CallOption) (*pluginv1.SetSettingResponse, error) {
	return c.hub.SetSettingForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) DeleteSetting(ctx context.Context, in *pluginv1.DeleteSettingRequest, _ ...grpc.CallOption) (*pluginv1.DeleteSettingResponse, error) {
	return c.hub.DeleteSettingForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListSettings(ctx context.Context, in *pluginv1.ListSettingsRequest, _ ...grpc.CallOption) (*pluginv1.ListSettingsResponse, error) {
	return c.hub.ListSettingsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) EmitPluginLog(ctx context.Context, in *pluginv1.EmitPluginLogRequest, _ ...grpc.CallOption) (*pluginv1.EmitPluginLogResponse, error) {
	return c.hub.EmitPluginLogForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetSessionContext(ctx context.Context, in *pluginv1.GetSessionContextRequest, _ ...grpc.CallOption) (*pluginv1.GetSessionContextResponse, error) {
	return c.hub.GetSessionContextForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetSessionRuntimeState(ctx context.Context, in *pluginv1.GetSessionRuntimeStateRequest, _ ...grpc.CallOption) (*pluginv1.GetSessionRuntimeStateResponse, error) {
	return c.hub.GetSessionRuntimeStateForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListScopedSessions(ctx context.Context, in *pluginv1.ListScopedSessionsRequest, _ ...grpc.CallOption) (*pluginv1.ListScopedSessionsResponse, error) {
	return c.hub.ListScopedSessionsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetSessionRecap(ctx context.Context, in *pluginv1.GetSessionRecapRequest, _ ...grpc.CallOption) (*pluginv1.GetSessionRecapResponse, error) {
	return c.hub.GetSessionRecapForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListSessionCommands(ctx context.Context, in *pluginv1.ListSessionCommandsRequest, _ ...grpc.CallOption) (*pluginv1.ListSessionCommandsResponse, error) {
	return c.hub.ListSessionCommandsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListSubSessions(ctx context.Context, in *pluginv1.ListSubSessionsRequest, _ ...grpc.CallOption) (*pluginv1.ListSubSessionsResponse, error) {
	return c.hub.ListSubSessionsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetProjectTopology(ctx context.Context, in *pluginv1.GetProjectTopologyRequest, _ ...grpc.CallOption) (*pluginv1.GetProjectTopologyResponse, error) {
	return c.hub.GetProjectTopologyForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListWorkspaceDirectory(ctx context.Context, in *pluginv1.ListWorkspaceDirectoryRequest, _ ...grpc.CallOption) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	return c.hub.ListWorkspaceDirectoryForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ReadWorkspaceFile(ctx context.Context, in *pluginv1.ReadWorkspaceFileRequest, _ ...grpc.CallOption) (*pluginv1.ReadWorkspaceFileResponse, error) {
	return c.hub.ReadWorkspaceFileForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) CompleteWorkspaceMention(ctx context.Context, in *pluginv1.CompleteWorkspaceMentionRequest, _ ...grpc.CallOption) (*pluginv1.CompleteWorkspaceMentionResponse, error) {
	return c.hub.CompleteWorkspaceMentionForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ProposeWorkspaceEdit(ctx context.Context, in *pluginv1.ProposeWorkspaceEditRequest, _ ...grpc.CallOption) (*pluginv1.ProposeWorkspaceEditResponse, error) {
	return c.hub.ProposeWorkspaceEditForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ApplyApprovedWorkspaceEdit(ctx context.Context, in *pluginv1.ApplyApprovedWorkspaceEditRequest, _ ...grpc.CallOption) (*pluginv1.ApplyApprovedWorkspaceEditResponse, error) {
	return c.hub.ApplyApprovedWorkspaceEditForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetGitSummary(ctx context.Context, in *pluginv1.GetGitSummaryRequest, _ ...grpc.CallOption) (*pluginv1.GetGitSummaryResponse, error) {
	return c.hub.GetGitSummaryForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetWorkspaceFileDiff(ctx context.Context, in *pluginv1.GetWorkspaceFileDiffRequest, _ ...grpc.CallOption) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	return c.hub.GetWorkspaceFileDiffForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListWorktreeTopology(ctx context.Context, in *pluginv1.ListWorktreeTopologyRequest, _ ...grpc.CallOption) (*pluginv1.ListWorktreeTopologyResponse, error) {
	return c.hub.ListWorktreeTopologyForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) RequestGitOperation(ctx context.Context, in *pluginv1.RequestGitOperationRequest, _ ...grpc.CallOption) (*pluginv1.RequestGitOperationResponse, error) {
	return c.hub.RequestGitOperationForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetUsageSummary(ctx context.Context, in *pluginv1.GetUsageSummaryRequest, _ ...grpc.CallOption) (*pluginv1.GetUsageSummaryResponse, error) {
	return c.hub.GetUsageSummaryForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetProviderQuota(ctx context.Context, in *pluginv1.GetProviderQuotaRequest, _ ...grpc.CallOption) (*pluginv1.GetProviderQuotaResponse, error) {
	return c.hub.GetProviderQuotaForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) RequestQuotaRefresh(ctx context.Context, in *pluginv1.RequestQuotaRefreshRequest, _ ...grpc.CallOption) (*pluginv1.RequestQuotaRefreshResponse, error) {
	return c.hub.RequestQuotaRefreshForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetHostCatalog(ctx context.Context, in *pluginv1.GetHostCatalogRequest, _ ...grpc.CallOption) (*pluginv1.GetHostCatalogResponse, error) {
	return c.hub.GetHostCatalogForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ResolveModelMetadata(ctx context.Context, in *pluginv1.ResolveModelMetadataRequest, _ ...grpc.CallOption) (*pluginv1.ResolveModelMetadataResponse, error) {
	return c.hub.ResolveModelMetadataForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListAvailableSkills(ctx context.Context, in *pluginv1.ListAvailableSkillsRequest, _ ...grpc.CallOption) (*pluginv1.ListAvailableSkillsResponse, error) {
	return c.hub.ListAvailableSkillsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ReadSkillResource(ctx context.Context, in *pluginv1.ReadSkillResourceRequest, _ ...grpc.CallOption) (*pluginv1.ReadSkillResourceResponse, error) {
	return c.hub.ReadSkillResourceForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListMcpCatalog(ctx context.Context, in *pluginv1.ListMcpCatalogRequest, _ ...grpc.CallOption) (*pluginv1.ListMcpCatalogResponse, error) {
	return c.hub.ListMcpCatalogForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListBackgroundTaskStatus(ctx context.Context, in *pluginv1.ListBackgroundTaskStatusRequest, _ ...grpc.CallOption) (*pluginv1.ListBackgroundTaskStatusResponse, error) {
	return c.hub.ListBackgroundTaskStatusForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) UpdateEventSubscription(ctx context.Context, in *pluginv1.UpdateEventSubscriptionRequest, _ ...grpc.CallOption) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	return c.hub.UpdateEventSubscriptionForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetEventRecoveryState(ctx context.Context, in *pluginv1.GetEventRecoveryStateRequest, _ ...grpc.CallOption) (*pluginv1.GetEventRecoveryStateResponse, error) {
	return c.hub.GetEventRecoveryStateForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) DeliverSessionTurn(ctx context.Context, in *pluginv1.DeliverSessionTurnRequest, _ ...grpc.CallOption) (*pluginv1.DeliverSessionTurnResponse, error) {
	return c.hub.DeliverSessionTurnForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetDeliveryResult(ctx context.Context, in *pluginv1.GetDeliveryResultRequest, _ ...grpc.CallOption) (*pluginv1.GetDeliveryResultResponse, error) {
	return c.hub.GetDeliveryResultForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetDeliveryQueue(ctx context.Context, in *pluginv1.GetDeliveryQueueRequest, _ ...grpc.CallOption) (*pluginv1.GetDeliveryQueueResponse, error) {
	return c.hub.GetDeliveryQueueForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListScopedArtifacts(ctx context.Context, in *pluginv1.ListScopedArtifactsRequest, _ ...grpc.CallOption) (*pluginv1.ListScopedArtifactsResponse, error) {
	return c.hub.ListScopedArtifactsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetScopedArtifact(ctx context.Context, in *pluginv1.GetScopedArtifactRequest, _ ...grpc.CallOption) (*pluginv1.GetScopedArtifactResponse, error) {
	return c.hub.GetScopedArtifactForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetScopedArtifactVersion(ctx context.Context, in *pluginv1.GetScopedArtifactVersionRequest, _ ...grpc.CallOption) (*pluginv1.GetScopedArtifactVersionResponse, error) {
	return c.hub.GetScopedArtifactVersionForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ReadArtifactBlobChunk(ctx context.Context, in *pluginv1.ReadArtifactBlobChunkRequest, _ ...grpc.CallOption) (*pluginv1.ReadArtifactBlobChunkResponse, error) {
	return c.hub.ReadArtifactBlobChunkForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) UploadPluginArtifactBlobChunk(ctx context.Context, in *pluginv1.UploadPluginArtifactBlobChunkRequest, _ ...grpc.CallOption) (*pluginv1.UploadPluginArtifactBlobChunkResponse, error) {
	return c.hub.UploadPluginArtifactBlobChunkForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) CreatePluginArtifact(ctx context.Context, in *pluginv1.CreatePluginArtifactRequest, _ ...grpc.CallOption) (*pluginv1.CreatePluginArtifactResponse, error) {
	return c.hub.CreatePluginArtifactForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) UpdatePluginArtifact(ctx context.Context, in *pluginv1.UpdatePluginArtifactRequest, _ ...grpc.CallOption) (*pluginv1.UpdatePluginArtifactResponse, error) {
	return c.hub.UpdatePluginArtifactForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListScopedComments(ctx context.Context, in *pluginv1.ListScopedCommentsRequest, _ ...grpc.CallOption) (*pluginv1.ListScopedCommentsResponse, error) {
	return c.hub.ListScopedCommentsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ReplyScopedComment(ctx context.Context, in *pluginv1.ReplyScopedCommentRequest, _ ...grpc.CallOption) (*pluginv1.ReplyScopedCommentResponse, error) {
	return c.hub.ReplyScopedCommentForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ResolveScopedComment(ctx context.Context, in *pluginv1.ResolveScopedCommentRequest, _ ...grpc.CallOption) (*pluginv1.ResolveScopedCommentResponse, error) {
	return c.hub.ResolveScopedCommentForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetAuthAccount(ctx context.Context, in *pluginv1.GetAuthAccountRequest, _ ...grpc.CallOption) (*pluginv1.GetAuthAccountResponse, error) {
	return c.hub.GetAuthAccountForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) SaveAuthAccount(ctx context.Context, in *pluginv1.SaveAuthAccountRequest, _ ...grpc.CallOption) (*pluginv1.SaveAuthAccountResponse, error) {
	return c.hub.SaveAuthAccountForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ClearAuthAccount(ctx context.Context, in *pluginv1.ClearAuthAccountRequest, _ ...grpc.CallOption) (*pluginv1.ClearAuthAccountResponse, error) {
	return c.hub.ClearAuthAccountForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListGitCommits(ctx context.Context, in *pluginv1.ListGitCommitsRequest, _ ...grpc.CallOption) (*pluginv1.ListGitCommitsResponse, error) {
	return c.hub.ListGitCommitsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetGitCommitDetail(ctx context.Context, in *pluginv1.GetGitCommitDetailRequest, _ ...grpc.CallOption) (*pluginv1.GetGitCommitDetailResponse, error) {
	return c.hub.GetGitCommitDetailForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) GetGitCommitFileDiff(ctx context.Context, in *pluginv1.GetGitCommitFileDiffRequest, _ ...grpc.CallOption) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	return c.hub.GetGitCommitFileDiffForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) CompareGitRefs(ctx context.Context, in *pluginv1.CompareGitRefsRequest, _ ...grpc.CallOption) (*pluginv1.CompareGitRefsResponse, error) {
	return c.hub.CompareGitRefsForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) OpenPluginWindow(ctx context.Context, in *pluginv1.OpenPluginWindowRequest, _ ...grpc.CallOption) (*pluginv1.OpenPluginWindowResponse, error) {
	return c.hub.OpenPluginWindowForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) UpdatePluginWindow(ctx context.Context, in *pluginv1.UpdatePluginWindowRequest, _ ...grpc.CallOption) (*pluginv1.UpdatePluginWindowResponse, error) {
	return c.hub.UpdatePluginWindowForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ClosePluginWindow(ctx context.Context, in *pluginv1.ClosePluginWindowRequest, _ ...grpc.CallOption) (*pluginv1.ClosePluginWindowResponse, error) {
	return c.hub.ClosePluginWindowForAuth(ctx, c.auth, in)
}

func (c *inProcessHostCallbackClient) ListPluginWindows(ctx context.Context, in *pluginv1.ListPluginWindowsRequest, _ ...grpc.CallOption) (*pluginv1.ListPluginWindowsResponse, error) {
	return c.hub.ListPluginWindowsForAuth(ctx, c.auth, in)
}
