package plugin

import (
	"context"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/tetratelabs/wazero"
)

// ==============================
// 私有 WASM 域级 Host Functions 注册（与 gRPC 100% 同源）
// ==============================

func (w *WasmRuntime) registerWave1WasmHostBridges(builder wazero.HostModuleBuilder) {
	// 1. host.session_read@v1
	registerWasmHostBridge(w, builder, "host_get_session_context",
		func() *pluginv1.GetSessionContextRequest { return &pluginv1.GetSessionContextRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetSessionContextResponse {
			return &pluginv1.GetSessionContextResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetSessionContextRequest) (*pluginv1.GetSessionContextResponse, error) {
			return w.callback.GetSessionContextForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_session_runtime_state",
		func() *pluginv1.GetSessionRuntimeStateRequest { return &pluginv1.GetSessionRuntimeStateRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetSessionRuntimeStateResponse {
			return &pluginv1.GetSessionRuntimeStateResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetSessionRuntimeStateRequest) (*pluginv1.GetSessionRuntimeStateResponse, error) {
			return w.callback.GetSessionRuntimeStateForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_scoped_sessions",
		func() *pluginv1.ListScopedSessionsRequest { return &pluginv1.ListScopedSessionsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListScopedSessionsResponse {
			return &pluginv1.ListScopedSessionsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListScopedSessionsRequest) (*pluginv1.ListScopedSessionsResponse, error) {
			return w.callback.ListScopedSessionsForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_session_recap",
		func() *pluginv1.GetSessionRecapRequest { return &pluginv1.GetSessionRecapRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetSessionRecapResponse {
			return &pluginv1.GetSessionRecapResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetSessionRecapRequest) (*pluginv1.GetSessionRecapResponse, error) {
			return w.callback.GetSessionRecapForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_session_commands",
		func() *pluginv1.ListSessionCommandsRequest { return &pluginv1.ListSessionCommandsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListSessionCommandsResponse {
			return &pluginv1.ListSessionCommandsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListSessionCommandsRequest) (*pluginv1.ListSessionCommandsResponse, error) {
			return w.callback.ListSessionCommandsForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_sub_sessions",
		func() *pluginv1.ListSubSessionsRequest { return &pluginv1.ListSubSessionsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListSubSessionsResponse {
			return &pluginv1.ListSubSessionsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListSubSessionsRequest) (*pluginv1.ListSubSessionsResponse, error) {
			return w.callback.ListSubSessionsForAuth(ctx, auth, req)
		},
	)

	// 2. host.project@v1
	registerWasmHostBridge(w, builder, "host_get_project_topology",
		func() *pluginv1.GetProjectTopologyRequest { return &pluginv1.GetProjectTopologyRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetProjectTopologyResponse {
			return &pluginv1.GetProjectTopologyResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetProjectTopologyRequest) (*pluginv1.GetProjectTopologyResponse, error) {
			return w.callback.GetProjectTopologyForAuth(ctx, auth, req)
		},
	)

	// 3. host.workspace@v1 (read-only subset)
	registerWasmHostBridge(w, builder, "host_list_workspace_directory",
		func() *pluginv1.ListWorkspaceDirectoryRequest { return &pluginv1.ListWorkspaceDirectoryRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListWorkspaceDirectoryResponse {
			return &pluginv1.ListWorkspaceDirectoryResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListWorkspaceDirectoryRequest) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
			return w.callback.ListWorkspaceDirectoryForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_read_workspace_file",
		func() *pluginv1.ReadWorkspaceFileRequest { return &pluginv1.ReadWorkspaceFileRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ReadWorkspaceFileResponse {
			return &pluginv1.ReadWorkspaceFileResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReadWorkspaceFileRequest) (*pluginv1.ReadWorkspaceFileResponse, error) {
			return w.callback.ReadWorkspaceFileForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_complete_workspace_mention",
		func() *pluginv1.CompleteWorkspaceMentionRequest { return &pluginv1.CompleteWorkspaceMentionRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.CompleteWorkspaceMentionResponse {
			return &pluginv1.CompleteWorkspaceMentionResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.CompleteWorkspaceMentionRequest) (*pluginv1.CompleteWorkspaceMentionResponse, error) {
			return w.callback.CompleteWorkspaceMentionForAuth(ctx, auth, req)
		},
	)

	// 4. host.git@v1 (read-only subset)
	registerWasmHostBridge(w, builder, "host_get_git_summary",
		func() *pluginv1.GetGitSummaryRequest { return &pluginv1.GetGitSummaryRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetGitSummaryResponse {
			return &pluginv1.GetGitSummaryResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetGitSummaryRequest) (*pluginv1.GetGitSummaryResponse, error) {
			return w.callback.GetGitSummaryForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_workspace_file_diff",
		func() *pluginv1.GetWorkspaceFileDiffRequest { return &pluginv1.GetWorkspaceFileDiffRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetWorkspaceFileDiffResponse {
			return &pluginv1.GetWorkspaceFileDiffResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetWorkspaceFileDiffRequest) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
			return w.callback.GetWorkspaceFileDiffForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_worktree_topology",
		func() *pluginv1.ListWorktreeTopologyRequest { return &pluginv1.ListWorktreeTopologyRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListWorktreeTopologyResponse {
			return &pluginv1.ListWorktreeTopologyResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListWorktreeTopologyRequest) (*pluginv1.ListWorktreeTopologyResponse, error) {
			return w.callback.ListWorktreeTopologyForAuth(ctx, auth, req)
		},
	)

	// 5. host.usage@v1
	registerWasmHostBridge(w, builder, "host_get_usage_summary",
		func() *pluginv1.GetUsageSummaryRequest { return &pluginv1.GetUsageSummaryRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetUsageSummaryResponse {
			return &pluginv1.GetUsageSummaryResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetUsageSummaryRequest) (*pluginv1.GetUsageSummaryResponse, error) {
			return w.callback.GetUsageSummaryForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_provider_quota",
		func() *pluginv1.GetProviderQuotaRequest { return &pluginv1.GetProviderQuotaRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetProviderQuotaResponse {
			return &pluginv1.GetProviderQuotaResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetProviderQuotaRequest) (*pluginv1.GetProviderQuotaResponse, error) {
			return w.callback.GetProviderQuotaForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_request_quota_refresh",
		func() *pluginv1.RequestQuotaRefreshRequest { return &pluginv1.RequestQuotaRefreshRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.RequestQuotaRefreshResponse {
			return &pluginv1.RequestQuotaRefreshResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.RequestQuotaRefreshRequest) (*pluginv1.RequestQuotaRefreshResponse, error) {
			return w.callback.RequestQuotaRefreshForAuth(ctx, auth, req)
		},
	)

	// 6. host.catalog@v1
	registerWasmHostBridge(w, builder, "host_get_host_catalog",
		func() *pluginv1.GetHostCatalogRequest { return &pluginv1.GetHostCatalogRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetHostCatalogResponse {
			return &pluginv1.GetHostCatalogResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetHostCatalogRequest) (*pluginv1.GetHostCatalogResponse, error) {
			return w.callback.GetHostCatalogForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_resolve_model_metadata",
		func() *pluginv1.ResolveModelMetadataRequest { return &pluginv1.ResolveModelMetadataRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ResolveModelMetadataResponse {
			return &pluginv1.ResolveModelMetadataResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ResolveModelMetadataRequest) (*pluginv1.ResolveModelMetadataResponse, error) {
			return w.callback.ResolveModelMetadataForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_available_skills",
		func() *pluginv1.ListAvailableSkillsRequest { return &pluginv1.ListAvailableSkillsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListAvailableSkillsResponse {
			return &pluginv1.ListAvailableSkillsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListAvailableSkillsRequest) (*pluginv1.ListAvailableSkillsResponse, error) {
			return w.callback.ListAvailableSkillsForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_read_skill_resource",
		func() *pluginv1.ReadSkillResourceRequest { return &pluginv1.ReadSkillResourceRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ReadSkillResourceResponse {
			return &pluginv1.ReadSkillResourceResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReadSkillResourceRequest) (*pluginv1.ReadSkillResourceResponse, error) {
			return w.callback.ReadSkillResourceForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_mcp_catalog",
		func() *pluginv1.ListMcpCatalogRequest { return &pluginv1.ListMcpCatalogRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListMcpCatalogResponse {
			return &pluginv1.ListMcpCatalogResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListMcpCatalogRequest) (*pluginv1.ListMcpCatalogResponse, error) {
			return w.callback.ListMcpCatalogForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_background_task_status",
		func() *pluginv1.ListBackgroundTaskStatusRequest { return &pluginv1.ListBackgroundTaskStatusRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListBackgroundTaskStatusResponse {
			return &pluginv1.ListBackgroundTaskStatusResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListBackgroundTaskStatusRequest) (*pluginv1.ListBackgroundTaskStatusResponse, error) {
			return w.callback.ListBackgroundTaskStatusForAuth(ctx, auth, req)
		},
	)
}

func (w *WasmRuntime) registerWave2WasmHostBridges(builder wazero.HostModuleBuilder) {
	// host.events@v1
	registerWasmHostBridge(w, builder, "host_update_event_subscription",
		func() *pluginv1.UpdateEventSubscriptionRequest { return &pluginv1.UpdateEventSubscriptionRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.UpdateEventSubscriptionResponse {
			return &pluginv1.UpdateEventSubscriptionResponse{Ok: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.UpdateEventSubscriptionRequest) (*pluginv1.UpdateEventSubscriptionResponse, error) {
			return w.callback.UpdateEventSubscriptionForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_event_recovery_state",
		func() *pluginv1.GetEventRecoveryStateRequest { return &pluginv1.GetEventRecoveryStateRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetEventRecoveryStateResponse {
			return &pluginv1.GetEventRecoveryStateResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetEventRecoveryStateRequest) (*pluginv1.GetEventRecoveryStateResponse, error) {
			return w.callback.GetEventRecoveryStateForAuth(ctx, auth, req)
		},
	)

	// host.session_delivery@v1
	registerWasmHostBridge(w, builder, "host_deliver_session_turn",
		func() *pluginv1.DeliverSessionTurnRequest { return &pluginv1.DeliverSessionTurnRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.DeliverSessionTurnResponse {
			return &pluginv1.DeliverSessionTurnResponse{Ok: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.DeliverSessionTurnRequest) (*pluginv1.DeliverSessionTurnResponse, error) {
			return w.callback.DeliverSessionTurnForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_delivery_result",
		func() *pluginv1.GetDeliveryResultRequest { return &pluginv1.GetDeliveryResultRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetDeliveryResultResponse {
			return &pluginv1.GetDeliveryResultResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetDeliveryResultRequest) (*pluginv1.GetDeliveryResultResponse, error) {
			return w.callback.GetDeliveryResultForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_delivery_queue",
		func() *pluginv1.GetDeliveryQueueRequest { return &pluginv1.GetDeliveryQueueRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetDeliveryQueueResponse {
			return &pluginv1.GetDeliveryQueueResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetDeliveryQueueRequest) (*pluginv1.GetDeliveryQueueResponse, error) {
			return w.callback.GetDeliveryQueueForAuth(ctx, auth, req)
		},
	)
}

func (w *WasmRuntime) registerWave4WasmHostBridges(builder wazero.HostModuleBuilder) {
	registerWasmHostBridge(w, builder, "host_propose_workspace_edit",
		func() *pluginv1.ProposeWorkspaceEditRequest { return &pluginv1.ProposeWorkspaceEditRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ProposeWorkspaceEditResponse {
			return &pluginv1.ProposeWorkspaceEditResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ProposeWorkspaceEditRequest) (*pluginv1.ProposeWorkspaceEditResponse, error) {
			return w.callback.ProposeWorkspaceEditForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_apply_approved_workspace_edit",
		func() *pluginv1.ApplyApprovedWorkspaceEditRequest {
			return &pluginv1.ApplyApprovedWorkspaceEditRequest{}
		},
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ApplyApprovedWorkspaceEditResponse {
			return &pluginv1.ApplyApprovedWorkspaceEditResponse{Applied: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ApplyApprovedWorkspaceEditRequest) (*pluginv1.ApplyApprovedWorkspaceEditResponse, error) {
			return w.callback.ApplyApprovedWorkspaceEditForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_request_git_operation",
		func() *pluginv1.RequestGitOperationRequest { return &pluginv1.RequestGitOperationRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.RequestGitOperationResponse {
			return &pluginv1.RequestGitOperationResponse{Executed: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
			return w.callback.RequestGitOperationForAuth(ctx, auth, req)
		},
	)
}

func (w *WasmRuntime) registerArtifactWasmHostBridges(builder wazero.HostModuleBuilder) {
	// host.artifact@v1（全部 10 项全 Unary 作用域回调，永不暴露 EraseArtifact）。
	registerWasmHostBridge(w, builder, "host_list_scoped_artifacts",
		func() *pluginv1.ListScopedArtifactsRequest { return &pluginv1.ListScopedArtifactsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListScopedArtifactsResponse {
			return &pluginv1.ListScopedArtifactsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListScopedArtifactsRequest) (*pluginv1.ListScopedArtifactsResponse, error) {
			return w.callback.ListScopedArtifactsForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_scoped_artifact",
		func() *pluginv1.GetScopedArtifactRequest { return &pluginv1.GetScopedArtifactRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetScopedArtifactResponse {
			return &pluginv1.GetScopedArtifactResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetScopedArtifactRequest) (*pluginv1.GetScopedArtifactResponse, error) {
			return w.callback.GetScopedArtifactForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_scoped_artifact_version",
		func() *pluginv1.GetScopedArtifactVersionRequest { return &pluginv1.GetScopedArtifactVersionRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetScopedArtifactVersionResponse {
			return &pluginv1.GetScopedArtifactVersionResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetScopedArtifactVersionRequest) (*pluginv1.GetScopedArtifactVersionResponse, error) {
			return w.callback.GetScopedArtifactVersionForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_read_artifact_blob_chunk",
		func() *pluginv1.ReadArtifactBlobChunkRequest { return &pluginv1.ReadArtifactBlobChunkRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ReadArtifactBlobChunkResponse {
			return &pluginv1.ReadArtifactBlobChunkResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReadArtifactBlobChunkRequest) (*pluginv1.ReadArtifactBlobChunkResponse, error) {
			return w.callback.ReadArtifactBlobChunkForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_upload_plugin_artifact_blob_chunk",
		func() *pluginv1.UploadPluginArtifactBlobChunkRequest {
			return &pluginv1.UploadPluginArtifactBlobChunkRequest{}
		},
		func(e *pluginv1.PluginErrorInfo) *pluginv1.UploadPluginArtifactBlobChunkResponse {
			return &pluginv1.UploadPluginArtifactBlobChunkResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.UploadPluginArtifactBlobChunkRequest) (*pluginv1.UploadPluginArtifactBlobChunkResponse, error) {
			return w.callback.UploadPluginArtifactBlobChunkForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_create_plugin_artifact",
		func() *pluginv1.CreatePluginArtifactRequest { return &pluginv1.CreatePluginArtifactRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.CreatePluginArtifactResponse {
			return &pluginv1.CreatePluginArtifactResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.CreatePluginArtifactRequest) (*pluginv1.CreatePluginArtifactResponse, error) {
			return w.callback.CreatePluginArtifactForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_update_plugin_artifact",
		func() *pluginv1.UpdatePluginArtifactRequest { return &pluginv1.UpdatePluginArtifactRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.UpdatePluginArtifactResponse {
			return &pluginv1.UpdatePluginArtifactResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.UpdatePluginArtifactRequest) (*pluginv1.UpdatePluginArtifactResponse, error) {
			return w.callback.UpdatePluginArtifactForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_scoped_comments",
		func() *pluginv1.ListScopedCommentsRequest { return &pluginv1.ListScopedCommentsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListScopedCommentsResponse {
			return &pluginv1.ListScopedCommentsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListScopedCommentsRequest) (*pluginv1.ListScopedCommentsResponse, error) {
			return w.callback.ListScopedCommentsForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_reply_scoped_comment",
		func() *pluginv1.ReplyScopedCommentRequest { return &pluginv1.ReplyScopedCommentRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ReplyScopedCommentResponse {
			return &pluginv1.ReplyScopedCommentResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReplyScopedCommentRequest) (*pluginv1.ReplyScopedCommentResponse, error) {
			return w.callback.ReplyScopedCommentForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_resolve_scoped_comment",
		func() *pluginv1.ResolveScopedCommentRequest { return &pluginv1.ResolveScopedCommentRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ResolveScopedCommentResponse {
			return &pluginv1.ResolveScopedCommentResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ResolveScopedCommentRequest) (*pluginv1.ResolveScopedCommentResponse, error) {
			return w.callback.ResolveScopedCommentForAuth(ctx, auth, req)
		},
	)
}

func (w *WasmRuntime) registerWave5WasmHostBridges(builder wazero.HostModuleBuilder) {
	// 1. host.auth@v1（脱敏账号元信息与 0600 隔离凭据原子写盘）
	registerWasmHostBridge(w, builder, "host_get_auth_account",
		func() *pluginv1.GetAuthAccountRequest { return &pluginv1.GetAuthAccountRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetAuthAccountResponse {
			return &pluginv1.GetAuthAccountResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetAuthAccountRequest) (*pluginv1.GetAuthAccountResponse, error) {
			return w.callback.GetAuthAccountForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_save_auth_account",
		func() *pluginv1.SaveAuthAccountRequest { return &pluginv1.SaveAuthAccountRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.SaveAuthAccountResponse {
			return &pluginv1.SaveAuthAccountResponse{Ok: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.SaveAuthAccountRequest) (*pluginv1.SaveAuthAccountResponse, error) {
			return w.callback.SaveAuthAccountForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_clear_auth_account",
		func() *pluginv1.ClearAuthAccountRequest { return &pluginv1.ClearAuthAccountRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ClearAuthAccountResponse {
			return &pluginv1.ClearAuthAccountResponse{Ok: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ClearAuthAccountRequest) (*pluginv1.ClearAuthAccountResponse, error) {
			return w.callback.ClearAuthAccountForAuth(ctx, auth, req)
		},
	)

	// 2. host.git@v1 只读提交历史、单提交详情/Diff 与引用三点对比扩展（design/0078 v2）
	registerWasmHostBridge(w, builder, "host_list_git_commits",
		func() *pluginv1.ListGitCommitsRequest { return &pluginv1.ListGitCommitsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListGitCommitsResponse {
			return &pluginv1.ListGitCommitsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListGitCommitsRequest) (*pluginv1.ListGitCommitsResponse, error) {
			return w.callback.ListGitCommitsForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_git_commit_detail",
		func() *pluginv1.GetGitCommitDetailRequest { return &pluginv1.GetGitCommitDetailRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetGitCommitDetailResponse {
			return &pluginv1.GetGitCommitDetailResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetGitCommitDetailRequest) (*pluginv1.GetGitCommitDetailResponse, error) {
			return w.callback.GetGitCommitDetailForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_get_git_commit_file_diff",
		func() *pluginv1.GetGitCommitFileDiffRequest { return &pluginv1.GetGitCommitFileDiffRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.GetGitCommitFileDiffResponse {
			return &pluginv1.GetGitCommitFileDiffResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetGitCommitFileDiffRequest) (*pluginv1.GetGitCommitFileDiffResponse, error) {
			return w.callback.GetGitCommitFileDiffForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_compare_git_refs",
		func() *pluginv1.CompareGitRefsRequest { return &pluginv1.CompareGitRefsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.CompareGitRefsResponse {
			return &pluginv1.CompareGitRefsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.CompareGitRefsRequest) (*pluginv1.CompareGitRefsResponse, error) {
			return w.callback.CompareGitRefsForAuth(ctx, auth, req)
		},
	)
}

func (w *WasmRuntime) registerWave6WasmHostBridges(builder wazero.HostModuleBuilder) {
	// host.window@v1（独立窗口与自由悬浮表面动态控制，4 项全 Unary 无阻塞回调，design/0091）。
	registerWasmHostBridge(w, builder, "host_open_plugin_window",
		func() *pluginv1.OpenPluginWindowRequest { return &pluginv1.OpenPluginWindowRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.OpenPluginWindowResponse {
			return &pluginv1.OpenPluginWindowResponse{Ok: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.OpenPluginWindowRequest) (*pluginv1.OpenPluginWindowResponse, error) {
			return w.callback.OpenPluginWindowForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_update_plugin_window",
		func() *pluginv1.UpdatePluginWindowRequest { return &pluginv1.UpdatePluginWindowRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.UpdatePluginWindowResponse {
			return &pluginv1.UpdatePluginWindowResponse{Ok: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.UpdatePluginWindowRequest) (*pluginv1.UpdatePluginWindowResponse, error) {
			return w.callback.UpdatePluginWindowForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_close_plugin_window",
		func() *pluginv1.ClosePluginWindowRequest { return &pluginv1.ClosePluginWindowRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ClosePluginWindowResponse {
			return &pluginv1.ClosePluginWindowResponse{Ok: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ClosePluginWindowRequest) (*pluginv1.ClosePluginWindowResponse, error) {
			return w.callback.ClosePluginWindowForAuth(ctx, auth, req)
		},
	)
	registerWasmHostBridge(w, builder, "host_list_plugin_windows",
		func() *pluginv1.ListPluginWindowsRequest { return &pluginv1.ListPluginWindowsRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ListPluginWindowsResponse {
			return &pluginv1.ListPluginWindowsResponse{Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListPluginWindowsRequest) (*pluginv1.ListPluginWindowsResponse, error) {
			return w.callback.ListPluginWindowsForAuth(ctx, auth, req)
		},
	)
}

func (w *WasmRuntime) registerToolProgressWasmHostBridge(builder wazero.HostModuleBuilder) {
	// ai.tools@v1 执行期高频实时进度上报（第 61 项全 Unary 回调，design/0097）。
	registerWasmHostBridge(w, builder, "host_report_tool_progress",
		func() *pluginv1.ReportToolProgressRequest { return &pluginv1.ReportToolProgressRequest{} },
		func(e *pluginv1.PluginErrorInfo) *pluginv1.ReportToolProgressResponse {
			return &pluginv1.ReportToolProgressResponse{Accepted: false, Error: e}
		},
		func(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ReportToolProgressRequest) (*pluginv1.ReportToolProgressResponse, error) {
			return w.callback.ReportToolProgressForAuth(ctx, auth, req)
		},
	)
}
