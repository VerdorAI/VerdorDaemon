package pluginsdk

import (
	"context"
	"fmt"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出宿主领域子客户端访问入口
// ==============================

// Storage 返回 `host.storage@v1` 私有非敏感存储与日志上报领域客户端。
func (c *HostClient) Storage() *StorageClient { return &StorageClient{host: c} }

// Session 返回 `host.session_read@v1` 会话只读业务域客户端。
func (c *HostClient) Session() *SessionReadClient { return &SessionReadClient{host: c} }

// Delivery 返回 `host.session_delivery@v1` 受控会话投递领域客户端。
func (c *HostClient) Delivery() *SessionDeliveryClient { return &SessionDeliveryClient{host: c} }

// Workspace 返回 `host.workspace@v1` 授权工作区读写与 Mention 领域客户端。
func (c *HostClient) Workspace() *WorkspaceClient { return &WorkspaceClient{host: c} }

// Git 返回 `host.git@v1` 授权仓库 Git 状态、Diff、Worktree 与受控操作领域客户端。
func (c *HostClient) Git() *GitClient { return &GitClient{host: c} }

// Project 返回 `host.project@v1` 虚拟项目拓扑只读领域客户端。
func (c *HostClient) Project() *ProjectClient { return &ProjectClient{host: c} }

// Usage 返回 `host.usage@v1` 用量汇总与配额窗口领域客户端。
func (c *HostClient) Usage() *UsageClient { return &UsageClient{host: c} }

// Catalog 返回 `host.catalog@v1` 宿主生态目录只读领域客户端。
func (c *HostClient) Catalog() *CatalogClient { return &CatalogClient{host: c} }

// Events 返回 `host.events@v1` 统一事件订阅领域客户端。
func (c *HostClient) Events() *EventsClient { return &EventsClient{host: c} }

// Artifact 返回 `host.artifact@v1` 作用域产物与评论读写领域客户端（全 Unary）。
func (c *HostClient) Artifact() *ArtifactClient { return &ArtifactClient{host: c} }

// Auth 返回 `host.auth@v1` 脱敏账号元信息与 0600 隔离凭据原子落盘领域客户端。
func (c *HostClient) Auth() *AuthClient { return &AuthClient{host: c} }

// Window 返回 `host.window@v1` 独立自由面板与悬浮挂件窗口动态生命周期领域客户端。
func (c *HostClient) Window() *WindowClient { return &WindowClient{host: c} }

// ReportToolProgress 在活跃 CallTool 执行窗口内向当前会话推送结构化实时进度与子步骤轨迹（design/0097）。
//
// 对 nil 接收器、未连接桩、空 execution_id 或旧宿主返回的 codes.Unimplemented 均以非致命方式静默降级，
// 返回 Accepted=false 且 err=nil，保障旧宿主与离线单测环境下工具主业务结果不受影响。
func (c *HostClient) ReportToolProgress(ctx context.Context, req *pluginv1.ReportToolProgressRequest) (*pluginv1.ReportToolProgressResponse, error) {
	if c == nil || c.client == nil || req == nil || strings.TrimSpace(req.GetExecutionId()) == "" {
		return &pluginv1.ReportToolProgressResponse{Accepted: false}, nil
	}
	resp, err := c.client.ReportToolProgress(c.withToken(ctx), req)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return &pluginv1.ReportToolProgressResponse{Accepted: false}, nil
		}
		return nil, err
	}
	if resp == nil {
		return &pluginv1.ReportToolProgressResponse{Accepted: false}, nil
	}
	return resp, nil
}

// ==============================
// StorageClient（host.storage@v1）
// ==============================

// StorageClient 封装插件私有非敏感设置存储（CAS + 配额）与日志上报回调。
type StorageClient struct {
	host *HostClient
}

// GetSetting 读取当前插件隔离目录中的非密文 JSON 配置项。
func (s *StorageClient) GetSetting(ctx context.Context, key string) (string, bool, error) {
	return s.host.GetSetting(ctx, key)
}

// SetSetting 写入或更新插件私有非敏感配置项，可选携带 expectedRevision 执行 CAS 乐观锁保护。
func (s *StorageClient) SetSetting(ctx context.Context, req *pluginv1.SetSettingRequest) (*pluginv1.SetSettingResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.SetSetting(s.host.withToken(ctx), req)
}

// DeleteSetting 删除指定键名的插件私有配置项，可选携带 expectedRevision 执行 CAS 校验。
func (s *StorageClient) DeleteSetting(ctx context.Context, req *pluginv1.DeleteSettingRequest) (*pluginv1.DeleteSettingResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.DeleteSetting(s.host.withToken(ctx), req)
}

// ListSettings 分页列举当前插件私有存储空间下的配置键、版本号与配额使用情况。
func (s *StorageClient) ListSettings(ctx context.Context, req *pluginv1.ListSettingsRequest) (*pluginv1.ListSettingsResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.ListSettings(s.host.withToken(ctx), req)
}

// EmitLog 上报一条结构化插件运行日志至宿主 L3 诊断视图。
func (s *StorageClient) EmitLog(ctx context.Context, req *pluginv1.EmitPluginLogRequest) (*pluginv1.EmitPluginLogResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.EmitPluginLog(s.host.withToken(ctx), req)
}

// ==============================
// SessionReadClient & SessionDeliveryClient
// ==============================

// SessionReadClient 封装 `host.session_read@v1` 会话只读业务域回调。
type SessionReadClient struct {
	host *HostClient
}

// GetContext 查询授权会话脱敏元数据上下文。
func (s *SessionReadClient) GetContext(ctx context.Context, req *pluginv1.GetSessionContextRequest) (*pluginv1.GetSessionContextResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.GetSessionContext(s.host.withToken(ctx), req)
}

// GetRuntimeState 查询授权会话的权威运行态（phase、运行中标志、排队计数等）。
func (s *SessionReadClient) GetRuntimeState(ctx context.Context, req *pluginv1.GetSessionRuntimeStateRequest) (*pluginv1.GetSessionRuntimeStateResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.GetSessionRuntimeState(s.host.withToken(ctx), req)
}

// ListScopedSessions 列举当前授权项目作用域内的脱敏会话摘要列表。
func (s *SessionReadClient) ListScopedSessions(ctx context.Context, req *pluginv1.ListScopedSessionsRequest) (*pluginv1.ListScopedSessionsResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.ListScopedSessions(s.host.withToken(ctx), req)
}

// GetRecap 读取授权会话的 Recap 摘要信息。
func (s *SessionReadClient) GetRecap(ctx context.Context, req *pluginv1.GetSessionRecapRequest) (*pluginv1.GetSessionRecapResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.GetSessionRecap(s.host.withToken(ctx), req)
}

// ListCommands 列举当前会话可见的命令清单。
func (s *SessionReadClient) ListCommands(ctx context.Context, req *pluginv1.ListSessionCommandsRequest) (*pluginv1.ListSessionCommandsResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.ListSessionCommands(s.host.withToken(ctx), req)
}

// ListSubSessions 查询授权父会话下派生的 SubSession 只读状态树。
func (s *SessionReadClient) ListSubSessions(ctx context.Context, req *pluginv1.ListSubSessionsRequest) (*pluginv1.ListSubSessionsResponse, error) {
	if err := s.host.requireConnected(); err != nil {
		return nil, err
	}
	return s.host.client.ListSubSessions(s.host.withToken(ctx), req)
}

// SessionDeliveryClient 封装 `host.session_delivery@v1` 受控投递回调。
type SessionDeliveryClient struct {
	host *HostClient
}

// DeliverTurn 以 AUTO 或 ENQUEUE 意图向授权会话提交带幂等键的受控回合投递。
func (d *SessionDeliveryClient) DeliverTurn(ctx context.Context, req *pluginv1.DeliverSessionTurnRequest) (*pluginv1.DeliverSessionTurnResponse, error) {
	if err := d.host.requireConnected(); err != nil {
		return nil, err
	}
	return d.host.client.DeliverSessionTurn(d.host.withToken(ctx), req)
}

// GetResult 查询本插件提交的指定投递结果。
func (d *SessionDeliveryClient) GetResult(ctx context.Context, req *pluginv1.GetDeliveryResultRequest) (*pluginv1.GetDeliveryResultResponse, error) {
	if err := d.host.requireConnected(); err != nil {
		return nil, err
	}
	return d.host.client.GetDeliveryResult(d.host.withToken(ctx), req)
}

// GetQueue 查询授权会话的脱敏投递队列（仅返回本插件自有明细与他人排队计数）。
func (d *SessionDeliveryClient) GetQueue(ctx context.Context, req *pluginv1.GetDeliveryQueueRequest) (*pluginv1.GetDeliveryQueueResponse, error) {
	if err := d.host.requireConnected(); err != nil {
		return nil, err
	}
	return d.host.client.GetDeliveryQueue(d.host.withToken(ctx), req)
}

// ==============================
// WorkspaceClient、GitClient 与 ProjectClient
// ==============================

// WorkspaceClient 封装 `host.workspace@v1` 受控文件读写与 Mention 补全回调。
type WorkspaceClient struct {
	host *HostClient
}

// ListDirectory 列举授权 Mount 内指定相对路径下的受控目录项。
func (w *WorkspaceClient) ListDirectory(ctx context.Context, req *pluginv1.ListWorkspaceDirectoryRequest) (*pluginv1.ListWorkspaceDirectoryResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.ListWorkspaceDirectory(w.host.withToken(ctx), req)
}

// ReadFile 限长读取授权 Mount 内的非敏感文件内容与 SHA-256 摘要。
func (w *WorkspaceClient) ReadFile(ctx context.Context, req *pluginv1.ReadWorkspaceFileRequest) (*pluginv1.ReadWorkspaceFileResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.ReadWorkspaceFile(w.host.withToken(ctx), req)
}

// CompleteMention 在授权 Mount 内执行文件路径 Mention 补全。
func (w *WorkspaceClient) CompleteMention(ctx context.Context, req *pluginv1.CompleteWorkspaceMentionRequest) (*pluginv1.CompleteWorkspaceMentionResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.CompleteWorkspaceMention(w.host.withToken(ctx), req)
}

// ProposeEdit 提交两阶段文件修改建议，生成宿主审批单与 Diff 预览。
func (w *WorkspaceClient) ProposeEdit(ctx context.Context, req *pluginv1.ProposeWorkspaceEditRequest) (*pluginv1.ProposeWorkspaceEditResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.ProposeWorkspaceEdit(w.host.withToken(ctx), req)
}

// ApplyApprovedEdit 应用已获宿主用户批准的文件修改建议（含 expected_sha256 CAS 保护）。
func (w *WorkspaceClient) ApplyApprovedEdit(ctx context.Context, req *pluginv1.ApplyApprovedWorkspaceEditRequest) (*pluginv1.ApplyApprovedWorkspaceEditResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.ApplyApprovedWorkspaceEdit(w.host.withToken(ctx), req)
}

// GitClient 封装 `host.git@v1` 授权仓库 Git 摘要、Diff、Worktree 与受控写操作回调。
type GitClient struct {
	host *HostClient
}

// GetSummary 查询授权 Mount 的 Git 状态摘要与未推送提交列表。
func (g *GitClient) GetSummary(ctx context.Context, req *pluginv1.GetGitSummaryRequest) (*pluginv1.GetGitSummaryResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.GetGitSummary(g.host.withToken(ctx), req)
}

// GetFileDiff 查询授权 Mount 内单文件的限长 Unified Diff。
func (g *GitClient) GetFileDiff(ctx context.Context, req *pluginv1.GetWorkspaceFileDiffRequest) (*pluginv1.GetWorkspaceFileDiffResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.GetWorkspaceFileDiff(g.host.withToken(ctx), req)
}

// ListWorktrees 查询授权仓库脱敏后的 Worktree 逻辑别名拓扑。
func (g *GitClient) ListWorktrees(ctx context.Context, req *pluginv1.ListWorktreeTopologyRequest) (*pluginv1.ListWorktreeTopologyResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.ListWorktreeTopology(g.host.withToken(ctx), req)
}

// RequestOperation 发起经宿主审批与 HEAD 校验的受控 Git 操作（stage / commit / worktree_create）。
func (g *GitClient) RequestOperation(ctx context.Context, req *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.RequestGitOperation(g.host.withToken(ctx), req)
}

// ListCommits 分页查询授权 Mount 的只读提交历史（自动过滤 refs/verdor/* 内部快照引用）。
func (g *GitClient) ListCommits(ctx context.Context, req *pluginv1.ListGitCommitsRequest) (*pluginv1.ListGitCommitsResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.ListGitCommits(g.host.withToken(ctx), req)
}

// GetCommitDetail 查询授权 Mount 内单次提交的元数据、提交说明与变更文件清单。
func (g *GitClient) GetCommitDetail(ctx context.Context, req *pluginv1.GetGitCommitDetailRequest) (*pluginv1.GetGitCommitDetailResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.GetGitCommitDetail(g.host.withToken(ctx), req)
}

// GetCommitFileDiff 查询授权 Mount 内单次提交中指定相对路径文件的限长 Unified Diff。
func (g *GitClient) GetCommitFileDiff(ctx context.Context, req *pluginv1.GetGitCommitFileDiffRequest) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.GetGitCommitFileDiff(g.host.withToken(ctx), req)
}

// CompareRefs 执行授权 Mount 内 baseRef...headRef 本地三点对比，返回领先/落后统计、提交序列与变更文件清单。
func (g *GitClient) CompareRefs(ctx context.Context, req *pluginv1.CompareGitRefsRequest) (*pluginv1.CompareGitRefsResponse, error) {
	if err := g.host.requireConnected(); err != nil {
		return nil, err
	}
	return g.host.client.CompareGitRefs(g.host.withToken(ctx), req)
}

// ProjectClient 封装 `host.project@v1` 虚拟项目拓扑只读回调。
type ProjectClient struct {
	host *HostClient
}

// GetTopology 查询当前授权虚拟项目的多仓逻辑挂载拓扑（不含宿主机物理路径）。
func (p *ProjectClient) GetTopology(ctx context.Context, req *pluginv1.GetProjectTopologyRequest) (*pluginv1.GetProjectTopologyResponse, error) {
	if err := p.host.requireConnected(); err != nil {
		return nil, err
	}
	return p.host.client.GetProjectTopology(p.host.withToken(ctx), req)
}

// ==============================
// UsageClient、CatalogClient 与 EventsClient
// ==============================

// UsageClient 封装 `host.usage@v1` 用量与配额窗口回调。
type UsageClient struct {
	host *HostClient
}

// GetSummary 按作用域查询聚合用量统计。
func (u *UsageClient) GetSummary(ctx context.Context, req *pluginv1.GetUsageSummaryRequest) (*pluginv1.GetUsageSummaryResponse, error) {
	if err := u.host.requireConnected(); err != nil {
		return nil, err
	}
	return u.host.client.GetUsageSummary(u.host.withToken(ctx), req)
}

// GetProviderQuota 查询已剥离敏感账号与诊断码的 Provider 配额窗口。
func (u *UsageClient) GetProviderQuota(ctx context.Context, req *pluginv1.GetProviderQuotaRequest) (*pluginv1.GetProviderQuotaResponse, error) {
	if err := u.host.requireConnected(); err != nil {
		return nil, err
	}
	return u.host.client.GetProviderQuota(u.host.withToken(ctx), req)
}

// RequestQuotaRefresh 请求受宿主冷却限流保护的配额窗口刷新。
func (u *UsageClient) RequestQuotaRefresh(ctx context.Context, req *pluginv1.RequestQuotaRefreshRequest) (*pluginv1.RequestQuotaRefreshResponse, error) {
	if err := u.host.requireConnected(); err != nil {
		return nil, err
	}
	return u.host.client.RequestQuotaRefresh(u.host.withToken(ctx), req)
}

// CatalogClient 封装 `host.catalog@v1` 宿主生态只读目录回调。
type CatalogClient struct {
	host *HostClient
}

// GetHostCatalog 查询宿主能力、可用 Harness 与本地缓存 Provider 目录。
func (c *CatalogClient) GetHostCatalog(ctx context.Context, req *pluginv1.GetHostCatalogRequest) (*pluginv1.GetHostCatalogResponse, error) {
	if err := c.host.requireConnected(); err != nil {
		return nil, err
	}
	return c.host.client.GetHostCatalog(c.host.withToken(ctx), req)
}

// ResolveModelMetadata 仅从宿主本地缓存解析模型上下文窗口与特性元数据。
func (c *CatalogClient) ResolveModelMetadata(ctx context.Context, req *pluginv1.ResolveModelMetadataRequest) (*pluginv1.ResolveModelMetadataResponse, error) {
	if err := c.host.requireConnected(); err != nil {
		return nil, err
	}
	return c.host.client.ResolveModelMetadata(c.host.withToken(ctx), req)
}

// ListAvailableSkills 列举当前会话作用域内可见的 Skill 摘要列表。
func (c *CatalogClient) ListAvailableSkills(ctx context.Context, req *pluginv1.ListAvailableSkillsRequest) (*pluginv1.ListAvailableSkillsResponse, error) {
	if err := c.host.requireConnected(); err != nil {
		return nil, err
	}
	return c.host.client.ListAvailableSkills(c.host.withToken(ctx), req)
}

// ReadSkillResource 读取指定可见 Skill 的文档内容。
func (c *CatalogClient) ReadSkillResource(ctx context.Context, req *pluginv1.ReadSkillResourceRequest) (*pluginv1.ReadSkillResourceResponse, error) {
	if err := c.host.requireConnected(); err != nil {
		return nil, err
	}
	return c.host.client.ReadSkillResource(c.host.withToken(ctx), req)
}

// ListMcpCatalog 查询已脱敏的 MCP 服务器健康状态与工具名摘要。
func (c *CatalogClient) ListMcpCatalog(ctx context.Context, req *pluginv1.ListMcpCatalogRequest) (*pluginv1.ListMcpCatalogResponse, error) {
	if err := c.host.requireConnected(); err != nil {
		return nil, err
	}
	return c.host.client.ListMcpCatalog(c.host.withToken(ctx), req)
}

// ListBackgroundTaskStatus 查询授权作用域内脱敏的后台任务状态（不含原始命令与 PTY 输出）。
func (c *CatalogClient) ListBackgroundTaskStatus(ctx context.Context, req *pluginv1.ListBackgroundTaskStatusRequest) (*pluginv1.ListBackgroundTaskStatusResponse, error) {
	if err := c.host.requireConnected(); err != nil {
		return nil, err
	}
	return c.host.client.ListBackgroundTaskStatus(c.host.withToken(ctx), req)
}

// EventsClient 封装 `host.events@v1` 统一事件订阅回调。
type EventsClient struct {
	host *HostClient
}

// UpdateSubscription 更新当前插件订阅的显式事件域集合并协商游标恢复状态。
func (e *EventsClient) UpdateSubscription(ctx context.Context, req *pluginv1.UpdateEventSubscriptionRequest) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	if err := e.host.requireConnected(); err != nil {
		return nil, err
	}
	return e.host.client.UpdateEventSubscription(e.host.withToken(ctx), req)
}

// GetRecoveryState 查询当前插件事件邮箱的游标、积压长度与缺口恢复信息。
func (e *EventsClient) GetRecoveryState(ctx context.Context, req *pluginv1.GetEventRecoveryStateRequest) (*pluginv1.GetEventRecoveryStateResponse, error) {
	if err := e.host.requireConnected(); err != nil {
		return nil, err
	}
	return e.host.client.GetEventRecoveryState(e.host.withToken(ctx), req)
}

// ==============================
// ArtifactClient（host.artifact@v1 · 全 Unary）
// ==============================

// ArtifactClient 封装 `host.artifact@v1` 作用域产物与统一评论回调（全 Unary，不含硬抹除）。
type ArtifactClient struct {
	host *HostClient
}

// ListScopedArtifacts 列举当前调用作用域内对插件可见的产物摘要列表。
func (a *ArtifactClient) ListScopedArtifacts(ctx context.Context, req *pluginv1.ListScopedArtifactsRequest) (*pluginv1.ListScopedArtifactsResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.ListScopedArtifacts(a.host.withToken(ctx), req)
}

// GetScopedArtifact 读取当前作用域内指定产物的元数据与最新版本信息。
func (a *ArtifactClient) GetScopedArtifact(ctx context.Context, req *pluginv1.GetScopedArtifactRequest) (*pluginv1.GetScopedArtifactResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.GetScopedArtifact(a.host.withToken(ctx), req)
}

// GetScopedArtifactVersion 读取当前作用域内指定产物的特定历史版本清单与元数据。
func (a *ArtifactClient) GetScopedArtifactVersion(ctx context.Context, req *pluginv1.GetScopedArtifactVersionRequest) (*pluginv1.GetScopedArtifactVersionResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.GetScopedArtifactVersion(a.host.withToken(ctx), req)
}

// ReadBlobChunk 按不超过 1 MiB 的分片顺序只读拉取产物 CAS 二进制内容块。
func (a *ArtifactClient) ReadBlobChunk(ctx context.Context, req *pluginv1.ReadArtifactBlobChunkRequest) (*pluginv1.ReadArtifactBlobChunkResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.ReadArtifactBlobChunk(a.host.withToken(ctx), req)
}

// UploadBlobChunk 上传单个产物二进制内容分片至宿主暂存区，供后续创建或更新产物引用。
func (a *ArtifactClient) UploadBlobChunk(ctx context.Context, req *pluginv1.UploadPluginArtifactBlobChunkRequest) (*pluginv1.UploadPluginArtifactBlobChunkResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.UploadPluginArtifactBlobChunk(a.host.withToken(ctx), req)
}

// CreateArtifact 在当前调用作用域内创建新产物并提交初始版本文件清单。
func (a *ArtifactClient) CreateArtifact(ctx context.Context, req *pluginv1.CreatePluginArtifactRequest) (*pluginv1.CreatePluginArtifactResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.CreatePluginArtifact(a.host.withToken(ctx), req)
}

// UpdateArtifact 为当前作用域内已有产物提交新版本快照（不静默写回关联工作区文件）。
func (a *ArtifactClient) UpdateArtifact(ctx context.Context, req *pluginv1.UpdatePluginArtifactRequest) (*pluginv1.UpdatePluginArtifactResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.UpdatePluginArtifact(a.host.withToken(ctx), req)
}

// ListScopedComments 列举当前作用域内目标产物关联的评论线程与消息列表。
func (a *ArtifactClient) ListScopedComments(ctx context.Context, req *pluginv1.ListScopedCommentsRequest) (*pluginv1.ListScopedCommentsResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.ListScopedComments(a.host.withToken(ctx), req)
}

// ReplyScopedComment 向当前作用域内的指定评论线程追加回复消息。
func (a *ArtifactClient) ReplyScopedComment(ctx context.Context, req *pluginv1.ReplyScopedCommentRequest) (*pluginv1.ReplyScopedCommentResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.ReplyScopedComment(a.host.withToken(ctx), req)
}

// ResolveScopedComment 将当前作用域内指定的评论线程标记为已解决或重新打开。
func (a *ArtifactClient) ResolveScopedComment(ctx context.Context, req *pluginv1.ResolveScopedCommentRequest) (*pluginv1.ResolveScopedCommentResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.ResolveScopedComment(a.host.withToken(ctx), req)
}

// ==============================
// AuthClient（host.auth@v1）
// ==============================

// AuthClient 封装 `host.auth@v1` 脱敏账号元信息与 0600 隔离令牌原子落盘回调。
type AuthClient struct {
	host *HostClient
}

// GetAccount 查询指定 secret_key 关联的脱敏账号状态与元信息（绝不返回明文令牌）。
func (a *AuthClient) GetAccount(ctx context.Context, secretKey string) (*pluginv1.GetAuthAccountResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.GetAuthAccount(a.host.withToken(ctx), &pluginv1.GetAuthAccountRequest{SecretKey: secretKey})
}

// SaveAccount 原子保存指定 secret_key 的访问令牌（0600 secrets.json）及脱敏账号元信息（0600 auth_accounts.json）。
func (a *AuthClient) SaveAccount(ctx context.Context, secretKey, secretValue string, meta *pluginv1.PluginAuthAccountMeta) (*pluginv1.SaveAuthAccountResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.SaveAuthAccount(a.host.withToken(ctx), &pluginv1.SaveAuthAccountRequest{
		SecretKey:   secretKey,
		SecretValue: secretValue,
		Account:     meta,
	})
}

// ClearAccount 清除指定 secret_key 的已存令牌与对应脱敏账号元信息。
func (a *AuthClient) ClearAccount(ctx context.Context, secretKey string) (*pluginv1.ClearAuthAccountResponse, error) {
	if err := a.host.requireConnected(); err != nil {
		return nil, err
	}
	return a.host.client.ClearAuthAccount(a.host.withToken(ctx), &pluginv1.ClearAuthAccountRequest{SecretKey: secretKey})
}

// ==============================
// WindowClient（host.window@v1）
// ==============================

// WindowClient 封装 `host.window@v1` 独立窗口与自由悬浮表面动态控制回调（全 Unary）。
type WindowClient struct {
	host *HostClient
}

// Open 请求宿主创建或聚焦激活指定 window_key 对应的独立新界面面板或透明悬浮窗。
func (w *WindowClient) Open(ctx context.Context, req *pluginv1.OpenPluginWindowRequest) (*pluginv1.OpenPluginWindowResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.OpenPluginWindow(w.host.withToken(ctx), req)
}

// Update 动态更新已打开的本插件独立窗口标题、尺寸、置顶态、显隐或紧凑摘要。
func (w *WindowClient) Update(ctx context.Context, req *pluginv1.UpdatePluginWindowRequest) (*pluginv1.UpdatePluginWindowResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.UpdatePluginWindow(w.host.withToken(ctx), req)
}

// Close 关闭指定 window_key 对应的本插件独立窗口。
func (w *WindowClient) Close(ctx context.Context, windowKey string) (*pluginv1.ClosePluginWindowResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.ClosePluginWindow(w.host.withToken(ctx), &pluginv1.ClosePluginWindowRequest{WindowKey: windowKey})
}

// List 查询当前客户端上已打开且严格归属本插件的独立窗口脱敏快照列表。
func (w *WindowClient) List(ctx context.Context) (*pluginv1.ListPluginWindowsResponse, error) {
	if err := w.host.requireConnected(); err != nil {
		return nil, err
	}
	return w.host.client.ListPluginWindows(w.host.withToken(ctx), &pluginv1.ListPluginWindowsRequest{})
}

// ==============================
// 私有连接校验辅助
// ==============================

func (c *HostClient) requireConnected() error {
	if c == nil || c.client == nil {
		return fmt.Errorf("host callback client is not connected")
	}
	return nil
}
