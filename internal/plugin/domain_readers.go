package plugin

import (
	"context"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出插件宿主窄领域只读接口（Wave 1）
// ==============================

// PluginScopeResolver 将调用入口提供的 (workspaceRoot, sessionID, repoIDs) 解析为权威 [InvocationScope]，
// 绑定真实 ProjectID、BoundSessionID 与 AllowedMountIDs（或欢迎态只读 DraftMounts），禁止插件跨作用域越权。
type PluginScopeResolver interface {
	ResolveInvocationScope(ctx context.Context, workspaceRoot, sessionID string, repoIDs []string) (InvocationScope, error)
}

// ActivationMountTarget 描述宿主侧静态激活求值使用的单个已授权真实物理仓库根及其 Git 宿主元数据（design/0102）。
// 仅在宿主内部求值使用，严禁将 PhysicalRoot 透传给任何插件或客户端响应。
type ActivationMountTarget struct {
	MountID      string // 挂载标识（活跃会话挂载 ID 或欢迎草稿 "draft:<repo_id>"）
	PhysicalRoot string // 经宿主授权校验的真实物理仓库根路径（供 os.OpenRoot 只读 Stat）
	IsGitRepo    bool   // 目标目录是否为有效 Git 仓库（含 Worktree）
	GitHostKind  string // 归一化托管平台标识："github" | "gitlab" | "gitea" | "bitbucket" | "local" | ""
}

// PluginActivationResolver 为插件静态与动态激活评估提供权威作用域与真实物理仓库根列表（design/0102）。
type PluginActivationResolver interface {
	ResolveActivationTargets(ctx context.Context, workspaceRoot, sessionID string, repoIDs []string, isWelcome bool) (InvocationScope, []ActivationMountTarget, error)
}

// PluginSessionReader 为 `host.session_read@v1` 提供脱敏只读会话投影，
// 严禁暴露物理路径、原始消息正文、Thinking 原文、原始审批入参与外部 Session ID。
type PluginSessionReader interface {
	GetSessionContext(ctx context.Context, projectID, sessionID string) (*pluginv1.PluginSessionContext, error)
	GetSessionRuntimeState(ctx context.Context, projectID, sessionID string) (*pluginv1.PluginSessionRuntimeState, error)
	ListScopedSessions(ctx context.Context, projectID string, includeArchived bool, limit uint32, cursor string) ([]*pluginv1.PluginSessionSummary, string, error)
	GetSessionRecap(ctx context.Context, projectID, sessionID string) (*pluginv1.PluginSessionRecap, bool, error)
	ListSessionCommands(ctx context.Context, projectID, sessionID string) ([]*pluginv1.PluginVisibleCommand, error)
	ListSubSessions(ctx context.Context, projectID, parentSessionID string, limit uint32) ([]*pluginv1.PluginSubSessionSummary, error)
}

// PluginProjectReader 为 `host.project@v1` 提供虚拟项目逻辑拓扑只读投影（剥离物理绝对路径）。
type PluginProjectReader interface {
	GetProjectTopology(ctx context.Context, projectID string) (*pluginv1.PluginProjectTopology, error)
}

// PluginWorkspaceReader 为 `host.workspace@v1` 只读子集提供受控目录、文件与 Mention 查询。
type PluginWorkspaceReader interface {
	ListWorkspaceDirectory(ctx context.Context, projectID, mountID, relativePath string, limit uint32, cursor string) (*pluginv1.ListWorkspaceDirectoryResponse, error)
	ReadWorkspaceFile(ctx context.Context, projectID, mountID, relativePath string, maxBytes, startLine, endLine uint32) (*pluginv1.ReadWorkspaceFileResponse, error)
	CompleteWorkspaceMention(ctx context.Context, projectID, mountID, query string, limit uint32) ([]*pluginv1.PluginWorkspaceMentionCandidate, error)
}

// PluginGitReader 为 `host.git@v1` 只读子集提供权威 Git 状态（含未推送提交）、限长 Diff 与脱敏 Worktree 拓扑。
type PluginGitReader interface {
	GetGitSummary(ctx context.Context, projectID, mountID string) (*pluginv1.PluginGitSummary, error)
	GetWorkspaceFileDiff(ctx context.Context, projectID, mountID, relativePath string, staged bool, contextLines, maxBytes uint32) (*pluginv1.GetWorkspaceFileDiffResponse, error)
	ListWorktreeTopology(ctx context.Context, projectID, mountID string) ([]*pluginv1.PluginWorktreeEntry, error)
}

// PluginGitHistoryReader 为 `host.git@v1` 扩展只读提交历史、单提交详情、单提交文件 Diff 与引用三点对比（design/0078 v2）。
// 作为 [PluginGitReader] 的可选扩展接口，由宿主领域适配器实现并严格按 mount_id 脱敏投影。
type PluginGitHistoryReader interface {
	ListGitCommits(ctx context.Context, projectID, mountID, branchRef, query, cursor string, limit uint32) (*pluginv1.ListGitCommitsResponse, error)
	GetGitCommitDetail(ctx context.Context, projectID, mountID, commitSHA string) (*pluginv1.GetGitCommitDetailResponse, error)
	GetGitCommitFileDiff(ctx context.Context, projectID, mountID, commitSHA, relativePath string, contextLines, maxBytes uint32) (*pluginv1.GetGitCommitFileDiffResponse, error)
	CompareGitRefs(ctx context.Context, projectID, mountID, baseRef, headRef string, maxCommits uint32) (*pluginv1.CompareGitRefsResponse, error)
}

// PluginUsageReader 为 `host.usage@v1` 提供按作用域聚合的用量汇总与已剥离账号/诊断码/top_sessions 的配额读取。
type PluginUsageReader interface {
	GetUsageSummary(ctx context.Context, scope pluginv1.PluginUsageScope, projectID string, windowDays int64) (*pluginv1.GetUsageSummaryResponse, error)
	GetProviderQuota(ctx context.Context, providerID string) ([]*pluginv1.PluginProviderQuota, error)
	RequestQuotaRefresh(ctx context.Context, providerID string) error
}

// PluginCatalogReader 为 `host.catalog@v1` 提供宿主缓存生态目录（禁隐式远端探测、剥离 MCP 敏感启动配置与后台命令原文）。
type PluginCatalogReader interface {
	GetHostCatalog(ctx context.Context) (*pluginv1.GetHostCatalogResponse, error)
	ResolveModelMetadata(ctx context.Context, providerID, modelID string) (*pluginv1.PluginModelMetadata, bool, error)
	ListAvailableSkills(ctx context.Context, projectID, sessionID, query string, limit uint32) ([]*pluginv1.PluginSkillSummary, error)
	ReadSkillResource(ctx context.Context, projectID, sessionID, skillName string, maxBytes uint32) (*pluginv1.ReadSkillResourceResponse, error)
	ListMcpCatalog(ctx context.Context) ([]*pluginv1.PluginMcpServerSummary, error)
	ListBackgroundTaskStatus(ctx context.Context, projectID, sessionID string, includeCompleted bool) ([]*pluginv1.PluginBackgroundTaskStatus, error)
}

// ==============================
// 导出受控投递与两阶段写操作窄接口（Wave 2 & Wave 4）
// ==============================

// PluginSessionDeliveryBackend 为 `host.session_delivery@v1` 提供受控 AUTO/ENQUEUE 投递、幂等查询与脱敏队列视图。
type PluginSessionDeliveryBackend interface {
	DeliverSessionTurn(ctx context.Context, pluginID, projectID, sessionID, prompt string, mentions []string, intent pluginv1.PluginDeliveryIntent, idempotencyKey string) (*pluginv1.DeliverSessionTurnResponse, error)
	GetDeliveryResult(ctx context.Context, pluginID, projectID, sessionID, deliveryID, idempotencyKey string) (*pluginv1.GetDeliveryResultResponse, error)
	GetDeliveryQueue(ctx context.Context, pluginID, projectID, sessionID string) (*pluginv1.GetDeliveryQueueResponse, error)
}

// PluginWorkspaceWriter 为 `host.workspace@v1` 两阶段审批写回提供底层乐观锁落盘能力（永久禁止 force_overwrite）。
type PluginWorkspaceWriter interface {
	ApplyWorkspaceEdit(ctx context.Context, projectID, mountID, relativePath, newContent, expectedSHA256 string, createNew bool) (newSHA256 string, sizeBytes int64, err error)
}

// PluginGitWriter 为 `host.git@v1` 受控写操作提供经宿主审批后的精确路径 stage / commit / worktree_create 执行。
type PluginGitWriter interface {
	ExecuteGitOperation(ctx context.Context, projectID, mountID string, req *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error)
}

// PluginWorkspaceWatcherBridge 为 `events:workspace` 提供宿主托管目录监听生命周期（复用 WatchWorkspaceDirsWithSubscription）。
type PluginWorkspaceWatcherBridge interface {
	RegisterPluginWorkspaceWatch(ctx context.Context, subscriptionID, projectID string, mountIDs []string) error
	UnregisterPluginWorkspaceWatch(ctx context.Context, subscriptionID string) error
}

// HostDomainProviders 聚合由 internal/app 装配并注入 [HostCallbackHub] 的全部窄领域接口。
// 严禁将 *daemon.DaemonCorePool 等重型核心类型直接传入 internal/plugin。
type HostDomainProviders struct {
	ScopeResolver      PluginScopeResolver
	ActivationResolver PluginActivationResolver
	SessionReader      PluginSessionReader
	ProjectReader    PluginProjectReader
	WorkspaceReader  PluginWorkspaceReader
	GitReader        PluginGitReader
	UsageReader      PluginUsageReader
	CatalogReader    PluginCatalogReader
	SessionDelivery  PluginSessionDeliveryBackend
	WorkspaceWriter  PluginWorkspaceWriter
	GitWriter        PluginGitWriter
	WorkspaceWatcher PluginWorkspaceWatcherBridge
	Artifacts        contracts.ArtifactServiceFacade
}
