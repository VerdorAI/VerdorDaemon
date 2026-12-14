package daemon

import (
	"context"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ==============================
// 导出 WorkspaceServiceServer gRPC 实现
// ==============================

// WorkspaceServer 将 [contracts.WorkspaceManager] 与 [DaemonCorePool] 适配为 [corev1.WorkspaceServiceServer]。
//
// 当底层 workspace 未注入时，除 ListCommands / 动态 Skill 方法外均返回 [codes.Unimplemented]。
type WorkspaceServer struct {
	corev1.UnimplementedWorkspaceServiceServer
	workspace contracts.WorkspaceManager // 工作区文件检索、Git 与 Worktree 管理器
	pool      *DaemonCorePool            // 核心会话运行时池（用于按会话查询斜杠命令、技能与热投射）
	skills    contracts.SkillRegistry    // 可选显式注入的动态 Skill 注册表；为空时优先复用 pool.SkillRegistry()
}

// NewWorkspaceServer 构造基于 ws 与 pool 的 [WorkspaceServer] 实例。
func NewWorkspaceServer(ws contracts.WorkspaceManager, pool *DaemonCorePool) *WorkspaceServer {
	return &WorkspaceServer{workspace: ws, pool: pool}
}

// SetSkillRegistry 显式挂载或替换用于 ListSkills / UpdateSessionSkills 的 [contracts.SkillRegistry]。
func (s *WorkspaceServer) SetSkillRegistry(reg contracts.SkillRegistry) {
	s.skills = reg
}

// CompleteMention 在工作区范围内补全 @mention 候选路径列表。
func (s *WorkspaceServer) CompleteMention(ctx context.Context, req *corev1.CompleteMentionRequest) (*corev1.CompleteMentionResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	candidates, err := s.workspace.CompleteMention(ctx, req.GetWorkspaceRoot(), req.GetQuery(), req.GetLimit())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.CompleteMentionResponse{Candidates: candidates}, nil
}

// GetGitStatus 查询指定工作区的 Git 仓库分支与变更状态。
func (s *WorkspaceServer) GetGitStatus(ctx context.Context, req *corev1.GetGitStatusRequest) (*corev1.GetGitStatusResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	resp, err := s.workspace.GitStatus(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return resp, nil
}

// ListWorktrees 列举指定工作区关联的所有 Git Worktree。
func (s *WorkspaceServer) ListWorktrees(ctx context.Context, req *corev1.ListWorktreesRequest) (*corev1.ListWorktreesResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	wts, err := s.workspace.ListWorktrees(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.ListWorktreesResponse{Worktrees: wts}, nil
}

// CreateWorktree 基于指定分支与基线引用为工作区创建新的 Git Worktree。
func (s *WorkspaceServer) CreateWorktree(ctx context.Context, req *corev1.CreateWorktreeRequest) (*corev1.CreateWorktreeResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	wt, err := s.workspace.CreateWorktree(ctx, req.GetWorkspaceRoot(), req.GetBranch(), req.GetBaseRef(), req.GetPath())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.CreateWorktreeResponse{Worktree: wt}, nil
}

// RemoveWorktree 移除指定 Git Worktree；force 为 true 时允许强制移除含未提交修改的工作树。
func (s *WorkspaceServer) RemoveWorktree(ctx context.Context, req *corev1.RemoveWorktreeRequest) (*corev1.RemoveWorktreeResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	if err := s.workspace.RemoveWorktree(ctx, req.GetWorkspaceRoot(), req.GetWorktreePath(), req.GetForce()); err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.RemoveWorktreeResponse{Removed: true}, nil
}

// ListSkills 按会话视角（session_id）、虚拟项目视角（project_id）或旧版工作区路径扫描并返回可用技能列表。
func (s *WorkspaceServer) ListSkills(ctx context.Context, req *corev1.ListSkillsRequest) (*corev1.ListSkillsResponse, error) {
	var workspaceRoot, sessionID, projectID string
	if req != nil {
		workspaceRoot = strings.TrimSpace(req.GetWorkspaceRoot())
		sessionID = strings.TrimSpace(req.GetSessionId())
		projectID = strings.TrimSpace(req.GetProjectId())
	}

	if reg := s.resolveSkillRegistry(); reg != nil {
		if sessionID != "" {
			var err error
			projectID, workspaceRoot, err = s.resolveAuthoritativeSkillScope(ctx, sessionID, projectID, workspaceRoot)
			if err != nil {
				return nil, err
			}
			records, err := reg.ResolveSessionSkills(ctx, sessionID, projectID, workspaceRoot)
			if err != nil {
				return nil, mapDomainError(err)
			}
			return &corev1.ListSkillsResponse{Skills: contracts.SkillRecordsToProto(records)}, nil
		}

		records, err := reg.Discover(ctx, workspaceRoot, projectID)
		if err != nil {
			return nil, mapDomainError(err)
		}
		return &corev1.ListSkillsResponse{Skills: contracts.SkillRecordsToProto(records)}, nil
	}

	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	skills, err := s.workspace.ListSkills(ctx, workspaceRoot)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.ListSkillsResponse{Skills: skills}, nil
}

// UpdateSessionSkills 更新指定会话的动态技能启用/禁用名单，同步刷新通道 A 软链投射并返回最新生效快照。
func (s *WorkspaceServer) UpdateSessionSkills(ctx context.Context, req *corev1.UpdateSessionSkillsRequest) (*corev1.UpdateSessionSkillsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if s.pool != nil {
		return s.pool.UpdateSessionSkills(ctx, req)
	}
	reg := s.resolveSkillRegistry()
	if reg == nil {
		return nil, status.Error(codes.Unimplemented, "skill registry unavailable")
	}
	active, err := reg.UpdateSessionSkills(
		ctx,
		strings.TrimSpace(req.GetSessionId()),
		"",
		"",
		req.GetEnabledSkillNames(),
		req.GetDisabledSkillNames(),
	)
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.UpdateSessionSkillsResponse{
		ActiveSkills: contracts.SkillRecordsToProto(active),
	}, nil
}

// ReadSkillContent 只读预览已发现技能的 SKILL.md 正文或 references/ 子文件（单次上限 256 KiB），
// 严格执行会话/项目作用域一致性校验并依托 [contracts.SkillContentReader] 防软链逃逸读取。
func (s *WorkspaceServer) ReadSkillContent(ctx context.Context, req *corev1.ReadSkillContentRequest) (*corev1.ReadSkillContentResponse, error) {
	if req == nil || strings.TrimSpace(req.GetName()) == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}

	name := strings.TrimSpace(req.GetName())
	scope := strings.TrimSpace(req.GetScope())
	workspaceRoot := strings.TrimSpace(req.GetWorkspaceRoot())
	sessionID := strings.TrimSpace(req.GetSessionId())
	projectID := strings.TrimSpace(req.GetProjectId())
	resourcePath := strings.TrimSpace(req.GetResourcePath())

	reg := s.resolveSkillRegistry()
	if reg == nil {
		return nil, status.Error(codes.Unimplemented, "skill registry unavailable")
	}
	reader, ok := reg.(contracts.SkillContentReader)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "skill content reader unavailable")
	}

	var err error
	projectID, workspaceRoot, err = s.resolveAuthoritativeSkillScope(ctx, sessionID, projectID, workspaceRoot)
	if err != nil {
		return nil, err
	}

	res, rec, err := reader.ReadDiscoveredSkill(ctx, workspaceRoot, projectID, sessionID, name, scope, resourcePath)
	if err != nil {
		return nil, mapDomainError(err)
	}

	return &corev1.ReadSkillContentResponse{
		Name:           res.Name,
		ResourcePath:   res.ResourcePath,
		Content:        res.Content,
		Truncated:      res.Truncated,
		References:     res.References,
		SourcePluginId: rec.SourcePluginID,
		SourceMarketId: rec.SourceMarketID,
		Path:           rec.OriginPath,
	}, nil
}

// ScanLocalSkills 只读扫描本机常见技能目录与可选工作区中的合法 SKILL.md 候选并去重标注托管状态。
func (s *WorkspaceServer) ScanLocalSkills(ctx context.Context, req *corev1.ScanLocalSkillsRequest) (*corev1.ScanLocalSkillsResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	candidates, err := s.workspace.ScanLocalSkills(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.ScanLocalSkillsResponse{Candidates: candidates}, nil
}

// ImportSkill 将本地目录或 Git 仓库中的合法技能防软链逃逸地原子导入至全局或工作区托管目录，并在成功后失效技能发现缓存。
func (s *WorkspaceServer) ImportSkill(ctx context.Context, req *corev1.ImportSkillRequest) (*corev1.ImportSkillResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	resp, err := s.workspace.ImportSkill(ctx, req)
	if err != nil {
		return nil, mapDomainError(err)
	}
	if reg := s.resolveSkillRegistry(); reg != nil {
		reg.InvalidateProject("")
	}
	return resp, nil
}

// GetFileDiff 读取指定文件的统一差异与统计信息。
func (s *WorkspaceServer) GetFileDiff(ctx context.Context, req *corev1.GetFileDiffRequest) (*corev1.GetFileDiffResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.GetFileDiff(ctx, req.GetWorkspaceRoot(), req.GetRelativePath(), req.GetStaged(), req.GetContextLines(), req.GetMaxBytes())
	return result, mapDomainError(err)
}

// StageWorkspaceFiles 暂存或取消暂存工作区文件。
func (s *WorkspaceServer) StageWorkspaceFiles(ctx context.Context, req *corev1.StageWorkspaceFilesRequest) (*corev1.StageWorkspaceFilesResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.StageWorkspaceFiles(ctx, req.GetWorkspaceRoot(), req.GetPaths(), req.GetUnstage())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.StageWorkspaceFilesResponse{Status: result}, nil
}

// DiscardWorkspaceFiles 丢弃指定文件的工作区变更。
func (s *WorkspaceServer) DiscardWorkspaceFiles(ctx context.Context, req *corev1.DiscardWorkspaceFilesRequest) (*corev1.DiscardWorkspaceFilesResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.DiscardWorkspaceFiles(ctx, req.GetWorkspaceRoot(), req.GetPaths())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.DiscardWorkspaceFilesResponse{Status: result}, nil
}

// CommitWorkspaceChanges 提交已暂存变更或修订当前提交。
func (s *WorkspaceServer) CommitWorkspaceChanges(ctx context.Context, req *corev1.CommitWorkspaceChangesRequest) (*corev1.CommitWorkspaceChangesResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	hash, result, err := s.workspace.CommitWorkspaceChanges(ctx, req.GetWorkspaceRoot(), req.GetMessage(), req.GetAmend())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.CommitWorkspaceChangesResponse{CommitHash: hash, Status: result}, nil
}

// ListDirectory 列出工作区目录的单层条目。
func (s *WorkspaceServer) ListDirectory(ctx context.Context, req *corev1.ListDirectoryRequest) (*corev1.ListDirectoryResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.ListDirectory(ctx, req.GetWorkspaceRoot(), req.GetRelativeDir(), req.GetIncludeIgnored())
	return result, mapDomainError(err)
}

// ReadWorkspaceFile 读取工作区文件预览及元数据。
func (s *WorkspaceServer) ReadWorkspaceFile(ctx context.Context, req *corev1.ReadWorkspaceFileRequest) (*corev1.ReadWorkspaceFileResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.ReadWorkspaceFile(ctx, req.GetWorkspaceRoot(), req.GetRelativePath(), req.GetOffsetBytes(), req.GetMaxBytes(), req.GetAllowBinaryImage())
	return result, mapDomainError(err)
}

// WriteWorkspaceFile 在工作区边界内将 UTF-8 文本原子写回常规文件。
func (s *WorkspaceServer) WriteWorkspaceFile(ctx context.Context, req *corev1.WriteWorkspaceFileRequest) (*corev1.WriteWorkspaceFileResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.WriteWorkspaceFile(
		ctx,
		req.GetWorkspaceRoot(),
		req.GetRelativePath(),
		req.GetTextContent(),
		req.GetExpectedSha256(),
		contracts.WriteWorkspaceFileOptions{
			CreateIfMissing: req.GetCreateIfMissing(),
			ForceOverwrite:  req.GetForceOverwrite(),
		},
	)
	return result, mapDomainError(err)
}

// ReadExternalFile 读取工作区之外常规外部文件的受控只读预览及元数据。
func (s *WorkspaceServer) ReadExternalFile(ctx context.Context, req *corev1.ReadExternalFileRequest) (*corev1.ReadExternalFileResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.ReadExternalFile(ctx, req.GetPath(), req.GetOffsetBytes(), req.GetMaxBytes(), req.GetAllowBinaryImage())
	return result, mapDomainError(err)
}

// WatchWorkspaceDirs 更新工作区的活跃目录监听集合（支持按 client_instance_id + subscription_id 多端隔离，BUG 0113）。
func (s *WorkspaceServer) WatchWorkspaceDirs(ctx context.Context, req *corev1.WatchWorkspaceDirsRequest) (*corev1.WatchWorkspaceDirsResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	type subscriptionWatcher interface {
		WatchWorkspaceDirsWithSubscription(
			ctx context.Context,
			workspaceRoot string,
			relativeDirs []string,
			includeGitDir bool,
			clientInstanceID string,
			subscriptionID string,
			subscriptionRevision uint64,
		) (*corev1.WatchWorkspaceDirsResponse, error)
	}
	if sw, ok := s.workspace.(subscriptionWatcher); ok {
		clientID := strings.TrimSpace(req.GetClientInstanceId())
		if clientID == "" {
			clientID = strings.TrimSpace(ExtractClientIdentity(ctx).ID)
		}
		result, err := sw.WatchWorkspaceDirsWithSubscription(
			ctx,
			req.GetWorkspaceRoot(),
			req.GetRelativeDirs(),
			req.GetIncludeGitDir(),
			clientID,
			req.GetSubscriptionId(),
			req.GetSubscriptionRevision(),
		)
		return result, mapDomainError(err)
	}
	result, err := s.workspace.WatchWorkspaceDirs(ctx, req.GetWorkspaceRoot(), req.GetRelativeDirs(), req.GetIncludeGitDir())
	return result, mapDomainError(err)
}

// ListCommands 返回指定会话当前可用的内置斜杠命令集合。
//
// 当 pool 为 nil 时，回退返回基于空能力集的命令清单（参见 [ListSlashCommandsForCapabilities]）。
func (s *WorkspaceServer) ListCommands(ctx context.Context, req *corev1.ListCommandsRequest) (*corev1.ListCommandsResponse, error) {
	if s.pool == nil {
		return &corev1.ListCommandsResponse{Commands: ListSlashCommandsForCapabilities(nil)}, nil
	}
	cmds, err := s.pool.ListCommandsForSession(ctx, req.GetSessionId())
	if err != nil {
		return nil, err
	}
	return &corev1.ListCommandsResponse{Commands: cmds}, nil
}

// ==============================
// 私有技能解析与路径比较辅助
// ==============================

func (s *WorkspaceServer) resolveSkillRegistry() contracts.SkillRegistry {
	if s.skills != nil {
		return s.skills
	}
	if s.pool != nil {
		return s.pool.SkillRegistry()
	}
	return nil
}

func (s *WorkspaceServer) resolveAuthoritativeSkillScope(
	ctx context.Context,
	sessionID, projectID, workspaceRoot string,
) (string, string, error) {
	if sessionID == "" || s.pool == nil {
		return projectID, workspaceRoot, nil
	}
	resolvedProj, resolvedWS, resolvedProjDir, err := s.pool.ResolveSessionSkillContext(ctx, sessionID)
	if err != nil {
		return "", "", err
	}
	if projectID != "" && projectID != resolvedProj {
		return "", "", status.Errorf(codes.InvalidArgument, "project_id %q does not match session %q", projectID, sessionID)
	}
	if workspaceRoot != "" &&
		!utility.SameWorkspacePath(workspaceRoot, resolvedWS) &&
		(resolvedProjDir == "" || !utility.SameWorkspacePath(workspaceRoot, resolvedProjDir)) {
		return "", "", status.Errorf(codes.InvalidArgument, "workspace_root %q does not match session %q", workspaceRoot, sessionID)
	}
	return resolvedProj, resolvedWS, nil
}
