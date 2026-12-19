package workspace

import (
	"context"
	"errors"
	"os"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ corev1.WorkspaceServiceServer = (*WorkspaceServiceHandler)(nil)

// ==============================
// 导出 gRPC 服务处理器与能力解析器
// ==============================

// CapabilitiesResolver 根据 session_id 查询对应的 [corev1.HarnessCapabilities]，
// 供 [WorkspaceServiceHandler.ListCommands] 按当前引擎能力过滤可用斜杠命令。
type CapabilitiesResolver func(ctx context.Context, sessionID string) (*corev1.HarnessCapabilities, error)

// SessionSkillContextResolver 根据 session_id 解析会话关联的虚拟项目 ID、工作区根目录与投影目录路径，
// 供 [WorkspaceServiceHandler.ListSkills] 与 [WorkspaceServiceHandler.UpdateSessionSkills] 使用。
type SessionSkillContextResolver func(ctx context.Context, sessionID string) (projectID, workspaceRoot, projectionDir string, err error)

// WorkspaceServiceHandler 实现 [corev1.WorkspaceServiceServer] gRPC 接口。
type WorkspaceServiceHandler struct {
	corev1.UnimplementedWorkspaceServiceServer // 嵌入默认未实现桩以保障前向兼容

	manager         contracts.WorkspaceManager  // 工作区目录、Git、Worktree 与技能管理器
	capResolver     CapabilitiesResolver        // 可选的会话能力解析回调，为 nil 时返回全部内置命令
	skills          contracts.SkillRegistry     // 可选的动态 Skill 注册表，非 nil 时接管 ListSkills 与 UpdateSessionSkills
	sessionResolver SessionSkillContextResolver // 可选的会话上下文解析回调，用于按 session_id 定位项目与投影目录
}

// NewWorkspaceServiceHandler 创建基于 manager 与 capResolver 的 [WorkspaceServiceHandler] 实例。
//
// capResolver 允许为 nil；若非 nil，[WorkspaceServiceHandler.ListCommands]
// 将查询指定会话的能力集合并隐藏不支持的斜杠命令（例如在 SupportsCheckpointUndo 为 false 时省略 /undo 与 /redo）。
func NewWorkspaceServiceHandler(manager contracts.WorkspaceManager, capResolver CapabilitiesResolver) *WorkspaceServiceHandler {
	return &WorkspaceServiceHandler{
		manager:     manager,
		capResolver: capResolver,
	}
}

// SetSkillRegistry 注入或替换用于会话级动态 Skill 发现与热切换的 [contracts.SkillRegistry]。
func (h *WorkspaceServiceHandler) SetSkillRegistry(reg contracts.SkillRegistry) {
	h.skills = reg
}

// SetSessionSkillContextResolver 注入按 session_id 解析项目 ID、工作区根目录与投影目录的回调。
func (h *WorkspaceServiceHandler) SetSessionSkillContextResolver(fn SessionSkillContextResolver) {
	h.sessionResolver = fn
}

// CompleteMention 校验请求并委托底层工作区管理器返回排序后的 @mention 文件候选列表。
func (h *WorkspaceServiceHandler) CompleteMention(ctx context.Context, req *corev1.CompleteMentionRequest) (*corev1.CompleteMentionResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root is required")
	}
	candidates, err := h.manager.CompleteMention(ctx, req.GetWorkspaceRoot(), req.GetQuery(), req.GetLimit())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.CompleteMentionResponse{Candidates: candidates}, nil
}

// GetGitStatus 校验工作区路径并返回指定仓库的 Git 状态与文件变更摘要。
func (h *WorkspaceServiceHandler) GetGitStatus(ctx context.Context, req *corev1.GetGitStatusRequest) (*corev1.GetGitStatusResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root is required")
	}
	resp, err := h.manager.GitStatus(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return resp, nil
}

// ListWorktrees 校验工作区路径并返回关联的所有 Git worktree 信息列表。
func (h *WorkspaceServiceHandler) ListWorktrees(ctx context.Context, req *corev1.ListWorktreesRequest) (*corev1.ListWorktreesResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root is required")
	}
	wts, err := h.manager.ListWorktrees(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.ListWorktreesResponse{Worktrees: wts}, nil
}

// CreateWorktree 校验请求参数并为工作区创建隔离的 Git worktree。
func (h *WorkspaceServiceHandler) CreateWorktree(ctx context.Context, req *corev1.CreateWorktreeRequest) (*corev1.CreateWorktreeResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" || strings.TrimSpace(req.GetBranch()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root and branch are required")
	}
	wt, err := h.manager.CreateWorktree(ctx, req.GetWorkspaceRoot(), req.GetBranch(), req.GetBaseRef(), req.GetPath())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.CreateWorktreeResponse{Worktree: wt}, nil
}

// RemoveWorktree 校验请求参数并移除工作区关联的非主 Git worktree。
func (h *WorkspaceServiceHandler) RemoveWorktree(ctx context.Context, req *corev1.RemoveWorktreeRequest) (*corev1.RemoveWorktreeResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" || strings.TrimSpace(req.GetWorktreePath()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root and worktree_path are required")
	}
	if err := h.manager.RemoveWorktree(ctx, req.GetWorkspaceRoot(), req.GetWorktreePath(), req.GetForce()); err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.RemoveWorktreeResponse{Removed: true}, nil
}

// ListSkills 按会话、虚拟项目或工作区根目录扫描并返回可用技能列表及其启停状态。
// 当已注入 [contracts.SkillRegistry] 时优先走动态多源汇聚与会话解析；否则保留旧版基于工作区目录的兼容扫描行为。
func (h *WorkspaceServiceHandler) ListSkills(ctx context.Context, req *corev1.ListSkillsRequest) (*corev1.ListSkillsResponse, error) {
	var workspaceRoot, sessionID, projectID string
	if req != nil {
		workspaceRoot = strings.TrimSpace(req.GetWorkspaceRoot())
		sessionID = strings.TrimSpace(req.GetSessionId())
		projectID = strings.TrimSpace(req.GetProjectId())
	}

	if h.skills != nil {
		if sessionID != "" {
			if h.sessionResolver != nil {
				resolvedProj, resolvedWS, resolvedProjDir, err := h.sessionResolver(ctx, sessionID)
				if err != nil {
					return nil, mapWorkspaceError(err)
				}
				if projectID != "" && projectID != resolvedProj {
					return nil, status.Errorf(codes.InvalidArgument, "project_id %q does not match session %q", projectID, sessionID)
				}
				if workspaceRoot != "" &&
					!utility.SameWorkspacePath(workspaceRoot, resolvedWS) &&
					(resolvedProjDir == "" || !utility.SameWorkspacePath(workspaceRoot, resolvedProjDir)) {
					return nil, status.Errorf(codes.InvalidArgument, "workspace_root %q does not match session %q", workspaceRoot, sessionID)
				}
				projectID = resolvedProj
				workspaceRoot = resolvedWS
			}
			records, err := h.skills.ResolveSessionSkills(ctx, sessionID, projectID, workspaceRoot)
			if err != nil {
				return nil, mapWorkspaceError(err)
			}
			return &corev1.ListSkillsResponse{Skills: contracts.SkillRecordsToProto(records)}, nil
		}

		records, err := h.skills.Discover(ctx, workspaceRoot, projectID)
		if err != nil {
			return nil, mapWorkspaceError(err)
		}
		return &corev1.ListSkillsResponse{Skills: contracts.SkillRecordsToProto(records)}, nil
	}

	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	skills, err := h.manager.ListSkills(ctx, workspaceRoot)
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.ListSkillsResponse{Skills: skills}, nil
}

// UpdateSessionSkills 更新指定会话的动态技能启用/禁用名单，并在绑定虚拟项目时同步刷新通道 A 软链投射。
func (h *WorkspaceServiceHandler) UpdateSessionSkills(ctx context.Context, req *corev1.UpdateSessionSkillsRequest) (*corev1.UpdateSessionSkillsResponse, error) {
	if req == nil || strings.TrimSpace(req.GetSessionId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}
	if h.skills == nil {
		return nil, status.Error(codes.Unimplemented, "skill registry unavailable")
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	var projectID, workspaceRoot, projectionDir string
	if h.sessionResolver != nil {
		var err error
		projectID, workspaceRoot, projectionDir, err = h.sessionResolver(ctx, sessionID)
		if err != nil {
			return nil, mapWorkspaceError(err)
		}
	}

	type sessionSkillSnapshotter interface {
		SnapshotSessionSkillState(sessionID string) (any, bool)
		RestoreSessionSkillState(sessionID string, snap any, existed bool)
	}
	var (
		snapshotter sessionSkillSnapshotter
		prevSnap    any
		prevExisted bool
	)
	if s, ok := h.skills.(sessionSkillSnapshotter); ok {
		snapshotter = s
		prevSnap, prevExisted = s.SnapshotSessionSkillState(sessionID)
	}

	active, err := h.skills.UpdateSessionSkills(
		ctx,
		sessionID,
		projectID,
		workspaceRoot,
		req.GetEnabledSkillNames(),
		req.GetDisabledSkillNames(),
	)
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	if projectID != "" && projectionDir != "" {
		if _, projErr := h.skills.ProjectSessionSkills(ctx, sessionID, projectID, projectionDir); projErr != nil {
			if snapshotter != nil {
				snapshotter.RestoreSessionSkillState(sessionID, prevSnap, prevExisted)
			}
			return nil, mapWorkspaceError(projErr)
		}
	}
	return &corev1.UpdateSessionSkillsResponse{
		ActiveSkills: contracts.SkillRecordsToProto(active),
	}, nil
}

// ScanLocalSkills 只读扫描本机常见技能目录及可选工作区中的合法 SKILL.md 候选并去重标注托管状态。
func (h *WorkspaceServiceHandler) ScanLocalSkills(ctx context.Context, req *corev1.ScanLocalSkillsRequest) (*corev1.ScanLocalSkillsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	candidates, err := h.manager.ScanLocalSkills(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.ScanLocalSkillsResponse{Candidates: candidates}, nil
}

// ImportSkill 将本地目录或 Git 仓库中的合法技能防软链逃逸地原子导入至全局或工作区托管目录。
func (h *WorkspaceServiceHandler) ImportSkill(ctx context.Context, req *corev1.ImportSkillRequest) (*corev1.ImportSkillResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	resp, err := h.manager.ImportSkill(ctx, req)
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	if h.skills != nil {
		h.skills.InvalidateProject("")
	}
	return resp, nil
}

// ListCommands 返回内置斜杠命令清单；若提供非空 session_id 且配置了 [CapabilitiesResolver]，
// 则根据会话所属 Harness 的能力按需过滤检查点回滚与核心模型目录相关命令。
func (h *WorkspaceServiceHandler) ListCommands(ctx context.Context, req *corev1.ListCommandsRequest) (*corev1.ListCommandsResponse, error) {
	var caps *corev1.HarnessCapabilities
	if req != nil && strings.TrimSpace(req.GetSessionId()) != "" && h.capResolver != nil {
		resolved, err := h.capResolver(ctx, strings.TrimSpace(req.GetSessionId()))
		if err != nil {
			return nil, mapWorkspaceError(err)
		}
		caps = resolved
	}

	cmds := make([]*corev1.SlashCommandInfo, 0, len(builtinSlashCommands))
	for _, spec := range builtinSlashCommands {
		if caps != nil {
			if spec.requiresCheckpt && !caps.GetSupportsCheckpointUndo() && !caps.GetSupportsConversationRollback() {
				continue
			}
			if spec.requiresCatalog && !caps.GetUsesCoreModelCatalog() {
				continue
			}
		}
		cmds = append(cmds, &corev1.SlashCommandInfo{
			Name:        spec.name,
			Description: spec.description,
			Usage:       spec.usage,
			Available:   true,
		})
	}
	return &corev1.ListCommandsResponse{Commands: cmds}, nil
}

// GetFileDiff 读取指定文件的统一差异与统计信息。
func (h *WorkspaceServiceHandler) GetFileDiff(ctx context.Context, req *corev1.GetFileDiffRequest) (*corev1.GetFileDiffResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.GetFileDiff(ctx, req.GetWorkspaceRoot(), req.GetRelativePath(), req.GetStaged(), req.GetContextLines(), req.GetMaxBytes())
	return result, mapWorkspaceError(err)
}

// ListGitCommits 分页查询指定工作区 Git 仓库的提交历史与引用装饰信息。
func (h *WorkspaceServiceHandler) ListGitCommits(ctx context.Context, req *corev1.ListGitCommitsRequest) (*corev1.ListGitCommitsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root is required")
	}
	result, err := h.manager.ListGitCommits(ctx, req)
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return result, nil
}

// GetGitCommitDetail 返回指定提交的完整元数据、正文与变更文件列表。
func (h *WorkspaceServiceHandler) GetGitCommitDetail(ctx context.Context, req *corev1.GetGitCommitDetailRequest) (*corev1.GetGitCommitDetailResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" || strings.TrimSpace(req.GetCommitHash()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root and commit_hash are required")
	}
	result, err := h.manager.GetGitCommitDetail(ctx, req)
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return result, nil
}

// GetGitCommitFileDiff 返回指定提交下单个文件相对指定父提交的统一补丁与行数统计。
func (h *WorkspaceServiceHandler) GetGitCommitFileDiff(ctx context.Context, req *corev1.GetGitCommitFileDiffRequest) (*corev1.GetFileDiffResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" || strings.TrimSpace(req.GetCommitHash()) == "" || strings.TrimSpace(req.GetRelativePath()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root, commit_hash, and relative_path are required")
	}
	result, err := h.manager.GetGitCommitFileDiff(ctx, req)
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return result, nil
}

// StageWorkspaceFiles 暂存或取消暂存工作区文件。
func (h *WorkspaceServiceHandler) StageWorkspaceFiles(ctx context.Context, req *corev1.StageWorkspaceFilesRequest) (*corev1.StageWorkspaceFilesResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.StageWorkspaceFiles(ctx, req.GetWorkspaceRoot(), req.GetPaths(), req.GetUnstage())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.StageWorkspaceFilesResponse{Status: result}, nil
}

// DiscardWorkspaceFiles 丢弃指定文件的工作区变更。
func (h *WorkspaceServiceHandler) DiscardWorkspaceFiles(ctx context.Context, req *corev1.DiscardWorkspaceFilesRequest) (*corev1.DiscardWorkspaceFilesResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.DiscardWorkspaceFiles(ctx, req.GetWorkspaceRoot(), req.GetPaths())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.DiscardWorkspaceFilesResponse{Status: result}, nil
}

// CommitWorkspaceChanges 提交已暂存变更或修订当前提交。
func (h *WorkspaceServiceHandler) CommitWorkspaceChanges(ctx context.Context, req *corev1.CommitWorkspaceChangesRequest) (*corev1.CommitWorkspaceChangesResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	hash, result, err := h.manager.CommitWorkspaceChanges(ctx, req.GetWorkspaceRoot(), req.GetMessage(), req.GetAmend())
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.CommitWorkspaceChangesResponse{CommitHash: hash, Status: result}, nil
}

// ListDirectory 列出工作区目录的单层条目。
func (h *WorkspaceServiceHandler) ListDirectory(ctx context.Context, req *corev1.ListDirectoryRequest) (*corev1.ListDirectoryResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.ListDirectory(ctx, req.GetWorkspaceRoot(), req.GetRelativeDir(), req.GetIncludeIgnored())
	return result, mapWorkspaceError(err)
}

// ReadWorkspaceFile 读取工作区文件预览及元数据。
func (h *WorkspaceServiceHandler) ReadWorkspaceFile(ctx context.Context, req *corev1.ReadWorkspaceFileRequest) (*corev1.ReadWorkspaceFileResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.ReadWorkspaceFile(ctx, req.GetWorkspaceRoot(), req.GetRelativePath(), req.GetOffsetBytes(), req.GetMaxBytes(), req.GetAllowBinaryImage())
	return result, mapWorkspaceError(err)
}

// WriteWorkspaceFile 在工作区边界内安全原子写回文本文件。
func (h *WorkspaceServiceHandler) WriteWorkspaceFile(ctx context.Context, req *corev1.WriteWorkspaceFileRequest) (*corev1.WriteWorkspaceFileResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.WriteWorkspaceFile(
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
	return result, mapWorkspaceError(err)
}

// ReadExternalFile 读取工作区之外常规外部文件的受控只读预览及元数据。
func (h *WorkspaceServiceHandler) ReadExternalFile(ctx context.Context, req *corev1.ReadExternalFileRequest) (*corev1.ReadExternalFileResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.ReadExternalFile(ctx, req.GetPath(), req.GetOffsetBytes(), req.GetMaxBytes(), req.GetAllowBinaryImage())
	return result, mapWorkspaceError(err)
}

// WatchWorkspaceDirs 更新工作区的活跃目录监听集合。
func (h *WorkspaceServiceHandler) WatchWorkspaceDirs(ctx context.Context, req *corev1.WatchWorkspaceDirsRequest) (*corev1.WatchWorkspaceDirsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	result, err := h.manager.WatchWorkspaceDirs(ctx, req.GetWorkspaceRoot(), req.GetRelativeDirs(), req.GetIncludeGitDir())
	return result, mapWorkspaceError(err)
}

// ==============================
// 私有斜杠命令定义与错误映射
// ==============================

type slashCommandSpec struct {
	name            string // 斜杠命令名称（如 "/help"）
	description     string // 展示给客户端的命令功能说明
	usage           string // 命令用法模板字符串
	requiresCheckpt bool   // 是否依赖 Harness 检查点回滚能力
	requiresCatalog bool   // 是否依赖内核模型目录切换能力
}

var builtinSlashCommands = []slashCommandSpec{
	{name: "/compact", description: "Compact session conversation history to free context window", usage: "/compact [instructions]"},
	{name: "/undo", description: "Revert the last workspace file checkpoint", usage: "/undo [steps]", requiresCheckpt: true},
	{name: "/redo", description: "Re-apply a previously undone workspace checkpoint", usage: "/redo [steps]", requiresCheckpt: true},
	{name: "/model", description: "Switch active model provider and model ID", usage: "/model <provider>/<model_id>", requiresCatalog: true},
	{name: "/permission", description: "View or change session tool permission mode", usage: "/permission [default|plan|bypass]"},
	{name: "/status", description: "Show current session, harness, worktree, and model status", usage: "/status"},
	{name: "/cost", description: "Show cumulative token usage and estimated USD cost", usage: "/cost"},
	{name: "/clear", description: "Clear active conversation view", usage: "/clear"},
	{name: "/help", description: "List available slash commands", usage: "/help"},
}

func mapWorkspaceError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, contracts.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, os.ErrPermission):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, contracts.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, contracts.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, contracts.ErrDirtyWorktree),
		errors.Is(err, contracts.ErrPreconditionFailed):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, contracts.ErrUnsupported):
		return status.Error(codes.Unimplemented, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
