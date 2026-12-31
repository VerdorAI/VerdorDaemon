package daemon

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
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
	workspace        contracts.WorkspaceManager // 工作区文件检索、Git 与 Worktree 管理器
	pool             *DaemonCorePool            // 核心会话运行时池（用于按会话查询斜杠命令、技能与热投射）
	skills           contracts.SkillRegistry    // 可选显式注入的动态 Skill 注册表；为空时优先复用 pool.SkillRegistry()
	commitRunner     *platformai.Runner         // 可选平台内置高阶能力执行器，用于内置 commit_assist 提交说明建议
	pluginCommitFunc func(ctx context.Context, req *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error)
}

// NewWorkspaceServer 构造基于 ws 与 pool 的 [WorkspaceServer] 实例。
func NewWorkspaceServer(ws contracts.WorkspaceManager, pool *DaemonCorePool) *WorkspaceServer {
	return &WorkspaceServer{workspace: ws, pool: pool}
}

// WithCommitAssist 注入平台内置高阶能力执行器，使 [WorkspaceServer.SuggestCommitMessage] 支持内置 commit_assist（design/0067 §3.4）。
func (s *WorkspaceServer) WithCommitAssist(runner *platformai.Runner) *WorkspaceServer {
	if s == nil {
		return nil
	}
	s.commitRunner = runner
	return s
}

// WithPluginCommitSuggester 注入 `git.commit_message@v1` 插件提交说明建议回调，用于显式插件路由或内置未开启时的平滑回退（design/0067 §3.4）。
func (s *WorkspaceServer) WithPluginCommitSuggester(fn func(ctx context.Context, req *corev1.SuggestPluginCommitMessageRequest) (*corev1.SuggestPluginCommitMessageResponse, error)) *WorkspaceServer {
	if s == nil {
		return nil
	}
	s.pluginCommitFunc = fn
	return s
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.CreateWorktreeResponse{Worktree: wt}, nil
}

// RemoveWorktree 移除指定 Git Worktree；force 为 true 时允许强制移除含未提交修改的工作树。
func (s *WorkspaceServer) RemoveWorktree(ctx context.Context, req *corev1.RemoveWorktreeRequest) (*corev1.RemoveWorktreeResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	if err := s.workspace.RemoveWorktree(ctx, req.GetWorkspaceRoot(), req.GetWorktreePath(), req.GetForce()); err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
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
				return nil, rpcerr.ToStatus(ctx, err)
			}
			return &corev1.ListSkillsResponse{Skills: contracts.SkillRecordsToProto(records)}, nil
		}

		records, err := reg.Discover(ctx, workspaceRoot, projectID)
		if err != nil {
			return nil, rpcerr.ToStatus(ctx, err)
		}
		return &corev1.ListSkillsResponse{Skills: contracts.SkillRecordsToProto(records)}, nil
	}

	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	skills, err := s.workspace.ListSkills(ctx, workspaceRoot)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
	return result, rpcerr.ToStatus(ctx, err)
}

// GetFileDiffContents 读取单文件双侧（或未合并冲突三阶段）完整 UTF-8 原文与元信息。
func (s *WorkspaceServer) GetFileDiffContents(ctx context.Context, req *corev1.GetFileDiffContentsRequest) (*corev1.GetFileDiffContentsResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.GetFileDiffContents(ctx, req)
	return result, rpcerr.ToStatus(ctx, err)
}

// ListGitCommits 分页查询指定工作区 Git 仓库的提交历史与引用装饰信息。
func (s *WorkspaceServer) ListGitCommits(ctx context.Context, req *corev1.ListGitCommitsRequest) (*corev1.ListGitCommitsResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root is required")
	}
	result, err := s.workspace.ListGitCommits(ctx, req)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return result, nil
}

// GetGitCommitDetail 返回指定提交的完整元数据、正文与变更文件列表。
func (s *WorkspaceServer) GetGitCommitDetail(ctx context.Context, req *corev1.GetGitCommitDetailRequest) (*corev1.GetGitCommitDetailResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" || strings.TrimSpace(req.GetCommitHash()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root and commit_hash are required")
	}
	result, err := s.workspace.GetGitCommitDetail(ctx, req)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return result, nil
}

// GetGitCommitFileDiff 返回指定提交下单个文件相对指定父提交的统一补丁与行数统计。
func (s *WorkspaceServer) GetGitCommitFileDiff(ctx context.Context, req *corev1.GetGitCommitFileDiffRequest) (*corev1.GetFileDiffResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	if req == nil || strings.TrimSpace(req.GetWorkspaceRoot()) == "" || strings.TrimSpace(req.GetCommitHash()) == "" || strings.TrimSpace(req.GetRelativePath()) == "" {
		return nil, status.Error(codes.InvalidArgument, "workspace_root, commit_hash, and relative_path are required")
	}
	result, err := s.workspace.GetGitCommitFileDiff(ctx, req)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return result, nil
}

// StageWorkspaceFiles 暂存或取消暂存工作区文件。
func (s *WorkspaceServer) StageWorkspaceFiles(ctx context.Context, req *corev1.StageWorkspaceFilesRequest) (*corev1.StageWorkspaceFilesResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.StageWorkspaceFiles(ctx, req.GetWorkspaceRoot(), req.GetPaths(), req.GetUnstage())
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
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
		return nil, rpcerr.ToStatus(ctx, err)
	}
	return &corev1.CommitWorkspaceChangesResponse{CommitHash: hash, Status: result}, nil
}

// SuggestCommitMessage 基于当前仓库已暂存的非敏感变更统一路由生成 Git 提交说明草稿（design/0067 §3.4）。
//
// 该方法严格只读，绝不执行任何 Git 写操作；仅采集 staged == true 的变更，过滤敏感路径、锁文件与二进制文件，
// 并将统一补丁按 UTF-8 字符边界截断至 12 KiB。按 prefer_source 决定来源：
//
//   - "builtin"：仅走内置 [platformai.FeatureCommitAssist]；
//   - "plugin"：仅走已注入的插件提交说明回调；
//   - "" 或 "auto"：内置已启用且模型就绪时优先走内置能力，否则回退插件回调；均不可用时返回友好引导文案。
func (s *WorkspaceServer) SuggestCommitMessage(ctx context.Context, req *corev1.SuggestCommitMessageRequest) (*corev1.SuggestCommitMessageResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	prefer := strings.ToLower(strings.TrimSpace(req.GetPreferSource()))
	switch prefer {
	case "", "auto", "builtin", "plugin":
	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported prefer_source %q", req.GetPreferSource())
	}

	targetRoot, mountAlias, err := s.resolveCommitWorkspaceRoot(ctx, req)
	if err != nil {
		return nil, err
	}
	gitStatus, err := s.workspace.GitStatus(ctx, targetRoot)
	if err != nil {
		return nil, rpcerr.ToStatus(ctx, err)
	}
	uiLocale := i18n.LocaleFromContext(ctx)
	if gitStatus == nil || !gitStatus.GetIsGitRepo() {
		return &corev1.SuggestCommitMessageResponse{
			Ok:           false,
			ErrorMessage: i18n.T(uiLocale, "workspace.commit_not_git_repo", nil),
		}, nil
	}

	staged := listRealStagedChanges(ctx, targetRoot, gitStatus)
	if len(staged) == 0 {
		if s.commitRunner != nil && prefer != "plugin" {
			s.commitRunner.RecordActivity(platformai.ActivityRecord{
				Feature:   platformai.FeatureCommitAssist,
				Status:    "skipped",
				Trigger:   "manual",
				ErrorCode: "material_empty",
				Message:   i18n.T(uiLocale, "workspace.commit_activity_no_staged", nil),
			})
		}
		return &corev1.SuggestCommitMessageResponse{
			Ok:           false,
			ErrorMessage: i18n.T(uiLocale, "workspace.commit_no_staged", nil),
		}, nil
	}

	locale := strings.TrimSpace(req.GetLocale())
	if locale == "" {
		if s.commitRunner != nil {
			locale = strings.TrimSpace(s.commitRunner.ResolveOutputLocale(ctx))
		}
		if locale == "" {
			locale = uiLocale
		}
	}

	runBuiltin := func() (*corev1.SuggestCommitMessageResponse, bool, error) {
		changedPaths, diffExcerpt := s.collectStagedCommitMaterial(ctx, targetRoot, staged)
		if len(changedPaths) == 0 && strings.TrimSpace(diffExcerpt) == "" {
			if s.commitRunner != nil {
				s.commitRunner.RecordActivity(platformai.ActivityRecord{
					Feature:   platformai.FeatureCommitAssist,
					Status:    "skipped",
					Trigger:   "manual",
					ErrorCode: "material_empty",
					Message:   i18n.T(uiLocale, "workspace.commit_activity_filtered_empty", nil),
				})
			}
			return &corev1.SuggestCommitMessageResponse{
				Ok:           false,
				Source:       "builtin",
				ErrorMessage: i18n.T(uiLocale, "workspace.commit_filtered_empty", nil),
			}, false, nil
		}
		return s.suggestCommitBuiltin(ctx, uiLocale, gitStatus.GetBranch(), mountAlias, locale, changedPaths, diffExcerpt)
	}

	switch prefer {
	case "builtin":
		if s.commitRunner == nil || !s.commitRunner.IsFeatureEnabled(ctx, platformai.FeatureCommitAssist) {
			return &corev1.SuggestCommitMessageResponse{
				Ok:           false,
				ErrorMessage: i18n.T(uiLocale, "workspace.commit_not_configured", nil),
			}, nil
		}
		resp, disabled, callErr := runBuiltin()
		if callErr != nil {
			return nil, callErr
		}
		if disabled {
			return &corev1.SuggestCommitMessageResponse{
				Ok:           false,
				ErrorMessage: i18n.T(uiLocale, "workspace.commit_not_configured", nil),
			}, nil
		}
		return resp, nil

	case "plugin":
		if !hasNonSensitiveStagedChange(staged) {
			return &corev1.SuggestCommitMessageResponse{
				Ok:           false,
				Source:       "plugin",
				ErrorMessage: i18n.T(uiLocale, "workspace.commit_filtered_empty", nil),
			}, nil
		}
		return s.suggestCommitPlugin(ctx, uiLocale, targetRoot, req, locale, false)

	default: // "" || "auto"
		if s.commitRunner != nil && s.commitRunner.IsFeatureEnabled(ctx, platformai.FeatureCommitAssist) {
			resp, disabled, callErr := runBuiltin()
			if callErr != nil {
				return nil, callErr
			}
			if !disabled {
				return resp, nil
			}
		}
		if !hasNonSensitiveStagedChange(staged) {
			return &corev1.SuggestCommitMessageResponse{
				Ok:           false,
				ErrorMessage: i18n.T(uiLocale, "workspace.commit_filtered_empty", nil),
			}, nil
		}
		return s.suggestCommitPlugin(ctx, uiLocale, targetRoot, req, locale, true)
	}
}

// ListDirectory 列出工作区目录的单层条目。
func (s *WorkspaceServer) ListDirectory(ctx context.Context, req *corev1.ListDirectoryRequest) (*corev1.ListDirectoryResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.ListDirectory(ctx, req.GetWorkspaceRoot(), req.GetRelativeDir(), req.GetIncludeIgnored())
	return result, rpcerr.ToStatus(ctx, err)
}

// ReadWorkspaceFile 读取工作区文件预览及元数据。
func (s *WorkspaceServer) ReadWorkspaceFile(ctx context.Context, req *corev1.ReadWorkspaceFileRequest) (*corev1.ReadWorkspaceFileResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.ReadWorkspaceFile(ctx, req.GetWorkspaceRoot(), req.GetRelativePath(), req.GetOffsetBytes(), req.GetMaxBytes(), req.GetAllowBinaryImage())
	return result, rpcerr.ToStatus(ctx, err)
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
	return result, rpcerr.ToStatus(ctx, err)
}

// ReadExternalFile 读取工作区之外常规外部文件的受控只读预览及元数据。
func (s *WorkspaceServer) ReadExternalFile(ctx context.Context, req *corev1.ReadExternalFileRequest) (*corev1.ReadExternalFileResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	result, err := s.workspace.ReadExternalFile(ctx, req.GetPath(), req.GetOffsetBytes(), req.GetMaxBytes(), req.GetAllowBinaryImage())
	return result, rpcerr.ToStatus(ctx, err)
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
		return result, rpcerr.ToStatus(ctx, err)
	}
	result, err := s.workspace.WatchWorkspaceDirs(ctx, req.GetWorkspaceRoot(), req.GetRelativeDirs(), req.GetIncludeGitDir())
	return result, rpcerr.ToStatus(ctx, err)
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

const (
	// maxCommitAssistDiffBytes 限制发送给提交说明高阶模型的已暂存统一差异字节上限（design/0067 §3.4）。
	maxCommitAssistDiffBytes = 12 * 1024
	maxCommitAssistPaths     = 60
)

func (s *WorkspaceServer) resolveCommitWorkspaceRoot(ctx context.Context, req *corev1.SuggestCommitMessageRequest) (string, string, error) {
	wsRoot := strings.TrimSpace(req.GetWorkspaceRoot())
	projectID := strings.TrimSpace(req.GetProjectId())
	mountID := strings.TrimSpace(req.GetMountId())

	if projectID != "" && s.pool != nil {
		if pm := s.pool.projectManager(); pm != nil {
			details, err := pm.GetProject(ctx, projectID)
			if err != nil {
				if mountID != "" || wsRoot == "" {
					return "", "", rpcerr.ToStatus(ctx, err)
				}
			} else if details != nil {
				if mountID != "" {
					for _, m := range details.Mounts {
						if m == nil || m.MountID != mountID || m.Status == contracts.MountStatusDetached {
							continue
						}
						candidate := strings.TrimSpace(m.ActiveTargetPath)
						if candidate == "" {
							candidate = strings.TrimSpace(m.OriginRootPath)
						}
						validated, vErr := s.workspace.ValidateRoot(ctx, candidate)
						if vErr != nil {
							return "", "", rpcerr.ToStatus(ctx, vErr)
						}
						return validated, strings.TrimSpace(m.MountAlias), nil
					}
					return "", "", status.Errorf(codes.NotFound, "mount %q not found in project %q", mountID, projectID)
				}
				if wsRoot == "" {
					var active []*contracts.ProjectMountRecord
					for _, m := range details.Mounts {
						if m != nil && m.Status != contracts.MountStatusDetached {
							active = append(active, m)
						}
					}
					if len(active) == 1 {
						candidate := strings.TrimSpace(active[0].ActiveTargetPath)
						if candidate == "" {
							candidate = strings.TrimSpace(active[0].OriginRootPath)
						}
						validated, vErr := s.workspace.ValidateRoot(ctx, candidate)
						if vErr != nil {
							return "", "", rpcerr.ToStatus(ctx, vErr)
						}
						return validated, strings.TrimSpace(active[0].MountAlias), nil
					}
					return "", "", status.Error(codes.InvalidArgument, "workspace_root or mount_id is required")
				}
				validated, vErr := s.workspace.ValidateRoot(ctx, wsRoot)
				if vErr != nil {
					return "", "", rpcerr.ToStatus(ctx, vErr)
				}
				for _, m := range details.Mounts {
					if m == nil || m.Status == contracts.MountStatusDetached {
						continue
					}
					if (m.ActiveTargetPath != "" && utility.SameWorkspacePath(validated, m.ActiveTargetPath)) ||
						(m.OriginRootPath != "" && utility.SameWorkspacePath(validated, m.OriginRootPath)) {
						return validated, strings.TrimSpace(m.MountAlias), nil
					}
				}
				return validated, fallbackWorkspaceAlias(validated), nil
			}
		}
	}

	if wsRoot == "" {
		return "", "", status.Error(codes.InvalidArgument, "workspace_root is required")
	}
	validated, err := s.workspace.ValidateRoot(ctx, wsRoot)
	if err != nil {
		return "", "", rpcerr.ToStatus(ctx, err)
	}
	return validated, fallbackWorkspaceAlias(validated), nil
}

func fallbackWorkspaceAlias(root string) string {
	base := strings.TrimSpace(filepath.Base(root))
	if base == "" || base == "." || base == "/" || base == string(filepath.Separator) {
		return ""
	}
	return base
}

// listRealStagedChanges 以只读方式读取真实 `.git/index` 中的已暂存文件列表，
// 使 SuggestCommitMessage 在 GitStatus 转为统一 HEAD ↔ Worktree 视图后仍严格仅对真实已暂存变更生成提交说明。
func listRealStagedChanges(
	ctx context.Context,
	targetRoot string,
	fallbackStatus *corev1.GetGitStatusResponse,
) []*corev1.GitFileChange {
	cmd := utility.NewHiddenCommandContext(
		ctx,
		"git",
		"-C", targetRoot,
		"--no-optional-locks",
		"diff",
		"--cached",
		"--no-ext-diff",
		"--no-textconv",
		"--no-color",
		"-M",
		"--name-status",
		"-z",
		"--relative",
	)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "LC_ALL=C", "GIT_OPTIONAL_LOCKS=0")
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		var staged []*corev1.GitFileChange
		for _, ch := range fallbackStatus.GetChanges() {
			if ch != nil && ch.GetStaged() {
				staged = append(staged, ch)
			}
		}
		return staged
	}
	records := strings.Split(stdout.String(), "\x00")
	out := make([]*corev1.GitFileChange, 0, len(records)/2)
	for i := 0; i < len(records); i++ {
		code := records[i]
		if code == "" {
			continue
		}
		if (strings.HasPrefix(code, "R") || strings.HasPrefix(code, "C")) && i+2 < len(records) {
			oldP := records[i+1]
			newP := records[i+2]
			i += 2
			if newP != "" {
				out = append(out, &corev1.GitFileChange{
					Path:    newP,
					OldPath: oldP,
					Status:  code[:1],
					Staged:  true,
				})
			}
			continue
		}
		if i+1 >= len(records) {
			break
		}
		p := records[i+1]
		i++
		if p != "" {
			out = append(out, &corev1.GitFileChange{
				Path:   p,
				Status: code[:1],
				Staged: true,
			})
		}
	}
	return out
}

func (s *WorkspaceServer) collectStagedCommitMaterial(
	ctx context.Context,
	targetRoot string,
	staged []*corev1.GitFileChange,
) ([]string, string) {
	seen := make(map[string]struct{}, len(staged))
	changedPaths := make([]string, 0, min(len(staged), maxCommitAssistPaths))
	var diffBuf strings.Builder

	for _, ch := range staged {
		if ch == nil {
			continue
		}
		relPath := strings.TrimSpace(ch.GetPath())
		if relPath == "" {
			continue
		}
		if isCommitAssistBlockedPath(relPath) || isCommitAssistBlockedPath(ch.GetOldPath()) {
			continue
		}
		if ch.GetStagedIsBinary() || ch.GetIsBinary() {
			continue
		}
		if _, dup := seen[relPath]; dup {
			continue
		}
		seen[relPath] = struct{}{}

		if diffBuf.Len() < maxCommitAssistDiffBytes {
			rem := uint32(maxCommitAssistDiffBytes - diffBuf.Len())
			dResp, dErr := s.workspace.GetFileDiff(ctx, targetRoot, relPath, true, 2, rem)
			if dErr == nil && dResp != nil {
				if dResp.GetIsBinary() {
					continue
				}
				if patch := strings.TrimSpace(dResp.GetUnifiedDiff()); patch != "" {
					if diffBuf.Len() > 0 {
						diffBuf.WriteByte('\n')
					}
					diffBuf.WriteString(patch)
				}
			}
		}
		if len(changedPaths) < maxCommitAssistPaths {
			changedPaths = append(changedPaths, relPath)
		}
	}

	excerpt := diffBuf.String()
	if !utf8.ValidString(excerpt) {
		excerpt = strings.ToValidUTF8(excerpt, "")
	}
	excerpt = truncateUTF8Bytes(excerpt, maxCommitAssistDiffBytes)
	return changedPaths, excerpt
}

func hasNonSensitiveStagedChange(staged []*corev1.GitFileChange) bool {
	for _, ch := range staged {
		if ch == nil {
			continue
		}
		relPath := strings.TrimSpace(ch.GetPath())
		if relPath == "" || isCommitAssistBlockedPath(relPath) || isCommitAssistBlockedPath(ch.GetOldPath()) {
			continue
		}
		if ch.GetStagedIsBinary() || ch.GetIsBinary() {
			continue
		}
		return true
	}
	return false
}

// isCommitAssistBlockedPath 拦截高风险凭据、私钥、环境配置及庞大锁文件，避免送往外部模型或插件（design/0067 §3.4）。
func isCommitAssistBlockedPath(relPath string) bool {
	cleaned := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(relPath, `\`, "/")))
	if cleaned == "" {
		return false
	}
	for _, seg := range strings.Split(cleaned, "/") {
		if seg == "" {
			continue
		}
		switch {
		case seg == ".git",
			strings.HasPrefix(seg, ".env"),
			strings.Contains(seg, "secret"),
			strings.Contains(seg, "credential"),
			strings.Contains(seg, "id_rsa"),
			strings.Contains(seg, "id_ed25519"),
			seg == "auth.json",
			seg == ".npmrc",
			seg == ".netrc",
			seg == ".aws",
			seg == ".ssh",
			strings.HasSuffix(seg, ".pem"),
			strings.HasSuffix(seg, ".key"),
			strings.HasSuffix(seg, ".p12"),
			strings.HasSuffix(seg, ".pfx"),
			strings.HasSuffix(seg, ".lock"),
			seg == "pnpm-lock.yaml",
			seg == "package-lock.json",
			seg == "go.sum":
			return true
		}
	}
	return false
}

func (s *WorkspaceServer) suggestCommitBuiltin(
	ctx context.Context,
	uiLocale string,
	branch, mountAlias, locale string,
	changedPaths []string,
	diffExcerpt string,
) (*corev1.SuggestCommitMessageResponse, bool, error) {
	grant, err := s.commitRunner.PrepareCommitAssist(ctx)
	if err != nil {
		return nil, true, nil
	}
	draft, err := grant.SuggestCommitMessage(ctx, branch, mountAlias, locale, changedPaths, diffExcerpt)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, mapDomainError(ctx.Err())
		}
		if errors.Is(err, contracts.ErrCapabilityDisabled) {
			return nil, true, nil
		}
		return &corev1.SuggestCommitMessageResponse{
			Ok:           false,
			Source:       "builtin",
			ErrorMessage: i18n.T(uiLocale, "workspace.commit_builtin_failed", nil),
		}, false, nil
	}
	return &corev1.SuggestCommitMessageResponse{
		Ok:            true,
		Source:        "builtin",
		ProviderLabel: formatCommitProviderLabel(draft.ProviderID, draft.ModelID),
		Subject:       draft.Subject,
		Body:          draft.Body,
	}, false, nil
}

func (s *WorkspaceServer) suggestCommitPlugin(
	ctx context.Context,
	uiLocale string,
	targetRoot string,
	req *corev1.SuggestCommitMessageRequest,
	locale string,
	fallbackAuto bool,
) (*corev1.SuggestCommitMessageResponse, error) {
	if s.pluginCommitFunc == nil {
		if fallbackAuto {
			return &corev1.SuggestCommitMessageResponse{
				Ok:           false,
				ErrorMessage: i18n.T(uiLocale, "workspace.commit_not_configured", nil),
			}, nil
		}
		return &corev1.SuggestCommitMessageResponse{
			Ok:           false,
			Source:       "plugin",
			ErrorMessage: i18n.T(uiLocale, "workspace.commit_plugin_unavailable", nil),
		}, nil
	}
	pResp, err := s.pluginCommitFunc(ctx, &corev1.SuggestPluginCommitMessageRequest{
		WorkspaceRoot: targetRoot,
		ProjectId:     strings.TrimSpace(req.GetProjectId()),
		MountId:       strings.TrimSpace(req.GetMountId()),
		Locale:        locale,
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, mapDomainError(ctx.Err())
		}
		if isPluginUnavailableErr(err) {
			if fallbackAuto {
				return &corev1.SuggestCommitMessageResponse{
					Ok:           false,
					ErrorMessage: i18n.T(uiLocale, "workspace.commit_not_configured", nil),
				}, nil
			}
			return &corev1.SuggestCommitMessageResponse{
				Ok:           false,
				Source:       "plugin",
				ErrorMessage: i18n.T(uiLocale, "workspace.commit_plugin_unavailable", nil),
			}, nil
		}
		return &corev1.SuggestCommitMessageResponse{
			Ok:           false,
			Source:       "plugin",
			ErrorMessage: i18n.T(uiLocale, "workspace.commit_plugin_failed", nil),
		}, nil
	}
	if pResp == nil {
		return &corev1.SuggestCommitMessageResponse{
			Ok:           false,
			Source:       "plugin",
			ErrorMessage: i18n.T(uiLocale, "workspace.commit_plugin_empty", nil),
		}, nil
	}
	return &corev1.SuggestCommitMessageResponse{
		Ok:            pResp.GetOk(),
		Source:        "plugin",
		ProviderLabel: strings.TrimSpace(pResp.GetPluginId()),
		Subject:       pResp.GetSubject(),
		Body:          pResp.GetBody(),
		ErrorMessage:  pResp.GetErrorMessage(),
	}, nil
}

func isPluginUnavailableErr(err error) bool {
	if errors.Is(err, contracts.ErrNotFound) || errors.Is(err, contracts.ErrPreconditionFailed) || errors.Is(err, contracts.ErrUnsupported) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	switch st.Code() {
	case codes.NotFound, codes.FailedPrecondition, codes.Unimplemented:
		return true
	default:
		return false
	}
}

func formatCommitProviderLabel(providerID, modelID string) string {
	p := strings.TrimSpace(providerID)
	m := strings.TrimSpace(modelID)
	switch {
	case p != "" && m != "":
		return p + " / " + m
	case p != "":
		return p
	default:
		return m
	}
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
