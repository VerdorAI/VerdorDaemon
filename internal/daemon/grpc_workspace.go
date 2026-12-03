package daemon

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WorkspaceServer 将 [contracts.WorkspaceManager] 与 [DaemonCorePool] 适配为 [corev1.WorkspaceServiceServer]。
//
// 当底层 workspace 未注入时，除 ListCommands 外的方法均返回 [codes.Unimplemented]。
type WorkspaceServer struct {
	corev1.UnimplementedWorkspaceServiceServer
	workspace contracts.WorkspaceManager // 工作区文件检索、Git 与 Worktree 管理器
	pool      *DaemonCorePool            // 核心会话运行时池（用于按会话查询可用斜杠命令）
}

// NewWorkspaceServer 构造基于 ws 与 pool 的 [WorkspaceServer] 实例。
func NewWorkspaceServer(ws contracts.WorkspaceManager, pool *DaemonCorePool) *WorkspaceServer {
	return &WorkspaceServer{workspace: ws, pool: pool}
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

// ListSkills 扫描并返回指定工作区下可用的技能定义列表。
func (s *WorkspaceServer) ListSkills(ctx context.Context, req *corev1.ListSkillsRequest) (*corev1.ListSkillsResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	skills, err := s.workspace.ListSkills(ctx, req.GetWorkspaceRoot())
	if err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.ListSkillsResponse{Skills: skills}, nil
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
