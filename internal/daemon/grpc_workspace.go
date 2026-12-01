package daemon

import (
	"context"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WorkspaceServer adapts contracts.WorkspaceManager and DaemonCorePool to corev1.WorkspaceServiceServer.
type WorkspaceServer struct {
	corev1.UnimplementedWorkspaceServiceServer
	workspace contracts.WorkspaceManager
	pool      *DaemonCorePool
}

// NewWorkspaceServer constructs a WorkspaceServer backed by contracts.WorkspaceManager.
func NewWorkspaceServer(ws contracts.WorkspaceManager, pool *DaemonCorePool) *WorkspaceServer {
	return &WorkspaceServer{workspace: ws, pool: pool}
}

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

func (s *WorkspaceServer) RemoveWorktree(ctx context.Context, req *corev1.RemoveWorktreeRequest) (*corev1.RemoveWorktreeResponse, error) {
	if s.workspace == nil {
		return nil, status.Error(codes.Unimplemented, "workspace manager unavailable")
	}
	if err := s.workspace.RemoveWorktree(ctx, req.GetWorkspaceRoot(), req.GetWorktreePath(), req.GetForce()); err != nil {
		return nil, mapDomainError(err)
	}
	return &corev1.RemoveWorktreeResponse{Removed: true}, nil
}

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
