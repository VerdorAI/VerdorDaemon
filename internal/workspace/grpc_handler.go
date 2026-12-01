package workspace

import (
	"context"
	"errors"
	"strings"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ corev1.WorkspaceServiceServer = (*WorkspaceServiceHandler)(nil)

// CapabilitiesResolver resolves HarnessCapabilities for a given session_id so
// WorkspaceService.ListCommands can filter slash commands honestly by capability.
type CapabilitiesResolver func(ctx context.Context, sessionID string) (*corev1.HarnessCapabilities, error)

// WorkspaceServiceHandler implements zephyr.core.v1.WorkspaceServiceServer.
type WorkspaceServiceHandler struct {
	corev1.UnimplementedWorkspaceServiceServer

	manager     contracts.WorkspaceManager
	capResolver CapabilitiesResolver
}

// NewWorkspaceServiceHandler creates a WorkspaceService gRPC handler.
// capResolver may be nil; when provided, ListCommands queries session capabilities
// to filter unsupported slash commands (e.g. omitting /undo and /redo when
// SupportsCheckpointUndo is false).
func NewWorkspaceServiceHandler(manager contracts.WorkspaceManager, capResolver CapabilitiesResolver) *WorkspaceServiceHandler {
	return &WorkspaceServiceHandler{
		manager:     manager,
		capResolver: capResolver,
	}
}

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

func (h *WorkspaceServiceHandler) ListSkills(ctx context.Context, req *corev1.ListSkillsRequest) (*corev1.ListSkillsResponse, error) {
	if h.manager == nil {
		return nil, status.Error(codes.Internal, "workspace manager not configured")
	}
	workspaceRoot := ""
	if req != nil {
		workspaceRoot = req.GetWorkspaceRoot()
	}
	skills, err := h.manager.ListSkills(ctx, workspaceRoot)
	if err != nil {
		return nil, mapWorkspaceError(err)
	}
	return &corev1.ListSkillsResponse{Skills: skills}, nil
}

type slashCommandSpec struct {
	name            string
	description     string
	usage           string
	requiresCheckpt bool
	requiresCatalog bool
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
			if spec.requiresCheckpt && !caps.GetSupportsCheckpointUndo() {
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

func mapWorkspaceError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, contracts.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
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
