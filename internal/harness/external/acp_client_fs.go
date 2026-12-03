package external

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/google/uuid"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"github.com/zephyr-agentic/ZephyrDaemon/internal/contracts"
)

// ==============================
// 私有权限审批回调与工作区文件沙箱
// ==============================

func (h *acpClientHandler) RequestPermission(ctx context.Context, req acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	approvalID := "apr_" + uuid.NewString()
	pending := &pendingApproval{
		ch:       make(chan contracts.ApprovalDecision, 1),
		cancelCh: make(chan struct{}),
	}

	tcID := string(req.ToolCall.ToolCallId)
	toolName := ""
	if n, ok := req.ToolCall.Name.Value(); ok && strings.TrimSpace(n) != "" {
		toolName = strings.TrimSpace(n)
	} else if t, ok := req.ToolCall.Title.Value(); ok && strings.TrimSpace(t) != "" {
		toolName = strings.TrimSpace(t)
	}
	if toolName == "" {
		h.sess.mu.Lock()
		if tracked := h.sess.toolCalls[tcID]; tracked != nil {
			toolName = tracked.Name
		}
		h.sess.mu.Unlock()
	}
	if toolName == "" {
		toolName = "acp_tool"
	}

	rawInput, _ := req.ToolCall.RawInput.Value()
	reason := ""
	if t, ok := req.ToolCall.Title.Value(); ok && strings.TrimSpace(t) != "" {
		reason = strings.TrimSpace(t)
	}
	if reason == "" {
		reason = fmt.Sprintf("ACP agent requests permission for %s", toolName)
	}

	h.sess.mu.Lock()
	if h.sess.closing || h.sess.closed {
		h.sess.mu.Unlock()
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
	h.sess.pendingApprovals[approvalID] = pending
	h.sess.mu.Unlock()

	defer func() {
		h.sess.mu.Lock()
		delete(h.sess.pendingApprovals, approvalID)
		h.sess.mu.Unlock()
	}()

	h.sess.emit(contracts.CanonicalEvent{
		Kind:            contracts.CanonicalEventApprovalRequested,
		ApprovalID:      approvalID,
		ToolCallID:      tcID,
		ToolName:        toolName,
		InputJSON:       rawJSONToString(rawInput),
		ApprovalReason:  reason,
		SupportsRewrite: false,
		TimestampUnixMs: time.Now().UnixMilli(),
	})

	turnCancelCh := h.sess.currentTurnCancelCh()

	select {
	case dec := <-pending.ch:
		return acp.RequestPermissionResponse{
			Outcome: mapApprovalDecisionToACP(dec.Kind, req.Options),
		}, nil
	case <-pending.cancelCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-turnCancelCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-h.sess.closedCh:
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	case <-ctx.Done():
		return acp.RequestPermissionResponse{
			Outcome: acp.NewRequestPermissionOutcomeCancelled(),
		}, nil
	}
}

func (h *acpClientHandler) ReadTextFile(_ context.Context, req acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	resolved, err := validateWorkspacePath(h.sess.workspaceRoot, req.Path)
	if err != nil {
		return acp.ReadTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		return acp.ReadTextFileResponse{}, err
	}
	content := string(data)
	if req.Line != nil || req.Limit != nil {
		lines := strings.Split(content, "\n")
		start := 0
		if req.Line != nil && *req.Line > 1 {
			start = int(*req.Line - 1)
			if start > len(lines) {
				start = len(lines)
			}
		}
		end := len(lines)
		if req.Limit != nil && *req.Limit > 0 {
			if candidate := start + int(*req.Limit); candidate < end {
				end = candidate
			}
		}
		content = strings.Join(lines[start:end], "\n")
	}
	return acp.ReadTextFileResponse{Content: content}, nil
}

func (h *acpClientHandler) WriteTextFile(_ context.Context, req acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	resolved, err := validateWorkspacePath(h.sess.workspaceRoot, req.Path)
	if err != nil {
		return acp.WriteTextFileResponse{}, acp.NewInvalidParams(map[string]any{"error": err.Error()})
	}
	if dir := filepath.Dir(resolved); dir != "" {
		if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
			return acp.WriteTextFileResponse{}, mkErr
		}
	}
	if err := os.WriteFile(resolved, []byte(req.Content), 0o644); err != nil {
		return acp.WriteTextFileResponse{}, err
	}
	return acp.WriteTextFileResponse{}, nil
}

func (h *acpClientHandler) CreateTerminal(_ context.Context, _ acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	return acp.CreateTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalCreate)
}

func (h *acpClientHandler) KillTerminal(_ context.Context, _ acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	return acp.KillTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalKill)
}

func (h *acpClientHandler) ReleaseTerminal(_ context.Context, _ acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	return acp.ReleaseTerminalResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalRelease)
}

func (h *acpClientHandler) TerminalOutput(_ context.Context, _ acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	return acp.TerminalOutputResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalOutput)
}

func (h *acpClientHandler) WaitForTerminalExit(_ context.Context, _ acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	return acp.WaitForTerminalExitResponse{}, acp.NewMethodNotFound(acp.ClientMethodTerminalWaitForExit)
}

func (h *acpClientHandler) CreateElicitation(_ context.Context, _ acp.CreateElicitationRequest) (acp.CreateElicitationResponse, error) {
	return acp.CreateElicitationResponse{}, acp.NewMethodNotFound(acp.ClientMethodElicitationCreate)
}

func (h *acpClientHandler) CompleteElicitation(_ context.Context, _ acp.CompleteElicitationNotification) error {
	return nil
}

// validateWorkspacePath 确保 targetPath 在解析符号链接（包含尚未创建的叶节点与中间目录）后严格处于 workspaceRoot 内，
// 用于阻断任何路径穿越、工作区外绝对路径访问与符号链接逃逸攻击。
func validateWorkspacePath(workspaceRoot, targetPath string) (string, error) {
	if strings.TrimSpace(workspaceRoot) == "" {
		return "", errors.New("workspace root is empty")
	}
	if strings.TrimSpace(targetPath) == "" {
		return "", errors.New("path is empty")
	}

	rootAbs, err := filepath.Abs(workspaceRoot)
	if err != nil {
		return "", fmt.Errorf("resolve workspace root: %w", err)
	}
	rootReal, err := evalSymlinksAllowMissing(rootAbs)
	if err != nil {
		return "", fmt.Errorf("evaluate workspace root symlinks: %w", err)
	}

	candidate := targetPath
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(rootReal, candidate)
	}
	candidate = filepath.Clean(candidate)

	resolved, err := evalSymlinksAllowMissing(candidate)
	if err != nil {
		return "", fmt.Errorf("evaluate target path symlinks: %w", err)
	}

	rel, err := filepath.Rel(rootReal, resolved)
	if err != nil {
		return "", fmt.Errorf("compute relative workspace path: %w", err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q escapes workspace root %q", targetPath, workspaceRoot)
	}
	return resolved, nil
}

// evalSymlinksAllowMissing 对 p 最深的现存前缀目录解析真实符号链接路径，
// 再重新拼接尚未落盘的尾部子路径段。
func evalSymlinksAllowMissing(p string) (string, error) {
	cleaned := filepath.Clean(p)
	var suffix []string
	cur := cleaned
	for {
		realPath, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				realPath = filepath.Join(realPath, suffix[i])
			}
			return filepath.Clean(realPath), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned, nil
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func mapApprovalDecisionToACP(kind corev1.ApprovalDecisionKind, options []acp.PermissionOption) acp.RequestPermissionOutcome {
	findKind := func(targets ...acp.PermissionOptionKind) (acp.PermissionOptionId, bool) {
		for _, target := range targets {
			for _, opt := range options {
				if opt.Kind == target {
					return opt.OptionId, true
				}
			}
		}
		return "", false
	}

	switch kind {
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW_ALWAYS:
		if id, ok := findKind(acp.PermissionOptionKindAllowAlways, acp.PermissionOptionKindAllowOnce); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_ALLOW:
		if id, ok := findKind(acp.PermissionOptionKindAllowOnce, acp.PermissionOptionKindAllowAlways); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
	case corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY:
		if id, ok := findKind(acp.PermissionOptionKindRejectOnce, acp.PermissionOptionKindRejectAlways); ok {
			return acp.NewRequestPermissionOutcomeSelected(id)
		}
		return acp.NewRequestPermissionOutcomeCancelled()
	default:
		return acp.NewRequestPermissionOutcomeCancelled()
	}

	if len(options) > 0 && kind != corev1.ApprovalDecisionKind_APPROVAL_DECISION_KIND_DENY {
		return acp.NewRequestPermissionOutcomeSelected(options[0].OptionId)
	}
	return acp.NewRequestPermissionOutcomeCancelled()
}
