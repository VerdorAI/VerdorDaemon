package plugin

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出经宿主审批的受控写操作处理器（Wave 4）
// ==============================

const (
	maxProposedWorkspaceFileBytes   = 512 * 1024 // 单次插件提议修改的最大文本字节数（512 KiB）
	maxEditProposalsPerPlugin       = 16         // 单插件同时保留的最大待决写提案数量
	maxEditProposalsTotal           = 64         // 全局同时保留的最大待决写提案总数
	defaultEditProposalRetentionTTL = 5 * time.Minute
)

type workspaceEditProposal struct {
	proposalID     string
	approvalID     string
	pluginID       string
	workspaceRoot  string
	projectID      string
	mountID        string
	relativePath   string
	newContent     string
	expectedSHA256 string
	proposedSHA256 string
	contentSHA256  string
	createdUnixMs  int64
	expiresUnixMs  int64
	createNew      bool
	applied        bool
}

func (h *HostCallbackHub) proposalNow() time.Time {
	if h != nil && h.nowFn != nil {
		return h.nowFn()
	}
	return time.Now()
}

func (h *HostCallbackHub) pruneEditProposalsLocked(nowMs int64) {
	for id, prop := range h.editProposals {
		if prop == nil || prop.applied || (prop.expiresUnixMs > 0 && nowMs >= prop.expiresUnixMs) {
			if prop != nil {
				prop.newContent = ""
			}
			delete(h.editProposals, id)
		}
	}
}

func (h *HostCallbackHub) evictExcessEditProposalsLocked(pluginID string) {
	for {
		pluginCnt := 0
		var oldestPluginID, oldestAnyID string
		var oldestPluginTs, oldestAnyTs int64
		for id, prop := range h.editProposals {
			if prop == nil {
				delete(h.editProposals, id)
				continue
			}
			if oldestAnyID == "" || prop.createdUnixMs < oldestAnyTs {
				oldestAnyID = id
				oldestAnyTs = prop.createdUnixMs
			}
			if prop.pluginID == pluginID {
				pluginCnt++
				if oldestPluginID == "" || prop.createdUnixMs < oldestPluginTs {
					oldestPluginID = id
					oldestPluginTs = prop.createdUnixMs
				}
			}
		}
		if pluginCnt >= maxEditProposalsPerPlugin && oldestPluginID != "" {
			if old := h.editProposals[oldestPluginID]; old != nil {
				old.newContent = ""
			}
			delete(h.editProposals, oldestPluginID)
			continue
		}
		if len(h.editProposals) >= maxEditProposalsTotal && oldestAnyID != "" {
			if old := h.editProposals[oldestAnyID]; old != nil {
				old.newContent = ""
			}
			delete(h.editProposals, oldestAnyID)
			continue
		}
		break
	}
}

// ProposeWorkspaceEdit 校验 gRPC 入站令牌后委托 [HostCallbackHub.ProposeWorkspaceEditForAuth]。
func (h *HostCallbackHub) ProposeWorkspaceEdit(ctx context.Context, req *pluginv1.ProposeWorkspaceEditRequest) (*pluginv1.ProposeWorkspaceEditResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ProposeWorkspaceEditForAuth(ctx, auth, req)
}

// ProposeWorkspaceEditForAuth 执行 `host.workspace@v1` 两阶段写回的第一阶段：
// 校验写/新建权限、绑定授权 Mount、屏蔽敏感凭据路径、校验 expected_sha256 乐观锁（永禁 force_overwrite），
// 生成不可篡改 Diff 预览并通过宿主独立 [PluginActionApprovalBroker] 创建待用户审批单。
func (h *HostCallbackHub) ProposeWorkspaceEditForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ProposeWorkspaceEditRequest) (*pluginv1.ProposeWorkspaceEditResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "propose workspace edit request is required")
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWorkspace, "workspace:write") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks workspace:write permission (host.workspace@v1)", auth.PluginID))
	}
	if req.GetCreateNew() && !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWorkspace, "workspace:create") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks workspace:create permission (host.workspace@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	relPath, err := sanitizePluginRelativePath(req.GetRelativePath(), false)
	if err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error())
	}
	if isBlockedSensitivePath(relPath) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "writing sensitive credential paths is forbidden")
	}
	if len(req.GetNewContent()) > maxProposedWorkspaceFileBytes {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_QUOTA_EXCEEDED,
			fmt.Sprintf("proposed file content exceeds max size of %d bytes", maxProposedWorkspaceFileBytes))
	}

	expectedSHA := strings.TrimSpace(req.GetExpectedSha256())
	var currentContent string
	var currentSHA string
	wsReader := h.domainProviders().WorkspaceReader
	if req.GetCreateNew() {
		if expectedSHA != "" {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "expected_sha256 must be empty when create_new=true")
		}
		if wsReader != nil {
			if existing, rErr := wsReader.ReadWorkspaceFile(ctx, auth.Scope.ProjectID, mountID, relPath, 64, 0, 0); rErr == nil && existing != nil && existing.GetSha256() != "" {
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT, "file already exists; set create_new=false and provide expected_sha256")
			}
		}
	} else {
		if expectedSHA == "" {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "expected_sha256 is required (force_overwrite is permanently forbidden)")
		}
		if wsReader != nil {
			existing, rErr := wsReader.ReadWorkspaceFile(ctx, auth.Scope.ProjectID, mountID, relPath, maxProposedWorkspaceFileBytes, 0, 0)
			if rErr != nil {
				return nil, mapDomainErr(rErr)
			}
			currentContent = existing.GetContent()
			currentSHA = strings.TrimSpace(existing.GetSha256())
			if currentSHA != "" && currentSHA != expectedSHA {
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT,
					fmt.Sprintf("expected_sha256 mismatch (expected=%s actual=%s)", expectedSHA, currentSHA))
			}
		}
	}

	h.mu.RLock()
	approvals := h.approvals
	h.mu.RUnlock()
	if approvals == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "plugin action approval broker unavailable")
	}

	proposedSum := sha256.Sum256([]byte(req.GetNewContent()))
	proposedSHA := hex.EncodeToString(proposedSum[:])
	diffPreview := buildSimpleUnifiedPreview(relPath, currentContent, req.GetNewContent(), req.GetCreateNew())
	bindingSHA := hashStrings("workspace_edit", auth.PluginID, auth.Scope.ProjectID, mountID, relPath, expectedSHA, proposedSHA, fmt.Sprintf("%v", req.GetCreateNew()))

	approvalInfo, err := approvals.Create(CreatePluginApprovalRequest{
		PluginID:          auth.PluginID,
		PluginDisplayName: auth.Manifest.DisplayName,
		ActionKind:        PluginActionKindWorkspaceEdit,
		TargetSummary:     fmt.Sprintf("%s:%s", mountID, relPath),
		PreviewDiff:       diffPreview,
		ContentSHA256:     bindingSHA,
		Reason:            strings.TrimSpace(req.GetReason()),
		ProjectID:         auth.Scope.ProjectID,
		SessionID:         auth.Scope.BoundSessionID,
		MountID:           mountID,
		GrantRevision:     auth.Scope.GrantRevision,
	})
	if err != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, err.Error())
	}

	var randBuf [12]byte
	_, _ = rand.Read(randBuf[:])
	proposalID := "wprop_" + hex.EncodeToString(randBuf[:])

	now := h.proposalNow()
	nowMs := now.UnixMilli()
	expMs := approvalInfo.GetExpiresUnixMs()
	if expMs <= 0 {
		expMs = now.Add(defaultEditProposalRetentionTTL).UnixMilli()
	}

	h.proposalMu.Lock()
	if h.editProposals == nil {
		h.editProposals = make(map[string]*workspaceEditProposal)
	}
	h.pruneEditProposalsLocked(nowMs)
	h.evictExcessEditProposalsLocked(auth.PluginID)
	h.editProposals[proposalID] = &workspaceEditProposal{
		proposalID:     proposalID,
		approvalID:     approvalInfo.GetApprovalId(),
		pluginID:       auth.PluginID,
		workspaceRoot:  strings.TrimSpace(auth.WorkspaceRoot),
		projectID:      auth.Scope.ProjectID,
		mountID:        mountID,
		relativePath:   relPath,
		newContent:     req.GetNewContent(),
		expectedSHA256: expectedSHA,
		proposedSHA256: proposedSHA,
		contentSHA256:  bindingSHA,
		createdUnixMs:  nowMs,
		expiresUnixMs:  expMs,
		createNew:      req.GetCreateNew(),
	}
	h.proposalMu.Unlock()

	return &pluginv1.ProposeWorkspaceEditResponse{
		ProposalId:     proposalID,
		ApprovalId:     approvalInfo.GetApprovalId(),
		DiffPreview:    diffPreview,
		TargetSha256:   currentSHA,
		ProposedSha256: proposedSHA,
		ExpiresUnixMs:  approvalInfo.GetExpiresUnixMs(),
	}, nil
}

// ApplyApprovedWorkspaceEdit 校验 gRPC 入站令牌后委托 [HostCallbackHub.ApplyApprovedWorkspaceEditForAuth]。
func (h *HostCallbackHub) ApplyApprovedWorkspaceEdit(ctx context.Context, req *pluginv1.ApplyApprovedWorkspaceEditRequest) (*pluginv1.ApplyApprovedWorkspaceEditResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ApplyApprovedWorkspaceEditForAuth(ctx, auth, req)
}

// ApplyApprovedWorkspaceEditForAuth 执行两阶段写回的第二阶段：
// 一次性消费用户批准的宿主审批单（防篡改、防重放、防撤权后执行），再经 WorkspaceWriter 乐观锁原子落盘。
func (h *HostCallbackHub) ApplyApprovedWorkspaceEditForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ApplyApprovedWorkspaceEditRequest) (*pluginv1.ApplyApprovedWorkspaceEditResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.GetProposalId()) == "" || strings.TrimSpace(req.GetApprovalId()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "proposal_id and approval_id are required")
	}

	nowMs := h.proposalNow().UnixMilli()
	propID := strings.TrimSpace(req.GetProposalId())
	h.proposalMu.Lock()
	h.pruneEditProposalsLocked(nowMs)
	prop := h.editProposals[propID]
	h.proposalMu.Unlock()
	if prop == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, "workspace edit proposal not found")
	}
	if prop.pluginID != auth.PluginID {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "proposal belongs to another plugin")
	}
	if prop.approvalID != strings.TrimSpace(req.GetApprovalId()) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, "approval_id does not match proposal")
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWorkspace, "workspace:write") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "plugin lacks workspace:write permission")
	}
	if prop.createNew && !auth.hasAbilityAndPermission(pluginsdk.AbilityHostWorkspace, "workspace:create") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "plugin lacks workspace:create permission")
	}
	if _, err := auth.resolveMountID(prop.mountID); err != nil {
		return nil, err
	}

	h.mu.RLock()
	approvals := h.approvals
	revChecker := h.grantRevChecker
	h.mu.RUnlock()
	if approvals == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "plugin action approval broker unavailable")
	}
	currentRev := auth.Scope.GrantRevision
	if revChecker != nil {
		if r := revChecker(auth.WorkspaceRoot, auth.PluginID); r > currentRev {
			currentRev = r
		}
	}
	if _, err := approvals.ConsumeApproved(prop.approvalID, auth.PluginID, PluginActionKindWorkspaceEdit, prop.contentSHA256, currentRev); err != nil {
		return nil, mapApprovalConsumeErr(err, prop.approvalID)
	}

	writer := h.domainProviders().WorkspaceWriter
	if writer == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace writer unavailable")
	}
	newSHA, sizeBytes, err := writer.ApplyWorkspaceEdit(ctx, prop.projectID, prop.mountID, prop.relativePath, prop.newContent, prop.expectedSHA256, prop.createNew)
	if err != nil {
		return nil, mapDomainErr(err)
	}

	h.proposalMu.Lock()
	prop.applied = true
	prop.newContent = ""
	delete(h.editProposals, prop.proposalID)
	h.proposalMu.Unlock()

	return &pluginv1.ApplyApprovedWorkspaceEditResponse{
		Applied:      true,
		MountId:      prop.mountID,
		RelativePath: prop.relativePath,
		NewSha256:    newSHA,
		SizeBytes:    sizeBytes,
	}, nil
}

// RequestGitOperation 校验 gRPC 入站令牌后委托 [HostCallbackHub.RequestGitOperationForAuth]。
func (h *HostCallbackHub) RequestGitOperation(ctx context.Context, req *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.RequestGitOperationForAuth(ctx, auth, req)
}

// RequestGitOperationForAuth 执行 `host.git@v1` 受控写操作（stage / commit / worktree_create）：
// 强制精确路径集、HEAD 一致性校验与宿主独立审批确认（无 approval_id 时创建审批单并返回 APPROVAL_REQUIRED）。
func (h *HostCallbackHub) RequestGitOperationForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.RequestGitOperationRequest) (*pluginv1.RequestGitOperationResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if err := rejectIfDraftScope(auth); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "git operation request is required")
	}
	var (
		requiredPerm string
		actionKind   string
	)
	switch req.GetKind() {
	case pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_STAGE:
		requiredPerm = "git:stage"
		actionKind = PluginActionKindGitStage
	case pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT:
		requiredPerm = "git:commit"
		actionKind = PluginActionKindGitCommit
	case pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_WORKTREE_CREATE:
		requiredPerm = "git:worktree_create"
		actionKind = PluginActionKindGitWorktreeCreate
	default:
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "invalid git operation kind")
	}

	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, requiredPerm) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks %s permission (host.git@v1)", auth.PluginID, requiredPerm))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}

	// 校验精确路径集与操作必填参数。
	cleanPaths := make([]string, 0, len(req.GetRelativePaths()))
	if req.GetKind() == pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_STAGE ||
		req.GetKind() == pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT {
		if len(req.GetRelativePaths()) == 0 {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "explicit relative_paths are required (unscoped git operations are forbidden)")
		}
		for _, rawP := range req.GetRelativePaths() {
			if strings.ContainsAny(rawP, "*?[]") {
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, fmt.Sprintf("wildcard path %q is forbidden", rawP))
			}
			cp, pErr := sanitizePluginRelativePath(rawP, false)
			if pErr != nil {
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, pErr.Error())
			}
			if isBlockedSensitivePath(cp) {
				return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, fmt.Sprintf("sensitive path %q is blocked", cp))
			}
			cleanPaths = append(cleanPaths, cp)
		}
	}
	if req.GetKind() == pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_COMMIT && strings.TrimSpace(req.GetCommitMessage()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "commit_message is required")
	}
	if req.GetKind() == pluginv1.PluginGitOperationKind_PLUGIN_GIT_OPERATION_KIND_WORKTREE_CREATE && strings.TrimSpace(req.GetBranchName()) == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "branch_name is required")
	}

	expectedHead := strings.TrimSpace(req.GetExpectedHeadSha())
	if expectedHead == "" {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "expected_head_sha is required")
	}
	// 强校验当前 HEAD SHA 一致性防 TOCTOU。
	if gitReader := h.domainProviders().GitReader; gitReader != nil {
		sum, gErr := gitReader.GetGitSummary(ctx, auth.Scope.ProjectID, mountID)
		if gErr != nil {
			return nil, mapDomainErr(gErr)
		}
		if curHead := strings.TrimSpace(sum.GetHeadSha()); curHead != "" && curHead != expectedHead {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT,
				fmt.Sprintf("git HEAD mismatch (expected=%s actual=%s)", expectedHead, curHead))
		}
	}

	bindingSHA := hashStrings(actionKind, auth.PluginID, auth.Scope.ProjectID, mountID, expectedHead,
		strings.Join(cleanPaths, "\x00"), strings.TrimSpace(req.GetCommitMessage()), strings.TrimSpace(req.GetBranchName()), strings.TrimSpace(req.GetBaseRef()))

	h.mu.RLock()
	approvals := h.approvals
	revChecker := h.grantRevChecker
	h.mu.RUnlock()
	if approvals == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "plugin action approval broker unavailable")
	}

	approvalID := strings.TrimSpace(req.GetApprovalId())
	if approvalID == "" {
		preview := fmt.Sprintf("kind=%s\nmount=%s\nhead=%s\npaths=%s\nmessage=%s\nbranch=%s",
			actionKind, mountID, expectedHead, strings.Join(cleanPaths, ", "), strings.TrimSpace(req.GetCommitMessage()), strings.TrimSpace(req.GetBranchName()))
		appInfo, err := approvals.Create(CreatePluginApprovalRequest{
			PluginID:          auth.PluginID,
			PluginDisplayName: auth.Manifest.DisplayName,
			ActionKind:        actionKind,
			TargetSummary:     fmt.Sprintf("%s (%s)", mountID, actionKind),
			PreviewDiff:       preview,
			ContentSHA256:     bindingSHA,
			Reason:            strings.TrimSpace(req.GetReason()),
			ProjectID:         auth.Scope.ProjectID,
			SessionID:         auth.Scope.BoundSessionID,
			MountID:           mountID,
			GrantRevision:     auth.Scope.GrantRevision,
		})
		if err != nil {
			return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, err.Error())
		}
		return nil, pluginErrInfo(&pluginv1.PluginErrorInfo{
			Code:       pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED,
			Message:    "user approval is required before executing git write operation",
			ApprovalId: appInfo.GetApprovalId(),
		})
	}

	currentRev := auth.Scope.GrantRevision
	if revChecker != nil {
		if r := revChecker(auth.WorkspaceRoot, auth.PluginID); r > currentRev {
			currentRev = r
		}
	}
	if _, err := approvals.ConsumeApproved(approvalID, auth.PluginID, actionKind, bindingSHA, currentRev); err != nil {
		return nil, mapApprovalConsumeErr(err, approvalID)
	}

	gitWriter := h.domainProviders().GitWriter
	if gitWriter == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "git writer unavailable")
	}
	execReq := &pluginv1.RequestGitOperationRequest{
		MountId:         mountID,
		Kind:            req.GetKind(),
		RelativePaths:   cleanPaths,
		CommitMessage:   strings.TrimSpace(req.GetCommitMessage()),
		BranchName:      strings.TrimSpace(req.GetBranchName()),
		BaseRef:         strings.TrimSpace(req.GetBaseRef()),
		ExpectedHeadSha: expectedHead,
		Reason:          req.GetReason(),
		ApprovalId:      approvalID,
	}
	resp, err := gitWriter.ExecuteGitOperation(ctx, auth.Scope.ProjectID, mountID, execReq)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	resp.ApprovalId = approvalID
	return resp, nil
}

// ==============================
// 私有哈希绑定、Diff 预览与审批错误映射辅助
// ==============================

func hashStrings(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func buildSimpleUnifiedPreview(relPath, oldContent, newContent string, createNew bool) string {
	var b strings.Builder
	if createNew {
		fmt.Fprintf(&b, "--- /dev/null\n+++ b/%s\n", relPath)
	} else {
		fmt.Fprintf(&b, "--- a/%s\n+++ b/%s\n", relPath, relPath)
	}
	oldLines := strings.Split(oldContent, "\n")
	newLines := strings.Split(newContent, "\n")
	if createNew {
		oldLines = nil
	}
	maxPreviewLines := 80
	count := 0
	for _, l := range oldLines {
		if count >= maxPreviewLines {
			b.WriteString("... (preview truncated)\n")
			return b.String()
		}
		b.WriteString("-" + l + "\n")
		count++
	}
	for _, l := range newLines {
		if count >= maxPreviewLines*2 {
			b.WriteString("... (preview truncated)\n")
			return b.String()
		}
		b.WriteString("+" + l + "\n")
		count++
	}
	return b.String()
}

func mapApprovalConsumeErr(err error, approvalID string) error {
	switch {
	case errors.Is(err, ErrPluginApprovalNotApproved), errors.Is(err, ErrPluginApprovalRequired):
		return pluginErrInfo(&pluginv1.PluginErrorInfo{
			Code:       pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_APPROVAL_REQUIRED,
			Message:    err.Error(),
			ApprovalId: approvalID,
		})
	case errors.Is(err, ErrPluginApprovalScopeMismatch):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_SCOPE_MISMATCH, err.Error())
	case errors.Is(err, ErrPluginApprovalRevoked):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, err.Error())
	case errors.Is(err, ErrPluginApprovalHashMismatch), errors.Is(err, ErrPluginApprovalInvalidState):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_CONFLICT, err.Error())
	case errors.Is(err, ErrPluginApprovalNotFound):
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, err.Error())
	default:
		return pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INTERNAL, err.Error())
	}
}
