package plugin

import (
	"context"
	"fmt"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 导出 host.git@v1 提交历史与引用对比处理器（design/0078 v2）
// ==============================

const (
	defaultPluginCommitListLimit = 20
	maxPluginCommitListLimit     = 50
	defaultPluginCompareCommits  = 30
	maxPluginCompareCommits      = 100
)

// ListGitCommits 校验入站令牌后委托 [HostCallbackHub.ListGitCommitsForAuth]。
func (h *HostCallbackHub) ListGitCommits(ctx context.Context, req *pluginv1.ListGitCommitsRequest) (*pluginv1.ListGitCommitsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.ListGitCommitsForAuth(ctx, auth, req)
}

// ListGitCommitsForAuth 校验 `host.git@v1`、`git:history` 与授权 Mount 作用域后，
// 分页查询提交历史摘要并强制拦截 `-` 选项注入与 `refs/verdor/*` 内部快照引用。
func (h *HostCallbackHub) ListGitCommitsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.ListGitCommitsRequest) (*pluginv1.ListGitCommitsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:history") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks git:history permission (host.git@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	branchRef, err := sanitizePluginGitRef(req.GetBranchRef(), true)
	if err != nil {
		return nil, err
	}
	query := strings.TrimSpace(req.GetQuery())
	if strings.ContainsRune(query, '\x00') {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "query contains invalid NUL byte")
	}
	reader, err := h.gitHistoryReader()
	if err != nil {
		return nil, err
	}
	limit := clampLimit(req.GetLimit(), defaultPluginCommitListLimit, maxPluginCommitListLimit)
	resp, err := reader.ListGitCommits(ctx, auth.Scope.ProjectID, mountID, branchRef, query, strings.TrimSpace(req.GetCursor()), limit)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp == nil {
		resp = &pluginv1.ListGitCommitsResponse{MountId: mountID}
	} else if resp.MountId == "" {
		resp.MountId = mountID
	}
	return resp, nil
}

// GetGitCommitDetail 校验入站令牌后委托 [HostCallbackHub.GetGitCommitDetailForAuth]。
func (h *HostCallbackHub) GetGitCommitDetail(ctx context.Context, req *pluginv1.GetGitCommitDetailRequest) (*pluginv1.GetGitCommitDetailResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetGitCommitDetailForAuth(ctx, auth, req)
}

// GetGitCommitDetailForAuth 校验 `host.git@v1`、`git:history` 与授权 Mount 作用域后，
// 返回指定提交（空串或 `"HEAD"` 解析为当前 HEAD）的脱敏元数据、正文与变更文件清单。
func (h *HostCallbackHub) GetGitCommitDetailForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetGitCommitDetailRequest) (*pluginv1.GetGitCommitDetailResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:history") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks git:history permission (host.git@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	commitSHA, err := sanitizePluginGitRef(req.GetCommitSha(), true)
	if err != nil {
		return nil, err
	}
	reader, err := h.gitHistoryReader()
	if err != nil {
		return nil, err
	}
	resp, err := reader.GetGitCommitDetail(ctx, auth.Scope.ProjectID, mountID, commitSHA)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp == nil {
		resp = &pluginv1.GetGitCommitDetailResponse{MountId: mountID}
	} else if resp.MountId == "" {
		resp.MountId = mountID
	}
	return resp, nil
}

// GetGitCommitFileDiff 校验入站令牌后委托 [HostCallbackHub.GetGitCommitFileDiffForAuth]。
func (h *HostCallbackHub) GetGitCommitFileDiff(ctx context.Context, req *pluginv1.GetGitCommitFileDiffRequest) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.GetGitCommitFileDiffForAuth(ctx, auth, req)
}

// GetGitCommitFileDiffForAuth 校验 `host.git@v1`、`git:history`（或 `git:diff`）与授权 Mount 作用域后，
// 返回指定提交内非敏感相对路径文件的限长 Unified Diff（硬上限 256 KiB）。
func (h *HostCallbackHub) GetGitCommitFileDiffForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.GetGitCommitFileDiffRequest) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:history") &&
		!auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:diff") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks git:history or git:diff permission (host.git@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	commitSHA, err := sanitizePluginGitRef(req.GetCommitSha(), true)
	if err != nil {
		return nil, err
	}
	relPath, pathErr := sanitizePluginRelativePath(req.GetRelativePath(), false)
	if pathErr != nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, pathErr.Error())
	}
	if isBlockedSensitivePath(relPath) {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED, "diff of sensitive credential files is forbidden")
	}
	reader, err := h.gitHistoryReader()
	if err != nil {
		return nil, err
	}
	ctxLines := req.GetContextLines()
	if ctxLines == 0 {
		ctxLines = defaultDiffContextLines
	}
	if ctxLines > maxDiffContextLines {
		ctxLines = maxDiffContextLines
	}
	maxBytes := clampLimit(req.GetMaxBytes(), defaultWorkspaceDiffBytes, maxWorkspaceDiffBytes)
	resp, err := reader.GetGitCommitFileDiff(ctx, auth.Scope.ProjectID, mountID, commitSHA, relPath, ctxLines, maxBytes)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp == nil {
		resp = &pluginv1.GetGitCommitFileDiffResponse{
			MountId:      mountID,
			CommitSha:    commitSHA,
			RelativePath: relPath,
		}
	} else {
		if resp.MountId == "" {
			resp.MountId = mountID
		}
		if len(resp.UnifiedDiff) > int(maxBytes) {
			raw := []byte(resp.UnifiedDiff[:maxBytes])
			resp.UnifiedDiff = string(raw[:utility.CompleteUTF8Prefix(raw)])
			resp.Truncated = true
		}
	}
	return resp, nil
}

// CompareGitRefs 校验入站令牌后委托 [HostCallbackHub.CompareGitRefsForAuth]。
func (h *HostCallbackHub) CompareGitRefs(ctx context.Context, req *pluginv1.CompareGitRefsRequest) (*pluginv1.CompareGitRefsResponse, error) {
	auth, err := h.authenticateContext(ctx)
	if err != nil {
		return nil, err
	}
	return h.CompareGitRefsForAuth(ctx, auth, req)
}

// CompareGitRefsForAuth 校验 `host.git@v1`、`git:history` 与授权 Mount 作用域后，
// 执行本地 `base_ref...head_ref`（空 head_ref 默认 `"HEAD"`）三点只读对比，严格拦截 `refs/verdor/*`。
func (h *HostCallbackHub) CompareGitRefsForAuth(ctx context.Context, auth *PluginSessionAuth, req *pluginv1.CompareGitRefsRequest) (*pluginv1.CompareGitRefsResponse, error) {
	if err := h.checkAuthActive(auth); err != nil {
		return nil, err
	}
	if !auth.hasAbilityAndPermission(pluginsdk.AbilityHostGit, "git:history") {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			fmt.Sprintf("plugin %q lacks git:history permission (host.git@v1)", auth.PluginID))
	}
	mountID, err := auth.resolveMountID(req.GetMountId())
	if err != nil {
		return nil, err
	}
	baseRef, err := sanitizePluginGitRef(req.GetBaseRef(), false)
	if err != nil {
		return nil, err
	}
	headRaw := strings.TrimSpace(req.GetHeadRef())
	if headRaw == "" {
		headRaw = "HEAD"
	}
	headRef, err := sanitizePluginGitRef(headRaw, false)
	if err != nil {
		return nil, err
	}
	reader, err := h.gitHistoryReader()
	if err != nil {
		return nil, err
	}
	maxCommits := clampLimit(req.GetMaxCommits(), defaultPluginCompareCommits, maxPluginCompareCommits)
	resp, err := reader.CompareGitRefs(ctx, auth.Scope.ProjectID, mountID, baseRef, headRef, maxCommits)
	if err != nil {
		return nil, mapDomainErr(err)
	}
	if resp == nil {
		resp = &pluginv1.CompareGitRefsResponse{
			MountId: mountID,
			BaseRef: baseRef,
			HeadRef: headRef,
		}
	} else if resp.MountId == "" {
		resp.MountId = mountID
	}
	return resp, nil
}

// ==============================
// 私有 Git 引用消毒与扩展读取器提取辅助
// ==============================

func (h *HostCallbackHub) gitHistoryReader() (PluginGitHistoryReader, error) {
	base := h.domainProviders().GitReader
	if base == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "git reader unavailable")
	}
	hr, ok := base.(PluginGitHistoryReader)
	if !ok || hr == nil {
		return nil, pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "git history reader unavailable")
	}
	return hr, nil
}

func sanitizePluginGitRef(raw string, allowEmpty bool) (string, error) {
	ref := strings.TrimSpace(raw)
	if ref == "" {
		if allowEmpty {
			return "", nil
		}
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "git ref is required")
	}
	lower := strings.ToLower(ref)
	if lower == "refs/verdor" ||
		strings.HasPrefix(lower, "refs/verdor/") ||
		strings.HasPrefix(lower, "verdor/") ||
		strings.Contains(lower, "refs/verdor") {
		return "", pluginErrInfo(&pluginv1.PluginErrorInfo{
			Code:       pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_PERMISSION_DENIED,
			Message:    fmt.Sprintf("git ref %q targets protected internal snapshot namespace", ref),
			DetailJson: fmt.Sprintf(`{"reason":%q}`, contracts.ReasonPluginGitRefForbidden),
		})
	}
	if strings.HasPrefix(ref, "-") || strings.Contains(ref, "..") {
		return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT,
			fmt.Sprintf("invalid git ref %q", ref))
	}
	for _, r := range ref {
		if r < 0x20 || r == 0x7f {
			return "", pluginErr(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, "git ref contains control characters")
		}
	}
	return ref, nil
}
