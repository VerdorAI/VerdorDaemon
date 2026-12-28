package app

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/plugin"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"github.com/VerdorAI/VerdorDaemon/internal/workspace"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 私有 host.git@v1 提交历史、单提交 Diff 与引用对比领域适配（design/0078 v2）
// ==============================

const (
	maxPluginCommitBodyBytes = 16 * 1024
	pluginGitEventDebounce   = 200 * time.Millisecond
)

var (
	_ plugin.PluginGitHistoryReader = (*pluginHostAdapter)(nil)

	pluginCommitHexRegex = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)
)

type workspaceGitRefsComparer interface {
	CompareGitRefs(ctx context.Context, workspaceRoot, baseRef, headRef string, maxCommits uint32) (*workspace.GitRefComparison, error)
}

// ListGitCommits 实现 [plugin.PluginGitHistoryReader]，分页列举指定挂载仓库的脱敏提交历史并标注未推送状态。
func (a *pluginHostAdapter) ListGitCommits(
	ctx context.Context,
	projectID, mountID, branchRef, query, cursor string,
	limit uint32,
) (*pluginv1.ListGitCommitsResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	skip, err := parseFlexiblePluginPageCursor(cursor)
	if err != nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_INVALID_ARGUMENT, err.Error()))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	resp, err := a.runtime.deps.Workspace.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
		WorkspaceRoot: targetRoot,
		PageSize:      limit,
		Skip:          uint32(skip),
		RefFilter:     strings.TrimSpace(branchRef),
		SearchQuery:   strings.TrimSpace(query),
	})
	if err != nil {
		return nil, err
	}
	if !resp.GetIsGitRepo() {
		return &pluginv1.ListGitCommitsResponse{MountId: mountID}, nil
	}

	unpushedSet := a.collectUnpushedCommitSet(ctx, targetRoot)
	commits := make([]*pluginv1.PluginGitCommitSummary, 0, len(resp.GetCommits()))
	for _, c := range resp.GetCommits() {
		if mapped := mapCoreCommitSummaryToPlugin(c, unpushedSet); mapped != nil {
			commits = append(commits, mapped)
		}
	}
	nextCursor := ""
	if resp.GetHasMore() {
		nextCursor = formatPluginPageCursor(int(resp.GetNextSkip()))
	}
	return &pluginv1.ListGitCommitsResponse{
		MountId:    mountID,
		Commits:    commits,
		NextCursor: nextCursor,
		HasMore:    resp.GetHasMore(),
	}, nil
}

// GetGitCommitDetail 实现 [plugin.PluginGitHistoryReader]，读取指定提交的元数据、截断正文与变更文件列表。
func (a *pluginHostAdapter) GetGitCommitDetail(
	ctx context.Context,
	projectID, mountID, commitSHA string,
) (*pluginv1.GetGitCommitDetailResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	resolvedHash, err := a.resolveCommitHashOrHead(ctx, targetRoot, commitSHA)
	if err != nil {
		return nil, err
	}
	detail, err := a.runtime.deps.Workspace.GetGitCommitDetail(ctx, &corev1.GetGitCommitDetailRequest{
		WorkspaceRoot: targetRoot,
		CommitHash:    resolvedHash,
	})
	if err != nil {
		return nil, err
	}

	unpushedSet := a.collectUnpushedCommitSet(ctx, targetRoot)
	summary := mapCoreCommitSummaryToPlugin(detail.GetCommit(), unpushedSet)
	files, totalAdd, totalDel := mapCoreCommitFilesToPlugin(detail.GetFiles())
	if summary != nil {
		summary.ChangedFilesCount = uint32(len(files))
		summary.Additions = totalAdd
		summary.Deletions = totalDel
	}
	body := detail.GetBody()
	if len(body) > maxPluginCommitBodyBytes {
		raw := []byte(body[:maxPluginCommitBodyBytes])
		body = string(raw[:utility.CompleteUTF8Prefix(raw)])
	}
	return &pluginv1.GetGitCommitDetailResponse{
		MountId:        mountID,
		Commit:         summary,
		Body:           body,
		Files:          files,
		FilesTruncated: detail.GetFilesTruncated(),
	}, nil
}

// GetGitCommitFileDiff 实现 [plugin.PluginGitHistoryReader]，查询指定提交中单个相对路径文件的 Unified Diff。
func (a *pluginHostAdapter) GetGitCommitFileDiff(
	ctx context.Context,
	projectID, mountID, commitSHA, relativePath string,
	contextLines, maxBytes uint32,
) (*pluginv1.GetGitCommitFileDiffResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	resolvedHash, err := a.resolveCommitHashOrHead(ctx, targetRoot, commitSHA)
	if err != nil {
		return nil, err
	}
	diffResp, err := a.runtime.deps.Workspace.GetGitCommitFileDiff(ctx, &corev1.GetGitCommitFileDiffRequest{
		WorkspaceRoot: targetRoot,
		CommitHash:    resolvedHash,
		RelativePath:  relativePath,
		ContextLines:  contextLines,
		MaxBytes:      maxBytes,
	})
	if err != nil {
		return nil, err
	}
	return &pluginv1.GetGitCommitFileDiffResponse{
		MountId:      mountID,
		CommitSha:    resolvedHash,
		RelativePath: relativePath,
		UnifiedDiff:  diffResp.GetUnifiedDiff(),
		Additions:    diffResp.GetAdditions(),
		Deletions:    diffResp.GetDeletions(),
		Truncated:    diffResp.GetTruncated(),
		IsBinary:     diffResp.GetIsBinary(),
	}, nil
}

// CompareGitRefs 实现 [plugin.PluginGitHistoryReader]，对比指定挂载仓库两个 Git 引用之间的领先/落后提交与文件变更集。
func (a *pluginHostAdapter) CompareGitRefs(
	ctx context.Context,
	projectID, mountID, baseRef, headRef string,
	maxCommits uint32,
) (*pluginv1.CompareGitRefsResponse, error) {
	if a.runtime.deps.Workspace == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace manager unavailable"))
	}
	comparer, ok := a.runtime.deps.Workspace.(workspaceGitRefsComparer)
	if !ok || comparer == nil {
		return nil, pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_UNAVAILABLE, "workspace git ref comparison unavailable"))
	}
	targetRoot, _, _, err := a.resolveMountTarget(ctx, projectID, mountID)
	if err != nil {
		return nil, err
	}
	cmp, err := comparer.CompareGitRefs(ctx, targetRoot, baseRef, headRef, maxCommits)
	if err != nil {
		return nil, err
	}
	unpushedSet := a.collectUnpushedCommitSet(ctx, targetRoot)
	commits := make([]*pluginv1.PluginGitCommitSummary, 0, len(cmp.Commits))
	for _, c := range cmp.Commits {
		if mapped := mapCoreCommitSummaryToPlugin(c, unpushedSet); mapped != nil {
			commits = append(commits, mapped)
		}
	}
	files, _, _ := mapCoreCommitFilesToPlugin(cmp.Files)
	return &pluginv1.CompareGitRefsResponse{
		MountId:        mountID,
		BaseRef:        cmp.BaseRef,
		HeadRef:        cmp.HeadRef,
		AheadCount:     cmp.AheadCount,
		BehindCount:    cmp.BehindCount,
		Commits:        commits,
		Files:          files,
		FilesTruncated: cmp.FilesTruncated,
	}, nil
}

func (a *pluginHostAdapter) resolveCommitHashOrHead(ctx context.Context, targetRoot, rawSHA string) (string, error) {
	trimmed := strings.TrimSpace(rawSHA)
	if trimmed != "" && !strings.EqualFold(trimmed, "HEAD") {
		if pluginCommitHexRegex.MatchString(trimmed) {
			return trimmed, nil
		}
		// 支持传入分支或标签名时先经 ListGitCommits(pageSize=1, refFilter=trimmed) 解析为精确 SHA。
		listResp, err := a.runtime.deps.Workspace.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
			WorkspaceRoot: targetRoot,
			PageSize:      1,
			RefFilter:     trimmed,
		})
		if err != nil {
			return "", err
		}
		if len(listResp.GetCommits()) == 0 {
			return "", pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, fmt.Sprintf("commit %q not found", trimmed)))
		}
		return listResp.GetCommits()[0].GetHash(), nil
	}

	if st, err := a.runtime.deps.Workspace.GitStatus(ctx, targetRoot); err == nil && st != nil && strings.TrimSpace(st.GetHeadCommit()) != "" {
		return strings.TrimSpace(st.GetHeadCommit()), nil
	}
	listResp, err := a.runtime.deps.Workspace.ListGitCommits(ctx, &corev1.ListGitCommitsRequest{
		WorkspaceRoot: targetRoot,
		PageSize:      1,
	})
	if err != nil {
		return "", err
	}
	if head := strings.TrimSpace(listResp.GetHeadCommit()); head != "" {
		return head, nil
	}
	return "", pluginsdk.StatusError(pluginsdk.NewPluginError(pluginv1.PluginErrorCode_PLUGIN_ERROR_CODE_NOT_FOUND, "repository has no HEAD commit"))
}

func (a *pluginHostAdapter) collectUnpushedCommitSet(ctx context.Context, targetRoot string) map[string]struct{} {
	st, err := a.runtime.deps.Workspace.GitStatus(ctx, targetRoot)
	if err != nil || st == nil || len(st.GetUnpushedCommits()) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(st.GetUnpushedCommits())*2)
	for _, u := range st.GetUnpushedCommits() {
		if u == nil {
			continue
		}
		if h := strings.ToLower(strings.TrimSpace(u.GetHash())); h != "" {
			set[h] = struct{}{}
		}
		if sh := strings.ToLower(strings.TrimSpace(u.GetShortHash())); sh != "" {
			set[sh] = struct{}{}
		}
	}
	return set
}

func mapCoreCommitSummaryToPlugin(c *corev1.GitCommitSummary, unpushedSet map[string]struct{}) *pluginv1.PluginGitCommitSummary {
	if c == nil {
		return nil
	}
	var refs []string
	for _, dec := range c.GetRefs() {
		if dec == nil {
			continue
		}
		name := strings.TrimSpace(dec.GetName())
		full := strings.ToLower(strings.TrimSpace(dec.GetFullRef()))
		if name == "" || strings.Contains(full, "refs/verdor") || strings.Contains(strings.ToLower(name), "refs/verdor") {
			continue
		}
		refs = append(refs, name)
	}
	unpushed := false
	if len(unpushedSet) > 0 {
		_, matchFull := unpushedSet[strings.ToLower(c.GetHash())]
		_, matchShort := unpushedSet[strings.ToLower(c.GetShortHash())]
		unpushed = matchFull || matchShort
	}
	return &pluginv1.PluginGitCommitSummary{
		Hash:           c.GetHash(),
		ShortHash:      c.GetShortHash(),
		ParentHashes:   append([]string(nil), c.GetParentHashes()...),
		Subject:        c.GetSubject(),
		AuthorName:     c.GetAuthorName(),
		AuthorTimeUnix: c.GetAuthorTimeUnix(),
		Refs:           refs,
		IsHead:         c.GetIsHead(),
		Unpushed:       unpushed,
	}
}

func mapCoreCommitFilesToPlugin(files []*corev1.GitCommitFileChange) ([]*pluginv1.PluginGitCommitFileChange, uint32, uint32) {
	if len(files) == 0 {
		return nil, 0, 0
	}
	out := make([]*pluginv1.PluginGitCommitFileChange, 0, len(files))
	var totalAdd, totalDel uint32
	for _, f := range files {
		if f == nil {
			continue
		}
		totalAdd += f.GetAdditions()
		totalDel += f.GetDeletions()
		out = append(out, &pluginv1.PluginGitCommitFileChange{
			RelativePath: f.GetPath(),
			PreviousPath: f.GetOldPath(),
			Status:       f.GetStatus(),
			Additions:    f.GetAdditions(),
			Deletions:    f.GetDeletions(),
			IsBinary:     f.GetIsBinary(),
		})
	}
	return out, totalAdd, totalDel
}

func parseFlexiblePluginPageCursor(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, nil
	}
	if strings.HasPrefix(trimmed, "offset:") {
		return parsePluginPageCursor(trimmed)
	}
	n, err := strconv.Atoi(trimmed)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid pagination cursor %q", raw)
	}
	return n, nil
}

// ==============================
// 私有工作区 Git HEAD / 分支变化防抖事件投递（events:workspace）
// ==============================

type gitHeadSnapshot struct {
	branch  string
	headSHA string
}

type pluginGitEventDebouncer struct {
	router     *plugin.PluginEventRouter
	projectMgr contracts.ProjectManager
	workspace  contracts.WorkspaceManager

	mu        sync.Mutex
	closed    bool
	timers    map[string]*time.Timer
	snapshots map[string]gitHeadSnapshot
	wg        sync.WaitGroup
}

func newPluginGitEventDebouncer(
	router *plugin.PluginEventRouter,
	projectMgr contracts.ProjectManager,
	ws contracts.WorkspaceManager,
) *pluginGitEventDebouncer {
	return &pluginGitEventDebouncer{
		router:     router,
		projectMgr: projectMgr,
		workspace:  ws,
		timers:     make(map[string]*time.Timer),
		snapshots:  make(map[string]gitHeadSnapshot),
	}
}

// ObserveNoticeFrame 观测 NoticeBus 发出的工作区 Git 变更通知并按 200ms 窗口防抖触发 HEAD/分支变化检测。
func (d *pluginGitEventDebouncer) ObserveNoticeFrame(frame *corev1.NoticeFrame) {
	if d == nil || frame == nil || d.router == nil || d.workspace == nil {
		return
	}
	p, ok := frame.GetPayload().(*corev1.NoticeFrame_WorkspaceFsChanged)
	if !ok || p == nil || p.WorkspaceFsChanged == nil || !p.WorkspaceFsChanged.GetGitChanged() {
		return
	}
	wsRoot := strings.TrimSpace(p.WorkspaceFsChanged.GetWorkspaceRoot())
	if wsRoot == "" {
		return
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	if existing, ok := d.timers[wsRoot]; ok {
		existing.Reset(pluginGitEventDebounce)
		d.mu.Unlock()
		return
	}
	var t *time.Timer
	t = time.AfterFunc(pluginGitEventDebounce, func() {
		d.mu.Lock()
		if d.timers[wsRoot] == t {
			delete(d.timers, wsRoot)
		}
		if d.closed {
			d.mu.Unlock()
			return
		}
		d.wg.Add(1)
		d.mu.Unlock()
		defer d.wg.Done()
		d.inspectAndPublish(wsRoot)
	})
	d.timers[wsRoot] = t
	d.mu.Unlock()
}

func (d *pluginGitEventDebouncer) inspectAndPublish(wsRoot string) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var projectID, mountID, mountAlias string
	if d.projectMgr != nil {
		if pid, mount, _, err := d.projectMgr.ResolveAuthorizedMountPath(ctx, wsRoot); err == nil {
			projectID = pid
			if mount != nil {
				mountID = mount.MountID
				mountAlias = mount.MountAlias
			}
		}
	}

	st, err := d.workspace.GitStatus(ctx, wsRoot)
	if err != nil || st == nil || !st.GetIsGitRepo() {
		return
	}
	cur := gitHeadSnapshot{
		branch:  strings.TrimSpace(st.GetBranch()),
		headSHA: strings.TrimSpace(st.GetHeadCommit()),
	}

	d.mu.Lock()
	prev, hadPrev := d.snapshots[wsRoot]
	d.snapshots[wsRoot] = cur
	d.mu.Unlock()

	nowMs := time.Now().UnixMilli()
	emit := func(evType string, payload map[string]any) {
		if mountAlias != "" {
			payload["mount_alias"] = mountAlias
		}
		raw, _ := json.Marshal(payload)
		d.router.Publish(&pluginv1.PluginEventEnvelope{
			Domain:         "events:workspace",
			EventType:      evType,
			ProjectId:      projectID,
			MountId:        mountID,
			OccurredUnixMs: nowMs,
			PayloadJson:    string(raw),
		})
	}

	if hadPrev && prev.branch != "" && cur.branch != "" && cur.branch != prev.branch {
		emit("git_branch_changed", map[string]any{
			"branch":          cur.branch,
			"previous_branch": prev.branch,
			"head_sha":        cur.headSHA,
		})
	}
	if cur.headSHA != "" && (!hadPrev || cur.headSHA != prev.headSHA) {
		emit("git_head_changed", map[string]any{
			"branch":   cur.branch,
			"head_sha": cur.headSHA,
		})
	}
}

// Close 停止所有待触发防抖定时器并等待在途 Git 状态探测协程退出。
func (d *pluginGitEventDebouncer) Close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.closed = true
	for k, t := range d.timers {
		t.Stop()
		delete(d.timers, k)
	}
	d.mu.Unlock()
	d.wg.Wait()
}
