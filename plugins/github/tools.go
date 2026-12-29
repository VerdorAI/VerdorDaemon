package github

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// ai.tools@v1 能力实现（1 统一 gh 代理工具 + 10 只读 + 4 审批写操作 · spec/0005、design/0078 §8）
// ==============================

// Tools 返回暴露给 AI 模型的 15 个 GitHub 协同工具定义（含免宿主机 gh 依赖的统一代理工具 `gh`、10 个只读查询工具与 4 个写操作工具）。
func (p *Plugin) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{
		{
			Name:             "get_pull_request",
			Description:      "获取指定或当前关联 GitHub 仓库 Pull Request 的标题、状态、评审裁决、检查汇总与合并信息",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"}},"required":["number"]}`,
		},
		{
			Name:             "list_pull_requests",
			Description:      "列出指定或当前关联 GitHub 仓库的 Pull Request 列表（支持 state、author、head 与数量上限）",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"state":{"type":"string","enum":["open","closed","all"]},"author":{"type":"string"},"head":{"type":"string"},"limit":{"type":"integer"}}}`,
		},
		{
			Name:             "get_pull_request_files",
			Description:      "读取指定 Pull Request 的全部变更文件清单、状态码与增删行统计",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"},"limit":{"type":"integer"}},"required":["number"]}`,
		},
		{
			Name:             "get_pull_request_diff",
			Description:      "读取指定 Pull Request 整体或单个文件的标准 Unified Diff 补丁片段（含体积安全截断）",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"},"path":{"type":"string"},"maxBytes":{"type":"integer"}},"required":["number"]}`,
		},
		{
			Name:             "get_commit_changes",
			Description:      "读取本地或远端指定 Commit（默认 HEAD）的提交元数据、变更文件列表与可选单文件 Unified Diff（优先走本地 Git 零网络读取）",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"mountId":{"type":"string"},"sha":{"type":"string"},"path":{"type":"string"}}}`,
		},
		{
			Name:             "list_repo_commits",
			Description:      "读取当前仓库分支的近期提交历史（优先结合本地未推送标记，自动回退远端提交列表）",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"mountId":{"type":"string"},"branch":{"type":"string"},"limit":{"type":"integer"}}}`,
		},
		{
			Name:             "get_issue",
			Description:      "获取指定或当前关联 GitHub 仓库 Issue 的标题、正文摘要、标签与状态",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"}},"required":["number"]}`,
		},
		{
			Name:             "list_issues",
			Description:      "列出指定或当前关联 GitHub 仓库的 Issue 列表（自动排除 Pull Request）",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"state":{"type":"string","enum":["open","closed","all"]},"limit":{"type":"integer"}}}`,
		},
		{
			Name:             "get_pr_checks",
			Description:      "查询指定 Pull Request 或分支/提交 SHA 的 GitHub Actions / Check Runs 检查结果",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"},"ref":{"type":"string"}}}`,
		},
		{
			Name:             "inspect_repo_git",
			Description:      "结合当前授权仓库的 Git 状态与远端 GitHub 标识，汇总分支、变更文件、未推送提交与 Worktree 信息",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"mountId":{"type":"string"},"filePath":{"type":"string"}}}`,
		},
		{
			Name:             "comment_issue_or_pr",
			Description:      "向指定 GitHub Issue 或 Pull Request 发表评论（须人工审批）",
			RequiresApproval: true,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"},"body":{"type":"string"}},"required":["number","body"]}`,
		},
		{
			Name:             "review_pull_request_line",
			Description:      "在指定 Pull Request 的文件与行号上发表行内审阅评论，或回复既有审阅评论（须人工审批）",
			RequiresApproval: true,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"},"path":{"type":"string"},"line":{"type":"integer"},"startLine":{"type":"integer"},"side":{"type":"string","enum":["RIGHT","LEFT"]},"commitId":{"type":"string"},"inReplyTo":{"type":"integer"},"body":{"type":"string"}},"required":["number","body"]}`,
		},
		{
			Name:             "create_issue",
			Description:      "在指定或当前关联 GitHub 仓库创建新的 Issue（须人工审批）",
			RequiresApproval: true,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"title":{"type":"string"},"body":{"type":"string"},"labels":{"type":"array","items":{"type":"string"}}},"required":["title"]}`,
		},
		{
			Name:             "create_pull_request",
			Description:      "基于当前或指定分支在 GitHub 仓库创建 Pull Request（须人工审批）",
			RequiresApproval: true,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"title":{"type":"string"},"body":{"type":"string"},"head":{"type":"string"},"base":{"type":"string"},"draft":{"type":"boolean"}},"required":["title"]}`,
		},
		{
			Name:             ghProxyToolName,
			Description:      "免宿主机安装 gh CLI 的内置纯 Go GitHub CLI 代理执行工具：直接传入不带 gh 前缀的子命令（如 'check'、'check 251'、'pr view 251'、'pr list'、'issue list'、'run list'、'api repos/{owner}/{repo}/pulls'）；只读命令免审批，写操作按会话权限模式（普通审批 / YOLO 自动放行）执行",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"command":{"type":"string","description":"GitHub CLI 子命令（无需前缀 gh，如 check、pr checks 251、pr view 251、issue list、run list、api repos/{owner}/{repo}/pulls；若误带 gh 前缀将自动剥离）"},"args":{"type":"array","items":{"type":"string"},"description":"可选参数数组形态（与 command 二选一，如 [\"check\",\"251\"]）"},"owner":{"type":"string","description":"可选仓库所有者覆写"},"repo":{"type":"string","description":"可选仓库名或 owner/repo 覆写"}}}`,
		},
	}
}

// CallTool 分发并执行指定的 GitHub AI 工具，所有外部网络与宿主域读取均经由 host 回调完成；
// 当 10 个单实体工具在非空 `session_id` 下成功执行时，自动幂等登记至当前会话看板「状态」分组（design/0078 §8.2）。
func (p *Plugin) CallTool(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	ctx = withToolExecutionID(ctx, req.GetExecutionId())
	sid := strings.TrimSpace(req.GetSessionId())
	input := req.GetInputJson()

	switch req.GetToolName() {
	case ghProxyToolName:
		return p.toolGHProxy(ctx, host, sid, input)
	case "get_pull_request":
		return p.toolGetPullRequest(ctx, host, sid, input)
	case "list_pull_requests":
		return p.toolListPullRequests(ctx, host, input)
	case "get_pull_request_files":
		return p.toolGetPullRequestFiles(ctx, host, sid, input)
	case "get_pull_request_diff":
		return p.toolGetPullRequestDiff(ctx, host, sid, input)
	case "get_commit_changes":
		return p.toolGetCommitChanges(ctx, host, sid, input)
	case "list_repo_commits":
		return p.toolListRepoCommits(ctx, host, input)
	case "get_issue":
		return p.toolGetIssue(ctx, host, sid, input)
	case "list_issues":
		return p.toolListIssues(ctx, host, input)
	case "get_pr_checks":
		return p.toolGetPRChecks(ctx, host, sid, input)
	case "inspect_repo_git":
		return p.toolInspectRepoGit(ctx, host, input)
	case "comment_issue_or_pr":
		return p.toolCommentIssueOrPR(ctx, host, sid, input)
	case "review_pull_request_line":
		return p.toolReviewPullRequestLine(ctx, host, sid, input)
	case "create_issue":
		return p.toolCreateIssue(ctx, host, sid, input)
	case "create_pull_request":
		return p.toolCreatePullRequest(ctx, host, sid, input)
	default:
		return toolErr(t(loc, "tools.err_unknown", map[string]string{"tool": req.GetToolName()})), nil
	}
}

// ==============================
// 私有只读与审批写操作工具实现
// ==============================

func (p *Plugin) toolGetPullRequest(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		Number int    `json:"number"`
	}
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || in.Number <= 0 {
		return toolErr(t(loc, "tools.err_invalid_pr_number", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	bundle, err := p.fetchPullRequestBundle(ctx, host, target.Owner, target.Repo, in.Number)
	if err != nil || bundle == nil || bundle.PR == nil {
		if err != nil {
			return toolErr(err.Error()), nil
		}
		return toolErr(t(loc, "client.err_not_found", nil)), nil
	}
	pr := bundle.PR
	cs := summarizeCheckRuns(bundle.Checks, loc)
	p.autoTrackMCPEntity(ctx, host, sessionID, buildPRBoardTrack(target, pr))

	return toolJSON(map[string]any{
		"repo":                  target.Slug(),
		"number":                pr.Number,
		"title":                 pr.Title,
		"state":                 prDisplayState(pr),
		"draft":                 pr.Draft,
		"merged":                pr.Merged || pr.MergedAt != "",
		"author":                pr.User.Login,
		"head":                  pr.Head.Ref,
		"head_sha":              pr.Head.SHA,
		"base":                  pr.Base.Ref,
		"additions":             pr.Additions,
		"deletions":             pr.Deletions,
		"changed_files":         pr.ChangedFiles,
		"comments":              pr.Comments,
		"review_decision":       pr.ReviewDecision,
		"review_comments_count": len(bundle.ReviewComments),
		"checks_summary":        cs.Text,
		"via_graphql":           bundle.ViaGraphQL,
		"url":                   pr.HTMLURL,
		"body":                  truncateText(pr.Body, 4000),
		"updated_at":            pr.UpdatedAt,
	}), nil
}

func (p *Plugin) toolListPullRequests(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		State  string `json:"state"`
		Author string `json:"author"`
		Head   string `json:"head"`
		Limit  int    `json:"limit"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	fetchLim := in.Limit
	if (in.Author != "" || in.Head != "") && (fetchLim <= 0 || fetchLim < 30) {
		fetchLim = 30
	}
	rawHead := strings.TrimSpace(in.Head)
	prs, err := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, in.State, fetchLim, rawHead)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	// 当仅传入不含 `:` 的分支名（如跨 Fork PR）且同仓 owner:<branch> 未命中时，回退无 head 参数拉取并在内存匹配分支名。
	if len(prs) == 0 && rawHead != "" && !strings.Contains(rawHead, ":") {
		if fallbackPRs, fbErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, in.State, fetchLim); fbErr == nil {
			prs = fallbackPRs
		}
	}
	authorFilter := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(in.Author), "@"))
	headFilter := strings.TrimSpace(in.Head)
	if idx := strings.IndexByte(headFilter, ':'); idx >= 0 {
		headFilter = headFilter[idx+1:]
	}

	items := make([]map[string]any, 0, len(prs))
	for _, pr := range prs {
		if authorFilter != "" && !strings.EqualFold(pr.User.Login, authorFilter) {
			continue
		}
		if headFilter != "" && !strings.EqualFold(pr.Head.Ref, headFilter) {
			continue
		}
		items = append(items, map[string]any{
			"number":    pr.Number,
			"title":     pr.Title,
			"state":     prDisplayState(&pr),
			"author":    pr.User.Login,
			"head":      pr.Head.Ref,
			"base":      pr.Base.Ref,
			"additions": pr.Additions,
			"deletions": pr.Deletions,
			"url":       pr.HTMLURL,
		})
		if in.Limit > 0 && len(items) >= in.Limit {
			break
		}
	}
	return toolJSON(map[string]any{
		"repo":  target.Slug(),
		"count": len(items),
		"items": items,
	}), nil
}

func (p *Plugin) toolGetPullRequestFiles(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		Number int    `json:"number"`
		Limit  int    `json:"limit"`
	}
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || in.Number <= 0 {
		return toolErr(t(loc, "tools.err_invalid_pr_number", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	files, truncated, err := p.fetchPullRequestFiles(ctx, host, target.Owner, target.Repo, in.Number, in.Limit)
	if err != nil {
		return toolErr(err.Error()), nil
	}

	out := make([]map[string]any, 0, len(files))
	for _, f := range files {
		norm := normalizeGitFileStatus(f.Status)
		isBin := f.Patch == "" && f.Additions == 0 && f.Deletions == 0 && f.Changes == 0 && norm != "A" && norm != "D" && norm != "R"
		out = append(out, map[string]any{
			"path":          f.Filename,
			"previous_path": f.PreviousFilename,
			"status":        norm,
			"additions":     f.Additions,
			"deletions":     f.Deletions,
			"changes":       f.Changes,
			"is_binary":     isBin,
		})
	}

	p.trackPRByNumberBestEffort(ctx, host, sessionID, target, in.Number)
	return toolJSON(map[string]any{
		"repo":      target.Slug(),
		"number":    in.Number,
		"count":     len(out),
		"truncated": truncated,
		"files":     out,
	}), nil
}

func (p *Plugin) toolGetPullRequestDiff(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	var in struct {
		Owner    string `json:"owner"`
		Repo     string `json:"repo"`
		Number   int    `json:"number"`
		Path     string `json:"path"`
		MaxBytes int    `json:"maxBytes"`
	}
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || in.Number <= 0 {
		return toolErr(t(loc, "tools.err_invalid_pr_number", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	maxBytes := in.MaxBytes
	if maxBytes <= 0 || maxBytes > maxToolDiffBytes {
		maxBytes = maxToolDiffBytes
	}

	filePath := strings.TrimSpace(in.Path)
	if filePath != "" {
		single, sErr := p.buildSinglePRFileDiffPayload(ctx, host, target, in.Number, filePath)
		if sErr != nil {
			return toolErr(sErr.Error()), nil
		}
		diffText, _ := single["unifiedDiff"].(string)
		clamped, trunc := clampUnifiedDiffBytes(diffText, maxBytes)
		single["unifiedDiff"] = clamped
		single["patch"] = clamped
		if trunc {
			single["truncated"] = true
		}
		p.trackPRByNumberBestEffort(ctx, host, sessionID, target, in.Number)
		return toolJSON(single), nil
	}

	rawDiff, dErr := p.fetchPullRequestRawDiff(ctx, host, target.Owner, target.Repo, in.Number)
	if dErr != nil || (!strings.Contains(rawDiff, "diff --git ") && !strings.Contains(rawDiff, "@@ ")) {
		files, _, fErr := p.fetchPullRequestFiles(ctx, host, target.Owner, target.Repo, in.Number, maxPRFilesCount)
		if fErr != nil {
			if dErr != nil {
				return toolErr(dErr.Error()), nil
			}
			return toolErr(fErr.Error()), nil
		}
		var sb strings.Builder
		for _, f := range files {
			if f.Patch == "" {
				continue
			}
			sb.WriteString(ensureUnifiedDiffHeader(f.PreviousFilename, f.Filename, normalizeGitFileStatus(f.Status), f.Patch))
			if !strings.HasSuffix(f.Patch, "\n") {
				sb.WriteByte('\n')
			}
			if sb.Len() > maxBytes {
				break
			}
		}
		rawDiff = sb.String()
	}

	clamped, truncated := clampUnifiedDiffBytes(rawDiff, maxBytes)
	p.trackPRByNumberBestEffort(ctx, host, sessionID, target, in.Number)
	return toolJSON(map[string]any{
		"repo":      target.Slug(),
		"number":    in.Number,
		"diff":      clamped,
		"truncated": truncated,
	}), nil
}

func (p *Plugin) toolGetCommitChanges(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner   string `json:"owner"`
		Repo    string `json:"repo"`
		MountID string `json:"mountId"`
		SHA     string `json:"sha"`
		Path    string `json:"path"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)
	target, err := p.resolveTargetRepoOrLocalMount(ctx, host, in.Owner, in.Repo, in.MountID)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	sha := strings.TrimSpace(in.SHA)
	if sha == "" {
		sha = "HEAD"
	}

	meta, files, truncated, err := p.resolveCommitChanges(ctx, host, target, sha)
	if err != nil {
		return toolErr(err.Error()), nil
	}

	result := map[string]any{
		"repo":      target.Slug(),
		"mount_id":  target.MountID,
		"sha":       meta.Hash,
		"short_sha": meta.ShortHash,
		"subject":   meta.Subject,
		"author":    meta.AuthorName,
		"source":    meta.Source,
		"unpushed":  meta.Unpushed,
		"additions": meta.Additions,
		"deletions": meta.Deletions,
		"truncated": truncated,
		"files":     files,
	}
	if fp := strings.TrimSpace(in.Path); fp != "" {
		single, sErr := p.resolveCommitSingleFileDiff(ctx, host, target, meta.Hash, fp)
		if sErr != nil {
			return toolErr(sErr.Error()), nil
		}
		result["file_diff"] = single
	}

	p.autoTrackMCPEntity(ctx, host, sessionID, buildCommitBoardTrack(target, meta.Hash, meta.Subject, meta.URL))
	return toolJSON(result), nil
}

func (p *Plugin) toolListRepoCommits(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner   string `json:"owner"`
		Repo    string `json:"repo"`
		MountID string `json:"mountId"`
		Branch  string `json:"branch"`
		Limit   int    `json:"limit"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)
	target, err := p.resolveTargetRepoOrLocalMount(ctx, host, in.Owner, in.Repo, in.MountID)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	commits, err := p.listUnifiedCommits(ctx, host, target, in.Branch, in.Limit)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	return toolJSON(map[string]any{
		"repo":     target.Slug(),
		"mount_id": target.MountID,
		"branch":   firstNonEmpty(strings.TrimSpace(in.Branch), target.Branch),
		"count":    len(commits),
		"commits":  commits,
	}), nil
}

func (p *Plugin) toolGetIssue(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		Number int    `json:"number"`
	}
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || in.Number <= 0 {
		return toolErr(t(pluginsdk.LocaleFromContext(ctx), "tools.err_invalid_issue_number", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	issue, err := p.fetchIssue(ctx, host, target.Owner, target.Repo, in.Number)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	labels := make([]string, 0, len(issue.Labels))
	for _, l := range issue.Labels {
		if l.Name != "" {
			labels = append(labels, l.Name)
		}
	}
	p.autoTrackMCPEntity(ctx, host, sessionID, buildIssueBoardTrack(target, issue))

	return toolJSON(map[string]any{
		"repo":       target.Slug(),
		"number":     issue.Number,
		"title":      issue.Title,
		"state":      issue.State,
		"author":     issue.User.Login,
		"labels":     labels,
		"comments":   issue.Comments,
		"url":        issue.HTMLURL,
		"body":       truncateText(issue.Body, 4000),
		"updated_at": issue.UpdatedAt,
	}), nil
}

func (p *Plugin) toolListIssues(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner string `json:"owner"`
		Repo  string `json:"repo"`
		State string `json:"state"`
		Limit int    `json:"limit"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	issues, err := p.fetchIssues(ctx, host, target.Owner, target.Repo, in.State, in.Limit)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	items := make([]map[string]any, 0, len(issues))
	for _, it := range issues {
		items = append(items, map[string]any{
			"number": it.Number,
			"title":  it.Title,
			"state":  it.State,
			"author": it.User.Login,
			"url":    it.HTMLURL,
		})
	}
	return toolJSON(map[string]any{
		"repo":  target.Slug(),
		"count": len(items),
		"items": items,
	}), nil
}

func (p *Plugin) toolGetPRChecks(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		Number int    `json:"number"`
		Ref    string `json:"ref"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)

	step1Headline := "正在定位目标分支与最新提交"
	if in.Number > 0 {
		step1Headline = fmt.Sprintf("正在定位 PR #%d 最新提交", in.Number)
	}
	if pluginsdk.NormalizeLocale(loc) == pluginsdk.LocaleEnUS {
		step1Headline = "Resolving target branch and latest commit"
		if in.Number > 0 {
			step1Headline = fmt.Sprintf("Resolving latest commit for PR #%d", in.Number)
		}
	}
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    step1Headline,
		Icon:        "activity",
		Tone:        "primary",
		Percent:     int32Ptr(25),
		CurrentStep: 1,
		TotalSteps:  2,
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "resolve", Label: step1Headline, Status: "running"},
			{Id: "checks", Label: localizedPair(loc, "查询检查流水线状态", "Querying check runs"), Status: "pending"},
		},
	})

	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	ref := strings.TrimSpace(in.Ref)
	var trackedPR *ghPullRequest
	if in.Number > 0 {
		pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, in.Number)
		if pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		trackedPR = pr
		if ref == "" {
			ref = firstNonEmpty(strings.TrimSpace(pr.Head.SHA), strings.TrimSpace(pr.Head.Ref))
		}
	}
	if ref == "" {
		ref = firstNonEmpty(strings.TrimSpace(target.HeadSHA), strings.TrimSpace(target.Branch))
	}
	if ref == "" {
		return toolErr(t(loc, "tools.err_missing_ref", nil)), nil
	}

	step2Headline := localizedPair(loc, "正在查询检查流水线状态", "Querying CI check runs")
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    step2Headline,
		DetailText:  fmt.Sprintf("%s · %s", target.Slug(), shortGitRef(ref)),
		Icon:        "activity",
		Tone:        "primary",
		Percent:     int32Ptr(65),
		CurrentStep: 2,
		TotalSteps:  2,
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "resolve", Label: step1Headline, Status: "done", Detail: shortGitRef(ref)},
			{Id: "checks", Label: step2Headline, Status: "running"},
		},
	})

	runs, err := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, ref)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	summary := summarizeCheckRuns(runs.CheckRuns, loc)
	if trackedPR != nil {
		p.autoTrackMCPEntity(ctx, host, sessionID, buildPRBoardTrack(target, trackedPR))
	} else if ghCommitSHARe.MatchString(ref) {
		p.autoTrackMCPEntity(ctx, host, sessionID, buildCommitBoardTrack(target, ref, "", ""))
	}

	resp := toolJSON(map[string]any{
		"repo":        target.Slug(),
		"ref":         ref,
		"total_count": runs.TotalCount,
		"summary":     summary.Text,
		"tone":        summary.Tone,
		"checks":      runs.CheckRuns,
	})
	resp.TimelineCard = buildPRChecksTimelineCard(loc, target.Slug(), in.Number, ref, runs.CheckRuns)
	return resp, nil
}

func (p *Plugin) toolInspectRepoGit(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
	if host == nil {
		return toolErr(t(pluginsdk.LocaleFromContext(ctx), "client.err_host_unavailable", nil)), nil
	}
	var in struct {
		MountID  string `json:"mountId"`
		FilePath string `json:"filePath"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)

	sumResp, err := host.Git().GetSummary(ctx, &pluginv1.GetGitSummaryRequest{MountId: in.MountID})
	if err != nil {
		return toolErr(pluginsdk.ExtractPluginError(err).GetMessage()), nil
	}
	sum := sumResp.GetSummary()
	wtResp, _ := host.Git().ListWorktrees(ctx, &pluginv1.ListWorktreeTopologyRequest{MountId: sum.GetMountId()})

	result := map[string]any{
		"mount_id":         sum.GetMountId(),
		"mount_alias":      sum.GetMountAlias(),
		"is_git_repo":      sum.GetIsGitRepo(),
		"branch":           sum.GetBranch(),
		"head_sha":         sum.GetHeadSha(),
		"clean":            sum.GetClean(),
		"ahead":            sum.GetAhead(),
		"behind":           sum.GetBehind(),
		"remote_host":      sum.GetRemoteHost(),
		"remote_slug":      sum.GetRemoteSlug(),
		"changed_files":    len(sum.GetChangedFiles()),
		"unpushed_commits": len(sum.GetUnpushedCommits()),
		"worktrees":        len(wtResp.GetWorktrees()),
	}
	if fp := strings.TrimSpace(in.FilePath); fp != "" {
		if dResp, dErr := host.Git().GetFileDiff(ctx, &pluginv1.GetWorkspaceFileDiffRequest{
			MountId:      sum.GetMountId(),
			RelativePath: fp,
			MaxBytes:     16 * 1024,
		}); dErr == nil && dResp != nil {
			result["file_diff"] = map[string]any{
				"path":      dResp.GetRelativePath(),
				"additions": dResp.GetAdditions(),
				"deletions": dResp.GetDeletions(),
				"truncated": dResp.GetTruncated(),
				"is_binary": dResp.GetIsBinary(),
			}
		}
	}
	return toolJSON(result), nil
}

func (p *Plugin) toolCommentIssueOrPR(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		Number int    `json:"number"`
		Body   string `json:"body"`
	}
	loc := pluginsdk.LocaleFromContext(ctx)
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || in.Number <= 0 || strings.TrimSpace(in.Body) == "" {
		return toolErr(t(loc, "tools.err_invalid_comment", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    localizedPair(loc, "正在发表评论", "Posting comment"),
		DetailText:  fmt.Sprintf("%s #%d", target.Slug(), in.Number),
		Icon:        "message-square",
		Tone:        "primary",
		Percent:     int32Ptr(50),
		CurrentStep: 1,
		TotalSteps:  1,
	})
	var created struct {
		ID      int64  `json:"id"`
		HTMLURL string `json:"html_url"`
	}
	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d/comments", in.Number), nil)
	if err := p.githubPostPath(ctx, host, apiPath, map[string]string{"body": in.Body}, &created); err != nil {
		return toolErr(err.Error()), nil
	}
	p.invalidateHTTPCache()
	p.trackCommentedIssueOrPRWithoutNotify(ctx, host, sessionID, target, in.Number, created.HTMLURL)
	isPR := strings.Contains(created.HTMLURL, "/pull/")
	targetViewID := formatIssueViewID(target.Slug(), in.Number)
	if isPR {
		targetViewID = formatPRViewID(target.Slug(), in.Number)
	}
	p.emitMutationRefresh(ctx, host, sessionID, targetViewID, t(loc, "tools.toast_commented", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(in.Number),
	}), true)

	resp := toolJSON(map[string]any{
		"repo":       target.Slug(),
		"number":     in.Number,
		"comment_id": created.ID,
		"url":        created.HTMLURL,
	})
	openIcon := "circle-dot"
	openLabel := localizedPair(loc, "查看 Issue", "Open Issue")
	if isPR {
		openIcon = "git-pull-request"
		openLabel = localizedPair(loc, "查看 PR", "Open PR")
	}
	resp.TimelineCard = buildGitHubTimelineCard(
		localizedPair(loc, fmt.Sprintf("已在 #%d 发表评论", in.Number), fmt.Sprintf("Commented on #%d", in.Number)),
		target.Slug(),
		"message-square",
		"done",
		nil,
		[]*pluginv1.PluginTimelineField{
			{Label: localizedPair(loc, "仓库", "Repository"), Value: target.Slug(), Monospace: true},
			{Label: localizedPair(loc, "编号", "Target"), Value: fmt.Sprintf("#%d", in.Number), Monospace: true},
		},
		[]*pluginv1.PluginTimelineAction{
			{
				Id:          "open_comment_target",
				Label:       openLabel,
				Icon:        openIcon,
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    targetViewID,
				PayloadJson: `{"openSheet":true}`,
			},
		},
		"",
		nil,
	)
	return resp, nil
}

func (p *Plugin) toolReviewPullRequestLine(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner     string `json:"owner"`
		Repo      string `json:"repo"`
		Number    int    `json:"number"`
		Path      string `json:"path"`
		Line      int    `json:"line"`
		StartLine int    `json:"startLine"`
		Side      string `json:"side"`
		CommitID  string `json:"commitId"`
		InReplyTo int64  `json:"inReplyTo"`
		Body      string `json:"body"`
	}
	loc := pluginsdk.LocaleFromContext(ctx)
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || in.Number <= 0 || strings.TrimSpace(in.Body) == "" {
		return toolErr(t(loc, "tools.err_invalid_review_line", nil)), nil
	}
	filePath := strings.TrimSpace(in.Path)
	if in.InReplyTo <= 0 && (filePath == "" || in.Line <= 0) {
		return toolErr(t(loc, "tools.err_invalid_review_line", nil)), nil
	}

	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    localizedPair(loc, "正在发表行内审阅评论", "Posting inline review comment"),
		DetailText:  fmt.Sprintf("%s #%d", target.Slug(), in.Number),
		Icon:        "message-square",
		Tone:        "primary",
		Percent:     int32Ptr(50),
		CurrentStep: 1,
		TotalSteps:  1,
	})

	var (
		apiPath string
		payload map[string]any
		pr      *ghPullRequest
	)
	if in.InReplyTo > 0 {
		apiPath = buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/comments/%d/replies", in.Number, in.InReplyTo), nil)
		payload = map[string]any{"body": in.Body}
	} else {
		commitID := strings.TrimSpace(in.CommitID)
		if fetched, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, in.Number); pErr == nil && fetched != nil {
			pr = fetched
			if commitID == "" {
				commitID = strings.TrimSpace(fetched.Head.SHA)
			}
		}
		side := strings.ToUpper(strings.TrimSpace(in.Side))
		if side != "LEFT" {
			side = "RIGHT"
		}
		apiPath = buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/comments", in.Number), nil)
		payload = map[string]any{
			"body": in.Body,
			"path": filePath,
			"line": in.Line,
			"side": side,
		}
		if commitID != "" {
			payload["commit_id"] = commitID
		}
		if in.StartLine > 0 && in.StartLine < in.Line {
			payload["start_line"] = in.StartLine
			payload["start_side"] = side
		}
	}

	var created ghReviewComment
	if err := p.githubPostPath(ctx, host, apiPath, payload, &created); err != nil {
		return toolErr(err.Error()), nil
	}
	p.invalidateHTTPCache()
	if pr != nil {
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildPRBoardTrack(target, pr))
	} else {
		p.trackPRByNumberWithoutNotify(ctx, host, sessionID, target, in.Number)
	}
	p.emitMutationRefresh(ctx, host, sessionID, formatPRViewID(target.Slug(), in.Number), t(loc, "tools.toast_pr_reviewed", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(in.Number),
	}), true)

	resolvedPath := firstNonEmpty(created.Path, filePath)
	resolvedLine := max(created.Line, in.Line)
	resp := toolJSON(map[string]any{
		"repo":       target.Slug(),
		"number":     in.Number,
		"comment_id": created.ID,
		"path":       resolvedPath,
		"line":       resolvedLine,
		"url":        created.HTMLURL,
	})
	fields := []*pluginv1.PluginTimelineField{
		{Label: localizedPair(loc, "目标 PR", "PR"), Value: fmt.Sprintf("%s #%d", target.Slug(), in.Number), Monospace: true},
	}
	if resolvedPath != "" {
		fields = append(fields, &pluginv1.PluginTimelineField{
			Label:     localizedPair(loc, "文件", "File"),
			Value:     resolvedPath,
			Monospace: true,
		})
	}
	if resolvedLine > 0 {
		fields = append(fields, &pluginv1.PluginTimelineField{
			Label:     localizedPair(loc, "行号", "Line"),
			Value:     fmt.Sprintf("L%d", resolvedLine),
			Monospace: true,
		})
	}
	initState := map[string]any{"detail_tab": "changes"}
	if resolvedPath != "" {
		initState["active_file"] = resolvedPath
	}
	openPayload, _ := json.Marshal(map[string]any{
		"openSheet":    true,
		"initialState": initState,
	})
	resp.TimelineCard = buildGitHubTimelineCard(
		localizedPair(loc, "已发表行内审阅评论", "Posted inline review comment"),
		fmt.Sprintf("%s #%d", target.Slug(), in.Number),
		"message-square",
		"done",
		nil,
		fields,
		[]*pluginv1.PluginTimelineAction{
			{
				Id:          "open_pr_changes",
				Label:       localizedPair(loc, "查看变更", "View Changes"),
				Icon:        "file-code",
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    formatPRViewID(target.Slug(), in.Number),
				PayloadJson: string(openPayload),
			},
		},
		"",
		nil,
	)
	return resp, nil
}

func (p *Plugin) toolCreateIssue(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner  string   `json:"owner"`
		Repo   string   `json:"repo"`
		Title  string   `json:"title"`
		Body   string   `json:"body"`
		Labels []string `json:"labels"`
	}
	loc := pluginsdk.LocaleFromContext(ctx)
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || strings.TrimSpace(in.Title) == "" {
		return toolErr(t(loc, "tools.err_invalid_issue_title", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	payload := map[string]any{
		"title": strings.TrimSpace(in.Title),
		"body":  in.Body,
	}
	if len(in.Labels) > 0 {
		payload["labels"] = in.Labels
	}
	var created ghIssue
	if err := p.githubPostPath(ctx, host, buildRepoPath(target.Owner, target.Repo, "/issues", nil), payload, &created); err != nil {
		return toolErr(err.Error()), nil
	}
	if created.Title == "" {
		created.Title = strings.TrimSpace(in.Title)
	}
	p.invalidateHTTPCache()
	p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildIssueBoardTrack(target, &created))
	p.emitMutationRefresh(ctx, host, sessionID, formatIssueViewID(target.Slug(), created.Number), t(loc, "tools.toast_issue_created", map[string]string{
		"number": strconv.Itoa(created.Number),
	}), true)

	return toolJSON(map[string]any{
		"repo":   target.Slug(),
		"number": created.Number,
		"title":  created.Title,
		"url":    created.HTMLURL,
	}), nil
}

func (p *Plugin) toolCreatePullRequest(ctx context.Context, host *pluginsdk.HostClient, sessionID, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner string `json:"owner"`
		Repo  string `json:"repo"`
		Title string `json:"title"`
		Body  string `json:"body"`
		Head  string `json:"head"`
		Base  string `json:"base"`
		Draft bool   `json:"draft"`
	}
	loc := pluginsdk.LocaleFromContext(ctx)
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || strings.TrimSpace(in.Title) == "" {
		return toolErr(t(loc, "tools.err_invalid_pr_title", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    localizedPair(loc, "正在校验目标分支", "Validating target branch"),
		DetailText:  target.Slug(),
		Icon:        "git-pull-request",
		Tone:        "primary",
		Percent:     int32Ptr(30),
		CurrentStep: 1,
		TotalSteps:  2,
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "branch", Label: localizedPair(loc, "校验目标分支与模板", "Validating branch & template"), Status: "running"},
			{Id: "create", Label: localizedPair(loc, "创建 Pull Request", "Creating Pull Request"), Status: "pending"},
		},
	})
	head := firstNonEmpty(strings.TrimSpace(in.Head), strings.TrimSpace(target.Branch))
	if head == "" {
		return toolErr(t(loc, "tools.err_missing_head_branch", nil)), nil
	}
	base := firstNonEmpty(strings.TrimSpace(in.Base), "main")
	body := strings.TrimSpace(in.Body)
	if body == "" && host != nil && target.MountID != "" {
		// 经 host.workspace@v1 只读检测仓库内 PR 模板，辅助补全初始正文。
		if tplResp, tErr := host.Workspace().ReadFile(ctx, &pluginv1.ReadWorkspaceFileRequest{
			MountId:      target.MountID,
			RelativePath: ".github/PULL_REQUEST_TEMPLATE.md",
			MaxBytes:     8 * 1024,
		}); tErr == nil && tplResp != nil && strings.TrimSpace(tplResp.GetContent()) != "" {
			body = strings.TrimSpace(tplResp.GetContent())
		}
	}

	reportGitHubProgress(ctx, host, &pluginv1.ReportToolProgressRequest{
		Headline:    localizedPair(loc, "正在创建 Pull Request", "Creating Pull Request"),
		DetailText:  fmt.Sprintf("%s → %s", head, base),
		Icon:        "git-pull-request",
		Tone:        "primary",
		Percent:     int32Ptr(75),
		CurrentStep: 2,
		TotalSteps:  2,
		Steps: []*pluginv1.PluginTimelineProgressStep{
			{Id: "branch", Label: localizedPair(loc, "校验目标分支与模板", "Validating branch & template"), Status: "done", Detail: fmt.Sprintf("%s → %s", head, base)},
			{Id: "create", Label: localizedPair(loc, "创建 Pull Request", "Creating Pull Request"), Status: "running"},
		},
	})

	payload := map[string]any{
		"title": strings.TrimSpace(in.Title),
		"body":  body,
		"head":  head,
		"base":  base,
		"draft": in.Draft,
	}
	var created ghPullRequest
	if err := p.githubPostPath(ctx, host, buildRepoPath(target.Owner, target.Repo, "/pulls", nil), payload, &created); err != nil {
		return toolErr(err.Error()), nil
	}
	if created.Title == "" {
		created.Title = strings.TrimSpace(in.Title)
	}
	created.Draft = in.Draft || created.Draft
	p.invalidateHTTPCache()
	p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildPRBoardTrack(target, &created))
	prViewID := formatPRViewID(target.Slug(), created.Number)
	p.emitMutationRefresh(ctx, host, sessionID, prViewID, t(loc, "tools.toast_pr_created", map[string]string{
		"number": strconv.Itoa(created.Number),
	}), true)

	resp := toolJSON(map[string]any{
		"repo":   target.Slug(),
		"number": created.Number,
		"title":  created.Title,
		"head":   head,
		"base":   base,
		"url":    created.HTMLURL,
	})
	stateBadge := &pluginv1.PluginTimelineBadge{Label: "Open", Tone: "done"}
	if created.Draft {
		stateBadge = &pluginv1.PluginTimelineBadge{Label: "Draft", Tone: "amber"}
	}
	resp.TimelineCard = buildGitHubTimelineCard(
		localizedPair(loc, fmt.Sprintf("已创建 PR #%d", created.Number), fmt.Sprintf("Created PR #%d", created.Number)),
		fmt.Sprintf("%s → %s", head, base),
		"git-pull-request",
		"done",
		[]*pluginv1.PluginTimelineBadge{stateBadge},
		[]*pluginv1.PluginTimelineField{
			{Label: localizedPair(loc, "仓库", "Repository"), Value: target.Slug(), Monospace: true},
			{Label: localizedPair(loc, "标题", "Title"), Value: created.Title},
		},
		[]*pluginv1.PluginTimelineAction{
			{
				Id:          "open_created_pr",
				Label:       localizedPair(loc, "打开 PR", "Open PR"),
				Icon:        "git-pull-request",
				Tone:        "primary",
				Kind:        "open_view",
				TargetId:    prViewID,
				PayloadJson: `{"openSheet":true}`,
			},
		},
		"",
		nil,
	)
	return resp, nil
}

// ==============================
// 私有看板自动登记、仓库回退与状态摘要辅助
// ==============================

func (p *Plugin) resolveTargetRepoOrLocalMount(ctx context.Context, host *pluginsdk.HostClient, explicitOwner, explicitRepo, mountHint string) (resolvedRepo, error) {
	target, err := p.resolveTargetRepo(ctx, host, explicitOwner, explicitRepo, mountHint)
	if err == nil {
		return target, nil
	}
	if strings.TrimSpace(explicitOwner) == "" && host != nil {
		if sumResp, sErr := host.Git().GetSummary(ctx, &pluginv1.GetGitSummaryRequest{MountId: strings.TrimSpace(mountHint)}); sErr == nil && sumResp != nil && sumResp.GetSummary() != nil {
			sum := sumResp.GetSummary()
			if sum.GetMountId() != "" {
				return resolvedRepo{
					MountID:    sum.GetMountId(),
					MountAlias: sum.GetMountAlias(),
					Branch:     sum.GetBranch(),
					HeadSHA:    sum.GetHeadSha(),
				}, nil
			}
		}
	}
	return resolvedRepo{}, err
}

func (p *Plugin) trackPRByNumberWithoutNotify(ctx context.Context, host *pluginsdk.HostClient, sessionID string, target resolvedRepo, num int) {
	if strings.TrimSpace(sessionID) == "" || num <= 0 {
		return
	}
	if pr, err := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num); err == nil && pr != nil {
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildPRBoardTrack(target, pr))
		return
	}
	p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildPRBoardTrack(target, &ghPullRequest{Number: num, State: "open"}))
}

func (p *Plugin) trackIssueByNumberWithoutNotify(ctx context.Context, host *pluginsdk.HostClient, sessionID string, target resolvedRepo, num int) {
	if strings.TrimSpace(sessionID) == "" || num <= 0 {
		return
	}
	if issue, err := p.fetchIssue(ctx, host, target.Owner, target.Repo, num); err == nil && issue != nil {
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildIssueBoardTrack(target, issue))
		return
	}
	p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildIssueBoardTrack(target, &ghIssue{Number: num, State: "open"}))
}

func (p *Plugin) trackCommentedIssueOrPRWithoutNotify(ctx context.Context, host *pluginsdk.HostClient, sessionID string, target resolvedRepo, num int, commentURL string) {
	if strings.TrimSpace(sessionID) == "" || num <= 0 {
		return
	}
	if strings.Contains(commentURL, "/pull/") {
		p.trackPRByNumberWithoutNotify(ctx, host, sessionID, target, num)
		return
	}
	if pr, err := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num); err == nil && pr != nil && pr.Number == num {
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildPRBoardTrack(target, pr))
		return
	}
	if issue, err := p.fetchIssue(ctx, host, target.Owner, target.Repo, num); err == nil && issue != nil {
		p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildIssueBoardTrack(target, issue))
		return
	}
	p.upsertMCPEntityTrackOnly(ctx, host, sessionID, buildIssueBoardTrack(target, &ghIssue{Number: num, State: "open"}))
}

func (p *Plugin) trackPRByNumberBestEffort(ctx context.Context, host *pluginsdk.HostClient, sessionID string, target resolvedRepo, num int) {
	if strings.TrimSpace(sessionID) == "" || num <= 0 {
		return
	}
	if pr, err := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num); err == nil && pr != nil {
		p.autoTrackMCPEntity(ctx, host, sessionID, buildPRBoardTrack(target, pr))
		return
	}
	p.autoTrackMCPEntity(ctx, host, sessionID, buildPRBoardTrack(target, &ghPullRequest{Number: num, State: "open"}))
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

type checkSummary struct {
	Text string
	Tone string
}

func summarizeCheckRuns(runs []ghCheckRun, locale string) checkSummary {
	if len(runs) == 0 {
		return checkSummary{Text: t(locale, "checks.none", nil), Tone: "muted"}
	}
	var passed, failed, pending int
	for _, r := range runs {
		if r.Status != "completed" {
			pending++
			continue
		}
		switch r.Conclusion {
		case "success", "neutral", "skipped":
			passed++
		default:
			failed++
		}
	}
	switch {
	case failed > 0:
		return checkSummary{Text: t(locale, "checks.failed", map[string]string{
			"failed": strconv.Itoa(failed),
			"passed": strconv.Itoa(passed),
		}), Tone: "destructive"}
	case pending > 0:
		return checkSummary{Text: t(locale, "checks.pending", map[string]string{
			"pending": strconv.Itoa(pending),
			"passed":  strconv.Itoa(passed),
		}), Tone: "amber"}
	default:
		return checkSummary{Text: t(locale, "checks.all_passed", map[string]string{
			"passed": strconv.Itoa(passed),
		}), Tone: "primary"}
	}
}

func prDisplayState(pr *ghPullRequest) string {
	if pr == nil {
		return "unknown"
	}
	if pr.Merged || pr.MergedAt != "" {
		return "merged"
	}
	if pr.Draft {
		return "draft"
	}
	st := strings.ToLower(strings.TrimSpace(pr.State))
	if st == "" {
		return "open"
	}
	return st
}

func toolJSON(v any) *pluginv1.CallToolResponse {
	raw, _ := json.Marshal(v)
	return &pluginv1.CallToolResponse{Ok: true, OutputJson: string(raw)}
}

func toolErr(msg string) *pluginv1.CallToolResponse {
	return &pluginv1.CallToolResponse{Ok: false, ErrorMessage: msg}
}

func truncateText(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "…"
}

// emitMutationRefresh 在实际写操作成功且完成缓存失效与看板状态更新后，
// 递增 `dataRev` 并单次合并下发 `EmitUiEffectRequest`，彻底消除视图与看板的双重并发刷新。
func (p *Plugin) emitMutationRefresh(ctx context.Context, host *pluginsdk.HostClient, sessionID, viewID, toast string, refreshBoard bool) {
	p.bumpDataRev()
	if host == nil {
		return
	}
	req := &pluginv1.EmitUiEffectRequest{
		ViewId:             firstNonEmpty(strings.TrimSpace(viewID), "main"),
		RefreshView:        true,
		RefreshBoardStatus: refreshBoard,
		SessionId:          strings.TrimSpace(sessionID),
	}
	if strings.TrimSpace(toast) != "" {
		req.ToastMessage = toast
		req.ToastLevel = "info"
	}
	_ = host.EmitUiEffect(ctx, req)
}

func (p *Plugin) notifyViewRefresh(ctx context.Context, host *pluginsdk.HostClient, toast string) {
	p.emitMutationRefresh(ctx, host, "", "main", toast, false)
}

// ==============================
// 私有时间线实时进度与强类型动作卡构造辅助（design/0097 · 零特权消费公开 pluginsdk）
// ==============================

type toolExecutionIDCtxKey struct{}

func withToolExecutionID(ctx context.Context, executionID string) context.Context {
	id := strings.TrimSpace(executionID)
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, toolExecutionIDCtxKey{}, id)
}

func toolExecutionIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(toolExecutionIDCtxKey{}).(string)
	return strings.TrimSpace(id)
}

func int32Ptr(v int32) *int32 {
	return &v
}

func localizedPair(locale, zh, en string) string {
	if pluginsdk.NormalizeLocale(locale) == pluginsdk.LocaleEnUS {
		return en
	}
	return zh
}

func shortGitRef(ref string) string {
	trimmed := strings.TrimSpace(ref)
	if len(trimmed) > 12 && ghCommitSHARe.MatchString(trimmed) {
		return trimmed[:7]
	}
	return trimmed
}

func reportGitHubProgress(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ReportToolProgressRequest) {
	if host == nil || req == nil {
		return
	}
	execID := toolExecutionIDFromContext(ctx)
	if execID == "" {
		return
	}
	req.ExecutionId = execID
	_, _ = host.ReportToolProgress(ctx, req)
}

func buildGitHubTimelineCard(
	title string,
	subtitle string,
	icon string,
	tone string,
	badges []*pluginv1.PluginTimelineBadge,
	fields []*pluginv1.PluginTimelineField,
	actions []*pluginv1.PluginTimelineAction,
	sduiTitle string,
	sduiNodes []*pluginv1.ViewNode,
) *pluginv1.PluginTimelineCard {
	return &pluginv1.PluginTimelineCard{
		Title:            title,
		Subtitle:         subtitle,
		Icon:             icon,
		Tone:             tone,
		Badges:           badges,
		Fields:           fields,
		Actions:          actions,
		CompactSduiTitle: sduiTitle,
		CompactSduiNodes: sduiNodes,
	}
}

func buildPRChecksTimelineCard(locale, repoSlug string, prNumber int, ref string, runs []ghCheckRun) *pluginv1.PluginTimelineCard {
	var passed, failed, pending int
	failedNames := make([]string, 0)
	for _, r := range runs {
		if r.Status != "completed" {
			pending++
			continue
		}
		switch r.Conclusion {
		case "success", "neutral", "skipped":
			passed++
		default:
			failed++
			if len(failedNames) < 12 && strings.TrimSpace(r.Name) != "" {
				failedNames = append(failedNames, fmt.Sprintf("%s (%s)", r.Name, firstNonEmpty(r.Conclusion, r.Status)))
			}
		}
	}

	title := localizedPair(locale, fmt.Sprintf("已检查 %s 流水线", shortGitRef(ref)), fmt.Sprintf("Checked CI for %s", shortGitRef(ref)))
	if prNumber > 0 {
		title = localizedPair(locale, fmt.Sprintf("已检查 PR #%d 流水线", prNumber), fmt.Sprintf("Checked PR #%d Pipelines", prNumber))
	}
	icon := "check-circle"
	tone := "done"
	switch {
	case failed > 0:
		icon = "x-circle"
		tone = "destructive"
	case pending > 0:
		icon = "clock"
		tone = "amber"
	case len(runs) == 0:
		icon = "activity"
		tone = "muted"
	}

	var badges []*pluginv1.PluginTimelineBadge
	if passed > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 通过", passed), fmt.Sprintf("%d passed", passed)),
			Tone:  "done",
		})
	}
	if failed > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 失败", failed), fmt.Sprintf("%d failed", failed)),
			Tone:  "destructive",
		})
	}
	if pending > 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, fmt.Sprintf("%d 进行中", pending), fmt.Sprintf("%d pending", pending)),
			Tone:  "amber",
		})
	}
	if len(badges) == 0 {
		badges = append(badges, &pluginv1.PluginTimelineBadge{
			Label: localizedPair(locale, "无检查项", "No checks"),
			Tone:  "muted",
		})
	}

	fields := []*pluginv1.PluginTimelineField{
		{Label: localizedPair(locale, "仓库", "Repository"), Value: repoSlug, Monospace: true},
		{Label: localizedPair(locale, "提交/引用", "Ref"), Value: shortGitRef(ref), Monospace: true},
		{Label: localizedPair(locale, "检查总数", "Total"), Value: strconv.Itoa(len(runs)), Monospace: true},
	}

	var actions []*pluginv1.PluginTimelineAction
	if prNumber > 0 && repoSlug != "" {
		actions = append(actions, &pluginv1.PluginTimelineAction{
			Id:          "open_pr_checks",
			Label:       localizedPair(locale, "查看检查详情", "Open Checks"),
			Icon:        "git-pull-request",
			Tone:        "primary",
			Kind:        "open_view",
			TargetId:    formatPRViewID(repoSlug, prNumber),
			PayloadJson: `{"openSheet":true,"initialState":{"detail_tab":"checks"}}`,
		})
	}

	var sduiTitle string
	var sduiNodes []*pluginv1.ViewNode
	if len(failedNames) > 0 {
		sduiTitle = localizedPair(locale, fmt.Sprintf("失败检查项 (%d)", len(failedNames)), fmt.Sprintf("Failed Checks (%d)", len(failedNames)))
		items := make([]map[string]any, 0, len(failedNames))
		for _, fn := range failedNames {
			items = append(items, map[string]any{"title": fn, "tone": "destructive"})
		}
		propsBytes, _ := json.Marshal(map[string]any{"items": items})
		sduiNodes = []*pluginv1.ViewNode{
			{
				Id:        "failed-checks-list",
				Kind:      "list",
				Tone:      "destructive",
				PropsJson: string(propsBytes),
			},
		}
	}

	return buildGitHubTimelineCard(
		title,
		fmt.Sprintf("%s · %s", repoSlug, shortGitRef(ref)),
		icon,
		tone,
		badges,
		fields,
		actions,
		sduiTitle,
		sduiNodes,
	)
}
