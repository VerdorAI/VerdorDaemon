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
// ai.tools@v1 能力实现（6 只读 + 3 审批写操作）
// ==============================

// Tools 返回暴露给 AI 模型的 9 个 GitHub 协同工具定义（写操作全部锁定 RequiresApproval=true）。
func (p *Plugin) Tools() []*pluginv1.ToolDefinition {
	return []*pluginv1.ToolDefinition{
		{
			Name:             "get_pull_request",
			Description:      "获取指定或当前关联 GitHub 仓库 Pull Request 的标题、状态、评审与合并信息",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"number":{"type":"integer"}},"required":["number"]}`,
		},
		{
			Name:             "list_pull_requests",
			Description:      "列出指定或当前关联 GitHub 仓库的 Pull Request 列表（支持 state 与分页）",
			RequiresApproval: false,
			InputSchemaJson:  `{"type":"object","properties":{"owner":{"type":"string"},"repo":{"type":"string"},"state":{"type":"string","enum":["open","closed","all"]},"limit":{"type":"integer"}}}`,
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
	}
}

// CallTool 分发并执行指定的 GitHub AI 工具，所有外部请求与宿主读取均经由 host 回调完成。
func (p *Plugin) CallTool(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CallToolRequest) (*pluginv1.CallToolResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	switch req.GetToolName() {
	case "get_pull_request":
		return p.toolGetPullRequest(ctx, host, req.GetInputJson())
	case "list_pull_requests":
		return p.toolListPullRequests(ctx, host, req.GetInputJson())
	case "get_issue":
		return p.toolGetIssue(ctx, host, req.GetInputJson())
	case "list_issues":
		return p.toolListIssues(ctx, host, req.GetInputJson())
	case "get_pr_checks":
		return p.toolGetPRChecks(ctx, host, req.GetInputJson())
	case "inspect_repo_git":
		return p.toolInspectRepoGit(ctx, host, req.GetInputJson())
	case "comment_issue_or_pr":
		return p.toolCommentIssueOrPR(ctx, host, req.GetInputJson())
	case "create_issue":
		return p.toolCreateIssue(ctx, host, req.GetInputJson())
	case "create_pull_request":
		return p.toolCreatePullRequest(ctx, host, req.GetInputJson())
	default:
		return toolErr(t(loc, "tools.err_unknown", map[string]string{"tool": req.GetToolName()})), nil
	}
}

func (p *Plugin) toolGetPullRequest(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		Number int    `json:"number"`
	}
	if err := json.Unmarshal([]byte(inputJSON), &in); err != nil || in.Number <= 0 {
		return toolErr(t(pluginsdk.LocaleFromContext(ctx), "tools.err_invalid_pr_number", nil)), nil
	}
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	pr, err := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, in.Number)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	return toolJSON(map[string]any{
		"repo":       target.Slug(),
		"number":     pr.Number,
		"title":      pr.Title,
		"state":      prDisplayState(pr),
		"draft":      pr.Draft,
		"merged":     pr.Merged || pr.MergedAt != "",
		"author":     pr.User.Login,
		"head":       pr.Head.Ref,
		"base":       pr.Base.Ref,
		"additions":  pr.Additions,
		"deletions":  pr.Deletions,
		"comments":   pr.Comments,
		"url":        pr.HTMLURL,
		"body":       truncateText(pr.Body, 4000),
		"updated_at": pr.UpdatedAt,
	}), nil
}

func (p *Plugin) toolListPullRequests(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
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
	prs, err := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, in.State, in.Limit)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	items := make([]map[string]any, 0, len(prs))
	for _, pr := range prs {
		items = append(items, map[string]any{
			"number": pr.Number,
			"title":  pr.Title,
			"state":  prDisplayState(&pr),
			"author": pr.User.Login,
			"head":   pr.Head.Ref,
			"base":   pr.Base.Ref,
			"url":    pr.HTMLURL,
		})
	}
	return toolJSON(map[string]any{
		"repo":  target.Slug(),
		"count": len(items),
		"items": items,
	}), nil
}

func (p *Plugin) toolGetIssue(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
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

func (p *Plugin) toolGetPRChecks(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
	var in struct {
		Owner  string `json:"owner"`
		Repo   string `json:"repo"`
		Number int    `json:"number"`
		Ref    string `json:"ref"`
	}
	_ = json.Unmarshal([]byte(inputJSON), &in)
	target, err := p.resolveTargetRepo(ctx, host, in.Owner, in.Repo, "")
	if err != nil {
		return toolErr(err.Error()), nil
	}
	ref := strings.TrimSpace(in.Ref)
	if ref == "" && in.Number > 0 {
		pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, in.Number)
		if pErr != nil {
			return toolErr(pErr.Error()), nil
		}
		ref = strings.TrimSpace(pr.Head.SHA)
		if ref == "" {
			ref = strings.TrimSpace(pr.Head.Ref)
		}
	}
	if ref == "" {
		ref = strings.TrimSpace(target.HeadSHA)
		if ref == "" {
			ref = strings.TrimSpace(target.Branch)
		}
	}
	loc := pluginsdk.LocaleFromContext(ctx)
	if ref == "" {
		return toolErr(t(loc, "tools.err_missing_ref", nil)), nil
	}

	runs, err := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, ref)
	if err != nil {
		return toolErr(err.Error()), nil
	}
	summary := summarizeCheckRuns(runs.CheckRuns, loc)
	return toolJSON(map[string]any{
		"repo":        target.Slug(),
		"ref":         ref,
		"total_count": runs.TotalCount,
		"summary":     summary.Text,
		"tone":        summary.Tone,
		"checks":      runs.CheckRuns,
	}), nil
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

func (p *Plugin) toolCommentIssueOrPR(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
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
	var created struct {
		ID      int64  `json:"id"`
		HTMLURL string `json:"html_url"`
	}
	ep := buildRepoEndpoint(target.Owner, target.Repo, fmt.Sprintf("/issues/%d/comments", in.Number), nil)
	if err := p.githubPostJSON(ctx, host, ep, map[string]string{"body": in.Body}, &created); err != nil {
		return toolErr(err.Error()), nil
	}
	p.invalidateHTTPCache()
	p.notifyViewRefresh(ctx, host, t(loc, "tools.toast_commented", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(in.Number),
	}))
	return toolJSON(map[string]any{
		"repo":       target.Slug(),
		"number":     in.Number,
		"comment_id": created.ID,
		"url":        created.HTMLURL,
	}), nil
}

func (p *Plugin) toolCreateIssue(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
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
	if err := p.githubPostJSON(ctx, host, buildRepoEndpoint(target.Owner, target.Repo, "/issues", nil), payload, &created); err != nil {
		return toolErr(err.Error()), nil
	}
	p.invalidateHTTPCache()
	p.notifyViewRefresh(ctx, host, t(loc, "tools.toast_issue_created", map[string]string{
		"number": strconv.Itoa(created.Number),
	}))
	return toolJSON(map[string]any{
		"repo":   target.Slug(),
		"number": created.Number,
		"title":  created.Title,
		"url":    created.HTMLURL,
	}), nil
}

func (p *Plugin) toolCreatePullRequest(ctx context.Context, host *pluginsdk.HostClient, inputJSON string) (*pluginv1.CallToolResponse, error) {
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
	head := strings.TrimSpace(in.Head)
	if head == "" {
		head = strings.TrimSpace(target.Branch)
	}
	if head == "" {
		return toolErr(t(loc, "tools.err_missing_head_branch", nil)), nil
	}
	base := strings.TrimSpace(in.Base)
	if base == "" {
		base = "main"
	}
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

	payload := map[string]any{
		"title": strings.TrimSpace(in.Title),
		"body":  body,
		"head":  head,
		"base":  base,
		"draft": in.Draft,
	}
	var created ghPullRequest
	if err := p.githubPostJSON(ctx, host, buildRepoEndpoint(target.Owner, target.Repo, "/pulls", nil), payload, &created); err != nil {
		return toolErr(err.Error()), nil
	}
	p.invalidateHTTPCache()
	p.notifyViewRefresh(ctx, host, t(loc, "tools.toast_pr_created", map[string]string{
		"number": strconv.Itoa(created.Number),
	}))
	return toolJSON(map[string]any{
		"repo":   target.Slug(),
		"number": created.Number,
		"title":  created.Title,
		"head":   head,
		"base":   base,
		"url":    created.HTMLURL,
	}), nil
}

// ==============================
// 私有工具响应与状态摘要辅助
// ==============================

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
	return strings.ToLower(strings.TrimSpace(pr.State))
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

func (p *Plugin) notifyViewRefresh(ctx context.Context, host *pluginsdk.HostClient, toast string) {
	if host == nil {
		return
	}
	p.bumpDataRev()
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:       "main",
		RefreshView:  true,
		ToastMessage: toast,
		ToastLevel:   "info",
	})
}
