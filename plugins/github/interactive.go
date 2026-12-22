package github

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// board.status / command.slash / context.mention / git.commit_message / host.events
// ==============================

var branchIssueNumRe = regexp.MustCompile(`(?i)(?:^|[/\-_#])(\d{1,6})(?:$|[/\-_])`)

// GetBoardStatus 向实况看板「状态」卡推送当前关联 GitHub 仓库的紧凑状态摘要行。
func (p *Plugin) GetBoardStatus(ctx context.Context, host *pluginsdk.HostClient, _ *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	_, hasToken := p.readToken(ctx, host)
	target, err := p.resolveTargetRepo(ctx, host, "", "", "")
	if err != nil {
		return &pluginv1.GetBoardStatusResponse{
			Items: []*pluginv1.BoardStatusItem{
				{
					Id:     "verdor-github-unbound",
					Label:  "GitHub",
					Value:  "未绑定仓库",
					Tone:   "muted",
					Detail: "在 GitHub 面板中绑定仓库或打开 GitHub 项目",
				},
			},
		}, nil
	}

	items := make([]*pluginv1.BoardStatusItem, 0, 2)
	if prs, prErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 10); prErr == nil {
		items = append(items, &pluginv1.BoardStatusItem{
			Id:       "verdor-github-prs",
			Label:    "GitHub PR",
			Value:    fmt.Sprintf("%d Open", len(prs)),
			Tone:     "primary",
			Detail:   target.Slug(),
			ActionId: "refresh",
		})
	} else {
		items = append(items, &pluginv1.BoardStatusItem{
			Id:     "verdor-github-prs-err",
			Label:  "GitHub",
			Value:  "状态受限",
			Tone:   "amber",
			Detail: prErr.Error(),
		})
	}

	if !hasToken {
		items = append(items, &pluginv1.BoardStatusItem{
			Id:     "verdor-github-token",
			Label:  "GitHub 令牌",
			Value:  "公开只读",
			Tone:   "amber",
			Detail: "配置访问令牌以解锁私有仓库与写操作",
		})
	}
	return &pluginv1.GetBoardStatusResponse{Items: items}, nil
}

// ListSlashCommands 注册 `/verdor-github:pr`、`/verdor-github:issue` 与 `/verdor-github:checks` 命令。
func (p *Plugin) ListSlashCommands(_ context.Context, _ *pluginsdk.HostClient, _ *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error) {
	return &pluginv1.ListSlashCommandsResponse{
		Commands: []*pluginv1.PluginSlashCommand{
			{Name: "pr", Description: "查看指定编号 PR 详情或列出当前仓库 Open PR", ArgumentHint: "[编号]"},
			{Name: "issue", Description: "查看指定编号 Issue 详情或列出当前仓库 Open Issue", ArgumentHint: "[编号]"},
			{Name: "checks", Description: "查看指定 PR 或当前分支的 GitHub CI 检查结果", ArgumentHint: "[PR编号或分支]"},
		},
	}, nil
}

// InvokeSlashCommand 执行命名空间斜杠命令并返回 Markdown 摘要与一键引用内容。
func (p *Plugin) InvokeSlashCommand(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	cmd := strings.ToLower(strings.TrimSpace(req.GetCommand()))
	arg := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(req.GetArguments()), "#"))

	target, err := p.resolveTargetRepo(ctx, host, "", "", "")
	if err != nil {
		return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	switch cmd {
	case "pr":
		if num, convErr := strconv.Atoi(arg); convErr == nil && num > 0 {
			pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
			if pErr != nil {
				return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: pErr.Error()}, nil
			}
			md := fmt.Sprintf("### %s #%d · %s\n- 状态：`%s` · 分支：`%s → %s` · 变更：`+%d / -%d`\n- 链接：%s",
				target.Slug(), pr.Number, pr.Title, prDisplayState(pr), pr.Head.Ref, pr.Base.Ref, pr.Additions, pr.Deletions, pr.HTMLURL)
			return &pluginv1.InvokeSlashCommandResponse{
				Ok:             true,
				OutputMarkdown: md,
				ComposeQuote:   fmt.Sprintf("请审查 GitHub PR %s#%d（%s）。", target.Slug(), pr.Number, pr.Title),
			}, nil
		}
		prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 10)
		if pErr != nil {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: pErr.Error()}, nil
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "### %s Open Pull Requests（%d）\n", target.Slug(), len(prs))
		for _, pr := range prs {
			fmt.Fprintf(&sb, "- **#%d** %s（`%s` · @%s）\n", pr.Number, pr.Title, prDisplayState(&pr), pr.User.Login)
		}
		return &pluginv1.InvokeSlashCommandResponse{Ok: true, OutputMarkdown: sb.String()}, nil

	case "issue":
		if num, convErr := strconv.Atoi(arg); convErr == nil && num > 0 {
			issue, iErr := p.fetchIssue(ctx, host, target.Owner, target.Repo, num)
			if iErr != nil {
				return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: iErr.Error()}, nil
			}
			md := fmt.Sprintf("### %s #%d · %s\n- 状态：`%s` · 作者：`@%s`\n- 链接：%s",
				target.Slug(), issue.Number, issue.Title, issue.State, issue.User.Login, issue.HTMLURL)
			return &pluginv1.InvokeSlashCommandResponse{
				Ok:             true,
				OutputMarkdown: md,
				ComposeQuote:   fmt.Sprintf("请结合 GitHub Issue %s#%d（%s）排查。", target.Slug(), issue.Number, issue.Title),
			}, nil
		}
		issues, iErr := p.fetchIssues(ctx, host, target.Owner, target.Repo, "open", 10)
		if iErr != nil {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: iErr.Error()}, nil
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "### %s Open Issues（%d）\n", target.Slug(), len(issues))
		for _, it := range issues {
			fmt.Fprintf(&sb, "- **#%d** %s（@%s）\n", it.Number, it.Title, it.User.Login)
		}
		return &pluginv1.InvokeSlashCommandResponse{Ok: true, OutputMarkdown: sb.String()}, nil

	case "checks":
		ref := arg
		if num, convErr := strconv.Atoi(arg); convErr == nil && num > 0 {
			pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
			if pErr != nil {
				return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: pErr.Error()}, nil
			}
			ref = pr.Head.SHA
		}
		if ref == "" {
			ref = target.HeadSHA
			if ref == "" {
				ref = target.Branch
			}
		}
		if ref == "" {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: "请传入 PR 编号或分支名"}, nil
		}
		runs, cErr := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, ref)
		if cErr != nil {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: cErr.Error()}, nil
		}
		cs := summarizeCheckRuns(runs.CheckRuns)
		var sb strings.Builder
		fmt.Fprintf(&sb, "### %s CI 检查（%s）\n- 汇总：%s\n", target.Slug(), ref, cs.Text)
		for _, r := range runs.CheckRuns {
			state := r.Conclusion
			if state == "" {
				state = r.Status
			}
			fmt.Fprintf(&sb, "- `%s` · %s\n", state, r.Name)
		}
		return &pluginv1.InvokeSlashCommandResponse{Ok: true, OutputMarkdown: sb.String()}, nil

	default:
		return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: "未知命令：" + cmd}, nil
	}
}

// CompletePluginMention 为输入框 `#` 扩展引用浮层提供当前关联 GitHub 仓库的 Open PR 与 Issue 候选。
func (p *Plugin) CompletePluginMention(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CompletePluginMentionRequest) (*pluginv1.CompletePluginMentionResponse, error) {
	target, err := p.resolveTargetRepo(ctx, host, "", "", "")
	if err != nil {
		return &pluginv1.CompletePluginMentionResponse{}, nil
	}
	q := strings.ToLower(strings.TrimSpace(req.GetQuery()))
	limit := int(req.GetLimit())
	if limit <= 0 || limit > 20 {
		limit = 10
	}

	candidates := make([]*pluginv1.PluginMentionCandidate, 0, limit)

	if prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 15); pErr == nil {
		for _, pr := range prs {
			label := fmt.Sprintf("#%d %s", pr.Number, pr.Title)
			if q != "" && !strings.Contains(strings.ToLower(label), q) && !strings.Contains(strconv.Itoa(pr.Number), q) {
				continue
			}
			candidates = append(candidates, &pluginv1.PluginMentionCandidate{
				Id:          fmt.Sprintf("pr:%s:%d", target.Slug(), pr.Number),
				Label:       label,
				Subtitle:    fmt.Sprintf("PR · %s · %s", target.Slug(), prDisplayState(&pr)),
				InsertToken: fmt.Sprintf("%s#%d", target.Slug(), pr.Number),
				Icon:        "git-pull-request",
			})
			if len(candidates) >= limit {
				return &pluginv1.CompletePluginMentionResponse{Candidates: candidates}, nil
			}
		}
	}

	if issues, iErr := p.fetchIssues(ctx, host, target.Owner, target.Repo, "open", 15); iErr == nil {
		for _, it := range issues {
			label := fmt.Sprintf("#%d %s", it.Number, it.Title)
			if q != "" && !strings.Contains(strings.ToLower(label), q) && !strings.Contains(strconv.Itoa(it.Number), q) {
				continue
			}
			candidates = append(candidates, &pluginv1.PluginMentionCandidate{
				Id:          fmt.Sprintf("issue:%s:%d", target.Slug(), it.Number),
				Label:       label,
				Subtitle:    fmt.Sprintf("Issue · %s · @%s", target.Slug(), it.User.Login),
				InsertToken: fmt.Sprintf("%s#%d", target.Slug(), it.Number),
				Icon:        "circle-dot",
			})
			if len(candidates) >= limit {
				break
			}
		}
	}
	return &pluginv1.CompletePluginMentionResponse{Candidates: candidates}, nil
}

// ResolvePluginMention 展开用户在 `#` 浮层选中的 PR / Issue 候选，返回插入前的可见预览与结构化上下文。
func (p *Plugin) ResolvePluginMention(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ResolvePluginMentionRequest) (*pluginv1.ResolvePluginMentionResponse, error) {
	parts := strings.SplitN(strings.TrimSpace(req.GetMentionId()), ":", 3)
	if len(parts) != 3 {
		return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: "无效的 GitHub 引用标识"}, nil
	}
	kind, slug, numStr := parts[0], parts[1], parts[2]
	owner, repo, ok := splitRepoSlug(slug)
	num, convErr := strconv.Atoi(numStr)
	if !ok || convErr != nil || num <= 0 {
		return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: "无效的仓库或编号"}, nil
	}

	switch kind {
	case "pr":
		pr, err := p.fetchPullRequest(ctx, host, owner, repo, num)
		if err != nil {
			return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		title := fmt.Sprintf("%s #%d · %s", slug, pr.Number, pr.Title)
		preview := fmt.Sprintf("**%s**\n状态：`%s` · 分支：`%s → %s` · 变更：`+%d / -%d`\n\n%s",
			title, prDisplayState(pr), pr.Head.Ref, pr.Base.Ref, pr.Additions, pr.Deletions, truncateText(pr.Body, 400))
		ctxText := fmt.Sprintf("GitHub Pull Request %s#%d\nTitle: %s\nState: %s\nBranch: %s -> %s\nURL: %s\nBody:\n%s",
			slug, pr.Number, pr.Title, prDisplayState(pr), pr.Head.Ref, pr.Base.Ref, pr.HTMLURL, truncateText(pr.Body, 2000))
		return &pluginv1.ResolvePluginMentionResponse{
			Ok:              true,
			Title:           title,
			PreviewMarkdown: preview,
			ResolvedContext: ctxText,
		}, nil

	case "issue":
		issue, err := p.fetchIssue(ctx, host, owner, repo, num)
		if err != nil {
			return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		title := fmt.Sprintf("%s #%d · %s", slug, issue.Number, issue.Title)
		preview := fmt.Sprintf("**%s**\n状态：`%s` · 作者：`@%s`\n\n%s",
			title, issue.State, issue.User.Login, truncateText(issue.Body, 400))
		ctxText := fmt.Sprintf("GitHub Issue %s#%d\nTitle: %s\nState: %s\nAuthor: %s\nURL: %s\nBody:\n%s",
			slug, issue.Number, issue.Title, issue.State, issue.User.Login, issue.HTMLURL, truncateText(issue.Body, 2000))
		return &pluginv1.ResolvePluginMentionResponse{
			Ok:              true,
			Title:           title,
			PreviewMarkdown: preview,
			ResolvedContext: ctxText,
		}, nil

	default:
		return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: "不支持的引用类型：" + kind}, nil
	}
}

// SuggestCommitMessage 基于宿主脱敏 Diff 与分支名约定生成 Conventional Commits 提交说明草稿（绝不直接执行提交）。
func (p *Plugin) SuggestCommitMessage(_ context.Context, _ *pluginsdk.HostClient, req *pluginv1.SuggestCommitMessageRequest) (*pluginv1.SuggestCommitMessageResponse, error) {
	branch := strings.TrimSpace(req.GetBranch())
	scope := strings.TrimSpace(req.GetMountAlias())
	if scope == "" {
		scope = "repo"
	}

	commitType := inferCommitTypeFromBranch(branch)
	issueSuffix := ""
	if m := branchIssueNumRe.FindStringSubmatch(branch); len(m) == 2 {
		issueSuffix = " (#" + m[1] + ")"
	}

	paths := req.GetChangedPaths()
	subjectDetail := "update workspace files"
	if len(paths) == 1 {
		subjectDetail = "update " + paths[0]
	} else if len(paths) > 1 {
		subjectDetail = fmt.Sprintf("update %s and %d more file(s)", paths[0], len(paths)-1)
	}

	subject := fmt.Sprintf("%s(%s): %s%s", commitType, scope, subjectDetail, issueSuffix)
	var bodyLines []string
	if branch != "" {
		bodyLines = append(bodyLines, "Branch: "+branch)
	}
	for i, fp := range paths {
		if i >= 8 {
			bodyLines = append(bodyLines, fmt.Sprintf("- ... and %d more files", len(paths)-8))
			break
		}
		bodyLines = append(bodyLines, "- "+fp)
	}
	return &pluginv1.SuggestCommitMessageResponse{
		Ok:      true,
		Subject: subject,
		Body:    strings.Join(bodyLines, "\n"),
	}, nil
}

// OnEvent 接收宿主事件路由器分发的脱敏事件，并在项目切换或工作区变更时防抖刷新视图缓存。
func (p *Plugin) OnEvent(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
	var ack uint64
	shouldRefresh := false
	var projectID string

	for _, ev := range req.GetEvents() {
		if ev.GetCursor() > ack {
			ack = ev.GetCursor()
		}
		// 忽略由本插件自身触发的事件，配合宿主防自循环。
		if ev.GetOriginPluginId() == PluginID {
			continue
		}
		if ev.GetProjectId() != "" {
			projectID = ev.GetProjectId()
		}
		if ev.GetDomain() == "events:workspace" || ev.GetDomain() == "events:project" {
			shouldRefresh = true
		}
	}

	if projectID != "" && host != nil {
		p.ensureWorkspaceEventSubscription(ctx, host, projectID)
	}

	if shouldRefresh && host != nil {
		p.mu.Lock()
		allow := time.Since(p.lastRefreshAt) >= 2*time.Second
		if allow {
			p.lastRefreshAt = time.Now()
		}
		p.mu.Unlock()
		if allow {
			p.invalidateHTTPCache()
			p.bumpDataRev()
			_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
				ViewId:      "main",
				RefreshView: true,
			})
		}
	}
	return &pluginv1.OnEventResponse{Ok: true, AckCursor: ack}, nil
}

func inferCommitTypeFromBranch(branch string) string {
	lower := strings.ToLower(strings.TrimSpace(branch))
	switch {
	case strings.HasPrefix(lower, "feat/") || strings.HasPrefix(lower, "feature/"):
		return "feat"
	case strings.HasPrefix(lower, "fix/") || strings.HasPrefix(lower, "bugfix/") || strings.HasPrefix(lower, "hotfix/"):
		return "fix"
	case strings.HasPrefix(lower, "docs/"):
		return "docs"
	case strings.HasPrefix(lower, "refactor/"):
		return "refactor"
	case strings.HasPrefix(lower, "test/"):
		return "test"
	default:
		return "chore"
	}
}
