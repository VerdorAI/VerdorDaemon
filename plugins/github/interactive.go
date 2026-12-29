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
// command.slash / context.mention / git.commit_message / host.events（spec/0005、design/0078 §8）
// ==============================

// ListSlashCommands 注册 `/verdor-github:pr`、`/verdor-github:issue`、`/verdor-github:checks` 与 `/verdor-github:diff` 命令。
func (p *Plugin) ListSlashCommands(ctx context.Context, _ *pluginsdk.HostClient, req *pluginv1.ListSlashCommandsRequest) (*pluginv1.ListSlashCommandsResponse, error) {
	loc := resolveRequestLocale(ctx, req.GetLocale())
	return &pluginv1.ListSlashCommandsResponse{
		Commands: []*pluginv1.PluginSlashCommand{
			{Name: "pr", Description: t(loc, "slash.pr_desc", nil), ArgumentHint: t(loc, "slash.pr_hint", nil)},
			{Name: "issue", Description: t(loc, "slash.issue_desc", nil), ArgumentHint: t(loc, "slash.issue_hint", nil)},
			{Name: "checks", Description: t(loc, "slash.checks_desc", nil), ArgumentHint: t(loc, "slash.checks_hint", nil)},
			{Name: "diff", Description: t(loc, "slash.diff_desc", nil), ArgumentHint: t(loc, "slash.diff_hint", nil)},
		},
	}, nil
}

// InvokeSlashCommand 执行命名空间斜杠命令（含 `/verdor-github:diff` 快速展开当前分支 PR 或 HEAD 提交差异）并返回 Markdown 摘要。
func (p *Plugin) InvokeSlashCommand(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeSlashCommandRequest) (*pluginv1.InvokeSlashCommandResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	cmd := strings.ToLower(strings.TrimSpace(req.GetCommand()))
	arg := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(req.GetArguments()), "#"))

	if cmd == "diff" {
		return p.invokeDiffSlashCommand(ctx, host, loc, arg)
	}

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
			md := t(loc, "slash.pr_detail_md", map[string]string{
				"repo":      target.Slug(),
				"number":    strconv.Itoa(pr.Number),
				"title":     pr.Title,
				"state":     prLocalizedStateLabel(loc, pr),
				"head":      pr.Head.Ref,
				"base":      pr.Base.Ref,
				"additions": strconv.Itoa(pr.Additions),
				"deletions": strconv.Itoa(pr.Deletions),
				"url":       firstNonEmpty(pr.HTMLURL, fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), target.Slug(), pr.Number)),
			})
			return &pluginv1.InvokeSlashCommandResponse{
				Ok:             true,
				OutputMarkdown: md,
				ComposeQuote: t(loc, "slash.pr_quote", map[string]string{
					"repo":   target.Slug(),
					"number": strconv.Itoa(pr.Number),
					"title":  pr.Title,
				}),
			}, nil
		}
		prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 10)
		if pErr != nil {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: pErr.Error()}, nil
		}
		var sb strings.Builder
		sb.WriteString(t(loc, "slash.pr_list_header", map[string]string{
			"repo":  target.Slug(),
			"count": strconv.Itoa(len(prs)),
		}))
		for _, pr := range prs {
			prURL := firstNonEmpty(pr.HTMLURL, fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), target.Slug(), pr.Number))
			fmt.Fprintf(&sb, "- [%s #%d](%s) %s · @%s\n", target.Slug(), pr.Number, prURL, pr.Title, pr.User.Login)
		}
		return &pluginv1.InvokeSlashCommandResponse{Ok: true, OutputMarkdown: sb.String()}, nil

	case "issue":
		if num, convErr := strconv.Atoi(arg); convErr == nil && num > 0 {
			issue, iErr := p.fetchIssue(ctx, host, target.Owner, target.Repo, num)
			if iErr != nil {
				return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: iErr.Error()}, nil
			}
			issueStateLabel := t(loc, "view.state_open", nil)
			if strings.EqualFold(issue.State, "closed") {
				issueStateLabel = t(loc, "view.state_closed", nil)
			}
			md := t(loc, "slash.issue_detail_md", map[string]string{
				"repo":   target.Slug(),
				"number": strconv.Itoa(issue.Number),
				"title":  issue.Title,
				"state":  issueStateLabel,
				"author": issue.User.Login,
				"url":    firstNonEmpty(issue.HTMLURL, fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), target.Slug(), issue.Number)),
			})
			return &pluginv1.InvokeSlashCommandResponse{
				Ok:             true,
				OutputMarkdown: md,
				ComposeQuote: t(loc, "slash.issue_quote", map[string]string{
					"repo":   target.Slug(),
					"number": strconv.Itoa(issue.Number),
					"title":  issue.Title,
				}),
			}, nil
		}
		issues, iErr := p.fetchIssues(ctx, host, target.Owner, target.Repo, "open", 10)
		if iErr != nil {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: iErr.Error()}, nil
		}
		var sb strings.Builder
		sb.WriteString(t(loc, "slash.issue_list_header", map[string]string{
			"repo":  target.Slug(),
			"count": strconv.Itoa(len(issues)),
		}))
		for _, it := range issues {
			issueURL := firstNonEmpty(it.HTMLURL, fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), target.Slug(), it.Number))
			fmt.Fprintf(&sb, "- [%s #%d](%s) %s · @%s\n", target.Slug(), it.Number, issueURL, it.Title, it.User.Login)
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
			ref = firstNonEmpty(target.HeadSHA, target.Branch)
		}
		if ref == "" {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: t(loc, "slash.checks_need_ref", nil)}, nil
		}
		runs, cErr := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, ref)
		if cErr != nil {
			return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: cErr.Error()}, nil
		}
		cs := summarizeCheckRuns(runs.CheckRuns, loc)
		var sb strings.Builder
		sb.WriteString(t(loc, "slash.checks_header", map[string]string{
			"repo":    target.Slug(),
			"ref":     ref,
			"summary": cs.Text,
		}))
		for _, r := range runs.CheckRuns {
			state := firstNonEmpty(r.Conclusion, r.Status)
			fmt.Fprintf(&sb, "- `%s` · %s\n", state, r.Name)
		}
		return &pluginv1.InvokeSlashCommandResponse{Ok: true, OutputMarkdown: sb.String()}, nil

	default:
		return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: t(loc, "slash.unknown_cmd", map[string]string{"command": cmd})}, nil
	}
}

// CompletePluginMention 为输入框 `#` 扩展引用浮层提供当前仓库的开放 PR、Issue 与近期 Commit（优先本地 `host.git@v1`）候选。
func (p *Plugin) CompletePluginMention(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.CompletePluginMentionRequest) (*pluginv1.CompletePluginMentionResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	target, err := p.resolveTargetRepoOrLocalMount(ctx, host, "", "", "")
	if err != nil {
		return &pluginv1.CompletePluginMentionResponse{}, nil
	}
	q := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(req.GetQuery()), "@"))
	limit := int(req.GetLimit())
	if limit <= 0 || limit > 20 {
		limit = 10
	}

	var prCands, issueCands, commitCands []*pluginv1.PluginMentionCandidate
	slug := target.Slug()

	if slug != "" {
		if prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 15); pErr == nil {
			for _, pr := range prs {
				label := fmt.Sprintf("#%d %s", pr.Number, pr.Title)
				if q != "" && !strings.Contains(strings.ToLower(label), q) && !strings.Contains(strconv.Itoa(pr.Number), q) && !strings.Contains(strings.ToLower(pr.Head.Ref), q) {
					continue
				}
				prCands = append(prCands, &pluginv1.PluginMentionCandidate{
					Id:          fmt.Sprintf("pr:%s:%d", slug, pr.Number),
					Label:       label,
					Subtitle:    fmt.Sprintf("PR · %s · %s", slug, prLocalizedStateLabel(loc, &pr)),
					InsertToken: fmt.Sprintf("%s#%d", slug, pr.Number),
					Icon:        prLucideStateIcon(&pr),
				})
			}
		}

		if issues, iErr := p.fetchIssues(ctx, host, target.Owner, target.Repo, "open", 15); iErr == nil {
			for _, it := range issues {
				label := fmt.Sprintf("#%d %s", it.Number, it.Title)
				if q != "" && !strings.Contains(strings.ToLower(label), q) && !strings.Contains(strconv.Itoa(it.Number), q) {
					continue
				}
				issueCands = append(issueCands, &pluginv1.PluginMentionCandidate{
					Id:          fmt.Sprintf("issue:%s:%d", slug, it.Number),
					Label:       label,
					Subtitle:    fmt.Sprintf("Issue · %s · @%s", slug, it.User.Login),
					InsertToken: fmt.Sprintf("%s#%d", slug, it.Number),
					Icon:        "circle-dot",
				})
			}
		}
	}

	if commits, cErr := p.listUnifiedCommits(ctx, host, target, "", 12); cErr == nil {
		commitRepoLabel := firstNonEmpty(slug, target.MountAlias, "local")
		for _, c := range commits {
			label := fmt.Sprintf("@%s %s", c.ShortHash, c.Subject)
			if q != "" &&
				!strings.Contains(strings.ToLower(label), q) &&
				!strings.Contains(strings.ToLower(c.Hash), q) &&
				!strings.Contains(strings.ToLower(c.AuthorName), q) {
				continue
			}
			insertTok := "@" + c.ShortHash
			if slug != "" {
				insertTok = fmt.Sprintf("%s@%s", slug, c.ShortHash)
			}
			commitCands = append(commitCands, &pluginv1.PluginMentionCandidate{
				Id:          fmt.Sprintf("commit:%s:%s", commitRepoLabel, c.Hash),
				Label:       label,
				Subtitle:    fmt.Sprintf("Commit · %s · %s", commitRepoLabel, c.AuthorName),
				InsertToken: insertTok,
				Icon:        "git-commit-horizontal",
			})
		}
	}

	return &pluginv1.CompletePluginMentionResponse{
		Candidates: mergeBalancedMentionCandidates(prCands, issueCands, commitCands, limit),
	}, nil
}

// ResolvePluginMention 展开用户在 `#` 浮层选中的 PR、Issue 或 Commit 候选，返回可见预览与结构化上下文。
func (p *Plugin) ResolvePluginMention(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ResolvePluginMentionRequest) (*pluginv1.ResolvePluginMentionResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	parts := strings.SplitN(strings.TrimSpace(req.GetMentionId()), ":", 3)
	if len(parts) != 3 {
		return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: t(loc, "mention.err_invalid_id", nil)}, nil
	}
	kind, slug, refStr := parts[0], parts[1], strings.TrimSpace(parts[2])

	if kind == "commit" {
		if refStr == "" {
			return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: t(loc, "mention.err_invalid_repo_or_num", nil)}, nil
		}
		var explicitOwner, explicitRepo string
		if o, r, ok := splitRepoSlug(slug); ok {
			explicitOwner, explicitRepo = o, r
		}
		target, err := p.resolveTargetRepoOrLocalMount(ctx, host, explicitOwner, explicitRepo, "")
		if err != nil {
			return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		meta, files, _, err := p.resolveCommitChanges(ctx, host, target, refStr)
		if err != nil {
			return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		repoLabel := firstNonEmpty(target.Slug(), slug, "local")
		title := fmt.Sprintf("%s @%s · %s", repoLabel, meta.ShortHash, meta.Subject)
		fileLines := formatChangedFileSummaryLines(files, 12)
		preview := t(loc, "mention.commit_preview", map[string]string{
			"title":     title,
			"author":    meta.AuthorName,
			"files":     strconv.Itoa(len(files)),
			"additions": strconv.Itoa(meta.Additions),
			"deletions": strconv.Itoa(meta.Deletions),
			"body":      strings.Join(fileLines, "\n"),
		})
		ctxText := fmt.Sprintf("Git Commit %s@%s (%s)\nSubject: %s\nAuthor: %s\nSource: %s\nChanged Files (%d):\n%s",
			repoLabel, meta.ShortHash, meta.Hash, meta.Subject, meta.AuthorName, meta.Source, len(files), strings.Join(fileLines, "\n"))
		return &pluginv1.ResolvePluginMentionResponse{
			Ok:              true,
			Title:           title,
			PreviewMarkdown: preview,
			ResolvedContext: ctxText,
		}, nil
	}

	owner, repo, ok := splitRepoSlug(slug)
	num, convErr := strconv.Atoi(refStr)
	if !ok || convErr != nil || num <= 0 {
		return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: t(loc, "mention.err_invalid_repo_or_num", nil)}, nil
	}

	switch kind {
	case "pr":
		pr, err := p.fetchPullRequest(ctx, host, owner, repo, num)
		if err != nil {
			return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		title := fmt.Sprintf("%s #%d · %s", slug, pr.Number, pr.Title)
		preview := t(loc, "mention.pr_preview", map[string]string{
			"title":     title,
			"state":     prLocalizedStateLabel(loc, pr),
			"head":      pr.Head.Ref,
			"base":      pr.Base.Ref,
			"additions": strconv.Itoa(pr.Additions),
			"deletions": strconv.Itoa(pr.Deletions),
			"body":      truncateText(pr.Body, 400),
		})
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
		issueStateLabel := t(loc, "view.state_open", nil)
		if strings.EqualFold(issue.State, "closed") {
			issueStateLabel = t(loc, "view.state_closed", nil)
		}
		title := fmt.Sprintf("%s #%d · %s", slug, issue.Number, issue.Title)
		preview := t(loc, "mention.issue_preview", map[string]string{
			"title":  title,
			"state":  issueStateLabel,
			"author": issue.User.Login,
			"body":   truncateText(issue.Body, 400),
		})
		ctxText := fmt.Sprintf("GitHub Issue %s#%d\nTitle: %s\nState: %s\nAuthor: %s\nURL: %s\nBody:\n%s",
			slug, issue.Number, issue.Title, issue.State, issue.User.Login, issue.HTMLURL, truncateText(issue.Body, 2000))
		return &pluginv1.ResolvePluginMentionResponse{
			Ok:              true,
			Title:           title,
			PreviewMarkdown: preview,
			ResolvedContext: ctxText,
		}, nil

	default:
		return &pluginv1.ResolvePluginMentionResponse{Ok: false, ErrorMessage: t(loc, "mention.err_unsupported_kind", map[string]string{"kind": kind})}, nil
	}
}

// SuggestCommitMessage 基于宿主脱敏 Diff 与分支名约定生成 Conventional Commits 提交说明草稿（绝不直接执行提交）。
func (p *Plugin) SuggestCommitMessage(ctx context.Context, _ *pluginsdk.HostClient, req *pluginv1.SuggestCommitMessageRequest) (*pluginv1.SuggestCommitMessageResponse, error) {
	loc := resolveRequestLocale(ctx, req.GetLocale())
	branch := strings.TrimSpace(req.GetBranch())
	scope := firstNonEmpty(strings.TrimSpace(req.GetMountAlias()), "repo")

	commitType := inferCommitTypeFromBranch(branch)
	issueSuffix := ""
	if m := branchIssueNumRe.FindStringSubmatch(branch); len(m) == 2 {
		issueSuffix = " (#" + m[1] + ")"
	}

	paths := req.GetChangedPaths()
	subjectDetail := t(loc, "commit.subject_default", nil)
	if len(paths) == 1 {
		subjectDetail = t(loc, "commit.subject_single", map[string]string{"path": paths[0]})
	} else if len(paths) > 1 {
		subjectDetail = t(loc, "commit.subject_multi", map[string]string{
			"path": paths[0],
			"more": strconv.Itoa(len(paths) - 1),
		})
	}

	subject := fmt.Sprintf("%s(%s): %s%s", commitType, scope, subjectDetail, issueSuffix)
	var bodyLines []string
	if branch != "" {
		bodyLines = append(bodyLines, t(loc, "commit.body_branch", map[string]string{"branch": branch}))
	}
	for i, fp := range paths {
		if i >= 8 {
			bodyLines = append(bodyLines, t(loc, "commit.body_more", map[string]string{"more": strconv.Itoa(len(paths) - 8)}))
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

// OnEvent 接收宿主事件路由器分发的脱敏事件（含 `git_head_changed` / `git_branch_changed`），防抖刷新缓存与面板视图。
func (p *Plugin) OnEvent(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.OnEventRequest) (*pluginv1.OnEventResponse, error) {
	var ack uint64
	shouldRefresh := false
	isGitRefChange := false
	var projectID string

	for _, ev := range req.GetEvents() {
		if ev.GetCursor() > ack {
			ack = ev.GetCursor()
		}
		if ev.GetOriginPluginId() == PluginID {
			continue
		}
		if ev.GetProjectId() != "" {
			projectID = ev.GetProjectId()
		}
		evType := strings.ToLower(strings.TrimSpace(ev.GetEventType()))
		if evType == "git_head_changed" || evType == "git_branch_changed" {
			shouldRefresh = true
			isGitRefChange = true
			continue
		}
		// 仅响应项目拓扑变更（events:project）；普通工作区文件保存（WorkspaceChanged）
		// 不得清空 GitHub ETag 缓存或触发远端重拉，避免编码期每 2s 击穿 304 配额保护。
		if ev.GetDomain() == "events:project" {
			shouldRefresh = true
		}
	}

	if projectID != "" && host != nil {
		p.ensureWorkspaceEventSubscription(ctx, host, projectID)
	}

	if shouldRefresh && host != nil {
		debounce := 2 * time.Second
		if isGitRefChange {
			debounce = 500 * time.Millisecond
		}
		p.mu.Lock()
		allow := time.Since(p.lastRefreshAt) >= debounce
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

// ==============================
// 私有斜杠 Diff 展开、引用均衡合并与分支推断辅助
// ==============================

var branchIssueNumRe = regexp.MustCompile(`(?i)(?:^|[/\-_#])(\d{1,6})(?:$|[/\-_])`)

func (p *Plugin) invokeDiffSlashCommand(ctx context.Context, host *pluginsdk.HostClient, loc, arg string) (*pluginv1.InvokeSlashCommandResponse, error) {
	target, err := p.resolveTargetRepoOrLocalMount(ctx, host, "", "", "")
	if err != nil {
		return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	// 1. 显式传入 PR 编号。
	if num, convErr := strconv.Atoi(arg); convErr == nil && num > 0 && target.Slug() != "" {
		return p.renderAndOpenPRDiffSlash(ctx, host, loc, target, num)
	}

	// 2. 未传参数时，优先检查当前本地分支是否已存在开放中的关联 PR。
	if arg == "" && target.Slug() != "" && target.Branch != "" {
		prs, pErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 20, target.Branch)
		if pErr == nil && len(prs) == 0 {
			prs, pErr = p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 20)
		}
		if pErr == nil {
			for _, pr := range prs {
				if strings.EqualFold(pr.Head.Ref, target.Branch) {
					return p.renderAndOpenPRDiffSlash(ctx, host, loc, target, pr.Number)
				}
			}
		}
	}

	// 3. 解析指定提交或 HEAD 提交的变更（本地 host.git@v1 优先）。
	commitRef := firstNonEmpty(strings.TrimPrefix(arg, "@"), "HEAD")
	meta, files, _, cErr := p.resolveCommitChanges(ctx, host, target, commitRef)
	if cErr != nil {
		return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: cErr.Error()}, nil
	}
	repoLabel := firstNonEmpty(target.Slug(), target.MountAlias, "local")
	openViewID := formatCommitViewID(target.Slug(), meta.Hash)
	if host != nil {
		_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
			ViewId:      openViewID,
			OpenTab:     true,
			OpenSheet:   true,
			FocusItemId: openViewID,
		})
	}
	var sb strings.Builder
	sb.WriteString(t(loc, "slash.diff_commit_md", map[string]string{
		"repo":      repoLabel,
		"sha":       meta.ShortHash,
		"subject":   meta.Subject,
		"author":    meta.AuthorName,
		"files":     strconv.Itoa(len(files)),
		"additions": strconv.Itoa(meta.Additions),
		"deletions": strconv.Itoa(meta.Deletions),
	}))
	for _, line := range formatChangedFileSummaryLines(files, 10) {
		sb.WriteString(line + "\n")
	}
	return &pluginv1.InvokeSlashCommandResponse{
		Ok:             true,
		OutputMarkdown: sb.String(),
		ComposeQuote: t(loc, "slash.diff_commit_quote", map[string]string{
			"repo":    repoLabel,
			"sha":     meta.ShortHash,
			"subject": meta.Subject,
		}),
	}, nil
}

func (p *Plugin) renderAndOpenPRDiffSlash(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, num int) (*pluginv1.InvokeSlashCommandResponse, error) {
	pr, err := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
	if err != nil {
		return &pluginv1.InvokeSlashCommandResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	files, _, _ := p.fetchPullRequestFiles(ctx, host, target.Owner, target.Repo, num, 50)
	openViewID := formatPRViewID(target.Slug(), pr.Number)
	if host != nil {
		_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
			ViewId:      openViewID,
			OpenTab:     true,
			OpenSheet:   true,
			FocusItemId: openViewID,
		})
	}
	fileCount := pr.ChangedFiles
	if len(files) > 0 {
		fileCount = len(files)
	}
	var sb strings.Builder
	sb.WriteString(t(loc, "slash.diff_pr_md", map[string]string{
		"repo":      target.Slug(),
		"number":    strconv.Itoa(pr.Number),
		"title":     pr.Title,
		"head":      pr.Head.Ref,
		"base":      pr.Base.Ref,
		"files":     strconv.Itoa(fileCount),
		"additions": strconv.Itoa(pr.Additions),
		"deletions": strconv.Itoa(pr.Deletions),
	}))
	for _, f := range files[:min(len(files), 10)] {
		fmt.Fprintf(&sb, "- `%s` `%s` (+%d / -%d)\n", normalizeGitFileStatus(f.Status), f.Filename, f.Additions, f.Deletions)
	}
	return &pluginv1.InvokeSlashCommandResponse{
		Ok:             true,
		OutputMarkdown: sb.String(),
		ComposeQuote: t(loc, "slash.pr_quote", map[string]string{
			"repo":   target.Slug(),
			"number": strconv.Itoa(pr.Number),
			"title":  pr.Title,
		}),
	}, nil
}

func formatChangedFileSummaryLines(files []sliceFileChangeItem, maxItems int) []string {
	count := min(len(files), maxItems)
	lines := make([]string, 0, count+1)
	for i := range count {
		f := files[i]
		lines = append(lines, fmt.Sprintf("- `%s` `%s` (+%d / -%d)", f.Status, f.Path, f.Additions, f.Deletions))
	}
	if len(files) > maxItems {
		lines = append(lines, fmt.Sprintf("- ... +%d more", len(files)-maxItems))
	}
	return lines
}

func mergeBalancedMentionCandidates(prs, issues, commits []*pluginv1.PluginMentionCandidate, limit int) []*pluginv1.PluginMentionCandidate {
	if limit <= 0 {
		return nil
	}
	out := make([]*pluginv1.PluginMentionCandidate, 0, limit)
	prCap := max(limit/2, 1)
	issueCap := max(limit/4, 1)
	commitCap := max(limit-prCap-issueCap, 1)

	take := func(src []*pluginv1.PluginMentionCandidate, start, count int) int {
		added := 0
		for i := start; i < len(src) && added < count && len(out) < limit; i++ {
			out = append(out, src[i])
			added++
		}
		return added
	}

	usedPR := take(prs, 0, prCap)
	usedIssue := take(issues, 0, issueCap)
	usedCommit := take(commits, 0, commitCap)

	// 若某类不足配额，依次用剩余候选填满 limit。
	take(prs, usedPR, limit)
	take(issues, usedIssue, limit)
	take(commits, usedCommit, limit)
	return out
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
