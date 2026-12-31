package github

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// link.card@v1 GitHub 链接卡片解析、直开 Sheet 路由与优雅降级（design/0078 §8.1）
// ==============================

var (
	ghOwnerRepoRe       = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	ghDigitsRe          = regexp.MustCompile(`^[1-9][0-9]*$`)
	ghCommitSHARe       = regexp.MustCompile(`^[0-9a-fA-F]{7,40}$`)
	mdHTMLCommentRe     = regexp.MustCompile(`(?s)<!--.*?-->`)
	mdHTMLTagRe         = regexp.MustCompile(`<[^>]+>`)
	mdImageRe           = regexp.MustCompile(`!\[[^\]]*\]\([^)]*\)`)
	mdLinkRe            = regexp.MustCompile(`\[([^\]]+)\]\([^)]*\)`)
	mdHeadingPrefixRe   = regexp.MustCompile(`(?m)^\s{0,3}#{1,6}\s+`)
	mdListPrefixRe      = regexp.MustCompile(`(?m)^\s*(?:[-*+]|\d+\.)\s+(?:\[[ xX]\]\s+)?`)
	mdQuotePrefixRe     = regexp.MustCompile(`(?m)^\s*>\s*`)
	mdFencedCodeRe      = regexp.MustCompile("(?s)```[^`]*```")
	mdInlineFormatRe    = regexp.MustCompile("[`*_~]+")
	mdWhitespaceSlideRe = regexp.MustCompile(`\s+`)
)

type parsedGitHubEntityURL struct {
	Host         string
	Owner        string
	Repo         string
	Kind         string // "pr" | "issue" | "commit" | "run"
	Number       int
	RunID        int64
	SHA          string
	CanonicalURL string
	OpenViewID   string
	ItemID       string
}

func parseGitHubEntityURL(rawURL, configuredHost string) (parsedGitHubEntityURL, bool) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.User != nil {
		return parsedGitHubEntityURL{}, false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return parsedGitHubEntityURL{}, false
	}
	hostName := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if !isMatchingGitHubRemoteHost(hostName, configuredHost) {
		return parsedGitHubEntityURL{}, false
	}
	if port := u.Port(); port != "" && !((scheme == "https" && port == "443") || (scheme == "http" && port == "80")) {
		return parsedGitHubEntityURL{}, false
	}
	canonicalHost := defaultGitHubHost
	if hostName != "www.github.com" && hostName != defaultGitHubHost {
		canonicalHost = hostName
	}

	segs := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(segs) < 4 {
		return parsedGitHubEntityURL{}, false
	}
	owner, repo, kind, ref := segs[0], segs[1], strings.ToLower(segs[2]), segs[3]
	if !ghOwnerRepoRe.MatchString(owner) || !ghOwnerRepoRe.MatchString(repo) {
		return parsedGitHubEntityURL{}, false
	}
	slug := owner + "/" + repo

	switch kind {
	case "pull":
		if !ghDigitsRe.MatchString(ref) {
			return parsedGitHubEntityURL{}, false
		}
		num, _ := strconv.Atoi(ref)
		return parsedGitHubEntityURL{
			Host:         canonicalHost,
			Owner:        owner,
			Repo:         repo,
			Kind:         "pr",
			Number:       num,
			CanonicalURL: fmt.Sprintf("https://%s/%s/pull/%d", canonicalHost, slug, num),
			OpenViewID:   fmt.Sprintf("pr-%s#%d", slug, num),
			ItemID:       fmt.Sprintf("pr:%s#%d", slug, num),
		}, true

	case "issues":
		if !ghDigitsRe.MatchString(ref) {
			return parsedGitHubEntityURL{}, false
		}
		num, _ := strconv.Atoi(ref)
		return parsedGitHubEntityURL{
			Host:         canonicalHost,
			Owner:        owner,
			Repo:         repo,
			Kind:         "issue",
			Number:       num,
			CanonicalURL: fmt.Sprintf("https://%s/%s/issues/%d", canonicalHost, slug, num),
			OpenViewID:   fmt.Sprintf("issue-%s#%d", slug, num),
			ItemID:       fmt.Sprintf("issue:%s#%d", slug, num),
		}, true

	case "commit":
		if !ghCommitSHARe.MatchString(ref) {
			return parsedGitHubEntityURL{}, false
		}
		return parsedGitHubEntityURL{
			Host:         canonicalHost,
			Owner:        owner,
			Repo:         repo,
			Kind:         "commit",
			SHA:          ref,
			CanonicalURL: fmt.Sprintf("https://%s/%s/commit/%s", canonicalHost, slug, ref),
			OpenViewID:   fmt.Sprintf("commit-%s@%s", slug, ref),
			ItemID:       fmt.Sprintf("commit:%s@%s", slug, shortCommitSHA(ref)),
		}, true

	case "actions":
		if len(segs) >= 5 && strings.EqualFold(segs[3], "runs") && ghDigitsRe.MatchString(segs[4]) {
			runID, convErr := strconv.ParseInt(segs[4], 10, 64)
			if convErr == nil && runID > 0 {
				return parsedGitHubEntityURL{
					Host:         canonicalHost,
					Owner:        owner,
					Repo:         repo,
					Kind:         "run",
					RunID:        runID,
					CanonicalURL: fmt.Sprintf("https://%s/%s/actions/runs/%d", canonicalHost, slug, runID),
					OpenViewID:   formatRunViewID(slug, runID),
					ItemID:       fmt.Sprintf("run:%s#%d", slug, runID),
				}, true
			}
		}
		return parsedGitHubEntityURL{}, false

	default:
		return parsedGitHubEntityURL{}, false
	}
}

// ResolveLinkCard 匹配 `github.com/{owner}/{repo}/(pull|issues)/{number}` 与 `commit/{sha}`，
// 填充 `OpenViewId` 与 `OpenSheet: true` 供客户端点击 0ms 直开审阅 Sheet，并在离线/限流时优雅降级。
func (p *Plugin) ResolveLinkCard(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	ghHost := p.resolveGitHubHost(ctx, host)
	parsed, ok := parseGitHubEntityURL(req.GetUrl(), ghHost)
	if !ok {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}

	repoFull := parsed.Owner + "/" + parsed.Repo
	switch parsed.Kind {
	case "pr":
		return p.buildPRLinkCard(ctx, host, loc, parsed.Host, parsed.Owner, parsed.Repo, repoFull, parsed.Number, parsed.CanonicalURL, parsed.OpenViewID), nil
	case "issue":
		return p.buildIssueLinkCard(ctx, host, loc, parsed.Host, parsed.Owner, parsed.Repo, repoFull, parsed.Number, parsed.CanonicalURL, parsed.OpenViewID), nil
	case "commit":
		return p.buildCommitLinkCard(ctx, host, loc, parsed.Owner, parsed.Repo, repoFull, parsed.SHA, parsed.CanonicalURL, parsed.OpenViewID), nil
	case "run":
		return p.buildRunLinkCard(ctx, host, loc, parsed.Owner, parsed.Repo, repoFull, parsed.RunID, parsed.CanonicalURL, parsed.OpenViewID), nil
	default:
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
}

func (p *Plugin) buildRunLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, owner, repo, repoFull string, runID int64, canonical, openViewID string) *pluginv1.ResolveLinkCardResponse {
	card := &pluginv1.LinkCard{
		Template:     "grid",
		Label:        repoFull,
		End:          fmt.Sprintf("#%d", runID),
		Title:        fmt.Sprintf("Workflow Run #%d", runID),
		Subtitle:     "",
		Badges:       []*pluginv1.LinkCardBadge{{Text: t(loc, "links.action_state_running", nil), Tone: "muted", Icon: "play"}},
		Fields:       []*pluginv1.LinkCardField{{Label: t(loc, "links.field_repo", nil), Value: repoFull, Mono: true}, {Label: t(loc, "links.field_run", nil), Value: fmt.Sprintf("#%d", runID), Mono: true}},
		FooterText:   "GitHub Actions",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	subCtx, cancel := context.WithTimeout(ctx, 1800*time.Millisecond)
	defer cancel()

	var (
		run  *ghWorkflowRun
		jobs []ghActionJob
		wg   sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		if r, err := p.fetchSingleWorkflowRun(subCtx, host, owner, repo, runID); err == nil {
			run = r
		}
	}()
	go func() {
		defer wg.Done()
		if j, err := p.fetchWorkflowRunJobs(withoutHTTPProbeTracker(subCtx), host, owner, repo, runID); err == nil {
			jobs = j
		}
	}()
	wg.Wait()

	if run != nil {
		wfName := firstNonEmpty(strings.TrimSpace(run.Name), workflowBasename(run.Path), repoFull)
		card.Label = wfName
		if branch := strings.TrimSpace(run.HeadBranch); branch != "" {
			card.End = branch
		} else if run.RunNumber > 0 {
			card.End = fmt.Sprintf("#%d", run.RunNumber)
		}
		if title := firstNonEmpty(strings.TrimSpace(run.DisplayTitle), strings.TrimSpace(run.Name)); title != "" {
			card.Title = title
		}

		statusLabel, statusTone := mapActionLinkCardStatus(loc, run)
		card.Badges = []*pluginv1.LinkCardBadge{{Text: statusLabel, Tone: statusTone, Icon: "play"}}

		actor := workflowRunActor(*run)
		if actor.Login != "" {
			card.Author = &pluginv1.LinkCardAuthor{Name: "@" + actor.Login}
		}

		// 单凹槽四格（严格对齐 HoverCard v2 Grid 流水线与指标卡原型）
		fields := make([]*pluginv1.LinkCardField, 0, 4)

		// 格 1：作业检查通过率（若 jobs 接口不可用则回落运行编号）
		if jobSummary := formatActionJobsSummary(loc, jobs); jobSummary != "" {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_jobs", nil),
				Value: jobSummary,
				Mono:  true,
			})
		} else if run.RunNumber > 0 {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_run", nil),
				Value: fmt.Sprintf("#%d", run.RunNumber),
				Mono:  true,
			})
		}

		// 格 2：构建耗时
		dur := formatDurationRange(firstNonEmpty(run.RunStartedAt, run.CreatedAt), run.UpdatedAt, isCheckStatusActive(run.Status))
		if dur == "" {
			if isCheckStatusActive(run.Status) {
				dur = t(loc, "links.action_state_running", nil)
			} else {
				dur = "—"
			}
		}
		fields = append(fields, &pluginv1.LinkCardField{
			Label: t(loc, "links.field_duration", nil),
			Value: dur,
			Mono:  true,
		})

		// 格 3：触发方式 + 触发人
		triggerVal := strings.TrimSpace(run.Event)
		if actor.Login != "" {
			if triggerVal != "" {
				triggerVal = fmt.Sprintf("%s · %s", triggerVal, actor.Login)
			} else {
				triggerVal = actor.Login
			}
		}
		if triggerVal != "" {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_trigger", nil),
				Value: triggerVal,
				Mono:  false,
			})
		}

		// 格 4：目标提交 / 仓库
		commitVal := ""
		if sha := shortCommitSHA(run.HeadSHA); sha != "" {
			if repo != "" {
				commitVal = fmt.Sprintf("%s · %s", repo, sha)
			} else {
				commitVal = sha
			}
		} else if repoFull != "" {
			commitVal = repoFull
		}
		if commitVal != "" {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_commit", nil),
				Value: commitVal,
				Mono:  true,
			})
		}

		if len(fields) > 0 {
			card.Fields = fields
		}

		if rel := formatLinkCardRelativeTime(loc, firstNonEmpty(run.UpdatedAt, run.RunStartedAt, run.CreatedAt)); rel != "" {
			card.FooterText = fmt.Sprintf("GitHub Actions · %s", rel)
		}
	}

	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card:    card,
	}
}

func (p *Plugin) buildPRLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, canonicalHost, owner, repo, repoFull string, num int, canonical, openViewID string) *pluginv1.ResolveLinkCardResponse {
	card := &pluginv1.LinkCard{
		Template:     "reference",
		Label:        fmt.Sprintf("%s · #%d", repoFull, num),
		End:          "",
		Title:        fmt.Sprintf("Pull Request #%d", num),
		Subtitle:     "",
		Badges:       []*pluginv1.LinkCardBadge{{Text: "PR", Tone: "muted", Icon: "git-pull-request"}},
		Fields:       nil,
		FooterText:   "",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	if pr, err := p.fetchPullRequest(ctx, host, owner, repo, num); err == nil && pr != nil {
		var (
			checkRuns []ghCheckRun
			avatarURL string
			wg        sync.WaitGroup
		)
		enrichCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		if strings.TrimSpace(pr.Head.SHA) != "" {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if resp, cErr := p.fetchCheckRuns(withoutHTTPProbeTracker(enrichCtx), host, owner, repo, pr.Head.SHA); cErr == nil && resp != nil {
					checkRuns = resp.CheckRuns
				}
			}()
		}
		if strings.TrimSpace(pr.User.AvatarURL) != "" {
			wg.Add(1)
			go func() {
				defer wg.Done()
				avatarURL = p.resolveAvatarForLinkCard(enrichCtx, host, pr.User.AvatarURL)
			}()
		}
		wg.Wait()
		cancel()

		populatePRLinkCard(loc, pr, card, checkRuns)
		if card.Author != nil && avatarURL != "" {
			card.Author.AvatarDataUrl = avatarURL
		}
	} else if issue, iErr := p.fetchIssue(ctx, host, owner, repo, num); iErr == nil && issue != nil && issue.PullRequest == nil {
		issueCanonical := fmt.Sprintf("https://%s/%s/issues/%d", firstNonEmpty(canonicalHost, defaultGitHubHost), repoFull, num)
		issueViewID := fmt.Sprintf("issue-%s#%d", repoFull, num)
		card.CanonicalUrl = issueCanonical
		card.OpenViewId = issueViewID
		populateIssueLinkCard(loc, issue, card)
		if card.Author != nil && strings.TrimSpace(issue.User.AvatarURL) != "" {
			if dataURL := p.resolveAvatarForLinkCard(ctx, host, issue.User.AvatarURL); dataURL != "" {
				card.Author.AvatarDataUrl = dataURL
			}
		}
	}

	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card:    card,
	}
}

func populatePRLinkCard(loc string, pr *ghPullRequest, card *pluginv1.LinkCard, checkRuns []ghCheckRun) {
	if pr == nil || card == nil {
		return
	}
	if strings.TrimSpace(pr.Title) != "" {
		card.Title = pr.Title
	}
	card.Subtitle = ""
	card.End = formatLinkCardRelativeTime(loc, firstNonEmpty(pr.UpdatedAt, pr.CreatedAt))
	card.Body = ""

	stateLabel, stateTone, stateIcon := mapPRStateBadge(loc, pr)
	badges := []*pluginv1.LinkCardBadge{
		{Text: stateLabel, Tone: stateTone, Icon: stateIcon},
	}
	if decision := strings.TrimSpace(pr.ReviewDecision); decision != "" {
		if formatted := formatReviewDecision(loc, decision); formatted != "" {
			badges = append(badges, &pluginv1.LinkCardBadge{
				Text: formatted,
				Tone: mapReviewDecisionTone(decision),
			})
		}
	}
	for _, lb := range pr.Labels {
		if len(badges) >= 4 {
			break
		}
		name := strings.TrimSpace(lb.Name)
		if name == "" {
			continue
		}
		badges = append(badges, &pluginv1.LinkCardBadge{
			Text: name,
			Tone: mapGitHubLabelTone(lb.Color, name),
		})
	}
	card.Badges = badges

	if login := strings.TrimSpace(pr.User.Login); login != "" {
		card.Author = &pluginv1.LinkCardAuthor{Name: "@" + login}
	}
	if pr.Additions > 0 || pr.Deletions > 0 {
		card.DiffStats = &pluginv1.LinkCardDiffStats{
			Additions: uint32(max(0, pr.Additions)),
			Deletions: uint32(max(0, pr.Deletions)),
		}
	}

	// 完整分支流（head → base）展示在标题正下方，让源分支与目标分支清晰可见
	fields := []*pluginv1.LinkCardField{}
	if head, base := strings.TrimSpace(pr.Head.Ref), strings.TrimSpace(pr.Base.Ref); head != "" || base != "" {
		branchFlow := head
		if head != "" && base != "" {
			branchFlow = fmt.Sprintf("%s → %s", head, base)
		} else if base != "" {
			branchFlow = "→ " + base
		}
		fields = append(fields, &pluginv1.LinkCardField{
			Label: t(loc, "links.field_branch", nil),
			Value: branchFlow,
			Mono:  true,
		})
	}
	card.Fields = fields

	// 底栏左侧：优先展示流水线检查通过摘要，其次变更文件/评论数，绝不浪费为静态 "GitHub"
	if checkFooter := formatPRChecksFooter(loc, checkRuns); checkFooter != "" {
		card.FooterText = checkFooter
	} else {
		footParts := make([]string, 0, 2)
		if pr.ChangedFiles > 0 {
			footParts = append(footParts, t(loc, "links.files_changed", map[string]string{"count": strconv.Itoa(pr.ChangedFiles)}))
		}
		if pr.Comments > 0 {
			footParts = append(footParts, t(loc, "links.comments_count", map[string]string{"count": strconv.Itoa(pr.Comments)}))
		}
		if len(footParts) > 0 {
			card.FooterText = strings.Join(footParts, " · ")
		} else if base := strings.TrimSpace(pr.Base.Ref); base != "" {
			card.FooterText = "→ " + base
		} else {
			card.FooterText = ""
		}
	}
}

func (p *Plugin) buildIssueLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, canonicalHost, owner, repo, repoFull string, num int, canonical, openViewID string) *pluginv1.ResolveLinkCardResponse {
	card := &pluginv1.LinkCard{
		Template:     "reference",
		Label:        fmt.Sprintf("%s · #%d", repoFull, num),
		End:          "",
		Title:        fmt.Sprintf("Issue #%d", num),
		Subtitle:     "",
		Badges:       []*pluginv1.LinkCardBadge{{Text: "Issue", Tone: "muted", Icon: "circle-dot"}},
		Fields:       nil,
		FooterText:   "",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	if issue, err := p.fetchIssue(ctx, host, owner, repo, num); err == nil && issue != nil {
		// GitHub 中 PR 与 Issue 共用编号体系；若 `/issues/{n}` 实际指向 Pull Request（如行内短代码 `owner/repo#1111`），
		// 自动升格为完整 PR 卡片（准确 PR 状态图标、红绿 DiffStats、分支流与 `pr-...` Sheet 直开路由）。
		if issue.PullRequest != nil {
			prCanonical := fmt.Sprintf("https://%s/%s/pull/%d", firstNonEmpty(canonicalHost, defaultGitHubHost), repoFull, num)
			prViewID := fmt.Sprintf("pr-%s#%d", repoFull, num)
			return p.buildPRLinkCard(ctx, host, loc, canonicalHost, owner, repo, repoFull, num, prCanonical, prViewID)
		}
		populateIssueLinkCard(loc, issue, card)
		if card.Author != nil && strings.TrimSpace(issue.User.AvatarURL) != "" {
			if dataURL := p.resolveAvatarForLinkCard(ctx, host, issue.User.AvatarURL); dataURL != "" {
				card.Author.AvatarDataUrl = dataURL
			}
		}
	}

	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card:    card,
	}
}

func populateIssueLinkCard(loc string, issue *ghIssue, card *pluginv1.LinkCard) {
	if issue == nil || card == nil {
		return
	}
	if strings.TrimSpace(issue.Title) != "" {
		card.Title = issue.Title
	}
	card.Subtitle = ""
	card.End = formatLinkCardRelativeTime(loc, firstNonEmpty(issue.UpdatedAt, issue.CreatedAt))
	card.Body = ""

	stateLabel, stateTone, stateIcon := mapIssueStateBadge(loc, issue)
	badges := []*pluginv1.LinkCardBadge{
		{Text: stateLabel, Tone: stateTone, Icon: stateIcon},
	}
	for _, lb := range issue.Labels {
		if len(badges) >= 4 {
			break
		}
		name := strings.TrimSpace(lb.Name)
		if name == "" {
			continue
		}
		badges = append(badges, &pluginv1.LinkCardBadge{
			Text: name,
			Tone: mapGitHubLabelTone(lb.Color, name),
		})
	}
	card.Badges = badges

	if login := strings.TrimSpace(issue.User.Login); login != "" {
		card.Author = &pluginv1.LinkCardAuthor{Name: "@" + login}
	}

	fields := []*pluginv1.LinkCardField{}
	if len(issue.Assignees) > 0 {
		if assignee := strings.TrimSpace(issue.Assignees[0].Login); assignee != "" {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_assignee", nil),
				Value: assignee,
				Mono:  false,
			})
		}
	}
	card.Fields = fields

	footParts := make([]string, 0, 2)
	if issue.Milestone != nil && strings.TrimSpace(issue.Milestone.Title) != "" {
		footParts = append(footParts, strings.TrimSpace(issue.Milestone.Title))
	}
	if issue.Comments > 0 {
		footParts = append(footParts, t(loc, "links.comments_count", map[string]string{"count": strconv.Itoa(issue.Comments)}))
	}
	if len(footParts) > 0 {
		card.FooterText = strings.Join(footParts, " · ")
	} else {
		card.FooterText = t(loc, "links.no_comments", nil)
	}
}

func linkCardToJSONMap(card *pluginv1.LinkCard) map[string]any {
	if card == nil {
		return nil
	}
	badges := make([]map[string]any, 0, len(card.GetBadges()))
	for _, b := range card.GetBadges() {
		item := map[string]any{
			"text": b.GetText(),
			"tone": b.GetTone(),
		}
		if b.GetIcon() != "" {
			item["icon"] = b.GetIcon()
		}
		badges = append(badges, item)
	}
	fields := make([]map[string]any, 0, len(card.GetFields()))
	for _, f := range card.GetFields() {
		fields = append(fields, map[string]any{
			"label": f.GetLabel(),
			"value": f.GetValue(),
			"mono":  f.GetMono(),
		})
	}
	out := map[string]any{
		"template":     card.GetTemplate(),
		"label":        card.GetLabel(),
		"end":          card.GetEnd(),
		"title":        card.GetTitle(),
		"subtitle":     card.GetSubtitle(),
		"body":         card.GetBody(),
		"badges":       badges,
		"fields":       fields,
		"footerText":   card.GetFooterText(),
		"canonicalUrl": card.GetCanonicalUrl(),
		"openViewId":   card.GetOpenViewId(),
		"openSheet":    card.GetOpenSheet(),
	}
	if a := card.GetAuthor(); a != nil && (a.GetName() != "" || a.GetAvatarDataUrl() != "") {
		authorMap := map[string]any{"name": a.GetName()}
		if a.GetAvatarDataUrl() != "" {
			authorMap["avatarDataUrl"] = a.GetAvatarDataUrl()
		}
		out["author"] = authorMap
	}
	if d := card.GetDiffStats(); d != nil && (d.GetAdditions() > 0 || d.GetDeletions() > 0) {
		out["diffStats"] = map[string]any{
			"additions": d.GetAdditions(),
			"deletions": d.GetDeletions(),
		}
	}
	return out
}

func (p *Plugin) buildCommitLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, owner, repo, repoFull, sha, canonical, openViewID string) *pluginv1.ResolveLinkCardResponse {
	shortSHA := shortCommitSHA(sha)
	card := &pluginv1.LinkCard{
		Template:     "reference",
		Label:        fmt.Sprintf("%s · %s", repoFull, shortSHA),
		End:          "",
		Title:        "Commit " + shortSHA,
		Subtitle:     "",
		Badges:       []*pluginv1.LinkCardBadge{{Text: "Commit", Tone: "muted", Icon: "git-commit-horizontal"}},
		Fields:       nil,
		FooterText:   shortSHA,
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	if c, err := p.fetchCommit(ctx, host, owner, repo, sha); err == nil && c != nil {
		if subject := firstLine(c.Commit.Message); subject != "" {
			card.Title = subject
		}
		if body := commitBodyParagraph(c.Commit.Message); body != "" {
			card.Body = cleanMarkdownExcerpt(body, 200)
		}
		card.End = formatLinkCardRelativeTime(loc, c.Commit.Author.Date)
		authorName := strings.TrimSpace(c.Author.Login)
		if authorName != "" {
			card.Author = &pluginv1.LinkCardAuthor{Name: "@" + authorName}
		} else if commitAuthor := strings.TrimSpace(c.Commit.Author.Name); commitAuthor != "" {
			card.Author = &pluginv1.LinkCardAuthor{Name: commitAuthor}
		}
		if card.Author != nil && strings.TrimSpace(c.Author.AvatarURL) != "" {
			if dataURL := p.resolveAvatarForLinkCard(ctx, host, c.Author.AvatarURL); dataURL != "" {
				card.Author.AvatarDataUrl = dataURL
			}
		}
		if c.Stats.Additions > 0 || c.Stats.Deletions > 0 {
			card.DiffStats = &pluginv1.LinkCardDiffStats{
				Additions: uint32(max(0, c.Stats.Additions)),
				Deletions: uint32(max(0, c.Stats.Deletions)),
			}
		}
		if len(c.Files) > 0 {
			card.FooterText = t(loc, "links.files_changed", map[string]string{"count": strconv.Itoa(len(c.Files))})
		}
	}

	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card:    card,
	}
}

func commitBodyParagraph(msg string) string {
	s := strings.TrimSpace(msg)
	idx := strings.IndexAny(s, "\r\n")
	if idx < 0 {
		return ""
	}
	return strings.TrimSpace(s[idx+1:])
}

func cleanMarkdownExcerpt(raw string, maxRunes int) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	s = mdHTMLCommentRe.ReplaceAllString(s, " ")
	s = mdFencedCodeRe.ReplaceAllString(s, " ")
	s = mdImageRe.ReplaceAllString(s, " ")
	s = mdLinkRe.ReplaceAllString(s, "$1")
	s = mdHTMLTagRe.ReplaceAllString(s, " ")
	s = mdHeadingPrefixRe.ReplaceAllString(s, "")
	s = mdListPrefixRe.ReplaceAllString(s, "")
	s = mdQuotePrefixRe.ReplaceAllString(s, "")
	s = mdInlineFormatRe.ReplaceAllString(s, "")
	s = mdWhitespaceSlideRe.ReplaceAllString(s, " ")
	return truncateText(strings.TrimSpace(s), maxRunes)
}

func formatLinkCardRelativeTime(loc, rawISO string) string {
	rawISO = strings.TrimSpace(rawISO)
	if rawISO == "" {
		return ""
	}
	parsed, err := time.Parse(time.RFC3339, rawISO)
	if err != nil {
		if parsed2, err2 := time.Parse(time.RFC3339Nano, rawISO); err2 == nil {
			parsed = parsed2
		} else {
			return ""
		}
	}
	diff := time.Since(parsed)
	if diff < 0 {
		diff = 0
	}
	switch {
	case diff < time.Minute:
		return t(loc, "links.time_just_now", nil)
	case diff < time.Hour:
		return t(loc, "links.time_minutes_ago", map[string]string{"count": strconv.Itoa(max(1, int(diff.Minutes())))})
	case diff < 24*time.Hour:
		return t(loc, "links.time_hours_ago", map[string]string{"count": strconv.Itoa(max(1, int(diff.Hours())))})
	case diff < 30*24*time.Hour:
		return t(loc, "links.time_days_ago", map[string]string{"count": strconv.Itoa(max(1, int(diff.Hours()/24)))})
	default:
		local := parsed.Local()
		if pluginsdk.NormalizeLocale(loc) == pluginsdk.LocaleEnUS {
			return local.Format("Jan 2, 2006")
		}
		return local.Format("2006年1月2日")
	}
}

func mapActionLinkCardStatus(loc string, run *ghWorkflowRun) (string, string) {
	st := workflowRunDisplayState(run)
	switch st {
	case "success":
		return t(loc, "links.action_state_passed", nil), "primary"
	case "failure", "timed_out", "action_required", "startup_failure":
		return t(loc, "links.action_state_failed", nil), "destructive"
	case "cancelled", "skipped", "neutral", "stale":
		return t(loc, "links.action_state_cancelled", nil), "muted"
	case "queued", "waiting", "pending", "requested":
		return t(loc, "links.action_state_queued", nil), "amber"
	default:
		return t(loc, "links.action_state_running", nil), "amber"
	}
}

func formatActionJobsSummary(loc string, jobs []ghActionJob) string {
	total := len(jobs)
	if total == 0 {
		return ""
	}
	var passed, failed, running, cancelled int
	for _, j := range jobs {
		if isCheckStatusActive(j.Status) {
			running++
			continue
		}
		switch strings.ToLower(strings.TrimSpace(j.Conclusion)) {
		case "success", "neutral", "skipped":
			passed++
		case "cancelled", "stale":
			cancelled++
		default:
			failed++
		}
	}
	if failed > 0 {
		return t(loc, "links.jobs_failed", map[string]string{
			"failed": strconv.Itoa(failed),
			"total":  strconv.Itoa(total),
		})
	}
	if running > 0 {
		return t(loc, "links.jobs_running", map[string]string{
			"done":  strconv.Itoa(passed),
			"total": strconv.Itoa(total),
		})
	}
	if cancelled > 0 {
		return t(loc, "links.jobs_cancelled", map[string]string{
			"cancelled": strconv.Itoa(cancelled),
			"total":     strconv.Itoa(total),
		})
	}
	return t(loc, "links.jobs_passed", map[string]string{
		"passed": strconv.Itoa(passed),
		"total":  strconv.Itoa(total),
	})
}

func formatPRChecksFooter(loc string, runs []ghCheckRun) string {
	total := len(runs)
	if total == 0 {
		return ""
	}
	var passed, failed, pending, cancelled int
	for _, r := range runs {
		if !strings.EqualFold(r.Status, "completed") {
			pending++
			continue
		}
		switch strings.ToLower(strings.TrimSpace(r.Conclusion)) {
		case "success", "neutral", "skipped":
			passed++
		case "cancelled", "stale":
			cancelled++
		default:
			failed++
		}
	}
	if failed > 0 {
		return t(loc, "links.checks_failed", map[string]string{
			"failed": strconv.Itoa(failed),
			"total":  strconv.Itoa(total),
		})
	}
	if pending > 0 {
		return t(loc, "links.checks_pending", map[string]string{
			"passed":  strconv.Itoa(passed),
			"total":   strconv.Itoa(total),
			"pending": strconv.Itoa(pending),
		})
	}
	if cancelled > 0 {
		if passed == 0 {
			return t(loc, "links.checks_all_cancelled", map[string]string{
				"cancelled": strconv.Itoa(cancelled),
				"total":     strconv.Itoa(total),
			})
		}
		return t(loc, "links.checks_cancelled", map[string]string{
			"passed":    strconv.Itoa(passed),
			"total":     strconv.Itoa(total),
			"cancelled": strconv.Itoa(cancelled),
		})
	}
	return t(loc, "links.checks_passed", map[string]string{
		"passed": strconv.Itoa(passed),
		"total":  strconv.Itoa(total),
	})
}

func mapReviewDecisionTone(decision string) string {
	switch strings.ToUpper(strings.TrimSpace(decision)) {
	case "APPROVED":
		return "primary"
	case "CHANGES_REQUESTED":
		return "destructive"
	case "REVIEW_REQUIRED":
		return "amber"
	default:
		return "muted"
	}
}

func mapGitHubLabelTone(hexColor, name string) string {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch {
	case strings.Contains(lower, "bug") || strings.Contains(lower, "security") || strings.Contains(lower, "breaking") || strings.Contains(lower, "p0") || strings.Contains(lower, "critical"):
		return "destructive"
	case strings.Contains(lower, "wip") || strings.Contains(lower, "pending") || strings.Contains(lower, "review") || strings.Contains(lower, "perf") || strings.Contains(lower, "p1"):
		return "amber"
	case strings.Contains(lower, "feat") || strings.Contains(lower, "enhancement") || strings.Contains(lower, "approved") || strings.Contains(lower, "ready"):
		return "primary"
	}

	c := strings.TrimPrefix(strings.TrimSpace(hexColor), "#")
	if len(c) == 6 {
		rv, rErr := strconv.ParseUint(c[0:2], 16, 8)
		gv, gErr := strconv.ParseUint(c[2:4], 16, 8)
		bv, bErr := strconv.ParseUint(c[4:6], 16, 8)
		if rErr == nil && gErr == nil && bErr == nil {
			r, g, b := int(rv), int(gv), int(bv)
			maxC := max(r, max(g, b))
			minC := min(r, min(g, b))
			if maxC-minC < 32 {
				return "muted"
			}
			if r >= g && r >= b {
				if g > 140 && b < 110 {
					return "amber"
				}
				return "destructive"
			}
			if g >= r && g >= b {
				return "primary"
			}
			return "default"
		}
	}
	return "default"
}

func shortCommitSHA(sha string) string {
	s := strings.TrimSpace(sha)
	if len(s) > 7 {
		return s[:7]
	}
	return s
}

func mapPRStateBadge(loc string, pr *ghPullRequest) (label, tone, icon string) {
	switch prDisplayState(pr) {
	case "merged":
		return prLocalizedStateLabel(loc, pr), "default", "git-merge"
	case "draft":
		return prLocalizedStateLabel(loc, pr), "muted", "git-pull-request-draft"
	case "closed":
		return prLocalizedStateLabel(loc, pr), "destructive", "git-pull-request-closed"
	default:
		return prLocalizedStateLabel(loc, pr), "primary", "git-pull-request"
	}
}

func mapIssueStateBadge(loc string, issue *ghIssue) (label, tone, icon string) {
	if !strings.EqualFold(issue.State, "closed") {
		return t(loc, "view.state_open", nil), "primary", "circle-dot"
	}
	reason := strings.ToLower(strings.TrimSpace(issue.StateReason))
	if reason == "not_planned" || reason == "duplicate" {
		return t(loc, "view.state_closed", nil), "muted", "circle-slash"
	}
	return t(loc, "view.state_closed", nil), "default", "circle-check"
}

func prLucideStateIcon(pr *ghPullRequest) string {
	switch prDisplayState(pr) {
	case "merged":
		return "git-merge"
	case "draft":
		return "git-pull-request-draft"
	case "closed":
		return "git-pull-request-closed"
	default:
		return "git-pull-request"
	}
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if idx := strings.IndexAny(s, "\r\n"); idx >= 0 {
		return strings.TrimSpace(s[:idx])
	}
	return s
}
