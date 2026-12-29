package github

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// link.card@v1 GitHub 链接卡片解析、直开 Sheet 路由与优雅降级（design/0078 §8.1）
// ==============================

var (
	ghOwnerRepoRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	ghDigitsRe    = regexp.MustCompile(`^[1-9][0-9]*$`)
	ghCommitSHARe = regexp.MustCompile(`^[0-9a-fA-F]{7,40}$`)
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
		Template:     "reference",
		Label:        repoFull,
		End:          fmt.Sprintf("#%d", runID),
		Title:        fmt.Sprintf("Workflow Run #%d", runID),
		Subtitle:     repoFull,
		Badges:       []*pluginv1.LinkCardBadge{{Text: "Action", Tone: "muted", Icon: "play"}},
		Fields:       []*pluginv1.LinkCardField{{Label: t(loc, "links.field_repo", nil), Value: repoFull, Mono: true}},
		FooterText:   "GitHub Actions",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}
	if run, err := p.fetchSingleWorkflowRun(ctx, host, owner, repo, runID); err == nil && run != nil {
		if run.RunNumber > 0 {
			card.End = fmt.Sprintf("#%d", run.RunNumber)
		}
		if title := firstNonEmpty(strings.TrimSpace(run.DisplayTitle), strings.TrimSpace(run.Name)); title != "" {
			card.Title = title
		}
		_, badgeLabel, badgeTone := workflowRunSemanticIconAndBadge(loc, run)
		card.Badges = []*pluginv1.LinkCardBadge{{Text: badgeLabel, Tone: badgeTone, Icon: "play"}}
		actor := workflowRunActor(*run)
		if actor.Login != "" {
			card.Author = &pluginv1.LinkCardAuthor{Name: "@" + actor.Login}
			if actor.AvatarURL != "" {
				if dataURL := p.resolveAvatarForLinkCard(ctx, host, actor.AvatarURL); dataURL != "" {
					card.Author.AvatarDataUrl = dataURL
				}
			}
		}
		fields := []*pluginv1.LinkCardField{}
		if run.HeadBranch != "" {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_branch", nil),
				Value: run.HeadBranch,
				Mono:  true,
			})
		}
		if run.Name != "" {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: "Workflow",
				Value: run.Name,
			})
		}
		if len(fields) > 0 {
			card.Fields = fields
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
		Label:        repoFull,
		End:          fmt.Sprintf("#%d", num),
		Title:        fmt.Sprintf("Pull Request #%d", num),
		Subtitle:     repoFull,
		Badges:       []*pluginv1.LinkCardBadge{{Text: "PR", Tone: "muted", Icon: "git-pull-request"}},
		Fields:       []*pluginv1.LinkCardField{{Label: t(loc, "links.field_repo", nil), Value: repoFull, Mono: true}, {Label: t(loc, "links.field_number", nil), Value: fmt.Sprintf("#%d", num), Mono: true}},
		FooterText:   "GitHub",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	if pr, err := p.fetchPullRequest(ctx, host, owner, repo, num); err == nil && pr != nil {
		populatePRLinkCard(loc, pr, card)
		if card.Author != nil && strings.TrimSpace(pr.User.AvatarURL) != "" {
			if dataURL := p.resolveAvatarForLinkCard(ctx, host, pr.User.AvatarURL); dataURL != "" {
				card.Author.AvatarDataUrl = dataURL
			}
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

func populatePRLinkCard(loc string, pr *ghPullRequest, card *pluginv1.LinkCard) {
	if pr == nil || card == nil {
		return
	}
	if strings.TrimSpace(pr.Title) != "" {
		card.Title = pr.Title
	}
	card.Body = truncateText(pr.Body, 280)
	stateLabel, stateTone, stateIcon := mapPRStateBadge(loc, pr)
	card.Badges = []*pluginv1.LinkCardBadge{
		{Text: stateLabel, Tone: stateTone, Icon: stateIcon},
	}
	if login := strings.TrimSpace(pr.User.Login); login != "" {
		card.Author = &pluginv1.LinkCardAuthor{Name: "@" + login}
	}
	if pr.Additions > 0 || pr.Deletions > 0 {
		card.DiffStats = &pluginv1.LinkCardDiffStats{
			Additions: uint32(max(0, pr.Additions)),
			Deletions: uint32(max(0, pr.Deletions)),
		}
	}
	fields := []*pluginv1.LinkCardField{}
	if pr.Head.Ref != "" || pr.Base.Ref != "" {
		fields = append(fields, &pluginv1.LinkCardField{
			Label: t(loc, "links.field_branch", nil),
			Value: fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref),
			Mono:  true,
		})
	}
	if pr.ChangedFiles > 0 {
		fields = append(fields, &pluginv1.LinkCardField{
			Label: t(loc, "links.field_files", nil),
			Value: strconv.Itoa(pr.ChangedFiles),
			Mono:  true,
		})
	}
	if decision := strings.TrimSpace(pr.ReviewDecision); decision != "" {
		if formatted := formatReviewDecision(loc, decision); formatted != "" {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_review", nil),
				Value: formatted,
			})
		}
	}
	card.Fields = fields
}

func (p *Plugin) buildIssueLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, canonicalHost, owner, repo, repoFull string, num int, canonical, openViewID string) *pluginv1.ResolveLinkCardResponse {
	card := &pluginv1.LinkCard{
		Template:     "reference",
		Label:        repoFull,
		End:          fmt.Sprintf("#%d", num),
		Title:        fmt.Sprintf("Issue #%d", num),
		Subtitle:     repoFull,
		Badges:       []*pluginv1.LinkCardBadge{{Text: "Issue", Tone: "muted", Icon: "circle-dot"}},
		Fields:       []*pluginv1.LinkCardField{{Label: t(loc, "links.field_repo", nil), Value: repoFull, Mono: true}, {Label: t(loc, "links.field_number", nil), Value: fmt.Sprintf("#%d", num), Mono: true}},
		FooterText:   "GitHub",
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
	card.Body = truncateText(issue.Body, 280)
	stateLabel, stateTone, stateIcon := mapIssueStateBadge(loc, issue)
	card.Badges = []*pluginv1.LinkCardBadge{
		{Text: stateLabel, Tone: stateTone, Icon: stateIcon},
	}
	if login := strings.TrimSpace(issue.User.Login); login != "" {
		card.Author = &pluginv1.LinkCardAuthor{Name: "@" + login}
	}
	fields := []*pluginv1.LinkCardField{}
	if issue.Comments > 0 {
		fields = append(fields, &pluginv1.LinkCardField{
			Label: t(loc, "links.field_comments", nil),
			Value: strconv.Itoa(issue.Comments),
			Mono:  true,
		})
	}
	if len(issue.Labels) > 0 {
		labelNames := make([]string, 0, 2)
		for _, lb := range issue.Labels {
			if name := strings.TrimSpace(lb.Name); name != "" {
				labelNames = append(labelNames, name)
				if len(labelNames) >= 2 {
					break
				}
			}
		}
		if len(labelNames) > 0 {
			fields = append(fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_labels", nil),
				Value: strings.Join(labelNames, ", "),
			})
		}
	}
	card.Fields = fields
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
		Label:        repoFull,
		End:          "@" + shortSHA,
		Title:        "Commit " + shortSHA,
		Subtitle:     repoFull,
		Badges:       []*pluginv1.LinkCardBadge{{Text: "Commit", Tone: "muted", Icon: "git-commit-horizontal"}},
		Fields:       []*pluginv1.LinkCardField{{Label: "SHA", Value: shortSHA, Mono: true}},
		FooterText:   "GitHub",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	if c, err := p.fetchCommit(ctx, host, owner, repo, sha); err == nil && c != nil {
		if subject := firstLine(c.Commit.Message); subject != "" {
			card.Title = subject
		}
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
	}

	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card:    card,
	}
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
