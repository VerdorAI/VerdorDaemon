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
	Kind         string // "pr" | "issue" | "commit"
	Number       int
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
		return p.buildPRLinkCard(ctx, host, loc, parsed.Owner, parsed.Repo, repoFull, parsed.Number, parsed.CanonicalURL, parsed.OpenViewID), nil
	case "issue":
		return p.buildIssueLinkCard(ctx, host, loc, parsed.Owner, parsed.Repo, repoFull, parsed.Number, parsed.CanonicalURL, parsed.OpenViewID), nil
	case "commit":
		return p.buildCommitLinkCard(ctx, host, loc, parsed.Owner, parsed.Repo, repoFull, parsed.SHA, parsed.CanonicalURL, parsed.OpenViewID), nil
	default:
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
}

func (p *Plugin) buildPRLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, owner, repo, repoFull string, num int, canonical, openViewID string) *pluginv1.ResolveLinkCardResponse {
	card := &pluginv1.LinkCard{
		Template:     "reference",
		Label:        repoFull,
		End:          fmt.Sprintf("#%d", num),
		Title:        fmt.Sprintf("Pull Request #%d", num),
		Subtitle:     repoFull,
		Badges:       []*pluginv1.LinkCardBadge{{Text: "PR", Tone: "primary", Icon: "git-pull-request"}},
		Fields:       []*pluginv1.LinkCardField{{Label: t(loc, "links.field_repo", nil), Value: repoFull, Mono: true}, {Label: t(loc, "links.field_number", nil), Value: fmt.Sprintf("#%d", num), Mono: true}},
		FooterText:   "GitHub",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	if pr, err := p.fetchPullRequest(ctx, host, owner, repo, num); err == nil && pr != nil {
		if strings.TrimSpace(pr.Title) != "" {
			card.Title = pr.Title
		}
		card.Body = truncateText(pr.Body, 280)
		stateLabel, stateTone := mapPRStateBadge(pr)
		card.Badges = []*pluginv1.LinkCardBadge{
			{Text: stateLabel, Tone: stateTone, Icon: "git-pull-request"},
		}
		card.Fields = []*pluginv1.LinkCardField{
			{Label: t(loc, "links.field_branch", nil), Value: fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref), Mono: true},
			{Label: t(loc, "links.field_author", nil), Value: pr.User.Login},
		}
		if pr.Additions > 0 || pr.Deletions > 0 {
			card.Fields = append(card.Fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_changes", nil),
				Value: fmt.Sprintf("+%d / -%d", pr.Additions, pr.Deletions),
				Mono:  true,
			})
		}
	}

	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card:    card,
	}
}

func (p *Plugin) buildIssueLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, owner, repo, repoFull string, num int, canonical, openViewID string) *pluginv1.ResolveLinkCardResponse {
	card := &pluginv1.LinkCard{
		Template:     "reference",
		Label:        repoFull,
		End:          fmt.Sprintf("#%d", num),
		Title:        fmt.Sprintf("Issue #%d", num),
		Subtitle:     repoFull,
		Badges:       []*pluginv1.LinkCardBadge{{Text: "Issue", Tone: "amber", Icon: "circle-dot"}},
		Fields:       []*pluginv1.LinkCardField{{Label: t(loc, "links.field_repo", nil), Value: repoFull, Mono: true}, {Label: t(loc, "links.field_number", nil), Value: fmt.Sprintf("#%d", num), Mono: true}},
		FooterText:   "GitHub",
		CanonicalUrl: canonical,
		OpenViewId:   openViewID,
		OpenSheet:    true,
	}

	if issue, err := p.fetchIssue(ctx, host, owner, repo, num); err == nil && issue != nil {
		if strings.TrimSpace(issue.Title) != "" {
			card.Title = issue.Title
		}
		card.Body = truncateText(issue.Body, 280)
		stateLabel := "Open"
		stateTone := "primary"
		if strings.EqualFold(issue.State, "closed") {
			stateLabel = "Closed"
			stateTone = "muted"
		}
		card.Badges = []*pluginv1.LinkCardBadge{
			{Text: stateLabel, Tone: stateTone, Icon: "circle-dot"},
		}
		card.Fields = []*pluginv1.LinkCardField{
			{Label: t(loc, "links.field_repo", nil), Value: repoFull, Mono: true},
			{Label: t(loc, "links.field_author", nil), Value: issue.User.Login},
		}
	}

	return &pluginv1.ResolveLinkCardResponse{
		Matched: true,
		Ok:      true,
		Card:    card,
	}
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
		authorName := c.Author.Login
		if authorName == "" {
			authorName = c.Commit.Author.Name
		}
		if authorName != "" {
			card.Fields = append(card.Fields, &pluginv1.LinkCardField{Label: t(loc, "links.field_author", nil), Value: authorName})
		}
		if c.Stats.Additions > 0 || c.Stats.Deletions > 0 {
			card.Fields = append(card.Fields, &pluginv1.LinkCardField{
				Label: t(loc, "links.field_changes", nil),
				Value: fmt.Sprintf("+%d / -%d", c.Stats.Additions, c.Stats.Deletions),
				Mono:  true,
			})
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

func mapPRStateBadge(pr *ghPullRequest) (label, tone string) {
	switch prDisplayState(pr) {
	case "merged":
		return "Merged", "default"
	case "draft":
		return "Draft", "muted"
	case "closed":
		return "Closed", "destructive"
	default:
		return "Open", "primary"
	}
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if idx := strings.IndexAny(s, "\r\n"); idx >= 0 {
		return strings.TrimSpace(s[:idx])
	}
	return s
}
