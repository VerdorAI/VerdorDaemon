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
// link.card@v1 GitHub 链接卡片解析与降级
// ==============================

var (
	ghOwnerRepoRe = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	ghDigitsRe    = regexp.MustCompile(`^[1-9][0-9]*$`)
	ghCommitSHARe = regexp.MustCompile(`^[0-9a-fA-F]{7,40}$`)
)

// ResolveLinkCard 匹配 `github.com/{owner}/{repo}/(pull|issues)/{number}` 与 `commit/{sha}`，
// 优先经 `host.http@v1` 拉取实时标题、状态、作者与变更统计；超时、限流或私有仓无令牌时优雅降级为结构化卡片。
func (p *Plugin) ResolveLinkCard(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.ResolveLinkCardRequest) (*pluginv1.ResolveLinkCardResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	rawURL := strings.TrimSpace(req.GetUrl())
	u, err := url.Parse(rawURL)
	if err != nil || u.User != nil {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
	hostName := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if hostName != "github.com" && hostName != "www.github.com" {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
	if port := u.Port(); port != "" && !((scheme == "https" && port == "443") || (scheme == "http" && port == "80")) {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}

	segs := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(segs) < 4 {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
	owner, repo, kind, ref := segs[0], segs[1], strings.ToLower(segs[2]), segs[3]
	if !ghOwnerRepoRe.MatchString(owner) || !ghOwnerRepoRe.MatchString(repo) {
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}

	repoFull := owner + "/" + repo
	switch kind {
	case "pull":
		if !ghDigitsRe.MatchString(ref) {
			return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
		}
		num, _ := strconv.Atoi(ref)
		canonical := fmt.Sprintf("https://github.com/%s/%s/pull/%d", owner, repo, num)
		return p.buildPRLinkCard(ctx, host, loc, owner, repo, repoFull, num, canonical), nil

	case "issues":
		if !ghDigitsRe.MatchString(ref) {
			return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
		}
		num, _ := strconv.Atoi(ref)
		canonical := fmt.Sprintf("https://github.com/%s/%s/issues/%d", owner, repo, num)
		return p.buildIssueLinkCard(ctx, host, loc, owner, repo, repoFull, num, canonical), nil

	case "commit":
		if !ghCommitSHARe.MatchString(ref) {
			return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
		}
		canonical := fmt.Sprintf("https://github.com/%s/%s/commit/%s", owner, repo, ref)
		return p.buildCommitLinkCard(ctx, host, loc, owner, repo, repoFull, ref, canonical), nil

	default:
		return &pluginv1.ResolveLinkCardResponse{Matched: false}, nil
	}
}

func (p *Plugin) buildPRLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, owner, repo, repoFull string, num int, canonical string) *pluginv1.ResolveLinkCardResponse {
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

func (p *Plugin) buildIssueLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, owner, repo, repoFull string, num int, canonical string) *pluginv1.ResolveLinkCardResponse {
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

func (p *Plugin) buildCommitLinkCard(ctx context.Context, host *pluginsdk.HostClient, loc, owner, repo, repoFull, sha, canonical string) *pluginv1.ResolveLinkCardResponse {
	shortSHA := sha
	if len(shortSHA) > 7 {
		shortSHA = shortSHA[:7]
	}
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
	}

	if c, err := p.fetchCommit(ctx, host, owner, repo, sha); err == nil && c != nil {
		subject := firstLine(c.Commit.Message)
		if subject != "" {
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
