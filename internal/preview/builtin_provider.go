package preview

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
)

const builtinEnrichTimeout = 2 * time.Second

var (
	githubOwnerRepoPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	digitsOnlyPattern      = regexp.MustCompile(`^[1-9][0-9]*$`)
)

// BuiltinEnricher optionally enriches a built-in entity URL (e.g. GitHub PR/Issue)
// with live page metadata fetched through WebPreviewService.
type BuiltinEnricher func(ctx context.Context, canonicalURL string) (*corev1.LinkCard, bool)

// BuiltinProvider resolves high-value built-in entities (GitHub PR/Issue, internal Verdor/Zephyr
// session & artifact references) into structured LinkCards without requiring third-party plugins.
type BuiltinProvider struct {
	enrich BuiltinEnricher
}

// NewBuiltinProvider creates a BuiltinProvider with an optional web metadata enricher.
func NewBuiltinProvider(enrich BuiltinEnricher) *BuiltinProvider {
	return &BuiltinProvider{enrich: enrich}
}

// Resolve attempts to match and resolve rawURL using built-in entity rules.
// The second return value reports whether rawURL matched a built-in entity pattern.
func (p *BuiltinProvider) Resolve(ctx context.Context, rawURL string) (*corev1.PreviewLinkResponse, bool) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" || len(rawURL) > MaxPreviewURLLength {
		return nil, false
	}

	u, err := url.Parse(rawURL)
	if err != nil || u.User != nil {
		return nil, false
	}

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "verdor", "zephyr":
		return p.resolveInternalRef(u, rawURL)
	case "http", "https":
		return p.resolveGitHubRef(ctx, u)
	default:
		return nil, false
	}
}

func (p *BuiltinProvider) resolveInternalRef(u *url.URL, rawURL string) (*corev1.PreviewLinkResponse, bool) {
	kind := strings.ToLower(strings.TrimSpace(u.Host))
	id := strings.Trim(strings.TrimSpace(u.Path), "/")
	if id == "" || strings.ContainsAny(id, "\r\n\x00") {
		return nil, false
	}

	shortID := shortReferenceID(id)
	switch kind {
	case "session":
		card := &corev1.LinkCard{
			Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE,
			Label:    "Verdor Session",
			End:      shortID,
			Title:    "Session " + shortID,
			Subtitle: "Internal workspace session reference",
			Badges: []*corev1.LinkCardBadge{
				{
					Text: "Session",
					Tone: corev1.LinkCardTone_LINK_CARD_TONE_PRIMARY,
					Icon: "message-square",
				},
			},
			Fields: []*corev1.LinkCardField{
				{Label: "Session ID", Value: id, Mono: true},
				{Label: "Scheme", Value: strings.ToLower(u.Scheme), Mono: true},
			},
			FooterText:   "Verdor",
			CanonicalUrl: rawURL,
		}
		SanitizeLinkCard(card)
		return &corev1.PreviewLinkResponse{
			Ok:     true,
			Source: corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN,
			Card:   card,
		}, true

	case "artifact":
		card := &corev1.LinkCard{
			Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY,
			Label:    "Verdor Artifact",
			End:      shortID,
			Title:    "Artifact " + shortID,
			Subtitle: "Internal artifact reference",
			Badges: []*corev1.LinkCardBadge{
				{
					Text: "Artifact",
					Tone: corev1.LinkCardTone_LINK_CARD_TONE_DEFAULT,
					Icon: "file-text",
				},
			},
			Fields: []*corev1.LinkCardField{
				{Label: "Artifact ID", Value: id, Mono: true},
				{Label: "Scheme", Value: strings.ToLower(u.Scheme), Mono: true},
			},
			FooterText:   "Verdor",
			CanonicalUrl: rawURL,
		}
		SanitizeLinkCard(card)
		return &corev1.PreviewLinkResponse{
			Ok:     true,
			Source: corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN,
			Card:   card,
		}, true

	default:
		return nil, false
	}
}

func (p *BuiltinProvider) resolveGitHubRef(ctx context.Context, u *url.URL) (*corev1.PreviewLinkResponse, bool) {
	port := u.Port()
	scheme := strings.ToLower(u.Scheme)
	if port != "" && !((scheme == "https" && port == "443") || (scheme == "http" && port == "80")) {
		return nil, false
	}

	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host != "github.com" && host != "www.github.com" {
		return nil, false
	}

	segments := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(segments) < 4 {
		return nil, false
	}
	owner, repo, kind, number := segments[0], segments[1], segments[2], segments[3]
	if !githubOwnerRepoPattern.MatchString(owner) || !githubOwnerRepoPattern.MatchString(repo) {
		return nil, false
	}
	if kind != "pull" && kind != "issues" {
		return nil, false
	}
	if !digitsOnlyPattern.MatchString(number) {
		return nil, false
	}

	repoFull := owner + "/" + repo
	canonicalURL := fmt.Sprintf("https://github.com/%s/%s/%s/%s", owner, repo, kind, number)

	isPR := kind == "pull"
	badgeText := "Issue"
	badgeTone := corev1.LinkCardTone_LINK_CARD_TONE_AMBER
	badgeIcon := "circle-dot"
	defaultTitle := fmt.Sprintf("Issue #%s", number)
	if isPR {
		badgeText = "Pull Request"
		badgeTone = corev1.LinkCardTone_LINK_CARD_TONE_PRIMARY
		badgeIcon = "git-pull-request"
		defaultTitle = fmt.Sprintf("Pull Request #%s", number)
	}

	card := &corev1.LinkCard{
		Template: corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE,
		Label:    repoFull,
		End:      "#" + number,
		Title:    defaultTitle,
		Subtitle: repoFull,
		Badges: []*corev1.LinkCardBadge{
			{
				Text: badgeText,
				Tone: badgeTone,
				Icon: badgeIcon,
			},
		},
		Fields: []*corev1.LinkCardField{
			{Label: "Repository", Value: repoFull, Mono: true},
			{Label: "Reference", Value: "#" + number, Mono: true},
		},
		FooterText:   "GitHub",
		CanonicalUrl: canonicalURL,
	}

	// Best-effort metadata enrichment; offline or failed fetches keep the structured fallback intact.
	if p.enrich != nil && ctx.Err() == nil {
		enrichCtx, cancel := context.WithTimeout(ctx, builtinEnrichTimeout)
		enriched, ok := p.enrich(enrichCtx, canonicalURL)
		cancel()
		if ok && enriched != nil {
			if enriched.GetTitle() != "" {
				card.Title = cleanGitHubTitle(enriched.GetTitle(), repoFull, number)
			}
			if enriched.GetBody() != "" {
				card.Body = enriched.GetBody()
			}
			if enriched.GetFooterIconDataUrl() != "" {
				card.FooterIconDataUrl = enriched.GetFooterIconDataUrl()
			}
		}
	}

	SanitizeLinkCard(card)
	return &corev1.PreviewLinkResponse{
		Ok:     true,
		Source: corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_BUILTIN,
		Card:   card,
	}, true
}

func shortReferenceID(id string) string {
	runes := []rune(id)
	if len(runes) <= 12 {
		return id
	}
	return string(runes[:12])
}

// cleanGitHubTitle trims GitHub's boilerplate " · Pull Request #N · owner/repo" suffix when present.
func cleanGitHubTitle(rawTitle, repoFull, number string) string {
	cleaned := strings.TrimSpace(rawTitle)
	for _, suffix := range []string{
		fmt.Sprintf(" · Pull Request #%s · %s", number, repoFull),
		fmt.Sprintf(" · Issue #%s · %s", number, repoFull),
		fmt.Sprintf(" - %s", repoFull),
	} {
		if strings.HasSuffix(cleaned, suffix) {
			trimmed := strings.TrimSpace(strings.TrimSuffix(cleaned, suffix))
			if trimmed != "" {
				return trimmed
			}
		}
	}
	return cleaned
}
