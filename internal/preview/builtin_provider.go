package preview

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出内置实体解析器与补充回调
// ==============================

// BuiltinEnricher 为内置高价值实体 URL（如 GitHub PR/Issue）提供可选的实时网页元数据补充能力。
// 当外部抓取成功且返回有效卡片时返回 (card, true)；否则调用方回退保留内置结构化卡片。
type BuiltinEnricher func(ctx context.Context, canonicalURL string) (*corev1.LinkCard, bool)

// BuiltinProvider 无需第三方插件即可将高价值内置实体（GitHub PR/Issue 与内部 verdor://
// 会话/产物引用）解析为结构化 [corev1.LinkCard]。
type BuiltinProvider struct {
	enrich     BuiltinEnricher // 可选的网页元数据补充回调（受 2 秒超时保护）
	imageProxy *CardImageProxy // 可选的图片隔离代理，用于将补充头像转码为安全 data: URL
}

// NewBuiltinProvider 创建一个 [BuiltinProvider] 实例；enrich 允许为 nil（离线降级模式）。
func NewBuiltinProvider(enrich BuiltinEnricher) *BuiltinProvider {
	return &BuiltinProvider{enrich: enrich}
}

// SetImageProxy 为 [BuiltinProvider] 注入用于头像转码的 [CardImageProxy]。
func (p *BuiltinProvider) SetImageProxy(proxy *CardImageProxy) {
	p.imageProxy = proxy
}

// Resolve 尝试使用内置实体规则匹配并解析 rawURL；第二个返回值指示 rawURL 是否命中内置模式。
//
// 当前支持的模式包括：`verdor://session/<id>`、`verdor://artifact/<id>`
// 以及标准端口上的 `github.com/<owner>/<repo>/pull|issues/<num>`。
func (p *BuiltinProvider) Resolve(ctx context.Context, rawURL string) (*corev1.PreviewLinkResponse, bool) {
	return p.ResolveWithWebEnrich(ctx, rawURL, true)
}

// ResolveWithWebEnrich 按内置实体规则解析 rawURL，并由 allowWeb 控制是否允许执行在线网页元数据补充。
func (p *BuiltinProvider) ResolveWithWebEnrich(ctx context.Context, rawURL string, allowWeb bool) (*corev1.PreviewLinkResponse, bool) {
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
	case "verdor":
		return p.resolveInternalRef(u, rawURL)
	case "http", "https":
		return p.resolveGitHubRef(ctx, u, allowWeb)
	default:
		return nil, false
	}
}

// ==============================
// 私有实体匹配规则与标题清洗辅助
// ==============================

const builtinEnrichTimeout = 2 * time.Second

var (
	githubOwnerRepoPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	digitsOnlyPattern      = regexp.MustCompile(`^[1-9][0-9]*$`)
)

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

func (p *BuiltinProvider) resolveGitHubRef(ctx context.Context, u *url.URL, allowWeb bool) (*corev1.PreviewLinkResponse, bool) {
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

	// 尽最大努力补充实时网页元数据；关闭公网预览开关、离线或请求失败时保持结构化回退卡片完整可用。
	if allowWeb && p.enrich != nil && ctx.Err() == nil {
		enrichCtx, cancel := context.WithTimeout(ctx, builtinEnrichTimeout)
		enriched, ok := p.enrich(enrichCtx, canonicalURL)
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
			if author := enriched.GetAuthor(); author != nil {
				copied := &corev1.LinkCardAuthor{
					Name:          author.GetName(),
					AvatarDataUrl: author.GetAvatarDataUrl(),
				}
				proxyAuthorAvatarIfRemote(enrichCtx, copied, p.imageProxy)
				card.Author = copied
			}
			if stats := enriched.GetDiffStats(); stats != nil {
				card.DiffStats = &corev1.LinkCardDiffStats{
					Additions: stats.GetAdditions(),
					Deletions: stats.GetDeletions(),
				}
			}
		}
		cancel()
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

// cleanGitHubTitle 去除 GitHub 网页标题末尾常见的 " · Pull Request #N · owner/repo" 样板后缀。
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
