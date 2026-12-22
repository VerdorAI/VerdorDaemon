package preview

import (
	"context"
	"net/url"
	"strings"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
)

// ==============================
// 导出内置实体解析器与补充回调
// ==============================

// BuiltinEnricher 为内置实体 URL 提供可选的实时网页元数据补充能力（保留类型以兼容既有构造函数签名）。
type BuiltinEnricher func(ctx context.Context, canonicalURL string) (*corev1.LinkCard, bool)

// BuiltinProvider 将幽篁内部协议实体（`verdor://session/<id>` 与 `verdor://artifact/<id>`）
// 解析为结构化 [corev1.LinkCard]。
//
// 外部平台链接（如 GitHub PR/Issue）不再硬编码于本解析器中，统一交由对应插件（如内置 `verdor-github`）按需提供（design/0078）。
type BuiltinProvider struct {
	enrich     BuiltinEnricher // 保留可选扩展回调
	imageProxy *CardImageProxy // 保留可选图片代理引用
}

// NewBuiltinProvider 创建一个 [BuiltinProvider] 实例；enrich 允许为 nil（离线降级模式）。
func NewBuiltinProvider(enrich BuiltinEnricher) *BuiltinProvider {
	return &BuiltinProvider{enrich: enrich}
}

// SetImageProxy 为 [BuiltinProvider] 注入用于头像转码的 [CardImageProxy]。
func (p *BuiltinProvider) SetImageProxy(proxy *CardImageProxy) {
	p.imageProxy = proxy
}

// Resolve 尝试使用内置内部协议规则匹配并解析 rawURL；第二个返回值指示 rawURL 是否命中内置模式。
//
// 当前支持的模式为：`verdor://session/<id>` 与 `verdor://artifact/<id>`。
func (p *BuiltinProvider) Resolve(ctx context.Context, rawURL string) (*corev1.PreviewLinkResponse, bool) {
	return p.ResolveWithWebEnrich(ctx, rawURL, true)
}

// ResolveWithWebEnrich 按内置内部协议规则解析 rawURL。
func (p *BuiltinProvider) ResolveWithWebEnrich(_ context.Context, rawURL string, _ bool) (*corev1.PreviewLinkResponse, bool) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" || len(rawURL) > MaxPreviewURLLength {
		return nil, false
	}

	u, err := url.Parse(rawURL)
	if err != nil || u.User != nil {
		return nil, false
	}

	if strings.EqualFold(u.Scheme, "verdor") {
		return p.resolveInternalRef(u, rawURL)
	}
	return nil, false
}

// ==============================
// 私有内部协议实体解析辅助
// ==============================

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

func shortReferenceID(id string) string {
	runes := []rune(id)
	if len(runes) <= 12 {
		return id
	}
	return string(runes[:12])
}
