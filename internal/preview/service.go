package preview

import (
	"context"
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/rpcerr"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出插件扩展点、编排服务与卡片清洗契约
// ==============================

// PluginLinkCardResolver 为插件运行时提供扩展入口，使其能在内置实体与公开网页 OG
// 之前优先将声明式 URL 模式解析为 [corev1.LinkCard]。
type PluginLinkCardResolver interface {
	// ResolveLinkCard 尝试按插件规则解析 req；matched 为 false 时控制权将回落至后续内置或网页提供方。
	ResolveLinkCard(ctx context.Context, req *corev1.PreviewLinkRequest) (resp *corev1.PreviewLinkResponse, matched bool, err error)
}

// ServiceOption 用于配置统一链接预览编排服务 [Service]。
type ServiceOption func(*Service)

// WithPluginResolver 注册优先于内置实体和网页 OG 执行的 [PluginLinkCardResolver]。
func WithPluginResolver(resolver PluginLinkCardResolver) ServiceOption {
	return func(s *Service) {
		s.pluginResolver = resolver
	}
}

// WithWebPreviewService 覆盖 [Service] 内部使用的 [WebPreviewService] 实例。
func WithWebPreviewService(web *WebPreviewService) ServiceOption {
	return func(s *Service) {
		s.web = web
	}
}

// WithBuiltinProvider 覆盖 [Service] 内部使用的 [BuiltinProvider] 实例。
func WithBuiltinProvider(provider *BuiltinProvider) ServiceOption {
	return func(s *Service) {
		s.builtin = provider
	}
}

// WithBuiltinWebEnrichment 启用或禁用内置 GitHub 链接的实时网页元数据补充能力。
func WithBuiltinWebEnrichment(enabled bool) ServiceOption {
	return func(s *Service) {
		s.enableBuiltinEnrich = enabled
	}
}

// WithCookieProvider 为默认构造的 [WebPreviewService] 与 [CardImageProxy] 注入受控内部浏览器 Cookie 提供者。
func WithCookieProvider(provider InternalCookieProvider) ServiceOption {
	return func(s *Service) {
		s.cookieProvider = provider
	}
}

// WithNetworkProxy 为链接预览编排服务注入全链路网络代理中枢（ProfileApp + 双路径 SSRF 防护，design/0089 §5.2）。
func WithNetworkProxy(mgr *netproxy.Manager) ServiceOption {
	return func(s *Service) {
		s.proxyMgr = mgr
	}
}

// Service 编排插件解析器、内置实体提供方与公开网页 OG 抓取服务，提供统一且安全的链接预览入口。
type Service struct {
	pluginResolver      PluginLinkCardResolver // 可选的插件级链接卡片解析钩子
	builtin             *BuiltinProvider       // 内置实体解析器（GitHub PR/Issue 与内部引用）
	web                 *WebPreviewService     // 具备 SSRF 防护的网页 OG 抓取服务
	cookieProvider      InternalCookieProvider // 可选的受控内置浏览器精确域名 Cookie 提供者
	proxyMgr            *netproxy.Manager      // 可选全链路网络代理中枢（ProfileApp）
	pluginTimeout       time.Duration          // 插件解析单次调用超时上限（默认 3 秒）
	enableBuiltinEnrich bool                   // 是否允许内置 GitHub 卡片联网补充标题与摘要
}

// NewService 创建启用完整生产级 SSRF 默认防护的链接预览 [Service]。
func NewService(opts ...ServiceOption) *Service {
	s := &Service{
		pluginTimeout:       defaultPluginTimeout,
		enableBuiltinEnrich: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.web == nil {
		var webOpts []WebPreviewOption
		if s.cookieProvider != nil {
			webOpts = append(webOpts, WithInternalCookieProvider(s.cookieProvider))
		}
		if s.proxyMgr != nil {
			webOpts = append(webOpts, WithWebNetworkProxy(s.proxyMgr))
		}
		s.web = NewWebPreviewService(webOpts...)
	} else if s.proxyMgr != nil {
		s.web.SetNetworkProxy(s.proxyMgr)
	}
	if s.builtin == nil {
		var enrich BuiltinEnricher
		if s.enableBuiltinEnrich {
			webSvc := s.web
			enrich = func(ctx context.Context, canonicalURL string) (*corev1.LinkCard, bool) {
				resp := webSvc.Preview(ctx, canonicalURL)
				if resp == nil || !resp.GetOk() || resp.GetCard() == nil {
					return nil, false
				}
				return resp.GetCard(), true
			}
		}
		s.builtin = NewBuiltinProvider(enrich)
		if s.web != nil {
			s.builtin.SetImageProxy(s.web.imageProxy)
		}
	}
	return s
}

// PreviewLink 按「已启用插件 -> 内置实体 -> 公开网页 OG」的固定顺序解析目标 URL。
//
// 当请求为空、URL 为空或超长时，返回 Ok=false 并携带清洗后原因的响应而非抛出 gRPC 错误；
// 当 AllowWebPreview 显式为 false 时仅跳过公开网页 OG 抓取与外部联网补充，不影响插件与内置实体解析；
// 所有返回路径均经过 [SanitizeResponse] 清洗。
func (s *Service) PreviewLink(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, error) {
	if req == nil {
		return sanitizedInvalid("preview request is empty"), nil
	}
	rawURL := strings.TrimSpace(req.GetUrl())
	if rawURL == "" {
		return sanitizedInvalid("url is empty"), nil
	}
	if len(rawURL) > MaxPreviewURLLength {
		return sanitizedInvalid(ErrURLTooLong.Error()), nil
	}
	allowWebPreview := req.AllowWebPreview == nil || req.GetAllowWebPreview()
	lowerURL := strings.ToLower(rawURL)
	isHTTPURL := strings.HasPrefix(lowerURL, "http://") || strings.HasPrefix(lowerURL, "https://")

	// 1. 插件解析器优先介入（按 design/0015 与 spec/0005 强制 3 秒超时）。
	// 当公网预览总开关显式关闭时，对 http(s):// 跳过外部插件调用，防止已获网络权限的插件通过宿主回调发起公网 HTTP 请求（B01）。
	if s.pluginResolver != nil && (allowWebPreview || !isHTTPURL) {
		pluginCtx, cancel := context.WithTimeout(ctx, s.pluginTimeout)
		pluginResp, matched, err := s.pluginResolver.ResolveLinkCard(pluginCtx, req)
		cancel()
		if matched {
			if err != nil {
				resp := &corev1.PreviewLinkResponse{
					Ok:            false,
					Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN,
					FailureReason: err.Error(),
				}
				if pluginResp != nil {
					resp.PluginId = pluginResp.GetPluginId()
					resp.ErrorReason = pluginResp.GetErrorReason()
					resp.ErrorMetadata = pluginResp.GetErrorMetadata()
				}
				if resp.ErrorReason == "" {
					if reason, meta := rpcerr.ExtractErrorReason(err); reason != "" {
						resp.ErrorReason = string(reason)
						if len(resp.ErrorMetadata) == 0 && len(meta) > 0 {
							resp.ErrorMetadata = meta
						}
					}
				}
				SanitizeResponse(resp)
				return resp, nil
			}
			if pluginResp == nil {
				resp := &corev1.PreviewLinkResponse{
					Ok:            false,
					Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN,
					FailureReason: "plugin returned empty response",
				}
				SanitizeResponse(resp)
				return resp, nil
			}
			out := clonePreviewResponse(pluginResp)
			out.Source = corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_PLUGIN
			if out.GetOk() && out.GetCard() == nil {
				out.Ok = false
				if out.FailureReason == "" {
					out.FailureReason = "plugin returned ok without card"
				}
			}
			if out.GetOk() && out.GetCard() != nil && allowWebPreview && s.web != nil {
				proxyAuthorAvatarIfRemote(ctx, out.GetCard().GetAuthor(), s.web.imageProxy)
			}
			SanitizeResponse(out)
			return out, nil
		}
	}

	// 2. 内置高价值实体提供方（GitHub PR/Issue 与内部 verdor:// 引用）。
	if s.builtin != nil {
		if builtinResp, matched := s.builtin.ResolveWithWebEnrich(ctx, rawURL, allowWebPreview); matched {
			SanitizeResponse(builtinResp)
			return builtinResp, nil
		}
	}

	// 3. 公网链接自动预览总开关关闭时，跳过公网 Web OG 抓取并返回明确禁用原因。
	if !allowWebPreview {
		return webFailure("web link preview is disabled by user preference"), nil
	}

	// 4. 受严格 SSRF 与图片代理保护的公开网页 OG 预览。
	if s.web == nil {
		return webFailure("web preview service unavailable"), nil
	}
	resp := s.web.Preview(ctx, rawURL)
	SanitizeResponse(resp)
	return resp, nil
}

// SetNetworkProxy 动态注入或更新链接预览服务与图片代理使用的全链路网络代理中枢（ProfileApp + 双路径 SSRF）。
func (s *Service) SetNetworkProxy(mgr *netproxy.Manager) {
	if s == nil {
		return
	}
	s.proxyMgr = mgr
	if s.web != nil {
		s.web.SetNetworkProxy(mgr)
	}
}

// InvalidateAuthCache 立即清除受内部浏览器 Cookie 授权影响的网页与图片缓存条目。
func (s *Service) InvalidateAuthCache() {
	if s != nil && s.web != nil {
		s.web.InvalidateAuthCache()
	}
}

// SanitizeResponse 对 [corev1.PreviewLinkResponse] 中的插件 ID、失败原因及嵌套卡片执行安全清洗与截断。
func SanitizeResponse(resp *corev1.PreviewLinkResponse) {
	if resp == nil {
		return
	}
	resp.PluginId = utility.RunePrefix(strings.TrimSpace(resp.PluginId), maxPluginIDRunes)
	resp.FailureReason = utility.RunePrefix(strings.TrimSpace(resp.FailureReason), maxFailureReasonRunes)
	resp.ErrorReason = strings.TrimSpace(resp.ErrorReason)
	if len(resp.ErrorMetadata) > 0 {
		resp.ErrorMetadata = redact.SanitizeErrorMetadata(resp.ErrorMetadata)
	}
	if resp.Card != nil {
		SanitizeLinkCard(resp.Card)
	}
}

// SanitizeLinkCard 强制执行 design/0015 规定的字段上限、按 UTF-8 rune 安全截断以及图片 URL 安全校验。
//
// 未知模板值回退为 LINK_CARD_TEMPLATE_SUMMARY，非安全 PNG/JPEG/WebP base64 data URL 会被剥离；
// 若媒体类模板（MEDIA_BANNER / MEDIA_ROW）在剥离后无有效图片，则自动降级为 SUMMARY 模板。
func SanitizeLinkCard(card *corev1.LinkCard) {
	if card == nil {
		return
	}

	switch card.Template {
	case corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_GRID,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS:
	default:
		card.Template = corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY
	}

	card.Label = utility.RunePrefix(collapseWhitespace(card.Label), maxCardLabelRunes)
	card.End = utility.RunePrefix(collapseWhitespace(card.End), maxCardEndRunes)
	card.Title = utility.RunePrefix(collapseWhitespace(card.Title), maxCardTitleRunes)
	card.Subtitle = utility.RunePrefix(collapseWhitespace(card.Subtitle), maxCardSubtitleRunes)
	card.Body = utility.RunePrefix(collapseWhitespace(card.Body), maxCardBodyRunes)
	card.FooterText = utility.RunePrefix(collapseWhitespace(card.FooterText), maxCardFooterTextRunes)
	card.CanonicalUrl = utility.RunePrefix(strings.TrimSpace(card.CanonicalUrl), MaxPreviewURLLength)

	if len(card.Badges) > 0 {
		cleanBadges := make([]*corev1.LinkCardBadge, 0, min(len(card.Badges), maxCardBadges))
		for _, b := range card.Badges {
			if b == nil {
				continue
			}
			b.Text = utility.RunePrefix(collapseWhitespace(b.Text), maxCardBadgeTextRunes)
			b.Icon = utility.RunePrefix(strings.TrimSpace(b.Icon), maxCardBadgeIconRunes)
			switch b.Tone {
			case corev1.LinkCardTone_LINK_CARD_TONE_DEFAULT,
				corev1.LinkCardTone_LINK_CARD_TONE_PRIMARY,
				corev1.LinkCardTone_LINK_CARD_TONE_MUTED,
				corev1.LinkCardTone_LINK_CARD_TONE_DESTRUCTIVE,
				corev1.LinkCardTone_LINK_CARD_TONE_AMBER:
			default:
				b.Tone = corev1.LinkCardTone_LINK_CARD_TONE_DEFAULT
			}
			cleanBadges = append(cleanBadges, b)
			if len(cleanBadges) >= maxCardBadges {
				break
			}
		}
		card.Badges = cleanBadges
	}

	if len(card.Fields) > 0 {
		cleanFields := make([]*corev1.LinkCardField, 0, min(len(card.Fields), maxCardFields))
		for _, f := range card.Fields {
			if f == nil {
				continue
			}
			f.Label = utility.RunePrefix(collapseWhitespace(f.Label), maxCardFieldLabelRunes)
			f.Value = utility.RunePrefix(collapseWhitespace(f.Value), maxCardFieldValueRunes)
			cleanFields = append(cleanFields, f)
			if len(cleanFields) >= maxCardFields {
				break
			}
		}
		card.Fields = cleanFields
	}

	if card.MediaDataUrl != "" && !isAllowedImageDataURL(card.MediaDataUrl) {
		card.MediaDataUrl = ""
		card.MediaWidth = 0
		card.MediaHeight = 0
	}
	if card.FooterIconDataUrl != "" && !isAllowedImageDataURL(card.FooterIconDataUrl) {
		card.FooterIconDataUrl = ""
	}
	if card.Author != nil {
		card.Author.Name = utility.RunePrefix(collapseWhitespace(card.Author.Name), maxCardLabelRunes)
		card.Author.AvatarDataUrl = strings.TrimSpace(card.Author.AvatarDataUrl)
		if card.Author.AvatarDataUrl != "" && !isAllowedImageDataURL(card.Author.AvatarDataUrl) {
			card.Author.AvatarDataUrl = ""
		}
		if card.Author.Name == "" && card.Author.AvatarDataUrl == "" {
			card.Author = nil
		}
	}
	if card.CanvasSlot != nil {
		sanitizeCanvasSlot(card.CanvasSlot)
		if card.CanvasSlot.SduiViewJson == "" &&
			card.CanvasSlot.IframePath == "" &&
			card.CanvasSlot.FallbackSummary == "" {
			card.CanvasSlot = nil
		}
	}
	if card.MediaDataUrl == "" &&
		(card.Template == corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER ||
			card.Template == corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW) {
		card.Template = corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY
	}
	if card.Template == corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_CUSTOM_CANVAS && card.CanvasSlot == nil {
		card.Template = corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY
	}
}

// ==============================
// 私有卡片裁剪阈值与响应构建辅助
// ==============================

// 链接卡片与插件解析超时及文本截断上限常量。
const (
	defaultPluginTimeout   = 3 * time.Second // 插件 LinkCard 解析默认超时时间
	maxCardLabelRunes      = 60              // 卡片顶部来源标签及作者名最大 rune 数
	maxCardEndRunes        = 40              // 卡片顶部右侧短标记最大 rune 数
	maxCardTitleRunes      = 200             // 卡片标题最大 rune 数
	maxCardSubtitleRunes   = 300             // 卡片副标题最大 rune 数
	maxCardBodyRunes       = 400             // 卡片正文摘要最大 rune 数
	maxCardFooterTextRunes = 80              // 卡片页脚文字最大 rune 数
	maxCardBadges          = 4               // 卡片最多保留的徽章数量
	maxCardFields          = 4               // 卡片最多保留的结构化字段数量
	maxCardBadgeTextRunes  = 40              // 单个徽章文本最大 rune 数
	maxCardBadgeIconRunes  = 40              // 单个徽章图标标识最大 rune 数
	maxCardFieldLabelRunes = 40              // 单个字段标签最大 rune 数
	maxCardFieldValueRunes = 120             // 单个字段值最大 rune 数
	maxFailureReasonRunes  = 300             // 预览失败原因文本最大 rune 数
	maxPluginIDRunes       = 128             // 插件标识符最大 rune 数
	minCanvasHeightPx      = 120             // custom-canvas 槽位最小高度（像素）
	maxCanvasHeightPx      = 420             // custom-canvas 槽位最大高度（像素）
	defaultCanvasHeightPx  = 280             // custom-canvas 槽位缺省高度（像素）
	maxCanvasSduiJSONBytes = 32 << 10        // custom-canvas SDUI JSON 最大字节数（32 KiB）
)

var canvasSchemePrefixPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*:`)

func proxyAuthorAvatarIfRemote(ctx context.Context, author *corev1.LinkCardAuthor, proxy *CardImageProxy) {
	if author == nil || proxy == nil || ctx.Err() != nil {
		return
	}
	avatar := strings.TrimSpace(author.GetAvatarDataUrl())
	if avatar == "" || isAllowedImageDataURL(avatar) {
		return
	}
	lower := strings.ToLower(avatar)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		author.AvatarDataUrl = ""
		return
	}
	if img, err := proxy.Fetch(ctx, avatar); err == nil && img.DataURL != "" {
		author.AvatarDataUrl = img.DataURL
	} else {
		author.AvatarDataUrl = ""
	}
}

func sanitizeCanvasSlot(slot *corev1.LinkCardCanvasSlot) {
	if slot == nil {
		return
	}
	switch {
	case slot.MaxHeightPx == 0:
		slot.MaxHeightPx = defaultCanvasHeightPx
	case slot.MaxHeightPx < minCanvasHeightPx:
		slot.MaxHeightPx = minCanvasHeightPx
	case slot.MaxHeightPx > maxCanvasHeightPx:
		slot.MaxHeightPx = maxCanvasHeightPx
	}

	slot.IframePath = sanitizeCanvasIframePath(slot.IframePath)

	sdui := strings.TrimSpace(slot.SduiViewJson)
	if sdui == "" || len(sdui) > maxCanvasSduiJSONBytes || (sdui[0] != '{' && sdui[0] != '[') || !json.Valid([]byte(sdui)) {
		slot.SduiViewJson = ""
	} else {
		slot.SduiViewJson = sdui
	}

	slot.FallbackSummary = utility.RunePrefix(collapseWhitespace(slot.FallbackSummary), maxCardBodyRunes)
}

func sanitizeCanvasIframePath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if !isSafeCanvasRelativePath(trimmed) {
		return ""
	}
	unescaped, err := url.PathUnescape(trimmed)
	if err != nil || !isSafeCanvasRelativePath(unescaped) {
		return ""
	}
	return trimmed
}

func isSafeCanvasRelativePath(path string) bool {
	if path == "" {
		return false
	}
	for _, r := range path {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	if strings.Contains(path, "\\") || strings.Contains(path, "..") {
		return false
	}
	if strings.HasPrefix(path, "/") || canvasSchemePrefixPattern.MatchString(path) {
		return false
	}
	return true
}

func sanitizedInvalid(reason string) *corev1.PreviewLinkResponse {
	resp := &corev1.PreviewLinkResponse{
		Ok:            false,
		Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_UNSPECIFIED,
		FailureReason: reason,
	}
	SanitizeResponse(resp)
	return resp
}
