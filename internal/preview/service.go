package preview

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "github.com/zephyr-agentic/ZephyrDaemon/gen/zephyr/core/v1"
	"google.golang.org/protobuf/proto"
)

const (
	defaultWebTimeout        = 5 * time.Second
	defaultPluginTimeout     = 3 * time.Second
	maxWebRawBytes           = 262144 // 256 KiB raw HTTP response cap
	maxWebDecompressedBytes  = 524288 // 512 KiB decompressed HTML cap
	maxWebRedirects          = 3
	defaultWebCacheCap       = 200
	defaultWebSuccessTTL     = 30 * time.Minute
	defaultWebFailureTTL     = 5 * time.Minute
	defaultMaxConcurrency    = 4
	minBannerWidth           = 320
	minBannerAspectRatio     = 1.45
	maxCardLabelRunes        = 60
	maxCardEndRunes          = 40
	maxCardTitleRunes        = 200
	maxCardSubtitleRunes     = 300
	maxCardBodyRunes         = 400
	maxCardFooterTextRunes   = 80
	maxCardBadges            = 4
	maxCardFields            = 4
	maxCardBadgeTextRunes    = 40
	maxCardBadgeIconRunes    = 40
	maxCardFieldLabelRunes   = 40
	maxCardFieldValueRunes   = 120
	maxFailureReasonRunes    = 300
	maxPluginIDRunes         = 128
	maxIconFetchAttempts     = 2
)

// PluginLinkCardResolver is the extension point for plan/0005 plugin runtimes to resolve
// declarative URL patterns into LinkCards before falling back to built-in or web OG providers.
type PluginLinkCardResolver interface {
	ResolveLinkCard(ctx context.Context, req *corev1.PreviewLinkRequest) (*corev1.PreviewLinkResponse, bool, error)
}

// WebPreviewOption configures WebPreviewService (production defaults enforce zero SSRF exemptions).
type WebPreviewOption func(*WebPreviewService)

// WithHTTPClientForTest injects a custom HTTP client for isolated web preview tests.
func WithHTTPClientForTest(client *http.Client) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.client = client
	}
}

// WithAllowPrivateForTest relaxes URL/IP SSRF guards for local httptest servers only.
func WithAllowPrivateForTest() WebPreviewOption {
	return func(s *WebPreviewService) {
		s.allowPrivateForTest = true
	}
}

// WithImageProxy overrides the CardImageProxy used by WebPreviewService.
func WithImageProxy(proxy *CardImageProxy) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.imageProxy = proxy
	}
}

func withWebNetHooks(resolver ipResolver, dialRaw dialFunc) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.resolver = resolver
		s.dialRaw = dialRaw
	}
}

func withWebClock(nowFn func() time.Time) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.nowFn = nowFn
	}
}

func withWebConcurrency(limit int) WebPreviewOption {
	return func(s *WebPreviewService) {
		if limit > 0 {
			s.maxConcurrency = limit
		}
	}
}

func withWebTimeout(d time.Duration) WebPreviewOption {
	return func(s *WebPreviewService) {
		if d > 0 {
			s.timeout = d
		}
	}
}

// WebPreviewService fetches public web HTML <head> metadata under strict SSRF, size,
// concurrency, timeout, and junk-page guards, proxying images through CardImageProxy.
type WebPreviewService struct {
	client              *http.Client
	imageProxy          *CardImageProxy
	cache               *ttlLRU[string, *corev1.PreviewLinkResponse]
	sem                 chan struct{}
	timeout             time.Duration
	successTTL          time.Duration
	failureTTL          time.Duration
	maxConcurrency      int
	userAgent           string
	allowPrivateForTest bool
	resolver            ipResolver
	dialRaw             dialFunc
	nowFn               func() time.Time
}

// NewWebPreviewService builds a WebPreviewService with strict production SSRF defaults.
func NewWebPreviewService(opts ...WebPreviewOption) *WebPreviewService {
	s := &WebPreviewService{
		timeout:        defaultWebTimeout,
		successTTL:     defaultWebSuccessTTL,
		failureTTL:     defaultWebFailureTTL,
		maxConcurrency: defaultMaxConcurrency,
		userAgent:      defaultPreviewUA,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}

	s.cache = newTTLLRU[string, *corev1.PreviewLinkResponse](defaultWebCacheCap, s.nowFn)
	s.sem = make(chan struct{}, s.maxConcurrency)

	if s.imageProxy == nil {
		var imgOpts []ImageProxyOption
		if s.allowPrivateForTest {
			imgOpts = append(imgOpts, WithImageAllowPrivateForTest())
		}
		if s.resolver != nil || s.dialRaw != nil {
			imgOpts = append(imgOpts, withImageNetHooks(s.resolver, s.dialRaw))
		}
		if s.nowFn != nil {
			imgOpts = append(imgOpts, withImageClock(s.nowFn))
		}
		s.imageProxy = NewCardImageProxy(imgOpts...)
	}

	if s.client == nil {
		s.client = newSafeHTTPClient(safeClientConfig{
			timeout:             s.timeout,
			maxRedirects:        maxWebRedirects,
			disableCompression:  true, // Enforces bounded gzip/deflate decompression in WebPreviewService.
			allowPrivateForTest: s.allowPrivateForTest,
			resolver:            s.resolver,
			dialRaw:             s.dialRaw,
		})
	}
	return s
}

// Preview fetches and builds a LinkCard for a public http(s) URL.
func (s *WebPreviewService) Preview(ctx context.Context, rawURL string) *corev1.PreviewLinkResponse {
	rawURL = strings.TrimSpace(rawURL)
	var (
		parsed *url.URL
		err    error
	)
	if s.allowPrivateForTest {
		parsed, err = url.Parse(rawURL)
		if err != nil || (strings.ToLower(parsed.Scheme) != "http" && strings.ToLower(parsed.Scheme) != "https") || parsed.Host == "" {
			return webFailure("invalid web url")
		}
	} else {
		parsed, err = ValidatePreviewableWebURL(rawURL)
		if err != nil {
			return webFailure(err.Error())
		}
	}

	cacheKey := canonicalCacheURL(parsed)
	if cached, ok := s.cache.Get(cacheKey); ok {
		return clonePreviewResponse(cached)
	}

	// Acquire bounded outbound concurrency semaphore while honoring caller cancellation.
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return webFailure("preview request canceled")
	}

	// Re-check cache in case another goroutine populated it while we waited for a slot.
	if cached, ok := s.cache.Get(cacheKey); ok {
		return clonePreviewResponse(cached)
	}

	reqCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	resp := s.fetchAndBuild(reqCtx, cacheKey, parsed)
	SanitizeResponse(resp)

	// Do not poison the negative cache if the caller explicitly canceled the parent context.
	if ctx.Err() == nil {
		ttl := s.failureTTL
		if resp.GetOk() {
			ttl = s.successTTL
		}
		s.cache.Set(cacheKey, clonePreviewResponse(resp), ttl)
	}
	return resp
}

func (s *WebPreviewService) fetchAndBuild(ctx context.Context, targetURL string, parsed *url.URL) *corev1.PreviewLinkResponse {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return webFailure(fmt.Sprintf("build request failed: %v", err))
	}
	req.Header.Set("User-Agent", s.userAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml;q=0.9")
	req.Header.Set("Accept-Encoding", "gzip, deflate")

	httpResp, err := s.client.Do(req)
	if err != nil {
		return webFailure(fmt.Sprintf("fetch failed: %v", err))
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode < http.StatusOK || httpResp.StatusCode >= http.StatusMultipleChoices {
		return webFailure(fmt.Sprintf("upstream returned status %d", httpResp.StatusCode))
	}

	if ct := strings.TrimSpace(httpResp.Header.Get("Content-Type")); ct != "" {
		mediaType, _, parseErr := mime.ParseMediaType(ct)
		if parseErr == nil && mediaType != "" && !isHTMLContentType(mediaType) {
			return webFailure(fmt.Sprintf("unsupported content-type %s", mediaType))
		}
	}

	rawBody, err := io.ReadAll(io.LimitReader(httpResp.Body, maxWebRawBytes))
	if err != nil && len(rawBody) == 0 {
		return webFailure(fmt.Sprintf("read body failed: %v", err))
	}

	htmlBytes, err := decodeResponseBody(rawBody, httpResp.Header.Get("Content-Encoding"))
	if err != nil && len(htmlBytes) == 0 {
		return webFailure(fmt.Sprintf("decode body failed: %v", err))
	}

	finalURL := parsed
	if httpResp.Request != nil && httpResp.Request.URL != nil {
		finalURL = httpResp.Request.URL
	}

	meta := ParseHTMLHead(htmlBytes, finalURL)
	if meta.Title == "" || IsJunkPageTitle(meta.Title) {
		return webFailure("page title missing or matched anti-bot placeholder")
	}

	hostLabel := strings.ToLower(strings.TrimPrefix(finalURL.Hostname(), "www."))
	siteLabel := firstNonEmpty(meta.SiteName, hostLabel)

	card := &corev1.LinkCard{
		Template:     corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY,
		Label:        siteLabel,
		Title:        meta.Title,
		Body:         meta.Description,
		FooterText:   siteLabel,
		CanonicalUrl: firstNonEmpty(meta.CanonicalURL, canonicalCacheURL(finalURL)),
	}

	// Fetch primary preview image via CardImageProxy; silently degrade on any failure.
	if meta.ImageURL != "" && s.imageProxy != nil && ctx.Err() == nil {
		if img, imgErr := s.imageProxy.Fetch(ctx, meta.ImageURL); imgErr == nil && img.DataURL != "" {
			card.MediaDataUrl = img.DataURL
			card.MediaWidth = img.Width
			card.MediaHeight = img.Height
			if img.Width >= minBannerWidth && img.Height > 0 && float64(img.Width)/float64(img.Height) >= minBannerAspectRatio {
				card.Template = corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER
			} else {
				card.Template = corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW
			}
		}
	}

	// Fetch site favicon via CardImageProxy; silently strip if unsupported or unreachable.
	if s.imageProxy != nil && ctx.Err() == nil {
		attempts := min(len(meta.IconURLs), maxIconFetchAttempts)
		for i := 0; i < attempts; i++ {
			if iconImg, iconErr := s.imageProxy.Fetch(ctx, meta.IconURLs[i]); iconErr == nil && iconImg.DataURL != "" {
				card.FooterIconDataUrl = iconImg.DataURL
				break
			}
		}
	}

	return &corev1.PreviewLinkResponse{
		Ok:     true,
		Source: corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_WEB_OG,
		Card:   card,
	}
}

func isHTMLContentType(mediaType string) bool {
	mt := strings.ToLower(strings.TrimSpace(mediaType))
	return mt == "text/html" || mt == "application/xhtml+xml" || mt == "text/plain"
}

func decodeResponseBody(raw []byte, contentEncoding string) ([]byte, error) {
	enc := strings.ToLower(strings.TrimSpace(contentEncoding))
	if idx := strings.Index(enc, ","); idx >= 0 {
		enc = strings.TrimSpace(enc[:idx])
	}

	switch enc {
	case "", "identity":
		if len(raw) > maxWebDecompressedBytes {
			return raw[:maxWebDecompressedBytes], nil
		}
		return raw, nil

	case "gzip", "x-gzip":
		gr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		defer gr.Close()
		out, readErr := io.ReadAll(io.LimitReader(gr, maxWebDecompressedBytes))
		// Truncated raw HTTP body at 256 KiB may trigger ErrUnexpectedEOF while <head> is already decoded.
		if readErr != nil && len(out) > 0 && (errors.Is(readErr, io.ErrUnexpectedEOF) || errors.Is(readErr, io.EOF)) {
			return out, nil
		}
		return out, readErr

	case "deflate":
		if zr, err := zlib.NewReader(bytes.NewReader(raw)); err == nil {
			defer zr.Close()
			out, readErr := io.ReadAll(io.LimitReader(zr, maxWebDecompressedBytes))
			if readErr != nil && len(out) > 0 && (errors.Is(readErr, io.ErrUnexpectedEOF) || errors.Is(readErr, io.EOF)) {
				return out, nil
			}
			return out, readErr
		}
		fr := flate.NewReader(bytes.NewReader(raw))
		defer fr.Close()
		out, readErr := io.ReadAll(io.LimitReader(fr, maxWebDecompressedBytes))
		if readErr != nil && len(out) > 0 && (errors.Is(readErr, io.ErrUnexpectedEOF) || errors.Is(readErr, io.EOF)) {
			return out, nil
		}
		return out, readErr

	default:
		return nil, fmt.Errorf("unsupported content-encoding %q", enc)
	}
}

func webFailure(reason string) *corev1.PreviewLinkResponse {
	resp := &corev1.PreviewLinkResponse{
		Ok:            false,
		Source:        corev1.PreviewLinkSource_PREVIEW_LINK_SOURCE_WEB_OG,
		FailureReason: reason,
	}
	SanitizeResponse(resp)
	return resp
}

func clonePreviewResponse(resp *corev1.PreviewLinkResponse) *corev1.PreviewLinkResponse {
	if resp == nil {
		return nil
	}
	return proto.Clone(resp).(*corev1.PreviewLinkResponse)
}

// ServiceOption configures the unified link preview Service.
type ServiceOption func(*Service)

// WithPluginResolver registers a PluginLinkCardResolver checked ahead of built-in and web OG providers.
func WithPluginResolver(resolver PluginLinkCardResolver) ServiceOption {
	return func(s *Service) {
		s.pluginResolver = resolver
	}
}

// WithWebPreviewService overrides the underlying WebPreviewService.
func WithWebPreviewService(web *WebPreviewService) ServiceOption {
	return func(s *Service) {
		s.web = web
	}
}

// WithBuiltinProvider overrides the BuiltinProvider.
func WithBuiltinProvider(provider *BuiltinProvider) ServiceOption {
	return func(s *Service) {
		s.builtin = provider
	}
}

// WithBuiltinWebEnrichment enables or disables live web metadata enrichment for built-in GitHub links.
func WithBuiltinWebEnrichment(enabled bool) ServiceOption {
	return func(s *Service) {
		s.enableBuiltinEnrich = enabled
	}
}

// Service orchestrates plugin, built-in entity, and public Web OG link preview resolution.
type Service struct {
	pluginResolver      PluginLinkCardResolver
	builtin             *BuiltinProvider
	web                 *WebPreviewService
	pluginTimeout       time.Duration
	enableBuiltinEnrich bool
}

// NewService creates a link preview Service with production SSRF defaults.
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
		s.web = NewWebPreviewService()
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
	}
	return s
}

// PreviewLink resolves a URL in order: enabled plugin -> built-in entity -> public Web OG.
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

	// 1. Plugin resolver hook (enforces 3s timeout per design/0015 & plan/0005).
	if s.pluginResolver != nil {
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
			SanitizeResponse(out)
			return out, nil
		}
	}

	// 2. Built-in high-value entity providers (GitHub PR/Issue, internal verdor:// & zephyr:// refs).
	if s.builtin != nil {
		if builtinResp, matched := s.builtin.Resolve(ctx, rawURL); matched {
			SanitizeResponse(builtinResp)
			return builtinResp, nil
		}
	}

	// 3. Public Web OG preview with strict SSRF and image-proxy guards.
	if s.web == nil {
		return webFailure("web preview service unavailable"), nil
	}
	resp := s.web.Preview(ctx, rawURL)
	SanitizeResponse(resp)
	return resp, nil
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

// SanitizeResponse enforces length, count, template, and data-URL caps on a PreviewLinkResponse.
func SanitizeResponse(resp *corev1.PreviewLinkResponse) {
	if resp == nil {
		return
	}
	resp.PluginId = truncateRunes(strings.TrimSpace(resp.PluginId), maxPluginIDRunes)
	resp.FailureReason = truncateRunes(strings.TrimSpace(resp.FailureReason), maxFailureReasonRunes)
	if resp.Card != nil {
		SanitizeLinkCard(resp.Card)
	}
}

// SanitizeLinkCard enforces design/0015 field limits, UTF-8 rune truncation, and image URL safety.
func SanitizeLinkCard(card *corev1.LinkCard) {
	if card == nil {
		return
	}

	switch card.Template {
	case corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_REFERENCE,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER,
		corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_GRID:
	default:
		card.Template = corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY
	}

	card.Label = truncateRunes(collapseWhitespace(card.Label), maxCardLabelRunes)
	card.End = truncateRunes(collapseWhitespace(card.End), maxCardEndRunes)
	card.Title = truncateRunes(collapseWhitespace(card.Title), maxCardTitleRunes)
	card.Subtitle = truncateRunes(collapseWhitespace(card.Subtitle), maxCardSubtitleRunes)
	card.Body = truncateRunes(collapseWhitespace(card.Body), maxCardBodyRunes)
	card.FooterText = truncateRunes(collapseWhitespace(card.FooterText), maxCardFooterTextRunes)
	card.CanonicalUrl = truncateRunes(strings.TrimSpace(card.CanonicalUrl), MaxPreviewURLLength)

	if len(card.Badges) > 0 {
		cleanBadges := make([]*corev1.LinkCardBadge, 0, min(len(card.Badges), maxCardBadges))
		for _, b := range card.Badges {
			if b == nil {
				continue
			}
			b.Text = truncateRunes(collapseWhitespace(b.Text), maxCardBadgeTextRunes)
			b.Icon = truncateRunes(strings.TrimSpace(b.Icon), maxCardBadgeIconRunes)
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
			f.Label = truncateRunes(collapseWhitespace(f.Label), maxCardFieldLabelRunes)
			f.Value = truncateRunes(collapseWhitespace(f.Value), maxCardFieldValueRunes)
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
	if card.MediaDataUrl == "" &&
		(card.Template == corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_BANNER ||
			card.Template == corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_MEDIA_ROW) {
		card.Template = corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY
	}
}

func truncateRunes(s string, maxRunes int) string {
	if maxRunes <= 0 || s == "" {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for idx := range s {
		if count == maxRunes {
			return s[:idx]
		}
		count++
	}
	return s
}
