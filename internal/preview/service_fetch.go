package preview

import (
	"bytes"
	"cmp"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"google.golang.org/protobuf/proto"
)

// ==============================
// 导出网页 OG 预览服务与配置选项
// ==============================

// WebPreviewOption 用于定制 [WebPreviewService] 配置（生产默认值零 SSRF 豁免）。
type WebPreviewOption func(*WebPreviewService)

// WithHTTPClientForTest 注入自定义 HTTP 客户端，仅用于隔离网页预览单元测试。
func WithHTTPClientForTest(client *http.Client) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.client = client
		s.customClient = client != nil
	}
}

// WithWebNetworkProxy 为网页 OG 抓取与关联图片代理注入全链路网络代理中枢（ProfileApp + 双路径 SSRF）。
func WithWebNetworkProxy(mgr *netproxy.Manager) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.proxyMgr = mgr
	}
}

// WithAllowPrivateForTest 放宽 URL 与 IP 的 SSRF 限制，仅用于访问本地 httptest 测试服务。
func WithAllowPrivateForTest() WebPreviewOption {
	return func(s *WebPreviewService) {
		s.allowPrivateForTest = true
	}
}

// InternalCookieProvider 向宿主链接预览服务提供受控的精确域名内部浏览器 Cookie 查询能力。
// 仅当 settings.browser.allow_internal_cookies 显式开启时才允许返回 Cookie，
// 且严禁暴露给第三方插件（参见 design/0014 §6 与 design/0015 §5.4）。
type InternalCookieProvider interface {
	// AllowInternalCookies 报告当前宿主配置是否显式允许网页预览复用内置浏览器 Cookie。
	AllowInternalCookies(ctx context.Context) bool
	// ExactHostCookies 返回与 targetURL 精确主机名匹配且满足 Secure/有效期的内部浏览器 Cookie。
	ExactHostCookies(ctx context.Context, targetURL *url.URL) ([]*http.Cookie, error)
}

// WithInternalCookieProvider 为 [WebPreviewService] 注入可选的受控内部浏览器 Cookie 提供者。
func WithInternalCookieProvider(provider InternalCookieProvider) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.cookieProvider = provider
	}
}

// WithImageProxy 替换 [WebPreviewService] 使用的 [CardImageProxy] 实例。
func WithImageProxy(proxy *CardImageProxy) WebPreviewOption {
	return func(s *WebPreviewService) {
		s.imageProxy = proxy
	}
}

// WebPreviewService 在严格的 SSRF、响应体积、并发槽位、超时与反爬虫过滤约束下抓取公开网页
// HTML <head> 元数据，并通过 [CardImageProxy] 代理提取主图与站点图标。
type WebPreviewService struct {
	clientMu            sync.RWMutex
	client              *http.Client                                 // 执行网页抓取的安全 HTTP 客户端
	customClient        bool                                         // 标记是否由测试显式注入自定义客户端
	proxyMgr            *netproxy.Manager                            // 可选全链路网络代理中枢（ProfileApp）
	imageProxy          *CardImageProxy                              // 负责安全抓取并编码主图与 favicon 的代理
	cache               *ttlLRU[string, *corev1.PreviewLinkResponse] // 按规范化 URL 缓存成功与失败响应的 LRU
	sem                 chan struct{}                                // 限制出站并发抓取数量的有界信号量
	timeout             time.Duration                                // 单次抓取（含网页与关联图片）超时时间
	successTTL          time.Duration                                // 预览成功响应的缓存有效期
	failureTTL          time.Duration                                // 预览失败响应的负缓存有效期
	maxConcurrency      int                                          // 允许同时执行的出站抓取最大并发数
	userAgent           string                                       // 发起网页抓取时携带的 User-Agent 请求头
	allowPrivateForTest bool                                         // 测试专用私网豁免标志
	cookieProvider      InternalCookieProvider                       // 可选的受控内置浏览器精确域名 Cookie 提供者
	resolver            ipResolver                                   // 可选的自定义 DNS 解析钩子
	dialRaw             dialFunc                                     // 可选的自定义底层拨号钩子
	nowFn               func() time.Time                             // 可选的时钟注入函数
}

// NewWebPreviewService 构造启用完整生产级 SSRF 默认策略的 [WebPreviewService]。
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
		if s.cookieProvider != nil {
			imgOpts = append(imgOpts, WithImageCookieProvider(s.cookieProvider))
		}
		if s.proxyMgr != nil {
			imgOpts = append(imgOpts, WithImageNetworkProxy(s.proxyMgr))
		}
		s.imageProxy = NewCardImageProxy(imgOpts...)
	} else {
		if s.cookieProvider != nil {
			s.imageProxy.SetCookieProvider(s.cookieProvider)
		}
		if s.proxyMgr != nil {
			s.imageProxy.SetNetworkProxy(s.proxyMgr)
		}
	}

	if s.client == nil {
		s.client = newSafeHTTPClient(safeClientConfig{
			timeout:             s.timeout,
			maxRedirects:        maxWebRedirects,
			disableCompression:  true, // 由 decodeResponseBody 强制执行解压后 512 KiB 体积限制。
			allowPrivateForTest: s.allowPrivateForTest,
			proxyMgr:            s.proxyMgr,
			resolver:            s.resolver,
			dialRaw:             s.dialRaw,
		})
	}
	return s
}

// SetNetworkProxy 动态注入或更新网页 OG 抓取与关联图片代理的网络代理中枢（ProfileApp + 双路径 SSRF）。
func (s *WebPreviewService) SetNetworkProxy(mgr *netproxy.Manager) {
	if s == nil {
		return
	}
	s.clientMu.Lock()
	s.proxyMgr = mgr
	if !s.customClient {
		s.client = newSafeHTTPClient(safeClientConfig{
			timeout:             s.timeout,
			maxRedirects:        maxWebRedirects,
			disableCompression:  true,
			allowPrivateForTest: s.allowPrivateForTest,
			proxyMgr:            mgr,
			resolver:            s.resolver,
			dialRaw:             s.dialRaw,
		})
	}
	imgProxy := s.imageProxy
	s.clientMu.Unlock()
	if imgProxy != nil {
		imgProxy.SetNetworkProxy(mgr)
	}
}

// Preview 抓取公开 http(s) URL 的网页头部信息并构建清洗后的 [corev1.PreviewLinkResponse]。
//
// 会对同一页面不同 fragment 去重缓存；当等待并发槽位期间父 ctx 被取消时立即返回失败且不写入负缓存。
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

	useCookies := s.cookieProvider != nil && s.cookieProvider.AllowInternalCookies(ctx)
	targetURL := canonicalCacheURL(parsed)
	cacheBucketPrefix := anonCachePrefix
	if useCookies {
		cacheBucketPrefix = authCachePrefix
	}
	cacheKey := cacheBucketPrefix + targetURL
	if cached, ok := s.cache.Get(cacheKey); ok {
		return clonePreviewResponse(cached)
	}

	// 获取有界出站并发信号量，同时响应调用方 ctx 取消。
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return webFailure("preview request canceled")
	}

	// 等待并发槽位期间可能已被其余协程写入缓存，二次检查以避免重复抓取。
	if cached, ok := s.cache.Get(cacheKey); ok {
		return clonePreviewResponse(cached)
	}

	reqCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	resp := s.fetchAndBuild(reqCtx, targetURL, parsed, useCookies)
	SanitizeResponse(resp)

	// 若调用方主动取消父 ctx，不将该结果写入负缓存以免污染后续正常请求。
	if ctx.Err() == nil {
		ttl := s.failureTTL
		if resp.GetOk() {
			ttl = s.successTTL
			if useCookies && ttl > defaultAuthWebSuccessTTL {
				ttl = defaultAuthWebSuccessTTL
			}
		}
		s.cache.Set(cacheKey, clonePreviewResponse(resp), ttl)
	}
	return resp
}

// InvalidateAuthCache 立即清除所有携带内置浏览器 Cookie 抓取的网页与图片缓存，
// 在用户关闭开关、修改浏览器配置或清空浏览数据时调用以杜绝脏数据残留。
func (s *WebPreviewService) InvalidateAuthCache() {
	if s == nil {
		return
	}
	if s.cache != nil {
		s.cache.DeleteMatching(func(k string) bool {
			return strings.HasPrefix(k, authCachePrefix)
		})
	}
	if s.imageProxy != nil {
		s.imageProxy.InvalidateAuthCache()
	}
}

// ==============================
// 私有抓取阈值、测试钩子与响应组装
// ==============================

// 网页抓取、解压、缓存与图片模板判定的默认阈值。
const (
	defaultWebTimeout        = 5 * time.Second  // 网页 OG 单次抓取默认超时
	maxWebRawBytes           = 262144           // 原始 HTTP 响应体读取上限（256 KiB）
	maxWebDecompressedBytes  = 524288           // 解压后 HTML 字节上限（512 KiB）
	maxWebRedirects          = 3                // 网页抓取允许跟随的最大重定向跳数
	defaultWebCacheCap       = 96               // 网页预览 LRU 缓存容量（收敛内联 Base64 副本占用，BUG 0202）
	defaultWebSuccessTTL     = 30 * time.Minute // 匿名成功预览结果缓存时间
	defaultAuthWebSuccessTTL = 5 * time.Minute  // 携带内置浏览器 Cookie 的成功预览缓存时间
	defaultWebFailureTTL     = 5 * time.Minute  // 失败预览结果负缓存时间
	anonCachePrefix          = "anon:"          // 匿名抓取缓存桶前缀
	authCachePrefix          = "auth:"          // 携带精确域名 Cookie 抓取缓存桶前缀
	defaultMaxConcurrency    = 4                // 默认出站并发抓取槽位数
	minBannerWidth           = 320              // 判定为横幅媒体卡片的最小宽度像素
	minBannerAspectRatio     = 1.45             // 判定为横幅媒体卡片的最小宽高比
	maxIconFetchAttempts     = 2                // 站点 favicon 最多依次尝试的候选链接数
)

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

func (s *WebPreviewService) fetchAndBuild(ctx context.Context, targetURL string, parsed *url.URL, useCookies bool) *corev1.PreviewLinkResponse {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return webFailure(fmt.Sprintf("build request failed: %v", err))
	}
	req.Header.Set("User-Agent", s.userAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml;q=0.9")
	req.Header.Set("Accept-Encoding", "gzip, deflate")
	if useCookies && s.cookieProvider != nil {
		if cookies, cErr := s.cookieProvider.ExactHostCookies(ctx, parsed); cErr == nil {
			for _, c := range cookies {
				if c != nil {
					req.AddCookie(c)
				}
			}
		}
	}

	s.clientMu.RLock()
	client := s.client
	s.clientMu.RUnlock()

	httpResp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, ErrBlockedIP) || errors.Is(err, netproxy.ErrSSRFBlockedIP) {
			slog.Warn("web preview fetch blocked by ssrf guard",
				"host", parsed.Hostname(),
				"error", redact.SanitizeText(netproxy.SanitizeURLError(err)),
			)
		}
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
	siteLabel := cmp.Or(meta.SiteName, hostLabel)

	card := &corev1.LinkCard{
		Template:     corev1.LinkCardTemplate_LINK_CARD_TEMPLATE_SUMMARY,
		Label:        siteLabel,
		Title:        meta.Title,
		Body:         meta.Description,
		FooterText:   siteLabel,
		CanonicalUrl: cmp.Or(meta.CanonicalURL, canonicalCacheURL(finalURL)),
	}

	// 通过 CardImageProxy 抓取预览主图；任何失败均静默降级为纯文本卡片。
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

	// 依次尝试抓取站点 favicon；不支持或不可达时静默忽略。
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
		// 当原始 HTTP 响应在 256 KiB 处截断时可能触发 ErrUnexpectedEOF，但 <head> 通常已完整解压。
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
