package preview

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"image/jpeg"
	"image/png"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出图片代理错误、结果与配置选项
// ==============================

// 图片代理校验失败返回的哨兵错误。
var (
	ErrImageTooLarge        = errors.New("preview: image exceeds 512 KiB limit")           // 图片响应体字节数超过 512 KiB 上限。
	ErrUnsupportedImageType = errors.New("preview: unsupported image magic header")        // 图片二进制魔数不是 PNG、JPEG 或 WebP（或头解析失败）。
	ErrInvalidImageBounds   = errors.New("preview: image dimensions out of allowed range") // 图片宽或高小于等于 0 或超过 4096 像素限制。
)

// ProxiedImage 保存通过魔数、体积与尺寸校验并编码为 base64 data URL 的安全图片结果。
type ProxiedImage struct {
	DataURL  string // 可直接用于前端安全渲染的 data:<mime>;base64,... 字符串
	Width    uint32 // 解码得到的图片像素宽度
	Height   uint32 // 解码得到的图片像素高度
	MIMEType string // 由魔数嗅探确定的标准 MIME 类型（image/png、image/jpeg 或 image/webp）
}

// ImageProxyOption 用于定制 [CardImageProxy] 行为（生产默认配置零 SSRF 豁免）。
type ImageProxyOption func(*CardImageProxy)

// WithImageHTTPClientForTest 注入自定义 HTTP 客户端，仅用于隔离单元测试。
func WithImageHTTPClientForTest(client *http.Client) ImageProxyOption {
	return func(p *CardImageProxy) {
		p.client = client
		p.customClient = client != nil
	}
}

// WithImageNetworkProxy 为卡片图片代理注入全链路网络代理中枢（ProfileApp + 双路径 SSRF）。
func WithImageNetworkProxy(mgr *netproxy.Manager) ImageProxyOption {
	return func(p *CardImageProxy) {
		p.proxyMgr = mgr
	}
}

// WithImageAllowPrivateForTest 放宽 URL 与 IP 的 SSRF 限制，仅用于访问本地 httptest 服务。
func WithImageAllowPrivateForTest() ImageProxyOption {
	return func(p *CardImageProxy) {
		p.allowPrivateForTest = true
	}
}

// WithImageCookieProvider 为 [CardImageProxy] 注入可选的受控精确域名内部浏览器 Cookie 提供者。
func WithImageCookieProvider(provider InternalCookieProvider) ImageProxyOption {
	return func(p *CardImageProxy) {
		p.cookieProvider = provider
	}
}

// CardImageProxy 在严格的 SSRF、大小（512 KiB）、二进制魔数与尺寸（4096px）
// 校验下抓取远端卡片图片，并将合法的 PNG/JPEG/WebP 字节流编码为 base64 data URL。
type CardImageProxy struct {
	clientMu            sync.RWMutex
	client              *http.Client                  // 执行图片抓取的 HTTP 客户端
	customClient        bool                          // 标记是否由测试显式注入自定义客户端
	proxyMgr            *netproxy.Manager             // 可选全链路网络代理中枢（ProfileApp）
	cache               *ttlLRU[string, ProxiedImage] // 15 分钟过期的并发安全 LRU 图片缓存
	timeout             time.Duration                 // 单次图片抓取请求超时时间
	cacheTTL            time.Duration                 // 成功图片在 LRU 中的缓存有效期
	userAgent           string                        // 发起图片请求时附带的 User-Agent 头
	allowPrivateForTest bool                          // 测试专用私网豁免标志
	cookieProvider      InternalCookieProvider        // 可选的受控内置浏览器精确域名 Cookie 提供者
	resolver            ipResolver                    // 可选的自定义 DNS 解析钩子
	dialRaw             dialFunc                      // 可选的自定义拨号钩子
	nowFn               func() time.Time              // 可选的时钟注入函数，用于确定性测试过期行为
}

// NewCardImageProxy 构造遵循生产级 SSRF 默认策略的 [CardImageProxy]。
func NewCardImageProxy(opts ...ImageProxyOption) *CardImageProxy {
	p := &CardImageProxy{
		timeout:   defaultImageTimeout,
		cacheTTL:  defaultImageCacheTTL,
		userAgent: defaultPreviewUA,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	p.cache = newTTLLRU[string, ProxiedImage](defaultImageCacheCap, p.nowFn)
	if p.client == nil {
		p.client = newSafeHTTPClient(safeClientConfig{
			timeout:             p.timeout,
			maxRedirects:        maxImageRedirects,
			allowPrivateForTest: p.allowPrivateForTest,
			proxyMgr:            p.proxyMgr,
			resolver:            p.resolver,
			dialRaw:             p.dialRaw,
		})
	}
	return p
}

// SetNetworkProxy 动态注入或更新图片代理使用的全链路网络代理中枢（ProfileApp + 双路径 SSRF）。
func (p *CardImageProxy) SetNetworkProxy(mgr *netproxy.Manager) {
	if p == nil {
		return
	}
	p.clientMu.Lock()
	p.proxyMgr = mgr
	if !p.customClient {
		p.client = newSafeHTTPClient(safeClientConfig{
			timeout:             p.timeout,
			maxRedirects:        maxImageRedirects,
			allowPrivateForTest: p.allowPrivateForTest,
			proxyMgr:            mgr,
			resolver:            p.resolver,
			dialRaw:             p.dialRaw,
		})
	}
	p.clientMu.Unlock()
}

// Fetch 抓取 rawURL 指向的远端图片，校验其 PNG/JPEG/WebP 魔数与像素尺寸上限，
// 并返回缓存 15 分钟的 base64 data URL 结果。
//
// 当未启用测试豁免时，rawURL 须通过 [ValidatePreviewableWebURL] 检查，否则直接返回对应 SSRF 错误。
func (p *CardImageProxy) Fetch(ctx context.Context, rawURL string) (ProxiedImage, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return ProxiedImage{}, ErrInvalidHost
	}

	var (
		parsed    *url.URL
		targetURL string
		err       error
	)
	if !p.allowPrivateForTest {
		parsed, err = ValidatePreviewableWebURL(rawURL)
		if err != nil {
			return ProxiedImage{}, err
		}
		targetURL = canonicalCacheURL(parsed)
	} else {
		parsed, err = url.Parse(rawURL)
		if err != nil {
			return ProxiedImage{}, err
		}
		targetURL = rawURL
	}

	useCookies := p.cookieProvider != nil && p.cookieProvider.AllowInternalCookies(ctx)
	cachePrefix := anonCachePrefix
	if useCookies {
		cachePrefix = authCachePrefix
	}
	cacheKey := cachePrefix + targetURL

	if cached, ok := p.cache.Get(cacheKey); ok {
		return cached, nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return ProxiedImage{}, err
	}
	req.Header.Set("User-Agent", p.userAgent)
	req.Header.Set("Accept", "image/png,image/jpeg,image/webp")
	if useCookies && p.cookieProvider != nil && parsed != nil {
		if cookies, cErr := p.cookieProvider.ExactHostCookies(reqCtx, parsed); cErr == nil {
			for _, c := range cookies {
				if c != nil {
					req.AddCookie(c)
				}
			}
		}
	}

	p.clientMu.RLock()
	client := p.client
	p.clientMu.RUnlock()

	resp, err := client.Do(req)
	if err != nil {
		if errors.Is(err, ErrBlockedIP) || errors.Is(err, netproxy.ErrSSRFBlockedIP) {
			host := ""
			if parsed != nil {
				host = parsed.Hostname()
			}
			slog.Warn("card image proxy fetch blocked by ssrf guard",
				"host", host,
				"error", redact.SanitizeText(netproxy.SanitizeURLError(err)),
			)
		}
		return ProxiedImage{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return ProxiedImage{}, fmt.Errorf("preview: image http status %d", resp.StatusCode)
	}

	// 最多读取 maxImageBytes+1 字节，确保任何超出 512 KiB 的载荷都能被干净拦截。
	data, exceeded, err := utility.ReadLimited(resp.Body, maxImageBytes)
	if err != nil {
		return ProxiedImage{}, err
	}
	if len(data) == 0 {
		return ProxiedImage{}, ErrUnsupportedImageType
	}
	if exceeded {
		return ProxiedImage{}, ErrImageTooLarge
	}

	mimeType, ok := detectImageMIME(data)
	if !ok {
		return ProxiedImage{}, ErrUnsupportedImageType
	}

	w, h, err := decodeImageDimensions(mimeType, data)
	if err != nil {
		return ProxiedImage{}, err
	}
	if w <= 0 || h <= 0 || w > maxImageDimension || h > maxImageDimension {
		return ProxiedImage{}, fmt.Errorf("%w: %dx%d", ErrInvalidImageBounds, w, h)
	}

	img := ProxiedImage{
		DataURL:  fmt.Sprintf("data:%s;base64,%s", mimeType, base64.StdEncoding.EncodeToString(data)),
		Width:    uint32(w),
		Height:   uint32(h),
		MIMEType: mimeType,
	}
	ttl := p.cacheTTL
	if useCookies && ttl > defaultAuthWebSuccessTTL {
		ttl = defaultAuthWebSuccessTTL
	}
	p.cache.Set(cacheKey, img, ttl)
	return img, nil
}

// SetCookieProvider 在构造后注入受控内部浏览器 Cookie 提供者。
func (p *CardImageProxy) SetCookieProvider(provider InternalCookieProvider) {
	if p != nil {
		p.cookieProvider = provider
	}
}

// InvalidateAuthCache 立即清除携带内置浏览器 Cookie 抓取的远程图片缓存条目。
func (p *CardImageProxy) InvalidateAuthCache() {
	if p != nil && p.cache != nil {
		p.cache.DeleteMatching(func(k string) bool {
			return strings.HasPrefix(k, authCachePrefix)
		})
	}
}

// ==============================
// 私有图片限制常量、测试钩子与魔数解码
// ==============================

const (
	defaultImageTimeout  = 2500 * time.Millisecond // 图片代理单次请求超时时间
	maxImageBytes        = 512 * 1024              // 允许代理的最大图片字节数（512 KiB）
	maxImageRedirects    = 2                       // 图片抓取允许跟随的最大重定向跳数
	maxImageDimension    = 4096                    // 允许的单个维度（宽或高）最大像素值
	defaultImageCacheCap = 64                      // 图片 LRU 缓存容量上限（收敛内存占用，BUG 0202）
	defaultImageCacheTTL = 15 * time.Minute        // 成功代理图片的缓存有效期
	defaultPreviewUA     = "VerdorPreview/1.0"     // 预览服务统一使用的 User-Agent 标识
)

var pngMagic = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}

func withImageNetHooks(resolver ipResolver, dialRaw dialFunc) ImageProxyOption {
	return func(p *CardImageProxy) {
		p.resolver = resolver
		p.dialRaw = dialRaw
	}
}

func withImageClock(nowFn func() time.Time) ImageProxyOption {
	return func(p *CardImageProxy) {
		p.nowFn = nowFn
	}
}

// detectImageMIME 严格基于二进制魔数识别图片类型，绝不信任响应头中的 Content-Type。
func detectImageMIME(data []byte) (string, bool) {
	if len(data) >= len(pngMagic) && bytes.Equal(data[:len(pngMagic)], pngMagic) {
		return "image/png", true
	}
	if len(data) >= 3 && data[0] == 0xff && data[1] == 0xd8 && data[2] == 0xff {
		return "image/jpeg", true
	}
	if len(data) >= 12 && string(data[0:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
		return "image/webp", true
	}
	return "", false
}

func decodeImageDimensions(mimeType string, data []byte) (int, int, error) {
	switch mimeType {
	case "image/png":
		cfg, err := png.DecodeConfig(bytes.NewReader(data))
		if err != nil {
			return 0, 0, fmt.Errorf("%w: %v", ErrUnsupportedImageType, err)
		}
		return cfg.Width, cfg.Height, nil
	case "image/jpeg":
		cfg, err := jpeg.DecodeConfig(bytes.NewReader(data))
		if err != nil {
			return 0, 0, fmt.Errorf("%w: %v", ErrUnsupportedImageType, err)
		}
		return cfg.Width, cfg.Height, nil
	case "image/webp":
		return decodeWebPDimensions(data)
	default:
		return 0, 0, ErrUnsupportedImageType
	}
}

// decodeWebPDimensions 无外部依赖地解析 VP8（有损）、VP8L（无损）与 VP8X（扩展）头部的宽高信息。
func decodeWebPDimensions(data []byte) (int, int, error) {
	if len(data) < 20 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return 0, 0, ErrUnsupportedImageType
	}

	chunkType := string(data[12:16])
	switch chunkType {
	case "VP8 ":
		// 简单有损码流：块负载从偏移 20 开始，含 3 字节帧标签与 3 字节起始码 0x9d 0x01 0x2a。
		if len(data) < 30 {
			return 0, 0, ErrUnsupportedImageType
		}
		if data[23] != 0x9d || data[24] != 0x01 || data[25] != 0x2a {
			return 0, 0, ErrUnsupportedImageType
		}
		width := int(binary.LittleEndian.Uint16(data[26:28]) & 0x3fff)
		height := int(binary.LittleEndian.Uint16(data[28:30]) & 0x3fff)
		return width, height, nil

	case "VP8L":
		// 无损码流：偏移 20 为 0x2f 签名，紧随 28 位打包的 (width-1, height-1)。
		if len(data) < 25 || data[20] != 0x2f {
			return 0, 0, ErrUnsupportedImageType
		}
		bits := binary.LittleEndian.Uint32(data[21:25])
		width := int(bits&0x3fff) + 1
		height := int((bits>>14)&0x3fff) + 1
		return width, height, nil

	case "VP8X":
		// 扩展格式：偏移 20..23 为标志位，24..26 为 24 位 (width-1)，27..29 为 24 位 (height-1)。
		if len(data) < 30 {
			return 0, 0, ErrUnsupportedImageType
		}
		width := 1 + (int(data[24]) | int(data[25])<<8 | int(data[26])<<16)
		height := 1 + (int(data[27]) | int(data[28])<<8 | int(data[29])<<16)
		return width, height, nil

	default:
		return 0, 0, ErrUnsupportedImageType
	}
}

func isAllowedImageDataURL(s string) bool {
	trimmed := strings.TrimSpace(s)
	lower := strings.ToLower(trimmed)
	var (
		prefixLen    int
		declaredMIME string
	)
	switch {
	case strings.HasPrefix(lower, "data:image/png;base64,"):
		prefixLen = len("data:image/png;base64,")
		declaredMIME = "image/png"
	case strings.HasPrefix(lower, "data:image/jpeg;base64,"):
		prefixLen = len("data:image/jpeg;base64,")
		declaredMIME = "image/jpeg"
	case strings.HasPrefix(lower, "data:image/webp;base64,"):
		prefixLen = len("data:image/webp;base64,")
		declaredMIME = "image/webp"
	default:
		return false
	}
	payload := trimmed[prefixLen:]
	if payload == "" || len(payload) > base64.StdEncoding.EncodedLen(maxImageBytes) {
		return false
	}
	raw, err := base64.StdEncoding.DecodeString(payload)
	if err != nil || len(raw) == 0 || len(raw) > maxImageBytes {
		return false
	}
	actualMIME, ok := detectImageMIME(raw)
	if !ok || actualMIME != declaredMIME {
		return false
	}
	w, h, err := decodeImageDimensions(actualMIME, raw)
	if err != nil || w <= 0 || h <= 0 || w > maxImageDimension || h > maxImageDimension {
		return false
	}
	return true
}
