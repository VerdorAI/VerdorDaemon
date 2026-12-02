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
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	defaultImageTimeout   = 2500 * time.Millisecond
	maxImageBytes         = 512 * 1024 // 512 KiB hard limit
	maxImageRedirects     = 2
	maxImageDimension     = 4096
	defaultImageCacheCap  = 128
	defaultImageCacheTTL  = 15 * time.Minute
	defaultPreviewUA      = "VerdorPreview/1.0"
)

var (
	ErrImageTooLarge        = errors.New("preview: image exceeds 512 KiB limit")
	ErrUnsupportedImageType = errors.New("preview: unsupported image magic header")
	ErrInvalidImageBounds   = errors.New("preview: image dimensions out of allowed range")
)

var pngMagic = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}

// ProxiedImage holds a validated, base64-encoded image safe for rendering in data: URLs.
type ProxiedImage struct {
	DataURL  string
	Width    uint32
	Height   uint32
	MIMEType string
}

// ImageProxyOption configures CardImageProxy (production defaults have zero SSRF exemptions).
type ImageProxyOption func(*CardImageProxy)

// WithImageHTTPClientForTest injects a custom HTTP client for isolated tests.
func WithImageHTTPClientForTest(client *http.Client) ImageProxyOption {
	return func(p *CardImageProxy) {
		p.client = client
	}
}

// WithImageAllowPrivateForTest relaxes URL/IP SSRF guards for local httptest servers only.
func WithImageAllowPrivateForTest() ImageProxyOption {
	return func(p *CardImageProxy) {
		p.allowPrivateForTest = true
	}
}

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

// CardImageProxy fetches remote card images under strict SSRF, size, magic-header,
// and dimension guards, encoding valid PNG/JPEG/WebP bytes as base64 data URLs.
type CardImageProxy struct {
	client              *http.Client
	cache               *ttlLRU[string, ProxiedImage]
	timeout             time.Duration
	cacheTTL            time.Duration
	userAgent           string
	allowPrivateForTest bool
	resolver            ipResolver
	dialRaw             dialFunc
	nowFn               func() time.Time
}

// NewCardImageProxy constructs a CardImageProxy with strict SSRF defaults.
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
			resolver:            p.resolver,
			dialRaw:             p.dialRaw,
		})
	}
	return p
}

// Fetch retrieves rawURL, verifies its PNG/JPEG/WebP magic bytes and dimensions,
// and returns a base64 data URL cached for 15 minutes.
func (p *CardImageProxy) Fetch(ctx context.Context, rawURL string) (ProxiedImage, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return ProxiedImage{}, ErrInvalidHost
	}

	var cacheKey string
	if !p.allowPrivateForTest {
		parsed, err := ValidatePreviewableWebURL(rawURL)
		if err != nil {
			return ProxiedImage{}, err
		}
		cacheKey = canonicalCacheURL(parsed)
	} else {
		cacheKey = rawURL
	}

	if cached, ok := p.cache.Get(cacheKey); ok {
		return cached, nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, cacheKey, nil)
	if err != nil {
		return ProxiedImage{}, err
	}
	req.Header.Set("User-Agent", p.userAgent)
	req.Header.Set("Accept", "image/png,image/jpeg,image/webp")

	resp, err := p.client.Do(req)
	if err != nil {
		return ProxiedImage{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return ProxiedImage{}, fmt.Errorf("preview: image http status %d", resp.StatusCode)
	}

	// Read at most maxImageBytes+1 so any payload exceeding 512 KiB is rejected cleanly.
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxImageBytes+1))
	if err != nil {
		return ProxiedImage{}, err
	}
	if len(data) == 0 {
		return ProxiedImage{}, ErrUnsupportedImageType
	}
	if len(data) > maxImageBytes {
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
	p.cache.Set(cacheKey, img, p.cacheTTL)
	return img, nil
}

// detectImageMIME strictly inspects binary magic headers; Content-Type is never trusted.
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

// decodeWebPDimensions parses VP8 (lossy), VP8L (lossless), and VP8X (extended) headers without external deps.
func decodeWebPDimensions(data []byte) (int, int, error) {
	if len(data) < 20 || string(data[0:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return 0, 0, ErrUnsupportedImageType
	}

	chunkType := string(data[12:16])
	switch chunkType {
	case "VP8 ":
		// Simple lossy bitstream: chunk payload starts at offset 20; 3-byte frame tag + 3-byte start code 0x9d 0x01 0x2a.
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
		// Lossless bitstream: signature 0x2f at offset 20, followed by 28-bit packed (width-1, height-1).
		if len(data) < 25 || data[20] != 0x2f {
			return 0, 0, ErrUnsupportedImageType
		}
		bits := binary.LittleEndian.Uint32(data[21:25])
		width := int(bits&0x3fff) + 1
		height := int((bits>>14)&0x3fff) + 1
		return width, height, nil

	case "VP8X":
		// Extended format: 4-byte flags at 20..23, 24-bit (width-1) at 24..26, 24-bit (height-1) at 27..29.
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
	return strings.HasPrefix(s, "data:image/png;base64,") ||
		strings.HasPrefix(s, "data:image/jpeg;base64,") ||
		strings.HasPrefix(s, "data:image/webp;base64,")
}
