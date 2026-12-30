package github

import (
	"bytes"
	"container/list"
	"context"
	"encoding/base64"
	"encoding/json"
	"html"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// GitHub 正文图片安全代理、bodyHTML 私有附件签名索引与有界 LRU 缓存
// ==============================

const (
	mediaCacheMaxEntries        = 64
	mediaCacheMaxTotalBytes     = 24 * 1024 * 1024 // 24 MiB 纯内存硬预算
	mediaMaxImageBytes          = 4 * 1024 * 1024  // 单图最大接收 4 MiB（与 host.http@v1 上限对齐）
	mediaPositiveTTL            = 30 * time.Minute
	mediaNegativeTTL            = 2 * time.Minute
	mediaNegativeAuthTTL        = 30 * time.Second
	mediaSignedURLMaxEntries    = 512
	mediaSignedURLTTL           = 4 * time.Minute // GitHub private-user-images JWT 通常约 5 分钟有效
	mediaFetchTimeoutMs         = 12000
	mediaResolveMaxBatchURLs    = 8
	mediaResolveBatchTimeout    = 15 * time.Second
	mediaResolveSuccessStaleMs  = 1800000 // 30 分钟
	mediaResolveMaxPayloadBytes = 10 * 1024 * 1024
)

var (
	// 匹配 GitHub user-attachments / repo assets 中的标准 UUID，用于把 Markdown 原始链接精确关联到 bodyHTML 里的 JWT 签名图。
	ghAssetUUIDRe = regexp.MustCompile(`(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	// 从原始 Markdown / HTML 正文中提取 GitHub 附件 URL，用于极端情况下按序兜底配对。
	ghRawAttachmentURLRe = regexp.MustCompile(`https://[a-zA-Z0-9.-]+/(?:user-attachments/assets/[^\s)"'<>]+|[^/\s"'<>]+/[^/\s"'<>]+/assets/[^\s)"'<>]+)`)
	// 解析 bodyHTML 中的 <img ...> 标签（纯标准库正则，零外部 HTML 依赖）。
	htmlImgTagRe   = regexp.MustCompile(`(?is)<img\b[^>]*>`)
	htmlAttrRe     = regexp.MustCompile(`(?is)([a-z0-9:-]+)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>` + "`" + `]+))`)
	svgDangerousRe = regexp.MustCompile(`(?is)<\s*(?:script|foreignobject|iframe|embed|object|applet)\b|javascript\s*:|\bon[a-z]+\s*=`)
)

// 官方允许直接匿名拉取（绝不附带 Authorization/Cookie）的 GitHub 静态与代理图片主机。
var githubDirectImageHosts = map[string]struct{}{
	"avatars.githubusercontent.com":             {},
	"user-images.githubusercontent.com":         {},
	"private-user-images.githubusercontent.com": {},
	"camo.githubusercontent.com":                {},
	"objects.githubusercontent.com":             {},
}

type mediaCacheEntry struct {
	key       string
	dataURL   string
	mimeType  string
	negative  bool
	expiresAt time.Time
	sizeBytes int
}

type signedURLEntry struct {
	key       string
	signedURL string
	expiresAt time.Time
}

type mediaInFlightCall struct {
	done     chan struct{}
	dataURL  string
	mimeType string
	ok       bool
}

// mediaCache 为 Issue / PR / Comment 正文图片提供纯内存 LRU 字节缓存、bodyHTML 签名映射与单飞去重。
type mediaCache struct {
	mu           sync.Mutex
	entries      map[string]*list.Element
	order        *list.List
	totalBytes   int
	signed       map[string]*list.Element
	signedOrder  *list.List
	inFlight     map[string]*mediaInFlightCall
}

func newMediaCache() *mediaCache {
	return &mediaCache{
		entries:     make(map[string]*list.Element),
		order:       list.New(),
		signed:      make(map[string]*list.Element),
		signedOrder: list.New(),
		inFlight:    make(map[string]*mediaInFlightCall),
	}
}

func (c *mediaCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*list.Element)
	c.order = list.New()
	c.totalBytes = 0
	c.signed = make(map[string]*list.Element)
	c.signedOrder = list.New()
	c.inFlight = make(map[string]*mediaInFlightCall)
}

func (c *mediaCache) get(cacheKey string, now time.Time) (dataURL, mimeType string, hit, negative bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[cacheKey]
	if !ok {
		return "", "", false, false
	}
	ent := elem.Value.(*mediaCacheEntry)
	if !ent.expiresAt.IsZero() && now.After(ent.expiresAt) {
		c.removeLocked(elem)
		return "", "", false, false
	}
	c.order.MoveToFront(elem)
	return ent.dataURL, ent.mimeType, true, ent.negative
}

func (c *mediaCache) put(cacheKey, dataURL, mimeType string, negative bool, ttl time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[cacheKey]; ok {
		c.removeLocked(elem)
	}
	sizeBytes := len(cacheKey) + len(dataURL)
	if !negative && sizeBytes > mediaCacheMaxTotalBytes {
		return
	}
	ent := &mediaCacheEntry{
		key:       cacheKey,
		dataURL:   dataURL,
		mimeType:  mimeType,
		negative:  negative,
		expiresAt: now.Add(ttl),
		sizeBytes: sizeBytes,
	}
	elem := c.order.PushFront(ent)
	c.entries[cacheKey] = elem
	c.totalBytes += sizeBytes
	for c.order.Len() > mediaCacheMaxEntries || c.totalBytes > mediaCacheMaxTotalBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
	}
}

func (c *mediaCache) removeLocked(elem *list.Element) {
	ent := elem.Value.(*mediaCacheEntry)
	delete(c.entries, ent.key)
	c.order.Remove(elem)
	c.totalBytes -= ent.sizeBytes
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
}

func (c *mediaCache) putSigned(key, signedURL string, now time.Time) {
	k := strings.TrimSpace(key)
	v := strings.TrimSpace(signedURL)
	if k == "" || v == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.signed[k]; ok {
		delete(c.signed, k)
		c.signedOrder.Remove(elem)
	}
	ent := &signedURLEntry{
		key:       k,
		signedURL: v,
		expiresAt: now.Add(mediaSignedURLTTL),
	}
	elem := c.signedOrder.PushFront(ent)
	c.signed[k] = elem
	for c.signedOrder.Len() > mediaSignedURLMaxEntries {
		back := c.signedOrder.Back()
		if back == nil {
			break
		}
		old := back.Value.(*signedURLEntry)
		delete(c.signed, old.key)
		c.signedOrder.Remove(back)
	}
}

func (c *mediaCache) getSigned(key string, now time.Time) string {
	k := strings.TrimSpace(key)
	if k == "" {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.signed[k]
	if !ok {
		return ""
	}
	ent := elem.Value.(*signedURLEntry)
	if !ent.expiresAt.IsZero() && now.After(ent.expiresAt) {
		delete(c.signed, ent.key)
		c.signedOrder.Remove(elem)
		return ""
	}
	c.signedOrder.MoveToFront(elem)
	return ent.signedURL
}

func (c *mediaCache) deleteSigned(key string) {
	k := strings.TrimSpace(key)
	if k == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.signed[k]; ok {
		delete(c.signed, k)
		c.signedOrder.Remove(elem)
	}
}

// indexBodyHTML 解析 GitHub GraphQL `bodyHTML` 或 REST `body_html` 中的 `<img>` 标签，
// 将两类核心图片映射登记到内存短时索引表（不污染业务切片 JSON 与 ETag）：
// 1. 外部图片：`data-canonical-src="<原始外链>"` -> `src="https://camo.githubusercontent.com/..."`；
// 2. 私有/公开仓库附件：`asset:<uuid>`（以及无法提取 UUID 时的 1:1 位置兜底）-> `src="https://private-user-images.githubusercontent.com/...?jwt=..."`。
func (p *Plugin) indexBodyHTML(rawBody, bodyHTML string) {
	if p == nil || p.images == nil || strings.TrimSpace(bodyHTML) == "" {
		return
	}
	matches := htmlImgTagRe.FindAllString(bodyHTML, -1)
	if len(matches) == 0 {
		return
	}
	now := time.Now()
	var unmatchedPrivateSigned []string
	matchedUUIDs := make(map[string]struct{})
	for _, tag := range matches {
		var srcVal, canonicalVal string
		attrs := htmlAttrRe.FindAllStringSubmatch(tag, -1)
		for _, m := range attrs {
			if len(m) < 5 {
				continue
			}
			name := strings.ToLower(strings.TrimSpace(m[1]))
			val := m[2]
			if val == "" {
				val = m[3]
			}
			if val == "" {
				val = m[4]
			}
			val = strings.TrimSpace(html.UnescapeString(val))
			switch name {
			case "src":
				srcVal = val
			case "data-canonical-src":
				canonicalVal = val
			}
		}
		if srcVal == "" {
			continue
		}
		if !isSafeGitHubSignedOrProxyImageURL(srcVal) {
			continue
		}
		matchedByKey := false
		if canonicalVal != "" {
			p.images.putSigned("canonical:"+canonicalVal, srcVal, now)
			matchedByKey = true
			if uuid := extractGitHubAssetUUID(canonicalVal); uuid != "" {
				p.images.putSigned("asset:"+uuid, srcVal, now)
				matchedUUIDs[uuid] = struct{}{}
			}
		}
		if uuid := extractGitHubAssetUUID(srcVal); uuid != "" {
			p.images.putSigned("asset:"+uuid, srcVal, now)
			matchedUUIDs[uuid] = struct{}{}
			matchedByKey = true
		}
		if !matchedByKey && strings.Contains(strings.ToLower(srcVal), "private-user-images.githubusercontent.com/") {
			unmatchedPrivateSigned = append(unmatchedPrivateSigned, srcVal)
		}
	}
	// 兜底：若存在未能按 UUID 匹配的私有附件签名图，且与 rawBody 中未匹配的附件 URL 数量严格 1:1 一致，则按序建立 canonical 映射。
	if len(unmatchedPrivateSigned) > 0 && strings.TrimSpace(rawBody) != "" {
		rawAttachments := ghRawAttachmentURLRe.FindAllString(rawBody, -1)
		var unmatchedRaw []string
		for _, rawAtt := range rawAttachments {
			if uuid := extractGitHubAssetUUID(rawAtt); uuid != "" {
				if _, ok := matchedUUIDs[uuid]; ok {
					continue
				}
			}
			unmatchedRaw = append(unmatchedRaw, rawAtt)
		}
		if len(unmatchedRaw) == len(unmatchedPrivateSigned) {
			for i, rawAtt := range unmatchedRaw {
				p.images.putSigned("canonical:"+rawAtt, unmatchedPrivateSigned[i], now)
			}
		}
	}
}

func isSafeGitHubSignedOrProxyImageURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.User != nil || !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	if port := u.Port(); port != "" && port != "443" {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	_, ok := githubDirectImageHosts[host]
	return ok
}

func extractGitHubAssetUUID(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	m := ghAssetUUIDRe.FindString(u.Path)
	return strings.ToLower(strings.TrimSpace(m))
}

type resolvedMediaTarget struct {
	fetchURL   string
	cacheKey   string
	sendAuth   bool // 仅对 raw.githubusercontent.com 私有仓文件允许发送 Bearer Token
	signedKey  string
	isFallback bool
}

// resolveMediaFetchTarget 将任意 Markdown 中的图片 URL 归一化为受 `network:*` 白名单保护的合法拉取目标。
func (p *Plugin) resolveMediaFetchTarget(rawURL, ghHost string) (resolvedMediaTarget, bool) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return resolvedMediaTarget{}, false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.User != nil {
		return resolvedMediaTarget{}, false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return resolvedMediaTarget{}, false
	}
	if port := u.Port(); port != "" && port != "443" && port != "80" {
		return resolvedMediaTarget{}, false
	}
	if strings.Contains(u.Path, "..") {
		return resolvedMediaTarget{}, false
	}
	now := time.Now()
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if ghHost == "" {
		ghHost = defaultGitHubHost
	}
	ghHostLower := strings.ToLower(strings.TrimSpace(ghHost))

	// 1. 优先命中 bodyHTML 登记的精确 canonical 映射（覆盖所有经 GitHub Camo 代理的第三方图与徽章，包括 http:// 外链）。
	if p != nil && p.images != nil {
		canonicalKey := "canonical:" + trimmed
		if signed := p.images.getSigned(canonicalKey, now); signed != "" {
			return resolvedMediaTarget{
				fetchURL:  signed,
				cacheKey:  trimmed,
				sendAuth:  false,
				signedKey: canonicalKey,
			}, true
		}
	}

	// 非 canonical 映射 URL 强制要求 HTTPS + 443。
	if scheme != "https" || (u.Port() != "" && u.Port() != "443") {
		return resolvedMediaTarget{}, false
	}

	// 2. GitHub user-attachments / repo assets：优先走 bodyHTML 签发的 JWT 链接（私有仓必备），未命中时允许直连公开仓 302。
	if isGitHubWebAttachmentPath(host, ghHostLower, u.Path) {
		if p != nil && p.images != nil {
			if uuid := extractGitHubAssetUUID(trimmed); uuid != "" {
				assetKey := "asset:" + uuid
				if signed := p.images.getSigned(assetKey, now); signed != "" {
					return resolvedMediaTarget{
						fetchURL:  signed,
						cacheKey:  trimmed,
						sendAuth:  false,
						signedKey: assetKey,
					}, true
				}
			}
		}
		return resolvedMediaTarget{
			fetchURL: trimmed,
			cacheKey: trimmed,
			sendAuth: false,
		}, true
	}

	// 3. 官方静态/签名/Camo 图片主机：直接匿名拉取（绝不附带凭据）。
	if _, ok := githubDirectImageHosts[host]; ok {
		return resolvedMediaTarget{
			fetchURL: trimmed,
			cacheKey: trimmed,
			sendAuth: false,
		}, true
	}

	// 4. raw.githubusercontent.com 仓库原始图片：可携带 Token 读取私有仓图片（跨源重定向由宿主自动剥离凭据）。
	if host == "raw.githubusercontent.com" {
		if u.Path == "" || u.Path == "/" {
			return resolvedMediaTarget{}, false
		}
		return resolvedMediaTarget{
			fetchURL: trimmed,
			cacheKey: trimmed,
			sendAuth: true,
		}, true
	}

	// 5. github.com/<owner>/<repo>/(blob|raw)/<ref>/<path>：规整为 raw.githubusercontent.com 读取实际图像字节（而非 HTML 预览页）。
	if host == defaultGitHubHost {
		if rawTarget, ok := rewriteGitHubBlobToRawURL(u); ok {
			return resolvedMediaTarget{
				fetchURL: rawTarget,
				cacheKey: trimmed,
				sendAuth: true,
			}, true
		}
	}

	return resolvedMediaTarget{}, false
}

func isGitHubWebAttachmentPath(host, ghHost, rawPath string) bool {
	if host != defaultGitHubHost && host != ghHost {
		return false
	}
	clean := strings.TrimPrefix(rawPath, "/")
	if strings.HasPrefix(clean, "user-attachments/assets/") {
		return len(clean) > len("user-attachments/assets/")
	}
	// 旧版仓库附件路径：/<owner>/<repo>/assets/<user_id>/<uuid>
	parts := strings.Split(clean, "/")
	return len(parts) >= 5 && parts[0] != "" && parts[1] != "" && parts[2] == "assets" && parts[3] != "" && parts[4] != ""
}

func rewriteGitHubBlobToRawURL(u *url.URL) (string, bool) {
	if u == nil {
		return "", false
	}
	escaped := u.EscapedPath()
	parts := strings.Split(strings.TrimPrefix(escaped, "/"), "/")
	// /<owner>/<repo>/blob/<ref>/<path...> 或 /<owner>/<repo>/raw/<ref>/<path...>
	if len(parts) < 5 {
		return "", false
	}
	if parts[0] == "" || parts[1] == "" || (parts[2] != "blob" && parts[2] != "raw") || parts[3] == "" {
		return "", false
	}
	rest := strings.Join(parts[3:], "/")
	if strings.TrimSpace(rest) == "" {
		return "", false
	}
	return "https://raw.githubusercontent.com/" + parts[0] + "/" + parts[1] + "/" + rest, true
}

// detectSafeMediaImageMIME 校验 Issue/PR 正文图片字节与 Content-Type：
// 放行 png / jpeg / webp / gif / avif 及经严格脚本/事件黑名单检验的 svg+xml，严拒 HTML 报错页与超限载荷。
func detectSafeMediaImageMIME(raw []byte, headerContentType string) (string, bool) {
	if len(raw) == 0 || len(raw) > mediaMaxImageBytes {
		return "", false
	}
	var declaredMIME string
	if ct := strings.TrimSpace(headerContentType); ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if err != nil {
			return "", false
		}
		declaredMIME = strings.ToLower(strings.TrimSpace(mediaType))
		if declaredMIME == "image/jpg" {
			declaredMIME = "image/jpeg"
		}
		if strings.HasPrefix(declaredMIME, "text/html") {
			return "", false
		}
	}

	magicMIME := detectMagicMediaMIME(raw)
	if magicMIME != "" {
		if declaredMIME != "" && declaredMIME != "application/octet-stream" && declaredMIME != magicMIME {
			return "", false
		}
		return magicMIME, true
	}

	// SVG 徽章（如 shields.io）：严格确认是无脚本/无外嵌对象的纯 SVG 文档。
	if (declaredMIME == "image/svg+xml" || declaredMIME == "" || declaredMIME == "application/octet-stream" || declaredMIME == "text/xml" || declaredMIME == "application/xml") &&
		isSafeStaticSVG(raw) {
		return "image/svg+xml", true
	}
	return "", false
}

func detectMagicMediaMIME(raw []byte) string {
	if m := detectMagicImageMIME(raw); m != "" {
		return m
	}
	if len(raw) >= 6 && (bytes.Equal(raw[:6], []byte("GIF87a")) || bytes.Equal(raw[:6], []byte("GIF89a"))) {
		return "image/gif"
	}
	// AVIF（ISO BMFF ftyp box: offset 4..8 == "ftyp"，兼容主/次 brand 含 avif/avis）
	if len(raw) >= 12 && bytes.Equal(raw[4:8], []byte("ftyp")) {
		window := raw[8:min(len(raw), 32)]
		if bytes.Contains(window, []byte("avif")) || bytes.Contains(window, []byte("avis")) {
			return "image/avif"
		}
	}
	return ""
}

func isSafeStaticSVG(raw []byte) bool {
	if len(raw) == 0 || len(raw) > 512*1024 || !utf8.Valid(raw) {
		return false
	}
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF}))
	if len(trimmed) < 5 || trimmed[0] != '<' {
		return false
	}
	prefix := strings.ToLower(string(trimmed[:min(len(trimmed), 512)]))
	if !strings.Contains(prefix, "<svg") {
		return false
	}
	if strings.Contains(prefix, "<html") || strings.Contains(prefix, "<!doctype html") {
		return false
	}
	return !svgDangerousRe.Match(trimmed)
}

// fetchMediaImageDataURL 通过 `host.HttpFetch` 安全拉取 GitHub 正文图片并编码为 `data:image/*;base64,...`，
// 内部完成单飞去重与 LRU 缓存，等待网络期间绝不持有缓存锁或插件全局锁。
func (p *Plugin) fetchMediaImageDataURL(ctx context.Context, host *pluginsdk.HostClient, rawURL string) (string, string, bool) {
	if p == nil || p.images == nil || host == nil {
		return "", "", false
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	target, ok := p.resolveMediaFetchTarget(rawURL, ghHost)
	if !ok {
		return "", "", false
	}

	now := time.Now()
	p.images.mu.Lock()
	if elem, ok := p.images.entries[target.cacheKey]; ok {
		ent := elem.Value.(*mediaCacheEntry)
		if !ent.expiresAt.IsZero() && now.After(ent.expiresAt) {
			p.images.removeLocked(elem)
		} else {
			p.images.order.MoveToFront(elem)
			dataURL, mimeType, negative := ent.dataURL, ent.mimeType, ent.negative
			p.images.mu.Unlock()
			if negative {
				return "", "", false
			}
			return dataURL, mimeType, true
		}
	}
	if call, waiting := p.images.inFlight[target.cacheKey]; waiting {
		p.images.mu.Unlock()
		select {
		case <-call.done:
			return call.dataURL, call.mimeType, call.ok
		case <-ctx.Done():
			return "", "", false
		}
	}
	call := &mediaInFlightCall{done: make(chan struct{})}
	p.images.inFlight[target.cacheKey] = call
	p.images.mu.Unlock()

	go func() {
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(mediaFetchTimeoutMs)*time.Millisecond)
		dataURL, mimeType, statusCode, fetched := p.doFetchSingleMediaImage(fetchCtx, host, target)
		cancel()

		if fetched {
			p.images.put(target.cacheKey, dataURL, mimeType, false, mediaPositiveTTL, time.Now())
		} else {
			negTTL := mediaNegativeTTL
			if target.signedKey != "" && (statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden) {
				p.images.deleteSigned(target.signedKey)
				negTTL = mediaNegativeAuthTTL
			}
			p.images.put(target.cacheKey, "", "", true, negTTL, time.Now())
		}

		p.images.mu.Lock()
		call.dataURL = dataURL
		call.mimeType = mimeType
		call.ok = fetched
		delete(p.images.inFlight, target.cacheKey)
		close(call.done)
		p.images.mu.Unlock()
	}()

	select {
	case <-call.done:
		return call.dataURL, call.mimeType, call.ok
	case <-ctx.Done():
		return "", "", false
	}
}

func (p *Plugin) doFetchSingleMediaImage(ctx context.Context, host *pluginsdk.HostClient, target resolvedMediaTarget) (string, string, int32, bool) {
	sendOnce := func(fetchURL string, withAuth bool) (*pluginv1.HttpFetchResponse, error) {
		headers := map[string]string{
			"Accept":     "image/avif,image/webp,image/png,image/jpeg,image/gif,image/svg+xml,*/*;q=0.8",
			"User-Agent": githubUserAgent,
		}
		if withAuth {
			if tok, hasTok := p.readToken(ctx, host); hasTok && tok != "" {
				headers["Authorization"] = "Bearer " + tok
			}
		}
		return host.HttpFetch(ctx, &pluginv1.HttpFetchRequest{
			Method:    http.MethodGet,
			Url:       fetchURL,
			Headers:   headers,
			TimeoutMs: mediaFetchTimeoutMs,
		})
	}

	resp, err := sendOnce(target.fetchURL, target.sendAuth)
	// raw.githubusercontent.com 携带权限不足的 Token 访问公开仓时可能返回 401/403/404，降级匿名重试一次。
	if target.sendAuth && (err == nil && resp != nil && (resp.GetStatusCode() == http.StatusUnauthorized || resp.GetStatusCode() == http.StatusForbidden || resp.GetStatusCode() == http.StatusNotFound)) {
		if retryResp, retryErr := sendOnce(target.fetchURL, false); retryErr == nil && retryResp != nil && retryResp.GetStatusCode() == http.StatusOK {
			resp = retryResp
			err = nil
		}
	}
	if err != nil || resp == nil {
		return "", "", 0, false
	}
	statusCode := resp.GetStatusCode()
	if statusCode != http.StatusOK || resp.GetErrorMessage() != "" {
		return "", "", statusCode, false
	}
	body := resp.GetBody()
	if len(body) == 0 || len(body) > mediaMaxImageBytes {
		return "", "", statusCode, false
	}
	var headerCT string
	for k, v := range resp.GetHeaders() {
		if strings.EqualFold(k, "Content-Type") {
			headerCT = v
			break
		}
	}
	mimeType, valid := detectSafeMediaImageMIME(body, headerCT)
	if !valid {
		return "", "", statusCode, false
	}
	encoded := "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(body)
	return encoded, mimeType, statusCode, true
}

// queryImagesResolveSlice 处理 `QueryData("images:resolve")`，
// 支持单图 `{ "url": "..." }` 与小批 `{ "urls": [...] }` 两种调用，将 GitHub 正文图片经安全白名单代理转为 `data:image/*`。
func (p *Plugin) queryImagesResolveSlice(ctx context.Context, host *pluginsdk.HostClient, paramsJSON string) (any, uint32, error) {
	var params struct {
		URL  string   `json:"url"`
		URLs []string `json:"urls"`
	}
	if trimmed := strings.TrimSpace(paramsJSON); trimmed != "" {
		_ = json.Unmarshal([]byte(trimmed), &params)
	}

	singleURL := strings.TrimSpace(params.URL)
	if singleURL != "" && len(params.URLs) == 0 {
		dataURL, mimeType, ok := p.fetchMediaImageDataURL(ctx, host, singleURL)
		if !ok || dataURL == "" {
			return uncacheableSlicePayload{
				payload: map[string]any{
					"url": singleURL,
					"ok":  false,
				},
			}, 0, nil
		}
		return map[string]any{
			"url":      singleURL,
			"ok":       true,
			"dataUrl":  dataURL,
			"mimeType": mimeType,
		}, mediaResolveSuccessStaleMs, nil
	}

	dedup := make([]string, 0, min(len(params.URLs), mediaResolveMaxBatchURLs))
	seen := make(map[string]struct{}, len(params.URLs))
	for _, raw := range params.URLs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		dedup = append(dedup, trimmed)
		if len(dedup) >= mediaResolveMaxBatchURLs {
			break
		}
	}
	if len(dedup) == 0 {
		return map[string]any{"images": map[string]string{}}, mediaResolveSuccessStaleMs, nil
	}

	batchCtx, cancel := context.WithTimeout(ctx, mediaResolveBatchTimeout)
	defer cancel()

	type itemResult struct {
		rawURL  string
		dataURL string
		ok      bool
	}
	results := make([]itemResult, len(dedup))
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for i, rawURL := range dedup {
		wg.Add(1)
		go func(idx int, target string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-batchCtx.Done():
				results[idx] = itemResult{rawURL: target}
				return
			}
			dataURL, _, ok := p.fetchMediaImageDataURL(batchCtx, host, target)
			results[idx] = itemResult{rawURL: target, dataURL: dataURL, ok: ok}
		}(i, rawURL)
	}
	wg.Wait()

	images := make(map[string]string, len(dedup))
	totalBytes := 32
	partial := false
	failedCount := 0
	for _, item := range results {
		if !item.ok || item.dataURL == "" {
			failedCount++
			continue
		}
		entryCost := len(item.rawURL) + len(item.dataURL) + 8
		if totalBytes+entryCost > mediaResolveMaxPayloadBytes {
			partial = true
			continue
		}
		images[item.rawURL] = item.dataURL
		totalBytes += entryCost
	}

	res := map[string]any{"images": images}
	if partial {
		res["partial"] = true
	}
	if failedCount > 0 || partial {
		return uncacheableSlicePayload{payload: res}, 0, nil
	}
	return res, mediaResolveSuccessStaleMs, nil
}
