package github

import (
	"bytes"
	"container/list"
	"context"
	"encoding/base64"
	"encoding/json"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 头像安全代理、纯内存 LRU 缓存与有界批量解析（design/0078 §9.3、BUG 0203）
// ==============================

const (
	avatarCacheMaxEntries            = 256
	avatarCacheMaxTotalBytes         = 4 * 1024 * 1024 // 4 MiB 纯内存硬预算
	avatarMaxImageBytes              = 64 * 1024       // 单图接收与缓存准入上限（64 KiB）
	avatarAccountStorageMaxJSONBytes = 32 * 1024       // host.storage@v1 账号头像单值软上限（远低于 64 KiB 硬上限）
	avatarPositiveTTL                = 6 * time.Hour
	avatarNegativeTTL                = 5 * time.Minute
	avatarFetchTimeoutMs             = 3000
	avatarResolveMaxURLs             = 32
	avatarResolveConcurrency         = 4
	avatarResolveBatchTimeout        = 4 * time.Second
	avatarResolveMaxPayloadBytes     = 512 * 1024
	avatarLinkCardBudget             = 800 * time.Millisecond
	avatarAccountFetchBudget         = 1500 * time.Millisecond
	avatarResolveSuccessStaleMs      = 3600000
	avatarAccountSelfToken           = "account:self"
	avatarAccountSettingPrefix       = "account_avatar:"
	accountLoginSettingPrefix        = "account_login:"
	avatarOfficialHost               = "avatars.githubusercontent.com"
)

type avatarCacheEntry struct {
	key       string
	dataURL   string
	negative  bool
	expiresAt time.Time
	sizeBytes int
}

type avatarInFlightCall struct {
	done    chan struct{}
	dataURL string
	ok      bool
}

// avatarCache 为纯标准库实现的有界内存 LRU 缓存与并发去重器（不引入外部同步依赖，网络等待期间不持锁）。
type avatarCache struct {
	mu             sync.Mutex
	entries        map[string]*list.Element
	order          *list.List
	totalBytes     int
	inFlight       map[string]*avatarInFlightCall
	accountAvatars map[string]string // key = lower(host) + "|" + lower(login) -> dataURL
	accountLogins  map[string]string // key = lower(host) -> login
}

func newAvatarCache() *avatarCache {
	return &avatarCache{
		entries:        make(map[string]*list.Element),
		order:          list.New(),
		inFlight:       make(map[string]*avatarInFlightCall),
		accountAvatars: make(map[string]string),
		accountLogins:  make(map[string]string),
	}
}

func (c *avatarCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*list.Element)
	c.order = list.New()
	c.totalBytes = 0
	c.inFlight = make(map[string]*avatarInFlightCall)
	c.accountAvatars = make(map[string]string)
	c.accountLogins = make(map[string]string)
}

func (c *avatarCache) get(normURL string, now time.Time) (dataURL string, hit bool, negative bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[normURL]
	if !ok {
		return "", false, false
	}
	ent := elem.Value.(*avatarCacheEntry)
	if !ent.expiresAt.IsZero() && now.After(ent.expiresAt) {
		c.removeLocked(elem)
		return "", false, false
	}
	c.order.MoveToFront(elem)
	return ent.dataURL, true, ent.negative
}

func (c *avatarCache) put(normURL, dataURL string, negative bool, ttl time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[normURL]; ok {
		c.removeLocked(elem)
	}
	sizeBytes := len(normURL) + len(dataURL)
	if !negative && sizeBytes > avatarCacheMaxTotalBytes {
		return
	}
	ent := &avatarCacheEntry{
		key:       normURL,
		dataURL:   dataURL,
		negative:  negative,
		expiresAt: now.Add(ttl),
		sizeBytes: sizeBytes,
	}
	elem := c.order.PushFront(ent)
	c.entries[normURL] = elem
	c.totalBytes += sizeBytes
	for c.order.Len() > avatarCacheMaxEntries || c.totalBytes > avatarCacheMaxTotalBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
	}
}

func (c *avatarCache) removeLocked(elem *list.Element) {
	ent := elem.Value.(*avatarCacheEntry)
	delete(c.entries, ent.key)
	c.order.Remove(elem)
	c.totalBytes -= ent.sizeBytes
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
}

func (c *avatarCache) getAccountAvatar(ghHost, login string) string {
	k := accountAvatarMemoryKey(ghHost, login)
	if k == "" {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.accountAvatars[k]
}

func (c *avatarCache) setAccountAvatar(ghHost, login, dataURL string) {
	k := accountAvatarMemoryKey(ghHost, login)
	if k == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if dataURL == "" {
		delete(c.accountAvatars, k)
		return
	}
	c.accountAvatars[k] = dataURL
}

func (c *avatarCache) getAccountLogin(ghHost string) string {
	h := normalizeAccountLoginHostKey(ghHost)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.accountLogins[h]
}

func (c *avatarCache) setAccountLogin(ghHost, login string) {
	h := normalizeAccountLoginHostKey(ghHost)
	clean := strings.TrimPrefix(strings.TrimSpace(login), "@")
	c.mu.Lock()
	defer c.mu.Unlock()
	if clean == "" {
		delete(c.accountLogins, h)
		return
	}
	c.accountLogins[h] = clean
}

func normalizeAccountLoginHostKey(ghHost string) string {
	h := strings.ToLower(strings.TrimSpace(ghHost))
	if h == "" {
		return defaultGitHubHost
	}
	return h
}

func accountLoginSettingKey(ghHost string) string {
	key := accountLoginSettingPrefix + normalizeAccountLoginHostKey(ghHost)
	if len(key) > 128 {
		return ""
	}
	return key
}

func accountAvatarMemoryKey(ghHost, login string) string {
	l := strings.ToLower(strings.TrimSpace(login))
	if l == "" {
		return ""
	}
	h := strings.ToLower(strings.TrimSpace(ghHost))
	if h == "" {
		h = defaultGitHubHost
	}
	return h + "|" + l
}

func accountAvatarSettingKey(ghHost, login string) string {
	l := strings.ToLower(strings.TrimSpace(login))
	if l == "" {
		return ""
	}
	h := strings.ToLower(strings.TrimSpace(ghHost))
	if h == "" {
		h = defaultGitHubHost
	}
	key := avatarAccountSettingPrefix + h + ":" + l
	if len(key) > 128 {
		return ""
	}
	return key
}

// normalizeGitHubAvatarURL 校验并规整头像 URL：首版仅放行官方 `avatars.githubusercontent.com` HTTPS 地址，
// 自动附加/重写 `s=64` 缩略图参数，绝不放宽泛域名或非标准端口。
func normalizeGitHubAvatarURL(rawURL string) (string, bool) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.User != nil {
		return "", false
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return "", false
	}
	if port := u.Port(); port != "" && port != "443" {
		return "", false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host != avatarOfficialHost {
		return "", false
	}
	if u.Path == "" || u.Path == "/" || strings.Contains(u.Path, "..") {
		return "", false
	}
	q := u.Query()
	cleanQ := url.Values{}
	if v := strings.TrimSpace(q.Get("v")); v != "" {
		cleanQ.Set("v", v)
	}
	cleanQ.Set("s", "64")
	u.Scheme = "https"
	u.Host = avatarOfficialHost
	u.RawQuery = cleanQ.Encode()
	u.Fragment = ""
	return u.String(), true
}

// detectSafeAvatarMIME 通过文件头魔数与声明 Content-Type 双重校验，
// 全链路统一仅放行 `image/png`、`image/jpeg`、`image/webp`（严拒 `image/svg+xml` 与 `image/gif`）。
func detectSafeAvatarMIME(raw []byte, headerContentType string) (string, bool) {
	if len(raw) == 0 || len(raw) > avatarMaxImageBytes {
		return "", false
	}
	magicMIME := detectMagicImageMIME(raw)
	if magicMIME == "" {
		return "", false
	}
	// 用标准库再次校验嗅探结果，防伪装文本/SVG。
	sniffed := http.DetectContentType(raw)
	if sniffed != magicMIME {
		return "", false
	}
	if ct := strings.TrimSpace(headerContentType); ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if err != nil {
			return "", false
		}
		lower := strings.ToLower(strings.TrimSpace(mediaType))
		if lower == "image/jpg" {
			lower = "image/jpeg"
		}
		switch lower {
		case "image/png", "image/jpeg", "image/webp":
			if lower != magicMIME {
				return "", false
			}
		case "application/octet-stream":
			// 仅在字节魔数与 http.DetectContentType 双重确认安全图片后放行二进制通用头。
		default:
			return "", false
		}
	}
	return magicMIME, true
}

func detectMagicImageMIME(raw []byte) string {
	if len(raw) >= 8 && bytes.Equal(raw[:8], []byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}) {
		return "image/png"
	}
	if len(raw) >= 3 && raw[0] == 0xFF && raw[1] == 0xD8 && raw[2] == 0xFF {
		return "image/jpeg"
	}
	if len(raw) >= 12 && bytes.Equal(raw[:4], []byte("RIFF")) && bytes.Equal(raw[8:12], []byte("WEBP")) {
		return "image/webp"
	}
	return ""
}

func isValidSafeAvatarDataURL(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	var (
		prefix string
		mimeT  string
	)
	switch {
	case strings.HasPrefix(trimmed, "data:image/png;base64,"):
		prefix = "data:image/png;base64,"
		mimeT = "image/png"
	case strings.HasPrefix(trimmed, "data:image/jpeg;base64,"):
		prefix = "data:image/jpeg;base64,"
		mimeT = "image/jpeg"
	case strings.HasPrefix(trimmed, "data:image/webp;base64,"):
		prefix = "data:image/webp;base64,"
		mimeT = "image/webp"
	default:
		return false
	}
	b64 := trimmed[len(prefix):]
	if b64 == "" || len(b64) > base64.StdEncoding.EncodedLen(avatarMaxImageBytes) {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return false
	}
	actual, ok := detectSafeAvatarMIME(decoded, mimeT)
	return ok && actual == mimeT
}

// lookupCachedAvatarDataURL 0ms 同步读取纯内存 LRU 正缓存，绝不发网络请求阻塞首屏。
func (p *Plugin) lookupCachedAvatarDataURL(rawURL string) string {
	if p == nil || p.avatars == nil {
		return ""
	}
	normURL, ok := normalizeGitHubAvatarURL(rawURL)
	if !ok {
		return ""
	}
	dataURL, hit, negative := p.avatars.get(normURL, time.Now())
	if !hit || negative {
		return ""
	}
	return dataURL
}

// buildCachedAvatarMap 从纯内存 LRU 汇总已命中的头像映射（按原始 URL 键单次去重，零阻塞）。
func (p *Plugin) buildCachedAvatarMap(urls ...string) map[string]string {
	if p == nil || p.avatars == nil || len(urls) == 0 {
		return nil
	}
	var out map[string]string
	for _, raw := range urls {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if out != nil {
			if _, exists := out[trimmed]; exists {
				continue
			}
		}
		if dataURL := p.lookupCachedAvatarDataURL(trimmed); dataURL != "" {
			if out == nil {
				out = make(map[string]string)
			}
			out[trimmed] = dataURL
		}
	}
	return out
}

// fetchAvatarDataURL 经独立无凭据 `host.HttpFetch` 拉取头像并缓存为安全 `data:image/(png|jpeg|webp)`。
// 使用纯标准库 in-flight map 防止并发惊群，网络等待期间绝不持有缓存锁或插件全局锁。
func (p *Plugin) fetchAvatarDataURL(ctx context.Context, host *pluginsdk.HostClient, rawURL string) (string, bool) {
	if p == nil || p.avatars == nil || host == nil {
		return "", false
	}
	normURL, ok := normalizeGitHubAvatarURL(rawURL)
	if !ok {
		return "", false
	}
	now := time.Now()
	if dataURL, hit, negative := p.avatars.get(normURL, now); hit {
		if negative {
			return "", false
		}
		return dataURL, true
	}

	p.avatars.mu.Lock()
	if call, waiting := p.avatars.inFlight[normURL]; waiting {
		p.avatars.mu.Unlock()
		select {
		case <-call.done:
			return call.dataURL, call.ok
		case <-ctx.Done():
			return "", false
		}
	}
	call := &avatarInFlightCall{done: make(chan struct{})}
	p.avatars.inFlight[normURL] = call
	p.avatars.mu.Unlock()

	// 共享 in-flight 拉取与单个短预算调用方（如 800ms LinkCard）的取消信号解耦，
	// 仅受独立 3s 上限约束，避免短预算超时连带取消并发 avatars:resolve 并确保缓存顺利预热。
	go func() {
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(avatarFetchTimeoutMs)*time.Millisecond)
		dataURL, fetched := p.doFetchSingleAvatar(fetchCtx, host, normURL)
		cancel()

		if fetched {
			p.avatars.put(normURL, dataURL, false, avatarPositiveTTL, time.Now())
		} else {
			p.avatars.put(normURL, "", true, avatarNegativeTTL, time.Now())
		}

		p.avatars.mu.Lock()
		call.dataURL = dataURL
		call.ok = fetched
		delete(p.avatars.inFlight, normURL)
		close(call.done)
		p.avatars.mu.Unlock()
	}()

	select {
	case <-call.done:
		return call.dataURL, call.ok
	case <-ctx.Done():
		return "", false
	}
}

// doFetchSingleAvatar 执行单次无凭据头像拉取（严禁附带 Authorization / Cookie / Proxy-Authorization），
// 并在插件层强制执行 <= 64 KiB 接收准入与 png/jpeg/webp 魔数+MIME 双重校验。
func (p *Plugin) doFetchSingleAvatar(ctx context.Context, host *pluginsdk.HostClient, normURL string) (string, bool) {
	resp, err := host.HttpFetch(ctx, &pluginv1.HttpFetchRequest{
		Method: http.MethodGet,
		Url:    normURL,
		Headers: map[string]string{
			"Accept":     "image/webp,image/png,image/jpeg",
			"User-Agent": githubUserAgent,
		},
		TimeoutMs: avatarFetchTimeoutMs,
	})
	if err != nil || resp == nil {
		return "", false
	}
	if resp.GetStatusCode() != http.StatusOK || resp.GetErrorMessage() != "" {
		return "", false
	}
	body := resp.GetBody()
	if len(body) == 0 || len(body) > avatarMaxImageBytes {
		return "", false
	}
	var headerCT string
	for k, v := range resp.GetHeaders() {
		if strings.EqualFold(k, "Content-Type") {
			headerCT = v
			break
		}
	}
	mimeType, valid := detectSafeAvatarMIME(body, headerCT)
	if !valid {
		return "", false
	}
	encoded := "data:" + mimeType + ";base64," + base64.StdEncoding.EncodeToString(body)
	return encoded, true
}

// resolveAvatarForLinkCard 为 LinkCard 提供有界短预算（<= 800ms）头像解析，优先 0ms 读 LRU，严守 link.card@v1 3s 超时。
func (p *Plugin) resolveAvatarForLinkCard(ctx context.Context, host *pluginsdk.HostClient, rawURL string) string {
	if cached := p.lookupCachedAvatarDataURL(rawURL); cached != "" {
		return cached
	}
	if host == nil || strings.TrimSpace(rawURL) == "" {
		return ""
	}
	budgetCtx, cancel := context.WithTimeout(ctx, avatarLinkCardBudget)
	defer cancel()
	dataURL, ok := p.fetchAvatarDataURL(budgetCtx, host, rawURL)
	if !ok {
		return ""
	}
	return dataURL
}

// cacheAccountAvatar 拉取并缓存当前登录账号的头像，同时按 <= 32 KiB 最终 JSON 预算可选持久化到 host.storage@v1。
func (p *Plugin) cacheAccountAvatar(ctx context.Context, host *pluginsdk.HostClient, ghHost, login, avatarURL string) string {
	if p == nil || p.avatars == nil || strings.TrimSpace(login) == "" || strings.TrimSpace(avatarURL) == "" {
		return ""
	}
	budgetCtx, cancel := context.WithTimeout(ctx, avatarAccountFetchBudget)
	defer cancel()
	dataURL, ok := p.fetchAvatarDataURL(budgetCtx, host, avatarURL)
	if !ok || dataURL == "" {
		return ""
	}
	p.avatars.setAccountAvatar(ghHost, login, dataURL)
	if host != nil {
		if settingKey := accountAvatarSettingKey(ghHost, login); settingKey != "" {
			if raw, err := json.Marshal(dataURL); err == nil && len(raw) <= avatarAccountStorageMaxJSONBytes {
				_, _ = host.Storage().SetSetting(budgetCtx, &pluginv1.SetSettingRequest{
					Key:       settingKey,
					ValueJson: string(raw),
				})
			}
		}
	}
	return dataURL
}

// lookupAccountAvatarCached 零网络阻塞读取当前账号已缓存头像（先内存后本机 host.storage@v1）。
func (p *Plugin) lookupAccountAvatarCached(ctx context.Context, host *pluginsdk.HostClient, ghHost, login string) string {
	if p == nil || p.avatars == nil || strings.TrimSpace(login) == "" {
		return ""
	}
	if dataURL := p.avatars.getAccountAvatar(ghHost, login); dataURL != "" {
		return dataURL
	}
	if host == nil {
		return ""
	}
	settingKey := accountAvatarSettingKey(ghHost, login)
	if settingKey == "" {
		return ""
	}
	raw, found, err := host.Storage().GetSetting(ctx, settingKey)
	if err != nil || !found {
		return ""
	}
	val := parseSettingString(raw)
	if !isValidSafeAvatarDataURL(val) {
		return ""
	}
	p.avatars.setAccountAvatar(ghHost, login, val)
	return val
}

func (p *Plugin) clearAccountAvatar(ctx context.Context, host *pluginsdk.HostClient, ghHost, login string) {
	if p == nil || p.avatars == nil || strings.TrimSpace(login) == "" {
		return
	}
	p.avatars.setAccountAvatar(ghHost, login, "")
	if host != nil {
		if settingKey := accountAvatarSettingKey(ghHost, login); settingKey != "" {
			_, _ = host.Storage().DeleteSetting(ctx, &pluginv1.DeleteSettingRequest{Key: settingKey})
		}
	}
}

// rememberAccountLogin 缓存当前已登录账号的公开登录名（仅存用户名，不含任何令牌），
// 供手动 PAT / 旧凭据未写 account_login 元数据时在顶栏直接展示真实 `@login` 而非「已连接」。
func (p *Plugin) rememberAccountLogin(ctx context.Context, host *pluginsdk.HostClient, ghHost, login string) {
	clean := strings.TrimPrefix(strings.TrimSpace(login), "@")
	if p == nil || p.avatars == nil || clean == "" {
		return
	}
	p.avatars.setAccountLogin(ghHost, clean)
	if host != nil {
		if settingKey := accountLoginSettingKey(ghHost); settingKey != "" {
			if raw, err := json.Marshal(clean); err == nil {
				_, _ = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
					Key:       settingKey,
					ValueJson: string(raw),
				})
			}
		}
	}
}

// lookupAccountLoginCached 零网络阻塞读取已缓存的当前账号公开登录名（先内存后本机 host.storage@v1）。
func (p *Plugin) lookupAccountLoginCached(ctx context.Context, host *pluginsdk.HostClient, ghHost string) string {
	if p == nil || p.avatars == nil {
		return ""
	}
	if login := p.avatars.getAccountLogin(ghHost); login != "" {
		return login
	}
	if host == nil {
		return ""
	}
	settingKey := accountLoginSettingKey(ghHost)
	if settingKey == "" {
		return ""
	}
	raw, found, err := host.Storage().GetSetting(ctx, settingKey)
	if err != nil || !found {
		return ""
	}
	val := strings.TrimPrefix(strings.TrimSpace(parseSettingString(raw)), "@")
	if val == "" {
		return ""
	}
	p.avatars.setAccountLogin(ghHost, val)
	return val
}

func (p *Plugin) clearAccountLogin(ctx context.Context, host *pluginsdk.HostClient, ghHost string) {
	if p == nil || p.avatars == nil {
		return
	}
	p.avatars.setAccountLogin(ghHost, "")
	if host != nil {
		if settingKey := accountLoginSettingKey(ghHost); settingKey != "" {
			_, _ = host.Storage().DeleteSetting(ctx, &pluginv1.DeleteSettingRequest{Key: settingKey})
		}
	}
}

// resolveCurrentAccountIdentity 在已登录但本地元数据缺失登录名（如手动 PAT 或宿主机 gh 未写 login）时，
// 在有界预算内执行一次可失败降级的 `/user` 查询，同步补全并缓存账号登录名与头像。
func (p *Plugin) resolveCurrentAccountIdentity(ctx context.Context, host *pluginsdk.HostClient, ghHost string) (string, string) {
	if p == nil || host == nil {
		return "", ""
	}
	tok, ok := p.readToken(ctx, host)
	if !ok || tok == "" {
		return "", ""
	}
	tokenFP := tokenCacheFingerprint(tok, true)
	if _, inCooldown := p.lookupActiveRateLimitCooldown(ghHost, tokenFP, time.Now()); inCooldown {
		return "", ""
	}
	budgetCtx, cancel := context.WithTimeout(ctx, avatarAccountFetchBudget)
	defer cancel()
	user, _, err := p.fetchAuthenticatedUserWithToken(budgetCtx, host, ghHost, tok)
	if err != nil || user == nil {
		return "", ""
	}
	resolvedLogin := strings.TrimPrefix(strings.TrimSpace(user.Login), "@")
	if resolvedLogin != "" {
		p.rememberAccountLogin(budgetCtx, host, ghHost, resolvedLogin)
	}
	avatarDataURL := ""
	if resolvedLogin != "" && strings.TrimSpace(user.AvatarURL) != "" {
		avatarDataURL = p.cacheAccountAvatar(budgetCtx, host, ghHost, resolvedLogin, user.AvatarURL)
	}
	return resolvedLogin, avatarDataURL
}

// resolveCurrentAccountAvatar 在已登录但未缓存头像（如宿主机 `gh` CLI 自动复用）时，
// 执行一次可失败降级的 `/user` + 头像代理补全。
func (p *Plugin) resolveCurrentAccountAvatar(ctx context.Context, host *pluginsdk.HostClient) string {
	if p == nil || host == nil {
		return ""
	}
	configured, meta := p.readAccountStatus(ctx, host)
	if !configured {
		return ""
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	login := ""
	if meta != nil {
		if h := strings.TrimSpace(meta.GetHost()); h != "" {
			ghHost = h
		}
		login = strings.TrimSpace(meta.GetAccountLogin())
	}
	if login == "" {
		login = p.lookupAccountLoginCached(ctx, host, ghHost)
	}
	if login != "" {
		if cached := p.lookupAccountAvatarCached(ctx, host, ghHost, login); cached != "" {
			return cached
		}
	}
	tok, ok := p.readToken(ctx, host)
	if !ok || tok == "" {
		return ""
	}
	budgetCtx, cancel := context.WithTimeout(ctx, avatarAccountFetchBudget)
	defer cancel()
	user, _, err := p.fetchAuthenticatedUserWithToken(budgetCtx, host, ghHost, tok)
	if err != nil || user == nil || strings.TrimSpace(user.AvatarURL) == "" {
		return ""
	}
	resolvedLogin := firstNonEmpty(strings.TrimSpace(user.Login), login)
	if resolvedLogin == "" {
		return ""
	}
	p.rememberAccountLogin(budgetCtx, host, ghHost, resolvedLogin)
	return p.cacheAccountAvatar(ctx, host, ghHost, resolvedLogin, user.AvatarURL)
}

// queryAvatarsResolveSlice 处理 `QueryData("avatars:resolve")`，
// 在单批 <= 32 去重 URL、并发度 4、整批 <= 4s 与响应体 <= 512 KiB 预算内批量解析并返回安全 `data:image/*`。
func (p *Plugin) queryAvatarsResolveSlice(ctx context.Context, host *pluginsdk.HostClient, paramsJSON string) (any, uint32, error) {
	var params struct {
		URLs []string `json:"urls"`
	}
	if trimmed := strings.TrimSpace(paramsJSON); trimmed != "" {
		_ = json.Unmarshal([]byte(trimmed), &params)
	}
	dedup := make([]string, 0, min(len(params.URLs), avatarResolveMaxURLs))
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
		if len(dedup) >= avatarResolveMaxURLs {
			break
		}
	}
	if len(dedup) == 0 {
		return map[string]any{"avatars": map[string]string{}}, avatarResolveSuccessStaleMs, nil
	}

	batchCtx, cancel := context.WithTimeout(ctx, avatarResolveBatchTimeout)
	defer cancel()

	type resolvedItem struct {
		rawURL  string
		dataURL string
		ok      bool
	}
	results := make([]resolvedItem, len(dedup))
	sem := make(chan struct{}, avatarResolveConcurrency)
	var wg sync.WaitGroup

	for i, rawURL := range dedup {
		// 先检查 0ms 内存命中，避免占并发槽。
		if rawURL != avatarAccountSelfToken {
			if cached := p.lookupCachedAvatarDataURL(rawURL); cached != "" {
				results[i] = resolvedItem{rawURL: rawURL, dataURL: cached, ok: true}
				continue
			}
		}
		wg.Add(1)
		go func(idx int, target string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-batchCtx.Done():
				results[idx] = resolvedItem{rawURL: target}
				return
			}
			if target == avatarAccountSelfToken {
				dataURL := p.resolveCurrentAccountAvatar(batchCtx, host)
				results[idx] = resolvedItem{rawURL: target, dataURL: dataURL, ok: dataURL != ""}
				return
			}
			dataURL, ok := p.fetchAvatarDataURL(batchCtx, host, target)
			results[idx] = resolvedItem{rawURL: target, dataURL: dataURL, ok: ok}
		}(i, rawURL)
	}
	wg.Wait()

	avatars := make(map[string]string, len(dedup))
	totalBytes := 32
	partial := false
	failedCount := 0
	for _, item := range results {
		if !item.ok || item.dataURL == "" {
			failedCount++
			continue
		}
		entryCost := len(item.rawURL) + len(item.dataURL) + 8
		if totalBytes+entryCost > avatarResolveMaxPayloadBytes {
			partial = true
			continue
		}
		avatars[item.rawURL] = item.dataURL
		totalBytes += entryCost
	}

	res := map[string]any{
		"avatars": avatars,
	}
	if partial {
		res["partial"] = true
	}
	if failedCount > 0 || partial {
		// 存在失败或预算截断时不赋予 1 小时前端长缓存，由后端 5 分钟负缓存控制重试节奏。
		return uncacheableSlicePayload{payload: res}, 0, nil
	}
	return res, avatarResolveSuccessStaleMs, nil
}
