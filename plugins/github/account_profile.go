package github

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 账号基础档案与 GitHub API 额度实时观测（account:profile 懒加载切片 + 响应头被动采集）
// ==============================

const (
	accountProfileStaleMs   = 15000
	maxRateLimitScopeGroups = 16
)

// ghRateLimitBucket 表示单个 GitHub API 资源桶（core / graphql / search）的配额快照。
type ghRateLimitBucket struct {
	Resource  string `json:"resource"`
	Limit     int    `json:"limit"`
	Remaining int    `json:"remaining"`
	Used      int    `json:"used"`
	ResetUnix int64  `json:"resetUnix"`
}

// ghAuthenticatedUserProfile 映射 GET /user 返回的扩展个人档案字段。
type ghAuthenticatedUserProfile struct {
	Login             string `json:"login"`
	Name              string `json:"name,omitempty"`
	AvatarURL         string `json:"avatar_url,omitempty"`
	HTMLURL           string `json:"html_url,omitempty"`
	Bio               string `json:"bio,omitempty"`
	Company           string `json:"company,omitempty"`
	Location          string `json:"location,omitempty"`
	Email             string `json:"email,omitempty"`
	PublicRepos       int    `json:"public_repos"`
	TotalPrivateRepos int    `json:"total_private_repos"`
	Followers         int    `json:"followers"`
	Following         int    `json:"following"`
}

type ghRateLimitAPIResponse struct {
	Resources struct {
		Core    *ghRateLimitAPIBucket `json:"core"`
		GraphQL *ghRateLimitAPIBucket `json:"graphql"`
		Search  *ghRateLimitAPIBucket `json:"search"`
	} `json:"resources"`
	Rate *ghRateLimitAPIBucket `json:"rate"`
}

type ghRateLimitAPIBucket struct {
	Limit     int   `json:"limit"`
	Remaining int   `json:"remaining"`
	Used      int   `json:"used"`
	Reset     int64 `json:"reset"`
}

// recordRateLimitHeaderSnapshot 从任意上游 HTTP 响应头被动采集最新配额快照（零额外网络开销）。
func (p *Plugin) recordRateLimitHeaderSnapshot(ghHost, tokenFP, reqURL string, headers http.Header, _ time.Time) {
	if p == nil || headers == nil {
		return
	}
	limitRaw := strings.TrimSpace(headers.Get("X-RateLimit-Limit"))
	remRaw := strings.TrimSpace(headers.Get("X-RateLimit-Remaining"))
	if limitRaw == "" || remRaw == "" {
		return
	}
	limit, err1 := strconv.Atoi(limitRaw)
	rem, err2 := strconv.Atoi(remRaw)
	if err1 != nil || err2 != nil || limit <= 0 {
		return
	}
	used, err3 := strconv.Atoi(strings.TrimSpace(headers.Get("X-RateLimit-Used")))
	if err3 != nil || used < 0 {
		used = max(limit-rem, 0)
	}
	resetUnix, _ := strconv.ParseInt(strings.TrimSpace(headers.Get("X-RateLimit-Reset")), 10, 64)

	resource := strings.ToLower(strings.TrimSpace(headers.Get("X-RateLimit-Resource")))
	if resource == "" {
		lowerURL := strings.ToLower(reqURL)
		switch {
		case strings.Contains(lowerURL, "/graphql"):
			resource = "graphql"
		case strings.Contains(lowerURL, "/search/"):
			resource = "search"
		default:
			resource = "core"
		}
	}
	// 仅保留面向用户的三类高频主配额桶，避免无界膨胀。
	switch resource {
	case "core", "graphql", "search":
	default:
		return
	}

	p.storeRateLimitBucket(ghHost, tokenFP, ghRateLimitBucket{
		Resource:  resource,
		Limit:     limit,
		Remaining: max(rem, 0),
		Used:      max(used, 0),
		ResetUnix: resetUnix,
	})
}

func (p *Plugin) storeRateLimitBucket(ghHost, tokenFP string, bucket ghRateLimitBucket) {
	if p == nil || bucket.Limit <= 0 || bucket.Resource == "" {
		return
	}
	scope := p.rateLimitScopeKey(ghHost, tokenFP)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rateLimitSnapshots == nil {
		p.rateLimitSnapshots = make(map[string]map[string]ghRateLimitBucket)
	}
	if _, exists := p.rateLimitSnapshots[scope]; !exists && len(p.rateLimitSnapshots) >= maxRateLimitScopeGroups {
		for k := range p.rateLimitSnapshots {
			delete(p.rateLimitSnapshots, k)
			break
		}
	}
	group := p.rateLimitSnapshots[scope]
	if group == nil {
		group = make(map[string]ghRateLimitBucket, 3)
		p.rateLimitSnapshots[scope] = group
	}
	group[bucket.Resource] = bucket
}

func (p *Plugin) snapshotRateLimits(ghHost, tokenFP string) map[string]ghRateLimitBucket {
	if p == nil {
		return nil
	}
	scope := p.rateLimitScopeKey(ghHost, tokenFP)
	p.mu.Lock()
	defer p.mu.Unlock()
	group := p.rateLimitSnapshots[scope]
	if len(group) == 0 {
		return nil
	}
	out := make(map[string]ghRateLimitBucket, len(group))
	for k, v := range group {
		out[k] = v
	}
	return out
}

func convertRateLimitAPIBucket(resource string, raw *ghRateLimitAPIBucket) (ghRateLimitBucket, bool) {
	if raw == nil || raw.Limit <= 0 {
		return ghRateLimitBucket{}, false
	}
	rem := max(raw.Remaining, 0)
	used := raw.Used
	if used < 0 || (used == 0 && rem < raw.Limit) {
		used = max(raw.Limit-rem, 0)
	}
	return ghRateLimitBucket{
		Resource:  resource,
		Limit:     raw.Limit,
		Remaining: rem,
		Used:      used,
		ResetUnix: raw.Reset,
	}, true
}

// fetchRateLimitsBestEffort 调用 GitHub 官方免费的 GET /rate_limit 端点（不消耗任何 API 配额），
// 成功时同步刷新内存快照，失败时回退至被动捕获的响应头快照。
func (p *Plugin) fetchRateLimitsBestEffort(ctx context.Context, host *pluginsdk.HostClient, ghHost, tokenFP string, force bool) map[string]ghRateLimitBucket {
	reqCtx := withoutHTTPProbeTracker(ctx)
	if force {
		reqCtx = withConditionalRevalidate(reqCtx)
	}
	var raw ghRateLimitAPIResponse
	if err := p.githubGetPath(reqCtx, host, "rate_limit", &raw); err == nil {
		live := make(map[string]ghRateLimitBucket, 3)
		if b, ok := convertRateLimitAPIBucket("core", raw.Resources.Core); ok {
			live["core"] = b
			p.storeRateLimitBucket(ghHost, tokenFP, b)
		} else if b, ok := convertRateLimitAPIBucket("core", raw.Rate); ok {
			live["core"] = b
			p.storeRateLimitBucket(ghHost, tokenFP, b)
		}
		if b, ok := convertRateLimitAPIBucket("graphql", raw.Resources.GraphQL); ok {
			live["graphql"] = b
			p.storeRateLimitBucket(ghHost, tokenFP, b)
		}
		if b, ok := convertRateLimitAPIBucket("search", raw.Resources.Search); ok {
			live["search"] = b
			p.storeRateLimitBucket(ghHost, tokenFP, b)
		}
		if len(live) > 0 {
			return live
		}
	}
	return p.snapshotRateLimits(ghHost, tokenFP)
}

func formatRateLimitResourceLabel(loc, resource string) string {
	switch resource {
	case "core":
		return t(loc, "account.quota_core", nil)
	case "graphql":
		return t(loc, "account.quota_graphql", nil)
	case "search":
		return t(loc, "account.quota_search", nil)
	default:
		return resource
	}
}

func buildOrderedRateLimitItems(loc string, buckets map[string]ghRateLimitBucket) []map[string]any {
	if len(buckets) == 0 {
		return nil
	}
	order := []string{"core", "graphql", "search"}
	items := make([]map[string]any, 0, len(order))
	for _, resName := range order {
		b, ok := buckets[resName]
		if !ok || b.Limit <= 0 {
			continue
		}
		items = append(items, map[string]any{
			"resource":  b.Resource,
			"label":     formatRateLimitResourceLabel(loc, b.Resource),
			"limit":     b.Limit,
			"remaining": b.Remaining,
			"used":      b.Used,
			"resetUnix": b.ResetUnix,
		})
	}
	return items
}

// queryAccountProfileSlice 响应顶栏头像弹出卡按需懒加载切片（`dataKey: "account:profile"`），
// 返回已登录账号基础档案、授权方式、权限范围与各资源桶实时 API 剩余额度。
func (p *Plugin) queryAccountProfileSlice(ctx context.Context, host *pluginsdk.HostClient, loc, paramsJSON string) (any, uint32, error) {
	force := extractBoolField(paramsJSON, "force")
	configured, accountMeta := p.readAccountStatus(ctx, host)
	rawTok, hasTok := p.readToken(ctx, host)
	ghHost := p.resolveGitHubHost(ctx, host)
	if configured && accountMeta != nil {
		if h := strings.TrimSpace(accountMeta.GetHost()); h != "" {
			ghHost = normalizeGitHubHostname(h)
		}
	}
	tokenFP := tokenCacheFingerprint(rawTok, hasTok)
	now := time.Now()
	cooldown, inCooldown := p.lookupActiveRateLimitCooldown(ghHost, tokenFP, now)

	var (
		wg          sync.WaitGroup
		rateBuckets map[string]ghRateLimitBucket
		profile     *ghAuthenticatedUserProfile
		hdrScopes   []string
	)

	// 1. GET /rate_limit 官方明确免费不扣额度，即使在限流冷却期内也可安全查询（失败则优雅回退内存快照）。
	wg.Add(1)
	go func() {
		defer wg.Done()
		rateBuckets = p.fetchRateLimitsBestEffort(ctx, host, ghHost, tokenFP, force)
	}()

	// 2. 仅已登录且未处于限流冷却期时拉取 GET /user 丰富基础资料（复用 30s httpCache + ETag 304）。
	if (configured || hasTok) && !inCooldown {
		wg.Add(1)
		go func() {
			defer wg.Done()
			userCtx := withoutHTTPProbeTracker(ctx)
			if force {
				userCtx = withConditionalRevalidate(userCtx)
			}
			if u, scopes, err := p.fetchAuthenticatedProfileWithHeaders(userCtx, host); err == nil && u != nil {
				profile = u
				hdrScopes = scopes
			}
		}()
	}
	wg.Wait()

	login := ""
	authMethod := ""
	var scopes []string
	if configured && accountMeta != nil {
		login = strings.TrimSpace(accountMeta.GetAccountLogin())
		authMethod = strings.TrimSpace(accountMeta.GetAuthMethod())
		for _, sc := range accountMeta.GetScopes() {
			if trimmed := strings.TrimSpace(sc); trimmed != "" {
				scopes = append(scopes, trimmed)
			}
		}
	}
	if len(scopes) == 0 && len(hdrScopes) > 0 {
		scopes = hdrScopes
	}

	var (
		displayName string
		avatarURL   string
		profileURL  string
		bio         string
		company     string
		location    string
		email       string
		stats       []map[string]any
	)
	if profile != nil {
		if strings.TrimSpace(profile.Login) != "" {
			login = strings.TrimSpace(profile.Login)
			p.rememberAccountLogin(ctx, host, ghHost, login)
		}
		displayName = strings.TrimSpace(profile.Name)
		avatarURL = strings.TrimSpace(profile.AvatarURL)
		profileURL = safeWebHTTPURL(profile.HTMLURL)
		bio = strings.TrimSpace(profile.Bio)
		company = strings.TrimSpace(profile.Company)
		location = strings.TrimSpace(profile.Location)
		email = strings.TrimSpace(profile.Email)
		totalRepos := profile.PublicRepos + profile.TotalPrivateRepos
		if totalRepos > 0 || profile.Followers > 0 || profile.Following > 0 {
			stats = []map[string]any{
				{"key": "repos", "label": t(loc, "account.stat_repos", nil), "value": totalRepos},
				{"key": "followers", "label": t(loc, "account.stat_followers", nil), "value": profile.Followers},
				{"key": "following", "label": t(loc, "account.stat_following", nil), "value": profile.Following},
			}
		}
	}
	if profileURL == "" && login != "" {
		profileURL = fmt.Sprintf("https://%s/%s", ghHost, url.PathEscape(login))
	}

	accountAvatar := ""
	if (configured || hasTok) && login != "" {
		accountAvatar = p.lookupAccountAvatarCached(ctx, host, ghHost, login)
		if accountAvatar == "" && avatarURL != "" && !inCooldown {
			accountAvatar = p.cacheAccountAvatar(ctx, host, ghHost, login, avatarURL)
		}
	}
	res := map[string]any{
		"connected":       configured || hasTok,
		"login":           login,
		"name":            displayName,
		"host":            ghHost,
		"authMethod":      authMethod,
		"authMethodLabel": formatAuthMethodLabel(loc, authMethod),
		"profileUrl":      profileURL,
		"bio":             bio,
		"company":         company,
		"location":        location,
		"email":           email,
		"fetchedAtUnix":   now.Unix(),
	}
	if accountAvatar != "" {
		res["avatarDataUrl"] = accountAvatar
	}
	if avatarURL != "" {
		res["avatarUrl"] = avatarURL
		if avatarMap := p.buildCachedAvatarMap(avatarURL); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
	}
	if len(scopes) > 0 {
		res["scopes"] = scopes
	}
	if len(stats) > 0 {
		res["stats"] = stats
	}
	if rateItems := buildOrderedRateLimitItems(loc, rateBuckets); len(rateItems) > 0 {
		res["rateLimits"] = rateItems
	}
	if inCooldown {
		res["rateLimitCooldownUntilUnix"] = cooldown.Until.Unix()
		res["rateLimitCooldownReason"] = cooldown.Reason
	}
	return res, accountProfileStaleMs, nil
}
