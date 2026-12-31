package github

import (
	"container/list"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 用户与 Issue/PR 悬停浮卡查询（user:hovercard / entity:hovercard）与有界 LRU 缓存
// ==============================

const (
	hovercardCacheMaxEntries  = 128
	userHovercardPositiveTTL  = 10 * time.Minute
	entityHovercardPositiveTTL = 5 * time.Minute
	hovercardNegativeTTL      = 2 * time.Minute
	hovercardUserStaleMs      = 600000 // 10 分钟
	hovercardEntityStaleMs    = 300000 // 5 分钟
)

var (
	mdStripFenceRe    = regexp.MustCompile("(?s)```.*?```")
	mdStripHTMLTagRe  = regexp.MustCompile(`<[^>]+>`)
	mdStripImgRe      = regexp.MustCompile(`!\[([^\]]*)\]\([^)]*\)`)
	mdStripLinkRe     = regexp.MustCompile(`\[([^\]]+)\]\([^)]*\)`)
	mdStripDecorRe    = regexp.MustCompile(`[#*_~>` + "`" + `]+`)
	mdCollapseSpaceRe = regexp.MustCompile(`\s+`)
)

// ghUserHovercardPayload 描述 `@username` 悬停浮卡返回载荷（含用户状态 emoji/busy/message）。
type ghUserHovercardPayload struct {
	Login         string `json:"login"`
	Name          string `json:"name,omitempty"`
	AvatarURL     string `json:"avatarUrl,omitempty"`
	AvatarDataURL string `json:"avatarDataUrl,omitempty"`
	Bio           string `json:"bio,omitempty"`
	Company       string `json:"company,omitempty"`
	Location      string `json:"location,omitempty"`
	StatusBusy    bool   `json:"statusBusy,omitempty"`
	StatusEmoji   string `json:"statusEmoji,omitempty"`
	StatusMessage string `json:"statusMessage,omitempty"`
	PublicRepos   int    `json:"publicRepos,omitempty"`
	Followers     int    `json:"followers,omitempty"`
	WebURL        string `json:"webUrl,omitempty"`
}

// ghEntityHovercardPayload 描述 `#xxx` / `owner/repo#xxx` 悬停浮卡返回载荷。
type ghEntityHovercardPayload struct {
	EntityKind    string              `json:"entityKind"` // "pr" | "issue"
	Repo          string              `json:"repo"`
	Number        int                 `json:"number"`
	Title         string              `json:"title"`
	State         string              `json:"state"` // "open" | "draft" | "merged" | "closed"
	StateLabel    string              `json:"stateLabel,omitempty"`
	StateReason   string              `json:"stateReason,omitempty"`
	Author        string              `json:"author,omitempty"`
	AuthorAvatar  string              `json:"authorAvatar,omitempty"`
	AvatarDataURL string              `json:"avatarDataUrl,omitempty"`
	CreatedAt     string              `json:"createdAt,omitempty"`
	BodyExcerpt   string              `json:"bodyExcerpt,omitempty"`
	Additions     int                 `json:"additions,omitempty"`
	Deletions     int                 `json:"deletions,omitempty"`
	Labels        []map[string]string `json:"labels,omitempty"`
	WebURL        string              `json:"webUrl,omitempty"`
	OpenViewID    string              `json:"openViewId,omitempty"`
}

type hovercardCacheEntry struct {
	key       string
	payload   any
	negative  bool
	expiresAt time.Time
}

type hovercardInFlight struct {
	done    chan struct{}
	payload any
	ok      bool
}

// hovercardCache 为 user:hovercard 与 entity:hovercard 提供有界内存 LRU 与单飞去重。
type hovercardCache struct {
	mu       sync.Mutex
	entries  map[string]*list.Element
	order    *list.List
	inFlight map[string]*hovercardInFlight
}

func newHovercardCache() *hovercardCache {
	return &hovercardCache{
		entries:  make(map[string]*list.Element),
		order:    list.New(),
		inFlight: make(map[string]*hovercardInFlight),
	}
}

func (c *hovercardCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*list.Element)
	c.order = list.New()
	c.inFlight = make(map[string]*hovercardInFlight)
}

// invalidateEntities 仅驱逐 PR/Issue 实体浮卡缓存（`entity:*`），保留高频复用的 `@user` 头像与简介缓存。
func (c *hovercardCache) invalidateEntities() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, elem := range c.entries {
		if strings.HasPrefix(key, "entity:") {
			delete(c.entries, key)
			c.order.Remove(elem)
		}
	}
}

// invalidateEntity 按仓库与编号精准驱逐单个实体的浮卡缓存（兼容 github.com 与企业版主机）。
func (c *hovercardCache) invalidateEntity(slug string, number int) {
	cleanSlug := strings.ToLower(strings.TrimSpace(slug))
	if cleanSlug == "" || number <= 0 {
		return
	}
	suffix := fmt.Sprintf(":%s#%d", cleanSlug, number)
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, elem := range c.entries {
		if strings.HasPrefix(key, "entity:") && strings.HasSuffix(key, suffix) {
			delete(c.entries, key)
			c.order.Remove(elem)
		}
	}
}

func (c *hovercardCache) getOrFetch(
	ctx context.Context,
	key string,
	positiveTTL time.Duration,
	fetchFn func(context.Context) (any, bool),
) (any, bool) {
	now := time.Now()
	c.mu.Lock()
	if elem, ok := c.entries[key]; ok {
		ent := elem.Value.(*hovercardCacheEntry)
		if !ent.expiresAt.IsZero() && now.After(ent.expiresAt) {
			delete(c.entries, ent.key)
			c.order.Remove(elem)
		} else {
			c.order.MoveToFront(elem)
			payload, neg := ent.payload, ent.negative
			c.mu.Unlock()
			if neg {
				return nil, false
			}
			return payload, true
		}
	}
	if call, waiting := c.inFlight[key]; waiting {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.payload, call.ok
		case <-ctx.Done():
			return nil, false
		}
	}
	call := &hovercardInFlight{done: make(chan struct{})}
	c.inFlight[key] = call
	c.mu.Unlock()

	go func() {
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 6*time.Second)
		payload, ok := fetchFn(fetchCtx)
		cancel()

		c.mu.Lock()
		ttl := hovercardNegativeTTL
		if ok && payload != nil {
			ttl = positiveTTL
		}
		if elem, exists := c.entries[key]; exists {
			delete(c.entries, key)
			c.order.Remove(elem)
		}
		ent := &hovercardCacheEntry{
			key:       key,
			payload:   payload,
			negative:  !ok || payload == nil,
			expiresAt: time.Now().Add(ttl),
		}
		elem := c.order.PushFront(ent)
		c.entries[key] = elem
		for c.order.Len() > hovercardCacheMaxEntries {
			back := c.order.Back()
			if back == nil {
				break
			}
			old := back.Value.(*hovercardCacheEntry)
			delete(c.entries, old.key)
			c.order.Remove(back)
		}
		call.payload = payload
		call.ok = ok && payload != nil
		delete(c.inFlight, key)
		close(call.done)
		c.mu.Unlock()
	}()

	select {
	case <-call.done:
		return call.payload, call.ok
	case <-ctx.Done():
		return nil, false
	}
}

func makePlainBodyExcerpt(raw string, maxRunes int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	s := mdStripFenceRe.ReplaceAllString(trimmed, " ")
	s = mdStripImgRe.ReplaceAllString(s, " ")
	s = mdStripLinkRe.ReplaceAllString(s, "$1")
	s = mdStripHTMLTagRe.ReplaceAllString(s, " ")
	s = mdStripDecorRe.ReplaceAllString(s, " ")
	s = strings.TrimSpace(mdCollapseSpaceRe.ReplaceAllString(s, " "))
	if s == "" {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return strings.TrimSpace(string(runes[:maxRunes])) + "…"
}

// queryUserHovercardSlice 处理 `QueryData("user:hovercard")`，优先通过 GraphQL 拉取用户简介与实时状态（emoji/busy/message）。
func (p *Plugin) queryUserHovercardSlice(ctx context.Context, host *pluginsdk.HostClient, paramsJSON string) (any, uint32, error) {
	var params struct {
		Login string `json:"login"`
	}
	if trimmed := strings.TrimSpace(paramsJSON); trimmed != "" {
		_ = json.Unmarshal([]byte(trimmed), &params)
	}
	login := strings.TrimPrefix(strings.TrimSpace(params.Login), "@")
	if login == "" || strings.Contains(login, "/") || len(login) > 64 {
		return uncacheableSlicePayload{payload: map[string]any{"found": false}}, 0, nil
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	cacheKey := fmt.Sprintf("user:%s:%s", strings.ToLower(ghHost), strings.ToLower(login))

	raw, ok := p.hovercards.getOrFetch(ctx, cacheKey, userHovercardPositiveTTL, func(fCtx context.Context) (any, bool) {
		card, found := p.fetchUserHovercard(fCtx, host, ghHost, login)
		if !found || card == nil {
			return nil, false
		}
		if card.AvatarURL != "" && card.AvatarDataURL == "" {
			if dataURL := p.resolveAvatarForLinkCard(fCtx, host, card.AvatarURL); dataURL != "" {
				card.AvatarDataURL = dataURL
			}
		}
		return card, true
	})
	if !ok || raw == nil {
		return uncacheableSlicePayload{payload: map[string]any{"found": false, "login": login}}, 0, nil
	}
	return map[string]any{
		"found": true,
		"user":  raw,
	}, hovercardUserStaleMs, nil
}

func (p *Plugin) fetchUserHovercard(ctx context.Context, host *pluginsdk.HostClient, ghHost, login string) (*ghUserHovercardPayload, bool) {
	if _, hasTok := p.readToken(ctx, host); hasTok {
		if card, ok := p.fetchUserHovercardGraphQL(ctx, host, login); ok && card != nil {
			return card, true
		}
	}
	var restUser struct {
		Login       string `json:"login"`
		Name        string `json:"name"`
		AvatarURL   string `json:"avatar_url"`
		Bio         string `json:"bio"`
		Company     string `json:"company"`
		Location    string `json:"location"`
		HTMLURL     string `json:"html_url"`
		PublicRepos int    `json:"public_repos"`
		Followers   int    `json:"followers"`
	}
	if err := p.githubGetPath(ctx, host, "users/"+login, &restUser); err != nil || strings.TrimSpace(restUser.Login) == "" {
		return nil, false
	}
	return &ghUserHovercardPayload{
		Login:       strings.TrimSpace(restUser.Login),
		Name:        strings.TrimSpace(restUser.Name),
		AvatarURL:   strings.TrimSpace(restUser.AvatarURL),
		Bio:         strings.TrimSpace(restUser.Bio),
		Company:     strings.TrimSpace(restUser.Company),
		Location:    strings.TrimSpace(restUser.Location),
		PublicRepos: restUser.PublicRepos,
		Followers:   restUser.Followers,
		WebURL:      firstNonEmpty(strings.TrimSpace(restUser.HTMLURL), fmt.Sprintf("https://%s/%s", ghHost, restUser.Login)),
	}, true
}

// queryEntityHovercardSlice 处理 `QueryData("entity:hovercard")`，支持 `#xxx` 同仓与 `owner/repo#xxx` 跨仓 Issue/PR 悬浮预览。
func (p *Plugin) queryEntityHovercardSlice(ctx context.Context, host *pluginsdk.HostClient, loc, paramsJSON string) (any, uint32, error) {
	var params struct {
		Repo   string `json:"repo"`
		Number int    `json:"number"`
	}
	if trimmed := strings.TrimSpace(paramsJSON); trimmed != "" {
		_ = json.Unmarshal([]byte(trimmed), &params)
	}
	if params.Number <= 0 {
		return uncacheableSlicePayload{payload: map[string]any{"found": false}}, 0, nil
	}
	ownerHint, repoHint, _ := splitRepoSlug(strings.TrimSpace(params.Repo))
	target, err := p.resolveTargetRepo(ctx, host, ownerHint, repoHint, "")
	if err != nil {
		return uncacheableSlicePayload{payload: map[string]any{"found": false}}, 0, nil
	}
	slug := target.Slug()
	cacheKey := fmt.Sprintf("entity:%s:%s#%d", strings.ToLower(target.WebHost()), strings.ToLower(slug), params.Number)

	raw, ok := p.hovercards.getOrFetch(ctx, cacheKey, entityHovercardPositiveTTL, func(fCtx context.Context) (any, bool) {
		card, found := p.fetchEntityHovercard(fCtx, host, loc, target, params.Number)
		if !found || card == nil {
			return nil, false
		}
		if card.AuthorAvatar != "" && card.AvatarDataURL == "" {
			if dataURL := p.resolveAvatarForLinkCard(fCtx, host, card.AuthorAvatar); dataURL != "" {
				card.AvatarDataURL = dataURL
			}
		}
		return card, true
	})
	if !ok || raw == nil {
		return uncacheableSlicePayload{payload: map[string]any{"found": false, "repo": slug, "number": params.Number}}, 0, nil
	}
	return map[string]any{
		"found":  true,
		"entity": raw,
	}, hovercardEntityStaleMs, nil
}

func (p *Plugin) fetchEntityHovercard(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, number int) (*ghEntityHovercardPayload, bool) {
	slug := target.Slug()
	if cachedPR := p.lookupCachedBundlePR(ctx, host, target.Owner, target.Repo, number); cachedPR != nil {
		return &ghEntityHovercardPayload{
			EntityKind:   "pr",
			Repo:         slug,
			Number:       cachedPR.Number,
			Title:        strings.TrimSpace(cachedPR.Title),
			State:        prDisplayState(cachedPR),
			StateLabel:   prLocalizedStateLabel(loc, cachedPR),
			Author:       strings.TrimSpace(cachedPR.User.Login),
			AuthorAvatar: strings.TrimSpace(cachedPR.User.AvatarURL),
			CreatedAt:    shortISODate(firstNonEmpty(cachedPR.CreatedAt, cachedPR.UpdatedAt)),
			BodyExcerpt:  makePlainBodyExcerpt(cachedPR.Body, 160),
			Additions:    cachedPR.Additions,
			Deletions:    cachedPR.Deletions,
			Labels:       buildLabelSliceItems(cachedPR.Labels),
			WebURL:       firstNonEmpty(strings.TrimSpace(cachedPR.HTMLURL), fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, number)),
			OpenViewID:   formatPRViewID(slug, number),
		}, true
	}

	if _, hasTok := p.readToken(ctx, host); hasTok {
		if card, ok := p.fetchEntityHovercardGraphQL(ctx, host, loc, target, number); ok && card != nil {
			return card, true
		}
	}

	issue, err := p.fetchIssue(ctx, host, target.Owner, target.Repo, number)
	if err != nil || issue == nil {
		return nil, false
	}
	if issue.PullRequest != nil {
		if pr, prErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, number); prErr == nil && pr != nil {
			return &ghEntityHovercardPayload{
				EntityKind:   "pr",
				Repo:         slug,
				Number:       pr.Number,
				Title:        strings.TrimSpace(pr.Title),
				State:        prDisplayState(pr),
				StateLabel:   prLocalizedStateLabel(loc, pr),
				Author:       strings.TrimSpace(pr.User.Login),
				AuthorAvatar: strings.TrimSpace(pr.User.AvatarURL),
				CreatedAt:    shortISODate(firstNonEmpty(pr.CreatedAt, pr.UpdatedAt)),
				BodyExcerpt:  makePlainBodyExcerpt(pr.Body, 160),
				Additions:    pr.Additions,
				Deletions:    pr.Deletions,
				Labels:       buildLabelSliceItems(pr.Labels),
				WebURL:       firstNonEmpty(strings.TrimSpace(pr.HTMLURL), fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, number)),
				OpenViewID:   formatPRViewID(slug, number),
			}, true
		}
	}
	stateKey := "open"
	stateLabel := t(loc, "view.state_open", nil)
	if strings.EqualFold(issue.State, "closed") {
		stateKey = "closed"
		stateLabel = t(loc, "view.state_closed", nil)
	}
	return &ghEntityHovercardPayload{
		EntityKind:   "issue",
		Repo:         slug,
		Number:       issue.Number,
		Title:        strings.TrimSpace(issue.Title),
		State:        stateKey,
		StateLabel:   stateLabel,
		StateReason:  strings.TrimSpace(issue.StateReason),
		Author:       strings.TrimSpace(issue.User.Login),
		AuthorAvatar: strings.TrimSpace(issue.User.AvatarURL),
		CreatedAt:    shortISODate(firstNonEmpty(issue.CreatedAt, issue.UpdatedAt)),
		BodyExcerpt:  makePlainBodyExcerpt(issue.Body, 160),
		Labels:       buildLabelSliceItems(issue.Labels),
		WebURL:       firstNonEmpty(strings.TrimSpace(issue.HTMLURL), fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, number)),
		OpenViewID:   formatIssueViewID(slug, number),
	}, true
}
