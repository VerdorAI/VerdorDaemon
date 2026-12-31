package github

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// GitHub 风格限定词搜索、看板已登记默认视图与 /search/issues 集成（design/0078）
// ==============================

const (
	defaultSearchQueryBoard = ""
	maxBoardItemsFetch      = 25
	boardFetchConcurrency   = 4
	defaultSearchResultLim  = 30
	maxMultiRepoFanout      = 8
)

type ghSearchQualifier struct {
	Negated bool
	Key     string
	Value   string
}

type parsedGitHubSearchQuery struct {
	Raw        string
	BoardOnly  bool
	Qualifiers []ghSearchQualifier
	FreeTerms  []string
	Mentions   []string
	SortBy     string
	SortOrder  string
	UsesMe     bool
	DirectNum  int
}

type ghSearchIssuesItem struct {
	Number        int          `json:"number"`
	Title         string       `json:"title"`
	State         string       `json:"state"`
	StateReason   string       `json:"state_reason,omitempty"`
	Draft         bool         `json:"draft,omitempty"`
	HTMLURL       string       `json:"html_url"`
	RepositoryURL string       `json:"repository_url,omitempty"`
	User          ghUser       `json:"user"`
	Assignees   []ghUser     `json:"assignees,omitempty"`
	Labels      []ghLabel    `json:"labels,omitempty"`
	Milestone   *ghMilestone `json:"milestone,omitempty"`
	Comments    int          `json:"comments"`
	CreatedAt   string       `json:"created_at,omitempty"`
	UpdatedAt   string       `json:"updated_at"`
	PullRequest *struct {
		HTMLURL  string `json:"html_url,omitempty"`
		MergedAt string `json:"merged_at,omitempty"`
	} `json:"pull_request,omitempty"`
}

type ghSearchIssuesResp struct {
	TotalCount        int                  `json:"total_count"`
	IncompleteResults bool                 `json:"incomplete_results"`
	Items             []ghSearchIssuesItem `json:"items"`
}

// parseGitHubSearchQuery 解析 GitHub 风格结构化搜索语法（支持引号值、-取反、@me 简写、#编号直达与 is:board 看板范围）。
// 当查询串为空（用户未设置任何筛选条件）时默认切入 `BoardOnly: true`，直接展示当前会话看板已登记内容。
func parseGitHubSearchQuery(raw string) parsedGitHubSearchQuery {
	trimmed := strings.TrimSpace(raw)
	out := parsedGitHubSearchQuery{Raw: trimmed}
	if trimmed == "" {
		out.BoardOnly = true
		return out
	}

	tokens := splitSearchTokens(trimmed)
	for _, tok := range tokens {
		if tok == "" {
			continue
		}
		negated := false
		body := tok
		if strings.HasPrefix(body, "-") && len(body) > 1 {
			negated = true
			body = body[1:]
		}

		// 解析 key:value（冒号位于首字符之后且键仅含字母/数字/连字符/下划线）。
		if colon := strings.IndexByte(body, ':'); colon > 0 {
			rawKey := strings.ToLower(strings.TrimSpace(body[:colon]))
			rawVal := unquoteSearchValue(body[colon+1:])
			if isValidSearchQualifierKey(rawKey) {
				if strings.EqualFold(rawVal, "@me") {
					out.UsesMe = true
				}
				// 识别看板已登记限定词：is:board / is:tracked / in:board / scope:board
				if !negated &&
					((rawKey == "is" && (strings.EqualFold(rawVal, "board") || strings.EqualFold(rawVal, "tracked"))) ||
						(rawKey == "in" && strings.EqualFold(rawVal, "board")) ||
						(rawKey == "scope" && strings.EqualFold(rawVal, "board"))) {
					out.BoardOnly = true
					continue
				}
				if !negated && rawKey == "sort" {
					out.SortBy, out.SortOrder = parseSearchSortSpec(rawVal)
					continue
				}
				out.Qualifiers = append(out.Qualifiers, ghSearchQualifier{
					Negated: negated,
					Key:     rawKey,
					Value:   rawVal,
				})
				continue
			}
		}

		// 识别裸 @me / @username 简写。
		if !negated && strings.HasPrefix(body, "@") && len(body) > 1 {
			handle := strings.TrimPrefix(body, "@")
			if strings.EqualFold(handle, "me") {
				out.UsesMe = true
			}
			out.Mentions = append(out.Mentions, handle)
			continue
		}

		// 识别纯 #123 编号检索。
		if !negated && len(tokens) == 1 && strings.HasPrefix(body, "#") {
			if n, err := strconv.Atoi(strings.TrimPrefix(body, "#")); err == nil && n > 0 {
				out.DirectNum = n
				continue
			}
		}

		out.FreeTerms = append(out.FreeTerms, unquoteSearchValue(tok))
	}
	return out
}

// parseGitHubSearchQueryForSession 结合当前会话态解析搜索语法（design/0102）：
// 当无活跃会话（如欢迎态多项目草稿）且搜索串为空时，不切入会话看板模式（BoardOnly=false），
// 由调用方按需附加默认开放筛选（PR/Issue 默认 is:open）直接展示目标仓库列表。
func parseGitHubSearchQueryForSession(raw, sessionID string, defaultOpenList bool) parsedGitHubSearchQuery {
	parsed := parseGitHubSearchQuery(raw)
	if strings.TrimSpace(sessionID) == "" && strings.TrimSpace(raw) == "" {
		parsed.BoardOnly = false
		if defaultOpenList {
			parsed.Qualifiers = append(parsed.Qualifiers, ghSearchQualifier{
				Key:   "is",
				Value: "open",
			})
		}
	}
	return parsed
}

func splitSearchTokens(raw string) []string {
	var (
		tokens  []string
		buf     strings.Builder
		inQuote byte
	)
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if inQuote != 0 {
			buf.WriteByte(ch)
			if ch == inQuote {
				inQuote = 0
			}
			continue
		}
		if ch == '"' || ch == '\'' {
			inQuote = ch
			buf.WriteByte(ch)
			continue
		}
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			if buf.Len() > 0 {
				tokens = append(tokens, buf.String())
				buf.Reset()
			}
			continue
		}
		buf.WriteByte(ch)
	}
	if buf.Len() > 0 {
		tokens = append(tokens, buf.String())
	}
	return tokens
}

func isValidSearchQualifierKey(k string) bool {
	if k == "" {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func unquoteSearchValue(v string) string {
	s := strings.TrimSpace(v)
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}
	return s
}

func quoteSearchValueIfNeeded(v string) string {
	if strings.ContainsAny(v, " \t") {
		return `"` + strings.ReplaceAll(v, `"`, `\"`) + `"`
	}
	return v
}

func parseSearchSortSpec(raw string) (string, string) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "updated", "updated-desc":
		return "updated", "desc"
	case "updated-asc":
		return "updated", "asc"
	case "created", "created-desc":
		return "created", "desc"
	case "created-asc":
		return "created", "asc"
	case "comments", "comments-desc":
		return "comments", "desc"
	case "comments-asc":
		return "comments", "asc"
	default:
		return "", ""
	}
}

// ==============================
// 仓库列表与看板/GitHub Search 统一查询入口
// ==============================

func (p *Plugin) resolveAuthenticatedLogin(ctx context.Context, host *pluginsdk.HostClient) string {
	if host == nil {
		return ""
	}
	if configured, meta := p.readAccountStatus(ctx, host); configured && meta != nil {
		if login := strings.TrimSpace(meta.GetAccountLogin()); login != "" {
			return login
		}
	}
	return ""
}

// resolveAuthenticatedLoginForMe 在用户显式使用 `@me` 或一键指派自己而 accountMeta 未落盘登录名（如市场手填 PAT）时，
// 经按 tokenFP 隔离的 30s 缓存 `/user` 端点兜底获取真实登录名，杜绝 `@me` 退化为字面量 "me" 或空滤器。
func (p *Plugin) resolveAuthenticatedLoginForMe(ctx context.Context, host *pluginsdk.HostClient) string {
	if login := p.resolveAuthenticatedLogin(ctx, host); login != "" {
		return login
	}
	if host == nil {
		return ""
	}
	if tok, ok := p.readToken(ctx, host); !ok || tok == "" {
		return ""
	}
	var u ghUser
	if err := p.githubGetPath(withoutHTTPProbeTracker(ctx), host, "user", &u); err == nil {
		return strings.TrimSpace(u.Login)
	}
	return ""
}

// resolveQueryTargetRepos 解析本次查询的目标仓库集合：
//   - 若搜索词中显式携带正向 `repo:owner/repo` 限定词，则仅查指定仓库（支持同时写多个 `repo:` 及未挂载远端仓库）；
//   - 否则默认混合当前工作区全部已挂载 GitHub 候选仓库（受 `-repo:` 排除与最大并发上限约束），实现多仓无缝混排。
func resolveQueryTargetRepos(target resolvedRepo, parsed parsedGitHubSearchQuery) []resolvedRepo {
	candidateBySlug := make(map[string]repoCandidate, len(target.Candidates))
	for _, c := range target.Candidates {
		if k := strings.ToLower(strings.TrimSpace(c.Slug)); k != "" {
			candidateBySlug[k] = c
		}
	}

	excluded := make(map[string]bool)
	var explicitSlugs []string
	for _, q := range parsed.Qualifiers {
		if q.Key != "repo" {
			continue
		}
		val := strings.TrimSpace(q.Value)
		if val == "" {
			continue
		}
		if q.Negated {
			excluded[strings.ToLower(val)] = true
			continue
		}
		explicitSlugs = append(explicitSlugs, val)
	}

	isExcluded := func(owner, repo string) bool {
		if len(excluded) == 0 {
			return false
		}
		full := strings.ToLower(owner + "/" + repo)
		return excluded[full] || excluded[strings.ToLower(repo)]
	}

	makeResolved := func(o, r string) resolvedRepo {
		slugLower := strings.ToLower(o + "/" + r)
		out := resolvedRepo{
			Host:      target.WebHost(),
			Owner:     o,
			Repo:      r,
			ProjectID: target.ProjectID,
			Source:    "query",
		}
		if cand, ok := candidateBySlug[slugLower]; ok {
			out.MountID = cand.MountID
			out.MountAlias = cand.MountAlias
			out.Branch = cand.Branch
			out.HeadSHA = cand.HeadSHA
			out.Source = "git_remote"
		} else if strings.EqualFold(target.Slug(), o+"/"+r) {
			out.MountID = target.MountID
			out.MountAlias = target.MountAlias
			out.Branch = target.Branch
			out.HeadSHA = target.HeadSHA
			out.Source = target.Source
		}
		return out
	}

	seen := make(map[string]bool)
	out := make([]resolvedRepo, 0, max(1, len(target.Candidates)))
	appendUnique := func(r resolvedRepo) {
		if r.Owner == "" || r.Repo == "" || isExcluded(r.Owner, r.Repo) {
			return
		}
		k := strings.ToLower(r.Slug())
		if seen[k] || len(out) >= maxMultiRepoFanout {
			return
		}
		seen[k] = true
		out = append(out, r)
	}

	if len(explicitSlugs) > 0 {
		for _, raw := range explicitSlugs {
			if o, r, ok := splitRepoSlug(raw); ok {
				appendUnique(makeResolved(o, r))
				continue
			}
			// 支持仅输入短仓库名匹配已挂载候选仓（如 `repo:VerdorDaemon`）。
			for _, c := range target.Candidates {
				if o, r, ok := splitRepoSlug(c.Slug); ok && strings.EqualFold(r, raw) {
					appendUnique(makeResolved(o, r))
				}
			}
		}
		return out
	}

	// 若调用方显式指定了单一 repoHint（Source == "explicit"），仅查该仓；否则混合工作区全部已挂载仓库。
	if target.Source == "explicit" && target.Owner != "" && target.Repo != "" {
		appendUnique(target)
		return out
	}
	for _, c := range target.Candidates {
		if o, r, ok := splitRepoSlug(c.Slug); ok {
			appendUnique(makeResolved(o, r))
		}
	}
	if target.Owner != "" && target.Repo != "" {
		appendUnique(target)
	}
	return out
}

func repoMatchesParsedRepoQualifiers(owner, repo string, parsed parsedGitHubSearchQuery) bool {
	slugLower := strings.ToLower(strings.TrimSpace(owner) + "/" + strings.TrimSpace(repo))
	repoLower := strings.ToLower(strings.TrimSpace(repo))
	hasPositive := false
	matchedPositive := false
	for _, q := range parsed.Qualifiers {
		if q.Key != "repo" {
			continue
		}
		lv := strings.ToLower(strings.TrimSpace(q.Value))
		if lv == "" {
			continue
		}
		matches := slugLower == lv || (!strings.Contains(lv, "/") && repoLower == lv)
		if q.Negated {
			if matches {
				return false
			}
		} else {
			hasPositive = true
			if matches {
				matchedPositive = true
			}
		}
	}
	if hasPositive && !matchedPositive {
		return false
	}
	return true
}

func prependRepoToSubtitle(row map[string]any, repoSlug string) {
	if row == nil || strings.TrimSpace(repoSlug) == "" {
		return
	}
	sub := strings.TrimSpace(fmt.Sprint(row["subtitle"]))
	if sub == "" || sub == "<nil>" {
		row["subtitle"] = repoSlug
		return
	}
	if strings.HasPrefix(strings.ToLower(sub), strings.ToLower(repoSlug)) {
		return
	}
	row["subtitle"] = repoSlug + " · " + sub
}

func hasDistinctRepos(slugs []string) bool {
	first := ""
	for _, s := range slugs {
		norm := strings.ToLower(strings.TrimSpace(s))
		if norm == "" {
			continue
		}
		if first == "" {
			first = norm
		} else if norm != first {
			return true
		}
	}
	return false
}

func extractRepoFromSearchItem(it ghSearchIssuesItem, fallback resolvedRepo) resolvedRepo {
	if parsed, ok := parseGitHubEntityURL(it.HTMLURL, fallback.WebHost()); ok && parsed.Owner != "" && parsed.Repo != "" {
		out := fallback
		out.Owner = parsed.Owner
		out.Repo = parsed.Repo
		return out
	}
	if raw := strings.TrimSpace(it.RepositoryURL); raw != "" {
		if idx := strings.Index(raw, "/repos/"); idx >= 0 {
			if o, r, ok := splitRepoSlug(strings.Trim(raw[idx+len("/repos/"):], "/")); ok {
				out := fallback
				out.Owner = o
				out.Repo = r
				return out
			}
		}
	}
	return fallback
}

func (p *Plugin) queryRepoPRsWithSearch(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	rawQuery string,
) (any, error) {
	parsed := parseGitHubSearchQueryForSession(rawQuery, sessionID, true)
	accountLogin := p.resolveAuthenticatedLogin(ctx, host)
	_, hasTok := p.readToken(ctx, host)
	if parsed.UsesMe && accountLogin == "" {
		accountLogin = p.resolveAuthenticatedLoginForMe(ctx, host)
	}
	if parsed.UsesMe && !hasTok && accountLogin == "" {
		return nil, errors.New(t(loc, "search.err_me_requires_login", nil))
	}

	if parsed.BoardOnly {
		return p.queryBoardTrackedPRs(ctx, host, loc, target, sessionID, parsed, accountLogin)
	}

	repos := resolveQueryTargetRepos(target, parsed)
	if len(repos) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "search",
			"totalCount": 0,
			"items":      []map[string]any{},
		}, nil
	}
	multiRepo := len(repos) > 1

	// #123 精确编号快路径（多仓并行探测并汇总匹配项）
	if parsed.DirectNum > 0 {
		type foundPR struct {
			repo resolvedRepo
			pr   *ghPullRequest
			err  error
		}
		found := make([]foundPR, len(repos))
		sem := make(chan struct{}, boardFetchConcurrency)
		var wg sync.WaitGroup
		for i, r := range repos {
			wg.Add(1)
			go func(idx int, rt resolvedRepo) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				pr, err := p.fetchPullRequest(ctx, host, rt.Owner, rt.Repo, parsed.DirectNum)
				found[idx] = foundPR{repo: rt, pr: pr, err: err}
			}(i, r)
		}
		wg.Wait()

		items := make([]map[string]any, 0, len(repos))
		avatarURLs := make([]string, 0, len(repos))
		var firstRealErr error
		for _, f := range found {
			if f.err != nil {
				var apiErr *githubAPIError
				if !(errors.As(f.err, &apiErr) && apiErr.StatusCode == 404) && firstRealErr == nil {
					firstRealErr = f.err
				}
				continue
			}
			if f.pr == nil {
				continue
			}
			built := buildPRCompactItems(loc, f.repo, []ghPullRequest{*f.pr})
			for _, row := range built {
				if multiRepo {
					prependRepoToSubtitle(row, f.repo.Slug())
				}
				items = append(items, row)
			}
			if f.pr.User.AvatarURL != "" {
				avatarURLs = append(avatarURLs, f.pr.User.AvatarURL)
			}
		}
		if len(items) == 0 && firstRealErr != nil {
			return nil, firstRealErr
		}
		res := map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "search",
			"totalCount": len(items),
			"items":      items,
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil
	}

	// 简单状态快路径（is:open / state:open / is:closed / state:closed / state:all / is:all，兼容 repo: 过滤）
	if simpleState, ok := extractSimpleListState(parsed, "pr"); ok {
		if !multiRepo {
			rt := repos[0]
			prs, pErr := p.fetchPullRequests(ctx, host, rt.Owner, rt.Repo, simpleState, 25)
			if pErr != nil {
				return nil, pErr
			}
			ordered := prioritizeCurrentBranchPRs(prs, rt.Branch, rt.HeadSHA)
			avatarURLs := make([]string, 0, len(ordered))
			for _, pr := range ordered {
				if pr.User.AvatarURL != "" {
					avatarURLs = append(avatarURLs, pr.User.AvatarURL)
				}
			}
			res := map[string]any{
				"repo":       rt.Slug(),
				"queryMode":  "rest",
				"totalCount": len(ordered),
				"items":      buildPRCompactItems(loc, rt, ordered),
			}
			if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
				res["avatarMap"] = avatarMap
			}
			return res, nil
		}

		// 多仓混排并行拉取并按「当前分支置顶 → 最近更新时间倒序」归并
		perRepoLimit := max(10, 35/len(repos))
		type repoPRBatch struct {
			repo resolvedRepo
			prs  []ghPullRequest
			err  error
		}
		batches := make([]repoPRBatch, len(repos))
		sem := make(chan struct{}, boardFetchConcurrency)
		var wg sync.WaitGroup
		for i, r := range repos {
			wg.Add(1)
			go func(idx int, rt resolvedRepo) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				prs, pErr := p.fetchPullRequests(withoutHTTPProbeTracker(ctx), host, rt.Owner, rt.Repo, simpleState, perRepoLimit)
				batches[idx] = repoPRBatch{repo: rt, prs: prs, err: pErr}
			}(i, r)
		}
		wg.Wait()

		type mixedPR struct {
			repo    resolvedRepo
			pr      ghPullRequest
			current bool
		}
		var merged []mixedPR
		var firstErr error
		for _, b := range batches {
			if b.err != nil {
				if firstErr == nil {
					firstErr = b.err
				}
				continue
			}
			for _, pr := range b.prs {
				merged = append(merged, mixedPR{
					repo:    b.repo,
					pr:      pr,
					current: isCurrentBranchPR(pr, b.repo.Branch, b.repo.HeadSHA),
				})
			}
		}
		if len(merged) == 0 && firstErr != nil {
			return nil, firstErr
		}
		sort.SliceStable(merged, func(i, j int) bool {
			if merged[i].current != merged[j].current {
				return merged[i].current
			}
			return merged[i].pr.UpdatedAt > merged[j].pr.UpdatedAt
		})

		items := make([]map[string]any, 0, len(merged))
		avatarURLs := make([]string, 0, len(merged))
		for _, m := range merged {
			built := buildPRCompactItems(loc, m.repo, []ghPullRequest{m.pr})
			for _, row := range built {
				prependRepoToSubtitle(row, m.repo.Slug())
				items = append(items, row)
			}
			if m.pr.User.AvatarURL != "" {
				avatarURLs = append(avatarURLs, m.pr.User.AvatarURL)
			}
		}
		res := map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "rest",
			"totalCount": len(items),
			"items":      items,
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil
	}

	// 完整 GitHub Search API（单次请求天然支持多仓 `repo:A/1 repo:A/2` 联合检索）
	searchStr := buildGitHubIssuesSearchString(parsed, repos, "pr", accountLogin)
	resp, err := p.fetchGitHubSearchIssues(ctx, host, searchStr, parsed.SortBy, parsed.SortOrder, defaultSearchResultLim)
	if err != nil {
		return nil, err
	}
	items, avatarURLs := buildSearchPRCompactItems(loc, repos[0], resp.Items, multiRepo)
	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "search",
		"totalCount": resp.TotalCount,
		"items":      items,
	}
	if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func (p *Plugin) queryRepoIssuesWithSearch(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	rawQuery string,
) (any, error) {
	parsed := parseGitHubSearchQueryForSession(rawQuery, sessionID, true)
	accountLogin := p.resolveAuthenticatedLogin(ctx, host)
	_, hasTok := p.readToken(ctx, host)
	if parsed.UsesMe && accountLogin == "" {
		accountLogin = p.resolveAuthenticatedLoginForMe(ctx, host)
	}
	if parsed.UsesMe && !hasTok && accountLogin == "" {
		return nil, errors.New(t(loc, "search.err_me_requires_login", nil))
	}

	if parsed.BoardOnly {
		return p.queryBoardTrackedIssues(ctx, host, loc, target, sessionID, parsed, accountLogin)
	}

	repos := resolveQueryTargetRepos(target, parsed)
	if len(repos) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "search",
			"totalCount": 0,
			"items":      []map[string]any{},
		}, nil
	}
	multiRepo := len(repos) > 1

	if parsed.DirectNum > 0 {
		type foundIssue struct {
			repo  resolvedRepo
			issue *ghIssue
			err   error
		}
		found := make([]foundIssue, len(repos))
		sem := make(chan struct{}, boardFetchConcurrency)
		var wg sync.WaitGroup
		for i, r := range repos {
			wg.Add(1)
			go func(idx int, rt resolvedRepo) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				it, err := p.fetchIssue(ctx, host, rt.Owner, rt.Repo, parsed.DirectNum)
				found[idx] = foundIssue{repo: rt, issue: it, err: err}
			}(i, r)
		}
		wg.Wait()

		items := make([]map[string]any, 0, len(repos))
		avatarURLs := make([]string, 0, len(repos))
		var firstRealErr error
		for _, f := range found {
			if f.err != nil {
				var apiErr *githubAPIError
				if !(errors.As(f.err, &apiErr) && apiErr.StatusCode == 404) && firstRealErr == nil {
					firstRealErr = f.err
				}
				continue
			}
			if f.issue == nil || f.issue.PullRequest != nil {
				continue
			}
			built := buildIssueCompactItems(loc, f.repo, []ghIssue{*f.issue})
			for _, row := range built {
				if multiRepo {
					prependRepoToSubtitle(row, f.repo.Slug())
				}
				items = append(items, row)
			}
			if f.issue.User.AvatarURL != "" {
				avatarURLs = append(avatarURLs, f.issue.User.AvatarURL)
			}
		}
		if len(items) == 0 && firstRealErr != nil {
			return nil, firstRealErr
		}
		res := map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "search",
			"totalCount": len(items),
			"items":      items,
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil
	}

	if simpleState, ok := extractSimpleListState(parsed, "issue"); ok {
		if !multiRepo {
			rt := repos[0]
			issues, iErr := p.fetchIssues(ctx, host, rt.Owner, rt.Repo, simpleState, 25)
			if iErr != nil {
				return nil, iErr
			}
			avatarURLs := make([]string, 0, len(issues))
			for _, it := range issues {
				if it.User.AvatarURL != "" {
					avatarURLs = append(avatarURLs, it.User.AvatarURL)
				}
			}
			res := map[string]any{
				"repo":       rt.Slug(),
				"queryMode":  "rest",
				"totalCount": len(issues),
				"items":      buildIssueCompactItems(loc, rt, issues),
			}
			if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
				res["avatarMap"] = avatarMap
			}
			return res, nil
		}

		perRepoLimit := max(10, 35/len(repos))
		type repoIssueBatch struct {
			repo   resolvedRepo
			issues []ghIssue
			err    error
		}
		batches := make([]repoIssueBatch, len(repos))
		sem := make(chan struct{}, boardFetchConcurrency)
		var wg sync.WaitGroup
		for i, r := range repos {
			wg.Add(1)
			go func(idx int, rt resolvedRepo) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				issues, iErr := p.fetchIssues(withoutHTTPProbeTracker(ctx), host, rt.Owner, rt.Repo, simpleState, perRepoLimit)
				batches[idx] = repoIssueBatch{repo: rt, issues: issues, err: iErr}
			}(i, r)
		}
		wg.Wait()

		type mixedIssue struct {
			repo  resolvedRepo
			issue ghIssue
		}
		var merged []mixedIssue
		var firstErr error
		for _, b := range batches {
			if b.err != nil {
				if firstErr == nil {
					firstErr = b.err
				}
				continue
			}
			for _, it := range b.issues {
				merged = append(merged, mixedIssue{repo: b.repo, issue: it})
			}
		}
		if len(merged) == 0 && firstErr != nil {
			return nil, firstErr
		}
		sort.SliceStable(merged, func(i, j int) bool {
			return merged[i].issue.UpdatedAt > merged[j].issue.UpdatedAt
		})
		items := make([]map[string]any, 0, len(merged))
		avatarURLs := make([]string, 0, len(merged))
		for _, m := range merged {
			built := buildIssueCompactItems(loc, m.repo, []ghIssue{m.issue})
			for _, row := range built {
				prependRepoToSubtitle(row, m.repo.Slug())
				items = append(items, row)
			}
			if m.issue.User.AvatarURL != "" {
				avatarURLs = append(avatarURLs, m.issue.User.AvatarURL)
			}
		}
		res := map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "rest",
			"totalCount": len(items),
			"items":      items,
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil
	}

	searchStr := buildGitHubIssuesSearchString(parsed, repos, "issue", accountLogin)
	resp, err := p.fetchGitHubSearchIssues(ctx, host, searchStr, parsed.SortBy, parsed.SortOrder, defaultSearchResultLim)
	if err != nil {
		return nil, err
	}
	items, avatarURLs := buildSearchIssueCompactItems(loc, repos[0], resp.Items, multiRepo)
	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "search",
		"totalCount": resp.TotalCount,
		"items":      items,
	}
	if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func (p *Plugin) queryRepoCommitsWithSearch(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	rawQuery string,
) (any, error) {
	parsed := parseGitHubSearchQueryForSession(rawQuery, sessionID, false)
	accountLogin := p.resolveAuthenticatedLogin(ctx, host)
	_, hasTok := p.readToken(ctx, host)
	if parsed.UsesMe && accountLogin == "" {
		accountLogin = p.resolveAuthenticatedLoginForMe(ctx, host)
	}
	if parsed.UsesMe && !hasTok && accountLogin == "" {
		return nil, errors.New(t(loc, "search.err_me_requires_login", nil))
	}

	if parsed.BoardOnly {
		return p.queryBoardTrackedCommits(ctx, host, loc, target, sessionID, parsed, accountLogin)
	}

	branch := target.Branch
	for _, qual := range parsed.Qualifiers {
		if !qual.Negated && (qual.Key == "branch" || qual.Key == "head" || qual.Key == "ref") && qual.Value != "" {
			branch = qual.Value
		}
	}
	commits, cErr := p.listUnifiedCommits(ctx, host, target, branch, 25)
	if cErr != nil && len(commits) == 0 {
		return nil, cErr
	}
	filtered := filterCommitsByParsedQuery(commits, parsed, accountLogin)
	avatarURLs := make([]string, 0, len(filtered))
	for _, c := range filtered {
		if c.AuthorAvatar != "" {
			avatarURLs = append(avatarURLs, c.AuthorAvatar)
		}
	}
	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "rest",
		"totalCount": len(filtered),
		"items":      buildCommitCompactItems(loc, target, filtered),
	}
	if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

// ==============================
// 看板已登记项（is:board）并发水合与附加条件过滤
// ==============================

// hasExplicitBoardStateQualifier 判断看板查询是否已显式指定状态限定词；
// 未指定时（含默认留空 `""`）优先仅展示非关闭/非完成项，仅在无活跃项时回退展示已关闭/已完成项。
func hasExplicitBoardStateQualifier(parsed parsedGitHubSearchQuery) bool {
	for _, q := range parsed.Qualifiers {
		switch q.Key {
		case "state", "status":
			return true
		case "is":
			switch strings.ToLower(strings.TrimSpace(q.Value)) {
			case "open", "closed", "merged", "unmerged", "draft", "all",
				"in_progress", "running", "active", "queued", "waiting", "pending",
				"failure", "failed", "success", "passed", "completed", "cancelled", "skipped":
				return true
			}
		}
	}
	return false
}

func isBoardPRActive(pr ghPullRequest) bool {
	st := prDisplayState(&pr)
	return st == "open" || st == "draft"
}

func isBoardIssueActive(it ghIssue) bool {
	return !strings.EqualFold(strings.TrimSpace(it.State), "closed")
}

func isBoardActionActive(run ghWorkflowRun) bool {
	switch workflowRunDisplayState(&run) {
	case "completed", "success", "failure", "timed_out", "action_required", "startup_failure", "cancelled", "skipped", "neutral", "stale":
		return false
	default:
		return true
	}
}

type resolvedBoardPREntry struct {
	track storedBoardTrack
	pr    *ghPullRequest
}

// resolveBoardTrackedPRs 拉取当前会话看板登记的全部 PR（含自动修复历史误标为 issue 的 PR 登记项）。
func (p *Plugin) resolveBoardTrackedPRs(ctx context.Context, host *pluginsdk.HostClient, sessionID string) []resolvedBoardPREntry {
	state := p.loadBoardSessionState(ctx, host, sessionID)
	sortBoardTracks(state.Tracks)

	candidates := make([]storedBoardTrack, 0, len(state.Tracks))
	for _, tr := range state.Tracks {
		if (tr.Kind == "pr" || tr.Kind == "issue") && tr.Number > 0 && tr.Owner != "" && tr.Repo != "" {
			candidates = append(candidates, tr)
			if len(candidates) >= maxBoardItemsFetch {
				break
			}
		}
	}
	if len(candidates) == 0 {
		return nil
	}

	type fetchOutcome struct {
		entry      resolvedBoardPREntry
		isPR       bool
		upgradedID string
	}
	outcomes := make([]fetchOutcome, len(candidates))
	sem := make(chan struct{}, boardFetchConcurrency)
	var wg sync.WaitGroup
	for i, tr := range candidates {
		wg.Add(1)
		go func(idx int, item storedBoardTrack) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if item.Kind == "pr" {
				pr, err := p.fetchPullRequest(withoutHTTPProbeTracker(ctx), host, item.Owner, item.Repo, item.Number)
				if err == nil && pr != nil {
					outcomes[idx] = fetchOutcome{entry: resolvedBoardPREntry{track: item, pr: pr}, isPR: true}
				} else {
					outcomes[idx] = fetchOutcome{entry: resolvedBoardPREntry{track: item}, isPR: true}
				}
				return
			}
			// 历史误以 issue 登记的 PR（如短链 `owner/repo#971`）：通过 /issues/{n} 探测 pull_request 字段自愈升格。
			issue, err := p.fetchIssue(withoutHTTPProbeTracker(ctx), host, item.Owner, item.Repo, item.Number)
			if err != nil || issue == nil || issue.PullRequest == nil {
				return
			}
			upgraded := item
			slug := item.Owner + "/" + item.Repo
			upgraded.Kind = "pr"
			upgraded.ItemID = fmt.Sprintf("pr:%s#%d", slug, item.Number)
			upgraded.OpenViewID = formatPRViewID(slug, item.Number)
			pr, pErr := p.fetchPullRequest(withoutHTTPProbeTracker(ctx), host, item.Owner, item.Repo, item.Number)
			if pErr == nil && pr != nil {
				upgraded.Title = firstNonEmpty(strings.TrimSpace(pr.Title), upgraded.Title)
				upgraded.State = prDisplayState(pr)
				upgraded.Lifecycle = lifecycleForEntityState(upgraded.State)
				upgraded.CanonicalURL = firstNonEmpty(strings.TrimSpace(pr.HTMLURL), upgraded.CanonicalURL)
			}
			outcomes[idx] = fetchOutcome{
				entry:      resolvedBoardPREntry{track: upgraded, pr: pr},
				isPR:       true,
				upgradedID: item.ItemID,
			}
		}(i, tr)
	}
	wg.Wait()

	var (
		results      []resolvedBoardPREntry
		seenResultID = make(map[string]bool, len(outcomes))
		upgradedByID map[string]storedBoardTrack
	)
	for _, out := range outcomes {
		if !out.isPR {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(out.entry.track.ItemID))
		if key != "" && seenResultID[key] {
			if out.upgradedID != "" {
				if upgradedByID == nil {
					upgradedByID = make(map[string]storedBoardTrack)
				}
				upgradedByID[out.upgradedID] = out.entry.track
			}
			continue
		}
		if key != "" {
			seenResultID[key] = true
		}
		results = append(results, out.entry)
		if out.upgradedID != "" {
			if upgradedByID == nil {
				upgradedByID = make(map[string]storedBoardTrack)
			}
			upgradedByID[out.upgradedID] = out.entry.track
		}
	}

	// 将已识别的误标条目合并回最新会话看板存储：重载最新状态并按新 ItemID 去重，避免并发覆盖与重复登记。
	if len(upgradedByID) > 0 && host != nil {
		latest := p.loadBoardSessionState(withoutHTTPProbeTracker(ctx), host, sessionID)
		changed := false
		deduped := make([]storedBoardTrack, 0, len(latest.Tracks))
		seenTrackID := make(map[string]int, len(latest.Tracks))
		for _, tr := range latest.Tracks {
			if up, ok := upgradedByID[tr.ItemID]; ok {
				tr.Kind = "pr"
				tr.ItemID = up.ItemID
				tr.OpenViewID = up.OpenViewID
				if up.Title != "" {
					tr.Title = up.Title
				}
				if up.State != "" {
					tr.State = up.State
					tr.Lifecycle = up.Lifecycle
				}
				if up.CanonicalURL != "" {
					tr.CanonicalURL = up.CanonicalURL
				}
				changed = true
			}
			k := strings.ToLower(strings.TrimSpace(tr.ItemID))
			if prevIdx, exists := seenTrackID[k]; exists {
				// 若同时存在旧 issue 升格项与原生 pr 项，合并保留人工优先级与更新时间戳。
				if tr.TrackSource == "manual" && deduped[prevIdx].TrackSource != "manual" {
					deduped[prevIdx].TrackSource = "manual"
				}
				if tr.UpdatedUnixMs > deduped[prevIdx].UpdatedUnixMs {
					deduped[prevIdx].UpdatedUnixMs = tr.UpdatedUnixMs
				}
				changed = true
				continue
			}
			seenTrackID[k] = len(deduped)
			deduped = append(deduped, tr)
		}
		if changed {
			latest.Tracks = deduped
			_ = p.saveBoardSessionState(withoutHTTPProbeTracker(ctx), host, sessionID, latest)
		}
	}
	return results
}

func (p *Plugin) queryBoardTrackedPRs(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	parsed parsedGitHubSearchQuery,
	accountLogin string,
) (any, error) {
	results := p.resolveBoardTrackedPRs(ctx, host, sessionID)
	if len(results) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "board",
			"boardEmpty": true,
			"totalCount": 0,
			"emptyText":  t(loc, "search.empty_board_prs", nil),
			"items":      []map[string]any{},
		}, nil
	}

	preferActiveOnly := !hasExplicitBoardStateQualifier(parsed)
	allItems := make([]map[string]any, 0, len(results))
	activeItems := make([]map[string]any, 0, len(results))
	allAvatars := make([]string, 0, len(results))
	activeAvatars := make([]string, 0, len(results))
	boardSlugs := make([]string, 0, len(results))
	for _, entry := range results {
		boardSlugs = append(boardSlugs, entry.track.Owner+"/"+entry.track.Repo)
	}
	mixedRepos := hasDistinctRepos(boardSlugs)
	for _, entry := range results {
		if !repoMatchesParsedRepoQualifiers(entry.track.Owner, entry.track.Repo, parsed) {
			continue
		}
		itemTarget := target
		itemTarget.Owner = entry.track.Owner
		itemTarget.Repo = entry.track.Repo
		var (
			row       map[string]any
			isActive  bool
			avatarURL string
		)
		if entry.pr != nil {
			if !matchesPRLocalQuery(*entry.pr, parsed, accountLogin) {
				continue
			}
			isActive = isBoardPRActive(*entry.pr)
			built := buildPRCompactItems(loc, itemTarget, []ghPullRequest{*entry.pr})
			if len(built) > 0 {
				row = built[0]
			}
			avatarURL = entry.pr.User.AvatarURL
		} else {
			fallbackPR := ghPullRequest{
				Number:  entry.track.Number,
				Title:   firstNonEmpty(entry.track.Title, fmt.Sprintf("PR #%d", entry.track.Number)),
				State:   fallbackTrackRawState(entry.track.State),
				Merged:  strings.EqualFold(entry.track.State, "merged"),
				Draft:   strings.EqualFold(entry.track.State, "draft"),
				HTMLURL: entry.track.CanonicalURL,
			}
			if !matchesPRLocalQuery(fallbackPR, parsed, accountLogin) {
				continue
			}
			isActive = isBoardPRActive(fallbackPR)
			built := buildPRCompactItems(loc, itemTarget, []ghPullRequest{fallbackPR})
			if len(built) > 0 {
				row = built[0]
			}
		}
		if row != nil {
			if mixedRepos {
				prependRepoToSubtitle(row, itemTarget.Slug())
			}
			row["boardTracked"] = true
			row["boardTrackSource"] = entry.track.TrackSource
			allItems = append(allItems, row)
			if avatarURL != "" {
				allAvatars = append(allAvatars, avatarURL)
			}
			if isActive {
				activeItems = append(activeItems, row)
				if avatarURL != "" {
					activeAvatars = append(activeAvatars, avatarURL)
				}
			}
		}
	}

	items := allItems
	avatarURLs := allAvatars
	if preferActiveOnly && len(activeItems) > 0 {
		items = activeItems
		avatarURLs = activeAvatars
	}

	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "board",
		"boardEmpty": false,
		"totalCount": len(items),
		"items":      items,
	}
	if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func (p *Plugin) queryBoardTrackedIssues(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	parsed parsedGitHubSearchQuery,
	accountLogin string,
) (any, error) {
	state := p.loadBoardSessionState(ctx, host, sessionID)
	sortBoardTracks(state.Tracks)
	tracks := make([]storedBoardTrack, 0, len(state.Tracks))
	for _, tr := range state.Tracks {
		if tr.Kind == "issue" && tr.Number > 0 && tr.Owner != "" && tr.Repo != "" {
			tracks = append(tracks, tr)
			if len(tracks) >= maxBoardItemsFetch {
				break
			}
		}
	}
	if len(tracks) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "board",
			"boardEmpty": true,
			"totalCount": 0,
			"emptyText":  t(loc, "search.empty_board_issues", nil),
			"items":      []map[string]any{},
		}, nil
	}

	type fetchedEntry struct {
		track storedBoardTrack
		issue *ghIssue
	}
	results := make([]fetchedEntry, len(tracks))
	sem := make(chan struct{}, boardFetchConcurrency)
	var wg sync.WaitGroup
	for i, tr := range tracks {
		wg.Add(1)
		go func(idx int, item storedBoardTrack) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			it, err := p.fetchIssue(withoutHTTPProbeTracker(ctx), host, item.Owner, item.Repo, item.Number)
			if err == nil && it != nil {
				results[idx] = fetchedEntry{track: item, issue: it}
			} else {
				results[idx] = fetchedEntry{track: item}
			}
		}(i, tr)
	}
	wg.Wait()

	preferActiveOnly := !hasExplicitBoardStateQualifier(parsed)
	allItems := make([]map[string]any, 0, len(results))
	activeItems := make([]map[string]any, 0, len(results))
	allAvatars := make([]string, 0, len(results))
	activeAvatars := make([]string, 0, len(results))
	boardSlugs := make([]string, 0, len(results))
	for _, entry := range results {
		boardSlugs = append(boardSlugs, entry.track.Owner+"/"+entry.track.Repo)
	}
	mixedRepos := hasDistinctRepos(boardSlugs)
	for _, entry := range results {
		if !repoMatchesParsedRepoQualifiers(entry.track.Owner, entry.track.Repo, parsed) {
			continue
		}
		itemTarget := target
		itemTarget.Owner = entry.track.Owner
		itemTarget.Repo = entry.track.Repo
		var (
			row       map[string]any
			isActive  bool
			avatarURL string
		)
		if entry.issue != nil {
			// 若该编号实为 Pull Request，不在 Issue 列表重复占位。
			if entry.issue.PullRequest != nil {
				continue
			}
			if !matchesIssueLocalQuery(*entry.issue, parsed, accountLogin) {
				continue
			}
			isActive = isBoardIssueActive(*entry.issue)
			built := buildIssueCompactItems(loc, itemTarget, []ghIssue{*entry.issue})
			if len(built) > 0 {
				row = built[0]
			}
			avatarURL = entry.issue.User.AvatarURL
		} else {
			fallbackIssue := ghIssue{
				Number:  entry.track.Number,
				Title:   firstNonEmpty(entry.track.Title, fmt.Sprintf("Issue #%d", entry.track.Number)),
				State:   fallbackTrackRawState(entry.track.State),
				HTMLURL: entry.track.CanonicalURL,
			}
			if !matchesIssueLocalQuery(fallbackIssue, parsed, accountLogin) {
				continue
			}
			isActive = isBoardIssueActive(fallbackIssue)
			built := buildIssueCompactItems(loc, itemTarget, []ghIssue{fallbackIssue})
			if len(built) > 0 {
				row = built[0]
			}
		}
		if row != nil {
			if mixedRepos {
				prependRepoToSubtitle(row, itemTarget.Slug())
			}
			row["boardTracked"] = true
			row["boardTrackSource"] = entry.track.TrackSource
			allItems = append(allItems, row)
			if avatarURL != "" {
				allAvatars = append(allAvatars, avatarURL)
			}
			if isActive {
				activeItems = append(activeItems, row)
				if avatarURL != "" {
					activeAvatars = append(activeAvatars, avatarURL)
				}
			}
		}
	}

	items := allItems
	avatarURLs := allAvatars
	if preferActiveOnly && len(activeItems) > 0 {
		items = activeItems
		avatarURLs = activeAvatars
	}

	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "board",
		"boardEmpty": false,
		"totalCount": len(items),
		"items":      items,
	}
	if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func (p *Plugin) queryBoardTrackedCommits(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	parsed parsedGitHubSearchQuery,
	accountLogin string,
) (any, error) {
	state := p.loadBoardSessionState(ctx, host, sessionID)
	sortBoardTracks(state.Tracks)
	tracks := make([]storedBoardTrack, 0, len(state.Tracks))
	for _, tr := range state.Tracks {
		if tr.Kind == "commit" && tr.SHA != "" {
			tracks = append(tracks, tr)
			if len(tracks) >= maxBoardItemsFetch {
				break
			}
		}
	}
	if len(tracks) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "board",
			"boardEmpty": true,
			"totalCount": 0,
			"emptyText":  t(loc, "search.empty_board_commits", nil),
			"items":      []map[string]any{},
		}, nil
	}

	items := make([]map[string]any, 0, len(tracks))
	for _, tr := range tracks {
		itemTarget := target
		if tr.Owner != "" && tr.Repo != "" {
			itemTarget.Owner = tr.Owner
			itemTarget.Repo = tr.Repo
		}
		uc := unifiedCommitItem{
			Hash:      tr.SHA,
			ShortHash: shortCommitSHA(tr.SHA),
			Subject:   firstNonEmpty(tr.Title, "@"+shortCommitSHA(tr.SHA)),
			URL:       tr.CanonicalURL,
			Source:    "board_track",
		}
		if len(filterCommitsByParsedQuery([]unifiedCommitItem{uc}, parsed, accountLogin)) == 0 {
			continue
		}
		built := buildCommitCompactItems(loc, itemTarget, []unifiedCommitItem{uc})
		if len(built) > 0 {
			built[0]["boardTracked"] = true
			built[0]["boardTrackSource"] = tr.TrackSource
			items = append(items, built[0])
		}
	}
	return map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "board",
		"boardEmpty": false,
		"totalCount": len(items),
		"items":      items,
	}, nil
}

// ==============================
// GitHub /search/issues 请求与结果映射
// ==============================

func extractSimpleListState(parsed parsedGitHubSearchQuery, kind string) (string, bool) {
	if parsed.BoardOnly || len(parsed.FreeTerms) > 0 || len(parsed.Mentions) > 0 || parsed.DirectNum > 0 {
		return "", false
	}
	if parsed.SortBy != "" && !(parsed.SortBy == "updated" && parsed.SortOrder == "desc") {
		return "", false
	}
	if len(parsed.Qualifiers) == 0 {
		return "all", true
	}
	stateVal := ""
	for _, q := range parsed.Qualifiers {
		if q.Key == "repo" {
			// repo: / -repo: 已由 resolveQueryTargetRepos 精确收敛，不阻断高配额 REST 快路径。
			continue
		}
		if q.Negated {
			return "", false
		}
		val := strings.ToLower(strings.TrimSpace(q.Value))
		switch q.Key {
		case "is":
			if val == kind || (kind == "pr" && val == "pull-request") {
				continue
			}
			if val == "open" || val == "closed" || val == "all" {
				if stateVal != "" && stateVal != val {
					return "", false
				}
				stateVal = val
				continue
			}
			return "", false
		case "state":
			if val == "open" || val == "closed" || val == "all" {
				if stateVal != "" && stateVal != val {
					return "", false
				}
				stateVal = val
				continue
			}
			return "", false
		default:
			return "", false
		}
	}
	if stateVal == "" {
		stateVal = "all"
	}
	return stateVal, true
}

func buildGitHubIssuesSearchString(parsed parsedGitHubSearchQuery, repos []resolvedRepo, kind, accountLogin string) string {
	parts := make([]string, 0, len(parsed.Qualifiers)+len(parsed.Mentions)+len(parsed.FreeTerms)+len(repos)+2)
	hasPositiveRepo := false
	hasType := false

	for _, q := range parsed.Qualifiers {
		val := strings.TrimSpace(q.Value)
		if val == "" {
			continue
		}
		if strings.EqualFold(val, "@me") && accountLogin != "" {
			val = accountLogin
		}
		prefix := ""
		if q.Negated {
			prefix = "-"
		}
		switch q.Key {
		case "repo":
			if !q.Negated {
				hasPositiveRepo = true
			}
			parts = append(parts, prefix+"repo:"+quoteSearchValueIfNeeded(val))
		case "type":
			hasType = true
			parts = append(parts, prefix+"type:"+quoteSearchValueIfNeeded(val))
		case "is":
			lv := strings.ToLower(val)
			if lv == "pr" || lv == "issue" || lv == "pull-request" {
				hasType = true
			}
			if lv == "all" {
				continue
			}
			parts = append(parts, prefix+"is:"+quoteSearchValueIfNeeded(val))
		case "state":
			lv := strings.ToLower(val)
			if lv == "all" {
				continue
			}
			if lv == "merged" {
				parts = append(parts, prefix+"is:merged")
			} else if lv == "open" || lv == "closed" {
				parts = append(parts, prefix+"is:"+lv)
			} else {
				parts = append(parts, prefix+"state:"+quoteSearchValueIfNeeded(val))
			}
		default:
			parts = append(parts, prefix+q.Key+":"+quoteSearchValueIfNeeded(val))
		}
	}

	for _, m := range parsed.Mentions {
		target := m
		if strings.EqualFold(target, "me") {
			if accountLogin != "" {
				target = accountLogin
			} else {
				target = "@me"
			}
		}
		parts = append(parts, "involves:"+quoteSearchValueIfNeeded(target))
	}

	if !hasPositiveRepo && len(repos) > 0 {
		repoTerms := make([]string, 0, len(repos))
		for _, r := range repos {
			if s := strings.TrimSpace(r.Slug()); s != "" {
				repoTerms = append(repoTerms, "repo:"+s)
			}
		}
		parts = append(repoTerms, parts...)
	}
	if !hasType {
		if kind == "pr" {
			parts = append([]string{"is:pr"}, parts...)
		} else {
			parts = append([]string{"is:issue"}, parts...)
		}
	}
	for _, term := range parsed.FreeTerms {
		parts = append(parts, quoteSearchValueIfNeeded(term))
	}
	return strings.Join(parts, " ")
}

func (p *Plugin) fetchGitHubSearchIssues(
	ctx context.Context,
	host *pluginsdk.HostClient,
	queryStr, sortBy, sortOrder string,
	limit int,
) (*ghSearchIssuesResp, error) {
	if limit <= 0 || limit > 100 {
		limit = defaultSearchResultLim
	}
	q := url.Values{}
	q.Set("q", queryStr)
	q.Set("per_page", strconv.Itoa(limit))
	if sortBy != "" {
		q.Set("sort", sortBy)
	} else {
		q.Set("sort", "updated")
	}
	if sortOrder == "asc" || sortOrder == "desc" {
		q.Set("order", sortOrder)
	} else {
		q.Set("order", "desc")
	}
	var resp ghSearchIssuesResp
	if err := p.githubGetPath(ctx, host, "search/issues?"+q.Encode(), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func buildSearchPRCompactItems(loc string, fallback resolvedRepo, rawItems []ghSearchIssuesItem, showRepoPrefix bool) ([]map[string]any, []string) {
	items := make([]map[string]any, 0, len(rawItems))
	avatarURLs := make([]string, 0, len(rawItems))
	slugs := make([]string, 0, len(rawItems))
	resolvedTargets := make([]resolvedRepo, len(rawItems))
	for i, it := range rawItems {
		rt := extractRepoFromSearchItem(it, fallback)
		resolvedTargets[i] = rt
		slugs = append(slugs, rt.Slug())
	}
	needPrefix := showRepoPrefix || hasDistinctRepos(slugs)
	for i, it := range rawItems {
		mergedAt := ""
		if it.PullRequest != nil {
			mergedAt = strings.TrimSpace(it.PullRequest.MergedAt)
		}
		pr := ghPullRequest{
			Number:    it.Number,
			Title:     it.Title,
			State:     it.State,
			Draft:     it.Draft,
			Merged:    mergedAt != "",
			MergedAt:  mergedAt,
			HTMLURL:   it.HTMLURL,
			User:      it.User,
			Assignees: it.Assignees,
			Labels:    it.Labels,
			Milestone: it.Milestone,
			Comments:  it.Comments,
			CreatedAt: it.CreatedAt,
			UpdatedAt: it.UpdatedAt,
		}
		built := buildPRCompactItems(loc, resolvedTargets[i], []ghPullRequest{pr})
		for _, row := range built {
			if needPrefix {
				prependRepoToSubtitle(row, resolvedTargets[i].Slug())
			}
			items = append(items, row)
		}
		if it.User.AvatarURL != "" {
			avatarURLs = append(avatarURLs, it.User.AvatarURL)
		}
	}
	return items, avatarURLs
}

func buildSearchIssueCompactItems(loc string, fallback resolvedRepo, rawItems []ghSearchIssuesItem, showRepoPrefix bool) ([]map[string]any, []string) {
	items := make([]map[string]any, 0, len(rawItems))
	avatarURLs := make([]string, 0, len(rawItems))
	slugs := make([]string, 0, len(rawItems))
	resolvedTargets := make([]resolvedRepo, len(rawItems))
	for i, it := range rawItems {
		rt := extractRepoFromSearchItem(it, fallback)
		resolvedTargets[i] = rt
		if it.PullRequest == nil {
			slugs = append(slugs, rt.Slug())
		}
	}
	needPrefix := showRepoPrefix || hasDistinctRepos(slugs)
	for i, it := range rawItems {
		if it.PullRequest != nil {
			continue
		}
		issue := ghIssue{
			Number:      it.Number,
			Title:       it.Title,
			State:       it.State,
			StateReason: it.StateReason,
			HTMLURL:     it.HTMLURL,
			User:        it.User,
			Assignees:   it.Assignees,
			Labels:      it.Labels,
			Milestone:   it.Milestone,
			Comments:    it.Comments,
			CreatedAt:   it.CreatedAt,
			UpdatedAt:   it.UpdatedAt,
		}
		built := buildIssueCompactItems(loc, resolvedTargets[i], []ghIssue{issue})
		for _, row := range built {
			if needPrefix {
				prependRepoToSubtitle(row, resolvedTargets[i].Slug())
			}
			items = append(items, row)
		}
		if it.User.AvatarURL != "" {
			avatarURLs = append(avatarURLs, it.User.AvatarURL)
		}
	}
	return items, avatarURLs
}

// ==============================
// 看板/提交场景的本地限定词求值辅助
// ==============================

func fallbackTrackRawState(trackState string) string {
	switch strings.ToLower(strings.TrimSpace(trackState)) {
	case "closed", "merged":
		return "closed"
	default:
		return "open"
	}
}

func matchesPRLocalQuery(pr ghPullRequest, parsed parsedGitHubSearchQuery, accountLogin string) bool {
	milestoneTitle := ""
	if pr.Milestone != nil {
		milestoneTitle = strings.TrimSpace(pr.Milestone.Title)
	}
	if !matchesCommonQualifiers(
		parsed,
		accountLogin,
		prDisplayState(&pr),
		pr.Draft,
		pr.Merged || pr.MergedAt != "",
		pr.User.Login,
		pr.Assignees,
		pr.Labels,
		pr.Head.Ref,
		pr.Base.Ref,
		milestoneTitle,
		pr.ReviewDecision,
		pr.RequestedReviewers,
		pr.RequestedTeams,
		fmt.Sprintf("#%d %s %s %s %s", pr.Number, pr.Title, pr.User.Login, pr.Head.Ref, pr.Base.Ref),
	) {
		return false
	}
	return true
}

func matchesIssueLocalQuery(it ghIssue, parsed parsedGitHubSearchQuery, accountLogin string) bool {
	milestoneTitle := ""
	if it.Milestone != nil {
		milestoneTitle = strings.TrimSpace(it.Milestone.Title)
	}
	return matchesCommonQualifiers(
		parsed,
		accountLogin,
		strings.ToLower(strings.TrimSpace(it.State)),
		false,
		false,
		it.User.Login,
		it.Assignees,
		it.Labels,
		"",
		"",
		milestoneTitle,
		"",
		nil,
		nil,
		fmt.Sprintf("#%d %s %s", it.Number, it.Title, it.User.Login),
	)
}

func matchesCommonQualifiers(
	parsed parsedGitHubSearchQuery,
	accountLogin, displayState string,
	isDraft, isMerged bool,
	authorLogin string,
	assignees []ghUser,
	labels []ghLabel,
	headRef, baseRef, milestoneTitle, reviewDecision string,
	requestedReviewers []ghUser,
	requestedTeams []ghTeam,
	searchableText string,
) bool {
	resolveHandle := func(v string) string {
		if strings.EqualFold(v, "@me") || strings.EqualFold(v, "me") {
			return accountLogin
		}
		return strings.TrimPrefix(v, "@")
	}
	hasAssignee := func(target string) bool {
		for _, a := range assignees {
			if strings.EqualFold(a.Login, target) {
				return true
			}
		}
		return false
	}
	hasRequestedReviewer := func(target string) bool {
		for _, r := range requestedReviewers {
			if strings.EqualFold(r.Login, target) {
				return true
			}
		}
		for _, tm := range requestedTeams {
			if strings.EqualFold(tm.Slug, target) || strings.EqualFold(tm.CombinedSlug, target) {
				return true
			}
		}
		return false
	}
	hasLabel := func(target string) bool {
		for _, lb := range labels {
			if strings.EqualFold(lb.Name, target) {
				return true
			}
		}
		return false
	}

	for _, q := range parsed.Qualifiers {
		val := strings.TrimSpace(q.Value)
		lv := strings.ToLower(val)
		matched := true
		switch q.Key {
		case "is", "state":
			switch lv {
			case "open":
				matched = displayState == "open" || displayState == "draft"
			case "closed":
				matched = displayState == "closed" || displayState == "merged" || isMerged
			case "merged":
				matched = displayState == "merged" || isMerged
			case "unmerged":
				matched = !isMerged && displayState != "merged"
			case "draft":
				matched = isDraft || displayState == "draft"
			case "all", "pr", "issue":
				matched = true
			}
		case "author":
			target := resolveHandle(val)
			matched = target == "" || strings.EqualFold(authorLogin, target)
		case "assignee":
			target := resolveHandle(val)
			matched = target == "" || hasAssignee(target)
		case "involves", "mentions":
			target := resolveHandle(val)
			matched = target == "" || strings.EqualFold(authorLogin, target) || hasAssignee(target) || hasRequestedReviewer(target)
		case "review-requested":
			target := resolveHandle(val)
			matched = target == "" || hasRequestedReviewer(target)
		case "review":
			rd := strings.ToUpper(strings.TrimSpace(reviewDecision))
			switch lv {
			case "approved":
				matched = rd == "APPROVED"
			case "changes_requested":
				matched = rd == "CHANGES_REQUESTED"
			case "required":
				matched = rd == "REVIEW_REQUIRED" || (rd == "" && (len(requestedReviewers) > 0 || len(requestedTeams) > 0))
			case "none":
				matched = rd == "" && len(requestedReviewers) == 0 && len(requestedTeams) == 0
			}
		case "milestone":
			matched = milestoneTitle != "" && strings.EqualFold(milestoneTitle, val)
		case "label":
			matched = hasLabel(val)
		case "head":
			matched = strings.Contains(strings.ToLower(headRef), lv)
		case "base":
			matched = strings.EqualFold(baseRef, val)
		}
		if q.Negated {
			matched = !matched
		}
		if !matched {
			return false
		}
	}

	for _, m := range parsed.Mentions {
		target := resolveHandle(m)
		if target != "" && !strings.EqualFold(authorLogin, target) && !hasAssignee(target) {
			return false
		}
	}

	haystack := strings.ToLower(searchableText)
	for _, term := range parsed.FreeTerms {
		if !strings.Contains(haystack, strings.ToLower(term)) {
			return false
		}
	}
	return true
}

func filterCommitsByParsedQuery(commits []unifiedCommitItem, parsed parsedGitHubSearchQuery, accountLogin string) []unifiedCommitItem {
	if len(parsed.Qualifiers) == 0 && len(parsed.Mentions) == 0 && len(parsed.FreeTerms) == 0 {
		return commits
	}
	out := make([]unifiedCommitItem, 0, len(commits))
	for _, c := range commits {
		ok := true
		for _, q := range parsed.Qualifiers {
			val := strings.TrimSpace(q.Value)
			lv := strings.ToLower(val)
			matched := true
			switch q.Key {
			case "author":
				target := val
				if strings.EqualFold(val, "@me") {
					target = accountLogin
				}
				target = strings.TrimPrefix(target, "@")
				matched = target == "" ||
					strings.EqualFold(c.AuthorLogin, target) ||
					strings.Contains(strings.ToLower(c.AuthorName), strings.ToLower(target))
			case "sha", "commit":
				matched = strings.HasPrefix(strings.ToLower(c.Hash), lv) || strings.HasPrefix(strings.ToLower(c.ShortHash), lv)
			}
			if q.Negated {
				matched = !matched
			}
			if !matched {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		for _, m := range parsed.Mentions {
			target := m
			if strings.EqualFold(target, "me") {
				target = accountLogin
			}
			if target != "" &&
				!strings.EqualFold(c.AuthorLogin, target) &&
				!strings.Contains(strings.ToLower(c.AuthorName), strings.ToLower(target)) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		haystack := strings.ToLower(c.Hash + " " + c.ShortHash + " " + c.Subject + " " + c.AuthorName + " " + c.AuthorLogin)
		for _, term := range parsed.FreeTerms {
			if !strings.Contains(haystack, strings.ToLower(term)) {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, c)
		}
	}
	return out
}

// ==============================
// 声明式限定词搜索框配置构建（供 ui.sdui@v1 search[mode=qualifier] 通用消费）
// ==============================

func buildGitHubSearchNodeProps(loc, accountLogin string, target resolvedRepo) map[string]any {
	meDesc := t(loc, "search.val_me_desc_generic", nil)
	accountHandle := ""
	if strings.TrimSpace(accountLogin) != "" {
		accountHandle = "@" + strings.TrimSpace(accountLogin)
		meDesc = t(loc, "search.val_me_desc_account", map[string]string{"login": strings.TrimSpace(accountLogin)})
	}

	meValue := map[string]any{
		"value":       "@me",
		"label":       "@me",
		"description": meDesc,
	}

	repoValues := make([]map[string]any, 0, len(target.Candidates)+1)
	seenRepo := make(map[string]bool)
	for _, c := range target.Candidates {
		key := strings.ToLower(strings.TrimSpace(c.Slug))
		if key == "" || seenRepo[key] {
			continue
		}
		seenRepo[key] = true
		entry := map[string]any{
			"value": c.Slug,
			"label": c.Slug,
		}
		if c.Branch != "" {
			entry["description"] = t(loc, "view.branch_badge", map[string]string{"branch": c.Branch})
		}
		repoValues = append(repoValues, entry)
	}
	if curSlug := target.Slug(); curSlug != "" && !seenRepo[strings.ToLower(curSlug)] {
		repoValues = append([]map[string]any{{
			"value": curSlug,
			"label": curSlug,
		}}, repoValues...)
	}

	qualifiers := []map[string]any{
		{
			"key":         "is",
			"label":       t(loc, "search.qual_is_label", nil),
			"description": t(loc, "search.qual_is_desc", nil),
			"icon":        "layout-grid",
			"scopes":      []string{"prs", "issues", "stacks", "actions"},
			"values": []map[string]any{
				{"value": "board", "label": "board", "description": t(loc, "search.val_board_desc", nil)},
				{"value": "open", "label": "open", "description": t(loc, "search.val_open_desc", nil), "scopes": []string{"prs", "issues", "stacks"}},
				{"value": "closed", "label": "closed", "description": t(loc, "search.val_closed_desc", nil), "scopes": []string{"prs", "issues", "stacks"}},
				{"value": "merged", "label": "merged", "description": t(loc, "search.val_merged_desc", nil), "scopes": []string{"prs", "stacks"}},
				{"value": "draft", "label": "draft", "description": t(loc, "search.val_draft_desc", nil), "scopes": []string{"prs", "stacks"}},
				{"value": "unmerged", "label": "unmerged", "description": t(loc, "search.val_unmerged_desc", nil), "scopes": []string{"prs", "stacks"}},
				{"value": "in_progress", "label": "in_progress", "description": t(loc, "search.val_action_running_desc", nil), "scopes": []string{"actions"}},
				{"value": "queued", "label": "queued", "description": t(loc, "search.val_action_queued_desc", nil), "scopes": []string{"actions"}},
				{"value": "failure", "label": "failure", "description": t(loc, "search.val_action_failure_desc", nil), "scopes": []string{"actions"}},
				{"value": "success", "label": "success", "description": t(loc, "search.val_action_success_desc", nil), "scopes": []string{"actions"}},
				{"value": "cancelled", "label": "cancelled", "description": t(loc, "search.val_action_cancelled_desc", nil), "scopes": []string{"actions"}},
				{"value": "all", "label": "all", "description": t(loc, "search.val_all_desc", nil)},
			},
		},
		{
			"key":         "repo",
			"label":       t(loc, "search.qual_repo_label", nil),
			"description": t(loc, "search.qual_repo_desc", nil),
			"icon":        "folder-git-2",
			"scopes":      []string{"prs", "issues", "stacks", "actions"},
			"values":      repoValues,
		},
		{
			"key":         "state",
			"label":       t(loc, "search.qual_state_label", nil),
			"description": t(loc, "search.qual_state_desc", nil),
			"icon":        "circle-dashed",
			"scopes":      []string{"prs", "issues", "stacks"},
			"values": []map[string]any{
				{"value": "open", "label": "open", "description": t(loc, "search.val_open_desc", nil)},
				{"value": "closed", "label": "closed", "description": t(loc, "search.val_closed_desc", nil)},
				{"value": "all", "label": "all", "description": t(loc, "search.val_all_desc", nil)},
			},
		},
		{
			"key":         "status",
			"label":       t(loc, "search.qual_status_label", nil),
			"description": t(loc, "search.qual_status_desc", nil),
			"icon":        "circle-dashed",
			"scopes":      []string{"actions"},
			"values": []map[string]any{
				{"value": "in_progress", "label": "in_progress", "description": t(loc, "search.val_action_running_desc", nil)},
				{"value": "queued", "label": "queued", "description": t(loc, "search.val_action_queued_desc", nil)},
				{"value": "failure", "label": "failure", "description": t(loc, "search.val_action_failure_desc", nil)},
				{"value": "success", "label": "success", "description": t(loc, "search.val_action_success_desc", nil)},
				{"value": "cancelled", "label": "cancelled", "description": t(loc, "search.val_action_cancelled_desc", nil)},
				{"value": "all", "label": "all", "description": t(loc, "search.val_all_desc", nil)},
			},
		},
		{
			"key":         "author",
			"label":       t(loc, "search.qual_author_label", nil),
			"description": t(loc, "search.qual_author_desc", nil),
			"icon":        "user",
			"scopes":      []string{"prs", "issues", "stacks"},
			"values":      []map[string]any{meValue},
		},
		{
			"key":         "actor",
			"label":       t(loc, "search.qual_actor_label", nil),
			"description": t(loc, "search.qual_actor_desc", nil),
			"icon":        "user",
			"scopes":      []string{"actions"},
			"values":      []map[string]any{meValue},
		},
		{
			"key":         "assignee",
			"label":       t(loc, "search.qual_assignee_label", nil),
			"description": t(loc, "search.qual_assignee_desc", nil),
			"icon":        "user-check",
			"scopes":      []string{"prs", "issues"},
			"values":      []map[string]any{meValue},
		},
		{
			"key":         "involves",
			"label":       t(loc, "search.qual_involves_label", nil),
			"description": t(loc, "search.qual_involves_desc", nil),
			"icon":        "users",
			"scopes":      []string{"prs", "issues", "stacks"},
			"values":      []map[string]any{meValue},
		},
		{
			"key":         "mentions",
			"label":       t(loc, "search.qual_mentions_label", nil),
			"description": t(loc, "search.qual_mentions_desc", nil),
			"icon":        "at-sign",
			"scopes":      []string{"prs", "issues"},
			"values":      []map[string]any{meValue},
		},
		{
			"key":         "label",
			"label":       t(loc, "search.qual_label_label", nil),
			"description": t(loc, "search.qual_label_desc", nil),
			"icon":        "tag",
			"scopes":      []string{"prs", "issues", "stacks"},
			"values":      []map[string]any{},
		},
		{
			"key":         "review",
			"label":       t(loc, "search.qual_review_label", nil),
			"description": t(loc, "search.qual_review_desc", nil),
			"icon":        "git-pull-request",
			"scopes":      []string{"prs", "stacks"},
			"values": []map[string]any{
				{"value": "required", "label": "required", "description": t(loc, "search.val_review_required", nil)},
				{"value": "approved", "label": "approved", "description": t(loc, "search.val_review_approved", nil)},
				{"value": "changes_requested", "label": "changes_requested", "description": t(loc, "search.val_review_changes", nil)},
				{"value": "none", "label": "none", "description": t(loc, "search.val_review_none", nil)},
			},
		},
		{
			"key":         "review-requested",
			"label":       t(loc, "search.qual_review_requested_label", nil),
			"description": t(loc, "search.qual_review_requested_desc", nil),
			"icon":        "eye",
			"scopes":      []string{"prs", "stacks"},
			"values":      []map[string]any{meValue},
		},
		{
			"key":         "reviewed-by",
			"label":       t(loc, "search.qual_reviewed_by_label", nil),
			"description": t(loc, "search.qual_reviewed_by_desc", nil),
			"icon":        "check-circle",
			"scopes":      []string{"prs"},
			"values":      []map[string]any{meValue},
		},
		{
			"key":         "base",
			"label":       t(loc, "search.qual_base_label", nil),
			"description": t(loc, "search.qual_base_desc", nil),
			"icon":        "git-branch",
			"scopes":      []string{"prs", "stacks"},
			"values": []map[string]any{
				{"value": "main", "label": "main"},
			},
		},
		{
			"key":         "head",
			"label":       t(loc, "search.qual_head_label", nil),
			"description": t(loc, "search.qual_head_desc", nil),
			"icon":        "git-branch",
			"scopes":      []string{"prs", "stacks"},
			"values":      []map[string]any{},
		},
		{
			"key":         "branch",
			"label":       t(loc, "search.qual_branch_label", nil),
			"description": t(loc, "search.qual_branch_desc", nil),
			"icon":        "git-branch",
			"scopes":      []string{"actions"},
			"values": []map[string]any{
				{"value": "main", "label": "main"},
			},
		},
		{
			"key":         "event",
			"label":       t(loc, "search.qual_event_label", nil),
			"description": t(loc, "search.qual_event_desc", nil),
			"icon":        "zap",
			"scopes":      []string{"actions"},
			"values": []map[string]any{
				{"value": "pull_request", "label": "pull_request"},
				{"value": "push", "label": "push"},
				{"value": "workflow_dispatch", "label": "workflow_dispatch"},
				{"value": "schedule", "label": "schedule"},
				{"value": "release", "label": "release"},
			},
		},
		{
			"key":         "workflow",
			"label":       t(loc, "search.qual_workflow_label", nil),
			"description": t(loc, "search.qual_workflow_desc", nil),
			"icon":        "workflow",
			"scopes":      []string{"actions"},
			"values":      []map[string]any{},
		},
		{
			"key":         "milestone",
			"label":       t(loc, "search.qual_milestone_label", nil),
			"description": t(loc, "search.qual_milestone_desc", nil),
			"icon":        "milestone",
			"scopes":      []string{"prs", "issues"},
			"values":      []map[string]any{},
		},
		{
			"key":         "sort",
			"label":       t(loc, "search.qual_sort_label", nil),
			"description": t(loc, "search.qual_sort_desc", nil),
			"icon":        "arrow-up-down",
			"scopes":      []string{"prs", "issues"},
			"values": []map[string]any{
				{"value": "updated-desc", "label": "updated-desc", "description": t(loc, "search.val_sort_updated", nil)},
				{"value": "created-desc", "label": "created-desc", "description": t(loc, "search.val_sort_created", nil)},
				{"value": "comments-desc", "label": "comments-desc", "description": t(loc, "search.val_sort_comments", nil)},
			},
		},
	}

	presets := []map[string]any{
		{"label": t(loc, "search.preset_board", nil), "query": ""},
		{"label": t(loc, "search.preset_board_all", nil), "query": "is:board is:all"},
		{"label": t(loc, "search.preset_me", nil), "query": "@me is:open", "scopes": []string{"prs", "issues", "stacks"}},
		{"label": t(loc, "search.preset_authored", nil), "query": "author:@me is:open", "scopes": []string{"prs", "issues", "stacks"}},
		{"label": t(loc, "search.preset_review_req", nil), "query": "review-requested:@me is:open", "scopes": []string{"prs"}},
		{"label": t(loc, "search.preset_open", nil), "query": "is:open", "scopes": []string{"prs", "issues", "stacks"}},
		{"label": t(loc, "search.preset_action_recent", nil), "query": "is:all", "scopes": []string{"actions"}},
		{"label": t(loc, "search.preset_action_running", nil), "query": "is:in_progress", "scopes": []string{"actions"}},
		{"label": t(loc, "search.preset_action_failure", nil), "query": "is:failure", "scopes": []string{"actions"}},
		{"label": t(loc, "search.preset_action_me", nil), "query": "actor:@me", "scopes": []string{"actions"}},
	}

	return map[string]any{
		"mode":          "qualifier",
		"placeholder":   t(loc, "search.placeholder", nil),
		"accountHandle": accountHandle,
		"scopeStateKey": "root_tab",
		"qualifiers":    qualifiers,
		"presets":       presets,
	}
}

func buildEmptyQuickFilters(loc, kind string) []map[string]string {
	switch kind {
	case "actions":
		return []map[string]string{
			{"label": t(loc, "search.preset_action_recent", nil), "query": "is:all"},
			{"label": t(loc, "search.preset_action_running", nil), "query": "is:in_progress"},
			{"label": t(loc, "search.preset_action_failure", nil), "query": "is:failure"},
			{"label": t(loc, "search.preset_action_me", nil), "query": "actor:@me"},
		}
	case "stacks":
		return []map[string]string{
			{"label": t(loc, "search.preset_open", nil), "query": "is:open"},
			{"label": t(loc, "search.preset_me", nil), "query": "@me is:open"},
			{"label": t(loc, "search.preset_include_closed", nil), "query": "state:all"},
		}
	case "commits":
		return []map[string]string{
			{"label": t(loc, "search.preset_all_commits", nil), "query": "is:all"},
			{"label": t(loc, "search.preset_author_me", nil), "query": "author:@me"},
		}
	default:
		out := []map[string]string{
			{"label": t(loc, "search.preset_me", nil), "query": "@me is:open"},
			{"label": t(loc, "search.preset_authored", nil), "query": "author:@me is:open"},
			{"label": t(loc, "search.preset_open", nil), "query": "is:open"},
		}
		if kind == "prs" {
			out = append(out, map[string]string{
				"label": t(loc, "search.preset_review_req", nil),
				"query": "review-requested:@me is:open",
			})
		}
		return out
	}
}
