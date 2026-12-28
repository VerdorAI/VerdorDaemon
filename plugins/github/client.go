package github

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"github.com/cli/go-gh/v2/pkg/api"
)

// ==============================
// GitHub REST / GraphQL 数据模型与 go-gh/v2/pkg/api 零特权桥接（design/0078 §6、spec/0010 §3.2）
// ==============================

const (
	defaultGitHubHost     = "github.com"
	anonTokenSentinel     = "__verdor_anonymous__"
	httpCacheSoftTTL      = 30 * time.Second
	maxCachedEntries      = 128
	maxRequestPayloadSize = 2 * 1024 * 1024
	settingDefaultKey     = "default_repo"
	settingFilterKey      = "filter_state"
	settingGitHubHostKey  = "github_host"
)

var githubUserAgent = "VerdorDaemon-BuiltinGitHub/" + PluginVersion

type ghUser struct {
	Login     string `json:"login"`
	Name      string `json:"name,omitempty"`
	AvatarURL string `json:"avatar_url,omitempty"`
	HTMLURL   string `json:"html_url,omitempty"`
}

type ghLabel struct {
	Name        string `json:"name"`
	Color       string `json:"color"`
	Description string `json:"description,omitempty"`
}

type ghMilestone struct {
	Title        string `json:"title"`
	State        string `json:"state"`
	OpenIssues   int    `json:"open_issues"`
	ClosedIssues int    `json:"closed_issues"`
}

type ghBranchRef struct {
	Ref string `json:"ref"`
	SHA string `json:"sha"`
}

type ghPullRequest struct {
	Number             int          `json:"number"`
	Title              string       `json:"title"`
	Body               string       `json:"body"`
	State              string       `json:"state"`
	Draft              bool         `json:"draft"`
	Merged             bool         `json:"merged"`
	MergedAt           string       `json:"merged_at"`
	HTMLURL            string       `json:"html_url"`
	User               ghUser       `json:"user"`
	Head               ghBranchRef  `json:"head"`
	Base               ghBranchRef  `json:"base"`
	Additions          int          `json:"additions"`
	Deletions          int          `json:"deletions"`
	ChangedFiles       int          `json:"changed_files,omitempty"`
	Comments           int          `json:"comments"`
	ReviewDecision     string       `json:"review_decision,omitempty"`
	AuthorAssociation  string       `json:"author_association,omitempty"`
	Assignees          []ghUser     `json:"assignees,omitempty"`
	RequestedReviewers []ghUser     `json:"requested_reviewers,omitempty"`
	RequestedTeams     []ghTeam     `json:"requested_teams,omitempty"`
	Milestone          *ghMilestone `json:"milestone,omitempty"`
	Labels             []ghLabel    `json:"labels"`
	CreatedAt          string       `json:"created_at,omitempty"`
	UpdatedAt          string       `json:"updated_at"`
}

type ghPRFile struct {
	SHA              string `json:"sha,omitempty"`
	Filename         string `json:"filename"`
	PreviousFilename string `json:"previous_filename,omitempty"`
	Status           string `json:"status"`
	Additions        int    `json:"additions"`
	Deletions        int    `json:"deletions"`
	Changes          int    `json:"changes"`
	Patch            string `json:"patch,omitempty"`
}

type ghReviewComment struct {
	ID                  int64  `json:"id"`
	PullRequestReviewID int64  `json:"pull_request_review_id,omitempty"`
	Path                string `json:"path,omitempty"`
	Line                int    `json:"line,omitempty"`
	StartLine           int    `json:"start_line,omitempty"`
	OriginalLine        int    `json:"original_line,omitempty"`
	Side                string `json:"side,omitempty"`
	Body                string `json:"body"`
	HTMLURL             string `json:"html_url,omitempty"`
	CreatedAt           string `json:"created_at,omitempty"`
	UpdatedAt           string `json:"updated_at,omitempty"`
	User                ghUser `json:"user"`
	InReplyToID         int64  `json:"in_reply_to_id,omitempty"`
	Resolved            bool   `json:"resolved,omitempty"`
	Outdated            bool   `json:"outdated,omitempty"`
	ThreadID            string `json:"thread_id,omitempty"`
}

type ghIssueComment struct {
	ID                int64  `json:"id"`
	Body              string `json:"body"`
	HTMLURL           string `json:"html_url,omitempty"`
	AuthorAssociation string `json:"author_association,omitempty"`
	CreatedAt         string `json:"created_at,omitempty"`
	UpdatedAt         string `json:"updated_at,omitempty"`
	User              ghUser `json:"user"`
}

type ghIssue struct {
	Number            int          `json:"number"`
	Title             string       `json:"title"`
	Body              string       `json:"body"`
	State             string       `json:"state"`
	StateReason       string       `json:"state_reason,omitempty"`
	HTMLURL           string       `json:"html_url"`
	AuthorAssociation string       `json:"author_association,omitempty"`
	User              ghUser       `json:"user"`
	Assignees         []ghUser     `json:"assignees,omitempty"`
	Milestone         *ghMilestone `json:"milestone,omitempty"`
	Labels            []ghLabel    `json:"labels"`
	Comments          int          `json:"comments"`
	CreatedAt         string       `json:"created_at,omitempty"`
	UpdatedAt         string       `json:"updated_at"`
	ClosedAt          string       `json:"closed_at,omitempty"`
	PullRequest       any          `json:"pull_request,omitempty"`
}

type ghCheckRun struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

type ghCheckRunsResp struct {
	TotalCount int          `json:"total_count"`
	CheckRuns  []ghCheckRun `json:"check_runs"`
}

type ghCommitDetail struct {
	SHA     string `json:"sha"`
	HTMLURL string `json:"html_url"`
	Commit  struct {
		Message string `json:"message"`
		Author  struct {
			Name string `json:"name"`
			Date string `json:"date"`
		} `json:"author"`
	} `json:"commit"`
	Author  ghUser `json:"author"`
	Parents []struct {
		SHA string `json:"sha"`
	} `json:"parents,omitempty"`
	Stats struct {
		Additions int `json:"additions"`
		Deletions int `json:"deletions"`
	} `json:"stats"`
	Files []ghPRFile `json:"files,omitempty"`
}

type ghPullRequestBundle struct {
	PR                    *ghPullRequest
	Checks                []ghCheckRun
	ReviewComments        []ghReviewComment
	IssueComments         []ghIssueComment
	Reviews               []ghPullRequestReview
	OpinionatedReviews    []ghPullRequestReview
	RawReviewTotalCount   int
	RawLastReviewID       int64
	RawLastReviewState    string
	RequestedReviewers    []ghReviewRequest
	Timeline              []rawTimelineItem
	TimelineTotalCount    int
	TimelineRawShownCount int
	TimelineTruncated     bool
	TimelineDegraded      bool
	ViaGraphQL            bool
	Partial               bool
	ChecksErr             error
	ReviewsErr            error
	CommentsErr           error
}

type githubAPIError struct {
	Locale     string
	StatusCode int
	Message    string
	RateLimit  string
	ResetUnix  string
	RetryAfter string
}

// Error 实现 [error]，按当前请求语种格式化 GitHub API 鉴权、限流或 HTTP 异常提示。
func (e *githubAPIError) Error() string {
	loc := pluginsdk.NormalizeLocale(e.Locale)
	if e.StatusCode == http.StatusUnauthorized {
		return t(loc, "client.err_unauthorized", nil)
	}
	if e.StatusCode == http.StatusForbidden && e.RateLimit == "0" {
		return t(loc, "client.err_rate_limit", nil)
	}
	if e.StatusCode == http.StatusTooManyRequests {
		return t(loc, "client.err_too_many_requests", nil)
	}
	if e.StatusCode == http.StatusNotFound {
		return t(loc, "client.err_not_found", nil)
	}
	if strings.TrimSpace(e.Message) != "" {
		return t(loc, "client.err_http_with_msg", map[string]string{
			"status":  strconv.Itoa(e.StatusCode),
			"message": e.Message,
		})
	}
	return t(loc, "client.err_http", map[string]string{
		"status": strconv.Itoa(e.StatusCode),
	})
}

// ==============================
// hostHTTPTransport：纯 host.http@v1 代理与凭据指纹隔离 ETag 缓存
// ==============================

// hostHTTPTransport 实现标准 [http.RoundTripper]，将 `go-gh/v2/pkg/api` 的 REST 与 GraphQL 请求
// 100% 路由至 `host.HttpFetch`，并在匿名只读态主动剥离占位哨兵头，彻底隔绝宿主机 `$HOME/.config/gh`。
type hostHTTPTransport struct {
	plugin      *Plugin
	host        *pluginsdk.HostClient
	ghHost      string
	locale      string
	rawToken    string
	hasToken    bool
	tokenFP     string
	timeoutMs   uint32
	lastHeaders http.Header
}

// RoundTrip 实现 [http.RoundTripper]，剥离匿名占位令牌并经 host.http@v1 代理与凭据隔离 ETag 缓存发起请求。
func (tr *hostHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if tr.host == nil {
		return nil, errors.New(t(tr.locale, "client.err_host_unavailable", nil))
	}

	// 严格隔离匿名态与已登录态：匿名哨兵仅用于阻断 go-gh 读取本机 ~/.config/gh，发包前立即剥离 Authorization。
	if !tr.hasToken || tr.rawToken == "" || tr.rawToken == anonTokenSentinel {
		req.Header.Del("Authorization")
	} else {
		req.Header.Set("Authorization", "Bearer "+tr.rawToken)
	}
	if req.Header.Get("User-Agent") == "" || strings.HasPrefix(req.Header.Get("User-Agent"), "go-gh") {
		req.Header.Set("User-Agent", githubUserAgent)
	}
	if req.Header.Get("X-GitHub-Api-Version") == "" {
		req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	}

	isGet := req.Method == http.MethodGet
	conditional := isConditionalRevalidate(req.Context())
	tracker := probeTrackerFromContext(req.Context())
	acceptHdr := req.Header.Get("Accept")
	cacheKey := tr.tokenFP + "|" + req.Method + "|" + req.URL.String() + "|" + acceptHdr

	var (
		cached    cachedHTTPResponse
		hasCached bool
	)
	if isGet && tr.plugin != nil {
		tr.plugin.mu.Lock()
		if ent, ok := tr.plugin.httpCache[cacheKey]; ok {
			cached = ent
			hasCached = true
		}
		tr.plugin.mu.Unlock()

		if !conditional && hasCached && time.Since(cached.fetchedAt) < httpCacheSoftTTL && len(cached.body) > 0 {
			ct := cached.contentType
			if ct == "" {
				ct = "application/json; charset=utf-8"
			}
			hdr := cloneHTTPHeader(cached.headers)
			if hdr == nil {
				hdr = make(http.Header, 2)
			}
			hdr.Set("Content-Type", ct)
			if cached.etag != "" {
				hdr.Set("ETag", cached.etag)
			}
			tr.lastHeaders = cloneHTTPHeader(hdr)
			tracker.record(httpProbeRecord{
				CacheKey:        cacheKey,
				URL:             req.URL.String(),
				Outcome:         httpOutcomeHitSoftTTL,
				ETag:            cached.etag,
				PollIntervalSec: parsePollIntervalHeader(hdr),
				StatusCode:      http.StatusOK,
			})
			return &http.Response{
				StatusCode: http.StatusOK,
				Status:     "200 OK",
				Header:     hdr,
				Body:       io.NopCloser(bytes.NewReader(cached.body)),
				Request:    req,
			}, nil
		}
	}

	var reqBody []byte
	if req.Body != nil {
		var err error
		reqBody, err = io.ReadAll(io.LimitReader(req.Body, maxRequestPayloadSize))
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
	}

	headers := make(map[string]string, len(req.Header)+1)
	for k, vals := range req.Header {
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			headers[k] = vals[0]
		}
	}
	if isGet && hasCached && cached.etag != "" && headers["If-None-Match"] == "" {
		headers["If-None-Match"] = cached.etag
	}

	resp, err := tr.host.HttpFetch(req.Context(), &pluginv1.HttpFetchRequest{
		Method:    req.Method,
		Url:       req.URL.String(),
		Headers:   headers,
		Body:      reqBody,
		TimeoutMs: tr.timeoutMs,
	})
	if err != nil {
		callKey := "client.err_call_failed"
		if !isGet {
			callKey = "client.err_write_call_failed"
		}
		return nil, errors.New(t(tr.locale, callKey, map[string]string{"error": err.Error()}))
	}
	if resp.GetErrorMessage() != "" && resp.GetStatusCode() == 0 {
		if tr.plugin != nil {
			tr.plugin.emitDiagnosticLog(req.Context(), tr.host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
				resp.GetErrorMessage(), map[string]string{
					"host":   req.URL.Hostname(),
					"method": req.Method,
				})
		}
		return nil, errors.New(resp.GetErrorMessage())
	}

	code := int(resp.GetStatusCode())
	respHeader := make(http.Header, len(resp.GetHeaders())+1)
	for k, v := range resp.GetHeaders() {
		respHeader.Set(k, v)
	}
	tr.lastHeaders = respHeader

	if code == http.StatusNotModified && isGet && hasCached && len(cached.body) > 0 {
		mergedHdr := cloneHTTPHeader(cached.headers)
		if mergedHdr == nil {
			mergedHdr = make(http.Header, len(respHeader)+2)
		}
		for k, vals := range respHeader {
			if len(vals) > 0 {
				mergedHdr[k] = append([]string(nil), vals...)
			}
		}
		ct := cached.contentType
		if ct == "" {
			ct = "application/json; charset=utf-8"
		}
		mergedHdr.Set("Content-Type", ct)
		if cached.etag != "" && mergedHdr.Get("ETag") == "" {
			mergedHdr.Set("ETag", cached.etag)
		}
		tr.lastHeaders = cloneHTTPHeader(mergedHdr)
		tr.plugin.clearRateLimitCooldown(tr.ghHost, tr.tokenFP)
		tr.plugin.storeHTTPCache(cacheKey, mergedHdr.Get("ETag"), ct, mergedHdr, cached.body)
		tracker.record(httpProbeRecord{
			CacheKey:        cacheKey,
			URL:             req.URL.String(),
			Outcome:         httpOutcomeUpstream304,
			ETag:            strings.TrimSpace(mergedHdr.Get("ETag")),
			PollIntervalSec: parsePollIntervalHeader(mergedHdr),
			StatusCode:      http.StatusNotModified,
		})
		return &http.Response{
			StatusCode: http.StatusOK,
			Status:     "200 OK",
			Header:     mergedHdr,
			Body:       io.NopCloser(bytes.NewReader(cached.body)),
			Request:    req,
		}, nil
	}

	body := resp.GetBody()
	if respHeader.Get("Content-Type") == "" {
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
			respHeader.Set("Content-Type", "application/json; charset=utf-8")
		} else {
			respHeader.Set("Content-Type", "text/plain; charset=utf-8")
		}
	}

	if code >= 400 && tr.plugin != nil {
		tracker.record(httpProbeRecord{
			CacheKey:   cacheKey,
			URL:        req.URL.String(),
			Outcome:    httpOutcomeError,
			StatusCode: code,
		})
		if code == http.StatusUnauthorized || code == http.StatusForbidden || code == http.StatusTooManyRequests {
			tr.plugin.recordRateLimitCooldown(tr.ghHost, tr.tokenFP, code, respHeader, time.Now())
			apiErr := parseGitHubError(tr.locale, code, respHeader, body)
			tr.plugin.emitDiagnosticLog(req.Context(), tr.host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
				apiErr.Error(), map[string]string{
					"status":      strconv.Itoa(code),
					"rate_rem":    apiErr.RateLimit,
					"rate_reset":  apiErr.ResetUnix,
					"retry_after": apiErr.RetryAfter,
				})
		}
	} else if code >= 200 && code < 300 && isGet && tr.plugin != nil {
		tr.plugin.clearRateLimitCooldown(tr.ghHost, tr.tokenFP)
		tr.plugin.storeHTTPCache(cacheKey, respHeader.Get("ETag"), respHeader.Get("Content-Type"), respHeader, body)
		tracker.record(httpProbeRecord{
			CacheKey:        cacheKey,
			URL:             req.URL.String(),
			Outcome:         httpOutcomeUpstream200,
			ETag:            strings.TrimSpace(respHeader.Get("ETag")),
			PollIntervalSec: parsePollIntervalHeader(respHeader),
			StatusCode:      code,
		})
	}

	return &http.Response{
		StatusCode: code,
		Status:     fmt.Sprintf("%d %s", code, http.StatusText(code)),
		Header:     respHeader,
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    req,
	}, nil
}

// ==============================
// go-gh/v2 RESTClient & GraphQLClient 工厂与主机名解析
// ==============================

func (p *Plugin) resolveGitHubHost(ctx context.Context, host *pluginsdk.HostClient) string {
	if host == nil {
		return defaultGitHubHost
	}
	raw, found, err := host.Storage().GetSetting(ctx, settingGitHubHostKey)
	if err != nil || !found {
		return defaultGitHubHost
	}
	return normalizeGitHubHostname(parseSettingString(raw))
}

func normalizeGitHubHostname(raw string) string {
	cleaned := strings.ToLower(strings.TrimSpace(raw))
	cleaned = strings.TrimPrefix(cleaned, "https://")
	cleaned = strings.TrimPrefix(cleaned, "http://")
	if idx := strings.IndexAny(cleaned, "/:?#"); idx >= 0 {
		cleaned = cleaned[:idx]
	}
	cleaned = strings.TrimSuffix(cleaned, ".")
	if cleaned == "" || cleaned == "api.github.com" || cleaned == "www.github.com" {
		return defaultGitHubHost
	}
	if u, err := url.Parse("//" + cleaned); err != nil || u.Host != cleaned || u.Hostname() == "" {
		return defaultGitHubHost
	}
	return cleaned
}

func resolveGitHubAPIHost(ghHost string) string {
	norm := normalizeGitHubHostname(ghHost)
	switch {
	case norm == defaultGitHubHost || strings.HasSuffix(norm, "."+defaultGitHubHost):
		return "api.github.com"
	case norm == "github.localhost" || strings.HasSuffix(norm, ".github.localhost"):
		return "api.github.localhost"
	case strings.HasSuffix(norm, ".ghe.com"):
		return "api." + norm
	default:
		// GitHub Enterprise Server 使用 <host>/api/v3/ 与 <host>/api/graphql，显式锁定 APIHost 阻断 go-gh 读取 hosts.yml。
		return norm
	}
}

func (p *Plugin) buildClientOptions(ctx context.Context, host *pluginsdk.HostClient, ghHost, token string, hasToken bool, accept string, timeoutMs uint32) (api.ClientOptions, *hostHTTPTransport) {
	normHost := normalizeGitHubHostname(ghHost)
	authTok := anonTokenSentinel
	if hasToken && strings.TrimSpace(token) != "" {
		authTok = strings.TrimSpace(token)
	}
	if accept == "" {
		accept = "application/vnd.github+json"
	}
	if timeoutMs == 0 {
		timeoutMs = 8000
	}
	tr := &hostHTTPTransport{
		plugin:    p,
		host:      host,
		ghHost:    normHost,
		locale:    pluginsdk.LocaleFromContext(ctx),
		rawToken:  strings.TrimSpace(token),
		hasToken:  hasToken && strings.TrimSpace(token) != "",
		tokenFP:   tokenCacheFingerprint(token, hasToken),
		timeoutMs: timeoutMs,
	}
	opts := api.ClientOptions{
		Host:         normHost,
		APIHost:      resolveGitHubAPIHost(normHost),
		AuthToken:    authTok,
		Transport:    tr,
		CacheDir:     "__verdor_disabled__",
		EnableCache:  false,
		LogIgnoreEnv: true,
		Headers: map[string]string{
			"Accept":               accept,
			"X-GitHub-Api-Version": "2022-11-28",
			"User-Agent":           githubUserAgent,
		},
	}
	return opts, tr
}

func (p *Plugin) newRESTClient(ctx context.Context, host *pluginsdk.HostClient, accept string, timeoutMs uint32) (*api.RESTClient, *hostHTTPTransport, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if host == nil {
		return nil, nil, errors.New(t(loc, "client.err_host_unavailable", nil))
	}
	tok, hasTok := p.readToken(ctx, host)
	ghHost := p.resolveGitHubHost(ctx, host)
	opts, tr := p.buildClientOptions(ctx, host, ghHost, tok, hasTok, accept, timeoutMs)
	client, err := api.NewRESTClient(opts)
	if err != nil {
		return nil, nil, wrapGitHubClientError(loc, err)
	}
	return client, tr, nil
}

func (p *Plugin) newGraphQLClient(ctx context.Context, host *pluginsdk.HostClient) (*api.GraphQLClient, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if host == nil {
		return nil, errors.New(t(loc, "client.err_host_unavailable", nil))
	}
	tok, hasTok := p.readToken(ctx, host)
	if !hasTok {
		return nil, errors.New("anonymous mode skips graphql")
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	opts, _ := p.buildClientOptions(ctx, host, ghHost, tok, true, "application/vnd.github+json", 10000)
	client, err := api.NewGraphQLClient(opts)
	if err != nil {
		return nil, wrapGitHubClientError(loc, err)
	}
	return client, nil
}

func wrapGitHubClientError(locale string, err error) error {
	if err == nil {
		return nil
	}
	var ghErr *githubAPIError
	if errors.As(err, &ghErr) {
		return ghErr
	}
	var httpErr *api.HTTPError
	if errors.As(err, &httpErr) {
		rateRem := ""
		rateReset := ""
		retryAfter := ""
		if httpErr.Headers != nil {
			rateRem = strings.TrimSpace(httpErr.Headers.Get("X-RateLimit-Remaining"))
			rateReset = strings.TrimSpace(httpErr.Headers.Get("X-RateLimit-Reset"))
			retryAfter = strings.TrimSpace(httpErr.Headers.Get("Retry-After"))
		}
		return &githubAPIError{
			Locale:     locale,
			StatusCode: httpErr.StatusCode,
			Message:    strings.TrimSpace(httpErr.Message),
			RateLimit:  rateRem,
			ResetUnix:  rateReset,
			RetryAfter: retryAfter,
		}
	}
	return err
}

func parseGitHubError(locale string, code int, headers http.Header, body []byte) *githubAPIError {
	var parsed struct {
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &parsed)
	var rateRem, rateReset, retryAfter string
	if headers != nil {
		rateRem = strings.TrimSpace(headers.Get("X-RateLimit-Remaining"))
		rateReset = strings.TrimSpace(headers.Get("X-RateLimit-Reset"))
		retryAfter = strings.TrimSpace(headers.Get("Retry-After"))
	}
	return &githubAPIError{
		Locale:     locale,
		StatusCode: code,
		Message:    strings.TrimSpace(parsed.Message),
		RateLimit:  rateRem,
		ResetUnix:  rateReset,
		RetryAfter: retryAfter,
	}
}

func (p *Plugin) readToken(ctx context.Context, host *pluginsdk.HostClient) (string, bool) {
	if host == nil {
		return "", false
	}
	val, found, err := host.GetSecret(ctx, "github_token")
	if err != nil || !found {
		return "", false
	}
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return "", false
	}
	return trimmed, true
}

func tokenCacheFingerprint(tok string, hasToken bool) string {
	if !hasToken || strings.TrimSpace(tok) == "" {
		return "anon"
	}
	sum := sha256.Sum256([]byte(tok))
	return "auth:" + hex.EncodeToString(sum[:8])
}

func cloneHTTPHeader(src http.Header) http.Header {
	if len(src) == 0 {
		return nil
	}
	dst := make(http.Header, len(src))
	for k, vals := range src {
		if len(vals) > 0 {
			dst[k] = append([]string(nil), vals...)
		}
	}
	return dst
}

func (p *Plugin) storeHTTPCache(cacheKey, etag, contentType string, headers http.Header, body []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.httpCache) >= maxCachedEntries {
		p.httpCache = make(map[string]cachedHTTPResponse)
	}
	p.httpCache[cacheKey] = cachedHTTPResponse{
		etag:        strings.TrimSpace(etag),
		contentType: strings.TrimSpace(contentType),
		headers:     cloneHTTPHeader(headers),
		body:        append([]byte(nil), body...),
		fetchedAt:   time.Now(),
	}
}

func (p *Plugin) invalidateHTTPCache() {
	p.mu.Lock()
	p.httpCache = make(map[string]cachedHTTPResponse)
	p.bundleCache = make(map[string]cachedPRBundle)
	p.sliceSnapshots = make(map[string]cachedSliceSnapshot)
	p.mu.Unlock()
}

// ==============================
// REST / GraphQL 业务请求封装（已登录 GraphQL 聚合 + 匿名/异常平滑回退 REST）
// ==============================

func buildRepoPath(owner, repo, suffix string, query url.Values) string {
	base := fmt.Sprintf("repos/%s/%s%s", url.PathEscape(owner), url.PathEscape(repo), suffix)
	if len(query) > 0 {
		return base + "?" + query.Encode()
	}
	return base
}

func (p *Plugin) githubGetPath(ctx context.Context, host *pluginsdk.HostClient, apiPath string, out any) error {
	loc := pluginsdk.LocaleFromContext(ctx)
	client, _, err := p.newRESTClient(ctx, host, "application/vnd.github+json", 8000)
	if err != nil {
		return err
	}
	if err := client.DoWithContext(ctx, http.MethodGet, strings.TrimPrefix(apiPath, "/"), nil, out); err != nil {
		return wrapGitHubClientError(loc, err)
	}
	return nil
}

func (p *Plugin) githubPostPath(ctx context.Context, host *pluginsdk.HostClient, apiPath string, payload any, out any) error {
	return p.githubRequestPath(ctx, host, http.MethodPost, apiPath, nil, payload, out)
}

func (p *Plugin) githubRequestPath(ctx context.Context, host *pluginsdk.HostClient, method, apiPath string, extraHeaders map[string]string, payload any, out any) error {
	loc := pluginsdk.LocaleFromContext(ctx)
	if host == nil {
		return errors.New(t(loc, "client.err_host_unavailable", nil))
	}
	upperMethod := strings.ToUpper(strings.TrimSpace(method))
	if upperMethod == "" {
		upperMethod = http.MethodGet
	}
	if upperMethod != http.MethodGet && upperMethod != http.MethodHead {
		if _, ok := p.readToken(ctx, host); !ok {
			return errors.New(t(loc, "client.err_write_requires_token", nil))
		}
	}
	var bodyReader io.Reader
	if payload != nil {
		rawBody, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(rawBody)
	}
	accept := "application/vnd.github+json"
	for k, v := range extraHeaders {
		if strings.EqualFold(k, "Accept") && strings.TrimSpace(v) != "" {
			accept = strings.TrimSpace(v)
		}
	}
	timeoutMs := uint32(12000)
	if upperMethod == http.MethodGet {
		timeoutMs = 8000
	}
	client, _, err := p.newRESTClient(ctx, host, accept, timeoutMs)
	if err != nil {
		return err
	}
	if out == nil {
		var discard any
		err = client.DoWithContext(ctx, upperMethod, strings.TrimPrefix(apiPath, "/"), bodyReader, &discard)
	} else {
		err = client.DoWithContext(ctx, upperMethod, strings.TrimPrefix(apiPath, "/"), bodyReader, out)
	}
	return wrapGitHubClientError(loc, err)
}

func (p *Plugin) githubRawRequest(ctx context.Context, host *pluginsdk.HostClient, method, apiPath string, extraHeaders map[string]string, payload any, maxBytes int) (int, []byte, bool, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	if host == nil {
		return 0, nil, false, errors.New(t(loc, "client.err_host_unavailable", nil))
	}
	upperMethod := strings.ToUpper(strings.TrimSpace(method))
	if upperMethod == "" {
		upperMethod = http.MethodGet
	}
	if upperMethod != http.MethodGet && upperMethod != http.MethodHead {
		if _, ok := p.readToken(ctx, host); !ok {
			return 0, nil, false, errors.New(t(loc, "client.err_write_requires_token", nil))
		}
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	apiHost := resolveGitHubAPIHost(ghHost)
	cleanPath := strings.TrimSpace(apiPath)
	var fullURL string
	lowerPath := strings.ToLower(cleanPath)
	if strings.Contains(lowerPath, "://") || strings.HasPrefix(cleanPath, "//") {
		parsed, parseErr := url.Parse(cleanPath)
		if parseErr != nil || !strings.EqualFold(parsed.Scheme, "https") || parsed.User != nil {
			return 0, nil, false, errors.New(t(loc, "client.err_invalid_api_url", map[string]string{"host": apiHost}))
		}
		if port := parsed.Port(); port != "" && port != "443" {
			return 0, nil, false, errors.New(t(loc, "client.err_invalid_api_url", map[string]string{"host": apiHost}))
		}
		if !strings.EqualFold(strings.TrimSuffix(parsed.Hostname(), "."), apiHost) {
			return 0, nil, false, errors.New(t(loc, "client.err_invalid_api_url", map[string]string{"host": apiHost}))
		}
		fullURL = parsed.String()
	} else {
		trimmed := strings.TrimPrefix(cleanPath, "/")
		pathOnly := trimmed
		if qIdx := strings.IndexAny(pathOnly, "?#"); qIdx >= 0 {
			pathOnly = pathOnly[:qIdx]
		}
		for _, seg := range strings.Split(pathOnly, "/") {
			if seg == ".." {
				return 0, nil, false, errors.New(t(loc, "client.err_invalid_api_url", map[string]string{"host": apiHost}))
			}
		}
		if apiHost != "api.github.com" && !strings.HasPrefix(apiHost, "api.") && !strings.HasPrefix(trimmed, "api/") {
			if trimmed == "graphql" || strings.HasPrefix(trimmed, "graphql?") {
				trimmed = "api/" + trimmed
			} else {
				trimmed = "api/v3/" + trimmed
			}
		}
		fullURL = "https://" + apiHost + "/" + trimmed
	}

	var reqBody []byte
	if payload != nil {
		var err error
		reqBody, err = json.Marshal(payload)
		if err != nil {
			return 0, nil, false, err
		}
	}
	headers := map[string]string{
		"Accept":               "application/vnd.github+json",
		"User-Agent":           githubUserAgent,
		"X-GitHub-Api-Version": "2022-11-28",
	}
	if len(reqBody) > 0 {
		headers["Content-Type"] = "application/json"
	}
	if tok, ok := p.readToken(ctx, host); ok && tok != "" {
		headers["Authorization"] = "Bearer " + tok
	}
	for k, v := range extraHeaders {
		if strings.EqualFold(k, "Host") || strings.EqualFold(k, "Authorization") {
			continue
		}
		if strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			headers[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	resp, err := host.HttpFetch(ctx, &pluginv1.HttpFetchRequest{
		Method:    upperMethod,
		Url:       fullURL,
		Headers:   headers,
		Body:      reqBody,
		TimeoutMs: 12000,
	})
	if err != nil {
		return 0, nil, false, errors.New(t(loc, "client.err_call_failed", map[string]string{"error": err.Error()}))
	}
	if resp.GetErrorMessage() != "" && resp.GetStatusCode() == 0 {
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN, resp.GetErrorMessage(), map[string]string{
			"host":   apiHost,
			"method": upperMethod,
		})
		return 0, nil, false, errors.New(resp.GetErrorMessage())
	}
	code := int(resp.GetStatusCode())
	body := resp.GetBody()
	if code >= 400 {
		hdr := make(http.Header, len(resp.GetHeaders()))
		for k, v := range resp.GetHeaders() {
			hdr.Set(k, v)
		}
		return code, body, false, parseGitHubError(loc, code, hdr, body)
	}
	truncated := false
	if maxBytes > 0 && len(body) > maxBytes {
		truncated = true
		body = truncateUTF8Bytes(body, maxBytes)
	}
	return code, body, truncated, nil
}

func truncateUTF8Bytes(raw []byte, maxBytes int) []byte {
	if maxBytes <= 0 || len(raw) <= maxBytes {
		return raw
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(raw[cut]) {
		cut--
	}
	if cut == 0 {
		return raw[:maxBytes]
	}
	return raw[:cut]
}

func (p *Plugin) fetchAuthenticatedUserWithToken(ctx context.Context, host *pluginsdk.HostClient, ghHost, token string) (*ghUser, []string, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	opts, tr := p.buildClientOptions(ctx, host, ghHost, token, true, "application/vnd.github+json", 8000)
	client, err := api.NewRESTClient(opts)
	if err != nil {
		return nil, nil, wrapGitHubClientError(loc, err)
	}
	var user ghUser
	if err := client.DoWithContext(ctx, http.MethodGet, "user", nil, &user); err != nil {
		return nil, nil, wrapGitHubClientError(loc, err)
	}
	var scopes []string
	if tr.lastHeaders != nil {
		for _, part := range strings.Split(tr.lastHeaders.Get("X-OAuth-Scopes"), ",") {
			if s := strings.TrimSpace(part); s != "" {
				scopes = append(scopes, s)
			}
		}
	}
	return &user, scopes, nil
}

const prOverviewGraphQLQuery = `
query PullRequestBundle($owner: String!, $repo: String!, $number: Int!) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      number
      title
      body
      state
      isDraft
      merged
      mergedAt
      url
      createdAt
      updatedAt
      authorAssociation
      additions
      deletions
      changedFiles
      reviewDecision
      headRefName
      headRefOid
      baseRefName
      baseRefOid
      author { login avatarUrl }
      labels(first: 20) { nodes { name color description } }
      assignees(first: 10) { nodes { login avatarUrl } }
      milestone {
        title
        state
        openIssues: issues(states: OPEN) { totalCount }
        closedIssues: issues(states: CLOSED) { totalCount }
      }
      comments(last: 30) {
        totalCount
        nodes {
          databaseId
          body
          authorAssociation
          createdAt
          url
          author { login avatarUrl }
        }
      }
      latestOpinionatedReviews(first: 20) {
        nodes {
          databaseId
          state
          submittedAt
          author { login avatarUrl }
        }
      }
      latestReviews(first: 20) {
        nodes {
          databaseId
          state
          submittedAt
          author { login avatarUrl }
        }
      }
      reviewRequests(first: 15) {
        nodes {
          requestedReviewer {
            __typename
            ... on User { login avatarUrl }
            ... on Team { name slug combinedSlug }
            ... on Bot { login avatarUrl }
            ... on Mannequin { login avatarUrl }
          }
        }
      }
      reviews(last: 1) {
        totalCount
        nodes {
          databaseId
          state
        }
      }
      timelineItems(last: 80, itemTypes: [
        ISSUE_COMMENT,
        PULL_REQUEST_REVIEW,
        PULL_REQUEST_COMMIT,
        REVIEW_DISMISSED_EVENT,
        REVIEW_REQUESTED_EVENT,
        REVIEW_REQUEST_REMOVED_EVENT,
        HEAD_REF_FORCE_PUSHED_EVENT,
        BASE_REF_CHANGED_EVENT,
        HEAD_REF_DELETED_EVENT,
        HEAD_REF_RESTORED_EVENT,
        RENAMED_TITLE_EVENT,
        CLOSED_EVENT,
        REOPENED_EVENT,
        MERGED_EVENT,
        CONVERT_TO_DRAFT_EVENT,
        READY_FOR_REVIEW_EVENT,
        LABELED_EVENT,
        UNLABELED_EVENT,
        ASSIGNED_EVENT,
        UNASSIGNED_EVENT,
        MILESTONED_EVENT,
        DEMILESTONED_EVENT,
        CROSS_REFERENCED_EVENT,
        REFERENCED_EVENT,
        LOCKED_EVENT,
        UNLOCKED_EVENT,
        PINNED_EVENT,
        UNPINNED_EVENT
      ]) {
        totalCount
        nodes {
          __typename
          ... on IssueComment {
            id
            databaseId
            body
            authorAssociation
            createdAt
            url
            author { login avatarUrl }
          }
          ... on PullRequestReview {
            id
            databaseId
            state
            body
            authorAssociation
            submittedAt
            createdAt
            url
            commit { oid abbreviatedOid }
            author { login avatarUrl }
          }
          ... on PullRequestCommit {
            id
            url
            commit {
              oid
              abbreviatedOid
              messageHeadline
              committedDate
              author {
                name
                avatarUrl
                user { login avatarUrl }
              }
              statusCheckRollup { state }
            }
          }
          ... on ReviewDismissedEvent {
            id
            createdAt
            dismissalMessage
            previousReviewState
            actor { login avatarUrl }
            review {
              databaseId
              author { login avatarUrl }
            }
          }
          ... on ReviewRequestedEvent {
            id
            createdAt
            actor { login avatarUrl }
            requestedReviewer {
              __typename
              ... on User { login avatarUrl }
              ... on Team { name slug combinedSlug }
              ... on Bot { login avatarUrl }
              ... on Mannequin { login avatarUrl }
            }
          }
          ... on ReviewRequestRemovedEvent {
            id
            createdAt
            actor { login avatarUrl }
            requestedReviewer {
              __typename
              ... on User { login avatarUrl }
              ... on Team { name slug combinedSlug }
              ... on Bot { login avatarUrl }
              ... on Mannequin { login avatarUrl }
            }
          }
          ... on HeadRefForcePushedEvent {
            id
            createdAt
            actor { login avatarUrl }
            beforeCommit { oid abbreviatedOid }
            afterCommit { oid abbreviatedOid }
          }
          ... on BaseRefChangedEvent {
            id
            createdAt
            actor { login avatarUrl }
            previousRefName
            currentRefName
          }
          ... on HeadRefDeletedEvent {
            id
            createdAt
            actor { login avatarUrl }
            headRefName
          }
          ... on HeadRefRestoredEvent {
            id
            createdAt
            actor { login avatarUrl }
          }
          ... on RenamedTitleEvent {
            id
            createdAt
            actor { login avatarUrl }
            previousTitle
            currentTitle
          }
          ... on ClosedEvent {
            id
            createdAt
            stateReason
            actor { login avatarUrl }
            closer {
              __typename
              ... on Commit { oid abbreviatedOid url repository { nameWithOwner } }
              ... on PullRequest { number title state merged isDraft url repository { nameWithOwner } }
            }
          }
          ... on ReopenedEvent {
            id
            createdAt
            actor { login avatarUrl }
          }
          ... on MergedEvent {
            id
            createdAt
            mergeRefName
            actor { login avatarUrl }
            commit { oid abbreviatedOid url }
          }
          ... on ConvertToDraftEvent {
            id
            createdAt
            actor { login avatarUrl }
          }
          ... on ReadyForReviewEvent {
            id
            createdAt
            actor { login avatarUrl }
          }
          ... on LabeledEvent {
            id
            createdAt
            actor { login avatarUrl }
            label { name color }
          }
          ... on UnlabeledEvent {
            id
            createdAt
            actor { login avatarUrl }
            label { name color }
          }
          ... on AssignedEvent {
            id
            createdAt
            actor { login avatarUrl }
            assignee {
              __typename
              ... on User { login avatarUrl }
              ... on Bot { login avatarUrl }
              ... on Mannequin { login avatarUrl }
              ... on Organization { login avatarUrl }
            }
          }
          ... on UnassignedEvent {
            id
            createdAt
            actor { login avatarUrl }
            assignee {
              __typename
              ... on User { login avatarUrl }
              ... on Bot { login avatarUrl }
              ... on Mannequin { login avatarUrl }
              ... on Organization { login avatarUrl }
            }
          }
          ... on MilestonedEvent {
            id
            createdAt
            actor { login avatarUrl }
            milestoneTitle
          }
          ... on DemilestonedEvent {
            id
            createdAt
            actor { login avatarUrl }
            milestoneTitle
          }
          ... on CrossReferencedEvent {
            id
            createdAt
            actor { login avatarUrl }
            source {
              __typename
              ... on PullRequest { number title state merged isDraft url repository { nameWithOwner } }
              ... on Issue { number title state url repository { nameWithOwner } }
            }
          }
          ... on ReferencedEvent {
            id
            createdAt
            actor { login avatarUrl }
            commit { oid abbreviatedOid messageHeadline url }
            commitRepository { nameWithOwner }
          }
          ... on LockedEvent {
            id
            createdAt
            actor { login avatarUrl }
            lockReason
          }
          ... on UnlockedEvent {
            id
            createdAt
            actor { login avatarUrl }
          }
          ... on PinnedEvent {
            id
            createdAt
            actor { login avatarUrl }
          }
          ... on UnpinnedEvent {
            id
            createdAt
            actor { login avatarUrl }
          }
        }
      }
      reviewThreads(first: 40) {
        nodes {
          id
          isResolved
          isOutdated
          path
          line
          startLine
          diffSide
          comments(first: 15) {
            nodes {
              databaseId
              body
              createdAt
              url
              author { login avatarUrl }
              pullRequestReview { databaseId }
            }
          }
        }
      }
      commits(last: 1) {
        nodes {
          commit {
            statusCheckRollup {
              contexts(first: 40) {
                nodes {
                  __typename
                  ... on CheckRun {
                    name
                    status
                    conclusion
                    detailsUrl
                  }
                  ... on StatusContext {
                    context
                    state
                    targetUrl
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}`

func (p *Plugin) prBundleCacheKey(ctx context.Context, host *pluginsdk.HostClient, rawTok, owner, repo string, number int) string {
	ghHost := p.resolveGitHubHost(ctx, host)
	sum := sha256.Sum256([]byte(rawTok))
	tokenFP := hex.EncodeToString(sum[:8])
	return fmt.Sprintf("%s|%s|%s/%s#%d", ghHost, tokenFP, strings.ToLower(owner), strings.ToLower(repo), number)
}

func (p *Plugin) lookupCachedBundlePR(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) *ghPullRequest {
	rawTok, hasTok := p.readToken(ctx, host)
	if !hasTok || rawTok == "" {
		return nil
	}
	bundleKey := p.prBundleCacheKey(ctx, host, rawTok, owner, repo, number)
	p.mu.Lock()
	defer p.mu.Unlock()
	if ent, ok := p.bundleCache[bundleKey]; ok && ent.bundle != nil && ent.bundle.PR != nil && !ent.bundle.Partial && time.Since(ent.fetchedAt) < httpCacheSoftTTL {
		return ent.bundle.PR
	}
	return nil
}

// fetchPullRequestBundle 在已登录态优先命中 30s GraphQL 聚合缓存并通过 GraphQL 单次拉取；
// 若处于匿名公开只读态或 GraphQL 失败则平滑降级至并发 RESTClient（复用 httpCache 30s 软 TTL + ETag 304 协商）。
func (p *Plugin) fetchPullRequestBundle(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghPullRequestBundle, error) {
	rawTok, hasTok := p.readToken(ctx, host)
	if hasTok && rawTok != "" {
		bundleKey := p.prBundleCacheKey(ctx, host, rawTok, owner, repo, number)
		p.mu.Lock()
		if ent, ok := p.bundleCache[bundleKey]; ok && ent.bundle != nil && !ent.bundle.Partial && time.Since(ent.fetchedAt) < httpCacheSoftTTL {
			p.mu.Unlock()
			return ent.bundle, nil
		}
		p.mu.Unlock()

		if bundle, err := p.fetchPullRequestBundleGraphQL(ctx, host, owner, repo, number); err == nil && bundle != nil && bundle.PR != nil {
			if !bundle.Partial {
				p.mu.Lock()
				if p.bundleCache == nil || len(p.bundleCache) >= maxCachedEntries {
					p.bundleCache = make(map[string]cachedPRBundle)
				}
				p.bundleCache[bundleKey] = cachedPRBundle{bundle: bundle, fetchedAt: time.Now()}
				p.mu.Unlock()
			}
			return bundle, nil
		}
	}
	pr, err := p.fetchPullRequest(ctx, host, owner, repo, number)
	if err != nil {
		return nil, err
	}
	bundle := &ghPullRequestBundle{PR: pr}
	var (
		wg           sync.WaitGroup
		checksErr    error
		reviewsErr   error
		prReviewsErr error
		commentsErr  error
	)
	untrackedCtx := withoutHTTPProbeTracker(ctx)
	if pr.Head.SHA != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runs, cErr := p.fetchCheckRuns(untrackedCtx, host, owner, repo, pr.Head.SHA)
			if cErr != nil {
				checksErr = cErr
				return
			}
			if runs != nil {
				bundle.Checks = runs.CheckRuns
			}
		}()
	}
	wg.Add(3)
	go func() {
		defer wg.Done()
		rcs, rErr := p.fetchPullRequestReviewComments(untrackedCtx, host, owner, repo, number)
		if rErr != nil {
			reviewsErr = rErr
			return
		}
		bundle.ReviewComments = rcs
	}()
	go func() {
		defer wg.Done()
		revs, rvErr := p.fetchPullRequestReviews(ctx, host, owner, repo, number)
		if rvErr != nil {
			prReviewsErr = rvErr
			return
		}
		bundle.Reviews = revs
		bundle.RawReviewTotalCount = len(revs)
		if len(revs) > 0 {
			last := revs[len(revs)-1]
			bundle.RawLastReviewID = last.ID
			bundle.RawLastReviewState = strings.ToUpper(strings.TrimSpace(last.State))
		}
	}()
	go func() {
		defer wg.Done()
		tlCtx, tlTracker := withHTTPProbeTracker(ctx)
		tlRes, tlErr := p.fetchIssueTimeline(tlCtx, host, owner, repo, number)
		if tlErr == nil {
			probeTrackerFromContext(ctx).mergeFrom(tlTracker)
			bundle.Timeline = tlRes.Items
			bundle.IssueComments = tlRes.IssueComments
			bundle.TimelineTotalCount = tlRes.TotalCount
			bundle.TimelineRawShownCount = tlRes.RawShownCount
			bundle.TimelineTruncated = tlRes.Truncated
			return
		}
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			"pr bundle timeline degraded to comments: "+tlErr.Error(), nil)
		ics, iErr := p.fetchIssueComments(ctx, host, owner, repo, number, 30)
		if iErr != nil {
			commentsErr = iErr
			return
		}
		bundle.IssueComments = ics
		bundle.TimelineDegraded = true
		bundle.Timeline = issueCommentsToRawTimeline(ics)
		bundle.TimelineTotalCount = len(ics)
		bundle.TimelineRawShownCount = len(ics)
		bundle.TimelineTruncated = false
	}()
	wg.Wait()

	for _, u := range pr.RequestedReviewers {
		if login := strings.TrimSpace(u.Login); login != "" {
			bundle.RequestedReviewers = append(bundle.RequestedReviewers, ghReviewRequest{
				Login:     login,
				AvatarURL: strings.TrimSpace(u.AvatarURL),
			})
		}
	}
	for _, tm := range pr.RequestedTeams {
		if name := firstNonEmpty(strings.TrimSpace(tm.CombinedSlug), strings.TrimSpace(tm.Slug), strings.TrimSpace(tm.Name)); name != "" {
			bundle.RequestedReviewers = append(bundle.RequestedReviewers, ghReviewRequest{
				Login:  name,
				IsTeam: true,
			})
		}
	}
	if len(bundle.Reviews) == 0 && len(bundle.Timeline) > 0 {
		bundle.Reviews = extractReviewsFromTimelineItems(bundle.Timeline)
	}
	if strings.TrimSpace(pr.ReviewDecision) == "" {
		if derived := deriveReviewDecisionFromReviews(pr.User.Login, nil, bundle.Reviews, bundle.RequestedReviewers); derived != "" {
			pr.ReviewDecision = derived
		}
	}

	if checksErr != nil {
		bundle.Partial = true
		bundle.ChecksErr = checksErr
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			"pr bundle check-runs sub-request degraded: "+checksErr.Error(), nil)
	}
	if reviewsErr != nil {
		bundle.Partial = true
		bundle.ReviewsErr = reviewsErr
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			"pr bundle review-comments sub-request degraded: "+reviewsErr.Error(), nil)
	}
	if prReviewsErr != nil {
		bundle.Partial = true
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			"pr bundle reviews sub-request degraded: "+prReviewsErr.Error(), nil)
	}
	if commentsErr != nil {
		bundle.Partial = true
		bundle.CommentsErr = commentsErr
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			"pr bundle issue-comments sub-request degraded: "+commentsErr.Error(), nil)
	}
	return bundle, nil
}

func (p *Plugin) fetchPullRequestBundleGraphQL(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghPullRequestBundle, error) {
	gql, err := p.newGraphQLClient(ctx, host)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Repository *struct {
			PullRequest *struct {
				Number            int    `json:"number"`
				Title             string `json:"title"`
				Body              string `json:"body"`
				State             string `json:"state"`
				IsDraft           bool   `json:"isDraft"`
				Merged            bool   `json:"merged"`
				MergedAt          string `json:"mergedAt"`
				URL               string `json:"url"`
				CreatedAt         string `json:"createdAt"`
				UpdatedAt         string `json:"updatedAt"`
				AuthorAssociation string `json:"authorAssociation"`
				Additions         int    `json:"additions"`
				Deletions         int    `json:"deletions"`
				ChangedFiles      int    `json:"changedFiles"`
				ReviewDecision    string `json:"reviewDecision"`
				HeadRefName       string `json:"headRefName"`
				HeadRefOid        string `json:"headRefOid"`
				BaseRefName       string `json:"baseRefName"`
				BaseRefOid        string `json:"baseRefOid"`
				Author            *struct {
					Login     string `json:"login"`
					AvatarURL string `json:"avatarUrl"`
				} `json:"author"`
				Labels struct {
					Nodes []ghLabel `json:"nodes"`
				} `json:"labels"`
				Assignees struct {
					Nodes []struct {
						Login     string `json:"login"`
						AvatarURL string `json:"avatarUrl"`
					} `json:"nodes"`
				} `json:"assignees"`
				Milestone *struct {
					Title      string `json:"title"`
					State      string `json:"state"`
					OpenIssues struct {
						TotalCount int `json:"totalCount"`
					} `json:"openIssues"`
					ClosedIssues struct {
						TotalCount int `json:"totalCount"`
					} `json:"closedIssues"`
				} `json:"milestone"`
				Comments struct {
					TotalCount int `json:"totalCount"`
					Nodes      []struct {
						DatabaseID        int64  `json:"databaseId"`
						Body              string `json:"body"`
						AuthorAssociation string `json:"authorAssociation"`
						CreatedAt         string `json:"createdAt"`
						URL               string `json:"url"`
						Author            *struct {
							Login     string `json:"login"`
							AvatarURL string `json:"avatarUrl"`
						} `json:"author"`
					} `json:"nodes"`
				} `json:"comments"`
				LatestOpinionatedReviews struct {
					Nodes []struct {
						DatabaseID  int64  `json:"databaseId"`
						State       string `json:"state"`
						SubmittedAt string `json:"submittedAt"`
						Author      *struct {
							Login     string `json:"login"`
							AvatarURL string `json:"avatarUrl"`
						} `json:"author"`
					} `json:"nodes"`
				} `json:"latestOpinionatedReviews"`
				LatestReviews struct {
					Nodes []struct {
						DatabaseID  int64  `json:"databaseId"`
						State       string `json:"state"`
						SubmittedAt string `json:"submittedAt"`
						Author      *struct {
							Login     string `json:"login"`
							AvatarURL string `json:"avatarUrl"`
						} `json:"author"`
					} `json:"nodes"`
				} `json:"latestReviews"`
				ReviewRequests struct {
					Nodes []struct {
						RequestedReviewer *gqlActorNode `json:"requestedReviewer"`
					} `json:"nodes"`
				} `json:"reviewRequests"`
				Reviews struct {
					TotalCount int `json:"totalCount"`
					Nodes      []struct {
						DatabaseID int64  `json:"databaseId"`
						State      string `json:"state"`
					} `json:"nodes"`
				} `json:"reviews"`
				TimelineItems struct {
					TotalCount int                   `json:"totalCount"`
					Nodes      []gqlTimelineItemNode `json:"nodes"`
				} `json:"timelineItems"`
				ReviewThreads struct {
					Nodes []struct {
						ID         string `json:"id"`
						IsResolved bool   `json:"isResolved"`
						IsOutdated bool   `json:"isOutdated"`
						Path       string `json:"path"`
						Line       int    `json:"line"`
						StartLine  int    `json:"startLine"`
						DiffSide   string `json:"diffSide"`
						Comments   struct {
							Nodes []struct {
								DatabaseID int64  `json:"databaseId"`
								Body       string `json:"body"`
								CreatedAt  string `json:"createdAt"`
								URL        string `json:"url"`
								Author     *struct {
									Login     string `json:"login"`
									AvatarURL string `json:"avatarUrl"`
								} `json:"author"`
								PullRequestReview *struct {
									DatabaseID int64 `json:"databaseId"`
								} `json:"pullRequestReview"`
							} `json:"nodes"`
						} `json:"comments"`
					} `json:"nodes"`
				} `json:"reviewThreads"`
				Commits struct {
					Nodes []struct {
						Commit struct {
							StatusCheckRollup *struct {
								Contexts struct {
									Nodes []struct {
										Typename   string `json:"__typename"`
										Name       string `json:"name"`
										Status     string `json:"status"`
										Conclusion string `json:"conclusion"`
										DetailsURL string `json:"detailsUrl"`
										Context    string `json:"context"`
										State      string `json:"state"`
										TargetURL  string `json:"targetUrl"`
									} `json:"nodes"`
								} `json:"contexts"`
							} `json:"statusCheckRollup"`
						} `json:"commit"`
					} `json:"nodes"`
				} `json:"commits"`
			} `json:"pullRequest"`
		} `json:"repository"`
	}

	vars := map[string]any{"owner": owner, "repo": repo, "number": number}
	if err := gql.DoWithContext(ctx, prOverviewGraphQLQuery, vars, &resp); err != nil {
		return nil, err
	}
	if resp.Repository == nil || resp.Repository.PullRequest == nil {
		return nil, errors.New("pull request not found in graphql response")
	}
	node := resp.Repository.PullRequest
	state := strings.ToLower(node.State)
	if state == "merged" {
		state = "closed"
	}
	var author ghUser
	if node.Author != nil {
		author = ghUser{Login: node.Author.Login, AvatarURL: node.Author.AvatarURL}
	}
	var assignees []ghUser
	for _, a := range node.Assignees.Nodes {
		if strings.TrimSpace(a.Login) == "" {
			continue
		}
		assignees = append(assignees, ghUser{Login: a.Login, AvatarURL: a.AvatarURL})
	}
	var milestone *ghMilestone
	if node.Milestone != nil && strings.TrimSpace(node.Milestone.Title) != "" {
		milestone = &ghMilestone{
			Title:        node.Milestone.Title,
			State:        strings.ToLower(strings.TrimSpace(node.Milestone.State)),
			OpenIssues:   node.Milestone.OpenIssues.TotalCount,
			ClosedIssues: node.Milestone.ClosedIssues.TotalCount,
		}
	}
	totalComments := node.Comments.TotalCount
	if totalComments < len(node.Comments.Nodes) {
		totalComments = len(node.Comments.Nodes)
	}
	pr := &ghPullRequest{
		Number:            node.Number,
		Title:             node.Title,
		Body:              node.Body,
		State:             state,
		Draft:             node.IsDraft,
		Merged:            node.Merged,
		MergedAt:          node.MergedAt,
		HTMLURL:           node.URL,
		User:              author,
		Head:              ghBranchRef{Ref: node.HeadRefName, SHA: node.HeadRefOid},
		Base:              ghBranchRef{Ref: node.BaseRefName, SHA: node.BaseRefOid},
		Additions:         node.Additions,
		Deletions:         node.Deletions,
		ChangedFiles:      node.ChangedFiles,
		Comments:          totalComments,
		ReviewDecision:    node.ReviewDecision,
		AuthorAssociation: node.AuthorAssociation,
		Assignees:         assignees,
		Milestone:         milestone,
		Labels:            node.Labels.Nodes,
		CreatedAt:         node.CreatedAt,
		UpdatedAt:         node.UpdatedAt,
	}

	var issueComments []ghIssueComment
	for _, c := range node.Comments.Nodes {
		var cu ghUser
		if c.Author != nil {
			cu = ghUser{Login: c.Author.Login, AvatarURL: c.Author.AvatarURL}
		}
		issueComments = append(issueComments, ghIssueComment{
			ID:                c.DatabaseID,
			Body:              c.Body,
			HTMLURL:           c.URL,
			AuthorAssociation: c.AuthorAssociation,
			CreatedAt:         c.CreatedAt,
			User:              cu,
		})
	}

	var reviewComments []ghReviewComment
	for _, th := range node.ReviewThreads.Nodes {
		for _, c := range th.Comments.Nodes {
			var cu ghUser
			if c.Author != nil {
				cu = ghUser{Login: c.Author.Login, AvatarURL: c.Author.AvatarURL}
			}
			var revID int64
			if c.PullRequestReview != nil {
				revID = c.PullRequestReview.DatabaseID
			}
			reviewComments = append(reviewComments, ghReviewComment{
				ID:                  c.DatabaseID,
				PullRequestReviewID: revID,
				Path:                th.Path,
				Line:                th.Line,
				StartLine:           th.StartLine,
				Side:                th.DiffSide,
				Body:                c.Body,
				HTMLURL:             c.URL,
				CreatedAt:           c.CreatedAt,
				User:                cu,
				Resolved:            th.IsResolved,
				Outdated:            th.IsOutdated,
				ThreadID:            th.ID,
			})
		}
	}

	var opinionatedReviews []ghPullRequestReview
	for _, r := range node.LatestOpinionatedReviews.Nodes {
		var ru ghUser
		if r.Author != nil {
			ru = ghUser{Login: r.Author.Login, AvatarURL: r.Author.AvatarURL}
		}
		opinionatedReviews = append(opinionatedReviews, ghPullRequestReview{
			ID:          r.DatabaseID,
			User:        ru,
			State:       r.State,
			SubmittedAt: r.SubmittedAt,
		})
	}
	var latestReviews []ghPullRequestReview
	for _, r := range node.LatestReviews.Nodes {
		var ru ghUser
		if r.Author != nil {
			ru = ghUser{Login: r.Author.Login, AvatarURL: r.Author.AvatarURL}
		}
		latestReviews = append(latestReviews, ghPullRequestReview{
			ID:          r.DatabaseID,
			User:        ru,
			State:       r.State,
			SubmittedAt: r.SubmittedAt,
		})
	}
	var requestedReviewers []ghReviewRequest
	for _, rr := range node.ReviewRequests.Nodes {
		if reqItem, ok := gqlActorToReviewRequest(rr.RequestedReviewer); ok {
			requestedReviewers = append(requestedReviewers, reqItem)
		}
	}
	rawReviewTotal := node.Reviews.TotalCount
	var (
		rawLastReviewID    int64
		rawLastReviewState string
	)
	if len(node.Reviews.Nodes) > 0 {
		last := node.Reviews.Nodes[len(node.Reviews.Nodes)-1]
		rawLastReviewID = last.DatabaseID
		rawLastReviewState = strings.ToUpper(strings.TrimSpace(last.State))
	}

	ghHost := p.resolveGitHubHost(ctx, host)
	loc := pluginsdk.LocaleFromContext(ctx)
	timelineItems := parseGraphQLTimelineItems(node.TimelineItems.Nodes, ghHost, owner, repo, loc)
	rawShown := len(node.TimelineItems.Nodes)
	rawTotal := node.TimelineItems.TotalCount
	if rawTotal < rawShown {
		rawTotal = rawShown
	}
	timelineTruncated := rawTotal > rawShown
	if rawShown == 0 && node.TimelineItems.TotalCount == 0 && len(issueComments) > 0 {
		timelineItems = issueCommentsToRawTimeline(issueComments)
		rawShown = len(issueComments)
		rawTotal = len(issueComments)
		timelineTruncated = false
	}

	var checks []ghCheckRun
	for _, cn := range node.Commits.Nodes {
		if cn.Commit.StatusCheckRollup == nil {
			continue
		}
		for _, ctxNode := range cn.Commit.StatusCheckRollup.Contexts.Nodes {
			if ctxNode.Typename == "StatusContext" || (ctxNode.Name == "" && ctxNode.Context != "") {
				st := "completed"
				concl := strings.ToLower(ctxNode.State)
				if concl == "pending" || concl == "expected" {
					st = "in_progress"
					concl = ""
				}
				checks = append(checks, ghCheckRun{
					Name:       ctxNode.Context,
					Status:     st,
					Conclusion: concl,
					HTMLURL:    ctxNode.TargetURL,
				})
				continue
			}
			if ctxNode.Name != "" {
				checks = append(checks, ghCheckRun{
					Name:       ctxNode.Name,
					Status:     strings.ToLower(ctxNode.Status),
					Conclusion: strings.ToLower(ctxNode.Conclusion),
					HTMLURL:    ctxNode.DetailsURL,
				})
			}
		}
	}

	return &ghPullRequestBundle{
		PR:                    pr,
		Checks:                checks,
		ReviewComments:        reviewComments,
		IssueComments:         issueComments,
		Reviews:               latestReviews,
		OpinionatedReviews:    opinionatedReviews,
		RawReviewTotalCount:   rawReviewTotal,
		RawLastReviewID:       rawLastReviewID,
		RawLastReviewState:    rawLastReviewState,
		RequestedReviewers:    requestedReviewers,
		Timeline:              timelineItems,
		TimelineTotalCount:    rawTotal,
		TimelineRawShownCount: rawShown,
		TimelineTruncated:     timelineTruncated,
		ViaGraphQL:            true,
	}, nil
}

func (p *Plugin) fetchPullRequest(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghPullRequest, error) {
	var pr ghPullRequest
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d", number), nil), &pr); err != nil {
		return nil, err
	}
	return &pr, nil
}

func (p *Plugin) fetchPullRequests(ctx context.Context, host *pluginsdk.HostClient, owner, repo, state string, limit int, headOpt ...string) ([]ghPullRequest, error) {
	if state != "open" && state != "closed" && state != "all" {
		state = "open"
	}
	if limit <= 0 {
		limit = 15
	} else if limit > 100 {
		limit = 100
	}
	q := url.Values{}
	q.Set("state", state)
	q.Set("per_page", strconv.Itoa(limit))
	q.Set("sort", "updated")
	q.Set("direction", "desc")
	if len(headOpt) > 0 {
		if rawHead := strings.TrimSpace(headOpt[0]); rawHead != "" {
			if !strings.Contains(rawHead, ":") && strings.TrimSpace(owner) != "" {
				q.Set("head", strings.TrimSpace(owner)+":"+rawHead)
			} else {
				q.Set("head", rawHead)
			}
		}
	}
	var prs []ghPullRequest
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, "/pulls", q), &prs); err != nil {
		return nil, err
	}
	return prs, nil
}

func (p *Plugin) fetchPullRequestFiles(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number, maxFiles int) ([]ghPRFile, bool, error) {
	if maxFiles <= 0 || maxFiles > 300 {
		maxFiles = 300
	}
	var all []ghPRFile
	for page := 1; page <= 3 && len(all) < maxFiles; page++ {
		perPage := min(100, maxFiles-len(all))
		q := url.Values{}
		q.Set("per_page", strconv.Itoa(perPage))
		q.Set("page", strconv.Itoa(page))
		var batch []ghPRFile
		if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/files", number), q), &batch); err != nil {
			return nil, false, err
		}
		all = append(all, batch...)
		if len(batch) < perPage {
			return all, false, nil
		}
	}
	return all, len(all) >= maxFiles, nil
}

func (p *Plugin) fetchPullRequestRawDiff(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (string, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	client, _, err := p.newRESTClient(ctx, host, "application/vnd.github.v3.diff", 12000)
	if err != nil {
		return "", err
	}
	resp, err := client.RequestWithContext(ctx, http.MethodGet, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d", number), nil), nil)
	if err != nil {
		return "", wrapGitHubClientError(loc, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024+1))
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (p *Plugin) fetchPullRequestCommits(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number, limit int) ([]ghCommitDetail, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(limit))
	var commits []ghCommitDetail
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/commits", number), q), &commits); err != nil {
		return nil, err
	}
	return commits, nil
}

func (p *Plugin) fetchPullRequestReviewComments(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) ([]ghReviewComment, error) {
	const (
		perPage  = 100
		maxPages = 3
	)
	var all []ghReviewComment
	for page := 1; page <= maxPages; page++ {
		q := url.Values{}
		q.Set("per_page", strconv.Itoa(perPage))
		q.Set("page", strconv.Itoa(page))
		var batch []ghReviewComment
		if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/comments", number), q), &batch); err != nil {
			return nil, err
		}
		all = append(all, batch...)
		if len(batch) < perPage {
			break
		}
	}
	return all, nil
}

func (p *Plugin) fetchIssueComments(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number, limit int) ([]ghIssueComment, error) {
	if limit <= 0 || limit > 50 {
		limit = 30
	}
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(limit))
	var comments []ghIssueComment
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/issues/%d/comments", number), q), &comments); err != nil {
		return nil, err
	}
	return comments, nil
}

func (p *Plugin) fetchPullRequestReviews(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) ([]ghPullRequestReview, error) {
	q := url.Values{}
	q.Set("per_page", "100")
	var reviews []ghPullRequestReview
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/reviews", number), q), &reviews); err != nil {
		return nil, err
	}
	return reviews, nil
}

func (p *Plugin) fetchIssueTimelinePage(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number, page int) ([]json.RawMessage, http.Header, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	client, tr, err := p.newRESTClient(ctx, host, "application/vnd.github+json", 8000)
	if err != nil {
		return nil, nil, err
	}
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(timelineRESTPerPage))
	if page > 1 {
		q.Set("page", strconv.Itoa(page))
	}
	var rawEvents []json.RawMessage
	apiPath := buildRepoPath(owner, repo, fmt.Sprintf("/issues/%d/timeline", number), q)
	if err := client.DoWithContext(ctx, http.MethodGet, strings.TrimPrefix(apiPath, "/"), nil, &rawEvents); err != nil {
		return nil, nil, wrapGitHubClientError(loc, err)
	}
	return rawEvents, cloneHTTPHeader(tr.lastHeaders), nil
}

// fetchIssueTimeline 拉取 PR / Issue 统一 REST 时间线并实现滑动尾窗回溯（design/0078 §10.2）：
//   - lastPage <= 1：直接返回第 1 页；
//   - lastPage == 2：零额外请求拼接 page1 + page2 并截取尾 100 条（根治 101 条悬崖塌缩）；
//   - lastPage >= 3：拉取尾页，若尾页 < 40 条再补拉 page=lastPage-1（硬上限 3 次 HTTP 请求），截取尾 100 条。
func (p *Plugin) fetchIssueTimeline(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghTimelineResult, error) {
	page1, hdr1, err := p.fetchIssueTimelinePage(ctx, host, owner, repo, number, 1)
	if err != nil {
		return nil, err
	}
	lastPage := parseLinkHeaderLastPage(hdr1.Get("Link"))

	var (
		window     []json.RawMessage
		totalCount int
		truncated  bool
	)
	switch {
	case lastPage <= 1:
		window = page1
		totalCount = len(page1)
		truncated = false

	case lastPage == 2:
		page2, _, err2 := p.fetchIssueTimelinePage(ctx, host, owner, repo, number, 2)
		if err2 != nil {
			return nil, err2
		}
		combined := make([]json.RawMessage, 0, len(page1)+len(page2))
		combined = append(combined, page1...)
		combined = append(combined, page2...)
		totalCount = len(combined)
		if len(combined) > timelineRESTPerPage {
			window = combined[len(combined)-timelineRESTPerPage:]
			truncated = true
		} else {
			window = combined
			truncated = false
		}

	default:
		lastRaw, _, errLast := p.fetchIssueTimelinePage(ctx, host, owner, repo, number, lastPage)
		if errLast != nil {
			return nil, errLast
		}
		perPageEst := len(page1)
		if perPageEst <= 0 {
			perPageEst = timelineRESTPerPage
		}
		totalCount = (lastPage-1)*perPageEst + len(lastRaw)
		if len(lastRaw) < timelineTailMinCount {
			prevRaw, _, errPrev := p.fetchIssueTimelinePage(ctx, host, owner, repo, number, lastPage-1)
			if errPrev != nil {
				return nil, errPrev
			}
			combined := make([]json.RawMessage, 0, len(prevRaw)+len(lastRaw))
			combined = append(combined, prevRaw...)
			combined = append(combined, lastRaw...)
			if len(combined) > timelineRESTPerPage {
				window = combined[len(combined)-timelineRESTPerPage:]
			} else {
				window = combined
			}
			truncated = totalCount > len(window)
		} else {
			window = lastRaw
			truncated = totalCount > len(window)
		}
	}

	ghHost := p.resolveGitHubHost(ctx, host)
	loc := pluginsdk.LocaleFromContext(ctx)
	items, comments := parseRESTTimelineEvents(window, ghHost, owner, repo, loc)
	if totalCount < len(window) {
		totalCount = len(window)
	}
	return &ghTimelineResult{
		Items:         items,
		IssueComments: comments,
		TotalCount:    totalCount,
		RawShownCount: len(window),
		Truncated:     truncated,
	}, nil
}

func extractReviewsFromTimelineItems(items []rawTimelineItem) []ghPullRequestReview {
	var out []ghPullRequestReview
	for _, it := range items {
		if it.Entry.EntryKind != "review" {
			continue
		}
		st := strings.ToUpper(strings.TrimSpace(it.RawReviewState))
		if st == "" {
			st = strings.ToUpper(strings.TrimSpace(it.Entry.State))
		}
		out = append(out, ghPullRequestReview{
			ID:          it.ReviewDatabaseID,
			User:        ghUser{Login: it.Entry.Author, AvatarURL: it.Entry.AuthorAvatar},
			Body:        it.Entry.Body,
			State:       st,
			SubmittedAt: it.OccurredAt.UTC().Format(time.RFC3339),
		})
	}
	return out
}

func (p *Plugin) fetchIssue(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghIssue, error) {
	var issue ghIssue
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/issues/%d", number), nil), &issue); err != nil {
		return nil, err
	}
	return &issue, nil
}

func (p *Plugin) fetchIssues(ctx context.Context, host *pluginsdk.HostClient, owner, repo, state string, limit int) ([]ghIssue, error) {
	if state != "open" && state != "closed" && state != "all" {
		state = "open"
	}
	if limit <= 0 || limit > 30 {
		limit = 15
	}
	fetchLimit := min(max(limit*2, 20), 50)
	q := url.Values{}
	q.Set("state", state)
	q.Set("per_page", strconv.Itoa(fetchLimit))
	q.Set("sort", "updated")
	q.Set("direction", "desc")
	var raw []ghIssue
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, "/issues", q), &raw); err != nil {
		return nil, err
	}
	out := make([]ghIssue, 0, min(len(raw), limit))
	for _, it := range raw {
		if it.PullRequest != nil {
			continue
		}
		out = append(out, it)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (p *Plugin) fetchCheckRuns(ctx context.Context, host *pluginsdk.HostClient, owner, repo, ref string) (*ghCheckRunsResp, error) {
	var resp ghCheckRunsResp
	q := url.Values{}
	q.Set("per_page", "100")
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/commits/%s/check-runs", url.PathEscape(ref)), q), &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (p *Plugin) fetchCommit(ctx context.Context, host *pluginsdk.HostClient, owner, repo, sha string) (*ghCommitDetail, error) {
	var detail ghCommitDetail
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/commits/%s", url.PathEscape(sha)), nil), &detail); err != nil {
		return nil, err
	}
	return &detail, nil
}

func (p *Plugin) fetchRepoCommits(ctx context.Context, host *pluginsdk.HostClient, owner, repo, shaOrBranch string, limit int) ([]ghCommitDetail, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	q := url.Values{}
	q.Set("per_page", strconv.Itoa(limit))
	if trimmed := strings.TrimSpace(shaOrBranch); trimmed != "" {
		q.Set("sha", trimmed)
	}
	var commits []ghCommitDetail
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, "/commits", q), &commits); err != nil {
		return nil, err
	}
	return commits, nil
}
