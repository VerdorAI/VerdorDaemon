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
	Login     string        `json:"login"`
	Name      string        `json:"name,omitempty"`
	AvatarURL string        `json:"avatar_url,omitempty"`
	HTMLURL   string        `json:"html_url,omitempty"`
	Status    *ghUserStatus `json:"status,omitempty"`
}

type ghLabel struct {
	Name        string `json:"name"`
	Color       string `json:"color"`
	Description string `json:"description,omitempty"`
}

type ghMilestone struct {
	Number       int    `json:"number,omitempty"`
	Title        string `json:"title"`
	State        string `json:"state"`
	OpenIssues   int    `json:"open_issues"`
	ClosedIssues int    `json:"closed_issues"`
}

type ghBranchRef struct {
	Ref  string `json:"ref"`
	SHA  string `json:"sha"`
	Repo *struct {
		FullName string `json:"full_name,omitempty"`
	} `json:"repo,omitempty"`
}

type ghPullRequest struct {
	NodeID             string       `json:"node_id,omitempty"`
	Number             int          `json:"number"`
	Title              string       `json:"title"`
	Body               string       `json:"body"`
	BodyHTML           string       `json:"body_html,omitempty"`
	State              string       `json:"state"`
	Draft              bool         `json:"draft"`
	Merged             bool         `json:"merged"`
	MergedAt           string       `json:"merged_at"`
	Mergeable          *bool        `json:"mergeable,omitempty"`
	MergeableState     string       `json:"mergeable_state,omitempty"`
	Rebaseable         *bool        `json:"rebaseable,omitempty"`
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
	BodyHTML            string `json:"body_html,omitempty"`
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
	BodyHTML          string `json:"body_html,omitempty"`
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
	BodyHTML          string       `json:"body_html,omitempty"`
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

// ghRepoMeta 映射 REST GET /repos/{owner}/{repo} 中的权限与合并模式配置。
type ghRepoMeta struct {
	Archived            *bool `json:"archived,omitempty"`
	AllowMergeCommit    *bool `json:"allow_merge_commit,omitempty"`
	AllowSquashMerge    *bool `json:"allow_squash_merge,omitempty"`
	AllowRebaseMerge    *bool `json:"allow_rebase_merge,omitempty"`
	DeleteBranchOnMerge *bool `json:"delete_branch_on_merge,omitempty"`
	Permissions         *struct {
		Admin    bool `json:"admin"`
		Maintain bool `json:"maintain"`
		Push     bool `json:"push"`
		Triage   bool `json:"triage"`
		Pull     bool `json:"pull"`
	} `json:"permissions,omitempty"`
}

type ghCheckRun struct {
	ID          int64  `json:"id,omitempty"`
	Name        string `json:"name"`
	Status      string `json:"status"`
	Conclusion  string `json:"conclusion"`
	HTMLURL     string `json:"html_url"`
	DetailsURL  string `json:"details_url,omitempty"`
	StartedAt   string `json:"started_at,omitempty"`
	CompletedAt string `json:"completed_at,omitempty"`
	CheckSuite  *struct {
		ID int64 `json:"id"`
	} `json:"check_suite,omitempty"`
	App *struct {
		Name string `json:"name"`
		Slug string `json:"slug"`
	} `json:"app,omitempty"`
	Output *struct {
		Title            string `json:"title,omitempty"`
		Summary          string `json:"summary,omitempty"`
		Text             string `json:"text,omitempty"`
		AnnotationsCount int    `json:"annotations_count,omitempty"`
	} `json:"output,omitempty"`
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
			Name  string `json:"name"`
			Email string `json:"email"`
			Date  string `json:"date"`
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
	TimelineHasMore       bool
	TimelineNextCursor    string
	TimelineNextPage      int
	TimelineDegraded      bool
	Lifecycle             *ghPRLifecycleInfo
	Projects              []ghProjectV2Item
	LinkedIssues          []ghLinkedIssueRef
	Deployments           []ghDeploymentItem
	ChangedPaths          []string
	CodeOwnersRaw         string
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

	headers := make(map[string]string, len(req.Header)+2)
	for k, vals := range req.Header {
		if len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			headers[k] = vals[0]
		}
	}
	if len(reqBody) > 0 && headers["Content-Type"] == "" {
		headers["Content-Type"] = "application/json"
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
	if tr.plugin != nil {
		tr.plugin.recordRateLimitHeaderSnapshot(tr.ghHost, tr.tokenFP, req.URL.String(), respHeader, time.Now())
	}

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
		// 304 Not Modified 在主配额耗尽时仍可免费返回，绝不可清除正在生效的限流冷却。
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
		tr.plugin.clearRateLimitCooldownIfExpired(tr.ghHost, tr.tokenFP, respHeader, time.Now())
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
	if p.httpCache == nil {
		p.httpCache = make(map[string]cachedHTTPResponse)
	}
	if _, exists := p.httpCache[cacheKey]; !exists && len(p.httpCache) >= maxCachedEntries {
		// 仅淘汰最旧单条，严禁满容时悬崖式整表清空抹掉全部活跃轮询 ETag。
		var oldestKey string
		var oldestAt time.Time
		first := true
		for k, ent := range p.httpCache {
			if first || ent.fetchedAt.Before(oldestAt) {
				oldestKey = k
				oldestAt = ent.fetchedAt
				first = false
			}
		}
		if oldestKey != "" {
			delete(p.httpCache, oldestKey)
		}
	}
	p.httpCache[cacheKey] = cachedHTTPResponse{
		etag:        strings.TrimSpace(etag),
		contentType: strings.TrimSpace(contentType),
		headers:     cloneHTTPHeader(headers),
		body:        append([]byte(nil), body...),
		fetchedAt:   time.Now(),
	}
}

// invalidateHTTPCache 软失效运行期缓存：清空 PR Bundle 与切片快照并将 httpCache 软 TTL 归零，
// 同时保留已有 ETag 与正文（让紧随其后的刷新优先命中 If-None-Match 304 免扣主配额），
// 且不清除按 commit SHA 索引的不可变工作流 YAML 与已归档任务日志缓存。
func (p *Plugin) invalidateHTTPCache() {
	p.mu.Lock()
	for k, ent := range p.httpCache {
		if ent.etag == "" {
			delete(p.httpCache, k)
			continue
		}
		ent.fetchedAt = time.Time{}
		p.httpCache[k] = ent
	}
	p.bundleCache = make(map[string]cachedPRBundle)
	p.sliceSnapshots = make(map[string]cachedSliceSnapshot)
	p.mu.Unlock()
	if p.hovercards != nil {
		p.hovercards.invalidateEntities()
	}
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
	return p.githubGetPathWithAccept(ctx, host, apiPath, "application/vnd.github+json", out)
}

func (p *Plugin) githubGetPathWithAccept(ctx context.Context, host *pluginsdk.HostClient, apiPath, accept string, out any) error {
	loc := pluginsdk.LocaleFromContext(ctx)
	if strings.TrimSpace(accept) == "" {
		accept = "application/vnd.github+json"
	}
	client, _, err := p.newRESTClient(ctx, host, accept, 8000)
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
		// 对不关心响应体的写接口（如返回 201/202 空体的 rerun_workflow_run），
		// 直接经 RequestWithContext 发包并排空 Body，避免 go-gh DoWithContext 对 0 字节响应执行 json.Unmarshal 报 EOF。
		resp, reqErr := client.RequestWithContext(ctx, upperMethod, strings.TrimPrefix(apiPath, "/"), bodyReader)
		if reqErr != nil {
			return wrapGitHubClientError(loc, reqErr)
		}
		if resp != nil && resp.Body != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
		}
		return nil
	}
	err = client.DoWithContext(ctx, upperMethod, strings.TrimPrefix(apiPath, "/"), bodyReader, out)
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
	rawTok, hasTok := p.readToken(ctx, host)
	if hasTok && rawTok != "" {
		headers["Authorization"] = "Bearer " + rawTok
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
		if code == http.StatusUnauthorized || code == http.StatusForbidden || code == http.StatusTooManyRequests {
			p.recordRateLimitCooldown(ghHost, tokenCacheFingerprint(rawTok, hasTok), code, hdr, time.Now())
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

func (p *Plugin) fetchAuthenticatedProfileWithHeaders(ctx context.Context, host *pluginsdk.HostClient) (*ghAuthenticatedUserProfile, []string, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	client, tr, err := p.newRESTClient(ctx, host, "application/vnd.github+json", 8000)
	if err != nil {
		return nil, nil, err
	}
	var user ghAuthenticatedUserProfile
	if err := client.DoWithContext(ctx, http.MethodGet, "user", nil, &user); err != nil {
		return nil, nil, wrapGitHubClientError(loc, err)
	}
	var scopes []string
	if tr != nil && tr.lastHeaders != nil {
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
    isArchived
    viewerPermission
    mergeCommitAllowed
    squashMergeAllowed
    rebaseMergeAllowed
    deleteBranchOnMerge
    codeownersGithub: object(expression: "HEAD:.github/CODEOWNERS") {
      __typename
      ... on Blob { text }
    }
    codeownersRoot: object(expression: "HEAD:CODEOWNERS") {
      __typename
      ... on Blob { text }
    }
    codeownersDocs: object(expression: "HEAD:docs/CODEOWNERS") {
      __typename
      ... on Blob { text }
    }
    deployments(first: 20, orderBy: {field: CREATED_AT, direction: DESC}) {
      nodes {
        commitOid
        environment
        state
        description
        updatedAt
        ref { name }
        creator { login }
        latestStatus {
          state
          environmentUrl
          logUrl
          description
          updatedAt
        }
      }
    }
    pullRequest(number: $number) {
      id
      number
      title
      body
      bodyHTML
      state
      isDraft
      merged
      mergedAt
      isCrossRepository
      headRepository { nameWithOwner }
      mergeable
      mergeStateStatus
      canBeRebased
      viewerCanMergeAsAdmin
      viewerCanUpdateBranch
      viewerCanUpdate
      viewerCanClose
      viewerCanReopen
      autoMergeRequest { mergeMethod }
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
      baseRef {
        branchProtectionRule {
          requiresApprovingReviews
          requiredApprovingReviewCount
        }
      }
      author {
        login
        avatarUrl
        ... on User {
          status { emoji message indicatesLimitedAvailability }
        }
      }
      labels(first: 20) { nodes { name color description } }
      assignees(first: 10) {
        nodes {
          login
          avatarUrl
          status { emoji message indicatesLimitedAvailability }
        }
      }
      milestone {
        number
        title
        state
        openIssues: issues(states: OPEN) { totalCount }
        closedIssues: issues(states: CLOSED) { totalCount }
      }
      files(first: 100) {
        nodes { path }
      }
      closingIssuesReferences(first: 20) {
        nodes {
          number
          title
          state
          stateReason
          url
          repository { nameWithOwner }
        }
      }
      projectItems(first: 10) {
        nodes {
          id
          project {
            id
            number
            title
            url
          }
          fieldValueByName(name: "Status") {
            ... on ProjectV2ItemFieldSingleSelectValue { name }
          }
        }
      }
      comments(last: 100) {
        totalCount
        nodes {
          databaseId
          body
          bodyHTML
          authorAssociation
          createdAt
          url
          author { login avatarUrl }
        }
      }
      latestOpinionatedReviews(first: 50) {
        nodes {
          databaseId
          state
          submittedAt
          author {
            login
            avatarUrl
            ... on User {
              status { emoji message indicatesLimitedAvailability }
            }
          }
        }
      }
      latestReviews(first: 50) {
        nodes {
          databaseId
          state
          submittedAt
          author {
            login
            avatarUrl
            ... on User {
              status { emoji message indicatesLimitedAvailability }
            }
          }
        }
      }
      reviewRequests(first: 25) {
        nodes {
          asCodeOwner
          requestedReviewer {
            __typename
            ... on User {
              login
              avatarUrl
              status { emoji message indicatesLimitedAvailability }
            }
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
      timelineItems(first: 100, itemTypes: [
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
        pageInfo {
          hasNextPage
          endCursor
        }
        nodes {
          __typename
          ... on IssueComment {
            id
            databaseId
            body
            bodyHTML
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
            bodyHTML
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
      reviewThreads(first: 100) {
        nodes {
          id
          isResolved
          isOutdated
          path
          line
          startLine
          diffSide
          comments(first: 50) {
            nodes {
              databaseId
              body
              bodyHTML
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
              state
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

func (p *Plugin) lookupCachedBundle(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) *ghPullRequestBundle {
	rawTok, hasTok := p.readToken(ctx, host)
	if !hasTok || rawTok == "" {
		return nil
	}
	bundleKey := p.prBundleCacheKey(ctx, host, rawTok, owner, repo, number)
	p.mu.Lock()
	defer p.mu.Unlock()
	if ent, ok := p.bundleCache[bundleKey]; ok && ent.bundle != nil && ent.bundle.PR != nil && !ent.bundle.Partial && time.Since(ent.fetchedAt) < httpCacheSoftTTL {
		return ent.bundle
	}
	if ent, ok := p.bundleCache[bundleKey+"|lazy"]; ok && ent.bundle != nil && ent.bundle.PR != nil && !ent.bundle.Partial && time.Since(ent.fetchedAt) < httpCacheSoftTTL {
		return ent.bundle
	}
	return nil
}

func (p *Plugin) lookupCachedBundlePR(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) *ghPullRequest {
	if b := p.lookupCachedBundle(ctx, host, owner, repo, number); b != nil {
		return b.PR
	}
	return nil
}

// fetchPullRequestBundle 在已登录态优先命中 30s GraphQL 聚合缓存并通过 GraphQL 单次拉取；
// 若处于匿名公开只读态或 GraphQL 失败则平滑降级至并发 RESTClient（复用 httpCache 30s 软 TTL + ETag 304 协商）。
func (p *Plugin) fetchPullRequestBundle(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghPullRequestBundle, error) {
	return p.fetchPullRequestBundleWithOptions(ctx, host, owner, repo, number, false)
}

// fetchPullRequestBundleWithOptions 支持按需开启时间线首屏懒分页（`lazyTimeline=true` 时仅拉取第 1 页动态，
// 避免超长讨论在服务端串行翻页阻塞首屏呈现；若首页已完整则与全量 bundle 共享缓存）。
func (p *Plugin) fetchPullRequestBundleWithOptions(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int, lazyTimeline bool) (*ghPullRequestBundle, error) {
	rawTok, hasTok := p.readToken(ctx, host)
	if hasTok && rawTok != "" {
		baseBundleKey := p.prBundleCacheKey(ctx, host, rawTok, owner, repo, number)
		lazyBundleKey := baseBundleKey + "|lazy"
		p.mu.Lock()
		if ent, ok := p.bundleCache[baseBundleKey]; ok && ent.bundle != nil && !ent.bundle.Partial && time.Since(ent.fetchedAt) < httpCacheSoftTTL {
			p.mu.Unlock()
			return ent.bundle, nil
		}
		if lazyTimeline {
			if ent, ok := p.bundleCache[lazyBundleKey]; ok && ent.bundle != nil && !ent.bundle.Partial && time.Since(ent.fetchedAt) < httpCacheSoftTTL {
				p.mu.Unlock()
				return ent.bundle, nil
			}
		}
		p.mu.Unlock()

		if bundle, err := p.fetchPullRequestBundleGraphQLWithOptions(ctx, host, owner, repo, number, lazyTimeline); err == nil && bundle != nil && bundle.PR != nil {
			if !bundle.Partial {
				storeKey := baseBundleKey
				if lazyTimeline && bundle.TimelineHasMore {
					storeKey = lazyBundleKey
				}
				p.mu.Lock()
				if p.bundleCache == nil || len(p.bundleCache) >= maxCachedEntries {
					p.bundleCache = make(map[string]cachedPRBundle)
				}
				p.bundleCache[storeKey] = cachedPRBundle{bundle: bundle, fetchedAt: time.Now()}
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
		repoMeta     *ghRepoMeta
	)
	untrackedCtx := withoutHTTPProbeTracker(ctx)
	if hasTok && rawTok != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			repoMeta = p.fetchRepositoryMetaBestEffort(untrackedCtx, host, owner, repo)
		}()
	}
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
		var (
			tlRes *ghTimelineResult
			tlErr error
		)
		if lazyTimeline {
			tlRes, tlErr = p.fetchIssueTimelineFirstPage(tlCtx, host, owner, repo, number)
		} else {
			tlRes, tlErr = p.fetchIssueTimeline(tlCtx, host, owner, repo, number)
		}
		if tlErr == nil {
			probeTrackerFromContext(ctx).mergeFrom(tlTracker)
			bundle.Timeline = tlRes.Items
			bundle.IssueComments = tlRes.IssueComments
			bundle.TimelineTotalCount = tlRes.TotalCount
			bundle.TimelineRawShownCount = tlRes.RawShownCount
			bundle.TimelineTruncated = tlRes.Truncated
			bundle.TimelineHasMore = tlRes.HasMore
			bundle.TimelineNextPage = tlRes.NextPage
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
		name := normalizeRESTTeamDisplaySlug(owner, tm)
		if name != "" {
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
	restMergeable := ""
	if pr.Mergeable != nil {
		if *pr.Mergeable {
			restMergeable = "MERGEABLE"
		} else {
			restMergeable = "CONFLICTING"
		}
	}
	headRepoSlug := ""
	if pr.Head.Repo != nil {
		headRepoSlug = strings.TrimSpace(pr.Head.Repo.FullName)
	}
	targetSlug := owner + "/" + repo
	isCrossRepo := headRepoSlug != "" && !strings.EqualFold(headRepoSlug, targetSlug)
	lifecycle := &ghPRLifecycleInfo{
		NodeID:            strings.TrimSpace(pr.NodeID),
		IsDraft:           pr.Draft,
		IsCrossRepository: isCrossRepo,
		HeadRepo:          headRepoSlug,
		Mergeable:         restMergeable,
		MergeStateStatus:  strings.ToUpper(strings.TrimSpace(pr.MergeableState)),
		CanBeRebased:      pr.Rebaseable,
		HeadRef:           strings.TrimSpace(pr.Head.Ref),
		BaseRef:           strings.TrimSpace(pr.Base.Ref),
	}
	if !hasTok || rawTok == "" {
		lifecycle.ViewerCanMerge = boolPtr(false)
		lifecycle.ViewerCanMergeAsAdmin = boolPtr(false)
		lifecycle.ViewerCanUpdateBranch = boolPtr(false)
		lifecycle.ViewerCanUpdate = boolPtr(false)
		lifecycle.ViewerCanClose = boolPtr(false)
		lifecycle.ViewerCanReopen = boolPtr(false)
	} else {
		viewerLogin := p.resolveAuthenticatedLogin(untrackedCtx, host)
		if viewerLogin == "" && repoMeta != nil && repoMeta.Permissions != nil {
			perms := repoMeta.Permissions
			if !perms.Admin && !perms.Maintain && !perms.Push && !perms.Triage {
				viewerLogin = p.resolveAuthenticatedLoginForMe(untrackedCtx, host)
			}
		}
		applyRepoMetaToLifecycle(lifecycle, repoMeta, viewerLogin, pr.User.Login, true)
	}
	applyChecksSummaryToLifecycle(lifecycle, bundle.Checks, "")
	bundle.Lifecycle = lifecycle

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
	return p.fetchPullRequestBundleGraphQLWithOptions(ctx, host, owner, repo, number, false)
}

func (p *Plugin) fetchPullRequestBundleGraphQLWithOptions(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int, lazyTimeline bool) (*ghPullRequestBundle, error) {
	gql, err := p.newGraphQLClient(ctx, host)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Repository *struct {
			IsArchived          bool   `json:"isArchived"`
			ViewerPermission    string `json:"viewerPermission"`
			MergeCommitAllowed  *bool  `json:"mergeCommitAllowed"`
			SquashMergeAllowed  *bool  `json:"squashMergeAllowed"`
			RebaseMergeAllowed  *bool  `json:"rebaseMergeAllowed"`
			DeleteBranchOnMerge *bool  `json:"deleteBranchOnMerge"`
			CodeownersGithub    *struct {
				Typename string `json:"__typename"`
				Text     string `json:"text"`
			} `json:"codeownersGithub"`
			CodeownersRoot *struct {
				Typename string `json:"__typename"`
				Text     string `json:"text"`
			} `json:"codeownersRoot"`
			CodeownersDocs *struct {
				Typename string `json:"__typename"`
				Text     string `json:"text"`
			} `json:"codeownersDocs"`
			Deployments struct {
				Nodes []struct {
					CommitOID   string `json:"commitOid"`
					Environment string `json:"environment"`
					State       string `json:"state"`
					Description string `json:"description"`
					UpdatedAt   string `json:"updatedAt"`
					Ref         *struct {
						Name string `json:"name"`
					} `json:"ref"`
					Creator *struct {
						Login string `json:"login"`
					} `json:"creator"`
					LatestStatus *struct {
						State          string `json:"state"`
						EnvironmentURL string `json:"environmentUrl"`
						LogURL         string `json:"logUrl"`
						Description    string `json:"description"`
						UpdatedAt      string `json:"updatedAt"`
					} `json:"latestStatus"`
				} `json:"nodes"`
			} `json:"deployments"`
			PullRequest *struct {
				ID                    string `json:"id"`
				Number                int    `json:"number"`
				Title                 string `json:"title"`
				Body                  string `json:"body"`
				BodyHTML              string `json:"bodyHTML"`
				State                 string `json:"state"`
				IsDraft               bool   `json:"isDraft"`
				Merged                bool   `json:"merged"`
				MergedAt              string `json:"mergedAt"`
				IsCrossRepository     bool   `json:"isCrossRepository"`
				HeadRepository        *struct {
					NameWithOwner string `json:"nameWithOwner"`
				} `json:"headRepository"`
				Mergeable             string `json:"mergeable"`
				MergeStateStatus      string `json:"mergeStateStatus"`
				CanBeRebased          *bool  `json:"canBeRebased"`
				ViewerCanMergeAsAdmin *bool  `json:"viewerCanMergeAsAdmin"`
				ViewerCanUpdateBranch *bool  `json:"viewerCanUpdateBranch"`
				ViewerCanUpdate       *bool  `json:"viewerCanUpdate"`
				ViewerCanClose        *bool  `json:"viewerCanClose"`
				ViewerCanReopen       *bool  `json:"viewerCanReopen"`
				AutoMergeRequest      *struct {
					MergeMethod string `json:"mergeMethod"`
				} `json:"autoMergeRequest"`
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
				BaseRef           *struct {
					BranchProtectionRule *struct {
						RequiresApprovingReviews     bool `json:"requiresApprovingReviews"`
						RequiredApprovingReviewCount int  `json:"requiredApprovingReviewCount"`
					} `json:"branchProtectionRule"`
				} `json:"baseRef"`
				Author            *struct {
					Login     string        `json:"login"`
					AvatarURL string        `json:"avatarUrl"`
					Status    *ghUserStatus `json:"status"`
				} `json:"author"`
				Labels struct {
					Nodes []ghLabel `json:"nodes"`
				} `json:"labels"`
				Assignees struct {
					Nodes []struct {
						Login     string        `json:"login"`
						AvatarURL string        `json:"avatarUrl"`
						Status    *ghUserStatus `json:"status"`
					} `json:"nodes"`
				} `json:"assignees"`
				Milestone *struct {
					Number     int    `json:"number"`
					Title      string `json:"title"`
					State      string `json:"state"`
					OpenIssues struct {
						TotalCount int `json:"totalCount"`
					} `json:"openIssues"`
					ClosedIssues struct {
						TotalCount int `json:"totalCount"`
					} `json:"closedIssues"`
				} `json:"milestone"`
				Files struct {
					Nodes []struct {
						Path string `json:"path"`
					} `json:"nodes"`
				} `json:"files"`
				ClosingIssuesReferences struct {
					Nodes []struct {
						Number      int    `json:"number"`
						Title       string `json:"title"`
						State       string `json:"state"`
						StateReason string `json:"stateReason"`
						URL         string `json:"url"`
						Repository  *struct {
							NameWithOwner string `json:"nameWithOwner"`
						} `json:"repository"`
					} `json:"nodes"`
				} `json:"closingIssuesReferences"`
				ProjectItems struct {
					Nodes []struct {
						ID      string `json:"id"`
						Project *struct {
							ID     string `json:"id"`
							Number int    `json:"number"`
							Title  string `json:"title"`
							URL    string `json:"url"`
						} `json:"project"`
						FieldValueByName *struct {
							Name string `json:"name"`
						} `json:"fieldValueByName"`
					} `json:"nodes"`
				} `json:"projectItems"`
				Comments struct {
					TotalCount int `json:"totalCount"`
					Nodes      []struct {
						DatabaseID        int64  `json:"databaseId"`
						Body              string `json:"body"`
						BodyHTML          string `json:"bodyHTML"`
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
							Login     string        `json:"login"`
							AvatarURL string        `json:"avatarUrl"`
							Status    *ghUserStatus `json:"status"`
						} `json:"author"`
					} `json:"nodes"`
				} `json:"latestOpinionatedReviews"`
				LatestReviews struct {
					Nodes []struct {
						DatabaseID  int64  `json:"databaseId"`
						State       string `json:"state"`
						SubmittedAt string `json:"submittedAt"`
						Author      *struct {
							Login     string        `json:"login"`
							AvatarURL string        `json:"avatarUrl"`
							Status    *ghUserStatus `json:"status"`
						} `json:"author"`
					} `json:"nodes"`
				} `json:"latestReviews"`
				ReviewRequests struct {
					Nodes []struct {
						AsCodeOwner       bool          `json:"asCodeOwner"`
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
					TotalCount int `json:"totalCount"`
					PageInfo   struct {
						HasNextPage bool   `json:"hasNextPage"`
						EndCursor   string `json:"endCursor"`
					} `json:"pageInfo"`
					Nodes []gqlTimelineItemNode `json:"nodes"`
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
								BodyHTML   string `json:"bodyHTML"`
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
								State    string `json:"state"`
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
		// 若仅可选扩展字段（如缺少 read:project 导致 projectItems 报 INSUFFICIENT_SCOPES）返回局部错误，
		// 保留已完整解析的 pullRequest 主体，避免因此降级多发 REST 请求。
		if resp.Repository == nil || resp.Repository.PullRequest == nil || !isIgnorablePartialGraphQLError(err) {
			return nil, err
		}
	}
	if resp.Repository == nil || resp.Repository.PullRequest == nil {
		return nil, errors.New("pull request not found in graphql response")
	}
	node := resp.Repository.PullRequest
	p.indexBodyHTML(node.Body, node.BodyHTML)
	state := strings.ToLower(node.State)
	if state == "merged" {
		state = "closed"
	}
	var author ghUser
	if node.Author != nil {
		author = ghUser{Login: node.Author.Login, AvatarURL: node.Author.AvatarURL, Status: node.Author.Status}
	}
	var assignees []ghUser
	for _, a := range node.Assignees.Nodes {
		if strings.TrimSpace(a.Login) == "" {
			continue
		}
		assignees = append(assignees, ghUser{Login: a.Login, AvatarURL: a.AvatarURL, Status: a.Status})
	}
	var milestone *ghMilestone
	if node.Milestone != nil && strings.TrimSpace(node.Milestone.Title) != "" {
		milestone = &ghMilestone{
			Number:       node.Milestone.Number,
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
		NodeID:            strings.TrimSpace(node.ID),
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
		p.indexBodyHTML(c.Body, c.BodyHTML)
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
			p.indexBodyHTML(c.Body, c.BodyHTML)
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
			ru = ghUser{Login: r.Author.Login, AvatarURL: r.Author.AvatarURL, Status: r.Author.Status}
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
			ru = ghUser{Login: r.Author.Login, AvatarURL: r.Author.AvatarURL, Status: r.Author.Status}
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
			reqItem.AsCodeOwner = rr.AsCodeOwner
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

	allTimelineNodes := append([]gqlTimelineItemNode(nil), node.TimelineItems.Nodes...)
	hasNextTimelinePage := node.TimelineItems.PageInfo.HasNextPage
	nextTimelineCursor := strings.TrimSpace(node.TimelineItems.PageInfo.EndCursor)
	timelinePageFailed := false
	timelineHasMore := false
	timelineCursorOut := ""
	if lazyTimeline {
		// 首屏懒分页模式：仅返回首轮 100 条动态并透出游标，避免长讨论在服务端串行翻页拖慢首屏响应。
		if hasNextTimelinePage && nextTimelineCursor != "" {
			timelineHasMore = true
			timelineCursorOut = nextTimelineCursor
		}
	} else {
		for page := 1; hasNextTimelinePage && nextTimelineCursor != "" && page < maxTimelinePages; page++ {
			moreNodes, moreHasNext, moreCursor, pageErr := p.fetchPRTimelinePageGraphQL(ctx, gql, owner, repo, number, nextTimelineCursor)
			if pageErr != nil {
				timelinePageFailed = true
				break
			}
			allTimelineNodes = append(allTimelineNodes, moreNodes...)
			hasNextTimelinePage = moreHasNext
			nextTimelineCursor = strings.TrimSpace(moreCursor)
		}
	}

	for _, tn := range allTimelineNodes {
		p.indexBodyHTML(tn.Body, tn.BodyHTML)
	}
	timelineItems := parseGraphQLTimelineItems(allTimelineNodes, ghHost, owner, repo, loc)
	rawShown := len(allTimelineNodes)
	rawTotal := max(node.TimelineItems.TotalCount, rawShown)
	// 仅在非懒分页且超过服务端多页上限（hasNextPage 仍为 true）时才标记截断，
	// 懒分页模式下由 `TimelineHasMore` 提示前端滚动续拉，不误报截断横幅。
	timelineTruncated := !lazyTimeline && hasNextTimelinePage
	if rawShown == 0 && node.TimelineItems.TotalCount == 0 && len(issueComments) > 0 {
		timelineItems = issueCommentsToRawTimeline(issueComments)
		rawShown = len(issueComments)
		rawTotal = len(issueComments)
		timelineTruncated = false
		timelineHasMore = false
		timelineCursorOut = ""
	}

	var checks []ghCheckRun
	rollupState := ""
	for _, cn := range node.Commits.Nodes {
		if cn.Commit.StatusCheckRollup == nil {
			continue
		}
		if st := strings.ToUpper(strings.TrimSpace(cn.Commit.StatusCheckRollup.State)); st != "" {
			rollupState = st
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

	var changedPaths []string
	for _, f := range node.Files.Nodes {
		if fp := strings.TrimSpace(f.Path); fp != "" {
			changedPaths = append(changedPaths, fp)
		}
	}
	// 遵循 GitHub CODEOWNERS 优先级：.github/CODEOWNERS > CODEOWNERS > docs/CODEOWNERS；
	// 只要高优先级文件作为 Blob 存在（哪怕为空或纯注释），立即锁定不再穿透低优先级文件。
	codeOwnersRaw := ""
	switch {
	case resp.Repository.CodeownersGithub != nil && (resp.Repository.CodeownersGithub.Typename == "Blob" || strings.TrimSpace(resp.Repository.CodeownersGithub.Text) != ""):
		codeOwnersRaw = resp.Repository.CodeownersGithub.Text
	case resp.Repository.CodeownersRoot != nil && (resp.Repository.CodeownersRoot.Typename == "Blob" || strings.TrimSpace(resp.Repository.CodeownersRoot.Text) != ""):
		codeOwnersRaw = resp.Repository.CodeownersRoot.Text
	case resp.Repository.CodeownersDocs != nil && (resp.Repository.CodeownersDocs.Typename == "Blob" || strings.TrimSpace(resp.Repository.CodeownersDocs.Text) != ""):
		codeOwnersRaw = resp.Repository.CodeownersDocs.Text
	}

	var linkedIssues []ghLinkedIssueRef
	defaultSlug := owner + "/" + repo
	for _, ci := range node.ClosingIssuesReferences.Nodes {
		if ci.Number <= 0 {
			continue
		}
		issueRepo := defaultSlug
		if ci.Repository != nil && strings.TrimSpace(ci.Repository.NameWithOwner) != "" {
			issueRepo = strings.TrimSpace(ci.Repository.NameWithOwner)
		}
		linkedIssues = append(linkedIssues, ghLinkedIssueRef{
			Repo:        issueRepo,
			Number:      ci.Number,
			Title:       strings.TrimSpace(ci.Title),
			State:       strings.ToLower(strings.TrimSpace(ci.State)),
			StateReason: strings.ToLower(strings.TrimSpace(ci.StateReason)),
			URL:         safeWebHTTPURL(ci.URL),
			OpenViewID:  formatIssueViewID(issueRepo, ci.Number),
		})
	}

	var projectItems []ghProjectV2Item
	for _, pi := range node.ProjectItems.Nodes {
		if pi.Project == nil || strings.TrimSpace(pi.Project.Title) == "" {
			continue
		}
		statusVal := ""
		if pi.FieldValueByName != nil {
			statusVal = strings.TrimSpace(pi.FieldValueByName.Name)
		}
		projectItems = append(projectItems, ghProjectV2Item{
			ID:           strings.TrimSpace(pi.ID),
			ProjectID:    strings.TrimSpace(pi.Project.ID),
			ProjectTitle: strings.TrimSpace(pi.Project.Title),
			ProjectURL:   safeWebHTTPURL(pi.Project.URL),
			Status:       statusVal,
			Number:       pi.Project.Number,
		})
	}

	var deployments []ghDeploymentItem
	seenEnv := make(map[string]bool)
	for _, dep := range resp.Repository.Deployments.Nodes {
		envName := strings.TrimSpace(dep.Environment)
		if envName == "" {
			continue
		}
		// 跨 Fork PR 严禁按裸分支名（如 fork:main）回退匹配上游主仓同名分支部署；仅允许精确命中 headRefOid。
		matchesHead := (node.HeadRefOid != "" && strings.EqualFold(strings.TrimSpace(dep.CommitOID), strings.TrimSpace(node.HeadRefOid))) ||
			(!node.IsCrossRepository && dep.Ref != nil && node.HeadRefName != "" && strings.EqualFold(strings.TrimSpace(dep.Ref.Name), strings.TrimSpace(node.HeadRefName)))
		if !matchesHead {
			continue
		}
		envKey := strings.ToLower(envName)
		if seenEnv[envKey] {
			continue
		}
		seenEnv[envKey] = true
		depState := strings.ToLower(strings.TrimSpace(dep.State))
		depDesc := strings.TrimSpace(dep.Description)
		depUpdated := strings.TrimSpace(dep.UpdatedAt)
		depTargetURL := ""
		if dep.LatestStatus != nil {
			if st := strings.ToLower(strings.TrimSpace(dep.LatestStatus.State)); st != "" {
				depState = st
			}
			depDesc = firstNonEmpty(strings.TrimSpace(dep.LatestStatus.Description), depDesc)
			depUpdated = firstNonEmpty(strings.TrimSpace(dep.LatestStatus.UpdatedAt), depUpdated)
			depTargetURL = safeWebHTTPURL(firstNonEmpty(dep.LatestStatus.EnvironmentURL, dep.LatestStatus.LogURL))
		}
		creator := ""
		if dep.Creator != nil {
			creator = strings.TrimSpace(dep.Creator.Login)
		}
		ts, tsOK := parseRFC3339Time(depUpdated)
		deployments = append(deployments, ghDeploymentItem{
			Environment: envName,
			State:       depState,
			Description: depDesc,
			UpdatedAt:   formatTimelineDisplayTime(depUpdated, ts, tsOK),
			TargetURL:   depTargetURL,
			Creator:     creator,
		})
	}

	autoMergeMethod := ""
	if node.AutoMergeRequest != nil {
		autoMergeMethod = strings.ToLower(strings.TrimSpace(node.AutoMergeRequest.MergeMethod))
	}
	headRepoSlug := ""
	if node.HeadRepository != nil {
		headRepoSlug = strings.TrimSpace(node.HeadRepository.NameWithOwner)
	}
	totalThreads := len(node.ReviewThreads.Nodes)
	resolvedThreads := 0
	unresolvedThreads := 0
	for _, th := range node.ReviewThreads.Nodes {
		if th.IsResolved {
			resolvedThreads++
		} else {
			unresolvedThreads++
		}
	}
	requiredApprovals := 0
	if node.BaseRef != nil && node.BaseRef.BranchProtectionRule != nil {
		bpr := node.BaseRef.BranchProtectionRule
		if bpr.RequiredApprovingReviewCount > 0 {
			requiredApprovals = bpr.RequiredApprovingReviewCount
		} else if bpr.RequiresApprovingReviews {
			requiredApprovals = 1
		}
	}
	lifecycle := &ghPRLifecycleInfo{
		NodeID:                strings.TrimSpace(node.ID),
		IsDraft:               node.IsDraft,
		IsCrossRepository:     node.IsCrossRepository,
		HeadRepo:              headRepoSlug,
		Mergeable:             strings.ToUpper(strings.TrimSpace(node.Mergeable)),
		MergeStateStatus:      strings.ToUpper(strings.TrimSpace(node.MergeStateStatus)),
		ViewerCanMergeAsAdmin: node.ViewerCanMergeAsAdmin,
		ViewerCanUpdateBranch: node.ViewerCanUpdateBranch,
		ViewerCanUpdate:       node.ViewerCanUpdate,
		ViewerCanClose:        node.ViewerCanClose,
		ViewerCanReopen:       node.ViewerCanReopen,
		CanBeRebased:          node.CanBeRebased,
		DeleteBranchOnMerge:   resp.Repository.DeleteBranchOnMerge,
		RepoArchived:          resp.Repository.IsArchived,
		AutoMergeMethod:       autoMergeMethod,
		TotalThreadCount:      totalThreads,
		ResolvedThreadCount:   resolvedThreads,
		UnresolvedThreadCount: unresolvedThreads,
		RequiredApprovals:     requiredApprovals,
		HeadRef:               strings.TrimSpace(node.HeadRefName),
		BaseRef:               strings.TrimSpace(node.BaseRefName),
	}
	if resp.Repository.IsArchived {
		lifecycle.ViewerCanMerge = boolPtr(false)
		lifecycle.ViewerCanMergeAsAdmin = boolPtr(false)
		lifecycle.ViewerCanUpdateBranch = boolPtr(false)
		lifecycle.ViewerCanUpdate = boolPtr(false)
		lifecycle.ViewerCanClose = boolPtr(false)
		lifecycle.ViewerCanReopen = boolPtr(false)
	} else if perm := strings.ToUpper(strings.TrimSpace(resp.Repository.ViewerPermission)); perm != "" {
		lifecycle.ViewerPermission = perm
		hasWrite := perm == "ADMIN" || perm == "MAINTAIN" || perm == "WRITE"
		canAdmin := node.ViewerCanMergeAsAdmin != nil && *node.ViewerCanMergeAsAdmin
		lifecycle.ViewerCanMerge = boolPtr(hasWrite || canAdmin)
	} else if node.ViewerCanMergeAsAdmin != nil && *node.ViewerCanMergeAsAdmin {
		lifecycle.ViewerCanMerge = boolPtr(true)
	}
	if methods := buildAllowedMergeMethods(
		resp.Repository.SquashMergeAllowed,
		resp.Repository.MergeCommitAllowed,
		resp.Repository.RebaseMergeAllowed,
	); methods != nil {
		lifecycle.AllowedMergeMethods = methods
	}
	applyChecksSummaryToLifecycle(lifecycle, checks, rollupState)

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
		TimelineHasMore:       timelineHasMore,
		TimelineNextCursor:    timelineCursorOut,
		Lifecycle:             lifecycle,
		Projects:              projectItems,
		LinkedIssues:          linkedIssues,
		Deployments:           deployments,
		ChangedPaths:          changedPaths,
		CodeOwnersRaw:         codeOwnersRaw,
		ViaGraphQL:            true,
		Partial:               timelinePageFailed,
	}, nil
}

// prTimelineContinuationGraphQLQuery 复用与主 bundle 查询相同的 timelineItems 节点选择集，按游标续拉全部历史时间线。
var prTimelineContinuationGraphQLQuery = buildPRTimelineContinuationGraphQLQuery()

func buildPRTimelineContinuationGraphQLQuery() string {
	const marker = "timelineItems(first: 100,"
	const endMarker = "\n      reviewThreads("
	startIdx := strings.Index(prOverviewGraphQLQuery, marker)
	endIdx := strings.Index(prOverviewGraphQLQuery, endMarker)
	if startIdx < 0 || endIdx <= startIdx {
		return ""
	}
	block := strings.Replace(prOverviewGraphQLQuery[startIdx:endIdx], "timelineItems(first: 100,", "timelineItems(first: 100, after: $cursor,", 1)
	return "query($owner: String!, $repo: String!, $number: Int!, $cursor: String!) {\n  repository(owner: $owner, name: $repo) {\n    pullRequest(number: $number) {\n      " + block + "\n    }\n  }\n}"
}

func (p *Plugin) fetchPRTimelinePageGraphQL(
	ctx context.Context,
	gqlClient *api.GraphQLClient,
	owner, repo string,
	number int,
	cursor string,
) ([]gqlTimelineItemNode, bool, string, error) {
	if gqlClient == nil || prTimelineContinuationGraphQLQuery == "" || strings.TrimSpace(cursor) == "" {
		return nil, false, "", nil
	}
	var resp struct {
		Repository *struct {
			PullRequest *struct {
				TimelineItems struct {
					PageInfo struct {
						HasNextPage bool   `json:"hasNextPage"`
						EndCursor   string `json:"endCursor"`
					} `json:"pageInfo"`
					Nodes []gqlTimelineItemNode `json:"nodes"`
				} `json:"timelineItems"`
			} `json:"pullRequest"`
		} `json:"repository"`
	}
	vars := map[string]any{
		"owner":  owner,
		"repo":   repo,
		"number": number,
		"cursor": cursor,
	}
	if err := gqlClient.DoWithContext(ctx, prTimelineContinuationGraphQLQuery, vars, &resp); err != nil {
		// 续页中若仅单条跨私有仓 CrossReferencedEvent 节点受限，而本页 timelineItems.nodes 仍有有效数据，保留本页节点继续翻页。
		if resp.Repository == nil || resp.Repository.PullRequest == nil || len(resp.Repository.PullRequest.TimelineItems.Nodes) == 0 {
			return nil, false, "", err
		}
	}
	if resp.Repository == nil || resp.Repository.PullRequest == nil {
		return nil, false, "", nil
	}
	ti := resp.Repository.PullRequest.TimelineItems
	return ti.Nodes, ti.PageInfo.HasNextPage, ti.PageInfo.EndCursor, nil
}

func (p *Plugin) fetchPullRequest(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghPullRequest, error) {
	var pr ghPullRequest
	if err := p.githubGetPathWithAccept(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d", number), nil), "application/vnd.github.full+json", &pr); err != nil {
		return nil, err
	}
	p.indexBodyHTML(pr.Body, pr.BodyHTML)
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
	client, _, err := p.newRESTClient(ctx, host, "application/vnd.github.v3.diff", 15000)
	if err != nil {
		return "", err
	}
	resp, err := client.RequestWithContext(ctx, http.MethodGet, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d", number), nil), nil)
	if err != nil {
		return "", wrapGitHubClientError(loc, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024+1))
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (p *Plugin) fetchCommitRawDiff(ctx context.Context, host *pluginsdk.HostClient, owner, repo, sha string) (string, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	client, _, err := p.newRESTClient(ctx, host, "application/vnd.github.v3.diff", 15000)
	if err != nil {
		return "", err
	}
	resp, err := client.RequestWithContext(ctx, http.MethodGet, buildRepoPath(owner, repo, "/commits/"+url.PathEscape(sha), nil), nil)
	if err != nil {
		return "", wrapGitHubClientError(loc, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024+1))
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (p *Plugin) fetchPullRequestCommits(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number, limit int) ([]ghCommitDetail, error) {
	const (
		defaultMaxCommits = 250
		maxPerPage        = 100
		maxPages          = 3
	)
	targetLimit := limit
	if targetLimit <= 0 || targetLimit > defaultMaxCommits {
		targetLimit = defaultMaxCommits
	}
	var all []ghCommitDetail
	for page := 1; page <= maxPages; page++ {
		remaining := targetLimit - len(all)
		if remaining <= 0 {
			break
		}
		perPage := maxPerPage
		if remaining < perPage {
			perPage = remaining
		}
		q := url.Values{}
		q.Set("per_page", strconv.Itoa(perPage))
		q.Set("page", strconv.Itoa(page))
		var batch []ghCommitDetail
		if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/commits", number), q), &batch); err != nil {
			if page == 1 {
				return nil, err
			}
			break
		}
		all = append(all, batch...)
		if len(batch) < perPage || len(all) >= targetLimit {
			break
		}
	}
	return all, nil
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
		if err := p.githubGetPathWithAccept(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/comments", number), q), "application/vnd.github.full+json", &batch); err != nil {
			return nil, err
		}
		for _, rc := range batch {
			p.indexBodyHTML(rc.Body, rc.BodyHTML)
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
	if err := p.githubGetPathWithAccept(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/issues/%d/comments", number), q), "application/vnd.github.full+json", &comments); err != nil {
		return nil, err
	}
	for _, c := range comments {
		p.indexBodyHTML(c.Body, c.BodyHTML)
	}
	return comments, nil
}

func (p *Plugin) fetchPullRequestReviews(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) ([]ghPullRequestReview, error) {
	q := url.Values{}
	q.Set("per_page", "100")
	var reviews []ghPullRequestReview
	if err := p.githubGetPathWithAccept(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/reviews", number), q), "application/vnd.github.full+json", &reviews); err != nil {
		return nil, err
	}
	for _, rv := range reviews {
		p.indexBodyHTML(rv.Body, rv.BodyHTML)
	}
	return reviews, nil
}

func (p *Plugin) fetchIssueTimelinePage(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number, page int) ([]json.RawMessage, http.Header, error) {
	loc := pluginsdk.LocaleFromContext(ctx)
	client, tr, err := p.newRESTClient(ctx, host, "application/vnd.github.full+json", 8000)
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

// fetchIssueTimelineSinglePage 按需拉取 REST 时间线的指定单页（1-indexed），供首屏懒加载与滚动续页复用。
func (p *Plugin) fetchIssueTimelineSinglePage(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number, page int) (*ghTimelineResult, error) {
	if page < 1 {
		page = 1
	}
	rawEvents, hdr, err := p.fetchIssueTimelinePage(ctx, host, owner, repo, number, page)
	if err != nil {
		return nil, err
	}
	lastPage := parseLinkHeaderLastPage(hdr.Get("Link"))
	hasMore := false
	nextPage := 0
	if lastPage > page {
		hasMore = true
		nextPage = page + 1
	} else if lastPage == 0 && len(rawEvents) >= timelineRESTPerPage {
		// 若 Link 头缺失但返回满页，保守允许前端探测下一页。
		hasMore = true
		nextPage = page + 1
	}

	ghHost := p.resolveGitHubHost(ctx, host)
	loc := pluginsdk.LocaleFromContext(ctx)
	for _, rawEv := range rawEvents {
		var htmlHolder struct {
			Body     string `json:"body"`
			BodyHTML string `json:"body_html"`
		}
		if json.Unmarshal(rawEv, &htmlHolder) == nil && htmlHolder.BodyHTML != "" {
			p.indexBodyHTML(htmlHolder.Body, htmlHolder.BodyHTML)
		}
	}
	items, comments := parseRESTTimelineEvents(rawEvents, ghHost, owner, repo, loc)
	totalCount := len(rawEvents)
	if lastPage > page {
		perPageEst := max(len(rawEvents), timelineRESTPerPage)
		totalCount = max(totalCount, lastPage*perPageEst)
	}
	return &ghTimelineResult{
		Items:         items,
		IssueComments: comments,
		TotalCount:    totalCount,
		RawShownCount: len(rawEvents),
		Truncated:     false,
		HasMore:       hasMore,
		NextPage:      nextPage,
	}, nil
}

// fetchIssueTimelineFirstPage 仅拉取第 1 页 REST 时间线并透出后续页码，避免超长 Issue/PR 首屏等待多页并发拉完。
func (p *Plugin) fetchIssueTimelineFirstPage(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghTimelineResult, error) {
	return p.fetchIssueTimelineSinglePage(ctx, host, owner, repo, number, 1)
}

// fetchIssueTimeline 拉取 PR / Issue 完整 REST 时间线（按需并行续拉全部页，最高 10 页 / 1000 条），
// 完整保留从首条动态到最新动态的全部历史记录，无需再跳转 GitHub 网页版查看。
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
	if lastPage <= 1 {
		window = page1
		totalCount = len(page1)
		truncated = false
	} else {
		fetchLimit := min(lastPage, maxTimelinePages)
		extraPages := make([][]json.RawMessage, fetchLimit-1)
		extraErrs := make([]error, fetchLimit-1)
		sem := make(chan struct{}, 4)
		var wg sync.WaitGroup
		for pg := 2; pg <= fetchLimit; pg++ {
			wg.Add(1)
			go func(pageNum int) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				raw, _, pErr := p.fetchIssueTimelinePage(ctx, host, owner, repo, number, pageNum)
				extraPages[pageNum-2] = raw
				extraErrs[pageNum-2] = pErr
			}(pg)
		}
		wg.Wait()

		totalLen := len(page1)
		for i, pErr := range extraErrs {
			if pErr != nil {
				return nil, pErr
			}
			totalLen += len(extraPages[i])
		}
		combined := make([]json.RawMessage, 0, totalLen)
		combined = append(combined, page1...)
		for _, ep := range extraPages {
			combined = append(combined, ep...)
		}
		window = combined
		if lastPage > maxTimelinePages {
			perPageEst := max(len(page1), timelineRESTPerPage)
			totalCount = max(totalLen, lastPage*perPageEst)
			truncated = true
		} else {
			totalCount = len(combined)
			truncated = false
		}
	}

	ghHost := p.resolveGitHubHost(ctx, host)
	loc := pluginsdk.LocaleFromContext(ctx)
	for _, rawEv := range window {
		var htmlHolder struct {
			Body     string `json:"body"`
			BodyHTML string `json:"body_html"`
		}
		if json.Unmarshal(rawEv, &htmlHolder) == nil && htmlHolder.BodyHTML != "" {
			p.indexBodyHTML(htmlHolder.Body, htmlHolder.BodyHTML)
		}
	}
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
	if err := p.githubGetPathWithAccept(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/issues/%d", number), nil), "application/vnd.github.full+json", &issue); err != nil {
		return nil, err
	}
	p.indexBodyHTML(issue.Body, issue.BodyHTML)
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

// fetchRepositoryMetaBestEffort 轻量读取仓库合并配置与当前用户权限（走 httpCache 30s + ETag 304，失败静默返回 nil）。
func (p *Plugin) fetchRepositoryMetaBestEffort(ctx context.Context, host *pluginsdk.HostClient, owner, repo string) *ghRepoMeta {
	var meta ghRepoMeta
	if err := p.githubGetPath(withoutHTTPProbeTracker(ctx), host, buildRepoPath(owner, repo, "", nil), &meta); err != nil {
		return nil
	}
	if meta.Archived == nil &&
		meta.Permissions == nil &&
		meta.AllowMergeCommit == nil &&
		meta.AllowSquashMerge == nil &&
		meta.AllowRebaseMerge == nil &&
		meta.DeleteBranchOnMerge == nil {
		return nil
	}
	return &meta
}

func buildAllowedMergeMethods(squashAllowed, mergeAllowed, rebaseAllowed *bool) *[]string {
	if squashAllowed == nil && mergeAllowed == nil && rebaseAllowed == nil {
		return nil
	}
	methods := make([]string, 0, 3)
	if squashAllowed != nil && *squashAllowed {
		methods = append(methods, "squash")
	}
	if mergeAllowed != nil && *mergeAllowed {
		methods = append(methods, "merge")
	}
	if rebaseAllowed != nil && *rebaseAllowed {
		methods = append(methods, "rebase")
	}
	return &methods
}

func applyRepoMetaToLifecycle(lifecycle *ghPRLifecycleInfo, meta *ghRepoMeta, viewerLogin, authorLogin string, isPR bool) {
	if lifecycle == nil || meta == nil {
		return
	}
	if meta.Archived != nil && *meta.Archived {
		lifecycle.RepoArchived = true
		lifecycle.ViewerCanUpdate = boolPtr(false)
		lifecycle.ViewerCanClose = boolPtr(false)
		lifecycle.ViewerCanReopen = boolPtr(false)
		if isPR {
			lifecycle.ViewerCanMerge = boolPtr(false)
			lifecycle.ViewerCanMergeAsAdmin = boolPtr(false)
			lifecycle.ViewerCanUpdateBranch = boolPtr(false)
		}
		return
	}
	if meta.Permissions != nil {
		perms := meta.Permissions
		perm := "READ"
		switch {
		case perms.Admin:
			perm = "ADMIN"
		case perms.Maintain:
			perm = "MAINTAIN"
		case perms.Push:
			perm = "WRITE"
		case perms.Triage:
			perm = "TRIAGE"
		}
		lifecycle.ViewerPermission = perm
		hasWrite := perms.Admin || perms.Maintain || perms.Push
		hasTriage := hasWrite || perms.Triage
		isAuthor := strings.TrimSpace(viewerLogin) != "" &&
			strings.TrimSpace(authorLogin) != "" &&
			strings.EqualFold(strings.TrimSpace(viewerLogin), strings.TrimSpace(authorLogin))
		lifecycle.ViewerCanUpdate = boolPtr(hasWrite || isAuthor)
		lifecycle.ViewerCanClose = boolPtr(hasTriage || isAuthor)
		lifecycle.ViewerCanReopen = boolPtr(hasTriage || isAuthor)
		if isPR {
			lifecycle.ViewerCanMerge = boolPtr(hasWrite)
			lifecycle.ViewerCanMergeAsAdmin = boolPtr(perms.Admin)
		}
	}
	if isPR {
		if methods := buildAllowedMergeMethods(meta.AllowSquashMerge, meta.AllowMergeCommit, meta.AllowRebaseMerge); methods != nil {
			lifecycle.AllowedMergeMethods = methods
		}
		if meta.DeleteBranchOnMerge != nil {
			lifecycle.DeleteBranchOnMerge = meta.DeleteBranchOnMerge
		}
	}
}

func applyChecksSummaryToLifecycle(lifecycle *ghPRLifecycleInfo, checks []ghCheckRun, rollupState string) {
	if lifecycle == nil {
		return
	}
	normRollup := strings.ToUpper(strings.TrimSpace(rollupState))
	total := len(checks)
	failed, pending, waiting, skipped := 0, 0, 0, 0
	for _, c := range checks {
		st := strings.ToLower(strings.TrimSpace(c.Status))
		concl := strings.ToLower(strings.TrimSpace(c.Conclusion))
		if st == "waiting" || concl == "action_required" {
			waiting++
			continue
		}
		if st != "" && st != "completed" {
			pending++
			continue
		}
		switch concl {
		case "failure", "timed_out", "cancelled", "error", "startup_failure", "stale":
			failed++
		case "pending", "expected":
			pending++
		case "skipped", "neutral":
			skipped++
		}
	}
	if normRollup == "" && total > 0 {
		switch {
		case failed > 0:
			normRollup = "FAILURE"
		case waiting > 0 || pending > 0:
			normRollup = "PENDING"
		default:
			normRollup = "SUCCESS"
		}
	}
	lifecycle.CheckRollupState = normRollup
	lifecycle.ChecksTotalCount = total
	lifecycle.ChecksPassedCount = max(0, total-failed-pending-waiting-skipped)
	lifecycle.ChecksSkippedCount = skipped
	lifecycle.ChecksFailedCount = failed
	lifecycle.ChecksPendingCount = pending
	lifecycle.ChecksWaitingCount = waiting
}

const userHovercardGraphQLQuery = `
query UserHovercard($login: String!) {
  user(login: $login) {
    login
    name
    avatarUrl
    bio
    company
    location
    url
    repositories(privacy: PUBLIC) { totalCount }
    followers { totalCount }
    status {
      emoji
      message
      indicatesLimitedAvailability
    }
  }
}
`

const entityHovercardGraphQLQuery = `
query EntityHovercard($owner: String!, $repo: String!, $number: Int!) {
  repository(owner: $owner, name: $repo) {
    issueOrPullRequest(number: $number) {
      __typename
      ... on Issue {
        number
        title
        state
        stateReason
        body
        url
        createdAt
        updatedAt
        author { login avatarUrl }
        labels(first: 6) { nodes { name color } }
      }
      ... on PullRequest {
        number
        title
        state
        isDraft
        merged
        body
        url
        createdAt
        updatedAt
        additions
        deletions
        author { login avatarUrl }
        labels(first: 6) { nodes { name color } }
      }
    }
  }
}
`

func (p *Plugin) fetchUserHovercardGraphQL(ctx context.Context, host *pluginsdk.HostClient, login string) (*ghUserHovercardPayload, bool) {
	gql, err := p.newGraphQLClient(ctx, host)
	if err != nil {
		return nil, false
	}
	var resp struct {
		User *struct {
			Login        string        `json:"login"`
			Name         string        `json:"name"`
			AvatarURL    string        `json:"avatarUrl"`
			Bio          string        `json:"bio"`
			Company      string        `json:"company"`
			Location     string        `json:"location"`
			URL          string        `json:"url"`
			Repositories struct {
				TotalCount int `json:"totalCount"`
			} `json:"repositories"`
			Followers struct {
				TotalCount int `json:"totalCount"`
			} `json:"followers"`
			Status *ghUserStatus `json:"status"`
		} `json:"user"`
	}
	if err := gql.DoWithContext(ctx, userHovercardGraphQLQuery, map[string]any{"login": login}, &resp); err != nil || resp.User == nil || strings.TrimSpace(resp.User.Login) == "" {
		return nil, false
	}
	u := resp.User
	out := &ghUserHovercardPayload{
		Login:       strings.TrimSpace(u.Login),
		Name:        strings.TrimSpace(u.Name),
		AvatarURL:   strings.TrimSpace(u.AvatarURL),
		Bio:         strings.TrimSpace(u.Bio),
		Company:     strings.TrimSpace(u.Company),
		Location:    strings.TrimSpace(u.Location),
		PublicRepos: u.Repositories.TotalCount,
		Followers:   u.Followers.TotalCount,
		WebURL:      strings.TrimSpace(u.URL),
	}
	if u.Status != nil {
		out.StatusBusy = u.Status.IndicatesLimitedAvailability
		out.StatusEmoji = strings.TrimSpace(u.Status.Emoji)
		out.StatusMessage = strings.TrimSpace(u.Status.Message)
	}
	return out, true
}

func (p *Plugin) fetchEntityHovercardGraphQL(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, number int) (*ghEntityHovercardPayload, bool) {
	gql, err := p.newGraphQLClient(ctx, host)
	if err != nil {
		return nil, false
	}
	var resp struct {
		Repository *struct {
			IssueOrPullRequest *struct {
				Typename    string `json:"__typename"`
				Number      int    `json:"number"`
				Title       string `json:"title"`
				State       string `json:"state"`
				StateReason string `json:"stateReason"`
				IsDraft     bool   `json:"isDraft"`
				Merged      bool   `json:"merged"`
				Body        string `json:"body"`
				URL         string `json:"url"`
				CreatedAt   string `json:"createdAt"`
				UpdatedAt   string `json:"updatedAt"`
				Additions   int    `json:"additions"`
				Deletions   int    `json:"deletions"`
				Author      *struct {
					Login     string `json:"login"`
					AvatarURL string `json:"avatarUrl"`
				} `json:"author"`
				Labels struct {
					Nodes []ghLabel `json:"nodes"`
				} `json:"labels"`
			} `json:"issueOrPullRequest"`
		} `json:"repository"`
	}
	vars := map[string]any{"owner": target.Owner, "repo": target.Repo, "number": number}
	if err := gql.DoWithContext(ctx, entityHovercardGraphQLQuery, vars, &resp); err != nil || resp.Repository == nil || resp.Repository.IssueOrPullRequest == nil {
		return nil, false
	}
	item := resp.Repository.IssueOrPullRequest
	slug := target.Slug()
	authorLogin := ""
	authorAvatar := ""
	if item.Author != nil {
		authorLogin = strings.TrimSpace(item.Author.Login)
		authorAvatar = strings.TrimSpace(item.Author.AvatarURL)
	}
	if strings.EqualFold(item.Typename, "PullRequest") {
		pr := &ghPullRequest{
			Number: item.Number,
			State:  strings.ToLower(strings.TrimSpace(item.State)),
			Draft:  item.IsDraft,
			Merged: item.Merged,
		}
		return &ghEntityHovercardPayload{
			EntityKind:   "pr",
			Repo:         slug,
			Number:       item.Number,
			Title:        strings.TrimSpace(item.Title),
			State:        prDisplayState(pr),
			StateLabel:   prLocalizedStateLabel(loc, pr),
			Author:       authorLogin,
			AuthorAvatar: authorAvatar,
			CreatedAt:    canonicalISO8601(firstNonEmpty(item.CreatedAt, item.UpdatedAt)),
			BodyExcerpt:  makePlainBodyExcerpt(item.Body, 160),
			Additions:    item.Additions,
			Deletions:    item.Deletions,
			Labels:       buildLabelSliceItems(item.Labels.Nodes),
			WebURL:       firstNonEmpty(strings.TrimSpace(item.URL), fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, item.Number)),
			OpenViewID:   formatPRViewID(slug, item.Number),
		}, true
	}
	stateKey := "open"
	stateLabel := t(loc, "view.state_open", nil)
	if strings.EqualFold(item.State, "CLOSED") {
		stateKey = "closed"
		stateLabel = t(loc, "view.state_closed", nil)
	}
	return &ghEntityHovercardPayload{
		EntityKind:   "issue",
		Repo:         slug,
		Number:       item.Number,
		Title:        strings.TrimSpace(item.Title),
		State:        stateKey,
		StateLabel:   stateLabel,
		StateReason:  strings.ToLower(strings.TrimSpace(item.StateReason)),
		Author:       authorLogin,
		AuthorAvatar: authorAvatar,
		CreatedAt:    canonicalISO8601(firstNonEmpty(item.CreatedAt, item.UpdatedAt)),
		BodyExcerpt:  makePlainBodyExcerpt(item.Body, 160),
		Labels:       buildLabelSliceItems(item.Labels.Nodes),
		WebURL:       firstNonEmpty(strings.TrimSpace(item.URL), fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, item.Number)),
		OpenViewID:   formatIssueViewID(slug, item.Number),
	}, true
}

// extractGraphQLErrorPaths 将 go-gh 的 GraphQLError 边界收敛在 client.go 内，
// 供同包元数据降级逻辑判断局部字段错误路径而不扩散第三方 pkg/api 依赖（plugins/import_boundary_test.go）。
func extractGraphQLErrorPaths(err error) ([][]any, bool) {
	var gqlErr *api.GraphQLError
	if !errors.As(err, &gqlErr) || len(gqlErr.Errors) == 0 {
		return nil, false
	}
	paths := make([][]any, 0, len(gqlErr.Errors))
	for _, item := range gqlErr.Errors {
		paths = append(paths, item.Path)
	}
	return paths, true
}
