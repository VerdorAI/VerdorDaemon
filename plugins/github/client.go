package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// GitHub REST 数据模型与客户端方法
// ==============================

const (
	githubAPIBase     = "https://api.github.com"
	githubUserAgent   = "VerdorDaemon-BuiltinGitHub/" + PluginVersion
	httpCacheSoftTTL  = 30 * time.Second
	maxCachedEntries  = 128
	settingDefaultKey = "default_repo"
)

type ghUser struct {
	Login     string `json:"login"`
	AvatarURL string `json:"avatar_url"`
}

type ghLabel struct {
	Name  string `json:"name"`
	Color string `json:"color"`
}

type ghBranchRef struct {
	Ref string `json:"ref"`
	SHA string `json:"sha"`
}

type ghPullRequest struct {
	Number    int         `json:"number"`
	Title     string      `json:"title"`
	Body      string      `json:"body"`
	State     string      `json:"state"`
	Draft     bool        `json:"draft"`
	Merged    bool        `json:"merged"`
	MergedAt  string      `json:"merged_at"`
	HTMLURL   string      `json:"html_url"`
	User      ghUser      `json:"user"`
	Head      ghBranchRef `json:"head"`
	Base      ghBranchRef `json:"base"`
	Additions int         `json:"additions"`
	Deletions int         `json:"deletions"`
	Comments  int         `json:"comments"`
	Labels    []ghLabel   `json:"labels"`
	UpdatedAt string      `json:"updated_at"`
}

type ghIssue struct {
	Number      int       `json:"number"`
	Title       string    `json:"title"`
	Body        string    `json:"body"`
	State       string    `json:"state"`
	HTMLURL     string    `json:"html_url"`
	User        ghUser    `json:"user"`
	Labels      []ghLabel `json:"labels"`
	Comments    int       `json:"comments"`
	UpdatedAt   string    `json:"updated_at"`
	PullRequest any       `json:"pull_request,omitempty"`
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
	Author ghUser `json:"author"`
	Stats  struct {
		Additions int `json:"additions"`
		Deletions int `json:"deletions"`
	} `json:"stats"`
}

type githubAPIError struct {
	StatusCode int
	Message    string
	RateLimit  string
	ResetUnix  string
}

func (e *githubAPIError) Error() string {
	if e.StatusCode == http.StatusUnauthorized {
		return "GitHub 访问令牌无效或已过期，请在插件详情中重新配置访问令牌"
	}
	if e.StatusCode == http.StatusForbidden && e.RateLimit == "0" {
		return "GitHub API 请求速率已达上限；配置访问令牌可显著提升配额"
	}
	if e.StatusCode == http.StatusTooManyRequests {
		return "GitHub API 触发限流，请稍后再试"
	}
	if e.StatusCode == http.StatusNotFound {
		return "未找到目标 GitHub 资源（如为私有仓库，请先配置访问令牌）"
	}
	if strings.TrimSpace(e.Message) != "" {
		return fmt.Sprintf("GitHub API 返回 HTTP %d：%s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("GitHub API 返回 HTTP %d", e.StatusCode)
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

func (p *Plugin) githubGetJSON(ctx context.Context, host *pluginsdk.HostClient, endpoint string, out any) error {
	if host == nil {
		return errors.New("宿主回调通道不可用")
	}

	// 先读取当前调用的凭据状态并隔离缓存键，杜绝撤权或更换/清除令牌后命中旧私有仓缓存。
	tok, hasTok := p.readToken(ctx, host)
	cacheKey := tokenCacheFingerprint(tok, hasTok) + "|" + endpoint

	var (
		cached    cachedHTTPResponse
		hasCached bool
	)
	p.mu.Lock()
	if ent, ok := p.httpCache[cacheKey]; ok {
		cached = ent
		hasCached = true
	}
	p.mu.Unlock()

	// 短时间窗口内直接命中同凭据指纹的内存缓存，减少重复渲染和悬停时的网络请求。
	if hasCached && time.Since(cached.fetchedAt) < httpCacheSoftTTL && len(cached.body) > 0 {
		return json.Unmarshal(cached.body, out)
	}

	headers := map[string]string{
		"Accept":               "application/vnd.github+json",
		"X-GitHub-Api-Version": "2022-11-28",
		"User-Agent":           githubUserAgent,
	}
	if hasTok {
		headers["Authorization"] = "Bearer " + tok
	}
	if hasCached && cached.etag != "" {
		headers["If-None-Match"] = cached.etag
	}

	resp, err := host.HttpFetch(ctx, &pluginv1.HttpFetchRequest{
		Method:    http.MethodGet,
		Url:       endpoint,
		Headers:   headers,
		TimeoutMs: 8000,
	})
	if err != nil {
		return fmt.Errorf("调用 GitHub 接口失败: %w", err)
	}
	if resp.GetErrorMessage() != "" && resp.GetStatusCode() == 0 {
		return errors.New(resp.GetErrorMessage())
	}

	code := int(resp.GetStatusCode())
	if code == http.StatusNotModified && hasCached && len(cached.body) > 0 {
		p.storeHTTPCache(cacheKey, cached.etag, cached.body)
		return json.Unmarshal(cached.body, out)
	}
	if code >= 400 {
		apiErr := parseGitHubError(code, resp.GetHeaders(), resp.GetBody())
		if code == http.StatusUnauthorized || code == http.StatusForbidden || code == http.StatusTooManyRequests {
			p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
				apiErr.Error(), map[string]string{
					"status":     strconv.Itoa(code),
					"rate_rem":   apiErr.RateLimit,
					"rate_reset": apiErr.ResetUnix,
				})
		}
		return apiErr
	}

	body := resp.GetBody()
	p.storeHTTPCache(cacheKey, resp.GetHeaders()["etag"], body)
	return json.Unmarshal(body, out)
}

func (p *Plugin) githubPostJSON(ctx context.Context, host *pluginsdk.HostClient, endpoint string, payload any, out any) error {
	if host == nil {
		return errors.New("宿主回调通道不可用")
	}
	tok, ok := p.readToken(ctx, host)
	if !ok {
		return errors.New("执行 GitHub 写操作前，请先在插件详情的凭据配置中填写 GitHub 访问令牌")
	}
	rawBody, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	headers := map[string]string{
		"Accept":               "application/vnd.github+json",
		"X-GitHub-Api-Version": "2022-11-28",
		"Authorization":        "Bearer " + tok,
		"Content-Type":         "application/json",
		"User-Agent":           githubUserAgent,
	}
	resp, err := host.HttpFetch(ctx, &pluginv1.HttpFetchRequest{
		Method:    http.MethodPost,
		Url:       endpoint,
		Headers:   headers,
		Body:      rawBody,
		TimeoutMs: 12000,
	})
	if err != nil {
		return fmt.Errorf("调用 GitHub 写接口失败: %w", err)
	}
	if resp.GetErrorMessage() != "" && resp.GetStatusCode() == 0 {
		return errors.New(resp.GetErrorMessage())
	}
	code := int(resp.GetStatusCode())
	if code >= 400 {
		return parseGitHubError(code, resp.GetHeaders(), resp.GetBody())
	}
	if out != nil && len(resp.GetBody()) > 0 {
		return json.Unmarshal(resp.GetBody(), out)
	}
	return nil
}

func (p *Plugin) storeHTTPCache(endpoint, etag string, body []byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.httpCache) >= maxCachedEntries {
		p.httpCache = make(map[string]cachedHTTPResponse)
	}
	p.httpCache[endpoint] = cachedHTTPResponse{
		etag:      strings.TrimSpace(etag),
		body:      append([]byte(nil), body...),
		fetchedAt: time.Now(),
	}
}

func (p *Plugin) invalidateHTTPCache() {
	p.mu.Lock()
	p.httpCache = make(map[string]cachedHTTPResponse)
	p.mu.Unlock()
}

func parseGitHubError(code int, headers map[string]string, body []byte) *githubAPIError {
	var parsed struct {
		Message string `json:"message"`
	}
	_ = json.Unmarshal(body, &parsed)
	return &githubAPIError{
		StatusCode: code,
		Message:    strings.TrimSpace(parsed.Message),
		RateLimit:  strings.TrimSpace(headers["x-ratelimit-remaining"]),
		ResetUnix:  strings.TrimSpace(headers["x-ratelimit-reset"]),
	}
}

func buildRepoEndpoint(owner, repo, suffix string, query url.Values) string {
	base := fmt.Sprintf("%s/repos/%s/%s%s", githubAPIBase, url.PathEscape(owner), url.PathEscape(repo), suffix)
	if len(query) > 0 {
		return base + "?" + query.Encode()
	}
	return base
}

func (p *Plugin) fetchPullRequest(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghPullRequest, error) {
	var pr ghPullRequest
	ep := buildRepoEndpoint(owner, repo, fmt.Sprintf("/pulls/%d", number), nil)
	if err := p.githubGetJSON(ctx, host, ep, &pr); err != nil {
		return nil, err
	}
	return &pr, nil
}

func (p *Plugin) fetchPullRequests(ctx context.Context, host *pluginsdk.HostClient, owner, repo, state string, limit int) ([]ghPullRequest, error) {
	if state != "open" && state != "closed" && state != "all" {
		state = "open"
	}
	if limit <= 0 || limit > 30 {
		limit = 15
	}
	q := url.Values{}
	q.Set("state", state)
	q.Set("per_page", strconv.Itoa(limit))
	q.Set("sort", "updated")
	q.Set("direction", "desc")
	var prs []ghPullRequest
	if err := p.githubGetJSON(ctx, host, buildRepoEndpoint(owner, repo, "/pulls", q), &prs); err != nil {
		return nil, err
	}
	return prs, nil
}

func (p *Plugin) fetchIssue(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) (*ghIssue, error) {
	var issue ghIssue
	ep := buildRepoEndpoint(owner, repo, fmt.Sprintf("/issues/%d", number), nil)
	if err := p.githubGetJSON(ctx, host, ep, &issue); err != nil {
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
	q := url.Values{}
	q.Set("state", state)
	q.Set("per_page", strconv.Itoa(limit))
	q.Set("sort", "updated")
	q.Set("direction", "desc")
	var raw []ghIssue
	if err := p.githubGetJSON(ctx, host, buildRepoEndpoint(owner, repo, "/issues", q), &raw); err != nil {
		return nil, err
	}
	// GitHub Issues 接口会混入 Pull Request，此处自动过滤保留纯 Issue。
	out := make([]ghIssue, 0, len(raw))
	for _, it := range raw {
		if it.PullRequest != nil {
			continue
		}
		out = append(out, it)
	}
	return out, nil
}

func (p *Plugin) fetchCheckRuns(ctx context.Context, host *pluginsdk.HostClient, owner, repo, ref string) (*ghCheckRunsResp, error) {
	var resp ghCheckRunsResp
	ep := buildRepoEndpoint(owner, repo, fmt.Sprintf("/commits/%s/check-runs", url.PathEscape(ref)), nil)
	if err := p.githubGetJSON(ctx, host, ep, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (p *Plugin) fetchCommit(ctx context.Context, host *pluginsdk.HostClient, owner, repo, sha string) (*ghCommitDetail, error) {
	var detail ghCommitDetail
	ep := buildRepoEndpoint(owner, repo, fmt.Sprintf("/commits/%s", url.PathEscape(sha)), nil)
	if err := p.githubGetJSON(ctx, host, ep, &detail); err != nil {
		return nil, err
	}
	return &detail, nil
}
