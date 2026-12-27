package config

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
	"weak"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/modelcatalog"
	"github.com/VerdorAI/VerdorDaemon/internal/netproxy"
	"github.com/VerdorAI/VerdorDaemon/internal/utility"
)

// ==============================
// 导出协议感知模型拉取与连通探测方法
// ==============================

const (
	providerProbeTimeout   = 10 * time.Second
	maxModelsResponseBytes = 8 << 20 // 8 MiB 上限
	defaultAnthropicVer    = "2023-06-01"
)

// FetchModelsResult 承载一次协议感知模型列表拉取的结构化结果。
type FetchModelsResult struct {
	OK                   bool
	SupportsModelListing bool
	StatusCode           int
	Message              string
	Models               []*corev1.ModelDefinition
}

// SetDefaultProviderProbeProxy 设置提供商连通探测与上游模型拉取默认使用的全链路网络代理中枢（ProfileApp）。
// 传入 nil 时清除默认注入并回退至标准直连探测客户端。
func SetDefaultProviderProbeProxy(proxyMgr *netproxy.Manager) {
	defaultProbeProxyMu.Lock()
	defaultProbeProxyMgr = proxyMgr
	if proxyMgr != nil {
		defaultProbeProxyClient = cachedSafeProviderHTTPClientForProxy(proxyMgr)
	} else {
		defaultProbeProxyClient = nil
	}
	defaultProbeProxyMu.Unlock()
}

// NewProviderConnectionTester 构造绑定至 proxyMgr（ProfileApp）的 [ProviderConnectionTester]；
// 当 proxyMgr 为 nil 时保持既有默认直连探测行为。
func NewProviderConnectionTester(proxyMgr *netproxy.Manager) ProviderConnectionTester {
	var client *http.Client
	if proxyMgr != nil {
		client = cachedSafeProviderHTTPClientForProxy(proxyMgr)
	}
	return func(ctx context.Context, prov contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, _ string) (string, error) {
		res, err := FetchProviderModelsFromUpstreamWithClient(ctx, "", prov, auth, nil, client)
		if err != nil {
			return "", err
		}
		if res.OK {
			return res.Message, nil
		}
		if !res.SupportsModelListing && (res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusMethodNotAllowed) {
			return fmt.Sprintf("endpoint reachable (HTTP %d, model listing unsupported)", res.StatusCode), nil
		}
		return "", fmt.Errorf("%s", res.Message)
	}
}

// FetchProviderModelsFromUpstream 按协议方言向上游端点请求可用模型列表（兼作真实鉴权校验），
// 并结合可选 modelcatalog.Catalog 自动补齐上下文窗口、推理与多模态元信息。
//
// 安全约束：
//   - Google Gemini 密钥严格经 x-goog-api-key 请求头传递，绝不写入 URL Query；
//   - HTTP 客户端禁止跨主机自动重定向，防止鉴权头被意外转发至第三方域名；
//   - 所有错误消息均剥离密钥原文。
func FetchProviderModelsFromUpstream(
	ctx context.Context,
	providerID string,
	prov contracts.ModelProviderConfig,
	auth *contracts.ModelProviderAuthConfig,
	cat *modelcatalog.Catalog,
) (*FetchModelsResult, error) {
	return FetchProviderModelsFromUpstreamWithClient(ctx, providerID, prov, auth, cat, currentDefaultProviderProbeClient())
}

// FetchProviderModelsFromUpstreamWithProxy 在 [FetchProviderModelsFromUpstream] 基础上显式经由 proxyMgr（ProfileApp）发起请求。
func FetchProviderModelsFromUpstreamWithProxy(
	ctx context.Context,
	providerID string,
	prov contracts.ModelProviderConfig,
	auth *contracts.ModelProviderAuthConfig,
	cat *modelcatalog.Catalog,
	proxyMgr *netproxy.Manager,
) (*FetchModelsResult, error) {
	var client *http.Client
	if proxyMgr != nil {
		client = cachedSafeProviderHTTPClientForProxy(proxyMgr)
	}
	return FetchProviderModelsFromUpstreamWithClient(ctx, providerID, prov, auth, cat, client)
}

// FetchProviderModelsFromUpstreamWithClient 在 [FetchProviderModelsFromUpstream] 基础上允许注入自定义 [http.Client]；
// 即使注入自定义客户端，仍会包裹跨主机重定向拦截器以防止鉴权头泄漏。
func FetchProviderModelsFromUpstreamWithClient(
	ctx context.Context,
	providerID string,
	prov contracts.ModelProviderConfig,
	auth *contracts.ModelProviderAuthConfig,
	cat *modelcatalog.Catalog,
	httpClient *http.Client,
) (*FetchModelsResult, error) {
	api := NormalizeProviderAPI(prov.API)
	endpoint, err := buildModelsListURL(prov.BaseURL, api)
	if err != nil {
		return nil, err
	}

	secret := extractSecretToken(auth)
	if !prov.AuthOptional && secret == "" {
		return &FetchModelsResult{
			OK:                   false,
			SupportsModelListing: true,
			Message:              "credentials unavailable: missing api key or token",
		}, nil
	}

	reqCtx, cancel := context.WithTimeout(ctx, providerProbeTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build models request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	applyProviderHeaders(req, prov.Headers, api, secret)

	client := newSafeProviderHTTPClientWithBase(providerProbeTimeout, httpClient)
	resp, err := client.Do(req)
	if err != nil {
		return &FetchModelsResult{
			OK:                   false,
			SupportsModelListing: true,
			Message:              fmt.Sprintf("endpoint unreachable: %s", sanitizeSecretString(err.Error(), secret)),
		}, nil
	}
	defer func() { _ = resp.Body.Close() }()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxModelsResponseBytes))
	if readErr != nil {
		return &FetchModelsResult{
			OK:                   false,
			SupportsModelListing: true,
			StatusCode:           resp.StatusCode,
			Message:              fmt.Sprintf("read upstream response failed: %s", sanitizeSecretString(readErr.Error(), secret)),
		}, nil
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return &FetchModelsResult{
			OK:                   false,
			SupportsModelListing: true,
			StatusCode:           resp.StatusCode,
			Message:              fmt.Sprintf("authentication rejected (HTTP %d)", resp.StatusCode),
		}, nil
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed {
		return &FetchModelsResult{
			OK:                   false,
			SupportsModelListing: false,
			StatusCode:           resp.StatusCode,
			Message:              fmt.Sprintf("upstream does not expose model listing endpoint (HTTP %d)", resp.StatusCode),
		}, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &FetchModelsResult{
			OK:                   false,
			SupportsModelListing: true,
			StatusCode:           resp.StatusCode,
			Message:              fmt.Sprintf("upstream returned HTTP %d", resp.StatusCode),
		}, nil
	}

	models, parseErr := parseModelsListResponse(api, body)
	if parseErr != nil {
		return &FetchModelsResult{
			OK:                   false,
			SupportsModelListing: false,
			StatusCode:           resp.StatusCode,
			Message:              fmt.Sprintf("upstream response is not a standard model list: %v", parseErr),
		}, nil
	}

	if cat != nil && len(models) > 0 {
		cat.EnsureFreshAsync(ctx)
		tempSummary := &corev1.GetConfigSummaryResponse{
			Providers: []*corev1.ModelProviderSummary{
				{
					ProviderId: utility.FirstNonBlank(providerID, prov.PresetID, api),
					Models:     models,
				},
			},
		}
		cat.EnrichConfigSummary(tempSummary)
	}

	return &FetchModelsResult{
		OK:                   true,
		SupportsModelListing: true,
		StatusCode:           resp.StatusCode,
		Message:              fmt.Sprintf("reachable (HTTP %d, %d models)", resp.StatusCode, len(models)),
		Models:               models,
	}, nil
}

// ==============================
// 私有协议 URL 拼接、鉴权头注入与响应解析
// ==============================

func defaultProviderConnectionTester(ctx context.Context, prov contracts.ModelProviderConfig, auth *contracts.ModelProviderAuthConfig, _ string) (string, error) {
	res, err := FetchProviderModelsFromUpstream(ctx, "", prov, auth, nil)
	if err != nil {
		return "", err
	}
	if res.OK {
		return res.Message, nil
	}
	// 上游网关禁用 /models（404/405）但未拒绝鉴权时，说明网络可达且未触发 401/403。
	if !res.SupportsModelListing && (res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusMethodNotAllowed) {
		return fmt.Sprintf("endpoint reachable (HTTP %d, model listing unsupported)", res.StatusCode), nil
	}
	return "", fmt.Errorf("%s", res.Message)
}

var (
	defaultProbeProxyMu     sync.RWMutex
	defaultProbeProxyMgr    *netproxy.Manager
	defaultProbeProxyClient *http.Client

	probeProxyClientsMu sync.Mutex
	probeProxyClients   = make(map[weak.Pointer[netproxy.Manager]]*http.Client)
)

func currentDefaultProviderProbeClient() *http.Client {
	defaultProbeProxyMu.RLock()
	cli := defaultProbeProxyClient
	defaultProbeProxyMu.RUnlock()
	return cli
}

func cachedSafeProviderHTTPClientForProxy(mgr *netproxy.Manager) *http.Client {
	if mgr == nil {
		return nil
	}
	wp := weak.Make(mgr)
	probeProxyClientsMu.Lock()
	if cli, ok := probeProxyClients[wp]; ok {
		probeProxyClientsMu.Unlock()
		return cli
	}
	cli := newSafeProviderHTTPClientWithBase(providerProbeTimeout, mgr.HTTPClient(netproxy.ProfileApp, providerProbeTimeout))
	probeProxyClients[wp] = cli
	probeProxyClientsMu.Unlock()
	runtime.AddCleanup(mgr, func(key weak.Pointer[netproxy.Manager]) {
		probeProxyClientsMu.Lock()
		delete(probeProxyClients, key)
		probeProxyClientsMu.Unlock()
	}, wp)
	return cli
}

func newSafeProviderHTTPClient(timeout time.Duration) *http.Client {
	return newSafeProviderHTTPClientWithBase(timeout, nil)
}

func newSafeProviderHTTPClientWithBase(timeout time.Duration, base *http.Client) *http.Client {
	client := &http.Client{
		Timeout: timeout,
	}
	if base != nil {
		client.Transport = base.Transport
		if base.Timeout > 0 && base.Timeout < timeout {
			client.Timeout = base.Timeout
		}
	}
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) == 0 {
			return nil
		}
		// 禁止重定向至不同主机，防止鉴权头被转发到第三方域名。
		if !strings.EqualFold(req.URL.Host, via[0].URL.Host) {
			return http.ErrUseLastResponse
		}
		if len(via) >= 3 {
			return http.ErrUseLastResponse
		}
		return nil
	}
	return client
}

func buildModelsListURL(rawBaseURL, api string) (string, error) {
	trimmed := strings.TrimSpace(rawBaseURL)
	if trimmed == "" {
		switch api {
		case APIOpenAICompletions, APIOpenAIResponses:
			trimmed = "https://api.openai.com/v1"
		case APIAnthropicMessages:
			trimmed = "https://api.anthropic.com"
		case APIGoogleGenerativeAI:
			trimmed = "https://generativelanguage.googleapis.com/v1beta"
		default:
			return "", fmt.Errorf("provider base_url is not configured")
		}
	}

	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", fmt.Errorf("invalid provider base_url")
	}
	// 严禁在基础地址中携带 query 密钥。
	parsed.RawQuery = ""
	parsed.Fragment = ""

	cleanPath := strings.TrimRight(parsed.Path, "/")
	switch api {
	case APIAnthropicMessages:
		switch {
		case strings.HasSuffix(cleanPath, "/v1/models"):
			parsed.Path = cleanPath
		case strings.HasSuffix(cleanPath, "/v1"):
			parsed.Path = cleanPath + "/models"
		default:
			parsed.Path = cleanPath + "/v1/models"
		}
	case APIGoogleGenerativeAI:
		switch {
		case strings.HasSuffix(cleanPath, "/models"):
			parsed.Path = cleanPath
		case strings.HasSuffix(cleanPath, "/v1beta") || strings.HasSuffix(cleanPath, "/v1"):
			parsed.Path = cleanPath + "/models"
		default:
			parsed.Path = cleanPath + "/v1beta/models"
		}
	default: // openai-completions / openai-responses 及通用兼容端点
		switch {
		case strings.HasSuffix(cleanPath, "/models"):
			parsed.Path = cleanPath
		default:
			parsed.Path = cleanPath + "/models"
		}
	}
	return parsed.String(), nil
}

func applyProviderHeaders(req *http.Request, customHeaders map[string]string, api, secret string) {
	hasAnthropicVersion := false
	for k, v := range customHeaders {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		if strings.EqualFold(key, "Host") || strings.EqualFold(key, "Content-Length") {
			continue
		}
		if strings.EqualFold(key, "anthropic-version") {
			hasAnthropicVersion = true
		}
		req.Header.Set(key, v)
	}

	switch api {
	case APIAnthropicMessages:
		if secret != "" {
			req.Header.Set("x-api-key", secret)
		}
		if !hasAnthropicVersion {
			req.Header.Set("anthropic-version", defaultAnthropicVer)
		}
	case APIGoogleGenerativeAI:
		if secret != "" {
			req.Header.Set("x-goog-api-key", secret)
		}
	default:
		if secret != "" {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
	}
}

func extractSecretToken(auth *contracts.ModelProviderAuthConfig) string {
	if auth == nil {
		return ""
	}
	switch auth.Type {
	case "api_key":
		return strings.TrimSpace(auth.Key)
	case "oauth":
		return strings.TrimSpace(auth.Access)
	default:
		return strings.TrimSpace(auth.Key)
	}
}

func sanitizeSecretString(text, secret string) string {
	if secret == "" {
		return text
	}
	return strings.ReplaceAll(text, secret, "[REDACTED]")
}

func parseModelsListResponse(api string, body []byte) ([]*corev1.ModelDefinition, error) {
	switch api {
	case APIGoogleGenerativeAI:
		var payload struct {
			Models []struct {
				Name                       string          `json:"name"`
				BaseModelID                string          `json:"baseModelId"`
				DisplayName                string          `json:"displayName"`
				InputTokenLimit            json.RawMessage `json:"inputTokenLimit"`
				OutputTokenLimit           json.RawMessage `json:"outputTokenLimit"`
				SupportedGenerationMethods []string        `json:"supportedGenerationMethods"`
			} `json:"models"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			return nil, err
		}
		out := make([]*corev1.ModelDefinition, 0, len(payload.Models))
		seen := make(map[string]struct{}, len(payload.Models))
		for _, item := range payload.Models {
			if len(item.SupportedGenerationMethods) > 0 && !utility.ContainsTrimmedFold(item.SupportedGenerationMethods, "generateContent") {
				continue
			}
			id := strings.TrimSpace(item.BaseModelID)
			if id == "" {
				id = strings.TrimPrefix(strings.TrimSpace(item.Name), "models/")
			}
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := strings.TrimSpace(item.DisplayName)
			if name == "" {
				name = id
			}
			ctxWin := parseFirstValidContextWindow(item.InputTokenLimit)
			maxTok := parseFirstBoundedUint64(1, MaxModelContextWindow, item.OutputTokenLimit)
			def := &corev1.ModelDefinition{
				Id:            id,
				Name:          name,
				ContextWindow: ctxWin,
				MaxTokens:     maxTok,
				Input:         []string{"text"},
			}
			if ctxWin > 0 {
				def.MatchSource = modelcatalog.MatchSourceUpstream
			}
			out = append(out, def)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Id < out[j].Id })
		return out, nil

	default:
		type rawOpenAIModelItem struct {
			ID                  string          `json:"id"`
			DisplayName         string          `json:"display_name"`
			Name                string          `json:"name"`
			ContextLength       json.RawMessage `json:"context_length"`
			ContextWindow       json.RawMessage `json:"context_window"`
			MaxContextLength    json.RawMessage `json:"max_context_length"`
			MaxModelLen         json.RawMessage `json:"max_model_len"`
			InputTokenLimit     json.RawMessage `json:"input_token_limit"`
			MaxOutputTokens     json.RawMessage `json:"max_output_tokens"`
			MaxCompletionTokens json.RawMessage `json:"max_completion_tokens"`
		}
		var payload struct {
			Data []rawOpenAIModelItem `json:"data"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			// 兜底兼容直接返回 JSON 数组的网关实现（当顶层为数组时，解码至 struct 会报错）。
			var direct []rawOpenAIModelItem
			if derr := json.Unmarshal(body, &direct); derr != nil {
				return nil, err
			}
			payload.Data = direct
		}
		if payload.Data == nil {
			var direct []rawOpenAIModelItem
			if err := json.Unmarshal(body, &direct); err != nil {
				return nil, fmt.Errorf("missing data array")
			}
			payload.Data = direct
		}
		out := make([]*corev1.ModelDefinition, 0, len(payload.Data))
		seen := make(map[string]struct{}, len(payload.Data))
		for _, item := range payload.Data {
			id := strings.TrimSpace(item.ID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := utility.FirstNonBlank(item.DisplayName, item.Name, id)
			ctxWin := parseFirstValidContextWindow(
				item.ContextLength,
				item.ContextWindow,
				item.MaxContextLength,
				item.MaxModelLen,
				item.InputTokenLimit,
			)
			maxTok := parseFirstBoundedUint64(
				1,
				MaxModelContextWindow,
				item.MaxOutputTokens,
				item.MaxCompletionTokens,
			)
			def := &corev1.ModelDefinition{
				Id:            id,
				Name:          name,
				ContextWindow: ctxWin,
				MaxTokens:     maxTok,
				Input:         []string{"text"},
			}
			if ctxWin > 0 {
				def.MatchSource = modelcatalog.MatchSourceUpstream
			}
			out = append(out, def)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].Id < out[j].Id })
		return out, nil
	}
}
