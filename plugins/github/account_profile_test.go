package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestAccountProfileSlice_ProfileQuotaHeaderFallbackAndCooldownVisibility(t *testing.T) {
	t.Run("fetches_profile_and_free_rate_limit_and_wires_toolbar_button", func(t *testing.T) {
		p := NewPlugin()
		mock := &mockHostClient{
			token:      "ghp_profile_tok",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			accountMeta: &pluginv1.PluginAuthAccountMeta{
				AccountLogin: "xiao_lfeng",
				AuthMethod:   "oauth_device",
				Host:         "github.com",
				Scopes:       []string{"repo", "read:org"},
			},
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				u := req.GetUrl()
				switch {
				case strings.HasSuffix(u, "/user"):
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Headers:    map[string]string{"X-OAuth-Scopes": "repo, read:org, workflow"},
						Body: []byte(`{
							"login":"xiao_lfeng",
							"name":"筱锋",
							"html_url":"https://github.com/xiao_lfeng",
							"bio":"Building Verdor",
							"company":"VerdorAI",
							"location":"Shanghai",
							"email":"hi@verdor.dev",
							"public_repos":28,
							"total_private_repos":14,
							"followers":120,
							"following":35
						}`),
					}
				case strings.HasSuffix(u, "/rate_limit"):
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Body: []byte(`{
							"resources": {
								"core": {"limit": 5000, "remaining": 4820, "used": 180, "reset": 1767070800},
								"graphql": {"limit": 5000, "remaining": 4950, "used": 50, "reset": 1767070800},
								"search": {"limit": 30, "remaining": 27, "used": 3, "reset": 1767067260}
							}
						}`),
					}
				default:
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[]`)}
				}
			},
		}

		ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

		// 1. 主视图顶栏头像按钮必须声明 accountCardDataKey="account:profile"
		viewResp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "zh-CN"})
		if err != nil {
			t.Fatalf("GetView failed: %v", err)
		}
		accBtn := findViewNode(viewResp.GetDocument().GetRoot(), "gh-account-btn")
		if accBtn == nil || !strings.Contains(accBtn.GetPropsJson(), `"accountCardDataKey":"account:profile"`) {
			t.Fatalf("expected gh-account-btn with accountCardDataKey, got %+v", accBtn)
		}

		// 2. 拉取 account:profile 切片返回完整档案与三类配额
		resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
			DataKey: "account:profile",
			Locale:  "zh-CN",
		})
		if err != nil || resp.GetErrorMessage() != "" {
			t.Fatalf("QueryData account:profile failed: resp=%+v err=%v", resp, err)
		}
		var payload struct {
			Connected  bool     `json:"connected"`
			Login      string   `json:"login"`
			Name       string   `json:"name"`
			Bio        string   `json:"bio"`
			Company    string   `json:"company"`
			Location   string   `json:"location"`
			Email      string   `json:"email"`
			ProfileURL string   `json:"profileUrl"`
			Scopes     []string `json:"scopes"`
			Stats      []struct {
				Key   string `json:"key"`
				Value int    `json:"value"`
			} `json:"stats"`
			RateLimits []struct {
				Resource  string `json:"resource"`
				Label     string `json:"label"`
				Limit     int    `json:"limit"`
				Remaining int    `json:"remaining"`
				Used      int    `json:"used"`
				ResetUnix int64  `json:"resetUnix"`
			} `json:"rateLimits"`
		}
		if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		if !payload.Connected || payload.Login != "xiao_lfeng" || payload.Name != "筱锋" || payload.Company != "VerdorAI" {
			t.Fatalf("unexpected profile info: %+v", payload)
		}
		if len(payload.Stats) != 3 || payload.Stats[0].Value != 42 || payload.Stats[1].Value != 120 {
			t.Fatalf("unexpected stats: %+v", payload.Stats)
		}
		if len(payload.RateLimits) != 3 || payload.RateLimits[0].Resource != "core" || payload.RateLimits[0].Remaining != 4820 || payload.RateLimits[1].Resource != "graphql" || payload.RateLimits[2].Resource != "search" {
			t.Fatalf("unexpected rateLimits: %+v", payload.RateLimits)
		}
	})

	t.Run("falls_back_to_passive_header_snapshot_and_skips_user_call_during_cooldown", func(t *testing.T) {
		p := NewPlugin()
		var userHits atomic.Int32
		mock := &mockHostClient{
			token:      "ghp_cd_tok",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			accountMeta: &pluginv1.PluginAuthAccountMeta{
				AccountLogin: "konata",
				AuthMethod:   "pat",
				Host:         "github.com",
			},
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				u := req.GetUrl()
				switch {
				case strings.HasSuffix(u, "/issues/1"):
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Headers: map[string]string{
							"X-RateLimit-Resource":  "core",
							"X-RateLimit-Limit":     "5000",
							"X-RateLimit-Remaining": "12",
							"X-RateLimit-Used":      "4988",
							"X-RateLimit-Reset":     "1767070999",
						},
						Body: []byte(`{"number":1,"title":"hi","state":"open"}`),
					}
				case strings.HasSuffix(u, "/user"):
					userHits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"login":"konata"}`)}
				case strings.HasSuffix(u, "/rate_limit"):
					// 模拟自建实例禁用 /rate_limit
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"Not Found"}`)}
				default:
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{}`)}
				}
			},
		}
		host := pluginsdk.NewHostClient(mock, "")
		ctx := pluginsdk.WithCallHostClient(context.Background(), host)

		// 先触发一次常规请求，被动捕获响应头里的 X-RateLimit-* 快照
		if _, err := p.fetchIssue(ctx, host, "VerdorAI", "VerdorDaemon", 1); err != nil {
			t.Fatalf("seed fetchIssue failed: %v", err)
		}
		// 人为进入限流冷却窗口
		fp := tokenCacheFingerprint("ghp_cd_tok", true)
		p.recordRateLimitCooldown("github.com", fp, http.StatusTooManyRequests, http.Header{"Retry-After": []string{"180"}}, time.Now())

		// 冷却期内查 account:profile 仍应成功返回被动捕获的剩余配额 + 冷却截止时间，且零调 /user！
		resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "account:profile"})
		if err != nil || resp.GetErrorMessage() != "" {
			t.Fatalf("account:profile must remain readable during cooldown, resp=%+v err=%v", resp, err)
		}
		if userHits.Load() != 0 {
			t.Fatalf("expected 0 /user hits during active cooldown, got %d", userHits.Load())
		}
		var payload struct {
			Login                      string `json:"login"`
			RateLimitCooldownUntilUnix int64  `json:"rateLimitCooldownUntilUnix"`
			RateLimits                 []struct {
				Resource  string `json:"resource"`
				Remaining int    `json:"remaining"`
				Limit     int    `json:"limit"`
			} `json:"rateLimits"`
		}
		if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
			t.Fatalf("unmarshal failed: %v", err)
		}
		if payload.Login != "konata" || payload.RateLimitCooldownUntilUnix <= 0 {
			t.Fatalf("expected login and cooldown timestamp, got %+v", payload)
		}
		if len(payload.RateLimits) != 1 || payload.RateLimits[0].Resource != "core" || payload.RateLimits[0].Remaining != 12 {
			t.Fatalf("expected passive header fallback remaining=12, got %+v", payload.RateLimits)
		}
	})

	t.Run("main toolbar moves refresh into account popover and resolves real login instead of connected fallback", func(t *testing.T) {
		p := NewPlugin()
		mock := &mockHostClient{
			token:      "ghp_legacy_pat_no_meta_login",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			accountMeta: &pluginv1.PluginAuthAccountMeta{
				AuthMethod: "pat",
				Host:       "github.com",
			},
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				if strings.HasSuffix(req.GetUrl(), "/user") {
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Body:       []byte(`{"login":"xiaolfeng","name":"筱锋"}`),
					}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`[]`)}
			},
		}
		ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

		viewResp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "zh-CN"})
		if err != nil {
			t.Fatalf("GetView failed: %v", err)
		}
		root := viewResp.GetDocument().GetRoot()
		if refreshBtn := findViewNode(root, "gh-refresh-btn"); refreshBtn != nil {
			t.Fatalf("expected standalone gh-refresh-btn removed from main toolbar, got %+v", refreshBtn)
		}
		accBtn := findViewNode(root, "gh-account-btn")
		if accBtn == nil {
			t.Fatalf("expected gh-account-btn in main toolbar")
		}
		if accBtn.GetLabel() != "@xiaolfeng" {
			t.Fatalf("expected resolved @xiaolfeng label (never 已连接), got %q", accBtn.GetLabel())
		}
		if !strings.Contains(accBtn.GetPropsJson(), `"refreshActionId":"refresh"`) {
			t.Fatalf("expected refreshActionId=refresh inside gh-account-btn props, got %s", accBtn.GetPropsJson())
		}
		if strings.Contains(accBtn.GetPropsJson(), `"disconnectActionId"`) {
			t.Fatalf("expected toolbar account popover to omit disconnectActionId footer, got %s", accBtn.GetPropsJson())
		}
	})
}
