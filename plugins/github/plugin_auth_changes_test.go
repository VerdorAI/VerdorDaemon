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

func TestGraphQLAggregationAnonymousFallbackAndETag304(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("gho_graphql_token")

	var (
		gqlCalls     atomic.Int32
		restGetCalls atomic.Int32
		sawIfNone    atomic.Bool
		sawAnonAuth  atomic.Bool
	)
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		if req.GetMethod() == http.MethodPost && strings.HasSuffix(u, "/graphql") {
			gqlCalls.Add(1)
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body: []byte(`{"data":{"repository":{"pullRequest":{
					"number":251,"title":"GraphQL Aggregated PR","body":"gql body","state":"OPEN","isDraft":false,"merged":false,
					"url":"https://github.com/momentstream/billing-service/pull/251","updatedAt":"2026-12-25T10:00:00Z",
					"additions":88,"deletions":12,"changedFiles":4,"reviewDecision":"APPROVED",
					"headRefName":"feat/251","headRefOid":"951e094","baseRefName":"main","baseRefOid":"000111",
					"author":{"login":"xiaolfeng"},
					"labels":{"nodes":[{"name":"v2","color":"8e3562"}]},
					"comments":{"nodes":[{"databaseId":11,"body":"ship it","createdAt":"2026-12-25T10:01:00Z","author":{"login":"alice"}}]},
					"reviewThreads":{"nodes":[{"id":"PRRT_1","isResolved":false,"path":"calc.go","line":7,"diffSide":"RIGHT","comments":{"nodes":[{"databaseId":22,"body":"nit","author":{"login":"bob"}}]}}]},
					"commits":{"nodes":[{"commit":{"statusCheckRollup":{"contexts":{"nodes":[
						{"__typename":"CheckRun","name":"go-test","status":"COMPLETED","conclusion":"SUCCESS","detailsUrl":"https://ci/1"},
						{"__typename":"StatusContext","context":"lint","state":"SUCCESS","targetUrl":"https://ci/2"}
					]}}}}]}
				}}}}`),
			}
		}
		if req.GetHeaders()["Authorization"] != "" && mock.token == "" {
			sawAnonAuth.Store(true)
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251") {
			restGetCalls.Add(1)
			if req.GetHeaders()["If-None-Match"] == `"etag-251"` {
				sawIfNone.Store(true)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-251"`}}
			}
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Headers:    map[string]string{"ETag": `"etag-251"`},
				Body:       []byte(`{"number":251,"title":"REST Fallback PR","state":"open","head":{"ref":"feat/251","sha":"951e094"},"base":{"ref":"main"}}`),
			}
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/check-runs") {
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"total_count":0,"check_runs":[]}`)}
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/comments") {
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[]`)}
		}
		return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"Not Found"}`)}
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 已登录态优先单次 GraphQL 聚合。
	res1, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "get_pull_request", InputJson: `{"number":251}`})
	if err != nil || !res1.GetOk() || !strings.Contains(res1.GetOutputJson(), `"via_graphql":true`) || !strings.Contains(res1.GetOutputJson(), "APPROVED") {
		t.Fatalf("expected GraphQL aggregated PR output, got %+v err=%v", res1, err)
	}
	if gqlCalls.Load() != 1 || restGetCalls.Load() != 0 {
		t.Fatalf("expected 1 GraphQL call and 0 REST PR calls, got gql=%d rest=%d", gqlCalls.Load(), restGetCalls.Load())
	}

	// 2. 匿名态自动跳过 GraphQL、剥离占位哨兵头并平滑回落 REST；且不会命中已登录缓存。
	mock.mu.Lock()
	mock.token = ""
	mock.mu.Unlock()
	resAnon, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "get_pull_request", InputJson: `{"number":251}`})
	if err != nil || !resAnon.GetOk() || !strings.Contains(resAnon.GetOutputJson(), "REST Fallback PR") {
		t.Fatalf("expected anonymous REST fallback, got %+v err=%v", resAnon, err)
	}
	if sawAnonAuth.Load() {
		t.Fatal("anonymous request MUST strip Authorization header")
	}

	// 3. 将软缓存时间前移触发 If-None-Match ETag 304 协商，验证零重传还原响应体。
	p.mu.Lock()
	for k, ent := range p.httpCache {
		ent.fetchedAt = time.Now().Add(-2 * httpCacheSoftTTL)
		p.httpCache[k] = ent
	}
	p.mu.Unlock()
	res304, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "get_pull_request", InputJson: `{"number":251}`})
	if err != nil || !res304.GetOk() || !sawIfNone.Load() || !strings.Contains(res304.GetOutputJson(), "REST Fallback PR") {
		t.Fatalf("expected ETag 304 cache revalidation hit, sawIfNone=%v resp=%+v err=%v", sawIfNone.Load(), res304, err)
	}
}

func TestOAuthDeviceFlowStateMachineAndAccountPersistence(t *testing.T) {
	p := NewPlugin()
	p.devicePollBaseInterval = 2 * time.Millisecond
	defer func() { _ = p.OnDeactivate(context.Background()) }()

	mock := newTestMockHost("")
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 当默认与自定义 OAuth Client ID 均为空时优雅回落 no_client_id 引导态（不崩溃）。
	origClientID := DefaultGitHubOAuthClientID
	DefaultGitHubOAuthClientID = ""
	defer func() { DefaultGitHubOAuthClientID = origClientID }()
	noIDResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{ViewId: "main", ActionId: "start_device_auth"})
	if err != nil || !noIDResp.GetOk() || p.currentDeviceAuthSnapshot().Status != "no_client_id" {
		t.Fatalf("expected no_client_id fallback state, got resp=%+v snap=%+v err=%v", noIDResp, p.currentDeviceAuthSnapshot(), err)
	}
	DefaultGitHubOAuthClientID = origClientID

	// 2. 配置 oauth_client_id 后驱动 authorization_pending -> slow_down -> 成功换取令牌并经 host.auth@v1 落盘。
	mock.settings["oauth_client_id"] = `"Iv1.verdor_test_client"`
	var pollStep atomic.Int32
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		switch {
		case strings.HasSuffix(u, "/login/device/code"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"device_code":"dev_123","user_code":"WDJB-MJHT","verification_uri":"https://github.com/login/device","expires_in":60,"interval":1}`),
			}
		case strings.HasSuffix(u, "/login/oauth/access_token"):
			switch pollStep.Add(1) {
			case 1:
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"error":"authorization_pending"}`)}
			case 2:
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"error":"slow_down","interval":2}`)}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"access_token":"gho_device_ok_777","token_type":"bearer","scope":"repo,read:user"}`)}
			}
		case strings.HasSuffix(u, "/user"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Headers:    map[string]string{"X-OAuth-Scopes": "repo, read:user"},
				Body:       []byte(`{"login":"xiaolfeng","name":"Xiao Lfeng"}`),
			}
		default:
			return defaultMockGitHubHTTP(req)
		}
	}

	startResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{ViewId: "main", ActionId: "start_device_auth"})
	if err != nil || !startResp.GetOk() {
		t.Fatalf("start_device_auth failed: %+v err=%v", startResp, err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mock.mu.Lock()
		savedTok := mock.token
		savedMeta := mock.accountMeta
		mock.mu.Unlock()
		if savedTok == "gho_device_ok_777" && savedMeta != nil && savedMeta.GetAccountLogin() == "xiaolfeng" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mock.mu.Lock()
	if mock.token != "gho_device_ok_777" || mock.accountMeta.GetAuthMethod() != "oauth_device" || mock.accountMeta.GetAccountLogin() != "xiaolfeng" {
		mock.mu.Unlock()
		t.Fatalf("expected device flow token saved via SaveAuthAccount, got token=%q meta=%+v", mock.token, mock.accountMeta)
	}
	mock.mu.Unlock()

	// 3. 验证 expired_token 状态分支、手动保存 PAT 与断开连接。
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		switch {
		case strings.HasSuffix(req.GetUrl(), "/login/device/code"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"device_code":"dev_exp","user_code":"EXPD-0001","verification_uri":"https://github.com/login/device","expires_in":60,"interval":1}`)}
		case strings.HasSuffix(req.GetUrl(), "/login/oauth/access_token"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"error":"expired_token"}`)}
		case strings.HasSuffix(req.GetUrl(), "/user"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"login":"pat_user"}`)}
		default:
			return defaultMockGitHubHTTP(req)
		}
	}
	_, _ = p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{ViewId: "main", ActionId: "start_device_auth"})
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && p.currentDeviceAuthSnapshot().Status != "expired" {
		time.Sleep(5 * time.Millisecond)
	}
	if got := p.currentDeviceAuthSnapshot().Status; got != "expired" {
		t.Fatalf("expected expired status after expired_token response, got %q", got)
	}

	patResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId: "main", ActionId: "save_manual_pat", PayloadJson: `{"token":"ghp_manual_999"}`,
	})
	if err != nil || !patResp.GetOk() {
		t.Fatalf("save_manual_pat failed: %+v err=%v", patResp, err)
	}
	discResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{ViewId: "main", ActionId: "disconnect_auth"})
	if err != nil || !discResp.GetOk() {
		t.Fatalf("disconnect_auth failed: %+v err=%v", discResp, err)
	}
	mock.mu.Lock()
	cleared := mock.token == "" && mock.accountMeta == nil
	mock.mu.Unlock()
	if !cleared {
		t.Fatal("expected token and accountMeta cleared after disconnect_auth")
	}
}

func TestQueryDataSlicesLocalGitPriorityAndNotModified(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_slice_token")
	var httpCalls atomic.Int32
	origHTTP := mock.httpHandler
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		httpCalls.Add(1)
		return origHTTP(req)
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. commit:HEAD:files 优先走本地 host.git@v1 零网络读取（httpCalls == 0），并支持 ETag NotModified。
	cFiles, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "commit:HEAD:files"})
	if err != nil || cFiles.GetErrorMessage() != "" || !strings.Contains(cFiles.GetPayloadJson(), `"source":"local_git"`) || !strings.Contains(cFiles.GetPayloadJson(), "calc.go") {
		t.Fatalf("commit:HEAD:files local git slice failed: %+v err=%v", cFiles, err)
	}
	if httpCalls.Load() != 0 {
		t.Fatalf("expected 0 GitHub HTTP calls for local git commit slice, got %d", httpCalls.Load())
	}
	cNotMod, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "commit:HEAD:files", KnownEtag: cFiles.GetEtag()})
	if err != nil || !cNotMod.GetNotModified() {
		t.Fatalf("expected NotModified=true on matching KnownEtag, got %+v err=%v", cNotMod, err)
	}

	// 2. 本地不存在的远端提交自动回退 GitHub REST /commits/<sha>。
	rFiles, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "commit:deadbeef1234:files"})
	if err != nil || !strings.Contains(rFiles.GetPayloadJson(), `"source":"github_rest"`) || !strings.Contains(rFiles.GetPayloadJson(), "remote.go") {
		t.Fatalf("expected remote commit fallback to github_rest, got %+v err=%v", rFiles, err)
	}

	// 3. PR 文件树切片、单文件 Diff 切片与本地分支三点对比切片。
	prFiles, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:251:files"})
	if err != nil || !strings.Contains(prFiles.GetPayloadJson(), "internal/billing/calc.go") || !strings.Contains(prFiles.GetPayloadJson(), "Check precision") {
		t.Fatalf("pr:251:files failed: %+v err=%v", prFiles, err)
	}
	prDiff, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:251:diff:internal/billing/calc.go"})
	if err != nil || !strings.Contains(prDiff.GetPayloadJson(), "diff --git a/internal/billing/calc.go") {
		t.Fatalf("pr:251:diff:<path> failed: %+v err=%v", prDiff, err)
	}
	var diffPayload map[string]any
	_ = json.Unmarshal([]byte(prDiff.GetPayloadJson()), &diffPayload)
	if diffPayload["status"] != "M" {
		t.Fatalf("expected normalized status M, got %v", diffPayload["status"])
	}

	cmpResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "compare:main...HEAD"})
	if err != nil || !strings.Contains(cmpResp.GetPayloadJson(), `"aheadCount":1`) {
		t.Fatalf("compare:main...HEAD failed: %+v err=%v", cmpResp, err)
	}
}
