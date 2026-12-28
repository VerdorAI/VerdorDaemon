package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestGHProxyDynamicReadWriteApprovalClassification(t *testing.T) {
	p := NewPlugin()

	readCases := []string{
		`{"command":"check"}`,
		`{"command":"check 251"}`,
		`{"command":"gh check 251"}`,
		`{"command":"checks main"}`,
		`{"command":"pr checks 251"}`,
		`{"command":"pr view 251"}`,
		`{"command":"pr list --state open --limit 10"}`,
		`{"command":"pr diff 251"}`,
		`{"command":"issue list --state all"}`,
		`{"command":"issue view 12"}`,
		`{"command":"run list --branch main"}`,
		`{"command":"run view 999"}`,
		`{"command":"workflow list"}`,
		`{"command":"release list"}`,
		`{"command":"repo view VerdorAI/VerdorDaemon"}`,
		`{"command":"search prs is:open"}`,
		`{"command":"auth"}`,
		`{"command":"auth status"}`,
		`{"command":"commit abc1234"}`,
		`{"command":"api repos/{owner}/{repo}/tags"}`,
		`{"command":"api graphql -f query='query { viewer { login } }'"}`,
		`{"command":"api graphql -f query='fragment F on User { login } query Q { viewer { ...F } }'"}`,
		`{"args":["check","251"]}`,
	}
	for _, tc := range readCases {
		if p.ToolRequiresApproval("gh", tc) {
			t.Errorf("expected read-only command %s to NOT require approval", tc)
		}
	}

	writeCases := []string{
		`{"command":"pr comment 251 --body 'LGTM'"}`,
		`{"command":"gh pr create --title 'feat: proxy' --head feat/x --base main"}`,
		`{"command":"pr review 251 --approve"}`,
		`{"command":"pr merge 251 --squash"}`,
		`{"command":"pr close 251"}`,
		`{"command":"issue create --title 'bug'"}`,
		`{"command":"issue close 12"}`,
		`{"command":"run rerun 999 --failed"}`,
		`{"command":"run cancel 999"}`,
		`{"command":"workflow run ci.yml --ref main"}`,
		`{"command":"release create v1.0.0"}`,
		`{"command":"api -X POST repos/{owner}/{repo}/issues -f title=hi"}`,
		`{"command":"api repos/{owner}/{repo}/issues -f title=implicit-post"}`,
		// 对抗性绕过向量（BUG 0193 P0-2）：紧贴短参、悬空长参、--method/-X 倒置、graphql 伪装、多操作 GraphQL、--input
		`{"command":"api repos/owner/repo/issues -ftitle=pwn -fbody=bypass"}`,
		`{"command":"api repos/owner/repo/issues -Ftitle=pwn"}`,
		`{"command":"api --header -X DELETE repos/owner/repo/issues/1"}`,
		`{"command":"api repos/owner/repo/issues/1 --header --method=DELETE"}`,
		`{"command":"api repos/owner/repo/issues/1 --method DELETE -X GET"}`,
		`{"command":"api repos/owner/repo/issues graphql -f query='query { viewer { login } }' -f title=pwn"}`,
		`{"command":"api repos/owner/repo/merges?x=/graphql -X POST -f base=main -f head=dev -f query='query { x }'"}`,
		`{"command":"api graphql -F query='mutation { deleteIssue(input:{}) { clientMutationId } }' -f query='query { viewer { login } }'"}`,
		`{"command":"api graphql -f query='query Q { viewer { login } } mutation M { addComment(input:{}) { clientMutationId } }' -f operationName=M"}`,
		`{"command":"api repos/owner/repo/issues --input payload.json"}`,
		`{"command":"api graphql -f query='mutation { addComment(input:{}) { clientMutationId } }'"}`,
		`{"command":"unknown-subcmd foo"}`,
	}
	for _, tc := range writeCases {
		if !p.ToolRequiresApproval("gh", tc) {
			t.Errorf("expected write/unknown command %s to require approval", tc)
		}
	}
}

func TestGHProxyExecutionWithoutHostGHBinary(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("gho_proxy_test_token")
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		switch {
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"number":251,"title":"Proxy PR","state":"open","html_url":"https://github.com/momentstream/billing-service/pull/251","user":{"login":"xiaolfeng"},"head":{"ref":"feat/proxy","sha":"abc1234"},"base":{"ref":"main"}}`),
			}
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/commits/abc1234/check-runs"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"total_count":1,"check_runs":[{"name":"go-test","status":"completed","conclusion":"success","html_url":"https://ci/1"}]}`),
			}
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/commits/abc1234/status"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"state":"success","statuses":[{"context":"lint","state":"success","target_url":"https://ci/2"}]}`),
			}
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/actions/runs/9001/jobs"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"total_count":1,"jobs":[{"id":1,"name":"build","status":"completed","conclusion":"success"}]}`),
			}
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/actions/runs/9001"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"id":9001,"name":"CI","status":"completed","conclusion":"success"}`),
			}
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/tags"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`[{"name":"v0.2.3-rc.18"}]`),
			}
		case req.GetMethod() == http.MethodPost && strings.Contains(u, "/issues/251/comments"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 201,
				Body:       []byte(`{"id":777,"html_url":"https://github.com/momentstream/billing-service/pull/251#issuecomment-777"}`),
			}
		default:
			return defaultMockGitHubHTTP(req)
		}
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 直接 `check 251`（无 gh 前缀），聚合 Check Runs 与 Commit Statuses。
	resCheck, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		InputJson: `{"command":"check 251"}`,
	})
	if err != nil || !resCheck.GetOk() || !strings.Contains(resCheck.GetOutputJson(), "go-test") || !strings.Contains(resCheck.GetOutputJson(), "lint") {
		t.Fatalf("expected check 251 to merge check-runs and commit status, got resp=%+v err=%v", resCheck, err)
	}

	// 2. 兼容误带前导 `gh ` 前缀。
	resPrefixed, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		InputJson: `{"command":"gh run view 9001"}`,
	})
	if err != nil || !resPrefixed.GetOk() || !strings.Contains(resPrefixed.GetOutputJson(), `"build"`) {
		t.Fatalf("expected gh run view 9001 to return run + jobs, got resp=%+v err=%v", resPrefixed, err)
	}

	// 3. 通用 `api` 逃生舱支持 `{owner}/{repo}` 自动展开。
	resAPI, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		InputJson: `{"command":"api repos/{owner}/{repo}/tags"}`,
	})
	if err != nil || !resAPI.GetOk() || !strings.Contains(resAPI.GetOutputJson(), "v0.2.3-rc.18") {
		t.Fatalf("expected api repos/{owner}/{repo}/tags to succeed, got resp=%+v err=%v", resAPI, err)
	}

	// 4. 写子命令 `pr comment 251 --body "LGTM"`。
	resComment, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		InputJson: `{"command":"pr comment 251 --body \"LGTM\""}`,
	})
	if err != nil || !resComment.GetOk() || !strings.Contains(resComment.GetOutputJson(), "issuecomment-777") {
		t.Fatalf("expected pr comment to succeed, got resp=%+v err=%v", resComment, err)
	}
}

func TestGHProxySecurityBoundariesAndCheckStatusNormalization(t *testing.T) {
	p := NewPlugin()
	var httpCalls atomic.Int32
	mock := newTestMockHost("gho_secret_token_never_plain_http")
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		httpCalls.Add(1)
		u := req.GetUrl()
		if strings.Contains(u, "/commits/abc1234/check-runs") {
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"total_count":0,"check_runs":[]}`)}
		}
		if strings.Contains(u, "/commits/abc1234/status") {
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"state":"pending","statuses":[{"context":"deploy-preview","state":"pending","target_url":"https://ci/pending"}]}`),
			}
		}
		return defaultMockGitHubHTTP(req)
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. P0-3：拒绝明文 http://、自定义端口、非 apiHost 域名、路径穿越 `..` 与 `--input`，且零发包。
	blockedAPIs := []string{
		`{"command":"api http://api.github.com:8080/user"}`,
		`{"command":"api http://api.github.com/user"}`,
		`{"command":"api https://github.com/user"}`,
		`{"command":"api https://evil.example.com/steal"}`,
		`{"command":"api repos/../../user"}`,
		`{"command":"api repos/owner/repo/issues --input local.json"}`,
		// P1-4：非法或悬空 -R / --repo 绝不静默回退默认仓。
		`{"command":"pr merge 12 -R org/repo/typo"}`,
		`{"command":"pr close 1 -R"}`,
		`{"command":"pr view 1","owner":"..","repo":"evil"}`,
	}
	for _, input := range blockedAPIs {
		res, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "gh", InputJson: input})
		if err != nil || res.GetOk() {
			t.Fatalf("expected %s to fail safely, got resp=%+v err=%v", input, res, err)
		}
	}
	if got := httpCalls.Load(); got != 0 {
		t.Fatalf("expected 0 outbound HTTP calls for rejected URLs/flags, got %d", got)
	}

	// 2. P2-5：Commit Status `pending` 必须归类为 in_progress / amber，不可误判为 CI 失败（destructive）。
	resPending, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		InputJson: `{"command":"check abc1234"}`,
	})
	if err != nil || !resPending.GetOk() {
		t.Fatalf("check abc1234 failed: resp=%+v err=%v", resPending, err)
	}
	if !strings.Contains(resPending.GetOutputJson(), `"tone":"amber"`) || !strings.Contains(resPending.GetOutputJson(), `"status":"in_progress"`) {
		t.Fatalf("expected pending commit status to normalize to in_progress/amber, got %s", resPending.GetOutputJson())
	}
}

func TestDefaultOAuthClientIDAndCustomOverrideActions(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("")
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 默认开箱即用 OAuth Client ID 非空。
	if got := p.resolveOAuthClientID(ctx, hc); got != DefaultGitHubOAuthClientID || got == "" {
		t.Fatalf("expected default out-of-the-box OAuth Client ID, got %q", got)
	}

	// 2. 通过 save_oauth_client_id 覆写及清空恢复默认。
	saveResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "main",
		ActionId:    "save_oauth_client_id",
		PayloadJson: `{"clientId":"Ov23liCustomClient"}`,
	})
	if err != nil || !saveResp.GetOk() {
		t.Fatalf("save_oauth_client_id failed: resp=%+v err=%v", saveResp, err)
	}
	if got := p.resolveOAuthClientID(ctx, hc); got != "Ov23liCustomClient" {
		t.Fatalf("expected overridden OAuth Client ID, got %q", got)
	}

	resetResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "main",
		ActionId:    "save_oauth_client_id",
		PayloadJson: `{"clientId":""}`,
	})
	if err != nil || !resetResp.GetOk() {
		t.Fatalf("reset oauth client id failed: resp=%+v err=%v", resetResp, err)
	}
	if got := p.resolveOAuthClientID(ctx, hc); got != DefaultGitHubOAuthClientID {
		t.Fatalf("expected default OAuth Client ID after reset, got %q", got)
	}

	// 3. 验证认证卡片在 gh_cli_available 时透出 localCliAvailable 与 localCliLogin，且不误判为 connected。
	mock.accountMeta = &pluginv1.PluginAuthAccountMeta{
		Provider:     "github",
		Host:         "github.com",
		AccountLogin: "xiaolfeng",
		AuthMethod:   "gh_cli_available",
	}
	viewResp, err := p.GetView(ctx, hc, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "zh-CN"})
	if err != nil {
		t.Fatalf("GetView failed: %v", err)
	}
	authNode := findViewNode(viewResp.GetDocument().GetRoot(), "gh-device-auth-card")
	if authNode == nil {
		t.Fatal("missing gh-device-auth-card node")
	}
	var props map[string]any
	if err := json.Unmarshal([]byte(authNode.GetPropsJson()), &props); err != nil {
		t.Fatalf("unmarshal auth card props: %v", err)
	}
	if props["connected"] != false || props["localCliAvailable"] != true || props["localCliLogin"] != "xiaolfeng" {
		t.Fatalf("unexpected gh_cli_available auth card props: %+v", props)
	}

	// 4. P1-5 & P2-4：市场写入 PAT 后，GetView 必须收敛为 connected 且 LayoutHash/DataRev 均发生变化（不命中 LayoutUnchanged）。
	p.replaceDeviceAuthSession(&deviceAuthSession{Status: "expired", Host: "github.com", Message: "old expired"})
	beforeHash := viewResp.GetDocument().GetLayoutHash()
	beforeRev := viewResp.GetDocument().GetDataRev()

	mock.token = "ghp_from_market_secret_form"
	mock.accountMeta = &pluginv1.PluginAuthAccountMeta{
		Provider:   "github",
		Host:       "github.com",
		AuthMethod: "pat",
	}
	afterView, err := p.GetView(ctx, hc, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "zh-CN"})
	if err != nil {
		t.Fatalf("GetView after PAT failed: %v", err)
	}
	if afterView.GetDocument().GetLayoutHash() == beforeHash || afterView.GetDocument().GetDataRev() == beforeRev {
		t.Fatalf("expected LayoutHash & DataRev to change on auth transition (P1-5)")
	}
	afterCard := findViewNode(afterView.GetDocument().GetRoot(), "gh-device-auth-card")
	var afterProps map[string]any
	_ = json.Unmarshal([]byte(afterCard.GetPropsJson()), &afterProps)
	if afterProps["status"] != "connected" || afterProps["connected"] != true || strings.Contains(afterProps["message"].(string), "old expired") {
		t.Fatalf("expected connected auth card to clear stale expired state (P2-4), got %+v", afterProps)
	}
}
