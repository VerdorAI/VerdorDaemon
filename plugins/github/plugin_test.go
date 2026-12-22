package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"google.golang.org/grpc"
)

type mockHostClient struct {
	pluginv1.HostCallbackServiceClient

	token        string
	settings     map[string]string
	remoteHost   string
	remoteSlug   string
	branch       string
	headSHA      string
	httpHandler  func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse
	uiEffects    []*pluginv1.EmitUiEffectRequest
	subscribed   []string
	prTemplate   string
	loggedEvents []string
}

func (m *mockHostClient) HttpFetch(_ context.Context, in *pluginv1.HttpFetchRequest, _ ...grpc.CallOption) (*pluginv1.HttpFetchResponse, error) {
	if m.httpHandler != nil {
		return m.httpHandler(in), nil
	}
	return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"Not Found"}`)}, nil
}

func (m *mockHostClient) GetSecret(_ context.Context, in *pluginv1.GetSecretRequest, _ ...grpc.CallOption) (*pluginv1.GetSecretResponse, error) {
	if in.GetKey() == "github_token" && m.token != "" {
		return &pluginv1.GetSecretResponse{Found: true, Value: m.token}, nil
	}
	return &pluginv1.GetSecretResponse{Found: false}, nil
}

func (m *mockHostClient) GetSetting(_ context.Context, in *pluginv1.GetSettingRequest, _ ...grpc.CallOption) (*pluginv1.GetSettingResponse, error) {
	if val, ok := m.settings[in.GetKey()]; ok {
		return &pluginv1.GetSettingResponse{Found: true, ValueJson: val}, nil
	}
	return &pluginv1.GetSettingResponse{Found: false}, nil
}

func (m *mockHostClient) SetSetting(_ context.Context, in *pluginv1.SetSettingRequest, _ ...grpc.CallOption) (*pluginv1.SetSettingResponse, error) {
	if m.settings == nil {
		m.settings = make(map[string]string)
	}
	m.settings[in.GetKey()] = in.GetValueJson()
	return &pluginv1.SetSettingResponse{Ok: true, Revision: 1}, nil
}

func (m *mockHostClient) EmitPluginLog(_ context.Context, in *pluginv1.EmitPluginLogRequest, _ ...grpc.CallOption) (*pluginv1.EmitPluginLogResponse, error) {
	m.loggedEvents = append(m.loggedEvents, in.GetMessage())
	return &pluginv1.EmitPluginLogResponse{Ok: true}, nil
}

func (m *mockHostClient) EmitUiEffect(_ context.Context, in *pluginv1.EmitUiEffectRequest, _ ...grpc.CallOption) (*pluginv1.EmitUiEffectResponse, error) {
	m.uiEffects = append(m.uiEffects, in)
	return &pluginv1.EmitUiEffectResponse{Ok: true}, nil
}

func (m *mockHostClient) GetSessionContext(_ context.Context, _ *pluginv1.GetSessionContextRequest, _ ...grpc.CallOption) (*pluginv1.GetSessionContextResponse, error) {
	return &pluginv1.GetSessionContextResponse{
		Context: &pluginv1.PluginSessionContext{SessionId: "sess-1", ProjectId: "proj-1"},
	}, nil
}

func (m *mockHostClient) GetProjectTopology(_ context.Context, _ *pluginv1.GetProjectTopologyRequest, _ ...grpc.CallOption) (*pluginv1.GetProjectTopologyResponse, error) {
	return &pluginv1.GetProjectTopologyResponse{
		Project: &pluginv1.PluginProjectTopology{
			ProjectId: "proj-1",
			Mounts: []*pluginv1.PluginProjectMount{
				{MountId: "m-1", MountAlias: "billing-service", Status: "attached", ActiveBranch: m.branch},
			},
		},
	}, nil
}

func (m *mockHostClient) GetGitSummary(_ context.Context, _ *pluginv1.GetGitSummaryRequest, _ ...grpc.CallOption) (*pluginv1.GetGitSummaryResponse, error) {
	return &pluginv1.GetGitSummaryResponse{
		Summary: &pluginv1.PluginGitSummary{
			MountId:    "m-1",
			MountAlias: "billing-service",
			IsGitRepo:  true,
			Branch:     m.branch,
			HeadSha:    m.headSHA,
			RemoteHost: m.remoteHost,
			RemoteSlug: m.remoteSlug,
		},
	}, nil
}

func (m *mockHostClient) ListWorktreeTopology(_ context.Context, _ *pluginv1.ListWorktreeTopologyRequest, _ ...grpc.CallOption) (*pluginv1.ListWorktreeTopologyResponse, error) {
	return &pluginv1.ListWorktreeTopologyResponse{MountId: "m-1"}, nil
}

func (m *mockHostClient) ReadWorkspaceFile(_ context.Context, in *pluginv1.ReadWorkspaceFileRequest, _ ...grpc.CallOption) (*pluginv1.ReadWorkspaceFileResponse, error) {
	if in.GetRelativePath() == ".github/PULL_REQUEST_TEMPLATE.md" && m.prTemplate != "" {
		return &pluginv1.ReadWorkspaceFileResponse{Content: m.prTemplate}, nil
	}
	return &pluginv1.ReadWorkspaceFileResponse{}, nil
}

func (m *mockHostClient) UpdateEventSubscription(_ context.Context, in *pluginv1.UpdateEventSubscriptionRequest, _ ...grpc.CallOption) (*pluginv1.UpdateEventSubscriptionResponse, error) {
	m.subscribed = append([]string(nil), in.GetDomains()...)
	return &pluginv1.UpdateEventSubscriptionResponse{Ok: true, ActiveDomains: in.GetDomains()}, nil
}

func newTestMockHost(token string) *mockHostClient {
	return &mockHostClient{
		token:      token,
		remoteHost: "github.com",
		remoteSlug: "momentstream/billing-service",
		branch:     "feat/251-decimal-duration",
		headSHA:    "951e094abcdef",
		prTemplate: "## Summary\n- fill me",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Headers:    map[string]string{"etag": `"pr-251-v1"`},
					Body:       []byte(`{"number":251,"title":"feat(contract): decimal duration","body":"PR details","state":"open","html_url":"https://github.com/momentstream/billing-service/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/251","sha":"951e094"},"base":{"ref":"main"},"additions":1159,"deletions":49}`),
				}
			case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls?"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Body:       []byte(`[{"number":251,"title":"feat(contract): decimal duration","state":"open","html_url":"https://github.com/momentstream/billing-service/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/251","sha":"951e094"},"base":{"ref":"main"}}]`),
				}
			case req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues/77"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Body:       []byte(`{"number":77,"title":"Support billing check","body":"Issue body","state":"open","html_url":"https://github.com/momentstream/billing-service/issues/77","user":{"login":"alice"}}`),
				}
			case req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues?"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Body:       []byte(`[{"number":77,"title":"Support billing check","state":"open","user":{"login":"alice"}},{"number":251,"title":"PR should be filtered","state":"open","pull_request":{}}]`),
				}
			case req.GetMethod() == http.MethodGet && strings.Contains(u, "/check-runs"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Body:       []byte(`{"total_count":2,"check_runs":[{"name":"ci/test","status":"completed","conclusion":"success"},{"name":"ci/lint","status":"completed","conclusion":"success"}]}`),
				}
			case req.GetMethod() == http.MethodGet && strings.Contains(u, "/commits/951e094"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Body:       []byte(`{"sha":"951e094abcdef","commit":{"message":"feat: decimal duration\n\nbody"},"author":{"login":"xiao_lfeng"},"stats":{"additions":10,"deletions":2}}`),
				}
			case req.GetMethod() == http.MethodPost && strings.Contains(u, "/issues/251/comments"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 201,
					Body:       []byte(`{"id":9001,"html_url":"https://github.com/momentstream/billing-service/pull/251#issuecomment-9001"}`),
				}
			case req.GetMethod() == http.MethodPost && strings.HasSuffix(u, "/pulls"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: 201,
					Body:       []byte(`{"number":252,"title":"New PR","html_url":"https://github.com/momentstream/billing-service/pull/252"}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"Not Found"}`)}
			}
		},
	}
}

func TestGitHubPluginToolsViewsLinksAndInteractive(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_test_token")
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithCallHostClient(context.Background(), hc)

	// 1. 阶段一全局激活仅订阅 events:project。
	if err := p.OnActivate(ctx, hc); err != nil {
		t.Fatalf("OnActivate failed: %v", err)
	}
	if len(mock.subscribed) != 1 || mock.subscribed[0] != "events:project" {
		t.Fatalf("expected stage-1 subscription [events:project], got %v", mock.subscribed)
	}

	// 2. 只读工具：自动解析 remote_slug + 触发阶段二工作区事件订阅。
	prResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "get_pull_request",
		InputJson: `{"number":251}`,
	})
	if err != nil || !prResp.GetOk() || !strings.Contains(prResp.GetOutputJson(), "decimal duration") {
		t.Fatalf("get_pull_request failed: resp=%+v err=%v", prResp, err)
	}
	if len(mock.subscribed) != 2 {
		t.Fatalf("expected stage-2 workspace event subscription upgraded, got %v", mock.subscribed)
	}

	issuesResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "list_issues", InputJson: `{}`})
	if err != nil || !issuesResp.GetOk() || strings.Contains(issuesResp.GetOutputJson(), "PR should be filtered") {
		t.Fatalf("list_issues should exclude PR items: resp=%+v err=%v", issuesResp, err)
	}

	checksResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "get_pr_checks", InputJson: `{"number":251}`})
	if err != nil || !checksResp.GetOk() || !strings.Contains(checksResp.GetOutputJson(), "全部通过（2）") {
		t.Fatalf("get_pr_checks failed: resp=%+v err=%v", checksResp, err)
	}

	// 3. 写操作工具：评论与创建 PR（自动读取仓库 PR 模板）+ 触发 UI 刷新。
	commentResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "comment_issue_or_pr",
		InputJson: `{"number":251,"body":"LGTM"}`,
	})
	if err != nil || !commentResp.GetOk() || len(mock.uiEffects) == 0 {
		t.Fatalf("comment_issue_or_pr failed: resp=%+v effects=%d err=%v", commentResp, len(mock.uiEffects), err)
	}

	var postedPRBody string
	origHandler := mock.httpHandler
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		if req.GetMethod() == http.MethodPost && strings.HasSuffix(req.GetUrl(), "/pulls") {
			var body map[string]any
			_ = json.Unmarshal(req.GetBody(), &body)
			postedPRBody, _ = body["body"].(string)
		}
		return origHandler(req)
	}
	createPRResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "create_pull_request",
		InputJson: `{"title":"New PR"}`,
	})
	if err != nil || !createPRResp.GetOk() || !strings.Contains(postedPRBody, "## Summary") {
		t.Fatalf("create_pull_request failed or missed template: resp=%+v body=%q err=%v", createPRResp, postedPRBody, err)
	}

	// 4. SDUI 视图、布局缓存协商与展开 Sheet。
	v1, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main"})
	if err != nil || v1.GetDocument().GetLayoutHash() == "" {
		t.Fatalf("GetView failed: %+v err=%v", v1, err)
	}
	act, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{ViewId: "main", ActionId: "open_pr:251"})
	if err != nil || !act.GetOk() || !act.GetOpenSheet() {
		t.Fatalf("InvokeAction(open_pr:251) failed: %+v err=%v", act, err)
	}

	// 5. LinkCard 解析（PR + Commit + 限流优雅降级）。
	lcPR, err := p.Server().ResolveLinkCard(ctx, &pluginv1.ResolveLinkCardRequest{
		Url: "https://github.com/momentstream/billing-service/pull/251",
	})
	if err != nil || !lcPR.GetMatched() || !lcPR.GetOk() || lcPR.GetCard().GetLabel() != "momentstream/billing-service" || lcPR.GetCard().GetEnd() != "#251" {
		t.Fatalf("ResolveLinkCard(PR) failed: %+v err=%v", lcPR, err)
	}
	lcCommit, err := p.Server().ResolveLinkCard(ctx, &pluginv1.ResolveLinkCardRequest{
		Url: "https://github.com/momentstream/billing-service/commit/951e094",
	})
	if err != nil || !lcCommit.GetMatched() || lcCommit.GetCard().GetEnd() != "@951e094" {
		t.Fatalf("ResolveLinkCard(Commit) failed: %+v err=%v", lcCommit, err)
	}

	// 6. Slash / # Mention / CommitMessage / BoardStatus。
	slash, err := p.Server().InvokeSlashCommand(ctx, &pluginv1.InvokeSlashCommandRequest{Command: "pr", Arguments: "251"})
	if err != nil || !slash.GetOk() || !strings.Contains(slash.GetOutputMarkdown(), "#251") {
		t.Fatalf("InvokeSlashCommand(pr 251) failed: %+v err=%v", slash, err)
	}
	mResp, err := p.Server().CompletePluginMention(ctx, &pluginv1.CompletePluginMentionRequest{Query: "251"})
	if err != nil || len(mResp.GetCandidates()) == 0 {
		t.Fatalf("CompletePluginMention failed: %+v err=%v", mResp, err)
	}
	resolvedM, err := p.Server().ResolvePluginMention(ctx, &pluginv1.ResolvePluginMentionRequest{MentionId: mResp.GetCandidates()[0].GetId()})
	if err != nil || !resolvedM.GetOk() || !strings.Contains(resolvedM.GetPreviewMarkdown(), "#251") {
		t.Fatalf("ResolvePluginMention failed: %+v err=%v", resolvedM, err)
	}
	cm, err := p.Server().SuggestCommitMessage(ctx, &pluginv1.SuggestCommitMessageRequest{
		MountAlias:   "billing-service",
		Branch:       "feat/251-decimal-duration",
		ChangedPaths: []string{"internal/billing/calc.go"},
	})
	if err != nil || !cm.GetOk() || !strings.Contains(cm.GetSubject(), "feat(billing-service):") || !strings.Contains(cm.GetSubject(), "(#251)") {
		t.Fatalf("SuggestCommitMessage failed: %+v err=%v", cm, err)
	}
	bs, err := p.Server().GetBoardStatus(ctx, &pluginv1.GetBoardStatusRequest{})
	if err != nil || len(bs.GetItems()) == 0 {
		t.Fatalf("GetBoardStatus failed: %+v err=%v", bs, err)
	}
}

func TestGitHubPluginWriteRequiresTokenAndAnonymousReadWorks(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("") // 无 Token 匿名模式
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithCallHostClient(context.Background(), hc)

	readResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "get_pull_request", InputJson: `{"number":251}`})
	if err != nil || !readResp.GetOk() {
		t.Fatalf("expected anonymous public read ok, got %+v err=%v", readResp, err)
	}

	writeResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "comment_issue_or_pr",
		InputJson: `{"number":251,"body":"test"}`,
	})
	if err != nil || writeResp.GetOk() || !strings.Contains(writeResp.GetErrorMessage(), "访问令牌") {
		t.Fatalf("expected write without token rejected clearly, got %+v err=%v", writeResp, err)
	}

	// 验证 httpCache 按凭据指纹隔离：有令牌拉取私有仓响应后，切换为无令牌请求绝不可命中私有仓缓存。
	var fetchCalls int
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		fetchCalls++
		if req.GetHeaders()["Authorization"] == "" {
			return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"Not Found"}`)}
		}
		return &pluginv1.HttpFetchResponse{
			StatusCode: 200,
			Body:       []byte(`{"number":999,"title":"Private PR","state":"open"}`),
		}
	}
	mock.token = "ghp_private_secret"
	authResp, _ := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "get_pull_request", InputJson: `{"number":999}`})
	if !authResp.GetOk() || !strings.Contains(authResp.GetOutputJson(), "Private PR") {
		t.Fatalf("expected authenticated private PR ok, got %+v", authResp)
	}
	mock.token = ""
	anonResp, _ := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{ToolName: "get_pull_request", InputJson: `{"number":999}`})
	if anonResp.GetOk() || fetchCalls < 2 {
		t.Fatalf("expected anonymous request NOT to hit authenticated httpCache, resp=%+v calls=%d", anonResp, fetchCalls)
	}
}
