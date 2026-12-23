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

type mockMountSpec struct {
	mountID    string
	alias      string
	remoteHost string
	remoteSlug string
	branch     string
	headSHA    string
	sortOrder  uint32
}

type mockHostClient struct {
	pluginv1.HostCallbackServiceClient

	token        string
	settings     map[string]string
	remoteHost   string
	remoteSlug   string
	branch       string
	headSHA      string
	mounts       []mockMountSpec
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
	if len(m.mounts) > 0 {
		out := make([]*pluginv1.PluginProjectMount, 0, len(m.mounts))
		for _, mt := range m.mounts {
			out = append(out, &pluginv1.PluginProjectMount{
				MountId:      mt.mountID,
				MountAlias:   mt.alias,
				Status:       "attached",
				ActiveBranch: mt.branch,
				SortOrder:    mt.sortOrder,
			})
		}
		return &pluginv1.GetProjectTopologyResponse{
			Project: &pluginv1.PluginProjectTopology{
				ProjectId: "proj-1",
				Mounts:    out,
			},
		}, nil
	}
	return &pluginv1.GetProjectTopologyResponse{
		Project: &pluginv1.PluginProjectTopology{
			ProjectId: "proj-1",
			Mounts: []*pluginv1.PluginProjectMount{
				{MountId: "m-1", MountAlias: "billing-service", Status: "attached", ActiveBranch: m.branch},
			},
		},
	}, nil
}

func (m *mockHostClient) GetGitSummary(_ context.Context, in *pluginv1.GetGitSummaryRequest, _ ...grpc.CallOption) (*pluginv1.GetGitSummaryResponse, error) {
	if len(m.mounts) > 0 {
		for _, mt := range m.mounts {
			if in.GetMountId() == "" || in.GetMountId() == mt.mountID {
				return &pluginv1.GetGitSummaryResponse{
					Summary: &pluginv1.PluginGitSummary{
						MountId:    mt.mountID,
						MountAlias: mt.alias,
						IsGitRepo:  true,
						Branch:     mt.branch,
						HeadSha:    mt.headSHA,
						RemoteHost: mt.remoteHost,
						RemoteSlug: mt.remoteSlug,
					},
				}, nil
			}
		}
	}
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
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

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
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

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

func TestGitHubPluginMultiRepoViewSwitcherAndLists(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_multi_token")
	mock.mounts = []mockMountSpec{
		{mountID: "m-doc", alias: "VerdorDocument", remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorDocument", branch: "master", sortOrder: 1},
		{mountID: "m-daemon", alias: "VerdorDaemon", remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorDaemon", branch: "master", sortOrder: 2},
	}
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		switch {
		case strings.Contains(u, "/VerdorAI/VerdorDocument/pulls"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[]`)}
		case strings.Contains(u, "/VerdorAI/VerdorDocument/issues"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[]`)}
		case strings.Contains(u, "/VerdorAI/VerdorDaemon/pulls/251"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"number":251,"title":"内置插件体系","body":"详细说明","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","user":{"login":"xiaolfeng"},"head":{"ref":"feat/plugins","sha":"abc"},"base":{"ref":"master"},"additions":120,"deletions":10}`)}
		case strings.Contains(u, "/VerdorAI/VerdorDaemon/pulls"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[{"number":251,"title":"内置插件体系","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","user":{"login":"xiaolfeng"},"head":{"ref":"feat/plugins","sha":"abc"},"base":{"ref":"master"},"updated_at":"2026-12-22T10:00:00Z"}]`)}
		case strings.Contains(u, "/VerdorAI/VerdorDaemon/issues/42"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"number":42,"title":"支持多仓切换","body":"Issue 正文","state":"open","comments":3,"html_url":"https://github.com/VerdorAI/VerdorDaemon/issues/42","user":{"login":"xiaolfeng"}}`)}
		case strings.Contains(u, "/VerdorAI/VerdorDaemon/issues"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[{"number":42,"title":"支持多仓切换","state":"open","comments":3,"html_url":"https://github.com/VerdorAI/VerdorDaemon/issues/42","user":{"login":"xiaolfeng"},"updated_at":"2026-12-22T10:00:00Z"}]`)}
		case strings.Contains(u, "/check-runs"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"total_count":1,"check_runs":[{"name":"verify","status":"completed","conclusion":"success"}]}`)}
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"Not Found"}`)}
		}
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 默认落在 VerdorDocument：应渲染多仓库选择器、水平统计卡、PR/Issue 标签页，且宽屏 Sheet 展示已挂载仓库列表。
	compact1, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact"})
	if err != nil || compact1.GetDocument() == nil {
		t.Fatalf("compact GetView failed: %+v err=%v", compact1, err)
	}
	repoSelect := findViewNode(compact1.GetDocument().GetRoot(), "gh-repo-select")
	if repoSelect == nil || repoSelect.GetKind() != "select" || repoSelect.GetActionId() != "select_repo" || !strings.Contains(repoSelect.GetPropsJson(), "VerdorAI/VerdorDaemon") {
		t.Fatalf("expected multi-repo select node listing VerdorDaemon, got %+v", repoSelect)
	}
	statsGrid := findViewNode(compact1.GetDocument().GetRoot(), "gh-stats-grid")
	if statsGrid == nil || !strings.Contains(statsGrid.GetPropsJson(), `"direction":"grid"`) {
		t.Fatalf("expected 2-col stats grid, got %+v", statsGrid)
	}
	sheetOverview, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "sheet"})
	if err != nil || findViewNode(sheetOverview.GetDocument().GetRoot(), "gh-mounted-repos-list") == nil {
		t.Fatalf("expected sheet overview to list mounted repos when active repo has 0 PR/Issue, got %+v err=%v", sheetOverview, err)
	}

	// 2. 通过 select_repo 切换到 VerdorDaemon，验证 PR 与 Issue 均以 props.items 形式返回且宽屏 Sheet 自动展示首条 PR 详情。
	swResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "main",
		ActionId:    "select_repo",
		PayloadJson: `{"value":"VerdorAI/VerdorDaemon"}`,
	})
	if err != nil || !swResp.GetOk() || swResp.GetUpdatedDocument() == nil {
		t.Fatalf("select_repo failed: %+v err=%v", swResp, err)
	}
	prList := findViewNode(swResp.GetUpdatedDocument().GetRoot(), "gh-pr-list")
	if prList == nil || !strings.Contains(prList.GetPropsJson(), `"title":"内置插件体系"`) {
		t.Fatalf("expected PR list props.items populated, got %+v", prList)
	}
	issueList := findViewNode(swResp.GetUpdatedDocument().GetRoot(), "gh-issue-list")
	if issueList == nil || !strings.Contains(issueList.GetPropsJson(), `"title":"支持多仓切换"`) {
		t.Fatalf("expected Issue list props.items populated, got %+v", issueList)
	}

	sheetAutoPR, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "sheet"})
	if err != nil || !strings.Contains(sheetAutoPR.GetDocument().GetTitle(), "#251") {
		t.Fatalf("expected sheet default to show PR #251 detail, got title=%q err=%v", sheetAutoPR.GetDocument().GetTitle(), err)
	}

	// 3. 通过 open_item 打开 Issue #42 详情，并验证直拉 sheet viewId="issue-42" 返回一致。
	openIssueAct, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "main",
		ActionId:    "open_item",
		PayloadJson: `{"id":"issue-42","kind":"issue","number":42}`,
	})
	if err != nil || !openIssueAct.GetOk() || !openIssueAct.GetOpenSheet() || openIssueAct.GetFocusItemId() != "issue-42" {
		t.Fatalf("open_item(issue-42) failed: %+v err=%v", openIssueAct, err)
	}
	sheetIssue, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "issue-42", Slot: "sheet"})
	if err != nil || !strings.Contains(sheetIssue.GetDocument().GetTitle(), "#42") {
		t.Fatalf("expected sheet viewId=issue-42 to render issue detail, got %+v err=%v", sheetIssue, err)
	}

	// 4. 筛选状态切换后 DataRev 发生变化，避免跨筛选命中陈旧 NOT_MODIFIED。
	beforeRev := swResp.GetUpdatedDocument().GetDataRev()
	filterResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "main",
		ActionId:    "set_filter_state",
		PayloadJson: `{"value":"closed"}`,
	})
	if err != nil || !filterResp.GetOk() || filterResp.GetUpdatedDocument().GetDataRev() == beforeRev {
		t.Fatalf("expected set_filter_state to refresh DataRev, before=%d resp=%+v err=%v", beforeRev, filterResp, err)
	}
}

func findViewNode(root *pluginv1.ViewNode, id string) *pluginv1.ViewNode {
	if root == nil {
		return nil
	}
	if root.GetId() == id {
		return root
	}
	for _, ch := range root.GetChildren() {
		if hit := findViewNode(ch, id); hit != nil {
			return hit
		}
	}
	return nil
}

func TestGitHubPluginLocaleCatalogSymmetry(t *testing.T) {
	zh := pluginCatalogs[pluginsdk.LocaleZhCN]
	en := pluginCatalogs[pluginsdk.LocaleEnUS]
	if len(zh) == 0 || len(en) == 0 {
		t.Fatalf("expected non-empty plugin locale catalogs: zh=%d en=%d", len(zh), len(en))
	}
	for k, v := range zh {
		enVal, ok := en[k]
		if !ok {
			t.Errorf("key %q missing in en-US catalog", k)
			continue
		}
		if strings.TrimSpace(v) == "" || strings.TrimSpace(enVal) == "" {
			t.Errorf("key %q has empty translation", k)
		}
	}
	for k := range en {
		if _, ok := zh[k]; !ok {
			t.Errorf("key %q missing in zh-CN catalog", k)
		}
	}
}

func TestGitHubPluginBilingualRenderingAndLayoutHashIsolation(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_bilingual_token")
	hc := pluginsdk.NewHostClient(mock, "")
	baseCtx := pluginsdk.WithCallHostClient(context.Background(), hc)

	// 1. GetView 在 zh-CN 与 en-US 下分别输出对应语种，且 layout_hash 互异。
	vZh, err := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "zh-CN"})
	if err != nil || vZh.GetDocument() == nil {
		t.Fatalf("GetView(zh-CN) failed: %+v err=%v", vZh, err)
	}
	vEn, err := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "en-US"})
	if err != nil || vEn.GetDocument() == nil {
		t.Fatalf("GetView(en-US) failed: %+v err=%v", vEn, err)
	}
	if vZh.GetDocument().GetLayoutHash() == "" || vEn.GetDocument().GetLayoutHash() == "" {
		t.Fatalf("expected non-empty layout_hash: zh=%q en=%q", vZh.GetDocument().GetLayoutHash(), vEn.GetDocument().GetLayoutHash())
	}
	if vZh.GetDocument().GetLayoutHash() == vEn.GetDocument().GetLayoutHash() {
		t.Fatalf("layout_hash must differ across locales, both=%q", vZh.GetDocument().GetLayoutHash())
	}
	if vZh.GetDocument().GetDataRev() == vEn.GetDocument().GetDataRev() {
		t.Fatalf("data_rev must differ across locales, both=%d", vZh.GetDocument().GetDataRev())
	}

	// 同语种携带已知 layout_hash + data_rev 命中 not_modified；切换语种时绝不可命中 not_modified！
	sameZh, err := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{
		ViewId:          "main",
		Slot:            "compact",
		Locale:          "zh-CN",
		KnownLayoutHash: vZh.GetDocument().GetLayoutHash(),
		KnownDataRev:    vZh.GetDocument().GetDataRev(),
	})
	if err != nil || !sameZh.GetNotModified() {
		t.Fatalf("expected same-locale GetView to hit not_modified, got %+v err=%v", sameZh, err)
	}
	switchedEn, err := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{
		ViewId:          "main",
		Slot:            "compact",
		Locale:          "en-US",
		KnownLayoutHash: vZh.GetDocument().GetLayoutHash(),
		KnownDataRev:    vZh.GetDocument().GetDataRev(),
	})
	if err != nil || switchedEn.GetNotModified() || switchedEn.GetLayoutUnchanged() || switchedEn.GetDocument() == nil {
		t.Fatalf("switching locale MUST NOT hit old-locale not_modified/layout_unchanged cache: got %+v err=%v", switchedEn, err)
	}

	// 核验关键节点双语文本。
	zhToken := findViewNode(vZh.GetDocument().GetRoot(), "gh-token-badge")
	enToken := findViewNode(vEn.GetDocument().GetRoot(), "gh-token-badge")
	if zhToken.GetText() != "已配置令牌" || enToken.GetText() != "Token configured" {
		t.Fatalf("unexpected token badge texts: zh=%q en=%q", zhToken.GetText(), enToken.GetText())
	}
	zhFilter := findViewNode(vZh.GetDocument().GetRoot(), "gh-filter-select")
	enFilter := findViewNode(vEn.GetDocument().GetRoot(), "gh-filter-select")
	if !strings.Contains(zhFilter.GetPropsJson(), "状态：开放中") || !strings.Contains(enFilter.GetPropsJson(), "Status: Open") {
		t.Fatalf("unexpected filter select props: zh=%s en=%s", zhFilter.GetPropsJson(), enFilter.GetPropsJson())
	}

	// 2. InvokeAction 内部递归 GetView 必须透传 Locale（不退回默认语种）。
	refreshZh, err := p.Server().InvokeAction(baseCtx, &pluginv1.InvokeActionRequest{
		ViewId:   "main",
		ActionId: "refresh",
		Locale:   "zh-CN",
	})
	if err != nil || !refreshZh.GetOk() || refreshZh.GetUpdatedDocument() == nil {
		t.Fatalf("InvokeAction(refresh, zh-CN) failed: %+v err=%v", refreshZh, err)
	}
	if node := findViewNode(refreshZh.GetUpdatedDocument().GetRoot(), "gh-token-badge"); node.GetText() != "已配置令牌" {
		t.Fatalf("InvokeAction(refresh, zh-CN) lost locale: badge=%q", node.GetText())
	}
	refreshEn, err := p.Server().InvokeAction(baseCtx, &pluginv1.InvokeActionRequest{
		ViewId:   "main",
		ActionId: "refresh",
		Locale:   "en-US",
	})
	if err != nil || !refreshEn.GetOk() || refreshEn.GetUpdatedDocument() == nil {
		t.Fatalf("InvokeAction(refresh, en-US) failed: %+v err=%v", refreshEn, err)
	}
	if node := findViewNode(refreshEn.GetUpdatedDocument().GetRoot(), "gh-token-badge"); node.GetText() != "Token configured" {
		t.Fatalf("InvokeAction(refresh, en-US) lost locale: badge=%q", node.GetText())
	}
	if refreshZh.GetUpdatedDocument().GetLayoutHash() == refreshEn.GetUpdatedDocument().GetLayoutHash() {
		t.Fatalf("InvokeAction updated document layout_hash must differ across locales")
	}

	// 3. ResolveLinkCard 字段标签双语。
	lcZh, err := p.Server().ResolveLinkCard(baseCtx, &pluginv1.ResolveLinkCardRequest{
		Url:    "https://github.com/momentstream/billing-service/pull/251",
		Locale: "zh-CN",
	})
	lcEn, err2 := p.Server().ResolveLinkCard(baseCtx, &pluginv1.ResolveLinkCardRequest{
		Url:    "https://github.com/momentstream/billing-service/pull/251",
		Locale: "en-US",
	})
	if err != nil || err2 != nil || lcZh.GetCard().GetFields()[0].GetLabel() != "分支" || lcEn.GetCard().GetFields()[0].GetLabel() != "Branch" {
		t.Fatalf("ResolveLinkCard bilingual fields mismatch: zh=%+v en=%+v", lcZh.GetCard().GetFields(), lcEn.GetCard().GetFields())
	}

	// 4. ListSlashCommands / InvokeSlashCommand / CompletePluginMention / ResolvePluginMention / SuggestCommitMessage 双语。
	cmdsZh, _ := p.Server().ListSlashCommands(baseCtx, &pluginv1.ListSlashCommandsRequest{Locale: "zh-CN"})
	cmdsEn, _ := p.Server().ListSlashCommands(baseCtx, &pluginv1.ListSlashCommandsRequest{Locale: "en-US"})
	if cmdsZh.GetCommands()[0].GetArgumentHint() != "[编号]" || cmdsEn.GetCommands()[0].GetArgumentHint() != "[number]" {
		t.Fatalf("ListSlashCommands bilingual mismatch: zh=%+v en=%+v", cmdsZh.GetCommands()[0], cmdsEn.GetCommands()[0])
	}

	slashZh, _ := p.Server().InvokeSlashCommand(baseCtx, &pluginv1.InvokeSlashCommandRequest{Command: "pr", Arguments: "251", Locale: "zh-CN"})
	slashEn, _ := p.Server().InvokeSlashCommand(baseCtx, &pluginv1.InvokeSlashCommandRequest{Command: "pr", Arguments: "251", Locale: "en-US"})
	if !strings.Contains(slashZh.GetOutputMarkdown(), "状态：") || !strings.Contains(slashEn.GetOutputMarkdown(), "State:") {
		t.Fatalf("InvokeSlashCommand bilingual mismatch: zh=%q en=%q", slashZh.GetOutputMarkdown(), slashEn.GetOutputMarkdown())
	}

	mZh, _ := p.Server().CompletePluginMention(baseCtx, &pluginv1.CompletePluginMentionRequest{Query: "251", Locale: "zh-CN"})
	mEn, _ := p.Server().CompletePluginMention(baseCtx, &pluginv1.CompletePluginMentionRequest{Query: "251", Locale: "en-US"})
	if len(mZh.GetCandidates()) == 0 || len(mEn.GetCandidates()) == 0 {
		t.Fatalf("CompletePluginMention returned empty candidates")
	}
	resZh, _ := p.Server().ResolvePluginMention(baseCtx, &pluginv1.ResolvePluginMentionRequest{MentionId: mZh.GetCandidates()[0].GetId(), Locale: "zh-CN"})
	resEn, _ := p.Server().ResolvePluginMention(baseCtx, &pluginv1.ResolvePluginMentionRequest{MentionId: mEn.GetCandidates()[0].GetId(), Locale: "en-US"})
	if !strings.Contains(resZh.GetPreviewMarkdown(), "分支：") || !strings.Contains(resEn.GetPreviewMarkdown(), "Branch:") {
		t.Fatalf("ResolvePluginMention bilingual mismatch: zh=%q en=%q", resZh.GetPreviewMarkdown(), resEn.GetPreviewMarkdown())
	}

	cmZh, _ := p.Server().SuggestCommitMessage(baseCtx, &pluginv1.SuggestCommitMessageRequest{
		MountAlias:   "billing",
		Branch:       "feat/251-test",
		ChangedPaths: []string{"a.go", "b.go"},
		Locale:       "zh-CN",
	})
	cmEn, _ := p.Server().SuggestCommitMessage(baseCtx, &pluginv1.SuggestCommitMessageRequest{
		MountAlias:   "billing",
		Branch:       "feat/251-test",
		ChangedPaths: []string{"a.go", "b.go"},
		Locale:       "en-US",
	})
	if !strings.Contains(cmZh.GetSubject(), "更新 a.go") || !strings.Contains(cmEn.GetSubject(), "update a.go") {
		t.Fatalf("SuggestCommitMessage bilingual mismatch: zh=%q en=%q", cmZh.GetSubject(), cmEn.GetSubject())
	}

	// 5. req.Locale 为空时回落 ctx 中的 pluginsdk.LocaleFromContext(ctx)。
	ctxZh := pluginsdk.WithLocale(baseCtx, pluginsdk.LocaleZhCN)
	ctxEn := pluginsdk.WithLocale(baseCtx, pluginsdk.LocaleEnUS)
	vCtxZh, _ := p.Server().GetView(ctxZh, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact"})
	vCtxEn, _ := p.Server().GetView(ctxEn, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact"})
	if findViewNode(vCtxZh.GetDocument().GetRoot(), "gh-token-badge").GetText() != "已配置令牌" ||
		findViewNode(vCtxEn.GetDocument().GetRoot(), "gh-token-badge").GetText() != "Token configured" {
		t.Fatalf("context locale fallback mismatch")
	}
}
