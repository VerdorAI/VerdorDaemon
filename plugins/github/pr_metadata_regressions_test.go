package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"github.com/cli/go-gh/v2/pkg/api"
)

func TestCarbonAudit_ManifestRegistersRunLinksAndStackRunViews(t *testing.T) {
	raw := string(ManifestRaw())
	for _, want := range []string{
		`"id": "verdor-github-run"`,
		`actions/runs/{runId}`,
		`"viewId": "stack-*"`,
		`"viewId": "run-*"`,
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest.json missing required declaration %s", want)
		}
	}
}

func TestCarbonAudit_CrossForkMergeNeverDeletesUpstreamBranch(t *testing.T) {
	p := NewPlugin()
	deletedRef := false
	mock := &mockHostClient{
		token:      "ghp_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			m := req.GetMethod()
			switch {
			case m == http.MethodGet && strings.Contains(u, "/pulls/55"):
				// 跨 Fork PR：源仓库为 contributor/VerdorDaemon，分支名与上游 develop 同名
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":55,"head":{"ref":"develop","repo":{"full_name":"contributor/VerdorDaemon"}},"base":{"ref":"develop"}}`),
				}
			case m == http.MethodPut && strings.Contains(u, "/pulls/55/merge"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"sha":"abc","merged":true}`)}
			case m == http.MethodDelete && strings.Contains(u, "/git/refs/heads/"):
				deletedRef = true
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNoContent}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{}`)}
			}
		},
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
	res, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-VerdorAI/VerdorDaemon#55:rail",
		ActionId:    "merge_pull_request",
		PayloadJson: `{"mergeMethod":"squash","deleteBranch":true,"headRef":"develop"}`,
	})
	if err != nil || !res.GetOk() {
		t.Fatalf("merge_pull_request failed: resp=%+v err=%v", res, err)
	}
	if deletedRef || strings.Contains(res.GetResultJson(), `"branchDeleted":true`) {
		t.Fatalf("cross-fork PR must NEVER delete upstream branch, deletedRef=%v result=%s", deletedRef, res.GetResultJson())
	}
}

func TestCarbonAudit_TeamOnlyReviewerRemovalSendsEmptyReviewersArrayAndRerunHandles201EmptyBody(t *testing.T) {
	p := NewPlugin()
	var deleteBody string
	mock := &mockHostClient{
		token:      "ghp_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			m := req.GetMethod()
			switch {
			case m == http.MethodDelete && strings.Contains(u, "/requested_reviewers"):
				deleteBody = string(req.GetBody())
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{}`)}
			case m == http.MethodPost && strings.Contains(u, "/actions/runs/9001/rerun"):
				// 真实 GitHub Actions rerun 返回 201 且 0 字节空响应体
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: nil}
			case m == http.MethodGet && strings.Contains(u, "/pulls/42"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"number":42,"body":"No closing keywords here"}`)}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{}`)}
			}
		},
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. 仅移除团队审阅者时必须带 `"reviewers":[]`
	revRes, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-VerdorAI/VerdorDaemon#42:rail",
		ActionId:    "update_entity_reviewers",
		PayloadJson: `{"removeTeams":["VerdorAI/core"]}`,
	})
	if err != nil || !revRes.GetOk() {
		t.Fatalf("team-only reviewer removal failed: %+v err=%v", revRes, err)
	}
	if !strings.Contains(deleteBody, `"reviewers":[]`) || !strings.Contains(deleteBody, `"team_reviewers":["core"]`) {
		t.Fatalf("DELETE requested_reviewers body must include reviewers:[] and team_reviewers, got %s", deleteBody)
	}

	// 2. rerun_workflow_run 201 空体成功且 Toast 含 #9001
	rerunRes, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-VerdorAI/VerdorDaemon#42",
		ActionId:    "rerun_workflow_run",
		PayloadJson: `{"runId":9001}`,
	})
	if err != nil || !rerunRes.GetOk() {
		t.Fatalf("rerun_workflow_run failed on 201 empty body: %+v err=%v", rerunRes, err)
	}
	if len(mock.uiEffects) == 0 || !strings.Contains(mock.uiEffects[len(mock.uiEffects)-1].GetToastMessage(), "#9001") {
		t.Fatalf("expected rerun toast to contain #9001, got %+v", mock.uiEffects)
	}

	// 3. 解绑非正文关键字关联的 Issue 不应假成功
	unlinkRes, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-VerdorAI/VerdorDaemon#42:rail",
		ActionId:    "link_development_issue",
		PayloadJson: `{"issueNumber":88,"linked":false}`,
	})
	if err != nil || unlinkRes.GetOk() {
		t.Fatalf("unlinking web-only issue must return Ok=false with guidance, got %+v err=%v", unlinkRes, err)
	}
}

func TestCarbonAudit_GraphQLPartialErrorPathScopingAndCodeOwnersEdgeCases(t *testing.T) {
	// 1. 严格校验 GraphQL 局部错误路径：拒绝核心 timelineItems 或 CheckRun.status，放行 projectItems 与 author.status
	makeGQLErr := func(errType string, path ...any) error {
		return &api.GraphQLError{Errors: []api.GraphQLErrorItem{{Type: errType, Path: path}}}
	}
	if !isIgnorablePartialGraphQLError(makeGQLErr("INSUFFICIENT_SCOPES", "repository", "pullRequest", "projectItems")) {
		t.Fatalf("projectItems INSUFFICIENT_SCOPES should be ignorable")
	}
	if !isIgnorablePartialGraphQLError(makeGQLErr("FORBIDDEN", "repository", "pullRequest", "author", "status")) {
		t.Fatalf("author.status should be ignorable")
	}
	if isIgnorablePartialGraphQLError(makeGQLErr("FORBIDDEN", "repository", "pullRequest", "timelineItems")) {
		t.Fatalf("core timelineItems FORBIDDEN must NOT be ignored")
	}
	if isIgnorablePartialGraphQLError(makeGQLErr("FORBIDDEN", "repository", "pullRequest", "commits", "nodes", 0, "commit", "statusCheckRollup", "contexts", "nodes", 0, "status")) {
		t.Fatalf("CheckRun.status must NOT be ignored by user status rule")
	}

	// 2. CODEOWNERS：无尾斜杠目录规则 + 邮箱归属不清空上层规则 + 多 ** 线性性能
	raw := strings.Join([]string{
		"* @global-owner",
		"/apps @app-team",
		"docs/* docs@example.com",
		"a/**/**/**/**/**/**/z.go @deep-owner",
	}, "\n")
	rules := parseCodeOwnersFile(raw)
	lookup, _ := matchCodeOwners(rules, []string{
		"apps/web/index.ts",
		"docs/readme.md",
		"a/1/2/3/4/5/6/7/8/9/10/11/12/z.go",
	})
	if strings.Join(lookup["app-team"], ",") != "apps/web/index.ts" {
		t.Fatalf("un-slashed directory rule /apps should match subtree, got %+v", lookup)
	}
	if strings.Join(lookup["global-owner"], ",") != "docs/readme.md" {
		t.Fatalf("email-only rule must not erase inherited * @global-owner, got %+v", lookup)
	}
	if strings.Join(lookup["deep-owner"], ",") != "a/1/2/3/4/5/6/7/8/9/10/11/12/z.go" {
		t.Fatalf("multi-globstar pattern should match cleanly, got %+v", lookup)
	}

	// 3. updateClosingIssueReferenceInBodyWithRepo 兼容冒号、全限定 owner/repo#N 与完整 URL
	for _, sample := range []string{
		"Fix bug\n\nCloses: #88",
		"Fix bug\n\nFixes VerdorAI/VerdorDaemon#88",
		"Fix bug\n\nResolves https://github.com/VerdorAI/VerdorDaemon/issues/88",
	} {
		out := updateClosingIssueReferenceInBodyWithRepo(sample, "VerdorAI/VerdorDaemon", 88, false)
		if out != "Fix bug" {
			t.Fatalf("expected clean unlink for %q, got %q", sample, out)
		}
	}
}

func TestCarbonAudit_CrossForkPRDeploymentsIgnoreUpstreamMainBranch(t *testing.T) {
	p := NewPlugin()
	mock := &mockHostClient{
		token:      "ghp_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusOK,
				Body: []byte(`{"data":{"repository":{
					"deployments":{"nodes":[{"commitOid":"upstream-main-sha","environment":"production","state":"ACTIVE","ref":{"name":"main"}}]},
					"pullRequest":{
						"id":"PR_9","number":9,"title":"Fork PR","body":"","state":"OPEN","isDraft":false,"merged":false,
						"isCrossRepository":true,"headRepository":{"nameWithOwner":"forker/VerdorDaemon"},
						"headRefName":"main","headRefOid":"fork-head-sha","baseRefName":"main",
						"author":{"login":"forker"},"comments":{"totalCount":0,"nodes":[]},"reviewThreads":{"nodes":[]},"commits":{"nodes":[]},
						"timelineItems":{"totalCount":0,"pageInfo":{"hasNextPage":false},"nodes":[]}
					}
				}}}`),
			}
		},
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))
	resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#9:discussion"})
	if err != nil || resp.GetErrorMessage() != "" {
		t.Fatalf("QueryData failed: %+v err=%v", resp, err)
	}
	var payload struct {
		Deployments []ghDeploymentItem `json:"deployments"`
		Lifecycle   *ghPRLifecycleInfo `json:"lifecycle"`
	}
	if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if len(payload.Deployments) != 0 {
		t.Fatalf("cross-fork PR from fork:main must NOT match upstream main production deployment, got %+v", payload.Deployments)
	}
	if payload.Lifecycle == nil || !payload.Lifecycle.IsCrossRepository {
		t.Fatalf("expected isCrossRepository=true in lifecycle, got %+v", payload.Lifecycle)
	}
}

func TestBoardStatus_ColoredIconsAuthorCIAndDuplicateHealing(t *testing.T) {
	p := NewPlugin()
	mock := &mockHostClient{
		token:      "ghp_board_tok",
		remoteHost: "github.com",
		remoteSlug: "momentstream/switchboard",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.Contains(u, "/issues/607"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":607,"title":"feat(media): dual path","state":"open","user":{"login":"xiaolfeng"},"pull_request":{"url":"https://api.github.com/repos/momentstream/switchboard/pulls/607"}}`),
				}
			case strings.Contains(u, "/pulls/607"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":607,"title":"feat(media): dual path","state":"open","draft":false,"user":{"login":"xiaolfeng"},"head":{"ref":"feat/media","sha":"sha607"},"base":{"ref":"main"},"html_url":"https://github.com/momentstream/switchboard/pull/607"}`),
				}
			case strings.Contains(u, "/commits/sha607/check-runs"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"total_count":2,"check_runs":[{"id":1,"name":"test","status":"completed","conclusion":"success"},{"id":2,"name":"lint","status":"completed","conclusion":"success"}]}`),
				}
			case strings.Contains(u, "/pulls/606"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":606,"title":"feat(kling): draft","state":"open","draft":true,"user":{"login":"konata"},"head":{"ref":"feat/kling","sha":"sha606"},"base":{"ref":"main"}}`),
				}
			case strings.Contains(u, "/commits/sha606/check-runs"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"total_count":0,"check_runs":[]}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{}`)}
			}
		},
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 预置重复登记（旧 issue:607 + 正常 pr:607）与草稿 pr:606
	_ = p.saveBoardSessionState(ctx, hc, "sess-dup", storedBoardSessionState{
		Tracks: []storedBoardTrack{
			{ItemID: "issue:momentstream/switchboard#607", Kind: "issue", Owner: "momentstream", Repo: "switchboard", Number: 607, TrackSource: "manual", UpdatedUnixMs: 200},
			{ItemID: "pr:momentstream/switchboard#607", Kind: "pr", Owner: "momentstream", Repo: "switchboard", Number: 607, TrackSource: "mcp", UpdatedUnixMs: 100},
			{ItemID: "pr:momentstream/switchboard#606", Kind: "pr", Owner: "momentstream", Repo: "switchboard", Number: 606, TrackSource: "manual", UpdatedUnixMs: 150},
		},
	})

	resp, err := p.Server().GetBoardStatus(ctx, &pluginv1.GetBoardStatusRequest{SessionId: "sess-dup", Locale: "zh-CN"})
	if err != nil {
		t.Fatalf("GetBoardStatus failed: %v", err)
	}
	if len(resp.GetItems()) != 2 {
		t.Fatalf("expected duplicate issue#607 + pr#607 healed & deduped into 2 items, got %d: %+v", len(resp.GetItems()), resp.GetItems())
	}
	pr607 := resp.GetItems()[0]
	if pr607.GetIcon() != "pr-open" || pr607.GetValue() != "✓ 2/2" || !strings.Contains(pr607.GetDetail(), "@xiaolfeng") {
		t.Fatalf("unexpected PR #607 board item: icon=%q value=%q detail=%q", pr607.GetIcon(), pr607.GetValue(), pr607.GetDetail())
	}
	pr606 := resp.GetItems()[1]
	if pr606.GetIcon() != "pr-draft" || pr606.GetValue() != "" || !strings.Contains(pr606.GetDetail(), "@konata") {
		t.Fatalf("draft PR with no CI must omit redundant status label and show author: icon=%q value=%q detail=%q", pr606.GetIcon(), pr606.GetValue(), pr606.GetDetail())
	}
}
