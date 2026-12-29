package github

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestDetectPRStacksTopologyAndCycleSafety(t *testing.T) {
	t.Parallel()

	prs := []ghPullRequest{
		// 线性三层 Stack：main ← #101 ← #102 ← #103
		{Number: 101, Title: "feat: base schema", State: "open", Head: ghBranchRef{Ref: "stack/1-schema"}, Base: ghBranchRef{Ref: "main"}, UpdatedAt: "2026-04-19T08:00:00Z"},
		{Number: 102, Title: "feat: api layer", State: "open", Head: ghBranchRef{Ref: "stack/2-api"}, Base: ghBranchRef{Ref: "stack/1-schema"}, UpdatedAt: "2026-04-19T09:00:00Z"},
		{Number: 103, Title: "feat: ui panel", State: "open", Draft: true, Head: ghBranchRef{Ref: "stack/3-ui"}, Base: ghBranchRef{Ref: "stack/2-api"}, UpdatedAt: "2026-04-19T10:00:00Z"},
		// 独立单 PR（不属于任何 Stack）
		{Number: 200, Title: "chore: standalone", State: "open", Head: ghBranchRef{Ref: "chore/solo"}, Base: ghBranchRef{Ref: "main"}, UpdatedAt: "2026-04-19T11:00:00Z"},
		// 异常成环 PR（A -> B -> A），须环路安全不崩溃且不形成非法根栈
		{Number: 301, Title: "loop A", State: "open", Head: ghBranchRef{Ref: "loop-a"}, Base: ghBranchRef{Ref: "loop-b"}},
		{Number: 302, Title: "loop B", State: "open", Head: ghBranchRef{Ref: "loop-b"}, Base: ghBranchRef{Ref: "loop-a"}},
	}

	stacks := detectPRStacks(prs, "stack/2-api", "")
	if len(stacks) != 2 {
		// #101->#102->#103 与防环破开后的 #301->#302（#302 不会连回 #301）
		t.Fatalf("expected 2 cycle-safe stacks, got %d (%+v)", len(stacks), stacks)
	}
	top := stacks[0]
	if top.RootNumber != 101 || len(top.Layers) != 3 || !top.ContainsCurrentBranch {
		t.Fatalf("expected current-branch 3-PR stack rooted at #101 first, got %+v", top)
	}
	if top.ChainSummary != "#101 → #102 → #103" || top.BaseBranch != "main" {
		t.Fatalf("unexpected stack summary: %+v", top)
	}
	mermaid := buildStackMermaidDiagram(top)
	for _, must := range []string{"flowchart LR", `base(["main"])`, "base --> pr_101", "pr_101 --> pr_102", "pr_102 --> pr_103"} {
		if !strings.Contains(mermaid, must) {
			t.Fatalf("expected stack mermaid to contain %q, got:\n%s", must, mermaid)
		}
	}
}

func TestStacksAndActionsRootTabsBoardDefaultAndDetailWorkbenches(t *testing.T) {
	t.Parallel()

	wfYAML := base64.StdEncoding.EncodeToString([]byte(`
name: CI
jobs:
  lint:
    name: Lint
    runs-on: ubuntu-latest
  test:
    name: Test
    needs: lint
    runs-on: ubuntu-latest
`))

	var lastRunsQuery url.Values
	mock := &mockHostClient{
		token:      "ghp_stack_action_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		accountMeta: &pluginv1.PluginAuthAccountMeta{
			Provider: "github", Host: "github.com", AccountLogin: "xiao_lfeng", AuthMethod: "oauth_device",
		},
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.Contains(u, "/pulls?"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`[
						{"number":101,"title":"feat: stack base","state":"open","user":{"login":"xiao_lfeng"},"head":{"ref":"stack/base","sha":"sha101"},"base":{"ref":"main"},"updated_at":"2026-04-19T08:00:00Z"},
						{"number":102,"title":"feat: stack child","state":"open","user":{"login":"xiao_lfeng"},"head":{"ref":"stack/child","sha":"sha102"},"base":{"ref":"stack/base"},"updated_at":"2026-04-19T09:00:00Z"},
						{"number":201,"title":"feat: other stack base","state":"open","user":{"login":"alice"},"head":{"ref":"other/1","sha":"sha201"},"base":{"ref":"main"},"updated_at":"2026-04-19T07:00:00Z"},
						{"number":202,"title":"feat: other stack top","state":"open","user":{"login":"alice"},"head":{"ref":"other/2","sha":"sha202"},"base":{"ref":"other/1"},"updated_at":"2026-04-19T07:30:00Z"}
					]`),
				}
			case strings.Contains(u, "/pulls/102"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":102,"title":"feat: stack child","state":"open","user":{"login":"xiao_lfeng"},"head":{"ref":"stack/child","sha":"sha102"},"base":{"ref":"stack/base"},"updated_at":"2026-04-19T09:00:00Z"}`),
				}
			case strings.Contains(u, "/pulls/101"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":101,"title":"feat: stack base","state":"open","user":{"login":"xiao_lfeng"},"head":{"ref":"stack/base","sha":"sha101"},"base":{"ref":"main"},"updated_at":"2026-04-19T08:00:00Z"}`),
				}
			case strings.Contains(u, "/actions/runs/9001/jobs"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"total_count":2,"jobs":[
						{"id":701,"run_id":9001,"workflow_name":"CI","name":"Lint","status":"completed","conclusion":"success","steps":[{"number":1,"name":"Checkout","status":"completed","conclusion":"success"}]},
						{"id":702,"run_id":9001,"workflow_name":"CI","name":"Test","status":"in_progress","steps":[{"number":1,"name":"Run go test","status":"in_progress"}]}
					]}`),
				}
			case strings.Contains(u, "/actions/runs/9001"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"id":9001,"name":"CI","display_title":"feat: stack child","path":".github/workflows/ci.yml","event":"pull_request","status":"in_progress","run_number":42,"head_branch":"stack/child","head_sha":"sha102","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001","actor":{"login":"xiao_lfeng"},"updated_at":"2026-04-19T10:00:00Z"}`),
				}
			case strings.Contains(u, "/actions/runs?"):
				parsedURL, _ := url.Parse(u)
				lastRunsQuery = parsedURL.Query()
				if parsedURL.Query().Get("head_sha") == "sha102" {
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusOK,
						Body:       []byte(`{"total_count":1,"workflow_runs":[{"id":9001,"name":"CI","display_title":"feat: stack child","path":".github/workflows/ci.yml","event":"pull_request","status":"in_progress","run_number":42,"head_branch":"stack/child","head_sha":"sha102","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001","actor":{"login":"xiao_lfeng"},"updated_at":"2026-04-19T10:00:00Z"}]}`),
					}
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"total_count":2,"workflow_runs":[` +
						`{"id":9001,"name":"CI","display_title":"feat: stack child","path":".github/workflows/ci.yml","event":"pull_request","status":"in_progress","run_number":42,"head_branch":"stack/child","head_sha":"sha102","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001","actor":{"login":"xiao_lfeng"},"updated_at":"2026-04-19T10:00:00Z"},` +
						`{"id":9002,"name":"Release","display_title":"chore: release","path":".github/workflows/release.yml","event":"push","status":"completed","conclusion":"failure","run_number":41,"head_branch":"main","head_sha":"sha999","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/9002","actor":{"login":"alice"},"updated_at":"2026-04-19T09:00:00Z"}` +
						`]}`),
				}
			case strings.Contains(u, "/contents/.github/workflows/ci.yml"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"encoding":"base64","content":"` + wfYAML + `"}`),
				}
			case strings.Contains(u, "/actions/jobs/702/logs"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			case strings.Contains(u, "/actions/jobs/702"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"id":702,"run_id":9001,"workflow_name":"CI","name":"Test","status":"in_progress","steps":[{"number":1,"name":"Run go test","status":"in_progress"}]}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	host := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), host), pluginsdk.LocaleZhCN)

	// 1. 登记 PR #102 到 sess-sa 看板后，留空查询 repo:stacks 仅返回包含 #102 的 Stack（#101 → #102），且排除 #201 → #202。
	trPR, err := p.Server().TrackBoardStatus(ctx, &pluginv1.TrackBoardStatusRequest{
		SessionId:    "sess-sa",
		CanonicalUrl: "https://github.com/VerdorAI/VerdorDaemon/pull/102",
		Source:       "manual",
	})
	if err != nil || !trPR.GetOk() {
		t.Fatalf("TrackBoardStatus(PR #102) failed: %+v err=%v", trPR, err)
	}

	stackBoardResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-sa",
		DataKey:    "repo:stacks",
		ParamsJson: `{"q":""}`,
	})
	if err != nil || stackBoardResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(repo:stacks board) failed: %+v err=%v", stackBoardResp, err)
	}
	var stackBoardPayload struct {
		QueryMode string           `json:"queryMode"`
		Items     []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(stackBoardResp.GetPayloadJson()), &stackBoardPayload)
	if stackBoardPayload.QueryMode != "board" || len(stackBoardPayload.Items) != 1 || int(stackBoardPayload.Items[0]["number"].(float64)) != 101 {
		t.Fatalf("expected 1 board-matched stack rooted at #101, got %+v", stackBoardPayload)
	}

	// is:open 返回全部 2 个开放 Stack。
	stackOpenResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-sa",
		DataKey:    "repo:stacks",
		ParamsJson: `{"q":"is:open"}`,
	})
	if err != nil || stackOpenResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(repo:stacks is:open) failed: %+v err=%v", stackOpenResp, err)
	}
	var stackOpenPayload struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(stackOpenResp.GetPayloadJson()), &stackOpenPayload)
	if len(stackOpenPayload.Items) != 2 {
		t.Fatalf("expected 2 open stacks, got %+v", stackOpenPayload.Items)
	}

	// 2. Stack 两栏详情视图与 stack:<slug>#101:layers 切片（Mermaid 拓扑 + 可点击 PR 列表）。
	stackSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "stack-VerdorAI/VerdorDaemon#101", Slot: "sheet"})
	stackRail, err2 := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "stack-VerdorAI/VerdorDaemon#101:rail", Slot: "compact"})
	if err != nil || err2 != nil || findViewNode(stackSheet.GetDocument().GetRoot(), "gh-stack-mermaid-diagram") == nil || findViewNode(stackRail.GetDocument().GetRoot(), "gh-stack-rail-layers") == nil {
		t.Fatalf("stack two-column view failed: err=%v err2=%v", err, err2)
	}
	layersResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "stack:VerdorAI/VerdorDaemon#101:layers"})
	if err != nil || !strings.Contains(layersResp.GetPayloadJson(), "flowchart LR") || !strings.Contains(layersResp.GetPayloadJson(), "[1/2]") {
		t.Fatalf("unexpected stack layers slice: %s err=%v", layersResp.GetPayloadJson(), err)
	}

	// 3. Action 留空默认视图自动聚合看板 PR #102 head SHA（sha102）的运行记录 #9001；is:failure 仅返回失败运行 #9002。
	actBoardResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-sa",
		DataKey:    "repo:actions",
		ParamsJson: `{"q":""}`,
	})
	if err != nil || actBoardResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(repo:actions board) failed: %+v err=%v", actBoardResp, err)
	}
	var actBoardPayload struct {
		QueryMode string           `json:"queryMode"`
		Items     []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(actBoardResp.GetPayloadJson()), &actBoardPayload)
	if actBoardPayload.QueryMode != "board" || len(actBoardPayload.Items) != 1 || int64(actBoardPayload.Items[0]["runId"].(float64)) != 9001 {
		t.Fatalf("expected 1 board-linked action run #9001, got %+v", actBoardPayload)
	}

	actFailResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-sa",
		DataKey:    "repo:actions",
		ParamsJson: `{"q":"is:failure"}`,
	})
	if err != nil || actFailResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(repo:actions is:failure) failed: %+v err=%v", actFailResp, err)
	}
	if lastRunsQuery.Get("status") != "failure" {
		t.Fatalf("expected status=failure forwarded to /actions/runs, got %v", lastRunsQuery)
	}
	var actFailPayload struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(actFailResp.GetPayloadJson()), &actFailPayload)
	if len(actFailPayload.Items) != 1 || int64(actFailPayload.Items[0]["runId"].(float64)) != 9002 {
		t.Fatalf("expected only failed run #9002, got %+v", actFailPayload.Items)
	}

	// 4. Action Run 两栏工作台（流程图 + 5s 实时日志）+ 看板登记与链接卡片解析。
	runSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "run-VerdorAI/VerdorDaemon#9001", Slot: "sheet"})
	runRail, err2 := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "run-VerdorAI/VerdorDaemon#9001:rail", Slot: "compact"})
	if err != nil || err2 != nil {
		t.Fatalf("run two-column views failed: err=%v err2=%v", err, err2)
	}
	wbNode := findViewNode(runSheet.GetDocument().GetRoot(), "gh-run-workbench")
	if wbNode == nil || !strings.Contains(wbNode.GetPropsJson(), `"variant":"workbench"`) || !strings.Contains(wbNode.GetPropsJson(), `run:VerdorAI/VerdorDaemon#9001:job_log:`) {
		t.Fatalf("unexpected run workbench node: %+v", wbNode)
	}
	if findViewNode(runRail.GetDocument().GetRoot(), "gh-run-rail-jobs") == nil {
		t.Fatal("expected gh-run-rail-jobs in run :rail")
	}

	jobsResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#9001:jobs"})
	if err != nil || jobsResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(run:jobs) failed: %+v err=%v", jobsResp, err)
	}
	if !strings.Contains(jobsResp.GetPayloadJson(), `"dependsOn":["701"]`) || !strings.Contains(jobsResp.GetPayloadJson(), `"hasActiveChecks":true`) {
		t.Fatalf("expected DAG dependsOn=[701] and hasActiveChecks=true, got %s", jobsResp.GetPayloadJson())
	}

	logResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#9001:job_log:702"})
	if err != nil || logResp.GetStaleAfterMs() != activeJobLogPollMs || !strings.Contains(logResp.GetPayloadJson(), `"nextIntervalMs":5000`) {
		t.Fatalf("expected 5s live polling on active job_log, got stale=%d payload=%s err=%v", logResp.GetStaleAfterMs(), logResp.GetPayloadJson(), err)
	}

	trRun, err := p.Server().TrackBoardStatus(ctx, &pluginv1.TrackBoardStatusRequest{
		SessionId:    "sess-run-only",
		CanonicalUrl: "https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001",
		Source:       "manual",
	})
	if err != nil || !trRun.GetOk() || trRun.GetItem().GetOpenViewId() != "run-VerdorAI/VerdorDaemon#9001" {
		t.Fatalf("TrackBoardStatus(run) failed: %+v err=%v", trRun, err)
	}
	lcResp, err := p.Server().ResolveLinkCard(ctx, &pluginv1.ResolveLinkCardRequest{
		Url: "https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001",
	})
	if err != nil || !lcResp.GetMatched() || lcResp.GetCard().GetOpenViewId() != "run-VerdorAI/VerdorDaemon#9001" {
		t.Fatalf("ResolveLinkCard(run) failed: %+v err=%v", lcResp, err)
	}
}
