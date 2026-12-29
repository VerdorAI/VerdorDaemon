package github

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestParseWorkflowYAMLJobsAndResolveDependencies(t *testing.T) {
	t.Parallel()

	yamlSrc := `
name: CI Pipeline
on: [pull_request]
jobs:
  lint:
    name: "Lint & Format"
    runs-on: ubuntu-latest
  build:
    name: Build (${{ matrix.os }})
    needs: lint # scalar need with comment
    runs-on: ubuntu-latest
  test:
    name: Test Suite
    needs: [lint, build]
    runs-on: ubuntu-latest
  deploy:
    name: Release Preview
    needs:
      - test
      - build
    runs-on: ubuntu-latest
`
	parsed := parseWorkflowYAMLJobs(yamlSrc)
	if len(parsed) != 4 {
		t.Fatalf("expected 4 parsed YAML jobs, got %d (%+v)", len(parsed), parsed)
	}
	if parsed[0].Key != "lint" || parsed[0].Name != "Lint & Format" || len(parsed[0].Needs) != 0 {
		t.Fatalf("unexpected lint job: %+v", parsed[0])
	}
	if parsed[1].Key != "build" || len(parsed[1].Needs) != 1 || parsed[1].Needs[0] != "lint" {
		t.Fatalf("unexpected build job: %+v", parsed[1])
	}
	if parsed[2].Key != "test" || len(parsed[2].Needs) != 2 || parsed[2].Needs[0] != "lint" || parsed[2].Needs[1] != "build" {
		t.Fatalf("unexpected test job: %+v", parsed[2])
	}
	if parsed[3].Key != "deploy" || len(parsed[3].Needs) != 2 || parsed[3].Needs[0] != "test" || parsed[3].Needs[1] != "build" {
		t.Fatalf("unexpected deploy job: %+v", parsed[3])
	}

	nodes := []sliceWorkflowNode{
		{ID: "101", Name: "Lint & Format"},
		{ID: "102", Name: "Build (ubuntu-latest)"},
		{ID: "103", Name: "Build (macos-14)"},
		{ID: "104", Name: "Test Suite / unit"},
		{ID: "105", Name: "Release Preview"},
	}
	resolveWorkflowJobDependencies(nodes, parsed)

	if len(nodes[0].DependsOn) != 0 {
		t.Fatalf("lint should have no deps, got %v", nodes[0].DependsOn)
	}
	if len(nodes[1].DependsOn) != 1 || nodes[1].DependsOn[0] != "101" {
		t.Fatalf("matrix build-ubuntu should depend on lint(101), got %v", nodes[1].DependsOn)
	}
	if len(nodes[2].DependsOn) != 1 || nodes[2].DependsOn[0] != "101" {
		t.Fatalf("matrix build-macos should depend on lint(101), got %v", nodes[2].DependsOn)
	}
	// test depends on lint (101) + both matrix build nodes (102, 103)
	if len(nodes[3].DependsOn) != 3 {
		t.Fatalf("reusable/prefixed test should depend on [101, 102, 103], got %v", nodes[3].DependsOn)
	}
	if len(nodes[4].DependsOn) != 3 {
		t.Fatalf("deploy should depend on [104, 102, 103], got %v", nodes[4].DependsOn)
	}
}

func TestClipActionLogTailPreservingHead(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	sb.WriteString("2026-04-19T10:00:00Z HEADER_START_LINE\n")
	for i := 0; i < 4000; i++ {
		sb.WriteString("2026-04-19T10:00:01Z middle verbose build output line 0123456789abcdef\n")
	}
	sb.WriteString("2026-04-19T10:05:00Z ##[error]FINAL_FAILURE_ROOT_CAUSE\n")

	clipped, truncated := clipActionLogTailPreservingHead(sb.String(), 16*1024, 2*1024)
	if !truncated {
		t.Fatalf("expected log to be truncated")
	}
	if len(clipped) > 16*1024+128 {
		t.Fatalf("clipped log too large: %d bytes", len(clipped))
	}
	if !strings.Contains(clipped, "HEADER_START_LINE") {
		t.Fatalf("expected clipped log to preserve head")
	}
	if !strings.Contains(clipped, "FINAL_FAILURE_ROOT_CAUSE") {
		t.Fatalf("expected clipped log to preserve tail failure line")
	}
	if !strings.Contains(clipped, "KiB omitted") {
		t.Fatalf("expected omission marker in clipped log")
	}
}

func TestQueryPRChecksRichSliceLogSliceAndRerunAction(t *testing.T) {
	t.Parallel()

	workflowYAML := base64.StdEncoding.EncodeToString([]byte(`
name: CI
jobs:
  lint:
    name: Lint
  test:
    name: Unit Tests
    needs: lint
`))
	var (
		rerunFailedHits atomic.Int32
		rerunAllHits    atomic.Int32
	)
	nowRFC := time.Now().UTC().Format(time.RFC3339)

	mock := &mockHostClient{
		token:      "ghp_actions_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case req.GetMethod() == http.MethodPost && strings.Contains(u, "/actions/runs/5001/rerun-failed-jobs"):
				rerunFailedHits.Add(1)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: []byte(`{}`)}
			case req.GetMethod() == http.MethodPost && strings.Contains(u, "/actions/runs/5001/rerun"):
				rerunAllHits.Add(1)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: []byte(`{}`)}
			case strings.HasSuffix(u, "/pulls/77"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":77,"title":"feat: actions","state":"open","head":{"sha":"abc1234","ref":"feat/actions"},"base":{"ref":"main"}}`),
				}
			case strings.Contains(u, "/commits/abc1234/check-runs"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"total_count":3,"check_runs":[
						{"id":9001,"name":"Lint","status":"completed","conclusion":"success","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/5001/job/9001","app":{"name":"GitHub Actions","slug":"github-actions"}},
						{"id":9002,"name":"Unit Tests","status":"completed","conclusion":"failure","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/5001/job/9002","app":{"name":"GitHub Actions","slug":"github-actions"}},
						{"id":9099,"name":"Cloudflare Pages","status":"completed","conclusion":"success","details_url":"https://pages.cloudflare.com/deploy","app":{"name":"Cloudflare Pages","slug":"cloudflare-pages"},"output":{"title":"Preview ready","summary":"Deployed"}}
					]}`),
				}
			case strings.Contains(u, "/actions/runs?"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"total_count":1,"workflow_runs":[
						{"id":5001,"workflow_id":10,"name":"CI","path":".github/workflows/ci.yml","event":"pull_request","status":"completed","conclusion":"failure","run_number":42,"run_attempt":1,"html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/5001","head_sha":"abc1234"}
					]}`),
				}
			case strings.Contains(u, "/actions/runs/5001/jobs"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"total_count":2,"jobs":[
						{"id":9001,"run_id":5001,"workflow_name":"CI","name":"Lint","status":"completed","conclusion":"success","started_at":"2026-04-19T10:00:00Z","completed_at":"2026-04-19T10:00:15Z","runner_name":"ubuntu-latest","labels":["ubuntu-latest"],"steps":[{"number":1,"name":"Checkout","status":"completed","conclusion":"success"}]},
						{"id":9002,"run_id":5001,"workflow_name":"CI","name":"Unit Tests","status":"completed","conclusion":"failure","started_at":"2026-04-19T10:00:16Z","completed_at":"2026-04-19T10:01:02Z","runner_name":"ubuntu-latest","labels":["ubuntu-latest"],"steps":[{"number":1,"name":"Checkout","status":"completed","conclusion":"success"},{"number":2,"name":"go test","status":"completed","conclusion":"failure"}]}
					]}`),
				}
			case strings.Contains(u, "/contents/.github/workflows/ci.yml"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"encoding":"base64","content":"` + workflowYAML + `"}`),
				}
			case strings.HasSuffix(u, "/actions/jobs/9002"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"id":9002,"run_id":5001,"workflow_name":"CI","name":"Unit Tests","status":"completed","conclusion":"failure","started_at":"2026-04-19T10:00:16Z","completed_at":"2026-04-19T10:01:02Z","runner_name":"ubuntu-latest","steps":[{"number":1,"name":"Checkout","status":"completed","conclusion":"success"},{"number":2,"name":"go test","status":"completed","conclusion":"failure"}]}`),
				}
			case strings.HasSuffix(u, "/actions/jobs/9002/logs"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte("2026-04-19T10:00:20Z ##[group]go test\n2026-04-19T10:00:22Z ##[error]assertion failed\n##[endgroup]\n"),
				}
			case strings.HasSuffix(u, "/check-runs/9002"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"id":9002,"name":"Unit Tests","status":"completed","conclusion":"failure","output":{"title":"1 test failed","summary":"See details"}}`),
				}
			case strings.Contains(u, "/check-runs/9002/annotations"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`[{"path":"main_test.go","start_line":42,"annotation_level":"failure","title":"TestFoo","message":"expected 1 got 2"}]`),
				}
			case strings.HasSuffix(u, "/actions/jobs/9003"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"id":9003,"run_id":5001,"workflow_name":"CI","name":"Live Build","status":"in_progress","started_at":"` + nowRFC + `","steps":[{"number":1,"name":"Build","status":"in_progress"}]}`),
				}
			case strings.HasSuffix(u, "/actions/jobs/9003/logs"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"Not Found"}`)}
			case strings.HasSuffix(u, "/actions/jobs/9004"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"id":9004,"run_id":5001,"workflow_name":"CI","name":"Old Job","status":"completed","conclusion":"success"}`),
				}
			case strings.HasSuffix(u, "/actions/jobs/9004/logs"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusGone, Body: []byte(`{"message":"Gone"}`)}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	host := pluginsdk.NewHostClient(mock, "")
	ctx := context.Background()

	// 1. 富流水线 checks 切片：聚合 Actions Workflow DAG + YAML needs + 外部检查分组。
	checksResp, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{
		DataKey: "pr:VerdorAI/VerdorDaemon#77:checks",
		Locale:  "zh-CN",
	})
	if err != nil || checksResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData checks failed: err=%v msg=%q", err, checksResp.GetErrorMessage())
	}
	var checksPayload struct {
		Checks    []sliceWorkflowNode     `json:"checks"`
		Workflows []sliceWorkflowPipeline `json:"workflows"`
	}
	if err := json.Unmarshal([]byte(checksResp.GetPayloadJson()), &checksPayload); err != nil {
		t.Fatalf("unmarshal checks payload: %v", err)
	}
	if len(checksPayload.Checks) != 3 {
		t.Fatalf("expected 3 total checks (2 actions + 1 external), got %d", len(checksPayload.Checks))
	}
	if len(checksPayload.Workflows) != 2 {
		t.Fatalf("expected 2 workflow pipelines (CI + external), got %d", len(checksPayload.Workflows))
	}
	ciWf := checksPayload.Workflows[0]
	if ciWf.Name != "CI" || ciWf.RunID != 5001 || len(ciWf.Jobs) != 2 {
		t.Fatalf("expected failed CI workflow sorted first, got %+v", ciWf)
	}
	if len(ciWf.Jobs[1].DependsOn) != 1 || ciWf.Jobs[1].DependsOn[0] != "9001" {
		t.Fatalf("expected Unit Tests(9002) dependsOn Lint(9001), got %+v", ciWf.Jobs[1].DependsOn)
	}
	if !checksPayload.Workflows[1].IsExternal {
		t.Fatalf("expected second lane to be external checks")
	}

	// 2. 已结束任务的完整日志 + 标注 + _pollMeta.stopped=true。
	logResp, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{
		DataKey: "pr:VerdorAI/VerdorDaemon#77:check_log:9002",
		Locale:  "zh-CN",
	})
	if err != nil || logResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData check_log 9002 failed: err=%v msg=%q", err, logResp.GetErrorMessage())
	}
	var logPayload struct {
		LogStatus   string                 `json:"logStatus"`
		RawLog      string                 `json:"rawLog"`
		Steps       []sliceCheckStep       `json:"steps"`
		Annotations []sliceCheckAnnotation `json:"annotations"`
		PollMeta    slicePollMeta          `json:"_pollMeta"`
	}
	if err := json.Unmarshal([]byte(logResp.GetPayloadJson()), &logPayload); err != nil {
		t.Fatalf("unmarshal check_log 9002: %v", err)
	}
	if logPayload.LogStatus != "available" || !strings.Contains(logPayload.RawLog, "assertion failed") {
		t.Fatalf("unexpected log 9002 payload: %+v", logPayload)
	}
	if len(logPayload.Steps) != 2 || len(logPayload.Annotations) != 1 {
		t.Fatalf("expected 2 steps and 1 annotation, got steps=%d ann=%d", len(logPayload.Steps), len(logPayload.Annotations))
	}
	if !logPayload.PollMeta.Stopped {
		t.Fatalf("completed job log must emit _pollMeta.stopped=true, got %+v", logPayload.PollMeta)
	}

	// 3. 运行中任务（404 日志）返回 pending_live 且以 5s 实时轮询。
	liveResp, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{
		DataKey: "pr:VerdorAI/VerdorDaemon#77:check_log:9003",
		Locale:  "zh-CN",
	})
	if err != nil || liveResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData check_log 9003 failed: err=%v msg=%q", err, liveResp.GetErrorMessage())
	}
	var livePayload struct {
		LogStatus string        `json:"logStatus"`
		PollMeta  slicePollMeta `json:"_pollMeta"`
	}
	_ = json.Unmarshal([]byte(liveResp.GetPayloadJson()), &livePayload)
	if livePayload.LogStatus != "pending_live" || livePayload.PollMeta.Stopped || livePayload.PollMeta.NextIntervalMs != activeJobLogPollMs {
		t.Fatalf("expected pending_live with 5s polling, got %+v", livePayload)
	}
	if liveResp.GetStaleAfterMs() != activeJobLogPollMs {
		t.Fatalf("expected live job staleAfterMs=%d, got %d", activeJobLogPollMs, liveResp.GetStaleAfterMs())
	}

	// 4. 410 Gone 归档过期日志返回 expired 且停轮询。
	expResp, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{
		DataKey: "pr:VerdorAI/VerdorDaemon#77:check_log:9004",
		Locale:  "zh-CN",
	})
	if err != nil || expResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData check_log 9004 failed: err=%v msg=%q", err, expResp.GetErrorMessage())
	}
	if !strings.Contains(expResp.GetPayloadJson(), `"logStatus":"expired"`) {
		t.Fatalf("expected expired logStatus, got %s", expResp.GetPayloadJson())
	}

	// 5. rerun_workflow_run 动作路由验证（重跑失败项 vs 全量重跑 + 缺失 runId 报错）。
	r1, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "rerun_workflow_run",
		PayloadJson: `{"repo":"VerdorAI/VerdorDaemon","runId":5001,"failedOnly":true}`,
		Locale:      "zh-CN",
	})
	if err != nil || !r1.GetOk() || rerunFailedHits.Load() != 1 {
		t.Fatalf("expected rerun-failed-jobs ok, resp=%+v err=%v hits=%d", r1, err, rerunFailedHits.Load())
	}
	r2, err := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "rerun_workflow_run",
		PayloadJson: `{"repo":"VerdorAI/VerdorDaemon","runId":5001,"failedOnly":false}`,
		Locale:      "zh-CN",
	})
	if err != nil || !r2.GetOk() || rerunAllHits.Load() != 1 {
		t.Fatalf("expected rerun all ok, resp=%+v err=%v hits=%d", r2, err, rerunAllHits.Load())
	}
	rBad, _ := p.InvokeAction(ctx, host, &pluginv1.InvokeActionRequest{
		ActionId:    "rerun_workflow_run",
		PayloadJson: `{}`,
		Locale:      "zh-CN",
	})
	if rBad.GetOk() {
		t.Fatalf("expected missing runId to fail")
	}

	// 6. PR Sheet 视图为 gh-pr-checks-detail-list 注入 workbench 与 logDataKeyPrefix 契约。
	viewResp, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{
		ViewId: "pr-VerdorAI/VerdorDaemon#77",
		Slot:   "sheet",
		Locale: "zh-CN",
	})
	if err != nil || viewResp.GetDocument() == nil {
		t.Fatalf("GetView PR sheet failed: err=%v", err)
	}
	detailNode := findViewNodeByID(viewResp.GetDocument().GetRoot(), "gh-pr-checks-detail-list")
	if detailNode == nil {
		t.Fatalf("expected gh-pr-checks-detail-list node in PR sheet")
	}
	if !strings.Contains(detailNode.GetPropsJson(), `"variant":"workbench"`) ||
		!strings.Contains(detailNode.GetPropsJson(), `"logDataKeyPrefix":"pr:VerdorAI/VerdorDaemon#77:check_log:"`) ||
		!strings.Contains(detailNode.GetPropsJson(), `"rerunActionId":"rerun_workflow_run"`) {
		t.Fatalf("unexpected gh-pr-checks-detail-list props: %s", detailNode.GetPropsJson())
	}
}
