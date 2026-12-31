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

func TestOverviewSlicesFetchLightweightSingleRequest(t *testing.T) {
	t.Parallel()

	var (
		issueHits    atomic.Int32
		prHits       atomic.Int32
		heavyHits    atomic.Int32
	)
	mock := &mockHostClient{
		token:      "ghp_overview_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.HasSuffix(u, "/graphql") || strings.Contains(u, "/timeline") || strings.Contains(u, "/comments") || strings.Contains(u, "/reviews"):
				heavyHits.Add(1)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusInternalServerError}
			case strings.Contains(u, "/issues/77"):
				issueHits.Add(1)
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":77,"title":"Long issue title","body":"Fast overview body","state":"open","comments":42,"html_url":"https://github.com/VerdorAI/VerdorDaemon/issues/77","created_at":"2026-12-28T10:00:00Z","user":{"login":"alice"}}`),
				}
			case strings.Contains(u, "/pulls/88"):
				prHits.Add(1)
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":88,"title":"Long PR title","body":"Fast PR overview","state":"open","draft":false,"merged":false,"comments":15,"additions":120,"deletions":30,"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/88","created_at":"2026-12-28T11:00:00Z","head":{"ref":"feat/lazy","sha":"abc1234"},"base":{"ref":"main","sha":"def5678"},"user":{"login":"bob"}}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. Issue overview：仅发 1 次 GET /issues/77，零 timeline/comments/graphql 请求
	iResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#77:overview"})
	if err != nil || iResp.GetErrorMessage() != "" {
		t.Fatalf("issue overview failed: resp=%+v err=%v", iResp, err)
	}
	var iPayload map[string]any
	if err := json.Unmarshal([]byte(iResp.GetPayloadJson()), &iPayload); err != nil {
		t.Fatalf("unmarshal issue overview: %v", err)
	}
	if iPayload["overviewOnly"] != true || iPayload["title"] != "Long issue title" || int(iPayload["commentsCount"].(float64)) != 42 {
		t.Fatalf("unexpected issue overview payload: %+v", iPayload)
	}

	// 2. PR overview：仅发 1 次 GET /pulls/88，零 graphql/timeline/reviews 请求
	pResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#88:overview"})
	if err != nil || pResp.GetErrorMessage() != "" {
		t.Fatalf("pr overview failed: resp=%+v err=%v", pResp, err)
	}
	var pPayload map[string]any
	if err := json.Unmarshal([]byte(pResp.GetPayloadJson()), &pPayload); err != nil {
		t.Fatalf("unmarshal pr overview: %v", err)
	}
	if pPayload["overviewOnly"] != true || pPayload["branchFlow"] != "feat/lazy → main" || int(pPayload["commentsCount"].(float64)) != 15 {
		t.Fatalf("unexpected pr overview payload: %+v", pPayload)
	}

	if issueHits.Load() != 1 || prHits.Load() != 1 || heavyHits.Load() != 0 {
		t.Fatalf("expected 1 issue + 1 pr + 0 heavy calls, got issue=%d pr=%d heavy=%d", issueHits.Load(), prHits.Load(), heavyHits.Load())
	}
}

func TestPRLazyTimelineDiscussionAndCursorContinuation(t *testing.T) {
	t.Parallel()

	var gqlHits atomic.Int32
	mock := &mockHostClient{
		token:      "ghp_lazy_pr_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			if !strings.HasSuffix(req.GetUrl(), "/graphql") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
			gqlHits.Add(1)
			body := string(req.GetBody())
			if strings.Contains(body, `"cursor":"CUR_PAGE_1"`) {
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"data":{"repository":{"pullRequest":{"timelineItems":{
						"pageInfo":{"hasNextPage":false,"endCursor":""},
						"nodes":[{"__typename":"IssueComment","id":"IC2","databaseId":2002,"body":"Page 2 comment","createdAt":"2026-12-28T12:00:00Z","url":"https://github.com/VerdorAI/VerdorDaemon/pull/91#issuecomment-2002","author":{"login":"bob"}}]
					}}}}}`),
				}
			}
			return &pluginv1.HttpFetchResponse{
				StatusCode: http.StatusOK,
				Body: []byte(`{"data":{"repository":{"pullRequest":{
					"number":91,"title":"Mega PR","body":"PR Body","state":"OPEN","isDraft":false,"merged":false,
					"headRefName":"feat","headRefOid":"sha91","baseRefName":"main","author":{"login":"alice"},
					"comments":{"totalCount":2,"nodes":[]},
					"reviews":{"totalCount":0,"nodes":[]},
					"reviewThreads":{"nodes":[]},
					"commits":{"nodes":[]},
					"timelineItems":{
						"totalCount":120,
						"pageInfo":{"hasNextPage":true,"endCursor":"CUR_PAGE_1"},
						"nodes":[{"__typename":"IssueComment","id":"IC1","databaseId":2001,"body":"Page 1 comment","createdAt":"2026-12-28T10:00:00Z","url":"https://github.com/VerdorAI/VerdorDaemon/pull/91#issuecomment-2001","author":{"login":"alice"}}]
					}
				}}}}`),
			}
		},
	}

	p := NewPlugin()
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. 懒分页首屏：只发 1 次 GraphQL，不串行续翻第 2 页，透出 hasMore=true 与 nextCursor
	firstResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "pr:VerdorAI/VerdorDaemon#91:discussion",
		ParamsJson: `{"lazyTimeline":true}`,
	})
	if err != nil || firstResp.GetErrorMessage() != "" {
		t.Fatalf("lazy PR discussion failed: resp=%+v err=%v", firstResp, err)
	}
	if gqlHits.Load() != 1 {
		t.Fatalf("expected lazy PR discussion to make exactly 1 GraphQL call, got %d", gqlHits.Load())
	}
	var firstOut struct {
		Timeline     []sliceTimelineEntry `json:"timeline"`
		TimelineMeta sliceTimelineMeta    `json:"timelineMeta"`
	}
	if err := json.Unmarshal([]byte(firstResp.GetPayloadJson()), &firstOut); err != nil {
		t.Fatalf("unmarshal lazy PR discussion: %v", err)
	}
	if len(firstOut.Timeline) != 1 || !firstOut.TimelineMeta.HasMore || firstOut.TimelineMeta.NextCursor != "CUR_PAGE_1" || firstOut.TimelineMeta.Truncated {
		t.Fatalf("unexpected lazy PR first page: %+v", firstOut)
	}

	// 2. 滚动触发游标续页：调用 pr:*:timeline 拉回第 2 页且 hasMore=false
	page2Resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "pr:VerdorAI/VerdorDaemon#91:timeline",
		ParamsJson: `{"cursor":"CUR_PAGE_1"}`,
	})
	if err != nil || page2Resp.GetErrorMessage() != "" {
		t.Fatalf("PR timeline page 2 failed: resp=%+v err=%v", page2Resp, err)
	}
	if gqlHits.Load() != 2 {
		t.Fatalf("expected 2 total GraphQL calls after page 2, got %d", gqlHits.Load())
	}
	var page2Out struct {
		Timeline     []sliceTimelineEntry `json:"timeline"`
		TimelineMeta sliceTimelineMeta    `json:"timelineMeta"`
	}
	if err := json.Unmarshal([]byte(page2Resp.GetPayloadJson()), &page2Out); err != nil {
		t.Fatalf("unmarshal PR page 2: %v", err)
	}
	if len(page2Out.Timeline) != 1 || page2Out.Timeline[0].Body != "Page 2 comment" || page2Out.TimelineMeta.HasMore {
		t.Fatalf("unexpected PR timeline page 2: %+v", page2Out)
	}
}

func TestIssueLazyTimelineDiscussionAndPageContinuation(t *testing.T) {
	t.Parallel()

	var page2Hits atomic.Int32
	mock := &mockHostClient{
		token:      "ghp_lazy_issue_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.Contains(u, "/issues/92/timeline") && strings.Contains(u, "page=2"):
				page2Hits.Add(1)
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`[{"id":3002,"event":"commented","created_at":"2026-12-28T12:00:00Z","body":"Issue page 2","user":{"login":"bob"}}]`),
				}
			case strings.Contains(u, "/issues/92/timeline"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"Link": `<https://api.github.com/repos/VerdorAI/VerdorDaemon/issues/92/timeline?per_page=100&page=2>; rel="last"`},
					Body:       []byte(`[{"id":3001,"event":"commented","created_at":"2026-12-28T10:00:00Z","body":"Issue page 1","user":{"login":"alice"}}]`),
				}
			case strings.Contains(u, "/issues/92"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":92,"title":"Mega Issue","body":"Issue Body","state":"open","comments":105,"user":{"login":"alice"}}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	firstResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "issue:VerdorAI/VerdorDaemon#92:discussion",
		ParamsJson: `{"lazyTimeline":true}`,
	})
	if err != nil || firstResp.GetErrorMessage() != "" {
		t.Fatalf("lazy issue discussion failed: resp=%+v err=%v", firstResp, err)
	}
	if page2Hits.Load() != 0 {
		t.Fatalf("lazy issue discussion must not eagerly fetch page=2, got %d hits", page2Hits.Load())
	}
	var firstOut struct {
		Timeline     []sliceTimelineEntry `json:"timeline"`
		TimelineMeta sliceTimelineMeta    `json:"timelineMeta"`
	}
	if err := json.Unmarshal([]byte(firstResp.GetPayloadJson()), &firstOut); err != nil {
		t.Fatalf("unmarshal lazy issue discussion: %v", err)
	}
	if len(firstOut.Timeline) != 1 || !firstOut.TimelineMeta.HasMore || firstOut.TimelineMeta.NextPage != 2 {
		t.Fatalf("unexpected lazy issue first page: %+v", firstOut)
	}

	page2Resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "issue:VerdorAI/VerdorDaemon#92:timeline",
		ParamsJson: `{"page":2}`,
	})
	if err != nil || page2Resp.GetErrorMessage() != "" || page2Hits.Load() != 1 {
		t.Fatalf("issue timeline page 2 failed: resp=%+v hits=%d err=%v", page2Resp, page2Hits.Load(), err)
	}
	var page2Out struct {
		Timeline     []sliceTimelineEntry `json:"timeline"`
		TimelineMeta sliceTimelineMeta    `json:"timelineMeta"`
	}
	if err := json.Unmarshal([]byte(page2Resp.GetPayloadJson()), &page2Out); err != nil {
		t.Fatalf("unmarshal issue page 2: %v", err)
	}
	if len(page2Out.Timeline) != 1 || page2Out.Timeline[0].Body != "Issue page 2" || page2Out.TimelineMeta.HasMore {
		t.Fatalf("unexpected issue page 2: %+v", page2Out)
	}
}

func TestChecksSummaryAndSkippedCountsInLifecycle(t *testing.T) {
	t.Parallel()

	checks := []ghCheckRun{
		{ID: 1, Name: "tests (1/2)", Status: "completed", Conclusion: "success", StartedAt: "2026-12-28T10:00:00Z", CompletedAt: "2026-12-28T10:01:05Z"},
		{ID: 2, Name: "notify", Status: "completed", Conclusion: "skipped"},
		{ID: 3, Name: "lint", Status: "completed", Conclusion: "failure"},
		{ID: 4, Name: "build", Status: "in_progress"},
	}
	lc := &ghPRLifecycleInfo{}
	applyChecksSummaryToLifecycle(lc, checks, "")
	if lc.ChecksTotalCount != 4 || lc.ChecksPassedCount != 1 || lc.ChecksSkippedCount != 1 || lc.ChecksFailedCount != 1 || lc.ChecksPendingCount != 1 {
		t.Fatalf("unexpected lifecycle check counts: %+v", lc)
	}

	items := buildChecksSummarySliceItems(checks)
	if len(items) != 4 {
		t.Fatalf("expected 4 summary items, got %d", len(items))
	}
	// 排序应严格为 fail -> pending -> skipped -> pass
	if items[0].Bucket != "fail" || items[1].Bucket != "pending" || items[2].Bucket != "skipped" || items[3].Bucket != "pass" || items[3].Duration != "1m 5s" {
		t.Fatalf("unexpected checks summary ordering/duration: %+v", items)
	}
}
