package github

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestBug0203AuditRegressionsPolling401RateLimitAndConditionalRepoSlice(t *testing.T) {
	p := NewPlugin()
	var (
		mu          sync.Mutex
		mode        = "open"
		prListETag  = `"etag-prs-1"`
		prListCalls int32
		sawINM      atomic.Bool
		resetUnix   = time.Now().Add(600 * time.Second).Unix()
	)

	mock := &mockHostClient{
		token:      "ghp_audit_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			mu.Lock()
			curMode := mode
			pETag := prListETag
			rUnix := resetUnix
			mu.Unlock()

			if strings.Contains(u, "/pulls?") {
				atomic.AddInt32(&prListCalls, 1)
				if req.GetHeaders()["If-None-Match"] == pETag {
					sawINM.Store(true)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": pETag}}
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"ETag": pETag},
					Body:       []byte(`[{"number":1,"title":"PR1","state":"open","user":{"login":"konata"},"head":{"ref":"feat"},"base":{"ref":"main"}}]`),
				}
			}
			if curMode == "unauthorized" {
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusUnauthorized,
					Body:       []byte(`{"message":"Bad credentials"}`),
				}
			}
			if curMode == "primary_rate_limit" {
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusForbidden,
					Headers: map[string]string{
						"X-RateLimit-Remaining": "0",
						"X-RateLimit-Reset":     strconv.FormatInt(rUnix, 10),
					},
					Body: []byte(`{"message":"API rate limit exceeded"}`),
				}
			}
			if strings.Contains(u, "/issues/19/comments") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"c19"`}, Body: []byte(`[]`)}
			}
			if strings.Contains(u, "/issues/19/timeline") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"t19"`}, Body: []byte(`[]`)}
			}
			if strings.Contains(u, "/issues/19") {
				st := "open"
				if curMode == "closed" {
					st = "closed"
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"ETag": `"i19-` + st + `"`},
					Body:       []byte(`{"number":19,"title":"Issue 19","state":"` + st + `","user":{"login":"konata"}}`),
				}
			}
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
		},
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. 已关闭 Issue 初始返回 _pollMeta.stopped = true (terminal)。
	mu.Lock()
	mode = "closed"
	mu.Unlock()
	closedResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#19:discussion"})
	if err != nil || closedResp.GetErrorMessage() != "" {
		t.Fatalf("closed issue query failed: %+v err=%v", closedResp, err)
	}
	var closedDoc struct {
		PollMeta slicePollMeta `json:"_pollMeta"`
	}
	if err := json.Unmarshal([]byte(closedResp.GetPayloadJson()), &closedDoc); err != nil {
		t.Fatalf("unmarshal closed doc: %v", err)
	}
	if !closedDoc.PollMeta.Stopped || closedDoc.PollMeta.Reason != "terminal" {
		t.Fatalf("expected terminal stopped pollMeta, got %+v", closedDoc.PollMeta)
	}

	// 2. 401 Unauthorized 附带 _pollMeta.stopped = true (unauthorized)，促前端立刻停轮询。
	mu.Lock()
	mode = "unauthorized"
	mu.Unlock()
	unauthResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "issue:VerdorAI/VerdorDaemon#19:discussion",
		KnownEtag:  closedResp.GetEtag(),
		ParamsJson: `{"__verdor_revalidate":"conditional"}`,
	})
	if err != nil || unauthResp.GetErrorMessage() == "" {
		t.Fatalf("expected 401 error response, got %+v err=%v", unauthResp, err)
	}
	var unauthDoc struct {
		PollMeta slicePollMeta `json:"_pollMeta"`
	}
	_ = json.Unmarshal([]byte(unauthResp.GetPayloadJson()), &unauthDoc)
	if !unauthDoc.PollMeta.Stopped || unauthDoc.PollMeta.Reason != "unauthorized" {
		t.Fatalf("401 must emit _pollMeta.stopped=true(unauthorized), got %+v", unauthDoc.PollMeta)
	}

	// 3. 403 主限流（X-RateLimit-Remaining: 0 + X-RateLimit-Reset=600s）不仅记录冷却，还将正向抖动等待时长通过 _pollMeta 下发前端。
	mu.Lock()
	mode = "primary_rate_limit"
	mu.Unlock()
	rlResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "issue:VerdorAI/VerdorDaemon#19:discussion",
		KnownEtag:  closedResp.GetEtag(),
		ParamsJson: `{"__verdor_revalidate":"conditional"}`,
	})
	if err != nil || rlResp.GetErrorMessage() == "" {
		t.Fatalf("expected rate-limit error response, got %+v err=%v", rlResp, err)
	}
	var rlDoc struct {
		PollMeta slicePollMeta `json:"_pollMeta"`
	}
	_ = json.Unmarshal([]byte(rlResp.GetPayloadJson()), &rlDoc)
	if rlDoc.PollMeta.NextIntervalMs < 590_000 || rlDoc.PollMeta.Reason != "primary_rate_limit" {
		t.Fatalf("expected >=590s primary_rate_limit nextIntervalMs delivered to client, got %+v", rlDoc.PollMeta)
	}

	// 4. 条件重验 repo:prs 须穿透软 TTL 并发送 If-None-Match。
	p.clearRateLimitCooldown("github.com", tokenCacheFingerprint("ghp_audit_tok", true))
	mu.Lock()
	mode = "open"
	mu.Unlock()
	r1, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "repo:prs",
		ParamsJson: `{"q":"state:all"}`,
	})
	if err != nil || r1.GetErrorMessage() != "" {
		t.Fatalf("initial repo:prs failed: %+v err=%v", r1, err)
	}
	r2, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "repo:prs",
		KnownEtag:  r1.GetEtag(),
		ParamsJson: `{"q":"state:all","__verdor_revalidate":"conditional"}`,
	})
	if err != nil || !r2.GetNotModified() || !sawINM.Load() || atomic.LoadInt32(&prListCalls) != 2 {
		t.Fatalf("conditional repo:prs must bypass soft TTL with If-None-Match, got notMod=%v sawINM=%v calls=%d err=%v",
			r2.GetNotModified(), sawINM.Load(), atomic.LoadInt32(&prListCalls), err)
	}
}

func TestBug0203IssueClosePartialSuccessAndAvatarBatchCapAndInFlightIsolation(t *testing.T) {
	p := NewPlugin()
	var failPatch atomic.Bool
	var slowAvatarFetches atomic.Int32
	mock := &mockHostClient{
		token:      "ghp_write_and_avatar",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		settings:   make(map[string]string),
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			m := req.GetMethod()
			if m == http.MethodPatch && failPatch.Load() {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusUnprocessableEntity, Body: []byte(`{"message":"patch fail"}`)}
			}
			if m == http.MethodPost && strings.Contains(u, "/issues/7/comments") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: []byte(`{"id":77,"html_url":"https://github.com/VerdorAI/VerdorDaemon/issues/7#issuecomment-77"}`)}
			}
			if strings.Contains(u, "avatars.githubusercontent.com/u/slow") {
				slowAvatarFetches.Add(1)
				time.Sleep(60 * time.Millisecond)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"Content-Type": "image/png"}, Body: validTinyPNG}
			}
			if strings.Contains(u, "avatars.githubusercontent.com/u/") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"Content-Type": "image/png"}, Body: validTinyPNG}
			}
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"number":7,"title":"Issue 7","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/issues/7"}`)}
		},
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithCallHostClient(context.Background(), hc)

	// 1. issue close --comment 前置评论成功但 PATCH 失败仍须单次合并刷新。
	failPatch.Store(true)
	resp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		SessionId: "sess-i7",
		InputJson: mustJSON(map[string]any{"command": `issue close 7 --comment "done"`}),
	})
	failPatch.Store(false)
	if err != nil || resp.GetOk() {
		t.Fatalf("expected issue close patch failure, got %+v err=%v", resp, err)
	}
	mock.mu.Lock()
	effects := append([]*pluginv1.EmitUiEffectRequest(nil), mock.uiEffects...)
	mock.uiEffects = nil
	mock.mu.Unlock()
	if len(effects) != 1 || !effects[0].GetRefreshView() || !effects[0].GetRefreshBoardStatus() || effects[0].GetSessionId() != "sess-i7" {
		t.Fatalf("issue close partial success must emit 1 merged refresh, got %+v", effects)
	}

	// 2. comment_issue_or_pr 专用写工具仅发出 1 次合并刷新（不双刷看板）。
	cResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "comment_issue_or_pr",
		SessionId: "sess-i7",
		InputJson: `{"number":7,"body":"hello"}`,
	})
	if err != nil || !cResp.GetOk() {
		t.Fatalf("comment_issue_or_pr failed: %+v err=%v", cResp, err)
	}
	mock.mu.Lock()
	cEffects := append([]*pluginv1.EmitUiEffectRequest(nil), mock.uiEffects...)
	mock.mu.Unlock()
	if len(cEffects) != 1 || !cEffects[0].GetRefreshView() || !cEffects[0].GetRefreshBoardStatus() {
		t.Fatalf("comment_issue_or_pr must emit 1 merged refresh, got %+v", cEffects)
	}

	// 3. 短预算调用方取消（15ms）不得连带中止并发长预算调用方的共享 in-flight 头像下载。
	shortCtx, shortCancel := context.WithTimeout(ctx, 15*time.Millisecond)
	defer shortCancel()
	var wg sync.WaitGroup
	var longOK bool
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = p.fetchAvatarDataURL(shortCtx, hc, "https://avatars.githubusercontent.com/u/slow?v=4")
	}()
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond)
		d, ok := p.fetchAvatarDataURL(ctx, hc, "https://avatars.githubusercontent.com/u/slow?v=4")
		longOK = ok && strings.HasPrefix(d, "data:image/png;base64,")
	}()
	wg.Wait()
	if !longOK || slowAvatarFetches.Load() != 1 {
		t.Fatalf("short caller cancel must not abort shared in-flight fetch: longOK=%v fetches=%d", longOK, slowAvatarFetches.Load())
	}

	// 4. avatars:resolve 单批严格上限 32 个去重 URL。
	urls := make([]string, 40)
	for i := range urls {
		urls[i] = fmt.Sprintf("https://avatars.githubusercontent.com/u/%d?v=4", i+1)
	}
	batchResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "avatars:resolve",
		ParamsJson: mustJSON(map[string]any{"urls": urls}),
	})
	if err != nil || batchResp.GetErrorMessage() != "" {
		t.Fatalf("avatars:resolve 40 urls failed: %+v err=%v", batchResp, err)
	}
	var batchParsed struct {
		Avatars map[string]string `json:"avatars"`
	}
	_ = json.Unmarshal([]byte(batchResp.GetPayloadJson()), &batchParsed)
	if len(batchParsed.Avatars) != avatarResolveMaxURLs {
		t.Fatalf("expected avatars:resolve capped at %d, got %d", avatarResolveMaxURLs, len(batchParsed.Avatars))
	}

	// 5. 超 32 KiB JSON 预算的自账号头像仅保留内存、不写 host.storage@v1 且不阻断流程。
	hugePNG := append(append([]byte(nil), validTinyPNG...), bytes.Repeat([]byte{0x41}, 26*1024)...)
	bigMock := &mockHostClient{
		settings: make(map[string]string),
		httpHandler: func(_ *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"Content-Type": "image/png"}, Body: hugePNG}
		},
	}
	bigHC := pluginsdk.NewHostClient(bigMock, "")
	cachedBig := p.cacheAccountAvatar(ctx, bigHC, "github.com", "biguser", "https://avatars.githubusercontent.com/u/888?v=4")
	if !strings.HasPrefix(cachedBig, "data:image/png;base64,") {
		t.Fatalf("expected >32KiB JSON (<=64KiB raw) avatar cached in memory")
	}
	if bigMock.settings["account_avatar:github.com:biguser"] != "" {
		t.Fatalf("account avatar exceeding 32KiB JSON budget MUST NOT persist to host.storage@v1")
	}
}

func TestActionPollingUses304SkipsActiveLog404AndCachesImmutableYAMLAndLogs(t *testing.T) {
	t.Parallel()
	yamlB64 := base64.StdEncoding.EncodeToString([]byte("name: CI\njobs:\n  build:\n    name: Build\n"))
	var yamlHits, activeLogHits, doneLogHits, job304Hits, run304Hits, runJobs304Hits atomic.Int32
	const commitSHA = "0123456789abcdef0123456789abcdef01234567"

	mock := &mockHostClient{
		token:      "ghp_quota_guard",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u, inm := req.GetUrl(), req.GetHeaders()["If-None-Match"]
			switch {
			case strings.Contains(u, "/contents/.github/workflows/ci.yml"):
				yamlHits.Add(1)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-yaml"`}, Body: []byte(`{"encoding":"base64","content":"` + yamlB64 + `"}`)}
			case strings.HasSuffix(u, "/actions/runs/8001"):
				if inm == `"etag-run-8001"` {
					run304Hits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-run-8001"`}}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-run-8001"`}, Body: []byte(`{"id":8001,"name":"CI","path":".github/workflows/ci.yml","status":"in_progress","head_sha":"` + commitSHA + `"}`)}
			case strings.Contains(u, "/actions/runs/8001/jobs"):
				if inm == `"etag-run-jobs-8001"` {
					runJobs304Hits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-run-jobs-8001"`}}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-run-jobs-8001"`}, Body: []byte(`{"total_count":1,"jobs":[{"id":8101,"run_id":8001,"name":"Build","status":"in_progress"}]}`)}
			case strings.HasSuffix(u, "/actions/jobs/8101"):
				if inm == `"etag-job-8101"` {
					job304Hits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-job-8101"`}}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-job-8101"`}, Body: []byte(`{"id":8101,"run_id":8001,"name":"Build","status":"in_progress"}`)}
			case strings.HasSuffix(u, "/actions/jobs/8101/logs"):
				activeLogHits.Add(1)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			case strings.HasSuffix(u, "/actions/jobs/8102"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-job-8102"`}, Body: []byte(`{"id":8102,"run_id":8001,"name":"Done","status":"completed","conclusion":"success"}`)}
			case strings.HasSuffix(u, "/actions/jobs/8102/logs"):
				doneLogHits.Add(1)
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte("PASS\n")}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p, ctx := NewPlugin(), context.Background()
	host := pluginsdk.NewHostClient(mock, "")

	// 1. 活跃 Run 条件轮询：命中 304 免计主配额，且 commit SHA 不可变 workflow YAML 仅拉取 1 次。
	r1, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#8001:jobs"})
	if err != nil || r1.GetErrorMessage() != "" {
		t.Fatalf("initial run jobs failed: err=%v msg=%q", err, r1.GetErrorMessage())
	}
	r2, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#8001:jobs", KnownEtag: r1.GetEtag(), ParamsJson: `{"__verdor_revalidate":"conditional"}`})
	if err != nil || !r2.GetNotModified() || yamlHits.Load() != 1 || run304Hits.Load() != 1 || runJobs304Hits.Load() != 1 {
		t.Fatalf("expected 304 & cached yaml, notMod=%v yaml=%d run304=%d jobs304=%d err=%v", r2.GetNotModified(), yamlHits.Load(), run304Hits.Load(), runJobs304Hits.Load(), err)
	}

	// 2. 运行中任务 5s 实时探针：绝不盲打 /actions/jobs/{id}/logs（0 次 404 配额浪费），且任务详情走 304。
	l1, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#8001:job_log:8101"})
	if err != nil || l1.GetErrorMessage() != "" {
		t.Fatalf("initial active job log failed: err=%v msg=%q", err, l1.GetErrorMessage())
	}
	l2, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#8001:job_log:8101", KnownEtag: l1.GetEtag(), ParamsJson: `{"__verdor_revalidate":"conditional"}`})
	if err != nil || !l2.GetNotModified() || activeLogHits.Load() != 0 || job304Hits.Load() != 1 {
		t.Fatalf("expected activeLog=0 job304=1 notMod=%v, got activeLog=%d job304=%d err=%v", l2.GetNotModified(), activeLogHits.Load(), job304Hits.Load(), err)
	}

	// 3. 已归档完成任务日志：缓存不可变日志，二次查看不再重复下载。
	_, _ = p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#8001:job_log:8102"})
	_, _ = p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#8001:job_log:8102", ParamsJson: `{"__verdor_revalidate":"conditional"}`})
	if doneLogHits.Load() != 1 {
		t.Fatalf("completed job log should be cached once, got %d hits", doneLogHits.Load())
	}
}
