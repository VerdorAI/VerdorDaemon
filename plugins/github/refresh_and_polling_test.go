package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func findViewNodeByID(root *pluginv1.ViewNode, id string) *pluginv1.ViewNode {
	if root == nil {
		return nil
	}
	if root.GetId() == id {
		return root
	}
	for _, ch := range root.GetChildren() {
		if found := findViewNodeByID(ch, id); found != nil {
			return found
		}
	}
	return nil
}

func TestRailViewsIncludeRefreshButtonAndOptInPolling(t *testing.T) {
	p := NewPlugin()
	mock := &mockHostClient{
		token:      "ghp_test",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		branch:     "feat/test",
		headSHA:    "abcdef1234567",
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	for _, viewID := range []string{
		"pr-VerdorAI/VerdorDaemon#42:rail",
		"issue-VerdorAI/VerdorDaemon#7:rail",
	} {
		resp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: viewID, Slot: "compact"})
		if err != nil || resp.GetDocument() == nil {
			t.Fatalf("GetView(%s) failed: %v", viewID, err)
		}
		moreBtn := findViewNodeByID(resp.GetDocument().GetRoot(), "gh-entity-more-btn")
		if moreBtn == nil || !strings.Contains(moreBtn.GetPropsJson(), `"refreshActionId":"refresh"`) {
			t.Fatalf("expected gh-entity-more-btn with refreshActionId in %s, got %+v", viewID, moreBtn)
		}
		if findViewNodeByID(resp.GetDocument().GetRoot(), "gh-pr-rail-badge") != nil ||
			findViewNodeByID(resp.GetDocument().GetRoot(), "gh-issue-rail-badge") != nil {
			t.Fatalf("rail toolbar in %s must not display redundant #number badge", viewID)
		}
	}
	commitRailResp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "commit-VerdorAI/VerdorDaemon@abcdef1:rail", Slot: "compact"})
	if err != nil || commitRailResp.GetDocument() == nil {
		t.Fatalf("GetView(commit rail) failed: %v", err)
	}
	if btn := findViewNodeByID(commitRailResp.GetDocument().GetRoot(), "gh-refresh-btn"); btn == nil || btn.GetActionId() != "refresh" {
		t.Fatalf("expected gh-refresh-btn in commit rail, got %+v", btn)
	}

	// PR 与 Issue 详情节点必须显式声明 opt-in polling；Commit 与主列表严禁声明 polling。
	prSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "pr-VerdorAI/VerdorDaemon#42", Slot: "sheet"})
	if err != nil {
		t.Fatalf("GetView PR sheet failed: %v", err)
	}
	if node := findViewNodeByID(prSheet.GetDocument().GetRoot(), "pr-comment-thread"); node == nil || !strings.Contains(node.GetPropsJson(), `"polling"`) {
		t.Fatalf("expected explicit opt-in polling on pr-comment-thread, got %+v", node)
	}
	commitSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "commit-VerdorAI/VerdorDaemon@abcdef1", Slot: "sheet"})
	if err != nil {
		t.Fatalf("GetView commit sheet failed: %v", err)
	}
	if strings.Contains(commitSheet.GetDocument().GetRoot().GetPropsJson(), `"polling"`) {
		t.Fatalf("commit sheet must NOT opt into polling: %s", commitSheet.GetDocument().GetRoot().GetPropsJson())
	}
	mainDoc, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact"})
	if err != nil {
		t.Fatalf("GetView main failed: %v", err)
	}
	if node := findViewNodeByID(mainDoc.GetDocument().GetRoot(), "gh-pr-list"); node == nil || strings.Contains(node.GetPropsJson(), `"polling"`) {
		t.Fatalf("main compact list must NOT opt into polling: %+v", node)
	}
}

func TestGHProxyAllDirectWritesAndPartialSuccessEmitMergedRefresh(t *testing.T) {
	p := NewPlugin()
	var failNextPatch atomic.Bool
	mock := &mockHostClient{
		token:      "ghp_write_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		branch:     "main",
		headSHA:    "111122223333",
		settings:   make(map[string]string),
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			m := req.GetMethod()
			if m == http.MethodPatch && failNextPatch.Load() {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusUnprocessableEntity, Body: []byte(`{"message":"patch rejected"}`)}
			}
			switch {
			case m == http.MethodPost && strings.Contains(u, "/actions/runs/99/rerun"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: []byte(`{}`)}
			case m == http.MethodPost && strings.Contains(u, "/actions/runs/99/cancel"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusAccepted, Body: []byte(`{}`)}
			case m == http.MethodPost && strings.Contains(u, "/actions/workflows/ci.yml/dispatches"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNoContent, Body: nil}
			case m == http.MethodPost && strings.HasSuffix(u, "/releases"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: []byte(`{"id":1,"tag_name":"v1.2.3"}`)}
			case m == http.MethodPost && strings.Contains(u, "/issues/5/comments"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: []byte(`{"id":101,"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/5#issuecomment-101"}`)}
			case m == http.MethodPost && strings.HasSuffix(u, "/issues"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusCreated, Body: []byte(`{"number":88,"title":"New Bug","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/issues/88"}`)}
			case m == http.MethodPost && strings.HasSuffix(u, "/graphql"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"data":{"viewer":{"login":"konata"}}}`)}
			case m == http.MethodGet && strings.Contains(u, "/pulls/5"):
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"number":5,"title":"PR5","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/5"}`)}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"ok":true}`)}
			}
		},
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. 4 个此前漏网直接写分支：run rerun / run cancel / workflow run / release create 均须单次合并刷新且带 session_id。
	writeCmds := []string{
		"run rerun 99",
		"run cancel 99",
		"workflow run ci.yml --ref main",
		"release create v1.2.3",
	}
	for _, cmd := range writeCmds {
		mock.mu.Lock()
		mock.uiEffects = nil
		mock.mu.Unlock()
		resp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
			ToolName:  "gh",
			SessionId: "sess-write-1",
			InputJson: mustJSON(map[string]any{"command": cmd}),
		})
		if err != nil || !resp.GetOk() {
			t.Fatalf("gh %q failed: resp=%+v err=%v", cmd, resp, err)
		}
		mock.mu.Lock()
		effects := append([]*pluginv1.EmitUiEffectRequest(nil), mock.uiEffects...)
		mock.mu.Unlock()
		if len(effects) != 1 || !effects[0].GetRefreshView() || !effects[0].GetRefreshBoardStatus() || effects[0].GetSessionId() != "sess-write-1" {
			t.Fatalf("gh %q expected 1 merged uiEffect with session_id, got %+v", cmd, effects)
		}
	}

	// 2. 只读 GraphQL `gh api graphql -f query='{ viewer { login } }'` 不得误触发写后刷新。
	mock.mu.Lock()
	mock.uiEffects = nil
	mock.mu.Unlock()
	roResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		SessionId: "sess-write-1",
		InputJson: mustJSON(map[string]any{"command": `api graphql -f query="{ viewer { login } }"`}),
	})
	if err != nil || !roResp.GetOk() {
		t.Fatalf("readonly graphql api failed: resp=%+v err=%v", roResp, err)
	}
	mock.mu.Lock()
	roEffects := len(mock.uiEffects)
	mock.mu.Unlock()
	if roEffects != 0 {
		t.Fatalf("readonly graphql query must emit 0 refresh effects, got %d", roEffects)
	}

	// 3. pr close --comment 前置评论成功但后续 PATCH 失败：部分成功仍须清缓存并推送刷新。
	failNextPatch.Store(true)
	mock.mu.Lock()
	mock.uiEffects = nil
	mock.mu.Unlock()
	partResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "gh",
		SessionId: "sess-write-1",
		InputJson: mustJSON(map[string]any{"command": `pr close 5 --comment "closing now"`}),
	})
	failNextPatch.Store(false)
	if err != nil || partResp.GetOk() {
		t.Fatalf("expected patch failure response, got resp=%+v err=%v", partResp, err)
	}
	mock.mu.Lock()
	partEffects := append([]*pluginv1.EmitUiEffectRequest(nil), mock.uiEffects...)
	mock.mu.Unlock()
	if len(partEffects) != 1 || !partEffects[0].GetRefreshView() || !partEffects[0].GetRefreshBoardStatus() {
		t.Fatalf("partial-success close must emit 1 merged refresh effect, got %+v", partEffects)
	}

	// 4. 专用写工具 create_issue 必须只发出 1 次合并 EmitUiEffect（不得被 autoTrackMCPEntity 与 notifyViewRefresh 双刷看板）。
	mock.mu.Lock()
	mock.uiEffects = nil
	mock.mu.Unlock()
	cResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "create_issue",
		SessionId: "sess-write-1",
		InputJson: `{"title":"New Bug","body":"desc"}`,
	})
	if err != nil || !cResp.GetOk() {
		t.Fatalf("create_issue failed: %+v err=%v", cResp, err)
	}
	mock.mu.Lock()
	createEffects := append([]*pluginv1.EmitUiEffectRequest(nil), mock.uiEffects...)
	mock.mu.Unlock()
	if len(createEffects) != 1 || !createEffects[0].GetRefreshView() || !createEffects[0].GetRefreshBoardStatus() || createEffects[0].GetSessionId() != "sess-write-1" {
		t.Fatalf("create_issue must emit exactly 1 merged refresh effect, got %+v", createEffects)
	}
}

func TestConditionalRevalidateSnapshotConsistencyAndRateLimit(t *testing.T) {
	p := NewPlugin()
	var (
		mu             sync.Mutex
		issueTitle     = "Issue Version A"
		issueETag      = `"etag-issue-a"`
		commentsETag   = `"etag-comments-a"`
		graphqlCalls   int32
		returnRateLim  bool
		retryAfterSecs = "180"
	)

	mock := &mockHostClient{
		token:      "ghp_poll_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			mu.Lock()
			title := issueTitle
			iETag := issueETag
			cETag := commentsETag
			rl := returnRateLim
			ra := retryAfterSecs
			mu.Unlock()

			if rl {
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusTooManyRequests,
					Headers: map[string]string{
						"Retry-After":           ra,
						"X-RateLimit-Remaining": "0",
					},
					Body: []byte(`{"message":"secondary rate limit"}`),
				}
			}
			if strings.HasSuffix(u, "/graphql") {
				atomic.AddInt32(&graphqlCalls, 1)
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"data":{"repository":{"pullRequest":{"number":10,"title":"PR10","body":"hi","state":"OPEN","isDraft":false,"merged":false,"updatedAt":"2026-12-28T10:00:00Z","headRefName":"feat","headRefOid":"sha1","baseRefName":"main","author":{"login":"konata","avatarUrl":""},"comments":{"totalCount":0,"nodes":[]},"reviewThreads":{"nodes":[]},"commits":{"nodes":[]}}}}}`),
				}
			}
			if strings.Contains(u, "/issues/7/comments") {
				if req.GetHeaders()["If-None-Match"] == cETag {
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": cETag}}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": cETag}, Body: []byte(`[]`)}
			}
			if strings.Contains(u, "/issues/7") {
				if req.GetHeaders()["If-None-Match"] == iETag {
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": iETag}}
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"ETag": iETag},
					Body:       []byte(`{"number":7,"title":"` + title + `","body":"body","state":"open","user":{"login":"konata"},"updated_at":"2026-12-28T10:00:00Z"}`),
				}
			}
			if strings.Contains(u, "/pulls/10/reviews") {
				if req.GetHeaders()["If-None-Match"] == `"etag-rev-1"` {
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-rev-1"`}}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-rev-1"`}, Body: []byte(`[]`)}
			}
			if strings.Contains(u, "/issues/10/comments") {
				if req.GetHeaders()["If-None-Match"] == `"etag-c10-1"` {
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-c10-1"`}}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-c10-1"`}, Body: []byte(`[]`)}
			}
			if strings.Contains(u, "/pulls/10") {
				if req.GetHeaders()["If-None-Match"] == `"etag-pr10-1"` {
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-pr10-1"`}}
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Headers:    map[string]string{"ETag": `"etag-pr10-1"`},
					Body:       []byte(`{"number":10,"title":"PR10","state":"open","head":{"ref":"feat","sha":"sha1"},"base":{"ref":"main"},"updated_at":"2026-12-28T10:00:00Z","user":{"login":"konata"}}`),
				}
			}
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"not found"}`)}
		},
	}
	ctx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(mock, ""))

	// 1. 初始加载 Issue 切片版本 A。
	first, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#7:discussion"})
	if err != nil || first.GetErrorMessage() != "" || first.GetEtag() == "" {
		t.Fatalf("initial issue query failed: %+v err=%v", first, err)
	}
	etagA := first.GetEtag()

	// 2. 条件重验全部命中 304 -> 直接返回 NotModified 且 ETag 保持 etagA。
	notMod, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "issue:VerdorAI/VerdorDaemon#7:discussion",
		KnownEtag:  etagA,
		ParamsJson: `{"__verdor_revalidate":"conditional"}`,
	})
	if err != nil || !notMod.GetNotModified() || notMod.GetEtag() != etagA {
		t.Fatalf("expected 304 NotModified for unchanged issue, got %+v err=%v", notMod, err)
	}

	// 3. P0 关键判别场景（C-03）：上游更新为版本 B，且 Daemon 底层 httpCache 被另一路径刷新到版本 B，
	//    但客户端仍持有旧 etagA；此时针对版本 B 的探针虽然返回 HTTP 304，Daemon 绝不能误回 A 的 NotModified！
	mu.Lock()
	issueTitle = "Issue Version B"
	issueETag = `"etag-issue-b"`
	mu.Unlock()
	if _, fErr := p.fetchIssue(withConditionalRevalidate(ctx), pluginsdk.NewHostClient(mock, ""), "VerdorAI", "VerdorDaemon", 7); fErr != nil {
		t.Fatalf("background httpCache refresh to B failed: %v", fErr)
	}
	staleCheck, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "issue:VerdorAI/VerdorDaemon#7:discussion",
		KnownEtag:  etagA,
		ParamsJson: `{"__verdor_revalidate":"conditional"}`,
	})
	if err != nil || staleCheck.GetNotModified() || !strings.Contains(staleCheck.GetPayloadJson(), "Issue Version B") {
		t.Fatalf("client holding A must receive Version B instead of false 304, got %+v err=%v", staleCheck, err)
	}

	// 4. PR discussion：首次走 GraphQL (1 次)，首次条件探针建 REST 基线免 GraphQL，第二次条件探针全 304 仍零 GraphQL！
	pr1, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#10:discussion"})
	if err != nil || pr1.GetErrorMessage() != "" {
		t.Fatalf("initial PR discussion failed: %+v err=%v", pr1, err)
	}
	if atomic.LoadInt32(&graphqlCalls) != 1 {
		t.Fatalf("expected 1 GraphQL call initially, got %d", atomic.LoadInt32(&graphqlCalls))
	}
	for round := 1; round <= 2; round++ {
		prCond, cErr := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
			DataKey:    "pr:VerdorAI/VerdorDaemon#10:discussion",
			KnownEtag:  pr1.GetEtag(),
			ParamsJson: `{"__verdor_revalidate":"conditional"}`,
		})
		if cErr != nil || !prCond.GetNotModified() {
			t.Fatalf("round %d expected NotModified for unchanged PR, got %+v err=%v", round, prCond, cErr)
		}
	}
	if atomic.LoadInt32(&graphqlCalls) != 1 {
		t.Fatalf("expected 0 extra GraphQL calls on unchanged PR probes, got %d", atomic.LoadInt32(&graphqlCalls))
	}

	// 5. 限流冷却与正向抖动：Retry-After=180s 后计算等待时间不得早于服务端 180s 要求。
	mu.Lock()
	returnRateLim = true
	mu.Unlock()
	_, _ = p.fetchIssue(withConditionalRevalidate(ctx), pluginsdk.NewHostClient(mock, ""), "VerdorAI", "VerdorDaemon", 7)
	now := time.Now()
	cd, active := p.lookupActiveRateLimitCooldown("github.com", tokenCacheFingerprint("ghp_poll_tok", true), now)
	if !active || cd.Until.Sub(now) < 170*time.Second {
		t.Fatalf("expected active >=180s rate-limit cooldown, got active=%v cd=%+v", active, cd)
	}
	waitMs := computePositiveJitteredWaitMs(cd.Until, now, "issue:7")
	if int64(waitMs) < cd.Until.Sub(now).Milliseconds() {
		t.Fatalf("jittered wait %dms must never be earlier than server cooldown %dms", waitMs, cd.Until.Sub(now).Milliseconds())
	}

	// 6. 匿名态返回 _pollMeta.stopped = true (reason=anonymous)，禁止高频主动轮询。
	mu.Lock()
	returnRateLim = false
	mu.Unlock()
	anonMock := &mockHostClient{
		token:       "",
		remoteHost:  "github.com",
		remoteSlug:  "VerdorAI/VerdorDaemon",
		httpHandler: mock.httpHandler,
	}
	anonCtx := pluginsdk.WithCallHostClient(context.Background(), pluginsdk.NewHostClient(anonMock, ""))
	anonResp, err := p.Server().QueryData(anonCtx, &pluginv1.QueryDataRequest{DataKey: "issue:VerdorAI/VerdorDaemon#7:discussion"})
	if err != nil || anonResp.GetErrorMessage() != "" {
		t.Fatalf("anonymous issue query failed: %+v err=%v", anonResp, err)
	}
	var anonDoc struct {
		PollMeta slicePollMeta `json:"_pollMeta"`
	}
	if err := json.Unmarshal([]byte(anonResp.GetPayloadJson()), &anonDoc); err != nil {
		t.Fatalf("unmarshal anon payload: %v", err)
	}
	if !anonDoc.PollMeta.Stopped || anonDoc.PollMeta.Reason != "anonymous" {
		t.Fatalf("anonymous mode must stop high-frequency polling, got %+v", anonDoc.PollMeta)
	}
}
