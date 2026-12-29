package github

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestCarbonAuditQuotaAnd304Hardening(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// 1. P0-1：普通工作区文件保存（WorkspaceChanged）不清空 ETag 也不广播刷新；
	//    git_head_changed 仅软失效 fetchedAt 并保留 ETag/Body 与不可变 YAML/日志缓存，下次直接命中 304。
	t.Run("workspace_event_preserves_etags_and_soft_invalidation", func(t *testing.T) {
		var issueHits, issue304 atomic.Int32
		mock := &mockHostClient{
			token:      "ghp_p01",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				if strings.HasSuffix(req.GetUrl(), "/issues/101") {
					issueHits.Add(1)
					if req.GetHeaders()["If-None-Match"] == `"etag-i101"` {
						issue304.Add(1)
						return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-i101"`}}
					}
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-i101"`}, Body: []byte(`{"number":101,"title":"Quota","state":"open"}`)}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			},
		}
		p, host := NewPlugin(), pluginsdk.NewHostClient(mock, "")
		if _, err := p.fetchIssue(ctx, host, "VerdorAI", "VerdorDaemon", 101); err != nil {
			t.Fatalf("seed fetchIssue failed: %v", err)
		}
		p.mu.Lock()
		p.workflowYAMLCache["github.com|VerdorAI/VerdorDaemon|sha|ci.yml"] = []parsedYAMLWorkflowJob{{Key: "b", Name: "Build"}}
		p.completedJobLogCache["github.com|VerdorAI/VerdorDaemon|9"] = cachedActionJobLog{rawLog: "ok"}
		p.mu.Unlock()

		// 普通文件保存事件不得触发刷新或失效。
		_, _ = p.OnEvent(ctx, host, &pluginv1.OnEventRequest{
			Events: []*pluginv1.PluginEventEnvelope{{Cursor: 1, Domain: "events:workspace", EventType: "workspace_changed"}},
		})
		if len(mock.uiEffects) != 0 {
			t.Fatalf("ordinary workspace_changed must not emit UI refresh, got %d", len(mock.uiEffects))
		}
		if _, err := p.fetchIssue(ctx, host, "VerdorAI", "VerdorDaemon", 101); err != nil {
			t.Fatalf("cached fetchIssue failed: %v", err)
		}
		if issueHits.Load() != 1 {
			t.Fatalf("ordinary workspace_changed must not invalidate soft TTL, got %d hits", issueHits.Load())
		}

		// git_head_changed 软失效：保留 ETag（下次直出 304）且保留不可变 YAML/日志缓存。
		_, _ = p.OnEvent(ctx, host, &pluginv1.OnEventRequest{
			Events: []*pluginv1.PluginEventEnvelope{{Cursor: 2, Domain: "events:workspace", EventType: "git_head_changed"}},
		})
		if len(mock.uiEffects) != 1 {
			t.Fatalf("git_head_changed should emit 1 refresh, got %d", len(mock.uiEffects))
		}
		if _, err := p.fetchIssue(ctx, host, "VerdorAI", "VerdorDaemon", 101); err != nil {
			t.Fatalf("post-soft-invalidation fetchIssue failed: %v", err)
		}
		if issue304.Load() != 1 {
			t.Fatalf("soft invalidation must preserve ETag for 304 revalidation, got 304=%d", issue304.Load())
		}
		p.mu.Lock()
		if len(p.workflowYAMLCache) != 1 || len(p.completedJobLogCache) != 1 {
			p.mu.Unlock()
			t.Fatalf("soft invalidation must keep immutable YAML and completed log caches")
		}
		p.mu.Unlock()
	})

	// 2. P0-2：未过期冷却期不得被并发 304/200 清除，且 QueryData 与 GetBoardStatus 在冷却期零上游请求。
	t.Run("cooldown_not_cleared_by_304_and_blocks_board_and_query", func(t *testing.T) {
		var upstreamHits atomic.Int32
		trackJSON, _ := json.Marshal(storedBoardSessionState{
			Tracks: []storedBoardTrack{{
				ItemID: "pr:VerdorAI/VerdorDaemon#7", Kind: "pr", Owner: "VerdorAI", Repo: "VerdorDaemon",
				Number: 7, Title: "Cached PR", State: "open", Lifecycle: "active", TrackSource: "manual",
				CanonicalURL: "https://github.com/VerdorAI/VerdorDaemon/pull/7", OpenViewID: "pr-VerdorAI/VerdorDaemon#7",
			}},
		})
		mock := &mockHostClient{
			token:      "ghp_p02",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			settings:   map[string]string{boardTracksKeyPrefix + "sess-1": string(trackJSON)},
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				upstreamHits.Add(1)
				if req.GetHeaders()["If-None-Match"] == `"etag-keep"` {
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-keep"`}}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Headers: map[string]string{"ETag": `"etag-keep"`}, Body: []byte(`{"number":9,"title":"Seed","state":"open"}`)}
			},
		}
		p, host := NewPlugin(), pluginsdk.NewHostClient(mock, "")
		fp := tokenCacheFingerprint("ghp_p02", true)
		if _, err := p.fetchIssue(ctx, host, "VerdorAI", "VerdorDaemon", 9); err != nil {
			t.Fatalf("seed fetchIssue #9 failed: %v", err)
		}
		p.recordRateLimitCooldown("github.com", fp, http.StatusTooManyRequests, http.Header{"Retry-After": []string{"180"}}, time.Now())

		// 304 响应绝不可清除未过期的限流冷却。
		if _, err := p.fetchIssue(withConditionalRevalidate(ctx), host, "VerdorAI", "VerdorDaemon", 9); err != nil {
			t.Fatalf("304 revalidation failed: %v", err)
		}
		if _, active := p.lookupActiveRateLimitCooldown("github.com", fp, time.Now()); !active {
			t.Fatalf("304 Not Modified must NOT clear unexpired rateLimitCooldown")
		}

		// 冷却期内 QueryData 与 GetBoardStatus 必须零上游请求。
		before := upstreamHits.Load()
		qResp, qErr := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#7:overview"})
		if qErr != nil || qResp.GetErrorMessage() == "" {
			t.Fatalf("expected cooldown guard in QueryData, resp=%+v err=%v", qResp, qErr)
		}
		bResp, bErr := p.GetBoardStatus(ctx, host, &pluginv1.GetBoardStatusRequest{SessionId: "sess-1"})
		if bErr != nil || len(bResp.GetItems()) != 1 {
			t.Fatalf("GetBoardStatus during cooldown should render persisted snapshot, items=%d err=%v", len(bResp.GetItems()), bErr)
		}
		if upstreamHits.Load() != before {
			t.Fatalf("expected 0 upstream hits during active cooldown, got +%d", upstreamHits.Load()-before)
		}
	})

	// 3. P0-3 & P2-1：run:*:job_log:* 零调 /check-runs；外部 CheckRun 404 负缓存 + 15s 退让；skipped 零打 /logs。
	t.Run("external_check_negative_cache_and_skipped_no_log_404", func(t *testing.T) {
		var checkRunHits, extJobHits, skippedLogHits atomic.Int32
		mock := &mockHostClient{
			token:      "ghp_p03",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				u := req.GetUrl()
				switch {
				case strings.HasSuffix(u, "/check-runs/7001"):
					checkRunHits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"id":7001,"name":"CI","status":"completed","conclusion":"skipped"}`)}
				case strings.HasSuffix(u, "/actions/jobs/7001"):
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"id":7001,"run_id":99,"name":"SkippedJob","status":"completed","conclusion":"skipped"}`)}
				case strings.HasSuffix(u, "/actions/jobs/7001/logs"):
					skippedLogHits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
				case strings.HasSuffix(u, "/actions/jobs/7002"):
					extJobHits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
				case strings.HasSuffix(u, "/check-runs/7002"):
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"id":7002,"name":"Vercel","status":"in_progress"}`)}
				default:
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
				}
			},
		}
		p, host := NewPlugin(), pluginsdk.NewHostClient(mock, "")

		// run:*:job_log:* 禁止打 /check-runs；skipped 任务禁止打 /logs。
		resp, err := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "run:VerdorAI/VerdorDaemon#99:job_log:7001"})
		if err != nil || resp.GetErrorMessage() != "" {
			t.Fatalf("skipped job log failed: err=%v msg=%q", err, resp.GetErrorMessage())
		}
		if checkRunHits.Load() != 0 || skippedLogHits.Load() != 0 {
			t.Fatalf("expected checkRunHits=0 skippedLogHits=0, got %d / %d", checkRunHits.Load(), skippedLogHits.Load())
		}

		// 外部 CheckRun 7002：首次 404 后记录负缓存，二次轮询 0 次重打 /actions/jobs/7002，且间隔退让为 15s。
		ext1, _ := p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#7:check_log:7002"})
		if ext1.GetStaleAfterMs() != activeChecksPollIntervalMs {
			t.Fatalf("external running check should poll at %dms, got %d", activeChecksPollIntervalMs, ext1.GetStaleAfterMs())
		}
		_, _ = p.QueryData(ctx, host, &pluginv1.QueryDataRequest{DataKey: "pr:VerdorAI/VerdorDaemon#7:check_log:7002", ParamsJson: `{"__verdor_revalidate":"conditional"}`})
		if extJobHits.Load() != 1 {
			t.Fatalf("external check negative cache should prevent repeated /actions/jobs 404, got %d hits", extJobHits.Load())
		}
	})

	// 4. P1-1 / P1-3 / P1-4：40 位 SHA 严格校验 + 404 YAML 负缓存 + storeHTTPCache 单条淘汰 + resetRuntimeState 清理。
	t.Run("strict_sha_yaml_404_cache_lru_eviction_and_reset", func(t *testing.T) {
		var shortHits, sha404Hits atomic.Int32
		yamlB64 := base64.StdEncoding.EncodeToString([]byte("name: CI\njobs:\n  t:\n    name: Test\n"))
		const sha40 = "abcdef0123456789abcdef0123456789abcdef01"
		mock := &mockHostClient{
			token:      "ghp_p13",
			remoteHost: "github.com",
			remoteSlug: "VerdorAI/VerdorDaemon",
			httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
				if strings.Contains(req.GetUrl(), "ref=deadbeef") {
					shortHits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(`{"encoding":"base64","content":"` + yamlB64 + `"}`)}
				}
				if strings.Contains(req.GetUrl(), "ref="+sha40) {
					sha404Hits.Add(1)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
				}
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			},
		}
		p, host := NewPlugin(), pluginsdk.NewHostClient(mock, "")

		// 7/8 位十六进制分支名不得当作不可变 SHA 写入永久 YAML 缓存。
		_ = p.fetchWorkflowYAMLJobs(ctx, host, "VerdorAI", "VerdorDaemon", ".github/workflows/ci.yml", "deadbeef")
		p.mu.Lock()
		if len(p.workflowYAMLCache) != 0 || shortHits.Load() != 1 {
			p.mu.Unlock()
			t.Fatalf("short hex ref must not enter immutable workflowYAMLCache")
		}
		p.mu.Unlock()

		// 40 位 SHA 命中 404 应写入空切片负缓存，二次查询 0 次上游调用。
		_ = p.fetchWorkflowYAMLJobs(ctx, host, "VerdorAI", "VerdorDaemon", ".github/workflows/missing.yml", sha40)
		_ = p.fetchWorkflowYAMLJobs(ctx, host, "VerdorAI", "VerdorDaemon", ".github/workflows/missing.yml", sha40)
		if sha404Hits.Load() != 1 {
			t.Fatalf("40-char SHA missing YAML should negative-cache 404, got %d hits", sha404Hits.Load())
		}

		// storeHTTPCache 满容时只淘汰最旧 1 条，绝不 128 条全清空雪崩。
		for i := range maxCachedEntries + 5 {
			p.storeHTTPCache("k-"+strconv.Itoa(i), `"e"`, "application/json", nil, []byte("{}"))
		}
		p.mu.Lock()
		httpCount := len(p.httpCache)
		p.mu.Unlock()
		if httpCount != maxCachedEntries {
			t.Fatalf("storeHTTPCache should evict single oldest entry (keep %d), got %d", maxCachedEntries, httpCount)
		}

		// resetRuntimeState 必须清空所有新增有界缓存表。
		p.mu.Lock()
		p.completedJobLogCache["x"] = cachedActionJobLog{rawLog: "log"}
		p.nonActionJobIDs["y"] = struct{}{}
		p.unavailableCheckRunIDs["z"] = struct{}{}
		p.completedJobSeenAt["w"] = time.Now()
		p.mu.Unlock()
		p.resetRuntimeState()
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.workflowYAMLCache) != 0 || len(p.completedJobLogCache) != 0 ||
			len(p.nonActionJobIDs) != 0 || len(p.unavailableCheckRunIDs) != 0 || len(p.completedJobSeenAt) != 0 {
			t.Fatalf("resetRuntimeState failed to clear bounded caches")
		}
	})
}
