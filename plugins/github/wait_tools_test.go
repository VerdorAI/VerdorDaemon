package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func withFastWaitTestHooks(t *testing.T, pollInterval, noChecksGrace time.Duration, timeoutFn func(int) time.Duration) {
	t.Helper()
	prevPoll := waitPollIntervalOverride
	prevGrace := waitNoChecksGraceOverride
	prevTimeout := waitTimeoutDurationOverride
	waitPollIntervalOverride = pollInterval
	waitNoChecksGraceOverride = noChecksGrace
	waitTimeoutDurationOverride = timeoutFn
	t.Cleanup(func() {
		waitPollIntervalOverride = prevPoll
		waitNoChecksGraceOverride = prevGrace
		waitTimeoutDurationOverride = prevTimeout
	})
}

func TestGetPRChecksWaitModeETag304AndLiveSpinningProgress(t *testing.T) {
	withFastWaitTestHooks(t, 5*time.Millisecond, 15*time.Millisecond, nil)

	ctx := context.Background()
	p := NewPlugin()
	mock := newTestMockHost("ghp_wait_test")
	mock.remoteHost = "github.com"
	mock.remoteSlug = "VerdorAI/VerdorDaemon"
	mock.branch = "feat/wait-checks"
	mock.headSHA = "abc1234567890"

	var checkCalls atomic.Int32
	var sawIfNoneMatch304 atomic.Bool

	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		inm := req.GetHeaders()["If-None-Match"]
		switch {
		case strings.Contains(u, "/pulls/251"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"number":251,"title":"Wait checks","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251","head":{"ref":"feat/wait-checks","sha":"abc1234567890"},"base":{"ref":"main"}}`),
			}
		case strings.Contains(u, "/check-runs"):
			n := checkCalls.Add(1)
			switch n {
			case 1:
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Headers:    map[string]string{"ETag": `"etag-chk-v1"`},
					Body:       []byte(`{"total_count":2,"check_runs":[{"name":"build","status":"in_progress","conclusion":""},{"name":"unit","status":"queued","conclusion":""}]}`),
				}
			case 2:
				if inm == `"etag-chk-v1"` {
					sawIfNoneMatch304.Store(true)
					return &pluginv1.HttpFetchResponse{
						StatusCode: http.StatusNotModified,
						Headers:    map[string]string{"ETag": `"etag-chk-v1"`},
					}
				}
				t.Errorf("expected If-None-Match=\"etag-chk-v1\" on 2nd poll, got %q", inm)
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"total_count":0,"check_runs":[]}`)}
			default:
				if inm != `"etag-chk-v1"` {
					t.Errorf("expected If-None-Match=\"etag-chk-v1\" on 3rd poll, got %q", inm)
				}
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Headers:    map[string]string{"ETag": `"etag-chk-v2"`},
					Body:       []byte(`{"total_count":2,"check_runs":[{"name":"build","status":"completed","conclusion":"success"},{"name":"unit","status":"completed","conclusion":"success"}]}`),
				}
			}
		case strings.Contains(u, "/commits/") && strings.HasSuffix(u, "/status"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Headers:    map[string]string{"ETag": `"etag-status-1"`},
				Body:       []byte(`{"state":"success","statuses":[]}`),
			}
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"not found"}`)}
		}
	}

	host := pluginsdk.NewHostClient(mock, "")
	resp, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "get_pr_checks",
		InputJson:   `{"number":251,"wait":true,"timeout_seconds":120}`,
		SessionId:   "sess-wait",
		Locale:      "zh-CN",
		ExecutionId: "nt_wait_pr",
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("get_pr_checks wait failed: resp=%+v err=%v", resp, err)
	}
	if !sawIfNoneMatch304.Load() {
		t.Fatalf("expected ETag If-None-Match -> 304 Not Modified on polling")
	}
	if checkCalls.Load() != 3 {
		t.Fatalf("expected 3 check-runs polls, got %d", checkCalls.Load())
	}

	var out struct {
		Waited         bool `json:"waited"`
		Completed      bool `json:"completed"`
		TimedOut       bool `json:"timed_out"`
		TimeoutSeconds int  `json:"timeout_seconds"`
		PollCount      int  `json:"poll_count"`
		TotalCount     int  `json:"total_count"`
	}
	if err := json.Unmarshal([]byte(resp.GetOutputJson()), &out); err != nil {
		t.Fatalf("unmarshal output: %v", err)
	}
	if !out.Waited || !out.Completed || out.TimedOut || out.TimeoutSeconds != 120 || out.PollCount != 3 {
		t.Fatalf("unexpected wait output: %+v", out)
	}
	if resp.GetTimelineCard().GetTone() != "done" {
		t.Fatalf("expected done terminal timeline card tone, got %q", resp.GetTimelineCard().GetTone())
	}

	// 验证轮询期间上报了 amber + spinning=true 实时进度帧。
	sawAmberSpin := false
	for _, rep := range mock.progressReports {
		if rep.GetTone() == "amber" && rep.Spinning != nil && *rep.Spinning {
			sawAmberSpin = true
			break
		}
	}
	if !sawAmberSpin {
		t.Fatalf("expected live progress with tone=amber and spinning=true, got %+v", mock.progressReports)
	}
}

func TestGetPRChecksWaitModeTimeoutReturnsAmberSnapshot(t *testing.T) {
	withFastWaitTestHooks(t, 5*time.Millisecond, 10*time.Millisecond, func(int) time.Duration {
		return 18 * time.Millisecond
	})

	ctx := context.Background()
	p := NewPlugin()
	mock := newTestMockHost("ghp_wait_timeout")
	mock.remoteHost = "github.com"
	mock.remoteSlug = "VerdorAI/VerdorDaemon"
	mock.branch = "feat/slow-ci"
	mock.headSHA = "def9876543210"
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		switch {
		case strings.Contains(u, "/check-runs"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Headers:    map[string]string{"ETag": `"etag-slow"`},
				Body:       []byte(`{"total_count":1,"check_runs":[{"name":"e2e","status":"in_progress","conclusion":""}]}`),
			}
		case strings.Contains(u, "/commits/") && strings.HasSuffix(u, "/status"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"state":"pending","statuses":[]}`)}
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{}`)}
		}
	}

	host := pluginsdk.NewHostClient(mock, "")
	resp, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "get_pr_checks",
		InputJson:   `{"wait":true,"timeout_seconds":30}`,
		SessionId:   "sess-timeout",
		Locale:      "zh-CN",
		ExecutionId: "nt_wait_timeout",
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("expected non-error snapshot on timeout, got resp=%+v err=%v", resp, err)
	}
	var out struct {
		Waited    bool `json:"waited"`
		Completed bool `json:"completed"`
		TimedOut  bool `json:"timed_out"`
	}
	_ = json.Unmarshal([]byte(resp.GetOutputJson()), &out)
	if !out.Waited || out.Completed || !out.TimedOut {
		t.Fatalf("expected waited=true completed=false timed_out=true, got %+v", out)
	}
	if resp.GetTimelineCard().GetTone() != "amber" || resp.GetTimelineCard().GetBadges()[0].GetLabel() != "等待超时" {
		t.Fatalf("expected amber timeout card, got %+v", resp.GetTimelineCard())
	}
}

func TestGetActionRunAndGHRunWatchWaitModeETag(t *testing.T) {
	withFastWaitTestHooks(t, 5*time.Millisecond, 10*time.Millisecond, nil)

	// 验证 gh run watch / pr checks --watch / check --watch 均为只读免审批命令。
	for _, cmd := range []string{"run watch 9001", "run view 9001 --watch", "pr checks 251 --watch", "check 251 --watch"} {
		if IsGHProxyCommandWrite(`{"command":"` + cmd + `"}`) {
			t.Fatalf("expected %q to be read-only (no approval required)", cmd)
		}
	}

	ctx := context.Background()
	p := NewPlugin()
	mock := newTestMockHost("ghp_action_wait")
	mock.remoteHost = "github.com"
	mock.remoteSlug = "VerdorAI/VerdorDaemon"
	mock.branch = "main"

	var runCalls atomic.Int32
	var jobsCalls atomic.Int32
	var sawRun304 atomic.Bool
	var sawJobs304 atomic.Bool

	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		inm := req.GetHeaders()["If-None-Match"]
		switch {
		case strings.Contains(u, "/actions/runs?per_page=1"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"total_count":1,"workflow_runs":[{"id":9001,"run_number":42,"name":"CI","display_title":"build & test","status":"in_progress","head_branch":"main","head_sha":"aaa1111","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001"}]}`),
			}
		case strings.Contains(u, "/actions/runs/9001/jobs"):
			jn := jobsCalls.Add(1)
			switch jn {
			case 1:
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Headers:    map[string]string{"ETag": `"etag-jobs-1"`},
					Body:       []byte(`{"total_count":2,"jobs":[{"id":1,"run_id":9001,"name":"Lint","status":"completed","conclusion":"failure"},{"id":2,"run_id":9001,"name":"Test","status":"in_progress","steps":[{"number":1,"name":"go test","status":"in_progress"}]}]}`),
				}
			case 2:
				if inm == `"etag-jobs-1"` {
					sawJobs304.Store(true)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-jobs-1"`}}
				}
				t.Errorf("expected If-None-Match=\"etag-jobs-1\" on 2nd jobs poll, got %q", inm)
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"total_count":0,"jobs":[]}`)}
			default:
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Headers:    map[string]string{"ETag": `"etag-jobs-2"`},
					Body:       []byte(`{"total_count":2,"jobs":[{"id":1,"run_id":9001,"name":"Lint","status":"completed","conclusion":"failure"},{"id":2,"run_id":9001,"name":"Test","status":"completed","conclusion":"success"}]}`),
				}
			}
		case strings.HasSuffix(u, "/actions/runs/9001"):
			n := runCalls.Add(1)
			switch n {
			case 1:
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Headers:    map[string]string{"ETag": `"etag-run-1"`},
					Body:       []byte(`{"id":9001,"run_number":42,"name":"CI","display_title":"build & test","status":"in_progress","head_branch":"main","head_sha":"aaa1111","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001"}`),
				}
			case 2:
				if inm == `"etag-run-1"` {
					sawRun304.Store(true)
					return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotModified, Headers: map[string]string{"ETag": `"etag-run-1"`}}
				}
				t.Errorf("expected If-None-Match=\"etag-run-1\", got %q", inm)
				return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"id":9001,"status":"in_progress"}`)}
			default:
				return &pluginv1.HttpFetchResponse{
					StatusCode: 200,
					Headers:    map[string]string{"ETag": `"etag-run-2"`},
					Body:       []byte(`{"id":9001,"run_number":42,"name":"CI","display_title":"build & test","status":"completed","conclusion":"failure","head_branch":"main","head_sha":"aaa1111","html_url":"https://github.com/VerdorAI/VerdorDaemon/actions/runs/9001"}`),
				}
			}
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"not found"}`)}
		}
	}

	host := pluginsdk.NewHostClient(mock, "")
	resp, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "get_action_run",
		InputJson:   `{"wait":true,"timeout_seconds":240}`,
		SessionId:   "sess-act",
		Locale:      "zh-CN",
		ExecutionId: "nt_action_wait",
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("get_action_run wait failed: resp=%+v err=%v", resp, err)
	}
	if !sawRun304.Load() || !sawJobs304.Load() {
		t.Fatalf("expected ETag 304 on both run (%v) and jobs (%v)", sawRun304.Load(), sawJobs304.Load())
	}

	// 运行期间因为 Lint 已失败而 Test 仍在运行，进度帧应上报 destructive + spinning=true。
	sawDestructiveSpin := false
	for _, rep := range mock.progressReports {
		if rep.GetTone() == "destructive" && rep.Spinning != nil && *rep.Spinning {
			sawDestructiveSpin = true
			break
		}
	}
	if !sawDestructiveSpin {
		t.Fatalf("expected live progress with tone=destructive and spinning=true while job already failed")
	}

	card := resp.GetTimelineCard()
	if card == nil || card.GetTone() != "destructive" || len(card.GetActions()) != 1 || card.GetActions()[0].GetTargetId() != "run-VerdorAI/VerdorDaemon#9001" || len(card.GetCompactSduiNodes()) != 1 {
		t.Fatalf("unexpected get_action_run timeline card: %+v", card)
	}

	// 再验证 gh run watch 9001（已终态时 1 轮直接返回，且附带 run 动作卡）。
	ghResp, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "gh",
		InputJson:   `{"command":"run watch 9001 --timeout 60"}`,
		SessionId:   "sess-act",
		Locale:      "zh-CN",
		ExecutionId: "nt_gh_run_watch",
	})
	if err != nil || !ghResp.GetOk() {
		t.Fatalf("gh run watch failed: resp=%+v err=%v", ghResp, err)
	}
	if !strings.Contains(ghResp.GetOutputJson(), `"waited":true`) || !strings.Contains(ghResp.GetOutputJson(), `"completed":true`) {
		t.Fatalf("expected gh run watch waited+completed output, got %s", ghResp.GetOutputJson())
	}
}
