package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestGitHubBenchmarkToolsProgressAndTimelineCards(t *testing.T) {
	ctx := context.Background()
	p := NewPlugin()
	mock := newTestMockHost("ghp_test_token")
	mock.remoteHost = "github.com"
	mock.remoteSlug = "VerdorAI/VerdorDaemon"
	mock.branch = "feat/plugin-timeline"
	mock.headSHA = "abc1234567890"
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		switch {
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"number":251,"title":"Plugin timeline","state":"open","head":{"ref":"feat/plugin-timeline","sha":"abc1234567890"},"base":{"ref":"main"}}`),
			}
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/check-runs"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 200,
				Body:       []byte(`{"total_count":2,"check_runs":[{"name":"unit-test","status":"completed","conclusion":"success"},{"name":"lint","status":"completed","conclusion":"failure"}]}`),
			}
		case req.GetMethod() == http.MethodGet && strings.Contains(u, "/commits/") && strings.HasSuffix(u, "/status"):
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"state":"failure","statuses":[]}`)}
		case req.GetMethod() == http.MethodPost && strings.HasSuffix(u, "/pulls"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 201,
				Body:       []byte(`{"number":252,"title":"New PR","state":"open","html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/252"}`),
			}
		case req.GetMethod() == http.MethodPost && strings.Contains(u, "/pulls/251/comments"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 201,
				Body:       []byte(`{"id":9001,"path":"internal/plugin/broker_tools.go","line":42,"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251#discussion_r9001"}`),
			}
		case req.GetMethod() == http.MethodPost && strings.Contains(u, "/issues/251/comments"):
			return &pluginv1.HttpFetchResponse{
				StatusCode: 201,
				Body:       []byte(`{"id":9002,"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/251#issuecomment-9002"}`),
			}
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"not found"}`)}
		}
	}
	host := pluginsdk.NewHostClient(mock, "")

	// 1. get_pr_checks：2 阶段进度 + 失败检查紧凑 SDUI + OPEN_VIEW(pr-* + detail_tab=checks)
	resp1, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "get_pr_checks",
		InputJson:   `{"number":251}`,
		SessionId:   "sess-gh",
		Locale:      "zh-CN",
		ExecutionId: "nt_gh_checks",
	})
	if err != nil || !resp1.GetOk() || resp1.GetTimelineCard() == nil {
		t.Fatalf("get_pr_checks failed: resp=%+v err=%v", resp1, err)
	}
	c1 := resp1.GetTimelineCard()
	if c1.GetTone() != "destructive" || len(c1.GetActions()) != 1 || c1.GetActions()[0].GetTargetId() != "pr-VerdorAI/VerdorDaemon#251" || len(c1.GetCompactSduiNodes()) != 1 || len(c1.GetFields()) != 0 {
		t.Fatalf("unexpected get_pr_checks timeline card: %+v", c1)
	}
	if len(mock.progressReports) < 2 || mock.progressReports[0].GetExecutionId() != "nt_gh_checks" {
		t.Fatalf("expected >=2 progress reports with execution_id, got %d", len(mock.progressReports))
	}

	// 2. create_pull_request（校验中文 badge 与零冗余 fields）
	resp2, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "create_pull_request",
		InputJson:   `{"title":"New PR","head":"feat/plugin-timeline","base":"main"}`,
		SessionId:   "sess-gh",
		Locale:      "zh-CN",
		ExecutionId: "nt_gh_pr",
	})
	if err != nil || !resp2.GetOk() || resp2.GetTimelineCard() == nil || resp2.GetTimelineCard().GetActions()[0].GetTargetId() != "pr-VerdorAI/VerdorDaemon#252" || len(resp2.GetTimelineCard().GetFields()) != 0 || resp2.GetTimelineCard().GetBadges()[0].GetLabel() != "开放中" {
		t.Fatalf("create_pull_request timeline card invalid: resp=%+v err=%v", resp2, err)
	}

	// 3. review_pull_request_line
	resp3, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "review_pull_request_line",
		InputJson:   `{"number":251,"path":"internal/plugin/broker_tools.go","line":42,"body":"LGTM"}`,
		SessionId:   "sess-gh",
		Locale:      "zh-CN",
		ExecutionId: "nt_gh_rev",
	})
	if err != nil || !resp3.GetOk() || resp3.GetTimelineCard() == nil || !strings.Contains(resp3.GetTimelineCard().GetActions()[0].GetPayloadJson(), "active_file") {
		t.Fatalf("review_pull_request_line timeline card invalid: resp=%+v err=%v", resp3, err)
	}

	// 4. comment_issue_or_pr
	resp4, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "comment_issue_or_pr",
		InputJson:   `{"number":251,"body":"nice"}`,
		SessionId:   "sess-gh",
		Locale:      "zh-CN",
		ExecutionId: "nt_gh_cmt",
	})
	if err != nil || !resp4.GetOk() || resp4.GetTimelineCard() == nil || resp4.GetTimelineCard().GetActions()[0].GetTargetId() != "pr-VerdorAI/VerdorDaemon#251" {
		t.Fatalf("comment_issue_or_pr timeline card invalid: resp=%+v err=%v", resp4, err)
	}

	// 5. gh proxy
	resp5, err := p.CallTool(ctx, host, &pluginv1.CallToolRequest{
		ToolName:    "gh",
		InputJson:   `{"command":"check 251"}`,
		SessionId:   "sess-gh",
		Locale:      "zh-CN",
		ExecutionId: "nt_gh_proxy",
	})
	if err != nil || !resp5.GetOk() || resp5.GetTimelineCard() == nil || len(resp5.GetTimelineCard().GetActions()) != 1 {
		t.Fatalf("gh proxy timeline card invalid: resp=%+v err=%v", resp5, err)
	}

	// 6. 校验 manifest.json 16 项工具均补齐 timelineDefaultTitle、timelineIcon 与双语 toolTimelineTitles。
	var m struct {
		I18n map[string]struct {
			ToolTimelineTitles map[string]string `json:"toolTimelineTitles"`
		} `json:"i18n"`
		Tools []struct {
			Name                 string `json:"name"`
			TimelineDefaultTitle string `json:"timelineDefaultTitle"`
			TimelineIcon         string `json:"timelineIcon"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(ManifestRaw(), &m); err != nil {
		t.Fatalf("unmarshal github manifest.json: %v", err)
	}
	if len(m.Tools) != 16 {
		t.Fatalf("expected 16 github tools, got %d", len(m.Tools))
	}
	for _, tool := range m.Tools {
		if tool.TimelineDefaultTitle == "" || tool.TimelineIcon == "" {
			t.Fatalf("tool %q missing timelineDefaultTitle or timelineIcon", tool.Name)
		}
		if m.I18n["zh-CN"].ToolTimelineTitles[tool.Name] == "" || m.I18n["en-US"].ToolTimelineTitles[tool.Name] == "" {
			t.Fatalf("tool %q missing localized toolTimelineTitles", tool.Name)
		}
	}
}
