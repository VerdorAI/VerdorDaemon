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

func TestResolveLinkCardStructuredAuthorDiffStatsAndIssueUpgradeToPR(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_link_card_token")
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		ok := func(body string) *pluginv1.HttpFetchResponse {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(body)}
		}
		switch {
		case strings.Contains(u, "/repos/VerdorAI/VerdorDesktop/issues/251"):
			// `/issues/251` 带 pull_request 标记，应自动升格为完整 PR 卡片（适配 `VerdorAI/VerdorDesktop#251` 短代码）
			return ok(`{"number":251,"title":"feat: chat github polish","body":"Polish cards","state":"open","html_url":"https://github.com/VerdorAI/VerdorDesktop/pull/251","user":{"login":"xiao_lfeng"},"pull_request":{"url":"https://api.github.com/repos/VerdorAI/VerdorDesktop/pulls/251"}}`)
		case strings.Contains(u, "/repos/VerdorAI/VerdorDesktop/pulls/251"):
			return ok(`{"number":251,"title":"feat: chat github polish","body":"Polish cards","state":"open","html_url":"https://github.com/VerdorAI/VerdorDesktop/pull/251","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/polish","sha":"abc1234"},"base":{"ref":"main"},"additions":128,"deletions":34,"changed_files":6,"review_decision":"APPROVED"}`)
		case strings.Contains(u, "/repos/VerdorAI/VerdorDesktop/issues/77"):
			return ok(`{"number":77,"title":"Fix i18n keys","body":"Duplicate key bug","state":"closed","state_reason":"completed","comments":4,"labels":[{"name":"bug"},{"name":"i18n"}],"html_url":"https://github.com/VerdorAI/VerdorDesktop/issues/77","user":{"login":"konata"}}`)
		case strings.Contains(u, "/repos/VerdorAI/VerdorDesktop/commits/8a96102d"):
			return ok(`{"sha":"8a96102d123456","html_url":"https://github.com/VerdorAI/VerdorDesktop/commit/8a96102d123456","commit":{"message":"fix(i18n): merge duplicate sdui key\n\nmore body","author":{"name":"Xiao"}},"author":{"login":"xiao_lfeng"},"stats":{"additions":42,"deletions":9}}`)
		default:
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"Not Found"}`)}
		}
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. `/issues/251` 自动升格为完整 PR 卡片并填充 Author / DiffStats / OpenViewId
	upgraded, err := p.ResolveLinkCard(ctx, hc, &pluginv1.ResolveLinkCardRequest{
		Url:    "https://github.com/VerdorAI/VerdorDesktop/issues/251",
		Locale: "zh-CN",
	})
	if err != nil || !upgraded.GetOk() || upgraded.GetCard() == nil {
		t.Fatalf("ResolveLinkCard(/issues/251) failed: resp=%+v err=%v", upgraded, err)
	}
	prCard := upgraded.GetCard()
	if prCard.GetOpenViewId() != "pr-VerdorAI/VerdorDesktop#251" || !strings.HasSuffix(prCard.GetCanonicalUrl(), "/pull/251") {
		t.Fatalf("expected upgraded PR route, got openViewId=%q canonical=%q", prCard.GetOpenViewId(), prCard.GetCanonicalUrl())
	}
	if prCard.GetAuthor().GetName() != "@xiao_lfeng" {
		t.Fatalf("expected structured author @xiao_lfeng, got %+v", prCard.GetAuthor())
	}
	if prCard.GetDiffStats().GetAdditions() != 128 || prCard.GetDiffStats().GetDeletions() != 34 {
		t.Fatalf("expected diff stats +128/-34, got %+v", prCard.GetDiffStats())
	}

	// 2. 纯 Issue 填充 Author、评论数与标签，图标为 completed(circle-check)
	issueResp, err := p.ResolveLinkCard(ctx, hc, &pluginv1.ResolveLinkCardRequest{
		Url:    "https://github.com/VerdorAI/VerdorDesktop/issues/77",
		Locale: "zh-CN",
	})
	if err != nil || !issueResp.GetOk() || issueResp.GetCard() == nil {
		t.Fatalf("ResolveLinkCard(/issues/77) failed: resp=%+v err=%v", issueResp, err)
	}
	if issueResp.GetCard().GetAuthor().GetName() != "@konata" {
		t.Fatalf("expected issue author @konata, got %+v", issueResp.GetCard().GetAuthor())
	}
	if len(issueResp.GetCard().GetBadges()) == 0 || issueResp.GetCard().GetBadges()[0].GetIcon() != "circle-check" {
		t.Fatalf("expected completed issue icon circle-check, got %+v", issueResp.GetCard().GetBadges())
	}

	// 3. Commit 填充 Author 与 DiffStats
	commitResp, err := p.ResolveLinkCard(ctx, hc, &pluginv1.ResolveLinkCardRequest{
		Url:    "https://github.com/VerdorAI/VerdorDesktop/commit/8a96102d",
		Locale: "zh-CN",
	})
	if err != nil || !commitResp.GetOk() || commitResp.GetCard() == nil {
		t.Fatalf("ResolveLinkCard(/commit/8a96102d) failed: resp=%+v err=%v", commitResp, err)
	}
	if commitResp.GetCard().GetAuthor().GetName() != "@xiao_lfeng" || commitResp.GetCard().GetDiffStats().GetAdditions() != 42 {
		t.Fatalf("unexpected commit card author/diffStats: author=%+v diff=%+v", commitResp.GetCard().GetAuthor(), commitResp.GetCard().GetDiffStats())
	}
}

func TestQueryDataRefLookupMultiRepoPrioritizesOpenFirst(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_multi_repo_token")
	mock.mounts = []mockMountSpec{
		{mountID: "m-desktop", alias: "VerdorDesktop", remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorDesktop", branch: "main", sortOrder: 0},
		{mountID: "m-cli", alias: "VerdorCLI", remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorCLI", branch: "main", sortOrder: 1},
		{mountID: "m-daemon", alias: "VerdorDaemon", remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorDaemon", branch: "main", sortOrder: 2},
		{mountID: "m-hub", alias: "VerdorHub", remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorHub", branch: "main", sortOrder: 3},
	}
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		ok := func(body string) *pluginv1.HttpFetchResponse {
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: []byte(body)}
		}
		switch {
		// 主仓 VerdorDesktop: Merged PR #251
		case strings.Contains(u, "/repos/VerdorAI/VerdorDesktop/issues/251"):
			return ok(`{"number":251,"title":"Desktop merged PR","state":"closed","pull_request":{},"user":{"login":"alice"}}`)
		case strings.Contains(u, "/repos/VerdorAI/VerdorDesktop/pulls/251"):
			return ok(`{"number":251,"title":"Desktop merged PR","state":"closed","merged":true,"head":{"ref":"a","sha":"1"},"base":{"ref":"main"},"user":{"login":"alice"},"additions":10,"deletions":2}`)
		// VerdorCLI: Closed Issue #251
		case strings.Contains(u, "/repos/VerdorAI/VerdorCLI/issues/251"):
			return ok(`{"number":251,"title":"CLI closed issue","state":"closed","state_reason":"not_planned","user":{"login":"bob"}}`)
		// VerdorDaemon: Open PR #251（虽然排在第 3 个挂载，但状态为 open，必须排第 0 位！）
		case strings.Contains(u, "/repos/VerdorAI/VerdorDaemon/issues/251"):
			return ok(`{"number":251,"title":"Daemon active open PR","state":"open","pull_request":{},"user":{"login":"xiao_lfeng"}}`)
		case strings.Contains(u, "/repos/VerdorAI/VerdorDaemon/pulls/251"):
			return ok(`{"number":251,"title":"Daemon active open PR","state":"open","head":{"ref":"feat/open","sha":"2"},"base":{"ref":"main"},"user":{"login":"xiao_lfeng"},"additions":88,"deletions":12}`)
		default:
			// VerdorHub: 404，应自动跳过
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound, Body: []byte(`{"message":"Not Found"}`)}
		}
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	resp, err := p.QueryData(ctx, hc, &pluginv1.QueryDataRequest{
		DataKey:    "ref:lookup",
		ParamsJson: `{"number":251}`,
		Locale:     "zh-CN",
	})
	if err != nil || resp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(ref:lookup) failed: resp=%+v err=%v", resp, err)
	}

	var decoded struct {
		Number     int `json:"number"`
		Candidates []struct {
			Repo       string         `json:"repo"`
			ShortRepo  string         `json:"shortRepo"`
			Kind       string         `json:"kind"`
			State      string         `json:"state"`
			Icon       string         `json:"icon"`
			IconTone   string         `json:"iconTone"`
			OpenViewID string         `json:"openViewId"`
			Card       map[string]any `json:"card"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &decoded); err != nil {
		t.Fatalf("unmarshal ref:lookup payload failed: %v (raw=%s)", err, resp.GetPayloadJson())
	}
	if decoded.Number != 251 || len(decoded.Candidates) != 3 {
		t.Fatalf("expected 3 matched candidates for #251, got number=%d len=%d", decoded.Number, len(decoded.Candidates))
	}
	// 严格断言优先级：open (VerdorDaemon) -> merged (VerdorDesktop) -> closed (VerdorCLI)
	if decoded.Candidates[0].Repo != "VerdorAI/VerdorDaemon" || decoded.Candidates[0].State != "open" || decoded.Candidates[0].IconTone != "success" {
		t.Fatalf("expected Open PR in VerdorDaemon first, got %+v", decoded.Candidates[0])
	}
	if decoded.Candidates[1].Repo != "VerdorAI/VerdorDesktop" || decoded.Candidates[1].State != "merged" || decoded.Candidates[1].Icon != "git-merge" {
		t.Fatalf("expected Merged PR in VerdorDesktop second, got %+v", decoded.Candidates[1])
	}
	if decoded.Candidates[2].Repo != "VerdorAI/VerdorCLI" || decoded.Candidates[2].State != "closed" || decoded.Candidates[2].Icon != "circle-slash" {
		t.Fatalf("expected Closed Issue in VerdorCLI third, got %+v", decoded.Candidates[2])
	}
	if decoded.Candidates[0].Card["openViewId"] != "pr-VerdorAI/VerdorDaemon#251" {
		t.Fatalf("expected card openViewId populated, got %+v", decoded.Candidates[0].Card)
	}
}

func TestSlashCommandPRAndIssueListsEmitClickableMarkdownLinks(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_slash_token")
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	prListResp, err := p.InvokeSlashCommand(ctx, hc, &pluginv1.InvokeSlashCommandRequest{
		Command: "pr",
		Locale:  "zh-CN",
	})
	if err != nil || !prListResp.GetOk() {
		t.Fatalf("slash pr list failed: resp=%+v err=%v", prListResp, err)
	}
	if !strings.Contains(prListResp.GetOutputMarkdown(), "[momentstream/billing-service #251](https://github.com/momentstream/billing-service/pull/251)") {
		t.Fatalf("expected clickable PR markdown capsule link, got:\n%s", prListResp.GetOutputMarkdown())
	}

	issueListResp, err := p.InvokeSlashCommand(ctx, hc, &pluginv1.InvokeSlashCommandRequest{
		Command: "issue",
		Locale:  "zh-CN",
	})
	if err != nil || !issueListResp.GetOk() {
		t.Fatalf("slash issue list failed: resp=%+v err=%v", issueListResp, err)
	}
	if !strings.Contains(issueListResp.GetOutputMarkdown(), "[momentstream/billing-service #77](https://github.com/momentstream/billing-service/issues/77)") {
		t.Fatalf("expected clickable Issue markdown capsule link, got:\n%s", issueListResp.GetOutputMarkdown())
	}
}
