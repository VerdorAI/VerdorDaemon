package github

import (
	"context"
	"strings"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestFourteenAIToolsAndBoardStatusBidirectionalTracking(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_tools_token")
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	if err := p.OnActivate(ctx, hc); err != nil {
		t.Fatalf("OnActivate failed: %v", err)
	}

	// 1. 泛列表/工作区工具（4 个）在非空 session_id 下执行成功，且绝不自动刷屏看板状态！
	for _, tc := range []struct {
		name  string
		input string
	}{
		{"list_pull_requests", `{"state":"open","author":"xiao_lfeng"}`},
		{"list_issues", `{"state":"open"}`},
		{"list_repo_commits", `{"limit":5}`},
		{"inspect_repo_git", `{"filePath":"calc.go"}`},
	} {
		resp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
			ToolName:  tc.name,
			SessionId: "sess-board-1",
			InputJson: tc.input,
		})
		if err != nil || !resp.GetOk() {
			t.Fatalf("list/overview tool %s failed: resp=%+v err=%v", tc.name, resp, err)
		}
	}
	bsEmpty, err := p.Server().GetBoardStatus(ctx, &pluginv1.GetBoardStatusRequest{SessionId: "sess-board-1"})
	if err != nil || len(bsEmpty.GetItems()) != 0 {
		t.Fatalf("expected 0 board tracks after list tools (idle zero-footprint), got %+v err=%v", bsEmpty, err)
	}

	// 2. 10 个单实体工具依次执行，验证全部成功且自动按 track_source="mcp" 幂等登记至会话看板。
	for _, tc := range []struct {
		name  string
		input string
	}{
		{"get_pull_request", `{"number":251}`},
		{"get_pull_request_files", `{"number":251}`},
		{"get_pull_request_diff", `{"number":251,"path":"internal/billing/calc.go"}`},
		{"get_pr_checks", `{"number":251}`},
		{"get_issue", `{"number":77}`},
		{"get_commit_changes", `{"sha":"HEAD","path":"calc.go"}`},
		{"comment_issue_or_pr", `{"number":251,"body":"LGTM"}`},
		{"review_pull_request_line", `{"number":251,"path":"internal/billing/calc.go","line":2,"body":"Nit here"}`},
		{"create_issue", `{"title":"Created Issue","labels":["bug"]}`},
		{"create_pull_request", `{"title":"New PR"}`},
	} {
		resp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
			ToolName:  tc.name,
			SessionId: "sess-board-1",
			InputJson: tc.input,
		})
		if err != nil || !resp.GetOk() {
			t.Fatalf("single-entity tool %s failed: resp=%+v err=%v", tc.name, resp, err)
		}
	}
	// 同时验证 review_pull_request_line 的 inReplyTo 回复分支。
	replyLineResp, err := p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName:  "review_pull_request_line",
		SessionId: "sess-board-1",
		InputJson: `{"number":251,"inReplyTo":701,"body":"Addressed in latest commit"}`,
	})
	if err != nil || !replyLineResp.GetOk() {
		t.Fatalf("review_pull_request_line(inReplyTo) failed: %+v err=%v", replyLineResp, err)
	}

	bsAuto, err := p.Server().GetBoardStatus(ctx, &pluginv1.GetBoardStatusRequest{SessionId: "sess-board-1"})
	if err != nil || len(bsAuto.GetItems()) != 5 {
		t.Fatalf("expected 5 deduplicated MCP entities (PR#251, Issue#77, Commit@951e094, Issue#88, PR#252), got %d: %+v", len(bsAuto.GetItems()), bsAuto.GetItems())
	}
	for _, item := range bsAuto.GetItems() {
		if item.GetTrackSource() != "mcp" || !item.GetOpenSheet() || item.GetOpenViewId() == "" || !item.GetRemovable() {
			t.Fatalf("unexpected MCP board item metadata: %+v", item)
		}
	}

	// 3. TrackBoardStatus(source="manual")：将已有 mcp 项（Issue #77）原位晋升为 manual 并置顶在首位！
	trackResp, err := p.Server().TrackBoardStatus(ctx, &pluginv1.TrackBoardStatusRequest{
		SessionId:    "sess-board-1",
		CanonicalUrl: "https://github.com/momentstream/billing-service/issues/77",
		Source:       "manual",
	})
	if err != nil || !trackResp.GetOk() || len(trackResp.GetItems()) != 5 {
		t.Fatalf("TrackBoardStatus(manual) promotion failed: %+v err=%v", trackResp, err)
	}
	if top := trackResp.GetItems()[0]; top.GetId() != "issue:momentstream/billing-service#77" || top.GetTrackSource() != "manual" {
		t.Fatalf("expected promoted manual item pinned at index 0, got %+v", top)
	}
	// 后续 AI 再次访问 Issue #77 时，必须保留 manual 优先级绝不降级为 mcp。
	_, _ = p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName: "get_issue", SessionId: "sess-board-1", InputJson: `{"number":77}`,
	})
	bsAfterMCP, _ := p.Server().GetBoardStatus(ctx, &pluginv1.GetBoardStatusRequest{SessionId: "sess-board-1"})
	if bsAfterMCP.GetItems()[0].GetTrackSource() != "manual" {
		t.Fatalf("manual track MUST NOT downgrade to mcp on subsequent AI read: %+v", bsAfterMCP.GetItems()[0])
	}

	// 4. UntrackBoardStatus：移除 PR #251 并记入本会话 dismissed，后续同会话 MCP 访问不重弹；人工再次拖入可解除 dismissed。
	untrackResp, err := p.Server().UntrackBoardStatus(ctx, &pluginv1.UntrackBoardStatusRequest{
		SessionId: "sess-board-1",
		ItemId:    "pr:momentstream/billing-service#251",
	})
	if err != nil || !untrackResp.GetOk() || len(untrackResp.GetItems()) != 4 {
		t.Fatalf("UntrackBoardStatus failed: %+v err=%v", untrackResp, err)
	}
	_, _ = p.Server().CallTool(ctx, &pluginv1.CallToolRequest{
		ToolName: "get_pull_request", SessionId: "sess-board-1", InputJson: `{"number":251}`,
	})
	bsDismissed, _ := p.Server().GetBoardStatus(ctx, &pluginv1.GetBoardStatusRequest{SessionId: "sess-board-1"})
	if len(bsDismissed.GetItems()) != 4 {
		t.Fatalf("expected dismissed item NOT to re-pop on MCP call, got %d items", len(bsDismissed.GetItems()))
	}
	rePin, _ := p.Server().TrackBoardStatus(ctx, &pluginv1.TrackBoardStatusRequest{
		SessionId: "sess-board-1", TargetKey: "pr:momentstream/billing-service#251", Source: "manual",
	})
	if !rePin.GetOk() || len(rePin.GetItems()) != 5 || rePin.GetItems()[0].GetId() != "pr:momentstream/billing-service#251" {
		t.Fatalf("expected manual re-track to clear dismissed and pin PR #251, got %+v", rePin)
	}
}

func TestLinkCardsSlashDiffCommitMentionsAndGitEvents(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_interactive_token")
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. ResolveLinkCard 输出 OpenViewId 与 OpenSheet=true。
	lcPR, err := p.Server().ResolveLinkCard(ctx, &pluginv1.ResolveLinkCardRequest{
		Url: "https://github.com/momentstream/billing-service/pull/251",
	})
	if err != nil || !lcPR.GetMatched() || lcPR.GetCard().GetOpenViewId() != "pr-momentstream/billing-service#251" || !lcPR.GetCard().GetOpenSheet() {
		t.Fatalf("ResolveLinkCard(PR) missing OpenViewId/OpenSheet: %+v err=%v", lcPR, err)
	}
	lcCommit, err := p.Server().ResolveLinkCard(ctx, &pluginv1.ResolveLinkCardRequest{
		Url: "https://github.com/momentstream/billing-service/commit/deadbeef1234",
	})
	if err != nil || !lcCommit.GetMatched() || lcCommit.GetCard().GetOpenViewId() != "commit-momentstream/billing-service@deadbeef1234" || !lcCommit.GetCard().GetOpenSheet() {
		t.Fatalf("ResolveLinkCard(Commit) missing OpenViewId/OpenSheet: %+v err=%v", lcCommit, err)
	}

	// 2. 斜杠命令：包含新增 /verdor-github:diff（自动识别当前分支关联 PR #251 以及指定 Commit SHA）。
	cmds, err := p.Server().ListSlashCommands(ctx, &pluginv1.ListSlashCommandsRequest{})
	if err != nil || len(cmds.GetCommands()) != 4 {
		t.Fatalf("expected 4 slash commands (pr, issue, checks, diff), got %+v err=%v", cmds, err)
	}
	diffBranchPR, err := p.Server().InvokeSlashCommand(ctx, &pluginv1.InvokeSlashCommandRequest{Command: "diff"})
	if err != nil || !diffBranchPR.GetOk() || !strings.Contains(diffBranchPR.GetOutputMarkdown(), "PR #251") {
		t.Fatalf("expected /verdor-github:diff to match current branch PR #251, got %+v err=%v", diffBranchPR, err)
	}
	diffCommit, err := p.Server().InvokeSlashCommand(ctx, &pluginv1.InvokeSlashCommandRequest{Command: "diff", Arguments: "951e094abcdef"})
	if err != nil || !diffCommit.GetOk() || !strings.Contains(diffCommit.GetOutputMarkdown(), "@951e094") || !strings.Contains(diffCommit.GetOutputMarkdown(), "calc.go") {
		t.Fatalf("expected /verdor-github:diff <sha> to summarize local commit changes, got %+v err=%v", diffCommit, err)
	}

	// 3. # 扩展引用（context.mention@v1）：补全并展开近期本地 Commit。
	mentions, err := p.Server().CompletePluginMention(ctx, &pluginv1.CompletePluginMentionRequest{Query: "951e094"})
	if err != nil || len(mentions.GetCandidates()) == 0 || !strings.HasPrefix(mentions.GetCandidates()[0].GetId(), "commit:") {
		t.Fatalf("expected CompletePluginMention to complete local commit 951e094, got %+v err=%v", mentions, err)
	}
	resolvedCommit, err := p.Server().ResolvePluginMention(ctx, &pluginv1.ResolvePluginMentionRequest{
		MentionId: mentions.GetCandidates()[0].GetId(),
	})
	if err != nil || !resolvedCommit.GetOk() || !strings.Contains(resolvedCommit.GetResolvedContext(), "calc.go") {
		t.Fatalf("ResolvePluginMention(commit) failed: %+v err=%v", resolvedCommit, err)
	}

	// 4. OnEvent 处理 git_head_changed / git_branch_changed 触发 dataRev 递增与 RefreshView。
	beforeRev := p.dataRev.Load()
	mock.mu.Lock()
	beforeEffects := len(mock.uiEffects)
	mock.mu.Unlock()

	evResp, err := p.Server().OnEvent(ctx, &pluginv1.OnEventRequest{
		Events: []*pluginv1.PluginEventEnvelope{{
			Cursor:    42,
			Domain:    "events:workspace",
			EventType: "git_head_changed",
			ProjectId: "proj-1",
		}},
	})
	if err != nil || !evResp.GetOk() || evResp.GetAckCursor() != 42 || p.dataRev.Load() <= beforeRev {
		t.Fatalf("expected git_head_changed event to bump dataRev, before=%d after=%d resp=%+v err=%v", beforeRev, p.dataRev.Load(), evResp, err)
	}
	mock.mu.Lock()
	afterEffects := len(mock.uiEffects)
	mock.mu.Unlock()
	if afterEffects <= beforeEffects {
		t.Fatal("expected RefreshView uiEffect emitted on git_head_changed")
	}
}

func TestUpsertBoardTrackSameMillisecondMonotonicPinOrder(t *testing.T) {
	const frozenUnixMs int64 = 1798293563654
	var tracks []storedBoardTrack

	tracks = upsertBoardTrack(tracks, storedBoardTrack{
		ItemID:        "issue:momentstream/billing-service#77",
		Kind:          "issue",
		State:         "open",
		TrackSource:   "manual",
		UpdatedUnixMs: frozenUnixMs,
	}, true)
	tracks = upsertBoardTrack(tracks, storedBoardTrack{
		ItemID:        "pr:momentstream/billing-service#251",
		Kind:          "pr",
		State:         "open",
		TrackSource:   "manual",
		UpdatedUnixMs: frozenUnixMs,
	}, true)

	if len(tracks) != 2 || tracks[0].ItemID != "pr:momentstream/billing-service#251" {
		t.Fatalf("expected second same-ms manual track pinned at index 0, got %+v", tracks)
	}
	if tracks[0].UpdatedUnixMs <= tracks[1].UpdatedUnixMs {
		t.Fatalf("expected strictly monotonic UpdatedUnixMs (%d > %d)", tracks[0].UpdatedUnixMs, tracks[1].UpdatedUnixMs)
	}

	// 后续同毫秒 MCP 访问旧 manual 项时，既不降级为 mcp 也不抢夺最新人工置顶首位。
	tracks = upsertBoardTrack(tracks, storedBoardTrack{
		ItemID:        "issue:momentstream/billing-service#77",
		Kind:          "issue",
		State:         "closed",
		TrackSource:   "mcp",
		UpdatedUnixMs: frozenUnixMs,
	}, false)
	if tracks[0].ItemID != "pr:momentstream/billing-service#251" || tracks[1].TrackSource != "manual" || tracks[1].Lifecycle != "completed" {
		t.Fatalf("expected manual pin order preserved while refreshing state/lifecycle, got %+v", tracks)
	}
}

func TestResolveLinkCardSemanticStateIconsAndTones(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_link_state_token")
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		method, rawURL := req.GetMethod(), req.GetUrl()
		jsonResp := func(status int32, body string) *pluginv1.HttpFetchResponse {
			return &pluginv1.HttpFetchResponse{StatusCode: status, Body: []byte(body)}
		}
		switch {
		case method == "GET" && strings.HasSuffix(rawURL, "/pulls/1"):
			return jsonResp(200, `{"number":1,"title":"Open PR","state":"open","draft":false,"merged":false,"user":{"login":"dev"},"head":{"ref":"feat"},"base":{"ref":"main"}}`)
		case method == "GET" && strings.HasSuffix(rawURL, "/pulls/2"):
			return jsonResp(200, `{"number":2,"title":"Merged PR","state":"closed","merged":true,"merged_at":"2026-12-28T00:00:00Z","user":{"login":"dev"},"head":{"ref":"feat"},"base":{"ref":"main"}}`)
		case method == "GET" && strings.HasSuffix(rawURL, "/pulls/3"):
			return jsonResp(200, `{"number":3,"title":"Closed PR","state":"closed","merged":false,"user":{"login":"dev"},"head":{"ref":"feat"},"base":{"ref":"main"}}`)
		case method == "GET" && strings.HasSuffix(rawURL, "/pulls/4"):
			return jsonResp(200, `{"number":4,"title":"Draft PR","state":"open","draft":true,"user":{"login":"dev"},"head":{"ref":"feat"},"base":{"ref":"main"}}`)
		case method == "GET" && strings.HasSuffix(rawURL, "/issues/10"):
			return jsonResp(200, `{"number":10,"title":"Open Issue","state":"open","user":{"login":"dev"}}`)
		case method == "GET" && strings.HasSuffix(rawURL, "/issues/11"):
			return jsonResp(200, `{"number":11,"title":"Completed Issue","state":"closed","state_reason":"completed","user":{"login":"dev"}}`)
		case method == "GET" && strings.HasSuffix(rawURL, "/issues/12"):
			return jsonResp(200, `{"number":12,"title":"Not Planned Issue","state":"closed","state_reason":"not_planned","user":{"login":"dev"}}`)
		default:
			return jsonResp(503, `{"message":"offline"}`)
		}
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	cases := []struct {
		url      string
		wantIcon string
		wantTone string
	}{
		{"https://github.com/VerdorAI/VerdorDesktop/pull/1", "git-pull-request", "primary"},
		{"https://github.com/VerdorAI/VerdorDesktop/pull/2", "git-merge", "default"},
		{"https://github.com/VerdorAI/VerdorDesktop/pull/3", "git-pull-request-closed", "destructive"},
		{"https://github.com/VerdorAI/VerdorDesktop/pull/4", "git-pull-request-draft", "muted"},
		{"https://github.com/VerdorAI/VerdorDesktop/pull/999", "git-pull-request", "muted"},
		{"https://github.com/VerdorAI/VerdorDesktop/issues/10", "circle-dot", "primary"},
		{"https://github.com/VerdorAI/VerdorDesktop/issues/11", "circle-check", "default"},
		{"https://github.com/VerdorAI/VerdorDesktop/issues/12", "circle-slash", "muted"},
		{"https://github.com/VerdorAI/VerdorDesktop/issues/999", "circle-dot", "muted"},
		{"https://github.com/VerdorAI/VerdorDesktop/commit/8a96102d1234", "git-commit-horizontal", "muted"},
	}

	for _, tc := range cases {
		resp, err := p.Server().ResolveLinkCard(ctx, &pluginv1.ResolveLinkCardRequest{Url: tc.url})
		if err != nil || !resp.GetMatched() || len(resp.GetCard().GetBadges()) == 0 {
			t.Fatalf("ResolveLinkCard(%s) unexpected resp=%+v err=%v", tc.url, resp, err)
		}
		b := resp.GetCard().GetBadges()[0]
		if b.GetIcon() != tc.wantIcon || b.GetTone() != tc.wantTone {
			t.Fatalf("ResolveLinkCard(%s) got icon=%q tone=%q, want icon=%q tone=%q", tc.url, b.GetIcon(), b.GetTone(), tc.wantIcon, tc.wantTone)
		}
	}
}
