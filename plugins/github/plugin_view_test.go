package github

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func findViewNode(root *pluginv1.ViewNode, id string) *pluginv1.ViewNode {
	if root == nil {
		return nil
	}
	if root.GetId() == id {
		return root
	}
	for _, ch := range root.GetChildren() {
		if hit := findViewNode(ch, id); hit != nil {
			return hit
		}
	}
	return nil
}

func hasNodeKind(root *pluginv1.ViewNode, kind string) bool {
	if root == nil {
		return false
	}
	if root.GetKind() == kind {
		return true
	}
	for _, ch := range root.GetChildren() {
		if hasNodeKind(ch, kind) {
			return true
		}
	}
	return false
}

func TestEdgeRootViewCurrentBranchPinningAndTwoColumnSheets(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_view_token")
	mock.accountMeta = &pluginv1.PluginAuthAccountMeta{
		Provider: "github", Host: "github.com", AccountLogin: "xiao_lfeng", AuthMethod: "oauth_device",
	}
	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 根列表：chromeMode == "edge"，包含 toolbar、segmented(clientOnly)、search、compact_list，且零旧版 stat KPI 大卡！
	mainResp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact"})
	if err != nil || mainResp.GetDocument() == nil {
		t.Fatalf("GetView(main) failed: %+v err=%v", mainResp, err)
	}
	mainDoc := mainResp.GetDocument()
	if mainDoc.GetChromeMode() != "edge" || mainDoc.GetStaleAfterMs() != 30000 {
		t.Fatalf("expected edge chromeMode and 30000 staleAfterMs, got mode=%q stale=%d", mainDoc.GetChromeMode(), mainDoc.GetStaleAfterMs())
	}
	if hasNodeKind(mainDoc.GetRoot(), "stat") {
		t.Fatal("v2 edge root view MUST NOT contain legacy giant KPI stat cards")
	}
	if tb := findViewNode(mainDoc.GetRoot(), "gh-main-toolbar"); tb == nil || tb.GetKind() != "toolbar" {
		t.Fatalf("expected top toolbar node, got %+v", tb)
	}
	if accBtn := findViewNode(mainDoc.GetRoot(), "gh-account-btn"); accBtn == nil || accBtn.GetLabel() != "@xiao_lfeng" {
		t.Fatalf("expected @xiao_lfeng account button in toolbar, got %+v", accBtn)
	}
	if tabs := findViewNode(mainDoc.GetRoot(), "gh-root-tabs"); tabs == nil || tabs.GetKind() != "segmented" || !tabs.GetClientOnly() {
		t.Fatalf("expected clientOnly segmented root_tab node, got %+v", tabs)
	} else {
		var rootTabProps struct {
			Options []struct {
				Value string `json:"value"`
				Label string `json:"label"`
			} `json:"options"`
		}
		if err := json.Unmarshal([]byte(tabs.GetPropsJson()), &rootTabProps); err != nil {
			t.Fatalf("unmarshal root_tab props: %v", err)
		}
		wantVals := []string{"prs", "issues", "stacks", "actions"}
		if len(rootTabProps.Options) != len(wantVals) {
			t.Fatalf("expected 4 root tabs %v, got %+v", wantVals, rootTabProps.Options)
		}
		for i, w := range wantVals {
			if rootTabProps.Options[i].Value != w {
				t.Fatalf("expected root tab[%d]=%q, got %+v", i, w, rootTabProps.Options[i])
			}
		}
	}
	if findViewNode(mainDoc.GetRoot(), "gh-commit-list") != nil {
		t.Fatal("root view must replace commit tab with stack and action tabs")
	}
	if findViewNode(mainDoc.GetRoot(), "gh-stack-list") == nil || findViewNode(mainDoc.GetRoot(), "gh-action-list") == nil {
		t.Fatal("expected gh-stack-list and gh-action-list in main root view")
	}

	// 验证根列表零网络阻塞返回 DataKey: "repo:prs" 蓝图，且 QueryData("repo:prs", q="is:open") 将当前分支（feat/251）关联 PR #251 置顶到 #240 之前。
	prList := findViewNode(mainDoc.GetRoot(), "gh-pr-list")
	if prList == nil || prList.GetKind() != "compact_list" || prList.GetDataKey() != "repo:prs" || !prList.GetClientOnly() {
		t.Fatalf("expected clientOnly compact_list with DataKey=repo:prs for PRs, got %+v", prList)
	}
	if stateFilter := findViewNode(mainDoc.GetRoot(), "gh-state-filter"); stateFilter != nil {
		t.Fatalf("gh-state-filter must be removed in favor of GitHub qualifier search, got %+v", stateFilter)
	}
	var prListProps struct {
		FilterStateKey       string `json:"filterStateKey"`
		RemoteSearchParamKey string `json:"remoteSearchParamKey"`
		SecondaryFilterKey   string `json:"secondaryFilterKey"`
	}
	if err := json.Unmarshal([]byte(prList.GetPropsJson()), &prListProps); err != nil {
		t.Fatalf("unmarshal prList props: %v", err)
	}
	if prListProps.FilterStateKey != "search_query" || prListProps.RemoteSearchParamKey != "q" || prListProps.SecondaryFilterKey != "" {
		t.Fatalf("unexpected compact_list props: %+v", prListProps)
	}
	prSliceResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "repo:prs",
		ParamsJson: `{"q":"is:open"}`,
	})
	if err != nil || prSliceResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(repo:prs) failed: %+v err=%v", prSliceResp, err)
	}
	var prSlicePayload struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal([]byte(prSliceResp.GetPayloadJson()), &prSlicePayload); err != nil || len(prSlicePayload.Items) < 2 {
		t.Fatalf("unexpected repo:prs payload: %s err=%v", prSliceResp.GetPayloadJson(), err)
	}
	firstPR := prSlicePayload.Items[0]
	if int(firstPR["number"].(float64)) != 251 || firstPR["currentBranch"] != true || firstPR["optimisticSheet"] == nil || firstPR["pluginEntity"] == nil {
		t.Fatalf("expected current-branch PR #251 pinned at index 0 with optimisticSheet & pluginEntity, got %+v", firstPR)
	}

	// 2. PR 严格两栏详情：右侧 `:rail` 语境轨 + 左侧 `sheet` 全出血主画幅。
	railResp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{
		ViewId: "pr-momentstream/billing-service#251:rail",
		Slot:   "compact",
	})
	if err != nil || railResp.GetDocument() == nil {
		t.Fatalf("GetView(pr:rail) failed: %+v err=%v", railResp, err)
	}
	railRoot := railResp.GetDocument().GetRoot()
	backBtn := findViewNode(railRoot, "gh-pr-back-btn")
	if backBtn == nil || backBtn.GetActionKind() != "close_sheet" || !strings.Contains(backBtn.GetLabel(), "←") {
		t.Fatalf("expected close_sheet back button in PR rail, got %+v", backBtn)
	}
	detailSeg := findViewNode(railRoot, "gh-pr-detail-tabs")
	if detailSeg == nil || detailSeg.GetKind() != "segmented" || detailSeg.GetStateKey() != "detail_tab" || !detailSeg.GetClientOnly() {
		t.Fatalf("expected clientOnly detail_tab segmented in PR rail, got %+v", detailSeg)
	}
	var detailSegProps struct {
		Options []struct {
			Value string `json:"value"`
			Label string `json:"label"`
		} `json:"options"`
	}
	if err := json.Unmarshal([]byte(detailSeg.GetPropsJson()), &detailSegProps); err != nil {
		t.Fatalf("unmarshal detail_tab props: %v", err)
	}
	if !strings.Contains(railResp.GetDocument().GetStateJson(), `"detail_tab":"overview"`) ||
		len(detailSegProps.Options) < 4 ||
		detailSegProps.Options[0].Value != "overview" ||
		detailSegProps.Options[0].Label != "概览" {
		t.Fatalf("expected PR detail default tab to be overview(概览), state=%s options=%+v",
			railResp.GetDocument().GetStateJson(), detailSegProps.Options)
	}
	railTree := findViewNode(railRoot, "gh-pr-file-tree")
	if railTree == nil || railTree.GetKind() != "file_tree" || railTree.GetDataKey() != "pr:momentstream/billing-service#251:files" || railTree.GetLinkTargetId() != "pr-diff-viewer" || !railTree.GetClientOnly() {
		t.Fatalf("expected file_tree linked to pr-diff-viewer, got %+v", railTree)
	}
	railChecks := findViewNode(railRoot, "gh-pr-rail-checks")
	if railChecks == nil || railChecks.GetKind() != "check_list" || railChecks.GetDataKey() != "pr:momentstream/billing-service#251:checks" {
		t.Fatalf("expected check_list in PR rail, got %+v", railChecks)
	}

	sheetResp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{
		ViewId: "pr-momentstream/billing-service#251",
		Slot:   "sheet",
	})
	if err != nil || sheetResp.GetDocument() == nil {
		t.Fatalf("GetView(pr sheet) failed: %+v err=%v", sheetResp, err)
	}
	sheetRoot := sheetResp.GetDocument().GetRoot()
	diffNode := findViewNode(sheetRoot, "pr-diff-viewer")
	if diffNode == nil || diffNode.GetKind() != "diff_viewer" || diffNode.GetDataKey() != "pr:momentstream/billing-service#251:files" || !strings.Contains(diffNode.GetPropsJson(), "submit_pr_review_comments") {
		t.Fatalf("expected pr-diff-viewer node, got %+v", diffNode)
	}
	graphNode := findViewNode(sheetRoot, "pr-commits-graph")
	if graphNode == nil || graphNode.GetKind() != "git_graph" || graphNode.GetDataKey() != "pr:momentstream/billing-service#251:commits" || !strings.Contains(graphNode.GetPropsJson(), `"mode":"mirrored"`) {
		t.Fatalf("expected mirrored git_graph node, got %+v", graphNode)
	}
	threadNode := findViewNode(sheetRoot, "pr-comment-thread")
	if threadNode == nil || threadNode.GetKind() != "comment_thread" || threadNode.GetDataKey() != "pr:momentstream/billing-service#251:discussion" || !strings.Contains(threadNode.GetPropsJson(), "reply_issue_or_pr") {
		t.Fatalf("expected comment_thread node with full repo DataKey, got %+v", threadNode)
	}
	// 验证详情 Sheet 使用稳定 DataRev，重复查询可命中 NotModified 零重传。
	sameSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{
		ViewId:          "pr-momentstream/billing-service#251",
		Slot:            "sheet",
		KnownLayoutHash: sheetResp.GetDocument().GetLayoutHash(),
		KnownDataRev:    sheetResp.GetDocument().GetDataRev(),
	})
	if err != nil || !sameSheet.GetNotModified() {
		t.Fatalf("expected PR sheet repeat GetView to hit not_modified, got %+v err=%v", sameSheet, err)
	}

	// 3. Commit 与 Issue 两栏视图 + InvokeAction（drill_commit、reply_issue_or_pr、submit_pr_review_comments、open_workspace_file）。
	drillAct, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "drill_commit",
		PayloadJson: `{"hash":"951e094abcdef"}`,
	})
	if err != nil || !drillAct.GetOk() || !drillAct.GetOpenSheet() || drillAct.GetFocusItemId() != "commit-momentstream/billing-service@951e094abcdef" {
		t.Fatalf("drill_commit failed: %+v err=%v", drillAct, err)
	}
	if findViewNode(drillAct.GetUpdatedDocument().GetRoot(), "commit-diff-viewer") == nil {
		t.Fatalf("expected commit-diff-viewer in drilled commit sheet, got %+v", drillAct.GetUpdatedDocument())
	}
	commitRail, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{
		ViewId: "commit-momentstream/billing-service@951e094abcdef:rail",
		Slot:   "compact",
	})
	if err != nil || findViewNode(commitRail.GetDocument().GetRoot(), "gh-commit-file-tree") == nil {
		t.Fatalf("commit :rail view failed: %+v err=%v", commitRail, err)
	}

	issueRail, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "issue-momentstream/billing-service#77:rail", Slot: "compact"})
	issueSheet, err2 := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "issue-momentstream/billing-service#77", Slot: "sheet"})
	if err != nil || err2 != nil || findViewNode(issueRail.GetDocument().GetRoot(), "gh-issue-meta-kv") == nil || issueSheet.GetDocument().GetRoot().GetKind() != "comment_thread" {
		t.Fatalf("issue two-column views failed: rail=%+v sheet=%+v err1=%v err2=%v", issueRail, issueSheet, err, err2)
	}

	replyAct, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "reply_issue_or_pr",
		SessionId:   "sess-view-1",
		PayloadJson: `{"body":"Reviewed and verified!"}`,
	})
	if err != nil || !replyAct.GetOk() {
		t.Fatalf("reply_issue_or_pr failed: %+v err=%v", replyAct, err)
	}

	revAct, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "submit_pr_review_comments",
		SessionId:   "sess-view-1",
		PayloadJson: `{"comments":[{"path":"internal/billing/calc.go","startLine":1,"line":2,"side":"RIGHT","body":"Use decimal.Round"}]}`,
	})
	if err != nil || !revAct.GetOk() || !strings.Contains(revAct.GetResultJson(), `"submitted":1`) {
		t.Fatalf("submit_pr_review_comments failed: %+v err=%v", revAct, err)
	}

	// 支持无行级批注直接 APPROVE 与附带总结语的 REQUEST_CHANGES 审批。
	approveAct, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "submit_pr_review_comments",
		SessionId:   "sess-view-1",
		PayloadJson: `{"event":"APPROVE","body":"LGTM"}`,
	})
	if err != nil || !approveAct.GetOk() || !strings.Contains(approveAct.GetResultJson(), `"event":"APPROVE"`) {
		t.Fatalf("APPROVE review failed: %+v err=%v", approveAct, err)
	}
	reqChangesAct, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "submit_pr_review_comments",
		SessionId:   "sess-view-1",
		PayloadJson: `{"event":"REQUEST_CHANGES","body":"请补齐边界单测"}`,
	})
	if err != nil || !reqChangesAct.GetOk() || !strings.Contains(reqChangesAct.GetResultJson(), `"event":"REQUEST_CHANGES"`) {
		t.Fatalf("REQUEST_CHANGES review failed: %+v err=%v", reqChangesAct, err)
	}

	navAct, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "open_workspace_file",
		PayloadJson: `{"relativePath":"internal/billing/calc.go","line":12}`,
	})
	if err != nil || !navAct.GetOk() || navAct.GetNavigateTarget().GetMountId() != "m-1" || navAct.GetNavigateTarget().GetLine() != 12 {
		t.Fatalf("open_workspace_file failed: %+v err=%v", navAct, err)
	}
}

func TestBilingualLayoutHashIsolationV2(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("")
	hc := pluginsdk.NewHostClient(mock, "")
	baseCtx := pluginsdk.WithCallHostClient(context.Background(), hc)

	vZh, err := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "zh-CN"})
	vEn, err2 := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: "en-US"})
	if err != nil || err2 != nil || vZh.GetDocument() == nil || vEn.GetDocument() == nil {
		t.Fatalf("bilingual GetView failed: zhErr=%v enErr=%v", err, err2)
	}
	if vZh.GetDocument().GetLayoutHash() == vEn.GetDocument().GetLayoutHash() {
		t.Fatal("layout_hash must differ across zh-CN and en-US")
	}
	if findViewNode(vZh.GetDocument().GetRoot(), "gh-connect-btn").GetLabel() != "连接账号" ||
		findViewNode(vEn.GetDocument().GetRoot(), "gh-connect-btn").GetLabel() != "Connect" {
		t.Fatal("unexpected connect button bilingual labels")
	}

	sameZh, _ := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{
		ViewId: "main", Slot: "compact", Locale: "zh-CN",
		KnownLayoutHash: vZh.GetDocument().GetLayoutHash(),
		KnownDataRev:    vZh.GetDocument().GetDataRev(),
	})
	if !sameZh.GetNotModified() {
		t.Fatalf("expected same-locale cache hit not_modified, got %+v", sameZh)
	}
	switchedEn, _ := p.Server().GetView(baseCtx, &pluginv1.GetViewRequest{
		ViewId: "main", Slot: "compact", Locale: "en-US",
		KnownLayoutHash: vZh.GetDocument().GetLayoutHash(),
		KnownDataRev:    vZh.GetDocument().GetDataRev(),
	})
	if switchedEn.GetNotModified() || switchedEn.GetDocument() == nil {
		t.Fatalf("switching locale MUST NOT hit old-locale not_modified, got %+v", switchedEn)
	}
}

func TestGraphQLPRBundleFullMetadataAndHostCacheIsolation(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("gho_meta_token")
	var gqlCalls atomic.Int32
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		if req.GetMethod() == http.MethodPost && strings.Contains(req.GetUrl(), "graphql") {
			call := gqlCalls.Add(1)
			title := "GraphQL Rich PR"
			if strings.Contains(req.GetUrl(), "ghe.internal.example") {
				title = "GHE Isolated PR"
			}
			body := `{"data":{"repository":{"pullRequest":{
				"number":251,"title":"` + title + `","body":"Rich body","state":"OPEN","isDraft":false,"merged":false,
				"url":"https://github.com/momentstream/billing-service/pull/251",
				"createdAt":"2026-12-20T08:30:00Z","updatedAt":"2026-12-25T10:00:00Z",
				"authorAssociation":"OWNER","additions":42,"deletions":7,"changedFiles":3,"reviewDecision":"APPROVED",
				"headRefName":"feat/251","headRefOid":"951e094","baseRefName":"main","baseRefOid":"000111",
				"author":{"login":"xiaolfeng","avatarUrl":"https://avatars.example/xiao"},
				"labels":{"nodes":[{"name":"priority:p0","color":"b60205","description":"Critical release blocker"}]},
				"assignees":{"nodes":[{"login":"alice","avatarUrl":"https://avatars.example/alice"},{"login":"bob","avatarUrl":"https://avatars.example/bob"}]},
				"milestone":{"title":"v0.2.0-ga","state":"OPEN","openIssues":{"totalCount":4},"closedIssues":{"totalCount":16}},
				"comments":{"nodes":[{"databaseId":101,"body":"LGTM ship it","authorAssociation":"MEMBER","createdAt":"2026-12-21T09:00:00Z","url":"https://github.com/momentstream/billing-service/pull/251#issuecomment-101","author":{"login":"alice","avatarUrl":"https://avatars.example/alice"}}]},
				"reviewThreads":{"nodes":[]},
				"commits":{"nodes":[]}
			}}}}`
			_ = call
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(body)}
		}
		return defaultMockGitHubHTTP(req)
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	resp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:momentstream/billing-service#251:discussion"})
	if err != nil || resp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(discussion) failed: %+v err=%v", resp, err)
	}
	var payload struct {
		Title          string              `json:"title"`
		BodyCreatedAt  string              `json:"bodyCreatedAt"`
		BodyAuthorRole string              `json:"bodyAuthorRole"`
		Labels         []map[string]string `json:"labels"`
		Assignees      []map[string]string `json:"assignees"`
		Milestone      map[string]any      `json:"milestone"`
		Comments       []map[string]any    `json:"comments"`
	}
	if err := json.Unmarshal([]byte(resp.GetPayloadJson()), &payload); err != nil {
		t.Fatalf("unmarshal discussion payload: %v", err)
	}
	if payload.Title != "GraphQL Rich PR" || payload.BodyCreatedAt != "2026-12-20T08:30:00Z" || payload.BodyAuthorRole != "OWNER" {
		t.Fatalf("unexpected PR top-level metadata: %+v", payload)
	}
	if len(payload.Labels) != 1 || payload.Labels[0]["description"] != "Critical release blocker" {
		t.Fatalf("expected label description mapped from GraphQL, got %+v", payload.Labels)
	}
	if len(payload.Assignees) != 2 || payload.Assignees[0]["login"] != "alice" || payload.Assignees[0]["avatarUrl"] != "https://avatars.example/alice" {
		t.Fatalf("expected assignees mapped from GraphQL, got %+v", payload.Assignees)
	}
	if payload.Milestone == nil || payload.Milestone["title"] != "v0.2.0-ga" || payload.Milestone["state"] != "open" ||
		int(payload.Milestone["openIssues"].(float64)) != 4 || int(payload.Milestone["closedIssues"].(float64)) != 16 {
		t.Fatalf("expected milestone mapped from GraphQL, got %+v", payload.Milestone)
	}
	if len(payload.Comments) != 1 || payload.Comments[0]["role"] != "MEMBER" {
		t.Fatalf("expected comment authorAssociation mapped as role=MEMBER, got %+v", payload.Comments)
	}

	// 验证同 token 同 owner/repo#num 切换到不同 github_host 时不会命中旧主机的 bundleCache。
	mock.mu.Lock()
	mock.settings[settingGitHubHostKey] = `"ghe.internal.example"`
	mock.mu.Unlock()
	gheBundle, err := p.fetchPullRequestBundle(ctx, hc, "momentstream", "billing-service", 251)
	if err != nil || gheBundle == nil || gheBundle.PR.Title != "GHE Isolated PR" {
		t.Fatalf("expected host-isolated bundleCache miss for GHE host, got bundle=%+v err=%v", gheBundle, err)
	}
	if gqlCalls.Load() != 2 {
		t.Fatalf("expected 2 separate GraphQL calls across distinct hosts, got %d", gqlCalls.Load())
	}
}

func TestCrossRepoDetailViewsAndSlicesWithoutDefaultRepo(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("")
	// 0 挂载且无任何默认 GitHub 关联仓。
	mock.remoteHost = ""
	mock.remoteSlug = ""
	mock.branch = ""
	mock.headSHA = ""
	mock.mounts = []mockMountSpec{{mountID: "m-local", alias: "scratch", remoteHost: "", remoteSlug: ""}}
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		if !strings.Contains(u, "/repos/VerdorAI/VerdorDaemon/") {
			return &pluginv1.HttpFetchResponse{StatusCode: 404, Body: []byte(`{"message":"wrong repo"}`)}
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues/77/comments") {
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[{"id":501,"body":"Issue reply","created_at":"2026-12-25T10:00:00Z","user":{"login":"carol"}}]`)}
		}
		return defaultMockGitHubHTTP(req)
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 打开跨仓 PR Sheet 与 Rail，验证 DataKey 携带完整 owner/repo 且 dataParams.repo 已下发。
	prSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "pr-VerdorAI/VerdorDaemon#251", Slot: "sheet"})
	if err != nil || prSheet.GetDocument() == nil {
		t.Fatalf("GetView(cross-repo PR sheet) failed: %+v err=%v", prSheet, err)
	}
	prRail, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "pr-VerdorAI/VerdorDaemon#251:rail", Slot: "compact"})
	if err != nil || prRail.GetDocument() == nil {
		t.Fatalf("GetView(cross-repo PR rail) failed: %+v err=%v", prRail, err)
	}

	for _, tc := range []struct {
		root    *pluginv1.ViewNode
		nodeID  string
		wantKey string
	}{
		{prSheet.GetDocument().GetRoot(), "pr-comment-thread", "pr:VerdorAI/VerdorDaemon#251:discussion"},
		{prSheet.GetDocument().GetRoot(), "pr-diff-viewer", "pr:VerdorAI/VerdorDaemon#251:files"},
		{prSheet.GetDocument().GetRoot(), "pr-commits-graph", "pr:VerdorAI/VerdorDaemon#251:commits"},
		{prSheet.GetDocument().GetRoot(), "gh-pr-checks-detail-list", "pr:VerdorAI/VerdorDaemon#251:checks"},
		{prRail.GetDocument().GetRoot(), "gh-pr-comments-rail-meta", "pr:VerdorAI/VerdorDaemon#251:discussion"},
		{prRail.GetDocument().GetRoot(), "gh-pr-file-tree", "pr:VerdorAI/VerdorDaemon#251:files"},
		{prRail.GetDocument().GetRoot(), "gh-pr-rail-checks", "pr:VerdorAI/VerdorDaemon#251:checks"},
	} {
		node := findViewNode(tc.root, tc.nodeID)
		if node == nil || node.GetDataKey() != tc.wantKey {
			t.Fatalf("node %s expected DataKey=%q, got %+v", tc.nodeID, tc.wantKey, node)
		}
		if !strings.Contains(node.GetPropsJson(), `"dataParams":{"repo":"VerdorAI/VerdorDaemon"}`) {
			t.Fatalf("node %s expected dataParams.repo for cross-repo without default repo, props=%s", tc.nodeID, node.GetPropsJson())
		}
	}

	// 2. 不传 ParamsJson 直接用每个节点的 DataKey 发起 QueryData，全部必须成功。
	for _, key := range []string{
		"pr:VerdorAI/VerdorDaemon#251:discussion",
		"pr:VerdorAI/VerdorDaemon#251:files",
		"pr:VerdorAI/VerdorDaemon#251:commits",
		"pr:VerdorAI/VerdorDaemon#251:checks",
	} {
		qResp, qErr := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: key})
		if qErr != nil || qResp.GetErrorMessage() != "" || qResp.GetPayloadJson() == "" {
			t.Fatalf("QueryData(%s) without default repo failed: %+v err=%v", key, qResp, qErr)
		}
	}

	// 3. Issue 与 Commit 跨仓详情同样编码完整 owner/repo 并成功查询切片。
	issueSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "issue-VerdorAI/VerdorDaemon#77", Slot: "sheet"})
	if err != nil || issueSheet.GetDocument() == nil {
		t.Fatalf("GetView(cross-repo issue sheet) failed: %+v err=%v", issueSheet, err)
	}
	issueNode := issueSheet.GetDocument().GetRoot()
	if issueNode.GetDataKey() != "issue:VerdorAI/VerdorDaemon#77:discussion" {
		t.Fatalf("expected issue DataKey with repo slug, got %q", issueNode.GetDataKey())
	}
	issueData, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: issueNode.GetDataKey()})
	if err != nil || issueData.GetErrorMessage() != "" || !strings.Contains(issueData.GetPayloadJson(), "Issue reply") {
		t.Fatalf("QueryData(%s) failed: %+v err=%v", issueNode.GetDataKey(), issueData, err)
	}

	commitSheet, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "commit-VerdorAI/VerdorDaemon@deadbeef1234", Slot: "sheet"})
	if err != nil || commitSheet.GetDocument() == nil {
		t.Fatalf("GetView(cross-repo commit sheet) failed: %+v err=%v", commitSheet, err)
	}
	commitNode := commitSheet.GetDocument().GetRoot()
	if commitNode.GetDataKey() != "commit:VerdorAI/VerdorDaemon@deadbeef1234:files" {
		t.Fatalf("expected commit DataKey with repo slug, got %q", commitNode.GetDataKey())
	}
	commitData, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: commitNode.GetDataKey()})
	if err != nil || commitData.GetErrorMessage() != "" || !strings.Contains(commitData.GetPayloadJson(), "remote.go") {
		t.Fatalf("QueryData(%s) failed: %+v err=%v", commitNode.GetDataKey(), commitData, err)
	}
}

func TestSubmitPRReviewCommentsCrossSideSwapAndMalformedJSON(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("ghp_review_token")

	var (
		reviewPostCount atomic.Int32
		lastReviewBody  []byte
	)
	origHTTP := mock.httpHandler
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		if req.GetMethod() == http.MethodPost && strings.Contains(req.GetUrl(), "/pulls/251/reviews") {
			reviewPostCount.Add(1)
			lastReviewBody = append([]byte(nil), req.GetBody()...)
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`{"id":991,"state":"COMMENTED"}`)}
		}
		return origHTTP(req)
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. 畸形 JSON 绝不静默丢弃批注直接提交空 APPROVE，必须返回错误且零 HTTP POST。
	badResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "submit_pr_review_comments",
		PayloadJson: `{"event":"APPROVE","comments":[{"path":"a.go"`,
	})
	if err != nil || badResp.GetOk() || strings.TrimSpace(badResp.GetErrorMessage()) == "" {
		t.Fatalf("expected malformed JSON to fail explicitly, got %+v err=%v", badResp, err)
	}
	if reviewPostCount.Load() != 0 {
		t.Fatalf("malformed JSON MUST NOT post review to GitHub, got %d posts", reviewPostCount.Load())
	}

	// 2. 跨增删侧多行（deletions/LEFT startLine=45 -> additions/RIGHT line=12，startLine > endLine 保留不交换）
	//    + 同侧反向（startLine=20, line=10 自动交换为 start_line=10, line=20）
	//    + 同侧单行（startLine=8, line=8 省略 start_line 与 start_side）。
	okResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:   "pr-momentstream/billing-service#251",
		ActionId: "submit_pr_review_comments",
		PayloadJson: `{"event":"COMMENT","comments":[
			{"path":"calc.go","startSide":"deletions","startLine":45,"side":"additions","line":12,"body":"cross-side comment"},
			{"path":"calc.go","startSide":"RIGHT","startLine":20,"side":"RIGHT","line":10,"body":"reversed same-side"},
			{"path":"calc.go","startSide":"LEFT","startLine":8,"side":"LEFT","line":8,"body":"single-line same-side"}
		]}`,
	})
	if err != nil || !okResp.GetOk() {
		t.Fatalf("submit_pr_review_comments failed: %+v err=%v", okResp, err)
	}
	var sent struct {
		Event    string           `json:"event"`
		Comments []map[string]any `json:"comments"`
	}
	if err := json.Unmarshal(lastReviewBody, &sent); err != nil || len(sent.Comments) != 3 {
		t.Fatalf("unexpected review POST body: %s err=%v", string(lastReviewBody), err)
	}
	// 跨侧：保留 start_line=45, start_side="LEFT", line=12, side="RIGHT"。
	c0 := sent.Comments[0]
	if c0["start_side"] != "LEFT" || int(c0["start_line"].(float64)) != 45 || c0["side"] != "RIGHT" || int(c0["line"].(float64)) != 12 {
		t.Fatalf("cross-side comment mismatch: %+v", c0)
	}
	// 同侧反向：自动交换为 start_line=10, start_side="RIGHT", line=20, side="RIGHT"。
	c1 := sent.Comments[1]
	if c1["start_side"] != "RIGHT" || int(c1["start_line"].(float64)) != 10 || c1["side"] != "RIGHT" || int(c1["line"].(float64)) != 20 {
		t.Fatalf("same-side reversed comment mismatch: %+v", c1)
	}
	// 同侧单行：不输出 start_line / start_side。
	c2 := sent.Comments[2]
	if _, hasStart := c2["start_line"]; hasStart {
		t.Fatalf("same-side single-line comment must omit start_line: %+v", c2)
	}
	if _, hasStartSide := c2["start_side"]; hasStartSide {
		t.Fatalf("same-side single-line comment must omit start_side: %+v", c2)
	}
	if c2["side"] != "LEFT" || int(c2["line"].(float64)) != 8 {
		t.Fatalf("same-side single-line comment side/line mismatch: %+v", c2)
	}

	// 3. 顶层单条简写字段同样支持 startLine / side / startSide。
	shortResp, err := p.Server().InvokeAction(ctx, &pluginv1.InvokeActionRequest{
		ViewId:      "pr-momentstream/billing-service#251",
		ActionId:    "submit_pr_review_comments",
		PayloadJson: `{"path":"calc.go","startSide":"LEFT","startLine":30,"side":"RIGHT","line":5,"body":"shorthand cross-side"}`,
	})
	if err != nil || !shortResp.GetOk() {
		t.Fatalf("shorthand submit_pr_review_comments failed: %+v err=%v", shortResp, err)
	}
	var shortSent struct {
		Comments []map[string]any `json:"comments"`
	}
	if err := json.Unmarshal(lastReviewBody, &shortSent); err != nil || len(shortSent.Comments) != 1 {
		t.Fatalf("unexpected shorthand POST body: %s err=%v", string(lastReviewBody), err)
	}
	sc := shortSent.Comments[0]
	if sc["start_side"] != "LEFT" || int(sc["start_line"].(float64)) != 30 || sc["side"] != "RIGHT" || int(sc["line"].(float64)) != 5 {
		t.Fatalf("shorthand cross-side mismatch: %+v", sc)
	}
}

func TestQueryPRFilesSliceIncludesStateAndSubRequestErrorsNotSwallowed(t *testing.T) {
	p := NewPlugin()
	mock := newTestMockHost("")
	origHTTP := mock.httpHandler
	var (
		prStateJSON        = `{"number":251,"title":"Merged PR","state":"closed","merged":true,"merged_at":"2026-12-25T10:00:00Z","head":{"ref":"feat/251","sha":"951e094abcdef"},"base":{"ref":"main"}}`
		failIssueComments  atomic.Bool
		failReviewComments atomic.Bool
	)
	mock.httpHandler = func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
		u := req.GetUrl()
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues/251/comments") {
			if failReviewComments.Load() {
				return &pluginv1.HttpFetchResponse{StatusCode: 502, Body: []byte(`{"message":"pr comments boom"}`)}
			}
			return origHTTP(req)
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251/comments") {
			if failReviewComments.Load() {
				return &pluginv1.HttpFetchResponse{StatusCode: 500, Body: []byte(`{"message":"review comments boom"}`)}
			}
			return origHTTP(req)
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251/files") {
			return origHTTP(req)
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/pulls/251") {
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(prStateJSON)}
		}
		if req.GetMethod() == http.MethodGet && strings.Contains(u, "/issues/77/comments") {
			if failIssueComments.Load() {
				return &pluginv1.HttpFetchResponse{StatusCode: 502, Body: []byte(`{"message":"bad gateway"}`)}
			}
			return &pluginv1.HttpFetchResponse{StatusCode: 200, Body: []byte(`[{"id":1,"body":"ok","user":{"login":"alice"}}]`)}
		}
		return origHTTP(req)
	}

	hc := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), hc), pluginsdk.LocaleZhCN)

	// 1. queryPRSlice("files") 返回 state="merged"，与 discussion 切片口径一致。
	filesResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:momentstream/billing-service#251:files"})
	if err != nil || filesResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(pr:...:files) failed: %+v err=%v", filesResp, err)
	}
	var filesPayload map[string]any
	if err := json.Unmarshal([]byte(filesResp.GetPayloadJson()), &filesPayload); err != nil {
		t.Fatalf("unmarshal files payload: %v", err)
	}
	if filesPayload["state"] != "merged" {
		t.Fatalf("expected files slice state=merged, got %v", filesPayload["state"])
	}

	// 2. Issue 评论子请求失败时不得静默返回 0 条评论与正式 ETag。
	failIssueComments.Store(true)
	issueFail, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "issue:momentstream/billing-service#77:discussion"})
	if err != nil || issueFail.GetErrorMessage() == "" || issueFail.GetEtag() != "" {
		t.Fatalf("expected issue comments failure to propagate error without ETag, got %+v err=%v", issueFail, err)
	}

	// 3. PR Bundle REST 分支子请求失败时标记 Partial 且不写入 bundleCache，且 discussion 切片拒绝写入正式 ETag 缓存。
	failReviewComments.Store(true)
	p.invalidateHTTPCache()
	bundle, bErr := p.fetchPullRequestBundle(ctx, hc, "momentstream", "billing-service", 251)
	if bErr != nil || bundle == nil || !bundle.Partial || bundle.ReviewsErr == nil || bundle.CommentsErr == nil {
		t.Fatalf("expected partial bundle marking sub-request errors without caching, got bundle=%+v err=%v", bundle, bErr)
	}
	p.mu.Lock()
	cachedBundles := len(p.bundleCache)
	p.mu.Unlock()
	if cachedBundles != 0 {
		t.Fatalf("partial REST bundle MUST NOT be written to bundleCache, got %d entries", cachedBundles)
	}
	discFail, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{DataKey: "pr:momentstream/billing-service#251:discussion"})
	if err != nil || discFail.GetErrorMessage() == "" || discFail.GetEtag() != "" {
		t.Fatalf("expected PR discussion slice to reject partial comments without formal ETag, got %+v err=%v", discFail, err)
	}

	// 4. 同步返回 UpdatedDocument 的 scope 动作不得重复触发 RefreshView: true 异步效应。
	mock.mu.Lock()
	beforeEffects := len(mock.uiEffects)
	mock.mu.Unlock()
	for _, act := range []*pluginv1.InvokeActionRequest{
		{ViewId: "main", ActionId: "refresh"},
		{ViewId: "main", ActionId: "select_repo", PayloadJson: `{"slug":"VerdorAI/VerdorDaemon"}`},
		{ViewId: "main", ActionId: "set_filter_state", PayloadJson: `{"value":"closed"}`},
		{ViewId: "main", ActionId: "unbind_repo"},
	} {
		resp, aErr := p.Server().InvokeAction(ctx, act)
		if aErr != nil || !resp.GetOk() || resp.GetUpdatedDocument() == nil {
			t.Fatalf("action %s failed: %+v err=%v", act.GetActionId(), resp, aErr)
		}
	}
	mock.mu.Lock()
	afterEffects := len(mock.uiEffects)
	mock.mu.Unlock()
	if afterEffects != beforeEffects {
		t.Fatalf("expected 0 redundant RefreshView uiEffects for sync UpdatedDocument actions, got %d", afterEffects-beforeEffects)
	}
}

func TestExtractSingleFileDiffHeaderOnlyAndUTF8SafeClamp(t *testing.T) {
	// 1. diff 正文包含伪造的 " b/target.go\n" 与 "+diff --git a/target.go b/target.go\n"，绝不能误匹配其他文件！
	fullDiff := strings.Join([]string{
		"diff --git a/docs/notes.md b/docs/notes.md",
		"--- a/docs/notes.md",
		"+++ b/docs/notes.md",
		"@@ -1 +1,3 @@",
		"-old",
		"+mention b/target.go",
		"+diff --git a/target.go b/target.go",
		"diff --git a/target.go.bak b/target.go.bak",
		"--- a/target.go.bak",
		"+++ b/target.go.bak",
		"@@ -1 +1 @@",
		"-bak1",
		"+bak2",
		"diff --git a/old_name.go b/target.go",
		"--- a/old_name.go",
		"+++ b/target.go",
		"@@ -1 +1 @@",
		"-realOld",
		"+realNew",
		`diff --git "a/\344\270\255\346\226\207.go" "b/\344\270\255\346\226\207.go"`,
		`--- "a/\344\270\255\346\226\207.go"`,
		`+++ "b/\344\270\255\346\226\207.go"`,
		"@@ -1 +1 @@",
		"-旧值",
		"+新值",
		"",
	}, "\n")

	gotTarget := extractSingleFileFromUnifiedDiff(fullDiff, "target.go")
	if !strings.HasPrefix(gotTarget, "diff --git a/old_name.go b/target.go\n") || !strings.Contains(gotTarget, "+realNew") || strings.Contains(gotTarget, "notes.md") {
		t.Fatalf("extractSingleFileFromUnifiedDiff matched wrong section: %q", gotTarget)
	}
	if missing := extractSingleFileFromUnifiedDiff(fullDiff, "nonexistent.go"); missing != "" {
		t.Fatalf("expected empty result for missing file, got %q", missing)
	}
	gotQuoted := extractSingleFileFromUnifiedDiff(fullDiff, "中文.go")
	if !strings.Contains(gotQuoted, "+新值") || strings.Contains(gotQuoted, "+realNew") {
		t.Fatalf("expected quoted UTF-8 escaped path match, got %q", gotQuoted)
	}

	// 2. clampUnifiedDiffBytes 无换行硬截断中文多字节 UTF-8 时，任意 maxBytes 均不劈断字符。
	cnLine := "这是一段非常长的无换行中文代码差异内容用于验证硬截断边界安全性"
	for maxBytes := 1; maxBytes < len(cnLine); maxBytes++ {
		clamped, truncated := clampUnifiedDiffBytes(cnLine, maxBytes)
		if !truncated {
			t.Fatalf("maxBytes=%d expected truncated=true", maxBytes)
		}
		if len(clamped) > maxBytes {
			t.Fatalf("maxBytes=%d clamped len=%d exceeds limit", maxBytes, len(clamped))
		}
		if !utf8.ValidString(clamped) {
			t.Fatalf("maxBytes=%d produced invalid UTF-8: %x", maxBytes, []byte(clamped))
		}
	}
}
