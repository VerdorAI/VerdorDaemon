package github

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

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
	}

	// 验证当前分支（feat/251）关联 PR #251 被置顶到 #240 之前，并携带 optimisticSheet 与 pluginEntity。
	prList := findViewNode(mainDoc.GetRoot(), "gh-pr-list")
	if prList == nil || prList.GetKind() != "compact_list" {
		t.Fatalf("expected compact_list for PRs, got %+v", prList)
	}
	var prListProps struct {
		FilterStateKey     string           `json:"filterStateKey"`
		SecondaryFilterKey string           `json:"secondaryFilterKey"`
		Items              []map[string]any `json:"items"`
	}
	if err := json.Unmarshal([]byte(prList.GetPropsJson()), &prListProps); err != nil {
		t.Fatalf("unmarshal prList props: %v", err)
	}
	if prListProps.FilterStateKey != "search_query" || prListProps.SecondaryFilterKey != "state_filter" || len(prListProps.Items) < 2 {
		t.Fatalf("unexpected compact_list props: %+v", prListProps)
	}
	firstPR := prListProps.Items[0]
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
	railTree := findViewNode(railRoot, "gh-pr-file-tree")
	if railTree == nil || railTree.GetKind() != "file_tree" || railTree.GetDataKey() != "pr:251:files" || railTree.GetLinkTargetId() != "pr-diff-viewer" || !railTree.GetClientOnly() {
		t.Fatalf("expected file_tree linked to pr-diff-viewer, got %+v", railTree)
	}
	railChecks := findViewNode(railRoot, "gh-pr-rail-checks")
	if railChecks == nil || railChecks.GetKind() != "check_list" || railChecks.GetDataKey() != "pr:251:checks" {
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
	if diffNode == nil || diffNode.GetKind() != "diff_viewer" || diffNode.GetDataKey() != "pr:251:files" || !strings.Contains(diffNode.GetPropsJson(), "submit_pr_review_comments") {
		t.Fatalf("expected pr-diff-viewer node, got %+v", diffNode)
	}
	graphNode := findViewNode(sheetRoot, "pr-commits-graph")
	if graphNode == nil || graphNode.GetKind() != "git_graph" || graphNode.GetDataKey() != "pr:251:commits" || !strings.Contains(graphNode.GetPropsJson(), `"mode":"mirrored"`) {
		t.Fatalf("expected mirrored git_graph node, got %+v", graphNode)
	}
	threadNode := findViewNode(sheetRoot, "pr-comment-thread")
	if threadNode == nil || threadNode.GetKind() != "comment_thread" || !strings.Contains(threadNode.GetPropsJson(), "reply_issue_or_pr") {
		t.Fatalf("expected comment_thread node, got %+v", threadNode)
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
		PayloadJson: `{"comments":[{"path":"internal/billing/calc.go","line":2,"body":"Use decimal.Round"}]}`,
	})
	if err != nil || !revAct.GetOk() || !strings.Contains(revAct.GetResultJson(), `"submitted":1`) {
		t.Fatalf("submit_pr_review_comments failed: %+v err=%v", revAct, err)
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
