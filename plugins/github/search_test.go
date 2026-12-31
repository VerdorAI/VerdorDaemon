package github

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

func TestParseGitHubSearchQueryAndSearchStringBuilder(t *testing.T) {
	t.Parallel()

	pBoard := parseGitHubSearchQuery(`is:board is:open author:@me label:"good first issue" -is:draft`)
	if !pBoard.BoardOnly || !pBoard.UsesMe {
		t.Fatalf("expected BoardOnly=true & UsesMe=true, got %+v", pBoard)
	}
	if len(pBoard.Qualifiers) != 4 {
		t.Fatalf("expected 4 remaining qualifiers, got %+v", pBoard.Qualifiers)
	}
	if pBoard.Qualifiers[2].Key != "label" || pBoard.Qualifiers[2].Value != "good first issue" {
		t.Fatalf("unexpected quoted label qualifier: %+v", pBoard.Qualifiers[2])
	}
	if !pBoard.Qualifiers[3].Negated || pBoard.Qualifiers[3].Key != "is" || pBoard.Qualifiers[3].Value != "draft" {
		t.Fatalf("unexpected negated qualifier: %+v", pBoard.Qualifiers[3])
	}

	pMention := parseGitHubSearchQuery(`@me state:open sort:comments-desc`)
	if !pMention.UsesMe || pMention.SortBy != "comments" || pMention.SortOrder != "desc" {
		t.Fatalf("unexpected mention/sort parse: %+v", pMention)
	}
	built := buildGitHubIssuesSearchString(pMention, []resolvedRepo{{Owner: "VerdorAI", Repo: "VerdorDaemon"}}, "pr", "xiao_lfeng")
	for _, mustContain := range []string{"is:pr", "repo:VerdorAI/VerdorDaemon", "is:open", "involves:xiao_lfeng"} {
		if !strings.Contains(built, mustContain) {
			t.Fatalf("expected built search string %q to contain %q", built, mustContain)
		}
	}

	// 多仓混排：未显式指定 repo: 时将工作区全部候选仓注入单次 /search/issues；显式指定 repo: 时严格收敛。
	multiTarget := resolvedRepo{
		Host: "github.com", Owner: "VerdorAI", Repo: "VerdorDaemon",
		Candidates: []repoCandidate{
			{Slug: "VerdorAI/VerdorDaemon", Branch: "main"},
			{Slug: "VerdorAI/VerdorDesktop", Branch: "feat/ui"},
		},
	}
	allRepos := resolveQueryTargetRepos(multiTarget, parseGitHubSearchQuery("is:open"))
	if len(allRepos) != 2 {
		t.Fatalf("expected 2 mixed workspace repos when repo: omitted, got %+v", allRepos)
	}
	singleRepos := resolveQueryTargetRepos(multiTarget, parseGitHubSearchQuery("repo:VerdorAI/VerdorDesktop is:open"))
	if len(singleRepos) != 1 || singleRepos[0].Slug() != "VerdorAI/VerdorDesktop" {
		t.Fatalf("expected repo: qualifier to scope strictly to VerdorDesktop, got %+v", singleRepos)
	}
	multiSearch := buildGitHubIssuesSearchString(parseGitHubSearchQuery("@me is:open"), allRepos, "pr", "xiao_lfeng")
	if !strings.Contains(multiSearch, "repo:VerdorAI/VerdorDaemon") || !strings.Contains(multiSearch, "repo:VerdorAI/VerdorDesktop") {
		t.Fatalf("expected multi-repo search string to include both mounted repos, got %q", multiSearch)
	}

	// 空查询默认切入 BoardOnly=true（未设置搜索条件即默认展示当前会话看板已登记项）。
	pEmpty := parseGitHubSearchQuery("")
	if !pEmpty.BoardOnly {
		t.Fatalf("expected empty query to default to BoardOnly=true, got %+v", pEmpty)
	}

	pDirect := parseGitHubSearchQuery("#1004")
	if pDirect.DirectNum != 1004 {
		t.Fatalf("expected DirectNum=1004, got %+v", pDirect)
	}
}

func TestMainViewQualifierSearchDefaultBoardAndGitHubSearchQueries(t *testing.T) {
	t.Parallel()

	var (
		mu             sync.Mutex
		seenSearchQs   []string
		seenPullsQuery []string
	)
	mock := &mockHostClient{
		token:      "ghp_search_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		accountMeta: &pluginv1.PluginAuthAccountMeta{
			Provider: "github", Host: "github.com", AccountLogin: "xiao_lfeng", AuthMethod: "oauth_device",
		},
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			u := req.GetUrl()
			switch {
			case strings.Contains(u, "/search/issues?"):
				parsedURL, _ := url.Parse(u)
				mu.Lock()
				seenSearchQs = append(seenSearchQs, parsedURL.Query().Get("q"))
				mu.Unlock()
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`{"total_count":1,"items":[
						{"number":301,"title":"feat: qualifier search","state":"open","draft":false,"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/301","user":{"login":"xiao_lfeng"},"updated_at":"2026-04-19T10:00:00Z","pull_request":{"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/301"}}
					]}`),
				}
			case strings.Contains(u, "/pulls/251"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":251,"title":"Tracked PR 251","state":"open","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/251"},"base":{"ref":"main"},"updated_at":"2026-04-19T10:00:00Z"}`),
				}
			case strings.Contains(u, "/pulls/252"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":252,"title":"Closed Tracked PR","state":"closed","merged":true,"user":{"login":"other"},"head":{"ref":"fix/252"},"base":{"ref":"main"},"updated_at":"2026-04-18T10:00:00Z"}`),
				}
			case strings.Contains(u, "/pulls?"):
				parsedURL, _ := url.Parse(u)
				mu.Lock()
				seenPullsQuery = append(seenPullsQuery, parsedURL.Query().Get("state"))
				mu.Unlock()
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body: []byte(`[
						{"number":251,"title":"Tracked PR 251","state":"open","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/251"},"base":{"ref":"main"}}
					]`),
				}
			case strings.Contains(u, "/issues/971"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":971,"title":"PR tracked via issues URL","state":"open","user":{"login":"xiao_lfeng"},"pull_request":{"html_url":"https://github.com/VerdorAI/VerdorDaemon/pull/971"},"updated_at":"2026-04-19T11:00:00Z"}`),
				}
			case strings.Contains(u, "/pulls/971"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":971,"title":"PR tracked via issues URL","state":"open","user":{"login":"xiao_lfeng"},"head":{"ref":"feat/971"},"base":{"ref":"main"},"updated_at":"2026-04-19T11:00:00Z"}`),
				}
			case strings.Contains(u, "/issues/88"):
				return &pluginv1.HttpFetchResponse{
					StatusCode: http.StatusOK,
					Body:       []byte(`{"number":88,"title":"Tracked Issue 88","state":"open","user":{"login":"xiao_lfeng"},"updated_at":"2026-04-19T09:00:00Z"}`),
				}
			default:
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
			}
		},
	}

	p := NewPlugin()
	host := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), host), pluginsdk.LocaleZhCN)

	// 1. 根视图移除 gh-state-filter 与顶部 gh-repo-select，默认 search_query 为空，并在搜索框注入 repo: 候选补全。
	viewResp, err := p.Server().GetView(ctx, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact"})
	if err != nil || viewResp.GetDocument() == nil {
		t.Fatalf("GetView(main) failed: err=%v", err)
	}
	if findViewNode(viewResp.GetDocument().GetRoot(), "gh-state-filter") != nil {
		t.Fatalf("expected gh-state-filter removed")
	}
	if findViewNode(viewResp.GetDocument().GetRoot(), "gh-repo-select") != nil {
		t.Fatalf("expected gh-repo-select removed in favor of repo: qualifier search")
	}
	if !strings.Contains(viewResp.GetDocument().GetStateJson(), `"search_query":""`) {
		t.Fatalf("expected default search_query=\"\" (empty default -> board), got %s", viewResp.GetDocument().GetStateJson())
	}
	searchNode := findViewNode(viewResp.GetDocument().GetRoot(), "gh-search-input")
	if searchNode == nil || !strings.Contains(searchNode.GetPropsJson(), `"mode":"qualifier"`) || !strings.Contains(searchNode.GetPropsJson(), `"key":"repo"`) {
		t.Fatalf("expected qualifier mode search node with repo: qualifier, got %+v", searchNode)
	}

	// 2. 在 sess-a 注册两条看板 PR（#251 open + #252 closed/merged）、一条历史以 /issues/971 形式登记的 PR 和一条纯 Issue（#88）。
	for _, urlStr := range []string{
		"https://github.com/VerdorAI/VerdorDaemon/pull/251",
		"https://github.com/VerdorAI/VerdorDaemon/pull/252",
		"https://github.com/VerdorAI/VerdorDaemon/issues/971",
		"https://github.com/VerdorAI/VerdorDaemon/issues/88",
	} {
		trResp, trErr := p.Server().TrackBoardStatus(ctx, &pluginv1.TrackBoardStatusRequest{
			SessionId:    "sess-a",
			CanonicalUrl: urlStr,
			Source:       "manual",
		})
		if trErr != nil || !trResp.GetOk() {
			t.Fatalf("TrackBoardStatus(%s) failed: %+v err=%v", urlStr, trResp, trErr)
		}
	}

	// 3. sess-a 留空查询（{"q":""}）在存在开放 PR 时优先仅返回非关闭/非合并的 2 条活跃 PR（#251 + 由 /issues/971 自愈升格的 #971）；
	// 显式 `is:board is:all` 返回全部 3 条（含已合并的 #252）；空会话 sess-empty 返回 boardEmpty=true。
	boardResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-a",
		DataKey:    "repo:prs",
		ParamsJson: `{"q":""}`,
	})
	if err != nil || boardResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(empty default board) failed: %+v err=%v", boardResp, err)
	}
	var boardPayload struct {
		QueryMode  string           `json:"queryMode"`
		BoardEmpty bool             `json:"boardEmpty"`
		Items      []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(boardResp.GetPayloadJson()), &boardPayload)
	if boardPayload.QueryMode != "board" || boardPayload.BoardEmpty || len(boardPayload.Items) != 2 {
		t.Fatalf("expected 2 active board PRs in sess-a on empty query (#251, #971; excluding closed/merged #252), got %+v", boardPayload)
	}
	if boardPayload.Items[0]["boardTracked"] != true {
		t.Fatalf("expected boardTracked=true on board items")
	}

	// 显式 `is:board is:all` 展示全部 3 条（含已关闭/已合并的 #252）。
	boardAllResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-a",
		DataKey:    "repo:prs",
		ParamsJson: `{"q":"is:board is:all"}`,
	})
	if err != nil || boardAllResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(is:board is:all) failed: %+v err=%v", boardAllResp, err)
	}
	var boardAllPayload struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(boardAllResp.GetPayloadJson()), &boardAllPayload)
	if len(boardAllPayload.Items) != 3 {
		t.Fatalf("expected 3 board PRs on explicit is:board is:all, got %+v", boardAllPayload.Items)
	}

	// 当会话看板仅有已合并/已关闭 PR 时（sess-closed-only），留空默认查询自动回退展示已关闭项，避免空白墙。
	if _, trErr := p.Server().TrackBoardStatus(ctx, &pluginv1.TrackBoardStatusRequest{
		SessionId:    "sess-closed-only",
		CanonicalUrl: "https://github.com/VerdorAI/VerdorDaemon/pull/252",
		Source:       "manual",
	}); trErr != nil {
		t.Fatalf("TrackBoardStatus(sess-closed-only) failed: %v", trErr)
	}
	closedOnlyResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-closed-only",
		DataKey:    "repo:prs",
		ParamsJson: `{"q":""}`,
	})
	if err != nil || closedOnlyResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(sess-closed-only) failed: %+v err=%v", closedOnlyResp, err)
	}
	var closedOnlyPayload struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(closedOnlyResp.GetPayloadJson()), &closedOnlyPayload)
	if len(closedOnlyPayload.Items) != 1 || int(closedOnlyPayload.Items[0]["number"].(float64)) != 252 {
		t.Fatalf("expected fallback to closed/merged #252 when no active board PR exists, got %+v", closedOnlyPayload.Items)
	}

	// 根视图分段栏与搜索栏之间不再包含冗余 divider 节点。
	if findViewNode(viewResp.GetDocument().GetRoot(), "gh-root-tabs-divider") != nil {
		t.Fatalf("expected gh-root-tabs-divider removed between segmented tabs and search bar")
	}

	// sess-a Issue 看板默认视图仅保留纯 Issue #88，不得重复混入 PR #971。
	issueBoardResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-a",
		DataKey:    "repo:issues",
		ParamsJson: `{"q":""}`,
	})
	if err != nil || issueBoardResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(repo:issues default board) failed: %+v err=%v", issueBoardResp, err)
	}
	var issueBoardPayload struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(issueBoardResp.GetPayloadJson()), &issueBoardPayload)
	if len(issueBoardPayload.Items) != 1 || int(issueBoardPayload.Items[0]["number"].(float64)) != 88 {
		t.Fatalf("expected only real Issue #88 in board issues, got %+v", issueBoardPayload.Items)
	}

	// 看板叠加额外限定词：is:board is:open author:@me 过滤掉已关闭的 #252。
	boardFiltered, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-a",
		DataKey:    "repo:prs",
		ParamsJson: `{"q":"is:board is:open author:@me"}`,
	})
	if err != nil || boardFiltered.GetErrorMessage() != "" {
		t.Fatalf("QueryData(is:board filtered) failed: %+v err=%v", boardFiltered, err)
	}
	var filteredPayload struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(boardFiltered.GetPayloadJson()), &filteredPayload)
	if len(filteredPayload.Items) != 2 {
		t.Fatalf("expected 2 open authored board PRs (#251, #971), got %+v", filteredPayload.Items)
	}

	// 空会话隔离验证：sess-empty 留空查询不得看到 sess-a 的看板项。
	emptyBoard, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-empty",
		DataKey:    "repo:prs",
		ParamsJson: `{"q":""}`,
	})
	if err != nil || !strings.Contains(emptyBoard.GetPayloadJson(), `"boardEmpty":true`) {
		t.Fatalf("expected sess-empty boardEmpty=true, got %s err=%v", emptyBoard.GetPayloadJson(), err)
	}

	// 4. 修改为 @me is:open 走真实 GitHub /search/issues 接口并展开 @me -> xiao_lfeng。
	meResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		SessionId:  "sess-a",
		DataKey:    "repo:prs",
		ParamsJson: `{"q":"@me is:open"}`,
	})
	if err != nil || meResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(@me is:open) failed: %+v err=%v", meResp, err)
	}
	if !strings.Contains(meResp.GetPayloadJson(), `"number":301`) {
		t.Fatalf("expected search result #301, got %s", meResp.GetPayloadJson())
	}
	mu.Lock()
	gotQs := append([]string(nil), seenSearchQs...)
	mu.Unlock()
	if len(gotQs) != 1 || !strings.Contains(gotQs[0], "involves:xiao_lfeng") || !strings.Contains(gotQs[0], "is:open") {
		t.Fatalf("unexpected GitHub /search/issues query: %+v", gotQs)
	}

	// 5. 纯状态 is:open 走高配额 REST /pulls?state=open 快路径。
	openResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey:    "repo:prs",
		ParamsJson: `{"q":"is:open"}`,
	})
	if err != nil || openResp.GetErrorMessage() != "" {
		t.Fatalf("QueryData(is:open) failed: %+v err=%v", openResp, err)
	}
	mu.Lock()
	gotStates := append([]string(nil), seenPullsQuery...)
	mu.Unlock()
	if len(gotStates) == 0 || gotStates[len(gotStates)-1] != "open" {
		t.Fatalf("expected REST /pulls?state=open fast path, got %+v", gotStates)
	}

	// 6. 匿名态使用 @me 返回明确中文提示而非 422 报错。
	anonMock := &mockHostClient{remoteHost: "github.com", remoteSlug: "VerdorAI/VerdorDaemon"}
	anonHost := pluginsdk.NewHostClient(anonMock, "")
	anonCtx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), anonHost), pluginsdk.LocaleZhCN)
	anonResp, err := p.Server().QueryData(anonCtx, &pluginv1.QueryDataRequest{
		DataKey:    "repo:prs",
		ParamsJson: `{"q":"@me"}`,
	})
	if err != nil || anonResp.GetErrorMessage() == "" {
		t.Fatalf("expected login-required error for anonymous @me, got %+v err=%v", anonResp, err)
	}
}

func TestDiffLargeFileDeferredAndHighSingleFileCap(t *testing.T) {
	t.Parallel()

	// 1. 120 KiB 文件（高于旧 64 KiB、低于新 256 KiB）：默认完整内联，不截断、不延迟。
	mediumPatch := "@@ -0,0 +1,1200 @@\n" + strings.Repeat("+这是一段包含中文字符的设计文档变更内容，用于验证 120 KiB 完整内联展示。\n", 1400)
	if len(mediumPatch) <= 64*1024 || len(mediumPatch) > maxInlinePatchBytes {
		t.Fatalf("unexpected mediumPatch size %d", len(mediumPatch))
	}
	medItem := buildPRFileSliceItem("VerdorAI/VerdorDaemon", 971, ghPRFile{
		Filename: "designs/doc.md", Status: "added", Additions: 1400, Patch: mediumPatch,
	}, nil)
	if medItem.DeferredLargeDiff || medItem.Truncated || !strings.Contains(medItem.UnifiedDiff, "120 KiB") {
		t.Fatalf("expected 120 KiB file fully inlined without truncation, got deferred=%v trunc=%v len=%d",
			medItem.DeferredLargeDiff, medItem.Truncated, len(medItem.UnifiedDiff))
	}

	// 2. 400 KiB 大文件（高于 256 KiB 自动展示阈值、低于 2 MiB 主动加载上限）：
	//    列表页不再截断前段，而是标记 deferredLargeDiff=true 等待人工点击加载；主动点拉返回完整 400 KiB 且 truncated=false。
	largePatch := "@@ -0,0 +1,5000 @@\n" + strings.Repeat("+0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\n", 5100)
	if len(largePatch) <= maxInlinePatchBytes || len(largePatch) >= maxDiffSliceBytes {
		t.Fatalf("unexpected largePatch size %d", len(largePatch))
	}
	largeItem := buildPRFileSliceItem("VerdorAI/VerdorDaemon", 971, ghPRFile{
		Filename: "designs/big.md", Status: "added", Additions: 5100, Patch: largePatch,
	}, nil)
	if !largeItem.DeferredLargeDiff || largeItem.Truncated || largeItem.UnifiedDiff != "" || largeItem.PatchBytes <= maxInlinePatchBytes {
		t.Fatalf("expected >256 KiB file deferred without inline truncation, got deferred=%v trunc=%v inlineLen=%d patchBytes=%d",
			largeItem.DeferredLargeDiff, largeItem.Truncated, len(largeItem.UnifiedDiff), largeItem.PatchBytes)
	}

	// 3. GitHub 省略 patch（f.Patch == ""）时同样标记 deferredLargeDiff=true 而非 truncated=true。
	omittedItem := buildPRFileSliceItem("VerdorAI/VerdorDaemon", 971, ghPRFile{
		Filename: "designs/huge.md", Status: "modified", Additions: 900, Deletions: 100, Patch: "",
	}, nil)
	if !omittedItem.DeferredLargeDiff || omittedItem.Truncated {
		t.Fatalf("expected omitted-patch file deferredLargeDiff=true & truncated=false, got %+v", omittedItem)
	}

	// 4. 人工点击触发单文件切片拉取：400 KiB 完整返回（truncated=false），>2 MiB 才按 2 MiB 硬截断。
	giantPatch := "@@ -0,0 +1,30000 @@\n" + strings.Repeat("+0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\n", 28000)
	filesBody, _ := json.Marshal([]ghPRFile{
		{Filename: "designs/big.md", Status: "added", Additions: 5100, Patch: largePatch},
		{Filename: "designs/giant.txt", Status: "added", Additions: 28000, Patch: giantPatch},
	})
	mock := &mockHostClient{
		token:      "ghp_diff_tok",
		remoteHost: "github.com",
		remoteSlug: "VerdorAI/VerdorDaemon",
		httpHandler: func(req *pluginv1.HttpFetchRequest) *pluginv1.HttpFetchResponse {
			if strings.Contains(req.GetUrl(), "/pulls/971/files") {
				return &pluginv1.HttpFetchResponse{StatusCode: http.StatusOK, Body: filesBody}
			}
			return &pluginv1.HttpFetchResponse{StatusCode: http.StatusNotFound}
		},
	}
	p := NewPlugin()
	host := pluginsdk.NewHostClient(mock, "")
	ctx := pluginsdk.WithLocale(pluginsdk.WithCallHostClient(context.Background(), host), pluginsdk.LocaleZhCN)

	bigResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey: "pr:VerdorAI/VerdorDaemon#971:diff:designs/big.md",
	})
	if err != nil || bigResp.GetErrorMessage() != "" {
		t.Fatalf("single diff big.md failed: %+v err=%v", bigResp, err)
	}
	var bigPayload struct {
		UnifiedDiff  string `json:"unifiedDiff"`
		Truncated    bool   `json:"truncated"`
		MaxDiffBytes int    `json:"maxDiffBytes"`
	}
	_ = json.Unmarshal([]byte(bigResp.GetPayloadJson()), &bigPayload)
	if bigPayload.Truncated || len(bigPayload.UnifiedDiff) < len(largePatch) || bigPayload.MaxDiffBytes != maxDiffSliceBytes {
		t.Fatalf("expected full 400 KiB diff without truncation, got trunc=%v len=%d max=%d",
			bigPayload.Truncated, len(bigPayload.UnifiedDiff), bigPayload.MaxDiffBytes)
	}

	giantResp, err := p.Server().QueryData(ctx, &pluginv1.QueryDataRequest{
		DataKey: "pr:VerdorAI/VerdorDaemon#971:diff:designs/giant.txt",
	})
	if err != nil || giantResp.GetErrorMessage() != "" {
		t.Fatalf("single diff giant.txt failed: %+v err=%v", giantResp, err)
	}
	var giantPayload struct {
		UnifiedDiff string `json:"unifiedDiff"`
		Truncated   bool   `json:"truncated"`
	}
	_ = json.Unmarshal([]byte(giantResp.GetPayloadJson()), &giantPayload)
	if !giantPayload.Truncated || len(giantPayload.UnifiedDiff) > maxDiffSliceBytes {
		t.Fatalf("expected >2 MiB diff clamped at 2 MiB, got trunc=%v len=%d", giantPayload.Truncated, len(giantPayload.UnifiedDiff))
	}
}
