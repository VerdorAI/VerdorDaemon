package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// ui.sdui@v1 无框 edge 右侧工作台与严格两栏审阅 Sheet（spec/0005、design/0078 §7）
// ==============================

const (
	edgeChromeMode     = "edge"
	defaultViewStaleMs = 30000
	commitViewStaleMs  = 60000

	changesTabVisibleExpr = "state.detail_tab != 'commits' && state.detail_tab != 'comments' && state.detail_tab != 'checks'"
)

// GetView 构建幽篁无框 `chromeMode: "edge"` 声明式视图：
//   - 根列表（`view_id == ""` 或 `"main"`）：输出 36px `toolbar`、按需 `device_auth_card`、零延迟本地切换 `segmented`（`prs | issues | commits`）、
//     搜索与状态过滤及置顶当前分支 PR 的 `compact_list`；
//   - 详情与语境导航轨（`pr-*`、`issue-*`、`commit-*` 及其 `:rail` 后缀）：严格按两栏主从结构输出左侧满铺审阅主画幅与右侧 280px 语境导航轨。
func (p *Plugin) GetView(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	rawViewID := strings.TrimSpace(req.GetViewId())
	if rawViewID == "" {
		rawViewID = "main"
	}
	slot := strings.TrimSpace(req.GetSlot())
	if slot == "" {
		slot = "compact"
	}
	pageSize := int(req.GetPageSize())
	if pageSize <= 0 || pageSize > 30 {
		pageSize = 25
	}

	if route, ok := parseDetailViewRoute(rawViewID); ok {
		doc, err := p.buildDetailRouteDocument(ctx, host, loc, rawViewID, route)
		if err != nil {
			return nil, err
		}
		return &pluginv1.GetViewResponse{Document: doc}, nil
	}

	configured, accountMeta := p.readAccountStatus(ctx, host)
	authSnap := p.currentDeviceAuthSnapshot()
	target, repoErr := p.resolveTargetRepo(ctx, host, "", "", "")
	if repoErr != nil {
		ghHost := p.resolveGitHubHost(ctx, host)
		return &pluginv1.GetViewResponse{
			Document: p.buildUnboundEdgeDocument(loc, rawViewID, slot, ghHost, configured, accountMeta, authSnap),
		}, nil
	}

	filterState := p.readFilterState(ctx, host, target.ProjectID)
	prs, prErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "all", pageSize)
	issues, issueErr := p.fetchIssues(ctx, host, target.Owner, target.Repo, "all", pageSize)
	commits, commitErr := p.listUnifiedCommits(ctx, host, target, target.Branch, 20)

	return &pluginv1.GetViewResponse{
		Document: p.buildMainEdgeDocument(
			loc, rawViewID, target, filterState, configured, accountMeta, authSnap,
			prs, prErr, issues, issueErr, commits, commitErr,
		),
	}, nil
}

// InvokeAction 处理 SDUI v2 全量交互动作：设备码登录状态机、手动 PAT 与断连、切仓与恢复自动识别、
// 单次提交下钻（`drill_commit`）、评论回复（`reply_issue_or_pr`）、行内审阅草稿提交（`submit_pr_review_comments`）及旧动作兼容。
func (p *Plugin) InvokeAction(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	action := strings.TrimSpace(req.GetActionId())

	switch {
	case action == "start_device_auth" || action == "auth_device_start":
		return p.startDeviceFlowAction(ctx, host, loc)

	case action == "copy_device_code":
		snap := p.currentDeviceAuthSnapshot()
		return &pluginv1.InvokeActionResponse{
			Ok: true,
			ResultJson: mustJSON(map[string]string{
				"userCode":        snap.UserCode,
				"verificationUri": snap.VerificationURI,
			}),
		}, nil

	case action == "cancel_device_auth" || action == "auth_cancel":
		return p.cancelDeviceFlowAction(ctx, host, loc)

	case action == "disconnect_auth" || action == "auth_disconnect":
		return p.disconnectAccountAction(ctx, host, loc)

	case action == "save_manual_pat" || action == "auth_save_pat":
		return p.saveManualPATAction(ctx, host, loc, req)

	case action == "toggle_auth_card":
		cur := extractBoolField(req.GetStateJson(), "auth_card_open")
		return &pluginv1.InvokeActionResponse{
			Ok: true,
			Patches: []*pluginv1.ViewPatch{{
				DataRev:     p.bumpDataRev(),
				Op:          "merge_state",
				PayloadJson: mustJSON(map[string]any{"auth_card_open": !cur}),
			}},
		}, nil

	case action == "refresh":
		p.invalidateHTTPCache()
		p.bumpDataRev()
		viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), "main")
		p.emitRefreshViewEffect(ctx, host, viewID)
		slot := "compact"
		if route, ok := parseDetailViewRoute(viewID); ok && !route.IsRail {
			slot = "sheet"
		}
		viewResp, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{
			ViewId:   viewID,
			Slot:     slot,
			PageSize: req.GetPageSize(),
			Locale:   loc,
		})
		if err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case action == "select_repo" || action == "bind_repo":
		slug := extractStringField(req.GetPayloadJson(), "value", "slug", "selectedRepo", "repo", "repoInput", "id")
		if slug == "" {
			slug = extractStringField(req.GetStateJson(), "repoInput", "selectedRepo", "repo")
		}
		if err := p.saveDefaultRepo(ctx, host, p.currentProjectID(ctx, host), slug); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.invalidateHTTPCache()
		p.bumpDataRev()
		p.emitRefreshViewEffect(ctx, host, "")
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", PageSize: req.GetPageSize(), Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case action == "unbind_repo":
		if err := p.clearDefaultRepo(ctx, host, p.currentProjectID(ctx, host)); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.invalidateHTTPCache()
		p.bumpDataRev()
		p.emitRefreshViewEffect(ctx, host, "")
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case action == "set_filter_state":
		nextState := extractStringField(req.GetPayloadJson(), "value", "state_filter", "filterState", "state")
		if nextState == "" {
			nextState = extractStringField(req.GetStateJson(), "state_filter", "filterState")
		}
		if err := p.saveFilterState(ctx, host, p.currentProjectID(ctx, host), nextState); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.invalidateHTTPCache()
		p.bumpDataRev()
		p.emitRefreshViewEffect(ctx, host, "")
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", PageSize: req.GetPageSize(), Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case action == "drill_commit":
		return p.handleDrillCommitAction(ctx, host, loc, req)

	case action == "reply_issue_or_pr":
		return p.handleReplyIssueOrPRAction(ctx, host, loc, req)

	case action == "submit_pr_review_comments":
		return p.handleSubmitPRReviewCommentsAction(ctx, host, loc, req)

	case action == "open_workspace_file":
		return p.handleOpenWorkspaceFileAction(ctx, host, loc, req)

	case action == "open_item":
		return p.handleOpenItemAction(ctx, host, loc, req)

	case strings.HasPrefix(action, "open_pr:"):
		num, err := strconv.Atoi(strings.TrimPrefix(action, "open_pr:"))
		if err != nil || num <= 0 {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
		}
		return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "pr", Number: num})

	case strings.HasPrefix(action, "open_issue:"):
		num, err := strconv.Atoi(strings.TrimPrefix(action, "open_issue:"))
		if err != nil || num <= 0 {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
		}
		return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "issue", Number: num})

	case strings.HasPrefix(action, "open_commit:"):
		sha := strings.TrimSpace(strings.TrimPrefix(action, "open_commit:"))
		if sha == "" {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_commit_sha", nil)}, nil
		}
		return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "commit", SHA: sha})

	case strings.HasPrefix(action, "quote_pr:"):
		num, _ := strconv.Atoi(strings.TrimPrefix(action, "quote_pr:"))
		repoSlug := p.extractActionRepoSlug(ctx, host, req)
		return &pluginv1.InvokeActionResponse{
			Ok: true,
			ComposeQuote: t(loc, "view.quote_pr", map[string]string{
				"repo":   repoSlug,
				"number": strconv.Itoa(num),
			}),
		}, nil

	case strings.HasPrefix(action, "quote_issue:"):
		num, _ := strconv.Atoi(strings.TrimPrefix(action, "quote_issue:"))
		repoSlug := p.extractActionRepoSlug(ctx, host, req)
		return &pluginv1.InvokeActionResponse{
			Ok: true,
			ComposeQuote: t(loc, "view.quote_issue", map[string]string{
				"repo":   repoSlug,
				"number": strconv.Itoa(num),
			}),
		}, nil

	case strings.HasPrefix(action, "quote_commit:"):
		sha := shortCommitSHA(strings.TrimPrefix(action, "quote_commit:"))
		repoSlug := p.extractActionRepoSlug(ctx, host, req)
		return &pluginv1.InvokeActionResponse{
			Ok: true,
			ComposeQuote: t(loc, "view.quote_commit", map[string]string{
				"repo": repoSlug,
				"sha":  sha,
			}),
		}, nil

	default:
		return &pluginv1.InvokeActionResponse{
			Ok:           false,
			ErrorMessage: t(loc, "view.err_unsupported_action", map[string]string{"action": action}),
		}, nil
	}
}

// ==============================
// 私有根列表（chromeMode: "edge"）构建辅助
// ==============================

func (p *Plugin) buildMainEdgeDocument(
	loc, viewID string,
	target resolvedRepo,
	filterState string,
	configured bool,
	accountMeta *pluginv1.PluginAuthAccountMeta,
	authSnap deviceAuthSnapshot,
	prs []ghPullRequest,
	prErr error,
	issues []ghIssue,
	issueErr error,
	commits []unifiedCommitItem,
	commitErr error,
) *pluginv1.ViewDocument {
	orderedPRs := prioritizeCurrentBranchPRs(prs, target.Branch, target.HeadSHA)
	defaultTab := "prs"
	if len(orderedPRs) == 0 && len(issues) > 0 {
		defaultTab = "issues"
	}

	var accountLogin string
	if accountMeta != nil {
		accountLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
	}

	state := map[string]any{
		"repo":           target.Slug(),
		"selectedRepo":   target.Slug(),
		"repoSource":     target.Source,
		"branch":         target.Branch,
		"tokenPresent":   configured,
		"accountLogin":   accountLogin,
		"root_tab":       defaultTab,
		"search_query":   "",
		"state_filter":   filterState,
		"auth_card_open": authSnap.Visible,
	}

	toolbarChildren := make([]*pluginv1.ViewNode, 0, 4)
	repoOptions := buildRepoSelectOptions(loc, target)
	if len(repoOptions) > 0 {
		toolbarChildren = append(toolbarChildren, &pluginv1.ViewNode{
			Id:       "gh-repo-select",
			Kind:     "select",
			StateKey: "selectedRepo",
			ActionId: "select_repo",
			PropsJson: mustJSON(map[string]any{
				"options":     repoOptions,
				"placeholder": t(loc, "view.repo_select_placeholder", nil),
				"variant":     "ghost",
				"compact":     true,
			}),
		})
	}
	if target.Source == "setting" && !isCandidateSlug(target.Candidates, target.Slug()) {
		toolbarChildren = append(toolbarChildren, &pluginv1.ViewNode{
			Id:       "gh-unbind-repo-btn",
			Kind:     "button",
			Label:    t(loc, "view.unbind_repo_btn", nil),
			ActionId: "unbind_repo",
			Tone:     "muted",
		})
	}
	toolbarChildren = append(toolbarChildren,
		buildToolbarAccountButton(loc, configured, accountLogin),
		&pluginv1.ViewNode{
			Id:        "gh-refresh-btn",
			Kind:      "button",
			Label:     t(loc, "view.refresh_btn", nil),
			ActionId:  "refresh",
			Tone:      "default",
			PropsJson: `{"icon":"refresh-cw","iconOnly":true}`,
		},
	)

	authCard := buildDeviceAuthCardNode(loc, authSnap, accountMeta, target.WebHost())
	if !authSnap.Visible {
		authCard.VisibleWhen = "state.auth_card_open == true"
	}

	rootSegmented := &pluginv1.ViewNode{
		Id:         "gh-root-tabs",
		Kind:       "segmented",
		StateKey:   "root_tab",
		ClientOnly: true,
		PropsJson: mustJSON(map[string]any{
			"options": []map[string]any{
				{"value": "prs", "label": t(loc, "view.tab_prs", nil), "count": countItemsMatchingFilter(orderedPRs, filterState, func(it ghPullRequest) string { return it.State })},
				{"value": "issues", "label": t(loc, "view.tab_issues", nil), "count": countItemsMatchingFilter(issues, filterState, func(it ghIssue) string { return it.State })},
				{"value": "commits", "label": t(loc, "view.tab_commits", nil), "count": len(commits)},
			},
		}),
	}

	filterBar := &pluginv1.ViewNode{
		Id:        "gh-filter-bar",
		Kind:      "stack",
		PropsJson: `{"direction":"col","compact":true}`,
		Children: []*pluginv1.ViewNode{
			{
				Id:         "gh-search-input",
				Kind:       "search",
				StateKey:   "search_query",
				ClientOnly: true,
				PropsJson: mustJSON(map[string]string{
					"placeholder": t(loc, "view.search_placeholder", nil),
				}),
			},
			{
				Id:          "gh-state-filter",
				Kind:        "segmented",
				StateKey:    "state_filter",
				ClientOnly:  true,
				VisibleWhen: "state.root_tab != 'commits'",
				PropsJson: mustJSON(map[string]any{
					"size": "xs",
					"options": []map[string]string{
						{"value": "open", "label": t(loc, "view.filter_open", nil)},
						{"value": "closed", "label": t(loc, "view.filter_closed", nil)},
						{"value": "all", "label": t(loc, "view.filter_all", nil)},
					},
				}),
			},
		},
	}

	children := []*pluginv1.ViewNode{
		{
			Id:       "gh-main-toolbar",
			Kind:     "toolbar",
			Children: toolbarChildren,
		},
		authCard,
		rootSegmented,
		filterBar,
		buildPRCompactListNode(loc, target, orderedPRs, prErr),
		buildIssueCompactListNode(loc, target, issues, issueErr),
		buildCommitCompactListNode(loc, target, commits, commitErr),
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev: p.computeMainDataRev(
			loc, viewID, target, filterState, configured, accountLogin, authSnap,
			orderedPRs, prErr, issues, issueErr, commits, commitErr,
		),
		StateJson: mustJSON(state),
		Root: &pluginv1.ViewNode{
			Id:       "gh-root",
			Kind:     "stack",
			Surface:  "base",
			Children: children,
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildUnboundEdgeDocument(
	loc, viewID, slot, ghHost string,
	configured bool,
	accountMeta *pluginv1.PluginAuthAccountMeta,
	authSnap deviceAuthSnapshot,
) *pluginv1.ViewDocument {
	var accountLogin string
	if accountMeta != nil {
		accountLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
	}
	authCard := buildDeviceAuthCardNode(loc, authSnap, accountMeta, ghHost)
	if !authSnap.Visible {
		authCard.VisibleWhen = "state.auth_card_open == true"
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeUnboundDataRev(loc, slot, viewID, configured, accountLogin, authSnap),
		StateJson: mustJSON(map[string]any{
			"tokenPresent":   configured,
			"accountLogin":   accountLogin,
			"slot":           slot,
			"auth_card_open": authSnap.Visible,
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-unbound-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:    "gh-unbound-toolbar",
					Kind:  "toolbar",
					Label: t(loc, "view.unbound_title", nil),
					Children: []*pluginv1.ViewNode{
						buildToolbarAccountButton(loc, configured, accountLogin),
						{
							Id:        "gh-refresh-btn",
							Kind:      "button",
							Label:     t(loc, "view.refresh_btn", nil),
							ActionId:  "refresh",
							PropsJson: `{"icon":"refresh-cw","iconOnly":true}`,
						},
					},
				},
				authCard,
				{
					Id:   "gh-empty-tip",
					Kind: "empty",
					Text: t(loc, "view.unbound_tip", nil),
					Tone: "muted",
				},
				{
					Id:        "gh-repo-input",
					Kind:      "input",
					Label:     t(loc, "view.default_repo_input_label", nil),
					StateKey:  "repoInput",
					PropsJson: mustJSON(map[string]string{"placeholder": t(loc, "view.repo_input_placeholder", nil)}),
				},
				{
					Id:       "gh-bind-btn",
					Kind:     "button",
					Label:    t(loc, "view.bind_repo_btn", nil),
					ActionId: "bind_repo",
					Tone:     "primary",
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func buildToolbarAccountButton(loc string, configured bool, accountLogin string) *pluginv1.ViewNode {
	if configured {
		label := t(loc, "view.account_connected", nil)
		if accountLogin != "" {
			label = "@" + accountLogin
		}
		return &pluginv1.ViewNode{
			Id:       "gh-account-btn",
			Kind:     "button",
			Label:    label,
			ActionId: "toggle_auth_card",
			Tone:     "default",
		}
	}
	return &pluginv1.ViewNode{
		Id:       "gh-connect-btn",
		Kind:     "button",
		Label:    t(loc, "view.connect_account_btn", nil),
		ActionId: "start_device_auth",
		Tone:     "primary",
	}
}

func buildPRCompactListNode(loc string, target resolvedRepo, prs []ghPullRequest, prErr error) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab != 'issues' && state.root_tab != 'commits'"
	if prErr != nil {
		return &pluginv1.ViewNode{
			Id:          "gh-pr-error",
			Kind:        "text",
			Text:        prErr.Error(),
			Tone:        "destructive",
			VisibleWhen: visibleExpr,
		}
	}
	slug := target.Slug()
	items := make([]map[string]any, 0, len(prs))
	for _, pr := range prs {
		openViewID := formatPRViewID(slug, pr.Number)
		canonical := firstNonEmpty(pr.HTMLURL, fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, pr.Number))
		isCurBranch := isCurrentBranchPR(pr, target.Branch, target.HeadSHA)
		group := ""
		if isCurBranch {
			group = t(loc, "view.group_current_branch", nil)
		}
		branchFlow := ""
		if pr.Head.Ref != "" && pr.Base.Ref != "" {
			branchFlow = fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref)
		}
		subParts := []string{fmt.Sprintf("#%d", pr.Number)}
		if branchFlow != "" {
			subParts = append(subParts, branchFlow)
		}
		if pr.User.Login != "" {
			subParts = append(subParts, "@"+pr.User.Login)
		}
		if dt := shortISODate(pr.UpdatedAt); dt != "" {
			subParts = append(subParts, dt)
		}
		rawState := "open"
		if strings.EqualFold(pr.State, "closed") || pr.Merged || pr.MergedAt != "" {
			rawState = "closed"
		}
		items = append(items, map[string]any{
			"id":            openViewID,
			"kind":          "pr",
			"repo":          slug,
			"group":         group,
			"icon":          prSemanticIcon(&pr),
			"tone":          prStateTone(&pr),
			"state":         rawState,
			"title":         pr.Title,
			"number":        pr.Number,
			"author":        pr.User.Login,
			"branch":        pr.Head.Ref,
			"head":          pr.Head.Ref,
			"base":          pr.Base.Ref,
			"subtitle":      strings.Join(subParts, " · "),
			"badge":         prLocalizedStateLabel(loc, &pr),
			"additions":     pr.Additions,
			"deletions":     pr.Deletions,
			"currentBranch": isCurBranch,
			"optimisticSheet": map[string]any{
				"viewId":       openViewID,
				"title":        fmt.Sprintf("#%d %s", pr.Number, pr.Title),
				"subtitle":     branchFlow,
				"skeletonKind": "code_review",
			},
			"pluginEntity": map[string]any{
				"pluginId":     PluginID,
				"canonicalUrl": canonical,
				"targetKey":    fmt.Sprintf("pr:%s#%d", slug, pr.Number),
				"ruleId":       "verdor-github-pr",
				"openViewId":   openViewID,
			},
		})
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-pr-list",
		Kind:                "compact_list",
		ActionId:            "open_item",
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"pr-{{repo}}#{{number}}","titleTemplate":"#{{number}} {{title}}","subtitleTemplate":"{{head}} → {{base}}","skeletonKind":"code_review"}`,
		PropsJson: mustJSON(map[string]any{
			"row_key":            "id",
			"filterStateKey":     "search_query",
			"secondaryFilterKey": "state_filter",
			"localFilterFields":  []string{"title", "subtitle", "number", "author", "branch"},
			"emptyText":          t(loc, "view.pr_empty_compact", nil),
			"items":              items,
		}),
	}
}

func buildIssueCompactListNode(loc string, target resolvedRepo, issues []ghIssue, issueErr error) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab == 'issues'"
	if issueErr != nil {
		return &pluginv1.ViewNode{
			Id:          "gh-issue-error",
			Kind:        "text",
			Text:        issueErr.Error(),
			Tone:        "destructive",
			VisibleWhen: visibleExpr,
		}
	}
	slug := target.Slug()
	items := make([]map[string]any, 0, len(issues))
	for _, it := range issues {
		openViewID := formatIssueViewID(slug, it.Number)
		canonical := firstNonEmpty(it.HTMLURL, fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, it.Number))
		isClosed := strings.EqualFold(it.State, "closed")
		icon := "issue-open"
		tone := "amber"
		badge := t(loc, "view.state_open", nil)
		rawState := "open"
		if isClosed {
			icon = "issue-closed"
			tone = "muted"
			badge = t(loc, "view.state_closed", nil)
			rawState = "closed"
		}
		subParts := []string{fmt.Sprintf("#%d", it.Number)}
		if it.User.Login != "" {
			subParts = append(subParts, "@"+it.User.Login)
		}
		if it.Comments > 0 {
			subParts = append(subParts, t(loc, "view.issue_comments_short", map[string]string{"count": strconv.Itoa(it.Comments)}))
		}
		if dt := shortISODate(it.UpdatedAt); dt != "" {
			subParts = append(subParts, dt)
		}
		items = append(items, map[string]any{
			"id":            openViewID,
			"kind":          "issue",
			"repo":          slug,
			"group":         "",
			"icon":          icon,
			"tone":          tone,
			"state":         rawState,
			"title":         it.Title,
			"number":        it.Number,
			"author":        it.User.Login,
			"branch":        "",
			"subtitle":      strings.Join(subParts, " · "),
			"badge":         badge,
			"additions":     0,
			"deletions":     0,
			"currentBranch": false,
			"optimisticSheet": map[string]any{
				"viewId":       openViewID,
				"title":        fmt.Sprintf("#%d %s", it.Number, it.Title),
				"subtitle":     slug + " · Issue",
				"skeletonKind": "document",
			},
			"pluginEntity": map[string]any{
				"pluginId":     PluginID,
				"canonicalUrl": canonical,
				"targetKey":    fmt.Sprintf("issue:%s#%d", slug, it.Number),
				"ruleId":       "verdor-github-issue",
				"openViewId":   openViewID,
			},
		})
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-issue-list",
		Kind:                "compact_list",
		ActionId:            "open_item",
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"issue-{{repo}}#{{number}}","titleTemplate":"#{{number}} {{title}}","subtitleTemplate":"{{repo}} · Issue","skeletonKind":"document"}`,
		PropsJson: mustJSON(map[string]any{
			"row_key":            "id",
			"filterStateKey":     "search_query",
			"secondaryFilterKey": "state_filter",
			"localFilterFields":  []string{"title", "subtitle", "number", "author", "branch"},
			"emptyText":          t(loc, "view.issue_empty_compact", nil),
			"items":              items,
		}),
	}
}

func buildCommitCompactListNode(loc string, target resolvedRepo, commits []unifiedCommitItem, commitErr error) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab == 'commits'"
	if commitErr != nil && len(commits) == 0 {
		return &pluginv1.ViewNode{
			Id:          "gh-commit-error",
			Kind:        "text",
			Text:        commitErr.Error(),
			Tone:        "destructive",
			VisibleWhen: visibleExpr,
		}
	}
	slug := target.Slug()
	items := make([]map[string]any, 0, len(commits))
	for _, c := range commits {
		openViewID := formatCommitViewID(slug, c.Hash)
		canonical := c.URL
		if canonical == "" && slug != "" {
			canonical = fmt.Sprintf("https://%s/%s/commit/%s", target.WebHost(), slug, c.Hash)
		}
		badge := ""
		tone := "default"
		if c.IsHead {
			badge = "HEAD"
			tone = "primary"
		} else if c.Unpushed {
			badge = t(loc, "view.badge_unpushed", nil)
			tone = "amber"
		}
		subParts := []string{"@" + c.ShortHash}
		if c.AuthorName != "" {
			subParts = append(subParts, c.AuthorName)
		}
		if c.Date != "" {
			subParts = append(subParts, c.Date)
		}
		targetKey := fmt.Sprintf("commit:%s", c.ShortHash)
		if slug != "" {
			targetKey = fmt.Sprintf("commit:%s@%s", slug, c.ShortHash)
		}
		items = append(items, map[string]any{
			"id":            openViewID,
			"kind":          "commit",
			"repo":          slug,
			"sha":           c.Hash,
			"shortSha":      c.ShortHash,
			"group":         "",
			"icon":          "commit",
			"tone":          tone,
			"title":         c.Subject,
			"number":        c.ShortHash,
			"author":        c.AuthorName,
			"branch":        target.Branch,
			"subtitle":      strings.Join(subParts, " · "),
			"badge":         badge,
			"additions":     c.Additions,
			"deletions":     c.Deletions,
			"currentBranch": c.IsHead,
			"optimisticSheet": map[string]any{
				"viewId":       openViewID,
				"title":        fmt.Sprintf("@%s %s", c.ShortHash, c.Subject),
				"subtitle":     fmt.Sprintf("%s · %s", firstNonEmpty(slug, target.MountAlias), c.AuthorName),
				"skeletonKind": "code_review",
			},
			"pluginEntity": map[string]any{
				"pluginId":     PluginID,
				"canonicalUrl": canonical,
				"targetKey":    targetKey,
				"ruleId":       "verdor-github-commit",
				"openViewId":   openViewID,
			},
		})
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-commit-list",
		Kind:                "compact_list",
		ActionId:            "open_item",
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"commit-{{repo}}@{{sha}}","titleTemplate":"@{{shortSha}} {{title}}","subtitleTemplate":"{{repo}} · {{author}}","skeletonKind":"code_review"}`,
		PropsJson: mustJSON(map[string]any{
			"row_key":           "id",
			"filterStateKey":    "search_query",
			"localFilterFields": []string{"title", "subtitle", "number", "author", "branch"},
			"emptyText":         t(loc, "view.commit_empty_compact", nil),
			"items":             items,
		}),
	}
}

// ==============================
// 私有严格两栏详情 Sheet 与 :rail 语境导航轨构建
// ==============================

type detailViewRoute struct {
	Kind   string // "pr" | "issue" | "commit"
	Owner  string
	Repo   string
	Number int
	SHA    string
	IsRail bool
}

func parseDetailViewRoute(rawViewID string) (detailViewRoute, bool) {
	s := strings.TrimSpace(rawViewID)
	isRail := false
	if strings.HasSuffix(s, ":rail") {
		isRail = true
		s = strings.TrimSuffix(s, ":rail")
	}

	switch {
	case strings.HasPrefix(s, "pr-"):
		rest := strings.TrimPrefix(s, "pr-")
		if hashIdx := strings.IndexByte(rest, '#'); hashIdx > 0 {
			o, r, ok := splitRepoSlug(rest[:hashIdx])
			num, err := strconv.Atoi(rest[hashIdx+1:])
			if ok && err == nil && num > 0 {
				return detailViewRoute{Kind: "pr", Owner: o, Repo: r, Number: num, IsRail: isRail}, true
			}
		} else if num, err := strconv.Atoi(rest); err == nil && num > 0 {
			return detailViewRoute{Kind: "pr", Number: num, IsRail: isRail}, true
		}

	case strings.HasPrefix(s, "issue-"):
		rest := strings.TrimPrefix(s, "issue-")
		if hashIdx := strings.IndexByte(rest, '#'); hashIdx > 0 {
			o, r, ok := splitRepoSlug(rest[:hashIdx])
			num, err := strconv.Atoi(rest[hashIdx+1:])
			if ok && err == nil && num > 0 {
				return detailViewRoute{Kind: "issue", Owner: o, Repo: r, Number: num, IsRail: isRail}, true
			}
		} else if num, err := strconv.Atoi(rest); err == nil && num > 0 {
			return detailViewRoute{Kind: "issue", Number: num, IsRail: isRail}, true
		}

	case strings.HasPrefix(s, "commit-"):
		rest := strings.TrimPrefix(s, "commit-")
		if atIdx := strings.IndexByte(rest, '@'); atIdx > 0 {
			o, r, ok := splitRepoSlug(rest[:atIdx])
			sha := strings.TrimSpace(rest[atIdx+1:])
			if ok && sha != "" {
				return detailViewRoute{Kind: "commit", Owner: o, Repo: r, SHA: sha, IsRail: isRail}, true
			}
		} else if rest != "" {
			return detailViewRoute{Kind: "commit", SHA: rest, IsRail: isRail}, true
		}
	}
	return detailViewRoute{}, false
}

func (p *Plugin) buildDetailRouteDocument(ctx context.Context, host *pluginsdk.HostClient, loc, requestedViewID string, route detailViewRoute) (*pluginv1.ViewDocument, error) {
	defaultTarget, _ := p.resolveTargetRepo(ctx, host, "", "", "")

	switch route.Kind {
	case "pr":
		target, err := p.resolveTargetRepo(ctx, host, route.Owner, route.Repo, "")
		if err != nil {
			return nil, err
		}
		isCrossRepo := defaultTarget.Slug() != "" && !strings.EqualFold(defaultTarget.Slug(), target.Slug())
		bundle, err := p.fetchPullRequestBundle(ctx, host, target.Owner, target.Repo, route.Number)
		if err != nil {
			return nil, err
		}
		if route.IsRail {
			return p.buildPRRailDocument(loc, requestedViewID, target, bundle, isCrossRepo), nil
		}
		return p.buildPRSheetDocument(loc, requestedViewID, target, bundle, isCrossRepo), nil

	case "issue":
		target, err := p.resolveTargetRepo(ctx, host, route.Owner, route.Repo, "")
		if err != nil {
			return nil, err
		}
		issue, err := p.fetchIssue(ctx, host, target.Owner, target.Repo, route.Number)
		if err != nil {
			return nil, err
		}
		if route.IsRail {
			return p.buildIssueRailDocument(loc, requestedViewID, target, issue), nil
		}
		comments, _ := p.fetchIssueComments(ctx, host, target.Owner, target.Repo, route.Number, 30)
		return p.buildIssueSheetDocument(loc, requestedViewID, target, issue, comments), nil

	case "commit":
		target, err := p.resolveTargetRepoOrLocalMount(ctx, host, route.Owner, route.Repo, "")
		if err != nil {
			return nil, err
		}
		isCrossRepo := defaultTarget.Slug() != "" && target.Slug() != "" && !strings.EqualFold(defaultTarget.Slug(), target.Slug())
		meta, files, _, err := p.resolveCommitChanges(ctx, host, target, route.SHA)
		if err != nil {
			return nil, err
		}
		if route.IsRail {
			return p.buildCommitRailDocument(loc, requestedViewID, target, route.SHA, meta, files, isCrossRepo), nil
		}
		return p.buildCommitSheetDocument(loc, requestedViewID, target, route.SHA, meta, files, isCrossRepo), nil

	default:
		return nil, errors.New(t(loc, "view.err_unknown_item", nil))
	}
}

func (p *Plugin) buildPRRailDocument(loc, viewID string, target resolvedRepo, bundle *ghPullRequestBundle, isCrossRepo bool) *pluginv1.ViewDocument {
	pr := bundle.PR
	slug := target.Slug()
	filesDataKey := fmt.Sprintf("pr:%d:files", pr.Number)
	checksDataKey := fmt.Sprintf("pr:%d:checks", pr.Number)

	fileTreeProps := map[string]any{
		"repo":   slug,
		"number": pr.Number,
	}
	checkListProps := map[string]any{
		"repo":   slug,
		"number": pr.Number,
		"checks": bundle.Checks,
	}
	if isCrossRepo {
		dataParams := map[string]string{"repo": slug}
		fileTreeProps["dataParams"] = dataParams
		checkListProps["dataParams"] = dataParams
	}

	kvItems := []map[string]string{
		{"key": t(loc, "view.meta_state", nil), "value": prLocalizedStateLabel(loc, pr)},
		{"key": t(loc, "view.meta_branch", nil), "value": fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref)},
		{"key": t(loc, "view.meta_author", nil), "value": "@" + pr.User.Login},
		{"key": t(loc, "view.meta_review", nil), "value": formatReviewDecision(loc, pr.ReviewDecision)},
		{"key": t(loc, "view.meta_changes", nil), "value": fmt.Sprintf("+%d / -%d", pr.Additions, pr.Deletions)},
	}
	if lbs := extractLabelNames(pr.Labels, 5); len(lbs) > 0 {
		kvItems = append(kvItems, map[string]string{
			"key":   t(loc, "view.meta_labels", nil),
			"value": strings.Join(lbs, ", "),
		})
	}

	metaActions := []*pluginv1.ViewNode{
		{
			Id:       "gh-pr-rail-quote",
			Kind:     "button",
			Label:    t(loc, "view.quote_to_chat_btn", nil),
			ActionId: fmt.Sprintf("quote_pr:%d", pr.Number),
			Tone:     "primary",
		},
	}
	prWebURL := firstNonEmpty(pr.HTMLURL, fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, pr.Number))
	if strings.HasPrefix(prWebURL, "https://") || strings.HasPrefix(prWebURL, "http://") {
		metaActions = append(metaActions, &pluginv1.ViewNode{
			Id:                "gh-pr-rail-open-web",
			Kind:              "button",
			Label:             t(loc, "view.open_in_github_btn", nil),
			ActionId:          "open_pr_web",
			ActionKind:        "open_link",
			ActionPayloadJson: mustJSON(map[string]string{"url": prWebURL}),
			Tone:              "default",
		})
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.bumpDataRev(),
		StateJson: mustJSON(map[string]any{
			"repo":       slug,
			"number":     pr.Number,
			"detail_tab": "changes",
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-pr-rail-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:   "gh-pr-rail-toolbar",
					Kind: "toolbar",
					Children: []*pluginv1.ViewNode{
						{
							Id:         "gh-pr-back-btn",
							Kind:       "button",
							Label:      t(loc, "view.back_to_list", nil),
							ActionId:   "close_sheet",
							ActionKind: "close_sheet",
							Tone:       "default",
						},
						{
							Id:   "gh-pr-rail-badge",
							Kind: "badge",
							Text: fmt.Sprintf("#%d · %s", pr.Number, prLocalizedStateLabel(loc, pr)),
							Tone: prStateTone(pr),
						},
					},
				},
				{
					Id:         "gh-pr-detail-tabs",
					Kind:       "segmented",
					StateKey:   "detail_tab",
					ClientOnly: true,
					PropsJson: mustJSON(map[string]any{
						"options": []map[string]string{
							{"value": "changes", "label": t(loc, "view.detail_tab_changes", nil)},
							{"value": "commits", "label": t(loc, "view.detail_tab_commits", nil)},
							{"value": "comments", "label": t(loc, "view.detail_tab_comments", nil)},
							{"value": "checks", "label": t(loc, "view.detail_tab_checks", nil)},
						},
					}),
				},
				{
					Id:           "gh-pr-file-tree",
					Kind:         "file_tree",
					DataKey:      filesDataKey,
					StateKey:     "active_file",
					ClientOnly:   true,
					LinkTargetId: "pr-diff-viewer",
					VisibleWhen:  changesTabVisibleExpr,
					PropsJson:    mustJSON(fileTreeProps),
				},
				{
					Id:          "gh-pr-commits-rail-info",
					Kind:        "stack",
					VisibleWhen: "state.detail_tab == 'commits'",
					Children: []*pluginv1.ViewNode{
						{
							Id:    "gh-pr-commits-rail-title",
							Kind:  "text",
							Label: t(loc, "view.commits_rail_title", nil),
							Text: t(loc, "view.commits_rail_hint", map[string]string{
								"head": pr.Head.Ref,
								"base": pr.Base.Ref,
							}),
							Tone: "muted",
						},
						{
							Id:   "gh-pr-commits-rail-stats",
							Kind: "kv",
							PropsJson: mustJSON(map[string]any{
								"items": []map[string]string{
									{"key": t(loc, "view.meta_branch", nil), "value": fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref)},
									{"key": t(loc, "view.meta_changes", nil), "value": fmt.Sprintf("+%d / -%d", pr.Additions, pr.Deletions)},
								},
							}),
						},
					},
				},
				{
					Id:          "gh-pr-comments-rail-meta",
					Kind:        "stack",
					VisibleWhen: "state.detail_tab == 'comments'",
					Children: []*pluginv1.ViewNode{
						{
							Id:        "gh-pr-meta-kv",
							Kind:      "kv",
							PropsJson: mustJSON(map[string]any{"items": kvItems}),
						},
						{
							Id:        "gh-pr-meta-actions",
							Kind:      "stack",
							PropsJson: `{"direction":"row"}`,
							Children:  metaActions,
						},
					},
				},
				{
					Id:          "gh-pr-rail-checks",
					Kind:        "check_list",
					DataKey:     checksDataKey,
					StateKey:    "active_check",
					ClientOnly:  true,
					VisibleWhen: "state.detail_tab == 'checks'",
					PropsJson:   mustJSON(checkListProps),
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildPRSheetDocument(loc, viewID string, target resolvedRepo, bundle *ghPullRequestBundle, isCrossRepo bool) *pluginv1.ViewDocument {
	pr := bundle.PR
	slug := target.Slug()
	filesDataKey := fmt.Sprintf("pr:%d:files", pr.Number)
	commitsDataKey := fmt.Sprintf("pr:%d:commits", pr.Number)
	checksDataKey := fmt.Sprintf("pr:%d:checks", pr.Number)

	diffProps := map[string]any{
		"mountId":              target.MountID,
		"allowReview":          true,
		"allowInlineComment":   true,
		"reviewActionId":       "submit_pr_review_comments",
		"reviewSubmitActionId": "submit_pr_review_comments",
		"targetNumber":         pr.Number,
		"repo":                 slug,
	}
	gitGraphProps := map[string]any{
		"mode":             "mirrored",
		"drillActionId":    "drill_commit",
		"openViewIdPrefix": fmt.Sprintf("commit-%s@", slug),
	}
	checksDetailProps := map[string]any{
		"repo":   slug,
		"number": pr.Number,
		"checks": bundle.Checks,
	}
	if isCrossRepo {
		dataParams := map[string]string{"repo": slug}
		diffProps["dataParams"] = dataParams
		gitGraphProps["dataParams"] = dataParams
		checksDetailProps["dataParams"] = dataParams
	}

	threadComments := make([]map[string]any, 0, len(bundle.IssueComments))
	for _, c := range bundle.IssueComments {
		threadComments = append(threadComments, map[string]any{
			"id":        strconv.FormatInt(c.ID, 10),
			"author":    c.User.Login,
			"createdAt": shortISODate(c.CreatedAt),
			"body":      c.Body,
			"url":       c.HTMLURL,
		})
	}
	bodyMD := strings.TrimSpace(pr.Body)
	if bodyMD == "" {
		bodyMD = t(loc, "view.pr_body_empty", nil)
	}

	cs := summarizeCheckRuns(bundle.Checks, loc)
	checkActions := []*pluginv1.ViewNode{
		{
			Id:         "gh-pr-quote-checks",
			Kind:       "button",
			Label:      t(loc, "view.copy_checks_btn", nil),
			ActionId:   "quote_checks",
			ActionKind: "compose_quote",
			ActionPayloadJson: mustJSON(map[string]string{
				"text": t(loc, "view.quote_checks", map[string]string{
					"repo":    slug,
					"number":  strconv.Itoa(pr.Number),
					"summary": cs.Text,
				}),
			}),
			Tone: "default",
		},
	}
	if pr.HTMLURL != "" {
		checkActions = append(checkActions, &pluginv1.ViewNode{
			Id:                "gh-pr-checks-open-web",
			Kind:              "button",
			Label:             t(loc, "view.open_in_github_btn", nil),
			ActionId:          "open_pr_checks_web",
			ActionKind:        "open_link",
			ActionPayloadJson: mustJSON(map[string]string{"url": pr.HTMLURL + "/checks"}),
			Tone:              "default",
		})
	}

	canonicalViewID := firstNonEmpty(viewID, formatPRViewID(slug, pr.Number))
	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.bumpDataRev(),
		Title:        fmt.Sprintf("#%d %s", pr.Number, pr.Title),
		Subtitle:     fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref),
		StateJson: mustJSON(map[string]any{
			"repo":           slug,
			"number":         pr.Number,
			"selectedItemId": canonicalViewID,
			"detail_tab":     "changes",
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-pr-sheet-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:          "pr-diff-viewer",
					Kind:        "diff_viewer",
					DataKey:     filesDataKey,
					StateKey:    "active_file",
					VisibleWhen: changesTabVisibleExpr,
					PropsJson:   mustJSON(diffProps),
				},
				{
					Id:          "pr-commits-graph",
					Kind:        "git_graph",
					DataKey:     commitsDataKey,
					StateKey:    "selected_commit",
					VisibleWhen: "state.detail_tab == 'commits'",
					PropsJson:   mustJSON(gitGraphProps),
				},
				{
					Id:          "pr-comment-thread",
					Kind:        "comment_thread",
					VisibleWhen: "state.detail_tab == 'comments'",
					PropsJson: mustJSON(map[string]any{
						"bodyTitle":        fmt.Sprintf("#%d %s", pr.Number, pr.Title),
						"bodyAuthor":       pr.User.Login,
						"bodyCreatedAt":    shortISODate(pr.UpdatedAt),
						"bodyMarkdown":     bodyMD,
						"comments":         threadComments,
						"replyPlaceholder": t(loc, "view.reply_placeholder", nil),
						"replySubmitLabel": t(loc, "view.reply_submit_btn", nil),
						"replyActionId":    "reply_issue_or_pr",
						"replyPayload": map[string]any{
							"repo":   slug,
							"kind":   "pr",
							"number": pr.Number,
						},
					}),
				},
				{
					Id:          "pr-checks-canvas",
					Kind:        "stack",
					VisibleWhen: "state.detail_tab == 'checks'",
					Children: []*pluginv1.ViewNode{
						{
							Id:       "gh-pr-checks-toolbar",
							Kind:     "toolbar",
							Label:    t(loc, "view.ci_prefix", map[string]string{"summary": cs.Text}),
							Children: checkActions,
						},
						{
							Id:        "gh-pr-checks-detail-list",
							Kind:      "check_list",
							DataKey:   checksDataKey,
							StateKey:  "active_check",
							PropsJson: mustJSON(checksDetailProps),
						},
					},
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildCommitRailDocument(
	loc, viewID string,
	target resolvedRepo,
	requestedSHA string,
	meta unifiedCommitItem,
	files []sliceFileChangeItem,
	isCrossRepo bool,
) *pluginv1.ViewDocument {
	shaKey := firstNonEmpty(strings.TrimSpace(requestedSHA), meta.Hash)
	dataKey := fmt.Sprintf("commit:%s:files", shaKey)
	treeProps := map[string]any{
		"repo":  target.Slug(),
		"sha":   meta.Hash,
		"files": files,
	}
	if isCrossRepo {
		treeProps["dataParams"] = map[string]string{"repo": target.Slug()}
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: commitViewStaleMs,
		DataRev:      p.bumpDataRev(),
		StateJson: mustJSON(map[string]any{
			"repo": target.Slug(),
			"sha":  meta.Hash,
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-commit-rail-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:   "gh-commit-rail-toolbar",
					Kind: "toolbar",
					Children: []*pluginv1.ViewNode{
						{
							Id:         "gh-commit-back-btn",
							Kind:       "button",
							Label:      t(loc, "view.back_to_list", nil),
							ActionId:   "close_sheet",
							ActionKind: "close_sheet",
							Tone:       "default",
						},
						{
							Id:   "gh-commit-sha-badge",
							Kind: "badge",
							Text: "@" + meta.ShortHash,
							Tone: "default",
						},
					},
				},
				{
					Id:           "gh-commit-file-tree",
					Kind:         "file_tree",
					DataKey:      dataKey,
					StateKey:     "active_file",
					ClientOnly:   true,
					LinkTargetId: "commit-diff-viewer",
					PropsJson:    mustJSON(treeProps),
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildCommitSheetDocument(
	loc, viewID string,
	target resolvedRepo,
	requestedSHA string,
	meta unifiedCommitItem,
	files []sliceFileChangeItem,
	isCrossRepo bool,
) *pluginv1.ViewDocument {
	shaKey := firstNonEmpty(strings.TrimSpace(requestedSHA), meta.Hash)
	dataKey := fmt.Sprintf("commit:%s:files", shaKey)
	diffProps := map[string]any{
		"mountId":            target.MountID,
		"allowReview":        false,
		"allowInlineComment": false,
		"repo":               target.Slug(),
		"files":              files,
	}
	if isCrossRepo {
		diffProps["dataParams"] = map[string]string{"repo": target.Slug()}
	}

	canonicalViewID := firstNonEmpty(viewID, formatCommitViewID(target.Slug(), meta.Hash))
	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: commitViewStaleMs,
		DataRev:      p.bumpDataRev(),
		Title:        fmt.Sprintf("@%s %s", meta.ShortHash, meta.Subject),
		Subtitle:     fmt.Sprintf("%s · %s", firstNonEmpty(target.Slug(), target.MountAlias), meta.AuthorName),
		StateJson: mustJSON(map[string]any{
			"repo":           target.Slug(),
			"sha":            meta.Hash,
			"selectedItemId": canonicalViewID,
		}),
		Root: &pluginv1.ViewNode{
			Id:        "commit-diff-viewer",
			Kind:      "diff_viewer",
			DataKey:   dataKey,
			StateKey:  "active_file",
			PropsJson: mustJSON(diffProps),
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildIssueRailDocument(loc, viewID string, target resolvedRepo, issue *ghIssue) *pluginv1.ViewDocument {
	slug := target.Slug()
	isClosed := strings.EqualFold(issue.State, "closed")
	stateText := t(loc, "view.state_open", nil)
	stateTone := "amber"
	if isClosed {
		stateText = t(loc, "view.state_closed", nil)
		stateTone = "muted"
	}

	kvItems := []map[string]string{
		{"key": t(loc, "view.meta_state", nil), "value": stateText},
		{"key": t(loc, "view.meta_author", nil), "value": "@" + issue.User.Login},
	}
	if lbs := extractLabelNames(issue.Labels, 5); len(lbs) > 0 {
		kvItems = append(kvItems, map[string]string{
			"key":   t(loc, "view.meta_labels", nil),
			"value": strings.Join(lbs, ", "),
		})
	}

	actions := []*pluginv1.ViewNode{
		{
			Id:       "gh-issue-rail-quote",
			Kind:     "button",
			Label:    t(loc, "view.quote_to_chat_btn", nil),
			ActionId: fmt.Sprintf("quote_issue:%d", issue.Number),
			Tone:     "primary",
		},
	}
	webURL := firstNonEmpty(issue.HTMLURL, fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, issue.Number))
	if strings.HasPrefix(webURL, "https://") || strings.HasPrefix(webURL, "http://") {
		actions = append(actions, &pluginv1.ViewNode{
			Id:                "gh-issue-rail-open-web",
			Kind:              "button",
			Label:             t(loc, "view.open_in_github_btn", nil),
			ActionId:          "open_issue_web",
			ActionKind:        "open_link",
			ActionPayloadJson: mustJSON(map[string]string{"url": webURL}),
			Tone:              "default",
		})
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.bumpDataRev(),
		StateJson: mustJSON(map[string]any{
			"repo":   slug,
			"number": issue.Number,
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-issue-rail-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:   "gh-issue-rail-toolbar",
					Kind: "toolbar",
					Children: []*pluginv1.ViewNode{
						{
							Id:         "gh-issue-back-btn",
							Kind:       "button",
							Label:      t(loc, "view.back_to_list", nil),
							ActionId:   "close_sheet",
							ActionKind: "close_sheet",
							Tone:       "default",
						},
						{
							Id:   "gh-issue-rail-badge",
							Kind: "badge",
							Text: fmt.Sprintf("#%d · %s", issue.Number, stateText),
							Tone: stateTone,
						},
					},
				},
				{
					Id:        "gh-issue-meta-kv",
					Kind:      "kv",
					PropsJson: mustJSON(map[string]any{"items": kvItems}),
				},
				{
					Id:        "gh-issue-meta-actions",
					Kind:      "stack",
					PropsJson: `{"direction":"row"}`,
					Children:  actions,
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildIssueSheetDocument(loc, viewID string, target resolvedRepo, issue *ghIssue, comments []ghIssueComment) *pluginv1.ViewDocument {
	slug := target.Slug()
	threadComments := make([]map[string]any, 0, len(comments))
	for _, c := range comments {
		threadComments = append(threadComments, map[string]any{
			"id":        strconv.FormatInt(c.ID, 10),
			"author":    c.User.Login,
			"createdAt": shortISODate(c.CreatedAt),
			"body":      c.Body,
			"url":       c.HTMLURL,
		})
	}
	bodyMD := strings.TrimSpace(issue.Body)
	if bodyMD == "" {
		bodyMD = t(loc, "view.issue_body_empty", nil)
	}
	canonicalViewID := firstNonEmpty(viewID, formatIssueViewID(slug, issue.Number))

	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.bumpDataRev(),
		Title:        fmt.Sprintf("#%d %s", issue.Number, issue.Title),
		Subtitle:     slug + " · Issue",
		StateJson: mustJSON(map[string]any{
			"repo":           slug,
			"number":         issue.Number,
			"selectedItemId": canonicalViewID,
		}),
		Root: &pluginv1.ViewNode{
			Id:   "issue-comment-thread",
			Kind: "comment_thread",
			PropsJson: mustJSON(map[string]any{
				"bodyTitle":        fmt.Sprintf("#%d %s", issue.Number, issue.Title),
				"bodyAuthor":       issue.User.Login,
				"bodyCreatedAt":    shortISODate(issue.UpdatedAt),
				"bodyMarkdown":     bodyMD,
				"comments":         threadComments,
				"replyPlaceholder": t(loc, "view.reply_placeholder", nil),
				"replySubmitLabel": t(loc, "view.reply_submit_btn", nil),
				"replyActionId":    "reply_issue_or_pr",
				"replyPayload": map[string]any{
					"repo":   slug,
					"kind":   "issue",
					"number": issue.Number,
				},
			}),
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

// ==============================
// 私有动作处理器（下钻提交、评论回复、批量审阅批注、打开详情与跨面板跳转）
// ==============================

func (p *Plugin) handleDrillCommitAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	sha := extractStringField(req.GetPayloadJson(), "hash", "sha", "commitSha", "selected_commit", "id")
	if sha == "" {
		sha = extractStringField(req.GetStateJson(), "selected_commit", "sha")
	}
	if sha == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_commit_sha", nil)}, nil
	}
	repoSlug := p.extractActionRepoSlug(ctx, host, req)
	owner, repo, _ := splitRepoSlug(repoSlug)
	return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{
		Kind:  "commit",
		Owner: owner,
		Repo:  repo,
		SHA:   sha,
	})
}

func (p *Plugin) handleReplyIssueOrPRAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	body := extractStringField(req.GetPayloadJson(), "body", "text", "comment", "value")
	if body == "" {
		body = extractStringField(req.GetStateJson(), "replyBody", "commentBody")
	}
	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 || strings.TrimSpace(body) == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "tools.err_invalid_comment", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	var created struct {
		ID      int64  `json:"id"`
		HTMLURL string `json:"html_url"`
	}
	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d/comments", num), nil)
	if err := p.githubPostPath(ctx, host, apiPath, map[string]string{"body": body}, &created); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	p.invalidateHTTPCache()
	p.bumpDataRev()
	toast := t(loc, "view.toast_replied", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	})
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	if host != nil {
		_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
			ViewId:       viewID,
			RefreshView:  true,
			ToastMessage: toast,
			ToastLevel:   "info",
		})
	}
	p.trackCommentedIssueOrPR(ctx, host, req.GetSessionId(), target, num, created.HTMLURL)

	var updatedDoc *pluginv1.ViewDocument
	if route, ok := parseDetailViewRoute(viewID); ok {
		updatedDoc, _ = p.buildDetailRouteDocument(ctx, host, loc, viewID, route)
	}
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		UpdatedDocument: updatedDoc,
		ResultJson:      mustJSON(map[string]any{"commentId": created.ID, "url": created.HTMLURL}),
	}, nil
}

func (p *Plugin) handleSubmitPRReviewCommentsAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		Comments []struct {
			Path string `json:"path"`
			Line int    `json:"line"`
			Side string `json:"side"`
			Body string `json:"body"`
		} `json:"comments"`
		Path string `json:"path"`
		Line int    `json:"line"`
		Body string `json:"body"`
	}
	_ = json.Unmarshal([]byte(req.GetPayloadJson()), &in)
	if len(in.Comments) == 0 && strings.TrimSpace(in.Path) != "" && strings.TrimSpace(in.Body) != "" {
		in.Comments = append(in.Comments, struct {
			Path string `json:"path"`
			Line int    `json:"line"`
			Side string `json:"side"`
			Body string `json:"body"`
		}{Path: in.Path, Line: max(in.Line, 1), Body: in.Body})
	}

	reviewComments := make([]map[string]any, 0, len(in.Comments))
	for _, c := range in.Comments {
		fp := strings.TrimSpace(c.Path)
		bd := strings.TrimSpace(c.Body)
		if fp == "" || bd == "" {
			continue
		}
		side := strings.ToUpper(strings.TrimSpace(c.Side))
		if side != "LEFT" {
			side = "RIGHT"
		}
		reviewComments = append(reviewComments, map[string]any{
			"path": fp,
			"line": max(c.Line, 1),
			"side": side,
			"body": bd,
		})
	}
	if len(reviewComments) == 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_empty_review_comments", nil)}, nil
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	payload := map[string]any{
		"event":    "COMMENT",
		"comments": reviewComments,
	}
	if pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num); pErr == nil && pr != nil && pr.Head.SHA != "" {
		payload["commit_id"] = pr.Head.SHA
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/reviews", num), nil)
	if err := p.githubPostPath(ctx, host, apiPath, payload, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	p.invalidateHTTPCache()
	p.bumpDataRev()
	toast := t(loc, "view.toast_review_submitted", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
		"count":  strconv.Itoa(len(reviewComments)),
	})
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	if host != nil {
		_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
			ViewId:       viewID,
			RefreshView:  true,
			ToastMessage: toast,
			ToastLevel:   "info",
		})
	}
	p.trackPRByNumberBestEffort(ctx, host, req.GetSessionId(), target, num)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"submitted": len(reviewComments)}),
	}, nil
}

func (p *Plugin) handleOpenWorkspaceFileAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	relPath := extractStringField(req.GetPayloadJson(), "relativePath", "relative_path", "path")
	if relPath == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "changes.err_missing_file_path", nil)}, nil
	}
	mountID := extractStringField(req.GetPayloadJson(), "mountId", "mount_id")
	if mountID == "" {
		if target, err := p.resolveTargetRepoOrLocalMount(ctx, host, "", "", ""); err == nil {
			mountID = target.MountID
		}
	}
	module := extractStringField(req.GetPayloadJson(), "module")
	if module != "git" {
		module = "files"
	}
	line := max(extractIntField(req.GetPayloadJson(), "line"), 0)
	return &pluginv1.InvokeActionResponse{
		Ok: true,
		NavigateTarget: &pluginv1.PluginUiNavigateTarget{
			Module:       module,
			MountId:      mountID,
			RelativePath: relPath,
			Line:         uint32(line),
		},
	}, nil
}

func (p *Plugin) handleOpenItemAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	itemID := extractStringField(req.GetPayloadJson(), "id", "openViewId", "viewId")
	if route, ok := parseDetailViewRoute(itemID); ok {
		return p.openEntitySheetAction(ctx, host, loc, route)
	}
	kind := strings.ToLower(extractStringField(req.GetPayloadJson(), "kind"))
	repoSlug := extractStringField(req.GetPayloadJson(), "repo")
	owner, repo, _ := splitRepoSlug(repoSlug)
	switch kind {
	case "pr":
		if num := extractIntField(req.GetPayloadJson(), "number"); num > 0 {
			return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "pr", Owner: owner, Repo: repo, Number: num})
		}
	case "issue":
		if num := extractIntField(req.GetPayloadJson(), "number"); num > 0 {
			return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "issue", Owner: owner, Repo: repo, Number: num})
		}
	case "commit":
		if sha := extractStringField(req.GetPayloadJson(), "sha", "hash", "shortSha"); sha != "" {
			return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "commit", Owner: owner, Repo: repo, SHA: sha})
		}
	}
	return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_unknown_item", nil)}, nil
}

func (p *Plugin) openEntitySheetAction(ctx context.Context, host *pluginsdk.HostClient, loc string, route detailViewRoute) (*pluginv1.InvokeActionResponse, error) {
	target, err := p.resolveTargetRepoOrLocalMount(ctx, host, route.Owner, route.Repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	slug := target.Slug()
	var targetViewID string
	switch route.Kind {
	case "pr":
		targetViewID = formatPRViewID(slug, route.Number)
	case "issue":
		targetViewID = formatIssueViewID(slug, route.Number)
	case "commit":
		targetViewID = formatCommitViewID(slug, route.SHA)
	default:
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_unknown_item", nil)}, nil
	}

	route.IsRail = false
	doc, err := p.buildDetailRouteDocument(ctx, host, loc, targetViewID, route)
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		OpenSheet:       true,
		FocusItemId:     doc.GetViewId(),
		ResultJson:      mustJSON(map[string]string{"targetViewId": doc.GetViewId()}),
		UpdatedDocument: doc,
	}, nil
}

// ==============================
// 私有格式化、哈希计算与字段提取辅助
// ==============================

func formatPRViewID(slug string, number int) string {
	if slug != "" {
		return fmt.Sprintf("pr-%s#%d", slug, number)
	}
	return fmt.Sprintf("pr-%d", number)
}

func formatIssueViewID(slug string, number int) string {
	if slug != "" {
		return fmt.Sprintf("issue-%s#%d", slug, number)
	}
	return fmt.Sprintf("issue-%d", number)
}

func formatCommitViewID(slug, sha string) string {
	cleanSHA := strings.TrimSpace(sha)
	if slug != "" {
		return fmt.Sprintf("commit-%s@%s", slug, cleanSHA)
	}
	return fmt.Sprintf("commit-%s", cleanSHA)
}

func prioritizeCurrentBranchPRs(prs []ghPullRequest, branch, headSHA string) []ghPullRequest {
	if len(prs) <= 1 || (strings.TrimSpace(branch) == "" && strings.TrimSpace(headSHA) == "") {
		return prs
	}
	ordered := append([]ghPullRequest(nil), prs...)
	sort.SliceStable(ordered, func(i, j int) bool {
		ci := isCurrentBranchPR(ordered[i], branch, headSHA)
		cj := isCurrentBranchPR(ordered[j], branch, headSHA)
		return ci && !cj
	})
	return ordered
}

func isCurrentBranchPR(pr ghPullRequest, branch, headSHA string) bool {
	b := strings.TrimSpace(branch)
	if b != "" && !strings.EqualFold(b, "main") && !strings.EqualFold(b, "master") && strings.EqualFold(strings.TrimSpace(pr.Head.Ref), b) {
		return true
	}
	if b != "" && strings.EqualFold(strings.TrimSpace(pr.Head.Ref), b) {
		return true
	}
	h := strings.TrimSpace(headSHA)
	pSHA := strings.TrimSpace(pr.Head.SHA)
	if len(h) >= 7 && len(pSHA) >= 7 && (strings.HasPrefix(pSHA, h) || strings.HasPrefix(h, pSHA)) {
		return true
	}
	return false
}

func countItemsMatchingFilter[T any](items []T, filter string, stateOf func(T) string) int {
	norm := normalizeFilterState(filter)
	if norm == "all" {
		return len(items)
	}
	n := 0
	for _, it := range items {
		st := strings.ToLower(strings.TrimSpace(stateOf(it)))
		if st == "" {
			st = "open"
		}
		if st == "merged" {
			st = "closed"
		}
		if st == norm {
			n++
		}
	}
	return n
}

func prSemanticIcon(pr *ghPullRequest) string {
	switch prDisplayState(pr) {
	case "merged":
		return "pr-merged"
	case "draft":
		return "pr-draft"
	case "closed":
		return "pr-closed"
	default:
		return "pr-open"
	}
}

func prLocalizedStateLabel(loc string, pr *ghPullRequest) string {
	switch prDisplayState(pr) {
	case "merged":
		return t(loc, "view.state_merged", nil)
	case "draft":
		return t(loc, "view.state_draft", nil)
	case "closed":
		return t(loc, "view.state_closed", nil)
	default:
		return t(loc, "view.state_open", nil)
	}
}

func prStateTone(pr *ghPullRequest) string {
	switch prDisplayState(pr) {
	case "merged":
		return "default"
	case "draft":
		return "muted"
	case "closed":
		return "destructive"
	default:
		return "primary"
	}
}

func formatReviewDecision(loc, decision string) string {
	switch strings.ToUpper(strings.TrimSpace(decision)) {
	case "APPROVED":
		return t(loc, "view.review_approved", nil)
	case "CHANGES_REQUESTED":
		return t(loc, "view.review_changes_requested", nil)
	case "REVIEW_REQUIRED":
		return t(loc, "view.review_required", nil)
	default:
		return t(loc, "view.review_none", nil)
	}
}

func (p *Plugin) extractActionRepoSlug(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) string {
	if s := extractStringField(req.GetPayloadJson(), "repo", "slug"); s != "" {
		return s
	}
	if s := extractStringField(req.GetStateJson(), "repo", "selectedRepo"); s != "" {
		return s
	}
	if route, ok := parseDetailViewRoute(req.GetViewId()); ok && route.Owner != "" && route.Repo != "" {
		return route.Owner + "/" + route.Repo
	}
	if target, err := p.resolveTargetRepo(ctx, host, "", "", ""); err == nil {
		return target.Slug()
	}
	return ""
}

func (p *Plugin) extractActionRepoAndNumber(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (int, string, string) {
	num := extractIntField(req.GetPayloadJson(), "number", "targetNumber")
	if num <= 0 {
		num = extractIntField(req.GetStateJson(), "number", "targetNumber")
	}
	repoSlug := extractStringField(req.GetPayloadJson(), "repo", "slug")
	if repoSlug == "" {
		repoSlug = extractStringField(req.GetStateJson(), "repo")
	}
	if route, ok := parseDetailViewRoute(req.GetViewId()); ok {
		if num <= 0 && route.Number > 0 {
			num = route.Number
		}
		if repoSlug == "" && route.Owner != "" && route.Repo != "" {
			repoSlug = route.Owner + "/" + route.Repo
		}
	}
	if repoSlug == "" {
		if target, err := p.resolveTargetRepo(ctx, host, "", "", ""); err == nil {
			repoSlug = target.Slug()
		}
	}
	o, r, _ := splitRepoSlug(repoSlug)
	return num, o, r
}

func (p *Plugin) emitRefreshViewEffect(ctx context.Context, host *pluginsdk.HostClient, viewID string) {
	if host == nil {
		return
	}
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		ViewId:      viewID,
		RefreshView: true,
	})
}

func buildRepoSelectOptions(loc string, target resolvedRepo) []map[string]string {
	opts := make([]map[string]string, 0, len(target.Candidates)+1)
	seen := make(map[string]bool)
	for _, c := range target.Candidates {
		key := strings.ToLower(c.Slug)
		if key == "" || seen[key] {
			continue
		}
		seen[key] = true
		desc := ""
		if c.Branch != "" {
			desc = t(loc, "view.branch_badge", map[string]string{"branch": c.Branch})
		}
		opts = append(opts, map[string]string{
			"value":       c.Slug,
			"label":       c.Slug,
			"description": desc,
		})
	}
	if cur := target.Slug(); cur != "" && !seen[strings.ToLower(cur)] {
		opts = append([]map[string]string{{
			"value":       cur,
			"label":       cur,
			"description": t(loc, "view.manual_bound_repo", nil),
		}}, opts...)
	}
	return opts
}

// computeLocalizedLayoutHash 在标准 SDUI 布局骨架哈希基础上混入归一化 locale，
// 防止用户切换界面语言后命中旧语种的 layout_hash / NOT_MODIFIED 缓存（design/0080 §3.1）。
func computeLocalizedLayoutHash(doc *pluginv1.ViewDocument, locale string) string {
	if doc == nil {
		return ""
	}
	base := pluginsdk.ComputeLayoutHash(doc)
	sum := sha256.Sum256([]byte(pluginsdk.NormalizeLocale(locale) + "\x00" + base))
	return hex.EncodeToString(sum[:])
}

func (p *Plugin) computeUnboundDataRev(loc, slot, viewID string, configured bool, accountLogin string, authSnap deviceAuthSnapshot) uint64 {
	h := fnv.New64a()
	write := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	write(strconv.FormatUint(p.dataRev.Load(), 10))
	write("locale:" + pluginsdk.NormalizeLocale(loc))
	write("unbound")
	write(slot)
	write(viewID)
	write(strconv.FormatBool(configured))
	write(accountLogin)
	write(authSnap.Status + ":" + authSnap.UserCode)
	if rev := h.Sum64(); rev != 0 {
		return rev
	}
	return 1
}

func (p *Plugin) computeMainDataRev(
	loc, viewID string,
	target resolvedRepo,
	filterState string,
	configured bool,
	accountLogin string,
	authSnap deviceAuthSnapshot,
	prs []ghPullRequest,
	prErr error,
	issues []ghIssue,
	issueErr error,
	commits []unifiedCommitItem,
	commitErr error,
) uint64 {
	h := fnv.New64a()
	write := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	write(strconv.FormatUint(p.dataRev.Load(), 10))
	write("locale:" + pluginsdk.NormalizeLocale(loc))
	write(viewID)
	write(target.Slug())
	write(target.Branch)
	write(target.HeadSHA)
	write(target.Source)
	write(filterState)
	write(strconv.FormatBool(configured))
	write(accountLogin)
	write(authSnap.Status + ":" + authSnap.UserCode)
	for _, c := range target.Candidates {
		write(c.Slug + "@" + c.Branch)
	}
	if prErr != nil {
		write("prErr:" + prErr.Error())
	} else {
		for _, pr := range prs {
			write(fmt.Sprintf("pr:%d:%s:%s", pr.Number, prDisplayState(&pr), pr.UpdatedAt))
		}
	}
	if issueErr != nil {
		write("isErr:" + issueErr.Error())
	} else {
		for _, it := range issues {
			write(fmt.Sprintf("is:%d:%s:%s", it.Number, it.State, it.UpdatedAt))
		}
	}
	if commitErr != nil {
		write("cmErr:" + commitErr.Error())
	} else {
		for _, cm := range commits {
			write(fmt.Sprintf("cm:%s:%t", cm.Hash, cm.Unpushed))
		}
	}
	if rev := h.Sum64(); rev != 0 {
		return rev
	}
	return 1
}

func extractLabelNames(labels []ghLabel, maxCount int) []string {
	if len(labels) == 0 || maxCount <= 0 {
		return nil
	}
	out := make([]string, 0, min(len(labels), maxCount))
	for _, lb := range labels {
		name := strings.TrimSpace(lb.Name)
		if name == "" {
			continue
		}
		out = append(out, name)
		if len(out) >= maxCount {
			break
		}
	}
	return out
}

func shortISODate(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 10 {
		return s[:10]
	}
	return s
}

func isCandidateSlug(candidates []repoCandidate, slug string) bool {
	for _, c := range candidates {
		if strings.EqualFold(c.Slug, slug) {
			return true
		}
	}
	return false
}

func extractStringField(rawJSON string, keys ...string) string {
	if strings.TrimSpace(rawJSON) == "" {
		return ""
	}
	var m map[string]any
	if json.Unmarshal([]byte(rawJSON), &m) != nil {
		return ""
	}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func extractIntField(rawJSON string, keys ...string) int {
	if strings.TrimSpace(rawJSON) == "" {
		return 0
	}
	var m map[string]any
	if json.Unmarshal([]byte(rawJSON), &m) != nil {
		return 0
	}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			switch n := v.(type) {
			case float64:
				return int(n)
			case int:
				return n
			case string:
				if parsed, err := strconv.Atoi(strings.TrimSpace(n)); err == nil {
					return parsed
				}
			}
		}
	}
	return 0
}

func extractBoolField(rawJSON string, keys ...string) bool {
	if strings.TrimSpace(rawJSON) == "" {
		return false
	}
	var m map[string]any
	if json.Unmarshal([]byte(rawJSON), &m) != nil {
		return false
	}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if b, ok := v.(bool); ok {
				return b
			}
		}
	}
	return false
}

func mustJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return string(raw)
}
