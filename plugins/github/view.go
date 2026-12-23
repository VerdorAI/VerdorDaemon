package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// ui.sdui@v1 声明式右侧面板与 Sheet 交互实现
// ==============================

// GetView 构建跨端原生 GitHub 声明式视图：
//   - `slot="compact"` 渲染紧凑导航栏（多项目仓库切换、状态筛选、PR/Issue 双栏计数卡与标签页列表）；
//   - `slot="sheet"` 依据 `view_id` 渲染对应 PR/Issue 完整详情，或在未指定条目时自动展示首条开放项/工作区概览。
func (p *Plugin) GetView(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	viewID := strings.TrimSpace(req.GetViewId())
	if viewID == "" {
		viewID = "main"
	}
	slot := strings.TrimSpace(req.GetSlot())
	if slot == "" {
		slot = "compact"
	}
	pageSize := int(req.GetPageSize())
	if pageSize <= 0 || pageSize > 30 {
		pageSize = 20
	}

	_, hasToken := p.readToken(ctx, host)
	target, repoErr := p.resolveTargetRepo(ctx, host, "", "", "")
	filterState := p.readFilterState(ctx, host, target.ProjectID)

	// Sheet 槽位显式请求某条 PR / Issue 详情时，直接返回完整详情文档。
	if slot == "sheet" && repoErr == nil {
		if num, ok := parsePrefixedItemNumber(viewID, "pr-"); ok {
			doc, err := p.buildPRDetailDocument(ctx, host, loc, target, num)
			if err == nil {
				return &pluginv1.GetViewResponse{Document: doc}, nil
			}
		}
		if num, ok := parsePrefixedItemNumber(viewID, "issue-"); ok {
			doc, err := p.buildIssueDetailDocument(ctx, host, loc, target, num)
			if err == nil {
				return &pluginv1.GetViewResponse{Document: doc}, nil
			}
		}
	}

	// 未绑定任何仓库时，返回清晰的绑定引导。
	if repoErr != nil {
		return &pluginv1.GetViewResponse{
			Document: p.buildUnboundDocument(loc, viewID, slot, hasToken),
		}, nil
	}

	prs, prErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, filterState, pageSize)
	issues, issueErr := p.fetchIssues(ctx, host, target.Owner, target.Repo, filterState, pageSize)

	// 宽屏 Sheet 默认概览：优先直显首条 PR 或 Issue 详情，避免与右侧列表栏左右重复；若均为空则展示多仓总览。
	if slot == "sheet" {
		if prErr == nil && len(prs) > 0 {
			if doc, err := p.buildPRDetailDocument(ctx, host, loc, target, prs[0].Number); err == nil {
				return &pluginv1.GetViewResponse{Document: doc}, nil
			}
		}
		if issueErr == nil && len(issues) > 0 {
			if doc, err := p.buildIssueDetailDocument(ctx, host, loc, target, issues[0].Number); err == nil {
				return &pluginv1.GetViewResponse{Document: doc}, nil
			}
		}
		return &pluginv1.GetViewResponse{
			Document: p.buildSheetOverviewDocument(loc, viewID, target, filterState, hasToken, prs, prErr, issues, issueErr),
		}, nil
	}

	return &pluginv1.GetViewResponse{
		Document: p.buildCompactDocument(loc, viewID, target, filterState, hasToken, prs, prErr, issues, issueErr),
	}, nil
}

// InvokeAction 处理 SDUI 交互动作：切仓、切筛选状态、刷新、手动绑定/恢复自动识别、展开 PR/Issue 详情与引用到对话。
func (p *Plugin) InvokeAction(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	action := strings.TrimSpace(req.GetActionId())
	switch {
	case action == "refresh":
		p.invalidateHTTPCache()
		p.bumpDataRev()
		p.emitRefreshViewEffect(ctx, host, req.GetViewId())
		viewResp, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{
			ViewId:   req.GetViewId(),
			Slot:     "compact",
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

	case action == "select_repo":
		slug := extractStringField(req.GetPayloadJson(), "value", "slug", "selectedRepo", "repo", "id")
		if slug == "" {
			slug = extractStringField(req.GetStateJson(), "selectedRepo", "repo")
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

	case action == "set_filter_state":
		nextState := extractStringField(req.GetPayloadJson(), "value", "filterState", "state")
		if nextState == "" {
			nextState = extractStringField(req.GetStateJson(), "filterState")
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

	case action == "bind_repo":
		slug := extractStringField(req.GetPayloadJson(), "repo", "repoInput", "value")
		if slug == "" {
			slug = extractStringField(req.GetStateJson(), "repoInput", "repo")
		}
		if err := p.saveDefaultRepo(ctx, host, p.currentProjectID(ctx, host), slug); err != nil {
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

	case action == "switch_tab:pulls" || action == "switch_tab:issues":
		targetTab := strings.TrimPrefix(action, "switch_tab:")
		return &pluginv1.InvokeActionResponse{
			Ok: true,
			Patches: []*pluginv1.ViewPatch{
				{
					DataRev:     p.bumpDataRev(),
					Op:          "merge_state",
					PayloadJson: mustJSON(map[string]any{"activeTab": targetTab}),
				},
			},
		}, nil

	case action == "open_item":
		itemID := extractStringField(req.GetPayloadJson(), "id")
		if num, ok := parsePrefixedItemNumber(itemID, "pr-"); ok {
			return p.openPRDetailAction(ctx, host, loc, num)
		}
		if num, ok := parsePrefixedItemNumber(itemID, "issue-"); ok {
			return p.openIssueDetailAction(ctx, host, loc, num)
		}
		kind := extractStringField(req.GetPayloadJson(), "kind")
		num := extractIntField(req.GetPayloadJson(), "number")
		if kind == "pr" && num > 0 {
			return p.openPRDetailAction(ctx, host, loc, num)
		}
		if kind == "issue" && num > 0 {
			return p.openIssueDetailAction(ctx, host, loc, num)
		}
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_unknown_item", nil)}, nil

	case strings.HasPrefix(action, "open_pr:"):
		num, err := strconv.Atoi(strings.TrimPrefix(action, "open_pr:"))
		if err != nil || num <= 0 {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
		}
		return p.openPRDetailAction(ctx, host, loc, num)

	case strings.HasPrefix(action, "open_issue:"):
		num, err := strconv.Atoi(strings.TrimPrefix(action, "open_issue:"))
		if err != nil || num <= 0 {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
		}
		return p.openIssueDetailAction(ctx, host, loc, num)

	case strings.HasPrefix(action, "quote_pr:"):
		num, _ := strconv.Atoi(strings.TrimPrefix(action, "quote_pr:"))
		target, _ := p.resolveTargetRepo(ctx, host, "", "", "")
		quote := t(loc, "view.quote_pr", map[string]string{
			"repo":   target.Slug(),
			"number": strconv.Itoa(num),
		})
		return &pluginv1.InvokeActionResponse{Ok: true, ComposeQuote: quote}, nil

	case strings.HasPrefix(action, "quote_issue:"):
		num, _ := strconv.Atoi(strings.TrimPrefix(action, "quote_issue:"))
		target, _ := p.resolveTargetRepo(ctx, host, "", "", "")
		quote := t(loc, "view.quote_issue", map[string]string{
			"repo":   target.Slug(),
			"number": strconv.Itoa(num),
		})
		return &pluginv1.InvokeActionResponse{Ok: true, ComposeQuote: quote}, nil

	default:
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_unsupported_action", map[string]string{"action": action})}, nil
	}
}

// ==============================
// 私有视图文档与交互构造辅助
// ==============================

func (p *Plugin) buildCompactDocument(
	loc string,
	viewID string,
	target resolvedRepo,
	filterState string,
	hasToken bool,
	prs []ghPullRequest,
	prErr error,
	issues []ghIssue,
	issueErr error,
) *pluginv1.ViewDocument {
	defaultTab := "pulls"
	if len(prs) == 0 && len(issues) > 0 {
		defaultTab = "issues"
	}

	state := map[string]any{
		"repo":                target.Slug(),
		"selectedRepo":        target.Slug(),
		"repoSource":          target.Source,
		"branch":              target.Branch,
		"tokenPresent":        hasToken,
		"filterState":         filterState,
		"activeTab":           defaultTab,
		"openPullCount":       len(prs),
		"openIssueCount":      len(issues),
		"candidates":          target.Candidates,
		"customRepoCollapsed": true,
	}

	children := make([]*pluginv1.ViewNode, 0, 6)

	// 1. 仓库切换器（自动列出当前会话全部已挂载的 GitHub 仓库，支持一键切换）。
	repoOptions := buildRepoSelectOptions(loc, target)
	if len(repoOptions) > 0 {
		children = append(children, &pluginv1.ViewNode{
			Id:        "gh-repo-select",
			Kind:      "select",
			StateKey:  "selectedRepo",
			ActionId:  "select_repo",
			PropsJson: mustJSON(map[string]any{"options": repoOptions, "placeholder": t(loc, "view.repo_select_placeholder", nil)}),
		})
	}

	// 2. 紧凑状态行：行内胶囊（分支、令牌状态）与状态筛选器。
	metaBadges := make([]*pluginv1.ViewNode, 0, 3)
	if target.Branch != "" {
		metaBadges = append(metaBadges, &pluginv1.ViewNode{
			Id:   "gh-branch-badge",
			Kind: "badge",
			Text: t(loc, "view.branch_badge", map[string]string{"branch": target.Branch}),
			Tone: "default",
		})
	}
	if hasToken {
		metaBadges = append(metaBadges, &pluginv1.ViewNode{
			Id:   "gh-token-badge",
			Kind: "badge",
			Text: t(loc, "view.token_configured", nil),
			Tone: "primary",
		})
	} else {
		metaBadges = append(metaBadges, &pluginv1.ViewNode{
			Id:   "gh-token-badge",
			Kind: "badge",
			Text: t(loc, "view.public_readonly", nil),
			Tone: "amber",
		})
	}
	children = append(children,
		&pluginv1.ViewNode{
			Id:        "gh-meta-row",
			Kind:      "stack",
			Surface:   "base",
			PropsJson: `{"direction":"row"}`,
			Children:  metaBadges,
		},
		&pluginv1.ViewNode{
			Id:       "gh-filter-select",
			Kind:     "select",
			StateKey: "filterState",
			ActionId: "set_filter_state",
			PropsJson: mustJSON(map[string]any{
				"options": []map[string]string{
					{"value": "open", "label": t(loc, "view.filter_open", nil)},
					{"value": "closed", "label": t(loc, "view.filter_closed", nil)},
					{"value": "all", "label": t(loc, "view.filter_all", nil)},
				},
			}),
		},
	)

	// 3. 水平两列 KPI 统计卡（点击可直接切换对应标签页）。
	prStatLabel, issueStatLabel := filterStatLabels(loc, filterState)
	children = append(children, &pluginv1.ViewNode{
		Id:        "gh-stats-grid",
		Kind:      "stack",
		Surface:   "base",
		PropsJson: `{"direction":"grid"}`,
		Children: []*pluginv1.ViewNode{
			{Id: "gh-stat-pr", Kind: "stat", Label: prStatLabel, Text: strconv.Itoa(len(prs)), Tone: "primary", ActionId: "switch_tab:pulls"},
			{Id: "gh-stat-issue", Kind: "stat", Label: issueStatLabel, Text: strconv.Itoa(len(issues)), Tone: "amber", ActionId: "switch_tab:issues"},
		},
	})

	// 4. Pull Requests / Issues 标签页切换与结构化条目列表。
	prTabChildren := buildPRListChildren(loc, prs, prErr, filterState)
	issueTabChildren := buildIssueListChildren(loc, issues, issueErr, filterState)
	children = append(children, &pluginv1.ViewNode{
		Id:       "gh-content-tabs",
		Kind:     "tabs",
		StateKey: "activeTab",
		Children: []*pluginv1.ViewNode{
			{
				Id:       "pulls",
				Kind:     "stack",
				Label:    t(loc, "view.tab_pr", map[string]string{"count": strconv.Itoa(len(prs))}),
				Children: prTabChildren,
			},
			{
				Id:       "issues",
				Kind:     "stack",
				Label:    t(loc, "view.tab_issue", map[string]string{"count": strconv.Itoa(len(issues))}),
				Children: issueTabChildren,
			},
		},
	})

	// 5. 默认折叠的手动指定其它仓库入口，避免平时挤占空间。
	children = append(children, &pluginv1.ViewNode{
		Id:       "gh-custom-repo-panel",
		Kind:     "collapsible",
		Label:    t(loc, "view.custom_repo_panel", nil),
		StateKey: "customRepoCollapsed",
		Children: []*pluginv1.ViewNode{
			{
				Id:        "gh-repo-input",
				Kind:      "input",
				Label:     t(loc, "view.repo_input_label", nil),
				StateKey:  "repoInput",
				PropsJson: mustJSON(map[string]string{"placeholder": t(loc, "view.repo_input_placeholder", nil)}),
			},
			{
				Id:        "gh-custom-actions",
				Kind:      "stack",
				PropsJson: `{"direction":"row"}`,
				Children: []*pluginv1.ViewNode{
					{Id: "gh-bind-btn", Kind: "button", Label: t(loc, "view.switch_repo_btn", nil), ActionId: "bind_repo", Tone: "primary"},
				},
			},
		},
	})

	footerActions := []*pluginv1.ViewNode{
		{Id: "gh-action-refresh", Kind: "button", Label: t(loc, "view.refresh_btn", nil), ActionId: "refresh", Tone: "default"},
	}
	if target.Source == "setting" && !isCandidateSlug(target.Candidates, target.Slug()) {
		footerActions = append(footerActions, &pluginv1.ViewNode{
			Id:       "gh-action-unbind",
			Kind:     "button",
			Label:    t(loc, "view.unbind_repo_btn", nil),
			ActionId: "unbind_repo",
			Tone:     "muted",
		})
	}

	doc := &pluginv1.ViewDocument{
		ViewId:        viewID,
		DataRev:       p.computeViewDataRev(loc, "compact", viewID, target, filterState, hasToken, prs, prErr, issues, issueErr),
		StateJson:     mustJSON(state),
		Root:          &pluginv1.ViewNode{Id: "gh-root", Kind: "stack", Surface: "base", Children: children},
		FooterActions: footerActions,
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildSheetOverviewDocument(
	loc string,
	viewID string,
	target resolvedRepo,
	filterState string,
	hasToken bool,
	prs []ghPullRequest,
	prErr error,
	issues []ghIssue,
	issueErr error,
) *pluginv1.ViewDocument {
	repoURL := fmt.Sprintf("https://github.com/%s/%s", target.Owner, target.Repo)
	metaRowChildren := []*pluginv1.ViewNode{
		{Id: "gh-sheet-repo-badge", Kind: "badge", Text: target.Slug(), Tone: "primary"},
	}
	if target.Branch != "" {
		metaRowChildren = append(metaRowChildren, &pluginv1.ViewNode{
			Id: "gh-sheet-branch-badge", Kind: "badge", Text: t(loc, "view.branch_badge", map[string]string{"branch": target.Branch}), Tone: "default",
		})
	}
	if hasToken {
		metaRowChildren = append(metaRowChildren, &pluginv1.ViewNode{
			Id: "gh-sheet-token-badge", Kind: "badge", Text: t(loc, "view.token_configured_full", nil), Tone: "primary",
		})
	} else {
		metaRowChildren = append(metaRowChildren, &pluginv1.ViewNode{
			Id: "gh-sheet-token-badge", Kind: "badge", Text: t(loc, "view.public_readonly_full", nil), Tone: "amber",
		})
	}

	sheetPRLabel, sheetIssueLabel := sheetFilterStatLabels(loc, filterState)
	children := []*pluginv1.ViewNode{
		{
			Id:        "gh-sheet-meta-row",
			Kind:      "stack",
			Surface:   "base",
			PropsJson: `{"direction":"row"}`,
			Children:  metaRowChildren,
		},
		{
			Id:        "gh-sheet-stats-grid",
			Kind:      "stack",
			Surface:   "base",
			PropsJson: `{"direction":"grid"}`,
			Children: []*pluginv1.ViewNode{
				{Id: "gh-sheet-stat-pr", Kind: "stat", Label: sheetPRLabel, Text: strconv.Itoa(len(prs)), Tone: "primary"},
				{Id: "gh-sheet-stat-issue", Kind: "stat", Label: sheetIssueLabel, Text: strconv.Itoa(len(issues)), Tone: "amber"},
			},
		},
	}

	if prErr != nil {
		children = append(children, &pluginv1.ViewNode{Id: "gh-sheet-pr-err", Kind: "text", Text: prErr.Error(), Tone: "destructive"})
	} else if issueErr != nil {
		children = append(children, &pluginv1.ViewNode{Id: "gh-sheet-issue-err", Kind: "text", Text: issueErr.Error(), Tone: "destructive"})
	} else {
		children = append(children, &pluginv1.ViewNode{
			Id:   "gh-sheet-empty-summary",
			Kind: "empty",
			Text: t(loc, "view.sheet_empty_summary", map[string]string{
				"filter": filterStateLabel(loc, filterState),
				"repo":   target.Slug(),
			}),
			Tone: "muted",
		})
	}

	// 多项目工作区下在宽屏区直接列出全部已挂载 GitHub 仓库，一键点击切换。
	if len(target.Candidates) > 1 {
		repoItems := make([]map[string]any, 0, len(target.Candidates))
		for _, c := range target.Candidates {
			subtitle := t(loc, "view.github_repo_fallback", nil)
			if c.Branch != "" {
				subtitle = t(loc, "view.branch_badge", map[string]string{"branch": c.Branch})
			}
			if c.MountAlias != "" && !strings.EqualFold(c.MountAlias, c.Slug) {
				subtitle = c.MountAlias + " · " + subtitle
			}
			badge := ""
			badgeTone := "muted"
			if strings.EqualFold(c.Slug, target.Slug()) {
				badge = t(loc, "view.currently_viewing", nil)
				badgeTone = "primary"
			}
			repoItems = append(repoItems, map[string]any{
				"id":        c.Slug,
				"value":     c.Slug,
				"slug":      c.Slug,
				"title":     c.Slug,
				"subtitle":  subtitle,
				"badge":     badge,
				"badgeTone": badgeTone,
			})
		}
		children = append(children, &pluginv1.ViewNode{
			Id:        "gh-mounted-repos-list",
			Kind:      "list",
			Label:     t(loc, "view.mounted_repos_label", nil),
			ActionId:  "select_repo",
			PropsJson: mustJSON(map[string]any{"items": repoItems, "row_key": "id"}),
		})
	}

	state := map[string]any{
		"repo":           target.Slug(),
		"selectedRepo":   target.Slug(),
		"selectedItemId": target.Slug(),
		"filterState":    filterState,
		"branch":         target.Branch,
	}

	doc := &pluginv1.ViewDocument{
		ViewId:    viewID,
		DataRev:   p.computeViewDataRev(loc, "sheet", viewID, target, filterState, hasToken, prs, prErr, issues, issueErr),
		Title:     target.Slug(),
		Subtitle:  t(loc, "view.sheet_subtitle", map[string]string{"filter": filterStateLabel(loc, filterState)}),
		StateJson: mustJSON(state),
		Root:      &pluginv1.ViewNode{Id: "gh-sheet-root", Kind: "stack", Surface: "base", Children: children},
		FooterActions: []*pluginv1.ViewNode{
			{
				Id:                "gh-open-repo-web",
				Kind:              "button",
				Label:             t(loc, "view.open_in_github_btn", nil),
				ActionId:          "open_repo_web",
				ActionKind:        "open_link",
				ActionPayloadJson: mustJSON(map[string]string{"url": repoURL}),
				Tone:              "default",
			},
			{Id: "gh-sheet-refresh", Kind: "button", Label: t(loc, "view.refresh_btn", nil), ActionId: "refresh", Tone: "default"},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildUnboundDocument(loc, viewID, slot string, hasToken bool) *pluginv1.ViewDocument {
	tokenBadge := &pluginv1.ViewNode{Id: "gh-token-badge", Kind: "badge", Text: t(loc, "view.public_readonly", nil), Tone: "amber"}
	if hasToken {
		tokenBadge = &pluginv1.ViewNode{Id: "gh-token-badge", Kind: "badge", Text: t(loc, "view.token_configured", nil), Tone: "primary"}
	}
	doc := &pluginv1.ViewDocument{
		ViewId:    viewID,
		DataRev:   p.computeUnboundDataRev(loc, slot, viewID, hasToken),
		Title:     t(loc, "view.unbound_title", nil),
		Subtitle:  t(loc, "view.unbound_subtitle", nil),
		StateJson: mustJSON(map[string]any{"tokenPresent": hasToken, "slot": slot}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-unbound-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:        "gh-unbound-badges",
					Kind:      "stack",
					PropsJson: `{"direction":"row"}`,
					Children:  []*pluginv1.ViewNode{tokenBadge},
				},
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
		FooterActions: []*pluginv1.ViewNode{
			{Id: "gh-action-refresh", Kind: "button", Label: t(loc, "view.refresh_btn", nil), ActionId: "refresh", Tone: "default"},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildPRDetailDocument(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, num int) (*pluginv1.ViewDocument, error) {
	pr, err := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
	if err != nil {
		return nil, err
	}
	checksText := t(loc, "view.ci_no_checks", nil)
	checksTone := "muted"
	if pr.Head.SHA != "" {
		if runs, cErr := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, pr.Head.SHA); cErr == nil && runs != nil {
			cs := summarizeCheckRuns(runs.CheckRuns, loc)
			checksText = cs.Text
			checksTone = cs.Tone
		}
	}

	metaBadges := []*pluginv1.ViewNode{
		{Id: "gh-pr-detail-state", Kind: "badge", Text: prDisplayState(pr), Tone: prStateTone(pr)},
		{Id: "gh-pr-detail-checks", Kind: "badge", Text: t(loc, "view.ci_prefix", map[string]string{"summary": checksText}), Tone: checksTone},
		{Id: "gh-pr-detail-diff", Kind: "badge", Text: fmt.Sprintf("+%d / -%d", pr.Additions, pr.Deletions), Tone: "default"},
	}
	if pr.User.Login != "" {
		metaBadges = append(metaBadges, &pluginv1.ViewNode{
			Id: "gh-pr-detail-author", Kind: "badge", Text: "@" + pr.User.Login, Tone: "muted",
		})
	}
	for idx, lb := range pr.Labels {
		if idx >= 4 || strings.TrimSpace(lb.Name) == "" {
			break
		}
		metaBadges = append(metaBadges, &pluginv1.ViewNode{
			Id: fmt.Sprintf("gh-pr-label-%d", idx), Kind: "badge", Text: lb.Name, Tone: "muted",
		})
	}

	bodyNode := &pluginv1.ViewNode{
		Id:      "gh-pr-detail-body",
		Kind:    "markdown",
		Surface: "card",
		Text:    truncateText(strings.TrimSpace(pr.Body), 6000),
	}
	if strings.TrimSpace(pr.Body) == "" {
		bodyNode = &pluginv1.ViewNode{
			Id:   "gh-pr-detail-body-empty",
			Kind: "empty",
			Text: t(loc, "view.pr_body_empty", nil),
			Tone: "muted",
		}
	}

	footer := []*pluginv1.ViewNode{
		{Id: "gh-pr-quote", Kind: "button", Label: t(loc, "view.quote_to_chat_btn", nil), ActionId: fmt.Sprintf("quote_pr:%d", pr.Number), Tone: "primary"},
	}
	if strings.HasPrefix(pr.HTMLURL, "https://") {
		footer = append(footer, &pluginv1.ViewNode{
			Id:                "gh-pr-open-web",
			Kind:              "button",
			Label:             t(loc, "view.open_in_github_btn", nil),
			ActionId:          "open_pr_web",
			ActionKind:        "open_link",
			ActionPayloadJson: mustJSON(map[string]string{"url": pr.HTMLURL}),
			Tone:              "default",
		})
	}

	doc := &pluginv1.ViewDocument{
		ViewId:   fmt.Sprintf("pr-%d", pr.Number),
		DataRev:  p.bumpDataRev(),
		Title:    fmt.Sprintf("#%d %s", pr.Number, pr.Title),
		Subtitle: fmt.Sprintf("%s · %s → %s", target.Slug(), pr.Head.Ref, pr.Base.Ref),
		StateJson: mustJSON(map[string]any{
			"repo":           target.Slug(),
			"selectedItemId": fmt.Sprintf("pr-%d", pr.Number),
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-pr-detail-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:        "gh-pr-meta-row",
					Kind:      "stack",
					PropsJson: `{"direction":"row"}`,
					Children:  metaBadges,
				},
				bodyNode,
			},
		},
		FooterActions: footer,
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc, nil
}

func (p *Plugin) buildIssueDetailDocument(ctx context.Context, host *pluginsdk.HostClient, loc string, target resolvedRepo, num int) (*pluginv1.ViewDocument, error) {
	issue, err := p.fetchIssue(ctx, host, target.Owner, target.Repo, num)
	if err != nil {
		return nil, err
	}

	issueStateText := t(loc, "view.state_open", nil)
	issueStateTone := "amber"
	if strings.EqualFold(issue.State, "closed") {
		issueStateText = t(loc, "view.state_closed", nil)
		issueStateTone = "muted"
	}
	metaBadges := []*pluginv1.ViewNode{
		{Id: "gh-issue-state", Kind: "badge", Text: issueStateText, Tone: issueStateTone},
	}
	if issue.User.Login != "" {
		metaBadges = append(metaBadges, &pluginv1.ViewNode{
			Id: "gh-issue-author", Kind: "badge", Text: "@" + issue.User.Login, Tone: "default",
		})
	}
	metaBadges = append(metaBadges, &pluginv1.ViewNode{
		Id: "gh-issue-comments", Kind: "badge", Text: t(loc, "view.issue_comments_full", map[string]string{"count": strconv.Itoa(issue.Comments)}), Tone: "muted",
	})
	for idx, lb := range issue.Labels {
		if idx >= 4 || strings.TrimSpace(lb.Name) == "" {
			break
		}
		metaBadges = append(metaBadges, &pluginv1.ViewNode{
			Id: fmt.Sprintf("gh-issue-label-%d", idx), Kind: "badge", Text: lb.Name, Tone: "muted",
		})
	}

	bodyNode := &pluginv1.ViewNode{
		Id:      "gh-issue-body",
		Kind:    "markdown",
		Surface: "card",
		Text:    truncateText(strings.TrimSpace(issue.Body), 6000),
	}
	if strings.TrimSpace(issue.Body) == "" {
		bodyNode = &pluginv1.ViewNode{
			Id:   "gh-issue-body-empty",
			Kind: "empty",
			Text: t(loc, "view.issue_body_empty", nil),
			Tone: "muted",
		}
	}

	footer := []*pluginv1.ViewNode{
		{Id: "gh-issue-quote", Kind: "button", Label: t(loc, "view.quote_to_chat_btn", nil), ActionId: fmt.Sprintf("quote_issue:%d", issue.Number), Tone: "primary"},
	}
	if strings.HasPrefix(issue.HTMLURL, "https://") {
		footer = append(footer, &pluginv1.ViewNode{
			Id:                "gh-issue-open-web",
			Kind:              "button",
			Label:             t(loc, "view.open_in_github_btn", nil),
			ActionId:          "open_issue_web",
			ActionKind:        "open_link",
			ActionPayloadJson: mustJSON(map[string]string{"url": issue.HTMLURL}),
			Tone:              "default",
		})
	}

	doc := &pluginv1.ViewDocument{
		ViewId:   fmt.Sprintf("issue-%d", issue.Number),
		DataRev:  p.bumpDataRev(),
		Title:    fmt.Sprintf("#%d %s", issue.Number, issue.Title),
		Subtitle: fmt.Sprintf("%s · Issue", target.Slug()),
		StateJson: mustJSON(map[string]any{
			"repo":           target.Slug(),
			"selectedItemId": fmt.Sprintf("issue-%d", issue.Number),
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-issue-detail-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:        "gh-issue-meta-row",
					Kind:      "stack",
					PropsJson: `{"direction":"row"}`,
					Children:  metaBadges,
				},
				bodyNode,
			},
		},
		FooterActions: footer,
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc, nil
}

func (p *Plugin) openPRDetailAction(ctx context.Context, host *pluginsdk.HostClient, loc string, num int) (*pluginv1.InvokeActionResponse, error) {
	target, rErr := p.resolveTargetRepo(ctx, host, "", "", "")
	if rErr != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: rErr.Error()}, nil
	}
	doc, pErr := p.buildPRDetailDocument(ctx, host, loc, target, num)
	if pErr != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: pErr.Error()}, nil
	}
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		OpenSheet:       true,
		FocusItemId:     fmt.Sprintf("pr-%d", num),
		UpdatedDocument: doc,
	}, nil
}

func (p *Plugin) openIssueDetailAction(ctx context.Context, host *pluginsdk.HostClient, loc string, num int) (*pluginv1.InvokeActionResponse, error) {
	target, rErr := p.resolveTargetRepo(ctx, host, "", "", "")
	if rErr != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: rErr.Error()}, nil
	}
	doc, iErr := p.buildIssueDetailDocument(ctx, host, loc, target, num)
	if iErr != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: iErr.Error()}, nil
	}
	return &pluginv1.InvokeActionResponse{
		Ok:              true,
		OpenSheet:       true,
		FocusItemId:     fmt.Sprintf("issue-%d", num),
		UpdatedDocument: doc,
	}, nil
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

func buildPRListChildren(loc string, prs []ghPullRequest, prErr error, filterState string) []*pluginv1.ViewNode {
	if prErr != nil {
		return []*pluginv1.ViewNode{
			{Id: "gh-pr-error", Kind: "text", Text: prErr.Error(), Tone: "destructive"},
		}
	}
	if len(prs) == 0 {
		return []*pluginv1.ViewNode{
			{
				Id:   "gh-pr-empty",
				Kind: "empty",
				Text: t(loc, "view.pr_empty", map[string]string{"filter": filterStateLabel(loc, filterState)}),
				Tone: "muted",
			},
		}
	}
	items := make([]map[string]any, 0, len(prs))
	for _, pr := range prs {
		subParts := make([]string, 0, 3)
		if pr.Head.Ref != "" && pr.Base.Ref != "" {
			subParts = append(subParts, fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref))
		}
		if pr.User.Login != "" {
			subParts = append(subParts, "@"+pr.User.Login)
		}
		if dt := shortISODate(pr.UpdatedAt); dt != "" {
			subParts = append(subParts, dt)
		}
		items = append(items, map[string]any{
			"id":        fmt.Sprintf("pr-%d", pr.Number),
			"kind":      "pr",
			"number":    pr.Number,
			"title":     pr.Title,
			"subtitle":  strings.Join(subParts, " · "),
			"badge":     prDisplayState(&pr),
			"badgeTone": prStateTone(&pr),
			"labels":    extractLabelNames(pr.Labels, 3),
			"url":       pr.HTMLURL,
		})
	}
	return []*pluginv1.ViewNode{
		{
			Id:        "gh-pr-list",
			Kind:      "list",
			ActionId:  "open_item",
			PropsJson: mustJSON(map[string]any{"items": items, "row_key": "id"}),
		},
	}
}

func buildIssueListChildren(loc string, issues []ghIssue, issueErr error, filterState string) []*pluginv1.ViewNode {
	if issueErr != nil {
		return []*pluginv1.ViewNode{
			{Id: "gh-issue-error", Kind: "text", Text: issueErr.Error(), Tone: "destructive"},
		}
	}
	if len(issues) == 0 {
		return []*pluginv1.ViewNode{
			{
				Id:   "gh-issue-empty",
				Kind: "empty",
				Text: t(loc, "view.issue_empty", map[string]string{"filter": filterStateLabel(loc, filterState)}),
				Tone: "muted",
			},
		}
	}
	items := make([]map[string]any, 0, len(issues))
	for _, it := range issues {
		subParts := make([]string, 0, 3)
		if it.User.Login != "" {
			subParts = append(subParts, "@"+it.User.Login)
		}
		if it.Comments > 0 {
			subParts = append(subParts, t(loc, "view.issue_comments_short", map[string]string{"count": strconv.Itoa(it.Comments)}))
		}
		if dt := shortISODate(it.UpdatedAt); dt != "" {
			subParts = append(subParts, dt)
		}
		badge := t(loc, "view.state_open", nil)
		badgeTone := "amber"
		if strings.EqualFold(it.State, "closed") {
			badge = t(loc, "view.state_closed", nil)
			badgeTone = "muted"
		}
		items = append(items, map[string]any{
			"id":        fmt.Sprintf("issue-%d", it.Number),
			"kind":      "issue",
			"number":    it.Number,
			"title":     it.Title,
			"subtitle":  strings.Join(subParts, " · "),
			"badge":     badge,
			"badgeTone": badgeTone,
			"labels":    extractLabelNames(it.Labels, 3),
			"url":       it.HTMLURL,
		})
	}
	return []*pluginv1.ViewNode{
		{
			Id:        "gh-issue-list",
			Kind:      "list",
			ActionId:  "open_item",
			PropsJson: mustJSON(map[string]any{"items": items, "row_key": "id"}),
		},
	}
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

func (p *Plugin) computeUnboundDataRev(loc, slot, viewID string, hasToken bool) uint64 {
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
	if hasToken {
		write("tok:1")
	} else {
		write("tok:0")
	}
	rev := h.Sum64()
	if rev == 0 {
		return 1
	}
	return rev
}

func (p *Plugin) computeViewDataRev(
	loc string,
	slot, viewID string,
	target resolvedRepo,
	filterState string,
	hasToken bool,
	prs []ghPullRequest,
	prErr error,
	issues []ghIssue,
	issueErr error,
) uint64 {
	h := fnv.New64a()
	write := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	write(strconv.FormatUint(p.dataRev.Load(), 10))
	write("locale:" + pluginsdk.NormalizeLocale(loc))
	write(slot)
	write(viewID)
	write(target.Slug())
	write(target.Branch)
	write(target.Source)
	write(filterState)
	if hasToken {
		write("tok:1")
	} else {
		write("tok:0")
	}
	for _, c := range target.Candidates {
		write(c.Slug + "@" + c.Branch)
	}
	if prErr != nil {
		write("prErr:" + prErr.Error())
	} else {
		for _, pr := range prs {
			write(fmt.Sprintf("pr:%d:%s:%s", pr.Number, pr.State, pr.UpdatedAt))
		}
	}
	if issueErr != nil {
		write("issueErr:" + issueErr.Error())
	} else {
		for _, it := range issues {
			write(fmt.Sprintf("is:%d:%s:%s", it.Number, it.State, it.UpdatedAt))
		}
	}
	rev := h.Sum64()
	if rev == 0 {
		return 1
	}
	return rev
}

func prStateTone(pr *ghPullRequest) string {
	if pr == nil {
		return "muted"
	}
	if pr.Merged || pr.MergedAt != "" {
		return "primary"
	}
	if pr.Draft {
		return "muted"
	}
	if strings.EqualFold(pr.State, "open") {
		return "primary"
	}
	return "muted"
}

func filterStateLabel(loc, state string) string {
	switch normalizeFilterState(state) {
	case "closed":
		return t(loc, "view.filter_state_closed", nil)
	case "all":
		return t(loc, "view.filter_state_all", nil)
	default:
		return t(loc, "view.filter_state_open", nil)
	}
}

func filterStatLabels(loc, state string) (string, string) {
	switch normalizeFilterState(state) {
	case "closed":
		return t(loc, "view.stat_pr_closed", nil), t(loc, "view.stat_issue_closed", nil)
	case "all":
		return t(loc, "view.stat_pr_all", nil), t(loc, "view.stat_issue_all", nil)
	default:
		return t(loc, "view.stat_pr_open", nil), t(loc, "view.stat_issue_open", nil)
	}
}

func sheetFilterStatLabels(loc, state string) (string, string) {
	switch normalizeFilterState(state) {
	case "closed":
		return t(loc, "view.sheet_stat_pr_closed", nil), t(loc, "view.sheet_stat_issue_closed", nil)
	case "all":
		return t(loc, "view.sheet_stat_pr_all", nil), t(loc, "view.sheet_stat_issue_all", nil)
	default:
		return t(loc, "view.sheet_stat_pr_open", nil), t(loc, "view.sheet_stat_issue_open", nil)
	}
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

func parsePrefixedItemNumber(raw, prefix string) (int, bool) {
	s := strings.TrimSpace(raw)
	if !strings.HasPrefix(s, prefix) {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimPrefix(s, prefix))
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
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

func mustJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return "{}"
	}
	return string(raw)
}
