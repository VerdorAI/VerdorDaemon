package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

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

	overviewTabVisibleExpr = "state.detail_tab != 'changes' && state.detail_tab != 'commits' && state.detail_tab != 'checks'"
)

// GetView 构建幽篁无框 `chromeMode: "edge"` 声明式视图：
//   - 根列表（`view_id == ""` 或 `"main"`）：输出 36px `toolbar`、按需 `device_auth_card`、零延迟本地切换 `segmented`（`prs | issues | stacks | actions`）、
//     GitHub 风格限定词搜索框（留空默认展示当前会话看板已登记内容）与四类 `compact_list`；
//   - 详情与语境导航轨（`pr-*`、`issue-*`、`stack-*`、`run-*`、`commit-*` 及其 `:rail` 后缀）：严格按两栏主从结构输出左侧满铺审阅主画幅与右侧 280px 语境导航轨。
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
	customOAuthClientID := p.readCustomOAuthClientID(ctx, host)
	authSnap := p.currentDeviceAuthSnapshot()
	// 若未连接时发起的设备码会话仍残留，而外部入口（如市场凭据表单）已完成凭据写入，自动终止旧轮询并清空残留状态。
	if configured && authSnap.Status != "" && !authSnap.StartedWhenConfigured {
		p.replaceDeviceAuthSession(nil)
		authSnap = p.currentDeviceAuthSnapshot()
	}
	target, repoErr := p.resolveTargetRepo(ctx, host, "", "", "")
	ghHost := p.resolveGitHubHost(ctx, host)
	accountAvatar := ""
	if configured {
		if accountMeta != nil {
			if h := strings.TrimSpace(accountMeta.GetHost()); h != "" && strings.EqualFold(ghHost, defaultGitHubHost) {
				ghHost = h
			}
		}
		login := ""
		if accountMeta != nil {
			login = strings.TrimSpace(accountMeta.GetAccountLogin())
		}
		if login == "" {
			login = p.lookupAccountLoginCached(ctx, host, ghHost)
		}
		if login != "" {
			accountAvatar = p.lookupAccountAvatarCached(ctx, host, ghHost, login)
		} else {
			resolvedLogin, resolvedAvatar := p.resolveCurrentAccountIdentity(ctx, host, ghHost)
			if resolvedLogin != "" {
				login = resolvedLogin
			}
			if resolvedAvatar != "" {
				accountAvatar = resolvedAvatar
			}
		}
		if login != "" && (accountMeta == nil || strings.TrimSpace(accountMeta.GetAccountLogin()) == "") {
			cloned := &pluginv1.PluginAuthAccountMeta{
				AccountLogin: login,
				Host:         ghHost,
			}
			if accountMeta != nil {
				cloned.AuthMethod = accountMeta.GetAuthMethod()
				cloned.DisplayName = accountMeta.GetDisplayName()
				cloned.Scopes = append([]string(nil), accountMeta.GetScopes()...)
				cloned.UpdatedUnixMs = accountMeta.GetUpdatedUnixMs()
				if strings.TrimSpace(accountMeta.GetHost()) != "" {
					cloned.Host = accountMeta.GetHost()
				}
			}
			accountMeta = cloned
		}
	}
	if repoErr != nil {
		return &pluginv1.GetViewResponse{
			Document: p.buildUnboundEdgeDocument(loc, rawViewID, slot, ghHost, configured, accountMeta, authSnap, customOAuthClientID, accountAvatar),
		}, nil
	}

	filterState := p.readFilterState(ctx, host, target.settingScopeKey())
	// 蓝图零阻塞直出：不在此同步串行拉取 PR/Issue/Commit，改由前端激活分段按需触发 QueryData("repo:prs|issues|commits") 异步水合。
	return &pluginv1.GetViewResponse{
		Document: p.buildMainEdgeDocument(
			loc, rawViewID, target, filterState, configured, accountMeta, authSnap, customOAuthClientID, accountAvatar,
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

	case action == "use_gh_cli_auth" || action == "auth_use_gh_cli":
		return p.useGHCLIAuthAction(ctx, host, loc)

	case action == "save_oauth_client_id":
		return p.saveOAuthClientIDAction(ctx, host, loc, req)

	case action == "save_github_host":
		return p.saveGitHubHostAction(ctx, host, loc, req)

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
		// 同步返回 UpdatedDocument 的 refresh 动作不再额外广播冗余 RefreshView 异步效应，
		// 由客户端在消费本次响应时按同一刷新代次同步失效切片、刷新配对槽位与实况看板（避免双刷）。
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case action == "select_repo" || action == "bind_repo":
		slug := extractStringField(req.GetPayloadJson(), "value", "slug", "selectedRepo", "repo", "repoInput", "id")
		if slug == "" {
			slug = extractStringField(req.GetStateJson(), "repoInput", "selectedRepo", "repo")
		}
		if err := p.saveDefaultRepo(ctx, host, p.currentProjectOrDraftScopeKey(ctx, host), slug); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.invalidateHTTPCache()
		p.bumpDataRev()
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: "main", Slot: "compact", PageSize: req.GetPageSize(), Locale: loc})
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case action == "unbind_repo":
		if err := p.clearDefaultRepo(ctx, host, p.currentProjectOrDraftScopeKey(ctx, host)); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.invalidateHTTPCache()
		p.bumpDataRev()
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
		if err := p.saveFilterState(ctx, host, p.currentProjectOrDraftScopeKey(ctx, host), nextState); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.invalidateHTTPCache()
		p.bumpDataRev()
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

	case action == "rerun_workflow_run":
		return p.handleRerunWorkflowRunAction(ctx, host, loc, req)

	case action == "update_entity_reviewers":
		return p.handleUpdateEntityReviewersAction(ctx, host, loc, req)

	case action == "update_entity_assignees":
		return p.handleUpdateEntityAssigneesAction(ctx, host, loc, req)

	case action == "update_entity_labels":
		return p.handleUpdateEntityLabelsAction(ctx, host, loc, req)

	case action == "update_entity_milestone":
		return p.handleUpdateEntityMilestoneAction(ctx, host, loc, req)

	case action == "update_entity_content":
		return p.handleUpdateEntityContentAction(ctx, host, loc, req)

	case action == "update_entity_comment":
		return p.handleUpdateEntityCommentAction(ctx, host, loc, req)

	case action == "delete_entity_comment":
		return p.handleDeleteEntityCommentAction(ctx, host, loc, req)

	case action == "update_pr_review":
		return p.handleUpdatePullRequestReviewAction(ctx, host, loc, req)

	case action == "merge_pull_request":
		return p.handleMergePullRequestAction(ctx, host, loc, req)

	case action == "set_pull_request_draft":
		return p.handleSetPullRequestDraftAction(ctx, host, loc, req)

	case action == "set_entity_state":
		return p.handleSetEntityStateAction(ctx, host, loc, req)

	case action == "update_pull_request_branch":
		return p.handleUpdatePullRequestBranchAction(ctx, host, loc, req)

	case action == "link_development_issue":
		return p.handleLinkDevelopmentIssueAction(ctx, host, loc, req)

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
	customOAuthClientID string,
	accountAvatar string,
) *pluginv1.ViewDocument {
	defaultTab := "prs"

	var accountLogin string
	if configured && accountMeta != nil {
		accountLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
	}

	customHost := ""
	if h := strings.TrimSpace(target.WebHost()); h != "" && !strings.EqualFold(h, defaultGitHubHost) {
		customHost = h
	}
	state := map[string]any{
		"repo":            target.Slug(),
		"selectedRepo":    target.Slug(),
		"repoSource":      target.Source,
		"branch":          target.Branch,
		"tokenPresent":    configured,
		"accountLogin":    accountLogin,
		"root_tab":        defaultTab,
		"search_query":    defaultSearchQueryBoard,
		"auth_card_open":  authSnap.Visible,
		"githubHostInput": customHost,
	}

	// 刷新能力移交至头像弹出卡片内，顶栏右侧留白交给宿主收起态「GitHub / 标签页」切换按钮组。
	toolbarChildren := []*pluginv1.ViewNode{
		buildToolbarAccountButton(loc, configured, accountMeta, target.WebHost(), accountAvatar),
	}

	authCard := buildDeviceAuthCardNode(loc, authSnap, configured, accountMeta, target.WebHost(), customOAuthClientID, accountAvatar)
	hostConfigSection := buildGitHubHostConfigNode(loc)
	if !authSnap.Visible {
		authCard.VisibleWhen = "state.auth_card_open == true"
		hostConfigSection.VisibleWhen = "state.auth_card_open == true"
	}

	rootSegmented := &pluginv1.ViewNode{
		Id:         "gh-root-tabs",
		Kind:       "segmented",
		StateKey:   "root_tab",
		ClientOnly: true,
		PropsJson: mustJSON(map[string]any{
			"options": []map[string]any{
				{"value": "prs", "label": t(loc, "view.tab_prs", nil)},
				{"value": "issues", "label": t(loc, "view.tab_issues", nil)},
				{"value": "stacks", "label": t(loc, "view.tab_stacks", nil)},
				{"value": "actions", "label": t(loc, "view.tab_actions", nil)},
			},
		}),
	}

	filterBar := &pluginv1.ViewNode{
		Id:        "gh-filter-bar",
		Kind:      "stack",
		PropsJson: `{"direction":"col","compact":true,"flushTop":true}`,
		Children: []*pluginv1.ViewNode{
			{
				Id:         "gh-search-input",
				Kind:       "search",
				StateKey:   "search_query",
				ClientOnly: true,
				PropsJson:  mustJSON(buildGitHubSearchNodeProps(loc, accountLogin, target)),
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
		hostConfigSection,
		rootSegmented,
		filterBar,
		buildPRCompactListNode(loc),
		buildIssueCompactListNode(loc),
		buildStackCompactListNode(loc),
		buildActionCompactListNode(loc),
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev: p.computeMainDataRev(
			loc, viewID, target, filterState, configured, accountMeta, authSnap, customOAuthClientID,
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
	customOAuthClientID string,
	accountAvatar string,
) *pluginv1.ViewDocument {
	var accountLogin string
	if configured && accountMeta != nil {
		accountLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
	}
	authCard := buildDeviceAuthCardNode(loc, authSnap, configured, accountMeta, ghHost, customOAuthClientID, accountAvatar)
	hostConfigSection := buildGitHubHostConfigNode(loc)
	if !authSnap.Visible {
		authCard.VisibleWhen = "state.auth_card_open == true"
		hostConfigSection.VisibleWhen = "state.auth_card_open == true"
	}

	customHost := ""
	if h := strings.TrimSpace(ghHost); h != "" && !strings.EqualFold(h, defaultGitHubHost) {
		customHost = h
	}
	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeUnboundDataRev(loc, slot, viewID, configured, accountMeta, authSnap, customOAuthClientID),
		StateJson: mustJSON(map[string]any{
			"tokenPresent":    configured,
			"accountLogin":    accountLogin,
			"slot":            slot,
			"auth_card_open":  authSnap.Visible,
			"githubHostInput": customHost,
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
						buildToolbarAccountButton(loc, configured, accountMeta, ghHost, accountAvatar),
					},
				},
				authCard,
				hostConfigSection,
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

// buildGitHubHostConfigNode 构建自建 GitHub Enterprise 主机名配置行（绑定 `save_github_host`，design/0102 §3.1）。
func buildGitHubHostConfigNode(loc string) *pluginv1.ViewNode {
	return &pluginv1.ViewNode{
		Id:        "gh-enterprise-host-config",
		Kind:      "stack",
		Surface:   "card",
		PropsJson: `{"direction":"col","compact":true}`,
		Children: []*pluginv1.ViewNode{
			{
				Id:        "gh-enterprise-host-input",
				Kind:      "input",
				Label:     t(loc, "auth.github_host_label", nil),
				StateKey:  "githubHostInput",
				PropsJson: mustJSON(map[string]string{"placeholder": t(loc, "auth.github_host_placeholder", nil)}),
			},
			{
				Id:       "gh-enterprise-host-save-btn",
				Kind:     "button",
				Label:    t(loc, "auth.github_host_save_btn", nil),
				ActionId: "save_github_host",
				Tone:     "default",
			},
		},
	}
}

func buildToolbarAccountButton(loc string, configured bool, accountMeta *pluginv1.PluginAuthAccountMeta, defaultHost, accountAvatar string) *pluginv1.ViewNode {
	if configured {
		var (
			accountLogin string
			authMethod   string
			ghHost       = strings.TrimSpace(defaultHost)
		)
		if accountMeta != nil {
			accountLogin = strings.TrimSpace(accountMeta.GetAccountLogin())
			authMethod = strings.TrimSpace(accountMeta.GetAuthMethod())
			if h := strings.TrimSpace(accountMeta.GetHost()); h != "" {
				ghHost = normalizeGitHubHostname(h)
			}
		}
		if ghHost == "" {
			ghHost = defaultGitHubHost
		}
		// 顶栏头像旁仅展示真实账号名，绝不回落展示「已连接」；尚无登录名时留空由头像占位，待异步补全后自动显现。
		label := ""
		if accountLogin != "" {
			label = "@" + accountLogin
		}
		props := map[string]any{
			"avatarResolveDataKey": "avatars:resolve",
			"avatarResolveTarget":  avatarAccountSelfToken,
			"accountCardDataKey":   "account:profile",
			"accountLogin":         accountLogin,
			"accountHost":          ghHost,
			"authMethod":           authMethod,
			"authMethodLabel":      formatAuthMethodLabel(loc, authMethod),
			"refreshActionId":      "refresh",
			"refreshLabel":         t(loc, "view.refresh_btn", nil),
			"disconnectActionId":   "disconnect_auth",
			"disconnectLabel":      t(loc, "auth.disconnect_btn", nil),
		}
		if accountLogin != "" {
			props["profileWebUrl"] = fmt.Sprintf("https://%s/%s", ghHost, url.PathEscape(accountLogin))
		}
		if trimmed := strings.TrimSpace(accountAvatar); trimmed != "" {
			props["avatarDataUrl"] = trimmed
		}
		return &pluginv1.ViewNode{
			Id:        "gh-account-btn",
			Kind:      "button",
			Label:     label,
			ActionId:  "toggle_auth_card",
			Tone:      "default",
			PropsJson: mustJSON(props),
		}
	}
	return &pluginv1.ViewNode{
		Id:       "gh-connect-btn",
		Kind:     "button",
		Label:    t(loc, "view.connect_account_btn", nil),
		ActionId: "toggle_auth_card",
		Tone:     "primary",
	}
}

func buildPRCompactItems(loc string, target resolvedRepo, prs []ghPullRequest) []map[string]any {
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
			"authorAvatar":  pr.User.AvatarURL,
			"branch":        pr.Head.Ref,
			"head":          pr.Head.Ref,
			"base":          pr.Base.Ref,
			"updatedAt":     canonicalISO8601(pr.UpdatedAt),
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
	return items
}

func buildPRCompactListNode(loc string) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab != 'issues' && state.root_tab != 'stacks' && state.root_tab != 'actions'"
	props := map[string]any{
		"row_key":              "id",
		"filterStateKey":       "search_query",
		"remoteSearchParamKey": "q",
		"sessionScoped":        true,
		"localFilterFields":    []string{"title", "subtitle", "number", "author", "branch"},
		"emptyText":            t(loc, "view.pr_empty_compact", nil),
		"emptyQuickFilters":    buildEmptyQuickFilters(loc, "prs"),
		"avatarResolveDataKey": "avatars:resolve",
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-pr-list",
		Kind:                "compact_list",
		DataKey:             "repo:prs",
		ClientOnly:          true,
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"pr-{{repo}}#{{number}}","titleTemplate":"#{{number}} {{title}}","subtitleTemplate":"{{head}} → {{base}}","skeletonKind":"code_review"}`,
		PropsJson:           mustJSON(props),
	}
}

func buildIssueCompactItems(loc string, target resolvedRepo, issues []ghIssue) []map[string]any {
	slug := target.Slug()
	items := make([]map[string]any, 0, len(issues))
	for _, it := range issues {
		openViewID := formatIssueViewID(slug, it.Number)
		canonical := firstNonEmpty(it.HTMLURL, fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, it.Number))
		isClosed := strings.EqualFold(it.State, "closed")
		icon := "issue-open"
		tone := "primary"
		badge := t(loc, "view.state_open", nil)
		rawState := "open"
		if isClosed {
			reason := strings.ToLower(strings.TrimSpace(it.StateReason))
			if reason == "not_planned" || reason == "duplicate" {
				icon = "issue-not-planned"
				tone = "muted"
			} else {
				icon = "issue-closed"
				tone = "default"
			}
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
			"authorAvatar":  it.User.AvatarURL,
			"branch":        "",
			"updatedAt":     canonicalISO8601(it.UpdatedAt),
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
	return items
}

func buildIssueCompactListNode(loc string) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab == 'issues'"
	props := map[string]any{
		"row_key":              "id",
		"filterStateKey":       "search_query",
		"remoteSearchParamKey": "q",
		"sessionScoped":        true,
		"localFilterFields":    []string{"title", "subtitle", "number", "author", "branch"},
		"emptyText":            t(loc, "view.issue_empty_compact", nil),
		"emptyQuickFilters":    buildEmptyQuickFilters(loc, "issues"),
		"avatarResolveDataKey": "avatars:resolve",
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-issue-list",
		Kind:                "compact_list",
		DataKey:             "repo:issues",
		ClientOnly:          true,
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"issue-{{repo}}#{{number}}","titleTemplate":"#{{number}} {{title}}","subtitleTemplate":"{{repo}} · Issue","skeletonKind":"document"}`,
		PropsJson:           mustJSON(props),
	}
}

func buildCommitCompactItems(loc string, target resolvedRepo, commits []unifiedCommitItem) []map[string]any {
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
			"authorAvatar":  c.AuthorAvatar,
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
	return items
}

func buildCommitCompactListNode(loc string, target resolvedRepo) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab == 'commits'"
	props := map[string]any{
		"row_key":              "id",
		"filterStateKey":       "search_query",
		"remoteSearchParamKey": "q",
		"sessionScoped":        true,
		"localFilterFields":    []string{"title", "subtitle", "number", "author", "branch"},
		"emptyText":            t(loc, "view.commit_empty_compact", nil),
		"emptyQuickFilters":    buildEmptyQuickFilters(loc, "commits"),
		"avatarResolveDataKey": "avatars:resolve",
	}
	if slug := target.Slug(); slug != "" {
		props["dataParams"] = map[string]string{"repo": slug}
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-commit-list",
		Kind:                "compact_list",
		DataKey:             "repo:commits",
		ClientOnly:          true,
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"commit-{{repo}}@{{sha}}","titleTemplate":"@{{shortSha}} {{title}}","subtitleTemplate":"{{repo}} · {{author}}","skeletonKind":"code_review"}`,
		PropsJson:           mustJSON(props),
	}
}

// ==============================
// 私有严格两栏详情 Sheet 与 :rail 语境导航轨构建
// ==============================

type detailViewRoute struct {
	Kind   string // "pr" | "issue" | "commit" | "stack" | "run"
	Owner  string
	Repo   string
	Number int
	RunID  int64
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

	case strings.HasPrefix(s, "stack-"):
		rest := strings.TrimPrefix(s, "stack-")
		if hashIdx := strings.IndexByte(rest, '#'); hashIdx > 0 {
			o, r, ok := splitRepoSlug(rest[:hashIdx])
			num, err := strconv.Atoi(rest[hashIdx+1:])
			if ok && err == nil && num > 0 {
				return detailViewRoute{Kind: "stack", Owner: o, Repo: r, Number: num, IsRail: isRail}, true
			}
		} else if num, err := strconv.Atoi(rest); err == nil && num > 0 {
			return detailViewRoute{Kind: "stack", Number: num, IsRail: isRail}, true
		}

	case strings.HasPrefix(s, "run-"):
		rest := strings.TrimPrefix(s, "run-")
		if hashIdx := strings.IndexByte(rest, '#'); hashIdx > 0 {
			o, r, ok := splitRepoSlug(rest[:hashIdx])
			runID, err := strconv.ParseInt(rest[hashIdx+1:], 10, 64)
			if ok && err == nil && runID > 0 {
				return detailViewRoute{Kind: "run", Owner: o, Repo: r, RunID: runID, IsRail: isRail}, true
			}
		} else if runID, err := strconv.ParseInt(rest, 10, 64); err == nil && runID > 0 {
			return detailViewRoute{Kind: "run", RunID: runID, IsRail: isRail}, true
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
		isCrossRepo := target.Slug() != "" && !strings.EqualFold(defaultTarget.Slug(), target.Slug())
		// 详情两栏骨架零网络阻塞秒出：PR 文件/提交/评论/检查均由可见原语按需触发独立 QueryData 切片水合。
		if route.IsRail {
			return p.buildPRRailDocument(loc, requestedViewID, target, route.Number, isCrossRepo), nil
		}
		return p.buildPRSheetDocument(loc, requestedViewID, target, route.Number, isCrossRepo), nil

	case "issue":
		target, err := p.resolveTargetRepo(ctx, host, route.Owner, route.Repo, "")
		if err != nil {
			return nil, err
		}
		isCrossRepo := target.Slug() != "" && !strings.EqualFold(defaultTarget.Slug(), target.Slug())
		if route.IsRail {
			return p.buildIssueRailDocument(loc, requestedViewID, target, route.Number, isCrossRepo), nil
		}
		return p.buildIssueSheetDocument(loc, requestedViewID, target, route.Number, isCrossRepo), nil

	case "stack":
		target, err := p.resolveTargetRepo(ctx, host, route.Owner, route.Repo, "")
		if err != nil {
			return nil, err
		}
		isCrossRepo := target.Slug() != "" && !strings.EqualFold(defaultTarget.Slug(), target.Slug())
		if route.IsRail {
			return p.buildStackRailDocument(loc, requestedViewID, target, route.Number, isCrossRepo), nil
		}
		return p.buildStackSheetDocument(loc, requestedViewID, target, route.Number, isCrossRepo), nil

	case "run":
		target, err := p.resolveTargetRepo(ctx, host, route.Owner, route.Repo, "")
		if err != nil {
			return nil, err
		}
		isCrossRepo := target.Slug() != "" && !strings.EqualFold(defaultTarget.Slug(), target.Slug())
		if route.IsRail {
			return p.buildRunRailDocument(loc, requestedViewID, target, route.RunID, isCrossRepo), nil
		}
		return p.buildRunSheetDocument(loc, requestedViewID, target, route.RunID, isCrossRepo), nil

	case "commit":
		target, err := p.resolveTargetRepoOrLocalMount(ctx, host, route.Owner, route.Repo, "")
		if err != nil {
			return nil, err
		}
		isCrossRepo := target.Slug() != "" && !strings.EqualFold(defaultTarget.Slug(), target.Slug())
		// Commit 两栏骨架零 git 子进程阻塞秒出：左侧 diff_viewer 与右侧 file_tree 共享同一 commit:<sha>:files 切片。
		if route.IsRail {
			return p.buildCommitRailDocument(loc, requestedViewID, target, route.SHA, isCrossRepo), nil
		}
		return p.buildCommitSheetDocument(loc, requestedViewID, target, route.SHA, isCrossRepo), nil

	default:
		return nil, errors.New(t(loc, "view.err_unknown_item", nil))
	}
}

func (p *Plugin) buildPRRailDocument(loc, viewID string, target resolvedRepo, number int, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	filesDataKey := formatPRSliceDataKey(slug, number, "files")
	checksDataKey := formatPRSliceDataKey(slug, number, "checks")
	discussionDataKey := formatPRSliceDataKey(slug, number, "discussion")

	detailPolling := map[string]any{
		"enabled":       true,
		"intervalMs":    defaultOpenEntityPollMs,
		"minIntervalMs": activeChecksPollIntervalMs,
	}
	fileTreeProps := map[string]any{
		"repo":    slug,
		"number":  number,
		"polling": detailPolling,
	}
	checkListProps := map[string]any{
		"repo":    slug,
		"number":  number,
		"polling": detailPolling,
	}
	if isCrossRepo {
		dataParams := map[string]string{"repo": slug}
		fileTreeProps["dataParams"] = dataParams
		checkListProps["dataParams"] = dataParams
	}

	prWebURL := fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, number)

	sidebarProps := map[string]any{
		"entityKind":              "pr",
		"repo":                    slug,
		"number":                  number,
		"url":                     prWebURL,
		"overviewDataKey":         formatPRSliceDataKey(slug, number, "overview"),
		"lazyTimeline":            true,
		"quoteActionId":           fmt.Sprintf("quote_pr:%d", number),
		"quoteLabel":              t(loc, "view.quote_to_chat_btn", nil),
		"openWebLabel":            t(loc, "view.open_in_github_btn", nil),
		"reviewSubmitActionId":    "submit_pr_review_comments",
		"reviewSubmitLabel":       t(loc, "view.submit_review_btn", nil),
		"avatarResolveDataKey":    "avatars:resolve",
		"metadataOptionsDataKey":  fmt.Sprintf("repo:%s:metadata_options", slug),
		"updateReviewersActionId": "update_entity_reviewers",
		"updateAssigneesActionId": "update_entity_assignees",
		"updateLabelsActionId":    "update_entity_labels",
		"updateMilestoneActionId": "update_entity_milestone",
		"linkIssueActionId":       "link_development_issue",
		"mergeActionId":           "merge_pull_request",
		"toggleDraftActionId":     "set_pull_request_draft",
		"setStateActionId":        "set_entity_state",
		"updateBranchActionId":    "update_pull_request_branch",
		"openItemActionId":        "open_item",
		"polling":                 detailPolling,
	}
	if isCrossRepo {
		sidebarProps["dataParams"] = map[string]string{"repo": slug}
	}

	moreActionsProps := map[string]any{
		"icon":                "more-horizontal",
		"iconOnly":            true,
		"entityActionsMenu":   true,
		"entityKind":          "pr",
		"repo":                slug,
		"number":              number,
		"lazyTimeline":        true,
		"refreshActionId":     "refresh",
		"refreshLabel":        t(loc, "view.refresh_btn", nil),
		"toggleDraftActionId": "set_pull_request_draft",
		"setStateActionId":    "set_entity_state",
	}
	if isCrossRepo {
		moreActionsProps["dataParams"] = map[string]string{"repo": slug}
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, viewID, slug, strconv.Itoa(number)),
		StateJson: mustJSON(map[string]any{
			"repo":       slug,
			"number":     number,
			"detail_tab": "overview",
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
							Id:        "gh-entity-more-btn",
							Kind:      "button",
							Label:     t(loc, "view.more_actions_btn", nil),
							DataKey:   discussionDataKey,
							Tone:      "default",
							PropsJson: mustJSON(moreActionsProps),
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
							{"value": "overview", "label": t(loc, "view.detail_tab_overview", nil)},
							{"value": "changes", "label": t(loc, "view.detail_tab_changes", nil)},
							{"value": "commits", "label": t(loc, "view.detail_tab_commits", nil)},
							{"value": "checks", "label": t(loc, "view.detail_tab_checks", nil)},
						},
					}),
				},
				{
					Id:   "gh-pr-detail-tabs-divider",
					Kind: "divider",
				},
				{
					Id:          "gh-pr-comments-rail-meta",
					Kind:        "entity_sidebar",
					DataKey:     discussionDataKey,
					ClientOnly:  true,
					VisibleWhen: overviewTabVisibleExpr,
					PropsJson:   mustJSON(sidebarProps),
				},
				{
					Id:           "gh-pr-file-tree",
					Kind:         "file_tree",
					DataKey:      filesDataKey,
					StateKey:     "active_file",
					ClientOnly:   true,
					LinkTargetId: "pr-diff-viewer",
					VisibleWhen:  "state.detail_tab == 'changes'",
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
							Text:  fmt.Sprintf("%s#%d", slug, number),
							Tone:  "muted",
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

func (p *Plugin) buildPRSheetDocument(loc, viewID string, target resolvedRepo, number int, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	filesDataKey := formatPRSliceDataKey(slug, number, "files")
	commitsDataKey := formatPRSliceDataKey(slug, number, "commits")
	discussionDataKey := formatPRSliceDataKey(slug, number, "discussion")
	checksDataKey := formatPRSliceDataKey(slug, number, "checks")

	detailPolling := map[string]any{
		"enabled":       true,
		"intervalMs":    defaultOpenEntityPollMs,
		"minIntervalMs": activeChecksPollIntervalMs,
	}
	diffProps := map[string]any{
		"mountId":              target.MountID,
		"allowReview":          true,
		"allowInlineComment":   true,
		"reviewActionId":       "submit_pr_review_comments",
		"reviewSubmitActionId": "submit_pr_review_comments",
		"targetNumber":         number,
		"repo":                 slug,
		"avatarResolveDataKey": "avatars:resolve",
		"imageResolveDataKey":  "images:resolve",
		"polling":              detailPolling,
	}
	gitGraphProps := map[string]any{
		"mode":                 "mirrored",
		"drillActionId":        "drill_commit",
		"openViewIdPrefix":     fmt.Sprintf("commit-%s@", slug),
		"avatarResolveDataKey": "avatars:resolve",
		"polling":              detailPolling,
	}
	discussionProps := map[string]any{
		"entityKind":           "pr",
		"repo":                 slug,
		"number":               number,
		"bodyTitle":            "",
		"overviewDataKey":      formatPRSliceDataKey(slug, number, "overview"),
		"timelinePageDataKey":  formatPRSliceDataKey(slug, number, "timeline"),
		"lazyTimeline":         true,
		"timelineChunkSize":    16,
		"replyPlaceholder":     t(loc, "view.reply_placeholder", nil),
		"replySubmitLabel":     t(loc, "view.reply_submit_btn", nil),
		"replyActionId":         "reply_issue_or_pr",
		"editContentActionId":   "update_entity_content",
		"editCommentActionId":   "update_entity_comment",
		"deleteCommentActionId": "delete_entity_comment",
		"editReviewActionId":     "update_pr_review",
		"mergeActionId":          "merge_pull_request",
		"updateBranchActionId":   "update_pull_request_branch",
		"toggleDraftActionId":    "set_pull_request_draft",
		"avatarResolveDataKey":   "avatars:resolve",
		"imageResolveDataKey":    "images:resolve",
		"userHovercardDataKey":   "user:hovercard",
		"entityHovercardDataKey": "entity:hovercard",
		"diffTabStateKey":        "detail_tab",
		"diffTabValue":           "changes",
		"checksTabValue":         "checks",
		"diffFileStateKey":       "active_file",
		"diffTargetId":         "pr-diff-viewer",
		"commitViewIdPrefix":   fmt.Sprintf("commit-%s@", slug),
		"commitDrillActionId":  "drill_commit",
		"openItemActionId":     "open_item",
		"polling":              detailPolling,
		"replyPayload": map[string]any{
			"repo":   slug,
			"kind":   "pr",
			"number": number,
		},
	}
	prWebURL := fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, number)
	checksDetailProps := map[string]any{
		"repo":             slug,
		"number":           number,
		"variant":          "workbench",
		"logDataKeyPrefix": fmt.Sprintf("pr:%s#%d:check_log:", slug, number),
		"rerunActionId":    "rerun_workflow_run",
		"webUrl":           prWebURL + "/checks",
		"polling":          detailPolling,
	}
	if isCrossRepo {
		dataParams := map[string]string{"repo": slug}
		diffProps["dataParams"] = dataParams
		gitGraphProps["dataParams"] = dataParams
		discussionProps["dataParams"] = dataParams
		checksDetailProps["dataParams"] = dataParams
	}

	checkActions := []*pluginv1.ViewNode{
		{
			Id:                "gh-pr-checks-open-web",
			Kind:              "button",
			Label:             t(loc, "view.open_in_github_btn", nil),
			ActionId:          "open_pr_checks_web",
			ActionKind:        "open_link",
			ActionPayloadJson: mustJSON(map[string]string{"url": prWebURL + "/checks"}),
			Tone:              "default",
		},
	}

	canonicalViewID := firstNonEmpty(viewID, formatPRViewID(slug, number))
	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, canonicalViewID, slug, strconv.Itoa(number)),
		Title:        fmt.Sprintf("#%d", number),
		Subtitle:     slug,
		StateJson: mustJSON(map[string]any{
			"repo":           slug,
			"number":         number,
			"selectedItemId": canonicalViewID,
			"detail_tab":     "overview",
		}),
		Root: &pluginv1.ViewNode{
			Id:        "gh-pr-sheet-root",
			Kind:      "stack",
			Surface:   "base",
			PropsJson: mustJSON(map[string]any{"imageResolveDataKey": "images:resolve"}),
			Children: []*pluginv1.ViewNode{
				{
					Id:          "pr-comment-thread",
					Kind:        "comment_thread",
					DataKey:     discussionDataKey,
					VisibleWhen: overviewTabVisibleExpr,
					PropsJson:   mustJSON(discussionProps),
				},
				{
					Id:          "pr-diff-viewer",
					Kind:        "diff_viewer",
					DataKey:     filesDataKey,
					StateKey:    "active_file",
					VisibleWhen: "state.detail_tab == 'changes'",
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
					Id:          "pr-checks-canvas",
					Kind:        "stack",
					VisibleWhen: "state.detail_tab == 'checks'",
					Children: []*pluginv1.ViewNode{
						{
							Id:       "gh-pr-checks-toolbar",
							Kind:     "toolbar",
							Label:    t(loc, "view.detail_tab_checks", nil),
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
	isCrossRepo bool,
) *pluginv1.ViewDocument {
	shaKey := strings.TrimSpace(requestedSHA)
	if shaKey == "" {
		shaKey = "HEAD"
	}
	dataKey := formatCommitSliceDataKey(target.Slug(), shaKey, "files")
	treeProps := map[string]any{
		"repo": target.Slug(),
		"sha":  shaKey,
	}
	if isCrossRepo && target.Slug() != "" {
		treeProps["dataParams"] = map[string]string{"repo": target.Slug()}
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: commitViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, viewID, target.Slug(), shaKey),
		StateJson: mustJSON(map[string]any{
			"repo": target.Slug(),
			"sha":  shaKey,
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
							Text: "@" + shortCommitSHA(shaKey),
							Tone: "default",
						},
						{
							Id:        "gh-refresh-btn",
							Kind:      "button",
							Label:     t(loc, "view.refresh_btn", nil),
							ActionId:  "refresh",
							Tone:      "default",
							PropsJson: `{"icon":"refresh-cw","iconOnly":true}`,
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
	isCrossRepo bool,
) *pluginv1.ViewDocument {
	shaKey := strings.TrimSpace(requestedSHA)
	if shaKey == "" {
		shaKey = "HEAD"
	}
	dataKey := formatCommitSliceDataKey(target.Slug(), shaKey, "files")
	diffProps := map[string]any{
		"mountId":            target.MountID,
		"allowReview":        false,
		"allowInlineComment": false,
		"repo":               target.Slug(),
	}
	if isCrossRepo && target.Slug() != "" {
		diffProps["dataParams"] = map[string]string{"repo": target.Slug()}
	}

	canonicalViewID := firstNonEmpty(viewID, formatCommitViewID(target.Slug(), shaKey))
	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: commitViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, canonicalViewID, target.Slug(), shaKey),
		Title:        "@" + shortCommitSHA(shaKey),
		Subtitle:     firstNonEmpty(target.Slug(), target.MountAlias),
		StateJson: mustJSON(map[string]any{
			"repo":           target.Slug(),
			"sha":            shaKey,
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

func (p *Plugin) buildIssueRailDocument(loc, viewID string, target resolvedRepo, number int, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	discussionDataKey := formatIssueSliceDataKey(slug, number, "discussion")
	webURL := fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, number)
	detailPolling := map[string]any{
		"enabled":       true,
		"intervalMs":    defaultOpenEntityPollMs,
		"minIntervalMs": activeChecksPollIntervalMs,
	}
	sidebarProps := map[string]any{
		"entityKind":              "issue",
		"repo":                    slug,
		"number":                  number,
		"url":                     webURL,
		"overviewDataKey":         formatIssueSliceDataKey(slug, number, "overview"),
		"lazyTimeline":            true,
		"quoteActionId":           fmt.Sprintf("quote_issue:%d", number),
		"quoteLabel":              t(loc, "view.quote_to_chat_btn", nil),
		"openWebLabel":            t(loc, "view.open_in_github_btn", nil),
		"avatarResolveDataKey":    "avatars:resolve",
		"metadataOptionsDataKey":  fmt.Sprintf("repo:%s:metadata_options", slug),
		"updateAssigneesActionId": "update_entity_assignees",
		"updateLabelsActionId":    "update_entity_labels",
		"updateMilestoneActionId": "update_entity_milestone",
		"setStateActionId":        "set_entity_state",
		"openItemActionId":        "open_item",
		"polling":                 detailPolling,
	}
	if isCrossRepo {
		sidebarProps["dataParams"] = map[string]string{"repo": slug}
	}

	moreActionsProps := map[string]any{
		"icon":              "more-horizontal",
		"iconOnly":          true,
		"entityActionsMenu": true,
		"entityKind":        "issue",
		"repo":              slug,
		"number":            number,
		"lazyTimeline":      true,
		"refreshActionId":   "refresh",
		"refreshLabel":      t(loc, "view.refresh_btn", nil),
		"setStateActionId":  "set_entity_state",
	}
	if isCrossRepo {
		moreActionsProps["dataParams"] = map[string]string{"repo": slug}
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, viewID, slug, strconv.Itoa(number)),
		StateJson: mustJSON(map[string]any{
			"repo":   slug,
			"number": number,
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
							Id:        "gh-entity-more-btn",
							Kind:      "button",
							Label:     t(loc, "view.more_actions_btn", nil),
							DataKey:   discussionDataKey,
							Tone:      "default",
							PropsJson: mustJSON(moreActionsProps),
						},
					},
				},
				{
					Id:         "gh-issue-meta-kv",
					Kind:       "entity_sidebar",
					DataKey:    discussionDataKey,
					ClientOnly: true,
					PropsJson:  mustJSON(sidebarProps),
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildIssueSheetDocument(loc, viewID string, target resolvedRepo, number int, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	canonicalViewID := firstNonEmpty(viewID, formatIssueViewID(slug, number))
	discussionDataKey := formatIssueSliceDataKey(slug, number, "discussion")
	props := map[string]any{
		"entityKind":           "issue",
		"repo":                 slug,
		"number":               number,
		"bodyTitle":            "",
		"overviewDataKey":      formatIssueSliceDataKey(slug, number, "overview"),
		"timelinePageDataKey":  formatIssueSliceDataKey(slug, number, "timeline"),
		"lazyTimeline":         true,
		"timelineChunkSize":    16,
		"replyPlaceholder":     t(loc, "view.reply_placeholder", nil),
		"replySubmitLabel":     t(loc, "view.reply_submit_btn", nil),
		"replyActionId":         "reply_issue_or_pr",
		"editContentActionId":   "update_entity_content",
		"editCommentActionId":   "update_entity_comment",
		"deleteCommentActionId":  "delete_entity_comment",
		"avatarResolveDataKey":   "avatars:resolve",
		"imageResolveDataKey":    "images:resolve",
		"userHovercardDataKey":   "user:hovercard",
		"entityHovercardDataKey": "entity:hovercard",
		"commitViewIdPrefix":     fmt.Sprintf("commit-%s@", slug),
		"commitDrillActionId":  "drill_commit",
		"openItemActionId":     "open_item",
		"polling": map[string]any{
			"enabled":       true,
			"intervalMs":    defaultOpenEntityPollMs,
			"minIntervalMs": activeChecksPollIntervalMs,
		},
		"replyPayload": map[string]any{
			"repo":   slug,
			"kind":   "issue",
			"number": number,
		},
	}
	if isCrossRepo {
		props["dataParams"] = map[string]string{"repo": slug}
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, canonicalViewID, slug, strconv.Itoa(number)),
		Title:        fmt.Sprintf("#%d", number),
		Subtitle:     slug + " · Issue",
		StateJson: mustJSON(map[string]any{
			"repo":           slug,
			"number":         number,
			"selectedItemId": canonicalViewID,
		}),
		Root: &pluginv1.ViewNode{
			Id:        "issue-comment-thread",
			Kind:      "comment_thread",
			DataKey:   discussionDataKey,
			PropsJson: mustJSON(props),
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
	toast := t(loc, "view.toast_replied", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	})
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	p.trackCommentedIssueOrPRWithoutNotify(ctx, host, req.GetSessionId(), target, num, created.HTMLURL)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, toast, true)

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

func normalizeReviewSide(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "LEFT", "DELETIONS":
		return "LEFT"
	default:
		return "RIGHT"
	}
}

func (p *Plugin) handleSubmitPRReviewCommentsAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	type reviewCommentInput struct {
		Path      string `json:"path"`
		Line      int    `json:"line"`
		StartLine int    `json:"startLine"`
		Side      string `json:"side"`
		StartSide string `json:"startSide"`
		Body      string `json:"body"`
	}
	var in struct {
		Event     string               `json:"event"`
		Comments  []reviewCommentInput `json:"comments"`
		Path      string               `json:"path"`
		Line      int                  `json:"line"`
		StartLine int                  `json:"startLine"`
		Side      string               `json:"side"`
		StartSide string               `json:"startSide"`
		Body      string               `json:"body"`
	}
	if rawPayload := strings.TrimSpace(req.GetPayloadJson()); rawPayload != "" {
		if err := json.Unmarshal([]byte(rawPayload), &in); err != nil {
			msg := "审阅参数格式无效，请检查提交内容后重试"
			if pluginsdk.NormalizeLocale(loc) == pluginsdk.LocaleEnUS {
				msg = "Invalid review submission payload; please retry"
			}
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: msg}, nil
		}
	}

	event := strings.ToUpper(strings.TrimSpace(in.Event))
	switch event {
	case "APPROVE", "REQUEST_CHANGES", "COMMENT":
	default:
		event = "COMMENT"
	}

	reviewBody := ""
	if len(in.Comments) == 0 && strings.TrimSpace(in.Path) != "" && strings.TrimSpace(in.Body) != "" {
		in.Comments = append(in.Comments, reviewCommentInput{
			Path:      in.Path,
			Line:      max(in.Line, 1),
			StartLine: in.StartLine,
			Side:      in.Side,
			StartSide: in.StartSide,
			Body:      in.Body,
		})
	} else {
		reviewBody = strings.TrimSpace(in.Body)
	}

	reviewComments := make([]map[string]any, 0, len(in.Comments))
	for _, c := range in.Comments {
		fp := strings.TrimSpace(c.Path)
		bd := strings.TrimSpace(c.Body)
		if fp == "" || bd == "" {
			continue
		}
		side := normalizeReviewSide(c.Side)
		endLine := max(c.Line, 1)
		startLine := c.StartLine
		var (
			hasStart  bool
			startSide string
		)
		if startLine > 0 {
			startSide = side
			if strings.TrimSpace(c.StartSide) != "" {
				startSide = normalizeReviewSide(c.StartSide)
			}
			if startSide != side {
				// 跨增删侧（LEFT ↔ RIGHT）：新旧行号分属不同坐标系，只要起止行均 > 0 即透传 start_line 与 start_side。
				if endLine > 0 {
					hasStart = true
				}
			} else {
				// 同侧多行：反向选区自动交换起止行号；同侧起止行相同则退化为单行批注。
				if startLine > endLine {
					startLine, endLine = endLine, startLine
				}
				if startLine < endLine {
					hasStart = true
				}
			}
		}
		entry := map[string]any{
			"path": fp,
			"line": endLine,
			"side": side,
			"body": bd,
		}
		if hasStart {
			entry["start_line"] = startLine
			entry["start_side"] = startSide
		}
		reviewComments = append(reviewComments, entry)
	}
	// GitHub REST API 约定：APPROVE 允许空总结与 0 行级批注直接批准；COMMENT / REQUEST_CHANGES 须提供总结语或至少 1 条行级批注。
	if event != "APPROVE" && reviewBody == "" && len(reviewComments) == 0 {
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
		"event": event,
	}
	if reviewBody != "" {
		payload["body"] = reviewBody
	}
	if len(reviewComments) > 0 {
		payload["comments"] = reviewComments
	}
	if pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num); pErr == nil && pr != nil && pr.Head.SHA != "" {
		payload["commit_id"] = pr.Head.SHA
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/reviews", num), nil)
	if err := p.githubPostPath(ctx, host, apiPath, payload, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	p.invalidateHTTPCache()
	toastVars := map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
		"count":  strconv.Itoa(len(reviewComments)),
	}
	var toast string
	switch event {
	case "APPROVE":
		toast = t(loc, "view.toast_review_approved", toastVars)
	case "REQUEST_CHANGES":
		toast = t(loc, "view.toast_review_changes_requested", toastVars)
	default:
		if len(reviewComments) > 0 {
			toast = t(loc, "view.toast_review_submitted", toastVars)
		} else {
			toast = t(loc, "view.toast_review_commented", toastVars)
		}
	}
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	p.trackPRByNumberWithoutNotify(ctx, host, req.GetSessionId(), target, num)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, toast, true)
	return &pluginv1.InvokeActionResponse{
		Ok: true,
		ResultJson: mustJSON(map[string]any{
			"event":     event,
			"submitted": len(reviewComments),
		}),
	}, nil
}

func (p *Plugin) handleRerunWorkflowRunAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	runID := extractInt64Field(req.GetPayloadJson(), "runId", "run_id", "workflowRunId")
	if runID <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "checks.err_missing_run_id", nil)}, nil
	}
	failedOnly := extractBoolField(req.GetPayloadJson(), "failedOnly", "failed_only")
	repoSlug := p.extractActionRepoSlug(ctx, host, req)
	owner, repo, _ := splitRepoSlug(repoSlug)
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	suffix := fmt.Sprintf("/actions/runs/%d/rerun", runID)
	if failedOnly {
		suffix = fmt.Sprintf("/actions/runs/%d/rerun-failed-jobs", runID)
	}
	apiPath := buildRepoPath(target.Owner, target.Repo, suffix, nil)
	if err := p.githubPostPath(ctx, host, apiPath, map[string]any{}, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	p.invalidateHTTPCache()
	p.bumpDataRev()
	p.emitMutationRefresh(
		ctx,
		host,
		req.GetSessionId(),
		req.GetViewId(),
		t(loc, "checks.toast_rerun_dispatched", map[string]string{"run_id": strconv.FormatInt(runID, 10)}),
		true,
	)
	return &pluginv1.InvokeActionResponse{
		Ok: true,
		ResultJson: mustJSON(map[string]any{
			"runId":      runID,
			"failedOnly": failedOnly,
		}),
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
	case "stack":
		if num := extractIntField(req.GetPayloadJson(), "number", "rootNumber"); num > 0 {
			return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "stack", Owner: owner, Repo: repo, Number: num})
		}
	case "run":
		if runID := extractInt64Field(req.GetPayloadJson(), "runId", "run_id"); runID > 0 {
			return p.openEntitySheetAction(ctx, host, loc, detailViewRoute{Kind: "run", Owner: owner, Repo: repo, RunID: runID})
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
	case "stack":
		targetViewID = formatStackViewID(slug, route.Number)
	case "run":
		targetViewID = formatRunViewID(slug, route.RunID)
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

func formatPRSliceDataKey(slug string, number int, subKind string) string {
	if slug != "" {
		return fmt.Sprintf("pr:%s#%d:%s", slug, number, subKind)
	}
	return fmt.Sprintf("pr:%d:%s", number, subKind)
}

func formatIssueSliceDataKey(slug string, number int, subKind string) string {
	if slug != "" {
		return fmt.Sprintf("issue:%s#%d:%s", slug, number, subKind)
	}
	return fmt.Sprintf("issue:%d:%s", number, subKind)
}

func formatCommitSliceDataKey(slug, sha, subKind string) string {
	cleanSHA := strings.TrimSpace(sha)
	if slug != "" {
		return fmt.Sprintf("commit:%s@%s:%s", slug, cleanSHA, subKind)
	}
	return fmt.Sprintf("commit:%s:%s", cleanSHA, subKind)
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

// computeLocalizedLayoutHash 在标准 SDUI 布局骨架哈希基础上混入归一化 locale 与动态节点关键 PropsJson
// （如 `device_auth_card` 授权态与 `select` 仓库候选项），防止客户端携带 knownLayoutHash 时
// 因骨架结构未变命中 `LayoutUnchanged` 而丢弃认证卡状态变更（design/0080 §3.1 · BUG 0193 P1-5）。
func computeLocalizedLayoutHash(doc *pluginv1.ViewDocument, locale string) string {
	if doc == nil {
		return ""
	}
	h := sha256.New()
	_, _ = h.Write([]byte(pluginsdk.NormalizeLocale(locale)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(pluginsdk.ComputeLayoutHash(doc)))
	var walk func(n *pluginv1.ViewNode)
	walk = func(n *pluginv1.ViewNode) {
		if n == nil {
			return
		}
		if n.GetKind() == "device_auth_card" || n.GetKind() == "select" || n.GetKind() == "search" {
			_, _ = h.Write([]byte{0})
			_, _ = h.Write([]byte(n.GetId()))
			_, _ = h.Write([]byte{0})
			_, _ = h.Write([]byte(n.GetPropsJson()))
		}
		for _, ch := range n.GetChildren() {
			walk(ch)
		}
	}
	walk(doc.GetRoot())
	return hex.EncodeToString(h.Sum(nil))
}

func writeAuthMetaToHash(write func(string), configured bool, accountMeta *pluginv1.PluginAuthAccountMeta, authSnap deviceAuthSnapshot, customOAuthClientID string) {
	write(strconv.FormatBool(configured))
	if accountMeta != nil {
		write(strings.TrimSpace(accountMeta.GetAccountLogin()))
		write(strings.TrimSpace(accountMeta.GetAuthMethod()))
		write(strings.TrimSpace(accountMeta.GetHost()))
	} else {
		write("")
		write("")
		write("")
	}
	write(authSnap.Status + ":" + authSnap.UserCode + ":" + authSnap.Message)
	write(strings.TrimSpace(customOAuthClientID))
}

func (p *Plugin) computeUnboundDataRev(
	loc, slot, viewID string,
	configured bool,
	accountMeta *pluginv1.PluginAuthAccountMeta,
	authSnap deviceAuthSnapshot,
	customOAuthClientID string,
) uint64 {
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
	writeAuthMetaToHash(write, configured, accountMeta, authSnap, customOAuthClientID)
	if rev := h.Sum64(); rev != 0 {
		return rev
	}
	return 1
}

func (p *Plugin) computeDetailDataRev(loc, viewID, slug, subjectID string) uint64 {
	h := fnv.New64a()
	write := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	write(strconv.FormatUint(p.currentDataRev(), 10))
	write("locale:" + pluginsdk.NormalizeLocale(loc))
	write(viewID)
	write(slug)
	write(subjectID)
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
	accountMeta *pluginv1.PluginAuthAccountMeta,
	authSnap deviceAuthSnapshot,
	customOAuthClientID string,
) uint64 {
	h := fnv.New64a()
	write := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	write(strconv.FormatUint(p.currentDataRev(), 10))
	write("locale:" + pluginsdk.NormalizeLocale(loc))
	write(viewID)
	write(target.Slug())
	write(target.Branch)
	write(target.HeadSHA)
	write(target.Source)
	write(filterState)
	writeAuthMetaToHash(write, configured, accountMeta, authSnap, customOAuthClientID)
	for _, c := range target.Candidates {
		write(c.Slug + "@" + c.Branch)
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

// canonicalISO8601 将 GitHub RFC3339 时间戳归一化为标准带时区 ISO-8601 文本，
// 交由前端按用户真实本地时区与当前界面语言格式化。
func canonicalISO8601(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if ts, ok := parseRFC3339Safe(s); ok {
		return ts.UTC().Format(time.RFC3339)
	}
	return s
}

func shortISODate(raw string) string {
	s := strings.TrimSpace(raw)
	if ts, ok := parseRFC3339Safe(s); ok {
		return ts.Local().Format("2006-01-02")
	}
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

func extractInt64Field(rawJSON string, keys ...string) int64 {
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
				return int64(n)
			case int64:
				return n
			case int:
				return int64(n)
			case string:
				if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil {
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
