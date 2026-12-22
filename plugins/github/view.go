package github

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// ui.sdui@v1 声明式右侧面板与 Sheet 交互实现
// ==============================

// GetView 构建跨端原生 GitHub 声明式视图（紧凑列表区与全高 Sheet 详情区）。
func (p *Plugin) GetView(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.GetViewRequest) (*pluginv1.GetViewResponse, error) {
	viewID := strings.TrimSpace(req.GetViewId())
	if viewID == "" {
		viewID = "main"
	}
	_, hasToken := p.readToken(ctx, host)
	target, repoErr := p.resolveTargetRepo(ctx, host, "", "", "")

	pageSize := int(req.GetPageSize())
	if pageSize <= 0 || pageSize > 30 {
		pageSize = 15
	}

	state := map[string]any{
		"repo":         target.Slug(),
		"repoSource":   target.Source,
		"branch":       target.Branch,
		"tokenPresent": hasToken,
		"activeTab":    "pulls",
		"candidates":   target.Candidates,
	}

	children := make([]*pluginv1.ViewNode, 0, 6)

	// 顶部概览徽标栏（严格仅使用宿主语义色板 Tone）。
	tokenBadge := &pluginv1.ViewNode{Id: "gh-token-badge", Kind: "badge", Text: "公开只读（未配令牌）", Tone: "amber"}
	if hasToken {
		tokenBadge = &pluginv1.ViewNode{Id: "gh-token-badge", Kind: "badge", Text: "已配置访问令牌", Tone: "primary"}
	}
	repoBadgeText := "未绑定仓库"
	repoBadgeTone := "muted"
	if target.Slug() != "" {
		repoBadgeText = target.Slug()
		repoBadgeTone = "primary"
	}
	children = append(children, &pluginv1.ViewNode{
		Id:      "gh-header-row",
		Kind:    "stack",
		Surface: "card",
		Children: []*pluginv1.ViewNode{
			{Id: "gh-repo-badge", Kind: "badge", Text: repoBadgeText, Tone: repoBadgeTone},
			tokenBadge,
		},
	})

	if repoErr != nil {
		children = append(children,
			&pluginv1.ViewNode{
				Id:   "gh-empty-tip",
				Kind: "empty",
				Text: "当前项目未检测到 GitHub 远端。可在下方输入 owner/repo 绑定默认仓库，或在包含 GitHub 远端的项目中打开。",
				Tone: "muted",
			},
			&pluginv1.ViewNode{
				Id:       "gh-repo-input",
				Kind:     "input",
				Label:    "默认仓库（owner/repo）",
				StateKey: "repoInput",
			},
			&pluginv1.ViewNode{
				Id:       "gh-bind-btn",
				Kind:     "button",
				Label:    "绑定仓库",
				ActionId: "bind_repo",
				Tone:     "primary",
			},
		)
	} else {
		prs, prErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", pageSize)
		issues, issueErr := p.fetchIssues(ctx, host, target.Owner, target.Repo, "open", pageSize)
		state["openPullCount"] = len(prs)
		state["openIssueCount"] = len(issues)

		children = append(children, &pluginv1.ViewNode{
			Id:      "gh-stats-row",
			Kind:    "stack",
			Surface: "card",
			Children: []*pluginv1.ViewNode{
				{Id: "gh-stat-pr", Kind: "stat", Label: "Open PR", Text: strconv.Itoa(len(prs)), Tone: "primary"},
				{Id: "gh-stat-issue", Kind: "stat", Label: "Open Issue", Text: strconv.Itoa(len(issues)), Tone: "amber"},
			},
		})

		if prErr != nil {
			children = append(children, &pluginv1.ViewNode{
				Id:   "gh-pr-error",
				Kind: "text",
				Text: prErr.Error(),
				Tone: "destructive",
			})
		} else if len(prs) == 0 {
			children = append(children, &pluginv1.ViewNode{
				Id:   "gh-pr-empty",
				Kind: "empty",
				Text: "当前仓库暂无 Open Pull Request",
				Tone: "muted",
			})
		} else {
			prItems := make([]*pluginv1.ViewNode, 0, len(prs))
			for _, pr := range prs {
				prItems = append(prItems, &pluginv1.ViewNode{
					Id:       fmt.Sprintf("pr-%d", pr.Number),
					Kind:     "button",
					Label:    fmt.Sprintf("#%d %s", pr.Number, pr.Title),
					Text:     fmt.Sprintf("%s · %s → %s", prDisplayState(&pr), pr.Head.Ref, pr.Base.Ref),
					ActionId: fmt.Sprintf("open_pr:%d", pr.Number),
					Tone:     "default",
				})
			}
			children = append(children, &pluginv1.ViewNode{
				Id:       "gh-pr-list",
				Kind:     "list",
				Label:    "Pull Requests",
				Children: prItems,
			})
		}

		if issueErr == nil && len(issues) > 0 {
			issueItems := make([]*pluginv1.ViewNode, 0, min(len(issues), 10))
			for _, it := range issues {
				if len(issueItems) >= 10 {
					break
				}
				issueItems = append(issueItems, &pluginv1.ViewNode{
					Id:       fmt.Sprintf("issue-%d", it.Number),
					Kind:     "button",
					Label:    fmt.Sprintf("#%d %s", it.Number, it.Title),
					Text:     it.User.Login,
					ActionId: fmt.Sprintf("open_issue:%d", it.Number),
					Tone:     "default",
				})
			}
			children = append(children, &pluginv1.ViewNode{
				Id:       "gh-issue-list",
				Kind:     "list",
				Label:    "Issues",
				Children: issueItems,
			})
		}
	}

	stateRaw, _ := json.Marshal(state)
	subtitle := "自动关联当前仓库，点击条目展开详情"
	if target.Branch != "" {
		subtitle = fmt.Sprintf("分支 %s · 点击条目展开详情", target.Branch)
	}

	footerActions := []*pluginv1.ViewNode{
		{Id: "gh-action-refresh", Kind: "button", Label: "刷新", ActionId: "refresh", Tone: "default"},
	}
	if target.Source == "setting" {
		footerActions = append(footerActions, &pluginv1.ViewNode{
			Id:       "gh-action-unbind",
			Kind:     "button",
			Label:    "恢复自动识别",
			ActionId: "unbind_repo",
			Tone:     "muted",
		})
	}

	doc := &pluginv1.ViewDocument{
		ViewId:    viewID,
		DataRev:   p.dataRev.Load(),
		Title:     "GitHub",
		Subtitle:  subtitle,
		StateJson: string(stateRaw),
		Root: &pluginv1.ViewNode{
			Id:       "gh-root",
			Kind:     "stack",
			Surface:  "base",
			Children: children,
		},
		FooterActions: footerActions,
	}

	return &pluginv1.GetViewResponse{Document: doc}, nil
}

// InvokeAction 处理 SDUI 交互动作：刷新列表、绑定默认仓库、展开 PR/Issue 全高 Sheet 与一键引用到对话。
func (p *Plugin) InvokeAction(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	action := strings.TrimSpace(req.GetActionId())
	switch {
	case action == "refresh":
		p.invalidateHTTPCache()
		p.bumpDataRev()
		viewResp, err := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: req.GetViewId(), PageSize: req.GetPageSize()})
		if err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case action == "bind_repo":
		var payload struct {
			Repo      string `json:"repo"`
			RepoInput string `json:"repoInput"`
		}
		_ = json.Unmarshal([]byte(req.GetPayloadJson()), &payload)
		if strings.TrimSpace(payload.Repo) == "" && strings.TrimSpace(payload.RepoInput) == "" {
			_ = json.Unmarshal([]byte(req.GetStateJson()), &payload)
		}
		slug := strings.TrimSpace(payload.Repo)
		if slug == "" {
			slug = strings.TrimSpace(payload.RepoInput)
		}
		if err := p.saveDefaultRepo(ctx, host, p.currentProjectID(ctx, host), slug); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		p.invalidateHTTPCache()
		p.bumpDataRev()
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: req.GetViewId()})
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
		viewResp, _ := p.GetView(ctx, host, &pluginv1.GetViewRequest{ViewId: req.GetViewId()})
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			UpdatedDocument: viewResp.GetDocument(),
		}, nil

	case strings.HasPrefix(action, "open_pr:"):
		num, err := strconv.Atoi(strings.TrimPrefix(action, "open_pr:"))
		if err != nil || num <= 0 {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: "无效的 PR 编号"}, nil
		}
		target, rErr := p.resolveTargetRepo(ctx, host, "", "", "")
		if rErr != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: rErr.Error()}, nil
		}
		pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
		if pErr != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: pErr.Error()}, nil
		}
		checksText := "待查询"
		checksTone := "muted"
		if pr.Head.SHA != "" {
			if runs, cErr := p.fetchCheckRuns(ctx, host, target.Owner, target.Repo, pr.Head.SHA); cErr == nil && runs != nil {
				cs := summarizeCheckRuns(runs.CheckRuns)
				checksText = cs.Text
				checksTone = cs.Tone
			}
		}
		doc := &pluginv1.ViewDocument{
			ViewId:   fmt.Sprintf("pr-%d", pr.Number),
			DataRev:  p.bumpDataRev(),
			Title:    fmt.Sprintf("%s #%d", target.Slug(), pr.Number),
			Subtitle: pr.Title,
			Root: &pluginv1.ViewNode{
				Id:      "gh-pr-detail-root",
				Kind:    "stack",
				Surface: "base",
				Children: []*pluginv1.ViewNode{
					{Id: "gh-pr-detail-state", Kind: "kv", Label: "状态", Text: prDisplayState(pr)},
					{Id: "gh-pr-detail-branch", Kind: "kv", Label: "分支", Text: fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref)},
					{Id: "gh-pr-detail-diff", Kind: "kv", Label: "变更", Text: fmt.Sprintf("+%d / -%d", pr.Additions, pr.Deletions)},
					{Id: "gh-pr-detail-checks", Kind: "badge", Label: "CI 检查", Text: checksText, Tone: checksTone},
					{Id: "gh-pr-detail-body", Kind: "markdown", Text: truncateText(pr.Body, 4000)},
				},
			},
			FooterActions: []*pluginv1.ViewNode{
				{Id: "gh-pr-quote", Kind: "button", Label: "引用到对话", ActionId: fmt.Sprintf("quote_pr:%d", pr.Number), Tone: "primary"},
			},
		}
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			OpenSheet:       true,
			FocusItemId:     fmt.Sprintf("pr-%d", pr.Number),
			UpdatedDocument: doc,
		}, nil

	case strings.HasPrefix(action, "open_issue:"):
		num, err := strconv.Atoi(strings.TrimPrefix(action, "open_issue:"))
		if err != nil || num <= 0 {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: "无效的 Issue 编号"}, nil
		}
		target, rErr := p.resolveTargetRepo(ctx, host, "", "", "")
		if rErr != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: rErr.Error()}, nil
		}
		issue, iErr := p.fetchIssue(ctx, host, target.Owner, target.Repo, num)
		if iErr != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: iErr.Error()}, nil
		}
		doc := &pluginv1.ViewDocument{
			ViewId:   fmt.Sprintf("issue-%d", issue.Number),
			DataRev:  p.bumpDataRev(),
			Title:    fmt.Sprintf("%s #%d", target.Slug(), issue.Number),
			Subtitle: issue.Title,
			Root: &pluginv1.ViewNode{
				Id:      "gh-issue-detail-root",
				Kind:    "stack",
				Surface: "base",
				Children: []*pluginv1.ViewNode{
					{Id: "gh-issue-state", Kind: "kv", Label: "状态", Text: issue.State},
					{Id: "gh-issue-author", Kind: "kv", Label: "作者", Text: issue.User.Login},
					{Id: "gh-issue-body", Kind: "markdown", Text: truncateText(issue.Body, 4000)},
				},
			},
			FooterActions: []*pluginv1.ViewNode{
				{Id: "gh-issue-quote", Kind: "button", Label: "引用到对话", ActionId: fmt.Sprintf("quote_issue:%d", issue.Number), Tone: "primary"},
			},
		}
		return &pluginv1.InvokeActionResponse{
			Ok:              true,
			OpenSheet:       true,
			FocusItemId:     fmt.Sprintf("issue-%d", issue.Number),
			UpdatedDocument: doc,
		}, nil

	case strings.HasPrefix(action, "quote_pr:"):
		num, _ := strconv.Atoi(strings.TrimPrefix(action, "quote_pr:"))
		target, _ := p.resolveTargetRepo(ctx, host, "", "", "")
		quote := fmt.Sprintf("请结合 GitHub PR %s#%d 进行分析。", target.Slug(), num)
		return &pluginv1.InvokeActionResponse{Ok: true, ComposeQuote: quote}, nil

	case strings.HasPrefix(action, "quote_issue:"):
		num, _ := strconv.Atoi(strings.TrimPrefix(action, "quote_issue:"))
		target, _ := p.resolveTargetRepo(ctx, host, "", "", "")
		quote := fmt.Sprintf("请结合 GitHub Issue %s#%d 进行排查。", target.Slug(), num)
		return &pluginv1.InvokeActionResponse{Ok: true, ComposeQuote: quote}, nil

	default:
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: "不支持的动作：" + action}, nil
	}
}
