package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// board.status@v1 会话级实况看板「状态」双向登记实现（spec/0005、design/0011、design/0078 §8.2）
// ==============================

const (
	boardTracksKeyPrefix     = "board_tracks:"
	boardWorkspaceFallbackID = "__workspace__"
	maxBoardTracksPerSession = 32
)

type storedBoardSessionState struct {
	Tracks    []storedBoardTrack `json:"tracks"`
	Dismissed map[string]bool    `json:"dismissed,omitempty"`
}

type storedBoardTrack struct {
	ItemID        string `json:"itemId"`
	Kind          string `json:"kind"` // "pr" | "issue" | "commit"
	Owner         string `json:"owner"`
	Repo          string `json:"repo"`
	Number        int    `json:"number,omitempty"`
	SHA           string `json:"sha,omitempty"`
	Title         string `json:"title"`
	State         string `json:"state"`
	Lifecycle     string `json:"lifecycle"`   // "active" | "completed"
	TrackSource   string `json:"trackSource"` // "manual" | "mcp"
	CanonicalURL  string `json:"canonicalUrl"`
	OpenViewID    string `json:"openViewId"`
	UpdatedUnixMs int64  `json:"updatedUnixMs"`
}

// GetBoardStatus 输出当前会话或工作区的 v2 看板状态条目：
//   - 若会话已登记 `manual` / `mcp` 跟踪项，按 `manual` 在前 → `mcp` 在后、更新时间倒序输出完整 `BoardStatusItem`；
//   - 若请求携带具体 `session_id` 且尚无登记项，返回空切片（严守 `design/0011` 空闲零占位）；
//   - 若未传 `session_id`（工作区级环境查询）且无登记项，回落输出仓库与令牌环境摘要。
func (p *Plugin) GetBoardStatus(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.GetBoardStatusRequest) (*pluginv1.GetBoardStatusResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	sessionID := strings.TrimSpace(req.GetSessionId())
	state := p.loadBoardSessionState(ctx, host, sessionID)

	if len(state.Tracks) > 0 {
		sortBoardTracks(state.Tracks)
		items := make([]*pluginv1.BoardStatusItem, 0, len(state.Tracks))
		for i := range state.Tracks {
			p.refreshTrackSnapshotBestEffort(ctx, host, &state.Tracks[i])
			items = append(items, p.renderBoardStatusItem(loc, state.Tracks[i]))
		}
		return &pluginv1.GetBoardStatusResponse{Items: items}, nil
	}

	if sessionID != "" {
		return &pluginv1.GetBoardStatusResponse{}, nil
	}
	return p.buildAmbientBoardStatus(ctx, host, loc), nil
}

// TrackBoardStatus 处理前端将 GitHub 链接胶囊或列表行拖入实况看板「状态」分组的人工登记请求（`source: "manual"`），
// 清除该项在本会话的 `dismissed` 标记并以 `manual` 置顶写入，返回最新单条与全量排序结果。
func (p *Plugin) TrackBoardStatus(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.TrackBoardStatusRequest) (*pluginv1.TrackBoardStatusResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	if host == nil {
		return &pluginv1.TrackBoardStatusResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}

	track, err := p.parseIncomingBoardTrack(ctx, host, loc, req)
	if err != nil {
		return &pluginv1.TrackBoardStatusResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	source := strings.ToLower(strings.TrimSpace(req.GetSource()))
	if source != "mcp" {
		source = "manual"
	}
	track.TrackSource = source
	track.UpdatedUnixMs = time.Now().UnixMilli()
	p.refreshTrackSnapshotBestEffort(ctx, host, &track)

	sessionID := strings.TrimSpace(req.GetSessionId())
	state := p.loadBoardSessionState(ctx, host, sessionID)
	if state.Dismissed != nil && source == "manual" {
		delete(state.Dismissed, track.ItemID)
	}
	state.Tracks = upsertBoardTrack(state.Tracks, track, true)
	if err := p.saveBoardSessionState(ctx, host, sessionID, state); err != nil {
		return &pluginv1.TrackBoardStatusResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		RefreshBoardStatus: true,
		SessionId:          sessionID,
	})

	var currentItem *pluginv1.BoardStatusItem
	items := make([]*pluginv1.BoardStatusItem, 0, len(state.Tracks))
	for _, tr := range state.Tracks {
		rendered := p.renderBoardStatusItem(loc, tr)
		items = append(items, rendered)
		if tr.ItemID == track.ItemID {
			currentItem = rendered
		}
	}
	return &pluginv1.TrackBoardStatusResponse{
		Ok:    true,
		Item:  currentItem,
		Items: items,
	}, nil
}

// UntrackBoardStatus 从当前会话看板「状态」分组移除指定 `item_id`，并记入本会话 `dismissed` 集合防止同会话 AI 工具重弹。
func (p *Plugin) UntrackBoardStatus(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.UntrackBoardStatusRequest) (*pluginv1.UntrackBoardStatusResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	if host == nil {
		return &pluginv1.UntrackBoardStatusResponse{Ok: false, ErrorMessage: t(loc, "client.err_host_unavailable", nil)}, nil
	}
	itemID := strings.TrimSpace(req.GetItemId())
	sessionID := strings.TrimSpace(req.GetSessionId())
	state := p.loadBoardSessionState(ctx, host, sessionID)

	if itemID != "" {
		filtered := make([]storedBoardTrack, 0, len(state.Tracks))
		for _, tr := range state.Tracks {
			if tr.ItemID == itemID {
				continue
			}
			filtered = append(filtered, tr)
		}
		state.Tracks = filtered
		if state.Dismissed == nil {
			state.Dismissed = make(map[string]bool)
		}
		state.Dismissed[itemID] = true
		if err := p.saveBoardSessionState(ctx, host, sessionID, state); err != nil {
			return &pluginv1.UntrackBoardStatusResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
			RefreshBoardStatus: true,
			SessionId:          sessionID,
		})
	}

	items := make([]*pluginv1.BoardStatusItem, 0, len(state.Tracks))
	for _, tr := range state.Tracks {
		items = append(items, p.renderBoardStatusItem(loc, tr))
	}
	return &pluginv1.UntrackBoardStatusResponse{
		Ok:    true,
		Items: items,
	}, nil
}

// autoTrackMCPEntity 在单实体只读 AI 工具成功执行且 `sessionID != ""` 时幂等登记 `track_source: "mcp"` 并推送看板刷新：
//   - 若该条目此前已被本会话用户 `dismissed`，直接跳过不重弹；
//   - 若该条目已是 `manual` 人工登记，则保留 `manual` 优先级绝不降级。
func (p *Plugin) autoTrackMCPEntity(ctx context.Context, host *pluginsdk.HostClient, sessionID string, track storedBoardTrack) {
	if !p.upsertMCPEntityTrackOnly(ctx, host, sessionID, track) {
		return
	}
	sid := strings.TrimSpace(sessionID)
	_ = host.EmitUiEffect(ctx, &pluginv1.EmitUiEffectRequest{
		RefreshBoardStatus: true,
		SessionId:          sid,
	})
}

// upsertMCPEntityTrackOnly 仅执行看板登记持久化（保留 `dismissed` 与 `manual` 优先级语义），不单独广播 UI Effect，
// 供写操作路径在收尾时与 `RefreshView` 合并为单次 `EmitUiEffectRequest`，消除双重并发看板刷新。
func (p *Plugin) upsertMCPEntityTrackOnly(ctx context.Context, host *pluginsdk.HostClient, sessionID string, track storedBoardTrack) bool {
	sid := strings.TrimSpace(sessionID)
	if host == nil || sid == "" || track.ItemID == "" {
		return false
	}
	state := p.loadBoardSessionState(ctx, host, sid)
	if state.Dismissed[track.ItemID] {
		return false
	}
	track.TrackSource = "mcp"
	track.UpdatedUnixMs = time.Now().UnixMilli()
	track.Lifecycle = lifecycleForEntityState(track.State)
	state.Tracks = upsertBoardTrack(state.Tracks, track, false)
	return p.saveBoardSessionState(ctx, host, sid, state) == nil
}

// ==============================
// 私有看板存储、实体反解与渲染辅助
// ==============================

func boardTracksSettingKey(sessionID string) string {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		sid = boardWorkspaceFallbackID
	}
	return boardTracksKeyPrefix + sid
}

func (p *Plugin) loadBoardSessionState(ctx context.Context, host *pluginsdk.HostClient, sessionID string) storedBoardSessionState {
	if host == nil {
		return storedBoardSessionState{}
	}
	raw, found, err := host.Storage().GetSetting(ctx, boardTracksSettingKey(sessionID))
	if err != nil || !found || strings.TrimSpace(raw) == "" {
		return storedBoardSessionState{}
	}
	var st storedBoardSessionState
	if json.Unmarshal([]byte(raw), &st) != nil {
		return storedBoardSessionState{}
	}
	return st
}

func (p *Plugin) saveBoardSessionState(ctx context.Context, host *pluginsdk.HostClient, sessionID string, state storedBoardSessionState) error {
	sortBoardTracks(state.Tracks)
	if len(state.Tracks) > maxBoardTracksPerSession {
		state.Tracks = state.Tracks[:maxBoardTracksPerSession]
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	_, err = host.Storage().SetSetting(ctx, &pluginv1.SetSettingRequest{
		Key:       boardTracksSettingKey(sessionID),
		ValueJson: string(raw),
	})
	return err
}

func upsertBoardTrack(existing []storedBoardTrack, incoming storedBoardTrack, allowPromoteToManual bool) []storedBoardTrack {
	incoming.Lifecycle = lifecycleForEntityState(incoming.State)
	nextUpdatedMs := incoming.UpdatedUnixMs
	for _, cur := range existing {
		if cur.UpdatedUnixMs >= nextUpdatedMs {
			nextUpdatedMs = cur.UpdatedUnixMs + 1
		}
	}
	incoming.UpdatedUnixMs = nextUpdatedMs

	found := false
	out := make([]storedBoardTrack, 0, len(existing)+1)
	for _, cur := range existing {
		if cur.ItemID != incoming.ItemID {
			out = append(out, cur)
			continue
		}
		found = true
		merged := incoming
		if merged.Title == "" {
			merged.Title = cur.Title
		}
		if merged.CanonicalURL == "" {
			merged.CanonicalURL = cur.CanonicalURL
		}
		// 已是 manual 时绝不因后续 MCP 工具访问降级为 mcp，亦不打乱人工置顶先后顺序。
		if cur.TrackSource == "manual" && (!allowPromoteToManual || incoming.TrackSource != "manual") {
			merged.TrackSource = "manual"
			merged.UpdatedUnixMs = cur.UpdatedUnixMs
		}
		out = append(out, merged)
	}
	if !found {
		out = append(out, incoming)
	}
	sortBoardTracks(out)
	if len(out) > maxBoardTracksPerSession {
		out = out[:maxBoardTracksPerSession]
	}
	return out
}

func sortBoardTracks(tracks []storedBoardTrack) {
	sort.SliceStable(tracks, func(i, j int) bool {
		ri := boardSourceRank(tracks[i].TrackSource)
		rj := boardSourceRank(tracks[j].TrackSource)
		if ri != rj {
			return ri < rj
		}
		return tracks[i].UpdatedUnixMs > tracks[j].UpdatedUnixMs
	})
}

func boardSourceRank(source string) int {
	if source == "manual" {
		return 0
	}
	return 1
}

func lifecycleForEntityState(state string) string {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "merged", "closed":
		return "completed"
	default:
		return "active"
	}
}

func buildPRBoardTrack(target resolvedRepo, pr *ghPullRequest) storedBoardTrack {
	slug := target.Slug()
	state := prDisplayState(pr)
	url := strings.TrimSpace(pr.HTMLURL)
	if url == "" && slug != "" {
		url = fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, pr.Number)
	}
	return storedBoardTrack{
		ItemID:       fmt.Sprintf("pr:%s#%d", slug, pr.Number),
		Kind:         "pr",
		Owner:        target.Owner,
		Repo:         target.Repo,
		Number:       pr.Number,
		Title:        pr.Title,
		State:        state,
		Lifecycle:    lifecycleForEntityState(state),
		CanonicalURL: url,
		OpenViewID:   fmt.Sprintf("pr-%s#%d", slug, pr.Number),
	}
}

func buildIssueBoardTrack(target resolvedRepo, issue *ghIssue) storedBoardTrack {
	slug := target.Slug()
	state := strings.ToLower(strings.TrimSpace(issue.State))
	if state == "" {
		state = "open"
	}
	url := strings.TrimSpace(issue.HTMLURL)
	if url == "" && slug != "" {
		url = fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, issue.Number)
	}
	return storedBoardTrack{
		ItemID:       fmt.Sprintf("issue:%s#%d", slug, issue.Number),
		Kind:         "issue",
		Owner:        target.Owner,
		Repo:         target.Repo,
		Number:       issue.Number,
		Title:        issue.Title,
		State:        state,
		Lifecycle:    lifecycleForEntityState(state),
		CanonicalURL: url,
		OpenViewID:   fmt.Sprintf("issue-%s#%d", slug, issue.Number),
	}
}

func buildCommitBoardTrack(target resolvedRepo, sha, subject, htmlURL string) storedBoardTrack {
	slug := target.Slug()
	short := shortCommitSHA(sha)
	url := strings.TrimSpace(htmlURL)
	if url == "" && slug != "" {
		url = fmt.Sprintf("https://%s/%s/commit/%s", target.WebHost(), slug, sha)
	}
	openViewID := fmt.Sprintf("commit-%s", sha)
	itemID := fmt.Sprintf("commit:%s", short)
	if slug != "" {
		openViewID = fmt.Sprintf("commit-%s@%s", slug, sha)
		itemID = fmt.Sprintf("commit:%s@%s", slug, short)
	}
	return storedBoardTrack{
		ItemID:       itemID,
		Kind:         "commit",
		Owner:        target.Owner,
		Repo:         target.Repo,
		SHA:          sha,
		Title:        strings.TrimSpace(subject),
		State:        "commit",
		Lifecycle:    "active",
		CanonicalURL: url,
		OpenViewID:   openViewID,
	}
}

func (p *Plugin) parseIncomingBoardTrack(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.TrackBoardStatusRequest) (storedBoardTrack, error) {
	ghHost := p.resolveGitHubHost(ctx, host)
	if parsed, ok := parseGitHubEntityURL(req.GetCanonicalUrl(), ghHost); ok {
		return storedBoardTrack{
			ItemID:       parsed.ItemID,
			Kind:         parsed.Kind,
			Owner:        parsed.Owner,
			Repo:         parsed.Repo,
			Number:       parsed.Number,
			SHA:          parsed.SHA,
			Title:        strings.TrimSpace(req.GetDisplayHint()),
			State:        "open",
			Lifecycle:    "active",
			CanonicalURL: parsed.CanonicalURL,
			OpenViewID:   parsed.OpenViewID,
		}, nil
	}

	params := req.GetParams()
	owner := strings.TrimSpace(params["owner"])
	repo := strings.TrimSpace(params["repo"])
	numStr := strings.TrimSpace(params["number"])
	sha := strings.TrimSpace(params["sha"])
	ruleID := strings.ToLower(strings.TrimSpace(req.GetRuleId()))
	tk := strings.TrimSpace(req.GetTargetKey())

	// 解析 target_key（如 "pr:owner/repo#251"、"issue:owner/repo#42"、"commit:owner/repo@951e094" 或 "owner/repo#251"）。
	kind := ""
	if strings.HasPrefix(tk, "pr:") || strings.HasPrefix(tk, "pr-") {
		kind = "pr"
		tk = tk[3:]
	} else if strings.HasPrefix(tk, "issue:") || strings.HasPrefix(tk, "issue-") {
		kind = "issue"
		tk = tk[6:]
	} else if strings.HasPrefix(tk, "commit:") || strings.HasPrefix(tk, "commit-") {
		kind = "commit"
		tk = tk[7:]
	}
	if kind == "" {
		switch {
		case strings.Contains(ruleID, "issue"):
			kind = "issue"
		case strings.Contains(ruleID, "commit") || sha != "" || strings.Contains(tk, "@"):
			kind = "commit"
		default:
			kind = "pr"
		}
	}

	if owner == "" || repo == "" {
		if hashIdx := strings.IndexByte(tk, '#'); hashIdx > 0 {
			o, r, ok := splitRepoSlug(tk[:hashIdx])
			if ok {
				owner, repo = o, r
			}
			if numStr == "" {
				numStr = tk[hashIdx+1:]
			}
		} else if atIdx := strings.IndexByte(tk, '@'); atIdx > 0 {
			o, r, ok := splitRepoSlug(tk[:atIdx])
			if ok {
				owner, repo = o, r
			}
			if sha == "" {
				sha = tk[atIdx+1:]
			}
		}
	}

	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return storedBoardTrack{}, err
	}
	slug := target.Slug()

	switch kind {
	case "commit":
		if sha == "" {
			sha = tk
		}
		if !ghCommitSHARe.MatchString(sha) {
			return storedBoardTrack{}, errors.New(t(loc, "board.err_invalid_track_target", nil))
		}
		return buildCommitBoardTrack(target, sha, req.GetDisplayHint(), ""), nil

	case "issue":
		num, convErr := strconv.Atoi(numStr)
		if convErr != nil || num <= 0 {
			return storedBoardTrack{}, errors.New(t(loc, "board.err_invalid_track_target", nil))
		}
		return storedBoardTrack{
			ItemID:       fmt.Sprintf("issue:%s#%d", slug, num),
			Kind:         "issue",
			Owner:        target.Owner,
			Repo:         target.Repo,
			Number:       num,
			Title:        strings.TrimSpace(req.GetDisplayHint()),
			State:        "open",
			Lifecycle:    "active",
			CanonicalURL: fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), slug, num),
			OpenViewID:   fmt.Sprintf("issue-%s#%d", slug, num),
		}, nil

	default:
		num, convErr := strconv.Atoi(numStr)
		if convErr != nil || num <= 0 {
			return storedBoardTrack{}, errors.New(t(loc, "board.err_invalid_track_target", nil))
		}
		return storedBoardTrack{
			ItemID:       fmt.Sprintf("pr:%s#%d", slug, num),
			Kind:         "pr",
			Owner:        target.Owner,
			Repo:         target.Repo,
			Number:       num,
			Title:        strings.TrimSpace(req.GetDisplayHint()),
			State:        "open",
			Lifecycle:    "active",
			CanonicalURL: fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, num),
			OpenViewID:   fmt.Sprintf("pr-%s#%d", slug, num),
		}, nil
	}
}

func (p *Plugin) refreshTrackSnapshotBestEffort(ctx context.Context, host *pluginsdk.HostClient, tr *storedBoardTrack) {
	if tr == nil || host == nil || tr.Owner == "" || tr.Repo == "" {
		return
	}
	switch tr.Kind {
	case "pr":
		if tr.Number > 0 {
			if pr, err := p.fetchPullRequest(ctx, host, tr.Owner, tr.Repo, tr.Number); err == nil && pr != nil {
				if strings.TrimSpace(pr.Title) != "" {
					tr.Title = pr.Title
				}
				tr.State = prDisplayState(pr)
				tr.Lifecycle = lifecycleForEntityState(tr.State)
				if pr.HTMLURL != "" {
					tr.CanonicalURL = pr.HTMLURL
				}
			}
		}
	case "issue":
		if tr.Number > 0 {
			if issue, err := p.fetchIssue(ctx, host, tr.Owner, tr.Repo, tr.Number); err == nil && issue != nil {
				if strings.TrimSpace(issue.Title) != "" {
					tr.Title = issue.Title
				}
				tr.State = strings.ToLower(strings.TrimSpace(issue.State))
				tr.Lifecycle = lifecycleForEntityState(tr.State)
				if issue.HTMLURL != "" {
					tr.CanonicalURL = issue.HTMLURL
				}
			}
		}
	case "commit":
		if tr.SHA != "" && tr.Title == "" {
			if c, err := p.fetchCommit(ctx, host, tr.Owner, tr.Repo, tr.SHA); err == nil && c != nil {
				tr.Title = firstLine(c.Commit.Message)
				if c.HTMLURL != "" {
					tr.CanonicalURL = c.HTMLURL
				}
			}
		}
	}
}

func (p *Plugin) renderBoardStatusItem(loc string, tr storedBoardTrack) *pluginv1.BoardStatusItem {
	slug := ""
	if tr.Owner != "" && tr.Repo != "" {
		slug = tr.Owner + "/" + tr.Repo
	}
	sourceText := t(loc, "board.source_mcp", nil)
	if tr.TrackSource == "manual" {
		sourceText = t(loc, "board.source_manual", nil)
	}
	detail := sourceText
	if slug != "" {
		detail = slug + " · " + sourceText
	}

	label := tr.Title
	value := t(loc, "view.state_open", nil)
	tone := "primary"
	icon := "git-pull-request"

	switch tr.Kind {
	case "issue":
		icon = "circle-dot"
		if label == "" {
			label = fmt.Sprintf("Issue #%d", tr.Number)
		} else {
			label = fmt.Sprintf("#%d %s", tr.Number, label)
		}
		if tr.Lifecycle == "completed" {
			icon = "circle-check"
			value = t(loc, "view.state_closed", nil)
			tone = "default"
		} else {
			tone = "primary"
		}
	case "commit":
		icon = "git-commit-horizontal"
		short := shortCommitSHA(tr.SHA)
		if label == "" {
			label = "Commit @" + short
		} else {
			label = fmt.Sprintf("@%s %s", short, label)
		}
		value = t(loc, "board.value_commit", nil)
		tone = "muted"
	default:
		if label == "" {
			label = fmt.Sprintf("PR #%d", tr.Number)
		} else {
			label = fmt.Sprintf("#%d %s", tr.Number, label)
		}
		switch tr.State {
		case "merged":
			icon = "git-merge"
			value = t(loc, "view.state_merged", nil)
			tone = "default"
		case "closed":
			icon = "git-pull-request-closed"
			value = t(loc, "view.state_closed", nil)
			tone = "destructive"
		case "draft":
			icon = "git-pull-request-draft"
			value = t(loc, "view.state_draft", nil)
			tone = "muted"
		default:
			icon = "git-pull-request"
			value = t(loc, "view.state_open", nil)
			tone = "primary"
		}
	}

	lifecycle := tr.Lifecycle
	if lifecycle != "completed" {
		lifecycle = "active"
	}
	return &pluginv1.BoardStatusItem{
		Id:            tr.ItemID,
		Label:         label,
		Value:         value,
		Tone:          tone,
		Detail:        detail,
		Lifecycle:     lifecycle,
		TrackSource:   tr.TrackSource,
		CanonicalUrl:  tr.CanonicalURL,
		OpenViewId:    tr.OpenViewID,
		OpenSheet:     true,
		Removable:     true,
		Icon:          icon,
		UpdatedUnixMs: tr.UpdatedUnixMs,
	}
}

func (p *Plugin) buildAmbientBoardStatus(ctx context.Context, host *pluginsdk.HostClient, loc string) *pluginv1.GetBoardStatusResponse {
	_, hasToken := p.readToken(ctx, host)
	target, err := p.resolveTargetRepo(ctx, host, "", "", "")
	nowMs := time.Now().UnixMilli()
	if err != nil {
		return &pluginv1.GetBoardStatusResponse{
			Items: []*pluginv1.BoardStatusItem{
				{
					Id:            "verdor-github-unbound",
					Label:         "GitHub",
					Value:         t(loc, "board.unbound_value", nil),
					Tone:          "muted",
					Detail:        t(loc, "board.unbound_detail", nil),
					Lifecycle:     "active",
					TrackSource:   "ambient",
					OpenViewId:    "main",
					Icon:          "git-pull-request",
					UpdatedUnixMs: nowMs,
				},
			},
		}
	}

	items := make([]*pluginv1.BoardStatusItem, 0, 2)
	if prs, prErr := p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", 10); prErr == nil {
		items = append(items, &pluginv1.BoardStatusItem{
			Id:            "verdor-github-prs",
			Label:         "GitHub PR",
			Value:         t(loc, "board.prs_open_value", map[string]string{"count": strconv.Itoa(len(prs))}),
			Tone:          "primary",
			Detail:        target.Slug(),
			ActionId:      "refresh",
			Lifecycle:     "active",
			TrackSource:   "ambient",
			CanonicalUrl:  target.RepoWebURL(),
			OpenViewId:    "main",
			Icon:          "git-pull-request",
			UpdatedUnixMs: nowMs,
		})
	} else {
		items = append(items, &pluginv1.BoardStatusItem{
			Id:            "verdor-github-prs-err",
			Label:         "GitHub",
			Value:         t(loc, "board.status_limited", nil),
			Tone:          "amber",
			Detail:        prErr.Error(),
			Lifecycle:     "active",
			TrackSource:   "ambient",
			OpenViewId:    "main",
			Icon:          "git-pull-request",
			UpdatedUnixMs: nowMs,
		})
	}
	if !hasToken {
		items = append(items, &pluginv1.BoardStatusItem{
			Id:            "verdor-github-token",
			Label:         t(loc, "board.token_label", nil),
			Value:         t(loc, "view.public_readonly", nil),
			Tone:          "amber",
			Detail:        t(loc, "board.token_detail", nil),
			Lifecycle:     "active",
			TrackSource:   "ambient",
			OpenViewId:    "main",
			Icon:          "key-round",
			UpdatedUnixMs: nowMs,
		})
	}
	return &pluginv1.GetBoardStatusResponse{Items: items}
}
