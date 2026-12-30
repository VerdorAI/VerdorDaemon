package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
	"github.com/cli/go-gh/v2/pkg/api"
)

// ==============================
// PR / Issue 全量元数据模型（忙碌状态、CODEOWNERS、Projects、Development、Deployments、生命周期）
// ==============================

// ghUserStatus 映射 GitHub GraphQL User.status 忙碌/受限可用状态（月亮标数据源）。
type ghUserStatus struct {
	Emoji                        string `json:"emoji,omitempty"`
	Message                      string `json:"message,omitempty"`
	IndicatesLimitedAvailability bool   `json:"indicatesLimitedAvailability,omitempty"`
}

// ghProjectV2Item 描述 PR / Issue 关联的 GitHub Projects v2 条目与看板状态列值。
type ghProjectV2Item struct {
	ID           string `json:"id,omitempty"`
	ProjectID    string `json:"projectId,omitempty"`
	ProjectTitle string `json:"projectTitle"`
	ProjectURL   string `json:"projectUrl,omitempty"`
	Status       string `json:"status,omitempty"`
	Number       int    `json:"number,omitempty"`
}

// ghLinkedIssueRef 描述 PR 合入后将自动关闭的 Development 关联 Issue。
type ghLinkedIssueRef struct {
	Repo        string `json:"repo"`
	Number      int    `json:"number"`
	Title       string `json:"title"`
	State       string `json:"state"`
	StateReason string `json:"stateReason,omitempty"`
	URL         string `json:"url,omitempty"`
	OpenViewID  string `json:"openViewId,omitempty"`
}

// ghDeploymentItem 描述 PR 头部提交或源分支的最新环境部署状态。
type ghDeploymentItem struct {
	Environment string `json:"environment"`
	State       string `json:"state"`
	Description string `json:"description,omitempty"`
	UpdatedAt   string `json:"updatedAt,omitempty"`
	TargetURL   string `json:"targetUrl,omitempty"`
	Creator     string `json:"creator,omitempty"`
}

// ghPRLifecycleInfo 描述 PR / Issue 合并就绪态、权限边界、允许的合并模式、检查与审阅门禁及生命周期能力。
type ghPRLifecycleInfo struct {
	NodeID                string    `json:"nodeId,omitempty"`
	IsDraft               bool      `json:"isDraft"`
	IsCrossRepository     bool      `json:"isCrossRepository,omitempty"`
	HeadRepo              string    `json:"headRepo,omitempty"`
	Mergeable             string    `json:"mergeable,omitempty"`
	MergeStateStatus      string    `json:"mergeStateStatus,omitempty"`
	ViewerPermission      string    `json:"viewerPermission,omitempty"`
	ViewerCanMerge        *bool     `json:"viewerCanMerge,omitempty"`
	ViewerCanMergeAsAdmin *bool     `json:"viewerCanMergeAsAdmin,omitempty"`
	ViewerCanUpdateBranch *bool     `json:"viewerCanUpdateBranch,omitempty"`
	ViewerCanUpdate       *bool     `json:"viewerCanUpdate,omitempty"`
	ViewerCanClose        *bool     `json:"viewerCanClose,omitempty"`
	ViewerCanReopen       *bool     `json:"viewerCanReopen,omitempty"`
	AllowedMergeMethods   *[]string `json:"allowedMergeMethods,omitempty"`
	CanBeRebased          *bool     `json:"canBeRebased,omitempty"`
	DeleteBranchOnMerge   *bool     `json:"deleteBranchOnMerge,omitempty"`
	RepoArchived          bool      `json:"repoArchived,omitempty"`
	AutoMergeMethod       string    `json:"autoMergeMethod,omitempty"`
	CheckRollupState      string    `json:"checkRollupState,omitempty"`
	ChecksTotalCount      int       `json:"checksTotalCount,omitempty"`
	ChecksPassedCount     int       `json:"checksPassedCount,omitempty"`
	ChecksFailedCount     int       `json:"checksFailedCount,omitempty"`
	ChecksPendingCount    int       `json:"checksPendingCount,omitempty"`
	ChecksWaitingCount    int       `json:"checksWaitingCount,omitempty"`
	TotalThreadCount      int       `json:"totalThreadCount,omitempty"`
	ResolvedThreadCount   int       `json:"resolvedThreadCount,omitempty"`
	UnresolvedThreadCount int       `json:"unresolvedThreadCount,omitempty"`
	RequiredApprovals     int       `json:"requiredApprovals,omitempty"`
	HeadRef               string    `json:"headRef,omitempty"`
	BaseRef               string    `json:"baseRef,omitempty"`
}

func boolPtr(v bool) *bool { return &v }

// ghCodeOwnerRef 表示单条 CODEOWNERS 规则中的个人或团队归属。
type ghCodeOwnerRef struct {
	Login  string
	IsTeam bool
}

// ghCodeOwnerRule 表示解析后的单条 CODEOWNERS 路径匹配规则。
type ghCodeOwnerRule struct {
	Pattern string
	Owners  []ghCodeOwnerRef
}

// sliceCodeOwnerEntry 面向前端 Reviewers 列表与选择器输出的 CODEOWNERS 命中明细。
type sliceCodeOwnerEntry struct {
	Login  string   `json:"login"`
	IsTeam bool     `json:"isTeam,omitempty"`
	Paths  []string `json:"paths,omitempty"`
}

// ==============================
// CODEOWNERS 零依赖解析与路径匹配（遵循 GitHub Last-Match-Wins 语义）
// ==============================

// parseCodeOwnersFile 解析 `.github/CODEOWNERS`、`CODEOWNERS` 或 `docs/CODEOWNERS` 纯文本内容。
func parseCodeOwnersFile(raw string) []ghCodeOwnerRule {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	rules := make([]ghCodeOwnerRule, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		fields := splitCodeOwnersLine(trimmed)
		if len(fields) == 0 {
			continue
		}
		pattern := fields[0]
		if pattern == "" || strings.HasPrefix(pattern, "[") {
			// 忽略 GitLab 风格的 [Section] 标头行
			continue
		}
		var owners []ghCodeOwnerRef
		seen := make(map[string]bool)
		hasNonHandleOwner := false
		for _, tok := range fields[1:] {
			if strings.HasPrefix(tok, "#") {
				break
			}
			if !strings.HasPrefix(tok, "@") {
				// GitHub CODEOWNERS 支持邮箱归属（如 docs@example.com）：
				// 识别出非 @handle 的有效归属项，避免该行被误当成「空 owners 覆盖清空上层规则」。
				if strings.Contains(tok, "@") {
					hasNonHandleOwner = true
				}
				continue
			}
			handle := strings.TrimPrefix(tok, "@")
			if handle == "" {
				continue
			}
			isTeam := strings.Contains(handle, "/")
			key := strings.ToLower(handle)
			if seen[key] {
				continue
			}
			seen[key] = true
			owners = append(owners, ghCodeOwnerRef{Login: handle, IsTeam: isTeam})
		}
		if len(owners) == 0 && hasNonHandleOwner {
			// 纯邮箱归属行无法映射为 GitHub @handle，但不应清空上层通配归属。
			continue
		}
		rules = append(rules, ghCodeOwnerRule{
			Pattern: pattern,
			Owners:  owners,
		})
	}
	return rules
}

func splitCodeOwnersLine(line string) []string {
	var (
		fields []string
		buf    strings.Builder
		esc    bool
	)
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if esc {
			buf.WriteByte(ch)
			esc = false
			continue
		}
		if ch == '\\' && i+1 < len(line) && line[i+1] == ' ' {
			esc = true
			continue
		}
		if ch == ' ' || ch == '\t' {
			if buf.Len() > 0 {
				fields = append(fields, buf.String())
				buf.Reset()
			}
			continue
		}
		if ch == '#' && buf.Len() == 0 {
			break
		}
		buf.WriteByte(ch)
	}
	if buf.Len() > 0 {
		fields = append(fields, buf.String())
	}
	return fields
}

// matchCodeOwners 遵循 GitHub CODEOWNERS 最后命中优先生效规则，返回归属键到命中文件列表的映射与结构化清单。
func matchCodeOwners(rules []ghCodeOwnerRule, paths []string) (map[string][]string, []sliceCodeOwnerEntry) {
	if len(rules) == 0 || len(paths) == 0 {
		return nil, nil
	}
	byKey := make(map[string]*sliceCodeOwnerEntry)
	pathSeen := make(map[string]map[string]bool)

	for _, rawPath := range paths {
		fp := strings.TrimPrefix(strings.TrimSpace(rawPath), "/")
		if fp == "" {
			continue
		}
		var matchedOwners []ghCodeOwnerRef
		matched := false
		for _, rule := range rules {
			if matchCodeOwnerPattern(rule.Pattern, fp) {
				matched = true
				matchedOwners = rule.Owners
			}
		}
		if !matched || len(matchedOwners) == 0 {
			continue
		}
		for _, owner := range matchedOwners {
			k := codeOwnerLookupKey(owner.Login, owner.IsTeam)
			ent, ok := byKey[k]
			if !ok {
				ent = &sliceCodeOwnerEntry{
					Login:  owner.Login,
					IsTeam: owner.IsTeam,
				}
				byKey[k] = ent
				pathSeen[k] = make(map[string]bool)
			}
			if !pathSeen[k][fp] {
				pathSeen[k][fp] = true
				ent.Paths = append(ent.Paths, fp)
			}
		}
	}

	if len(byKey) == 0 {
		return nil, nil
	}
	lookup := make(map[string][]string, len(byKey))
	entries := make([]sliceCodeOwnerEntry, 0, len(byKey))
	for k, ent := range byKey {
		sort.Strings(ent.Paths)
		lookup[k] = ent.Paths
		entries = append(entries, *ent)
	}
	sort.Slice(entries, func(i, j int) bool {
		return strings.ToLower(entries[i].Login) < strings.ToLower(entries[j].Login)
	})
	return lookup, entries
}

func codeOwnerLookupKey(login string, isTeam bool) string {
	clean := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(login, "@")))
	if isTeam {
		return "team:" + clean
	}
	return clean
}

// matchCodeOwnerPattern 实现 GitHub CODEOWNERS（gitignore 子集）路径通配匹配。
func matchCodeOwnerPattern(pattern, filePath string) bool {
	pat := strings.TrimSpace(pattern)
	fp := strings.TrimPrefix(strings.TrimSpace(filePath), "/")
	if pat == "" || fp == "" {
		return false
	}
	if pat == "*" || pat == "**" || pat == "/**" {
		return true
	}

	dirOnly := strings.HasSuffix(pat, "/")
	if dirOnly {
		pat = strings.TrimSuffix(pat, "/")
		if pat == "" {
			return true
		}
	}

	anchored := strings.HasPrefix(pat, "/")
	if anchored {
		pat = strings.TrimPrefix(pat, "/")
	} else if strings.Contains(pat, "/") {
		// 按 GitHub CODEOWNERS 语义：除末尾 / 外含内部 / 的模式默认锚定仓库根目录。
		anchored = true
	}

	if dirOnly {
		if anchored {
			return matchGlobPath(pat+"/**", fp)
		}
		return matchGlobPath(pat+"/**", fp) || matchGlobPath("**/"+pat+"/**", fp)
	}

	hasWildcard := strings.ContainsAny(pat, "*?[")
	if anchored {
		if matchGlobPath(pat, fp) {
			return true
		}
		// 按 GitHub CODEOWNERS / .gitignore 语义，不含通配符的无尾斜杠目录路径（如 /apps、internal/plugin）亦递归匹配其下子文件。
		if !hasWildcard {
			return matchGlobPath(pat+"/**", fp)
		}
		return false
	}
	// 无斜杠模式匹配任意层级的 basename（例如 *.go、Makefile），无通配符时亦匹配同名目录子树（例如 apps）。
	base := path.Base(fp)
	if ok, _ := path.Match(pat, base); ok {
		return true
	}
	if matchGlobPath("**/"+pat, fp) {
		return true
	}
	if !hasWildcard {
		return matchGlobPath(pat+"/**", fp) || matchGlobPath("**/"+pat+"/**", fp)
	}
	return false
}

func matchGlobPath(pattern, target string) bool {
	patSegs := collapseDoubleStars(splitCleanPathSegments(pattern))
	tgtSegs := splitCleanPathSegments(target)
	return matchPathSegments(patSegs, tgtSegs)
}

func collapseDoubleStars(segs []string) []string {
	if len(segs) <= 1 {
		return segs
	}
	out := make([]string, 0, len(segs))
	for _, s := range segs {
		if s == "**" && len(out) > 0 && out[len(out)-1] == "**" {
			continue
		}
		out = append(out, s)
	}
	return out
}

func splitCleanPathSegments(raw string) []string {
	parts := strings.Split(strings.Trim(raw, "/"), "/")
	out := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg != "" {
			out = append(out, seg)
		}
	}
	return out
}

// matchPathSegments 采用 O(|pat|*|tgt|) 迭代动态规划实现路径段与 `**` 通配匹配，彻底杜绝多 `**` 指数级回溯。
func matchPathSegments(pat, tgt []string) bool {
	m, n := len(pat), len(tgt)
	dp := make([]bool, n+1)
	dp[0] = true
	for i := 1; i <= m; i++ {
		next := make([]bool, n+1)
		if pat[i-1] == "**" {
			next[0] = dp[0]
			for j := 1; j <= n; j++ {
				next[j] = dp[j] || next[j-1]
			}
		} else {
			for j := 1; j <= n; j++ {
				if dp[j-1] {
					if ok, err := path.Match(pat[i-1], tgt[j-1]); err == nil && ok {
						next[j] = true
					}
				}
			}
		}
		dp = next
	}
	return dp[n]
}

// ==============================
// GraphQL 局部可选字段降级守卫（严格校验 Path 归属，绝不吞掉核心字段错误）
// ==============================

func isOptionalGraphQLErrorPath(pathSegs []any) bool {
	if len(pathSegs) == 0 {
		return false
	}
	parts := make([]string, 0, len(pathSegs))
	for _, seg := range pathSegs {
		if s, ok := seg.(string); ok {
			parts = append(parts, s)
		}
	}
	if len(parts) == 0 {
		return false
	}
	// repository.<optional>
	if len(parts) >= 2 && parts[0] == "repository" {
		switch parts[1] {
		case "deployments", "codeownersGithub", "codeownersRoot", "codeownersDocs", "deleteBranchOnMerge":
			return true
		}
		// repository.pullRequest.<optional>
		if parts[1] == "pullRequest" && len(parts) >= 3 {
			switch parts[2] {
			case "projectItems", "closingIssuesReferences", "files", "autoMergeRequest", "viewerCanUpdateBranch", "headRepository", "isCrossRepository", "canBeRebased", "baseRef":
				return true
			}
			// 仅放行 User.status（挂载在 author / assignees / requestedReviewer / latestReviews / latestOpinionatedReviews 末端），
			// 绝不误匹配 statusCheckRollup 中的 CheckRun.status。
			last := parts[len(parts)-1]
			if last == "status" {
				for _, seg := range parts[2 : len(parts)-1] {
					switch seg {
					case "author", "assignees", "requestedReviewer", "assignableUsers":
						return true
					}
				}
			}
		}
		// repository.assignableUsers...status
		if parts[1] == "assignableUsers" && parts[len(parts)-1] == "status" {
			return true
		}
	}
	return false
}

func isIgnorablePartialGraphQLError(err error) bool {
	if err == nil {
		return true
	}
	var gqlErr *api.GraphQLError
	if !errors.As(err, &gqlErr) || len(gqlErr.Errors) == 0 {
		return false
	}
	for _, item := range gqlErr.Errors {
		if !isOptionalGraphQLErrorPath(item.Path) {
			return false
		}
	}
	return true
}

// ==============================
// 仓库元数据候选切片（repo:<slug>:metadata_options，仅在打开齿轮选择器时按需懒加载）
// ==============================

const repoAssignableUsersGraphQLQuery = `
query RepoAssignableUsers($owner: String!, $repo: String!) {
  repository(owner: $owner, name: $repo) {
    assignableUsers(first: 50) {
      nodes {
        login
        name
        avatarUrl
        status {
          emoji
          message
          indicatesLimitedAvailability
        }
      }
    }
  }
}`

func (p *Plugin) queryRepoMetadataOptionsSlice(ctx context.Context, host *pluginsdk.HostClient, loc, repoSpec, repoHint string) (any, error) {
	slugHint := firstNonEmpty(strings.TrimSpace(repoSpec), strings.TrimSpace(repoHint))
	ownerHint, repoNameHint, _ := splitRepoSlug(slugHint)
	target, err := p.resolveTargetRepo(ctx, host, ownerHint, repoNameHint, "")
	if err != nil {
		return nil, err
	}

	untrackedCtx := withoutHTTPProbeTracker(ctx)
	var (
		wg         sync.WaitGroup
		users      []ghUser
		labels     []ghLabel
		milestones []ghMilestone
		teams      []ghTeam
		issues     []ghIssue
	)

	wg.Add(5)
	go func() {
		defer wg.Done()
		users = p.fetchRepoAssignableUsersBestEffort(untrackedCtx, host, target.Owner, target.Repo)
	}()
	go func() {
		defer wg.Done()
		q := url.Values{}
		q.Set("per_page", "100")
		var res []ghLabel
		if p.githubGetPath(untrackedCtx, host, buildRepoPath(target.Owner, target.Repo, "/labels", q), &res) == nil {
			labels = res
		}
	}()
	go func() {
		defer wg.Done()
		q := url.Values{}
		q.Set("state", "open")
		q.Set("per_page", "50")
		var res []ghMilestone
		if p.githubGetPath(untrackedCtx, host, buildRepoPath(target.Owner, target.Repo, "/milestones", q), &res) == nil {
			milestones = res
		}
	}()
	go func() {
		defer wg.Done()
		q := url.Values{}
		q.Set("per_page", "50")
		var res []ghTeam
		if p.githubGetPath(untrackedCtx, host, buildRepoPath(target.Owner, target.Repo, "/teams", q), &res) == nil {
			teams = res
		}
	}()
	go func() {
		defer wg.Done()
		if res, iErr := p.fetchIssues(untrackedCtx, host, target.Owner, target.Repo, "open", 30); iErr == nil {
			issues = res
		}
	}()
	wg.Wait()

	avatarURLs := make([]string, 0, len(users))
	for _, u := range users {
		if u.AvatarURL != "" {
			avatarURLs = append(avatarURLs, u.AvatarURL)
		}
	}

	teamItems := make([]map[string]any, 0, len(teams))
	for _, tm := range teams {
		slug := strings.TrimSpace(tm.Slug)
		if slug == "" {
			continue
		}
		combined := firstNonEmpty(strings.TrimSpace(tm.CombinedSlug), target.Owner+"/"+slug)
		teamItems = append(teamItems, map[string]any{
			"slug":         slug,
			"combinedSlug": combined,
			"name":         firstNonEmpty(strings.TrimSpace(tm.Name), slug),
		})
	}

	milestoneItems := make([]map[string]any, 0, len(milestones))
	for _, ms := range milestones {
		if item := buildMilestoneSliceItem(&ms); item != nil {
			milestoneItems = append(milestoneItems, item)
		}
	}

	issueItems := make([]map[string]any, 0, len(issues))
	for _, it := range issues {
		if it.Number <= 0 {
			continue
		}
		issueItems = append(issueItems, map[string]any{
			"number":     it.Number,
			"title":      strings.TrimSpace(it.Title),
			"state":      strings.ToLower(strings.TrimSpace(it.State)),
			"repo":       target.Slug(),
			"openViewId": formatIssueViewID(target.Slug(), it.Number),
		})
	}

	res := map[string]any{
		"repo":        target.Slug(),
		"viewerLogin": p.resolveAuthenticatedLogin(ctx, host),
		"users":       buildUserSliceItems(users),
		"teams":       teamItems,
		"labels":      buildLabelSliceItems(labels),
		"milestones":  milestoneItems,
		"issues":      issueItems,
	}
	if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func (p *Plugin) fetchRepoAssignableUsersBestEffort(ctx context.Context, host *pluginsdk.HostClient, owner, repo string) []ghUser {
	if rawTok, ok := p.readToken(ctx, host); ok && rawTok != "" {
		if gql, err := p.newGraphQLClient(ctx, host); err == nil {
			var resp struct {
				Repository *struct {
					AssignableUsers struct {
						Nodes []struct {
							Login     string        `json:"login"`
							Name      string        `json:"name"`
							AvatarURL string        `json:"avatarUrl"`
							Status    *ghUserStatus `json:"status"`
						} `json:"nodes"`
					} `json:"assignableUsers"`
				} `json:"repository"`
			}
			vars := map[string]any{"owner": owner, "repo": repo}
			if gErr := gql.DoWithContext(ctx, repoAssignableUsersGraphQLQuery, vars, &resp); (gErr == nil || isIgnorablePartialGraphQLError(gErr)) && resp.Repository != nil && len(resp.Repository.AssignableUsers.Nodes) > 0 {
				out := make([]ghUser, 0, len(resp.Repository.AssignableUsers.Nodes))
				for _, n := range resp.Repository.AssignableUsers.Nodes {
					if strings.TrimSpace(n.Login) == "" {
						continue
					}
					out = append(out, ghUser{
						Login:     strings.TrimSpace(n.Login),
						Name:      strings.TrimSpace(n.Name),
						AvatarURL: strings.TrimSpace(n.AvatarURL),
						Status:    n.Status,
					})
				}
				return out
			}
		}
	}
	q := url.Values{}
	q.Set("per_page", "100")
	var users []ghUser
	if p.githubGetPath(ctx, host, buildRepoPath(owner, repo, "/assignees", q), &users) == nil {
		return users
	}
	return nil
}

// ==============================
// PR / Issue 元数据管理与生命周期写动作（10 项全功能闭环）
// ==============================

func normalizeTeamSlugForAPI(raw string) string {
	s := strings.TrimSpace(strings.TrimPrefix(raw, "@"))
	if idx := strings.LastIndexByte(s, '/'); idx >= 0 {
		s = s[idx+1:]
	}
	return strings.TrimSpace(s)
}

func normalizeRESTTeamDisplaySlug(owner string, tm ghTeam) string {
	if combined := strings.TrimSpace(tm.CombinedSlug); combined != "" {
		return combined
	}
	slug := strings.TrimSpace(tm.Slug)
	if slug != "" {
		if strings.Contains(slug, "/") || strings.TrimSpace(owner) == "" {
			return slug
		}
		return strings.TrimSpace(owner) + "/" + slug
	}
	return strings.TrimSpace(tm.Name)
}

func resolveEntityActionViewID(req *pluginv1.InvokeActionRequest, slug string, num int) string {
	if v := strings.TrimSpace(req.GetViewId()); v != "" {
		return v
	}
	kind := strings.ToLower(extractStringField(req.GetPayloadJson(), "entityKind", "kind"))
	if kind == "" {
		kind = strings.ToLower(extractStringField(req.GetStateJson(), "entityKind", "kind"))
	}
	if kind == "issue" {
		return formatIssueViewID(slug, num)
	}
	return formatPRViewID(slug, num)
}

func isIssueActionContext(req *pluginv1.InvokeActionRequest) bool {
	if route, ok := parseDetailViewRoute(req.GetViewId()); ok {
		return route.Kind == "issue"
	}
	kind := strings.ToLower(extractStringField(req.GetPayloadJson(), "entityKind", "kind"))
	if kind == "" {
		kind = strings.ToLower(extractStringField(req.GetStateJson(), "entityKind", "kind"))
	}
	return kind == "issue"
}

func cleanStringList(items []string, normalize func(string) string) []string {
	out := make([]string, 0, len(items))
	seen := make(map[string]bool)
	for _, item := range items {
		val := strings.TrimSpace(item)
		if normalize != nil {
			val = normalize(val)
		}
		if val == "" {
			continue
		}
		key := strings.ToLower(val)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, val)
	}
	return out
}

func (p *Plugin) handleUpdateEntityReviewersAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		Add         []string `json:"add"`
		Remove      []string `json:"remove"`
		AddTeams    []string `json:"addTeams"`
		RemoveTeams []string `json:"removeTeams"`
		ReRequest   string   `json:"reRequest"`
		IsTeam      bool     `json:"isTeam"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	if rr := strings.TrimSpace(in.ReRequest); rr != "" {
		if in.IsTeam || strings.Contains(rr, "/") {
			in.AddTeams = append(in.AddTeams, rr)
		} else {
			in.Add = append(in.Add, rr)
		}
	}
	addUsers := cleanStringList(in.Add, func(s string) string { return strings.TrimPrefix(s, "@") })
	removeUsers := cleanStringList(in.Remove, func(s string) string { return strings.TrimPrefix(s, "@") })
	addTeams := cleanStringList(in.AddTeams, normalizeTeamSlugForAPI)
	removeTeams := cleanStringList(in.RemoveTeams, normalizeTeamSlugForAPI)
	if len(addUsers) == 0 && len(removeUsers) == 0 && len(addTeams) == 0 && len(removeTeams) == 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_empty_reviewers", nil)}, nil
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/requested_reviewers", num), nil)
	mutated := false
	if len(addUsers) > 0 || len(addTeams) > 0 {
		body := map[string]any{}
		if len(addUsers) > 0 {
			body["reviewers"] = addUsers
		}
		if len(addTeams) > 0 {
			body["team_reviewers"] = addTeams
		}
		if err := p.githubRequestPath(ctx, host, http.MethodPost, apiPath, nil, body, nil); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		mutated = true
	}
	if len(removeUsers) > 0 || len(removeTeams) > 0 {
		// GitHub REST DELETE /pulls/{n}/requested_reviewers 强制要求 body 包含 reviewers 数组字段（即便仅移除团队也需传 []）。
		revs := removeUsers
		if revs == nil {
			revs = []string{}
		}
		body := map[string]any{
			"reviewers": revs,
		}
		if len(removeTeams) > 0 {
			body["team_reviewers"] = removeTeams
		}
		if err := p.githubRequestPath(ctx, host, http.MethodDelete, apiPath, nil, body, nil); err != nil {
			if mutated {
				p.invalidateHTTPCache()
				p.bumpDataRev()
			}
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	toastKey := "meta.toast_reviewers_updated"
	toastVars := map[string]string{"repo": target.Slug(), "number": strconv.Itoa(num)}
	if strings.TrimSpace(in.ReRequest) != "" {
		toastKey = "meta.toast_review_rerequested"
		toastVars["reviewer"] = strings.TrimPrefix(strings.TrimSpace(in.ReRequest), "@")
	}
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, toastKey, toastVars), true)
	return &pluginv1.InvokeActionResponse{
		Ok: true,
		ResultJson: mustJSON(map[string]any{
			"added":       addUsers,
			"removed":     removeUsers,
			"addedTeams":  addTeams,
			"removedTeams": removeTeams,
		}),
	}, nil
}

func (p *Plugin) handleUpdateEntityAssigneesAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		Add        []string `json:"add"`
		Remove     []string `json:"remove"`
		AssignSelf bool     `json:"assignSelf"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	if in.AssignSelf {
		viewer := p.resolveAuthenticatedLogin(ctx, host)
		if viewer == "" {
			tok, ok := p.readToken(ctx, host)
			if !ok || tok == "" {
				return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_write_requires_token", nil)}, nil
			}
			if u, _, uErr := p.fetchAuthenticatedUserWithToken(ctx, host, p.resolveGitHubHost(ctx, host), tok); uErr == nil && u != nil {
				viewer = strings.TrimSpace(u.Login)
			}
		}
		if viewer == "" {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_write_requires_token", nil)}, nil
		}
		in.Add = append(in.Add, viewer)
	}
	addUsers := cleanStringList(in.Add, func(s string) string { return strings.TrimPrefix(s, "@") })
	removeUsers := cleanStringList(in.Remove, func(s string) string { return strings.TrimPrefix(s, "@") })
	if len(addUsers) == 0 && len(removeUsers) == 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_empty_assignees", nil)}, nil
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d/assignees", num), nil)
	mutated := false
	if len(addUsers) > 0 {
		if err := p.githubRequestPath(ctx, host, http.MethodPost, apiPath, nil, map[string]any{"assignees": addUsers}, nil); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
		mutated = true
	}
	if len(removeUsers) > 0 {
		if err := p.githubRequestPath(ctx, host, http.MethodDelete, apiPath, nil, map[string]any{"assignees": removeUsers}, nil); err != nil {
			if mutated {
				p.invalidateHTTPCache()
				p.bumpDataRev()
			}
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
		}
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, "meta.toast_assignees_updated", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"added": addUsers, "removed": removeUsers}),
	}, nil
}

func (p *Plugin) handleUpdateEntityLabelsAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		Labels []string `json:"labels"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	labels := cleanStringList(in.Labels, nil)
	if labels == nil {
		labels = []string{}
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d/labels", num), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPut, apiPath, nil, map[string]any{"labels": labels}, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, "meta.toast_labels_updated", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"labels": labels}),
	}, nil
}

func (p *Plugin) handleUpdateEntityMilestoneAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		Milestone *int `json:"milestone"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	var milestoneVal any = nil
	if in.Milestone != nil && *in.Milestone > 0 {
		milestoneVal = *in.Milestone
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d", num), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, map[string]any{"milestone": milestoneVal}, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	toastKey := "meta.toast_milestone_updated"
	if milestoneVal == nil {
		toastKey = "meta.toast_milestone_cleared"
	}
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, toastKey, map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"milestone": milestoneVal}),
	}, nil
}

func (p *Plugin) handleUpdateEntityContentAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		Title *string `json:"title"`
		Body  *string `json:"body"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	patchBody := map[string]any{}
	if in.Title != nil {
		cleanTitle := strings.TrimSpace(*in.Title)
		if cleanTitle == "" {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_empty_title", nil)}, nil
		}
		patchBody["title"] = cleanTitle
	}
	if in.Body != nil {
		patchBody["body"] = *in.Body
	}
	if len(patchBody) == 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "tools.err_gh_missing_edit_fields", nil)}, nil
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d", num), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, patchBody, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	toastKey := "meta.toast_content_updated"
	if in.Title != nil && in.Body == nil {
		toastKey = "meta.toast_title_updated"
	} else if in.Title == nil && in.Body != nil {
		toastKey = "meta.toast_body_updated"
	}
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, toastKey, map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(patchBody),
	}, nil
}

func (p *Plugin) handleUpdateEntityCommentAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		CommentID int64  `json:"commentId"`
		Body      string `json:"body"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	if in.CommentID <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_comment_id", nil)}, nil
	}
	cleanBody := strings.TrimSpace(in.Body)
	if cleanBody == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_empty_comment_body", nil)}, nil
	}
	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/comments/%d", in.CommentID), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, map[string]string{"body": in.Body}, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, "meta.toast_comment_updated", nil), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"commentId": in.CommentID}),
	}, nil
}

func (p *Plugin) handleDeleteEntityCommentAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		CommentID int64 `json:"commentId"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	if in.CommentID <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_comment_id", nil)}, nil
	}
	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/comments/%d", in.CommentID), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodDelete, apiPath, nil, nil, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, "meta.toast_comment_deleted", nil), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"commentId": in.CommentID, "deleted": true}),
	}, nil
}

func (p *Plugin) handleUpdatePullRequestReviewAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		ReviewID int64  `json:"reviewId"`
		Body     string `json:"body"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	if in.ReviewID <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_comment_id", nil)}, nil
	}
	if strings.TrimSpace(in.Body) == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_empty_comment_body", nil)}, nil
	}
	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/reviews/%d", num, in.ReviewID), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPut, apiPath, nil, map[string]string{"body": in.Body}, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, "meta.toast_review_updated", nil), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"reviewId": in.ReviewID}),
	}, nil
}

func (p *Plugin) handleMergePullRequestAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		MergeMethod   string `json:"mergeMethod"`
		CommitTitle   string `json:"commitTitle"`
		CommitMessage string `json:"commitMessage"`
		DeleteBranch  bool   `json:"deleteBranch"`
		HeadRef       string `json:"headRef"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	method := strings.ToLower(strings.TrimSpace(in.MergeMethod))
	switch method {
	case "merge", "squash", "rebase":
	default:
		method = "merge"
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	var (
		headRef      = strings.TrimSpace(in.HeadRef)
		baseRef      string
		headRepoSlug string
		canDeleteRef bool
	)
	if in.DeleteBranch {
		// 删除分支前强制核验 PR 真实源仓库与目标基线分支，严禁在跨 Fork PR 上误删上游主仓同名分支或基线分支。
		if pr, pErr := p.fetchPullRequest(withoutHTTPProbeTracker(ctx), host, target.Owner, target.Repo, num); pErr == nil && pr != nil {
			headRef = firstNonEmpty(strings.TrimSpace(pr.Head.Ref), headRef)
			baseRef = strings.TrimSpace(pr.Base.Ref)
			if pr.Head.Repo != nil {
				headRepoSlug = strings.TrimSpace(pr.Head.Repo.FullName)
			}
			// 仅当源仓库明确等于目标仓库（或 REST 测试桩未返回 head.repo 且未标跨仓时仅校验非基线/main/master）才允许删除。
			sameRepo := headRepoSlug == "" || strings.EqualFold(headRepoSlug, target.Slug())
			notBase := headRef != "" &&
				!strings.EqualFold(headRef, baseRef) &&
				!strings.EqualFold(headRef, "main") &&
				!strings.EqualFold(headRef, "master")
			canDeleteRef = sameRepo && notBase
		}
	}

	body := map[string]any{"merge_method": method}
	if title := strings.TrimSpace(in.CommitTitle); title != "" {
		body["commit_title"] = title
	}
	if msg := strings.TrimSpace(in.CommitMessage); msg != "" {
		body["commit_message"] = msg
	}

	var mergeResp struct {
		SHA     string `json:"sha"`
		Merged  bool   `json:"merged"`
		Message string `json:"message"`
	}
	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/merge", num), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPut, apiPath, nil, body, &mergeResp); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	branchDeleted := false
	if in.DeleteBranch && canDeleteRef {
		refPath := buildRepoPath(target.Owner, target.Repo, "/git/refs/heads/"+escapeGitRefPath(headRef), nil)
		if delErr := p.githubRequestPath(ctx, host, http.MethodDelete, refPath, nil, nil, nil); delErr == nil {
			branchDeleted = true
		}
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	p.trackPRByNumberWithoutNotify(ctx, host, req.GetSessionId(), target, num)
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, "meta.toast_pr_merged", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok: true,
		ResultJson: mustJSON(map[string]any{
			"merged":        true,
			"sha":           mergeResp.SHA,
			"mergeMethod":   method,
			"branchDeleted": branchDeleted,
		}),
	}, nil
}

func escapeGitRefPath(ref string) string {
	parts := strings.Split(strings.TrimPrefix(strings.TrimSpace(ref), "/"), "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.Join(parts, "/")
}

const convertPRToDraftMutation = `
mutation ConvertPRToDraft($id: ID!) {
  convertPullRequestToDraft(input: { pullRequestId: $id }) {
    pullRequest {
      id
      isDraft
    }
  }
}`

const markPRReadyForReviewMutation = `
mutation MarkPRReadyForReview($id: ID!) {
  markPullRequestReadyForReview(input: { pullRequestId: $id }) {
    pullRequest {
      id
      isDraft
    }
  }
}`

func (p *Plugin) handleSetPullRequestDraftAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		Draft  bool   `json:"draft"`
		NodeID string `json:"nodeId"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	if _, ok := p.readToken(ctx, host); !ok {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "client.err_write_requires_token", nil)}, nil
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	nodeID := strings.TrimSpace(in.NodeID)
	if nodeID == "" {
		if pr, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num); pErr == nil && pr != nil {
			nodeID = strings.TrimSpace(pr.NodeID)
		}
	}
	if nodeID == "" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_missing_pr_node_id", nil)}, nil
	}

	gql, err := p.newGraphQLClient(ctx, host)
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	mutation := markPRReadyForReviewMutation
	toastKey := "meta.toast_pr_ready"
	if in.Draft {
		mutation = convertPRToDraftMutation
		toastKey = "meta.toast_pr_draft"
	}
	var resp map[string]any
	if err := gql.DoWithContext(ctx, mutation, map[string]any{"id": nodeID}, &resp); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: wrapGitHubClientError(loc, err).Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, toastKey, map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"draft": in.Draft, "nodeId": nodeID}),
	}, nil
}

func (p *Plugin) handleSetEntityStateAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		State       string `json:"state"`
		StateReason string `json:"stateReason"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	nextState := strings.ToLower(strings.TrimSpace(in.State))
	if nextState != "open" && nextState != "closed" {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_state", nil)}, nil
	}

	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	body := map[string]any{"state": nextState}
	// state_reason 仅在关闭 Issue 时有效（PR 或重开操作携带 completed/not_planned 会触发 GitHub HTTP 422）。
	if nextState == "closed" && isIssueActionContext(req) {
		if reason := strings.ToLower(strings.TrimSpace(in.StateReason)); reason == "completed" || reason == "not_planned" {
			body["state_reason"] = reason
		}
	}
	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d", num), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, body, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := resolveEntityActionViewID(req, target.Slug(), num)
	toastKey := "meta.toast_entity_closed"
	if nextState == "open" {
		toastKey = "meta.toast_entity_reopened"
	}
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, toastKey, map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"state": nextState}),
	}, nil
}

func (p *Plugin) handleUpdatePullRequestBranchAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/pulls/%d/update-branch", num), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPut, apiPath, nil, map[string]any{}, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, "meta.toast_branch_updated", map[string]string{
		"repo":   target.Slug(),
		"number": strconv.Itoa(num),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok:         true,
		ResultJson: mustJSON(map[string]any{"updated": true}),
	}, nil
}

func (p *Plugin) handleLinkDevelopmentIssueAction(ctx context.Context, host *pluginsdk.HostClient, loc string, req *pluginv1.InvokeActionRequest) (*pluginv1.InvokeActionResponse, error) {
	var in struct {
		IssueNumber int  `json:"issueNumber"`
		Linked      bool `json:"linked"`
	}
	if raw := strings.TrimSpace(req.GetPayloadJson()); raw != "" {
		if err := json.Unmarshal([]byte(raw), &in); err != nil {
			return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "meta.err_invalid_payload", nil)}, nil
		}
	}
	if in.IssueNumber <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_issue_number", nil)}, nil
	}
	num, owner, repo := p.extractActionRepoAndNumber(ctx, host, req)
	if num <= 0 {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: t(loc, "view.err_invalid_pr_number", nil)}, nil
	}
	target, err := p.resolveTargetRepo(ctx, host, owner, repo, "")
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	pr, err := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
	if err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}
	nextBody := updateClosingIssueReferenceInBodyWithRepo(pr.Body, target.Slug(), in.IssueNumber, in.Linked)
	if !in.Linked && nextBody == pr.Body {
		// 该议题系通过 GitHub 网页侧栏手动绑定而非 PR 正文关键字关联，明确提示避免假成功。
		return &pluginv1.InvokeActionResponse{
			Ok:           false,
			ErrorMessage: t(loc, "meta.err_unlink_not_in_body", map[string]string{"issueNumber": strconv.Itoa(in.IssueNumber)}),
		}, nil
	}
	apiPath := buildRepoPath(target.Owner, target.Repo, fmt.Sprintf("/issues/%d", num), nil)
	if err := p.githubRequestPath(ctx, host, http.MethodPatch, apiPath, nil, map[string]any{"body": nextBody}, nil); err != nil {
		return &pluginv1.InvokeActionResponse{Ok: false, ErrorMessage: err.Error()}, nil
	}

	p.invalidateHTTPCache()
	p.bumpDataRev()
	viewID := firstNonEmpty(strings.TrimSpace(req.GetViewId()), formatPRViewID(target.Slug(), num))
	toastKey := "meta.toast_issue_linked"
	if !in.Linked {
		toastKey = "meta.toast_issue_unlinked"
	}
	p.emitMutationRefresh(ctx, host, req.GetSessionId(), viewID, t(loc, toastKey, map[string]string{
		"repo":        target.Slug(),
		"number":      strconv.Itoa(num),
		"issueNumber": strconv.Itoa(in.IssueNumber),
	}), true)
	return &pluginv1.InvokeActionResponse{
		Ok: true,
		ResultJson: mustJSON(map[string]any{
			"issueNumber": in.IssueNumber,
			"linked":      in.Linked,
		}),
	}, nil
}

// updateClosingIssueReferenceInBody 在 PR 正文中精准添加或移除 `Closes #<n>` 关联声明，保留原有 Markdown 排版。
func updateClosingIssueReferenceInBody(body string, issueNum int, linked bool) string {
	return updateClosingIssueReferenceInBodyWithRepo(body, "", issueNum, linked)
}

func updateClosingIssueReferenceInBodyWithRepo(body, repoSlug string, issueNum int, linked bool) string {
	numStr := strconv.Itoa(issueNum)
	refAlts := []string{`#` + numStr}
	if slug := strings.TrimSpace(repoSlug); slug != "" {
		quoted := regexp.QuoteMeta(slug)
		refAlts = append(refAlts, quoted+`#`+numStr, `https?://[^/\s]+/`+quoted+`/issues/`+numStr)
	}
	refExpr := `(?:` + strings.Join(refAlts, `|`) + `)`
	kwExpr := `(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?):?\s+`
	exactPattern := regexp.MustCompile(`(?i)\b` + kwExpr + refExpr + `\b`)
	if linked {
		if exactPattern.MatchString(body) {
			return body
		}
		trimmed := strings.TrimRight(body, " \t\r\n")
		if trimmed == "" {
			return "Closes #" + numStr
		}
		return trimmed + "\n\nCloses #" + numStr
	}

	linePattern := regexp.MustCompile(`(?i)^\s*(?:[-*]\s+)?` + kwExpr + refExpr + `[.,;\s]*$`)
	inlinePattern := regexp.MustCompile(`(?i)(?:,\s*)?\b` + kwExpr + refExpr + `\b`)
	lines := strings.Split(strings.ReplaceAll(body, "\r\n", "\n"), "\n")
	kept := make([]string, 0, len(lines))
	for _, ln := range lines {
		if linePattern.MatchString(ln) {
			continue
		}
		cleaned := strings.TrimRight(inlinePattern.ReplaceAllString(ln, ""), " \t")
		kept = append(kept, cleaned)
	}
	return strings.TrimRight(strings.Join(kept, "\n"), "\n")
}
