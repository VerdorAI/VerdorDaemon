package github

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// GitHub Stacked Pull Requests（Stack 模式）拓扑发现、列表查询与两栏详情视图（design/0078）
// ==============================

const maxStackPRFetch = 100

type stackLayerPR struct {
	PR           ghPullRequest
	Layer        int // 1 = 底层根 PR（面向主干分支），递增至顶层 PR
	ParentNumber int // 0 表示根 PR，否则为依赖的下层 PR 编号
}

type detectedPRStack struct {
	RootNumber            int
	TopNumber             int
	BaseBranch            string
	RootTitle             string
	ChainSummary          string
	Layers                []stackLayerPR
	OpenCount             int
	DraftCount            int
	MergedCount           int
	Additions             int
	Deletions             int
	LatestUpdatedAt       string
	PrimaryAuthor         string
	PrimaryAuthorAvatar   string
	ContainsCurrentBranch bool
	BoardTracked          bool
}

// detectPRStacks 基于 PR 的 `base.ref == parent.head.ref` 分支依赖拓扑自动识别 GitHub Stacked PRs，
// 具备环路安全防护与底层 → 顶层拓扑排序，天然兼容原生 GitHub Stacks、`gh-stack` 与 Graphite 堆叠分支工作流。
func detectPRStacks(prs []ghPullRequest, currentBranch, headSHA string) []detectedPRStack {
	if len(prs) < 2 {
		return nil
	}

	byNumber := make(map[int]ghPullRequest, len(prs))
	headToPR := make(map[string]ghPullRequest, len(prs))
	for _, pr := range prs {
		if pr.Number <= 0 {
			continue
		}
		byNumber[pr.Number] = pr
		headKey := strings.ToLower(strings.TrimSpace(pr.Head.Ref))
		if headKey == "" {
			continue
		}
		existing, exists := headToPR[headKey]
		if !exists || preferStackHeadCandidate(pr, existing) {
			headToPR[headKey] = pr
		}
	}

	parentOf := make(map[int]int, len(byNumber))
	childrenOf := make(map[int][]int, len(byNumber))

	// 先确定父子边（避免自环），随后用祖先追踪防环。
	orderedNums := make([]int, 0, len(byNumber))
	for num := range byNumber {
		orderedNums = append(orderedNums, num)
	}
	sort.Ints(orderedNums)

	for _, num := range orderedNums {
		pr := byNumber[num]
		baseKey := strings.ToLower(strings.TrimSpace(pr.Base.Ref))
		if baseKey == "" {
			continue
		}
		parent, ok := headToPR[baseKey]
		if !ok || parent.Number == pr.Number {
			continue
		}
		if stackWouldCycle(pr.Number, parent.Number, parentOf) {
			continue
		}
		parentOf[pr.Number] = parent.Number
		childrenOf[parent.Number] = append(childrenOf[parent.Number], pr.Number)
	}

	// 找到所有无父节点且至少有 1 个子 PR 的根 PR。
	var roots []int
	for _, num := range orderedNums {
		if parentOf[num] == 0 && len(childrenOf[num]) > 0 {
			roots = append(roots, num)
		}
	}
	if len(roots) == 0 {
		return nil
	}

	stacks := make([]detectedPRStack, 0, len(roots))
	for _, rootNum := range roots {
		rootPR := byNumber[rootNum]
		layers := make([]stackLayerPR, 0, 4)
		type queueItem struct {
			num    int
			layer  int
			parent int
		}
		queue := []queueItem{{num: rootNum, layer: 1, parent: 0}}
		visited := map[int]bool{rootNum: true}

		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			pr := byNumber[cur.num]
			layers = append(layers, stackLayerPR{
				PR:           pr,
				Layer:        cur.layer,
				ParentNumber: cur.parent,
			})
			kids := append([]int(nil), childrenOf[cur.num]...)
			sort.Ints(kids)
			for _, kid := range kids {
				if visited[kid] {
					continue
				}
				visited[kid] = true
				queue = append(queue, queueItem{num: kid, layer: cur.layer + 1, parent: cur.num})
			}
		}

		if len(layers) < 2 {
			continue
		}
		stacks = append(stacks, summarizeDetectedStack(rootPR, layers, currentBranch, headSHA))
	}

	sort.SliceStable(stacks, func(i, j int) bool {
		if stacks[i].BoardTracked != stacks[j].BoardTracked {
			return stacks[i].BoardTracked
		}
		if stacks[i].ContainsCurrentBranch != stacks[j].ContainsCurrentBranch {
			return stacks[i].ContainsCurrentBranch
		}
		if stacks[i].LatestUpdatedAt != stacks[j].LatestUpdatedAt {
			return stacks[i].LatestUpdatedAt > stacks[j].LatestUpdatedAt
		}
		return stacks[i].RootNumber > stacks[j].RootNumber
	})
	return stacks
}

func preferStackHeadCandidate(candidate, existing ghPullRequest) bool {
	candOpen := strings.EqualFold(candidate.State, "open")
	exOpen := strings.EqualFold(existing.State, "open")
	if candOpen != exOpen {
		return candOpen
	}
	return candidate.Number > existing.Number
}

func stackWouldCycle(childNum, parentNum int, parentOf map[int]int) bool {
	cur := parentNum
	for hops := 0; cur > 0 && hops < 128; hops++ {
		if cur == childNum {
			return true
		}
		cur = parentOf[cur]
	}
	return false
}

func summarizeDetectedStack(rootPR ghPullRequest, layers []stackLayerPR, currentBranch, headSHA string) detectedPRStack {
	st := detectedPRStack{
		RootNumber:          rootPR.Number,
		TopNumber:           layers[len(layers)-1].PR.Number,
		BaseBranch:          strings.TrimSpace(rootPR.Base.Ref),
		RootTitle:           strings.TrimSpace(rootPR.Title),
		Layers:              layers,
		PrimaryAuthor:       strings.TrimSpace(rootPR.User.Login),
		PrimaryAuthorAvatar: strings.TrimSpace(rootPR.User.AvatarURL),
	}
	chainParts := make([]string, 0, len(layers))
	for _, lp := range layers {
		pr := lp.PR
		chainParts = append(chainParts, fmt.Sprintf("#%d", pr.Number))
		st.Additions += pr.Additions
		st.Deletions += pr.Deletions
		switch prDisplayState(&pr) {
		case "merged":
			st.MergedCount++
		case "draft":
			st.DraftCount++
		case "open":
			st.OpenCount++
		}
		if pr.UpdatedAt > st.LatestUpdatedAt {
			st.LatestUpdatedAt = pr.UpdatedAt
		}
		if isCurrentBranchPR(pr, currentBranch, headSHA) {
			st.ContainsCurrentBranch = true
		}
	}
	st.ChainSummary = strings.Join(chainParts, " → ")
	return st
}

// ==============================
// repo:stacks 切片查询（默认看板已登记 + GitHub 限定词筛选）
// ==============================

func (p *Plugin) queryRepoStacksWithSearch(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	rawQuery string,
) (any, error) {
	parsed := parseGitHubSearchQueryForSession(rawQuery, sessionID, false)
	accountLogin := p.resolveAuthenticatedLogin(ctx, host)
	if parsed.UsesMe && accountLogin == "" {
		accountLogin = p.resolveAuthenticatedLoginForMe(ctx, host)
	}
	if parsed.UsesMe && accountLogin == "" {
		return nil, errors.New(t(loc, "search.err_me_requires_login", nil))
	}

	if parsed.BoardOnly {
		return p.queryBoardTrackedStacks(ctx, host, loc, target, sessionID, parsed, accountLogin)
	}

	repos := resolveQueryTargetRepos(target, parsed)
	if len(repos) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "rest",
			"totalCount": 0,
			"items":      []map[string]any{},
		}, nil
	}
	multiRepo := len(repos) > 1

	fetchState := "open"
	for _, q := range parsed.Qualifiers {
		lv := strings.ToLower(strings.TrimSpace(q.Value))
		if (q.Key == "state" || q.Key == "is") && (lv == "all" || lv == "closed" || lv == "merged") {
			fetchState = "all"
			break
		}
	}

	type repoStackBatch struct {
		repo   resolvedRepo
		stacks []detectedPRStack
		err    error
	}
	batches := make([]repoStackBatch, len(repos))
	sem := make(chan struct{}, boardFetchConcurrency)
	var wg sync.WaitGroup
	for i, r := range repos {
		wg.Add(1)
		go func(idx int, rt resolvedRepo) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			fetchCtx := ctx
			if multiRepo {
				fetchCtx = withoutHTTPProbeTracker(ctx)
			}
			prs, err := p.fetchPullRequests(fetchCtx, host, rt.Owner, rt.Repo, fetchState, maxStackPRFetch)
			if err != nil {
				batches[idx] = repoStackBatch{repo: rt, err: err}
				return
			}
			stacks := detectPRStacks(prs, rt.Branch, rt.HeadSHA)
			var matched []detectedPRStack
			for _, st := range stacks {
				if matchesStackLocalQuery(st, parsed, accountLogin) {
					matched = append(matched, st)
				}
			}
			batches[idx] = repoStackBatch{repo: rt, stacks: matched}
		}(i, r)
	}
	wg.Wait()

	type mixedStack struct {
		repo  resolvedRepo
		stack detectedPRStack
	}
	var merged []mixedStack
	var firstErr error
	for _, b := range batches {
		if b.err != nil {
			if firstErr == nil {
				firstErr = b.err
			}
			continue
		}
		for _, st := range b.stacks {
			merged = append(merged, mixedStack{repo: b.repo, stack: st})
		}
	}
	if len(merged) == 0 && firstErr != nil {
		return nil, firstErr
	}
	sort.SliceStable(merged, func(i, j int) bool {
		if merged[i].stack.ContainsCurrentBranch != merged[j].stack.ContainsCurrentBranch {
			return merged[i].stack.ContainsCurrentBranch
		}
		if merged[i].stack.LatestUpdatedAt != merged[j].stack.LatestUpdatedAt {
			return merged[i].stack.LatestUpdatedAt > merged[j].stack.LatestUpdatedAt
		}
		return merged[i].stack.RootNumber > merged[j].stack.RootNumber
	})

	items := make([]map[string]any, 0, len(merged))
	avatars := make([]string, 0, len(merged))
	for _, m := range merged {
		rows, avs := buildStackCompactItems(loc, m.repo, []detectedPRStack{m.stack})
		for _, row := range rows {
			if multiRepo {
				prependRepoToSubtitle(row, m.repo.Slug())
			}
			items = append(items, row)
		}
		avatars = append(avatars, avs...)
	}
	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "rest",
		"totalCount": len(items),
		"items":      items,
	}
	if avatarMap := p.buildCachedAvatarMap(avatars...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func (p *Plugin) queryBoardTrackedStacks(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc string,
	target resolvedRepo,
	sessionID string,
	parsed parsedGitHubSearchQuery,
	accountLogin string,
) (any, error) {
	prTracks := p.resolveBoardTrackedPRs(ctx, host, sessionID)
	if len(prTracks) == 0 {
		return map[string]any{
			"repo":       target.Slug(),
			"queryMode":  "board",
			"boardEmpty": true,
			"totalCount": 0,
			"emptyText":  t(loc, "search.empty_board_stacks", nil),
			"items":      []map[string]any{},
		}, nil
	}

	type repoTrackedGroup struct {
		owner   string
		repo    string
		numbers map[int]bool
		seeded  []ghPullRequest
	}
	groups := make(map[string]*repoTrackedGroup)
	groupOrder := make([]string, 0, 4)
	for _, entry := range prTracks {
		if !repoMatchesParsedRepoQualifiers(entry.track.Owner, entry.track.Repo, parsed) {
			continue
		}
		slug := strings.ToLower(entry.track.Owner + "/" + entry.track.Repo)
		g, ok := groups[slug]
		if !ok {
			g = &repoTrackedGroup{
				owner:   entry.track.Owner,
				repo:    entry.track.Repo,
				numbers: make(map[int]bool),
			}
			groups[slug] = g
			groupOrder = append(groupOrder, slug)
		}
		g.numbers[entry.track.Number] = true
		if entry.pr != nil {
			g.seeded = append(g.seeded, *entry.pr)
		}
	}

	preferActiveOnly := !hasExplicitBoardStateQualifier(parsed)
	allItems := make([]map[string]any, 0, len(groupOrder)*2)
	activeItems := make([]map[string]any, 0, len(groupOrder)*2)
	allAvatars := make([]string, 0, len(groupOrder)*2)
	activeAvatars := make([]string, 0, len(groupOrder)*2)
	mixedBoardRepos := len(groupOrder) > 1
	for _, slug := range groupOrder {
		g := groups[slug]
		prs, err := p.fetchPullRequests(withoutHTTPProbeTracker(ctx), host, g.owner, g.repo, "open", maxStackPRFetch)
		if err != nil {
			prs = nil
		}
		mergedPool := mergePRPools(prs, g.seeded)
		branchHint := ""
		shaHint := ""
		if strings.EqualFold(target.Slug(), g.owner+"/"+g.repo) {
			branchHint = target.Branch
			shaHint = target.HeadSHA
		}
		stacks := detectPRStacks(mergedPool, branchHint, shaHint)
		itemTarget := target
		itemTarget.Owner = g.owner
		itemTarget.Repo = g.repo
		for _, st := range stacks {
			hasBoardPR := false
			for _, lp := range st.Layers {
				if g.numbers[lp.PR.Number] {
					hasBoardPR = true
					break
				}
			}
			if !hasBoardPR {
				continue
			}
			st.BoardTracked = true
			if !matchesStackLocalQuery(st, parsed, accountLogin) {
				continue
			}
			stackActive := false
			for _, lp := range st.Layers {
				if isBoardPRActive(lp.PR) {
					stackActive = true
					break
				}
			}
			rows, avs := buildStackCompactItems(loc, itemTarget, []detectedPRStack{st})
			for _, r := range rows {
				if mixedBoardRepos {
					prependRepoToSubtitle(r, itemTarget.Slug())
				}
				r["boardTracked"] = true
				allItems = append(allItems, r)
				if stackActive {
					activeItems = append(activeItems, r)
				}
			}
			allAvatars = append(allAvatars, avs...)
			if stackActive {
				activeAvatars = append(activeAvatars, avs...)
			}
		}
	}

	items := allItems
	avatars := allAvatars
	if preferActiveOnly && len(activeItems) > 0 {
		items = activeItems
		avatars = activeAvatars
	}

	res := map[string]any{
		"repo":       target.Slug(),
		"queryMode":  "board",
		"boardEmpty": len(groupOrder) == 0,
		"totalCount": len(items),
		"items":      items,
	}
	if len(groupOrder) == 0 {
		res["emptyText"] = t(loc, "search.empty_board_stacks", nil)
	}
	if avatarMap := p.buildCachedAvatarMap(avatars...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func mergePRPools(primary, extra []ghPullRequest) []ghPullRequest {
	seen := make(map[int]bool, len(primary)+len(extra))
	out := make([]ghPullRequest, 0, len(primary)+len(extra))
	for _, pr := range primary {
		if pr.Number > 0 && !seen[pr.Number] {
			seen[pr.Number] = true
			out = append(out, pr)
		}
	}
	for _, pr := range extra {
		if pr.Number > 0 && !seen[pr.Number] {
			seen[pr.Number] = true
			out = append(out, pr)
		}
	}
	return out
}

func matchesStackLocalQuery(st detectedPRStack, parsed parsedGitHubSearchQuery, accountLogin string) bool {
	if parsed.DirectNum > 0 {
		for _, lp := range st.Layers {
			if lp.PR.Number == parsed.DirectNum {
				return true
			}
		}
		return false
	}
	if len(parsed.Qualifiers) == 0 && len(parsed.Mentions) == 0 && len(parsed.FreeTerms) == 0 {
		return true
	}
	for _, lp := range st.Layers {
		if matchesPRLocalQuery(lp.PR, parsed, accountLogin) {
			return true
		}
	}
	return false
}

// ==============================
// stack:<slug>#<rootNumber>:layers 详情切片与两栏视图构建
// ==============================

func (p *Plugin) queryStackSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest, repoHint string) (any, error) {
	idx := strings.LastIndexByte(rest, ':')
	if idx <= 0 {
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "stack:" + rest}))
	}
	targetPart := rest[:idx]
	subKind := rest[idx+1:]
	if repoHint != "" && !strings.Contains(targetPart, "#") {
		targetPart = repoHint + "#" + targetPart
	}
	target, num, err := p.parseRepoAndNumberSpec(ctx, host, loc, targetPart)
	if err != nil {
		return nil, err
	}
	if subKind != "layers" {
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "stack:" + rest}))
	}

	var (
		openPRs []ghPullRequest
		rootPR  *ghPullRequest
		listErr error
		wg      sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		openPRs, listErr = p.fetchPullRequests(ctx, host, target.Owner, target.Repo, "open", maxStackPRFetch)
	}()
	go func() {
		defer wg.Done()
		if pr, pErr := p.fetchPullRequest(withoutHTTPProbeTracker(ctx), host, target.Owner, target.Repo, num); pErr == nil {
			rootPR = pr
		}
	}()
	wg.Wait()

	if listErr != nil && rootPR == nil {
		return nil, listErr
	}
	pool := openPRs
	if rootPR != nil {
		pool = mergePRPools(openPRs, []ghPullRequest{*rootPR})
	}
	stacks := detectPRStacks(pool, target.Branch, target.HeadSHA)
	var found *detectedPRStack
	findStackForNumber := func(list []detectedPRStack) *detectedPRStack {
		for i := range list {
			for _, lp := range list[i].Layers {
				if lp.PR.Number == num {
					return &list[i]
				}
			}
		}
		return nil
	}
	found = findStackForNumber(stacks)
	// 若开放 PR 池未能重构出堆叠链（或目标根 PR 本身已关闭/合并），回退拉取 state="all" 还原含已合并层级的完整 Stack。
	if found == nil || (rootPR != nil && !strings.EqualFold(rootPR.State, "open")) {
		if allPRs, aErr := p.fetchPullRequests(withoutHTTPProbeTracker(ctx), host, target.Owner, target.Repo, "all", maxStackPRFetch); aErr == nil && len(allPRs) > 0 {
			allPool := mergePRPools(allPRs, pool)
			if reconstructed := findStackForNumber(detectPRStacks(allPool, target.Branch, target.HeadSHA)); reconstructed != nil {
				found = reconstructed
			}
		}
	}

	// 若该 PR 关联的栈已合并拆分，降级以单层视图展示目标 PR，确保详情页不空白。
	if found == nil && rootPR != nil {
		single := summarizeDetectedStack(*rootPR, []stackLayerPR{{PR: *rootPR, Layer: 1, ParentNumber: 0}}, target.Branch, target.HeadSHA)
		found = &single
	}
	if found == nil {
		return map[string]any{
			"repo":       target.Slug(),
			"rootNumber": num,
			"items":      []map[string]any{},
			"emptyText":  t(loc, "stacks.empty_detail", nil),
		}, nil
	}

	totalLayers := len(found.Layers)
	layerItems := make([]map[string]any, 0, totalLayers)
	avatars := make([]string, 0, totalLayers)
	for i, lp := range found.Layers {
		built := buildPRCompactItems(loc, target, []ghPullRequest{lp.PR})
		if len(built) == 0 {
			continue
		}
		row := built[0]
		layerTag := fmt.Sprintf("%d/%d", i+1, totalLayers)
		row["title"] = fmt.Sprintf("[%s] %s", layerTag, lp.PR.Title)
		row["stackLayer"] = lp.Layer
		row["stackParentNumber"] = lp.ParentNumber
		layerItems = append(layerItems, row)
		if lp.PR.User.AvatarURL != "" {
			avatars = append(avatars, lp.PR.User.AvatarURL)
		}
	}

	mermaidSrc := buildStackMermaidDiagram(*found)
	summaryLine := t(loc, "stacks.detail_header", map[string]string{
		"base":  firstNonEmpty(found.BaseBranch, "main"),
		"count": strconv.Itoa(totalLayers),
		"chain": found.ChainSummary,
	})
	res := map[string]any{
		"repo":         target.Slug(),
		"rootNumber":   found.RootNumber,
		"baseBranch":   found.BaseBranch,
		"prCount":      totalLayers,
		"chainSummary": found.ChainSummary,
		"summaryLine":  summaryLine,
		"mermaid":      mermaidSrc,
		"items":        layerItems,
	}
	if avatarMap := p.buildCachedAvatarMap(avatars...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	return res, nil
}

func buildStackMermaidDiagram(st detectedPRStack) string {
	var sb strings.Builder
	sb.WriteString("flowchart LR\n")
	baseName := sanitizeMermaidLabel(firstNonEmpty(st.BaseBranch, "main"), 28)
	sb.WriteString(fmt.Sprintf("  base([\"%s\"])\n", baseName))
	for i, lp := range st.Layers {
		nodeID := fmt.Sprintf("pr_%d", lp.PR.Number)
		title := sanitizeMermaidLabel(lp.PR.Title, 32)
		label := fmt.Sprintf("#%d (%d/%d) %s", lp.PR.Number, i+1, len(st.Layers), title)
		sb.WriteString(fmt.Sprintf("  %s[\"%s\"]\n", nodeID, label))
		if lp.ParentNumber == 0 {
			sb.WriteString(fmt.Sprintf("  base --> %s\n", nodeID))
		} else {
			sb.WriteString(fmt.Sprintf("  pr_%d --> %s\n", lp.ParentNumber, nodeID))
		}
	}
	return sb.String()
}

func sanitizeMermaidLabel(raw string, maxRunes int) string {
	cleaned := strings.NewReplacer(
		"\r", " ",
		"\n", " ",
		"\\", "/",
		`"`, "'",
		"`", "'",
		"[", "(",
		"]", ")",
		"<", "",
		">", "",
	).Replace(strings.TrimSpace(raw))
	runes := []rune(cleaned)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "…"
	}
	return cleaned
}

func buildStackCompactItems(loc string, target resolvedRepo, stacks []detectedPRStack) ([]map[string]any, []string) {
	slug := target.Slug()
	items := make([]map[string]any, 0, len(stacks))
	avatars := make([]string, 0, len(stacks))
	for _, st := range stacks {
		openViewID := formatStackViewID(slug, st.RootNumber)
		canonical := fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, st.RootNumber)
		badge := t(loc, "stacks.layer_count_badge", map[string]string{"count": strconv.Itoa(len(st.Layers))})
		tone := "primary"
		if st.OpenCount == 0 && st.DraftCount > 0 {
			tone = "muted"
		}
		subParts := []string{st.ChainSummary}
		if st.BaseBranch != "" {
			subParts = append(subParts, "→ "+st.BaseBranch)
		}
		if st.PrimaryAuthor != "" {
			subParts = append(subParts, "@"+st.PrimaryAuthor)
		}
		if st.PrimaryAuthorAvatar != "" {
			avatars = append(avatars, st.PrimaryAuthorAvatar)
		}
		items = append(items, map[string]any{
			"id":            openViewID,
			"kind":          "stack",
			"repo":          slug,
			"icon":          "stack",
			"tone":          tone,
			"badgeTone":     tone,
			"title":         firstNonEmpty(st.RootTitle, fmt.Sprintf("Stack #%d", st.RootNumber)),
			"number":        st.RootNumber,
			"author":        st.PrimaryAuthor,
			"authorAvatar":  st.PrimaryAuthorAvatar,
			"branch":        st.BaseBranch,
			"updatedAt":     canonicalISO8601(st.LatestUpdatedAt),
			"subtitle":      strings.Join(subParts, " · "),
			"badge":         badge,
			"currentBranch": st.ContainsCurrentBranch,
			"boardTracked":  st.BoardTracked,
			"optimisticSheet": map[string]any{
				"viewId":       openViewID,
				"title":        fmt.Sprintf("Stack · %s", st.ChainSummary),
				"subtitle":     fmt.Sprintf("%s · → %s", slug, firstNonEmpty(st.BaseBranch, "main")),
				"skeletonKind": "code_review",
			},
			"pluginEntity": map[string]any{
				"pluginId":     PluginID,
				"canonicalUrl": canonical,
				"targetKey":    fmt.Sprintf("pr:%s#%d", slug, st.RootNumber),
				"ruleId":       "verdor-github-pr",
				"openViewId":   formatPRViewID(slug, st.RootNumber),
			},
		})
	}
	return items, avatars
}

func buildStackCompactListNode(loc string) *pluginv1.ViewNode {
	const visibleExpr = "state.root_tab == 'stacks'"
	props := map[string]any{
		"row_key":              "id",
		"filterStateKey":       "search_query",
		"remoteSearchParamKey": "q",
		"sessionScoped":        true,
		"localFilterFields":    []string{"title", "subtitle", "number", "author", "branch"},
		"emptyText":            t(loc, "stacks.empty_compact", nil),
		"emptyQuickFilters":    buildEmptyQuickFilters(loc, "stacks"),
		"avatarResolveDataKey": "avatars:resolve",
	}
	return &pluginv1.ViewNode{
		Id:                  "gh-stack-list",
		Kind:                "compact_list",
		DataKey:             "repo:stacks",
		ClientOnly:          true,
		VisibleWhen:         visibleExpr,
		OptimisticSheetJson: `{"viewIdTemplate":"stack-{{repo}}#{{number}}","titleTemplate":"Stack #{{number}} {{title}}","subtitleTemplate":"{{repo}}","skeletonKind":"code_review"}`,
		PropsJson:           mustJSON(props),
	}
}

func (p *Plugin) buildStackRailDocument(loc, viewID string, target resolvedRepo, rootNumber int, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	layersDataKey := formatStackSliceDataKey(slug, rootNumber, "layers")
	listProps := map[string]any{
		"row_key":              "id",
		"emptyText":            t(loc, "stacks.empty_detail", nil),
		"avatarResolveDataKey": "avatars:resolve",
	}
	if isCrossRepo {
		listProps["dataParams"] = map[string]string{"repo": slug}
	}
	doc := &pluginv1.ViewDocument{
		ViewId:       viewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, viewID, slug, fmt.Sprintf("stack:%d", rootNumber)),
		StateJson: mustJSON(map[string]any{
			"repo":       slug,
			"rootNumber": rootNumber,
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-stack-rail-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:   "gh-stack-rail-toolbar",
					Kind: "toolbar",
					Children: []*pluginv1.ViewNode{
						{
							Id:         "gh-stack-back-btn",
							Kind:       "button",
							Label:      t(loc, "view.back_to_list", nil),
							ActionId:   "close_sheet",
							ActionKind: "close_sheet",
							Tone:       "default",
						},
						{
							Id:   "gh-stack-rail-badge",
							Kind: "badge",
							Text: fmt.Sprintf("Stack #%d", rootNumber),
							Tone: "primary",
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
					Id:   "gh-stack-rail-divider",
					Kind: "divider",
				},
				{
					Id:         "gh-stack-rail-layers",
					Kind:       "compact_list",
					DataKey:    layersDataKey,
					ClientOnly: true,
					PropsJson:  mustJSON(listProps),
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func (p *Plugin) buildStackSheetDocument(loc, viewID string, target resolvedRepo, rootNumber int, isCrossRepo bool) *pluginv1.ViewDocument {
	slug := target.Slug()
	canonicalViewID := firstNonEmpty(viewID, formatStackViewID(slug, rootNumber))
	layersDataKey := formatStackSliceDataKey(slug, rootNumber, "layers")
	webURL := fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), slug, rootNumber)

	diagramProps := map[string]any{
		"mermaidField": "mermaid",
		"headerField":  "summaryLine",
	}
	listProps := map[string]any{
		"row_key":              "id",
		"emptyText":            t(loc, "stacks.empty_detail", nil),
		"avatarResolveDataKey": "avatars:resolve",
	}
	if isCrossRepo {
		dp := map[string]string{"repo": slug}
		diagramProps["dataParams"] = dp
		listProps["dataParams"] = dp
	}

	doc := &pluginv1.ViewDocument{
		ViewId:       canonicalViewID,
		ChromeMode:   edgeChromeMode,
		StaleAfterMs: defaultViewStaleMs,
		DataRev:      p.computeDetailDataRev(loc, canonicalViewID, slug, fmt.Sprintf("stack:%d", rootNumber)),
		Title:        fmt.Sprintf("Stack #%d", rootNumber),
		Subtitle:     slug,
		StateJson: mustJSON(map[string]any{
			"repo":           slug,
			"rootNumber":     rootNumber,
			"selectedItemId": canonicalViewID,
		}),
		Root: &pluginv1.ViewNode{
			Id:      "gh-stack-sheet-root",
			Kind:    "stack",
			Surface: "base",
			Children: []*pluginv1.ViewNode{
				{
					Id:    "gh-stack-sheet-toolbar",
					Kind:  "toolbar",
					Label: fmt.Sprintf("Stack #%d", rootNumber),
					Children: []*pluginv1.ViewNode{
						{
							Id:                "gh-stack-open-web",
							Kind:              "button",
							Label:             t(loc, "view.open_in_github_btn", nil),
							ActionId:          "open_stack_web",
							ActionKind:        "open_link",
							ActionPayloadJson: mustJSON(map[string]string{"url": webURL}),
							Tone:              "default",
						},
					},
				},
				{
					Id:        "gh-stack-mermaid-diagram",
					Kind:      "markdown",
					DataKey:   layersDataKey,
					PropsJson: mustJSON(diagramProps),
				},
				{
					Id:   "gh-stack-sheet-divider",
					Kind: "divider",
				},
				{
					Id:         "gh-stack-sheet-layers",
					Kind:       "compact_list",
					DataKey:    layersDataKey,
					ClientOnly: true,
					PropsJson:  mustJSON(listProps),
				},
			},
		},
	}
	doc.LayoutHash = computeLocalizedLayoutHash(doc, loc)
	return doc
}

func formatStackViewID(slug string, rootNumber int) string {
	if slug != "" {
		return fmt.Sprintf("stack-%s#%d", slug, rootNumber)
	}
	return fmt.Sprintf("stack-%d", rootNumber)
}

func formatStackSliceDataKey(slug string, rootNumber int, subKind string) string {
	if slug != "" {
		return fmt.Sprintf("stack:%s#%d:%s", slug, rootNumber, subKind)
	}
	return fmt.Sprintf("stack:%d:%s", rootNumber, subKind)
}
