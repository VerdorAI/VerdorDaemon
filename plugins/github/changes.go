package github

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// QueryData 切片数据源与本地 host.git@v1 优先聚合（spec/0005、design/0078 §4.2 & §5.4）
// ==============================

const (
	maxPRFilesCount     = 300
	maxDiffSliceBytes   = 2 * 1024 * 1024 // 单文件主动按需加载上限（2 MiB）
	maxInlinePatchBytes = 256 * 1024      // 单文件列表默认自动展示阈值（256 KiB，超出则延迟待人工点击加载）
	maxToolDiffBytes    = 256 * 1024      // AI 工具单次读取差异预算上限（256 KiB，防止撑爆模型上下文）
	defaultSliceStaleMs = 30000
	commitSliceStaleMs  = 60000
)

type sliceFileCommentItem struct {
	ID           string `json:"id"`
	FilePath     string `json:"filePath"`
	Side         string `json:"side"`
	Line         int    `json:"line"`
	StartLine    int    `json:"startLine"`
	EndLine      int    `json:"endLine"`
	Author       string `json:"author"`
	AuthorAvatar string `json:"authorAvatar,omitempty"`
	CreatedAt    string `json:"createdAt,omitempty"`
	Body         string `json:"body"`
	Resolved     bool   `json:"resolved,omitempty"`
	Outdated     bool   `json:"outdated,omitempty"`
	ThreadID     string `json:"threadId,omitempty"`
}

type sliceFileChangeItem struct {
	ID           string                 `json:"id"`
	Path         string                 `json:"path"`
	PreviousPath string                 `json:"previousPath,omitempty"`
	Status       string                 `json:"status"`
	Additions    int                    `json:"additions"`
	Deletions    int                    `json:"deletions"`
	IsBinary          bool                   `json:"isBinary"`
	UnifiedDiff       string                 `json:"unifiedDiff,omitempty"`
	Patch             string                 `json:"patch,omitempty"`
	PatchDataKey      string                 `json:"patchDataKey,omitempty"`
	DeferredLargeDiff bool                   `json:"deferredLargeDiff,omitempty"`
	PatchBytes        int                    `json:"patchBytes,omitempty"`
	Truncated         bool                   `json:"truncated"`
	CommentCount int                    `json:"commentCount,omitempty"`
	Comments     []sliceFileCommentItem `json:"comments,omitempty"`
	DiffRef      map[string]any         `json:"diffRef,omitempty"`
}

type unifiedCommitItem struct {
	Hash              string   `json:"hash"`
	ShortHash         string   `json:"shortHash"`
	ParentHashes      []string `json:"parentHashes,omitempty"`
	Subject           string   `json:"subject"`
	Body              string   `json:"body,omitempty"`
	AuthorName        string   `json:"authorName"`
	AuthorEmail       string   `json:"authorEmail,omitempty"`
	AuthorLogin       string   `json:"authorLogin,omitempty"`
	AuthorAvatar      string   `json:"authorAvatar,omitempty"`
	AuthorTimeUnix    int64    `json:"authorTimeUnix,omitempty"`
	Date              string   `json:"date,omitempty"`
	Refs              []string `json:"refs,omitempty"`
	IsHead            bool     `json:"isHead,omitempty"`
	Unpushed          bool     `json:"unpushed,omitempty"`
	ChangedFilesCount int      `json:"changedFilesCount,omitempty"`
	Additions         int      `json:"additions,omitempty"`
	Deletions         int      `json:"deletions,omitempty"`
	URL               string   `json:"url,omitempty"`
	Source            string   `json:"source"` // "local_git" | "github_rest"
}

// QueryData 按独立 `data_key` 提供 PR 文件树、单文件 Diff、提交拓扑、CI 检查、
// 本地优先 Commit 变更、分支对比与安全头像批量解析切片，支持确定性 SHA-256 ETag 协商与有快照一致性守卫的条件探测。
func (p *Plugin) QueryData(ctx context.Context, host *pluginsdk.HostClient, req *pluginv1.QueryDataRequest) (*pluginv1.QueryDataResponse, error) {
	ctx, loc := withRequestLocale(ctx, req.GetLocale())
	key := strings.TrimSpace(req.GetDataKey())
	if key == "" {
		return &pluginv1.QueryDataResponse{ErrorMessage: t(loc, "changes.err_invalid_data_key", map[string]string{"key": key})}, nil
	}

	var (
		payload any
		staleMs uint32 = defaultSliceStaleMs
		err     error
	)

	if key == "avatars:resolve" {
		payload, staleMs, err = p.queryAvatarsResolveSlice(ctx, host, req.GetParamsJson())
		if err != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
		}
		skipCache := false
		if uc, ok := payload.(uncacheableSlicePayload); ok {
			payload = uc.payload
			skipCache = true
		}
		rawJSON, mErr := json.Marshal(payload)
		if mErr != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: mErr.Error()}, nil
		}
		if skipCache {
			return &pluginv1.QueryDataResponse{
				NotModified:  false,
				Etag:         "",
				PayloadJson:  string(rawJSON),
				StaleAfterMs: 0,
			}, nil
		}
		etag := computeSliceETag(rawJSON)
		if known := strings.TrimSpace(req.GetKnownEtag()); known != "" && known == etag {
			return &pluginv1.QueryDataResponse{
				NotModified:  true,
				Etag:         etag,
				StaleAfterMs: staleMs,
			}, nil
		}
		return &pluginv1.QueryDataResponse{
			NotModified:  false,
			Etag:         etag,
			PayloadJson:  string(rawJSON),
			StaleAfterMs: staleMs,
		}, nil
	}

	if key == "images:resolve" {
		payload, staleMs, err = p.queryImagesResolveSlice(ctx, host, req.GetParamsJson())
		if err != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
		}
		skipCache := false
		if uc, ok := payload.(uncacheableSlicePayload); ok {
			payload = uc.payload
			skipCache = true
		}
		rawJSON, mErr := json.Marshal(payload)
		if mErr != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: mErr.Error()}, nil
		}
		if skipCache {
			return &pluginv1.QueryDataResponse{
				NotModified:  false,
				Etag:         "",
				PayloadJson:  string(rawJSON),
				StaleAfterMs: 0,
			}, nil
		}
		etag := computeSliceETag(rawJSON)
		if known := strings.TrimSpace(req.GetKnownEtag()); known != "" && known == etag {
			return &pluginv1.QueryDataResponse{
				NotModified:  true,
				Etag:         etag,
				StaleAfterMs: staleMs,
			}, nil
		}
		return &pluginv1.QueryDataResponse{
			NotModified:  false,
			Etag:         etag,
			PayloadJson:  string(rawJSON),
			StaleAfterMs: staleMs,
		}, nil
	}

	if key == "user:hovercard" {
		payload, staleMs, err = p.queryUserHovercardSlice(ctx, host, req.GetParamsJson())
		if err != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
		}
		skipCache := false
		if uc, ok := payload.(uncacheableSlicePayload); ok {
			payload = uc.payload
			skipCache = true
		}
		rawJSON, mErr := json.Marshal(payload)
		if mErr != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: mErr.Error()}, nil
		}
		if skipCache {
			return &pluginv1.QueryDataResponse{PayloadJson: string(rawJSON), StaleAfterMs: 0}, nil
		}
		etag := computeSliceETag(rawJSON)
		if known := strings.TrimSpace(req.GetKnownEtag()); known != "" && known == etag {
			return &pluginv1.QueryDataResponse{NotModified: true, Etag: etag, StaleAfterMs: staleMs}, nil
		}
		return &pluginv1.QueryDataResponse{Etag: etag, PayloadJson: string(rawJSON), StaleAfterMs: staleMs}, nil
	}

	if key == "entity:hovercard" {
		payload, staleMs, err = p.queryEntityHovercardSlice(ctx, host, loc, req.GetParamsJson())
		if err != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
		}
		skipCache := false
		if uc, ok := payload.(uncacheableSlicePayload); ok {
			payload = uc.payload
			skipCache = true
		}
		rawJSON, mErr := json.Marshal(payload)
		if mErr != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: mErr.Error()}, nil
		}
		if skipCache {
			return &pluginv1.QueryDataResponse{PayloadJson: string(rawJSON), StaleAfterMs: 0}, nil
		}
		etag := computeSliceETag(rawJSON)
		if known := strings.TrimSpace(req.GetKnownEtag()); known != "" && known == etag {
			return &pluginv1.QueryDataResponse{NotModified: true, Etag: etag, StaleAfterMs: staleMs}, nil
		}
		return &pluginv1.QueryDataResponse{Etag: etag, PayloadJson: string(rawJSON), StaleAfterMs: staleMs}, nil
	}

	if key == "account:profile" {
		payload, staleMs, err = p.queryAccountProfileSlice(ctx, host, loc, req.GetParamsJson())
		if err != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: err.Error()}, nil
		}
		rawJSON, mErr := json.Marshal(payload)
		if mErr != nil {
			return &pluginv1.QueryDataResponse{ErrorMessage: mErr.Error()}, nil
		}
		etag := computeSliceETag(rawJSON)
		if known := strings.TrimSpace(req.GetKnownEtag()); known != "" && known == etag && !extractBoolField(req.GetParamsJson(), "force") {
			return &pluginv1.QueryDataResponse{
				NotModified:  true,
				Etag:         etag,
				StaleAfterMs: staleMs,
			}, nil
		}
		return &pluginv1.QueryDataResponse{
			NotModified:  false,
			Etag:         etag,
			PayloadJson:  string(rawJSON),
			StaleAfterMs: staleMs,
		}, nil
	}

	repoHint := extractStringField(req.GetParamsJson(), "repo", "slug")
	searchQuery := extractStringField(req.GetParamsJson(), "q", "query", "search_query")
	lazyTimeline := extractBoolField(req.GetParamsJson(), "lazyTimeline")
	sessionID := firstNonEmpty(strings.TrimSpace(req.GetSessionId()), extractStringField(req.GetParamsJson(), "_sid"))
	knownETag := strings.TrimSpace(req.GetKnownEtag())
	rawTok, hasTok := p.readToken(ctx, host)
	tokenFP := tokenCacheFingerprint(rawTok, hasTok)
	ghHost := p.resolveGitHubHost(ctx, host)

	conditionalReq := isConditionalRevalidateRequest(req.GetParamsJson())
	if conditionalReq && knownETag != "" {
		if resp, handled, cErr := p.tryConditionalSliceRevalidate(ctx, host, loc, key, repoHint, knownETag, tokenFP, hasTok, lazyTimeline, staleMs); cErr != nil {
			return p.buildQueryErrorResponse(ghHost, tokenFP, key, cErr), nil
		} else if handled {
			return resp, nil
		}
	}

	// 全局远端限流冷却守卫：处于活跃限流冷却期内时，对纯远端切片（非本地 Git 优先的 commit:/compare:）
	// 直接返回受控冷却响应，避免非条件查询持续撞墙加剧 Secondary Rate Limit。
	if !strings.HasPrefix(key, "commit:") && !strings.HasPrefix(key, "compare:") {
		if cd, active := p.lookupActiveRateLimitCooldown(ghHost, tokenFP, time.Now()); active {
			waitMs := computePositiveJitteredWaitMs(cd.Until, time.Now(), key)
			return buildPollErrorQueryResponse(
				t(loc, "client.err_rate_limit", nil),
				&slicePollMeta{
					NextIntervalMs: waitMs,
					Reason:         firstNonEmpty(cd.Reason, "rate_limited"),
				},
			), nil
		}
	}

	baseCtx := ctx
	if conditionalReq {
		// issue:*:discussion 刚完成探针未 304 回落时，最新 /issues/{n} 与 /timeline 200 OK 已落入 httpCache，
		// 跳过二次 conditional 穿透以避免同一次更新双倍扣配额；其余条件切片仍穿透软缓存走 If-None-Match 304。
		if !(strings.HasPrefix(key, "issue:") && strings.HasSuffix(key, ":discussion") && knownETag != "") {
			baseCtx = withConditionalRevalidate(baseCtx)
		}
	}
	queryCtx, tracker := withHTTPProbeTracker(baseCtx)
	var snapHint *cachedSliceSnapshot

	switch {
	case strings.HasPrefix(key, "repo:"):
		sub := strings.TrimPrefix(key, "repo:")
		if strings.HasSuffix(sub, ":metadata_options") {
			staleMs = commitSliceStaleMs
			payload, err = p.queryRepoMetadataOptionsSlice(queryCtx, host, loc, strings.TrimSuffix(sub, ":metadata_options"), repoHint)
		} else {
			payload, err = p.queryRepoListSlice(queryCtx, host, loc, sub, repoHint, sessionID, searchQuery)
		}
	case strings.HasPrefix(key, "pr:"):
		payload, snapHint, err = p.queryPRSlice(queryCtx, host, loc, strings.TrimPrefix(key, "pr:"), repoHint, req.GetParamsJson(), lazyTimeline)
	case strings.HasPrefix(key, "issue:"):
		payload, snapHint, err = p.queryIssueSlice(queryCtx, host, loc, strings.TrimPrefix(key, "issue:"), repoHint, req.GetParamsJson(), lazyTimeline)
	case strings.HasPrefix(key, "stack:"):
		payload, err = p.queryStackSlice(queryCtx, host, loc, strings.TrimPrefix(key, "stack:"), repoHint)
	case strings.HasPrefix(key, "run:"):
		payload, snapHint, err = p.queryRunSlice(queryCtx, host, loc, strings.TrimPrefix(key, "run:"), repoHint)
	case strings.HasPrefix(key, "commit:"):
		staleMs = commitSliceStaleMs
		payload, err = p.queryCommitSlice(queryCtx, host, loc, strings.TrimPrefix(key, "commit:"), repoHint)
	case strings.HasPrefix(key, "compare:"):
		payload, err = p.queryCompareSlice(queryCtx, host, loc, strings.TrimPrefix(key, "compare:"))
	case key == "ref:lookup":
		payload, err = p.queryRefLookup(queryCtx, host, loc, req.GetParamsJson())
	default:
		return &pluginv1.QueryDataResponse{
			ErrorMessage: t(loc, "changes.err_invalid_data_key", map[string]string{"key": key}),
		}, nil
	}

	if err != nil {
		return p.buildQueryErrorResponse(ghHost, tokenFP, key, err), nil
	}
	skipCache := false
	if uc, ok := payload.(uncacheableSlicePayload); ok {
		payload = uc.payload
		skipCache = true
	}

	now := time.Now()
	var cooldownPtr *rateLimitCooldown
	if cd, active := p.lookupActiveRateLimitCooldown(ghHost, tokenFP, now); active {
		cdCopy := cd
		cooldownPtr = &cdCopy
	}
	var pollMeta slicePollMeta
	hasPollMeta := false
	if pm, ok := computeSlicePollMetaForPayload(key, payload, hasTok, tracker.maxPollIntervalSec(), cooldownPtr, now); ok {
		pollMeta = pm
		hasPollMeta = true
		if m, isMap := payload.(map[string]any); isMap {
			m["_pollMeta"] = pm
		}
	}

	etag, rawJSON, mErr := computeBusinessSliceETag(payload)
	if mErr != nil {
		return &pluginv1.QueryDataResponse{ErrorMessage: mErr.Error()}, nil
	}
	if skipCache {
		return &pluginv1.QueryDataResponse{
			NotModified:  false,
			Etag:         "",
			PayloadJson:  string(rawJSON),
			StaleAfterMs: 0,
		}, nil
	}

	if hasPollMeta {
		if (strings.Contains(key, ":check_log:") || strings.Contains(key, ":job_log:")) && !pollMeta.Stopped && pollMeta.NextIntervalMs > 0 {
			staleMs = pollMeta.NextIntervalMs
		}
		snapKey := p.sliceSnapshotKey(tokenFP, key, repoHint, lazyTimeline)
		nextSnap := cachedSliceSnapshot{
			SliceETag: etag,
			PollMeta:  pollMeta,
		}
		if snapHint != nil {
			nextSnap.HasSnapshotBaseline = snapHint.HasSnapshotBaseline
			nextSnap.LastFullGraphQLAt = snapHint.LastFullGraphQLAt
			nextSnap.HeadSHA = snapHint.HeadSHA
			nextSnap.PRState = snapHint.PRState
			nextSnap.PRTitle = snapHint.PRTitle
			nextSnap.PRUpdatedAt = snapHint.PRUpdatedAt
			nextSnap.PRCommentCount = snapHint.PRCommentCount
			nextSnap.PRLastCommentID = snapHint.PRLastCommentID
			nextSnap.PRReviewCount = snapHint.PRReviewCount
			nextSnap.PRLastReviewID = snapHint.PRLastReviewID
			nextSnap.PRLastReviewState = snapHint.PRLastReviewState
			nextSnap.PRMergeable = snapHint.PRMergeable
			nextSnap.PRMergeStateStatus = snapHint.PRMergeStateStatus
			nextSnap.IssueTimelineDegraded = snapHint.IssueTimelineDegraded
			nextSnap.LazyTimeline = snapHint.LazyTimeline
		}
		if deps, complete := tracker.depsMap(); complete && nextSnap.LastFullGraphQLAt.IsZero() {
			nextSnap.Deps = deps
			nextSnap.HasCompleteDeps = true
		}
		p.putSliceSnapshot(snapKey, nextSnap)
	}

	if knownETag != "" && knownETag == etag {
		return &pluginv1.QueryDataResponse{
			NotModified:  true,
			Etag:         etag,
			StaleAfterMs: staleMs,
		}, nil
	}
	return &pluginv1.QueryDataResponse{
		NotModified:  false,
		Etag:         etag,
		PayloadJson:  string(rawJSON),
		StaleAfterMs: staleMs,
	}, nil
}

type uncacheableSlicePayload struct {
	payload any
}

func computeSliceETag(payload []byte) string {
	sum := sha256.Sum256(payload)
	return "sha256:" + hex.EncodeToString(sum[:16])
}

func (p *Plugin) queryPRSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest, repoHint, paramsJSON string, lazyTimeline bool) (any, *cachedSliceSnapshot, error) {
	var targetPart, subKind, filePath string
	if idx := strings.Index(rest, ":diff:"); idx > 0 {
		targetPart = rest[:idx]
		subKind = "diff"
		filePath = strings.TrimSpace(rest[idx+len(":diff:"):])
	} else if idx := strings.Index(rest, ":check_log:"); idx > 0 {
		targetPart = rest[:idx]
		subKind = "check_log"
		filePath = strings.TrimSpace(rest[idx+len(":check_log:"):])
	} else if idx := strings.LastIndexByte(rest, ':'); idx > 0 {
		targetPart = rest[:idx]
		subKind = rest[idx+1:]
	}
	if repoHint != "" && !strings.Contains(targetPart, "#") {
		targetPart = repoHint + "#" + targetPart
	}
	target, num, err := p.parseRepoAndNumberSpec(ctx, host, loc, targetPart)
	if err != nil {
		return nil, nil, err
	}

	switch subKind {
	case "files":
		var (
			files          []ghPRFile
			truncated      bool
			fErr           error
			reviewComments []ghReviewComment
			rcErr          error
			pr             *ghPullRequest
			prErr          error
			wg             sync.WaitGroup
		)
		wg.Add(3)
		go func() {
			defer wg.Done()
			files, truncated, fErr = p.fetchPullRequestFiles(ctx, host, target.Owner, target.Repo, num, maxPRFilesCount)
		}()
		go func() {
			defer wg.Done()
			reviewComments, rcErr = p.fetchPullRequestReviewComments(ctx, host, target.Owner, target.Repo, num)
		}()
		go func() {
			defer wg.Done()
			if probeTrackerFromContext(ctx) == nil {
				if cachedPR := p.lookupCachedBundlePR(ctx, host, target.Owner, target.Repo, num); cachedPR != nil {
					pr = cachedPR
					return
				}
			}
			pr, prErr = p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
		}()
		wg.Wait()
		if fErr != nil {
			return nil, nil, fErr
		}
		if rcErr != nil {
			return nil, nil, rcErr
		}
		if prErr != nil {
			return nil, nil, prErr
		}
		byFile := groupReviewCommentsByFile(reviewComments)
		items := make([]sliceFileChangeItem, 0, len(files))
		for _, f := range files {
			items = append(items, buildPRFileSliceItem(target.Slug(), num, f, byFile[f.Filename]))
		}
		avatarURLs := make([]string, 0, len(reviewComments))
		for _, rc := range reviewComments {
			if rc.User.AvatarURL != "" {
				avatarURLs = append(avatarURLs, rc.User.AvatarURL)
			}
		}
		res := map[string]any{
			"repo":        target.Slug(),
			"number":      num,
			"state":       prDisplayState(pr),
			"headSha":     strings.TrimSpace(pr.Head.SHA),
			"viewerLogin": p.resolveAuthenticatedLogin(ctx, host),
			"bodyAuthor":  strings.TrimSpace(pr.User.Login),
			"truncated":   truncated,
			"files":       items,
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, &cachedSliceSnapshot{HeadSHA: strings.TrimSpace(pr.Head.SHA), PRState: prDisplayState(pr)}, nil

	case "diff":
		if filePath == "" {
			return nil, nil, errors.New(t(loc, "changes.err_missing_file_path", nil))
		}
		diffRes, dErr := p.buildSinglePRFileDiffPayload(ctx, host, target, num, filePath)
		return diffRes, nil, dErr

	case "commits":
		commits, cErr := p.fetchPullRequestCommits(ctx, host, target.Owner, target.Repo, num, 250)
		if cErr != nil {
			return nil, nil, cErr
		}
		pr := p.lookupCachedBundlePR(ctx, host, target.Owner, target.Repo, num)
		if pr == nil {
			if fetchedPR, pErr := p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num); pErr == nil {
				pr = fetchedPR
			}
		}
		headSHA := ""
		headRef := ""
		baseSHA := ""
		baseRef := ""
		if pr != nil {
			headSHA = strings.TrimSpace(pr.Head.SHA)
			headRef = strings.TrimSpace(pr.Head.Ref)
			baseSHA = strings.TrimSpace(pr.Base.SHA)
			baseRef = strings.TrimSpace(pr.Base.Ref)
		}
		items := make([]unifiedCommitItem, 0, len(commits))
		avatarURLs := make([]string, 0, len(commits))
		for _, c := range commits {
			item := convertRemoteCommitToUnified(c)
			if headSHA != "" && strings.EqualFold(item.Hash, headSHA) {
				item.IsHead = true
				if headRef != "" && !containsStringFold(item.Refs, headRef) {
					item.Refs = append(item.Refs, headRef)
				}
			}
			if baseSHA != "" && strings.EqualFold(item.Hash, baseSHA) && baseRef != "" && !containsStringFold(item.Refs, baseRef) {
				item.Refs = append(item.Refs, baseRef)
			}
			items = append(items, item)
			if c.Author.AvatarURL != "" {
				avatarURLs = append(avatarURLs, c.Author.AvatarURL)
			}
		}
		// GitHub REST `/pulls/{n}/commits` 默认按从旧到新返回，统一按子提交优先于父提交的拓扑最新序重排，
		// 与原生 Git 历史泳道布局算法契约保持一致。
		items = orderUnifiedCommitsTopoNewestFirst(items)
		res := map[string]any{
			"repo":    target.Slug(),
			"number":  num,
			"commits": items,
		}
		var snap *cachedSliceSnapshot
		if pr != nil {
			res["state"] = prDisplayState(pr)
			if headRef != "" {
				res["headRef"] = headRef
			}
			if baseRef != "" {
				res["baseRef"] = baseRef
			}
			if headSHA != "" {
				res["headSha"] = headSHA
			}
			snap = &cachedSliceSnapshot{HeadSHA: headSHA, PRState: prDisplayState(pr)}
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, snap, nil

	case "overview":
		// 超轻快主体首屏切片：优先 0ms 复用热 bundleCache，冷态仅发单次轻量 GET /pulls/{n}（不拉取时间线与评论分页）。
		pr := p.lookupCachedBundlePR(ctx, host, target.Owner, target.Repo, num)
		if pr == nil {
			var pErr error
			pr, pErr = p.fetchPullRequest(ctx, host, target.Owner, target.Repo, num)
			if pErr != nil {
				return nil, nil, pErr
			}
		}
		bodyMD := strings.TrimSpace(pr.Body)
		if bodyMD == "" {
			bodyMD = t(loc, "view.pr_body_empty", nil)
		}
		branchFlow := ""
		if pr.Head.Ref != "" && pr.Base.Ref != "" {
			branchFlow = fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref)
		}
		avatarURLs := make([]string, 0, 1+len(pr.Assignees))
		if pr.User.AvatarURL != "" {
			avatarURLs = append(avatarURLs, pr.User.AvatarURL)
		}
		for _, a := range pr.Assignees {
			if a.AvatarURL != "" {
				avatarURLs = append(avatarURLs, a.AvatarURL)
			}
		}
		_, viewerHasToken := p.readToken(ctx, host)
		res := map[string]any{
			"entityKind":          "pr",
			"overviewOnly":        true,
			"repo":                target.Slug(),
			"number":              pr.Number,
			"viewerLogin":         p.resolveAuthenticatedLogin(ctx, host),
			"viewerAuthenticated": viewerHasToken,
			"url":                 firstNonEmpty(pr.HTMLURL, fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), target.Slug(), pr.Number)),
			"state":               prDisplayState(pr),
			"stateLabel":          prLocalizedStateLabel(loc, pr),
			"branchFlow":          branchFlow,
			"additions":           pr.Additions,
			"deletions":           pr.Deletions,
			"commentsCount":       pr.Comments,
			"title":               pr.Title,
			"bodyTitle":           pr.Title,
			"bodyAuthor":          pr.User.Login,
			"bodyAuthorAvatar":    pr.User.AvatarURL,
			"bodyAuthorRole":      normalizeAuthorAssociation(pr.AuthorAssociation),
			"bodyCreatedAt":       canonicalISO8601(firstNonEmpty(pr.CreatedAt, pr.UpdatedAt)),
			"bodyUpdatedAt":       canonicalISO8601(pr.UpdatedAt),
			"bodyMarkdown":        bodyMD,
			"bodyRaw":             pr.Body,
			"labels":              buildLabelSliceItems(pr.Labels),
			"assignees":           buildUserSliceItems(pr.Assignees),
			"milestone":           buildMilestoneSliceItem(pr.Milestone),
		}
		overviewMergeable := ""
		if pr.Mergeable != nil {
			if *pr.Mergeable {
				overviewMergeable = "MERGEABLE"
			} else {
				overviewMergeable = "CONFLICTING"
			}
		}
		res["lifecycle"] = &ghPRLifecycleInfo{
			NodeID:           strings.TrimSpace(pr.NodeID),
			IsDraft:          pr.Draft,
			Mergeable:        overviewMergeable,
			MergeStateStatus: strings.ToUpper(strings.TrimSpace(pr.MergeableState)),
			HeadRef:          strings.TrimSpace(pr.Head.Ref),
			BaseRef:          strings.TrimSpace(pr.Base.Ref),
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil, nil

	case "timeline":
		// PR 时间线异步续页切片：按 GraphQL `cursor` 或 REST `page` 拉取下一页动态，并挂接已缓存审阅行批注。
		cursor := extractStringField(paramsJSON, "cursor")
		pageNum := extractIntField(paramsJSON, "page")
		var cachedReviewComments []ghReviewComment
		var cachedReviews []ghPullRequestReview
		if cachedBundle := p.lookupCachedBundle(ctx, host, target.Owner, target.Repo, num); cachedBundle != nil {
			cachedReviewComments = cachedBundle.ReviewComments
			cachedReviews = cachedBundle.Reviews
		}
		ghHost := p.resolveGitHubHost(ctx, host)
		if cursor != "" {
			gql, gErr := p.newGraphQLClient(ctx, host)
			if gErr != nil {
				return nil, nil, gErr
			}
			moreNodes, moreHasNext, moreCursor, pErr := p.fetchPRTimelinePageGraphQL(ctx, gql, target.Owner, target.Repo, num, cursor)
			if pErr != nil {
				return nil, nil, pErr
			}
			for _, tn := range moreNodes {
				p.indexBodyHTML(tn.Body, tn.BodyHTML)
			}
			rawItems := parseGraphQLTimelineItems(moreNodes, ghHost, target.Owner, target.Repo, loc)
			if len(cachedReviewComments) > 0 {
				rawItems = attachReviewInlineComments(rawItems, cachedReviewComments)
			}
			if len(cachedReviews) > 0 {
				backfillReviewDismissals(rawItems, cachedReviews)
			}
			entries := compactTimelineEntries(rawItems)
			nextCur := strings.TrimSpace(moreCursor)
			res := map[string]any{
				"repo":     target.Slug(),
				"number":   num,
				"timeline": entries,
				"timelineMeta": sliceTimelineMeta{
					ShownCount: len(moreNodes),
					HasMore:    moreHasNext && nextCur != "",
					NextCursor: nextCur,
					Source:     "graphql",
				},
			}
			if avatarMap := p.buildCachedAvatarMap(collectTimelineAvatarURLs(entries, nil)...); len(avatarMap) > 0 {
				res["avatarMap"] = avatarMap
			}
			return res, nil, nil
		}
		if pageNum < 2 {
			pageNum = 2
		}
		tlRes, tlErr := p.fetchIssueTimelineSinglePage(ctx, host, target.Owner, target.Repo, num, pageNum)
		if tlErr != nil {
			return nil, nil, tlErr
		}
		rawItems := cloneRawTimelineItems(tlRes.Items)
		if len(cachedReviewComments) > 0 {
			rawItems = attachReviewInlineComments(rawItems, cachedReviewComments)
		}
		if len(cachedReviews) > 0 {
			backfillReviewDismissals(rawItems, cachedReviews)
		}
		entries := compactTimelineEntries(rawItems)
		res := map[string]any{
			"repo":     target.Slug(),
			"number":   num,
			"timeline": entries,
			"timelineMeta": sliceTimelineMeta{
				TotalCount: tlRes.TotalCount,
				ShownCount: tlRes.RawShownCount,
				HasMore:    tlRes.HasMore,
				NextPage:   tlRes.NextPage,
				Source:     "rest",
			},
		}
		if avatarMap := p.buildCachedAvatarMap(collectTimelineAvatarURLs(entries, nil)...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil, nil

	case "discussion":
		bundle, bErr := p.fetchPullRequestBundleWithOptions(ctx, host, target.Owner, target.Repo, num, lazyTimeline)
		if bErr != nil {
			return nil, nil, bErr
		}
		if bundle.CommentsErr != nil {
			return nil, nil, bundle.CommentsErr
		}
		pr := bundle.PR
		threadComments := buildThreadCommentSliceItems(bundle.IssueComments)
		rawItems := cloneRawTimelineItems(bundle.Timeline)
		rawItems = attachReviewInlineComments(rawItems, bundle.ReviewComments)
		backfillReviewDismissals(rawItems, bundle.Reviews)
		timelineEntries := compactTimelineEntries(rawItems)
		codeOwnerRules := parseCodeOwnersFile(bundle.CodeOwnersRaw)
		codeOwnerLookup, codeOwnerEntries := matchCodeOwners(codeOwnerRules, bundle.ChangedPaths)
		if len(bundle.RequestedReviewers) > 0 {
			seenCO := make(map[string]bool, len(codeOwnerEntries))
			for _, ent := range codeOwnerEntries {
				seenCO[codeOwnerLookupKey(ent.Login, ent.IsTeam)] = true
			}
			for _, rr := range bundle.RequestedReviewers {
				if !rr.AsCodeOwner || strings.TrimSpace(rr.Login) == "" {
					continue
				}
				k := codeOwnerLookupKey(rr.Login, rr.IsTeam)
				if !seenCO[k] {
					seenCO[k] = true
					codeOwnerEntries = append(codeOwnerEntries, sliceCodeOwnerEntry{
						Login:  rr.Login,
						IsTeam: rr.IsTeam,
					})
				}
			}
		}
		reviewsSummary := buildReviewsSummaryWithCodeOwners(loc, pr, bundle.OpinionatedReviews, bundle.Reviews, bundle.RequestedReviewers, timelineEntries, codeOwnerLookup)

		effectiveDecision := firstNonEmpty(strings.TrimSpace(reviewsSummary.Decision), strings.TrimSpace(pr.ReviewDecision))
		timelineSource := "rest"
		if bundle.ViaGraphQL {
			timelineSource = "graphql"
		}
		shownCount := bundle.TimelineRawShownCount
		if shownCount == 0 && len(rawItems) > 0 {
			shownCount = len(rawItems)
		}
		totalCount := bundle.TimelineTotalCount
		if totalCount < shownCount {
			totalCount = shownCount
		}
		timelineMeta := sliceTimelineMeta{
			TotalCount: totalCount,
			ShownCount: shownCount,
			Truncated:  bundle.TimelineTruncated,
			Degraded:   bundle.TimelineDegraded,
			HasMore:    bundle.TimelineHasMore,
			NextCursor: bundle.TimelineNextCursor,
			NextPage:   bundle.TimelineNextPage,
			Source:     timelineSource,
		}

		bodyMD := strings.TrimSpace(pr.Body)
		if bodyMD == "" {
			bodyMD = t(loc, "view.pr_body_empty", nil)
		}
		branchFlow := ""
		if pr.Head.Ref != "" && pr.Base.Ref != "" {
			branchFlow = fmt.Sprintf("%s → %s", pr.Head.Ref, pr.Base.Ref)
		}
		avatarURLs := make([]string, 0, 1+len(pr.Assignees)+len(bundle.IssueComments)+len(timelineEntries))
		if pr.User.AvatarURL != "" {
			avatarURLs = append(avatarURLs, pr.User.AvatarURL)
		}
		for _, a := range pr.Assignees {
			if a.AvatarURL != "" {
				avatarURLs = append(avatarURLs, a.AvatarURL)
			}
		}
		var lastCommentID int64
		for _, c := range bundle.IssueComments {
			if c.ID > 0 {
				lastCommentID = c.ID
			}
			if c.User.AvatarURL != "" {
				avatarURLs = append(avatarURLs, c.User.AvatarURL)
			}
		}
		avatarURLs = append(avatarURLs, collectTimelineAvatarURLs(timelineEntries, &reviewsSummary)...)

		_, viewerHasToken := p.readToken(ctx, host)
		res := map[string]any{
			"entityKind":          "pr",
			"repo":                target.Slug(),
			"number":              pr.Number,
			"viewerLogin":         p.resolveAuthenticatedLogin(ctx, host),
			"viewerAuthenticated": viewerHasToken,
			"url":                 firstNonEmpty(pr.HTMLURL, fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), target.Slug(), pr.Number)),
			"state":               prDisplayState(pr),
			"stateLabel":          prLocalizedStateLabel(loc, pr),
			"reviewDecision":      effectiveDecision,
			"reviewDecisionLabel": formatReviewDecision(loc, effectiveDecision),
			"branchFlow":          branchFlow,
			"additions":           pr.Additions,
			"deletions":           pr.Deletions,
			"title":               pr.Title,
			"bodyTitle":           pr.Title,
			"bodyAuthor":          pr.User.Login,
			"bodyAuthorAvatar":    pr.User.AvatarURL,
			"bodyAuthorRole":      normalizeAuthorAssociation(pr.AuthorAssociation),
			"bodyCreatedAt":       canonicalISO8601(firstNonEmpty(pr.CreatedAt, pr.UpdatedAt)),
			"bodyUpdatedAt":       canonicalISO8601(pr.UpdatedAt),
			"bodyMarkdown":        bodyMD,
			"bodyRaw":             pr.Body,
			"labels":              buildLabelSliceItems(pr.Labels),
			"assignees":           buildUserSliceItems(pr.Assignees),
			"milestone":           buildMilestoneSliceItem(pr.Milestone),
			"comments":            threadComments,
			"timeline":            timelineEntries,
			"reviewsSummary":      reviewsSummary,
			"timelineMeta":        timelineMeta,
		}
		if pr.User.Status != nil && (pr.User.Status.IndicatesLimitedAvailability || strings.TrimSpace(pr.User.Status.Message) != "" || strings.TrimSpace(pr.User.Status.Emoji) != "") {
			res["bodyAuthorStatus"] = pr.User.Status
		}
		if len(codeOwnerEntries) > 0 {
			res["codeOwners"] = codeOwnerEntries
		}
		if len(bundle.Projects) > 0 {
			res["projects"] = bundle.Projects
		}
		if len(bundle.LinkedIssues) > 0 {
			res["linkedIssues"] = bundle.LinkedIssues
		}
		if len(bundle.Deployments) > 0 {
			res["deployments"] = bundle.Deployments
		}
		if bundle.Lifecycle != nil {
			res["lifecycle"] = bundle.Lifecycle
		}
		if len(bundle.Checks) > 0 {
			res["checksSummary"] = buildChecksSummarySliceItems(bundle.Checks)
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		commentCount := len(bundle.IssueComments)
		if pr.Comments > commentCount {
			commentCount = pr.Comments
		}
		prMergeable := ""
		prMergeState := ""
		if bundle.Lifecycle != nil {
			prMergeable = strings.ToUpper(strings.TrimSpace(bundle.Lifecycle.Mergeable))
			prMergeState = strings.ToUpper(strings.TrimSpace(bundle.Lifecycle.MergeStateStatus))
		}
		hint := &cachedSliceSnapshot{
			HasSnapshotBaseline:   true,
			HeadSHA:               strings.TrimSpace(pr.Head.SHA),
			PRState:               prDisplayState(pr),
			PRTitle:               strings.TrimSpace(pr.Title),
			PRUpdatedAt:           strings.TrimSpace(pr.UpdatedAt),
			PRCommentCount:        commentCount,
			PRLastCommentID:       lastCommentID,
			PRReviewCount:         bundle.RawReviewTotalCount,
			PRLastReviewID:        bundle.RawLastReviewID,
			PRLastReviewState:     bundle.RawLastReviewState,
			PRMergeable:           prMergeable,
			PRMergeStateStatus:    prMergeState,
			IssueTimelineDegraded: bundle.TimelineDegraded,
			LazyTimeline:          lazyTimeline && bundle.TimelineHasMore,
		}
		if bundle.ViaGraphQL {
			hint.LastFullGraphQLAt = time.Now()
		}
		return res, hint, nil

	case "checks":
		return p.queryPRChecksRichSlice(ctx, host, loc, target, num)

	case "check_log":
		return p.queryPRCheckLogSlice(ctx, host, loc, target, num, filePath)

	default:
		return nil, nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "pr:" + rest}))
	}
}

func (p *Plugin) queryRepoListSlice(ctx context.Context, host *pluginsdk.HostClient, loc, subKind, repoHint, sessionID, rawQuery string) (any, error) {
	ownerHint, repoNameHint, _ := splitRepoSlug(repoHint)
	target, err := p.resolveTargetRepo(ctx, host, ownerHint, repoNameHint, "")
	if err != nil {
		return nil, err
	}
	switch strings.TrimSpace(subKind) {
	case "prs":
		return p.queryRepoPRsWithSearch(ctx, host, loc, target, sessionID, rawQuery)

	case "issues":
		return p.queryRepoIssuesWithSearch(ctx, host, loc, target, sessionID, rawQuery)

	case "stacks":
		return p.queryRepoStacksWithSearch(ctx, host, loc, target, sessionID, rawQuery)

	case "actions":
		return p.queryRepoActionsWithSearch(ctx, host, loc, target, sessionID, rawQuery)

	case "commits":
		return p.queryRepoCommitsWithSearch(ctx, host, loc, target, sessionID, rawQuery)

	default:
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "repo:" + subKind}))
	}
}

func (p *Plugin) queryIssueSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest, repoHint, paramsJSON string, lazyTimeline bool) (any, *cachedSliceSnapshot, error) {
	idx := strings.LastIndexByte(rest, ':')
	if idx <= 0 {
		return nil, nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "issue:" + rest}))
	}
	targetPart := rest[:idx]
	subKind := rest[idx+1:]
	if repoHint != "" && !strings.Contains(targetPart, "#") {
		targetPart = repoHint + "#" + targetPart
	}
	target, num, err := p.parseRepoAndNumberSpec(ctx, host, loc, targetPart)
	if err != nil {
		return nil, nil, err
	}

	if subKind == "overview" {
		// 超轻快 Issue 主体首屏切片：仅发单次轻量 GET /issues/{n}（不等待 1~10 页 timeline 拉取），
		// 结果自动进入 httpCache 供紧随其后的 discussion 切片 0ms 复用，零额外 API 配额消耗。
		issue, iErr := p.fetchIssue(ctx, host, target.Owner, target.Repo, num)
		if iErr != nil {
			return nil, nil, iErr
		}
		isPR := issue.PullRequest != nil
		isClosed := strings.EqualFold(issue.State, "closed")
		stateKey := "open"
		stateLabel := t(loc, "view.state_open", nil)
		if isClosed {
			stateKey = "closed"
			stateLabel = t(loc, "view.state_closed", nil)
		}
		bodyMD := strings.TrimSpace(issue.Body)
		if bodyMD == "" {
			if isPR {
				bodyMD = t(loc, "view.pr_body_empty", nil)
			} else {
				bodyMD = t(loc, "view.issue_body_empty", nil)
			}
		}
		avatarURLs := make([]string, 0, 1+len(issue.Assignees))
		if issue.User.AvatarURL != "" {
			avatarURLs = append(avatarURLs, issue.User.AvatarURL)
		}
		for _, a := range issue.Assignees {
			if a.AvatarURL != "" {
				avatarURLs = append(avatarURLs, a.AvatarURL)
			}
		}
		_, viewerHasToken := p.readToken(ctx, host)
		entityKind := "issue"
		webURL := firstNonEmpty(issue.HTMLURL, fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), target.Slug(), issue.Number))
		if isPR {
			entityKind = "pr"
			webURL = firstNonEmpty(issue.HTMLURL, fmt.Sprintf("https://%s/%s/pull/%d", target.WebHost(), target.Slug(), issue.Number))
		}
		res := map[string]any{
			"entityKind":          entityKind,
			"overviewOnly":        true,
			"repo":                target.Slug(),
			"number":              issue.Number,
			"viewerLogin":         p.resolveAuthenticatedLogin(ctx, host),
			"viewerAuthenticated": viewerHasToken,
			"url":                 webURL,
			"state":               stateKey,
			"stateLabel":          stateLabel,
			"stateReason":         strings.TrimSpace(issue.StateReason),
			"commentsCount":       issue.Comments,
			"title":               issue.Title,
			"bodyTitle":           issue.Title,
			"bodyAuthor":          issue.User.Login,
			"bodyAuthorAvatar":    issue.User.AvatarURL,
			"bodyAuthorRole":      normalizeAuthorAssociation(issue.AuthorAssociation),
			"bodyCreatedAt":       canonicalISO8601(firstNonEmpty(issue.CreatedAt, issue.UpdatedAt)),
			"bodyUpdatedAt":       canonicalISO8601(issue.UpdatedAt),
			"bodyMarkdown":        bodyMD,
			"bodyRaw":             issue.Body,
			"labels":              buildLabelSliceItems(issue.Labels),
			"assignees":           buildUserSliceItems(issue.Assignees),
			"milestone":           buildMilestoneSliceItem(issue.Milestone),
		}
		if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil, nil
	}

	if subKind == "timeline" {
		pageNum := extractIntField(paramsJSON, "page")
		if pageNum < 2 {
			pageNum = 2
		}
		tlRes, tlErr := p.fetchIssueTimelineSinglePage(ctx, host, target.Owner, target.Repo, num, pageNum)
		if tlErr != nil {
			return nil, nil, tlErr
		}
		entries := compactTimelineEntries(cloneRawTimelineItems(tlRes.Items))
		res := map[string]any{
			"repo":     target.Slug(),
			"number":   num,
			"timeline": entries,
			"timelineMeta": sliceTimelineMeta{
				TotalCount: tlRes.TotalCount,
				ShownCount: tlRes.RawShownCount,
				HasMore:    tlRes.HasMore,
				NextPage:   tlRes.NextPage,
				Source:     "rest",
			},
		}
		if avatarMap := p.buildCachedAvatarMap(collectTimelineAvatarURLs(entries, nil)...); len(avatarMap) > 0 {
			res["avatarMap"] = avatarMap
		}
		return res, nil, nil
	}

	if subKind != "discussion" {
		return nil, nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "issue:" + rest}))
	}
	_, viewerHasToken := p.readToken(ctx, host)
	var (
		issue    *ghIssue
		iErr     error
		tlRes    *ghTimelineResult
		comments []ghIssueComment
		cErr     error
		degraded bool
		repoMeta *ghRepoMeta
		wg       sync.WaitGroup
	)
	wg.Add(2)
	if viewerHasToken {
		wg.Add(1)
		go func() {
			defer wg.Done()
			repoMeta = p.fetchRepositoryMetaBestEffort(withoutHTTPProbeTracker(ctx), host, target.Owner, target.Repo)
		}()
	}
	go func() {
		defer wg.Done()
		issue, iErr = p.fetchIssue(ctx, host, target.Owner, target.Repo, num)
	}()
	go func() {
		defer wg.Done()
		tlCtx, tlTracker := withHTTPProbeTracker(ctx)
		var (
			res   *ghTimelineResult
			tlErr error
		)
		if lazyTimeline {
			res, tlErr = p.fetchIssueTimelineFirstPage(tlCtx, host, target.Owner, target.Repo, num)
		} else {
			res, tlErr = p.fetchIssueTimeline(tlCtx, host, target.Owner, target.Repo, num)
		}
		if tlErr == nil {
			probeTrackerFromContext(ctx).mergeFrom(tlTracker)
			tlRes = res
			return
		}
		p.emitDiagnosticLog(ctx, host, pluginv1.PluginLogLevel_PLUGIN_LOG_LEVEL_WARN,
			"issue timeline degraded to comments: "+tlErr.Error(), nil)
		degraded = true
		comments, cErr = p.fetchIssueComments(ctx, host, target.Owner, target.Repo, num, 50)
	}()
	wg.Wait()
	if iErr != nil {
		return nil, nil, iErr
	}
	// GitHub 中 PR 与 Issue 共用编号：若 `/issues/{n}` 实际指向 Pull Request，直接委派至完整 PR 讨论切片
	// （包含审阅与行级批注及真实 entityKind="pr"），避免卡在 Issue 模板中丢失 PR 评审能力。
	if issue != nil && issue.PullRequest != nil {
		return p.queryPRSlice(ctx, host, loc, rest, repoHint, paramsJSON, lazyTimeline)
	}
	if degraded && cErr != nil {
		return nil, nil, cErr
	}

	var (
		issueComments   []ghIssueComment
		timelineEntries []sliceTimelineEntry
		timelineMeta    sliceTimelineMeta
	)
	if !degraded && tlRes != nil {
		issueComments = tlRes.IssueComments
		timelineEntries = compactTimelineEntries(cloneRawTimelineItems(tlRes.Items))
		timelineMeta = sliceTimelineMeta{
			TotalCount: tlRes.TotalCount,
			ShownCount: tlRes.RawShownCount,
			Truncated:  tlRes.Truncated,
			Degraded:   false,
			HasMore:    tlRes.HasMore,
			NextPage:   tlRes.NextPage,
			Source:     "rest",
		}
	} else {
		issueComments = comments
		timelineEntries = compactTimelineEntries(issueCommentsToRawTimeline(comments))
		timelineMeta = sliceTimelineMeta{
			TotalCount: len(comments),
			ShownCount: len(comments),
			Truncated:  false,
			Degraded:   true,
			Source:     "rest",
		}
	}

	isClosed := strings.EqualFold(issue.State, "closed")
	stateKey := "open"
	stateLabel := t(loc, "view.state_open", nil)
	if isClosed {
		stateKey = "closed"
		stateLabel = t(loc, "view.state_closed", nil)
	}
	bodyMD := strings.TrimSpace(issue.Body)
	if bodyMD == "" {
		bodyMD = t(loc, "view.issue_body_empty", nil)
	}
	avatarURLs := make([]string, 0, 1+len(issue.Assignees)+len(issueComments)+len(timelineEntries))
	if issue.User.AvatarURL != "" {
		avatarURLs = append(avatarURLs, issue.User.AvatarURL)
	}
	for _, a := range issue.Assignees {
		if a.AvatarURL != "" {
			avatarURLs = append(avatarURLs, a.AvatarURL)
		}
	}
	for _, c := range issueComments {
		if c.User.AvatarURL != "" {
			avatarURLs = append(avatarURLs, c.User.AvatarURL)
		}
	}
	avatarURLs = append(avatarURLs, collectTimelineAvatarURLs(timelineEntries, nil)...)
	viewerLogin := p.resolveAuthenticatedLogin(ctx, host)
	if viewerLogin == "" && viewerHasToken && repoMeta != nil && repoMeta.Permissions != nil {
		perms := repoMeta.Permissions
		if !perms.Admin && !perms.Maintain && !perms.Push && !perms.Triage {
			viewerLogin = p.resolveAuthenticatedLoginForMe(ctx, host)
		}
	}
	res := map[string]any{
		"entityKind":          "issue",
		"repo":                target.Slug(),
		"number":              issue.Number,
		"viewerLogin":         viewerLogin,
		"viewerAuthenticated": viewerHasToken,
		"url":                 firstNonEmpty(issue.HTMLURL, fmt.Sprintf("https://%s/%s/issues/%d", target.WebHost(), target.Slug(), issue.Number)),
		"state":               stateKey,
		"stateLabel":          stateLabel,
		"stateReason":         strings.TrimSpace(issue.StateReason),
		"title":               issue.Title,
		"bodyTitle":           issue.Title,
		"bodyAuthor":          issue.User.Login,
		"bodyAuthorAvatar":    issue.User.AvatarURL,
		"bodyAuthorRole":      normalizeAuthorAssociation(issue.AuthorAssociation),
		"bodyCreatedAt":       canonicalISO8601(firstNonEmpty(issue.CreatedAt, issue.UpdatedAt)),
		"bodyUpdatedAt":       canonicalISO8601(issue.UpdatedAt),
		"bodyMarkdown":        bodyMD,
		"bodyRaw":             issue.Body,
		"labels":              buildLabelSliceItems(issue.Labels),
		"assignees":           buildUserSliceItems(issue.Assignees),
		"milestone":           buildMilestoneSliceItem(issue.Milestone),
		"comments":            buildThreadCommentSliceItems(issueComments),
		"timeline":            timelineEntries,
		"timelineMeta":        timelineMeta,
	}
	if !viewerHasToken {
		res["lifecycle"] = &ghPRLifecycleInfo{
			ViewerCanUpdate: boolPtr(false),
			ViewerCanClose:  boolPtr(false),
			ViewerCanReopen: boolPtr(false),
		}
	} else if repoMeta != nil && repoMeta.Permissions != nil {
		issueLifecycle := &ghPRLifecycleInfo{}
		applyRepoMetaToLifecycle(issueLifecycle, repoMeta, viewerLogin, issue.User.Login, false)
		res["lifecycle"] = issueLifecycle
	}
	if avatarMap := p.buildCachedAvatarMap(avatarURLs...); len(avatarMap) > 0 {
		res["avatarMap"] = avatarMap
	}
	hint := &cachedSliceSnapshot{
		HasSnapshotBaseline:   true,
		IssueTimelineDegraded: degraded,
		LazyTimeline:          lazyTimeline && tlRes != nil && tlRes.HasMore,
	}
	return res, hint, nil
}

func normalizeAuthorAssociation(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "OWNER", "MEMBER", "COLLABORATOR", "CONTRIBUTOR", "AUTHOR":
		return strings.ToUpper(strings.TrimSpace(raw))
	default:
		return ""
	}
}

type sliceCheckSummaryItem struct {
	ID         string `json:"id,omitempty"`
	Name       string `json:"name"`
	Bucket     string `json:"bucket"` // "fail" | "waiting" | "pending" | "skipped" | "pass"
	Status     string `json:"status,omitempty"`
	Conclusion string `json:"conclusion,omitempty"`
	AppName    string `json:"appName,omitempty"`
	Duration   string `json:"duration,omitempty"`
	URL        string `json:"url,omitempty"`
}

func classifyCheckRunSummaryBucket(c ghCheckRun) string {
	st := strings.ToLower(strings.TrimSpace(c.Status))
	concl := strings.ToLower(strings.TrimSpace(c.Conclusion))
	if st == "waiting" || concl == "action_required" {
		return "waiting"
	}
	if st != "" && st != "completed" {
		return "pending"
	}
	switch concl {
	case "failure", "timed_out", "cancelled", "error", "startup_failure", "stale":
		return "fail"
	case "pending", "expected":
		return "pending"
	case "skipped", "neutral":
		return "skipped"
	default:
		return "pass"
	}
}

func formatCompactCheckDuration(startedAt, completedAt string) string {
	tStart, okStart := parseRFC3339Time(startedAt)
	tEnd, okEnd := parseRFC3339Time(completedAt)
	if !okStart || !okEnd || !tEnd.After(tStart) {
		return ""
	}
	sec := int(tEnd.Sub(tStart).Seconds())
	if sec < 1 {
		return "<1s"
	}
	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	}
	mins := sec / 60
	rem := sec % 60
	if mins < 60 {
		if rem == 0 {
			return fmt.Sprintf("%dm", mins)
		}
		return fmt.Sprintf("%dm %ds", mins, rem)
	}
	return fmt.Sprintf("%dh %dm", mins/60, mins%60)
}

func buildChecksSummarySliceItems(checks []ghCheckRun) []sliceCheckSummaryItem {
	const maxSummaryChecks = 80
	out := make([]sliceCheckSummaryItem, 0, min(len(checks), maxSummaryChecks))
	for _, c := range checks {
		name := strings.TrimSpace(c.Name)
		if name == "" {
			continue
		}
		appName := ""
		if c.App != nil {
			appName = strings.TrimSpace(c.App.Name)
		}
		idStr := ""
		if c.ID > 0 {
			idStr = strconv.FormatInt(c.ID, 10)
		}
		out = append(out, sliceCheckSummaryItem{
			ID:         idStr,
			Name:       name,
			Bucket:     classifyCheckRunSummaryBucket(c),
			Status:     strings.ToLower(strings.TrimSpace(c.Status)),
			Conclusion: strings.ToLower(strings.TrimSpace(c.Conclusion)),
			AppName:    appName,
			Duration:   formatCompactCheckDuration(c.StartedAt, c.CompletedAt),
			URL:        safeWebHTTPURL(firstNonEmpty(strings.TrimSpace(c.HTMLURL), strings.TrimSpace(c.DetailsURL))),
		})
	}
	bucketRank := func(b string) int {
		switch b {
		case "fail":
			return 0
		case "waiting":
			return 1
		case "pending":
			return 2
		case "skipped":
			return 3
		default:
			return 4
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		return bucketRank(out[i].Bucket) < bucketRank(out[j].Bucket)
	})
	if len(out) > maxSummaryChecks {
		out = out[:maxSummaryChecks]
	}
	return out
}

func buildLabelSliceItems(labels []ghLabel) []map[string]string {
	out := make([]map[string]string, 0, len(labels))
	for _, lb := range labels {
		name := strings.TrimSpace(lb.Name)
		if name == "" {
			continue
		}
		item := map[string]string{"name": name}
		if c := strings.TrimPrefix(strings.TrimSpace(lb.Color), "#"); len(c) == 6 {
			item["color"] = c
		}
		if d := strings.TrimSpace(lb.Description); d != "" {
			item["description"] = d
		}
		out = append(out, item)
	}
	return out
}

func buildUserSliceItems(users []ghUser) []map[string]any {
	out := make([]map[string]any, 0, len(users))
	for _, u := range users {
		login := strings.TrimSpace(u.Login)
		if login == "" {
			continue
		}
		item := map[string]any{"login": login}
		if u.AvatarURL != "" {
			item["avatarUrl"] = u.AvatarURL
		}
		if name := strings.TrimSpace(u.Name); name != "" {
			item["name"] = name
		}
		if u.Status != nil {
			if u.Status.IndicatesLimitedAvailability {
				item["statusBusy"] = true
			}
			if emoji := strings.TrimSpace(u.Status.Emoji); emoji != "" {
				item["statusEmoji"] = emoji
			}
			if msg := strings.TrimSpace(u.Status.Message); msg != "" {
				item["statusMessage"] = msg
			}
		}
		out = append(out, item)
	}
	return out
}

func buildMilestoneSliceItem(ms *ghMilestone) map[string]any {
	if ms == nil || strings.TrimSpace(ms.Title) == "" {
		return nil
	}
	out := map[string]any{
		"title":        strings.TrimSpace(ms.Title),
		"state":        strings.TrimSpace(ms.State),
		"openIssues":   ms.OpenIssues,
		"closedIssues": ms.ClosedIssues,
	}
	if ms.Number > 0 {
		out["number"] = ms.Number
	}
	return out
}

func buildThreadCommentSliceItems(comments []ghIssueComment) []map[string]any {
	out := make([]map[string]any, 0, len(comments))
	for _, c := range comments {
		item := map[string]any{
			"id":        strconv.FormatInt(c.ID, 10),
			"author":    c.User.Login,
			"createdAt": canonicalISO8601(c.CreatedAt),
			"body":      c.Body,
			"url":       c.HTMLURL,
		}
		if c.User.AvatarURL != "" {
			item["authorAvatar"] = c.User.AvatarURL
		}
		if role := normalizeAuthorAssociation(c.AuthorAssociation); role != "" {
			item["role"] = role
		}
		out = append(out, item)
	}
	return out
}

func (p *Plugin) buildSinglePRFileDiffPayload(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, num int, filePath string) (map[string]any, error) {
	files, _, err := p.fetchPullRequestFiles(ctx, host, target.Owner, target.Repo, num, maxPRFilesCount)
	if err != nil {
		return nil, err
	}
	var matched *ghPRFile
	for i := range files {
		if files[i].Filename == filePath {
			matched = &files[i]
			break
		}
	}
	if matched == nil {
		return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "client.err_not_found", nil))
	}

	normStatus := normalizeGitFileStatus(matched.Status)
	isBinary := matched.Patch == "" && (matched.Additions == 0 && matched.Deletions == 0 && matched.Changes == 0 && normStatus != "A" && normStatus != "D" && normStatus != "R")
	rawPatch := matched.Patch
	if rawPatch == "" && !isBinary {
		if fullDiff, dErr := p.fetchPullRequestRawDiff(ctx, host, target.Owner, target.Repo, num); dErr == nil && fullDiff != "" {
			rawPatch = extractSingleFileFromUnifiedDiff(fullDiff, filePath)
		}
	}
	unified := ensureUnifiedDiffHeader(matched.PreviousFilename, matched.Filename, normStatus, rawPatch)
	totalBytes := len(unified)
	unified, truncated := clampUnifiedDiffBytes(unified, maxDiffSliceBytes)

	return map[string]any{
		"repo":         target.Slug(),
		"number":       num,
		"path":         matched.Filename,
		"previousPath": matched.PreviousFilename,
		"status":       normStatus,
		"additions":    matched.Additions,
		"deletions":    matched.Deletions,
		"isBinary":     isBinary,
		"unifiedDiff":  unified,
		"patch":        unified,
		"patchBytes":   totalBytes,
		"maxDiffBytes": maxDiffSliceBytes,
		"truncated":    truncated,
	}, nil
}

func (p *Plugin) queryCommitSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest, repoHint string) (any, error) {
	var targetPart, subKind, filePath string
	if idx := strings.Index(rest, ":diff:"); idx > 0 {
		targetPart = rest[:idx]
		subKind = "diff"
		filePath = strings.TrimSpace(rest[idx+len(":diff:"):])
	} else if strings.HasSuffix(rest, ":files") {
		targetPart = strings.TrimSuffix(rest, ":files")
		subKind = "files"
	} else {
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "commit:" + rest}))
	}
	if repoHint != "" && !strings.Contains(targetPart, "@") {
		targetPart = repoHint + "@" + targetPart
	}

	target, sha, err := p.parseRepoAndSHASpec(ctx, host, loc, targetPart)
	if err != nil {
		return nil, err
	}

	switch subKind {
	case "files":
		commitMeta, files, filesTrunc, err := p.resolveCommitChanges(ctx, host, target, sha)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"repo":      target.Slug(),
			"mountId":   target.MountID,
			"sha":       commitMeta.Hash,
			"source":    commitMeta.Source,
			"commit":    commitMeta,
			"truncated": filesTrunc,
			"files":     files,
		}, nil

	case "diff":
		if filePath == "" {
			return nil, errors.New(t(loc, "changes.err_missing_file_path", nil))
		}
		return p.resolveCommitSingleFileDiff(ctx, host, target, sha, filePath)

	default:
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "commit:" + rest}))
	}
}

func (p *Plugin) queryCompareSlice(ctx context.Context, host *pluginsdk.HostClient, loc, rest string) (any, error) {
	if host == nil {
		return nil, errors.New(t(loc, "client.err_host_unavailable", nil))
	}
	dotsIdx := strings.Index(rest, "...")
	if dotsIdx <= 0 {
		return nil, errors.New(t(loc, "changes.err_invalid_data_key", map[string]string{"key": "compare:" + rest}))
	}
	left := rest[:dotsIdx]
	headRef := strings.TrimSpace(rest[dotsIdx+3:])
	if headRef == "" {
		headRef = "HEAD"
	}
	var mountID, baseRef string
	if colonIdx := strings.IndexByte(left, ':'); colonIdx >= 0 {
		mountID = strings.TrimSpace(left[:colonIdx])
		baseRef = strings.TrimSpace(left[colonIdx+1:])
	} else {
		baseRef = strings.TrimSpace(left)
	}
	if baseRef == "" {
		baseRef = "main"
	}
	if mountID == "" {
		if target, rErr := p.resolveTargetRepo(ctx, host, "", "", ""); rErr == nil {
			mountID = target.MountID
		}
	}

	resp, err := host.Git().CompareRefs(ctx, &pluginv1.CompareGitRefsRequest{
		MountId:    mountID,
		BaseRef:    baseRef,
		HeadRef:    headRef,
		MaxCommits: 50,
	})
	if err != nil {
		return nil, errors.New(pluginsdk.ExtractPluginError(err).GetMessage())
	}
	if resp.GetError() != nil {
		return nil, errors.New(resp.GetError().GetMessage())
	}

	commits := make([]unifiedCommitItem, 0, len(resp.GetCommits()))
	for _, c := range resp.GetCommits() {
		commits = append(commits, convertLocalCommitToUnified(c))
	}
	files := make([]sliceFileChangeItem, 0, len(resp.GetFiles()))
	for _, f := range resp.GetFiles() {
		files = append(files, sliceFileChangeItem{
			ID:           f.GetRelativePath(),
			Path:         f.GetRelativePath(),
			PreviousPath: f.GetPreviousPath(),
			Status:       normalizeGitFileStatus(f.GetStatus()),
			Additions:    int(f.GetAdditions()),
			Deletions:    int(f.GetDeletions()),
			IsBinary:     f.GetIsBinary(),
		})
	}
	return map[string]any{
		"mountId":        resp.GetMountId(),
		"baseRef":        resp.GetBaseRef(),
		"headRef":        resp.GetHeadRef(),
		"aheadCount":     resp.GetAheadCount(),
		"behindCount":    resp.GetBehindCount(),
		"filesTruncated": resp.GetFilesTruncated(),
		"commits":        commits,
		"files":          files,
	}, nil
}

const maxRefLookupRepos = 8

type refLookupCandidateItem struct {
	Repo         string         `json:"repo"`
	ShortRepo    string         `json:"shortRepo"`
	MountAlias   string         `json:"mountAlias,omitempty"`
	Kind         string         `json:"kind"`  // "pr" | "issue"
	State        string         `json:"state"` // "open" | "draft" | "merged" | "closed"
	Icon         string         `json:"icon"`
	IconTone     string         `json:"iconTone"`
	CanonicalURL string         `json:"canonicalUrl"`
	OpenViewID   string         `json:"openViewId"`
	Card         map[string]any `json:"card"`
	repoOrder    int
}

func refStatePriority(state string) int {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "open":
		return 0
	case "draft":
		return 1
	case "merged":
		return 2
	case "closed":
		return 3
	default:
		return 4
	}
}

func extractRefLookupNumber(paramsJSON string) int {
	trimmed := strings.TrimSpace(paramsJSON)
	if trimmed == "" {
		return 0
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return 0
	}
	raw, ok := obj["number"]
	if !ok {
		return 0
	}
	switch v := raw.(type) {
	case float64:
		n := int(v)
		if n > 0 && float64(n) == v {
			return n
		}
	case string:
		s := strings.TrimPrefix(strings.TrimSpace(v), "#")
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

// queryRefLookup 面向行内缺省短代码（如 `#1234`），在当前项目所有已挂载 GitHub 仓库中并发探测匹配编号，
// 并按 `open` > `draft` > `merged` > `closed`（同状态按默认主仓与挂载顺序）稳定排序，供前端默认展示 Open 候选并在 HoverCard 中自由切换。
func (p *Plugin) queryRefLookup(ctx context.Context, host *pluginsdk.HostClient, loc, paramsJSON string) (any, error) {
	num := extractRefLookupNumber(paramsJSON)
	if num <= 0 {
		return map[string]any{
			"number":     0,
			"candidates": []any{},
		}, nil
	}

	target, _ := p.resolveTargetRepo(ctx, host, "", "", "")
	ghHost := target.WebHost()

	type lookupTarget struct {
		owner      string
		repo       string
		slug       string
		mountAlias string
		order      int
	}
	var targets []lookupTarget
	seen := make(map[string]bool)
	appendTarget := func(slug, mountAlias string) {
		if len(targets) >= maxRefLookupRepos {
			return
		}
		o, r, ok := splitRepoSlug(slug)
		if !ok {
			return
		}
		norm := o + "/" + r
		key := strings.ToLower(norm)
		if seen[key] {
			return
		}
		seen[key] = true
		targets = append(targets, lookupTarget{
			owner:      o,
			repo:       r,
			slug:       norm,
			mountAlias: strings.TrimSpace(mountAlias),
			order:      len(targets),
		})
	}

	if target.Slug() != "" {
		appendTarget(target.Slug(), target.MountAlias)
	}
	for _, c := range target.Candidates {
		appendTarget(c.Slug, c.MountAlias)
	}

	if len(targets) == 0 {
		return map[string]any{
			"number":     num,
			"candidates": []any{},
		}, nil
	}

	results := make([]*refLookupCandidateItem, len(targets))
	var wg sync.WaitGroup
	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, lt lookupTarget) {
			defer wg.Done()
			issue, err := p.fetchIssue(ctx, host, lt.owner, lt.repo, num)
			if err != nil || issue == nil {
				return
			}
			shortName := lt.repo
			if issue.PullRequest != nil {
				canonical := fmt.Sprintf("https://%s/%s/pull/%d", ghHost, lt.slug, num)
				openViewID := fmt.Sprintf("pr-%s#%d", lt.slug, num)
				card := &pluginv1.LinkCard{
					Template:     "reference",
					Label:        fmt.Sprintf("%s · #%d", lt.slug, num),
					End:          "",
					Title:        firstNonEmpty(issue.Title, fmt.Sprintf("Pull Request #%d", num)),
					Subtitle:     "",
					FooterText:   "",
					CanonicalUrl: canonical,
					OpenViewId:   openViewID,
					OpenSheet:    true,
				}
				state := "open"
				icon := "git-pull-request"
				iconTone := "success"
				if pr, prErr := p.fetchPullRequest(ctx, host, lt.owner, lt.repo, num); prErr == nil && pr != nil {
					populatePRLinkCard(loc, pr, card, nil)
					if card.Author != nil && strings.TrimSpace(pr.User.AvatarURL) != "" {
						if dataURL := p.lookupCachedAvatarDataURL(pr.User.AvatarURL); dataURL != "" {
							card.Author.AvatarDataUrl = dataURL
						}
					}
					state = prDisplayState(pr)
					_, tone, badgeIcon := mapPRStateBadge(loc, pr)
					icon = badgeIcon
					iconTone = mapBadgeToneToIconTone(tone, badgeIcon)
				} else {
					populateIssueLinkCard(loc, issue, card)
					if card.Author != nil && strings.TrimSpace(issue.User.AvatarURL) != "" {
						if dataURL := p.lookupCachedAvatarDataURL(issue.User.AvatarURL); dataURL != "" {
							card.Author.AvatarDataUrl = dataURL
						}
					}
					if strings.EqualFold(issue.State, "closed") {
						state = "closed"
						icon = "git-pull-request-closed"
						iconTone = "danger"
					}
					if len(card.Badges) > 0 {
						card.Badges[0].Icon = icon
					}
				}
				results[idx] = &refLookupCandidateItem{
					Repo:         lt.slug,
					ShortRepo:    shortName,
					MountAlias:   lt.mountAlias,
					Kind:         "pr",
					State:        state,
					Icon:         icon,
					IconTone:     iconTone,
					CanonicalURL: canonical,
					OpenViewID:   openViewID,
					Card:         linkCardToJSONMap(card),
					repoOrder:    lt.order,
				}
				return
			}

			canonical := fmt.Sprintf("https://%s/%s/issues/%d", ghHost, lt.slug, num)
			openViewID := fmt.Sprintf("issue-%s#%d", lt.slug, num)
			card := &pluginv1.LinkCard{
				Template:     "reference",
				Label:        fmt.Sprintf("%s · #%d", lt.slug, num),
				End:          "",
				Title:        firstNonEmpty(issue.Title, fmt.Sprintf("Issue #%d", num)),
				Subtitle:     "",
				FooterText:   "",
				CanonicalUrl: canonical,
				OpenViewId:   openViewID,
				OpenSheet:    true,
			}
			populateIssueLinkCard(loc, issue, card)
			if card.Author != nil && strings.TrimSpace(issue.User.AvatarURL) != "" {
				if dataURL := p.lookupCachedAvatarDataURL(issue.User.AvatarURL); dataURL != "" {
					card.Author.AvatarDataUrl = dataURL
				}
			}
			state := "open"
			if strings.EqualFold(issue.State, "closed") {
				state = "closed"
			}
			_, tone, icon := mapIssueStateBadge(loc, issue)
			results[idx] = &refLookupCandidateItem{
				Repo:         lt.slug,
				ShortRepo:    shortName,
				MountAlias:   lt.mountAlias,
				Kind:         "issue",
				State:        state,
				Icon:         icon,
				IconTone:     mapBadgeToneToIconTone(tone, icon),
				CanonicalURL: canonical,
				OpenViewID:   openViewID,
				Card:         linkCardToJSONMap(card),
				repoOrder:    lt.order,
			}
		}(i, tgt)
	}
	wg.Wait()

	candidates := make([]refLookupCandidateItem, 0, len(results))
	for _, r := range results {
		if r != nil {
			candidates = append(candidates, *r)
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		pi := refStatePriority(candidates[i].State)
		pj := refStatePriority(candidates[j].State)
		if pi != pj {
			return pi < pj
		}
		return candidates[i].repoOrder < candidates[j].repoOrder
	})

	return map[string]any{
		"number":     num,
		"candidates": candidates,
	}, nil
}

func mapBadgeToneToIconTone(badgeTone, icon string) string {
	switch icon {
	case "git-merge", "circle-check":
		return "purple"
	case "git-pull-request-closed":
		return "danger"
	case "git-pull-request-draft", "circle-slash":
		return "muted"
	case "git-pull-request", "circle-dot":
		return "success"
	}
	switch badgeTone {
	case "primary":
		return "success"
	case "destructive":
		return "danger"
	case "amber":
		return "amber"
	case "muted":
		return "muted"
	default:
		return "purple"
	}
}

// resolveCommitChanges 优先调用 `host.Git().GetCommitDetail` 进行本地零网络读取，
// 若当前无匹配本地挂载或本地不存在该提交，则平滑回落至 GitHub REST `/commits/<sha>`。
func (p *Plugin) resolveCommitChanges(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, sha string) (unifiedCommitItem, []sliceFileChangeItem, bool, error) {
	commitSHA := strings.TrimSpace(sha)
	if commitSHA == "" {
		commitSHA = "HEAD"
	}
	slug := target.Slug()

	if host != nil && target.MountID != "" {
		localResp, lErr := host.Git().GetCommitDetail(ctx, &pluginv1.GetGitCommitDetailRequest{
			MountId:   target.MountID,
			CommitSha: commitSHA,
		})
		if lErr == nil && localResp != nil && localResp.GetError() == nil && localResp.GetCommit() != nil {
			meta := convertLocalCommitToUnified(localResp.GetCommit())
			meta.Body = localResp.GetBody()
			files := make([]sliceFileChangeItem, 0, len(localResp.GetFiles()))
			for i, f := range localResp.GetFiles() {
				patchKey := fmt.Sprintf("commit:%s:diff:%s", meta.Hash, f.GetRelativePath())
				if slug != "" {
					patchKey = fmt.Sprintf("commit:%s@%s:diff:%s", slug, meta.Hash, f.GetRelativePath())
				}
				item := sliceFileChangeItem{
					ID:           f.GetRelativePath(),
					Path:         f.GetRelativePath(),
					PreviousPath: f.GetPreviousPath(),
					Status:       normalizeGitFileStatus(f.GetStatus()),
					Additions:    int(f.GetAdditions()),
					Deletions:    int(f.GetDeletions()),
					IsBinary:     f.GetIsBinary(),
					PatchDataKey: patchKey,
					DiffRef: map[string]any{
						"kind":         "workspace_commit",
						"mountId":      target.MountID,
						"commitHash":   meta.Hash,
						"relativePath": f.GetRelativePath(),
					},
				}
				// 仅对前 3 个非二进制文件预填本地轻量补丁（与前端首帧锚点+邻近窗口 1:1 对齐）；超过默认自动展示阈值则交由人工点击加载。
				if i < 3 && !f.GetIsBinary() {
					if dResp, dErr := host.Git().GetCommitFileDiff(ctx, &pluginv1.GetGitCommitFileDiffRequest{
						MountId:      target.MountID,
						CommitSha:    meta.Hash,
						RelativePath: f.GetRelativePath(),
						MaxBytes:     maxInlinePatchBytes,
					}); dErr == nil && dResp != nil && dResp.GetError() == nil && dResp.GetUnifiedDiff() != "" {
						if dResp.GetTruncated() {
							item.DeferredLargeDiff = true
						} else {
							item.UnifiedDiff = dResp.GetUnifiedDiff()
							item.Patch = dResp.GetUnifiedDiff()
							item.PatchBytes = len(dResp.GetUnifiedDiff())
						}
					}
				}
				files = append(files, item)
			}
			return meta, files, localResp.GetFilesTruncated(), nil
		}
	}

	if target.Owner == "" || target.Repo == "" {
		return unifiedCommitItem{}, nil, false, errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
	}
	if strings.EqualFold(commitSHA, "HEAD") && target.HeadSHA != "" {
		commitSHA = target.HeadSHA
	}
	remote, err := p.fetchCommit(ctx, host, target.Owner, target.Repo, commitSHA)
	if err != nil {
		return unifiedCommitItem{}, nil, false, err
	}
	meta := convertRemoteCommitToUnified(*remote)
	files := make([]sliceFileChangeItem, 0, len(remote.Files))
	for _, f := range remote.Files {
		normStatus := normalizeGitFileStatus(f.Status)
		isBin := f.Patch == "" && f.Additions == 0 && f.Deletions == 0 && f.Changes == 0 && normStatus != "A" && normStatus != "D" && normStatus != "R"
		unified := ensureUnifiedDiffHeader(f.PreviousFilename, f.Filename, normStatus, f.Patch)
		deferred := !isBin && (len(unified) > maxInlinePatchBytes || (f.Patch == "" && (f.Additions > 0 || f.Deletions > 0)))
		inlinePatch := unified
		if deferred {
			inlinePatch = ""
		}
		files = append(files, sliceFileChangeItem{
			ID:                f.Filename,
			Path:              f.Filename,
			PreviousPath:      f.PreviousFilename,
			Status:            normStatus,
			Additions:         f.Additions,
			Deletions:         f.Deletions,
			IsBinary:          isBin,
			UnifiedDiff:       inlinePatch,
			Patch:             inlinePatch,
			PatchDataKey:      fmt.Sprintf("commit:%s@%s:diff:%s", slug, meta.Hash, f.Filename),
			DeferredLargeDiff: deferred,
			PatchBytes:        len(unified),
			Truncated:         false,
		})
	}
	return meta, files, len(remote.Files) >= maxPRFilesCount, nil
}

func (p *Plugin) resolveCommitSingleFileDiff(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, sha, filePath string) (map[string]any, error) {
	commitSHA := strings.TrimSpace(sha)
	if commitSHA == "" {
		commitSHA = "HEAD"
	}

	if host != nil && target.MountID != "" {
		dResp, dErr := host.Git().GetCommitFileDiff(ctx, &pluginv1.GetGitCommitFileDiffRequest{
			MountId:      target.MountID,
			CommitSha:    commitSHA,
			RelativePath: filePath,
			MaxBytes:     maxDiffSliceBytes,
		})
		if dErr == nil && dResp != nil && dResp.GetError() == nil {
			unified, trunc := clampUnifiedDiffBytes(dResp.GetUnifiedDiff(), maxDiffSliceBytes)
			return map[string]any{
				"repo":        target.Slug(),
				"mountId":     target.MountID,
				"sha":         dResp.GetCommitSha(),
				"source":      "local_git",
				"path":        dResp.GetRelativePath(),
				"additions":   dResp.GetAdditions(),
				"deletions":   dResp.GetDeletions(),
				"isBinary":    dResp.GetIsBinary(),
				"unifiedDiff": unified,
				"patch":       unified,
				"truncated":   dResp.GetTruncated() || trunc,
			}, nil
		}
	}

	if target.Owner == "" || target.Repo == "" {
		return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
	}
	remote, err := p.fetchCommit(ctx, host, target.Owner, target.Repo, commitSHA)
	if err != nil {
		return nil, err
	}
	for _, f := range remote.Files {
		if f.Filename == filePath {
			normStatus := normalizeGitFileStatus(f.Status)
			isBin := f.Patch == "" && f.Additions == 0 && f.Deletions == 0
			rawPatch := f.Patch
			if rawPatch == "" && !isBin {
				if fullDiff, dErr := p.fetchCommitRawDiff(ctx, host, target.Owner, target.Repo, commitSHA); dErr == nil && fullDiff != "" {
					rawPatch = extractSingleFileFromUnifiedDiff(fullDiff, filePath)
				}
			}
			unified := ensureUnifiedDiffHeader(f.PreviousFilename, f.Filename, normStatus, rawPatch)
			totalBytes := len(unified)
			unified, trunc := clampUnifiedDiffBytes(unified, maxDiffSliceBytes)
			return map[string]any{
				"repo":         target.Slug(),
				"sha":          remote.SHA,
				"source":       "github_rest",
				"path":         f.Filename,
				"previousPath": f.PreviousFilename,
				"status":       normStatus,
				"additions":    f.Additions,
				"deletions":    f.Deletions,
				"isBinary":     isBin,
				"unifiedDiff":  unified,
				"patch":        unified,
				"patchBytes":   totalBytes,
				"maxDiffBytes": maxDiffSliceBytes,
				"truncated":    trunc,
			}, nil
		}
	}
	return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "client.err_not_found", nil))
}

// listUnifiedCommits 优先通过 `host.Git().ListCommits` 读取当前挂载仓库的本地提交历史（含 unpushed 标记），
// 本地无可用挂载或为空时回退至 GitHub REST `/commits`。
func (p *Plugin) listUnifiedCommits(ctx context.Context, host *pluginsdk.HostClient, target resolvedRepo, branchRef string, limit int) ([]unifiedCommitItem, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	if host != nil && target.MountID != "" {
		lResp, lErr := host.Git().ListCommits(ctx, &pluginv1.ListGitCommitsRequest{
			MountId:   target.MountID,
			BranchRef: strings.TrimSpace(branchRef),
			Limit:     uint32(limit),
		})
		if lErr == nil && lResp != nil && lResp.GetError() == nil && len(lResp.GetCommits()) > 0 {
			out := make([]unifiedCommitItem, 0, len(lResp.GetCommits()))
			for _, c := range lResp.GetCommits() {
				item := convertLocalCommitToUnified(c)
				if !item.Unpushed && target.Slug() != "" {
					item.URL = fmt.Sprintf("https://%s/%s/commit/%s", target.WebHost(), target.Slug(), item.Hash)
				}
				out = append(out, item)
			}
			return out, nil
		}
	}
	if target.Owner == "" || target.Repo == "" {
		return nil, errors.New(t(pluginsdk.LocaleFromContext(ctx), "repo.err_not_found", nil))
	}
	ref := strings.TrimSpace(branchRef)
	if ref == "" {
		ref = target.Branch
	}
	remotes, err := p.fetchRepoCommits(ctx, host, target.Owner, target.Repo, ref, limit)
	if err != nil {
		return nil, err
	}
	out := make([]unifiedCommitItem, 0, len(remotes))
	for _, c := range remotes {
		out = append(out, convertRemoteCommitToUnified(c))
	}
	return out, nil
}

// ==============================
// 切片键解析与 Unified Diff 格式化辅助
// ==============================

func (p *Plugin) parseRepoAndNumberSpec(ctx context.Context, host *pluginsdk.HostClient, loc, spec string) (resolvedRepo, int, error) {
	s := strings.TrimSpace(spec)
	var explicitOwner, explicitRepo, numPart string
	if hashIdx := strings.IndexByte(s, '#'); hashIdx > 0 {
		o, r, ok := splitRepoSlug(s[:hashIdx])
		if !ok {
			return resolvedRepo{}, 0, errors.New(t(loc, "repo.err_invalid_slug", nil))
		}
		explicitOwner, explicitRepo = o, r
		numPart = s[hashIdx+1:]
	} else {
		numPart = s
	}
	num, err := strconv.Atoi(strings.TrimSpace(numPart))
	if err != nil || num <= 0 {
		return resolvedRepo{}, 0, errors.New(t(loc, "view.err_invalid_pr_number", nil))
	}
	target, rErr := p.resolveTargetRepo(ctx, host, explicitOwner, explicitRepo, "")
	if rErr != nil {
		return resolvedRepo{}, 0, rErr
	}
	return target, num, nil
}

func (p *Plugin) parseRepoAndSHASpec(ctx context.Context, host *pluginsdk.HostClient, loc, spec string) (resolvedRepo, string, error) {
	s := strings.TrimSpace(spec)
	var explicitOwner, explicitRepo, shaPart string
	if atIdx := strings.IndexByte(s, '@'); atIdx > 0 {
		o, r, ok := splitRepoSlug(s[:atIdx])
		if !ok {
			return resolvedRepo{}, "", errors.New(t(loc, "repo.err_invalid_slug", nil))
		}
		explicitOwner, explicitRepo = o, r
		shaPart = strings.TrimSpace(s[atIdx+1:])
	} else {
		shaPart = s
	}
	if shaPart == "" {
		return resolvedRepo{}, "", errors.New(t(loc, "tools.err_missing_ref", nil))
	}
	target, rErr := p.resolveTargetRepo(ctx, host, explicitOwner, explicitRepo, "")
	if rErr != nil {
		if explicitOwner == "" && host != nil {
			// 允许纯本地未关联 GitHub 远端但存在挂载的场景走 host.git@v1。
			if sumResp, sErr := host.Git().GetSummary(ctx, &pluginv1.GetGitSummaryRequest{}); sErr == nil && sumResp != nil && sumResp.GetSummary() != nil {
				return resolvedRepo{MountID: sumResp.GetSummary().GetMountId(), Branch: sumResp.GetSummary().GetBranch()}, shaPart, nil
			}
		}
		return resolvedRepo{}, "", rErr
	}
	return target, shaPart, nil
}

func buildPRFileSliceItem(repoSlug string, num int, f ghPRFile, comments []sliceFileCommentItem) sliceFileChangeItem {
	normStatus := normalizeGitFileStatus(f.Status)
	isBin := f.Patch == "" && f.Additions == 0 && f.Deletions == 0 && f.Changes == 0 && normStatus != "A" && normStatus != "D" && normStatus != "R"
	unified := ensureUnifiedDiffHeader(f.PreviousFilename, f.Filename, normStatus, f.Patch)
	// 单文件超过默认自动展示阈值（256 KiB）或 GitHub 省略 patch 时，不再直接截断前段，而是标记为延迟大文件待人工点击加载完整差异（上限 2 MiB）。
	deferred := !isBin && (len(unified) > maxInlinePatchBytes || (f.Patch == "" && (f.Additions > 0 || f.Deletions > 0)))
	inlinePatch := unified
	if deferred {
		inlinePatch = ""
	}
	return sliceFileChangeItem{
		ID:                f.Filename,
		Path:              f.Filename,
		PreviousPath:      f.PreviousFilename,
		Status:            normStatus,
		Additions:         f.Additions,
		Deletions:         f.Deletions,
		IsBinary:          isBin,
		UnifiedDiff:       inlinePatch,
		Patch:             inlinePatch,
		PatchDataKey:      fmt.Sprintf("pr:%s#%d:diff:%s", repoSlug, num, f.Filename),
		DeferredLargeDiff: deferred,
		PatchBytes:        len(unified),
		Truncated:         false,
		CommentCount:      len(comments),
		Comments:          comments,
	}
}

func groupReviewCommentsByFile(raw []ghReviewComment) map[string][]sliceFileCommentItem {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string][]sliceFileCommentItem)
	for _, rc := range raw {
		if strings.TrimSpace(rc.Path) == "" {
			continue
		}
		line := rc.Line
		if line <= 0 {
			line = rc.OriginalLine
		}
		if line <= 0 {
			line = 1
		}
		startLine := rc.StartLine
		if startLine <= 0 {
			startLine = line
		}
		side := "additions"
		if strings.EqualFold(rc.Side, "LEFT") || strings.EqualFold(rc.Side, "deletions") {
			side = "deletions"
		}
		out[rc.Path] = append(out[rc.Path], sliceFileCommentItem{
			ID:           strconv.FormatInt(rc.ID, 10),
			FilePath:     rc.Path,
			Side:         side,
			Line:         line,
			StartLine:    startLine,
			EndLine:      line,
			Author:       rc.User.Login,
			AuthorAvatar: rc.User.AvatarURL,
			CreatedAt:    rc.CreatedAt,
			Body:         rc.Body,
			Resolved:     rc.Resolved,
			Outdated:     rc.Outdated,
			ThreadID:     rc.ThreadID,
		})
	}
	return out
}

func normalizeGitFileStatus(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "a", "added":
		return "A"
	case "d", "removed", "deleted":
		return "D"
	case "r", "renamed":
		return "R"
	case "c", "copied":
		return "C"
	default:
		return "M"
	}
}

func ensureUnifiedDiffHeader(prevPath, curPath, status, patch string) string {
	trimmed := strings.TrimSpace(patch)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "diff --git ") || strings.HasPrefix(trimmed, "--- ") {
		return patch
	}
	oldFile := "a/" + curPath
	newFile := "b/" + curPath
	if prevPath != "" {
		oldFile = "a/" + prevPath
	}
	switch status {
	case "A":
		oldFile = "/dev/null"
	case "D":
		newFile = "/dev/null"
	}
	headPathA := curPath
	if prevPath != "" {
		headPathA = prevPath
	}
	return fmt.Sprintf("diff --git a/%s b/%s\n--- %s\n+++ %s\n%s", headPathA, curPath, oldFile, newFile, patch)
}

func clampUnifiedDiffBytes(diff string, maxBytes int) (string, bool) {
	if maxBytes <= 0 || len(diff) <= maxBytes {
		return diff, false
	}
	if nl := strings.LastIndexByte(diff[:maxBytes], '\n'); nl > maxBytes/2 {
		return diff[:nl+1], true
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(diff[cut]) {
		cut--
	}
	return diff[:cut], true
}

func extractSingleFileFromUnifiedDiff(fullDiff, targetPath string) string {
	target := strings.TrimSpace(targetPath)
	if fullDiff == "" || target == "" {
		return ""
	}
	const marker = "diff --git "
	start := -1
	if strings.HasPrefix(fullDiff, marker) {
		start = 0
	} else if idx := strings.Index(fullDiff, "\n"+marker); idx >= 0 {
		start = idx + 1
	}
	for start >= 0 && start < len(fullDiff) {
		nextStart := -1
		end := len(fullDiff)
		if rel := strings.Index(fullDiff[start+len(marker):], "\n"+marker); rel >= 0 {
			end = start + len(marker) + rel + 1
			nextStart = end
		}
		section := fullDiff[start:end]
		headerLine := section[len(marker):]
		if nl := strings.IndexByte(headerLine, '\n'); nl >= 0 {
			headerLine = headerLine[:nl]
		}
		headerLine = strings.TrimSuffix(headerLine, "\r")
		if matchDiffHeaderTargetPath(headerLine, target) {
			return section
		}
		start = nextStart
	}
	return ""
}

func matchDiffHeaderTargetPath(header, targetPath string) bool {
	if header == "" || targetPath == "" {
		return false
	}
	// 1. 标准未加引号格式：a/<old> b/<targetPath>
	if header == "a/"+targetPath+" b/"+targetPath {
		return true
	}
	if strings.HasSuffix(header, " b/"+targetPath) {
		prefix := strings.TrimSuffix(header, " b/"+targetPath)
		if (strings.HasPrefix(prefix, "a/") && !strings.Contains(prefix, " b/")) ||
			(strings.HasPrefix(prefix, `"a/`) && strings.HasSuffix(prefix, `"`)) {
			return true
		}
	}
	// 2. 加引号路径格式："a/<old>" "b/<targetPath>" 或 a/<old> "b/<targetPath>"（含空格、引号或非 ASCII 八进制转义）
	if strings.HasPrefix(header, `"`) {
		aEnd := findClosingQuotedToken(header)
		if aEnd > 0 && aEnd+2 < len(header) && header[aEnd+1] == ' ' {
			bTok := header[aEnd+2:]
			if bTok == "b/"+targetPath {
				return true
			}
			if unquoted, err := strconv.Unquote(bTok); err == nil && unquoted == "b/"+targetPath {
				return true
			}
		}
	} else if strings.HasSuffix(header, `"`) {
		if sep := strings.Index(header, ` "b/`); sep > 0 && strings.HasPrefix(header[:sep], "a/") {
			bTok := header[sep+1:]
			if unquoted, err := strconv.Unquote(bTok); err == nil && unquoted == "b/"+targetPath {
				return true
			}
		}
	}
	return false
}

func findClosingQuotedToken(s string) int {
	if len(s) < 2 || s[0] != '"' {
		return -1
	}
	escaped := false
	for i := 1; i < len(s); i++ {
		if escaped {
			escaped = false
			continue
		}
		if s[i] == '\\' {
			escaped = true
			continue
		}
		if s[i] == '"' {
			return i
		}
	}
	return -1
}

func convertLocalCommitToUnified(c *pluginv1.PluginGitCommitSummary) unifiedCommitItem {
	if c == nil {
		return unifiedCommitItem{Source: "local_git"}
	}
	short := c.GetShortHash()
	if short == "" && len(c.GetHash()) >= 7 {
		short = c.GetHash()[:7]
	}
	dateStr := ""
	if c.GetAuthorTimeUnix() > 0 {
		dateStr = time.Unix(c.GetAuthorTimeUnix(), 0).Local().Format("2006-01-02")
	}
	return unifiedCommitItem{
		Hash:              c.GetHash(),
		ShortHash:         short,
		ParentHashes:      append([]string(nil), c.GetParentHashes()...),
		Subject:           c.GetSubject(),
		AuthorName:        c.GetAuthorName(),
		AuthorTimeUnix:    c.GetAuthorTimeUnix(),
		Date:              dateStr,
		Refs:              append([]string(nil), c.GetRefs()...),
		IsHead:            c.GetIsHead(),
		Unpushed:          c.GetUnpushed(),
		ChangedFilesCount: int(c.GetChangedFilesCount()),
		Additions:         int(c.GetAdditions()),
		Deletions:         int(c.GetDeletions()),
		Source:            "local_git",
	}
}

func convertRemoteCommitToUnified(c ghCommitDetail) unifiedCommitItem {
	short := c.SHA
	if len(short) > 7 {
		short = short[:7]
	}
	parents := make([]string, 0, len(c.Parents))
	for _, p := range c.Parents {
		if p.SHA != "" {
			parents = append(parents, p.SHA)
		}
	}
	subject := firstLine(c.Commit.Message)
	authorName := strings.TrimSpace(c.Commit.Author.Name)
	if authorName == "" {
		authorName = c.Author.Login
	}
	var unixSec int64
	if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(c.Commit.Author.Date)); err == nil {
		unixSec = ts.Unix()
	}
	return unifiedCommitItem{
		Hash:              c.SHA,
		ShortHash:         short,
		ParentHashes:      parents,
		Subject:           subject,
		Body:              c.Commit.Message,
		AuthorName:        authorName,
		AuthorEmail:       strings.TrimSpace(c.Commit.Author.Email),
		AuthorLogin:       c.Author.Login,
		AuthorAvatar:      c.Author.AvatarURL,
		AuthorTimeUnix:    unixSec,
		Date:              shortISODate(c.Commit.Author.Date),
		ChangedFilesCount: len(c.Files),
		Additions:         c.Stats.Additions,
		Deletions:         c.Stats.Deletions,
		URL:               c.HTMLURL,
		Source:            "github_rest",
	}
}

func containsStringFold(list []string, target string) bool {
	for _, item := range list {
		if strings.EqualFold(strings.TrimSpace(item), strings.TrimSpace(target)) {
			return true
		}
	}
	return false
}

// orderUnifiedCommitsTopoNewestFirst 按子提交优先于父提交的拓扑顺序重排提交列表（兼容环安全兜底），
// 保证 GitHub REST `/pulls/{n}/commits` 从旧到新返回的记录转换为前端泳道图要求的最新在前拓扑序。
func orderUnifiedCommitsTopoNewestFirst(items []unifiedCommitItem) []unifiedCommitItem {
	n := len(items)
	if n <= 1 {
		return items
	}

	idxByHash := make(map[string]int, n)
	for i, it := range items {
		h := strings.TrimSpace(it.Hash)
		if h != "" {
			if _, exists := idxByHash[h]; !exists {
				idxByHash[h] = i
			}
		}
	}

	// 有向边 child -> parent：子提交须在父提交之前输出，因此父提交入度 +1。
	parentsOf := make([][]int, n)
	inDegree := make([]int, n)
	for i, it := range items {
		seen := make(map[int]struct{}, len(it.ParentHashes))
		for _, pHash := range it.ParentHashes {
			pIdx, ok := idxByHash[strings.TrimSpace(pHash)]
			if !ok || pIdx == i {
				continue
			}
			if _, dup := seen[pIdx]; dup {
				continue
			}
			seen[pIdx] = struct{}{}
			parentsOf[i] = append(parentsOf[i], pIdx)
			inDegree[pIdx]++
		}
	}

	// 维护首父主干亲和（对齐 git log --topo-order），让主干连续落在 0 号泳道、次父分支平滑分叉并汇回。
	firstParentBoost := make([]int, n)
	stepOrder := 0

	isBetterReady := func(a, b int) bool {
		if items[a].IsHead != items[b].IsHead {
			return items[a].IsHead
		}
		if firstParentBoost[a] != firstParentBoost[b] {
			return firstParentBoost[a] > firstParentBoost[b]
		}
		if items[a].AuthorTimeUnix != items[b].AuthorTimeUnix {
			return items[a].AuthorTimeUnix > items[b].AuthorTimeUnix
		}
		// GitHub REST `/pulls/{n}/commits` 原始序列按从旧到新排列，索引靠后者更新。
		return a > b
	}

	visited := make([]bool, n)
	ready := make([]int, 0, n)
	for i := 0; i < n; i++ {
		if inDegree[i] == 0 {
			ready = append(ready, i)
		}
	}

	out := make([]unifiedCommitItem, 0, n)
	for len(out) < n {
		if len(ready) == 0 {
			// 环异常兜底：选择尚未输出中最优节点破环。
			bestFallback := -1
			for i := 0; i < n; i++ {
				if visited[i] {
					continue
				}
				if bestFallback < 0 || isBetterReady(i, bestFallback) {
					bestFallback = i
				}
			}
			if bestFallback < 0 {
				break
			}
			ready = append(ready, bestFallback)
		}

		bestPos := 0
		for pos := 1; pos < len(ready); pos++ {
			if isBetterReady(ready[pos], ready[bestPos]) {
				bestPos = pos
			}
		}
		curr := ready[bestPos]
		ready[bestPos] = ready[len(ready)-1]
		ready = ready[:len(ready)-1]

		if visited[curr] {
			continue
		}
		visited[curr] = true
		out = append(out, items[curr])
		stepOrder++

		for k, pIdx := range parentsOf[curr] {
			if visited[pIdx] {
				continue
			}
			if k == 0 {
				firstParentBoost[pIdx] = stepOrder
			}
			inDegree[pIdx]--
			if inDegree[pIdx] <= 0 {
				ready = append(ready, pIdx)
			}
		}
	}
	return out
}
