package github

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/plugin/v1"
	"github.com/VerdorAI/VerdorDaemon/pkg/pluginsdk"
)

// ==============================
// 前台自适应 ETag 条件探测、切片快照一致性与全局限流冷却（design/0078 §9.2、BUG 0203）
// ==============================

const (
	conditionalRevalidateParamKey  = "__verdor_revalidate"
	conditionalRevalidateParamVal  = "conditional"
	activeChecksPollIntervalMs     = 15000
	defaultOpenEntityPollMs        = 30000
	prDiscussionGraphQLFallbackTTL = 4 * time.Minute
	maxSliceSnapshots              = 128
	rateLimitBaseBackoffSec        = 120
	rateLimitMaxBackoffSec         = 300
)

type conditionalRevalidateCtxKey struct{}
type httpProbeTrackerCtxKey struct{}

type httpOutcomeKind int

const (
	httpOutcomeUnknown httpOutcomeKind = iota
	httpOutcomeHitSoftTTL
	httpOutcomeUpstream304
	httpOutcomeUpstream200
	httpOutcomeError
)

type httpProbeRecord struct {
	CacheKey        string
	URL             string
	Outcome         httpOutcomeKind
	ETag            string
	PollIntervalSec int
	StatusCode      int
}

type httpProbeTracker struct {
	mu      sync.Mutex
	records []httpProbeRecord
}

func (t *httpProbeTracker) record(rec httpProbeRecord) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.records = append(t.records, rec)
	t.mu.Unlock()
}

func (t *httpProbeTracker) snapshot() []httpProbeRecord {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]httpProbeRecord, len(t.records))
	copy(out, t.records)
	return out
}

func (t *httpProbeTracker) depsMap() (map[string]string, bool) {
	recs := t.snapshot()
	if len(recs) == 0 {
		return nil, false
	}
	deps := make(map[string]string, len(recs))
	for _, r := range recs {
		if r.CacheKey == "" || r.ETag == "" || r.Outcome == httpOutcomeError {
			return nil, false
		}
		deps[r.CacheKey] = r.ETag
	}
	return deps, len(deps) > 0
}

func (t *httpProbeTracker) maxPollIntervalSec() int {
	recs := t.snapshot()
	best := 0
	for _, r := range recs {
		if r.PollIntervalSec > best {
			best = r.PollIntervalSec
		}
	}
	return best
}

func (t *httpProbeTracker) mergeFrom(other *httpProbeTracker) {
	if t == nil || other == nil {
		return
	}
	recs := other.snapshot()
	if len(recs) == 0 {
		return
	}
	t.mu.Lock()
	t.records = append(t.records, recs...)
	t.mu.Unlock()
}

func withConditionalRevalidate(ctx context.Context) context.Context {
	return context.WithValue(ctx, conditionalRevalidateCtxKey{}, true)
}

func withoutConditionalRevalidate(ctx context.Context) context.Context {
	return context.WithValue(ctx, conditionalRevalidateCtxKey{}, false)
}

func isConditionalRevalidate(ctx context.Context) bool {
	v, _ := ctx.Value(conditionalRevalidateCtxKey{}).(bool)
	return v
}

func withHTTPProbeTracker(ctx context.Context) (context.Context, *httpProbeTracker) {
	tracker := &httpProbeTracker{}
	return context.WithValue(ctx, httpProbeTrackerCtxKey{}, tracker), tracker
}

func withoutHTTPProbeTracker(ctx context.Context) context.Context {
	return context.WithValue(ctx, httpProbeTrackerCtxKey{}, (*httpProbeTracker)(nil))
}

func probeTrackerFromContext(ctx context.Context) *httpProbeTracker {
	tracker, _ := ctx.Value(httpProbeTrackerCtxKey{}).(*httpProbeTracker)
	return tracker
}

// slicePollMeta 为显式 Opt-in 轮询节点的动态节拍与停止元信息（独立于 `stale_after_ms` 缓存 TTL）。
type slicePollMeta struct {
	NextIntervalMs uint32 `json:"nextIntervalMs,omitempty"`
	Stopped        bool   `json:"stopped,omitempty"`
	Reason         string `json:"reason,omitempty"`
}

// cachedSliceSnapshot 记录某业务切片 ETag 与其构建所依赖的上游 HTTP 验证器，
// 防止底层 httpCache 被其他路径更新后，304 误将过期切片当作未变化返回。
type cachedSliceSnapshot struct {
	SliceETag             string
	Deps                  map[string]string // cacheKey -> upstream ETag
	HasCompleteDeps       bool
	HasSnapshotBaseline   bool
	IssueTimelineDegraded bool
	LazyTimeline          bool
	PollMeta              slicePollMeta
	LastFullGraphQLAt     time.Time
	HeadSHA               string
	PRState               string
	PRTitle               string
	PRUpdatedAt           string
	PRCommentCount        int
	PRLastCommentID       int64
	PRReviewCount         int
	PRLastReviewID        int64
	PRLastReviewState     string
	PRMergeable           string
	PRMergeStateStatus    string
	UpdatedAt             time.Time
}

type rateLimitCooldown struct {
	Until      time.Time
	BackoffSec int
	Reason     string
}

func isConditionalRevalidateRequest(paramsJSON string) bool {
	return strings.EqualFold(extractStringField(paramsJSON, conditionalRevalidateParamKey), conditionalRevalidateParamVal)
}

func (p *Plugin) rateLimitScopeKey(ghHost, tokenFP string) string {
	h := strings.ToLower(strings.TrimSpace(ghHost))
	if h == "" {
		h = defaultGitHubHost
	}
	return h + "|" + strings.TrimSpace(tokenFP)
}

func parseRetryAfterSeconds(raw string, now time.Time) int {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0
	}
	if secs, err := strconv.Atoi(trimmed); err == nil && secs > 0 {
		return secs
	}
	if ts, err := http.ParseTime(trimmed); err == nil {
		if delta := int(ts.Sub(now).Seconds()); delta > 0 {
			return delta
		}
	}
	return 0
}

func parseRateLimitResetSeconds(raw string, now time.Time) int {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0
	}
	unixSec, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || unixSec <= 0 {
		return 0
	}
	delta := int(time.Unix(unixSec, 0).Sub(now).Seconds())
	if delta > 0 {
		return delta
	}
	return 0
}

func isRateLimitHTTPStatus(code int, headers http.Header) (bool, string) {
	if code == http.StatusTooManyRequests {
		return true, "secondary_rate_limit"
	}
	if code == http.StatusForbidden && headers != nil {
		if strings.TrimSpace(headers.Get("X-RateLimit-Remaining")) == "0" {
			return true, "primary_rate_limit"
		}
		if strings.TrimSpace(headers.Get("Retry-After")) != "" {
			return true, "secondary_rate_limit"
		}
	}
	return false, ""
}

// recordRateLimitCooldown 记录同一 GitHub Host + 凭据作用域的主/次级限流冷却截止时间，
// 服务端 Retry-After / X-RateLimit-Reset 优先于本地指数退避上限。
func (p *Plugin) recordRateLimitCooldown(ghHost, tokenFP string, code int, headers http.Header, now time.Time) {
	if p == nil {
		return
	}
	isLimited, reason := isRateLimitHTTPStatus(code, headers)
	if !isLimited {
		return
	}
	scope := p.rateLimitScopeKey(ghHost, tokenFP)
	retrySec := 0
	resetSec := 0
	if headers != nil {
		retrySec = parseRetryAfterSeconds(headers.Get("Retry-After"), now)
		resetSec = parseRateLimitResetSeconds(headers.Get("X-RateLimit-Reset"), now)
	}
	serverWait := max(retrySec, resetSec)

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rateLimitCooldowns == nil {
		p.rateLimitCooldowns = make(map[string]rateLimitCooldown)
	}
	prev := p.rateLimitCooldowns[scope]
	nextBackoff := rateLimitBaseBackoffSec
	if prev.BackoffSec >= rateLimitBaseBackoffSec {
		nextBackoff = min(prev.BackoffSec*2, rateLimitMaxBackoffSec)
	}
	waitSec := max(nextBackoff, serverWait)
	until := now.Add(time.Duration(waitSec) * time.Second)
	if until.Before(prev.Until) {
		until = prev.Until
	}
	p.rateLimitCooldowns[scope] = rateLimitCooldown{
		Until:      until,
		BackoffSec: nextBackoff,
		Reason:     reason,
	}
}

func (p *Plugin) clearRateLimitCooldown(ghHost, tokenFP string) {
	if p == nil {
		return
	}
	scope := p.rateLimitScopeKey(ghHost, tokenFP)
	p.mu.Lock()
	delete(p.rateLimitCooldowns, scope)
	p.mu.Unlock()
}

// clearRateLimitCooldownIfExpired 仅当冷却截止时间已自然到期且响应未报告剩余配额为 0 时才清理冷却记录，
// 防止并发 WaitGroup 中其他协程的 200/304 响应误删刚刚写入的有效冷却窗口。
func (p *Plugin) clearRateLimitCooldownIfExpired(ghHost, tokenFP string, headers http.Header, now time.Time) {
	if p == nil {
		return
	}
	if headers != nil && strings.TrimSpace(headers.Get("X-RateLimit-Remaining")) == "0" {
		return
	}
	scope := p.rateLimitScopeKey(ghHost, tokenFP)
	p.mu.Lock()
	if cd, ok := p.rateLimitCooldowns[scope]; ok && !now.Before(cd.Until) {
		delete(p.rateLimitCooldowns, scope)
	}
	p.mu.Unlock()
}

func (p *Plugin) lookupActiveRateLimitCooldown(ghHost, tokenFP string, now time.Time) (rateLimitCooldown, bool) {
	if p == nil {
		return rateLimitCooldown{}, false
	}
	scope := p.rateLimitScopeKey(ghHost, tokenFP)
	p.mu.Lock()
	defer p.mu.Unlock()
	cd, ok := p.rateLimitCooldowns[scope]
	if !ok {
		return rateLimitCooldown{}, false
	}
	if !now.Before(cd.Until) {
		delete(p.rateLimitCooldowns, scope)
		return rateLimitCooldown{}, false
	}
	return cd, true
}

// computePositiveJitteredWaitMs 基于服务端冷却截止时间计算下一次建议等待毫秒数，
// 抖动严格正向叠加（+0%..+15%），绝不早于服务端最早重试时间。
func computePositiveJitteredWaitMs(until, now time.Time, seed string) uint32 {
	rem := until.Sub(now)
	if rem <= 0 {
		return defaultOpenEntityPollMs
	}
	baseMs := rem.Milliseconds()
	// 确定性正向抖动 1%~15%，确保可测且绝不提前触发。
	sum := sha256.Sum256([]byte(seed + "|" + strconv.FormatInt(until.Unix(), 10)))
	jitterPct := int64(1 + int(sum[0])%15)
	jitterMs := (baseMs * jitterPct) / 100
	total := baseMs + jitterMs
	if total > int64(^uint32(0)) {
		return ^uint32(0)
	}
	return uint32(total)
}

func (p *Plugin) sliceSnapshotKey(tokenFP, dataKey, repoHint string, lazyTimeline ...bool) string {
	base := tokenFP + "|" + strings.TrimSpace(dataKey) + "|" + strings.ToLower(strings.TrimSpace(repoHint))
	if len(lazyTimeline) > 0 && lazyTimeline[0] {
		return base + "|lazy"
	}
	return base
}

func (p *Plugin) getSliceSnapshot(snapKey string) (cachedSliceSnapshot, bool) {
	if p == nil || snapKey == "" {
		return cachedSliceSnapshot{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	snap, ok := p.sliceSnapshots[snapKey]
	return snap, ok
}

func (p *Plugin) putSliceSnapshot(snapKey string, snap cachedSliceSnapshot) {
	if p == nil || snapKey == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sliceSnapshots == nil {
		p.sliceSnapshots = make(map[string]cachedSliceSnapshot)
	}
	if _, exists := p.sliceSnapshots[snapKey]; !exists && len(p.sliceSnapshots) >= maxSliceSnapshots {
		var oldestKey string
		var oldestAt time.Time
		first := true
		for k, ent := range p.sliceSnapshots {
			if first || ent.UpdatedAt.Before(oldestAt) {
				oldestKey = k
				oldestAt = ent.UpdatedAt
				first = false
			}
		}
		if oldestKey != "" {
			delete(p.sliceSnapshots, oldestKey)
		}
	}
	snap.UpdatedAt = time.Now()
	p.sliceSnapshots[snapKey] = snap
}

func (p *Plugin) invalidatePRBundle(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) {
	if p.hovercards != nil && strings.TrimSpace(owner) != "" && strings.TrimSpace(repo) != "" && number > 0 {
		p.hovercards.invalidateEntity(owner+"/"+repo, number)
	}
	rawTok, hasTok := p.readToken(ctx, host)
	if !hasTok || rawTok == "" {
		return
	}
	bundleKey := p.prBundleCacheKey(ctx, host, rawTok, owner, repo, number)
	p.mu.Lock()
	delete(p.bundleCache, bundleKey)
	delete(p.bundleCache, bundleKey+"|lazy")
	p.mu.Unlock()
}

// invalidateEntityTimelineHTTPCache 在条件探针未全量 304 回落主路径前驱逐同实体 `/issues/{n}/timeline*` 的软 TTL 缓存，
// 防止事件数 100 → 101 跨页时 page=1 命中 30s 软 TTL 或陈旧 304 响应头导致新尾页被吞没（design/0078 §10.2）。
func (p *Plugin) invalidateEntityTimelineHTTPCache(owner, repo string, number int) {
	if p == nil || strings.TrimSpace(owner) == "" || strings.TrimSpace(repo) == "" || number <= 0 {
		return
	}
	needle := strings.ToLower(fmt.Sprintf("/repos/%s/%s/issues/%d/timeline", url.PathEscape(owner), url.PathEscape(repo), number))
	p.mu.Lock()
	for k := range p.httpCache {
		if strings.Contains(strings.ToLower(k), needle) {
			delete(p.httpCache, k)
		}
	}
	p.mu.Unlock()
}

// computeBusinessSliceETag 对业务切片载荷计算 SHA-256 ETag，排除易变的 `avatarMap` 字典，
// 防止头像缓存冷热变化扰动业务 ETag；保留 `_pollMeta` 以确保节拍/停止指令变更可送达客户端。
func computeBusinessSliceETag(payload any) (string, []byte, error) {
	fullRaw, err := json.Marshal(payload)
	if err != nil {
		return "", nil, err
	}
	m, isMap := payload.(map[string]any)
	if !isMap {
		return computeSliceETag(fullRaw), fullRaw, nil
	}
	if _, hasAvatarMap := m["avatarMap"]; !hasAvatarMap {
		return computeSliceETag(fullRaw), fullRaw, nil
	}
	cloned := make(map[string]any, len(m))
	for k, v := range m {
		if k == "avatarMap" {
			continue
		}
		cloned[k] = v
	}
	bizRaw, err := json.Marshal(cloned)
	if err != nil {
		return computeSliceETag(fullRaw), fullRaw, nil
	}
	return computeSliceETag(bizRaw), fullRaw, nil
}

func computeSlicePollMetaForPayload(key string, payload any, hasToken bool, minPollIntervalSec int, cooldown *rateLimitCooldown, now time.Time) (slicePollMeta, bool) {
	if !isPollableEntitySliceKey(key) {
		return slicePollMeta{}, false
	}
	if !hasToken {
		return slicePollMeta{Stopped: true, Reason: "anonymous"}, true
	}
	if cooldown != nil {
		return slicePollMeta{
			NextIntervalMs: computePositiveJitteredWaitMs(cooldown.Until, now, key),
			Reason:         firstNonEmpty(cooldown.Reason, "rate_limited"),
		}, true
	}
	minMs := uint32(0)
	if minPollIntervalSec > 0 {
		minMs = uint32(minPollIntervalSec) * 1000
	}
	m, ok := payload.(map[string]any)
	if !ok {
		return slicePollMeta{NextIntervalMs: max(uint32(defaultOpenEntityPollMs), minMs)}, true
	}

	if (strings.HasPrefix(key, "pr:") && strings.Contains(key, ":check_log:")) ||
		(strings.HasPrefix(key, "run:") && strings.Contains(key, ":job_log:")) {
		statusStr := strings.ToLower(strings.TrimSpace(fmt.Sprint(m["status"])))
		logStatusStr := strings.ToLower(strings.TrimSpace(fmt.Sprint(m["logStatus"])))
		isActionsJob, _ := m["isActionsJob"].(bool)
		if isCheckStatusActive(statusStr) {
			interval := uint32(activeJobLogPollMs)
			if !isActionsJob {
				// 外部非 Actions 检查无步骤级实时流，放宽至 15s 节拍降低配额开销。
				interval = uint32(activeChecksPollIntervalMs)
			}
			return slicePollMeta{NextIntervalMs: max(interval, minMs), Reason: "active_job_log"}, true
		}
		if logStatusStr == "pending_live" {
			return slicePollMeta{NextIntervalMs: max(uint32(activeJobLogPollMs), minMs), Reason: "awaiting_final_log"}, true
		}
		return slicePollMeta{Stopped: true, Reason: "terminal"}, true
	}

	if strings.HasPrefix(key, "run:") && strings.HasSuffix(key, ":jobs") {
		if activeFlag, ok := m["hasActiveChecks"].(bool); ok && activeFlag {
			return slicePollMeta{NextIntervalMs: max(uint32(activeChecksPollIntervalMs), minMs), Reason: "active_checks"}, true
		}
		statusStr := strings.ToLower(strings.TrimSpace(fmt.Sprint(m["status"])))
		if isCheckStatusActive(statusStr) {
			return slicePollMeta{NextIntervalMs: max(uint32(activeChecksPollIntervalMs), minMs), Reason: "active_checks"}, true
		}
		return slicePollMeta{Stopped: true, Reason: "terminal"}, true
	}

	if strings.HasPrefix(key, "pr:") && strings.HasSuffix(key, ":checks") {
		if activeFlag, ok := m["hasActiveChecks"].(bool); ok && activeFlag {
			return slicePollMeta{NextIntervalMs: max(uint32(activeChecksPollIntervalMs), minMs), Reason: "active_checks"}, true
		}
		if checks, ok := m["checks"].([]sliceWorkflowNode); ok {
			for _, run := range checks {
				if isCheckStatusActive(run.Status) {
					return slicePollMeta{NextIntervalMs: max(uint32(activeChecksPollIntervalMs), minMs), Reason: "active_checks"}, true
				}
			}
		}
		if checks, ok := m["checks"].([]ghCheckRun); ok {
			for _, run := range checks {
				st := strings.ToLower(strings.TrimSpace(run.Status))
				if st != "" && st != "completed" {
					return slicePollMeta{NextIntervalMs: max(uint32(activeChecksPollIntervalMs), minMs), Reason: "active_checks"}, true
				}
			}
		}
		stateStr := strings.ToLower(strings.TrimSpace(fmt.Sprint(m["state"])))
		if stateStr == "merged" || stateStr == "closed" {
			return slicePollMeta{Stopped: true, Reason: "terminal"}, true
		}
		return slicePollMeta{NextIntervalMs: max(uint32(defaultOpenEntityPollMs), minMs)}, true
	}

	stateStr := strings.ToLower(strings.TrimSpace(fmt.Sprint(m["state"])))
	if stateStr == "merged" || stateStr == "closed" {
		return slicePollMeta{Stopped: true, Reason: "terminal"}, true
	}
	return slicePollMeta{NextIntervalMs: max(uint32(defaultOpenEntityPollMs), minMs)}, true
}

func isPollableEntitySliceKey(key string) bool {
	if strings.HasPrefix(key, "issue:") && strings.HasSuffix(key, ":discussion") {
		return true
	}
	if strings.HasPrefix(key, "pr:") {
		if strings.HasSuffix(key, ":discussion") ||
			strings.HasSuffix(key, ":files") ||
			strings.HasSuffix(key, ":commits") ||
			strings.HasSuffix(key, ":checks") ||
			strings.Contains(key, ":check_log:") {
			return true
		}
	}
	if strings.HasPrefix(key, "run:") {
		if strings.HasSuffix(key, ":jobs") || strings.Contains(key, ":job_log:") {
			return true
		}
	}
	return false
}

type ghPRReviewProbeItem struct {
	ID    int64  `json:"id"`
	State string `json:"state"`
}

func (p *Plugin) fetchPullRequestReviewsProbe(ctx context.Context, host *pluginsdk.HostClient, owner, repo string, number int) ([]ghPRReviewProbeItem, error) {
	q := url.Values{}
	q.Set("per_page", "100")
	var reviews []ghPRReviewProbeItem
	if err := p.githubGetPath(ctx, host, buildRepoPath(owner, repo, fmt.Sprintf("/pulls/%d/reviews", number), q), &reviews); err != nil {
		return nil, err
	}
	return reviews, nil
}

// tryConditionalSliceRevalidate 执行有快照一致性守卫的条件探测：
//   - 仅当客户端 `known_etag` 与 Daemon 保存的当前切片快照精确匹配、所有依赖探针均命中真实上游 `304` 且 ETag 与快照依赖一致、
//     且未触达 GraphQL 低频兜底周期或节拍抬升时，才零 GraphQL 快速返回 `NotModified: true`；
//   - 任何不满足条件的情形均返回 `handled = false`，交由主路径重新构建并计算真实 SHA-256 切片 ETag。
func (p *Plugin) tryConditionalSliceRevalidate(
	ctx context.Context,
	host *pluginsdk.HostClient,
	loc, key, repoHint, knownETag, tokenFP string,
	hasToken bool,
	lazyTimeline bool,
	staleMs uint32,
) (*pluginv1.QueryDataResponse, bool, error) {
	if !isPollableEntitySliceKey(key) || knownETag == "" {
		return nil, false, nil
	}
	ghHost := p.resolveGitHubHost(ctx, host)
	now := time.Now()
	snapKey := p.sliceSnapshotKey(tokenFP, key, repoHint, lazyTimeline)
	snap, hasSnap := p.getSliceSnapshot(snapKey)

	// 匿名无 Token 态绝不发高频条件探针；让主路径在需更新时写入 stopped: true，或若快照已是匿名终态直接 NotModified。
	if !hasToken {
		if hasSnap && snap.SliceETag == knownETag && snap.PollMeta.Stopped && snap.PollMeta.Reason == "anonymous" {
			return &pluginv1.QueryDataResponse{
				NotModified:  true,
				Etag:         snap.SliceETag,
				StaleAfterMs: staleMs,
			}, true, nil
		}
		return nil, false, nil
	}

	// 命中同一 host + 凭据作用域限流冷却时，零发包直接返回受控冷却响应并附带服务端正向抖动等待时长。
	if cd, active := p.lookupActiveRateLimitCooldown(ghHost, tokenFP, now); active {
		waitMs := computePositiveJitteredWaitMs(cd.Until, now, key)
		return buildPollErrorQueryResponse(
			t(loc, "client.err_rate_limit", nil),
			&slicePollMeta{
				NextIntervalMs: waitMs,
				Reason:         firstNonEmpty(cd.Reason, "rate_limited"),
			},
		), true, nil
	}

	// 快照不存在或客户端持有的 ETag 与服务端当前快照不一致（例如已被他处更新为版本 B），严禁直接复用 304！
	if !hasSnap || snap.SliceETag != knownETag {
		return nil, false, nil
	}

	// pr:*:discussion 低频完整 GraphQL 聚合兜底周期到达：仅清 bundleCache 走 GraphQL 聚合，
	// 保留 REST /timeline 的 httpCache ETag 供下一次条件探针直接命中 304。
	if strings.HasPrefix(key, "pr:") && strings.HasSuffix(key, ":discussion") &&
		!snap.LastFullGraphQLAt.IsZero() && now.Sub(snap.LastFullGraphQLAt) >= prDiscussionGraphQLFallbackTTL {
		if target, num, ok := p.parsePRKeyForProbe(ctx, host, loc, key, repoHint); ok {
			p.invalidatePRBundle(ctx, host, target.Owner, target.Repo, num)
		}
		return nil, false, nil
	}

	probeCtx, tracker := withHTTPProbeTracker(withConditionalRevalidate(ctx))

	switch {
	case strings.HasPrefix(key, "issue:") && strings.HasSuffix(key, ":discussion"):
		target, num, ok := p.parseIssueKeyForProbe(ctx, host, loc, key, repoHint)
		if !ok || !snap.HasCompleteDeps {
			return nil, false, nil
		}
		if _, err := p.fetchIssue(probeCtx, host, target.Owner, target.Repo, num); err != nil {
			return nil, false, err
		}
		if snap.IssueTimelineDegraded {
			if _, err := p.fetchIssueComments(probeCtx, host, target.Owner, target.Repo, num, 50); err != nil {
				return nil, false, err
			}
		} else if snap.LazyTimeline {
			if _, err := p.fetchIssueTimelineFirstPage(probeCtx, host, target.Owner, target.Repo, num); err != nil {
				return nil, false, err
			}
		} else {
			if _, err := p.fetchIssueTimeline(probeCtx, host, target.Owner, target.Repo, num); err != nil {
				return nil, false, err
			}
		}
		resp, handled, fErr := p.finalizeProbeResult(snapKey, snap, tracker, staleMs)
		if !handled {
			// 仅当 /timeline 在本次探针未返回新鲜 200（可能 100→101 跨页页头陈旧）时才驱逐其软缓存，
			// 若探针本身刚拉回最新 200 OK，则保留供主路径直接命中软缓存避免同次查询双拉。
			if shouldInvalidateTimelineAfterProbe(tracker) {
				p.invalidateEntityTimelineHTTPCache(target.Owner, target.Repo, num)
			}
		}
		return resp, handled, fErr

	case strings.HasPrefix(key, "pr:") && strings.HasSuffix(key, ":discussion"):
		target, num, ok := p.parsePRKeyForProbe(ctx, host, loc, key, repoHint)
		if !ok {
			return nil, false, nil
		}
		pr, err := p.fetchPullRequest(probeCtx, host, target.Owner, target.Repo, num)
		if err != nil {
			return nil, false, err
		}
		reviews, rErr := p.fetchPullRequestReviewsProbe(probeCtx, host, target.Owner, target.Repo, num)
		if rErr != nil {
			return nil, false, rErr
		}
		var (
			probeComments     []ghIssueComment
			timelineTruncated bool
			timelineDegraded  = snap.IssueTimelineDegraded
		)
		if snap.IssueTimelineDegraded {
			comments, cErr := p.fetchIssueComments(probeCtx, host, target.Owner, target.Repo, num, 30)
			if cErr != nil {
				return nil, false, cErr
			}
			probeComments = comments
		} else {
			tlCtx, tlTracker := withHTTPProbeTracker(probeCtx)
			var (
				tlRes *ghTimelineResult
				tlErr error
			)
			if snap.LazyTimeline {
				tlRes, tlErr = p.fetchIssueTimelineFirstPage(tlCtx, host, target.Owner, target.Repo, num)
			} else {
				tlRes, tlErr = p.fetchIssueTimeline(tlCtx, host, target.Owner, target.Repo, num)
			}
			if tlErr == nil {
				tracker.mergeFrom(tlTracker)
				probeComments = tlRes.IssueComments
				timelineTruncated = tlRes.Truncated || tlRes.HasMore
			} else {
				var apiErr *githubAPIError
				if errors.As(tlErr, &apiErr) && (apiErr.StatusCode == http.StatusUnauthorized ||
					apiErr.StatusCode == http.StatusTooManyRequests ||
					(apiErr.StatusCode == http.StatusForbidden && apiErr.RateLimit == "0")) {
					return nil, false, tlErr
				}
				comments, cErr := p.fetchIssueComments(probeCtx, host, target.Owner, target.Repo, num, 30)
				if cErr != nil {
					return nil, false, cErr
				}
				probeComments = comments
				timelineDegraded = true
			}
		}

		// 若尚未建立 REST 依赖基线（首次 GraphQL 加载后的第一次条件探针），
		// 先按同口径字段比对快照是否完全一致；一致则建立依赖基线并免调 GraphQL 返回 NotModified。
		if !snap.HasCompleteDeps {
			if prMatchesDiscussionSnapshot(pr, probeComments, reviews, timelineTruncated, snap) {
				if deps, complete := tracker.depsMap(); complete {
					snap.Deps = deps
					snap.HasCompleteDeps = true
					snap.IssueTimelineDegraded = timelineDegraded
					snap.PRReviewCount = len(reviews)
					if len(reviews) > 0 {
						last := reviews[len(reviews)-1]
						snap.PRLastReviewID = last.ID
						snap.PRLastReviewState = strings.ToUpper(strings.TrimSpace(last.State))
					}
					p.putSliceSnapshot(snapKey, snap)
					return &pluginv1.QueryDataResponse{
						NotModified:  true,
						Etag:         snap.SliceETag,
						StaleAfterMs: staleMs,
					}, true, nil
				}
			}
			p.invalidatePRBundle(ctx, host, target.Owner, target.Repo, num)
			p.invalidateEntityTimelineHTTPCache(target.Owner, target.Repo, num)
			return nil, false, nil
		}

		resp, handled, fErr := p.finalizeProbeResult(snapKey, snap, tracker, staleMs)
		if !handled {
			p.invalidatePRBundle(ctx, host, target.Owner, target.Repo, num)
			if shouldInvalidateTimelineAfterProbe(tracker) {
				p.invalidateEntityTimelineHTTPCache(target.Owner, target.Repo, num)
			}
		}
		return resp, handled, fErr

	case strings.HasPrefix(key, "pr:") && strings.HasSuffix(key, ":files"):
		target, num, ok := p.parsePRKeyForProbe(ctx, host, loc, key, repoHint)
		if !ok || !snap.HasCompleteDeps {
			return nil, false, nil
		}
		if _, err := p.fetchPullRequest(probeCtx, host, target.Owner, target.Repo, num); err != nil {
			return nil, false, err
		}
		if _, _, err := p.fetchPullRequestFiles(probeCtx, host, target.Owner, target.Repo, num, maxPRFilesCount); err != nil {
			return nil, false, err
		}
		if _, err := p.fetchPullRequestReviewComments(probeCtx, host, target.Owner, target.Repo, num); err != nil {
			return nil, false, err
		}
		resp, handled, fErr := p.finalizeProbeResult(snapKey, snap, tracker, staleMs)
		if !handled {
			p.invalidatePRBundle(ctx, host, target.Owner, target.Repo, num)
		}
		return resp, handled, fErr

	case strings.HasPrefix(key, "pr:") && strings.HasSuffix(key, ":commits"):
		target, num, ok := p.parsePRKeyForProbe(ctx, host, loc, key, repoHint)
		if !ok || !snap.HasCompleteDeps {
			return nil, false, nil
		}
		if _, err := p.fetchPullRequest(probeCtx, host, target.Owner, target.Repo, num); err != nil {
			return nil, false, err
		}
		if _, err := p.fetchPullRequestCommits(probeCtx, host, target.Owner, target.Repo, num, 50); err != nil {
			return nil, false, err
		}
		return p.finalizeProbeResult(snapKey, snap, tracker, staleMs)

	case strings.HasPrefix(key, "pr:") && strings.HasSuffix(key, ":checks"):
		target, num, ok := p.parsePRKeyForProbe(ctx, host, loc, key, repoHint)
		if !ok || !snap.HasCompleteDeps {
			return nil, false, nil
		}
		// 运行中的检查流水线需要实时刷新 Actions Job 步骤进度与日志就绪状态，交由主路径走各子端点 ETag 条件探测。
		if snap.PollMeta.Reason == "active_checks" {
			return nil, false, nil
		}
		pr, err := p.fetchPullRequest(probeCtx, host, target.Owner, target.Repo, num)
		if err != nil {
			return nil, false, err
		}
		ref := firstNonEmpty(strings.TrimSpace(pr.Head.SHA), strings.TrimSpace(pr.Head.Ref))
		if ref != "" {
			if _, cErr := p.fetchCheckRuns(probeCtx, host, target.Owner, target.Repo, ref); cErr != nil {
				var apiErr *githubAPIError
				if !(errors.As(cErr, &apiErr) && apiErr.StatusCode == http.StatusForbidden && apiErr.RateLimit != "0") {
					return nil, false, cErr
				}
				return nil, false, nil
			}
		}
		return p.finalizeProbeResult(snapKey, snap, tracker, staleMs)
	}

	return nil, false, nil
}

func prMatchesDiscussionSnapshot(
	pr *ghPullRequest,
	comments []ghIssueComment,
	reviews []ghPRReviewProbeItem,
	timelineTruncated bool,
	snap cachedSliceSnapshot,
) bool {
	if pr == nil {
		return false
	}
	if snap.PRState != "" && prDisplayState(pr) != snap.PRState {
		return false
	}
	if snap.PRUpdatedAt != "" && strings.TrimSpace(pr.UpdatedAt) != snap.PRUpdatedAt {
		return false
	}
	if snap.PRTitle != "" && strings.TrimSpace(pr.Title) != snap.PRTitle {
		return false
	}
	if snap.HeadSHA != "" && strings.TrimSpace(pr.Head.SHA) != "" && strings.TrimSpace(pr.Head.SHA) != snap.HeadSHA {
		return false
	}
	// GitHub 异步计算 mergeable 不会改变 pr.updated_at：当快照记录为 UNKNOWN 而探针已算出明确结果，或合并状态变更时主动重拉。
	if pr.Mergeable != nil {
		probeMergeable := "CONFLICTING"
		if *pr.Mergeable {
			probeMergeable = "MERGEABLE"
		}
		if snap.PRMergeable != "" && !strings.EqualFold(snap.PRMergeable, probeMergeable) {
			return false
		}
	}
	if probeState := strings.ToUpper(strings.TrimSpace(pr.MergeableState)); probeState != "" && snap.PRMergeStateStatus != "" && !strings.EqualFold(snap.PRMergeStateStatus, probeState) {
		return false
	}
	if snap.HasSnapshotBaseline {
		if !timelineTruncated && snap.PRCommentCount < 30 {
			if len(comments) != snap.PRCommentCount {
				return false
			}
			if snap.PRCommentCount > 0 && snap.PRLastCommentID > 0 {
				if len(comments) == 0 || comments[len(comments)-1].ID != snap.PRLastCommentID {
					return false
				}
			}
		} else if timelineTruncated {
			if snap.PRCommentCount == 0 && (len(comments) > 0 || pr.Comments > 0) {
				return false
			}
			if snap.PRCommentCount > 0 && pr.Comments > 0 && pr.Comments != snap.PRCommentCount {
				return false
			}
			if len(comments) > 0 && snap.PRLastCommentID > 0 && comments[len(comments)-1].ID != snap.PRLastCommentID {
				return false
			}
		}
		if snap.PRReviewCount < 100 {
			if len(reviews) != snap.PRReviewCount {
				return false
			}
			if snap.PRReviewCount > 0 {
				if len(reviews) == 0 {
					return false
				}
				last := reviews[len(reviews)-1]
				if snap.PRLastReviewID > 0 && last.ID != snap.PRLastReviewID {
					return false
				}
				if snap.PRLastReviewState != "" && !strings.EqualFold(strings.TrimSpace(last.State), snap.PRLastReviewState) {
					return false
				}
			}
		}
		return true
	}
	if snap.PRCommentCount > 0 && len(comments) != snap.PRCommentCount {
		return false
	}
	if snap.PRLastCommentID > 0 {
		if len(comments) == 0 || comments[len(comments)-1].ID != snap.PRLastCommentID {
			return false
		}
	}
	if snap.PRReviewCount > 0 && len(reviews) != snap.PRReviewCount {
		return false
	}
	return true
}

func (p *Plugin) finalizeProbeResult(snapKey string, snap cachedSliceSnapshot, tracker *httpProbeTracker, staleMs uint32) (*pluginv1.QueryDataResponse, bool, error) {
	recs := tracker.snapshot()
	if len(recs) == 0 || len(snap.Deps) == 0 || len(recs) != len(snap.Deps) {
		return nil, false, nil
	}
	for _, r := range recs {
		if r.Outcome != httpOutcomeUpstream304 || r.ETag == "" {
			return nil, false, nil
		}
		expectedETag, ok := snap.Deps[r.CacheKey]
		if !ok || expectedETag != r.ETag {
			return nil, false, nil
		}
	}
	// 若上游通过 X-Poll-Interval 抬高了最小间隔，则交由主路径重新输出含更新后 _pollMeta 的载荷。
	if pollSec := tracker.maxPollIntervalSec(); pollSec > 0 && uint32(pollSec)*1000 > snap.PollMeta.NextIntervalMs {
		return nil, false, nil
	}
	p.putSliceSnapshot(snapKey, snap)
	return &pluginv1.QueryDataResponse{
		NotModified:  true,
		Etag:         snap.SliceETag,
		StaleAfterMs: staleMs,
	}, true, nil
}

func (p *Plugin) parsePRKeyForProbe(ctx context.Context, host *pluginsdk.HostClient, loc, key, repoHint string) (resolvedRepo, int, bool) {
	rest := strings.TrimPrefix(key, "pr:")
	idx := strings.LastIndexByte(rest, ':')
	if idx <= 0 {
		return resolvedRepo{}, 0, false
	}
	targetPart := rest[:idx]
	if repoHint != "" && !strings.Contains(targetPart, "#") {
		targetPart = repoHint + "#" + targetPart
	}
	target, num, err := p.parseRepoAndNumberSpec(ctx, host, loc, targetPart)
	if err != nil || num <= 0 {
		return resolvedRepo{}, 0, false
	}
	return target, num, true
}

func (p *Plugin) parseIssueKeyForProbe(ctx context.Context, host *pluginsdk.HostClient, loc, key, repoHint string) (resolvedRepo, int, bool) {
	rest := strings.TrimPrefix(key, "issue:")
	idx := strings.LastIndexByte(rest, ':')
	if idx <= 0 {
		return resolvedRepo{}, 0, false
	}
	targetPart := rest[:idx]
	if repoHint != "" && !strings.Contains(targetPart, "#") {
		targetPart = repoHint + "#" + targetPart
	}
	target, num, err := p.parseRepoAndNumberSpec(ctx, host, loc, targetPart)
	if err != nil || num <= 0 {
		return resolvedRepo{}, 0, false
	}
	return target, num, true
}

func parsePollIntervalHeader(headers http.Header) int {
	if headers == nil {
		return 0
	}
	if sec, err := strconv.Atoi(strings.TrimSpace(headers.Get("X-Poll-Interval"))); err == nil && sec > 0 {
		return sec
	}
	return 0
}

// shouldInvalidateTimelineAfterProbe 判断本次条件探针中 `/timeline` 是否需要被驱逐：
// 若探针刚收到 `/timeline` 的新鲜 200 OK，则无需驱逐（主路径直接复用刚落盘缓存，避免单次更新双拉）；
// 若 `/timeline` 仅命中 304/软缓存而实体已变更（如 100 → 101 跨页导致 page=1 陈旧），则需驱逐确保尾页完整。
func shouldInvalidateTimelineAfterProbe(tracker *httpProbeTracker) bool {
	if tracker == nil {
		return true
	}
	sawTimeline := false
	sawTimeline200 := false
	for _, r := range tracker.snapshot() {
		if strings.Contains(strings.ToLower(r.URL), "/timeline") {
			sawTimeline = true
			if r.Outcome == httpOutcomeUpstream200 {
				sawTimeline200 = true
			}
		}
	}
	return !sawTimeline || !sawTimeline200
}

func buildPollErrorQueryResponse(errMsg string, meta *slicePollMeta) *pluginv1.QueryDataResponse {
	resp := &pluginv1.QueryDataResponse{
		ErrorMessage: errMsg,
	}
	if meta != nil {
		if raw, err := json.Marshal(map[string]any{"_pollMeta": meta}); err == nil {
			resp.PayloadJson = string(raw)
		}
	}
	return resp
}

// buildQueryErrorResponse 构造带轮询控制元信息的错误响应：
// - 401 鉴权失效附带 `_pollMeta.stopped=true(unauthorized)`，促使前台立即停轮询并提示重登；
// - 命中主/次级限流冷却附带 `_pollMeta.nextIntervalMs`（正向抖动且 >= 服务端 Retry-After/Reset），确保前端退避不早于服务端要求。
func (p *Plugin) buildQueryErrorResponse(ghHost, tokenFP, key string, err error) *pluginv1.QueryDataResponse {
	if err == nil {
		return &pluginv1.QueryDataResponse{}
	}
	var meta *slicePollMeta
	if isPollableEntitySliceKey(key) {
		var apiErr *githubAPIError
		if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusUnauthorized {
			meta = &slicePollMeta{
				Stopped: true,
				Reason:  "unauthorized",
			}
		} else if cd, active := p.lookupActiveRateLimitCooldown(ghHost, tokenFP, time.Now()); active {
			meta = &slicePollMeta{
				NextIntervalMs: computePositiveJitteredWaitMs(cd.Until, time.Now(), key),
				Reason:         firstNonEmpty(cd.Reason, "rate_limited"),
			}
		}
	}
	return buildPollErrorQueryResponse(err.Error(), meta)
}
