package usage

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/protobuf/proto"
)

// 编译期契约断言：确保 [QuotaManager] 完整实现 [contracts.QuotaObserver]。
var _ contracts.QuotaObserver = (*QuotaManager)(nil)

// ==============================
// 导出依赖配置、错误类型与冷却规则
// ==============================

// ManagerDeps 汇聚构建 [QuotaManager] 所需的外部协作者与时钟参数。
//
// 所有函数回调与 [ManagerDeps.Store] 均为可选（nil 安全），便于单测或离线降级场景按需注入。
type ManagerDeps struct {
	// Store 负责本地用量回合聚合与脱敏配额缓存落盘；为 nil 时仅使用内存缓存。
	Store contracts.UsageStore
	// ListHarnesses 返回当前节点已知智能体列表及其认证状态。
	ListHarnesses func(ctx context.Context) []*corev1.HarnessInfo
	// ProbeProvider 对指定 providerID 执行一次只读上游订阅配额探测。
	ProbeProvider func(ctx context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error)
	// IsBambooConfigured 返回内生 Bamboo 是否已配置任意可用服务商凭据。
	IsBambooConfigured func(ctx context.Context) bool
	// OnThreshold 在窗口首次跨越 85%（warning）或 95%（critical）阈值时触发；
	// [QuotaManager] 严格保证在释放内部互斥锁后调用（incidents/0012）。
	OnThreshold func(ev contracts.QuotaThresholdEvent)
	// Now 提供可注入的当前时钟，为 nil 时默认使用 [time.Now]。
	Now func() time.Time
	// DefaultTTL 控制总览自动懒刷新的缓存有效期，<= 0 时默认 5 分钟。
	DefaultTTL time.Duration
}

// RateLimitError 表示上游配额端点返回 HTTP 429 限流响应，供外部探针向 [QuotaManager] 传递退避信号。
type RateLimitError struct {
	// RetryAfter 为上游响应头指定的建议等待时长；<= 0 时启用 5m → 15m → 30m 指数退避。
	RetryAfter time.Duration
	// DiagnosticCode 为供 L3 技术详情展示的安全诊断码（默认 "UPSTREAM_429"）。
	DiagnosticCode string
	// Message 为可选的用户可读说明，落库与外发前会再次经过 [SanitizeText] 清洗。
	Message string
}

// Error 返回经 [SanitizeText] 清洗后的限流错误描述，确保日志输出不含明文凭据。
func (e *RateLimitError) Error() string {
	if e == nil {
		return "upstream rate limited"
	}
	msg := SanitizeText(strings.TrimSpace(e.Message))
	code := SanitizeText(strings.TrimSpace(e.DiagnosticCode))
	if msg != "" {
		return msg
	}
	if code != "" {
		return fmt.Sprintf("upstream rate limited (%s)", code)
	}
	return "upstream rate limited"
}

// AuthExpiredError 表示本地智能体凭据缺失、失效或被上游以 401/403 拒绝。
type AuthExpiredError struct {
	// DiagnosticCode 为供 L3 技术详情展示的安全诊断码（默认 "AUTH_EXPIRED"）。
	DiagnosticCode string
	// Message 为可选的用户可读说明，落库与外发前会再次经过 [SanitizeText] 清洗。
	Message string
}

// Error 返回经 [SanitizeText] 清洗后的鉴权失效错误描述。
func (e *AuthExpiredError) Error() string {
	if e == nil {
		return "provider authentication expired"
	}
	msg := SanitizeText(strings.TrimSpace(e.Message))
	code := SanitizeText(strings.TrimSpace(e.DiagnosticCode))
	if msg != "" {
		return msg
	}
	if code != "" {
		return fmt.Sprintf("provider authentication expired (%s)", code)
	}
	return "provider authentication expired"
}

// MinCooldownForProvider 返回指定智能体主动上游探测的硬性最小冷却间隔（design/0056 §二.3.1）。
//
//   - "codex"：30s（复用本机 app-server JSON-RPC）
//   - "claude-code"：180s（严防 Anthropic OAuth Usage 429）
//   - "antigravity" / "gemini" / "copilot" 及其他默认：120s
func MinCooldownForProvider(providerID string) time.Duration {
	switch normalizeProviderID(providerID) {
	case "codex":
		return 30 * time.Second
	case "claude-code":
		return 180 * time.Second
	case "antigravity", "gemini", "copilot":
		return 120 * time.Second
	default:
		return 120 * time.Second
	}
}

// ==============================
// 导出配额调度管理器与核心方法
// ==============================

// QuotaManager 协调多智能体实时订阅配额缓存、防 429 三重护栏、本地台账视图装配与跨阈值预警通知。
type QuotaManager struct {
	deps       ManagerDeps
	defaultTTL time.Duration

	mu       sync.Mutex
	cache    map[string]*cachedProviderState
	inflight map[string]*inflightProbe
	notified map[thresholdKey]bool
}

// NewQuotaManager 构造一个新的 [QuotaManager] 实例并应用默认值（Now 默认 [time.Now]，DefaultTTL 默认 5m）。
func NewQuotaManager(deps ManagerDeps) *QuotaManager {
	if deps.Now == nil {
		deps.Now = time.Now
	}
	ttl := deps.DefaultTTL
	if ttl <= 0 {
		ttl = defaultSnapshotTTL
	}
	return &QuotaManager{
		deps:       deps,
		defaultTTL: ttl,
		cache:      make(map[string]*cachedProviderState),
		inflight:   make(map[string]*inflightProbe),
		notified:   make(map[thresholdKey]bool),
	}
}

// LoadCache 从 [ManagerDeps.Store] 加载已落盘的脱敏配额快照并还原冷却时间戳至内存缓存。
//
// 当 Store 为 nil 时直接返回 nil；单条损坏的缓存二进制记录会被跳过而不会阻塞整体启动。
func (m *QuotaManager) LoadCache(ctx context.Context) error {
	if m == nil || m.deps.Store == nil {
		return nil
	}
	entries, err := m.deps.Store.ListQuotaCache(ctx)
	if err != nil {
		return err
	}
	now := m.now()

	m.mu.Lock()
	defer m.mu.Unlock()

	for _, entry := range entries {
		pid := normalizeProviderID(entry.ProviderID)
		if pid == "" || len(entry.SnapshotProto) == 0 {
			continue
		}
		var raw corev1.ProviderQuotaSnapshot
		if err := proto.Unmarshal(entry.SnapshotProto, &raw); err != nil {
			continue
		}
		clean := SanitizeSnapshot(&raw)
		if clean == nil {
			continue
		}
		clean.ProviderId = pid
		if entry.FetchedAtUnixMs > clean.FetchedAtUnixMs {
			clean.FetchedAtUnixMs = entry.FetchedAtUnixMs
		}
		if entry.CooldownUntilUnixMs > clean.CooldownUntilUnixMs {
			clean.CooldownUntilUnixMs = entry.CooldownUntilUnixMs
		}
		ApplyWindowPacing(clean, now)
		m.cache[pid] = &cachedProviderState{
			snapshot:            clean,
			fetchedAtUnixMs:     clean.FetchedAtUnixMs,
			cooldownUntilUnixMs: clean.CooldownUntilUnixMs,
		}
	}
	return nil
}

// RecordObserved 接收活跃会话旁路捕获的实时配额快照（实现 [contracts.QuotaObserver]）。
//
// 执行顺序：先脱敏并补齐默认来源（"live_stream"）与窗口节奏，随后在锁内更新内存缓存并采集
// 跨 85%/95% 阈值告警事件，最后在释放锁之后写入 [ManagerDeps.Store] 并触发 [ManagerDeps.OnThreshold]。
func (m *QuotaManager) RecordObserved(ctx context.Context, providerID string, snapshot *corev1.ProviderQuotaSnapshot) {
	if m == nil || snapshot == nil {
		return
	}
	pid := normalizeProviderID(providerID)
	if pid == "" {
		pid = normalizeProviderID(snapshot.GetProviderId())
	}
	if pid == "" {
		return
	}

	now := m.now()
	nowMs := now.UnixMilli()
	clean := SanitizeSnapshot(snapshot)
	if clean == nil {
		return
	}
	clean.ProviderId = pid
	if strings.TrimSpace(clean.DataSource) == "" {
		clean.DataSource = "live_stream"
	}
	if clean.FetchedAtUnixMs == 0 {
		clean.FetchedAtUnixMs = nowMs
	}
	if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSPECIFIED {
		clean.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK
	}
	if clean.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_UNSPECIFIED {
		clean.SupportKind = defaultSupportKind(pid)
	}
	meta := defaultProviderMeta(pid)
	applyMetaDefaults(clean, meta)
	ApplyWindowPacing(clean, now)

	var (
		entry  contracts.UsageQuotaCacheEntry
		hasRow bool
		events []contracts.QuotaThresholdEvent
	)

	m.mu.Lock()
	if prev := m.cache[pid]; prev != nil && prev.snapshot != nil {
		mergePreservedMeta(clean, prev.snapshot)
		if prev.cooldownUntilUnixMs > clean.CooldownUntilUnixMs {
			clean.CooldownUntilUnixMs = prev.cooldownUntilUnixMs
		}
	}
	state := &cachedProviderState{
		snapshot:            cloneSnapshot(clean),
		fetchedAtUnixMs:     clean.FetchedAtUnixMs,
		cooldownUntilUnixMs: clean.CooldownUntilUnixMs,
		consecutive429:      0,
	}
	if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED {
		if prev := m.cache[pid]; prev != nil {
			state.consecutive429 = prev.consecutive429
		}
	}
	m.cache[pid] = state
	events = m.collectThresholdEventsLocked(pid, clean)
	entry, hasRow = buildCacheEntry(pid, clean, nowMs)
	m.mu.Unlock()

	if hasRow {
		m.persistCacheEntry(ctx, entry)
	}
	m.dispatchThresholdEvents(events)
}

// GetOverview 聚合已登录/已配置智能体的实时订阅配额与本地 SQLite 消耗统计（design/0056 §二.2）。
//
// 对已登录且支持实时订阅额度的智能体（codex / claude-code / antigravity / gemini / copilot），
// 当缓存缺失或超过 [ManagerDeps.DefaultTTL] 且已过冷却期时，并发触发受单飞与冷却保护的按需刷新；
// 对 Bamboo 与无上游配额接口的助手诚实返回 PAY_AS_YOU_GO / LOCAL_ONLY 且零伪造窗口。
func (m *QuotaManager) GetOverview(ctx context.Context, req *corev1.GetUsageOverviewRequest) (*corev1.GetUsageOverviewResponse, error) {
	if req == nil {
		req = &corev1.GetUsageOverviewRequest{}
	}
	now := m.now()
	nowMs := now.UnixMilli()
	sinceUnixMs := resolveSinceUnixMs(req.GetRange(), now)

	var agg *contracts.UsageOverviewAggregation
	if m.deps.Store != nil {
		var err error
		agg, err = m.deps.Store.QueryUsageOverview(ctx, sinceUnixMs, req.GetTzOffsetMinutes())
		if err != nil {
			return nil, err
		}
	}

	harnesses := m.listHarnesses(ctx)
	bambooConfigured := m.isBambooConfigured(ctx)

	metaByID := make(map[string]providerMeta, len(harnesses)+4)
	included := make(map[string]bool)
	signedInMap := make(map[string]bool)
	var (
		unsignedCount uint32
		liveEligible  []string
	)

	for _, h := range harnesses {
		if h == nil {
			continue
		}
		pid := normalizeProviderID(h.GetId())
		if pid == "" {
			continue
		}
		meta := metaFromHarnessInfo(pid, h)
		metaByID[pid] = meta

		isBamboo := pid == "bamboo" || h.GetKind() == corev1.HarnessKind_HARNESS_KIND_BAMBOO
		signedIn := h.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED || (isBamboo && bambooConfigured)
		hasLocal := hasProviderLocalUsage(agg, pid)
		signedInMap[pid] = signedIn

		if signedIn || hasLocal {
			included[pid] = true
			if signedIn && !isBamboo && isLivePlanProvider(pid) {
				liveEligible = append(liveEligible, pid)
			}
		} else {
			unsignedCount++
			if req.GetIncludeUnsignedProviders() {
				included[pid] = true
			}
		}
	}

	if bambooConfigured {
		if _, ok := metaByID["bamboo"]; !ok {
			meta := defaultProviderMeta("bamboo")
			meta.AuthState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
			metaByID["bamboo"] = meta
		}
		included["bamboo"] = true
		signedInMap["bamboo"] = true
	}

	if agg != nil {
		for rawPID := range agg.ByProvider {
			pid := normalizeProviderID(rawPID)
			if pid == "" {
				continue
			}
			if _, ok := metaByID[pid]; !ok {
				metaByID[pid] = defaultProviderMeta(pid)
			}
			included[pid] = true
		}
	}

	// 当未注入 ListHarnesses 时，允许已观测缓存中的智能体出现在总览中，便于最小化单测或纯被动模式。
	if m.deps.ListHarnesses == nil {
		m.mu.Lock()
		for pid := range m.cache {
			if _, ok := metaByID[pid]; !ok {
				metaByID[pid] = defaultProviderMeta(pid)
			}
			included[pid] = true
			if isLivePlanProvider(pid) {
				signedInMap[pid] = true
			}
		}
		m.mu.Unlock()
	}

	// 对过期且未处于冷却期的已登录实时订阅智能体执行有界并发懒刷新。
	if m.deps.ProbeProvider != nil && len(liveEligible) > 0 {
		var toRefresh []string
		m.mu.Lock()
		for _, pid := range liveEligible {
			if m.needsAutoRefreshLocked(pid, nowMs) {
				toRefresh = append(toRefresh, pid)
			}
		}
		m.mu.Unlock()

		if len(toRefresh) > 0 {
			m.refreshProvidersBounded(ctx, toRefresh, metaByID, false)
		}
	}

	providers := make([]*corev1.ProviderQuotaSnapshot, 0, len(included))
	for pid := range included {
		meta := resolveMeta(pid, metaByID)
		snap := m.buildOverviewSnapshot(pid, meta, signedInMap[pid], now)
		if agg != nil {
			if totals := lookupProviderTotals(agg.ByProvider, pid); totals != nil {
				snap.RangeLocalUsage = cloneUsageMetrics(totals.Usage)
				snap.RangeTurnCount = totals.TurnCount
				snap.RangeSessionCount = totals.SessionCount
			}
		}
		providers = append(providers, snap)
	}
	sortProviderSnapshots(providers)

	summary := &corev1.UsageLocalSummary{Total: &corev1.UsageMetrics{}}
	var (
		dailyBuckets []*corev1.UsageDailyBucket
		topModels    []*corev1.ModelUsageRow
		topProjects  []*corev1.ProjectUsageRow
	)
	if agg != nil {
		if agg.Summary != nil {
			if cloned, ok := proto.Clone(agg.Summary).(*corev1.UsageLocalSummary); ok && cloned != nil {
				summary = cloned
			}
		}
		dailyBuckets = cloneDailyBuckets(agg.DailyBuckets)
		topModels = enrichModelRows(agg.TopModels, metaByID)
		topProjects = cloneProjectRows(agg.TopProjects)
	}

	return &corev1.GetUsageOverviewResponse{
		Providers:             providers,
		UnsignedProviderCount: unsignedCount,
		LocalSummary:          summary,
		DailyBuckets:          dailyBuckets,
		TopModels:             topModels,
		TopProjects:           topProjects,
		GeneratedAtUnixMs:     nowMs,
	}, nil
}

// Refresh 对指定或全部已登录实时订阅智能体执行受控刷新，强制实施单飞合并、分引擎硬冷却与 429 退避。
//
// 即使 req.Force 为 true，依然严格遵守每引擎最小冷却与 429 Retry-After 退避窗口，处于冷却期内的
// 目标直接返回缓存快照并累加 SkippedCooldownCount。当上游返回 429 或瞬时错误时保留既有窗口不清空卡片。
func (m *QuotaManager) Refresh(ctx context.Context, req *corev1.RefreshProviderQuotaRequest) (*corev1.RefreshProviderQuotaResponse, error) {
	if req == nil {
		req = &corev1.RefreshProviderQuotaRequest{}
	}
	harnesses := m.listHarnesses(ctx)
	metaByID := make(map[string]providerMeta, len(harnesses)+2)
	for _, h := range harnesses {
		if h == nil {
			continue
		}
		if pid := normalizeProviderID(h.GetId()); pid != "" {
			metaByID[pid] = metaFromHarnessInfo(pid, h)
		}
	}

	targetID := normalizeProviderID(req.GetProviderId())
	var targets []string
	if targetID != "" {
		targets = []string{targetID}
	} else {
		seen := make(map[string]bool)
		for _, h := range harnesses {
			if h == nil {
				continue
			}
			pid := normalizeProviderID(h.GetId())
			if pid == "" || seen[pid] {
				continue
			}
			if h.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED && isLivePlanProvider(pid) {
				seen[pid] = true
				targets = append(targets, pid)
			}
		}
		if m.deps.ListHarnesses == nil {
			m.mu.Lock()
			for pid := range m.cache {
				if !seen[pid] && isLivePlanProvider(pid) {
					seen[pid] = true
					targets = append(targets, pid)
				}
			}
			m.mu.Unlock()
		}
	}

	results := m.refreshProvidersBounded(ctx, targets, metaByID, req.GetForce())

	resp := &corev1.RefreshProviderQuotaResponse{
		Providers: make([]*corev1.ProviderQuotaSnapshot, 0, len(results)),
	}
	for _, res := range results {
		if res.snapshot != nil {
			resp.Providers = append(resp.Providers, res.snapshot)
		}
		if res.refreshed {
			resp.RefreshedCount++
		}
		if res.skippedCooldown {
			resp.SkippedCooldownCount++
		}
	}
	sortProviderSnapshots(resp.Providers)
	return resp, nil
}

// GetProviderDetail 返回单个智能体的脱敏配额快照及指定时间范围内的模型分布、高消耗会话与每日趋势。
//
// 当 req 为 nil 或 ProviderId 为空时返回 [contracts.ErrInvalidArgument]。
func (m *QuotaManager) GetProviderDetail(ctx context.Context, req *corev1.GetProviderUsageDetailRequest) (*corev1.GetProviderUsageDetailResponse, error) {
	if req == nil || normalizeProviderID(req.GetProviderId()) == "" {
		return nil, fmt.Errorf("%w: provider_id is required", contracts.ErrInvalidArgument)
	}
	pid := normalizeProviderID(req.GetProviderId())
	now := m.now()
	sinceUnixMs := resolveSinceUnixMs(req.GetRange(), now)

	harnesses := m.listHarnesses(ctx)
	metaByID := make(map[string]providerMeta, len(harnesses)+1)
	signedIn := false
	for _, h := range harnesses {
		if h == nil {
			continue
		}
		hid := normalizeProviderID(h.GetId())
		if hid == "" {
			continue
		}
		metaByID[hid] = metaFromHarnessInfo(hid, h)
		if hid == pid && h.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED {
			signedIn = true
		}
	}
	if pid == "bamboo" && m.isBambooConfigured(ctx) {
		signedIn = true
	}

	meta := resolveMeta(pid, metaByID)
	snap := m.buildOverviewSnapshot(pid, meta, signedIn, now)

	var (
		models       []*corev1.ModelUsageRow
		topSessions  []*corev1.TopUsageSessionRow
		dailyBuckets []*corev1.UsageDailyBucket
	)
	if m.deps.Store != nil {
		detail, err := m.deps.Store.QueryProviderUsageDetail(ctx, pid, sinceUnixMs, req.GetTzOffsetMinutes())
		if err != nil {
			return nil, err
		}
		if detail != nil {
			if detail.RangeTotals != nil {
				snap.RangeLocalUsage = cloneUsageMetrics(detail.RangeTotals.Usage)
				snap.RangeTurnCount = detail.RangeTotals.TurnCount
				snap.RangeSessionCount = detail.RangeTotals.SessionCount
			}
			models = enrichModelRows(detail.Models, metaByID)
			topSessions = cloneTopSessions(detail.TopSessions)
			dailyBuckets = cloneDailyBuckets(detail.DailyBuckets)
		}
	}

	return &corev1.GetProviderUsageDetailResponse{
		Snapshot:     snap,
		Models:       models,
		TopSessions:  topSessions,
		DailyBuckets: dailyBuckets,
	}, nil
}

// ==============================
// 私有状态结构、刷新调度与辅助函数
// ==============================

const (
	defaultSnapshotTTL  = 5 * time.Minute
	maxConcurrentProbes = 4
)

type cachedProviderState struct {
	snapshot            *corev1.ProviderQuotaSnapshot
	fetchedAtUnixMs     int64
	cooldownUntilUnixMs int64
	consecutive429      int
}

type inflightProbe struct {
	done            chan struct{}
	snapshot        *corev1.ProviderQuotaSnapshot
	refreshed       bool
	skippedCooldown bool
}

type thresholdKey struct {
	providerID     string
	windowID       string
	resetsAtUnixMs int64
	level          string
}

type providerMeta struct {
	ProviderID  string
	DisplayName string
	IconKey     string
	HarnessKind corev1.HarnessKind
	AuthState   corev1.HarnessAuthState
}

type refreshOutcome struct {
	snapshot        *corev1.ProviderQuotaSnapshot
	refreshed       bool
	skippedCooldown bool
}

func (m *QuotaManager) now() time.Time {
	if m != nil && m.deps.Now != nil {
		return m.deps.Now()
	}
	return time.Now()
}

func (m *QuotaManager) listHarnesses(ctx context.Context) []*corev1.HarnessInfo {
	if m == nil || m.deps.ListHarnesses == nil {
		return nil
	}
	return m.deps.ListHarnesses(ctx)
}

func (m *QuotaManager) isBambooConfigured(ctx context.Context) bool {
	if m == nil || m.deps.IsBambooConfigured == nil {
		return false
	}
	return m.deps.IsBambooConfigured(ctx)
}

func (m *QuotaManager) needsAutoRefreshLocked(pid string, nowMs int64) bool {
	state := m.cache[pid]
	if state == nil || state.snapshot == nil {
		return true
	}
	if state.cooldownUntilUnixMs > nowMs {
		return false
	}
	if state.fetchedAtUnixMs <= 0 {
		return true
	}
	return nowMs-state.fetchedAtUnixMs >= m.defaultTTL.Milliseconds()
}

func (m *QuotaManager) refreshProvidersBounded(
	ctx context.Context,
	targets []string,
	metaByID map[string]providerMeta,
	force bool,
) []refreshOutcome {
	if len(targets) == 0 {
		return nil
	}
	results := make([]refreshOutcome, len(targets))
	if len(targets) == 1 {
		pid := targets[0]
		results[0] = m.refreshSingleProvider(ctx, pid, resolveMeta(pid, metaByID), force)
		return results
	}

	sem := make(chan struct{}, maxConcurrentProbes)
	var wg sync.WaitGroup
	for i, pid := range targets {
		wg.Add(1)
		go func(idx int, providerID string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results[idx] = m.refreshSingleProvider(ctx, providerID, resolveMeta(providerID, metaByID), force)
		}(i, pid)
	}
	wg.Wait()
	return results
}

func (m *QuotaManager) refreshSingleProvider(
	ctx context.Context,
	pid string,
	meta providerMeta,
	force bool,
) refreshOutcome {
	now := m.now()
	nowMs := now.UnixMilli()

	// Bamboo 与非实时订阅引擎绝不触发上游探测，直接返回诚实降级快照（零伪造窗口）。
	if pid == "bamboo" || meta.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		return refreshOutcome{snapshot: buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO)}
	}
	if !isLivePlanProvider(pid) {
		return refreshOutcome{snapshot: buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY)}
	}

	m.mu.Lock()
	// 护栏 1：singleflight 并发合并，已有在途探测则直接复用结果。
	if existing, ok := m.inflight[pid]; ok {
		m.mu.Unlock()
		select {
		case <-existing.done:
			snap := cloneSnapshot(existing.snapshot)
			if snap == nil {
				snap = m.snapshotOrFallback(pid, meta, now)
			}
			return refreshOutcome{
				snapshot:        snap,
				refreshed:       existing.refreshed,
				skippedCooldown: existing.skippedCooldown,
			}
		case <-ctx.Done():
			return refreshOutcome{snapshot: m.snapshotOrFallback(pid, meta, now)}
		}
	}

	// 护栏 2：分引擎硬冷却与 429 退避窗口检查（即使 force=true 亦严守硬冷却）。
	state := m.cache[pid]
	if state != nil && state.snapshot != nil {
		if state.cooldownUntilUnixMs > nowMs {
			snap := cloneSnapshot(state.snapshot)
			if snap.CooldownUntilUnixMs < state.cooldownUntilUnixMs {
				snap.CooldownUntilUnixMs = state.cooldownUntilUnixMs
			}
			applyMetaDefaults(snap, meta)
			ApplyWindowPacing(snap, now)
			m.mu.Unlock()
			return refreshOutcome{snapshot: snap, skippedCooldown: true}
		}
		// 非强制刷新下，若刚通过被动流获得新鲜快照且距今不足最小冷却期，也直接命中缓存。
		if !force && state.fetchedAtUnixMs > 0 &&
			state.snapshot.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK &&
			nowMs-state.fetchedAtUnixMs < MinCooldownForProvider(pid).Milliseconds() {
			snap := cloneSnapshot(state.snapshot)
			applyMetaDefaults(snap, meta)
			ApplyWindowPacing(snap, now)
			m.mu.Unlock()
			return refreshOutcome{snapshot: snap, skippedCooldown: true}
		}
	}

	if m.deps.ProbeProvider == nil {
		snap := m.snapshotOrFallbackLocked(pid, meta, now)
		m.mu.Unlock()
		return refreshOutcome{snapshot: snap}
	}

	call := &inflightProbe{done: make(chan struct{})}
	m.inflight[pid] = call
	m.mu.Unlock()

	completed := false
	defer func() {
		if !completed {
			m.mu.Lock()
			if m.inflight[pid] == call {
				delete(m.inflight, pid)
			}
			m.mu.Unlock()
			close(call.done)
		}
	}()

	// 执行上游只读探测（全程不持锁）。
	probed, err := m.deps.ProbeProvider(ctx, pid)
	finishNow := m.now()
	finishMs := finishNow.UnixMilli()

	var (
		finalSnap *corev1.ProviderQuotaSnapshot
		refreshed bool
		entry     contracts.UsageQuotaCacheEntry
		hasEntry  bool
		events    []contracts.QuotaThresholdEvent
	)

	m.mu.Lock()
	prev := m.cache[pid]
	minCooldownMs := MinCooldownForProvider(pid).Milliseconds()

	switch {
	case err == nil && probed != nil:
		clean := SanitizeSnapshot(probed)
		clean.ProviderId = pid
		applyMetaDefaults(clean, meta)
		if prev != nil && prev.snapshot != nil {
			mergePreservedMeta(clean, prev.snapshot)
		}
		if clean.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_UNSPECIFIED {
			clean.SupportKind = corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN
		}
		if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSPECIFIED {
			if clean.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO ||
				clean.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY {
				clean.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED
			} else {
				clean.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK
			}
		}
		if clean.FetchedAtUnixMs == 0 {
			clean.FetchedAtUnixMs = finishMs
		}
		cooldownUntil := finishMs + minCooldownMs
		if clean.CooldownUntilUnixMs < cooldownUntil {
			clean.CooldownUntilUnixMs = cooldownUntil
		}
		ApplyWindowPacing(clean, finishNow)

		m.cache[pid] = &cachedProviderState{
			snapshot:            cloneSnapshot(clean),
			fetchedAtUnixMs:     clean.FetchedAtUnixMs,
			cooldownUntilUnixMs: clean.CooldownUntilUnixMs,
			consecutive429:      0,
		}
		events = m.collectThresholdEventsLocked(pid, clean)
		entry, hasEntry = buildCacheEntry(pid, clean, finishMs)
		finalSnap = clean
		refreshed = true

	case err != nil:
		finalSnap, entry, hasEntry = m.handleProbeErrorLocked(pid, meta, prev, err, finishNow, finishMs, minCooldownMs)

	default:
		// ProbeProvider 返回 (nil, nil) 时保留既有缓存并施加最小冷却，避免空转。
		base := cloneOrBaseSnapshot(pid, meta, prev, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN)
		if prev == nil || prev.snapshot == nil {
			base.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE
		}
		base.CooldownUntilUnixMs = finishMs + minCooldownMs
		ApplyWindowPacing(base, finishNow)
		m.cache[pid] = &cachedProviderState{
			snapshot:            cloneSnapshot(base),
			fetchedAtUnixMs:     base.FetchedAtUnixMs,
			cooldownUntilUnixMs: base.CooldownUntilUnixMs,
		}
		entry, hasEntry = buildCacheEntry(pid, base, finishMs)
		finalSnap = base
	}

	call.snapshot = cloneSnapshot(finalSnap)
	call.refreshed = refreshed
	delete(m.inflight, pid)
	m.mu.Unlock()

	// 锁外落盘脱敏缓存与派发阈值告警，再唤醒所有等待该单飞调用的 goroutine。
	if hasEntry {
		m.persistCacheEntry(ctx, entry)
	}
	m.dispatchThresholdEvents(events)
	completed = true
	close(call.done)

	return refreshOutcome{
		snapshot:  cloneSnapshot(finalSnap),
		refreshed: refreshed,
	}
}

func (m *QuotaManager) handleProbeErrorLocked(
	pid string,
	meta providerMeta,
	prev *cachedProviderState,
	err error,
	now time.Time,
	nowMs int64,
	minCooldownMs int64,
) (*corev1.ProviderQuotaSnapshot, contracts.UsageQuotaCacheEntry, bool) {
	var (
		rlErr   *RateLimitError
		authErr *AuthExpiredError
	)

	switch {
	case errors.As(err, &rlErr):
		consecutive := 1
		if prev != nil {
			consecutive = prev.consecutive429 + 1
		}
		backoff := backoffDuration429(rlErr.RetryAfter, consecutive)
		cooldownUntil := nowMs + backoff.Milliseconds()

		// 严格保留既有缓存快照与窗口，绝不清空卡片！
		snap := cloneOrBaseSnapshot(pid, meta, prev, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN)
		snap.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED
		snap.CooldownUntilUnixMs = cooldownUntil
		code := SanitizeText(strings.TrimSpace(rlErr.DiagnosticCode))
		if code == "" {
			code = "UPSTREAM_429"
		}
		snap.DiagnosticCode = code
		msg := SanitizeText(strings.TrimSpace(rlErr.Message))
		if msg == "" {
			msg = "查询过于频繁，已保留上次记录，请稍后再试"
		}
		snap.StatusMessage = msg
		snap = SanitizeSnapshot(snap)
		ApplyWindowPacing(snap, now)

		m.cache[pid] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     snap.FetchedAtUnixMs,
			cooldownUntilUnixMs: cooldownUntil,
			consecutive429:      consecutive,
		}
		entry, ok := buildCacheEntry(pid, snap, nowMs)
		return snap, entry, ok

	case errors.As(err, &authErr):
		cooldownUntil := nowMs + minCooldownMs
		snap := cloneOrBaseSnapshot(pid, meta, prev, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN)
		snap.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED
		snap.CooldownUntilUnixMs = cooldownUntil
		code := SanitizeText(strings.TrimSpace(authErr.DiagnosticCode))
		if code == "" {
			code = "AUTH_EXPIRED"
		}
		snap.DiagnosticCode = code
		msg := SanitizeText(strings.TrimSpace(authErr.Message))
		if msg == "" {
			msg = "登录状态已失效，请重新登录后查看额度"
		}
		snap.StatusMessage = msg
		snap = SanitizeSnapshot(snap)
		ApplyWindowPacing(snap, now)

		m.cache[pid] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     snap.FetchedAtUnixMs,
			cooldownUntilUnixMs: cooldownUntil,
		}
		entry, ok := buildCacheEntry(pid, snap, nowMs)
		return snap, entry, ok

	case errors.Is(err, contracts.ErrQuotaUnsupported):
		cooldownUntil := nowMs + minCooldownMs
		supportKind := corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY
		if prev != nil && prev.snapshot != nil && prev.snapshot.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO {
			supportKind = corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO
		}
		snap := buildDegradedSnapshot(pid, meta, supportKind)
		snap.CooldownUntilUnixMs = cooldownUntil
		snap.DiagnosticCode = "QUOTA_UNSUPPORTED"
		snap = SanitizeSnapshot(snap)

		m.cache[pid] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     nowMs,
			cooldownUntilUnixMs: cooldownUntil,
		}
		entry, ok := buildCacheEntry(pid, snap, nowMs)
		return snap, entry, ok

	default:
		cooldownUntil := nowMs + minCooldownMs
		hasPrev := prev != nil && prev.snapshot != nil
		snap := cloneOrBaseSnapshot(pid, meta, prev, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN)
		if hasPrev {
			// 瞬时失败保留既有窗口并置为 STALE，绝不清空卡片。
			snap.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_STALE
		} else {
			snap.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE
		}
		snap.CooldownUntilUnixMs = cooldownUntil
		snap.DiagnosticCode = "PROBE_FAILED"
		snap.StatusMessage = SanitizeText(err.Error())
		snap = SanitizeSnapshot(snap)
		ApplyWindowPacing(snap, now)

		consecutive := 0
		if prev != nil {
			consecutive = prev.consecutive429
		}
		m.cache[pid] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     snap.FetchedAtUnixMs,
			cooldownUntilUnixMs: cooldownUntil,
			consecutive429:      consecutive,
		}
		entry, ok := buildCacheEntry(pid, snap, nowMs)
		return snap, entry, ok
	}
}

func (m *QuotaManager) collectThresholdEventsLocked(pid string, snap *corev1.ProviderQuotaSnapshot) []contracts.QuotaThresholdEvent {
	if snap == nil || len(snap.Windows) == 0 {
		return nil
	}
	displayName := snap.DisplayName
	if displayName == "" {
		displayName = defaultProviderMeta(pid).DisplayName
	}

	var events []contracts.QuotaThresholdEvent
	for _, w := range snap.Windows {
		if w == nil {
			continue
		}
		wid := strings.TrimSpace(w.WindowId)
		if wid == "" {
			wid = strings.TrimSpace(w.Label)
		}
		if wid == "" {
			continue
		}

		// 当该窗口进入新重置周期时，清理旧周期的去重键以控制内存占用。
		if w.ResetsAtUnixMs > 0 {
			for k := range m.notified {
				if k.providerID == pid && k.windowID == wid && k.resetsAtUnixMs != w.ResetsAtUnixMs {
					delete(m.notified, k)
				}
			}
		}

		switch {
		case w.UsedPercent >= 95:
			key := thresholdKey{
				providerID:     pid,
				windowID:       wid,
				resetsAtUnixMs: w.ResetsAtUnixMs,
				level:          "critical",
			}
			if !m.notified[key] {
				m.notified[key] = true
				// 达到 critical 后同时标记同周期 warning，避免后续数值波动倒退补发低级告警。
				m.notified[thresholdKey{
					providerID:     pid,
					windowID:       wid,
					resetsAtUnixMs: w.ResetsAtUnixMs,
					level:          "warning",
				}] = true
				events = append(events, contracts.QuotaThresholdEvent{
					ProviderID:     pid,
					DisplayName:    displayName,
					WindowID:       wid,
					UsedPercent:    w.UsedPercent,
					ResetsAtUnixMs: w.ResetsAtUnixMs,
					Level:          "critical",
				})
			}
		case w.UsedPercent >= 85:
			key := thresholdKey{
				providerID:     pid,
				windowID:       wid,
				resetsAtUnixMs: w.ResetsAtUnixMs,
				level:          "warning",
			}
			if !m.notified[key] {
				m.notified[key] = true
				events = append(events, contracts.QuotaThresholdEvent{
					ProviderID:     pid,
					DisplayName:    displayName,
					WindowID:       wid,
					UsedPercent:    w.UsedPercent,
					ResetsAtUnixMs: w.ResetsAtUnixMs,
					Level:          "warning",
				})
			}
		}
	}
	return events
}

func (m *QuotaManager) dispatchThresholdEvents(events []contracts.QuotaThresholdEvent) {
	if m.deps.OnThreshold == nil || len(events) == 0 {
		return
	}
	for _, ev := range events {
		m.deps.OnThreshold(ev)
	}
}

func (m *QuotaManager) persistCacheEntry(ctx context.Context, entry contracts.UsageQuotaCacheEntry) {
	if m.deps.Store == nil {
		return
	}
	_ = m.deps.Store.UpsertQuotaCache(ctx, entry)
}

func (m *QuotaManager) buildOverviewSnapshot(pid string, meta providerMeta, signedIn bool, now time.Time) *corev1.ProviderQuotaSnapshot {
	if pid == "bamboo" || meta.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		return buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO)
	}

	m.mu.Lock()
	state := m.cache[pid]
	var cached *corev1.ProviderQuotaSnapshot
	if state != nil && state.snapshot != nil {
		cached = SanitizeSnapshot(state.snapshot)
		if cached != nil && state.cooldownUntilUnixMs > cached.CooldownUntilUnixMs {
			cached.CooldownUntilUnixMs = state.cooldownUntilUnixMs
		}
	}
	m.mu.Unlock()

	if cached != nil {
		applyMetaDefaults(cached, meta)
		if meta.AuthState != corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED {
			cached.AuthState = meta.AuthState
		}
		ApplyWindowPacing(cached, now)
		return cached
	}

	if isLivePlanProvider(pid) && signedIn {
		snap := &corev1.ProviderQuotaSnapshot{
			ProviderId:  pid,
			HarnessKind: meta.HarnessKind,
			DisplayName: meta.DisplayName,
			IconKey:     meta.IconKey,
			AuthState:   meta.AuthState,
			SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
		}
		return SanitizeSnapshot(snap)
	}

	return buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY)
}

func (m *QuotaManager) snapshotOrFallback(pid string, meta providerMeta, now time.Time) *corev1.ProviderQuotaSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotOrFallbackLocked(pid, meta, now)
}

func (m *QuotaManager) snapshotOrFallbackLocked(pid string, meta providerMeta, now time.Time) *corev1.ProviderQuotaSnapshot {
	if state := m.cache[pid]; state != nil && state.snapshot != nil {
		snap := SanitizeSnapshot(state.snapshot)
		applyMetaDefaults(snap, meta)
		ApplyWindowPacing(snap, now)
		return snap
	}
	if pid == "bamboo" || meta.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		return buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO)
	}
	if isLivePlanProvider(pid) {
		return SanitizeSnapshot(&corev1.ProviderQuotaSnapshot{
			ProviderId:  pid,
			HarnessKind: meta.HarnessKind,
			DisplayName: meta.DisplayName,
			IconKey:     meta.IconKey,
			AuthState:   meta.AuthState,
			SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
		})
	}
	return buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY)
}

func backoffDuration429(retryAfter time.Duration, consecutive int) time.Duration {
	if retryAfter > 0 {
		return retryAfter
	}
	switch {
	case consecutive <= 1:
		return 5 * time.Minute
	case consecutive == 2:
		return 15 * time.Minute
	default:
		return 30 * time.Minute
	}
}

func buildCacheEntry(pid string, snap *corev1.ProviderQuotaSnapshot, nowMs int64) (contracts.UsageQuotaCacheEntry, bool) {
	if snap == nil {
		return contracts.UsageQuotaCacheEntry{}, false
	}
	clean := SanitizeSnapshot(snap)
	raw, err := proto.Marshal(clean)
	if err != nil {
		return contracts.UsageQuotaCacheEntry{}, false
	}
	return contracts.UsageQuotaCacheEntry{
		ProviderID:          pid,
		SnapshotProto:       raw,
		FetchedAtUnixMs:     clean.FetchedAtUnixMs,
		CooldownUntilUnixMs: clean.CooldownUntilUnixMs,
		UpdatedUnixMs:       nowMs,
	}, true
}

func buildDegradedSnapshot(pid string, meta providerMeta, kind corev1.QuotaSupportKind) *corev1.ProviderQuotaSnapshot {
	return SanitizeSnapshot(&corev1.ProviderQuotaSnapshot{
		ProviderId:  pid,
		HarnessKind: meta.HarnessKind,
		DisplayName: meta.DisplayName,
		IconKey:     meta.IconKey,
		AuthState:   meta.AuthState,
		SupportKind: kind,
		FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSUPPORTED,
		DataSource:  "local",
	})
}

func cloneOrBaseSnapshot(
	pid string,
	meta providerMeta,
	prev *cachedProviderState,
	defaultKind corev1.QuotaSupportKind,
) *corev1.ProviderQuotaSnapshot {
	if prev != nil && prev.snapshot != nil {
		snap := cloneSnapshot(prev.snapshot)
		applyMetaDefaults(snap, meta)
		return snap
	}
	return &corev1.ProviderQuotaSnapshot{
		ProviderId:  pid,
		HarnessKind: meta.HarnessKind,
		DisplayName: meta.DisplayName,
		IconKey:     meta.IconKey,
		AuthState:   meta.AuthState,
		SupportKind: defaultKind,
	}
}

func cloneSnapshot(in *corev1.ProviderQuotaSnapshot) *corev1.ProviderQuotaSnapshot {
	if in == nil {
		return nil
	}
	out, _ := proto.Clone(in).(*corev1.ProviderQuotaSnapshot)
	return out
}

func cloneUsageMetrics(in *corev1.UsageMetrics) *corev1.UsageMetrics {
	if in == nil {
		return nil
	}
	out, _ := proto.Clone(in).(*corev1.UsageMetrics)
	return out
}

func cloneDailyBuckets(in []*corev1.UsageDailyBucket) []*corev1.UsageDailyBucket {
	if len(in) == 0 {
		return nil
	}
	out := make([]*corev1.UsageDailyBucket, 0, len(in))
	for _, b := range in {
		if b == nil {
			continue
		}
		if cloned, ok := proto.Clone(b).(*corev1.UsageDailyBucket); ok && cloned != nil {
			out = append(out, cloned)
		}
	}
	return out
}

func cloneProjectRows(in []*corev1.ProjectUsageRow) []*corev1.ProjectUsageRow {
	if len(in) == 0 {
		return nil
	}
	out := make([]*corev1.ProjectUsageRow, 0, len(in))
	for _, row := range in {
		if row == nil {
			continue
		}
		if cloned, ok := proto.Clone(row).(*corev1.ProjectUsageRow); ok && cloned != nil {
			out = append(out, cloned)
		}
	}
	return out
}

func cloneTopSessions(in []*corev1.TopUsageSessionRow) []*corev1.TopUsageSessionRow {
	if len(in) == 0 {
		return nil
	}
	out := make([]*corev1.TopUsageSessionRow, 0, len(in))
	for _, row := range in {
		if row == nil {
			continue
		}
		if cloned, ok := proto.Clone(row).(*corev1.TopUsageSessionRow); ok && cloned != nil {
			out = append(out, cloned)
		}
	}
	return out
}

func enrichModelRows(in []*corev1.ModelUsageRow, metaByID map[string]providerMeta) []*corev1.ModelUsageRow {
	if len(in) == 0 {
		return nil
	}
	out := make([]*corev1.ModelUsageRow, 0, len(in))
	for _, row := range in {
		if row == nil {
			continue
		}
		cloned, ok := proto.Clone(row).(*corev1.ModelUsageRow)
		if !ok || cloned == nil {
			continue
		}
		pid := normalizeProviderID(cloned.ProviderId)
		if pid != "" {
			meta := resolveMeta(pid, metaByID)
			if strings.TrimSpace(cloned.ProviderDisplayName) == "" {
				cloned.ProviderDisplayName = meta.DisplayName
			}
			if strings.TrimSpace(cloned.IconKey) == "" {
				cloned.IconKey = meta.IconKey
			}
		}
		out = append(out, cloned)
	}
	return out
}

func resolveSinceUnixMs(r corev1.UsageTimeRange, now time.Time) int64 {
	switch r {
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_30D:
		return now.Add(-30 * 24 * time.Hour).UnixMilli()
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_ALL:
		return 0
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_7D, corev1.UsageTimeRange_USAGE_TIME_RANGE_UNSPECIFIED:
		return now.Add(-7 * 24 * time.Hour).UnixMilli()
	default:
		return now.Add(-7 * 24 * time.Hour).UnixMilli()
	}
}

func normalizeProviderID(id string) string {
	return strings.ToLower(strings.TrimSpace(id))
}

func isLivePlanProvider(pid string) bool {
	switch normalizeProviderID(pid) {
	case "codex", "claude-code", "antigravity", "gemini", "copilot":
		return true
	default:
		return false
	}
}

func defaultSupportKind(pid string) corev1.QuotaSupportKind {
	switch normalizeProviderID(pid) {
	case "bamboo":
		return corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO
	case "codex", "claude-code", "antigravity", "gemini", "copilot":
		return corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN
	default:
		return corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY
	}
}

func defaultProviderMeta(pid string) providerMeta {
	norm := normalizeProviderID(pid)
	switch norm {
	case "codex":
		return providerMeta{
			ProviderID:  "codex",
			DisplayName: "Codex",
			IconKey:     "codex",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CODEX,
		}
	case "claude-code":
		return providerMeta{
			ProviderID:  "claude-code",
			DisplayName: "Claude Code",
			IconKey:     "claude-code",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_CLAUDE_CODE,
		}
	case "antigravity":
		return providerMeta{
			ProviderID:  "antigravity",
			DisplayName: "Antigravity",
			IconKey:     "antigravity",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ANTIGRAVITY,
		}
	case "gemini":
		return providerMeta{
			ProviderID:  "gemini",
			DisplayName: "Gemini CLI",
			IconKey:     "gemini",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
		}
	case "copilot":
		return providerMeta{
			ProviderID:  "copilot",
			DisplayName: "GitHub Copilot",
			IconKey:     "githubcopilot",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
		}
	case "bamboo":
		return providerMeta{
			ProviderID:  "bamboo",
			DisplayName: "Bamboo",
			IconKey:     "bamboo",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_BAMBOO,
		}
	case "pi":
		return providerMeta{
			ProviderID:  "pi",
			DisplayName: "Pi",
			IconKey:     "pi",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_PI,
		}
	default:
		return providerMeta{
			ProviderID:  norm,
			DisplayName: norm,
			IconKey:     norm,
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
		}
	}
}

func metaFromHarnessInfo(pid string, h *corev1.HarnessInfo) providerMeta {
	meta := defaultProviderMeta(pid)
	if h == nil {
		return meta
	}
	if name := strings.TrimSpace(h.GetDisplayName()); name != "" {
		meta.DisplayName = name
	}
	if icon := strings.TrimSpace(h.GetIconKey()); icon != "" {
		meta.IconKey = icon
	}
	if h.GetKind() != corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		meta.HarnessKind = h.GetKind()
	}
	if h.GetAuthState() != corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED {
		meta.AuthState = h.GetAuthState()
	}
	return meta
}

func resolveMeta(pid string, metaByID map[string]providerMeta) providerMeta {
	if meta, ok := metaByID[pid]; ok {
		return meta
	}
	return defaultProviderMeta(pid)
}

func applyMetaDefaults(snap *corev1.ProviderQuotaSnapshot, meta providerMeta) {
	if snap == nil {
		return
	}
	if snap.ProviderId == "" {
		snap.ProviderId = meta.ProviderID
	}
	if snap.DisplayName == "" {
		snap.DisplayName = meta.DisplayName
	}
	if snap.IconKey == "" {
		snap.IconKey = meta.IconKey
	}
	if snap.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		snap.HarnessKind = meta.HarnessKind
	}
	if snap.AuthState == corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED {
		snap.AuthState = meta.AuthState
	}
}

func mergePreservedMeta(dst *corev1.ProviderQuotaSnapshot, prev *corev1.ProviderQuotaSnapshot) {
	if dst == nil || prev == nil {
		return
	}
	if dst.PlanLabel == "" {
		dst.PlanLabel = prev.PlanLabel
	}
	if dst.MaskedAccount == "" {
		dst.MaskedAccount = prev.MaskedAccount
	}
	if dst.DisplayName == "" {
		dst.DisplayName = prev.DisplayName
	}
	if dst.IconKey == "" {
		dst.IconKey = prev.IconKey
	}
	if dst.HarnessKind == corev1.HarnessKind_HARNESS_KIND_UNSPECIFIED {
		dst.HarnessKind = prev.HarnessKind
	}
	if dst.AuthState == corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED {
		dst.AuthState = prev.AuthState
	}
}

func hasProviderLocalUsage(agg *contracts.UsageOverviewAggregation, pid string) bool {
	totals := lookupProviderTotals(aggByProvider(agg), pid)
	if totals == nil {
		return false
	}
	if totals.TurnCount > 0 || totals.SessionCount > 0 {
		return true
	}
	if u := totals.Usage; u != nil {
		return u.InputTokens > 0 || u.OutputTokens > 0 || u.CacheReadTokens > 0 || u.CacheWriteTokens > 0 || u.ThoughtTokens > 0 || u.CostUsd > 0
	}
	return false
}

func aggByProvider(agg *contracts.UsageOverviewAggregation) map[string]*contracts.UsageProviderRangeTotals {
	if agg == nil {
		return nil
	}
	return agg.ByProvider
}

func lookupProviderTotals(byProvider map[string]*contracts.UsageProviderRangeTotals, pid string) *contracts.UsageProviderRangeTotals {
	if len(byProvider) == 0 {
		return nil
	}
	if totals, ok := byProvider[pid]; ok {
		return totals
	}
	for k, v := range byProvider {
		if normalizeProviderID(k) == pid {
			return v
		}
	}
	return nil
}

func supportKindRank(k corev1.QuotaSupportKind) int {
	switch k {
	case corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN:
		return 0
	case corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO:
		return 1
	case corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY:
		return 2
	default:
		return 3
	}
}

func sortProviderSnapshots(snaps []*corev1.ProviderQuotaSnapshot) {
	sort.SliceStable(snaps, func(i, j int) bool {
		ri := supportKindRank(snaps[i].GetSupportKind())
		rj := supportKindRank(snaps[j].GetSupportKind())
		if ri != rj {
			return ri < rj
		}
		return snaps[i].GetProviderId() < snaps[j].GetProviderId()
	})
}
