package usage

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	// ProbeProvider 对指定 providerID 的默认账号执行一次只读上游订阅配额探测（兼容旧单账号调用）。
	ProbeProvider func(ctx context.Context, providerID string) (*corev1.ProviderQuotaSnapshot, error)
	// ProbeAccount 对指定 (providerID, accountID) 执行一次只读上游订阅配额探测（design/0068，优先于 ProbeProvider）。
	ProbeAccount func(ctx context.Context, providerID, accountID string) (*corev1.ProviderQuotaSnapshot, error)
	// IsBambooConfigured 返回内生 Bamboo 是否已配置任意可用服务商凭据。
	IsBambooConfigured func(ctx context.Context) bool
	// OnThreshold 在窗口首次跨越 85%（warning）或 95%（critical）阈值时触发；
	// [QuotaManager] 严格保证在释放内部互斥锁后调用（incidents/0012）。
	OnThreshold func(ev contracts.QuotaThresholdEvent)
	// Now 提供可注入的当前时钟，为 nil 时默认使用 [time.Now]。
	Now func() time.Time
	// Sleep 提供可注入的错峰等待函数（在释放内部锁后调用，支持 ctx 取消）；为 nil 时使用 time.NewTimer。
	Sleep func(ctx context.Context, d time.Duration) error
	// JitterRand 提供可注入的错峰随机抖动生成器；为 nil 时使用 crypto/rand。
	JitterRand func(max time.Duration) time.Duration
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

// DefaultAutoRefreshInterval 定义守护进程后台周期性自动刷新已登录智能体订阅额度的默认间隔（30 分钟）。
const DefaultAutoRefreshInterval = 30 * time.Minute

// MinCooldownForProvider 返回指定智能体主动上游探测的硬性最小冷却间隔：
//   - "codex"：30s（复用本机 app-server JSON-RPC）
//   - 其余实时订阅引擎（"claude-code" / "antigravity" / "gemini" / "copilot" / "grok" 等）：60s
//     （确保超过 1 分钟后支持用户手动点击刷新，遇上游 HTTP 429 时仍强制启用 5m → 15m → 30m 指数退避）。
func MinCooldownForProvider(providerID string) time.Duration {
	switch normalizeProviderID(providerID) {
	case "codex":
		return 30 * time.Second
	case "grok", "claude-code", "antigravity", "gemini", "copilot":
		return 60 * time.Second
	default:
		return 60 * time.Second
	}
}

// ==============================
// 导出配额调度管理器与核心方法
// ==============================

// QuotaManager 协调多智能体实时订阅配额缓存、防 429 三重护栏、本地台账视图装配与跨阈值预警通知。
type QuotaManager struct {
	deps       ManagerDeps
	defaultTTL time.Duration

	mu                   sync.Mutex
	cache                map[string]*cachedProviderState // 按 accountScopeKey(providerID, accountID) 索引
	inflight             map[string]*inflightProbe       // 按 accountScopeKey(providerID, accountID) 索引
	notified             map[thresholdKey]bool
	identityEpochs       map[string]uint64 // 按 accountScopeKey(providerID, accountID) 索引
	providerBackoffUntil map[string]int64  // 按 providerID 索引的同引擎 429 共享退避截止时间戳（Unix ms）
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
		deps:                 deps,
		defaultTTL:           ttl,
		cache:                make(map[string]*cachedProviderState),
		inflight:             make(map[string]*inflightProbe),
		notified:             make(map[thresholdKey]bool),
		identityEpochs:       make(map[string]uint64),
		providerBackoffUntil: make(map[string]int64),
	}
}

// StartAutoRefresh 启动守护进程后台周期性配额自动刷新协程（默认每 30 分钟一次），
// 返回幂等停止函数；当 ctx 取消或调用停止函数时立即终止当前探测并等待协程干净退出。
// 每轮刷新使用 Force=false，自动遵守单飞合并、同引擎错峰抖动、DefaultTTL（5 分钟）与 429 退避保护。
func (m *QuotaManager) StartAutoRefresh(ctx context.Context, interval time.Duration) func() {
	if m == nil {
		return func() {}
	}
	if interval <= 0 {
		interval = DefaultAutoRefreshInterval
	}
	if ctx == nil {
		ctx = context.Background()
	}
	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				tickCtx, tickCancel := context.WithTimeout(loopCtx, 60*time.Second)
				_, _ = m.Refresh(tickCtx, &corev1.RefreshProviderQuotaRequest{Force: false})
				tickCancel()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

// InvalidateProvider 在账号退出、切换或认证上下文变更时立即清空指定助手（默认账号）的内存快照、
// 在途单飞与历史阈值去重键，并推进身份代次使迟到回包无法回写（design/0066 §工作方式.3）。
func (m *QuotaManager) InvalidateProvider(ctx context.Context, providerID string) {
	m.InvalidateAccount(ctx, providerID, contracts.DefaultHarnessAccountID)
}

// InvalidateAccount 仅精准清空指定 (providerID, accountID) 的内存快照、在途单飞与阈值去重键，
// 绝不波及同引擎其他账号的缓存状态（design/0068）。
func (m *QuotaManager) InvalidateAccount(ctx context.Context, providerID, accountID string) {
	if m == nil {
		return
	}
	pid := normalizeProviderID(providerID)
	if pid == "" {
		return
	}
	aid := contracts.NormalizeAccountID(accountID)
	scopeKey := accountScopeKey(pid, aid)
	nowMs := m.now().UnixMilli()

	m.mu.Lock()
	m.identityEpochs[scopeKey]++
	delete(m.cache, scopeKey)
	delete(m.inflight, scopeKey)
	m.clearNotifiedForScopeLocked(pid, aid)
	entry, hasEntry := buildCacheEntry(pid, aid, &corev1.ProviderQuotaSnapshot{
		ProviderId:      pid,
		AccountId:       aid,
		SupportKind:     defaultSupportKind(pid),
		FetchStatus:     corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
		AuthState:       corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
		FetchedAtUnixMs: 0,
		WindowsComplete: proto.Bool(false),
	}, nowMs)
	m.mu.Unlock()

	if hasEntry {
		m.persistCacheEntry(ctx, entry)
	}
}

// RemoveAccount 在删除非默认托管账号后彻底回收其内存配额缓存、阈值去重键与持久化缓存行（design/0068）。
func (m *QuotaManager) RemoveAccount(ctx context.Context, providerID, accountID string) {
	if m == nil {
		return
	}
	pid := normalizeProviderID(providerID)
	if pid == "" {
		return
	}
	aid := contracts.NormalizeAccountID(accountID)
	scopeKey := accountScopeKey(pid, aid)

	m.mu.Lock()
	m.identityEpochs[scopeKey]++
	delete(m.cache, scopeKey)
	delete(m.inflight, scopeKey)
	m.clearNotifiedForScopeLocked(pid, aid)
	m.mu.Unlock()

	if acctStore, ok := m.deps.Store.(contracts.AccountUsageStore); ok && acctStore != nil {
		_ = acctStore.DeleteQuotaCache(ctx, pid, aid)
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
		aid := contracts.NormalizeAccountID(entry.AccountID)
		var raw corev1.ProviderQuotaSnapshot
		if err := proto.Unmarshal(entry.SnapshotProto, &raw); err != nil {
			continue
		}
		clean := SanitizeSnapshot(&raw)
		if clean == nil {
			continue
		}
		clean.ProviderId = pid
		if strings.TrimSpace(clean.AccountId) == "" {
			clean.AccountId = aid
		} else {
			aid = contracts.NormalizeAccountID(clean.AccountId)
			clean.AccountId = aid
		}
		scopeKey := accountScopeKey(pid, aid)
		if entry.FetchedAtUnixMs > clean.FetchedAtUnixMs {
			clean.FetchedAtUnixMs = entry.FetchedAtUnixMs
		}
		if entry.CooldownUntilUnixMs > clean.CooldownUntilUnixMs {
			clean.CooldownUntilUnixMs = entry.CooldownUntilUnixMs
		}
		// 丢弃无效窗口，并为无归属历史快照阻断错误展示（仅保留冷却时间戳，绝不展示无法验证账号归属的旧余量）。
		if validWins, dropped := sanitizeValidWindows(clean.Windows, clean.FetchedAtUnixMs); true {
			clean.Windows = validWins
			if dropped {
				clean.WindowsComplete = proto.Bool(false)
			}
		}
		if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED {
			clean.Windows = nil
			clean.ExtraUsage = nil
		}
		ApplyWindowPacing(clean, now)
		m.cache[scopeKey] = &cachedProviderState{
			snapshot:            clean,
			fetchedAtUnixMs:     clean.FetchedAtUnixMs,
			cooldownUntilUnixMs: clean.CooldownUntilUnixMs,
			identityEpoch:       m.identityEpochs[scopeKey],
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
	aid := contracts.NormalizeAccountID(clean.GetAccountId())
	clean.AccountId = aid
	scopeKey := accountScopeKey(pid, aid)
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
	validWins, hadInvalid := sanitizeValidWindows(clean.Windows, clean.FetchedAtUnixMs)
	clean.Windows = validWins
	isPartialPatch := clean.WindowsComplete != nil && !*clean.WindowsComplete
	if hadInvalid {
		clean.WindowsComplete = proto.Bool(false)
	}

	var (
		entry  contracts.UsageQuotaCacheEntry
		hasRow bool
		events []contracts.QuotaThresholdEvent
	)

	m.mu.Lock()
	prev := m.cache[scopeKey]
	accountChanged := prev != nil && prev.snapshot != nil && isAccountIdentityChanged(prev.snapshot, clean)
	if accountChanged {
		m.identityEpochs[scopeKey]++
		m.clearNotifiedForScopeLocked(pid, aid)
		prev = nil
	}
	epoch := m.identityEpochs[scopeKey]

	if prev != nil && prev.snapshot != nil {
		mergePreservedMeta(clean, prev.snapshot)
		if isPartialPatch {
			clean.Windows = mergeQuotaWindows(prev.snapshot.Windows, clean.Windows)
			if !hadInvalid && prev.snapshot.WindowsComplete != nil && *prev.snapshot.WindowsComplete {
				clean.WindowsComplete = proto.Bool(true)
			}
		} else {
			m.pruneNotifiedMissingWindowsLocked(pid, aid, epoch, clean.Windows)
		}
		// 被动推送绝不延长既有主动探测硬冷却，也不缩短尚未过期的冷却窗口。
		if prev.cooldownUntilUnixMs > clean.CooldownUntilUnixMs {
			clean.CooldownUntilUnixMs = prev.cooldownUntilUnixMs
		}
	}
	ApplyWindowPacing(clean, now)

	state := &cachedProviderState{
		snapshot:            cloneSnapshot(clean),
		fetchedAtUnixMs:     clean.FetchedAtUnixMs,
		cooldownUntilUnixMs: clean.CooldownUntilUnixMs,
		consecutive429:      0,
		identityEpoch:       epoch,
	}
	if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED && prev != nil {
		state.consecutive429 = prev.consecutive429
	}
	m.cache[scopeKey] = state
	events = m.collectThresholdEventsLocked(pid, aid, epoch, clean)
	entry, hasRow = buildCacheEntry(pid, aid, clean, nowMs)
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
	bounds := resolveUsageWindowBounds(req.GetRange(), now, req.GetTzOffsetMinutes())

	var agg *contracts.UsageOverviewAggregation
	if m.deps.Store != nil {
		var err error
		if winStore, ok := m.deps.Store.(contracts.WindowedUsageStore); ok && winStore != nil {
			agg, err = winStore.QueryUsageOverviewWindow(ctx, bounds, req.GetTzOffsetMinutes())
		} else {
			agg, err = m.deps.Store.QueryUsageOverview(ctx, bounds.SinceUnixMs, req.GetTzOffsetMinutes())
		}
		if err != nil {
			return nil, err
		}
	}

	harnesses := m.listHarnesses(ctx)
	bambooConfigured := m.isBambooConfigured(ctx)

	metaByID := make(map[string]providerMeta, len(harnesses)+4)
	includedTargets := make(map[string]accountTarget) // key: accountScopeKey(pid, aid)
	candidateOnly := make(map[string]accountTarget)
	var (
		unsignedCount uint32
		liveEligible  []accountTarget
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
		hasLocal := hasProviderLocalUsage(agg, pid)
		acctTargets := accountTargetsFromHarness(h, meta, isBamboo, bambooConfigured)
		anyProviderIncluded := false
		for _, at := range acctTargets {
			sk := accountScopeKey(at.providerID, at.accountID)
			liveCandidate := !isBamboo && isLivePlanProvider(pid) && h.GetAvailable() &&
				at.meta.AuthState != corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED
			acctHasLocal := hasLocal && at.accountID == contracts.DefaultHarnessAccountID
			if at.signedIn || acctHasLocal {
				includedTargets[sk] = at
				anyProviderIncluded = true
				if (at.signedIn || liveCandidate) && !isBamboo && isLivePlanProvider(pid) {
					liveEligible = append(liveEligible, at)
				}
			} else if liveCandidate {
				candidateOnly[sk] = at
				liveEligible = append(liveEligible, at)
			} else if len(acctTargets) == 1 && req.GetIncludeUnsignedProviders() {
				includedTargets[sk] = at
			}
		}
		if !anyProviderIncluded && len(acctTargets) == 1 {
			sk := accountScopeKey(acctTargets[0].providerID, acctTargets[0].accountID)
			if _, isCand := candidateOnly[sk]; !isCand {
				unsignedCount++
			}
		}
	}

	if bambooConfigured {
		if _, ok := metaByID["bamboo"]; !ok {
			meta := defaultProviderMeta("bamboo")
			meta.AuthState = corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED
			metaByID["bamboo"] = meta
		}
		sk := accountScopeKey("bamboo", contracts.DefaultHarnessAccountID)
		includedTargets[sk] = accountTarget{
			providerID:       "bamboo",
			accountID:        contracts.DefaultHarnessAccountID,
			accountLabel:     contracts.DefaultHarnessAccountLabel,
			isDefaultAccount: true,
			meta:             metaByID["bamboo"],
			signedIn:         true,
		}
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
			sk := accountScopeKey(pid, contracts.DefaultHarnessAccountID)
			if _, exists := includedTargets[sk]; !exists {
				includedTargets[sk] = accountTarget{
					providerID:       pid,
					accountID:        contracts.DefaultHarnessAccountID,
					accountLabel:     contracts.DefaultHarnessAccountLabel,
					isDefaultAccount: true,
					meta:             metaByID[pid],
				}
			}
		}
	}

	// 当未注入 ListHarnesses 时，允许已观测缓存中的智能体账号出现在总览中，便于最小化单测或纯被动模式。
	if m.deps.ListHarnesses == nil {
		m.mu.Lock()
		for sk, st := range m.cache {
			pid, aid := splitAccountScopeKey(sk)
			if _, ok := metaByID[pid]; !ok {
				metaByID[pid] = defaultProviderMeta(pid)
			}
			label := contracts.DefaultHarnessAccountLabel
			isDef := aid == contracts.DefaultHarnessAccountID
			if st != nil && st.snapshot != nil {
				if strings.TrimSpace(st.snapshot.AccountLabel) != "" {
					label = strings.TrimSpace(st.snapshot.AccountLabel)
				}
				if st.snapshot.IsDefaultAccount {
					isDef = true
				}
			}
			includedTargets[sk] = accountTarget{
				providerID:       pid,
				accountID:        aid,
				accountLabel:     label,
				isDefaultAccount: isDef,
				meta:             metaByID[pid],
				signedIn:         isLivePlanProvider(pid),
			}
		}
		m.mu.Unlock()
	}

	// 对过期且未处于冷却期的已登录实时订阅智能体执行「跨引擎有界并发 + 同引擎错峰串行」懒刷新。
	if (m.deps.ProbeAccount != nil || m.deps.ProbeProvider != nil) && len(liveEligible) > 0 {
		var toRefresh []accountTarget
		m.mu.Lock()
		for _, at := range liveEligible {
			sk := accountScopeKey(at.providerID, at.accountID)
			if m.needsAutoRefreshLocked(sk, nowMs) {
				toRefresh = append(toRefresh, at)
			}
		}
		m.mu.Unlock()

		if len(toRefresh) > 0 {
			m.refreshAccountsStaggered(ctx, toRefresh, false)
		}
	}

	// 依据探测后的权威缓存裁决 candidateOnly（已装 CLI 但 ListHarnesses 未上报 AuthState）：
	// 确认已登录的账号展示在总览，确实未登录或探测无有效凭据的归入 unsignedCount，绝不刷出空卡片。
	if len(candidateOnly) > 0 {
		m.mu.Lock()
		for sk, at := range candidateOnly {
			st := m.cache[sk]
			if st != nil && isCachedSnapshotAuthenticated(st.snapshot) {
				at.signedIn = true
				includedTargets[sk] = at
			} else if at.accountID == contracts.DefaultHarnessAccountID {
				unsignedCount++
				if req.GetIncludeUnsignedProviders() {
					includedTargets[sk] = at
				}
			}
		}
		m.mu.Unlock()
	}

	providers := make([]*corev1.ProviderQuotaSnapshot, 0, len(includedTargets))
	for _, at := range includedTargets {
		snap := m.buildOverviewSnapshotForAccount(at, now)
		if agg != nil && at.accountID == contracts.DefaultHarnessAccountID {
			if totals := lookupProviderTotals(agg.ByProvider, at.providerID); totals != nil {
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
	harnessByID := make(map[string]*corev1.HarnessInfo, len(harnesses)+2)
	for _, h := range harnesses {
		if h == nil {
			continue
		}
		if pid := normalizeProviderID(h.GetId()); pid != "" {
			metaByID[pid] = metaFromHarnessInfo(pid, h)
			harnessByID[pid] = h
		}
	}

	targetID := normalizeProviderID(req.GetProviderId())
	targetAcctRaw := strings.TrimSpace(req.GetAccountId())
	var targets []accountTarget
	if targetID != "" {
		meta := resolveMeta(targetID, metaByID)
		h := harnessByID[targetID]
		acctTargets := accountTargetsFromHarness(h, meta, targetID == "bamboo", false)
		if targetAcctRaw != "" {
			wantAcct := contracts.NormalizeAccountID(targetAcctRaw)
			found := false
			for _, at := range acctTargets {
				if at.accountID == wantAcct {
					targets = append(targets, at)
					found = true
					break
				}
			}
			if !found {
				targets = append(targets, accountTarget{
					providerID:       targetID,
					accountID:        wantAcct,
					accountLabel:     wantAcct,
					isDefaultAccount: wantAcct == contracts.DefaultHarnessAccountID,
					meta:             meta,
				})
			}
		} else {
			targets = append(targets, acctTargets...)
		}
	} else {
		seen := make(map[string]bool)
		for _, h := range harnesses {
			if h == nil {
				continue
			}
			pid := normalizeProviderID(h.GetId())
			if pid == "" || !isLivePlanProvider(pid) {
				continue
			}
			meta := metaByID[pid]
			for _, at := range accountTargetsFromHarness(h, meta, false, false) {
				sk := accountScopeKey(at.providerID, at.accountID)
				if seen[sk] {
					continue
				}
				if at.signedIn || (h.GetAvailable() && at.meta.AuthState != corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED) {
					seen[sk] = true
					targets = append(targets, at)
				}
			}
		}
		if m.deps.ListHarnesses == nil {
			m.mu.Lock()
			for sk, st := range m.cache {
				pid, aid := splitAccountScopeKey(sk)
				if !seen[sk] && isLivePlanProvider(pid) {
					seen[sk] = true
					label := contracts.DefaultHarnessAccountLabel
					isDef := aid == contracts.DefaultHarnessAccountID
					if st != nil && st.snapshot != nil {
						if strings.TrimSpace(st.snapshot.AccountLabel) != "" {
							label = strings.TrimSpace(st.snapshot.AccountLabel)
						}
						isDef = st.snapshot.IsDefaultAccount
					}
					targets = append(targets, accountTarget{
						providerID:       pid,
						accountID:        aid,
						accountLabel:     label,
						isDefaultAccount: isDef,
						meta:             resolveMeta(pid, metaByID),
					})
				}
			}
			m.mu.Unlock()
		}
	}

	results := m.refreshAccountsStaggered(ctx, targets, req.GetForce())

	resp := &corev1.RefreshProviderQuotaResponse{
		Providers: make([]*corev1.ProviderQuotaSnapshot, 0, len(results)),
	}
	for _, res := range results {
		if res.snapshot != nil {
			// 全量刷新（targetID == ""）过滤掉未登录/探测失败且无有效窗口的快照，避免在总览页渲染失败态卡片。
			if targetID == "" && !isCachedSnapshotAuthenticated(res.snapshot) {
				continue
			}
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
	rawAccountID := strings.TrimSpace(req.GetAccountId())
	aid := contracts.NormalizeAccountID(rawAccountID)
	scopeKey := accountScopeKey(pid, aid)
	now := m.now()
	bounds := resolveUsageWindowBounds(req.GetRange(), now, req.GetTzOffsetMinutes())

	harnesses := m.listHarnesses(ctx)
	metaByID := make(map[string]providerMeta, len(harnesses)+1)
	var targetHarness *corev1.HarnessInfo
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
		if hid == pid {
			targetHarness = h
			if h.GetAuthState() == corev1.HarnessAuthState_HARNESS_AUTH_STATE_AUTHENTICATED {
				signedIn = true
			}
		}
	}
	if pid == "bamboo" && m.isBambooConfigured(ctx) {
		signedIn = true
	}
	if !signedIn {
		m.mu.Lock()
		if st := m.cache[scopeKey]; st != nil && isCachedSnapshotAuthenticated(st.snapshot) {
			signedIn = true
		}
		m.mu.Unlock()
	}

	meta := resolveMeta(pid, metaByID)
	target := accountTarget{
		providerID:       pid,
		accountID:        aid,
		accountLabel:     contracts.DefaultHarnessAccountLabel,
		isDefaultAccount: aid == contracts.DefaultHarnessAccountID,
		meta:             meta,
		signedIn:         signedIn,
	}
	if targetHarness != nil {
		for _, at := range accountTargetsFromHarness(targetHarness, meta, pid == "bamboo", m.isBambooConfigured(ctx)) {
			if at.accountID == aid {
				target = at
				if signedIn {
					target.signedIn = true
				}
				break
			}
		}
	}
	if (m.deps.ProbeAccount != nil || m.deps.ProbeProvider != nil) &&
		target.signedIn && target.providerID != "bamboo" && isLivePlanProvider(target.providerID) {
		m.mu.Lock()
		needsRefresh := m.needsAutoRefreshLocked(scopeKey, now.UnixMilli())
		m.mu.Unlock()
		if needsRefresh {
			m.refreshSingleAccount(ctx, target, false, false)
			now = m.now()
		}
	}

	snap := m.buildOverviewSnapshotForAccount(target, now)

	var (
		models       []*corev1.ModelUsageRow
		topSessions  []*corev1.TopUsageSessionRow
		dailyBuckets []*corev1.UsageDailyBucket
	)
	if m.deps.Store != nil {
		var (
			detail *contracts.ProviderUsageDetailAggregation
			err    error
		)
		if winStore, ok := m.deps.Store.(contracts.WindowedUsageStore); ok && winStore != nil {
			acctFilter := ""
			if rawAccountID != "" {
				acctFilter = aid
			}
			detail, err = winStore.QueryProviderAccountUsageDetailWindow(ctx, pid, acctFilter, bounds, req.GetTzOffsetMinutes())
		} else if acctStore, ok := m.deps.Store.(contracts.AccountUsageStore); ok && acctStore != nil && rawAccountID != "" {
			detail, err = acctStore.QueryProviderAccountUsageDetail(ctx, pid, aid, bounds.SinceUnixMs, req.GetTzOffsetMinutes())
		} else {
			detail, err = m.deps.Store.QueryProviderUsageDetail(ctx, pid, bounds.SinceUnixMs, req.GetTzOffsetMinutes())
		}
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
	identityEpoch       uint64
}

type inflightProbe struct {
	done            chan struct{}
	identityEpoch   uint64
	snapshot        *corev1.ProviderQuotaSnapshot
	refreshed       bool
	skippedCooldown bool
}

type thresholdKey struct {
	providerID     string
	accountID      string
	identityEpoch  uint64
	groupID        string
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
	probedUpstream  bool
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

func (m *QuotaManager) needsAutoRefreshLocked(scopeKey string, nowMs int64) bool {
	pid, _ := splitAccountScopeKey(scopeKey)
	if m.providerBackoffUntil[pid] > nowMs {
		return false
	}
	state := m.cache[scopeKey]
	if state == nil || state.snapshot == nil {
		return true
	}
	if state.cooldownUntilUnixMs > nowMs {
		return false
	}
	if hasWindowPassedReset(state.snapshot, nowMs) {
		return true
	}
	if state.fetchedAtUnixMs <= 0 {
		return true
	}
	return nowMs-state.fetchedAtUnixMs >= m.defaultTTL.Milliseconds()
}

// refreshAccountsStaggered 实现「跨引擎并发度 <= 4、同引擎并发度 <= 1 + 同引擎多账号错峰延迟抖动 + 429 同引擎联动退避」（design/0068 §2.3）：
//   - 同引擎内按顺序逐账号执行；
//   - 第 1 个真正发起上游探测的账号立即执行（零等待）；
//   - 因冷却/缓存直接跳过的账号不触发等待；
//   - 从第 2 个需要发起真实上游请求的账号开始，在释放所有锁状态下等待 base + jitter（支持 ctx.Done() 立即打断）；
//   - 若同引擎任一账号触发 429，剩余同引擎账号立刻命中 providerBackoffUntil 短路返回缓存。
func (m *QuotaManager) refreshAccountsStaggered(
	ctx context.Context,
	targets []accountTarget,
	force bool,
) []refreshOutcome {
	if len(targets) == 0 {
		return nil
	}
	results := make([]refreshOutcome, len(targets))
	if len(targets) == 1 {
		results[0] = m.refreshSingleAccount(ctx, targets[0], force, false)
		return results
	}

	type indexedTarget struct {
		idx    int
		target accountTarget
	}
	byProvider := make(map[string][]indexedTarget)
	providerOrder := make([]string, 0)
	for i, at := range targets {
		if _, exists := byProvider[at.providerID]; !exists {
			providerOrder = append(providerOrder, at.providerID)
		}
		byProvider[at.providerID] = append(byProvider[at.providerID], indexedTarget{idx: i, target: at})
	}

	sem := make(chan struct{}, maxConcurrentProbes)
	var wg sync.WaitGroup
	for _, pid := range providerOrder {
		items := byProvider[pid]
		wg.Add(1)
		go func(providerID string, group []indexedTarget) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			probedCount := 0
			for _, item := range group {
				needDelay := probedCount > 0
				outcome := m.refreshSingleAccount(ctx, item.target, force, needDelay)
				results[item.idx] = outcome
				if outcome.probedUpstream {
					probedCount++
				}
			}
		}(pid, items)
	}
	wg.Wait()
	return results
}

func (m *QuotaManager) refreshSingleAccount(
	ctx context.Context,
	target accountTarget,
	force bool,
	staggerBeforeProbe bool,
) refreshOutcome {
	pid := target.providerID
	aid := contracts.NormalizeAccountID(target.accountID)
	scopeKey := accountScopeKey(pid, aid)
	meta := target.meta
	now := m.now()
	nowMs := now.UnixMilli()

	// Bamboo 与非实时订阅引擎绝不触发上游探测，直接返回诚实降级快照（零伪造窗口）。
	if pid == "bamboo" || meta.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		snap := buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		return refreshOutcome{snapshot: snap}
	}
	if !isLivePlanProvider(pid) {
		snap := buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		return refreshOutcome{snapshot: snap}
	}

	m.mu.Lock()
	startEpoch := m.identityEpochs[scopeKey]
	// 护栏 1：singleflight 并发合并，已有同身份代次在途探测则直接复用结果。
	if existing, ok := m.inflight[scopeKey]; ok && existing.identityEpoch == startEpoch {
		m.mu.Unlock()
		select {
		case <-existing.done:
			snap := cloneSnapshot(existing.snapshot)
			if snap == nil {
				snap = m.snapshotOrFallback(scopeKey, target, now)
			}
			applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
			return refreshOutcome{
				snapshot:        snap,
				refreshed:       existing.refreshed,
				skippedCooldown: existing.skippedCooldown,
			}
		case <-ctx.Done():
			return refreshOutcome{snapshot: m.snapshotOrFallback(scopeKey, target, now)}
		}
	}

	// 护栏 2：同引擎 429 联动退避 + 单账号硬冷却检查（即使 force=true 亦严守硬冷却）。
	provBackoff := m.providerBackoffUntil[pid]
	state := m.cache[scopeKey]
	if provBackoff > nowMs {
		snap := m.snapshotOrFallbackLocked(scopeKey, target, now)
		if snap.CooldownUntilUnixMs < provBackoff {
			snap.CooldownUntilUnixMs = provBackoff
		}
		if snap.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNSPECIFIED ||
			snap.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE {
			snap.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED
		}
		m.mu.Unlock()
		return refreshOutcome{snapshot: snap, skippedCooldown: true}
	}
	if state != nil && state.snapshot != nil && state.identityEpoch == startEpoch {
		if state.cooldownUntilUnixMs > nowMs {
			snap := cloneSnapshot(state.snapshot)
			if snap.CooldownUntilUnixMs < state.cooldownUntilUnixMs {
				snap.CooldownUntilUnixMs = state.cooldownUntilUnixMs
			}
			applyMetaDefaults(snap, meta)
			applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
			ApplyWindowPacing(snap, now)
			m.mu.Unlock()
			return refreshOutcome{snapshot: snap, skippedCooldown: true}
		}
		// 非强制自动刷新下，缓存仍在 DefaultTTL（默认 5 分钟）有效期内且无窗口跨过已知重置时间时直接返回缓存；
		// 超过 5 分钟或跨过重置点时自动放行重拉；用户手动点击刷新（force=true）仅受 1 分钟最小冷却与 429 退避约束。
		isFreshWithinTTL := state.fetchedAtUnixMs > 0 && nowMs-state.fetchedAtUnixMs < m.defaultTTL.Milliseconds()
		if !force && isFreshWithinTTL &&
			(len(state.snapshot.Windows) > 0 ||
				state.snapshot.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO ||
				state.snapshot.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY) &&
			!hasWindowPassedReset(state.snapshot, nowMs) {
			snap := cloneSnapshot(state.snapshot)
			applyMetaDefaults(snap, meta)
			applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
			ApplyWindowPacing(snap, now)
			m.mu.Unlock()
			return refreshOutcome{snapshot: snap, skippedCooldown: true}
		}
	}

	if m.deps.ProbeAccount == nil && m.deps.ProbeProvider == nil {
		snap := m.snapshotOrFallbackLocked(scopeKey, target, now)
		m.mu.Unlock()
		return refreshOutcome{snapshot: snap}
	}

	call := &inflightProbe{done: make(chan struct{}), identityEpoch: startEpoch}
	m.inflight[scopeKey] = call
	m.mu.Unlock()

	completed := false
	defer func() {
		if !completed {
			m.mu.Lock()
			if m.inflight[scopeKey] == call {
				delete(m.inflight, scopeKey)
			}
			m.mu.Unlock()
			close(call.done)
		}
	}()

	// 同引擎第 2 个及以上真实上游探测在完全无锁状态下执行错峰延迟（严守 incidents/0012）。
	if staggerBeforeProbe {
		if sleepErr := m.sleepStagger(ctx, pid); sleepErr != nil {
			fallback := m.snapshotOrFallback(scopeKey, target, m.now())
			m.mu.Lock()
			call.snapshot = cloneSnapshot(fallback)
			if m.inflight[scopeKey] == call {
				delete(m.inflight, scopeKey)
			}
			m.mu.Unlock()
			completed = true
			close(call.done)
			return refreshOutcome{snapshot: fallback}
		}
		// 延迟结束后再检查一次同引擎是否已触发 429 联动退避。
		m.mu.Lock()
		if backoffUntil := m.providerBackoffUntil[pid]; backoffUntil > m.now().UnixMilli() {
			fallback := m.snapshotOrFallbackLocked(scopeKey, target, m.now())
			if fallback.CooldownUntilUnixMs < backoffUntil {
				fallback.CooldownUntilUnixMs = backoffUntil
			}
			call.snapshot = cloneSnapshot(fallback)
			call.skippedCooldown = true
			if m.inflight[scopeKey] == call {
				delete(m.inflight, scopeKey)
			}
			m.mu.Unlock()
			completed = true
			close(call.done)
			return refreshOutcome{snapshot: fallback, skippedCooldown: true}
		}
		m.mu.Unlock()
	}

	// 执行上游只读探测（全程不持锁）。
	var (
		probed *corev1.ProviderQuotaSnapshot
		err    error
	)
	if m.deps.ProbeAccount != nil {
		probed, err = m.deps.ProbeAccount(ctx, pid, aid)
	} else if aid == contracts.DefaultHarnessAccountID {
		probed, err = m.deps.ProbeProvider(ctx, pid)
	} else {
		err = contracts.ErrQuotaUnsupported
	}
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
	// 身份代次漂移防串账号：探测期间发生退出或切号时，直接丢弃迟到回包。
	if m.identityEpochs[scopeKey] != startEpoch {
		staleFallback := m.snapshotOrFallbackLocked(scopeKey, target, finishNow)
		call.snapshot = cloneSnapshot(staleFallback)
		if m.inflight[scopeKey] == call {
			delete(m.inflight, scopeKey)
		}
		m.mu.Unlock()
		completed = true
		close(call.done)
		return refreshOutcome{snapshot: staleFallback, probedUpstream: true}
	}

	prev := m.cache[scopeKey]
	minCooldownMs := MinCooldownForProvider(pid).Milliseconds()

	switch {
	case err == nil && probed != nil:
		clean := SanitizeSnapshot(probed)
		clean.ProviderId = pid
		applyMetaDefaults(clean, meta)
		applyAccountFields(clean, aid, target.accountLabel, target.isDefaultAccount)
		accountChanged := prev != nil && prev.snapshot != nil && isAccountIdentityChanged(prev.snapshot, clean)
		if accountChanged {
			m.identityEpochs[scopeKey]++
			m.clearNotifiedForScopeLocked(pid, aid)
			prev = nil
		}
		epoch := m.identityEpochs[scopeKey]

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
		if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED {
			// 同引擎任一账号命中 429 时立即触发引擎级联动退避，保护同引擎队列内后续账号。
			circuitUntil := finishMs + defaultProvider429CircuitBackoff.Milliseconds()
			if clean.CooldownUntilUnixMs > circuitUntil {
				circuitUntil = clean.CooldownUntilUnixMs
			}
			if circuitUntil > m.providerBackoffUntil[pid] {
				m.providerBackoffUntil[pid] = circuitUntil
			}
		}
		if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED {
			clean.Windows = nil
			clean.ExtraUsage = nil
			clean.WindowsComplete = proto.Bool(false)
			m.clearNotifiedForScopeLocked(pid, aid)
		} else if (clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE ||
			clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_RATE_LIMITED) &&
			len(clean.Windows) == 0 && prev != nil && prev.snapshot != nil && len(prev.snapshot.Windows) > 0 {
			// 瞬时探测失败或限流返回空窗口时，完整保留既有缓存窗口与上次同步时间，绝不清空导致卡片闪烁消失。
			clean.Windows = cloneQuotaWindows(prev.snapshot.Windows)
			if clean.ExtraUsage == nil && prev.snapshot.ExtraUsage != nil {
				if clonedExtra, ok := proto.Clone(prev.snapshot.ExtraUsage).(*corev1.ExtraUsageInfo); ok {
					clean.ExtraUsage = clonedExtra
				}
			}
			clean.FetchedAtUnixMs = prev.snapshot.FetchedAtUnixMs
			clean.WindowsComplete = prev.snapshot.WindowsComplete
			if clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE {
				clean.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_STALE
			}
		} else {
			validWins, hadInvalid := sanitizeValidWindows(clean.Windows, clean.FetchedAtUnixMs)
			if hadInvalid {
				clean.WindowsComplete = proto.Bool(false)
			} else if clean.WindowsComplete == nil && clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK {
				clean.WindowsComplete = proto.Bool(true)
			}
			if prev != nil && prev.snapshot != nil && clean.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_OK {
				validWins = reconcileFullSnapshotWindows(prev.snapshot.Windows, validWins, nowMs)
			}
			clean.Windows = validWins
			if clean.WindowsComplete != nil && *clean.WindowsComplete {
				m.pruneNotifiedMissingWindowsLocked(pid, aid, epoch, clean.Windows)
			}
		}
		cooldownUntil := finishMs + minCooldownMs
		if clean.CooldownUntilUnixMs < cooldownUntil {
			clean.CooldownUntilUnixMs = cooldownUntil
		}
		ApplyWindowPacing(clean, finishNow)

		m.cache[scopeKey] = &cachedProviderState{
			snapshot:            cloneSnapshot(clean),
			fetchedAtUnixMs:     clean.FetchedAtUnixMs,
			cooldownUntilUnixMs: clean.CooldownUntilUnixMs,
			consecutive429:      0,
			identityEpoch:       epoch,
		}
		events = m.collectThresholdEventsLocked(pid, aid, epoch, clean)
		entry, hasEntry = buildCacheEntry(pid, aid, clean, finishMs)
		finalSnap = clean
		refreshed = true

	case err != nil:
		finalSnap, entry, hasEntry = m.handleProbeErrorLocked(target, scopeKey, startEpoch, prev, err, finishNow, finishMs, minCooldownMs)

	default:
		// Probe 返回 (nil, nil) 时保留既有缓存并施加最小冷却，避免空转。
		base := cloneOrBaseSnapshot(pid, meta, prev, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN)
		applyAccountFields(base, aid, target.accountLabel, target.isDefaultAccount)
		if prev == nil || prev.snapshot == nil {
			base.FetchStatus = corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE
		}
		base.CooldownUntilUnixMs = finishMs + minCooldownMs
		ApplyWindowPacing(base, finishNow)
		m.cache[scopeKey] = &cachedProviderState{
			snapshot:            cloneSnapshot(base),
			fetchedAtUnixMs:     base.FetchedAtUnixMs,
			cooldownUntilUnixMs: base.CooldownUntilUnixMs,
			identityEpoch:       startEpoch,
		}
		entry, hasEntry = buildCacheEntry(pid, aid, base, finishMs)
		finalSnap = base
	}

	call.snapshot = cloneSnapshot(finalSnap)
	call.refreshed = refreshed
	if m.inflight[scopeKey] == call {
		delete(m.inflight, scopeKey)
	}
	m.mu.Unlock()

	// 锁外落盘脱敏缓存与派发阈值告警，再唤醒所有等待该单飞调用的 goroutine。
	if hasEntry {
		m.persistCacheEntry(ctx, entry)
	}
	m.dispatchThresholdEvents(events)
	completed = true
	close(call.done)

	return refreshOutcome{
		snapshot:       cloneSnapshot(finalSnap),
		refreshed:      refreshed,
		probedUpstream: true,
	}
}

func (m *QuotaManager) handleProbeErrorLocked(
	target accountTarget,
	scopeKey string,
	identityEpoch uint64,
	prev *cachedProviderState,
	err error,
	now time.Time,
	nowMs int64,
	minCooldownMs int64,
) (*corev1.ProviderQuotaSnapshot, contracts.UsageQuotaCacheEntry, bool) {
	pid := target.providerID
	aid := contracts.NormalizeAccountID(target.accountID)
	meta := target.meta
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

		// 触发同引擎 429 联动退避，立即短路同引擎其他排队账号。
		circuitWait := rlErr.RetryAfter
		if circuitWait < defaultProvider429CircuitBackoff {
			circuitWait = defaultProvider429CircuitBackoff
		}
		if circuitUntil := nowMs + circuitWait.Milliseconds(); circuitUntil > m.providerBackoffUntil[pid] {
			m.providerBackoffUntil[pid] = circuitUntil
		}

		// 严格保留既有缓存快照与窗口，绝不清空卡片！
		snap := cloneOrBaseSnapshot(pid, meta, prev, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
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

		m.cache[scopeKey] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     snap.FetchedAtUnixMs,
			cooldownUntilUnixMs: cooldownUntil,
			consecutive429:      consecutive,
			identityEpoch:       identityEpoch,
		}
		entry, ok := buildCacheEntry(pid, aid, snap, nowMs)
		return snap, entry, ok

	case errors.As(err, &authErr):
		cooldownUntil := nowMs + minCooldownMs
		// 登录失效立即撤下旧账号窗口、余额与告警，绝不保留过时数值（design/0066 §异常与兼容）。
		m.clearNotifiedForScopeLocked(pid, aid)
		snap := &corev1.ProviderQuotaSnapshot{
			ProviderId:          pid,
			HarnessKind:         meta.HarnessKind,
			DisplayName:         meta.DisplayName,
			IconKey:             meta.IconKey,
			AuthState:           corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED,
			SupportKind:         corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus:         corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED,
			CooldownUntilUnixMs: cooldownUntil,
			WindowsComplete:     proto.Bool(false),
		}
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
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

		m.cache[scopeKey] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     0,
			cooldownUntilUnixMs: cooldownUntil,
			identityEpoch:       identityEpoch,
		}
		entry, ok := buildCacheEntry(pid, aid, snap, nowMs)
		return snap, entry, ok

	case errors.Is(err, contracts.ErrQuotaUnsupported):
		cooldownUntil := nowMs + minCooldownMs
		supportKind := corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY
		if prev != nil && prev.snapshot != nil && prev.snapshot.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO {
			supportKind = corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO
		}
		snap := buildDegradedSnapshot(pid, meta, supportKind)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		snap.CooldownUntilUnixMs = cooldownUntil
		snap.DiagnosticCode = "QUOTA_UNSUPPORTED"
		snap = SanitizeSnapshot(snap)

		m.cache[scopeKey] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     nowMs,
			cooldownUntilUnixMs: cooldownUntil,
			identityEpoch:       identityEpoch,
		}
		entry, ok := buildCacheEntry(pid, aid, snap, nowMs)
		return snap, entry, ok

	default:
		cooldownUntil := nowMs + minCooldownMs
		hasPrev := prev != nil && prev.snapshot != nil
		snap := cloneOrBaseSnapshot(pid, meta, prev, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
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
		m.cache[scopeKey] = &cachedProviderState{
			snapshot:            cloneSnapshot(snap),
			fetchedAtUnixMs:     snap.FetchedAtUnixMs,
			cooldownUntilUnixMs: cooldownUntil,
			consecutive429:      consecutive,
			identityEpoch:       identityEpoch,
		}
		entry, ok := buildCacheEntry(pid, aid, snap, nowMs)
		return snap, entry, ok
	}
}

func (m *QuotaManager) collectThresholdEventsLocked(pid, aid string, identityEpoch uint64, snap *corev1.ProviderQuotaSnapshot) []contracts.QuotaThresholdEvent {
	if snap == nil || len(snap.Windows) == 0 {
		return nil
	}
	normAcct := contracts.NormalizeAccountID(aid)
	displayName := snap.DisplayName
	if displayName == "" {
		displayName = defaultProviderMeta(pid).DisplayName
	}
	accountLabel := strings.TrimSpace(snap.AccountLabel)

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
		gid := strings.TrimSpace(w.GroupId)

		// 当该窗口进入新重置周期时，清理旧周期的去重键以控制内存占用。
		if w.ResetsAtUnixMs > 0 {
			for k := range m.notified {
				if k.providerID == pid && k.accountID == normAcct && k.identityEpoch == identityEpoch && k.groupID == gid && k.windowID == wid && k.resetsAtUnixMs != w.ResetsAtUnixMs {
					delete(m.notified, k)
				}
			}
		}

		switch {
		case w.UsedPercent >= 95:
			key := thresholdKey{
				providerID:     pid,
				accountID:      normAcct,
				identityEpoch:  identityEpoch,
				groupID:        gid,
				windowID:       wid,
				resetsAtUnixMs: w.ResetsAtUnixMs,
				level:          "critical",
			}
			if !m.notified[key] {
				m.notified[key] = true
				// 达到 critical 后同时标记同周期 warning，避免后续数值波动倒退补发低级告警。
				m.notified[thresholdKey{
					providerID:     pid,
					accountID:      normAcct,
					identityEpoch:  identityEpoch,
					groupID:        gid,
					windowID:       wid,
					resetsAtUnixMs: w.ResetsAtUnixMs,
					level:          "warning",
				}] = true
				events = append(events, contracts.QuotaThresholdEvent{
					ProviderID:     pid,
					AccountID:      normAcct,
					AccountLabel:   accountLabel,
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
				accountID:      normAcct,
				identityEpoch:  identityEpoch,
				groupID:        gid,
				windowID:       wid,
				resetsAtUnixMs: w.ResetsAtUnixMs,
				level:          "warning",
			}
			if !m.notified[key] {
				m.notified[key] = true
				events = append(events, contracts.QuotaThresholdEvent{
					ProviderID:     pid,
					AccountID:      normAcct,
					AccountLabel:   accountLabel,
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

func (m *QuotaManager) clearNotifiedForScopeLocked(pid, aid string) {
	normAcct := contracts.NormalizeAccountID(aid)
	for k := range m.notified {
		if k.providerID == pid && k.accountID == normAcct {
			delete(m.notified, k)
		}
	}
}

func (m *QuotaManager) pruneNotifiedMissingWindowsLocked(pid, aid string, identityEpoch uint64, windows []*corev1.QuotaWindow) {
	normAcct := contracts.NormalizeAccountID(aid)
	present := make(map[string]struct{}, len(windows))
	for _, w := range windows {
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
		present[strings.ToLower(strings.TrimSpace(w.GroupId))+"|"+strings.ToLower(wid)] = struct{}{}
	}
	for k := range m.notified {
		if k.providerID != pid || k.accountID != normAcct || k.identityEpoch != identityEpoch {
			continue
		}
		ck := strings.ToLower(k.groupID) + "|" + strings.ToLower(k.windowID)
		if _, ok := present[ck]; !ok {
			delete(m.notified, k)
		}
	}
}

func windowMergeKey(w *corev1.QuotaWindow) string {
	if w == nil {
		return ""
	}
	wid := strings.ToLower(strings.TrimSpace(w.WindowId))
	if wid == "" {
		wid = strings.ToLower(strings.TrimSpace(w.Label))
	}
	if wid == "" {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(w.GroupId)) + "|" + wid
}

func sanitizeValidWindows(windows []*corev1.QuotaWindow, defaultObservedMs int64) ([]*corev1.QuotaWindow, bool) {
	if len(windows) == 0 {
		return nil, false
	}
	out := make([]*corev1.QuotaWindow, 0, len(windows))
	hadInvalid := false
	for _, w := range windows {
		if w == nil {
			hadInvalid = true
			continue
		}
		if math.IsNaN(w.UsedPercent) || math.IsInf(w.UsedPercent, 0) || w.UsedPercent < 0 || w.UsedPercent > 100 {
			hadInvalid = true
			continue
		}
		cloned, _ := proto.Clone(w).(*corev1.QuotaWindow)
		if cloned == nil {
			continue
		}
		if cloned.ObservedAtUnixMs <= 0 && defaultObservedMs > 0 {
			cloned.ObservedAtUnixMs = defaultObservedMs
		}
		out = append(out, cloned)
	}
	return out, hadInvalid
}

func mergeQuotaWindows(prev []*corev1.QuotaWindow, patch []*corev1.QuotaWindow) []*corev1.QuotaWindow {
	out := make([]*corev1.QuotaWindow, 0, len(prev)+len(patch))
	indexByKey := make(map[string]int, len(prev))
	for _, w := range prev {
		if w == nil {
			continue
		}
		cloned, _ := proto.Clone(w).(*corev1.QuotaWindow)
		if cloned == nil {
			continue
		}
		key := windowMergeKey(cloned)
		if key != "" {
			indexByKey[key] = len(out)
		}
		out = append(out, cloned)
	}
	for _, pw := range patch {
		if pw == nil {
			continue
		}
		cloned, _ := proto.Clone(pw).(*corev1.QuotaWindow)
		if cloned == nil {
			continue
		}
		key := windowMergeKey(cloned)
		if key != "" {
			if idx, ok := indexByKey[key]; ok {
				existing := out[idx]
				// 仅按补丁有效字段覆盖；未提供重置时间或组名时保留已有元数据，绝不回退更新的观测。
				if existing.ObservedAtUnixMs > 0 && cloned.ObservedAtUnixMs > 0 && cloned.ObservedAtUnixMs < existing.ObservedAtUnixMs {
					continue
				}
				if cloned.ResetsAtUnixMs == 0 && existing.ResetsAtUnixMs > 0 && cloned.WindowDurationMins == existing.WindowDurationMins {
					cloned.ResetsAtUnixMs = existing.ResetsAtUnixMs
				}
				if cloned.ScopeModel == "" {
					cloned.ScopeModel = existing.ScopeModel
				}
				if len(cloned.ApplicableModelIds) == 0 && len(existing.ApplicableModelIds) > 0 {
					cloned.ApplicableModelIds = append([]string(nil), existing.ApplicableModelIds...)
				}
				out[idx] = cloned
				continue
			}
			indexByKey[key] = len(out)
		}
		out = append(out, cloned)
	}
	return out
}

func reconcileFullSnapshotWindows(prev []*corev1.QuotaWindow, incoming []*corev1.QuotaWindow, probeStartedMs int64) []*corev1.QuotaWindow {
	if len(prev) == 0 || len(incoming) == 0 {
		return incoming
	}
	prevByKey := make(map[string]*corev1.QuotaWindow, len(prev))
	for _, w := range prev {
		if key := windowMergeKey(w); key != "" {
			prevByKey[key] = w
		}
	}
	out := make([]*corev1.QuotaWindow, len(incoming))
	for i, w := range incoming {
		out[i] = w
		key := windowMergeKey(w)
		if key == "" {
			continue
		}
		if existing, ok := prevByKey[key]; ok && existing != nil {
			if existing.ObservedAtUnixMs > probeStartedMs && existing.ObservedAtUnixMs > w.ObservedAtUnixMs {
				if cloned, ok := proto.Clone(existing).(*corev1.QuotaWindow); ok && cloned != nil {
					out[i] = cloned
				}
			}
		}
	}
	return out
}

func hasExpiredOrResetWindow(snap *corev1.ProviderQuotaSnapshot, nowMs int64, defaultTTLMs int64) bool {
	if snap == nil {
		return true
	}
	if snap.WindowsComplete != nil && !*snap.WindowsComplete {
		return true
	}
	for _, w := range snap.Windows {
		if w == nil {
			continue
		}
		if w.ResetsAtUnixMs > 0 && w.ResetsAtUnixMs <= nowMs {
			return true
		}
		if w.ObservedAtUnixMs > 0 && defaultTTLMs > 0 && nowMs-w.ObservedAtUnixMs >= defaultTTLMs {
			return true
		}
	}
	return false
}

func hasWindowPassedReset(snap *corev1.ProviderQuotaSnapshot, nowMs int64) bool {
	if snap == nil {
		return false
	}
	for _, w := range snap.Windows {
		if w != nil && w.ResetsAtUnixMs > 0 && w.ResetsAtUnixMs <= nowMs {
			return true
		}
	}
	return false
}

func cloneQuotaWindows(windows []*corev1.QuotaWindow) []*corev1.QuotaWindow {
	if len(windows) == 0 {
		return nil
	}
	out := make([]*corev1.QuotaWindow, 0, len(windows))
	for _, w := range windows {
		if w == nil {
			continue
		}
		if cloned, ok := proto.Clone(w).(*corev1.QuotaWindow); ok && cloned != nil {
			out = append(out, cloned)
		}
	}
	return out
}

func isAccountIdentityChanged(prev *corev1.ProviderQuotaSnapshot, next *corev1.ProviderQuotaSnapshot) bool {
	if prev == nil || next == nil {
		return false
	}
	ha := strings.ToLower(strings.TrimSpace(prev.AccountIdentityHash))
	hb := strings.ToLower(strings.TrimSpace(next.AccountIdentityHash))
	if contracts.IsValidQuotaAccountIdentityHash(ha) && contracts.IsValidQuotaAccountIdentityHash(hb) {
		return ha != hb
	}
	a := strings.TrimSpace(prev.MaskedAccount)
	b := strings.TrimSpace(next.MaskedAccount)
	if a == "" || b == "" {
		return false
	}
	return !strings.EqualFold(a, b)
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

func (m *QuotaManager) buildOverviewSnapshotForAccount(target accountTarget, now time.Time) *corev1.ProviderQuotaSnapshot {
	pid := target.providerID
	aid := contracts.NormalizeAccountID(target.accountID)
	scopeKey := accountScopeKey(pid, aid)
	meta := target.meta

	if pid == "bamboo" || meta.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		snap := buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		return snap
	}

	m.mu.Lock()
	state := m.cache[scopeKey]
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
		applyAccountFields(cached, aid, target.accountLabel, target.isDefaultAccount)
		if meta.AuthState != corev1.HarnessAuthState_HARNESS_AUTH_STATE_UNSPECIFIED {
			cached.AuthState = meta.AuthState
		}
		ApplyWindowPacing(cached, now)
		return cached
	}

	if isLivePlanProvider(pid) && target.signedIn {
		snap := &corev1.ProviderQuotaSnapshot{
			ProviderId:  pid,
			HarnessKind: meta.HarnessKind,
			DisplayName: meta.DisplayName,
			IconKey:     meta.IconKey,
			AuthState:   meta.AuthState,
			SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
		}
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		return SanitizeSnapshot(snap)
	}

	snap := buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY)
	applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
	return snap
}

func (m *QuotaManager) snapshotOrFallback(scopeKey string, target accountTarget, now time.Time) *corev1.ProviderQuotaSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotOrFallbackLocked(scopeKey, target, now)
}

func (m *QuotaManager) snapshotOrFallbackLocked(scopeKey string, target accountTarget, now time.Time) *corev1.ProviderQuotaSnapshot {
	pid := target.providerID
	aid := contracts.NormalizeAccountID(target.accountID)
	meta := target.meta
	if state := m.cache[scopeKey]; state != nil && state.snapshot != nil {
		snap := SanitizeSnapshot(state.snapshot)
		applyMetaDefaults(snap, meta)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		ApplyWindowPacing(snap, now)
		return snap
	}
	if pid == "bamboo" || meta.HarnessKind == corev1.HarnessKind_HARNESS_KIND_BAMBOO {
		snap := buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO)
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		return snap
	}
	if isLivePlanProvider(pid) {
		snap := &corev1.ProviderQuotaSnapshot{
			ProviderId:  pid,
			HarnessKind: meta.HarnessKind,
			DisplayName: meta.DisplayName,
			IconKey:     meta.IconKey,
			AuthState:   meta.AuthState,
			SupportKind: corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LIVE_PLAN,
			FetchStatus: corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE,
		}
		applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
		return SanitizeSnapshot(snap)
	}
	snap := buildDegradedSnapshot(pid, meta, corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_LOCAL_ONLY)
	applyAccountFields(snap, aid, target.accountLabel, target.isDefaultAccount)
	return snap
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

func buildCacheEntry(pid, aid string, snap *corev1.ProviderQuotaSnapshot, nowMs int64) (contracts.UsageQuotaCacheEntry, bool) {
	if snap == nil {
		return contracts.UsageQuotaCacheEntry{}, false
	}
	clean := SanitizeSnapshot(snap)
	clean.AccountId = contracts.NormalizeAccountID(aid)
	raw, err := proto.Marshal(clean)
	if err != nil {
		return contracts.UsageQuotaCacheEntry{}, false
	}
	return contracts.UsageQuotaCacheEntry{
		ProviderID:          pid,
		AccountID:           contracts.NormalizeAccountID(aid),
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

func resolveUsageWindowBounds(r corev1.UsageTimeRange, now time.Time, tzOffsetMinutes int32) contracts.UsageWindowBounds {
	mins := tzOffsetMinutes
	if mins < -14*60 {
		mins = -14 * 60
	} else if mins > 14*60 {
		mins = 14 * 60
	}
	loc := time.FixedZone("client", int(mins)*60)
	localNow := now.In(loc)
	todayStart := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc)

	switch r {
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_TODAY:
		return contracts.UsageWindowBounds{
			SinceUnixMs:   todayStart.UnixMilli(),
			HourlyBuckets: true,
		}
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_YESTERDAY:
		yesterdayStart := todayStart.AddDate(0, 0, -1)
		return contracts.UsageWindowBounds{
			SinceUnixMs:   yesterdayStart.UnixMilli(),
			UntilUnixMs:   todayStart.UnixMilli(),
			HourlyBuckets: true,
		}
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_24H:
		return contracts.UsageWindowBounds{
			SinceUnixMs:   now.Add(-24 * time.Hour).UnixMilli(),
			HourlyBuckets: true,
		}
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_30D:
		return contracts.UsageWindowBounds{
			SinceUnixMs: now.Add(-30 * 24 * time.Hour).UnixMilli(),
		}
	case corev1.UsageTimeRange_USAGE_TIME_RANGE_7D, corev1.UsageTimeRange_USAGE_TIME_RANGE_UNSPECIFIED:
		return contracts.UsageWindowBounds{
			SinceUnixMs: now.Add(-7 * 24 * time.Hour).UnixMilli(),
		}
	default:
		// 任何未知或已退役的历史枚举值（如旧版 tag=3）统一收敛至有界窗口，杜绝无下界全表扫描。
		return contracts.UsageWindowBounds{
			SinceUnixMs: now.Add(-30 * 24 * time.Hour).UnixMilli(),
		}
	}
}

func normalizeProviderID(id string) string {
	return strings.ToLower(strings.TrimSpace(id))
}

func isLivePlanProvider(pid string) bool {
	switch normalizeProviderID(pid) {
	case "codex", "claude-code", "antigravity", "grok", "gemini", "copilot":
		return true
	default:
		return false
	}
}

// isCachedSnapshotAuthenticated 判断缓存快照是否已由上游探测证实为有效登录态且具备可展示数据，
// 用于冷启动与全量刷新时过滤“仅安装未登录”或“探测失败无窗口”的助手，不在总览页刷出失败卡片。
func isCachedSnapshotAuthenticated(snap *corev1.ProviderQuotaSnapshot) bool {
	if snap == nil {
		return false
	}
	if snap.AuthState == corev1.HarnessAuthState_HARNESS_AUTH_STATE_REQUIRED ||
		snap.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_AUTH_EXPIRED {
		return false
	}
	if snap.SupportKind == corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO {
		return true
	}
	if snap.FetchStatus == corev1.QuotaFetchStatus_QUOTA_FETCH_STATUS_UNAVAILABLE && len(snap.Windows) == 0 {
		return false
	}
	return len(snap.Windows) > 0
}

func defaultSupportKind(pid string) corev1.QuotaSupportKind {
	switch normalizeProviderID(pid) {
	case "bamboo":
		return corev1.QuotaSupportKind_QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO
	case "codex", "claude-code", "antigravity", "grok", "gemini", "copilot":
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
	case "grok":
		return providerMeta{
			ProviderID:  "grok",
			DisplayName: "Grok Build",
			IconKey:     "grok",
			HarnessKind: corev1.HarnessKind_HARNESS_KIND_ACP,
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
	if dst.AccountIdentityHash == "" {
		dst.AccountIdentityHash = prev.AccountIdentityHash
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
		if snaps[i].GetProviderId() != snaps[j].GetProviderId() {
			return snaps[i].GetProviderId() < snaps[j].GetProviderId()
		}
		if snaps[i].GetIsDefaultAccount() != snaps[j].GetIsDefaultAccount() {
			return snaps[i].GetIsDefaultAccount()
		}
		return contracts.NormalizeAccountID(snaps[i].GetAccountId()) < contracts.NormalizeAccountID(snaps[j].GetAccountId())
	})
}
