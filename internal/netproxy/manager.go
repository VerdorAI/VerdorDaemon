package netproxy

import (
	"context"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	corev1 "github.com/VerdorAI/VerdorDaemon/gen/verdor/core/v1"
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出代理总控管理器（Manager）
// ==============================

type transportCacheKey struct {
	profile HTTPProfile
	timeout time.Duration
}

// Manager 是 VerdorDaemon 唯一的网络代理运行时中枢：
// 维护当前生效的不可变 [ResolvedProxy] 快照、跨平台系统代理探测器、按需 [LocalProxyBridge]
// 以及面向所有内部子系统的动态 [http.Client] 与配置变更广播订阅。
type Manager struct {
	detector *SystemProxyDetector

	mu               sync.Mutex
	generation       atomic.Uint64
	snapshot         atomic.Pointer[ResolvedProxy]
	bridge           *LocalProxyBridge
	lastSettings     *contracts.NetworkProxyConfig
	lastAuth         *contracts.ProxyAuthConfig
	subscribers      map[uint64]func(snap *ResolvedProxy)
	activeTransports []weak.Pointer[http.Transport]
	cachedTransports map[transportCacheKey]*DynamicTransport
	nextSubID        uint64
}

// NewManager 创建默认初始化为 system 模式的代理中枢，并捕获进程初始代理环境变量快照。
func NewManager(ctx context.Context, settings *contracts.NetworkProxyConfig, auth *contracts.ProxyAuthConfig) *Manager {
	m := &Manager{
		detector:         NewSystemProxyDetector(),
		subscribers:      make(map[uint64]func(snap *ResolvedProxy)),
		cachedTransports: make(map[transportCacheKey]*DynamicTransport),
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.Reload(ctx, settings, auth)
	return m
}

// Snapshot 无锁返回当前生效的不可变代理路由快照。
func (m *Manager) Snapshot() *ResolvedProxy {
	if m == nil {
		return nil
	}
	return m.snapshot.Load()
}

// Generation 返回单调递增的代理配置代际号（每次生效路由变更递增 1）。
func (m *Manager) Generation() uint64 {
	if m == nil {
		return 0
	}
	return m.generation.Load()
}

// LocalBridgeActive 报告按需本地安全桥接器当前是否处于运行状态。
func (m *Manager) LocalBridgeActive() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	active := m.bridge != nil && !m.bridge.closed.Load()
	m.mu.Unlock()
	return active
}

// DetectSystemProxy 触发或读取宿主机操作系统代理探测结果；若当前处于 system 模式且探测结果有变则刷新生效快照。
func (m *Manager) DetectSystemProxy(ctx context.Context, forceRefresh bool) DetectedSystemProxy {
	if m == nil {
		return DetectedSystemProxy{Source: "none"}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	detected := m.detector.Detect(ctx, forceRefresh)
	m.mu.Lock()
	settings := m.lastSettings
	auth := m.lastAuth
	m.mu.Unlock()
	if contracts.ResolveNetworkProxyMode(settings) == contracts.ProxyModeSystem {
		m.applyResolved(settings, auth, detected)
	}
	return detected
}

// Reload 根据最新落盘的 settings.network_proxy 与 auth.proxy 重新解析生效代理并热通知订阅者。
func (m *Manager) Reload(ctx context.Context, settings *contracts.NetworkProxyConfig, auth *contracts.ProxyAuthConfig) *ResolvedProxy {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	detected := m.detector.Detect(ctx, false)
	return m.applyResolved(settings, auth, detected)
}

// Subscribe 注册代理生效快照变更回调，返回幂等注销函数。
func (m *Manager) Subscribe(fn func(snap *ResolvedProxy)) func() {
	if m == nil || fn == nil {
		return func() {}
	}
	m.mu.Lock()
	if m.subscribers == nil {
		m.subscribers = make(map[uint64]func(snap *ResolvedProxy))
	}
	m.nextSubID++
	id := m.nextSubID
	m.subscribers[id] = fn
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		delete(m.subscribers, id)
		m.mu.Unlock()
	}
}

func (m *Manager) trackTransport(tr *http.Transport) {
	if m == nil || tr == nil {
		return
	}
	wp := weak.Make(tr)
	m.mu.Lock()
	if len(m.activeTransports) >= 16 {
		m.compactActiveTransportsLocked()
	}
	m.activeTransports = append(m.activeTransports, wp)
	m.mu.Unlock()
}

func (m *Manager) compactActiveTransportsLocked() {
	dst := m.activeTransports[:0]
	for _, wp := range m.activeTransports {
		if wp.Value() != nil {
			dst = append(dst, wp)
		}
	}
	for i := len(dst); i < len(m.activeTransports); i++ {
		m.activeTransports[i] = weak.Pointer[http.Transport]{}
	}
	m.activeTransports = dst
}

// Transport 返回按 (profile, responseHeaderTimeout) 缓存复用的动态热切换 [http.RoundTripper]。
func (m *Manager) Transport(profile HTTPProfile, responseHeaderTimeout time.Duration) http.RoundTripper {
	if m == nil {
		return NewDynamicTransport(nil, profile, responseHeaderTimeout)
	}
	key := transportCacheKey{profile: profile, timeout: responseHeaderTimeout}
	m.mu.Lock()
	if m.cachedTransports == nil {
		m.cachedTransports = make(map[transportCacheKey]*DynamicTransport)
	}
	if dt, ok := m.cachedTransports[key]; ok {
		m.mu.Unlock()
		return dt
	}
	dt := NewDynamicTransport(m, profile, responseHeaderTimeout)
	m.cachedTransports[key] = dt
	m.mu.Unlock()
	return dt
}

// HTTPClient 返回由共享动态代理传输层驱动的 *http.Client（timeout<=0 时不设全局总超时以兼容 SSE 长流）。
func (m *Manager) HTTPClient(profile HTTPProfile, timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: m.Transport(profile, 0),
	}
}

// Close 优雅停止按需启动的 LocalProxyBridge，并主动回收已追踪的空闲连接。
func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	b := m.bridge
	m.bridge = nil
	liveTransports := make([]*http.Transport, 0, len(m.activeTransports))
	for _, wp := range m.activeTransports {
		if tr := wp.Value(); tr != nil {
			liveTransports = append(liveTransports, tr)
		}
	}
	m.activeTransports = nil
	m.mu.Unlock()

	for _, tr := range liveTransports {
		tr.CloseIdleConnections()
	}
	if b != nil {
		return b.Close()
	}
	return nil
}

// Summary 构建面向 ConfigService.GetConfigSummary 的严格脱敏摘要。
func (m *Manager) Summary(settings *contracts.NetworkProxyConfig, auth *contracts.ProxyAuthConfig) *corev1.NetworkProxySettingsSummary {
	snap := m.Snapshot()
	mode := contracts.ResolveNetworkProxyMode(settings)
	usePerProto := contracts.ResolveProxyUsePerProtocol(settings)
	bypassPrivate := contracts.ResolveProxyBypassPrivateRanges(settings)
	applyHarness := contracts.ResolveProxyApplyToHarnesses(settings)
	applyTerminal := contracts.ResolveProxyApplyToTerminal(settings)

	var bypassList []string
	var updatedAt int64
	if settings != nil {
		if settings.BypassList != nil {
			bypassList = append([]string(nil), (*settings.BypassList)...)
		}
		updatedAt = settings.UpdatedAtUnixMs
	}

	var unified, httpEP, httpsEP, socks5EP *corev1.ProxyEndpoint
	if settings != nil {
		unified = EndpointFromConfig(settings.Unified).ToProto()
		httpEP = EndpointFromConfig(settings.HTTP).ToProto()
		httpsEP = EndpointFromConfig(settings.HTTPS).ToProto()
		socks5EP = EndpointFromConfig(settings.SOCKS5).ToProto()
	}

	endpointKey := contracts.BuildProxyEndpointKey(settings)
	authConfigured := false
	username := ""
	if auth != nil && strings.TrimSpace(auth.Password) != "" && endpointKey != "" {
		if strings.TrimSpace(auth.EndpointKey) == endpointKey {
			authConfigured = true
			username = strings.TrimSpace(auth.Username)
		}
	}

	var detectedProto *corev1.DetectedSystemProxySnapshot
	var gen uint64
	if snap != nil {
		gen = snap.Generation
		detectedProto = snap.DetectedSystem.ToProto()
	}

	return &corev1.NetworkProxySettingsSummary{
		Mode:                mode,
		UsePerProtocol:      usePerProto,
		Unified:             unified,
		Http:                httpEP,
		Https:               httpsEP,
		Socks5:              socks5EP,
		AuthConfigured:      authConfigured,
		Username:            username,
		BypassPrivateRanges: bypassPrivate,
		BypassList:          bypassList,
		ApplyToHarnesses:    applyHarness,
		ApplyToTerminal:     applyTerminal,
		LocalBridgeActive:   m.LocalBridgeActive(),
		Generation:          gen,
		DetectedSystem:      detectedProto,
		UpdatedAtUnixMs:     updatedAt,
	}
}

// ==============================
// 私有快照解析与按需桥接生命周期
// ==============================

func (m *Manager) applyResolved(
	settings *contracts.NetworkProxyConfig,
	auth *contracts.ProxyAuthConfig,
	detected DetectedSystemProxy,
) *ResolvedProxy {
	m.mu.Lock()
	m.lastSettings = settings
	m.lastAuth = auth

	gen := m.generation.Add(1)
	snap := ResolveConfigSnapshot(gen, settings, auth, detected)
	m.snapshot.Store(snap)

	// 桥接生命周期维护：不再需要桥接时优雅关闭，已有桥接则热替换上游。
	var bridgeToClose *LocalProxyBridge
	if m.bridge != nil {
		if snap.NeedsLocalBridge() {
			m.bridge.UpdateUpstream(snap)
		} else {
			bridgeToClose = m.bridge
			m.bridge = nil
		}
	}

	// 遍历弱指针集合回收旧代理下的空闲连接，并同步剔除已被 GC 回收的弱指针槽位（零闭包强引用泄漏）。
	liveTransports := make([]*http.Transport, 0, len(m.activeTransports))
	dst := m.activeTransports[:0]
	for _, wp := range m.activeTransports {
		if tr := wp.Value(); tr != nil {
			liveTransports = append(liveTransports, tr)
			dst = append(dst, wp)
		}
	}
	for i := len(dst); i < len(m.activeTransports); i++ {
		m.activeTransports[i] = weak.Pointer[http.Transport]{}
	}
	m.activeTransports = dst

	subFns := make([]func(*ResolvedProxy), 0, len(m.subscribers))
	for _, fn := range m.subscribers {
		subFns = append(subFns, fn)
	}
	m.mu.Unlock()

	if bridgeToClose != nil {
		_ = bridgeToClose.Close()
	}
	for _, tr := range liveTransports {
		tr.CloseIdleConnections()
	}
	for _, fn := range subFns {
		fn(snap)
	}
	return snap
}

func (m *Manager) ensureBridgeURLForScope(snap *ResolvedProxy) string {
	if m == nil || snap == nil || !snap.NeedsLocalBridge() {
		return ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bridge != nil && !m.bridge.closed.Load() {
		m.bridge.UpdateUpstream(snap)
		return m.bridge.ProxyURL()
	}
	b, err := StartLocalProxyBridge(snap)
	if err != nil {
		return ""
	}
	m.bridge = b
	return b.ProxyURL()
}

// ResolveConfigSnapshot 将持久化配置、凭据与系统探测结果解析为不可变 [ResolvedProxy] 快照（纯函数）。
func ResolveConfigSnapshot(
	gen uint64,
	settings *contracts.NetworkProxyConfig,
	auth *contracts.ProxyAuthConfig,
	detected DetectedSystemProxy,
) *ResolvedProxy {
	mode := contracts.ResolveNetworkProxyMode(settings)
	bypassPrivate := contracts.ResolveProxyBypassPrivateRanges(settings)
	applyHarness := contracts.ResolveProxyApplyToHarnesses(settings)
	applyTerminal := contracts.ResolveProxyApplyToTerminal(settings)

	var customBypass []string
	if settings != nil && settings.BypassList != nil {
		customBypass = append(customBypass, (*settings.BypassList)...)
	}

	snap := &ResolvedProxy{
		Generation:          gen,
		Mode:                mode,
		BypassPrivateRanges: bypassPrivate,
		ApplyToHarnesses:    applyHarness,
		ApplyToTerminal:     applyTerminal,
		DetectedSystem:      detected,
	}

	switch mode {
	case contracts.ProxyModeDirect:
		snap.BypassEntries = customBypass
		snap.Matcher = NewBypassMatcher(bypassPrivate, customBypass)

	case contracts.ProxyModeSystem:
		snap.HTTP = detected.HTTP
		snap.HTTPS = detected.HTTPS
		snap.SOCKS5 = detected.SOCKS5
		if detected.Source == "env" && detected.envHasAuth {
			snap.Username = detected.envUsername
			snap.Password = detected.envPassword
			snap.HasAuth = true
		}
		mergedBypass := make([]string, 0, len(detected.BypassEntries)+len(customBypass))
		mergedBypass = append(mergedBypass, detected.BypassEntries...)
		mergedBypass = append(mergedBypass, customBypass...)
		snap.BypassEntries = mergedBypass
		snap.Matcher = NewBypassMatcher(bypassPrivate, mergedBypass)

	case contracts.ProxyModeManual:
		snap.BypassEntries = customBypass
		snap.Matcher = NewBypassMatcher(bypassPrivate, customBypass)
		if settings != nil {
			if contracts.ResolveProxyUsePerProtocol(settings) {
				snap.HTTP = EndpointFromConfig(settings.HTTP)
				snap.HTTPS = EndpointFromConfig(settings.HTTPS)
				if !snap.HTTPS.Valid() && snap.HTTP.Valid() {
					snap.HTTPS = snap.HTTP
				}
				snap.SOCKS5 = EndpointFromConfig(settings.SOCKS5)
			} else if ep := EndpointFromConfig(settings.Unified); ep.Valid() {
				if ep.Protocol == contracts.ProxyProtocolSOCKS5 {
					snap.SOCKS5 = ep
				} else {
					snap.HTTP = ep
					snap.HTTPS = ep
				}
			}

			// 仅当凭据端点键非空且与当前端点严格一致时才加载密码，彻底阻断未绑定或跨主机密码复用。
			endpointKey := contracts.BuildProxyEndpointKey(settings)
			if auth != nil && endpointKey != "" && strings.TrimSpace(auth.Password) != "" {
				if strings.TrimSpace(auth.EndpointKey) == endpointKey {
					if resolvedPwd, ok := expandProxyEnvVar(auth.Password); ok && resolvedPwd != "" {
						snap.Username = strings.TrimSpace(auth.Username)
						snap.Password = resolvedPwd
						snap.HasAuth = true
					}
				}
			}
		}
	}

	return snap
}

var proxyEnvVarRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

func expandProxyEnvVar(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "!") {
		return "", false
	}
	missing := false
	out := proxyEnvVarRe.ReplaceAllStringFunc(raw, func(match string) string {
		sub := proxyEnvVarRe.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}
		val, ok := os.LookupEnv(sub[1])
		if !ok || strings.TrimSpace(val) == "" {
			missing = true
			return match
		}
		return val
	})
	if missing {
		return "", false
	}
	return out, true
}
