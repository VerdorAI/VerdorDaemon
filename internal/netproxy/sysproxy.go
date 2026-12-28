package netproxy

import (
	"context"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
)

// ==============================
// 导出启动环境变量快照与跨平台探测器
// ==============================

const defaultSystemDetectCacheTTL = 15 * time.Second

// InitialEnvSnapshot 保存进程刚启动时的代理环境变量快照（防止后续操作污染系统探测结果）。
type InitialEnvSnapshot struct {
	HTTPProxy  string // 进程启动时捕获的 HTTP_PROXY / http_proxy 原始值
	HTTPSProxy string // 进程启动时捕获的 HTTPS_PROXY / https_proxy 原始值
	AllProxy   string // 进程启动时捕获的 ALL_PROXY / all_proxy 原始值
	NoProxy    string // 进程启动时捕获的 NO_PROXY / no_proxy 原始值
}

var (
	initialEnvOnce sync.Once
	initialEnvSnap InitialEnvSnapshot
)

// CaptureInitialProxyEnv 在进程启动最早期冻结一次原始代理环境变量快照。
func CaptureInitialProxyEnv() InitialEnvSnapshot {
	initialEnvOnce.Do(func() {
		initialEnvSnap = captureProxyEnvFromLookup(os.LookupEnv)
	})
	return initialEnvSnap
}

func captureProxyEnvFromLookup(lookup func(string) (string, bool)) InitialEnvSnapshot {
	first := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := lookup(k); ok && strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
		return ""
	}
	return InitialEnvSnapshot{
		HTTPProxy:  first("HTTP_PROXY", "http_proxy"),
		HTTPSProxy: first("HTTPS_PROXY", "https_proxy"),
		AllProxy:   first("ALL_PROXY", "all_proxy"),
		NoProxy:    first("NO_PROXY", "no_proxy"),
	}
}

// SystemProxyDetector 封装跨平台系统代理探测（带 15s TTL 缓存）。
type SystemProxyDetector struct {
	mu         sync.Mutex
	cached     DetectedSystemProxy
	cachedAt   time.Time
	ttl        time.Duration
	initialEnv InitialEnvSnapshot
	osDetectFn func(ctx context.Context) DetectedSystemProxy
	nowFn      func() time.Time
}

// NewSystemProxyDetector 创建默认跨平台系统代理探测器。
func NewSystemProxyDetector() *SystemProxyDetector {
	return &SystemProxyDetector{
		ttl:        defaultSystemDetectCacheTTL,
		initialEnv: CaptureInitialProxyEnv(),
		osDetectFn: detectOSSystemProxy,
		nowFn:      time.Now,
	}
}

// Detect 返回当前检测到的系统代理快照；forceRefresh 为 false 且缓存未过期时直接返回缓存结果。
func (d *SystemProxyDetector) Detect(ctx context.Context, forceRefresh bool) DetectedSystemProxy {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.nowFn()
	if !forceRefresh && !d.cachedAt.IsZero() && now.Sub(d.cachedAt) < d.ttl {
		return d.cached
	}

	snap := DetectFromInitialEnv(d.initialEnv, now)
	if !snap.Active {
		if d.osDetectFn != nil {
			osSnap := d.osDetectFn(ctx)
			if osSnap.DetectedAt.IsZero() {
				osSnap.DetectedAt = now
			}
			if osSnap.Active || osSnap.PACDetected {
				snap = osSnap
			}
		}
	}
	if snap.Source == "" {
		snap.Source = "none"
	}
	snap.DetectedAt = now
	d.cached = snap
	d.cachedAt = now
	return snap
}

// DetectFromInitialEnv 从进程启动初始环境变量解析系统代理快照（纯函数，便于测试）。
// 若原始环境变量内嵌 user:pass@ 凭据，仅保留在私有内存字段供 system 模式透传给传输层与按需桥接，
// ToProto 与外部摘要仍 100% 脱敏。
func DetectFromInitialEnv(env InitialEnvSnapshot, now time.Time) DetectedSystemProxy {
	snap := DetectedSystemProxy{
		Source:     "none",
		DetectedAt: now,
	}
	var httpUser, httpPass string
	var httpAuth bool
	if ep, u, p, hasAuth := parseProxyEnvURLWithAuth(env.HTTPProxy, contracts.ProxyProtocolHTTP); ep.Valid() {
		snap.HTTP = ep
		httpUser, httpPass, httpAuth = u, p, hasAuth
	}
	var httpsUser, httpsPass string
	var httpsAuth bool
	if ep, u, p, hasAuth := parseProxyEnvURLWithAuth(env.HTTPSProxy, contracts.ProxyProtocolHTTP); ep.Valid() {
		snap.HTTPS = ep
		httpsUser, httpsPass, httpsAuth = u, p, hasAuth
	}
	var allUser, allPass string
	var allAuth bool
	if ep, u, p, hasAuth := parseProxyEnvURLWithAuth(env.AllProxy, contracts.ProxyProtocolSOCKS5); ep.Valid() {
		allUser, allPass, allAuth = u, p, hasAuth
		if ep.Protocol == contracts.ProxyProtocolSOCKS5 {
			snap.SOCKS5 = ep
		} else {
			if snap.HTTP == nil {
				snap.HTTP = ep
			}
			if snap.HTTPS == nil {
				snap.HTTPS = ep
			}
		}
	}
	switch {
	case httpsAuth:
		snap.envUsername, snap.envPassword, snap.envHasAuth = httpsUser, httpsPass, true
	case httpAuth:
		snap.envUsername, snap.envPassword, snap.envHasAuth = httpUser, httpPass, true
	case allAuth:
		snap.envUsername, snap.envPassword, snap.envHasAuth = allUser, allPass, true
	}
	if env.NoProxy != "" {
		for _, item := range strings.Split(env.NoProxy, ",") {
			if norm, ok := NormalizeBypassEntry(item); ok {
				snap.BypassEntries = append(snap.BypassEntries, norm)
			}
		}
	}
	if snap.HTTP.Valid() || snap.HTTPS.Valid() || snap.SOCKS5.Valid() {
		snap.Active = true
		snap.Source = "env"
	}
	return snap
}

// ==============================
// 私有解析工具（供各平台探测文件共享）
// ==============================

func parseProxyEnvURL(raw, defaultProto string) *Endpoint {
	ep, _, _, _ := parseProxyEnvURLWithAuth(raw, defaultProto)
	return ep
}

func parseProxyEnvURLWithAuth(raw, defaultProto string) (*Endpoint, string, string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, "", "", false
	}
	if !strings.Contains(s, "://") {
		s = defaultProto + "://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return nil, "", "", false
	}
	proto, ok := contracts.NormalizeProxyProtocol(u.Scheme)
	if !ok {
		if strings.EqualFold(u.Scheme, "socks") {
			proto = contracts.ProxyProtocolSOCKS5
		} else {
			return nil, "", "", false
		}
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return nil, "", "", false
	}
	port := defaultPortForProto(proto)
	if pStr := u.Port(); pStr != "" {
		p, pErr := strconv.Atoi(pStr)
		if pErr != nil || p < 1 || p > 65535 {
			return nil, "", "", false
		}
		port = uint16(p)
	}
	var user, pass string
	var hasAuth bool
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
		if user != "" || pass != "" {
			hasAuth = true
		}
	}
	return &Endpoint{Protocol: proto, Host: host, Port: port}, user, pass, hasAuth
}

func defaultPortForProto(proto string) uint16 {
	switch proto {
	case contracts.ProxyProtocolHTTPS:
		return 443
	case contracts.ProxyProtocolSOCKS5:
		return 1080
	default:
		return 80
	}
}

func redactPACURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	return redact.SanitizeText(s)
}

// ParseScutilProxyOutput 解析 macOS `scutil --proxy` 标准输出（导出纯函数，跨平台可测）。
func ParseScutilProxyOutput(output string) DetectedSystemProxy {
	snap := DetectedSystemProxy{Source: "none"}
	kv := make(map[string]string)
	inExceptions := false
	var exceptions []string

	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || line == "<dictionary> {" {
			continue
		}
		if strings.HasPrefix(line, "ExceptionsList") && strings.Contains(line, "<array>") {
			inExceptions = true
			continue
		}
		if inExceptions {
			if line == "}" {
				inExceptions = false
				continue
			}
			if _, val, ok := strings.Cut(line, ":"); ok {
				if norm, valid := NormalizeBypassEntry(val); valid {
					exceptions = append(exceptions, norm)
				}
			}
			continue
		}
		if line == "}" {
			continue
		}
		if k, v, ok := strings.Cut(line, ":"); ok {
			kv[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}

	buildEP := func(enableKey, hostKey, portKey, proto string) *Endpoint {
		if kv[enableKey] != "1" {
			return nil
		}
		host := strings.TrimSpace(kv[hostKey])
		port, err := strconv.Atoi(strings.TrimSpace(kv[portKey]))
		if host == "" || err != nil || port < 1 || port > 65535 {
			return nil
		}
		return &Endpoint{Protocol: proto, Host: host, Port: uint16(port)}
	}

	snap.HTTP = buildEP("HTTPEnable", "HTTPProxy", "HTTPPort", contracts.ProxyProtocolHTTP)
	snap.HTTPS = buildEP("HTTPSEnable", "HTTPSProxy", "HTTPSPort", contracts.ProxyProtocolHTTP)
	snap.SOCKS5 = buildEP("SOCKSEnable", "SOCKSProxy", "SOCKSPort", contracts.ProxyProtocolSOCKS5)
	snap.BypassEntries = exceptions

	if kv["ProxyAutoConfigEnable"] == "1" {
		snap.PACDetected = true
		snap.PACURLRedacted = redactPACURL(kv["ProxyAutoConfigURLString"])
	}
	if snap.HTTP.Valid() || snap.HTTPS.Valid() || snap.SOCKS5.Valid() {
		snap.Active = true
		snap.Source = "macos_scutil"
	} else if snap.PACDetected {
		snap.Source = "macos_scutil"
	}
	return snap
}

// ParseWindowsProxyValues 解析 Windows Internet Settings 注册表值（导出纯函数，跨平台可测）。
func ParseWindowsProxyValues(proxyEnable uint64, proxyServer, proxyOverride, autoConfigURL string) DetectedSystemProxy {
	snap := DetectedSystemProxy{Source: "none"}
	if strings.TrimSpace(autoConfigURL) != "" {
		snap.PACDetected = true
		snap.PACURLRedacted = redactPACURL(autoConfigURL)
	}
	if proxyEnable == 1 && strings.TrimSpace(proxyServer) != "" {
		raw := strings.TrimSpace(proxyServer)
		if !strings.Contains(raw, "=") {
			if ep := parseProxyEnvURL(raw, contracts.ProxyProtocolHTTP); ep.Valid() {
				snap.HTTP = ep
				snap.HTTPS = ep
			}
		} else {
			for _, part := range strings.Split(raw, ";") {
				k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
				if !ok {
					continue
				}
				switch strings.ToLower(strings.TrimSpace(k)) {
				case "http":
					snap.HTTP = parseProxyEnvURL(v, contracts.ProxyProtocolHTTP)
				case "https":
					snap.HTTPS = parseProxyEnvURL(v, contracts.ProxyProtocolHTTP)
				case "socks", "socks5":
					snap.SOCKS5 = parseProxyEnvURL(v, contracts.ProxyProtocolSOCKS5)
				}
			}
		}
	}
	if strings.TrimSpace(proxyOverride) != "" {
		for _, item := range strings.Split(proxyOverride, ";") {
			if norm, ok := NormalizeBypassEntry(item); ok {
				snap.BypassEntries = append(snap.BypassEntries, norm)
			}
		}
	}
	if snap.HTTP.Valid() || snap.HTTPS.Valid() || snap.SOCKS5.Valid() {
		snap.Active = true
		snap.Source = "windows_registry"
	} else if snap.PACDetected {
		snap.Source = "windows_registry"
	}
	return snap
}

// ParseGSettingsIgnoreHosts 解析 GNOME `gsettings get org.gnome.system.proxy ignore-hosts`
// 返回的 GVariant 字符串数组（如 `['localhost', '127.0.0.0/8', '*.corp.local']` 或 `@as []`），
// 返回规范化去重后的绕过规则列表（导出纯函数，跨平台可测）。
func ParseGSettingsIgnoreHosts(raw string) []string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	// 兼容空数组带 GVariant 类型标注（如 "@as []"）。
	if strings.HasPrefix(s, "@as") {
		s = strings.TrimSpace(strings.TrimPrefix(s, "@as"))
	}
	if !strings.HasPrefix(s, "[") || !strings.HasSuffix(s, "]") {
		return nil
	}
	inner := strings.TrimSpace(s[1 : len(s)-1])
	if inner == "" {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	for _, token := range strings.Split(inner, ",") {
		item := strings.Trim(strings.TrimSpace(token), "'\"")
		norm, ok := NormalizeBypassEntry(item)
		if !ok {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out
}

// ParseKDEProxyConfig 解析 Linux KDE `~/.config/kioslaverc` 中的 `[Proxy Settings]` 分区，
// 兼容 KDE 空格分隔端口格式（如 `http://127.0.0.1 7890` / `socks://::1 1080`）与 `NoProxyFor` 绕过列表（导出纯函数，跨平台可测）。
func ParseKDEProxyConfig(raw string) DetectedSystemProxy {
	inProxySection := false
	kv := make(map[string]string)
	for _, rawLine := range strings.Split(raw, "\n") {
		line := strings.TrimSpace(rawLine)
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			inProxySection = strings.HasPrefix(line, "[Proxy Settings")
			continue
		}
		if !inProxySection || line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			kv[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}

	var bypass []string
	if !strings.EqualFold(kv["ReversedException"], "true") && kv["NoProxyFor"] != "" {
		seen := make(map[string]struct{})
		for _, part := range strings.FieldsFunc(kv["NoProxyFor"], func(r rune) bool {
			return r == ',' || r == ';'
		}) {
			norm, ok := NormalizeBypassEntry(part)
			if !ok {
				continue
			}
			if _, dup := seen[norm]; dup {
				continue
			}
			seen[norm] = struct{}{}
			bypass = append(bypass, norm)
		}
	}

	switch kv["ProxyType"] {
	case "1": // Manual
		snap := DetectedSystemProxy{
			Source:        "linux_kde",
			HTTP:          parseKDEProxyEndpoint(kv["httpProxy"], contracts.ProxyProtocolHTTP),
			HTTPS:         parseKDEProxyEndpoint(kv["httpsProxy"], contracts.ProxyProtocolHTTP),
			SOCKS5:        parseKDEProxyEndpoint(kv["socksProxy"], contracts.ProxyProtocolSOCKS5),
			BypassEntries: bypass,
		}
		if snap.HTTP.Valid() || snap.HTTPS.Valid() || snap.SOCKS5.Valid() {
			snap.Active = true
			return snap
		}
	case "2": // PAC
		if pac := kv["Proxy Config Script"]; pac != "" {
			return DetectedSystemProxy{
				Source:         "linux_kde",
				BypassEntries:  bypass,
				PACDetected:    true,
				PACURLRedacted: redactPACURL(pac),
			}
		}
	}
	return DetectedSystemProxy{Source: "none"}
}

func parseKDEProxyEndpoint(raw, defaultProto string) *Endpoint {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	// KDE kioslaverc 常见以空格分隔主机与端口，如 "http://127.0.0.1 7890" 或 "socks://::1 1080"。
	if fields := strings.Fields(s); len(fields) == 2 {
		if portNum, err := strconv.Atoi(fields[1]); err == nil && portNum >= 1 && portNum <= 65535 {
			hostPart := strings.TrimRight(fields[0], "/")
			if scheme, rest, hasScheme := strings.Cut(hostPart, "://"); hasScheme {
				if strings.Count(rest, ":") >= 2 && !strings.HasPrefix(rest, "[") {
					hostPart = scheme + "://[" + rest + "]"
				}
			} else if strings.Count(hostPart, ":") >= 2 && !strings.HasPrefix(hostPart, "[") {
				hostPart = "[" + hostPart + "]"
			}
			s = hostPart + ":" + fields[1]
		}
	}
	return parseProxyEnvURL(s, defaultProto)
}
