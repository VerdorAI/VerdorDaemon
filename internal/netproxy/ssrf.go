package netproxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/publicsuffix"
)

// ==============================
// 导出双路径 SSRF 校验与安全传输层（design/0089 §5.2）
// ==============================

// SSRF 防护标准哨兵错误。
var (
	ErrSSRFInvalidURL          = errors.New("netproxy: invalid target url")
	ErrSSRFUnsupportedScheme   = errors.New("netproxy: only http and https schemes are allowed")
	ErrSSRFUserinfoNotAllowed  = errors.New("netproxy: url userinfo is not allowed")
	ErrSSRFIPLiteralNotAllowed = errors.New("netproxy: ip literal host is not allowed")
	ErrSSRFNonICANNHost        = errors.New("netproxy: host must have an ICANN public suffix")
	ErrSSRFBlockedIP           = errors.New("netproxy: target resolves to a blocked private or reserved ip")
)

// IPResolver 抽象 DNS 解析接口，便于单元测试注入确定性解析结果。
type IPResolver interface {
	// LookupNetIP 解析 host 对应的 IP 地址切片，network 遵循标准库 [net.Resolver.LookupNetIP] 约定。
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// DialFunc 抽象底层 TCP 拨号签名。
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// SSRFTransportOptions 配置双路径 SSRF 防护 [http.RoundTripper] 的行为参数。
type SSRFTransportOptions struct {
	Timeout               time.Duration              // 响应头超时与默认拨号超时上限
	DisableCompression    bool                       // 是否关闭自动解压（供 preview 限流解压）
	AllowPrivateForTest   bool                       // 仅限隔离单元测试豁免私网拦截
	AllowNonStandardPorts bool                       // 是否允许非 80/443 端口（host.http@v1 为 true，preview 与测速为 false）
	ValidateURL           func(rawURL string) error  // 可选自定义前置 URL 校验（nil 时采用内置公网校验）
	IsBlockedIP           func(addr netip.Addr) bool // 可选自定义 IP 封禁判断（nil 时采用内置 IsBlockedIP）
	Resolver              IPResolver                 // 可选自定义 DNS 解析器（nil 时使用 net.DefaultResolver）
	DialRaw               DialFunc                   // 可选底层直连拨号函数（nil 时使用 net.Dialer）
	DNSPrecheckTimeout    time.Duration              // 走代理前本地 DNS 防 Split-Horizon 检查超时（默认 1500ms）
}

var (
	fakeIPPrefix     = netip.MustParsePrefix("198.18.0.0/15")
	fakeIPv6Prefixes = []netip.Prefix{
		netip.MustParsePrefix("fc00::/18"),           // Clash / Mihomo 默认 fake-ip-range6
		netip.MustParsePrefix("fdfe:dcba:9876::/64"), // Sing-box 默认 inet6_range
	}
	fakeIPReservedAddrs = map[netip.Addr]struct{}{
		netip.MustParseAddr("198.18.0.0"):        {},
		netip.MustParseAddr("198.18.0.1"):        {}, // TUN 默认网关 / 本机虚拟网卡地址
		netip.MustParseAddr("198.18.0.2"):        {}, // TUN 默认内置 DNS 地址
		netip.MustParseAddr("198.19.255.255"):    {}, // 网段广播地址
		netip.MustParseAddr("fc00::"):            {},
		netip.MustParseAddr("fc00::1"):           {},
		netip.MustParseAddr("fc00::2"):           {},
		netip.MustParseAddr("fdfe:dcba:9876::"):  {},
		netip.MustParseAddr("fdfe:dcba:9876::1"): {},
		netip.MustParseAddr("fdfe:dcba:9876::2"): {},
	}
	// listLocalInterfaceAddrs 返回宿主机各网卡当前已绑定的本机 IP 集合，供直连 Fake-IP 校验排除本机接口（可由单测注入）。
	listLocalInterfaceAddrs = defaultLocalInterfaceAddrs
)

// IsFakeIP 报告 addr 是否落入 RFC 2544 虚拟地址段（198.18.0.0/15）。
// 主流桌面代理客户端（Clash / Mihomo / Surge / Sing-box）在 TUN + Fake-IP 模式下
// 会将本机 DNS 对公网域名的查询映射至该网段，其并非真实局域网或云元数据地址。
func IsFakeIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	return fakeIPPrefix.Contains(addr.Unmap().WithZone(""))
}

// SanitizeURLError 脱敏可能包含查询参数、片段或 Userinfo 的 [*url.Error]，避免敏感参数（如 code / sig）随错误进入日志。
func SanitizeURLError(err error) string {
	if err == nil {
		return ""
	}
	var uErr *url.Error
	if !errors.As(err, &uErr) || uErr == nil {
		return err.Error()
	}
	safeURL := stripURLSensitiveParts(uErr.URL)
	inner := ""
	if uErr.Err != nil {
		inner = SanitizeURLError(uErr.Err)
	}
	if safeURL == "" {
		return fmt.Sprintf("%s: %s", uErr.Op, inner)
	}
	return fmt.Sprintf("%s %q: %s", uErr.Op, safeURL, inner)
}

func stripURLSensitiveParts(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		if idx := strings.IndexAny(trimmed, "?#"); idx >= 0 {
			return trimmed[:idx]
		}
		return trimmed
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

func isFakeIPv6(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	unmapped := addr.Unmap().WithZone("")
	if !unmapped.Is6() {
		return false
	}
	for _, pfx := range fakeIPv6Prefixes {
		if pfx.Contains(unmapped) {
			return true
		}
	}
	return false
}

func defaultLocalInterfaceAddrs() []netip.Addr {
	ifAddrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	out := make([]netip.Addr, 0, len(ifAddrs))
	for _, a := range ifAddrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip == nil {
			continue
		}
		if parsed, ok := netip.AddrFromSlice(ip); ok {
			out = append(out, parsed.Unmap().WithZone(""))
		}
	}
	return out
}

func isReservedOrLocalFakeIP(addr netip.Addr, localAddrs []netip.Addr) bool {
	unmapped := addr.Unmap().WithZone("")
	if _, reserved := fakeIPReservedAddrs[unmapped]; reserved {
		return true
	}
	for _, local := range localAddrs {
		if local.IsValid() && local.Unmap().WithZone("") == unmapped {
			return true
		}
	}
	return false
}

// IsBlockedIP 报告 addr 是否命中回环、私网、链路本地、云元数据或保留地址段（统一剥离 IPv4-mapped 与 IPv6 Zone ID）。
func IsBlockedIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	addr = addr.Unmap().WithZone("")
	if addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsInterfaceLocalMulticast() ||
		addr.IsUnspecified() {
		return true
	}
	for _, pfx := range ssrfBlockedCIDRs {
		if pfx.Contains(addr) {
			return true
		}
	}
	return false
}

// ValidatePublicWebURL 对候选公网 HTTP/HTTPS 目标执行 SSRF 预检：
// 拒绝非 http(s)、userinfo、IP 字面量、本地保留域及非 ICANN 公共后缀域名；
// 当 allowNonStandardPorts 为 false 时额外拒绝非 80/443 端口。
func ValidatePublicWebURL(rawURL string, allowNonStandardPorts bool) (*url.URL, error) {
	if rawURL == "" || len(rawURL) > 2048 || strings.ContainsAny(rawURL, "\r\n\x00") {
		return nil, ErrSSRFInvalidURL
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSSRFInvalidURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, ErrSSRFUnsupportedScheme
	}
	if u.User != nil {
		return nil, ErrSSRFUserinfoNotAllowed
	}
	if u.Host == "" {
		return nil, ErrSSRFInvalidURL
	}
	if !allowNonStandardPorts {
		if port := u.Port(); port != "" {
			if (scheme == "http" && port != "80") || (scheme == "https" && port != "443") {
				return nil, fmt.Errorf("%w: non-default port %s", ErrSSRFInvalidURL, port)
			}
		}
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	host = strings.Trim(host, "[]")
	if host == "" || strings.HasPrefix(host, ".") || strings.Contains(host, "..") || strings.ContainsAny(host, " \t/%@") {
		return nil, ErrSSRFInvalidURL
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return nil, ErrSSRFIPLiteralNotAllowed
	}
	if _, blocked := ssrfBlockedHostLabels[host]; blocked {
		return nil, ErrSSRFNonICANNHost
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return nil, ErrSSRFNonICANNHost
	}
	tld := labels[len(labels)-1]
	if _, blocked := ssrfBlockedHostLabels[tld]; blocked {
		return nil, ErrSSRFNonICANNHost
	}
	if isAllDigitsOrHex(tld) {
		return nil, ErrSSRFIPLiteralNotAllowed
	}
	suffix, icann := publicsuffix.PublicSuffix(host)
	if !icann {
		// Mozilla PSL 的 PRIVATE 段包含 githubusercontent.com、github.io、pages.dev 等合法公网多租户域名：
		// 其公共后缀含点且根顶级域属于 ICANN，与 `.internal`/`.corp`/`.k8s` 等非 ICANN 内网后缀严格区分。
		if !strings.Contains(suffix, ".") {
			return nil, ErrSSRFNonICANNHost
		}
		if _, tldICANN := publicsuffix.PublicSuffix(tld); !tldICANN {
			return nil, ErrSSRFNonICANNHost
		}
	}
	if etld1, err := publicsuffix.EffectiveTLDPlusOne(host); err != nil || etld1 == "" {
		return nil, ErrSSRFNonICANNHost
	}
	u.Scheme = scheme
	return u, nil
}

// NewSSRFProtectedRoundTripper 构建双路径 SSRF 安全传输器（preview 与 host.http@v1 共用）：
//
//   - 当目标走直连（或命中绕过名单）时：使用 Proxy: nil + safeDialContext 锁定公网 safeIP，免疫 DNS Rebinding；
//   - 当目标经代理转发时：先校验目标 URL 合法性并执行 1.5s 本地 DNS 防 Split-Horizon 检查，再使用干净 Dialer
//     连接代理服务器本身（如 127.0.0.1:7890 或内网企业代理），绝不误杀代理地址。
func NewSSRFProtectedRoundTripper(mgr *Manager, profile HTTPProfile, opts SSRFTransportOptions) http.RoundTripper {
	if opts.Timeout <= 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.DNSPrecheckTimeout <= 0 {
		opts.DNSPrecheckTimeout = 1500 * time.Millisecond
	}
	if opts.Resolver == nil {
		opts.Resolver = net.DefaultResolver
	}
	if opts.IsBlockedIP == nil {
		opts.IsBlockedIP = IsBlockedIP
	}
	if opts.ValidateURL == nil {
		allowPorts := opts.AllowNonStandardPorts
		opts.ValidateURL = func(raw string) error {
			_, err := ValidatePublicWebURL(raw, allowPorts)
			return err
		}
	}
	if opts.DialRaw == nil {
		d := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
		opts.DialRaw = d.DialContext
	}

	directTransport := &http.Transport{
		Proxy:                 nil,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: opts.Timeout,
		DisableCompression:    opts.DisableCompression,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return safeDialContext(ctx, network, addr, opts.AllowPrivateForTest, opts.Resolver, opts.IsBlockedIP, opts.DialRaw)
		},
	}

	rt := &ssrfDualPathRoundTripper{
		mgr:             mgr,
		profile:         profile,
		opts:            opts,
		directTransport: directTransport,
	}
	return rt
}

// ==============================
// 私有双路径实现与封禁表
// ==============================

type ssrfDualPathRoundTripper struct {
	mgr             *Manager
	profile         HTTPProfile
	opts            SSRFTransportOptions
	directTransport *http.Transport

	mu              sync.Mutex
	cachedGen       uint64
	cachedProxiedTr *http.Transport
}

// RoundTrip 实现 [http.RoundTripper]，按当前代理快照与绕过名单在直连锁定安全 IP 与代理防 Split-Horizon 路径间路由请求。
func (r *ssrfDualPathRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, ErrSSRFInvalidURL
	}
	if !r.opts.AllowPrivateForTest {
		if err := r.opts.ValidateURL(req.URL.String()); err != nil {
			return nil, err
		}
	}

	var snap *ResolvedProxy
	if r.mgr != nil {
		snap = r.mgr.Snapshot()
	}

	// 判断是否走代理：快照生效、目标未命中绕过名单且存在对应协议上游端点。
	if snap != nil && snap.EffectiveForProfile(r.profile) && !snap.Matcher.ShouldBypass(req.URL.Host) {
		if ep := snap.SelectEndpointForScheme(req.URL.Scheme); ep != nil {
			if !r.opts.AllowPrivateForTest {
				if err := r.precheckProxiedTarget(req.Context(), req.URL); err != nil {
					return nil, err
				}
			}
			tr := r.getOrBuildProxiedTransport(snap)
			return tr.RoundTrip(req)
		}
	}

	return r.directTransport.RoundTrip(req)
}

func (r *ssrfDualPathRoundTripper) precheckProxiedTarget(ctx context.Context, target *url.URL) error {
	host := strings.ToLower(strings.Trim(strings.TrimSuffix(target.Hostname(), "."), "[]"))
	if host == "" {
		return ErrSSRFInvalidURL
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		if r.opts.IsBlockedIP(ip.Unmap().WithZone("")) {
			return fmt.Errorf("%w: %s", ErrSSRFBlockedIP, ip)
		}
		return nil
	}
	// 短超时本地 DNS 预检：若本地可解析且任一非 Fake-IP 地址命中私网/回环/云元数据，立即阻断 Split-Horizon 内网穿透；
	// 若本地 DNS 返回 198.18.0.0/15 或主流双栈 Fake-IPv6 段（fc00::/18、fdfe:dcba:9876::/64）或处于无本地公网 DNS
	// 的隔离企业网，则凭已通过 ValidateURL 的合法 ICANN 公网域名交由上游代理完成真实解析（BUG 0192）。
	dnsCtx, cancel := context.WithTimeout(ctx, r.opts.DNSPrecheckTimeout)
	defer cancel()
	ips, err := r.opts.Resolver.LookupNetIP(dnsCtx, "ip", host)
	if err == nil && len(ips) > 0 {
		for _, ip := range ips {
			unmapped := ip.Unmap().WithZone("")
			if IsFakeIP(unmapped) || isFakeIPv6(unmapped) {
				continue
			}
			if r.opts.IsBlockedIP(unmapped) {
				return fmt.Errorf("%w: %s resolved to %s", ErrSSRFBlockedIP, host, unmapped)
			}
		}
	}
	return nil
}

func (r *ssrfDualPathRoundTripper) getOrBuildProxiedTransport(snap *ResolvedProxy) *http.Transport {
	r.mu.Lock()
	if r.cachedProxiedTr != nil && r.cachedGen == snap.Generation {
		tr := r.cachedProxiedTr
		r.mu.Unlock()
		return tr
	}
	old := r.cachedProxiedTr
	tr := buildTransportForSnapshot(snap, r.profile, r.opts.Timeout, r.opts.DisableCompression, r.opts.DialRaw)
	r.cachedProxiedTr = tr
	r.cachedGen = snap.Generation
	r.mu.Unlock()

	if old != nil {
		old.CloseIdleConnections()
	}
	if r.mgr != nil {
		r.mgr.trackTransport(tr)
	}
	return tr
}

func safeDialContext(
	ctx context.Context,
	network, addr string,
	allowPrivateForTest bool,
	resolver IPResolver,
	isBlocked func(netip.Addr) bool,
	dialRaw DialFunc,
) (net.Conn, error) {
	if allowPrivateForTest {
		return dialRaw(ctx, network, addr)
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSSRFInvalidURL, err)
	}
	cleanHost := strings.Trim(strings.TrimSuffix(host, "."), "[]")
	if ip, parseErr := netip.ParseAddr(cleanHost); parseErr == nil {
		unmapped := ip.Unmap().WithZone("")
		if isBlocked(unmapped) {
			return nil, fmt.Errorf("%w: %s", ErrSSRFBlockedIP, ip)
		}
		return dialRaw(ctx, network, net.JoinHostPort(unmapped.String(), port))
	}
	ips, err := resolver.LookupNetIP(ctx, "ip", cleanHost)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("%w: no addresses resolved for %s", ErrSSRFInvalidURL, cleanHost)
	}
	safeIPs := make([]netip.Addr, 0, len(ips))
	var (
		hasV4Fake, hasV4Public bool
		hasV6Fake, hasV6Public bool
		localAddrs             []netip.Addr
		localAddrsLoaded       bool
	)
	loadLocalAddrs := func() []netip.Addr {
		if !localAddrsLoaded {
			localAddrsLoaded = true
			if listLocalInterfaceAddrs != nil {
				localAddrs = listLocalInterfaceAddrs()
			}
		}
		return localAddrs
	}
	for _, ip := range ips {
		unmapped := ip.Unmap().WithZone("")
		if IsFakeIP(unmapped) {
			if isReservedOrLocalFakeIP(unmapped, loadLocalAddrs()) {
				return nil, fmt.Errorf("%w: %s resolved to local or reserved fake-ip %s", ErrSSRFBlockedIP, cleanHost, unmapped)
			}
			hasV4Fake = true
			safeIPs = append(safeIPs, unmapped)
			continue
		}
		if isFakeIPv6(unmapped) {
			if isReservedOrLocalFakeIP(unmapped, loadLocalAddrs()) {
				return nil, fmt.Errorf("%w: %s resolved to local or reserved fake-ip %s", ErrSSRFBlockedIP, cleanHost, unmapped)
			}
			hasV6Fake = true
			safeIPs = append(safeIPs, unmapped)
			continue
		}
		if isBlocked(unmapped) {
			return nil, fmt.Errorf("%w: %s resolved to %s", ErrSSRFBlockedIP, cleanHost, unmapped)
		}
		if unmapped.Is4() {
			hasV4Public = true
		} else {
			hasV6Public = true
		}
		safeIPs = append(safeIPs, unmapped)
	}
	// 按协议族校验一致性：同一协议族内同时混杂公网地址与 Fake-IP 时拒绝（防畸形 DNS 投毒），
	// 允许合法双栈场景（例如 IPv4 全部走 TUN Fake-IP 且 IPv6 全部返回真实公网 AAAA 或 Fake-IPv6）。
	if (hasV4Fake && hasV4Public) || (hasV6Fake && hasV6Public) {
		return nil, fmt.Errorf("%w: %s resolved to mixed fake-ip and public addresses in same address family", ErrSSRFBlockedIP, cleanHost)
	}
	var lastErr error
	for _, ip := range safeIPs {
		conn, dialErr := dialRaw(ctx, network, net.JoinHostPort(ip.String(), port))
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}
	return nil, lastErr
}

var ssrfBlockedCIDRs = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("::/96"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
}

var ssrfBlockedHostLabels = map[string]struct{}{
	"localhost":   {},
	"local":       {},
	"localdomain": {},
	"internal":    {},
	"lan":         {},
	"intranet":    {},
	"corp":        {},
	"private":     {},
	"arpa":        {},
	"invalid":     {},
}

func isAllDigitsOrHex(s string) bool {
	if s == "" {
		return false
	}
	if strings.HasPrefix(s, "0x") && len(s) > 2 {
		for _, r := range s[2:] {
			if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
				return false
			}
		}
		return true
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
