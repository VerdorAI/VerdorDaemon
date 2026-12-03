package preview

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/publicsuffix"
)

// ==============================
// 导出 URL 长度常量与 SSRF 错误哨兵
// ==============================

// MaxPreviewURLLength 限制单次链接预览请求允许接收的最大 URL 字节长度。
const MaxPreviewURLLength = 2048

// SSRF 校验与安全重定向拦截返回的哨兵错误，调用方可通过 errors.Is 区分拦截原因。
var (
	ErrURLTooLong          = errors.New("preview: url exceeds maximum length")              // 请求或重定向目标 URL 超过 MaxPreviewURLLength 长度上限。
	ErrUnsupportedScheme   = errors.New("preview: only http and https schemes are allowed") // URL 协议不是受支持的 http 或 https。
	ErrUserinfoNotAllowed  = errors.New("preview: url userinfo is not allowed")             // URL 中携带了被禁止的用户名或密码信息。
	ErrPortNotAllowed      = errors.New("preview: non-default port is not allowed")         // URL 指定了非协议默认端口（仅允许 http:80 与 https:443）。
	ErrInvalidHost         = errors.New("preview: invalid url host")                        // URL 为空、解析失败、含控制字符或缺少合法主机名。
	ErrIPLiteralNotAllowed = errors.New("preview: ip literal host is not allowed")          // 主机名为 IPv4、IPv6 或纯数字/十六进制 IP 字面量。
	ErrNonICANNHost        = errors.New("preview: host must have an ICANN public suffix")   // 主机名缺少 ICANN 公共后缀（或属于本地保留域/裸后缀）。
	ErrBlockedIP           = errors.New("preview: resolved ip is in a blocked range")       // DNS 解析结果命中私网、回环、链路本地或保留地址段。
	ErrTooManyRedirects    = errors.New("preview: too many redirects")                      // 跟随 HTTP 重定向的跳数超过安全上限。
)

// ==============================
// 导出公网 URL 与 IP 安全校验入口
// ==============================

// ValidatePreviewableWebURL 对候选公网网页 URL 执行四重 SSRF 安全校验：
//
//  1. 长度不超过 [MaxPreviewURLLength]（2048）、不含控制字符且协议仅限 http/https；
//  2. 禁止包含 userinfo（用户名或密码）；
//  3. 禁止非标准端口（仅允许省略端口、http:80 或 https:443）；
//  4. 拒绝所有 IP 字面量、本地保留标签，并要求主机名具备 ICANN 公共后缀及可注册的 eTLD+1。
func ValidatePreviewableWebURL(rawURL string) (*url.URL, error) {
	if rawURL == "" {
		return nil, ErrInvalidHost
	}
	if len(rawURL) > MaxPreviewURLLength {
		return nil, ErrURLTooLong
	}
	if strings.ContainsAny(rawURL, "\r\n\x00") {
		return nil, ErrInvalidHost
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidHost, err)
	}

	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, ErrUnsupportedScheme
	}
	if u.User != nil {
		return nil, ErrUserinfoNotAllowed
	}
	if u.Host == "" {
		return nil, ErrInvalidHost
	}

	port := u.Port()
	if port != "" {
		if (scheme == "http" && port != "80") || (scheme == "https" && port != "443") {
			return nil, ErrPortNotAllowed
		}
	}

	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	host = strings.Trim(host, "[]")
	if host == "" || strings.HasPrefix(host, ".") || strings.Contains(host, "..") || strings.ContainsAny(host, " \t/%@") {
		return nil, ErrInvalidHost
	}

	// 直接拒绝所有 IPv4 与 IPv6 字面量主机。
	if _, err := netip.ParseAddr(host); err == nil {
		return nil, ErrIPLiteralNotAllowed
	}

	// 拒绝 localhost 及常见本地/内网保留域名标签。
	if _, blocked := blockedHostLabels[host]; blocked {
		return nil, ErrNonICANNHost
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return nil, ErrNonICANNHost
	}
	tld := labels[len(labels)-1]
	if _, blocked := blockedHostLabels[tld]; blocked {
		return nil, ErrNonICANNHost
	}
	if isNumericLabel(tld) {
		return nil, ErrIPLiteralNotAllowed
	}

	// 要求域名持有 ICANN 管理的公共后缀与有效的可注册 eTLD+1 域。
	_, icann := publicsuffix.PublicSuffix(host)
	if !icann {
		return nil, ErrNonICANNHost
	}
	etld1, err := publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil || etld1 == "" {
		return nil, ErrNonICANNHost
	}

	u.Scheme = scheme
	return u, nil
}

// IsPreviewableWebURL 报告 rawURL 是否通过全部 SSRF URL 校验规则。
func IsPreviewableWebURL(rawURL string) bool {
	_, err := ValidatePreviewableWebURL(rawURL)
	return err == nil
}

// IsBlockedIP 报告 addr 是否属于非公网地址或受限地址段而必须被 SSRF 守卫拦截。
//
// 无效地址、回环、私有网段、链路本地、组播、未指定地址以及内置受限 CIDR 网段命中项均返回 true；
// 判断前会统一对 IPv4-mapped IPv6 地址执行 Unmap()。
func IsBlockedIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	// 还原 IPv4-mapped IPv6 地址（如 ::ffff:127.0.0.1），确保 IPv4 封禁规则统一生效。
	addr = addr.Unmap()

	if addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsInterfaceLocalMulticast() ||
		addr.IsUnspecified() {
		return true
	}

	for _, prefix := range blockedCIDRs {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// ==============================
// 私有封禁网段与安全 HTTP 拨号传输层
// ==============================

var blockedCIDRs = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // RFC 1122 本网络主机地址段
	netip.MustParsePrefix("100.64.0.0/10"),   // RFC 6598 运营商级 NAT 共享地址空间
	netip.MustParsePrefix("192.0.0.0/24"),    // RFC 6890 IETF 协议保留分配段
	netip.MustParsePrefix("192.0.2.0/24"),    // RFC 5737 TEST-NET-1 文档测试网段
	netip.MustParsePrefix("198.18.0.0/15"),   // RFC 2544 基准性能测试网段
	netip.MustParsePrefix("198.51.100.0/24"), // RFC 5737 TEST-NET-2 文档测试网段
	netip.MustParsePrefix("203.0.113.0/24"),  // RFC 5737 TEST-NET-3 文档测试网段
	netip.MustParsePrefix("240.0.0.0/4"),     // RFC 1112 保留及受限广播地址段
	netip.MustParsePrefix("::/96"),           // 已废弃的 IPv4 兼容 IPv6 前缀
	netip.MustParsePrefix("64:ff9b::/96"),    // RFC 6052 NAT64 知名转换前缀
	netip.MustParsePrefix("64:ff9b:1::/48"),  // RFC 8215 NAT64 本地使用前缀
	netip.MustParsePrefix("100::/64"),        // RFC 6666 丢弃专用前缀
	netip.MustParsePrefix("2001::/32"),       // RFC 4380 Teredo 隧道前缀
	netip.MustParsePrefix("2001:db8::/32"),   // RFC 3849 IPv6 文档示例前缀
	netip.MustParsePrefix("2002::/16"),       // RFC 3056 6to4 过渡前缀
}

var blockedHostLabels = map[string]struct{}{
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

func isNumericLabel(s string) bool {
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

// canonicalCacheURL 剔除 fragment 部分，使同一页面的不同锚点复用同一缓存键。
func canonicalCacheURL(u *url.URL) string {
	cp := *u
	cp.Fragment = ""
	cp.RawFragment = ""
	return cp.String()
}

type ipResolver interface {
	// LookupNetIP 解析给定主机名的所有 IPv4/IPv6 地址。
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

type safeClientConfig struct {
	timeout             time.Duration // 单次 HTTP 请求总超时与响应头读取超时
	maxRedirects        int           // 允许跟随的最大 HTTP 重定向跳数
	disableCompression  bool          // 是否禁用传输层自动解压以便上层限流解压
	allowPrivateForTest bool          // 是否豁免私网检查（仅限隔离单元测试）
	resolver            ipResolver    // 可注入的 DNS 解析器（nil 时使用 net.DefaultResolver）
	dialRaw             dialFunc      // 可注入的底层 TCP 拨号函数（nil 时使用 net.Dialer）
}

func newSafeHTTPClient(cfg safeClientConfig) *http.Client {
	resolver := cfg.resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	dialRaw := cfg.dialRaw
	if dialRaw == nil {
		baseDialer := &net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		dialRaw = baseDialer.DialContext
	}

	transport := &http.Transport{
		Proxy:                 nil, // 禁止读取环境变量代理以防止绕过拨号阶段 SSRF 校验。
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   3 * time.Second,
		ResponseHeaderTimeout: cfg.timeout,
		DisableCompression:    cfg.disableCompression,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return safeDialContext(ctx, network, addr, cfg.allowPrivateForTest, resolver, dialRaw)
		},
	}

	return &http.Client{
		Timeout:   cfg.timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > cfg.maxRedirects {
				return fmt.Errorf("%w: max %d", ErrTooManyRedirects, cfg.maxRedirects)
			}
			if !cfg.allowPrivateForTest {
				if _, err := ValidatePreviewableWebURL(req.URL.String()); err != nil {
					return err
				}
			}
			req.Header.Del("Authorization")
			req.Header.Del("Cookie")
			return nil
		},
	}
}

func safeDialContext(
	ctx context.Context,
	network, addr string,
	allowPrivateForTest bool,
	resolver ipResolver,
	dialRaw dialFunc,
) (net.Conn, error) {
	if allowPrivateForTest {
		return dialRaw(ctx, network, addr)
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidHost, err)
	}
	cleanHost := strings.Trim(strings.TrimSuffix(host, "."), "[]")

	// 纵深防御：若拨号目标本身为 IP 字面量，仍执行一次阻塞网段校验。
	if ip, parseErr := netip.ParseAddr(cleanHost); parseErr == nil {
		if IsBlockedIP(ip) {
			return nil, fmt.Errorf("%w: %s", ErrBlockedIP, ip)
		}
		return dialRaw(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
	}

	ips, err := resolver.LookupNetIP(ctx, "ip", cleanHost)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("%w: no addresses resolved for %s", ErrInvalidHost, cleanHost)
	}

	// 只要任意一个解析地址落入非公网段即整批拒绝，阻断混合记录 DNS 重绑定。
	safeIPs := make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		unmapped := ip.Unmap()
		if IsBlockedIP(unmapped) {
			return nil, fmt.Errorf("%w: %s resolved to %s", ErrBlockedIP, cleanHost, unmapped)
		}
		safeIPs = append(safeIPs, unmapped)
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
