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

const (
	// MaxPreviewURLLength bounds the accepted URL length for preview requests.
	MaxPreviewURLLength = 2048
)

var (
	ErrURLTooLong          = errors.New("preview: url exceeds maximum length")
	ErrUnsupportedScheme   = errors.New("preview: only http and https schemes are allowed")
	ErrUserinfoNotAllowed  = errors.New("preview: url userinfo is not allowed")
	ErrPortNotAllowed      = errors.New("preview: non-default port is not allowed")
	ErrInvalidHost         = errors.New("preview: invalid url host")
	ErrIPLiteralNotAllowed = errors.New("preview: ip literal host is not allowed")
	ErrNonICANNHost        = errors.New("preview: host must have an ICANN public suffix")
	ErrBlockedIP           = errors.New("preview: resolved ip is in a blocked range")
	ErrTooManyRedirects    = errors.New("preview: too many redirects")
)

var blockedCIDRs = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // RFC 1122 "this host on this network"
	netip.MustParsePrefix("100.64.0.0/10"),   // RFC 6598 CGNAT shared address space
	netip.MustParsePrefix("192.0.0.0/24"),    // RFC 6890 IETF protocol assignments
	netip.MustParsePrefix("192.0.2.0/24"),    // RFC 5737 TEST-NET-1
	netip.MustParsePrefix("198.18.0.0/15"),   // RFC 2544 benchmarking
	netip.MustParsePrefix("198.51.100.0/24"), // RFC 5737 TEST-NET-2
	netip.MustParsePrefix("203.0.113.0/24"),  // RFC 5737 TEST-NET-3
	netip.MustParsePrefix("240.0.0.0/4"),     // RFC 1112 reserved & broadcast
	netip.MustParsePrefix("::/96"),           // Deprecated IPv4-compatible IPv6
	netip.MustParsePrefix("64:ff9b::/96"),    // RFC 6052 NAT64 well-known prefix
	netip.MustParsePrefix("64:ff9b:1::/48"),  // RFC 8215 NAT64 local-use prefix
	netip.MustParsePrefix("100::/64"),        // RFC 6666 discard-only
	netip.MustParsePrefix("2001::/32"),       // RFC 4380 Teredo tunneling
	netip.MustParsePrefix("2001:db8::/32"),   // RFC 3849 documentation
	netip.MustParsePrefix("2002::/16"),       // RFC 3056 6to4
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

// ValidatePreviewableWebURL enforces four SSRF guards on a candidate public web URL:
//  1. Length <= 2048 and http/https scheme only.
//  2. No userinfo (username or password).
//  3. Empty port or protocol default port (80 for http, 443 for https).
//  4. Non-IP hostname with a valid ICANN public suffix and registrable eTLD+1.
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

	// Reject all IPv4 and IPv6 literals directly.
	if _, err := netip.ParseAddr(host); err == nil {
		return nil, ErrIPLiteralNotAllowed
	}

	// Reject localhost and reserved internal names/suffixes.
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

	// Require an ICANN public suffix and a registrable eTLD+1 domain.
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

// IsPreviewableWebURL reports whether rawURL passes all SSRF URL checks.
func IsPreviewableWebURL(rawURL string) bool {
	_, err := ValidatePreviewableWebURL(rawURL)
	return err == nil
}

// IsBlockedIP reports whether addr is non-public and must be blocked by SSRF guards.
func IsBlockedIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	// Unmap IPv4-mapped IPv6 addresses (e.g. ::ffff:127.0.0.1) so IPv4 rules apply uniformly.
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

// canonicalCacheURL strips the fragment from u so cache keys deduplicate anchored links.
func canonicalCacheURL(u *url.URL) string {
	cp := *u
	cp.Fragment = ""
	cp.RawFragment = ""
	return cp.String()
}

type ipResolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

type safeClientConfig struct {
	timeout             time.Duration
	maxRedirects        int
	disableCompression  bool
	allowPrivateForTest bool
	resolver            ipResolver
	dialRaw             dialFunc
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
		Proxy:                 nil, // Never allow environment proxy to bypass SSRF dial checks.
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

	// Reject direct IP dials to blocked ranges (defense-in-depth).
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

	// Reject if ANY resolved address falls into a non-public range (blocks mixed-record DNS rebinding).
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
