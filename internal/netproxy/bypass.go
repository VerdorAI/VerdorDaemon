package netproxy

import (
	"fmt"
	"net"
	"net/netip"
	"strings"
	"unicode"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出锁定回环常量与 BypassMatcher
// ==============================

// LockedLoopbackEntries 是永久锁定、绝不允许移除或覆盖的本机回环直连规则列表。
var LockedLoopbackEntries = []string{"localhost", "127.0.0.1", "::1", "[::1]"}

// privateBypassPrefixes 定义勾选「局域网与内网地址直连」时额外绕过的 RFC1918 / 链路本地 / Tailscale CGNAT 网段。
var privateBypassPrefixes = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("100.64.0.0/10"), // Tailscale / CGNAT
	netip.MustParsePrefix("fc00::/7"),      // IPv6 ULA
	netip.MustParsePrefix("fe80::/10"),     // IPv6 Link-Local
}

// BypassMatcher 负责对目标主机名或 IP 执行零分配快速的代理绕过判断，并输出跨语言兼容的 NO_PROXY 字符串。
type BypassMatcher struct {
	bypassPrivate bool
	exactHosts    map[string]struct{} // 精确域名或 IP（小写、无末尾点、无方括号）
	suffixDomains []string            // ".example.com" 形态的后缀域名匹配规则
	prefixes      []netip.Prefix      // CIDR 网段匹配规则
	wildcardAll   bool                // 是否包含 "*" 全部直连通配符
	rawCustom     []string            // 去重清洗后的用户自定义规则（用于生成 NO_PROXY）
}

// NewBypassMatcher 根据「局域网直连开关」与自定义绕过条目构建不可变 [BypassMatcher]。
// 无论输入为何，本机回环（localhost / 127.0.0.0/8 / ::1）永远处于强制绕过集合中。
func NewBypassMatcher(bypassPrivate bool, entries []string) *BypassMatcher {
	m := &BypassMatcher{
		bypassPrivate: bypassPrivate,
		exactHosts: map[string]struct{}{
			"localhost": {},
			"127.0.0.1": {},
			"::1":       {},
		},
		prefixes: []netip.Prefix{
			netip.MustParsePrefix("127.0.0.0/8"),
			netip.MustParsePrefix("::1/128"),
		},
	}
	if bypassPrivate {
		m.prefixes = append(m.prefixes, privateBypassPrefixes...)
		m.suffixDomains = append(m.suffixDomains, ".local", ".localhost", ".lan", ".internal")
	}

	seen := make(map[string]struct{}, len(entries))
	for _, raw := range entries {
		norm, ok := NormalizeBypassEntry(raw)
		if !ok {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		m.rawCustom = append(m.rawCustom, norm)

		if norm == "*" {
			m.wildcardAll = true
			continue
		}
		if norm == "<local>" {
			// Windows <local> 语义：无点短主机名（如 intranet）直连，在 ShouldBypass 中单独处理。
			m.exactHosts["<local>"] = struct{}{}
			continue
		}
		if pfx, err := netip.ParsePrefix(norm); err == nil {
			m.prefixes = append(m.prefixes, pfx)
			continue
		}
		if addr, err := netip.ParseAddr(strings.Trim(norm, "[]")); err == nil {
			m.exactHosts[addr.Unmap().WithZone("").String()] = struct{}{}
			continue
		}
		if strings.HasPrefix(norm, ".") {
			m.suffixDomains = append(m.suffixDomains, norm)
			continue
		}
		// 无前导点的域名：精确匹配自身，同时兼容其子域（与 curl/Go/Chromium 常用语义一致）。
		m.exactHosts[norm] = struct{}{}
		m.suffixDomains = append(m.suffixDomains, "."+norm)
	}
	return m
}

// ShouldBypass 判断目标主机（可带端口或 IPv6 方括号，如 "api.corp.internal:443" 或 "[::1]:8080"）是否应绕过代理直连。
func (m *BypassMatcher) ShouldBypass(hostPortOrHost string) bool {
	host := extractHost(hostPortOrHost)
	if host == "" {
		return true
	}
	// 硬保底：回环地址恒定直连，不依赖任何配置。
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		addr = addr.Unmap().WithZone("")
		if addr.IsLoopback() || addr.IsUnspecified() {
			return true
		}
		if m == nil {
			return false
		}
		if m.wildcardAll {
			return true
		}
		if _, ok := m.exactHosts[addr.String()]; ok {
			return true
		}
		for _, pfx := range m.prefixes {
			if pfx.Contains(addr) {
				return true
			}
		}
		return false
	}

	if m == nil {
		return false
	}
	if m.wildcardAll {
		return true
	}
	if _, ok := m.exactHosts[host]; ok {
		return true
	}
	// 若包含 <local> 或启用私网直连，无点单标签主机名（如公司内网短名）直连。
	if !strings.Contains(host, ".") {
		if m.bypassPrivate {
			return true
		}
		if _, ok := m.exactHosts["<local>"]; ok {
			return true
		}
	}
	for _, suf := range m.suffixDomains {
		if strings.HasSuffix(host, suf) || host == strings.TrimPrefix(suf, ".") {
			return true
		}
	}
	return false
}

// NoProxyValue 生成跨 Go / Node.js / Python / curl / Git 通用的逗号分隔 NO_PROXY 字符串。
// 始终以锁定的回环地址开头，并自动将 "*.domain" 转换为跨端通用的 ".domain"。
func (m *BypassMatcher) NoProxyValue() string {
	out := make([]string, 0, len(LockedLoopbackEntries)+len(m.rawCustom)+8)
	seen := make(map[string]struct{}, 16)
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" || v == "<local>" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	for _, locked := range LockedLoopbackEntries {
		add(locked)
	}
	if m != nil && m.bypassPrivate {
		add(".local")
		add("10.0.0.0/8")
		add("172.16.0.0/12")
		add("192.168.0.0/16")
		add("169.254.0.0/16")
		add("100.64.0.0/10")
	}
	if m != nil {
		for _, item := range m.rawCustom {
			add(item)
		}
	}
	return strings.Join(out, ",")
}

// ValidateBypassList 校验并规范化绕过名单列表（最多 MaxProxyBypassEntries=128 条）。
func ValidateBypassList(raw []string) ([]string, error) {
	if len(raw) > contracts.MaxProxyBypassEntries {
		return nil, contracts.NewCodedError(
			contracts.ErrConfigInvalid,
			contracts.ReasonProxyInvalidBypassRule,
			fmt.Sprintf("network_proxy.bypass_list exceeds maximum %d entries (got %d)", contracts.MaxProxyBypassEntries, len(raw)),
			nil,
		).WithViolations(contracts.NewFieldViolation("network_proxy.bypass_list", contracts.ReasonProxyInvalidBypassRule, nil))
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		norm, ok := NormalizeBypassEntry(trimmed)
		if !ok {
			return nil, contracts.NewCodedError(
				contracts.ErrConfigInvalid,
				contracts.ReasonProxyInvalidBypassRule,
				fmt.Sprintf("invalid network_proxy bypass rule %q", trimmed),
				nil,
			).WithViolations(contracts.NewFieldViolation("network_proxy.bypass_list", contracts.ReasonProxyInvalidBypassRule, nil))
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out, nil
}

// NormalizeBypassEntry 校验并规范化单条绕过规则：
//   - 将 "*.corp.internal" 转为跨生态通用的 ".corp.internal"；
//   - 拒绝空白、控制字符、路径斜杠（非 CIDR）、协议头与 "@" 凭据片段。
func NormalizeBypassEntry(raw string) (string, bool) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" || len(s) > 255 {
		return "", false
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", false
		}
	}
	if s == "*" || s == "<local>" {
		return s, true
	}
	if strings.Contains(s, "://") || strings.Contains(s, "@") || strings.Contains(s, "\\") || strings.Contains(s, ",") || strings.Contains(s, ";") {
		return "", false
	}
	// CIDR 网段（允许单斜杠）。
	if strings.Contains(s, "/") {
		pfx, err := netip.ParsePrefix(s)
		if err != nil {
			return "", false
		}
		return pfx.Masked().String(), true
	}
	// 裸 IPv4 / IPv6（兼容 [::1] 并剥离 Zone ID）。
	unbracket := strings.Trim(s, "[]")
	if addr, err := netip.ParseAddr(unbracket); err == nil {
		return addr.Unmap().WithZone("").String(), true
	}
	// "*.example.com" -> ".example.com"
	if strings.HasPrefix(s, "*.") {
		s = s[1:]
	}
	// 不允许其余通配符位置（如 foo*bar.com）或空点。
	if strings.Contains(s, "*") || strings.Contains(s, "..") || s == "." || strings.Contains(s, ":") {
		return "", false
	}
	s = strings.TrimSuffix(s, ".")
	if s == "" || s == "." {
		return "", false
	}
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '.' || r == '_') {
			return "", false
		}
	}
	return s, true
}

// ==============================
// 私有辅助函数
// ==============================

func extractHost(hostPortOrHost string) string {
	s := strings.TrimSpace(hostPortOrHost)
	if s == "" {
		return ""
	}
	if h, _, err := net.SplitHostPort(s); err == nil {
		s = h
	}
	s = strings.TrimPrefix(s, "[")
	s = strings.TrimSuffix(s, "]")
	s = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(s)), ".")
	return s
}
