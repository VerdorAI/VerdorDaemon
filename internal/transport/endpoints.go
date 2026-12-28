package transport

import (
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

// ==============================
// 导出网卡直连端点分类常量与无状态探测接口（design/0085）
// ==============================

// 候选直连端点的标准分类标识与宣告上限常量。
const (
	DirectEndpointKindLAN       = "lan"       // 局域网私有地址直连端点（RFC1918 与非 Tailscale IPv6 ULA）
	DirectEndpointKindTailscale = "tailscale" // Tailscale 加密组网 TUN 端点（100.64.0.0/10 或 fd7a:115c:a1e0::/48）
	DirectEndpointKindCustom    = "custom"    // 用户手工配置的自定义宣告地址端点
	MaxDirectEndpoints          = 8           // 单次对外宣告候选直连端点的最大条数上限
)

// InterfaceSnapshot 描述单个网络接口的无状态快照，用于将网卡探测与纯函数分类解耦并支撑确定性单测。
type InterfaceSnapshot struct {
	Name  string     // 操作系统网络接口名称（如 en0、utun4、tailscale0）
	Flags net.Flags  // 接口状态与能力标志位（FlagUp、FlagLoopback、FlagPointToPoint 等）
	Addrs []net.Addr // 绑定在该接口上的 IP 地址列表
}

// DiscoverDirectEndpoints 基于 Go 标准库 net.Interfaces() 与用户自定义 advertiseAddrs 探测并分类
// 当前宿主机可对外宣告的候选直连端点（去重、确定性排序并截断至最多 8 条）。
func DiscoverDirectEndpoints(listenPort int, advertiseAddrs []string) []contracts.DirectEndpoint {
	var snaps []InterfaceSnapshot
	if listenPort > 0 && listenPort <= 65535 {
		if ifaces, err := net.Interfaces(); err == nil {
			snaps = make([]InterfaceSnapshot, 0, len(ifaces))
			for _, iface := range ifaces {
				addrs, aErr := iface.Addrs()
				if aErr != nil {
					continue
				}
				snaps = append(snaps, InterfaceSnapshot{
					Name:  iface.Name,
					Flags: iface.Flags,
					Addrs: addrs,
				})
			}
		}
	}
	return DiscoverDirectEndpointsFromSnapshots(snaps, listenPort, advertiseAddrs)
}

// DiscoverDirectEndpointsFromSnapshots 对给定的网络接口快照与自定义宣告地址执行无状态分类、过滤、去重与上限截断：
//   - 过滤未启用接口、Loopback、Link-Local、组播/未指定地址及常见容器/虚拟化网桥接口；
//   - tailscale 类别必须同时命中 100.64.0.0/10 或 fd7a:115c:a1e0::/48 且具备点对点 TUN 特征（防运营商 CGNAT 误判）；
//   - lan 类别匹配 RFC1918 私网与非 Tailscale 的 IPv6 ULA（fc00::/7 排除 fd7a:115c:a1e0::/48）；
//   - custom 类别吸纳合法的 advertiseAddrs（host:port，<= 128 字节）；
//   - 按 lan -> tailscale -> custom 排序并截断至最多 8 条。
func DiscoverDirectEndpointsFromSnapshots(snaps []InterfaceSnapshot, listenPort int, advertiseAddrs []string) []contracts.DirectEndpoint {
	candidates := make([]contracts.DirectEndpoint, 0, 16)

	if listenPort > 0 && listenPort <= 65535 {
		portStr := strconv.Itoa(listenPort)
		for _, iface := range snaps {
			if iface.Flags&net.FlagUp == 0 {
				continue
			}
			if iface.Flags&net.FlagLoopback != 0 {
				continue
			}
			if isVirtualOrContainerInterface(iface.Name) {
				continue
			}
			for _, rawAddr := range iface.Addrs {
				ip, ones, ok := extractIPAndPrefixLen(rawAddr)
				if !ok {
					continue
				}
				addr, ok := netip.AddrFromSlice(ip)
				if !ok {
					continue
				}
				addr = addr.Unmap()
				if !addr.IsValid() ||
					addr.IsUnspecified() ||
					addr.IsLoopback() ||
					addr.IsLinkLocalUnicast() ||
					addr.IsLinkLocalMulticast() ||
					addr.IsMulticast() ||
					addr.IsInterfaceLocalMulticast() {
					continue
				}

				if isTailscaleRange(addr) {
					if hasTailscaleInterfaceCharacteristics(iface.Name, iface.Flags, addr, ones) {
						candidates = append(candidates, contracts.DirectEndpoint{
							Kind: DirectEndpointKindTailscale,
							Addr: net.JoinHostPort(addr.String(), portStr),
						})
					}
					// 落入 100.64.0.0/10 或 Tailscale ULA 但不满足 TUN/P2P 特征时直接跳过（避免运营商 CGNAT 误归入 LAN/Tailscale）。
					continue
				}

				if isLANPrivateAddr(addr) {
					candidates = append(candidates, contracts.DirectEndpoint{
						Kind: DirectEndpointKindLAN,
						Addr: net.JoinHostPort(addr.String(), portStr),
					})
				}
			}
		}
	}

	for _, raw := range advertiseAddrs {
		trimmed := strings.TrimSpace(raw)
		if !isValidCustomAdvertiseAddr(trimmed) {
			continue
		}
		candidates = append(candidates, contracts.DirectEndpoint{
			Kind: DirectEndpointKindCustom,
			Addr: trimmed,
		})
	}

	if len(candidates) == 0 {
		return nil
	}

	sort.Slice(candidates, func(i, j int) bool {
		ri := directEndpointKindRank(candidates[i].Kind)
		rj := directEndpointKindRank(candidates[j].Kind)
		if ri != rj {
			return ri < rj
		}
		return candidates[i].Addr < candidates[j].Addr
	})

	deduped := make([]contracts.DirectEndpoint, 0, min(len(candidates), MaxDirectEndpoints))
	seenAddr := make(map[string]struct{}, len(candidates))
	for _, ep := range candidates {
		if _, dup := seenAddr[ep.Addr]; dup {
			continue
		}
		seenAddr[ep.Addr] = struct{}{}
		deduped = append(deduped, ep)
		if len(deduped) >= MaxDirectEndpoints {
			break
		}
	}
	return deduped
}

// IsPrivateOrTailscaleIP 判断入站连接源 IP 是否仅属于允许直连入站的私网/Tailscale/回环地址段：
// Loopback（127.0.0.0/8、::1）、RFC1918（10/8、172.16/12、192.168/16）、RFC4193 ULA（fc00::/7）
// 或 Tailscale（100.64.0.0/10、fd7a:115c:a1e0::/48）。公网 IPv4/IPv6 与其余地址一律返回 false。
func IsPrivateOrTailscaleIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	if !addr.IsValid() || addr.IsUnspecified() || addr.IsMulticast() {
		return false
	}
	if addr.IsLoopback() {
		return true
	}
	if addr.Is4() {
		return rfc1918Prefix10.Contains(addr) ||
			rfc1918Prefix172.Contains(addr) ||
			rfc1918Prefix192.Contains(addr) ||
			tailscaleV4Prefix.Contains(addr)
	}
	if addr.Is6() {
		return ulaV6Prefix.Contains(addr) || tailscaleV6Prefix.Contains(addr)
	}
	return false
}

// ==============================
// 私有地址段前缀与虚拟网卡过滤辅助
// ==============================

var (
	rfc1918Prefix10   = netip.MustParsePrefix("10.0.0.0/8")
	rfc1918Prefix172  = netip.MustParsePrefix("172.16.0.0/12")
	rfc1918Prefix192  = netip.MustParsePrefix("192.168.0.0/16")
	tailscaleV4Prefix = netip.MustParsePrefix("100.64.0.0/10")
	ulaV6Prefix       = netip.MustParsePrefix("fc00::/7")
	tailscaleV6Prefix = netip.MustParsePrefix("fd7a:115c:a1e0::/48")
)

func isTailscaleRange(addr netip.Addr) bool {
	if addr.Is4() {
		return tailscaleV4Prefix.Contains(addr)
	}
	if addr.Is6() {
		return tailscaleV6Prefix.Contains(addr)
	}
	return false
}

func isLANPrivateAddr(addr netip.Addr) bool {
	if addr.Is4() {
		return rfc1918Prefix10.Contains(addr) ||
			rfc1918Prefix172.Contains(addr) ||
			rfc1918Prefix192.Contains(addr)
	}
	if addr.Is6() {
		return ulaV6Prefix.Contains(addr) && !tailscaleV6Prefix.Contains(addr)
	}
	return false
}

func hasTailscaleInterfaceCharacteristics(name string, flags net.Flags, addr netip.Addr, ones int) bool {
	if flags&net.FlagPointToPoint != 0 {
		return true
	}
	lower := strings.ToLower(strings.TrimSpace(name))
	if strings.HasPrefix(lower, "tailscale") ||
		strings.HasPrefix(lower, "utun") ||
		strings.HasPrefix(lower, "wg") {
		return true
	}
	if addr.Is4() && ones == 32 {
		return true
	}
	if addr.Is6() && ones == 128 {
		return true
	}
	return false
}

func isVirtualOrContainerInterface(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	virtualPrefixes := []string{
		"docker",
		"br-",
		"veth",
		"virbr",
		"vmnet",
		"cni",
		"flannel",
		"cali",
		"vethernet",
		"wsl",
		"podman",
		"kube-ipvs",
	}
	for _, prefix := range virtualPrefixes {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return strings.Contains(lower, "(wsl") || strings.Contains(lower, "wsl)")
}

func extractIPAndPrefixLen(addr net.Addr) (net.IP, int, bool) {
	switch v := addr.(type) {
	case *net.IPNet:
		if v == nil || v.IP == nil {
			return nil, 0, false
		}
		ones, _ := v.Mask.Size()
		return v.IP, ones, true
	case *net.IPAddr:
		if v == nil || v.IP == nil {
			return nil, 0, false
		}
		return v.IP, 0, true
	default:
		return nil, 0, false
	}
}

func isValidCustomAdvertiseAddr(addr string) bool {
	if addr == "" || len(addr) > contracts.MaxDirectAdvertiseAddrBytes {
		return false
	}
	for _, r := range addr {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || strings.TrimSpace(host) == "" {
		return false
	}
	port, err := strconv.Atoi(portStr)
	return err == nil && port >= 1 && port <= 65535
}

func directEndpointKindRank(kind string) int {
	switch kind {
	case DirectEndpointKindLAN:
		return 0
	case DirectEndpointKindTailscale:
		return 1
	case DirectEndpointKindCustom:
		return 2
	default:
		return 3
	}
}
