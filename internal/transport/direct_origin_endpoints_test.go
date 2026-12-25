package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type stubRemoteAddrConn struct {
	net.Conn
	remoteAddr net.Addr
	closed     bool
	mu         sync.Mutex
}

func (c *stubRemoteAddrConn) RemoteAddr() net.Addr { return c.remoteAddr }
func (c *stubRemoteAddrConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	if c.Conn != nil {
		return c.Conn.Close()
	}
	return nil
}
func (c *stubRemoteAddrConn) wasClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

type scriptedListener struct {
	conns chan net.Conn
	addr  net.Addr
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	c, ok := <-l.conns
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}
func (l *scriptedListener) Close() error   { close(l.conns); return nil }
func (l *scriptedListener) Addr() net.Addr { return l.addr }

func TestOriginFilterListenerDropsPublicWANBeforeTLSHandshake(t *testing.T) {
	t.Parallel()

	allowWAN := false
	raw := &scriptedListener{
		conns: make(chan net.Conn, 8),
		addr:  &net.TCPAddr{IP: net.IPv4(0, 0, 0, 0), Port: 54321},
	}

	var rejected []string
	var rejMu sync.Mutex
	filtered := NewOriginFilterListener(raw, func() bool { return allowWAN }).WithOnReject(func(addr net.Addr) {
		rejMu.Lock()
		rejected = append(rejected, addr.String())
		rejMu.Unlock()
	})

	// 包装在 tls.NewListener 下，验证公网连接在进入 TLS 握手前即被 OriginFilterListener 关闭丢弃。
	bundle := generateTestTLSBundle(t)
	tlsLn := tls.NewListener(filtered, bundle.TLSConfig)

	wanV4 := &stubRemoteAddrConn{remoteAddr: &net.TCPAddr{IP: net.ParseIP("8.8.8.8"), Port: 41001}}
	wanV6 := &stubRemoteAddrConn{remoteAddr: &net.TCPAddr{IP: net.ParseIP("2001:4860:4860::8888"), Port: 41002}}
	lanConn := &stubRemoteAddrConn{remoteAddr: &net.TCPAddr{IP: net.ParseIP("192.168.1.42"), Port: 41003}}
	tsConn := &stubRemoteAddrConn{remoteAddr: &net.TCPAddr{IP: net.ParseIP("100.100.10.2"), Port: 41004}}
	loopConn := &stubRemoteAddrConn{remoteAddr: &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 41005}}

	raw.conns <- wanV4
	raw.conns <- wanV6
	raw.conns <- lanConn
	raw.conns <- tsConn
	raw.conns <- loopConn

	accepted1, err := tlsLn.Accept()
	if err != nil {
		t.Fatalf("Accept #1 (LAN): %v", err)
	}
	if accepted1.RemoteAddr().String() != "192.168.1.42:41003" {
		t.Fatalf("expected LAN conn first, got %s", accepted1.RemoteAddr())
	}
	if !wanV4.wasClosed() || !wanV6.wasClosed() {
		t.Fatalf("expected both public WAN connections to be closed prior to TLS handshake (v4=%v, v6=%v)", wanV4.wasClosed(), wanV6.wasClosed())
	}

	accepted2, err := tlsLn.Accept()
	if err != nil {
		t.Fatalf("Accept #2 (Tailscale): %v", err)
	}
	if accepted2.RemoteAddr().String() != "100.100.10.2:41004" {
		t.Fatalf("expected Tailscale conn second, got %s", accepted2.RemoteAddr())
	}

	accepted3, err := tlsLn.Accept()
	if err != nil {
		t.Fatalf("Accept #3 (Loopback): %v", err)
	}
	if accepted3.RemoteAddr().String() != "127.0.0.1:41005" {
		t.Fatalf("expected Loopback conn third, got %s", accepted3.RemoteAddr())
	}

	rejMu.Lock()
	if len(rejected) != 2 {
		t.Fatalf("expected 2 rejected public WAN connections, got %v", rejected)
	}
	rejMu.Unlock()

	// 打开 allow_public_wan 后，公网源 IP 应被放行。
	allowWAN = true
	wanAllowed := &stubRemoteAddrConn{remoteAddr: &net.TCPAddr{IP: net.ParseIP("1.1.1.1"), Port: 41006}}
	raw.conns <- wanAllowed
	accepted4, err := tlsLn.Accept()
	if err != nil {
		t.Fatalf("Accept #4 (WAN allowed): %v", err)
	}
	if accepted4.RemoteAddr().String() != "1.1.1.1:41006" || wanAllowed.wasClosed() {
		t.Fatalf("expected WAN conn allowed when allow_public_wan=true")
	}

	_ = tlsLn.Close()
	if _, err := tlsLn.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("expected net.ErrClosed after close, got %v", err)
	}
}

func TestIsPrivateOrTailscaleIP(t *testing.T) {
	t.Parallel()

	cases := []struct {
		ip   string
		want bool
	}{
		{"127.0.0.1", true},
		{"::1", true},
		{"10.0.0.1", true},
		{"172.16.5.9", true},
		{"192.168.100.25", true},
		{"100.64.0.1", true},
		{"100.127.255.254", true},
		{"fd7a:115c:a1e0::1", true},
		{"fd12:3456:789a::1", true},
		{"fc00::1", true},
		// 公网与链路本地必须拒绝
		{"8.8.8.8", false},
		{"1.1.1.1", false},
		{"172.32.0.1", false},
		{"169.254.1.10", false},
		{"fe80::1", false},
		{"2001:4860:4860::8888", false},
		{"0.0.0.0", false},
		{"::", false},
	}
	for _, tc := range cases {
		got := IsPrivateOrTailscaleIP(net.ParseIP(tc.ip))
		if got != tc.want {
			t.Errorf("IsPrivateOrTailscaleIP(%q) = %v, want %v", tc.ip, got, tc.want)
		}
	}
	if IsPrivateOrTailscaleIP(nil) {
		t.Error("IsPrivateOrTailscaleIP(nil) must be false")
	}
}

func TestDiscoverDirectEndpointsClassifierAndCap(t *testing.T) {
	t.Parallel()

	mustCIDR := func(s string) net.Addr {
		ip, ipNet, err := net.ParseCIDR(s)
		if err != nil {
			t.Fatalf("ParseCIDR(%q): %v", s, err)
		}
		ipNet.IP = ip
		return ipNet
	}

	snaps := []InterfaceSnapshot{
		// 正常局域网接口（含私有 IPv4、非 Tailscale ULA、应过滤的 link-local 与公网 IP）
		{
			Name:  "en0",
			Flags: net.FlagUp | net.FlagBroadcast | net.FlagMulticast,
			Addrs: []net.Addr{
				mustCIDR("192.168.1.20/24"),
				mustCIDR("fd12:3456::20/64"),
				mustCIDR("169.254.10.2/16"),
				mustCIDR("fe80::1234/64"),
				mustCIDR("203.0.113.9/24"),
			},
		},
		// 运营商 CGNAT 广播网卡（100.64/10 但既非 P2P 也非 tailscale/utun/wg 且非 /32），严禁误判为 tailscale！
		{
			Name:  "eth0",
			Flags: net.FlagUp | net.FlagBroadcast | net.FlagMulticast,
			Addrs: []net.Addr{
				mustCIDR("100.64.22.33/24"),
				mustCIDR("10.0.2.15/24"),
			},
		},
		// 合法 Tailscale TUN 接口（utun + FlagPointToPoint + /32 与 fd7a:115c:a1e0::/48）
		{
			Name:  "utun4",
			Flags: net.FlagUp | net.FlagPointToPoint,
			Addrs: []net.Addr{
				mustCIDR("100.99.88.77/32"),
				mustCIDR("fd7a:115c:a1e0::ab12/128"),
			},
		},
		// 回环与未启用接口必须过滤
		{
			Name:  "lo0",
			Flags: net.FlagUp | net.FlagLoopback,
			Addrs: []net.Addr{mustCIDR("127.0.0.1/8"), mustCIDR("::1/128")},
		},
		{
			Name:  "en1",
			Flags: net.FlagBroadcast, // !FlagUp
			Addrs: []net.Addr{mustCIDR("192.168.50.5/24")},
		},
		// 容器与虚拟网桥必须全部过滤
		{Name: "docker0", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("172.17.0.1/16")}},
		{Name: "br-1234abcd", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("172.18.0.1/16")}},
		{Name: "veth9876", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("172.19.0.2/16")}},
		{Name: "virbr0", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("192.168.122.1/24")}},
		{Name: "vmnet8", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("192.168.200.1/24")}},
		{Name: "cni0", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("10.244.0.1/24")}},
		{Name: "flannel.1", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("10.244.1.0/32")}},
		{Name: "cali1234", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("10.244.2.1/32")}},
		{Name: "vEthernet (WSL)", Flags: net.FlagUp | net.FlagBroadcast, Addrs: []net.Addr{mustCIDR("172.25.0.1/20")}},
	}

	got := DiscoverDirectEndpointsFromSnapshots(snaps, 55000, []string{
		"home.example.com:55000",
		"192.168.1.20:55000", // 与 LAN 重复，应去重保留 LAN
		"invalid-no-port",
	})

	want := []contracts.DirectEndpoint{
		{Kind: DirectEndpointKindLAN, Addr: "10.0.2.15:55000"},
		{Kind: DirectEndpointKindLAN, Addr: "192.168.1.20:55000"},
		{Kind: DirectEndpointKindLAN, Addr: "[fd12:3456::20]:55000"},
		{Kind: DirectEndpointKindTailscale, Addr: "100.99.88.77:55000"},
		{Kind: DirectEndpointKindTailscale, Addr: "[fd7a:115c:a1e0::ab12]:55000"},
		{Kind: DirectEndpointKindCustom, Addr: "home.example.com:55000"},
	}
	if len(got) != len(want) {
		t.Fatalf("unexpected endpoint count: got=%+v want=%+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("endpoint[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}

	// 验证最多截断至 8 条。
	many := []InterfaceSnapshot{{
		Name:  "en0",
		Flags: net.FlagUp | net.FlagBroadcast,
		Addrs: []net.Addr{
			mustCIDR("10.0.0.1/24"),
			mustCIDR("10.0.0.2/24"),
			mustCIDR("10.0.0.3/24"),
			mustCIDR("10.0.0.4/24"),
			mustCIDR("10.0.0.5/24"),
			mustCIDR("10.0.0.6/24"),
			mustCIDR("10.0.0.7/24"),
			mustCIDR("10.0.0.8/24"),
			mustCIDR("10.0.0.9/24"),
			mustCIDR("10.0.0.10/24"),
		},
	}}
	capped := DiscoverDirectEndpointsFromSnapshots(many, 55000, []string{"extra.example.com:55000"})
	if len(capped) != MaxDirectEndpoints {
		t.Fatalf("expected capped at %d endpoints, got %d (%+v)", MaxDirectEndpoints, len(capped), capped)
	}
}

func TestListenDirectTLSWithFilterLoopbackWorks(t *testing.T) {
	t.Parallel()

	bundle := generateTestTLSBundle(t)
	ln, err := ListenDirectTLSWithFilter(context.Background(), "127.0.0.1:0", bundle, nil)
	if err != nil {
		t.Fatalf("ListenDirectTLSWithFilter: %v", err)
	}
	defer func() { _ = ln.Close() }()

	errCh := make(chan error, 1)
	go func() {
		conn, aErr := ln.Accept()
		if aErr != nil {
			errCh <- aErr
			return
		}
		defer func() { _ = conn.Close() }()
		tlsConn, ok := conn.(*tls.Conn)
		if !ok {
			errCh <- errors.New("expected *tls.Conn")
			return
		}
		errCh <- tlsConn.Handshake()
	}()

	clientConn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", ln.Addr().String(), ClientTLSConfigWithPin(bundle.CertSHA256))
	if err != nil {
		t.Fatalf("tls dial loopback: %v", err)
	}
	_ = clientConn.Close()
	if srvErr := <-errCh; srvErr != nil {
		t.Fatalf("server TLS handshake failed: %v", srvErr)
	}
}
