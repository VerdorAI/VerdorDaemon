package netproxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

func TestLocalProxyBridge_HalfClosePreservesServerResponse(t *testing.T) {
	// 启动原始 TCP 回显服务端：完整读取至客户端半关闭（FIN/EOF）后再回发 128 KiB 响应。
	const respSize = 128 * 1024
	wantPayload := bytes.Repeat([]byte("V"), respSize)

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp target: %v", err)
	}
	defer func() { _ = ln.Close() }()

	var gotReq atomic.Value
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		reqBytes, _ := io.ReadAll(conn)
		gotReq.Store(string(reqBytes))
		// 故意等待极短时间模拟服务端在收到 FIN 后的处理延迟，检验桥接器不会抢先关闭连接。
		time.Sleep(50 * time.Millisecond)
		_, _ = conn.Write(wantPayload)
	}()

	snap := ResolveConfigSnapshot(1, &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     1,
		},
	}, &contracts.ProxyAuthConfig{
		EndpointKey: "unified|http://127.0.0.1:1",
		Username:    "u",
		Password:    "p",
	}, DetectedSystemProxy{})

	bridge, err := StartLocalProxyBridge(snap)
	if err != nil {
		t.Fatalf("StartLocalProxyBridge: %v", err)
	}
	defer func() { _ = bridge.Close() }()

	rawConn, err := net.DialTimeout("tcp", bridge.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial bridge: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	tcpConn := rawConn.(*net.TCPConn)

	cred := base64.StdEncoding.EncodeToString([]byte(bridge.user + ":" + bridge.token))
	targetAddr := ln.Addr().String()
	connectReq := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", targetAddr, targetAddr, cred)
	if _, err := io.WriteString(tcpConn, connectReq); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	br := bufio.NewReader(tcpConn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read CONNECT response: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 Connection Established, got %d", resp.StatusCode)
	}

	if _, err := io.WriteString(tcpConn, "client-half-close-request"); err != nil {
		t.Fatalf("write tunnel payload: %v", err)
	}
	if err := tcpConn.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	gotResp, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("read full response after half-close: %v", err)
	}
	if !bytes.Equal(gotResp, wantPayload) {
		t.Fatalf("half-close response truncated: got %d bytes, want %d bytes", len(gotResp), len(wantPayload))
	}
	if reqStr, _ := gotReq.Load().(string); reqStr != "client-half-close-request" {
		t.Fatalf("unexpected request received by target: %q", reqStr)
	}
}

func TestLocalProxyBridge_BareIPv6EnsureTargetPort(t *testing.T) {
	cases := []struct {
		in   string
		port string
		want string
	}{
		{"example.com", "443", "example.com:443"},
		{"example.com:8443", "443", "example.com:8443"},
		{"::1", "443", "[::1]:443"},
		{"[::1]", "443", "[::1]:443"},
		{"[::1]:8080", "443", "[::1]:8080"},
		{"2001:db8::1", "80", "[2001:db8::1]:80"},
		{"[2001:db8::1]", "80", "[2001:db8::1]:80"},
	}
	for _, tc := range cases {
		if got := ensureTargetPort(tc.in, tc.port); got != tc.want {
			t.Errorf("ensureTargetPort(%q, %q) = %q, want %q", tc.in, tc.port, got, tc.want)
		}
	}
}

func TestLocalProxyBridge_DNSLoopbackAlias403HopHeadersRedactAndTransportReuse(t *testing.T) {
	var leakedCustomHop atomic.Value
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leakedCustomHop.Store(r.Header.Get("X-Custom-Hop") + "|" + r.Header.Get("X-Keep-Me"))
		w.Header().Set("Connection", "X-Resp-Hop")
		w.Header().Set("X-Resp-Hop", "should-strip")
		w.Header().Set("X-Resp-Keep", "kept")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer target.Close()

	snap1 := ResolveConfigSnapshot(1, &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     1,
		},
	}, &contracts.ProxyAuthConfig{
		EndpointKey: "unified|http://127.0.0.1:1",
		Username:    "alice",
		Password:    "BridgeSecret999!",
	}, DetectedSystemProxy{})

	bridge, err := StartLocalProxyBridge(snap1)
	if err != nil {
		t.Fatalf("StartLocalProxyBridge: %v", err)
	}
	defer func() { _ = bridge.Close() }()

	bridge.resolver = staticResolver{
		"loopback-alias.example": []netip.Addr{netip.MustParseAddr("127.0.0.1")},
	}
	cred := base64.StdEncoding.EncodeToString([]byte(bridge.user + ":" + bridge.token))

	// 1. DNS 解析至 127.0.0.1 且端口等于 bridge.port -> CONNECT 与 HTTP 均返回 403。
	aliasHostPort := fmt.Sprintf("loopback-alias.example:%d", bridge.port)
	c1, err := net.DialTimeout("tcp", bridge.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial bridge: %v", err)
	}
	defer func() { _ = c1.Close() }()
	_, _ = io.WriteString(c1, fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", aliasHostPort, aliasHostPort, cred))
	r1, err := http.ReadResponse(bufio.NewReader(c1), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read DNS alias CONNECT resp: %v", err)
	}
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for DNS loopback alias CONNECT, got %d", r1.StatusCode)
	}

	c2, err := net.DialTimeout("tcp", bridge.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial bridge for HTTP alias: %v", err)
	}
	defer func() { _ = c2.Close() }()
	_, _ = io.WriteString(c2, fmt.Sprintf("GET http://%s/ HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", aliasHostPort, aliasHostPort, cred))
	r2, err := http.ReadResponse(bufio.NewReader(c2), nil)
	if err != nil {
		t.Fatalf("read DNS alias HTTP resp: %v", err)
	}
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for DNS loopback alias HTTP, got %d", r2.StatusCode)
	}

	// 2. 动态 Connection 逐跳头剥离（请求侧 + 响应侧）与 Transport 按快照复用。
	c3, err := net.DialTimeout("tcp", bridge.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial bridge for hop test: %v", err)
	}
	defer func() { _ = c3.Close() }()
	reqStr := fmt.Sprintf(
		"GET %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\nConnection: X-Custom-Hop\r\nX-Custom-Hop: secret-hop\r\nX-Keep-Me: hello\r\n\r\n",
		target.URL, strings.TrimPrefix(target.URL, "http://"), cred,
	)
	_, _ = io.WriteString(c3, reqStr)
	r3, err := http.ReadResponse(bufio.NewReader(c3), nil)
	if err != nil {
		t.Fatalf("read hop resp: %v", err)
	}
	_, _ = io.ReadAll(r3.Body)
	_ = r3.Body.Close()
	if r3.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", r3.StatusCode)
	}
	if got, _ := leakedCustomHop.Load().(string); got != "|hello" {
		t.Fatalf("expected X-Custom-Hop stripped and X-Keep-Me kept, got %q", got)
	}
	if r3.Header.Get("X-Resp-Hop") != "" || r3.Header.Get("X-Resp-Keep") != "kept" {
		t.Fatalf("expected response hop header stripped, got X-Resp-Hop=%q X-Resp-Keep=%q", r3.Header.Get("X-Resp-Hop"), r3.Header.Get("X-Resp-Keep"))
	}

	// 3. 验证 handleHTTPForward 按快照复用同一 *http.Transport，并在 UpdateUpstream 后轮换。
	trA := bridge.forwardTransport(snap1)
	trB := bridge.forwardTransport(snap1)
	if trA != trB {
		t.Fatal("expected LocalProxyBridge to reuse forward *http.Transport for unchanged snapshot")
	}
	snap2 := ResolveConfigSnapshot(2, &contracts.NetworkProxyConfig{Mode: contracts.ProxyModeDirect}, nil, DetectedSystemProxy{})
	bridge.UpdateUpstream(snap2)
	trC := bridge.forwardTransport(snap2)
	if trC == trA {
		t.Fatal("expected forward *http.Transport rotated after UpdateUpstream")
	}

	// 4. 验证网关报错文本脱敏（绝不泄露上游代理明文密码）。
	bridge.UpdateUpstream(snap1)
	c4, err := net.DialTimeout("tcp", bridge.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial bridge for error redaction: %v", err)
	}
	defer func() { _ = c4.Close() }()
	_, _ = io.WriteString(c4, fmt.Sprintf("GET http://unreachable.example/fail HTTP/1.1\r\nHost: unreachable.example\r\nProxy-Authorization: Basic %s\r\n\r\n", cred))
	r4, err := http.ReadResponse(bufio.NewReader(c4), nil)
	if err != nil {
		t.Fatalf("read 502 resp: %v", err)
	}
	errBody, _ := io.ReadAll(r4.Body)
	_ = r4.Body.Close()
	if r4.StatusCode != http.StatusBadGateway {
		t.Fatalf("expected 502 Bad Gateway, got %d", r4.StatusCode)
	}
	if strings.Contains(string(errBody), "BridgeSecret999!") {
		t.Fatalf("502 error response leaked upstream proxy password: %q", string(errBody))
	}
}

func TestManager_WeakTransportTrackingNoLeakAndCacheReuse(t *testing.T) {
	mgr := NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeDirect,
	}, nil)
	defer func() { _ = mgr.Close() }()

	// 1. 反复调用 Transport/HTTPClient 命中缓存复用，不增长底层实例。
	t0 := mgr.Transport(ProfileApp, 0)
	for i := 0; i < 100; i++ {
		if got := mgr.Transport(ProfileApp, 0); got != t0 {
			t.Fatal("expected Manager.Transport to return cached *DynamicTransport for identical (profile, timeout)")
		}
		if cli := mgr.HTTPClient(ProfileApp, 5*time.Second); cli.Transport != t0 {
			t.Fatal("expected Manager.HTTPClient to share cached *DynamicTransport")
		}
	}

	// 验证 DynamicTransport.BaseTransport() 暴露实时 *http.Transport 并随 Reload 切换。
	dt := t0.(*DynamicTransport)
	base1 := dt.BaseTransport()
	if base1 == nil {
		t.Fatal("expected non-nil BaseTransport")
	}
	mgr.Reload(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     7890,
		},
	}, nil)
	base2 := dt.BaseTransport()
	if base2 == nil || base2 == base1 {
		t.Fatal("expected BaseTransport to rotate on Manager.Reload")
	}

	// 2. 创建大量临时 DynamicTransport 与 SSRFProtectedRoundTripper，丢弃引用并 GC 后弱指针切片自动收敛。
	func() {
		for i := 0; i < 64; i++ {
			ephemeralDT := NewDynamicTransport(mgr, ProfileHarness, 0)
			_ = ephemeralDT.BaseTransport()
			rt := NewSSRFProtectedRoundTripper(mgr, ProfileApp, SSRFTransportOptions{}).(*ssrfDualPathRoundTripper)
			_ = rt.getOrBuildProxiedTransport(mgr.Snapshot())
		}
	}()

	for i := 0; i < 6; i++ {
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
	}
	mgr.Reload(context.Background(), &contracts.NetworkProxyConfig{Mode: contracts.ProxyModeDirect}, nil)

	mgr.mu.Lock()
	remaining := len(mgr.activeTransports)
	mgr.mu.Unlock()
	if remaining > 4 {
		t.Fatalf("expected GC-collected weak transports evicted on Reload, still have %d entries", remaining)
	}
}
