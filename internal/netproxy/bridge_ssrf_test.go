package netproxy

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
)

type staticResolver map[string][]netip.Addr

func (r staticResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	if ips, ok := r[host]; ok {
		return ips, nil
	}
	return nil, errors.New("nxdomain")
}

func TestLocalProxyBridge_AuthKeepAliveStripHeadersAndSelfLoop403(t *testing.T) {
	var seenProxyAuth atomic.Value
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenProxyAuth.Store(r.Header.Get("Proxy-Authorization") + "|" + r.Header.Get("Proxy-Connection"))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello-target"))
	}))
	defer target.Close()

	// 上游代理直连本地 target（模拟无上游外网环境的端到端桥接）。
	snap := ResolveConfigSnapshot(1, &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     1, // BypassMatcher 会将 target(127.0.0.1) 判定为本地直连，但桥接仍强制校验鉴权与剥头
		},
	}, &contracts.ProxyAuthConfig{
		EndpointKey: "unified|http://127.0.0.1:1",
		Username:    "alice",
		Password:    "super-secret-pass",
	}, DetectedSystemProxy{})

	bridge, err := StartLocalProxyBridge(snap)
	if err != nil {
		t.Fatalf("StartLocalProxyBridge failed: %v", err)
	}
	defer func() { _ = bridge.Close() }()

	if strings.Contains(bridge.ProxyURL(), "super-secret-pass") {
		t.Fatal("bridge ProxyURL must never expose real upstream password")
	}

	// 1. 未认证请求必须返回 407。
	unauthClient := &http.Client{
		Transport: &http.Transport{
			Proxy: func(_ *http.Request) (*url.URL, error) {
				return url.Parse("http://" + bridge.Addr())
			},
		},
	}
	resp, err := unauthClient.Get(target.URL)
	if err != nil {
		t.Fatalf("unauth GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("expected 407 for unauthenticated bridge request, got %d", resp.StatusCode)
	}

	// 2. Keep-Alive 同 TCP 连接：首请求带合法 Proxy-Authorization 成功并剥离头；第二请求去掉头必须拒绝 407。
	conn, err := net.DialTimeout("tcp", bridge.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial bridge: %v", err)
	}
	defer func() { _ = conn.Close() }()
	br := bufio.NewReader(conn)

	validCred := base64.StdEncoding.EncodeToString([]byte(bridge.user + ":" + bridge.token))
	req1 := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\nProxy-Connection: keep-alive\r\n\r\n", target.URL, strings.TrimPrefix(target.URL, "http://"), validCred)
	if _, err := io.WriteString(conn, req1); err != nil {
		t.Fatalf("write req1: %v", err)
	}
	r1, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read resp1: %v", err)
	}
	_, _ = io.ReadAll(r1.Body)
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on first keep-alive request, got %d", r1.StatusCode)
	}
	if leaked, _ := seenProxyAuth.Load().(string); leaked != "|" {
		t.Fatalf("bridge leaked proxy hop headers to target: %q", leaked)
	}

	req2 := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\n\r\n", target.URL, strings.TrimPrefix(target.URL, "http://"))
	if _, err := io.WriteString(conn, req2); err != nil {
		t.Fatalf("write req2: %v", err)
	}
	r2, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read resp2: %v", err)
	}
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("expected 407 on second unauthenticated keep-alive request, got %d", r2.StatusCode)
	}

	// 3. 自回环端口 DoS 防护：CONNECT 与 HTTP 指向自身 bridgePort 必须返回 403。
	connSelf, err := net.DialTimeout("tcp", bridge.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial bridge for self-loop: %v", err)
	}
	defer func() { _ = connSelf.Close() }()
	connectSelf := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\nProxy-Authorization: Basic %s\r\n\r\n", bridge.Addr(), bridge.Addr(), validCred)
	if _, err := io.WriteString(connSelf, connectSelf); err != nil {
		t.Fatalf("write self CONNECT: %v", err)
	}
	rSelf, err := http.ReadResponse(bufio.NewReader(connSelf), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read self CONNECT resp: %v", err)
	}
	_ = rSelf.Body.Close()
	if rSelf.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for self-loop CONNECT, got %d", rSelf.StatusCode)
	}
}

func TestLocalProxyBridge_SOCKS5UpstreamTranslation(t *testing.T) {
	// 启动真实测试目标服务与极简 RFC 1928 SOCKS5 服务端（支持无认证 CONNECT 域名/IPv4）。
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("via-socks5-ok"))
	}))
	defer target.Close()

	socksLn, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen socks5: %v", err)
	}
	defer func() { _ = socksLn.Close() }()
	var socksHits atomic.Int32
	go serveMockSOCKS5(socksLn, target.Listener.Addr().String(), &socksHits)

	socksPort := uint16(socksLn.Addr().(*net.TCPAddr).Port)
	snap := ResolveConfigSnapshot(1, &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolSOCKS5,
			Host:     "127.0.0.1",
			Port:     socksPort,
		},
	}, nil, DetectedSystemProxy{})
	if !snap.NeedsLocalBridge() {
		t.Fatal("expected pure SOCKS5 snapshot to activate LocalProxyBridge")
	}

	bridge, err := StartLocalProxyBridge(snap)
	if err != nil {
		t.Fatalf("start bridge: %v", err)
	}
	defer func() { _ = bridge.Close() }()

	bridgeURL, _ := url.Parse(bridge.ProxyURL())
	cli := &http.Client{
		Transport: &http.Transport{Proxy: http.ProxyURL(bridgeURL)},
	}
	// 使用非回环域名触发 SOCKS5 转发（mock SOCKS5 将其重定向到测试 target）。
	resp, err := cli.Get("http://example.com/socks-check")
	if err != nil {
		t.Fatalf("GET via SOCKS5 bridge failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "via-socks5-ok" || socksHits.Load() == 0 {
		t.Fatalf("expected request routed through mock SOCKS5, body=%q hits=%d", string(body), socksHits.Load())
	}
}

func TestSSRFProtectedRoundTripper_AllowsLocalProxyBlocksSplitHorizon(t *testing.T) {
	// 本地 127.0.0.1 HTTP 代理：证明走代理访问公网域名不会被 SSRF 误杀代理自身。
	var proxyHits atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("proxied:" + r.URL.Host))
	}))
	defer proxySrv.Close()

	pURL, _ := url.Parse(proxySrv.URL)
	pPort, _ := strconv.Atoi(pURL.Port())

	mgr := NewManager(context.Background(), &contracts.NetworkProxyConfig{
		Mode: contracts.ProxyModeManual,
		Unified: &contracts.ProxyEndpointConfig{
			Protocol: contracts.ProxyProtocolHTTP,
			Host:     "127.0.0.1",
			Port:     uint16(pPort),
		},
	}, nil)
	defer func() { _ = mgr.Close() }()

	rt := NewSSRFProtectedRoundTripper(mgr, ProfileApp, SSRFTransportOptions{
		Timeout: 3 * time.Second,
		Resolver: staticResolver{
			"public.example.com": []netip.Addr{netip.MustParseAddr("93.184.216.34")},
			"split.example.com":  []netip.Addr{netip.MustParseAddr("10.0.0.8")},
		},
	})
	client := &http.Client{Transport: rt}

	// 1. 公网域名经 127.0.0.1 代理必须放行成功。
	resp, err := client.Get("http://public.example.com/ok")
	if err != nil {
		t.Fatalf("expected public domain via local 127.0.0.1 proxy to succeed, got error: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if proxyHits.Load() != 1 || string(body) != "proxied:public.example.com" {
		t.Fatalf("unexpected proxied response: hits=%d body=%q", proxyHits.Load(), string(body))
	}

	// 2. Split-Horizon 域名在本地解析出私网 10.0.0.8：必须在发送给代理前拦截。
	if _, err := client.Get("http://split.example.com/secret"); !errors.Is(err, ErrSSRFBlockedIP) {
		t.Fatalf("expected ErrSSRFBlockedIP for split-horizon private domain, got %v", err)
	}

	// 3. 连通性探针拒绝私网/元数据/回环目标。
	for _, bad := range []string{"http://127.0.0.1:8080", "http://169.254.169.254/latest/meta-data/", "https://wiki.internal"} {
		res := Probe(context.Background(), mgr.Snapshot(), bad, 2000, ProbeOptions{})
		if res.GetOk() || res.GetErrorReason() != string(contracts.ReasonProxyTargetRejected) {
			t.Fatalf("expected PROXY_TARGET_REJECTED for %q, got %+v", bad, res)
		}
	}
}

func serveMockSOCKS5(ln net.Listener, redirectAddr string, hits *atomic.Int32) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func(conn net.Conn) {
			defer func() { _ = conn.Close() }()
			hdr := make([]byte, 2)
			if _, err := io.ReadFull(conn, hdr); err != nil || hdr[0] != 5 {
				return
			}
			methods := make([]byte, int(hdr[1]))
			if _, err := io.ReadFull(conn, methods); err != nil {
				return
			}
			_, _ = conn.Write([]byte{5, 0})

			reqHdr := make([]byte, 4)
			if _, err := io.ReadFull(conn, reqHdr); err != nil || reqHdr[1] != 1 {
				return
			}
			switch reqHdr[3] {
			case 1:
				_, _ = io.CopyN(io.Discard, conn, 4+2)
			case 3:
				lb := make([]byte, 1)
				_, _ = io.ReadFull(conn, lb)
				_, _ = io.CopyN(io.Discard, conn, int64(lb[0])+2)
			case 4:
				_, _ = io.CopyN(io.Discard, conn, 16+2)
			}
			hits.Add(1)
			up, err := net.DialTimeout("tcp", redirectAddr, 2*time.Second)
			if err != nil {
				_, _ = conn.Write([]byte{5, 5, 0, 1, 0, 0, 0, 0, 0, 0})
				return
			}
			defer func() { _ = up.Close() }()
			_, _ = conn.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0})
			go func() { _, _ = io.Copy(up, conn) }()
			_, _ = io.Copy(conn, up)
		}(c)
	}
}
