package netproxy

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"golang.org/x/net/proxy"
)

// ==============================
// 导出本地透明安全代理桥接器（LocalProxyBridge，design/0089 §3）
// ==============================

// LocalProxyBridge 按需监听 127.0.0.1:0，为受控子进程提供带一次性随机令牌的 HTTP CONNECT 代理入口，
// 后端透明桥接至带认证的上游代理或纯 SOCKS5 上游代理，彻底隔离真实密码并兼容 Node.js / npm。
//
// 安全防线：
//   - 仅绑定 127.0.0.1:0；
//   - 高熵一次性令牌 vprx:<32hex>，HTTP/1.1 Keep-Alive 逐请求执行 ConstantTimeCompare 鉴权；
//   - 转发与直连前强制剥离 Proxy-Authorization 与 Proxy-Connection 头；
//   - 硬拦截目标指向自身监听端口的回环/未指定地址，直接返回 403 防止递归自环耗尽 FD。
type LocalProxyBridge struct {
	listener   net.Listener
	addr       string
	port       uint16
	user       string
	token      string
	expectedB64 string
	server     *http.Server

	upstream atomic.Pointer[ResolvedProxy]

	closeOnce sync.Once
	closed    atomic.Bool
}

// StartLocalProxyBridge 启动监听 127.0.0.1:0 的本地安全代理桥接器。
func StartLocalProxyBridge(initial *ResolvedProxy) (*LocalProxyBridge, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("netproxy bridge: generate token: %w", err)
	}
	token := hex.EncodeToString(raw[:])
	user := "vprx"
	expected := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+token))

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("netproxy bridge: listen loopback: %w", err)
	}
	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || tcpAddr.Port <= 0 {
		_ = ln.Close()
		return nil, errors.New("netproxy bridge: invalid loopback listen address")
	}

	b := &LocalProxyBridge{
		listener:    ln,
		addr:        ln.Addr().String(),
		port:        uint16(tcpAddr.Port),
		user:        user,
		token:       token,
		expectedB64: expected,
	}
	if initial != nil {
		b.upstream.Store(initial)
	}

	b.server = &http.Server{
		Handler:           http.HandlerFunc(b.serveHTTP),
		ReadHeaderTimeout: 15 * time.Second,
	}
	go func() {
		_ = b.server.Serve(ln)
	}()
	return b, nil
}

// UpdateUpstream 热更新上游代理快照，无需重启监听或轮换既有本地端口。
func (b *LocalProxyBridge) UpdateUpstream(snap *ResolvedProxy) {
	if b == nil || snap == nil {
		return
	}
	b.upstream.Store(snap)
}

// ProxyURL 返回供受控子进程注入环境变量的本地代理 URL（形如 "http://vprx:<32hex>@127.0.0.1:<port>"）。
func (b *LocalProxyBridge) ProxyURL() string {
	if b == nil || b.closed.Load() {
		return ""
	}
	return fmt.Sprintf("http://%s:%s@%s", b.user, b.token, b.addr)
}

// Addr 返回本地监听的 host:port（不含凭据）。
func (b *LocalProxyBridge) Addr() string {
	if b == nil {
		return ""
	}
	return b.addr
}

// Close 优雅关闭监听并释放全部桥接资源。
func (b *LocalProxyBridge) Close() error {
	if b == nil {
		return nil
	}
	var err error
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err = b.server.Shutdown(ctx)
		_ = b.listener.Close()
	})
	return err
}

// ==============================
// 私有请求处理、鉴权与上游拨号
// ==============================

func (b *LocalProxyBridge) authorize(req *http.Request) bool {
	got := req.Header.Get("Proxy-Authorization")
	if len(got) != len(b.expectedB64) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(b.expectedB64)) == 1
}

func (b *LocalProxyBridge) isSelfLoopTarget(hostPort string) bool {
	host, portStr, err := net.SplitHostPort(hostPort)
	if err != nil {
		return false
	}
	p, pErr := strconv.Atoi(portStr)
	if pErr != nil || p != int(b.port) {
		return false
	}
	clean := strings.ToLower(strings.Trim(strings.TrimSuffix(host, "."), "[]"))
	if clean == "localhost" || strings.HasSuffix(clean, ".localhost") {
		return true
	}
	if addr, parseErr := netip.ParseAddr(clean); parseErr == nil {
		u := addr.Unmap()
		return u.IsLoopback() || u.IsUnspecified()
	}
	return false
}

func (b *LocalProxyBridge) serveHTTP(w http.ResponseWriter, req *http.Request) {
	// 对每个 HTTP/1.1 Keep-Alive 请求与 CONNECT 握手逐次校验本地一次性令牌。
	if !b.authorize(req) {
		w.Header().Set("Proxy-Authenticate", `Basic realm="verdor-local-proxy"`)
		http.Error(w, "proxy authentication required", http.StatusProxyAuthRequired)
		return
	}

	if req.Method == http.MethodConnect {
		b.handleConnect(w, req)
		return
	}
	b.handleHTTPForward(w, req)
}

func (b *LocalProxyBridge) handleConnect(w http.ResponseWriter, req *http.Request) {
	targetAddr := req.Host
	if !strings.Contains(targetAddr, ":") {
		targetAddr = net.JoinHostPort(targetAddr, "443")
	}
	if b.isSelfLoopTarget(targetAddr) {
		http.Error(w, "loopback bridge target forbidden", http.StatusForbidden)
		return
	}

	snap := b.upstream.Load()
	upstreamConn, err := b.dialTarget(req.Context(), snap, "https", targetAddr)
	if err != nil {
		http.Error(w, "bad gateway: "+err.Error(), http.StatusBadGateway)
		return
	}

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		_ = upstreamConn.Close()
		http.Error(w, "hijacking not supported", http.StatusInternalServerError)
		return
	}
	clientConn, bufRW, err := hijacker.Hijack()
	if err != nil {
		_ = upstreamConn.Close()
		return
	}
	defer func() {
		_ = clientConn.Close()
		_ = upstreamConn.Close()
	}()

	if _, err := clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		return
	}

	// 若 bufio.Reader 已预读客户端数据，先排空给上游再双向复制。
	var clientReader io.Reader = clientConn
	if bufRW != nil && bufRW.Reader.Buffered() > 0 {
		clientReader = io.MultiReader(bufRW.Reader, clientConn)
	}

	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(upstreamConn, clientReader)
		if tc, ok := upstreamConn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(clientConn, upstreamConn)
		if tc, ok := clientConn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		done <- struct{}{}
	}()
	<-done
}

func (b *LocalProxyBridge) handleHTTPForward(w http.ResponseWriter, req *http.Request) {
	targetURL := *req.URL
	if targetURL.Scheme == "" {
		targetURL.Scheme = "http"
	}
	if targetURL.Host == "" {
		targetURL.Host = req.Host
	}
	targetAddr := targetURL.Host
	if !strings.Contains(targetAddr, ":") {
		port := "80"
		if strings.EqualFold(targetURL.Scheme, "https") {
			port = "443"
		}
		targetAddr = net.JoinHostPort(targetAddr, port)
	}
	if b.isSelfLoopTarget(targetAddr) {
		http.Error(w, "loopback bridge target forbidden", http.StatusForbidden)
		return
	}

	outReq := req.Clone(req.Context())
	outReq.RequestURI = ""
	outReq.URL = &targetURL
	stripProxyHopHeaders(outReq.Header)

	snap := b.upstream.Load()
	tr := buildTransportForSnapshot(snap, ProfileApp, 30*time.Second, false, nil)
	defer tr.CloseIdleConnections()

	resp, err := tr.RoundTrip(outReq)
	if err != nil {
		http.Error(w, "bad gateway: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	stripProxyHopHeaders(resp.Header)
	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (b *LocalProxyBridge) dialTarget(ctx context.Context, snap *ResolvedProxy, scheme, targetAddr string) (net.Conn, error) {
	baseDialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}

	if snap == nil || !snap.HasAnyProxy() || (snap.Matcher != nil && snap.Matcher.ShouldBypass(targetAddr)) {
		return baseDialer.DialContext(ctx, "tcp", targetAddr)
	}

	ep := snap.SelectEndpointForScheme(scheme)
	if !ep.Valid() {
		return baseDialer.DialContext(ctx, "tcp", targetAddr)
	}

	switch ep.Protocol {
	case contracts.ProxyProtocolSOCKS5:
		var auth *proxy.Auth
		if snap.HasAuth {
			auth = &proxy.Auth{User: snap.Username, Password: snap.Password}
		}
		s5Addr := net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port)))
		dialer, err := proxy.SOCKS5("tcp", s5Addr, auth, baseDialer)
		if err != nil {
			return nil, err
		}
		if ctxDialer, ok := dialer.(proxy.ContextDialer); ok {
			return ctxDialer.DialContext(ctx, "tcp", targetAddr)
		}
		return dialer.Dial("tcp", targetAddr)

	case contracts.ProxyProtocolHTTP, contracts.ProxyProtocolHTTPS:
		return dialViaHTTPConnect(ctx, baseDialer, ep, snap.Username, snap.Password, targetAddr)

	default:
		return baseDialer.DialContext(ctx, "tcp", targetAddr)
	}
}

func dialViaHTTPConnect(
	ctx context.Context,
	baseDialer *net.Dialer,
	ep *Endpoint,
	username, password, targetAddr string,
) (net.Conn, error) {
	proxyAddr := net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port)))
	rawConn, err := baseDialer.DialContext(ctx, "tcp", proxyAddr)
	if err != nil {
		return nil, err
	}
	conn := rawConn
	if ep.Protocol == contracts.ProxyProtocolHTTPS {
		tlsConn := tls.Client(rawConn, &tls.Config{
			ServerName: ep.Host,
			MinVersion: tls.VersionTLS12,
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = rawConn.Close()
			return nil, err
		}
		conn = tlsConn
	}

	connectReq := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: targetAddr},
		Host:   targetAddr,
		Header: make(http.Header),
	}
	if username != "" || password != "" {
		cred := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
		connectReq.Header.Set("Proxy-Authorization", "Basic "+cred)
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if err := connectReq.Write(conn); err != nil {
		_ = conn.Close()
		return nil, err
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, connectReq)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = conn.Close()
		return nil, fmt.Errorf("upstream proxy CONNECT rejected with status %d", resp.StatusCode)
	}
	_ = conn.SetDeadline(time.Time{})
	if br.Buffered() > 0 {
		return &bufferedConn{Conn: conn, reader: br}, nil
	}
	return conn, nil
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func stripProxyHopHeaders(h http.Header) {
	if h == nil {
		return
	}
	h.Del("Proxy-Authorization")
	h.Del("Proxy-Connection")
	h.Del("Proxy-Authenticate")
	h.Del("Connection")
	h.Del("Keep-Alive")
	h.Del("Te")
	h.Del("Trailers")
	h.Del("Transfer-Encoding")
	h.Del("Upgrade")
}
