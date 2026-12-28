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
	"github.com/VerdorAI/VerdorDaemon/internal/redact"
	"golang.org/x/net/proxy"
)

var errBridgeSelfLoop = errors.New("loopback bridge target forbidden")

const bridgeHalfCloseFallbackWait = 5 * time.Second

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
	listener    net.Listener
	addr        string
	port        uint16
	user        string
	token       string
	expectedB64 string
	server      *http.Server
	resolver    IPResolver // 可选 DNS 解析器（仅单测注入；nil 回落 net.DefaultResolver）

	upstream atomic.Pointer[ResolvedProxy]

	fwdMu   sync.Mutex
	fwdSnap *ResolvedProxy
	fwdGen  uint64
	fwdTr   *http.Transport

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

// UpdateUpstream 热更新上游代理快照，无需重启监听或轮换既有本地端口，并主动回收旧转发连接池。
func (b *LocalProxyBridge) UpdateUpstream(snap *ResolvedProxy) {
	if b == nil || snap == nil {
		return
	}
	b.upstream.Store(snap)
	b.fwdMu.Lock()
	old := b.fwdTr
	b.fwdTr = nil
	b.fwdSnap = nil
	b.fwdGen = 0
	b.fwdMu.Unlock()
	if old != nil {
		old.CloseIdleConnections()
	}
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
		b.fwdMu.Lock()
		oldTr := b.fwdTr
		b.fwdTr = nil
		b.fwdSnap = nil
		b.fwdGen = 0
		b.fwdMu.Unlock()
		if oldTr != nil {
			oldTr.CloseIdleConnections()
		}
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
		u := addr.Unmap().WithZone("")
		return u.IsLoopback() || u.IsUnspecified()
	}
	return false
}

func (b *LocalProxyBridge) checkSelfLoopDNS(ctx context.Context, hostPort string) error {
	if b.isSelfLoopTarget(hostPort) {
		return errBridgeSelfLoop
	}
	host, portStr, err := net.SplitHostPort(hostPort)
	if err != nil {
		return nil
	}
	p, pErr := strconv.Atoi(portStr)
	if pErr != nil || p != int(b.port) {
		return nil
	}
	cleanHost := strings.Trim(strings.TrimSuffix(host, "."), "[]")
	if cleanHost == "" {
		return nil
	}
	if addr, parseErr := netip.ParseAddr(cleanHost); parseErr == nil {
		u := addr.Unmap().WithZone("")
		if u.IsLoopback() || u.IsUnspecified() {
			return errBridgeSelfLoop
		}
		return nil
	}
	resolver := b.resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	dnsCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	ips, lookupErr := resolver.LookupNetIP(dnsCtx, "ip", cleanHost)
	if lookupErr != nil {
		return nil
	}
	for _, ip := range ips {
		u := ip.Unmap().WithZone("")
		if u.IsLoopback() || u.IsUnspecified() {
			return errBridgeSelfLoop
		}
	}
	return nil
}

func (b *LocalProxyBridge) dialChecked(ctx context.Context, network, addr string) (net.Conn, error) {
	baseDialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return baseDialer.DialContext(ctx, network, addr)
	}
	p, pErr := strconv.Atoi(portStr)
	if pErr != nil || p != int(b.port) {
		return baseDialer.DialContext(ctx, network, addr)
	}
	if b.isSelfLoopTarget(addr) {
		return nil, errBridgeSelfLoop
	}
	cleanHost := strings.Trim(strings.TrimSuffix(host, "."), "[]")
	if ip, parseErr := netip.ParseAddr(cleanHost); parseErr == nil {
		u := ip.Unmap().WithZone("")
		if u.IsLoopback() || u.IsUnspecified() {
			return nil, errBridgeSelfLoop
		}
		return baseDialer.DialContext(ctx, network, net.JoinHostPort(u.String(), portStr))
	}
	resolver := b.resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	ips, lookupErr := resolver.LookupNetIP(ctx, "ip", cleanHost)
	if lookupErr != nil {
		return nil, lookupErr
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("no addresses resolved for %s", cleanHost)
	}
	safeIPs := make([]netip.Addr, 0, len(ips))
	for _, ip := range ips {
		u := ip.Unmap().WithZone("")
		if u.IsLoopback() || u.IsUnspecified() {
			return nil, errBridgeSelfLoop
		}
		safeIPs = append(safeIPs, u)
	}
	var lastErr error
	for _, ip := range safeIPs {
		conn, dialErr := baseDialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), portStr))
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}
	return nil, lastErr
}

func (b *LocalProxyBridge) forwardTransport(snap *ResolvedProxy) *http.Transport {
	var gen uint64
	if snap != nil {
		gen = snap.Generation
	}
	b.fwdMu.Lock()
	if b.fwdTr != nil && b.fwdSnap == snap && b.fwdGen == gen {
		tr := b.fwdTr
		b.fwdMu.Unlock()
		return tr
	}
	old := b.fwdTr
	tr := buildTransportForSnapshot(snap, ProfileApp, 30*time.Second, false, b.dialChecked)
	b.fwdTr = tr
	b.fwdSnap = snap
	b.fwdGen = gen
	b.fwdMu.Unlock()
	if old != nil {
		old.CloseIdleConnections()
	}
	return tr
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
	targetAddr := ensureTargetPort(req.Host, "443")
	if err := b.checkSelfLoopDNS(req.Context(), targetAddr); errors.Is(err, errBridgeSelfLoop) {
		http.Error(w, "loopback bridge target forbidden", http.StatusForbidden)
		return
	}

	snap := b.upstream.Load()
	upstreamConn, err := b.dialTarget(req.Context(), snap, "https", targetAddr)
	if err != nil {
		if errors.Is(err, errBridgeSelfLoop) {
			http.Error(w, "loopback bridge target forbidden", http.StatusForbidden)
			return
		}
		http.Error(w, "bad gateway: "+redact.SanitizeText(err.Error()), http.StatusBadGateway)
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

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(upstreamConn, clientReader)
		if !closeWrite(upstreamConn) {
			_ = upstreamConn.SetReadDeadline(time.Now().Add(bridgeHalfCloseFallbackWait))
		}
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(clientConn, upstreamConn)
		if !closeWrite(clientConn) {
			_ = clientConn.SetReadDeadline(time.Now().Add(bridgeHalfCloseFallbackWait))
		}
	}()
	wg.Wait()
}

func (b *LocalProxyBridge) handleHTTPForward(w http.ResponseWriter, req *http.Request) {
	targetURL := *req.URL
	if targetURL.Scheme == "" {
		targetURL.Scheme = "http"
	}
	if targetURL.Host == "" {
		targetURL.Host = req.Host
	}
	defaultPort := "80"
	if strings.EqualFold(targetURL.Scheme, "https") {
		defaultPort = "443"
	}
	targetAddr := ensureTargetPort(targetURL.Host, defaultPort)
	targetURL.Host = targetAddr
	if err := b.checkSelfLoopDNS(req.Context(), targetAddr); errors.Is(err, errBridgeSelfLoop) {
		http.Error(w, "loopback bridge target forbidden", http.StatusForbidden)
		return
	}

	outReq := req.Clone(req.Context())
	outReq.RequestURI = ""
	outReq.URL = &targetURL
	stripProxyHopHeaders(outReq.Header)

	snap := b.upstream.Load()
	tr := b.forwardTransport(snap)

	resp, err := tr.RoundTrip(outReq)
	if err != nil {
		if errors.Is(err, errBridgeSelfLoop) {
			http.Error(w, "loopback bridge target forbidden", http.StatusForbidden)
			return
		}
		http.Error(w, "bad gateway: "+redact.SanitizeText(err.Error()), http.StatusBadGateway)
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
	if snap == nil || !snap.HasAnyProxy() || (snap.Matcher != nil && snap.Matcher.ShouldBypass(targetAddr)) {
		return b.dialChecked(ctx, "tcp", targetAddr)
	}

	ep := snap.SelectEndpointForScheme(scheme)
	if !ep.Valid() {
		return b.dialChecked(ctx, "tcp", targetAddr)
	}

	checkedDialer := bridgeContextDialer{fn: b.dialChecked}
	switch ep.Protocol {
	case contracts.ProxyProtocolSOCKS5:
		var auth *proxy.Auth
		if snap.HasAuth {
			auth = &proxy.Auth{User: snap.Username, Password: snap.Password}
		}
		s5Addr := net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port)))
		dialer, err := proxy.SOCKS5("tcp", s5Addr, auth, checkedDialer)
		if err != nil {
			return nil, err
		}
		if ctxDialer, ok := dialer.(proxy.ContextDialer); ok {
			return ctxDialer.DialContext(ctx, "tcp", targetAddr)
		}
		return dialer.Dial("tcp", targetAddr)

	case contracts.ProxyProtocolHTTP, contracts.ProxyProtocolHTTPS:
		return dialViaHTTPConnect(ctx, b.dialChecked, ep, snap.Username, snap.Password, targetAddr)

	default:
		return b.dialChecked(ctx, "tcp", targetAddr)
	}
}

type bridgeContextDialer struct {
	fn DialFunc
}

// Dial 实现 [proxy.Dialer]，使用带自环校验的拨号函数发起底层 TCP 连接。
func (d bridgeContextDialer) Dial(network, addr string) (net.Conn, error) {
	return d.fn(context.Background(), network, addr)
}

// DialContext 实现 [proxy.ContextDialer]，携带调用方上下文执行带自环校验的底层 TCP 拨号。
func (d bridgeContextDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.fn(ctx, network, addr)
}

func dialViaHTTPConnect(
	ctx context.Context,
	dialFn DialFunc,
	ep *Endpoint,
	username, password, targetAddr string,
) (net.Conn, error) {
	proxyAddr := net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port)))
	rawConn, err := dialFn(ctx, "tcp", proxyAddr)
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

// Read 实现 [net.Conn]，优先消费 HTTP CONNECT 握手期间预读入缓冲区的剩余字节。
func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func ensureTargetPort(raw, defaultPort string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return trimmed
	}
	if host, port, err := net.SplitHostPort(trimmed); err == nil {
		if port == "" {
			return net.JoinHostPort(strings.Trim(host, "[]"), defaultPort)
		}
		return net.JoinHostPort(strings.Trim(host, "[]"), port)
	}
	return net.JoinHostPort(strings.Trim(trimmed, "[]"), defaultPort)
}

func closeWrite(conn net.Conn) bool {
	if conn == nil {
		return false
	}
	if bc, ok := conn.(*bufferedConn); ok {
		conn = bc.Conn
	}
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite() == nil
	}
	return false
}

func stripProxyHopHeaders(h http.Header) {
	if h == nil {
		return
	}
	// 严格按 RFC 7230 §6.1 先移除 Connection 头动态声明的全部逐跳头，再剥离标准逐跳头。
	for _, connVal := range h.Values("Connection") {
		for _, field := range strings.Split(connVal, ",") {
			if name := strings.TrimSpace(field); name != "" {
				h.Del(name)
			}
		}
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
