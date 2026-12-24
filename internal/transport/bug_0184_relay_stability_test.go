package transport

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/flynn/noise"
	"github.com/hashicorp/yamux"
)

// ==============================
// BUG 0184 Yamux 超时对齐、诊断日志透出与 Noise 半开写超时兜底回归测试
// ==============================

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncLogBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncLogBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

// TestBug0184_HubVirtualListenerYamuxTimeoutAndDiagnosticLogs 验证：
//  1. HubVirtualListener 默认启用 30s 保活周期与 45s ConnectionWriteTimeout（不再使用 10s 激进默认值）；
//  2. 当对端静默失联触发 Yamux ErrKeepAliveTimeout 时，不再被 io.Discard 吞没，而是写入结构化 slog 诊断日志。
func TestBug0184_HubVirtualListenerYamuxTimeoutAndDiagnosticLogs(t *testing.T) {
	defaultLn := NewHubVirtualListener()
	defer func() { _ = defaultLn.Close() }()

	if defaultLn.keepAliveInterval != 30*time.Second {
		t.Fatalf("expected default keepAliveInterval=30s, got %v", defaultLn.keepAliveInterval)
	}
	if defaultLn.connectionWriteTimeout != 45*time.Second {
		t.Fatalf("expected default connectionWriteTimeout=45s, got %v", defaultLn.connectionWriteTimeout)
	}

	var logOut syncLogBuffer
	logger := slog.New(slog.NewTextHandler(&logOut, &slog.HandlerOptions{Level: slog.LevelWarn}))

	fastLn := NewHubVirtualListenerWithOptions(HubVirtualListenerOptions{
		KeepAliveInterval:      60 * time.Millisecond,
		ConnectionWriteTimeout: 90 * time.Millisecond,
		Logger:                 logger,
	})
	defer func() { _ = fastLn.Close() }()

	serverSide, clientSide := net.Pipe()
	defer func() { _ = clientSide.Close() }()

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- fastLn.ServeEncryptedConn(context.Background(), serverSide)
	}()

	// 仅读取一次服务端发来的 Yamux Ping(SYN) 12 字节帧头，但故意不回复 Ping(ACK)，模拟对端保活超时。
	var hdr [12]byte
	if _, err := io.ReadFull(clientSide, hdr[:]); err != nil {
		t.Fatalf("read yamux ping header failed: %v", err)
	}
	if hdr[0] != 0 || hdr[1] != 0x02 { // version=0, type=Ping(2)
		t.Fatalf("unexpected yamux frame header: %v", hdr)
	}
	pingID := binary.BigEndian.Uint32(hdr[8:12])
	_ = pingID

	// 继续排空后续写操作但绝不回 ACK，避免 net.Pipe 阻塞写本身掩盖 keepalive 超时分支。
	go func() {
		_, _ = io.Copy(io.Discard, clientSide)
	}()

	select {
	case err := <-serveErrCh:
		if err != nil && !errors.Is(err, yamux.ErrKeepAliveTimeout) && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
			t.Fatalf("unexpected ServeEncryptedConn exit error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for yamux keepalive timeout")
	}

	logs := logOut.String()
	if !strings.Contains(logs, "hub relay yamux diagnostic") || !strings.Contains(strings.ToLower(logs), "keepalive") {
		t.Fatalf("expected yamux keepalive failure to be logged to slog, got logs=%q", logs)
	}

	// 验证良性 EOF 被过滤，而帧截断 unexpected EOF 仍会被记录。
	writer := &yamuxDiagnosticLogWriter{logger: logger}
	_, _ = writer.Write([]byte("2026/12/24 21:00:00 [ERR] yamux: Failed to read header: EOF\n"))
	_, _ = writer.Write([]byte("2026/12/24 21:00:01 [ERR] yamux: Failed to read stream data: unexpected EOF\n"))
	updatedLogs := logOut.String()
	if strings.Contains(updatedLogs, "Failed to read header: EOF") {
		t.Fatalf("expected benign plain EOF to be filtered, got logs=%q", updatedLogs)
	}
	if !strings.Contains(updatedLogs, "unexpected EOF") {
		t.Fatalf("expected truncated frame unexpected EOF to be preserved, got logs=%q", updatedLogs)
	}
}

// TestBug0184_NoiseConnDefaultChunkWriteTimeoutBreaksHalfOpenDeadlock 验证当上层（如 hashicorp/yamux）
// 从未调用 SetWriteDeadline 时，NoiseNKResponderConn 仍会在单分片兜底写超时到达后中断半开死连接并返回 os.ErrDeadlineExceeded。
func TestBug0184_NoiseConnDefaultChunkWriteTimeoutBreaksHalfOpenDeadlock(t *testing.T) {
	staticKP, err := noise.DH25519.GenerateKeypair(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKeypair: %v", err)
	}

	serverConnCh := make(chan *NoiseNKResponderConn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, acceptErr := websocket.Accept(w, r, nil)
		if acceptErr != nil {
			return
		}
		conn, hsErr := HandshakeNoiseNKResponder(r.Context(), ws, staticKP.Private, staticKP.Public)
		if hsErr != nil {
			return
		}
		serverConnCh <- conn
		<-r.Context().Done()
	}))
	defer srv.Close()

	// 在客户端与服务端之间插入可控黑洞 TCP 代理，以便在握手完成后冻结接收窗口。
	var freezeDownstream atomic.Bool
	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen proxy: %v", err)
	}
	defer func() { _ = proxyLn.Close() }()

	upstreamAddr := strings.TrimPrefix(srv.URL, "http://")
	go func() {
		for {
			dc, aerr := proxyLn.Accept()
			if aerr != nil {
				return
			}
			go func(down net.Conn) {
				defer func() { _ = down.Close() }()
				up, derr := net.Dial("tcp", upstreamAddr)
				if derr != nil {
					return
				}
				defer func() { _ = up.Close() }()
				if tc, ok := down.(*net.TCPConn); ok {
					_ = tc.SetWriteBuffer(2048)
					_ = tc.SetReadBuffer(2048)
				}
				if tc, ok := up.(*net.TCPConn); ok {
					_ = tc.SetWriteBuffer(2048)
					_ = tc.SetReadBuffer(2048)
				}
				go func() { _, _ = io.Copy(up, down) }()
				buf := make([]byte, 1024)
				for {
					if freezeDownstream.Load() {
						time.Sleep(10 * time.Millisecond)
						continue
					}
					n, rerr := up.Read(buf)
					if n > 0 {
						if _, werr := down.Write(buf[:n]); werr != nil {
							return
						}
					}
					if rerr != nil {
						return
					}
				}
			}(dc)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	clientWS, _, err := websocket.Dial(ctx, "ws://"+proxyLn.Addr().String(), nil)
	if err != nil {
		t.Fatalf("websocket.Dial: %v", err)
	}
	defer func() { _ = clientWS.CloseNow() }()

	if _, err := handshakeTestNoiseNKInitiator(ctx, clientWS, staticKP.Public, NoiseRelayPrologue); err != nil {
		t.Fatalf("handshakeTestNoiseNKInitiator: %v", err)
	}

	var responder *NoiseNKResponderConn
	select {
	case responder = <-serverConnCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for NoiseNKResponderConn")
	}
	defer func() { _ = responder.Close() }()

	// 将默认单分片兜底写超时缩短为 120ms（不调用 SetWriteDeadline），冻结下行接收窗口并持续灌入大载荷直至填满内核发送缓冲区。
	responder.deadlineMu.Lock()
	responder.defaultWriteTimeout = 120 * time.Millisecond
	responder.deadlineMu.Unlock()
	freezeDownstream.Store(true)

	largeBuf := bytes.Repeat([]byte{0x5c}, 4*1024*1024)
	start := time.Now()
	_, writeErr := responder.Write(largeBuf)
	elapsed := time.Since(start)

	if !errors.Is(writeErr, os.ErrDeadlineExceeded) {
		t.Fatalf("expected os.ErrDeadlineExceeded from fallback write timeout, got %v", writeErr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("fallback write timeout took unexpectedly long: %v", elapsed)
	}
	if !responder.closed.Load() {
		t.Fatal("expected NoiseNKResponderConn to self-close after chunk write failure to prevent nonce desync")
	}
}
