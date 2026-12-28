package transport

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/coder/websocket"
	"github.com/flynn/noise"
)

// ==============================
// 导出常量、指纹工具与 Noise NK Responder 连接
// ==============================

// 冻结的跨语言（Go ↔ Rust）Noise NK 端到端加密线协议常量。
const (
	// NoiseRelayPrologue 锁定 Go 与 Rust 双端在 Noise NK 握手阶段共同混入的协议 Prologue。
	NoiseRelayPrologue = "verdor-relay-v1"
	// NoiseStaticKeyLen 锁定 X25519 静态公私钥的精确字节长度。
	NoiseStaticKeyLen = 32
	// NoiseMaxPlaintextBytes 锁定单条 WebSocket Binary 帧承载的最大明文长度（65535 减 16 字节 ChaChaPoly 标签）。
	NoiseMaxPlaintextBytes = 65519
	// NoiseWSReadLimitBytes 锁定数据通道 WebSocket 单帧读取上限（128 KiB）。
	NoiseWSReadLimitBytes = 128 * 1024
)

// FormatShortPubKeyFingerprint 计算 32 字节 Curve25519 公钥的 8 位大写短指纹（格式 "XXXX-XXXX"，取 SHA-256 前 4 字节）。
// 当 pub 为空时返回空字符串。
func FormatShortPubKeyFingerprint(pub []byte) string {
	if len(pub) == 0 {
		return ""
	}
	sum := sha256.Sum256(pub)
	encoded := strings.ToUpper(hex.EncodeToString(sum[:4]))
	return encoded[:4] + "-" + encoded[4:]
}

// NoiseNKResponderConn 封装完成 Noise_NK_25519_ChaChaPoly_SHA256 握手后的 WebSocket 双向加密字节流，
// 实现完整 [net.Conn] 接口以直接承载上游 `yamux.Server` 多路复用会话。
//
// 传输层严格采用 1:1 WebSocket Binary 帧映射（无额外长度前缀头）：
// 写侧按 [NoiseMaxPlaintextBytes] 分片并由互斥锁串行化加密与发帧以保证 Noise Nonce 单调递增；
// 读侧按单条 Binary 帧解密并缓存到内部切片供流式消费，拒绝一切非 Binary 帧。
type NoiseNKResponderConn struct {
	ws         *websocket.Conn    // 底层中继数据 WebSocket 连接
	ctx        context.Context    // 独立于握手超时的连接长期生命周期上下文
	cancel     context.CancelFunc // 关闭连接时取消所有阻塞读写的取消函数
	sendCS     *noise.CipherState // Responder → Initiator 加密态（Noise Split 的 cs2）
	recvCS     *noise.CipherState // Initiator → Responder 解密态（Noise Split 的 cs1）
	localAddr  net.Addr           // 逻辑本端地址标识
	remoteAddr net.Addr           // 逻辑对端地址标识

	readMu  sync.Mutex // 串行化接收帧读取、解密与读缓冲消费
	readBuf []byte     // 尚未被 Read 消费完的解密明文切片

	writeMu sync.Mutex // 串行化明文分片、加密与发帧，确保 Noise Nonce 严格单调递增

	deadlineMu          sync.Mutex         // 保护读写截止时间与在途唤醒取消器（BUG 0109 / BUG 0184）
	readDeadline        time.Time          // 当前读截止时间（零值表示无超时）
	writeDeadline       time.Time          // 当前写截止时间（零值表示回落至 defaultWriteTimeout）
	defaultWriteTimeout time.Duration      // 未显式设置 writeDeadline 时的单分片兜底写超时（防半开死链占锁，BUG 0184）
	readGen             uint64             // 在途读操作代次号
	readCancel          context.CancelFunc // 正在阻塞的读操作取消器
	readTimer           *time.Timer        // 在途读截止时间定时器
	readTimedOut        bool               // 标记当前在途读因 SetReadDeadline / SetDeadline 被打断
	writeGen            uint64             // 在途写操作代次号
	writeCancel         context.CancelFunc // 正在阻塞的写操作取消器
	writeTimer          *time.Timer        // 在途写截止时间定时器
	writeTimedOut       bool               // 标记当前在途写因 SetWriteDeadline / SetDeadline 被打断

	closed    atomic.Bool // 标识连接是否已关闭
	closeOnce sync.Once   // 确保 Close 幂等执行
}

var _ net.Conn = (*NoiseNKResponderConn)(nil)

// HandshakeNoiseNKResponder 在已建立的 WebSocket 数据连接上以 Responder 角色执行
// `Noise_NK_25519_ChaChaPoly_SHA256` 2-RTT 单轮握手（严格 2 条 Binary 帧，混入 [NoiseRelayPrologue]）。
//
// 握手完成后返回的 [*NoiseNKResponderConn] 持有独立的长期上下文，
// 不会因入参握手 ctx 过期而被意外中断；握手失败时不关闭 wsConn，由调用方统一回收。
func HandshakeNoiseNKResponder(
	ctx context.Context,
	wsConn *websocket.Conn,
	privKey32 []byte,
	pubKey32 []byte,
) (*NoiseNKResponderConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if wsConn == nil {
		return nil, fmt.Errorf("%w: websocket connection is nil", contracts.ErrInvalidArgument)
	}
	if len(privKey32) != NoiseStaticKeyLen || len(pubKey32) != NoiseStaticKeyLen {
		return nil, fmt.Errorf("%w: noise static keypair must be %d bytes each (got priv=%d pub=%d)",
			contracts.ErrInvalidArgument, NoiseStaticKeyLen, len(privKey32), len(pubKey32))
	}

	privCopy := append([]byte(nil), privKey32...)
	pubCopy := append([]byte(nil), pubKey32...)

	wsConn.SetReadLimit(NoiseWSReadLimitBytes)

	hs, err := noise.NewHandshakeState(noise.Config{
		CipherSuite: noiseRelayCipherSuite,
		Random:      rand.Reader,
		Pattern:     noise.HandshakeNK,
		Initiator:   false,
		Prologue:    []byte(NoiseRelayPrologue),
		StaticKeypair: noise.DHKey{
			Private: privCopy,
			Public:  pubCopy,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("transport: init noise nk responder state: %w", err)
	}

	// Msg 1: <- e, es（严格读取单条 WebSocket Binary 帧，无额外长度前缀）。
	typ, msg1, err := wsConn.Read(ctx)
	if err != nil {
		return nil, fmt.Errorf("transport: read noise nk msg1: %w", err)
	}
	if typ != websocket.MessageBinary {
		return nil, fmt.Errorf("%w: expected binary frame for noise msg1, got %v", contracts.ErrInvalidArgument, typ)
	}
	if _, _, _, err := hs.ReadMessage(nil, msg1); err != nil {
		return nil, fmt.Errorf("transport: decrypt noise nk msg1: %w", err)
	}

	// Msg 2: -> e, ee（Responder 侧 cs1 为 Initiator→Responder 收包密钥，cs2 为 Responder→Initiator 发包密钥）。
	msg2, cs1, cs2, err := hs.WriteMessage(nil, nil)
	if err != nil {
		return nil, fmt.Errorf("transport: write noise nk msg2: %w", err)
	}
	if cs1 == nil || cs2 == nil {
		return nil, errors.New("transport: noise nk handshake did not yield transport cipher states")
	}
	if err := wsConn.Write(ctx, websocket.MessageBinary, msg2); err != nil {
		return nil, fmt.Errorf("transport: send noise nk msg2: %w", err)
	}

	connCtx, cancel := context.WithCancel(context.Background())
	return &NoiseNKResponderConn{
		ws:                  wsConn,
		ctx:                 connCtx,
		cancel:              cancel,
		sendCS:              cs2,
		recvCS:              cs1,
		localAddr:           relayNetAddr{network: "noise-nk-ws", address: "daemon"},
		remoteAddr:          relayNetAddr{network: "noise-nk-ws", address: "hub-relay-peer"},
		defaultWriteTimeout: defaultNoiseChunkWriteTimeout,
	}, nil
}

// Read 从加密 WebSocket 通道读取并解密明文字节到 p。
// 若单条加密帧明文大于 len(p)，剩余字节会暂存在内部缓冲中供后续 Read 消费。
func (c *NoiseNKResponderConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	if len(c.readBuf) > 0 {
		n := copy(p, c.readBuf)
		if n == len(c.readBuf) {
			c.readBuf = nil
		} else {
			c.readBuf = c.readBuf[n:]
		}
		return n, nil
	}

	if c.closed.Load() {
		return 0, net.ErrClosed
	}

	for len(c.readBuf) == 0 {
		rctx, rgen, expired := c.beginReadIO()
		if expired {
			return 0, os.ErrDeadlineExceeded
		}
		typ, payload, err := c.ws.Read(rctx)
		timedOut := c.endReadIO(rgen)
		if err != nil {
			return 0, c.classifyIOErr(err, rctx, timedOut)
		}
		if typ != websocket.MessageBinary {
			_ = c.Close()
			return 0, fmt.Errorf("transport: unexpected non-binary websocket frame (%v) on noise tunnel", typ)
		}
		plaintext, err := c.recvCS.Decrypt(nil, nil, payload)
		if err != nil {
			_ = c.Close()
			return 0, fmt.Errorf("transport: noise decrypt failed: %w", err)
		}
		if len(plaintext) > 0 {
			c.readBuf = plaintext
		}
	}

	n := copy(p, c.readBuf)
	if n == len(c.readBuf) {
		c.readBuf = nil
	} else {
		c.readBuf = c.readBuf[n:]
	}
	return n, nil
}

// Write 将明文 p 按上限 [NoiseMaxPlaintextBytes] 分片加密并逐帧发送为 WebSocket Binary 帧。
// 全程由 writeMu 串行化以保证底层 Noise CipherState Nonce 严格单调递增。
func (c *NoiseNKResponderConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.closed.Load() {
		return 0, net.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}

	written := 0
	for len(p) > 0 {
		if c.closed.Load() {
			return written, net.ErrClosed
		}
		wctx, wgen, expired := c.beginWriteIO()
		if expired {
			return written, os.ErrDeadlineExceeded
		}

		chunkLen := len(p)
		if chunkLen > NoiseMaxPlaintextBytes {
			chunkLen = NoiseMaxPlaintextBytes
		}
		ciphertext, err := c.sendCS.Encrypt(nil, nil, p[:chunkLen])
		if err != nil {
			_ = c.endWriteIO(wgen)
			_ = c.Close()
			return written, fmt.Errorf("transport: noise encrypt failed: %w", err)
		}
		err = c.ws.Write(wctx, websocket.MessageBinary, ciphertext)
		timedOut := c.endWriteIO(wgen)
		if err != nil {
			// Encrypt 已推进本地发送 Nonce，底层发送失败必须立刻关闭连接杜绝 Nonce 失步后的二次误用。
			_ = c.Close()
			return written, c.classifyIOErr(err, wctx, timedOut)
		}
		written += chunkLen
		p = p[chunkLen:]
	}
	return written, nil
}

// Close 幂等关闭加密连接并立即释放底层 WebSocket 句柄，唤醒所有阻塞中的读写调用。
func (c *NoiseNKResponderConn) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.cancel()
		if c.ws != nil {
			_ = c.ws.CloseNow()
		}
	})
	return nil
}

// LocalAddr 返回该 Noise 隧道在 Daemon 侧的逻辑地址标识。
func (c *NoiseNKResponderConn) LocalAddr() net.Addr {
	return c.localAddr
}

// RemoteAddr 返回该 Noise 隧道在远端中继对端的逻辑地址标识。
func (c *NoiseNKResponderConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

// SetDeadline 同时更新连接的读与写截止时间（零值表示取消截止时间限制），并即时唤醒在途阻塞 I/O（BUG 0109）。
func (c *NoiseNKResponderConn) SetDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	c.applyReadDeadlineLocked(t)
	c.applyWriteDeadlineLocked(t)
	c.deadlineMu.Unlock()
	return nil
}

// SetReadDeadline 更新连接的读截止时间（零值表示取消读超时），并即时唤醒在途阻塞 Read（BUG 0109）。
func (c *NoiseNKResponderConn) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.readDeadline = t
	c.applyReadDeadlineLocked(t)
	c.deadlineMu.Unlock()
	return nil
}

// SetWriteDeadline 更新连接的写截止时间（零值表示取消写超时），并即时唤醒在途阻塞 Write（BUG 0109）。
func (c *NoiseNKResponderConn) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	c.writeDeadline = t
	c.applyWriteDeadlineLocked(t)
	c.deadlineMu.Unlock()
	return nil
}

// ==============================
// 私有 Noise 套件、地址与截止时间辅助
// ==============================

const defaultNoiseChunkWriteTimeout = 45 * time.Second // 单条 64 KiB 密文帧在无显式 writeDeadline 时的兜底写超时（BUG 0184）

var noiseRelayCipherSuite = noise.NewCipherSuite(noise.DH25519, noise.CipherChaChaPoly, noise.HashSHA256)

type relayNetAddr struct {
	network string // 逻辑网络协议名称
	address string // 逻辑端点地址描述
}

// Network 实现 [net.Addr]，返回逻辑协议名称。
func (a relayNetAddr) Network() string { return a.network }

// String 实现 [net.Addr]，返回逻辑端点地址描述。
func (a relayNetAddr) String() string { return a.address }

func (c *NoiseNKResponderConn) beginReadIO() (context.Context, uint64, bool) {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline) {
		return nil, 0, true
	}
	c.readGen++
	gen := c.readGen
	ioCtx, cancel := context.WithCancel(c.ctx)
	c.readCancel = cancel
	c.readTimedOut = false
	c.applyReadDeadlineLocked(c.readDeadline)
	return ioCtx, gen, false
}

func (c *NoiseNKResponderConn) endReadIO(gen uint64) bool {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if c.readGen != gen {
		return false
	}
	timedOut := c.readTimedOut
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	if c.readCancel != nil {
		c.readCancel()
		c.readCancel = nil
	}
	c.readTimedOut = false
	return timedOut
}

func (c *NoiseNKResponderConn) applyReadDeadlineLocked(dl time.Time) {
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
	if c.readCancel == nil || dl.IsZero() {
		return
	}
	if !time.Now().Before(dl) {
		c.readTimedOut = true
		c.readCancel()
		return
	}
	gen := c.readGen
	c.readTimer = time.AfterFunc(time.Until(dl), func() {
		c.deadlineMu.Lock()
		if c.readGen == gen && c.readCancel != nil {
			c.readTimedOut = true
			c.readCancel()
		}
		c.deadlineMu.Unlock()
	})
}

func (c *NoiseNKResponderConn) beginWriteIO() (context.Context, uint64, bool) {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline) {
		return nil, 0, true
	}
	c.writeGen++
	gen := c.writeGen
	ioCtx, cancel := context.WithCancel(c.ctx)
	c.writeCancel = cancel
	c.writeTimedOut = false
	c.applyWriteDeadlineLocked(c.writeDeadline)
	return ioCtx, gen, false
}

func (c *NoiseNKResponderConn) endWriteIO(gen uint64) bool {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if c.writeGen != gen {
		return false
	}
	timedOut := c.writeTimedOut
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	if c.writeCancel != nil {
		c.writeCancel()
		c.writeCancel = nil
	}
	c.writeTimedOut = false
	return timedOut
}

func (c *NoiseNKResponderConn) applyWriteDeadlineLocked(dl time.Time) {
	if c.writeTimer != nil {
		c.writeTimer.Stop()
		c.writeTimer = nil
	}
	if c.writeCancel == nil {
		return
	}
	effectiveDL := dl
	if effectiveDL.IsZero() && c.defaultWriteTimeout > 0 {
		effectiveDL = time.Now().Add(c.defaultWriteTimeout)
	}
	if effectiveDL.IsZero() {
		return
	}
	if !time.Now().Before(effectiveDL) {
		c.writeTimedOut = true
		c.writeCancel()
		return
	}
	gen := c.writeGen
	c.writeTimer = time.AfterFunc(time.Until(effectiveDL), func() {
		c.deadlineMu.Lock()
		if c.writeGen == gen && c.writeCancel != nil {
			c.writeTimedOut = true
			c.writeCancel()
		}
		c.deadlineMu.Unlock()
	})
}

func (c *NoiseNKResponderConn) classifyIOErr(err error, ioCtx context.Context, timedOut bool) error {
	if timedOut {
		return os.ErrDeadlineExceeded
	}
	if c.closed.Load() {
		return net.ErrClosed
	}
	if ioCtx != nil && errors.Is(ioCtx.Err(), context.DeadlineExceeded) && c.ctx.Err() == nil {
		return os.ErrDeadlineExceeded
	}
	switch websocket.CloseStatus(err) {
	case websocket.StatusNormalClosure, websocket.StatusGoingAway:
		return io.EOF
	}
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	return err
}
