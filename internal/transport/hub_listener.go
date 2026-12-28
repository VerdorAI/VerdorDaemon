package transport

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/hashicorp/yamux"
)

// ==============================
// 导出 Hub 虚拟监听器与首字节双协议嗅探
// ==============================

// HubVirtualListenerOptions 配置 [HubVirtualListener] 的协议嗅探超时、Yamux 保活预算与 HTTP/1.1 回滚开关。
type HubVirtualListenerOptions struct {
	// DisableHTTP1 为 true 时禁用 HTTP/1.1 Connect JSON 分流（收到 `POST ` 首字节将立即关闭该逻辑流），
	// 仅保留既有 HTTP/2 gRPC 透传路径，供紧急回滚使用。
	DisableHTTP1 bool
	// SniffTimeout 限制单条 yamux 逻辑流完成首字节协议嗅探的最长等待时长；非正数时默认 10 秒。
	SniffTimeout time.Duration
	// KeepAliveInterval 配置 yamux 协议层保活 Ping 周期；非正数时默认 30 秒（BUG 0184）。
	KeepAliveInterval time.Duration
	// ConnectionWriteTimeout 配置 yamux 控制帧写超时与 Ping ACK 等待预算；非正数时默认 45 秒，
	// 避免 8 MiB 大流窗口传输期间因默认 10 秒超时误触发 ErrKeepAliveTimeout 断连（BUG 0184）。
	ConnectionWriteTimeout time.Duration
	// Logger 接收脱敏后的 yamux 异常诊断事件；为 nil 时回退至 slog.Default()（BUG 0184）。
	Logger *slog.Logger
}

// HubVirtualListener 将来自多个 Noise NK 加密隧道上的 `yamux` v0 逻辑流按首字节非破坏性嗅探并分流：
//   - 匹配 HTTP/2 Client Connection Preface（24 字节 `PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n`）的流投入主 [HubVirtualListener.Accept] 队列，
//     供现有 `grpc.Server` 无感知服务（`VerdorCLI` 与 Electron 桌面端 100% 兼容）；
//   - 匹配 HTTP/1.1 `POST ` 的流投入 [HubVirtualListener.HTTP1Listener] 队列，
//     供 [ConnectHTTP1Handler] 承接浏览器侧 Connect Protocol v1 JSON 请求；
//   - 其他非法首字节、超时连接或在禁用 HTTP/1.1 开关下的 `POST ` 流会被立即关闭，不影响同一 yamux 会话上的其他逻辑流。
type HubVirtualListener struct {
	addr                   net.Addr      // 虚拟监听器的逻辑地址标识
	acceptCh               chan net.Conn // 待 gRPC Server 通过 Accept 消费的 HTTP/2 逻辑流队列
	http1AcceptCh          chan net.Conn // 待 HTTP/1.1 Server 通过 HTTP1Listener 消费的 Connect 逻辑流队列
	closeCh                chan struct{} // 主监听器永久关闭通知通道（绝不关闭 acceptCh 以免并发写入 panic）
	http1CloseCh           chan struct{} // HTTP/1.1 子监听器关闭通知通道（可早于主监听器独立关闭，主关闭时联动关闭）
	sniffSem               chan struct{} // 限制并发嗅探协程数防慢连接风暴
	disableHTTP1           bool          // 回滚开关：禁用 HTTP/1.1 分支
	sniffTimeout           time.Duration // 单流首字节嗅探超时
	keepAliveInterval      time.Duration // yamux 服务端保活探测间隔
	connectionWriteTimeout time.Duration // yamux 控制写与 Ping ACK 超时预算
	logger                 *slog.Logger  // 结构化诊断日志器

	mu          sync.Mutex                  // 保护 closed、http1Closed 与 sessions 集合
	closed      bool                        // 标识主监听器是否已永久关闭
	http1Closed bool                        // 标识 HTTP/1.1 子监听器是否已关闭
	sessions    map[*yamux.Session]struct{} // 当前活跃的全部 yamux 服务端会话集合
}

var _ net.Listener = (*HubVirtualListener)(nil)

// NewHubVirtualListener 使用默认配置（启用双协议首字节嗅探、10 秒嗅探超时）创建一个新的 [HubVirtualListener]。
func NewHubVirtualListener() *HubVirtualListener {
	return NewHubVirtualListenerWithOptions(HubVirtualListenerOptions{})
}

// NewHubVirtualListenerWithOptions 按给定 opts 创建一个新的 [HubVirtualListener] 实例。
func NewHubVirtualListenerWithOptions(opts HubVirtualListenerOptions) *HubVirtualListener {
	sniffTimeout := opts.SniffTimeout
	if sniffTimeout <= 0 {
		sniffTimeout = defaultHubSniffTimeout
	}
	keepAliveInterval := opts.KeepAliveInterval
	if keepAliveInterval <= 0 {
		keepAliveInterval = hubYamuxKeepAliveInterval
	}
	connWriteTimeout := opts.ConnectionWriteTimeout
	if connWriteTimeout <= 0 {
		connWriteTimeout = hubYamuxConnectionWriteTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &HubVirtualListener{
		addr:                   relayNetAddr{network: "hub-relay", address: "verdor-hub-virtual"},
		acceptCh:               make(chan net.Conn, defaultHubAcceptQueueSize),
		http1AcceptCh:          make(chan net.Conn, defaultHubAcceptQueueSize),
		closeCh:                make(chan struct{}),
		http1CloseCh:           make(chan struct{}),
		sniffSem:               make(chan struct{}, defaultHubMaxConcurrentSniffs),
		disableHTTP1:           opts.DisableHTTP1,
		sniffTimeout:           sniffTimeout,
		keepAliveInterval:      keepAliveInterval,
		connectionWriteTimeout: connWriteTimeout,
		logger:                 logger,
		sessions:               make(map[*yamux.Session]struct{}),
	}
}

// HTTP1Listener 返回仅接收 HTTP/1.1 `POST ` 逻辑流的子 [net.Listener]，供标准库 `*http.Server` 挂载 [ConnectHTTP1Handler]。
//
// 关闭该子监听器只会停止接受并释放尚未消费的 HTTP/1.1 逻辑流，不会关闭主 [HubVirtualListener] 或影响既有 HTTP/2 gRPC 会话；
// 关闭主 [HubVirtualListener] 时会自动联动关闭本子监听器。
func (l *HubVirtualListener) HTTP1Listener() net.Listener {
	return &hubHTTP1SubListener{parent: l}
}

// ServeEncryptedConn 在已完成 Noise NK 握手的加密连接 conn 上启动 `yamux.Server` 会话，
// 持续接受对端开启的逻辑流并并发执行首字节协议嗅探，将合法流分别投入 HTTP/2 或 HTTP/1.1 队列，
// 直至会话结束、ctx 取消或监听器关闭。
//
// 本方法在返回前确保关闭 yamux 会话、等待本会话派生的嗅探协程全部退出并关闭底层 conn，零协程残留。
func (l *HubVirtualListener) ServeEncryptedConn(ctx context.Context, conn net.Conn) error {
	if conn == nil {
		return fmt.Errorf("%w: encrypted connection is nil", contracts.ErrInvalidArgument)
	}

	ycfg := yamux.DefaultConfig()
	ycfg.MaxStreamWindowSize = hubYamuxMaxStreamWindowBytes
	ycfg.KeepAliveInterval = l.keepAliveInterval
	ycfg.ConnectionWriteTimeout = l.connectionWriteTimeout
	ycfg.EnableKeepAlive = true
	ycfg.LogOutput = &yamuxDiagnosticLogWriter{logger: l.logger}

	session, err := yamux.Server(conn, ycfg)
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("transport: start yamux server: %w", err)
	}

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = session.Close()
		_ = conn.Close()
		return net.ErrClosed
	}
	l.sessions[session] = struct{}{}
	l.mu.Unlock()

	var sniffWG sync.WaitGroup
	defer func() {
		l.mu.Lock()
		delete(l.sessions, session)
		l.mu.Unlock()
		_ = session.Close()
		_ = conn.Close()
		sniffWG.Wait()
	}()

	var ctxDone <-chan struct{}
	sessDone := make(chan struct{})
	if ctx != nil {
		ctxDone = ctx.Done()
		go func() {
			select {
			case <-ctxDone:
				_ = session.Close()
			case <-l.closeCh:
				_ = session.Close()
			case <-sessDone:
			}
		}()
	} else {
		go func() {
			select {
			case <-l.closeCh:
				_ = session.Close()
			case <-sessDone:
			}
		}()
	}
	defer close(sessDone)

	for {
		stream, acceptErr := session.AcceptStream()
		if acceptErr != nil {
			if l.isClosed() {
				return net.ErrClosed
			}
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			return acceptErr
		}

		// 若监听器在刚接纳到流时已关闭，优先立即回收该流。
		select {
		case <-l.closeCh:
			_ = stream.Close()
			return net.ErrClosed
		default:
		}

		// 受信号量限流后异步执行首字节嗅探，防止单条慢连接阻塞同一 yamux 会话上的其他正常流。
		select {
		case l.sniffSem <- struct{}{}:
		case <-l.closeCh:
			_ = stream.Close()
			return net.ErrClosed
		case <-ctxDone:
			_ = stream.Close()
			return ctx.Err()
		}

		sniffWG.Add(1)
		go func(st net.Conn) {
			defer sniffWG.Done()
			defer func() { <-l.sniffSem }()
			l.sniffAndDispatch(st, ctxDone)
		}(stream)
	}
}

// Accept 阻塞等待并返回下一条匹配 HTTP/2 Client Connection Preface 的 `yamux` 逻辑流；
// 监听器关闭后立即返回 [net.ErrClosed]。
func (l *HubVirtualListener) Accept() (net.Conn, error) {
	select {
	case <-l.closeCh:
		return nil, net.ErrClosed
	default:
	}

	select {
	case <-l.closeCh:
		return nil, net.ErrClosed
	case conn := <-l.acceptCh:
		return conn, nil
	}
}

// CloseActiveSessions 立即关闭当前所有活跃的 `yamux` 会话以切断现有中继隧道，
// 但保持监听器本身处于开放状态（不会唤醒或中止外层 `grpc.Server.Serve` 或 `http.Server.Serve` 循环）。
// 适用于节点令牌被吊销或解绑后需要就地断链同时维持 Daemon 本地自治运行的场景。
func (l *HubVirtualListener) CloseActiveSessions() {
	l.mu.Lock()
	active := make([]*yamux.Session, 0, len(l.sessions))
	for sess := range l.sessions {
		active = append(active, sess)
	}
	l.mu.Unlock()

	for _, sess := range active {
		_ = sess.Close()
	}
}

// ActiveSessions 返回当前挂载在本虚拟监听器上的活跃 `yamux` 会话数量。
func (l *HubVirtualListener) ActiveSessions() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.sessions)
}

// Close 幂等关闭主虚拟监听器与 HTTP/1.1 子监听器、终止所有活跃 `yamux` 会话并释放两队列中尚未消费的逻辑流。
func (l *HubVirtualListener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.closeCh)
	if !l.http1Closed {
		l.http1Closed = true
		close(l.http1CloseCh)
	}
	active := make([]*yamux.Session, 0, len(l.sessions))
	for sess := range l.sessions {
		active = append(active, sess)
		delete(l.sessions, sess)
	}
	l.mu.Unlock()

	for _, sess := range active {
		_ = sess.Close()
	}

	drainConnQueue(l.acceptCh)
	drainConnQueue(l.http1AcceptCh)
	return nil
}

// Addr 返回虚拟监听器的逻辑地址标识。
func (l *HubVirtualListener) Addr() net.Addr {
	return l.addr
}

// ==============================
// 私有协议嗅探、子监听器与连接重放包装
// ==============================

const (
	defaultHubAcceptQueueSize      = 64               // 单协议待消费逻辑流缓冲容量
	defaultHubMaxConcurrentSniffs  = 128              // 并发首字节嗅探协程上限
	defaultHubSniffTimeout         = 10 * time.Second // 单流首字节嗅探读超时
	hubYamuxMaxStreamWindowBytes   = 8 * 1024 * 1024  // yamux 单流最大接收窗口（8 MiB）
	hubYamuxKeepAliveInterval      = 30 * time.Second // yamux 协议层保活间隔（30 秒，与 Hub/客户端错峰，BUG 0184）
	hubYamuxConnectionWriteTimeout = 45 * time.Second // yamux 控制写与 Ping ACK 预算（匹配 8 MiB 大窗口，BUG 0184）
)

var (
	http2ClientPrefaceBytes = []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n") // 24 字节 HTTP/2 客户端连接序言
	http1PostPrefixBytes    = []byte("POST ")                            // 5 字节 HTTP/1.1 Connect POST 请求前缀
)

type hubStreamProtocol uint8

const (
	hubProtoUnknown hubStreamProtocol = iota
	hubProtoHTTP2
	hubProtoHTTP1Post
)

// sniffAndDispatch 对单条 yamux 逻辑流执行非破坏性增量首字节嗅探并投递至对应协议队列。
func (l *HubVirtualListener) sniffAndDispatch(stream net.Conn, ctxDone <-chan struct{}) {
	protoKind, peeked, ok := l.sniffStreamProtocol(stream)
	if !ok {
		_ = stream.Close()
		return
	}

	switch protoKind {
	case hubProtoHTTP2:
		select {
		case l.acceptCh <- peeked:
		case <-l.closeCh:
			_ = peeked.Close()
		case <-ctxDone:
			_ = peeked.Close()
		}

	case hubProtoHTTP1Post:
		if l.disableHTTP1 {
			_ = peeked.Close()
			return
		}
		select {
		case <-l.http1CloseCh:
			_ = peeked.Close()
			return
		default:
		}
		select {
		case l.http1AcceptCh <- peeked:
		case <-l.http1CloseCh:
			_ = peeked.Close()
		case <-l.closeCh:
			_ = peeked.Close()
		case <-ctxDone:
			_ = peeked.Close()
		}

	default:
		_ = peeked.Close()
	}
}

// sniffStreamProtocol 使用短读超时逐步读取最多 24 字节首包并判定协议类型：
//   - 读满 5 字节且前缀为 `POST ` 时立即命中 HTTP/1.1（不等待满 24 字节，避免短包或分片卡死）；
//   - 读满 24 字节且完全等于 HTTP/2 Client Connection Preface 时命中 HTTP/2；
//   - 任一阶段已读前缀与两者均不兼容时立即拒绝，零延迟关闭非法连接。
func (l *HubVirtualListener) sniffStreamProtocol(stream net.Conn) (hubStreamProtocol, net.Conn, bool) {
	if err := stream.SetReadDeadline(time.Now().Add(l.sniffTimeout)); err != nil {
		return hubProtoUnknown, nil, false
	}

	var buf [24]byte
	readLen := 0
	for readLen < len(buf) {
		n, err := stream.Read(buf[readLen:])
		if n > 0 {
			readLen += n
			prefix := buf[:readLen]

			// 已满足 5 字节 `POST `：绝不可能与 `PRI *` 重合，立刻分流至 HTTP/1.1。
			if readLen >= len(http1PostPrefixBytes) && bytes.Equal(prefix[:len(http1PostPrefixBytes)], http1PostPrefixBytes) {
				if clearErr := stream.SetReadDeadline(time.Time{}); clearErr != nil {
					return hubProtoUnknown, nil, false
				}
				return hubProtoHTTP1Post, newPeekedConn(stream, prefix), true
			}

			// 已满足完整 24 字节 HTTP/2 Preface：立刻分流至 gRPC HTTP/2。
			if readLen == len(http2ClientPrefaceBytes) && bytes.Equal(prefix, http2ClientPrefaceBytes) {
				if clearErr := stream.SetReadDeadline(time.Time{}); clearErr != nil {
					return hubProtoUnknown, nil, false
				}
				return hubProtoHTTP2, newPeekedConn(stream, prefix), true
			}

			// 实时前缀剪枝：既不可能是 HTTP/2 Preface 也不可能是 `POST ` 时立即拒绝。
			possibleH2 := bytes.HasPrefix(http2ClientPrefaceBytes, prefix)
			possibleH1 := !l.disableHTTP1 && readLen < len(http1PostPrefixBytes) && bytes.HasPrefix(http1PostPrefixBytes, prefix)
			if !possibleH2 && !possibleH1 {
				return hubProtoUnknown, nil, false
			}
		}
		if err != nil {
			return hubProtoUnknown, nil, false
		}
	}

	return hubProtoUnknown, nil, false
}

func (l *HubVirtualListener) closeHTTP1() error {
	l.mu.Lock()
	if l.http1Closed {
		l.mu.Unlock()
		return nil
	}
	l.http1Closed = true
	close(l.http1CloseCh)
	l.mu.Unlock()

	drainConnQueue(l.http1AcceptCh)
	return nil
}

func (l *HubVirtualListener) acceptHTTP1() (net.Conn, error) {
	select {
	case <-l.http1CloseCh:
		return nil, net.ErrClosed
	case <-l.closeCh:
		return nil, net.ErrClosed
	default:
	}

	select {
	case <-l.http1CloseCh:
		return nil, net.ErrClosed
	case <-l.closeCh:
		return nil, net.ErrClosed
	case conn := <-l.http1AcceptCh:
		return conn, nil
	}
}

func (l *HubVirtualListener) isClosed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// hubHTTP1SubListener 将 [HubVirtualListener] 中的 HTTP/1.1 分流队列暴露为独立 [net.Listener]。
type hubHTTP1SubListener struct {
	parent *HubVirtualListener
}

// Accept 阻塞等待并返回下一条匹配 HTTP/1.1 `POST ` 前缀的逻辑流。
func (s *hubHTTP1SubListener) Accept() (net.Conn, error) { return s.parent.acceptHTTP1() }

// Close 仅关闭 HTTP/1.1 子监听器并排空其队列，不影响主 HTTP/2 监听路径。
func (s *hubHTTP1SubListener) Close() error { return s.parent.closeHTTP1() }

// Addr 返回父虚拟监听器的逻辑地址标识。
func (s *hubHTTP1SubListener) Addr() net.Addr { return s.parent.Addr() }

// peekedConn 将首字节嗅探阶段预读的字节无损重放给上层协议解析器，随后直接透传底层 [net.Conn]。
type peekedConn struct {
	net.Conn
	mu  sync.Mutex // 保护预读前缀缓冲的并发安全消费
	buf []byte     // 尚未被上层 Read 消费的预读字节拷贝
}

func newPeekedConn(conn net.Conn, peeked []byte) *peekedConn {
	cp := make([]byte, len(peeked))
	copy(cp, peeked)
	return &peekedConn{
		Conn: conn,
		buf:  cp,
	}
}

// Read 优先返回嗅探阶段预读的字节切片，待其耗尽后直接委托底层连接读取。
func (c *peekedConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if len(c.buf) > 0 {
		n := copy(p, c.buf)
		c.buf = c.buf[n:]
		if len(c.buf) == 0 {
			c.buf = nil
		}
		c.mu.Unlock()
		return n, nil
	}
	c.mu.Unlock()
	return c.Conn.Read(p)
}

func drainConnQueue(ch chan net.Conn) {
	for {
		select {
		case stream := <-ch:
			if stream != nil {
				_ = stream.Close()
			}
		default:
			return
		}
	}
}

// yamuxDiagnosticLogWriter 将 hashicorp/yamux 的告警/错误行过滤正常关停噪音后桥接至结构化 slog（BUG 0184）。
type yamuxDiagnosticLogWriter struct {
	logger *slog.Logger
}

// Write 实现 [io.Writer]，过滤 yamux 正常关停噪音并将异常告警行转发至结构化 slog。
func (w *yamuxDiagnosticLogWriter) Write(p []byte) (int, error) {
	total := len(p)
	if w == nil || w.logger == nil || total == 0 {
		return total, nil
	}
	for _, rawLine := range strings.Split(string(p), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if idx := strings.Index(line, "[ERR]"); idx >= 0 {
			line = strings.TrimSpace(line[idx:])
		} else if idx := strings.Index(line, "[WARN]"); idx >= 0 {
			line = strings.TrimSpace(line[idx:])
		} else {
			continue
		}
		lower := strings.ToLower(line)
		// 过滤对端正常断开或本地主动关闭时的良性 EOF / closed 噪音，但保留帧半包截断类 unexpected EOF。
		if (strings.Contains(lower, "eof") && !strings.Contains(lower, "unexpected eof")) ||
			strings.Contains(lower, "use of closed network connection") ||
			strings.Contains(lower, "session shutdown") {
			continue
		}
		w.logger.Warn("hub relay yamux diagnostic", "detail", line)
	}
	return total, nil
}
