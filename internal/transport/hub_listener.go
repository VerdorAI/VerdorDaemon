package transport

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/hashicorp/yamux"
)

// ==============================
// 导出 Hub 虚拟监听器与 yamux 多路复用接入
// ==============================

// HubVirtualListener 将来自多个 Noise NK 加密隧道上的 `yamux` v0 逻辑流汇入单一并发安全的 [net.Listener]，
// 使 `verdor.core.v1` gRPC 服务端无需修改任何业务逻辑即可直接复用同一套服务注册表。
type HubVirtualListener struct {
	addr     net.Addr                  // 虚拟监听器的逻辑地址标识
	acceptCh chan net.Conn             // 待 gRPC Server 通过 Accept 消费的 yamux 逻辑流队列
	closeCh  chan struct{}             // 监听器永久关闭通知通道（绝不关闭 acceptCh 以免并发写入 panic）

	mu       sync.Mutex                // 保护 closed 与 sessions 集合
	closed   bool                      // 标识监听器是否已永久关闭
	sessions map[*yamux.Session]struct{} // 当前活跃的全部 yamux 服务端会话集合
}

var _ net.Listener = (*HubVirtualListener)(nil)

// NewHubVirtualListener 创建一个新的 [HubVirtualListener] 实例。
func NewHubVirtualListener() *HubVirtualListener {
	return &HubVirtualListener{
		addr:     relayNetAddr{network: "hub-relay", address: "verdor-hub-virtual"},
		acceptCh: make(chan net.Conn, defaultHubAcceptQueueSize),
		closeCh:  make(chan struct{}),
		sessions: make(map[*yamux.Session]struct{}),
	}
}

// ServeEncryptedConn 在已完成 Noise NK 握手的加密连接 conn 上启动 `yamux.Server` 会话，
// 持续接受对端开启的逻辑流并投入 [HubVirtualListener.Accept] 队列，直至会话结束、ctx 取消或监听器关闭。
//
// 本方法在返回前确保关闭 yamux 会话与底层 conn，且不会残留取消监听协程。
func (l *HubVirtualListener) ServeEncryptedConn(ctx context.Context, conn net.Conn) error {
	if conn == nil {
		return fmt.Errorf("%w: encrypted connection is nil", contracts.ErrInvalidArgument)
	}

	ycfg := yamux.DefaultConfig()
	ycfg.MaxStreamWindowSize = hubYamuxMaxStreamWindowBytes
	ycfg.KeepAliveInterval = hubYamuxKeepAliveInterval
	ycfg.EnableKeepAlive = true
	ycfg.LogOutput = io.Discard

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

	defer func() {
		l.mu.Lock()
		delete(l.sessions, session)
		l.mu.Unlock()
		_ = session.Close()
		_ = conn.Close()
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

		select {
		case l.acceptCh <- stream:
		case <-l.closeCh:
			_ = stream.Close()
			return net.ErrClosed
		case <-ctxDone:
			_ = stream.Close()
			return ctx.Err()
		}
	}
}

// Accept 阻塞等待并返回下一条由 `yamux` 会话接入的逻辑流连接；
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
// 但保持监听器本身处于开放状态（不会唤醒或中止外层 `grpc.Server.Serve` 循环）。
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

// Close 幂等关闭虚拟监听器、终止所有活跃 `yamux` 会话并释放队列中尚未消费的逻辑流。
func (l *HubVirtualListener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.closeCh)
	active := make([]*yamux.Session, 0, len(l.sessions))
	for sess := range l.sessions {
		active = append(active, sess)
		delete(l.sessions, sess)
	}
	l.mu.Unlock()

	for _, sess := range active {
		_ = sess.Close()
	}

	for {
		select {
		case stream := <-l.acceptCh:
			if stream != nil {
				_ = stream.Close()
			}
		default:
			return nil
		}
	}
}

// Addr 返回虚拟监听器的逻辑地址标识。
func (l *HubVirtualListener) Addr() net.Addr {
	return l.addr
}

// ==============================
// 私有默认参数与状态检查辅助
// ==============================

const (
	defaultHubAcceptQueueSize      = 64               // 虚拟监听器待消费逻辑流缓冲容量
	hubYamuxMaxStreamWindowBytes   = 8 * 1024 * 1024  // yamux 单流最大接收窗口（8 MiB）
	hubYamuxKeepAliveInterval      = 15 * time.Second // yamux 协议层保活间隔（15 秒）
)

func (l *HubVirtualListener) isClosed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}
