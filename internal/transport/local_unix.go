//go:build unix

package transport

import (
	"context"
	"net"
)

// ==============================
// Unix 平台本机端点监听与拨号实现
// ==============================

// ListenLocalEndpoint 在 Unix 平台经由 [ListenAtomicUDS] 创建防误删的原子 UDS 监听器。
func ListenLocalEndpoint(addr string, opts UDSListenOptions) (net.Listener, error) {
	return ListenAtomicUDS(addr, opts)
}

// DialLocalEndpoint 在 Unix 平台通过 AF_UNIX 拨号目标套接字路径。
func DialLocalEndpoint(ctx context.Context, addr string) (net.Conn, error) {
	return (&net.Dialer{}).DialContext(ctx, "unix", addr)
}

func localTransportName() string {
	return "unix"
}
