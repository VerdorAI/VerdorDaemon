package contracts

import "context"

// ==============================
// 导出请求传输来源类型与上下文注入契约
// ==============================

// RequestOrigin 标识入站 RPC 请求经过的传输通道来源，用于区分本机直连与远端连接的安全权限边界。
type RequestOrigin string

// 支持的传输来源枚举值。
const (
	OriginUnknown   RequestOrigin = ""           // 未显式标记来源（如进程内直接函数调用）
	OriginLocalUDS  RequestOrigin = "local_uds"  // 本机 Unix Domain Socket 直连（PluginKeyUDS）
	OriginDirectTLS RequestOrigin = "direct_tls" // 远端直连 TLS 1.3 TCP 监听（PluginKeyDirectTLS）
	OriginHubRelay  RequestOrigin = "hub_relay"  // 远端 VerdorHub E2EE 中继或 Connect HTTP/1.1 桥接（PluginKeyHubRelay）
)

type requestOriginContextKey struct{}

// WithRequestOrigin 向 ctx 注入入站请求传输来源标记，供下游 RPC 处理器执行本机/远端权限隔离。
func WithRequestOrigin(ctx context.Context, origin RequestOrigin) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requestOriginContextKey{}, origin)
}

// RequestOriginFromContext 从 ctx 提取传输来源标记；若未注入则返回 [OriginUnknown]。
func RequestOriginFromContext(ctx context.Context) RequestOrigin {
	if ctx == nil {
		return OriginUnknown
	}
	if v, ok := ctx.Value(requestOriginContextKey{}).(RequestOrigin); ok {
		return v
	}
	return OriginUnknown
}

// IsRemoteOrigin 判断入站请求 ctx 是否来自远端传输通道（Direct TLS 或 VerdorHub 中继）。
//
// 本机 UDS（[OriginLocalUDS]）及未注入来源的进程内调用返回 false。
func IsRemoteOrigin(ctx context.Context) bool {
	switch RequestOriginFromContext(ctx) {
	case OriginDirectTLS, OriginHubRelay:
		return true
	default:
		return false
	}
}
