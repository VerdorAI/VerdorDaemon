package transport

import (
	"context"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc"
)

// ==============================
// 导出请求传输来源类型与上下文注入接口
// ==============================

// RequestOrigin 标识入站 RPC 请求经过的传输通道来源，与 [contracts.RequestOrigin] 保持完全同一类型。
type RequestOrigin = contracts.RequestOrigin

// 支持的传输来源枚举值（透传自 [contracts] 契约层）。
const (
	OriginUnknown   = contracts.OriginUnknown
	OriginLocalUDS  = contracts.OriginLocalUDS
	OriginDirectTLS = contracts.OriginDirectTLS
	OriginHubRelay  = contracts.OriginHubRelay
)

// WithRequestOrigin 向 ctx 注入入站请求传输来源标记，供下游 RPC 处理器执行本机/远端权限隔离。
func WithRequestOrigin(ctx context.Context, origin RequestOrigin) context.Context {
	return contracts.WithRequestOrigin(ctx, origin)
}

// RequestOriginFromContext 从 ctx 提取传输来源标记；若未注入则返回 [OriginUnknown]。
func RequestOriginFromContext(ctx context.Context) RequestOrigin {
	return contracts.RequestOriginFromContext(ctx)
}

// IsRemoteOrigin 判断入站请求 ctx 是否来自远端传输通道（Direct TLS 或 VerdorHub 中继）。
//
// 本机 UDS（[OriginLocalUDS]）及未注入来源的进程内调用返回 false。
func IsRemoteOrigin(ctx context.Context) bool {
	return contracts.IsRemoteOrigin(ctx)
}

// OriginUnaryInterceptor 返回为所有一元 RPC 注入指定传输来源标记的 gRPC 服务端拦截器。
func OriginUnaryInterceptor(origin RequestOrigin) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(WithRequestOrigin(ctx, origin), req)
	}
}

// OriginStreamInterceptor 返回为所有流式 RPC 注入指定传输来源标记的 gRPC 服务端拦截器。
func OriginStreamInterceptor(origin RequestOrigin) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		wrapped := &originServerStream{
			ServerStream: ss,
			ctx:          WithRequestOrigin(ss.Context(), origin),
		}
		return handler(srv, wrapped)
	}
}

// ==============================
// 私有流上下文包装器
// ==============================

type originServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

// Context 实现 [grpc.ServerStream]，返回已注入传输来源或对端凭据的包装上下文。
func (s *originServerStream) Context() context.Context {
	return s.ctx
}
