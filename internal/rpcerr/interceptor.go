package rpcerr

import (
	"context"

	"github.com/VerdorAI/VerdorDaemon/internal/i18n"
	"google.golang.org/grpc"
)

// ==============================
// 导出语言协商与错误补全 gRPC 拦截器
// ==============================

// SettingsLocaleProvider 返回当前节点持久化的默认顶层语言偏好（settings.json 的 locale 字段）。
// 仅在入站请求未携带有效 x-verdor-locale 元数据时惰性调用，避免热路径额外锁争用或磁盘 I/O。
type SettingsLocaleProvider func(ctx context.Context) string

// ResolveContextLocale 依据请求上下文与可选节点配置提供器解析最终生效的 locale，并写入 ctx 缓存。
// 优先命中 ctx 缓存与入站 x-verdor-locale 元数据；两者均缺席时才查询 settingsLocale 提供器。
func ResolveContextLocale(ctx context.Context, settingsLocale SettingsLocaleProvider) (context.Context, string) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cached, ok := i18n.CachedLocaleFromContext(ctx); ok {
		return ctx, cached
	}
	if hdr, ok := i18n.HeaderLocaleFromContext(ctx); ok {
		return i18n.WithLocale(ctx, hdr), hdr
	}
	var cfgLocale string
	if settingsLocale != nil {
		cfgLocale = settingsLocale(ctx)
	}
	resolved := i18n.ExtractRequestLocale(ctx, cfgLocale)
	return i18n.WithLocale(ctx, resolved), resolved
}

// UnaryServerInterceptor 返回一元 RPC 语言协商与结构化错误补全拦截器：
//   - 入站时解析并缓存请求 locale 至 ctx；
//   - 出站返回非 nil 错误时调用 [EnrichStatus] 自动补挂 LocalizedMessage（或编码裸 CodedError）。
func UnaryServerInterceptor(settingsLocale SettingsLocaleProvider) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, _ = ResolveContextLocale(ctx, settingsLocale)
		resp, err := handler(ctx, req)
		if err != nil {
			err = EnrichStatus(ctx, err)
		}
		return resp, err
	}
}

// StreamServerInterceptor 返回流式 RPC 语言协商与结构化错误补全拦截器：
//   - 入站时解析并缓存请求 locale 至包装后的 ServerStream 上下文；
//   - 流结束返回非 nil 错误时调用 [EnrichStatus] 自动补挂 LocalizedMessage。
func StreamServerInterceptor(settingsLocale SettingsLocaleProvider) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx, _ := ResolveContextLocale(ss.Context(), settingsLocale)
		wrapped := &localeServerStream{
			ServerStream: ss,
			ctx:          ctx,
		}
		err := handler(srv, wrapped)
		if err != nil {
			err = EnrichStatus(ctx, err)
		}
		return err
	}
}

// ==============================
// 私有流上下文包装器
// ==============================

type localeServerStream struct {
	grpc.ServerStream
	ctx context.Context // 已注入规范化请求 locale 缓存的上下文
}

// Context 返回附带已协商 locale 缓存的流上下文，供下游流式处理器读取。
func (s *localeServerStream) Context() context.Context {
	return s.ctx
}
