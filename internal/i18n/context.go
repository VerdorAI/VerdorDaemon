package i18n

import (
	"context"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"google.golang.org/grpc/metadata"
)

// ==============================
// 导出上下文语言存取与请求协商接口
// ==============================

type localeContextKey struct{}

// WithLocale 将规范化后的目标 locale 缓存写入 ctx，供下游业务处理器、插件调度器与错误编码器零开销读取。
func WithLocale(ctx context.Context, locale string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, localeContextKey{}, ResolveLocale(locale))
}

// CachedLocaleFromContext 仅读取此前通过 [WithLocale] 显式缓存到 ctx 中的语言标识；未缓存时返回 ("", false)。
func CachedLocaleFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	if v, ok := ctx.Value(localeContextKey{}).(string); ok && v != "" {
		return v, true
	}
	return "", false
}

// HeaderLocaleFromContext 直接从 gRPC 入站元数据（metadata.FromIncomingContext）中解析 x-verdor-locale。
// 未携带或格式非法时返回 ("", false)。
func HeaderLocaleFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false
	}
	vals := md.Get(contracts.MetadataClientLocale)
	for _, raw := range vals {
		if parsed, valid := ParseHeaderLocale(raw); valid {
			return parsed, true
		}
	}
	return "", false
}

// LocaleFromContext 提取当前上下文生效的规范化 locale：
// 优先读 [WithLocale] 缓存 → 兜底直读入站 gRPC metadata 的 x-verdor-locale → 回落宿主机 OS 环境 → en-US。
func LocaleFromContext(ctx context.Context) string {
	return ExtractRequestLocale(ctx, "")
}

// ExtractRequestLocale 按全栈语言协商优先级解析请求生效 locale（design/0080 §2.2）：
//  1. ctx 缓存（由传输层拦截器经 [WithLocale] 注入）；
//  2. 未命中时兜底直读 metadata.FromIncomingContext(ctx) 中的 x-verdor-locale（覆盖绕过拦截器的调用路径）；
//  3. 节点持久化配置 settingsLocale（非空且非 "system" 时生效）；
//  4. 宿主机进程环境变量（LC_ALL -> LC_MESSAGES -> LANG，支持单测注入钩子）；
//  5. 最终兜底 en-US。
func ExtractRequestLocale(ctx context.Context, settingsLocale string) string {
	if cached, ok := CachedLocaleFromContext(ctx); ok {
		return cached
	}
	if hdr, ok := HeaderLocaleFromContext(ctx); ok {
		return hdr
	}
	if trimmed := strings.TrimSpace(settingsLocale); trimmed != "" && !strings.EqualFold(trimmed, contracts.SettingsLocaleSystem) {
		if parsed, ok := ParseHeaderLocale(trimmed); ok {
			return parsed
		}
	}
	return DetectOSLocale()
}
