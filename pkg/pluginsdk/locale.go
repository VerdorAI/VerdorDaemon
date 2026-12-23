package pluginsdk

import (
	"context"
	"strings"

	"google.golang.org/grpc/metadata"
)

// ==============================
// 导出插件语言常量、归一化与上下文提取接口（design/0080 §3.1）
// ==============================

// 插件侧语言透传与受支持 BCP-47 常量（零 internal/* 依赖）。
const (
	MetadataClientLocale = "x-verdor-locale" // 入站/出站 gRPC 元数据中携带客户端请求语言的键名
	LocaleEnUS           = "en-US"           // 美式英文（默认兜底）
	LocaleZhCN           = "zh-CN"           // 简体中文
	DefaultLocale        = LocaleEnUS
)

type pluginLocaleContextKey struct{}

// NormalizeLocale 将任意语言标签（含 POSIX 形式如 zh_CN.UTF-8）归一化为 Verdor 首期受支持的 BCP-47 标识（zh-CN 或 en-US）。
//
// 所有中文变体（zh / zh-CN / zh-Hans / zh-SG / zh-TW / zh-HK / zh-Hant）均映射为 "zh-CN"；
// 其余语言、空值或非法输入统一安全回落为 "en-US"。
func NormalizeLocale(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return DefaultLocale
	}
	if idx := strings.IndexAny(s, ".@"); idx >= 0 {
		s = s[:idx]
	}
	s = strings.ToLower(strings.TrimSpace(strings.ReplaceAll(s, "_", "-")))
	if s == "zh" || strings.HasPrefix(s, "zh-") {
		return LocaleZhCN
	}
	return DefaultLocale
}

// WithLocale 将归一化后的目标语言写入 ctx，供进程内内置插件与单元测试显式透传语言偏好。
func WithLocale(ctx context.Context, locale string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, pluginLocaleContextKey{}, NormalizeLocale(locale))
}

// LocaleFromContext 按以下优先级从 ctx 中提取并归一化当前请求语言：
//  1. 经 [WithLocale] 注入的上下文值；
//  2. gRPC 入站元数据（metadata.FromIncomingContext）中的 x-verdor-locale；
//  3. gRPC 出站元数据（metadata.FromOutgoingContext）中的 x-verdor-locale（兼容进程内测试与直调）；
//  4. 最终回落 [DefaultLocale]（"en-US"）。
func LocaleFromContext(ctx context.Context) string {
	if ctx == nil {
		return DefaultLocale
	}
	if v, ok := ctx.Value(pluginLocaleContextKey{}).(string); ok && strings.TrimSpace(v) != "" {
		return NormalizeLocale(v)
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(MetadataClientLocale); len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			return NormalizeLocale(vals[0])
		}
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		if vals := md.Get(MetadataClientLocale); len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			return NormalizeLocale(vals[0])
		}
	}
	return DefaultLocale
}
