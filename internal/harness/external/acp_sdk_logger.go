package external

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"unicode/utf8"
)

// ==============================
// 私有 acp-go-sdk 告警/错误日志透传与单行防爆截断适配器
// ==============================

const maxACPSDKLogAttrBytes = 512

// newACPSDKLogger 构造绑定当前默认 slog 的轻量过滤日志器：
// 仅透传 WARN 及以上异常（如 JSON-RPC 解析失败、通知队列溢出），静默屏蔽常规 INFO 断连噪音，
// 并对超长 raw 载荷执行 UTF-8 边界安全截断，防止单条 ANSI 进度条刷屏淹没诊断日志。
func newACPSDKLogger(component, providerID, label string) *slog.Logger {
	baseAttrs := make([]slog.Attr, 0, 3)
	if c := strings.TrimSpace(component); c != "" {
		baseAttrs = append(baseAttrs, slog.String("acp_component", c))
	}
	if p := strings.TrimSpace(providerID); p != "" {
		baseAttrs = append(baseAttrs, slog.String("provider_id", p))
	}
	if l := strings.TrimSpace(label); l != "" {
		baseAttrs = append(baseAttrs, slog.String("label", l))
	}
	return slog.New(&acpSDKLogHandler{
		minLevel: slog.LevelWarn,
		attrs:    baseAttrs,
	})
}

type acpSDKLogHandler struct {
	minLevel slog.Level
	attrs    []slog.Attr
	groups   []string
}

// Enabled 实现 [slog.Handler]，按最小日志级别与默认全局 Handler 共同判定是否输出。
func (h *acpSDKLogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	if level < h.minLevel {
		return false
	}
	return slog.Default().Handler().Enabled(ctx, level)
}

// Handle 实现 [slog.Handler]，对 ACP SDK 日志属性执行截断脱敏后转发至默认全局日志器。
func (h *acpSDKLogHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level < h.minLevel {
		return nil
	}
	target := slog.Default().Handler()
	if !target.Enabled(ctx, r.Level) {
		return nil
	}
	for _, g := range h.groups {
		target = target.WithGroup(g)
	}
	if len(h.attrs) > 0 {
		target = target.WithAttrs(h.attrs)
	}

	sanitized := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		sanitized.AddAttrs(truncateACPSDKAttr(a))
		return true
	})
	return target.Handle(ctx, sanitized)
}

// WithAttrs 实现 [slog.Handler]，返回附加截断后属性的派生日志处理器。
func (h *acpSDKLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	nextAttrs := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	nextAttrs = append(nextAttrs, h.attrs...)
	for _, a := range attrs {
		nextAttrs = append(nextAttrs, truncateACPSDKAttr(a))
	}
	return &acpSDKLogHandler{
		minLevel: h.minLevel,
		attrs:    nextAttrs,
		groups:   append([]string(nil), h.groups...),
	}
}

// WithGroup 实现 [slog.Handler]，返回嵌套指定分组名的派生日志处理器。
func (h *acpSDKLogHandler) WithGroup(name string) slog.Handler {
	if strings.TrimSpace(name) == "" {
		return h
	}
	return &acpSDKLogHandler{
		minLevel: h.minLevel,
		attrs:    append([]slog.Attr(nil), h.attrs...),
		groups:   append(append([]string(nil), h.groups...), name),
	}
}

func truncateACPSDKAttr(a slog.Attr) slog.Attr {
	v := a.Value.Resolve()
	switch v.Kind() {
	case slog.KindString:
		s := v.String()
		if len(s) <= maxACPSDKLogAttrBytes {
			return a
		}
		return slog.String(a.Key, truncateUTF8Bytes(s, maxACPSDKLogAttrBytes))
	case slog.KindGroup:
		groupAttrs := v.Group()
		next := make([]slog.Attr, len(groupAttrs))
		for i, child := range groupAttrs {
			next[i] = truncateACPSDKAttr(child)
		}
		return slog.GroupAttrs(a.Key, next...)
	default:
		return a
	}
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes || maxBytes <= 0 {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return fmt.Sprintf("%s...(truncated, total=%d bytes)", s[:cut], len(s))
}
