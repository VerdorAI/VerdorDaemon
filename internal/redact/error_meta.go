package redact

import (
	"log/slog"
	"os"
	"path"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// ==============================
// 导出结构化错误元数据与兜底摘要脱敏函数（design/0079 §4.3）
// ==============================

const (
	// maxErrorMetadataKeys 限制单个 google.rpc.ErrorInfo.Metadata 允许透传的最大安全键数量。
	maxErrorMetadataKeys = 12
	// maxErrorMetadataValueBytes 限制单个 ErrorInfo.Metadata 值的最大 UTF-8 字节长度。
	maxErrorMetadataValueBytes = 256
	// maxFallbackDetailBytes 限制脱敏后工程兜底摘要的最大 UTF-8 字节长度。
	maxFallbackDetailBytes = 512
)

// SanitizeErrorMetadata 对拟写入 google.rpc.ErrorInfo.Metadata 的键值对执行白名单过滤、
// 凭据掩码、路径基名/宿主主目录脱敏、控制字符剥离与长度截断（design/0079 §4.3）。
//
// 未登记在白名单中的键会被静默丢弃并记录 Debug 日志；最多保留 12 个按键名排序后的条目，
// 单值不超过 256 UTF-8 字节（绝不在多字节字符中间截断）。若无有效条目则返回 nil。
func SanitizeErrorMetadata(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}

	keys := make([]string, 0, len(meta))
	for k := range meta {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	homes := currentHomeDirs()
	out := make(map[string]string, min(len(keys), maxErrorMetadataKeys))
	for _, rawKey := range keys {
		key := strings.TrimSpace(rawKey)
		if _, allowed := allowedErrorMetadataKeys[key]; !allowed {
			slog.Debug("dropped non-whitelisted error metadata key", "key", key)
			continue
		}
		if len(out) >= maxErrorMetadataKeys {
			slog.Debug("truncated error metadata exceeding key limit", "dropped_key", key, "limit", maxErrorMetadataKeys)
			break
		}

		val := stripControlChars(meta[rawKey])
		if val == "" {
			continue
		}
		if _, basenameOnly := basenameOnlyErrorMetadataKeys[key]; basenameOnly {
			val = extractSafePathBasename(val)
		}
		val, _ = SanitizeTextWithOptions(val, Options{
			MaskHomeDir: true,
			HomeDirs:    homes,
		})
		val = stripControlChars(val)
		val = truncateUTF8Bytes(val, maxErrorMetadataValueBytes)
		if val == "" {
			continue
		}
		out[key] = val
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// SanitizeFallbackDetail 清洗写入 gRPC Status.Message 或开发隔离态 L3 诊断摘要的工程兜底文本：
// 执行凭据掩码、宿主用户主目录脱敏、控制字符剥离与 512 字节截断。
func SanitizeFallbackDetail(raw string) string {
	cleaned := stripControlChars(raw)
	if cleaned == "" {
		return ""
	}
	cleaned, _ = SanitizeTextWithOptions(cleaned, Options{
		MaskHomeDir: true,
		HomeDirs:    currentHomeDirs(),
	})
	cleaned = stripControlChars(cleaned)
	if len(cleaned) <= maxFallbackDetailBytes {
		return cleaned
	}
	const ellipsis = "..."
	return truncateUTF8Bytes(cleaned, maxFallbackDetailBytes-len(ellipsis)) + ellipsis
}

// ==============================
// 私有白名单与字符串清洗辅助
// ==============================

// allowedErrorMetadataKeys 定义允许经 ErrorInfo.Metadata 对外透传的展示参数键白名单。
// 严禁登记 token、secret、password、cookie、authorization、raw_sql、stack、endpoint_url 等敏感键。
var allowedErrorMetadataKeys = map[string]struct{}{
	"target_name":      {},
	"runtime_dir_name": {},
	"repo_name":        {},
	"mount_alias":      {},
	"workspace_name":   {},
	"branch":           {},
	"plugin_name":      {},
	"plugin_id":        {},
	"permission":       {},
	"field":            {},
	"relative_path":    {},
	"limit":            {},
	"actual":           {},
	"project_count":    {},
	"skipped_count":    {},
	"min_version":      {},
	"provider_id":      {},
	"model_id":         {},
	"session_id":       {},
	"account_id":       {},
	"detail":           {},
}

// basenameOnlyErrorMetadataKeys 标识即使调用方误传完整路径，也必须强制缩减为安全目录/文件基名的键集合。
var basenameOnlyErrorMetadataKeys = map[string]struct{}{
	"target_name":      {},
	"runtime_dir_name": {},
}

func currentHomeDirs() []string {
	if h, err := os.UserHomeDir(); err == nil && strings.TrimSpace(h) != "" {
		return []string{h}
	}
	return nil
}

func extractSafePathBasename(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if !strings.ContainsAny(s, `/\`) {
		return s
	}
	normalized := strings.ReplaceAll(s, `\`, "/")
	normalized = strings.TrimRight(normalized, "/")
	if normalized == "" {
		return "/"
	}
	base := path.Base(normalized)
	if base == "." || base == "/" {
		return ""
	}
	return base
}

func stripControlChars(raw string) string {
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	lastSpace := false
	for _, r := range raw {
		if r == '\r' || r == '\n' || r == '\t' {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		if unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
		lastSpace = r == ' '
	}
	return strings.TrimSpace(b.String())
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	// 从 maxBytes 向前对齐至合法 UTF-8 字符边界。
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.TrimSpace(s[:cut])
}
