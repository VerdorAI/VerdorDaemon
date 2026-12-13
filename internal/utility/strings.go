package utility

import (
	"strings"
	"unicode/utf8"
)

// FirstNonBlank 返回逐项去除首尾空白后的首个非空值；没有时返回空串。
func FirstNonBlank(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

// ContainsTrimmedFold 忽略大小写匹配去除首尾空白的列表元素，不修改目标值。
func ContainsTrimmedFold(items []string, target string) bool {
	for _, v := range items {
		if strings.EqualFold(strings.TrimSpace(v), target) {
			return true
		}
	}
	return false
}

// UniqueTrimmed 去除首尾空白、过滤空串并按首次出现顺序去重。
// 无输入返回 nil；非空输入全部被过滤时返回非 nil 空切片。
func UniqueTrimmed(values ...string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		v := strings.TrimSpace(raw)
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

// TrimNonBlank 去除首尾空白并滤空，保留重复项和原顺序；无有效项时返回 nil。
func TrimNonBlank(values []string) []string {
	var out []string
	for _, raw := range values {
		if v := strings.TrimSpace(raw); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// RunePrefix 返回最多 n 个码点的原始字节前缀；n 非正时返回空串。
// 与字符串 range 一致，非法编码的单个字节计为一个码点，不替换原字节。
func RunePrefix(s string, n int) string {
	if n <= 0 {
		return ""
	}
	for i := range s {
		if n == 0 {
			return s[:i]
		}
		n--
	}
	return s
}

// CompleteUTF8Prefix 返回排除末尾未收齐的 UTF-8 码点后的字节数。
// 仅检查末尾，不验证整段；已经确定非法的编码不会作为跨块残片保留。
func CompleteUTF8Prefix(data []byte) int {
	for n := 1; n < utf8.UTFMax && n <= len(data); n++ {
		i := len(data) - n
		if utf8.RuneStart(data[i]) {
			if !utf8.FullRune(data[i:]) {
				return i
			}
			break
		}
	}
	return len(data)
}
