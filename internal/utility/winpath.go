package utility

import (
	"path"
	"strings"
)

// ==============================
// 导出 Windows 路径规范化与识别函数
// ==============================

// StripWindowsExtendedPrefix 去除首尾空白和 Win32/NT 扩展前缀，保留路径大小写。
func StripWindowsExtendedPrefix(raw string) string {
	p := strings.TrimSpace(raw)
	if !strings.HasPrefix(p, `\\?\`) && !strings.HasPrefix(p, `\??\`) {
		return p
	}
	rest := p[4:]
	if len(rest) >= 4 && strings.EqualFold(rest[:4], `UNC\`) {
		return `\\` + rest[4:]
	}
	return rest
}

// EnsureWindowsLongPath 为盘符和 UNC 路径构造扩展长路径；其他输入只剥离前缀和首尾空白。
func EnsureWindowsLongPath(raw string) string {
	stripped := StripWindowsExtendedPrefix(raw)
	p := strings.ReplaceAll(stripped, "/", `\`)
	if strings.HasPrefix(p, `\\`) && !strings.HasPrefix(p, `\\.\`) {
		body := strings.TrimLeft(p[2:], `\`)
		if body == "" {
			return p
		}
		return `\\?\UNC` + cleanWindowsTail(body)
	}
	if IsWindowsDrivePath(p) {
		return `\\?\` + cleanWindowsDrivePath(p)
	}
	return stripped
}

// IsWindowsDrivePath 识别 ASCII 盘符根（含裸盘符）和盘符绝对路径，不接受 C:foo。
func IsWindowsDrivePath(p string) bool {
	if len(p) < 2 || p[1] != ':' {
		return false
	}
	c := p[0]
	alpha := ('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z')
	return alpha && (len(p) == 2 || p[2] == '\\' || p[2] == '/')
}

// IsWindowsUNCPath 按链接回退规则识别普通 UNC 和 UNC/unc 两种扩展前缀，不匹配设备路径。
func IsWindowsUNCPath(p string) bool {
	trimmed := strings.TrimSpace(p)
	return strings.HasPrefix(trimmed, `\\?\UNC\`) ||
		strings.HasPrefix(trimmed, `\\?\unc\`) ||
		(strings.HasPrefix(trimmed, `\\`) && !strings.HasPrefix(trimmed, `\\?\`) && !strings.HasPrefix(trimmed, `\\.\`))
}

// ==============================
// 私有盘符与路径尾部折叠辅助
// ==============================

func cleanWindowsDrivePath(p string) string {
	return strings.ToUpper(p[:2]) + cleanWindowsTail(p[2:])
}

// cleanWindowsTail 使用 path 而非 filepath，使任意宿主上都按根路径折叠目录段。
func cleanWindowsTail(body string) string {
	cleaned := path.Clean("/" + strings.ReplaceAll(body, `\`, "/"))
	return strings.ReplaceAll(cleaned, "/", `\`)
}
