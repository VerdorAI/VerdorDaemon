package config

import "strings"

// ==============================
// Windows SDDL 公开访问项解析辅助（跨平台可单测）
// ==============================

// hasPublicAllowACE 解析 Windows SDDL DACL 字符串，检测是否存在空/NULL DACL（D:NO_ACCESS_CONTROL）
// 或向 Everyone（WD / S-1-1-0）与 Anonymous（AN / S-1-5-7）授予允许访问权（ACE 类型 A / OA）的条目。
func hasPublicAllowACE(sddl string) bool {
	trimmed := strings.TrimSpace(sddl)
	if trimmed == "" || strings.Contains(strings.ToUpper(trimmed), "NO_ACCESS_CONTROL") {
		return true
	}
	rest := trimmed
	for {
		openIdx := strings.IndexByte(rest, '(')
		if openIdx < 0 {
			return false
		}
		rest = rest[openIdx+1:]
		closeIdx := strings.IndexByte(rest, ')')
		if closeIdx < 0 {
			return false
		}
		ace := rest[:closeIdx]
		rest = rest[closeIdx+1:]

		parts := strings.Split(ace, ";")
		if len(parts) < 6 {
			continue
		}
		aceType := strings.TrimSpace(parts[0])
		if aceType != "A" && aceType != "OA" {
			continue
		}
		trustee := strings.ToUpper(strings.TrimSpace(parts[5]))
		if trustee == "WD" || trustee == "AN" || trustee == "S-1-1-0" || trustee == "S-1-5-7" {
			return true
		}
	}
}
