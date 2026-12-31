package utility

import (
	"os"
	"path/filepath"
	"strings"
)

// ResolveCanonicalHomeDir 返回规范化后的宿主机用户主目录绝对路径（design/0102）。
//
// 当 override 非空时优先校验 override，否则调用 os.UserHomeDir()；
// 依次执行绝对路径校验、filepath.EvalSymlinks 与 os.Stat IsDir 核验，任意环节失败返回空字符串。
func ResolveCanonicalHomeDir(override string) string {
	raw := strings.TrimSpace(override)
	if raw == "" {
		h, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		raw = strings.TrimSpace(h)
	}
	if raw == "" {
		return ""
	}
	cleaned := filepath.Clean(raw)
	if !filepath.IsAbs(cleaned) {
		return ""
	}
	resolved, err := filepath.EvalSymlinks(cleaned)
	if err != nil {
		return ""
	}
	resolved = filepath.Clean(resolved)
	info, err := os.Stat(resolved)
	if err != nil || !info.IsDir() {
		return ""
	}
	return resolved
}

// HasParentSegment 按正斜杠或反斜杠分段，检查原路径是否包含独立的 .. 段。
func HasParentSegment(raw string) bool {
	for segment := range strings.SplitSeq(strings.ReplaceAll(raw, `\`, "/"), "/") {
		if segment == ".." {
			return true
		}
	}
	return false
}

// SameWorkspacePath 比较去除首尾空白并清理后的路径，必要时解析符号链接。
// 空路径只与空路径相等。不同路径若无法解析则返回 false，不按文件标识判断硬链接。
func SameWorkspacePath(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == "" || b == "" {
		return a == b
	}
	a, b = filepath.Clean(a), filepath.Clean(b)
	if a == b {
		return true
	}
	ra, errA := filepath.EvalSymlinks(a)
	rb, errB := filepath.EvalSymlinks(b)
	return errA == nil && errB == nil && filepath.Clean(ra) == filepath.Clean(rb)
}
