//go:build !darwin && !linux

package supervisor

// ProcessOpenFDCount 在未提供轻量跨进程句柄计数接口的平台上诚实返回 (0, false)。
func ProcessOpenFDCount(pid int) (int, bool) {
	return 0, false
}
