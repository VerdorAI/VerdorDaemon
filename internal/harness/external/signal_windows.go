//go:build windows

package external

import "golang.org/x/sys/windows"

// ==============================
// Windows 平台受管子进程组中断信号实现
// ==============================

// interruptProcessGroup 尽力向拥有独立进程组的 Windows 子进程投递 CTRL_BREAK_EVENT。
func interruptProcessGroup(pgid int) {
	if pgid > 0 {
		_ = windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, uint32(pgid))
	}
}
