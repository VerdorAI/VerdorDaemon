//go:build windows

package workspace

import (
	"os/exec"

	"github.com/VerdorAI/VerdorDaemon/internal/utility"
	"golang.org/x/sys/windows"
)

// ==============================
// 私有 Windows 磁盘可用空间与子进程强杀原语
// ==============================

// availableDiskBytes 通过 GetDiskFreeSpaceExW 返回 dir 所在卷对当前调用者可用的磁盘字节数（design/0105）。
func availableDiskBytes(dir string) (uint64, error) {
	ptr, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, err
	}
	var freeBytesAvailable, totalNumberOfBytes, totalNumberOfFreeBytes uint64
	if err := windows.GetDiskFreeSpaceEx(ptr, &freeBytesAvailable, &totalNumberOfBytes, &totalNumberOfFreeBytes); err != nil {
		return 0, err
	}
	return freeBytesAvailable, nil
}

// configureTempCloneCmd 在 Windows 上隐藏子进程控制台窗口并绑定取消强杀回调。
func configureTempCloneCmd(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	utility.HideWindow(cmd)
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return cmd.Process.Kill()
	}
	cmd.WaitDelay = tempCloneCmdWaitDelay
}
