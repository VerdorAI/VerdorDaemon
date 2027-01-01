//go:build !windows

package workspace

import (
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"syscall"
)

// ==============================
// 私有 Unix 磁盘可用空间、进程组强杀与临时目录清理原语
// ==============================

// availableDiskBytes 通过 syscall.Statfs 返回 dir 所在文件系统的非特权可用字节数（design/0105）。
func availableDiskBytes(dir string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, err
	}
	if st.Bsize <= 0 {
		return 0, fmt.Errorf("invalid filesystem block size %d", st.Bsize)
	}
	bsize := uint64(st.Bsize)
	bavail := uint64(st.Bavail)
	if bavail > math.MaxUint64/bsize {
		return math.MaxUint64, nil
	}
	return bavail * bsize, nil
}

// configureTempCloneCmd 将远端克隆子进程置于独立进程组，确保上下文取消或超时时一次性强杀整棵子进程树。
func configureTempCloneCmd(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	cmd.Cancel = func() error {
		if cmd.Process == nil || cmd.Process.Pid <= 0 {
			return nil
		}
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
	cmd.WaitDelay = tempCloneCmdWaitDelay
}

// removeCloneTempDir 清理失败或已取消的临时克隆目录（Unix 下 os.RemoveAll 不追随软链）。
func removeCloneTempDir(targetDir string) error {
	return os.RemoveAll(targetDir)
}
