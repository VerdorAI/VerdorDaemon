//go:build unix

package external

import "syscall"

// ==============================
// Unix 平台受管子进程组中断信号实现
// ==============================

// interruptProcessGroup 向受管子进程所属进程组投递 SIGINT 中断信号。
func interruptProcessGroup(pgid int) {
	if pgid > 0 {
		_ = syscall.Kill(-pgid, syscall.SIGINT)
	}
}
