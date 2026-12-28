//go:build darwin

package supervisor

import (
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// ==============================
// 导出 macOS 文件描述符计数查询（incidents/0019）
// ==============================

// ProcessOpenFDCount 返回指定存活 OS 进程当前实际持有的打开文件描述符数量。
// 在 macOS 上通过纯 Go 无 CGO 的 SYS_PROC_INFO（PROC_PIDLISTFDS）获取实时精确句柄计数，
// 零子进程开销。若进程不存在、无权限或查询失败则返回 (0, false)。
func ProcessOpenFDCount(pid int) (int, bool) {
	if pid <= 0 {
		return 0, false
	}
	estBytes, _, errno := syscall.Syscall6(
		unix.SYS_PROC_INFO,
		darwinProcInfoCallPIDInfo,
		uintptr(pid),
		darwinProcPIDListFDs,
		0,
		0,
		0,
	)
	if errno != 0 {
		return 0, false
	}
	estCount := int(estBytes) / darwinProcFDInfoSize
	if estCount < 0 {
		return 0, false
	}
	// 预留少量并发增长余量，确保返回精确的当前已打开句柄数而非仅表容量上限。
	slots := estCount + 64
	buf := make([]uint64, slots)
	actualBytes, _, errno := syscall.Syscall6(
		unix.SYS_PROC_INFO,
		darwinProcInfoCallPIDInfo,
		uintptr(pid),
		darwinProcPIDListFDs,
		0,
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(len(buf)*darwinProcFDInfoSize),
	)
	if errno != 0 {
		return 0, false
	}
	actualCount := int(actualBytes) / darwinProcFDInfoSize
	if actualCount < 0 {
		return 0, false
	}
	return actualCount, true
}

// ==============================
// 私有 Darwin proc_info 常量
// ==============================

const (
	darwinProcInfoCallPIDInfo = 2 // PROC_INFO_CALL_PIDINFO
	darwinProcPIDListFDs      = 1 // PROC_PIDLISTFDS
	darwinProcFDInfoSize      = 8 // sizeof(struct proc_fdinfo) = int32 + uint32
)
